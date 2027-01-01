//! The cluster status answer (ADR-5647 decision 2): the JSON shape of both
//! `GET /api/v1/admin/cluster` in `ravel-server` and `ravel-cli cluster status
//! --json`, the rows a registry read gives its `maintain_workers`,
//! `query_workers` and `gateways` sections, and the ownership share calculation
//! for its `ownership` section. Nothing here touches a store.
//!
//! In the JSON, ids are hyphenated UUID strings, tenant hashes and work ids are
//! lowercase hex, signals are their lowercase names, and times and durations
//! are integer nanoseconds. An absent optional field is omitted, not `null`.

use ravel_types::{Signal, TenantHash};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::claim::WorkId;
use crate::gateway_workers::{GatewayRegistryRead, GatewayWorkerRecord};
use crate::query_workers::{QueryRegistryRead, QueryWorkerEntry};
use crate::record_auth::{RejectedRecord, UnfetchedRecord};
use crate::worker_info::InfoBlock;
use crate::worker_set::{MaintainRegistryRead, MaintainWorkerRecord, owner};

/// The `schema` value of [`ClusterStatus`].
pub const CLUSTER_STATUS_SCHEMA: u32 = 2;

/// What [`Ownership::scope`] says for the discovery loop's units.
pub const DISCOVERY_LOOP_SCOPE: &str = "(tenant, signal, shard) units of the discovery loop";

/// The `schema` field: serializes as [`CLUSTER_STATUS_SCHEMA`], and refuses to
/// deserialize from any other number.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u32", into = "u32")]
pub struct Schema;

impl From<Schema> for u32 {
    fn from(_: Schema) -> u32 {
        CLUSTER_STATUS_SCHEMA
    }
}

impl TryFrom<u32> for Schema {
    type Error = String;

    fn try_from(schema: u32) -> Result<Self, String> {
        if schema == CLUSTER_STATUS_SCHEMA {
            Ok(Schema)
        } else {
            Err(format!("unsupported cluster status schema {schema}"))
        }
    }
}

/// The whole answer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterStatus {
    pub schema: Schema,
    pub responder: Section<Responder>,
    pub maintain_workers: Section<MaintainWorkers>,
    pub query_workers: Section<QueryWorkersStatus>,
    pub gateways: Section<Gateways>,
    pub ownership: Section<Ownership>,
    pub claims: Section<Claims>,
}

/// One section, tagged by `status`, with the fields of `T` beside the tag.
///
/// `T` must not have a field named `status`, `read_unix_ns`, `age_ns`,
/// `reason` or `error`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Section<T> {
    /// The latest read succeeded and this is its content.
    Ok {
        read_unix_ns: i64,
        /// Age of the read when the answer was made.
        age_ns: i64,
        #[serde(flatten)]
        content: T,
    },
    /// The latest read failed; this is the content of the last good one.
    Degraded {
        /// When the last good read happened.
        read_unix_ns: i64,
        /// Age of the last good read when the answer was made.
        age_ns: i64,
        reason: Reason,
        /// The error of the latest read.
        error: String,
        #[serde(flatten)]
        content: T,
    },
    /// There is no content.
    Unavailable {
        reason: Reason,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
}

/// Why a section is degraded or unavailable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    /// The process runs no maintenance loop.
    NotMaintaining,
    /// The process runs without `--distributed-query`.
    NotDistributedQuery,
    /// No read has finished since the process started.
    NotReadYet,
    /// The store failed or refused the read.
    StoreError,
    /// The latest discovery cycle of the maintenance loop panicked.
    CyclePanicked,
    /// The answer was read from the bucket and no server answered.
    NoServer,
    /// Ownership read from the bucket is computed for one tenant; pass
    /// `--tenant`.
    NeedsTenant,
    /// Of the shipped storage roles only Admin can read the records, so no
    /// server reads them.
    AdminRoleOnly,
}

/// The process that answered.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Responder {
    /// The maintain worker id, which every server process has.
    #[serde(with = "text")]
    pub id: Uuid,
    #[serde(default, with = "text_opt", skip_serializing_if = "Option::is_none")]
    pub query_worker_id: Option<Uuid>,
    pub mode: String,
    pub version: String,
    /// `--advertise-address`. Absent when the flag is not set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advertised_address: Option<String>,
    pub started_unix_ns: i64,
    pub uptime_ns: i64,
}

/// Where the reader's maintain record keys come from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeySource {
    /// A `--maintain-key-file`.
    File,
    /// A random key made at process start.
    Ephemeral,
    /// The reader has no keys and verified nothing.
    None,
}

/// The maintain-worker registry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaintainWorkers {
    pub key_source: KeySource,
    /// What a `bad_mac` reject means for this `key_source` (ADR-5647 decision
    /// 4).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
    pub liveness_window_ns: i64,
    pub workers: Vec<MaintainWorker>,
    pub rejects: Vec<RejectedRecord>,
}

/// Whether a maintain worker beats, stopped on purpose, or went quiet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MaintainWorkerState {
    Live,
    Drained,
    Stale,
}

/// One maintain worker. `version`, `mode` and `advertised_address` come from the
/// record's information block (ADR-5812 decision 1): each is absent for a record
/// with no block, for a rejected block, for a value the block leaves empty and
/// for a key that was not fetched. They are as trustworthy as `verified` says.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaintainWorker {
    #[serde(with = "text")]
    pub id: Uuid,
    pub state: MaintainWorkerState,
    /// Whether the record's MAC verified.
    pub verified: bool,
    /// Absent for a key that was not fetched.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_unix_ns: Option<i64>,
    /// Absent for a drained record and for a key that was not fetched.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub heartbeat_unix_ns: Option<i64>,
    /// The key's modification time, for a key that was not fetched.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_modified_unix_ns: Option<i64>,
    /// Age of the heartbeat, or of the modification time of a key that was not
    /// fetched. Absent for a drained record, which carries no heartbeat time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub age_ns: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advertised_address: Option<String>,
    /// The record carries an information block the reader rejected. Omitted from
    /// the JSON when `false`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub info_rejected: bool,
}

/// The query-worker registry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryWorkersStatus {
    pub liveness_window_ns: i64,
    pub workers: Vec<QueryWorker>,
    pub rejects: Vec<RejectedRecord>,
}

/// Whether a query worker beats, stopped on purpose, or went quiet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryWorkerState {
    Live,
    Drained,
    Stale,
}

/// One query worker. `started_unix_ns`, `version` and `mode` come from the
/// record's information block (ADR-5812 decision 3), under the rules of
/// [`MaintainWorker`]. The record's own `started_unix_ns` is re-stamped on every
/// heartbeat, so that value is `heartbeat_unix_ns` here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryWorker {
    #[serde(with = "text")]
    pub id: Uuid,
    pub state: QueryWorkerState,
    /// Whether the record's MAC verified.
    pub verified: bool,
    /// Absent for a key that was not fetched.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fragment_endpoint: Option<String>,
    /// Absent for a key that was not fetched.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol_version: Option<u32>,
    /// When the process started, from the information block.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_unix_ns: Option<i64>,
    /// Absent for a drained record and for a key that was not fetched.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub heartbeat_unix_ns: Option<i64>,
    /// The key's modification time, for a key that was not fetched.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_modified_unix_ns: Option<i64>,
    /// Absent for a drained record, which carries no heartbeat time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub age_ns: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    /// The record carries an information block the reader rejected. Omitted from
    /// the JSON when `false`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub info_rejected: bool,
}

/// The registry of processes that serve ingest and run no maintenance loop
/// (ADR-5812 decision 4). The record puts no process in a live set.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Gateways {
    pub liveness_window_ns: i64,
    pub workers: Vec<Gateway>,
    pub rejects: Vec<RejectedRecord>,
}

/// Whether a gateway process beats, stopped on purpose, or went quiet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GatewayState {
    Live,
    Drained,
    Stale,
}

/// One gateway process. `started_unix_ns`, `version`, `mode` and
/// `advertised_address` come from the record's information block, under the
/// rules of [`MaintainWorker`].
///
/// A row that is not `verified` may be forged by any holder of the gateway
/// role's PUT grant, also when the reader has the key: see
/// [`gateway_workers`](crate::gateway_workers).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Gateway {
    #[serde(with = "text")]
    pub id: Uuid,
    pub state: GatewayState,
    /// Whether the record's MAC verified.
    pub verified: bool,
    /// When the process started, from the information block.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_unix_ns: Option<i64>,
    /// Absent for a drained record and for a key that was not fetched.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub heartbeat_unix_ns: Option<i64>,
    /// The key's modification time, for a key that was not fetched.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_modified_unix_ns: Option<i64>,
    /// Age of the heartbeat, or of the modification time of a key that was not
    /// fetched. Absent for a drained record, which carries no heartbeat time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub age_ns: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advertised_address: Option<String>,
    /// The record carries an information block the reader rejected. Omitted from
    /// the JSON when `false`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub info_rejected: bool,
}

/// Which live set the owners were computed from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OwnershipMembers {
    /// Members whose records verified.
    Verified,
    /// Members of a registry read without keys.
    Unverified,
    /// The responder alone, because no registry read has succeeded.
    SelfOnly,
}

/// Which worker maintains which unit.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Ownership {
    /// Which units the section covers, such as [`DISCOVERY_LOOP_SCOPE`].
    pub scope: String,
    pub members: OwnershipMembers,
    /// The discovery cycle the units come from. Absent when no loop enumerated
    /// them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cycle: Option<u64>,
    /// `false` when the enumeration left something out; the counts then cover
    /// the enumerated units only.
    pub complete: bool,
    /// Tenants with at least one left-out pair.
    pub tenants_left_out: u64,
    /// `(tenant, signal)` pairs whose units could not be enumerated.
    pub pairs_left_out: u64,
    #[serde(flatten)]
    pub share: OwnershipShare,
    /// The rows of one tenant, when they were asked for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant: Option<TenantUnits>,
}

/// How evenly a live set shares a list of units, and the signals the list
/// leaves out because the store failed.
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct OwnershipShare {
    /// Every member of the live set, sorted by id, those that own nothing
    /// included.
    pub workers: Vec<WorkerUnits>,
    /// The largest unit count over the mean unit count: 1 is an even split.
    /// Absent when there is no worker or no unit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub largest_over_mean: Option<f64>,
    /// Signals of the tenant whose shard count the store failed to give, so
    /// that `workers` counts none of their units. Omitted from the JSON when
    /// empty. [`ownership_share`] leaves it empty; a server does not fill it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unread_signals: Vec<UnreadSignal>,
}

/// One signal whose shard count the store failed to give.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnreadSignal {
    #[serde(with = "text")]
    pub signal: Signal,
    pub error: String,
}

/// How many units one worker owns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerUnits {
    #[serde(with = "text")]
    pub id: Uuid,
    pub units: u64,
}

/// The unit rows of one tenant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TenantUnits {
    #[serde(with = "text")]
    pub tenant_hash: TenantHash,
    /// The enumeration neither held nor left out this tenant.
    pub unknown_tenant: bool,
    pub units: Vec<UnitRow>,
}

/// One unit and its owner, or one signal whose units are unknown.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnitRow {
    #[serde(with = "text")]
    pub signal: Signal,
    /// Absent on a `not_enumerated` row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shard: Option<u32>,
    /// Absent on a `not_enumerated` row.
    #[serde(default, with = "text_opt", skip_serializing_if = "Option::is_none")]
    pub owner: Option<Uuid>,
    /// The enumeration left this signal of the tenant out.
    pub not_enumerated: bool,
}

/// Compaction claims.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Claims {
    #[serde(flatten)]
    pub claims: ClaimRows,
    /// A request cap was reached before every recent claim was read.
    pub truncated: bool,
    /// Listed recent claims that were not read. Exact for the pages that were
    /// listed, and a lower bound when `list_incomplete` is set.
    pub not_fetched: u64,
    /// The listing stopped at its page cap, so more claims may exist.
    pub list_incomplete: bool,
}

/// The claims that were read, and counts of the listed keys that gave no row
/// for a reason other than a request cap. In the JSON these are fields of the
/// `claims` section itself, and a count of 0 is omitted. Each count covers the
/// listed pages only.
///
/// Dereferences to the rows. Collecting rows gives counts of 0.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimRows {
    #[serde(rename = "claims")]
    pub rows: Vec<ClaimRow>,
    /// Claims last written more than 24 h ago, which were not read. Can include
    /// a version-protected claim, which this build treats as held at any age.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub past_lease_cap: u64,
    /// Keys that name no work id.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub foreign_keys: u64,
    /// Claims deleted between the LIST and their GET.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub vanished: u64,
}

impl std::ops::Deref for ClaimRows {
    type Target = [ClaimRow];

    fn deref(&self) -> &[ClaimRow] {
        &self.rows
    }
}

impl FromIterator<ClaimRow> for ClaimRows {
    fn from_iter<I: IntoIterator<Item = ClaimRow>>(rows: I) -> Self {
        ClaimRows {
            rows: rows.into_iter().collect(),
            ..ClaimRows::default()
        }
    }
}

fn is_zero(count: &u64) -> bool {
    *count == 0
}

fn is_false(flag: &bool) -> bool {
    !flag
}

/// What a claim's payload says about it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClaimRowState {
    Running,
    Completed,
    /// The payload cannot be read.
    Malformed,
    /// The payload has a format version this build does not know.
    VersionProtected,
}

/// One compaction claim.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimRow {
    #[serde(with = "text")]
    pub work_id: WorkId,
    /// What the claim is for, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<ClaimUnit>,
    /// The work id matched no unit the reader knows.
    pub unidentified: bool,
    pub state: ClaimRowState,
    #[serde(default, with = "text_opt", skip_serializing_if = "Option::is_none")]
    pub owner_process_id: Option<Uuid>,
    #[serde(default, with = "text_opt", skip_serializing_if = "Option::is_none")]
    pub attempt_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub renewed_count: Option<u32>,
    /// Time since the claim was last written. Absent when unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub age_ns: Option<i64>,
    /// The lease the claim is judged by. Absent when it has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_ns: Option<i64>,
    pub lease_expired: bool,
}

/// The compaction bucket a claim covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimUnit {
    #[serde(with = "text")]
    pub tenant_hash: TenantHash,
    #[serde(with = "text")]
    pub signal: Signal,
    pub shard: u32,
    /// The ingest hour bucket.
    pub hour: u32,
}

/// What a row shows of its record's information block.
#[derive(Default)]
struct ShownInfo {
    version: Option<String>,
    mode: Option<String>,
    advertised_address: Option<String>,
    process_started_unix_ns: Option<i64>,
    rejected: bool,
}

impl ShownInfo {
    fn of(info: &InfoBlock) -> Self {
        let reported = match info {
            InfoBlock::Absent => return ShownInfo::default(),
            InfoBlock::Rejected => {
                return ShownInfo {
                    rejected: true,
                    ..ShownInfo::default()
                };
            }
            InfoBlock::Verified(reported) | InfoBlock::Unverified(reported) => reported,
        };
        let set = |value: &String| (!value.is_empty()).then(|| value.clone());
        ShownInfo {
            version: set(&reported.process.build_version),
            mode: set(&reported.process.mode),
            advertised_address: set(&reported.process.advertised_address),
            process_started_unix_ns: Some(reported.process_started_unix_ns),
            rejected: false,
        }
    }
}

/// The rows of a maintain registry read, with ages at `now_ns`: the live
/// records, the drained ones, the stale ones, then the keys that were not
/// fetched.
pub fn maintain_rows(read: &MaintainRegistryRead, now_ns: i64) -> Vec<MaintainWorker> {
    let fetched = |record: &MaintainWorkerRecord, state: MaintainWorkerState| {
        let heartbeat = (state != MaintainWorkerState::Drained).then_some(record.heartbeat_unix_ns);
        let info = ShownInfo::of(&record.info);
        MaintainWorker {
            id: record.process_id,
            state,
            verified: record.verified,
            started_unix_ns: Some(record.started_unix_ns),
            heartbeat_unix_ns: heartbeat,
            last_modified_unix_ns: None,
            age_ns: heartbeat.map(|at| now_ns.saturating_sub(at)),
            version: info.version,
            mode: info.mode,
            advertised_address: info.advertised_address,
            info_rejected: info.rejected,
        }
    };
    let unfetched = read.unfetched.iter().map(|record| {
        let modified = last_modified_unix_ns(record);
        MaintainWorker {
            id: record.process_id,
            state: MaintainWorkerState::Stale,
            verified: false,
            started_unix_ns: None,
            heartbeat_unix_ns: None,
            last_modified_unix_ns: Some(modified),
            age_ns: Some(now_ns.saturating_sub(modified)),
            version: None,
            mode: None,
            advertised_address: None,
            info_rejected: false,
        }
    });
    [
        (&read.live, MaintainWorkerState::Live),
        (&read.drained, MaintainWorkerState::Drained),
        (&read.stale, MaintainWorkerState::Stale),
    ]
    .into_iter()
    .flat_map(|(records, state)| records.iter().map(move |record| fetched(record, state)))
    .chain(unfetched)
    .collect()
}

/// The rows of a query registry read, in the order of [`maintain_rows`].
pub fn query_rows(read: &QueryRegistryRead, now_ns: i64) -> Vec<QueryWorker> {
    // A registry read returns only entries whose id is the UUID their key
    // names, so the parse drops none.
    let fetched = |entry: &QueryWorkerEntry, state: QueryWorkerState| {
        let heartbeat =
            (state != QueryWorkerState::Drained).then_some(entry.record.started_unix_ns);
        let info = ShownInfo::of(&entry.info);
        Some(QueryWorker {
            id: Uuid::parse_str(&entry.record.process_id).ok()?,
            state,
            verified: entry.verified,
            fragment_endpoint: Some(entry.record.fragment_endpoint.clone()),
            protocol_version: Some(entry.record.protocol_version),
            started_unix_ns: info.process_started_unix_ns,
            heartbeat_unix_ns: heartbeat,
            last_modified_unix_ns: None,
            age_ns: heartbeat.map(|at| now_ns.saturating_sub(at)),
            version: info.version,
            mode: info.mode,
            info_rejected: info.rejected,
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
            started_unix_ns: None,
            heartbeat_unix_ns: None,
            last_modified_unix_ns: Some(modified),
            age_ns: Some(now_ns.saturating_sub(modified)),
            version: None,
            mode: None,
            info_rejected: false,
        }
    });
    [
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
    .collect()
}

/// The rows of a gateway registry read, in the order of [`maintain_rows`].
pub fn gateway_rows(read: &GatewayRegistryRead, now_ns: i64) -> Vec<Gateway> {
    let fetched = |record: &GatewayWorkerRecord, state: GatewayState| {
        let heartbeat = (state != GatewayState::Drained).then_some(record.heartbeat_unix_ns);
        let info = ShownInfo::of(&record.info);
        Gateway {
            id: record.process_id,
            state,
            verified: record.verified,
            started_unix_ns: info.process_started_unix_ns,
            heartbeat_unix_ns: heartbeat,
            last_modified_unix_ns: None,
            age_ns: heartbeat.map(|at| now_ns.saturating_sub(at)),
            version: info.version,
            mode: info.mode,
            advertised_address: info.advertised_address,
            info_rejected: info.rejected,
        }
    };
    let unfetched = read.unfetched.iter().map(|record| {
        let modified = last_modified_unix_ns(record);
        Gateway {
            id: record.process_id,
            state: GatewayState::Stale,
            verified: false,
            started_unix_ns: None,
            heartbeat_unix_ns: None,
            last_modified_unix_ns: Some(modified),
            age_ns: Some(now_ns.saturating_sub(modified)),
            version: None,
            mode: None,
            advertised_address: None,
            info_rejected: false,
        }
    });
    [
        (&read.live, GatewayState::Live),
        (&read.drained, GatewayState::Drained),
        (&read.stale, GatewayState::Stale),
    ]
    .into_iter()
    .flat_map(|(records, state)| records.iter().map(move |record| fetched(record, state)))
    .chain(unfetched)
    .collect()
}

fn last_modified_unix_ns(record: &UnfetchedRecord) -> i64 {
    record.last_modified_unix_ms.saturating_mul(1_000_000)
}

/// Count the units each member of `live_set` owns, by [`owner`]. `units` are
/// keys as [`unit_key`](crate::worker_set::unit_key) builds them. A repeated
/// member counts once.
///
/// With no unit, every member has a count of 0 and there is no ratio. With an
/// empty live set there is no member and no ratio.
pub fn ownership_share<I>(units: I, live_set: &[Uuid]) -> OwnershipShare
where
    I: IntoIterator,
    I::Item: AsRef<[u8]>,
{
    let mut workers: Vec<WorkerUnits> = live_set
        .iter()
        .map(|id| WorkerUnits { id: *id, units: 0 })
        .collect();
    workers.sort_by_key(|worker| worker.id);
    workers.dedup_by_key(|worker| worker.id);
    for unit in units {
        let slot = owner(unit.as_ref(), live_set)
            .and_then(|id| workers.binary_search_by_key(&id, |worker| worker.id).ok())
            .and_then(|index| workers.get_mut(index));
        if let Some(worker) = slot {
            worker.units += 1;
        }
    }
    let total: u64 = workers.iter().map(|worker| worker.units).sum();
    let largest = workers.iter().map(|worker| worker.units).max().unwrap_or(0);
    let largest_over_mean =
        (total > 0).then(|| largest as f64 * workers.len() as f64 / total as f64);
    OwnershipShare {
        workers,
        largest_over_mean,
        unread_signals: Vec::new(),
    }
}

/// A value with one text form in the answer.
trait Text: Sized {
    fn to_text(&self) -> String;
    /// Accepts at least every [`to_text`](Self::to_text) output.
    fn from_text(text: &str) -> Option<Self>;

    /// The value whose text form is exactly `text`.
    fn from_exact_text(text: &str) -> Option<Self> {
        Self::from_text(text).filter(|value| value.to_text() == text)
    }
}

impl Text for Uuid {
    fn to_text(&self) -> String {
        self.to_string()
    }

    fn from_text(text: &str) -> Option<Self> {
        Uuid::parse_str(text).ok()
    }
}

impl Text for TenantHash {
    fn to_text(&self) -> String {
        self.to_hex()
    }

    fn from_text(text: &str) -> Option<Self> {
        TenantHash::from_hex(text).ok()
    }
}

impl Text for WorkId {
    fn to_text(&self) -> String {
        self.hex()
    }

    fn from_text(text: &str) -> Option<Self> {
        let mut bytes = [0u8; 32];
        hex::decode_to_slice(text, &mut bytes).ok()?;
        Some(WorkId(bytes))
    }
}

impl Text for Signal {
    fn to_text(&self) -> String {
        match self {
            Signal::Metrics => "metrics",
            Signal::Logs => "logs",
            Signal::Spans => "spans",
            Signal::Profiles => "profiles",
            Signal::Alerts => "alerts",
            Signal::Audit => "audit",
        }
        .to_string()
    }

    fn from_text(text: &str) -> Option<Self> {
        [
            Signal::Metrics,
            Signal::Logs,
            Signal::Spans,
            Signal::Profiles,
            Signal::Alerts,
            Signal::Audit,
        ]
        .into_iter()
        .find(|signal| signal.to_text() == text)
    }
}

/// `#[serde(with)]` for a [`Text`] field.
mod text {
    use serde::de::Error;
    use serde::{Deserialize, Deserializer, Serializer};

    use super::Text;

    pub fn serialize<T: Text, S: Serializer>(value: &T, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&value.to_text())
    }

    pub fn deserialize<'de, T: Text, D: Deserializer<'de>>(d: D) -> Result<T, D::Error> {
        let text = String::deserialize(d)?;
        T::from_exact_text(&text)
            .ok_or_else(|| D::Error::custom(format!("{text:?} is not in the expected form")))
    }
}

/// `#[serde(with)]` for an optional [`Text`] field.
mod text_opt {
    use serde::de::Error;
    use serde::{Deserialize, Deserializer, Serializer};

    use super::Text;

    pub fn serialize<T: Text, S: Serializer>(value: &Option<T>, s: S) -> Result<S::Ok, S::Error> {
        match value {
            Some(value) => s.serialize_some(&value.to_text()),
            None => s.serialize_none(),
        }
    }

    pub fn deserialize<'de, T: Text, D: Deserializer<'de>>(d: D) -> Result<Option<T>, D::Error> {
        match Option::<String>::deserialize(d)? {
            Some(text) => T::from_exact_text(&text)
                .map(Some)
                .ok_or_else(|| D::Error::custom(format!("{text:?} is not in the expected form"))),
            None => Ok(None),
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use crate::query_workers::QueryWorkerRecord;
    use crate::record_auth::{DRAINED_STAMP_NS, RecordReject};
    use crate::worker_info::{ProcessInfo, ReportedInfo};
    use crate::worker_set::unit_key;

    use super::*;

    const A: Uuid = Uuid::from_u128(0xA);
    const B: Uuid = Uuid::from_u128(0xB);
    const C: Uuid = Uuid::from_u128(0xC);
    const TENANT: TenantHash = TenantHash([0xAB; 16]);

    fn ok<T>(content: T) -> Section<T> {
        Section::Ok {
            read_unix_ns: 1_000,
            age_ns: 5,
            content,
        }
    }

    fn maintain_workers() -> MaintainWorkers {
        MaintainWorkers {
            key_source: KeySource::Ephemeral,
            hint: Some("started without a key file".into()),
            liveness_window_ns: 180_000_000_000,
            workers: vec![
                MaintainWorker {
                    id: A,
                    state: MaintainWorkerState::Live,
                    verified: true,
                    started_unix_ns: Some(i64::MAX),
                    heartbeat_unix_ns: Some(-1),
                    last_modified_unix_ns: None,
                    age_ns: Some(7),
                    version: Some("0.40.0".into()),
                    mode: Some("all".into()),
                    advertised_address: Some("10.0.0.1:4320".into()),
                    info_rejected: false,
                },
                MaintainWorker {
                    id: B,
                    state: MaintainWorkerState::Stale,
                    verified: false,
                    started_unix_ns: None,
                    heartbeat_unix_ns: None,
                    last_modified_unix_ns: Some(900),
                    age_ns: Some(100),
                    version: None,
                    mode: None,
                    advertised_address: None,
                    info_rejected: true,
                },
            ],
            rejects: vec![RejectedRecord {
                key: "sys/maintain/workers/x".into(),
                reason: RecordReject::BadMac,
            }],
        }
    }

    /// Every optional field present in at least one row.
    fn full() -> ClusterStatus {
        ClusterStatus {
            schema: Schema,
            responder: ok(Responder {
                id: A,
                query_worker_id: Some(B),
                mode: "all".into(),
                version: "0.40.0".into(),
                advertised_address: Some("10.0.0.1:4320".into()),
                started_unix_ns: 1,
                uptime_ns: 2,
            }),
            maintain_workers: ok(maintain_workers()),
            query_workers: ok(QueryWorkersStatus {
                liveness_window_ns: 180_000_000_000,
                workers: vec![
                    QueryWorker {
                        id: B,
                        state: QueryWorkerState::Live,
                        verified: true,
                        fragment_endpoint: Some("10.0.0.1:9443".into()),
                        protocol_version: Some(3),
                        started_unix_ns: Some(400),
                        heartbeat_unix_ns: Some(995),
                        last_modified_unix_ns: None,
                        age_ns: Some(5),
                        version: Some("0.40.0".into()),
                        mode: Some("query".into()),
                        info_rejected: false,
                    },
                    QueryWorker {
                        id: C,
                        state: QueryWorkerState::Drained,
                        verified: true,
                        fragment_endpoint: Some("10.0.0.2:9443".into()),
                        protocol_version: Some(3),
                        started_unix_ns: None,
                        heartbeat_unix_ns: None,
                        last_modified_unix_ns: None,
                        age_ns: None,
                        version: None,
                        mode: None,
                        info_rejected: true,
                    },
                ],
                rejects: vec![],
            }),
            gateways: ok(Gateways {
                liveness_window_ns: 180_000_000_000,
                workers: vec![
                    Gateway {
                        id: A,
                        state: GatewayState::Live,
                        verified: true,
                        started_unix_ns: Some(400),
                        heartbeat_unix_ns: Some(995),
                        last_modified_unix_ns: None,
                        age_ns: Some(5),
                        version: Some("0.40.0".into()),
                        mode: Some("gateway".into()),
                        advertised_address: Some("10.0.0.3:4320".into()),
                        info_rejected: false,
                    },
                    Gateway {
                        id: B,
                        state: GatewayState::Stale,
                        verified: false,
                        started_unix_ns: None,
                        heartbeat_unix_ns: None,
                        last_modified_unix_ns: Some(900),
                        age_ns: Some(100),
                        version: None,
                        mode: None,
                        advertised_address: None,
                        info_rejected: true,
                    },
                ],
                rejects: vec![RejectedRecord {
                    key: "sys/gateway/workers/x".into(),
                    reason: RecordReject::MissingMac,
                }],
            }),
            ownership: ok(Ownership {
                scope: DISCOVERY_LOOP_SCOPE.into(),
                members: OwnershipMembers::SelfOnly,
                cycle: Some(12),
                complete: false,
                tenants_left_out: 1,
                pairs_left_out: 2,
                share: OwnershipShare {
                    workers: vec![
                        WorkerUnits { id: A, units: 3 },
                        WorkerUnits { id: B, units: 1 },
                    ],
                    largest_over_mean: Some(1.5),
                    unread_signals: vec![UnreadSignal {
                        signal: Signal::Spans,
                        error: "access denied".into(),
                    }],
                },
                tenant: Some(TenantUnits {
                    tenant_hash: TENANT,
                    unknown_tenant: false,
                    units: vec![
                        UnitRow {
                            signal: Signal::Logs,
                            shard: Some(0),
                            owner: Some(A),
                            not_enumerated: false,
                        },
                        UnitRow {
                            signal: Signal::Spans,
                            shard: None,
                            owner: None,
                            not_enumerated: true,
                        },
                    ],
                }),
            }),
            claims: ok(Claims {
                claims: ClaimRows {
                    rows: vec![
                        ClaimRow {
                            work_id: WorkId([0xCD; 32]),
                            unit: Some(ClaimUnit {
                                tenant_hash: TENANT,
                                signal: Signal::Metrics,
                                shard: 3,
                                hour: 480_000,
                            }),
                            unidentified: false,
                            state: ClaimRowState::Running,
                            owner_process_id: Some(A),
                            attempt_id: Some(B),
                            renewed_count: Some(4),
                            age_ns: Some(10),
                            lease_ns: Some(300_000_000_000),
                            lease_expired: false,
                        },
                        ClaimRow {
                            work_id: WorkId([0xEF; 32]),
                            unit: None,
                            unidentified: true,
                            state: ClaimRowState::Malformed,
                            owner_process_id: None,
                            attempt_id: None,
                            renewed_count: None,
                            age_ns: None,
                            lease_ns: None,
                            lease_expired: true,
                        },
                    ],
                    past_lease_cap: 5,
                    foreign_keys: 6,
                    vanished: 7,
                },
                truncated: true,
                not_fetched: 9,
                list_incomplete: true,
            }),
        }
    }

    fn unavailable<T>(reason: Reason) -> Section<T> {
        Section::Unavailable {
            reason,
            error: None,
        }
    }

    #[test]
    fn a_full_answer_round_trips_through_json() {
        let status = full();
        let json = serde_json::to_string(&status).expect("serialize");
        let back: ClusterStatus = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(back, status);
    }

    /// The exact text of what a gateway answers, plus one degraded section that
    /// keeps its content.
    #[test]
    fn a_small_answer_has_the_pinned_json_text() {
        let status = ClusterStatus {
            schema: Schema,
            responder: ok(Responder {
                id: A,
                query_worker_id: None,
                mode: "gateway".into(),
                version: "0.40.0".into(),
                advertised_address: None,
                started_unix_ns: 1,
                uptime_ns: 999,
            }),
            maintain_workers: Section::Unavailable {
                reason: Reason::StoreError,
                error: Some("access denied".into()),
            },
            query_workers: unavailable(Reason::NotDistributedQuery),
            gateways: unavailable(Reason::AdminRoleOnly),
            ownership: Section::Degraded {
                read_unix_ns: 800,
                age_ns: 200,
                reason: Reason::StoreError,
                error: "listing failed".into(),
                content: Ownership {
                    scope: "units".into(),
                    members: OwnershipMembers::Verified,
                    cycle: Some(2),
                    complete: true,
                    tenants_left_out: 0,
                    pairs_left_out: 0,
                    share: OwnershipShare {
                        workers: vec![WorkerUnits { id: A, units: 4 }],
                        largest_over_mean: Some(1.0),
                        unread_signals: vec![],
                    },
                    tenant: Some(TenantUnits {
                        tenant_hash: TENANT,
                        unknown_tenant: true,
                        units: vec![],
                    }),
                },
            },
            claims: unavailable(Reason::NotMaintaining),
        };
        let json = serde_json::to_string(&status).expect("serialize");
        let a = "00000000-0000-0000-0000-00000000000a";
        let tenant = "abababababababababababababababab";
        assert_eq!(
            json,
            format!(
                concat!(
                    r#"{{"schema":2,"#,
                    r#""responder":{{"status":"ok","read_unix_ns":1000,"age_ns":5,"id":"{a}","#,
                    r#""mode":"gateway","version":"0.40.0","started_unix_ns":1,"uptime_ns":999}},"#,
                    r#""maintain_workers":{{"status":"unavailable","reason":"store_error","#,
                    r#""error":"access denied"}},"#,
                    r#""query_workers":{{"status":"unavailable","#,
                    r#""reason":"not_distributed_query"}},"#,
                    r#""gateways":{{"status":"unavailable","reason":"admin_role_only"}},"#,
                    r#""ownership":{{"status":"degraded","read_unix_ns":800,"age_ns":200,"#,
                    r#""reason":"store_error","error":"listing failed","scope":"units","#,
                    r#""members":"verified","cycle":2,"complete":true,"tenants_left_out":0,"#,
                    r#""pairs_left_out":0,"workers":[{{"id":"{a}","units":4}}],"#,
                    r#""largest_over_mean":1.0,"tenant":{{"tenant_hash":"{tenant}","#,
                    r#""unknown_tenant":true,"units":[]}}}},"#,
                    r#""claims":{{"status":"unavailable","reason":"not_maintaining"}}}}"#,
                ),
                a = a,
                tenant = tenant,
            )
        );
        let back: ClusterStatus = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(back, status);
    }

    /// A server's rows, collected, serialize to the four fields the route has
    /// always answered; each count of a bucket listing appears beside them only
    /// when it is not zero.
    #[test]
    fn claim_counts_are_omitted_at_zero_and_flat_otherwise() {
        let mut claims = Claims {
            claims: std::iter::empty().collect(),
            truncated: false,
            not_fetched: 0,
            list_incomplete: false,
        };
        let json = |claims: &Claims| {
            let text = serde_json::to_string(&ok(claims.clone())).expect("serialize");
            let back: Section<Claims> = serde_json::from_str(&text).expect("deserialize");
            assert_eq!(back, ok(claims.clone()));
            text
        };
        assert_eq!(
            json(&claims),
            r#"{"status":"ok","read_unix_ns":1000,"age_ns":5,"claims":[],"truncated":false,"not_fetched":0,"list_incomplete":false}"#
        );
        claims.claims.past_lease_cap = 5;
        claims.claims.foreign_keys = 6;
        claims.claims.vanished = 7;
        assert_eq!(
            json(&claims),
            r#"{"status":"ok","read_unix_ns":1000,"age_ns":5,"claims":[],"past_lease_cap":5,"foreign_keys":6,"vanished":7,"truncated":false,"not_fetched":0,"list_incomplete":false}"#
        );
    }

    /// A server's share, from [`ownership_share`], keeps the text the route has
    /// always answered; an unread signal is a field of the section itself.
    #[test]
    fn unread_signals_are_omitted_when_empty_and_flat_otherwise() {
        let mut ownership = Ownership {
            scope: "units".into(),
            members: OwnershipMembers::Verified,
            cycle: None,
            complete: false,
            tenants_left_out: 1,
            pairs_left_out: 1,
            share: ownership_share(std::iter::empty::<Vec<u8>>(), &[]),
            tenant: None,
        };
        let json = |ownership: &Ownership| {
            let text = serde_json::to_string(&ok(ownership.clone())).expect("serialize");
            let back: Section<Ownership> = serde_json::from_str(&text).expect("deserialize");
            assert_eq!(back, ok(ownership.clone()));
            text
        };
        assert_eq!(
            json(&ownership),
            r#"{"status":"ok","read_unix_ns":1000,"age_ns":5,"scope":"units","members":"verified","complete":false,"tenants_left_out":1,"pairs_left_out":1,"workers":[]}"#
        );
        ownership.share.unread_signals = vec![UnreadSignal {
            signal: Signal::Logs,
            error: "access denied".into(),
        }];
        assert_eq!(
            json(&ownership),
            r#"{"status":"ok","read_unix_ns":1000,"age_ns":5,"scope":"units","members":"verified","complete":false,"tenants_left_out":1,"pairs_left_out":1,"workers":[],"unread_signals":[{"signal":"logs","error":"access denied"}]}"#
        );
    }

    fn reported(address: &str) -> ReportedInfo {
        ReportedInfo {
            process: ProcessInfo {
                build_version: "0.42.0".into(),
                mode: "maintain".into(),
                advertised_address: address.into(),
            },
            process_started_unix_ns: 300,
        }
    }

    fn maintain_read(id: Uuid, heartbeat_unix_ns: i64, info: InfoBlock) -> MaintainWorkerRecord {
        MaintainWorkerRecord {
            process_id: id,
            started_unix_ns: 300,
            heartbeat_unix_ns,
            verified: !matches!(info, InfoBlock::Unverified(_)),
            info,
        }
    }

    fn query_read(id: Uuid, stamp: i64, info: InfoBlock) -> QueryWorkerEntry {
        QueryWorkerEntry {
            record: QueryWorkerRecord {
                process_id: id.to_string(),
                fragment_endpoint: "10.0.0.1:9443".into(),
                protocol_version: 3,
                started_unix_ns: stamp,
            },
            verified: !matches!(info, InfoBlock::Unverified(_)),
            info,
        }
    }

    fn row_texts<T: Serialize + serde::de::DeserializeOwned + PartialEq + std::fmt::Debug>(
        rows: &[T],
    ) -> Vec<String> {
        rows.iter()
            .map(|row| {
                let text = serde_json::to_string(row).expect("serialize");
                let back: T = serde_json::from_str(&text).expect("deserialize");
                assert_eq!(&back, row);
                text
            })
            .collect()
    }

    fn unfetched(id: Uuid) -> UnfetchedRecord {
        UnfetchedRecord {
            key: "unread".into(),
            process_id: id,
            last_modified_unix_ms: 0,
        }
    }

    /// The exact text of the row each kind of maintain record gives: with a
    /// verified, an absent, a rejected and an unverified block, drained, and not
    /// fetched.
    #[test]
    fn maintain_rows_have_the_pinned_json_text() {
        let read = MaintainRegistryRead {
            live: vec![
                maintain_read(A, 900, InfoBlock::Verified(reported("[fd00::1]:4320"))),
                maintain_read(A, 900, InfoBlock::Verified(reported(""))),
                maintain_read(A, 900, InfoBlock::Absent),
                maintain_read(A, 900, InfoBlock::Rejected),
                maintain_read(A, 900, InfoBlock::Unverified(reported("host"))),
            ],
            drained: vec![maintain_read(
                B,
                DRAINED_STAMP_NS,
                InfoBlock::Verified(reported("host")),
            )],
            stale: vec![maintain_read(C, 1, InfoBlock::Absent)],
            unfetched: vec![unfetched(C)],
            ..MaintainRegistryRead::default()
        };
        let live = r#"{"id":"00000000-0000-0000-0000-00000000000a","state":"live","verified":true,"started_unix_ns":300,"heartbeat_unix_ns":900,"age_ns":100"#;
        assert_eq!(
            row_texts(&maintain_rows(&read, 1_000)),
            [
                format!(
                    r#"{live},"version":"0.42.0","mode":"maintain","advertised_address":"[fd00::1]:4320"}}"#
                ),
                format!(r#"{live},"version":"0.42.0","mode":"maintain"}}"#),
                format!("{live}}}"),
                format!(r#"{live},"info_rejected":true}}"#),
                format!(
                    r#"{},"version":"0.42.0","mode":"maintain","advertised_address":"host"}}"#,
                    live.replace("true", "false")
                ),
                r#"{"id":"00000000-0000-0000-0000-00000000000b","state":"drained","verified":true,"started_unix_ns":300,"version":"0.42.0","mode":"maintain","advertised_address":"host"}"#
                    .to_string(),
                r#"{"id":"00000000-0000-0000-0000-00000000000c","state":"stale","verified":true,"started_unix_ns":300,"heartbeat_unix_ns":1,"age_ns":999}"#
                    .to_string(),
                r#"{"id":"00000000-0000-0000-0000-00000000000c","state":"stale","verified":false,"last_modified_unix_ns":0,"age_ns":1000}"#
                    .to_string(),
            ]
        );
    }

    /// As above for a query worker, whose start time comes from the block alone
    /// and is not the record's heartbeat stamp.
    #[test]
    fn query_rows_have_the_pinned_json_text() {
        let read = QueryRegistryRead {
            live: vec![
                query_read(A, 900, InfoBlock::Verified(reported(""))),
                query_read(A, 900, InfoBlock::Absent),
                query_read(A, 900, InfoBlock::Rejected),
                query_read(A, 900, InfoBlock::Unverified(reported(""))),
            ],
            drained: vec![query_read(
                B,
                DRAINED_STAMP_NS,
                InfoBlock::Verified(reported("")),
            )],
            stale: vec![query_read(C, 1, InfoBlock::Absent)],
            unfetched: vec![unfetched(C)],
            ..QueryRegistryRead::default()
        };
        let row = |id: &str, state: &str, verified: bool, rest: &str| {
            format!(
                r#"{{"id":"00000000-0000-0000-0000-00000000000{id}","state":"{state}","verified":{verified},{rest}}}"#
            )
        };
        let record = r#""fragment_endpoint":"10.0.0.1:9443","protocol_version":3"#;
        let known = format!(
            r#"{record},"started_unix_ns":300,"heartbeat_unix_ns":900,"age_ns":100,"version":"0.42.0","mode":"maintain""#
        );
        let bare = format!(r#"{record},"heartbeat_unix_ns":900,"age_ns":100"#);
        assert_eq!(
            row_texts(&query_rows(&read, 1_000)),
            [
                row("a", "live", true, &known),
                row("a", "live", true, &bare),
                row(
                    "a",
                    "live",
                    true,
                    &format!(r#"{bare},"info_rejected":true"#)
                ),
                row("a", "live", false, &known),
                row(
                    "b",
                    "drained",
                    true,
                    &format!(
                        r#"{record},"started_unix_ns":300,"version":"0.42.0","mode":"maintain""#
                    )
                ),
                row(
                    "c",
                    "stale",
                    true,
                    &format!(r#"{record},"heartbeat_unix_ns":1,"age_ns":999"#)
                ),
                row(
                    "c",
                    "stale",
                    false,
                    r#""last_modified_unix_ns":0,"age_ns":1000"#
                ),
            ]
        );
    }

    /// As above for a gateway process, whose start time comes from the block
    /// alone. An unfetched key has neither a heartbeat nor a start time and is
    /// not verified.
    #[test]
    fn gateway_rows_have_the_pinned_json_text() {
        let record = |id, heartbeat_unix_ns, verified, info| GatewayWorkerRecord {
            process_id: id,
            heartbeat_unix_ns,
            verified,
            info,
        };
        let read = GatewayRegistryRead {
            live: vec![
                record(
                    A,
                    900,
                    true,
                    InfoBlock::Verified(reported("[fd00::1]:4320")),
                ),
                record(A, 900, true, InfoBlock::Verified(reported(""))),
                record(A, 900, true, InfoBlock::Absent),
                record(A, 900, false, InfoBlock::Rejected),
                record(A, 900, false, InfoBlock::Unverified(reported("host"))),
            ],
            drained: vec![
                record(
                    B,
                    DRAINED_STAMP_NS,
                    true,
                    InfoBlock::Verified(reported("host")),
                ),
                record(B, DRAINED_STAMP_NS, false, InfoBlock::Rejected),
            ],
            stale: vec![record(C, 1, true, InfoBlock::Verified(reported("")))],
            unfetched: vec![unfetched(C)],
            rejects: vec![],
        };
        let row = |id: &str, state: &str, verified: bool, rest: &str| {
            format!(
                r#"{{"id":"00000000-0000-0000-0000-00000000000{id}","state":"{state}","verified":{verified}{rest}}}"#
            )
        };
        let beat = r#","heartbeat_unix_ns":900,"age_ns":100"#;
        let start = r#","started_unix_ns":300"#;
        let block = r#","version":"0.42.0","mode":"maintain""#;
        let at = |address: &str| format!(r#"{block},"advertised_address":"{address}""#);
        let rejected = r#","info_rejected":true"#;
        assert_eq!(
            row_texts(&gateway_rows(&read, 1_000)),
            [
                row(
                    "a",
                    "live",
                    true,
                    &format!("{start}{beat}{}", at("[fd00::1]:4320"))
                ),
                row("a", "live", true, &format!("{start}{beat}{block}")),
                row("a", "live", true, beat),
                row("a", "live", false, &format!("{beat}{rejected}")),
                row("a", "live", false, &format!("{start}{beat}{}", at("host"))),
                row("b", "drained", true, &format!("{start}{}", at("host"))),
                row("b", "drained", false, rejected),
                row(
                    "c",
                    "stale",
                    true,
                    &format!(r#"{start},"heartbeat_unix_ns":1,"age_ns":999{block}"#)
                ),
                row(
                    "c",
                    "stale",
                    false,
                    r#","last_modified_unix_ns":0,"age_ns":1000"#
                ),
            ]
        );
    }

    #[test]
    fn the_responder_has_the_pinned_json_text() {
        let mut responder = Responder {
            id: A,
            query_worker_id: Some(B),
            mode: "all".into(),
            version: "0.42.0".into(),
            advertised_address: Some("host:4320".into()),
            started_unix_ns: 1,
            uptime_ns: 2,
        };
        let start = r#"{"id":"00000000-0000-0000-0000-00000000000a","query_worker_id":"00000000-0000-0000-0000-00000000000b","mode":"all","version":"0.42.0""#;
        assert_eq!(
            row_texts(std::slice::from_ref(&responder)),
            [format!(
                r#"{start},"advertised_address":"host:4320","started_unix_ns":1,"uptime_ns":2}}"#
            )]
        );
        responder.advertised_address = None;
        assert_eq!(
            row_texts(&[responder]),
            [format!(r#"{start},"started_unix_ns":1,"uptime_ns":2}}"#)]
        );
    }

    #[test]
    fn a_degraded_section_keeps_its_content_and_every_reason_has_its_name() {
        for (reason, name) in [
            (Reason::NotMaintaining, "not_maintaining"),
            (Reason::NotDistributedQuery, "not_distributed_query"),
            (Reason::NotReadYet, "not_read_yet"),
            (Reason::StoreError, "store_error"),
            (Reason::CyclePanicked, "cycle_panicked"),
            (Reason::NoServer, "no_server"),
            (Reason::NeedsTenant, "needs_tenant"),
            (Reason::AdminRoleOnly, "admin_role_only"),
        ] {
            let gone: Section<MaintainWorkers> = unavailable(reason);
            assert_eq!(
                serde_json::to_string(&gone).expect("serialize"),
                format!(r#"{{"status":"unavailable","reason":"{name}"}}"#)
            );

            let degraded = Section::Degraded {
                read_unix_ns: 10,
                age_ns: 1,
                reason,
                error: "boom".into(),
                content: maintain_workers(),
            };
            let value = serde_json::to_value(&degraded).expect("serialize");
            assert_eq!(value["status"], "degraded");
            assert_eq!(value["reason"], name);
            assert_eq!(value["error"], "boom");
            assert_eq!(value["read_unix_ns"], 10);
            assert_eq!(value["key_source"], "ephemeral");
            assert_eq!(value["workers"][1]["id"], B.to_string());
            assert_eq!(value["workers"][1]["verified"], false);
            assert_eq!(value["rejects"][0]["reason"], "bad_mac");
            let back: Section<MaintainWorkers> =
                serde_json::from_value(value).expect("deserialize");
            assert_eq!(back, degraded);
        }
    }

    /// A schema, reason, id, hash or signal outside the shape is refused.
    #[test]
    fn values_outside_the_shape_are_refused() {
        let json = serde_json::to_string(&full()).expect("serialize");
        for (from, to) in [
            (r#""schema":2"#, r#""schema":1"#),
            (r#""schema":2"#, r#""schema":3"#),
            (r#""status":"ok""#, r#""status":"fine""#),
            (r#""reason":"bad_mac""#, r#""reason":"other""#),
            (
                r#""id":"00000000-0000-0000-0000-00000000000a""#,
                r#""id":"0000000000000000000000000000000a""#,
            ),
            (r#""tenant_hash":"abababab"#, r#""tenant_hash":"ABababab"#),
            (r#""work_id":"cdcd"#, r#""work_id":"cd"#),
            (r#""signal":"logs""#, r#""signal":"log""#),
        ] {
            assert!(json.contains(from), "{from} is in the answer");
            let bad = json.replacen(from, to, 1);
            serde_json::from_str::<ClusterStatus>(&bad).expect_err(to);
        }
    }

    #[test]
    fn every_signal_has_one_text_form() {
        for (signal, name) in [
            (Signal::Metrics, "metrics"),
            (Signal::Logs, "logs"),
            (Signal::Spans, "spans"),
            (Signal::Profiles, "profiles"),
            (Signal::Alerts, "alerts"),
            (Signal::Audit, "audit"),
        ] {
            assert_eq!(signal.to_text(), name);
            assert_eq!(Signal::from_exact_text(name), Some(signal));
        }
    }

    /// Owners recomputed here from the documented weight,
    /// `blake3(unit_key || process_id)`, give the counts; the ratio is the
    /// largest count over 12 units / 3 workers.
    #[test]
    fn ownership_share_counts_units_and_skew_exactly() {
        let units: Vec<Vec<u8>> = (0..12)
            .map(|shard| unit_key(&TENANT, Signal::Metrics, shard))
            .collect();
        let owned = |id: Uuid| {
            let weight =
                |unit: &[u8], w: Uuid| *blake3::hash(&[unit, w.as_bytes()].concat()).as_bytes();
            units
                .iter()
                .filter(|unit| {
                    [A, B, C]
                        .into_iter()
                        .all(|other| weight(unit, id) >= weight(unit, other))
                })
                .count() as u64
        };
        assert_eq!([owned(A), owned(B), owned(C)], PINNED);

        // Out of order and with a repeat: the result is sorted and counts C once.
        let share = ownership_share(&units, &[C, A, B, C]);
        assert_eq!(
            share,
            OwnershipShare {
                workers: vec![
                    WorkerUnits {
                        id: A,
                        units: PINNED[0]
                    },
                    WorkerUnits {
                        id: B,
                        units: PINNED[1]
                    },
                    WorkerUnits {
                        id: C,
                        units: PINNED[2]
                    },
                ],
                largest_over_mean: Some(PINNED_RATIO),
                unread_signals: vec![],
            }
        );

        let alone = ownership_share(&units, &[B]);
        assert_eq!(alone.workers, [WorkerUnits { id: B, units: 12 }]);
        assert_eq!(alone.largest_over_mean, Some(1.0));
    }

    #[test]
    fn ownership_share_of_nothing_has_no_ratio() {
        let none: [Vec<u8>; 0] = [];
        assert_eq!(
            ownership_share(&none, &[B, A]),
            OwnershipShare {
                workers: vec![
                    WorkerUnits { id: A, units: 0 },
                    WorkerUnits { id: B, units: 0 },
                ],
                largest_over_mean: None,
                unread_signals: vec![],
            }
        );
        let one = [unit_key(&TENANT, Signal::Logs, 0)];
        assert_eq!(ownership_share(&one, &[]), OwnershipShare::default());
        assert_eq!(ownership_share(&none, &[]), OwnershipShare::default());
    }

    const PINNED: [u64; 3] = [1, 5, 6];
    const PINNED_RATIO: f64 = 1.5;
}
