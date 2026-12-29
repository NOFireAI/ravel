//! The cluster status answer (ADR-5647 decision 2): the JSON shape the admin
//! route and `ravel-cli cluster status --json` share, and the ownership share
//! calculation behind its `ownership` section. Nothing here touches a store.
//!
//! In the JSON, ids are hyphenated UUID strings, tenant hashes and work ids are
//! lowercase hex, signals are their lowercase names, and times and durations
//! are integer nanoseconds. An absent optional field is omitted, not `null`.

use ravel_types::{Signal, TenantHash};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::claim::WorkId;
use crate::record_auth::RejectedRecord;
use crate::worker_set::owner;

/// The `schema` value of [`ClusterStatus`].
pub const CLUSTER_STATUS_SCHEMA: u32 = 1;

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

/// Whether a maintain worker's record is inside the liveness window.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MaintainWorkerState {
    Live,
    Stale,
}

/// One maintain worker.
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
    /// Absent for a key that was not fetched.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub heartbeat_unix_ns: Option<i64>,
    /// The key's modification time, for a key that was not fetched.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_modified_unix_ns: Option<i64>,
    /// Age of the heartbeat, or of the modification time of a key that was not
    /// fetched.
    pub age_ns: i64,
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

/// One query worker. It has no start time: `QueryWorkerRecord` re-stamps
/// `started_unix_ns` on every heartbeat, so that value is the heartbeat here.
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
    /// Absent for a drained record and for a key that was not fetched.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub heartbeat_unix_ns: Option<i64>,
    /// The key's modification time, for a key that was not fetched.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_modified_unix_ns: Option<i64>,
    /// Absent for a drained record, which carries no time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub age_ns: Option<i64>,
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

/// How evenly a live set shares a list of units.
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct OwnershipShare {
    /// Every member of the live set, sorted by id, those that own nothing
    /// included.
    pub workers: Vec<WorkerUnits>,
    /// The largest unit count over the mean unit count: 1 is an even split.
    /// Absent when there is no worker or no unit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub largest_over_mean: Option<f64>,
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
    pub claims: Vec<ClaimRow>,
    /// A request cap was reached before every recent claim was read.
    pub truncated: bool,
    /// Listed recent claims that were not read. A lower bound when
    /// `list_incomplete` is set.
    pub not_fetched: u64,
    /// The listing stopped at its page cap, so more claims may exist.
    pub list_incomplete: bool,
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
