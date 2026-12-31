//! Worker membership and rendezvous-hash work partitioning (ADR-0065
//! decisions 1 and 2, epic EI).
//!
//! # Membership via per-process heartbeat keys (decision 1)
//!
//! Each maintain-role process writes, every heartbeat interval `H`
//! (default 60s), a signed [`WorkerHeartbeat`] to the key named by its own
//! process id:
//!
//! ```text
//! sys/maintain/workers/<process_id>
//! ```
//!
//! `process_id` is a UUID generated once at construction (the ADR-0057
//! convention). No other maintain process writes that key, but the maintain
//! role's S3 grant lets any holder of the role write or delete it, so the key
//! name proves nothing on its own. The write is [`PutMode::Overwrite`]: no CAS,
//! no contention between members. On the same cadence each process lists
//! `sys/maintain/workers/` and GETs siblings; the **live set** is itself plus
//! every sibling whose record authenticates (ADR-3130) and whose
//! `heartbeat_unix_ns` is within `liveness_factor * H` (default `3 * H`) of the
//! reader's own clock. A stale worker is treated as gone -- its work is taken
//! over, and if it was merely slow the overlap is idempotent (the same
//! fail-open direction ADR-0057 chose, so a slow heartbeat anywhere never
//! freezes maintenance everywhere).
//!
//! # Authenticated records (ADR-3130)
//!
//! A [`WorkerSet`] is identity only and is built in every mode. Writing a
//! heartbeat and reading the live set take a [`MaintainMembership`], which can
//! only be built from a non-empty [`MaintainRecordKeys`] (the
//! `--maintain-key-file` keys). The record carries
//! `mac = blake3::keyed_hash(record_key, claim)` with
//! `record_key = blake3::derive_key(`[`MAINTAIN_RECORD_KEY_CONTEXT`]`,
//! file_key)`; the first key mints and any key verifies. A reader skips its own
//! key, a key that is not a UUID, and a key whose LIST modification time is
//! outside the liveness window, without counting them. It does not count a
//! drained worker either (below). Every other sibling it does not admit is
//! counted once, under the first [`RecordReject`] it fails, in
//! this order: `oversize` (the GET is a range read of [`MAX_RECORD_BYTES`] plus
//! one byte), `malformed` (undecodable, or a body `process_id` that is not the
//! key's), `missing_mac` (no MAC, or a `format_version` other than 2),
//! `bad_mac`, then `stale_stamp`. A principal holding the maintain role's
//! write grant but not the key file can no longer add a member; it can still
//! overwrite or delete a real member's record and so evict it from the other
//! members' live sets.
//!
//! # Information block and drained stamp (ADR-5812)
//!
//! A record can carry an information block (release, mode, address) with its own
//! MAC under [`MAINTAIN_INFO_KEY_CONTEXT`]. The reader decides on the record
//! from fields 1 to 5 alone and looks at the block afterwards, so a bad block
//! is reported as [`InfoBlock::Rejected`] on a record that is admitted or not
//! exactly as it would be without one, and counts no reject. A record stamped
//! [`DRAINED_STAMP_NS`] that passes the checks up to `bad_mac` belongs to a
//! worker that stopped on purpose ([`WorkerSet::mark_drained`]): it is outside
//! the live set and counts no reject either. No process writes the block or the
//! stamp yet.
//!
//! # Work partitioning via rendezvous hash (decision 2)
//!
//! The unit of ownership is `(tenant_hash, signal, shard)` -- the exact unit
//! `run_tick` iterates. For each unit every worker independently computes
//!
//! ```text
//! owner(unit) = argmax over w in live_set of blake3(unit_key || w.as_bytes())
//! ```
//!
//! and the supervisor's discovery cycle simply skips units it does not own.
//! Rendezvous (highest-random-weight) hashing needs no coordination state, no
//! assignment object, and no leader; every worker with the same live set
//! computes the same owner, and a membership change moves only the departed or
//! arrived worker's units. With one replica the live set is `{self}` and
//! behavior is byte-for-byte the pre-ADR-0065 unconditional walk.
//!
//! This is deliberately **not** called a lease: the existing
//! `ravel_maintain::sweep::LeaseCheck` trait is the GC reader-protection gate, a
//! different concept, and the two must not blur (ADR-0065 decision 1). The
//! vocabulary here is `WorkerSet`, `live_set`, `owner`, `owns`.
//!
//! # Bounding the prefix (issue #1679)
//!
//! A heartbeat key is named by a `process_id` generated fresh per process and
//! nothing deleted it, so `sys/maintain/workers/` accumulated one key for every
//! maintain process that ever ran and [`WorkerSet::live_set`] paid a GET for
//! each of them on every heartbeat. Two bounds keep that proportional to the
//! live fleet, matching what `ravel_ingest::reconcile` does for the admission
//! snapshots:
//!
//! - `live_set` skips the GET for a key the LIST result already shows as older
//!   than the liveness window ([`mtime_stale`]). A heartbeat's
//!   `heartbeat_unix_ns` is stamped no later than the write that set the
//!   modification time, so a key that looks past the window by its modification
//!   time can only hold a stamp at least as old.
//! - A key past the *reap horizon* ([`reap_horizon_ns`]: the liveness window
//!   widened by [`REAP_WINDOW_FACTOR`]) is deleted, which bounds the LIST
//!   itself. The extra width is the clock-skew margin between the object
//!   store's clock (which sets the modification time) and the reader's.
//!   [`WorkerSet::live_set_read`] returns those keys from the SAME listing it
//!   makes for the live set, and the maintenance loop's heartbeat tick deletes
//!   them through [`WorkerSet::reap_keys`], so the reap costs no listing of its
//!   own. [`WorkerSet::reap_dead_workers`] is the standalone form for a caller
//!   that is not already reading the live set, and it does pay one listing.
//!   Reaping is idempotent and costs a live-but-skewed worker at most one
//!   heartbeat interval of invisibility, since it rewrites its key every `H`.
//!
//! A backend reporting no usable modification time (`<= 0`) gets neither
//! treatment: its keys are read as before and never reaped.

use std::sync::Arc;
use std::time::Duration;

use prost::Message;
use ravel_object_store::{
    ObjectMeta, ObjectStoreBackend, PutMode, PutOptions, StoreError, list_all,
};
use ravel_proto::sys::v1::{WorkerHeartbeat, WorkerInfo};
use ravel_types::{Signal, TenantHash};
use uuid::Uuid;

use futures::stream::{self, StreamExt};

pub use crate::record_auth::{
    DRAINED_STAMP_NS, MAX_RECORD_BYTES, RecordReject, RecordRejectMetrics, RejectedRecord,
    UnfetchedRecord,
};
use crate::record_auth::{DerivedKeys, read_bounded};
use crate::worker_info::{InfoBlock, ProcessInfo, ProcessInfoTooLong, ReportedInfo};

/// Default heartbeat interval `H` (ADR-0065 decision 1): 60 seconds.
pub const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(60);

/// Default liveness factor: a sibling whose heartbeat is older than
/// `LIVENESS_FACTOR * H` at read time is treated as gone (ADR-0065 decision 1,
/// "within `3 * H`"). One factor wider than ADR-0057's `2 * R` to absorb skew
/// plus write jitter; a config knob, not a contract.
pub const DEFAULT_LIVENESS_FACTOR: u32 = 3;

/// Default bounded intra-process unit concurrency (ADR-0065 decision 2's
/// stuck-owner mitigation): at most this many owned units are maintained at
/// once, so one pathological unit cannot starve the rest of a process's
/// ownership.
pub const DEFAULT_UNIT_CONCURRENCY: usize = 4;

/// The one [`WorkerHeartbeat`] `format_version` this build writes and admits
/// (ADR-3130 decision 2). A sibling record with any other version is rejected
/// as [`RecordReject::MissingMac`]: version 1 carried no MAC.
pub const HEARTBEAT_FORMAT_VERSION: u32 = 2;

/// The `blake3::derive_key` context maintain-worker record keys are derived
/// under (ADR-3130 decision 2). The query-worker registry derives under its own
/// context, so a query record MAC never verifies as a maintain one even when a
/// deployment reuses one key file for both.
pub const MAINTAIN_RECORD_KEY_CONTEXT: &str = "ravel maintain worker record v1";

/// The `blake3::derive_key` context maintain memo snapshot keys are derived
/// under (ADR-3130, memo snapshot amendment). Distinct from
/// [`MAINTAIN_RECORD_KEY_CONTEXT`], so a memo MAC never verifies as a heartbeat
/// record MAC, or the reverse, under the same `--maintain-key-file` key.
pub const MAINTAIN_MEMO_KEY_CONTEXT: &str = "ravel maintain memo snapshot v1";

/// The `blake3::derive_key` context maintain information block keys are derived
/// under (ADR-5812 decision 1). Distinct from the two above, so a block MAC
/// never verifies as a record or memo MAC under the same `--maintain-key-file`
/// key, or the reverse.
pub const MAINTAIN_INFO_KEY_CONTEXT: &str = "ravel maintain worker info v1";

/// The maintain-worker record keys of one process (ADR-3130 decision 1): one
/// per `--maintain-key-file` key, each
/// `blake3::derive_key(MAINTAIN_RECORD_KEY_CONTEXT, file_key)`. The first
/// mints; a record verifies under any of them. Never empty.
///
/// It also holds the memo snapshot keys derived from the same file keys under
/// [`MAINTAIN_MEMO_KEY_CONTEXT`] ([`Self::memo_mac`], [`Self::memo_verifies`]),
/// and the information block keys derived under [`MAINTAIN_INFO_KEY_CONTEXT`].
#[derive(Clone)]
pub struct MaintainRecordKeys {
    keys: DerivedKeys,
    info: DerivedKeys,
    memo: DerivedKeys,
}

/// [`MaintainRecordKeys::from_file_keys`] was given no key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NoMaintainRecordKeys;

impl std::fmt::Display for NoMaintainRecordKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("maintain-worker record keys need at least one maintain key")
    }
}

impl std::error::Error for NoMaintainRecordKeys {}

impl MaintainRecordKeys {
    /// Derive one record key per maintain file key, in order.
    pub fn from_file_keys(file_keys: &[[u8; 32]]) -> Result<Self, NoMaintainRecordKeys> {
        let keys = DerivedKeys::derive(MAINTAIN_RECORD_KEY_CONTEXT, file_keys)
            .ok_or(NoMaintainRecordKeys)?;
        let memo = DerivedKeys::derive(MAINTAIN_MEMO_KEY_CONTEXT, file_keys)
            .ok_or(NoMaintainRecordKeys)?;
        let info = DerivedKeys::derive(MAINTAIN_INFO_KEY_CONTEXT, file_keys)
            .ok_or(NoMaintainRecordKeys)?;
        Ok(MaintainRecordKeys { keys, info, memo })
    }

    /// The memo snapshot MAC of `claim` under the first file key's memo key.
    pub fn memo_mac(&self, claim: &[u8]) -> [u8; 32] {
        *self.memo.mac(claim).as_bytes()
    }

    /// Whether `mac` is the memo snapshot MAC of `claim` under any file key's
    /// memo key, compared in constant time. A `mac` that is not 32 bytes never
    /// verifies.
    pub fn memo_verifies(&self, claim: &[u8], mac: &[u8]) -> bool {
        let Ok(mac) = <[u8; 32]>::try_from(mac) else {
            return false;
        };
        self.memo.verifies(claim, &blake3::Hash::from_bytes(mac))
    }

    /// How many keys verify.
    pub fn len(&self) -> usize {
        self.keys.len()
    }

    /// Always `false`: a `MaintainRecordKeys` cannot be built empty.
    pub fn is_empty(&self) -> bool {
        self.keys.len() == 0
    }
}

impl std::fmt::Debug for MaintainRecordKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MaintainRecordKeys")
            .field("keys", &self.keys.len())
            .finish()
    }
}

/// What a [`WorkerSet`] needs to take part in membership (ADR-3130 decision 3):
/// the record keys that sign its heartbeat and verify its siblings', and the
/// reject counters every live-set read through this handle counts into. Clones
/// share the counters, so the heartbeat task and scrub report one family.
#[derive(Debug, Clone)]
pub struct MaintainMembership {
    keys: MaintainRecordKeys,
    rejects: Arc<RecordRejectMetrics>,
}

impl MaintainMembership {
    /// A membership handle with fresh, zeroed reject counters.
    pub fn new(keys: MaintainRecordKeys) -> Self {
        MaintainMembership {
            keys,
            rejects: Arc::new(RecordRejectMetrics::new()),
        }
    }

    /// The same handle counting into `rejects`.
    pub fn with_record_rejects(mut self, rejects: Arc<RecordRejectMetrics>) -> Self {
        self.rejects = rejects;
        self
    }

    /// The reject counters this handle's live-set reads count into.
    pub fn record_rejects(&self) -> &Arc<RecordRejectMetrics> {
        &self.rejects
    }

    /// The record keys this handle signs and verifies with.
    pub fn keys(&self) -> &MaintainRecordKeys {
        &self.keys
    }
}

/// The bytes a heartbeat MAC covers (ADR-3130 decision 2), built from field
/// values because protobuf encoding is not canonical: `format_version` (u32
/// BE), `process_id` (u64 BE length, then the bytes), `started_unix_ns` (i64
/// BE), `heartbeat_unix_ns` (i64 BE).
fn heartbeat_claim(fields: &MembershipFields) -> Vec<u8> {
    let mut claim = Vec::with_capacity(4 + 8 + fields.process_id.len() + 8 + 8);
    claim.extend_from_slice(&fields.format_version.to_be_bytes());
    push_sized(&mut claim, &fields.process_id);
    claim.extend_from_slice(&fields.started_unix_ns.to_be_bytes());
    claim.extend_from_slice(&fields.heartbeat_unix_ns.to_be_bytes());
    claim
}

/// The bytes an information block MAC covers (ADR-5812 decision 1), built from
/// field values: the record's `process_id` (u64 BE length, then the bytes),
/// `started_unix_ns` and `heartbeat_unix_ns` (i64 BE each), then the block's
/// `info_version` (u32 BE), `build_version`, `mode` and `advertised_address`
/// (each a u64 BE length, then the bytes) and `process_started_unix_ns` (i64
/// BE). The id and both stamps tie a block to the one record it was written in.
fn info_claim(fields: &MembershipFields, info: &WorkerInfo) -> Vec<u8> {
    let mut claim = Vec::new();
    push_sized(&mut claim, &fields.process_id);
    claim.extend_from_slice(&fields.started_unix_ns.to_be_bytes());
    claim.extend_from_slice(&fields.heartbeat_unix_ns.to_be_bytes());
    claim.extend_from_slice(&info.info_version.to_be_bytes());
    push_sized(&mut claim, info.build_version.as_bytes());
    push_sized(&mut claim, info.mode.as_bytes());
    push_sized(&mut claim, info.advertised_address.as_bytes());
    claim.extend_from_slice(&info.process_started_unix_ns.to_be_bytes());
    claim
}

fn push_sized(claim: &mut Vec<u8>, bytes: &[u8]) {
    let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    claim.extend_from_slice(&len.to_be_bytes());
    claim.extend_from_slice(bytes);
}

/// Fields 1 to 5 of a [`WorkerHeartbeat`], the ones membership is decided from.
/// Decoding them on their own makes the information block an unknown field, so a
/// block that does not decode cannot fail the record.
#[derive(Clone, PartialEq, prost::Message)]
struct MembershipFields {
    #[prost(uint32, tag = "1")]
    format_version: u32,
    #[prost(bytes = "vec", tag = "2")]
    process_id: Vec<u8>,
    #[prost(sfixed64, tag = "3")]
    started_unix_ns: i64,
    #[prost(sfixed64, tag = "4")]
    heartbeat_unix_ns: i64,
    #[prost(bytes = "vec", tag = "5")]
    mac: Vec<u8>,
}

/// The prefix every maintain process's heartbeat key lives under (ADR-0065
/// decision 1): a new additive control-plane prefix under `sys/maintain/`.
const WORKERS_PREFIX: &str = "sys/maintain/workers/";

/// The heartbeat key named by one maintain process's id, which only that
/// process writes in normal operation.
pub fn heartbeat_key(process_id: &Uuid) -> String {
    format!("{WORKERS_PREFIX}{process_id}")
}

/// Extract the `<process_id>` from a heartbeat key
/// (`sys/maintain/workers/<uuid>`). Returns `None` for a key that does not
/// parse as a UUID (a defensive guard; every key this module writes matches).
fn process_id_of(key: &str) -> Option<Uuid> {
    let raw = key.strip_prefix(WORKERS_PREFIX)?;
    Uuid::parse_str(raw).ok()
}

/// Stable, collision-free byte encoding of one `(tenant_hash, signal, shard)`
/// unit of ownership (ADR-0065 decision 2). Fixed-width fields: the 16-byte
/// tenant hash, then the signal's one-byte key-prefix discriminator (part of
/// the frozen object-key layout), then the shard as 4 big-endian bytes. Two
/// different triples always differ in at least one field, so their encodings
/// never collide.
pub fn unit_key(tenant_hash: &TenantHash, signal: Signal, shard: u32) -> Vec<u8> {
    let mut buf = Vec::with_capacity(16 + 1 + 4);
    buf.extend_from_slice(&tenant_hash.0);
    buf.extend_from_slice(signal.key_prefix().as_bytes());
    buf.extend_from_slice(&shard.to_be_bytes());
    buf
}

/// The rendezvous weight `blake3(unit_key || process_id_bytes)`.
fn weight(unit_key: &[u8], process_id: &Uuid) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(unit_key);
    hasher.update(process_id.as_bytes());
    *hasher.finalize().as_bytes()
}

/// Rendezvous (highest-random-weight) owner of `unit_key` among `live_set`
/// (ADR-0065 decision 2): `argmax over w of blake3(unit_key || w.as_bytes())`.
///
/// Returns `None` only for an empty `live_set` -- which never occurs in
/// practice, since a process's own live set always includes itself; callers
/// that only need the boolean use [`owns`]. Ties (astronomically improbable at
/// 256 bits) break toward the larger `process_id`, so the choice is fully
/// deterministic given the same inputs and carries no hidden randomness.
pub fn owner(unit_key: &[u8], live_set: &[Uuid]) -> Option<Uuid> {
    live_set
        .iter()
        .copied()
        .map(|w| (weight(unit_key, &w), w))
        .max_by(|(wa, a), (wb, b)| wa.cmp(wb).then_with(|| a.as_bytes().cmp(b.as_bytes())))
        .map(|(_, w)| w)
}

/// Whether `process_id` is the rendezvous owner of `unit_key` under `live_set`
/// (a convenience over [`owner`] for the common gate-this-unit check).
pub fn owns(unit_key: &[u8], process_id: Uuid, live_set: &[Uuid]) -> bool {
    owner(unit_key, live_set) == Some(process_id)
}

/// Whether a sibling heartbeat is stale at read time: further than the
/// liveness window from `now_ns` in EITHER direction. Exactly the window old
/// (or young) is still live (inclusive on the fresh side).
///
/// A far-future-dated heartbeat is excluded, not treated as live. This is the
/// opposite of ADR-0057's admission-control fail-open direction, and
/// deliberately so: there, a future-dated phantom sibling only *adds* to a
/// conservative sum, so treating it as live costs nothing but a slightly
/// wider self-throttle. Here, a live-forever phantom process_id can *win* the
/// rendezvous argmax for a unit and never relinquish it, permanently starving
/// every real worker of that unit's maintenance -- the opposite of ADR-0065's
/// stated direction ("a stale worker is treated as gone... the overlap is
/// idempotent"), which wants MORE claimants on doubt, not fewer. Excluding an
/// implausible heartbeat (whether corrupt, future-version, or impossibly
/// future-dated) is the one direction that is safe under every other
/// exclusion this module already makes.
pub(crate) fn is_stale(now_ns: i64, heartbeat_unix_ns: i64, liveness_window_ns: i64) -> bool {
    let too_old = now_ns.saturating_sub(heartbeat_unix_ns) > liveness_window_ns;
    let too_future = heartbeat_unix_ns.saturating_sub(now_ns) > liveness_window_ns;
    too_old || too_future
}

/// How much wider than the liveness window the reap horizon is (issue #1679): a
/// heartbeat key is deleted only once it is `REAP_WINDOW_FACTOR *
/// liveness_factor * H` old. A factor rather than a second absolute duration,
/// so the configured `H` stays the only knob and the horizon keeps being
/// derived from the window [`is_stale`] already judges against.
pub const REAP_WINDOW_FACTOR: i64 = 2;

/// The reap horizon for a liveness window: the window widened by
/// [`REAP_WINDOW_FACTOR`], which is the clock-skew margin between the object
/// store's clock (which stamps the modification time reaping reads) and this
/// reader's.
pub const fn reap_horizon_ns(window_ns: i64) -> i64 {
    window_ns.saturating_mul(REAP_WINDOW_FACTOR)
}

/// Whether a listed key is already past `window_ns` by the LIST result's
/// modification time alone, so its GET can be skipped (or, at the reap horizon,
/// the key deleted).
///
/// Unlike [`is_stale`] this is one-directional: a modification time in the
/// future means the object store's clock runs ahead of this reader's, which is
/// a reason to read the key normally rather than to skip or delete it. The
/// symmetric exclusion still applies to the `heartbeat_unix_ns` a GET returns,
/// which is what can carry an implausible stamp.
///
/// `last_modified_unix_ms <= 0` means the backend reported no usable
/// modification time (the in-memory oracle's default clock does exactly this).
/// That is "unknown", never "ancient": the key is read normally and never
/// reaped.
pub fn mtime_stale(now_ns: i64, last_modified_unix_ms: i64, window_ns: i64) -> bool {
    if last_modified_unix_ms <= 0 {
        return false;
    }
    let last_modified_ns = last_modified_unix_ms.saturating_mul(1_000_000);
    now_ns.saturating_sub(last_modified_ns) > window_ns
}

/// Run `f` over `items` with at most `concurrency` futures in flight,
/// preserving input order in the returned results (ADR-0065 decision 2's
/// bounded intra-process unit concurrency, mirroring ravel-catalog's
/// `fold_bucket_concurrency` buffered fan-out from epic EH). `concurrency` is
/// clamped to at least 1, so a cap of 0 degrades to a sequential walk rather
/// than deadlocking.
pub async fn run_bounded<I, T, Fut, F>(concurrency: usize, items: I, f: F) -> Vec<T>
where
    I: IntoIterator,
    F: FnMut(I::Item) -> Fut,
    Fut: std::future::Future<Output = T>,
{
    stream::iter(items)
        .map(f)
        .buffered(concurrency.max(1))
        .collect()
        .await
}

/// One maintain-role process's membership handle (ADR-0065 decision 1): a
/// stable `process_id`, the heartbeat/liveness timing, and the bounded
/// unit-concurrency cap. Held once for the whole process and shared (via `Arc`)
/// by the maintenance supervisor and the scrub loop, so the process presents a
/// single worker identity to the fleet rather than one per background loop.
#[derive(Debug)]
pub struct WorkerSet {
    process_id: Uuid,
    started_unix_ns: i64,
    heartbeat_interval: Duration,
    liveness_factor: u32,
    unit_concurrency: usize,
    info: Option<ProcessInfo>,
}

/// What one listing of `sys/maintain/workers/` yields: the live set, and the
/// keys past the reap horizon. Returned together because the maintain tick
/// needs both on the same cadence over the same prefix, so a second listing
/// would be pure cost. Mirrors `read_siblings` on the admission path.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct LiveSetRead {
    /// Workers inside the liveness window, including this process.
    pub live: Vec<Uuid>,
    /// Keys past the reap horizon, for [`WorkerSet::reap_keys`] to delete.
    pub reapable: Vec<String>,
}

/// One maintain worker's heartbeat record, as a detail read returns it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaintainWorkerRecord {
    pub process_id: Uuid,
    pub started_unix_ns: i64,
    pub heartbeat_unix_ns: i64,
    /// Whether the record's MAC verified. `false` only when the reader was
    /// given no keys and so checked none.
    pub verified: bool,
    /// The record's information block, which has no part in which list of a
    /// [`MaintainRegistryRead`] the record is in.
    pub info: InfoBlock,
}

/// What one listing of `sys/maintain/workers/` and the GETs it calls for show.
/// A key that is not `sys/maintain/workers/<uuid>` appears in no list.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct MaintainRegistryRead {
    /// Records stamped inside the liveness window, sorted by process id and
    /// deduplicated.
    pub live: Vec<MaintainWorkerRecord>,
    /// Records that decoded, and verified when the reader has keys, stamped
    /// [`DRAINED_STAMP_NS`], in LIST order. Not rejects.
    pub drained: Vec<MaintainWorkerRecord>,
    /// Records that decoded, and verified when the reader has keys, but carry
    /// any other stamp outside the window, in LIST order. A member read counts
    /// each as [`RecordReject::StaleStamp`].
    pub stale: Vec<MaintainWorkerRecord>,
    /// Keys the LIST already shows past the window, in LIST order: stale and
    /// unverified, whether the worker drained or died.
    pub unfetched: Vec<UnfetchedRecord>,
    /// Every other record that was not admitted, in LIST order.
    pub rejects: Vec<RejectedRecord>,
    /// The `unfetched` keys that are also past the reap horizon.
    pub reapable: Vec<String>,
}

/// Read the maintain-worker registry from outside the membership: no worker id
/// is added or skipped, nothing is written or deleted, and no reject counter is
/// touched. `window_ns` is the liveness window the records are judged against.
///
/// With `keys` `None` no MAC is checked: a record that decodes is returned with
/// `verified` false, and only `malformed` and `oversize` rejects are reported.
///
/// Costs the LIST pages of the prefix plus one range GET per worker key with a
/// fresh modification time, except that an empty object is `malformed` without
/// a GET. A failed LIST or GET is an `Err`.
pub async fn read_maintain_registry(
    store: &dyn ObjectStoreBackend,
    keys: Option<&MaintainRecordKeys>,
    now_ns: i64,
    window_ns: i64,
) -> Result<MaintainRegistryRead, StoreError> {
    scan_registry(store, keys, None, None, now_ns, window_ns).await
}

/// The one listing loop behind the member and the outside read. `own` is the
/// caller's id, whose key is skipped. `counters` takes each reject as it is
/// found, so a read that fails on a later GET has still counted the earlier
/// ones.
async fn scan_registry(
    store: &dyn ObjectStoreBackend,
    keys: Option<&MaintainRecordKeys>,
    own: Option<Uuid>,
    counters: Option<&RecordRejectMetrics>,
    now_ns: i64,
    window_ns: i64,
) -> Result<MaintainRegistryRead, StoreError> {
    let horizon = reap_horizon_ns(window_ns);
    let mut read = MaintainRegistryRead::default();
    for meta in list_all(store, WORKERS_PREFIX).await? {
        let Some(process_id) = process_id_of(&meta.key) else {
            continue;
        };
        if own == Some(process_id) {
            continue;
        }
        if mtime_stale(now_ns, meta.last_modified_unix_ms, window_ns) {
            // Already past the liveness window by the LIST's own metadata:
            // the body could only be older still, so it costs no GET
            // (issue #1679). Past the wider reap horizon it is also this
            // listing's reap candidate, collected here so the delete needs
            // no listing of its own.
            if mtime_stale(now_ns, meta.last_modified_unix_ms, horizon) {
                read.reapable.push(meta.key.clone());
            }
            read.unfetched.push(UnfetchedRecord {
                key: meta.key,
                process_id,
                last_modified_unix_ms: meta.last_modified_unix_ms,
            });
            continue;
        }
        let reason = match read_sibling(store, &meta, process_id, keys).await? {
            Ok(record) if record.heartbeat_unix_ns == DRAINED_STAMP_NS => {
                read.drained.push(record);
                continue;
            }
            Ok(record) if is_stale(now_ns, record.heartbeat_unix_ns, window_ns) => {
                read.stale.push(record);
                RecordReject::StaleStamp
            }
            Ok(record) => {
                read.live.push(record);
                continue;
            }
            Err(reason) => {
                read.rejects.push(RejectedRecord {
                    key: meta.key.clone(),
                    reason,
                });
                reason
            }
        };
        if let Some(counters) = counters {
            tracing::debug!(
                key = %meta.key,
                reason = reason.reason(),
                "worker_set: rejecting a sibling heartbeat"
            );
            counters.record(reason);
        }
    }
    sort_live(&mut read.live);
    Ok(read)
}

fn sort_live(live: &mut Vec<MaintainWorkerRecord>) {
    live.sort_by_key(|record| record.process_id);
    live.dedup_by_key(|record| record.process_id);
}

/// Read and check the record at `meta`, whose key names `process_id` (ADR-3130
/// decision 4, every check up to and excluding `stale_stamp`; without `keys`,
/// only the two that need none). The outer `Err` is a store failure; the inner
/// one is the reject reason.
async fn read_sibling(
    store: &dyn ObjectStoreBackend,
    meta: &ObjectMeta,
    process_id: Uuid,
    keys: Option<&MaintainRecordKeys>,
) -> Result<Result<MaintainWorkerRecord, RecordReject>, StoreError> {
    Ok(match read_bounded(store, meta).await? {
        Ok(got) => decode_record(got.data.as_ref(), process_id, keys),
        Err(reject) => Err(reject),
    })
}

/// Decide on the record from fields 1 to 5, then read its information block.
fn decode_record(
    bytes: &[u8],
    process_id: Uuid,
    keys: Option<&MaintainRecordKeys>,
) -> Result<MaintainWorkerRecord, RecordReject> {
    let fields = MembershipFields::decode(bytes).map_err(|_| RecordReject::Malformed)?;
    // The body must name the process id its key does.
    if fields.process_id.as_slice() != process_id.as_bytes() {
        return Err(RecordReject::Malformed);
    }
    if let Some(keys) = keys {
        if fields.format_version != HEARTBEAT_FORMAT_VERSION || fields.mac.is_empty() {
            return Err(RecordReject::MissingMac);
        }
        let presented =
            <[u8; 32]>::try_from(fields.mac.as_slice()).map_err(|_| RecordReject::BadMac)?;
        if !keys.keys.verifies(
            &heartbeat_claim(&fields),
            &blake3::Hash::from_bytes(presented),
        ) {
            return Err(RecordReject::BadMac);
        }
    }
    Ok(MaintainWorkerRecord {
        process_id,
        started_unix_ns: fields.started_unix_ns,
        heartbeat_unix_ns: fields.heartbeat_unix_ns,
        verified: keys.is_some(),
        info: read_info(bytes, &fields, keys),
    })
}

/// The information block of the record at `bytes`, which already decoded to
/// `fields`.
fn read_info(
    bytes: &[u8],
    fields: &MembershipFields,
    keys: Option<&MaintainRecordKeys>,
) -> InfoBlock {
    // Fields 1 to 5 decoded, so only field 6 or 7 can fail here.
    let Ok(heartbeat) = WorkerHeartbeat::decode(bytes) else {
        return InfoBlock::Rejected;
    };
    let Some(info) = heartbeat.info else {
        return InfoBlock::Absent;
    };
    let Some(reported) = ReportedInfo::from_block(&info) else {
        return InfoBlock::Rejected;
    };
    let Some(keys) = keys else {
        return InfoBlock::Unverified(reported);
    };
    let verified = <[u8; 32]>::try_from(heartbeat.info_mac.as_slice()).is_ok_and(|mac| {
        keys.info
            .verifies(&info_claim(fields, &info), &blake3::Hash::from_bytes(mac))
    });
    if verified {
        InfoBlock::Verified(reported)
    } else {
        InfoBlock::Rejected
    }
}

impl WorkerSet {
    /// A worker with an explicit timing and concurrency configuration.
    /// `liveness_factor` and `unit_concurrency` are clamped to at least 1.
    pub fn new(
        started_unix_ns: i64,
        heartbeat_interval: Duration,
        liveness_factor: u32,
        unit_concurrency: usize,
    ) -> Self {
        WorkerSet {
            process_id: Uuid::new_v4(),
            started_unix_ns,
            heartbeat_interval,
            liveness_factor: liveness_factor.max(1),
            unit_concurrency: unit_concurrency.max(1),
            info: None,
        }
    }

    /// The same worker with `info` in an information block of every record it
    /// writes (ADR-5812 decision 1). Without this the records carry no block.
    /// Refuses a value over its cap.
    pub fn with_info(mut self, info: ProcessInfo) -> Result<Self, ProcessInfoTooLong> {
        info.check_caps()?;
        self.info = Some(info);
        Ok(self)
    }

    /// The same worker under a caller-supplied `process_id` instead of the
    /// freshly generated one.
    ///
    /// Rendezvous ownership is a function of the `process_id`, so a test that
    /// needs a specific owner for a specific unit must be able to pin the id
    /// the same way this crate's clocks are injected: a random draw inside the
    /// constructor is the identity equivalent of `SystemTime::now()` in library
    /// logic, and a test that searches for a peer id which outweighs a random
    /// own id fails whenever that draw lands near the top of the weight range.
    ///
    /// Production callers never use this: they take [`WorkerSet::new`]'s fresh
    /// UUID, so every process keeps a distinct membership identity. Two live
    /// processes sharing one `process_id` would share one heartbeat key and one
    /// rendezvous weight, which is exactly the collision decision 1 rules out.
    pub fn with_process_id(mut self, process_id: Uuid) -> Self {
        self.process_id = process_id;
        self
    }

    /// A worker with the ADR-0065 defaults (`H = 60s`, `3 * H` liveness window,
    /// 4 units in flight), started at `started_unix_ns`.
    pub fn with_defaults(started_unix_ns: i64) -> Self {
        Self::new(
            started_unix_ns,
            DEFAULT_HEARTBEAT_INTERVAL,
            DEFAULT_LIVENESS_FACTOR,
            DEFAULT_UNIT_CONCURRENCY,
        )
    }

    /// This process's stable membership id (ADR-0057 section 1). Names the one
    /// heartbeat key this process owns and is the identity the rendezvous hash
    /// resolves ownership against.
    pub fn process_id(&self) -> Uuid {
        self.process_id
    }

    /// The start time this worker stamps into every heartbeat it writes.
    pub fn started_unix_ns(&self) -> i64 {
        self.started_unix_ns
    }

    /// The heartbeat interval `H` this worker writes on.
    pub fn heartbeat_interval(&self) -> Duration {
        self.heartbeat_interval
    }

    /// The bounded intra-process unit-concurrency cap (ADR-0065 decision 2).
    pub fn unit_concurrency(&self) -> usize {
        self.unit_concurrency
    }

    /// The staleness window in nanoseconds: `liveness_factor * H`.
    pub fn liveness_window_ns(&self) -> i64 {
        let h = i64::try_from(self.heartbeat_interval.as_nanos()).unwrap_or(i64::MAX);
        h.saturating_mul(i64::from(self.liveness_factor))
    }

    /// Write this process's heartbeat, signed under `membership`'s minting key
    /// (`Overwrite`, no CAS). A failed write self-corrects on the next
    /// interval; the caller logs it. `now_ns` is the injected clock reading
    /// stamped as `heartbeat_unix_ns`.
    pub async fn write_heartbeat(
        &self,
        store: &dyn ObjectStoreBackend,
        membership: &MaintainMembership,
        now_ns: i64,
    ) -> Result<(), StoreError> {
        self.put_heartbeat(store, membership, now_ns).await
    }

    /// Overwrite this process's record with [`DRAINED_STAMP_NS`] as its stamp,
    /// signed like any heartbeat (ADR-5812 decision 2). A reader of this build
    /// lists it as drained and counts no reject; one built before the stamp
    /// drops it as `stale_stamp`. The caller must have stopped writing
    /// heartbeats first, since a later one makes the worker live again.
    pub async fn mark_drained(
        &self,
        store: &dyn ObjectStoreBackend,
        membership: &MaintainMembership,
    ) -> Result<(), StoreError> {
        self.put_heartbeat(store, membership, DRAINED_STAMP_NS)
            .await
    }

    /// The information this worker puts in its records.
    fn reported_info(&self) -> Option<ReportedInfo> {
        self.info.as_ref().map(|process| ReportedInfo {
            process: process.clone(),
            process_started_unix_ns: self.started_unix_ns,
        })
    }

    async fn put_heartbeat(
        &self,
        store: &dyn ObjectStoreBackend,
        membership: &MaintainMembership,
        stamp_ns: i64,
    ) -> Result<(), StoreError> {
        let keys = &membership.keys;
        let mut fields = MembershipFields {
            format_version: HEARTBEAT_FORMAT_VERSION,
            process_id: self.process_id.as_bytes().to_vec(),
            started_unix_ns: self.started_unix_ns,
            heartbeat_unix_ns: stamp_ns,
            mac: Vec::new(),
        };
        fields.mac = keys.keys.mac(&heartbeat_claim(&fields)).as_bytes().to_vec();
        let info = self.reported_info().map(|info| info.to_block());
        let info_mac = info.as_ref().map_or_else(Vec::new, |info| {
            keys.info
                .mac(&info_claim(&fields, info))
                .as_bytes()
                .to_vec()
        });
        let heartbeat = WorkerHeartbeat {
            format_version: fields.format_version,
            process_id: fields.process_id,
            started_unix_ns: fields.started_unix_ns,
            heartbeat_unix_ns: fields.heartbeat_unix_ns,
            mac: fields.mac,
            info,
            info_mac,
        };
        let key = heartbeat_key(&self.process_id);
        let put = store
            .put(
                &key,
                heartbeat.encode_to_vec().into(),
                PutOptions {
                    mode: PutMode::Overwrite,
                    checksum: None,
                },
            )
            .await;
        // Judged from the store's answer: only a conditional write can be
        // refused for a precondition or an existing object. A store-contract
        // and reachability probe: false only if the store refuses an
        // unconditional PUT.
        ravel_invariant::inv_always!(
            !matches!(
                put,
                Err(StoreError::PreconditionFailed | StoreError::AlreadyExists)
            ),
            "maintenance: a heartbeat write is an overwrite, never refused as a CAS",
            std::collections::BTreeMap::from([
                ("key", key.clone()),
                ("result", format!("{put:?}")),
            ])
        );
        put?;
        ravel_invariant::inv_reachable!(
            "maintenance: a worker heartbeat was written",
            std::collections::BTreeMap::from([("key", key)])
        );
        Ok(())
    }

    /// Compute the live worker set (ADR-0065 decision 1, ADR-3130 decision 4):
    /// this process plus every sibling under `sys/maintain/workers/` whose
    /// record verifies under `membership`'s keys and is not stale. Self is
    /// always included, even if its own heartbeat object is missing or stale,
    /// so a process never disowns its own units. The returned set is sorted by
    /// `process_id` and deduplicated, for a deterministic order (rendezvous
    /// ownership is order-independent; sorting only stabilizes tests and logs).
    ///
    /// A sibling that fails a check is skipped and counted by [`RecordReject`]
    /// reason in `membership`'s counters (see the module docs for the order).
    /// One that drained ([`Self::mark_drained`]) is skipped and not counted.
    /// Only a failed LIST or GET is an `Err`, which the caller treats fail-open
    /// (keep the last-known live set or fall back to `{self}`), never freezing
    /// maintenance on a transient read fault.
    pub async fn live_set(
        &self,
        store: &dyn ObjectStoreBackend,
        membership: &MaintainMembership,
        now_ns: i64,
    ) -> Result<Vec<Uuid>, StoreError> {
        Ok(self.live_set_read(store, membership, now_ns).await?.live)
    }

    /// The live set AND the keys past the reap horizon, from ONE listing.
    ///
    /// The maintain tick needs both every heartbeat, and the prefix is the
    /// same. Returning them together is what makes the reap free rather than a
    /// second LIST: `read_siblings` on the admission path is the same shape for
    /// the same reason. A caller that wants only one of the two still pays one
    /// listing, never two.
    pub async fn live_set_read(
        &self,
        store: &dyn ObjectStoreBackend,
        membership: &MaintainMembership,
        now_ns: i64,
    ) -> Result<LiveSetRead, StoreError> {
        let read = self.registry_read(store, membership, now_ns).await?;
        Ok(LiveSetRead {
            live: read.live.iter().map(|record| record.process_id).collect(),
            reapable: read.reapable,
        })
    }

    /// Everything the listing behind [`live_set_read`](Self::live_set_read)
    /// shows, at the same request cost and with the same reject counting.
    ///
    /// `live` includes this process. Its own key is not read, so that entry
    /// carries this process's start time, `now_ns` as its heartbeat and the
    /// information it writes, not what the store holds.
    pub async fn registry_read(
        &self,
        store: &dyn ObjectStoreBackend,
        membership: &MaintainMembership,
        now_ns: i64,
    ) -> Result<MaintainRegistryRead, StoreError> {
        let mut read = scan_registry(
            store,
            Some(&membership.keys),
            Some(self.process_id),
            Some(&membership.rejects),
            now_ns,
            self.liveness_window_ns(),
        )
        .await?;
        read.live.push(MaintainWorkerRecord {
            process_id: self.process_id,
            started_unix_ns: self.started_unix_ns,
            heartbeat_unix_ns: now_ns,
            verified: true,
            info: self
                .reported_info()
                .map_or(InfoBlock::Absent, InfoBlock::Verified),
        });
        sort_live(&mut read.live);
        Ok(read)
    }

    /// Delete the keys a [`live_set_read`] already identified. Issues no
    /// listing of its own, which is the whole point of taking them as an
    /// argument.
    ///
    /// `delete` is idempotent, so several maintain processes reaping the same
    /// dead key concurrently is not a race. A failed individual delete is
    /// logged and retried by whichever process next lists the prefix, since a
    /// key that outlives one tick costs one listing entry and nothing else.
    ///
    /// [`live_set_read`]: Self::live_set_read
    pub async fn reap_keys(&self, store: &dyn ObjectStoreBackend, keys: &[String]) -> u64 {
        let mut reaped = 0;
        for key in keys {
            match store.delete(key).await {
                Ok(()) => reaped += 1,
                Err(err) => tracing::warn!(
                    key = %key,
                    error = %err,
                    "worker_set: reaping a dead worker heartbeat failed; retried next tick"
                ),
            }
        }
        reaped
    }

    /// Whether this process owns `(tenant, signal, shard)` under `live_set`
    /// (ADR-0065 decision 2).
    pub fn owns_unit(
        &self,
        live_set: &[Uuid],
        tenant_hash: &TenantHash,
        signal: Signal,
        shard: u32,
    ) -> bool {
        owns(
            &unit_key(tenant_hash, signal, shard),
            self.process_id,
            live_set,
        )
    }

    /// Delete every heartbeat key under `sys/maintain/workers/` that is past
    /// the reap horizon (issue #1679), judged from the modification time the
    /// LIST result already carries, and return how many were deleted.
    ///
    /// This is the standalone form and it costs one listing. The maintain tick
    /// does NOT use it: that tick already calls [`live_set_read`], which returns
    /// the same candidates from the listing it was making anyway, so it reaps
    /// through [`reap_keys`] and pays nothing extra. Use this where no live-set
    /// read is happening.
    ///
    /// [`live_set_read`]: Self::live_set_read
    /// [`reap_keys`]: Self::reap_keys
    ///
    /// Never deletes this process's own key, never deletes a key that does not
    /// parse as `sys/maintain/workers/<uuid>` (something else's key under a
    /// prefix this process does not own is not this function's to reap), and
    /// never deletes a key the backend reports no modification time for. The
    /// horizon is [`reap_horizon_ns`] of the liveness window, so a worker whose
    /// key merely aged out of the live set keeps a full extra window of grace
    /// against clock skew before it is reaped.
    ///
    /// `delete` is idempotent, so several maintain processes reaping the same
    /// dead key concurrently is not a race. A failed LIST is an `Err` the
    /// caller can treat fail-open; a failed individual delete is logged and
    /// retried by whichever process next lists the prefix, since a key that
    /// outlives one tick costs one listing entry and nothing else.
    pub async fn reap_dead_workers(
        &self,
        store: &dyn ObjectStoreBackend,
        membership: &MaintainMembership,
        now_ns: i64,
    ) -> Result<u64, StoreError> {
        let read = self.live_set_read(store, membership, now_ns).await?;
        Ok(self.reap_keys(store, &read.reapable).await)
    }

    /// The single-replica live set (`{self}`): every unit owned by self, so
    /// maintenance behaves byte-for-byte as the pre-ADR-0065 unconditional walk.
    /// Used as the fail-open fallback when a live-set read fails and no prior
    /// set exists.
    pub fn solo_live_set(&self) -> Vec<Uuid> {
        vec![self.process_id]
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use ravel_object_store::GetRange;
    use ravel_object_store::fault::{
        FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
    };
    use ravel_object_store::memory::MemoryStore;
    use ravel_object_store::{InstrumentedStore, StoreOp};
    use ravel_types::TenantId;

    use super::*;

    const H: Duration = Duration::from_secs(60);
    const H_NS: i64 = 60 * 1_000_000_000;
    /// `H` in milliseconds. The default liveness window is `3 * H_MS`
    /// (`DEFAULT_LIVENESS_FACTOR` is 3), which is how the tests spell it.
    const H_MS: u64 = 60 * 1_000;

    /// A membership handle under one fixed test key, shared by every worker a
    /// test builds so they admit each other.
    fn membership() -> MaintainMembership {
        MaintainMembership::new(MaintainRecordKeys::from_file_keys(&[[0x5A; 32]]).expect("one key"))
    }

    fn worker(now_ns: i64) -> WorkerSet {
        WorkerSet::new(now_ns, H, DEFAULT_LIVENESS_FACTOR, DEFAULT_UNIT_CONCURRENCY)
    }

    /// Write `worker`'s heartbeat so the object carries a *store* modification
    /// time of `mtime_ms`, which is what the LIST result reports and therefore
    /// what the read-side skip and the reaper judge against. The oracle's clock
    /// is left at `restore_ms`, so anything written afterwards lands current.
    async fn beat_with_mtime(
        memory: &MemoryStore,
        store: &dyn ObjectStoreBackend,
        worker: &WorkerSet,
        mtime_ms: u64,
        restore_ms: u64,
        stamp_ns: i64,
    ) {
        memory.set_clock_ms(mtime_ms);
        worker
            .write_heartbeat(store, &membership(), stamp_ns)
            .await
            .expect("seed heartbeat");
        memory.set_clock_ms(restore_ms);
    }

    /// Every key currently under `sys/maintain/workers/`, sorted.
    async fn worker_keys(store: &dyn ObjectStoreBackend) -> Vec<String> {
        let mut keys: Vec<String> = list_all(store, WORKERS_PREFIX)
            .await
            .expect("list workers prefix")
            .into_iter()
            .map(|meta| meta.key)
            .collect();
        keys.sort();
        keys
    }

    /// The memo snapshot keys and the heartbeat record keys are derived from
    /// one file key under different contexts, so a MAC minted for one never
    /// verifies as the other over the same claim bytes. A second file key
    /// verifies a memo MAC minted under it but never mints one.
    #[test]
    fn memo_and_record_macs_are_separated_and_the_first_key_mints() {
        let k1 = [0x11u8; 32];
        let k2 = [0x22u8; 32];
        let keys = MaintainRecordKeys::from_file_keys(&[k1]).expect("one key");
        let claim = b"the same claim bytes";

        let memo_mac = keys.memo_mac(claim);
        let record_mac = keys.keys.mac(claim);
        assert_ne!(memo_mac, *record_mac.as_bytes());
        assert!(keys.memo_verifies(claim, &memo_mac));
        assert!(!keys.memo_verifies(claim, record_mac.as_bytes()));
        assert!(
            !keys
                .keys
                .verifies(claim, &blake3::Hash::from_bytes(memo_mac))
        );
        assert!(keys.keys.verifies(claim, &record_mac));
        assert_eq!(
            memo_mac,
            *blake3::keyed_hash(&blake3::derive_key(MAINTAIN_MEMO_KEY_CONTEXT, &k1), claim)
                .as_bytes()
        );

        // A truncated MAC is not a MAC.
        assert!(!keys.memo_verifies(claim, &memo_mac[..31]));
        assert!(!keys.memo_verifies(claim, &[]));

        let both = MaintainRecordKeys::from_file_keys(&[k1, k2]).expect("two keys");
        let only_k2 = MaintainRecordKeys::from_file_keys(&[k2]).expect("one key");
        let minted_by_k2 = only_k2.memo_mac(claim);
        assert!(both.memo_verifies(claim, &minted_by_k2), "any key verifies");
        assert!(!keys.memo_verifies(claim, &minted_by_k2));
        assert_eq!(both.memo_mac(claim), memo_mac, "the first key mints");
        assert_ne!(both.memo_mac(claim), minted_by_k2);
    }

    /// The information block keys are derived under their own context: over the
    /// same claim bytes and file key, a MAC of any of the three kinds verifies
    /// only as its own kind.
    #[test]
    fn info_macs_are_separated_from_record_and_memo_macs() {
        let keys = MaintainRecordKeys::from_file_keys(&[[0x11; 32]]).expect("one key");
        let claim = b"the same claim bytes";
        let kinds = [&keys.keys, &keys.memo, &keys.info];
        for (minted, minter) in kinds.iter().enumerate() {
            for (read, verifier) in kinds.iter().enumerate() {
                assert_eq!(
                    verifier.verifies(claim, &minter.mac(claim)),
                    minted == read,
                    "minted as {minted}, read as {read}"
                );
            }
        }
    }

    /// The rendezvous hash is deterministic: same unit key and live set yields
    /// the same owner every call, with no hidden randomness.
    #[test]
    fn owner_is_deterministic() {
        let live: Vec<Uuid> = (0..5).map(|_| Uuid::new_v4()).collect();
        let key = unit_key(&TenantId::new("acme").hash(), Signal::Metrics, 3);
        let first = owner(&key, &live).expect("non-empty live set has an owner");
        for _ in 0..16 {
            assert_eq!(owner(&key, &live), Some(first), "owner must not vary");
        }
    }

    /// Two workers constructed without an explicit id get DIFFERENT ids. The
    /// `with_process_id` seam must stay an override, never a shared default: two
    /// live processes on one id would write one heartbeat key and carry one
    /// rendezvous weight, colliding on ownership of every unit.
    #[test]
    fn default_process_ids_are_distinct() {
        let a = worker(0);
        let b = worker(0);
        assert_ne!(a.process_id(), b.process_id());
        assert_ne!(
            WorkerSet::with_defaults(0).process_id(),
            WorkerSet::with_defaults(0).process_id()
        );
    }

    /// `with_process_id` pins the identity the rendezvous hash resolves against,
    /// leaving the rest of the configuration alone.
    #[test]
    fn with_process_id_pins_the_identity() {
        let pinned = Uuid::from_u128(0xABCD);
        let w = worker(0).with_process_id(pinned);
        assert_eq!(w.process_id(), pinned);
        assert_eq!(w.solo_live_set(), vec![pinned]);
        assert_eq!(w.unit_concurrency(), DEFAULT_UNIT_CONCURRENCY);
        assert_eq!(w.heartbeat_interval(), H);
    }

    /// Ownership is independent of the order the live set is presented in: the
    /// argmax is over a set, so a permuted live set resolves the same owner.
    #[test]
    fn owner_is_order_independent() {
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        let c = Uuid::new_v4();
        let key = unit_key(&TenantId::new("acme").hash(), Signal::Logs, 1);
        let forward = owner(&key, &[a, b, c]);
        let reversed = owner(&key, &[c, b, a]);
        assert_eq!(forward, reversed);
    }

    /// A single-replica live set (`{self}`) owns every unit: `owns` is true for
    /// every triple, so maintenance runs unconditionally as it did pre-ADR-0065.
    #[test]
    fn solo_live_set_owns_every_unit() {
        let w = worker(0);
        let live = w.solo_live_set();
        let tenant = TenantId::new("acme").hash();
        for signal in [Signal::Metrics, Signal::Logs, Signal::Spans] {
            for shard in 0..8u32 {
                assert!(w.owns_unit(&live, &tenant, signal, shard));
            }
        }
    }

    /// Two workers over one live set partition the unit space disjointly and
    /// completely: every unit resolves to exactly one of the two, and (for a
    /// non-trivial unit count) both get a non-empty share.
    #[test]
    fn two_workers_partition_units_disjointly_and_completely() {
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        let live = {
            let mut v = vec![a, b];
            v.sort_unstable_by(|x, y| x.as_bytes().cmp(y.as_bytes()));
            v
        };
        let tenant = TenantId::new("acme").hash();
        let mut owned_by_a = 0;
        let mut owned_by_b = 0;
        for signal in [Signal::Metrics, Signal::Logs, Signal::Spans] {
            for shard in 0..16u32 {
                let key = unit_key(&tenant, signal, shard);
                let o = owner(&key, &live).expect("owner");
                assert!(o == a || o == b, "owner is one of the live workers");
                if o == a {
                    owned_by_a += 1;
                } else {
                    owned_by_b += 1;
                }
                // Disjoint: exactly one of the two owns it.
                assert_ne!(owns(&key, a, &live), owns(&key, b, &live));
            }
        }
        assert_eq!(owned_by_a + owned_by_b, 3 * 16, "every unit is owned");
        assert!(owned_by_a > 0 && owned_by_b > 0, "both workers get a share");
    }

    /// `unit_key` never collides across distinct triples.
    #[test]
    fn unit_key_is_collision_free() {
        let t1 = TenantId::new("acme").hash();
        let t2 = TenantId::new("globex").hash();
        let mut seen = std::collections::HashSet::new();
        for tenant in [t1, t2] {
            for signal in [Signal::Metrics, Signal::Logs, Signal::Spans] {
                for shard in 0..4u32 {
                    assert!(
                        seen.insert(unit_key(&tenant, signal, shard)),
                        "distinct triples must produce distinct unit keys"
                    );
                }
            }
        }
    }

    /// Heartbeats round-trip through a store: two workers each write their own
    /// key, and each computes a live set that converges to include both.
    #[tokio::test]
    async fn live_sets_converge_to_include_both_workers() {
        let store = MemoryStore::new();
        let now = 1_000 * H_NS;
        let a = worker(now);
        let b = worker(now);

        a.write_heartbeat(&store, &membership(), now)
            .await
            .expect("a heartbeat");
        b.write_heartbeat(&store, &membership(), now)
            .await
            .expect("b heartbeat");

        let live_a = a
            .live_set(&store, &membership(), now)
            .await
            .expect("a live set");
        let live_b = b
            .live_set(&store, &membership(), now)
            .await
            .expect("b live set");

        assert!(live_a.contains(&a.process_id()) && live_a.contains(&b.process_id()));
        assert_eq!(
            live_a, live_b,
            "both processes see the same sorted live set"
        );
        assert_eq!(live_a.len(), 2);
    }

    /// A sibling whose heartbeat is older than `3 * H` is excluded from the live
    /// set (its units get taken over), while one exactly at the boundary stays.
    #[tokio::test]
    async fn stale_sibling_is_excluded_at_three_h() {
        let store = MemoryStore::new();
        let a = worker(0);
        let b = worker(0);

        // `b` last beat at t=0; `a` reads at various later times.
        b.write_heartbeat(&store, &membership(), 0)
            .await
            .expect("b heartbeat");
        a.write_heartbeat(&store, &membership(), 3 * H_NS)
            .await
            .expect("a heartbeat");

        // Exactly 3*H old: still live (inclusive on the fresh side).
        let live = a
            .live_set(&store, &membership(), 3 * H_NS)
            .await
            .expect("live set");
        assert!(live.contains(&b.process_id()), "3*H is still live");

        // One nanosecond past 3*H: excluded.
        let live = a
            .live_set(&store, &membership(), 3 * H_NS + 1)
            .await
            .expect("live set");
        assert!(!live.contains(&b.process_id()), "past 3*H is stale");
        assert_eq!(live, vec![a.process_id()], "only self survives");
    }

    /// A far-future-dated heartbeat (clock skew, or a stuck writer that wrote
    /// its own future timestamp) must be excluded exactly like a far-past one,
    /// not treated as live forever. A live-forever phantom can win the
    /// rendezvous argmax for a unit and never relinquish it, permanently
    /// starving every real worker of that unit -- the opposite of a fail-open
    /// direction, since fail-open here means MORE claimants on doubt, not a
    /// single unkillable one.
    #[test]
    fn future_dated_sibling_is_excluded_at_three_h() {
        // Symmetric to `stale_sibling_is_excluded_at_three_h`: exactly 3*H in
        // the future is still live (inclusive), one nanosecond past that is
        // excluded.
        assert!(
            !is_stale(0, 3 * H_NS, 3 * H_NS),
            "exactly 3*H in the future is still live"
        );
        assert!(
            is_stale(0, 3 * H_NS + 1, 3 * H_NS),
            "past 3*H in the future must be excluded, not treated as live forever"
        );
    }

    /// The same exclusion, exercised through `live_set` end to end: a sibling
    /// whose stored heartbeat is impossibly far in the future never appears
    /// in the reader's live set, so it can never win ownership of any unit.
    #[tokio::test]
    async fn future_dated_sibling_never_wins_ownership() {
        let store = MemoryStore::new();
        let a = worker(0);
        let phantom = worker(0);

        // The phantom's heartbeat claims a timestamp far past the liveness
        // window into the future relative to every real reader's clock.
        phantom
            .write_heartbeat(&store, &membership(), 100 * H_NS)
            .await
            .expect("phantom heartbeat");
        a.write_heartbeat(&store, &membership(), 0)
            .await
            .expect("a heartbeat");

        let live = a
            .live_set(&store, &membership(), 0)
            .await
            .expect("live set");
        assert!(
            !live.contains(&phantom.process_id()),
            "a far-future-dated heartbeat must not read as live"
        );
        assert_eq!(live, vec![a.process_id()], "only self survives");
    }

    /// Losing a live worker moves its owned units to the survivor: units `a`
    /// owned while both were live are taken over by `b` once `a` drops out.
    #[test]
    fn dropped_worker_units_move_to_survivor() {
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        let both = {
            let mut v = vec![a, b];
            v.sort_unstable_by(|x, y| x.as_bytes().cmp(y.as_bytes()));
            v
        };
        let solo_b = vec![b];
        let tenant = TenantId::new("acme").hash();
        // Find a unit `a` owned while both were live.
        let a_owned = (0..64u32)
            .map(|shard| unit_key(&tenant, Signal::Metrics, shard))
            .find(|key| owner(key, &both) == Some(a))
            .expect("a owns at least one unit among 64");
        // With `a` gone, `b` (the only survivor) owns it.
        assert_eq!(owner(&a_owned, &solo_b), Some(b));
    }

    /// `run_bounded` never exceeds the configured cap of concurrent futures in
    /// flight, proven by a counting test double (not just by the final result).
    #[tokio::test]
    async fn run_bounded_respects_the_concurrency_cap() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let cap = 3usize;
        let units = 8usize;
        let in_flight = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));

        let results = run_bounded(cap, 0..units, |i| {
            let in_flight = in_flight.clone();
            let peak = peak.clone();
            async move {
                let cur = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(cur, Ordering::SeqCst);
                // Yield enough times that every admitted future reaches its peak
                // before any releases, so the observed peak is the true cap.
                for _ in 0..16 {
                    tokio::task::yield_now().await;
                }
                in_flight.fetch_sub(1, Ordering::SeqCst);
                i
            }
        })
        .await;

        assert_eq!(results, (0..units).collect::<Vec<_>>(), "order preserved");
        assert_eq!(
            peak.load(Ordering::SeqCst),
            cap,
            "at most, and exactly, the cap runs concurrently"
        );
    }

    /// Test debt (formal/tla/TRACEABILITY.md, `HeartbeatAndMemoNeverCas`): the
    /// row asks for a test that both a heartbeat PUT and a "memo" PUT use
    /// `PutMode::Overwrite`, not CAS. `write_heartbeat` issues exactly one PUT;
    /// no "memo" write exists anywhere in `ravel-fleet`. The memo write is
    /// `ravel_maintain::memo_snapshot::write_memo_snapshot`, in a different
    /// crate, and the two are only ever driven together from
    /// `services/ravel-server`'s maintain loop -- outside this task's scope.
    /// This test pins what is true and testable here: the heartbeat PUT is an
    /// unconditional overwrite. Proven behaviorally, since no store wrapper in
    /// this workspace records the `PutMode` a call used: a second heartbeat
    /// write to an already-populated key succeeds and its content wins, which
    /// neither CAS variant (`CreateIfAbsent`, `CasVersion`) can do without the
    /// caller reading and passing a precondition -- and `write_heartbeat` never
    /// reads the key before writing it.
    #[tokio::test]
    async fn heartbeat_and_memo_puts_use_overwrite_not_cas() {
        let store = MemoryStore::new();
        let w = worker(0);

        w.write_heartbeat(&store, &membership(), 1_000)
            .await
            .expect("first heartbeat write succeeds");
        w.write_heartbeat(&store, &membership(), 2_000)
            .await
            .expect("second heartbeat write to the same key succeeds unconditionally");

        let key = heartbeat_key(&w.process_id());
        let got = store
            .get(&key, GetRange::Full)
            .await
            .expect("get heartbeat");
        let heartbeat = WorkerHeartbeat::decode(got.data.as_ref()).expect("decode heartbeat");
        assert_eq!(
            heartbeat.heartbeat_unix_ns, 2_000,
            "the second write's content wins: no CAS precondition blocked it"
        );
    }

    /// True in the invariants lane, where assertion sites record evaluations
    /// (`ravel-invariant/capture`); false otherwise.
    fn capturing() -> bool {
        let on = std::cell::Cell::new(false);
        ravel_invariant::inv_sometimes!(
            {
                on.set(ravel_invariant::test_support::capturing());
                true
            },
            "ravel-fleet test: evaluations are captured",
            ""
        );
        on.get()
    }

    /// `(condition, details)` of every captured evaluation of `message` whose
    /// details mention `needle`; empty outside the invariants lane.
    fn evaluations(message: &'static str, needle: &str) -> Vec<(bool, String)> {
        let found = std::cell::RefCell::new(Vec::new());
        let _ = (message, needle);
        ravel_invariant::inv_sometimes!(
            {
                *found.borrow_mut() =
                    ravel_invariant::test_support::evaluations(message, needle).unwrap_or_default();
                true
            },
            "ravel-fleet test: evaluations are read",
            ""
        );
        found.into_inner()
    }

    /// HeartbeatAndMemoNeverCas, heartbeat half: a first write and an
    /// overwrite of the same key are both evaluated true from the store's
    /// answer, and never false.
    #[tokio::test]
    async fn heartbeat_never_cas_holds_over_an_overwrite() {
        if !capturing() {
            return;
        }
        let store = MemoryStore::new();
        let w = worker(0);
        w.write_heartbeat(&store, &membership(), 1_000)
            .await
            .expect("first write");
        w.write_heartbeat(&store, &membership(), 2_000)
            .await
            .expect("overwrite");
        let id = w.process_id().to_string();
        let found = evaluations(
            "maintenance: a heartbeat write is an overwrite, never refused as a CAS",
            &id,
        );
        assert_eq!(found.len(), 2, "{found:?}");
        assert!(found.iter().all(|(held, _)| *held), "{found:?}");
        let written = evaluations("maintenance: a worker heartbeat was written", &id);
        assert_eq!(written.len(), 2, "{written:?}");
    }

    /// HeartbeatAndMemoNeverCas, heartbeat half: a store that refuses the
    /// unconditional PUT as a failed conditional write breaks the store
    /// contract, and the property records false.
    #[tokio::test]
    async fn heartbeat_never_cas_is_false_when_the_store_refuses_an_overwrite() {
        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::FailedConditionalWrite)
                .with_key_contains(WORKERS_PREFIX),
        );
        let store = FaultStore::new(MemoryStore::new(), plan);
        let w = worker(0);
        let err = w
            .write_heartbeat(&store, &membership(), 1_000)
            .await
            .expect_err("the refused PUT surfaces");
        assert!(matches!(err, StoreError::PreconditionFailed), "{err:?}");
        assert_eq!(
            store.fault_count(Op::Put, FaultKind::FailedConditionalWrite),
            1
        );
        if !capturing() {
            return;
        }
        let id = w.process_id().to_string();
        let found = evaluations(
            "maintenance: a heartbeat write is an overwrite, never refused as a CAS",
            &id,
        );
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(!found[0].0, "{found:?}");
        let written = evaluations("maintenance: a worker heartbeat was written", &id);
        assert!(written.is_empty(), "{written:?}");
    }

    /// The reaper deletes exactly the keys past the reap horizon (issue #1679):
    /// dead workers go, a worker inside the clock-skew margin stays even though
    /// it is already out of the live set, a fresh worker stays, this process's
    /// own key stays, and a key that is not `sys/maintain/workers/<uuid>` is
    /// left alone.
    async fn reap_case(memory: MemoryStore) {
        let now_ns = 1_000 * H_NS;
        let now_ms = 1_000 * H_MS;
        let store = memory;
        store.set_clock_ms(now_ms);

        let me = worker(now_ns);
        let fresh = worker(now_ns);
        // 4 * H old: past the 3 * H liveness window, inside the 6 * H horizon.
        let skewed = worker(now_ns);
        let dead: Vec<WorkerSet> = (0..3).map(|_| worker(now_ns)).collect();

        beat_with_mtime(&store, &store, &me, now_ms, now_ms, now_ns).await;
        beat_with_mtime(&store, &store, &fresh, now_ms, now_ms, now_ns).await;
        beat_with_mtime(
            &store,
            &store,
            &skewed,
            now_ms - 4 * H_MS,
            now_ms,
            now_ns - 4 * H_NS,
        )
        .await;
        for d in &dead {
            beat_with_mtime(
                &store,
                &store,
                d,
                now_ms - 10 * H_MS,
                now_ms,
                now_ns - 10 * H_NS,
            )
            .await;
        }
        // A key under the same prefix that this mechanism does not own: never
        // reaped, however old it looks.
        store.set_clock_ms(now_ms - 100 * H_MS);
        store
            .put(
                &format!("{WORKERS_PREFIX}not-a-uuid"),
                b"x".to_vec().into(),
                PutOptions {
                    mode: PutMode::Overwrite,
                    checksum: None,
                },
            )
            .await
            .expect("seed foreign key");
        store.set_clock_ms(now_ms);

        let reaped = me
            .reap_dead_workers(&store, &membership(), now_ns)
            .await
            .expect("reap");
        assert_eq!(reaped, 3, "exactly the three keys past the horizon");

        let mut expected = vec![
            heartbeat_key(&me.process_id()),
            heartbeat_key(&fresh.process_id()),
            heartbeat_key(&skewed.process_id()),
            format!("{WORKERS_PREFIX}not-a-uuid"),
        ];
        expected.sort();
        assert_eq!(
            worker_keys(&store).await,
            expected,
            "own, fresh, inside-the-margin and foreign keys all survive"
        );

        // Reaping again is idempotent: nothing left is past the horizon.
        assert_eq!(
            me.reap_dead_workers(&store, &membership(), now_ns)
                .await
                .expect("second reap"),
            0
        );
    }

    /// The tick's listing serves both purposes: `live_set_read` returns the
    /// live set AND the reap candidates from ONE listing, so reaping costs no
    /// second LIST of the same prefix. The previous shape called `live_set`
    /// and then `reap_dead_workers`, each with its own `list_all`, while three
    /// doc sites claimed the reap added no listing of its own.
    ///
    /// Asserted through the FaultStore's LIST counter, because that is the
    /// claim: one listing, not two.
    ///
    /// Flip to watch it fail: have the body call `live_set` and then
    /// `reap_dead_workers` instead of `live_set_read` plus `reap_keys`. The
    /// LIST count goes to 2.
    #[tokio::test]
    async fn one_listing_serves_both_the_live_set_and_the_reap() {
        let now_ns = 1_000 * H_NS;
        let now_ms = 1_000 * H_MS;
        let memory = MemoryStore::new();
        memory.set_clock_ms(now_ms);

        let me = worker(now_ns);
        let dead = worker(now_ns);

        // Seed through the memory store directly: the rule below matches
        // `list`, and seeding is `put`, but going through the plain store
        // keeps the scripted occurrence counting only the read path.
        beat_with_mtime(&memory, &memory, &me, now_ms, now_ms, now_ns).await;
        beat_with_mtime(
            &memory,
            &memory,
            &dead,
            now_ms - 10 * H_MS,
            now_ms,
            now_ns - 10 * H_NS,
        )
        .await;

        // Fault the SECOND listing of this prefix. The previous shape called
        // `live_set` and then `reap_dead_workers`, each with its own
        // `list_all`, so it tripped this; one listing never reaches it.
        let store = FaultStore::new(
            memory,
            FaultPlan::empty().with_rule(
                Rule::new(
                    Op::List,
                    ScriptedFault::Transient("a second listing".into()),
                )
                .with_occurrence(Occurrence::Nth(2)),
            ),
        );

        let read = me
            .live_set_read(&store, &membership(), now_ns)
            .await
            .expect("one read");
        let reaped = me.reap_keys(&store, &read.reapable).await;

        assert_eq!(
            store.fault_count(Op::List, FaultKind::Transient),
            0,
            "the live set and the reap must come from one listing, not two"
        );
        assert_eq!(reaped, 1, "the dead worker's key was reaped");
        assert_eq!(read.live, vec![me.process_id], "only this process is live");
    }

    #[tokio::test]
    async fn dead_worker_heartbeats_are_reaped_past_the_horizon() {
        reap_case(MemoryStore::new()).await;
    }

    /// The same case over a listing that pages: a reaper that only ever sees
    /// the first page leaves most of a long-lived prefix behind.
    #[tokio::test]
    async fn dead_worker_heartbeats_are_reaped_across_list_pages() {
        reap_case(MemoryStore::with_page_size(2)).await;
    }

    /// `live_set` pays one GET per LIVE sibling, not per listed key (issue
    /// #1679): the 2nd GET under the workers prefix is scripted to fail, so a
    /// cycle that fetches any key the LIST already showed as stale surfaces as
    /// a fired fault and as a live set missing the one live sibling.
    #[tokio::test]
    async fn live_set_costs_no_get_for_a_key_the_list_shows_stale() {
        let now_ns = 1_000 * H_NS;
        let now_ms = 1_000 * H_MS;
        let plan = FaultPlan::empty().with_rule(
            Rule::new(
                Op::Get,
                ScriptedFault::Transient("a 2nd workers-prefix GET".into()),
            )
            .with_key_contains(WORKERS_PREFIX)
            .with_occurrence(Occurrence::Nth(2)),
        );
        let store = FaultStore::new(MemoryStore::new(), plan);
        store.inner().set_clock_ms(now_ms);

        let me = worker(now_ns);
        let live = worker(now_ns);
        beat_with_mtime(store.inner(), &store, &me, now_ms, now_ms, now_ns).await;
        beat_with_mtime(store.inner(), &store, &live, now_ms, now_ms, now_ns).await;
        for _ in 0..8 {
            beat_with_mtime(
                store.inner(),
                &store,
                &worker(now_ns),
                now_ms - 10 * H_MS,
                now_ms,
                now_ns - 10 * H_NS,
            )
            .await;
        }

        let set = me
            .live_set(&store, &membership(), now_ns)
            .await
            .expect("live set");
        assert_eq!(
            store.fault_count(Op::Get, FaultKind::Transient),
            0,
            "a 2nd GET under the workers prefix never happened: at most 1"
        );
        let mut expected = vec![me.process_id(), live.process_id()];
        expected.sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        assert_eq!(
            set, expected,
            "self plus the one live sibling, and nobody else"
        );
    }

    /// The modification-time judgement the skip and the reaper share: unknown
    /// is never ancient, the boundary is inclusive on the fresh side, a future
    /// modification time is read rather than reaped, and the reap horizon is
    /// the same window widened by the factor.
    #[test]
    fn mtime_staleness_is_one_directional_and_treats_unknown_as_fresh() {
        let now_ns = 1_000 * H_NS;
        let now_ms = now_ns / 1_000_000;
        let window = 3 * H_NS;
        let h_ms = H_MS as i64;

        assert!(!mtime_stale(now_ns, 0, window), "unknown, so read the key");
        assert!(!mtime_stale(now_ns, -1, window));
        assert!(
            !mtime_stale(now_ns, now_ms - 3 * h_ms, window),
            "exactly the window old is still live, as is_stale judges it"
        );
        assert!(mtime_stale(now_ns, now_ms - 3 * h_ms - 1, window));
        assert!(
            !mtime_stale(now_ns, now_ms + 100 * h_ms, window),
            "a store clock running ahead is a reason to read the key, not to reap it"
        );
        assert_eq!(reap_horizon_ns(window), 6 * H_NS);
        assert!(!mtime_stale(
            now_ns,
            now_ms - 6 * h_ms,
            reap_horizon_ns(window)
        ));
        assert!(mtime_stale(
            now_ns,
            now_ms - 6 * h_ms - 1,
            reap_horizon_ns(window)
        ));
    }

    /// `now` of the registry fixture, in nanoseconds and milliseconds.
    const FIX_NOW_NS: i64 = 1_000 * H_NS;
    const FIX_NOW_MS: u64 = 1_000 * H_MS;

    // The ids of the registry fixture, in LIST order.
    const ME: Uuid = Uuid::from_u128(1);
    const LIVE_A: Uuid = Uuid::from_u128(2);
    const LIVE_B: Uuid = Uuid::from_u128(3);
    const OVERSIZE: Uuid = Uuid::from_u128(4);
    const MALFORMED: Uuid = Uuid::from_u128(5);
    const MISSING_MAC: Uuid = Uuid::from_u128(6);
    const BAD_MAC: Uuid = Uuid::from_u128(7);
    const STALE_STAMP: Uuid = Uuid::from_u128(8);
    const OLD_STAMP: Uuid = Uuid::from_u128(9);
    const MTIME_STALE: Uuid = Uuid::from_u128(10);
    const REAPABLE: Uuid = Uuid::from_u128(11);

    type CountedStore = InstrumentedStore<FaultStore<MemoryStore>>;

    /// `memory` behind a fault plan and a request counter.
    fn counted(memory: MemoryStore, plan: FaultPlan) -> CountedStore {
        InstrumentedStore::new(FaultStore::new(memory, plan))
    }

    /// Completed `[list, get, put, delete, head]` calls, one per LIST page.
    fn requests(store: &CountedStore) -> [u64; 5] {
        let snap = store.metrics().snapshot();
        [
            snap.op(StoreOp::List).calls,
            snap.op(StoreOp::Get).calls,
            snap.op(StoreOp::Put).calls,
            snap.op(StoreOp::Delete).calls,
            snap.op(StoreOp::Head).calls,
        ]
    }

    /// A plan under which any GET of the two keys the LIST shows stale fails.
    fn no_get_of_mtime_stale_keys() -> FaultPlan {
        [MTIME_STALE, REAPABLE]
            .into_iter()
            .fold(FaultPlan::empty(), |plan, id| {
                plan.with_rule(
                    Rule::new(Op::Get, ScriptedFault::Transient("a stale key".into()))
                        .with_key_contains(id.to_string())
                        .with_occurrence(Occurrence::Always),
                )
            })
    }

    async fn put_raw(store: &MemoryStore, id: Uuid, bytes: Vec<u8>) {
        store
            .put(
                &heartbeat_key(&id),
                bytes.into(),
                PutOptions {
                    mode: PutMode::Overwrite,
                    checksum: None,
                },
            )
            .await
            .expect("seed record");
    }

    /// The caller, two live siblings, one record per reject reason, one more
    /// verified record outside the window, one key stale by mtime and one past
    /// the reap horizon. Each record's start time is its id times 100.
    async fn seed_registry(memory: &MemoryStore) {
        let start = |id: Uuid| i64::try_from(id.as_u128()).expect("small id") * 100;
        let at = |id: Uuid| worker(start(id)).with_process_id(id);
        memory.set_clock_ms(FIX_NOW_MS);
        for (id, stamp) in [
            (ME, FIX_NOW_NS),
            (LIVE_A, FIX_NOW_NS - 1),
            (LIVE_B, FIX_NOW_NS - 3 * H_NS),
            (STALE_STAMP, FIX_NOW_NS + 4 * H_NS),
            (OLD_STAMP, FIX_NOW_NS - 5 * H_NS),
        ] {
            at(id)
                .write_heartbeat(memory, &membership(), stamp)
                .await
                .expect("seed heartbeat");
        }
        let other = MaintainMembership::new(
            MaintainRecordKeys::from_file_keys(&[[0xA5; 32]]).expect("one key"),
        );
        at(BAD_MAC)
            .write_heartbeat(memory, &other, FIX_NOW_NS)
            .await
            .expect("seed heartbeat");
        put_raw(memory, OVERSIZE, vec![0; MAX_RECORD_BYTES as usize + 1]).await;
        put_raw(memory, MALFORMED, vec![0xFF; 7]).await;
        let unsigned = WorkerHeartbeat {
            format_version: HEARTBEAT_FORMAT_VERSION,
            process_id: MISSING_MAC.as_bytes().to_vec(),
            started_unix_ns: start(MISSING_MAC),
            heartbeat_unix_ns: FIX_NOW_NS,
            mac: Vec::new(),
            info: None,
            info_mac: Vec::new(),
        };
        put_raw(memory, MISSING_MAC, unsigned.encode_to_vec()).await;
        for (id, age) in [(MTIME_STALE, 4), (REAPABLE, 10)] {
            beat_with_mtime(
                memory,
                memory,
                &at(id),
                FIX_NOW_MS - age * H_MS,
                FIX_NOW_MS,
                FIX_NOW_NS - age as i64 * H_NS,
            )
            .await;
        }
    }

    fn record(id: Uuid, heartbeat_unix_ns: i64, verified: bool) -> MaintainWorkerRecord {
        MaintainWorkerRecord {
            process_id: id,
            started_unix_ns: i64::try_from(id.as_u128()).expect("small id") * 100,
            heartbeat_unix_ns,
            verified,
            info: InfoBlock::Absent,
        }
    }

    fn reject(id: Uuid, reason: RecordReject) -> RejectedRecord {
        RejectedRecord {
            key: heartbeat_key(&id),
            reason,
        }
    }

    fn unfetched(id: Uuid, age_h: u64) -> UnfetchedRecord {
        UnfetchedRecord {
            key: heartbeat_key(&id),
            process_id: id,
            last_modified_unix_ms: (FIX_NOW_MS - age_h * H_MS) as i64,
        }
    }

    /// What the fixture reads as under the key it was signed with, by a reader
    /// that adds `me` as its own entry.
    fn fixture_read(me: MaintainWorkerRecord) -> MaintainRegistryRead {
        MaintainRegistryRead {
            live: vec![
                me,
                record(LIVE_A, FIX_NOW_NS - 1, true),
                record(LIVE_B, FIX_NOW_NS - 3 * H_NS, true),
            ],
            drained: Vec::new(),
            stale: vec![
                record(STALE_STAMP, FIX_NOW_NS + 4 * H_NS, true),
                record(OLD_STAMP, FIX_NOW_NS - 5 * H_NS, true),
            ],
            unfetched: vec![unfetched(MTIME_STALE, 4), unfetched(REAPABLE, 10)],
            rejects: vec![
                reject(OVERSIZE, RecordReject::Oversize),
                reject(MALFORMED, RecordReject::Malformed),
                reject(MISSING_MAC, RecordReject::MissingMac),
                reject(BAD_MAC, RecordReject::BadMac),
            ],
            reapable: vec![heartbeat_key(&REAPABLE)],
        }
    }

    /// The detail read names every record of the fixture in its place, and it
    /// and `live_set_read` cost what `live_set_read` cost before the detail
    /// read existed.
    ///
    /// The request literals were measured on commit 225acaae over this same
    /// fixture. 11 keys are 1 LIST page at the default page size, and
    /// 5 full pages of 2 plus 1 page of 1 = 6 at page size 2. The GETs are
    /// 11 keys - 1 own - 2 stale by mtime = 8.
    #[tokio::test]
    async fn detail_read_reports_records_stale_and_rejects_with_unchanged_requests() {
        for (memory, pages) in [(MemoryStore::new(), 1), (MemoryStore::with_page_size(2), 6)] {
            seed_registry(&memory).await;
            let store = counted(memory, no_get_of_mtime_stale_keys());
            // A start time other than the stored own record's shows the own
            // entry comes from the caller.
            let me = worker(777).with_process_id(ME);
            assert_eq!(me.started_unix_ns(), 777);

            let old = membership();
            let live = me
                .live_set_read(&store, &old, FIX_NOW_NS)
                .await
                .expect("live set read");
            assert_eq!(requests(&store), [pages, 8, 0, 0, 0]);
            assert_eq!(
                live,
                LiveSetRead {
                    live: vec![ME, LIVE_A, LIVE_B],
                    reapable: vec![heartbeat_key(&REAPABLE)],
                }
            );

            let detail = membership();
            let read = me
                .registry_read(&store, &detail, FIX_NOW_NS)
                .await
                .expect("registry read");
            assert_eq!(requests(&store), [2 * pages, 16, 0, 0, 0]);
            assert_eq!(
                read,
                fixture_read(MaintainWorkerRecord {
                    process_id: ME,
                    started_unix_ns: 777,
                    heartbeat_unix_ns: FIX_NOW_NS,
                    verified: true,
                    info: InfoBlock::Absent,
                })
            );

            // One of each, and two verified records outside the window.
            for membership in [old, detail] {
                assert_eq!(
                    membership.record_rejects().by_reason(),
                    [
                        (RecordReject::MissingMac, 1),
                        (RecordReject::BadMac, 1),
                        (RecordReject::Oversize, 1),
                        (RecordReject::Malformed, 1),
                        (RecordReject::StaleStamp, 2),
                    ]
                );
            }
            assert_eq!(
                store.inner().fault_count(Op::Get, FaultKind::Transient),
                0,
                "no GET of a key the LIST shows stale"
            );
        }
    }

    /// A failed LIST counts nothing. A failed GET fails the read and keeps the
    /// rejects found before it, as `live_set_read` always has.
    #[tokio::test]
    async fn a_failed_list_or_get_fails_the_detail_read() {
        for (op, key, rejects, gets) in [
            (Op::List, WORKERS_PREFIX.to_string(), 0, 0),
            // LIVE_A, LIVE_B, OVERSIZE, then the failed one.
            (Op::Get, heartbeat_key(&MALFORMED), 1, 4),
        ] {
            let memory = MemoryStore::new();
            seed_registry(&memory).await;
            let fault = || {
                FaultPlan::empty().with_rule(
                    Rule::new(op, ScriptedFault::Transient("a blip".into()))
                        .with_key_contains(key.clone())
                        .with_occurrence(Occurrence::Always),
                )
            };
            let store = counted(memory, fault());
            let m = membership();
            worker(0)
                .with_process_id(ME)
                .registry_read(&store, &m, FIX_NOW_NS)
                .await
                .expect_err("the fault surfaces");
            assert_eq!(store.inner().fault_count(op, FaultKind::Transient), 1);
            assert_eq!(requests(&store), [1, gets, 0, 0, 0]);
            assert_eq!(m.record_rejects().get(RecordReject::Oversize), rejects);

            read_maintain_registry(&store, None, FIX_NOW_NS, 3 * H_NS)
                .await
                .expect_err("the fault surfaces to an outside reader too");
            assert_eq!(store.inner().fault_count(op, FaultKind::Transient), 2);
        }
    }

    /// An outside reader with the right key sees the fixture as a member does,
    /// except that ME is a record like any other. 11 keys - 2 stale by mtime =
    /// 9 GETs.
    #[tokio::test]
    async fn outside_reader_reads_every_fresh_key_and_writes_nothing() {
        let memory = MemoryStore::with_page_size(2);
        seed_registry(&memory).await;
        let store = counted(memory, no_get_of_mtime_stale_keys());
        let m = membership();
        let read = read_maintain_registry(&store, Some(m.keys()), FIX_NOW_NS, 3 * H_NS)
            .await
            .expect("outside read");
        assert_eq!(read, fixture_read(record(ME, FIX_NOW_NS, true)));
        assert_eq!(requests(&store), [6, 9, 0, 0, 0]);
        assert_eq!(m.record_rejects().by_reason().map(|(_, n)| n), [0; 5]);

        let empty =
            read_maintain_registry(&MemoryStore::new(), Some(m.keys()), FIX_NOW_NS, 3 * H_NS)
                .await
                .expect("outside read");
        assert_eq!(empty, MaintainRegistryRead::default(), "no id is added");
    }

    /// Without keys the unsigned and the foreign-signed record are live and
    /// unverified, and only the rejects that need no key remain.
    #[tokio::test]
    async fn outside_reader_without_keys_marks_records_unverified() {
        let memory = MemoryStore::new();
        seed_registry(&memory).await;
        let store = counted(memory, no_get_of_mtime_stale_keys());
        let read = read_maintain_registry(&store, None, FIX_NOW_NS, 3 * H_NS)
            .await
            .expect("outside read");
        assert_eq!(
            read,
            MaintainRegistryRead {
                live: vec![
                    record(ME, FIX_NOW_NS, false),
                    record(LIVE_A, FIX_NOW_NS - 1, false),
                    record(LIVE_B, FIX_NOW_NS - 3 * H_NS, false),
                    record(MISSING_MAC, FIX_NOW_NS, false),
                    record(BAD_MAC, FIX_NOW_NS, false),
                ],
                stale: vec![
                    record(STALE_STAMP, FIX_NOW_NS + 4 * H_NS, false),
                    record(OLD_STAMP, FIX_NOW_NS - 5 * H_NS, false),
                ],
                rejects: vec![
                    reject(OVERSIZE, RecordReject::Oversize),
                    reject(MALFORMED, RecordReject::Malformed),
                ],
                ..fixture_read(record(ME, FIX_NOW_NS, false))
            }
        );
        assert_eq!(requests(&store), [1, 9, 0, 0, 0]);
    }

    /// Under a key no record was signed with, every signed record is `bad_mac`,
    /// whatever its stamp.
    #[tokio::test]
    async fn outside_reader_with_the_wrong_key_reports_bad_mac() {
        let memory = MemoryStore::new();
        seed_registry(&memory).await;
        let store = counted(memory, no_get_of_mtime_stale_keys());
        let wrong = MaintainRecordKeys::from_file_keys(&[[0x11; 32]]).expect("one key");
        let read = read_maintain_registry(&store, Some(&wrong), FIX_NOW_NS, 3 * H_NS)
            .await
            .expect("outside read");
        assert_eq!(read.live, []);
        assert_eq!(read.stale, []);
        assert_eq!(
            read.rejects,
            [
                reject(ME, RecordReject::BadMac),
                reject(LIVE_A, RecordReject::BadMac),
                reject(LIVE_B, RecordReject::BadMac),
                reject(OVERSIZE, RecordReject::Oversize),
                reject(MALFORMED, RecordReject::Malformed),
                reject(MISSING_MAC, RecordReject::MissingMac),
                reject(BAD_MAC, RecordReject::BadMac),
                reject(STALE_STAMP, RecordReject::BadMac),
                reject(OLD_STAMP, RecordReject::BadMac),
            ]
        );
        assert_eq!(requests(&store), [1, 9, 0, 0, 0]);
    }

    proptest::proptest! {
        /// Arbitrary bytes, and a valid record with one byte changed, land in
        /// exactly one list of an outside read, with and without keys.
        #[test]
        fn outside_reader_gives_every_heartbeat_payload_one_typed_outcome(
            arbitrary in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..200),
            flip in proptest::prelude::any::<(proptest::sample::Index, u8)>(),
        ) {
            let m = membership();
            let store = MemoryStore::new();
            let w = worker(1).with_process_id(LIVE_A);
            futures::executor::block_on(w.write_heartbeat(&store, &m, FIX_NOW_NS)).expect("seed");
            let valid = futures::executor::block_on(
                store.get(&heartbeat_key(&LIVE_A), GetRange::Full),
            )
            .expect("get")
            .data;
            let mut flipped = valid.to_vec();
            let at = flip.0.index(flipped.len());
            flipped[at] ^= flip.1;
            for bytes in [arbitrary, flipped] {
                futures::executor::block_on(put_raw(&store, LIVE_A, bytes.clone()));
                for keys in [None, Some(m.keys())] {
                    let read = futures::executor::block_on(
                        read_maintain_registry(&store, keys, FIX_NOW_NS, 3 * H_NS),
                    )
                    .expect("no store fault");
                    proptest::prop_assert_eq!(
                        read.live.len()
                            + read.drained.len()
                            + read.stale.len()
                            + read.rejects.len(),
                        1
                    );
                    if keys.is_some() && bytes[..] != valid[..] {
                        proptest::prop_assert_eq!(read.rejects.len(), 1, "a changed record");
                    }
                }
            }
        }
    }
}
