//! The registry record of a gateway process (ADR-5812 decision 4).
//!
//! A process that serves ingest and runs no maintenance loop has a
//! [`GatewayHeartbeat`] of its own at
//!
//! ```text
//! sys/gateway/workers/<process_id>
//! ```
//!
//! written with [`PutMode::Overwrite`]. The record tells an operator that the
//! process exists, which release and mode it runs and whether it stopped on
//! purpose. It is **not membership**: [`crate::worker_set`] and
//! [`crate::query_workers`] list their own prefixes, and reject a gateway record
//! copied under either.
//!
//! `ravel-server` writes it and, in the maintaining process that owns the unit
//! named by the prefix, reaps it. `ravel-cli cluster status` reads it, and no
//! server does.
//!
//! # Record authentication
//!
//! The record has one MAC, over every field above it, the information block
//! included ([`GATEWAY_RECORD_KEY_CONTEXT`]). Its key is derived from the
//! deployment key. A gateway on an unkeyed bucket has none and writes an empty
//! MAC.
//!
//! A reader with the key rejects an empty MAC as [`RecordReject::MissingMac`]
//! and one that does not verify as [`RecordReject::BadMac`]. A reader without it
//! checks no MAC and returns every record that decodes with `verified` false.
//!
//! A reader cannot rebuild the claim of a record whose information block does not
//! decode, or is of a later version that puts more values under the MAC. It
//! still returns the record in the list its stamp puts it in, with
//! [`InfoBlock::Rejected`] and `verified` false, whether or not it holds the key.
//! A row with `verified` false, live or drained, may be forged by any holder of
//! the gateway role's PUT grant, on a keyed bucket too: the block and the MAC are
//! the writer's to choose.

use prost::Message;
use ravel_object_store::{ObjectStoreBackend, PutMode, PutOptions, StoreError, list_all};
use ravel_proto::sys::v1::{GatewayHeartbeat, WorkerInfo};
use uuid::Uuid;

pub use crate::query_workers::ReapPass;
use crate::query_workers::reap_keys_under;
pub use crate::record_auth::{
    DRAINED_STAMP_NS, MAX_RECORD_BYTES, RecordReject, RejectedRecord, UnfetchedRecord,
};
use crate::record_auth::{DerivedKeys, read_bounded};
use crate::worker_info::{
    InfoBlock, ProcessInfo, ProcessInfoTooLong, ReportedInfo, WORKER_INFO_VERSION, push_info,
    push_sized,
};
use crate::worker_set::{is_stale, mtime_stale, reap_horizon_ns};

/// The prefix every gateway process's record lives under (ADR-5812 decision 4).
pub const GATEWAY_WORKERS_PREFIX: &str = "sys/gateway/workers/";

/// The one [`GatewayHeartbeat`] `format_version` this build writes and reads. A
/// record with any other is [`RecordReject::Malformed`], with or without a key.
pub const GATEWAY_RECORD_FORMAT_VERSION: u32 = 1;

/// The `blake3::derive_key` context the record key is derived from the
/// deployment key under (ADR-5812 decision 4). Distinct from the contexts of the
/// other two registries and of `sys/compat`, so a MAC minted under one of those
/// does not verify here.
pub const GATEWAY_RECORD_KEY_CONTEXT: &str = "ravel gateway worker record v1";

/// The key of one gateway process's record.
pub fn gateway_worker_key(process_id: &Uuid) -> String {
    format!("{GATEWAY_WORKERS_PREFIX}{process_id}")
}

/// The process id a record key names, or `None` for a key that is not
/// `sys/gateway/workers/<uuid>`.
fn process_id_of(key: &str) -> Option<Uuid> {
    let raw = key.strip_prefix(GATEWAY_WORKERS_PREFIX)?;
    Uuid::parse_str(raw).ok()
}

/// The key gateway records are signed and verified with:
/// `blake3::derive_key(`[`GATEWAY_RECORD_KEY_CONTEXT`]`, deployment_key)`.
#[derive(Clone, Debug)]
pub struct GatewayRecordKey(DerivedKeys);

impl GatewayRecordKey {
    pub fn from_deployment_key(deployment_key: &[u8; 32]) -> Self {
        GatewayRecordKey(DerivedKeys::from_one(
            GATEWAY_RECORD_KEY_CONTEXT,
            deployment_key,
        ))
    }
}

/// The bytes the record MAC covers, built from field values because protobuf
/// encoding is not canonical: `format_version` (u32 BE), `process_id` (u64 BE
/// length, then the bytes), `heartbeat_unix_ns` (i64 BE), then the block's
/// `info_version` (u32 BE), `build_version`, `mode` and `advertised_address`
/// (each a u64 BE length, then the bytes) and `process_started_unix_ns` (i64
/// BE). A record with no block, which [`GatewayWorker`] does not write, has
/// nothing after `heartbeat_unix_ns`.
fn record_claim(record: &GatewayHeartbeat) -> Vec<u8> {
    let mut claim = Vec::new();
    claim.extend_from_slice(&record.format_version.to_be_bytes());
    push_sized(&mut claim, &record.process_id);
    claim.extend_from_slice(&record.heartbeat_unix_ns.to_be_bytes());
    if let Some(info) = &record.info {
        push_info(&mut claim, info);
    }
    claim
}

/// One gateway process's writer for its own record.
#[derive(Debug, Clone)]
pub struct GatewayWorker {
    process_id: Uuid,
    info: ReportedInfo,
    key: Option<GatewayRecordKey>,
}

impl GatewayWorker {
    /// A writer for the record of `process_id`. `key` is `None` on an unkeyed
    /// bucket, where the record's MAC is empty. Refuses a value of `info` over
    /// its cap.
    pub fn new(
        process_id: Uuid,
        info: ProcessInfo,
        process_started_unix_ns: i64,
        key: Option<GatewayRecordKey>,
    ) -> Result<Self, ProcessInfoTooLong> {
        info.check_caps()?;
        Ok(GatewayWorker {
            process_id,
            info: ReportedInfo {
                process: info,
                process_started_unix_ns,
            },
            key,
        })
    }

    pub fn process_id(&self) -> Uuid {
        self.process_id
    }

    /// Write the record stamped `now_ns`, the injected clock reading.
    pub async fn write_heartbeat(
        &self,
        store: &dyn ObjectStoreBackend,
        now_ns: i64,
    ) -> Result<(), StoreError> {
        self.put_record(store, now_ns).await
    }

    /// Overwrite the record with [`DRAINED_STAMP_NS`] as its stamp. The caller
    /// must have stopped writing heartbeats first, since a later one makes the
    /// process live again.
    pub async fn mark_drained(&self, store: &dyn ObjectStoreBackend) -> Result<(), StoreError> {
        self.put_record(store, DRAINED_STAMP_NS).await
    }

    async fn put_record(
        &self,
        store: &dyn ObjectStoreBackend,
        stamp_ns: i64,
    ) -> Result<(), StoreError> {
        let mut record = GatewayHeartbeat {
            format_version: GATEWAY_RECORD_FORMAT_VERSION,
            process_id: self.process_id.as_bytes().to_vec(),
            heartbeat_unix_ns: stamp_ns,
            info: Some(self.info.to_block()),
            mac: Vec::new(),
        };
        if let Some(GatewayRecordKey(keys)) = &self.key {
            record.mac = keys.mac(&record_claim(&record)).as_bytes().to_vec();
        }
        store
            .put(
                &gateway_worker_key(&self.process_id),
                record.encode_to_vec().into(),
                PutOptions {
                    mode: PutMode::Overwrite,
                    checksum: None,
                },
            )
            .await?;
        Ok(())
    }
}

/// One gateway process's record, as [`read_gateway_registry`] returns it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatewayWorkerRecord {
    pub process_id: Uuid,
    pub heartbeat_unix_ns: i64,
    /// Whether the record's MAC verified. `false` when the reader was given no
    /// key, and when the information block does not decode or is of another
    /// version whose MAC this build cannot check.
    pub verified: bool,
    /// The record's information block, which has no part in which list of a
    /// [`GatewayRegistryRead`] the record is in.
    pub info: InfoBlock,
}

/// What one listing of `sys/gateway/workers/` and the GETs it calls for show. A
/// key that is not `sys/gateway/workers/<uuid>` appears in no list.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct GatewayRegistryRead {
    /// Records stamped inside the liveness window, sorted by process id and
    /// deduplicated.
    pub live: Vec<GatewayWorkerRecord>,
    /// Records stamped [`DRAINED_STAMP_NS`], in LIST order.
    pub drained: Vec<GatewayWorkerRecord>,
    /// Records with any other stamp outside the window, past or future, in LIST
    /// order.
    pub stale: Vec<GatewayWorkerRecord>,
    /// Keys the LIST already shows past the window, in LIST order: stale and
    /// unverified, whether the process drained or died.
    pub unfetched: Vec<UnfetchedRecord>,
    /// Every other record, in LIST order, each with its reason.
    pub rejects: Vec<RejectedRecord>,
}

/// Read the gateway records. Nothing is written or deleted. `window_ns` is the
/// liveness window the records are judged against;
/// [`default_liveness_window_ns`](crate::query_workers::default_liveness_window_ns)
/// is the one for a record written every
/// [`DEFAULT_HEARTBEAT_INTERVAL`](crate::worker_set::DEFAULT_HEARTBEAT_INTERVAL).
///
/// With `key` `None` no MAC is checked: a record that decodes is returned with
/// `verified` false, and only `malformed` and `oversize` rejects are reported.
///
/// Costs the LIST pages of the prefix plus one range GET per record key with a
/// fresh modification time, except that an empty object is `malformed` without
/// a GET. A failed LIST or GET is an `Err`.
pub async fn read_gateway_registry(
    store: &dyn ObjectStoreBackend,
    key: Option<&GatewayRecordKey>,
    now_ns: i64,
    window_ns: i64,
) -> Result<GatewayRegistryRead, StoreError> {
    let mut read = GatewayRegistryRead::default();
    for meta in list_all(store, GATEWAY_WORKERS_PREFIX).await? {
        let Some(process_id) = process_id_of(&meta.key) else {
            continue;
        };
        if mtime_stale(now_ns, meta.last_modified_unix_ms, window_ns) {
            read.unfetched.push(UnfetchedRecord {
                key: meta.key,
                process_id,
                last_modified_unix_ms: meta.last_modified_unix_ms,
            });
            continue;
        }
        let record = match read_bounded(store, &meta).await? {
            Ok(got) => decode_record(got.data.as_ref(), process_id, key),
            Err(reason) => Err(reason),
        };
        match record {
            Ok(record) if record.heartbeat_unix_ns == DRAINED_STAMP_NS => read.drained.push(record),
            Ok(record) if is_stale(now_ns, record.heartbeat_unix_ns, window_ns) => {
                read.stale.push(record);
            }
            Ok(record) => read.live.push(record),
            Err(reason) => read.rejects.push(RejectedRecord {
                key: meta.key,
                reason,
            }),
        }
    }
    read.live.sort_by_key(|record| record.process_id);
    read.live.dedup_by_key(|record| record.process_id);
    Ok(read)
}

/// A [`GatewayHeartbeat`] without its information block. Decoding these fields
/// on their own makes the block an unknown field, so a block that does not
/// decode cannot fail the record.
#[derive(Clone, PartialEq, prost::Message)]
struct RecordFields {
    #[prost(uint32, tag = "1")]
    format_version: u32,
    #[prost(bytes = "vec", tag = "2")]
    process_id: Vec<u8>,
    #[prost(sfixed64, tag = "3")]
    heartbeat_unix_ns: i64,
    #[prost(bytes = "vec", tag = "5")]
    mac: Vec<u8>,
}

fn decode_record(
    bytes: &[u8],
    process_id: Uuid,
    key: Option<&GatewayRecordKey>,
) -> Result<GatewayWorkerRecord, RecordReject> {
    let fields = RecordFields::decode(bytes).map_err(|_| RecordReject::Malformed)?;
    if fields.format_version != GATEWAY_RECORD_FORMAT_VERSION
        || fields.process_id.as_slice() != process_id.as_bytes()
    {
        return Err(RecordReject::Malformed);
    }
    // Checked before the block is looked at, so a block that does not decode
    // does not excuse a missing or misshapen MAC.
    let presented = match key {
        None => None,
        Some(_) if fields.mac.is_empty() => return Err(RecordReject::MissingMac),
        Some(key) => {
            let mac =
                <[u8; 32]>::try_from(fields.mac.as_slice()).map_err(|_| RecordReject::BadMac)?;
            Some((key, blake3::Hash::from_bytes(mac)))
        }
    };
    let (verified, info) = match (GatewayHeartbeat::decode(bytes), presented) {
        // The MAC covers the block's values, so there is no claim to check.
        (Err(_), _) => (false, InfoBlock::Rejected),
        (Ok(record), None) => (false, shown(record.info.as_ref(), InfoBlock::Unverified)),
        (Ok(record), Some((GatewayRecordKey(keys), mac))) => {
            if keys.verifies(&record_claim(&record), &mac) {
                (true, shown(record.info.as_ref(), InfoBlock::Verified))
            } else if has_other_version(record.info.as_ref()) {
                // A later version can put values under the MAC that this build
                // does not know, so there is no claim to check here either.
                (false, InfoBlock::Rejected)
            } else {
                return Err(RecordReject::BadMac);
            }
        }
    };
    Ok(GatewayWorkerRecord {
        process_id,
        heartbeat_unix_ns: fields.heartbeat_unix_ns,
        verified,
        info,
    })
}

/// Whether the block is of a version this build does not write.
fn has_other_version(info: Option<&WorkerInfo>) -> bool {
    info.is_some_and(|info| info.info_version != WORKER_INFO_VERSION)
}

/// The block as a reader shows it, `as_checked` when its version and lengths
/// are good.
fn shown(info: Option<&WorkerInfo>, as_checked: fn(ReportedInfo) -> InfoBlock) -> InfoBlock {
    match info {
        None => InfoBlock::Absent,
        Some(info) => ReportedInfo::from_block(info).map_or(InfoBlock::Rejected, as_checked),
    }
}

/// Delete every record under `sys/gateway/workers/` past the reap horizon of
/// `liveness_window_ns` (twice the window), judged from the modification time
/// the LIST result carries. Costs the LIST pages and one DELETE per dead key,
/// and reads no record.
///
/// Keeps a key that is not `sys/gateway/workers/<uuid>`, and a key whose
/// modification time the backend reports as unknown or as being in the future.
/// The caller needs the delete grant on the prefix, which `deploy/iam` gives
/// the maintain role and not the gateway role.
///
/// A failed LIST is an `Err`. A failed DELETE is handled as
/// [`reap_keys`](crate::query_workers::reap_keys) does.
pub async fn reap_dead_gateway_workers(
    store: &dyn ObjectStoreBackend,
    now_ns: i64,
    liveness_window_ns: i64,
) -> Result<ReapPass, StoreError> {
    let horizon = reap_horizon_ns(liveness_window_ns);
    let reapable: Vec<String> = list_all(store, GATEWAY_WORKERS_PREFIX)
        .await?
        .into_iter()
        .filter(|meta| {
            process_id_of(&meta.key).is_some()
                && mtime_stale(now_ns, meta.last_modified_unix_ms, horizon)
        })
        .map(|meta| meta.key)
        .collect();
    Ok(reap_keys_under(GATEWAY_WORKERS_PREFIX, store, &reapable).await)
}
