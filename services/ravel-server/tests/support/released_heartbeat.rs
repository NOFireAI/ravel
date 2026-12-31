//! The maintain heartbeat record as release v0.41.0 reads it: fields 1 to 5,
//! no information block and no drained list. Written out here, not taken from
//! `ravel-fleet`, so a change of the reader there does not change it.
//! Included with `#[path]` by each test binary that needs it.

#![allow(dead_code)]

use prost::Message as _;

#[derive(Clone, PartialEq, prost::Message)]
pub struct ReleasedHeartbeat {
    #[prost(uint32, tag = "1")]
    pub format_version: u32,
    #[prost(bytes = "vec", tag = "2")]
    pub process_id: Vec<u8>,
    #[prost(sfixed64, tag = "3")]
    pub started_unix_ns: i64,
    #[prost(sfixed64, tag = "4")]
    pub heartbeat_unix_ns: i64,
    #[prost(bytes = "vec", tag = "5")]
    pub mac: Vec<u8>,
}

/// The record in `bytes` when the released reader verifies it under `file_key`.
pub fn admitted(bytes: &[u8], id: &[u8; 16], file_key: &[u8; 32]) -> Option<ReleasedHeartbeat> {
    let record = ReleasedHeartbeat::decode(bytes).ok()?;
    let mut claim = 2u32.to_be_bytes().to_vec();
    claim.extend_from_slice(&(record.process_id.len() as u64).to_be_bytes());
    claim.extend_from_slice(&record.process_id);
    claim.extend_from_slice(&record.started_unix_ns.to_be_bytes());
    claim.extend_from_slice(&record.heartbeat_unix_ns.to_be_bytes());
    let key = blake3::derive_key("ravel maintain worker record v1", file_key);
    (record.process_id == id
        && record.format_version == 2
        && record.mac == blake3::keyed_hash(&key, &claim).as_bytes())
    .then_some(record)
}

/// The released staleness rule. An admitted record that is stale is out of the
/// live set and counted as `stale_stamp`.
pub fn is_stale(now_ns: i64, heartbeat_unix_ns: i64, window_ns: i64) -> bool {
    now_ns.saturating_sub(heartbeat_unix_ns) > window_ns
        || heartbeat_unix_ns.saturating_sub(now_ns) > window_ns
}
