//! The information block of the query worker record (ADR-5812 decision 3),
//! through the public API over `MemoryStore`.

#![allow(clippy::expect_used)]

use std::time::Duration;

use ravel_fleet::query_workers::{QueryWorkers, RecordKeys, query_worker_key};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend};
use serde::{Deserialize, Serialize};

const H: Duration = Duration::from_secs(60);
const NOW: i64 = 1_000 * 60 * 1_000_000_000;
const KEY_A: [u8; 32] = [0xA1; 32];

/// `QueryWorkerRecord` as v0.41.0 declares it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ReleasedRecord {
    process_id: String,
    fragment_endpoint: String,
    protocol_version: u32,
    started_unix_ns: i64,
}

/// `SignedRecord` as v0.41.0 declares it.
#[derive(Serialize, Deserialize)]
struct ReleasedSignedRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mac: Option<String>,
    #[serde(flatten)]
    record: ReleasedRecord,
}

/// The v0.41.0 record MAC: `record_claim` under the derived record key.
fn record_mac(record: &ReleasedRecord, file_key: &[u8; 32]) -> blake3::Hash {
    let mut claim = Vec::new();
    for field in [&record.process_id, &record.fragment_endpoint] {
        claim.extend_from_slice(&(field.len() as u64).to_be_bytes());
        claim.extend_from_slice(field.as_bytes());
    }
    claim.extend_from_slice(&record.protocol_version.to_be_bytes());
    claim.extend_from_slice(&record.started_unix_ns.to_be_bytes());
    let key = blake3::derive_key("ravel query worker record v1", file_key);
    blake3::keyed_hash(&key, &claim)
}

/// The v0.41.0 reader up to `bad_mac`: decode the envelope, compare the id,
/// verify the MAC.
fn released_admits(bytes: &[u8], id: &str, file_key: &[u8; 32]) -> Option<ReleasedRecord> {
    let signed: ReleasedSignedRecord = serde_json::from_slice(bytes).ok()?;
    let presented = blake3::Hash::from_hex(signed.mac?.as_bytes()).ok()?;
    (signed.record.process_id == id && record_mac(&signed.record, file_key) == presented)
        .then_some(signed.record)
}

fn worker(file_keys: &[[u8; 32]]) -> QueryWorkers {
    let keys = RecordKeys::from_file_keys(file_keys).expect("non-empty key list");
    QueryWorkers::new("10.0.0.1:9443", 5, keys, H, 3)
}

/// The v0.41.0 envelope, `flatten` included, ignores an `info` object and an
/// `info_mac` string beside the record fields, and the record MAC verifies.
#[tokio::test]
async fn the_v0_41_0_envelope_admits_a_query_record_with_an_information_block() {
    let store = MemoryStore::new();
    let sibling = worker(&[KEY_A]);
    let id = sibling.process_id().to_string();
    sibling.write_heartbeat(&store, NOW).await.expect("beat");
    let object = store
        .get(&query_worker_key(&id), GetRange::Full)
        .await
        .expect("get record")
        .data
        .to_vec();
    let plain = released_admits(&object, &id, &KEY_A).expect("admitted without a block");

    let mut value: serde_json::Value = serde_json::from_slice(&object).expect("decode");
    let members = value.as_object_mut().expect("an object");
    members.insert(
        "info".into(),
        serde_json::json!({
            "info_version": 1,
            "build_version": "0.42.0",
            "mode": "query",
            "process_started_unix_ns": NOW - 7,
        }),
    );
    members.insert("info_mac".into(), "ab".repeat(32).into());
    let with_block = serde_json::to_vec(&value).expect("encode");
    assert_eq!(released_admits(&with_block, &id, &KEY_A), Some(plain));
}
