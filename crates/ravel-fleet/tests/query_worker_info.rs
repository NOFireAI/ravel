//! The information block of the query worker record (ADR-5812 decision 3),
//! through the public API over `MemoryStore`.

#![allow(clippy::expect_used)]

use std::time::Duration;

use proptest::prelude::{Just, Strategy, any, prop_oneof};
use proptest::test_runner::TestCaseError;
use ravel_fleet::query_workers::{
    DRAINED_STAMP_NS, INFO_KEY_CONTEXT, MAX_RECORD_BYTES, QueryRegistryRead, QueryWorkerEntry,
    QueryWorkers, RecordKeys, RecordReject, query_worker_key, read_query_registry,
};
use ravel_fleet::worker_info::{
    InfoBlock, MAX_ADVERTISED_ADDRESS_BYTES, MAX_BUILD_VERSION_BYTES, MAX_MODE_BYTES, ProcessInfo,
    ProcessInfoTooLong, ReportedInfo,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutMode, PutOptions};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

const H: Duration = Duration::from_secs(60);
const H_NS: i64 = 60 * 1_000_000_000;
const WINDOW_NS: i64 = 3 * H_NS;
const NOW: i64 = 1_000 * H_NS;
const STARTED: i64 = NOW - 7 * H_NS;
const KEY_A: [u8; 32] = [0xA1; 32];
const KEY_B: [u8; 32] = [0xB2; 32];
const ID: Uuid = Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef);
const OTHER: Uuid = Uuid::from_u128(0xfedc_ba98_7654_3210_fedc_ba98_7654_3210);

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

/// The v0.41.0 live rule: admitted, and stamped inside the window.
fn released_live(bytes: &[u8], id: &str, file_key: &[u8; 32]) -> bool {
    released_admits(bytes, id, file_key).is_some_and(|record| {
        let stamp = record.started_unix_ns;
        NOW.saturating_sub(stamp) <= WINDOW_NS && stamp.saturating_sub(NOW) <= WINDOW_NS
    })
}

/// The ADR-5812 block MAC over the values in `info`, laid out here
/// independently of the crate: id, stamp, version, two strings, an empty
/// address, process start.
fn block_mac(id: &str, stamp_ns: i64, info: &Value, file_key: &[u8; 32]) -> String {
    let mut claim = Vec::new();
    claim.extend_from_slice(&(id.len() as u64).to_be_bytes());
    claim.extend_from_slice(id.as_bytes());
    claim.extend_from_slice(&stamp_ns.to_be_bytes());
    let version = info["info_version"].as_u64().expect("a version") as u32;
    claim.extend_from_slice(&version.to_be_bytes());
    for value in [&info["build_version"], &info["mode"], &json!("")] {
        let value = value.as_str().expect("a string");
        claim.extend_from_slice(&(value.len() as u64).to_be_bytes());
        claim.extend_from_slice(value.as_bytes());
    }
    let started = info["process_started_unix_ns"].as_i64().expect("a start");
    claim.extend_from_slice(&started.to_be_bytes());
    let key = blake3::derive_key("ravel query worker info v1", file_key);
    blake3::keyed_hash(&key, &claim).to_hex().to_string()
}

fn worker(file_keys: &[[u8; 32]]) -> QueryWorkers {
    let keys = RecordKeys::from_file_keys(file_keys).expect("non-empty key list");
    QueryWorkers::new("10.0.0.1:9443", 5, keys, H, 3)
}

fn process() -> ProcessInfo {
    ProcessInfo {
        build_version: "0.42.0".into(),
        mode: "query".into(),
        advertised_address: String::new(),
    }
}

fn reported() -> ReportedInfo {
    ReportedInfo {
        process: process(),
        process_started_unix_ns: STARTED,
    }
}

fn informed(file_keys: &[[u8; 32]]) -> QueryWorkers {
    worker(file_keys)
        .with_info(process(), STARTED)
        .expect("under the caps")
}

/// The `info` member that shows as [`reported`].
fn info_json() -> Value {
    json!({
        "info_version": 1,
        "build_version": "0.42.0",
        "mode": "query",
        "process_started_unix_ns": STARTED,
    })
}

/// The v0.41.0 object of `id` at `stamp_ns` with a record MAC under `KEY_A`,
/// ending in the raw JSON members `tail`.
fn object_with(id: Uuid, stamp_ns: i64, tail: &str) -> Vec<u8> {
    let record = ReleasedRecord {
        process_id: id.to_string(),
        fragment_endpoint: "10.0.0.1:9443".into(),
        protocol_version: 5,
        started_unix_ns: stamp_ns,
    };
    let signed = ReleasedSignedRecord {
        mac: Some(record_mac(&record, &KEY_A).to_hex().to_string()),
        record,
    };
    let mut bytes = serde_json::to_vec(&signed).expect("encode");
    bytes.pop();
    bytes.extend_from_slice(tail.as_bytes());
    bytes.push(b'}');
    bytes
}

/// `object_with` a block holding `info` and `mac`.
fn with_block(id: Uuid, stamp_ns: i64, info: &Value, mac: &Value) -> Vec<u8> {
    object_with(id, stamp_ns, &format!(r#","info":{info},"info_mac":{mac}"#))
}

/// `with_block` whose MAC verifies under `KEY_A`.
fn with_signed_block(id: Uuid, stamp_ns: i64, info: &Value) -> Vec<u8> {
    let mac = block_mac(&id.to_string(), stamp_ns, info, &KEY_A);
    with_block(id, stamp_ns, info, &json!(mac))
}

async fn put(store: &MemoryStore, id: &str, bytes: Vec<u8>) {
    store
        .put(
            &query_worker_key(id),
            bytes.into(),
            PutOptions {
                mode: PutMode::Overwrite,
                checksum: None,
            },
        )
        .await
        .expect("put");
}

async fn object(store: &MemoryStore, id: &str) -> Vec<u8> {
    store
        .get(&query_worker_key(id), GetRange::Full)
        .await
        .expect("get record")
        .data
        .to_vec()
}

/// A member's read, under `KEY_A`, of a registry holding only `bytes` at `id`,
/// with its reject counters in `RecordReject::ALL` order. The member's own
/// entry is taken out of `live`.
async fn member_read(
    id: &str,
    bytes: Vec<u8>,
) -> (QueryRegistryRead, [u64; RecordReject::ALL.len()]) {
    let store = MemoryStore::new();
    put(&store, id, bytes).await;
    let reader = worker(&[KEY_A]);
    let own = reader.process_id().to_string();
    let mut read = reader
        .registry_read(&store, NOW)
        .await
        .expect("registry read");
    let before = read.live.len();
    read.live.retain(|entry| entry.record.process_id != own);
    assert_eq!(read.live.len() + 1, before, "the reader lists itself once");
    (read, reader.record_rejects().by_reason().map(|(_, n)| n))
}

async fn keyless_read(id: &str, bytes: Vec<u8>) -> QueryRegistryRead {
    let store = MemoryStore::new();
    put(&store, id, bytes).await;
    read_query_registry(&store, None, NOW, WINDOW_NS)
        .await
        .expect("outside read")
}

/// Asserts that v0.41.0 and a member both have the record at `id` live, and
/// that the member counts no reject and finds `block` in it.
async fn assert_live_with(id: Uuid, bytes: Vec<u8>, block: InfoBlock, case: &str) {
    let id = id.to_string();
    assert!(released_live(&bytes, &id, &KEY_A), "{case}: v0.41.0");
    let (read, rejects) = member_read(&id, bytes).await;
    let [entry] = &read.live[..] else {
        panic!("{case}: the record stays live, got {read:?}");
    };
    assert_eq!(entry.record.process_id, id, "{case}");
    assert!(entry.verified, "{case}");
    assert_eq!(entry.info, block, "{case}");
    assert_eq!(rejects, [0; 5], "{case}: no reject is counted");
    assert_eq!(read.rejects, [], "{case}");
    assert_eq!((read.drained, read.stale), (vec![], vec![]), "{case}");
}

/// Asserts what a reader without keys finds in the live record at `ID`.
async fn assert_keyless(bytes: Vec<u8>, block: InfoBlock, case: &str) {
    let read = keyless_read(&ID.to_string(), bytes).await;
    let [entry] = &read.live[..] else {
        panic!("{case}: live without keys, got {read:?}");
    };
    assert!(!entry.verified, "{case}, no key");
    assert_eq!(entry.info, block, "{case}, no key");
}

/// The v0.41.0 envelope, `flatten` included, ignores an `info` object and an
/// `info_mac` string beside the record fields, and the record MAC verifies.
/// The object is one the writer makes without a block, with the two members
/// inserted.
#[tokio::test]
async fn the_v0_41_0_envelope_admits_a_query_record_with_an_information_block() {
    let store = MemoryStore::new();
    let sibling = worker(&[KEY_A]);
    let id = sibling.process_id().to_string();
    sibling.write_heartbeat(&store, NOW).await.expect("beat");
    let object = object(&store, &id).await;
    let plain = released_admits(&object, &id, &KEY_A).expect("admitted without a block");

    let mut value: Value = serde_json::from_slice(&object).expect("decode");
    let members = value.as_object_mut().expect("an object");
    members.insert("info".into(), info_json());
    members.insert("info_mac".into(), "ab".repeat(32).into());
    let with_block = serde_json::to_vec(&value).expect("encode");
    assert_eq!(released_admits(&with_block, &id, &KEY_A), Some(plain));
}

/// The written object is the v0.41.0 object followed by `info` and `info_mac`,
/// with the MAC this file computes from the claim and the context literal under
/// the first key. v0.41.0 admits it, a reader that lists that key second
/// verifies the block, and a reader's own entry shows what the reader writes.
#[tokio::test]
async fn a_written_block_matches_the_pinned_format() {
    assert_eq!(INFO_KEY_CONTEXT, "ravel query worker info v1");
    let store = MemoryStore::new();
    let sibling = informed(&[KEY_B, KEY_A]);
    let id = sibling.process_id().to_string();
    sibling.write_heartbeat(&store, NOW).await.expect("beat");
    let bytes = object(&store, &id).await;
    let released = released_admits(&bytes, &id, &KEY_B).expect("v0.41.0 admits it");
    assert_eq!(released.started_unix_ns, NOW, "still the heartbeat stamp");
    let want = format!(
        concat!(
            r#"{{"mac":"{}","process_id":"{}","fragment_endpoint":"10.0.0.1:9443","#,
            r#""protocol_version":5,"started_unix_ns":{},"#,
            r#""info":{{"info_version":1,"build_version":"0.42.0","mode":"query","#,
            r#""process_started_unix_ns":{}}},"info_mac":"{}"}}"#
        ),
        record_mac(&released, &KEY_B).to_hex(),
        id,
        NOW,
        STARTED,
        block_mac(&id, NOW, &info_json(), &KEY_B),
    );
    assert_eq!(String::from_utf8(bytes).expect("utf8"), want);

    let reader = informed(&[KEY_A, KEY_B]);
    let read = reader.registry_read(&store, NOW).await.expect("read");
    assert_eq!(read.live.len(), 2);
    for entry in &read.live {
        assert_eq!(entry.info, InfoBlock::Verified(reported()));
    }
}

/// The process start is written as given on every heartbeat while the stamp
/// moves, and the block verifies each time.
#[tokio::test]
async fn the_process_start_is_not_restamped() {
    let store = MemoryStore::new();
    let sibling = informed(&[KEY_A]);
    let id = sibling.process_id().to_string();
    for stamp in [NOW - H_NS, NOW] {
        sibling.write_heartbeat(&store, stamp).await.expect("beat");
        let (read, _) = member_read(&id, object(&store, &id).await).await;
        assert_eq!(read.live[0].record.started_unix_ns, stamp);
        assert_eq!(read.live[0].info, InfoBlock::Verified(reported()));
    }
}

/// A record without a block has an absent one, for a reader with and without
/// keys; so has one with a block MAC and no block.
#[tokio::test]
async fn a_record_without_a_block_has_an_absent_one() {
    let mac_alone = format!(r#","info_mac":"{}""#, "ab".repeat(32));
    for (case, tail) in [("no block", ""), ("MAC alone", mac_alone.as_str())] {
        let bytes = object_with(ID, NOW, tail);
        assert_live_with(ID, bytes.clone(), InfoBlock::Absent, case).await;
        assert_keyless(bytes, InfoBlock::Absent, case).await;
    }
}

/// A reader without keys shows the values with `verified` false whatever the
/// MAC member holds. A reader with a key rejects every MAC but the good one.
#[tokio::test]
async fn a_reader_without_keys_shows_the_block_unverified() {
    let info = info_json();
    let good = block_mac(&ID.to_string(), NOW, &info, &KEY_A);
    let foreign = block_mac(&ID.to_string(), NOW, &info, &KEY_B);
    let signed = with_block(ID, NOW, &info, &json!(good));
    assert_keyless(signed.clone(), InfoBlock::Unverified(reported()), "good").await;
    assert_live_with(ID, signed, InfoBlock::Verified(reported()), "good").await;
    for mac in [
        json!(foreign),
        json!(good[..62]),
        json!(good[..63]),
        json!(format!("{good}ab")),
        json!(format!("{}zz", &good[..62])),
        json!(""),
        json!(null),
        json!(true),
        json!(7),
        json!([good]),
        json!({ "mac": good }),
    ] {
        let case = format!("info_mac {mac}");
        let bytes = with_block(ID, NOW, &info, &mac);
        assert_keyless(bytes.clone(), InfoBlock::Unverified(reported()), &case).await;
        assert_live_with(ID, bytes, InfoBlock::Rejected, &case).await;
    }
    let no_mac = object_with(ID, NOW, &format!(r#","info":{info}"#));
    assert_keyless(no_mac.clone(), InfoBlock::Unverified(reported()), "no MAC").await;
    assert_live_with(ID, no_mac, InfoBlock::Rejected, "no MAC").await;
}

/// A block copied into another process's record, and one an earlier write of
/// the same process carried, are rejected as blocks. Both records stay live.
#[tokio::test]
async fn a_moved_or_kept_block_is_rejected_and_the_record_stays_live() {
    let store = MemoryStore::new();
    let sibling = informed(&[KEY_A]);
    let id = sibling.process_id();
    let written = async |stamp: i64| -> Value {
        sibling.write_heartbeat(&store, stamp).await.expect("beat");
        serde_json::from_slice(&object(&store, &id.to_string()).await).expect("decode")
    };
    let earlier = written(NOW - H_NS).await;
    let current = written(NOW).await;
    assert_eq!(current["info"], earlier["info"], "only the stamp differs");

    let block = |from: &Value, id: Uuid| with_block(id, NOW, &from["info"], &from["info_mac"]);
    let verified = InfoBlock::Verified(reported());
    assert_live_with(id, block(&current, id), verified, "in its own record").await;
    let moved = block(&current, OTHER);
    assert_live_with(OTHER, moved, InfoBlock::Rejected, "moved").await;
    let kept = block(&earlier, id);
    assert_live_with(id, kept, InfoBlock::Rejected, "kept").await;
}

/// Changing any one value the block MAC covers rejects the block. The record
/// MAC is computed for the changed record, so the record stays live and the
/// block MAC is the check that fails.
///
/// `info_version` is refused by its value before the MAC is checked;
/// `a_written_block_matches_the_pinned_format` is what pins it in the claim.
#[tokio::test]
async fn each_claim_field_changed_on_its_own_rejects_the_block() {
    let info = info_json();
    let mac = json!(block_mac(&ID.to_string(), NOW, &info, &KEY_A));
    let unchanged = with_block(ID, NOW, &info, &mac);
    assert_live_with(ID, unchanged, InfoBlock::Verified(reported()), "unchanged").await;

    let other_id = with_block(OTHER, NOW, &info, &mac);
    assert_live_with(OTHER, other_id, InfoBlock::Rejected, "process_id").await;
    let other_stamp = with_block(ID, NOW - 1, &info, &mac);
    assert_live_with(ID, other_stamp, InfoBlock::Rejected, "started_unix_ns").await;
    for (case, changes) in [
        ("info_version", vec![("info_version", json!(2))]),
        ("build_version", vec![("build_version", json!("0.42.1"))]),
        ("mode", vec![("mode", json!("all"))]),
        (
            "process_started_unix_ns",
            vec![("process_started_unix_ns", json!(STARTED + 1))],
        ),
        (
            "a byte moved from build_version to mode",
            vec![("build_version", json!("0.42.")), ("mode", json!("0query"))],
        ),
    ] {
        let mut info = info.clone();
        for (field, value) in changes {
            info[field] = value;
        }
        let bytes = with_block(ID, NOW, &info, &mac);
        assert_live_with(ID, bytes, InfoBlock::Rejected, case).await;
    }
}

/// An `info` of any JSON type but the block's object is a rejected block in a
/// record that stays live, as v0.41.0 has it. So is an object with a missing
/// member, a member of the wrong type, a version other than 1 or a string over
/// its cap, the last two under a MAC that verifies. Strings at their caps
/// verify, and a member the block does not define changes nothing.
#[tokio::test]
async fn a_malformed_info_rejects_the_block_and_not_the_record() {
    let mac = block_mac(&ID.to_string(), NOW, &info_json(), &KEY_A);
    let with = |field: &str, value: Value| {
        let mut info = info_json();
        info[field] = value;
        info
    };
    let mut cases: Vec<(String, Vec<u8>)> = Vec::new();
    for info in [
        json!(null),
        json!(true),
        json!(1),
        json!(-1.5),
        json!("0.42.0"),
        json!([]),
        // The four values in member order, which a derived decoder would take.
        json!([1, "0.42.0", "query", STARTED]),
        json!([info_json()]),
        json!({}),
        with("info_version", json!("1")),
        with("info_version", json!(1.0)),
        with("info_version", json!(-1)),
        with("build_version", json!(null)),
        with("mode", json!(["query"])),
        with("process_started_unix_ns", json!(u64::MAX)),
    ] {
        cases.push((info.to_string(), with_block(ID, NOW, &info, &json!(mac))));
    }
    for field in [
        "info_version",
        "build_version",
        "mode",
        "process_started_unix_ns",
    ] {
        let mut info = info_json();
        info.as_object_mut().expect("an object").remove(field);
        let bytes = with_block(ID, NOW, &info, &json!(mac));
        cases.push((format!("no {field}"), bytes));
    }
    for info in [
        with("info_version", json!(0)),
        with("info_version", json!(2)),
        with("build_version", json!("v".repeat(65))),
        with("mode", json!("m".repeat(17))),
    ] {
        cases.push((info.to_string(), with_signed_block(ID, NOW, &info)));
    }
    for (case, bytes) in cases {
        assert_keyless(bytes.clone(), InfoBlock::Rejected, &case).await;
        assert_live_with(ID, bytes, InfoBlock::Rejected, &case).await;
    }

    let mut caps = with("build_version", json!("v".repeat(64)));
    caps["mode"] = json!("m".repeat(16));
    let shown = InfoBlock::Verified(ReportedInfo {
        process: ProcessInfo {
            build_version: "v".repeat(64),
            mode: "m".repeat(16),
            advertised_address: String::new(),
        },
        process_started_unix_ns: STARTED,
    });
    assert_live_with(ID, with_signed_block(ID, NOW, &caps), shown, "at the caps").await;

    let unknown = with("advertised_address", json!("elsewhere.example:1"));
    let bytes = with_signed_block(ID, NOW, &unknown);
    let shown = InfoBlock::Verified(reported());
    assert_live_with(ID, bytes, shown, "an unknown member").await;
}

/// A repeated `info` or `info_mac`, or a repeated member inside `info`, is a
/// rejected block in a record both readers admit. A repeated record member or
/// `mac` is `malformed` to both.
#[tokio::test]
async fn a_duplicate_key_is_judged_as_v0_41_0_judges_it() {
    let info = info_json();
    let mac = block_mac(&ID.to_string(), NOW, &info, &KEY_A);
    let good = format!(r#","info":{info},"info_mac":"{mac}""#);
    let inner = info.to_string().replacen('{', r#"{"mode":"all","#, 1);
    for (case, tail) in [
        ("info twice", format!(r#"{good},"info":{info}"#)),
        ("info null twice", r#","info":null,"info":null"#.to_string()),
        ("info_mac twice", format!(r#"{good},"info_mac":"{mac}""#)),
        (
            "mode twice",
            format!(r#","info":{inner},"info_mac":"{mac}""#),
        ),
    ] {
        let bytes = object_with(ID, NOW, &tail);
        assert_live_with(ID, bytes, InfoBlock::Rejected, case).await;
    }

    let id = ID.to_string();
    for member in [
        format!(r#""process_id":"{id}""#),
        r#""fragment_endpoint":"10.0.0.1:9443""#.to_string(),
        r#""protocol_version":5"#.to_string(),
        format!(r#""started_unix_ns":{NOW}"#),
        format!(r#""mac":"{mac}""#),
    ] {
        let bytes = object_with(ID, NOW, &format!("{good},{member}"));
        assert!(!released_live(&bytes, &id, &KEY_A), "{member}: v0.41.0");
        let (read, rejects) = member_read(&id, bytes).await;
        assert_eq!(read.live, [], "{member}");
        assert_eq!(rejects, [0, 0, 0, 1, 0], "{member}: malformed");
    }
}

/// A block value `serde_json` cannot parse (an unpaired surrogate, a number out
/// of range, nesting past its limit) makes the object `malformed` to v0.41.0
/// and to this reader alike.
#[tokio::test]
async fn an_unparsable_block_value_is_malformed_as_in_v0_41_0() {
    let id = ID.to_string();
    let nested = format!("{}{}", "[".repeat(200), "]".repeat(200));
    for value in [r#""\ud800""#, "1e999", nested.as_str()] {
        for member in ["info", "info_mac"] {
            let bytes = object_with(ID, NOW, &format!(r#","{member}":{value}"#));
            assert!(released_admits(&bytes, &id, &KEY_A).is_none(), "{value}");
            let (read, rejects) = member_read(&id, bytes).await;
            assert_eq!(read.live, [], "{member}: {value}");
            assert_eq!(rejects, [0, 0, 0, 1, 0], "{member}: {value}");
        }
    }
}

/// A drained record carries the block, signed with the drained stamp. It is in
/// `drained` and counts no reject; v0.41.0 verifies it and finds it outside the
/// window.
#[tokio::test]
async fn a_drained_record_carries_the_block() {
    let store = MemoryStore::new();
    let sibling = informed(&[KEY_A]);
    let id = sibling.process_id().to_string();
    sibling.mark_drained(&store).await.expect("drain");
    let bytes = object(&store, &id).await;
    let released = released_admits(&bytes, &id, &KEY_A).expect("signed");
    assert_eq!(released.started_unix_ns, DRAINED_STAMP_NS);
    assert!(!released_live(&bytes, &id, &KEY_A));

    let (read, rejects) = member_read(&id, bytes.clone()).await;
    let blocks = |entries: &[QueryWorkerEntry]| -> Vec<InfoBlock> {
        entries.iter().map(|entry| entry.info.clone()).collect()
    };
    assert_eq!(blocks(&read.drained), [InfoBlock::Verified(reported())]);
    assert_eq!((read.live, read.stale), (vec![], vec![]));
    assert_eq!((read.rejects, rejects), (vec![], [0; 5]));

    let keyless = keyless_read(&id, bytes).await;
    assert_eq!(
        blocks(&keyless.drained),
        [InfoBlock::Unverified(reported())]
    );
}

/// The builder refuses each value one byte over its cap with the shared error.
/// An address is checked and then left out of what the worker writes and shows.
#[tokio::test]
async fn a_value_over_its_cap_is_refused_by_the_builder() {
    let values = |build: usize, mode: usize, address: usize| ProcessInfo {
        build_version: "v".repeat(build),
        mode: "m".repeat(mode),
        advertised_address: "a".repeat(address),
    };
    for (info, field, bytes, max_bytes) in [
        (values(65, 16, 255), "build_version", 65, 64),
        (values(64, 17, 255), "mode", 17, 16),
        (values(64, 16, 256), "advertised_address", 256, 255),
    ] {
        assert_eq!(
            worker(&[KEY_A]).with_info(info, STARTED).map(|_| ()),
            Err(ProcessInfoTooLong {
                field,
                bytes,
                max_bytes
            })
        );
    }

    let store = MemoryStore::new();
    let addressed = ProcessInfo {
        advertised_address: "query-0.example:4319".into(),
        ..process()
    };
    let me = worker(&[KEY_A])
        .with_info(addressed, STARTED)
        .expect("under the caps");
    me.write_heartbeat(&store, NOW).await.expect("beat");
    let id = me.process_id().to_string();
    let bytes = object(&store, &id).await;
    assert!(!String::from_utf8_lossy(&bytes).contains("query-0.example"));
    let (read, _) = member_read(&id, bytes).await;
    assert_eq!(read.live[0].info, InfoBlock::Verified(reported()));
    let own = me.registry_read(&store, NOW).await.expect("read");
    assert_eq!(own.live[0].info, InfoBlock::Verified(reported()));
}

/// The largest object the writer makes at the block's caps: control characters,
/// which JSON escapes to 6 bytes each, and the longest stamp and start time.
/// The fragment endpoint has no cap of its own; a 255 byte host with a port
/// stands in for the longest one here.
#[tokio::test]
async fn the_largest_record_is_under_the_read_bound() {
    let largest = |fill: &str| ProcessInfo {
        build_version: fill.repeat(MAX_BUILD_VERSION_BYTES),
        mode: fill.repeat(MAX_MODE_BYTES),
        advertised_address: "a".repeat(MAX_ADVERTISED_ADDRESS_BYTES),
    };
    let endpoint = format!("{}:65535", "h".repeat(255));
    for (fill, want) in [("v", 739), ("\u{1}", 1139)] {
        let store = MemoryStore::new();
        let keys = RecordKeys::from_file_keys(&[KEY_A]).expect("one key");
        let me = QueryWorkers::new(endpoint.as_str(), u32::MAX, keys, H, 3)
            .with_info(largest(fill), i64::MIN)
            .expect("at the caps");
        me.mark_drained(&store).await.expect("drain");
        let id = me.process_id().to_string();
        let bytes = object(&store, &id).await;
        assert!((bytes.len() as u64) < MAX_RECORD_BYTES);
        assert_eq!(bytes.len(), want);
        let (read, _) = member_read(&id, bytes).await;
        assert!(matches!(read.drained[0].info, InfoBlock::Verified(_)));
    }
}

/// Reads `bytes` as a member and without keys, and checks the member's live set
/// against the v0.41.0 reader's. Returns the block the member found in a live
/// record.
fn block_of_live(bytes: &[u8]) -> Result<Option<InfoBlock>, TestCaseError> {
    let id = ID.to_string();
    let released = released_live(bytes, &id, &KEY_A);
    let (read, rejects) = futures::executor::block_on(member_read(&id, bytes.to_vec()));
    proptest::prop_assert_eq!(!read.live.is_empty(), released);
    let keyless = futures::executor::block_on(keyless_read(&id, bytes.to_vec()));
    for read in [&read, &keyless] {
        proptest::prop_assert_eq!(
            read.live.len() + read.drained.len() + read.stale.len() + read.rejects.len(),
            1,
            "one outcome for the record"
        );
    }
    if released {
        proptest::prop_assert_eq!(rejects, [0; 5]);
    }
    for entry in &keyless.live {
        proptest::prop_assert!(!matches!(entry.info, InfoBlock::Verified(_)));
    }
    Ok(read.live.first().map(|entry| entry.info.clone()))
}

/// Any JSON value, with the block's own member names among the object keys.
fn any_json() -> impl Strategy<Value = Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::from),
        any::<i64>().prop_map(Value::from),
        any::<f64>().prop_map(Value::from),
        any::<String>().prop_map(Value::from),
        Just(info_json()),
    ];
    let key = prop_oneof![
        Just("info_version".to_string()),
        Just("build_version".to_string()),
        Just("mode".to_string()),
        Just("process_started_unix_ns".to_string()),
        any::<String>(),
    ];
    leaf.prop_recursive(3, 12, 4, move |inner| {
        prop_oneof![
            proptest::collection::vec(inner.clone(), 0..4).prop_map(Value::from),
            proptest::collection::vec((key.clone(), inner), 0..4)
                .prop_map(|members| Value::Object(members.into_iter().collect())),
        ]
    })
}

proptest::proptest! {
    /// Whatever JSON `info` and `info_mac` hold, the live set is the one the
    /// same record gives without them, and only the signed block verifies.
    #[test]
    fn the_live_set_does_not_depend_on_the_block(info in any_json(), mac in any_json()) {
        proptest::prop_assert_eq!(
            block_of_live(&object_with(ID, NOW, ""))?,
            Some(InfoBlock::Absent)
        );
        proptest::prop_assert_eq!(
            block_of_live(&with_signed_block(ID, NOW, &info_json()))?,
            Some(InfoBlock::Verified(reported()))
        );
        proptest::prop_assert_eq!(
            block_of_live(&with_block(ID, NOW, &info, &mac))?,
            Some(InfoBlock::Rejected)
        );
    }

    /// Arbitrary objects, and arbitrary bytes in the place of the block or of
    /// its value, give one typed outcome and the v0.41.0 reader's live set.
    #[test]
    fn arbitrary_bytes_give_a_typed_result(
        arbitrary in proptest::collection::vec(any::<u8>(), 0..200),
    ) {
        block_of_live(&arbitrary)?;
        for tail in [",", r#","info":"#, r#","info_mac":"#] {
            let mut bytes = object_with(ID, NOW, tail);
            bytes.pop();
            bytes.extend_from_slice(&arbitrary);
            bytes.push(b'}');
            block_of_live(&bytes)?;
        }
    }

    /// A signed object with one byte changed anywhere gives one typed outcome
    /// and the v0.41.0 reader's live set, and shows no value that was not
    /// signed.
    #[test]
    fn a_corrupted_object_shows_no_unsigned_value(
        at in any::<proptest::sample::Index>(),
        mask in 1u8..,
    ) {
        let mut bytes = with_signed_block(ID, NOW, &info_json());
        let at = at.index(bytes.len());
        bytes[at] ^= mask;
        if let Some(InfoBlock::Verified(shown)) = block_of_live(&bytes)? {
            proptest::prop_assert_eq!(shown, reported());
        }
    }
}
