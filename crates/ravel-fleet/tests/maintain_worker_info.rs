//! The information block and the drained stamp of the maintain heartbeat
//! (ADR-5812 decisions 1 and 2), through the public API over `MemoryStore`.

#![allow(clippy::expect_used)]

use std::time::Duration;

use prost::Message;
use ravel_fleet::query_workers;
use ravel_fleet::worker_info::{
    InfoBlock, MAX_ADVERTISED_ADDRESS_BYTES, MAX_BUILD_VERSION_BYTES, MAX_MODE_BYTES, ProcessInfo,
    ProcessInfoTooLong, ReportedInfo, WORKER_INFO_VERSION,
};
use ravel_fleet::worker_set::{
    DEFAULT_UNIT_CONCURRENCY, DRAINED_STAMP_NS, MaintainMembership, MaintainRecordKeys,
    MaintainRegistryRead, MaintainWorkerRecord, RecordReject, WorkerSet, heartbeat_key,
    read_maintain_registry,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutMode, PutOptions};
use ravel_proto::sys::v1::{WorkerHeartbeat, WorkerInfo};
use uuid::Uuid;

const H: Duration = Duration::from_secs(60);
const H_NS: i64 = 60 * 1_000_000_000;
const WINDOW_NS: i64 = 3 * H_NS;
const NOW: i64 = 1_000 * H_NS;
const STARTED: i64 = NOW - 7;
const KEY_A: [u8; 32] = [0xA1; 32];
const KEY_B: [u8; 32] = [0xB2; 32];
const ID: Uuid = Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef);
const OTHER: Uuid = Uuid::from_u128(0xfedc_ba98_7654_3210_fedc_ba98_7654_3210);
const READER: Uuid = Uuid::from_u128(1);

/// `WorkerHeartbeat` as v0.41.0 declares it: fields 1 to 5.
#[derive(Clone, PartialEq, prost::Message)]
struct ReleasedHeartbeat {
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

/// The v0.41.0 reader up to `bad_mac`: decode, id, version, MAC over the
/// ADR-3130 claim.
fn released_admits(bytes: &[u8], id: Uuid, file_key: &[u8; 32]) -> Option<ReleasedHeartbeat> {
    let record = ReleasedHeartbeat::decode(bytes).ok()?;
    (record.process_id == id.as_bytes()
        && record.format_version == 2
        && record.mac
            == record_mac(
                &record.process_id,
                record.started_unix_ns,
                record.heartbeat_unix_ns,
                file_key,
            ))
    .then_some(record)
}

/// The v0.41.0 staleness rule.
fn released_is_stale(now_ns: i64, heartbeat_unix_ns: i64, window_ns: i64) -> bool {
    now_ns.saturating_sub(heartbeat_unix_ns) > window_ns
        || heartbeat_unix_ns.saturating_sub(now_ns) > window_ns
}

fn record_mac(id: &[u8], started: i64, stamp: i64, file_key: &[u8; 32]) -> Vec<u8> {
    let mut claim = 2u32.to_be_bytes().to_vec();
    claim.extend_from_slice(&(id.len() as u64).to_be_bytes());
    claim.extend_from_slice(id);
    claim.extend_from_slice(&started.to_be_bytes());
    claim.extend_from_slice(&stamp.to_be_bytes());
    let key = blake3::derive_key("ravel maintain worker record v1", file_key);
    blake3::keyed_hash(&key, &claim).as_bytes().to_vec()
}

/// The ADR-5812 block MAC, laid out here independently of the crate.
fn block_mac(record: &WorkerHeartbeat, file_key: &[u8; 32]) -> Vec<u8> {
    let info = record.info.as_ref().expect("a block to sign");
    let mut claim = Vec::new();
    claim.extend_from_slice(&(record.process_id.len() as u64).to_be_bytes());
    claim.extend_from_slice(&record.process_id);
    claim.extend_from_slice(&record.started_unix_ns.to_be_bytes());
    claim.extend_from_slice(&record.heartbeat_unix_ns.to_be_bytes());
    claim.extend_from_slice(&info.info_version.to_be_bytes());
    for value in [&info.build_version, &info.mode, &info.advertised_address] {
        claim.extend_from_slice(&(value.len() as u64).to_be_bytes());
        claim.extend_from_slice(value.as_bytes());
    }
    claim.extend_from_slice(&info.process_started_unix_ns.to_be_bytes());
    let key = blake3::derive_key("ravel maintain worker info v1", file_key);
    blake3::keyed_hash(&key, &claim).as_bytes().to_vec()
}

/// `record` with a record MAC that verifies under `KEY_A`. Leaves the block and
/// its MAC as they are.
fn resigned(mut record: WorkerHeartbeat) -> WorkerHeartbeat {
    record.mac = record_mac(
        &record.process_id,
        record.started_unix_ns,
        record.heartbeat_unix_ns,
        &KEY_A,
    );
    record
}

/// `record` with a block MAC that verifies under `KEY_A`.
fn block_resigned(mut record: WorkerHeartbeat) -> WorkerHeartbeat {
    record.info_mac = block_mac(&record, &KEY_A);
    record
}

fn membership(file_keys: &[[u8; 32]]) -> MaintainMembership {
    MaintainMembership::new(
        MaintainRecordKeys::from_file_keys(file_keys).expect("non-empty key list"),
    )
}

fn worker(id: Uuid) -> WorkerSet {
    WorkerSet::new(STARTED, H, 3, DEFAULT_UNIT_CONCURRENCY).with_process_id(id)
}

fn process() -> ProcessInfo {
    ProcessInfo {
        build_version: "0.42.0".into(),
        mode: "maintain".into(),
        advertised_address: "maintain-0.example:4319".into(),
    }
}

fn reported() -> ReportedInfo {
    ReportedInfo {
        process: process(),
        process_started_unix_ns: STARTED,
    }
}

async fn put(store: &MemoryStore, id: Uuid, bytes: Vec<u8>) {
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
        .expect("put");
}

async fn object(store: &MemoryStore, id: Uuid) -> Vec<u8> {
    store
        .get(&heartbeat_key(&id), GetRange::Full)
        .await
        .expect("get record")
        .data
        .to_vec()
}

/// What a worker with [`process`] writes at `stamp_ns` under `file_keys`.
async fn written(id: Uuid, stamp_ns: i64, file_keys: &[[u8; 32]]) -> WorkerHeartbeat {
    let store = MemoryStore::new();
    worker(id)
        .with_info(process())
        .expect("under the caps")
        .write_heartbeat(&store, &membership(file_keys), stamp_ns)
        .await
        .expect("beat");
    WorkerHeartbeat::decode(object(&store, id).await.as_slice()).expect("decode")
}

/// A member's read, under `KEY_A`, of a registry holding only `bytes` at `id`,
/// with its reject counters in `RecordReject::ALL` order.
async fn member_read(
    id: Uuid,
    bytes: Vec<u8>,
) -> (MaintainRegistryRead, [u64; RecordReject::ALL.len()]) {
    let store = MemoryStore::new();
    put(&store, id, bytes).await;
    let keys = membership(&[KEY_A]);
    let read = worker(READER)
        .registry_read(&store, &keys, NOW)
        .await
        .expect("registry read");
    (read, keys.record_rejects().by_reason().map(|(_, n)| n))
}

async fn keyless_read(id: Uuid, bytes: Vec<u8>) -> MaintainRegistryRead {
    let store = MemoryStore::new();
    put(&store, id, bytes).await;
    read_maintain_registry(&store, None, NOW, WINDOW_NS)
        .await
        .expect("outside read")
}

fn row(read: &MaintainRegistryRead, id: Uuid) -> Option<&MaintainWorkerRecord> {
    read.live.iter().find(|record| record.process_id == id)
}

/// Asserts that a member admits `bytes` at `id`, counts no reject, and finds
/// `block` in it.
async fn assert_live_with(id: Uuid, bytes: Vec<u8>, block: InfoBlock, case: &str) {
    let (read, rejects) = member_read(id, bytes).await;
    let record = row(&read, id).unwrap_or_else(|| panic!("{case}: the record stays live"));
    assert!(record.verified, "{case}");
    assert_eq!(record.info, block, "{case}");
    assert_eq!(read.live.len(), 2, "{case}: the reader and the record");
    assert_eq!(rejects, [0; 5], "{case}: no reject is counted");
    assert_eq!(read.rejects, [], "{case}");
    assert_eq!((read.drained, read.stale), (vec![], vec![]), "{case}");
}

/// A protobuf decoder merges a repeated message field into the first one, so
/// bytes appended to a signed record can change a block value without touching
/// the record's MAC. The block MAC covers the merged values and rejects them.
#[tokio::test]
async fn a_block_field_appended_to_a_signed_record_is_rejected() {
    let mut bytes = written(ID, NOW, &[KEY_A]).await.encode_to_vec();
    assert_live_with(
        ID,
        bytes.clone(),
        InfoBlock::Verified(reported()),
        "nothing appended",
    )
    .await;
    let appended = WorkerHeartbeat {
        info: Some(WorkerInfo {
            advertised_address: "elsewhere.example:1".into(),
            ..WorkerInfo::default()
        }),
        ..WorkerHeartbeat::default()
    };
    bytes.extend_from_slice(&appended.encode_to_vec());
    let merged = WorkerHeartbeat::decode(bytes.as_slice()).expect("decode");
    assert_eq!(
        merged.info.expect("a block").advertised_address,
        "elsewhere.example:1",
        "the appended value replaces the signed one"
    );
    assert_live_with(ID, bytes, InfoBlock::Rejected, "an appended address").await;
}

/// A block MAC with no block beside it is a record without a block.
#[tokio::test]
async fn a_block_mac_without_a_block_is_an_absent_block() {
    let mut record = written(ID, NOW, &[KEY_A]).await;
    record.info = None;
    assert_eq!(record.info_mac.len(), 32);
    assert_live_with(ID, record.encode_to_vec(), InfoBlock::Absent, "MAC alone").await;
}

/// A `WorkerSet` with no information value writes the bytes the build before
/// the information block wrote for the same id, stamps and key. The literal was
/// captured from commit 169d251a3, the last one without the block.
#[tokio::test]
async fn a_heartbeat_without_information_keeps_its_released_bytes() {
    const RELEASED: &str = "080212100123456789abcdef0123456789abcdef19f9bfafd6913600002100c0afd691360000\
         2a2035fe8cc19da70cadcec47c5075478a218307389471cdc5b14432905f273a55db";
    let store = MemoryStore::new();
    worker(ID)
        .write_heartbeat(&store, &membership(&[KEY_A, KEY_B]), NOW)
        .await
        .expect("beat");
    let bytes = object(&store, ID).await;
    assert_eq!(hex::encode(&bytes), RELEASED);
    assert_live_with(ID, bytes, InfoBlock::Absent, "no block").await;
}

/// The written block carries the values, the worker's start time and version 1,
/// and its MAC is the one this file computes from the ADR's claim and context
/// literal under the first key. A reader that lists that key second verifies
/// it. A reader's own row shows what the reader writes.
#[tokio::test]
async fn a_written_block_matches_the_pinned_format() {
    assert_eq!(WORKER_INFO_VERSION, 1);
    let record = written(ID, NOW, &[KEY_B, KEY_A]).await;
    assert_eq!(
        record.info,
        Some(WorkerInfo {
            info_version: 1,
            build_version: "0.42.0".into(),
            mode: "maintain".into(),
            advertised_address: "maintain-0.example:4319".into(),
            process_started_unix_ns: STARTED,
        })
    );
    assert_eq!(record.info_mac, block_mac(&record, &KEY_B), "first key");

    let store = MemoryStore::new();
    put(&store, ID, record.encode_to_vec()).await;
    let read = worker(READER)
        .with_info(process())
        .expect("under the caps")
        .registry_read(&store, &membership(&[KEY_A, KEY_B]), NOW)
        .await
        .expect("registry read");
    for id in [ID, READER] {
        let row = row(&read, id).expect("live");
        assert_eq!(row.info, InfoBlock::Verified(reported()), "{id}");
    }
}

/// A reader built from the v0.41.0 message shape decodes a record with a block,
/// verifies its MAC over the old claim and finds it inside the window.
#[tokio::test]
async fn a_released_reader_admits_a_heartbeat_with_an_information_block() {
    let record = written(ID, NOW, &[KEY_A]).await;
    assert!(record.info.is_some() && record.info_mac.len() == 32);
    let released =
        released_admits(&record.encode_to_vec(), ID, &KEY_A).expect("v0.41.0 admits the record");
    assert_eq!(released.started_unix_ns, STARTED);
    assert!(!released_is_stale(
        NOW,
        released.heartbeat_unix_ns,
        WINDOW_NS
    ));
}

/// A drained worker is in `drained`, not in the live set or `stale`, and no
/// reject counter moves. Its record is a signed version 2 record a v0.41.0
/// reader verifies and then drops by its staleness rule. A reader without keys
/// lists it as drained too.
#[tokio::test]
async fn a_drained_heartbeat_leaves_the_live_set_without_a_reject() {
    assert_eq!(DRAINED_STAMP_NS, i64::MIN);
    assert_eq!(DRAINED_STAMP_NS, query_workers::DRAINED_STAMP_NS);
    for (sibling, block) in [
        (worker(ID), InfoBlock::Absent),
        (
            worker(ID).with_info(process()).expect("under the caps"),
            InfoBlock::Verified(reported()),
        ),
    ] {
        let store = MemoryStore::new();
        let keys = membership(&[KEY_A]);
        let reader = worker(READER);
        sibling
            .write_heartbeat(&store, &keys, NOW)
            .await
            .expect("beat");
        let live = reader.live_set(&store, &keys, NOW).await.expect("live set");
        assert_eq!(live, [READER, ID], "live before the drain");

        sibling.mark_drained(&store, &keys).await.expect("drain");
        let read = reader
            .registry_read(&store, &keys, NOW)
            .await
            .expect("registry read");
        let drained = MaintainWorkerRecord {
            process_id: ID,
            started_unix_ns: STARTED,
            heartbeat_unix_ns: i64::MIN,
            verified: true,
            info: block.clone(),
        };
        assert_eq!(read.drained, [drained]);
        assert_eq!(read.live.len(), 1);
        assert_eq!(read.live[0].process_id, READER);
        assert_eq!((read.stale, read.rejects), (vec![], vec![]));
        let live = reader.live_set(&store, &keys, NOW).await.expect("live set");
        assert_eq!(live, [READER]);
        for (reason, count) in keys.record_rejects().by_reason() {
            assert_eq!(count, 0, "{}", reason.reason());
        }

        let bytes = object(&store, ID).await;
        let released = released_admits(&bytes, ID, &KEY_A).expect("signed, version 2");
        assert!(released_is_stale(
            NOW,
            released.heartbeat_unix_ns,
            WINDOW_NS
        ));

        let keyless = keyless_read(ID, bytes).await;
        assert_eq!(keyless.drained.len(), 1);
        assert!(!keyless.drained[0].verified);
        assert_eq!((keyless.live, keyless.stale), (vec![], vec![]));
    }
}

/// Only the exact stamp under a MAC that verifies is a drain: one nanosecond
/// later is `stale_stamp`, and an unsigned or foreign-signed drained record is
/// the reject it is with any other stamp.
#[tokio::test]
async fn a_near_drained_or_forged_drained_record_is_a_reject() {
    let drained = written(ID, DRAINED_STAMP_NS, &[KEY_A]).await;
    let near = written(ID, DRAINED_STAMP_NS + 1, &[KEY_A]).await;
    let mut unsigned = drained.clone();
    unsigned.mac.clear();
    let foreign = written(ID, DRAINED_STAMP_NS, &[KEY_B]).await;
    for (record, want, stale) in [
        (near, [0, 0, 0, 0, 1], 1),
        (unsigned, [1, 0, 0, 0, 0], 0),
        (foreign, [0, 1, 0, 0, 0], 0),
    ] {
        let (read, rejects) = member_read(ID, record.encode_to_vec()).await;
        assert_eq!(rejects, want);
        assert_eq!(read.drained, []);
        assert_eq!(read.stale.len(), stale);
        assert_eq!(read.live.len(), 1, "the reader alone");
    }
}

/// A block copied into another process's record, and one an earlier write of
/// the same process carried, are rejected as blocks. Both records stay live.
#[tokio::test]
async fn a_moved_or_kept_block_is_rejected_and_the_record_stays_live() {
    let current = written(ID, NOW, &[KEY_A]).await;

    let mut moved = written(OTHER, NOW, &[KEY_A]).await;
    assert_eq!(moved.info, current.info, "only the id differs");
    assert_ne!(moved.info_mac, current.info_mac);
    moved.info_mac = current.info_mac.clone();
    assert_live_with(OTHER, moved.encode_to_vec(), InfoBlock::Rejected, "moved").await;

    let earlier = written(ID, NOW - H_NS, &[KEY_A]).await;
    let mut kept = current;
    kept.info = earlier.info;
    kept.info_mac = earlier.info_mac;
    assert_live_with(ID, kept.encode_to_vec(), InfoBlock::Rejected, "kept").await;
}

/// Changing any one value the block MAC covers rejects the block. The record
/// MAC is made to verify again after a change to a record field, so the record
/// stays live and the block MAC is the check that fails.
///
/// `info_version` is refused by its value before the MAC is checked;
/// `a_written_block_matches_the_pinned_format` is what pins it in the claim.
#[tokio::test]
async fn each_claim_field_changed_on_its_own_rejects_the_block() {
    type Change = fn(&mut WorkerHeartbeat, &mut WorkerInfo);
    let changes: [(&str, Change); 9] = [
        ("process_id", |r, _| {
            r.process_id = OTHER.as_bytes().to_vec()
        }),
        ("started_unix_ns", |r, _| r.started_unix_ns += 1),
        ("heartbeat_unix_ns", |r, _| r.heartbeat_unix_ns -= 1),
        ("info_version", |_, i| i.info_version += 1),
        ("build_version", |_, i| i.build_version = "0.42.1".into()),
        ("mode", |_, i| i.mode = "all".into()),
        ("advertised_address", |_, i| i.advertised_address.clear()),
        ("process_started_unix_ns", |_, i| {
            i.process_started_unix_ns += 1
        }),
        ("a byte moved from build_version to mode", |_, i| {
            let last = i.build_version.pop().expect("not empty");
            i.mode.insert(0, last);
        }),
    ];
    let valid = written(ID, NOW, &[KEY_A]).await;
    assert_live_with(
        ID,
        resigned(valid.clone()).encode_to_vec(),
        InfoBlock::Verified(reported()),
        "unchanged",
    )
    .await;
    for (case, change) in changes {
        let mut record = valid.clone();
        let mut info = record.info.take().expect("a block");
        change(&mut record, &mut info);
        record.info = Some(info);
        let id = Uuid::from_slice(&record.process_id).expect("16 bytes");
        let bytes = resigned(record).encode_to_vec();
        assert_live_with(id, bytes, InfoBlock::Rejected, case).await;
    }
}

/// A block signed by a member is still rejected, and the record still live, for
/// a string over its cap or an unknown version; so is one whose MAC is not 32
/// bytes and one that does not decode. The same strings at their caps verify.
/// A reader without keys rejects the ones that need no key.
#[tokio::test]
async fn an_oversized_unknown_or_undecodable_block_is_rejected() {
    let valid = written(ID, NOW, &[KEY_A]).await;
    let with = |change: &dyn Fn(&mut WorkerInfo)| {
        let mut record = valid.clone();
        change(record.info.as_mut().expect("a block"));
        block_resigned(record).encode_to_vec()
    };

    let caps = ProcessInfo {
        build_version: "v".repeat(64),
        mode: "m".repeat(16),
        advertised_address: "a".repeat(255),
    };
    let at_caps = with(&|i| {
        i.build_version = caps.build_version.clone();
        i.mode = caps.mode.clone();
        i.advertised_address = caps.advertised_address.clone();
    });
    let shown = InfoBlock::Verified(ReportedInfo {
        process: caps,
        process_started_unix_ns: STARTED,
    });
    assert_live_with(ID, at_caps, shown, "at the caps").await;

    let mut no_block = valid.clone();
    (no_block.info, no_block.info_mac) = (None, Vec::new());
    let appended = |tail: &[u8]| [no_block.encode_to_vec().as_slice(), tail].concat();
    for (case, bytes) in [
        ("build_version", with(&|i| i.build_version = "v".repeat(65))),
        ("mode", with(&|i| i.mode = "m".repeat(17))),
        (
            "advertised_address",
            with(&|i| i.advertised_address = "a".repeat(256)),
        ),
        ("info_version 0", with(&|i| i.info_version = 0)),
        ("info_version 2", with(&|i| i.info_version = 2)),
        // Field 6 holding a build_version that is not UTF-8.
        ("not UTF-8", appended(&[0x32, 3, 0x12, 1, 0xFF])),
        // Field 6 holding a build_version that runs past the block.
        ("truncated", appended(&[0x32, 2, 0x12, 9])),
        // Field 6 as a varint.
        ("wrong wire type", appended(&[0x30, 1])),
    ] {
        assert!(
            released_admits(&bytes, ID, &KEY_A).is_some(),
            "{case}: v0.41.0 admits it"
        );
        let keyless = keyless_read(ID, bytes.clone()).await;
        let record = row(&keyless, ID).expect("live without keys");
        assert_eq!(record.info, InfoBlock::Rejected, "{case}, no key");
        assert_live_with(ID, bytes, InfoBlock::Rejected, case).await;
    }

    for len in [0, 31, 33] {
        let mut record = valid.clone();
        record.info_mac.resize(len, 0);
        let case = format!("a {len} byte MAC");
        assert_live_with(ID, record.encode_to_vec(), InfoBlock::Rejected, &case).await;
    }
}

/// A reader without keys shows the values with `verified` false and does not
/// reject the block, whatever its MAC.
#[tokio::test]
async fn a_reader_without_keys_shows_the_block_unverified() {
    let good = written(ID, NOW, &[KEY_A]).await;
    let mut bad = good.clone();
    bad.info_mac[0] ^= 1;
    let mut none = good.clone();
    none.info_mac.clear();
    for record in [good, bad, none] {
        let read = keyless_read(ID, record.encode_to_vec()).await;
        assert_eq!(
            read.live,
            [MaintainWorkerRecord {
                process_id: ID,
                started_unix_ns: STARTED,
                heartbeat_unix_ns: NOW,
                verified: false,
                info: InfoBlock::Unverified(reported()),
            }]
        );
        assert_eq!(read.rejects, []);
    }
}

/// The builder refuses each value one byte over its cap, naming the field, and
/// counts bytes, not characters.
#[test]
fn a_value_over_its_cap_is_refused_by_the_builder() {
    let values = |build: usize, mode: usize, address: usize| ProcessInfo {
        build_version: "v".repeat(build),
        mode: "m".repeat(mode),
        advertised_address: "a".repeat(address),
    };
    assert_eq!(
        (
            MAX_BUILD_VERSION_BYTES,
            MAX_MODE_BYTES,
            MAX_ADVERTISED_ADDRESS_BYTES
        ),
        (64, 16, 255)
    );
    assert!(worker(ID).with_info(values(64, 16, 255)).is_ok());
    for (info, field, bytes, max_bytes) in [
        (values(65, 16, 255), "build_version", 65, 64),
        (values(64, 17, 255), "mode", 17, 16),
        (values(64, 16, 256), "advertised_address", 256, 255),
        (
            ProcessInfo {
                mode: "é".repeat(9),
                ..ProcessInfo::default()
            },
            "mode",
            18,
            16,
        ),
    ] {
        assert_eq!(
            worker(ID).with_info(info).map(|_| ()),
            Err(ProcessInfoTooLong {
                field,
                bytes,
                max_bytes
            })
        );
    }
}

/// The largest record the writer can make: every string at its cap, and a stamp
/// and start time that are not 0. ADR-5812 states under 512 bytes.
#[tokio::test]
async fn the_largest_record_is_under_512_bytes() {
    let store = MemoryStore::new();
    worker(ID)
        .with_info(ProcessInfo {
            build_version: "v".repeat(MAX_BUILD_VERSION_BYTES),
            mode: "m".repeat(MAX_MODE_BYTES),
            advertised_address: "a".repeat(MAX_ADVERTISED_ADDRESS_BYTES),
        })
        .expect("at the caps")
        .write_heartbeat(&store, &membership(&[KEY_A]), NOW)
        .await
        .expect("beat");
    let len = object(&store, ID).await.len();
    assert!(len < 512, "{len} bytes");
    assert_eq!(len, 462);
}

/// One valid record, its encoding split where the block starts.
fn split_record() -> (Vec<u8>, Vec<u8>) {
    let record = futures::executor::block_on(written(ID, NOW, &[KEY_A]));
    let bytes = record.encode_to_vec();
    let mut fields = record;
    (fields.info, fields.info_mac) = (None, Vec::new());
    let head = fields.encode_to_vec();
    assert!(bytes.starts_with(&head));
    let block = bytes[head.len()..].to_vec();
    (head, block)
}

/// Reads `bytes` as a member and without keys, and checks both against the
/// v0.41.0 reader: the record is live exactly when that one admits it with a
/// fresh stamp. Returns the block the member found in a live record.
fn block_of_live(bytes: &[u8]) -> Result<Option<InfoBlock>, proptest::test_runner::TestCaseError> {
    let released = released_admits(bytes, ID, &KEY_A)
        .is_some_and(|r| !released_is_stale(NOW, r.heartbeat_unix_ns, WINDOW_NS));
    let (read, rejects) = futures::executor::block_on(member_read(ID, bytes.to_vec()));
    let live = row(&read, ID).map(|record| record.info.clone());
    proptest::prop_assert_eq!(live.is_some(), released);
    proptest::prop_assert_eq!(
        read.live.len() + read.drained.len() + read.stale.len() + read.rejects.len(),
        2,
        "the reader, and one outcome for the record"
    );
    if released {
        proptest::prop_assert_eq!(rejects, [0; 5]);
    }

    let keyless = futures::executor::block_on(keyless_read(ID, bytes.to_vec()));
    proptest::prop_assert_eq!(
        keyless.live.len() + keyless.drained.len() + keyless.stale.len() + keyless.rejects.len(),
        1
    );
    for record in &keyless.live {
        proptest::prop_assert!(!record.verified);
        proptest::prop_assert!(!matches!(record.info, InfoBlock::Verified(_)));
    }
    Ok(live)
}

/// `bytes` as a length-delimited field with a one-byte tag.
fn field(tag: u8, bytes: &[u8]) -> Vec<u8> {
    let mut out = vec![(tag << 3) | 2];
    prost::encoding::encode_varint(bytes.len() as u64, &mut out);
    out.extend_from_slice(bytes);
    out
}

proptest::proptest! {
    /// Arbitrary objects, and arbitrary bytes after a valid record's fields,
    /// give one typed outcome and the v0.41.0 reader's live set.
    #[test]
    fn arbitrary_bytes_give_a_typed_result(
        arbitrary in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..200),
    ) {
        block_of_live(&arbitrary)?;
        let (head, _) = split_record();
        block_of_live(&[head, arbitrary].concat())?;
    }

    /// A valid record whose block has one byte changed, or is cut short, never
    /// shows a verified block, and its live state is the v0.41.0 reader's.
    #[test]
    fn a_corrupted_block_is_never_verified(
        at in proptest::prelude::any::<proptest::sample::Index>(),
        mask in 1u8..,
    ) {
        let (head, block) = split_record();
        let at = at.index(block.len());
        let mut flipped = block.clone();
        flipped[at] ^= mask;
        for block in [&flipped[..], &block[..at]] {
            let found = block_of_live(&[&head[..], block].concat())?;
            proptest::prop_assert!(!matches!(found, Some(InfoBlock::Verified(_))));
        }
    }

    /// Whatever fields 6 and 7 hold, the live set is the one the same record
    /// gives without them, and the block is rejected.
    #[test]
    fn the_live_set_does_not_depend_on_the_block(
        info in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..400),
        info_mac in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..64),
    ) {
        let (head, block) = split_record();
        proptest::prop_assert_eq!(block_of_live(&head)?, Some(InfoBlock::Absent));
        proptest::prop_assert_eq!(
            block_of_live(&[&head[..], &block].concat())?,
            Some(InfoBlock::Verified(reported()))
        );
        let garbage = [head, field(6, &info), field(7, &info_mac)].concat();
        proptest::prop_assert_eq!(block_of_live(&garbage)?, Some(InfoBlock::Rejected));
    }
}
