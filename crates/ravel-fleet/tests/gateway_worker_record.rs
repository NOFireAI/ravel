//! The gateway process record (ADR-5812 decision 4), through the public API over
//! `MemoryStore`.

#![allow(clippy::expect_used)]

use std::time::Duration;

use prost::Message;
use ravel_fleet::gateway_workers::{
    DRAINED_STAMP_NS, GATEWAY_RECORD_FORMAT_VERSION, GATEWAY_RECORD_KEY_CONTEXT,
    GATEWAY_WORKERS_PREFIX, GatewayRecordKey, GatewayRegistryRead, GatewayWorker,
    GatewayWorkerRecord, MAX_RECORD_BYTES, ReapPass, RecordReject, RejectedRecord, UnfetchedRecord,
    gateway_worker_key, read_gateway_registry, reap_dead_gateway_workers,
};
use ravel_fleet::query_workers::{
    QueryWorkers, RecordKeys, default_liveness_window_ns, query_worker_key, read_query_registry,
};
use ravel_fleet::worker_info::{InfoBlock, ProcessInfo, ProcessInfoTooLong, ReportedInfo};
use ravel_fleet::worker_set::{
    DEFAULT_UNIT_CONCURRENCY, MaintainMembership, MaintainRecordKeys, WorkerSet, heartbeat_key,
    read_maintain_registry,
};
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    GetRange, InstrumentedStore, ObjectStoreBackend, PutMode, PutOptions, StoreOp, list_all,
};
use ravel_proto::sys::v1::{GatewayHeartbeat, WorkerHeartbeat, WorkerInfo};
use uuid::Uuid;

const H: Duration = Duration::from_secs(60);
const H_NS: i64 = 60 * 1_000_000_000;
const H_MS: u64 = 60 * 1_000;
const WINDOW_NS: i64 = 3 * H_NS;
const NOW: i64 = 1_000 * H_NS;
const NOW_MS: u64 = 1_000 * H_MS;
const STARTED: i64 = NOW - 7 * H_NS;
const KEY_A: [u8; 32] = [0xA1; 32];
const KEY_B: [u8; 32] = [0xB2; 32];
const ID: Uuid = Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef);
const OTHER: Uuid = Uuid::from_u128(0xfedc_ba98_7654_3210_fedc_ba98_7654_3210);

/// The record MAC of ADR-5812 decision 4, laid out here independently of the
/// crate: every field above `mac`, then the block's five.
fn reference_mac(record: &GatewayHeartbeat, deployment_key: &[u8; 32]) -> Vec<u8> {
    let mut claim = Vec::new();
    claim.extend_from_slice(&record.format_version.to_be_bytes());
    claim.extend_from_slice(&(record.process_id.len() as u64).to_be_bytes());
    claim.extend_from_slice(&record.process_id);
    claim.extend_from_slice(&record.heartbeat_unix_ns.to_be_bytes());
    if let Some(info) = &record.info {
        claim.extend_from_slice(&info.info_version.to_be_bytes());
        for value in [&info.build_version, &info.mode, &info.advertised_address] {
            claim.extend_from_slice(&(value.len() as u64).to_be_bytes());
            claim.extend_from_slice(value.as_bytes());
        }
        claim.extend_from_slice(&info.process_started_unix_ns.to_be_bytes());
    }
    let key = blake3::derive_key("ravel gateway worker record v1", deployment_key);
    blake3::keyed_hash(&key, &claim).as_bytes().to_vec()
}

fn signed(mut record: GatewayHeartbeat) -> GatewayHeartbeat {
    record.mac = reference_mac(&record, &KEY_A);
    record
}

fn key(deployment_key: [u8; 32]) -> GatewayRecordKey {
    GatewayRecordKey::from_deployment_key(&deployment_key)
}

fn process() -> ProcessInfo {
    ProcessInfo {
        build_version: "0.42.0".into(),
        mode: "gateway".into(),
        advertised_address: "gateway-0.example:4319".into(),
    }
}

fn reported() -> ReportedInfo {
    ReportedInfo {
        process: process(),
        process_started_unix_ns: STARTED,
    }
}

fn worker(id: Uuid, deployment_key: Option<[u8; 32]>) -> GatewayWorker {
    GatewayWorker::new(id, process(), STARTED, deployment_key.map(key)).expect("under the caps")
}

async fn put_at(store: &dyn ObjectStoreBackend, key: &str, bytes: Vec<u8>) {
    let options = PutOptions {
        mode: PutMode::Overwrite,
        checksum: None,
    };
    store.put(key, bytes.into(), options).await.expect("put");
}

async fn object(store: &dyn ObjectStoreBackend, key: &str) -> Vec<u8> {
    let got = store.get(key, GetRange::Full).await.expect("get");
    got.data.to_vec()
}

/// What `worker(id, deployment_key)` writes at `stamp_ns`.
async fn written(id: Uuid, stamp_ns: i64, deployment_key: Option<[u8; 32]>) -> GatewayHeartbeat {
    let store = MemoryStore::new();
    worker(id, deployment_key)
        .write_heartbeat(&store, stamp_ns)
        .await
        .expect("beat");
    let bytes = object(&store, &gateway_worker_key(&id)).await;
    GatewayHeartbeat::decode(bytes.as_slice()).expect("decode")
}

/// A read of a registry holding only `bytes` at `id`.
async fn read_one(id: Uuid, bytes: &[u8], deployment_key: Option<[u8; 32]>) -> GatewayRegistryRead {
    let store = MemoryStore::new();
    put_at(&store, &gateway_worker_key(&id), bytes.to_vec()).await;
    let key = deployment_key.map(key);
    read_gateway_registry(&store, key.as_ref(), NOW, WINDOW_NS)
        .await
        .expect("registry read")
}

fn row(id: Uuid, stamp_ns: i64, verified: bool) -> GatewayWorkerRecord {
    GatewayWorkerRecord {
        process_id: id,
        heartbeat_unix_ns: stamp_ns,
        verified,
        info: if verified {
            InfoBlock::Verified(reported())
        } else {
            InfoBlock::Unverified(reported())
        },
    }
}

fn reject(id: Uuid, reason: RecordReject) -> RejectedRecord {
    RejectedRecord {
        key: gateway_worker_key(&id),
        reason,
    }
}

fn only_live(record: GatewayWorkerRecord) -> GatewayRegistryRead {
    GatewayRegistryRead {
        live: vec![record],
        ..GatewayRegistryRead::default()
    }
}

fn only_reject(id: Uuid, reason: RecordReject) -> GatewayRegistryRead {
    GatewayRegistryRead {
        rejects: vec![reject(id, reason)],
        ..GatewayRegistryRead::default()
    }
}

/// The stored bytes, keyed and unkeyed, are these literals: fields 1 to 5, the
/// last one 32 bytes or left out. The keyed MAC is the one this file computes.
/// Each reads back live, verified under the key that signed it.
#[tokio::test]
async fn keyed_and_unkeyed_records_have_the_pinned_bytes_and_round_trip() {
    const FIELDS: &str = "080112100123456789abcdef0123456789abcdef1900c0afd69136000022\
         3408011206302e34322e301a07676174657761792216676174657761792d302e657861\
         6d706c653a34333139290058bc0c30360000";
    const MAC: &str = "845a9d251cf7594e8b3d166f0c4d2ad625fcdec802201739464419fadbff1446";
    assert_eq!(GATEWAY_WORKERS_PREFIX, "sys/gateway/workers/");
    assert_eq!(GATEWAY_RECORD_FORMAT_VERSION, 1);
    assert_eq!(GATEWAY_RECORD_KEY_CONTEXT, "ravel gateway worker record v1");
    let path = "sys/gateway/workers/01234567-89ab-cdef-0123-456789abcdef";
    assert_eq!(gateway_worker_key(&ID), path);

    let store = MemoryStore::new();
    let keyed = worker(ID, Some(KEY_A));
    assert_eq!(keyed.process_id(), ID);
    keyed.write_heartbeat(&store, NOW).await.expect("beat");
    let bytes = object(&store, path).await;
    assert_eq!(hex::encode(&bytes), format!("{FIELDS}2a20{MAC}"));
    let record = GatewayHeartbeat::decode(bytes.as_slice()).expect("decode");
    assert_eq!(hex::encode(reference_mac(&record, &KEY_A)), MAC);
    let read = read_one(ID, &bytes, Some(KEY_A)).await;
    assert_eq!(read, only_live(row(ID, NOW, true)));

    // Over the keyed record: each write replaces the object whole.
    worker(ID, None)
        .write_heartbeat(&store, NOW)
        .await
        .expect("beat");
    let bytes = object(&store, path).await;
    assert_eq!(hex::encode(&bytes), FIELDS);
    let read = read_one(ID, &bytes, None).await;
    assert_eq!(read, only_live(row(ID, NOW, false)));
}

/// A reader with the key rejects an unsigned record as `missing_mac` and one
/// signed under another key, or with a MAC of another length, as `bad_mac`,
/// whatever its stamp. A reader without the key shows each of them unverified.
#[tokio::test]
async fn a_keyed_reader_rejects_a_missing_or_wrong_mac_and_a_keyless_one_shows_the_row() {
    for stamp in [NOW, DRAINED_STAMP_NS, NOW - 5 * H_NS] {
        let good = written(ID, stamp, Some(KEY_A)).await;
        let with_mac = |mac: &[u8]| GatewayHeartbeat {
            mac: mac.to_vec(),
            ..good.clone()
        };
        for (record, reason) in [
            (written(ID, stamp, None).await, RecordReject::MissingMac),
            (written(ID, stamp, Some(KEY_B)).await, RecordReject::BadMac),
            (with_mac(&good.mac[..31]), RecordReject::BadMac),
            (
                with_mac(&[&good.mac[..], &[0]].concat()),
                RecordReject::BadMac,
            ),
        ] {
            let bytes = record.encode_to_vec();
            let read = read_one(ID, &bytes, Some(KEY_A)).await;
            assert_eq!(read, only_reject(ID, reason), "{stamp}");

            let read = read_one(ID, &bytes, None).await;
            assert_eq!(read.rejects, [], "{stamp}");
            let rows = [read.live, read.drained, read.stale].concat();
            assert_eq!(rows, [row(ID, stamp, false)]);
        }
    }
}

/// Every value the MAC covers, changed on its own under the old MAC, is
/// `bad_mac` to a reader with the key. `format_version` is refused by its value
/// before the MAC is checked; the pinned MAC literal is what holds it in the
/// claim. `info_version` has a test of its own below.
#[tokio::test]
async fn each_claim_field_changed_on_its_own_is_a_bad_mac() {
    type Change = fn(&mut GatewayHeartbeat, &mut WorkerInfo);
    let changes: [(&str, Change); 8] = [
        ("process_id", |r, _| {
            r.process_id = OTHER.as_bytes().to_vec()
        }),
        ("heartbeat_unix_ns", |r, _| r.heartbeat_unix_ns -= 1),
        ("a drained stamp", |r, _| {
            r.heartbeat_unix_ns = DRAINED_STAMP_NS
        }),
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
    let good = written(ID, NOW, Some(KEY_A)).await;
    for (case, change) in changes {
        let mut record = good.clone();
        let mut info = record.info.take().expect("a block");
        change(&mut record, &mut info);
        record.info = Some(info);
        let id = Uuid::from_slice(&record.process_id).expect("16 bytes");
        let read = read_one(id, &record.encode_to_vec(), Some(KEY_A)).await;
        assert_eq!(read, only_reject(id, RecordReject::BadMac), "{case}");
        // Signed again, the same record is accepted, so the MAC alone failed it.
        let read = read_one(id, &signed(record).encode_to_vec(), Some(KEY_A)).await;
        assert_eq!(read.rejects, [], "{case}, signed");
    }

    let mut stripped = good;
    stripped.info = None;
    let read = read_one(ID, &stripped.encode_to_vec(), Some(KEY_A)).await;
    assert_eq!(read, only_reject(ID, RecordReject::BadMac), "no block");
    let read = read_one(ID, &signed(stripped).encode_to_vec(), Some(KEY_A)).await;
    let without = GatewayWorkerRecord {
        info: InfoBlock::Absent,
        ..row(ID, NOW, true)
    };
    assert_eq!(read, only_live(without), "no block, signed");
}

/// A block taken from a maintain heartbeat or a query worker record of the same
/// process, stamp and key bytes is `bad_mac` in a gateway record, under the
/// gateway record's own MAC and under the MAC the block came with.
#[tokio::test]
async fn a_block_moved_from_a_maintain_or_query_record_is_a_bad_mac() {
    let store = MemoryStore::new();
    let info = |mode: &str| ProcessInfo {
        mode: mode.into(),
        ..process()
    };
    WorkerSet::new(STARTED, H, 3, DEFAULT_UNIT_CONCURRENCY)
        .with_process_id(ID)
        .with_info(info("maintain"))
        .expect("under the caps")
        .write_heartbeat(&store, &maintain_membership(), NOW)
        .await
        .expect("maintain beat");
    let maintain = object(&store, &heartbeat_key(&ID)).await;
    let maintain = WorkerHeartbeat::decode(maintain.as_slice()).expect("decode");

    let query = QueryWorkers::new("10.0.0.1:9443", 1, query_keys(), H, 3)
        .with_info(info("query"), STARTED)
        .expect("under the caps");
    query.write_heartbeat(&store, NOW).await.expect("beat");
    let query_id = query.process_id();
    let json = object(&store, &query_worker_key(&query_id.to_string())).await;
    let json: serde_json::Value = serde_json::from_slice(&json).expect("JSON");
    let text = |value: &serde_json::Value| value.as_str().expect("a string").to_string();
    let query_info = WorkerInfo {
        info_version: 1,
        build_version: text(&json["info"]["build_version"]),
        mode: text(&json["info"]["mode"]),
        advertised_address: String::new(),
        process_started_unix_ns: STARTED,
    };
    let query_mac = hex::decode(text(&json["info_mac"])).expect("hex");

    for (id, info, info_mac) in [
        (ID, maintain.info.expect("a block"), maintain.info_mac),
        (query_id, query_info, query_mac),
    ] {
        let own = written(id, NOW, Some(KEY_A)).await;
        assert_ne!(own.info, Some(info.clone()));
        for mac in [own.mac.clone(), info_mac] {
            assert_eq!(mac.len(), 32);
            let moved = GatewayHeartbeat {
                info: Some(info.clone()),
                mac,
                ..own.clone()
            };
            let read = read_one(id, &moved.encode_to_vec(), Some(KEY_A)).await;
            assert_eq!(read, only_reject(id, RecordReject::BadMac));
        }
    }
}

/// A block that does not decode leaves the record in the list its stamp puts it
/// in, unverified, with and without the key. It excuses neither an empty MAC nor
/// one of the wrong length.
#[tokio::test]
async fn a_block_that_does_not_decode_keeps_the_membership_state_and_is_unverified() {
    // Field 4 holding a build_version that is not UTF-8, a build_version that
    // runs past the block, and field 4 as a varint.
    let blocks: [&[u8]; 3] = [&[0x22, 3, 0x12, 1, 0xFF], &[0x22, 2, 0x12, 9], &[0x20, 1]];
    for (stamp, list) in [
        (NOW, "live"),
        (DRAINED_STAMP_NS, "drained"),
        (NOW - 5 * H_NS, "stale"),
    ] {
        for block in blocks {
            let bytes_with = |mac: &[u8]| {
                let head = GatewayHeartbeat {
                    format_version: 1,
                    process_id: ID.as_bytes().to_vec(),
                    heartbeat_unix_ns: stamp,
                    info: None,
                    mac: mac.to_vec(),
                };
                [head.encode_to_vec().as_slice(), block].concat()
            };
            let bytes = bytes_with(&[7; 32]);
            assert!(GatewayHeartbeat::decode(bytes.as_slice()).is_err());
            for reader in [Some(KEY_A), None] {
                let read = read_one(ID, &bytes, reader).await;
                let rows = vec![GatewayWorkerRecord {
                    info: InfoBlock::Rejected,
                    ..row(ID, stamp, false)
                }];
                let mut want = GatewayRegistryRead::default();
                match list {
                    "live" => want.live = rows,
                    "drained" => want.drained = rows,
                    _ => want.stale = rows,
                }
                assert_eq!(read, want, "{list}, {block:?}");
            }
            let read = read_one(ID, &bytes_with(&[]), Some(KEY_A)).await;
            assert_eq!(read, only_reject(ID, RecordReject::MissingMac));
            let read = read_one(ID, &bytes_with(&[7; 31]), Some(KEY_A)).await;
            assert_eq!(read, only_reject(ID, RecordReject::BadMac));
        }
    }
}

/// A block of another version, or with a string over its cap, is rejected in a
/// record whose MAC still verifies. The strings at their caps are shown.
#[tokio::test]
async fn a_signed_block_of_another_version_or_over_a_cap_is_rejected_and_the_record_is_not() {
    let good = written(ID, NOW, Some(KEY_A)).await;
    let changes: [fn(&mut WorkerInfo); 5] = [
        |i| i.info_version = 0,
        |i| i.info_version = 2,
        |i| i.build_version = "v".repeat(65),
        |i| i.mode = "m".repeat(17),
        |i| i.advertised_address = "a".repeat(256),
    ];
    for change in changes {
        let mut record = good.clone();
        change(record.info.as_mut().expect("a block"));
        let bytes = signed(record).encode_to_vec();
        for reader in [Some(KEY_A), None] {
            let want = GatewayWorkerRecord {
                info: InfoBlock::Rejected,
                ..row(ID, NOW, reader.is_some())
            };
            assert_eq!(read_one(ID, &bytes, reader).await, only_live(want));
        }
    }
}

/// A later release can add values to the block and to what the MAC covers. This
/// build cannot check such a MAC, so the row stays, unverified and without the
/// block's values, with a key and without one. A MAC that does not verify over a
/// block of this version is still `bad_mac`.
#[tokio::test]
async fn a_block_of_another_version_under_an_unknown_claim_leaves_the_row_unverified() {
    for info_version in [0, 2, u32::MAX] {
        let mut record = written(ID, NOW, Some(KEY_A)).await;
        record.info.as_mut().expect("a block").info_version = info_version;
        record.mac = vec![0x5a; 32];
        for reader in [Some(KEY_A), None] {
            let want = GatewayWorkerRecord {
                info: InfoBlock::Rejected,
                ..row(ID, NOW, false)
            };
            assert_eq!(
                read_one(ID, &record.encode_to_vec(), reader).await,
                only_live(want),
                "info_version {info_version}"
            );
        }
    }
    let mut record = written(ID, NOW, Some(KEY_A)).await;
    record.mac = vec![0x5a; 32];
    let read = read_one(ID, &record.encode_to_vec(), Some(KEY_A)).await;
    assert_eq!(read, only_reject(ID, RecordReject::BadMac));
}

/// The writer refuses each value one byte over its cap. With every value at its
/// cap the record is read back whole.
#[tokio::test]
async fn the_writer_refuses_a_value_over_its_cap() {
    let values = |build: usize, mode: usize, address: usize| ProcessInfo {
        build_version: "v".repeat(build),
        mode: "m".repeat(mode),
        advertised_address: "a".repeat(address),
    };
    let new = |info| GatewayWorker::new(ID, info, STARTED, Some(key(KEY_A)));
    for (info, field, max_bytes) in [
        (values(65, 16, 255), "build_version", 64),
        (values(64, 17, 255), "mode", 16),
        (values(64, 16, 256), "advertised_address", 255),
    ] {
        let refused = ProcessInfoTooLong {
            field,
            bytes: max_bytes + 1,
            max_bytes,
        };
        assert_eq!(new(info).expect_err("over a cap"), refused);
    }

    let store = MemoryStore::new();
    let at_caps = values(64, 16, 255);
    let writer = new(at_caps.clone()).expect("at the caps");
    writer.write_heartbeat(&store, NOW).await.expect("beat");
    let read = read_gateway_registry(&store, Some(&key(KEY_A)), NOW, WINDOW_NS)
        .await
        .expect("registry read");
    let info = InfoBlock::Verified(ReportedInfo {
        process: at_caps,
        process_started_unix_ns: STARTED,
    });
    let want = GatewayWorkerRecord {
        info,
        ..row(ID, NOW, true)
    };
    assert_eq!(read, only_live(want));
}

/// A record of another `format_version`, or one whose body names another id, is
/// `malformed` with and without the key, even when it is signed.
#[tokio::test]
async fn another_format_version_or_process_id_is_malformed() {
    let good = written(ID, NOW, Some(KEY_A)).await;
    for format_version in [0, 2] {
        let record = signed(GatewayHeartbeat {
            format_version,
            ..good.clone()
        });
        for reader in [Some(KEY_A), None] {
            let read = read_one(ID, &record.encode_to_vec(), reader).await;
            assert_eq!(read, only_reject(ID, RecordReject::Malformed));
        }
    }
    for reader in [Some(KEY_A), None] {
        let read = read_one(OTHER, &good.encode_to_vec(), reader).await;
        assert_eq!(read, only_reject(OTHER, RecordReject::Malformed));
    }
}

// The ids of the registry fixture, in LIST order.
const LIVE: Uuid = Uuid::from_u128(1);
const LIVE_EDGE: Uuid = Uuid::from_u128(2);
const DRAINED: Uuid = Uuid::from_u128(3);
const STALE_PAST: Uuid = Uuid::from_u128(4);
const STALE_FUTURE: Uuid = Uuid::from_u128(5);
const UNFETCHED: Uuid = Uuid::from_u128(6);
const OVERSIZE: Uuid = Uuid::from_u128(7);
const GARBAGE: Uuid = Uuid::from_u128(8);
const EMPTY: Uuid = Uuid::from_u128(9);
const UNSIGNED: Uuid = Uuid::from_u128(10);
const FOREIGN_KEY: Uuid = Uuid::from_u128(11);

/// Eleven records and one key that is not a record's.
async fn seed_registry(memory: &MemoryStore) {
    memory.set_clock_ms(NOW_MS);
    for (id, stamp) in [
        (LIVE, NOW - 1),
        (LIVE_EDGE, NOW - WINDOW_NS),
        (STALE_PAST, NOW - WINDOW_NS - 1),
        (STALE_FUTURE, NOW + WINDOW_NS + 1),
    ] {
        let worker = worker(id, Some(KEY_A));
        worker.write_heartbeat(memory, stamp).await.expect("beat");
    }
    let drained = worker(DRAINED, Some(KEY_A));
    drained.write_heartbeat(memory, NOW).await.expect("beat");
    drained.mark_drained(memory).await.expect("drain");
    for (id, bytes) in [
        (OVERSIZE, vec![0; MAX_RECORD_BYTES as usize + 1]),
        (GARBAGE, vec![0xFF]),
        (EMPTY, Vec::new()),
    ] {
        put_at(memory, &gateway_worker_key(&id), bytes).await;
    }
    for (id, deployment_key) in [(UNSIGNED, None), (FOREIGN_KEY, Some(KEY_B))] {
        let worker = worker(id, deployment_key);
        worker.write_heartbeat(memory, NOW).await.expect("beat");
    }
    put_at(memory, "sys/gateway/workers/not-a-uuid", vec![1]).await;
    // Fresh by its stamp, so only the modification time can make it stale.
    memory.set_clock_ms(NOW_MS - 4 * H_MS);
    worker(UNFETCHED, Some(KEY_A))
        .write_heartbeat(memory, NOW)
        .await
        .expect("beat");
    memory.set_clock_ms(NOW_MS);
}

type CountedStore = InstrumentedStore<FaultStore<MemoryStore>>;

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

/// Every record of the fixture is in its list, with and without the key. The
/// read costs the LIST pages (12 keys: 1 page, or 6 of 2 and the empty one after
/// them) and 9 GETs: 11 records less the one stale by modification time and the
/// empty one.
#[tokio::test]
async fn the_reader_reports_every_state_for_one_list_and_nine_gets() {
    for (memory, pages) in [(MemoryStore::new(), 1), (MemoryStore::with_page_size(2), 7)] {
        seed_registry(&memory).await;
        let store = counted(memory, FaultPlan::empty());
        let read = read_gateway_registry(&store, Some(&key(KEY_A)), NOW, WINDOW_NS)
            .await
            .expect("registry read");
        assert_eq!(requests(&store), [pages, 9, 0, 0, 0]);
        let unfetched = vec![UnfetchedRecord {
            key: gateway_worker_key(&UNFETCHED),
            process_id: UNFETCHED,
            last_modified_unix_ms: (NOW_MS - 4 * H_MS) as i64,
        }];
        let keyless_rejects = vec![
            reject(OVERSIZE, RecordReject::Oversize),
            reject(GARBAGE, RecordReject::Malformed),
            reject(EMPTY, RecordReject::Malformed),
        ];
        let want = GatewayRegistryRead {
            live: vec![
                row(LIVE, NOW - 1, true),
                row(LIVE_EDGE, NOW - WINDOW_NS, true),
            ],
            drained: vec![row(DRAINED, i64::MIN, true)],
            stale: vec![
                row(STALE_PAST, NOW - WINDOW_NS - 1, true),
                row(STALE_FUTURE, NOW + WINDOW_NS + 1, true),
            ],
            unfetched: unfetched.clone(),
            rejects: [
                keyless_rejects.as_slice(),
                &[
                    reject(UNSIGNED, RecordReject::MissingMac),
                    reject(FOREIGN_KEY, RecordReject::BadMac),
                ],
            ]
            .concat(),
        };
        assert_eq!(read, want);

        let read = read_gateway_registry(&store, None, NOW, WINDOW_NS)
            .await
            .expect("registry read");
        assert_eq!(requests(&store), [2 * pages, 18, 0, 0, 0]);
        let want = GatewayRegistryRead {
            live: vec![
                row(LIVE, NOW - 1, false),
                row(LIVE_EDGE, NOW - WINDOW_NS, false),
                row(UNSIGNED, NOW, false),
                row(FOREIGN_KEY, NOW, false),
            ],
            drained: vec![row(DRAINED, i64::MIN, false)],
            stale: vec![
                row(STALE_PAST, NOW - WINDOW_NS - 1, false),
                row(STALE_FUTURE, NOW + WINDOW_NS + 1, false),
            ],
            unfetched,
            rejects: keyless_rejects,
        };
        assert_eq!(read, want);
    }
}

/// A failed LIST or GET is an error, not a shorter answer.
#[tokio::test]
async fn a_failed_list_or_get_fails_the_read() {
    for op in [Op::List, Op::Get] {
        let memory = MemoryStore::new();
        seed_registry(&memory).await;
        let plan = FaultPlan::empty().with_rule(
            Rule::new(op, ScriptedFault::Transient("a blip".into()))
                .with_occurrence(Occurrence::Nth(1)),
        );
        let store = counted(memory, plan);
        read_gateway_registry(&store, None, NOW, WINDOW_NS)
            .await
            .expect_err("the fault surfaces");
        assert_eq!(store.inner().fault_count(op, FaultKind::Transient), 1);
    }
}

async fn keys_under(store: &dyn ObjectStoreBackend, prefix: &str) -> Vec<String> {
    let listed = list_all(store, prefix).await.expect("list");
    listed.into_iter().map(|meta| meta.key).collect()
}

/// The reaper judges by modification time alone. Every record here has the stamp
/// that would give the opposite answer: the old keys are stamped now, the kept
/// ones long ago. It keeps a fresh key, one exactly at twice the window, one from
/// the future, one with no modification time and one that is not a record's, and
/// reads nothing.
#[tokio::test]
async fn the_reaper_deletes_by_modification_time_and_reads_no_record() {
    assert_eq!(default_liveness_window_ns(), WINDOW_NS);
    let [old, just_old, fresh, edge, future, unknown] = [1, 2, 3, 4, 5, 6].map(Uuid::from_u128);
    for (memory, pages) in [(MemoryStore::new(), 1), (MemoryStore::with_page_size(2), 4)] {
        for (id, mtime_ms, stamp) in [
            (old, NOW_MS - 100 * H_MS, NOW),
            (just_old, NOW_MS - 6 * H_MS - 1, NOW),
            (fresh, NOW_MS, NOW - 100 * H_NS),
            (edge, NOW_MS - 6 * H_MS, NOW - 100 * H_NS),
            (future, NOW_MS + 100 * H_MS, NOW - 100 * H_NS),
            (unknown, 0, NOW - 100 * H_NS),
        ] {
            memory.set_clock_ms(mtime_ms);
            let worker = worker(id, Some(KEY_A));
            worker.write_heartbeat(&memory, stamp).await.expect("beat");
        }
        memory.set_clock_ms(NOW_MS - 100 * H_MS);
        put_at(&memory, "sys/gateway/workers/not-a-uuid", vec![1]).await;
        // Old keys of the other registries are not under this prefix.
        put_at(&memory, &heartbeat_key(&old), vec![1]).await;
        put_at(&memory, &query_worker_key(&old.to_string()), vec![1]).await;

        let store = counted(memory, FaultPlan::empty());
        let pass = reap_dead_gateway_workers(&store, NOW, WINDOW_NS)
            .await
            .expect("reap");
        assert_eq!(requests(&store), [pages, 0, 0, 2, 0]);
        let want = ReapPass {
            reaped: 2,
            access_denied: false,
        };
        assert_eq!(pass, want);
        let mut kept: Vec<String> = [fresh, edge, future, unknown]
            .iter()
            .map(gateway_worker_key)
            .collect();
        kept.push("sys/gateway/workers/not-a-uuid".into());
        assert_eq!(keys_under(&store, "sys/gateway/").await, kept);
        assert_eq!(keys_under(&store, "sys/").await.len(), kept.len() + 2);
    }
}

/// A transient DELETE failure skips its key and the pass goes on. A failed LIST
/// is an error.
#[tokio::test]
async fn a_failed_reap_is_reported() {
    for (op, requested) in [(Op::Delete, [1, 0, 0, 3, 0]), (Op::List, [1, 0, 0, 0, 0])] {
        let memory = MemoryStore::new();
        memory.set_clock_ms(NOW_MS - 100 * H_MS);
        for id in [1, 2, 3].map(Uuid::from_u128) {
            let worker = worker(id, None);
            worker.write_heartbeat(&memory, NOW).await.expect("beat");
        }
        let plan = FaultPlan::empty().with_rule(
            Rule::new(op, ScriptedFault::Transient("a blip".into()))
                .with_occurrence(Occurrence::Nth(1)),
        );
        let store = counted(memory, plan);
        let pass = reap_dead_gateway_workers(&store, NOW, WINDOW_NS).await;
        assert_eq!(store.inner().fault_count(op, FaultKind::Transient), 1);
        assert_eq!(requests(&store), requested);
        if op == Op::List {
            pass.expect_err("a failed LIST");
        } else {
            let want = ReapPass {
                reaped: 2,
                access_denied: false,
            };
            assert_eq!(pass.expect("reap"), want);
        }
    }
}

fn maintain_membership() -> MaintainMembership {
    MaintainMembership::new(MaintainRecordKeys::from_file_keys(&[KEY_A]).expect("one key"))
}

fn query_keys() -> RecordKeys {
    RecordKeys::from_file_keys(&[KEY_A]).expect("one key")
}

/// Gateway records under their own prefix change no read of the maintain or the
/// query registry, and one copied under either of the other prefixes is
/// `malformed` there, with and without keys. All three registries are keyed from
/// the same bytes, so no difference in keys does the work.
#[tokio::test]
async fn a_gateway_record_never_enters_a_maintain_or_query_live_set() {
    let maintain_sibling = Uuid::from_u128(20);
    let maintain = |id| WorkerSet::new(STARTED, H, 3, DEFAULT_UNIT_CONCURRENCY).with_process_id(id);
    let reader = maintain(Uuid::from_u128(21));
    let query_reader = QueryWorkers::new("10.0.0.1:9443", 1, query_keys(), H, 3);
    let query_sibling = QueryWorkers::new("10.0.0.2:9443", 1, query_keys(), H, 3);

    let without = MemoryStore::new();
    let with = MemoryStore::new();
    for store in [&without, &with] {
        store.set_clock_ms(NOW_MS);
        maintain(maintain_sibling)
            .write_heartbeat(store, &maintain_membership(), NOW)
            .await
            .expect("maintain beat");
        query_sibling
            .write_heartbeat(store, NOW)
            .await
            .expect("query beat");
    }
    // Live, unsigned and drained, and one past the reap horizon.
    worker(ID, Some(KEY_A))
        .write_heartbeat(&with, NOW)
        .await
        .expect("beat");
    worker(OTHER, None)
        .write_heartbeat(&with, NOW)
        .await
        .expect("beat");
    worker(LIVE, Some(KEY_A))
        .mark_drained(&with)
        .await
        .expect("drain");
    with.set_clock_ms(NOW_MS - 100 * H_MS);
    worker(UNFETCHED, Some(KEY_A))
        .write_heartbeat(&with, NOW)
        .await
        .expect("beat");
    with.set_clock_ms(NOW_MS);
    assert_eq!(keys_under(&with, GATEWAY_WORKERS_PREFIX).await.len(), 4);

    let maintain_keys = MaintainRecordKeys::from_file_keys(&[KEY_A]).expect("one key");
    let mut answers = Vec::new();
    for store in [&without, &with] {
        let maintain_member = reader
            .registry_read(store, &maintain_membership(), NOW)
            .await
            .expect("maintain read");
        let query_member = query_reader
            .registry_read(store, NOW)
            .await
            .expect("query read");
        let maintain_live: Vec<Uuid> = maintain_member.live.iter().map(|r| r.process_id).collect();
        assert_eq!(maintain_live, [maintain_sibling, reader.process_id()]);
        assert_eq!(query_member.live.len(), 2);
        answers.push((
            maintain_member,
            query_member,
            read_maintain_registry(store, Some(&maintain_keys), NOW, WINDOW_NS)
                .await
                .expect("maintain read"),
            read_maintain_registry(store, None, NOW, WINDOW_NS)
                .await
                .expect("maintain read"),
            read_query_registry(store, Some(&query_keys()), NOW, WINDOW_NS)
                .await
                .expect("query read"),
            read_query_registry(store, None, NOW, WINDOW_NS)
                .await
                .expect("query read"),
        ));
    }
    assert_eq!(answers[0], answers[1]);

    for id in [ID, OTHER, LIVE] {
        let bytes = object(&with, &gateway_worker_key(&id)).await;
        let copied = MemoryStore::new();
        put_at(&copied, &heartbeat_key(&id), bytes.clone()).await;
        put_at(&copied, &query_worker_key(&id.to_string()), bytes).await;

        let membership = maintain_membership();
        let live = reader
            .live_set(&copied, &membership, NOW)
            .await
            .expect("live set");
        assert_eq!(live, [reader.process_id()]);
        let counted = membership.record_rejects().get(RecordReject::Malformed);
        assert_eq!(counted, 1);
        for keys in [Some(&maintain_keys), None] {
            let read = read_maintain_registry(&copied, keys, NOW, WINDOW_NS)
                .await
                .expect("maintain read");
            let rejected = RejectedRecord {
                key: heartbeat_key(&id),
                reason: RecordReject::Malformed,
            };
            assert_eq!(read.rejects, [rejected]);
            assert_eq!((read.live, read.drained), (vec![], vec![]));
        }

        let live = query_reader.live_set(&copied, NOW).await.expect("live set");
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].process_id, query_reader.process_id().to_string());
        for keys in [Some(&query_keys()), None] {
            let read = read_query_registry(&copied, keys, NOW, WINDOW_NS)
                .await
                .expect("query read");
            let rejected = RejectedRecord {
                key: query_worker_key(&id.to_string()),
                reason: RecordReject::Malformed,
            };
            assert_eq!(read.rejects, [rejected]);
            assert_eq!((read.live, read.drained), (vec![], vec![]));
        }
    }
}

/// The other way round: a maintain or a query record copied under the gateway
/// prefix is `malformed`, with and without the key.
#[tokio::test]
async fn a_maintain_or_query_record_is_malformed_under_the_gateway_prefix() {
    let store = MemoryStore::new();
    WorkerSet::new(STARTED, H, 3, DEFAULT_UNIT_CONCURRENCY)
        .with_process_id(ID)
        .write_heartbeat(&store, &maintain_membership(), NOW)
        .await
        .expect("maintain beat");
    let query = QueryWorkers::new("10.0.0.1:9443", 1, query_keys(), H, 3);
    query.write_heartbeat(&store, NOW).await.expect("beat");
    let query_id = query.process_id();
    for (id, source) in [
        (ID, heartbeat_key(&ID)),
        (query_id, query_worker_key(&query_id.to_string())),
    ] {
        let bytes = object(&store, &source).await;
        for reader in [Some(KEY_A), None] {
            let read = read_one(id, &bytes, reader).await;
            assert_eq!(read, only_reject(id, RecordReject::Malformed), "{source}");
        }
    }
}

/// Reads `bytes` with and without the key: one outcome each, and a verified row
/// only for a record whose MAC is the reference one.
fn one_typed_outcome(bytes: &[u8]) -> Result<(), proptest::test_runner::TestCaseError> {
    let genuine = GatewayHeartbeat::decode(bytes)
        .is_ok_and(|r| r.format_version == 1 && r.mac == reference_mac(&r, &KEY_A));
    for reader in [Some(KEY_A), None] {
        let read = futures::executor::block_on(read_one(ID, bytes, reader));
        let rows = [read.live, read.drained, read.stale].concat();
        proptest::prop_assert_eq!(rows.len() + read.rejects.len(), 1);
        proptest::prop_assert_eq!(read.unfetched, []);
        for row in rows {
            proptest::prop_assert_eq!(row.verified, reader.is_some() && genuine);
            if !row.verified {
                proptest::prop_assert!(!matches!(row.info, InfoBlock::Verified(_)));
            }
        }
    }
    Ok(())
}

proptest::proptest! {
    /// Arbitrary objects, a valid record with one byte changed or cut short, and
    /// arbitrary bytes after a valid record give one typed outcome.
    #[test]
    fn arbitrary_bytes_give_a_typed_result(
        arbitrary in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..200),
        at in proptest::prelude::any::<proptest::sample::Index>(),
        mask in 1u8..,
    ) {
        let valid = futures::executor::block_on(written(ID, NOW, Some(KEY_A))).encode_to_vec();
        one_typed_outcome(&valid)?;
        one_typed_outcome(&arbitrary)?;
        one_typed_outcome(&[valid.as_slice(), &arbitrary].concat())?;
        let at = at.index(valid.len());
        one_typed_outcome(&valid[..at])?;
        let mut flipped = valid;
        flipped[at] ^= mask;
        one_typed_outcome(&flipped)?;
    }
}
