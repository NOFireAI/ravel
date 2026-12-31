//! The RLOG version every maintenance producer writes follows the active
//! `rlog` version in `sys/compat` (ADR-4233 decision 3, ADR-5699 decision 3):
//! 5 while 5 is active and 6 once 6 is, through [`compact_bucket`], the L0
//! migration, the part re-encode, the erasure rewrite and a legal hold's audit
//! record. A rewrite declares no body path, so its output has neither the
//! body-path columns nor the BODY_PATHS entries of its inputs. Every version
//! assertion is on the exact version, in both the record and the trailer.
//!
//! `sys/compat` is written with the catalog's own functions and read through a
//! real `CompatView`. `format_drill.rs` covers the drill version above 6.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::sync::Arc;

use common::*;
use prost::Message;
use ravel_commit::keys::{self, BucketEntry};
use ravel_commit::record;
use ravel_logseg::field_dir::FieldDir;
use ravel_logseg::footer::{self, BodyPath, kind};
use ravel_logseg::key_index::key_index_fields;
use ravel_logseg::{
    AttrValue, BodyPathColumn, BodyPathType, FieldType, LogRecord, Predicate, RlogConfig,
    RlogReader, WriteVersion, read_section,
};
use ravel_maintain::legal_hold::{
    LegalHoldCheck, write_hold_clear_with_compat, write_hold_set_with_compat,
};
use ravel_maintain::rewrite::{MigrateOutcome, ReencodeOutcome, reencode_compaction_parts};
use ravel_maintain::{
    CompactionOutcome, CompactorConfig, ErasureRewriteOutcome, FixedClock, LeaseCheck,
    MaintainMemo, NoLeases, PendingErasureRequest, compact_bucket, erasure_rewrite_bucket,
    migrate_bucket_format,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, list_all};
use ravel_proto::commit::v1::{
    CommitRecord, CompactionRecord, ErasurePredicateMatcher, ErasureRequest, RewriteRecord,
};
use ravel_types::Signal;
use uuid::Uuid;

/// The two inputs' records: JSON bodies that have `user.id`, and an attribute.
fn records() -> [Vec<LogRecord>; 2] {
    let line = |stream, ts, id: i64| {
        let mut r = log_record(stream, ts, &format!(r#"{{"user":{{"id":{id}}}}}"#));
        r.attrs = vec![("region".into(), AttrValue::Str(format!("r{id}")))];
        r
    };
    [
        vec![line(0, 10, 1), line(1, 20, 2)],
        vec![line(0, 15, 3), line(2, 5, 4)],
    ]
}

fn user_id() -> BodyPathColumn {
    BodyPathColumn {
        path: vec!["user".into(), "id".into()],
        ty: BodyPathType::I64,
        postings: true,
        key_index: true,
    }
}

/// Seed [`records`], each input written at its version with its declared paths.
async fn seed_at(store: &dyn ObjectStoreBackend, inputs: [(u16, Vec<BodyPathColumn>); 2]) {
    for ((n, records), (version, paths)) in (1u64..).zip(records()).zip(inputs) {
        seed_rlog_input_from(
            store,
            Uuid::from_u128(u128::from(n)),
            10,
            n,
            HOUR,
            &records,
            u32::from(version),
            |w| {
                w.with_write_version(WriteVersion::new(version).expect("in the window"))
                    .with_body_paths(paths)
            },
        )
        .await;
    }
}

async fn put(store: &dyn ObjectStoreBackend, key: &str, bytes: bytes::Bytes) {
    store
        .put(key, bytes, PutOptions::default())
        .await
        .expect("put");
}

async fn bucket_keys(
    store: &dyn ObjectStoreBackend,
    wanted: impl Fn(BucketEntry) -> bool,
) -> Vec<String> {
    let b = logs_bucket();
    let prefix =
        keys::commit_shard_hour_prefix(&b.tenant_hash, b.signal, b.shard, b.ingest_hour_bucket)
            .unwrap();
    list_all(store, &prefix)
        .await
        .expect("list")
        .into_iter()
        .map(|m| m.key)
        .filter(|k| keys::partition_bucket_entry(k).is_ok_and(&wanted))
        .collect()
}

async fn compaction_records(store: &dyn ObjectStoreBackend) -> Vec<(String, CompactionRecord)> {
    let mut out = Vec::new();
    for key in bucket_keys(store, |e| matches!(e, BucketEntry::CompactionRecord(_))).await {
        let rec = CompactionRecord::decode(get_full(store, &key).await.as_ref()).unwrap();
        out.push((key, rec));
    }
    out
}

fn field_dir(object: &[u8]) -> FieldDir {
    let ftr = footer::open(object).expect("open");
    let desc = ftr.section(kind::FIELD_DIR).expect("FIELD_DIR");
    let raw = read_section(object, desc, &RlogConfig::default()).expect("read");
    FieldDir::decode_for(&ftr, &raw, 1000).expect("decode")
}

/// The field names in an object's KEY_IDX header.
fn key_index_names(object: &[u8]) -> Vec<String> {
    let ftr = footer::open(object).expect("open");
    key_index_fields(&ftr, |range| {
        Ok(object[range.start as usize..range.end as usize].to_vec())
    })
    .expect("KEY_IDX header")
    .into_iter()
    .map(|(name, _)| name)
    .collect()
}

/// What a set of parts holds.
#[derive(Debug, PartialEq)]
struct Parts {
    /// `(recorded version, trailer version)` per part.
    versions: Vec<(u32, u32)>,
    /// Every record, by timestamp.
    records: Vec<LogRecord>,
}

/// Reads `parts` back. Every rewrite ends here, so here is where none may list
/// a body path, have a column for one, or name one in KEY_IDX: a field named
/// there without entries reads as absent from every row.
async fn parts_of(
    store: &dyn ObjectStoreBackend,
    parts: impl IntoIterator<Item = (u32, String)>,
) -> Parts {
    let mut out = Parts {
        versions: Vec::new(),
        records: Vec::new(),
    };
    for (recorded, key) in parts {
        let object = get_full(store, &key).await;
        let trailer = footer::trailer_version(&object).expect("trailer");
        out.versions.push((recorded, u32::from(trailer)));
        let config = RlogConfig::default();
        let reader = RlogReader::new(&object, &config).expect("open");
        assert_eq!(reader.body_paths(), []);
        let dir = field_dir(&object);
        assert_eq!(dir.body_path_entries(), []);
        assert!(dir.column("region", FieldType::Str).is_some());
        assert_eq!(dir.len(), 1);
        assert_eq!(key_index_names(&object), Vec::<String>::new());
        out.records
            .extend(reader.scan(&Predicate::And(vec![])).expect("scan").0);
    }
    out.records.sort_by_key(|r| r.ts_ns);
    out
}

async fn compaction_parts(store: &dyn ObjectStoreBackend, rec: &CompactionRecord) -> Parts {
    let parts: Vec<_> = rec
        .parts
        .iter()
        .map(|p| {
            let key = keys::reconstruct_l1_part_key(rec, p).unwrap();
            (p.segment_format_version, key)
        })
        .collect();
    parts_of(store, parts).await
}

/// One part at `version` with every seeded record.
fn all_at(version: u16) -> Parts {
    let mut records: Vec<_> = records().into_iter().flatten().collect();
    records.sort_by_key(|r| r.ts_ns);
    Parts {
        versions: vec![(u32::from(version), u32::from(version))],
        records,
    }
}

fn clock() -> FixedClock {
    FixedClock::new(sealed_now_ns())
}

async fn compact(store: &dyn ObjectStoreBackend, config: &CompactorConfig) -> CompactionRecord {
    let outcome = compact_bucket(store, &clock(), config, &logs_bucket())
        .await
        .expect("compact");
    assert!(
        matches!(outcome, CompactionOutcome::Compacted { .. }),
        "{outcome:?}"
    );
    let mut records = compaction_records(store).await;
    assert_eq!(records.len(), 1);
    records.remove(0).1
}

/// Record every commit record of the bucket at `version` without touching its
/// object: the bytes stay what the writer produced.
async fn stamp_inputs(store: &dyn ObjectStoreBackend, version: u32) {
    for key in bucket_keys(store, |e| matches!(e, BucketEntry::CommitRecord(_))).await {
        let mut rec = CommitRecord::decode(get_full(store, &key).await.as_ref()).unwrap();
        rec.segment_format_version = version;
        put(store, &key, record::encode(&rec)).await;
    }
}

/// `active` in `sys/compat` over two version 5 inputs, or, with 6 active, two
/// version 6 inputs that both have the `user.id` column.
async fn stores(active: u16, paths: bool) -> (Arc<MemoryStore>, CompactorConfig) {
    let store = Arc::new(MemoryStore::new());
    let input = || match paths {
        true => (6, vec![user_id()]),
        false => (5, Vec::new()),
    };
    seed_at(store.as_ref(), [input(), input()]).await;
    activate_rlog(store.as_ref(), active).await;
    let config = compat_config(store.clone()).await;
    (store, config)
}

const CASES: [(u16, bool); 3] = [(5, false), (6, false), (6, true)];

/// Compaction writes the active version: 5 while 5 is active, though this
/// build also writes 6, and 6 once 6 is active, though its inputs are 5.
#[tokio::test]
async fn compaction_writes_the_active_rlog_version() {
    for (active, paths) in CASES {
        let (store, config) = stores(active, paths).await;
        let rec = compact(store.as_ref(), &config).await;
        let got = compaction_parts(store.as_ref(), &rec).await;
        assert_eq!(got, all_at(active), "active {active}, paths {paths}");
    }
}

/// The L0 migration writes the active version. The inputs are recorded one
/// below it, so that every run finds something below target.
#[tokio::test]
async fn migration_writes_the_active_rlog_version() {
    for (active, paths) in CASES {
        let (store, config) = stores(active, paths).await;
        let v = u32::from(active);
        stamp_inputs(store.as_ref(), v - 1).await;
        let outcome = migrate_bucket_format(store.as_ref(), &clock(), &config, &logs_bucket(), v)
            .await
            .expect("migrate");
        assert!(
            matches!(outcome, MigrateOutcome::Rewritten { .. }),
            "{outcome:?}"
        );
        let records = compaction_records(store.as_ref()).await;
        assert_eq!(records.len(), 1);
        let got = compaction_parts(store.as_ref(), &records[0].1).await;
        assert_eq!(got, all_at(active), "active {active}, paths {paths}");
    }
}

/// The part re-encode writes the active version over parts recorded one below
/// it. At 6 the parts are 5 by their bytes too.
#[tokio::test]
async fn reencode_writes_the_active_rlog_version() {
    for active in [5u16, 6] {
        let (store, config) = stores(active, false).await;
        compact(store.as_ref(), &CompactorConfig::default()).await;
        let (predecessor, mut rec) = compaction_records(store.as_ref()).await.remove(0);
        let v = u32::from(active);
        for part in &mut rec.parts {
            assert_eq!(part.segment_format_version, 5);
            part.segment_format_version = v - 1;
        }
        put(
            store.as_ref(),
            &predecessor,
            record::encode_compaction(&rec),
        )
        .await;

        let later = FixedClock::new(sealed_now_ns() + 1_000);
        let outcome = reencode_compaction_parts(store.as_ref(), &later, &config, &logs_bucket())
            .await
            .expect("re-encode");
        assert!(
            matches!(outcome, ReencodeOutcome::Reencoded { .. }),
            "{outcome:?}"
        );
        let successor = compaction_records(store.as_ref())
            .await
            .into_iter()
            .find(|(k, _)| *k != predecessor)
            .expect("a superseding record")
            .1;
        let got = compaction_parts(store.as_ref(), &successor).await;
        assert_eq!(got, all_at(active), "active {active}");
    }
}

/// The erasure rewrite writes the active version, without the erased stream.
#[tokio::test]
async fn erasure_rewrite_writes_the_active_rlog_version() {
    let request_id = Uuid::from_u128(0x5760);
    let request = PendingErasureRequest {
        request_key: keys::erasure_request_key(&tenant_hash(), Signal::Logs, request_id)
            .expect("dreq key"),
        request: ErasureRequest {
            format_version: 1,
            tenant_hash: tenant_hash().0.to_vec(),
            signal: ravel_commit::signal::to_proto(Signal::Logs) as i32,
            request_id: request_id.to_string(),
            created_unix_ns: 0,
            predicate: vec![ErasurePredicateMatcher {
                key: "service.name".to_string(),
                value: "svc0".to_string(),
            }],
            window_start_ns: 0,
            window_end_ns: 0,
            reason: String::new(),
        },
    };
    for (active, paths) in CASES {
        let (store, config) = stores(active, paths).await;
        let outcome = erasure_rewrite_bucket(
            store.as_ref(),
            &clock(),
            &config,
            &NoLeases,
            &logs_bucket(),
            std::slice::from_ref(&request),
            &mut MaintainMemo::with_default_interval(),
        )
        .await
        .expect("erase");
        assert!(
            matches!(outcome, ErasureRewriteOutcome::Rewritten { .. }),
            "{outcome:?}"
        );
        let is_rewrite = |e| matches!(e, BucketEntry::RewriteRecord(_));
        let records = bucket_keys(store.as_ref(), is_rewrite).await;
        assert_eq!(records.len(), 1);
        let rec =
            RewriteRecord::decode(get_full(store.as_ref(), &records[0]).await.as_ref()).unwrap();
        let parts: Vec<_> = rec
            .parts
            .iter()
            .map(|p| {
                let key = keys::reconstruct_rewrite_part_key(&rec, p).unwrap();
                (p.segment_format_version, key)
            })
            .collect();
        let got = parts_of(store.as_ref(), parts).await;
        let mut kept = all_at(active);
        kept.records
            .retain(|r| r.stream_id != log_stream_ident(0).0);
        assert_eq!(kept.records.len(), 2);
        assert_eq!(got, kept, "active {active}, paths {paths}");
    }
}

/// The paths each commit record's object lists.
async fn input_body_paths(store: &dyn ObjectStoreBackend) -> Vec<Vec<BodyPath>> {
    let mut out = Vec::new();
    for key in bucket_keys(store, |e| matches!(e, BucketEntry::CommitRecord(_))).await {
        let rec = CommitRecord::decode(get_full(store, &key).await.as_ref()).unwrap();
        let object = get_full(store, &keys::verify_object_key(&rec).unwrap()).await;
        out.push(footer::open(&object).expect("open").body_paths);
    }
    out
}

/// One input extracted `user.id` and the other did not, so the output has rows
/// nobody read the path from. It lists nothing: a reader that trusted a listed
/// path would take those rows' values for null. [`parts_of`] asserts that.
#[tokio::test]
async fn compaction_of_rlog6_inputs_never_lists_a_path_some_rows_were_not_extracted_for() {
    let listed = BodyPath {
        path: user_id().path,
        ty: BodyPathType::I64,
    };
    for first in [true, false] {
        let store = Arc::new(MemoryStore::new());
        let mut inputs = [(6, vec![user_id()]), (6, Vec::new())];
        let mut want = vec![vec![listed.clone()], Vec::new()];
        if !first {
            inputs.reverse();
            want.reverse();
        }
        seed_at(store.as_ref(), inputs).await;
        assert_eq!(input_body_paths(store.as_ref()).await, want);
        activate_rlog(store.as_ref(), 6).await;
        let config = compat_config(store.clone()).await;
        let rec = compact(store.as_ref(), &config).await;
        assert_eq!(rec.inputs.len(), 2);
        let got = compaction_parts(store.as_ref(), &rec).await;
        assert_eq!(got, all_at(6));
    }
}

/// A bucket holding one input at 5 and one at 6 compacts at 6 with every record
/// kept.
#[tokio::test]
async fn a_bucket_holding_both_versions_compacts_at_6() {
    let store = Arc::new(MemoryStore::new());
    seed_at(store.as_ref(), [(5, Vec::new()), (6, vec![user_id()])]).await;
    activate_rlog(store.as_ref(), 6).await;
    let config = compat_config(store.clone()).await;
    let rec = compact(store.as_ref(), &config).await;
    assert_eq!(rec.inputs.len(), 2);
    assert_eq!(compaction_parts(store.as_ref(), &rec).await, all_at(6));
}

/// A run that holds a view from before the activation writes 5 from an RLOG 6
/// input. Unlike RSEG, whose rewrite copies pages, an RLOG rewrite encodes
/// every record again at its own version, so nothing is lost but the columns
/// and no part is labelled with a version its bytes are not. The input indexes
/// `user.id` in KEY_IDX, and [`parts_of`] asserts that the output does not name
/// it: the version 5 writer has no rule of its own against the reserved name.
#[tokio::test]
async fn a_run_writing_5_carries_an_rlog_6_input_over_as_5() {
    let store = Arc::new(MemoryStore::new());
    seed_at(store.as_ref(), [(5, Vec::new()), (6, vec![user_id()])]).await;
    let mut indexed = Vec::new();
    for key in bucket_keys(store.as_ref(), |e| {
        matches!(e, BucketEntry::CommitRecord(_))
    })
    .await
    {
        let rec = CommitRecord::decode(get_full(store.as_ref(), &key).await.as_ref()).unwrap();
        let object = get_full(store.as_ref(), &keys::verify_object_key(&rec).unwrap()).await;
        indexed.extend(key_index_names(&object));
    }
    assert_eq!(indexed, ["__ravel_body:4:user2:id"]);
    activate_rlog(store.as_ref(), 5).await;
    let config = compat_config(store.clone()).await;
    let rec = compact(store.as_ref(), &config).await;
    assert_eq!(compaction_parts(store.as_ref(), &rec).await, all_at(5));
}

/// The `(recorded version, trailer version)` of every audit object, sorted.
async fn audit_versions(store: &dyn ObjectStoreBackend) -> Vec<(u32, u32)> {
    let mut out = Vec::new();
    let prefix = format!("t/{}/", tenant_hash().to_hex());
    for meta in list_all(store, &prefix).await.expect("list") {
        if meta.key.contains("/u/") && meta.key.contains("/c/") {
            let bytes = store.get(&meta.key, GetRange::Full).await.expect("get");
            let rec = record::decode(&bytes.data).expect("record");
            let object = get_full(store, &keys::verify_object_key(&rec).unwrap()).await;
            let trailer = footer::trailer_version(&object).expect("trailer");
            out.push((rec.segment_format_version, u32::from(trailer)));
        }
    }
    out.sort_unstable();
    out
}

/// Legal-hold records are written at the active version, and a history that
/// holds both versions folds to one set of holds.
#[tokio::test]
async fn legal_hold_records_follow_the_active_rlog_version() {
    let store = Arc::new(MemoryStore::new());
    activate_rlog(store.as_ref(), 5).await;
    let at_5 = compat_config(store.clone()).await.compat_policy;
    let th = tenant_hash();
    let now = sealed_now_ns();
    let (kept, cleared) = ("t/kept/", "t/cleared/");
    for (n, scope) in [(1, kept), (2, cleared)] {
        write_hold_set_with_compat(
            store.as_ref(),
            &th,
            Uuid::from_u128(n),
            now + n as i64,
            scope,
            "case 1",
            at_5.as_ref(),
        )
        .await
        .expect("hold set");
    }
    assert_eq!(audit_versions(store.as_ref()).await, [(5, 5), (5, 5)]);

    activate_rlog_to(store.as_ref(), 6).await;
    let at_6 = compat_config(store.clone()).await.compat_policy;
    write_hold_clear_with_compat(
        store.as_ref(),
        &th,
        Uuid::from_u128(3),
        now + 3,
        cleared,
        at_6.as_ref(),
    )
    .await
    .expect("hold clear");
    assert_eq!(
        audit_versions(store.as_ref()).await,
        [(5, 5), (5, 5), (6, 6)]
    );
    let holds = LegalHoldCheck::refresh(store.as_ref(), &th)
        .await
        .expect("both versions read");
    assert!(holds.is_protected(&format!("{kept}object")));
    assert!(!holds.is_protected(&format!("{cleared}object")));
}
