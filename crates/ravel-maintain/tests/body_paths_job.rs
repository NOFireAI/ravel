//! `maintain migrate --body-paths`'s library job (ADR-5699 decision 7), run
//! over a store through [`backfill_body_paths`]. Each test reads the committed
//! objects back and pins the whole report.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use common::*;
use prost::Message;
use ravel_commit::keys::{self, BucketEntry};
use ravel_fleet::claim::ClaimConfig;
use ravel_logseg::footer::{self, BodyPath, kind};
use ravel_logseg::postings::PostingsSection;
use ravel_logseg::record::ColumnValue;
use ravel_logseg::{
    BodyPathColumn, BodyPathType, ColumnSelection, LogRecord, Predicate, RlogConfig, RlogReader,
    WriteVersion, field_dir::FieldDir, read_section,
};
use ravel_maintain::claim_guard::{Acquire, ClaimGuard, ClaimSleeper};
use ravel_maintain::compat_policy::CompatRunRefusal;
use ravel_maintain::{
    BodyPathsAtCap, BodyPathsFailure, BodyPathsReport, BodyPathsRequests, BodyPathsRewrite,
    BodyPathsSkip, BodyPathsSkipReason, Bucket, ClaimParticipant, ClaimSkipReason, Clock,
    CompactionOutcome, CompactorConfig, Coordination, ErasureRewriteOutcome, FixedClock,
    LateCommitFence, MaintainError, MaintainMemo, MigrateBudget, MigrateHoldReason, MigrationPath,
    NoLeases, PendingErasureRequest, backfill_body_paths, compact_bucket, erasure_rewrite_bucket,
};
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions, StoreError, list_all};
use ravel_proto::commit::v1::{
    ErasurePredicateMatcher, ErasureRequest, RetentionTombstone, RewriteRecord,
};
use ravel_proto::sys::v1 as sysproto;
use ravel_types::Signal;
use uuid::Uuid;

/// Shards the walk scans: enough to reach [`SHARD`].
const SHARDS: u32 = SHARD + 1;

/// One L0 object: its writer, its version, the paths it lists and its rows.
#[derive(Clone)]
struct Input {
    writer: u64,
    version: u16,
    paths: Vec<BodyPathColumn>,
    records: Vec<LogRecord>,
}

fn input(writer: u64, version: u16, paths: &[BodyPathColumn], rows: &[(i64, &str)]) -> Input {
    Input {
        writer,
        version,
        paths: paths.to_vec(),
        records: rows
            .iter()
            .map(|(ts, body)| log_record(0, *ts, body))
            .collect(),
    }
}

async fn seed(store: &dyn ObjectStoreBackend, hour: u32, inputs: &[Input]) {
    for i in inputs {
        let (version, paths) = (i.version, i.paths.clone());
        seed_rlog_input_from(
            store,
            Uuid::from_u128(u128::from(i.writer)),
            10,
            i.writer,
            hour,
            &i.records,
            u32::from(version),
            move |w| {
                w.with_write_version(WriteVersion::new(version).expect("in the window"))
                    .with_body_paths(paths)
            },
        )
        .await;
    }
}

fn path(keys: &[&str], ty: BodyPathType) -> BodyPathColumn {
    BodyPathColumn {
        path: keys.iter().map(|k| k.to_string()).collect(),
        ty,
        postings: false,
        key_index: false,
    }
}

fn listed(paths: &[BodyPathColumn]) -> Vec<BodyPath> {
    paths
        .iter()
        .map(|p| BodyPath {
            path: p.path.clone(),
            ty: p.ty,
        })
        .collect()
}

/// `user.id` as an integer and `ok` as a boolean.
fn user_and_ok() -> Vec<BodyPathColumn> {
    vec![
        path(&["user", "id"], BodyPathType::I64),
        path(&["ok"], BodyPathType::Bool),
    ]
}

fn stored_type(ty: BodyPathType) -> i32 {
    match ty {
        BodyPathType::Str => sysproto::TypedAttrColumnType::Str as i32,
        BodyPathType::I64 => sysproto::TypedAttrColumnType::I64 as i32,
        BodyPathType::Bool => sysproto::TypedAttrColumnType::Bool as i32,
    }
}

/// Stores the tenant's config record with `columns` as its body paths, as a
/// writer without the size limits could.
async fn declare_raw(store: &dyn ObjectStoreBackend, columns: Vec<sysproto::BodyPathColumn>) {
    let record = sysproto::TenantConfigRecord {
        format_version: 5,
        tenant_hash: tenant_hash().0.to_vec(),
        lifecycle_state: sysproto::TenantLifecycleState::Active as i32,
        body_path_columns: columns,
        ..Default::default()
    };
    store
        .put(
            &ravel_catalog::config_key(&tenant_hash()),
            Bytes::from(record.encode_to_vec()),
            PutOptions::default(),
        )
        .await
        .expect("put the tenant config");
}

async fn declare(store: &dyn ObjectStoreBackend, paths: &[BodyPathColumn]) {
    let columns = paths
        .iter()
        .enumerate()
        .map(|(n, p)| sysproto::BodyPathColumn {
            path: p.path.clone(),
            r#type: stored_type(p.ty),
            name: format!("col{n}"),
        })
        .collect();
    declare_raw(store, columns).await;
}

/// A store with `rlog` active at 6 that holds `inputs` in [`HOUR`] and
/// declares `paths`, and the config its policy gives.
async fn store_with(
    inputs: &[Input],
    paths: &[BodyPathColumn],
) -> (Arc<MemoryStore>, CompactorConfig) {
    let store = Arc::new(MemoryStore::new());
    seed(store.as_ref(), HOUR, inputs).await;
    activate_rlog(store.as_ref(), 6).await;
    declare(store.as_ref(), paths).await;
    let config = compat_config(store.clone()).await;
    (store, config)
}

fn clock() -> FixedClock {
    FixedClock::new(sealed_now_ns())
}

async fn try_job(
    store: &dyn ObjectStoreBackend,
    config: &CompactorConfig,
    budget: u64,
    dry_run: bool,
) -> Result<BodyPathsReport, BodyPathsFailure> {
    backfill_body_paths(
        store,
        &clock(),
        config,
        tenant_hash(),
        SHARDS,
        MigrateBudget {
            max_records: budget,
        },
        dry_run,
    )
    .await
}

async fn job(store: &dyn ObjectStoreBackend, config: &CompactorConfig) -> BodyPathsReport {
    try_job(store, config, 0, false).await.expect("the job")
}

/// Every key of the store with its bytes.
async fn snapshot(store: &dyn ObjectStoreBackend) -> BTreeMap<String, Bytes> {
    let mut out = BTreeMap::new();
    for meta in list_all(store, "").await.expect("list") {
        out.insert(meta.key.clone(), get_full(store, &meta.key).await);
    }
    out
}

/// Asserts that `counting` saw no write.
fn assert_wrote_nothing<S>(counting: &CountingStore<S>) {
    assert_eq!(counting.puts_matching(""), BTreeMap::new());
    assert_eq!(counting.deletes_matching(""), BTreeMap::new());
}

/// The bucket's record keys, by kind: compaction, then rewrite.
async fn record_keys(store: &dyn ObjectStoreBackend, hour: u32) -> (Vec<String>, Vec<String>) {
    let prefix = keys::commit_shard_hour_prefix(&tenant_hash(), Signal::Logs, SHARD, hour)
        .expect("bucket prefix");
    let (mut compaction, mut rewrite) = (Vec::new(), Vec::new());
    for meta in list_all(store, &prefix).await.expect("list") {
        match keys::partition_bucket_entry(&meta.key) {
            Ok(BucketEntry::CompactionRecord(_)) => compaction.push(meta.key),
            Ok(BucketEntry::RewriteRecord(_)) => rewrite.push(meta.key),
            _ => {}
        }
    }
    (compaction, rewrite)
}

/// One object read back.
struct Object {
    bytes: Bytes,
    footer: footer::LogFooter,
}

impl Object {
    fn open(bytes: Bytes) -> Self {
        let footer = footer::open(&bytes).expect("open");
        Object { bytes, footer }
    }

    /// The column of `path`, by timestamp. Panics when the object has none.
    fn values(&self, path: &BodyPathColumn) -> BTreeMap<i64, Option<ColumnValue>> {
        let config = RlogConfig::default();
        let reader = RlogReader::new(&self.bytes, &config).expect("reader");
        let columns = ColumnSelection::fixed_only().with_body_path(path.path.clone(), path.ty);
        let mut scan = reader
            .scan_blocks(&Predicate::And(vec![]), &[], &columns)
            .expect("scan");
        let mut out = BTreeMap::new();
        while let Some(view) = scan.next_block_columnar(&self.bytes).expect("block") {
            let id = view
                .resolve_body_path(&path.path, path.ty)
                .expect("a column for the path")
                .column_id;
            for i in 0..view.surviving_count() {
                let value = match path.ty {
                    BodyPathType::Str => view.bytes_at(id, i).map(|v| ColumnValue::Str(v.into())),
                    BodyPathType::I64 => view.i64_at(id, i).map(ColumnValue::I64),
                    BodyPathType::Bool => view.bool_at(id, i).map(ColumnValue::Bool),
                };
                out.insert(view.ts(i).expect("ts"), value);
            }
        }
        out
    }

    fn bodies(&self) -> BTreeMap<i64, String> {
        let config = RlogConfig::default();
        let reader = RlogReader::new(&self.bytes, &config).expect("reader");
        let records = reader.scan(&Predicate::And(vec![])).expect("scan").0;
        records.into_iter().map(|r| (r.ts_ns, r.body)).collect()
    }

    fn section(&self, k: u32) -> Option<Vec<u8>> {
        let desc = self.footer.section(k)?;
        Some(read_section(&self.bytes, desc, &RlogConfig::default()).expect("section"))
    }

    /// Whether POSTINGS indexes the column of `path`.
    fn is_indexed(&self, path: &BodyPathColumn) -> bool {
        let Some(raw) = self.section(kind::POSTINGS) else {
            return false;
        };
        let dir = self.section(kind::FIELD_DIR).expect("FIELD_DIR");
        let dir = FieldDir::decode_for(&self.footer, &dir, 1 << 20).expect("decode");
        let id = dir
            .body_path_column(&path.path, path.ty)
            .expect("a FIELD_DIR entry")
            .column_id;
        let section = PostingsSection::parse(&raw).expect("POSTINGS");
        section.probe(id, b"").expect("probe").is_some()
    }
}

/// The parts of the bucket's newest compaction record: the one that names the
/// others, or the only one.
async fn served_parts(store: &dyn ObjectStoreBackend, hour: u32) -> Vec<Object> {
    let mut records = Vec::new();
    for key in record_keys(store, hour).await.0 {
        let raw = get_full(store, &key).await;
        records.push((
            key,
            ravel_commit::record::decode_compaction(&raw).expect("record"),
        ));
    }
    let named: Vec<String> = records
        .iter()
        .map(|(_, r)| r.superseded_record_key.clone())
        .collect();
    records.retain(|(key, _)| !named.contains(key));
    let [(_, record)] = &records[..] else {
        panic!("{} live compaction records", records.len());
    };
    let mut out = Vec::new();
    for part in &record.parts {
        let key = keys::reconstruct_l1_part_key(record, part).expect("part key");
        out.push(Object::open(get_full(store, &key).await));
    }
    out
}

async fn served_part(store: &dyn ObjectStoreBackend) -> Object {
    let mut parts = served_parts(store, HOUR).await;
    assert_eq!(parts.len(), 1);
    parts.remove(0)
}

async fn compact(store: &dyn ObjectStoreBackend, config: &CompactorConfig) {
    let outcome = compact_bucket(store, &clock(), config, &logs_bucket())
        .await
        .expect("compact");
    assert!(
        matches!(outcome, CompactionOutcome::Compacted { .. }),
        "{outcome:?}"
    );
}

/// What a compaction of `inputs` alone publishes: the record and its parts.
async fn compacted_elsewhere(inputs: &[Input]) -> Vec<(String, Bytes)> {
    let (store, config) = store_with(inputs, &[]).await;
    let before = snapshot(store.as_ref()).await;
    compact(store.as_ref(), &config).await;
    snapshot(store.as_ref())
        .await
        .into_iter()
        .filter(|(key, _)| !before.contains_key(key))
        .collect()
}

async fn put_all(store: &dyn ObjectStoreBackend, objects: &[(String, Bytes)]) {
    for (key, bytes) in objects {
        store
            .put(key, bytes.clone(), PutOptions::default())
            .await
            .expect("put");
    }
}

fn int(v: i64) -> Option<ColumnValue> {
    Some(ColumnValue::I64(v))
}

fn boolean(v: bool) -> Option<ColumnValue> {
    Some(ColumnValue::Bool(v))
}

/// The rows of [`three`], by timestamp.
const ROWS: [(i64, &str); 6] = [
    (1_010, r#"{"user":{"id":7},"ok":true}"#),
    (1_011, r#"{"user":{"id":"7"},"ok":1}"#),
    (1_020, r#"{"user":{"id":-3}}"#),
    (1_021, "user id 4, not JSON"),
    (1_030, r#"{"other":1}"#),
    (1_031, r#"{"ok":false,"user":{"id":9}}"#),
];

/// [`ROWS`] in three objects of `version`, each listing its entry of `paths`.
fn three(version: u16, paths: [&[BodyPathColumn]; 3]) -> Vec<Input> {
    (1u64..)
        .zip(paths)
        .zip(ROWS.chunks(2))
        .map(|((writer, paths), rows)| input(writer, version, paths, rows))
        .collect()
}

fn user_ids() -> BTreeMap<i64, Option<ColumnValue>> {
    BTreeMap::from([
        (1_010, int(7)),
        (1_011, None),
        (1_020, int(-3)),
        (1_021, None),
        (1_030, None),
        (1_031, int(9)),
    ])
}

fn oks() -> BTreeMap<i64, Option<ColumnValue>> {
    BTreeMap::from([
        (1_010, boolean(true)),
        (1_011, None),
        (1_020, None),
        (1_021, None),
        (1_030, None),
        (1_031, boolean(false)),
    ])
}

/// The bytes of `n` footer probes over objects smaller than a probe.
fn whole_objects(objects: impl IntoIterator<Item = usize>) -> u64 {
    objects.into_iter().map(|len| len as u64).sum()
}

fn rewrite(path: MigrationPath, objects: u64, lacking: u64, records: u64) -> BodyPathsRewrite {
    BodyPathsRewrite {
        shard: SHARD,
        ingest_hour: HOUR,
        path,
        objects,
        lacking,
        records,
        parts: Some(1),
    }
}

fn skip(lacking: Option<u64>, reason: BodyPathsSkipReason) -> BodyPathsSkip {
    BodyPathsSkip {
        shard: SHARD,
        ingest_hour: HOUR,
        lacking,
        reason,
    }
}

/// Runs the job over a bucket of `inputs`, `lacking` of which lack a declared
/// path, and checks what it did and that a second run does nothing.
async fn converges(inputs: &[Input], lacking: u64) {
    let paths = user_and_ok();
    let (store, config) = store_with(inputs, &paths).await;
    let sizes: Vec<usize> = snapshot(store.as_ref())
        .await
        .iter()
        .filter(|(key, _)| key.contains("/l0/"))
        .map(|(_, bytes)| bytes.len())
        .collect();
    assert_eq!(sizes.len(), 3);

    let first = job(store.as_ref(), &config).await;
    assert_eq!(
        first,
        BodyPathsReport {
            declared: listed(&paths),
            buckets_examined: 1,
            rewrites: vec![rewrite(MigrationPath::L0Migration, 3, lacking, 3)],
            requests: BodyPathsRequests {
                shard_lists: u64::from(SHARDS),
                bucket_lists: 1,
                record_reads: 3,
                footer_reads: 3,
                footer_bytes: whole_objects(sizes),
            },
            ..Default::default()
        }
    );

    let part = served_part(store.as_ref()).await;
    assert_eq!(part.footer.version, 6);
    assert_eq!(part.footer.body_paths, listed(&paths));
    assert_eq!(part.values(&paths[0]), user_ids());
    assert_eq!(part.values(&paths[1]), oks());
    let bodies = ROWS.iter().map(|(ts, body)| (*ts, body.to_string()));
    assert_eq!(part.bodies(), bodies.collect());

    // Nothing to do: one listing, the record, and the footer of its one part.
    let counting = CountingStore::new(store.clone());
    let second = job(&counting, &config).await;
    assert_eq!(
        second,
        BodyPathsReport {
            declared: listed(&paths),
            buckets_examined: 1,
            buckets_up_to_date: 1,
            requests: BodyPathsRequests {
                shard_lists: u64::from(SHARDS),
                bucket_lists: 1,
                record_reads: 1,
                footer_reads: 1,
                footer_bytes: whole_objects([part.bytes.len()]),
            },
            ..Default::default()
        }
    );
    assert_wrote_nothing(&counting);
    let gets = counting.gets_matching("");
    let of = |fragment: &str| gets.keys().filter(|k| k.contains(fragment)).count();
    assert_eq!((of("/l1."), of("/l1/"), of("/l0/")), (1, 1, 0), "{gets:?}");
    // The tenant's config and its shard history are the other two.
    assert_eq!(
        CountingStore::<MemoryStore>::total(&gets),
        2 + 2,
        "{gets:?}"
    );
    assert_eq!(
        CountingStore::<MemoryStore>::total(&counting.lists_matching("")),
        u64::from(SHARDS) + 1
    );
}

#[tokio::test]
async fn body_paths_job_converges_a_bucket_of_rlog_5_objects() {
    converges(&three(5, [&[], &[], &[]]), 3).await;
}

#[tokio::test]
async fn body_paths_job_converges_a_bucket_of_rlog_6_objects_that_list_no_path() {
    converges(&three(6, [&[], &[], &[]]), 3).await;
}

#[tokio::test]
async fn body_paths_job_converges_a_bucket_of_rlog_6_objects_that_list_one_path_of_two() {
    let paths = user_and_ok();
    let one = &paths[..1];
    converges(&three(6, [one, one, one]), 3).await;
}

/// The first two objects list every path: the third alone selects the bucket.
#[tokio::test]
async fn one_object_without_a_path_selects_its_bucket() {
    let paths = user_and_ok();
    converges(&three(6, [&paths, &paths, &[]]), 1).await;
}

/// The job reads an object by range: the probe of one larger than it is the
/// object's tail.
#[tokio::test]
async fn a_footer_read_is_a_range_of_a_large_object() {
    // Hash digits do not compress below half their length.
    let filler: String = (0..4_000u32)
        .map(|n| blake3::hash(&n.to_le_bytes()).to_hex().to_string())
        .collect();
    let body = format!(r#"{{"ok":true,"filler":"{filler}"}}"#);
    let paths = [path(&["ok"], BodyPathType::Bool)];
    let (store, config) = store_with(&[input(1, 6, &paths, &[(1_000, &body)])], &paths).await;
    let sizes = snapshot(store.as_ref()).await;
    let size = sizes
        .iter()
        .find(|(key, _)| key.contains("/l0/"))
        .map(|(_, bytes)| bytes.len())
        .expect("the object");
    assert!(size > 64 << 10, "{size} bytes");

    let report = job(store.as_ref(), &config).await;
    assert_eq!(report.buckets_up_to_date, 1);
    assert_eq!(report.requests.footer_reads, 1);
    assert_eq!(report.requests.footer_bytes, 16 << 10);
}

/// Without `rlog` active at 6 the job sends the store nothing.
#[tokio::test]
async fn body_paths_job_refuses_unless_rlog_is_active_at_6() {
    let paths = user_and_ok();
    let store = Arc::new(MemoryStore::new());
    seed(store.as_ref(), HOUR, &three(5, [&[], &[], &[]])).await;
    declare(store.as_ref(), &paths).await;

    let absent = compat_config(store.clone()).await;
    activate_rlog(store.as_ref(), 5).await;
    let at_five = compat_config(store.clone()).await;
    for (case, config) in [("no sys/compat", absent), ("active at 5", at_five)] {
        for dry_run in [false, true] {
            let counting = CountingStore::new(store.clone());
            let failure = try_job(&counting, &config, 0, dry_run)
                .await
                .expect_err("refused");
            assert!(
                matches!(
                    &*failure.error,
                    MaintainError::CompatRefused {
                        family,
                        refusal: CompatRunRefusal::TargetNotActive { target: 6, active: 5 },
                        ..
                    } if family == "rlog"
                ),
                "{case}: {failure:?}"
            );
            assert_eq!(failure.stopped_at, None);
            assert_wrote_nothing(&counting);
            assert_eq!(counting.gets_matching(""), BTreeMap::new(), "{case}");
            assert_eq!(counting.lists_matching(""), BTreeMap::new(), "{case}");
        }
    }

    let counting = CountingStore::new(store.clone());
    let failure = try_job(&counting, &CompactorConfig::default(), 0, false)
        .await
        .expect_err("refused");
    assert!(
        matches!(*failure.error, MaintainError::BodyPathsWithoutCompatPolicy),
        "{failure:?}"
    );
    assert_eq!(counting.gets_matching(""), BTreeMap::new());
    assert_eq!(counting.lists_matching(""), BTreeMap::new());
}

#[tokio::test]
async fn a_tenant_that_declares_no_path_gets_an_empty_report_and_no_listing() {
    let (store, config) = store_with(&three(5, [&[], &[], &[]]), &[]).await;
    for declared_record in [true, false] {
        if !declared_record {
            store
                .delete(&ravel_catalog::config_key(&tenant_hash()))
                .await
                .expect("delete the config");
        }
        let counting = CountingStore::new(store.clone());
        assert_eq!(job(&counting, &config).await, BodyPathsReport::default());
        assert_eq!(counting.lists_matching(""), BTreeMap::new());
        assert_wrote_nothing(&counting);
    }
}

/// A declaration the job cannot read is not an empty one.
#[tokio::test]
async fn an_unreadable_declaration_is_an_error_before_any_listing() {
    let (store, config) = store_with(&three(5, [&[], &[], &[]]), &user_and_ok()).await;
    let key = ravel_catalog::config_key(&tenant_hash());
    let run = async |store: Arc<dyn ObjectStoreBackend>| {
        let counting = CountingStore::new(store);
        let failure = try_job(&counting, &config, 0, false)
            .await
            .expect_err("an error");
        assert_eq!(counting.lists_matching(""), BTreeMap::new());
        assert_wrote_nothing(&counting);
        assert_eq!(*failure.report, BodyPathsReport::default());
        failure.error
    };

    let plan = FaultPlan::empty()
        .with_rule(Rule::new(Op::Get, ScriptedFault::Timeout).with_key_contains(key.as_str()));
    let faulty = Arc::new(FaultStore::new(store.clone(), plan));
    let error = run(faulty.clone()).await;
    assert!(
        matches!(*error, MaintainError::TenantConfigRead { .. }),
        "{error:?}"
    );
    assert_eq!(faulty.fault_count(Op::Get, FaultKind::Timeout), 1);

    store
        .put(&key, Bytes::from_static(b"\xff"), PutOptions::default())
        .await
        .expect("put");
    let error = run(store.clone()).await;
    assert!(
        matches!(*error, MaintainError::TenantConfigRead { .. }),
        "{error:?}"
    );

    declare_raw(
        store.as_ref(),
        vec![sysproto::BodyPathColumn {
            path: vec!["id".into()],
            r#type: 77,
            name: "id".into(),
        }],
    )
    .await;
    let error = run(store.clone()).await;
    assert!(
        matches!(*error, MaintainError::BodyPathDeclaration { .. }),
        "{error:?}"
    );
}

/// Runs the job over `store`, which must leave every object as it is, and
/// returns what it skipped.
async fn skips(store: &Arc<MemoryStore>, config: &CompactorConfig) -> Vec<BodyPathsSkip> {
    let before = snapshot(store.as_ref()).await;
    let counting = CountingStore::new(store.clone());
    let report = job(&counting, config).await;
    assert_eq!(report.rewrites, []);
    assert_eq!(report.buckets_up_to_date, 0);
    assert_eq!(report.at_column_cap, []);
    assert_wrote_nothing(&counting);
    assert_eq!(snapshot(store.as_ref()).await, before);
    // A dry run names the same buckets.
    let dry = try_job(store.as_ref(), config, 0, true).await.expect("dry");
    assert_eq!(dry.skipped, report.skipped);
    report.skipped
}

#[tokio::test]
async fn a_tombstoned_bucket_is_skipped_unread() {
    let (store, config) = store_with(&three(5, [&[], &[], &[]]), &user_and_ok()).await;
    let b = logs_bucket();
    let tombstone = RetentionTombstone {
        format_version: 1,
        tenant_hash: b.tenant_hash.0.to_vec(),
        signal: ravel_commit::signal::to_proto(Signal::Logs) as i32,
        shard: SHARD,
        ingest_hour_bucket: HOUR,
        retired_at_ns: sealed_now_ns(),
        retention_window_ns: 1,
        record_count_observed: 3,
    };
    put_all(
        store.as_ref(),
        &[(
            keys::retention_tombstone_key_for(&tombstone).expect("key"),
            Bytes::from(tombstone.encode_to_vec()),
        )],
    )
    .await;
    assert_eq!(
        skips(&store, &config).await,
        [skip(None, BodyPathsSkipReason::Tombstone)]
    );
}

#[tokio::test]
async fn a_bucket_with_a_rewrite_record_is_skipped() {
    let mut inputs = three(5, [&[], &[], &[]]);
    for r in &mut inputs[0].records {
        r.attrs = vec![("subject".into(), ravel_logseg::AttrValue::Str("bob".into()))];
    }
    let (store, config) = store_with(&inputs, &user_and_ok()).await;
    let request_id = Uuid::from_u128(0x5762);
    let request = PendingErasureRequest {
        request_key: keys::erasure_request_key(&tenant_hash(), Signal::Logs, request_id)
            .expect("request key"),
        request: ErasureRequest {
            format_version: 1,
            tenant_hash: tenant_hash().0.to_vec(),
            signal: ravel_commit::signal::to_proto(Signal::Logs) as i32,
            request_id: request_id.to_string(),
            predicate: vec![ErasurePredicateMatcher {
                key: "subject".to_string(),
                value: "bob".to_string(),
            }],
            ..Default::default()
        },
    };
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
    let (_, rewrites) = record_keys(store.as_ref(), HOUR).await;
    let raw = get_full(store.as_ref(), &rewrites[0]).await;
    let parts = RewriteRecord::decode(raw).expect("record").parts.len() as u64;
    assert_eq!((rewrites.len(), parts), (1, 1));
    assert_eq!(
        skips(&store, &config).await,
        [skip(Some(1), BodyPathsSkipReason::RewriteRecord)]
    );
}

fn rows(writer: u64) -> Input {
    input(
        writer,
        6,
        &[],
        &[(1_000 + writer as i64, r#"{"user":{"id":1}}"#)],
    )
}

#[tokio::test]
async fn a_contested_overlap_is_skipped() {
    let inputs: Vec<Input> = (1..=3).map(rows).collect();
    let (store, config) = store_with(&inputs, &user_and_ok()).await;
    put_all(store.as_ref(), &compacted_elsewhere(&inputs[..2]).await).await;
    put_all(store.as_ref(), &compacted_elsewhere(&inputs[1..]).await).await;
    assert_eq!(record_keys(store.as_ref(), HOUR).await.0.len(), 2);
    // The winner's part, and the input only the loser names.
    assert_eq!(
        skips(&store, &config).await,
        [skip(
            Some(2),
            BodyPathsSkipReason::ContestedOverlap {
                largest_component: 2
            }
        )]
    );
}

#[tokio::test]
async fn two_compaction_records_are_skipped() {
    let inputs: Vec<Input> = (1..=4).map(rows).collect();
    let (store, config) = store_with(&inputs, &user_and_ok()).await;
    put_all(store.as_ref(), &compacted_elsewhere(&inputs[..2]).await).await;
    put_all(store.as_ref(), &compacted_elsewhere(&inputs[2..]).await).await;
    assert_eq!(
        skips(&store, &config).await,
        [skip(
            Some(2),
            BodyPathsSkipReason::MultipleRecords { records: 2 }
        )]
    );
}

/// Uncompacted or compacted: a re-encode does not check the seal itself.
#[tokio::test]
async fn a_bucket_that_is_not_sealed_is_skipped() {
    let store = Arc::new(MemoryStore::new());
    let hour = HOUR + 2;
    seed(store.as_ref(), hour, &three(5, [&[], &[], &[]])).await;
    activate_rlog(store.as_ref(), 6).await;
    declare(store.as_ref(), &user_and_ok()).await;
    let config = compat_config(store.clone()).await;
    assert_eq!(
        skips(&store, &config).await,
        [BodyPathsSkip {
            ingest_hour: hour,
            ..skip(Some(3), BodyPathsSkipReason::NotSealed)
        }]
    );

    let later = FixedClock::new(sealed_now_ns() + 3 * 3_600_000_000_000);
    let bucket = Bucket::new(tenant_hash(), Signal::Logs, SHARD, hour);
    compact_bucket(store.as_ref(), &later, &config, &bucket)
        .await
        .expect("compact");
    let config = CompactorConfig {
        reencode_writer_enabled: true,
        ..config
    };
    assert_eq!(
        skips(&store, &config).await,
        [BodyPathsSkip {
            ingest_hour: hour,
            ..skip(Some(1), BodyPathsSkipReason::NotSealed)
        }]
    );
}

/// Raw records a compaction record does not cover stay raw, and do not stop
/// the re-encode of the record's own parts.
#[tokio::test]
async fn a_raw_record_beside_a_compaction_record_is_named() {
    let inputs: Vec<Input> = (1..=3).map(rows).collect();
    let paths = user_and_ok();
    let (store, config) = store_with(&inputs, &paths).await;
    put_all(store.as_ref(), &compacted_elsewhere(&inputs[..2]).await).await;
    let raw = || skip(Some(1), BodyPathsSkipReason::RawBesideCompaction);

    let report = job(store.as_ref(), &config).await;
    assert_eq!(report.skipped, [raw()]);
    assert_eq!(report.rewrites, [rewrite(MigrationPath::Reencode, 1, 1, 2)]);
    let part = served_part(store.as_ref()).await;
    assert_eq!(part.footer.body_paths, listed(&paths));

    assert_eq!(skips(&store, &config).await, [raw()]);
}

/// A late commit record is left out of the rewrite and named, and the on-time
/// ones are rewritten.
#[tokio::test]
async fn a_late_commit_record_is_named_and_the_others_are_rewritten() {
    let store = Arc::new(MemoryStore::new());
    let inputs: Vec<Input> = (1..=3).map(rows).collect();
    let cutoff = logs_bucket().late_commit_cutoff_ns(&CompactorConfig::default());
    let ms = |ns: i64| u64::try_from(ns / 1_000_000).expect("positive");
    store.set_clock_ms(ms(cutoff - NS_PER_HOUR / 60));
    seed(store.as_ref(), HOUR, &inputs[..2]).await;
    store.set_clock_ms(ms(cutoff + NS_PER_HOUR / 60));
    seed(store.as_ref(), HOUR, &inputs[2..]).await;
    store.set_clock_ms(ms(sealed_now_ns()));
    activate_rlog(store.as_ref(), 6).await;
    declare(store.as_ref(), &user_and_ok()).await;
    let config = CompactorConfig {
        late_commit_fence: LateCommitFence::Enforce,
        ..compat_config(store.clone()).await
    };
    let late = || skip(Some(1), BodyPathsSkipReason::LateCommitRecords);

    let report = job(store.as_ref(), &config).await;
    assert_eq!(
        report.rewrites,
        [rewrite(MigrationPath::L0Migration, 2, 2, 2)]
    );
    assert_eq!(report.skipped, [late()]);
    assert_eq!(served_part(store.as_ref()).await.bodies().len(), 2);

    assert_eq!(skips(&store, &config).await, [late()]);
}

/// The parts of a compaction record need the re-encode switch, which the job
/// does not turn on.
#[tokio::test]
async fn compacted_parts_need_the_reencode_switch() {
    let paths = user_and_ok();
    let (store, on) = store_with(&three(6, [&[], &[], &[]]), &paths).await;
    compact(store.as_ref(), &on).await;
    let off = CompactorConfig {
        reencode_writer_enabled: false,
        ..on.clone()
    };
    assert_eq!(
        skips(&store, &off).await,
        [skip(Some(1), BodyPathsSkipReason::ReencodeOff)]
    );

    let report = job(store.as_ref(), &on).await;
    assert_eq!(report.skipped, []);
    assert_eq!(report.rewrites, [rewrite(MigrationPath::Reencode, 1, 1, 3)]);
    let part = served_part(store.as_ref()).await;
    assert_eq!(part.footer.body_paths, listed(&paths));
    assert_eq!(part.values(&paths[0]), user_ids());
    assert_eq!(part.values(&paths[1]), oks());
    assert_eq!(record_keys(store.as_ref(), HOUR).await.0.len(), 2);

    let counting = CountingStore::new(store.clone());
    let second = job(&counting, &on).await;
    assert_eq!((second.buckets_up_to_date, second.rewrites), (1, vec![]));
    // Both records are read, and only the newer one's part.
    assert_eq!(second.requests.record_reads, 2);
    assert_eq!(second.requests.footer_reads, 1);
    assert_wrote_nothing(&counting);
}

/// `n` integer paths whose encoded order is their own.
fn numbered(prefix: &str, n: usize) -> Vec<BodyPathColumn> {
    (0..n)
        .map(|i| path(&[&format!("{prefix}{i:04}")], BodyPathType::I64))
        .collect()
}

/// A declaration one path longer than an object has columns: the last one gets
/// none, and its absence does not select the object again.
#[tokio::test]
async fn an_object_at_the_column_cap_is_reported_and_not_selected_again() {
    let cap = RlogConfig::default().max_dynamic_columns;
    let paths = numbered("p", cap + 1);
    let body = format!(r#"{{"p0000":1,"p{:04}":2,"p{cap:04}":3}}"#, cap - 1);
    let (store, config) = store_with(&[input(1, 6, &[], &[(1_000, &body)])], &paths).await;

    let report = job(store.as_ref(), &config).await;
    assert_eq!(
        report.rewrites,
        [rewrite(MigrationPath::L0Migration, 1, 1, 1)]
    );
    let part = served_part(store.as_ref()).await;
    assert_eq!(part.footer.body_paths, listed(&paths[..cap]));
    assert_eq!(
        part.values(&paths[cap - 1]),
        BTreeMap::from([(1_000, int(2))])
    );

    let counting = CountingStore::new(store.clone());
    let report = job(&counting, &config).await;
    assert_eq!(
        report.at_column_cap,
        [BodyPathsAtCap {
            shard: SHARD,
            ingest_hour: HOUR,
            objects: 1
        }]
    );
    assert_eq!(report.rewrites, []);
    assert_eq!(report.skipped, []);
    assert_eq!(report.buckets_up_to_date, 0);
    assert_wrote_nothing(&counting);
}

/// The inputs list as many paths as an object has columns, and the declared one
/// encodes after them all (`6:` after `5:`): it gets a column and the last inherited path loses
/// its own.
#[tokio::test]
async fn a_declared_path_takes_its_column_before_an_inherited_one() {
    let cap = RlogConfig::default().max_dynamic_columns;
    let inherited = numbered("a", cap);
    let declared = [path(&["zzzzzz"], BodyPathType::I64)];
    let body = r#"{"a0000":1,"zzzzzz":5}"#;
    let (store, config) = store_with(&[input(1, 6, &inherited, &[(1_000, body)])], &declared).await;

    let report = job(store.as_ref(), &config).await;
    assert_eq!(report.rewrites.len(), 1);
    let part = served_part(store.as_ref()).await;
    let want: Vec<BodyPathColumn> = declared
        .iter()
        .chain(&inherited[..cap - 1])
        .cloned()
        .collect();
    assert_eq!(part.footer.body_paths, listed(&want));
    assert_eq!(part.values(&declared[0]), BTreeMap::from([(1_000, int(5))]));
    assert_eq!(job(store.as_ref(), &config).await.buckets_up_to_date, 1);
}

/// A path stored under another type is not the declared pair. The output lists
/// both.
#[tokio::test]
async fn a_path_declared_with_another_type_adds_a_second_entry() {
    let text = path(&["id"], BodyPathType::Str);
    let number = path(&["id"], BodyPathType::I64);
    let (store, config) = store_with(
        &[input(
            1,
            6,
            std::slice::from_ref(&text),
            &[(1_000, r#"{"id":"x"}"#), (1_001, r#"{"id":4}"#)],
        )],
        std::slice::from_ref(&number),
    )
    .await;
    let report = job(store.as_ref(), &config).await;
    assert_eq!(
        report.rewrites,
        [rewrite(MigrationPath::L0Migration, 1, 1, 1)]
    );
    let part = served_part(store.as_ref()).await;
    assert_eq!(
        part.footer.body_paths,
        listed(&[number.clone(), text.clone()])
    );
    let x = Some(ColumnValue::Str(b"x".to_vec()));
    assert_eq!(
        part.values(&text),
        BTreeMap::from([(1_000, x), (1_001, None)])
    );
    assert_eq!(
        part.values(&number),
        BTreeMap::from([(1_000, None), (1_001, int(4))])
    );
    assert_eq!(job(store.as_ref(), &config).await.buckets_up_to_date, 1);
}

/// The job adds no POSTINGS for a path no input indexes, and keeps those an
/// input has.
#[tokio::test]
async fn a_path_no_input_indexes_gets_no_postings() {
    let kept = path(&["a"], BodyPathType::Str);
    let added = path(&["b"], BodyPathType::Str);
    let indexed = BodyPathColumn {
        postings: true,
        ..kept.clone()
    };
    let (store, config) = store_with(
        &[input(1, 6, &[indexed], &[(1_000, r#"{"a":"x","b":"y"}"#)])],
        &[kept.clone(), added.clone()],
    )
    .await;
    assert_eq!(job(store.as_ref(), &config).await.rewrites.len(), 1);
    let part = served_part(store.as_ref()).await;
    assert!(part.is_indexed(&kept));
    assert!(!part.is_indexed(&added));
}

/// The declaration reaches no other rewrite: a compaction of the same inputs
/// publishes the same keys and bytes whether the store holds one or not.
#[tokio::test]
async fn a_compaction_is_the_same_with_and_without_a_declaration_in_the_store() {
    let paths = user_and_ok();
    let inputs = three(6, [&paths[..1], &[], &[]]);
    let mut outputs = Vec::new();
    for declared in [&paths[..], &[]] {
        let (store, config) = store_with(&inputs, declared).await;
        compact(store.as_ref(), &config).await;
        let part = served_part(store.as_ref()).await;
        assert_eq!(part.footer.body_paths, listed(&paths[..1]));
        let mut all = snapshot(store.as_ref()).await;
        all.remove(&ravel_catalog::config_key(&tenant_hash()));
        outputs.push(all);
    }
    assert!(outputs[0] == outputs[1]);
}

/// The budget counts the records of the buckets the run rewrote. The next run
/// starts from the first bucket, and a finished one spends nothing.
#[tokio::test]
async fn a_budget_stop_is_reported_and_the_next_run_finishes() {
    let paths = user_and_ok();
    let (store, config) = store_with(&three(5, [&[], &[], &[]]), &paths).await;
    seed(store.as_ref(), HOUR - 1, &three(5, [&[], &[], &[]])[..2]).await;

    let first = try_job(store.as_ref(), &config, 2, false)
        .await
        .expect("first");
    assert!(first.budget_exhausted);
    assert_eq!(first.buckets_examined, 1);
    assert_eq!(
        first.rewrites,
        [BodyPathsRewrite {
            ingest_hour: HOUR - 1,
            ..rewrite(MigrationPath::L0Migration, 2, 2, 2)
        }]
    );
    assert_eq!(record_keys(store.as_ref(), HOUR).await.0.len(), 0);
    // The job writes no cursor.
    assert!(
        !snapshot(store.as_ref())
            .await
            .keys()
            .any(|k| k.contains("cursor"))
    );

    let second = try_job(store.as_ref(), &config, 4, false)
        .await
        .expect("second");
    assert!(!second.budget_exhausted);
    assert_eq!((second.buckets_examined, second.buckets_up_to_date), (2, 1));
    assert_eq!(
        second.rewrites,
        [rewrite(MigrationPath::L0Migration, 3, 3, 3)]
    );
    assert_eq!(job(store.as_ref(), &config).await.buckets_up_to_date, 2);
}

/// A dry run reports what the next run does, with no part count, and writes
/// nothing.
#[tokio::test]
async fn a_dry_run_reports_the_rewrites_and_writes_nothing() {
    let paths = user_and_ok();
    let (store, config) = store_with(&three(5, [&[], &[], &[]]), &paths).await;
    compact(store.as_ref(), &config).await;
    seed(store.as_ref(), HOUR - 1, &three(5, [&[], &[], &[]])[..2]).await;
    let before = snapshot(store.as_ref()).await;

    let counting = CountingStore::new(store.clone());
    let dry = try_job(&counting, &config, 0, true).await.expect("dry run");
    assert_wrote_nothing(&counting);
    assert_eq!(snapshot(store.as_ref()).await, before);
    assert!(dry.dry_run);
    assert_eq!(
        dry.rewrites,
        [
            BodyPathsRewrite {
                ingest_hour: HOUR - 1,
                parts: None,
                ..rewrite(MigrationPath::L0Migration, 2, 2, 2)
            },
            BodyPathsRewrite {
                parts: None,
                ..rewrite(MigrationPath::Reencode, 1, 1, 3)
            },
        ]
    );
    let capped = try_job(&counting, &config, 1, true).await.expect("dry run");
    assert!(capped.budget_exhausted);
    assert_eq!(capped.rewrites, dry.rewrites[..1]);

    let real = job(store.as_ref(), &config).await;
    assert_eq!(
        real,
        BodyPathsReport {
            dry_run: false,
            rewrites: dry
                .rewrites
                .iter()
                .map(|r| BodyPathsRewrite {
                    parts: Some(1),
                    ..r.clone()
                })
                .collect(),
            ..dry
        }
    );
}

/// A [`ClaimSleeper`] that returns at once.
struct NoWait;

impl ClaimSleeper for NoWait {
    fn sleep(&self, _duration: Duration) -> futures::future::BoxFuture<'static, ()> {
        Box::pin(std::future::ready(()))
    }
}

fn participant(process: u128) -> ClaimParticipant {
    ClaimParticipant::new(
        Uuid::from_u128(process),
        Arc::new(clock()) as Arc<dyn Clock>,
    )
    .with_sleeper(Arc::new(NoWait))
}

#[tokio::test]
async fn a_claim_held_by_another_process_is_reported_and_nothing_is_written() {
    const LEASE: Duration = Duration::from_secs(3);
    let (store, config) = store_with(&three(5, [&[], &[], &[]]), &user_and_ok()).await;
    store.set_clock_ms(u64::try_from(sealed_now_ns() / 1_000_000).expect("positive"));
    let holder = ClaimGuard::new(
        &logs_bucket(),
        &participant(1),
        ClaimConfig {
            lease_duration: LEASE,
            ..ClaimConfig::default()
        },
        None,
    );
    assert!(matches!(
        holder.acquire(store.as_ref()).await.expect("acquire"),
        Acquire::Acquired
    ));
    let config = CompactorConfig {
        coordination: Coordination::On,
        claim_lease_duration: LEASE,
        claim_participant: Some(participant(2)),
        ..config
    };
    let before = snapshot(store.as_ref()).await;
    let report = job(store.as_ref(), &config).await;
    assert_eq!(report.rewrites, []);
    assert_eq!(
        report.skipped,
        [skip(
            Some(3),
            BodyPathsSkipReason::Claim {
                reason: ClaimSkipReason::HeldByAnother
            }
        )]
    );
    assert_eq!(snapshot(store.as_ref()).await, before);
}

/// A footer that was not read fails the run: its bucket is neither up to date
/// nor rewritten, and the one before it stays as the run left it.
#[tokio::test]
async fn a_failed_footer_read_is_an_error_and_not_a_finished_bucket() {
    let paths = user_and_ok();
    let inputs = three(6, [&paths, &paths, &paths]);
    let (store, config) = store_with(&inputs, &paths).await;
    seed(store.as_ref(), HOUR - 1, &inputs[..1]).await;
    let faulty = FaultStore::new(
        store.clone(),
        FaultPlan::empty().with_rule(
            Rule::new(Op::Get, ScriptedFault::Timeout)
                .with_key_contains("/l0/")
                .with_occurrence(Occurrence::Nth(3)),
        ),
    );
    let counting = CountingStore::new(faulty);
    let failure = try_job(&counting, &config, 0, false)
        .await
        .expect_err("the third footer read failed");
    assert_eq!(counting.inner.fault_count(Op::Get, FaultKind::Timeout), 1);
    assert!(
        matches!(*failure.error, MaintainError::Store(StoreError::Timeout)),
        "{failure:?}"
    );
    assert_eq!(failure.stopped_at, Some((SHARD, HOUR)));
    assert_eq!(failure.report.buckets_examined, 2);
    assert_eq!(failure.report.buckets_up_to_date, 1);
    assert_eq!(failure.report.skipped, []);
    assert_wrote_nothing(&counting);
}

/// The report of a run that a record read ended counts the record reads of the
/// bucket it stopped at, and no footer of it.
#[tokio::test]
async fn a_failed_record_read_ends_the_run_and_its_requests_are_counted() {
    let paths = user_and_ok();
    let inputs = three(6, [&paths, &paths, &paths]);
    let (store, config) = store_with(&inputs, &paths).await;
    seed(store.as_ref(), HOUR - 1, &inputs[..1]).await;
    let records =
        keys::commit_shard_hour_prefix(&tenant_hash(), Signal::Logs, SHARD, HOUR).expect("prefix");
    let faulty = FaultStore::new(
        store.clone(),
        FaultPlan::empty().with_rule(
            Rule::new(Op::Get, ScriptedFault::Timeout)
                .with_key_contains(records)
                .with_occurrence(Occurrence::Nth(2)),
        ),
    );
    let counting = CountingStore::new(faulty);
    let failure = try_job(&counting, &config, 0, false)
        .await
        .expect_err("the second record read of the last bucket failed");
    assert_eq!(counting.inner.fault_count(Op::Get, FaultKind::Timeout), 1);
    assert_eq!(failure.stopped_at, Some((SHARD, HOUR)));
    assert_eq!(failure.report.buckets_up_to_date, 1);
    assert_eq!(failure.report.requests.record_reads, 1 + 3);
    assert_eq!(failure.report.requests.footer_reads, 1);
    assert_wrote_nothing(&counting);
}

/// An object this build cannot read holds its bucket, and the run goes on.
#[tokio::test]
async fn an_undecodable_object_holds_its_bucket_and_the_run_goes_on() {
    let paths = user_and_ok();
    let (store, config) = store_with(&three(5, [&[], &[], &[]]), &paths).await;
    seed(store.as_ref(), HOUR - 1, &three(5, [&[], &[], &[]])[..1]).await;
    let prefix = keys::commit_shard_hour_prefix(&tenant_hash(), Signal::Logs, SHARD, HOUR - 1)
        .expect("prefix");
    let commit = list_all(store.as_ref(), &prefix).await.expect("list");
    splice_input(store.as_ref(), &commit[0].key, |bytes| {
        let mut out = bytes.to_vec();
        out.truncate(bytes.len() - 4);
        out
    })
    .await;

    let report = job(store.as_ref(), &config).await;
    assert!(report.has_held_buckets());
    let [held] = &report.skipped[..] else {
        panic!("{:?}", report.skipped);
    };
    assert_eq!((held.ingest_hour, held.lacking), (HOUR - 1, None));
    assert!(
        matches!(
            held.reason,
            BodyPathsSkipReason::Held(MigrateHoldReason::CorruptInput { .. })
        ),
        "{held:?}"
    );
    assert_eq!(
        report.rewrites,
        [rewrite(MigrationPath::L0Migration, 3, 3, 3)]
    );
}

/// An input the writer refuses is named, and the run goes on.
#[tokio::test]
async fn an_unwritable_input_is_named() {
    let (store, config) = store_with(&[], &user_and_ok()).await;
    let mut record = log_record(0, 1_000, r#"{"ok":true}"#);
    record.stream_attrs = vec![0xff];
    let object_key = seed_rlog_input_unchecked(
        store.as_ref(),
        Uuid::from_u128(1),
        10,
        1,
        std::slice::from_ref(&record),
    )
    .await;
    let report = job(store.as_ref(), &config).await;
    assert!(report.has_held_buckets());
    let [named] = &report.skipped[..] else {
        panic!("{:?}", report.skipped);
    };
    assert!(
        matches!(&named.reason, BodyPathsSkipReason::UnwritableInput { .. }),
        "{named:?} {object_key:?}"
    );
    assert_eq!(report.rewrites, []);
}

/// The request an [`Interposed`] store lands the other process's objects before.
#[derive(Clone, Copy, PartialEq)]
enum Before {
    RecordPut,
    SecondBucketList,
}

/// Stores `winner`, another process's record and parts, just before the first
/// request `before` names.
struct Interposed {
    inner: Arc<MemoryStore>,
    before: Before,
    winner: Mutex<Vec<(String, Bytes)>>,
    fired: AtomicBool,
    bucket_lists: AtomicU64,
}

impl Interposed {
    fn new(inner: Arc<MemoryStore>, before: Before, winner: &[(String, Bytes)]) -> Self {
        Interposed {
            inner,
            before,
            winner: Mutex::new(winner.to_vec()),
            fired: AtomicBool::new(false),
            bucket_lists: AtomicU64::new(0),
        }
    }

    async fn land(&self) {
        let winner = std::mem::take(&mut *self.winner.lock().unwrap());
        if !winner.is_empty() {
            put_all(self.inner.as_ref(), &winner).await;
            self.fired.store(true, Ordering::Relaxed);
        }
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for Interposed {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<ravel_object_store::PutOutcome, StoreError> {
        let entry = keys::partition_bucket_entry(key);
        if self.before == Before::RecordPut && matches!(entry, Ok(BucketEntry::CompactionRecord(_)))
        {
            self.land().await;
        }
        self.inner.put(key, data, opts).await
    }
    async fn get(
        &self,
        key: &str,
        range: ravel_object_store::GetRange,
    ) -> Result<ravel_object_store::GetOutcome, StoreError> {
        self.inner.get(key, range).await
    }
    async fn head(&self, key: &str) -> Result<ravel_object_store::ObjectMeta, StoreError> {
        self.inner.head(key).await
    }
    async fn list(
        &self,
        prefix: &str,
        page: Option<ravel_object_store::PageToken>,
    ) -> Result<ravel_object_store::ListPage, StoreError> {
        if self.before == Before::SecondBucketList
            && self.bucket_lists.fetch_add(1, Ordering::Relaxed) == 1
        {
            self.land().await;
        }
        self.inner.list(prefix, page).await
    }
    async fn list_delimited(
        &self,
        prefix: &str,
    ) -> Result<ravel_object_store::DelimitedList, StoreError> {
        self.inner.list_delimited(prefix).await
    }
    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }
    fn capabilities(&self) -> ravel_object_store::Capabilities {
        self.inner.capabilities()
    }
}

/// A compaction of the same inputs has the same record key. One that lands
/// between the job's last listing and its record PUT stays the bucket's record,
/// whose parts lack the paths: the job does not call the bucket done, and the
/// next run re-encodes those parts.
#[tokio::test]
async fn a_compaction_that_wins_the_record_key_is_not_reported_as_done() {
    let paths = user_and_ok();
    let inputs = three(6, [&[], &[], &[]]);
    let (store, config) = store_with(&inputs, &paths).await;
    let winner = compacted_elsewhere(&inputs).await;
    let interposed = Interposed::new(store.clone(), Before::RecordPut, &winner);
    let report = job(&interposed, &config).await;
    assert!(interposed.fired.load(Ordering::Relaxed));
    assert_eq!(report.rewrites, []);
    assert_eq!(
        report.skipped,
        [skip(Some(3), BodyPathsSkipReason::ConvergedOnAnotherRecord)]
    );
    for (key, bytes) in &winner {
        assert_eq!(&get_full(store.as_ref(), key).await, bytes, "{key}");
    }
    assert_eq!(served_part(store.as_ref()).await.footer.body_paths, []);

    let report = job(store.as_ref(), &config).await;
    assert_eq!(report.rewrites, [rewrite(MigrationPath::Reencode, 1, 1, 3)]);
    let part = served_part(store.as_ref()).await;
    assert_eq!(part.footer.body_paths, listed(&paths));
    assert_eq!(part.values(&paths[0]), user_ids());
}

/// A re-encode takes the record whose parts the job read, not one that replaced
/// it since.
#[tokio::test]
async fn a_record_that_replaced_the_one_read_is_left_for_the_next_run() {
    let paths = user_and_ok();
    let (store, config) = store_with(&three(6, [&[], &[], &[]]), &paths).await;
    compact(store.as_ref(), &config).await;

    // Another process re-encodes the bucket with the first path alone.
    let other = Arc::new(MemoryStore::new());
    let before = snapshot(store.as_ref()).await;
    let objects: Vec<_> = before.clone().into_iter().collect();
    put_all(other.as_ref(), &objects).await;
    declare(other.as_ref(), &paths[..1]).await;
    assert_eq!(job(other.as_ref(), &config).await.rewrites.len(), 1);
    let replacement: Vec<(String, Bytes)> = snapshot(other.as_ref())
        .await
        .into_iter()
        .filter(|(key, _)| !before.contains_key(key))
        .collect();

    let interposed = Interposed::new(store.clone(), Before::SecondBucketList, &replacement);
    let counting = CountingStore::new(interposed);
    let report = job(&counting, &config).await;
    assert!(counting.inner.fired.load(Ordering::Relaxed));
    assert_eq!(report.rewrites, []);
    assert_eq!(
        report.skipped,
        [skip(Some(1), BodyPathsSkipReason::RecordSetChanged)]
    );
    assert_wrote_nothing(&counting);

    assert_eq!(job(store.as_ref(), &config).await.rewrites.len(), 1);
    let part = served_part(store.as_ref()).await;
    assert_eq!(part.footer.body_paths, listed(&paths));
}

/// Nine hundred rows of twenty integer paths, in three objects listing `paths`.
fn wide(paths: &[BodyPathColumn]) -> Vec<Input> {
    (1..=3u64)
        .map(|writer| {
            let rows: Vec<(i64, String)> = (0..300i64)
                .map(|n| {
                    let ts = 10_000 * writer as i64 + n;
                    let fields: Vec<String> = (0..20)
                        .map(|f| format!(r#""w{f:04}":{}"#, ts + f))
                        .collect();
                    (ts, format!("{{{}}}", fields.join(",")))
                })
                .collect();
            let rows: Vec<(i64, &str)> = rows.iter().map(|(t, b)| (*t, b.as_str())).collect();
            input(writer, 6, paths, &rows)
        })
        .collect()
}

/// The merge charges the cells of a declared path against a part's memory
/// target as it does those of an inherited one: the job cuts the parts a
/// compaction of inputs that list the paths does, which are more than a
/// compaction without them cuts.
#[tokio::test]
async fn added_paths_are_charged_to_the_part_size() {
    let paths = numbered("w", 20);
    let small = |config: CompactorConfig| CompactorConfig {
        rlog_l1_part_memory_target_bytes: Some(512 << 10),
        rlog_max_l1_part_bytes: Some(512 << 10),
        ..config
    };
    let rows_per_part = |parts: Vec<Object>| -> Vec<usize> {
        parts.iter().map(|part| part.bodies().len()).collect()
    };

    let (store, config) = store_with(&wide(&[]), &paths).await;
    job(store.as_ref(), &small(config)).await;
    let job_parts = rows_per_part(served_parts(store.as_ref(), HOUR).await);

    let mut compacted = Vec::new();
    for listed in [&paths[..], &[]] {
        let (store, config) = store_with(&wide(listed), &[]).await;
        compact(store.as_ref(), &small(config)).await;
        compacted.push(rows_per_part(served_parts(store.as_ref(), HOUR).await));
    }
    assert_eq!(job_parts, compacted[0]);
    assert!(
        job_parts.len() > compacted[1].len(),
        "{} parts with the paths, {} without",
        job_parts.len(),
        compacted[1].len()
    );
}

/// The two-level route, whose scratch runs list no path, gives a declared path
/// its column and values too.
#[tokio::test]
async fn a_two_level_merge_fills_a_declared_path() {
    const INPUTS: i64 = 60;
    const STREAMS: i64 = 40;
    let paths = [
        path(&["ok"], BodyPathType::Bool),
        path(&["user", "id"], BodyPathType::I64),
    ];
    let inputs: Vec<Input> = (0..INPUTS)
        .map(|i| {
            // The inputs' timestamps interleave within every stream.
            let records = (0..STREAMS * 2)
                .map(|n| {
                    let ts = n * INPUTS + i;
                    let body = format!(r#"{{"user":{{"id":{ts}}},"ok":{}}}"#, ts % 2 == 0);
                    log_record((n % STREAMS) as u32, ts, &body)
                })
                .collect();
            Input {
                records,
                ..input(i as u64 + 1, 5, &[], &[])
            }
        })
        .collect();
    let (store, config) = store_with(&inputs, &paths).await;
    let scratch = tempfile::tempdir().expect("scratch");
    let ledger = ravel_maintain::RequestLedger::new();
    let config = CompactorConfig {
        rlog_l1_part_memory_target_bytes: Some(256 << 10),
        rlog_max_l1_part_bytes: Some(256 << 10),
        merge_resident_ceiling_bytes: Some(1536 << 10),
        geometry_floor_decoded_rows: 0,
        rlog_scatter_route: false,
        rlog_run_memory_target_bytes: 64 << 10,
        level1_workers: Some(2),
        scratch_dir: Some(scratch.path().join("runs")),
        request_ledger: Some(ledger.clone()),
        ..config
    };
    assert_eq!(job(store.as_ref(), &config).await.rewrites.len(), 1);
    assert!(ledger.report().level1_groups > 0, "{:?}", ledger.report());
    let mut rows = 0;
    for part in served_parts(store.as_ref(), HOUR).await {
        assert_eq!(part.footer.body_paths, listed(&paths));
        let oks = part.values(&paths[0]);
        for (ts, id) in part.values(&paths[1]) {
            assert_eq!(id, int(ts));
            assert_eq!(oks[&ts], boolean(ts % 2 == 0));
            rows += 1;
        }
    }
    assert_eq!(rows, INPUTS * STREAMS * 2);
}
