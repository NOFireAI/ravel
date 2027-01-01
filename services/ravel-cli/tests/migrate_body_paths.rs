//! `maintain migrate --body-paths` (ADR-5699 decision 7, issue #5762): the
//! function `main.rs` calls and the binary itself, over a store. What the job
//! rewrites and skips is pinned in ravel-maintain's `tests/body_paths_job.rs`.

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[allow(clippy::expect_used, dead_code)]
#[path = "../src/fake_s3.rs"]
mod fake_s3;

use std::collections::BTreeMap;
use std::process::{Command, Output};
use std::sync::Arc;

use bytes::Bytes;
use clap::Parser;
use ravel_catalog::compat::{
    COMPAT_FORMAT_VERSION, CompatKeys, FAMILY_COMPACTION_RECORD, FAMILY_RLOG, create_compat,
};
use ravel_catalog::{DeclaredBodyPath, DeclaredColumnType, StorageLayoutWrite};
use ravel_cli::maintain::{
    ClaimOptions, MigrateCompatRefused, MigrateSwitches, SignalArg, migrate, migrate_to,
};
use ravel_cli::migrate_body_paths::{BodyPathsCompatUnread, BodyPathsSwitch, BodyPathsSwitchError};
use ravel_cli::reencode_index::CountIndexSwitch;
use ravel_cli::store::{StoreArgs, StoreKind, StoreSelection, build_store};
use ravel_commit::keys;
use ravel_commit::record::{self, NewCommitRecord};
use ravel_logseg::body_path::encode_body_path;
use ravel_logseg::footer;
use ravel_logseg::record::ColumnValue;
use ravel_logseg::{
    AttrValue, BodyPathType, ColumnSelection, LogRecord, LogStreamId, ObjectIdentity, Predicate,
    RlogConfig, RlogReader, RlogWriter,
};
use ravel_object_store::fault::{FaultKind, FaultPlan, FaultStore, Op, Rule, ScriptedFault};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, list_all};
use ravel_proto::sys::v1 as sysproto;
use ravel_types::{Signal, TenantHash, TenantHashScheme, TenantId};
use uuid::Uuid;

const NS_PER_HOUR: i64 = 3_600_000_000_000;
const MEMORY: StoreSelection = StoreSelection::explicit(StoreKind::Memory);
const TENANT: &str = "migrate-body-paths";
const KEY: [u8; 32] = [0x5d; 32];
const HOUR: u32 = 100;
/// `rlog` and `compaction-record` as the job needs them.
const ACTIVE: &[(&str, u32)] = &[(FAMILY_RLOG, 6), (FAMILY_COMPACTION_RECORD, 2)];

fn compat_keys() -> CompatKeys {
    CompatKeys::from_file_keys(&[KEY]).expect("one key")
}

async fn compat(store: &dyn ObjectStoreBackend, families: &[(&str, u32)]) {
    let record = sysproto::CompatRecord {
        format_version: COMPAT_FORMAT_VERSION,
        compat_epoch: 1,
        families: families
            .iter()
            .map(|(family, version)| sysproto::CompatFamily {
                family: (*family).to_string(),
                active_write_version: *version,
                activated_epoch: 1,
                ..Default::default()
            })
            .collect(),
        max_publish_lifetime_ns: NS_PER_HOUR,
        ..Default::default()
    };
    create_compat(store, &compat_keys(), record)
        .await
        .expect("create sys/compat");
}

/// One RLOG 5 object of two rows in `hour`, written by `seq`: the first row's
/// body has an integer `user.id`, the second's is not JSON.
async fn seed_l0(store: &dyn ObjectStoreBackend, tenant: TenantHash, hour: u32, seq: u64) {
    let writer_id = Uuid::from_u128(u128::from(seq));
    let base = i64::from(hour) * NS_PER_HOUR + seq as i64 * 10;
    let mut writer = RlogWriter::new(
        RlogConfig::default(),
        ObjectIdentity {
            tenant_hash: tenant.0,
            shard: 0,
            writer_id: writer_id.into_bytes(),
            writer_epoch: 1,
            writer_seq: seq,
        },
    );
    for (ts_ns, body) in [
        (base, format!(r#"{{"user":{{"id":{seq}}}}}"#)),
        (base + 1, "not JSON".to_string()),
    ] {
        writer
            .push(LogRecord {
                stream_id: LogStreamId([1; 16]),
                stream_attrs: ravel_logseg::stream_attrs_bytes(
                    &[("service.name".into(), AttrValue::Str("svc".into()))],
                    "scope",
                    "1",
                    &[],
                ),
                ts_ns,
                observed_ts_ns: ts_ns,
                severity_num: 9,
                severity_text: "INFO".into(),
                body,
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: Vec::new(),
            })
            .expect("push");
    }
    let bytes = Bytes::from(writer.finish().expect("finish"));
    let content_hash = *blake3::hash(&bytes).as_bytes();
    let data_key = keys::data_key(&tenant, Signal::Logs, 0, writer_id, 1, seq, &content_hash)
        .expect("data key");
    let rec = record::build(NewCommitRecord {
        tenant_hash: tenant,
        signal: Signal::Logs,
        shard: 0,
        writer_id,
        writer_epoch: 1,
        writer_seq: seq,
        object_size: bytes.len() as u64,
        content_hash,
        sample_count: 2,
        series_count: 1,
        min_event_ts_ns: base,
        max_event_ts_ns: base + 1,
        min_ingest_ts_ns: base,
        max_ingest_ts_ns: base,
        segment_format_version: 5,
        created_unix_ns: base,
        ingest_hour_bucket: hour,
    })
    .expect("commit record");
    for (key, bytes) in [
        (data_key, bytes),
        (
            keys::commit_key_for_record(&rec).expect("commit key"),
            record::encode(&rec),
        ),
    ] {
        store
            .put(&key, bytes, PutOptions::default())
            .await
            .expect("put");
    }
}

async fn provision(store: &dyn ObjectStoreBackend, tenant: TenantHash) {
    ravel_catalog::validate_or_adopt(
        store,
        &tenant,
        Signal::Logs,
        1,
        0,
        ravel_catalog::AbsentPolicy::CreateFromConfig,
    )
    .await
    .expect("provision");
}

/// Declares `user.id` as an integer.
async fn declare(store: Arc<dyn ObjectStoreBackend>) {
    declare_path(store, "user.id", DeclaredColumnType::I64, 1).await;
}

/// Declares the keys of `dotted` through the command an operator runs.
async fn declare_path(
    store: Arc<dyn ObjectStoreBackend>,
    dotted: &str,
    ty: DeclaredColumnType,
    now_ns: i64,
) {
    ravel_cli::body_path::declare_to(
        store,
        TENANT,
        DeclaredBodyPath {
            path: dotted.split('.').map(str::to_string).collect(),
            ty,
            name: dotted.replace('.', "_"),
        },
        StorageLayoutWrite::ReadersRolledOut,
        now_ns,
        &mut Vec::new(),
    )
    .await
    .expect("declare");
}

fn tenant() -> TenantHash {
    TenantId::new(TENANT).hash()
}

/// Two RLOG 5 objects in each of `hours`, stamped inside their hour as the
/// late-commit fence needs, in a store whose clock then reads the wall clock.
async fn seeded(hours: &[u32], families: &[(&str, u32)]) -> Arc<MemoryStore> {
    let store = Arc::new(MemoryStore::new());
    provision(store.as_ref(), tenant()).await;
    for hour in hours {
        store.set_clock_ms(u64::from(*hour) * 3_600_000);
        for seq in [1, 2] {
            seed_l0(store.as_ref(), tenant(), *hour, seq).await;
        }
    }
    let wall_ms = ravel_cli::now_ns().expect("wall clock") / 1_000_000;
    store.set_clock_ms(u64::try_from(wall_ms).expect("positive"));
    compat(store.as_ref(), families).await;
    store
}

fn switches(dry_run: bool) -> MigrateSwitches {
    MigrateSwitches {
        dry_run,
        body_paths: Some(BodyPathsSwitch::new(compat_keys())),
        ..MigrateSwitches::default()
    }
}

async fn run(
    store: Arc<dyn ObjectStoreBackend>,
    budget: u64,
    switches: MigrateSwitches,
) -> (anyhow::Result<()>, String) {
    run_on(MEMORY, store, budget, switches, &ClaimOptions::fresh()).await
}

async fn run_on(
    selection: StoreSelection,
    store: Arc<dyn ObjectStoreBackend>,
    budget: u64,
    switches: MigrateSwitches,
    claims: &ClaimOptions,
) -> (anyhow::Result<()>, String) {
    let mut out = Vec::new();
    let result = migrate_to(
        &mut out,
        store,
        selection,
        TENANT,
        SignalArg::Logs,
        1,
        None,
        None,
        budget,
        switches,
        claims,
    )
    .await;
    (result, String::from_utf8(out).expect("utf-8"))
}

/// The report's lines from `tenant:` on, without the byte figure, which depends
/// on the encoder.
fn body(report: &str) -> Vec<&str> {
    report
        .lines()
        .skip_while(|l| !l.starts_with("tenant:"))
        .filter(|l| !l.starts_with("footer_get_bytes:"))
        .collect()
}

/// Each `hour`'s `user.id` column by timestamp, from the parts of its one
/// compaction record. Empty when it has no record.
async fn user_ids(
    store: &dyn ObjectStoreBackend,
    tenant: TenantHash,
    hour: u32,
) -> BTreeMap<i64, Option<ColumnValue>> {
    let prefix =
        keys::commit_shard_hour_prefix(&tenant, Signal::Logs, 0, hour).expect("bucket prefix");
    let mut out = BTreeMap::new();
    for meta in list_all(store, &prefix).await.expect("list") {
        let Ok(keys::BucketEntry::CompactionRecord(_)) = keys::partition_bucket_entry(&meta.key)
        else {
            continue;
        };
        let raw = store.get(&meta.key, GetRange::Full).await.expect("record");
        let rec = record::decode_compaction(&raw.data).expect("decode");
        for part in &rec.parts {
            let key = keys::reconstruct_l1_part_key(&rec, part).expect("part key");
            let bytes = store.get(&key, GetRange::Full).await.expect("part").data;
            let path = vec!["user".to_string(), "id".to_string()];
            let footer = footer::open(&bytes).expect("footer");
            assert_eq!(footer.version, 6);
            let listed: Vec<_> = footer
                .body_paths
                .iter()
                .map(|p| (encode_body_path(&p.path), p.ty))
                .collect();
            assert_eq!(listed, [(encode_body_path(&path), BodyPathType::I64)]);
            let config = RlogConfig::default();
            let reader = RlogReader::new(&bytes, &config).expect("reader");
            let columns =
                ColumnSelection::fixed_only().with_body_path(path.clone(), BodyPathType::I64);
            let mut scan = reader
                .scan_blocks(&Predicate::And(vec![]), &[], &columns)
                .expect("scan");
            while let Some(view) = scan.next_block_columnar(&bytes).expect("block") {
                let id = view
                    .resolve_body_path(&path, BodyPathType::I64)
                    .expect("a column")
                    .column_id;
                for i in 0..view.surviving_count() {
                    let value = view.i64_at(id, i).map(ColumnValue::I64);
                    out.insert(view.ts(i).expect("ts"), value);
                }
            }
        }
    }
    out
}

fn expected_user_ids(hour: u32) -> BTreeMap<i64, Option<ColumnValue>> {
    let base = i64::from(hour) * NS_PER_HOUR;
    BTreeMap::from([
        (base + 10, Some(ColumnValue::I64(1))),
        (base + 11, None),
        (base + 20, Some(ColumnValue::I64(2))),
        (base + 21, None),
    ])
}

/// `migrate`, the function `main.rs` calls, gives the stored objects the
/// declared path's values.
#[tokio::test]
async fn migrate_with_body_paths_backfills_the_bucket() {
    let store = seeded(&[HOUR], ACTIVE).await;
    declare(store.clone()).await;
    migrate(
        store.clone(),
        MEMORY,
        TENANT,
        SignalArg::Logs,
        1,
        None,
        None,
        0,
        switches(false),
        &ClaimOptions::fresh(),
    )
    .await
    .expect("migrate --body-paths");
    assert_eq!(
        user_ids(store.as_ref(), tenant(), HOUR).await,
        expected_user_ids(HOUR)
    );
}

#[tokio::test]
async fn the_report_names_the_rewrite_and_then_the_finished_bucket() {
    let store = seeded(&[HOUR], ACTIVE).await;
    declare(store.clone()).await;

    let (result, report) = run(store.clone(), 0, switches(false)).await;
    result.expect("first run");
    assert!(
        report.contains("dry_run: false\nreencode_compaction_parts: false\n"),
        "{report}"
    );
    let head = [
        "tenant: migrate-body-paths",
        "signal: Logs",
        "rlog_version: 6",
        "budget_records: 0",
        "body_paths_declared: 1",
        r#"body_path: type=i64 path=["user", "id"]"#,
        "buckets_examined: 1",
    ];
    let rewritten = [
        "buckets_up_to_date: 0",
        "buckets_rewritten: 1",
        "rewritten: shard=0 hour=100 path=l0_migration objects=2 lacking=2 records=2 parts=1",
        "buckets_at_column_cap: 0",
        "skipped_lines: 0",
        "shard_list_requests: 1",
        "bucket_list_requests: 1",
        "record_get_requests: 2",
        "footer_get_requests: 2",
        "walk_complete: true",
    ];
    assert_eq!(body(&report), [&head[..], &rewritten[..]].concat());

    let (result, report) = run(store.clone(), 0, switches(false)).await;
    result.expect("second run");
    let finished = [
        "buckets_up_to_date: 1",
        "buckets_rewritten: 0",
        "buckets_at_column_cap: 0",
        "skipped_lines: 0",
        "shard_list_requests: 1",
        "bucket_list_requests: 1",
        "record_get_requests: 1",
        "footer_get_requests: 1",
        "walk_complete: true",
    ];
    assert_eq!(body(&report), [&head[..], &finished[..]].concat());

    declare_path(store.clone(), "ok", DeclaredColumnType::Bool, 2).await;
    let reencode = MigrateSwitches {
        reencode_compaction_parts: true,
        ..switches(false)
    };
    // The first run's claim is completed, and stays until its lease ends.
    let claims = ClaimOptions::for_invocation(true);
    let (result, report) = run_on(MEMORY, store.clone(), 0, reencode.clone(), &claims).await;
    result.expect("re-encode");
    assert!(
        report.contains(
            "\nrewritten: shard=0 hour=100 path=reencode objects=1 lacking=1 records=2 parts=1\n"
        ),
        "{report}"
    );
    // The superseded record is still listed, so it is read too.
    let (result, report) = run(store, 0, reencode).await;
    result.expect("a run with nothing to do");
    for line in [
        "buckets_up_to_date: 1",
        "record_get_requests: 2",
        "footer_get_requests: 1",
    ] {
        assert!(body(&report).contains(&line), "{line} in {report}");
    }
}

/// A dry run names each bucket, and a budget stop says where the next run
/// starts. Neither this dry run nor its budgeted form writes.
#[tokio::test]
async fn a_dry_run_and_a_budget_stop_say_so() {
    let mem = seeded(&[HOUR, HOUR + 1], ACTIVE).await;
    declare(mem.clone()).await;
    let no_puts = FaultPlan::empty().with_rule(Rule::new(Op::Put, ScriptedFault::Timeout));
    let store = Arc::new(FaultStore::new(mem.clone(), no_puts));

    let (result, report) = run(store.clone(), 0, switches(true)).await;
    result.expect("dry run");
    let of = |report: &str, prefix: &str| -> Vec<String> {
        report
            .lines()
            .filter(|l| l.starts_with(prefix))
            .map(str::to_string)
            .collect()
    };
    let line = |hour| {
        format!("to_rewrite: shard=0 hour={hour} path=l0_migration objects=2 lacking=2 records=2")
    };
    assert_eq!(of(&report, "to_rewrite:"), [line(100), line(101)]);
    assert_eq!(
        of(&report, "buckets_to_rewrite:"),
        ["buckets_to_rewrite: 2"]
    );
    assert_eq!(of(&report, "# Dry run: nothing was written").len(), 1);
    let (result, report) = run(store.clone(), 1, switches(true)).await;
    result.expect("dry run");
    assert_eq!(of(&report, "to_rewrite:"), [line(100)]);
    assert_eq!(store.fault_count(Op::Put, FaultKind::Timeout), 0);

    let (result, report) = run(mem.clone(), 1, switches(false)).await;
    result.expect("a budget stop exits 0");
    assert_eq!(of(&report, "walk_complete:"), ["walk_complete: false"]);
    assert!(
        report.contains("The job keeps no cursor: the next run starts from the first bucket"),
        "{report}"
    );
    let ids = user_ids(mem.as_ref(), tenant(), HOUR + 1).await;
    assert_eq!(ids, BTreeMap::new());

    let (result, report) = run(mem.clone(), 0, switches(false)).await;
    result.expect("the run that finishes");
    assert_eq!(
        of(&report, "buckets_up_to_date:"),
        ["buckets_up_to_date: 1"]
    );
    let ids = user_ids(mem.as_ref(), tenant(), HOUR + 1).await;
    assert_eq!(ids, expected_user_ids(HOUR + 1));
}

#[tokio::test]
async fn a_tenant_without_a_declaration_exits_zero_with_nothing_done() {
    let mem = seeded(&[HOUR], ACTIVE).await;
    let plan = FaultPlan::empty()
        .with_rule(Rule::new(Op::Put, ScriptedFault::Timeout))
        .with_rule(Rule::new(Op::List, ScriptedFault::Timeout));
    let store = Arc::new(FaultStore::new(mem, plan));
    let (result, report) = run(store.clone(), 0, switches(false)).await;
    result.expect("nothing to do");
    assert_eq!(
        body(&report),
        [
            "tenant: migrate-body-paths",
            "signal: Logs",
            "body_paths_declared: 0",
            "# The tenant declares no body path, so nothing was listed and nothing was done.",
        ]
    );
    assert_eq!(store.counters_snapshot().len(), 0);
}

/// Refused with the typed compat refusal, whose exit code is 5, and with no
/// request but the read of `sys/compat`, also on a store picked by default,
/// where the version walk starts with a listing.
#[tokio::test]
async fn the_command_is_refused_unless_rlog_is_active_at_6() {
    for (selection, dry_run) in [
        (MEMORY, false),
        (MEMORY, true),
        (StoreSelection::defaulted_memory(), false),
    ] {
        let mem = seeded(&[HOUR], &[(FAMILY_RLOG, 5)]).await;
        declare(mem.clone()).await;
        let plan = [Op::Put, Op::List, Op::Head, Op::Delete]
            .into_iter()
            .map(|op| Rule::new(op, ScriptedFault::Timeout))
            .chain([Rule::new(Op::Get, ScriptedFault::Timeout).with_key_contains("t/")])
            .fold(FaultPlan::empty(), FaultPlan::with_rule);
        let store = Arc::new(FaultStore::new(mem, plan));
        let (result, _) = run_on(
            selection,
            store.clone(),
            0,
            switches(dry_run),
            &ClaimOptions::fresh(),
        )
        .await;
        let refused = result
            .expect_err("refused")
            .downcast::<MigrateCompatRefused>()
            .expect("typed");
        assert_eq!(
            (refused.stopped_at, refused.reason),
            (None, "target_not_active")
        );
        assert_eq!(store.counters_snapshot().len(), 0, "dry_run {dry_run}");
    }
}

/// A re-encode needs `compaction-record` active. Without it the run stops at
/// the bucket after its report, and a dry run does not check it.
#[tokio::test]
async fn a_reencode_without_an_active_compaction_record_stops_the_run() {
    let store = seeded(&[HOUR], &[(FAMILY_RLOG, 6)]).await;
    declare(store.clone()).await;
    run(store.clone(), 0, switches(false))
        .await
        .0
        .expect("an L0 migration does not need it");
    declare_path(store.clone(), "ok", DeclaredColumnType::Bool, 2).await;
    let reencode = |dry_run| MigrateSwitches {
        reencode_compaction_parts: true,
        ..switches(dry_run)
    };

    let (result, report) = run(store.clone(), 0, reencode(true)).await;
    result.expect("dry run");
    assert!(report.contains("\nbuckets_to_rewrite: 1\n"), "{report}");

    let (result, report) = run(store, 0, reencode(false)).await;
    let refused = result
        .expect_err("refused")
        .downcast::<MigrateCompatRefused>()
        .expect("typed");
    assert_eq!(
        (refused.stopped_at, refused.reason),
        (Some((0, HOUR)), "compaction_record_not_active")
    );
    assert!(
        report.ends_with("walk_complete: false\nstopped_at: shard=0 hour=100\n"),
        "{report}"
    );
}

#[tokio::test]
async fn an_unreadable_sys_compat_refuses_the_job_before_it_lists() {
    let mem = seeded(&[HOUR], ACTIVE).await;
    declare(mem.clone()).await;
    mem.put(
        ravel_catalog::compat::COMPAT_KEY,
        Bytes::from_static(b"\xff"),
        PutOptions::default(),
    )
    .await
    .expect("corrupt sys/compat");
    let plan = FaultPlan::empty().with_rule(Rule::new(Op::List, ScriptedFault::Timeout));
    let store = Arc::new(FaultStore::new(mem, plan));
    let (result, _) = run(store.clone(), 0, switches(false)).await;
    let refused = result
        .expect_err("refused")
        .downcast::<BodyPathsCompatUnread>()
        .expect("typed");
    assert_eq!(refused.attempts, 1, "a corrupt record is not read again");
    assert_eq!(store.counters_snapshot().len(), 0);
}

/// An object this build cannot read is named, and the run exits nonzero after
/// its report.
#[tokio::test]
async fn a_held_bucket_fails_the_run_after_its_report() {
    let store = seeded(&[HOUR], ACTIVE).await;
    declare(store.clone()).await;
    let objects = list_all(store.as_ref(), "").await.expect("list");
    let object = objects
        .iter()
        .find(|m| m.key.contains("/l0/"))
        .expect("an L0 object");
    store
        .put(
            &object.key,
            Bytes::from_static(b"not an rlog object"),
            PutOptions::default(),
        )
        .await
        .expect("corrupt");
    let (result, report) = run(store, 0, switches(false)).await;
    let err = result.expect_err("held").to_string();
    assert!(err.contains("reason=held"), "{err}");
    assert!(
        report.contains("\nskipped: shard=0 hour=100 lacking=unread reason=held cause="),
        "{report}"
    );
    assert!(report.contains("\nwalk_complete: true"), "{report}");
}

#[tokio::test]
async fn the_switch_is_refused_with_the_flags_it_does_not_take() {
    let plan = [Op::Put, Op::Get, Op::List, Op::Head, Op::Delete]
        .into_iter()
        .map(|op| Rule::new(op, ScriptedFault::Timeout))
        .fold(FaultPlan::empty(), FaultPlan::with_rule);
    let store = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    let with_index = MigrateSwitches {
        reencode_compaction_parts: true,
        count_index_build: Some(CountIndexSwitch::new(compat_keys())),
        ..switches(false)
    };
    for (signal, target, family, switches, want) in [
        (
            SignalArg::Metrics,
            None,
            None,
            switches(false),
            BodyPathsSwitchError::NotLogs,
        ),
        (
            SignalArg::Spans,
            None,
            None,
            switches(true),
            BodyPathsSwitchError::NotLogs,
        ),
        (
            SignalArg::Logs,
            Some(6),
            None,
            switches(false),
            BodyPathsSwitchError::WithTargetVersion,
        ),
        (
            SignalArg::Logs,
            None,
            Some("rlog".to_string()),
            switches(false),
            BodyPathsSwitchError::WithFamily,
        ),
        (
            SignalArg::Logs,
            None,
            None,
            with_index,
            BodyPathsSwitchError::WithCountIndexBuild,
        ),
    ] {
        let err = migrate(
            store.clone(),
            MEMORY,
            TENANT,
            signal,
            1,
            target,
            family,
            0,
            switches,
            &ClaimOptions::fresh(),
        )
        .await
        .expect_err("refused");
        assert_eq!(err.downcast::<BodyPathsSwitchError>().expect("typed"), want);
    }
    assert_eq!(store.counters_snapshot().len(), 0);

    let unkeyed = BodyPathsSwitch::from_args(true, None).expect_err("no key file");
    assert_eq!(
        unkeyed.downcast::<BodyPathsSwitchError>().expect("typed"),
        BodyPathsSwitchError::Unkeyed
    );
    assert!(
        BodyPathsSwitch::from_args(false, Some("/nonexistent".as_ref()))
            .expect("the key file is not read")
            .is_none()
    );
}

fn store_flags(endpoint: &str) -> Vec<String> {
    [
        "--store",
        "s3",
        "--s3-bucket",
        "ravel-test",
        "--s3-endpoint",
        endpoint,
        "--s3-access-key",
        "test",
        "--s3-secret-key",
        "test",
    ]
    .map(str::to_string)
    .to_vec()
}

async fn binary(args: Vec<String>) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_ravel-cli"));
    cmd.args(args)
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env_remove("RUST_LOG");
    tokio::task::spawn_blocking(move || cmd.output())
        .await
        .expect("join")
        .expect("run ravel-cli")
}

/// The binary on a keyed bucket behind the fake S3 endpoint: exit 5 while
/// `rlog` is active at 5, exit 1 without the key file, and the backfill once
/// `rlog` is active at 6.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_binary_refuses_with_exit_5_and_then_backfills() {
    let dir = tempfile::tempdir().expect("tempdir");
    let key_file = dir.path().join("deployment.key");
    std::fs::write(&key_file, hex::encode(KEY)).expect("write key");
    let key_file = key_file.display().to_string();
    let tenant = TenantHashScheme::v2_from_deployment_key(&KEY).hash(&TenantId::new(TENANT));

    for (rlog, code) in [(5, 5), (6, 0)] {
        let (endpoint, fake) = fake_s3::spawn(fake_s3::Echo::Stored, &[]).await;
        let mut argv = vec!["ravel-cli".to_string()];
        argv.extend(store_flags(&endpoint));
        let store = build_store(&StoreArgs::try_parse_from(argv).expect("store flags"))
            .expect("plain store")
            .harness();
        ravel_server::tenancy::resolve_and_pin(
            store.as_ref(),
            ravel_types::ConfiguredScheme::Keyed(Box::new(KEY)),
            1,
        )
        .await
        .expect("pin the keyed scheme");
        provision(store.as_ref(), tenant).await;
        for seq in [1, 2] {
            seed_l0(store.as_ref(), tenant, HOUR, seq).await;
        }
        compat(
            store.as_ref(),
            &[(FAMILY_RLOG, rlog), (FAMILY_COMPACTION_RECORD, 2)],
        )
        .await;
        let command = |tenancy: &[&str], tail: &[&str]| {
            let mut args = store_flags(&endpoint);
            args.extend(tenancy.iter().chain(tail).map(|s| (*s).to_string()));
            args
        };
        let keyed = ["--tenant-hash-key-file", key_file.as_str()];
        let declared = binary(command(
            &keyed,
            &[
                "body-path",
                "declare",
                "--tenant",
                TENANT,
                "--key",
                "user",
                "--key",
                "id",
                "--type",
                "i64",
                "--name",
                "user_id",
                "--readers-rolled-out",
            ],
        ))
        .await;
        assert!(declared.status.success(), "{declared:?}");

        // The fake stamps every object with the wall clock, which is past the
        // hour's late-commit cutoff.
        let job = [
            "maintain",
            "migrate",
            "--tenant",
            TENANT,
            "--signal",
            "logs",
            "--shards",
            "1",
            "--late-commit-fence",
            "off",
            "--body-paths",
        ];
        let puts = fake.puts().len();
        let out = binary(command(&keyed, &job)).await;
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
        assert_eq!(out.status.code(), Some(code), "{stdout}\n{stderr}");
        let ids = user_ids(store.as_ref(), tenant, HOUR).await;
        if rlog == 5 {
            assert!(stderr.contains("target_not_active"), "{stderr}");
            assert_eq!(fake.puts().len(), puts);
            assert_eq!(ids, BTreeMap::new());
        } else {
            assert!(stdout.contains("\nbuckets_rewritten: 1\n"), "{stdout}");
            assert_eq!(ids, expected_user_ids(HOUR));
        }
    }

    let (endpoint, _fake) = fake_s3::spawn(fake_s3::Echo::Stored, &[]).await;
    let mut args = store_flags(&endpoint);
    args.extend(
        [
            "--tenant-hash-unkeyed",
            "maintain",
            "migrate",
            "--tenant",
            TENANT,
            "--signal",
            "logs",
            "--body-paths",
        ]
        .map(str::to_string),
    );
    let out = binary(args).await;
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("--body-paths needs --tenant-hash-key-file"),
        "{out:?}"
    );
}
