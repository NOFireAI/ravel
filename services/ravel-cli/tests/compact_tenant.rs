//! In-process tests for `ravel-cli maintain compact-tenant` (issue #680).
//!
//! Unlike the rest of `tests/maintain.rs`, which exercises the CLI glue on an
//! empty store, these need buckets that actually compact, so each seeds real
//! RLOG L0 objects with their commit records exactly as a log ingest shard
//! would (the shape `ravel_maintain::rlog`'s own `seed_l0` fixture uses) and
//! then reads the L1 parts and compaction records back out of the store.
//!
//! Time is injected: `compact_tenant` takes `now_ns`, so "which hours are
//! sealed" is a property of the fixture, not of when the suite runs.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use prost::Message;
use ravel_cli::maintain::{
    ClaimOptions, CompactTenantError, CompactTenantReport, CompactorKnobError, ScratchOptions,
    SignalArg, compact_tenant, compact_tenant_on_detected_memory, compact_tenant_to, compact_to,
    compact_with_part_split_targets_to, per_bucket_config,
};
use ravel_cli::store::{DefaultedMemoryEmptyWalk, StoreKind, StoreSelection};
use ravel_commit::keys;
use ravel_commit::record::{self, NewCommitRecord};
use ravel_fleet::claim::{
    Acquisition, COMPACTION_CLAIMS_PREFIX, ClaimConfig, ClaimOwner, WorkIdentity,
    compaction_claim_key,
};
use ravel_logseg::{AttrValue, LogRecord, LogStreamId, ObjectIdentity, RlogConfig, RlogWriter};
use ravel_maintain::config::DEFAULT_MERGE_CURSOR_BUDGET_BYTES;
use ravel_maintain::{CompactorConfig, FixedClock};
use ravel_object_store::fault::{FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, MultipartUpload, ObjectMeta,
    ObjectStoreBackend, PageToken, Pin, PinnedRead, PutOptions, PutOutcome, StoreError, list_all,
};
use ravel_proto::sys::v1::{ClaimState, CompactionClaim};
use ravel_types::{Signal, TenantHash, TenantId};
use uuid::Uuid;

const NS_PER_HOUR: i64 = 3_600_000_000_000;
const TENANT: &str = "clickbench";
/// The older of the two seeded hours; `HOUR_OLD + 1` is the newer one.
const HOUR_OLD: u32 = 500_000;
const SHARDS: u32 = 2;
const EPOCH: u64 = 1;

/// The seeded fixtures below build their own `MemoryStore`, which is the
/// explicit `--store memory` case (issue #1024): the report header reads
/// `store: memory` and an empty walk stays a zero-count success. The defaulted
/// case is [`StoreSelection::defaulted_memory`], exercised on its own below.
const MEMORY: StoreSelection = StoreSelection::explicit(StoreKind::Memory);

/// Ten minutes past the end of the newer hour. Under the default
/// `max_flush_lifetime` (1 h) the seal margin is 1 h 5 min, so only `HOUR_OLD`
/// is sealed; under `--max-flush-lifetime 0s` the margin is the bare 5 min
/// clock-skew allowance, so both hours are.
fn now_ns() -> i64 {
    (i64::from(HOUR_OLD) + 2) * NS_PER_HOUR + 10 * 60 * 1_000_000_000
}

fn tenant_hash() -> TenantHash {
    TenantId::new(TENANT).hash()
}

fn log_record(stream: u8, ts_ns: i64, body: &str) -> LogRecord {
    let mut id = [0u8; 16];
    id[0] = stream;
    LogRecord {
        stream_id: LogStreamId(id),
        stream_attrs: ravel_logseg::stream_attrs_bytes(
            &[(
                "service.name".into(),
                AttrValue::Str(format!("svc-{stream}")),
            )],
            "scope",
            "1",
            &[],
        ),
        ts_ns,
        observed_ts_ns: ts_ns,
        severity_num: 9,
        severity_text: "INFO".into(),
        body: body.into(),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: vec![("code".into(), AttrValue::I64(200))],
    }
}

/// Seed one L0 `.rlog` object plus its commit record into `(shard, hour)`,
/// exactly as the ingest log shard would. The writer id is random, so two
/// independently seeded stores are NOT byte-identical; use [`seed_l0_with`] for
/// a deterministic writer id when a cross-run object comparison needs it.
async fn seed_l0(store: &dyn ObjectStoreBackend, shard: u32, hour: u32, seq: u64) {
    seed_l0_with(store, shard, hour, seq, Uuid::new_v4()).await;
}

/// [`seed_l0`] with an explicit `writer_id`, so two stores seeded with the same
/// ids hold byte-identical L0 objects and therefore compact to byte-identical
/// L1 output (the concurrency-determinism test relies on this).
async fn seed_l0_with(
    store: &dyn ObjectStoreBackend,
    shard: u32,
    hour: u32,
    seq: u64,
    writer_id: Uuid,
) {
    seed_l0_records(store, shard, hour, seq, writer_id, 4).await;
}

/// [`seed_l0_with`] holding `record_count` records instead of four.
async fn seed_l0_records(
    store: &dyn ObjectStoreBackend,
    shard: u32,
    hour: u32,
    seq: u64,
    writer_id: Uuid,
    record_count: u32,
) {
    let th = tenant_hash();
    let base_ns = i64::from(hour) * NS_PER_HOUR;
    let records: Vec<LogRecord> = (0..record_count)
        .map(|i| {
            log_record(
                u8::try_from(i % 2).unwrap(),
                base_ns + i64::from(i) * 1_000_000 + i64::try_from(seq).unwrap(),
                "get /api ok",
            )
        })
        .collect();

    let identity = ObjectIdentity {
        tenant_hash: th.0,
        shard,
        writer_id: writer_id.into_bytes(),
        writer_epoch: EPOCH,
        writer_seq: seq,
    };
    let mut writer = RlogWriter::new(RlogConfig::default(), identity);
    for r in &records {
        writer.push(r.clone()).expect("push");
    }
    let bytes = Bytes::from(writer.finish().expect("finish L0"));
    let content_hash: [u8; 32] = *blake3::hash(&bytes).as_bytes();
    let data_key = keys::data_key(
        &th,
        Signal::Logs,
        shard,
        writer_id,
        EPOCH,
        seq,
        &content_hash,
    )
    .expect("data key");
    store
        .put(&data_key, bytes.clone(), PutOptions::default())
        .await
        .expect("put data object");

    let streams: BTreeSet<LogStreamId> = records.iter().map(|r| r.stream_id).collect();
    let min_ts = records.iter().map(|r| r.ts_ns).min().expect("nonempty");
    let max_ts = records.iter().map(|r| r.ts_ns).max().expect("nonempty");
    let created = base_ns + i64::try_from(seq).unwrap() * 1_000_000;
    let rec = record::build(NewCommitRecord {
        tenant_hash: th,
        signal: Signal::Logs,
        shard,
        writer_id,
        writer_epoch: EPOCH,
        writer_seq: seq,
        object_size: bytes.len() as u64,
        content_hash,
        sample_count: records.len() as u64,
        series_count: streams.len() as u64,
        min_event_ts_ns: min_ts,
        max_event_ts_ns: max_ts,
        min_ingest_ts_ns: created,
        max_ingest_ts_ns: created,
        segment_format_version: u32::from(ravel_logseg::footer::VERSION),
        created_unix_ns: created,
        ingest_hour_bucket: hour,
    })
    .expect("build commit record");
    let commit_key = keys::commit_key_for_record(&rec).expect("commit key");
    store
        .put(&commit_key, record::encode(&rec), PutOptions::default())
        .await
        .expect("put commit record");
}

/// A 2-shard logs tenant with two L0 objects in each of two consecutive hours
/// per shard: eight L0 objects, four buckets, every bucket at or above the
/// default `min_compaction_inputs` of 2.
async fn seed_tenant() -> Arc<dyn ObjectStoreBackend> {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    for shard in 0..SHARDS {
        for hour in [HOUR_OLD, HOUR_OLD + 1] {
            for seq in 1..=2u64 {
                seed_l0(store.as_ref(), shard, hour, seq).await;
            }
        }
    }
    store
}

/// A deterministic writer id for `(shard, hour, seq)`, so two independently
/// seeded stores are byte-identical.
fn det_writer_id(shard: u32, hour: u32, seq: u64) -> Uuid {
    Uuid::from_u128((u128::from(shard) << 96) | (u128::from(hour) << 32) | u128::from(seq))
}

/// The same 2-shard, 4-bucket logs fixture [`seed_tenant`] builds, but with
/// DETERMINISTIC writer ids, so two stores seeded this way hold byte-identical
/// L0 objects and compact to byte-identical L1 output. Returns the concrete
/// `MemoryStore` so a caller can wrap it (e.g. in a `FaultStore`) before the run.
async fn seed_tenant_det() -> MemoryStore {
    let store = MemoryStore::new();
    for shard in 0..SHARDS {
        for hour in [HOUR_OLD, HOUR_OLD + 1] {
            for seq in 1..=2u64 {
                seed_l0_with(&store, shard, hour, seq, det_writer_id(shard, hour, seq)).await;
            }
        }
    }
    store
}

/// Every object under the tenant prefix as a `key -> bytes` map: the whole
/// physical state, for the concurrency-determinism comparison.
async fn all_objects(store: &dyn ObjectStoreBackend) -> BTreeMap<String, Vec<u8>> {
    let mut objects = BTreeMap::new();
    for meta in list_all(store, &format!("t/{}/", tenant_hash().to_hex()))
        .await
        .expect("list tenant prefix")
    {
        let got = store
            .get(&meta.key, GetRange::Full)
            .await
            .expect("get object");
        objects.insert(meta.key, got.data.to_vec());
    }
    objects
}

/// Every object key under the tenant prefix, for the dry-run no-write check.
async fn all_keys(store: &dyn ObjectStoreBackend) -> Vec<String> {
    let mut keys: Vec<String> = list_all(store, &format!("t/{}/", tenant_hash().to_hex()))
        .await
        .expect("list tenant prefix")
        .into_iter()
        .map(|m| m.key)
        .collect();
    keys.sort();
    keys
}

/// `(compaction record count, L1 part count)` actually present in one bucket.
async fn bucket_output(store: &dyn ObjectStoreBackend, shard: u32, hour: u32) -> (usize, usize) {
    let th = tenant_hash();
    let bucket = ravel_maintain::Bucket::new(th, Signal::Logs, shard, hour);
    let listing = ravel_maintain::read::list_bucket(store, &bucket)
        .await
        .expect("list bucket");
    let l1_prefix = format!(
        "t/{}/{}/{}/{:04}/{}/",
        th.to_hex(),
        Signal::Logs.key_prefix(),
        keys::L1_DIR,
        shard,
        keys::ingest_hour_string(hour),
    );
    let parts = list_all(store, &l1_prefix).await.expect("list l1").len();
    (listing.compaction_record_keys.len(), parts)
}

#[tokio::test]
async fn compact_tenant_compacts_only_the_sealed_hour_of_every_shard() {
    let store = seed_tenant().await;

    let report = compact_tenant(
        store.clone(),
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(SHARDS),
        None,
        None,
        false,
        None,
        None,
        None,
        None,
        1,
        None,
        now_ns(),
        &ClaimOptions::fresh(),
        &ScratchOptions::default(),
    )
    .await
    .expect("compact-tenant runs");

    assert_eq!(report.shards, 2, "walked both shards");
    assert_eq!(
        report.store, MEMORY,
        "the report carries the store the walk ran against"
    );
    assert_eq!(
        report.store.header(),
        "store: memory",
        "an explicit --store memory is reported without the (default) marker"
    );
    assert_eq!(report.compacted, 2, "one sealed hour per shard");
    assert_eq!(
        report.not_sealed, 2,
        "the newer hour of each shard is inside the 1h5m seal margin"
    );
    assert_eq!(report.already, 0);
    assert_eq!(report.below_min, 0);
    assert_eq!(report.tombstoned, 0);
    assert_eq!(report.parts_written, 2, "one L1 part per compacted bucket");

    for shard in 0..SHARDS {
        assert_eq!(
            bucket_output(store.as_ref(), shard, HOUR_OLD).await,
            (1, 1),
            "sealed bucket of shard {shard} holds its compaction record and L1 part"
        );
        assert_eq!(
            bucket_output(store.as_ref(), shard, HOUR_OLD + 1).await,
            (0, 0),
            "unsealed bucket of shard {shard} was left untouched"
        );
    }
}

#[tokio::test]
async fn max_flush_lifetime_zero_seals_and_compacts_every_hour() {
    let store = seed_tenant().await;

    let report = compact_tenant(
        store.clone(),
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(SHARDS),
        None,
        None,
        false,
        // `0s`, the operator override for a quiescent tenant: the seal margin
        // collapses to the 5m clock-skew allowance, so the hour that ended ten
        // minutes ago is sealed too. Ignoring this argument (dropping the
        // `config.max_flush_lifetime_ns = ns` assignment in
        // `maintain::build_compactor_config`) flips `report.compacted` back to 2
        // and fails this assertion.
        Some(0),
        None,
        None,
        None,
        1,
        None,
        now_ns(),
        &ClaimOptions::fresh(),
        &ScratchOptions::default(),
    )
    .await
    .expect("compact-tenant runs");

    assert_eq!(
        report.compacted, 4,
        "both hours of both shards seal at max_flush_lifetime=0"
    );
    assert_eq!(report.not_sealed, 0);
    assert_eq!(report.parts_written, 4);

    for shard in 0..SHARDS {
        for hour in [HOUR_OLD, HOUR_OLD + 1] {
            assert_eq!(
                bucket_output(store.as_ref(), shard, hour).await,
                (1, 1),
                "shard {shard} hour {hour} was compacted"
            );
        }
    }
}

#[tokio::test]
async fn dry_run_reports_the_same_plan_and_writes_nothing() {
    let store = seed_tenant().await;
    let before = all_keys(store.as_ref()).await;

    let dry = compact_tenant(
        store.clone(),
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(SHARDS),
        None,
        None,
        true,
        None,
        None,
        None,
        None,
        1,
        None,
        now_ns(),
        &ClaimOptions::fresh(),
        &ScratchOptions::default(),
    )
    .await
    .expect("dry run runs");

    let after = all_keys(store.as_ref()).await;
    assert_eq!(
        before.len(),
        after.len(),
        "a dry run wrote objects: {:?}",
        after
            .iter()
            .filter(|k| !before.contains(k))
            .collect::<Vec<_>>()
    );
    assert_eq!(before, after, "a dry run changed the store's key set");

    // Same plan: the real run over the same fixture reports exactly what the
    // dry run said it would.
    let wet = compact_tenant(
        store.clone(),
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(SHARDS),
        None,
        None,
        false,
        None,
        None,
        None,
        None,
        1,
        None,
        now_ns(),
        &ClaimOptions::fresh(),
        &ScratchOptions::default(),
    )
    .await
    .expect("real run runs");
    assert_eq!(dry, wet, "dry run and real run disagreed on the plan");
}

#[tokio::test]
async fn missing_shards_and_no_provisioning_record_is_a_typed_error_naming_the_tenant() {
    let store = seed_tenant().await;

    let err = compact_tenant(
        store,
        MEMORY,
        TENANT,
        SignalArg::Logs,
        None,
        None,
        None,
        true,
        None,
        None,
        None,
        None,
        1,
        None,
        now_ns(),
        &ClaimOptions::fresh(),
        &ScratchOptions::default(),
    )
    .await
    .expect_err("no --shards and no provisioning record must refuse");

    let typed = err
        .downcast_ref::<CompactTenantError>()
        .expect("typed CompactTenantError");
    assert_eq!(
        *typed,
        CompactTenantError::NoProvisioningRecord {
            tenant: TENANT.to_string(),
            signal: Signal::Logs,
        }
    );
    assert!(
        err.to_string().contains(TENANT),
        "error must name the tenant: {err}"
    );
}

#[tokio::test]
async fn from_hour_and_to_hour_bound_the_walk() {
    let store = seed_tenant().await;

    // Ask for only the newer hour, with the override that seals it. The older
    // hour is below `--from-hour` and is never visited.
    let report = compact_tenant(
        store.clone(),
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(SHARDS),
        Some(HOUR_OLD + 1),
        Some(HOUR_OLD + 1),
        false,
        Some(0),
        None,
        None,
        None,
        1,
        None,
        now_ns(),
        &ClaimOptions::fresh(),
        &ScratchOptions::default(),
    )
    .await
    .expect("bounded run runs");

    assert_eq!(report.compacted, 2, "only the newer hour of each shard");
    assert_eq!(report.not_sealed, 0);
    for shard in 0..SHARDS {
        assert_eq!(
            bucket_output(store.as_ref(), shard, HOUR_OLD).await,
            (0, 0),
            "shard {shard}'s older hour was outside [--from-hour, --to-hour]"
        );
        assert_eq!(
            bucket_output(store.as_ref(), shard, HOUR_OLD + 1).await,
            (1, 1)
        );
    }
}

/// Knob validation precedes shard resolution: a zero byte target on a tenant
/// with NO provisioning record surfaces as its `CompactorKnobError`, never
/// masked by `NoProvisioningRecord` (review finding on PR #1005).
///
/// Non-vacuity (prove-the-test): move the `build_compactor_config` call in
/// `maintain::compact_tenant` back below `resolve_shard_count` and this
/// downcast fails with `CompactTenantError::NoProvisioningRecord` instead.
#[tokio::test]
async fn zero_knob_is_refused_before_shard_resolution() {
    let store = seed_tenant().await;

    let err = compact_tenant(
        store,
        MEMORY,
        TENANT,
        SignalArg::Logs,
        None,
        None,
        None,
        true,
        None,
        Some(0),
        None,
        None,
        1,
        None,
        now_ns(),
        &ClaimOptions::fresh(),
        &ScratchOptions::default(),
    )
    .await
    .expect_err("a zero byte target must be refused before any store access");

    let typed = err
        .downcast_ref::<ravel_cli::maintain::CompactorKnobError>()
        .expect("typed CompactorKnobError, not NoProvisioningRecord");
    assert_eq!(
        *typed,
        ravel_cli::maintain::CompactorKnobError::ZeroL1PartMemoryTarget
    );
}

/// Issue #1024: `--store` omitted means the empty in-process memory store, and
/// a walk over a tenant that holds nothing there is refused with a typed error
/// naming the tenant and the remedy, instead of the healthy-looking
/// `compacted: 0, not_sealed: 0` and exit 0 that burned two measurement runs
/// against a 100M-row S3 tenant.
///
/// Non-vacuity (prove-the-test): the pre-change tree had no store selection at
/// all and returned `Ok(CompactTenantReport { compacted: 0, .. })` here; this
/// `expect_err` fails against it. Against the post-change tree, deleting the
/// `require_tenant_data_present` call in `maintain::compact_tenant` flips this
/// back to that `Ok` (the `--shards 2` override means shard resolution does not
/// refuse first), and deleting only the `DefaultedMemoryEmptyWalk::check` call
/// leaves this test passing but fails
/// `defaulted_store_refuses_when_no_hour_resolves_under_a_provisioned_tenant`.
#[tokio::test]
async fn defaulted_store_with_nothing_under_the_tenant_prefix_is_a_typed_refusal() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());

    let err = compact_tenant(
        store,
        StoreSelection::defaulted_memory(),
        TENANT,
        SignalArg::Logs,
        Some(SHARDS),
        None,
        None,
        false,
        None,
        None,
        None,
        None,
        1,
        None,
        now_ns(),
        &ClaimOptions::fresh(),
        &ScratchOptions::default(),
    )
    .await
    .expect_err("a walk over an unchosen empty store must refuse, not report zeros");

    let typed = err
        .downcast_ref::<DefaultedMemoryEmptyWalk>()
        .expect("typed DefaultedMemoryEmptyWalk");
    assert_eq!(
        *typed,
        DefaultedMemoryEmptyWalk {
            command: "maintain compact-tenant",
            tenant: TENANT.to_string(),
            searched: "objects",
        }
    );
    let text = err.to_string();
    assert!(
        text.contains(TENANT),
        "the error must name the tenant: {text}"
    );
    assert!(
        text.contains("--store defaulted to memory") && text.contains("--store s3"),
        "the error must name the situation and the remedy: {text}"
    );
}

/// The same refusal for the exact condition issue #1024 states: zero present
/// ingest-hour buckets resolved across every shard. The tenant prefix here is
/// NOT empty (it holds the shard-count provisioning record the walk resolves
/// its shard range from), so this is the post-walk check firing, not the
/// precondition above.
///
/// Non-vacuity (prove-the-test): delete the `DefaultedMemoryEmptyWalk::check`
/// call at the end of `maintain::compact_tenant` and this returns
/// `Ok(CompactTenantReport { shards: 2, compacted: 0, .. })`; the `expect_err`
/// fails. The `searched` field is what separates the two guards: swap it for
/// `"objects"` and the `assert_eq!` below fails.
#[tokio::test]
async fn defaulted_store_refuses_when_no_hour_resolves_under_a_provisioned_tenant() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    ravel_catalog::validate_or_adopt(
        store.as_ref(),
        &tenant_hash(),
        Signal::Logs,
        SHARDS,
        0,
        ravel_catalog::AbsentPolicy::CreateFromConfig,
    )
    .await
    .expect("write the shard-count provisioning record");

    let err = compact_tenant(
        store,
        StoreSelection::defaulted_memory(),
        TENANT,
        SignalArg::Logs,
        // No --shards: the shard count resolves from the provisioning record,
        // so the walk reaches the per-shard hour listing and finds nothing.
        None,
        None,
        None,
        false,
        None,
        None,
        None,
        None,
        1,
        None,
        now_ns(),
        &ClaimOptions::fresh(),
        &ScratchOptions::default(),
    )
    .await
    .expect_err("zero present hours across every shard must refuse on the defaulted store");

    let typed = err
        .downcast_ref::<DefaultedMemoryEmptyWalk>()
        .expect("typed DefaultedMemoryEmptyWalk");
    assert_eq!(
        *typed,
        DefaultedMemoryEmptyWalk {
            command: "maintain compact-tenant",
            tenant: TENANT.to_string(),
            searched: "present ingest-hour buckets",
        }
    );
}

/// An EXPLICIT `--store memory` keeps today's behavior on the same emptiness:
/// a zero-counter report, exit 0, with the header naming the store the operator
/// chose. This is what every in-process test does, and the reason the refusal
/// keys on the defaulted store rather than on emptiness alone.
///
/// Non-vacuity (prove-the-test): make `StoreSelection::is_defaulted_memory`
/// return `self.kind == StoreKind::Memory` (dropping the `defaulted` term) and
/// this `expect` fails with the #1024 refusal.
#[tokio::test]
async fn explicit_memory_with_an_empty_store_still_reports_zero_counters() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());

    let report = compact_tenant(
        store,
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(SHARDS),
        None,
        None,
        false,
        None,
        None,
        None,
        None,
        1,
        None,
        now_ns(),
        &ClaimOptions::fresh(),
        &ScratchOptions::default(),
    )
    .await
    .expect("an explicitly chosen empty memory store is a zero-count success");

    assert_eq!(
        report,
        ravel_cli::maintain::CompactTenantReport {
            store: MEMORY,
            shards: SHARDS,
            compacted: 0,
            already: 0,
            rewrite_present: 0,
            not_sealed: 0,
            below_min: 0,
            tombstoned: 0,
            claim_skipped: 0,
            claim_cancelled: 0,
            held_out_of_window: 0,
            geometry_unsupported: 0,
            held_reader_bound: 0,
            parts_written: 0,
            part_put_retries: 0,
            scatter_rows: 0,
            fallback_rows: 0,
        },
        "the zero-count report is unchanged from before issue #1024"
    );
    assert_eq!(report.store.header(), "store: memory");
}

/// The refusal keys on emptiness, not on the flag being omitted: the same
/// defaulted selection over a populated store walks and compacts exactly as an
/// explicit `--store memory` does, and its header carries the `(default)`
/// marker so the choice is visible in the output either way.
#[tokio::test]
async fn a_defaulted_store_that_does_hold_data_walks_normally() {
    let store = seed_tenant().await;
    let defaulted = StoreSelection::defaulted_memory();

    let report = compact_tenant(
        store,
        defaulted,
        TENANT,
        SignalArg::Logs,
        Some(SHARDS),
        None,
        None,
        false,
        None,
        None,
        None,
        None,
        1,
        None,
        now_ns(),
        &ClaimOptions::fresh(),
        &ScratchOptions::default(),
    )
    .await
    .expect("a defaulted store holding data is walked, not refused");

    assert_eq!(report.compacted, 2, "one sealed hour per shard, as always");
    assert_eq!(report.not_sealed, 2);
    assert_eq!(report.store, defaulted);
    assert_eq!(
        report.store.header(),
        "store: memory (default)",
        "the header marks a store nobody chose, even when the walk finds data"
    );
}

/// The report header text for every effective store, including the
/// s3-configured invocation: `StoreSelection` is the report builder unit the
/// walk commands print their first line from, so this pins all three spellings
/// in one place.
///
/// Non-vacuity (prove-the-test): drop the `(default)` branch from
/// `StoreSelection::header` and the first assertion fails.
#[test]
fn the_report_header_names_the_effective_store() {
    assert_eq!(
        StoreSelection::defaulted_memory().header(),
        "store: memory (default)"
    );
    assert_eq!(
        StoreSelection::explicit(StoreKind::Memory).header(),
        "store: memory"
    );
    assert_eq!(
        StoreSelection::explicit(StoreKind::S3).header(),
        "store: s3"
    );
}

/// `--bucket-concurrency 1` (the default) is today's behavior byte-for-byte on
/// a multi-bucket fixture: the exact same report struct the pre-flag sequential
/// walk returned (two shards, one sealed hour compacted per shard, one unsealed
/// hour reported not-sealed per shard, one L1 part per compacted bucket). The
/// per-bucket lines are emitted in walk order (shard then hour) by construction,
/// since N=1 dispatches and joins one bucket at a time.
///
/// Non-vacuity (prove-the-test): change the `bucket_concurrency` argument below
/// from 1 to 0 and the call returns `Err(ZeroBucketConcurrency)` instead of this
/// `Ok`; change `report.compacted`'s expected value to 1 and the struct
/// assertion fails.
#[tokio::test]
async fn bucket_concurrency_one_is_todays_sequential_report() {
    let store = seed_tenant().await;

    let report = compact_tenant(
        store.clone(),
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(SHARDS),
        None,
        None,
        false,
        None,
        None,
        None,
        None,
        1,
        None,
        now_ns(),
        &ClaimOptions::fresh(),
        &ScratchOptions::default(),
    )
    .await
    .expect("N=1 compact-tenant runs");

    assert_eq!(
        report,
        ravel_cli::maintain::CompactTenantReport {
            store: MEMORY,
            shards: SHARDS,
            compacted: 2,
            already: 0,
            rewrite_present: 0,
            not_sealed: 2,
            below_min: 0,
            tombstoned: 0,
            claim_skipped: 0,
            claim_cancelled: 0,
            held_out_of_window: 0,
            geometry_unsupported: 0,
            held_reader_bound: 0,
            parts_written: 2,
            part_put_retries: 0,
            scatter_rows: 0,
            fallback_rows: 0,
        },
        "N=1 must report exactly today's sequential outcome"
    );
}

/// `--bucket-concurrency 4` over a 4-bucket fixture (both hours sealed via
/// `--max-flush-lifetime 0s`) compacts all four and, critically, writes the
/// EXACT SAME stored objects as the N=1 run: content-addressed keys and bytes
/// are byte-identical, proving concurrency changes no part of the output. Both
/// stores are seeded with deterministic writer ids so their pre-compaction L0
/// state is identical; if compaction were order-sensitive the L1 parts or
/// records would diverge.
///
/// Non-vacuity (prove-the-test): in `run_bucket_walk`, drop the
/// `collected.sort_by_key(|(idx, ..)| *idx)` line so outcomes come back in
/// completion order -- the reports still match (counts are order-free) but this
/// stays green because objects are content-addressed; instead, to see it fail,
/// give every concurrent bucket the SAME shared tracker (replace the
/// per-bucket `MergeMemoryTracker::new()` with a clone of `base`'s) and the
/// determinism argument the doc makes no longer holds. The strongest flip:
/// change the N=4 argument to 4 while asserting `report_n4 != report_n1` and the
/// equality assertion fails, or change `all_objects` equality to `!=` and it
/// fails, showing the objects really are identical.
///
/// Runs on a MULTI-THREAD runtime with four worker threads: under the default
/// `#[tokio::test]` current-thread runtime every `MemoryStore` future resolves on
/// its first poll, so the four `JoinSet` tasks complete in dispatch order and the
/// N=4 run is operationally serial -- the concurrency this test exists to
/// exercise is never exercised. The flavor line below is the fix.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bucket_concurrency_four_writes_identical_objects_to_n1() {
    let store_n4: Arc<dyn ObjectStoreBackend> = Arc::new(seed_tenant_det().await);
    let store_n1: Arc<dyn ObjectStoreBackend> = Arc::new(seed_tenant_det().await);

    // Identical fixtures before either run.
    assert_eq!(
        all_objects(store_n4.as_ref()).await,
        all_objects(store_n1.as_ref()).await,
        "the two deterministic fixtures must start byte-identical"
    );

    let report_n4 = compact_tenant(
        store_n4.clone(),
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(SHARDS),
        None,
        None,
        false,
        Some(0),
        None,
        None,
        None,
        4,
        None,
        now_ns(),
        &ClaimOptions::fresh(),
        &ScratchOptions::default(),
    )
    .await
    .expect("N=4 compact-tenant runs");

    let report_n1 = compact_tenant(
        store_n1.clone(),
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(SHARDS),
        None,
        None,
        false,
        Some(0),
        None,
        None,
        None,
        1,
        None,
        now_ns(),
        &ClaimOptions::fresh(),
        &ScratchOptions::default(),
    )
    .await
    .expect("N=1 compact-tenant runs");

    assert_eq!(report_n4.compacted, 4, "all four buckets compacted at N=4");
    assert_eq!(report_n4.parts_written, 4);
    assert_eq!(
        report_n4, report_n1,
        "N=4 and N=1 must report identical counters"
    );

    assert_eq!(
        all_objects(store_n4.as_ref()).await,
        all_objects(store_n1.as_ref()).await,
        "N=4 must write byte-identical objects (content-addressed keys and bytes) to N=1"
    );
}

/// One bucket rigged to fail (a `FaultStore` Permanent error on every PUT under
/// shard 0's older hour) does NOT abort its siblings: the other three sealed
/// buckets still publish their L1 part and compaction record, the run exits
/// non-zero with a typed `BucketsFailed { failed: 1, succeeded: 3 }`, and the
/// failed bucket's own typed error is carried in the aggregate detail.
///
/// Non-vacuity (prove-the-test): in `run_bucket_walk`, propagate the first
/// bucket error with `?` instead of capturing it as the slot's `Err` (i.e.
/// abort the run on the first failure) and the three siblings no longer publish
/// -- `bucket_output(1, HOUR_OLD)` flips from `(1, 1)` to `(0, 0)`. Change the
/// expected `failed`/`succeeded` to `2`/`2` and the field assertions fail.
#[tokio::test]
async fn one_bucket_failure_does_not_abort_its_siblings() {
    let mem = seed_tenant_det().await;
    // Fail every PUT under shard 0's older-hour bucket: its L1-part PUT (the
    // first PUT compaction issues for that bucket) errors, so that bucket alone
    // fails while the other three sealed buckets publish normally.
    let bucket_path = format!("/{:04}/{}/", 0, keys::ingest_hour_string(HOUR_OLD));
    let plan = FaultPlan::empty().with_rule(
        Rule::new(
            Op::Put,
            ScriptedFault::Permanent("injected compaction fault".into()),
        )
        .with_key_contains(bucket_path),
    );
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(FaultStore::new(mem, plan));

    let err = compact_tenant(
        store.clone(),
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(SHARDS),
        None,
        None,
        false,
        // Seal both hours of both shards, so all four buckets are compacted
        // (except the rigged one).
        Some(0),
        None,
        None,
        None,
        4,
        None,
        now_ns(),
        &ClaimOptions::fresh(),
        &ScratchOptions::default(),
    )
    .await
    .expect_err("a failed bucket must make the run exit non-zero");

    let typed = err
        .downcast_ref::<CompactTenantError>()
        .expect("typed CompactTenantError::BucketsFailed");
    match typed {
        CompactTenantError::BucketsFailed {
            failed,
            succeeded,
            details,
        } => {
            assert_eq!(*failed, 1, "exactly one bucket failed");
            assert_eq!(*succeeded, 3, "the other three buckets succeeded");
            assert!(
                details.contains(&format!("shard 0 hour {HOUR_OLD}")),
                "the failed bucket must be named in the aggregate: {details}"
            );
            assert!(
                details.contains("injected compaction fault"),
                "the failed bucket's typed error must be carried: {details}"
            );
        }
        other => panic!("expected BucketsFailed, got {other:?}"),
    }

    // The failed bucket published nothing; the three siblings all published.
    assert_eq!(
        bucket_output(store.as_ref(), 0, HOUR_OLD).await,
        (0, 0),
        "the rigged bucket wrote no compaction record or L1 part"
    );
    for (shard, hour) in [(0, HOUR_OLD + 1), (1, HOUR_OLD), (1, HOUR_OLD + 1)] {
        assert_eq!(
            bucket_output(store.as_ref(), shard, hour).await,
            (1, 1),
            "sibling bucket shard {shard} hour {hour} published despite the failure"
        );
    }
}

/// Run compact-tenant over `store` at bucket concurrency 1, both shards' older
/// hour sealed, and return the outcome beside the printed text.
async fn compact_tenant_text(
    store: Arc<dyn ObjectStoreBackend>,
) -> (anyhow::Result<CompactTenantReport>, String) {
    let mut out: Vec<u8> = Vec::new();
    let result = compact_tenant_to(
        &mut out,
        store,
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(SHARDS),
        None,
        None,
        false,
        None,
        None,
        None,
        None,
        1,
        None,
        None,
        now_ns(),
        &ClaimOptions::fresh(),
        &ScratchOptions::default(),
    )
    .await;
    (result, String::from_utf8(out).expect("output is utf-8"))
}

/// One transient failure of an L1 part PUT (the reset keep-alive connection
/// of issue #3829) is retried inside the bucket: the walk exits zero, the
/// faulted bucket's line ends `part_put_retries=1`, its sibling's ends
/// `part_put_retries=0`, the summary prints `part_put_retries: 1` exactly once
/// and the report carries 1. A clean run prints `part_put_retries: 0`.
///
/// Shown failing: with `per_bucket_config` installing a ledger only when the
/// base has one, the faulted line reads `part_put_retries=0` and the summary
/// `part_put_retries: 0`; with the retry removed from `put_part_with_ledger`,
/// the walk exits non-zero with the bucket Failed.
#[tokio::test]
async fn a_transient_part_put_failure_is_retried_and_reported() {
    let plan = FaultPlan::empty().with_rule(
        Rule::new(
            Op::Put,
            ScriptedFault::Transient("connection reset by peer".into()),
        )
        .with_key_contains("/l1/")
        .with_occurrence(Occurrence::Nth(1)),
    );
    let fault = Arc::new(FaultStore::new(seed_tenant_det().await, plan));
    let store: Arc<dyn ObjectStoreBackend> = fault.clone();

    let (result, text) = compact_tenant_text(store.clone()).await;
    let report = result.expect("a retried part PUT leaves the walk clean");
    assert_eq!(
        fault.fault_count(Op::Put, ravel_object_store::fault::FaultKind::Transient),
        1,
        "the scripted part PUT fault fired exactly once"
    );
    assert_eq!(report.compacted, 2, "{text}");
    assert_eq!(report.part_put_retries, 1, "{text}");
    let lines: Vec<&str> = text.lines().filter(|l| l.starts_with("shard=")).collect();
    let compacted: Vec<&str> = lines
        .iter()
        .copied()
        .filter(|l| l.contains(" outcome=Compacted "))
        .collect();
    assert_eq!(
        compacted,
        vec![
            format!(
                "shard=0 hour={HOUR_OLD} outcome=Compacted parts=1 publish=Published route=single_level part_put_retries=1"
            ),
            format!(
                "shard=1 hour={HOUR_OLD} outcome=Compacted parts=1 publish=Published route=single_level part_put_retries=0"
            ),
        ],
        "{text}"
    );
    assert_eq!(
        text.lines().filter(|l| *l == "part_put_retries: 1").count(),
        1,
        "{text}"
    );
    assert_eq!(
        text.lines()
            .filter(|l| l.starts_with("part_put_retries:"))
            .count(),
        1,
        "{text}"
    );
    for shard in 0..SHARDS {
        assert_eq!(
            bucket_output(store.as_ref(), shard, HOUR_OLD).await,
            (1, 1),
            "shard {shard}'s sealed bucket published"
        );
    }

    let (clean, clean_text) = compact_tenant_text(seed_tenant().await).await;
    assert_eq!(clean.expect("clean run").part_put_retries, 0);
    assert_eq!(
        clean_text
            .lines()
            .filter(|l| *l == "part_put_retries: 0")
            .count(),
        1,
        "{clean_text}"
    );
}

/// A store over `inner` whose `put` and `put_multipart` panic on any key that
/// holds both `/l1/` and `bucket_path`, counting the panics.
struct PanickingStore {
    inner: Arc<dyn ObjectStoreBackend>,
    l1_dir: String,
    bucket_path: String,
    panics: std::sync::atomic::AtomicUsize,
}

impl PanickingStore {
    fn new(inner: Arc<dyn ObjectStoreBackend>, shard: u32, hour: u32) -> Arc<Self> {
        Arc::new(PanickingStore {
            inner,
            l1_dir: format!("/{}/", keys::L1_DIR),
            bucket_path: format!("/{:04}/{}/", shard, keys::ingest_hour_string(hour)),
            panics: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    fn panic_on(&self, key: &str) {
        if key.contains(&self.l1_dir) && key.contains(&self.bucket_path) {
            self.panics
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            panic!("injected store panic on {key}");
        }
    }

    fn panics(&self) -> usize {
        self.panics.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[async_trait]
impl ObjectStoreBackend for PanickingStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.panic_on(key);
        self.inner.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.inner.get(key, range).await
    }

    async fn get_pinned(
        &self,
        key: &str,
        range: GetRange,
        pin: &Pin,
    ) -> Result<PinnedRead, StoreError> {
        self.inner.get_pinned(key, range, pin).await
    }

    async fn get_with_pin(&self, key: &str, range: GetRange) -> Result<PinnedRead, StoreError> {
        self.inner.get_with_pin(key, range).await
    }

    async fn pin_of(&self, key: &str) -> Result<(ObjectMeta, Pin), StoreError> {
        self.inner.pin_of(key).await
    }

    async fn put_multipart<'a>(
        &'a self,
        key: &str,
    ) -> Result<Box<dyn MultipartUpload + 'a>, StoreError> {
        self.panic_on(key);
        self.inner.put_multipart(key).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.inner.head(key).await
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.inner.list(prefix, page).await
    }

    async fn list_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        page: Option<PageToken>,
    ) -> Result<ListPage, StoreError> {
        self.inner.list_after(prefix, start_after, page).await
    }

    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.inner.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }

    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }

    fn observed_store_time_ns(&self) -> Option<i64> {
        self.inner.observed_store_time_ns()
    }
}

/// A bucket task that panics on its L1 part PUT is reported once, as a
/// failure: one `outcome=Failed error=compaction task panicked:` line, `failed:
/// 1`, the bucket named once in `BucketsFailed`, and every other bucket
/// counted by a summary counter. The panicked bucket publishes nothing and
/// shard 1's sealed bucket still publishes.
///
/// Shown failing: with `run_bucket_walk`'s join-error arm returning the error,
/// the walk aborts; with it leaving the slot empty, the bucket goes
/// unreported.
#[tokio::test]
async fn a_panicked_bucket_task_is_failed_once() {
    let mem: Arc<dyn ObjectStoreBackend> = Arc::new(seed_tenant_det().await);
    let panicking = PanickingStore::new(mem, 0, HOUR_OLD);
    let store: Arc<dyn ObjectStoreBackend> = panicking.clone();

    let (result, text) = compact_tenant_text(store.clone()).await;
    assert_eq!(panicking.panics(), 1, "{text}");
    let err = result.expect_err("a panicked bucket makes the run exit non-zero");
    match err.downcast_ref::<CompactTenantError>() {
        Some(CompactTenantError::BucketsFailed {
            failed,
            succeeded,
            details,
        }) => {
            assert_eq!(*failed, 1, "{text}");
            assert_eq!(*succeeded, bucket_counters_sum(&text), "{text}");
            assert_eq!(
                details.matches(&format!("shard 0 hour {HOUR_OLD}")).count(),
                1,
                "{details}"
            );
        }
        other => panic!("expected BucketsFailed, got {other:?}: {err}"),
    }
    let failed_lines: Vec<&str> = text
        .lines()
        .filter(|l| l.contains(" outcome=Failed "))
        .collect();
    assert_eq!(failed_lines.len(), 1, "{text}");
    assert!(
        failed_lines[0].starts_with(&format!(
            "shard=0 hour={HOUR_OLD} outcome=Failed error=compaction task panicked: "
        )),
        "{text}"
    );
    assert_eq!(summary_value(&text, "failed"), 1, "{text}");
    assert_eq!(
        bucket_output(store.as_ref(), 0, HOUR_OLD).await,
        (0, 0),
        "the panicked bucket published nothing"
    );
    assert_eq!(
        bucket_output(store.as_ref(), 1, HOUR_OLD).await,
        (1, 1),
        "shard 1's sealed bucket published"
    );
}

/// Records the part-index refused bucket holds between its two L0 objects: at
/// a range quantum of one record, one past the part key's 10,000 indexes, so
/// ravel-maintain's real build refuses it with `PartKeySpace`.
const REFUSED_RECORDS: u32 = 10_001;

/// Seed `(shard, hour)` with two L0 objects holding [`REFUSED_RECORDS`]
/// records between them.
async fn seed_refused_bucket(store: &dyn ObjectStoreBackend, shard: u32, hour: u32) {
    let first = REFUSED_RECORDS / 2;
    seed_l0_records(store, shard, hour, 1, det_writer_id(shard, hour, 1), first).await;
    seed_l0_records(
        store,
        shard,
        hour,
        2,
        det_writer_id(shard, hour, 2),
        REFUSED_RECORDS - first,
    )
    .await;
}

/// Seed `(shard, hour)` with two four-record L0 objects.
async fn seed_small_bucket(store: &dyn ObjectStoreBackend, shard: u32, hour: u32) {
    for seq in 1..=2u64 {
        seed_l0_with(store, shard, hour, seq, det_writer_id(shard, hour, seq)).await;
    }
}

/// Shard 0's older hour is the refused bucket; shard 0's newer hour and shard
/// 1's older hour are small buckets.
async fn seed_refusal_tenant() -> MemoryStore {
    let store = MemoryStore::new();
    seed_refused_bucket(&store, 0, HOUR_OLD).await;
    seed_small_bucket(&store, 0, HOUR_OLD + 1).await;
    seed_small_bucket(&store, 1, HOUR_OLD).await;
    store
}

/// Run compact-tenant over `store` at bucket concurrency 1 with every hour
/// sealed and a range quantum of one record, and return the outcome beside
/// the printed text.
async fn refusal_walk_text(
    store: Arc<dyn ObjectStoreBackend>,
) -> (anyhow::Result<CompactTenantReport>, String) {
    refusal_walk_text_at(store, Some(1)).await
}

/// [`refusal_walk_text`] at the range quantum `range_records`, the default
/// when `None`.
async fn refusal_walk_text_at(
    store: Arc<dyn ObjectStoreBackend>,
    range_records: Option<u64>,
) -> (anyhow::Result<CompactTenantReport>, String) {
    let mut out: Vec<u8> = Vec::new();
    let result = compact_tenant_to(
        &mut out,
        store,
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(SHARDS),
        None,
        None,
        false,
        Some(0),
        None,
        None,
        None,
        1,
        None,
        None,
        now_ns(),
        &ClaimOptions::fresh(),
        &ScratchOptions {
            range_records,
            ..ScratchOptions::default()
        },
    )
    .await;
    (result, String::from_utf8(out).expect("output is utf-8"))
}

/// The printed value of the summary line `name: N`, asserting it is printed
/// exactly once.
fn summary_value(text: &str, name: &str) -> usize {
    let prefix = format!("{name}: ");
    let values: Vec<usize> = text
        .lines()
        .filter_map(|l| l.strip_prefix(prefix.as_str()))
        .map(|v| v.parse().expect("a numeric summary value"))
        .collect();
    assert_eq!(values.len(), 1, "{name} printed exactly once: {text}");
    values[0]
}

/// The per-bucket counters of the summary, summed.
fn bucket_counters_sum(text: &str) -> usize {
    [
        "compacted",
        "already",
        "rewrite_present",
        "not_sealed",
        "below_min",
        "tombstoned",
        "claim_skipped",
        "claim_cancelled",
        "held_out_of_window",
        "geometry_unsupported",
        "held_reader_bound",
    ]
    .iter()
    .map(|name| summary_value(text, name))
    .sum()
}

/// A bucket ravel-maintain's real RLOG build refuses for its part key space
/// (10,001 records at a range quantum of one) is reported on its own
/// `outcome=PartIndexRefused refusal=part_key_space` line and counted under
/// `geometry_unsupported`, not as a failure: the walk returns `Ok`, the two
/// small buckets compact, and `failed: 0` is printed. Every bucket line is
/// accounted for by exactly one summary counter.
#[tokio::test]
async fn a_part_index_refusal_is_held_not_failed() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(seed_refusal_tenant().await);

    let (result, text) = refusal_walk_text(store.clone()).await;
    let report =
        result.unwrap_or_else(|err| panic!("a held bucket is not a failure: {err}\n{text}"));
    assert_eq!(report.compacted, 2, "{text}");
    assert_eq!(report.geometry_unsupported, 1, "{text}");
    assert_eq!(report.held_reader_bound, 0, "{text}");
    assert_eq!(report.parts_written, 4, "{text}");

    let refused_prefix =
        format!("shard=0 hour={HOUR_OLD} outcome=PartIndexRefused refusal=part_key_space error=");
    let refused: Vec<&str> = text
        .lines()
        .filter(|l| l.starts_with(&refused_prefix))
        .collect();
    assert_eq!(refused.len(), 1, "{text}");
    assert!(
        refused[0].contains("10001 records cut at a range quantum of 1"),
        "{text}"
    );
    assert!(!text.contains("outcome=Failed"), "{text}");
    assert_eq!(summary_value(&text, "failed"), 0, "{text}");
    assert_eq!(summary_value(&text, "geometry_unsupported"), 1, "{text}");
    assert_eq!(summary_value(&text, "held_reader_bound"), 0, "{text}");

    let bucket_lines = text.lines().filter(|l| l.starts_with("shard=")).count();
    assert_eq!(bucket_lines, 3, "{text}");
    assert_eq!(
        bucket_counters_sum(&text) + summary_value(&text, "failed"),
        bucket_lines,
        "{text}"
    );

    assert_eq!(
        bucket_output(store.as_ref(), 0, HOUR_OLD).await,
        (0, 0),
        "the refused bucket published nothing"
    );
    for (shard, hour) in [(0, HOUR_OLD + 1), (1, HOUR_OLD)] {
        assert_eq!(
            bucket_output(store.as_ref(), shard, hour).await,
            (1, 2),
            "shard {shard} hour {hour} compacted, two parts at a range quantum of one"
        );
    }
}

/// A bucket refused for its part index under a range quantum of one record
/// compacts on a rerun at the default range quantum: the rerun returns `Ok`,
/// prints one `outcome=Compacted` line for it, counts the two buckets the
/// first walk compacted as `already`, and publishes the bucket.
#[tokio::test]
async fn a_part_index_refusal_compacts_on_a_rerun_at_the_default_range() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(seed_refusal_tenant().await);

    let (first, first_text) = refusal_walk_text(store.clone()).await;
    let first = first.unwrap_or_else(|err| panic!("{err}\n{first_text}"));
    assert_eq!(first.geometry_unsupported, 1, "{first_text}");
    assert_eq!(
        bucket_output(store.as_ref(), 0, HOUR_OLD).await,
        (0, 0),
        "{first_text}"
    );

    let (rerun, text) = refusal_walk_text_at(store.clone(), None).await;
    let rerun = rerun.unwrap_or_else(|err| panic!("the rerun compacts: {err}\n{text}"));
    assert_eq!(
        text.lines()
            .filter(|l| l.starts_with(&format!("shard=0 hour={HOUR_OLD} outcome=Compacted ")))
            .count(),
        1,
        "{text}"
    );
    assert_eq!(rerun.compacted, 1, "{text}");
    assert_eq!(rerun.already, 2, "{text}");
    assert_eq!(rerun.geometry_unsupported, 0, "{text}");
    assert_eq!(summary_value(&text, "compacted"), 1, "{text}");
    assert_eq!(summary_value(&text, "already"), 2, "{text}");
    assert_eq!(summary_value(&text, "geometry_unsupported"), 0, "{text}");
    assert_ne!(
        bucket_output(store.as_ref(), 0, HOUR_OLD).await,
        (0, 0),
        "{text}"
    );
}

/// A part-index refused bucket and a bucket whose part PUT fails every
/// attempt, in one walk: the run exits through `BucketsFailed` with one
/// failure, and the refused bucket counts as succeeded beside the compacted
/// one.
#[tokio::test]
async fn a_held_and_a_failed_bucket_in_one_walk() {
    let mem = seed_refusal_tenant().await;
    let failing_path = format!("/{:04}/{}/", 1, keys::ingest_hour_string(HOUR_OLD));
    let plan = FaultPlan::empty().with_rule(
        Rule::new(
            Op::Put,
            ScriptedFault::Permanent("injected compaction fault".into()),
        )
        .with_key_contains(failing_path),
    );
    let fault = Arc::new(FaultStore::new(mem, plan));
    let store: Arc<dyn ObjectStoreBackend> = fault.clone();

    let (result, text) = refusal_walk_text(store.clone()).await;
    assert_eq!(
        fault.fault_count(Op::Put, ravel_object_store::fault::FaultKind::Permanent),
        1,
        "the bucket's first PUT, its L1 part PUT, failed once and was not retried: {text}"
    );
    let err = result.expect_err("the failed bucket makes the run exit non-zero");
    match err.downcast_ref::<CompactTenantError>() {
        Some(CompactTenantError::BucketsFailed {
            failed,
            succeeded,
            details,
        }) => {
            assert_eq!(*failed, 1, "{text}");
            assert_eq!(*succeeded, summary_value(&text, "compacted") + 1, "{text}");
            assert_eq!(*succeeded, 2, "{text}");
            assert!(
                details.contains(&format!("shard 1 hour {HOUR_OLD}")),
                "{details}"
            );
            assert!(
                !details.contains(&format!("shard 0 hour {HOUR_OLD}")),
                "{details}"
            );
        }
        other => panic!("expected BucketsFailed, got {other:?}: {err}"),
    }
    assert_eq!(summary_value(&text, "compacted"), 1, "{text}");
    assert_eq!(summary_value(&text, "geometry_unsupported"), 1, "{text}");
    assert_eq!(summary_value(&text, "held_reader_bound"), 0, "{text}");
    assert_eq!(summary_value(&text, "failed"), 1, "{text}");
    assert_eq!(
        text.lines()
            .filter(|l| l.starts_with(&format!("shard=1 hour={HOUR_OLD} outcome=Failed ")))
            .count(),
        1,
        "{text}"
    );
    assert_eq!(
        text.lines()
            .filter(|l| l.starts_with(&format!(
                "shard=0 hour={HOUR_OLD} outcome=PartIndexRefused refusal=part_key_space "
            )))
            .count(),
        1,
        "{text}"
    );
}

/// A clean run's summary, exactly, in order: `held_reader_bound: 0` is printed
/// once, between `geometry_unsupported` and `parts (wrote)`. The measured cost
/// figures (tests/compact_cost.rs) are masked.
#[tokio::test]
async fn a_clean_run_prints_the_exact_summary() {
    let (result, text) = compact_tenant_text(seed_tenant().await).await;
    result.expect("a clean run");
    let start = text
        .lines()
        .position(|l| l.starts_with("compacted: "))
        .expect("the summary is printed");
    let summary: Vec<String> = text
        .lines()
        .skip(start)
        .map(|l| {
            let measured = [
                "wall_time_ms",
                "process_cpu_s",
                "cpu_us_per_input_record",
                "peak_rss_bytes",
            ];
            match l.split_once(": ") {
                Some((name, _)) if measured.contains(&name) => format!("{name}: _"),
                _ => l.to_string(),
            }
        })
        .collect();
    assert_eq!(
        summary,
        vec![
            "compacted: 2",
            "already: 0",
            "rewrite_present: 0",
            "not_sealed: 2",
            "below_min: 0",
            "tombstoned: 0",
            "claim_skipped: 0",
            "claim_cancelled: 0",
            "held_out_of_window: 0",
            "geometry_unsupported: 0",
            "held_reader_bound: 0",
            "parts (wrote): 2",
            "part_put_retries: 0",
            "scatter_rows: 0",
            "fallback_rows: 0",
            "wall_time_ms: _",
            "process_cpu_s: _",
            "input_records: 16",
            "cpu_us_per_input_record: _",
            "peak_rss_bytes: _",
            "plan_wall_s: null",
            "plan_cpu_s: null",
            "level1_wall_s: null",
            "level1_cpu_s: null",
            "level1_cpu_us_per_record: null",
            "level2_wall_s: null",
            "level2_cpu_s: null",
            "level2_cpu_us_per_record: null",
            "publish_wall_s: null",
            "publish_cpu_s: null",
            "level_split: null (2 bucket merges ran in this call; a later bucket's work would \
             fall inside the publish window, so the split covers a call with one merge)",
            "failed: 0",
            "bucket_concurrency: 1",
        ],
        "{text}"
    );
}

/// `--bucket-concurrency 0` is refused with its typed error before any bucket
/// runs. A fan-out of zero compacts nothing, which is an operator mistake, not a
/// no-op success.
///
/// Non-vacuity (prove-the-test): delete the `if bucket_concurrency == 0` guard
/// in `maintain::compact_tenant` and this `expect_err` fails -- the walk then
/// runs with a zero-slot dispatch loop that spawns nothing and returns an empty,
/// misleadingly-clean report.
#[tokio::test]
async fn zero_bucket_concurrency_is_refused_typed() {
    let store = seed_tenant().await;

    let err = compact_tenant(
        store,
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(SHARDS),
        None,
        None,
        false,
        None,
        None,
        None,
        None,
        0,
        None,
        now_ns(),
        &ClaimOptions::fresh(),
        &ScratchOptions::default(),
    )
    .await
    .expect_err("--bucket-concurrency 0 must be refused");

    let typed = err
        .downcast_ref::<CompactTenantError>()
        .expect("typed CompactTenantError");
    assert_eq!(*typed, CompactTenantError::ZeroBucketConcurrency);
}

/// The zero fan-out is refused before the compactor config is built, because
/// the derivation divides by it. With a zero byte target ALSO given, the error
/// is the fan-out's: a walk that builds the config first reports the byte
/// target and never reaches the fan-out check.
///
/// Distinguishing: calling `build_compactor_config` before the
/// `bucket_concurrency == 0` check (the order before this change) returns
/// `CompactorKnobError::ZeroL1PartMemoryTarget`, so the downcast to
/// `CompactTenantError` fails.
#[tokio::test]
async fn zero_bucket_concurrency_is_refused_before_the_config_is_built() {
    let store = seed_tenant().await;

    let err = compact_tenant(
        store,
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(SHARDS),
        None,
        None,
        true,
        None,
        Some(0),
        None,
        None,
        0,
        None,
        now_ns(),
        &ClaimOptions::fresh(),
        &ScratchOptions::default(),
    )
    .await
    .expect_err("--bucket-concurrency 0 must be refused");

    let typed = err
        .downcast_ref::<CompactTenantError>()
        .expect("the typed fan-out error, not the byte-target one");
    assert_eq!(*typed, CompactTenantError::ZeroBucketConcurrency);
}

/// One fixture closing three spec properties at once, over the 4-bucket corpus
/// (both hours sealed via `--max-flush-lifetime 0s`) at `--bucket-concurrency 2`:
///
/// - shard 0's OLD-hour bucket (walk index 0) is rigged to FAIL (a `FaultStore`
///   Permanent error on every PUT under its path), and it is dispatched in the
///   first N=2 batch, so it fails early and frees a slot before the walk ends.
/// - shard 0's NEW-hour bucket (walk index 1) has its FIRST GET HELD by a
///   `FaultStore` gate, so it cannot complete until the test releases it. It is
///   also in the first batch. The test releases it only AFTER both shard-1
///   buckets (walk indices 2 and 3, dispatched by the refill path once the
///   failed bucket freed its slot) have already published. So completion order
///   is provably 0, 2, 3, 1 -- index 1 finishes LAST -- while walk order is
///   0, 1, 2, 3.
///
/// (a) The captured per-bucket lines are in walk order (shard then hour) despite
///     that differing completion order: contiguous-prefix streaming holds index
///     1's line (and, behind it, 2 and 3) until index 1 completes, then flushes
///     all three in order.
/// (b) The failed bucket prints its OWN line in the exact `shard={} hour={}
///     outcome=Failed error=...` shape carrying its typed error, not only the
///     aggregate.
/// (c) The refill path works across a failed join: indices 2 and 3, dispatched
///     only after index 0's failed join freed a slot, both start and publish.
///
/// Prove-the-test (each flip names the line it breaks):
/// - Drop the contiguous-prefix drain in `run_bucket_walk` (emit in completion
///   order instead): the captured lines become 0, 2, 3, 1, so `lines[1]` is
///   `shard=1 hour={HOUR_OLD} ...` and the `lines[1]` walk-order assertion fails.
/// - Break the Failed line shape in `emit_bucket_outcome` (e.g. drop the
///   `error={err}` tail): the `lines[0]` Failed-shape assertion fails.
/// - Abort the walk on the first `Err` (propagate with `?` and drop the
///   `JoinSet` instead of capturing the slot): indices 2 and 3 are never spawned,
///   so `bucket_output(1, HOUR_OLD)` stays `(0, 0)` and the refill assertion
///   fails (and the released index-1 bucket is aborted, never publishing).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn streaming_preserves_walk_order_across_out_of_order_completion() {
    let mem = seed_tenant_det().await;
    // Fail every PUT under shard 0's OLD-hour bucket: walk index 0 fails on its
    // first L1-part PUT.
    let failed_path = format!("/{:04}/{}/", 0, keys::ingest_hour_string(HOUR_OLD));
    let plan = FaultPlan::empty().with_rule(
        Rule::new(
            Op::Put,
            ScriptedFault::Permanent("injected compaction fault".into()),
        )
        .with_key_contains(failed_path),
    );
    let fault = FaultStore::new(mem, plan);
    // Hold the FIRST GET under shard 0's NEW-hour bucket (walk index 1), so that
    // bucket parks until released. Nth(1) holds only the first match, so later
    // reads (including the test's own `bucket_output` probes) pass through.
    let held_path = format!("/{:04}/{}/", 0, keys::ingest_hour_string(HOUR_OLD + 1));
    let gate = fault.hold(Op::Get, Some(held_path), Occurrence::Nth(1));
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(fault);
    let claims = ClaimOptions::fresh();
    let scratch = ScratchOptions::default();

    let mut out: Vec<u8> = Vec::new();
    let walk = compact_tenant_to(
        &mut out,
        store.clone(),
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(SHARDS),
        None,
        None,
        false,
        // Seal both hours so all four buckets are compacted (bar the rigged one).
        Some(0),
        None,
        None,
        None,
        2,
        None,
        None,
        now_ns(),
        &claims,
        &scratch,
    );

    let releaser = async {
        // Wait until index 1's first GET is parked on the gate.
        gate.wait_until_held(1).await;
        // Let the two shard-1 buckets (refilled after index 0's failed join)
        // run to completion while index 1 stays parked. Bounded so a broken
        // premise fails the test instead of hanging it forever.
        tokio::time::timeout(std::time::Duration::from_secs(60), async {
            loop {
                let s1_old = bucket_output(store.as_ref(), 1, HOUR_OLD).await;
                let s1_new = bucket_output(store.as_ref(), 1, HOUR_OLD + 1).await;
                if s1_old == (1, 1) && s1_new == (1, 1) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("shard-1 buckets did not complete while index 1 was held");
        // Completion order provably differs from walk order at this instant:
        // the later-walk-order shard-1 buckets have published, but index 1
        // (walk-order second) has not, because it is still held.
        assert_eq!(
            bucket_output(store.as_ref(), 0, HOUR_OLD + 1).await,
            (0, 0),
            "held bucket (walk index 1) must not have completed while later-walk-order buckets did"
        );
        let held = gate.held();
        assert_eq!(held.len(), 1, "exactly index 1's GET is held");
        assert!(gate.release(held[0]), "releasing the held GET succeeds");
    };

    let (result, ()) = tokio::join!(walk, releaser);

    // The run exits non-zero: one bucket failed.
    let err = result.expect_err("a failed bucket makes the run exit non-zero");
    match err
        .downcast_ref::<CompactTenantError>()
        .expect("typed BucketsFailed")
    {
        CompactTenantError::BucketsFailed {
            failed, succeeded, ..
        } => {
            assert_eq!(*failed, 1);
            assert_eq!(*succeeded, 3);
        }
        other => panic!("expected BucketsFailed, got {other:?}"),
    }

    let text = String::from_utf8(out).expect("output is utf-8");
    let lines: Vec<&str> = text.lines().filter(|l| l.starts_with("shard=")).collect();
    assert_eq!(lines.len(), 4, "one per-bucket line each: {text}");

    // (a) Emitted in walk order (shard then hour), NOT completion order 0,2,3,1.
    assert!(
        lines[0].starts_with(&format!("shard=0 hour={HOUR_OLD} outcome=")),
        "line 0 is shard 0's old hour: {}",
        lines[0]
    );
    assert!(
        lines[1].starts_with(&format!("shard=0 hour={} outcome=", HOUR_OLD + 1)),
        "line 1 is shard 0's new hour despite completing last: {}",
        lines[1]
    );
    assert!(
        lines[2].starts_with(&format!("shard=1 hour={HOUR_OLD} outcome=")),
        "line 2 is shard 1's old hour: {}",
        lines[2]
    );
    assert!(
        lines[3].starts_with(&format!("shard=1 hour={} outcome=", HOUR_OLD + 1)),
        "line 3 is shard 1's new hour: {}",
        lines[3]
    );

    // (b) The failed bucket's own line, exact shape, carrying its typed error.
    assert!(
        lines[0].starts_with(&format!("shard=0 hour={HOUR_OLD} outcome=Failed error=")),
        "failed bucket prints its own Failed line: {}",
        lines[0]
    );
    assert!(
        lines[0].contains("injected compaction fault"),
        "the failed bucket's typed error rides its line: {}",
        lines[0]
    );
    assert!(
        lines[0].ends_with(" part_put_retries=0"),
        "a Permanent part PUT fault is not retried: {}",
        lines[0]
    );
    // The three survivors each print a Compacted line, exact shape.
    assert_eq!(
        lines[1],
        format!(
            "shard=0 hour={} outcome=Compacted parts=1 publish=Published route=single_level part_put_retries=0",
            HOUR_OLD + 1
        )
    );
    assert_eq!(
        lines[2],
        format!(
            "shard=1 hour={HOUR_OLD} outcome=Compacted parts=1 publish=Published route=single_level part_put_retries=0"
        )
    );
    assert_eq!(
        lines[3],
        format!(
            "shard=1 hour={} outcome=Compacted parts=1 publish=Published route=single_level part_put_retries=0",
            HOUR_OLD + 1
        )
    );

    // (c) Refill across the failed join: indices 2 and 3 (dispatched only after
    // index 0's failed join freed a slot) both published; the held index 1
    // published after release; the failed index 0 published nothing.
    assert_eq!(
        bucket_output(store.as_ref(), 1, HOUR_OLD).await,
        (1, 1),
        "refill bucket (walk index 2) published"
    );
    assert_eq!(
        bucket_output(store.as_ref(), 1, HOUR_OLD + 1).await,
        (1, 1),
        "refill bucket (walk index 3) published"
    );
    assert_eq!(
        bucket_output(store.as_ref(), 0, HOUR_OLD + 1).await,
        (1, 1),
        "held bucket (walk index 1) published after release"
    );
    assert_eq!(
        bucket_output(store.as_ref(), 0, HOUR_OLD).await,
        (0, 0),
        "failed bucket (walk index 0) published nothing"
    );
}

/// F8 (ADR-0979 whole-box sizing under concurrency): with no operator-configured
/// merge cursor budget, each concurrent bucket's `CompactorConfig` carries a
/// per-bucket SHARE of the default 20 GiB budget, `DEFAULT_MERGE_CURSOR_BUDGET_BYTES
/// / N` (integer floor), so N buckets' merges still fit the one reference box the
/// default was sized against. This pins the exact figure each bucket receives.
///
/// Prove-the-test: change the divisor in `per_bucket_config` from `concurrency`
/// to `1` (no division) and the N=4 assertion fails (5 GiB expected, 20 GiB
/// seen); change the expected `/ 4` here to `/ 2` and it fails too.
#[test]
fn per_bucket_merge_budget_is_the_default_divided_by_n() {
    let base = CompactorConfig::default();
    // N=1 is unchanged: the full default budget.
    assert_eq!(
        per_bucket_config(&base, 1).merge_cursor_budget_bytes,
        DEFAULT_MERGE_CURSOR_BUDGET_BYTES,
        "N=1 carries the full default budget"
    );
    // N=4 splits it exactly four ways (20 GiB / 4 = 5 GiB).
    assert_eq!(
        per_bucket_config(&base, 4).merge_cursor_budget_bytes,
        DEFAULT_MERGE_CURSOR_BUDGET_BYTES / 4,
        "each of four concurrent buckets holds a quarter of the default budget"
    );
    // A fresh per-bucket tracker is installed (never the shared base tracker).
    assert!(
        per_bucket_config(&base, 4).merge_memory_tracker.is_some(),
        "each bucket carries its own tracker"
    );
    // An explicitly configured budget is a whole-box decision and passes
    // through undivided at any N; only the box-sized default is split.
    let explicit = CompactorConfig {
        merge_cursor_budget_bytes: 7 * 1024 * 1024 * 1024,
        ..CompactorConfig::default()
    };
    assert_eq!(
        per_bucket_config(&explicit, 4).merge_cursor_budget_bytes,
        7 * 1024 * 1024 * 1024,
        "an operator-configured budget is not divided"
    );
    // A zero concurrency cannot reach here through the CLI (refused typed
    // upstream); the division clamps rather than panicking.
    assert_eq!(
        per_bucket_config(&base, 0).merge_cursor_budget_bytes,
        DEFAULT_MERGE_CURSOR_BUDGET_BYTES,
        "concurrency zero clamps to one instead of dividing by zero"
    );
}

/// The RLOG resident ceiling (ADR-3819 D1) each concurrent bucket runs with is
/// that bucket's cursor budget, divided once: the default's share at N > 1, an
/// explicit budget undivided.
///
/// Prove-the-test: dropping the assignment in `per_bucket_config` fails the
/// N=1 row's `merge_resident_ceiling_bytes` equality (`None` against
/// `Some(21474836480)`); dividing it by N a second time fails the N=4 row.
#[test]
fn per_bucket_resident_ceiling_is_the_per_bucket_cursor_budget() {
    let base = CompactorConfig::default();
    for (n, expected) in [
        (1, DEFAULT_MERGE_CURSOR_BUDGET_BYTES),
        (4, DEFAULT_MERGE_CURSOR_BUDGET_BYTES / 4),
    ] {
        let config = per_bucket_config(&base, n);
        assert_eq!(config.merge_resident_ceiling_bytes, Some(expected), "N={n}");
        assert_eq!(config.merge_resident_ceiling(), expected, "N={n}");
    }
    let explicit = CompactorConfig {
        merge_cursor_budget_bytes: 7 * 1024 * 1024 * 1024,
        ..CompactorConfig::default()
    };
    assert_eq!(
        per_bucket_config(&explicit, 4).merge_resident_ceiling(),
        7 * 1024 * 1024 * 1024,
        "an operator-configured budget is the ceiling undivided"
    );
}

// ---- Advisory compaction claims (ADR-1029 decision 5, issue #1034) ----

/// The walk's shard/hour of the bucket a foreign process claims in the claim
/// tests: the third bucket in walk order, so buckets on both sides of it run.
const CLAIMED_SHARD: u32 = 1;

/// Every request served, as `(operation, key or prefix)`, so a test can pin
/// the claim protocol's requests (every key under `COMPACTION_CLAIMS_PREFIX`:
/// the requests the compactor's ledger books under its coordinate phase) and
/// the L1 part PUTs separately.
struct CountingStore {
    inner: Arc<dyn ObjectStoreBackend>,
    log: Mutex<Vec<(&'static str, String)>>,
}

impl CountingStore {
    fn new(inner: Arc<dyn ObjectStoreBackend>) -> Arc<Self> {
        Arc::new(CountingStore {
            inner,
            log: Mutex::new(Vec::new()),
        })
    }

    fn note(&self, op: &'static str, key: &str) {
        self.log
            .lock()
            .expect("log lock")
            .push((op, key.to_string()));
    }

    fn entries(&self) -> Vec<(&'static str, String)> {
        self.log.lock().expect("log lock").clone()
    }

    /// Requests of any kind against the claim key space.
    fn claim_requests(&self) -> usize {
        self.entries()
            .iter()
            .filter(|(_, key)| key.starts_with(COMPACTION_CLAIMS_PREFIX))
            .count()
    }

    /// Requests of kind `op` against one claim key.
    fn requests_on(&self, op: &str, key: &str) -> usize {
        self.entries()
            .iter()
            .filter(|(o, k)| *o == op && k == key)
            .count()
    }

    /// PUTs (single or multipart) of L1 parts.
    fn part_puts(&self) -> usize {
        let l1 = format!("/{}/", keys::L1_DIR);
        self.entries()
            .iter()
            .filter(|(o, k)| (*o == "put" || *o == "multipart") && k.contains(&l1))
            .count()
    }
}

#[async_trait]
impl ObjectStoreBackend for CountingStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.note("put", key);
        self.inner.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.note("get", key);
        self.inner.get(key, range).await
    }

    async fn get_pinned(
        &self,
        key: &str,
        range: GetRange,
        pin: &Pin,
    ) -> Result<PinnedRead, StoreError> {
        self.note("get", key);
        self.inner.get_pinned(key, range, pin).await
    }

    async fn get_with_pin(&self, key: &str, range: GetRange) -> Result<PinnedRead, StoreError> {
        self.note("get", key);
        self.inner.get_with_pin(key, range).await
    }

    async fn pin_of(&self, key: &str) -> Result<(ObjectMeta, Pin), StoreError> {
        self.note("head", key);
        self.inner.pin_of(key).await
    }

    async fn put_multipart<'a>(
        &'a self,
        key: &str,
    ) -> Result<Box<dyn MultipartUpload + 'a>, StoreError> {
        self.note("multipart", key);
        self.inner.put_multipart(key).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.note("head", key);
        self.inner.head(key).await
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.note("list", prefix);
        self.inner.list(prefix, page).await
    }

    async fn list_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        page: Option<PageToken>,
    ) -> Result<ListPage, StoreError> {
        self.note("list", prefix);
        self.inner.list_after(prefix, start_after, page).await
    }

    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.note("list", prefix);
        self.inner.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.note("delete", key);
        self.inner.delete(key).await
    }

    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }

    fn observed_store_time_ns(&self) -> Option<i64> {
        self.inner.observed_store_time_ns()
    }
}

/// Claims on, with the cost gate at one byte so every fixture bucket (a few
/// hundred bytes of input) is claimed.
fn claiming() -> ClaimOptions {
    ClaimOptions {
        min_input_bytes: Some(1),
        ..ClaimOptions::fresh()
    }
}

/// The claim key of `(shard, hour)` in the fixture tenant's logs signal.
fn claim_key(shard: u32, hour: u32) -> String {
    compaction_claim_key(&WorkIdentity::new(tenant_hash(), Signal::Logs, shard, hour).work_id())
}

/// The work id of `(shard, hour)`, as the skip line prints it: the last path
/// segment of its claim key.
fn work_id_hex(shard: u32, hour: u32) -> String {
    WorkIdentity::new(tenant_hash(), Signal::Logs, shard, hour)
        .work_id()
        .hex()
}

/// Every claim object in the store, decoded.
async fn claim_objects(store: &dyn ObjectStoreBackend) -> BTreeMap<String, CompactionClaim> {
    let mut claims = BTreeMap::new();
    for meta in list_all(store, COMPACTION_CLAIMS_PREFIX)
        .await
        .expect("list claims")
    {
        let got = store
            .get(&meta.key, GetRange::Full)
            .await
            .expect("get claim");
        let claim = CompactionClaim::decode(got.data).expect("decode claim");
        claims.insert(meta.key, claim);
    }
    claims
}

/// The four-bucket deterministic fixture with the store's own clock (the
/// `last_modified` a claim's expiry is judged from) set to the real wall
/// clock, which is what the CLI's claim participant reads. Returns the store
/// and that clock reading in milliseconds.
async fn claim_fixture() -> (Arc<MemoryStore>, i64) {
    let mem = seed_tenant_det().await;
    let wall_ms = ravel_cli::now_ns().expect("wall clock") / 1_000_000;
    mem.set_clock_ms(u64::try_from(wall_ms).expect("positive wall clock"));
    (Arc::new(mem), wall_ms)
}

/// A live claim on `(shard, hour)` written by a different process, through the
/// same primitive a supervisor uses, at the default 300 s lease.
async fn claim_as_foreign(store: &dyn ObjectStoreBackend, shard: u32, hour: u32) -> Uuid {
    let foreign = Uuid::new_v4();
    let acquired = ravel_fleet::claim::acquire(
        store,
        &WorkIdentity::new(tenant_hash(), Signal::Logs, shard, hour),
        &ClaimOwner::new(foreign, Uuid::new_v4(), 0),
        &ClaimConfig::default(),
    )
    .await
    .expect("foreign acquire");
    assert!(
        matches!(acquired, Acquisition::Acquired { .. }),
        "the foreign claim must be fresh: {acquired:?}"
    );
    foreign
}

/// Run the whole walk (both hours sealed) at `concurrency`, capturing its
/// output.
async fn run_claim_walk(
    store: Arc<dyn ObjectStoreBackend>,
    dry_run: bool,
    concurrency: usize,
    claims: &ClaimOptions,
) -> (anyhow::Result<CompactTenantReport>, String) {
    let mut out: Vec<u8> = Vec::new();
    let result = compact_tenant_to(
        &mut out,
        store,
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(SHARDS),
        None,
        None,
        dry_run,
        Some(0),
        None,
        None,
        None,
        concurrency,
        None,
        None,
        now_ns(),
        claims,
        &ScratchOptions::default(),
    )
    .await;
    (result, String::from_utf8(out).expect("utf-8 output"))
}

/// Acceptance for issue #1034: a bucket another process holds a live claim on
/// is skipped, reported with the reason, the holder and the claim expiry, and
/// counted as `claim_skipped`, while every other bucket of the walk is claimed
/// and compacted.
///
/// Distinguishing: a CLI that claims but prints nothing for the skipped bucket
/// fails the skip-line assertion (three bucket lines instead of four); one
/// that treats the refused claim as an error fails at `expect`, since the walk
/// then exits non-zero with `BucketsFailed`. Against HEAD, which never claims,
/// the claimed bucket is compacted and `report.compacted` is 4, not 3.
#[tokio::test]
async fn compact_tenant_skips_a_bucket_a_foreign_process_has_claimed() {
    let (mem, wall_ms) = claim_fixture().await;
    let foreign = claim_as_foreign(mem.as_ref(), CLAIMED_SHARD, HOUR_OLD).await;
    let store = CountingStore::new(mem.clone());
    let claims = claiming();

    let (result, text) = run_claim_walk(store.clone(), false, 1, &claims).await;
    let report = result.expect("a claim-skipped bucket is not a failure");

    assert_eq!(
        report.compacted, 3,
        "every unclaimed bucket compacts: {text}"
    );
    assert_eq!(
        report.claim_skipped, 1,
        "exactly the claimed bucket is skipped"
    );
    assert_eq!(report.claim_cancelled, 0);
    assert_eq!(report.parts_written, 3);

    let lines: Vec<&str> = text.lines().filter(|l| l.starts_with("shard=")).collect();
    assert_eq!(lines.len(), 4, "one line per bucket: {text}");
    // The foreign claim's expiry is the store's `last_modified` (the clock set
    // above) plus the 300 s default lease, and the retry point one ms past it.
    // For held_by_another the recheck point equals the retry point.
    assert_eq!(
        lines[2],
        format!(
            "shard={CLAIMED_SHARD} hour={HOUR_OLD} outcome=ClaimSkipped reason=held_by_another \
             work_id={} holder={foreign} claim_expiry_unix_ms={} retry_after_unix_ms={} \
             recheck_after_unix_ms={}",
            work_id_hex(CLAIMED_SHARD, HOUR_OLD),
            wall_ms + 300_000,
            wall_ms + 300_001,
            wall_ms + 300_001
        ),
        "the skipped bucket's line: {text}"
    );
    for line in [lines[0], lines[1], lines[3]] {
        assert!(
            line.ends_with(
                "outcome=Compacted parts=1 publish=Published route=single_level part_put_retries=0"
            ),
            "the other buckets compact: {line}"
        );
    }
    assert!(text.contains("\nclaim_skipped: 1\n"), "summary: {text}");
    assert!(text.contains("\nclaim_cancelled: 0\n"), "summary: {text}");
    assert!(text.contains("\ncompacted: 3\n"), "summary: {text}");
    assert!(
        text.contains(&format!(
            "\nclaims: on process_id={} min_input_bytes=1 lease_ms=300000\n",
            claims.process_id
        )),
        "header: {text}"
    );

    assert_eq!(
        bucket_output(mem.as_ref(), CLAIMED_SHARD, HOUR_OLD).await,
        (0, 0),
        "the skipped bucket was not merged"
    );
    for (shard, hour) in [(0, HOUR_OLD), (0, HOUR_OLD + 1), (1, HOUR_OLD + 1)] {
        assert_eq!(bucket_output(mem.as_ref(), shard, hour).await, (1, 1));
    }

    // The foreign claim is untouched, and each compacted bucket carries its
    // own completed claim written under this invocation's one process id.
    let objects = claim_objects(mem.as_ref()).await;
    assert_eq!(objects.len(), 4, "one claim per bucket");
    for (key, claim) in &objects {
        if *key == claim_key(CLAIMED_SHARD, HOUR_OLD) {
            assert_eq!(claim.owner_process_id, foreign.as_bytes().to_vec());
            assert_eq!(claim.state, ClaimState::Running as i32);
        } else {
            assert_eq!(
                claim.owner_process_id,
                claims.process_id.as_bytes().to_vec()
            );
            assert_eq!(claim.state, ClaimState::Completed as i32);
        }
    }
    // Three uncontended buckets pay a create and a completion each; the
    // refused one pays the rejected create, one GET and one HEAD.
    assert_eq!(store.claim_requests(), 3 * 2 + 3, "claim requests");
    assert_eq!(
        store.part_puts(),
        3,
        "no bucket merged twice, none skipped merged"
    );
}

/// An unreadable claim prints two different instants: `retry_after_unix_ms`,
/// the 24 h steal threshold plus this contender's jitter, and
/// `recheck_after_unix_ms`, one 300 s default lease plus the same jitter past
/// the observation, which is when a running process looks at the bucket again.
///
/// Distinguishing: printing `reschedule_after_unix_ms` for both fields fails
/// the line comparison (the recheck figure reads
/// `wall_ms + 86_400_000 + jitter + 1`); dropping the field fails it on the
/// missing `recheck_after_unix_ms=` text.
#[tokio::test]
async fn an_unreadable_claim_prints_its_recheck_point_beside_the_steal_threshold() {
    let (mem, wall_ms) = claim_fixture().await;
    let key = claim_key(CLAIMED_SHARD, HOUR_OLD);
    // The store clock is `wall_ms`, so the claim's `last_modified` is too.
    mem.put(
        &key,
        Bytes::from_static(b"\xffnot a claim"),
        PutOptions::create_if_absent(),
    )
    .await
    .expect("plant an unreadable claim");
    // The contender observes at exactly `wall_ms`.
    let claims = ClaimOptions {
        clock: Some(
            Arc::new(FixedClock::new(wall_ms * 1_000_000)) as Arc<dyn ravel_maintain::Clock>
        ),
        ..claiming()
    };
    let jitter = ravel_fleet::claim::jitter_ms(
        &WorkIdentity::new(tenant_hash(), Signal::Logs, CLAIMED_SHARD, HOUR_OLD).work_id(),
        &claims.process_id,
        300_000,
        &ClaimConfig::default(),
    );
    // A draw of 0 is allowed: the two figures still differ by 86_100_000 ms.
    assert!(jitter >= 0, "jitter is never negative: {jitter}");

    let (result, text) =
        run_claim_walk(mem as Arc<dyn ObjectStoreBackend>, false, 1, &claims).await;
    let report = result.expect("a claim-skipped bucket is not a failure");
    assert_eq!(
        report.claim_skipped, 1,
        "the planted claim holds one bucket: {text}"
    );

    let prefix = format!("shard={CLAIMED_SHARD} hour={HOUR_OLD} outcome=ClaimSkipped");
    let skipped: Vec<&str> = text.lines().filter(|l| l.starts_with(&prefix)).collect();
    assert_eq!(skipped.len(), 1, "one skip line: {text}");
    let retry = wall_ms + 86_400_000 + jitter + 1;
    let recheck = wall_ms + 300_000 + jitter + 1;
    assert_eq!(
        skipped[0],
        format!(
            "{prefix} reason=unreadable_claim work_id={} holder=unknown \
             claim_expiry_unix_ms={} retry_after_unix_ms={retry} \
             recheck_after_unix_ms={recheck}",
            work_id_hex(CLAIMED_SHARD, HOUR_OLD),
            wall_ms + 86_400_000,
        ),
        "the skipped bucket's line: {text}"
    );
    assert!(
        recheck < retry,
        "a running process looks again within one lease, long before the steal threshold"
    );
    let others: Vec<&str> = text
        .lines()
        .filter(|l| l.starts_with("shard=") && !l.starts_with(&prefix))
        .collect();
    assert_eq!(others.len(), 3, "one line per other bucket: {text}");
    for line in others {
        assert!(
            line.ends_with(
                "outcome=Compacted parts=1 publish=Published route=single_level part_put_retries=0"
            ),
            "the other buckets compact: {line}"
        );
    }
}

/// `--no-claim` over the same store: the claimed bucket is compacted too, and
/// the walk issues zero requests against the claim key space.
///
/// Against HEAD the no-claim switch does not exist; against a build that
/// ignores it, the claimed bucket is skipped and `compacted` is 3.
#[tokio::test]
async fn no_claim_compacts_the_claimed_bucket_and_issues_no_claim_requests() {
    let (mem, _) = claim_fixture().await;
    claim_as_foreign(mem.as_ref(), CLAIMED_SHARD, HOUR_OLD).await;
    let store = CountingStore::new(mem.clone());
    let claims = ClaimOptions {
        no_claim: true,
        ..claiming()
    };

    let (result, text) = run_claim_walk(store.clone(), false, 1, &claims).await;
    let report = result.expect("no-claim walk runs");

    assert_eq!(
        report.compacted, 4,
        "the claimed bucket compacts too: {text}"
    );
    assert_eq!(report.claim_skipped, 0);
    assert_eq!(
        bucket_output(mem.as_ref(), CLAIMED_SHARD, HOUR_OLD).await,
        (1, 1)
    );
    assert_eq!(store.claim_requests(), 0, "no coordinate-phase request");
    assert!(
        text.contains("\nclaims: off (--no-claim)\n"),
        "header: {text}"
    );
    assert_eq!(
        claim_objects(mem.as_ref()).await.len(),
        1,
        "only the foreign claim"
    );
}

/// `--bucket-concurrency 4` over four claimable buckets: exactly four claims
/// are acquired and four completed, each on its own bucket's key under the one
/// process id, and each bucket is merged exactly once.
///
/// Multi-thread runtime so the four buckets genuinely run at once (see
/// `bucket_concurrency_four_writes_identical_objects_to_n1`). Against HEAD no
/// claim is written and the claim-object count is 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bucket_concurrency_four_takes_one_claim_per_bucket() {
    let (mem, _) = claim_fixture().await;
    let store = CountingStore::new(mem.clone());
    let claims = claiming();

    let (result, text) = run_claim_walk(store.clone(), false, 4, &claims).await;
    let report = result.expect("N=4 walk runs");
    assert_eq!(report.compacted, 4, "{text}");
    assert_eq!(report.claim_skipped, 0);

    let objects = claim_objects(mem.as_ref()).await;
    assert_eq!(
        objects.len(),
        4,
        "four claims acquired: {:?}",
        objects.keys()
    );
    for shard in 0..SHARDS {
        for hour in [HOUR_OLD, HOUR_OLD + 1] {
            let key = claim_key(shard, hour);
            let claim = objects.get(&key).expect("each bucket has its own claim");
            assert_eq!(
                claim.owner_process_id,
                claims.process_id.as_bytes().to_vec()
            );
            assert_eq!(claim.state, ClaimState::Completed as i32, "completed");
            assert_eq!(
                store.requests_on("put", &key),
                2,
                "one create, one completion"
            );
            assert_eq!(bucket_output(mem.as_ref(), shard, hour).await, (1, 1));
        }
    }
    assert_eq!(
        store.claim_requests(),
        8,
        "four creates and four completions only"
    );
    assert_eq!(store.part_puts(), 4, "no bucket merged twice");
}

/// `--dry-run` takes no claim: zero claim objects written and zero claim
/// requests, even with the cost gate at one byte. The same store run for real
/// afterwards writes four, so the dry run's zero is not the fixture's.
#[tokio::test]
async fn dry_run_takes_no_claim() {
    let (mem, _) = claim_fixture().await;
    let store = CountingStore::new(mem.clone());
    let claims = claiming();

    let (result, text) = run_claim_walk(store.clone(), true, 1, &claims).await;
    result.expect("dry run runs");
    assert_eq!(
        claim_objects(mem.as_ref()).await.len(),
        0,
        "no claim object"
    );
    assert_eq!(store.claim_requests(), 0, "no claim request");
    assert!(
        text.contains("\nclaims: off (--dry-run)\n"),
        "header: {text}"
    );

    let (result, _) = run_claim_walk(store.clone(), false, 1, &claims).await;
    result.expect("real run runs");
    assert_eq!(
        claim_objects(mem.as_ref()).await.len(),
        4,
        "the real run claims"
    );
}

/// The claim participant reads its own injected clock, not the walk's frozen
/// one: a merge that outlives a third of the lease renews its claim.
///
/// Deterministic and sleep-free. The lease is 3 s, so the renewal cadence is
/// 1 s, and renewal is evaluated only at a checkpoint. The first L0 data GET of
/// shard 0's older bucket, which comes after its claim is taken, is held on a
/// `FaultStore` gate; with the merge parked there the test moves the claim
/// clock 1.5 s forward and releases the gate, so the next checkpoint renews
/// exactly once.
///
/// Non-vacuity (prove-the-test): make `ClaimOptions::clock` ignore the
/// override and return a frozen clock, which is what a participant built on
/// the walk's own `FixedClock` would see, and the `renewed_count` assertion
/// fails 0 against 1 (two claim PUTs instead of three).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_longer_than_a_third_of_the_lease_renews_its_claim() {
    let (mem, wall_ms) = claim_fixture().await;
    let fault = FaultStore::new(mem.clone(), FaultPlan::empty());
    let gate = fault.hold(Op::Get, Some("/l0/0000/".to_string()), Occurrence::Nth(1));
    let store = CountingStore::new(Arc::new(fault));
    let claim_clock = FixedClock::new(wall_ms * 1_000_000);
    let claims = ClaimOptions {
        lease_duration: Some(Duration::from_secs(3)),
        clock: Some(Arc::new(claim_clock.clone()) as Arc<dyn ravel_maintain::Clock>),
        ..claiming()
    };
    let key = claim_key(0, HOUR_OLD);
    let scratch = ScratchOptions::default();

    let mut out: Vec<u8> = Vec::new();
    let walk = compact_tenant_to(
        &mut out,
        store.clone(),
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(SHARDS),
        Some(HOUR_OLD),
        Some(HOUR_OLD),
        false,
        Some(0),
        None,
        None,
        None,
        1,
        None,
        None,
        now_ns(),
        &claims,
        &scratch,
    );
    let releaser = async {
        // Bounded, so a read that never reaches the gate fails the test
        // instead of hanging it.
        tokio::time::timeout(Duration::from_secs(60), gate.wait_until_held(1))
            .await
            .expect("the data read was never held");
        let held = gate.held_details();
        assert_eq!(held.len(), 1);
        assert_eq!(
            store.requests_on("put", &key),
            1,
            "the claim is taken before the held read"
        );
        // Half a renewal cadence past one: exactly one renewal is due, and the
        // merge cannot advance past the gate until it is set.
        claim_clock.set(wall_ms * 1_000_000 + 1_500_000_000);
        assert!(gate.release(held[0].0));
    };
    let (result, ()) = tokio::join!(walk, releaser);
    let text = String::from_utf8(out).expect("utf-8");
    let report = result.expect("walk runs");
    assert_eq!(report.compacted, 2, "{text}");

    let objects = claim_objects(mem.as_ref()).await;
    let claim = objects.get(&key).expect("shard 0 claim");
    assert_eq!(claim.renewed_count, 1, "the slow merge renewed once");
    assert_eq!(claim.state, ClaimState::Completed as i32);
    assert_eq!(
        store.requests_on("put", &key),
        3,
        "create, one renewal, completion"
    );
}

/// A bucket whose claim is taken over mid-merge stops without publishing,
/// prints `outcome=ClaimCancelled` with the checkpoint, and is counted in
/// `claim_cancelled`, not `compacted`; the walk goes on and exits zero.
///
/// Same deterministic shape as the renewal test: while shard 0's first data
/// read is held on the gate, the test overwrites that bucket's claim as another
/// process would and moves the claim clock past the renewal cadence, so the
/// renewal due at the next checkpoint (the merge loop head) loses its CAS. No
/// real time passes. Against a walk that counted a cancelled run as compacted,
/// `compacted` is 2; against one that treated it as an error, the walk exits
/// non-zero. Making `ClaimOptions::clock` ignore the override and return a
/// frozen clock fails the `claim_cancelled` assertion 0 against 1: with no
/// time passing no renewal is due, so the stolen claim is never noticed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bucket_whose_claim_is_taken_over_mid_merge_is_reported_cancelled() {
    let (mem, wall_ms) = claim_fixture().await;
    let fault = FaultStore::new(mem.clone(), FaultPlan::empty());
    let gate = fault.hold(Op::Get, Some("/l0/0000/".to_string()), Occurrence::Nth(1));
    let store = CountingStore::new(Arc::new(fault));
    let claim_clock = FixedClock::new(wall_ms * 1_000_000);
    let claims = ClaimOptions {
        lease_duration: Some(Duration::from_secs(3)),
        clock: Some(Arc::new(claim_clock.clone()) as Arc<dyn ravel_maintain::Clock>),
        ..claiming()
    };
    let key = claim_key(0, HOUR_OLD);
    let scratch = ScratchOptions::default();
    let thief = Uuid::new_v4();

    let mut out: Vec<u8> = Vec::new();
    let walk = compact_tenant_to(
        &mut out,
        store.clone(),
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(SHARDS),
        Some(HOUR_OLD),
        Some(HOUR_OLD),
        false,
        Some(0),
        None,
        None,
        None,
        1,
        None,
        None,
        now_ns(),
        &claims,
        &scratch,
    );
    let thief_writes = async {
        tokio::time::timeout(Duration::from_secs(60), gate.wait_until_held(1))
            .await
            .expect("the data read was never held");
        let stolen = CompactionClaim {
            owner_process_id: thief.as_bytes().to_vec(),
            ..CompactionClaim::default()
        };
        mem.put(&key, stolen.encode_to_vec().into(), PutOptions::default())
            .await
            .expect("overwrite the claim");
        claim_clock.set(wall_ms * 1_000_000 + 1_500_000_000);
        let held = gate.held();
        assert_eq!(held.len(), 1);
        assert!(gate.release(held[0]));
    };
    let (result, ()) = tokio::join!(walk, thief_writes);
    let text = String::from_utf8(out).expect("utf-8");
    let report = result.expect("a cancelled bucket is not a failure");

    assert_eq!(report.claim_cancelled, 1, "{text}");
    assert_eq!(report.compacted, 1, "shard 1's bucket still compacts");
    let lines: Vec<&str> = text.lines().filter(|l| l.starts_with("shard=")).collect();
    assert_eq!(
        lines,
        vec![
            format!("shard=0 hour={HOUR_OLD} outcome=ClaimCancelled checkpoint=merge_loop"),
            format!(
                "shard=1 hour={HOUR_OLD} outcome=Compacted parts=1 publish=Published route=single_level part_put_retries=0"
            ),
        ],
        "{text}"
    );
    assert!(text.contains("\nclaim_cancelled: 1\n"), "summary: {text}");
    assert_eq!(bucket_output(mem.as_ref(), 0, HOUR_OLD).await, (0, 0));
    let objects = claim_objects(mem.as_ref()).await;
    assert_eq!(
        objects.get(&key).expect("claim").owner_process_id,
        thief.as_bytes().to_vec(),
        "the cancelled run left the thief's claim in place"
    );
    // Create, then the renewal that lost its CAS; no completion.
    assert_eq!(store.requests_on("put", &key), 2);
}

/// A bucket below the retired claim threshold is claimed (ADR-1029, the
/// 2026-10-03 amendment): at the default 64 MiB `claim_min_input_bytes`, which
/// no longer decides anything, the fixture's few-hundred-byte buckets are each
/// claimed, compacted, and their claims completed under this invocation's
/// process id.
#[tokio::test]
async fn a_bucket_below_the_retired_claim_threshold_is_claimed() {
    let (mem, _) = claim_fixture().await;
    let store = CountingStore::new(mem.clone());
    let claims = ClaimOptions::fresh();

    let (result, text) = run_claim_walk(store.clone(), false, 1, &claims).await;
    let report = result.expect("walk runs");
    assert_eq!(report.compacted, 4, "{text}");
    assert_eq!(report.claim_skipped, 0, "{text}");
    // Four uncontended buckets pay a create and a completion each.
    assert_eq!(
        store.claim_requests(),
        4 * 2,
        "every bucket is claimed below the retired gate"
    );
    let objects = claim_objects(mem.as_ref()).await;
    assert_eq!(objects.len(), 4, "one claim per bucket: {objects:?}");
    for claim in objects.values() {
        assert_eq!(
            claim.owner_process_id,
            claims.process_id.as_bytes().to_vec()
        );
        assert_eq!(claim.state, ClaimState::Completed as i32);
    }
    assert!(
        text.contains("\nclaims: on process_id=") && text.contains(" min_input_bytes=67108864 "),
        "header still names the configured value: {text}"
    );
}

/// `compact-bucket` goes through the same claim path: a bucket a foreign
/// process holds is reported as `ClaimSkipped` with the holder and exits zero,
/// `--dry-run` and `--no-claim` issue no claim request, and `--no-claim`
/// compacts the held bucket.
///
/// Against HEAD `compact-bucket` never claims, so the first run compacts the
/// held bucket and prints `outcome: Compacted`.
#[tokio::test]
async fn compact_bucket_skips_a_claimed_bucket_and_no_claim_compacts_it() {
    let (mem, wall_ms) = claim_fixture().await;
    let foreign = claim_as_foreign(mem.as_ref(), CLAIMED_SHARD, HOUR_OLD).await;
    let store = CountingStore::new(mem.clone());

    let run = |dry_run: bool, claims: ClaimOptions| {
        let store: Arc<dyn ObjectStoreBackend> = store.clone();
        async move {
            let mut out: Vec<u8> = Vec::new();
            compact_to(
                &mut out,
                store,
                MEMORY,
                TENANT,
                SignalArg::Logs,
                CLAIMED_SHARD,
                HOUR_OLD,
                dry_run,
                Some(0),
                None,
                None,
                None,
                None,
                FixedClock::new(now_ns()),
                &claims,
                &ScratchOptions::default(),
            )
            .await
            .expect("compact-bucket exits zero");
            String::from_utf8(out).expect("utf-8")
        }
    };

    let text = run(false, claiming()).await;
    // For held_by_another the recheck point equals the retry point, one ms
    // past the expiry.
    assert!(
        text.contains(&format!(
            "\noutcome: ClaimSkipped (this bucket's compaction claim was not taken; \
             nothing was merged) reason=held_by_another work_id={} holder={foreign} \
             claim_expiry_unix_ms={} retry_after_unix_ms={} recheck_after_unix_ms={}\n",
            work_id_hex(CLAIMED_SHARD, HOUR_OLD),
            wall_ms + 300_000,
            wall_ms + 300_001,
            wall_ms + 300_001
        )),
        "skip line: {text}"
    );
    assert_eq!(
        bucket_output(mem.as_ref(), CLAIMED_SHARD, HOUR_OLD).await,
        (0, 0)
    );
    assert_eq!(store.claim_requests(), 3, "rejected create, GET, HEAD");

    let text = run(true, claiming()).await;
    assert!(text.contains("\nclaims: off (--dry-run)\n"), "{text}");
    assert_eq!(
        store.claim_requests(),
        3,
        "the dry run adds no claim request"
    );

    let text = run(
        false,
        ClaimOptions {
            no_claim: true,
            ..claiming()
        },
    )
    .await;
    assert!(text.contains("\noutcome: Compacted\n"), "{text}");
    assert_eq!(
        store.claim_requests(),
        3,
        "--no-claim adds no claim request"
    );
    assert_eq!(
        bucket_output(mem.as_ref(), CLAIMED_SHARD, HOUR_OLD).await,
        (1, 1)
    );
}

/// The claim clock the BINARY runs on is the live wall clock, not the frozen
/// instant the walk judges sealing at.
///
/// Renewal cadence and lease expiry are elapsed-time decisions, so a
/// participant built on the walk's `FixedClock` would never renew a merge
/// longer than a third of the lease and would let another maintainer steal the
/// bucket mid-merge. The two claim-timing tests above inject their own clock;
/// this is what pins the default the binary actually gets, and it does so
/// without depending on how much wall time passes: the walk's frozen instant
/// (`now_ns()`, some months away from today) and the real wall clock are hours
/// apart under any scheduling.
///
/// Distinguishing: against `ClaimOptions::clock` returning the walk's
/// `FixedClock`, or any fixed instant, the first assertion fails.
#[test]
fn the_default_claim_clock_is_the_live_wall_clock() {
    let real_ns = ravel_cli::now_ns().expect("wall clock");
    let default_ns = ClaimOptions::fresh().clock().now_ns();
    assert!(
        (default_ns - real_ns).abs() < 60 * 1_000_000_000,
        "the default claim clock reads the real wall clock: {default_ns} against {real_ns}"
    );
    assert!(
        (default_ns - now_ns()).abs() > NS_PER_HOUR,
        "and is not the walk's frozen seal clock: {default_ns} against {}",
        now_ns()
    );

    let injected = FixedClock::new(1_234_567_890);
    let overridden = ClaimOptions {
        clock: Some(Arc::new(injected) as Arc<dyn ravel_maintain::Clock>),
        ..ClaimOptions::fresh()
    };
    assert_eq!(
        overridden.clock().now_ns(),
        1_234_567_890,
        "an injected clock replaces the live one"
    );
}

/// `compact-bucket` prints the `ClaimCancelled` outcome line for a run whose
/// claim is taken over mid-merge, publishes nothing, and exits zero.
///
/// The `compact-tenant` walk's own cancellation case is covered above; this
/// pins the single-bucket command's own line and its exit status, which is the
/// surface an operator scripting `compact-bucket` sees. Deterministic and
/// sleep-free by the same mechanism: the first L0 data GET is held on a gate,
/// the claim is overwritten as another process would, the injected claim clock
/// moves half a cadence past one renewal interval, and the gate is released, so
/// the renewal at the merge-loop checkpoint loses its CAS.
///
/// Distinguishing: against a `compact_to` that fell through to the pipeline's
/// own `CompactionOutcome` instead of returning on the `Cancelled` arm, the run
/// prints `outcome: Compacted` and the `ClaimCancelled` assertion fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compact_bucket_reports_a_claim_lost_mid_merge_and_exits_zero() {
    let (mem, wall_ms) = claim_fixture().await;
    let fault = FaultStore::new(mem.clone(), FaultPlan::empty());
    let gate = fault.hold(Op::Get, Some("/l0/0000/".to_string()), Occurrence::Nth(1));
    let store = CountingStore::new(Arc::new(fault));
    let claim_clock = FixedClock::new(wall_ms * 1_000_000);
    let claims = ClaimOptions {
        lease_duration: Some(Duration::from_secs(3)),
        clock: Some(Arc::new(claim_clock.clone()) as Arc<dyn ravel_maintain::Clock>),
        ..claiming()
    };
    let key = claim_key(0, HOUR_OLD);
    let scratch = ScratchOptions::default();
    let thief = Uuid::new_v4();

    let mut out: Vec<u8> = Vec::new();
    let run = compact_to(
        &mut out,
        store.clone(),
        MEMORY,
        TENANT,
        SignalArg::Logs,
        0,
        HOUR_OLD,
        false,
        Some(0),
        None,
        None,
        None,
        None,
        FixedClock::new(now_ns()),
        &claims,
        &scratch,
    );
    let thief_writes = async {
        tokio::time::timeout(Duration::from_secs(60), gate.wait_until_held(1))
            .await
            .expect("the data read was never held");
        assert_eq!(
            store.requests_on("put", &key),
            1,
            "the claim is taken before the held read"
        );
        let stolen = CompactionClaim {
            owner_process_id: thief.as_bytes().to_vec(),
            ..CompactionClaim::default()
        };
        mem.put(&key, stolen.encode_to_vec().into(), PutOptions::default())
            .await
            .expect("overwrite the claim");
        claim_clock.set(wall_ms * 1_000_000 + 1_500_000_000);
        let held = gate.held();
        assert_eq!(held.len(), 1);
        assert!(gate.release(held[0]));
    };
    let (result, ()) = tokio::join!(run, thief_writes);
    result.expect("a cancelled run is not a failure: compact-bucket exits zero");
    let text = String::from_utf8(out).expect("utf-8");

    assert!(
        text.contains(
            "\noutcome: ClaimCancelled (the claim was lost mid-merge; nothing was \
             published) checkpoint=merge_loop\n"
        ),
        "the cancelled outcome line: {text}"
    );
    assert!(
        !text.contains("\npublish: "),
        "nothing was published: {text}"
    );
    assert_eq!(
        bucket_output(mem.as_ref(), 0, HOUR_OLD).await,
        (0, 0),
        "no L1 part and no compaction record"
    );
    assert_eq!(
        claim_objects(mem.as_ref())
            .await
            .get(&key)
            .expect("claim")
            .owner_process_id,
        thief.as_bytes().to_vec(),
        "the cancelled run left the thief's claim in place"
    );
    // Create, then the renewal that lost its CAS; no completion.
    assert_eq!(store.requests_on("put", &key), 2);
}

const GIB: u64 = 1024 * 1024 * 1024;

/// A dry-run `compact-tenant` over the seeded tenant at bucket concurrency 2,
/// with the memory split target resolved from `host_memory` instead of the
/// host's own memory. Returns the report text.
async fn compact_tenant_report(flag: Option<u64>, host_memory: Option<u64>) -> String {
    compact_tenant_report_with_claims(flag, host_memory, &ClaimOptions::fresh()).await
}

/// [`compact_tenant_report`] with the claim options (so a test can set the
/// lease the derivation caps against).
async fn compact_tenant_report_with_claims(
    flag: Option<u64>,
    host_memory: Option<u64>,
    claims: &ClaimOptions,
) -> String {
    let store = seed_tenant().await;
    let mut out: Vec<u8> = Vec::new();
    compact_tenant_to(
        &mut out,
        store,
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(SHARDS),
        None,
        None,
        true,
        None,
        flag,
        None,
        None,
        2,
        None,
        host_memory,
        now_ns(),
        claims,
        &ScratchOptions::default(),
    )
    .await
    .expect("dry-run compact-tenant runs");
    String::from_utf8(out).expect("utf-8")
}

/// The part-split lines of the compact-tenant report (issue #2351), pinned
/// against a fixed 32 GiB host rather than this host's memory. The budget the
/// derivation divides is `32 - 2 - 20 = 10 GiB` (the 2 GiB overhead reserve and
/// the 20 GiB merge cursor budget, shared by the concurrent buckets), so with no
/// flag the RLOG target is 10 GiB / 8 / 2 (`--bucket-concurrency`) = 640 MiB, the
/// RLOG stored-size cap follows it, and the RSPAN target and the shared cap stay
/// 256 MiB; with the flag the RLOG target is the flag's value (and RSPAN's
/// too), the RLOG cap stays at the shared 256 MiB; with no readable memory both
/// targets are the 256 MiB fallback. Every line carries its codec prefix.
///
/// Distinguishing:
/// - `compact_tenant_to` reading the host's memory instead of its
///   `host_memory_total_bytes` argument: the derived row names the host's
///   figure, not 10737418240 (unless the host has exactly 32 GiB, which the
///   fallback row then still catches, since a readable host never prints the
///   fallback).
/// - Passing `1` instead of `bucket_concurrency` to `build_compactor_config`:
///   the derived row reads 1342177280 over 1 concurrent merge.
/// - Dropping the cursor deduction: the derived row reads a budget of
///   32212254720 and, lease-bound, a target of 1572864000 over 2 merges, not
///   671088640 over a budget of 10737418240.
/// - RSPAN taking the derived target: the derived row's RSPAN line reads
///   671088640, not 268435456.
/// - Printing the RLOG value under the unprefixed `l1_part_memory_target_bytes:`
///   name, or the cap under `max_l1_part_bytes:` alone: the want strings and
///   the absence assertion fail.
/// - The derivation winning over an explicit value: the flag row fails.
#[tokio::test]
async fn report_names_the_resolved_l1_part_memory_target() {
    for (flag, host_memory, want) in [
        (
            None,
            Some(32 * GIB),
            "\nrlog_l1_part_memory_target_bytes: 671088640 (resolved from a memory budget of \
             10737418240 over 2 concurrent merges; bound by the memory share, budget / 8 / \
             merges)\nrlog_max_l1_part_bytes: 671088640\nrspan_l1_part_memory_target_bytes: \
             268435456\nmax_l1_part_bytes: 268435456\n",
        ),
        (
            Some(12345),
            Some(32 * GIB),
            "\nrlog_l1_part_memory_target_bytes: 12345 (set by flag)\n\
             rlog_max_l1_part_bytes: 268435456\n\
             rspan_l1_part_memory_target_bytes: 12345\nmax_l1_part_bytes: 268435456\n",
        ),
        (
            None,
            None,
            "\nrlog_l1_part_memory_target_bytes: 268435456 (fallback: the memory budget is \
             unknown)\nrlog_max_l1_part_bytes: 268435456\n\
             rspan_l1_part_memory_target_bytes: 268435456\nmax_l1_part_bytes: 268435456\n",
        ),
    ] {
        let text = compact_tenant_report(flag, host_memory).await;
        assert!(
            text.contains(want),
            "flag {flag:?}, memory {host_memory:?}: want {want:?} in {text}"
        );
        assert!(
            !text.contains("\nl1_part_memory_target_bytes:"),
            "the unprefixed name is gone: {text}"
        );
    }
}

/// The claim lease caps the CLI derivation, and the report says which term
/// bound it. A 64 GiB host at 2 merges has `64 - 22 = 42 GiB`, a share of
/// 2.625 GiB each; the default 300 s lease supports 1500 MiB, so the lease
/// binds (1572864000); with the lease raised to 1200 s through the claim
/// options the share binds (2818572288).
///
/// Distinguishing: no lease term reads 2818572288 on the first row; the lease
/// read from the compactor default instead of `ClaimOptions::lease_duration`
/// reads 1572864000 on the second.
#[tokio::test]
async fn report_names_the_term_that_bound_the_derived_target() {
    let default_lease = compact_tenant_report(None, Some(64 * GIB)).await;
    let want = "\nrlog_l1_part_memory_target_bytes: 1572864000 (resolved from a memory budget of \
                45097156608 over 2 concurrent merges; bound by the claim lease, 300 s allows a \
                part of at most 1572864000 bytes)\nrlog_max_l1_part_bytes: 1572864000\n";
    assert!(
        default_lease.contains(want),
        "want {want:?} in {default_lease}"
    );

    let mut claims = ClaimOptions::fresh();
    claims.lease_duration = Some(std::time::Duration::from_secs(1200));
    let long_lease = compact_tenant_report_with_claims(None, Some(64 * GIB), &claims).await;
    let want = "\nrlog_l1_part_memory_target_bytes: 2818572288 (resolved from a memory budget of \
                45097156608 over 2 concurrent merges; bound by the memory share, budget / 8 / \
                merges)\nrlog_max_l1_part_bytes: 2818572288\n";
    assert!(long_lease.contains(want), "want {want:?} in {long_lease}");
}

/// The `rlog_l1_part_memory_target_bytes:` line of a report produced by the
/// functions that detect the host's memory themselves, checked against what
/// `detect_host_memory_total_bytes` returns on this host over `merges`
/// concurrent merges: the value `ResolvedL1PartMemoryTarget::resolve` gives for
/// the detected memory less the overhead reserve and the default merge cursor
/// budget, inside the 256 MiB to 8 GiB clamp, naming that budget, with no
/// fallback note; or, when the host memory cannot be read, exactly the fallback
/// line.
fn assert_target_line_follows_detected_memory(text: &str, merges: u64) {
    const PREFIX: &str = "rlog_l1_part_memory_target_bytes: ";
    let line = text
        .lines()
        .find(|l| l.starts_with(PREFIX))
        .unwrap_or_else(|| panic!("no target line in {text}"));
    match ravel_maintain::detect_host_memory_total_bytes() {
        Some(detected) => {
            let bytes: u64 = line[PREFIX.len()..]
                .split(' ')
                .next()
                .and_then(|n| n.parse().ok())
                .unwrap_or_else(|| panic!("unparsable target line {line:?}"));
            assert!((256 * 1024 * 1024..=8 * GIB).contains(&bytes), "{line}");
            assert!(!line.contains("(fallback:"), "{line}");
            let budget = ravel_maintain::merge_memory_budget_bytes(
                ravel_maintain::host_memory_budget_bytes(detected),
                DEFAULT_MERGE_CURSOR_BUDGET_BYTES,
            );
            assert!(
                line.contains(&format!(
                    "a memory budget of {budget} over {merges} concurrent"
                )),
                "{line}"
            );
            let want = ravel_maintain::config::ResolvedL1PartMemoryTarget::resolve(
                None,
                Some(budget),
                usize::try_from(merges).expect("merges fits usize"),
                ravel_maintain::config::DEFAULT_CLAIM_LEASE_DURATION,
            );
            assert_eq!(bytes, want.bytes, "{line}");
            assert_eq!(line, format!("{PREFIX}{want}"));
        }
        None => assert_eq!(
            line,
            "rlog_l1_part_memory_target_bytes: 268435456 (fallback: the memory budget is unknown)"
        ),
    }
}

/// `compact_tenant` hands the detected host memory to the walk (issue #2351).
/// The test drives `compact_tenant_on_detected_memory`, the function
/// `compact_tenant` delegates to, against a tenant in a memory store, and
/// reads the report it writes. The executor host has readable memory, so the
/// `Some` branch is the one a run here exercises; the `None` branch asserts
/// the fallback line.
///
/// Distinguishing:
/// - The hand-off passing `None` instead of the detected memory: the report
///   carries the fallback note and the 256 MiB fallback, not the derived line.
/// - The hand-off passing a fixed 256 MiB instead of the detected memory: the
///   report's budget is 268435456, not the detected figure.
#[tokio::test]
async fn compact_tenant_hands_the_detected_host_memory_to_the_walk() {
    let store = seed_tenant().await;
    let mut out: Vec<u8> = Vec::new();
    compact_tenant_on_detected_memory(
        &mut out,
        store,
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(SHARDS),
        None,
        None,
        true,
        None,
        None,
        None,
        None,
        2,
        None,
        now_ns(),
        &ClaimOptions::fresh(),
        &ScratchOptions::default(),
    )
    .await
    .expect("dry-run compact-tenant runs");
    let text = String::from_utf8(out).expect("utf-8");
    assert_target_line_follows_detected_memory(&text, 2);
}

/// The same hand-off for `compact-bucket`: `compact_with_part_split_targets_to`,
/// which `compact_with_part_split_targets` delegates to, derives over one
/// merge from the detected host memory.
///
/// Distinguishing: as for `compact_tenant_hands_the_detected_host_memory_to_the_walk`.
#[tokio::test]
async fn compact_bucket_hands_the_detected_host_memory_to_the_run() {
    let store = seed_tenant().await;
    let mut out: Vec<u8> = Vec::new();
    compact_with_part_split_targets_to(
        &mut out,
        store,
        MEMORY,
        TENANT,
        SignalArg::Logs,
        0,
        HOUR_OLD,
        true,
        None,
        None,
        None,
        None,
        FixedClock::new(now_ns()),
        &ClaimOptions::fresh(),
        &ScratchOptions::default(),
    )
    .await
    .expect("dry-run compact-bucket runs");
    let text = String::from_utf8(out).expect("utf-8");
    assert_target_line_follows_detected_memory(&text, 1);
}

/// `compact-bucket` takes `--l1-part-memory-target-bytes` and
/// `--max-l1-part-bytes` (issue #2351): given, they replace the derived and
/// default values in the run's config and report; absent, the RLOG target is
/// derived from the injected memory over one merge: a 32 GiB host is
/// `32 - 2 - 20 = 10 GiB`, so 1.25 GiB (1342177280), and the RLOG stored-size
/// cap follows it. An explicit `--max-l1-part-bytes` sets the shared and the
/// RLOG cap together and wins over the follow.
///
/// Distinguishing:
/// - `compact_to` passing `None` for either flag to `build_compactor_config`
///   (the pre-#2351 wiring): the flag row reads the derived 1342177280 or the
///   default 268435456 stored target, not 12345 or 67890.
/// - `compact_to` deriving over anything but one merge: the derived row is
///   not 1342177280 over one concurrent merge.
/// - Dropping the cursor deduction: the derived row reads a budget of
///   32212254720 and, lease-bound, 1572864000.
/// - An explicit stored cap that sets only the shared field: the third row's
///   `rlog_max_l1_part_bytes` line reads 1342177280, not 67890.
#[tokio::test]
async fn compact_bucket_part_split_flags_reach_the_run() {
    for (memory_flag, stored_flag, want) in [
        (
            Some(12345),
            Some(67890),
            "\nrlog_l1_part_memory_target_bytes: 12345 (set by flag)\n\
             rlog_max_l1_part_bytes: 67890\n\
             rspan_l1_part_memory_target_bytes: 12345\nmax_l1_part_bytes: 67890\n",
        ),
        (
            None,
            None,
            "\nrlog_l1_part_memory_target_bytes: 1342177280 (resolved from a memory budget of \
             10737418240 over 1 concurrent merge; bound by the memory share, budget / 8 / \
             merges)\nrlog_max_l1_part_bytes: 1342177280\nrspan_l1_part_memory_target_bytes: \
             268435456\nmax_l1_part_bytes: 268435456\n",
        ),
        (
            None,
            Some(67890),
            "\nrlog_l1_part_memory_target_bytes: 1342177280 (resolved from a memory budget of \
             10737418240 over 1 concurrent merge; bound by the memory share, budget / 8 / \
             merges)\nrlog_max_l1_part_bytes: 67890\nrspan_l1_part_memory_target_bytes: \
             268435456\nmax_l1_part_bytes: 67890\n",
        ),
    ] {
        let store = seed_tenant().await;
        let mut out: Vec<u8> = Vec::new();
        compact_to(
            &mut out,
            store,
            MEMORY,
            TENANT,
            SignalArg::Logs,
            0,
            HOUR_OLD,
            true,
            None,
            memory_flag,
            stored_flag,
            None,
            Some(32 * GIB),
            FixedClock::new(now_ns()),
            &ClaimOptions::fresh(),
            &ScratchOptions::default(),
        )
        .await
        .expect("dry-run compact-bucket runs");
        let text = String::from_utf8(out).expect("utf-8");
        assert!(text.contains(want), "want {want:?} in {text}");
    }
}

/// The `ravel-cli` binary passes `compact-bucket`'s two part-split flags to
/// the run: a zero value for either is refused with that flag's own error,
/// which only `build_compactor_config` raises.
///
/// Distinguishing: a dispatch in `main.rs` that drops the flag (passes `None`)
/// runs on and fails later for an unrelated reason (the memory store holds no
/// tenant data), so the flag-specific message is absent; a binary without the
/// flag fails in clap with "unexpected argument".
#[test]
fn compact_bucket_binary_refuses_zero_part_split_flags() {
    for (flag, message) in [
        (
            "--l1-part-memory-target-bytes",
            "--l1-part-memory-target-bytes must be greater than 0",
        ),
        (
            "--max-l1-part-bytes",
            "--max-l1-part-bytes must be greater than 0",
        ),
    ] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_ravel-cli"))
            .args(["--store", "memory", "maintain", "compact-bucket"])
            .args(["--tenant", TENANT, "--signal", "logs"])
            .args(["--shard", "0", "--hour", "1", "--dry-run", flag, "0"])
            .output()
            .expect("ravel-cli runs");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{flag} 0 must fail: {stderr}");
        assert!(stderr.contains(message), "{flag}: {stderr}");
    }
}

/// ADR-4561: with the late-commit fence on (the default), both compaction
/// commands refuse a `--max-flush-lifetime` that moves the cutoff, naming both
/// flags, before reading the store. With `--late-commit-fence off` the same
/// override is accepted.
#[test]
fn compact_binaries_refuse_a_flush_lifetime_override_under_the_fence() {
    let commands: [&[&str]; 2] = [
        &["compact-bucket", "--shard", "0", "--hour", "1"],
        &["compact-tenant", "--shards", "1"],
    ];
    for command in commands {
        let run = |extra: &[&str]| {
            std::process::Command::new(env!("CARGO_BIN_EXE_ravel-cli"))
                .args(["--store", "memory", "maintain"])
                .args(command)
                .args(["--tenant", TENANT, "--signal", "logs", "--dry-run"])
                .args(["--max-flush-lifetime", "0s"])
                .args(extra)
                .output()
                .expect("ravel-cli runs")
        };
        for extra in [&[][..], &["--late-commit-fence", "on"][..]] {
            let output = run(extra);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                !output.status.success(),
                "{command:?} {extra:?} must fail: {stderr}"
            );
            assert!(
                stderr.contains(
                    "--late-commit-fence on (the default) cannot be combined with \
                     --max-flush-lifetime 0s"
                ),
                "{command:?} {extra:?}: {stderr}"
            );
        }
        let output = run(&["--late-commit-fence", "off"]);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            !stderr.contains("--late-commit-fence on"),
            "{command:?} with the fence off: {stderr}"
        );
        assert!(
            output.status.success(),
            "{command:?} with the fence off: {stderr}"
        );
    }
}

/// ADR-1746 decision 4: `maintain compact-bucket` checks the bucket's recorded
/// format floor. With the tenant's RLOG floor one above the newest version
/// the build writes, the compaction of a sealed two-input bucket is refused
/// before its claim and every PUT, and the command fails naming the floor.
/// Without the policy `build_compactor_config` installs, the same run
/// compacts the bucket.
#[tokio::test]
async fn compact_bucket_below_the_format_floor_is_refused_with_no_put() {
    let mem = MemoryStore::new();
    for seq in 1..=2u64 {
        seed_l0(&mem, 0, HOUR_OLD, seq).await;
    }
    ravel_catalog::validate_or_adopt(
        &mem,
        &tenant_hash(),
        Signal::Logs,
        SHARDS,
        1,
        ravel_catalog::AbsentPolicy::CreateFromConfig,
    )
    .await
    .expect("provision");
    let floor = ravel_ingest::FormatFamily::Rlog.writable_version() + 1;
    ravel_catalog::raise_format_floor(
        &mem,
        &tenant_hash(),
        Signal::Logs,
        "rlog",
        floor,
        ravel_catalog::FloorBasis {
            observed_entries: 0,
            observed_newest_created_unix_ns: 0,
            observed_shards: SHARDS,
        },
        "test",
        2,
    )
    .await
    .expect("raise floor");
    let store = Arc::new(ravel_object_store::InstrumentedStore::new(mem));
    let before = store.metrics().snapshot().put.calls;

    let mut out: Vec<u8> = Vec::new();
    let err = compact_to(
        &mut out,
        store.clone(),
        MEMORY,
        TENANT,
        SignalArg::Logs,
        0,
        HOUR_OLD,
        false,
        None,
        None,
        None,
        None,
        None,
        FixedClock::new(now_ns()),
        &claiming(),
        &ScratchOptions::default(),
    )
    .await
    .expect_err("the compaction is refused below the floor");

    let message = format!("{err:#}");
    assert!(
        message.contains(&format!("recorded rlog format floor is {floor}")),
        "{message}"
    );
    assert_eq!(
        store.metrics().snapshot().put.calls,
        before,
        "neither the claim nor a part nor a record is PUT"
    );
}

/// The two-level fixture (ADR-3853): 60 L0 RLOG inputs in one bucket, each one
/// block of 2000 records over the same 20 streams, so a cursor merge decodes 20
/// rows per input record, past the limit of 16. The records spread 200
/// attribute keys, so the 60 blocks one stream's cursors hold at once outgrow a
/// resident ceiling of the 20 GiB cursor budget over 60, and level 1 fits
/// groups of 12 inputs under it: 5 groups.
const TWO_LEVEL_INPUTS: u32 = 60;
const TWO_LEVEL_STREAMS: u32 = 20;
const TWO_LEVEL_RECORDS_PER_INPUT: u32 = 2_000;
const TWO_LEVEL_ATTR_KEYS: u32 = 200;
const TWO_LEVEL_ATTRS_PER_RECORD: u32 = 3;
const TWO_LEVEL_SHARD: u32 = 0;
const TWO_LEVEL_UNITS: u64 = 60;
const TWO_LEVEL_PART_TARGET: u64 = 16 * 1024 * 1024;
const TWO_LEVEL_HOST_MEMORY: u64 = 32 << 30;
const SCRATCH_LOCK_FILE: &str = "ravel-scratch.lock";

/// Seeds the two-level fixture into `HOUR_OLD` and returns the inputs' writer
/// ids, one per input, each at writer sequence 1.
async fn seed_two_level_bucket(store: &dyn ObjectStoreBackend) -> BTreeSet<String> {
    let th = tenant_hash();
    let base_ns = i64::from(HOUR_OLD) * NS_PER_HOUR + 1_000_000_000;
    let created = i64::from(HOUR_OLD) * NS_PER_HOUR + 2_000_000_000;
    let mut writers = BTreeSet::new();
    for input in 0..TWO_LEVEL_INPUTS {
        let records: Vec<LogRecord> = (0..TWO_LEVEL_RECORDS_PER_INPUT)
            .map(|j| {
                let stream = j % TWO_LEVEL_STREAMS;
                let resource = vec![(
                    "service.name".to_string(),
                    AttrValue::Str(format!("svc{stream}")),
                )];
                let ts = base_ns + i64::from(j) * 1_000 + i64::from(input);
                LogRecord {
                    stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1", &[]),
                    stream_attrs: ravel_logseg::stream_attrs_bytes(&resource, "scope", "1", &[]),
                    ts_ns: ts,
                    observed_ts_ns: ts,
                    severity_num: 9,
                    severity_text: "INFO".into(),
                    body: format!("in{input} r{j}"),
                    trace_id: None,
                    span_id: None,
                    flags: 0,
                    attrs: (0..TWO_LEVEL_ATTRS_PER_RECORD)
                        .map(|t| {
                            let key = (j * TWO_LEVEL_ATTRS_PER_RECORD + t) % TWO_LEVEL_ATTR_KEYS;
                            (format!("a{key}"), AttrValue::I64(i64::from(j)))
                        })
                        .collect(),
                }
            })
            .collect();
        let writer_id = Uuid::from_u128(u128::from(input) + 1);
        let identity = ObjectIdentity {
            tenant_hash: th.0,
            shard: TWO_LEVEL_SHARD,
            writer_id: writer_id.into_bytes(),
            writer_epoch: EPOCH,
            writer_seq: 1,
        };
        let mut writer = RlogWriter::new(RlogConfig::default(), identity);
        for r in &records {
            writer.push(r.clone()).expect("push");
        }
        let bytes = Bytes::from(writer.finish().expect("finish L0"));
        let rec = record::build(NewCommitRecord {
            tenant_hash: th,
            signal: Signal::Logs,
            shard: TWO_LEVEL_SHARD,
            writer_id,
            writer_epoch: EPOCH,
            writer_seq: 1,
            object_size: bytes.len() as u64,
            content_hash: *blake3::hash(&bytes).as_bytes(),
            sample_count: records.len() as u64,
            series_count: u64::from(TWO_LEVEL_STREAMS),
            min_event_ts_ns: records.first().expect("records").ts_ns,
            max_event_ts_ns: records.last().expect("records").ts_ns,
            min_ingest_ts_ns: created,
            max_ingest_ts_ns: created,
            segment_format_version: u32::from(ravel_logseg::footer::VERSION),
            created_unix_ns: created,
            ingest_hour_bucket: HOUR_OLD,
        })
        .expect("build commit record");
        let data_key = keys::reconstruct_data_key(&rec).expect("data key");
        store
            .put(&data_key, bytes, PutOptions::default())
            .await
            .expect("put data object");
        let commit_key = keys::commit_key_for_record(&rec).expect("commit key");
        store
            .put(&commit_key, record::encode(&rec), PutOptions::default())
            .await
            .expect("put commit record");
        writers.insert(writer_id.to_string());
    }
    writers
}

/// The writer ids each compaction record in the two-level bucket names.
async fn two_level_record_inputs(store: &dyn ObjectStoreBackend) -> Vec<BTreeSet<String>> {
    let bucket =
        ravel_maintain::Bucket::new(tenant_hash(), Signal::Logs, TWO_LEVEL_SHARD, HOUR_OLD);
    let listing = ravel_maintain::read::list_bucket(store, &bucket)
        .await
        .expect("list bucket");
    let mut records = Vec::new();
    for key in listing.compaction_record_keys {
        let got = store.get(&key, GetRange::Full).await.expect("get record");
        let rec = record::decode_compaction(&got.data).expect("decode record");
        assert!(
            rec.inputs.iter().all(|input| input.writer_seq == 1),
            "every input is its writer's sequence 1: {:?}",
            rec.inputs
        );
        records.push(
            rec.inputs
                .into_iter()
                .map(|input| input.writer_id)
                .collect(),
        );
    }
    records
}

/// Everything under a scratch directory except its lock file.
fn scratch_entries(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    std::fs::read_dir(dir)
        .expect("read scratch dir")
        .map(|e| e.expect("entry").path())
        .filter(|p| !p.ends_with(SCRATCH_LOCK_FILE))
        .collect()
}

/// compact-bucket over the two-level fixture with `scratch`, under the
/// fixture's ceiling and one level-1 worker unless `scratch` sets its own.
async fn compact_two_level_bucket(
    store: Arc<dyn ObjectStoreBackend>,
    scratch: &ScratchOptions,
) -> anyhow::Result<String> {
    let mut out: Vec<u8> = Vec::new();
    compact_to(
        &mut out,
        store,
        MEMORY,
        TENANT,
        SignalArg::Logs,
        TWO_LEVEL_SHARD,
        HOUR_OLD,
        false,
        None,
        Some(TWO_LEVEL_PART_TARGET),
        None,
        None,
        Some(TWO_LEVEL_HOST_MEMORY),
        FixedClock::new(now_ns()),
        &ClaimOptions::fresh(),
        scratch,
    )
    .await?;
    Ok(String::from_utf8(out).expect("utf-8"))
}

/// The fixture's resident ceiling: the default cursor budget over 60 units,
/// as ravel-server's `--maintain-unit-concurrency 60` sets it.
fn two_level_ceiling() -> u64 {
    DEFAULT_MERGE_CURSOR_BUDGET_BYTES / TWO_LEVEL_UNITS
}

/// ADR-3853 through `maintain compact-bucket`: with `--scratch-dir` a bucket
/// the single-level merge refuses is merged in two levels, the compaction
/// record names every input, the report names the 5 level-1 groups and the
/// one worker, and the scratch directory holds no unit subdirectory
/// afterwards. The same call without `--scratch-dir` is refused as
/// GeometryUnsupported and writes nothing. The fixture predicts fewer decoded
/// rows than the default geometry floor, so both calls lower it to zero.
///
/// Distinguishing: with `build_compactor_config` leaving `scratch_dir` unset
/// the "outcome: Compacted" assertion fails on a GeometryUnsupported report;
/// with the unit directory left behind the `scratch_entries` assertion fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compact_bucket_routes_a_many_input_bucket_through_the_two_level_merge() {
    let mem = Arc::new(MemoryStore::new());
    let writers = seed_two_level_bucket(mem.as_ref()).await;
    assert_eq!(writers.len(), TWO_LEVEL_INPUTS as usize);

    let refused_store = CountingStore::new(mem.clone());
    let keys_before = all_keys(mem.as_ref()).await;
    let refused = compact_two_level_bucket(
        refused_store.clone(),
        &ScratchOptions {
            merge_resident_ceiling_bytes: Some(two_level_ceiling()),
            geometry_floor_decoded_rows: Some(0),
            ..ScratchOptions::default()
        },
    )
    .await
    .expect("a refusal exits zero");
    assert!(
        refused.contains("\noutcome: GeometryUnsupported ("),
        "without --scratch-dir the bucket is refused: {refused}"
    );
    assert_eq!(all_keys(mem.as_ref()).await, keys_before);
    assert_eq!(
        refused_store
            .entries()
            .iter()
            .filter(|(op, key)| (*op == "put" || *op == "multipart")
                && !key.starts_with(COMPACTION_CLAIMS_PREFIX))
            .collect::<Vec<_>>(),
        Vec::<&(&str, String)>::new(),
        "no part or record is written"
    );

    let scratch = tempfile::tempdir().expect("scratch dir");
    let text = compact_two_level_bucket(
        mem.clone(),
        &ScratchOptions {
            scratch_dir: Some(scratch.path().to_path_buf()),
            scratch_max_bytes: None,
            level1_workers: Some(1),
            level2_workers: None,
            run_block_records: None,
            range_records: None,
            merge_resident_ceiling_bytes: Some(two_level_ceiling()),
            geometry_floor_decoded_rows: Some(0),
            ..ScratchOptions::default()
        },
    )
    .await
    .expect("compact-bucket exits zero");
    assert!(
        text.contains("\noutcome: Compacted\nroute: two_level level1_groups=5 level1_workers=1 level2_workers=1 level2_ranges=1\n"),
        "{text}"
    );
    assert!(text.contains("\npublish: Published\n"), "{text}");
    assert_eq!(two_level_record_inputs(mem.as_ref()).await, vec![writers]);
    assert!(
        scratch.path().join(SCRATCH_LOCK_FILE).exists(),
        "the two-level merge locked the scratch directory"
    );
    assert_eq!(
        scratch_entries(scratch.path()),
        Vec::<std::path::PathBuf>::new()
    );
}

/// `maintain compact-tenant --scratch-dir` passes the directory through to
/// every bucket's merge: at `--bucket-concurrency 60` each bucket's ceiling is
/// the fixture's, and the two-level bucket compacts with its figures on the
/// bucket's line.
///
/// Distinguishing: with `compact_tenant_to` dropping `scratch` (passing the
/// default options on) the bucket line reads `outcome=GeometryUnsupported` and
/// the first assertion fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compact_tenant_with_scratch_dir_compacts_the_two_level_bucket() {
    let mem = Arc::new(MemoryStore::new());
    let writers = seed_two_level_bucket(mem.as_ref()).await;
    let scratch = tempfile::tempdir().expect("scratch dir");

    let mut out: Vec<u8> = Vec::new();
    let report = compact_tenant_to(
        &mut out,
        mem.clone(),
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(1),
        Some(HOUR_OLD),
        Some(HOUR_OLD),
        false,
        None,
        Some(TWO_LEVEL_PART_TARGET),
        None,
        None,
        TWO_LEVEL_UNITS as usize,
        None,
        Some(TWO_LEVEL_HOST_MEMORY),
        now_ns(),
        &ClaimOptions::fresh(),
        &ScratchOptions {
            scratch_dir: Some(scratch.path().to_path_buf()),
            scratch_max_bytes: None,
            level1_workers: Some(1),
            level2_workers: None,
            run_block_records: None,
            range_records: None,
            merge_resident_ceiling_bytes: None,
            geometry_floor_decoded_rows: Some(0),
            ..ScratchOptions::default()
        },
    )
    .await
    .expect("compact-tenant exits zero");
    let text = String::from_utf8(out).expect("utf-8");
    let line = text
        .lines()
        .find(|line| line.starts_with(&format!("shard={TWO_LEVEL_SHARD} hour={HOUR_OLD} ")))
        .expect("the bucket's line");
    assert!(
        line.contains(" outcome=Compacted ")
            && line.ends_with(" publish=Published route=two_level level1_groups=5 level1_workers=1 level2_workers=1 level2_ranges=1 part_put_retries=0"),
        "{text}"
    );
    assert_eq!(report.compacted, 1);
    assert_eq!(two_level_record_inputs(mem.as_ref()).await, vec![writers]);
    assert_eq!(
        scratch_entries(scratch.path()),
        Vec::<std::path::PathBuf>::new()
    );
}

/// The range quantum the range-worker tests cut the two-level fixture at: its
/// 20 streams hold 6,000 records each, so a range closes after every fifth
/// stream and the 120,000 records make 4 ranges.
const TWO_LEVEL_RANGE_RECORDS: u64 = 30_000;
const TWO_LEVEL_RANGES: u64 = 4;
const _: () = assert!(TWO_LEVEL_RANGES > 1);

/// `maintain compact-tenant` over the two-level fixture at `--bucket-concurrency
/// 60`, one level-1 worker, `--range-records` [`TWO_LEVEL_RANGE_RECORDS`] and
/// `level2_workers`, on a fresh store. Returns the store, the bucket's line,
/// the input writer ids and the scratch directory.
async fn compact_tenant_on_range_workers(
    level2_workers: usize,
) -> (
    Arc<MemoryStore>,
    String,
    BTreeSet<String>,
    tempfile::TempDir,
) {
    let mem = Arc::new(MemoryStore::new());
    let writers = seed_two_level_bucket(mem.as_ref()).await;
    let scratch = tempfile::tempdir().expect("scratch dir");
    let mut out: Vec<u8> = Vec::new();
    let report = compact_tenant_to(
        &mut out,
        mem.clone(),
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(1),
        Some(HOUR_OLD),
        Some(HOUR_OLD),
        false,
        None,
        Some(TWO_LEVEL_PART_TARGET),
        None,
        None,
        TWO_LEVEL_UNITS as usize,
        None,
        Some(TWO_LEVEL_HOST_MEMORY),
        now_ns(),
        &ClaimOptions::fresh(),
        &ScratchOptions {
            scratch_dir: Some(scratch.path().to_path_buf()),
            level1_workers: Some(1),
            level2_workers: Some(level2_workers),
            range_records: Some(TWO_LEVEL_RANGE_RECORDS),
            geometry_floor_decoded_rows: Some(0),
            ..ScratchOptions::default()
        },
    )
    .await
    .expect("compact-tenant exits zero");
    let text = String::from_utf8(out).expect("utf-8");
    assert_eq!(report.compacted, 1, "{text}");
    let line = text
        .lines()
        .find(|line| line.starts_with(&format!("shard={TWO_LEVEL_SHARD} hour={HOUR_OLD} ")))
        .expect("the bucket's line")
        .to_string();
    (mem, line, writers, scratch)
}

/// The two-level bucket's compaction records and their part keys,
/// reconstructed from each record.
async fn two_level_records(
    store: &dyn ObjectStoreBackend,
) -> Vec<(ravel_proto::commit::v1::CompactionRecord, Vec<String>)> {
    let bucket =
        ravel_maintain::Bucket::new(tenant_hash(), Signal::Logs, TWO_LEVEL_SHARD, HOUR_OLD);
    let listing = ravel_maintain::read::list_bucket(store, &bucket)
        .await
        .expect("list bucket");
    let mut records = Vec::new();
    for key in listing.compaction_record_keys {
        let got = store.get(&key, GetRange::Full).await.expect("get record");
        let rec = record::decode_compaction(&got.data).expect("decode record");
        let part_keys = rec
            .parts
            .iter()
            .map(|part| keys::reconstruct_l1_part_key(&rec, part).expect("part key"))
            .collect();
        records.push((rec, part_keys));
    }
    records
}

/// ADR-3853 phase B through the shipping entry point, `maintain
/// compact-tenant`, run once at `--level2-workers 2` and once at 1.
///
/// At 2 workers: `--level2-workers 2` reaches the merge, level 2 cuts the
/// fixture into 4 ranges at `--range-records 30000`, and the bucket's line
/// names the workers and ranges the merge ran with. The one compaction record
/// names every input, every part it lists is on the store, the part indexes
/// come from the ranges' proportional windows (not `0, 1, 2, ...`), and the
/// scratch directory holds no unit subdirectory afterwards.
///
/// The range cut does not depend on the worker count: the fixture at
/// `--level2-workers 1` publishes the same part keys, so the same bytes, as at
/// 2.
///
/// Distinguishing: with `build_compactor_config` dropping
/// `scratch.level2_workers`, the derived count (1 at a core share of 1) is on
/// the 2-worker line and its `ends_with` assertion fails. With the two runs on
/// different `--range-records` the part key sets differ and the final
/// `assert_eq!` fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compact_tenant_runs_level_2_on_range_workers_with_the_same_parts_at_any_count() {
    let (mem, line, writers, scratch) = compact_tenant_on_range_workers(2).await;
    assert!(line.contains(" outcome=Compacted "), "{line}");
    assert!(
        line.ends_with(&format!(
            " publish=Published route=two_level level1_groups=5 level1_workers=1 level2_workers=2 \
             level2_ranges={TWO_LEVEL_RANGES} part_put_retries=0"
        )),
        "{line}"
    );
    assert!(
        line.ends_with(&format!(
            " level2_workers=2 level2_ranges={TWO_LEVEL_RANGES} part_put_retries=0"
        )),
        "{line}"
    );

    let records = two_level_records(mem.as_ref()).await;
    assert_eq!(records.len(), 1);
    let (rec, part_keys) = &records[0];
    let inputs: BTreeSet<String> = rec
        .inputs
        .iter()
        .map(|input| input.writer_id.clone())
        .collect();
    assert_eq!(inputs, writers);
    assert!(!part_keys.is_empty());
    for key in part_keys {
        mem.head(key)
            .await
            .expect("every part the record lists is on the store");
    }
    let indexes: Vec<u32> = rec.parts.iter().map(|part| part.part_index).collect();
    assert!(
        indexes.windows(2).any(|pair| pair[1] > pair[0] + 1),
        "part indexes come from the ranges' windows, not a contiguous run: {indexes:?}"
    );
    assert_eq!(
        scratch_entries(scratch.path()),
        Vec::<std::path::PathBuf>::new()
    );

    let (one, line_one, _, _scratch_one) = compact_tenant_on_range_workers(1).await;
    assert!(
        line_one.ends_with(&format!(
            " level2_workers=1 level2_ranges={TWO_LEVEL_RANGES} part_put_retries=0"
        )),
        "{line_one}"
    );
    let keys_one = two_level_records(one.as_ref()).await;
    assert_eq!(keys_one.len(), 1);
    assert_eq!(keys_one[0].1, *part_keys);
}

/// The line reports the level-2 workers the merge ran with, not the flag: a
/// `--level2-workers` above the range count is capped at the range count.
///
/// Distinguishing: with `two_level_figures` printing the configured count
/// instead of the ledger's, the line reads `level2_workers=8` and the
/// assertion fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compact_tenant_reports_the_capped_level2_worker_count() {
    let (_, line, _, _scratch) = compact_tenant_on_range_workers(8).await;
    assert!(
        line.ends_with(&format!(
            " level2_workers={TWO_LEVEL_RANGES} level2_ranges={TWO_LEVEL_RANGES} part_put_retries=0"
        )),
        "{line}"
    );
}

/// A zero `--scratch-max-bytes`, `--level1-workers`, `--level2-workers`,
/// `--run-block-records` or `--range-records`, any of the first four or
/// `--scatter` without `--scratch-dir`, `--scatter-scratch-need-percent`
/// without `--scatter`, a need percent below 100, and
/// `--scatter-spill-workers` or `--scatter-group-memory-bytes` at zero or
/// without `--scatter`, is refused with the typed error before any store
/// request.
///
/// Distinguishing: without the `ScratchOptions::validate` call in
/// `build_compactor_config` each case runs on and the `expect_err` fails.
#[tokio::test]
async fn invalid_scratch_options_are_refused_before_any_store_request() {
    let dir = Some(std::path::PathBuf::from("/nonexistent/scratch"));
    for (scratch, want) in [
        (
            ScratchOptions {
                scratch_max_bytes: Some(1 << 30),
                ..ScratchOptions::default()
            },
            CompactorKnobError::ScratchMaxBytesWithoutDir,
        ),
        (
            ScratchOptions {
                level1_workers: Some(2),
                ..ScratchOptions::default()
            },
            CompactorKnobError::Level1WorkersWithoutDir,
        ),
        (
            ScratchOptions {
                scratch_dir: dir.clone(),
                scratch_max_bytes: Some(0),
                ..ScratchOptions::default()
            },
            CompactorKnobError::ZeroScratchMaxBytes,
        ),
        (
            ScratchOptions {
                scratch_dir: dir.clone(),
                level1_workers: Some(0),
                ..ScratchOptions::default()
            },
            CompactorKnobError::ZeroLevel1Workers,
        ),
        (
            ScratchOptions {
                level2_workers: Some(2),
                ..ScratchOptions::default()
            },
            CompactorKnobError::Level2WorkersWithoutDir,
        ),
        (
            ScratchOptions {
                run_block_records: Some(1024),
                ..ScratchOptions::default()
            },
            CompactorKnobError::RunBlockRecordsWithoutDir,
        ),
        (
            ScratchOptions {
                scratch_dir: dir.clone(),
                level2_workers: Some(0),
                ..ScratchOptions::default()
            },
            CompactorKnobError::ZeroLevel2Workers,
        ),
        (
            ScratchOptions {
                scratch_dir: dir.clone(),
                run_block_records: Some(0),
                ..ScratchOptions::default()
            },
            CompactorKnobError::ZeroRunBlockRecords,
        ),
        (
            ScratchOptions {
                range_records: Some(0),
                ..ScratchOptions::default()
            },
            CompactorKnobError::ZeroRangeRecords,
        ),
        (
            ScratchOptions {
                scatter: true,
                ..ScratchOptions::default()
            },
            CompactorKnobError::ScatterWithoutDir,
        ),
        (
            ScratchOptions {
                scratch_dir: dir.clone(),
                scatter_scratch_need_percent: Some(200),
                ..ScratchOptions::default()
            },
            CompactorKnobError::ScatterNeedPercentWithoutScatter,
        ),
        (
            ScratchOptions {
                scratch_dir: dir.clone(),
                scatter: true,
                scatter_scratch_need_percent: Some(99),
                ..ScratchOptions::default()
            },
            CompactorKnobError::ScatterNeedPercentBelowHundred(99),
        ),
        (
            ScratchOptions {
                scratch_dir: dir.clone(),
                scatter_spill_workers: Some(4),
                ..ScratchOptions::default()
            },
            CompactorKnobError::ScatterSpillWorkersWithoutScatter,
        ),
        (
            ScratchOptions {
                scratch_dir: dir.clone(),
                scatter: true,
                scatter_spill_workers: Some(0),
                ..ScratchOptions::default()
            },
            CompactorKnobError::ZeroScatterSpillWorkers,
        ),
        (
            ScratchOptions {
                scratch_dir: dir.clone(),
                scatter_group_memory_bytes: Some(1 << 30),
                ..ScratchOptions::default()
            },
            CompactorKnobError::ScatterGroupMemoryWithoutScatter,
        ),
        (
            ScratchOptions {
                scratch_dir: dir.clone(),
                scatter: true,
                scatter_group_memory_bytes: Some(0),
                ..ScratchOptions::default()
            },
            CompactorKnobError::ZeroScatterGroupMemory,
        ),
    ] {
        let store = CountingStore::new(Arc::new(MemoryStore::new()));
        let err = compact_two_level_bucket(store.clone(), &scratch)
            .await
            .expect_err("refused");
        assert_eq!(
            err.downcast_ref::<CompactorKnobError>(),
            Some(&want),
            "{scratch:?}: {err:#}"
        );
        assert_eq!(store.entries(), Vec::new(), "{scratch:?}");

        let store = CountingStore::new(Arc::new(MemoryStore::new()));
        let err = compact_tenant_to(
            &mut Vec::new(),
            store.clone(),
            MEMORY,
            TENANT,
            SignalArg::Logs,
            Some(1),
            None,
            None,
            false,
            None,
            None,
            None,
            None,
            1,
            None,
            None,
            now_ns(),
            &ClaimOptions::fresh(),
            &scratch,
        )
        .await
        .expect_err("refused");
        assert_eq!(
            err.downcast_ref::<CompactorKnobError>(),
            Some(&want),
            "compact-tenant {scratch:?}: {err:#}"
        );
        assert_eq!(store.entries(), Vec::new(), "compact-tenant {scratch:?}");
    }
}

/// The binary refuses each invalid scratch flag set on both commands with
/// ravel-server's wording, as a failed run.
#[test]
fn compaction_binary_refuses_invalid_scratch_flags() {
    let cases: [(&[&str], &str); 16] = [
        (
            &["--scratch-max-bytes", "1073741824"],
            "--scratch-max-bytes has no effect without --scratch-dir",
        ),
        (
            &["--level1-workers", "2"],
            "--level1-workers has no effect without --scratch-dir",
        ),
        (
            &[
                "--scratch-dir",
                "/nonexistent/scratch",
                "--scratch-max-bytes",
                "0",
            ],
            "--scratch-max-bytes must be greater than 0: a zero cap refuses every two-level merge",
        ),
        (
            &[
                "--scratch-dir",
                "/nonexistent/scratch",
                "--level1-workers",
                "0",
            ],
            "--level1-workers must be greater than 0",
        ),
        (
            &["--level2-workers", "2"],
            "--level2-workers has no effect without --scratch-dir",
        ),
        (
            &["--run-block-records", "1024"],
            "--run-block-records has no effect without --scratch-dir",
        ),
        (
            &[
                "--scratch-dir",
                "/nonexistent/scratch",
                "--level2-workers",
                "0",
            ],
            "--level2-workers must be greater than 0",
        ),
        (
            &[
                "--scratch-dir",
                "/nonexistent/scratch",
                "--run-block-records",
                "0",
            ],
            "--run-block-records must be greater than 0",
        ),
        (
            &["--range-records", "0"],
            "--range-records must be greater than 0",
        ),
        (
            &["--scatter"],
            "--scatter has no effect without --scratch-dir",
        ),
        (
            &[
                "--scratch-dir",
                "/nonexistent/scratch",
                "--scatter-scratch-need-percent",
                "200",
            ],
            "--scatter-scratch-need-percent has no effect without --scatter",
        ),
        (
            &[
                "--scratch-dir",
                "/nonexistent/scratch",
                "--scatter",
                "--scatter-scratch-need-percent",
                "99",
            ],
            "--scatter-scratch-need-percent must be at least 100, got 99",
        ),
        (
            &[
                "--scratch-dir",
                "/nonexistent/scratch",
                "--scatter-spill-workers",
                "4",
            ],
            "--scatter-spill-workers has no effect without --scatter",
        ),
        (
            &[
                "--scratch-dir",
                "/nonexistent/scratch",
                "--scatter",
                "--scatter-spill-workers",
                "0",
            ],
            "--scatter-spill-workers must be greater than 0",
        ),
        (
            &[
                "--scratch-dir",
                "/nonexistent/scratch",
                "--scatter-group-memory-bytes",
                "1073741824",
            ],
            "--scatter-group-memory-bytes has no effect without --scatter",
        ),
        (
            &[
                "--scratch-dir",
                "/nonexistent/scratch",
                "--scatter",
                "--scatter-group-memory-bytes",
                "0",
            ],
            "--scatter-group-memory-bytes must be greater than 0",
        ),
    ];
    let commands: [&[&str]; 2] = [
        &["compact-bucket", "--shard", "0", "--hour", "1"],
        &["compact-tenant", "--shards", "1"],
    ];
    for command in commands {
        for (flags, message) in cases {
            let output = std::process::Command::new(env!("CARGO_BIN_EXE_ravel-cli"))
                .args(["--store", "memory", "maintain"])
                .args(command)
                .args(["--tenant", TENANT, "--signal", "logs"])
                .args(flags)
                .output()
                .expect("ravel-cli runs");
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                !output.status.success(),
                "{command:?} {flags:?} must fail: {stderr}"
            );
            assert!(stderr.contains(message), "{command:?} {flags:?}: {stderr}");
        }
    }
}

/// The published segment keys under the tenant prefix.
async fn segment_keys(store: &dyn ObjectStoreBackend) -> Vec<String> {
    all_keys(store)
        .await
        .into_iter()
        .filter(|key| key.contains("/l1/") && key.ends_with(".rseg"))
        .collect()
}

/// The two-level fixture's scratch options with `--scatter` set to `scatter`,
/// in `dir`.
fn scatter_options(dir: &std::path::Path, scatter: bool) -> ScratchOptions {
    ScratchOptions {
        scratch_dir: Some(dir.to_path_buf()),
        level1_workers: Some(1),
        merge_resident_ceiling_bytes: Some(two_level_ceiling()),
        geometry_floor_decoded_rows: Some(0),
        scatter,
        ..ScratchOptions::default()
    }
}

/// The report line that follows `outcome: Compacted` in a compact-bucket
/// report.
fn route_line(text: &str) -> &str {
    text.split_once("\noutcome: Compacted\n")
        .and_then(|(_, tail)| tail.lines().next())
        .unwrap_or_else(|| panic!("no Compacted outcome: {text}"))
}

/// The fixture's L0 inputs' stored bytes.
async fn two_level_stored_bytes(store: &dyn ObjectStoreBackend) -> u64 {
    let bucket =
        ravel_maintain::Bucket::new(tenant_hash(), Signal::Logs, TWO_LEVEL_SHARD, HOUR_OLD);
    let listing = ravel_maintain::read::list_bucket(store, &bucket)
        .await
        .expect("list bucket");
    let mut stored = 0;
    for key in listing.commit_keys {
        let got = store.get(&key, GetRange::Full).await.expect("get record");
        stored += record::decode(&got.data)
            .expect("decode record")
            .object_size;
    }
    stored
}

/// Issue #4976: `maintain compact-bucket --scatter` builds the two-level
/// fixture through the scatter route. The report's route line says scatter
/// with the bucket's 120,000 records as `scatter_rows`, and no two-level
/// figures, and the published segment keys are those the same bucket
/// publishes without `--scatter` in a second store, where the line says
/// two_level.
///
/// Distinguishing: with `route_fields` printing the two-level figures for a
/// unit the route built (its first condition reading
/// `report.level1_groups > 0 || report.scatter_rows > 0`), or with no route
/// line, the first assertion fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compact_bucket_with_scatter_builds_the_bucket_through_the_route() {
    let records = u64::from(TWO_LEVEL_INPUTS * TWO_LEVEL_RECORDS_PER_INPUT);
    let scatter_store = Arc::new(MemoryStore::new());
    let writers = seed_two_level_bucket(scatter_store.as_ref()).await;
    let scratch = tempfile::tempdir().expect("scratch dir");
    let text = compact_two_level_bucket(
        scatter_store.clone(),
        &scatter_options(scratch.path(), true),
    )
    .await
    .expect("compact-bucket exits zero");
    assert_eq!(
        route_line(&text),
        format!("route: scatter scatter_rows={records}"),
        "{text}"
    );
    assert!(text.contains("\npublish: Published\n"), "{text}");
    assert!(
        text.contains(
            "\nlevel_split: null (the scatter route built the merge, which has no levels)\n"
        ),
        "{text}"
    );
    assert_eq!(
        two_level_record_inputs(scatter_store.as_ref()).await,
        vec![writers]
    );
    assert_eq!(
        scratch_entries(scratch.path()),
        Vec::<std::path::PathBuf>::new()
    );

    let two_level_store = Arc::new(MemoryStore::new());
    seed_two_level_bucket(two_level_store.as_ref()).await;
    let scratch = tempfile::tempdir().expect("scratch dir");
    let two_level = compact_two_level_bucket(
        two_level_store.clone(),
        &scatter_options(scratch.path(), false),
    )
    .await
    .expect("compact-bucket exits zero");
    assert_eq!(
        route_line(&two_level),
        "route: two_level level1_groups=5 level1_workers=1 level2_workers=1 level2_ranges=1",
        "{two_level}"
    );
    let keys = segment_keys(scatter_store.as_ref()).await;
    assert!(!keys.is_empty(), "{text}");
    assert_eq!(keys, segment_keys(two_level_store.as_ref()).await);
}

/// A bucket the scatter route refuses is built by the two-level merge, and
/// the route line names the refusal: a stored-size target below the memory
/// split target refuses before any read, so the line says two_level with
/// `fallback_reason=stored_target_below_memory` and the unit's records as
/// `fallback_rows`, and the published segment keys are those the same bucket
/// publishes at the same targets without `--scatter`.
///
/// Distinguishing: with the compact-bucket route line taken from the flag
/// (`if config.rlog_scatter_route` printing `scatter`) instead of from the
/// run's ledger report, the first assertion fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compact_bucket_with_scatter_reports_a_fallback_and_publishes_the_two_level_segments() {
    let records = u64::from(TWO_LEVEL_INPUTS * TWO_LEVEL_RECORDS_PER_INPUT);
    let stored_target = Some(TWO_LEVEL_PART_TARGET / 2);
    let run = |store: Arc<MemoryStore>, scratch: ScratchOptions| async move {
        let mut out: Vec<u8> = Vec::new();
        compact_to(
            &mut out,
            store,
            MEMORY,
            TENANT,
            SignalArg::Logs,
            TWO_LEVEL_SHARD,
            HOUR_OLD,
            false,
            None,
            Some(TWO_LEVEL_PART_TARGET),
            stored_target,
            None,
            Some(TWO_LEVEL_HOST_MEMORY),
            FixedClock::new(now_ns()),
            &ClaimOptions::fresh(),
            &scratch,
        )
        .await
        .expect("compact-bucket exits zero");
        String::from_utf8(out).expect("utf-8")
    };
    let figures = "level1_groups=5 level1_workers=1 level2_workers=1 level2_ranges=1";

    let fallback_store = Arc::new(MemoryStore::new());
    let writers = seed_two_level_bucket(fallback_store.as_ref()).await;
    let scratch = tempfile::tempdir().expect("scratch dir");
    let text = run(
        fallback_store.clone(),
        scatter_options(scratch.path(), true),
    )
    .await;
    assert_eq!(
        route_line(&text),
        format!(
            "route: two_level {figures} fallback_reason=stored_target_below_memory \
             fallback_rows={records}"
        ),
        "{text}"
    );
    assert!(
        text.contains("\nlevel_split: null (the scatter route refused the merge before"),
        "{text}"
    );
    assert_eq!(
        two_level_record_inputs(fallback_store.as_ref()).await,
        vec![writers]
    );

    let two_level_store = Arc::new(MemoryStore::new());
    seed_two_level_bucket(two_level_store.as_ref()).await;
    let scratch = tempfile::tempdir().expect("scratch dir");
    let two_level = run(
        two_level_store.clone(),
        scatter_options(scratch.path(), false),
    )
    .await;
    assert_eq!(
        route_line(&two_level),
        format!("route: two_level {figures}"),
        "{two_level}"
    );
    let keys = segment_keys(fallback_store.as_ref()).await;
    assert!(!keys.is_empty(), "{text}");
    assert_eq!(keys, segment_keys(two_level_store.as_ref()).await);
}

/// `--scatter-scratch-need-percent` reaches the route's admission and not the
/// two-level merge's. Under a `--scratch-max-bytes` of 1.5 times the inputs'
/// stored bytes, 100 is admitted and the route builds the bucket; 200 asks
/// for more than the cap, so the route refuses it as `scratch_headroom` and
/// the two-level merge, admitted at its own 130 percent, builds it.
///
/// Distinguishing: with `build_compactor_config` not setting
/// `rlog_scatter_scratch_need_percent`, 200 runs at the default 130, is
/// admitted, and the second assertion fails on a scatter line; with the
/// route reading `scratch_need_percent()` instead of the field the same
/// happens.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_scatter_need_percent_reaches_the_route_admission() {
    let records = u64::from(TWO_LEVEL_INPUTS * TWO_LEVEL_RECORDS_PER_INPUT);
    let mut lines = Vec::new();
    for percent in [100, 200] {
        let mem = Arc::new(MemoryStore::new());
        seed_two_level_bucket(mem.as_ref()).await;
        let cap = two_level_stored_bytes(mem.as_ref()).await * 3 / 2;
        let scratch = tempfile::tempdir().expect("scratch dir");
        let text = compact_two_level_bucket(
            mem.clone(),
            &ScratchOptions {
                scratch_max_bytes: Some(cap),
                scatter_scratch_need_percent: Some(percent),
                ..scatter_options(scratch.path(), true)
            },
        )
        .await
        .expect("compact-bucket exits zero");
        assert!(text.contains("\npublish: Published\n"), "{text}");
        lines.push(route_line(&text).to_string());
    }
    assert_eq!(lines[0], format!("route: scatter scatter_rows={records}"));
    assert_eq!(
        lines[1],
        format!(
            "route: two_level level1_groups=5 level1_workers=1 level2_workers=1 \
             level2_ranges=1 fallback_reason=scratch_headroom fallback_rows={records}"
        )
    );
}

/// compact-tenant over the two-level fixture with `scratch`, at the fixture's
/// unit count, returning the bucket's line and the report text.
async fn compact_tenant_two_level(
    mem: Arc<MemoryStore>,
    scratch: &ScratchOptions,
) -> (String, String) {
    let mut out: Vec<u8> = Vec::new();
    compact_tenant_to(
        &mut out,
        mem,
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(1),
        Some(HOUR_OLD),
        Some(HOUR_OLD),
        false,
        None,
        Some(TWO_LEVEL_PART_TARGET),
        None,
        None,
        TWO_LEVEL_UNITS as usize,
        None,
        Some(TWO_LEVEL_HOST_MEMORY),
        now_ns(),
        &ClaimOptions::fresh(),
        scratch,
    )
    .await
    .expect("compact-tenant exits zero");
    let text = String::from_utf8(out).expect("utf-8");
    let line = text
        .lines()
        .find(|line| line.starts_with(&format!("shard={TWO_LEVEL_SHARD} hour={HOUR_OLD} ")))
        .expect("the bucket's line")
        .to_string();
    (line, text)
}

/// `maintain compact-tenant --scatter` names the route on the bucket's line
/// and sums the scatter and fallback rows in the summary: the scatter route
/// builds the bucket (`route=scatter scatter_rows=120000`, summary
/// `scatter_rows: 120000` and `fallback_rows: 0`), and under a cap the
/// route's 200 percent need does not fit the two-level merge builds it
/// (`route=two_level ... fallback_reason=scratch_headroom`, summary
/// `scatter_rows: 0` and `fallback_rows: 120000`).
///
/// Distinguishing: with `emit_bucket_outcome` not summing the ledger's rows
/// into the report, the summary assertions fail; with the bucket line
/// printing the two-level figures for a scatter unit, the first fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compact_tenant_with_scatter_reports_the_route_and_sums_its_rows() {
    let records = u64::from(TWO_LEVEL_INPUTS * TWO_LEVEL_RECORDS_PER_INPUT);
    let mem = Arc::new(MemoryStore::new());
    seed_two_level_bucket(mem.as_ref()).await;
    let scratch = tempfile::tempdir().expect("scratch dir");
    let (line, text) = compact_tenant_two_level(
        mem,
        &ScratchOptions {
            merge_resident_ceiling_bytes: None,
            ..scatter_options(scratch.path(), true)
        },
    )
    .await;
    assert!(
        line.ends_with(&format!(
            " outcome=Compacted parts=4 publish=Published route=scatter \
             scatter_rows={records} part_put_retries=0"
        )),
        "{text}"
    );
    assert_eq!(
        (
            text.lines()
                .filter(|l| *l == format!("scatter_rows: {records}"))
                .count(),
            text.lines().filter(|l| *l == "fallback_rows: 0").count(),
        ),
        (1, 1),
        "{text}"
    );

    let mem = Arc::new(MemoryStore::new());
    seed_two_level_bucket(mem.as_ref()).await;
    let cap = two_level_stored_bytes(mem.as_ref()).await * 3 / 2;
    let scratch = tempfile::tempdir().expect("scratch dir");
    let (line, text) = compact_tenant_two_level(
        mem,
        &ScratchOptions {
            merge_resident_ceiling_bytes: None,
            scratch_max_bytes: Some(cap),
            scatter_scratch_need_percent: Some(200),
            ..scatter_options(scratch.path(), true)
        },
    )
    .await;
    assert!(
        line.ends_with(&format!(
            " publish=Published route=two_level level1_groups=5 level1_workers=1 \
             level2_workers=1 level2_ranges=1 fallback_reason=scratch_headroom \
             fallback_rows={records} part_put_retries=0"
        )),
        "{text}"
    );
    assert_eq!(
        (
            text.lines().filter(|l| *l == "scatter_rows: 0").count(),
            text.lines()
                .filter(|l| *l == format!("fallback_rows: {records}"))
                .count(),
        ),
        (1, 1),
        "{text}"
    );
}
