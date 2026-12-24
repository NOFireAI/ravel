//! A `sys/compat` refusal that starts while a `migrate` walk runs (ADR-4233
//! decision 6, issue #5396): the walk stops at the refused bucket and its
//! failure carries the report of what it did before.
//!
//! In a binary of its own because each case adds to the process-wide refusal
//! counter, which other tests compare exactly.
#![allow(clippy::expect_used)]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

use bytes::Bytes;
use common::*;
use ravel_catalog::compat::{
    COMPAT_FORMAT_VERSION, COMPAT_VIEW_HORIZON_NS, CompatClock, CompatKeys, CompatView,
    FAMILY_COMPACTION_RECORD, FAMILY_RSEG, activate_family, create_compat, update_compat,
};
use ravel_catalog::{AbsentPolicy, provisioning_key, validate_or_adopt};
use ravel_commit::record;
use ravel_maintain::migrate::migrate_family_with_reencode_config;
use ravel_maintain::{
    CompactorConfig, FamilyVersions, FixedClock, MaintainCompatPolicy, MaintainError,
    MigrateBudget, compact_bucket, migrate_family, read,
};
use ravel_object_store::fault::{FaultKind, FaultPlan, FaultStore, Op, Rule, ScriptedFault};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError, list_all,
};
use ravel_proto::sys::v1 as sysproto;
use ravel_segment::VERSION_V7;
use ravel_types::Signal;
use uuid::Uuid;

const T0: i64 = 1_800_000_000_000_000_000;
const TARGET: u32 = VERSION_V7 as u32;

struct ManualClock(AtomicI64);

impl CompatClock for ManualClock {
    fn now_unix_ns(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

fn compat_keys() -> CompatKeys {
    CompatKeys::from_file_keys(&[[7; 32]]).expect("one key")
}

/// What changes for a run once its first re-encoded bucket is published.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Midway {
    ViewGoesStale,
    FenceConflicts,
    TargetMoves,
    LifetimeDrops,
}

/// Runs `midway` once, right after the first compaction record is PUT.
struct MidwayStore {
    inner: Arc<FaultStore<MemoryStore>>,
    view: CompatView,
    clock: Arc<ManualClock>,
    midway: Midway,
    fired: AtomicBool,
}

impl MidwayStore {
    async fn midway(&self) {
        let store = self.inner.inner();
        let activate = |family, version| async move {
            activate_family(store, &compat_keys(), family, version, "test", T0)
                .await
                .expect("activate");
        };
        match self.midway {
            Midway::ViewGoesStale => {
                self.clock
                    .0
                    .fetch_add(COMPAT_VIEW_HORIZON_NS, Ordering::SeqCst);
                return;
            }
            // The new activation owes the bucket a fence.
            Midway::FenceConflicts => activate(FAMILY_COMPACTION_RECORD, 3).await,
            Midway::TargetMoves => activate(FAMILY_RSEG, TARGET + 1).await,
            Midway::LifetimeDrops => {
                update_compat(store, &compat_keys(), |record| {
                    record.max_publish_lifetime_ns = 1;
                    Ok(())
                })
                .await
                .expect("update sys/compat");
            }
        }
        self.view.refresh().await.expect("refresh");
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for MidwayStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        let put = self.inner.put(key, data, opts).await;
        let record = key.contains("/l1.") && key.ends_with(".cmt");
        if record && !self.fired.swap(true, Ordering::SeqCst) {
            self.midway().await;
        }
        put
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.inner.get(key, range).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.inner.head(key).await
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.inner.list(prefix, page).await
    }

    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.inner.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            multipart: false,
            ..self.inner.capabilities()
        }
    }
}

async fn compaction_records(store: &dyn ObjectStoreBackend, hour: u32) -> Vec<String> {
    read::list_bucket(store, &bucket_at(hour))
        .await
        .expect("list bucket")
        .compaction_record_keys
}

/// Compact `hour` and stamp its record's parts one version below [`TARGET`]:
/// a bucket the re-encode exists for.
async fn seed_below_target(store: &dyn ObjectStoreBackend, hour: u32) {
    for writer in [1u64, 2] {
        let spec = InputSpec::new_at(
            hour,
            Uuid::from_u128(u128::from(writer)),
            1,
            writer,
            vec![raw_series("m", &[("w", "x")], &[(1_000, 1.0)])],
        );
        seed_input(store, &spec).await;
    }
    compact_bucket(
        store,
        &FixedClock::new(i64::from(hour + 3) * NS_PER_HOUR),
        &CompactorConfig::default(),
        &bucket_at(hour),
    )
    .await
    .expect("compact");
    let [key] = compaction_records(store, hour)
        .await
        .try_into()
        .expect("one record");
    let bytes = store.get(&key, GetRange::Full).await.expect("record").data;
    let mut rec = record::decode_compaction(&bytes).expect("decode");
    for part in &mut rec.parts {
        part.segment_format_version = TARGET - 1;
    }
    store
        .put(&key, record::encode_compaction(&rec), PutOptions::default())
        .await
        .expect("stamp the record");
}

/// The store of one case and the config its re-encodes run under.
async fn case(midway: Midway) -> (MidwayStore, CompactorConfig) {
    let mut plan = FaultPlan::empty();
    if midway == Midway::FenceConflicts {
        plan = plan.with_rule(
            Rule::new(Op::Put, ScriptedFault::FailedConditionalWrite)
                .with_key_contains(provisioning_key(&tenant_hash(), Signal::Metrics)),
        );
    }
    let inner = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    let mem = inner.inner();
    validate_or_adopt(
        mem,
        &tenant_hash(),
        Signal::Metrics,
        SHARD + 1,
        1,
        AbsentPolicy::CreateFromConfig,
    )
    .await
    .expect("provision");
    seed_below_target(mem, HOUR).await;
    seed_below_target(mem, HOUR + 1).await;
    let family = |family: &str, active_write_version| sysproto::CompatFamily {
        family: family.to_string(),
        active_write_version,
        ..Default::default()
    };
    create_compat(
        mem,
        &compat_keys(),
        sysproto::CompatRecord {
            format_version: COMPAT_FORMAT_VERSION,
            baseline_release_minor: 34,
            families: vec![
                family(FAMILY_RSEG, TARGET),
                family(FAMILY_COMPACTION_RECORD, 2),
            ],
            max_publish_lifetime_ns: NS_PER_HOUR,
            ..Default::default()
        },
    )
    .await
    .expect("create sys/compat");
    let clock = Arc::new(ManualClock(AtomicI64::new(T0)));
    let view = CompatView::new(inner.clone(), compat_keys(), clock.clone());
    view.refresh().await.expect("refresh");
    // One version above the target, so that activating it is a target that
    // moved rather than a version this build cannot write.
    let policy = MaintainCompatPolicy::new(view.clone(), clock.clone()).with_family(
        FAMILY_RSEG,
        FamilyVersions {
            writable: vec![VERSION_V7, VERSION_V7 + 1],
            baseline: VERSION_V7,
        },
    );
    let store = MidwayStore {
        inner,
        view,
        clock,
        midway,
        fired: AtomicBool::new(false),
    };
    let config = CompactorConfig {
        reencode_writer_enabled: true,
        compat_policy: Some(policy),
        ..CompactorConfig::default()
    };
    (store, config)
}

fn reason(err: &MaintainError) -> &'static str {
    match err {
        MaintainError::CompatRefused { refusal, .. } => refusal.reason(),
        other => panic!("expected a compat refusal, got {other:?}"),
    }
}

/// Each refusal that can start while a walk runs stops it at the second bucket
/// with the report of the first. No cursor is written and the second bucket is
/// untouched. `migrate_family`, which background migrate calls, fails with the
/// refusal itself.
///
/// Shown failing when the walk returns the refusal through
/// `MigrateFailure::from`: `stopped` is then `None`.
#[tokio::test]
async fn a_compat_refusal_midwalk_carries_the_partial_report() {
    let clock = FixedClock::new(i64::from(HOUR + 4) * NS_PER_HOUR);
    for (midway, want) in [
        (Midway::ViewGoesStale, "view_stale"),
        (Midway::FenceConflicts, "fence_failed"),
        (Midway::TargetMoves, "target_not_active"),
        (Midway::LifetimeDrops, "publish_lifetime_above_compat"),
    ] {
        let (store, config) = case(midway).await;
        let failure = migrate_family_with_reencode_config(
            &store,
            &clock,
            &CompactorConfig {
                compat_policy: None,
                ..config.clone()
            },
            &config,
            tenant_hash(),
            Signal::Metrics,
            FAMILY_RSEG,
            TARGET,
            SHARD + 1,
            MigrateBudget::unlimited(),
            "test",
        )
        .await
        .expect_err("refused");

        assert!(store.fired.load(Ordering::SeqCst), "{want}");
        assert_eq!(reason(&failure.error), want);
        let conflicts = store
            .inner
            .fault_count(Op::Put, FaultKind::FailedConditionalWrite);
        assert_eq!(conflicts > 0, midway == Midway::FenceConflicts, "{want}");
        let stop = failure.stopped.expect("the walk had begun");
        assert_eq!((stop.shard, stop.ingest_hour), (SHARD, HOUR + 1), "{want}");
        assert_eq!(stop.held, Vec::new(), "{want}");
        let report = &stop.report;
        assert_eq!(
            (report.buckets_examined, report.buckets_migrated),
            (2, 1),
            "{want}: {report:?}"
        );
        assert!(!report.walk_complete, "{want}: {report:?}");
        assert_eq!(report.cursor_advanced_to, None, "{want}");
        assert_eq!(report.verification, None, "{want}");
        let mem = store.inner.inner();
        assert_eq!(compaction_records(mem, HOUR).await.len(), 2, "{want}");
        assert_eq!(compaction_records(mem, HOUR + 1).await.len(), 1, "{want}");
        let keys = list_all(mem, "t/").await.expect("list");
        assert!(
            !keys.iter().any(|meta| meta.key.ends_with("/cursor")),
            "{want}: {keys:?}"
        );

        let (store, config) = case(midway).await;
        let err = migrate_family(
            &store,
            &clock,
            &config,
            tenant_hash(),
            Signal::Metrics,
            FAMILY_RSEG,
            TARGET,
            SHARD + 1,
            MigrateBudget::unlimited(),
            "test",
        )
        .await
        .expect_err("refused");
        assert_eq!(reason(&err), want);
    }
}
