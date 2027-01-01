//! The request counts behind the formulas of docs/guides/cost-model.md,
//! "Worked example", at shapes other than the one that was measured on S3.
//!
//! Every expected figure is a literal. The formulas beside the tables are over
//! M (tenants maintained), T (tenant prefixes in the bucket), G (signals each
//! tenant sends), S (shards), P (processes) and L (LISTs for one recent hour of
//! one shard, added up over the signals sent: 3 for metrics, 3 for spans, 4 for
//! logs). A row marked MISSED holds the count, and names the prediction that
//! the count contradicts.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;

use clap::Parser;
use ravel_catalog::{Catalog, CatalogConfig, decode_head};
use ravel_commit::keys;
use ravel_commit::publish::{self, RetryPolicy};
use ravel_commit::record::{self, NewCommitRecord};
use ravel_ingest::{
    AdmissionController, AdmissionLimits, DEFAULT_ADMISSION_RECONCILE_INTERVAL, reconcile_once,
};
use ravel_maintain::worker_set::{MaintainMembership, MaintainRecordKeys};
use ravel_maintain::{
    CompactionStore, CompactorConfig, FixedClock, MaintainMemo, MaintainReport, RetentionConfig,
    WorkerSet,
};
use ravel_object_store::instrument::{InstrumentedStore, StoreOp};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ForTask, GetRange, ObjectStoreBackend, StoreTask, list_all};
use ravel_server::FoldTaskConfig;
use ravel_server::fold::{self, FoldTickReport, RefoldQueue};
use ravel_server::maintain::{
    MaintenanceOwnershipMetrics, MaintenanceSafetyMetrics, run_discovery_cycle,
};
use ravel_server::tenant_discovery::TenantDiscoveryMetrics;
use ravel_types::{Signal, TenantHash, TenantId};
use uuid::Uuid;

const NS_PER_MIN: i64 = 60 * 1_000_000_000;
const NS_PER_HOUR: i64 = 60 * NS_PER_MIN;

/// The ingest hour the cycle under test runs in.
const NOW_HOUR: u32 = 500_000;

/// The hours that hold data, oldest first.
const HOURS: [u32; 3] = [NOW_HOUR - 2, NOW_HOUR - 1, NOW_HOUR];

/// Every signal a maintenance pass walks and the fold has a loop for, whether
/// or not a tenant sends it.
const LOOP_SIGNALS: [Signal; 3] = [Signal::Metrics, Signal::Logs, Signal::Spans];

type CountingStore = InstrumentedStore<MemoryStore>;

/// Calls per operation kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Calls {
    put: u64,
    get: u64,
    head: u64,
    list: u64,
    list_delimited: u64,
    delete: u64,
}

impl Calls {
    /// The calls of a cycle that only reads.
    const fn reads(list_delimited: u64, list: u64, get: u64) -> Self {
        Calls {
            put: 0,
            get,
            head: 0,
            list,
            list_delimited,
            delete: 0,
        }
    }

    /// One record per unit written and its prefix listed, and `get` siblings
    /// read.
    const fn record_cycle(put: u64, list: u64, get: u64) -> Self {
        Calls {
            put,
            ..Calls::reads(0, list, get)
        }
    }

    fn of(calls: impl Fn(StoreOp) -> u64) -> Self {
        Calls {
            put: calls(StoreOp::Put),
            get: calls(StoreOp::Get),
            head: calls(StoreOp::Head),
            list: calls(StoreOp::List),
            list_delimited: calls(StoreOp::ListDelimited),
            delete: calls(StoreOp::Delete),
        }
    }

    fn total(store: &CountingStore) -> Self {
        let snapshot = store.metrics().snapshot();
        Calls::of(|op| snapshot.op(op).calls)
    }

    fn of_task(store: &CountingStore, task: StoreTask) -> Self {
        let snapshot = store.metrics().task_snapshot(task);
        Calls::of(|op| snapshot.op(op).calls)
    }

    fn minus(self, before: Calls) -> Self {
        Calls {
            put: self.put - before.put,
            get: self.get - before.get,
            head: self.head - before.head,
            list: self.list - before.list,
            list_delimited: self.list_delimited - before.list_delimited,
            delete: self.delete - before.delete,
        }
    }

    fn plus(self, other: Calls) -> Self {
        Calls {
            put: self.put + other.put,
            get: self.get + other.get,
            head: self.head + other.head,
            list: self.list + other.list,
            list_delimited: self.list_delimited + other.list_delimited,
            delete: self.delete + other.delete,
        }
    }
}

/// When in the hour the two cycles of a run happen, one fold interval apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// Two minutes into the hour: none of the three hours is sealed, neither
    /// for a merge nor for a fold.
    NoneSealed,
    /// Thirty-five minutes into the hour: the oldest of the three is sealed for
    /// both. The first cycle has folded it, and one object per shard is too few
    /// to merge.
    OldestSealed,
}

impl Phase {
    /// The clock of the first cycle and of the one under test.
    fn cycles_ns(self) -> (i64, i64) {
        let minute = match self {
            Phase::NoneSealed => 2,
            Phase::OldestSealed => 35,
        };
        let second = hour_start_ns(NOW_HOUR) + minute * NS_PER_MIN;
        (second - 5 * NS_PER_MIN, second)
    }
}

struct Shape {
    name: &'static str,
    served: &'static [&'static str],
    unserved: &'static [&'static str],
    signals: &'static [Signal],
    shards: u32,
    /// Maintenance pass, store task `maintenance`.
    maintenance: Calls,
    /// Maintenance pass, store task `compaction`, while no hour is sealed.
    compaction: Calls,
    /// Plain LISTs more under `compaction` once the oldest hour is sealed.
    sealed_hour_list: u64,
    /// One fold tick of each of the three signals.
    fold: Calls,
}

// Maintenance, `Calls::reads(delimited LIST, LIST, GET)`:
//   delimited LIST  predicted 1 + M(3S + 2)           A 15  B 17  C 23  D 15
//                   counted   1 + M(3S + 2(3 - G))    A 15  B 17  C 19  D 15
//   LIST            predicted from 1 + M(26 + 3SL)    A 111 B 137 C 233 D 111
//                   counted   2 + M(26 + 3SL)         A 112 B 138 C 234 D 112
//   GET             T + M(3S + 10)                    A 23  B 34  C 40  D 25
// Compaction: M delimited LISTs and M GETs, which no prediction named, and MGS
// LISTs with one hour sealed, where the prediction was "up to 3MGS".
// Fold: 3 delimited LISTs, M LISTs, 3(T + 4M) GETs.
const SHAPES: [Shape; 4] = [
    Shape {
        name: "A",
        served: &["cost-a"],
        unserved: &[],
        signals: &[Signal::Logs, Signal::Metrics],
        shards: 4,
        maintenance: Calls::reads(15, 112, 23),
        // MISSED: predicted nothing.
        compaction: Calls::reads(1, 0, 1),
        sealed_hour_list: 8,
        fold: Calls::reads(3, 1, 15),
    },
    Shape {
        name: "B",
        served: &["cost-a", "cost-b"],
        unserved: &[],
        signals: &[Signal::Logs, Signal::Metrics],
        shards: 2,
        maintenance: Calls::reads(17, 138, 34),
        // MISSED: predicted nothing.
        compaction: Calls::reads(2, 0, 2),
        sealed_hour_list: 8,
        fold: Calls::reads(3, 2, 30),
    },
    Shape {
        name: "C",
        served: &["cost-a", "cost-b"],
        unserved: &[],
        signals: &[Signal::Logs, Signal::Metrics, Signal::Spans],
        shards: 3,
        // MISSED: predicted 23 delimited LISTs.
        maintenance: Calls::reads(19, 234, 40),
        // MISSED: predicted nothing.
        compaction: Calls::reads(2, 0, 2),
        sealed_hour_list: 18,
        fold: Calls::reads(3, 2, 30),
    },
    Shape {
        name: "D",
        served: &["cost-a"],
        unserved: &["cost-x", "cost-y"],
        signals: &[Signal::Logs, Signal::Metrics],
        shards: 4,
        maintenance: Calls::reads(15, 112, 25),
        // MISSED: predicted nothing.
        compaction: Calls::reads(1, 0, 1),
        sealed_hour_list: 8,
        fold: Calls::reads(3, 1, 21),
    },
];

fn hour_start_ns(hour: u32) -> i64 {
    i64::from(hour) * NS_PER_HOUR
}

fn unix_ms(ns: i64) -> u64 {
    u64::try_from(ns / 1_000_000).expect("after the epoch")
}

/// The instant the objects of `hour` are committed at.
fn commit_ns(hour: u32) -> i64 {
    hour_start_ns(hour) + NS_PER_MIN
}

fn hashes(names: &[&str]) -> Vec<TenantHash> {
    names
        .iter()
        .map(|name| TenantId::new(*name).hash())
        .collect()
}

/// Commit one L0 object through the publish path a flush uses. The payload is
/// opaque.
async fn commit_object(
    store: &dyn ObjectStoreBackend,
    tenant: TenantHash,
    signal: Signal,
    shard: u32,
    hour: u32,
) {
    let created_unix_ns = commit_ns(hour);
    let payload = format!("{}-{signal:?}-{shard}-{hour}", tenant.to_hex()).into_bytes();
    let commit = record::build(NewCommitRecord {
        tenant_hash: tenant,
        signal,
        shard,
        writer_id: Uuid::from_u128(7),
        writer_epoch: 1,
        writer_seq: u64::from(hour),
        object_size: payload.len() as u64,
        content_hash: *blake3::hash(&payload).as_bytes(),
        sample_count: 1,
        series_count: 1,
        min_event_ts_ns: created_unix_ns,
        max_event_ts_ns: created_unix_ns,
        min_ingest_ts_ns: created_unix_ns,
        max_ingest_ts_ns: created_unix_ns,
        segment_format_version: 1,
        created_unix_ns,
        ingest_hour_bucket: hour,
    })
    .expect("valid commit record");
    let data_key = keys::reconstruct_data_key(&commit).expect("data key");
    publish::put_data_object(store, &data_key, bytes::Bytes::from(payload))
        .await
        .expect("put data object");
    publish::publish(store, &commit, &RetryPolicy::default())
        .await
        .expect("publish commit record");
}

/// One server process of `shape` over its own counting store.
struct Process<'a> {
    shape: &'a Shape,
    store: Arc<CountingStore>,
    fold_store: Arc<dyn ObjectStoreBackend>,
    maintenance_store: Arc<dyn ObjectStoreBackend>,
    catalog: Catalog,
    fold_config: FoldTaskConfig,
    worker: WorkerSet,
    memo: MaintainMemo,
    compactor: CompactorConfig,
    served: Vec<TenantHash>,
    all: Vec<TenantHash>,
    refold: RefoldQueue,
}

impl<'a> Process<'a> {
    fn new(shape: &'a Shape) -> Self {
        let store = Arc::new(InstrumentedStore::new(MemoryStore::new()));
        let fold_store = store.for_task(StoreTask::Fold);
        // From the command line, as the binary takes it: the metrics fold sends
        // its plain LIST only with both of these settings on.
        let fold_config = ravel_server::config::Cli::try_parse_from(["ravel-server"])
            .expect("the default command line parses")
            .fold_task_config();
        assert!(fold_config.build_key_index_leaves && fold_config.metrics_label_index);
        let catalog = Catalog::new(
            fold_store.clone(),
            CatalogConfig {
                shard_count: shape.shards,
                build_key_index_leaves: fold_config.build_key_index_leaves,
                metrics_label_index: fold_config.metrics_label_index,
                metrics_series_index: fold_config.metrics_series_index,
                ..ravel_server::query::server_catalog_config_base()
            },
        )
        .expect("catalog builds")
        .with_provisioning_enforcement();
        // `maintain::spawn` gives compactions a handle of their own, so their
        // calls are not in the `maintenance` figures of a ledger.
        let compactor = CompactorConfig {
            compaction_store: Some(CompactionStore(store.for_task(StoreTask::Compaction))),
            ..CompactorConfig::default()
        };
        let served = hashes(shape.served);
        let all = [served.clone(), hashes(shape.unserved)].concat();
        Process {
            shape,
            fold_store,
            maintenance_store: store.for_task(StoreTask::Maintenance),
            store,
            catalog,
            fold_config,
            worker: WorkerSet::with_defaults(hour_start_ns(NOW_HOUR - 3)),
            memo: MaintainMemo::new(compactor.interior_reverify_ns),
            compactor,
            served,
            all,
            refold: RefoldQueue::default(),
        }
    }

    /// Every `(tenant, signal, shard)` of the bucket that is sent data.
    fn units(&self) -> Vec<(TenantHash, Signal, u32)> {
        let mut units = Vec::new();
        for &tenant in &self.all {
            for &signal in self.shape.signals {
                units.extend((0..self.shape.shards).map(|shard| (tenant, signal, shard)));
            }
        }
        units
    }

    async fn commit_hours(&self, hours: &[u32]) {
        for (tenant, signal, shard) in self.units() {
            for &hour in hours {
                commit_object(self.store.as_ref(), tenant, signal, shard, hour).await;
            }
        }
    }

    async fn assert_every_unit_holds_its_hours(&self) {
        for (tenant, signal, shard) in self.units() {
            let prefix = keys::commit_shard_prefix(&tenant, signal, shard).expect("commit prefix");
            let mut found: Vec<u32> = list_all(self.store.inner(), &prefix)
                .await
                .expect("list commit records")
                .iter()
                .map(|meta| {
                    let hour = meta.key[prefix.len()..].split('/').next();
                    keys::parse_ingest_hour_string(hour.expect("an hour segment"))
                        .expect("an ingest hour")
                })
                .collect();
            found.sort_unstable();
            assert_eq!(
                found, HOURS,
                "shape {}: {signal:?} shard {shard} holds one commit per hour",
                self.shape.name
            );
        }
    }

    /// The first cycle folded each pair through the newest hour that `phase`
    /// has sealed.
    async fn assert_folded_through(&self, phase: Phase) {
        let sealed = match phase {
            Phase::NoneSealed => HOURS[0] - 1,
            Phase::OldestSealed => HOURS[0],
        };
        for tenant in &self.served {
            for signal in LOOP_SIGNALS {
                let key = format!("t/{}/catalog/{}/HEAD", tenant.to_hex(), signal.key_prefix());
                let head = self.store.inner().get(&key, GetRange::Full).await;
                let head = decode_head(&head.expect("a folded HEAD").data).expect("HEAD decodes");
                assert_eq!(head.watermark_hour, sealed, "{phase:?}: {signal:?}");
            }
        }
    }

    /// One maintenance pass over all tenants: its report, and its calls under
    /// the store tasks `maintenance` and `compaction`.
    async fn maintain(&mut self, now_ns: i64) -> (MaintainReport, Calls, Calls) {
        let name = self.shape.name;
        let discovery = TenantDiscoveryMetrics::default();
        let safety = MaintenanceSafetyMetrics::default();
        let tasks = [StoreTask::Maintenance, StoreTask::Compaction];
        let total = Calls::total(&self.store);
        let before = tasks.map(|task| Calls::of_task(&self.store, task));
        let report = run_discovery_cycle(
            self.maintenance_store.as_ref(),
            Some(&self.served),
            &self.compactor,
            &RetentionConfig::default(),
            self.shape.shards,
            &mut self.memo,
            &discovery,
            &safety,
            &MaintenanceOwnershipMetrics::new(3),
            &self.worker,
            &self.worker.solo_live_set(),
            &FixedClock::new(now_ns),
            Some(&self.refold),
        )
        .await;
        let after = tasks.map(|task| Calls::of_task(&self.store, task));
        let (maintenance, compaction) = (after[0].minus(before[0]), after[1].minus(before[1]));
        assert_eq!(
            Calls::total(&self.store).minus(total),
            maintenance.plus(compaction),
            "shape {name}: every call of the pass is under one of the two tasks"
        );

        let (m, t) = (self.served.len() as u64, self.all.len() as u64);
        assert_eq!(discovery.tenants_maintained(), m, "shape {name}: M");
        assert_eq!(discovery.tenants_discovered(), t, "shape {name}: T");
        for signal in LOOP_SIGNALS {
            assert_eq!(safety.units_scan_failed(signal), 0, "shape {name}");
        }
        (report, maintenance, compaction)
    }

    /// One fold tick of each signal: their reports, and their calls together.
    async fn fold(&self, now_ns: i64) -> (Vec<FoldTickReport>, Calls) {
        let name = self.shape.name;
        let before = Calls::total(&self.store);
        let mut reports = Vec::new();
        for signal in LOOP_SIGNALS {
            let report = fold::run_tick(
                &self.catalog,
                self.fold_store.as_ref(),
                signal,
                Some(&self.served),
                self.worker.process_id(),
                self.fold_config.fold_interval,
                &RetentionConfig::default(),
                &self.worker,
                &self.worker.solo_live_set(),
                &FixedClock::new(now_ns),
                &self.refold,
            )
            .await
            .expect("tenant discovery succeeds");
            assert_eq!(report.discovered, self.all.len(), "shape {name}: T");
            assert_eq!(report.maintained, self.served.len(), "shape {name}: M");
            assert_eq!(report.folded.len(), self.served.len(), "shape {name}");
            reports.push(report);
        }
        (reports, Calls::total(&self.store).minus(before))
    }
}

/// The second maintenance pass and the second fold tick of every shape, with
/// three recent hours of data in every unit and nothing left to fold or merge.
#[tokio::test]
async fn an_idle_maintenance_pass_and_fold_tick_send_the_pinned_requests_at_every_shape() {
    for phase in [Phase::NoneSealed, Phase::OldestSealed] {
        for shape in &SHAPES {
            let name = shape.name;
            let mut process = Process::new(shape);
            let (first, second) = phase.cycles_ns();
            assert_eq!(
                u128::try_from(second - first).expect("in order"),
                process.fold_config.fold_interval.as_nanos()
            );

            let (before_first, after_first): (Vec<u32>, Vec<u32>) =
                HOURS.iter().partition(|&&hour| commit_ns(hour) <= first);
            process.store.inner().set_clock_ms(unix_ms(first));
            process.commit_hours(&before_first).await;
            process.fold(first).await;
            process.assert_folded_through(phase).await;
            process.maintain(first).await;

            process.store.inner().set_clock_ms(unix_ms(second));
            process.commit_hours(&after_first).await;
            process.assert_every_unit_holds_its_hours().await;

            let (report, maintenance, compaction) = process.maintain(second).await;
            // Each maintained unit's three hours were looked at, and none merged.
            let hours_maintained =
                shape.served.len() * shape.signals.len() * shape.shards as usize * HOURS.len();
            let sealed = match phase {
                Phase::NoneSealed => 0,
                Phase::OldestSealed => hours_maintained / HOURS.len(),
            };
            assert_eq!(
                (report.compacted, report.already_done, report.not_sealed),
                (0, sealed, hours_maintained - sealed),
                "shape {name}, {phase:?}: merged, sealed with nothing to merge, not sealed"
            );
            assert_eq!(
                maintenance, shape.maintenance,
                "shape {name}, {phase:?}: maintenance pass, task maintenance"
            );
            let list = match phase {
                Phase::NoneSealed => shape.compaction.list,
                Phase::OldestSealed => shape.compaction.list + shape.sealed_hour_list,
            };
            assert_eq!(
                compaction,
                Calls {
                    list,
                    ..shape.compaction
                },
                "shape {name}, {phase:?}: maintenance pass, task compaction"
            );

            let (reports, fold) = process.fold(second).await;
            for report in &reports {
                assert_eq!(report.no_op.len(), shape.served.len(), "shape {name}");
            }
            assert_eq!(
                fold, shape.fold,
                "shape {name}, {phase:?}: one fold tick of each signal"
            );
        }
    }
}

struct IngestClock(i64);

impl ravel_ingest::Clock for IngestClock {
    fn now_ns(&self) -> i64 {
        self.0
    }
}

/// One admission reconcile cycle of one process, after every process has
/// written its snapshots once: per tenant and signal 1 PUT, 1 LIST and P - 1
/// GETs.
#[tokio::test]
async fn an_admission_reconcile_cycle_reads_one_snapshot_per_other_process() {
    let now_ns = hour_start_ns(NOW_HOUR);
    for (tenants, signals, processes, expected) in [
        (1, 1, 1, Calls::record_cycle(1, 1, 0)),
        (1, 1, 3, Calls::record_cycle(1, 1, 2)),
        (2, 2, 1, Calls::record_cycle(4, 4, 0)),
        (2, 2, 3, Calls::record_cycle(4, 4, 8)),
    ] {
        let store = InstrumentedStore::new(MemoryStore::new());
        store.inner().set_clock_ms(unix_ms(now_ns));
        let controllers: Vec<AdmissionController> = (0..processes)
            .map(|_| {
                AdmissionController::new(Arc::new(IngestClock(now_ns)), AdmissionLimits::default())
            })
            .collect();
        for controller in &controllers {
            for tenant in 0..tenants {
                for &signal in &LOOP_SIGNALS[..signals] {
                    let tenant = TenantId::new(format!("cost-{tenant}"));
                    controller
                        .check_byte_rate(&tenant, signal, 1, now_ns)
                        .expect("one byte is admitted");
                }
            }
            reconcile_once(
                controller,
                &store,
                DEFAULT_ADMISSION_RECONCILE_INTERVAL,
                now_ns,
            )
            .await;
        }
        for controller in &controllers {
            let before = Calls::total(&store);
            let stats = reconcile_once(
                controller,
                &store,
                DEFAULT_ADMISSION_RECONCILE_INTERVAL,
                now_ns,
            )
            .await;
            assert_eq!(stats.siblings_observed, processes - 1);
            assert_eq!(
                Calls::total(&store).minus(before),
                expected,
                "{tenants} tenants, {signals} signals, {processes} processes"
            );
        }
    }
}

/// One heartbeat and registry read of one process, after every process has
/// written its record once: 1 PUT, 1 LIST and P - 1 GETs.
#[tokio::test]
async fn a_worker_record_cycle_reads_one_record_per_other_process() {
    let now_ns = hour_start_ns(NOW_HOUR);
    let keys = MaintainRecordKeys::from_file_keys(&[[0x6B; 32]]).expect("one maintain key");
    let membership = MaintainMembership::new(keys);
    for (processes, expected) in [
        (1, Calls::record_cycle(1, 1, 0)),
        (3, Calls::record_cycle(1, 1, 2)),
    ] {
        let store = InstrumentedStore::new(MemoryStore::new());
        store.inner().set_clock_ms(unix_ms(now_ns));
        let workers: Vec<WorkerSet> = (0..processes)
            .map(|id| WorkerSet::with_defaults(now_ns).with_process_id(Uuid::from_u128(id)))
            .collect();
        for worker in &workers {
            worker
                .write_heartbeat(&store, &membership, now_ns)
                .await
                .expect("first heartbeat");
        }
        for worker in &workers {
            let before = Calls::total(&store);
            worker
                .write_heartbeat(&store, &membership, now_ns)
                .await
                .expect("heartbeat");
            let read = worker
                .registry_read(&store, &membership, now_ns)
                .await
                .expect("registry read");
            assert_eq!(read.live.len(), workers.len());
            assert_eq!(
                Calls::total(&store).minus(before),
                expected,
                "{processes} processes"
            );
        }
    }
}
