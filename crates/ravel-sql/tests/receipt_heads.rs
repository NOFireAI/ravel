//! The catalog HEAD each signal table's resolve read, as the executor reports
//! it for an audit receipt (`SignalStats::objects`, ADR-5060 decision 8).
//!
//! Every statement here is an `explain`, which runs the resolve an execution
//! runs and opens no segment, so a commit record is all a lane needs.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use ravel_catalog::{Catalog, CatalogConfig};
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_maintain::receipt::CatalogHead;
use ravel_memory::MemoryBudget;
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::memory::MemoryStore;
use ravel_query::{EngineConfig, LogSegmentFetcher, RequestLimit, SegmentFetcher};
use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
use ravel_sql::{ExplainReport, SqlConfig, SqlError, SqlExecutor, SqlRequest};
use ravel_types::accounting::{AccountedOp, QueryAccounting, QueryAccountingSnapshot};
use ravel_types::{
    Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId, Signal, TenantHash, TenantId, TimeRange,
};
use uuid::Uuid;

const NS_PER_HOUR: i64 = 3_600_000_000_000;
/// The hour every record is filed under, sealed and foldable at [`NOW_NS`].
const HOUR: u32 = 100;
const NOW_NS: i64 = (HOUR as i64 + 4) * NS_PER_HOUR;
const WINDOW: TimeRange = TimeRange {
    start_ns: HOUR as i64 * NS_PER_HOUR,
    end_ns: (HOUR as i64 + 1) * NS_PER_HOUR,
};

const TABLES: [(&str, Signal); 5] = [
    ("samples", Signal::Metrics),
    ("logs", Signal::Logs),
    ("spans", Signal::Spans),
    ("alerts", Signal::Alerts),
    ("audit", Signal::Audit),
];

fn tenant() -> TenantHash {
    TenantId::new("acme").hash()
}

/// Publishes one metrics object holding one sample, which a fold reads.
async fn publish_metrics(store: &dyn ObjectStoreBackend) {
    let tenant_id = TenantId::new("acme");
    let writer_id = Uuid::from_u128(1);
    let labels = LabelSet::new(vec![Label {
        name: METRIC_NAME_LABEL.to_string(),
        value: "up".to_string(),
    }])
    .expect("labels");
    let written = SegmentWriter::write(
        vec![SeriesInput {
            series_id: SeriesId::compute(&tenant_id, "up", &labels).expect("series id"),
            labels,
            samples: vec![Sample {
                ts_ns: WINDOW.start_ns + 1,
                value: 1.0,
            }],
        }],
        SegmentIdentity {
            tenant_hash: tenant().0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        },
        IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        },
    )
    .expect("segment");
    let commit = commit(
        Signal::Metrics,
        written.bytes.len() as u64,
        written.summary.blake3,
    );
    let key = keys::reconstruct_data_key(&commit).expect("data key");
    publish::put_data_object(store, &key, written.bytes)
        .await
        .expect("put data object");
    publish::publish(store, &commit, &RetryPolicy::default())
        .await
        .expect("publish");
}

fn commit(
    signal: Signal,
    object_size: u64,
    content_hash: [u8; 32],
) -> ravel_proto::commit::v1::CommitRecord {
    record::build(NewCommitRecord {
        tenant_hash: tenant(),
        signal,
        shard: 0,
        writer_id: Uuid::from_u128(1),
        writer_epoch: 1,
        writer_seq: 1,
        object_size,
        content_hash,
        sample_count: 1,
        series_count: 1,
        min_event_ts_ns: WINDOW.start_ns + 1,
        max_event_ts_ns: WINDOW.start_ns + 1,
        min_ingest_ts_ns: WINDOW.start_ns + 1,
        max_ingest_ts_ns: WINDOW.start_ns + 1,
        segment_format_version: 1,
        created_unix_ns: 0,
        ingest_hour_bucket: HOUR,
    })
    .expect("commit record")
}

/// One resolved object in each of the five signals. Only the metrics one is
/// written, since only metrics is folded here.
async fn store_with_every_signal() -> Arc<MemoryStore> {
    let store = Arc::new(MemoryStore::new());
    publish_metrics(store.as_ref()).await;
    for signal in [Signal::Logs, Signal::Spans, Signal::Alerts, Signal::Audit] {
        publish::publish(
            store.as_ref(),
            &commit(signal, 1, [0; 32]),
            &RetryPolicy::default(),
        )
        .await
        .expect("publish");
    }
    store
}

fn catalog(store: &Arc<MemoryStore>) -> Catalog {
    Catalog::new(store.clone(), CatalogConfig::default()).expect("catalog")
}

async fn fold_metrics(store: &Arc<MemoryStore>) {
    catalog(store)
        .fold(
            &tenant(),
            Signal::Metrics,
            Uuid::from_u128(9),
            NOW_NS,
            &[],
            None,
        )
        .await
        .expect("fold");
}

fn executor(store: &Arc<MemoryStore>, catalog: Catalog, config: SqlConfig) -> SqlExecutor {
    SqlExecutor::new(
        Arc::new(catalog),
        SegmentFetcher::new(store.clone()),
        LogSegmentFetcher::new(store.clone()),
        ravel_sql::SpanSegmentFetcher::new(store.clone()),
        config,
        1 << 30,
    )
}

fn request(sql: &str) -> SqlRequest {
    SqlRequest {
        sql: sql.to_string(),
        window: WINDOW,
        window_defaulted: false,
        min_tokens: Vec::new(),
        now_ns: NOW_NS,
        deadline: Duration::from_secs(30),
        row_window: false,
        max_rows: None,
        budgets: None,
    }
}

async fn explain(store: &Arc<MemoryStore>, catalog: Catalog, sql: &str) -> ExplainReport {
    executor(store, catalog, SqlConfig::default())
        .explain(tenant(), &request(sql))
        .await
        .unwrap_or_else(|err| panic!("{sql}: {err}"))
}

/// The HEAD the catalog itself reports for `signal`.
async fn head_of(store: &Arc<MemoryStore>, signal: Signal) -> CatalogHead {
    let (_, _, parts) = catalog(store)
        .resolve_pruned_with_parts(
            &tenant(),
            signal,
            WINDOW,
            &[],
            NOW_NS,
            None,
            &QueryAccounting::new(),
        )
        .await
        .expect("resolve");
    CatalogHead::of(&parts)
}

fn requests(spent: &QueryAccountingSnapshot) -> [u64; 3] {
    [AccountedOp::Get, AccountedOp::List, AccountedOp::Head].map(|op| spent.s3_requests(op))
}

/// A statement over a folded table and four that are not reports each one's
/// own HEAD.
///
/// FLIP: dropping the `HeadIdentity` that `SqlExecutor::resolve_admitted` gets
/// from `resolve_pruned_with_head_timed` reports `None` on `samples`.
#[tokio::test]
async fn a_multi_table_statement_reports_each_tables_own_head() {
    let store = store_with_every_signal().await;
    fold_metrics(&store).await;
    let metrics = head_of(&store, Signal::Metrics).await;
    assert!(matches!(metrics, CatalogHead::Read(_)), "{metrics:?}");

    let counts: Vec<String> = TABLES
        .iter()
        .map(|(table, _)| format!("SELECT count(*) AS n FROM {table}"))
        .collect();
    let report = explain(&store, catalog(&store), &counts.join(" UNION ALL ")).await;
    let heads: Vec<_> = report
        .signals
        .iter()
        .map(|entry| (entry.table, entry.segments, entry.objects.head))
        .collect();
    assert_eq!(
        heads,
        [
            ("samples", 1, Some(metrics)),
            ("logs", 1, Some(CatalogHead::None)),
            ("spans", 1, Some(CatalogHead::None)),
            ("alerts", 1, Some(CatalogHead::None)),
            ("audit", 1, Some(CatalogHead::None)),
        ]
    );
}

/// A catalog whose budget refuses every charge still reports each table's
/// HEAD. The logs and spans lanes ask for parts, are refused and resolve again
/// without, so they list every shard twice; the other lanes ask for none, so
/// they resolve once and nothing is refused.
///
/// FLIP: resolving the samples, alerts and audit lanes through
/// `resolve_pruned_with_parts_timed` with the logs lane's fallback refuses one
/// charge and doubles the LISTs on each of the three.
#[tokio::test]
async fn a_refused_charge_costs_only_the_lanes_that_route_by_parts() {
    let store = store_with_every_signal().await;
    let mut seen = Vec::new();
    for (table, _) in TABLES {
        let budget = Arc::new(MemoryBudget::new(0));
        let full = catalog(&store).with_memory_budget(budget.clone());
        let report = explain(&store, full, &format!("SELECT * FROM {table}")).await;
        assert_eq!(report.signals.len(), 1, "{table}");
        let entry = &report.signals[0];
        assert_eq!((entry.table, entry.segments), (table, 1));
        assert_eq!(entry.objects.head, Some(CatalogHead::None), "{table}");
        let [_, lists, _] = requests(&entry.phases.resolve);
        seen.push((table, lists, budget.accounted_refusals()));
    }
    // One LIST for each shard, of which audit always has two, and one for the
    // pending erasures.
    assert_eq!(
        seen,
        [
            ("samples", 2, 0),
            ("logs", 4, 1),
            ("spans", 4, 1),
            ("alerts", 2, 0),
            ("audit", 3, 0),
        ]
    );
}

/// A statement over folded samples reserves what the resolve behind
/// `resolve_pruned_with_admission_timed` reserves, the decoded part, and
/// nothing more: a budget of exactly those bytes refuses nothing, and the
/// next statement still finds the part cached. It reports the HEAD all the
/// same.
///
/// FLIP: taking the parts on the samples lane has their charge refused.
#[tokio::test]
async fn a_samples_statement_charges_the_catalog_only_for_its_decoded_part() {
    let store = store_with_every_signal().await;
    fold_metrics(&store).await;
    let head = head_of(&store, Signal::Metrics).await;
    assert!(matches!(head, CatalogHead::Read(_)), "{head:?}");
    let plain = catalog(&store).with_memory_budget(Arc::new(MemoryBudget::unlimited()));
    let accounting = QueryAccounting::new();
    plain
        .resolve_pruned_with_admission_timed(
            &tenant(),
            Signal::Metrics,
            WINDOW,
            &[],
            NOW_NS,
            None,
            &accounting,
        )
        .await
        .expect("resolve");
    let decoded = plain.memory_budget().reserved();
    assert!(decoded > 0, "the resolve decoded a part");

    let budget = Arc::new(MemoryBudget::new(decoded));
    let executor = executor(
        &store,
        catalog(&store).with_memory_budget(budget.clone()),
        SqlConfig::default(),
    );
    for leg in ["cold", "warm"] {
        let report = executor
            .explain(tenant(), &request("SELECT * FROM samples"))
            .await
            .expect(leg);
        let entry = &report.signals[0];
        assert_eq!(entry.objects.head, Some(head), "{leg}");
        assert_eq!(budget.accounted_refusals(), 0, "{leg}");
        assert_eq!(budget.reserved(), decoded, "{leg}");
        if leg == "cold" {
            assert_eq!(
                requests(&entry.phases.resolve),
                requests(&accounting.snapshot())
            );
        } else {
            let [gets, ..] = requests(&entry.phases.resolve);
            assert_eq!(gets, 0, "the part stayed cached");
        }
    }
}

/// A request budget of exactly the requests of a resolve that returns no
/// parts admits the samples, alerts and audit lanes, whatever memory the
/// catalog has, and one request less refuses them.
///
/// FLIP: a lane that takes the parts and resolves again when their charge is
/// refused goes past the budget.
#[tokio::test]
async fn a_request_budget_that_fits_one_resolve_admits_the_statement() {
    let store = store_with_every_signal().await;
    for (table, signal, exact) in [
        ("samples", Signal::Metrics, 4),
        ("alerts", Signal::Alerts, 4),
        ("audit", Signal::Audit, 5),
    ] {
        let plain = QueryAccounting::new();
        catalog(&store)
            .resolve_pruned_with_admission(&tenant(), signal, WINDOW, &[], NOW_NS, None, &plain)
            .await
            .expect("resolve");
        assert_eq!(plain.snapshot().total_s3_requests(), exact, "{table}");
        let run = async |max, memory| {
            let config = SqlConfig {
                engine: EngineConfig {
                    max_s3_requests: RequestLimit::Bounded(max),
                    ..EngineConfig::default()
                },
                ..SqlConfig::default()
            };
            let catalog = catalog(&store).with_memory_budget(Arc::new(MemoryBudget::new(memory)));
            executor(&store, catalog, config)
                .explain(tenant(), &request(&format!("SELECT * FROM {table}")))
                .await
        };
        for memory in [0, u64::MAX] {
            let report = run(exact, memory).await;
            let report = report.unwrap_or_else(|err| panic!("{table}, {memory} bytes: {err}"));
            assert_eq!(report.signals[0].segments, 1, "{table}");
            let refused = run(exact - 1, memory).await;
            assert!(
                matches!(
                    refused,
                    Err(SqlError::RequestBudgetExceeded { requests, max, .. })
                        if (requests, max) == (exact, exact - 1)
                ),
                "{table}: {:?}",
                refused.err()
            );
        }
    }
}

/// Reading the HEAD's identity adds no store request to any lane: each issues
/// exactly what the resolve that returns no parts does, folded or not.
///
/// FLIP: a lane that resolves once for its snapshot and again for its parts
/// doubles every count.
#[tokio::test]
async fn the_head_adds_no_request_to_any_lanes_resolve() {
    let store = store_with_every_signal().await;
    let spent = async |table: &str, signal| {
        let plain = QueryAccounting::new();
        catalog(&store)
            .resolve_pruned_with_admission(&tenant(), signal, WINDOW, &[], NOW_NS, None, &plain)
            .await
            .expect("resolve");
        let report = explain(&store, catalog(&store), &format!("SELECT * FROM {table}")).await;
        let resolve = &report.signals[0].phases.resolve;
        assert_eq!(requests(resolve), requests(&plain.snapshot()), "{table}");
        requests(resolve)
    };
    let mut seen = Vec::new();
    for (table, signal) in TABLES {
        seen.push((table, spent(table, signal).await));
    }
    fold_metrics(&store).await;
    seen.push(("samples, folded", spent("samples", Signal::Metrics).await));
    // `[get, list, head]`.
    assert_eq!(
        seen,
        [
            ("samples", [2, 2, 0]),
            ("logs", [2, 2, 0]),
            ("spans", [2, 2, 0]),
            ("alerts", [2, 2, 0]),
            // Two shards are always listed.
            ("audit", [2, 3, 0]),
            ("samples, folded", [2, 2, 0]),
        ]
    );
}
