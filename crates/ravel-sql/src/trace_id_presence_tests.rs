//! `trace_id IS NOT NULL` on `logs` prunes the blocks PAGE_DIR lists no
//! `trace_id` page for, end to end through the production session. Every test
//! compares the statement with the same statement run with the prune off.

#![allow(clippy::expect_used)]

use std::sync::Arc;

use datafusion::arrow::util::display::array_value_to_string;
use datafusion::catalog::TableProvider;
use datafusion::common::ScalarValue;
use datafusion::common::stats::Precision;
use datafusion::logical_expr::{col, lit};
use datafusion::physical_plan::{ExecutionPlan, StatisticsArgs, collect};
use proptest::prelude::*;
use ravel_cache::{Cache, CacheLimits};
use ravel_catalog::{Catalog, CatalogConfig, SegmentLevel, SegmentRef, Snapshot};
use ravel_logseg::key_index::KeyType;
use ravel_logseg::page_dir::PageDir;
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogReader, RlogWriter, stream_attrs_bytes};
use ravel_object_store::instrument::InstrumentedStore;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_query::PhaseAccounting;
use ravel_query::{
    BlockRangeFetcher, EngineConfig, LogSegmentFetcher, SegmentFetcher, SpanSegmentFetcher,
};
use ravel_types::TenantHash;
use ravel_types::accounting::{AccountedOp, QueryAccounting};
use uuid::Uuid;

use crate::config::SqlConfig;
use crate::declared::{DeclaredColumn, DeclaredType, KeyIndexDeclaration};
use crate::executor::SqlExecutor;
use crate::logs_scan::METRIC_FAST_PATH_SCANS;
use crate::memory::TenantMemoryAccountant;
use crate::session::{SessionTable, SpillDecision, build_session};
use crate::{CeilingBreach, LogsTableProvider, SessionPrincipal, TenantDelegatingPool};

const TENANT: TenantHash = TenantHash([7u8; 16]);
const COL_TRACE_ID: u32 = 6;

/// One record: its service, and whether it carries a trace id and a span id.
#[derive(Clone, Copy, Debug)]
struct Row {
    service: &'static str,
    trace: Option<u8>,
    span: bool,
    body: &'static str,
}

fn row(trace: Option<u8>, span: bool) -> Row {
    Row {
        service: "api",
        trace,
        span,
        body: "request failed",
    }
}

fn record(ts: i64, r: Row) -> LogRecord {
    let resource = vec![(
        "service.name".to_string(),
        AttrValue::Str(r.service.to_string()),
    )];
    LogRecord {
        stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1.0", &[]),
        stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
        ts_ns: ts,
        observed_ts_ns: ts,
        severity_num: 9,
        severity_text: "INFO".to_string(),
        body: r.body.to_string(),
        trace_id: r.trace.map(|t| [t; 16]),
        span_id: r.span.then_some([ts as u8; 8]),
        flags: 0,
        attrs: vec![
            ("note".to_string(), AttrValue::Str(r.body.to_string())),
            ("code".to_string(), AttrValue::I64(ts)),
        ],
    }
}

/// How the scan reads its objects.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Route {
    /// One partition per segment: the whole-segment fast path.
    Fast,
    /// More partitions than segments: the planned path. Only a fetcher with a
    /// read cache fans out past its segment count, so this route has one.
    Planned,
}

#[derive(Clone, Copy, Debug)]
struct Setup {
    route: Route,
    /// Every object is above the plan bound and read by range, with coalescing
    /// and the coverage crossover off. Otherwise each is one whole read.
    ranged: bool,
    index_trace_id: bool,
}

const fn setup(route: Route, ranged: bool, index_trace_id: bool) -> Setup {
    Setup {
        route,
        ranged,
        index_trace_id,
    }
}

const SETUPS: [Setup; 8] = [
    setup(Route::Fast, false, false),
    setup(Route::Fast, false, true),
    setup(Route::Fast, true, false),
    setup(Route::Fast, true, true),
    setup(Route::Planned, false, false),
    setup(Route::Planned, false, true),
    setup(Route::Planned, true, false),
    setup(Route::Planned, true, true),
];

struct Fixture {
    store: Arc<InstrumentedStore<MemoryStore>>,
    segments: Vec<SegmentRef>,
    /// Per object, per block: whether PAGE_DIR lists a `trace_id` page.
    trace_pages: Vec<Vec<bool>>,
    index_trace_id: bool,
}

impl Fixture {
    /// One object per entry of `objects`, `per_block` records to a block.
    async fn new(objects: &[Vec<Row>], per_block: usize, index_trace_id: bool) -> Self {
        let store = Arc::new(InstrumentedStore::new(MemoryStore::new()));
        let mut segments = Vec::new();
        let mut trace_pages = Vec::new();
        let mut ts = 0i64;
        for (n, rows) in objects.iter().enumerate() {
            let cfg = RlogConfig {
                block_target_records: per_block,
                group_target_blocks: 2,
                ..RlogConfig::default()
            };
            let mut w = RlogWriter::new(
                cfg,
                ObjectIdentity {
                    tenant_hash: TENANT.0,
                    shard: 0,
                    writer_id: [3u8; 16],
                    writer_epoch: 1,
                    writer_seq: n as u64 + 1,
                },
            );
            if index_trace_id {
                w = w.with_key_index_fields(vec![("trace_id".to_string(), KeyType::Id16)]);
            }
            let first = ts + 1;
            for r in rows {
                ts += 1;
                w.push(record(ts, *r)).expect("push");
            }
            let bytes = w.finish().expect("finish");
            let dirs = RlogReader::new(&bytes, &cfg).expect("open").directories();
            trace_pages.push(trace_page_blocks(dirs.page_dir()));
            let key = format!("logs/presence-{n}.rlog");
            segments.push(SegmentRef {
                data_object_key: key.clone(),
                object_size: bytes.len() as u64,
                min_event_ts_ns: first,
                max_event_ts_ns: ts,
                ingest_hour_bucket: 0,
                sample_count: rows.len() as u64,
                series_count: 0,
                shard: 0,
                content_hash: *blake3::hash(&bytes).as_bytes(),
                writer_id: Uuid::from_u128(3),
                writer_epoch: 1,
                writer_seq: n as u64 + 1,
                created_unix_ns: 0,
                level: SegmentLevel::L0,
                segment_format_version: u32::from(ravel_logseg::footer::VERSION),
                declared_column_stats: Default::default(),
            });
            store
                .put(&key, bytes::Bytes::from(bytes), PutOptions::default())
                .await
                .expect("put");
        }
        Fixture {
            store,
            segments,
            trace_pages,
            index_trace_id,
        }
    }

    fn blocks(&self) -> usize {
        self.trace_pages.iter().map(Vec::len).sum()
    }

    fn blocks_without_trace_page(&self) -> usize {
        self.trace_pages.iter().flatten().filter(|p| !**p).count()
    }

    fn snapshot(&self) -> Snapshot {
        Snapshot {
            segments: self.segments.clone(),
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        }
    }

    fn fetcher(&self, setup: Setup) -> LogSegmentFetcher {
        let store: Arc<dyn ObjectStoreBackend> = Arc::clone(&self.store) as _;
        let mut fetcher = LogSegmentFetcher::new(Arc::clone(&store));
        if setup.route == Route::Planned {
            fetcher = fetcher.with_cache(Arc::new(Cache::new(CacheLimits::new(
                1 << 20,
                1024,
                1 << 20,
            ))));
        }
        if !setup.ranged {
            return fetcher;
        }
        fetcher
            .with_block_range(
                BlockRangeFetcher::new(store)
                    .with_suffix_len(64)
                    .with_coverage_threshold(2.0)
                    .with_coalesce_gap(0),
            )
            .with_block_range_threshold(1)
    }

    async fn run(&self, setup: Setup, prune: bool, sql: &str) -> Run {
        assert_eq!(setup.index_trace_id, self.index_trace_id);
        let accounting = PhaseAccounting::new();
        let provider = LogsTableProvider::new(
            self.snapshot(),
            TENANT,
            self.fetcher(setup),
            accounting.clone(),
        )
        .with_declared_columns(vec![
            DeclaredColumn::new("note", DeclaredType::Str),
            DeclaredColumn::new("code", DeclaredType::I64),
        ])
        .with_key_index(KeyIndexDeclaration {
            columns: Vec::new(),
            trace_id: setup.index_trace_id,
        })
        .with_trace_id_presence_prune(prune);
        let mut config = SqlConfig::default();
        config.engine.sql_partition_count = Some(match setup.route {
            Route::Fast => 1,
            Route::Planned => self.segments.len() + 1,
        });
        let pool = Arc::new(TenantDelegatingPool::new(
            1 << 30,
            TenantMemoryAccountant::new(1 << 30),
            CeilingBreach::new(),
            QueryAccounting::new(),
        ));
        let ctx = build_session(
            &config,
            pool,
            SessionTable::Logs(Arc::new(provider)),
            false,
            SpillDecision::Disabled,
            &SessionPrincipal::without_capabilities(TENANT),
        )
        .expect("session");
        let plan = ctx
            .sql(sql)
            .await
            .expect("plan")
            .create_physical_plan()
            .await
            .expect("physical plan");
        let batches = collect(Arc::clone(&plan), ctx.task_ctx())
            .await
            .expect("collect");
        let mut rows = Vec::new();
        for b in &batches {
            for i in 0..b.num_rows() {
                let cells: Vec<String> = b
                    .columns()
                    .iter()
                    .map(|c| array_value_to_string(c, i).expect("cell"))
                    .collect();
                rows.push(cells.join("|"));
            }
        }
        rows.sort();
        Run {
            rows,
            scans: scan_counts(&plan),
            fast_path_scans: metric_total(&plan, METRIC_FAST_PATH_SCANS),
            get_bytes: accounting.pooled_snapshot().s3_bytes(AccountedOp::Get),
        }
    }

    /// `sql` with the prune on and off.
    async fn both(&self, setup: Setup, sql: &str) -> (Run, Run) {
        (
            self.run(setup, true, sql).await,
            self.run(setup, false, sql).await,
        )
    }
}

fn trace_page_blocks(dir: &PageDir) -> Vec<bool> {
    (0..dir.block_count() as u32)
        .map(|b| {
            dir.block_pages(b)
                .expect("block")
                .iter()
                .any(|p| p.desc.column_id == COL_TRACE_ID)
        })
        .collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ScanCounts {
    total: usize,
    scanned: usize,
    without_trace_id: usize,
    pruned_by_postings: usize,
}

struct Run {
    rows: Vec<String>,
    /// One entry per `LogsScanExec`, in plan order.
    scans: Vec<ScanCounts>,
    fast_path_scans: usize,
    get_bytes: u64,
}

fn scan_counts(plan: &Arc<dyn ExecutionPlan>) -> Vec<ScanCounts> {
    let mut out = Vec::new();
    if plan.name() == "LogsScanExec" {
        let metrics = plan.metrics().expect("metrics");
        let count = |name: &str| metrics.sum_by_name(name).expect(name).as_usize();
        out.push(ScanCounts {
            total: count("blocks_total"),
            scanned: count("blocks_scanned"),
            without_trace_id: count("blocks_pruned_without_trace_id"),
            pruned_by_postings: count("blocks_pruned_by_postings"),
        });
    }
    for child in plan.children() {
        out.extend(scan_counts(child));
    }
    out
}

/// `name` summed over every scan of `plan`.
fn metric_total(plan: &Arc<dyn ExecutionPlan>, name: &str) -> usize {
    let own = plan
        .metrics()
        .filter(|_| plan.name() == "LogsScanExec")
        .and_then(|m| m.sum_by_name(name))
        .map_or(0, |v| v.as_usize());
    own + plan
        .children()
        .into_iter()
        .map(|child| metric_total(child, name))
        .sum::<usize>()
}

fn counts(total: usize, scanned: usize, without_trace_id: usize) -> ScanCounts {
    ScanCounts {
        total,
        scanned,
        without_trace_id,
        pruned_by_postings: 0,
    }
}

/// Six two-record blocks: 0 and 5 all with a trace id, 1 and 3 with none, 2
/// mixed, 4 all with a trace id and no span id. Blocks 1 and 3 carry span ids,
/// so a prune keyed on the span page keeps them and drops block 4.
fn six_blocks() -> Vec<Row> {
    vec![
        row(Some(1), true),
        row(Some(2), true),
        row(None, true),
        row(None, true),
        row(Some(3), true),
        row(None, true),
        row(None, true),
        row(None, true),
        row(Some(4), false),
        row(Some(5), false),
        row(Some(6), true),
        row(Some(7), true),
    ]
}

/// The issue's acceptance test. On every route, with `trace_id` indexed or
/// not, the scan opens exactly the four blocks that have a `trace_id` page,
/// reports the other two under `blocks_pruned_without_trace_id`, and answers
/// the seven rows the unpruned statement answers.
#[tokio::test]
async fn trace_id_is_not_null_prunes_blocks_without_a_trace_id_page() {
    let sql = "SELECT ts, trace_id, body FROM logs WHERE trace_id IS NOT NULL";
    for setup in SETUPS {
        let f = Fixture::new(&[six_blocks()], 2, setup.index_trace_id).await;
        assert_eq!(
            f.trace_pages,
            vec![vec![true, false, true, false, true, true]]
        );
        let (on, off) = f.both(setup, sql).await;
        assert_eq!(on.rows, off.rows, "{setup:?}: the unpruned answer");
        assert_eq!(on.rows.len(), 7, "{setup:?}");
        assert_eq!(on.scans, vec![counts(6, 4, 2)], "{setup:?}: pruned");
        assert_eq!(off.scans, vec![counts(6, 6, 0)], "{setup:?}: unpruned");
        let fast = usize::from(setup.route == Route::Fast);
        assert_eq!(
            (on.fast_path_scans, off.fast_path_scans),
            (fast, fast),
            "{setup:?}: the conjunct does not change the route"
        );
        let (on, off) = f
            .both(
                setup,
                "SELECT count(*) FROM logs WHERE trace_id IS NOT NULL",
            )
            .await;
        assert_eq!((on.rows, off.rows), (vec!["7".into()], vec!["7".into()]));
        assert_eq!(on.scans, vec![counts(6, 4, 2)], "{setup:?}: count");
    }
}

/// The same statement through `SqlExecutor`, the entry `POST /api/v1/sql` and
/// Flight SQL share, which has no switch for the prune.
#[tokio::test]
async fn the_executor_reaches_the_trace_id_presence_prune() {
    let f = Fixture::new(&[six_blocks()], 2, false).await;
    let store: Arc<dyn ObjectStoreBackend> = Arc::clone(&f.store) as _;
    let catalog =
        Arc::new(Catalog::new(Arc::clone(&store), CatalogConfig::default()).expect("catalog"));
    let executor = SqlExecutor::new(
        catalog,
        SegmentFetcher::new(Arc::clone(&store)),
        LogSegmentFetcher::new(Arc::clone(&store)),
        SpanSegmentFetcher::new(store),
        SqlConfig {
            engine: EngineConfig {
                sql_partition_count: Some(1),
                ..EngineConfig::default()
            },
            ..SqlConfig::default()
        },
        1 << 30,
    );
    let pinned = executor
        .plan_pinned(
            TENANT,
            f.snapshot(),
            "SELECT ts FROM logs WHERE trace_id IS NOT NULL",
            &QueryAccounting::new(),
            &[],
        )
        .await
        .expect("plan");
    let plan = pinned.create_physical_plan().await.expect("physical plan");
    let batches = collect(Arc::clone(&plan), Default::default())
        .await
        .expect("collect");
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 7);
    assert_eq!(scan_counts(&plan), vec![counts(6, 4, 2)]);
}

/// A segment no block of which has a `trace_id` page has no block opened, and
/// above the plan bound no byte of its BLOCKS section is fetched, whatever the
/// width of the projection: the statement moves fewer bytes than that one
/// object holds in blocks.
#[tokio::test]
async fn a_segment_with_no_trace_id_page_is_read_no_further_than_its_directories() {
    let bodies = [
        "alpha 1f0c9a77 bravo 5520c1de charlie 8e21b5a0 delta 40aa7c19 echo",
        "foxtrot 93d1e6b2 golf 0c7f4418 hotel e5b83a6d india 7719fd02 juliet",
    ];
    let rows: Vec<Row> = (0..64)
        .map(|i| Row {
            body: bodies[i % 2],
            ..row(None, true)
        })
        .collect();
    for index_trace_id in [false, true] {
        let f = Fixture::new(std::slice::from_ref(&rows), 2, index_trace_id).await;
        for route in [Route::Fast, Route::Planned] {
            let setup = Setup {
                route,
                ranged: true,
                index_trace_id,
            };
            for select in ["*", "ts"] {
                let sql = format!("SELECT {select} FROM logs WHERE trace_id IS NOT NULL");
                let (on, off) = f.both(setup, &sql).await;
                assert_eq!((on.rows.len(), off.rows.len()), (0, 0), "{setup:?}");
                assert_eq!(on.scans, vec![counts(32, 0, 32)], "{setup:?} {select}");
                assert_eq!(off.scans, vec![counts(32, 32, 0)], "{setup:?} {select}");
                assert!(
                    on.get_bytes < off.get_bytes,
                    "{setup:?} {select}: {} pruned bytes, {} unpruned",
                    on.get_bytes,
                    off.get_bytes
                );
                assert!(
                    on.get_bytes <= f.non_block_bytes().await,
                    "{setup:?} {select}: {} bytes read, {} outside BLOCKS",
                    on.get_bytes,
                    f.non_block_bytes().await
                );
            }
        }
    }
}

impl Fixture {
    /// The bytes of the first object outside its BLOCKS section, plus the
    /// 64-byte suffix probe that a footer chase reads again.
    async fn non_block_bytes(&self) -> u64 {
        let seg = &self.segments[0];
        let object = self
            .store
            .get(&seg.data_object_key, ravel_object_store::GetRange::Full)
            .await
            .expect("get");
        let footer = ravel_logseg::footer::open(&object.data).expect("footer");
        let blocks = footer
            .section(ravel_logseg::footer::kind::BLOCKS)
            .expect("BLOCKS");
        seg.object_size - blocks.len + 64
    }
}

/// The conjunct under `OR`, its negation and `IS NULL` prune nothing and
/// answer what the unpruned statement answers.
#[tokio::test]
async fn trace_id_presence_under_or_or_not_and_is_null_prune_nothing() {
    for setup in SETUPS {
        let f = Fixture::new(&[six_blocks()], 2, setup.index_trace_id).await;
        for (filter, rows) in [
            ("trace_id IS NOT NULL OR ts = to_timestamp_nanos(3)", 8),
            ("NOT (trace_id IS NOT NULL)", 5),
            ("trace_id IS NULL", 5),
        ] {
            let sql = format!("SELECT ts, body FROM logs WHERE {filter}");
            let (on, off) = f.both(setup, &sql).await;
            assert_eq!(on.rows, off.rows, "{setup:?} {filter}");
            assert_eq!(on.rows.len(), rows, "{setup:?} {filter}");
            assert_eq!(on.scans, vec![counts(6, 6, 0)], "{setup:?} {filter}");
            assert_eq!(off.scans, on.scans, "{setup:?} {filter}");
        }
    }
}

/// The searchbench Q84 shape with the conjunct on both sides: the join
/// answers the same rows, and each side's scan opens fewer blocks.
#[tokio::test]
async fn a_trace_id_self_join_opens_fewer_blocks_on_both_sides() {
    let side = |service, traces: [Option<u8>; 8]| {
        traces.map(|trace| Row {
            service,
            ..row(trace, true)
        })
    };
    // Each service is one stream, so its rows fill four blocks of their own:
    // one with trace ids, one mixed, two without.
    let mut rows = side(
        "frontend",
        [Some(1), Some(2), Some(3), None, None, None, None, None],
    )
    .to_vec();
    rows.extend(side(
        "payment",
        [Some(2), Some(3), Some(9), None, None, None, None, None],
    ));
    let from = "FROM logs a JOIN logs b ON a.trace_id = b.trace_id \
                WHERE a.trace_id IS NOT NULL AND b.trace_id IS NOT NULL \
                AND a.attrs['service.name'] = 'frontend' AND has_word(a.body, 'failed') \
                AND b.attrs['service.name'] = 'payment'";
    for setup in SETUPS {
        let f = Fixture::new(std::slice::from_ref(&rows), 2, setup.index_trace_id).await;
        assert_eq!((f.blocks(), f.blocks_without_trace_page()), (8, 4));
        for (select, answer) in [
            ("a.ts, b.ts, a.trace_id", 2),
            ("count(DISTINCT a.trace_id)", 1),
        ] {
            let (on, off) = f.both(setup, &format!("SELECT {select} {from}")).await;
            assert_eq!(on.rows, off.rows, "{setup:?} {select}");
            assert_eq!(on.rows.len(), answer, "{setup:?} {select}");
            assert_eq!(on.scans, vec![counts(8, 4, 4); 2], "{setup:?} {select}");
            assert_eq!(off.scans, vec![counts(8, 8, 0); 2], "{setup:?} {select}");
        }
    }
}

/// The scan's row count stays a size estimate under the prune: `Inexact`, at
/// the committed count, where the same scan without the arm reports `Exact`.
/// An exact figure here would let a `count(*)` answer from it.
#[tokio::test]
async fn a_scan_under_the_prune_reports_its_committed_rows_as_inexact() {
    let f = Fixture::new(&[six_blocks()], 2, false).await;
    let provider = LogsTableProvider::new(
        f.snapshot(),
        TENANT,
        f.fetcher(SETUPS[0]),
        PhaseAccounting::new(),
    );
    let ctx = datafusion::prelude::SessionContext::new();
    let present = col("trace_id").is_not_null();
    for (filters, want) in [
        (vec![], Precision::Exact(12)),
        (vec![present.clone()], Precision::Inexact(12)),
        (
            vec![
                present,
                col("ts").gt(lit(ScalarValue::TimestampNanosecond(Some(6), None))),
            ],
            Precision::Absent,
        ),
    ] {
        let scan = provider
            .scan(&ctx.state(), None, &filters, None)
            .await
            .expect("scan");
        let stats = scan
            .statistics_from_inputs(&[], &StatisticsArgs::new())
            .expect("statistics");
        assert_eq!(stats.num_rows, want, "{filters:?}");
    }
}

/// The prune intersects the ones beside it. Block 4 is ruled out by the
/// window, blocks 1 and 3 by the missing page, and with `trace_id` indexed the
/// key arm leaves the one block holding the id.
#[tokio::test]
async fn trace_id_presence_intersects_the_window_the_key_and_a_topk() {
    for setup in SETUPS {
        let f = Fixture::new(&[six_blocks()], 2, setup.index_trace_id).await;
        let window = "SELECT ts, trace_id FROM logs WHERE trace_id IS NOT NULL \
                      AND ts <= to_timestamp_nanos(8)";
        let (on, off) = f.both(setup, window).await;
        assert_eq!((&on.rows, on.rows.len()), (&off.rows, 3), "{setup:?}");
        assert_eq!(on.scans, vec![counts(6, 2, 2)], "{setup:?}");
        assert_eq!(off.scans, vec![counts(6, 4, 0)], "{setup:?}");

        // A pushed `LIKE` plans on its own branch, and a range arm prunes
        // blocks 0 and 1, of which only 0 has a `trace_id` page.
        for (beside, rows, scanned, missing) in [
            ("note LIKE '%failed%'", 7, 4, 2),
            ("code > 4", 5, 3, 1),
            ("code > 4 AND note LIKE '%failed%'", 5, 3, 1),
        ] {
            let sql = format!("SELECT ts FROM logs WHERE trace_id IS NOT NULL AND {beside}");
            let (on, off) = f.both(setup, &sql).await;
            assert_eq!(
                (&on.rows, on.rows.len()),
                (&off.rows, rows),
                "{setup:?} {beside}"
            );
            assert_eq!(
                on.scans,
                vec![counts(6, scanned, missing)],
                "{setup:?} {beside}"
            );
        }

        let key = "SELECT ts, trace_id FROM logs WHERE trace_id IS NOT NULL \
                   AND trace_id = X'03030303030303030303030303030303'";
        let (on, off) = f.both(setup, key).await;
        assert_eq!((&on.rows, on.rows.len()), (&off.rows, 1), "{setup:?}");
        let probed = setup.index_trace_id && setup.ranged;
        assert_eq!(
            on.scans[0].scanned,
            if probed { 1 } else { 4 },
            "{setup:?}: a present key restricts the blocks read by range"
        );
        assert_eq!(on.scans[0].without_trace_id, 2, "{setup:?}");

        // `*` is wide enough to be read back by row ref for the rows kept, so
        // a block position must resolve through the pruned survivor list.
        for select in ["ts, trace_id", "*"] {
            for order in ["ASC", "DESC"] {
                let topk = format!(
                    "SELECT {select} FROM logs WHERE trace_id IS NOT NULL \
                     ORDER BY ts {order} LIMIT 3"
                );
                let (on, off) = f.both(setup, &topk).await;
                assert_eq!(
                    (&on.rows, on.rows.len()),
                    (&off.rows, 3),
                    "{setup:?} {topk}"
                );
                assert!(on.scans[0].scanned <= 4, "{setup:?} {topk}: {:?}", on.scans);
            }
        }
    }
}

fn arb_rows() -> impl Strategy<Value = Vec<Row>> {
    let run = (
        prop::sample::select(vec!["api", "web"]),
        prop::option::weighted(0.4, 0u8..4),
        any::<bool>(),
        prop::sample::select(vec!["request failed", "ok done"]),
        1usize..5,
    )
        .prop_map(|(service, trace, span, body, n)| {
            vec![
                Row {
                    service,
                    trace,
                    span,
                    body
                };
                n
            ]
        });
    prop::collection::vec(run, 1..8).prop_map(|runs| runs.concat())
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 48, ..ProptestConfig::default() })]

    /// Over random block layouts, routes and neighbouring predicates, the
    /// pruned scan and the unpruned scan answer the same multiset of rows, and
    /// with the conjunct alone the scan skips exactly the blocks with no
    /// `trace_id` page.
    #[test]
    fn pruned_and_unpruned_scans_answer_the_same_rows(
        objects in prop::collection::vec(arb_rows(), 1..4),
        per_block in 1usize..5,
        setup in prop::sample::select(SETUPS.to_vec()),
        beside in prop::sample::select(vec![
            "",
            " AND ts >= to_timestamp_nanos(4)",
            " AND has_word(body, 'failed')",
            " AND attrs['service.name'] = 'web'",
            " AND body LIKE '%one%'",
            " AND note LIKE '%one%'",
            " AND note = 'ok done'",
            " AND code <> 3",
            " AND code > 4",
            " AND trace_id = X'01010101010101010101010101010101'",
        ]),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        rt.block_on(async {
            let f = Fixture::new(&objects, per_block, setup.index_trace_id).await;
            let sql = format!(
                "SELECT ts, trace_id, span_id, body, attrs FROM logs \
                 WHERE trace_id IS NOT NULL{beside}"
            );
            let (on, off) = f.both(setup, &sql).await;
            prop_assert_eq!(&on.rows, &off.rows);
            prop_assert!(on.scans[0].scanned <= off.scans[0].scanned);
            prop_assert_eq!(off.scans[0].without_trace_id, 0);
            if beside.is_empty() {
                let missing = f.blocks_without_trace_page();
                let all = f.blocks();
                prop_assert_eq!(on.scans[0], counts(all, all - missing, missing));
                prop_assert_eq!(off.scans[0], counts(all, all, 0));
            }
            Ok(())
        })?;
    }
}
