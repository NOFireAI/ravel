//! Issue #5190 (ADR-0087, ts on demand amendment): a SQL logs statement that
//! reads no `ts` reads `ts` on demand, so a surviving block whose skip-index
//! bounds lie inside the statement's ts window is fetched and decoded without
//! its `ts` pages. The plan line shows `ts=on_demand` and `blocks_ts_omitted`
//! counts those blocks; a statement that projects `ts`, groups by a `ts`
//! expression, sorts by `ts` or runs under a pending erasure reads `ts` in
//! every block as before.
//!
//! The fixture: two objects of sixteen blocks of a hundred rows in four row
//! groups, every object above `plan_whole_object_bound()`, no read cache, a
//! coalescing gap of zero and a coverage threshold above 1, so a scan whose
//! projection holds most of an object's bytes still fetches page ranges
//! rather than the whole object. The objects are L0 flushes, whose page-range
//! fetch is bridged down to four runs a segment (ADR-2066 decision 1); a byte
//! figure that must be exactly the pages fetched is taken over the same
//! objects marked L1, whose runs are not bridged.
//! Each object holds one stream whose resource attributes carry `region`. Row
//! `i` of block `b` of object `n` has `ts = (n * 16 + b) * 100 + i + 1`, the
//! word `w` in its body unless `i % 3 == 1`, a severity text that cycles with
//! `i / 2`, and a record attribute `user`. Every expected count is computed
//! from these rows; every block bound is read from the object's SKIP_IDX and
//! every page size from its PAGE_DIR.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::array::{Array, Int64Array, RecordBatch, TimestampNanosecondArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::physical_plan::{ExecutionPlan, collect};
use ravel_catalog::{Catalog, CatalogConfig, SegmentLevel, SegmentRef, Snapshot};
use ravel_logseg::footer;
use ravel_logseg::page_dir::PageDir;
use ravel_logseg::record::COL_TS;
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{
    AttrValue, ColumnSelection, FieldSel, LogRecord, Predicate, RlogConfig, RlogReader, RlogWriter,
    stream_attrs_bytes,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_query::{
    BlockRangeFetcher, EngineConfig, LogSegmentFetcher, PhaseWireByteCounts, QueryPhase,
    SegmentFetcher,
};
use ravel_sql::{
    DeclaredColumn, DeclaredType, METRIC_BLOCKS_TS_OMITTED, SpanSegmentFetcher, SqlConfig,
    SqlExecutor,
};
use ravel_types::TenantHash;
use ravel_types::accounting::QueryAccounting;
use uuid::Uuid;

const TENANT: TenantHash = TenantHash([51u8; 16]);
const OBJECTS: usize = 2;
const PARTITIONS: usize = 2;
const ROWS_PER_BLOCK: usize = 100;
const BLOCKS_PER_OBJECT: usize = 16;
const BLOCKS_PER_GROUP: usize = 4;
const REGIONS: [&str; OBJECTS] = ["eu-west", "us-east"];
const SEVERITIES: [&str; 3] = ["INFO", "WARN", "ERROR"];
/// The block of every object whose rows carry `zone` in the overflow fixture.
const ZONE_BLOCK: usize = 5;
/// The suffix probe: the directories' end of an object, never its BLOCKS.
const SUFFIX: u64 = 4_096;

/// Pseudo-random lower-case filler words (splitmix64), so no filler token is
/// `w` and compression cannot fold the body away.
fn filler(seed: u64) -> String {
    const ALPHABET: &[u8; 36] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    let mut state = seed;
    let mut out = String::new();
    for w in 0..4 {
        if w > 0 {
            out.push(' ');
        }
        for _ in 0..16 {
            state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^= z >> 31;
            out.push(ALPHABET[(z % 36) as usize] as char);
        }
    }
    out
}

/// One fixture row, as the expected figures read it.
#[derive(Clone, Debug)]
struct Row {
    ts: i64,
    w: bool,
    severity: &'static str,
    region: &'static str,
    user: String,
    zone: bool,
    body: String,
}

fn row(n: usize, b: usize, i: usize, overflow: bool) -> Row {
    let w = i % 3 != 1;
    let seed = ((n as u64) << 40) | ((b as u64) << 20) | i as u64;
    Row {
        ts: ((n * BLOCKS_PER_OBJECT + b) * ROWS_PER_BLOCK + i + 1) as i64,
        w,
        severity: SEVERITIES[(i / 2) % 3],
        region: REGIONS[n],
        user: format!("u{}", i % 5),
        zone: overflow && b == ZONE_BLOCK,
        body: if w {
            format!("w {}", filler(seed))
        } else {
            filler(seed)
        },
    }
}

fn record(r: &Row) -> LogRecord {
    let resource = vec![
        (
            "service.name".to_string(),
            AttrValue::Str("api".to_string()),
        ),
        ("region".to_string(), AttrValue::Str(r.region.to_string())),
    ];
    let mut attrs = vec![("user".to_string(), AttrValue::Str(r.user.clone()))];
    if r.zone {
        attrs.push(("zone".to_string(), AttrValue::Str("z".to_string())));
    }
    LogRecord {
        stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1.0", &[]),
        stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
        ts_ns: r.ts,
        observed_ts_ns: r.ts,
        severity_num: 9,
        severity_text: r.severity.to_string(),
        body: r.body.clone(),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs,
    }
}

/// `region` lives only in each stream's resource attributes; `zone` only in
/// the overflow fixture's `attrs_raw`.
fn declared() -> Vec<DeclaredColumn> {
    vec![
        DeclaredColumn::new("region", DeclaredType::Str),
        DeclaredColumn::new("zone", DeclaredType::Str),
    ]
}

fn key(n: usize) -> String {
    format!("logs/ts-on-demand-{n}.rlog")
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Get {
    key: String,
    start: u64,
    end: u64,
}

/// A pass-through store that records every GET.
struct RecordingStore {
    inner: Arc<MemoryStore>,
    gets: Mutex<Vec<Get>>,
}

#[async_trait]
impl ObjectStoreBackend for RecordingStore {
    async fn put(
        &self,
        key: &str,
        data: bytes::Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }
    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        let got = self.inner.get(key, range).await?;
        let len = got.data.len() as u64;
        let (start, end) = match range {
            GetRange::Full => (0, got.total_size),
            GetRange::Range(s, e) => (s, e),
            GetRange::Suffix(_) => (got.total_size - len, got.total_size),
        };
        self.gets.lock().expect("gets lock").push(Get {
            key: key.to_string(),
            start,
            end,
        });
        Ok(got)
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

/// One object's bytes, its blocks' SKIP_IDX bounds and its PAGE_DIR.
struct Layout {
    object: Vec<u8>,
    bounds: Vec<(i64, i64)>,
    page_dir: PageDir,
}

impl Layout {
    fn new(object: Vec<u8>) -> Self {
        let dirs =
            RlogReader::decode_directories(&object, &RlogConfig::default()).expect("directories");
        let bounds = dirs
            .skip_index()
            .l0
            .iter()
            .map(|e| (e.min_ts, e.max_ts))
            .collect();
        let page_dir = dirs.page_dir().as_ref().clone();
        Layout {
            object,
            bounds,
            page_dir,
        }
    }

    /// The blocks the reader's own prune keeps for `content`.
    fn survivors(&self, content: &Predicate) -> Vec<usize> {
        RlogReader::new(&self.object, &RlogConfig::default())
            .expect("open")
            .scan_blocks(content, &[], &ColumnSelection::all())
            .expect("prune")
            .survivor_block_indices()
    }

    /// The stored bytes of block `b`'s `ts` pages.
    fn ts_page(&self, b: usize) -> u64 {
        self.page_dir
            .block_pages(b as u32)
            .expect("block pages")
            .iter()
            .filter(|p| p.desc.column_id == COL_TS)
            .map(|p| p.desc.len)
            .sum()
    }

    /// The row group holding block `b`, and the stored bytes of that group's
    /// `ts` dictionary page, 0 when the chunk has none. A fetch reads the page
    /// once ahead of any of the chunk's `ts` pages.
    fn ts_dict(&self, b: usize) -> (usize, u64) {
        let b = b as u32;
        let g = self
            .page_dir
            .groups
            .iter()
            .position(|g| g.first_block <= b && b < g.first_block + g.block_count)
            .expect("a group");
        let dict = self.page_dir.groups[g]
            .chunks
            .iter()
            .find(|c| c.column_id == COL_TS)
            .and_then(|c| c.dict_page())
            .map_or(0, |d| d.len);
        (g, dict)
    }
}

struct Fixture {
    store: Arc<RecordingStore>,
    snapshot: Snapshot,
    rows: Vec<Row>,
    layouts: Vec<Layout>,
}

async fn fixture(overflow: bool) -> Fixture {
    let inner = Arc::new(MemoryStore::new());
    let mut segments = Vec::new();
    let mut layouts = Vec::new();
    let mut rows = Vec::new();
    for n in 0..OBJECTS {
        let object_rows: Vec<Row> = (0..BLOCKS_PER_OBJECT)
            .flat_map(|b| (0..ROWS_PER_BLOCK).map(move |i| row(n, b, i, overflow)))
            .collect();
        let mut w = RlogWriter::new(
            RlogConfig {
                block_target_records: ROWS_PER_BLOCK,
                group_target_blocks: BLOCKS_PER_GROUP,
                // One dynamic column: `user` takes it and `zone` overflows.
                max_dynamic_columns: if overflow {
                    1
                } else {
                    RlogConfig::default().max_dynamic_columns
                },
                ..RlogConfig::default()
            },
            ObjectIdentity {
                tenant_hash: TENANT.0,
                shard: 0,
                writer_id: [5u8; 16],
                writer_epoch: 1,
                writer_seq: n as u64 + 1,
            },
        );
        for r in &object_rows {
            w.push(record(r)).expect("push");
        }
        let bytes = w.finish().expect("finish");
        inner
            .put(
                &key(n),
                bytes::Bytes::from(bytes.clone()),
                PutOptions::default(),
            )
            .await
            .expect("put");
        segments.push(SegmentRef {
            data_object_key: key(n),
            object_size: bytes.len() as u64,
            min_event_ts_ns: object_rows.iter().map(|r| r.ts).min().expect("rows"),
            max_event_ts_ns: object_rows.iter().map(|r| r.ts).max().expect("rows"),
            ingest_hour_bucket: 0,
            sample_count: object_rows.len() as u64,
            series_count: 0,
            shard: 0,
            content_hash: *blake3::hash(&bytes).as_bytes(),
            writer_id: Uuid::from_u128(5),
            writer_epoch: 1,
            writer_seq: n as u64 + 1,
            created_unix_ns: 0,
            level: SegmentLevel::L0,
            segment_format_version: u32::from(footer::VERSION),
            declared_column_stats: Default::default(),
        });
        let layout = Layout::new(bytes);
        assert_eq!(layout.bounds.len(), BLOCKS_PER_OBJECT, "block count");
        layouts.push(layout);
        rows.extend(object_rows);
    }
    Fixture {
        store: Arc::new(RecordingStore {
            inner,
            gets: Mutex::new(Vec::new()),
        }),
        snapshot: Snapshot {
            segments,
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        },
        rows,
        layouts,
    }
}

/// How a statement runs.
#[derive(Clone, Copy)]
struct Setup {
    partitions: usize,
    /// `SqlConfig::late_materialization_extra_columns`.
    late: Option<usize>,
}

const DEFAULT: Setup = Setup {
    partitions: PARTITIONS,
    late: None,
};

/// What one statement returned and what its executed plan reports.
struct Run {
    batches: Vec<RecordBatch>,
    /// The executed plan rendered with its metrics, as `ravel-cli sql explain
    /// --analyze` prints it.
    analyzed: String,
    blocks_ts_omitted: usize,
    rowpath_batches: usize,
    segments_skipped_by_threshold: usize,
    phases: PhaseWireByteCounts,
}

impl Run {
    /// The `LogsScanExec` line of the executed plan.
    fn scan_line(&self) -> &str {
        self.analyzed
            .lines()
            .find(|l| l.contains("LogsScanExec:"))
            .expect("a LogsScanExec line")
    }

    fn on_demand(&self) -> bool {
        self.scan_line().contains(", ts=on_demand")
    }

    fn scan_bytes(&self) -> u64 {
        self.phases.phase(QueryPhase::Scan)
    }
}

fn find_scan(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    fn walk(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
        if plan.name() == "LogsScanExec" {
            return Some(Arc::clone(plan));
        }
        plan.children().iter().find_map(|c| walk(c))
    }
    walk(plan).expect("a LogsScanExec leaf")
}

fn sum_metric(scan: &Arc<dyn ExecutionPlan>, name: &str) -> usize {
    scan.metrics()
        .expect("metrics")
        .iter()
        .filter(|m| m.value().name() == name)
        .map(|m| m.value().as_usize())
        .sum()
}

async fn run(fx: &Fixture, sql: &str) -> Run {
    run_with(fx, &fx.snapshot, sql, DEFAULT).await
}

async fn run_with(fx: &Fixture, snapshot: &Snapshot, sql: &str, setup: Setup) -> Run {
    let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&fx.store) as Arc<dyn ObjectStoreBackend>;
    let sizes = snapshot.segments.iter().map(|s| s.object_size);
    let fetcher = LogSegmentFetcher::new(Arc::clone(&backend))
        .with_block_range(
            BlockRangeFetcher::new(Arc::clone(&backend))
                .with_coalesce_gap(0)
                .with_coverage_threshold(2.0)
                .with_whole_object_threshold(0)
                .with_suffix_len(SUFFIX),
        )
        .with_block_range_threshold(sizes.min().expect("segments") / 2);
    for seg in &snapshot.segments {
        assert!(
            seg.object_size > fetcher.plan_whole_object_bound(),
            "{} is above the whole-object bound",
            seg.data_object_key
        );
    }
    let wire = fetcher.phase_wire_byte_counter();
    let catalog =
        Arc::new(Catalog::new(Arc::clone(&backend), CatalogConfig::default()).expect("catalog"));
    let executor = SqlExecutor::new(
        catalog,
        SegmentFetcher::new(Arc::clone(&backend)),
        fetcher,
        SpanSegmentFetcher::new(Arc::clone(&backend)),
        SqlConfig {
            engine: EngineConfig {
                fetch_concurrency: setup.partitions,
                sql_partition_count: Some(setup.partitions),
                ..EngineConfig::default()
            },
            late_materialization_extra_columns: setup.late,
            ..SqlConfig::default()
        },
        1 << 30,
    );
    let pinned = executor
        .plan_pinned(
            TENANT,
            snapshot.clone(),
            sql,
            &QueryAccounting::new(),
            &declared(),
        )
        .await
        .expect("plan");
    let plan = pinned.create_physical_plan().await.expect("physical plan");
    let before = wire.snapshot();
    let batches = collect(Arc::clone(&plan), Arc::new(TaskContext::default()))
        .await
        .expect("collect");
    let phases = wire.snapshot().saturating_sub(&before);
    let analyzed = DisplayableExecutionPlan::with_metrics(plan.as_ref())
        .indent(true)
        .to_string();
    let scan = find_scan(&plan);
    Run {
        batches,
        analyzed,
        blocks_ts_omitted: sum_metric(&scan, METRIC_BLOCKS_TS_OMITTED),
        rowpath_batches: sum_metric(&scan, "rowpath_batches"),
        segments_skipped_by_threshold: sum_metric(&scan, "segments_skipped_by_threshold"),
        phases,
    }
}

/// Column `col` of every row, as an `i64`.
fn ints(batches: &[RecordBatch], col: usize) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|b| {
            let a = b
                .column(col)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64");
            (0..a.len()).map(|i| a.value(i)).collect::<Vec<_>>()
        })
        .collect()
}

/// Column `col` of every row, as text.
fn texts(batches: &[RecordBatch], col: usize) -> Vec<String> {
    batches
        .iter()
        .flat_map(|b| {
            let utf8 = cast(b.column(col), &DataType::Utf8).expect("cast");
            let a = utf8
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringArray>()
                .expect("Utf8")
                .clone();
            (0..a.len())
                .map(|i| a.value(i).to_string())
                .collect::<Vec<_>>()
        })
        .collect()
}

fn ts_window(t1: i64, t2: i64) -> Predicate {
    Predicate::TsRange {
        min_ns: t1,
        max_ns: t2,
    }
}

fn has_w() -> Predicate {
    Predicate::HasWord {
        field: FieldSel::Body,
        word: "w".to_string(),
    }
}

/// The surviving blocks of `has_word(body, 'w')` in `[t1, t2]` whose bounds
/// lie inside the window, per object, and the stored bytes of their `ts`
/// pages plus the `ts` dictionary page of every row group none of whose
/// survivors reads `ts`: what a statement reading `ts` on demand leaves
/// unread.
fn contained(fx: &Fixture, t1: i64, t2: i64) -> (usize, u64) {
    let content = Predicate::And(vec![ts_window(t1, t2), has_w()]);
    let mut blocks = 0;
    let mut bytes = 0;
    for l in &fx.layouts {
        // Per row group: (any survivor reads ts, the ts dictionary page).
        let mut groups: BTreeMap<usize, (bool, u64)> = BTreeMap::new();
        for b in l.survivors(&content) {
            let (min, max) = l.bounds[b];
            let omitted = min <= max && t1 <= min && max <= t2;
            let (g, dict) = l.ts_dict(b);
            groups.entry(g).or_insert((false, dict)).0 |= !omitted;
            if omitted {
                blocks += 1;
                bytes += l.ts_page(b);
            }
        }
        bytes += groups
            .values()
            .filter(|(reads, _)| !reads)
            .map(|(_, dict)| dict)
            .sum::<u64>();
    }
    (blocks, bytes)
}

/// Statement A's window: `t1` strictly inside object 0's block 3, `t2` on the
/// last row of object 1's block 9, both from SKIP_IDX.
fn window_a(fx: &Fixture) -> (i64, i64) {
    let (min, max) = fx.layouts[0].bounds[3];
    let t1 = min + (max - min) / 2;
    assert!(min < t1 && t1 < max, "t1 cuts block 3");
    let t2 = fx.layouts[1].bounds[9].1;
    assert!(
        fx.rows.iter().any(|r| r.ts == t2),
        "t2 is a row's ts: the block's last"
    );
    (t1, t2)
}

fn where_a(t1: i64, t2: i64) -> String {
    format!(
        "has_word(body, 'w') AND ts BETWEEN to_timestamp_nanos({t1}) AND to_timestamp_nanos({t2})"
    )
}

/// The acceptance case. Statement A counts the `w` rows of a window that cuts
/// block 3 of object 0 and ends on the last row of block 9 of object 1; B is
/// A with `min(ts)` added, so it reads `ts`. A returns the fixture's count,
/// shows `ts=on_demand` and counts every surviving block wholly inside the
/// window in `blocks_ts_omitted`; over the objects marked L1 its scan-phase
/// wire bytes are B's less exactly those blocks' `ts` pages, by PAGE_DIR. As
/// the L0 flushes they are, the four-run bridge can cover some of the `ts`
/// holes, so A reads less than B there by at most those pages.
#[tokio::test]
async fn count_over_a_window_that_cuts_a_block_matches_the_ts_reading_scan() {
    let fx = fixture(false).await;
    let (t1, t2) = window_a(&fx);
    let want = fx
        .rows
        .iter()
        .filter(|r| r.w && t1 <= r.ts && r.ts <= t2)
        .count() as i64;
    let want_min = fx
        .rows
        .iter()
        .filter(|r| r.w && t1 <= r.ts && r.ts <= t2)
        .map(|r| r.ts)
        .min()
        .expect("rows");
    let (omitted, ts_bytes) = contained(&fx, t1, t2);
    // Object 0's blocks 4 to 15 and object 1's blocks 0 to 9.
    assert_eq!(omitted, 22, "the contained survivors");

    let sql_a = format!("SELECT count(*) FROM logs WHERE {}", where_a(t1, t2));
    let sql_b = format!(
        "SELECT count(*), min(ts) FROM logs WHERE {}",
        where_a(t1, t2)
    );
    let a = run(&fx, &sql_a).await;
    let b = run(&fx, &sql_b).await;

    assert_eq!(ints(&a.batches, 0), vec![want], "A's count");
    assert_eq!(ints(&b.batches, 0), vec![want], "B's count");
    let min_ts: Vec<i64> = b
        .batches
        .iter()
        .flat_map(|batch| {
            let a = batch
                .column(1)
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .expect("min(ts)");
            (0..a.len()).map(|i| a.value(i)).collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(min_ts, vec![want_min], "B's min(ts)");

    assert!(a.on_demand(), "A reads ts on demand: {}", a.scan_line());
    assert!(!b.on_demand(), "B reads ts: {}", b.scan_line());
    assert_eq!(a.blocks_ts_omitted, omitted);
    assert!(
        a.scan_line()
            .contains(&format!("{METRIC_BLOCKS_TS_OMITTED}={omitted}")),
        "the analyzed plan prints the count: {}",
        a.scan_line()
    );
    assert_eq!(b.blocks_ts_omitted, 0);
    assert_eq!(
        a.phases.phase(QueryPhase::Plan),
        b.phases.phase(QueryPhase::Plan),
        "the plan phase reads no ts page"
    );
    assert!(ts_bytes > 0, "the contained blocks hold ts pages");
    assert!(
        a.scan_bytes() < b.scan_bytes() && b.scan_bytes() - a.scan_bytes() <= ts_bytes,
        "the L0 scan saves at most the ts pages: A {} B {} ts {ts_bytes}",
        a.scan_bytes(),
        b.scan_bytes()
    );

    let l1 = as_l1(&fx.snapshot);
    let a1 = run_with(&fx, &l1, &sql_a, DEFAULT).await;
    let b1 = run_with(&fx, &l1, &sql_b, DEFAULT).await;
    assert_eq!(ints(&a1.batches, 0), vec![want], "A's count over L1");
    assert_eq!(a1.blocks_ts_omitted, omitted);
    assert_eq!(
        a1.scan_bytes(),
        b1.scan_bytes() - ts_bytes,
        "A's scan reads B's pages less the contained blocks' ts pages"
    );
}

/// `snapshot` with every segment marked an L1 part, whose page-range fetch
/// is not bridged to a run cap.
fn as_l1(snapshot: &Snapshot) -> Snapshot {
    let mut out = snapshot.clone();
    for seg in &mut out.segments {
        seg.level = SegmentLevel::L1 {
            input_set_hash: [0u8; 32],
            part_index: 0,
        };
    }
    out
}

/// With no window every surviving block's bounds lie inside the unbounded
/// window, so a count reads no `ts` page at all.
#[tokio::test]
async fn a_count_with_no_window_omits_ts_in_every_surviving_block() {
    let fx = fixture(false).await;
    let want = fx.rows.iter().filter(|r| r.w).count() as i64;
    let survivors: usize = fx.layouts.iter().map(|l| l.survivors(&has_w()).len()).sum();
    assert_eq!(
        survivors,
        OBJECTS * BLOCKS_PER_OBJECT,
        "w is in every block"
    );

    let a = run(&fx, "SELECT count(*) FROM logs WHERE has_word(body, 'w')").await;
    assert_eq!(ints(&a.batches, 0), vec![want]);
    assert!(a.on_demand(), "{}", a.scan_line());
    assert_eq!(a.blocks_ts_omitted, survivors);
}

/// Grouping by `severity_text`, a block column, and by `region`, a declared
/// column whose value lives only in each stream's resource attributes: the
/// groups match the fixture, so `stream_ref` is still read, and no block reads
/// `ts`.
#[tokio::test]
async fn group_by_a_column_or_a_resource_attribute_reads_no_ts() {
    let fx = fixture(false).await;
    for (sql, field) in [
        (
            "SELECT severity_text, count(*) FROM logs WHERE has_word(body, 'w') \
             GROUP BY severity_text ORDER BY severity_text",
            (|r: &Row| r.severity.to_string()) as fn(&Row) -> String,
        ),
        (
            "SELECT region, count(*) FROM logs WHERE has_word(body, 'w') \
             GROUP BY region ORDER BY region",
            |r: &Row| r.region.to_string(),
        ),
    ] {
        let mut want: BTreeMap<String, i64> = BTreeMap::new();
        for r in fx.rows.iter().filter(|r| r.w) {
            *want.entry(field(r)).or_default() += 1;
        }
        let got = run(&fx, sql).await;
        let groups: BTreeMap<String, i64> = texts(&got.batches, 0)
            .into_iter()
            .zip(ints(&got.batches, 1))
            .collect();
        assert_eq!(groups, want, "{sql}");
        assert!(got.on_demand(), "{sql}: {}", got.scan_line());
        assert_eq!(got.blocks_ts_omitted, OBJECTS * BLOCKS_PER_OBJECT, "{sql}");
    }
}

/// A statement that groups by a `ts` expression or sorts by `ts` reads `ts`
/// in every block, and the TopK still prunes by its threshold: with one
/// partition visiting by descending maximum `ts`, object 1 fills the heap and
/// object 0 is skipped whole, unopened.
#[tokio::test]
async fn a_ts_expression_or_a_ts_sort_reads_ts_in_every_block() {
    let fx = fixture(false).await;
    let grouped = run(
        &fx,
        "SELECT date_trunc('minute', ts) AS m, count(*) FROM logs \
         WHERE has_word(body, 'w') GROUP BY m",
    )
    .await;
    let want = fx.rows.iter().filter(|r| r.w).count() as i64;
    assert!(
        fx.rows.iter().all(|r| r.ts < 60_000_000_000),
        "every row in the first minute"
    );
    assert_eq!(ints(&grouped.batches, 1), vec![want]);
    assert!(!grouped.on_demand(), "{}", grouped.scan_line());
    assert_eq!(grouped.blocks_ts_omitted, 0);

    const K: usize = 5;
    let sorted = run_with(
        &fx,
        &fx.snapshot,
        &format!("SELECT ts, body FROM logs WHERE has_word(body, 'w') ORDER BY ts DESC LIMIT {K}"),
        Setup {
            partitions: 1,
            late: None,
        },
    )
    .await;
    let mut want_ts: Vec<i64> = fx.rows.iter().filter(|r| r.w).map(|r| r.ts).collect();
    want_ts.sort_unstable_by(|a, b| b.cmp(a));
    want_ts.truncate(K);
    let got_ts: Vec<i64> = sorted
        .batches
        .iter()
        .flat_map(|batch| {
            let a = batch
                .column(0)
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .expect("ts");
            (0..a.len()).map(|i| a.value(i)).collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(got_ts, want_ts);
    assert!(!sorted.on_demand(), "{}", sorted.scan_line());
    assert!(
        sorted.scan_line().contains("topk_threshold=ts DESC"),
        "{}",
        sorted.scan_line()
    );
    assert_eq!(sorted.blocks_ts_omitted, 0);
    assert_eq!(
        sorted.segments_skipped_by_threshold, 1,
        "{}",
        sorted.analyzed
    );
}

/// A late-materialized TopK whose sort key and output hold no `ts`: phase 1
/// reads `ts` on demand, phase 2 reads through the record exit with `ts`
/// named, and the rows equal the single-phase plan's and the fixture's.
#[tokio::test]
async fn a_late_materialized_topk_without_ts_returns_the_single_phase_rows() {
    const K: usize = 5;
    let fx = fixture(false).await;
    let sql = format!(
        "SELECT severity_text, body, region FROM logs WHERE has_word(body, 'w') \
         ORDER BY body LIMIT {K}"
    );
    let late = run_with(
        &fx,
        &fx.snapshot,
        &sql,
        Setup {
            partitions: PARTITIONS,
            late: Some(1),
        },
    )
    .await;
    let single = run(&fx, &sql).await;
    assert!(
        late.analyzed.contains("LogsRowFetchExec"),
        "the rule fired: {}",
        late.analyzed
    );
    assert!(!single.analyzed.contains("LogsRowFetchExec"));
    assert!(late.on_demand(), "phase 1: {}", late.scan_line());
    assert!(single.on_demand(), "{}", single.scan_line());

    let mut want: Vec<&Row> = fx.rows.iter().filter(|r| r.w).collect();
    want.sort_by(|a, b| a.body.cmp(&b.body));
    want.truncate(K);
    let rows = |run: &Run| -> Vec<(String, String, String)> {
        texts(&run.batches, 0)
            .into_iter()
            .zip(texts(&run.batches, 1))
            .zip(texts(&run.batches, 2))
            .map(|((a, b), c)| (a, b, c))
            .collect()
    };
    let expected: Vec<(String, String, String)> = want
        .iter()
        .map(|r| (r.severity.to_string(), r.body.clone(), r.region.to_string()))
        .collect();
    assert_eq!(rows(&late), expected);
    assert_eq!(rows(&single), expected);
    assert_eq!(
        pretty_format_batches(&late.batches)
            .expect("format")
            .to_string(),
        pretty_format_batches(&single.batches)
            .expect("format")
            .to_string()
    );
}

/// A pending erasure reads `ts` per row on the row path, so statement A under
/// one does not read `ts` on demand, and the erased rows stay erased.
#[tokio::test]
async fn a_pending_erasure_keeps_ts_and_the_erased_rows_out() {
    let fx = fixture(false).await;
    let (t1, t2) = window_a(&fx);
    let snapshot = Snapshot {
        pending_erasure: vec![ravel_proto::commit::v1::ErasureRequest {
            predicate: vec![ravel_proto::commit::v1::ErasurePredicateMatcher {
                key: "user".to_string(),
                value: "u1".to_string(),
            }],
            ..Default::default()
        }],
        ..fx.snapshot.clone()
    };
    let want = fx
        .rows
        .iter()
        .filter(|r| r.w && t1 <= r.ts && r.ts <= t2 && r.user != "u1")
        .count() as i64;
    let erased = fx
        .rows
        .iter()
        .filter(|r| r.w && t1 <= r.ts && r.ts <= t2 && r.user == "u1")
        .count();
    assert!(erased > 0, "the erasure matches rows in the window");
    let got = run_with(
        &fx,
        &snapshot,
        &format!("SELECT count(*) FROM logs WHERE {}", where_a(t1, t2)),
        DEFAULT,
    )
    .await;
    assert_eq!(ints(&got.batches, 0), vec![want]);
    assert!(!got.on_demand(), "{}", got.scan_line());
    assert_eq!(got.blocks_ts_omitted, 0);
}

/// Statement A's shape over a fixture whose block 5 carries an `attrs_raw`
/// page (its rows' `zone` overflows): counting `zone` decodes `attrs_raw`, so
/// that block falls back to the row path, which builds it without `ts` like
/// the columnar blocks around it, and both counts match the fixture.
#[tokio::test]
async fn an_attrs_raw_block_inside_the_window_takes_the_row_path_without_ts() {
    let fx = fixture(true).await;
    let (t1, t2) = window_a(&fx);
    let in_a = |r: &&Row| r.w && t1 <= r.ts && r.ts <= t2;
    let want = fx.rows.iter().filter(in_a).count() as i64;
    let want_zone = fx.rows.iter().filter(in_a).filter(|r| r.zone).count() as i64;
    assert!(want_zone > 0, "block 5 lies in the window");
    let (omitted, _) = contained(&fx, t1, t2);

    let got = run(
        &fx,
        &format!(
            "SELECT count(*), count(zone) FROM logs WHERE {}",
            where_a(t1, t2)
        ),
    )
    .await;
    assert_eq!(ints(&got.batches, 0), vec![want]);
    assert_eq!(ints(&got.batches, 1), vec![want_zone]);
    assert!(got.on_demand(), "{}", got.scan_line());
    assert_eq!(
        got.rowpath_batches, OBJECTS,
        "block 5 of each object, one batch each"
    );
    assert_eq!(got.blocks_ts_omitted, omitted);
}
