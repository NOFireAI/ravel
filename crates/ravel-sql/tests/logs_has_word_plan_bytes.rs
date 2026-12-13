//! Issue #5019 (ADR-5009 decision 1): a logs statement whose block predicate
//! is `has_word` arms only plans each segment above the whole-object bound
//! from its footer, directories and BLOOM, reads no BLOCKS byte in the plan
//! phase, and carries the footer and directories into the scan. The first
//! plan-concurrency segments to plan also carry their tail bytes, and their
//! scan reads only BLOCKS; every other segment's scan reads its own footer and
//! trailer and BLOOM. The fix round's tests pin that cap under a finite fetch
//! memory budget, the refusal fallback, the peak and reuse figures, the `OR`
//! route and the projection. Issue #5021 adds an OR of `has_word` on the
//! body, pushed as one `AnyHasWord` arm, to the planned shapes.
//!
//! The fixture: six objects of sixteen blocks of a hundred rows in four row
//! groups, more objects than the scan's two partitions, every object above
//! `plan_whole_object_bound()`, and no read cache. The terms sit in row group
//! 1 (blocks 4 to 7) and nowhere else, so bloom prunes three of the four row
//! groups and a whole-object or skip-only plan reads them:
//!
//! - `error` in blocks 4 and 6, `connection` in 4 and 7, `timeout` in 6 and
//!   7, `disk` in 2 and 6; the phrase `connection timeout` in block 7 only;
//! - severity text `ERROR` in block 5, `INFO` everywhere else.
//!
//! Bloom is probabilistic, so the survivors each statement is checked against
//! are the reader's own prune over the whole object (`RlogReader::scan_blocks`),
//! which must hold every block with the terms and stay inside row groups 0 and
//! 1 (a false positive in group 0 is possible; groups 2 and 3 hold no term).
//!
//! Every GET is recorded by key and range in issue order. The plan pass runs
//! behind a barrier before any partition drains, so the first GETs, as many
//! as the per-phase counter charges to the plan phase, are the plan's.
//!
//! The reference is the whole-object route on the same objects: a fetcher
//! whose whole-object bound is above every object opens each one with one
//! whole-object GET and prunes in the open.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::array::{Int64Array, TimestampNanosecondArray};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::error::DataFusionError;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::{ExecutionPlan, collect};
use futures::TryStreamExt;
use ravel_catalog::{Catalog, CatalogConfig, SegmentLevel, SegmentRef, Snapshot};
use ravel_logseg::footer::{self, kind};
use ravel_logseg::page_dir::PageDir;
use ravel_logseg::record::{COL_BODY, COL_SEVERITY_TEXT, COL_TS};
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{
    AttrValue, ColumnSelection, FieldSel, LogRecord, Predicate, RlogConfig, RlogReader, RlogWriter,
    read_section, stream_attrs_bytes,
};
use ravel_memory::MemoryBudget;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_query::{
    BlockRangeFetcher, EngineConfig, LogFetchError, LogQuery, LogSegmentFetcher, PhaseAccounting,
    PhaseWireByteCounter, PhaseWireByteCounts, PlanWireSplit, QueryPhase, SegmentFetcher,
};
use ravel_sql::{
    DeclaredColumn, DeclaredType, LOG_COL_TS, LogsScanExec, SignalStats, SpanSegmentFetcher,
    SqlConfig, SqlError, SqlExecutor, logs_schema_with_declared,
};
use ravel_types::TenantHash;
use ravel_types::accounting::{QueryAccounting, QueryAccountingSnapshot};
use uuid::Uuid;

const TENANT: TenantHash = TenantHash([44u8; 16]);

const OBJECTS: usize = 6;
/// Fewer than [`OBJECTS`]: the scan holds more segments than partitions.
const PARTITIONS: usize = 2;
const ROWS_PER_BLOCK: usize = 100;
const BLOCKS_PER_OBJECT: usize = 16;
const BLOCKS_PER_GROUP: usize = 4;
const COALESCE_GAP: u64 = 1024;
/// The sections the plan places for a `has_word`-only statement: the four
/// directories and BLOOM.
const PLAN_SECTIONS: [u32; 5] = [
    kind::STREAM_DIR,
    kind::FIELD_DIR,
    kind::SKIP_IDX,
    kind::PAGE_DIR,
    kind::BLOOM,
];

/// Pseudo-random lower-case filler words (splitmix64), 24 characters each,
/// so no filler token is a term the statements look for and compression
/// cannot fold the body away.
fn filler(seed: u64, words: usize) -> String {
    const ALPHABET: &[u8; 36] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    let mut state = seed;
    let mut out = String::new();
    for w in 0..words {
        if w > 0 {
            out.push(' ');
        }
        for _ in 0..24 {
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

/// The terms row `i` of block `b` carries ahead of its filler.
fn terms(b: usize, i: usize) -> &'static str {
    match (b, i % 10) {
        (4, 0) => "error connection",
        (6, 0) => "error timeout disk",
        (2, 0) => "disk",
        (7, 0) if i.is_multiple_of(20) => "connection timeout",
        _ => "",
    }
}

fn record(n: usize, b: usize, i: usize) -> LogRecord {
    let resource = vec![(
        "service.name".to_string(),
        AttrValue::Str("api".to_string()),
    )];
    let ts = ((n * BLOCKS_PER_OBJECT + b) * ROWS_PER_BLOCK + i + 1) as i64;
    let seed = ((n as u64) << 40) | ((b as u64) << 20) | i as u64;
    let severity_text = if b == 5 && i.is_multiple_of(25) {
        "ERROR"
    } else {
        "INFO"
    };
    LogRecord {
        stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1.0", &[]),
        stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
        ts_ns: ts,
        observed_ts_ns: ts,
        severity_num: 9,
        severity_text: severity_text.to_string(),
        body: format!("{} {}", terms(b, i), filler(seed, 6)),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: vec![
            ("region".to_string(), AttrValue::Str("eu-west".to_string())),
            ("zone".to_string(), AttrValue::Str("a".to_string())),
        ],
    }
}

/// [`record`] for the mixed-arm statements (issue #5064): `region` is
/// `eu-west` in row group 1 only and `us-east` elsewhere, and a declared
/// `I64` `status` is `200 + 100 * group`, so a POSTINGS equality and a skip
/// index range each keep group 1 of the two groups `disk` is in.
fn mixed_record(n: usize, b: usize, i: usize) -> LogRecord {
    let group = b / BLOCKS_PER_GROUP;
    let region = if group == 1 { "eu-west" } else { "us-east" };
    let mut r = record(n, b, i);
    r.attrs = vec![
        ("region".to_string(), AttrValue::Str(region.to_string())),
        ("zone".to_string(), AttrValue::Str("a".to_string())),
        (
            "status".to_string(),
            AttrValue::I64(200 + 100 * group as i64),
        ),
    ];
    r
}

/// The attributes the mixed fixture's objects index in POSTINGS.
const MIXED_INDEXED: &[&str] = &["region", "zone"];

/// `region`, declared `Str`, so `region LIKE '%eu%'` is a `Contains` arm and
/// `region = 'eu-west'` a POSTINGS equality; `status`, declared `I64`, so
/// `status >= 300` is a skip-index range; `zone` stays undeclared, so
/// `attrs['zone'] = 'a'` is a POSTINGS equality.
fn declared() -> Vec<DeclaredColumn> {
    vec![
        DeclaredColumn::new("region", DeclaredType::Str),
        DeclaredColumn::new("status", DeclaredType::I64),
    ]
}

fn key(n: usize) -> String {
    format!("logs/has-word-plan-{n}.rlog")
}

async fn write_object_with(
    store: &dyn ObjectStoreBackend,
    n: usize,
    record: fn(usize, usize, usize) -> LogRecord,
    indexed: &[&str],
) -> (SegmentRef, Vec<u8>) {
    let records: Vec<LogRecord> = (0..BLOCKS_PER_OBJECT)
        .flat_map(|b| (0..ROWS_PER_BLOCK).map(move |i| record(n, b, i)))
        .collect();
    let mut w = RlogWriter::new(
        RlogConfig {
            block_target_records: ROWS_PER_BLOCK,
            group_target_blocks: BLOCKS_PER_GROUP,
            ..RlogConfig::default()
        },
        ObjectIdentity {
            tenant_hash: TENANT.0,
            shard: 0,
            writer_id: [9u8; 16],
            writer_epoch: 1,
            writer_seq: n as u64 + 1,
        },
    )
    .with_indexed_fields(indexed.iter().map(|f| (*f).to_string()).collect());
    for r in &records {
        w.push(r.clone()).expect("push");
    }
    let bytes = w.finish().expect("finish");
    store
        .put(
            &key(n),
            bytes::Bytes::from(bytes.clone()),
            PutOptions::default(),
        )
        .await
        .expect("put");
    let seg = SegmentRef {
        data_object_key: key(n),
        object_size: bytes.len() as u64,
        min_event_ts_ns: records.iter().map(|r| r.ts_ns).min().expect("nonempty"),
        max_event_ts_ns: records.iter().map(|r| r.ts_ns).max().expect("nonempty"),
        ingest_hour_bucket: 0,
        sample_count: records.len() as u64,
        series_count: 0,
        shard: 0,
        content_hash: *blake3::hash(&bytes).as_bytes(),
        writer_id: Uuid::from_u128(9),
        writer_epoch: 1,
        writer_seq: n as u64 + 1,
        created_unix_ns: 0,
        level: SegmentLevel::L0,
        segment_format_version: u32::from(footer::VERSION),
        declared_column_stats: Default::default(),
    };
    (seg, bytes)
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Get {
    key: String,
    start: u64,
    end: u64,
    suffix: bool,
}

/// A pass-through store that records every GET in issue order.
struct RecordingStore {
    inner: Arc<MemoryStore>,
    gets: Mutex<Vec<Get>>,
}

impl RecordingStore {
    fn take(&self) -> Vec<Get> {
        std::mem::take(&mut *self.gets.lock().expect("gets lock"))
    }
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
            suffix: matches!(range, GetRange::Suffix(_)),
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

/// The parts of one object's layout the assertions read.
struct Layout {
    object: Vec<u8>,
    size: u64,
    /// BLOCKS, `[start, end)`.
    blocks: (u64, u64),
    /// Every section the plan places, `(start, len)`.
    plan_sections: Vec<(u64, u64)>,
    /// The end of the last section the footer lists: the footer and trailer
    /// follow it.
    sections_end: u64,
    /// The decoded length of the four directory sections: what the plan
    /// barrier reserves for them.
    dirs_decoded: u64,
    page_dir: PageDir,
    /// Every section the footer lists, by kind, `(start, len)`.
    sections: BTreeMap<u32, (u64, u64)>,
}

impl Layout {
    fn new(object: &[u8]) -> Self {
        let f = footer::open(object).expect("footer");
        let section = |k: u32| *f.section(k).unwrap_or_else(|| panic!("section {k}"));
        let blocks = section(kind::BLOCKS);
        let page_dir = PageDir::decode(
            &read_section(object, &section(kind::PAGE_DIR), &RlogConfig::default())
                .expect("PAGE_DIR"),
        )
        .expect("decode PAGE_DIR");
        Layout {
            object: object.to_vec(),
            size: object.len() as u64,
            blocks: (blocks.offset, blocks.offset + blocks.len),
            plan_sections: PLAN_SECTIONS
                .iter()
                .map(|&k| {
                    let s = section(k);
                    (s.offset, s.len)
                })
                .collect(),
            sections_end: f
                .sections
                .iter()
                .map(|s| s.offset + s.len)
                .max()
                .expect("sections"),
            dirs_decoded: [
                kind::STREAM_DIR,
                kind::FIELD_DIR,
                kind::SKIP_IDX,
                kind::PAGE_DIR,
            ]
            .iter()
            .map(|&k| section(k).uncomp_len)
            .sum(),
            page_dir,
            sections: f
                .sections
                .iter()
                .map(|s| (s.kind, (s.offset, s.len)))
                .collect(),
        }
    }

    /// Bytes from the end of BLOCKS to the end of the object.
    fn tail(&self) -> u64 {
        self.size - self.blocks.1
    }

    /// What the plan reads with a `suffix`-byte probe: the probe, then each
    /// plan section the probe does not wholly hold.
    fn plan_bytes(&self, suffix: u64) -> u64 {
        let probe_start = self.size - suffix;
        suffix
            + self
                .plan_sections
                .iter()
                .filter(|(start, _)| *start < probe_start)
                .map(|(_, len)| len)
                .sum::<u64>()
    }

    /// BLOOM, `(start, len)`.
    fn bloom(&self) -> (u64, u64) {
        self.plan_sections[4]
    }

    /// The tail reads, as `(GETs, bytes)`, of a scan that carries this
    /// object's footer and directories but not its tail bytes: the footer and
    /// trailer after the last section, then BLOOM.
    fn scan_tail_reads(&self) -> (u64, u64) {
        (2, self.size - self.sections_end + self.bloom().1)
    }

    /// The tail bytes a plan with a `suffix`-byte probe offers its scan
    /// (`ravel_query::PlanSections`): the probe, and BLOOM when the probe
    /// does not hold all of it.
    fn carry_bytes(&self, suffix: u64) -> u64 {
        let (start, len) = self.bloom();
        if start < self.size - suffix {
            suffix + len
        } else {
            suffix
        }
    }

    /// The `[start, end)` byte span of row group `g` in BLOCKS.
    fn group_span(&self, g: usize) -> (u64, u64) {
        let group = &self.page_dir.groups[g];
        let extents: Vec<(u64, u64)> = group
            .chunks
            .iter()
            .filter_map(|c| c.extent())
            .map(|(o, l)| (self.blocks.0 + o, self.blocks.0 + o + l))
            .collect();
        (
            extents.iter().map(|e| e.0).min().expect("chunks"),
            extents.iter().map(|e| e.1).max().expect("chunks"),
        )
    }

    /// The blocks the reader's own prune keeps for `content` over the whole
    /// object.
    fn survivors(&self, content: &Predicate) -> Vec<usize> {
        RlogReader::new(&self.object, &RlogConfig::default())
            .expect("open")
            .scan_blocks(content, &[], &ColumnSelection::all())
            .expect("prune")
            .survivor_block_indices()
    }

    /// The stored bytes of block `b`'s page of `column`.
    fn page(&self, b: usize, column: u32) -> u64 {
        self.page_dir
            .block_pages(b as u32)
            .expect("block pages")
            .iter()
            .filter(|p| p.desc.column_id == column)
            .map(|p| p.desc.len)
            .sum()
    }
}

struct Fixture {
    store: Arc<RecordingStore>,
    snapshot: Snapshot,
    layouts: BTreeMap<String, Layout>,
}

async fn fixture() -> Fixture {
    fixture_with(record, &[]).await
}

async fn fixture_with(record: fn(usize, usize, usize) -> LogRecord, indexed: &[&str]) -> Fixture {
    let inner = Arc::new(MemoryStore::new());
    let mut segments = Vec::new();
    let mut layouts = BTreeMap::new();
    for n in 0..OBJECTS {
        let (seg, bytes) = write_object_with(inner.as_ref(), n, record, indexed).await;
        layouts.insert(seg.data_object_key.clone(), Layout::new(&bytes));
        segments.push(seg);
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
        layouts,
    }
}

impl Fixture {
    /// The shortest object tail: a probe of this length holds no BLOCKS byte
    /// of any object.
    fn suffix(&self) -> u64 {
        self.layouts
            .values()
            .map(Layout::tail)
            .min()
            .expect("objects")
    }
}

/// Which route the fetcher gives these objects.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Route {
    /// Every object above the whole-object bound: planned.
    Planned,
    /// Every object at or under it: opened whole, unplanned.
    WholeObject,
}

/// The fetcher over `fx`'s store, with no read cache.
fn log_fetcher(fx: &Fixture, route: Route) -> LogSegmentFetcher {
    let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&fx.store) as Arc<dyn ObjectStoreBackend>;
    let sizes = fx.snapshot.segments.iter().map(|s| s.object_size);
    let threshold = match route {
        Route::Planned => sizes.min().expect("segments") / 2,
        Route::WholeObject => sizes.max().expect("segments"),
    };
    LogSegmentFetcher::new(Arc::clone(&backend))
        .with_block_range(
            BlockRangeFetcher::new(backend)
                .with_suffix_len(fx.suffix())
                .with_coalesce_gap(COALESCE_GAP),
        )
        .with_block_range_threshold(threshold)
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

struct Run {
    batches: Vec<RecordBatch>,
    plan_full_reads: usize,
    blocks_scanned: usize,
    blocks_total: usize,
    unplanned: usize,
    /// Every data-object GET, in issue order.
    gets: Vec<Get>,
    phases: PhaseWireByteCounts,
}

async fn run(fx: &Fixture, route: Route, sql: &str) -> Run {
    run_on(fx, log_fetcher(fx, route), route, sql).await
}

/// [`run`] through `fetcher`, which gives the objects `route`.
async fn run_on(fx: &Fixture, fetcher: LogSegmentFetcher, route: Route, sql: &str) -> Run {
    for seg in &fx.snapshot.segments {
        assert_eq!(
            seg.object_size > fetcher.plan_whole_object_bound(),
            route == Route::Planned,
            "{} sits on the route's side of the whole-object bound",
            seg.data_object_key
        );
    }
    let wire = fetcher.phase_wire_byte_counter();
    let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&fx.store) as Arc<dyn ObjectStoreBackend>;
    let catalog =
        Arc::new(Catalog::new(Arc::clone(&backend), CatalogConfig::default()).expect("catalog"));
    let executor = SqlExecutor::new(
        catalog,
        SegmentFetcher::new(Arc::clone(&backend)),
        fetcher,
        SpanSegmentFetcher::new(Arc::clone(&backend)),
        SqlConfig {
            engine: EngineConfig {
                fetch_concurrency: PARTITIONS,
                sql_partition_count: Some(PARTITIONS),
                ..EngineConfig::default()
            },
            ..SqlConfig::default()
        },
        1 << 30,
    );
    let pinned = executor
        .plan_pinned(
            TENANT,
            fx.snapshot.clone(),
            sql,
            &QueryAccounting::new(),
            &declared(),
        )
        .await
        .expect("plan");
    let plan = pinned.create_physical_plan().await.expect("physical plan");
    fx.store.take();
    let before = wire.snapshot();
    let batches = collect(Arc::clone(&plan), Arc::new(TaskContext::default()))
        .await
        .expect("collect");
    let phases = wire.snapshot().saturating_sub(&before);
    let gets: Vec<Get> = fx
        .store
        .take()
        .into_iter()
        .filter(|g| fx.layouts.contains_key(&g.key))
        .collect();
    let scan = find_scan(&plan);
    assert_eq!(
        scan.properties().output_partitioning().partition_count(),
        PARTITIONS
    );
    Run {
        batches,
        plan_full_reads: sum_metric(&scan, "plan_full_reads"),
        blocks_scanned: sum_metric(&scan, "blocks_scanned"),
        blocks_total: sum_metric(&scan, "blocks_total"),
        unplanned: sum_metric(&scan, "segments_unplanned"),
        gets,
        phases,
    }
}

fn count(batches: &[RecordBatch]) -> i64 {
    batches
        .iter()
        .find(|b| b.num_rows() > 0)
        .expect("one result row")
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count(*) is Int64")
        .value(0)
}

/// The rendered data rows, header excluded, sorted.
fn sorted_rows(batches: &[RecordBatch]) -> Vec<String> {
    let mut lines: Vec<String> = pretty_format_batches(batches)
        .expect("render")
        .to_string()
        .lines()
        .filter(|l| l.starts_with("| "))
        .skip(1)
        .map(str::to_string)
        .collect();
    lines.sort();
    lines
}

/// One `has_word`-only shape: the `WHERE` clause, the same predicate as the
/// reader's content arm, the blocks of every object that hold all its terms,
/// and its matching rows per object.
struct Shape {
    label: &'static str,
    predicate: &'static str,
    content: fn() -> Predicate,
    /// The column the arms test, whose pages the scan has to read.
    column: u32,
    holders: &'static [usize],
    rows_per_object: i64,
}

fn word(field: FieldSel, w: &str) -> Predicate {
    Predicate::HasWord {
        field,
        word: w.to_string(),
    }
}

/// The OR of a phrase and a word on the body: block 7 holds the phrase (5
/// rows), blocks 2 and 6 the word (10 rows each). Block 4 holds `connection`
/// and block 6 `timeout`, each only part of the phrase.
const OR_PREDICATE: &str = "has_word(body, 'connection timeout') OR has_word(body, 'disk')";

fn or_content() -> Predicate {
    Predicate::AnyHasWord {
        field: FieldSel::Body,
        words: vec!["connection timeout".to_string(), "disk".to_string()],
    }
}

const SHAPES: [Shape; 5] = [
    Shape {
        label: "one word",
        predicate: "has_word(body, 'error')",
        content: || word(FieldSel::Body, "error"),
        column: COL_BODY,
        holders: &[4, 6],
        rows_per_object: 20,
    },
    Shape {
        label: "phrase",
        predicate: "has_word(body, 'connection timeout')",
        content: || word(FieldSel::Body, "connection timeout"),
        column: COL_BODY,
        holders: &[7],
        rows_per_object: 5,
    },
    Shape {
        label: "two words AND-ed",
        predicate: "has_word(body, 'error') AND has_word(body, 'disk')",
        content: || {
            Predicate::And(vec![
                word(FieldSel::Body, "error"),
                word(FieldSel::Body, "disk"),
            ])
        },
        column: COL_BODY,
        holders: &[6],
        rows_per_object: 10,
    },
    Shape {
        label: "severity_text",
        predicate: "has_word(severity_text, 'error')",
        content: || word(FieldSel::SeverityText, "error"),
        column: COL_SEVERITY_TEXT,
        holders: &[5],
        rows_per_object: 4,
    },
    Shape {
        label: "phrase OR word",
        predicate: OR_PREDICATE,
        content: or_content,
        column: COL_BODY,
        holders: &[2, 6, 7],
        rows_per_object: 25,
    },
];

/// The plan and scan reads of one `has_word`-only statement on the planned
/// route, asserted against the layouts: (a) the plan reads its probe and the
/// plan sections it misses, no BLOCKS byte, and less than BLOCKS; (b) no plan
/// whole-object read; (c) no scan probe, no scan GET outside BLOCKS on the
/// `PARTITIONS` objects that kept their tail, and exactly the footer and
/// trailer and BLOOM on every other; (d) the scan's BLOCKS reads lie inside
/// the survivors' row-group spans and hold at least their tested column's
/// pages, and the scan decodes exactly the survivor blocks.
fn assert_planned_reads(fx: &Fixture, shape: &Shape, run: &Run) {
    let label = shape.label;
    let plan_requests = run.phases.phase_requests(QueryPhase::Plan) as usize;
    let (plan, scan) = run.gets.split_at(plan_requests);
    let plan_bytes: u64 = plan.iter().map(|g| g.end - g.start).sum();
    assert_eq!(
        plan_bytes,
        run.phases.phase(QueryPhase::Plan),
        "{label}: the first GETs are the plan phase's"
    );

    // (a) Exactly the probe plus the plan sections it did not hold, per
    // object, and none of it BLOCKS.
    let suffix = fx.suffix();
    let expected_plan: u64 = fx.layouts.values().map(|l| l.plan_bytes(suffix)).sum();
    assert_eq!(plan_bytes, expected_plan, "{label}: plan bytes");
    let blocks_bytes: u64 = fx.layouts.values().map(|l| l.blocks.1 - l.blocks.0).sum();
    assert!(
        plan_bytes < blocks_bytes,
        "{label}: the plan moves {plan_bytes} bytes, under the {blocks_bytes} BLOCKS bytes"
    );
    for g in plan {
        let l = &fx.layouts[&g.key];
        assert!(
            g.end <= l.blocks.0 || l.blocks.1 <= g.start,
            "{label}: plan GET {g:?} reads BLOCKS"
        );
    }
    let probed: BTreeSet<&String> = plan.iter().filter(|g| g.suffix).map(|g| &g.key).collect();
    assert_eq!(probed.len(), OBJECTS, "{label}: one plan probe per object");

    // (b)
    assert_eq!(run.plan_full_reads, 0, "{label}: plan_full_reads");

    // (c) The first `PARTITIONS` objects to plan (the plan concurrency) keep
    // their tail bytes, and their scan places the carried footer, directories
    // and tail: no probe, nothing outside BLOCKS. Every other object carries
    // its footer and directories alone, and its scan reads the probe and the
    // BLOOM section the probe misses, and nothing else outside BLOCKS.
    assert!(scan.iter().all(|g| !g.suffix), "{label}: no scan probe");
    let tail_reader: BTreeSet<&String> = scan
        .iter()
        .filter(|g| {
            let l = &fx.layouts[&g.key];
            !(l.blocks.0 <= g.start && g.end <= l.blocks.1)
        })
        .map(|g| &g.key)
        .collect();
    assert_eq!(
        tail_reader.len(),
        OBJECTS - PARTITIONS,
        "{label}: objects past the sections cap read their own tail"
    );
    let mut tail_gets = 0;
    let mut tail_bytes = 0;
    for k in &tail_reader {
        let (gets, bytes) = fx.layouts[*k].scan_tail_reads();
        tail_gets += gets;
        tail_bytes += bytes;
    }
    assert_eq!(
        (
            run.phases.phase_requests(QueryPhase::Probe),
            run.phases.phase(QueryPhase::Probe)
        ),
        (tail_gets, tail_bytes),
        "{label}: the capped objects' tail reads"
    );
    let scan_tail: Vec<&Get> = scan
        .iter()
        .filter(|g| {
            let l = &fx.layouts[&g.key];
            !(l.blocks.0 <= g.start && g.end <= l.blocks.1)
        })
        .collect();
    assert_eq!(scan_tail.len() as u64, tail_gets, "{label}: {scan_tail:?}");
    for g in &scan_tail {
        assert!(
            tail_reader.contains(&g.key),
            "{label}: scan GET {g:?} outside BLOCKS on an object that kept its tail"
        );
    }
    let scan: Vec<Get> = scan
        .iter()
        .filter(|g| {
            let l = &fx.layouts[&g.key];
            l.blocks.0 <= g.start && g.end <= l.blocks.1
        })
        .cloned()
        .collect();

    // (d) The scan's runs, however coalesced or bridged, lie inside the
    // row groups of the reader's survivors, and they hold at least each
    // survivor's page of the tested column; the scan decodes exactly those
    // survivors.
    let scan_bytes: u64 = scan.iter().map(|g| g.end - g.start).sum();
    assert_eq!(scan_bytes, run.phases.phase(QueryPhase::Scan), "{label}");
    let content = (shape.content)();
    let mut upper = 0;
    let mut lower = 0;
    let mut survivors_total = 0;
    let mut survivor_groups: BTreeMap<&String, BTreeSet<usize>> = BTreeMap::new();
    for (k, l) in &fx.layouts {
        let survivors = l.survivors(&content);
        for b in shape.holders {
            assert!(survivors.contains(b), "{label}: {k} keeps block {b}");
        }
        let groups: BTreeSet<usize> = survivors.iter().map(|b| b / BLOCKS_PER_GROUP).collect();
        assert!(
            groups.iter().all(|&g| g <= 1),
            "{label}: {k}: bloom keeps {survivors:?}, outside groups 0 and 1"
        );
        for &g in &groups {
            let (start, end) = l.group_span(g);
            upper += end - start;
        }
        lower += survivors
            .iter()
            .map(|&b| l.page(b, shape.column))
            .sum::<u64>();
        survivors_total += survivors.len();
        survivor_groups.insert(k, groups);
    }
    assert!(
        survivors_total * 4 < OBJECTS * BLOCKS_PER_OBJECT,
        "{label}: bloom keeps {survivors_total} blocks, under a quarter"
    );
    for g in scan {
        let l = &fx.layouts[&g.key];
        assert!(
            survivor_groups[&g.key].iter().any(|&grp| {
                let (start, end) = l.group_span(grp);
                start <= g.start && g.end <= end
            }),
            "{label}: scan GET {g:?} reaches outside the survivors' row groups"
        );
    }
    assert!(
        lower <= scan_bytes && scan_bytes <= upper,
        "{label}: scan bytes {scan_bytes} outside [{lower}, {upper}]"
    );
    assert_eq!(
        run.blocks_scanned, survivors_total,
        "{label}: the scan decodes exactly the reader's survivors"
    );
}

#[tokio::test]
async fn has_word_plan_reads_no_blocks_bytes_uncached() {
    let fx = fixture().await;
    for shape in &SHAPES {
        let count_sql = format!("SELECT COUNT(*) FROM logs WHERE {}", shape.predicate);
        let select_sql = format!("SELECT ts, body FROM logs WHERE {}", shape.predicate);

        let counted = run(&fx, Route::Planned, &count_sql).await;
        let selected = run(&fx, Route::Planned, &select_sql).await;
        eprintln!(
            "[{}] count: plan {} B in {} GETs, scan {} B in {} GETs",
            shape.label,
            counted.phases.phase(QueryPhase::Plan),
            counted.phases.phase_requests(QueryPhase::Plan),
            counted.phases.phase(QueryPhase::Scan),
            counted.phases.phase_requests(QueryPhase::Scan),
        );
        assert_planned_reads(&fx, shape, &counted);
        assert_planned_reads(&fx, shape, &selected);

        // (e) The same answer as the whole-object route on the same objects.
        let whole_count = run(&fx, Route::WholeObject, &count_sql).await;
        let whole_select = run(&fx, Route::WholeObject, &select_sql).await;
        for whole in [&whole_count, &whole_select] {
            assert_eq!(whole.unplanned, OBJECTS, "{}", shape.label);
            assert_eq!(
                whole.gets.len(),
                OBJECTS,
                "{}: the reference reads each object once, whole",
                shape.label
            );
        }
        let expected = OBJECTS as i64 * shape.rows_per_object;
        assert_eq!(count(&whole_count.batches), expected, "{}", shape.label);
        assert_eq!(count(&counted.batches), expected, "{}", shape.label);
        let rows = sorted_rows(&selected.batches);
        assert_eq!(rows.len(), expected as usize, "{}", shape.label);
        assert_eq!(
            rows,
            sorted_rows(&whole_select.batches),
            "{}: the planned route returns the whole-object route's rows",
            shape.label
        );
    }
}

/// A statement that is not `has_word`-only keeps its route: a `has_word` arm
/// AND-ed with a `LIKE` (a `Contains` arm) still plans through the
/// whole-object fallback, counted in `plan_full_reads`, and so does an
/// attribute equality (a POSTINGS prune).
#[tokio::test]
async fn non_has_word_statements_keep_their_route() {
    let fx = fixture().await;
    for (label, predicate) in [
        (
            "has_word with LIKE",
            "has_word(body, 'error') AND region LIKE '%eu%'",
        ),
        ("attribute equality", "attrs['zone'] = 'a'"),
    ] {
        let sql = format!("SELECT COUNT(*) FROM logs WHERE {predicate}");
        let planned = run(&fx, Route::Planned, &sql).await;
        assert_eq!(
            planned.plan_full_reads, OBJECTS,
            "{label}: every object's plan reads through the fallback"
        );
        let plan_requests = planned.phases.phase_requests(QueryPhase::Plan) as usize;
        let reads_blocks = planned.gets[..plan_requests].iter().any(|g| {
            let l = &fx.layouts[&g.key];
            g.start < l.blocks.1 && l.blocks.0 < g.end
        });
        assert!(
            reads_blocks,
            "{label}: the fallback plan reads BLOCKS bytes"
        );
        let whole = run(&fx, Route::WholeObject, &sql).await;
        assert_eq!(
            count(&planned.batches),
            count(&whole.batches),
            "{label}: the same answer either way"
        );
    }
}

/// A disjunction the pushdown does not rewrite keeps its route: one that
/// mixes `has_word` with another shape, and one of `has_word` on two columns.
/// The pushdown extracts no content arm from either, so the scan holds no
/// block predicate and DataFusion's residual filter decides every row. Over
/// the full window that is the predicate-free fast path: no plan pass at all
/// (no plan GET, nothing in `plan_full_reads`), every block read, GET for GET
/// what a statement whose only filter is a residual on `body` reads. The
/// answer is the whole-object route's.
#[tokio::test]
async fn disjunctions_not_rewritten_keep_their_route() {
    let fx = fixture().await;
    let residual = run(
        &fx,
        Route::Planned,
        "SELECT COUNT(*) FROM logs WHERE length(body) > 0",
    )
    .await;
    let shape = |r: &Run| {
        let mut gets: Vec<(String, u64, u64)> = r
            .gets
            .iter()
            .map(|g| (g.key.clone(), g.start, g.end))
            .collect();
        gets.sort();
        (
            r.plan_full_reads,
            r.unplanned,
            r.phases.phase_requests(QueryPhase::Plan),
            r.phases.phase(QueryPhase::Plan),
            r.phases.phase(QueryPhase::Scan),
            gets,
        )
    };
    // `error` in blocks 4 and 6 (20 rows), severity text `ERROR` in block 5
    // (4 rows).
    for (label, predicate) in [
        (
            "has_word OR an equality",
            "has_word(body, 'error') OR severity_text = 'ERROR'",
        ),
        (
            "has_word on two columns",
            "has_word(body, 'error') OR has_word(severity_text, 'error')",
        ),
    ] {
        let sql = format!("SELECT COUNT(*) FROM logs WHERE {predicate}");
        let planned = run(&fx, Route::Planned, &sql).await;
        assert_eq!(
            shape(&planned),
            shape(&residual),
            "{label}: the OR statement reads what a residual-only statement reads"
        );
        assert_eq!(
            (
                planned.plan_full_reads,
                planned.phases.phase_requests(QueryPhase::Plan)
            ),
            (0, 0),
            "{label}: no plan pass"
        );
        assert_eq!(
            (planned.blocks_scanned, planned.blocks_total),
            (OBJECTS * BLOCKS_PER_OBJECT, OBJECTS * BLOCKS_PER_OBJECT),
            "{label}: no block is pruned"
        );
        let whole = run(&fx, Route::WholeObject, &sql).await;
        assert_eq!(count(&planned.batches), OBJECTS as i64 * 24, "{label}");
        assert_eq!(count(&planned.batches), count(&whole.batches), "{label}");
    }
}

/// Issue #5021 (ADR-5009 decision 3), through the logs table provider and
/// scan: an OR of `has_word` on the body is pushed as one `AnyHasWord`.
///
/// - (a) It bloom-prunes: of the 96 blocks, the scan decodes the 18 holding
///   the phrase `connection timeout` (block 7) or `disk` (blocks 2 and 6) in
///   each object, exactly the reader's own survivors. Blocks 4 and 6, which
///   hold only one token of the phrase, are not kept for it.
/// - (b) Its rows are the rows of the same disjunction left to DataFusion's
///   `has_word` UDF: the statement with `OR length(body) < 0` appended, which
///   matches no row and is not rewritten, so nothing is pushed and every block
///   is scanned.
/// - (c) and (d) are `disjunctions_not_rewritten_keep_their_route`.
/// - (e) It takes the bloom-guided plan: no whole-object plan read, no BLOCKS
///   byte in the plan phase.
/// - (f) A phrase word inside the OR matches consecutive tokens only: block
///   6's rows read `error timeout disk`, so the bloom keeps block 6 for `disk
///   timeout`, and none of its rows match.
#[tokio::test]
async fn or_of_has_word_prunes_blocks_and_matches_udf() {
    let fx = fixture().await;
    let total = OBJECTS * BLOCKS_PER_OBJECT;
    for (label, predicate, words, rows_per_object, scanned) in [
        (
            "phrase OR word",
            OR_PREDICATE,
            &["connection timeout", "disk"][..],
            25,
            18,
        ),
        (
            "two phrases",
            "has_word(body, 'connection timeout') OR has_word(body, 'disk timeout')",
            &["connection timeout", "disk timeout"][..],
            5,
            12,
        ),
    ] {
        let pushed_sql = format!("SELECT ts, body FROM logs WHERE {predicate}");
        let udf_sql = format!("SELECT ts, body FROM logs WHERE {predicate} OR length(body) < 0");
        let pushed = run(&fx, Route::Planned, &pushed_sql).await;
        let udf = run(&fx, Route::Planned, &udf_sql).await;

        // (a)
        let content = Predicate::AnyHasWord {
            field: FieldSel::Body,
            words: words.iter().map(|w| w.to_string()).collect(),
        };
        let survivors: usize = fx
            .layouts
            .values()
            .map(|l| l.survivors(&content).len())
            .sum();
        assert_eq!(pushed.blocks_total, total, "{label}");
        assert_eq!(pushed.blocks_scanned, scanned, "{label}: blocks scanned");
        assert_eq!(survivors, scanned, "{label}: the reader's survivors");
        assert_eq!(
            udf.blocks_scanned, total,
            "{label}: the UDF path prunes nothing"
        );

        // (b) and (f)
        let rows = sorted_rows(&pushed.batches);
        assert_eq!(rows.len(), OBJECTS * rows_per_object, "{label}");
        assert_eq!(
            rows,
            sorted_rows(&udf.batches),
            "{label}: pushed rows equal the UDF's"
        );

        // (e)
        assert_eq!(pushed.plan_full_reads, 0, "{label}: plan_full_reads");
        assert_eq!(pushed.unplanned, 0, "{label}: every segment planned");
        let plan_requests = pushed.phases.phase_requests(QueryPhase::Plan) as usize;
        assert!(
            plan_requests >= OBJECTS,
            "{label}: one plan probe per object"
        );
        for g in &pushed.gets[..plan_requests] {
            let l = &fx.layouts[&g.key];
            assert!(
                g.end <= l.blocks.0 || l.blocks.1 <= g.start,
                "{label}: plan GET {g:?} reads BLOCKS"
            );
        }
    }
}

/// The scan of a `has_word`-only statement applies the projection: with no
/// coalesce gap every surviving `(row group, column)` chunk is its own range,
/// so `SELECT ts, body` reads exactly the survivors' `body` pages more than
/// `COUNT(*)` does under the same `severity_text` arm. (Under a `body` arm
/// the two read the same bytes: the arm needs `body`, and `ts` is always
/// decoded.)
#[tokio::test]
async fn the_scan_reads_only_the_projected_pages() {
    let fx = fixture().await;
    let content = word(FieldSel::SeverityText, "error");
    let gapless = || {
        let backend: Arc<dyn ObjectStoreBackend> =
            Arc::clone(&fx.store) as Arc<dyn ObjectStoreBackend>;
        let threshold = fx
            .snapshot
            .segments
            .iter()
            .map(|s| s.object_size)
            .min()
            .expect("segments")
            / 2;
        LogSegmentFetcher::new(Arc::clone(&backend))
            .with_block_range(
                BlockRangeFetcher::new(backend)
                    .with_suffix_len(fx.suffix())
                    .with_coalesce_gap(0),
            )
            .with_block_range_threshold(threshold)
    };
    let pages = |columns: &[u32]| -> u64 {
        fx.layouts
            .values()
            .map(|l| {
                l.survivors(&content)
                    .iter()
                    .map(|&b| columns.iter().map(|&c| l.page(b, c)).sum::<u64>())
                    .sum::<u64>()
            })
            .sum()
    };
    let counted = run_on(
        &fx,
        gapless(),
        Route::Planned,
        "SELECT COUNT(*) FROM logs WHERE has_word(severity_text, 'error')",
    )
    .await;
    let selected = run_on(
        &fx,
        gapless(),
        Route::Planned,
        "SELECT ts, body FROM logs WHERE has_word(severity_text, 'error')",
    )
    .await;
    let body = pages(&[COL_BODY]);
    let counted_bytes = counted.phases.phase(QueryPhase::Scan);
    assert!(
        counted_bytes >= pages(&[COL_TS, COL_SEVERITY_TEXT]) && counted_bytes < body,
        "COUNT(*) reads the survivors' ts and severity_text pages and no body page: \
         {counted_bytes}"
    );
    assert_eq!(
        selected.phases.phase(QueryPhase::Scan) - counted.phases.phase(QueryPhase::Scan),
        body,
        "SELECT ts, body reads the survivors' body pages on top of what COUNT(*) reads"
    );
    assert_eq!(count(&counted.batches), OBJECTS as i64 * 4);
    assert_eq!(sorted_rows(&selected.batches).len(), OBJECTS * 4);
}

/// The fetch reservations of one `LogsScanExec`, the scan a `logs` statement
/// plans, over every fixture object for `content`, projecting `ts`.
struct ExecRun {
    /// Every row's `ts`, sorted.
    ts: Vec<i64>,
    plan: QueryAccountingSnapshot,
    scan: QueryAccountingSnapshot,
    /// Every data-object GET, in issue order.
    gets: Vec<Get>,
    phases: PhaseWireByteCounts,
}

impl ExecRun {
    /// The objects whose scan read nothing outside BLOCKS: the ones that kept
    /// their tail bytes.
    fn kept<'a>(&self, fx: &'a Fixture) -> Vec<&'a String> {
        fx.layouts
            .iter()
            .filter(|(k, l)| {
                self.gets.iter().any(|g| &g.key == *k)
                    && !self.gets[self.plan_gets()..]
                        .iter()
                        .any(|g| &g.key == *k && !(l.blocks.0 <= g.start && g.end <= l.blocks.1))
            })
            .map(|(k, _)| k)
            .collect()
    }

    fn plan_gets(&self) -> usize {
        self.phases.phase_requests(QueryPhase::Plan) as usize
    }
}

/// [`ExecRun`] at `partitions` partitions (the plan concurrency, so the
/// sections cap) under a fetch memory budget of `limit` bytes, or the error
/// the statement ended with. Every reservation is checked released first.
async fn exec_run(
    fx: &Fixture,
    content: Predicate,
    partitions: usize,
    limit: u64,
) -> Result<ExecRun, DataFusionError> {
    exec_attempt(fx, content, partitions, limit).await.0
}

/// [`exec_run`], with the statement's per-phase wire figures whether or not
/// it failed.
async fn exec_attempt(
    fx: &Fixture,
    content: Predicate,
    partitions: usize,
    limit: u64,
) -> (Result<ExecRun, DataFusionError>, PhaseWireByteCounts) {
    let budget = Arc::new(MemoryBudget::new(limit));
    let fetcher = log_fetcher(fx, Route::Planned).with_memory_budget(Arc::clone(&budget));
    let wire = fetcher.phase_wire_byte_counter();
    let accounting = PhaseAccounting::new();
    let exec: Arc<dyn ExecutionPlan> = Arc::new(
        LogsScanExec::new(
            TENANT,
            fetcher,
            &fx.snapshot.segments,
            partitions,
            i64::MIN,
            i64::MAX,
            Arc::new(vec![content]),
            Arc::new(Vec::new()),
            Arc::new(Vec::new()),
            Some(&vec![LOG_COL_TS]),
            accounting.clone(),
            logs_schema_with_declared(&[]),
            Arc::new(Vec::new()),
        )
        .expect("scan"),
    );
    fx.store.take();
    let before = wire.snapshot();
    // Every partition is polled on this task, so each has ended and dropped
    // its stream when the join returns, error or not.
    let task_ctx = Arc::new(TaskContext::default());
    let drained = futures::future::join_all((0..partitions).map(|p| {
        let stream = exec.execute(p, Arc::clone(&task_ctx));
        async move { stream?.try_collect::<Vec<RecordBatch>>().await }
    }))
    .await;
    let collected: Result<Vec<RecordBatch>, DataFusionError> =
        drained.into_iter().try_fold(Vec::new(), |mut all, part| {
            all.extend(part?);
            Ok(all)
        });
    let phases = wire.snapshot().saturating_sub(&before);
    let gets: Vec<Get> = fx
        .store
        .take()
        .into_iter()
        .filter(|g| fx.layouts.contains_key(&g.key))
        .collect();
    drop(exec);
    assert_eq!(budget.reserved(), 0, "every fetch reservation is released");
    let run = collected.map(|batches| {
        let mut ts: Vec<i64> = batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .expect("ts")
                    .values()
                    .to_vec()
            })
            .collect();
        ts.sort_unstable();
        ExecRun {
            ts,
            plan: accounting.plan().snapshot(),
            scan: accounting.scan().snapshot(),
            gets,
            phases,
        }
    });
    (run, phases)
}

/// Whether `err`'s chain holds the fetch layer's typed memory refusal.
fn is_fetch_memory_refusal(err: &DataFusionError) -> bool {
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = cur {
        if matches!(
            e.downcast_ref::<SqlError>(),
            Some(SqlError::LogFetch(
                LogFetchError::FetchMemoryExhausted { .. }
            ))
        ) || matches!(
            e.downcast_ref::<LogFetchError>(),
            Some(LogFetchError::FetchMemoryExhausted { .. })
        ) {
            return true;
        }
        cur = e.source();
    }
    false
}

/// The smallest fetch budget, to within one byte, `run` completes under.
async fn smallest_budget<F, Fut>(run: F) -> u64
where
    F: Fn(u64) -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let (mut lo, mut hi) = (0u64, 1u64 << 26);
    assert!(run(hi).await, "the ceiling fits");
    while hi - lo > 1 {
        let mid = lo + (hi - lo) / 2;
        if run(mid).await {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    hi
}

/// Deliverable 1 of the #5019 fix round: a fetch memory budget smaller than
/// the summed tail carries of the window does not fail the statement. The
/// sections carry is capped at the plan concurrency and gives way to the
/// directories, so the smallest budget the statement completes in is below
/// the six objects' summed tail carries, and under it the statement returns
/// the unlimited run's rows; one byte less fails with the typed refusal.
/// Either way the first `PARTITIONS` objects to plan keep their tail and the
/// rest read their own, the plan phase's peak intermediate bytes is exactly
/// the kept carries, within the cap, and the scan charges exactly those bytes
/// as reused, once per open.
///
/// The `severity_text` arm keeps each open's page reads small beside a tail
/// carry, so the plan barrier is where the budget binds.
///
/// Fails against the pre-fix carry (every object's tail reserved during the
/// plan read and again by each open: the statement needs more than the
/// summed carries), against a cap that still reserves a capped segment's tail
/// before its directories (the smallest budget grows by a tail), and against
/// a peak figure that counts the carried bytes twice.
#[tokio::test]
async fn a_fetch_budget_below_the_summed_tail_carries_caps_the_sections_carry() {
    let fx = fixture().await;
    let content = || word(FieldSel::SeverityText, "error");
    let suffix = fx.suffix();
    let carries: BTreeMap<&String, u64> = fx
        .layouts
        .iter()
        .map(|(k, l)| (k, l.carry_bytes(suffix)))
        .collect();
    let summed: u64 = carries.values().sum();
    let cap: u64 = {
        let mut sizes: Vec<u64> = carries.values().copied().collect();
        sizes.sort_unstable_by(|a, b| b.cmp(a));
        sizes.iter().take(PARTITIONS).sum()
    };
    // `capped`: the cap, not the budget, decides, so exactly `PARTITIONS`
    // objects keep their tail and nothing kept is released again.
    let check = |label: &str, run: &ExecRun, capped: bool| {
        let kept = run.kept(&fx);
        let kept_bytes: u64 = kept.iter().map(|k| carries[k]).sum();
        if capped {
            assert_eq!(kept.len(), PARTITIONS, "{label}: kept {kept:?}");
            assert_eq!(
                run.plan.peak_intermediate_bytes, kept_bytes,
                "{label}: the plan's peak is the kept carries"
            );
        } else {
            assert!(kept.len() <= PARTITIONS, "{label}: kept {kept:?}");
            assert!(
                kept_bytes <= run.plan.peak_intermediate_bytes,
                "{label}: the plan's peak holds the kept carries"
            );
        }
        assert!(
            run.plan.peak_intermediate_bytes <= cap,
            "{label}: the plan holds at most the cap's carries"
        );
        assert_eq!(
            run.scan.bytes_reused, kept_bytes,
            "{label}: each kept carry is reused by its one open"
        );
        let (gets, bytes) = fx
            .layouts
            .iter()
            .filter(|(k, _)| !kept.contains(k))
            .map(|(_, l)| l.scan_tail_reads())
            .fold((0, 0), |a, r| (a.0 + r.0, a.1 + r.1));
        assert_eq!(
            (
                run.phases.phase_requests(QueryPhase::Probe),
                run.phases.phase(QueryPhase::Probe)
            ),
            (gets, bytes),
            "{label}: the other objects read their own tails"
        );
    };

    let unlimited = exec_run(&fx, content(), PARTITIONS, u64::MAX)
        .await
        .expect("no budget pressure");
    assert_eq!(
        unlimited.ts.len(),
        OBJECTS * 4,
        "four ERROR rows per object"
    );
    check("unlimited", &unlimited, true);

    let below = exec_run(&fx, content(), PARTITIONS, summed - 1)
        .await
        .expect("a budget one byte below the summed carries fits");
    assert_eq!(below.ts, unlimited.ts, "the unlimited run's rows");
    check("below the summed carries", &below, true);

    let fits = smallest_budget(|limit| {
        let fx = &fx;
        async move { exec_run(fx, content(), PARTITIONS, limit).await.is_ok() }
    })
    .await;
    assert!(
        fits < summed,
        "the statement completes under {fits} bytes, below the {summed} summed tail carries"
    );
    let budgeted = exec_run(&fx, content(), PARTITIONS, fits)
        .await
        .expect("the smallest budget fits");
    assert_eq!(budgeted.ts, unlimited.ts, "the unlimited run's rows");
    check("smallest budget", &budgeted, false);
    let err = exec_run(&fx, content(), PARTITIONS, fits - 1)
        .await
        .err()
        .expect("one byte less refuses");
    assert!(is_fetch_memory_refusal(&err), "the typed refusal: {err}");

    // No budget from the smallest up to the summed carries fails at the plan
    // barrier, in steps finer than any object's directories: a tail held
    // while the directories reserve fails a band of budgets above the
    // smallest, which the bisection above cannot see. A refusal there would
    // end the statement before any partition drains, with no scan or probe
    // GET. A kept carry can still squeeze a later open's own reads under some
    // of these budgets, which ends the statement after the barrier.
    let step = fx
        .layouts
        .values()
        .map(|l| l.dirs_decoded)
        .min()
        .expect("objects")
        / 2;
    assert!(step > 0);
    let mut completed = 0;
    for limit in (fits..summed).step_by(step as usize) {
        let (run, phases) = exec_attempt(&fx, content(), PARTITIONS, limit).await;
        match run {
            Ok(run) => {
                assert_eq!(run.ts, unlimited.ts, "{limit}: the unlimited run's rows");
                completed += 1;
            }
            Err(e) => {
                assert!(is_fetch_memory_refusal(&e), "{limit}: {e}");
                assert!(
                    phases.phase_requests(QueryPhase::Scan)
                        + phases.phase_requests(QueryPhase::Probe)
                        > 0,
                    "a budget of {limit} bytes, above {fits}, fails at the plan barrier: {e}"
                );
            }
        }
    }
    assert!(completed > 0);
}

/// A sections carry the fetch budget refuses carries the footer and
/// directories alone: at as many partitions as objects the cap keeps every
/// tail, so under the smallest budget the statement completes in, every
/// object that kept none was refused. Some object is refused, the refused
/// ones read their own tails (the footer and trailer, then BLOOM), the kept
/// ones read only BLOCKS, the plan's peak and the scan's reused bytes are
/// the kept carries, and the rows are the unlimited run's.
///
/// Fails against failing the statement on the refusal, and against a refused
/// carry that still reaches the scan (the scan reads no tail for it and
/// charges it as reused).
#[tokio::test]
async fn a_refused_sections_carry_leaves_the_scan_its_own_tail() {
    let fx = fixture().await;
    let content = || word(FieldSel::SeverityText, "error");
    let suffix = fx.suffix();
    let unlimited = exec_run(&fx, content(), OBJECTS, u64::MAX)
        .await
        .expect("no budget pressure");
    assert_eq!(
        unlimited.kept(&fx).len(),
        OBJECTS,
        "the cap keeps every tail"
    );
    assert_eq!(unlimited.phases.phase_requests(QueryPhase::Probe), 0);

    let fits = smallest_budget(|limit| {
        let fx = &fx;
        async move { exec_run(fx, content(), OBJECTS, limit).await.is_ok() }
    })
    .await;
    let run = exec_run(&fx, content(), OBJECTS, fits)
        .await
        .expect("the smallest budget fits");
    assert_eq!(run.ts, unlimited.ts, "the unlimited run's rows");
    let kept = run.kept(&fx);
    assert!(kept.len() < OBJECTS, "some carry is refused: kept {kept:?}");
    let kept_bytes: u64 = kept
        .iter()
        .map(|k| fx.layouts[*k].carry_bytes(suffix))
        .sum();
    assert_eq!(run.plan.peak_intermediate_bytes, kept_bytes);
    assert_eq!(run.scan.bytes_reused, kept_bytes);
    let (gets, bytes) = fx
        .layouts
        .iter()
        .filter(|(k, _)| !kept.contains(k))
        .map(|(_, l)| l.scan_tail_reads())
        .fold((0, 0), |a, r| (a.0 + r.0, a.1 + r.1));
    assert_eq!(
        (
            run.phases.phase_requests(QueryPhase::Probe),
            run.phases.phase(QueryPhase::Probe)
        ),
        (gets, bytes),
        "the refused objects read their own tails"
    );
}

/// The `has_word` arm the mixed statements share: blocks 2 (row group 0) and
/// 6 (row group 1), ten rows each per object.
const DISK: &str = "has_word(body, 'disk')";

/// Issue #5064 (ADR-5009 decision 1, 2026-12-13 amendment): a `has_word`
/// statement that also carries a skip-index range, a declared-column
/// equality or an attribute equality plans every object from its tail
/// sections. On the mixed fixture the range and the declared equality each
/// keep row group 1 alone, so the plan's survivors are fewer than the
/// `has_word` arm's alone, and they are the whole-object route's: blocks
/// scanned equal on both routes. A plan that admitted these shapes without
/// placing the sections their arms prune by would scan the `has_word` arm's
/// survivors instead.
#[tokio::test]
async fn mixed_has_word_plans_with_zero_whole_object_reads() {
    let fx = fixture_with(mixed_record, MIXED_INDEXED).await;
    let alone = run(
        &fx,
        Route::Planned,
        &format!("SELECT COUNT(*) FROM logs WHERE {DISK}"),
    )
    .await;
    assert_eq!(count(&alone.batches), OBJECTS as i64 * 20);
    for (label, arm, per_object, prunes, postings) in [
        ("numeric range", "status >= 300", 10, true, false),
        (
            "declared-column equality",
            "region = 'eu-west'",
            10,
            true,
            true,
        ),
        ("attribute equality", "attrs['zone'] = 'a'", 20, false, true),
    ] {
        let count_sql = format!("SELECT COUNT(*) FROM logs WHERE {DISK} AND {arm}");
        let select_sql = format!("SELECT ts, body FROM logs WHERE {DISK} AND {arm}");
        let planned = run(&fx, Route::Planned, &count_sql).await;
        let selected = run(&fx, Route::Planned, &select_sql).await;
        let whole = run(&fx, Route::WholeObject, &count_sql).await;
        let whole_select = run(&fx, Route::WholeObject, &select_sql).await;
        assert_eq!(whole.unplanned, OBJECTS, "{label}");
        for r in [&planned, &selected] {
            assert_eq!(r.plan_full_reads, 0, "{label}: plan_full_reads");
            let plan_requests = r.phases.phase_requests(QueryPhase::Plan) as usize;
            let plan = &r.gets[..plan_requests];
            for g in plan {
                let l = &fx.layouts[&g.key];
                assert!(
                    g.end <= l.blocks.0 || l.blocks.1 <= g.start,
                    "{label}: plan GET {g:?} reads BLOCKS"
                );
            }
            let plan_bytes: u64 = plan.iter().map(|g| g.end - g.start).sum();
            assert_eq!(plan_bytes, r.phases.phase(QueryPhase::Plan), "{label}");
            // The probe, then each section the plan places that the probe
            // does not wholly hold: the `has_word` plan's sections, and
            // POSTINGS for an equality.
            let suffix = fx.suffix();
            let expected: u64 = fx
                .layouts
                .values()
                .map(|l| {
                    let probe_start = l.size - suffix;
                    let postings = if postings {
                        l.sections.get(&kind::POSTINGS)
                    } else {
                        None
                    };
                    suffix
                        + l.plan_sections
                            .iter()
                            .chain(postings)
                            .filter(|(start, _)| *start < probe_start)
                            .map(|(_, len)| len)
                            .sum::<u64>()
                })
                .sum();
            assert_eq!(
                plan_bytes, expected,
                "{label}: the tail sections the arms need"
            );
            assert_eq!(
                r.phases.plan_split().whole_object_requests,
                0,
                "{label}: no whole-object plan read"
            );
        }
        let expected = OBJECTS as i64 * per_object;
        assert_eq!(count(&whole.batches), expected, "{label}");
        assert_eq!(count(&planned.batches), expected, "{label}");
        assert_eq!(
            sorted_rows(&selected.batches),
            sorted_rows(&whole_select.batches),
            "{label}: the whole-object route's rows"
        );
        assert_eq!(
            planned.blocks_scanned, whole.blocks_scanned,
            "{label}: the plan names the whole-object route's survivors"
        );
        if prunes {
            assert!(
                planned.blocks_scanned < alone.blocks_scanned,
                "{label}: the arm prunes past the has_word arm's {} blocks, scanned {}",
                alone.blocks_scanned,
                planned.blocks_scanned
            );
        }
    }
}

/// Issue #5064: a `has_word` statement whose other arm needs BLOCKS bytes to
/// decide (a `LIKE`, a `Contains` arm) still plans through the whole-object
/// fallback, and answers as the whole-object route does.
#[tokio::test]
async fn has_word_with_an_arm_needing_blocks_still_plans_whole() {
    let fx = fixture_with(mixed_record, MIXED_INDEXED).await;
    let sql = format!("SELECT COUNT(*) FROM logs WHERE {DISK} AND region LIKE '%eu%'");
    let planned = run(&fx, Route::Planned, &sql).await;
    let whole = run(&fx, Route::WholeObject, &sql).await;
    assert_eq!(planned.plan_full_reads, OBJECTS);
    assert!(planned.phases.plan_split().whole_object_bytes > 0);
    assert_eq!(count(&planned.batches), OBJECTS as i64 * 10);
    assert_eq!(count(&planned.batches), count(&whole.batches));
}

/// [`log_fetcher`] on the planned route with a `suffix`-byte probe and a
/// `gap`-byte coalescing gap.
fn log_fetcher_with_suffix(fx: &Fixture, suffix: u64, gap: u64) -> LogSegmentFetcher {
    let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&fx.store) as Arc<dyn ObjectStoreBackend>;
    let threshold = fx
        .snapshot
        .segments
        .iter()
        .map(|s| s.object_size)
        .min()
        .expect("segments")
        / 2;
    LogSegmentFetcher::new(Arc::clone(&backend))
        .with_block_range(
            BlockRangeFetcher::new(backend)
                .with_suffix_len(suffix)
                .with_coalesce_gap(gap),
        )
        .with_block_range_threshold(threshold)
}

/// One scan's plan-phase figures: the statement's own split (the scan's
/// [`PhaseAccounting`] wire counter), the fetcher-wide per-phase delta, the
/// data-object GETs in issue order, and the scan's accounting.
struct SplitRun {
    statement: PlanWireSplit,
    phases: PhaseWireByteCounts,
    gets: Vec<Get>,
    accounting: PhaseAccounting,
}

async fn split_run(
    fx: &Fixture,
    fetcher: LogSegmentFetcher,
    content: Vec<Predicate>,
    prune: Vec<Predicate>,
) -> SplitRun {
    let wire = fetcher.phase_wire_byte_counter();
    let accounting = PhaseAccounting::new();
    let exec: Arc<dyn ExecutionPlan> = Arc::new(
        LogsScanExec::new(
            TENANT,
            fetcher,
            &fx.snapshot.segments,
            PARTITIONS,
            i64::MIN,
            i64::MAX,
            Arc::new(content),
            Arc::new(prune),
            Arc::new(Vec::new()),
            Some(&vec![LOG_COL_TS]),
            accounting.clone(),
            logs_schema_with_declared(&[]),
            Arc::new(Vec::new()),
        )
        .expect("scan"),
    );
    fx.store.take();
    let before = wire.snapshot();
    collect(exec, Arc::new(TaskContext::default()))
        .await
        .expect("collect");
    let phases = wire.snapshot().saturating_sub(&before);
    let gets: Vec<Get> = fx
        .store
        .take()
        .into_iter()
        .filter(|g| fx.layouts.contains_key(&g.key))
        .collect();
    SplitRun {
        statement: accounting.wire_bytes().snapshot().plan_split(),
        phases,
        gets,
        accounting,
    }
}

/// The split the plan GETs make, from the layouts alone: a suffix probe is a
/// tail read; a GET reaching into BLOCKS is a whole-object read; any other
/// GET's bytes inside a `wanted` section or the footer and trailer are tail
/// bytes and the rest are bridged.
fn layout_split(fx: &Fixture, plan: &[Get], wanted: &[u32]) -> PlanWireSplit {
    let mut s = PlanWireSplit::default();
    for g in plan {
        let l = &fx.layouts[&g.key];
        let len = g.end - g.start;
        if g.suffix {
            s.tail_bytes += len;
            s.tail_requests += 1;
        } else if g.start < l.blocks.1 && l.blocks.0 < g.end {
            s.whole_object_bytes += len;
            s.whole_object_requests += 1;
        } else {
            let footer = (l.sections_end, l.size - l.sections_end);
            let inside: u64 = wanted
                .iter()
                .filter_map(|k| l.sections.get(k))
                .chain(std::iter::once(&footer))
                .map(|&(o, n)| g.end.min(o + n).saturating_sub(g.start.max(o)))
                .sum();
            s.tail_bytes += inside;
            s.tail_requests += 1;
            if inside < len {
                s.bridged_bytes += len - inside;
                s.bridged_requests += 1;
            }
        }
    }
    s
}

/// Issue #5064: the plan phase's wire bytes split into tail-section,
/// whole-object and bridged bytes, each pinned to what the layouts say the
/// plan GETs hold, and summing to the plan phase's wire bytes.
///
/// The probe holds the footer and trailer alone, so every plan reads the
/// sections it places in coalesced runs after it. Three statements over the
/// mixed fixture, whose objects order their tail POSTINGS, BLOOM, SKIP_IDX,
/// PAGE_DIR, STREAM_DIR, FIELD_DIR:
///
/// - `has_word` alone: tail bytes only, the runs holding exactly the
///   sections the plan places;
/// - a prune-only POSTINGS equality, read whole by the plan fallback: its
///   tail reads are tail bytes, its whole-object GET whole-object bytes;
/// - the same statement planned on the tier-2 routed path
///   (`plan_segment_routed`), which places POSTINGS, SKIP_IDX and PAGE_DIR
///   in one run that bridges BLOOM, which no arm of it wants.
///
/// An attribution that booked the bridged BLOOM bytes as tail bytes, or the
/// fallback's reads as tail reads, fails the exact figures.
#[tokio::test]
async fn plan_bytes_split_into_tail_whole_and_bridged() {
    let fx = fixture_with(mixed_record, MIXED_INDEXED).await;
    let suffix = fx
        .layouts
        .values()
        .map(|l| l.size - l.sections_end)
        .min()
        .expect("objects");
    let gap = 1 << 20;
    let mut bloom = 0u64;
    for (k, l) in &fx.layouts {
        let (postings_start, postings_len) = l.sections[&kind::POSTINGS];
        let (bloom_start, bloom_len) = l.sections[&kind::BLOOM];
        let skip_start = l.sections[&kind::SKIP_IDX].0;
        assert_eq!(
            bloom_start,
            postings_start + postings_len,
            "{k}: POSTINGS, BLOOM"
        );
        assert_eq!(skip_start, bloom_start + bloom_len, "{k}: then SKIP_IDX");
        assert!(bloom_len < gap, "{k}: BLOOM fits the gap");
        bloom += bloom_len;
    }
    let check = |label: &str, run: &SplitRun, wanted: &[u32]| -> PlanWireSplit {
        let plan_requests = run.phases.phase_requests(QueryPhase::Plan);
        let plan = &run.gets[..plan_requests as usize];
        let expected = layout_split(&fx, plan, wanted);
        eprintln!("[{label}] plan split: {expected:?}");
        assert_eq!(
            run.phases.plan_split(),
            expected,
            "{label}: the fetcher's split"
        );
        assert_eq!(
            run.statement, expected,
            "{label}: the statement's own split"
        );
        assert_eq!(
            expected.total_bytes(),
            run.phases.phase(QueryPhase::Plan),
            "{label}: the three byte figures sum to the plan's wire bytes"
        );
        assert_eq!(
            expected.tail_requests + expected.whole_object_requests,
            plan_requests,
            "{label}: every plan GET is tail or whole-object"
        );
        expected
    };
    let region = || Predicate::Equals {
        field: FieldSel::Attr("region".to_string()),
        value: AttrValue::Str("eu-west".to_string()),
    };
    // The fallback places every directory and POSTINGS, not BLOOM.
    let fallback_sections = [
        kind::STREAM_DIR,
        kind::FIELD_DIR,
        kind::SKIP_IDX,
        kind::PAGE_DIR,
        kind::POSTINGS,
    ];

    let words = split_run(
        &fx,
        log_fetcher_with_suffix(&fx, suffix, gap),
        vec![word(FieldSel::Body, "error")],
        vec![],
    )
    .await;
    let split = check("has_word", &words, &PLAN_SECTIONS);
    let placed: u64 = fx
        .layouts
        .values()
        .map(|l| PLAN_SECTIONS.iter().map(|k| l.sections[k].1).sum::<u64>())
        .sum();
    assert_eq!(
        split,
        PlanWireSplit {
            tail_bytes: OBJECTS as u64 * suffix + placed,
            tail_requests: 3 * OBJECTS as u64,
            ..PlanWireSplit::default()
        },
        "has_word: the probe, then the BLOOM-to-PAGE_DIR run and the STREAM_DIR-to-FIELD_DIR run"
    );

    let whole = split_run(
        &fx,
        log_fetcher_with_suffix(&fx, suffix, gap),
        vec![],
        vec![region()],
    )
    .await;
    let split = check("whole-object fallback", &whole, &fallback_sections);
    let sizes: u64 = fx.layouts.values().map(|l| l.size).sum();
    assert_eq!(
        (
            split.whole_object_bytes,
            split.whole_object_requests,
            split.bridged_bytes,
            split.bridged_requests,
        ),
        (sizes, OBJECTS as u64, 0, 0),
        "whole-object fallback: one whole-object GET per object, nothing bridged"
    );

    // The tier-2 routed plan (`plan_segment_routed`, which the logs scan
    // calls for a segment the key-index router answered with a block set) of
    // the same statement places SKIP_IDX, PAGE_DIR and POSTINGS, not BLOOM:
    // one run per object from POSTINGS to PAGE_DIR, bridging BLOOM.
    let fetcher = log_fetcher_with_suffix(&fx, suffix, gap);
    let wire = fetcher.phase_wire_byte_counter();
    let statement = PhaseWireByteCounter::new();
    let fetcher = fetcher.with_wire_tee(&statement);
    let query = LogQuery::new(i64::MIN, i64::MAX).with_prune(region());
    let blocks: Vec<u32> = (0..BLOCKS_PER_OBJECT as u32).collect();
    let accounting = QueryAccounting::new();
    fx.store.take();
    let before = wire.snapshot();
    for seg in &fx.snapshot.segments {
        let keyed = fetcher
            .plan_segment_routed(seg, TENANT, &query, &blocks, &accounting, &accounting)
            .await
            .expect("routed plan");
        assert!(keyed.plan.is_some(), "{}", seg.data_object_key);
    }
    let routed = SplitRun {
        statement: statement.snapshot().plan_split(),
        phases: wire.snapshot().saturating_sub(&before),
        gets: fx.store.take(),
        accounting: PhaseAccounting::new(),
    };
    let split = check("routed", &routed, &fallback_sections);
    assert_eq!(
        split,
        PlanWireSplit {
            tail_bytes: split.tail_bytes,
            tail_requests: 3 * OBJECTS as u64,
            bridged_bytes: bloom,
            bridged_requests: OBJECTS as u64,
            ..PlanWireSplit::default()
        },
        "routed: the probe, the POSTINGS-to-PAGE_DIR run bridging every object's BLOOM, \
         and the STREAM_DIR-to-FIELD_DIR run"
    );
    let placed: u64 = fx
        .layouts
        .values()
        .map(|l| {
            fallback_sections
                .iter()
                .map(|k| l.sections[k].1)
                .sum::<u64>()
        })
        .sum();
    assert_eq!(split.tail_bytes, OBJECTS as u64 * suffix + placed, "routed");

    // The surface a reader is sent to: the logs entry of `stats.signals`.
    let entries = ravel_sql::stats_json::signals_json(&[SignalStats {
        table: "logs",
        segments: OBJECTS,
        segments_pruned: 0,
        phases: words.accounting.snapshot(),
        plan_wire: words.statement,
        budgets: None,
        key_index: None,
    }]);
    let rendered = &entries[0]["planWire"];
    let words_split = words.statement;
    for (key, value) in [
        ("tailWireBytes", words_split.tail_bytes),
        ("tailGetRequests", words_split.tail_requests),
        ("wholeObjectWireBytes", words_split.whole_object_bytes),
        ("wholeObjectGetRequests", words_split.whole_object_requests),
        ("bridgedWireBytes", words_split.bridged_bytes),
        ("bridgedGetRequests", words_split.bridged_requests),
    ] {
        assert_eq!(rendered[key], value, "planWire.{key}");
    }
}
