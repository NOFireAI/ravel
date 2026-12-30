//! ADR-5173 stage A, task T1: under a confirmed TopK on `ts`, a planned unit
//! of a logs scan carries the `ts` pair of the blocks it owns, and a unit
//! whose pair the TopK's bound excludes is not fetched.
//!
//! `logs_topk_threshold_skip.rs` compares an oracle run with a skipping run
//! and records which keys were read. It records no byte range, so it cannot
//! tell a block skipped before its fetch from one skipped after. This file
//! records every GET with its range.
//!
//! Task T2: on the threshold route (a confirmed TopK on `ts` and a read
//! cache) an object at or under the plan bound is one unplanned unit at every
//! partition count. Its tests run the fixture at twelve partitions, more
//! than the eight such objects it holds, where the partition-count rule of
//! ADR-2677 decision 2 would plan each of them.
//!
//! # The fixture
//!
//! Twelve objects, three streams each, blocks of four records, row groups of
//! two blocks. Snapshot index `s` has rank `(5s + 3) % 12` and class `s % 3`:
//!
//! - large (indices 0, 3, 6, 9): twelve records per stream, nine blocks, five
//!   row groups, above the plan bound, so the plan pass plans it from its
//!   tail sections and publishes one unit per row group;
//! - medium (1, 4, 7, 10): eight records per stream, between the block-range
//!   threshold and the plan bound;
//! - small (2, 5, 8, 11): four records per stream, at or under the
//!   block-range threshold.
//!
//! The two bounds are set through the fetcher from the written sizes: the
//! block-range threshold is the largest small object's size and the plan
//! bound the largest medium object's. Eight objects are at or under the plan
//! bound. A one-partition scan opens each of them unplanned, with one
//! whole-object read, as one unit tested on its catalog span. The suffix
//! probe is pinned to the shortest tail of a large object, so a plan's probe
//! holds no byte of a row group and the store sees every row group read.
//!
//! Stream `j`'s record `i` of the object of rank `r` has `ts` offset
//! `20r + 3i + j + s`, where `s` is 9, 0 or 18 for the stream the writer lays
//! out first, second or third ([`STREAM_SHIFT`]). The writer lays rows out
//! stream by stream, so inside an object block bounds fall and then rise, a
//! block's bounds are not those of the block at the same position in another
//! stream, and the row group that holds one stream's last block and the next
//! stream's first spans most of the object. Consecutive ranks start 20 apart
//! and every object spans more, so objects overlap and a `ts` value recurs
//! across objects, never inside one. Index 9, written late, holds rank 0,
//! the oldest data. Two rows are
//! late: the rank-0 large object holds one at offset 300, above every other
//! row, and the rank-9 large object one at offset -40, below every other.
//!
//! Every record carries `uid`, a declared `I64` column the writer indexes in
//! KEY_IDX: the stream's position in the writer's stream order, plus 10 in the
//! objects of rank 3, 7 and 11 (one of each class), which therefore hold no
//! `uid` of 0, 1 or 2. A record whose `(i + j) % 4 == 1` has severity 5, the rest 9.
//!
//! [`ObjectModel`] reads each object back: its blocks' stored bounds, the
//! rows each block holds, its row groups and their byte extents.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use datafusion::arrow::array::{Array, StringArray, TimestampNanosecondArray};
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::ScalarValue;
use datafusion::common::config::ConfigNonZeroUsize;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, Operator, TableType};
use datafusion::physical_expr::expressions::{BinaryExpr, DynamicFilterPhysicalExpr, Literal, col};
use datafusion::physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, SendableRecordBatchStream, collect, displayable,
};
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use ravel_cache::{Cache, CacheLimits};
use ravel_catalog::{Catalog, CatalogConfig, SegmentLevel, SegmentRef, Snapshot};
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_logseg::decoded_cache::{DecodedCacheSnapshot, DecodedColumnCache};
use ravel_logseg::key_index::KeyType;
use ravel_logseg::reader::RlogReader;
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
use ravel_memory::MemoryBudget;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_query::{
    CacheFetchError, DEFAULT_LOG_REQUEST_COST_BYTES, LogSegmentFetcher, LogsFetchPolicy,
    PhaseAccounting, QueryPhase, SegmentFetcher, resolve_logs_fetch,
};
use ravel_sql::{
    CeilingBreach, DeclaredColumn, DeclaredType, KeyIndexDeclaration, LogsScanExec,
    LogsTableProvider, SessionTable, SpanSegmentFetcher, SpillDecision, SqlConfig, SqlExecutor,
    SqlRequest, StaticDeclaredColumns, TenantDelegatingPool, TenantMemoryAccountant, TsBound,
    build_session, logs_schema_with_declared, topk_filter_bound,
};
use ravel_types::accounting::{AccountedOp, QueryAccounting};
use ravel_types::cost_profile::StoreCostProfile;
use ravel_types::{Signal, TenantHash, TenantId, TimeRange};
use uuid::Uuid;

const TENANT: [u8; 16] = [0x51; 16];
const TS_BASE: i64 = 1_700_000_000_000_000_000;
const RECORDS_PER_BLOCK: usize = 4;
const GROUP_BLOCKS: usize = 2;
const STREAMS: usize = 3;
const OBJECTS: usize = 12;
const TOTAL_ROWS: usize = 4 * STREAMS * (12 + 8 + 4);
const TOTAL_BLOCKS: usize = TOTAL_ROWS / RECORDS_PER_BLOCK;

/// Declared `Str` attribute columns, so `SELECT *` projects enough surplus
/// columns for the late-materialization rewrite to fire.
const WIDE_COLUMNS: usize = 12;

/// What a stream adds to its rows' `ts`, by its position in the writer's
/// stream order. Multiples of 3, so no two rows of an object share a `ts`.
const STREAM_SHIFT: [i64; STREAMS] = [9, 0, 18];

/// `ts` offsets of the two late rows.
const LATE_NEW: i64 = 300;
const LATE_OLD: i64 = -40;

// ---- the fixture -----------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Class {
    Large,
    Medium,
    Small,
}

fn class_of(object: usize) -> Class {
    [Class::Large, Class::Medium, Class::Small][object % 3]
}

fn rank_of(object: usize) -> usize {
    (5 * object + 3) % OBJECTS
}

fn per_stream(class: Class) -> usize {
    match class {
        Class::Large => 12,
        Class::Medium => 8,
        Class::Small => 4,
    }
}

fn resource(stream: usize) -> Vec<(String, AttrValue)> {
    vec![(
        "service.name".to_string(),
        AttrValue::Str(format!("svc{stream}")),
    )]
}

fn stream_id(stream: usize) -> impl Ord + Copy {
    ravel_types::logstream::log_stream_id(&resource(stream), "scope", "1.0", &[])
}

/// Stream `stream`'s position in the writer's stream order.
fn stream_position(stream: usize) -> usize {
    (0..STREAMS)
        .filter(|&other| stream_id(other) < stream_id(stream))
        .count()
}

/// Which objects a fixture holds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Layout {
    /// The twelve objects of the file header. Their catalog spans overlap.
    #[default]
    Overlapping,
    /// ADR-5173 task T3: [`DISJOINT_OUTSIDE`] large objects that all hold the
    /// same `ts` offsets, 0 to 53, then [`DISJOINT_INSIDE`] large objects
    /// whose spans are pairwise disjoint: the one of rank `r` starts at offset
    /// `DISJOINT_ORIGIN + DISJOINT_STEP * r` and spans 54. The second group
    /// is written in the rank order `(5i + 3) % 64`.
    Disjoint,
    /// ADR-5173 task T3: six large objects that start 8 apart and two small
    /// objects among them, so that all eight catalog spans hold the offsets
    /// 42 to 47. Fewer objects at or under the plan bound than the four
    /// partitions the tests run it at, and more spans sharing an instant
    /// than that.
    Stacked,
}

const DISJOINT_OUTSIDE: usize = 8;
const DISJOINT_INSIDE: usize = 64;
const DISJOINT_ORIGIN: i64 = 1_000;
const DISJOINT_STEP: i64 = 100;

/// The inclusive `ts` window, as offsets, that holds every object of the
/// second group of [`Layout::Disjoint`] whole and none of the first.
const DISJOINT_WINDOW: (i64, i64) = (
    DISJOINT_ORIGIN,
    DISJOINT_ORIGIN + DISJOINT_STEP * DISJOINT_INSIDE as i64 - 1,
);

/// The partition count the tests run [`Layout::Stacked`] at.
const STACKED_PARTITIONS: usize = 4;

/// `per_stream(class)` rows in each stream, the `i`-th of stream `j` at
/// offset `origin + 3i + j` plus the stream's shift, as [`object_rows`] lays
/// them out. `label` names the object in each body.
fn rows_from(class: Class, origin: i64, label: &str) -> Vec<Row> {
    let mut rows = Vec::new();
    for stream in 0..STREAMS {
        for i in 0..per_stream(class) {
            rows.push(Row {
                ts: origin + (3 * i + stream) as i64 + STREAM_SHIFT[stream_position(stream)],
                body: format!("line {label} j{stream} i{i:02}"),
                uid: stream_position(stream) as i64,
                severity: if (i + stream) % 4 == 1 { 5 } else { 9 },
                stream,
            });
        }
    }
    rows
}

/// The class and rows of every object of `layout`, in snapshot order.
fn layout_objects(layout: Layout) -> Vec<(Class, Vec<Row>)> {
    match layout {
        Layout::Overlapping => (0..OBJECTS)
            .map(|object| (class_of(object), object_rows(object)))
            .collect(),
        Layout::Disjoint => (0..DISJOINT_OUTSIDE + DISJOINT_INSIDE)
            .map(|object| {
                let rows = match object.checked_sub(DISJOINT_OUTSIDE) {
                    None => rows_from(Class::Large, 0, &format!("out{object}")),
                    Some(inside) => {
                        let rank = (5 * inside + 3) % DISJOINT_INSIDE;
                        rows_from(
                            Class::Large,
                            DISJOINT_ORIGIN + DISJOINT_STEP * rank as i64,
                            &format!("r{rank:02}"),
                        )
                    }
                };
                (Class::Large, rows)
            })
            .collect(),
        Layout::Stacked => [
            (Class::Large, 24),
            (Class::Small, 20),
            (Class::Large, 0),
            (Class::Large, 40),
            (Class::Large, 16),
            (Class::Small, 30),
            (Class::Large, 8),
            (Class::Large, 32),
        ]
        .into_iter()
        .enumerate()
        .map(|(object, (class, origin))| (class, rows_from(class, origin, &format!("s{object}"))))
        .collect(),
    }
}

/// How a fixture's fetcher places its objects against the plan bound.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Bounds {
    /// From the written sizes: only a large object is above the plan bound.
    #[default]
    ByClass,
    /// The plan bound is the largest object's size, so the plan pass plans no
    /// object.
    NothingPlanned,
    /// As the `request-minimal` fetch policy resolves them
    /// (`resolve_logs_fetch`): the block-range threshold and the request cost
    /// both saturate, so no object is planned and every read is whole.
    RequestMinimal,
}

/// What a fixture is built with.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Setup {
    layout: Layout,
    bounds: Bounds,
    /// Whether the fetcher has a decoded-column cache (ADR-3326), of 1 GiB.
    decoded_cache: bool,
}

/// One fixture row, as the statements see it. `ts` is an offset from
/// [`TS_BASE`].
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Row {
    ts: i64,
    body: String,
    uid: i64,
    severity: u8,
    stream: usize,
}

/// The rows of snapshot object `object`, in the order they are pushed.
fn object_rows(object: usize) -> Vec<Row> {
    let (class, rank) = (class_of(object), rank_of(object));
    let n = per_stream(class);
    let mut rows = Vec::new();
    for stream in 0..STREAMS {
        for i in 0..n {
            let mut row = Row {
                ts: (20 * rank + 3 * i + stream) as i64 + STREAM_SHIFT[stream_position(stream)],
                body: format!("line r{rank:02} j{stream} i{i:02}"),
                uid: stream_position(stream) as i64 + if rank % 4 == 3 { 10 } else { 0 },
                severity: if (i + stream) % 4 == 1 { 5 } else { 9 },
                stream,
            };
            if class == Class::Large && rank == 0 && stream == 1 && i == n - 1 {
                row.ts = LATE_NEW;
                row.body = "line late-new".to_string();
            }
            if class == Class::Large && rank == 9 && stream == 1 && i == 0 {
                row.ts = LATE_OLD;
                row.body = "line late-old".to_string();
            }
            rows.push(row);
        }
    }
    rows
}

fn log_record(row: &Row) -> LogRecord {
    let resource = resource(row.stream);
    let mut attrs: Vec<(String, AttrValue)> = (0..WIDE_COLUMNS)
        .map(|c| {
            (
                format!("c{c:02}"),
                AttrValue::Str(format!("{}-{c:02}", row.body)),
            )
        })
        .collect();
    attrs.push(("uid".to_string(), AttrValue::I64(row.uid)));
    LogRecord {
        stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1.0", &[]),
        stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
        ts_ns: TS_BASE + row.ts,
        observed_ts_ns: TS_BASE + row.ts,
        severity_num: row.severity,
        severity_text: if row.severity == 5 { "DEBUG" } else { "INFO" }.into(),
        body: row.body.clone(),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs,
    }
}

fn declared_columns() -> Vec<DeclaredColumn> {
    let mut declared: Vec<DeclaredColumn> = (0..WIDE_COLUMNS)
        .map(|i| DeclaredColumn::new(format!("c{i:02}"), DeclaredType::Str))
        .collect();
    declared.push(DeclaredColumn::new("uid", DeclaredType::I64));
    declared
}

fn rlog_config() -> RlogConfig {
    RlogConfig {
        block_target_records: RECORDS_PER_BLOCK,
        group_target_blocks: GROUP_BLOCKS,
        ..RlogConfig::default()
    }
}

/// One block as the object stores it: its level-0 bounds as offsets, its row
/// group, and the rows it holds.
#[derive(Clone, Debug)]
struct BlockModel {
    min: i64,
    max: i64,
    group: usize,
    rows: Vec<Row>,
}

/// One row group: its blocks and the byte extent of its column chunks.
#[derive(Clone, Debug)]
struct GroupModel {
    blocks: Vec<usize>,
    start: u64,
    end: u64,
}

#[derive(Clone, Debug)]
struct ObjectModel {
    key: String,
    class: Class,
    size: u64,
    min: i64,
    max: i64,
    blocks: Vec<BlockModel>,
    groups: Vec<GroupModel>,
}

impl ObjectModel {
    /// Where the row groups end and the tail sections begin.
    fn blocks_end(&self) -> u64 {
        self.groups.iter().map(|g| g.end).max().unwrap()
    }
}

/// One GET, as the store saw it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Read {
    key: String,
    range: ReadRange,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReadRange {
    Full,
    /// Half-open `[start, end)`.
    Range(u64, u64),
    Suffix(u64),
}

/// Called with each GET as it arrives, before the store answers it.
type OnGet = Arc<dyn Fn(&Read) + Send + Sync>;

/// Records every `get` with its range, in call order.
struct RecordingStore {
    inner: MemoryStore,
    gets: Mutex<Vec<Read>>,
    on_get: Mutex<Option<OnGet>>,
}

impl RecordingStore {
    fn reads(&self) -> Vec<Read> {
        self.gets.lock().unwrap().clone()
    }

    fn on_get(&self, hook: OnGet) {
        *self.on_get.lock().unwrap() = Some(hook);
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
        let recorded = match range {
            GetRange::Full => ReadRange::Full,
            GetRange::Range(start, end) => ReadRange::Range(start, end),
            GetRange::Suffix(n) => ReadRange::Suffix(n),
        };
        let read = Read {
            key: key.to_string(),
            range: recorded,
        };
        self.gets.lock().unwrap().push(read.clone());
        let hook = self.on_get.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(&read);
        }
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
        self.inner.capabilities()
    }
}

/// The read cache a fixture's fetcher is built with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReadCache {
    /// A read cache that admits what it is offered.
    Admits,
    /// A read cache that admits nothing: no read is served from it and the
    /// store sees every one, so a second read of the same bytes is a second
    /// GET.
    AdmitsNothing,
    /// No read cache, so no scan is on the threshold route.
    Absent,
}

struct Fixture {
    store: Arc<RecordingStore>,
    /// The per-phase accounting of every statement run on this fixture's
    /// provider.
    phases: PhaseAccounting,
    /// The read cache the fetcher is built with.
    cache: ReadCache,
    setup: Setup,
    /// The decoded-column cache the fetcher is built with, when
    /// `setup.decoded_cache`.
    decoded: Option<Arc<DecodedColumnCache>>,
    segments: Vec<SegmentRef>,
    objects: Vec<ObjectModel>,
    /// The largest small object's size.
    block_range_threshold: u64,
    /// The largest medium object's size.
    plan_bound: u64,
    /// The shortest tail (the bytes after the row groups) of a large object.
    /// The fetcher's suffix probe is pinned to it, so a plan's probe reads no
    /// byte of a row group and every row group read is a GET of its own.
    tail_probe: u64,
}

impl Fixture {
    /// The fixture of the file header.
    async fn build() -> Fixture {
        Fixture::build_with(Setup::default()).await
    }

    async fn build_with(setup: Setup) -> Fixture {
        let store = Arc::new(RecordingStore {
            inner: MemoryStore::new(),
            gets: Mutex::new(Vec::new()),
            on_get: Mutex::new(None),
        });
        let cfg = rlog_config();
        let mut segments = Vec::new();
        let mut objects = Vec::new();
        for (object, (class, rows)) in layout_objects(setup.layout).into_iter().enumerate() {
            let identity = ObjectIdentity {
                tenant_hash: TENANT,
                shard: 0,
                writer_id: [3u8; 16],
                writer_epoch: 1,
                writer_seq: object as u64 + 1,
            };
            let mut writer = RlogWriter::new(cfg, identity)
                .with_key_index_fields(vec![("uid".to_string(), KeyType::I64)]);
            for row in &rows {
                writer.push(log_record(row)).expect("push");
            }
            let bytes = writer.finish().expect("finish");
            let key = format!("logs/o{object:02}.rlog");
            let model = read_back(&key, class, &bytes, &rows);
            segments.push(SegmentRef {
                data_object_key: key.clone(),
                object_size: bytes.len() as u64,
                min_event_ts_ns: TS_BASE + model.min,
                max_event_ts_ns: TS_BASE + model.max,
                ingest_hour_bucket: 0,
                sample_count: rows.len() as u64,
                series_count: STREAMS as u64,
                shard: 0,
                content_hash: *blake3::hash(&bytes).as_bytes(),
                writer_id: Uuid::from_u128(1),
                writer_epoch: 1,
                writer_seq: object as u64 + 1,
                created_unix_ns: 0,
                level: SegmentLevel::L0,
                segment_format_version: u32::from(ravel_logseg::footer::VERSION),
                declared_column_stats: Default::default(),
            });
            store
                .inner
                .put(&key, bytes::Bytes::from(bytes), PutOptions::default())
                .await
                .expect("put");
            objects.push(model);
        }
        let sizes = |class: Class| -> Vec<u64> {
            objects
                .iter()
                .filter(|o| o.class == class)
                .map(|o| o.size)
                .collect()
        };
        let (small, medium, large) = (
            sizes(Class::Small),
            sizes(Class::Medium),
            sizes(Class::Large),
        );
        // With no medium object the plan bound is the block-range threshold,
        // and with no small one either both sit just under the large objects.
        let smallest_large = *large.iter().min().unwrap();
        let block_range_threshold = small.iter().max().copied().unwrap_or(smallest_large - 1);
        let plan_bound = medium
            .iter()
            .max()
            .copied()
            .unwrap_or(block_range_threshold);
        assert!(
            medium.iter().all(|&size| block_range_threshold < size) && plan_bound < smallest_large,
            "the three size classes do not overlap: {small:?} {medium:?} {large:?}"
        );
        if setup.layout == Layout::Overlapping {
            assert_eq!(
                objects.iter().map(|o| o.blocks.len()).sum::<usize>(),
                TOTAL_BLOCKS
            );
        }
        let tail_probe = objects
            .iter()
            .filter(|o| o.class == Class::Large)
            .map(|o| o.size - o.blocks_end())
            .min()
            .unwrap();
        Fixture {
            store,
            phases: PhaseAccounting::new(),
            cache: ReadCache::Admits,
            setup,
            decoded: setup.decoded_cache.then(|| {
                Arc::new(DecodedColumnCache::new(
                    1 << 30,
                    Some(Arc::new(MemoryBudget::unlimited())),
                ))
            }),
            segments,
            objects,
            block_range_threshold,
            plan_bound,
            tail_probe,
        }
    }

    /// Whether the plan pass plans `object`: it is above the plan bound.
    fn planned(&self, object: &ObjectModel) -> bool {
        self.setup.bounds == Bounds::ByClass && object.class == Class::Large
    }

    fn fetcher(&self) -> LogSegmentFetcher {
        let fetcher =
            LogSegmentFetcher::new(Arc::clone(&self.store) as Arc<dyn ObjectStoreBackend>)
                .with_suffix_len(self.tail_probe);
        let fetcher = match self.setup.bounds {
            Bounds::ByClass => fetcher
                .with_block_range_threshold(self.block_range_threshold)
                .with_projection_break_even_bytes(Some(self.plan_bound)),
            Bounds::NothingPlanned => {
                let largest = self.objects.iter().map(|o| o.size).max().unwrap();
                fetcher
                    .with_block_range_threshold(self.block_range_threshold)
                    .with_projection_break_even_bytes(Some(largest))
            }
            Bounds::RequestMinimal => {
                let resolved = resolve_logs_fetch(
                    LogsFetchPolicy::RequestMinimal,
                    &StoreCostProfile::reference(),
                    None,
                    DEFAULT_LOG_REQUEST_COST_BYTES,
                    self.block_range_threshold,
                    Some(self.block_range_threshold),
                );
                assert_eq!(resolved.block_range_threshold, u64::MAX);
                fetcher
                    .with_request_cost_bytes(resolved.request_cost_bytes)
                    .with_block_range_threshold(resolved.block_range_threshold)
                    .with_projection_break_even_bytes(resolved.projection_break_even_bytes)
            }
        };
        let fetcher = match &self.decoded {
            Some(decoded) => fetcher.with_decoded_cache(Arc::clone(decoded)),
            None => fetcher,
        };
        let fetcher = match self.cache {
            ReadCache::Absent => fetcher,
            ReadCache::Admits | ReadCache::AdmitsNothing => {
                let bytes = 64 << 20;
                let entry_bytes = if self.cache == ReadCache::Admits {
                    bytes
                } else {
                    1
                };
                let cache: Arc<Cache<CacheFetchError>> =
                    Arc::new(Cache::new(CacheLimits::new(bytes, 16_384, entry_bytes)));
                fetcher.with_cache(cache)
            }
        };
        assert_eq!(fetcher.has_cache(), self.cache != ReadCache::Absent);
        if self.setup.bounds == Bounds::ByClass {
            assert_eq!(fetcher.plan_whole_object_bound(), self.plan_bound);
        }
        for (segment, object) in self.segments.iter().zip(&self.objects) {
            assert_eq!(
                fetcher.plans_segment(segment),
                self.planned(object),
                "only a large object is above the plan bound, and none is when nothing is \
                 planned: {}",
                object.key
            );
        }
        fetcher
    }

    fn provider(&self, erasure: bool) -> LogsTableProvider {
        let pending_erasure = if erasure {
            vec![ravel_proto::commit::v1::ErasureRequest {
                predicate: vec![ravel_proto::commit::v1::ErasurePredicateMatcher {
                    key: "service.name".to_string(),
                    value: "svc1".to_string(),
                }],
                ..Default::default()
            }]
        } else {
            Vec::new()
        };
        LogsTableProvider::new(
            Snapshot {
                segments: self.segments.clone(),
                segments_pruned: 0,
                pending_erasure,
            },
            TenantHash(TENANT),
            self.fetcher(),
            self.phases.clone(),
        )
        .with_declared_columns(declared_columns())
        .with_key_index(KeyIndexDeclaration {
            columns: vec!["uid".to_string()],
            trace_id: false,
        })
    }

    fn object(&self, key: &str) -> &ObjectModel {
        self.objects
            .iter()
            .find(|o| o.key == key)
            .unwrap_or_else(|| panic!("fixture object {key}"))
    }

    /// Whether `read` fetched bytes of row groups, as opposed to a suffix
    /// probe or a range inside the tail sections.
    fn is_data_read(&self, read: &Read) -> bool {
        match read.range {
            ReadRange::Full => true,
            ReadRange::Range(start, _) => start < self.object(&read.key).blocks_end(),
            ReadRange::Suffix(_) => false,
        }
    }

    fn data_reads(&self, reads: &[Read]) -> Vec<Read> {
        reads
            .iter()
            .filter(|r| self.is_data_read(r))
            .cloned()
            .collect()
    }
}

/// Reads `bytes` back into an [`ObjectModel`] and checks the writer laid
/// `rows` out as this file assumes: ordered by stream, then `ts`, four to a
/// block.
fn read_back(key: &str, class: Class, bytes: &[u8], rows: &[Row]) -> ObjectModel {
    let cfg = rlog_config();
    let reader = RlogReader::new(bytes, &cfg).expect("read back");
    let dirs = reader.directories();
    let mut sorted = rows.to_vec();
    sorted.sort_by_key(|r| (stream_id(r.stream), r.ts));
    let l0 = &dirs.skip_index().l0;
    let chunks: Vec<&[Row]> = sorted.chunks(RECORDS_PER_BLOCK).collect();
    assert_eq!(l0.len(), chunks.len(), "{key}: block count");
    let mut blocks: Vec<BlockModel> = l0
        .iter()
        .zip(&chunks)
        .map(|(entry, chunk)| {
            let stored = (
                entry.record_count as usize,
                entry.min_ts - TS_BASE,
                entry.max_ts - TS_BASE,
            );
            let modelled = (
                chunk.len(),
                chunk.iter().map(|r| r.ts).min().unwrap(),
                chunk.iter().map(|r| r.ts).max().unwrap(),
            );
            assert_eq!(stored, modelled, "{key}: a block's rows and bounds");
            BlockModel {
                min: stored.1,
                max: stored.2,
                group: usize::MAX,
                rows: chunk.to_vec(),
            }
        })
        .collect();
    let mut groups = Vec::new();
    for (g, entry) in dirs.page_dir().groups.iter().enumerate() {
        let members: Vec<usize> = (entry.first_block as usize
            ..(entry.first_block + entry.block_count) as usize)
            .collect();
        for &b in &members {
            blocks[b].group = g;
        }
        let extents: Vec<(u64, u64)> = entry
            .chunks
            .iter()
            .filter_map(|chunk| reader.column_chunk_range(g, chunk.column_id))
            .collect();
        groups.push(GroupModel {
            blocks: members,
            start: extents.iter().map(|&(offset, _)| offset).min().unwrap(),
            end: extents
                .iter()
                .map(|&(offset, len)| offset + len)
                .max()
                .unwrap(),
        });
    }
    assert!(blocks.iter().all(|b| b.group != usize::MAX), "{key}");
    assert!(
        groups.iter().all(|g| g.blocks.len() <= GROUP_BLOCKS),
        "{key}: row groups of two blocks"
    );
    ObjectModel {
        key: key.to_string(),
        class,
        size: bytes.len() as u64,
        min: rows.iter().map(|r| r.ts).min().unwrap(),
        max: rows.iter().map(|r| r.ts).max().unwrap(),
        blocks,
        groups,
    }
}

fn session(provider: LogsTableProvider, partitions: usize, pushdown: bool) -> SessionContext {
    let mut config = SqlConfig::default();
    config.engine.fetch_concurrency = partitions;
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
        &ravel_sql::SessionPrincipal::without_capabilities(TenantHash([0u8; 16])),
    )
    .expect("session builds");
    {
        let state = ctx.state_ref();
        let mut state = state.write();
        let options = state.config_mut().options_mut();
        assert!(
            options.optimizer.enable_topk_dynamic_filter_pushdown,
            "the production session arms the TopK dynamic filter"
        );
        options.optimizer.enable_topk_dynamic_filter_pushdown = pushdown;
        // One batch per block, so a filter above the scan hands the TopK
        // rows about once per block, as it does at production sizes.
        options.execution.batch_size =
            ConfigNonZeroUsize::try_new(RECORDS_PER_BLOCK).expect("the block size is nonzero");
    }
    ctx
}

fn scans(plan: &Arc<dyn ExecutionPlan>, out: &mut Vec<Arc<dyn ExecutionPlan>>) {
    if plan.downcast_ref::<LogsScanExec>().is_some() {
        out.push(Arc::clone(plan));
    }
    for child in plan.children() {
        scans(child, out);
    }
}

fn metric(plan: &Arc<dyn ExecutionPlan>, name: &str) -> usize {
    let mut nodes = Vec::new();
    scans(plan, &mut nodes);
    nodes
        .iter()
        .filter_map(|scan| scan.metrics())
        .map(|set| {
            set.iter()
                .filter(|m| m.value().name() == name)
                .map(|m| m.value().as_usize())
                .sum::<usize>()
        })
        .sum()
}

/// The counter each reason the whole-segment fast path refuses a scan for is
/// published under, in the order the scan tests them.
const REJECTIONS: [&str; 5] = [
    "fast_path_rejected_pending_erasure",
    "fast_path_rejected_block_predicate",
    "fast_path_rejected_segment_not_contained",
    "fast_path_rejected_fewer_segments_than_partitions",
    "fast_path_rejected_topk_threshold",
];

/// ADR-5173's reason: a `ts` TopK whose catalog spans do not separate its
/// objects.
const REJECTED_TOPK: &str = "fast_path_rejected_topk_threshold";

/// The reasons the scans of `plan` recorded for leaving the fast path, with
/// their counts: one per partition that struck out. Empty when every scan
/// took the fast path.
fn rejections(plan: &Arc<dyn ExecutionPlan>) -> BTreeMap<&'static str, usize> {
    REJECTIONS
        .into_iter()
        .map(|name| (name, metric(plan, name)))
        .filter(|&(_, count)| count > 0)
        .collect()
}

/// The `overlap_depth=` field of the scan line of `explain`, if it has one.
fn explained_depth(explain: &str) -> Option<usize> {
    let line = explain.lines().find(|l| l.contains("LogsScanExec"))?;
    let rest = line.split("overlap_depth=").nth(1)?;
    let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
    Some(digits.parse().expect("a depth"))
}

/// The overlap depth of ADR-5173 decision 2 as the fixture models it: the
/// most objects relevant to `window` whose spans hold one common offset,
/// tried at every span end.
fn model_depth(fixture: &Fixture, window: Option<(i64, i64)>) -> usize {
    let relevant: Vec<&ObjectModel> = fixture
        .objects
        .iter()
        .filter(|o| window.is_none_or(|(lo, hi)| o.min <= hi && lo <= o.max))
        .collect();
    relevant
        .iter()
        .flat_map(|o| [o.min, o.max])
        .map(|t| relevant.iter().filter(|o| o.min <= t && t <= o.max).count())
        .max()
        .unwrap_or(0)
}

fn find<T: ExecutionPlan>(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
    if plan.downcast_ref::<T>().is_some() {
        return Some(Arc::clone(plan));
    }
    plan.children().into_iter().find_map(find::<T>)
}

/// `(ts offset, every column rendered)` per row, in output order.
fn rendered_rows(batches: &[RecordBatch]) -> Vec<(i64, String)> {
    let mut out = Vec::new();
    for batch in batches {
        let ts = batch
            .column_by_name("ts")
            .expect("the statement selects ts")
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .expect("ts is nanosecond timestamps");
        for row in 0..batch.num_rows() {
            let rendered: Vec<String> = batch
                .columns()
                .iter()
                .map(|column| array_value_to_string(column, row).expect("render"))
                .collect();
            out.push((ts.value(row) - TS_BASE, rendered.join(" | ")));
        }
    }
    out
}

// ---- the oracle ------------------------------------------------------------

/// Which blocks of an object a statement's plan keeps, besides the window.
#[derive(Clone, Copy, Debug)]
enum Blocks {
    /// Every block: the statement's block predicates match every record.
    All,
    /// The blocks holding a row with this `uid`, as KEY_IDX names them.
    Key(i64),
}

/// What the threshold skips in a statement, pinned at one partition.
///
/// One partition takes every unit, in publication order, and the operators
/// above the scan have been handed every batch of a unit before the scan is
/// polled for the next take, so the bound each take reads is a function of
/// the fixture alone. With more partitions, which partition takes a unit and
/// how many rows the heaps hold by then depend on how the runtime interleaves
/// the partitions' tasks, and no unit is sure to be excluded: the KEY_IDX
/// statements have run at 8 partitions with none excluded. So at 2 and 8
/// partitions a statement that may skip has no figure pinned and only the
/// oracle's checks apply.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Skips {
    /// The bound excludes units before their fetch. At one partition the
    /// skipping run counts exactly `before_fetch` in
    /// `blocks_skipped_before_fetch` and its accounting charges exactly
    /// `scan_gets` GETs to the scan phase.
    AtOnePartition {
        before_fetch: usize,
        scan_gets: usize,
    },
    /// Nothing may be skipped, before or after a fetch, at any partition
    /// count. At one partition the scan phase issues exactly `scan_gets`
    /// GETs.
    Nothing { scan_gets: usize },
}

impl Skips {
    /// `(blocks_skipped_before_fetch, scan-phase GETs)` at one partition.
    fn at_one_partition(self) -> (usize, usize) {
        match self {
            Skips::AtOnePartition {
                before_fetch,
                scan_gets,
            } => (before_fetch, scan_gets),
            Skips::Nothing { scan_gets } => (0, scan_gets),
        }
    }
}

/// `Skips::AtOnePartition`, by position.
fn skips(before_fetch: usize, scan_gets: usize) -> Skips {
    Skips::AtOnePartition {
        before_fetch,
        scan_gets,
    }
}

#[derive(Clone, Debug)]
struct Statement {
    name: &'static str,
    select: &'static str,
    /// The `WHERE` condition, or empty.
    predicate: String,
    /// The sort keys, or empty for a statement with no `ORDER BY` and no
    /// `LIMIT`, which returns every matching row.
    order_by: &'static str,
    limit: usize,
    offset: usize,
    /// The sort keys order every pair of matching rows, so both runs must
    /// return the same rows in the same order.
    total_order: bool,
    /// The inclusive `ts` window `predicate` states, as offsets.
    window: Option<(i64, i64)>,
    blocks: Blocks,
    erasure: bool,
    /// A second node reads data objects after the scan (the row fetch of a
    /// late-materialized statement), so a data GET is not always a unit's.
    refetches: bool,
    /// Whether the fetcher has a read cache. Without one no statement is on
    /// the threshold route.
    read_cache: bool,
    /// The fixture the statement runs over.
    setup: Setup,
    skips: Skips,
}

impl Statement {
    fn new(name: &'static str, order_by: &'static str, limit: usize, skips: Skips) -> Statement {
        Statement {
            name,
            select: "ts, body",
            predicate: "has_word(body, 'line')".to_string(),
            order_by,
            limit,
            offset: 0,
            total_order: false,
            window: None,
            blocks: Blocks::All,
            erasure: false,
            refetches: false,
            read_cache: true,
            setup: Setup::default(),
            skips,
        }
    }

    fn where_clause(&self) -> String {
        if self.predicate.is_empty() {
            String::new()
        } else {
            format!("WHERE {} ", self.predicate)
        }
    }

    fn sql(&self) -> String {
        if self.order_by.is_empty() {
            return format!("SELECT {} FROM logs {}", self.select, self.where_clause());
        }
        let offset = if self.offset > 0 {
            format!(" OFFSET {}", self.offset)
        } else {
            String::new()
        };
        format!(
            "SELECT {} FROM logs {}ORDER BY {} LIMIT {}{offset}",
            self.select,
            self.where_clause(),
            self.order_by,
            self.limit
        )
    }

    /// Every row the statement's predicate matches, `ts` only.
    fn matching_sql(&self) -> String {
        format!("SELECT ts FROM logs {}", self.where_clause())
    }

    fn relevant(&self, object: &ObjectModel) -> bool {
        self.window
            .is_none_or(|(lo, hi)| object.min <= hi && lo <= object.max)
    }

    fn descending(&self) -> bool {
        self.order_by.starts_with("ts DESC")
    }

    /// The blocks of `object` the statement's plan keeps: the surviving
    /// blocks the fixture defines.
    fn survivors(&self, object: &ObjectModel) -> Vec<usize> {
        if !self.relevant(object) {
            return Vec::new();
        }
        object
            .blocks
            .iter()
            .enumerate()
            .filter(|(_, block)| {
                self.window
                    .is_none_or(|(lo, hi)| block.min <= hi && lo <= block.max)
                    && match self.blocks {
                        Blocks::All => true,
                        Blocks::Key(uid) => block.rows.iter().any(|r| r.uid == uid),
                    }
            })
            .map(|(b, _)| b)
            .collect()
    }
}

struct Run {
    rows: Vec<(i64, String)>,
    explain: String,
    plan: Arc<dyn ExecutionPlan>,
    reads: Vec<Read>,
    fixture: Fixture,
}

impl Run {
    fn metric(&self, name: &str) -> usize {
        metric(&self.plan, name)
    }

    /// The GETs the statement's accounting charged to `phase`.
    fn gets(&self, phase: QueryPhase) -> usize {
        let snapshot = self.fixture.phases.snapshot();
        snapshot.phase(phase).s3_requests[AccountedOp::Get.index()] as usize
    }
}

/// Runs `sql` over a fresh fixture of the file header whose fetcher has the
/// read cache `cache`.
async fn run_cached(
    sql: &str,
    partitions: usize,
    pushdown: bool,
    erasure: bool,
    cache: ReadCache,
) -> Run {
    run_setup(Setup::default(), sql, partitions, pushdown, erasure, cache).await
}

/// Runs `sql` over a fresh fixture built with `setup` whose fetcher has the
/// read cache `cache`.
async fn run_setup(
    setup: Setup,
    sql: &str,
    partitions: usize,
    pushdown: bool,
    erasure: bool,
    cache: ReadCache,
) -> Run {
    let mut fixture = Fixture::build_with(setup).await;
    fixture.cache = cache;
    let ctx = session(fixture.provider(erasure), partitions, pushdown);
    let plan = ctx
        .sql(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql} plans: {e}"))
        .create_physical_plan()
        .await
        .unwrap_or_else(|e| panic!("{sql} has a physical plan: {e}"));
    let batches = collect(Arc::clone(&plan), ctx.task_ctx())
        .await
        .unwrap_or_else(|e| panic!("{sql} runs: {e}"));
    let explain = displayable(plan.as_ref()).indent(false).to_string();
    Run {
        rows: rendered_rows(&batches),
        explain,
        plan,
        reads: fixture.store.reads(),
        fixture,
    }
}

/// Per object key, how many data GETs of `reads` covered each of its blocks:
/// a GET covers the blocks of every row group whose byte extent it overlaps,
/// and a whole-object GET every block.
fn block_cover(fixture: &Fixture, reads: &[Read]) -> BTreeMap<String, Vec<usize>> {
    fixture
        .objects
        .iter()
        .map(|object| {
            let mut cover = vec![0usize; object.blocks.len()];
            for read in reads
                .iter()
                .filter(|r| r.key == object.key && fixture.is_data_read(r))
            {
                for group in &object.groups {
                    let overlaps = match read.range {
                        ReadRange::Full => true,
                        ReadRange::Range(start, end) => start < group.end && group.start < end,
                        ReadRange::Suffix(_) => false,
                    };
                    if overlaps {
                        for &b in &group.blocks {
                            cover[b] += 1;
                        }
                    }
                }
            }
            (object.key.clone(), cover)
        })
        .collect()
}

/// Runs `statement` at `partitions` partitions with the TopK's filter
/// pushdown off (the oracle, which reads every surviving block) and on, and
/// asserts:
///
/// - the tie-aware comparison of ADR-5173 decision 3: both runs return the
///   same multiset of `ts`, and the same row for every `ts` that is unique
///   among the statement's matching rows; the same rows in the same order
///   when the sort keys are total;
/// - that the block counters add up: `blocks_scanned +
///   blocks_skipped_by_threshold + blocks_skipped_before_fetch`, plus the
///   surviving blocks of the unplanned objects the run issued no data GET
///   for, equals the surviving blocks the fixture defines, which is also what
///   the oracle decoded; and each scan's `rows_consumed` equals the
///   snapshot's row count;
/// - that the store saw no data GET for a unit counted as skipped: among the
///   large objects, the surviving blocks of the row groups no data GET
///   overlapped are exactly `blocks_skipped_before_fetch`;
/// - per block, over a second oracle run and a second skipping run whose
///   read cache admits nothing ([`block_cover`]): no surviving block is
///   covered by two data GETs, and every surviving block the final bound
///   does not exclude is covered by one. The sum above cannot tell a block
///   read twice and another never read from two blocks read once.
///
/// Returns the first skipping run, whose read cache admits.
async fn assert_matches_oracle(statement: &Statement, partitions: usize) -> Run {
    let case = format!("{} at {partitions} partitions", statement.name);
    let sql = statement.sql();
    let (admitting, admitting_nothing) = if statement.read_cache {
        (ReadCache::Admits, ReadCache::AdmitsNothing)
    } else {
        (ReadCache::Absent, ReadCache::Absent)
    };
    let setup = statement.setup;
    let oracle = run_setup(setup, &sql, partitions, false, statement.erasure, admitting).await;
    let skipping = run_setup(setup, &sql, partitions, true, statement.erasure, admitting).await;
    let matching = run_setup(
        setup,
        &statement.matching_sql(),
        partitions,
        false,
        statement.erasure,
        admitting,
    )
    .await;

    // Rows.
    let mut oracle_ts: Vec<i64> = oracle.rows.iter().map(|&(ts, _)| ts).collect();
    let mut skipping_ts: Vec<i64> = skipping.rows.iter().map(|&(ts, _)| ts).collect();
    oracle_ts.sort_unstable();
    skipping_ts.sort_unstable();
    assert_eq!(skipping_ts, oracle_ts, "{case}: the multiset of ts\n{sql}");
    let mut matches_of: BTreeMap<i64, usize> = BTreeMap::new();
    for &(ts, _) in &matching.rows {
        *matches_of.entry(ts).or_default() += 1;
    }
    let unique = |rows: &[(i64, String)]| -> BTreeSet<(i64, String)> {
        rows.iter()
            .filter(|(ts, _)| matches_of.get(ts) == Some(&1))
            .cloned()
            .collect()
    };
    assert_eq!(
        unique(&skipping.rows),
        unique(&oracle.rows),
        "{case}: the rows whose ts no other matching row shares\n{sql}"
    );
    if statement.total_order {
        assert_eq!(
            skipping.rows, oracle.rows,
            "{case}: the rows, in order\n{sql}"
        );
    }
    assert_eq!(
        oracle.rows.len(),
        statement
            .limit
            .min(matching.rows.len().saturating_sub(statement.offset)),
        "{case}: the oracle returns k rows, or every match past the offset"
    );

    // Blocks.
    assert_eq!(
        (
            oracle.metric("blocks_skipped_by_threshold"),
            oracle.metric("segments_skipped_by_threshold"),
            oracle.metric("blocks_skipped_before_fetch"),
        ),
        (0, 0, 0),
        "{case}: the oracle skips nothing"
    );
    let fixture = &skipping.fixture;
    let survivors: BTreeMap<&str, Vec<usize>> = fixture
        .objects
        .iter()
        .map(|o| (o.key.as_str(), statement.survivors(o)))
        .collect();
    let surviving: usize = survivors.values().map(Vec::len).sum();
    assert_eq!(
        oracle.metric("blocks_scanned"),
        surviving,
        "{case}: the oracle decodes exactly the surviving blocks the fixture defines"
    );
    let data_read: BTreeSet<&str> = skipping
        .reads
        .iter()
        .filter(|r| fixture.is_data_read(r))
        .map(|r| r.key.as_str())
        .collect();
    // On the whole-segment fast path every object is one unit, as an object
    // the plan pass does not plan is on the planned route.
    let fast = rejections(&skipping.plan).is_empty();
    let whole_unit = |o: &ObjectModel| fast || !fixture.planned(o);
    let unread_sub_bound: usize = fixture
        .objects
        .iter()
        .filter(|o| whole_unit(o) && !data_read.contains(o.key.as_str()))
        .map(|o| survivors[o.key.as_str()].len())
        .sum();
    let (scanned, after_fetch, before_fetch) = (
        skipping.metric("blocks_scanned"),
        skipping.metric("blocks_skipped_by_threshold"),
        skipping.metric("blocks_skipped_before_fetch"),
    );
    assert_eq!(
        scanned + after_fetch + before_fetch + unread_sub_bound,
        surviving,
        "{case}: decoded {scanned}, skipped after a fetch {after_fetch}, skipped before a \
         fetch {before_fetch}, in whole-object units never read {unread_sub_bound}\n{}",
        skipping.explain
    );
    let rows_in_window: usize = fixture
        .objects
        .iter()
        .filter(|o| statement.relevant(o))
        .map(|o| o.blocks.iter().map(|b| b.rows.len()).sum::<usize>())
        .sum();
    for run in [&oracle, &skipping] {
        let mut nodes = Vec::new();
        scans(&run.plan, &mut nodes);
        assert!(!nodes.is_empty(), "{case}: {}", run.explain);
        for scan in nodes {
            let scan = scan.downcast_ref::<LogsScanExec>().expect("a logs scan");
            assert_eq!(
                scan.rows_consumed(),
                rows_in_window,
                "{case}: rows consumed\n{}",
                run.explain
            );
        }
    }

    // GETs. Off the threshold route, with fewer objects at or under the plan
    // bound in the window than partitions, the scan plans those too, reads
    // each whole in its plan and skips their units without a GET of its own,
    // so the store cannot tell their units apart. On the route such an
    // object is unplanned at every partition count (ADR-5173 decision 1).
    let sub_bound_relevant = fixture
        .objects
        .iter()
        .filter(|o| !fixture.planned(o) && statement.relevant(o))
        .count();
    let on_route = statement.read_cache && skipping.explain.contains("topk_threshold=ts");
    if fast {
        // No unit of the fast path has a block list.
        assert_eq!(
            before_fetch, 0,
            "{case}: the whole-segment fast path publishes no planned unit\n{}",
            skipping.explain
        );
    } else if (on_route || sub_bound_relevant >= partitions) && !statement.refetches {
        let mut unread_blocks = 0;
        for object in fixture.objects.iter().filter(|o| fixture.planned(o)) {
            let reads: Vec<&Read> = skipping
                .reads
                .iter()
                .filter(|r| r.key == object.key && fixture.is_data_read(r))
                .collect();
            for group in &object.groups {
                let touched = reads.iter().any(|read| match read.range {
                    ReadRange::Full => true,
                    ReadRange::Range(start, end) => start < group.end && group.start < end,
                    ReadRange::Suffix(_) => false,
                });
                if !touched {
                    unread_blocks += survivors[object.key.as_str()]
                        .iter()
                        .filter(|b| group.blocks.contains(b))
                        .count();
                }
            }
        }
        assert_eq!(
            unread_blocks, before_fetch,
            "{case}: the planned blocks no data GET overlapped are the blocks counted as \
             skipped before their fetch\n{}\n{:?}",
            skipping.explain, skipping.reads
        );
    }

    // Per block, over a second pair of runs whose read cache admits nothing,
    // so the store sees every read and a row group read twice is two GETs. A
    // scan with a confirmed threshold never reads a bound tighter than the
    // `ts` of the answer's last row, so a block that bound does not exclude
    // is in a unit no take excluded and must be fetched; a scan with no
    // bound, the oracle's included, must fetch every surviving block. And no
    // surviving block is covered by two data GETs, except in a
    // late-materialized statement, whose row fetch reads row groups again.
    let cut = (skipping.explain.contains("topk_threshold=ts")
        && matching.rows.len() >= statement.limit + statement.offset)
        .then(|| oracle.rows.last().expect("k rows").0);
    let uncached = [("the oracle", false, None), ("the skipping run", true, cut)];
    for (label, pushdown, cut) in uncached {
        let run = run_setup(
            setup,
            &sql,
            partitions,
            pushdown,
            statement.erasure,
            admitting_nothing,
        )
        .await;
        assert_eq!(
            run.rows.len(),
            oracle.rows.len(),
            "{case}: {label} with a cache that admits nothing"
        );
        let cover = block_cover(&run.fixture, &run.reads);
        for object in &run.fixture.objects {
            for &b in &survivors[object.key.as_str()] {
                let block = &object.blocks[b];
                let gets = cover[object.key.as_str()][b];
                assert!(
                    gets <= 1 || statement.refetches,
                    "{case}: {label} covered block {b} of {} with {gets} data GETs\n{:?}",
                    object.key,
                    run.reads
                );
                let must_be_read = cut
                    .is_none_or(|t| !excluded(statement.descending(), t, (block.min, block.max)));
                assert!(
                    gets >= 1 || !must_be_read,
                    "{case}: {label} issued no data GET for block {b} of {} ({}..={}), which \
                     the bound at {cut:?} does not exclude\n{:?}",
                    object.key,
                    block.min,
                    block.max,
                    run.reads
                );
            }
        }
    }

    if let Skips::Nothing { .. } = statement.skips {
        assert_eq!(
            (
                after_fetch,
                before_fetch,
                skipping.metric("segments_skipped_by_threshold")
            ),
            (0, 0, 0),
            "{case}: nothing is skipped\n{}",
            skipping.explain
        );
        assert_eq!(scanned, surviving, "{case}");
    }
    skipping
}

/// `ts` offset `offset` as a SQL timestamp literal.
fn ts_literal(offset: i64) -> String {
    assert!((0..1_000_000_000).contains(&offset));
    format!("TIMESTAMP '2023-11-14 22:13:20.{offset:09}'")
}

/// A `k` at which the descending (or ascending) cut falls inside a group of
/// rows that tie on `ts`: the `k`-th and `k + 1`-th rows share it.
fn k_inside_a_tie(descending: bool) -> usize {
    let mut all: Vec<i64> = (0..OBJECTS).flat_map(object_rows).map(|r| r.ts).collect();
    all.sort_unstable();
    if descending {
        all.reverse();
    }
    (5..40)
        .find(|&k| all[k - 1] == all[k])
        .expect("the fixture has ties near the top")
}

/// Whether a planned object has a surviving row group whose greatest stored
/// maximum is at or above `cut`, the `ts` of a descending answer's last row,
/// while the greatest maximum of the blocks found at its blocks' positions in
/// the survivor list is strictly below it. A pair read by position then
/// excludes, under a floor at `cut`, a unit that holds a row of the answer.
fn position_would_mislead(fixture: &Fixture, statement: &Statement, cut: i64) -> bool {
    fixture
        .objects
        .iter()
        .filter(|o| o.class == Class::Large)
        .any(|object| {
            let kept = statement.survivors(object);
            object.groups.iter().any(|group| {
                let max_of = |blocks: &mut dyn Iterator<Item = usize>| {
                    blocks.map(|b| object.blocks[b].max).max()
                };
                let own = max_of(&mut kept.iter().copied().filter(|b| group.blocks.contains(b)));
                let by_position = max_of(
                    &mut kept
                        .iter()
                        .enumerate()
                        .filter(|(_, b)| group.blocks.contains(b))
                        .map(|(position, _)| position),
                );
                matches!((own, by_position), (Some(own), Some(by)) if by < cut && cut <= own)
            })
        })
}

/// The statements `threshold_fetch_returns_the_oracle_rows` runs, each with
/// its figures at one partition.
fn oracle_statements() -> Vec<Statement> {
    let desc_tie = k_inside_a_tie(true);
    let asc_tie = k_inside_a_tie(false);
    let window = (95, 150);
    // Each statement's `skips(before_fetch, scan_gets)` are its figures at
    // one partition ([`Skips`]). The planned objects hold 36 blocks in 20
    // row groups, and the other eight objects are one whole-object GET each.
    vec![
        // The row group holding the late row, then the newest object, which
        // is a medium one: 32 rows fill the heap and every other unit is
        // excluded.
        Statement::new("descending", "ts DESC", 12, skips(34, 2)),
        Statement::new("ascending", "ts", 12, skips(28, 4)),
        Statement {
            select: "ts",
            ..Statement::new(
                "descending, ts alone, ties at the cut",
                "ts DESC",
                desc_tie,
                skips(33, 3),
            )
        },
        Statement {
            select: "ts",
            ..Statement::new(
                "ascending, ts alone, ties at the cut",
                "ts",
                asc_tie,
                skips(26, 6),
            )
        },
        Statement {
            total_order: true,
            ..Statement::new(
                "descending, ties with a second key",
                "ts DESC, body",
                desc_tie,
                skips(33, 3),
            )
        },
        Statement {
            total_order: true,
            ..Statement::new(
                "ascending, ties with a second key",
                "ts, body DESC",
                asc_tie,
                skips(26, 6),
            )
        },
        Statement {
            offset: 5,
            total_order: true,
            ..Statement::new("limit with offset", "ts DESC, body", 7, skips(34, 2))
        },
        Statement {
            total_order: true,
            ..Statement::new("a late row, descending", "ts DESC, body", 3, skips(34, 2))
        },
        Statement {
            total_order: true,
            ..Statement::new("a late row, ascending", "ts, body", 3, skips(32, 2))
        },
        Statement {
            predicate: format!(
                "has_word(body, 'line') AND ts >= {} AND ts <= {}",
                ts_literal(window.0),
                ts_literal(window.1)
            ),
            window: Some(window),
            total_order: true,
            ..Statement::new(
                "a window that cuts a segment",
                "ts DESC, body",
                10,
                skips(4, 6),
            )
        },
        Statement {
            total_order: true,
            // Every unit is read: 20 row groups and 8 whole objects.
            ..Statement::new(
                "fewer than k matches",
                "ts DESC, body",
                TOTAL_ROWS + 1,
                Skips::Nothing { scan_gets: 28 },
            )
        },
        Statement {
            total_order: true,
            ..Statement::new("k larger than a unit", "ts DESC, body", 30, skips(31, 5))
        },
        Statement {
            erasure: true,
            total_order: true,
            ..Statement::new("a pending erasure", "ts DESC, body", 12, skips(33, 3))
        },
        Statement {
            select: "*",
            total_order: true,
            refetches: true,
            // The figures of "descending": the phase-1 scan carries the
            // filter. The row fetch's GET is charged to the fetch phase.
            ..Statement::new(
                "late-materialized SELECT *",
                "ts DESC, body",
                10,
                skips(34, 2),
            )
        },
        Statement {
            predicate: "has_word(body, 'line') AND severity_num > 5".to_string(),
            total_order: true,
            // The figures of "descending": the rows of the first two units
            // that pass the filter fill the heap before the third take.
            ..Statement::new("a filter above the scan", "ts DESC, body", 12, skips(34, 2))
        },
        Statement {
            predicate: "uid = 1".to_string(),
            blocks: Blocks::Key(1),
            total_order: true,
            ..Statement::new("KEY_IDX, descending", "ts DESC, body", 10, skips(7, 3))
        },
        Statement {
            predicate: "uid = 1".to_string(),
            blocks: Blocks::Key(1),
            total_order: true,
            ..Statement::new("KEY_IDX, ascending", "ts, body", 10, skips(6, 2))
        },
        Statement {
            predicate: "uid = 2".to_string(),
            blocks: Blocks::Key(2),
            total_order: true,
            // At 8 the answer's last row sits in a row group of a planned
            // object that is taken after the bound appears, above the
            // bounds of the blocks at its blocks' positions among the
            // survivors (asserted below).
            ..Statement::new(
                "KEY_IDX on the last stream, descending",
                "ts DESC, body",
                8,
                skips(6, 3),
            )
        },
        Statement {
            total_order: true,
            // No confirmed threshold, so the scan publishes whole objects:
            // twelve units, one GET each.
            ..Statement::new(
                "ASC NULLS FIRST",
                "ts ASC NULLS FIRST, body",
                12,
                Skips::Nothing { scan_gets: 12 },
            )
        },
    ]
}

/// The statements task T3 moves off the whole-segment fast path on the
/// fixture of the file header, whose overlap depth is 5: at one and at two
/// partitions they run the planned route, at eight they keep the fast path.
/// Each with its figures at one partition.
fn moved_statements() -> Vec<Statement> {
    vec![
        Statement {
            predicate: String::new(),
            total_order: true,
            // The figures of "descending": the same units under the same
            // bounds.
            ..Statement::new("moved, no predicate", "ts DESC, body", 12, skips(34, 2))
        },
        Statement {
            // Two streams of three match, and neither late row, so the heap
            // fills later than under "ascending": six units are read where
            // that statement reads four.
            predicate: "regexp_like(body, ' j[02] ')".to_string(),
            total_order: true,
            ..Statement::new(
                "moved, a body regex, ascending",
                "ts, body",
                12,
                skips(26, 6),
            )
        },
        Statement {
            // A `Contains` arm, which gets a serve-if-fits verdict where a
            // decoded cache is wired. One stream of three matches, and
            // neither late row: six units are read before twelve matching
            // rows are held.
            predicate: "c00 LIKE '% j1 %'".to_string(),
            total_order: true,
            setup: Setup {
                decoded_cache: true,
                ..Setup::default()
            },
            ..Statement::new(
                "moved, a LIKE with a decoded cache",
                "ts DESC, body",
                12,
                skips(29, 6),
            )
        },
    ]
}

/// The serve-if-fits verdict (ADR-3326) a run's scan recorded: the
/// decoded-set estimate, when one was made, and whether the scan serves its
/// `Contains`-deferred columns from the decoded cache.
fn verdict(run: &Run) -> (Option<u64>, bool) {
    let snapshot: DecodedCacheSnapshot = run.fixture.phases.decoded_cache().snapshot();
    (
        snapshot.deferred_set_estimate_bytes,
        snapshot.deferred_served,
    )
}

/// End to end through `ravel_sql::build_session`, at 1, 2 and 8 partitions.
/// The HTTP entry point is ADR-5173's T4.
///
/// Task T3 adds the three statements of [`moved_statements`], which leave
/// the fast path at one and at two partitions and keep it at eight, and for
/// the one with a decoded cache the verdict each route records ("What the
/// review could not determine", item 4): see the end of the test.
///
/// Fails against a pair read from level 0 by a block's position in the
/// survivor list (once KEY_IDX prunes a block, a unit is tested on another
/// block's bounds and the KEY_IDX statement on the last stream returns
/// another row), against a skipped unit whose rows are not counted as
/// consumed (`rows_consumed` falls short), and against a skipped unit that is
/// opened after it was counted, as a unit handed back to the queue would be
/// (its blocks are counted twice, so the decoded and skipped blocks exceed
/// the surviving ones).
///
/// Also fails against a take that never excludes (every statement that skips
/// misses both of its figures at one partition, [`Skips`]) and against every
/// unit of one planned object published a second time in place of another
/// planned object's (the counters still add up, and the oracle covers a
/// block with two data GETs).
#[tokio::test]
async fn threshold_fetch_returns_the_oracle_rows() {
    let mut statements = oracle_statements();
    let moved: Vec<&'static str> = moved_statements().iter().map(|s| s.name).collect();
    statements.extend(moved_statements());
    // The overlap depth of the fixture: a moved statement leaves the fast
    // path at fewer partitions than this.
    const DEPTH: usize = 5;
    // The decoded-set estimate of the statement with a decoded cache, per
    // partition count.
    let mut estimates: BTreeMap<usize, u64> = BTreeMap::new();
    // Every statement's figures at one partition that are not the pinned
    // ones, collected so one run names them all.
    let mut unpinned: Vec<String> = Vec::new();
    for partitions in [1, 2, 8] {
        for statement in &statements {
            let run = assert_matches_oracle(statement, partitions).await;
            if moved.contains(&statement.name) {
                assert_eq!(model_depth(&run.fixture, None), DEPTH);
                let refused = partitions < DEPTH;
                assert_eq!(
                    (rejections(&run.plan), explained_depth(&run.explain)),
                    (
                        if refused {
                            BTreeMap::from([(REJECTED_TOPK, partitions)])
                        } else {
                            BTreeMap::new()
                        },
                        Some(DEPTH)
                    ),
                    "{} at {partitions} partitions: the route\n{}",
                    statement.name,
                    run.explain
                );
                if statement.setup.decoded_cache {
                    // On the planned route the verdict is the plan pass's,
                    // over the objects it plans, and a scan that leaves an
                    // object unplanned is not served. On the fast path it
                    // covers every object, and fits the 1 GiB cache.
                    let (estimate, served) = verdict(&run);
                    let estimate = estimate.unwrap_or_else(|| {
                        panic!("{}: a Contains scan makes a verdict", statement.name)
                    });
                    assert_eq!(
                        served, !refused,
                        "{} at {partitions} partitions: served",
                        statement.name
                    );
                    estimates.insert(partitions, estimate);
                } else {
                    assert_eq!(
                        verdict(&run),
                        (None, false),
                        "{}: no decoded cache, no verdict",
                        statement.name
                    );
                }
            }
            if partitions == 1 {
                let measured = (
                    run.metric("blocks_skipped_before_fetch"),
                    run.gets(QueryPhase::Scan),
                );
                if measured != statement.skips.at_one_partition() {
                    unpinned.push(format!(
                        "{}: (blocks skipped before fetch, scan-phase GETs) is {measured:?}, \
                         pinned {:?}",
                        statement.name,
                        statement.skips.at_one_partition()
                    ));
                }
                // The store saw what the accounting charged: at one
                // partition every data GET is a unit's, or the row fetch's.
                let fetch_gets = run.gets(QueryPhase::Fetch);
                assert_eq!(
                    run.fixture.data_reads(&run.reads).len(),
                    measured.1 + fetch_gets,
                    "{}: the data GETs the store saw are the scan phase's and the fetch \
                     phase's {fetch_gets}\n{:?}",
                    statement.name,
                    run.reads
                );
                assert_eq!(
                    fetch_gets,
                    usize::from(statement.refetches),
                    "{}: only the row fetch reads in the fetch phase",
                    statement.name
                );
            }
            let bodies = |needle: &str| run.rows.iter().any(|(_, row)| row.contains(needle));
            match statement.name {
                "a late row, descending" => {
                    assert_eq!(run.rows[0].0, LATE_NEW, "{:?}", run.rows);
                    assert!(bodies("line late-new"), "{:?}", run.rows);
                }
                "a late row, ascending" => {
                    assert_eq!(run.rows[0].0, LATE_OLD, "{:?}", run.rows);
                    assert!(bodies("line late-old"), "{:?}", run.rows);
                }
                "late-materialized SELECT *" => assert!(
                    run.explain.contains("LogsRowFetchExec"),
                    "the rewrite fires:\n{}",
                    run.explain
                ),
                "a filter above the scan" => assert!(
                    run.explain.contains("FilterExec"),
                    "a FilterExec sits above the scan:\n{}",
                    run.explain
                ),
                "KEY_IDX, descending"
                | "KEY_IDX, ascending"
                | "KEY_IDX on the last stream, descending" => {
                    assert!(
                        run.metric("segments_pruned_by_key_index") > 0,
                        "KEY_IDX drops the objects that hold no such uid:\n{}",
                        run.explain
                    );
                    // The oracle decoded exactly the blocks KEY_IDX names
                    // (`assert_matches_oracle`). In a planned object those
                    // are not the first blocks, so a block's position among
                    // the survivors is not its number in the object.
                    for object in &run.fixture.objects {
                        let kept = statement.survivors(object);
                        assert!(
                            object.class != Class::Large
                                || kept.is_empty()
                                || kept[0] != 0 && kept.len() < object.blocks.len(),
                            "{}: {kept:?}",
                            object.key
                        );
                    }
                    if statement.name == "KEY_IDX on the last stream, descending" {
                        let cut = run.rows.last().expect("k rows").0;
                        assert!(
                            position_would_mislead(&run.fixture, statement, cut),
                            "a row group holds a row of the answer while the blocks at its \
                             blocks' positions among the survivors lie below the cut {cut}"
                        );
                    }
                }
                "ASC NULLS FIRST" => {
                    assert!(
                        !run.explain.contains("topk_threshold"),
                        "ASC NULLS FIRST is not confirmed:\n{}",
                        run.explain
                    );
                    assert_eq!(
                        (
                            run.metric("threshold_units_fetched"),
                            run.metric("threshold_units_decoded"),
                        ),
                        (0, 0),
                        "no confirmed threshold, no threshold unit"
                    );
                }
                _ => {}
            }
            if statement.name != "ASC NULLS FIRST" {
                assert!(
                    run.explain.contains("topk_threshold=ts"),
                    "{}: the threshold is confirmed:\n{}",
                    statement.name,
                    run.explain
                );
            }
        }
    }
    assert!(
        unpinned.is_empty(),
        "figures at one partition that are not the pinned ones:\n{}",
        unpinned.join("\n")
    );

    // The verdict of the moved `LIKE` statement. The planned route estimates
    // the four objects it plans, the same at one and at two partitions; the
    // fast path estimates all twelve.
    assert!(
        estimates[&1] == estimates[&2] && estimates[&1] < estimates[&8],
        "the decoded-set estimates per partition count: {estimates:?}"
    );

    // Where every object is above the plan bound the two routes reach the
    // same verdict. `Layout::Disjoint` with no window has an overlap depth of
    // 8, so the statement is moved at four partitions and keeps the fast path
    // at eight.
    let statement = Statement {
        predicate: "c00 LIKE '% j1 %'".to_string(),
        total_order: true,
        setup: Setup {
            layout: Layout::Disjoint,
            decoded_cache: true,
            ..Setup::default()
        },
        // Not read: a statement's figures are pinned at one partition.
        ..Statement::new(
            "a LIKE with a decoded cache, every object planned",
            "ts DESC, body",
            12,
            skips(0, 0),
        )
    };
    let mut verdicts = Vec::new();
    for (partitions, refused) in [(4, true), (8, false)] {
        let run = assert_matches_oracle(&statement, partitions).await;
        assert_eq!(model_depth(&run.fixture, None), DISJOINT_OUTSIDE);
        assert_eq!(
            rejections(&run.plan),
            if refused {
                BTreeMap::from([(REJECTED_TOPK, partitions)])
            } else {
                BTreeMap::new()
            },
            "{} at {partitions} partitions\n{}",
            statement.name,
            run.explain
        );
        verdicts.push(verdict(&run));
    }
    assert!(
        verdicts[0] == verdicts[1] && verdicts[0].0.is_some() && verdicts[0].1,
        "the planned route's verdict and the fast path's: {verdicts:?}"
    );
}

// ---- the hand-driven take --------------------------------------------------

/// One unit of the scan's queue, as the fixture models it.
#[derive(Clone, Debug)]
struct Unit {
    object: usize,
    /// The row groups a planned unit owns; empty for an unplanned object.
    groups: Vec<usize>,
    /// The blocks the unit owns; every block of an unplanned object.
    blocks: Vec<usize>,
    /// The pair its exclusion test reads, as offsets.
    pair: (i64, i64),
}

impl Unit {
    fn planned(&self) -> bool {
        !self.groups.is_empty()
    }
}

/// Whether a bound at offset `t` excludes the stored bounds `(min, max)`: a
/// descending TopK's floor excludes a maximum strictly below it, an
/// ascending one's ceiling a minimum strictly above it.
fn excluded(descending: bool, t: i64, (min, max): (i64, i64)) -> bool {
    if descending { max < t } else { min > t }
}

/// The queue a one-partition scan of every block publishes: the global order
/// of ADR-2677 decision 6, a large object's row groups one unit each (an
/// ascending deal merges a queue's consecutive groups of one object), every
/// other object one unplanned unit on its catalog span.
fn queue(fixture: &Fixture, descending: bool) -> Vec<Unit> {
    queue_at(fixture, descending, 1, Blocks::All)
}

/// The queue a scan on the threshold route publishes at `partitions`
/// partitions for a statement whose plan keeps `kept` and has no window: the
/// global order of ADR-2677 decision 6 dealt as that decision deals it, unit
/// `i` to queue `i % partitions`.
///
/// A large object's row groups that hold a kept block are one unit each,
/// owning the kept blocks; an ascending deal merges into one unit the
/// consecutive row groups of one object that one queue receives. Every other
/// object is one unplanned unit on its catalog span, except that under
/// `Blocks::Key` the KEY_IDX probe drops a medium object holding no such
/// `uid`. A small object is not probed.
fn queue_at(fixture: &Fixture, descending: bool, partitions: usize, kept: Blocks) -> Vec<Unit> {
    let keeps = |block: &BlockModel| match kept {
        Blocks::All => true,
        Blocks::Key(uid) => block.rows.iter().any(|r| r.uid == uid),
    };
    // (key, object, group); an unplanned object's group is `None`.
    let mut order: Vec<(i64, usize, Option<usize>)> = Vec::new();
    for (o, object) in fixture.objects.iter().enumerate() {
        if object.class != Class::Large {
            if object.class == Class::Medium && !object.blocks.iter().any(keeps) {
                continue;
            }
            order.push((if descending { object.max } else { object.min }, o, None));
            continue;
        }
        for (g, group) in object.groups.iter().enumerate() {
            let bounds = group
                .blocks
                .iter()
                .map(|&b| &object.blocks[b])
                .filter(|b| keeps(b));
            let key = if descending {
                bounds.map(|b| b.max).max()
            } else {
                bounds.map(|b| b.min).min()
            };
            if let Some(key) = key {
                order.push((key, o, Some(g)));
            }
        }
    }
    if descending {
        order.sort_by_key(|&(key, o, g)| (std::cmp::Reverse(key), o, g));
    } else {
        order.sort();
    }
    let mut units: Vec<Unit> = Vec::new();
    // Per queue, the position in `units` of the last unit dealt to it.
    let mut last: Vec<Option<usize>> = vec![None; partitions];
    for (i, (_, o, g)) in order.into_iter().enumerate() {
        let object = &fixture.objects[o];
        let tail = &mut last[i % partitions];
        let Some(g) = g else {
            *tail = Some(units.len());
            units.push(Unit {
                object: o,
                groups: Vec::new(),
                blocks: (0..object.blocks.len()).collect(),
                pair: (object.min, object.max),
            });
            continue;
        };
        let blocks: Vec<usize> = object.groups[g]
            .blocks
            .iter()
            .copied()
            .filter(|&b| keeps(&object.blocks[b]))
            .collect();
        let min = blocks.iter().map(|&b| object.blocks[b].min).min().unwrap();
        let max = blocks.iter().map(|&b| object.blocks[b].max).max().unwrap();
        match tail.map(|at| &mut units[at]) {
            Some(run)
                if !descending
                    && run.object == o
                    && run.groups.last().is_some_and(|&prev| prev < g) =>
            {
                run.groups.push(g);
                run.blocks.extend(blocks);
                run.pair = (run.pair.0.min(min), run.pair.1.max(max));
            }
            _ => {
                *tail = Some(units.len());
                units.push(Unit {
                    object: o,
                    groups: vec![g],
                    blocks,
                    pair: (min, max),
                });
            }
        }
    }
    units
}

type Emitted = BTreeSet<(i64, String)>;

fn unit_rows(fixture: &Fixture, unit: &Unit, keep: impl Fn(&BlockModel) -> bool) -> Emitted {
    let object = &fixture.objects[unit.object];
    unit.blocks
        .iter()
        .map(|&b| &object.blocks[b])
        .filter(|block| keep(block))
        .flat_map(|block| block.rows.iter().map(|r| (r.ts, r.body.clone())))
        .collect()
}

struct Driven {
    emitted: Emitted,
    /// Rows emitted when the bound was published.
    emitted_at_publish: Option<Emitted>,
    /// Every GET of the run, and how many had been issued at the publish.
    reads: Vec<Read>,
    reads_at_publish: Option<usize>,
    scan: Arc<dyn ExecutionPlan>,
    fixture: Fixture,
}

/// The bound a TopK holding the rows of `emitted` publishes at `k`, as the
/// offset of its `k`-th row and that row's body.
fn kth(emitted: &Emitted, descending: bool, k: usize) -> (i64, String) {
    let mut rows: Vec<(i64, String)> = emitted.iter().cloned().collect();
    if descending {
        rows.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
    }
    rows[k - 1].clone()
}

/// A one-partition scan of `ORDER BY ts [DESC][, body] LIMIT k` to drive by
/// hand, with the dynamic filter of the sort above it.
struct HandDriven {
    fixture: Fixture,
    ctx: SessionContext,
    filter: Arc<DynamicFilterPhysicalExpr>,
    scan: Arc<dyn ExecutionPlan>,
}

/// The predicate of the statements tasks T1 and T2 drive: every row matches
/// it, and the fast path refuses it as a block predicate.
const HAS_WORD: &str = "has_word(body, 'line')";

/// `WHERE predicate `, or nothing for an empty predicate.
fn where_clause(predicate: &str) -> String {
    if predicate.is_empty() {
        String::new()
    } else {
        format!("WHERE {predicate} ")
    }
}

async fn hand_driven(
    predicate: &str,
    descending: bool,
    second_key: bool,
    limit: usize,
) -> HandDriven {
    let direction = if descending { "ts DESC" } else { "ts" };
    let keys = if second_key {
        format!("{direction}, body")
    } else {
        direction.to_string()
    };
    let sql = format!(
        "SELECT ts, body FROM logs {}ORDER BY {keys} LIMIT {limit}",
        where_clause(predicate)
    );
    hand_driven_scan(Fixture::build().await, &sql, 1, descending).await
}

/// The scan of `sql`, a statement ordered by `ts` first, over `fixture` at
/// `partitions` partitions, to drive by hand, with the dynamic filter of the
/// sort above it.
async fn hand_driven_scan(
    fixture: Fixture,
    sql: &str,
    partitions: usize,
    descending: bool,
) -> HandDriven {
    let ctx = session(fixture.provider(false), partitions, true);
    let plan = ctx
        .sql(sql)
        .await
        .expect("statement plans")
        .create_physical_plan()
        .await
        .expect("physical plan");
    let explain = displayable(plan.as_ref()).indent(false).to_string();
    let sort = find::<SortExec>(&plan)
        .unwrap_or_else(|| panic!("the plan sorts with a SortExec:\n{explain}"));
    let produced = sort.dynamic_expressions_produced();
    assert_eq!(produced.len(), 1, "one dynamic filter:\n{explain}");
    let produced: Arc<dyn PhysicalExpr> = Arc::clone(&produced[0]);
    let filter = Arc::downcast::<DynamicFilterPhysicalExpr>(produced)
        .unwrap_or_else(|_| panic!("the TopK's filter is a DynamicFilterPhysicalExpr:\n{explain}"));
    let scan = find::<LogsScanExec>(&plan)
        .unwrap_or_else(|| panic!("the plan scans with a LogsScanExec:\n{explain}"));
    assert!(
        explain.contains(if descending {
            "topk_threshold=ts DESC"
        } else {
            "topk_threshold=ts ASC"
        }),
        "the scan confirmed the threshold:\n{explain}"
    );
    assert_eq!(
        scan.output_partitioning().partition_count(),
        partitions,
        "{explain}"
    );
    HandDriven {
        fixture,
        ctx,
        filter,
        scan,
    }
}

/// `(ts offset, body)` per row of a `ts, body` batch.
fn ts_and_body(batch: &RecordBatch) -> Vec<(i64, String)> {
    let ts = batch
        .column_by_name("ts")
        .expect("ts")
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
        .expect("nanosecond ts");
    let body = batch.column_by_name("body").expect("body");
    (0..batch.num_rows())
        .map(|row| {
            (
                ts.value(row) - TS_BASE,
                array_value_to_string(body, row).expect("render"),
            )
        })
        .collect()
}

/// `ts > t` under a descending sort, `ts < t` under an ascending one: the
/// filter a TopK on `ts` alone publishes once its worst row is at `t`.
fn strict_bound(
    filter: &DynamicFilterPhysicalExpr,
    descending: bool,
    t: i64,
) -> Arc<dyn PhysicalExpr> {
    Arc::new(BinaryExpr::new(
        Arc::clone(filter.children()[0]),
        if descending {
            Operator::Gt
        } else {
            Operator::Lt
        },
        Arc::new(Literal::new(ScalarValue::TimestampNanosecond(
            Some(TS_BASE + t),
            None,
        ))),
    ))
}

/// Drives the scan of [`hand_driven`] as `topk_threshold_skip_order.rs`
/// drives its own: the TopK never runs. With `publish = Some((n, k))` the
/// test publishes, through the sort's own dynamic filter and once the first
/// `n` units of the queue are emitted, the bound a TopK of `k` holding those
/// rows would publish.
async fn drive(
    predicate: &str,
    descending: bool,
    second_key: bool,
    publish: Option<(usize, usize)>,
) -> Driven {
    let limit = publish.map_or(TOTAL_ROWS, |(_, k)| k);
    let HandDriven {
        fixture,
        ctx,
        filter,
        scan,
    } = hand_driven(predicate, descending, second_key, limit).await;
    let units = queue(&fixture, descending);
    let mut stream: SendableRecordBatchStream =
        scan.execute(0, ctx.task_ctx()).expect("scan executes");
    let mut emitted = Emitted::new();
    let take = |batch: RecordBatch| ts_and_body(&batch);
    let mut emitted_at_publish = None;
    let mut reads_at_publish = None;
    if let Some((n, k)) = publish {
        let before: Emitted = units[..n]
            .iter()
            .flat_map(|u| unit_rows(&fixture, u, |_| true))
            .collect();
        while emitted.len() < before.len() {
            let batch = stream
                .next()
                .await
                .expect("the first units' rows arrive before the stream ends")
                .expect("batch");
            emitted.extend(take(batch));
        }
        assert_eq!(
            emitted, before,
            "the scan emits the first {n} units of the queue first"
        );
        let (t, body) = kth(&emitted, descending, k);
        let strict = strict_bound(&filter, descending, t);
        // The shapes DataFusion's TopK publishes: `ts > t`, and with a
        // second key `ts > t OR (ts = t AND body < b)`.
        let bound: Arc<dyn PhysicalExpr> = if second_key {
            let at_t: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(
                ScalarValue::TimestampNanosecond(Some(TS_BASE + t), None),
            ));
            let tie: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                Arc::new(BinaryExpr::new(
                    Arc::clone(filter.children()[0]),
                    Operator::Eq,
                    at_t,
                )),
                Operator::And,
                Arc::new(BinaryExpr::new(
                    Arc::clone(filter.children()[1]),
                    Operator::Lt,
                    Arc::new(Literal::new(ScalarValue::Utf8(Some(body)))),
                )),
            ));
            Arc::new(BinaryExpr::new(strict, Operator::Or, tie))
        } else {
            strict
        };
        emitted_at_publish = Some(emitted.clone());
        reads_at_publish = Some(fixture.store.reads().len());
        filter.update(bound).expect("publish the bound");
    }
    while let Some(batch) = stream.next().await {
        emitted.extend(take(batch.expect("batch")));
    }
    Driven {
        emitted,
        emitted_at_publish,
        reads: fixture.store.reads(),
        reads_at_publish,
        scan,
        fixture,
    }
}

/// What makes a publish point `(n, k)` a discriminating one, from the model.
struct Point {
    n: usize,
    k: usize,
    t: i64,
    /// Units after the publish the bound excludes, and the planned ones
    /// among them.
    excluded: usize,
    excluded_planned: usize,
}

/// The publish point `(units emitted, k)` that excludes the most planned
/// units, of those at which, among the units still in the queue:
///
/// - a planned unit is excluded whose object's catalog span is not, so a
///   take that tested the span would fetch it;
/// - a planned unit is fetched whose first block alone is excluded, so a
///   pair taken from the unit's first block would skip it;
/// - with `touching`, a planned unit's pair touches the bound, so a
///   comparison that is not strict would skip it.
fn discriminating_point(fixture: &Fixture, descending: bool, touching: bool) -> Point {
    let units = queue(fixture, descending);
    let mut best: Option<Point> = None;
    for n in 1..units.len() {
        let before: Emitted = units[..n]
            .iter()
            .flat_map(|u| unit_rows(fixture, u, |_| true))
            .collect();
        for k in (1..=before.len()).rev() {
            let (t, _) = kth(&before, descending, k);
            let rest = &units[n..];
            let is_excluded = |u: &Unit| excluded(descending, t, u.pair);
            let span_straddles = rest.iter().any(|u| {
                let object = &fixture.objects[u.object];
                u.planned() && is_excluded(u) && !excluded(descending, t, (object.min, object.max))
            });
            let first_block_misleads = rest.iter().any(|u| {
                let first = &fixture.objects[u.object].blocks[u.blocks[0]];
                u.planned() && !is_excluded(u) && excluded(descending, t, (first.min, first.max))
            });
            let touches = rest
                .iter()
                .any(|u| u.planned() && (if descending { u.pair.1 } else { u.pair.0 }) == t);
            let point = Point {
                n,
                k,
                t,
                excluded: rest.iter().filter(|u| is_excluded(u)).count(),
                excluded_planned: rest
                    .iter()
                    .filter(|u| u.planned() && is_excluded(u))
                    .count(),
            };
            if span_straddles
                && first_block_misleads
                && (touches || !touching)
                && best
                    .as_ref()
                    .is_none_or(|b: &Point| b.excluded_planned < point.excluded_planned)
            {
                best = Some(point);
            }
        }
    }
    best.expect("the fixture has a discriminating publish point")
}

/// A run with no bound published reads the units in queue order: a planned
/// unit as one range inside each run of adjacent row groups it owns, an
/// unplanned object whole. Returns each unit's reads.
async fn reads_per_unit(predicate: &str, descending: bool, second_key: bool) -> Vec<Vec<Read>> {
    let run = drive(predicate, descending, second_key, None).await;
    let fixture = &run.fixture;
    let units = queue(fixture, descending);
    let reads = fixture.data_reads(&run.reads);
    // A planned unit's row groups as `(first, last)` per run of adjacent ones.
    let runs = |unit: &Unit| -> Vec<(usize, usize)> {
        let mut runs: Vec<(usize, usize)> = Vec::new();
        for &g in &unit.groups {
            match runs.last_mut() {
                Some((_, last)) if *last + 1 == g => *last = g,
                _ => runs.push((g, g)),
            }
        }
        runs
    };
    assert_eq!(
        reads.len(),
        units.iter().map(|u| runs(u).len().max(1)).sum::<usize>(),
        "one data GET per run of adjacent row groups of a planned unit and one per unplanned \
         object: {reads:?}\n{units:?}"
    );
    let mut next = reads.iter();
    let mut per_unit = Vec::new();
    for unit in &units {
        let object = &fixture.objects[unit.object];
        let runs = runs(unit);
        let mine: Vec<Read> = next.by_ref().take(runs.len().max(1)).cloned().collect();
        for read in &mine {
            assert_eq!(read.key, object.key, "units are read in queue order");
        }
        if unit.planned() {
            for (read, &(first, last)) in mine.iter().zip(&runs) {
                let (start, end) = (object.groups[first].start, object.groups[last].end);
                let ReadRange::Range(from, to) = read.range else {
                    panic!("a planned unit is read by range: {read:?}");
                };
                assert!(
                    start <= from && to <= end,
                    "a planned unit's read stays inside its own row groups: {read:?} in \
                     {start}..{end}"
                );
            }
        } else {
            assert!(
                matches!(mine[0].range, ReadRange::Full)
                    || mine[0].range == ReadRange::Range(0, object.size),
                "an unplanned object is read whole: {mine:?}"
            );
        }
        per_unit.push(mine);
    }
    assert_eq!(metric(&run.scan, "blocks_scanned"), TOTAL_BLOCKS);
    assert_eq!(metric(&run.scan, "segments_skipped_by_threshold"), 0);
    assert_eq!(metric(&run.scan, "blocks_skipped_before_fetch"), 0);
    assert_eq!(
        metric(&run.scan, "threshold_units_fetched"),
        units.iter().filter(|u| u.planned()).count()
    );
    assert_eq!(
        metric(&run.scan, "threshold_units_decoded"),
        units.iter().filter(|u| u.planned()).count()
    );
    assert_eq!(run.emitted.len(), TOTAL_ROWS);
    per_unit
}

/// One hand-driven case over a statement under `predicate`, which every row
/// matches: publishes at the fixture's first discriminating point and
/// asserts, exactly, what the scan reads and counts after it.
async fn assert_excluded_units_are_never_fetched(
    predicate: &str,
    descending: bool,
    second_key: bool,
) {
    let case = format!(
        "[{predicate}] {} {}",
        if descending {
            "descending"
        } else {
            "ascending"
        },
        if second_key {
            "with a second key"
        } else {
            "on ts alone"
        }
    );
    let per_unit = reads_per_unit(predicate, descending, second_key).await;
    let point = {
        let fixture = Fixture::build().await;
        discriminating_point(&fixture, descending, second_key)
    };
    eprintln!(
        "[{case}] publish after {} units at k = {}: t = {}, {} units excluded, {} of them planned",
        point.n, point.k, point.t, point.excluded, point.excluded_planned
    );
    assert!(point.excluded_planned > 0, "{case}");
    let run = drive(predicate, descending, second_key, Some((point.n, point.k))).await;
    let fixture = &run.fixture;
    let units = queue(fixture, descending);
    let t = point.t;
    let is_excluded = |u: &Unit| excluded(descending, t, u.pair);
    let block_excluded = |b: &BlockModel| excluded(descending, t, (b.min, b.max));
    let rest = &units[point.n..];

    // The GETs after the publish: the reads of each unit whose pair the bound
    // does not exclude, in queue order, and nothing else.
    let expected_reads: Vec<Read> = rest
        .iter()
        .zip(&per_unit[point.n..])
        .filter(|(u, _)| !is_excluded(u))
        .flat_map(|(_, reads)| reads.iter().cloned())
        .collect();
    let after_publish = fixture.data_reads(&run.reads[run.reads_at_publish.unwrap()..]);
    assert_eq!(
        after_publish, expected_reads,
        "{case}: the data GETs issued after the publish"
    );
    assert_eq!(
        run.reads[run.reads_at_publish.unwrap()..].len(),
        expected_reads.len(),
        "{case}: no other GET follows the publish"
    );

    // The counters.
    let blocks_of =
        |us: &mut dyn Iterator<Item = &Unit>| -> usize { us.map(|u| u.blocks.len()).sum() };
    let before_fetch = blocks_of(&mut rest.iter().filter(|u| u.planned() && is_excluded(u)));
    let unplanned_skipped = blocks_of(&mut rest.iter().filter(|u| !u.planned() && is_excluded(u)));
    let after_fetch: usize = rest
        .iter()
        .filter(|u| !is_excluded(u))
        .map(|u| {
            u.blocks
                .iter()
                .filter(|&&b| block_excluded(&fixture.objects[u.object].blocks[b]))
                .count()
        })
        .sum();
    assert!(before_fetch > 0, "{case}");
    assert_eq!(
        metric(&run.scan, "blocks_skipped_before_fetch"),
        before_fetch,
        "{case}: the excluded planned units' owned blocks"
    );
    assert_eq!(
        metric(&run.scan, "segments_skipped_by_threshold"),
        point.excluded,
        "{case}: units never opened"
    );
    assert_eq!(
        metric(&run.scan, "blocks_skipped_by_threshold"),
        after_fetch,
        "{case}: blocks of fetched units skipped before decode"
    );
    assert_eq!(
        metric(&run.scan, "blocks_scanned"),
        TOTAL_BLOCKS - before_fetch - unplanned_skipped - after_fetch,
        "{case}: every other block is decoded once"
    );
    let fetched = units[..point.n].iter().filter(|u| u.planned()).count()
        + rest
            .iter()
            .filter(|u| u.planned() && !is_excluded(u))
            .count();
    assert_eq!(
        (
            metric(&run.scan, "threshold_units_fetched"),
            metric(&run.scan, "threshold_units_decoded")
        ),
        (fetched, fetched),
        "{case}: planned units opened, and each decodes the block that holds its pair's end"
    );
    let scan = run
        .scan
        .downcast_ref::<LogsScanExec>()
        .expect("a logs scan");
    assert_eq!(scan.rows_consumed(), TOTAL_ROWS, "{case}");

    // The oracle: the scan emits exactly the rows of the units taken before
    // the publish and, after it, the rows of every block the bound does not
    // exclude. Every row of the answer is among them, since a row the bound
    // excludes is strictly beyond the k-th row already emitted.
    let mut expected_rows = run.emitted_at_publish.clone().unwrap();
    for unit in rest.iter().filter(|u| !is_excluded(u)) {
        expected_rows.extend(unit_rows(fixture, unit, |b| !block_excluded(b)));
    }
    assert_eq!(
        run.emitted, expected_rows,
        "{case}: the rows the scan emits"
    );
    let all: Emitted = units
        .iter()
        .flat_map(|u| unit_rows(fixture, u, |_| true))
        .collect();
    for row in all.difference(&run.emitted) {
        assert!(
            if descending { row.0 < t } else { row.0 > t },
            "{case}: a row never emitted is strictly beyond the bound {t}: {row:?}"
        );
    }
    if second_key {
        let tied_fetched = rest.iter().any(|u| {
            u.planned()
                && (if descending { u.pair.1 } else { u.pair.0 }) == t
                && unit_rows(fixture, u, |_| true)
                    .iter()
                    .any(|row| row.0 == t && run.emitted.contains(row))
        });
        assert!(
            tied_fetched,
            "{case}: a unit whose pair touches the bound is fetched, with its row at {t}"
        );
    }
}

/// Fails against a take that still tests the segment's catalog span (every
/// unit of an object whose span straddles the bound is fetched, so the GET
/// list is longer), against a pair taken from the unit's first block (a unit
/// whose first block alone is excluded is skipped, so the GET list is shorter
/// and rows on the kept side of the bound are never emitted), and, in the
/// cases with a second sort key, against a comparison that is not strict (a
/// unit whose pair touches the bound is skipped with its tying row).
#[tokio::test]
async fn a_unit_the_bound_excludes_is_never_fetched() {
    for descending in [true, false] {
        for second_key in [false, true] {
            assert_excluded_units_are_never_fetched(HAS_WORD, descending, second_key).await;
        }
    }
}

/// The bound can tighten between a unit's take and its first decode, when
/// another partition's rows fill the heap. This reproduces that at one
/// partition: the floor that excludes the queue's third unit is published
/// from inside the store, as the unit's own GET arrives. The unit passed its
/// take, so it is fetched; every block it owns is then skipped before its
/// decode. It counts in `threshold_units_fetched` and not in
/// `threshold_units_decoded`, its blocks count in
/// `blocks_skipped_by_threshold`, and every later unit is excluded at its
/// take with no GET.
#[tokio::test]
async fn a_unit_fetched_and_then_excluded_is_counted_fetched_and_not_decoded() {
    let HandDriven {
        fixture,
        ctx,
        filter,
        scan,
    } = hand_driven(HAS_WORD, true, false, 12).await;
    let units = queue(&fixture, true);
    let target = units
        .iter()
        .position(|u| u.planned())
        .map(|first| first + 1 + units[first + 1..].iter().position(|u| u.planned()).unwrap())
        .expect("a second planned unit");
    let unit = &units[target];
    let object = &fixture.objects[unit.object];
    let group = &object.groups[unit.groups[0]];
    assert_eq!(unit.groups.len(), 1, "a descending unit is one row group");
    let floor = unit.pair.1 + 1;
    for later in &units[target..] {
        assert!(excluded(true, floor, later.pair), "{later:?} under {floor}");
    }
    for earlier in &units[..target] {
        let blocks = &fixture.objects[earlier.object].blocks;
        assert!(
            earlier.blocks.iter().any(|&b| blocks[b].max >= floor),
            "a unit before the target keeps a block: {earlier:?}"
        );
    }

    let published = Arc::new(Mutex::new(false));
    fixture.store.on_get({
        let (key, start, end) = (object.key.clone(), group.start, group.end);
        let (filter, published) = (Arc::clone(&filter), Arc::clone(&published));
        Arc::new(move |read: &Read| {
            let ReadRange::Range(from, _) = read.range else {
                return;
            };
            let mut published = published.lock().unwrap();
            if read.key == key && (start..end).contains(&from) && !*published {
                *published = true;
                filter
                    .update(strict_bound(&filter, true, floor))
                    .expect("publish the bound");
            }
        })
    });
    let mut stream = scan.execute(0, ctx.task_ctx()).expect("scan executes");
    let mut emitted = Emitted::new();
    while let Some(batch) = stream.next().await {
        emitted.extend(ts_and_body(&batch.expect("batch")));
    }
    assert!(*published.lock().unwrap(), "the target unit's GET arrived");

    let expected: Emitted = units[..target]
        .iter()
        .flat_map(|u| unit_rows(&fixture, u, |_| true))
        .collect();
    assert_eq!(emitted, expected, "the rows of the units before the target");
    let planned_before = units[..target].iter().filter(|u| u.planned()).count();
    assert_eq!(
        (
            metric(&scan, "threshold_units_fetched"),
            metric(&scan, "threshold_units_decoded"),
        ),
        (planned_before + 1, planned_before),
        "the target is fetched and decodes nothing"
    );
    assert_eq!(
        metric(&scan, "blocks_skipped_by_threshold"),
        unit.blocks.len(),
        "the target's blocks are skipped after its fetch"
    );
    let later = &units[target + 1..];
    assert_eq!(metric(&scan, "segments_skipped_by_threshold"), later.len());
    assert_eq!(
        metric(&scan, "blocks_skipped_before_fetch"),
        later
            .iter()
            .filter(|u| u.planned())
            .map(|u| u.blocks.len())
            .sum::<usize>()
    );
    let data = fixture.data_reads(&fixture.store.reads());
    assert_eq!(
        data.last().map(|read| read.key.as_str()),
        Some(object.key.as_str()),
        "the target's GET is the last data GET: {data:?}"
    );
    assert!(
        matches!(data.last().unwrap().range, ReadRange::Range(from, _) if (group.start..group.end).contains(&from)),
        "{data:?}"
    );
    let scan = scan.downcast_ref::<LogsScanExec>().expect("a logs scan");
    assert_eq!(scan.rows_consumed(), TOTAL_ROWS);
}

// ---- objects at or under the plan bound, on the threshold route -------------

/// More partitions than the fixture has objects at or under the plan bound.
/// Off the threshold route the partition-count rule of ADR-2677 decision 2
/// therefore plans each of them, and reads it whole in the plan pass.
const ROUTE_PARTITIONS: usize = 12;

/// The fixture's objects at or under the plan bound: the medium and the
/// small ones, fewer than [`ROUTE_PARTITIONS`].
fn sub_bound(fixture: &Fixture) -> Vec<&ObjectModel> {
    let objects: Vec<&ObjectModel> = fixture
        .objects
        .iter()
        .filter(|o| o.class != Class::Large)
        .collect();
    assert!(
        !objects.is_empty() && objects.len() < ROUTE_PARTITIONS,
        "fewer objects at or under the plan bound than partitions: {}",
        objects.len()
    );
    objects
}

/// What the plan pass read whole: the scan's `plan_full_reads`, and
/// `wholeObjectGetRequests` and `wholeObjectWireBytes` of the `plan` entry of
/// `stats.phases` as the SQL endpoint renders it.
fn plan_whole_reads(fixture: &Fixture, plan: &Arc<dyn ExecutionPlan>) -> (usize, u64, u64) {
    let entry = ravel_sql::stats_json::phase_costs_json(&fixture.phases.snapshot().into())
        .into_iter()
        .find(|e| e["phase"] == "plan")
        .expect("a plan entry");
    (
        metric(plan, "plan_full_reads"),
        entry["wholeObjectGetRequests"]
            .as_u64()
            .expect("whole GETs"),
        entry["wholeObjectWireBytes"].as_u64().expect("whole bytes"),
    )
}

/// What the plan pass of an off-route scan at [`ROUTE_PARTITIONS`] reads
/// whole: every object at or under the plan bound, once.
fn count_rule_plan_reads(fixture: &Fixture) -> (usize, u64, u64) {
    let objects = sub_bound(fixture);
    (
        objects.len(),
        objects.len() as u64,
        objects.iter().map(|o| o.size).sum(),
    )
}

fn is_whole_read(object: &ObjectModel, read: &Read) -> bool {
    matches!(read.range, ReadRange::Full) || read.range == ReadRange::Range(0, object.size)
}

/// How many GETs of `reads` read `object` whole. Any other GET of its row
/// groups fails: an object at or under the plan bound is read whole or not
/// at all.
fn whole_object_gets(fixture: &Fixture, reads: &[Read], object: &ObjectModel) -> usize {
    let data: Vec<&Read> = reads
        .iter()
        .filter(|r| r.key == object.key && fixture.is_data_read(r))
        .collect();
    for read in &data {
        assert!(
            is_whole_read(object, read),
            "{}: a ranged read of an object at or under the plan bound: {read:?}",
            object.key
        );
    }
    data.len()
}

/// `SELECT ts, body` under `predicate`, or every row for an empty one,
/// ordered by `ts` alone.
fn ordered_sql(predicate: &str, descending: bool) -> String {
    format!(
        "SELECT ts, body FROM logs {}ORDER BY ts{} LIMIT 12",
        where_clause(predicate),
        if descending { " DESC" } else { "" }
    )
}

/// What a scan driven by hand at several partitions emitted and read.
struct Drained {
    emitted: Emitted,
    reads: Vec<Read>,
    scan: Arc<dyn ExecutionPlan>,
    fixture: Fixture,
}

/// Runs the scan of `sql` over `fixture` at `partitions` partitions by hand;
/// the TopK never runs. With `bound = Some(t)` the test first publishes,
/// through the sort's own dynamic filter, the bound a TopK on `ts` alone
/// publishes once its worst row is at `t` ([`strict_bound`]), so every take
/// reads it. Partition 0 is drained first and takes every unit of the shared
/// queue in publication order; every other partition is then drained and
/// must find the queue empty.
async fn drain_under_bound(
    fixture: Fixture,
    sql: &str,
    partitions: usize,
    descending: bool,
    bound: Option<i64>,
) -> Drained {
    let HandDriven {
        fixture,
        ctx,
        filter,
        scan,
    } = hand_driven_scan(fixture, sql, partitions, descending).await;
    if let Some(t) = bound {
        filter
            .update(strict_bound(&filter, descending, t))
            .expect("publish the bound");
    }
    let mut emitted = Emitted::new();
    for partition in 0..partitions {
        let mut stream = scan
            .execute(partition, ctx.task_ctx())
            .expect("scan executes");
        let before = emitted.len();
        while let Some(batch) = stream.next().await {
            emitted.extend(ts_and_body(&batch.expect("batch")));
        }
        assert!(
            partition == 0 || emitted.len() == before,
            "partition 0 drained the queue before partition {partition} ran"
        );
    }
    Drained {
        emitted,
        reads: fixture.store.reads(),
        scan,
        fixture,
    }
}

/// The rows a scan under a bound at `t` emits: every row the statement
/// matches (`kept`) in a block whose stored bounds the bound does not
/// exclude. Such a block's unit is not excluded either, since a unit's pair
/// covers its blocks' bounds.
fn rows_kept(fixture: &Fixture, kept: Blocks, descending: bool, t: Option<i64>) -> Emitted {
    fixture
        .objects
        .iter()
        .flat_map(|o| &o.blocks)
        .filter(|b| t.is_none_or(|t| !excluded(descending, t, (b.min, b.max))))
        .flat_map(|b| &b.rows)
        .filter(|r| match kept {
            Blocks::All => true,
            Blocks::Key(uid) => r.uid == uid,
        })
        .map(|r| (r.ts, r.body.clone()))
        .collect()
}

/// Per unit of `units` that `reads` fetched, by position, its data GETs.
/// Every data GET reads for exactly one unit: a whole-object GET for the
/// unplanned unit of its object, a ranged one for the planned unit that owns
/// the row groups it overlaps.
fn fetched_units(fixture: &Fixture, units: &[Unit], reads: &[Read]) -> BTreeMap<usize, usize> {
    let mut fetched: BTreeMap<usize, usize> = BTreeMap::new();
    for read in reads.iter().filter(|r| fixture.is_data_read(r)) {
        let o = fixture
            .objects
            .iter()
            .position(|object| object.key == read.key)
            .expect("a fixture object");
        let object = &fixture.objects[o];
        let owners: BTreeSet<usize> = if is_whole_read(object, read) {
            units
                .iter()
                .enumerate()
                .filter(|(_, u)| u.object == o)
                .map(|(at, u)| {
                    assert!(
                        !u.planned(),
                        "a whole-object GET of a planned object: {read:?}"
                    );
                    at
                })
                .collect()
        } else {
            let ReadRange::Range(start, end) = read.range else {
                panic!("a data GET is whole or ranged: {read:?}");
            };
            object
                .groups
                .iter()
                .enumerate()
                .filter(|(_, group)| start < group.end && group.start < end)
                .map(|(g, _)| {
                    units
                        .iter()
                        .position(|u| u.object == o && u.groups.contains(&g))
                        .unwrap_or_else(|| {
                            panic!("{read:?} reads row group {g}, which no unit owns")
                        })
                })
                .collect()
        };
        assert_eq!(owners.len(), 1, "{read:?} reads for one unit: {owners:?}");
        *fetched.entry(*owners.first().unwrap()).or_default() += 1;
    }
    fetched
}

/// One hand-driven scan of `ordered_sql(predicate, descending)` at
/// [`ROUTE_PARTITIONS`] under a bound at `t`, checked unit by unit against
/// the queue the fixture models ([`queue_at`]): the units fetched are exactly
/// those whose pair the bound does not exclude, an unplanned one with one
/// whole-object GET, and the rows emitted are [`rows_kept`]. The plan pass
/// read no object whole. Returns the run.
async fn assert_units_fetched_by_pair(
    predicate: &str,
    kept: Blocks,
    descending: bool,
    t: Option<i64>,
) -> Drained {
    let case = format!(
        "{predicate}, {}, bound {t:?}",
        if descending {
            "descending"
        } else {
            "ascending"
        }
    );
    let run = drain_under_bound(
        Fixture::build().await,
        &ordered_sql(predicate, descending),
        ROUTE_PARTITIONS,
        descending,
        t,
    )
    .await;
    let fixture = &run.fixture;
    let units = queue_at(fixture, descending, ROUTE_PARTITIONS, kept);
    let expected: BTreeSet<usize> = units
        .iter()
        .enumerate()
        .filter(|(_, u)| t.is_none_or(|t| !excluded(descending, t, u.pair)))
        .map(|(at, _)| at)
        .collect();
    let fetched = fetched_units(fixture, &units, &run.reads);
    assert_eq!(
        fetched.keys().copied().collect::<BTreeSet<usize>>(),
        expected,
        "{case}: the units fetched are those whose pair the bound does not exclude\n{units:?}\n{:?}",
        run.reads
    );
    for (&at, &gets) in &fetched {
        assert!(
            units[at].planned() || gets == 1,
            "{case}: an unplanned unit is read whole once, not {gets} times: {:?}",
            units[at]
        );
    }
    let unplanned_fetched = expected.iter().filter(|&&at| !units[at].planned()).count();
    assert_eq!(
        (
            metric(&run.scan, "segments_unplanned"),
            metric(&run.scan, "segments_skipped_by_threshold"),
        ),
        (unplanned_fetched, units.len() - expected.len()),
        "{case}: unplanned units opened, and units never opened"
    );
    assert_eq!(
        run.emitted,
        rows_kept(fixture, kept, descending, t),
        "{case}: the rows the scan emits"
    );
    assert_eq!(
        plan_whole_reads(fixture, &run.scan),
        (0, 0, 0),
        "{case}: the plan pass reads no object whole"
    );
    let scan = run
        .scan
        .downcast_ref::<LogsScanExec>()
        .expect("a logs scan");
    assert_eq!(scan.rows_consumed(), TOTAL_ROWS, "{case}");
    run
}

/// The bounds at which a unit of `units` changes sides: each pair's tested
/// end, which the bound touches and does not exclude, and the value one past
/// it, which excludes the unit.
fn deciding_bounds(units: &[Unit], descending: bool) -> BTreeSet<i64> {
    units
        .iter()
        .flat_map(|u| {
            if descending {
                [u.pair.1, u.pair.1 + 1]
            } else {
                [u.pair.0, u.pair.0 - 1]
            }
        })
        .collect()
}

/// ADR-5173 decision 1, task T2: on the threshold route an object at or
/// under the plan bound is one unplanned unit at every partition count. The
/// fixture holds eight such objects and the scans here have twelve
/// partitions, so the partition-count rule alone would plan all eight.
///
/// End to end through `ravel_sql::build_session`, every statement of
/// [`oracle_statements`] that confirms its threshold runs through
/// [`assert_matches_oracle`] at twelve partitions. The plan pass reads no
/// object whole (`plan_full_reads` and the plan entry's `wholeObjectWireBytes`
/// are 0), and under a read cache that admits nothing the store sees one
/// whole-object GET for each such object the answer's bound does not
/// exclude, at most one for any other, and as many in total as
/// `segments_unplanned` counts. With fewer than `k` matching rows that is
/// all eight.
///
/// Which objects a twelve-partition scan excludes depends on how its
/// partitions interleave, so the exact cases are driven by hand
/// ([`assert_units_fetched_by_pair`]): under a bound published before the
/// first take, at each value where an object's catalog span changes sides,
/// the store sees one whole-object GET for each such object the bound does
/// not exclude and none for one it does. An object whose catalog span is
/// inverted is read under a bound that excludes every other unit.
///
/// Fails against the partition-count rule left in force on the route (the
/// plan reads each of the eight whole: `plan_full_reads` is 8), and against
/// such objects planned from their tail sections and published one row group
/// at a time (each unit reads the object whole, so the store sees two or
/// three whole-object GETs of one object).
#[tokio::test]
async fn small_objects_are_one_unplanned_unit_under_a_topk() {
    for statement in oracle_statements()
        .iter()
        .filter(|s| s.name != "ASC NULLS FIRST")
    {
        let case = statement.name;
        let uncached = run_cached(
            &statement.sql(),
            ROUTE_PARTITIONS,
            true,
            statement.erasure,
            ReadCache::AdmitsNothing,
        )
        .await;
        let fixture = &uncached.fixture;
        assert_eq!(
            plan_whole_reads(fixture, &uncached.plan),
            (0, 0, 0),
            "{case}: the plan pass reads no object whole"
        );
        // No take reads a bound tighter than the `ts` of the answer's last
        // row, so an object that bound does not exclude was not excluded.
        let cut = (uncached.rows.len() == statement.limit)
            .then(|| uncached.rows.last().expect("k rows").0);
        let mut read_whole = 0;
        // The row fetch of a late-materialized statement reads data objects
        // again after the scan, so the store cannot tell the scan's reads.
        for object in sub_bound(fixture)
            .into_iter()
            .filter(|_| !statement.refetches)
        {
            let gets = whole_object_gets(fixture, &uncached.reads, object);
            let probed_away = match statement.blocks {
                Blocks::Key(uid) => {
                    object.class == Class::Medium
                        && !object
                            .blocks
                            .iter()
                            .flat_map(|b| &b.rows)
                            .any(|r| r.uid == uid)
                }
                Blocks::All => false,
            };
            let must_be_read = statement.relevant(object)
                && !probed_away
                && cut
                    .is_none_or(|t| !excluded(statement.descending(), t, (object.min, object.max)));
            let may_be_read = statement.relevant(object) && !probed_away;
            assert!(
                gets <= usize::from(may_be_read) && gets >= usize::from(must_be_read),
                "{case}: {gets} whole-object GETs of {} ({}..={}) under the bound at {cut:?}; \
                 it must be read: {must_be_read}, it may be read: {may_be_read}\n{:?}",
                object.key,
                object.min,
                object.max,
                uncached.reads
            );
            read_whole += gets;
        }
        if !statement.refetches {
            assert_eq!(
                uncached.metric("segments_unplanned"),
                read_whole,
                "{case}: each unplanned unit opened is one whole-object GET"
            );
        }
        if statement.name == "fewer than k matches" {
            assert_eq!(
                (cut, read_whole),
                (None, sub_bound(fixture).len()),
                "{case}: no bound, so every object at or under the plan bound is read"
            );
        }

        let run = assert_matches_oracle(statement, ROUTE_PARTITIONS).await;
        assert!(
            run.explain.contains("topk_threshold=ts"),
            "{case}: the threshold is confirmed:\n{}",
            run.explain
        );
        assert_eq!(
            plan_whole_reads(&run.fixture, &run.plan),
            (0, 0, 0),
            "{case}: the plan pass reads no object whole"
        );
    }

    // By hand, under a bound every take reads.
    let predicate = "has_word(body, 'line')";
    for descending in [true, false] {
        let fixture = Fixture::build().await;
        let spans: Vec<Unit> = queue_at(&fixture, descending, ROUTE_PARTITIONS, Blocks::All)
            .into_iter()
            .filter(|u| !u.planned())
            .collect();
        assert_eq!(spans.len(), sub_bound(&fixture).len());
        let mut bounds: Vec<Option<i64>> = deciding_bounds(&spans, descending)
            .into_iter()
            .map(Some)
            .collect();
        bounds.push(None);
        let (mut read, mut skipped) = (0, 0);
        for t in bounds {
            let run = assert_units_fetched_by_pair(predicate, Blocks::All, descending, t).await;
            for object in sub_bound(&run.fixture) {
                let gets = whole_object_gets(&run.fixture, &run.reads, object);
                let kept = t.is_none_or(|t| !excluded(descending, t, (object.min, object.max)));
                assert_eq!(
                    gets,
                    usize::from(kept),
                    "whole-object GETs of {} ({}..={}) under the bound at {t:?}, descending \
                     {descending}",
                    object.key,
                    object.min,
                    object.max
                );
                read += gets;
                skipped += usize::from(!kept);
            }
        }
        assert!(
            read > 0 && skipped > 0,
            "the bounds read some objects and exclude others: {read} read, {skipped} excluded"
        );
    }

    // An inverted catalog span proves nothing: under a bound that excludes
    // every unit's pair, the object that carries one is still read whole,
    // once, and nothing else is.
    for descending in [true, false] {
        let mut fixture = Fixture::build().await;
        let inverted = fixture
            .objects
            .iter()
            .position(|o| o.class == Class::Small)
            .expect("a small object");
        let segment = &mut fixture.segments[inverted];
        std::mem::swap(&mut segment.min_event_ts_ns, &mut segment.max_event_ts_ns);
        assert!(segment.min_event_ts_ns > segment.max_event_ts_ns);
        let beyond = if descending {
            LATE_NEW + 1
        } else {
            LATE_OLD - 1
        };
        let run = drain_under_bound(
            fixture,
            &ordered_sql(predicate, descending),
            ROUTE_PARTITIONS,
            descending,
            Some(beyond),
        )
        .await;
        let fixture = &run.fixture;
        let data = fixture.data_reads(&run.reads);
        assert_eq!(
            data.len(),
            1,
            "descending {descending}: one data GET: {data:?}"
        );
        assert_eq!(
            whole_object_gets(fixture, &run.reads, &fixture.objects[inverted]),
            1,
            "descending {descending}: the object with the inverted span is read whole"
        );
        assert_eq!(
            (
                metric(&run.scan, "segments_unplanned"),
                metric(&run.scan, "segments_skipped_by_threshold"),
            ),
            (
                1,
                queue_at(fixture, descending, ROUTE_PARTITIONS, Blocks::All).len() - 1
            ),
            "descending {descending}"
        );
        assert_eq!(plan_whole_reads(fixture, &run.scan), (0, 0, 0));
        assert!(
            run.emitted.is_empty(),
            "every block is beyond the bound: {:?}",
            run.emitted
        );
    }
}

/// ADR-5173 decision 2, "What is read before a threshold exists": on the
/// threshold route, with fewer objects at or under the plan bound than
/// partitions, the plan pass of a `has_word` statement and of one with a key
/// arm reads no BLOCKS byte beyond a suffix probe.
///
/// Under a bound that excludes every unit, no unit is fetched and every GET
/// of the run is the plan pass's. None is a whole-object GET and every
/// ranged one starts in its object's tail sections. A small object is never
/// read. A medium object, which is above the block-range threshold, is read
/// only under the key arm, by its KEY_IDX probe; it then stays one unplanned
/// unit unless the probe finds the key absent.
///
/// Each unit's pair is then pinned to the bounds the fixture computes
/// ([`queue_at`]), in both directions: at every value where a unit's pair
/// changes sides ([`deciding_bounds`]), the units fetched are exactly those
/// the bound does not exclude ([`assert_units_fetched_by_pair`]).
///
/// Fails against an object at or under the plan bound sent through the
/// whole-object plan read (the plan pass issues a whole-object GET), and
/// against a probed object dropped from the queue when its key is present
/// (its unit is never fetched, and its rows are missing).
#[tokio::test]
async fn a_keyed_plan_on_the_route_reads_no_blocks_byte() {
    let uid = 1;
    for (predicate, kept, names) in [
        (
            "has_word(body, 'line')",
            Blocks::All,
            ["descending", "ascending"],
        ),
        (
            "uid = 1",
            Blocks::Key(uid),
            ["KEY_IDX, descending", "KEY_IDX, ascending"],
        ),
    ] {
        let keyed = matches!(kept, Blocks::Key(_));
        for descending in [true, false] {
            let case = format!("{predicate}, descending {descending}");
            // The plan pass alone: a bound beyond every row excludes every
            // unit, so every GET the store sees is the plan pass's.
            let beyond = if descending {
                LATE_NEW + 1
            } else {
                LATE_OLD - 1
            };
            let run = drain_under_bound(
                Fixture::build().await,
                &ordered_sql(predicate, descending),
                ROUTE_PARTITIONS,
                descending,
                Some(beyond),
            )
            .await;
            let fixture = &run.fixture;
            let phase_gets = |phase: QueryPhase| {
                fixture.phases.snapshot().phase(phase).s3_requests[AccountedOp::Get.index()]
                    as usize
            };
            let mut plan_gets: BTreeMap<Class, Vec<usize>> = BTreeMap::new();
            for object in &fixture.objects {
                let reads: Vec<&Read> = run.reads.iter().filter(|r| r.key == object.key).collect();
                for read in &reads {
                    let in_tail = match read.range {
                        ReadRange::Full => false,
                        ReadRange::Range(start, _) => start >= object.blocks_end(),
                        ReadRange::Suffix(n) => n == fixture.tail_probe,
                    };
                    assert!(
                        in_tail,
                        "{case}: a plan GET of {} reads BLOCKS beyond a suffix probe: {read:?} \
                         (BLOCKS end at {}, the probe is {} bytes)",
                        object.key,
                        object.blocks_end(),
                        fixture.tail_probe
                    );
                }
                plan_gets.entry(object.class).or_default().push(reads.len());
            }
            assert_eq!(
                (
                    phase_gets(QueryPhase::Plan) + phase_gets(QueryPhase::KeyIndex),
                    phase_gets(QueryPhase::Scan),
                    metric(&run.scan, "segments_unplanned"),
                ),
                (run.reads.len(), 0, 0),
                "{case}: every GET the store saw is charged to the plan pass, and no unit is \
                 opened"
            );
            assert_eq!(
                plan_whole_reads(fixture, &run.scan),
                (0, 0, 0),
                "{case}: the plan pass reads no object whole"
            );
            // Four objects of each class, in snapshot order.
            let probes = |class: Class| plan_gets[&class].clone();
            assert_eq!(
                probes(Class::Small),
                [0, 0, 0, 0],
                "{case}: a small object is at or under the block-range threshold: no probe"
            );
            assert!(
                probes(Class::Large).iter().all(|&gets| gets >= 1),
                "{case}: a large object is planned from its tail: {plan_gets:?}"
            );
            if keyed {
                assert!(
                    probes(Class::Medium).iter().all(|&gets| gets >= 1),
                    "{case}: a medium object is above the block-range threshold and gets its \
                     KEY_IDX probe: {plan_gets:?}"
                );
                assert!(phase_gets(QueryPhase::KeyIndex) > 0, "{case}");
            } else {
                assert_eq!(
                    probes(Class::Medium),
                    [0, 0, 0, 0],
                    "{case}: no key, no probe"
                );
                assert_eq!(phase_gets(QueryPhase::KeyIndex), 0, "{case}");
            }
            // The probe drops the medium object that holds no such `uid`,
            // and the plan the large one. The small one is not probed.
            let absent = |class: Class| {
                fixture
                    .objects
                    .iter()
                    .filter(|o| {
                        o.class == class
                            && !o.blocks.iter().flat_map(|b| &b.rows).any(|r| r.uid == uid)
                    })
                    .count()
            };
            assert_eq!(
                (
                    absent(Class::Large),
                    absent(Class::Medium),
                    absent(Class::Small)
                ),
                (1, 1, 1)
            );
            assert_eq!(
                metric(&run.scan, "segments_pruned_by_key_index"),
                if keyed { 2 } else { 0 },
                "{case}"
            );

            // With no bound every unit is fetched: seven or eight unplanned
            // objects, one whole-object GET each.
            let run = assert_units_fetched_by_pair(predicate, kept, descending, None).await;
            assert_eq!(
                metric(&run.scan, "segments_unplanned"),
                if keyed { 7 } else { 8 },
                "{case}: every object at or under the plan bound the probe left is unplanned"
            );

            // Every unit's pair, an end at a time.
            let units = queue_at(&run.fixture, descending, ROUTE_PARTITIONS, kept);
            let mut bounds = deciding_bounds(&units, descending);
            bounds.insert(beyond);
            for t in bounds {
                assert_units_fetched_by_pair(predicate, kept, descending, Some(t)).await;
            }
        }

        for statement in oracle_statements()
            .iter()
            .filter(|s| names.contains(&s.name))
        {
            assert_eq!(statement.predicate, predicate);
            let run = assert_matches_oracle(statement, ROUTE_PARTITIONS).await;
            assert_eq!(
                plan_whole_reads(&run.fixture, &run.plan),
                (0, 0, 0),
                "{}: the plan pass reads no object whole",
                statement.name
            );
        }
    }
}

/// Off the threshold route the partition-count rule of ADR-2677 decision 2
/// stands: on the same fixture, a statement with no `ORDER BY`, a TopK on
/// another column, a TopK the scan does not confirm, and a TopK on `ts` with
/// no read cache each plan the eight objects at or under the plan bound when
/// the scan has twelve partitions, reading each whole in the plan pass, and
/// leave them unplanned when it has one.
///
/// Fails against a rule keyed on the read cache alone (the first three leave
/// the eight unplanned at twelve partitions: `plan_full_reads` is 0), and
/// against one keyed on the TopK alone (the fourth does).
#[tokio::test]
async fn without_a_topk_the_count_rule_stands() {
    let unconfirmed = oracle_statements()
        .into_iter()
        .find(|s| s.name == "ASC NULLS FIRST")
        .expect("the unconfirmed TopK");
    let statements = [
        Statement {
            // Twelve units, one GET each.
            ..Statement::new(
                "no ORDER BY",
                "",
                TOTAL_ROWS + 1,
                Skips::Nothing { scan_gets: 12 },
            )
        },
        Statement {
            total_order: true,
            ..Statement::new(
                "a TopK on another column",
                "body",
                12,
                Skips::Nothing { scan_gets: 12 },
            )
        },
        unconfirmed,
        Statement {
            total_order: true,
            read_cache: false,
            // Without a read cache every object is one unit on its catalog
            // span. The large object that holds the late row and the newest
            // object, a medium one, are read, one GET each; their rows fill
            // the heap and every other unit is excluded, the other three
            // large objects' 27 blocks among them.
            ..Statement::new(
                "a TopK on ts with no read cache",
                "ts DESC, body",
                12,
                skips(27, 2),
            )
        },
    ];
    let mut unpinned: Vec<String> = Vec::new();
    for statement in &statements {
        let case = statement.name;
        // One partition: eight such objects fill it, so they are unplanned.
        let run = assert_matches_oracle(statement, 1).await;
        let measured = (
            run.metric("blocks_skipped_before_fetch"),
            run.gets(QueryPhase::Scan),
        );
        if measured != statement.skips.at_one_partition() {
            unpinned.push(format!(
                "{case}: (blocks skipped before fetch, scan-phase GETs) is {measured:?}, pinned \
                 {:?}",
                statement.skips.at_one_partition()
            ));
        }
        assert_eq!(
            plan_whole_reads(&run.fixture, &run.plan),
            (0, 0, 0),
            "{case}: at one partition the plan reads no object whole"
        );

        // Twelve partitions: fewer such objects than partitions, so the plan
        // pass plans each and reads it whole.
        let run = assert_matches_oracle(statement, ROUTE_PARTITIONS).await;
        let confirmed = run.explain.contains("topk_threshold=ts");
        assert_eq!(
            confirmed,
            statement.name == "a TopK on ts with no read cache",
            "{case}:\n{}",
            run.explain
        );
        assert_eq!(
            plan_whole_reads(&run.fixture, &run.plan),
            count_rule_plan_reads(&run.fixture),
            "{case}: the plan pass reads each object at or under the plan bound whole"
        );
        assert_eq!(
            run.metric("segments_unplanned"),
            0,
            "{case}: no object is left unplanned"
        );
    }
    assert!(
        unpinned.is_empty(),
        "figures at one partition that are not the pinned ones:\n{}",
        unpinned.join("\n")
    );
}

// ---- the fast path's refusal (ADR-5173 task T3) ------------------------------

/// The statement shapes the whole-segment fast path takes when no TopK
/// moves them, as `(name, predicate)`: no predicate; a body `LIKE` and a
/// body regex, each pushed as a `BodyMatch` arm, which the plan pass strips,
/// so their plan is the directory-only one; and a `LIKE` on a declared `Str`
/// column, pushed as a `Contains` arm, which the plan decides from the skip
/// index. Every fixture row matches each of them.
const MOVED_SHAPES: [(&str, &str); 4] = [
    ("no predicate", ""),
    ("a body LIKE", "body LIKE '%line%'"),
    ("a body regex", "regexp_like(body, '^line ')"),
    ("a LIKE on a declared column", "c00 LIKE '%line%'"),
];

/// The most of `objects` whose spans hold one common offset.
fn depth_of(objects: &[&ObjectModel]) -> usize {
    objects
        .iter()
        .flat_map(|o| [o.min, o.max])
        .map(|t| objects.iter().filter(|o| o.min <= t && t <= o.max).count())
        .max()
        .unwrap_or(0)
}

/// The keys of `reads`, in order, each of which must read its object whole.
fn whole_reads(fixture: &Fixture, reads: &[Read]) -> Vec<String> {
    reads
        .iter()
        .map(|read| {
            assert!(
                is_whole_read(fixture.object(&read.key), read),
                "a read that is not of a whole object: {read:?}"
            );
            read.key.clone()
        })
        .collect()
}

/// The objects a one-partition scan on the whole-segment fast path opens
/// under `ORDER BY ts [DESC] LIMIT k` when every row matches, in order: the
/// objects in the visit order of the confirmed TopK (descending maximum, or
/// ascending minimum, ties by snapshot index), less each one whose catalog
/// span the bound excludes when its turn comes. The bound is the `ts` of the
/// `k`-th best row of the objects opened so far, once they hold `k` rows.
fn fast_path_opens(fixture: &Fixture, descending: bool, k: usize) -> Vec<String> {
    let mut order: Vec<usize> = (0..fixture.objects.len()).collect();
    if descending {
        order.sort_by_key(|&o| (std::cmp::Reverse(fixture.objects[o].max), o));
    } else {
        order.sort_by_key(|&o| (fixture.objects[o].min, o));
    }
    let mut seen: Vec<i64> = Vec::new();
    let mut opened = Vec::new();
    for o in order {
        let object = &fixture.objects[o];
        if seen.len() >= k {
            seen.sort_unstable();
            let t = if descending {
                seen[seen.len() - k]
            } else {
                seen[k - 1]
            };
            if excluded(descending, t, (object.min, object.max)) {
                continue;
            }
        }
        seen.extend(object.blocks.iter().flat_map(|b| &b.rows).map(|r| r.ts));
        opened.push(object.key.clone());
    }
    opened
}

/// The text of `EXPLAIN ANALYZE sql` on `ctx`.
async fn explain_analyze(ctx: &SessionContext, sql: &str) -> String {
    let batches = ctx
        .sql(&format!("EXPLAIN ANALYZE {sql}"))
        .await
        .expect("explain analyze plans")
        .collect()
        .await
        .expect("explain analyze runs");
    pretty_format_batches(&batches).expect("render").to_string()
}

/// ADR-5173 decision 2, task T3: the whole-segment fast path refuses a scan
/// under a confirmed `ts` TopK with a read cache when the plan pass plans one
/// of its objects and more of their catalog spans than it has partitions
/// share an instant. The statement then runs the planned route, where a take
/// tests each unit on its own pair.
///
/// The fixture of the file header: five of its twelve spans share an
/// instant, three of them of objects above the plan bound, so at one and at
/// two partitions the three conditions hold. For a statement with no
/// predicate, one with a body `LIKE`, one with a body regex and one with a
/// `LIKE` on a declared column:
///
/// - end to end through `ravel_sql::build_session`, the scan records
///   `fast_path_rejected_topk_threshold` once per partition and no other
///   reason, its explain line carries the overlap depth, and it returns the
///   rows of the same statement run with the TopK's filter not pushed, which
///   takes the fast path ([`assert_matches_oracle`]);
/// - driven by hand at one partition, under a bound published through the
///   sort's own filter, the data GETs after the publish are exactly the runs
///   of the units whose pair the bound does not exclude, in queue order
///   ([`assert_excluded_units_are_never_fetched`], as task T1 asserts them
///   for a statement that was planned before this task).
///
/// A statement another reason already refuses keeps reporting that reason:
/// a partial window, a `has_word` predicate and a pending erasure, each over
/// the same objects at one partition, where the three conditions hold too.
/// The fourth reason, fewer relevant objects than partitions, cannot hold
/// with them: the overlap depth is at most the count of relevant objects.
///
/// Fails against a refusal tested ahead of the four existing reasons (the
/// partial window reports `fast_path_rejected_topk_threshold`), and against a
/// refusal that never fires (the counter is 0, and a planned object is read
/// whole where the list holds a row group's run).
#[tokio::test]
async fn overlapping_spans_refuse_the_fast_path_under_a_topk() {
    let (depth, planned_depth) = {
        let fixture = Fixture::build().await;
        let all: Vec<&ObjectModel> = fixture.objects.iter().collect();
        let planned: Vec<&ObjectModel> =
            all.iter().copied().filter(|o| fixture.planned(o)).collect();
        assert_eq!(depth_of(&all), model_depth(&fixture, None));
        (depth_of(&all), depth_of(&planned))
    };
    assert_eq!(
        (depth, planned_depth),
        (5, 3),
        "spans that share an instant: of all twelve objects, and of the four above the plan \
         bound"
    );

    for (name, predicate) in MOVED_SHAPES {
        // The exact scan-phase GET list under a hand-published bound.
        for descending in [true, false] {
            assert_excluded_units_are_never_fetched(predicate, descending, false).await;
        }

        for partitions in [1, 2] {
            assert!(planned_depth > partitions);
            let statement = Statement {
                predicate: predicate.to_string(),
                ..Statement::new(name, "ts DESC", 12, skips(34, 2))
            };
            let sql = statement.sql();
            // What the moved run is compared with: without the TopK's filter
            // the same statement takes the fast path.
            let unpushed = run_cached(&sql, partitions, false, false, ReadCache::Admits).await;
            assert_eq!(
                (
                    rejections(&unpushed.plan),
                    unpushed.metric("fast_path_whole_object_segments")
                        + unpushed.metric("fast_path_ranged_segments"),
                    explained_depth(&unpushed.explain),
                ),
                (BTreeMap::new(), OBJECTS, None),
                "{name} at {partitions}: with no threshold the statement takes the fast path \
                 and shows no depth\n{}",
                unpushed.explain
            );

            let run = assert_matches_oracle(&statement, partitions).await;
            assert_eq!(
                rejections(&run.plan),
                BTreeMap::from([(REJECTED_TOPK, partitions)]),
                "{name} at {partitions}: one refusal per partition, for this reason alone\n{}",
                run.explain
            );
            assert_eq!(
                explained_depth(&run.explain),
                Some(depth),
                "{name} at {partitions}: {}",
                run.explain
            );
            assert_eq!(
                (
                    run.metric("fast_path_whole_object_segments"),
                    run.metric("fast_path_ranged_segments"),
                    plan_whole_reads(&run.fixture, &run.plan),
                ),
                (0, 0, (0, 0, 0)),
                "{name} at {partitions}: no fast-path open, and the plan reads no object whole"
            );
            if partitions == 1 {
                // The figures of "descending" in `oracle_statements`: the
                // same units, taken in the same order under the same bounds.
                assert_eq!(
                    (
                        run.metric("blocks_skipped_before_fetch"),
                        run.gets(QueryPhase::Scan),
                    ),
                    statement.skips.at_one_partition(),
                    "{name}: (blocks skipped before fetch, scan-phase GETs)"
                );
            }
        }
    }

    // The surface a reader is sent to: `EXPLAIN ANALYZE` prints the counter
    // and the depth on the scan's line.
    {
        let fixture = Fixture::build().await;
        let ctx = session(fixture.provider(false), 2, true);
        let text =
            explain_analyze(&ctx, "SELECT ts, body FROM logs ORDER BY ts DESC LIMIT 12").await;
        let line = text
            .lines()
            .find(|l| l.contains("LogsScanExec"))
            .unwrap_or_else(|| panic!("a scan line:\n{text}"));
        assert!(
            line.contains("topk_threshold=ts DESC, overlap_depth=5")
                && line.contains("fast_path_rejected_topk_threshold=2"),
            "{text}"
        );
    }

    // A statement an earlier reason refuses reports that reason, though the
    // three conditions hold for it too.
    let window = (95, 150);
    let windowed = format!(
        "ts >= {} AND ts <= {}",
        ts_literal(window.0),
        ts_literal(window.1)
    );
    for (reason, predicate, erasure, window) in [
        (
            "fast_path_rejected_segment_not_contained",
            windowed.as_str(),
            false,
            Some(window),
        ),
        ("fast_path_rejected_block_predicate", HAS_WORD, false, None),
        ("fast_path_rejected_pending_erasure", "", true, None),
    ] {
        let sql = ordered_sql(predicate, true);
        let run = run_cached(&sql, 1, true, erasure, ReadCache::Admits).await;
        let relevant: Vec<&ObjectModel> = run
            .fixture
            .objects
            .iter()
            .filter(|o| window.is_none_or(|(lo, hi)| o.min <= hi && lo <= o.max))
            .collect();
        assert!(
            relevant.iter().any(|o| run.fixture.planned(o)) && depth_of(&relevant) > 1,
            "{reason}: an object is planned and more spans than partitions share an instant"
        );
        assert_eq!(
            explained_depth(&run.explain),
            Some(model_depth(&run.fixture, window)),
            "{reason}: the depth is counted over the objects relevant to the window\n{}",
            run.explain
        );
        assert_eq!(
            rejections(&run.plan),
            BTreeMap::from([(reason, 1)]),
            "{sql}\n{}",
            run.explain
        );
    }
}

/// A table whose scan is a [`LogsScanExec`] over every segment of a
/// fixture's snapshot under a fixed `ts` window. `LogsTableProvider` drops
/// the segments outside a statement's window before it builds its scan, so
/// through it no scan holds one; other callers build a scan over a segment
/// list they did not prune.
struct WholeSnapshotTable {
    fetcher: LogSegmentFetcher,
    segments: Vec<SegmentRef>,
    partitions: usize,
    /// Inclusive, in nanoseconds.
    window: (i64, i64),
    phases: PhaseAccounting,
    schema: SchemaRef,
}

impl std::fmt::Debug for WholeSnapshotTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WholeSnapshotTable")
            .field("segments", &self.segments.len())
            .field("window", &self.window)
            .finish()
    }
}

#[async_trait]
impl TableProvider for WholeSnapshotTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(LogsScanExec::new(
            TenantHash(TENANT),
            self.fetcher.clone(),
            &self.segments,
            self.partitions,
            self.window.0,
            self.window.1,
            Arc::new(Vec::new()),
            Arc::new(Vec::new()),
            Arc::new(Vec::new()),
            projection,
            self.phases.clone(),
            Arc::clone(&self.schema),
            Arc::new(declared_columns()),
        )?))
    }
}

/// ADR-5173 decision 2, task T3: a `ts` TopK whose catalog spans separate its
/// objects keeps the whole-segment fast path, its visit order and its
/// segment-span skip, and pays no plan read.
///
/// [`Layout::Disjoint`] at four partitions: 64 objects above the plan bound
/// with pairwise disjoint spans inside the statement's window, and 8 objects
/// outside it whose spans all overlap one another. `ORDER BY ts DESC, body
/// LIMIT 5` with no predicate but the window: the newest object alone holds
/// the five rows. The scan issues no plan-phase GET, touches at most 8
/// objects (two per partition, decision 2's predicted band at this size),
/// records no refusal, and shows an overlap depth of 1 on its explain line.
///
/// The statement runs twice. Through `LogsTableProvider`, which drops the 8
/// objects outside the window before it builds the scan, and through
/// [`assert_matches_oracle`]. Then over a scan that holds all 72 segments
/// under the same window ([`WholeSnapshotTable`]), which is where a depth
/// counted over the whole segment list differs from one counted over the
/// relevant segments.
///
/// Fails against a refusal for every confirmed TopK with a read cache (the
/// plan pass probes all 64 objects), and against a depth counted over every
/// segment the scan holds (the second run shows a depth of 8, is refused and
/// probes all 64).
#[tokio::test]
async fn time_disjoint_objects_keep_the_fast_path() {
    const PARTITIONS: usize = 4;
    const K: usize = 5;
    let setup = Setup {
        layout: Layout::Disjoint,
        ..Setup::default()
    };
    let window = DISJOINT_WINDOW;
    let statement = Statement {
        predicate: format!(
            "ts >= {} AND ts <= {}",
            ts_literal(window.0),
            ts_literal(window.1)
        ),
        window: Some(window),
        total_order: true,
        setup,
        // Not read: a statement's figures are pinned at one partition.
        ..Statement::new("time-disjoint objects", "ts DESC, body", K, skips(0, 0))
    };

    // What the fixture holds, from the model.
    let inside = |fixture: &Fixture| -> BTreeSet<String> {
        fixture
            .objects
            .iter()
            .filter(|o| statement.relevant(o))
            .map(|o| o.key.clone())
            .collect()
    };
    {
        let fixture = Fixture::build_with(setup).await;
        let relevant: Vec<&ObjectModel> = fixture
            .objects
            .iter()
            .filter(|o| statement.relevant(o))
            .collect();
        let outside: Vec<&ObjectModel> = fixture
            .objects
            .iter()
            .filter(|o| !statement.relevant(o))
            .collect();
        assert_eq!(
            (relevant.len(), outside.len()),
            (DISJOINT_INSIDE, DISJOINT_OUTSIDE)
        );
        assert!(
            relevant
                .iter()
                .all(|o| fixture.planned(o) && window.0 <= o.min && o.max <= window.1),
            "every object in the window is above the plan bound and whole inside it"
        );
        assert_eq!(
            (
                depth_of(&relevant),
                depth_of(&outside),
                model_depth(&fixture, Some(window)),
                model_depth(&fixture, None),
            ),
            (1, DISJOINT_OUTSIDE, 1, DISJOINT_OUTSIDE),
            "disjoint inside the window; the 8 outside all overlap"
        );
        const { assert!(DISJOINT_OUTSIDE > PARTITIONS) };
        let newest = relevant.iter().max_by_key(|o| o.max).expect("an object");
        let rows: usize = newest.blocks.iter().map(|b| b.rows.len()).sum();
        let next_newest = relevant
            .iter()
            .filter(|o| o.key != newest.key)
            .map(|o| o.max)
            .max()
            .expect("another object");
        assert!(
            rows >= K && next_newest < newest.min,
            "the newest object alone holds the k rows"
        );
    }

    // Through the provider.
    let run = assert_matches_oracle(&statement, PARTITIONS).await;
    let touched: BTreeSet<String> = run.reads.iter().map(|r| r.key.clone()).collect();
    assert_eq!(
        (
            run.gets(QueryPhase::Plan) + run.gets(QueryPhase::KeyIndex),
            run.metric(REJECTED_TOPK),
            rejections(&run.plan),
            explained_depth(&run.explain),
        ),
        (0, 0, BTreeMap::new(), Some(1)),
        "no plan-phase GET, no refusal, and an overlap depth of 1\n{}",
        run.explain
    );
    assert!(
        !touched.is_empty()
            && touched.len() <= 2 * PARTITIONS
            && touched.is_subset(&inside(&run.fixture)),
        "at most 8 objects touched, each inside the window: {touched:?}"
    );
    assert_eq!(
        run.metric("fast_path_whole_object_segments") + run.metric("fast_path_ranged_segments"),
        touched.len(),
        "every object touched was opened on the fast path"
    );

    // Over a scan that holds every segment of the snapshot.
    let fixture = Fixture::build_with(setup).await;
    let ctx = session(fixture.provider(false), PARTITIONS, true);
    let table = WholeSnapshotTable {
        fetcher: fixture.fetcher(),
        segments: fixture.segments.clone(),
        partitions: PARTITIONS,
        window: (TS_BASE + window.0, TS_BASE + window.1),
        phases: fixture.phases.clone(),
        schema: logs_schema_with_declared(&declared_columns()),
    };
    ctx.register_table("whole_snapshot", Arc::new(table))
        .expect("the table registers");
    let sql = format!("SELECT ts, body FROM whole_snapshot ORDER BY ts DESC, body LIMIT {K}");
    let plan = ctx
        .sql(&sql)
        .await
        .expect("statement plans")
        .create_physical_plan()
        .await
        .expect("physical plan");
    let batches = collect(Arc::clone(&plan), ctx.task_ctx())
        .await
        .expect("statement runs");
    let explain = displayable(plan.as_ref()).indent(false).to_string();
    let mut nodes = Vec::new();
    scans(&plan, &mut nodes);
    assert_eq!(nodes.len(), 1, "{explain}");
    let scan = nodes[0]
        .downcast_ref::<LogsScanExec>()
        .expect("a logs scan");
    assert!(explain.contains("topk_threshold=ts DESC"), "{explain}");
    assert_eq!(
        rendered_rows(&batches),
        run.rows,
        "the rows of the statement run through the provider"
    );
    let plan_gets = |phase: QueryPhase| {
        fixture.phases.snapshot().phase(phase).s3_requests[AccountedOp::Get.index()] as usize
    };
    let touched: BTreeSet<String> = fixture
        .store
        .reads()
        .iter()
        .map(|r| r.key.clone())
        .collect();
    assert_eq!(
        (
            plan_gets(QueryPhase::Plan) + plan_gets(QueryPhase::KeyIndex),
            rejections(&plan),
            explained_depth(&explain),
        ),
        (0, BTreeMap::new(), Some(1)),
        "over the whole snapshot: no plan-phase GET, no refusal, and a depth of 1, counted \
         over the 64 segments relevant to the window\n{explain}"
    );
    assert!(
        !touched.is_empty()
            && touched.len() <= 2 * PARTITIONS
            && touched.is_subset(&inside(&fixture)),
        "over the whole snapshot: at most 8 objects touched, each inside the window: \
         {touched:?}"
    );
    assert_eq!(
        scan.rows_consumed(),
        fixture
            .objects
            .iter()
            .map(|o| o.blocks.iter().map(|b| b.rows.len()).sum::<usize>())
            .sum::<usize>(),
        "the rows of the 8 segments outside the window are counted once"
    );
}

/// ADR-5173 decision 2, "What is read before a threshold exists": the plan of
/// a statement task T3 moves off the fast path reads no BLOCKS byte beyond a
/// suffix probe, on each plan branch.
///
/// [`Layout::Stacked`] at four partitions: eight spans share an instant, six
/// of them of objects above the plan bound, and two objects are at or under
/// it, fewer than the partitions. The four shapes of [`MOVED_SHAPES`] are
/// moved (the scan records `fast_path_rejected_topk_threshold` in every
/// partition): no predicate, the body `LIKE` and the body regex plan from the
/// directories alone, once the plan's query has dropped the `BodyMatch` arm,
/// and the `LIKE` on a declared column is decided from the skip index. A
/// `has_word` statement, which was planned before this task, takes the keyed
/// tail branch.
///
/// Under a bound that excludes every unit, every GET of the run is the plan
/// pass's: one suffix probe of the pinned length for each object above the
/// plan bound and nothing for the two under it. No GET reads an object whole
/// and none starts in BLOCKS, and the plan entry's `wholeObjectWireBytes` is
/// 0. Each statement then runs end to end through [`assert_matches_oracle`].
///
/// Fails against a `BodyMatch` arm left in the plan's query (the body `LIKE`
/// and the body regex read every object above the plan bound whole in the
/// plan), and against the partition-count rule left in force on the route,
/// as before task T2 (the plan reads the two small objects whole).
#[tokio::test]
async fn a_moved_statement_plans_from_its_tail_on_every_branch() {
    let setup = Setup {
        layout: Layout::Stacked,
        ..Setup::default()
    };
    let shapes = MOVED_SHAPES
        .into_iter()
        .map(|(name, predicate)| (name, predicate, REJECTED_TOPK))
        .chain([("has_word", HAS_WORD, "fast_path_rejected_block_predicate")]);
    for (name, predicate, reason) in shapes {
        for descending in [true, false] {
            let case = format!("{name}, descending {descending}");
            let fixture = Fixture::build_with(setup).await;
            let all: Vec<&ObjectModel> = fixture.objects.iter().collect();
            let planned = all.iter().filter(|o| fixture.planned(o)).count();
            assert_eq!(
                (all.len() - planned, planned, depth_of(&all)),
                (2, 6, 8),
                "{case}: fewer objects at or under the plan bound than partitions, and more \
                 spans sharing an instant"
            );
            assert!(
                all.len() - planned < STACKED_PARTITIONS && STACKED_PARTITIONS < depth_of(&all)
            );
            let beyond = if descending {
                all.iter().map(|o| o.max).max().unwrap() + 1
            } else {
                all.iter().map(|o| o.min).min().unwrap() - 1
            };
            let run = drain_under_bound(
                fixture,
                &ordered_sql(predicate, descending),
                STACKED_PARTITIONS,
                descending,
                Some(beyond),
            )
            .await;
            let fixture = &run.fixture;
            assert_eq!(
                rejections(&run.scan),
                BTreeMap::from([(reason, STACKED_PARTITIONS)]),
                "{case}: the reason each partition left the fast path for"
            );
            let phase_gets = |phase: QueryPhase| {
                fixture.phases.snapshot().phase(phase).s3_requests[AccountedOp::Get.index()]
                    as usize
            };
            let mut plan_reads: BTreeMap<Class, Vec<Vec<ReadRange>>> = BTreeMap::new();
            for object in &fixture.objects {
                let reads: Vec<ReadRange> = run
                    .reads
                    .iter()
                    .filter(|r| r.key == object.key)
                    .map(|r| r.range)
                    .collect();
                for &range in &reads {
                    let in_tail = match range {
                        ReadRange::Full => false,
                        ReadRange::Range(start, _) => start >= object.blocks_end(),
                        ReadRange::Suffix(n) => n == fixture.tail_probe,
                    };
                    assert!(
                        in_tail,
                        "{case}: a plan GET of {} reads BLOCKS beyond a suffix probe: {range:?} \
                         (BLOCKS end at {}, the probe is {} bytes)",
                        object.key,
                        object.blocks_end(),
                        fixture.tail_probe
                    );
                }
                plan_reads.entry(object.class).or_default().push(reads);
            }
            assert_eq!(
                (
                    phase_gets(QueryPhase::Plan) + phase_gets(QueryPhase::KeyIndex),
                    phase_gets(QueryPhase::Scan),
                    metric(&run.scan, "segments_unplanned"),
                ),
                (run.reads.len(), 0, 0),
                "{case}: every GET the store saw is charged to the plan pass, and no unit is \
                 opened"
            );
            assert_eq!(
                plan_whole_reads(fixture, &run.scan),
                (0, 0, 0),
                "{case}: the plan pass reads no object whole"
            );
            let probe = vec![ReadRange::Suffix(fixture.tail_probe)];
            assert_eq!(
                plan_reads,
                BTreeMap::from([
                    (Class::Large, vec![probe; 6]),
                    (Class::Small, vec![Vec::new(); 2]),
                ]),
                "{case}: one suffix probe per object above the plan bound, and no read of an \
                 object at or under it"
            );
            assert!(run.emitted.is_empty(), "{case}: {:?}", run.emitted);
        }

        let statement = Statement {
            predicate: predicate.to_string(),
            total_order: true,
            setup,
            // Not read: a statement's figures are pinned at one partition.
            ..Statement::new(name, "ts DESC, body", 12, skips(0, 0))
        };
        let run = assert_matches_oracle(&statement, STACKED_PARTITIONS).await;
        assert_eq!(
            (
                rejections(&run.plan),
                plan_whole_reads(&run.fixture, &run.plan),
            ),
            (BTreeMap::from([(reason, STACKED_PARTITIONS)]), (0, 0, 0)),
            "{name}: the route, and a plan pass that reads no object whole\n{}",
            run.explain
        );
    }
}

/// ADR-5173 decision 2, second condition: with no object for the plan pass to
/// plan, a `ts` TopK keeps the whole-segment fast path, though it has a read
/// cache and more of its spans than partitions share an instant.
///
/// The fixture of the file header with the plan bound at the largest object's
/// size, and again with the bounds the `request-minimal` policy resolves.
/// For each shape of [`MOVED_SHAPES`], in both directions, at one partition:
/// the scan records no refusal, opens no unplanned unit, issues no plan-phase
/// GET, and the store sees exactly the fast path's reads, one whole-object GET
/// per object in the TopK's visit order less the objects whose span the bound
/// excludes ([`fast_path_opens`]). The same statement over a fetcher with no
/// read cache, which is off the threshold route, issues the same list. At two
/// partitions the oracle's checks apply.
///
/// Fails against a refusal that does not test `plans_segment`: the scan
/// records `fast_path_rejected_topk_threshold`, and opens every object as an
/// unplanned unit of the planned route. The GET list alone does not tell the
/// two apart at one partition, since that route's queue of unplanned objects
/// is in the same order under the same span test.
#[tokio::test]
async fn the_fast_path_stays_when_nothing_is_planned() {
    const K: usize = 12;
    for bounds in [Bounds::NothingPlanned, Bounds::RequestMinimal] {
        let setup = Setup {
            bounds,
            ..Setup::default()
        };
        for (name, predicate) in MOVED_SHAPES {
            for descending in [true, false] {
                let case = format!("{bounds:?}, {name}, descending {descending}");
                let statement = Statement {
                    predicate: predicate.to_string(),
                    total_order: true,
                    setup,
                    // Not read: the figures asserted here are the GET lists.
                    ..Statement::new(
                        name,
                        if descending {
                            "ts DESC, body"
                        } else {
                            "ts, body"
                        },
                        K,
                        skips(0, 0),
                    )
                };
                let run = assert_matches_oracle(&statement, 1).await;
                let fixture = &run.fixture;
                let depth = model_depth(fixture, None);
                assert!(
                    depth > 2,
                    "{case}: more spans than partitions share an instant"
                );
                assert_eq!(
                    explained_depth(&run.explain),
                    Some(depth),
                    "{case}: on the threshold route\n{}",
                    run.explain
                );
                let opened = fast_path_opens(fixture, descending, K);
                assert!(
                    opened.len() < fixture.objects.len(),
                    "{case}: the span skip excludes an object"
                );
                assert_eq!(
                    whole_reads(fixture, &run.reads),
                    opened,
                    "{case}: the fast path's GET list"
                );
                assert_eq!(
                    (
                        rejections(&run.plan),
                        run.metric("fast_path_whole_object_segments"),
                        run.metric("fast_path_ranged_segments"),
                        run.metric("segments_unplanned"),
                        run.gets(QueryPhase::Plan) + run.gets(QueryPhase::KeyIndex),
                        run.gets(QueryPhase::Scan),
                    ),
                    (BTreeMap::new(), opened.len(), 0, 0, 0, opened.len()),
                    "{case}: no refusal, every open a fast-path one, no plan-phase GET\n{}",
                    run.explain
                );

                // The same statement off the threshold route.
                let uncached =
                    run_setup(setup, &statement.sql(), 1, true, false, ReadCache::Absent).await;
                assert_eq!(
                    (
                        explained_depth(&uncached.explain),
                        rejections(&uncached.plan),
                        whole_reads(&uncached.fixture, &uncached.reads),
                    ),
                    (None, BTreeMap::new(), opened),
                    "{case}: with no read cache the fast path issues the same GET list\n{}",
                    uncached.explain
                );

                let run = assert_matches_oracle(&statement, 2).await;
                assert_eq!(
                    (
                        rejections(&run.plan),
                        run.metric("segments_unplanned"),
                        run.gets(QueryPhase::Plan) + run.gets(QueryPhase::KeyIndex),
                    ),
                    (BTreeMap::new(), 0, 0),
                    "{case} at 2 partitions\n{}",
                    run.explain
                );
            }
        }
    }
}

// ---- the TopK's filter -----------------------------------------------------

/// A one-partition source that hands its batches over one per poll and calls
/// `observe` with the rows already handed over before each.
struct HandFed {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    observe: Arc<dyn Fn(usize) + Send + Sync>,
}

impl std::fmt::Debug for HandFed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HandFed").finish_non_exhaustive()
    }
}

impl PartitionStream for HandFed {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let observe = Arc::clone(&self.observe);
        let mut fed = 0usize;
        let stream = futures::stream::iter(self.batches.clone()).map(move |batch| {
            observe(fed);
            fed += batch.num_rows();
            Ok(batch)
        });
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            stream,
        ))
    }
}

/// Sixty rows in batches of five. `ts` offsets repeat, so the heap's worst
/// row often ties with rows inside and outside it.
fn fed_rows() -> Vec<(i64, String)> {
    (0..60i64)
        .map(|i| ((i * 37) % 23, format!("b{i:02}")))
        .collect()
}

/// One read of the sort's filter: `(rows fed so far, the bound)`.
type BoundRead = (usize, Option<TsBound>);

/// What a scan would read from the filter of DataFusion's own
/// `SortExec` with a fetch, before each batch the sort pulls and once it has
/// finished.
async fn observe_sort(
    options: SortOptions,
    second_key: bool,
    fetch: usize,
    // What the scan knows of the sort: `None` reads the filter unconfirmed.
    confirmed_as: Option<SortOptions>,
    ts_nullable: bool,
) -> Vec<BoundRead> {
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Timestamp(TimeUnit::Nanosecond, None), false),
        Field::new("body", DataType::Utf8, false),
    ]));
    let rows = fed_rows();
    let batches: Vec<RecordBatch> = rows
        .chunks(5)
        .map(|chunk| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(TimestampNanosecondArray::from(
                        chunk.iter().map(|(ts, _)| TS_BASE + ts).collect::<Vec<_>>(),
                    )),
                    Arc::new(StringArray::from(
                        chunk.iter().map(|(_, b)| b.as_str()).collect::<Vec<_>>(),
                    )),
                ],
            )
            .expect("batch")
        })
        .collect();
    let filter: Arc<OnceLock<Arc<DynamicFilterPhysicalExpr>>> = Arc::new(OnceLock::new());
    let log: Arc<Mutex<Vec<BoundRead>>> = Arc::new(Mutex::new(Vec::new()));
    let observe = {
        let (filter, log) = (Arc::clone(&filter), Arc::clone(&log));
        move |fed: usize| {
            let filter = filter
                .get()
                .expect("the sort's filter is known before it runs");
            let bound = topk_filter_bound(filter, confirmed_as, ts_nullable);
            log.lock().unwrap().push((fed, bound));
        }
    };
    let source = HandFed {
        schema: Arc::clone(&schema),
        batches,
        observe: Arc::new(observe.clone()),
    };
    let input: Arc<dyn ExecutionPlan> = Arc::new(
        StreamingTableExec::try_new(
            Arc::clone(&schema),
            vec![Arc::new(source) as Arc<dyn PartitionStream>],
            None,
            Vec::<LexOrdering>::new(),
            false,
            None,
        )
        .expect("source"),
    );
    let mut keys = vec![PhysicalSortExpr::new(
        col("ts", &schema).expect("ts"),
        options,
    )];
    if second_key {
        keys.push(PhysicalSortExpr::new(
            col("body", &schema).expect("body"),
            SortOptions {
                descending: false,
                nulls_first: false,
            },
        ));
    }
    let sort =
        SortExec::new(LexOrdering::new(keys).expect("sort keys"), input).with_fetch(Some(fetch));
    let produced = sort.dynamic_expressions_produced();
    assert_eq!(
        produced.len(),
        1,
        "a sort with a fetch publishes one filter"
    );
    let produced: Arc<dyn PhysicalExpr> = Arc::clone(&produced[0]);
    let dynamic = Arc::downcast::<DynamicFilterPhysicalExpr>(produced)
        .unwrap_or_else(|_| panic!("the sort's filter is a DynamicFilterPhysicalExpr"));
    assert!(filter.set(dynamic).is_ok());
    let sort: Arc<dyn ExecutionPlan> = Arc::new(sort);
    let out = collect(sort, SessionContext::new().task_ctx())
        .await
        .expect("the sort runs");
    assert_eq!(out.iter().map(RecordBatch::num_rows).sum::<usize>(), fetch);
    observe(rows.len());
    let log = log.lock().unwrap().clone();
    assert_eq!(
        log.len(),
        rows.len() / 5 + 1,
        "one read per batch and one at the end"
    );
    log
}

/// ADR-5173 decision 3 rests on two properties of DataFusion's TopK filter
/// that no test read off the sort itself: it bounds nothing before the heap
/// holds `k` rows (`k + m` under `LIMIT k OFFSET m`, which the sort is planned
/// with as its fetch), and every bound it publishes is valid, meaning at
/// least that many rows already fed lie on the kept side of it. This drives
/// the sort and reads the bound as a scan would after every batch. It also
/// fails if a bound is ever looser than the one before, which the comment in
/// `threshold.rs` says does not happen and stage A does not need.
///
/// Fails against a bound read from an unconfirmed filter (the unconfirmed
/// reads below are no longer all `None`) and against a floor read where the
/// sort is ascending (an ascending sort then never bounds anything, and the
/// last read is not the `k`-th row).
#[tokio::test]
async fn the_topk_filter_bounds_nothing_before_k_rows_and_every_bound_is_met() {
    let rows = fed_rows();
    let desc = |nulls_first| SortOptions {
        descending: true,
        nulls_first,
    };
    let asc = |nulls_first| SortOptions {
        descending: false,
        nulls_first,
    };
    // (the sort's leading key, k, m)
    for (options, k, m) in [
        (desc(true), 7, 0),
        (desc(false), 7, 0),
        (asc(false), 7, 0),
        (desc(true), 7, 3),
        (asc(false), 4, 6),
        (desc(true), 1, 0),
    ] {
        for second_key in [false, true] {
            let fetch = k + m;
            let case = format!("{options:?} second_key={second_key} k={k} m={m}");
            let log = observe_sort(options, second_key, fetch, Some(options), false).await;
            let mut sorted: Vec<i64> = rows.iter().map(|&(ts, _)| ts).collect();
            sorted.sort_unstable();
            if options.descending {
                sorted.reverse();
            }
            let kth = TS_BASE + sorted[fetch - 1];
            let mut previous: Option<TsBound> = None;
            let mut loosened = false;
            for &(fed, bound) in &log {
                let fed_ts = || rows[..fed].iter().map(|&(ts, _)| TS_BASE + ts);
                let Some(bound) = bound else {
                    assert!(
                        previous.is_none(),
                        "{case}: a bound, once published, is still there at {fed} rows"
                    );
                    continue;
                };
                assert!(
                    fed >= fetch,
                    "{case}: no bound before {fetch} rows are fed, but {bound:?} at {fed}"
                );
                let kept = match bound {
                    TsBound::Floor(t) => {
                        assert!(
                            options.descending,
                            "{case}: a floor under a descending sort"
                        );
                        fed_ts().filter(|&ts| ts >= t).count()
                    }
                    TsBound::Ceiling(t) => {
                        assert!(
                            !options.descending,
                            "{case}: a ceiling under an ascending sort"
                        );
                        fed_ts().filter(|&ts| ts <= t).count()
                    }
                };
                assert!(
                    kept >= fetch,
                    "{case}: {bound:?} at {fed} rows has only {kept} fed rows on its kept side"
                );
                loosened |= match (previous, bound) {
                    (Some(TsBound::Floor(before)), TsBound::Floor(now)) => now < before,
                    (Some(TsBound::Ceiling(before)), TsBound::Ceiling(now)) => now > before,
                    _ => false,
                };
                previous = Some(bound);
            }
            assert!(
                !loosened,
                "{case}: a bound was looser than the one before: {log:?}"
            );
            let expected = if options.descending {
                TsBound::Floor(kth)
            } else {
                TsBound::Ceiling(kth)
            };
            assert_eq!(
                log.last().unwrap().1,
                Some(expected),
                "{case}: once every row is fed the bound is the {fetch}th row's ts"
            );
            assert!(
                log.iter()
                    .any(|&(fed, bound)| fed < rows.len() && bound.is_some()),
                "{case}: a bound is published while rows are still being fed"
            );

            // The same sort read without a confirmation bounds nothing.
            let unconfirmed = observe_sort(options, second_key, fetch, None, false).await;
            assert!(
                unconfirmed.iter().all(|(_, bound)| bound.is_none()),
                "{case}: an unconfirmed filter bounds nothing: {unconfirmed:?}"
            );
        }
    }
    // `ASC NULLS FIRST` is never confirmed, and `DESC NULLS FIRST` only over
    // a `ts` that cannot be null.
    for (options, ts_nullable) in [(asc(true), false), (asc(true), true), (desc(true), true)] {
        let log = observe_sort(options, false, 7, Some(options), ts_nullable).await;
        assert!(
            log.iter().all(|(_, bound)| bound.is_none()),
            "{options:?} ts_nullable={ts_nullable} bounds nothing: {log:?}"
        );
    }
}

// ---- the stats surface -----------------------------------------------------

/// One object of five one-block row groups, `ts` 1..=20, published through
/// the catalog.
async fn publish_five_row_groups(store: &dyn ObjectStoreBackend, tenant: &TenantId) {
    let resource = resource(0);
    let records: Vec<LogRecord> = (1..=20i64)
        .map(|ts| LogRecord {
            stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1.0", &[]),
            stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
            ts_ns: ts,
            observed_ts_ns: ts,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: format!("line {ts}"),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: Vec::new(),
        })
        .collect();
    let cfg = RlogConfig {
        block_target_records: RECORDS_PER_BLOCK,
        group_target_blocks: 1,
        ..RlogConfig::default()
    };
    let mut writer = RlogWriter::new(
        cfg,
        ObjectIdentity {
            tenant_hash: tenant.hash().0,
            shard: 0,
            writer_id: [5u8; 16],
            writer_epoch: 1,
            writer_seq: 1,
        },
    );
    for r in &records {
        writer.push(r.clone()).expect("push");
    }
    let bytes = writer.finish().expect("finish");
    let rec = record::build(NewCommitRecord {
        tenant_hash: tenant.hash(),
        signal: Signal::Logs,
        shard: 0,
        writer_id: Uuid::from_u128(5_173),
        writer_epoch: 1,
        writer_seq: 1,
        object_size: bytes.len() as u64,
        content_hash: *blake3::hash(&bytes).as_bytes(),
        sample_count: records.len() as u64,
        series_count: 1,
        min_event_ts_ns: 1,
        max_event_ts_ns: records.len() as i64,
        min_ingest_ts_ns: 1,
        max_ingest_ts_ns: records.len() as i64,
        segment_format_version: u32::from(ravel_logseg::footer::VERSION),
        created_unix_ns: 10,
        ingest_hour_bucket: 0,
    })
    .expect("valid logs commit record");
    let data_key = keys::reconstruct_data_key(&rec).expect("logs data key");
    store
        .put(&data_key, bytes::Bytes::from(bytes), PutOptions::default())
        .await
        .expect("put rlog object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish logs commit record");
}

/// ADR-5173 decision 6: `stats.pruning` carries `blocksSkippedBeforeFetch`,
/// `thresholdUnitsFetched` and `thresholdUnitsDecoded`, read here off the
/// stats a real `SqlExecutor` returns for a statement. One partition, one
/// object of five one-block row groups: `ORDER BY ts DESC LIMIT 4` opens the
/// newest row group, whose four rows fill the heap, and the other four units
/// are excluded on their own pairs when they are taken.
#[tokio::test]
async fn the_stats_surface_reports_the_three_threshold_counters() {
    let tenant = TenantId::new("topk-threshold-fetch-5173".to_string());
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_five_row_groups(store.as_ref(), &tenant).await;
    let catalog =
        Arc::new(Catalog::new(Arc::clone(&store), CatalogConfig::default()).expect("catalog"));
    let cache: Arc<Cache<CacheFetchError>> = {
        let bytes = 64 << 20;
        Arc::new(Cache::new(CacheLimits::new(bytes, 16_384, bytes)))
    };
    let mut config = SqlConfig::default();
    config.engine.fetch_concurrency = 1;
    let executor = SqlExecutor::new(
        catalog,
        SegmentFetcher::new(Arc::clone(&store)),
        LogSegmentFetcher::new(Arc::clone(&store))
            .with_block_range_threshold(0)
            .with_cache(cache),
        SpanSegmentFetcher::new(Arc::clone(&store)),
        config,
        1 << 30,
    )
    .with_declared_column_source(Arc::new(StaticDeclaredColumns::new(Vec::new())));
    let request = |sql: &str| SqlRequest {
        sql: sql.to_string(),
        window: TimeRange {
            start_ns: 0,
            end_ns: 1_000_000,
        },
        window_defaulted: false,
        min_tokens: Vec::new(),
        now_ns: 1_000_000,
        deadline: Duration::from_secs(30),
        row_window: false,
        max_rows: None,
        budgets: None,
    };

    let sql = "SELECT ts, body FROM logs WHERE has_word(body, 'line') ORDER BY ts DESC LIMIT 4";
    let outcome = executor
        .execute(tenant.hash(), &request(sql))
        .await
        .expect("statement executes");
    assert_eq!(outcome.output.num_rows(), 4);
    let pruning = ravel_sql::stats_json::pruning_json(&outcome.stats);
    for (key, value) in [
        ("blocksSkippedBeforeFetch", 4),
        ("thresholdUnitsFetched", 1),
        ("thresholdUnitsDecoded", 1),
        ("segmentsSkippedByThreshold", 4),
        ("blocksSkippedByThreshold", 0),
        ("blocksScanned", 1),
        ("blocksTotal", 5),
    ] {
        assert_eq!(pruning[key], value, "{key}: {pruning}");
    }

    // Without a TopK the three read zero.
    let sql = "SELECT ts, body FROM logs WHERE has_word(body, 'line')";
    let outcome = executor
        .execute(tenant.hash(), &request(sql))
        .await
        .expect("statement executes");
    assert_eq!(outcome.output.num_rows(), 20);
    let pruning = ravel_sql::stats_json::pruning_json(&outcome.stats);
    for key in [
        "blocksSkippedBeforeFetch",
        "thresholdUnitsFetched",
        "thresholdUnitsDecoded",
    ] {
        assert_eq!(pruning[key], 0, "{key}: {pruning}");
    }
    assert_eq!(pruning["blocksScanned"], 5, "{pruning}");
}

// ---- the scan byte split (task T3b) ----------------------------------------

/// What one statement over [`published_run`]'s fixture reported and what the
/// store saw it read.
struct SplitRun {
    rows: usize,
    /// The `scan` and `plan` entries of `stats.phases`, as
    /// `phase_costs_json` renders the executor's outcome.
    scan: serde_json::Value,
    plan: serde_json::Value,
    /// `stats.pruning`, as `pruning_json` renders it.
    pruning: serde_json::Value,
    /// Every GET of a data object, in call order.
    reads: Vec<Read>,
    objects: Vec<ObjectModel>,
}

/// The kinds of GET a [`SplitRun`] tallies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReadKind {
    /// A GET of an object above the plan bound that reads row-group bytes.
    PlannedData,
    /// Any other GET of such an object: a suffix probe or a tail section.
    PlannedTail,
    /// A GET of an object at or under the plan bound.
    SubBound,
}

impl SplitRun {
    fn object(&self, key: &str) -> &ObjectModel {
        self.objects
            .iter()
            .find(|o| o.key == key)
            .unwrap_or_else(|| panic!("published object {key}"))
    }

    fn kind(&self, read: &Read) -> ReadKind {
        let object = self.object(&read.key);
        if object.class != Class::Large {
            return ReadKind::SubBound;
        }
        let data = match read.range {
            ReadRange::Full => true,
            ReadRange::Range(start, _) => start < object.blocks_end(),
            ReadRange::Suffix(_) => false,
        };
        if data {
            ReadKind::PlannedData
        } else {
            ReadKind::PlannedTail
        }
    }

    /// The bytes the store returned for `read`.
    fn wire_bytes(&self, read: &Read) -> u64 {
        let size = self.object(&read.key).size;
        match read.range {
            ReadRange::Full => size,
            ReadRange::Range(start, end) => end.min(size) - start,
            ReadRange::Suffix(n) => n.min(size),
        }
    }

    /// The GETs of `kind` the store saw and the bytes it returned for them.
    fn seen(&self, kind: ReadKind) -> (u64, u64) {
        let of_kind: Vec<&Read> = self.reads.iter().filter(|r| self.kind(r) == kind).collect();
        (
            of_kind.len() as u64,
            of_kind.iter().map(|r| self.wire_bytes(r)).sum(),
        )
    }

    /// How many objects at or under the plan bound the store saw read.
    fn sub_bound_objects_read(&self) -> u64 {
        self.reads
            .iter()
            .filter(|r| self.kind(r) == ReadKind::SubBound)
            .map(|r| r.key.as_str())
            .collect::<BTreeSet<_>>()
            .len() as u64
    }

    /// `(GET calls, wire bytes)` of a phase entry's pair of keys.
    fn pair(entry: &serde_json::Value, gets: &str, bytes: &str) -> (u64, u64) {
        (
            entry[gets]
                .as_u64()
                .unwrap_or_else(|| panic!("{gets}: {entry}")),
            entry[bytes]
                .as_u64()
                .unwrap_or_else(|| panic!("{bytes}: {entry}")),
        )
    }

    fn scan_total(&self) -> (u64, u64) {
        Self::pair(&self.scan, "s3GetRequests", "s3GetWireBytes")
    }

    fn plan_total(&self) -> (u64, u64) {
        Self::pair(&self.plan, "s3GetRequests", "s3GetWireBytes")
    }

    fn threshold_units(&self) -> (u64, u64) {
        Self::pair(
            &self.scan,
            "thresholdUnitGetRequests",
            "thresholdUnitWireBytes",
        )
    }

    fn unplanned(&self) -> (u64, u64) {
        Self::pair(&self.scan, "unplannedGetRequests", "unplannedWireBytes")
    }
}

/// Runs `sql` through a real `SqlExecutor` at one partition over the fixture
/// of the file header, published through a catalog into a fresh recording
/// store. The logs fetcher has the bounds of [`Fixture::fetcher`], so only a
/// large object is above the plan bound, and a fresh read cache that admits
/// what it is offered, so the store sees every read once.
async fn published_run(sql: &str) -> SplitRun {
    let tenant = TenantId::new("topk-scan-split-5173".to_string());
    let store = Arc::new(RecordingStore {
        inner: MemoryStore::new(),
        gets: Mutex::new(Vec::new()),
        on_get: Mutex::new(None),
    });
    let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&store) as _;
    let mut objects = Vec::new();
    for (object, (class, rows)) in layout_objects(Layout::default()).into_iter().enumerate() {
        let seq = object as u64 + 1;
        let mut writer = RlogWriter::new(
            rlog_config(),
            ObjectIdentity {
                tenant_hash: tenant.hash().0,
                shard: 0,
                writer_id: [3u8; 16],
                writer_epoch: 1,
                writer_seq: seq,
            },
        )
        .with_key_index_fields(vec![("uid".to_string(), KeyType::I64)]);
        for row in &rows {
            writer.push(log_record(row)).expect("push");
        }
        let bytes = writer.finish().expect("finish");
        let (min, max) = (
            rows.iter().map(|r| r.ts).min().unwrap(),
            rows.iter().map(|r| r.ts).max().unwrap(),
        );
        let rec = record::build(NewCommitRecord {
            tenant_hash: tenant.hash(),
            signal: Signal::Logs,
            shard: 0,
            writer_id: Uuid::from_u128(5_173),
            writer_epoch: 1,
            writer_seq: seq,
            object_size: bytes.len() as u64,
            content_hash: *blake3::hash(&bytes).as_bytes(),
            sample_count: rows.len() as u64,
            series_count: STREAMS as u64,
            min_event_ts_ns: TS_BASE + min,
            max_event_ts_ns: TS_BASE + max,
            min_ingest_ts_ns: TS_BASE + min,
            max_ingest_ts_ns: TS_BASE + max,
            segment_format_version: u32::from(ravel_logseg::footer::VERSION),
            created_unix_ns: TS_BASE + 1_000,
            ingest_hour_bucket: (TS_BASE / 3_600_000_000_000) as u32,
        })
        .expect("valid logs commit record");
        let key = keys::reconstruct_data_key(&rec).expect("logs data key");
        objects.push(read_back(&key, class, &bytes, &rows));
        store
            .inner
            .put(&key, bytes::Bytes::from(bytes), PutOptions::default())
            .await
            .expect("put rlog object");
        publish::publish(&store.inner, &rec, &RetryPolicy::default())
            .await
            .expect("publish logs commit record");
    }
    let largest = |class: Class| {
        objects
            .iter()
            .filter(|o| o.class == class)
            .map(|o| o.size)
            .max()
            .unwrap()
    };
    let (block_range_threshold, plan_bound) = (largest(Class::Small), largest(Class::Medium));
    let tail_probe = objects
        .iter()
        .filter(|o| o.class == Class::Large)
        .map(|o| o.size - o.blocks_end())
        .min()
        .unwrap();
    let cache: Arc<Cache<CacheFetchError>> = {
        let bytes = 64 << 20;
        Arc::new(Cache::new(CacheLimits::new(bytes, 16_384, bytes)))
    };
    let fetcher = LogSegmentFetcher::new(Arc::clone(&backend))
        .with_suffix_len(tail_probe)
        .with_block_range_threshold(block_range_threshold)
        .with_projection_break_even_bytes(Some(plan_bound))
        .with_cache(cache);
    assert_eq!(fetcher.plan_whole_object_bound(), plan_bound);
    let mut config = SqlConfig::default();
    config.engine.fetch_concurrency = 1;
    config.engine.sql_partition_count = Some(1);
    let catalog =
        Arc::new(Catalog::new(Arc::clone(&backend), CatalogConfig::default()).expect("catalog"));
    let executor = SqlExecutor::new(
        catalog,
        SegmentFetcher::new(Arc::clone(&backend)),
        fetcher,
        SpanSegmentFetcher::new(Arc::clone(&backend)),
        config,
        1 << 30,
    )
    .with_declared_column_source(Arc::new(StaticDeclaredColumns::new(Vec::new())));
    let request = SqlRequest {
        sql: sql.to_string(),
        window: TimeRange {
            start_ns: TS_BASE - 1_000,
            end_ns: TS_BASE + 1_000,
        },
        window_defaulted: false,
        min_tokens: Vec::new(),
        now_ns: TS_BASE + 1_000,
        deadline: Duration::from_secs(30),
        row_window: false,
        max_rows: None,
        budgets: None,
    };
    let outcome = executor
        .execute(tenant.hash(), &request)
        .await
        .unwrap_or_else(|e| panic!("{sql} executes: {e}"));
    let entry = |name: &str| {
        ravel_sql::stats_json::phase_costs_json(&outcome.phase_accounting)
            .into_iter()
            .find(|e| e["phase"] == name)
            .unwrap_or_else(|| panic!("a {name} entry"))
    };
    let reads = store
        .reads()
        .into_iter()
        .filter(|r| objects.iter().any(|o| o.key == r.key))
        .collect();
    SplitRun {
        rows: outcome.output.num_rows(),
        scan: entry("scan"),
        plan: entry("plan"),
        pruning: ravel_sql::stats_json::pruning_json(&outcome.stats),
        reads,
        objects,
    }
}

/// Which opens a [`SplitCase`]'s scan issues.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SplitRoute {
    /// The threshold route: planned units under a confirmed TopK, and
    /// unplanned units.
    Threshold,
    /// The whole-segment fast path: neither kind of unit.
    FastPath,
    /// The planned route with no TopK: planned units no figure counts, and
    /// unplanned units.
    Planned,
}

struct SplitCase {
    sql: &'static str,
    route: SplitRoute,
    rows: usize,
    /// The scan entry's `s3GetRequests`, as measured for this statement on
    /// the tree before the split existed.
    scan_gets: u64,
    /// `thresholdUnitGetRequests` and `unplannedGetRequests`.
    unit_gets: u64,
    unplanned_gets: u64,
    /// `thresholdUnitsFetched` and `unplannedSegmentsOpened` of
    /// `stats.pruning`.
    units_fetched: u64,
    unplanned_opened: u64,
}

/// ADR-5173 decision 6, task T3b: the `scan` entry of `stats.phases` carries
/// `thresholdUnitWireBytes` with `thresholdUnitGetRequests` and
/// `unplannedWireBytes` with `unplannedGetRequests`, and `stats.pruning`
/// carries `unplannedSegmentsOpened`, read here through `phase_costs_json`
/// and `pruning_json` off the outcome of a real `SqlExecutor` at one
/// partition over the fixture of the file header.
///
/// For each statement the store's own record of the GETs is the oracle:
///
/// - the scan entry's `s3GetRequests` and `s3GetWireBytes` are the GETs that
///   read row-group bytes of a large object plus the GETs of the objects at
///   or under the plan bound, and the bytes the store returned for them; the
///   request count is also the literal figure the same statement reported
///   before the split existed;
/// - the plan entry's are the other GETs of the large objects, so no open's
///   bytes moved to it;
/// - each new pair is the GETs and bytes of its own kind of open, and zero
///   where the scan issues none of that kind;
/// - the two byte figures sum to the scan entry's `s3GetWireBytes` less the
///   bytes of the opens that are neither kind.
///
/// The descending and ascending TopK open planned units and unplanned
/// objects in one scan; the ascending one reads one of its four units with
/// two GETs, so a GET figure is not a unit count. The fast-path statement
/// reports zero in both pairs with every scan byte outside them. The
/// planned statement with no TopK reports its planned units in neither pair.
#[tokio::test]
async fn the_scan_entry_splits_unit_and_unplanned_bytes() {
    let cases = [
        SplitCase {
            sql: "SELECT ts, body FROM logs ORDER BY ts DESC LIMIT 40",
            route: SplitRoute::Threshold,
            rows: 40,
            scan_gets: 6,
            unit_gets: 4,
            unplanned_gets: 2,
            units_fetched: 4,
            unplanned_opened: 2,
        },
        SplitCase {
            sql: "SELECT ts, body FROM logs ORDER BY ts ASC LIMIT 40",
            route: SplitRoute::Threshold,
            rows: 40,
            scan_gets: 7,
            unit_gets: 5,
            unplanned_gets: 2,
            units_fetched: 4,
            unplanned_opened: 2,
        },
        SplitCase {
            sql: "SELECT ts, body FROM logs",
            route: SplitRoute::FastPath,
            rows: TOTAL_ROWS,
            scan_gets: 12,
            unit_gets: 0,
            unplanned_gets: 0,
            units_fetched: 0,
            unplanned_opened: 0,
        },
        SplitCase {
            sql: "SELECT ts, body FROM logs WHERE has_word(body, 'line')",
            route: SplitRoute::Planned,
            rows: TOTAL_ROWS,
            scan_gets: 12,
            unit_gets: 0,
            unplanned_gets: 8,
            units_fetched: 0,
            unplanned_opened: 8,
        },
    ];
    for case in cases {
        let sql = case.sql;
        let run = published_run(sql).await;
        assert_eq!(run.rows, case.rows, "{sql}");

        // What the store saw, by kind of read.
        let planned_data = run.seen(ReadKind::PlannedData);
        let planned_tail = run.seen(ReadKind::PlannedTail);
        let sub_bound = run.seen(ReadKind::SubBound);
        let add = |a: (u64, u64), b: (u64, u64)| (a.0 + b.0, a.1 + b.1);

        // The scan entry holds every read of row-group bytes and of an
        // object at or under the plan bound, once, and the plan entry the
        // rest.
        let scan = run.scan_total();
        assert_eq!(
            scan,
            add(planned_data, sub_bound),
            "{sql}: the scan entry's GETs and wire bytes are the store's: {}",
            run.scan
        );
        assert_eq!(
            scan.0, case.scan_gets,
            "{sql}: the scan entry's s3GetRequests is what it was before the split"
        );
        assert!(scan.1 > 0, "{sql}: the scan read the store");
        assert_eq!(
            run.plan_total(),
            planned_tail,
            "{sql}: the plan entry holds no open's read: {}",
            run.plan
        );

        // Each pair is the reads of its own kind of open.
        let (units, unplanned, other) = match case.route {
            SplitRoute::Threshold => (planned_data, sub_bound, (0, 0)),
            SplitRoute::FastPath => ((0, 0), (0, 0), scan),
            SplitRoute::Planned => ((0, 0), sub_bound, planned_data),
        };
        assert_eq!(
            run.threshold_units(),
            units,
            "{sql}: thresholdUnitGetRequests and thresholdUnitWireBytes: {}",
            run.scan
        );
        assert_eq!(
            run.unplanned(),
            unplanned,
            "{sql}: unplannedGetRequests and unplannedWireBytes: {}",
            run.scan
        );
        assert_eq!(run.threshold_units().0, case.unit_gets, "{sql}");
        assert_eq!(run.unplanned().0, case.unplanned_gets, "{sql}");
        assert_eq!(
            run.threshold_units().1 + run.unplanned().1,
            scan.1 - other.1,
            "{sql}: the two byte figures sum to the scan entry's less its other opens' bytes"
        );
        if case.route == SplitRoute::Planned {
            assert!(other.1 > 0, "{sql}: the planned units read the store");
        }

        // `stats.pruning`.
        assert_eq!(
            run.pruning["unplannedSegmentsOpened"], case.unplanned_opened,
            "{sql}: {}",
            run.pruning
        );
        assert_eq!(
            run.pruning["thresholdUnitsFetched"], case.units_fetched,
            "{sql}: {}",
            run.pruning
        );
        if case.route != SplitRoute::FastPath {
            assert_eq!(
                run.sub_bound_objects_read(),
                case.unplanned_opened,
                "{sql}: one unplanned open per object at or under the plan bound that was read"
            );
        }
    }
}
