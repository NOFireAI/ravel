//! ADR-5173 stage A, task T1: under a confirmed TopK on `ts`, a planned unit
//! of a logs scan carries the `ts` pair of the blocks it owns, and a unit
//! whose pair the TopK's bound excludes is not fetched.
//!
//! `logs_topk_threshold_skip.rs` compares an oracle run with a skipping run
//! and records which keys were read. It records no byte range, so it cannot
//! tell a block skipped before its fetch from one skipped after. This file
//! records every GET with its range.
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
use datafusion::common::ScalarValue;
use datafusion::common::config::ConfigNonZeroUsize;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::Operator;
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
use ravel_logseg::key_index::KeyType;
use ravel_logseg::reader::RlogReader;
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_query::{
    CacheFetchError, LogSegmentFetcher, PhaseAccounting, QueryPhase, SegmentFetcher,
};
use ravel_sql::{
    CeilingBreach, DeclaredColumn, DeclaredType, KeyIndexDeclaration, LogsScanExec,
    LogsTableProvider, SessionTable, SpanSegmentFetcher, SpillDecision, SqlConfig, SqlExecutor,
    SqlRequest, StaticDeclaredColumns, TenantDelegatingPool, TenantMemoryAccountant, TsBound,
    build_session, topk_filter_bound,
};
use ravel_types::accounting::{AccountedOp, QueryAccounting};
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

struct Fixture {
    store: Arc<RecordingStore>,
    /// The per-phase accounting of every statement run on this fixture's
    /// provider.
    phases: PhaseAccounting,
    /// Whether the read cache admits what it is offered. When it does not,
    /// no read is served from it and the store sees every one.
    cache_admits: bool,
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
    async fn build() -> Fixture {
        let store = Arc::new(RecordingStore {
            inner: MemoryStore::new(),
            gets: Mutex::new(Vec::new()),
            on_get: Mutex::new(None),
        });
        let cfg = rlog_config();
        let mut segments = Vec::new();
        let mut objects = Vec::new();
        for object in 0..OBJECTS {
            let rows = object_rows(object);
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
            let model = read_back(&key, class_of(object), &bytes, &rows);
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
        let block_range_threshold = *small.iter().max().unwrap();
        let plan_bound = *medium.iter().max().unwrap();
        assert!(
            block_range_threshold < *medium.iter().min().unwrap()
                && plan_bound < *large.iter().min().unwrap(),
            "the three size classes do not overlap: {small:?} {medium:?} {large:?}"
        );
        assert_eq!(
            objects.iter().map(|o| o.blocks.len()).sum::<usize>(),
            TOTAL_BLOCKS
        );
        let tail_probe = objects
            .iter()
            .filter(|o| o.class == Class::Large)
            .map(|o| o.size - o.blocks_end())
            .min()
            .unwrap();
        Fixture {
            store,
            phases: PhaseAccounting::new(),
            cache_admits: true,
            segments,
            objects,
            block_range_threshold,
            plan_bound,
            tail_probe,
        }
    }

    fn fetcher(&self) -> LogSegmentFetcher {
        let cache: Arc<Cache<CacheFetchError>> = {
            let bytes = 64 << 20;
            let entry_bytes = if self.cache_admits { bytes } else { 1 };
            Arc::new(Cache::new(CacheLimits::new(bytes, 16_384, entry_bytes)))
        };
        let fetcher =
            LogSegmentFetcher::new(Arc::clone(&self.store) as Arc<dyn ObjectStoreBackend>)
                .with_block_range_threshold(self.block_range_threshold)
                .with_projection_break_even_bytes(Some(self.plan_bound))
                .with_suffix_len(self.tail_probe)
                .with_cache(cache);
        assert_eq!(fetcher.plan_whole_object_bound(), self.plan_bound);
        for (segment, object) in self.segments.iter().zip(&self.objects) {
            assert_eq!(
                fetcher.plans_segment(segment),
                object.class == Class::Large,
                "only a large object is above the plan bound: {}",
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

async fn run(sql: &str, partitions: usize, pushdown: bool, erasure: bool) -> Run {
    run_cached(sql, partitions, pushdown, erasure, true).await
}

/// Runs `sql` over a fresh fixture. With `cache_admits` false the read cache
/// admits nothing, so a second read of the same bytes is a second GET the
/// store records.
async fn run_cached(
    sql: &str,
    partitions: usize,
    pushdown: bool,
    erasure: bool,
    cache_admits: bool,
) -> Run {
    let mut fixture = Fixture::build().await;
    fixture.cache_admits = cache_admits;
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
    let oracle = run(&sql, partitions, false, statement.erasure).await;
    let skipping = run(&sql, partitions, true, statement.erasure).await;
    let matching = run(
        &statement.matching_sql(),
        partitions,
        false,
        statement.erasure,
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
    let unread_sub_bound: usize = fixture
        .objects
        .iter()
        .filter(|o| o.class != Class::Large && !data_read.contains(o.key.as_str()))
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
         fetch {before_fetch}, in unplanned objects never read {unread_sub_bound}\n{}",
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

    // GETs. With fewer objects at or under the plan bound in the window than
    // partitions the scan plans those too, reads each whole in its plan and
    // skips their units without a GET of its own, so the store cannot tell
    // their units apart.
    let sub_bound_relevant = fixture
        .objects
        .iter()
        .filter(|o| o.class != Class::Large && statement.relevant(o))
        .count();
    if sub_bound_relevant >= partitions && !statement.refetches {
        let mut unread_blocks = 0;
        for object in fixture.objects.iter().filter(|o| o.class == Class::Large) {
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
        let run = run_cached(&sql, partitions, pushdown, statement.erasure, false).await;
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
    assert!((0..1_000).contains(&offset));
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

/// End to end through `ravel_sql::build_session`, at 1, 2 and 8 partitions.
/// The HTTP entry point is ADR-5173's T4.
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
    let desc_tie = k_inside_a_tie(true);
    let asc_tie = k_inside_a_tie(false);
    let window = (95, 150);
    // Each statement's `skips(before_fetch, scan_gets)` are its figures at
    // one partition ([`Skips`]). The planned objects hold 36 blocks in 20
    // row groups, and the other eight objects are one whole-object GET each.
    let statements = vec![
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
            // The `FilterExec` hands the TopK its rows a batch late, and the
            // first two units still fill the heap before the third take.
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
    ];
    // Every statement's figures at one partition that are not the pinned
    // ones, collected so one run names them all.
    let mut unpinned: Vec<String> = Vec::new();
    for partitions in [1, 2, 8] {
        for statement in &statements {
            let run = assert_matches_oracle(statement, partitions).await;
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
    // (key, object, group); an unplanned object's group is `None`.
    let mut order: Vec<(i64, usize, Option<usize>)> = Vec::new();
    for (o, object) in fixture.objects.iter().enumerate() {
        if object.class != Class::Large {
            order.push((if descending { object.max } else { object.min }, o, None));
            continue;
        }
        for (g, group) in object.groups.iter().enumerate() {
            let bounds = group.blocks.iter().map(|&b| &object.blocks[b]);
            let key = if descending {
                bounds.map(|b| b.max).max().unwrap()
            } else {
                bounds.map(|b| b.min).min().unwrap()
            };
            order.push((key, o, Some(g)));
        }
    }
    if descending {
        order.sort_by_key(|&(key, o, g)| (std::cmp::Reverse(key), o, g));
    } else {
        order.sort();
    }
    let mut units: Vec<Unit> = Vec::new();
    for (_, o, g) in order {
        let object = &fixture.objects[o];
        let Some(g) = g else {
            units.push(Unit {
                object: o,
                groups: Vec::new(),
                blocks: (0..object.blocks.len()).collect(),
                pair: (object.min, object.max),
            });
            continue;
        };
        let blocks = object.groups[g].blocks.clone();
        let min = blocks.iter().map(|&b| object.blocks[b].min).min().unwrap();
        let max = blocks.iter().map(|&b| object.blocks[b].max).max().unwrap();
        match units.last_mut() {
            Some(last)
                if !descending
                    && last.object == o
                    && last.groups.last().is_some_and(|&prev| prev < g) =>
            {
                last.groups.push(g);
                last.blocks.extend(blocks);
                last.pair = (last.pair.0.min(min), last.pair.1.max(max));
            }
            _ => units.push(Unit {
                object: o,
                groups: vec![g],
                blocks,
                pair: (min, max),
            }),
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

async fn hand_driven(descending: bool, second_key: bool, limit: usize) -> HandDriven {
    let fixture = Fixture::build().await;
    let ctx = session(fixture.provider(false), 1, true);
    let direction = if descending { "ts DESC" } else { "ts" };
    let keys = if second_key {
        format!("{direction}, body")
    } else {
        direction.to_string()
    };
    let sql = format!(
        "SELECT ts, body FROM logs WHERE has_word(body, 'line') ORDER BY {keys} LIMIT {limit}"
    );
    let plan = ctx
        .sql(&sql)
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
    assert_eq!(scan.output_partitioning().partition_count(), 1, "{explain}");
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
async fn drive(descending: bool, second_key: bool, publish: Option<(usize, usize)>) -> Driven {
    let limit = publish.map_or(TOTAL_ROWS, |(_, k)| k);
    let HandDriven {
        fixture,
        ctx,
        filter,
        scan,
    } = hand_driven(descending, second_key, limit).await;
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
async fn reads_per_unit(descending: bool, second_key: bool) -> Vec<Vec<Read>> {
    let run = drive(descending, second_key, None).await;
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

/// One hand-driven case: publishes at the fixture's first discriminating
/// point and asserts, exactly, what the scan reads and counts after it.
async fn assert_excluded_units_are_never_fetched(descending: bool, second_key: bool) {
    let case = format!(
        "{} {}",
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
    let per_unit = reads_per_unit(descending, second_key).await;
    let point = {
        let fixture = Fixture::build().await;
        discriminating_point(&fixture, descending, second_key)
    };
    eprintln!(
        "[{case}] publish after {} units at k = {}: t = {}, {} units excluded, {} of them planned",
        point.n, point.k, point.t, point.excluded, point.excluded_planned
    );
    assert!(point.excluded_planned > 0, "{case}");
    let run = drive(descending, second_key, Some((point.n, point.k))).await;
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
            assert_excluded_units_are_never_fetched(descending, second_key).await;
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
    } = hand_driven(true, false, 12).await;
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
