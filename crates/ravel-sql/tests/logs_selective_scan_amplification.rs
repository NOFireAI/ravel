//! Regression fixture for issue #761: a selective logs statement must move
//! object-store bytes proportional to the blocks it keeps, not the full-scan
//! bytes it once did.
//!
//! The mechanism (`ravel_query::log_fetcher` and `ravel_sql::logs_scan`):
//!
//! - A query carrying a block-level predicate (a declared-column `NumRange`
//!   prune arm for the ClickBench q20/q37 shapes, or a `has_word` content arm) is
//!   NOT `LogQuery::is_block_predicate_free`, so `LogsScanExec` takes the
//!   plan-then-stripe path, never #693's whole-segment fast path. The plan phase
//!   (`compute_plan_counts` -> `LogSegmentFetcher::plan_segment`) runs once per
//!   segment before any partition drains a block.
//! - Before #761 the plan slow branch read every segment WHOLE, and the scan's
//!   `BlockRangeFetcher::fetch_object_with_footer` resolved candidates by
//!   `SkipIndex::candidate_blocks(ts_min, ts_max, None, &[])` -- no numeric arms,
//!   so every block was a ts candidate, the coverage crossover fired, and one
//!   whole-object GET was issued. The selective predicate pruned blocks only at
//!   DECODE, shrinking `blocks_scanned` but not the bytes fetched. That was
//!   q37's "19,690 GETs / 11.7 GB to scan 144 of 17,731 blocks" against a full
//!   scan's "8,424 GETs / 11.1 GB".
//! - After #761 the NumRange arm is resolved against each object's FIELD_DIR and
//!   applied to `candidate_blocks` both at fetch (so the scan reads only
//!   surviving blocks) and in the plan phase (so it counts survivors from the
//!   skip index and fetches no block, carrying the footer forward). A text
//!   predicate the skip index cannot decide still falls back to a whole-object
//!   read, counted in the `plan_full_reads` metric.
//! - Since ADR-5009's 2026-12-14 amendment a numeric-range-only statement
//!   on a planned object takes the tail-section plan
//!   (`LogQuery::plan_from_tail_sections`): the same probe and directories
//!   and the same `candidate_blocks` survivors, with the tail bytes carried
//!   into the scan.
//!
//! `selective_numeric_reads_only_surviving_blocks` pins the fixed numeric shapes
//! (byte cost proportional to the surviving fraction; the >= 75% coverage
//! crossover preserved). `text_predicate_falls_back_to_full_object_read` pins the
//! deliberately-kept fallback. `selective_third_no_partition_multiplication_\
//! under_cache_pressure` pins that eviction no longer re-reads whole objects.
//!
//! # Version 4 (ADR-0699 decision 5)
//!
//! The writer emits version-5 objects, which keep version 4's row groups, so
//! the surviving blocks these figures are proportional to are no longer
//! contiguous byte ranges: a block's pages sit one per column chunk inside its
//! row group, and the fetch is one coalesced range per surviving `(row group,
//! projected column)`. Every assertion below keeps its meaning; the literals
//! are measured on version-5 objects and each says what it counts.
//!
//! Two fetcher settings this fixture pins deliberately, because the figures are
//! meaningless without them:
//!
//! - `SUFFIX_LEN` is sized to cover the object tail (footer, SKIP_IDX, PAGE_DIR,
//!   BLOOM), which is what `DEFAULT_LOG_SUFFIX_LEN` does at production object
//!   sizes and what issue #766 raised it for. At the default 256 KiB a probe
//!   would swallow this fixture's whole 79 KB object and there would be no byte
//!   figure left to read.
//! - `with_coalesce_gap(0)`. Under version 4 the hole between two wanted pages
//!   of one column is the OTHER blocks' pages of that column, so the gap
//!   threshold decides how many pruned blocks a range reads through. This
//!   fixture's geometry is one row group of six blocks whose `body` pages are
//!   ~12.4 KB each, so the hole between `body`'s surviving page and the next
//!   wanted chunk is ~61.8 KB -- just under the 64 KiB default, which therefore
//!   fuses the entire BLOCKS section into one range and puts the selective
//!   shapes back at full-scan bytes. At the production geometry (32-block row
//!   groups, ~6 KB pages) the same hole is ~186 KB and the default splits it.
//!   ADR-0699 left this threshold "not decided ... until measured"; the
//!   measurement is recorded in that ADR's as-built section, and this fixture
//!   pins the byte proportionality rather than the threshold.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::catalog::TableProvider;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, col, ident, lit};
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::{SessionConfig, SessionContext};
use ravel_cache::{Cache, CacheLimits};
use ravel_catalog::{Catalog, CatalogConfig, SegmentLevel, SegmentRef, Snapshot};
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record as commit_record};
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{
    AttrValue, ColumnSelection, LogRecord, Predicate, RlogConfig, RlogReader, RlogWriter,
    stream_attrs_bytes,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_query::{
    BlockRangeFetcher, CacheFetchError, LogQuery, LogSegmentFetcher, PhaseAccounting, QueryPhase,
    SegmentFetcher,
};
use ravel_sql::{
    DeclaredColumn, DeclaredType, FIRST_DECLARED_COL, LOG_COL_TS, LogsTableProvider,
    SpanSegmentFetcher, SqlConfig, SqlExecutor, SqlRequest, StaticDeclaredColumns, has_word_udf,
};
use ravel_types::accounting::{AccountedOp, QueryAccounting};
use ravel_types::{Signal, TenantHash, TenantId, TimeRange};
use uuid::Uuid;

const TENANT: [u8; 16] = [7u8; 16];

/// Segments in the fixture, and the partitions requested. Equal so a
/// predicate-free full scan clears the fast path's
/// `relevant_segments >= target_partitions` conjunct.
const SEGMENTS: usize = 8;
const PARTS: usize = 8;
/// Blocks per segment (one record per block). 6 so a `code = 0` arm keeps one
/// block per segment (the very-selective q37 shape, 8/48), `code <= 1` keeps two
/// (the q20 shape, 16/48), and `code <= 4` keeps five (40/48, above the 0.75
/// coverage crossover).
const BLOCKS_PER_SEG: usize = 6;
const TOTAL_BLOCKS: usize = SEGMENTS * BLOCKS_PER_SEG;

/// Body filler bytes per record. Large enough that each object clears the small
/// block-range threshold this fixture sets, so every read takes ADR-0107's ranged
/// path, and large enough that `body` dominates each block: it is the column a
/// selective read still has to fetch a page of per surviving block, so it is
/// what makes the byte figures track the surviving fraction.
const BODY_BYTES: usize = 16 * 1024;
/// Suffix probe length for the ranged path: over this fixture's largest object
/// tail, 4,513 bytes (segment 6: footer + SKIP_IDX 162 + PAGE_DIR 249 + BLOOM
/// 3,892), so one probe per segment carries every plan section and the scan
/// needs no second GET for them. That is what `DEFAULT_LOG_SUFFIX_LEN` does at
/// production object sizes (issue #766); the production value would cover this
/// whole 79 KB fixture object and leave no byte figure to read.
const SUFFIX_LEN: u64 = 8192;

/// A marker word present in exactly the first block of every segment. A
/// `has_word` query for it survives one block per segment, but bloom is a
/// DECODE-only prune: the skip index cannot decide a text predicate, so this
/// shape exercises the plan-phase whole-object fallback (`plan_full_reads`) that
/// #761 could not remove.
const MARKER_FEW: &str = "MARKERFEW";

/// A marker word present in exactly the first block of exactly the first
/// segment (nowhere else). A `has_word` query for it is, like `MARKER_FEW`,
/// undecidable at the skip index, so every segment's plan phase still reads
/// the whole object to count survivors (issue #835 fixture below) -- but only
/// one segment actually survives, so the scan opens exactly one object and the
/// other `SEGMENTS - 1` are never opened at all. Bloom is probabilistic, so
/// the word is one no other block of this deterministic corpus false-matches;
/// the `blocks_scanned == 1` pin below is what checks it. The token was chosen
/// to avoid a bloom collision at the current filter sizing (RLOG v5's exact
/// sizing raised the false-positive rate enough that the earlier token
/// collided), so when that pin fails after a sizing change, read it as a
/// sizing signal first and only then pick another token.
const MARKER_RARE: &str = "MARKERSOLE";

/// The declared numeric column every record carries: `code = <block index>`
/// (0..BLOCKS_PER_SEG). A `NumRange` prune arm on it (ClickBench q20/q37 shape)
/// is skip-index decidable, so #761's fetch-side pruning applies. `code = 0`
/// keeps one block per segment (q37); `code <= 1` keeps two (q20); `code <= 4`
/// keeps five of six, above the coverage crossover.
const CODE_COL: &str = "code";

/// The resource attribute every record's stream carries, declared `Str` so a
/// `LIKE` on it pushes as a `Contains` arm.
const SERVICE_COL: &str = "service.name";

fn identity(seq: u64) -> ObjectIdentity {
    ObjectIdentity {
        tenant_hash: TENANT,
        shard: 0,
        writer_id: [2u8; 16],
        writer_epoch: 1,
        writer_seq: seq,
    }
}

fn one_record_blocks() -> RlogConfig {
    RlogConfig {
        block_target_records: 1,
        ..RlogConfig::default()
    }
}

/// Pseudo-random printable filler so the writer's body compression cannot shrink
/// the object back below the block-range threshold (same trick the
/// `logs_scan_scaling` bench uses).
fn filler(seed: u64, len: usize) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut state = seed;
    let mut out = String::with_capacity(len);
    for _ in 0..len {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        out.push(ALPHABET[(z & 63) as usize] as char);
    }
    out
}

/// Body for block `blk` of segment `seg`: the text marker (block 0 only) as a
/// leading word, then unique filler so bloom pruning can isolate the marked
/// block at decode.
fn body(seg: usize, blk: usize) -> String {
    let mut head = String::new();
    if blk == 0 {
        head.push_str(MARKER_FEW);
        head.push(' ');
    }
    if seg == 0 && blk == 0 {
        head.push_str(MARKER_RARE);
        head.push(' ');
    }
    let seed = (seg as u64) << 32 | blk as u64;
    format!("{head}{}", filler(seed, BODY_BYTES))
}

fn record(seg: usize, blk: usize) -> LogRecord {
    let resource = vec![(
        "service.name".to_string(),
        AttrValue::Str("svc".to_string()),
    )];
    let ts = (seg * 1_000_000 + blk) as i64;
    LogRecord {
        stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1.0", &[]),
        stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
        ts_ns: ts,
        observed_ts_ns: ts,
        severity_num: 9,
        severity_text: "INFO".into(),
        body: body(seg, blk),
        trace_id: None,
        span_id: None,
        flags: 0,
        // The declared numeric column: one distinct value per block, so a
        // `NumRange` arm selects an exact block subset the skip index can prune.
        attrs: vec![(CODE_COL.to_string(), AttrValue::I64(blk as i64))],
    }
}

async fn write_segment(store: &dyn ObjectStoreBackend, seg: usize) -> SegmentRef {
    let recs: Vec<LogRecord> = (0..BLOCKS_PER_SEG).map(|b| record(seg, b)).collect();
    let mut w = RlogWriter::new(one_record_blocks(), identity((seg + 1) as u64));
    for r in &recs {
        w.push(r.clone()).expect("push");
    }
    let bytes = w.finish().expect("finish");
    let size = bytes.len() as u64;
    let key = format!("logs/seg{seg}.rlog");
    let content_hash = *blake3::hash(&bytes).as_bytes();
    store
        .put(&key, bytes::Bytes::from(bytes), PutOptions::default())
        .await
        .expect("put");
    let min = recs.iter().map(|r| r.ts_ns).min().unwrap();
    let max = recs.iter().map(|r| r.ts_ns).max().unwrap();
    SegmentRef {
        data_object_key: key,
        object_size: size,
        min_event_ts_ns: min,
        max_event_ts_ns: max,
        ingest_hour_bucket: 0,
        sample_count: recs.len() as u64,
        series_count: 0,
        shard: 0,
        content_hash,
        writer_id: Uuid::from_u128(1),
        writer_epoch: 1,
        writer_seq: (seg + 1) as u64,
        created_unix_ns: 0,
        level: SegmentLevel::L0,
        segment_format_version: u32::from(ravel_logseg::footer::VERSION),
        declared_column_stats: Default::default(),
    }
}

async fn build_snapshot(store: &dyn ObjectStoreBackend) -> Snapshot {
    let mut segments = Vec::with_capacity(SEGMENTS);
    for s in 0..SEGMENTS {
        segments.push(write_segment(store, s).await);
    }
    Snapshot {
        segments,
        segments_pruned: 0,
        pending_erasure: Vec::new(),
    }
}

/// Body for block `blk`, byte-identical across every segment: only
/// `MARKER_FEW` at block 0, no segment-conditional `MARKER_RARE` (unlike
/// [`body`], whose segment-0 addition of `MARKER_RARE` makes that segment's
/// object a few bytes larger than the rest). Issue #835's budgeted-carry test
/// needs every relevant segment's whole-object read to be the exact same
/// size, so its `bytesReused` figure is an exact `2 * S`, not an
/// approximation.
fn body_uniform(blk: usize) -> String {
    let mut head = String::new();
    if blk == 0 {
        head.push_str(MARKER_FEW);
        head.push(' ');
    }
    format!("{head}{}", filler(blk as u64, BODY_BYTES))
}

fn record_uniform(blk: usize) -> LogRecord {
    let resource = vec![(
        "service.name".to_string(),
        AttrValue::Str("svc".to_string()),
    )];
    // Same `ts_ns` in every segment (not `seg`-offset like [`record`]):
    // varint-style encoding of the timestamp would otherwise make segments
    // with a larger `seg` component a different byte length, defeating the
    // uniform-size fixture this exists for. Segment identity comes from the
    // object key, not from a distinct ts range.
    let ts = blk as i64;
    LogRecord {
        stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1.0", &[]),
        stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
        ts_ns: ts,
        observed_ts_ns: ts,
        severity_num: 9,
        severity_text: "INFO".into(),
        body: body_uniform(blk),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: vec![(CODE_COL.to_string(), AttrValue::I64(blk as i64))],
    }
}

async fn write_segment_uniform(store: &dyn ObjectStoreBackend, seg: usize) -> SegmentRef {
    let recs: Vec<LogRecord> = (0..BLOCKS_PER_SEG).map(record_uniform).collect();
    let mut w = RlogWriter::new(one_record_blocks(), identity((seg + 1) as u64));
    for r in &recs {
        w.push(r.clone()).expect("push");
    }
    let bytes = w.finish().expect("finish");
    let size = bytes.len() as u64;
    let key = format!("logs/uniform_seg{seg}.rlog");
    let content_hash = *blake3::hash(&bytes).as_bytes();
    store
        .put(&key, bytes::Bytes::from(bytes), PutOptions::default())
        .await
        .expect("put");
    let min = recs.iter().map(|r| r.ts_ns).min().unwrap();
    let max = recs.iter().map(|r| r.ts_ns).max().unwrap();
    SegmentRef {
        data_object_key: key,
        object_size: size,
        min_event_ts_ns: min,
        max_event_ts_ns: max,
        ingest_hour_bucket: 0,
        sample_count: recs.len() as u64,
        series_count: 0,
        shard: 0,
        content_hash,
        writer_id: Uuid::from_u128(1),
        writer_epoch: 1,
        writer_seq: (seg + 1) as u64,
        created_unix_ns: 0,
        level: SegmentLevel::L0,
        segment_format_version: u32::from(ravel_logseg::footer::VERSION),
        declared_column_stats: Default::default(),
    }
}

async fn build_snapshot_uniform(store: &dyn ObjectStoreBackend) -> Snapshot {
    let mut segments = Vec::with_capacity(SEGMENTS);
    for s in 0..SEGMENTS {
        segments.push(write_segment_uniform(store, s).await);
    }
    Snapshot {
        segments,
        segments_pruned: 0,
        pending_erasure: Vec::new(),
    }
}

/// [`body_uniform`]'s block 0, minus the marker: the same `MARKER_FEW.len() +
/// 1` bytes replaced by filler instead of the word, so a segment built from
/// this has no block anywhere that a `has_word(MARKER_FEW)` predicate
/// survives, while its block 0 body is still byte-for-byte the same length
/// as a marker-carrying segment's -- the object comes out the same stored
/// size either way, only the content differs (issue #835 follow-up, finding
/// 3b's zero-survivor fixture needs this to keep its byte arithmetic exact).
fn body_uniform_no_marker(blk: usize) -> String {
    if blk == 0 {
        let prefix_len = MARKER_FEW.len() + 1;
        format!(
            "{}{}",
            filler(u64::MAX ^ blk as u64, prefix_len),
            filler(blk as u64, BODY_BYTES)
        )
    } else {
        body_uniform(blk)
    }
}

/// [`write_segment_uniform`], but with `has_marker: false` swapping every
/// record's body for [`body_uniform_no_marker`], so the segment's plan-phase
/// whole-object read finds zero surviving blocks for `has_word(MARKER_FEW)`.
async fn write_segment_uniform_variant(
    store: &dyn ObjectStoreBackend,
    seg: usize,
    has_marker: bool,
) -> SegmentRef {
    let recs: Vec<LogRecord> = (0..BLOCKS_PER_SEG)
        .map(|blk| {
            let mut r = record_uniform(blk);
            if !has_marker {
                r.body = body_uniform_no_marker(blk);
            }
            r
        })
        .collect();
    let mut w = RlogWriter::new(one_record_blocks(), identity((seg + 1) as u64));
    for r in &recs {
        w.push(r.clone()).expect("push");
    }
    let bytes = w.finish().expect("finish");
    let size = bytes.len() as u64;
    let key = format!("logs/uniform_variant_seg{seg}.rlog");
    let content_hash = *blake3::hash(&bytes).as_bytes();
    store
        .put(&key, bytes::Bytes::from(bytes), PutOptions::default())
        .await
        .expect("put");
    let min = recs.iter().map(|r| r.ts_ns).min().unwrap();
    let max = recs.iter().map(|r| r.ts_ns).max().unwrap();
    SegmentRef {
        data_object_key: key,
        object_size: size,
        min_event_ts_ns: min,
        max_event_ts_ns: max,
        ingest_hour_bucket: 0,
        sample_count: recs.len() as u64,
        series_count: 0,
        shard: 0,
        content_hash,
        writer_id: Uuid::from_u128(1),
        writer_epoch: 1,
        writer_seq: (seg + 1) as u64,
        created_unix_ns: 0,
        level: SegmentLevel::L0,
        segment_format_version: u32::from(ravel_logseg::footer::VERSION),
        declared_column_stats: Default::default(),
    }
}

/// Same corpus as [`build_snapshot_uniform`] except segment 0 carries no
/// `MARKER_FEW` anywhere (issue #835 follow-up, finding 3b): a `has_word`
/// query against it still forces a plan-phase whole-object read (the skip
/// index cannot decide the predicate without reading), but finds zero
/// surviving blocks, so `PlanCounts::publish` publishes no unit for it and no
/// partition opens it.
async fn build_snapshot_uniform_first_zero_survivor(store: &dyn ObjectStoreBackend) -> Snapshot {
    let mut segments = Vec::with_capacity(SEGMENTS);
    for s in 0..SEGMENTS {
        segments.push(write_segment_uniform_variant(store, s, s != 0).await);
    }
    Snapshot {
        segments,
        segments_pruned: 0,
        pending_erasure: Vec::new(),
    }
}

/// Record for the issue #835 follow-up (Finding 2) reopen-path fixture: block
/// `blk`'s one record always carries the `filler` attribute; block 1 also
/// adds `tags`, which overflows [`one_record_blocks_overflow`]'s
/// `max_dynamic_columns = 1` budget (`filler` sorts first) into an
/// `attrs_raw` page for that block only. Every block's body carries
/// `MARKER_FEW` so a `has_word` predicate matches both rows.
fn record_reopen(blk: usize) -> LogRecord {
    let resource = vec![(
        "service.name".to_string(),
        AttrValue::Str("svc".to_string()),
    )];
    let ts = blk as i64;
    let mut attrs = vec![("filler".to_string(), AttrValue::Str("f".to_string()))];
    if blk == 1 {
        attrs.push(("tags".to_string(), AttrValue::Str(format!("spilled-{blk}"))));
    }
    LogRecord {
        stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1.0", &[]),
        stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
        ts_ns: ts,
        observed_ts_ns: ts,
        severity_num: 9,
        severity_text: "INFO".into(),
        body: format!("{MARKER_FEW} {}", filler(blk as u64, BODY_BYTES)),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs,
    }
}

fn one_record_blocks_overflow() -> RlogConfig {
    RlogConfig {
        block_target_records: 1,
        max_dynamic_columns: 1,
        ..RlogConfig::default()
    }
}

async fn write_segment_reopen(store: &dyn ObjectStoreBackend) -> SegmentRef {
    let recs: Vec<LogRecord> = (0..2).map(record_reopen).collect();
    let mut w = RlogWriter::new(one_record_blocks_overflow(), identity(1));
    for r in &recs {
        w.push(r.clone()).expect("push");
    }
    let bytes = w.finish().expect("finish");
    let size = bytes.len() as u64;
    let key = "logs/reopen_seg.rlog".to_string();
    let content_hash = *blake3::hash(&bytes).as_bytes();
    store
        .put(&key, bytes::Bytes::from(bytes), PutOptions::default())
        .await
        .expect("put");
    let min = recs.iter().map(|r| r.ts_ns).min().unwrap();
    let max = recs.iter().map(|r| r.ts_ns).max().unwrap();
    SegmentRef {
        data_object_key: key,
        object_size: size,
        min_event_ts_ns: min,
        max_event_ts_ns: max,
        ingest_hour_bucket: 0,
        sample_count: recs.len() as u64,
        series_count: 0,
        shard: 0,
        content_hash,
        writer_id: Uuid::from_u128(1),
        writer_epoch: 1,
        writer_seq: 1,
        created_unix_ns: 0,
        level: SegmentLevel::L0,
        segment_format_version: u32::from(ravel_logseg::footer::VERSION),
        declared_column_stats: Default::default(),
    }
}

async fn build_snapshot_reopen(store: &dyn ObjectStoreBackend) -> Snapshot {
    Snapshot {
        segments: vec![write_segment_reopen(store).await],
        segments_pruned: 0,
        pending_erasure: Vec::new(),
    }
}

// ---- byte- and shape-counting store --------------------------------------

/// Counts store `get` calls by `GetRange` shape and sums the bytes each returned,
/// so a test can read the exact wire cost independent of `QueryAccounting` (and
/// cross-check the two agree).
struct CountingStore {
    inner: Arc<MemoryStore>,
    full: AtomicU64,
    suffix: AtomicU64,
    range: AtomicU64,
    bytes: AtomicU64,
    /// GETs per key, any range.
    per_key: Mutex<BTreeMap<String, u64>>,
}

impl CountingStore {
    fn new(inner: Arc<MemoryStore>) -> Arc<Self> {
        Arc::new(CountingStore {
            inner,
            full: AtomicU64::new(0),
            suffix: AtomicU64::new(0),
            range: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            per_key: Mutex::new(BTreeMap::new()),
        })
    }
    fn gets_per_key(&self) -> BTreeMap<String, u64> {
        self.per_key.lock().unwrap().clone()
    }
    fn gets(&self) -> u64 {
        self.full.load(Ordering::SeqCst)
            + self.suffix.load(Ordering::SeqCst)
            + self.range.load(Ordering::SeqCst)
    }
    fn full_gets(&self) -> u64 {
        self.full.load(Ordering::SeqCst)
    }
    fn suffix_gets(&self) -> u64 {
        self.suffix.load(Ordering::SeqCst)
    }
    fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl ObjectStoreBackend for CountingStore {
    async fn put(
        &self,
        key: &str,
        data: bytes::Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }
    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        match range {
            GetRange::Full => self.full.fetch_add(1, Ordering::SeqCst),
            GetRange::Suffix(_) => self.suffix.fetch_add(1, Ordering::SeqCst),
            GetRange::Range(_, _) => self.range.fetch_add(1, Ordering::SeqCst),
        };
        *self
            .per_key
            .lock()
            .unwrap()
            .entry(key.to_string())
            .or_insert(0) += 1;
        let got = self.inner.get(key, range).await?;
        self.bytes
            .fetch_add(got.data.len() as u64, Ordering::SeqCst);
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

fn read_cache(cache_bytes: u64) -> Arc<Cache<CacheFetchError>> {
    let max_entries = (cache_bytes / 4096).max(64) as usize;
    Arc::new(Cache::new(CacheLimits::new(
        cache_bytes,
        max_entries,
        cache_bytes,
    )))
}

/// A fetcher that treats every object as above the block-range threshold (ranged
/// path), with a tail-sized suffix probe, no coalescing slack, and ADR-0046's
/// read cache sized to `cache_bytes`. See this file's header for why those two
/// settings are pinned rather than left at their defaults.
fn fetcher(store: Arc<dyn ObjectStoreBackend>, cache_bytes: u64) -> LogSegmentFetcher {
    let block_range = BlockRangeFetcher::new(Arc::clone(&store))
        .with_suffix_len(SUFFIX_LEN)
        .with_coalesce_gap(0)
        .with_whole_object_threshold(0);
    LogSegmentFetcher::new(store)
        .with_block_range(block_range)
        .with_cache(read_cache(cache_bytes))
        .with_block_range_threshold(0)
}

/// Same fetcher settings as [`fetcher`], with no read cache wired at all --
/// the configuration issue #835 concerns, where a second wire GET for the
/// same object cannot hide behind a cache hit of any size.
fn fetcher_uncached(store: Arc<dyn ObjectStoreBackend>) -> LogSegmentFetcher {
    let block_range = BlockRangeFetcher::new(Arc::clone(&store))
        .with_suffix_len(SUFFIX_LEN)
        .with_coalesce_gap(0)
        .with_whole_object_threshold(0);
    LogSegmentFetcher::new(store)
        .with_block_range(block_range)
        .with_block_range_threshold(0)
}

/// [`fetcher_uncached`] with its plan bound set by the projection break-even
/// alone: `block_range_threshold` stays zero, so an object at or under
/// `break_even` is at or under [`LogSegmentFetcher::plan_whole_object_bound`]
/// and is opened once without a plan read (ADR-2677 decision 2), while routing
/// by `block_range_threshold` alone would plan it.
fn fetcher_sub_break_even(
    store: Arc<dyn ObjectStoreBackend>,
    break_even: u64,
) -> LogSegmentFetcher {
    fetcher_uncached(store).with_projection_break_even_bytes(Some(break_even))
}

fn provider(
    snapshot: Snapshot,
    fetcher: LogSegmentFetcher,
    acc: QueryAccounting,
) -> LogsTableProvider {
    LogsTableProvider::new(
        snapshot,
        TenantHash(TENANT),
        fetcher,
        PhaseAccounting::pooled_over(&acc),
    )
    .with_declared_columns(vec![
        DeclaredColumn::new(CODE_COL, DeclaredType::I64),
        DeclaredColumn::new(SERVICE_COL, DeclaredType::Str),
    ])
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

fn sum_metric(plan: &Arc<dyn ExecutionPlan>, name: &str) -> usize {
    let set = find_scan(plan).metrics().expect("metrics");
    set.iter()
        .filter(|m| m.value().name() == name)
        .map(|m| m.value().as_usize())
        .sum()
}

async fn drain(plan: Arc<dyn ExecutionPlan>) -> usize {
    let batches = collect(plan, Arc::new(TaskContext::default()))
        .await
        .expect("collect");
    batches.iter().map(|b| b.num_rows()).sum()
}

fn has_word(marker: &str) -> Expr {
    has_word_udf().call(vec![col("body"), lit(marker)])
}

/// `code = v`: a point `NumRange` arm keeping the one block whose value is `v`.
fn code_eq(v: i64) -> Expr {
    col(CODE_COL).eq(lit(v))
}

/// `code <= v`: an upper-bounded `NumRange` arm keeping blocks `0..=v`.
fn code_le(v: i64) -> Expr {
    col(CODE_COL).lt_eq(lit(v))
}

/// `has_word(marker) AND "service.name" LIKE '%svc%'`: every record's stream
/// carries the resource `service.name = svc`, so the `Contains` arm keeps
/// every row and the survivors and rows are `has_word(marker)`'s. No tail
/// section decides a `Contains` arm, so the statement keeps the whole-object
/// plan fallback (ADR-5009 decision 1 and its 2026-12-13 amendment plan from
/// tail sections only `has_word` arms with tail-decided arms beside them,
/// such as `code <= 5`). The tests of that fallback's carry (issue #835) use
/// it.
fn has_word_with_contains_arm(marker: &str) -> Vec<Expr> {
    vec![has_word(marker), ident(SERVICE_COL).like(lit("%svc%"))]
}

/// Plan-phase bytes of a `has_word`-only statement over [`build_snapshot`]
/// (ADR-5009 decision 1): one [`SUFFIX_LEN`] probe per segment, which covers
/// the footer, SKIP_IDX, PAGE_DIR and BLOOM of every fixture object, and
/// nothing else.
const HAS_WORD_PLAN_BYTES: u64 = SEGMENTS as u64 * SUFFIX_LEN;

/// Scan-phase bytes of segment 0's block 0 in [`build_snapshot`]: its pages
/// of every projected column, in [`RUNS_PER_REOPENED_SEGMENT`] runs.
/// Measured on version-5 objects; the `body` page (~12.4 KB of
/// incompressible filler) dominates it.
const BLOCK0_SCAN_BYTES_SEG0: u64 = 12_403;

/// The `sub_bound_*` counters of a plan's logs scan, summed over partitions,
/// so a counter recorded once per partition reads too high here.
#[derive(Debug, PartialEq, Eq)]
struct SubBound {
    segments: usize,
    needed: usize,
    plans_skipped: usize,
    plans_kept: usize,
}

/// One measured shape.
struct Shape {
    label: &'static str,
    /// The result rows as rendered table lines (header included), sorted, so
    /// two routes' results compare without depending on partition order.
    row_lines: Vec<String>,
    /// GETs per object key, any range.
    gets_per_key: BTreeMap<String, u64>,
    /// Segments the scan opened without planning them (ADR-2677 decision 2).
    unplanned: usize,
    /// The scan's sub-bound comparison (ADR-5480 decision 7).
    sub_bound: SubBound,
    /// `logs_whole_object_opens` of the accounting handle (issue #2826).
    whole_object_opens: u64,
    acc_objects_touched: u64,
    gets: u64,
    full_gets: u64,
    suffix_gets: u64,
    bytes: u64,
    blocks_scanned: usize,
    blocks_total: usize,
    rows: usize,
    plan_full_reads: usize,
    acc_gets: u64,
    acc_bytes: u64,
    acc_bytes_reused: u64,
    acc_peak_intermediate_bytes: u64,
    /// Store GET requests the fetcher's [`PhaseWireByteCounter`] attributed to
    /// [`QueryPhase::Plan`] (issue #835 attribution): the footer/suffix probe
    /// plus, for an undecidable predicate, the whole-object fallback read --
    /// both issued by `plan_segment`, never by the scan.
    plan_phase_gets: u64,
    /// Store GET requests attributed to [`QueryPhase::Scan`]: the BLOCKS-
    /// section data range (or a whole-object GET) a data read issues to
    /// obtain block data. Zero on the fully-carried path; nonzero once a
    /// segment's carry is dropped and its data read has to fetch block
    /// bytes it can no longer take from the carry (issue #835 follow-up).
    scan_phase_gets: u64,
    /// Store GET requests attributed to [`QueryPhase::Probe`]: a data read's
    /// OWN metadata GETs (suffix probe, footer chase, directories) -- issued
    /// again whenever a segment's carry was dropped and its normal open has
    /// to re-derive that metadata from the wire, since the carry no longer
    /// covers it either.
    probe_phase_gets: u64,
    /// Blocks emitted by the fast columnar path vs. by a row-path reopen
    /// (`LogScanState::ReopenRows`, triggered by a block's `attrs_raw`
    /// overflow page). Both nonzero proves a segment took the columnar path
    /// for part of its blocks and fell back to the row path partway through.
    columnar_batches: usize,
    rowpath_batches: usize,
}

async fn measure(label: &'static str, filters: &[Expr], cache_bytes: u64) -> Shape {
    measure_opt(label, filters, Some(cache_bytes), PARTS).await
}

/// `cache_bytes: None` wires no read cache at all (see [`fetcher_uncached`]).
/// `plan_concurrency` is the provider's `target_partitions`, which this
/// codebase also uses as the plan phase's fetch fan-out (`LogsScanExec`
/// threads one value into both roles); most callers pass [`PARTS`] to keep
/// the two concerns decoupled from a test's assertions, but the issue #835
/// budget test drives it down deliberately.
async fn measure_opt(
    label: &'static str,
    filters: &[Expr],
    cache_bytes: Option<u64>,
    plan_concurrency: usize,
) -> Shape {
    let base = Arc::new(MemoryStore::new());
    let snapshot = build_snapshot(base.as_ref()).await;
    measure_with_snapshot(
        label,
        filters,
        cache_bytes,
        plan_concurrency,
        base,
        snapshot,
    )
    .await
}

/// Same measurement as [`measure_opt`], against a caller-supplied snapshot
/// instead of always building the standard (segment-0-carries-an-extra-marker)
/// corpus -- the issue #835 budget test needs every segment's object the exact
/// same size, which [`build_snapshot`]'s `MARKER_RARE`-on-segment-0 asymmetry
/// does not give it.
async fn measure_with_snapshot(
    label: &'static str,
    filters: &[Expr],
    cache_bytes: Option<u64>,
    plan_concurrency: usize,
    base: Arc<MemoryStore>,
    snapshot: Snapshot,
) -> Shape {
    measure_with_fetcher(
        label,
        filters,
        plan_concurrency,
        base,
        snapshot,
        |store| match cache_bytes {
            Some(bytes) => fetcher(store, bytes),
            None => fetcher_uncached(store),
        },
    )
    .await
}

/// [`measure_with_snapshot`] with the fetcher built by `make_fetcher` over the
/// counting store.
async fn measure_with_fetcher(
    label: &'static str,
    filters: &[Expr],
    plan_concurrency: usize,
    base: Arc<MemoryStore>,
    snapshot: Snapshot,
    make_fetcher: impl FnOnce(Arc<dyn ObjectStoreBackend>) -> LogSegmentFetcher,
) -> Shape {
    let counting = CountingStore::new(base);
    let store: Arc<dyn ObjectStoreBackend> = Arc::clone(&counting) as Arc<dyn ObjectStoreBackend>;
    let acc = QueryAccounting::new();
    let fetch = make_fetcher(store);
    let wire_bytes = fetch.phase_wire_byte_counter();
    let prov = provider(snapshot, fetch, acc.clone());
    let plan = if filters.is_empty() {
        prov.plan(plan_concurrency).expect("plan")
    } else {
        prov.plan_filters(plan_concurrency, filters)
            .expect("plan_filters")
    };
    let batches = collect(Arc::clone(&plan), Arc::new(TaskContext::default()))
        .await
        .expect("collect");
    let rows = batches.iter().map(|b| b.num_rows()).sum();
    let mut row_lines: Vec<String> = pretty_format_batches(&batches)
        .expect("rows render")
        .to_string()
        .lines()
        .filter(|l| l.starts_with("| "))
        .map(str::to_string)
        .collect();
    row_lines.sort();
    let snap = acc.snapshot();
    let phases = wire_bytes.snapshot();
    Shape {
        label,
        row_lines,
        gets_per_key: counting.gets_per_key(),
        unplanned: sum_metric(&plan, "segments_unplanned"),
        sub_bound: SubBound {
            segments: sum_metric(&plan, "sub_bound_segments"),
            needed: sum_metric(&plan, "sub_bound_needed"),
            plans_skipped: sum_metric(&plan, "sub_bound_plans_skipped"),
            plans_kept: sum_metric(&plan, "sub_bound_plans_kept"),
        },
        whole_object_opens: snap.logs_whole_object_opens,
        acc_objects_touched: snap.data_objects_touched,
        gets: counting.gets(),
        full_gets: counting.full_gets(),
        suffix_gets: counting.suffix_gets(),
        bytes: counting.bytes(),
        blocks_scanned: sum_metric(&plan, "blocks_scanned"),
        blocks_total: sum_metric(&plan, "blocks_total"),
        rows,
        plan_full_reads: sum_metric(&plan, "plan_full_reads"),
        acc_gets: snap.s3_requests(AccountedOp::Get),
        acc_bytes: snap.total_s3_bytes(),
        acc_bytes_reused: snap.bytes_reused,
        acc_peak_intermediate_bytes: snap.peak_intermediate_bytes,
        plan_phase_gets: phases.phase_requests(QueryPhase::Plan),
        scan_phase_gets: phases.phase_requests(QueryPhase::Scan),
        probe_phase_gets: phases.phase_requests(QueryPhase::Probe),
        columnar_batches: sum_metric(&plan, "columnar_batches"),
        rowpath_batches: sum_metric(&plan, "rowpath_batches"),
    }
}

fn report(s: &Shape) {
    eprintln!(
        "[{}] gets={} (full={} suffix={}) bytes={} blocks_scanned={}/{} rows={} \
         plan_full_reads={} | accounting: gets={} bytes={} bytes_reused={} \
         peak_intermediate_bytes={} | phases: plan_gets={} probe_gets={} scan_gets={} \
         | path: columnar_batches={} rowpath_batches={}",
        s.label,
        s.gets,
        s.full_gets,
        s.suffix_gets,
        s.bytes,
        s.blocks_scanned,
        s.blocks_total,
        s.rows,
        s.plan_full_reads,
        s.acc_gets,
        s.acc_bytes,
        s.acc_bytes_reused,
        s.acc_peak_intermediate_bytes,
        s.plan_phase_gets,
        s.probe_phase_gets,
        s.scan_phase_gets,
        s.columnar_batches,
        s.rowpath_batches,
    );
}

/// The #761 fix on the selective (q37/q20) shapes: a `NumRange` prune arm the
/// skip index can decide reads only the surviving blocks, not the whole object.
/// The plan phase counts survivors from the skip index (one suffix probe per
/// segment, no whole-object GET), the scan reads only the surviving blocks, and
/// the byte cost is proportional to the surviving fraction rather than equal to
/// a full scan. A shape whose survivors cover >= 75% of a segment still takes
/// the coverage crossover into a whole-object GET, so the crossover is pinned
/// too.
#[tokio::test]
async fn selective_numeric_reads_only_surviving_blocks() {
    // Cache large enough to hold the whole fixture with no eviction, so the
    // deterministic cost is exactly the cold plan + scan reads.
    let cache = 64 << 20;

    let full = measure("full_scan", &[], cache).await;
    // q37: one block per segment survives (8 of 48).
    let q37 = measure("selective_few (q37)", &[code_eq(0)], cache).await;
    // q20: two blocks per segment survive (16 of 48).
    let q20 = measure("selective_third (q20)", &[code_le(1)], cache).await;
    // Five of six blocks per segment survive (40 of 48): above the 0.75
    // coverage crossover, so each scanned segment is still read whole.
    let high = measure("high_coverage (>=75%)", &[code_le(4)], cache).await;
    report(&full);
    report(&q37);
    report(&q20);
    report(&high);

    // QueryAccounting agrees with the raw store counters on both axes.
    for s in [&full, &q37, &q20, &high] {
        assert_eq!(
            s.acc_gets, s.gets,
            "{}: accounting GET count == store GETs",
            s.label
        );
        assert_eq!(
            s.acc_bytes, s.bytes,
            "{}: accounting bytes == store bytes",
            s.label
        );
        assert_eq!(
            s.blocks_total, TOTAL_BLOCKS,
            "{}: blocks_total is the whole snapshot",
            s.label
        );
    }

    // Full scan: #693 whole-segment fast path. One whole-object GET per segment,
    // zero suffix probes, every block scanned. Unchanged by #761.
    assert_eq!(
        full.full_gets, SEGMENTS as u64,
        "full scan: one whole-object GET per segment"
    );
    assert_eq!(full.suffix_gets, 0, "full scan: no suffix probes");
    assert_eq!(
        full.gets, SEGMENTS as u64,
        "full scan: exactly one GET per segment and nothing else"
    );
    assert_eq!(
        full.blocks_scanned, TOTAL_BLOCKS,
        "full scan decodes every block"
    );
    assert_eq!(full.rows, TOTAL_BLOCKS, "full scan returns every record");
    // 630,433 = the eight version-5 objects' bytes exactly (their sizes
    // differ: each block's bloom filter is sized to its own token count). One
    // whole-object GET per segment and nothing else, so this is the object
    // bytes and not a byte more.
    assert_eq!(
        full.bytes, 630_433,
        "full scan reads exactly the object bytes"
    );
    assert_eq!(full.plan_full_reads, 0, "full scan skips the plan phase");

    // q37: the plan phase decides every segment from the skip index (one suffix
    // probe per segment, no whole-object GET, no plan_full_reads), and the scan
    // reads only the one surviving block per segment. NumRange is skip-decidable,
    // so nothing falls back to a whole-object read.
    assert_eq!(
        q37.suffix_gets, SEGMENTS as u64,
        "q37: one plan-phase probe per segment, and the scan reuses the carried \
         footer (no scan-phase probe)"
    );
    assert_eq!(
        q37.full_gets, 0,
        "q37: no whole-object GET anywhere -- the numeric arm pruned the \
         candidate set below the coverage crossover"
    );
    assert_eq!(
        q37.plan_full_reads, 0,
        "q37: the plan phase counted survivors from the skip index, fetching no \
         block"
    );
    // Exact GET count, 40 per 8 segments, 5 per segment:
    // - the plan probe, which carries STREAM_DIR and FIELD_DIR as well as
    //   SKIP_IDX and PAGE_DIR, since both follow PAGE_DIR: the plan decodes all
    //   four directories once per segment (ADR-2414 decision A1) and the scan
    //   reads none of them again;
    // - 4 chunk runs. Under version 4 the surviving block's bytes are one page
    //   per projected column chunk of its row group. At gap 0 they form 6
    //   disjoint runs per segment, because the pruned blocks' pages for the
    //   same column sit between them, and the L0 cap
    //   (`MAX_PAGE_RANGE_GETS_PER_L0_SEGMENT`) bridges the two smallest gaps
    //   to leave 4.
    // Every tail section is absorbed by the probe. No whole-object GET anywhere.
    assert_eq!(q37.gets, 40, "q37: exact GET count with no eviction");
    assert_eq!(
        q37.blocks_scanned, SEGMENTS,
        "q37 decodes exactly one block per segment"
    );
    assert_eq!(q37.rows, SEGMENTS, "q37 returns one record per segment");
    // Bytes proportional to the 8 of 48 surviving blocks (plus per-segment
    // directory reads and 8 suffix probes), a small fraction of a full scan --
    // NOT the full-scan bytes the pre-#761 whole-object read moved. The upper
    // bound fails if the fetch reads whole objects (the flip), the lower bound
    // fails if it somehow reads fewer than the surviving blocks.
    let q37_block_bytes = full.bytes * (SEGMENTS as u64) / (TOTAL_BLOCKS as u64);
    assert!(
        q37.bytes >= q37_block_bytes,
        "q37 reads at least its surviving-block bytes ({} vs {})",
        q37.bytes,
        q37_block_bytes
    );
    // 164,721 = 99,185 chunk-run bytes + 65,536 probe bytes (8 x 8 KiB). The
    // probe carries STREAM_DIR and FIELD_DIR, so no section GET adds to it,
    // where an object with them ahead of BLOCKS adds 672 (8 x (STREAM_DIR 62
    // + FIELD_DIR 22)). The chunk-run
    // term is 99,145 page bytes (the 8 surviving blocks' pages, each with its
    // segment's 6-byte `severity_text` row-group dictionary page; blocks differ
    // slightly in encoded size -- segment 0's surviving block also carries
    // `MARKER_RARE` -- so the term is the measured sum, not blocks x a
    // constant) plus 40 bridged gap bytes: the L0 cap merges one gap per
    // segment, 5 bytes each. The chunk-run term is 15% of the full
    // scan; the probe term is the fixed per-object directory cost, which on
    // this deliberately tiny fixture is 40% of the total and on a production
    // 1.3 MB object is a rounding error.
    assert_eq!(
        q37.bytes, 164_721,
        "q37 moves the surviving blocks' page bytes plus the probe, not the \
         object"
    );
    assert!(
        q37.bytes <= full.bytes * 2 / 5,
        "q37 reads well under a full scan ({} vs {}), proportional to 8/48",
        q37.bytes,
        full.bytes
    );

    // q20: two surviving blocks per segment. Same plan shape as q37; the scan
    // reads twice as many blocks, so more bytes, still far under a full scan.
    assert_eq!(
        q20.suffix_gets, SEGMENTS as u64,
        "q20: one probe per segment"
    );
    assert_eq!(q20.full_gets, 0, "q20: no whole-object GET");
    assert_eq!(q20.plan_full_reads, 0, "q20: skip-index plan");
    // Same shape as q37, 40: per segment the probe and 4 chunk runs. q20's
    // second surviving block per segment is ADJACENT to
    // the first, so its page sits next to the first's in every chunk and the
    // pair coalesces even at gap 0 -- still 6 runs per segment before the L0
    // cap bridges them to 4, so the range count is unchanged and only the
    // bytes grow.
    assert_eq!(q20.gets, 40, "q20: exact GET count with no eviction");
    assert_eq!(
        q20.blocks_scanned,
        SEGMENTS * 2,
        "q20 decodes two blocks per segment"
    );
    assert_eq!(
        q20.rows,
        SEGMENTS * 2,
        "q20 returns two records per segment"
    );
    let q20_block_bytes = full.bytes * (2 * SEGMENTS as u64) / (TOTAL_BLOCKS as u64);
    assert!(
        q20.bytes >= q20_block_bytes,
        "q20 reads at least its surviving-block bytes ({} vs {})",
        q20.bytes,
        q20_block_bytes
    );
    // 263,703 = 198,167 chunk-run bytes + the same 65,536 probe bytes q37
    // pays. The chunk-run term is 198,135 page bytes
    // (16 surviving blocks) plus 32 bridged gap bytes: the L0 cap merges one
    // gap per segment, 4 bytes each. About twice q37's page term, identical
    // fixed term.
    assert_eq!(
        q20.bytes, 263_703,
        "q20 moves about twice q37's page bytes and the same fixed directory bytes"
    );
    assert!(
        q20.bytes <= full.bytes * 3 / 5,
        "q20 reads under a full scan ({} vs {}), proportional to 16/48",
        q20.bytes,
        full.bytes
    );
    assert!(
        q20.bytes > q37.bytes,
        "q20 reads more than q37 ({} vs {}): twice the surviving blocks",
        q20.bytes,
        q37.bytes
    );

    // High coverage (>= 75%): the numeric arm still prunes to five of six
    // blocks, but that clears the 0.75 coverage crossover, so each scanned
    // segment is read WHOLE -- one full GET per segment. The crossover is
    // preserved by #761, not bypassed.
    assert_eq!(
        high.full_gets, SEGMENTS as u64,
        "high coverage: the crossover still reads each scanned segment whole"
    );
    assert_eq!(
        high.plan_full_reads, 0,
        "high coverage: the plan phase is still skip-index only (the crossover \
         is a scan-phase decision)"
    );
    assert_eq!(
        high.blocks_scanned,
        SEGMENTS * 5,
        "high coverage decodes five blocks per segment"
    );
    assert_eq!(high.rows, SEGMENTS * 5, "high coverage returns 40 records");
}

/// A text predicate (`has_word`) is one the skip index cannot decide. Since
/// ADR-5009 decision 1, a statement whose block predicate is `has_word` arms
/// only is planned from each object's footer, directories and BLOOM: the plan
/// reads one suffix probe per segment (which on this fixture holds BLOOM) and
/// no BLOCKS byte, the reader's bloom prune names one surviving block per
/// segment, and the scan reads only that block's projected pages, with no
/// probe of its own because the plan's footer, directories and tail bytes are
/// carried. Before, this test pinned a whole-object plan read per segment
/// (695,969 bytes, `plan_full_reads == SEGMENTS`); the same figures are still
/// pinned here for `has_word` with a `Contains` arm, which keeps that fallback.
#[tokio::test]
async fn text_predicate_falls_back_to_full_object_read() {
    let cache = 64 << 20;
    let text = measure("text_fallback (has_word)", &[has_word(MARKER_FEW)], cache).await;
    report(&text);

    assert_eq!(
        text.plan_full_reads, 0,
        "a has_word-only statement plans from the directories and BLOOM"
    );
    assert_eq!(text.full_gets, 0, "no whole-object GET in either phase");
    assert_eq!(
        (
            text.suffix_gets,
            text.plan_phase_gets,
            text.probe_phase_gets
        ),
        (SEGMENTS as u64, SEGMENTS as u64, 0),
        "one plan probe per segment and none in the scan"
    );
    assert_eq!(
        text.scan_phase_gets,
        RUNS_PER_REOPENED_SEGMENT * SEGMENTS as u64,
        "the scan reads only the surviving block's chunk runs"
    );
    assert_eq!(
        text.blocks_scanned, SEGMENTS,
        "bloom prunes to one block per segment in the plan"
    );
    assert_eq!(text.rows, SEGMENTS, "one matching record per segment");
    // 164,721 = 65,536 plan probe bytes (8 x 8 KiB) + 99,185 bytes of the
    // eight surviving blocks' pages (measured; segment 0's is 12,403).
    assert_eq!(
        text.bytes,
        HAS_WORD_PLAN_BYTES + 99_185,
        "the plan probes plus the surviving blocks' pages"
    );
    assert_eq!(
        (text.acc_bytes_reused, text.acc_peak_intermediate_bytes),
        (HAS_WORD_PLAN_BYTES, HAS_WORD_PLAN_BYTES),
        "no whole object is carried: with PARTS >= SEGMENTS every segment \
         keeps its probed tail and its one open reuses it"
    );

    // The fallback a has_word arm with any other arm keeps. The whole objects
    // are read: bytes ~ a full scan plus the probes. 695,969 = 630,433 object
    // bytes + 65,536 probe bytes (8 x 8 KiB). The 176 FIELD_DIR bytes (8 x 22)
    // this figure carried before #835 were the scan open's, not the plan's:
    // the carry short-circuits that open, so the read goes with it.
    let mixed = measure(
        "text_fallback (has_word and LIKE)",
        &has_word_with_contains_arm(MARKER_FEW),
        cache,
    )
    .await;
    report(&mixed);
    assert_eq!(
        mixed.plan_full_reads, SEGMENTS,
        "every relevant segment's plan phase read the whole object"
    );
    assert_eq!(
        mixed.full_gets, SEGMENTS as u64,
        "the whole-object read the plan fallback issues, one per segment"
    );
    assert_eq!(mixed.blocks_scanned, SEGMENTS);
    assert_eq!(mixed.row_lines, text.row_lines, "the same rows");
    let full = measure("full_scan", &[], cache).await;
    assert_eq!(
        mixed.bytes, 695_969,
        "text fallback: the whole objects plus one plan probe each"
    );
    assert!(
        mixed.bytes >= full.bytes,
        "the fallback still moves the full-object bytes ({} vs {})",
        mixed.bytes,
        full.bytes
    );
    assert!(
        text.bytes * 3 < full.bytes,
        "the has_word-only statement moves under a third of a full scan ({} vs {})",
        text.bytes,
        full.bytes
    );
}

/// The q20 shape under a cache too small to hold the working set: eviction can
/// only add reads, but with #761 no read is a whole object, so the bytes do NOT
/// multiply by the partition count the way the pre-fix whole-object re-reads
/// did. A surviving block's chunk runs can still be fetched once per partition
/// that owns one of the blocks they span; the exact bytes below count that.
#[tokio::test]
async fn selective_third_no_partition_multiplication_under_cache_pressure() {
    let big = measure("q20_big_cache", &[code_le(1)], 64 << 20).await;
    // A cache five times smaller than the fixture's 650 KB of object bytes, so
    // the probe and directory extents really are evicted between the plan pass
    // and the per-partition scans.
    let small = measure("q20_small_cache", &[code_le(1)], 128 << 10).await;
    report(&big);
    report(&small);

    // No whole-object GET under either cache: the numeric arm keeps coverage
    // below the crossover regardless of eviction.
    assert_eq!(big.full_gets, 0, "q20 big cache: no whole-object GET");
    assert_eq!(small.full_gets, 0, "q20 small cache: no whole-object GET");

    // The plan phase's footer is carried in memory, not through the read cache,
    // so eviction cannot make a subset open re-probe: one probe per segment
    // under either cache size.
    assert_eq!(
        small.suffix_gets, SEGMENTS as u64,
        "q20 small cache: still one probe per segment, the carried footer is \
         not cache-resident state"
    );

    // Eviction can only add reads, never remove them.
    assert!(
        small.gets >= big.gets,
        "small cache issues at least as many GETs ({} vs {})",
        small.gets,
        big.gets
    );

    // The decisive #761 bound: the bytes never reach even a single full scan of
    // the objects. The plan phase decodes no block and no GET is a
    // whole-object read (asserted above), so what eviction re-fetches is
    // directory extents and the surviving blocks' chunk runs, not whole
    // objects. So the 17.9 GB > 11.1 GB whole-object re-read amplification the
    // reproduction showed (bytes ~ 3x the object bytes) is gone: bytes stay
    // below one full pass.
    let full = measure("full_scan", &[], 64 << 20).await;
    assert!(
        small.bytes < full.bytes,
        "q20 under pressure moves fewer bytes than a full scan ({} vs {}): \
         no whole-object read, only directory and chunk-run re-fetches",
        small.bytes,
        full.bytes
    );
    // 263,703 with no eviction: the figure
    // `selective_numeric_reads_only_surviving_blocks` decomposes for q20.
    //
    // 263,703 under pressure too =
    //   65,536 (8 plan probes, 8 KiB each)
    // + 198,167 (32 chunk-run GETs: 8 sets of 4 runs, one set per segment,
    //           the same chunk-run bytes as with no eviction -- the striped
    //           route deals a row group whole to one partition, so a segment's
    //           surviving blocks no longer have their runs fetched by two
    //           partitions, and nothing is read twice to be evicted in
    //           between).
    // A numeric-range-only statement plans from its tail sections (ADR-5009,
    // 2026-12-14 amendment), and that plan carries each probe's bytes into
    // the scan in memory, so eviction no longer forces
    // the five 8 KiB probe-window re-reads (40,960 bytes, 304,663 in all) the
    // skip-index plan paid before. Both stay under the 630,433 a full pass
    // moves.
    assert_eq!(big.bytes, 263_703, "q20 with no eviction");
    assert_eq!(
        small.bytes, 263_703,
        "q20 under eviction: the carried tail leaves nothing to re-read"
    );
}

/// Issue #835's attribution fixture, the "prunes nothing" shape: `MARKER_FEW`
/// matches one block in EVERY segment, so nothing is pruned at the segment
/// level and every relevant segment's plan phase falls back to a whole-object
/// read (same predicate as `text_predicate_falls_back_to_full_object_read`
/// above, deliberately, so the two tests are directly comparable).
///
/// Before issue #835's fix, the scan phase re-opened every one of those
/// objects from scratch: `PLAN` issued `SEGMENTS` (8) whole-object GETs,
/// `SCAN` issued `SEGMENTS` (8) more for the identical bytes, `2 * SEGMENTS`
/// (16) total and twice the corpus bytes on the wire -- masked to 8 and one
/// corpus's worth of bytes only when a read cache happened to be wired AND
/// sized larger than the whole corpus (`text_predicate_falls_back_to_full_object_read`'s
/// 64 MiB cache is exactly that masking case; this fixture's corpus is only
/// ~650 KB, so a real deployment's cache is not reliably bigger).
///
/// Since the fix, the plan's fetched bytes are carried forward
/// (`ravel_query::CarriedWholeObject`) into the scan, so the wire cost is
/// `SEGMENTS` (8) GETs and exactly the corpus bytes moved once, identical to
/// the big-cache figures and now true under a cache too small to hold the
/// corpus and with no cache at all. That equality is a property of this
/// fixture, not of the carry: the plan fan-out here covers every segment, so
/// every carry survives. A snapshot with more segments than partitions pays a
/// second read for the surplus, which
/// [`plan_carry_peak_bytes_bounded_by_plan_concurrency`] pins.
///
/// Since ADR-5009 decision 1 a `has_word`-only statement reads no whole
/// object, so this test measures the fallback's carry with
/// [`has_word_with_contains_arm`], which keeps it, and pins the `has_word`-only
/// statement's figures beside it: the same GETs and bytes with a small cache
/// and with none, and no whole-object GET in either.
#[tokio::test]
async fn text_predicate_no_second_wire_read_regardless_of_cache() {
    // Below the ~650 KB corpus: without the carry, at least some plan-phase
    // entries would not survive to be reused by the scan.
    let small = measure_opt(
        "text_fallback (small cache)",
        &has_word_with_contains_arm(MARKER_FEW),
        Some(128 << 10),
        PARTS,
    )
    .await;
    let uncached = measure_opt(
        "text_fallback (no cache)",
        &has_word_with_contains_arm(MARKER_FEW),
        None,
        PARTS,
    )
    .await;
    report(&small);
    report(&uncached);

    for cache in [Some(128 << 10), None] {
        let only = measure_opt("has_word only", &[has_word(MARKER_FEW)], cache, PARTS).await;
        report(&only);
        assert_eq!(
            (only.plan_full_reads, only.full_gets, only.acc_bytes_reused),
            (0, 0, HAS_WORD_PLAN_BYTES),
            "{cache:?}: no whole-object read; each segment's open reuses its \
             carried tail"
        );
        assert_eq!(
            (
                only.plan_phase_gets,
                only.probe_phase_gets,
                only.scan_phase_gets
            ),
            (
                SEGMENTS as u64,
                0,
                RUNS_PER_REOPENED_SEGMENT * SEGMENTS as u64
            ),
            "{cache:?}: one plan probe per segment, the surviving block's runs in the scan"
        );
        assert_eq!(
            only.bytes,
            HAS_WORD_PLAN_BYTES + 99_185,
            "{cache:?}: the figure `text_predicate_falls_back_to_full_object_read` pins"
        );
        assert_eq!(only.row_lines, small.row_lines, "{cache:?}: the same rows");
    }

    for s in [&small, &uncached] {
        assert_eq!(
            s.plan_full_reads, SEGMENTS,
            "{}: every relevant segment's plan phase reads the whole object",
            s.label
        );
        // The exact-count claim this fixture exists to pin: full_gets is
        // SEGMENTS, NOT 2 * SEGMENTS -- the scan issues no whole-object GET of
        // its own, regardless of cache size. (Total `gets` below is
        // 2 * SEGMENTS because the plan phase's suffix probe, not the scan,
        // adds the other half.)
        assert_eq!(
            s.full_gets, SEGMENTS as u64,
            "{}: exactly one whole-object wire GET per segment total -- the \
             plan's carried bytes cover the scan, never a second GET, \
             regardless of cache size",
            s.label
        );
        assert_eq!(
            s.gets,
            2 * SEGMENTS as u64,
            "{}: one suffix probe plus one whole-object GET per segment, and \
             nothing beyond that -- the scan adds no GET of any shape",
            s.label
        );
        // 695,969: identical to the big-cache figure
        // (`text_predicate_falls_back_to_full_object_read`), proving the byte
        // cost no longer depends on cache size.
        assert_eq!(
            s.bytes, 695_969,
            "{}: exactly the corpus bytes plus the fixed per-segment plan \
             overhead, moved once, never twice",
            s.label
        );
        assert_eq!(
            s.acc_bytes, s.bytes,
            "{}: accounting wire-bytes agrees with the raw store bytes",
            s.label
        );
        assert_eq!(
            s.acc_gets, s.gets,
            "{}: accounting GET count agrees with the raw store GETs -- the \
             reused read is not double-counted as a second GET",
            s.label
        );
        assert_eq!(
            s.blocks_scanned, SEGMENTS,
            "{}: bloom still prunes to one block per segment at decode",
            s.label
        );
        assert_eq!(
            s.rows, SEGMENTS,
            "{}: one matching record per segment",
            s.label
        );
        // 630,433: the whole corpus (see `full.bytes` in the sibling test),
        // charged as reused rather than folded into the GET-bytes figure the
        // plan phase already recorded -- the truthful-accounting deliverable.
        assert_eq!(
            s.acc_bytes_reused, 630_433,
            "{}: the scan's reuse of every carried whole object is charged via \
             bytes_reused, not silently absorbed into acc_bytes",
            s.label
        );
        // Per-phase attribution (issue #835 follow-up, finding 3a): this test
        // drives `plan_concurrency == PARTS == SEGMENTS`, so the carry budget
        // never drops a single segment -- every whole-object read the plan
        // phase issues survives to be reused, and the scan phase issues no
        // store GET of any shape. `plan_phase_gets` equals `s.gets` in full:
        // both the suffix probe AND the undecidable predicate's whole-object
        // fallback are plan-phase GETs (`ravel_query::QueryPhase::Plan`),
        // never the scan's.
        assert_eq!(
            s.plan_phase_gets, s.gets,
            "{}: with an unbudgeted carry, every store GET (suffix probe and \
             whole-object fallback alike) is attributed to the plan phase",
            s.label
        );
        assert_eq!(
            s.scan_phase_gets, 0,
            "{}: the scan phase reuses every carried whole object and issues \
             zero store GETs of its own",
            s.label
        );
    }
}

/// Issue #835, the q37-style "prunes most" shape: `MARKER_RARE` is confined to
/// one block of one segment out of `SEGMENTS`. Since ADR-5009 decision 1 the
/// plan reads one suffix probe per segment (which holds BLOOM here) and the
/// bloom prune leaves one survivor in segment 0 and none elsewhere, so the
/// scan opens only segment 0 and reads only its surviving block's pages,
/// with no probe of its own. Before, every segment's plan read the whole
/// object (`plan_full_reads == SEGMENTS`, `SEGMENTS` whole-object GETs) and
/// the scan reused segment 0's carried 78,744 bytes; the plan now moves
/// `SEGMENTS * SUFFIX_LEN` bytes instead of the corpus, and the scan adds
/// `RUNS_PER_REOPENED_SEGMENT` range GETs.
#[tokio::test]
async fn text_predicate_prunes_most_scan_adds_no_gets() {
    let cache = 128 << 10; // below the ~650 KB corpus
    let s = measure(
        "text_fallback (prunes most)",
        &[has_word(MARKER_RARE)],
        cache,
    )
    .await;
    report(&s);

    assert_eq!(
        (s.plan_full_reads, s.full_gets),
        (0, 0),
        "no segment's plan reads the whole object, and neither does the scan"
    );
    assert_eq!(
        (s.suffix_gets, s.plan_phase_gets, s.probe_phase_gets),
        (SEGMENTS as u64, SEGMENTS as u64, 0),
        "one plan probe per segment; the scan probes nothing"
    );
    assert_eq!(
        s.scan_phase_gets, RUNS_PER_REOPENED_SEGMENT,
        "the scan opens only segment 0 and reads its surviving block's runs"
    );
    assert_eq!(
        s.gets,
        SEGMENTS as u64 + RUNS_PER_REOPENED_SEGMENT,
        "no GET of any other shape"
    );
    assert_eq!(
        s.blocks_scanned, 1,
        "only the one segment carrying the marker survives"
    );
    assert_eq!(s.rows, 1, "exactly one matching record, from segment 0");
    // 77,939 = 65,536 plan probe bytes + 12,403 bytes of segment 0's block 0.
    assert_eq!(
        s.bytes,
        HAS_WORD_PLAN_BYTES + BLOCK0_SCAN_BYTES_SEG0,
        "the plan probes plus one block's pages"
    );
    assert_eq!(
        (s.acc_bytes_reused, s.acc_peak_intermediate_bytes),
        (SUFFIX_LEN, SUFFIX_LEN),
        "no whole object is carried, and only segment 0, the one a partition \
         opens, keeps its probed tail"
    );
}

/// Issue #835's memory-bound requirement, honestly measured: peak carried-
/// whole-object bytes retained at the plan barrier is bounded by
/// `plan_concurrency` (in OBJECT COUNT), not by corpus size. As each
/// `plan_segment` future completes (`buffer_unordered(plan_concurrency)`,
/// completion order, not segment order), the first `plan_concurrency`
/// arrivals to produce a carried whole object keep it; every later arrival
/// has its `whole_object` forced to `None` before it is stored, so that
/// segment's scan pays a real wire GET, exactly as it did before #835.
///
/// This fixture uses [`build_snapshot_uniform`] rather than the standard
/// [`build_snapshot`]: every one of its `SEGMENTS` (8) objects is the exact
/// same stored size `S` (no segment-conditional `MARKER_RARE`), so the
/// dropped/retained split can be pinned as an exact byte sum (`2 * S`)
/// instead of an inequality. `MARKER_FEW` is present in every segment's block
/// 0, so (like the "prunes nothing" fixture above) nothing is pruned at the
/// segment level and every segment's plan phase falls back to a whole-object
/// read -- all 8 are candidates for the carry, only `plan_concurrency` (2) of
/// them survive it.
///
/// The barrier itself is unchanged: no partition drains any block until
/// every segment's survivor count is known (ADR-0102's flattened
/// block-striping assignment needs all of them at once), so this test does
/// not claim the barrier waits any less long -- only that what it retains
/// meanwhile no longer scales with corpus size.
///
/// The carry exists only above the plan bound (ADR-2677 decision 2): the
/// fetcher here sets the bound to 0 so every object is planned. The second
/// half runs the same query with the bound at exactly `S`, where no object is
/// planned, and asserts no key is GET twice and nothing is carried.
///
/// Since ADR-5009 decision 1 a `has_word`-only statement is planned from the
/// directories and BLOOM and carries no whole object, so the budget is
/// measured with [`has_word_with_contains_arm`] (same survivors and rows), and
/// the `has_word`-only statement is pinned beside it: the same cap keeps the
/// tail bytes of `BUDGET` segments and no more.
#[tokio::test]
async fn plan_carry_peak_bytes_bounded_by_plan_concurrency() {
    const BUDGET: usize = 2;

    let base = Arc::new(MemoryStore::new());
    let snapshot = build_snapshot_uniform(base.as_ref()).await;
    let object_size = snapshot.segments[0].object_size;
    assert!(
        snapshot
            .segments
            .iter()
            .all(|seg| seg.object_size == object_size),
        "fixture precondition: every uniform-fixture segment is the exact \
         same stored size"
    );

    // `has_word_with_contains_arm`: a `has_word`-only statement reads no
    // whole object since ADR-5009 decision 1 (pinned below), and this budget
    // is measured on the fallback that remains.
    let only = measure_with_snapshot(
        "has_word only (no carry)",
        &[has_word(MARKER_FEW)],
        None,
        BUDGET,
        Arc::clone(&base),
        snapshot.clone(),
    )
    .await;
    report(&only);
    // The same cap bounds the sections carry: `BUDGET` segments keep their
    // probed tail (BLOOM sits inside the `SUFFIX_LEN` probe on this
    // fixture), each opened once; the rest read their trailer and BLOOM in
    // the scan, two Probe-phase GETs each.
    let kept = BUDGET as u64 * SUFFIX_LEN;
    assert_eq!(
        (
            only.plan_full_reads,
            only.acc_bytes_reused,
            only.acc_peak_intermediate_bytes
        ),
        (0, kept, kept),
        "a has_word-only plan reads no whole object and retains only the \
         first BUDGET segments' tails"
    );
    assert_eq!(
        (only.plan_phase_gets, only.probe_phase_gets),
        (SEGMENTS as u64, 2 * (SEGMENTS - BUDGET) as u64),
        "one plan probe per segment; a segment past the cap reads its \
         trailer and BLOOM in the scan"
    );

    let s = measure_with_snapshot(
        "text_fallback (budgeted carry)",
        &has_word_with_contains_arm(MARKER_FEW),
        None,
        BUDGET,
        base,
        snapshot,
    )
    .await;
    report(&s);
    assert_eq!(s.row_lines, only.row_lines, "the same rows");

    assert_eq!(
        s.plan_full_reads, SEGMENTS,
        "every relevant segment's plan phase reads the whole object, \
         regardless of whether the budget later lets it keep those bytes"
    );
    assert_eq!(
        s.blocks_scanned, SEGMENTS,
        "MARKER_FEW survives one block in every segment, so the scan opens \
         all SEGMENTS segments"
    );
    assert_eq!(s.rows, SEGMENTS, "one matching record per segment");

    // Exactly `BUDGET` (2) carried whole objects reused by the scan, never
    // more: `2 * S`, not an approximation and not the corpus.
    assert_eq!(
        s.acc_bytes_reused,
        BUDGET as u64 * object_size,
        "exactly BUDGET carried whole objects are reused by the scan -- the \
         other SEGMENTS - BUDGET segments pay a real wire re-fetch instead"
    );
    // The deliverable this test exists to pin: peak intermediate bytes is
    // `BUDGET * S`, never the corpus (`SEGMENTS * S`).
    assert_eq!(
        s.acc_peak_intermediate_bytes,
        BUDGET as u64 * object_size,
        "peak carried-whole-object bytes at the plan barrier is bounded by \
         plan_concurrency (in object count), not by corpus size"
    );

    // Wire-GET accounting: the plan phase issues one suffix probe and one
    // whole-object read per segment regardless of the carry budget (the read
    // already happened before the budget decides whether to keep it), so
    // `plan_phase_gets` is `2 * SEGMENTS` unconditionally. The scan phase
    // then re-fetches the `SEGMENTS - BUDGET` segments the budget dropped,
    // each with its own ranged read of its projected chunk runs, and reuses
    // the other `BUDGET` segments' carried bytes for free.
    assert_eq!(
        s.plan_phase_gets,
        2 * SEGMENTS as u64,
        "plan phase: one suffix probe plus one whole-object read per \
         segment, unaffected by the carry budget"
    );
    // Each of the SEGMENTS - BUDGET (6) dropped segments falls back to a
    // normal (uncarried) segment open: one data read whose own metadata GET
    // (the suffix probe, `QueryPhase::Probe`) precedes its block-data range
    // read (`QueryPhase::Scan`). The front directories are not fetched again:
    // the plan phase decoded them and the open takes them from the carried
    // directories (ADR-2414 decision A1). 1 probe GET and
    // `RUNS_PER_REOPENED_SEGMENT` scan GETs per dropped segment (measured
    // directly, not derived).
    assert_eq!(
        s.probe_phase_gets,
        (SEGMENTS - BUDGET) as u64,
        "probe phase: each of the SEGMENTS - BUDGET segments the carry \
         budget dropped re-derives its own open metadata from the wire"
    );
    assert_eq!(
        s.scan_phase_gets,
        RUNS_PER_REOPENED_SEGMENT * (SEGMENTS - BUDGET) as u64,
        "scan phase: exactly RUNS_PER_REOPENED_SEGMENT block-data wire GETs \
         per segment the budget dropped, zero for the BUDGET segments whose \
         carry survived"
    );
    assert_eq!(
        s.gets,
        s.plan_phase_gets + s.probe_phase_gets + s.scan_phase_gets,
        "the counting store's raw total agrees with the per-phase split \
         (no bytes land in QueryPhase::Resolve on this read path)"
    );
    assert_eq!(
        s.acc_gets, s.gets,
        "accounting GET count agrees with the raw store GETs"
    );

    // The same query with the plan bound at exactly `S`: every object is at
    // the bound, so none is planned and none is carried. Each object is GET
    // once, whole, by the partition that owns it.
    let base = Arc::new(MemoryStore::new());
    let snapshot = build_snapshot_uniform(base.as_ref()).await;
    assert_eq!(
        snapshot.segments[0].object_size, object_size,
        "the rebuilt uniform fixture has the same object size"
    );
    let at_bound = measure_with_fetcher(
        "text_fallback (objects at the plan bound)",
        &[has_word(MARKER_FEW)],
        BUDGET,
        base,
        snapshot,
        |store| fetcher_sub_break_even(store, object_size),
    )
    .await;
    report(&at_bound);
    assert_eq!(
        at_bound.gets_per_key.len(),
        SEGMENTS,
        "every object is read: {:?}",
        at_bound.gets_per_key
    );
    assert!(
        at_bound.gets_per_key.values().all(|&n| n == 1),
        "no second GET of the same key for an object at the bound: {:?}",
        at_bound.gets_per_key
    );
    assert_eq!(
        (at_bound.gets, at_bound.full_gets),
        (SEGMENTS as u64, SEGMENTS as u64),
        "one whole-object GET per object and nothing else"
    );
    assert_eq!(
        at_bound.bytes,
        SEGMENTS as u64 * object_size,
        "the wire carries the corpus exactly once"
    );
    assert_eq!(
        (at_bound.plan_phase_gets, at_bound.plan_full_reads),
        (0, 0),
        "no plan read for an object at the bound"
    );
    assert_eq!(
        at_bound.unplanned, SEGMENTS,
        "every object at the bound is opened without a plan"
    );
    assert_eq!(
        (
            at_bound.acc_bytes_reused,
            at_bound.acc_peak_intermediate_bytes
        ),
        (0, 0),
        "nothing is carried, so nothing is reused or retained at a barrier"
    );
    assert_eq!(at_bound.rows, SEGMENTS, "one matching record per segment");
    assert_eq!(
        at_bound.row_lines, s.row_lines,
        "the unplanned route returns the planned route's rows"
    );
    assert_eq!(
        (at_bound.acc_gets, at_bound.acc_bytes),
        (at_bound.gets, at_bound.bytes),
        "accounting agrees with the raw store counters"
    );
}

/// ADR-2677 decision 2 on the q20 shape (an I64 equality the skip index
/// decides): when every object is under the projection break-even, the scan
/// opens each one once and prunes blocks from the directory it already holds,
/// instead of a suffix probe in the plan phase followed by the scan's own
/// reads. The planned route over the same corpus is measured beside it, both
/// to pin what the bound saves and to compare rows.
///
/// The scan skips the plan only when it holds at least as many sub-bound
/// segments as partitions, so the fixture asks for fewer partitions than its
/// segments, as on any corpus larger than the plan fan-out. Three partitions
/// over eight segments give unequal round-robin shares (3, 3 and 2), so a
/// routing decision taken per partition would disagree across partitions and
/// read an object twice.
#[tokio::test]
async fn sub_break_even_segments_are_read_once() {
    const BREAK_EVEN: u64 = 1 << 20;
    const PLAN_CONCURRENCY: usize = 3;
    const _: () = assert!(SEGMENTS >= PLAN_CONCURRENCY);
    let filters = [code_eq(2)];

    let base = Arc::new(MemoryStore::new());
    let snapshot = build_snapshot(base.as_ref()).await;
    let corpus: u64 = snapshot.segments.iter().map(|s| s.object_size).sum();
    assert!(
        snapshot
            .segments
            .iter()
            .all(|seg| seg.object_size <= BREAK_EVEN),
        "fixture precondition: every object is under the break-even"
    );
    let unplanned = measure_with_fetcher(
        "q20 equality (sub-break-even, unplanned)",
        &filters,
        PLAN_CONCURRENCY,
        base,
        snapshot,
        |store| fetcher_sub_break_even(store, BREAK_EVEN),
    )
    .await;

    let base = Arc::new(MemoryStore::new());
    let snapshot = build_snapshot(base.as_ref()).await;
    let mut bloom_bytes = 0u64;
    for seg in &snapshot.segments {
        let obj = base
            .get(&seg.data_object_key, GetRange::Full)
            .await
            .expect("get")
            .data;
        bloom_bytes += ravel_logseg::footer::open(&obj)
            .expect("footer")
            .section(ravel_logseg::footer::kind::BLOOM)
            .expect("BLOOM")
            .len;
    }
    let planned = measure_with_snapshot(
        "q20 equality (planned)",
        &filters,
        None,
        PLAN_CONCURRENCY,
        base,
        snapshot,
    )
    .await;
    report(&unplanned);
    report(&planned);

    assert_eq!(
        unplanned.gets_per_key.len(),
        SEGMENTS,
        "every object is read: {:?}",
        unplanned.gets_per_key
    );
    assert!(
        unplanned.gets_per_key.values().all(|&n| n == 1),
        "at most one GET per object: {:?}",
        unplanned.gets_per_key
    );
    assert_eq!(
        (unplanned.gets, unplanned.full_gets, unplanned.suffix_gets),
        (SEGMENTS as u64, SEGMENTS as u64, 0),
        "one whole-object GET per object, no suffix probe"
    );
    assert_eq!(
        (unplanned.bytes, corpus),
        (630_433, 630_433),
        "the wire carries each object exactly once"
    );
    assert!(
        unplanned.bytes * 100 <= corpus * 105,
        "at most 1.05x corpus bytes on the wire"
    );
    assert_eq!(
        (unplanned.plan_phase_gets, unplanned.plan_full_reads),
        (0, 0),
        "no plan read for a sub-break-even object"
    );
    assert_eq!(
        (
            unplanned.acc_bytes_reused,
            unplanned.acc_peak_intermediate_bytes
        ),
        (0, 0),
        "no plan read is carried into the scan"
    );
    assert_eq!(
        unplanned.unplanned, SEGMENTS,
        "every sub-break-even object takes the unplanned route"
    );
    assert_eq!(
        unplanned.sub_bound,
        SubBound {
            segments: SEGMENTS,
            needed: PLAN_CONCURRENCY,
            plans_skipped: 1,
            plans_kept: 0,
        },
        "one scan compared its 8 sub-bound objects with its 3 partitions, once"
    );
    assert_eq!(
        unplanned.whole_object_opens, SEGMENTS as u64,
        "each unplanned open is recorded as a whole-object open"
    );
    assert_eq!(
        unplanned.acc_objects_touched, SEGMENTS as u64,
        "each object is recorded as touched once, by its owner"
    );
    assert_eq!(
        (unplanned.blocks_scanned, unplanned.blocks_total),
        (SEGMENTS, TOTAL_BLOCKS),
        "the equality keeps one block per segment, pruned from the directory \
         the open already holds"
    );
    assert_eq!(unplanned.rows, SEGMENTS, "one matching record per segment");
    assert_eq!(
        (unplanned.acc_gets, unplanned.acc_bytes),
        (unplanned.gets, unplanned.bytes),
        "accounting agrees with the raw store counters"
    );

    assert_eq!(planned.unplanned, 0, "bound 0 plans every object");
    assert_eq!(
        (planned.sub_bound, planned.whole_object_opens),
        (
            SubBound {
                segments: 0,
                needed: 0,
                plans_skipped: 0,
                plans_kept: 0,
            },
            0
        ),
        "a scan with no sub-bound segment reports no comparison"
    );
    assert_eq!(planned.rows, SEGMENTS, "planned: one record per segment");
    assert_eq!(
        unplanned.row_lines, planned.row_lines,
        "both routes return the same rows"
    );
    // The planned route, per object: one plan-phase GET (the suffix probe,
    // which carries STREAM_DIR and FIELD_DIR after PAGE_DIR) and four
    // block-data GETs. The I64 equality is a range arm, which BLOOM cannot
    // answer, so neither the plan nor the open fetches BLOOM. The statement
    // plans from its tail sections (ADR-5009, 2026-12-14 amendment), so the
    // first PLAN_CONCURRENCY (3) objects to plan carry their tail bytes into
    // the scan, whose open issues no metadata GET for them; the other five
    // issue one each. That carry is the 3 GETs and 660 bytes this route moves
    // under the skip-index plan it took before, 48 GETs and 166,426 bytes.
    // Fewer bytes than the corpus, more than five times the requests.
    assert_eq!(
        (
            planned.gets,
            planned.plan_phase_gets,
            planned.probe_phase_gets,
            planned.scan_phase_gets,
            planned.bytes
        ),
        (45, 8, 5, 32, 165_766),
        "planned route cost on the same corpus"
    );
    assert_eq!(
        (SEGMENTS as u64, bloom_bytes),
        (8, 30_624),
        "one BLOOM GET per object and the corpus's BLOOM bytes are what the \
         open no longer fetches"
    );
}

/// The mirror of [`sub_break_even_segments_are_read_once`]: a scan with fewer
/// sub-bound segments than partitions keeps planning them, the route that
/// stripes their blocks across partitions when a read cache is wired
/// (ADR-0102). The same corpus and fetcher run at exactly `SEGMENTS`
/// partitions, the largest count that still skips the plan, and at one more,
/// which plans every object. A
/// read cache is wired because an un-cached scan caps its partitions at the
/// segment count, so it never has more partitions than sub-bound segments
/// when every segment is sub-bound.
#[tokio::test]
async fn fewer_sub_break_even_segments_than_partitions_keep_the_plan() {
    const BREAK_EVEN: u64 = 1 << 20;
    const CACHE_BYTES: u64 = 64 << 20;
    let filters = [code_eq(2)];
    let run = |label: &'static str, partitions: usize| {
        let filters = filters.clone();
        async move {
            let base = Arc::new(MemoryStore::new());
            let snapshot = build_snapshot(base.as_ref()).await;
            assert!(
                snapshot
                    .segments
                    .iter()
                    .all(|seg| seg.object_size <= BREAK_EVEN),
                "fixture precondition: every object is under the break-even"
            );
            measure_with_fetcher(label, &filters, partitions, base, snapshot, |store| {
                fetcher(store, CACHE_BYTES).with_projection_break_even_bytes(Some(BREAK_EVEN))
            })
            .await
        }
    };
    let at_count = run("q20 equality (partitions == sub-bound segments)", SEGMENTS).await;
    let above = run(
        "q20 equality (partitions > sub-bound segments)",
        SEGMENTS + 1,
    )
    .await;
    report(&at_count);
    report(&above);

    assert_eq!(
        at_count.unplanned, SEGMENTS,
        "as many sub-bound segments as partitions: none is planned"
    );
    assert_eq!(
        (at_count.plan_phase_gets, at_count.plan_full_reads),
        (0, 0),
        "no plan read at the partition count"
    );
    assert_eq!(
        (at_count.gets, at_count.full_gets, at_count.bytes),
        (SEGMENTS as u64, SEGMENTS as u64, 630_433),
        "one whole-object GET per object, the corpus exactly once"
    );

    assert_eq!(
        above.unplanned, 0,
        "fewer sub-bound segments than partitions: every one is planned"
    );
    assert_eq!(
        (at_count.sub_bound, above.sub_bound),
        (
            SubBound {
                segments: SEGMENTS,
                needed: SEGMENTS,
                plans_skipped: 1,
                plans_kept: 0,
            },
            SubBound {
                segments: SEGMENTS,
                needed: SEGMENTS + 1,
                plans_skipped: 0,
                plans_kept: 1,
            }
        ),
        "the same 8 objects against 8 partitions, then against 9"
    );
    assert_eq!(
        (at_count.whole_object_opens, above.whole_object_opens),
        (SEGMENTS as u64, 0),
        "only the unplanned route's opens are whole-object opens"
    );
    // The planned route here: the plan reads each object whole, once, and
    // carries it, since the carry budget (the partition count) exceeds the
    // segment count, so the scan issues no GET of its own.
    assert_eq!(
        (
            above.gets,
            above.plan_phase_gets,
            above.scan_phase_gets,
            above.plan_full_reads,
            above.bytes,
            above.acc_bytes_reused
        ),
        (8, 8, 0, SEGMENTS, 630_433, 630_433),
        "planned route cost with more partitions than sub-bound segments"
    );
    assert_eq!(
        above.row_lines, at_count.row_lines,
        "both routes return the same rows"
    );
    assert_eq!(above.rows, SEGMENTS, "one matching record per segment");
}

/// The result rows (as `(ts, code)`) and `stats.pruning` of `sql`, run by a
/// real `SqlExecutor` with `partitions` partitions and a read cache over
/// [`SEGMENTS`] published objects holding [`record`]'s rows. Every object is
/// under the default plan bound.
async fn run_published(sql: &str, partitions: usize) -> (Vec<(i64, i64)>, serde_json::Value) {
    let tenant = TenantId::new("plan-route-5489".to_string());
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    for seg in 0..SEGMENTS {
        let recs: Vec<LogRecord> = (0..BLOCKS_PER_SEG).map(|b| record(seg, b)).collect();
        let seq = seg as u64 + 1;
        let mut id = identity(seq);
        id.tenant_hash = tenant.hash().0;
        let mut w = RlogWriter::new(one_record_blocks(), id);
        for r in &recs {
            w.push(r.clone()).expect("push");
        }
        let bytes = w.finish().expect("finish");
        let (min, max) = (recs[0].ts_ns, recs[BLOCKS_PER_SEG - 1].ts_ns);
        let rec = commit_record::build(NewCommitRecord {
            tenant_hash: tenant.hash(),
            signal: Signal::Logs,
            shard: 0,
            writer_id: Uuid::from_u128(5_489),
            writer_epoch: 1,
            writer_seq: seq,
            object_size: bytes.len() as u64,
            content_hash: *blake3::hash(&bytes).as_bytes(),
            sample_count: recs.len() as u64,
            series_count: 1,
            min_event_ts_ns: min,
            max_event_ts_ns: max,
            min_ingest_ts_ns: min,
            max_ingest_ts_ns: max,
            segment_format_version: u32::from(ravel_logseg::footer::VERSION),
            created_unix_ns: 10,
            ingest_hour_bucket: 0,
        })
        .expect("valid logs commit record");
        let key = keys::reconstruct_data_key(&rec).expect("logs data key");
        store
            .put(&key, bytes::Bytes::from(bytes), PutOptions::default())
            .await
            .expect("put rlog object");
        publish::publish(store.as_ref(), &rec, &RetryPolicy::default())
            .await
            .expect("publish logs commit record");
    }
    let mut config = SqlConfig::default();
    config.engine.sql_partition_count = Some(partitions);
    let outcome = SqlExecutor::new(
        Arc::new(Catalog::new(Arc::clone(&store), CatalogConfig::default()).expect("catalog")),
        SegmentFetcher::new(Arc::clone(&store)),
        LogSegmentFetcher::new(Arc::clone(&store)).with_cache(read_cache(64 << 20)),
        SpanSegmentFetcher::new(Arc::clone(&store)),
        config,
        1 << 30,
    )
    .with_declared_column_source(Arc::new(StaticDeclaredColumns::new(vec![
        DeclaredColumn::new(CODE_COL, DeclaredType::I64),
        DeclaredColumn::new(SERVICE_COL, DeclaredType::Str),
    ])))
    .execute(
        tenant.hash(),
        &SqlRequest {
            sql: sql.to_string(),
            window: TimeRange {
                start_ns: 0,
                end_ns: 1_000_000_000,
            },
            window_defaulted: false,
            min_tokens: Vec::new(),
            now_ns: 1_000_000_000,
            deadline: std::time::Duration::from_secs(30),
            row_window: false,
            max_rows: None,
            budgets: None,
        },
    )
    .await
    .unwrap_or_else(|e| panic!("{sql} executes: {e}"));
    let json = outcome.output.to_json().expect("rows render");
    let rows = json["rows"]
        .as_array()
        .expect("rows array")
        .iter()
        .map(|row| {
            (
                row[0].as_i64().expect("ts is an integer"),
                row[1].as_i64().expect("code is an integer"),
            )
        })
        .collect();
    (rows, ravel_sql::stats_json::pruning_json(&outcome.stats))
}

/// ADR-5480 decision 7: what a `LIMIT` statement's scan reports it carried,
/// and the route it took, in `stats.pruning`. The objects hold disjoint `ts`
/// ranges.
///
/// With no `ORDER BY`, an I64 key equality leaves no `FilterExec` above the
/// scan, so the `LIMIT` reaches it as a pushed fetch; a Str key equality keeps
/// its `FilterExec`, so the scan carries the limit hint instead. The limit is
/// below the objects' 48 rows, so one sub-bound object is enough for either one
/// at every partition count (ADR-2677, limited-scan amendment). `ORDER BY ts DESC LIMIT`
/// carries neither: its scan is on the threshold route, where one sub-bound
/// object is enough, or on the fast path once there is an object per
/// partition.
#[tokio::test]
async fn limit_statements_report_the_limit_and_route_their_scan_carried() {
    const I64_KEY: &str = "SELECT ts, code FROM logs WHERE code = 2 LIMIT 3";
    const STR_KEY: &str = r#"SELECT ts, code FROM logs WHERE "service.name" = 'svc' LIMIT 3"#;
    const TOPK: &str = "SELECT ts, code FROM logs ORDER BY ts DESC LIMIT 3";
    const KEYED_TOPK: &str = "SELECT ts, code FROM logs WHERE code = 2 ORDER BY ts DESC LIMIT 3";
    const KEYS: [&str; 8] = [
        "subBoundSegments",
        "subBoundNeeded",
        "subBoundPlansSkipped",
        "subBoundPlansKept",
        "scansWithFetch",
        "scansWithLimitHint",
        "thresholdRouteScans",
        "fastPathScans",
    ];
    for (sql, partitions, expected) in [
        (
            "SELECT ts, code FROM logs LIMIT 3",
            8,
            [0, 0, 0, 0, 1, 0, 0, 1],
        ),
        (I64_KEY, 8, [8, 1, 1, 0, 1, 0, 0, 0]),
        (I64_KEY, 9, [8, 1, 1, 0, 1, 0, 0, 0]),
        (STR_KEY, 8, [8, 1, 1, 0, 0, 1, 0, 0]),
        (STR_KEY, 9, [8, 1, 1, 0, 0, 1, 0, 0]),
        (TOPK, 8, [0, 0, 0, 0, 0, 0, 0, 1]),
        (TOPK, 9, [8, 1, 1, 0, 0, 0, 1, 0]),
        (KEYED_TOPK, 9, [8, 1, 1, 0, 0, 0, 1, 0]),
    ] {
        let (rows, pruning) = run_published(sql, partitions).await;
        let reported = KEYS.map(|key| pruning[key].as_u64().expect("a count"));
        assert_eq!(reported, expected, "{sql} at {partitions}: {KEYS:?}");

        let last = (SEGMENTS as i64 - 1) * 1_000_000;
        match sql {
            TOPK => assert_eq!(rows, [(last + 5, 5), (last + 4, 4), (last + 3, 3)]),
            KEYED_TOPK => assert_eq!(
                rows,
                [
                    (last + 2, 2),
                    (last - 1_000_000 + 2, 2),
                    (last - 2_000_000 + 2, 2)
                ]
            ),
            // Which rows a LIMIT with no ORDER BY returns depends on the
            // partitions' order, so each is checked as a fixture row.
            _ => {
                let distinct: std::collections::BTreeSet<_> = rows.iter().collect();
                assert_eq!((rows.len(), distinct.len()), (3, 3), "{sql}: {rows:?}");
                assert!(
                    rows.iter().all(|&(ts, code)| ts % 1_000_000 == code
                        && (0..=last + 5).contains(&ts)
                        && (sql != I64_KEY || code == 2)),
                    "{sql}: {rows:?}"
                );
            }
        }
    }
}

/// Issue #835 follow-up (finding 3): the carry budget must not be spent on a
/// segment `PlanCounts::publish` was always going to drop for having zero surviving
/// blocks -- that would retain bytes no partition ever reuses while starving
/// a segment that would have used the slot.
///
/// [`build_snapshot_uniform_first_zero_survivor`] gives segment 0 no
/// `MARKER_FEW` anywhere, so its plan phase still pays the whole-object
/// fallback read (the skip index cannot decide the predicate without
/// reading) but finds zero survivors; segments 1..`SEGMENTS` are otherwise
/// identical to [`build_snapshot_uniform`] and each keep one surviving
/// block. `plan_concurrency` (`BUDGET`, 2) is small enough, and completion
/// order in this single-threaded fixture matches segment order closely
/// enough, that segment 0 is always the first `plan_segment` future to
/// complete: before this fix, its budget slot would be wasted and only
/// `BUDGET - 1` real segments would be carried; after it, segment 0 is
/// skipped for having no survivors and the full `BUDGET` real segments (1
/// and 2) are carried.
///
/// Since ADR-5009 decision 1 a `has_word`-only statement carries no whole
/// object, so the budget is measured with [`has_word_with_contains_arm`] (same
/// survivors and rows), and the `has_word`-only statement is pinned beside it.
#[tokio::test]
async fn plan_carry_skips_zero_survivor_segment_budget() {
    const BUDGET: usize = 2;

    let base = Arc::new(MemoryStore::new());
    let snapshot = build_snapshot_uniform_first_zero_survivor(base.as_ref()).await;
    let object_size = snapshot.segments[1].object_size;
    assert!(
        snapshot.segments[1..]
            .iter()
            .all(|seg| seg.object_size == object_size),
        "fixture precondition: every marker-carrying segment (1..SEGMENTS) is \
         the exact same stored size"
    );

    // `has_word_with_contains_arm`: a `has_word`-only statement reads no
    // whole object since ADR-5009 decision 1 (pinned below), so the budget
    // is measured on the fallback that remains.
    let only = measure_with_snapshot(
        "has_word only (zero-survivor segment)",
        &[has_word(MARKER_FEW)],
        None,
        BUDGET,
        Arc::clone(&base),
        snapshot.clone(),
    )
    .await;
    report(&only);
    // The tail carry skips the zero-survivor segment as the whole-object
    // carry does: BUDGET survivor segments keep their tail, and the other
    // SEGMENTS - 1 - BUDGET read their trailer and BLOOM in the scan.
    assert_eq!(
        (only.plan_full_reads, only.acc_peak_intermediate_bytes),
        (0, BUDGET as u64 * SUFFIX_LEN),
        "a has_word-only plan reads no whole object, segment 0 included, \
         and keeps BUDGET tails"
    );
    assert_eq!(
        (
            only.plan_phase_gets,
            only.probe_phase_gets,
            only.scan_phase_gets
        ),
        (
            SEGMENTS as u64,
            2 * (SEGMENTS - 1 - BUDGET) as u64,
            RUNS_PER_REOPENED_SEGMENT * (SEGMENTS - 1) as u64
        ),
        "one plan probe per segment; the scan opens only the SEGMENTS - 1 \
         segments with a survivor, and probes only those past the cap"
    );

    let s = measure_with_snapshot(
        "text_fallback (zero-survivor budget skip)",
        &has_word_with_contains_arm(MARKER_FEW),
        None,
        BUDGET,
        base,
        snapshot,
    )
    .await;
    report(&s);
    assert_eq!(s.row_lines, only.row_lines, "the same rows");

    assert_eq!(
        s.plan_full_reads, SEGMENTS,
        "every segment's plan phase reads the whole object, including \
         segment 0, which the skip index cannot rule out without reading"
    );
    assert_eq!(
        s.blocks_scanned,
        SEGMENTS - 1,
        "segment 0 has no surviving block and is never opened by any \
         partition; segments 1..SEGMENTS each keep one"
    );
    assert_eq!(
        s.rows,
        SEGMENTS - 1,
        "one matching record per segment, excluding segment 0"
    );

    // Exactly BUDGET (2) carried whole objects, both real (segments 1 and
    // 2): segment 0's whole-object read is never even offered to the budget,
    // so it cannot consume a slot a real segment would otherwise get.
    assert_eq!(
        s.acc_bytes_reused,
        BUDGET as u64 * object_size,
        "the carry budget is spent entirely on segments with a surviving \
         block -- segment 0's zero-survivor read never competes for a slot"
    );
    assert_eq!(
        s.acc_peak_intermediate_bytes,
        BUDGET as u64 * object_size,
        "peak carried bytes is exactly BUDGET real objects, not BUDGET \
         objects including a wasted zero-survivor one"
    );

    // Plan phase: one suffix probe plus one whole-object read per segment,
    // unconditionally, including segment 0 (its read still happens, only its
    // result is never retained past this loop iteration).
    assert_eq!(
        s.plan_phase_gets,
        2 * SEGMENTS as u64,
        "plan phase pays for every segment's whole-object read regardless of \
         survivor count or carry budget"
    );
    // Segment 0 is skipped by PlanCounts::publish outright (zero survivors) and is
    // never opened by anything past the plan phase, so it contributes zero
    // probe/scan GETs whether or not its carry was retained. Segments 1 and 2
    // are carried and reused for free. The remaining SEGMENTS - 1 - BUDGET
    // (5) segments (3..SEGMENTS) have a surviving block but no carry left,
    // so each pays a real re-fetch: 1 probe GET (the suffix probe; the front
    // directories come from the carried directories) and
    // `RUNS_PER_REOPENED_SEGMENT` scan GETs (block-data chunk runs), the same
    // per-dropped-segment shape
    // `plan_carry_peak_bytes_bounded_by_plan_concurrency` measures.
    assert_eq!(
        s.probe_phase_gets,
        (SEGMENTS - 1 - BUDGET) as u64,
        "each of the SEGMENTS - 1 - BUDGET real segments the carry budget \
         dropped re-derives its own open metadata from the wire"
    );
    assert_eq!(
        s.scan_phase_gets,
        RUNS_PER_REOPENED_SEGMENT * (SEGMENTS - 1 - BUDGET) as u64,
        "RUNS_PER_REOPENED_SEGMENT block-data wire GETs per real segment \
         the budget dropped, zero for segment 0 (never opened) and zero for \
         segments 1-2 (carried)"
    );
    assert_eq!(
        s.gets,
        s.plan_phase_gets + s.probe_phase_gets + s.scan_phase_gets,
        "the counting store's raw total agrees with the per-phase split"
    );
    assert_eq!(
        s.acc_gets, s.gets,
        "accounting GET count agrees with the raw store GETs"
    );
}

/// Issue #835 follow-up (Finding 2): a segment's carried whole-object read is
/// reused once, by the fast columnar open of its first (clean) block, then
/// abandoned mid-segment when the second block's `attrs_raw` overflow page
/// falls the scan back to [`LogScanState::ReopenRows`]. The reopen must not
/// charge [`QueryAccounting::add_bytes_reused`] for the same buffer a second
/// time -- fixed by `Option::take()`ing the carry at the first open (see
/// `logs_scan.rs`'s `current_whole_object` field), so the reopen always sees
/// `None` and pays for a real re-fetch instead.
///
/// `plan_concurrency = 1` keeps this fixture's one segment inside the
/// Finding 1 carry budget, so the buffer really is carried into the scan;
/// the regression this test guards is specific to the reused-then-abandoned
/// buffer, not to the budget dropping it before it ever gets here.
///
/// `measure_with_snapshot` (used by every other test in this file) always
/// projects every column, including the merged `attrs` map -- which makes
/// [`columnar_static_eligible`] false and routes straight to the row path,
/// never touching the fast columnar path or `ReopenRows` at all. Reaching
/// the reopen needs a projection of only `ts` and the declared `code`
/// column, so this test drives `TableProvider::scan` directly instead
/// (same pattern `logs_fast_path_projection_routing.rs` uses).
///
/// Since ADR-5009 decision 1 this fixture's `has_word`-only statement is
/// planned from the directories and BLOOM, so no whole object is carried
/// and `bytes_reused` is the carried tail once per open; what the test still
/// pins is that the mid-segment reopen loses or repeats no row and, like the
/// first open, issues no probe of its own (it places the plan's carried tail
/// bytes).
#[tokio::test]
async fn each_open_of_a_reopened_segment_charges_the_carried_tail_to_bytes_reused_once() {
    let base = Arc::new(MemoryStore::new());
    let snapshot = build_snapshot_reopen(base.as_ref()).await;
    let object_size = snapshot.segments[0].object_size;

    let counting = CountingStore::new(base);
    let store: Arc<dyn ObjectStoreBackend> = Arc::clone(&counting) as Arc<dyn ObjectStoreBackend>;
    let acc = QueryAccounting::new();
    let fetch = fetcher_uncached(store);
    let prov = Arc::new(provider(snapshot, fetch, acc.clone()));

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let projection = vec![LOG_COL_TS, FIRST_DECLARED_COL];
    let filters = vec![has_word(MARKER_FEW)];
    let plan = TableProvider::scan(
        prov.as_ref(),
        &ctx.state(),
        Some(&projection),
        &filters,
        None,
    )
    .await
    .expect("scan");
    let rows = drain(Arc::clone(&plan)).await;
    let snap = acc.snapshot();

    eprintln!(
        "[attrs_raw reopen] gets={} bytes={} rows={} plan_full_reads={} \
         bytes_reused={} peak_intermediate_bytes={} columnar_batches={} \
         rowpath_batches={}",
        counting.gets(),
        counting.bytes(),
        rows,
        sum_metric(&plan, "plan_full_reads"),
        snap.bytes_reused,
        snap.peak_intermediate_bytes,
        sum_metric(&plan, "columnar_batches"),
        sum_metric(&plan, "rowpath_batches"),
    );

    // Since ADR-5009 decision 1 this `has_word`-only statement plans the
    // segment from its directories and BLOOM: 3 GETs, the plan's one suffix
    // probe, then one block-data read for block 0's fast columnar open and
    // one for the attrs_raw reopen of block 1. Neither open probes: each
    // places the plan's carried footer, directories and tail bytes. On this
    // two-block object each open's projected pages pass the coverage
    // crossover, so each block-data read is the whole object. There is no
    // carried whole object, so neither open can draw on one. Before, the plan
    // read the object whole and carried it to the first open (4 GETs: that
    // read, then the reopen's own probe and two block ranges).
    assert_eq!(
        (
            counting.gets(),
            counting.suffix_gets(),
            counting.full_gets()
        ),
        (3, 1, 2),
        "the plan's probe and one block-data read per open, and nothing else"
    );
    assert_eq!(
        counting.bytes(),
        SUFFIX_LEN + 2 * object_size,
        "the probe, then the object once per open"
    );
    assert_eq!(
        sum_metric(&plan, "plan_full_reads"),
        0,
        "the has_word-only plan reads no whole object"
    );
    assert_eq!(
        sum_metric(&plan, "columnar_batches"),
        1,
        "block 0 has no attrs_raw overflow page and is emitted by the fast \
         columnar path"
    );
    assert_eq!(
        sum_metric(&plan, "rowpath_batches"),
        1,
        "block 1's attrs_raw overflow page falls this segment back to the \
         re-opened row path"
    );
    assert_eq!(
        rows, 2,
        "both blocks' one record each survive the has_word predicate -- the \
         mid-segment attrs_raw reopen must lose or repeat none of them"
    );
    assert_eq!(
        snap.bytes_reused,
        2 * SUFFIX_LEN,
        "no whole object is carried (the object is {object_size} bytes); \
         each open charges the carried tail, the plan's probe, once"
    );
}

// ---- issue #1401: decompressed-byte accounting follows the decode path -----
//
// The fixtures above use incompressible filler so every body page stays raw:
// perfect for wire-byte proportionality, useless for decompressed bytes, which
// only a zstd page produces. These tests use their own compressible-body
// segment so each block's `body` page is stored COMP_ZSTD and decoding it
// charges a nonzero, exactly-known decompressed length.

/// A body zstd shrinks hard (one 12-byte phrase repeated), so its `body` page
/// is stored COMP_ZSTD and decompresses to a nonzero, countable length.
fn compressible_body(blk: usize) -> String {
    format!("blk{blk} {}", "log message ".repeat(400))
}

fn compressible_record(blk: usize) -> LogRecord {
    let resource = vec![(
        "service.name".to_string(),
        AttrValue::Str("svc".to_string()),
    )];
    let ts = blk as i64;
    LogRecord {
        stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1.0", &[]),
        stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
        ts_ns: ts,
        observed_ts_ns: ts,
        severity_num: 9,
        severity_text: "INFO".into(),
        body: compressible_body(blk),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: Vec::new(),
    }
}

/// Block-data wire GETs an uncarried segment open issues for its own
/// surviving block: the open's ranged plan covers only the partition's own
/// blocks (ADR-2414 decision A1), so it stays below the coverage crossover and
/// reads the projected chunk runs, which the L0 run cap holds at 4, instead of
/// the whole object.
const RUNS_PER_REOPENED_SEGMENT: u64 = 4;

/// Blocks in the decompressed-accounting fixture: one record per block, distinct
/// `ts_ns` per block, so a ts range prunes an exact block subset at the skip
/// index (the ranged path then fetches only that subset).
const DECOMP_BLOCKS: usize = 3;

/// Build a single 3-block segment with compressible bodies and return its
/// `SegmentRef` alongside the raw object, so a whole-object [`RlogReader`] can
/// compute the exact decompressed reference each scan path must match.
async fn write_compressible_segment(store: &dyn ObjectStoreBackend) -> (SegmentRef, Vec<u8>) {
    let recs: Vec<LogRecord> = (0..DECOMP_BLOCKS).map(compressible_record).collect();
    let mut w = RlogWriter::new(one_record_blocks(), identity(1));
    for r in &recs {
        w.push(r.clone()).expect("push");
    }
    let bytes = w.finish().expect("finish");
    let size = bytes.len() as u64;
    let key = "logs/decompressed_seg.rlog".to_string();
    let content_hash = *blake3::hash(&bytes).as_bytes();
    store
        .put(
            &key,
            bytes::Bytes::from(bytes.clone()),
            PutOptions::default(),
        )
        .await
        .expect("put");
    let seg = SegmentRef {
        data_object_key: key,
        object_size: size,
        min_event_ts_ns: 0,
        max_event_ts_ns: (DECOMP_BLOCKS - 1) as i64,
        ingest_hour_bucket: 0,
        sample_count: recs.len() as u64,
        series_count: 0,
        shard: 0,
        content_hash,
        writer_id: Uuid::from_u128(1),
        writer_epoch: 1,
        writer_seq: 1,
        created_unix_ns: 0,
        level: SegmentLevel::L0,
        segment_format_version: u32::from(ravel_logseg::footer::VERSION),
        declared_column_stats: Default::default(),
    };
    (seg, bytes)
}

/// `ScanStats.decompressed_bytes` a whole-object [`RlogReader`] reports for a
/// scan over the inclusive ts range `[lo, hi]`: the reference each fetcher scan
/// path must match to the byte.
fn reader_decompressed(obj: &[u8], lo: i64, hi: i64) -> u64 {
    let cfg = RlogConfig::default();
    let reader = RlogReader::new(obj, &cfg).expect("open");
    let mut scan = reader
        .scan_blocks(
            &Predicate::TsRange {
                min_ns: lo,
                max_ns: hi,
            },
            &[],
            &ColumnSelection::all(),
        )
        .expect("scan");
    while scan.next_block(obj).expect("next").is_some() {}
    scan.stats().decompressed_bytes
}

/// A logs scan's `decompressed_bytes` counts exactly what the scan decoded, on
/// both the ranged and the whole-object fetch paths, and lands in the scan
/// phase. The whole-object statement decodes every block; the ranged statement
/// is ts-pruned to block 0; the difference is exactly the pages of the blocks
/// the ranged path skipped, which is the number that shows the counter follows
/// the decode path and not the fetch (issue #1401).
#[tokio::test]
async fn decompressed_bytes_follows_decode_path_in_scan_phase() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let (seg, obj) = write_compressible_segment(store.as_ref()).await;

    // Reader references. A ts range matching no block decodes nothing, so it
    // reports only the object's directory decompression (the open-time seed);
    // each single-block scan is that seed plus that block's zstd page bytes.
    let dirs = reader_decompressed(&obj, 1_000, 1_000);
    let b0 = reader_decompressed(&obj, 0, 0) - dirs;
    let b1 = reader_decompressed(&obj, 1, 1) - dirs;
    let b2 = reader_decompressed(&obj, 2, 2) - dirs;
    let all = reader_decompressed(&obj, i64::MIN, i64::MAX);
    assert!(
        b0 > 0 && b1 > 0 && b2 > 0,
        "each block carries a zstd body page"
    );
    assert_eq!(
        all,
        dirs + b0 + b1 + b2,
        "an all-blocks scan is the directories plus every block's pages"
    );

    // Ranged path: a ts-pruned statement decoding only block 0.
    let ranged = fetcher(Arc::clone(&store), 1 << 20);
    let phase_r = PhaseAccounting::new();
    let mut rscan = ranged
        .scan_accounted_with_tenant(
            &seg,
            TenantHash(TENANT),
            &LogQuery::new(0, 0),
            &ColumnSelection::all(),
            phase_r.scan(),
        )
        .await
        .expect("ranged scan")
        .expect("segment is ts-relevant");
    while rscan.next_block().expect("next").is_some() {}
    drop(rscan);
    let r = phase_r.snapshot();

    // Whole-object path: a full-window statement reading the whole object in one
    // GET and decoding every block.
    let whole = fetcher(Arc::clone(&store), 1 << 20);
    let phase_w = PhaseAccounting::new();
    let mut wscan = whole
        .scan_whole_accounted_with_tenant(
            &seg,
            TenantHash(TENANT),
            &LogQuery::new(i64::MIN, i64::MAX),
            &ColumnSelection::all(),
            phase_w.scan(),
        )
        .await
        .expect("whole scan")
        .expect("segment is ts-relevant");
    while wscan.next_block().expect("next").is_some() {}
    drop(wscan);
    let w = phase_w.snapshot();

    // The ranged (version-4) fetch path decodes SKIP_IDX and PAGE_DIR itself,
    // to resolve candidate blocks and their pages (`fetch_object_v4`), and
    // charges that decode to the scan phase (issue #1401 finding 3). `open_scan`
    // hands those decoded sections to the reader it opens over the fetched
    // buffer (ADR-2773 decision 5), so the reader decodes only the sections it
    // was not given and each section is charged once. FIELD_DIR is not part of
    // this fixture's ranged fetch (`LogQuery::new(0, 0)` carries no NumRange
    // arm and the scan selects every column, so `fetch_object_v4` skips it, per
    // its own doc comment), so the reader decodes it at open. A reader that
    // re-decoded the passed sections would add `fetch_side_dirs` to the ranged
    // figure.
    let footer = ravel_logseg::footer::open(&obj).expect("open");
    let mut fetch_side_dirs = 0u64;
    for k in [
        ravel_logseg::footer::kind::SKIP_IDX,
        ravel_logseg::footer::kind::PAGE_DIR,
    ] {
        let desc = *footer.section(k).expect("section");
        assert_eq!(
            desc.comp,
            ravel_logseg::footer::COMP_ZSTD,
            "fixture section {k} must be zstd for this test"
        );
        fetch_side_dirs += desc.uncomp_len;
    }

    assert!(
        fetch_side_dirs > 0,
        "a double charge must be visible in the ranged figure"
    );

    // Each path charges exactly the reader reference for the sections it
    // decompressed: the ranged path's fetch-side SKIP_IDX/PAGE_DIR decode
    // replaces the reader's own, it does not add to it.
    assert_eq!(
        r.scan.decompressed_bytes,
        dirs + b0,
        "the ranged path decoded only block 0, and each directory section once"
    );
    assert_eq!(
        w.scan.decompressed_bytes, all,
        "the whole-object path never fetch-side decodes a directory section, so it \
         matches the reader reference exactly"
    );

    assert_eq!(
        w.scan.decompressed_bytes - r.scan.decompressed_bytes,
        b1 + b2,
        "the difference is the skipped blocks' pages and nothing else"
    );

    // The figure lands in the scan phase and nowhere else: these funnels open
    // the scan reader directly and never run a plan-phase survivor count.
    for (name, snap) in [("ranged", &r), ("whole", &w)] {
        assert_eq!(snap.resolve.decompressed_bytes, 0, "{name} resolve phase");
        assert_eq!(snap.plan.decompressed_bytes, 0, "{name} plan phase");
        assert_eq!(snap.probe.decompressed_bytes, 0, "{name} probe phase");
        assert!(
            snap.scan.decompressed_bytes > 0,
            "{name} scan phase carries the decompressed bytes"
        );
    }
}
