//! The count-index shortcut through the shipping SQL executor (ADR-5255
//! decisions 9, 10 and 12): `SELECT count(*) FROM logs WHERE
//! has_word(body, w)`, alone or ANDed with a `ts` range, planned as a
//! `CountIndexExec` only with `SqlConfig::count_index_reads` on.
//!
//! The fixtures write RLOG objects, compaction records carrying field 12
//! (`count_index`) and the `.cidx` objects they name, encoded with
//! `ravel_codec::didx` from the objects' own blocks, then fold with the real
//! catalog. Every answer is compared with the same statement on an executor
//! with the switch off, which plans today's scan, and every test asserts
//! which path the switch-on run took.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use datafusion::arrow::array::Int64Array;
use prost::Message;
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_codec::count_index::{
    CI_DIVISOR, CountIndexOutput, CountIndexStats as BuildStats, CountStream, IndexedTerm,
};
use ravel_codec::didx::{self, CountIndexBinding, CountIndexMeta, CoveredObject};
use ravel_codec::tokenizer::{TOKENIZER_ID, for_each_token};
use ravel_commit::publish::{self, RetryPolicy};
use ravel_commit::record::{self, NewCommitRecord};
use ravel_commit::{erasure, keys, signal};
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{
    AttrValue, ColumnSelection, LogRecord, Predicate, RlogConfig, RlogReader, RlogWriter,
    stream_attrs_bytes,
};
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_proto::commit::v1::{
    CommitRecord, CompactionInputIdentity, CompactionPart, CompactionRecord, CountIndexRef,
    ErasurePredicateMatcher, ErasureRequest,
};
use ravel_query::count_index_read::{CountIndexOutcome, READ_CONCURRENCY};
use ravel_query::{EngineConfig, LogSegmentFetcher, RequestLimit, SegmentFetcher};
use ravel_sql::{
    ErrorClass, MSG_CORRUPT, SpanSegmentFetcher, SqlConfig, SqlError, SqlExecutor, SqlRequest,
    SqlStats,
};
use ravel_types::logstream::log_stream_id;
use ravel_types::{Signal, TenantHash, TimeRange};
use uuid::Uuid;

const TENANT: TenantHash = TenantHash([0xce; 16]);
const NS_PER_SEC: i64 = 1_000_000_000;
const NS_PER_HOUR: i64 = 3_600 * NS_PER_SEC;
const HOUR: u32 = 480_000;
/// `max_flush_lifetime + clock_skew_allowance + fold_safety_margin` at the
/// catalog defaults: 60 + 5 + 15 minutes.
const SEAL_MARGIN_NS: i64 = 80 * 60 * NS_PER_SEC;
const E: &str = "00000000-0000-4000-8000-000000005267";

fn now_at_seal(hour: u32) -> i64 {
    (i64::from(hour) + 1) * NS_PER_HOUR + SEAL_MARGIN_NS
}

/// Event time `secs` seconds into `HOUR`.
fn at(secs: i64) -> i64 {
    i64::from(HOUR) * NS_PER_HOUR + secs * NS_PER_SEC
}

/// Event time `ms` milliseconds into `HOUR`.
fn at_ms(ms: i64) -> i64 {
    i64::from(HOUR) * NS_PER_HOUR + ms * 1_000_000
}

/// Event time `secs` seconds into `hour`.
fn at_in(hour: u32, secs: i64) -> i64 {
    i64::from(hour) * NS_PER_HOUR + secs * NS_PER_SEC
}

fn created() -> i64 {
    now_at_seal(HOUR + 1) - 2 * NS_PER_HOUR
}

/// When the records of `hour` were created.
fn created_for(hour: u32) -> i64 {
    created() + i64::from(hour - HOUR) * NS_PER_HOUR
}

#[derive(Debug, Clone)]
struct Row {
    ts: i64,
    body: String,
    user: &'static str,
    /// A resource attribute beside `service.name=api`; the row's stream is
    /// then its own.
    resource: Option<(&'static str, &'static str)>,
    /// A scope attribute; the row's stream is then its own.
    scope: Option<(&'static str, &'static str)>,
    /// The row's `stream_attrs` blob does not decode.
    bad_stream_attrs: bool,
}

fn row(ts: i64, body: &str, user: &'static str) -> Row {
    Row {
        ts,
        body: body.to_string(),
        user,
        resource: None,
        scope: None,
        bad_stream_attrs: false,
    }
}

/// A `stream_attrs` blob the reader cannot decode: a resource entry count
/// far past the bytes that follow it.
const BAD_STREAM_ATTRS: [u8; 4] = [0xff, 0xff, 0xff, 0x7f];

/// `row` with the resource attribute `host.name=host`.
fn host_row(ts: i64, body: &str, host: &'static str) -> Row {
    Row {
        resource: Some(("host.name", host)),
        ..row(ts, body, "u1")
    }
}

/// `row` with the scope attribute `scope.tag=tag`.
fn scope_row(ts: i64, body: &str, tag: &'static str) -> Row {
    Row {
        scope: Some(("scope.tag", tag)),
        ..row(ts, body, "u1")
    }
}

/// One RLOG object of `rows`, cutting a block every `block` records.
fn rlog(rows: &[Row], block: usize) -> Vec<u8> {
    rlog_with(rows, block, RlogConfig::default().group_target_blocks)
}

/// [`rlog`] with `group_blocks` blocks per row group.
fn rlog_with(rows: &[Row], block: usize, group_blocks: usize) -> Vec<u8> {
    let mut w = RlogWriter::new(
        RlogConfig {
            block_target_records: block,
            group_target_blocks: group_blocks,
            ..RlogConfig::default()
        },
        ObjectIdentity {
            tenant_hash: TENANT.0,
            shard: 0,
            writer_id: [2; 16],
            writer_epoch: 1,
            writer_seq: 1,
        },
    );
    if rows.iter().any(|r| r.bad_stream_attrs) {
        w = w.with_unchecked_stream_attrs();
    }
    for r in rows {
        let attr = |(k, v): (&str, &str)| (k.to_string(), AttrValue::Str(v.to_string()));
        let resource: Vec<(String, AttrValue)> = std::iter::once(("service.name", "api"))
            .chain(r.resource)
            .map(attr)
            .collect();
        let scope: Vec<(String, AttrValue)> = r.scope.into_iter().map(attr).collect();
        let (stream_id, stream_attrs) = if r.bad_stream_attrs {
            (
                log_stream_id(&resource, "bad", "1.0", &scope),
                BAD_STREAM_ATTRS.to_vec(),
            )
        } else {
            (
                log_stream_id(&resource, "scope", "1.0", &scope),
                stream_attrs_bytes(&resource, "scope", "1.0", &scope),
            )
        };
        w.push(LogRecord {
            stream_id,
            stream_attrs,
            ts_ns: r.ts,
            observed_ts_ns: r.ts,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: r.body.clone(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: vec![("user".to_string(), AttrValue::Str(r.user.to_string()))],
        })
        .expect("push");
    }
    w.finish().expect("finish")
}

fn blocks_of(object: &[u8]) -> Vec<Vec<LogRecord>> {
    let reader = RlogReader::new(object, &RlogConfig::default()).expect("open");
    let mut scan = reader
        .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
        .expect("scan");
    let mut out = Vec::new();
    while let Some(rows) = scan.next_block(object).expect("block") {
        out.push(rows);
    }
    out
}

/// The distinct tokens of every body in `rows`.
fn vocabulary(rows: &[Row]) -> BTreeSet<Vec<u8>> {
    let mut out = BTreeSet::new();
    for r in rows {
        for_each_token(&r.body, |t| {
            out.insert(t.to_vec());
        });
    }
    out
}

/// One level-1 output: the compaction of `HOUR`-style inputs in `hour`.
#[derive(Debug, Clone)]
struct Group {
    hour: u32,
    parts: Vec<Vec<Row>>,
    /// Records per block.
    block: usize,
    /// OBJECTS' block counts in place of the real ones.
    block_counts: Option<Vec<u32>>,
    /// Blocks per row group of each part.
    group_blocks: usize,
    /// Part 0's catalog max event time in place of its last row's.
    declared_max: Option<i64>,
    /// Part 0's recorded `segment_format_version` in place of this build's.
    declared_version: Option<u32>,
    /// Terms added to the index, each counted once on block 0, which make the
    /// `.cidx` object larger without touching the data.
    padding_terms: usize,
}

impl Group {
    fn new(hour: u32, parts: Vec<Vec<Row>>, block: usize) -> Self {
        Group {
            hour,
            parts,
            block,
            block_counts: None,
            group_blocks: RlogConfig::default().group_target_blocks,
            declared_max: None,
            declared_version: None,
            padding_terms: 0,
        }
    }

    fn objects(&self) -> Vec<Vec<u8>> {
        self.parts
            .iter()
            .map(|rows| rlog_with(rows, self.block, self.group_blocks))
            .collect()
    }
}

/// A `.dreq` over rows whose merged attributes hold `key=value`, over
/// `[start, end)` (`(0, 0)` is windowless).
#[derive(Debug, Clone)]
struct Dreq {
    key: &'static str,
    value: &'static str,
    window: (i64, i64),
}

fn dreq(key: &'static str, value: &'static str, window: (i64, i64)) -> Dreq {
    Dreq { key, value, window }
}

/// An index over `objects`: every term passing CI(1/16), with OBJECTS
/// stating `block_counts` in place of the true counts when given, and
/// `padding` extra terms.
fn build_index(
    binding: &CountIndexBinding,
    objects: &[Vec<u8>],
    block_counts: Option<&[u32]>,
    padding: usize,
) -> didx::EncodedCountIndex {
    let mut per_term: BTreeMap<Vec<u8>, Vec<(u64, u64)>> = BTreeMap::new();
    let mut covered = Vec::new();
    let mut ordinal = 0u64;
    for object in objects {
        let blocks = blocks_of(object);
        for rows in &blocks {
            let mut counts: BTreeMap<Vec<u8>, u64> = BTreeMap::new();
            for r in rows {
                let mut distinct = BTreeSet::new();
                for_each_token(&r.body, |t| {
                    distinct.insert(t.to_vec());
                });
                for t in distinct {
                    *counts.entry(t).or_default() += 1;
                }
            }
            for (t, n) in counts {
                per_term.entry(t).or_default().push((ordinal, n));
            }
            ordinal += 1;
        }
        covered.push(CoveredObject {
            content_hash: *blake3::hash(object).as_bytes(),
            block_count: blocks.len() as u32,
        });
    }
    for i in 0..padding {
        per_term.insert(
            format!("zzpad{i:06}{}", "p".repeat(50)).into_bytes(),
            vec![(0, 1)],
        );
    }
    if let Some(counts) = block_counts {
        for (c, n) in covered.iter_mut().zip(counts) {
            c.block_count = *n;
        }
    }
    let total_blocks = ordinal;
    let terms: Vec<IndexedTerm> = per_term
        .into_iter()
        .filter(|(_, pairs)| (pairs.len() as u64) * CI_DIVISOR > total_blocks)
        .map(|(term, pairs)| IndexedTerm {
            df: pairs.len() as u64,
            rows_total: pairs.iter().map(|(_, n)| n).sum(),
            counts: CountStream::from_counts(pairs).expect("counts"),
            term,
        })
        .collect();
    let output = CountIndexOutput {
        total_blocks,
        terms,
        stats: BuildStats {
            tokenizer: TOKENIZER_ID,
            share_bytes: 0,
            evictions: 0,
            room_refusals: 0,
            filter_refusals: 0,
            peak_accounted_bytes: 0,
            merge_peak_bytes: 0,
            merge_dropped: 0,
            passing_terms: 0,
        },
        abandoned: None,
    };
    didx::encode_count_index(
        binding,
        &covered,
        &output,
        &CountIndexMeta {
            builder_budget_bytes: 0,
            builder_id: "count-index-reads-test".into(),
        },
    )
    .expect("encode")
}

/// Publishes an L0 logs object of `rows` and its commit record.
async fn publish_l0(
    store: &MemoryStore,
    seq: u64,
    hour: u32,
    created_unix_ns: i64,
    rows: &[Row],
) -> CommitRecord {
    let bytes = rlog(rows, 3);
    let record = record::build(NewCommitRecord {
        tenant_hash: TENANT,
        signal: Signal::Logs,
        shard: 0,
        writer_id: Uuid::from_u128(u128::from(seq) + 1),
        writer_epoch: 1,
        writer_seq: seq,
        object_size: bytes.len() as u64,
        content_hash: *blake3::hash(&bytes).as_bytes(),
        sample_count: rows.len() as u64,
        series_count: 1,
        min_event_ts_ns: rows.iter().map(|r| r.ts).min().expect("rows"),
        max_event_ts_ns: rows.iter().map(|r| r.ts).max().expect("rows"),
        min_ingest_ts_ns: rows.iter().map(|r| r.ts).min().expect("rows"),
        max_ingest_ts_ns: rows.iter().map(|r| r.ts).max().expect("rows"),
        segment_format_version: u32::from(ravel_logseg::footer::VERSION),
        created_unix_ns,
        ingest_hour_bucket: hour,
    })
    .expect("commit record");
    let data_key = keys::reconstruct_data_key(&record).expect("data key");
    publish::put_data_object(store, &data_key, Bytes::from(bytes))
        .await
        .expect("put data object");
    publish::publish(store, &record, &RetryPolicy::default())
        .await
        .expect("publish");
    record
}

/// Publishes `group`'s level-1 compaction record over `inputs`, one part per
/// entry of its `parts`, and its count index (record field 12).
async fn publish_compaction(store: &MemoryStore, inputs: &[&CommitRecord], group: &Group) {
    let hour = group.hour;
    let objects = group.objects();
    let mut ids: Vec<CompactionInputIdentity> = inputs
        .iter()
        .map(|r| CompactionInputIdentity {
            writer_id: r.writer_id.clone(),
            writer_epoch: r.writer_epoch,
            writer_seq: r.writer_seq,
        })
        .collect();
    ids.sort_by(|a, b| {
        (a.writer_id.as_str(), a.writer_epoch, a.writer_seq).cmp(&(
            b.writer_id.as_str(),
            b.writer_epoch,
            b.writer_seq,
        ))
    });
    let input_set_hash = erasure::compute_compaction_input_set_hash(&ids);
    let binding = CountIndexBinding {
        tenant_hash: TENANT.0,
        signal: signal::to_proto(Signal::Logs) as u32,
        shard: 0,
        ingest_hour: hour,
        input_set_hash,
    };
    let encoded = build_index(
        &binding,
        &objects,
        group.block_counts.as_deref(),
        group.padding_terms,
    );
    let key = didx::cidx_key(
        &TENANT.0,
        Signal::Logs.key_prefix(),
        0,
        hour,
        &input_set_hash,
        &encoded.blake3,
    )
    .expect("cidx key");
    store
        .put(
            &key,
            Bytes::from(encoded.bytes.clone()),
            PutOptions::default(),
        )
        .await
        .expect("put index");
    let reference = CountIndexRef {
        kind: u32::from(didx::COUNT_INDEX_KIND),
        container_version: u32::from(didx::CONTAINER_VERSION_1),
        blake3: encoded.blake3.to_vec(),
        size: encoded.bytes.len() as u64,
    };
    let mut record = CompactionRecord {
        format_version: 1,
        tenant_hash: TENANT.0.to_vec(),
        signal: signal::to_proto(Signal::Logs).into(),
        shard: 0,
        ingest_hour_bucket: hour,
        level: 1,
        inputs: ids,
        input_set_hash: input_set_hash.to_vec(),
        parts: objects
            .iter()
            .zip(&group.parts)
            .enumerate()
            .map(|(i, (bytes, rows))| {
                let max = rows.iter().map(|r| r.ts).max().expect("rows");
                CompactionPart {
                    part_index: i as u32,
                    first_series_id: vec![i as u8; 16],
                    last_series_id: vec![i as u8; 16],
                    content_hash: blake3::hash(bytes).as_bytes().to_vec(),
                    object_size: bytes.len() as u64,
                    sample_count: rows.len() as u64,
                    series_count: 1,
                    run_count: 1,
                    min_event_ts_ns: rows.iter().map(|r| r.ts).min().expect("rows"),
                    max_event_ts_ns: match group.declared_max {
                        Some(declared) if i == 0 => declared,
                        _ => max,
                    },
                    segment_format_version: match group.declared_version {
                        Some(declared) if i == 0 => declared,
                        _ => u32::from(ravel_logseg::footer::VERSION),
                    },
                    declared_column_stats: Vec::new(),
                }
            })
            .collect(),
        created_unix_ns: created_for(hour),
        superseded_record_key: String::new(),
        count_index: Some(reference),
    };
    record::stamp_compaction_format_version(&mut record);
    for (bytes, p) in objects.iter().zip(&record.parts) {
        let key = keys::reconstruct_l1_part_key(&record, p).expect("part key");
        publish::put_data_object(store, &key, Bytes::from(bytes.clone()))
            .await
            .expect("put part");
    }
    let key = keys::compaction_record_key_for(&record).expect("record key");
    store
        .put(
            &key,
            Bytes::from(record.encode_to_vec()),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("put compaction record");
}

/// Publishes `dreq` as request number `n`.
async fn publish_dreq(store: &MemoryStore, n: usize, dreq: &Dreq) {
    let request = ErasureRequest {
        format_version: 1,
        tenant_hash: TENANT.0.to_vec(),
        signal: signal::to_proto(Signal::Logs) as i32,
        request_id: format!("{}{n:02}", &E[..E.len() - 2]),
        created_unix_ns: created(),
        predicate: vec![ErasurePredicateMatcher {
            key: dreq.key.into(),
            value: dreq.value.into(),
        }],
        window_start_ns: dreq.window.0,
        window_end_ns: dreq.window.1,
        reason: String::new(),
    };
    let key = keys::erasure_request_key_for(&request).expect("dreq key");
    store
        .put(
            &key,
            erasure::encode_request(&request),
            PutOptions::default(),
        )
        .await
        .expect("put dreq");
}

fn catalog_config() -> CatalogConfig {
    CatalogConfig {
        shard_count: 1,
        ..CatalogConfig::default()
    }
}

/// Folds logs through `last_hour`, with one L0 object in that hour whose row
/// holds no fixture word. Returns the fold's `now`.
async fn fold(store: &Arc<MemoryStore>, last_hour: u32) -> i64 {
    let now = now_at_seal(last_hour);
    publish_l0(
        store,
        9_000,
        last_hour,
        now - NS_PER_HOUR,
        &[row(at_in(last_hour, 1), "tail row", "t")],
    )
    .await;
    Catalog::new(store.clone(), catalog_config())
        .expect("catalog")
        .fold(&TENANT, Signal::Logs, Uuid::new_v4(), now, &[], None)
        .await
        .expect("fold");
    now
}

/// Every group of `groups` published over its own one-row L0 input, a late
/// L0 of `late` rows in `HOUR` when given, every `.dreq` of `dreqs`, folded
/// through the hour after the last group's.
async fn fixture_groups(groups: &[Group], late: Option<&[Row]>, dreqs: &[Dreq]) -> Fx {
    let store = Arc::new(MemoryStore::new());
    for (g, group) in groups.iter().enumerate() {
        let input = publish_l0(
            &store,
            1 + 2 * g as u64,
            group.hour,
            created_for(group.hour),
            &[row(at_in(group.hour, 1), "input", "u1")],
        )
        .await;
        publish_compaction(&store, &[&input], group).await;
    }
    if let Some(rows) = late {
        publish_l0(&store, 1_000, HOUR, created() + 1_000, rows).await;
    }
    for (n, d) in dreqs.iter().enumerate() {
        publish_dreq(&store, n, d).await;
    }
    let last = groups.iter().map(|g| g.hour).max().unwrap_or(HOUR) + 1;
    let now = fold(&store, last).await;
    Fx::over(store, now, None)
}

/// One output in `HOUR` of `parts` (cut every `block` records), indexed,
/// with a late L0 of `late` rows when given, and a `.dreq` on `user` when
/// given.
async fn fixture(
    parts: &[Vec<Row>],
    block: usize,
    block_counts: Option<&[u32]>,
    late: Option<&[Row]>,
    dreq_on_user: Option<(&'static str, (i64, i64))>,
) -> Fx {
    let group = Group {
        block_counts: block_counts.map(<[u32]>::to_vec),
        ..Group::new(HOUR, parts.to_vec(), block)
    };
    let dreqs: Vec<Dreq> = dreq_on_user
        .map(|(user, window)| dreq("user", user, window))
        .into_iter()
        .collect();
    fixture_groups(&[group], late, &dreqs).await
}

struct Fx {
    store: Arc<RecordingStore>,
    /// The bucket under the recording (and any fault) layer.
    raw: Arc<MemoryStore>,
    now: i64,
}

impl Fx {
    /// The recording store over `raw`, through `faults` when given.
    fn over(raw: Arc<MemoryStore>, now: i64, faults: Option<FaultPlan>) -> Self {
        let inner: Arc<dyn ObjectStoreBackend> = match faults {
            Some(plan) => Arc::new(FaultStore::new(Arc::clone(&raw), plan)),
            None => raw.clone(),
        };
        Fx {
            store: Arc::new(RecordingStore {
                inner,
                log: Mutex::new(Vec::new()),
            }),
            raw,
            now,
        }
    }

    /// `HOUR` and the tail hour, which every statement below lists unless it
    /// passes its own window.
    fn whole(&self) -> TimeRange {
        TimeRange {
            start_ns: i64::from(HOUR) * NS_PER_HOUR,
            end_ns: self.now,
        }
    }
}

/// One store request a statement issued. Only `Get`'s fields are matched
/// on; the others are read through `Debug`, in failure messages.
#[derive(Debug, Clone)]
#[allow(dead_code)]
enum Req {
    Get(String, GetRange),
    Head(String),
    List(String),
    Put(String),
    Delete(String),
}

impl Req {
    fn get_key(&self) -> Option<&str> {
        match self {
            Req::Get(key, _) => Some(key),
            _ => None,
        }
    }

    /// A read the statement's request budget counts.
    fn is_read(&self) -> bool {
        matches!(self, Req::Get(..) | Req::Head(_) | Req::List(_))
    }
}

/// A data object: every level-0 and level-1 data key ends in `.rseg`.
fn is_data_key(key: &str) -> bool {
    key.ends_with(".rseg")
}

/// A pass-through store that records every request in order.
struct RecordingStore {
    inner: Arc<dyn ObjectStoreBackend>,
    log: Mutex<Vec<Req>>,
}

impl RecordingStore {
    fn take(&self) -> Vec<Req> {
        std::mem::take(&mut *self.log.lock().expect("log lock"))
    }

    fn push(&self, req: Req) {
        self.log.lock().expect("log lock").push(req);
    }
}

#[async_trait]
impl ObjectStoreBackend for RecordingStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.push(Req::Put(key.to_string()));
        self.inner.put(key, data, opts).await
    }
    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.push(Req::Get(key.to_string(), range));
        self.inner.get(key, range).await
    }
    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.push(Req::Head(key.to_string()));
        self.inner.head(key).await
    }
    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.push(Req::List(prefix.to_string()));
        self.inner.list(prefix, page).await
    }
    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.push(Req::List(prefix.to_string()));
        self.inner.list_delimited(prefix).await
    }
    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.push(Req::Delete(key.to_string()));
        self.inner.delete(key).await
    }
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }
}

/// An executor over `store` with `config`, its logs fetcher shaped by
/// `fetcher`, and `max_tenant_bytes` of tenant memory.
fn executor_full(
    store: &Arc<RecordingStore>,
    config: SqlConfig,
    fetcher: impl FnOnce(LogSegmentFetcher) -> LogSegmentFetcher,
) -> SqlExecutor {
    let backend: Arc<dyn ObjectStoreBackend> = store.clone();
    let catalog = Arc::new(Catalog::new(backend.clone(), catalog_config()).expect("catalog"));
    SqlExecutor::new(
        catalog,
        SegmentFetcher::new(backend.clone()),
        fetcher(LogSegmentFetcher::new(backend.clone())),
        SpanSegmentFetcher::new(backend),
        config,
        1 << 30,
    )
}

fn executor_with(store: &Arc<RecordingStore>, config: SqlConfig) -> SqlExecutor {
    executor_full(store, config, |f| f)
}

fn executor(store: &Arc<RecordingStore>, on: bool) -> SqlExecutor {
    executor_with(
        store,
        SqlConfig {
            count_index_reads: on,
            ..SqlConfig::default()
        },
    )
}

fn request(sql: &str, now: i64, window: TimeRange, row_window: bool) -> SqlRequest {
    SqlRequest {
        sql: sql.to_string(),
        window,
        window_defaulted: false,
        min_tokens: Vec::new(),
        now_ns: now,
        deadline: Duration::from_secs(60),
        row_window,
        max_rows: None,
        budgets: None,
    }
}

/// One statement's answer, figures, plan and requests.
struct Run {
    count: i64,
    stats: SqlStats,
    plan: String,
    requests: Vec<Req>,
    sql: String,
}

impl Run {
    fn shortcut(&self) -> &ravel_sql::CountIndexStats {
        self.stats
            .count_index
            .as_ref()
            .unwrap_or_else(|| panic!("no countIndex figures; plan:\n{}", self.plan))
    }

    fn gets(&self) -> Vec<&str> {
        self.requests.iter().filter_map(Req::get_key).collect()
    }

    fn cidx_gets(&self) -> usize {
        self.gets().iter().filter(|k| k.ends_with(".cidx")).count()
    }

    fn data_gets(&self) -> Vec<&str> {
        self.gets().into_iter().filter(|k| is_data_key(k)).collect()
    }
}

fn count_of(outcome: &ravel_sql::SqlOutcome, sql: &str) -> i64 {
    let batches = outcome.output.batches();
    assert_eq!(batches.len(), 1, "{sql}");
    batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count column")
        .value(0)
}

async fn run_on(
    fx: &Fx,
    executor: &SqlExecutor,
    sql: &str,
    window: TimeRange,
    row_window: bool,
) -> Run {
    let req = request(sql, fx.now, window, row_window);
    let plan = executor
        .explain(TENANT, &req)
        .await
        .unwrap_or_else(|e| panic!("explain {sql}: {e}"))
        .plan_text;
    fx.store.take();
    let outcome = executor
        .execute(TENANT, &req)
        .await
        .unwrap_or_else(|e| panic!("execute {sql}: {e}"));
    let requests = fx.store.take();
    Run {
        count: count_of(&outcome, sql),
        stats: outcome.stats,
        plan,
        requests,
        sql: sql.to_string(),
    }
}

async fn run(fx: &Fx, on: bool, sql: &str, window: TimeRange, row_window: bool) -> Run {
    run_on(fx, &executor(&fx.store, on), sql, window, row_window).await
}

/// The statement on `off`, which must plan no shortcut, then on `on`: the
/// answers must agree. Returns the `on` run.
async fn parity_on(
    fx: &Fx,
    off: &SqlExecutor,
    on: &SqlExecutor,
    sql: &str,
    window: TimeRange,
    row_window: bool,
) -> Run {
    let scan = run_on(fx, off, sql, window, row_window).await;
    assert!(
        !scan.plan.contains("CountIndexExec"),
        "switch off planned the shortcut:\n{}",
        scan.plan
    );
    assert!(scan.stats.count_index.is_none());
    let on = run_on(fx, on, sql, window, row_window).await;
    assert_eq!(on.count, scan.count, "{sql}\nplan:\n{}", on.plan);
    on
}

/// The statement with the switch on and with it off: the answers must
/// agree. Returns the switch-on run.
async fn parity(fx: &Fx, sql: &str, window: TimeRange, row_window: bool) -> Run {
    parity_on(
        fx,
        &executor(&fx.store, false),
        &executor(&fx.store, true),
        sql,
        window,
        row_window,
    )
    .await
}

fn has_word(word: &str) -> String {
    format!(
        "SELECT count(*) FROM logs WHERE has_word(body, '{}')",
        word.replace('\'', "''")
    )
}

fn assert_planned(run: &Run) {
    assert!(
        run.plan.contains("CountIndexExec"),
        "{}\nplan:\n{}",
        run.sql,
        run.plan
    );
    assert!(run.stats.count_index.is_some(), "plan:\n{}", run.plan);
}

fn assert_not_planned(run: &Run) {
    assert!(
        !run.plan.contains("CountIndexExec"),
        "{}\nplan:\n{}",
        run.sql,
        run.plan
    );
    assert!(run.stats.count_index.is_none(), "{}", run.sql);
    assert_eq!(run.cidx_gets(), 0, "{}: {:?}", run.sql, run.requests);
}

// ---------------------------------------------------------------------------
// The worked fixture: `O` = P1 (r1 r2 and two rows without `error`) and P2
// (r3 and one row without it), indexed; the late L0 `L` holding r4.

fn p1_rows() -> Vec<Row> {
    vec![
        row(at(10), "r1 error", "u1"),
        row(at(11), "r2 error", "u2"),
        row(at(12), "x fine", "u1"),
        row(at(13), "y fine", "u1"),
    ]
}

fn p2_rows() -> Vec<Row> {
    vec![row(at(20), "r3 error", "u1"), row(at(21), "z fine", "u1")]
}

fn late_rows() -> Vec<Row> {
    vec![row(at(40), "r4 error", "u4")]
}

async fn worked(dreq: Option<(&'static str, (i64, i64))>) -> Fx {
    fixture(&[p1_rows(), p2_rows()], 2, None, Some(&late_rows()), dreq).await
}

/// Decision 10's rows through the executor: the covered output counted from
/// the index, the late L0 scanned, an erasure-pending output verified, a
/// window, and an erasure that drops a row of the scanned L0.
#[tokio::test]
async fn worked_query_variants() {
    let sql = has_word("error");

    // Covered: r1 r2 r3 from the index's `rows_total`, r4 from the scan.
    let fx = worked(None).await;
    let on = parity(&fx, &sql, fx.whole(), false).await;
    assert_planned(&on);
    assert_eq!(on.count, 4);
    let s = on.shortcut();
    assert_eq!(s.outputs_of(CountIndexOutcome::Covered), 1, "{s:?}");
    assert_eq!(s.covered_rows, 3);
    assert_eq!(s.rows_total_outputs, 1);
    assert_eq!(s.scan_segments, 2, "L and the tail L0");
    assert!(s.probe_get_requests >= 1, "{s:?}");
    assert_eq!(on.cidx_gets() as u64, s.probe_get_requests);
    assert_eq!(s.plan_get_requests, 0);

    // `ts < 15 s`: r1 r2, and the index's payload, not `rows_total`.
    let windowed = format!("{sql} AND ts < to_timestamp_nanos({})", at(15));
    let on = parity(&fx, &windowed, fx.whole(), false).await;
    assert_planned(&on);
    assert_eq!(on.count, 2);
    assert_eq!(on.shortcut().rows_total_outputs, 0);

    // `E` over `[0 s, 30 s)` for u2 overlaps O: erasure_pending, verified
    // against bodies, r2 dropped.
    let fx = worked(Some(("u2", (at(0), at(30))))).await;
    let on = parity(&fx, &sql, fx.whole(), false).await;
    assert_planned(&on);
    assert_eq!(on.count, 3);
    let s = on.shortcut();
    assert_eq!(s.outputs_of(CountIndexOutcome::ErasurePending), 1, "{s:?}");
    assert_eq!(s.covered_rows, 0);
    assert!(s.verify_blocks_decoded >= 1, "{s:?}");

    // `E` over `[35 s, 45 s)` for u4 misses O, which stays covered, and
    // drops r4 from the scanned L0: the scan list applies the erasure too.
    let fx = worked(Some(("u4", (at(35), at(45))))).await;
    let on = parity(&fx, &sql, fx.whole(), false).await;
    assert_planned(&on);
    assert_eq!(on.count, 3);
    assert_eq!(
        on.shortcut().outputs_of(CountIndexOutcome::Covered),
        1,
        "{:?}",
        on.shortcut()
    );
}

/// A `.dreq` whose window overlaps the output refuses the shortcut for it:
/// nothing is counted from the index, and the answer is the scan's.
#[tokio::test]
async fn shortcut_refused_under_overlapping_dreq() {
    // r2 (u2, 11 s) is erased by the first and last; the second window,
    // `[21 s, 22 s)`, starts at O's last row and erases nothing.
    for (window, want) in [((at(0), at(30)), 3), ((at(21), at(22)), 4), ((0, 0), 3)] {
        let fx = worked(Some(("u2", window))).await;
        let on = parity(&fx, &has_word("error"), fx.whole(), false).await;
        let s = on.shortcut();
        assert_eq!(s.outputs_of(CountIndexOutcome::Covered), 0, "{window:?}");
        assert_eq!(s.outputs_of(CountIndexOutcome::ErasurePending), 1);
        assert_eq!(s.covered_rows, 0);
        assert_eq!(on.count, want, "{window:?}");
    }
}

/// Any other filter, aggregate or clause keeps today's plan: a second
/// content arm, a non-body field, `NOT`, `count(body)`, `count(DISTINCT
/// body)`, `GROUP BY`, `LIMIT` and `OFFSET` under the aggregate, a
/// subquery, `UNION ALL` and `FILTER`.
#[tokio::test]
async fn other_row_filter_disables_shortcut() {
    let fx = worked(None).await;
    for sql in [
        "SELECT count(*) FROM logs WHERE has_word(body, 'error') AND severity_text = 'INFO'",
        "SELECT count(*) FROM logs WHERE has_word(body, 'error') AND has_word(body, 'r1')",
        "SELECT count(*) FROM logs WHERE has_word(body, 'error') OR has_word(body, 'fine')",
        "SELECT count(*) FROM logs WHERE has_word(body, 'error') AND body LIKE '%r1%'",
        "SELECT count(*) FROM logs WHERE has_word(body, 'error') AND attrs['user'] = 'u1'",
        "SELECT count(*) FROM logs WHERE has_word(severity_text, 'info')",
        "SELECT count(*) FROM logs WHERE NOT has_word(body, 'error')",
        "SELECT count(body) FROM logs WHERE has_word(body, 'error')",
        "SELECT count(DISTINCT body) FROM logs WHERE has_word(body, 'error')",
        "SELECT count(*) FROM logs WHERE has_word(body, 'error') GROUP BY severity_text",
        // LIMIT and OFFSET under the aggregate.
        "SELECT count(*) FROM (SELECT ts FROM logs WHERE has_word(body, 'error') LIMIT 2)",
        "SELECT count(*) FROM (SELECT ts FROM logs WHERE has_word(body, 'error') OFFSET 1)",
        // A subquery.
        "SELECT count(*) FROM logs WHERE has_word(body, 'error') \
         AND ts IN (SELECT ts FROM logs WHERE has_word(body, 'r1'))",
        // UNION ALL.
        "SELECT count(*) FROM (SELECT ts FROM logs WHERE has_word(body, 'error') \
         UNION ALL SELECT ts FROM logs WHERE has_word(body, 'error'))",
        // FILTER.
        "SELECT count(*) FILTER (WHERE has_word(body, 'error')) FROM logs",
    ] {
        let on = parity(&fx, sql, fx.whole(), false).await;
        assert_not_planned(&on);
    }
}

/// Zero matches, repeated terms, mixed case, Unicode folds, a 65- and a
/// 200-byte word, the replacement character an invalid UTF-8 body decodes
/// to, and empty (NULL) bodies: the shortcut answer equals the scan, and the
/// one output's outcome is `covered` exactly when the word's token is one of
/// the bodies' tokens and `unindexed` otherwise, so a silent fallback to the
/// scan fails. An empty word, a two-token word, a word of only the
/// replacement character (no token) keep the scan, and a NULL word is
/// refused with the same error either way.
#[tokio::test]
async fn has_word_count_parity() {
    let w65 = "a".repeat(65);
    let w200 = "b".repeat(200);
    let p1 = vec![
        row(at(10), "error error error", "u1"),
        row(at(11), "Error ERROR eRRoR", "u1"),
        row(at(12), "ÉCHEC Straße ÆØÅ", "u1"),
        row(at(13), "", "u1"),
    ];
    let p2 = vec![
        row(at(20), "\u{fffd}\u{fffd} error", "u1"),
        row(at(21), &format!("{w65} error"), "u1"),
        row(at(22), &format!("{w200} disk"), "u1"),
        row(at(23), "", "u1"),
    ];
    let vocab = vocabulary(&[p1.clone(), p2.clone()].concat());
    let fx = fixture(&[p1, p2], 2, None, None, None).await;
    let window = fx.whole();
    let words = [
        "error", "ERROR", "Error", "absent", "disk", "échec", "ÉCHEC", "straße", "STRASSE", "æøå",
        &w65, &w200,
    ];
    let mut outcomes = Vec::new();
    for word in words {
        let on = parity(&fx, &has_word(word), window, false).await;
        assert_planned(&on);
        let token = ravel_query::count_index_read::QueryToken::from_word(word).expect("one token");
        let want = if vocab.contains(token.as_bytes()) {
            CountIndexOutcome::Covered
        } else {
            CountIndexOutcome::Unindexed
        };
        let s = on.shortcut();
        assert_eq!(s.outputs_of(want), 1, "{word}: {s:?}");
        assert_eq!(
            s.outputs.iter().map(|(_, n)| n).sum::<u64>(),
            1,
            "{word}: {s:?}"
        );
        if want == CountIndexOutcome::Covered {
            // Every match is in the output; the tail L0 holds none.
            assert_eq!(s.covered_rows, on.count as u64, "{word}: {s:?}");
        } else {
            assert_eq!(s.covered_rows, 0, "{word}: {s:?}");
        }
        outcomes.push((word.len(), want, on.count));
    }
    // The figures the fixture dictates: `error` in four rows, each long
    // word in one, `absent` in none.
    assert_eq!(outcomes[0], (5, CountIndexOutcome::Covered, 4));
    assert_eq!(outcomes[3], (6, CountIndexOutcome::Unindexed, 0));
    assert_eq!(outcomes[10], (65, CountIndexOutcome::Covered, 1));
    assert_eq!(outcomes[11], (200, CountIndexOutcome::Covered, 1));
    for word in ["", "error disk", "\u{fffd}"] {
        let on = parity(&fx, &has_word(word), window, false).await;
        assert_not_planned(&on);
    }
    let null_word = "SELECT count(*) FROM logs WHERE has_word(body, NULL)";
    let answer = |on: bool| {
        let executor = executor(&fx.store, on);
        let req = request(null_word, fx.now, window, false);
        async move {
            executor
                .execute(TENANT, &req)
                .await
                .map(|o| (count_of(&o, null_word), o.stats.count_index.is_none()))
                .map_err(|e| e.to_string())
        }
    };
    let off = answer(false).await;
    let on = answer(true).await;
    assert_eq!(off, on, "a NULL word plans and answers as today");
    assert_eq!(
        on,
        Err("SQL execution failed: Execution error: has_word() word must be a non-null Utf8 literal"
            .to_string()),
        "a NULL word is refused as today"
    );
}

/// `A` = 9 rows over three blocks at 10..=18 s, `B` = 3 rows at
/// 100..=102 s, `C` = 3 rows at 200..=202 s, every row holding `error`.
fn window_parts() -> Vec<Vec<Row>> {
    let a = (0..9).map(|i| row(at(10 + i), "error a", "u1")).collect();
    let b = (0..3).map(|i| row(at(100 + i), "error b", "u1")).collect();
    let c = (0..3).map(|i| row(at(200 + i), "error c", "u1")).collect();
    vec![a, b, c]
}

/// One output whose objects lie inside, straddle and lie outside the
/// window, with `BETWEEN`, half-open bounds, and the request window applied
/// as a row filter (`row_window`) or as the listing bound only.
#[tokio::test]
async fn windowed_count_parity() {
    let fx = fixture(&window_parts(), 3, None, None, None).await;
    let sql = has_word("error");
    let (lo, hi) = (at(14), at(101));

    let between = format!(
        "{sql} AND ts BETWEEN to_timestamp_nanos({lo}) AND to_timestamp_nanos({})",
        at(150)
    );
    let half_open =
        format!("{sql} AND ts >= to_timestamp_nanos({lo}) AND ts < to_timestamp_nanos({hi})");
    let request_window = TimeRange {
        start_ns: lo,
        end_ns: hi,
    };
    for (stmt, window, row_window, want) in [
        // The window from the request alone, as a row filter: A's rows
        // 14..=18 s and B's first row. The statement has no `ts` bound.
        (sql.as_str(), request_window, true, 6),
        // A's rows 14..=18 s and all of B.
        (between.as_str(), fx.whole(), false, 8),
        (between.as_str(), fx.whole(), true, 8),
        // A's rows 14..=18 s and B's first row.
        (half_open.as_str(), fx.whole(), false, 6),
        (half_open.as_str(), fx.whole(), true, 6),
    ] {
        let on = parity(&fx, stmt, window, row_window).await;
        assert_planned(&on);
        assert_eq!(on.count, want, "{stmt} row_window={row_window}");
        let s = on.shortcut();
        assert_eq!(s.rows_total_outputs, 0, "{stmt}: {s:?}");
        assert_eq!(s.outputs_of(CountIndexOutcome::Stale), 0, "{stmt}: {s:?}");
        assert_eq!(s.outputs_of(CountIndexOutcome::Covered), 1, "{stmt}: {s:?}");
    }
    // As the listing bound only, the window widens to whole segments.
    let on = parity(&fx, &sql, request_window, false).await;
    assert_planned(&on);
}

/// Blocks 3, 1, 1 with OBJECTS stating 2, 2, 1 under a windowless `.dreq`,
/// and a window holding A and B whole: the reader hands the verify items
/// OBJECTS' block counts, A's real 3 voids the output, and it is scanned
/// whole: 12. Trusting the listed counts reads A's blocks 0 and 1 and a
/// block of B that does not exist: 9.
#[tokio::test]
async fn verify_block_count_mismatch_scans_the_output() {
    let fx = fixture(
        &window_parts(),
        3,
        Some(&[2, 2, 1]),
        None,
        Some(("u2", (0, 0))),
    )
    .await;
    let sql = format!(
        "{} AND ts BETWEEN to_timestamp_nanos({}) AND to_timestamp_nanos({})",
        has_word("error"),
        at(10),
        at(150)
    );
    let on = parity(&fx, &sql, fx.whole(), false).await;
    assert_planned(&on);
    assert_eq!(on.count, 12);
    let s = on.shortcut();
    assert_eq!(s.outputs_of(CountIndexOutcome::ErasurePending), 1, "{s:?}");
    assert_eq!(s.voided_outputs, 1, "{s:?}");
}

/// The switch-off EXPLAIN of `has_word("error")` over the worked fixture,
/// pinned as text: with the switch off the plan is today's scan, whatever a
/// config struct compares equal to.
const SWITCH_OFF_PLAN: &str = "\
ProjectionExec: expr=[count(Int64(1))@0 as count(*)]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
        RepartitionExec: partitioning=RoundRobinBatch(8), input_partitions=4
          LogsScanExec: partitions=4, content=1, prune=0, projection=[]
";

/// With the switch off the plan is today's, byte for byte (the pinned
/// literal), the statement reads no index object and reports no
/// `countIndex`; with it on the same statement plans `CountIndexExec` and
/// reads the index.
#[tokio::test]
async fn rollback_switches_restore_scan() {
    let fx = worked(None).await;
    let sql = has_word("error");
    let off = run(&fx, false, &sql, fx.whole(), false).await;
    assert_eq!(off.plan, SWITCH_OFF_PLAN, "switch-off plan:\n{}", off.plan);
    assert_not_planned(&off);
    assert_eq!(off.count, 4);

    let on = run(&fx, true, &sql, fx.whole(), false).await;
    assert_planned(&on);
    assert_ne!(on.plan, SWITCH_OFF_PLAN);
    assert!(on.cidx_gets() >= 1);
    assert_eq!(on.count, off.count);
}

/// A fully covered output in a window that lists nothing else: the answer
/// is the scan's, the run reads no data object (every level-0 and level-1
/// data key ends in `.rseg`), only catalog and index objects, and scans no
/// block. The switch-off run of the same statement reads both parts under
/// the same filter, which shows the filter matches real data keys.
#[tokio::test]
async fn covered_output_reads_no_body_page() {
    let fx = fixture(&[p1_rows(), p2_rows()], 2, None, None, None).await;
    let hour = TimeRange {
        start_ns: i64::from(HOUR) * NS_PER_HOUR,
        end_ns: i64::from(HOUR + 1) * NS_PER_HOUR - 1,
    };
    let sql = has_word("error");
    let off = run(&fx, false, &sql, hour, false).await;
    let off_data: BTreeSet<&str> = off.data_gets().into_iter().collect();
    assert_eq!(off_data.len(), 2, "{:?}", off.requests);
    assert!(off_data.iter().all(|k| k.contains("/l1/")), "{off_data:?}");

    let on = parity(&fx, &sql, hour, false).await;
    assert_planned(&on);
    assert_eq!(on.count, 3);
    assert_eq!(on.stats.blocks_scanned, 0);
    assert_eq!(on.shortcut().scan_segments, 0);
    assert_eq!(on.shortcut().outputs_of(CountIndexOutcome::Covered), 1);
    assert!(on.data_gets().is_empty(), "{:?}", on.requests);
    assert!(on.cidx_gets() >= 1, "{:?}", on.requests);
}

// ---------------------------------------------------------------------------
// Erasure over the merged resource, scope and record view

/// P1 and P2 hold five `error` rows: r1 (resource `host.name=h2`, 10 s), r2
/// (scope `scope.tag=s2`, 11 s), r3 (12 s), r5 (`h2`, 20 s) and r6 (21 s).
fn subject_parts() -> Vec<Vec<Row>> {
    vec![
        vec![
            host_row(at(10), "r1 error", "h2"),
            scope_row(at(11), "r2 error", "s2"),
            row(at(12), "r3 error", "u1"),
            row(at(13), "x fine", "u1"),
        ],
        vec![
            host_row(at(20), "r5 error", "h2"),
            row(at(21), "r6 error", "u1"),
        ],
    ]
}

/// A `.dreq` whose subject is named only in a resource or a scope
/// attribute, windowed and windowless, refuses the shortcut for the output
/// and the verify read drops the rows it erases, as the scan does. The last
/// erases every row, all of which sit under resource `service.name=api`.
#[tokio::test]
async fn resource_and_scope_erasures_apply_to_verify_reads() {
    for (d, want) in [
        (dreq("host.name", "h2", (0, 0)), 3),
        (dreq("host.name", "h2", (at(0), at(15))), 4),
        (dreq("scope.tag", "s2", (0, 0)), 4),
        (dreq("scope.tag", "s2", (at(0), at(15))), 4),
        (dreq("scope.tag", "s2", (at(12), at(30))), 5),
        (dreq("service.name", "api", (0, 0)), 0),
    ] {
        let fx = fixture_groups(
            &[Group::new(HOUR, subject_parts(), 2)],
            None,
            std::slice::from_ref(&d),
        )
        .await;
        let on = parity(&fx, &has_word("error"), fx.whole(), false).await;
        assert_planned(&on);
        assert_eq!(on.count, want, "{d:?}");
        let s = on.shortcut();
        assert_eq!(
            s.outputs_of(CountIndexOutcome::ErasurePending),
            1,
            "{d:?}: {s:?}"
        );
        assert_eq!(s.covered_rows, 0, "{d:?}: {s:?}");
        assert!(s.verify_blocks_decoded >= 1, "{d:?}: {s:?}");
        assert_eq!(s.scan_segments, 1, "the tail L0 alone: {d:?}: {s:?}");
    }
}

/// A part whose catalog max (14 s) is below its last row (16 s): a `.dreq`
/// for resource `host.name=h2` over `[15 s, 20 s)` misses the output's
/// catalog bounds, so the output stays covered, while the erased row at
/// 16 s sits in the edge block `[12 s, 16 s]` of `ts >= 13 s`. The edge read
/// drops it through the merged view, as the scan does: 0, not 1.
#[tokio::test]
async fn edge_blocks_apply_the_merged_view() {
    let part = vec![
        row(at(10), "a0 error", "u1"),
        row(at(11), "a1 error", "u1"),
        row(at(12), "a2 error", "u1"),
        host_row(at(16), "a3 error", "h2"),
    ];
    let group = Group {
        declared_max: Some(at(14)),
        ..Group::new(HOUR, vec![part], 2)
    };
    let fx = fixture_groups(&[group], None, &[dreq("host.name", "h2", (at(15), at(20)))]).await;
    let sql = format!(
        "{} AND ts >= to_timestamp_nanos({})",
        has_word("error"),
        at(13)
    );
    let on = parity(&fx, &sql, fx.whole(), false).await;
    assert_planned(&on);
    assert_eq!(on.count, 0);
    let s = on.shortcut();
    assert_eq!(s.outputs_of(CountIndexOutcome::Covered), 1, "{s:?}");
    assert_eq!(s.edge_blocks_decoded, 1, "{s:?}");
    assert_eq!(s.verify_blocks_decoded, 0, "{s:?}");
    assert_eq!(s.covered_rows, 0, "{s:?}");
}

/// A row whose `stream_attrs` blob does not decode, in an output a pending
/// windowless `.dreq` on a resource attribute overlaps: the verify read must
/// decode the blob to apply the erasure, so the statement fails with the
/// same error class and client message with the switch on as with it off,
/// and no count is returned. Counting the output from its index would
/// answer 3, the count both paths give with no `.dreq`.
#[tokio::test]
async fn undecodable_stream_attrs_fail_the_verify_like_the_scan() {
    assert!(ravel_logseg::record::decode_stream_attrs(&BAD_STREAM_ATTRS).is_err());
    let parts = || {
        vec![
            vec![
                row(at(10), "r1 error", "u1"),
                Row {
                    bad_stream_attrs: true,
                    ..row(at(11), "r2 error", "u1")
                },
            ],
            vec![row(at(20), "r3 error", "u1")],
        ]
    };
    let fx = fixture_groups(
        &[Group::new(HOUR, parts(), 2)],
        None,
        &[dreq("host.name", "h2", (0, 0))],
    )
    .await;
    let sql = has_word("error");
    let req = request(&sql, fx.now, fx.whole(), false);
    let mut errors = Vec::new();
    for switch in [false, true] {
        let executor = executor(&fx.store, switch);
        let plan = executor
            .explain(TENANT, &req)
            .await
            .expect("explain")
            .plan_text;
        assert_eq!(plan.contains("CountIndexExec"), switch, "{plan}");
        fx.store.take();
        let err = executor
            .execute(TENANT, &req)
            .await
            .map(|o| count_of(&o, &sql))
            .expect_err("the blob fails the statement");
        // The scan's error crosses a partition exchange and arrives as
        // `Shared`, carrying the class and message it was raised with; the
        // client sees only those two.
        errors.push((err.class(), err.client_message(), format!("{err:?}")));
    }
    assert_eq!(errors[0].0, errors[1].0, "{errors:?}");
    assert_eq!(errors[0].1, errors[1].1, "{errors:?}");
    assert_eq!(errors[0].0, ErrorClass::Internal, "{errors:?}");
    assert_eq!(errors[0].1, MSG_CORRUPT, "{errors:?}");
    assert!(
        errors[1].2.contains("CorruptStreamAttrs"),
        "the verify read's own decode failed: {errors:?}"
    );

    // With no `.dreq` nothing decodes the blob: the output is covered and
    // its index counts the row, as the scan does.
    let fx = fixture_groups(&[Group::new(HOUR, parts(), 2)], None, &[]).await;
    let on = parity(&fx, &sql, fx.whole(), false).await;
    assert_planned(&on);
    assert_eq!(on.count, 3);
    let s = on.shortcut();
    assert_eq!(s.outputs_of(CountIndexOutcome::Covered), 1, "{s:?}");
}

/// A recorded format version this build cannot read (ADR-2708 D5a).
const UNREADABLE_VERSION: u32 = ravel_logseg::footer::VERSION as u32 + 100;

/// The statement with the switch off and on: each run's plan carries the
/// shortcut exactly when the switch is on, and each fails. Returns each
/// run's error class, client message, `Debug` and `.cidx` GETs.
async fn errors_both_ways(fx: &Fx, sql: &str) -> Vec<(ErrorClass, String, String, usize)> {
    let req = request(sql, fx.now, fx.whole(), false);
    let mut errors = Vec::new();
    for switch in [false, true] {
        let executor = executor(&fx.store, switch);
        let plan = executor
            .explain(TENANT, &req)
            .await
            .expect("explain")
            .plan_text;
        assert_eq!(plan.contains("CountIndexExec"), switch, "{plan}");
        fx.store.take();
        let err = executor
            .execute(TENANT, &req)
            .await
            .map(|o| count_of(&o, sql))
            .expect_err("the unreadable version fails the statement");
        let cidx = fx
            .store
            .take()
            .iter()
            .filter_map(Req::get_key)
            .filter(|k| k.ends_with(".cidx"))
            .count();
        errors.push((err.class(), err.client_message(), format!("{err:?}"), cidx));
    }
    errors
}

/// A covered output whose part 0 records a format version this build cannot
/// read: the scan refuses it before any read, and so does the shortcut,
/// with the same class and client message and no `.cidx` read, although
/// the index alone could count the output without opening an object.
#[tokio::test]
async fn unreadable_version_in_a_covered_output_fails_like_the_scan() {
    let group = Group {
        declared_version: Some(UNREADABLE_VERSION),
        ..Group::new(HOUR, vec![p1_rows(), p2_rows()], 2)
    };
    let fx = fixture_groups(&[group], None, &[]).await;
    let sql = has_word("error");
    let errors = errors_both_ways(&fx, &sql).await;
    assert_eq!(errors[0].0, errors[1].0, "{errors:?}");
    assert_eq!(errors[0].1, errors[1].1, "{errors:?}");
    assert_eq!(errors[0].0, ErrorClass::Unsupported, "{errors:?}");
    assert!(
        errors[0]
            .1
            .contains(&format!("version {UNREADABLE_VERSION} is outside")),
        "{errors:?}"
    );
    // The scan's error crosses a partition exchange as `Shared`; the
    // shortcut's is the typed refusal itself.
    assert!(
        errors[1].2.starts_with("LogFetch(UnsupportedVersion {")
            && errors[1]
                .2
                .ends_with(&format!("version: {UNREADABLE_VERSION} }})")),
        "{errors:?}"
    );
    assert_eq!(
        errors[1].3, 0,
        "no .cidx GET before the refusal: {errors:?}"
    );
}

/// The refusal covers the scan's window only: an output with an unreadable
/// version wholly before a `ts` bound is skipped by the scan, and the
/// shortcut counts the output inside the window.
#[tokio::test]
async fn unreadable_version_outside_the_window_is_not_refused() {
    let later = HOUR + 1;
    let groups = [
        Group {
            declared_version: Some(UNREADABLE_VERSION),
            ..Group::new(HOUR, vec![p1_rows()], 2)
        },
        Group::new(
            later,
            vec![vec![
                row(at_in(later, 10), "r5 error", "u1"),
                row(at_in(later, 11), "r6 error", "u1"),
                row(at_in(later, 12), "w fine", "u1"),
            ]],
            2,
        ),
    ];
    let fx = fixture_groups(&groups, None, &[]).await;
    let sql = format!(
        "{} AND ts >= to_timestamp_nanos({})",
        has_word("error"),
        at_in(later, 0)
    );
    let on = parity(&fx, &sql, fx.whole(), false).await;
    assert_planned(&on);
    assert_eq!(on.count, 2);
    let s = on.shortcut();
    assert_eq!(s.outputs_of(CountIndexOutcome::Covered), 1, "{s:?}");
    assert_eq!(s.covered_rows, 2);
}

// ---------------------------------------------------------------------------
// Block-subset opens

fn ranged(fx: &Fx, on: bool) -> SqlExecutor {
    executor_full(
        &fx.store,
        SqlConfig {
            count_index_reads: on,
            ..SqlConfig::default()
        },
        |f| f.with_block_range_threshold(0).with_suffix_len(1024),
    )
}

/// The absolute `[start, end)` byte extents of every page of `block` in
/// `object`.
fn block_page_extents(object: &[u8], block: u32) -> Vec<(u64, u64)> {
    let footer = ravel_logseg::footer::open(object).expect("footer");
    let blocks_at = footer
        .section(ravel_logseg::footer::kind::BLOCKS)
        .expect("BLOCKS")
        .offset;
    let reader = RlogReader::new(object, &RlogConfig::default()).expect("open");
    reader
        .directories()
        .page_dir()
        .block_pages(block)
        .expect("block pages")
        .into_iter()
        .map(|p| (blocks_at + p.offset, blocks_at + p.offset + p.desc.len))
        .collect()
}

/// The `[start, end)` byte ranges of every GET of `key` in `requests`.
fn fetched_ranges(requests: &[Req], key: &str, size: u64) -> Vec<(u64, u64)> {
    requests
        .iter()
        .filter_map(|r| match r {
            Req::Get(k, range) if k == key => Some(match *range {
                GetRange::Full => (0, size),
                GetRange::Range(start, end) => (start, end),
                GetRange::Suffix(n) => (size - n.min(size), size),
            }),
            _ => None,
        })
        .collect()
}

fn overlaps(a: (u64, u64), b: (u64, u64)) -> bool {
    a.0 < b.1 && b.0 < a.1
}

/// One part of ten blocks of two rows each, one row group per block, every
/// row holding `error` and a long incompressible tail, read ranged (block
/// range threshold 0). `[250 ms, 9250 ms]` makes blocks 0 and 9 edge blocks
/// and 1..=8 inside: 16 rows from the index, 2 from the edges. No GET of the
/// part overlaps a page of blocks 1..=8, while a GET does overlap a page of
/// each edge block.
#[tokio::test]
async fn edge_read_fetches_only_edge_blocks() {
    let filler = |i: i64| -> String {
        (0..40)
            .map(|k| {
                blake3::hash(format!("{i}-{k}").as_bytes())
                    .to_hex()
                    .to_string()
            })
            .collect()
    };
    let rows: Vec<Row> = (0..20)
        .map(|i| row(at_ms(500 * i), &format!("error {}", filler(i)), "u1"))
        .collect();
    let group = Group {
        group_blocks: 1,
        ..Group::new(HOUR, vec![rows], 2)
    };
    let fx = fixture_groups(&[group], None, &[]).await;
    let sql = format!(
        "{} AND ts BETWEEN to_timestamp_nanos({}) AND to_timestamp_nanos({})",
        has_word("error"),
        at_ms(250),
        at_ms(9250)
    );
    let on = parity_on(
        &fx,
        &ranged(&fx, false),
        &ranged(&fx, true),
        &sql,
        fx.whole(),
        false,
    )
    .await;
    assert_planned(&on);
    assert_eq!(on.count, 18);
    let s = on.shortcut();
    assert_eq!(s.outputs_of(CountIndexOutcome::Covered), 1, "{s:?}");
    assert_eq!(s.covered_rows, 16, "{s:?}");
    assert_eq!(s.edge_blocks_decoded, 2, "{s:?}");

    let part = on
        .data_gets()
        .into_iter()
        .find(|k| k.contains("/l1/"))
        .expect("the part is read")
        .to_string();
    let object = fx
        .raw
        .get(&part, GetRange::Full)
        .await
        .expect("get part")
        .data;
    let fetched = fetched_ranges(&on.requests, &part, object.len() as u64);
    for block in 1..=8 {
        for page in block_page_extents(&object, block) {
            let hit: Vec<_> = fetched.iter().filter(|f| overlaps(**f, page)).collect();
            assert!(
                hit.is_empty(),
                "block {block}'s page {page:?} fetched by {hit:?}"
            );
        }
    }
    for block in [0, 9] {
        assert!(
            block_page_extents(&object, block)
                .into_iter()
                .any(|page| fetched.iter().any(|f| overlaps(*f, page))),
            "edge block {block} not fetched: {fetched:?}"
        );
    }
}

/// A has blocks of `error`, `fine`, `error` rows (10..=18 s), B one `error`
/// block (100..=102 s), C one (200..=202 s).
fn gapped_parts() -> Vec<Vec<Row>> {
    let a = (0..9)
        .map(|i| {
            let body = if (3..6).contains(&i) {
                "fine a"
            } else {
                "error a"
            };
            row(at(10 + i), body, "u1")
        })
        .collect();
    let b = (0..3).map(|i| row(at(100 + i), "error b", "u1")).collect();
    let c = (0..3).map(|i| row(at(200 + i), "error c", "u1")).collect();
    vec![a, b, c]
}

/// Under a windowless `.dreq` and read ranged, the verify opens A with only
/// its blocks 0 and 2, the ones the index counts `error` in, and compares
/// A's real block count, 3, not the subset's 2, with OBJECTS': an honest
/// index voids nothing. A miscounted one still voids its output.
#[tokio::test]
async fn verify_subset_open_keeps_the_real_block_count() {
    let sql = format!(
        "{} AND ts BETWEEN to_timestamp_nanos({}) AND to_timestamp_nanos({})",
        has_word("error"),
        at(10),
        at(150)
    );
    let fx = fixture(&gapped_parts(), 3, None, None, Some(("u2", (0, 0)))).await;
    let on = parity_on(
        &fx,
        &ranged(&fx, false),
        &ranged(&fx, true),
        &sql,
        fx.whole(),
        false,
    )
    .await;
    assert_planned(&on);
    assert_eq!(on.count, 9);
    let s = on.shortcut();
    assert_eq!(s.outputs_of(CountIndexOutcome::ErasurePending), 1, "{s:?}");
    assert_eq!(s.voided_outputs, 0, "{s:?}");
    assert_eq!(s.verify_blocks_decoded, 3, "{s:?}");

    let fx = fixture(
        &window_parts(),
        3,
        Some(&[2, 2, 1]),
        None,
        Some(("u2", (0, 0))),
    )
    .await;
    let on = parity_on(
        &fx,
        &ranged(&fx, false),
        &ranged(&fx, true),
        &sql,
        fx.whole(),
        false,
    )
    .await;
    assert_eq!(on.count, 12);
    assert_eq!(on.shortcut().voided_outputs, 1, "{:?}", on.shortcut());
}

// ---------------------------------------------------------------------------
// Request budgets

/// The logs scan's partitions, and so the verify and edge reads in flight.
const PARTITIONS: usize = 4;

fn budget_executor(store: &Arc<RecordingStore>, on: bool, limit: RequestLimit) -> SqlExecutor {
    executor_with(
        store,
        SqlConfig {
            engine: EngineConfig {
                max_s3_requests: limit,
                sql_partition_count: Some(PARTITIONS),
                ..EngineConfig::default()
            },
            count_index_reads: on,
            ..SqlConfig::default()
        },
    )
}

/// The statement's reads with no request limit and the switch on, after
/// checking that the statement's accounted requests are exactly the reads
/// the store saw, so a limit on one bounds the other.
async fn unlimited_reads(fx: &Fx, sql: &str, window: TimeRange) -> Vec<Req> {
    fx.store.take();
    let outcome = budget_executor(&fx.store, true, RequestLimit::Unlimited)
        .execute(TENANT, &request(sql, fx.now, window, false))
        .await
        .expect("unlimited");
    assert!(outcome.stats.count_index.is_some(), "the shortcut ran");
    let reads: Vec<Req> = fx.store.take().into_iter().filter(Req::is_read).collect();
    assert_eq!(
        outcome.accounting.total_s3_requests(),
        reads.len() as u64,
        "accounted requests are the store's reads"
    );
    reads
}

/// The statement under a limit of `limit` requests: its error and how many
/// reads the store saw.
async fn limited(fx: &Fx, on: bool, limit: u64, sql: &str, window: TimeRange) -> (SqlError, u64) {
    fx.store.take();
    let err = budget_executor(&fx.store, on, RequestLimit::Bounded(limit))
        .execute(TENANT, &request(sql, fx.now, window, false))
        .await
        .map(|o| count_of(&o, sql))
        .expect_err("the limit refuses");
    let reads = fx.store.take().iter().filter(|r| r.is_read()).count() as u64;
    (err, reads)
}

/// Reads before the first `.cidx` GET: the resolve's.
fn resolve_reads(reads: &[Req]) -> u64 {
    reads
        .iter()
        .position(|r| r.get_key().is_some_and(|k| k.ends_with(".cidx")))
        .expect("an index read") as u64
}

/// The switch-on statement over `limit` is refused with the scan's typed
/// error, and the store saw at most `in_flight` reads past the limit. The
/// switch-off scan, which reads fewer objects than the shortcut over some
/// fixtures, is refused the same way over a limit one read past the
/// resolve's, `reads` being the unlimited switch-on run's.
async fn assert_refused_like_the_scan(
    fx: &Fx,
    sql: &str,
    window: TimeRange,
    reads: &[Req],
    limit: u64,
    in_flight: usize,
) {
    let (err, seen) = limited(fx, true, limit, sql, window).await;
    assert!(
        matches!(err, SqlError::RequestBudgetExceeded { max, .. } if max == limit),
        "{err:?}"
    );
    assert!(
        seen <= limit + in_flight as u64,
        "the store saw {seen} reads under a limit of {limit} with {in_flight} in flight"
    );
    let off_limit = resolve_reads(reads) + 1;
    let (off, _) = limited(fx, false, off_limit, sql, window).await;
    assert!(
        matches!(off, SqlError::RequestBudgetExceeded { max, .. } if max == off_limit),
        "{off:?}"
    );
}

/// Forty covered outputs of two `.cidx` reads each: a limit a few requests
/// past the first index read refuses with the scan's error, and the reader
/// issues at most `READ_CONCURRENCY` reads past it.
#[tokio::test]
async fn request_limit_stops_index_reads() {
    let groups: Vec<Group> = (0..40)
        .map(|g| {
            let hour = HOUR + g;
            Group::new(
                hour,
                vec![vec![
                    row(at_in(hour, 10), "error", "u1"),
                    row(at_in(hour, 11), "error x", "u1"),
                ]],
                2,
            )
        })
        .collect();
    let fx = fixture_groups(&groups, None, &[]).await;
    let sql = has_word("error");
    let reads = unlimited_reads(&fx, &sql, fx.whole()).await;
    let is_cidx = |r: &Req| r.get_key().is_some_and(|k| k.ends_with(".cidx"));
    let first = reads.iter().position(is_cidx).expect("an index read");
    assert!(reads.iter().filter(|r| is_cidx(r)).count() >= 80);
    assert_refused_like_the_scan(
        &fx,
        &sql,
        fx.whole(),
        &reads,
        first as u64 + 3,
        READ_CONCURRENCY,
    )
    .await;
}

/// One erasure-pending output of 24 parts, each a verify item: a limit two
/// requests past the first verify read refuses with the scan's error, and
/// at most the scan's partitions read past it.
#[tokio::test]
async fn request_limit_stops_verify_reads() {
    let parts: Vec<Vec<Row>> = (0..24)
        .map(|i| vec![row(at(10 + i), &format!("error p{i}"), "u1")])
        .collect();
    let fx = fixture_groups(
        &[Group::new(HOUR, parts, 2)],
        None,
        &[dreq("user", "nobody", (0, 0))],
    )
    .await;
    let sql = has_word("error");
    let reads = unlimited_reads(&fx, &sql, fx.whole()).await;
    let first = reads
        .iter()
        .position(|r| r.get_key().is_some_and(is_data_key))
        .expect("a verify read");
    assert_refused_like_the_scan(&fx, &sql, fx.whole(), &reads, first as u64 + 2, PARTITIONS).await;
}

/// One covered output of 24 parts that each straddle `ts >= 11 s`: a limit
/// two requests past the first edge read (the second read of a part, after
/// its SKIP_IDX) refuses with the scan's error, and at most the scan's
/// partitions read past it.
#[tokio::test]
async fn request_limit_stops_edge_reads() {
    let parts: Vec<Vec<Row>> = (0..24)
        .map(|i| {
            (10..14)
                .map(|s| row(at(s), &format!("error p{i}"), "u1"))
                .collect()
        })
        .collect();
    let fx = fixture_groups(&[Group::new(HOUR, parts, 2)], None, &[]).await;
    let sql = format!(
        "{} AND ts >= to_timestamp_nanos({})",
        has_word("error"),
        at(11)
    );
    let reads = unlimited_reads(&fx, &sql, fx.whole()).await;
    let mut seen = BTreeSet::new();
    let first = reads
        .iter()
        .position(|r| {
            r.get_key()
                .is_some_and(|k| is_data_key(k) && !seen.insert(k.to_string()))
        })
        .expect("an edge read");
    assert_refused_like_the_scan(&fx, &sql, fx.whole(), &reads, first as u64 + 2, PARTITIONS).await;
}

// ---------------------------------------------------------------------------
// Fallbacks and edge shapes

/// Two outputs: `HOUR` (A, B, C) whose OBJECTS miscount A under a `.dreq`
/// over its rows only, and `HOUR + 1` (P1 shifted an hour), which it
/// misses. The first is voided and scanned whole, the second counted.
#[tokio::test]
async fn voided_output_beside_a_covered_one() {
    let a = Group {
        block_counts: Some(vec![2, 2, 1]),
        ..Group::new(HOUR, window_parts(), 3)
    };
    let shifted: Vec<Row> = p1_rows()
        .into_iter()
        .map(|r| Row {
            ts: r.ts + NS_PER_HOUR,
            ..r
        })
        .collect();
    let b = Group::new(HOUR + 1, vec![shifted], 2);
    let fx = fixture_groups(&[a, b], None, &[dreq("user", "u2", (at(0), at(300)))]).await;
    let on = parity(&fx, &has_word("error"), fx.whole(), false).await;
    assert_planned(&on);
    assert_eq!(on.count, 17);
    let s = on.shortcut();
    assert_eq!(s.outputs_of(CountIndexOutcome::ErasurePending), 1, "{s:?}");
    assert_eq!(s.outputs_of(CountIndexOutcome::Covered), 1, "{s:?}");
    assert_eq!(s.voided_outputs, 1, "{s:?}");
    assert_eq!(s.covered_rows, 2, "{s:?}");
    assert_eq!(s.scan_segments, 4, "A, B, C and the tail L0: {s:?}");
}

/// An index padded with terms past the tail read under a statement memory
/// pool smaller than that read: the reservation is refused before any GET,
/// the output is `reservation_refused` and scanned, and the answer is the
/// scan's.
#[tokio::test]
async fn reservation_refusal_falls_back_to_the_scan() {
    let group = Group {
        padding_terms: 4_000,
        ..Group::new(HOUR, vec![p1_rows(), p2_rows()], 2)
    };
    let fx = fixture_groups(&[group], None, &[]).await;
    let small = |on: bool| {
        executor_with(
            &fx.store,
            SqlConfig {
                max_query_bytes: 16 * 1024,
                count_index_reads: on,
                ..SqlConfig::default()
            },
        )
    };
    let on = parity_on(
        &fx,
        &small(false),
        &small(true),
        &has_word("error"),
        fx.whole(),
        false,
    )
    .await;
    assert_planned(&on);
    assert_eq!(on.count, 3);
    let s = on.shortcut();
    assert_eq!(
        s.outputs_of(CountIndexOutcome::ReservationRefused),
        1,
        "{s:?}"
    );
    assert_eq!(s.covered_rows, 0, "{s:?}");
    assert_eq!(s.scan_segments, 3, "both parts and the tail L0: {s:?}");
    assert_eq!(on.cidx_gets(), 0, "{:?}", on.requests);
}

/// A pool refusal while a verify block's decoded rows are reserved does not
/// fall back to the scan: the `.cidx` reads fit the pool, the block's rows do
/// not, and the statement fails with the block reservation's error.
#[tokio::test]
async fn verify_block_reservation_refusal_fails_the_statement() {
    let body = format!("error {}", "b".repeat(4_096));
    let rows: Vec<Row> = (0..8)
        .map(|i| row(at(10 + i), &body, if i == 0 { "u2" } else { "u1" }))
        .collect();
    let fx = fixture(&[rows], 8, None, None, Some(("u2", (0, 0)))).await;
    let executor = executor_with(
        &fx.store,
        SqlConfig {
            max_query_bytes: 16 * 1024,
            count_index_reads: true,
            ..SqlConfig::default()
        },
    );
    let req = request(&has_word("error"), fx.now, fx.whole(), false);
    fx.store.take();
    let err = executor
        .execute(TENANT, &req)
        .await
        .expect_err("the verify block's rows exceed the pool");
    let requests = fx.store.take();
    assert!(
        requests
            .iter()
            .any(|r| matches!(r, Req::Get(key, _) if key.ends_with(".cidx"))),
        "the index was read before the block: {requests:?}"
    );
    assert!(
        err.to_string().contains("logs count-index block"),
        "the block reservation refused: {err}"
    );
}

/// A `NotFound` on the first data-object GET, a verify read: the statement
/// re-resolves once and retries, and the retry runs the shortcut again and
/// answers as the scan does.
#[tokio::test]
async fn missing_object_retries_the_shortcut() {
    let base = worked(Some(("u2", (at(0), at(30))))).await;
    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::Get, ScriptedFault::NotFoundBlip)
            .with_key_contains(".rseg")
            .with_occurrence(Occurrence::Nth(1)),
    );
    let faults = Arc::new(FaultStore::new(Arc::clone(&base.raw), plan));
    let fx = Fx {
        store: Arc::new(RecordingStore {
            inner: faults.clone(),
            log: Mutex::new(Vec::new()),
        }),
        raw: Arc::clone(&base.raw),
        now: base.now,
    };
    let sql = has_word("error");
    let on = run(&fx, true, &sql, fx.whole(), false).await;
    assert_eq!(faults.fault_count(Op::Get, FaultKind::NotFoundBlip), 1);
    assert_eq!(on.stats.resolves, 2, "{:?}", on.stats);
    assert_eq!(on.stats.attempts, 2, "{:?}", on.stats);
    assert_planned(&on);
    let s = on.shortcut();
    assert_eq!(s.outputs_of(CountIndexOutcome::ErasurePending), 1, "{s:?}");
    assert!(s.verify_blocks_decoded >= 1, "{s:?}");
    let off = run(&fx, false, &sql, fx.whole(), false).await;
    assert_eq!(on.count, off.count);
    assert_eq!(on.count, 3);
}

/// A window before every object: the resolve serves no segment. The folded
/// group it collected has no served segment, so it is not part of the
/// statement: the shortcut answers 0 with no output, no `.cidx` GET and no
/// data object read.
#[tokio::test]
async fn zero_segments() {
    let fx = worked(None).await;
    let before = TimeRange {
        start_ns: i64::from(HOUR - 5) * NS_PER_HOUR,
        end_ns: i64::from(HOUR - 4) * NS_PER_HOUR,
    };
    let on = parity(&fx, &has_word("error"), before, false).await;
    assert_eq!(on.count, 0);
    assert_eq!(on.stats.segments, 0, "{:?}", on.stats);
    assert_planned(&on);
    let s = on.shortcut();
    assert_eq!(s.outputs.iter().map(|(_, n)| n).sum::<u64>(), 0, "{s:?}");
    assert_eq!(s.covered_rows, 0, "{s:?}");
    assert_eq!(s.scan_segments, 0, "{s:?}");
    assert_eq!(s.probe_get_requests, 0, "{s:?}");
    assert_eq!(on.cidx_gets(), 0, "{:?}", on.requests);
    assert!(on.data_gets().is_empty(), "{:?}", on.requests);
}

/// Forty indexed outputs, one per hour, and a `ts` range holding only the
/// first hour's rows: the resolve collects every hour, but only the first
/// output is read (its tail and DICT block, one request more than the
/// scan's read of its data object). A request limit the switch-off scan
/// fits in with that one to spare therefore holds the switch-on statement
/// too, which reading the other 39 outputs' indexes would push 78 requests
/// past it.
#[tokio::test]
async fn out_of_window_outputs_do_not_spend_the_request_limit() {
    let groups: Vec<Group> = (0..40)
        .map(|g| {
            let hour = HOUR + g;
            Group::new(
                hour,
                vec![vec![
                    row(at_in(hour, 10), "error", "u1"),
                    row(at_in(hour, 11), "error x", "u1"),
                ]],
                2,
            )
        })
        .collect();
    let fx = fixture_groups(&groups, None, &[]).await;
    let sql = format!(
        "{} AND ts BETWEEN to_timestamp_nanos({}) AND to_timestamp_nanos({})",
        has_word("error"),
        at(10),
        at(11)
    );
    let on = parity(&fx, &sql, fx.whole(), false).await;
    assert_eq!(on.count, 2);
    assert_planned(&on);
    let s = on.shortcut();
    assert_eq!(s.outputs.iter().map(|(_, n)| n).sum::<u64>(), 1, "{s:?}");
    assert_eq!(s.outputs_of(CountIndexOutcome::Covered), 1, "{s:?}");
    assert_eq!(s.rows_total_outputs, 1, "{s:?}");
    assert_eq!(s.probe_get_requests, 2, "{s:?}");
    assert_eq!(on.cidx_gets(), 2, "{:?}", on.requests);

    // The scan reads the first output's one data object; the shortcut reads
    // its tail and DICT block instead, one request more, and nothing for the
    // other 39 outputs.
    fx.store.take();
    let off = budget_executor(&fx.store, false, RequestLimit::Unlimited)
        .execute(TENANT, &request(&sql, fx.now, fx.whole(), false))
        .await
        .expect("the scan");
    let scan_reads = fx.store.take().iter().filter(|r| r.is_read()).count() as u64;
    assert_eq!(off.accounting.total_s3_requests(), scan_reads);
    let reads = unlimited_reads(&fx, &sql, fx.whole()).await;
    assert_eq!(reads.len() as u64, scan_reads + 1, "{reads:?}");
    let limit = scan_reads + 1;
    for switch in [false, true] {
        fx.store.take();
        let outcome = budget_executor(&fx.store, switch, RequestLimit::Bounded(limit))
            .execute(TENANT, &request(&sql, fx.now, fx.whole(), false))
            .await
            .unwrap_or_else(|e| panic!("switch {switch}, limit {limit}: {e:?}"));
        assert_eq!(count_of(&outcome, &sql), 2, "switch {switch}");
        assert_eq!(outcome.stats.count_index.is_some(), switch);
    }
}

/// `ts >= 20 s AND ts < 10 s` selects nothing: 0, planned as today.
#[tokio::test]
async fn contradictory_ts_range() {
    let fx = worked(None).await;
    let sql = format!(
        "{} AND ts >= to_timestamp_nanos({}) AND ts < to_timestamp_nanos({})",
        has_word("error"),
        at(20),
        at(10)
    );
    let on = parity(&fx, &sql, fx.whole(), false).await;
    assert_eq!(on.count, 0);
    assert_not_planned(&on);
}

#[cfg(feature = "flight-sql")]
mod flight {
    use super::*;

    use arrow_flight::FlightDescriptor;
    use arrow_flight::sql::CommandStatementQuery;
    use arrow_flight::sql::server::FlightSqlService;
    use ravel_query::{QueryAdmissionController, QueryConcurrencyLimit};
    use ravel_sql::{
        FlightAuth, FlightClock, FlightSqlConfig, MinCommitToken, RavelFlightSqlService,
    };
    use ravel_types::accounting::NoopQueryCostRecorder;
    use tonic::metadata::MetadataMap;
    use tonic::{Request, Status};

    use crate::util::flight_harness::{collect, insert, merged, statement_ticket};

    struct OneTenant;

    impl FlightAuth for OneTenant {
        fn tenant(&self, _metadata: &MetadataMap) -> Result<TenantHash, Status> {
            Ok(TENANT)
        }

        fn min_commit_tokens(
            &self,
            _metadata: &MetadataMap,
        ) -> Result<Vec<MinCommitToken>, Status> {
            Ok(Vec::new())
        }

        fn audit_subject(
            &self,
            _metadata: &MetadataMap,
        ) -> Result<Option<ravel_sql::flight::AuditSubject>, Status> {
            Ok(None)
        }
    }

    struct At(i64);

    impl FlightClock for At {
        fn now_ns(&self) -> i64 {
            self.0
        }
    }

    /// `sql` through `GetFlightInfo` and `DoGet` on a service whose executor
    /// has the switch `on`, over `window`: the count, and the requests of
    /// both calls.
    async fn flight_count(fx: &Fx, on: bool, sql: &str, window: TimeRange) -> (i64, Vec<Req>) {
        let service = RavelFlightSqlService::new(
            Arc::new(executor(&fx.store, on)),
            Arc::new(OneTenant),
            Arc::new(At(fx.now)),
            FlightSqlConfig {
                max_deadline: Duration::from_secs(30),
                ..FlightSqlConfig::default()
            },
            Arc::new(NoopQueryCostRecorder),
            QueryAdmissionController::shared(QueryConcurrencyLimit::Unlimited),
        );
        fx.store.take();
        let mut request = Request::new(FlightDescriptor::new_cmd(sql.as_bytes().to_vec()));
        insert(
            request.metadata_mut(),
            ravel_sql::flight::START_KEY,
            &format!("{}", window.start_ns / NS_PER_SEC),
        );
        insert(
            request.metadata_mut(),
            ravel_sql::flight::END_KEY,
            &format!("{}", window.end_ns / NS_PER_SEC),
        );
        let info = service
            .get_flight_info_statement(
                CommandStatementQuery {
                    query: sql.to_string(),
                    transaction_id: None,
                },
                request,
            )
            .await
            .expect("GetFlightInfo")
            .into_inner();
        let ticket = info
            .endpoint
            .first()
            .and_then(|e| e.ticket.clone())
            .expect("one ticket");
        let stream = service
            .do_get_statement(statement_ticket(&ticket), Request::new(ticket.clone()))
            .await
            .expect("DoGet")
            .into_inner();
        let batch = merged(&collect(stream).await.expect("batches"));
        let count = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count column")
            .value(0);
        (count, fx.store.take())
    }

    /// The covered fixture's count over Flight SQL with the switch on: the
    /// answer is the switch-off answer, and the path is today's scan, since
    /// a Flight statement is planned from its ticket's pinned snapshots with
    /// no resolve parts (`plan_pinned_with`'s `LaneParts::default()`): no
    /// `.cidx` GET, and both parts read as with the switch off.
    #[tokio::test]
    async fn flight_sql_count_with_the_switch_on_plans_the_scan() {
        let fx = fixture(&[p1_rows(), p2_rows()], 2, None, None, None).await;
        let hour = TimeRange {
            start_ns: i64::from(HOUR) * NS_PER_HOUR,
            end_ns: i64::from(HOUR + 1) * NS_PER_HOUR - NS_PER_SEC,
        };
        let sql = has_word("error");
        let (off, off_reqs) = flight_count(&fx, false, &sql, hour).await;
        let (on, on_reqs) = flight_count(&fx, true, &sql, hour).await;
        assert_eq!(on, off);
        assert_eq!(on, 3);
        let gets = |reqs: &[Req]| -> (usize, usize) {
            let keys: Vec<&str> = reqs.iter().filter_map(Req::get_key).collect();
            (
                keys.iter().filter(|k| k.ends_with(".cidx")).count(),
                keys.iter().filter(|k| is_data_key(k)).count(),
            )
        };
        assert_eq!(gets(&off_reqs), (0, 2), "{off_reqs:?}");
        assert_eq!(gets(&on_reqs), (0, 2), "{on_reqs:?}");
    }
}
