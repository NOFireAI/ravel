//! The count-index shortcut through the shipping SQL executor (ADR-5255
//! decisions 9, 10 and 12): `SELECT count(*) FROM logs WHERE
//! has_word(body, w)`, alone or ANDed with a `ts` range, planned as a
//! `CountIndexExec` only with `SqlConfig::count_index_reads` on.
//!
//! The fixtures write RLOG objects, a compaction record carrying field 12
//! (`count_index`) and the `.cidx` object it names, encoded with
//! `ravel_codec::didx` from the objects' own blocks, then fold with the real
//! catalog. Every answer is compared with the same statement on an executor
//! with the switch off, which plans today's scan.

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
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_proto::commit::v1::{
    CommitRecord, CompactionInputIdentity, CompactionPart, CompactionRecord, CountIndexRef,
    ErasurePredicateMatcher, ErasureRequest,
};
use ravel_query::count_index_read::CountIndexOutcome;
use ravel_query::{LogSegmentFetcher, SegmentFetcher};
use ravel_sql::{SpanSegmentFetcher, SqlConfig, SqlExecutor, SqlRequest, SqlStats};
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

fn created() -> i64 {
    now_at_seal(HOUR + 1) - 2 * NS_PER_HOUR
}

#[derive(Debug, Clone)]
struct Row {
    ts: i64,
    body: String,
    user: &'static str,
}

fn row(ts: i64, body: &str, user: &'static str) -> Row {
    Row {
        ts,
        body: body.to_string(),
        user,
    }
}

/// One RLOG object of `rows`, cutting a block every `block` records.
fn rlog(rows: &[Row], block: usize) -> Vec<u8> {
    let resource = vec![(
        "service.name".to_string(),
        AttrValue::Str("api".to_string()),
    )];
    let mut w = RlogWriter::new(
        RlogConfig {
            block_target_records: block,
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
    for r in rows {
        w.push(LogRecord {
            stream_id: log_stream_id(&resource, "scope", "1.0", &[]),
            stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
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

/// An index over `objects`: every term passing CI(1/16), with OBJECTS
/// stating `block_counts` in place of the true counts when given.
fn build_index(
    binding: &CountIndexBinding,
    objects: &[Vec<u8>],
    block_counts: Option<&[u32]>,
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

/// Publishes a level-1 compaction record over `inputs` in (0, `HOUR`) with
/// one part per entry of `parts`, each cut every `block` records, and its
/// count index (record field 12) when `indexed`.
async fn publish_compaction(
    store: &MemoryStore,
    inputs: &[&CommitRecord],
    parts: &[Vec<Row>],
    block: usize,
    indexed: bool,
    block_counts: Option<&[u32]>,
) {
    let objects: Vec<Vec<u8>> = parts.iter().map(|rows| rlog(rows, block)).collect();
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
    let reference = if indexed {
        let binding = CountIndexBinding {
            tenant_hash: TENANT.0,
            signal: signal::to_proto(Signal::Logs) as u32,
            shard: 0,
            ingest_hour: HOUR,
            input_set_hash,
        };
        let encoded = build_index(&binding, &objects, block_counts);
        let key = didx::cidx_key(
            &TENANT.0,
            Signal::Logs.key_prefix(),
            0,
            HOUR,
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
        Some(CountIndexRef {
            kind: u32::from(didx::COUNT_INDEX_KIND),
            container_version: u32::from(didx::CONTAINER_VERSION_1),
            blake3: encoded.blake3.to_vec(),
            size: encoded.bytes.len() as u64,
        })
    } else {
        None
    };
    let mut record = CompactionRecord {
        format_version: 1,
        tenant_hash: TENANT.0.to_vec(),
        signal: signal::to_proto(Signal::Logs).into(),
        shard: 0,
        ingest_hour_bucket: HOUR,
        level: 1,
        inputs: ids,
        input_set_hash: input_set_hash.to_vec(),
        parts: objects
            .iter()
            .zip(parts)
            .enumerate()
            .map(|(i, (bytes, rows))| CompactionPart {
                part_index: i as u32,
                first_series_id: vec![i as u8; 16],
                last_series_id: vec![i as u8; 16],
                content_hash: blake3::hash(bytes).as_bytes().to_vec(),
                object_size: bytes.len() as u64,
                sample_count: rows.len() as u64,
                series_count: 1,
                run_count: 1,
                min_event_ts_ns: rows.iter().map(|r| r.ts).min().expect("rows"),
                max_event_ts_ns: rows.iter().map(|r| r.ts).max().expect("rows"),
                segment_format_version: u32::from(ravel_logseg::footer::VERSION),
                declared_column_stats: Vec::new(),
            })
            .collect(),
        created_unix_ns: created(),
        superseded_record_key: String::new(),
        count_index: reference,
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

/// Publishes a `.dreq` for rows whose `user` is `user` over `[start, end)`
/// (`(0, 0)` is windowless).
async fn publish_dreq(store: &MemoryStore, user: &str, window: (i64, i64)) {
    let request = ErasureRequest {
        format_version: 1,
        tenant_hash: TENANT.0.to_vec(),
        signal: signal::to_proto(Signal::Logs) as i32,
        request_id: E.to_string(),
        created_unix_ns: created(),
        predicate: vec![ErasurePredicateMatcher {
            key: "user".into(),
            value: user.into(),
        }],
        window_start_ns: window.0,
        window_end_ns: window.1,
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

/// Folds logs through `HOUR + 1`, with one L0 object in that hour whose row
/// holds no fixture word. Returns the fold's `now`.
async fn fold(store: &Arc<MemoryStore>) -> i64 {
    let now = now_at_seal(HOUR + 1);
    publish_l0(
        store,
        90,
        HOUR + 1,
        now - NS_PER_HOUR,
        &[row(
            i64::from(HOUR + 1) * NS_PER_HOUR + NS_PER_SEC,
            "tail row",
            "t",
        )],
    )
    .await;
    Catalog::new(store.clone(), catalog_config())
        .expect("catalog")
        .fold(&TENANT, Signal::Logs, Uuid::new_v4(), now, &[], None)
        .await
        .expect("fold");
    now
}

/// One output in `HOUR` of `parts` (cut every `block` records), indexed,
/// with a late L0 of `late` rows when given, and a `.dreq` when given.
async fn fixture(
    parts: &[Vec<Row>],
    block: usize,
    block_counts: Option<&[u32]>,
    late: Option<&[Row]>,
    dreq: Option<(&str, (i64, i64))>,
) -> Fx {
    let store = Arc::new(MemoryStore::new());
    let input = publish_l0(&store, 1, HOUR, created(), &[row(at(1), "input", "u1")]).await;
    publish_compaction(&store, &[&input], parts, block, true, block_counts).await;
    if let Some(rows) = late {
        publish_l0(&store, 2, HOUR, created() + 1_000, rows).await;
    }
    if let Some((user, window)) = dreq {
        publish_dreq(&store, user, window).await;
    }
    let now = fold(&store).await;
    Fx {
        store: Arc::new(RecordingStore {
            inner: store,
            gets: Mutex::new(Vec::new()),
        }),
        now,
    }
}

struct Fx {
    store: Arc<RecordingStore>,
    now: i64,
}

impl Fx {
    /// `HOUR` and the tail hour, which every statement below lists unless it
    /// passes its own window.
    fn whole(&self) -> TimeRange {
        TimeRange {
            start_ns: i64::from(HOUR) * NS_PER_HOUR,
            end_ns: self.now,
        }
    }
}

/// A pass-through store that records every GET's key.
struct RecordingStore {
    inner: Arc<MemoryStore>,
    gets: Mutex<Vec<String>>,
}

impl RecordingStore {
    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.gets.lock().expect("gets lock"))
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
        self.inner.put(key, data, opts).await
    }
    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.gets.lock().expect("gets lock").push(key.to_string());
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

fn executor_with(store: &Arc<RecordingStore>, config: SqlConfig) -> SqlExecutor {
    let backend: Arc<dyn ObjectStoreBackend> = store.clone();
    let catalog = Arc::new(Catalog::new(backend.clone(), catalog_config()).expect("catalog"));
    SqlExecutor::new(
        catalog,
        SegmentFetcher::new(backend.clone()),
        LogSegmentFetcher::new(backend.clone()),
        SpanSegmentFetcher::new(backend),
        config,
        1 << 30,
    )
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
        min_tokens: Vec::new(),
        now_ns: now,
        deadline: Duration::from_secs(60),
        row_window,
        max_rows: None,
        budgets: None,
    }
}

/// One statement's answer, figures, plan and GETs.
struct Run {
    count: i64,
    stats: SqlStats,
    plan: String,
    gets: Vec<String>,
    sql: String,
}

impl Run {
    fn shortcut(&self) -> &ravel_sql::CountIndexStats {
        self.stats
            .count_index
            .as_ref()
            .unwrap_or_else(|| panic!("no countIndex figures; plan:\n{}", self.plan))
    }

    fn cidx_gets(&self) -> usize {
        self.gets.iter().filter(|k| k.ends_with(".cidx")).count()
    }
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
    let gets = fx.store.take();
    let batches = outcome.output.batches();
    assert_eq!(batches.len(), 1, "{sql}");
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count column")
        .value(0);
    Run {
        count,
        stats: outcome.stats,
        plan,
        gets,
        sql: sql.to_string(),
    }
}

async fn run(fx: &Fx, on: bool, sql: &str, window: TimeRange, row_window: bool) -> Run {
    run_on(fx, &executor(&fx.store, on), sql, window, row_window).await
}

/// The statement with the switch on and with it off: the answers must
/// agree. Returns the switch-on run.
async fn parity(fx: &Fx, sql: &str, window: TimeRange, row_window: bool) -> Run {
    let scan = run(fx, false, sql, window, row_window).await;
    assert!(
        !scan.plan.contains("CountIndexExec"),
        "switch off planned the shortcut:\n{}",
        scan.plan
    );
    assert!(scan.stats.count_index.is_none());
    let on = run(fx, true, sql, window, row_window).await;
    assert_eq!(on.count, scan.count, "{sql}\nplan:\n{}", on.plan);
    on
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
    assert!(!run.plan.contains("CountIndexExec"), "plan:\n{}", run.plan);
    assert!(run.stats.count_index.is_none());
    assert_eq!(run.cidx_gets(), 0, "{:?}", run.gets);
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

async fn worked(dreq: Option<(&str, (i64, i64))>) -> Fx {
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

/// Any other filter, aggregate or clause keeps today's plan.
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
    ] {
        let on = parity(&fx, sql, fx.whole(), false).await;
        assert_not_planned(&on);
    }
}

/// Zero matches, repeated terms, mixed case, Unicode folds, a 65- and a
/// 200-byte word, the replacement character an invalid UTF-8 body decodes
/// to, and empty (NULL) bodies: the shortcut answer equals the scan. An
/// empty word, a two-token word, a word of only the replacement character
/// (no token) and a NULL word keep the scan.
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
    let fx = fixture(&[p1, p2], 2, None, None, None).await;
    let window = fx.whole();
    for word in [
        "error", "ERROR", "Error", "absent", "disk", "échec", "ÉCHEC", "straße", "STRASSE", "æøå",
    ] {
        let on = parity(&fx, &has_word(word), window, false).await;
        assert_planned(&on);
    }
    for word in [w65.as_str(), w200.as_str()] {
        let on = parity(&fx, &has_word(word), window, false).await;
        assert_planned(&on);
        assert_eq!(on.count, 1, "{}-byte word", word.len());
        assert_eq!(on.shortcut().covered_rows, 1);
    }
    let on = parity(&fx, &has_word("error"), window, false).await;
    assert_eq!(on.count, 4);
    assert_eq!(
        on.shortcut().outputs_of(CountIndexOutcome::Covered),
        1,
        "{:?}",
        on.shortcut()
    );
    for word in ["", "error disk", "\u{fffd}"] {
        let on = parity(&fx, &has_word(word), window, false).await;
        assert_not_planned(&on);
    }
    let null_word = "SELECT count(*) FROM logs WHERE has_word(body, NULL)";
    let off = executor(&fx.store, false)
        .execute(TENANT, &request(null_word, fx.now, window, false))
        .await
        .map(|o| o.stats.count_index.is_none());
    let on = executor(&fx.store, true)
        .execute(TENANT, &request(null_word, fx.now, window, false))
        .await
        .map(|o| o.stats.count_index.is_none());
    assert_eq!(
        format!("{off:?}"),
        format!("{on:?}"),
        "a NULL word plans and answers as today"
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

/// With the switch off the plan is today's, byte for byte, the statement
/// reads no index object and reports no `countIndex`; with it on the same
/// statement plans `CountIndexExec` and reads the index.
#[tokio::test]
async fn rollback_switches_restore_scan() {
    let fx = worked(None).await;
    let sql = has_word("error");
    let today = run_on(
        &fx,
        &executor_with(&fx.store, SqlConfig::default()),
        &sql,
        fx.whole(),
        false,
    )
    .await;
    let off = run(&fx, false, &sql, fx.whole(), false).await;
    assert_eq!(off.plan, today.plan);
    assert_eq!(off.count, today.count);
    assert_not_planned(&off);
    assert_eq!(off.stats.blocks_scanned, today.stats.blocks_scanned);
    assert_eq!(off.stats.blocks_total, today.stats.blocks_total);
    assert!(off.plan.contains("LogsScanExec"), "{}", off.plan);

    let on = run(&fx, true, &sql, fx.whole(), false).await;
    assert_planned(&on);
    assert!(on.cidx_gets() >= 1);
    assert_eq!(on.count, off.count);
    eprintln!(
        "EXPLAIN switch off:\n{}\nEXPLAIN switch on:\n{}",
        off.plan, on.plan
    );
}

/// A fully covered output in a window that lists nothing else: the answer
/// is the scan's, every GET of the statement's run is a catalog or index
/// read, and no block is scanned.
#[tokio::test]
async fn covered_output_reads_no_body_page() {
    let fx = fixture(&[p1_rows(), p2_rows()], 2, None, None, None).await;
    let hour = TimeRange {
        start_ns: i64::from(HOUR) * NS_PER_HOUR,
        end_ns: i64::from(HOUR + 1) * NS_PER_HOUR - 1,
    };
    let on = parity(&fx, &has_word("error"), hour, false).await;
    assert_planned(&on);
    assert_eq!(on.count, 3);
    assert_eq!(on.stats.blocks_scanned, 0);
    assert_eq!(on.shortcut().scan_segments, 0);
    let data: Vec<&String> = on
        .gets
        .iter()
        .filter(|k| k.contains("/data/") || k.ends_with(".rlog"))
        .collect();
    assert!(data.is_empty(), "{:?}", on.gets);
}
