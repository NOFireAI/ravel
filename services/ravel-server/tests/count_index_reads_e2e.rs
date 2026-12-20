//! `--count-index-reads` through the server's own wiring (ADR-5255
//! decisions 9 and 12): `POST /api/v1/sql` answers Q01's shape, `SELECT
//! count(*) FROM logs WHERE has_word(body, 'error')`, from the count index
//! with no body page read, reports `stats.countIndex`, and folds its outputs
//! into `ravel_logs_count_index_outputs_total{reason}` on `/metrics`. A
//! server with the switch off over the same store answers the same count by
//! scanning, with no `countIndex` and no change to the counter.
//!
//! The fixture is one compacted output of two parts in an ingest hour four
//! hours before the wall clock, with its `.cidx` object and a compaction
//! record carrying field 12, folded by the real catalog at the wall clock.

#![cfg(feature = "sql")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use prost::Message;
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_codec::count_index::{
    CI_DIVISOR, CountIndexOutput, CountIndexStats, CountStream, IndexedTerm,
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
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_proto::commit::v1::{
    CommitRecord, CompactionInputIdentity, CompactionPart, CompactionRecord, CountIndexRef,
};
use ravel_server::config::QueryBudgets;
use ravel_server::{FoldTaskConfig, Mode, ServerConfig};
use ravel_types::logstream::log_stream_id;
use ravel_types::{Signal, TenantHash, TenantId};
use serde_json::Value;
use uuid::Uuid;

const TOKEN: &str = "acme-token";
const TENANT: &str = "acme";
const NS_PER_SEC: i64 = 1_000_000_000;
const NS_PER_HOUR: i64 = 3_600 * NS_PER_SEC;
const STATEMENT: &str = "SELECT count(*) AS n FROM logs WHERE has_word(body, 'error')";
const METRIC: &str = "ravel_logs_count_index_outputs_total";

fn tenant_hash() -> TenantHash {
    TenantId::new(TENANT).hash()
}

fn wall_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before epoch")
        .as_nanos() as i64
}

fn rlog(rows: &[(i64, &str)], block: usize) -> Vec<u8> {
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
            tenant_hash: tenant_hash().0,
            shard: 0,
            writer_id: [2; 16],
            writer_epoch: 1,
            writer_seq: 1,
        },
    );
    for (ts, body) in rows {
        w.push(LogRecord {
            stream_id: log_stream_id(&resource, "scope", "1.0", &[]),
            stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
            ts_ns: *ts,
            observed_ts_ns: *ts,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: (*body).to_string(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: Vec::new(),
        })
        .expect("push");
    }
    w.finish().expect("finish")
}

fn encode_index(binding: &CountIndexBinding, objects: &[Vec<u8>]) -> didx::EncodedCountIndex {
    let mut per_term: BTreeMap<Vec<u8>, Vec<(u64, u64)>> = BTreeMap::new();
    let mut covered = Vec::new();
    let mut ordinal = 0u64;
    for object in objects {
        let reader = RlogReader::new(object, &RlogConfig::default()).expect("open");
        let mut scan = reader
            .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
            .expect("scan");
        let mut blocks = 0u32;
        while let Some(rows) = scan.next_block(object).expect("block") {
            let mut counts: BTreeMap<Vec<u8>, u64> = BTreeMap::new();
            for r in &rows {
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
            blocks += 1;
        }
        covered.push(CoveredObject {
            content_hash: *blake3::hash(object).as_bytes(),
            block_count: blocks,
        });
    }
    let terms = per_term
        .into_iter()
        .filter(|(_, pairs)| (pairs.len() as u64) * CI_DIVISOR > ordinal)
        .map(|(term, pairs)| IndexedTerm {
            df: pairs.len() as u64,
            rows_total: pairs.iter().map(|(_, n)| n).sum(),
            counts: CountStream::from_counts(pairs).expect("counts"),
            term,
        })
        .collect();
    didx::encode_count_index(
        binding,
        &covered,
        &CountIndexOutput {
            total_blocks: ordinal,
            terms,
            stats: CountIndexStats {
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
        },
        &CountIndexMeta {
            builder_budget_bytes: 0,
            builder_id: "count-index-reads-e2e".into(),
        },
    )
    .expect("encode")
}

async fn publish_l0(
    store: &MemoryStore,
    seq: u64,
    hour: u32,
    created_unix_ns: i64,
    rows: &[(i64, &str)],
) -> CommitRecord {
    let bytes = rlog(rows, 3);
    let min = rows.iter().map(|r| r.0).min().expect("rows");
    let max = rows.iter().map(|r| r.0).max().expect("rows");
    let record = record::build(NewCommitRecord {
        tenant_hash: tenant_hash(),
        signal: Signal::Logs,
        shard: 0,
        writer_id: Uuid::from_u128(u128::from(seq) + 1),
        writer_epoch: 1,
        writer_seq: seq,
        object_size: bytes.len() as u64,
        content_hash: *blake3::hash(&bytes).as_bytes(),
        sample_count: rows.len() as u64,
        series_count: 1,
        min_event_ts_ns: min,
        max_event_ts_ns: max,
        min_ingest_ts_ns: min,
        max_ingest_ts_ns: max,
        segment_format_version: u32::from(ravel_logseg::footer::VERSION),
        created_unix_ns,
        ingest_hour_bucket: hour,
    })
    .expect("commit record");
    let key = keys::reconstruct_data_key(&record).expect("data key");
    publish::put_data_object(store, &key, Bytes::from(bytes))
        .await
        .expect("put data object");
    publish::publish(store, &record, &RetryPolicy::default())
        .await
        .expect("publish");
    record
}

/// One indexed output in `hour` over parts `P1` (two rows holding `error`,
/// two without) and `P2` (one with, one without), folded at the wall clock.
async fn fixture(store: &Arc<MemoryStore>, hour: u32) {
    let base = i64::from(hour) * NS_PER_HOUR;
    let at = |secs: i64| base + secs * NS_PER_SEC;
    let created = base + 80 * 60 * NS_PER_SEC;
    let input = publish_l0(store, 1, hour, created, &[(at(1), "input")]).await;
    let parts: Vec<Vec<(i64, &str)>> = vec![
        vec![
            (at(10), "r1 error"),
            (at(11), "r2 error"),
            (at(12), "x fine"),
            (at(13), "y fine"),
        ],
        vec![(at(20), "r3 error"), (at(21), "z fine")],
    ];
    let objects: Vec<Vec<u8>> = parts.iter().map(|rows| rlog(rows, 2)).collect();
    let ids = vec![CompactionInputIdentity {
        writer_id: input.writer_id.clone(),
        writer_epoch: input.writer_epoch,
        writer_seq: input.writer_seq,
    }];
    let input_set_hash = erasure::compute_compaction_input_set_hash(&ids);
    let encoded = encode_index(
        &CountIndexBinding {
            tenant_hash: tenant_hash().0,
            signal: signal::to_proto(Signal::Logs) as u32,
            shard: 0,
            ingest_hour: hour,
            input_set_hash,
        },
        &objects,
    );
    let cidx = didx::cidx_key(
        &tenant_hash().0,
        Signal::Logs.key_prefix(),
        0,
        hour,
        &input_set_hash,
        &encoded.blake3,
    )
    .expect("cidx key");
    store
        .put(
            &cidx,
            Bytes::from(encoded.bytes.clone()),
            PutOptions::default(),
        )
        .await
        .expect("put index");
    let mut record = CompactionRecord {
        format_version: 1,
        tenant_hash: tenant_hash().0.to_vec(),
        signal: signal::to_proto(Signal::Logs).into(),
        shard: 0,
        ingest_hour_bucket: hour,
        level: 1,
        inputs: ids,
        input_set_hash: input_set_hash.to_vec(),
        parts: objects
            .iter()
            .zip(&parts)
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
                min_event_ts_ns: rows.iter().map(|r| r.0).min().expect("rows"),
                max_event_ts_ns: rows.iter().map(|r| r.0).max().expect("rows"),
                segment_format_version: u32::from(ravel_logseg::footer::VERSION),
                declared_column_stats: Vec::new(),
            })
            .collect(),
        created_unix_ns: created,
        superseded_record_key: String::new(),
        count_index: Some(CountIndexRef {
            kind: u32::from(didx::COUNT_INDEX_KIND),
            container_version: u32::from(didx::CONTAINER_VERSION_1),
            blake3: encoded.blake3.to_vec(),
            size: encoded.bytes.len() as u64,
        }),
    };
    record::stamp_compaction_format_version(&mut record);
    for (bytes, p) in objects.iter().zip(&record.parts) {
        let key = keys::reconstruct_l1_part_key(&record, p).expect("part key");
        publish::put_data_object(&**store, &key, Bytes::from(bytes.clone()))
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
    Catalog::new(
        store.clone(),
        CatalogConfig {
            shard_count: 1,
            ..CatalogConfig::default()
        },
    )
    .expect("catalog")
    .fold(
        &tenant_hash(),
        Signal::Logs,
        Uuid::new_v4(),
        wall_ns(),
        &[],
        None,
    )
    .await
    .expect("fold");
}

async fn start(store: Arc<MemoryStore>, count_index_reads: bool) -> ravel_server::Running {
    let mut tokens = HashMap::new();
    tokens.insert(TOKEN.to_string(), TenantId::new(TENANT));
    let store: Arc<dyn ObjectStoreBackend> = store;
    ravel_server::start(
        server_config(tokens, count_index_reads),
        store.clone(),
        store,
        Arc::new(ravel_object_store::StoreMetrics::default()),
        None,
    )
    .await
    .expect("server starts")
}

/// Runs [`STATEMENT`] over `hour` and returns the count and `stats`.
async fn run(client: &reqwest::Client, base: &str, hour: u32) -> (u64, Value) {
    let start = i64::from(hour) * 3_600;
    let end = start + 3_599;
    let response = client
        .post(format!("{base}/api/v1/sql"))
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/json")
        .body(serde_json::json!({ "query": STATEMENT, "start": start, "end": end }).to_string())
        .send()
        .await
        .expect("sql request sent");
    let status = response.status();
    let body = response.text().await.expect("sql response body");
    let value: Value = serde_json::from_str(&body).expect("sql response is JSON");
    assert_eq!(status, 200, "{value}");
    let count = value["data"]["rows"][0][0].as_u64().expect("count");
    (count, value["stats"].clone())
}

async fn scrape(client: &reqwest::Client, base: &str) -> String {
    client
        .get(format!("{base}/metrics"))
        .send()
        .await
        .expect("scrape completes")
        .text()
        .await
        .expect("scrape body")
}

/// The value of the one `METRIC` sample labelled `reason="<reason>"`.
fn outputs_sample(body: &str, reason: &str) -> u64 {
    let label = format!("reason=\"{reason}\"");
    let lines: Vec<&str> = body
        .lines()
        .filter(|l| l.starts_with(&format!("{METRIC}{{")) && l.contains(&label))
        .collect();
    assert_eq!(lines.len(), 1, "{reason}: {lines:?}");
    lines[0]
        .rsplit(' ')
        .next()
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| panic!("{reason}: {}", lines[0]))
}

/// FLIP: dropping the `countIndex` insert in `build_stats_json` fails the
/// stats half; dropping the `count_index_metrics::record` call in
/// `record_postings` fails the `/metrics` half; leaving the switch off in
/// `start` plans the scan, reads body pages and fails both.
#[tokio::test]
async fn q01_zero_body_pages_through_sql_handler() {
    let memory = Arc::new(MemoryStore::new());
    let hour = u32::try_from(wall_ns() / NS_PER_HOUR - 4).expect("hour");
    fixture(&memory, hour).await;
    let client = reqwest::Client::new();

    let on = start(memory.clone(), true).await;
    let base = format!("http://{}", on.http_addr);
    let before = scrape(&client, &base).await;
    assert_eq!(outputs_sample(&before, "covered"), 0);
    let (count, stats) = run(&client, &base, hour).await;
    assert_eq!(count, 3, "{stats}");
    let ci = &stats["countIndex"];
    assert_eq!(ci["outputs"]["covered"], 1, "{stats}");
    assert_eq!(ci["outputs"]["stale"], 0, "{stats}");
    assert_eq!(ci["coveredRows"], 3, "{stats}");
    assert_eq!(ci["rowsTotalOutputs"], 1, "{stats}");
    assert_eq!(ci["scanSegments"], 0, "{stats}");
    assert!(
        ci["reads"]["probe"]["getRequests"]
            .as_u64()
            .expect("probe gets")
            >= 1,
        "{stats}"
    );
    assert!(
        ci["reads"]["probe"]["wireBytes"]
            .as_u64()
            .expect("probe bytes")
            > 0,
        "{stats}"
    );
    assert_eq!(ci["reads"]["plan"]["getRequests"], 0, "{stats}");
    assert_eq!(stats["pruning"]["blocksScanned"], 0, "{stats}");
    let after = scrape(&client, &base).await;
    assert_eq!(outputs_sample(&after, "covered"), 1);
    for reason in ["stale", "missing", "not_collected", "reservation_refused"] {
        assert_eq!(outputs_sample(&after, reason), 0, "{reason}");
    }
    on.shutdown().await.expect("server shuts down");

    // The switch off: the scan's answer, its body pages, no `countIndex`,
    // and the counter unmoved.
    let off = start(memory, false).await;
    let base = format!("http://{}", off.http_addr);
    let (scanned, stats) = run(&client, &base, hour).await;
    assert_eq!(scanned, count, "{stats}");
    assert!(stats.get("countIndex").is_none(), "{stats}");
    assert!(
        stats["pruning"]["blocksScanned"].as_u64().expect("blocks") > 0,
        "{stats}"
    );
    assert_eq!(outputs_sample(&scrape(&client, &base).await, "covered"), 1);
    off.shutdown().await.expect("server shuts down");
}

fn server_config(tokens: HashMap<String, TenantId>, count_index_reads: bool) -> ServerConfig {
    ServerConfig {
        emit_declared_stat_aggregates: true,
        strict_flush_policy: ravel_server::config::StrictFlushPolicy::Aged,
        default_ingest_mode: ravel_server::config::DefaultIngestMode::Buffered,
        audit_pipeline: None,
        audit_text: Default::default(),
        query_budgets: QueryBudgets {
            count_index_reads,
            ..QueryBudgets::default()
        },
        max_inflight_flushes: 1,
        max_inflight_flushes_per_tenant: None,
        flush_object_backstop_multiple: 4,
        max_queued_flushes: 8,
        adaptive_flush_delay: false,
        max_flush_delay: Duration::from_millis(50),
        max_flush_delay_idle: Duration::from_millis(50),
        min_flush_bytes: 256 * 1024,
        idle_flush_byte_floor: 0,
        mode: Mode::All,
        listen_http: "127.0.0.1:0".parse().expect("valid loopback addr"),
        listen_grpc: "127.0.0.1:0".parse().expect("valid loopback addr"),
        shard_count: 1,
        tenant_resolver: ravel_server::tenant::build_resolver(tokens, false),
        mtls_listener: None,
        fold_tenants: vec![tenant_hash()],
        fold: FoldTaskConfig {
            enabled: false,
            ..FoldTaskConfig::default()
        },
        maintain: ravel_server::MaintenanceTaskConfig::default(),
        alerting: ravel_server::AlertEvalConfig::default(),
        oidc_refresh: None,
        otap: false,
        otap_max_decoded_batch_bytes: ravel_server::config::DEFAULT_OTAP_MAX_DECODED_BATCH_BYTES,
        metrics_tenant_labels: false,
        limits: ravel_server::LimitsConfig::default(),
        max_ingest_lag: ravel_server::DEFAULT_MAX_INGEST_LAG,
        deployment_key: None,
        gc: ravel_maintain::GcConfigValues::maintain_defaults(),
        query_deadline: ravel_query::EngineConfig::default().deadline,
        store_probe_interval: ravel_server::store_probe::DEFAULT_STORE_PROBE_INTERVAL,
        admission_reconcile_interval: ravel_ingest::DEFAULT_ADMISSION_RECONCILE_INTERVAL,
        query_concurrency_limit: ravel_query::QueryConcurrencyLimit::Unlimited,
        max_s3_requests: ravel_query::EngineConfig::default().max_s3_requests,
        scrub_period: Duration::from_secs(7 * 86_400),
        indexed_fields: Default::default(),
        typed_attr_columns: Default::default(),
        parquet_profiles: None,
        disable_cache: true,
        cache_max_bytes: 0,
        catalog_cache_max_bytes: 256 * 1024 * 1024,
        process_memory_budget_bytes: u64::MAX,
        process_memory_budget_is_fallback: false,
        cache_dir: None,
        catalog_resolve_concurrency: None,
        cpu_gate_permits: Default::default(),
        ingest_hold: Default::default(),
        max_pending_strict_acks: 8_192,
        ingest_buffer_budget_limit: ravel_server::IngestByteBudgetLimit::Unlimited,
        idle_tenant_state_ttl: Duration::from_secs(3600),
        distrib: None,
        remote_clusters: Vec::new(),
        shutdown_timeout: ravel_server::DEFAULT_SHUTDOWN_TIMEOUT,
        drain_settle_interval: Duration::ZERO,
        ingest_concurrency_limit: ravel_server::ingest_concurrency::IngestConcurrencyLimit::Bounded(
            1024,
        ),
    }
}
