//! The SQL `samples` table over cumulative and delta series (ADR-5698): every
//! row names the temporality its sample is stored under, a cumulative and a
//! delta sample of one series at one timestamp are two rows, and a native
//! histogram of either temporality is left out with the same warning.
//!
//! Everything here reads published objects through `SqlExecutor`. The segment
//! writer builds the objects, and the compacted ones come from the real
//! compactor; `ravel-server`'s delta ingest tests cover the ones ingest writes.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use crate::util;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use datafusion::arrow::array::{
    Array, FixedSizeBinaryArray, Float64Array, RecordBatch, StringArray, TimestampNanosecondArray,
};
use datafusion::arrow::datatypes::DataType;
use proptest::prelude::*;
use ravel_catalog::compat::{
    COMPAT_FORMAT_VERSION, CompatClock, CompatKeys, CompatView, FAMILY_COMPACTION_RECORD,
    FAMILY_RSEG, activate_family, create_compat,
};
use ravel_catalog::{
    AbsentPolicy, Catalog, CatalogConfig, SegmentLevel, Snapshot, validate_or_adopt,
};
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_maintain::{
    Bucket, CompactionOutcome, CompactorConfig, FixedClock, MaintainCompatPolicy, compact_bucket,
};
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::memory::MemoryStore;
use ravel_proto::sys::v1 as sysproto;
use ravel_query::{EngineConfig, LogSegmentFetcher, SegmentFetcher};
use ravel_segment::{
    HistogramCounts, HistogramSample, HistogramValue, IngestBounds, ResetHint, SegmentIdentity,
    SegmentVersion, SegmentWriter, SeriesInputV3, SeriesValues, ValueKind,
};
use ravel_sql::{
    HISTOGRAM_EXCLUDED_WARNING, NotTotalOrder, PagePlanError, ResumePosition, ResumeValue,
    SqlConfig, SqlExecutor, SqlOutcome, plan_page,
};
use ravel_types::{Sample, SeriesId, Signal, TenantId};
use serde_json::json;
use util::{NOW_NS, NS_PER_HOUR, full_window, labels_for, request, series_id_for};
use uuid::Uuid;

use ValueKind::{DeltaHistogram, DeltaScalar, Histogram, Scalar};

const SHARDS: u32 = 2;
/// Every metric the tests store, for turning a `series_id` back into a name.
const METRICS: [&str; 6] = ["cpu", "reqs", "flip", "hist", "delta_hist", "other"];
const CUMULATIVE: &str = "cumulative";
const DELTA: &str = "delta";

fn tenant() -> TenantId {
    TenantId::new("acme".to_string())
}

/// A series' metric, stored kind and `(ts, value)` points. A histogram kind stores
/// a histogram per point.
type StoredSeries = (&'static str, ValueKind, Vec<(i64, f64)>);

/// One published object: its provenance and its series.
#[derive(Clone, Debug)]
struct Object {
    shard: u32,
    created_unix_ns: i64,
    writer_epoch: u64,
    writer_seq: u64,
    series: Vec<StoredSeries>,
}

/// An object on shard 0 whose creation time and writer sequence are `order`, so
/// of two objects the one with the greater `order` serves a duplicate.
fn object(order: u32, series: Vec<StoredSeries>) -> Object {
    Object {
        shard: 0,
        created_unix_ns: i64::from(order),
        writer_epoch: 1,
        writer_seq: u64::from(order),
        series,
    }
}

fn histogram(ts_ns: i64) -> HistogramSample {
    HistogramSample {
        ts_ns,
        value: HistogramValue {
            scale: 0,
            zero_threshold: 0.0,
            sum: Some(3.0),
            custom_values: None,
            positive_spans: Vec::new(),
            negative_spans: Vec::new(),
            counts: HistogramCounts::Int {
                zero_count: 3,
                count: 3,
                positive: Vec::new(),
                negative: Vec::new(),
            },
            reset_hint: ResetHint::Gauge,
        },
    }
}

/// Publishes `objects` in order, as RSEG 8 L0 objects.
async fn publish_all(store: &dyn ObjectStoreBackend, objects: &[Object]) {
    let tenant_hash = tenant().hash();
    for (index, object) in objects.iter().enumerate() {
        let series = object
            .series
            .iter()
            .map(|(metric, kind, points)| SeriesInputV3 {
                series_id: SeriesId(series_id_for(&tenant(), metric)),
                labels: labels_for(metric),
                value_kind: *kind,
                values: if kind.is_histogram() {
                    SeriesValues::Histogram(points.iter().map(|&(ts, _)| histogram(ts)).collect())
                } else {
                    SeriesValues::Scalar(
                        points
                            .iter()
                            .map(|&(ts_ns, value)| Sample { ts_ns, value })
                            .collect(),
                    )
                },
            })
            .collect();
        let writer_id = Uuid::from_u128(0x5721_0000 + index as u128);
        let written = SegmentWriter::write_histograms_with_exemplars_at(
            SegmentVersion::V8,
            series,
            SegmentIdentity {
                tenant_hash: tenant_hash.0,
                shard: object.shard,
                writer_id: writer_id.to_string(),
                writer_epoch: object.writer_epoch,
                writer_seq: object.writer_seq,
            },
            IngestBounds {
                min_ingest_ts_ns: 0,
                max_ingest_ts_ns: 0,
            },
            Vec::new(),
        )
        .expect("write segment");
        let rec = record::build(NewCommitRecord {
            tenant_hash,
            signal: Signal::Metrics,
            shard: object.shard,
            writer_id,
            writer_epoch: object.writer_epoch,
            writer_seq: object.writer_seq,
            object_size: written.bytes.len() as u64,
            content_hash: written.summary.blake3,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
            segment_format_version: u32::from(SegmentVersion::V8.number()),
            created_unix_ns: object.created_unix_ns,
            ingest_hour_bucket: 0,
        })
        .expect("valid commit record");
        let data_key = keys::reconstruct_data_key(&rec).expect("data key");
        publish::put_data_object(store, &data_key, written.bytes)
            .await
            .expect("put data object");
        publish::publish(store, &rec, &RetryPolicy::default())
            .await
            .expect("publish");
    }
}

#[derive(Debug)]
struct StillClock(AtomicI64);

impl CompatClock for StillClock {
    fn now_unix_ns(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

/// Compacts the hour of each of `shards` with the real compactor, in a store
/// whose active RSEG version is 8, the first that can store a delta series.
async fn compact(store: &Arc<MemoryStore>, shards: &[u32]) {
    const COMPAT_NOW_NS: i64 = 1_800_000_000_000_000_000;
    let backend: Arc<dyn ObjectStoreBackend> = store.clone();
    let compat_keys = CompatKeys::from_file_keys(&[[7; 32]]).expect("one key");
    let family = |name: &str, version: u32| sysproto::CompatFamily {
        family: name.to_string(),
        active_write_version: version,
        ..Default::default()
    };
    create_compat(
        backend.as_ref(),
        &compat_keys,
        sysproto::CompatRecord {
            format_version: COMPAT_FORMAT_VERSION,
            baseline_release_major: 0,
            baseline_release_minor: 34,
            families: vec![family(FAMILY_RSEG, 7), family(FAMILY_COMPACTION_RECORD, 1)],
            max_publish_lifetime_ns: NS_PER_HOUR,
            ..Default::default()
        },
    )
    .await
    .expect("create sys/compat");
    validate_or_adopt(
        backend.as_ref(),
        &tenant().hash(),
        Signal::Metrics,
        SHARDS,
        1,
        AbsentPolicy::CreateFromConfig,
    )
    .await
    .expect("provision");
    activate_family(
        backend.as_ref(),
        &compat_keys,
        FAMILY_RSEG,
        8,
        "test",
        COMPAT_NOW_NS,
    )
    .await
    .expect("activate RSEG 8");
    let clock = Arc::new(StillClock(AtomicI64::new(COMPAT_NOW_NS)));
    let view = CompatView::new(backend.clone(), compat_keys, clock.clone());
    view.refresh().await.expect("refresh the view");
    let config = CompactorConfig {
        compat_policy: Some(MaintainCompatPolicy::new(view, clock)),
        ..CompactorConfig::default()
    };
    for &shard in shards {
        let bucket = Bucket::new(tenant().hash(), Signal::Metrics, shard, 0);
        let outcome = compact_bucket(backend.as_ref(), &FixedClock::new(NOW_NS), &config, &bucket)
            .await
            .expect("compaction");
        assert!(
            matches!(outcome, CompactionOutcome::Compacted { .. }),
            "{outcome:?}"
        );
    }
}

fn catalog(store: &Arc<MemoryStore>) -> Arc<Catalog> {
    let config = CatalogConfig {
        shard_count: SHARDS,
        ..CatalogConfig::default()
    };
    Arc::new(Catalog::new(store.clone(), config).expect("catalog"))
}

async fn snapshot(store: &Arc<MemoryStore>) -> Snapshot {
    catalog(store)
        .resolve(
            &tenant().hash(),
            Signal::Metrics,
            full_window(),
            &[],
            NOW_NS,
        )
        .await
        .expect("resolve")
}

fn executor(store: &Arc<MemoryStore>, partitions: usize) -> SqlExecutor {
    let backend: Arc<dyn ObjectStoreBackend> = store.clone();
    let config = SqlConfig {
        engine: EngineConfig {
            sql_partition_count: Some(partitions),
            ..EngineConfig::default()
        },
        ..SqlConfig::default()
    };
    SqlExecutor::new(
        catalog(store),
        SegmentFetcher::new(backend.clone()),
        LogSegmentFetcher::new(backend.clone()),
        ravel_sql::SpanSegmentFetcher::new(backend),
        config,
        1 << 30,
    )
}

/// Runs `sql` with every object in one scan partition.
async fn query(store: &Arc<MemoryStore>, sql: &str) -> SqlOutcome {
    query_over(store, sql, 1).await
}

async fn query_over(store: &Arc<MemoryStore>, sql: &str, partitions: usize) -> SqlOutcome {
    executor(store, partitions)
        .execute(tenant().hash(), &request(sql))
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// A `samples` row: metric, ts, value bits, temporality.
type Row = (String, i64, u64, String);

fn row(metric: &str, ts: i64, value: f64, temporality: &str) -> Row {
    (
        metric.to_string(),
        ts,
        value.to_bits(),
        temporality.to_string(),
    )
}

/// The rows of `batches`, in output order, read by column name.
fn rows_of(batches: &[RecordBatch]) -> Vec<Row> {
    let metrics: BTreeMap<[u8; 16], &str> = METRICS
        .iter()
        .map(|metric| (series_id_for(&tenant(), metric), *metric))
        .collect();
    fn column<'a, T: 'static>(batch: &'a RecordBatch, name: &str) -> &'a T {
        batch
            .column_by_name(name)
            .unwrap_or_else(|| panic!("no column {name}"))
            .as_any()
            .downcast_ref::<T>()
            .unwrap_or_else(|| panic!("the type of {name}"))
    }
    let mut rows = Vec::new();
    for batch in batches {
        let ts = column::<TimestampNanosecondArray>(batch, "ts");
        let value = column::<Float64Array>(batch, "value");
        let series = column::<FixedSizeBinaryArray>(batch, "series_id");
        let temporality = column::<StringArray>(batch, "temporality");
        assert_eq!(temporality.null_count(), 0, "temporality is never null");
        for i in 0..batch.num_rows() {
            rows.push((
                metrics[series.value(i)].to_string(),
                ts.value(i),
                value.value(i).to_bits(),
                temporality.value(i).to_string(),
            ));
        }
    }
    rows
}

fn sorted(mut rows: Vec<Row>) -> Vec<Row> {
    rows.sort();
    rows
}

/// Every row of the table. One scan partition merges the runs of a series from
/// all objects itself; with two, runs of one series also meet only at the dedup.
/// Both plans have to return the same rows.
async fn select_all(store: &Arc<MemoryStore>) -> Vec<Row> {
    const SQL: &str = "SELECT * FROM samples";
    let one = sorted(rows_of(query(store, SQL).await.output.batches()));
    let two = query_over(store, SQL, 2).await;
    assert_eq!(one, sorted(rows_of(two.output.batches())));
    one
}

/// A cumulative series, a delta series, and `flip`, cumulative in the first
/// object and delta in the second.
fn changing_fixture() -> Vec<Object> {
    vec![
        object(
            1,
            vec![
                ("cpu", Scalar, vec![(100, 1.0), (200, 2.0)]),
                ("reqs", DeltaScalar, vec![(100, 5.0), (200, 7.0)]),
                ("flip", Scalar, vec![(100, 10.0), (200, 20.0)]),
            ],
        ),
        object(2, vec![("flip", DeltaScalar, vec![(300, 3.0), (400, 4.0)])]),
    ]
}

fn changing_rows() -> Vec<Row> {
    vec![
        row("cpu", 100, 1.0, CUMULATIVE),
        row("cpu", 200, 2.0, CUMULATIVE),
        row("flip", 100, 10.0, CUMULATIVE),
        row("flip", 200, 20.0, CUMULATIVE),
        row("flip", 300, 3.0, DELTA),
        row("flip", 400, 4.0, DELTA),
        row("reqs", 100, 5.0, DELTA),
        row("reqs", 200, 7.0, DELTA),
    ]
}

/// The column names the kind of the run each row came from, and keeps doing so
/// after the two objects are compacted. One RSEG object holds one entry per
/// series, so the compaction record lists two parts, `flip` being in both.
///
/// FLIP: `Run::from_soa` setting `temporality: Temporality::Cumulative` reports
/// every row cumulative.
/// FLIP: `Merger::temporality_column` taking the kind of the series' first run
/// reports `flip` under one kind.
#[tokio::test]
async fn sql_samples_reports_temporality_per_row() {
    let store = Arc::new(MemoryStore::new());
    publish_all(store.as_ref(), &changing_fixture()).await;
    assert_eq!(select_all(&store).await, changing_rows());

    compact(&store, &[0]).await;
    let segments = snapshot(&store).await.segments;
    assert_eq!(segments.len(), 2);
    assert!(
        segments.iter().all(|s| s.level != SegmentLevel::L0),
        "{segments:?}"
    );
    assert_eq!(select_all(&store).await, changing_rows());

    for (predicate, kept) in [
        ("temporality = 'delta'", DELTA),
        ("temporality <> 'delta'", CUMULATIVE),
    ] {
        let sql = format!("SELECT * FROM samples WHERE {predicate}");
        let got = sorted(rows_of(query(&store, &sql).await.output.batches()));
        let mut want = changing_rows();
        want.retain(|r| r.3 == kept);
        assert_eq!(got, want, "{sql}");
    }
}

/// A batch whose rows alternate between the two temporalities names each row's
/// own: the series' two runs interleave by timestamp, so neither a per-batch
/// nor a per-series kind is right.
///
/// FLIP: `Merger::temporality_column` returning the constant column of the
/// batch's first row whatever the other rows are.
#[tokio::test]
async fn interleaved_runs_of_one_series_keep_their_own_temporality() {
    let store = Arc::new(MemoryStore::new());
    publish_all(
        store.as_ref(),
        &[
            object(1, vec![("flip", Scalar, vec![(100, 1.0), (300, 3.0)])]),
            object(2, vec![("flip", DeltaScalar, vec![(200, 2.0), (400, 4.0)])]),
        ],
    )
    .await;
    assert_eq!(
        select_all(&store).await,
        [
            row("flip", 100, 1.0, CUMULATIVE),
            row("flip", 200, 2.0, DELTA),
            row("flip", 300, 3.0, CUMULATIVE),
            row("flip", 400, 4.0, DELTA),
        ]
    );
}

/// The dedup key is `(series_id, ts, temporality)`: both kinds at one timestamp
/// are two rows, the same batch stored twice is one, and a contest inside one
/// key goes to the later object as it does between two cumulative samples.
///
/// FLIP: `Pending::offer` using one slot for both temporalities drops a row of
/// each pair.
#[tokio::test]
async fn both_temporalities_at_one_timestamp_are_two_rows_and_a_retry_is_none() {
    let store = Arc::new(MemoryStore::new());
    let delta_batch = vec![("flip", DeltaScalar, vec![(100, 2.0), (200, 4.0)])];
    let objects = [
        object(1, delta_batch.clone()),
        object(2, vec![("flip", Scalar, vec![(100, 1.0)])]),
        // The retry of object 1: the same points in a second object.
        object(3, delta_batch),
        // A contested value: object 4 serves over object 2 and not over 1 or 3.
        object(4, vec![("flip", Scalar, vec![(100, 9.0)])]),
        object(5, vec![("reqs", DeltaScalar, vec![(100, 6.0)])]),
        object(6, vec![("reqs", DeltaScalar, vec![(100, 7.0)])]),
    ];
    publish_all(store.as_ref(), &objects).await;
    let want = [
        row("flip", 100, 9.0, CUMULATIVE),
        row("flip", 100, 2.0, DELTA),
        row("flip", 200, 4.0, DELTA),
        row("reqs", 100, 7.0, DELTA),
    ];
    assert_eq!(select_all(&store).await, sorted(want.to_vec()));
    compact(&store, &[0]).await;
    assert_eq!(select_all(&store).await, sorted(want.to_vec()));
}

/// Six rows, three of each kind, one pair at one timestamp.
fn mixed_fixture() -> Vec<Object> {
    vec![
        object(
            1,
            vec![
                ("cpu", Scalar, vec![(100, 10.0), (200, 20.0)]),
                ("flip", Scalar, vec![(100, 3.0)]),
                ("reqs", DeltaScalar, vec![(100, 1.0), (200, 4.0)]),
            ],
        ),
        object(2, vec![("flip", DeltaScalar, vec![(100, 7.0)])]),
    ]
}

async fn json_rows(store: &Arc<MemoryStore>, sql: &str) -> serde_json::Value {
    query(store, sql).await.output.to_json().expect("json")["rows"].clone()
}

/// Every aggregate reads the same rows `SELECT *` returns, with and without the
/// column in the `GROUP BY` or the `WHERE`.
///
/// FLIP: a dedup key without the temporality answers 5 for the count.
#[tokio::test]
async fn aggregates_over_a_mixed_tenant_cover_both_temporalities() {
    const AGGREGATES: &str = "count(*), sum(value), min(value), max(value), avg(value)";
    let store = Arc::new(MemoryStore::new());
    publish_all(store.as_ref(), &mixed_fixture()).await;
    let statements = [
        (
            format!("SELECT {AGGREGATES} FROM samples"),
            json!([[6, 45.0, 1.0, 20.0, 7.5]]),
        ),
        (
            format!(
                "SELECT temporality, {AGGREGATES} FROM samples \
                 GROUP BY temporality ORDER BY temporality"
            ),
            json!([
                ["cumulative", 3, 33.0, 3.0, 20.0, 11.0],
                ["delta", 3, 12.0, 1.0, 7.0, 4.0]
            ]),
        ),
        (
            format!("SELECT {AGGREGATES} FROM samples WHERE temporality = 'delta'"),
            json!([[3, 12.0, 1.0, 7.0, 4.0]]),
        ),
        (
            "SELECT count(DISTINCT temporality), min(temporality), max(temporality) FROM samples"
                .to_string(),
            json!([[2, "cumulative", "delta"]]),
        ),
        (
            "SELECT count(ts), count(series_id), count(temporality), min(ts), max(ts) \
             FROM samples"
                .to_string(),
            json!([[6, 6, 6, 100, 200]]),
        ),
        // The total over delta points that docs/guides/query.md shows.
        (
            "SELECT sum(value) AS requests FROM samples \
             WHERE label(labels, '__name__') = 'reqs' AND temporality = 'delta' \
             AND ts >= TIMESTAMP '1970-01-01T00:00:00' \
             AND ts < TIMESTAMP '1970-01-01T01:00:00'"
                .to_string(),
            json!([[5.0]]),
        ),
    ];
    for compacted in [false, true] {
        if compacted {
            compact(&store, &[0]).await;
        }
        assert_eq!(select_all(&store).await.len(), 6);
        for (sql, want) in &statements {
            assert_eq!(
                &json_rows(&store, sql).await,
                want,
                "{sql}, compacted {compacted}"
            );
        }
    }
}

/// Over cumulative data the first four columns are the ones the table had, in
/// their positions and with their values, and `temporality` is last, a plain
/// string in the JSON and Arrow outputs.
#[tokio::test]
async fn select_star_over_cumulative_data_adds_one_last_column() {
    let store = Arc::new(MemoryStore::new());
    publish_all(
        store.as_ref(),
        &[object(
            1,
            vec![("cpu", Scalar, vec![(100, 1.5), (200, -0.0)])],
        )],
    )
    .await;
    let output = query(&store, "SELECT * FROM samples ORDER BY ts")
        .await
        .output;
    let id: String = series_id_for(&tenant(), "cpu")
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let json = output.to_json().expect("json");
    assert_eq!(
        json["rows"],
        json!([
            [100, 1.5, id, {"__name__": "cpu"}, "cumulative"],
            [200, -0.0, id, {"__name__": "cpu"}, "cumulative"]
        ])
    );
    let names: Vec<&str> = json["columns"]
        .as_array()
        .expect("columns")
        .iter()
        .map(|c| c["name"].as_str().expect("name"))
        .collect();
    assert_eq!(names, ["ts", "value", "series_id", "labels", "temporality"]);
    assert_eq!(json["columns"][4]["type"], "Utf8");

    let ipc = output.to_arrow_ipc().expect("ipc");
    let reader = datafusion::arrow::ipc::reader::StreamReader::try_new(ipc.as_slice(), None)
        .expect("ipc reader");
    assert_eq!(reader.schema().field(4).data_type(), &DataType::Utf8);
    let batches: Vec<RecordBatch> = reader.collect::<Result<_, _>>().expect("ipc batches");
    assert_eq!(
        rows_of(&batches),
        [
            row("cpu", 100, 1.5, CUMULATIVE),
            row("cpu", 200, -0.0, CUMULATIVE)
        ]
    );
}

/// A delta native histogram is left out, counted and warned of exactly as a
/// cumulative one is, and the scalar series of the same object still answer.
///
/// FLIP: `fetch_soa_with_delta_phase_accounted` asking for
/// `DeltaSeries::Refuse` fails the statement.
#[tokio::test]
async fn a_delta_histogram_is_left_out_as_a_cumulative_one_is() {
    let points = || vec![(100, 0.0), (200, 0.0)];
    let hist = || ("hist", Histogram, points());
    let delta_hist = || ("delta_hist", DeltaHistogram, points());
    let cases = [
        ("cumulative", vec![hist()], 1),
        ("delta", vec![delta_hist()], 1),
        ("both", vec![hist(), delta_hist()], 2),
    ];
    for (name, histograms, skipped) in cases {
        let store = Arc::new(MemoryStore::new());
        let mut series = histograms;
        series.push(("cpu", Scalar, vec![(100, 1.0)]));
        series.push(("reqs", DeltaScalar, vec![(100, 2.0)]));
        publish_all(store.as_ref(), &[object(1, series)]).await;
        let outcome = query(&store, "SELECT * FROM samples").await;
        assert_eq!(
            sorted(rows_of(outcome.output.batches())),
            [
                row("cpu", 100, 1.0, CUMULATIVE),
                row("reqs", 100, 2.0, DELTA)
            ],
            "{name}"
        );
        assert_eq!(outcome.stats.histogram_series_skipped, skipped, "{name}");
        assert_eq!(outcome.warnings(), [HISTOGRAM_EXCLUDED_WARNING], "{name}");
    }
}

/// Seven rows over three timestamps. At 100 two series hold both kinds, so
/// every page size below splits a pair.
fn paging_fixture() -> Vec<Object> {
    vec![
        object(
            1,
            vec![
                ("cpu", Scalar, vec![(50, 1.0), (100, 2.0)]),
                ("reqs", DeltaScalar, vec![(100, 3.0)]),
            ],
        ),
        object(
            2,
            vec![
                ("cpu", DeltaScalar, vec![(100, 4.0), (200, 5.0)]),
                ("reqs", Scalar, vec![(100, 6.0), (200, 7.0)]),
            ],
        ),
    ]
}

/// The pages of `sql` at `cap` rows, each page planned from the last row of the
/// one before. An order that is not total holds back a group of equal rows the
/// next row continues, as the paging tool does.
async fn pages(store: &Arc<MemoryStore>, sql: &str, cap: usize) -> Vec<Vec<Row>> {
    let mut pages = Vec::new();
    let mut resume: Option<ResumePosition> = None;
    loop {
        assert!(pages.len() < 20, "{sql}: the walk does not end");
        let plan = plan_page(sql, resume.as_ref()).expect("page plans");
        let output = query(store, &plan.statement).await.output;
        let rows = rows_of(output.batches());
        if rows.is_empty() {
            return pages;
        }
        let columns: Vec<String> = plan.order_by.iter().map(|t| t.column.clone()).collect();
        let tuples: Vec<Vec<ResumeValue>> = output
            .resume_tuples(&columns)
            .into_iter()
            .map(|tuple| tuple.expect("a resume tuple"))
            .collect();
        let mut kept = rows.len().min(cap);
        if plan.not_total.is_some() && rows.len() > cap {
            while kept > 0 && tuples[kept - 1] == tuples[cap] {
                kept -= 1;
            }
        }
        assert!(kept > 0, "{sql}: no complete group fits {cap} rows");
        if plan.not_total.is_none() {
            // What a build before the column recorded for the same boundary.
            let mut previous = tuples[kept - 1].clone();
            previous.pop();
            assert_eq!(
                plan_page(sql, Some(&ResumePosition::new(previous))),
                Err(PagePlanError::ResumeArity {
                    expected: 3,
                    found: 2
                })
            );
        }
        pages.push(rows[..kept].to_vec());
        resume = Some(ResumePosition::new(tuples[kept - 1].clone()));
    }
}

/// Every row lands on exactly one page, in the order the plan names, when a
/// page ends between the two rows of one series at one timestamp. A cursor that
/// stops at `(ts, series_id)` is refused at every boundary.
///
/// FLIP: `SAMPLES_ROW_IDENTITY` without `temporality` resumes past the second
/// row of a split pair, which then appears on no page.
#[tokio::test]
async fn pages_split_a_pair_at_one_timestamp_without_losing_a_row() {
    let store = Arc::new(MemoryStore::new());
    publish_all(store.as_ref(), &paging_fixture()).await;
    let rows = vec![
        row("cpu", 50, 1.0, CUMULATIVE),
        row("cpu", 100, 2.0, CUMULATIVE),
        row("cpu", 100, 4.0, DELTA),
        row("cpu", 200, 5.0, DELTA),
        row("reqs", 100, 6.0, CUMULATIVE),
        row("reqs", 100, 3.0, DELTA),
        row("reqs", 200, 7.0, CUMULATIVE),
    ];
    let id = |metric: &str| series_id_for(&tenant(), metric);
    let mut ascending = rows.clone();
    ascending.sort_by_key(|r| (r.1, id(&r.0), r.3.clone()));
    let mut descending = rows;
    descending.sort_by_key(|r| (-r.1, id(&r.0), r.3.clone()));

    for (sql, want) in [
        ("SELECT * FROM samples", &ascending),
        ("SELECT * FROM samples ORDER BY ts DESC", &descending),
        (
            "SELECT temporality, value, series_id, ts FROM samples ORDER BY ts, series_id",
            &ascending,
        ),
    ] {
        let plan = plan_page(sql, None).expect("planned");
        assert_eq!(plan.not_total, None, "{sql}");
        for cap in [1, 2] {
            let got = pages(&store, sql, cap).await;
            let want: Vec<Vec<Row>> = want.chunks(cap).map(<[Row]>::to_vec).collect();
            assert_eq!(got, want, "{sql} at {cap}");
        }
    }
}

/// A statement that leaves `temporality` out of its projection is not a total
/// order, and the pages of two rows it gets keep each tied pair together.
///
/// FLIP: a planner that calls `(ts, series_id)` total splits a pair at a page
/// boundary and loses its second row.
#[tokio::test]
async fn a_statement_without_the_column_pages_whole_pairs() {
    let store = Arc::new(MemoryStore::new());
    publish_all(store.as_ref(), &paging_fixture()).await;
    let sql = "SELECT ts, series_id, value FROM samples";
    let mut resume: Option<ResumePosition> = None;
    let mut got: Vec<Vec<f64>> = Vec::new();
    loop {
        let plan = plan_page(sql, resume.as_ref()).expect("planned");
        assert_eq!(
            plan.not_total,
            Some(NotTotalOrder::TiebreakNotProjected {
                missing: vec!["temporality".to_string()]
            })
        );
        let output = query(&store, &plan.statement).await.output;
        let columns: Vec<String> = plan.order_by.iter().map(|t| t.column.clone()).collect();
        let tuples = output.resume_tuples(&columns);
        if tuples.is_empty() {
            break;
        }
        let values: Vec<f64> = output
            .batches()
            .iter()
            .flat_map(|b| {
                let value = b.column_by_name("value").expect("value").clone();
                let value = value.as_any().downcast_ref::<Float64Array>().cloned();
                value.expect("f64").values().to_vec()
            })
            .collect();
        let mut kept = values.len().min(2);
        if values.len() > 2 {
            while kept > 0 && tuples[kept - 1] == tuples[2] {
                kept -= 1;
            }
        }
        assert!(kept > 0, "a pair fits a page of two");
        let mut page = values[..kept].to_vec();
        page.sort_by(f64::total_cmp);
        got.push(page);
        resume = Some(ResumePosition::new(
            tuples[kept - 1].clone().expect("a resume tuple"),
        ));
    }
    let pair = |metric: &str| match metric {
        "cpu" => vec![2.0, 4.0],
        _ => vec![3.0, 6.0],
    };
    let last = |metric: &str| if metric == "cpu" { 5.0 } else { 7.0 };
    let id = |metric: &str| series_id_for(&tenant(), metric);
    let (first, second) = if id("cpu") < id("reqs") {
        ("cpu", "reqs")
    } else {
        ("reqs", "cpu")
    };
    let mut final_page = vec![last(first), last(second)];
    final_page.sort_by(f64::total_cmp);
    assert_eq!(
        got,
        [vec![1.0], pair(first), pair(second), final_page],
        "each row on one page"
    );
}

/// An object holding up to two series, with points on four timestamps, so that
/// objects contest each other's keys often.
fn object_strategy() -> impl Strategy<Value = Object> {
    let points = prop::collection::vec(
        (
            0i64..4,
            prop_oneof![
                Just(0.0f64),
                Just(-0.0),
                Just(1.0),
                Just(2.0),
                Just(f64::NAN)
            ],
        ),
        1..5,
    );
    let series = (any::<bool>(), points).prop_map(|(delta, points)| {
        let kind = if delta { DeltaScalar } else { Scalar };
        let mut points: Vec<(i64, f64)> = points
            .into_iter()
            .map(|(t, v)| (100 * (t + 1), v))
            .collect();
        points.sort_by_key(|p| p.0);
        (kind, points)
    });
    (
        0..SHARDS,
        0i64..3,
        1u64..3,
        prop::option::of(series.clone()),
        series,
    )
        .prop_map(|(shard, created_unix_ns, writer_epoch, cpu, flip)| {
            let mut series = vec![("flip", flip.0, flip.1)];
            if let Some((kind, points)) = cpu {
                series.push(("cpu", kind, points));
            }
            Object {
                shard,
                created_unix_ns,
                writer_epoch,
                writer_seq: 0,
                series,
            }
        })
}

/// The rows `objects` hold, computed here and not by the crate: of the samples
/// of one `(series, ts, temporality)` the greatest `(created, epoch, seq,
/// position in the run, value bits)`.
fn reference_rows(objects: &[Object]) -> Vec<Row> {
    type Rank = (i64, u64, u64, usize, u64);
    let mut best: BTreeMap<(String, i64, String), Rank> = BTreeMap::new();
    for object in objects {
        for (metric, kind, points) in &object.series {
            let temporality = match kind {
                Scalar => CUMULATIVE,
                DeltaScalar => DELTA,
                other => panic!("{other} is no scalar"),
            };
            for (position, (ts, value)) in points.iter().enumerate() {
                let rank = (
                    object.created_unix_ns,
                    object.writer_epoch,
                    object.writer_seq,
                    position,
                    value.to_bits(),
                );
                best.entry((metric.to_string(), *ts, temporality.to_string()))
                    .and_modify(|held| *held = rank.max(*held))
                    .or_insert(rank);
            }
        }
    }
    sorted(
        best.into_iter()
            .map(|((metric, ts, temporality), rank)| (metric, ts, rank.4, temporality))
            .collect(),
    )
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 96, ..ProptestConfig::default() })]

    /// Runs of both temporalities split over objects, shards and writers read
    /// as the reference says, before and after compaction, and `count(*)` says
    /// how many rows that is.
    #[test]
    fn random_runs_of_both_temporalities_match_a_reference(
        mut objects in prop::collection::vec(object_strategy(), 1..6),
    ) {
        for (index, object) in objects.iter_mut().enumerate() {
            object.writer_seq = index as u64 + 1;
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let want = reference_rows(&objects);
        runtime.block_on(async {
            let store = Arc::new(MemoryStore::new());
            publish_all(store.as_ref(), &objects).await;
            prop_assert_eq!(&select_all(&store).await, &want);
            prop_assert_eq!(
                json_rows(&store, "SELECT count(*) FROM samples").await,
                json!([[want.len()]])
            );
            let shards: Vec<u32> = (0..SHARDS)
                .filter(|&s| objects.iter().filter(|o| o.shard == s).count() > 1)
                .collect();
            if !shards.is_empty() {
                compact(&store, &shards).await;
                prop_assert_eq!(&select_all(&store).await, &want);
            }
            Ok(())
        })?;
    }
}

/// What a statement over cumulative data asks of the object store: requests and
/// bytes, as `(requests, bytes)`. The figures are those of the build before the
/// `temporality` column, measured on it over this fixture.
#[tokio::test]
async fn a_statement_over_cumulative_data_costs_what_it_did() {
    let tenant = tenant();
    let specs = vec![
        util::SegSpec::new(
            10,
            1,
            1,
            vec![
                util::SeriesSpec::new("cpu", (0..500).map(|i| (i, i as f64)).collect()),
                util::SeriesSpec::new("reqs", vec![(150, 7.5)]),
            ],
        ),
        util::SegSpec::new(
            20,
            1,
            2,
            vec![util::SeriesSpec::new(
                "cpu",
                (400..900).map(|i| (i, i as f64)).collect(),
            )],
        ),
    ];
    for (sql, rows, cost) in COSTS {
        let fixture = util::Fixture::memory(&[(&tenant, &specs)]).await;
        let outcome = fixture
            .executor
            .execute(tenant.hash(), &request(sql))
            .await
            .expect("statement");
        assert_eq!(outcome.output.num_rows(), rows, "{sql}");
        let accounting = &outcome.accounting;
        assert_eq!(
            (accounting.total_s3_requests(), accounting.total_s3_bytes()),
            cost,
            "{sql}"
        );
    }
}

const COSTS: [(&str, usize, (u64, u64)); 3] = [
    ("SELECT ts, value FROM samples", 901, (7, 1280)),
    ("SELECT count(*), sum(value) FROM samples", 1, (7, 1280)),
    (
        "SELECT ts, value FROM samples WHERE label(labels, '__name__') = 'reqs'",
        1,
        (7, 1280),
    ),
];

#[cfg(feature = "flight-sql")]
mod over_flight {
    use std::sync::atomic::AtomicU64;
    use std::time::Duration;

    use arrow_flight::Ticket;
    use arrow_flight::decode::FlightRecordBatchStream;
    use arrow_flight::error::FlightError;
    use arrow_flight::sql::server::FlightSqlService;
    use arrow_flight::sql::{ProstMessageExt, TicketStatementQuery};
    use datafusion::error::{DataFusionError, Result as DFResult};
    use datafusion::execution::{SendableRecordBatchStream, TaskContext};
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion::physical_plan::{collect, execute_stream};
    use datafusion::prelude::SessionContext;
    use futures::{StreamExt, TryStreamExt};
    use prost::Message;
    use ravel_query::distrib::partition::partition_snapshot;
    use ravel_query::{
        ByteLimit, PhaseAccounting, QueryAdmissionController, QueryConcurrencyLimit,
    };
    use ravel_sql::distributed::{CoordinatorSliceReader, SliceFallback};
    use ravel_sql::{
        FlightClock, FlightSqlConfig, FlightTicket, RavelFlightSqlService, RavelTableProvider,
        SegmentPin, WorkerSlice, WorkerSliceClient, distributed_samples_plan, internal_schema,
    };
    use ravel_types::accounting::{NoopQueryCostRecorder, QueryAccounting};
    use tonic::Request;
    use util::flight_harness::{Harness, TestAuth, TestClock};

    use super::*;

    /// [`mixed_fixture`]'s six rows over two shards, with `flip`'s two kinds at
    /// one timestamp on different shards.
    fn sharded_fixture() -> Vec<Object> {
        let mut objects = mixed_fixture();
        objects[1].shard = 1;
        objects
    }

    fn harness(store: &Arc<MemoryStore>) -> Harness {
        let executor = Arc::new(executor(store, 2));
        let clock = TestClock::at(NOW_NS);
        Harness {
            service: RavelFlightSqlService::new(
                Arc::clone(&executor),
                TestAuth::new(&[(tenant().as_str(), &tenant())]),
                Arc::clone(&clock) as Arc<dyn FlightClock>,
                FlightSqlConfig {
                    max_deadline: Duration::from_secs(30),
                    ..FlightSqlConfig::default()
                },
                Arc::new(NoopQueryCostRecorder),
                QueryAdmissionController::shared(QueryConcurrencyLimit::Unlimited),
            ),
            executor,
            clock,
            store: store.clone(),
        }
    }

    fn slices(snapshot: &Snapshot) -> Vec<WorkerSlice> {
        let slices = partition_snapshot(snapshot, 8);
        slices
            .iter()
            .enumerate()
            .map(|(k, slice)| WorkerSlice {
                location: format!("grpc://worker-{k}"),
                ticket: FlightTicket {
                    tenant: tenant().hash(),
                    statement: String::new(),
                    segments: slice
                        .segments
                        .iter()
                        .map(SegmentPin::from_segment_ref)
                        .collect(),
                    min_commit_tokens: Vec::new(),
                    now_ns: NOW_NS,
                    deadline_ns: NOW_NS + 1_000_000_000,
                    slice_index: k as u32,
                    slice_count: slices.len() as u32,
                    pending_erasure: Vec::new(),
                    declared_columns: Vec::new(),
                    parquet_tables: Vec::new(),
                    budgets: None,
                    signal_groups: Vec::new(),
                },
            })
            .collect()
    }

    /// Redeems each slice ticket through the real service's `do_get`, and
    /// counts the redemptions the service answered.
    struct WireWorker {
        service: Arc<RavelFlightSqlService>,
        answered: Arc<AtomicU64>,
    }

    impl std::fmt::Debug for WireWorker {
        fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("WireWorker")
        }
    }

    impl WorkerSliceClient for WireWorker {
        fn fetch_slice(
            &self,
            _location: &str,
            ticket: &FlightTicket,
            _limit: Option<usize>,
            _context: &Arc<TaskContext>,
        ) -> DFResult<SendableRecordBatchStream> {
            let handle = ticket
                .encode(self.service.slice_ticket_key())
                .map_err(|e| DataFusionError::Internal(e.to_string()))?;
            let service = Arc::clone(&self.service);
            let answered = Arc::clone(&self.answered);
            let setup = async move {
                let query = TicketStatementQuery {
                    statement_handle: handle.into(),
                };
                let request = Request::new(Ticket::new(query.as_any().encode_to_vec()));
                let data = service
                    .do_get_statement(query, request)
                    .await
                    .map_err(|status| FlightError::Tonic(Box::new(status)))?
                    .into_inner()
                    .map_err(|status| FlightError::Tonic(Box::new(status)));
                answered.fetch_add(1, Ordering::SeqCst);
                Ok::<_, FlightError>(FlightRecordBatchStream::new_from_flight_data(data))
            };
            let batches = futures::stream::once(setup)
                .try_flatten()
                .map_err(|e| DataFusionError::Internal(e.to_string()));
            Ok(Box::pin(RecordBatchStreamAdapter::new(
                internal_schema(),
                batches,
            )))
        }
    }

    fn provider(store: &Arc<MemoryStore>, snapshot: Snapshot) -> RavelTableProvider {
        RavelTableProvider::new(
            snapshot,
            tenant().hash(),
            SegmentFetcher::new(store.clone()),
            SqlConfig::default(),
            PhaseAccounting::new(),
        )
    }

    /// The executor, the two Flight RPCs, and a distributed scan whose slices go
    /// over the wire to a worker return the same rows, and the distributed scan
    /// feeds an aggregate the same rows.
    ///
    /// FLIP: a dedup key without the temporality drops one of `flip`'s two rows,
    /// which only the coordinator's dedup sees together.
    /// FLIP: `wire_version` writing version 8 for a slice has the worker refuse
    /// both, and the coordinator reads them itself.
    #[tokio::test]
    async fn flight_and_distributed_runs_return_the_local_rows() {
        let store = Arc::new(MemoryStore::new());
        publish_all(store.as_ref(), &sharded_fixture()).await;
        let want = vec![
            row("cpu", 100, 10.0, CUMULATIVE),
            row("cpu", 200, 20.0, CUMULATIVE),
            row("flip", 100, 3.0, CUMULATIVE),
            row("flip", 100, 7.0, DELTA),
            row("reqs", 100, 1.0, DELTA),
            row("reqs", 200, 4.0, DELTA),
        ];
        assert_eq!(select_all(&store).await, sorted(want.clone()));

        let harness = harness(&store);
        let name = tenant().as_str().to_string();
        let ticket = harness
            .get_flight_info(&name, "SELECT * FROM samples")
            .await
            .expect("flight info");
        let batches = harness.do_get(&name, &ticket).await.expect("do_get");
        assert_eq!(
            batches[0]
                .schema()
                .field_with_name("temporality")
                .expect("the column")
                .data_type(),
            &DataType::Utf8
        );
        assert_eq!(sorted(rows_of(&batches)), sorted(want.clone()));

        let snapshot = snapshot(&store).await;
        let endpoints = slices(&snapshot);
        assert_eq!(endpoints.len(), 2, "one slice per shard");
        let answered = Arc::new(AtomicU64::new(0));
        let worker = Arc::new(WireWorker {
            service: Arc::new(harness.service),
            answered: Arc::clone(&answered),
        });
        let ctx = SessionContext::new();
        ctx.register_table(
            "samples",
            Arc::new(provider(&store, snapshot).with_distributed_scan(endpoints, worker)),
        )
        .expect("register");
        let run = async |sql: &str| {
            ctx.sql(sql)
                .await
                .expect("plans")
                .collect()
                .await
                .expect("runs")
        };
        assert_eq!(
            sorted(rows_of(&run("SELECT * FROM samples").await)),
            sorted(want)
        );
        assert_eq!(
            answered.load(Ordering::SeqCst),
            2,
            "the worker answered both slices"
        );
        let grouped = run(
            "SELECT temporality, count(*) AS n, sum(value) AS s FROM samples \
             GROUP BY temporality ORDER BY temporality",
        )
        .await;
        let text = datafusion::arrow::util::pretty::pretty_format_batches(&grouped)
            .expect("format")
            .to_string();
        assert_eq!(
            text,
            "+-------------+---+------+\n\
             | temporality | n | s    |\n\
             +-------------+---+------+\n\
             | cumulative  | 3 | 33.0 |\n\
             | delta       | 3 | 12.0 |\n\
             +-------------+---+------+"
        );
    }

    /// A worker of the build before ticket version 14. It serves a slice ticket
    /// of the versions that build lists, over the eight columns that build
    /// scans, and refuses any other.
    struct OlderWorker {
        store: Arc<MemoryStore>,
        answered: AtomicU64,
        refused: AtomicU64,
    }

    impl std::fmt::Debug for OlderWorker {
        fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("OlderWorker")
        }
    }

    impl WorkerSliceClient for OlderWorker {
        fn fetch_slice(
            &self,
            _location: &str,
            ticket: &FlightTicket,
            _limit: Option<usize>,
            context: &Arc<TaskContext>,
        ) -> DFResult<SendableRecordBatchStream> {
            let bytes = ticket
                .encode(&ravel_sql::derive_ticket_key(b"older-worker"))
                .map_err(|e| DataFusionError::Internal(e.to_string()))?;
            if ![8, 9, 11, 12, 13].contains(&bytes[4]) {
                self.refused.fetch_add(1, Ordering::SeqCst);
                return Err(DataFusionError::Internal(
                    "slice fetch rejected: wrong_surface".to_string(),
                ));
            }
            self.answered.fetch_add(1, Ordering::SeqCst);
            let snapshot = ticket.snapshot().expect("a one-snapshot ticket");
            let segments = snapshot.segments.clone();
            let plan =
                provider(&self.store, snapshot).worker_fragment(segments.len(), &segments)?;
            let old_columns = [0, 1, 2, 3, 5, 6, 7, 8];
            let schema = Arc::new(internal_schema().project(&old_columns)?);
            let batches = execute_stream(plan, context.clone())?
                .map(move |batch| Ok(batch?.project(&old_columns)?));
            Ok(Box::pin(RecordBatchStreamAdapter::new(schema, batches)))
        }
    }

    /// A worker that does not know the column refuses the slice, and the
    /// coordinator reads it itself: the rows carry the temporality either way.
    ///
    /// FLIP: `wire_version` writing version 8 for a slice has the older worker
    /// answer both.
    #[tokio::test]
    async fn a_worker_without_the_column_refuses_the_slice_and_the_rows_still_carry_it() {
        let store = Arc::new(MemoryStore::new());
        publish_all(store.as_ref(), &sharded_fixture()).await;
        let worker = Arc::new(OlderWorker {
            store: store.clone(),
            answered: AtomicU64::new(0),
            refused: AtomicU64::new(0),
        });
        let fallback = SliceFallback::with_local(Arc::new(CoordinatorSliceReader::new(
            tenant().hash(),
            SegmentFetcher::new(store.clone()),
            SqlConfig::default(),
            PhaseAccounting::new(),
        )));
        let counters = fallback.counters();
        let plan = distributed_samples_plan(
            slices(&snapshot(&store).await),
            worker.clone(),
            EngineConfig::default().max_samples,
            None,
            QueryAccounting::new(),
            ByteLimit::Unlimited,
            fallback,
        )
        .expect("plan");
        let batches = collect(plan, Arc::new(TaskContext::default()))
            .await
            .expect("the coordinator reads both slices");
        assert_eq!(worker.answered.load(Ordering::SeqCst), 0);
        assert!(worker.refused.load(Ordering::SeqCst) >= 2);
        assert_eq!(counters.local_reads(), 2);
        assert_eq!(counters.failed(), 0);
        assert_eq!(sorted(rows_of(&batches)), select_all(&store).await);
    }
}
