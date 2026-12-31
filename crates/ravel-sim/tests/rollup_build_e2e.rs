//! `ravel_catalog::build_rollup_day` against the query engine, over the same
//! objects: L0 segments of the ingest router, L1 parts of the compactor and
//! parts of an erasure rewrite, all named by a folded HEAD. These crates depend
//! on ravel-catalog, so the comparison lives here.
//!
//! The expected value of every comparison is `QueryEngine::instant`, which
//! fetches and merges with the engine's own code and not with `merge_series`.

#![allow(clippy::expect_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use ravel_catalog::{
    BuiltRollupDay, Catalog, CatalogConfig, PartLimits, RollupBuildLimits, RollupDayBuild,
    RollupFloatRow, RollupFloatSample, RollupHistogram, RollupHistogramRow, RollupHistogramSample,
    RollupHourRow, RollupHourRows, RollupSchemaFamily, build_rollup_day, decode_head, decode_part,
    decode_rollup_part, rollup_coverage_digest, rollup_day_sources,
};
use ravel_commit::rng::SeededRng;
use ravel_commit::{erasure, keys, signal};
use ravel_ingest::{
    Clock, IngestConfig, IngestPoint, IngestRouter, IngestValue, PendingAckBudget, WriteMode,
};
use ravel_maintain::{
    Bucket, CompactionOutcome, CompactorConfig, ErasureRewriteOutcome, FixedClock, MaintainMemo,
    NoLeases, compact_bucket, erasure_rewrite_bucket, pending_erasure_requests,
};
use ravel_memory::MemoryBudget;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, list_all};
use ravel_promql::hour_stats::{
    CombineRefusal, CombinedValue, FloatHourRow, FloatRow, FloatSegment, HISTOGRAM_FORMS, HOUR_NS,
    HistogramForm, HistogramHourRow, HistogramSegment, RollupVerdict, SchemaFamily, combine_float,
    combine_histogram, hour_of,
};
use ravel_promql::series_merge::histogram_value_to_float;
use ravel_promql::{FloatHistogram, RangeWindow, Span, Value};
use ravel_proto::catalog::v1::{SnapshotEntry, SnapshotPartRef};
use ravel_proto::commit::v1::{ErasurePredicateMatcher, ErasureRequest};
use ravel_query::{EngineConfig, QueryEngine};
use ravel_segment::{
    HistogramCounts, HistogramSample, HistogramSpan, HistogramValue, ReaderLimits, ResetHint,
    SeriesEntryV4, decode_catalog_v5, open_from_full,
};
use ravel_types::{
    Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId, Signal, TenantHash, TenantId,
};
use uuid::Uuid;

const DAY: u32 = 20_000;
const DAY_NS: i64 = DAY as i64 * 24 * HOUR_NS;
/// The fixtures' minute 0, an hour boundary inside the day.
const BASE_NS: i64 = DAY_NS + 5 * HOUR_NS;
const MIN_NS: i64 = HOUR_NS / 60;
const SEC_NS: i64 = MIN_NS / 60;
/// The ingest hour of the first writes: after every sample.
const INGEST_NS: i64 = BASE_NS + 3 * HOUR_NS;
/// When folds, compactions and queries run: every ingest hour used is sealed.
const NOW_NS: i64 = DAY_NS + 48 * HOUR_NS;

fn stale() -> f64 {
    f64::from_bits(0x7ff0_0000_0000_0002)
}

fn nan_a() -> f64 {
    f64::from_bits(0x7ff8_0000_0000_0001)
}

fn nan_b() -> f64 {
    f64::from_bits(0xfff8_0000_0000_beef)
}

/// Advances by every sleep, so buffers age while the runtime's clock is paused.
struct TestClock(AtomicI64);

impl Clock for TestClock {
    fn now_ns(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }

    fn sleep(&self, dur: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            tokio::time::sleep(dur).await;
            self.0.fetch_add(dur.as_nanos() as i64, Ordering::SeqCst);
        })
    }
}

// ---- The stored world ---------------------------------------------------------

/// One tenant's metrics.
struct World {
    store: Arc<MemoryStore>,
    tenant: TenantId,
    shards: u32,
    writers: u64,
}

impl World {
    fn new() -> Self {
        World::with_shards(1)
    }

    fn with_shards(shards: u32) -> Self {
        World {
            shards,
            store: Arc::new(MemoryStore::new()),
            tenant: TenantId::new("rollup".to_string()),
            writers: 0,
        }
    }

    fn hash(&self) -> TenantHash {
        self.tenant.hash()
    }

    fn backend(&self) -> Arc<dyn ObjectStoreBackend> {
        Arc::<MemoryStore>::clone(&self.store)
    }

    /// One write acknowledged by a router of its own, so one L0 object a shard. The
    /// points arrive at `arrival_ns` and are flushed `delay` later.
    async fn write_after(&mut self, arrival_ns: i64, delay: Duration, points: &[Point]) {
        self.writers += 1;
        let config = IngestConfig {
            shard_count: self.shards,
            max_flush_delay: delay,
            ..IngestConfig::default()
        };
        let router = IngestRouter::with_rng(
            config,
            self.backend(),
            Signal::Metrics,
            Arc::new(TestClock(AtomicI64::new(arrival_ns))),
            Arc::new(SeededRng::new(self.writers)),
            Arc::new(PendingAckBudget::new(0)),
        );
        let points = points.iter().map(|p| p.ingest(&self.tenant)).collect();
        let deadline = Duration::from_secs(600);
        router
            .write_values(self.tenant.clone(), points, WriteMode::Strict, deadline)
            .await
            .expect("write");
    }

    async fn write(&mut self, arrival_ns: i64, points: &[Point]) {
        self.write_after(arrival_ns, Duration::from_secs(1), points)
            .await;
    }

    fn bucket(&self, ingest_ns: i64) -> Bucket {
        let hour = ingest_ns.div_euclid(HOUR_NS) as u32;
        Bucket::new(self.hash(), Signal::Metrics, 0, hour)
    }

    async fn compact(&self, ingest_ns: i64) {
        let config = CompactorConfig::default();
        let clock = FixedClock::new(NOW_NS);
        let bucket = self.bucket(ingest_ns);
        let outcome = compact_bucket(&*self.store, &clock, &config, &bucket).await;
        let outcome = outcome.expect("compact");
        assert!(
            matches!(outcome, CompactionOutcome::Compacted { .. }),
            "{outcome:?}"
        );
    }

    /// Requests the erasure of the samples of `fixture` in `[start, end)` and
    /// rewrites the bucket of `ingest_ns` without them.
    async fn erase(&self, ingest_ns: i64, fixture: &str, start_ns: i64, end_ns: i64) {
        let (hash, request_id) = (self.hash(), Uuid::from_u128(77));
        let request = ErasureRequest {
            format_version: 1,
            tenant_hash: hash.0.to_vec(),
            signal: signal::to_proto(Signal::Metrics) as i32,
            request_id: request_id.to_string(),
            created_unix_ns: NOW_NS,
            predicate: vec![ErasurePredicateMatcher {
                key: "fixture".to_string(),
                value: fixture.to_string(),
            }],
            window_start_ns: start_ns,
            window_end_ns: end_ns,
            reason: String::new(),
        };
        let key = keys::erasure_request_key(&hash, Signal::Metrics, request_id).expect("key");
        let body = erasure::encode_request(&request);
        let options = PutOptions::create_if_absent();
        self.store.put(&key, body, options).await.expect("put");
        let pending = pending_erasure_requests(&*self.store, &hash, Signal::Metrics)
            .await
            .expect("pending");
        let outcome = erasure_rewrite_bucket(
            &*self.store,
            &FixedClock::new(NOW_NS),
            &CompactorConfig::default(),
            &NoLeases,
            &self.bucket(ingest_ns),
            &pending,
            &mut MaintainMemo::with_default_interval(),
        )
        .await
        .expect("rewrite");
        assert!(
            matches!(outcome, ErasureRewriteOutcome::Rewritten { .. }),
            "{outcome:?}"
        );
    }

    fn catalog(&self) -> Catalog {
        let config = CatalogConfig {
            shard_count: self.shards,
            ..CatalogConfig::default()
        };
        Catalog::new(self.backend(), config).expect("catalog")
    }

    /// Folds and returns what the new HEAD names.
    async fn fold(&self) -> Vec<(SnapshotPartRef, Vec<SnapshotEntry>)> {
        let folder = Uuid::from_u128(1);
        self.catalog()
            .fold(&self.hash(), Signal::Metrics, folder, NOW_NS, &[], None)
            .await
            .expect("fold");
        let objects = list_all(&*self.store, "").await.expect("list");
        let head = objects.iter().find(|o| o.key.ends_with("/HEAD"));
        let head = self.get(&head.expect("a HEAD").key).await;
        let mut parts = Vec::new();
        for part_ref in decode_head(&head).expect("head").parts {
            let part = self.get(&part_ref.key).await;
            let part = decode_part(&part, &PartLimits::default()).expect("part");
            parts.push((part_ref, part.entries));
        }
        parts
    }

    async fn get(&self, key: &str) -> bytes::Bytes {
        let got = self.store.get(key, GetRange::Full).await;
        got.expect("get").data
    }

    /// The decoded catalog of every object the HEAD names, with its entry.
    async fn objects(
        &self,
        parts: &[(SnapshotPartRef, Vec<SnapshotEntry>)],
    ) -> Vec<(SnapshotEntry, Vec<SeriesEntryV4>)> {
        let mut by_hash = BTreeMap::new();
        for object in list_all(&*self.store, "").await.expect("list") {
            let bytes = self.get(&object.key).await;
            by_hash.insert(blake3::hash(&bytes).as_bytes().to_vec(), bytes);
        }
        let entries = parts.iter().flat_map(|(_, entries)| entries);
        entries
            .map(|entry| {
                let bytes = &by_hash[&entry.content_hash];
                let limits = ReaderLimits::default();
                let at = open_from_full(bytes, limits).expect("open");
                let catalog = decode_catalog_v5(&at.footer, at.version, bytes, limits);
                (entry.clone(), catalog.expect("catalog"))
            })
            .collect()
    }

    async fn build(&self, parts: &[(SnapshotPartRef, Vec<SnapshotEntry>)]) -> Box<BuiltRollupDay> {
        self.build_day(DAY, parts).await
    }

    async fn build_day(
        &self,
        day: u32,
        parts: &[(SnapshotPartRef, Vec<SnapshotEntry>)],
    ) -> Box<BuiltRollupDay> {
        let limits = RollupBuildLimits {
            max_part_bytes: 6_000,
            max_fetched_bytes: 1 << 30,
        };
        let budget = Arc::new(MemoryBudget::new(1 << 28));
        let hash = self.hash();
        let parts = parts.iter().map(|(part, entries)| (part, &entries[..]));
        let built = build_rollup_day(&*self.store, &budget, &hash, day, parts, limits);
        match built.await.expect("build") {
            RollupDayBuild::Built(built) => built,
            RollupDayBuild::NotBuilt { reason, .. } => panic!("not built: {reason}"),
        }
    }

    fn engine(&self) -> QueryEngine {
        let catalog = Arc::new(self.catalog());
        QueryEngine::new(catalog, self.backend(), EngineConfig::default())
    }

    /// The instant result by the elements' `fixture` label.
    async fn query(&self, engine: &QueryEngine, query: &str, at_ns: i64) -> BTreeMap<String, Out> {
        let deadline = Duration::from_secs(60);
        let result = engine.instant(self.hash(), query, at_ns / 1_000_000, &[], NOW_NS, deadline);
        let (value, _) = result.await.unwrap_or_else(|e| panic!("{query}: {e}"));
        let Value::Vector(vector) = value else {
            panic!("{query}: not a vector");
        };
        let elements = vector.into_iter().map(|element| {
            let fixture = element.labels.get("fixture").unwrap_or_default();
            let out = match &element.histogram {
                Some(h) => histogram_out(h),
                None => Out::Float(element.value.to_bits()),
            };
            (fixture.to_string(), out)
        });
        elements.collect()
    }
}

// ---- Samples ------------------------------------------------------------------

#[derive(Clone, Debug)]
enum Val {
    Float(f64),
    Hist(HistogramValue),
}

/// One sample of series `metric{fixture="..."}`.
#[derive(Clone, Debug)]
struct Point {
    metric: &'static str,
    fixture: &'static str,
    ts_ns: i64,
    value: Val,
}

fn labels(metric: &str, fixture: &str) -> LabelSet {
    let label = |name: &str, value: &str| Label {
        name: name.to_string(),
        value: value.to_string(),
    };
    let labels = vec![label(METRIC_NAME_LABEL, metric), label("fixture", fixture)];
    LabelSet::new(labels).expect("labels")
}

fn series_id(tenant: &TenantId, metric: &str, fixture: &str) -> SeriesId {
    SeriesId::compute(tenant, metric, &labels(metric, fixture)).expect("series id")
}

impl Point {
    fn ingest(&self, tenant: &TenantId) -> IngestPoint {
        let ts_ns = self.ts_ns;
        IngestPoint {
            series_id: series_id(tenant, self.metric, self.fixture),
            labels: Arc::new(labels(self.metric, self.fixture)),
            value: match &self.value {
                Val::Float(value) => IngestValue::Scalar(Sample {
                    ts_ns,
                    value: *value,
                }),
                Val::Hist(value) => IngestValue::Histogram(HistogramSample {
                    ts_ns,
                    value: value.clone(),
                }),
            },
        }
    }

    /// A sample of the same kind and time that a query must not serve.
    fn decoy(&self) -> Point {
        let value = match &self.value {
            Val::Float(value) if value.to_bits() == stale().to_bits() => Val::Float(1e6),
            // Of two writes' markers and values the later write wins, so an
            // older marker loses to the sample.
            Val::Float(value) if value.abs() < 5.0 => Val::Float(stale()),
            Val::Float(value) => Val::Float(-3.0 * value - 1.0),
            Val::Hist(_) => Val::Hist(hist(2, 9, &[70.0, 7.0], -5.0)),
        };
        Point {
            value,
            ..self.clone()
        }
    }
}

fn float(metric: &'static str, fixture: &'static str, ts_ns: i64, value: f64) -> Point {
    Point {
        metric,
        fixture,
        ts_ns,
        value: Val::Float(value),
    }
}

/// `m{fixture="..."}` with samples `(minute, value)`.
fn floats(fixture: &'static str, samples: &[(i64, f64)]) -> Vec<Point> {
    let point =
        |&(minute, value): &(i64, f64)| float("m", fixture, BASE_NS + minute * MIN_NS, value);
    samples.iter().map(point).collect()
}

/// `h{fixture="..."}` with samples `(minute, histogram)` and float staleness
/// markers at `markers`.
fn hists(
    fixture: &'static str,
    samples: Vec<(i64, HistogramValue)>,
    markers: &[i64],
) -> Vec<Point> {
    let histogram = |(minute, value)| Point {
        metric: "h",
        fixture,
        ts_ns: BASE_NS + minute * MIN_NS,
        value: Val::Hist(value),
    };
    let marker = |minute: &i64| float("h", fixture, BASE_NS + minute * MIN_NS, stale());
    let samples = samples.into_iter().map(histogram);
    samples.chain(markers.iter().map(marker)).collect()
}

fn hist(scale: i32, first_index: i32, counts: &[f64], sum: f64) -> HistogramValue {
    HistogramValue {
        scale,
        zero_threshold: 0.0,
        sum: Some(sum),
        custom_values: None,
        positive_spans: vec![HistogramSpan {
            offset: first_index,
            length: counts.len() as u32,
        }],
        negative_spans: Vec::new(),
        counts: HistogramCounts::Float {
            zero_count: 0.0,
            count: counts.iter().sum(),
            positive: counts.to_vec(),
            negative: Vec::new(),
        },
        reset_hint: ResetHint::Unknown,
    }
}

const BOUNDS: [f64; 3] = [0.5, 1.0, 2.0];

fn custom(bounds: &[f64], counts: &[f64], sum: f64) -> HistogramValue {
    HistogramValue {
        scale: -53,
        custom_values: Some(bounds.to_vec()),
        ..hist(0, 0, counts, sum)
    }
}

const TWO_RESETS: [(i64, f64); 8] = [
    (10, 1.1),
    (20, 7.77),
    (30, 7.77),
    (40, 0.2),
    (50, 0.1),
    (60, 0.3),
    (90, 1.3),
    (120, 2.3),
];

/// The float and histogram fixtures of
/// `crates/ravel-promql/tests/exact_hour_statistics.rs`, the test of the
/// exact acceleration matrix (docs/query-engine.md), as the samples a query
/// serves.
fn matrix_fixtures() -> Vec<Point> {
    let rounding = [
        [0.1, 0.2, 0.2, 0.3],
        [99.9, 0.7, 0.3, 0.1],
        [1.1, 7.77, 0.1, 2.5],
    ];
    let quarter = |(i, v): (usize, &f64)| (15 * (i as i64 + 1), *v);
    let rounding: Vec<_> = rounding
        .as_flattened()
        .iter()
        .enumerate()
        .map(quarter)
        .collect();
    let marked = |at_50: f64, at_100: f64, at_140: f64| {
        [
            (10, 1.0),
            (20, 2.0),
            (30, 3.0),
            (40, 4.0),
            (50, at_50),
            (60, 5.0),
            (70, 6.0),
            (80, 7.5),
            (90, 8.0),
            (100, at_100),
            (110, 9.0),
            (120, 10.0),
            (130, 11.0),
            (140, at_140),
            (150, 13.0),
            (160, 14.0),
            (170, 15.5),
        ]
    };
    let resets_at = |make: &dyn Fn(f64) -> HistogramValue| -> Vec<(i64, HistogramValue)> {
        let layout = [
            (10, 10.1),
            (20, 20.2),
            (30, 5.3),
            (45, 15.4),
            (60, 25.7),
            (75, 3.3),
            (110, 23.1),
            (120, 2.2),
            (130, 12.7),
            (150, 22.9),
            (170, 33.1),
        ];
        layout.into_iter().map(|(m, v)| (m, make(v))).collect()
    };
    let two_resets = |make: &dyn Fn(f64) -> HistogramValue| -> Vec<(i64, HistogramValue)> {
        TWO_RESETS.iter().map(|&(m, c)| (m, make(c))).collect()
    };
    let bounds_change = [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0]
        .into_iter()
        .zip([10, 30, 50, 70, 90, 110, 130])
        .map(|(v, minute)| {
            let bounds = if minute < 90 { BOUNDS } else { [0.5, 1.0, 4.0] };
            (minute, custom(&bounds, &[v, v / 2.0], v * 1.25))
        });
    [
        floats(
            "nan_payloads",
            &[
                (10, 1.5),
                (30, nan_a()),
                (50, 2.5),
                (60, nan_b()),
                (70, nan_a()),
                (90, nan_b()),
                (120, nan_a()),
                (130, 3.0),
                (150, nan_b()),
                (170, 0.5),
            ],
        ),
        floats(
            "signed_zero",
            &[
                (10, 0.0),
                (30, -0.0),
                (60, 0.0),
                (70, -0.0),
                (100, 0.0),
                (120, -0.0),
                (130, 1.0),
                (150, -0.0),
                (170, 0.0),
            ],
        ),
        floats(
            "staleness",
            &[
                (10, 1.0),
                (20, 3.0),
                (30, stale()),
                (40, 2.0),
                (60, 4.0),
                (70, 5.0),
                (90, stale()),
                (100, 5.0),
                (120, 7.0),
                (130, 8.0),
                (150, 9.0),
                (170, 10.0),
            ],
        ),
        floats(
            "resets",
            &[
                (10, 10.1),
                (20, 20.2),
                (30, 5.3),
                (45, 15.4),
                (60, 25.7),
                (75, 3.3),
                (90, 13.9),
                (110, 23.1),
                (120, 2.2),
                (130, 12.7),
                (150, 22.9),
                (170, 33.1),
            ],
        ),
        floats("rounding", &rounding),
        floats("two_resets_one_hour", &TWO_RESETS),
        floats(
            "reset_at_window_start",
            &[
                (50, 30.0),
                (65, 2.0),
                (80, 5.5),
                (100, 9.1),
                (118, 0.3),
                (125, 4.4),
                (170, 7.7),
            ],
        ),
        floats("stale_dedup_marker_wins", &marked(stale(), stale(), 12.5)),
        floats(
            "stale_dedup_marker_loses",
            &marked(5.0, -0.0, f64::from_bits(0x7ff8_0000_0000_beef)),
        ),
        hists(
            "hist_schema_change",
            vec![
                (10, hist(1, 1, &[1.0; 4], 4.0)),
                (30, hist(1, 1, &[2.0; 4], 8.5)),
                (50, hist(0, 1, &[5.0; 2], 11.25)),
                (60, hist(0, 1, &[6.0; 2], 13.0)),
                (70, hist(1, 1, &[4.0; 4], 16.0)),
                (90, hist(1, 1, &[5.0; 4], 20.5)),
                (110, hist(1, 1, &[1.0; 4], 4.25)),
                (120, hist(1, 1, &[2.0; 4], nan_a())),
                (130, hist(0, 1, &[5.0; 2], 11.0)),
                (150, hist(0, 1, &[7.0; 2], 15.5)),
                (170, hist(0, 1, &[9.0; 2], nan_b())),
            ],
            &[],
        ),
        hists(
            "hist_two_resets_one_hour",
            two_resets(&|c| hist(0, 1, &[c, c], c)),
            &[],
        ),
        hists(
            "hist_two_resets_one_hour_offset",
            two_resets(&|c| hist(0, 1, &[c, c, 1.0], c)),
            &[],
        ),
        hists(
            "hist_staleness",
            resets_at(&|v| hist(0, 1, &[v, v / 2.0, 0.1], v * 0.75)),
            &[40, 90],
        ),
        hists(
            "hist_custom_buckets",
            resets_at(&|v| custom(&BOUNDS, &[0.1, v / 2.0, v], v * 1.1)),
            &[40, 90],
        ),
        hists(
            "hist_custom_two_resets_one_hour",
            two_resets(&|c| custom(&BOUNDS, &[c, c], c)),
            &[],
        ),
        hists(
            "hist_custom_beside_exponential",
            vec![
                (10, hist(0, 1, &[1.0; 2], 2.0)),
                (30, hist(0, 1, &[2.0; 2], 4.5)),
                (50, custom(&[1.0, 2.0], &[3.0; 2], 6.0)),
                (70, hist(0, 1, &[4.0; 2], 9.0)),
                (90, hist(0, 1, &[5.0; 2], 11.5)),
            ],
            &[],
        ),
        hists("hist_custom_bounds_change", bounds_change.collect(), &[]),
    ]
    .concat()
}

/// `points` over three writes, oldest first, each sample in one of them. Most
/// also have a decoy that loses to it: in an older write, or earlier in the
/// same one. The markers beside histograms are a fourth write: a flush takes
/// one kind of a series.
fn writes_of(points: &[Point]) -> [Vec<Point>; 4] {
    let mut writes = [Vec::new(), Vec::new(), Vec::new(), Vec::new()];
    let beside_histograms = |p: &Point| p.metric == "h" && matches!(p.value, Val::Float(_));
    let (markers, points): (Vec<_>, Vec<_>) = points.iter().partition(|p| beside_histograms(p));
    writes[3].extend(markers.into_iter().cloned());
    for (i, point) in points.into_iter().enumerate() {
        let (decoy, served) = [
            (None, 0),
            (None, 1),
            (Some(0), 1),
            (Some(0), 2),
            (Some(1), 2),
            (Some(1), 1),
        ][i % 6];
        if let Some(write) = decoy {
            writes[write].push(point.decoy());
        }
        writes[served].push(point.clone());
    }
    writes
}

// ---- Windows and results --------------------------------------------------------

/// `(eval_min, range_min)`: the windows of the matrix's test, aligned to the
/// hour and not, and one that ends past the last hour.
const WINDOWS: [(i64, i64); 9] = [
    (180, 180),
    (120, 120),
    (167, 133),
    (50, 25),
    (120, 60),
    (95, 60),
    (95, 10),
    (130, 60),
    (240, 240),
];

fn window(eval_min: i64, range_min: i64) -> RangeWindow {
    let end_ns = BASE_NS + eval_min * MIN_NS;
    RangeWindow {
        start_ns: end_ns - range_min * MIN_NS,
        end_ns,
        range_ns: range_min * MIN_NS,
        eval_ts_ns: end_ns,
    }
}

/// A result element, floats by bit pattern.
#[derive(Debug, PartialEq, Clone)]
enum Out {
    Float(u64),
    Histogram(String),
}

fn histogram_out(h: &FloatHistogram) -> Out {
    let bits = |v: &[f64]| v.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
    let fields = (
        (h.counter_reset_hint, h.scale),
        bits(&[h.zero_threshold, h.zero_count, h.count, h.sum]),
        (&h.positive_spans, &h.negative_spans),
        (bits(&h.positive_buckets), bits(&h.negative_buckets)),
        bits(&h.custom_values),
    );
    Out::Histogram(format!("{fields:?}"))
}

fn combined_out(value: CombinedValue) -> Out {
    match value {
        CombinedValue::Float(v) => Out::Float(v.to_bits()),
        CombinedValue::Histogram(h) => histogram_out(&h),
    }
}

// ---- Stored rows back to the library's --------------------------------------------

fn library_sample(s: RollupFloatSample) -> Sample {
    Sample {
        ts_ns: s.ts_ns,
        value: s.value,
    }
}

fn library_float_row(row: &RollupFloatRow) -> FloatHourRow {
    FloatHourRow {
        sample_count: row.sample_count,
        min: row.min,
        max: row.max,
        first: library_sample(row.first),
        last: library_sample(row.last),
        second_last: row.second_last.map(library_sample),
        resets: row.resets,
        changes: row.changes,
        reset_correction: row.reset_correction,
    }
}

fn library_histogram(h: &RollupHistogram) -> FloatHistogram {
    let spans = |spans: &[HistogramSpan]| {
        let span = |s: &HistogramSpan| Span {
            offset: s.offset,
            length: s.length,
        };
        spans.iter().map(span).collect()
    };
    FloatHistogram {
        counter_reset_hint: match h.counter_reset_hint {
            ResetHint::Unknown => ravel_promql::ResetHint::Unknown,
            ResetHint::Yes => ravel_promql::ResetHint::Yes,
            ResetHint::No => ravel_promql::ResetHint::No,
            ResetHint::Gauge => ravel_promql::ResetHint::Gauge,
        },
        scale: h.scale,
        zero_threshold: h.zero_threshold,
        zero_count: h.zero_count,
        count: h.count,
        sum: h.sum,
        positive_spans: spans(&h.positive_spans),
        negative_spans: spans(&h.negative_spans),
        positive_buckets: h.positive_buckets.clone(),
        negative_buckets: h.negative_buckets.clone(),
        custom_values: h.custom_values.clone(),
    }
}

fn library_histogram_row(row: &RollupHistogramRow) -> HistogramHourRow {
    let sample = |s: &RollupHistogramSample| ravel_promql::HistogramSample {
        ts_ns: s.ts_ns,
        value: library_histogram(&s.value),
    };
    HistogramHourRow {
        sample_count: row.sample_count,
        family: match &row.family {
            RollupSchemaFamily::Exponential => SchemaFamily::Exponential,
            RollupSchemaFamily::Custom(bounds) => SchemaFamily::Custom(bounds.clone()),
            RollupSchemaFamily::MixedFamily => SchemaFamily::Mixed,
        },
        min_scale: row.min_scale,
        first: sample(&row.first),
        last: sample(&row.last),
        second_last: row.second_last.as_ref().map(sample),
        resets: row.resets,
        changes: row.changes,
        reset_correction: row.reset_correction.as_ref().map(library_histogram),
    }
}

/// The labels stored for every series of the built day, by series id. A selector
/// is matched against these alone.
fn decoded_labels(built: &BuiltRollupDay) -> BTreeMap<SeriesId, LabelSet> {
    let mut stored = BTreeMap::new();
    for part in &built.parts {
        for series in decode_rollup_part(&part.bytes).expect("decode").series {
            stored.insert(series.series.series_id, series.series.labels);
        }
    }
    stored
}

/// The rows of every series of the built day, read back from the parts' bytes.
fn decoded_rows(built: &BuiltRollupDay) -> BTreeMap<SeriesId, RollupHourRows> {
    let mut rows = BTreeMap::new();
    let mut previous = None;
    for part in &built.parts {
        for series in decode_rollup_part(&part.bytes).expect("decode").series {
            let id = series.series.series_id;
            assert!(previous < Some(id), "ascending across the parts");
            previous = Some(id);
            rows.insert(id, series.hours);
        }
    }
    rows
}

// ---- One window from rows and raw samples --------------------------------------------

/// What one hour of a window is answered from.
enum Hour {
    Floats(FloatHourRow),
    Histograms(Box<HistogramHourRow>),
    RawFloats(Vec<Sample>),
    RawHistograms(Vec<ravel_promql::HistogramSample>),
}

/// One series' rows by the hour since the epoch.
type RowsByHour = BTreeMap<i64, RollupHourRow>;

/// The rows of every series of the built days, by series and hour.
fn rows_of_days(days: &[&BuiltRollupDay]) -> BTreeMap<SeriesId, RowsByHour> {
    let mut rows = BTreeMap::<SeriesId, RowsByHour>::new();
    for built in days {
        let first = i64::from(built.day.day) * 24;
        for (id, hours) in decoded_rows(built) {
            let hours = (first..).zip(hours);
            let hours = hours.filter_map(|(hour, row)| Some((hour, row?)));
            rows.entry(id).or_default().extend(hours);
        }
    }
    rows
}

/// The hours of `w`: a stored row for each hour the window holds whole and
/// `raw_hours` does not name, and the served samples of `points` inside the
/// window for the others.
fn window_hours(
    rows: Option<&RowsByHour>,
    raw_hours: &[i64],
    points: &[Point],
    w: RangeWindow,
) -> Vec<Hour> {
    let mut hours = Vec::new();
    for hour in hour_of(w.start_ns + 1)..=hour_of(w.end_ns) {
        let whole = w.start_ns <= hour * HOUR_NS && (hour + 1) * HOUR_NS <= w.end_ns;
        if whole && !raw_hours.contains(&hour) {
            match rows.and_then(|rows| rows.get(&hour)) {
                None => {}
                Some(RollupHourRow::Float(row)) => hours.push(Hour::Floats(library_float_row(row))),
                Some(RollupHourRow::Histogram(row)) => {
                    hours.push(Hour::Histograms(Box::new(library_histogram_row(row))));
                }
                Some(RollupHourRow::MixedKinds) => panic!("a mixed hour is read raw"),
            }
            continue;
        }
        let inside =
            |p: &&Point| p.ts_ns > w.start_ns && p.ts_ns <= w.end_ns && hour_of(p.ts_ns) == hour;
        let (mut floats, mut histograms) = (Vec::new(), Vec::new());
        for point in points.iter().filter(inside) {
            let ts_ns = point.ts_ns;
            match &point.value {
                Val::Float(value) => floats.push(Sample {
                    ts_ns,
                    value: *value,
                }),
                Val::Hist(value) => histograms.push(ravel_promql::HistogramSample {
                    ts_ns,
                    value: histogram_value_to_float(value),
                }),
            }
        }
        hours.push(Hour::RawFloats(floats));
        hours.push(Hour::RawHistograms(histograms));
    }
    hours
}

fn combine_floats(
    row: FloatRow,
    hours: &[Hour],
    w: RangeWindow,
) -> Result<Option<Out>, CombineRefusal> {
    let segments: Vec<FloatSegment> = hours
        .iter()
        .filter_map(|hour| match hour {
            Hour::Floats(row) => Some(FloatSegment::Row(row)),
            Hour::RawFloats(raw) => Some(FloatSegment::Raw(raw)),
            Hour::Histograms(_) | Hour::RawHistograms(_) => None,
        })
        .collect();
    Ok(combine_float(row, &segments, w)?.map(|v| Out::Float(v.to_bits())))
}

fn combine_histograms(
    form: HistogramForm,
    hours: &[Hour],
    w: RangeWindow,
) -> Result<Option<Out>, CombineRefusal> {
    let segments: Vec<HistogramSegment> = hours
        .iter()
        .filter_map(|hour| match hour {
            Hour::Histograms(row) => Some(HistogramSegment::Row(row)),
            Hour::RawHistograms(raw) => Some(HistogramSegment::Raw(raw)),
            Hour::Floats(_) | Hour::RawFloats(_) => None,
        })
        .collect();
    Ok(combine_histogram(form, &segments, w)?.map(combined_out))
}

fn served(verdict: RollupVerdict) -> bool {
    matches!(
        verdict,
        RollupVerdict::Served | RollupVerdict::ServedUnderCondition
    )
}

/// What [`compare_every_served_row`] compared.
#[derive(Debug, Default, PartialEq)]
struct Compared {
    /// Windows answered, with a value and without.
    values: usize,
    empty: usize,
    /// Windows the matrix's condition sends to raw samples.
    refused: usize,
}

/// What the windows over [`matrix_fixtures`] compare.
const MATRIX_COMPARED: Compared = Compared {
    values: 1530,
    empty: 344,
    refused: 43,
};

/// [`compare_windows`] over [`WINDOWS`] of one built day, with no raw hour.
async fn compare_every_served_row(
    world: &World,
    built: &BuiltRollupDay,
    points: &[Point],
) -> Compared {
    compare_windows(world, &[built], points, 0, &[]).await
}

/// Compares every served row of the matrix over every window of [`WINDOWS`],
/// `shift_ns` later, with the engine's answer, for every series of `points`,
/// the samples a query serves. `raw_hours` are read raw.
async fn compare_windows(
    world: &World,
    days: &[&BuiltRollupDay],
    points: &[Point],
    shift_ns: i64,
    raw_hours: &[i64],
) -> Compared {
    let rows = rows_of_days(days);
    let engine = world.engine();
    let mut series = BTreeMap::<(&str, &str), Vec<Point>>::new();
    for point in points {
        let key = (point.metric, point.fixture);
        series.entry(key).or_default().push(point.clone());
    }
    for points in series.values_mut() {
        points.sort_by_key(|p| p.ts_ns);
    }
    let ingested: BTreeMap<SeriesId, LabelSet> = series
        .keys()
        .map(|(metric, fixture)| {
            let id = series_id(&world.tenant, metric, fixture);
            (id, labels(metric, fixture))
        })
        .collect();
    let stored: BTreeMap<_, _> = days.iter().flat_map(|day| decoded_labels(day)).collect();
    assert_eq!(stored.len(), rows.len());
    for (id, stored) in &stored {
        assert_eq!(Some(stored), ingested.get(id), "the labels a query matches");
    }
    let float_rows = FloatRow::ALL
        .into_iter()
        .filter(|row| served(row.verdict()));
    let forms = HISTOGRAM_FORMS
        .iter()
        .filter(|(_, verdict)| served(*verdict));
    let float_rows: Vec<_> = float_rows.collect();
    let forms: Vec<_> = forms.map(|(form, _)| *form).collect();
    assert_eq!((float_rows.len(), forms.len()), (13, 12));

    let mut compared = Compared::default();
    let mut check =
        |name: String, combined: Result<Option<Out>, _>, expected: Option<&Out>| match combined {
            Ok(value) => {
                assert_eq!(value.as_ref(), expected, "{name}");
                match value {
                    Some(_) => compared.values += 1,
                    None => compared.empty += 1,
                }
            }
            Err(CombineRefusal::ConditionFailed) => compared.refused += 1,
            Err(other) => panic!("{name}: {other}"),
        };
    for (eval_min, range_min) in WINDOWS {
        let mut w = window(eval_min, range_min);
        for at in [&mut w.start_ns, &mut w.end_ns, &mut w.eval_ts_ns] {
            *at += shift_ns;
        }
        let hours: BTreeMap<_, _> = series
            .iter()
            .map(|(key, points)| {
                let id = series_id(&world.tenant, key.0, key.1);
                (*key, window_hours(rows.get(&id), raw_hours, points, w))
            })
            .collect();
        let of_metric = |metric: &'static str| hours.iter().filter(move |(key, _)| key.0 == metric);
        for &row in &float_rows {
            let function = row.function();
            let query = format!("{function}(m[{range_min}m])");
            let all = world.query(&engine, &query, w.end_ns).await;
            for ((_, fixture), hours) in of_metric("m") {
                let name = format!("{function} {fixture} {eval_min}m {range_min}m");
                let one = format!("{function}(m{{fixture=\"{fixture}\"}}[{range_min}m])");
                let expected = if row == FloatRow::AbsentOverTime {
                    let one = world.query(&engine, &one, w.end_ns).await;
                    one.get(*fixture).cloned()
                } else {
                    all.get(*fixture).cloned()
                };
                check(name, combine_floats(row, hours, w), expected.as_ref());
            }
        }
        for &form in &forms {
            let query = |selector: String| {
                let range = format!("{selector}[{range_min}m]");
                match form.table_name() {
                    nested if nested.contains("h[w]") => nested.replace("h[w]", &range),
                    function => format!("{function}({range})"),
                }
            };
            let all = world
                .query(&engine, &query("h".to_string()), w.end_ns)
                .await;
            for ((_, fixture), hours) in of_metric("h") {
                let name = format!("{} {fixture} {eval_min}m {range_min}m", form.table_name());
                let expected = if form == HistogramForm::AbsentOverTime {
                    let one = query(format!("h{{fixture=\"{fixture}\"}}"));
                    let one = world.query(&engine, &one, w.end_ns).await;
                    one.get(*fixture).cloned()
                } else {
                    all.get(*fixture).cloned()
                };
                check(name, combine_histograms(form, hours, w), expected.as_ref());
            }
        }
    }
    compared
}

fn levels(parts: &[(SnapshotPartRef, Vec<SnapshotEntry>)]) -> Vec<u32> {
    let entries = parts.iter().flat_map(|(_, entries)| entries);
    let mut levels: Vec<u32> = entries.map(|entry| entry.level).collect();
    levels.sort_unstable();
    levels
}

// ---- Tests ----------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq)]
enum Layout {
    /// Four flushes of one ingest hour.
    L0,
    /// The four compacted.
    L1,
    /// Three compacted, the third write in the next ingest hour.
    L1AndLateL0,
    /// The four compacted, then rewritten for an erasure request.
    Rewritten,
}

/// Every served row of the matrix over every window, for each layout the
/// objects of a day can have.
async fn matrix_answers_as_raw(layout: Layout) {
    let mut world = World::new();
    let mut points = matrix_fixtures();
    let erased = [(10, 6.0), (20, 9.0), (60, 7.0), (61, 8.0), (130, 6.5)];
    points.extend(floats("erased", &erased));
    let writes = writes_of(&points);
    for (i, write) in writes.iter().enumerate() {
        let late = layout == Layout::L1AndLateL0 && i == 2;
        let ingest_ns = INGEST_NS + if late { HOUR_NS } else { 0 };
        world
            .write(ingest_ns + 60 * SEC_NS * (i as i64 + 1), write)
            .await;
    }
    if layout != Layout::L0 {
        world.compact(INGEST_NS).await;
    }
    if layout == Layout::Rewritten {
        // The second and third samples: the end is exclusive.
        let (start_ns, end_ns) = (BASE_NS + 15 * MIN_NS, BASE_NS + 60 * MIN_NS + 1);
        world.erase(INGEST_NS, "erased", start_ns, end_ns).await;
        let is_erased = |p: &Point| p.fixture == "erased" && (start_ns..end_ns).contains(&p.ts_ns);
        let before = points.len();
        points.retain(|p| !is_erased(p));
        assert_eq!(before - points.len(), 2);
    }
    let parts = world.fold().await;
    let expected_levels: &[u32] = match layout {
        Layout::L0 => &[0, 0, 0, 0],
        // A series of two kinds is in two parts.
        Layout::L1 | Layout::Rewritten => &[1, 1],
        Layout::L1AndLateL0 => &[0, 1, 1],
    };
    assert_eq!(levels(&parts), expected_levels, "{layout:?}");
    let built = world.build(&parts).await;
    assert!(built.parts.len() > 1, "cut into parts");
    assert_eq!(built.cost.gets, expected_levels.len() as u64);
    let compared = compare_every_served_row(&world, &built, &points).await;
    // The erased samples leave five windows of their series without a value.
    let (values, empty) = match layout {
        Layout::Rewritten => (1601, 390),
        Layout::L0 | Layout::L1 | Layout::L1AndLateL0 => (1606, 385),
    };
    let expected = Compared {
        values,
        empty,
        refused: 43,
    };
    assert_eq!(compared, expected, "{layout:?}");
}

#[tokio::test(start_paused = true)]
async fn a_built_day_answers_as_raw_for_every_served_row() {
    matrix_answers_as_raw(Layout::L0).await;
}

#[tokio::test(start_paused = true)]
async fn a_built_day_answers_as_raw_for_every_served_row_after_compaction() {
    matrix_answers_as_raw(Layout::L1).await;
}

#[tokio::test(start_paused = true)]
async fn a_built_day_answers_as_raw_for_every_served_row_with_a_late_flush() {
    matrix_answers_as_raw(Layout::L1AndLateL0).await;
}

#[tokio::test(start_paused = true)]
async fn a_built_day_answers_as_raw_for_every_served_row_after_an_erasure_rewrite() {
    matrix_answers_as_raw(Layout::Rewritten).await;
}

/// Writes `points` as [`writes_of`] splits them, in the hour after the last
/// one's, and folds.
async fn write_and_fold(
    world: &mut World,
    points: &[Point],
) -> Vec<(SnapshotPartRef, Vec<SnapshotEntry>)> {
    let last = points.iter().map(|p| p.ts_ns).max().expect("a point");
    let ingest_ns = (hour_of(last) + 1) * HOUR_NS;
    for (i, write) in writes_of(points).iter().enumerate() {
        let arrival_ns = ingest_ns + 60 * SEC_NS * (i as i64 + 1);
        world.write(arrival_ns, write).await;
    }
    world.fold().await
}

/// The fixtures' second hour ends at midnight, so the windows of three hours
/// take two rows from one day and one from the next.
#[tokio::test(start_paused = true)]
async fn a_window_across_two_built_days_answers_as_raw() {
    let shift_ns = DAY_NS + 22 * HOUR_NS - BASE_NS;
    let mut points = matrix_fixtures();
    points.iter_mut().for_each(|p| p.ts_ns += shift_ns);
    let mut world = World::new();
    let parts = write_and_fold(&mut world, &points).await;
    let first = world.build_day(DAY, &parts).await;
    let second = world.build_day(DAY + 1, &parts).await;
    let hours = |built: &BuiltRollupDay| -> BTreeSet<i64> {
        let rows = rows_of_days(&[built]);
        rows.values().flat_map(BTreeMap::keys).copied().collect()
    };
    let midnight = i64::from(DAY + 1) * 24;
    assert_eq!(hours(&first), [midnight - 2, midnight - 1].into());
    assert_eq!(hours(&second), [midnight].into());

    let compared = compare_windows(&world, &[&first, &second], &points, shift_ns, &[]).await;
    assert_eq!(compared, MATRIX_COMPARED);
}

/// A query reads an hour raw whose digest is stale, between two hours it
/// reads from rows.
#[tokio::test(start_paused = true)]
async fn a_raw_hour_between_two_rollup_hours_answers_as_raw() {
    let points = matrix_fixtures();
    let mut world = World::new();
    let parts = write_and_fold(&mut world, &points).await;
    let built = world.build(&parts).await;
    let middle = hour_of(BASE_NS + 1) + 1;
    let three = window_hours(None, &[middle], &points, window(180, 180));
    assert!(matches!(
        three[..],
        [Hour::RawFloats(_), Hour::RawHistograms(_)]
    ));
    let compared = compare_windows(&world, &[&built], &points, 0, &[middle]).await;
    // Ten windows that the stored middle hour refuses are answered.
    let expected = Compared {
        values: 1540,
        empty: 344,
        refused: 33,
    };
    assert_eq!(compared, expected);
}

#[tokio::test(start_paused = true)]
async fn a_day_with_sources_in_two_shards_answers_as_raw() {
    let points = matrix_fixtures();
    let mut world = World::with_shards(2);
    let parts = write_and_fold(&mut world, &points).await;
    let entries = parts.iter().flat_map(|(_, entries)| entries);
    let shards: BTreeSet<u32> = entries.map(|entry| entry.shard).collect();
    assert_eq!(shards, [0, 1].into());
    let built = world.build(&parts).await;
    let compared = compare_every_served_row(&world, &built, &points).await;
    assert_eq!(compared, MATRIX_COMPARED);
}

/// Buckets on both sides of zero and in the zero bucket, with and without a
/// reset and a sum.
#[tokio::test(start_paused = true)]
async fn histograms_with_negative_buckets_and_with_no_sum_answer_as_raw() {
    let negative = |scale: i32, v: f64| HistogramValue {
        zero_threshold: 0.001,
        negative_spans: vec![
            HistogramSpan {
                offset: -1,
                length: 1,
            },
            HistogramSpan {
                offset: 2,
                length: 1,
            },
        ],
        counts: HistogramCounts::Float {
            zero_count: v / 4.0,
            count: v * 3.25,
            positive: vec![v, v / 2.0],
            negative: vec![v / 2.0, v],
        },
        ..hist(scale, 1, &[v, v / 2.0], -1.5 * v)
    };
    let no_sum = |value: HistogramValue| HistogramValue { sum: None, ..value };
    let at = |make: &dyn Fn(usize, f64) -> HistogramValue| -> Vec<(i64, HistogramValue)> {
        let samples = TWO_RESETS.iter().enumerate();
        let samples = samples.map(|(i, &(minute, v))| (minute, make(i, v)));
        samples
            .chain([(150, make(8, 3.1)), (175, make(9, 0.4))])
            .collect()
    };
    let points = [
        hists("negative", at(&|_, v| negative(1, v)), &[]),
        hists(
            "negative_scale_change",
            at(&|i, v| negative(1 - (i as i32 / 4), v)),
            &[],
        ),
        hists("no_sum", at(&|_, v| no_sum(negative(1, v))), &[]),
        hists(
            "no_sum_sometimes",
            at(&|i, v| match i % 3 {
                1 => no_sum(negative(1, v)),
                _ => negative(1, v),
            }),
            &[],
        ),
        hists(
            "no_sum_custom",
            at(&|_, v| no_sum(custom(&BOUNDS, &[v, v / 2.0], 0.0))),
            &[],
        ),
    ]
    .concat();
    let mut world = World::new();
    let parts = write_and_fold(&mut world, &points).await;
    let built = world.build(&parts).await;
    let rows = decoded_rows(&built);
    let first = |fixture| match &rows[&series_id(&world.tenant, "h", fixture)][5] {
        Some(RollupHourRow::Histogram(row)) => row.first.value.clone(),
        other => panic!("{other:?}"),
    };
    assert_eq!(first("negative").negative_buckets.len(), 2);
    assert!(first("no_sum").sum.is_nan());
    let compared = compare_every_served_row(&world, &built, &points).await;
    let expected = Compared {
        values: 420,
        empty: 75,
        refused: 45,
    };
    assert_eq!(compared, expected);
}

/// The engine's answers for `m{fixture="a"}` over the hour of the day that ends
/// `end_ns`, and the built row's.
async fn hour_answers(
    world: &World,
    built: &BuiltRollupDay,
    day: u32,
    end_ns: i64,
) -> [Vec<Option<Out>>; 2] {
    let engine = world.engine();
    let w = RangeWindow {
        start_ns: end_ns - HOUR_NS,
        end_ns,
        range_ns: HOUR_NS,
        eval_ts_ns: end_ns,
    };
    let rows = decoded_rows(built);
    let hour = (hour_of(end_ns) - i64::from(day) * 24) as usize;
    let row = rows
        .get(&series_id(&world.tenant, "m", "a"))
        .and_then(|rows| rows[hour].clone());
    let hours = match &row {
        Some(RollupHourRow::Float(row)) => vec![Hour::Floats(library_float_row(row))],
        None => Vec::new(),
        other => panic!("not a float row: {other:?}"),
    };
    let (mut raw, mut stored) = (Vec::new(), Vec::new());
    for row in [
        FloatRow::CountOverTime,
        FloatRow::MinOverTime,
        FloatRow::MaxOverTime,
        FloatRow::LastOverTime,
        FloatRow::Changes,
        FloatRow::Delta,
    ] {
        let query = format!("{}(m{{fixture=\"a\"}}[60m])", row.function());
        raw.push(world.query(&engine, &query, end_ns).await.remove("a"));
        stored.push(combine_floats(row, &hours, w).expect("combines"));
    }
    [raw, stored]
}

/// Write 1 arrives at 100 s and flushes at 110 s; write 2 arrives at 105 s and
/// flushes at 106 s. The commit records say write 1 is the later one, the
/// objects' own run entries say write 2.
#[tokio::test(start_paused = true)]
async fn two_l0_objects_whose_clocks_disagree_pick_the_query_s_winner() {
    let mut world = World::new();
    let ts_ns = BASE_NS + 10 * MIN_NS;
    let at = |seconds: i64| INGEST_NS + seconds * SEC_NS;
    let first = [float("m", "a", ts_ns, 1.0), float("m", "a", ts_ns + 1, 5.0)];
    world
        .write_after(at(100), Duration::from_secs(10), &first)
        .await;
    let second = [float("m", "a", ts_ns, 2.0)];
    world
        .write_after(at(105), Duration::from_secs(1), &second)
        .await;

    let parts = world.fold().await;
    let mut clocks: Vec<(i64, i64)> = world
        .objects(&parts)
        .await
        .iter()
        .map(|(entry, series)| {
            assert_eq!(entry.level, 0);
            (series[0].runs[0].created_unix_ns, entry.created_unix_ns)
        })
        .collect();
    clocks.sort_unstable();
    assert_eq!(clocks[0].0, at(100));
    assert_eq!(clocks[1].0, at(105));
    assert!(clocks[0].1 > clocks[1].1, "the clocks disagree: {clocks:?}");

    let built = world.build(&parts).await;
    let [raw, stored] = hour_answers(&world, &built, DAY, BASE_NS + HOUR_NS).await;
    assert_eq!(stored, raw);
    let min = Out::Float(1.0f64.to_bits());
    assert_eq!(raw[1], Some(min), "the commit record's clock decides");
}

/// The compactor merges three writes of one series into a run with a column.
/// A late L0 object between them in write order beats some of the run's
/// samples and loses to others, which no run-wide key can say.
#[tokio::test(start_paused = true)]
async fn a_compacted_run_with_a_provenance_column_keeps_its_own_priorities() {
    let mut world = World::new();
    let ts = |n: i64| BASE_NS + n * MIN_NS;
    let sample = |n: i64, value: f64| float("m", "a", ts(n), value);
    let at = |seconds: i64| INGEST_NS + seconds * SEC_NS;
    world
        .write(at(100), &[sample(1, 10.0), sample(4, 11.0)])
        .await;
    world.write(at(300), &[sample(2, 30.0)]).await;
    world.compact(INGEST_NS).await;
    // Written between the two, and into the same ingest hour, where the
    // compaction above did not see it.
    let late = [sample(1, 20.0), sample(2, 21.0), sample(4, 22.0)];
    world.write(at(200), &late).await;

    let parts = world.fold().await;
    let objects = world.objects(&parts).await;
    let compacted = objects.iter().find(|(entry, _)| entry.level == 1);
    let columns = &compacted.expect("a part").1[0].per_sample_provenance;
    assert!(columns.iter().any(Option::is_some), "the run has a column");
    assert_eq!(levels(&parts), [0, 1]);

    let built = world.build(&parts).await;
    let [raw, stored] = hour_answers(&world, &built, DAY, BASE_NS + HOUR_NS).await;
    assert_eq!(stored, raw);
    let floats = |values: [f64; 4]| values.map(|v| Some(Out::Float(v.to_bits())));
    // count, min, max, last over 20, 30, 22.
    assert_eq!(raw[..4], floats([3.0, 20.0, 30.0, 22.0]));
}

#[tokio::test(start_paused = true)]
async fn a_sample_at_midnight_belongs_to_the_day_before() {
    let mut world = World::new();
    let midnight = DAY_NS + 24 * HOUR_NS;
    let points = [
        float("m", "a", midnight - 30 * MIN_NS, 1.0),
        float("m", "a", midnight, 2.0),
        float("m", "a", midnight + 1, 4.0),
        float("m", "a", midnight + 30 * MIN_NS, 8.0),
    ];
    world.write(midnight + 40 * MIN_NS, &points).await;
    let parts = world.fold().await;
    for (day, end_ns, values) in [
        (DAY, midnight, [2.0, 1.0, 2.0, 2.0]),
        (DAY + 1, midnight + HOUR_NS, [2.0, 4.0, 8.0, 8.0]),
    ] {
        let built = world.build_day(day, &parts).await;
        let [raw, stored] = hour_answers(&world, &built, day, end_ns).await;
        assert_eq!(stored, raw, "day {day}");
        let expected = values.map(|v: f64| Some(Out::Float(v.to_bits())));
        assert_eq!(raw[..4], expected, "day {day}");
        assert_eq!(built.cost.float_rows, 1);
        assert_eq!(built.cost.samples_decoded, 4);
    }
}

#[tokio::test(start_paused = true)]
async fn a_marker_that_wins_its_timestamp_removes_the_sample_from_the_row() {
    let mut world = World::new();
    let ts = |n: i64| BASE_NS + n * MIN_NS;
    let older = [
        float("m", "a", ts(1), 5.0),
        float("m", "a", ts(2), 100.0),
        float("m", "a", ts(3), stale()),
        // An hour whose one sample a marker removes.
        float("m", "a", ts(70), 9.0),
    ];
    let newer = [
        float("m", "a", ts(2), stale()),
        float("m", "a", ts(3), 7.0),
        float("m", "a", ts(70), stale()),
    ];
    world.write(INGEST_NS + 100 * SEC_NS, &older).await;
    world.write(INGEST_NS + 200 * SEC_NS, &newer).await;
    let parts = world.fold().await;
    let built = world.build(&parts).await;
    let [raw, stored] = hour_answers(&world, &built, DAY, BASE_NS + HOUR_NS).await;
    assert_eq!(stored, raw);
    let expected = [2.0, 5.0, 7.0, 7.0].map(|v: f64| Some(Out::Float(v.to_bits())));
    assert_eq!(raw[..4], expected);
    let [raw, stored] = hour_answers(&world, &built, DAY, BASE_NS + 2 * HOUR_NS).await;
    assert_eq!(stored, raw);
    assert!(raw.iter().all(Option::is_none), "{raw:?}");
    assert_eq!(built.cost.float_rows, 1);
}

#[tokio::test(start_paused = true)]
async fn a_series_that_changes_kind_between_hours() {
    let mut world = World::new();
    let hist_at = |fixture, minute: i64, count: f64| Point {
        metric: "k",
        fixture,
        ts_ns: BASE_NS + minute * MIN_NS,
        value: Val::Hist(hist(0, 1, &[count], count)),
    };
    let float_at = |fixture, minute: i64, v| float("k", fixture, BASE_NS + minute * MIN_NS, v);
    let floats = [
        float_at("between", 10, 1.0),
        float_at("between", 60, 3.0),
        float_at("within", 10, 1.0),
        float_at("within", 70, 2.0),
        // Beside a histogram, a marker is no float sample.
        float_at("marker", 20, stale()),
    ];
    let histograms = [
        hist_at("between", 61, 4.0),
        hist_at("between", 90, 6.0),
        hist_at("within", 80, 5.0),
        hist_at("marker", 10, 2.0),
    ];
    // One object holds one kind of a series, so the kinds come in two writes.
    world.write(INGEST_NS + 100 * SEC_NS, &floats).await;
    world.write(INGEST_NS + 200 * SEC_NS, &histograms).await;
    for compacted in [false, true] {
        if compacted {
            world.compact(INGEST_NS).await;
        }
        let parts = world.fold().await;
        let built = world.build(&parts).await;
        let rows = rows_of_days(&[&built]);
        let hours = |fixture| &rows[&series_id(&world.tenant, "k", fixture)];
        let cost = built.cost;
        let counted = (
            cost.series,
            cost.float_rows,
            cost.histogram_rows,
            cost.mixed_rows,
        );
        assert_eq!(counted, (3, 2, 2, 1), "compacted: {compacted}");
        let mixed = &hours("within")[&(i64::from(DAY) * 24 + 6)];
        assert_eq!(*mixed, RollupHourRow::MixedKinds);

        let engine = world.engine();
        for (fixture, hour) in [("between", 5), ("between", 6), ("within", 5), ("marker", 5)] {
            let end_ns = DAY_NS + (hour + 1) * HOUR_NS;
            let w = RangeWindow {
                start_ns: end_ns - HOUR_NS,
                end_ns,
                range_ns: HOUR_NS,
                eval_ts_ns: end_ns,
            };
            let hours = window_hours(Some(hours(fixture)), &[], &[], w);
            let mut combined = Vec::new();
            let functions = ["count_over_time", "last_over_time", "changes", "delta"];
            for (function, row, form) in [
                (
                    functions[0],
                    FloatRow::CountOverTime,
                    HistogramForm::CountOverTime,
                ),
                (
                    functions[1],
                    FloatRow::LastOverTime,
                    HistogramForm::LastOverTime,
                ),
                (functions[2], FloatRow::Changes, HistogramForm::Changes),
                (functions[3], FloatRow::Delta, HistogramForm::Delta),
            ] {
                let value = match &hours[..] {
                    [Hour::Floats(_)] => combine_floats(row, &hours, w),
                    [Hour::Histograms(_)] => combine_histograms(form, &hours, w),
                    _ => panic!("{fixture} has one row in hour {hour}"),
                };
                let query = format!("{function}(k{{fixture=\"{fixture}\"}}[60m])");
                let raw = world.query(&engine, &query, end_ns).await.remove(fixture);
                assert_eq!(value, Ok(raw.clone()), "{query} at hour {hour}");
                combined.push(raw);
            }
            assert!(
                combined[0].is_some(),
                "{fixture} has a value in hour {hour}"
            );
        }
    }
}

/// The digests are those of the content hashes of the objects a query of the
/// day reads, and the manifest entry passes the check the fold runs on it.
#[tokio::test(start_paused = true)]
async fn the_day_s_digests_are_those_of_the_sources_it_read() {
    let mut world = World::new();
    let write = |hours: [i64; 2]| hours.map(|h| float("m", "a", DAY_NS + h * HOUR_NS + 1, 1.0));
    let ingest_ns = DAY_NS + 26 * HOUR_NS;
    world.write(ingest_ns, &write([4, 6])).await;
    world.write(ingest_ns + HOUR_NS, &write([5, 23])).await;
    // Of the next day only.
    world.write(ingest_ns, &write([24, 25])).await;
    let parts = world.fold().await;
    let built = world.build(&parts).await;
    assert_eq!(built.cost.gets, 2);

    let mut hashes: Vec<(i64, [u8; 32])> = parts
        .iter()
        .flat_map(|(_, entries)| entries)
        .map(|e| {
            (
                e.min_event_ts_ns,
                e.content_hash[..].try_into().expect("32 bytes"),
            )
        })
        .collect();
    hashes.sort_unstable();
    let [(_, early), (_, late), _] = hashes[..] else {
        panic!("three entries");
    };
    let mut both = [early, late];
    both.sort_unstable();
    for (hour, digest) in built.day.coverage_digests.iter().enumerate() {
        let sources: &[[u8; 32]] = match hour {
            4 => &[early],
            5 | 6 => &both,
            7..24 => &[late],
            _ => &[],
        };
        assert_eq!(
            Some(*digest),
            rollup_coverage_digest(sources),
            "hour {hour}"
        );
    }
    let hour = (ingest_ns / HOUR_NS) as u32;
    let ingest_hours = (built.day.min_ingest_hour, built.day.max_ingest_hour);
    assert_eq!(ingest_hours, (hour, hour + 1));

    let given = || parts.iter().map(|(part, entries)| (part, &entries[..]));
    let stale = ravel_catalog::stale_rollup_hours(&built.day, given());
    assert_eq!(stale.expect("sources"), Vec::<usize>::new());
    let sources = rollup_day_sources(DAY, given()).expect("sources");
    for part in &built.parts {
        let part = decode_rollup_part(&part.bytes).expect("decode");
        assert_eq!(part.hour_sources, sources);
    }
}

#[tokio::test(start_paused = true)]
async fn building_twice_gives_the_same_bytes() {
    let mut world = World::new();
    let writes = writes_of(&matrix_fixtures());
    for (i, write) in writes.iter().enumerate() {
        world
            .write(INGEST_NS + 60 * SEC_NS * (i as i64 + 1), write)
            .await;
    }
    let mut parts = world.fold().await;
    let first = world.build(&parts).await;
    let second = world.build(&parts).await;
    parts.iter_mut().for_each(|(_, entries)| entries.reverse());
    let reversed = world.build(&parts).await;
    assert!(first.parts.len() > 1);
    for again in [second, reversed] {
        assert_eq!(again.parts, first.parts);
        assert_eq!(again.day, first.day);
        assert_eq!(again.cost, first.cost);
    }
}
