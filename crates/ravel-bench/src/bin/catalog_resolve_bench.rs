//! Catalog resolve benchmark (ADR-0020): measures `Catalog::resolve` cost
//! before and after a fold at 10^4-10^5 commit scale, and the segment-fetch
//! gate measurement (segment-fetch share of a selective query's total request
//! cost). Report-only: never changes ravel-catalog/ravel-query behavior, only
//! measures it.
//!
//! Flags for the resolve scenario's fold:
//! - `--record-get-delay-ms N` (default 0): the fold's own `Catalog` runs on a
//!   store that waits N ms on every GET of a commit, compaction or rewrite
//!   record key, and tracks how many such GETs are in flight and the peak.
//!   The before/after resolves are not delayed.
//! - `--assert-bands`: exit non-zero unless each fold figure
//!   (`fold_wall_ms`, `commit_record_gets`, `peak_record_gets_in_flight`)
//!   appears exactly once and sits in its band (`check_fold_bands`). The
//!   check runs over the same list the program prints, so it covers the
//!   printed figure set:
//!   - `commit_record_gets` equals the commits written (one GET per record);
//!   - with N > 0, `peak_record_gets_in_flight` equals
//!     `min(fold_bucket_concurrency, largest bucket's records)`; when reads
//!     can overlap, `fold_wall_ms` is under the midpoint of the serial time
//!     (sum over buckets of records x N) and the concurrent bound (sum over
//!     buckets of ceil(records / min(bound, records)) x N).
//! - Both flags are refused (exit 2) with `--scenario gate`, whose own fold is
//!   neither delayed nor measured; `resolve` and the default `all` accept them.
//! - `--assert-bands` is refused (exit 2) with a `--record-get-delay-ms`
//!   under 10, and when the layout gives fewer than 2 commits per bucket.
//!   Without a delay, or with one record per bucket, the peak and wall bands
//!   cannot tell a serial fold from a concurrent one; under 10 ms the fold's
//!   own work, which the wall band does not budget, can fail a correct fold.
//!   The zero-delay arm of `check_fold_bands` is reached by unit tests only.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use clap::{Parser, ValueEnum};
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::s3::S3Store;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, Pin, PinnedRead, PutOptions, PutOutcome, StoreError,
};
use ravel_query::{EngineConfig, QueryEngine};
use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput, WrittenSegment};
use ravel_types::{
    Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId, Signal, TenantHash, TenantId, TimeRange,
};
use uuid::Uuid;

const NS_PER_SEC: i64 = 1_000_000_000;
const NS_PER_HOUR: i64 = 3_600 * NS_PER_SEC;
// Default seal margins sum to 1h20m (max_flush_lifetime 1h + clock_skew_allowance
// 5m + fold_safety_margin 15m, crates/ravel-catalog/src/config.rs). 3h clears
// that margin regardless of hour quantization (matches the same padding used
// in crates/ravel-failure-tests/tests/folder_crash_matrix.rs and
// services/ravel-cli/tests/catalog.rs).
const SEAL_PADDING_NS: i64 = 3 * NS_PER_HOUR;
// Arbitrary base far enough from hour 0 that `hour - 1` arithmetic elsewhere
// in the workspace never underflows; the timeline is entirely synthetic
// (resolve/fold take `now_ns` as an explicit argument, never the system
// clock), so the actual value carries no meaning beyond being a fixed point.
const BASE_HOUR: u32 = 100_000;

fn hour_end_ns(hour: u32) -> i64 {
    (i64::from(hour) + 1) * NS_PER_HOUR
}

fn hour_start_ns(hour: u32) -> i64 {
    i64::from(hour) * NS_PER_HOUR
}

#[derive(Copy, Clone, Debug, ValueEnum)]
enum StoreKind {
    Memory,
    S3,
}

#[derive(Copy, Clone, Debug, ValueEnum)]
enum Scenario {
    All,
    Resolve,
    Gate,
}

#[derive(Parser, Debug)]
#[command(about = "Catalog resolve before/after fold benchmark")]
struct Args {
    #[arg(long, value_enum, default_value_t = StoreKind::Memory)]
    store: StoreKind,
    #[arg(long, value_enum, default_value_t = Scenario::All)]
    scenario: Scenario,
    /// Target total commit count for the resolve before/after scenario,
    /// spread evenly across `resolve_shards` x `resolve_hours` buckets.
    #[arg(long, default_value_t = 10_000)]
    resolve_commits: u64,
    #[arg(long, default_value_t = 4)]
    resolve_shards: u32,
    #[arg(long, default_value_t = 25)]
    resolve_hours: u32,
    /// Number of distinct single-series segments in the segment-fetch gate's one
    /// (shard, hour) bucket. The query matches exactly one of them, so
    /// selectivity is `1 / gate_segments`.
    #[arg(long, default_value_t = 200)]
    gate_segments: u32,
    /// Milliseconds the fold's store waits on every GET of a commit,
    /// compaction or rewrite record key. 0 adds no wait.
    #[arg(long, default_value_t = 0)]
    record_get_delay_ms: u64,
    /// Exit non-zero unless the fold's printed figures sit in their bands.
    #[arg(long)]
    assert_bands: bool,
}

/// Store requests are the metric that matters for this benchmark (wall time
/// on `MemoryStore` is dominated by scheduling noise, not real I/O); this
/// wrapper counts GET/LIST/PUT calls without changing behavior. Not the
/// same type as `ravel_bench::read_accounting::CountingBackend`: that one is
/// gated behind the `parquet-baseline` feature (pulls in `object_store`,
/// `arrow`, `parquet`) and implements a different, Parquet-reader-facing
/// trait. This benchmark stays out of that feature entirely.
#[derive(Default)]
struct Counters {
    get: AtomicU64,
    list: AtomicU64,
    put: AtomicU64,
}

impl Counters {
    fn snapshot(&self) -> (u64, u64, u64) {
        (
            self.get.load(Ordering::Relaxed),
            self.list.load(Ordering::Relaxed),
            self.put.load(Ordering::Relaxed),
        )
    }
}

struct CountingStore {
    inner: Arc<dyn ObjectStoreBackend>,
    counters: Arc<Counters>,
}

impl CountingStore {
    fn wrap(inner: Arc<dyn ObjectStoreBackend>) -> (Arc<dyn ObjectStoreBackend>, Arc<Counters>) {
        let counters = Arc::new(Counters::default());
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(CountingStore {
            inner,
            counters: Arc::clone(&counters),
        });
        (store, counters)
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for CountingStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.counters.put.fetch_add(1, Ordering::Relaxed);
        self.inner.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.counters.get.fetch_add(1, Ordering::Relaxed);
        self.inner.get(key, range).await
    }

    async fn get_pinned(
        &self,
        key: &str,
        range: GetRange,
        pin: &Pin,
    ) -> Result<PinnedRead, StoreError> {
        self.counters.get.fetch_add(1, Ordering::Relaxed);
        self.inner.get_pinned(key, range, pin).await
    }

    async fn get_with_pin(&self, key: &str, range: GetRange) -> Result<PinnedRead, StoreError> {
        self.counters.get.fetch_add(1, Ordering::Relaxed);
        self.inner.get_with_pin(key, range).await
    }

    async fn pin_of(&self, key: &str) -> Result<(ObjectMeta, Pin), StoreError> {
        self.inner.pin_of(key).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.inner.head(key).await
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.counters.list.fetch_add(1, Ordering::Relaxed);
        self.inner.list(prefix, page).await
    }

    async fn list_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        page: Option<PageToken>,
    ) -> Result<ListPage, StoreError> {
        self.counters.list.fetch_add(1, Ordering::Relaxed);
        self.inner.list_after(prefix, start_after, page).await
    }

    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.counters.list.fetch_add(1, Ordering::Relaxed);
        self.inner.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }

    fn capabilities(&self) -> Capabilities {
        // multipart: false to match the refusing default `put_multipart` this
        // double inherits.
        Capabilities {
            multipart: false,
            ..self.inner.capabilities()
        }
    }

    fn observed_store_time_ns(&self) -> Option<i64> {
        self.inner.observed_store_time_ns()
    }
}

/// Waits `delay` on every GET of a commit, compaction or rewrite record key
/// and tracks how many of those GETs are in flight and the peak.
struct RecordDelayStore {
    inner: Arc<dyn ObjectStoreBackend>,
    delay: Duration,
    in_flight: AtomicU64,
    peak: AtomicU64,
}

/// Decrements the in-flight count on drop, so a cancelled GET is released.
struct InFlight<'a>(&'a RecordDelayStore);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.in_flight.fetch_sub(1, Ordering::SeqCst);
    }
}

impl RecordDelayStore {
    fn wrap(
        inner: Arc<dyn ObjectStoreBackend>,
        delay: Duration,
    ) -> (Arc<dyn ObjectStoreBackend>, Arc<RecordDelayStore>) {
        let store = Arc::new(RecordDelayStore {
            inner,
            delay,
            in_flight: AtomicU64::new(0),
            peak: AtomicU64::new(0),
        });
        (Arc::clone(&store) as Arc<dyn ObjectStoreBackend>, store)
    }

    fn peak(&self) -> u64 {
        self.peak.load(Ordering::SeqCst)
    }

    async fn wait_if_record(&self, key: &str) {
        let is_record = matches!(
            keys::partition_bucket_entry(key),
            Ok(keys::BucketEntry::CommitRecord(_)
                | keys::BucketEntry::CompactionRecord(_)
                | keys::BucketEntry::RewriteRecord(_))
        );
        if !is_record {
            return;
        }
        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(now, Ordering::SeqCst);
        let _guard = InFlight(self);
        tokio::time::sleep(self.delay).await;
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for RecordDelayStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.wait_if_record(key).await;
        self.inner.get(key, range).await
    }

    async fn get_pinned(
        &self,
        key: &str,
        range: GetRange,
        pin: &Pin,
    ) -> Result<PinnedRead, StoreError> {
        self.wait_if_record(key).await;
        self.inner.get_pinned(key, range, pin).await
    }

    async fn get_with_pin(&self, key: &str, range: GetRange) -> Result<PinnedRead, StoreError> {
        self.wait_if_record(key).await;
        self.inner.get_with_pin(key, range).await
    }

    async fn pin_of(&self, key: &str) -> Result<(ObjectMeta, Pin), StoreError> {
        self.inner.pin_of(key).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.inner.head(key).await
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.inner.list(prefix, page).await
    }

    async fn list_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        page: Option<PageToken>,
    ) -> Result<ListPage, StoreError> {
        self.inner.list_after(prefix, start_after, page).await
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

    fn observed_store_time_ns(&self) -> Option<i64> {
        self.inner.observed_store_time_ns()
    }
}

const FIG_WALL: &str = "fold_wall_ms";
const FIG_GETS: &str = "commit_record_gets";
const FIG_PEAK: &str = "peak_record_gets_in_flight";

/// Records per (shard, hour) bucket of a resolve run: `shards x hours`
/// buckets of `commits_per_bucket` records each.
fn bucket_layout(shards: u32, hours: u32, commits_per_bucket: u64) -> Vec<u64> {
    vec![commits_per_bucket; shards as usize * hours as usize]
}

/// The peak the fold can reach: it holds at most `bound` record reads in
/// flight per bucket and never more than the bucket has records, so the
/// expected peak is `min(bound, largest bucket)`.
fn expected_peak(layout: &[u64], bound: u64) -> u64 {
    layout.iter().copied().max().unwrap_or(0).min(bound)
}

/// Serial fold time: `sum over buckets of records x delay_ms`.
fn serial_ms(layout: &[u64], delay_ms: u64) -> u64 {
    layout.iter().sum::<u64>().saturating_mul(delay_ms)
}

/// Concurrent fold time bound: `sum over buckets of
/// ceil(records / min(bound, records)) x delay_ms`.
fn concurrent_ms(layout: &[u64], delay_ms: u64, bound: u64) -> u64 {
    layout
        .iter()
        .filter(|&&r| r > 0)
        .map(|&r| r.div_ceil(r.min(bound).max(1)))
        .sum::<u64>()
        .saturating_mul(delay_ms)
}

fn figure_once(figures: &[(String, u64)], name: &str) -> Result<u64, String> {
    let mut found = figures.iter().filter(|(n, _)| n == name).map(|(_, v)| *v);
    match (found.next(), found.next()) {
        (Some(v), None) => Ok(v),
        (None, _) => Err(format!("figure {name} missing")),
        (Some(_), Some(_)) => Err(format!("figure {name} reported more than once")),
    }
}

/// Checks the fold's figure list (the same list the program prints): each of
/// the three present exactly once; `commit_record_gets` equals the records in
/// `layout`; with `delay_ms > 0`, the peak equals `expected_peak`, and when
/// the layout lets reads overlap (`concurrent_ms < serial_ms`) the wall is
/// under the midpoint of `concurrent_ms` and `serial_ms`.
fn check_fold_bands(
    figures: &[(String, u64)],
    layout: &[u64],
    delay_ms: u64,
    bound: u64,
) -> Result<(), String> {
    let wall = figure_once(figures, FIG_WALL)?;
    let gets = figure_once(figures, FIG_GETS)?;
    let peak = figure_once(figures, FIG_PEAK)?;
    let commits: u64 = layout.iter().sum();
    if gets != commits {
        return Err(format!("{FIG_GETS} {gets} != commits written {commits}"));
    }
    if delay_ms > 0 {
        let want_peak = expected_peak(layout, bound);
        if peak != want_peak {
            return Err(format!("{FIG_PEAK} {peak} != expected {want_peak}"));
        }
        let serial = serial_ms(layout, delay_ms);
        let concurrent = concurrent_ms(layout, delay_ms, bound);
        if concurrent < serial && wall.saturating_mul(2) >= serial.saturating_add(concurrent) {
            return Err(format!(
                "{FIG_WALL} {wall} not under midpoint of concurrent {concurrent} ms and serial {serial} ms"
            ));
        }
    }
    Ok(())
}

/// The smallest record-GET delay at which the wall band is checked. The band
/// budgets only the injected delay, so the fold's own work (bucket LISTs, the
/// merge, the snapshot PUTs) must be small beside it: at 1 ms a concurrent fold
/// of 200 records over 100 buckets measured 260 ms against a 150 ms midpoint,
/// and at 10 ms the same layout passed (1,164 ms against 1,500).
const MIN_BAND_DELAY_MS: u64 = 10;

/// The flags only the resolve scenario reads: refused with `--scenario gate`,
/// the one scenario that does not run it (`all` runs it). `--assert-bands` is
/// also refused without a delay, and when no bucket holds two records: in
/// either case a serial fold would pass the peak and wall bands.
fn refuse_resolve_only_flags(args: &Args) -> Result<(), String> {
    if matches!(args.scenario, Scenario::Gate) {
        if args.assert_bands {
            return Err("--assert-bands is ignored by --scenario gate".to_string());
        }
        if args.record_get_delay_ms != 0 {
            return Err("--record-get-delay-ms is ignored by --scenario gate".to_string());
        }
        return Ok(());
    }
    if args.assert_bands && args.record_get_delay_ms < MIN_BAND_DELAY_MS {
        return Err(format!(
            "--assert-bands needs --record-get-delay-ms of at least {MIN_BAND_DELAY_MS}"
        ));
    }
    let buckets = u64::from(args.resolve_shards) * u64::from(args.resolve_hours);
    let per_bucket = args.resolve_commits.div_ceil(buckets.max(1)).max(1);
    if args.assert_bands && per_bucket < 2 {
        return Err(format!(
            "--assert-bands needs at least 2 commits per bucket, this layout gives {per_bucket}"
        ));
    }
    Ok(())
}

/// Publishes one commit record with a small dummy payload, bypassing
/// `SegmentWriter` (no real RSEG encoding): the resolve before/after
/// scenario only exercises catalog listing/folding, never decode, so a
/// cheap payload keeps 10^5-scale populate wall time reasonable (matches
/// `services/ravel-cli/tests/catalog.rs`'s `publish_segment`, duplicated
/// here rather than imported since it is a test-only helper in a different
/// crate).
async fn publish_lightweight(
    store: &dyn ObjectStoreBackend,
    tenant_hash: TenantHash,
    shard: u32,
    ingest_hour_bucket: u32,
    created_unix_ns: i64,
) {
    let payload = format!("bench-{shard}-{ingest_hour_bucket}-{}", Uuid::new_v4()).into_bytes();
    let content_hash = *blake3::hash(&payload).as_bytes();
    let record = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Metrics,
        shard,
        writer_id: Uuid::new_v4(),
        writer_epoch: 1,
        writer_seq: 0,
        object_size: payload.len() as u64,
        content_hash,
        sample_count: 1,
        series_count: 1,
        min_event_ts_ns: created_unix_ns - 1_000,
        max_event_ts_ns: created_unix_ns,
        min_ingest_ts_ns: created_unix_ns - 1_000,
        max_ingest_ts_ns: created_unix_ns,
        // The payload above is a raw string, not an RSEG object: this helper
        // bypasses SegmentWriter and the resolve scenario never decodes it, so
        // the version routes nothing. Kept a literal (no writer constant fits)
        // rather than a real format version, which would falsely advertise
        // decodable bytes.
        segment_format_version: 1,
        created_unix_ns,
        ingest_hour_bucket,
    })
    .expect("valid record");
    let data_key = keys::reconstruct_data_key(&record).expect("data key");
    publish::put_data_object(store, &data_key, Bytes::from(payload))
        .await
        .expect("put data object");
    publish::publish(store, &record, &RetryPolicy::default())
        .await
        .expect("publish");
}

/// Writes a real RSEG segment with one series and publishes its commit
/// record, for the segment-fetch gate scenario: `QueryEngine::instant` must be
/// able to decode it, unlike the lightweight commits above. Duplicated from
/// `crates/ravel-failure-tests/tests/common/mod.rs::publish_segment`
/// (test-only helper, different crate, not importable).
#[allow(clippy::too_many_arguments)]
async fn publish_real_segment(
    store: &dyn ObjectStoreBackend,
    tenant_hash: TenantHash,
    shard: u32,
    ingest_hour_bucket: u32,
    created_unix_ns: i64,
    metric: &str,
    ts_ns: i64,
) {
    let label_set = LabelSet::new(vec![Label {
        name: METRIC_NAME_LABEL.to_string(),
        value: metric.to_string(),
    }])
    .expect("valid labels");
    let tenant = TenantId::new("gate-bench-tenant");
    let series_id = SeriesId::compute(&tenant, metric, &label_set).expect("series id");
    let series = vec![SeriesInput {
        series_id,
        labels: label_set,
        samples: vec![Sample { ts_ns, value: 1.0 }],
    }];

    let writer_id = Uuid::new_v4();
    let identity = SegmentIdentity {
        tenant_hash: tenant_hash.0,
        shard,
        writer_id: writer_id.to_string(),
        writer_epoch: 1,
        writer_seq: 0,
    };
    let bounds = IngestBounds {
        min_ingest_ts_ns: 0,
        max_ingest_ts_ns: 0,
    };
    let written: WrittenSegment =
        SegmentWriter::write(series, identity, bounds).expect("write segment");

    let new_record = NewCommitRecord {
        tenant_hash,
        signal: Signal::Metrics,
        shard,
        writer_id,
        writer_epoch: 1,
        writer_seq: 0,
        object_size: written.bytes.len() as u64,
        content_hash: written.summary.blake3,
        sample_count: written.summary.sample_count,
        series_count: written.summary.series_count,
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        min_ingest_ts_ns: written.summary.min_event_ts_ns,
        max_ingest_ts_ns: written.summary.max_event_ts_ns,
        segment_format_version: u32::from(ravel_segment::SegmentVersion::CURRENT.number()),
        created_unix_ns,
        ingest_hour_bucket,
    };
    let rec = record::build(new_record).expect("valid commit record");
    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    publish::put_data_object(store, &data_key, written.bytes)
        .await
        .expect("put data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish");
}

fn build_catalog(store: Arc<dyn ObjectStoreBackend>, shard_count: u32) -> Catalog {
    Catalog::new(
        store,
        CatalogConfig {
            shard_count,
            ..CatalogConfig::default()
        },
    )
    .expect("catalog config")
}

async fn run_resolve_scenario(raw_store: Arc<dyn ObjectStoreBackend>, args: &Args) {
    let tenant_hash = TenantId::new("resolve-bench-tenant").hash();
    let shards = args.resolve_shards;
    let hours = args.resolve_hours;
    let commits_per_bucket = args
        .resolve_commits
        .div_ceil(u64::from(shards) * u64::from(hours))
        .max(1);
    let total_commits = commits_per_bucket * u64::from(shards) * u64::from(hours);

    println!("== resolve before/after fold ==");
    println!(
        "populating {total_commits} commits ({shards} shards x {hours} hours x {commits_per_bucket} per bucket)"
    );

    let populate_start = Instant::now();
    for shard in 0..shards {
        for hour_offset in 0..hours {
            let hour = BASE_HOUR + hour_offset;
            let created_unix_ns = hour_end_ns(hour) - NS_PER_SEC;
            for _ in 0..commits_per_bucket {
                publish_lightweight(
                    raw_store.as_ref(),
                    tenant_hash,
                    shard,
                    hour,
                    created_unix_ns,
                )
                .await;
            }
        }
    }
    println!("populate wall time: {:?}", populate_start.elapsed());

    let last_hour = BASE_HOUR + hours - 1;
    let now_ns = hour_end_ns(last_hour) + SEAL_PADDING_NS;
    let range = TimeRange {
        start_ns: hour_start_ns(BASE_HOUR),
        end_ns: hour_end_ns(last_hour),
    };

    let (before_store, before_counters) = CountingStore::wrap(Arc::clone(&raw_store));
    let before_catalog = build_catalog(before_store, shards);
    let before_start = Instant::now();
    let before_snapshot = before_catalog
        .resolve(&tenant_hash, Signal::Metrics, range, &[], now_ns)
        .await
        .expect("resolve before fold");
    let before_wall = before_start.elapsed();
    let (before_gets, before_lists, _) = before_counters.snapshot();

    let (fold_store, delay_store) = RecordDelayStore::wrap(
        Arc::clone(&raw_store),
        Duration::from_millis(args.record_get_delay_ms),
    );
    let fold_catalog = build_catalog(fold_store, shards);
    let fold_start = Instant::now();
    let fold_report = fold_catalog
        .fold(
            &tenant_hash,
            Signal::Metrics,
            Uuid::new_v4(),
            now_ns,
            &[],
            None,
        )
        .await
        .expect("fold");
    let fold_wall = fold_start.elapsed();

    let (after_store, after_counters) = CountingStore::wrap(Arc::clone(&raw_store));
    let after_catalog = build_catalog(after_store, shards);
    let after_start = Instant::now();
    let after_snapshot = after_catalog
        .resolve(&tenant_hash, Signal::Metrics, range, &[], now_ns)
        .await
        .expect("resolve after fold");
    let after_wall = after_start.elapsed();
    let (after_gets, after_lists, _) = after_counters.snapshot();

    println!("--- fold report ---");
    println!("watermark_hour: {:?}", fold_report.watermark_hour);
    println!("buckets_folded: {}", fold_report.buckets_folded);
    println!("entry_count: {}", fold_report.entry_count);
    println!("part_bytes: {}", fold_report.part_bytes);
    println!(
        "fold requests: list={} get={} put={}",
        fold_report.list_requests, fold_report.get_requests, fold_report.put_requests
    );

    let fold_figures: Vec<(String, u64)> = vec![
        (FIG_WALL.to_string(), fold_wall.as_millis() as u64),
        (FIG_GETS.to_string(), fold_report.commit_record_gets),
        (FIG_PEAK.to_string(), delay_store.peak()),
    ];
    for (name, value) in &fold_figures {
        println!("{name}: {value}");
    }

    println!("--- resolve before fold ---");
    println!("segments returned: {}", before_snapshot.segments.len());
    println!("wall time: {before_wall:?}");
    println!("requests: get={before_gets} list={before_lists}");

    println!("--- resolve after fold ---");
    println!("segments returned: {}", after_snapshot.segments.len());
    println!("wall time: {after_wall:?}");
    println!("requests: get={after_gets} list={after_lists}");

    let before_requests = before_gets + before_lists;
    let after_requests = after_gets + after_lists;
    println!("--- summary ---");
    println!(
        "request reduction: {before_requests} -> {after_requests} ({:.1}x)",
        before_requests as f64 / after_requests.max(1) as f64
    );
    println!(
        "wall time reduction: {before_wall:?} -> {after_wall:?} ({:.1}x)",
        before_wall.as_secs_f64() / after_wall.as_secs_f64().max(1e-9)
    );
    assert_eq!(
        before_snapshot.segments.len(),
        after_snapshot.segments.len(),
        "fold must never change which commits resolve sees (docs/consistency-model.md \
         'Catalog snapshot staleness')"
    );
    if args.assert_bands {
        let bound = fold_catalog.config().fold_bucket_concurrency as u64;
        if let Err(e) = check_fold_bands(
            &fold_figures,
            &bucket_layout(shards, hours, commits_per_bucket),
            args.record_get_delay_ms,
            bound,
        ) {
            eprintln!("band check failed: {e}");
            std::process::exit(1);
        }
        println!("fold bands ok");
    }
}

async fn run_gate_scenario(raw_store: Arc<dyn ObjectStoreBackend>, args: &Args) {
    let tenant = TenantId::new("gate-bench-tenant");
    let tenant_hash = tenant.hash();
    let shard = 0u32;
    let hour = BASE_HOUR + 500; // disjoint from the resolve scenario's hour range
    let ts_ns = hour_end_ns(hour) - NS_PER_SEC;

    println!("== segment-fetch gate: segment-fetch share of a selective query ==");
    println!(
        "populating {} single-series segments in one (shard, hour) bucket",
        args.gate_segments
    );
    for i in 0..args.gate_segments {
        let metric = format!("gate_metric_{i}");
        publish_real_segment(
            raw_store.as_ref(),
            tenant_hash,
            shard,
            hour,
            ts_ns,
            &metric,
            ts_ns,
        )
        .await;
    }

    let now_ns = hour_end_ns(hour) + SEAL_PADDING_NS;
    let query = "gate_metric_0";
    let t_ms = ts_ns / 1_000_000;

    // The gate question is scoped to "with snapshots on": fold this bucket
    // first so both measurements below hit the index rather than the
    // full-listing fallback. An unfolded resolve would GET every
    // commit record just to build the candidate list, swamping the signal
    // this scenario exists to isolate (the per-segment suffix-GET cost the
    // fold does NOT eliminate, since it prunes by hour, not by name).
    let fold_catalog = build_catalog(Arc::clone(&raw_store), 1);
    fold_catalog
        .fold(
            &tenant_hash,
            Signal::Metrics,
            Uuid::new_v4(),
            now_ns,
            &[],
            None,
        )
        .await
        .expect("fold gate bucket");

    let (resolve_store, resolve_counters) = CountingStore::wrap(Arc::clone(&raw_store));
    let resolve_catalog = build_catalog(resolve_store, 1);
    let range = TimeRange {
        start_ns: hour_start_ns(hour),
        end_ns: hour_end_ns(hour),
    };
    let resolve_start = Instant::now();
    let resolved = resolve_catalog
        .resolve(&tenant_hash, Signal::Metrics, range, &[], now_ns)
        .await
        .expect("resolve candidates");
    let resolve_wall = resolve_start.elapsed();
    let (resolve_gets, resolve_lists, _) = resolve_counters.snapshot();
    let resolve_requests = resolve_gets + resolve_lists;

    let (query_store, query_counters) = CountingStore::wrap(Arc::clone(&raw_store));
    let query_catalog = Arc::new(build_catalog(Arc::clone(&query_store), 1));
    let engine = QueryEngine::new(
        Arc::clone(&query_catalog),
        query_store,
        EngineConfig::default(),
    );
    let query_start = Instant::now();
    let (value, _coverage) = engine
        .instant(
            tenant_hash,
            query,
            t_ms,
            &[],
            now_ns,
            Duration::from_secs(30),
        )
        .await
        .expect("gate query");
    let query_wall = query_start.elapsed();
    let (query_gets, query_lists, _) = query_counters.snapshot();
    let query_requests = query_gets + query_lists;

    let matched = match value {
        ravel_promql::Value::Vector(v) => v.len(),
        other => panic!("expected instant vector, got {other:?}"),
    };

    println!("--- resolve only (candidate listing) ---");
    println!("candidate segments: {}", resolved.segments.len());
    println!("wall time: {resolve_wall:?}");
    println!("requests: get={resolve_gets} list={resolve_lists}");

    println!("--- full query (resolve + fetch + decode) ---");
    println!(
        "matched series: {matched} (selectivity 1/{})",
        args.gate_segments
    );
    println!("wall time: {query_wall:?}");
    println!("requests: get={query_gets} list={query_lists}");

    let fetch_requests = query_requests.saturating_sub(resolve_requests);
    let fetch_share = fetch_requests as f64 / query_requests.max(1) as f64;
    let fetch_wall = query_wall.saturating_sub(resolve_wall);
    let fetch_wall_share = fetch_wall.as_secs_f64() / query_wall.as_secs_f64().max(1e-9);

    println!("--- segment-fetch gate ---");
    println!(
        "segment-fetch requests: {fetch_requests} / {query_requests} total ({:.1}% by request count)",
        fetch_share * 100.0
    );
    println!(
        "segment-fetch wall time: {fetch_wall:?} / {query_wall:?} total ({:.1}% by wall time)",
        fetch_wall_share * 100.0
    );
    println!(
        "gate criterion: segment-fetch \
         dominant (>50% of requests) = {}",
        fetch_share > 0.5
    );
}

#[tokio::main]
async fn main() {
    let args = Args::parse();
    if let Err(e) = refuse_resolve_only_flags(&args) {
        eprintln!("{e}");
        std::process::exit(2);
    }
    let raw_store: Arc<dyn ObjectStoreBackend> = match args.store {
        StoreKind::Memory => Arc::new(MemoryStore::new()),
        StoreKind::S3 => Arc::new(
            S3Store::new(ravel_bench::harness::s3_config_from_env())
                .expect("build S3Store from RAVEL_S3_* env"),
        ),
    };

    match args.scenario {
        Scenario::All => {
            run_resolve_scenario(Arc::clone(&raw_store), &args).await;
            println!();
            run_gate_scenario(raw_store, &args).await;
        }
        Scenario::Resolve => run_resolve_scenario(raw_store, &args).await,
        Scenario::Gate => run_gate_scenario(raw_store, &args).await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn figs(wall: u64, gets: u64, peak: u64) -> Vec<(String, u64)> {
        vec![
            (FIG_WALL.to_string(), wall),
            (FIG_GETS.to_string(), gets),
            (FIG_PEAK.to_string(), peak),
        ]
    }

    #[test]
    fn fold_bands_reject_a_serial_record_read() {
        // 2 buckets of 1000, bound 8: serial 20000 ms, concurrent 2500 ms.
        let layout = [1000u64, 1000];
        let (delay, bound) = (10, 8);
        assert_eq!(serial_ms(&layout, delay), 20_000);
        assert_eq!(concurrent_ms(&layout, delay, bound), 2_500);
        assert!(check_fold_bands(&figs(2600, 2000, 8), &layout, delay, bound).is_ok());
        // Serial read: peak 1, wall equals serial.
        assert!(check_fold_bands(&figs(20_000, 2000, 1), &layout, delay, bound).is_err());
        // Peak right; wall at the midpoint (11250) is out, one under is in.
        assert!(check_fold_bands(&figs(11_250, 2000, 8), &layout, delay, bound).is_err());
        assert!(check_fold_bands(&figs(11_249, 2000, 8), &layout, delay, bound).is_ok());
        assert!(check_fold_bands(&figs(2600, 1999, 8), &layout, delay, bound).is_err());
        for skip in 0..3 {
            let mut f = figs(2600, 2000, 8);
            f.remove(skip);
            assert!(
                check_fold_bands(&f, &layout, delay, bound).is_err(),
                "{skip}"
            );
        }
        let mut f = figs(2600, 2000, 8);
        f.push((FIG_PEAK.to_string(), 8));
        assert!(check_fold_bands(&f, &layout, delay, bound).is_err());
    }

    #[test]
    fn zero_delay_bands_only_the_get_count() {
        assert!(check_fold_bands(&figs(5000, 2000, 1), &[2000], 0, 8).is_ok());
        assert!(check_fold_bands(&figs(5000, 1999, 1), &[2000], 0, 8).is_err());
    }

    #[test]
    fn one_bucket_of_100_records() {
        let layout = [100u64];
        assert_eq!(expected_peak(&layout, 8), 8);
        assert_eq!(serial_ms(&layout, 10), 1_000);
        // ceil(100 / 8) = 13 rounds.
        assert_eq!(concurrent_ms(&layout, 10, 8), 130);
        assert!(check_fold_bands(&figs(200, 100, 8), &layout, 10, 8).is_ok());
        assert!(check_fold_bands(&figs(200, 100, 7), &layout, 10, 8).is_err());
        // Midpoint is 565 ms.
        assert!(check_fold_bands(&figs(565, 100, 8), &layout, 10, 8).is_err());
    }

    #[test]
    fn hundred_buckets_of_one_record() {
        let layout = bucket_layout(4, 25, 1);
        assert_eq!(layout.len(), 100);
        assert_eq!(expected_peak(&layout, 8), 1);
        assert_eq!(serial_ms(&layout, 10), 1_000);
        assert_eq!(concurrent_ms(&layout, 10, 8), 1_000);
        // Peak 1 is the right answer; no overlap is possible so wall is free.
        assert!(check_fold_bands(&figs(1_050, 100, 1), &layout, 10, 8).is_ok());
        assert!(check_fold_bands(&figs(1_050, 100, 8), &layout, 10, 8).is_err());
    }

    #[test]
    fn uneven_layout_uses_largest_bucket_and_per_bucket_rounds() {
        let layout = [20u64, 3, 1];
        assert_eq!(expected_peak(&layout, 8), 8);
        assert_eq!(expected_peak(&[3, 1], 8), 3);
        assert_eq!(serial_ms(&layout, 10), 240);
        // ceil(20/8) + ceil(3/3) + ceil(1/1) = 3 + 1 + 1 = 5 rounds.
        assert_eq!(concurrent_ms(&layout, 10, 8), 50);
        assert!(check_fold_bands(&figs(80, 24, 8), &layout, 10, 8).is_ok());
        // Midpoint is 145 ms.
        assert!(check_fold_bands(&figs(145, 24, 8), &layout, 10, 8).is_err());
        assert!(check_fold_bands(&figs(80, 24, 3), &layout, 10, 8).is_err());
    }

    #[test]
    fn resolve_only_flags_are_refused_elsewhere() {
        let parse = |a: &[&str]| {
            let mut v = vec!["bench"];
            v.extend_from_slice(a);
            Args::try_parse_from(v).expect("parse")
        };
        let gate_bands =
            refuse_resolve_only_flags(&parse(&["--scenario", "gate", "--assert-bands"]));
        assert!(gate_bands.expect_err("refused").contains("--assert-bands"));
        let gate_delay = refuse_resolve_only_flags(&parse(&[
            "--scenario",
            "gate",
            "--record-get-delay-ms",
            "5",
        ]));
        assert!(
            gate_delay
                .expect_err("refused")
                .contains("--record-get-delay-ms")
        );
        // Without a delay only the GET count could be checked.
        let no_delay = refuse_resolve_only_flags(&parse(&["--assert-bands"]));
        assert!(no_delay.expect_err("refused").contains("at least 10"));
        let small = ["--assert-bands", "--record-get-delay-ms", "9"];
        assert!(refuse_resolve_only_flags(&parse(&small)).is_err());
        // The default scenario, all, runs the resolve scenario too.
        let all_bands = ["--assert-bands", "--record-get-delay-ms", "10"];
        assert!(refuse_resolve_only_flags(&parse(&all_bands)).is_ok());
        // One commit per bucket: a serial fold would pass, so it is refused.
        let thin = [
            "--assert-bands",
            "--record-get-delay-ms",
            "10",
            "--resolve-commits",
            "100",
        ];
        let thin = refuse_resolve_only_flags(&parse(&thin));
        assert!(
            thin.expect_err("refused")
                .contains("at least 2 commits per bucket")
        );
        let all_delay = ["--scenario", "all", "--record-get-delay-ms", "5"];
        assert!(refuse_resolve_only_flags(&parse(&all_delay)).is_ok());
        assert!(refuse_resolve_only_flags(&parse(&["--scenario", "gate"])).is_ok());
        let ok = [
            "--scenario",
            "resolve",
            "--assert-bands",
            "--record-get-delay-ms",
            "10",
        ];
        assert!(refuse_resolve_only_flags(&parse(&ok)).is_ok());
    }
}
