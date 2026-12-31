//! Compaction and the erasure rewrite over a series whose value kind differs
//! across inputs (ADR-0716 decisions 1 and 2, issues #716 and #789).
//!
//! Every compaction here goes through [`compact_bucket`] and every erasure
//! through [`erasure_rewrite_bucket`], so the record that is read back passed
//! its publish path's conservation gate.
//!
//! ADR-0716's acceptance criteria speak of dedup counters. This crate has
//! none: a merge keeps every sample and leaves duplicates to the reader. The
//! tests assert the samples themselves instead.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use bytes::Bytes;
use common::*;
use proptest::prelude::*;
use prost::Message;
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_commit::keys::{self, BucketEntry};
use ravel_commit::record::{self, NewCommitRecord};
use ravel_commit::signal;
use ravel_maintain::read::load_catalog_from_object;
use ravel_maintain::rewrite::{MigrateOutcome, ReencodeOutcome, reencode_compaction_parts};
use ravel_maintain::{
    ApplicableRequest, CompactionOutcome, CompactorConfig, ErasureMatcher, ErasureRewriteOutcome,
    FixedClock, MaintainError, MaintainMemo, NoLeases, PendingErasureRequest, PublishOutcome,
    RunProvenance, build_rewrite, compact_bucket, erasure_rewrite_bucket, migrate_bucket_format,
};
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions, list_all};
use ravel_proto::commit::v1::{
    CompactionPart, CompactionRecord, ErasurePredicateMatcher, ErasureRequest, RewriteRecord,
};
use ravel_segment::{
    ExemplarInput, HistogramCounts, HistogramSample, HistogramValue, IngestBounds, ReaderLimits,
    ResetHint, SegmentIdentity, SegmentVersion, SegmentWriter, SeriesInputV3, SeriesValues,
    ValueKind, decode_catalog_v5, decode_run_histogram_pages, decode_run_pages_soa, open_from_full,
    plan_ranges_v4,
};
use ravel_types::{Sample, SeriesId, Signal, TenantId, TimeRange};
use uuid::Uuid;

const MIGRATED: &str = "migrated";
const CONTROL: &str = "control";
const VICTIM: &str = "victim";

/// A sample by its bits: `(ts_ns, value_bits)` for a scalar and
/// `(ts_ns, count, sum_bits)` for a histogram.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Point {
    Scalar(i64, u64),
    Histogram(i64, u64, u64),
}

/// One series entry of one output part.
#[derive(Debug, Clone)]
struct Entry {
    id: SeriesId,
    kind: ValueKind,
    points: Vec<Point>,
}

/// One published output part: its catalog entries in stored order, its
/// exemplars as `(series, ts_ns)`, and what its record states of it: the
/// sample count, the object size, and the event-time bounds the catalog prunes
/// on.
#[derive(Debug, Clone)]
struct Part {
    entries: Vec<Entry>,
    exemplars: Vec<(SeriesId, i64)>,
    sample_count: u64,
    object_size: u64,
    event_bounds: (i64, i64),
}

impl Part {
    /// Its entries' kinds, in stored order.
    fn kinds(&self) -> Vec<ValueKind> {
        self.entries.iter().map(|e| e.kind).collect()
    }

    /// This part's points for `id`; at most one entry can match, since
    /// [`read_part`] asserts the ids are unique.
    fn points(&self, id: SeriesId) -> &[Point] {
        self.entries
            .iter()
            .find(|e| e.id == id)
            .map_or(&[], |e| e.points.as_slice())
    }
}

fn id_of(name: &str) -> SeriesId {
    let ls = labels(&[("__name__", name)]);
    SeriesId::compute(&TenantId::new(TENANT), name, &ls).expect("series id")
}

fn scalars(name: &str, samples: impl IntoIterator<Item = (i64, u64)>) -> SeriesInputV3 {
    SeriesInputV3 {
        series_id: id_of(name),
        labels: labels(&[("__name__", name)]),
        value_kind: ravel_segment::ValueKind::Scalar,
        values: SeriesValues::Scalar(
            samples
                .into_iter()
                .map(|(ts_ns, bits)| Sample {
                    ts_ns,
                    value: f64::from_bits(bits),
                })
                .collect(),
        ),
    }
}

fn histograms(name: &str, samples: impl IntoIterator<Item = (i64, u64)>) -> SeriesInputV3 {
    SeriesInputV3 {
        series_id: id_of(name),
        labels: labels(&[("__name__", name)]),
        value_kind: ravel_segment::ValueKind::Histogram,
        values: SeriesValues::Histogram(
            samples
                .into_iter()
                .map(|(ts_ns, count)| HistogramSample {
                    ts_ns,
                    value: HistogramValue {
                        scale: 0,
                        zero_threshold: 0.0,
                        sum: Some(count as f64 * 0.5),
                        custom_values: None,
                        positive_spans: Vec::new(),
                        negative_spans: Vec::new(),
                        counts: HistogramCounts::Int {
                            zero_count: count,
                            count,
                            positive: Vec::new(),
                            negative: Vec::new(),
                        },
                        reset_hint: ResetHint::Unknown,
                    },
                })
                .collect(),
        ),
    }
}

/// `n` samples from `start`, one per nanosecond, each with a distinct value.
fn run_of(start: i64, n: i64) -> impl Iterator<Item = (i64, u64)> {
    (start..start + n).map(|ts| (ts, (ts as f64).to_bits()))
}

/// Like [`run_of`], for histograms: the value is the integer count.
fn hist_run_of(start: i64, n: i64) -> impl Iterator<Item = (i64, u64)> {
    (start..start + n).map(|ts| (ts, ts as u64 + 1))
}

fn exemplar(name: &str, ts_ns: i64) -> ExemplarInput {
    ExemplarInput {
        series_id: id_of(name),
        ts_ns,
        value: 1.0,
        trace_id: [7; 16],
        span_id: [9; 8],
        attrs: Vec::new(),
    }
}

fn points_of(series: &SeriesInputV3) -> Vec<Point> {
    match &series.values {
        SeriesValues::Scalar(s) => s
            .iter()
            .map(|s| Point::Scalar(s.ts_ns, s.value.to_bits()))
            .collect(),
        SeriesValues::Histogram(s) => s.iter().map(histogram_point).collect(),
    }
}

fn histogram_point(s: &HistogramSample) -> Point {
    let HistogramCounts::Int { count, .. } = s.value.counts else {
        panic!("fixture histograms carry integer counts");
    };
    let sum = s.value.sum.expect("fixture histograms carry a sum");
    Point::Histogram(s.ts_ns, count, sum.to_bits())
}

/// One input: the series and exemplars of one flush.
#[derive(Default)]
struct Flush {
    series: Vec<SeriesInputV3>,
    exemplars: Vec<ExemplarInput>,
}

impl Flush {
    fn of(series: Vec<SeriesInputV3>) -> Self {
        Flush {
            series,
            exemplars: Vec::new(),
        }
    }
}

/// Seed one L0 object per flush, in canonical order. Returns the sample count
/// summed over the commit records, the figure the conservation gates read.
async fn seed_flushes(store: &dyn ObjectStoreBackend, flushes: &[Flush]) -> u64 {
    seed_flushes_at(store, flushes, &vec![SegmentVersion::V7; flushes.len()]).await
}

/// [`seed_flushes`] with each input written and recorded at its own version.
async fn seed_flushes_at(
    store: &dyn ObjectStoreBackend,
    flushes: &[Flush],
    versions: &[SegmentVersion],
) -> u64 {
    assert_eq!(flushes.len(), versions.len(), "one version per input");
    let th = tenant_hash();
    let mut total = 0;
    for (i, (flush, &version)) in flushes.iter().zip(versions).enumerate() {
        let seq = i as u64 + 1;
        let writer_id = Uuid::from_u128(u128::from(seq));
        let created = i64::from(HOUR) * NS_PER_HOUR + seq as i64 * 1_000_000;
        // `SeriesInputV3` is not `Clone`.
        let series = flush
            .series
            .iter()
            .map(|s| SeriesInputV3 {
                series_id: s.series_id,
                labels: s.labels.clone(),
                value_kind: s.value_kind,
                values: s.values.clone(),
            })
            .collect();
        let written = SegmentWriter::write_histograms_with_exemplars_at(
            version,
            series,
            SegmentIdentity {
                tenant_hash: th.0,
                shard: SHARD,
                writer_id: writer_id.to_string(),
                writer_epoch: 1,
                writer_seq: seq,
            },
            IngestBounds {
                min_ingest_ts_ns: created,
                max_ingest_ts_ns: created,
            },
            flush.exemplars.clone(),
        )
        .expect("write L0");
        total += written.summary.sample_count;
        let content_hash = written.summary.blake3;
        let data_key = keys::data_key(
            &th,
            Signal::Metrics,
            SHARD,
            writer_id,
            1,
            seq,
            &content_hash,
        )
        .expect("data key");
        store
            .put(&data_key, written.bytes.clone(), PutOptions::default())
            .await
            .expect("put data object");
        let rec = record::build(NewCommitRecord {
            tenant_hash: th,
            signal: Signal::Metrics,
            shard: SHARD,
            writer_id,
            writer_epoch: 1,
            writer_seq: seq,
            object_size: written.bytes.len() as u64,
            content_hash,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            min_ingest_ts_ns: created,
            max_ingest_ts_ns: created,
            segment_format_version: u32::from(version.number()),
            created_unix_ns: created,
            ingest_hour_bucket: HOUR,
        })
        .expect("build commit record");
        store
            .put(
                &keys::commit_key_for_record(&rec).expect("commit key"),
                record::encode(&rec),
                PutOptions::default(),
            )
            .await
            .expect("put commit record");
    }
    total
}

/// One object's exemplars as `(series, ts_ns)`, in stored order.
async fn part_exemplars(store: &dyn ObjectStoreBackend, key: &str) -> Vec<(SeriesId, i64)> {
    load_catalog_from_object(store, &CompactorConfig::default(), key.to_string(), 0, 0, 0)
        .await
        .expect("load part catalog")
        .exemplars
        .iter()
        .map(|e| (e.series_id, e.ts_ns))
        .collect()
}

/// Decode one part. Asserts what every output object must hold: series ids
/// strictly ascending (so none repeats), and every run's page in the section its
/// entry's kind names.
async fn read_part(store: &dyn ObjectStoreBackend, key: &str, part: &CompactionPart) -> Part {
    let obj: Bytes = get_full(store, key).await;
    let limits = ReaderLimits::default();
    let loc = open_from_full(&obj, limits).expect("open part");
    let catalog =
        decode_catalog_v5(&loc.footer, loc.version, &obj, limits).expect("decode catalog");
    let refs: Vec<_> = catalog.iter().collect();
    let mut ranges = plan_ranges_v4(&loc.footer, &refs)
        .expect("plan ranges")
        .into_iter();
    let page = |(offset, len): (u64, u64)| &obj[offset as usize..(offset + len) as usize];

    let mut entries = Vec::new();
    for e in &catalog {
        let id = e.entry.series_id;
        let mut points = Vec::new();
        for run in &e.runs {
            let range = ranges.next().expect("one range per run");
            match e.entry.value_kind {
                ValueKind::Scalar | ValueKind::DeltaScalar => {
                    assert_eq!(run.hist_page.1, 0, "a scalar run has no HIST page");
                    let (mut scratch, mut ts, mut values) = (Vec::new(), Vec::new(), Vec::new());
                    decode_run_pages_soa(
                        &id,
                        run,
                        page(range.ts_range),
                        page(range.val_range),
                        limits,
                        &mut scratch,
                        &mut ts,
                        &mut values,
                    )
                    .expect("decode scalar run");
                    points.extend(
                        ts.into_iter()
                            .zip(values)
                            .map(|(t, v)| Point::Scalar(t, v.to_bits())),
                    );
                }
                ValueKind::Histogram | ValueKind::DeltaHistogram => {
                    assert_eq!(run.val_page.1, 0, "a histogram run has no VAL page");
                    let decoded = decode_run_histogram_pages(
                        &id,
                        run,
                        page(range.ts_range),
                        page(range.hist_range),
                        limits,
                    )
                    .expect("decode histogram run");
                    points.extend(decoded.iter().map(histogram_point));
                }
            }
        }
        entries.push(Entry {
            id,
            kind: e.entry.value_kind,
            points,
        });
    }
    assert!(
        entries.windows(2).all(|w| w[0].id.0 < w[1].id.0),
        "a part's series ids are sorted and unique: {:?}",
        entries.iter().map(|e| e.id.to_hex()).collect::<Vec<_>>()
    );

    Part {
        entries,
        exemplars: part_exemplars(store, key).await,
        sample_count: part.sample_count,
        object_size: part.object_size,
        event_bounds: (part.min_event_ts_ns, part.max_event_ts_ns),
    }
}

async fn record_keys(store: &dyn ObjectStoreBackend, rewrite: bool) -> Vec<String> {
    let b = bucket();
    let prefix =
        keys::commit_shard_hour_prefix(&b.tenant_hash, b.signal, b.shard, b.ingest_hour_bucket)
            .unwrap();
    list_all(store, &prefix)
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.key)
        .filter(|k| match keys::partition_bucket_entry(k) {
            Ok(BucketEntry::RewriteRecord(_)) => rewrite,
            Ok(BucketEntry::CompactionRecord(_)) => !rewrite,
            _ => false,
        })
        .collect()
}

/// Compact the bucket through the publish path and read every output part back
/// in record order.
async fn compact(
    store: &dyn ObjectStoreBackend,
    config: &CompactorConfig,
) -> Result<Vec<Part>, MaintainError> {
    let clock = FixedClock::new(sealed_now_ns());
    let outcome = compact_bucket(store, &clock, config, &bucket()).await?;
    assert!(
        matches!(
            outcome,
            CompactionOutcome::Compacted {
                publish: PublishOutcome::Published,
                ..
            }
        ),
        "compaction publishes, got {outcome:?}"
    );
    let records = record_keys(store, false).await;
    assert_eq!(records.len(), 1, "one compaction record");
    let rec = CompactionRecord::decode(get_full(store, &records[0]).await.as_ref()).unwrap();
    Ok(read_compaction(store, &rec).await)
}

/// Every output part of `rec`, in record order.
async fn read_compaction(store: &dyn ObjectStoreBackend, rec: &CompactionRecord) -> Vec<Part> {
    let mut parts = Vec::new();
    for (i, p) in rec.parts.iter().enumerate() {
        assert_eq!(p.part_index as usize, i, "part indexes are consecutive");
        let key = keys::reconstruct_l1_part_key(rec, p).unwrap();
        parts.push(read_part(store, &key, p).await);
    }
    parts
}

/// An erasure of every series named `name` over `[start, end)`; 0 leaves a
/// side open.
fn erasure(name: &str, start: i64, end: i64) -> PendingErasureRequest {
    let request_id = Uuid::from_u128(0x789);
    PendingErasureRequest {
        request_key: keys::erasure_request_key(&tenant_hash(), Signal::Metrics, request_id)
            .expect("dreq key"),
        request: ErasureRequest {
            format_version: 1,
            tenant_hash: tenant_hash().0.to_vec(),
            signal: signal::to_proto(Signal::Metrics) as i32,
            request_id: request_id.to_string(),
            created_unix_ns: 0,
            predicate: vec![ErasurePredicateMatcher {
                key: "__name__".to_string(),
                value: name.to_string(),
            }],
            window_start_ns: start,
            window_end_ns: end,
            reason: String::new(),
        },
    }
}

async fn run_erasure(
    store: &dyn ObjectStoreBackend,
    config: &CompactorConfig,
    request: &PendingErasureRequest,
) -> Result<ErasureRewriteOutcome, MaintainError> {
    erasure_rewrite_bucket(
        store,
        &FixedClock::new(sealed_now_ns()),
        config,
        &NoLeases,
        &bucket(),
        std::slice::from_ref(request),
        &mut MaintainMemo::with_default_interval(),
    )
    .await
}

/// The one published rewrite record's parts and its dropped-sample total.
async fn read_rewrite(store: &dyn ObjectStoreBackend) -> (Vec<Part>, u64) {
    let records = record_keys(store, true).await;
    assert_eq!(records.len(), 1, "one rewrite record");
    let rec = RewriteRecord::decode(get_full(store, &records[0]).await.as_ref()).unwrap();
    let mut parts = Vec::new();
    for (i, p) in rec.parts.iter().enumerate() {
        assert_eq!(p.part_index as usize, i, "part indexes are consecutive");
        let key = keys::reconstruct_rewrite_part_key(&rec, p).unwrap();
        parts.push(read_part(store, &key, p).await);
    }
    (parts, rec.drops.iter().map(|d| d.dropped_count).sum())
}

async fn erase(
    store: &dyn ObjectStoreBackend,
    request: &PendingErasureRequest,
) -> (Vec<Part>, u64) {
    erase_with(store, &CompactorConfig::default(), request).await
}

async fn erase_with(
    store: &dyn ObjectStoreBackend,
    config: &CompactorConfig,
    request: &PendingErasureRequest,
) -> (Vec<Part>, u64) {
    let outcome = run_erasure(store, config, request)
        .await
        .expect("erasure rewrite");
    assert!(
        matches!(
            outcome,
            ErasureRewriteOutcome::Rewritten {
                publish: PublishOutcome::Published,
                ..
            }
        ),
        "the rewrite publishes, got {outcome:?}"
    );
    read_rewrite(store).await
}

/// Every point as a sorted `(series, point)` multiset. The point's variant
/// carries the kind, so equality is per-kind equality.
type Multiset = Vec<([u8; 16], Point)>;

fn input_multiset(flushes: &[Flush]) -> Multiset {
    let mut out: Multiset = flushes
        .iter()
        .flat_map(|f| &f.series)
        .flat_map(|s| points_of(s).into_iter().map(|p| (s.series_id.0, p)))
        .collect();
    out.sort_unstable();
    out
}

fn output_multiset(parts: &[Part]) -> Multiset {
    let mut out: Multiset = parts
        .iter()
        .flat_map(|p| &p.entries)
        .flat_map(|e| e.points.iter().map(|&p| (e.id.0, p)))
        .collect();
    out.sort_unstable();
    out
}

fn is_scalar(p: &Point) -> bool {
    matches!(p, Point::Scalar(..))
}

fn sample_total(parts: &[Part]) -> u64 {
    parts.iter().map(|p| p.sample_count).sum()
}

/// 100 scalar then 50 histogram samples of one series, and a 10-sample scalar
/// control series split across both inputs.
fn migrated_fixture() -> Vec<Flush> {
    vec![
        Flush::of(vec![
            scalars(MIGRATED, run_of(1_000, 100)),
            scalars(CONTROL, run_of(1_000, 5)),
        ]),
        Flush::of(vec![
            histograms(MIGRATED, hist_run_of(2_000, 50)),
            scalars(CONTROL, run_of(2_000, 5)),
        ]),
    ]
}

/// ADR-0716: the compaction publishes and conserves 160 samples, the scalar
/// multiset is bit-identical (110 entries), and the series keeps exactly 50
/// histogram samples.
#[tokio::test]
async fn compaction_merges_kind_migrated_series() {
    let store = MemoryStore::new();
    let flushes = migrated_fixture();
    let input_samples = seed_flushes(&store, &flushes).await;
    let parts = compact(&store, &CompactorConfig::default())
        .await
        .expect("compaction of a kind-migrated series");

    assert_eq!(input_samples, 160);
    assert_eq!(sample_total(&parts), 160);

    let scalar =
        |m: Multiset| -> Multiset { m.into_iter().filter(|(_, p)| is_scalar(p)).collect() };
    let scalar_out = scalar(output_multiset(&parts));
    assert_eq!(scalar_out.len(), 110);
    assert_eq!(scalar_out, scalar(input_multiset(&flushes)));

    let histogram_samples = parts
        .iter()
        .flat_map(|p| p.points(id_of(MIGRATED)))
        .filter(|p| !is_scalar(p))
        .count();
    assert_eq!(histogram_samples, 50);
}

/// ADR-0716: a bucket of one kind fits one part. The same samples with one
/// series in two kinds take exactly two, one per layer.
#[tokio::test]
async fn compaction_forces_part_boundary_between_kinds() {
    let store = MemoryStore::new();
    let mut one_kind = migrated_fixture();
    one_kind[1].series[0] = scalars(MIGRATED, run_of(2_000, 50));
    seed_flushes(&store, &one_kind).await;
    let baseline = compact(&store, &CompactorConfig::default()).await.unwrap();
    assert_eq!(baseline.len(), 1, "the sizes alone need one part");

    let store = MemoryStore::new();
    seed_flushes(&store, &migrated_fixture()).await;
    let parts = compact(&store, &CompactorConfig::default())
        .await
        .expect("compaction of a kind-migrated series");
    assert_eq!(parts.len(), 2);
    // `read_part` asserted each part's ids are sorted and unique and each run
    // matches its entry's kind.
    let kinds: Vec<Vec<ValueKind>> = parts
        .iter()
        .map(|p| {
            p.entries
                .iter()
                .filter(|e| e.id == id_of(MIGRATED))
                .map(|e| e.kind)
                .collect()
        })
        .collect();
    assert_eq!(
        kinds,
        vec![vec![ValueKind::Scalar], vec![ValueKind::Histogram]],
        "one build of the series per part, the lower encoding byte first"
    );
}

/// Eight series, alternately scalar and histogram, each in both inputs and in
/// one kind throughout. A histogram exemplar sits at 1500, before the first
/// histogram sample and inside the scalars' time range.
fn unmigrated_mixed_fixture() -> Vec<Flush> {
    let mut flushes: Vec<Flush> = [1_000, 3_000]
        .into_iter()
        .map(|start| {
            Flush::of(
                (0..8)
                    .map(|n| {
                        let name = format!("mixed_{n}");
                        if n % 2 == 0 {
                            scalars(&name, run_of(start, 5))
                        } else {
                            histograms(&name, hist_run_of(start + 1_000, 5))
                        }
                    })
                    .collect(),
            )
        })
        .collect();
    flushes[0].exemplars = vec![exemplar("mixed_1", 1_500)];
    flushes
}

/// ADR-0716, layered amendment: scalar and histogram series side by side force
/// no part boundary when no series changed kind. The sizes alone decide: one
/// part at the default target, and at the smallest target one part per series
/// in series-id order. The exemplar stays readable through the one part's time
/// bounds, which the scalars extend.
#[tokio::test]
async fn unmigrated_mixed_kind_bucket_compacts_to_the_same_parts_as_before() {
    let flushes = unmigrated_mixed_fixture();
    let mut ids: Vec<SeriesId> = (0..8).map(|n| id_of(&format!("mixed_{n}"))).collect();
    ids.sort_unstable_by_key(|id| id.0);

    let store = Arc::new(MemoryStore::new());
    assert_eq!(seed_flushes(store.as_ref(), &flushes).await, 80);
    let expected = vec![(id_of("mixed_1"), 1_500)];
    assert_eq!(exemplars_in_window(&store, 1_400, 1_600).await, expected);
    let parts = compact(store.as_ref(), &CompactorConfig::default())
        .await
        .expect("compaction of an unmigrated bucket");
    assert_eq!(parts.len(), 1, "no series migrated, so no forced boundary");
    // `read_part` asserted the ids are sorted and unique.
    let got: Vec<SeriesId> = parts[0].entries.iter().map(|e| e.id).collect();
    assert_eq!(got, ids);
    let kinds = parts[0].kinds();
    for kind in [ValueKind::Scalar, ValueKind::Histogram] {
        assert_eq!(kinds.iter().filter(|&&k| k == kind).count(), 4);
    }
    assert_eq!(output_multiset(&parts), input_multiset(&flushes));
    assert_eq!(exemplars_in_window(&store, 1_400, 1_600).await, expected);

    let store = MemoryStore::new();
    seed_flushes(&store, &flushes).await;
    let config = CompactorConfig {
        max_l1_part_bytes: 1,
        ..CompactorConfig::default()
    };
    let parts = compact(&store, &config).await.expect("compaction");
    let got: Vec<Vec<SeriesId>> = parts
        .iter()
        .map(|p| p.entries.iter().map(|e| e.id).collect())
        .collect();
    let one_each: Vec<Vec<SeriesId>> = ids.iter().map(|&id| vec![id]).collect();
    assert_eq!(got, one_each);
}

/// The erasure rewrite of a bucket with no migrated series is one part, as the
/// module writes for every bucket of one layer.
#[tokio::test]
async fn erasure_over_unmigrated_mixed_kind_bucket_writes_one_part() {
    let store = MemoryStore::new();
    let mut flushes = unmigrated_mixed_fixture();
    let survivors = input_multiset(&flushes);
    flushes[0].series.push(scalars(VICTIM, run_of(1_000, 30)));
    assert_eq!(seed_flushes(&store, &flushes).await, 110);
    let (parts, dropped) = erase(&store, &erasure(VICTIM, 0, 0)).await;
    assert_eq!(dropped, 30);
    assert_eq!(parts.len(), 1);
    assert_eq!(output_multiset(&parts), survivors);
}

/// ADR-0716: a scalar and a histogram sample at one `(series_id, ts_ns)` are
/// distinct samples and both survive, whichever kind was written first.
#[tokio::test]
async fn compaction_cross_kind_same_timestamp_both_survive() {
    for histogram_first in [false, true] {
        let mut flushes = vec![
            Flush::of(vec![scalars(MIGRATED, [(5_000, 1.5f64.to_bits())])]),
            Flush::of(vec![histograms(MIGRATED, [(5_000, 9)])]),
        ];
        if histogram_first {
            flushes.reverse();
        }
        let store = MemoryStore::new();
        assert_eq!(seed_flushes(&store, &flushes).await, 2);
        let parts = compact(&store, &CompactorConfig::default())
            .await
            .expect("compaction keeps both samples");
        let points: Vec<Point> = parts
            .iter()
            .flat_map(|p| p.points(id_of(MIGRATED)))
            .copied()
            .collect();
        assert_eq!(
            points,
            vec![
                Point::Scalar(5_000, 1.5f64.to_bits()),
                Point::Histogram(5_000, 9, 4.5f64.to_bits()),
            ],
            "histogram_first={histogram_first}"
        );
    }
}

/// 120 scalar then 80 histogram samples of the migrated series, and `other`
/// with `n` scalar samples in the first input.
fn erasure_fixture(other: &str, n: i64) -> Vec<Flush> {
    vec![
        Flush::of(vec![
            scalars(MIGRATED, run_of(1_000, 120)),
            scalars(other, run_of(1_000, n)),
        ]),
        Flush::of(vec![histograms(MIGRATED, hist_run_of(2_000, 80))]),
    ]
}

/// ADR-0716, issue #789: an erasure of another series completes over a
/// migrated one, from raw L0 inputs and from an already compacted bucket whose
/// record holds the two kinds in two parts.
#[tokio::test]
async fn erasure_rewrite_completes_over_kind_migrated_series() {
    for compact_first in [false, true] {
        let store = MemoryStore::new();
        let flushes = erasure_fixture(VICTIM, 30);
        let input_samples = seed_flushes(&store, &flushes).await;
        assert_eq!(input_samples, 230);
        if compact_first {
            let parts = compact(&store, &CompactorConfig::default()).await.unwrap();
            assert_eq!(sample_total(&parts), 230);
        }

        let (parts, dropped) = erase(&store, &erasure(VICTIM, 0, 0)).await;
        assert_eq!(dropped, 30);
        assert_eq!(sample_total(&parts), 200);

        let survivors: Multiset = input_multiset(&flushes)
            .into_iter()
            .filter(|(id, _)| *id == id_of(MIGRATED).0)
            .collect();
        assert_eq!(survivors.len(), 200);
        assert_eq!(
            output_multiset(&parts),
            survivors,
            "compact_first={compact_first}"
        );
        let split: Vec<(ValueKind, usize)> = parts
            .iter()
            .flat_map(|p| &p.entries)
            .map(|e| (e.kind, e.points.len()))
            .collect();
        assert_eq!(
            split,
            vec![(ValueKind::Scalar, 120), (ValueKind::Histogram, 80)]
        );
        assert_eq!(parts.len(), 2, "one part per layer");
    }
}

/// ADR-0716, issue #789: a request that matches the migrated series' labels
/// drops both kinds, 200 samples, and leaves the other series alone.
///
/// The faulted arm loses the first part PUT, which the pass retries within
/// itself, and the first record PUT, which fails the pass and leaves the
/// request to a second one. Both faults are counted.
#[tokio::test(start_paused = true)]
async fn erasure_rewrite_erases_both_kinds_of_matched_series() {
    for faulted in [false, true] {
        let transient = || ScriptedFault::Transient("injected".into());
        let first_put = |key: &str| {
            Rule::new(Op::Put, transient())
                .with_key_contains(key)
                .with_occurrence(Occurrence::Nth(1))
        };
        let plan = if faulted {
            FaultPlan::empty()
                .with_rule(first_put("/l1/"))
                .with_rule(first_put("/rw."))
        } else {
            FaultPlan::empty()
        };
        let store = FaultStore::new(MemoryStore::new(), plan);
        let flushes = erasure_fixture(CONTROL, 7);
        let input_samples = seed_flushes(&store, &flushes).await;
        assert_eq!(input_samples, 207);

        let request = erasure(MIGRATED, 0, 0);
        if faulted {
            let err = run_erasure(&store, &CompactorConfig::default(), &request)
                .await
                .expect_err("the lost record PUT fails the pass");
            assert!(matches!(err, MaintainError::Store(_)), "{err:?}");
            assert_eq!(
                store.fault_count(Op::Put, FaultKind::Transient),
                2,
                "the part PUT and the record PUT each lost one attempt"
            );
            assert!(
                record_keys(&store, true).await.is_empty(),
                "the failed pass publishes no record"
            );
        }

        let (parts, dropped) = erase(&store, &request).await;
        assert_eq!(dropped, 200, "faulted={faulted}");
        let left: usize = parts.iter().map(|p| p.points(id_of(MIGRATED)).len()).sum();
        assert_eq!(left, 0);
        assert_eq!(sample_total(&parts) + dropped, input_samples);
        assert_eq!(output_multiset(&parts).len(), 7);
        assert_eq!(
            store.fault_count(Op::Put, FaultKind::Transient),
            if faulted { 2 } else { 0 }
        );
    }
}

/// Exemplars of the migrated series that a query over `[start, end]` returns:
/// the catalog resolves the window to live objects, and each object it kept is
/// read and clamped to the window, as the exemplar endpoint does.
async fn exemplars_in_window(
    store: &Arc<MemoryStore>,
    start: i64,
    end: i64,
) -> Vec<(SeriesId, i64)> {
    let catalog = Catalog::new(
        store.clone(),
        CatalogConfig {
            shard_count: SHARD + 1,
            ..Default::default()
        },
    )
    .expect("catalog");
    let window = TimeRange {
        start_ns: start,
        end_ns: end,
    };
    let snapshot = catalog
        .resolve(
            &tenant_hash(),
            Signal::Metrics,
            window,
            &[],
            sealed_now_ns(),
        )
        .await
        .expect("resolve the window");
    let mut found = Vec::new();
    for segment in &snapshot.segments {
        found.extend(
            part_exemplars(store.as_ref(), &segment.data_object_key)
                .await
                .into_iter()
                .filter(|(_, ts)| (start..=end).contains(ts)),
        );
    }
    found
}

/// The part with the migrated series' histogram build holds the exemplar the
/// histogram input carried, and the part with its scalar build holds none.
fn assert_exemplar_sits_in_the_histogram_part(parts: &[Part], ts_ns: i64) {
    let id = id_of(MIGRATED);
    let [scalar, histogram] = parts else {
        panic!("one part per layer, got {}", parts.len());
    };
    assert!(is_scalar(&scalar.points(id)[0]));
    assert!(!is_scalar(&histogram.points(id)[0]));
    assert_eq!(histogram.exemplars, vec![(id, ts_ns)]);
    assert!(scalar.exemplars.is_empty(), "{:?}", scalar.exemplars);
    let (min, max) = histogram.event_bounds;
    assert!(
        (min..=max).contains(&ts_ns),
        "the part's bounds [{min}, {max}] cover the exemplar at {ts_ns}"
    );
}

/// Scalars at 1000 to 1099, histograms at 2000 to 2049, and an exemplar at 2000
/// from the histogram input. A query over the histogram era finds it before and
/// after compaction, because its part's time bounds cover it.
#[tokio::test]
async fn compaction_keeps_histogram_era_exemplar_in_the_part_that_covers_its_time() {
    let mut flushes = migrated_fixture();
    flushes[1].exemplars = vec![exemplar(MIGRATED, 2_000)];
    let store = Arc::new(MemoryStore::new());
    seed_flushes(store.as_ref(), &flushes).await;
    let expected = vec![(id_of(MIGRATED), 2_000)];
    assert_eq!(exemplars_in_window(&store, 2_000, 2_049).await, expected);

    let parts = compact(store.as_ref(), &CompactorConfig::default())
        .await
        .expect("compaction of a kind-migrated series");
    assert_exemplar_sits_in_the_histogram_part(&parts, 2_000);
    assert_eq!(exemplars_in_window(&store, 2_000, 2_049).await, expected);
}

/// The same for an erasure rewrite whose request matches another series.
#[tokio::test]
async fn erasure_keeps_histogram_era_exemplar_in_the_part_that_covers_its_time() {
    let mut flushes = erasure_fixture(VICTIM, 30);
    flushes[1].exemplars = vec![exemplar(MIGRATED, 2_000)];
    let store = Arc::new(MemoryStore::new());
    seed_flushes(store.as_ref(), &flushes).await;
    let expected = vec![(id_of(MIGRATED), 2_000)];
    assert_eq!(exemplars_in_window(&store, 2_000, 2_049).await, expected);

    let (parts, dropped) = erase(store.as_ref(), &erasure(VICTIM, 0, 0)).await;
    assert_eq!(dropped, 30);
    assert_exemplar_sits_in_the_histogram_part(&parts, 2_000);
    assert_eq!(exemplars_in_window(&store, 2_000, 2_049).await, expected);
}

/// ADR-0716, layered amendment: each exemplar goes to the build of the kind
/// its own input records for the series, whichever kind was written first.
#[tokio::test]
async fn compaction_gives_each_exemplar_to_the_build_of_its_source_kind() {
    let id = id_of(MIGRATED);
    for histogram_first in [false, true] {
        let mut flushes = migrated_fixture();
        flushes[0].exemplars = vec![exemplar(MIGRATED, 1_000)];
        flushes[1].exemplars = vec![exemplar(MIGRATED, 2_000)];
        if histogram_first {
            flushes.reverse();
        }
        let store = MemoryStore::new();
        seed_flushes(&store, &flushes).await;
        let parts = compact(&store, &CompactorConfig::default())
            .await
            .expect("compaction of a kind-migrated series");
        let placed: Vec<_> = parts.iter().map(|p| p.exemplars.clone()).collect();
        assert_eq!(
            placed,
            vec![vec![(id, 1_000)], vec![(id, 2_000)]],
            "histogram_first={histogram_first}"
        );
    }
}

/// The same rule on the erasure rewrite, with both kinds surviving and with
/// every scalar erased.
#[tokio::test]
async fn erasure_gives_each_exemplar_to_the_build_of_its_source_kind() {
    let mut flushes = erasure_fixture(VICTIM, 30);
    flushes[0].exemplars = vec![exemplar(MIGRATED, 1_000)];
    flushes[1].exemplars = vec![exemplar(MIGRATED, 2_000)];
    let id = id_of(MIGRATED);

    let store = MemoryStore::new();
    seed_flushes(&store, &flushes).await;
    let (parts, _) = erase(&store, &erasure(VICTIM, 0, 0)).await;
    let placed: Vec<_> = parts.iter().map(|p| p.exemplars.clone()).collect();
    assert_eq!(placed, vec![vec![(id, 1_000)], vec![(id, 2_000)]]);

    let store = MemoryStore::new();
    seed_flushes(&store, &flushes).await;
    let (parts, dropped) = erase(&store, &erasure(MIGRATED, 1, 2_000)).await;
    assert_eq!(dropped, 120, "the window covers every scalar sample");
    let placed: Vec<_> = parts
        .iter()
        .filter(|p| !p.points(id).is_empty())
        .map(|p| p.exemplars.clone())
        .collect();
    assert_eq!(placed, vec![vec![(id, 2_000)]]);
}

/// How [`build_rewrite`] disposes of the exemplars of the seeded flushes under
/// `request`: `(kept, dropped)`.
async fn exemplar_disposition(
    store: &dyn ObjectStoreBackend,
    request: &PendingErasureRequest,
) -> (u64, u64) {
    let config = CompactorConfig::default();
    let mut catalogs = Vec::new();
    for meta in list_all(store, "").await.expect("list the store") {
        if meta.key.ends_with(".rseg") {
            catalogs.push(
                load_catalog_from_object(store, &config, meta.key, 0, 1, 1)
                    .await
                    .expect("load an input catalog"),
            );
        }
    }
    let build = build_rewrite(
        store,
        &bucket(),
        &config,
        &catalogs,
        &[ApplicableRequest {
            request_id: request.request.request_id.clone(),
            matcher: ErasureMatcher::from_request(&request.request),
        }],
        &[0; 32],
        RunProvenance::CommitRecord,
    )
    .await
    .expect("build the rewrite");
    (build.exemplars_kept, build.exemplars_dropped)
}

/// ADR-0716, layered amendment: a request erases every scalar sample of the
/// migrated series and one of the scalar input's three exemplars. The other two
/// move to the histogram build, and only the erased one counts as dropped. When
/// the series has no other build they are dropped with it.
///
/// The histogram part's time bounds are 2000 to 2079. A query around the moved
/// exemplar at 2010 finds it. A query around the one at 1500 does not, because
/// the catalog prunes the part; a query that overlaps the bounds returns both.
#[tokio::test]
async fn erasure_moves_an_unerased_exemplar_to_a_surviving_build_when_its_own_kind_is_fully_erased()
{
    let id = id_of(MIGRATED);
    for migrated in [false, true] {
        let second = if migrated {
            histograms(MIGRATED, hist_run_of(2_000, 80))
        } else {
            scalars(CONTROL, run_of(2_000, 80))
        };
        let mut flushes = vec![
            Flush::of(vec![scalars(MIGRATED, run_of(1_000, 120))]),
            Flush::of(vec![second]),
        ];
        flushes[0].exemplars = [1_050, 1_500, 2_010]
            .map(|ts| exemplar(MIGRATED, ts))
            .to_vec();
        let store = Arc::new(MemoryStore::new());
        seed_flushes(store.as_ref(), &flushes).await;
        assert_eq!(
            exemplars_in_window(&store, 0, 3_000).await,
            vec![(id, 1_050), (id, 1_500), (id, 2_010)]
        );

        let request = erasure(MIGRATED, 1, 1_200);
        assert_eq!(
            exemplar_disposition(store.as_ref(), &request).await,
            if migrated { (2, 1) } else { (0, 3) },
            "(kept, dropped), migrated={migrated}"
        );
        let (parts, dropped) = erase(store.as_ref(), &request).await;
        assert_eq!(dropped, 120, "migrated={migrated}");
        assert_eq!(parts.len(), 1, "one build of each series survives");
        assert_eq!(parts[0].event_bounds, (2_000, 2_079));

        let found = |all: Vec<(SeriesId, i64)>| if migrated { all } else { Vec::new() };
        assert_eq!(parts[0].exemplars, found(vec![(id, 1_500), (id, 2_010)]));
        assert_eq!(
            exemplars_in_window(&store, 0, 3_000).await,
            found(vec![(id, 1_500), (id, 2_010)])
        );
        assert_eq!(
            exemplars_in_window(&store, 2_005, 2_015).await,
            found(vec![(id, 2_010)])
        );
        assert_eq!(exemplars_in_window(&store, 1_400, 1_600).await, vec![]);
    }
}

/// `n` series that each change kind between two inputs: two scalar samples and
/// one histogram sample. Every second series starts as a histogram, so neither
/// input holds one kind only.
fn many_migrated(n: usize) -> Vec<Flush> {
    let mut flushes = vec![Flush::default(), Flush::default()];
    for i in 0..n {
        let name = format!("migrated_{i}");
        let histogram_input = usize::from(i % 2 == 0);
        flushes[1 - histogram_input]
            .series
            .push(scalars(&name, run_of(1_000, 2)));
        flushes[histogram_input]
            .series
            .push(histograms(&name, hist_run_of(2_000, 1)));
    }
    flushes
}

fn kind_byte(kind: ValueKind) -> u8 {
    kind.to_byte()
}

/// The builds of all `parts` are in (layer, series id) order, strictly
/// ascending across part boundaries, and no part holds builds of two layers. A
/// build's layer is the number of builds of its series with a lower kind byte.
/// Returns the number of layers.
fn assert_layered(parts: &[Part]) -> usize {
    let mut kinds: BTreeMap<[u8; 16], BTreeSet<u8>> = BTreeMap::new();
    for e in parts.iter().flat_map(|p| &p.entries) {
        kinds.entry(e.id.0).or_default().insert(kind_byte(e.kind));
    }
    let layer = |e: &Entry| kinds[&e.id.0].range(..kind_byte(e.kind)).count();
    let order: Vec<(usize, [u8; 16])> = parts
        .iter()
        .flat_map(|p| &p.entries)
        .map(|e| (layer(e), e.id.0))
        .collect();
    assert!(order.windows(2).all(|w| w[0] < w[1]), "{order:?}");
    for part in parts {
        let layers: BTreeSet<usize> = part.entries.iter().map(layer).collect();
        assert_eq!(layers.len(), 1, "a part holds builds of one layer");
    }
    kinds.values().map(BTreeSet::len).max().unwrap_or(0)
}

/// Both parts of a bucket of 500 migrated series: every series once in its
/// scalar kind, then every series once in its histogram kind.
fn assert_two_full_layers(parts: &[Part]) {
    let shape: Vec<(BTreeSet<u8>, usize, u64)> = parts
        .iter()
        .map(|p| {
            let kinds = p.kinds().into_iter().map(kind_byte).collect();
            (kinds, p.entries.len(), p.sample_count)
        })
        .collect();
    assert_eq!(
        shape,
        vec![
            (BTreeSet::from([0]), 500, 1_000),
            (BTreeSet::from([1]), 500, 500)
        ]
    );
    assert_eq!(assert_layered(parts), 2);
}

/// 500 migrated series force one boundary, between the two layers, not one per
/// series.
#[tokio::test]
async fn compaction_of_many_migrated_series_forces_one_boundary_per_layer() {
    let store = MemoryStore::new();
    let flushes = many_migrated(500);
    assert_eq!(seed_flushes(&store, &flushes).await, 1_500);
    let config = CompactorConfig::default();
    let parts = compact(&store, &config).await.expect("compaction");

    let stored: u64 = parts.iter().map(|p| p.object_size).sum();
    assert!(
        stored < config.max_l1_part_bytes,
        "the sizes alone need one part"
    );
    assert_two_full_layers(&parts);
    assert_eq!(output_multiset(&parts), input_multiset(&flushes));
}

/// The same bound on the erasure rewrite, which has no size-driven boundary.
#[tokio::test]
async fn erasure_over_many_migrated_series_writes_one_part_per_layer() {
    let store = MemoryStore::new();
    let mut flushes = many_migrated(500);
    let survivors = input_multiset(&flushes);
    flushes[0].series.push(scalars(VICTIM, run_of(1_000, 30)));
    assert_eq!(seed_flushes(&store, &flushes).await, 1_530);

    let (parts, dropped) = erase(&store, &erasure(VICTIM, 0, 0)).await;
    assert_eq!(dropped, 30);
    assert_two_full_layers(&parts);
    assert_eq!(output_multiset(&parts), survivors);
}

/// One generated series: samples and exemplars per input, the input its second
/// kind starts at (`None` when it never migrates), and whether it starts as a
/// histogram. An input without samples of the series carries none of its
/// exemplars either, since an exemplar names a series of its own object.
#[derive(Debug, Clone)]
struct GenSeries {
    counts: Vec<usize>,
    exemplars: Vec<usize>,
    switch_at: Option<usize>,
    histogram_first: bool,
}

fn gen_series(inputs: usize) -> impl Strategy<Value = GenSeries> {
    (
        prop::collection::vec(0usize..5, inputs),
        prop::collection::vec(0usize..3, inputs),
        prop::option::of(1..inputs),
        any::<bool>(),
    )
        .prop_map(|(mut counts, exemplars, switch_at, histogram_first)| {
            if let Some(at) = switch_at {
                // A migration needs a sample on each side of the switch.
                counts[at - 1] = counts[at - 1].max(1);
                counts[at] = counts[at].max(1);
            }
            GenSeries {
                counts,
                exemplars,
                switch_at,
                histogram_first,
            }
        })
}

#[derive(Debug, Clone)]
struct GenCase {
    series: Vec<GenSeries>,
    inputs: usize,
    value_seed: u64,
    /// `None` keeps the default stored-size target, which never splits here.
    max_part_bytes: Option<u64>,
}

fn gen_case() -> impl Strategy<Value = GenCase> {
    (2usize..=4)
        .prop_flat_map(|inputs| {
            (
                prop::collection::vec(gen_series(inputs), 1..=8),
                Just(inputs),
                any::<u64>(),
                prop::option::of(1u64..4_096),
            )
        })
        .prop_map(|(mut series, inputs, value_seed, max_part_bytes)| {
            // Every input holds at least one series.
            for count in &mut series[0].counts {
                *count = (*count).max(1);
            }
            GenCase {
                series,
                inputs,
                value_seed,
                max_part_bytes,
            }
        })
}

/// The flushes of a case. Timestamps count up from 0 within each kind of each
/// series, so they never repeat within a kind and do repeat across the two. An
/// exemplar's timestamp is unique within its series, so it names its input.
fn flushes_of(case: &GenCase) -> Vec<Flush> {
    let mut flushes: Vec<Flush> = (0..case.inputs).map(|_| Flush::default()).collect();
    for (n, s) in case.series.iter().enumerate() {
        let name = format!("series_{n}");
        let mut next_ts = BTreeMap::from([(false, 0i64), (true, 0i64)]);
        for (input, &count) in s.counts.iter().enumerate() {
            if count == 0 {
                continue;
            }
            let switched = s.switch_at.is_some_and(|at| input >= at);
            let histogram = s.histogram_first != switched;
            let next = next_ts.get_mut(&histogram).unwrap();
            let first = *next;
            *next += count as i64;
            for k in 0..s.exemplars[input] {
                let ts = (input * 10 + k) as i64;
                flushes[input].exemplars.push(exemplar(&name, ts));
            }
            let samples = (first..*next).map(|ts| {
                // Any bit pattern is a legal scalar, NaN payloads included.
                let bits = blake3::hash(
                    &[
                        case.value_seed.to_le_bytes(),
                        (n as u64).to_le_bytes(),
                        ts.to_le_bytes(),
                    ]
                    .concat(),
                );
                let bits = u64::from_le_bytes(bits.as_bytes()[..8].try_into().unwrap());
                (ts, if histogram { bits >> 32 } else { bits })
            });
            flushes[input].series.push(if histogram {
                histograms(&name, samples)
            } else {
                scalars(&name, samples)
            });
        }
    }
    flushes
}

/// Each exemplar as `(series, ts_ns, kind byte)`, sorted, where the kind is
/// the one its input records for the series.
fn input_exemplars_by_kind(flushes: &[Flush]) -> Vec<([u8; 16], i64, u8)> {
    let mut out = Vec::new();
    for flush in flushes {
        for e in &flush.exemplars {
            let mut kinds = flush
                .series
                .iter()
                .filter(|s| s.series_id == e.series_id)
                .map(|s| match s.values {
                    SeriesValues::Scalar(_) => 0u8,
                    SeriesValues::Histogram(_) => 1,
                });
            let kind = kinds.next().expect("the input holds the series");
            assert_eq!(kinds.next(), None, "in one kind");
            out.push((e.series_id.0, e.ts_ns, kind));
        }
    }
    out.sort_unstable();
    out
}

/// Each exemplar as `(series, ts_ns, kind byte)`, sorted, where the kind is
/// that of the build it sits beside.
fn output_exemplars_by_kind(parts: &[Part]) -> Vec<([u8; 16], i64, u8)> {
    let mut out: Vec<_> = parts
        .iter()
        .flat_map(|p| p.exemplars.iter().map(move |e| (p, e)))
        .map(|(part, &(id, ts_ns))| {
            let entry = part.entries.iter().find(|e| e.id == id);
            let kind = kind_byte(entry.expect("the part holds the series").kind);
            (id.0, ts_ns, kind)
        })
        .collect();
    out.sort_unstable();
    out
}

/// `series` as delta: the same samples under the delta kind of their shape.
fn delta(mut series: SeriesInputV3) -> SeriesInputV3 {
    series.value_kind = match series.value_kind {
        ValueKind::Scalar => ValueKind::DeltaScalar,
        ValueKind::Histogram => ValueKind::DeltaHistogram,
        other => panic!("{other} is delta already"),
    };
    series
}

const DELTA: &str = "delta";
const DELTA_HIST: &str = "delta_hist";

/// Two RSEG 8 inputs holding all four kinds. [`MIGRATED`] is cumulative in the
/// first input and delta in the second, both scalar-shaped; every other series
/// keeps one kind.
fn four_kind_fixture() -> Vec<Flush> {
    let flush = |start: i64, migrated: SeriesInputV3| {
        Flush::of(vec![
            scalars(CONTROL, run_of(start, 5)),
            histograms(VICTIM, hist_run_of(start, 4)),
            delta(scalars(DELTA, run_of(start, 7))),
            delta(histograms(DELTA_HIST, hist_run_of(start, 3))),
            migrated,
        ])
    };
    vec![
        flush(1_000, scalars(MIGRATED, run_of(1_000, 6))),
        flush(2_000, delta(scalars(MIGRATED, run_of(2_000, 2)))),
    ]
}

/// Every sample as `(series, kind byte, point)`, sorted. Unlike [`Multiset`]
/// it tells a cumulative sample from a delta one.
type KindMultiset = Vec<([u8; 16], u8, Point)>;

fn input_kinds(flushes: &[Flush]) -> KindMultiset {
    let mut out: KindMultiset = flushes
        .iter()
        .flat_map(|f| &f.series)
        .flat_map(|s| {
            points_of(s)
                .into_iter()
                .map(|p| (s.series_id.0, s.value_kind.to_byte(), p))
        })
        .collect();
    out.sort_unstable();
    out
}

fn output_kinds(parts: &[Part]) -> KindMultiset {
    let mut out: KindMultiset = parts
        .iter()
        .flat_map(|p| &p.entries)
        .flat_map(|e| e.points.iter().map(|&p| (e.id.0, e.kind.to_byte(), p)))
        .collect();
    out.sort_unstable();
    out
}

/// The parts of [`four_kind_fixture`]: one layer of every series at its
/// lowest kind, then the delta build of [`MIGRATED`] on its own.
fn assert_four_kind_layers(parts: &[Part]) {
    let kinds: Vec<BTreeMap<[u8; 16], ValueKind>> = parts
        .iter()
        .map(|p| p.entries.iter().map(|e| (e.id.0, e.kind)).collect())
        .collect();
    assert_eq!(
        kinds,
        vec![
            BTreeMap::from([
                (id_of(CONTROL).0, ValueKind::Scalar),
                (id_of(VICTIM).0, ValueKind::Histogram),
                (id_of(DELTA).0, ValueKind::DeltaScalar),
                (id_of(DELTA_HIST).0, ValueKind::DeltaHistogram),
                (id_of(MIGRATED).0, ValueKind::Scalar),
            ]),
            BTreeMap::from([(id_of(MIGRATED).0, ValueKind::DeltaScalar)]),
        ]
    );
    assert_eq!(assert_layered(parts), 2);
}

/// A store at RSEG 8 active with [`four_kind_fixture`] seeded, and a config
/// writing what the store activates.
async fn four_kind_store() -> (Arc<MemoryStore>, Vec<Flush>, CompactorConfig) {
    let store = Arc::new(MemoryStore::new());
    let flushes = four_kind_fixture();
    let total = seed_flushes_at(store.as_ref(), &flushes, &[SegmentVersion::V8; 2]).await;
    assert_eq!(total, 46);
    activate_rseg(store.as_ref(), SegmentVersion::V8.number()).await;
    let config = compat_config(store.clone()).await;
    (store, flushes, config)
}

/// ADR-5698 decision 3: compaction writes each series under the kind its
/// inputs store, and a series that is cumulative in one input and delta in
/// the other becomes two builds in two layers, neither merged into the other.
#[tokio::test]
async fn compaction_keeps_each_series_value_kind_for_delta_kinds() {
    let (store, flushes, config) = four_kind_store().await;
    let parts = compact(store.as_ref(), &config).await.expect("compaction");
    assert_four_kind_layers(&parts);
    assert_eq!(sample_total(&parts), 46);
    assert_eq!(output_kinds(&parts), input_kinds(&flushes));
}

/// The L0 migration rewrites a bucket for its one input below 8, and carries
/// the delta kinds of the input already at 8. The re-encode of a compacted
/// part set does the same; its predecessor's parts hold RSEG 8 bytes recorded
/// at 7, which only a fixture can produce, so that they count as below target.
#[tokio::test]
async fn migrate_keeps_each_series_value_kind_for_delta_kinds() {
    let store = Arc::new(MemoryStore::new());
    let mut flushes = four_kind_fixture();
    flushes.push(Flush::of(vec![scalars(CONTROL, run_of(3_000, 5))]));
    let versions = [SegmentVersion::V8, SegmentVersion::V8, SegmentVersion::V7];
    assert_eq!(
        seed_flushes_at(store.as_ref(), &flushes, &versions).await,
        51
    );
    activate_rseg(store.as_ref(), SegmentVersion::V8.number()).await;
    let config = compat_config(store.clone()).await;
    let outcome = migrate_bucket_format(
        store.as_ref(),
        &FixedClock::new(sealed_now_ns()),
        &config,
        &bucket(),
        u32::from(SegmentVersion::V8.number()),
    )
    .await
    .expect("migrate");
    assert!(
        matches!(
            outcome,
            MigrateOutcome::Rewritten {
                publish: PublishOutcome::Published,
                ..
            }
        ),
        "{outcome:?}"
    );
    let records = record_keys(store.as_ref(), false).await;
    assert_eq!(records.len(), 1);
    let predecessor_key = records[0].clone();
    let mut rec =
        CompactionRecord::decode(get_full(store.as_ref(), &predecessor_key).await.as_ref())
            .unwrap();
    let parts = read_compaction(store.as_ref(), &rec).await;
    assert_four_kind_layers(&parts);
    assert_eq!(output_kinds(&parts), input_kinds(&flushes));

    for part in &mut rec.parts {
        assert_eq!(part.segment_format_version, 8);
        part.segment_format_version = 7;
    }
    store
        .put(
            &predecessor_key,
            record::encode_compaction(&rec),
            PutOptions::default(),
        )
        .await
        .expect("overwrite the fixture record");
    let outcome = reencode_compaction_parts(
        store.as_ref(),
        &FixedClock::new(sealed_now_ns() + 1_000),
        &config,
        &bucket(),
    )
    .await
    .expect("re-encode");
    assert!(
        matches!(
            outcome,
            ReencodeOutcome::Reencoded {
                publish: PublishOutcome::Published,
                ..
            }
        ),
        "{outcome:?}"
    );
    let successor_key = record_keys(store.as_ref(), false)
        .await
        .into_iter()
        .find(|k| *k != predecessor_key)
        .expect("a superseding record");
    let successor =
        CompactionRecord::decode(get_full(store.as_ref(), &successor_key).await.as_ref()).unwrap();
    assert_eq!(successor.superseded_record_key, predecessor_key);
    let parts = read_compaction(store.as_ref(), &successor).await;
    assert_four_kind_layers(&parts);
    assert_eq!(output_kinds(&parts), input_kinds(&flushes));
}

/// An erasure window that cuts into a delta series drops exactly the samples
/// inside it and keeps every other sample under its own kind.
#[tokio::test]
async fn erasure_rewrite_keeps_each_series_value_kind_for_delta_kinds() {
    let (store, flushes, config) = four_kind_store().await;
    // `run_of(1_000, 7)` starts at 1_000; the window ends before the second
    // input's run at 2_000 and after the first input's last sample.
    let first = &points_of(&flushes[0].series[2])[..];
    let Point::Scalar(cut, _) = first[3] else {
        panic!("a scalar series")
    };
    let (parts, dropped) = erase_with(store.as_ref(), &config, &erasure(DELTA, cut, 2_000)).await;
    assert_eq!(dropped, 4);
    assert_four_kind_layers(&parts);
    let survivors: KindMultiset = input_kinds(&flushes)
        .into_iter()
        .filter(|(id, _, p)| {
            let (Point::Scalar(ts, _) | Point::Histogram(ts, ..)) = *p;
            *id != id_of(DELTA).0 || !(cut..2_000).contains(&ts)
        })
        .collect();
    assert_eq!(survivors.len(), 42);
    assert_eq!(output_kinds(&parts), survivors);
}

proptest! {
    /// ADR-0716: over 2 to 4 inputs and 1 to 8 series with a random subset
    /// migrated, compaction publishes, conserves each kind's sample multiset
    /// exactly, puts every exemplar in the build of its source kind, emits the
    /// builds in layers, and no output object carries two entries for one series
    /// id. When the sizes force nothing there is one part per layer.
    ///
    /// The generator keeps the ADR's two constraints. One input holds one kind
    /// per series, since a migration is one kind up to an input and the other
    /// from it on. Same-kind timestamps are distinct within a series: of the
    /// ADR's two options this test generates distinct timestamps rather than
    /// deduplicating the expected multiset.
    #[test]
    fn prop_mixed_kind_compaction_conserves_per_kind_multisets(case in gen_case()) {
        let flushes = flushes_of(&case);
        let mut config = CompactorConfig::default();
        if let Some(bytes) = case.max_part_bytes {
            config.max_l1_part_bytes = bytes;
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        // `read_part` asserts the ids of each part are sorted and unique.
        let parts = runtime.block_on(async {
            let store = MemoryStore::new();
            seed_flushes(&store, &flushes).await;
            compact(&store, &config).await
        });
        let parts = match parts {
            Ok(parts) => parts,
            Err(e) => return Err(TestCaseError::fail(format!("compaction failed: {e}"))),
        };
        prop_assert_eq!(output_multiset(&parts), input_multiset(&flushes));
        prop_assert_eq!(
            output_exemplars_by_kind(&parts),
            input_exemplars_by_kind(&flushes)
        );
        assert_layered(&parts);

        let migrated = case.series.iter().filter(|s| s.switch_at.is_some()).count();
        let two_kinds: BTreeSet<_> = parts
            .iter()
            .flat_map(|p| &p.entries)
            .filter(|e| e.kind == ValueKind::Histogram)
            .map(|e| e.id.0)
            .filter(|id| {
                parts
                    .iter()
                    .flat_map(|p| &p.entries)
                    .any(|e| e.id.0 == *id && e.kind == ValueKind::Scalar)
            })
            .collect();
        prop_assert_eq!(two_kinds.len(), migrated);
        for id in &two_kinds {
            for part in &parts {
                let entries = part.entries.iter().filter(|e| e.id.0 == *id).count();
                prop_assert!(entries <= 1, "an object holds a migrated id in one kind");
            }
        }
        if case.max_part_bytes.is_none() {
            let mut kinds: BTreeMap<[u8; 16], BTreeSet<bool>> = BTreeMap::new();
            for (id, p) in input_multiset(&flushes) {
                kinds.entry(id).or_default().insert(is_scalar(&p));
            }
            let most = kinds.values().map(BTreeSet::len).max().unwrap_or(0);
            prop_assert_eq!(parts.len(), 1 + (most - 1), "one forced boundary per extra layer");
        }
    }
}
