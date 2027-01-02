//! The builder over objects of ravel-segment's writers. The comparison with a
//! query over objects of the ingest, compaction and erasure paths is
//! `crates/ravel-sim/tests/rollup_build_e2e.rs`: those crates depend on this
//! one.

#![allow(clippy::expect_used)]

use std::collections::BTreeMap;

use bytes::Bytes;
use proptest::prelude::*;
use ravel_commit::keys;
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_promql::hour_stats::{HOUR_NS, hour_of, hour_row};
use ravel_promql::series_merge::histogram_value_to_float;
use ravel_segment::{
    CompactionMetaV4, HistogramCounts, HistogramSample, HistogramSpan, HistogramValue,
    IngestBounds, ResetHint, RunInputV7, SampleProvenance, SegmentIdentity, SegmentVersion,
    SegmentWriter, SeriesInputV3, SeriesInputV7, SeriesValues, WrittenSegment, encode_run_v4,
};
use ravel_types::{Label, Sample, Signal};
use uuid::Uuid;

use super::rows::verify_part;
use super::*;
use crate::snapshot_format::PartSizeBound;
use crate::snapshot_format::{
    RollupFloatRow, RollupFloatSample, RollupHourRow, RollupHourRows, decode_rollup_part,
    encode_rollup_part, rollup_day_sources,
};

const DAY: u32 = 20_000;
const DAY_NS: i64 = DAY as i64 * 24 * HOUR_NS;
const TENANT: TenantHash = TenantHash([0x5a; 16]);
const WRITER: Uuid = Uuid::from_bytes([7; 16]);
/// The process that merged every compacted object.
const COMPACTOR: Uuid = Uuid::from_bytes([9; 16]);
const STALE: u64 = 0x7ff0_0000_0000_0002;
const LIMITS: RollupBuildLimits = RollupBuildLimits {
    max_part_bytes: 1 << 20,
    max_fetched_bytes: 1 << 30,
};

fn series_id(n: u8) -> SeriesId {
    SeriesId([n; 16])
}

fn labels(n: u8) -> LabelSet {
    let label = |name: &str, value: String| Label {
        name: name.to_string(),
        value,
    };
    LabelSet::new(vec![
        label("__name__", "requests".to_string()),
        label("series", format!("s{n}")),
    ])
    .expect("distinct names")
}

/// Float samples, each `ns` after the start of the day.
fn floats(samples: &[(i64, f64)]) -> SeriesValues {
    let sample = |&(ns, value): &(i64, f64)| Sample {
        ts_ns: DAY_NS + ns,
        value,
    };
    SeriesValues::Scalar(samples.iter().map(sample).collect())
}

/// An exponential histogram of `count` observations in one bucket.
fn histogram(count: u64) -> HistogramValue {
    HistogramValue {
        scale: 0,
        zero_threshold: 0.0,
        sum: Some(count as f64),
        custom_values: None,
        positive_spans: vec![HistogramSpan {
            offset: 1,
            length: 1,
        }],
        negative_spans: Vec::new(),
        counts: HistogramCounts::Int {
            zero_count: 0,
            count,
            positive: vec![count],
            negative: Vec::new(),
        },
        reset_hint: ResetHint::Unknown,
    }
}

fn histograms(samples: &[(i64, u64)]) -> SeriesValues {
    let sample = |&(ns, count): &(i64, u64)| HistogramSample {
        ts_ns: DAY_NS + ns,
        value: histogram(count),
    };
    SeriesValues::Histogram(samples.iter().map(sample).collect())
}

fn kind_of(values: &SeriesValues) -> ValueKind {
    match values {
        SeriesValues::Scalar(_) => ValueKind::Scalar,
        SeriesValues::Histogram(_) => ValueKind::Histogram,
    }
}

/// `(created_unix_ns, writer_epoch, writer_seq)`.
type Write = (i64, u64, u64);

/// A stored object and the snapshot entry that names it.
#[derive(Clone)]
struct Object {
    entry: SnapshotEntry,
    key: String,
    bytes: Bytes,
}

const INGEST: IngestBounds = IngestBounds {
    min_ingest_ts_ns: 0,
    max_ingest_ts_ns: 0,
};

fn object(level: u32, writer: Vec<u8>, write: Write, written: WrittenSegment) -> Object {
    let (created_unix_ns, writer_epoch, writer_seq) = write;
    let hash = written.summary.blake3;
    let hour = 24 * DAY + 3;
    let key = if level == 0 {
        keys::data_key(
            &TENANT,
            Signal::Metrics,
            0,
            WRITER,
            writer_epoch,
            writer_seq,
            &hash,
        )
    } else {
        let (inputs, content) = (hex::encode(&writer[..8]), hex::encode(&hash[..8]));
        keys::l1_part_key(&TENANT, Signal::Metrics, 0, hour, &inputs, 0, &content)
    };
    Object {
        entry: SnapshotEntry {
            level,
            shard: 0,
            ingest_hour_bucket: hour,
            writer_id: writer,
            writer_epoch,
            writer_seq,
            content_hash: hash.to_vec(),
            object_size: written.bytes.len() as u64,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            created_unix_ns,
            ..SnapshotEntry::default()
        },
        key: key.expect("key"),
        bytes: written.bytes,
    }
}

fn l0_of_kinds(write: Write, series: Vec<(u8, ValueKind, SeriesValues)>) -> Object {
    let series = series
        .into_iter()
        .map(|(n, value_kind, values)| SeriesInputV3 {
            series_id: series_id(n),
            labels: labels(n),
            value_kind,
            values,
        });
    let identity = SegmentIdentity {
        tenant_hash: TENANT.0,
        shard: 0,
        writer_id: WRITER.to_string(),
        writer_epoch: write.1,
        writer_seq: write.2,
    };
    // Version 8 is the first that holds delta kinds.
    let written = SegmentWriter::write_histograms_with_exemplars_at(
        SegmentVersion::V8,
        series.collect(),
        identity,
        INGEST,
        Vec::new(),
    );
    object(
        0,
        WRITER.as_bytes().to_vec(),
        write,
        written.expect("write"),
    )
}

fn l0(write: Write, series: Vec<(u8, SeriesValues)>) -> Object {
    let with_kind = |(n, values)| (n, kind_of(&values), values);
    l0_of_kinds(write, series.into_iter().map(with_kind).collect())
}

/// One run of a compacted object: its `RunEntry` values, its samples in time
/// order, and their own provenance, if any.
struct Run {
    write: Write,
    values: SeriesValues,
    provenance: Option<Vec<SampleProvenance>>,
}

fn l1(inputs: u8, series: Vec<(u8, Vec<Run>)>) -> Object {
    let series = series.into_iter().map(|(n, runs)| SeriesInputV7 {
        series_id: series_id(n),
        labels: labels(n),
        value_kind: kind_of(&runs[0].values),
        runs: runs
            .into_iter()
            .map(|run| {
                let (created, epoch, seq) = run.write;
                RunInputV7 {
                    run: encode_run_v4(&series_id(n), created, epoch, seq, &run.values)
                        .expect("encode"),
                    provenance: run.provenance,
                }
            })
            .collect(),
    });
    let identity = SegmentIdentity {
        tenant_hash: TENANT.0,
        shard: 0,
        writer_id: COMPACTOR.to_string(),
        writer_epoch: 0,
        writer_seq: 0,
    };
    let meta = CompactionMetaV4 {
        ingest_hour_bucket: 24 * DAY + 3,
        input_set_hash: [inputs; 32],
        part_index: 0,
        level: 1,
    };
    let written = SegmentWriter::write_v7_with_provenance(
        series.collect(),
        identity,
        INGEST,
        meta,
        Vec::new(),
    );
    // A compaction record's time, later than every write.
    object(
        1,
        vec![inputs; 32],
        (i64::MAX, 0, 0),
        written.expect("write"),
    )
}

async fn store_of(objects: &[Object]) -> MemoryStore {
    let store = MemoryStore::new();
    for object in objects {
        store
            .put(&object.key, object.bytes.clone(), Default::default())
            .await
            .expect("put");
    }
    store
}

fn entries(objects: &[Object]) -> Vec<SnapshotEntry> {
    objects.iter().map(|object| object.entry.clone()).collect()
}

async fn build_from(
    store: &dyn ObjectStoreBackend,
    entries: &[SnapshotEntry],
    limits: RollupBuildLimits,
) -> Result<RollupDayBuild, RollupBuildError> {
    let budget = Arc::new(MemoryBudget::new(1 << 30));
    let part = SnapshotPartRef::default();
    let built = build_rollup_day(store, &budget, &TENANT, DAY, [(&part, entries)], limits).await;
    let held = match &built {
        Ok(RollupDayBuild::Built(built)) => built.cost.encoded_bytes,
        _ => 0,
    };
    assert_eq!(budget.reserved(), held, "only the parts stay charged");
    built
}

async fn build_day(objects: &[Object]) -> Box<BuiltRollupDay> {
    let store = store_of(objects).await;
    match build_from(&store, &entries(objects), LIMITS).await {
        Ok(RollupDayBuild::Built(built)) => built,
        other => panic!("not built: {other:?}"),
    }
}

async fn not_built(
    objects: &[Object],
    limits: RollupBuildLimits,
) -> (RollupNotBuilt, RollupBuildCost) {
    let store = store_of(objects).await;
    match build_from(&store, &entries(objects), limits).await {
        Ok(RollupDayBuild::NotBuilt { reason, cost }) => (reason, cost),
        other => panic!("not refused: {other:?}"),
    }
}

fn stored_series(parts: &[EncodedRollupPart]) -> BTreeMap<SeriesId, RollupHourRows> {
    let mut out = BTreeMap::new();
    for part in parts {
        for series in decode_rollup_part(&part.bytes).expect("decode").series {
            let known = out.insert(series.series.series_id, series.hours);
            assert!(known.is_none(), "a series is in one part");
        }
    }
    out
}

fn float_row(rows: &RollupHourRows, hour: usize) -> RollupFloatRow {
    match &rows[hour] {
        Some(RollupHourRow::Float(row)) => *row,
        other => panic!("hour {hour} holds {other:?}"),
    }
}

#[tokio::test]
async fn a_day_with_a_delta_series_is_not_built() {
    let hour = HOUR_NS;
    for (kind, values, other_day) in [
        (ValueKind::DeltaScalar, floats(&[(1, 1.0)]), false),
        (ValueKind::DeltaHistogram, histograms(&[(1, 1)]), false),
        // The delta samples are all of the day before. Its object is a source.
        (ValueKind::DeltaScalar, floats(&[(-hour, 1.0)]), true),
    ] {
        let mut series = vec![(1, ValueKind::Scalar, floats(&[(1, 1.0)]))];
        series.push((2, kind, values));
        let object = l0_of_kinds((1, 1, 1), series);
        let (reason, cost) = not_built(&[object], LIMITS).await;
        let series_id = series_id(2);
        assert_eq!(
            reason,
            RollupNotBuilt::DeltaSeries { series_id, kind },
            "other day: {other_day}"
        );
        assert_eq!((cost.gets, cost.series), (1, 0));
    }
}

#[tokio::test]
async fn a_day_above_the_fetch_ceiling_is_not_built_and_reads_nothing() {
    let objects = [
        l0((1, 1, 1), vec![(1, floats(&[(1, 1.0)]))]),
        l0((1, 1, 2), vec![(1, floats(&[(2, 1.0)]))]),
    ];
    let needed = objects.iter().map(|o| o.bytes.len() as u64).sum::<u64>();
    let limits = |max_fetched_bytes| RollupBuildLimits {
        max_fetched_bytes,
        ..LIMITS
    };
    let (reason, cost) = not_built(&objects, limits(needed - 1)).await;
    let ceiling = needed - 1;
    assert_eq!(reason, RollupNotBuilt::FetchCeiling { needed, ceiling });
    assert_eq!(cost, RollupBuildCost::default());

    let store = store_of(&objects).await;
    let built = build_from(&store, &entries(&objects), limits(needed)).await;
    assert!(matches!(built, Ok(RollupDayBuild::Built(_))), "{built:?}");
}

/// The fold's own test (`fold/rollup_carry.rs`, `day_drop`): a retired hour in
/// the ingest-hour range of the sources, both ends included, and in no other.
#[tokio::test]
async fn a_day_with_a_retired_hour_in_its_source_range_is_not_built() {
    let objects = [
        l0((1, 1, 1), vec![(1, floats(&[(1, 1.0)]))]),
        l0((1, 1, 2), vec![(1, floats(&[(2, 1.0)]))]),
    ];
    let store = store_of(&objects).await;
    let mut entries = entries(&objects);
    let (low, high) = (24 * DAY + 3, 24 * DAY + 7);
    entries[0].ingest_hour_bucket = low;
    entries[1].ingest_hour_bucket = high;
    let budget = Arc::new(MemoryBudget::new(1 << 30));
    // The retired hour is of another part than the sources, so it takes no
    // source away and the range stays the same.
    for hour in [low - 1, low, low + 1, high, high + 1] {
        let sources = SnapshotPartRef::default();
        let retired = SnapshotPartRef {
            retired_hours: vec![hour],
            ..SnapshotPartRef::default()
        };
        let parts = [(&sources, entries.as_slice()), (&retired, &[][..])];
        let built = build_rollup_day(&store, &budget, &TENANT, DAY, parts, LIMITS).await;
        if (low..=high).contains(&hour) {
            let Ok(RollupDayBuild::NotBuilt { reason, cost }) = built else {
                panic!("hour {hour}: {built:?}");
            };
            assert_eq!(reason, RollupNotBuilt::RetiredHour { hour });
            assert_eq!(cost, RollupBuildCost::default(), "decided before a GET");
        } else {
            assert!(
                matches!(built, Ok(RollupDayBuild::Built(_))),
                "hour {hour}: {built:?}"
            );
        }
    }
}

#[tokio::test]
async fn a_day_with_no_source_or_no_row_is_not_built() {
    let day_before = l0((1, 1, 1), vec![(1, floats(&[(0, 1.0)]))]);
    assert_eq!(not_built(&[], LIMITS).await.0, RollupNotBuilt::NoSource);
    let (reason, cost) = not_built(&[day_before], LIMITS).await;
    assert_eq!((reason, cost.gets), (RollupNotBuilt::NoSource, 0));

    let marker = l0((1, 1, 1), vec![(1, floats(&[(5, f64::from_bits(STALE))]))]);
    let (reason, cost) = not_built(&[marker], LIMITS).await;
    assert_eq!((reason, cost.samples_decoded), (RollupNotBuilt::NoRows, 1));

    // Bounds that overlap the day over samples that do not lie in it.
    let around = floats(&[(-5, 1.0), (24 * HOUR_NS + 5, 1.0)]);
    let (reason, cost) = not_built(&[l0((1, 1, 1), vec![(1, around)])], LIMITS).await;
    assert_eq!((reason, cost.samples_decoded), (RollupNotBuilt::NoRows, 2));
}

/// A count above `u32::MAX` needs that many samples, so the row is given to
/// the step that stores rows.
#[test]
fn a_count_above_four_bytes_is_a_reason_not_to_build() {
    let sample = |ns| RollupFloatSample {
        ts_ns: DAY_NS + ns,
        value: 1.0,
    };
    let too_many = u64::from(u32::MAX) + 1;
    let row = |sample_count, changes| RollupFloatRow {
        sample_count,
        resets: 0,
        changes,
        min: 1.0,
        max: 1.0,
        first: sample(1),
        last: sample(3),
        second_last: Some(sample(2)),
        reset_correction: 0.0,
    };
    let push = |row| {
        let budget = Arc::new(MemoryBudget::unlimited());
        let mut writer = PartWriter::new(&budget, empty_part(), LIMITS.max_part_bytes);
        let mut hours = RollupHourRows::default();
        hours[0] = Some(RollupHourRow::Float(row));
        let series = RollupSeries {
            series_id: series_id(9),
            labels: labels(9),
        };
        writer.push(RollupSeriesRows { series, hours }, &mut Default::default())
    };
    assert!(push(row(too_many - 1, 0)).is_ok());
    match push(row(too_many, 0)) {
        Err(Stop::NotBuilt(reason)) => assert_eq!(
            reason,
            RollupNotBuilt::CountOutOfRange {
                series_id: series_id(9),
                field: "sample count",
                value: too_many,
            }
        ),
        Err(Stop::Failed(error)) => panic!("{error}"),
        Ok(()) => panic!("a count above 4 bytes was taken"),
    }
}

fn empty_part() -> RollupPart {
    RollupPart {
        tenant_hash: TENANT.0,
        day: DAY,
        min_ingest_hour: 1,
        max_ingest_hour: 1,
        hour_sources: vec![Vec::new(); 24],
        series: Vec::new(),
    }
}

#[tokio::test]
async fn a_part_that_decodes_to_other_rows_is_an_error() {
    let built = build_day(&[l0((1, 1, 1), vec![(1, floats(&[(1, 0.0)]))])]).await;
    let part = decode_rollup_part(&built.parts[0].bytes).expect("decode");
    assert!(verify_part(&part, &built.parts[0]).is_ok());

    let mut other = part;
    let Some(RollupHourRow::Float(row)) = &mut other.series[0].hours[0] else {
        panic!("a float row");
    };
    row.min = -0.0;
    let error = verify_part(&other, &built.parts[0]).expect_err("other bits");
    assert!(
        matches!(error, RollupBuildError::RoundTrip { .. }),
        "{error}"
    );
}

#[tokio::test]
async fn a_source_that_does_not_match_its_entry_is_an_error() {
    let good = l0((1, 1, 1), vec![(1, floats(&[(1, 1.0), (7, 2.0)]))]);
    let other = l0((1, 1, 1), vec![(1, floats(&[(1, 1.0), (7, 3.0)]))]);
    let outcome = async |stored: &Object, entry: SnapshotEntry| {
        let object = Object {
            key: good.key.clone(),
            ..stored.clone()
        };
        let store = store_of(&[object]).await;
        build_from(&store, &[entry], LIMITS)
            .await
            .expect_err("refused")
    };
    let entry = |change: fn(&mut SnapshotEntry)| {
        let mut entry = good.entry.clone();
        change(&mut entry);
        entry
    };

    // Another write's bytes of the same length under the entry's key.
    assert_eq!(good.bytes.len(), other.bytes.len());
    let error = outcome(&other, good.entry.clone()).await;
    assert!(
        matches!(error, RollupBuildError::ContentHashMismatch { .. }),
        "{error}"
    );

    let error = outcome(&good, entry(|e| e.object_size += 1)).await;
    assert!(
        matches!(
            error,
            RollupBuildError::EntryMismatch {
                field: "object size",
                ..
            }
        ),
        "{error}"
    );
    for narrow in [
        entry(|e| e.min_event_ts_ns += 1),
        entry(|e| e.max_event_ts_ns -= 1),
    ] {
        let error = outcome(&good, narrow).await;
        assert!(
            matches!(
                error,
                RollupBuildError::EntryMismatch {
                    field: "event-time bounds",
                    ..
                }
            ),
            "{error}"
        );
    }

    // The object of another sequence number, and of another tenant.
    let object = |tenant: [u8; 16], writer_seq| {
        let identity = SegmentIdentity {
            tenant_hash: tenant,
            shard: 0,
            writer_id: WRITER.to_string(),
            writer_epoch: 1,
            writer_seq,
        };
        let input = SeriesInputV3 {
            series_id: series_id(1),
            labels: labels(1),
            value_kind: ValueKind::Scalar,
            values: floats(&[(1, 1.0)]),
        };
        let written = SegmentWriter::write_histograms(vec![input], identity, INGEST);
        let mut object = good.clone();
        object.bytes = written.expect("write").bytes;
        object
    };
    let error = outcome(&object(TENANT.0, 2), good.entry.clone()).await;
    assert!(matches!(error, RollupBuildError::Source { .. }), "{error}");
    let error = outcome(&object([1; 16], 1), good.entry.clone()).await;
    assert!(
        matches!(error, RollupBuildError::IsolationBreach { .. }),
        "{error}"
    );

    let mut cut = good.clone();
    cut.bytes = good.bytes.slice(..good.bytes.len() - 1);
    let error = outcome(&cut, good.entry.clone()).await;
    assert!(matches!(error, RollupBuildError::Source { .. }), "{error}");
}

#[tokio::test]
async fn entries_that_disagree_about_one_object_are_an_error() {
    let object = l0((1, 1, 1), vec![(1, floats(&[(1, 1.0)]))]);
    let store = store_of(std::slice::from_ref(&object)).await;
    let mut later = object.entry.clone();
    later.ingest_hour_bucket += 2;
    let pair = [later.clone(), object.entry.clone()];
    let Ok(RollupDayBuild::Built(built)) = build_from(&store, &pair, LIMITS).await else {
        panic!("one write listed twice builds");
    };
    assert_eq!(built.cost.gets, 1);
    let hour = object.entry.ingest_hour_bucket;
    let range = (built.day.min_ingest_hour, built.day.max_ingest_hour);
    assert_eq!(range, (hour, hour + 2));

    later.created_unix_ns += 1;
    let error = build_from(&store, &[later, object.entry], LIMITS).await;
    let error = error.expect_err("two priorities for one object");
    assert!(
        matches!(error, RollupBuildError::EntriesDisagree { .. }),
        "{error}"
    );
}

#[tokio::test]
async fn one_series_id_with_two_label_sets_is_an_error() {
    let mut objects = vec![l0((1, 1, 1), vec![(1, floats(&[(1, 1.0)]))])];
    let identity = SegmentIdentity {
        tenant_hash: TENANT.0,
        shard: 0,
        writer_id: WRITER.to_string(),
        writer_epoch: 1,
        writer_seq: 2,
    };
    let input = SeriesInputV3 {
        series_id: series_id(1),
        labels: labels(2),
        value_kind: ValueKind::Scalar,
        values: floats(&[(1, 1.0)]),
    };
    let written = SegmentWriter::write_histograms(vec![input], identity, INGEST);
    let writer = WRITER.as_bytes().to_vec();
    objects.push(object(0, writer, (1, 1, 2), written.expect("write")));
    let store = store_of(&objects).await;
    let error = build_from(&store, &entries(&objects), LIMITS).await;
    let error = error.expect_err("refused");
    assert!(
        matches!(error, RollupBuildError::LabelsDisagree { .. }),
        "{error}"
    );
}

#[tokio::test]
async fn a_failed_get_is_an_error() {
    let objects = [
        l0((1, 1, 1), vec![(1, floats(&[(1, 1.0)]))]),
        l0((1, 1, 2), vec![(1, floats(&[(2, 1.0)]))]),
    ];
    for (nth, fault, kind) in [
        (1, ScriptedFault::Timeout, FaultKind::Timeout),
        (2, ScriptedFault::NotFoundBlip, FaultKind::NotFoundBlip),
    ] {
        let rule = Rule::new(Op::Get, fault).with_occurrence(Occurrence::Nth(nth));
        let store = FaultStore::new(store_of(&objects).await, FaultPlan::empty().with_rule(rule));
        let error = build_from(&store, &entries(&objects), LIMITS).await;
        let error = error.expect_err("the GET failed");
        assert!(matches!(error, RollupBuildError::Store { .. }), "{error}");
        assert_eq!(store.fault_count(Op::Get, kind), 1, "GET {nth} failed");
    }

    // An object the store does not have.
    let store = store_of(&objects[..1]).await;
    let error = build_from(&store, &entries(&objects), LIMITS).await;
    let error = error.expect_err("missing object");
    assert!(matches!(error, RollupBuildError::Store { .. }), "{error}");
}

#[tokio::test]
async fn a_refused_reservation_is_an_error() {
    let objects = [
        l0((1, 1, 1), vec![(1, floats(&[(1, 1.0), (2, 2.0)]))]),
        l1(3, vec![(1, vec![provenance_run()])]),
    ];
    let store = store_of(&objects).await;
    let entries = entries(&objects);
    let part = SnapshotPartRef::default();
    // Every limit below what the build needs refuses it, at whichever
    // reservation comes first.
    let mut limit = 0;
    let mut refused = 0;
    loop {
        let budget = Arc::new(MemoryBudget::new(limit));
        let parts = [(&part, entries.as_slice())];
        let built = build_rollup_day(&store, &budget, &TENANT, DAY, parts, LIMITS).await;
        match built {
            Err(RollupBuildError::Memory(exhausted)) => {
                assert_eq!(exhausted.limit, limit);
                assert_eq!(budget.reserved(), 0);
                refused += 1;
                limit = exhausted.reserved + exhausted.requested;
            }
            Ok(RollupDayBuild::Built(_)) => break,
            other => panic!("{other:?}"),
        }
    }
    assert!(refused > 5, "refused {refused} times");
}

/// Two samples, the second ranked by a write of its own.
fn provenance_run() -> Run {
    let key = |created_unix_ns, writer_seq| SampleProvenance {
        created_unix_ns,
        writer_epoch: 1,
        writer_seq,
        in_page_index: 0,
    };
    Run {
        write: (10, 1, 1),
        values: floats(&[(1, 10.0), (2, 20.0)]),
        provenance: Some(vec![key(10, 1), key(30, 3)]),
    }
}

/// One compacted object holds a series of two runs, the first with a
/// provenance column and the second without, beside an L0 object between them
/// in time. Each run is ranked from its own source.
#[tokio::test]
async fn a_run_with_a_provenance_column_beside_one_without() {
    let compacted = l1(
        3,
        vec![(
            1,
            vec![
                provenance_run(),
                Run {
                    write: (25, 1, 5),
                    values: floats(&[(3, 30.0), (4, 40.0)]),
                    provenance: None,
                },
            ],
        )],
    );
    // Written at 20: loses to the column's 30 at 2 and to the run's 25 at 3
    // and 4, beats the column's 10 at 1. Under the first run's own write, 10,
    // it wins at 2 as well, and its 50.0 there is the maximum.
    let late = floats(&[(1, 1.0), (2, 50.0), (3, 3.0), (4, 4.0)]);
    let built = build_day(&[compacted, l0((20, 1, 9), vec![(1, late)])]).await;
    let row = float_row(&stored_series(&built.parts)[&series_id(1)], 0);
    assert_eq!(row.sample_count, 4);
    let values = [row.first.value, row.min, row.max, row.last.value];
    assert_eq!(values, [1.0, 1.0, 40.0, 40.0]);
    let second_last = row.second_last.expect("four samples");
    assert_eq!((second_last.value, row.resets, row.changes), (30.0, 0, 3));
}

#[tokio::test]
async fn parts_are_cut_at_the_byte_ceiling_and_never_inside_a_series() {
    let hourly = |n: u8, hours: i64| {
        let samples: Vec<_> = (0..hours).map(|h| (h * HOUR_NS + 1, 1.0)).collect();
        (n, floats(&samples))
    };
    // Series 5 alone is larger than the ceiling below.
    let series = (1..=9).map(|n| hourly(n, if n == 5 { 24 } else { 2 }));
    let objects = [l0((1, 1, 1), series.collect())];
    let store = store_of(&objects).await;
    let whole = build_day(&objects).await;
    assert_eq!(whole.parts.len(), 1);
    let max_part_bytes = 1_800;
    let limits = RollupBuildLimits {
        max_part_bytes,
        ..LIMITS
    };
    let build = async || match build_from(&store, &entries(&objects), limits).await {
        Ok(RollupDayBuild::Built(built)) => built,
        other => panic!("not built: {other:?}"),
    };
    let cut = build().await;
    let ids = |part: &EncodedRollupPart| -> Vec<u8> {
        let series = decode_rollup_part(&part.bytes).expect("decode").series;
        series.iter().map(|s| s.series.series_id.0[0]).collect()
    };
    let held: Vec<Vec<u8>> = cut.parts.iter().map(ids).collect();
    assert_eq!(
        held,
        [vec![1, 2, 3], vec![4], vec![5], vec![6, 7, 8], vec![9]]
    );
    for (part, ids) in cut.parts.iter().zip(&held) {
        let within = part.bytes.len() as u64 <= max_part_bytes;
        assert_eq!(within, *ids != [5], "{ids:?}: {}", part.bytes.len());
    }
    assert_eq!(stored_series(&cut.parts), stored_series(&whole.parts));
    assert_eq!(cut.cost.series, 9);
    let refs: Vec<_> = cut.parts.iter().map(|part| part.part_ref.clone()).collect();
    assert_eq!(cut.day.parts, refs);
    assert_eq!(build().await.parts, cut.parts);
}

/// The size bound is not below the encoded size, and above it by the header's
/// varints and string references only.
#[test]
fn the_size_bound_covers_the_encoded_part() {
    let mut part = empty_part();
    let mut bound = PartSizeBound::new(&part);
    for n in 0..=255u8 {
        let mut hours = RollupHourRows::default();
        hours[usize::from(n) % 24] = Some(RollupHourRow::MixedKinds);
        let series = RollupSeries {
            series_id: series_id(n),
            labels: labels(n),
        };
        let series = RollupSeriesRows { series, hours };
        assert!(bound.try_add(&series, u64::MAX).expect("size"));
        part.series.push(series);
        let encoded = encode_rollup_part(&part).expect("encode").bytes.len() as u64;
        let slack = 64 + 4 * part.series.len() as u64;
        let range = encoded..=encoded + slack;
        assert!(
            range.contains(&bound.bytes()),
            "{n}: {} {range:?}",
            bound.bytes()
        );
    }
}

#[tokio::test]
async fn the_cost_of_a_build_is_exact() {
    let marker = f64::from_bits(STALE);
    let hour = HOUR_NS;
    let first = l0(
        (1, 1, 1),
        vec![
            // One sample of the day before, two in hour 0, one in hour 1.
            (1, floats(&[(0, 9.0), (1, 1.0), (2, 2.0), (hour + 1, 3.0)])),
            (2, histograms(&[(1, 1), (2, 2)])),
            // Nothing left of it.
            (3, floats(&[(1, marker)])),
            (4, floats(&[(5, 1.0)])),
        ],
    );
    let second = l0(
        (2, 1, 2),
        vec![
            // The first repeats a timestamp of the other object.
            (1, floats(&[(2, 4.0), (3, 5.0)])),
            (4, histograms(&[(6, 1)])),
        ],
    );
    let objects = [first, second];
    let built = build_day(&objects).await;
    let encoded = built.parts.iter().map(|p| p.bytes.len() as u64).sum();
    let fetched = objects.iter().map(|o| o.bytes.len() as u64).sum();
    assert_eq!(
        built.cost,
        RollupBuildCost {
            gets: 2,
            fetched_bytes: fetched,
            samples_decoded: 4 + 2 + 1 + 1 + 2 + 1,
            series: 3,
            float_rows: 2,
            histogram_rows: 1,
            mixed_rows: 1,
            encoded_bytes: encoded,
        }
    );
}

#[tokio::test]
async fn the_day_s_digests_are_those_of_the_sources_it_read() {
    let hour = HOUR_NS;
    let objects = [
        l0((1, 1, 1), vec![(1, floats(&[(0, 1.0), (hour, 1.0)]))]),
        l0((1, 1, 2), vec![(1, floats(&[(1, 1.0), (30 * hour, 1.0)]))]),
        l0((1, 1, 3), vec![(1, floats(&[(-hour, 1.0), (0, 1.0)]))]),
    ];
    let built = build_day(&objects).await;
    let [a, b, _] = objects
        .each_ref()
        .map(|o| *blake3::hash(&o.bytes).as_bytes());
    let mut both = [a, b];
    both.sort_unstable();
    let part = decode_rollup_part(&built.parts[0].bytes).expect("decode");
    assert_eq!(part.hour_sources[0], both);
    for sources in &part.hour_sources[1..] {
        assert_eq!(*sources, [b]);
    }
    let digests = part
        .hour_sources
        .iter()
        .map(|sources| rollup_coverage_digest(sources).expect("ascending"));
    assert!(digests.eq(built.day.coverage_digests));
    assert_eq!(
        built.cost.gets, 2,
        "the third object ends at the day's start"
    );

    let part_ref = SnapshotPartRef::default();
    let entries = entries(&objects);
    let sources = rollup_day_sources(DAY, [(&part_ref, entries.as_slice())]);
    assert_eq!(sources.expect("sources").to_vec(), part.hour_sources);
}

/// Where a generated write is stored.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Layout {
    L0,
    /// A run of its own in a compacted object.
    Run,
    /// Merged into the run with a provenance column of a compacted object.
    Column,
}

#[derive(Debug, Clone)]
struct GeneratedWrite {
    layout: Layout,
    created: i64,
    epoch: u64,
    series: Vec<(u8, SeriesValues)>,
}

/// Timestamps on and beside the hour and day boundaries, and close enough
/// together that writes repeat them.
fn any_ts() -> impl Strategy<Value = i64> {
    let hour = prop_oneof![Just(-1i64), Just(0), Just(1), Just(2), Just(23), Just(24)];
    (hour, -2i64..4).prop_map(|(hour, ns)| DAY_NS + hour * HOUR_NS + ns)
}

fn any_float() -> impl Strategy<Value = f64> {
    prop_oneof![
        3 => (0u32..4).prop_map(f64::from),
        1 => Just(-0.0),
        2 => Just(f64::from_bits(STALE)),
        1 => (1u64..1 << 51).prop_map(|payload| f64::from_bits(0x7ff8 << 48 | payload)),
        1 => (1u64..4).prop_map(|payload| f64::from_bits(0xfff8 << 48 | payload)),
        1 => prop_oneof![Just(f64::INFINITY), Just(f64::NEG_INFINITY)],
        1 => any::<f64>(),
    ]
}

fn any_histogram() -> impl Strategy<Value = HistogramValue> {
    let hint = prop_oneof![
        Just(ResetHint::Unknown),
        Just(ResetHint::Yes),
        Just(ResetHint::No),
        Just(ResetHint::Gauge)
    ];
    let schema = prop_oneof![
        Just(None),
        Just(Some(vec![1.0, 2.0])),
        Just(Some(vec![1.0, 3.0]))
    ];
    (0u64..4, -1i32..3, 0i32..3, schema, hint, any_float()).prop_map(
        |(count, scale, offset, custom_values, reset_hint, sum)| HistogramValue {
            scale: if custom_values.is_some() { -53 } else { scale },
            positive_spans: vec![HistogramSpan {
                offset: if custom_values.is_some() { 0 } else { offset },
                length: 2,
            }],
            counts: HistogramCounts::Int {
                zero_count: 0,
                count: count + 1,
                positive: vec![count, 1],
                negative: Vec::new(),
            },
            custom_values,
            sum: Some(sum),
            reset_hint,
            ..histogram(0)
        },
    )
}

fn any_values() -> impl Strategy<Value = SeriesValues> {
    let floats = prop::collection::vec((any_ts(), any_float()), 1..8).prop_map(|samples| {
        let sample = |(ts_ns, value)| Sample { ts_ns, value };
        SeriesValues::Scalar(samples.into_iter().map(sample).collect())
    });
    let histograms = prop::collection::vec((any_ts(), any_histogram()), 1..6).prop_map(|samples| {
        let sample = |(ts_ns, value)| HistogramSample { ts_ns, value };
        SeriesValues::Histogram(samples.into_iter().map(sample).collect())
    });
    prop_oneof![2 => floats, 1 => histograms].prop_map(|mut values| {
        match &mut values {
            SeriesValues::Scalar(v) => v.sort_by_key(|s| s.ts_ns),
            SeriesValues::Histogram(v) => v.sort_by_key(|s| s.ts_ns),
        }
        values
    })
}

fn any_write() -> impl Strategy<Value = GeneratedWrite> {
    let layout = prop_oneof![Just(Layout::L0), Just(Layout::Run), Just(Layout::Column)];
    let series = prop::collection::btree_map(1u8..4, any_values(), 1..4);
    (layout, 0i64..3, 1u64..3, series).prop_map(|(layout, created, epoch, series)| GeneratedWrite {
        layout,
        created,
        epoch,
        series: series.into_iter().collect(),
    })
}

/// The objects of `writes`: one per L0 write, and one compacted object for
/// each value kind of the others, since a series has one kind in an object.
/// The sequence number of a write is its position.
fn objects_of(writes: &[GeneratedWrite]) -> Vec<Object> {
    let mut objects = Vec::new();
    let mut compacted = [BTreeMap::<u8, Vec<Run>>::new(), BTreeMap::new()];
    let mut merged = BTreeMap::<(u8, bool), Vec<(SampleProvenance, i64, SeriesValues)>>::new();
    for (seq, write) in writes.iter().enumerate() {
        let id = (write.created, write.epoch, seq as u64);
        if write.layout == Layout::L0 {
            objects.push(l0(id, write.series.clone()));
            continue;
        }
        for (n, values) in &write.series {
            let is_histogram = kind_of(values).is_histogram();
            if write.layout == Layout::Run {
                let run = Run {
                    write: id,
                    values: values.clone(),
                    provenance: None,
                };
                let runs = compacted[usize::from(is_histogram)].entry(*n);
                runs.or_default().push(run);
                continue;
            }
            let one_by_one: Vec<(i64, SeriesValues)> = match values {
                SeriesValues::Scalar(v) => {
                    let one = |s: &Sample| (s.ts_ns, SeriesValues::Scalar(vec![*s]));
                    v.iter().map(one).collect()
                }
                SeriesValues::Histogram(v) => {
                    let one =
                        |s: &HistogramSample| (s.ts_ns, SeriesValues::Histogram(vec![s.clone()]));
                    v.iter().map(one).collect()
                }
            };
            let run = merged.entry((*n, is_histogram)).or_default();
            for (index, (ts_ns, value)) in one_by_one.into_iter().enumerate() {
                let provenance = SampleProvenance {
                    created_unix_ns: id.0,
                    writer_epoch: id.1,
                    writer_seq: id.2,
                    in_page_index: index as u32,
                };
                run.push((provenance, ts_ns, value));
            }
        }
    }
    for ((n, is_histogram), mut samples) in merged {
        samples.sort_by_key(|(_, ts_ns, _)| *ts_ns);
        let provenance = samples.iter().map(|(p, _, _)| *p).collect();
        let mut values = if is_histogram {
            SeriesValues::Histogram(Vec::new())
        } else {
            SeriesValues::Scalar(Vec::new())
        };
        for (_, _, one) in samples {
            match (&mut values, one) {
                (SeriesValues::Scalar(all), SeriesValues::Scalar(one)) => all.extend(one),
                (SeriesValues::Histogram(all), SeriesValues::Histogram(one)) => all.extend(one),
                _ => panic!("one kind per run"),
            }
        }
        // A run-wide key that would win or lose everywhere, were it read.
        let run = Run {
            write: (1, 1, 1),
            values,
            provenance: Some(provenance),
        };
        let runs = compacted[usize::from(is_histogram)].entry(n);
        runs.or_default().push(run);
    }
    for (inputs, series) in compacted.into_iter().enumerate() {
        if !series.is_empty() {
            objects.push(l1(inputs as u8, series.into_iter().collect()));
        }
    }
    objects
}

/// The rows of `writes`, with the winner of each timestamp found by comparing
/// every sample that has it.
fn expected_rows(writes: &[GeneratedWrite]) -> BTreeMap<SeriesId, RollupHourRows> {
    type Rank = (Write, usize);
    let mut floats = BTreeMap::<(u8, i64), (Rank, f64)>::new();
    let mut histograms = BTreeMap::<(u8, i64), (Rank, HistogramValue)>::new();
    for (seq, write) in writes.iter().enumerate() {
        let id = (write.created, write.epoch, seq as u64);
        for (n, values) in &write.series {
            match values {
                SeriesValues::Scalar(samples) => {
                    for (index, s) in samples.iter().enumerate() {
                        let new = ((id, index), s.value);
                        let slot = floats.entry((*n, s.ts_ns)).or_insert(new);
                        if new.0 > slot.0 {
                            *slot = new;
                        }
                    }
                }
                SeriesValues::Histogram(samples) => {
                    for (index, s) in samples.iter().enumerate() {
                        let new = ((id, index), s.value.clone());
                        let slot = histograms.entry((*n, s.ts_ns)).or_insert(new.clone());
                        if new.0 > slot.0 {
                            *slot = new;
                        }
                    }
                }
            }
        }
    }
    let first_hour = i64::from(DAY) * 24;
    let mut out = BTreeMap::new();
    for n in 1..4u8 {
        let mut rows = RollupHourRows::default();
        for (hour, row) in (first_hour..).zip(&mut rows) {
            let here = |at: &(u8, i64)| at.0 == n && hour_of(at.1) == hour;
            let floats: Vec<Sample> = floats
                .iter()
                .filter(|(at, _)| here(at))
                .map(|(at, (_, value))| Sample {
                    ts_ns: at.1,
                    value: *value,
                })
                .collect();
            let histograms: Vec<_> = histograms
                .iter()
                .filter(|(at, _)| here(at))
                .map(|(at, (_, value))| ravel_promql::HistogramSample {
                    ts_ns: at.1,
                    value: histogram_value_to_float(value),
                })
                .collect();
            *row = hour_row(hour, &floats, &histograms)
                .expect("one hour")
                .map(super::rows::stored_row);
        }
        if rows.iter().any(Option::is_some) {
            out.insert(series_id(n), rows);
        }
    }
    out
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(400))]

    #[test]
    fn built_rows_are_the_hour_rows_of_the_winning_samples(
        writes in prop::collection::vec(any_write(), 1..7),
    ) {
        let objects = objects_of(&writes);
        let expected = expected_rows(&writes);
        let built = futures::executor::block_on(async {
            let store = store_of(&objects).await;
            let mut entries = entries(&objects);
            let built = build_from(&store, &entries, LIMITS).await;
            entries.reverse();
            let again = build_from(&store, &entries, LIMITS).await;
            (built, again)
        });
        match built {
            (Ok(RollupDayBuild::Built(built)), Ok(RollupDayBuild::Built(again))) => {
                prop_assert_eq!(stored_series(&built.parts), expected);
                prop_assert_eq!(&built.parts, &again.parts);
                prop_assert_eq!(&built.day, &again.day);
            }
            (Ok(RollupDayBuild::NotBuilt { reason, .. }), _) => {
                prop_assert!(expected.is_empty(), "{}", reason);
            }
            other => prop_assert!(false, "{:?}", other),
        }
    }
}
