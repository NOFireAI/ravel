//! The series-class analysis of issue #4146, validated on synthetic parts
//! ingested through the real flush path and folded with the series index on.
//!
//! T1's corpus is built once, in the one test function that asserts T1, T4,
//! T5 and T6 on it; nextest runs each test function in its own process.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ravel_bench::metrics_gen::Generator;
use ravel_bench::metrics_ingest::{GeneratedStream, SampleBatches};
use ravel_bench::metrics_series_classes::{
    DiffEncoding, MinMaxRouter, ObjectOrder, ObjectSeries, PartSeries, SyntheticConfig, analyze,
    class_postings, classes, decode_diff_model, decode_min_max, decode_postings, drive_synthetic,
    encode_diff_model, encode_min_max, encode_posting_field, is_superset, matches_fold,
    part_series, point_route, series_postings, today_fields,
};
use ravel_catalog::{
    METRICS_CLASS_OBJECTS_FIELD, METRICS_SERIES_CLASS_FIELD, METRICS_SERIES_LABEL_FIELD,
    SeriesIndexOverCapPart, encoded_posting_len,
};
use ravel_codec::key_idx::{KeyType, key8_i64};

use proptest::prelude::*;
use ravel_bench::metrics_holders::ListedObject;
use ravel_bench::metrics_series_classes::{
    ObjectsPath, TodayLeaves, class_lists, class_postings_field, encode_posting_field_at,
    load_listed_objects, load_part_series, object_series, run_objects_at, series_postings_field,
    today_fields_at, today_fields_windowed, windowed_entry_slices,
};
use ravel_bench::segment_support::build_segment_v5;
use ravel_catalog::{
    KeyIndexLeafEncodeError, KeyIndexLeafEntry, KeyIndexLeafLimits, encoded_entry_len,
    split_key_index_entries,
};

const SEED: u64 = 4146;

/// T1's parameters: about 410 series on one sender (not a multiple of the
/// batch, so the cuts shift every step), batch 40, 60 steps, one
/// instance-step in 83 missing (about 52 % of single-series instances miss
/// at least one step, as at 360 steps and 1 in 500).
fn t1_config(delay_ms: u64) -> SyntheticConfig {
    SyntheticConfig {
        senders: 1,
        series_per_sender: 410,
        batch_size: 40,
        steps: 60,
        missing_one_in: 83,
        max_flush_delay: Duration::from_millis(delay_ms),
        shard_count: 4,
        seed: Some(SEED),
    }
}

/// Every point of `config`'s stream, regenerated.
fn for_each_point(
    config: &SyntheticConfig,
    mut each: impl FnMut(&ravel_bench::metrics_ingest::LogicalPoint),
) {
    let (workload, profile) = config.workload().expect("workload");
    let generator = Generator::for_profile(&workload, &profile, config.base_ts_ms());
    let mut stream = GeneratedStream::new(generator, config.steps);
    while let Some(batch) = stream.next_batch(1_000).expect("stream") {
        for point in &batch {
            each(point);
        }
    }
}

fn holders_by_series(part: &PartSeries) -> BTreeMap<u64, Vec<u64>> {
    part.series
        .iter()
        .map(|(skey, h)| (*skey, h.ordinals.clone()))
        .collect()
}

fn field_bytes(fold: &SeriesIndexOverCapPart, field: &str) -> u64 {
    fold.field_bytes.as_ref().expect("byte-cap branch")[field]
}

/// T1, T4, T5 and T6 on one corpus.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t1_one_sender_classes_are_exactly_the_batching_model_and_t4_t5_t6_hold_on_it() {
    let config = t1_config(20);
    let predicted = config.predict().expect("predict");
    let run = drive_synthetic(&config).await.expect("drive");
    assert_eq!(run.ingest_hours.len(), 1, "one ingest hour, one part");
    let part = part_series(run.objects.clone());
    let cls = classes(&part);

    // T4: the analysis equals the fold's own figures exactly.
    let report = analyze(run.objects.clone()).expect("analyze");
    let fold = &run.fold;
    assert_eq!(report.classes, fold.classes);
    assert_eq!(report.series, fold.series);
    for (field, cost) in [
        (METRICS_SERIES_LABEL_FIELD, &report.today.series_label),
        (METRICS_SERIES_CLASS_FIELD, &report.today.series_class),
        (METRICS_CLASS_OBJECTS_FIELD, &report.today.class_objects),
    ] {
        assert_eq!(cost.pairs, fold.field_pairs[field], "{field} pairs");
        assert_eq!(cost.bytes, field_bytes(fold, field), "{field} bytes");
    }
    assert_eq!(Some(report.today.total_bytes), fold.leaf_bytes);
    // The bin's exit 70 reads matches_fold: true here, false on one class off.
    assert!(matches_fold(&report, fold));
    let mut off = fold.clone();
    off.classes += 1;
    assert!(!matches_fold(&report, &off), "one class off");

    // T1: the ingest's classes are exactly the model's.
    assert!(
        (400..=420).contains(&predicted.series),
        "about 410 series: {}",
        predicted.series
    );
    assert_eq!(part.series.len() as u64, predicted.series);
    assert_eq!(cls.lists.len() as u64, predicted.classes, "T1 classes");

    // T1: every series is in exactly as many objects as steps it is present.
    let mut present: BTreeMap<u64, u64> = BTreeMap::new();
    for_each_point(&config, |point| {
        *present
            .entry(point_route(point, 4).expect("route").0)
            .or_insert(0) += 1;
    });
    let holders = holders_by_series(&part);
    assert_eq!(
        present.keys().collect::<Vec<_>>(),
        holders.keys().collect::<Vec<_>>()
    );
    for (skey, steps) in &present {
        assert_eq!(holders[skey].len() as u64, *steps, "series {skey:#018x}");
    }
    let missed = present.values().filter(|&&s| s < config.steps).count();
    assert!(missed > 0, "the missing anomaly removed some series-steps");

    // T1: each object is exactly one batch's slice of its shard, and every
    // slice is one object.
    let mut objects: Vec<(u32, Vec<u64>)> = part
        .objects
        .iter()
        .map(|o| (o.shard, o.skeys.clone()))
        .collect();
    let mut slices: Vec<(u32, Vec<u64>)> = predicted
        .slices
        .iter()
        .map(|s| (s.shard, s.skeys.clone()))
        .collect();
    objects.sort();
    slices.sort();
    assert_eq!(objects.len(), slices.len(), "one object per batch slice");
    assert_eq!(objects, slices, "objects are whole batch slices");

    // T4 negative control: classes keyed by (object count, first ordinal)
    // instead of the exact object set do not match the fold.
    let loose: BTreeSet<(usize, u64)> = part
        .series
        .values()
        .map(|h| (h.ordinals.len(), h.ordinals[0]))
        .collect();
    assert_ne!(loose.len() as u64, fold.classes, "a loose class key");

    // T4 negative control: ordinals numbered per shard (restarting at 0 for
    // each shard) instead of across the part do not match the fold.
    let mut per_shard = Vec::with_capacity(part.objects.len());
    let mut next: BTreeMap<u32, u64> = BTreeMap::new();
    for object in &part.objects {
        let n = next.entry(object.shard).or_insert(0);
        per_shard.push(*n);
        *n += 1;
    }
    let mut renumbered = part.clone();
    for holders in renumbered.series.values_mut() {
        for o in &mut holders.ordinals {
            *o = per_shard[*o as usize];
        }
        holders.ordinals.sort_unstable();
    }
    let renumbered_classes = classes(&renumbered);
    let renumbered_fields = today_fields(&renumbered, &renumbered_classes).expect("fields");
    assert_ne!(
        renumbered_classes.lists.len() as u64,
        fold.classes,
        "per-shard ordinals merge classes of different shards"
    );
    assert_ne!(
        renumbered_fields.class_objects.bytes,
        field_bytes(fold, METRICS_CLASS_OBJECTS_FIELD),
        "per-shard ordinals"
    );

    // T5: hashed keys make no L0 object of 5 or more series a contiguous run,
    // so candidate (a) routes a series to most of its shard.
    assert_eq!(report.contiguous_objects_with_5_or_more_series, 0);
    let a = &report.candidates.a_object_min_max_skey;
    eprintln!(
        "T5: (a) routes {:.2} objects per series, {:.3} of its shard; holders {:.2}",
        a.cost.routed_objects_per_series_mean,
        a.mean_fraction_of_shard_objects,
        report.objects_per_series.mean
    );
    // Predicted band, not measured: an object of k hashed keys spans about
    // (k - 1) / (k + 1) of its shard's key range, and here k is about 10
    // (a batch of 40 over 4 shards), so about 0.82.
    assert!(
        (0.6..=1.0).contains(&a.mean_fraction_of_shard_objects),
        "(a) fraction of shard {}",
        a.mean_fraction_of_shard_objects
    );
    assert!(a.cost.routed_objects_per_series_mean >= report.objects_per_series.mean);

    // T6: every candidate, decoded or routed here, covers every holder.
    let router = MinMaxRouter::new(&part, decode_min_max(&encode_min_max(&part)).expect("a"));
    let shard_of = |ordinals: &[u64]| -> BTreeSet<u32> {
        ordinals
            .iter()
            .map(|&o| part.objects[o as usize].shard)
            .collect()
    };
    for (skey, h) in &part.series {
        assert!(is_superset(
            &router.route(*skey, &shard_of(&h.ordinals)),
            &h.ordinals
        ));
    }
    let b_field = encode_posting_field(
        METRICS_SERIES_CLASS_FIELD,
        KeyType::I64,
        &class_postings(&cls),
        part.objects.len() as u64,
    )
    .expect("b");
    let b = decode_postings(&b_field.leaves).expect("b decode");
    for (h, &class) in part.series.values().zip(&cls.class_of) {
        assert_eq!(b[&key8_i64(class as i64)], h.ordinals, "(b) is exact");
    }
    let c_field = encode_posting_field(
        METRICS_SERIES_CLASS_FIELD,
        KeyType::Id16,
        &series_postings(&part),
        part.objects.len() as u64,
    )
    .expect("c");
    let c = decode_postings(&c_field.leaves).expect("c decode");
    for (skey, h) in &part.series {
        assert_eq!(c[&skey.to_be_bytes()], h.ordinals, "(c) is exact");
    }
    let model = encode_diff_model(&cls.lists, DiffEncoding::Full).expect("d");
    let by_rank = decode_diff_model(&model).expect("d decode");
    for (h, &class) in part.series.values().zip(&cls.class_of) {
        let routed = &by_rank[model.rank_of_class[class as usize] as usize];
        assert_eq!(routed, &h.ordinals, "(d) is exact");
    }
    assert!(
        report
            .candidates
            .a_object_min_max_skey
            .cost
            .superset_of_holders
    );
    assert!(report.candidates.b_class_postings.superset_of_holders);
    assert!(report.candidates.c_series_postings.superset_of_holders);
    assert!(
        report
            .candidates
            .d_class_diff_model
            .cost
            .superset_of_holders
    );

    // T6 negative control: a (d) whose diffs omit the added ordinals loses
    // holders.
    let broken = encode_diff_model(&cls.lists, DiffEncoding::OmitAdded).expect("d broken");
    let broken_rank = decode_diff_model(&broken).expect("d broken decode");
    let lost = part
        .series
        .values()
        .zip(&cls.class_of)
        .filter(|(h, class)| {
            let routed = &broken_rank[broken.rank_of_class[**class as usize] as usize];
            !is_superset(routed, &h.ordinals)
        })
        .count();
    assert!(lost > 0, "omitting added ordinals must drop holders");

    // Bytes: (b) and (c) decompress to exactly the summed posting lengths of
    // their input.
    let b_postings = class_postings(&cls);
    let b_sum: u64 = b_postings.iter().map(encoded_posting_len).sum();
    assert_eq!(b_field.decompressed_bytes, b_sum, "(b) body");
    let c_sum: u64 = series_postings(&part).iter().map(encoded_posting_len).sum();
    assert_eq!(c_field.decompressed_bytes, c_sum, "(c) body");
    // Negative control: an encode of half the classes does not.
    let half = encode_posting_field(
        METRICS_SERIES_CLASS_FIELD,
        KeyType::I64,
        &b_postings[..b_postings.len() / 2],
        part.objects.len() as u64,
    )
    .expect("half");
    assert_ne!(half.decompressed_bytes, b_sum, "half the classes");

    // Every figure the report prints, against the model, the regenerated
    // stream or the encoders above.
    let shards: BTreeSet<u32> = predicted.slices.iter().map(|s| s.shard).collect();
    assert_eq!(report.objects, predicted.slices.len() as u64);
    assert_eq!(report.shards, shards.len() as u64);
    assert_eq!(report.series, predicted.series);
    assert_eq!(
        report.classes_per_series.to_bits(),
        predicted.classes_per_series().to_bits()
    );
    assert_eq!(report.class_size_histogram, predicted.class_size_histogram);
    let incidence: u64 = present.values().sum();
    assert_eq!(report.holder_incidence, incidence);
    assert_eq!(
        report.objects_per_series.min,
        *present.values().min().expect("series")
    );
    assert_eq!(
        report.objects_per_series.max,
        *present.values().max().expect("series")
    );
    let per_series_mean = incidence as f64 / present.len() as f64;
    assert_eq!(
        report.objects_per_series.mean.to_bits(),
        per_series_mean.to_bits()
    );

    let mut gap_counts: BTreeMap<u64, u64> = BTreeMap::new();
    for list in &cls.lists {
        for w in list.windows(2) {
            *gap_counts.entry(w[1] - w[0]).or_insert(0) += 1;
        }
    }
    let gaps: u64 = gap_counts.values().sum();
    let listed: u64 = cls.lists.iter().map(|l| l.len() as u64).sum();
    assert_eq!(report.ordinal_gaps.gaps, gaps);
    assert_eq!(gaps, listed - report.classes, "n - 1 gaps per class");
    let histogram = &report.ordinal_gaps.histogram;
    assert_eq!(histogram.first().map(|b| (b.lo, b.hi)), Some((1, 1)));
    let largest = *gap_counts.keys().next_back().expect("gaps");
    assert!(histogram.last().expect("gaps").hi >= largest);
    for bucket in histogram {
        let in_bucket: u64 = gap_counts
            .range(bucket.lo..=bucket.hi)
            .map(|(_, c)| c)
            .sum();
        assert_eq!(
            bucket.count, in_bucket,
            "gaps {}..={}",
            bucket.lo, bucket.hi
        );
    }
    let mut entropy = 0.0f64;
    for &c in gap_counts.values() {
        let p = c as f64 / gaps as f64;
        entropy -= p * p.log2();
    }
    assert_eq!(
        report.ordinal_gaps.entropy_bits_per_gap.to_bits(),
        entropy.to_bits()
    );

    // (a): 16 bytes per object and today's series_label beside it.
    assert_eq!(a.cost.bytes, 16 * report.objects);
    assert_eq!(
        a.cost.index_bytes,
        report.today.series_label.bytes + a.cost.bytes
    );
    assert_eq!(a.cost.routed_incidence, a.cost.extra_objects + incidence);

    // (b), (c), (d) route exactly the holders: no extra objects.
    let candidates = &report.candidates;
    for (name, cost) in [
        ("b", &candidates.b_class_postings),
        ("c", &candidates.c_series_postings),
        ("d", &candidates.d_class_diff_model.cost),
    ] {
        assert_eq!(cost.routed_incidence, incidence, "({name}) incidence");
        assert_eq!(cost.extra_objects, 0, "({name}) extra objects");
        assert_eq!(
            cost.routed_objects_per_series_mean.to_bits(),
            per_series_mean.to_bits(),
            "({name}) routed per series"
        );
    }
    assert_eq!(candidates.b_class_postings.bytes, b_field.bytes);
    assert_eq!(candidates.b_class_postings.decompressed_bytes, Some(b_sum));
    assert_eq!(
        candidates.b_class_postings.index_bytes,
        report.today.total_bytes - report.today.class_objects.bytes + b_field.bytes
    );
    assert_eq!(candidates.c_series_postings.bytes, c_field.bytes);
    assert_eq!(candidates.c_series_postings.decompressed_bytes, Some(c_sum));
    assert_eq!(
        candidates.c_series_postings.index_bytes,
        report.today.series_label.bytes + c_field.bytes
    );
    // (d)'s bytes are the model T6 decoded to exactly the holders.
    let d = &candidates.d_class_diff_model;
    assert_eq!(d.cost.bytes, model.bytes());
    assert_eq!(d.cost.decompressed_bytes, Some(model.decompressed_bytes));
    assert_eq!(d.chunks, report.classes.div_ceil(d.keyframe_every));
    assert_eq!(d.chunks, model.chunks.len() as u64);
    assert_eq!(
        d.cost.index_bytes,
        report.today.series_label.bytes + d.series_class_by_rank_bytes + d.cost.bytes
    );
}

/// T2: with every step identical (no missing scrapes) and the series count
/// an exact multiple of the batch, each batch slot of a step holds the same
/// series every step, so the classes are the distinct (slot, shard) pairs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t2_aligned_batches_collapse_to_one_class_per_slot_and_shard() {
    let config = SyntheticConfig {
        series_per_sender: 400,
        steps: 20,
        missing_one_in: 0,
        ..t1_config(20)
    };
    let mut points: Vec<(u64, u32)> = Vec::new();
    for_each_point(&config, |point| {
        points.push(point_route(point, 4).expect("route"))
    });
    let distinct: BTreeSet<u64> = points.iter().map(|p| p.0).collect();
    assert_eq!(distinct.len(), 400, "400 series");
    assert_eq!(points.len(), 400 * 20, "every series every step");
    let slots: BTreeSet<(usize, u32)> = points
        .iter()
        .enumerate()
        .map(|(i, &(_, shard))| ((i % 400) / config.batch_size, shard))
        .collect();
    assert!(
        (30..=40).contains(&slots.len()),
        "about 40: {}",
        slots.len()
    );

    let run = drive_synthetic(&config).await.expect("drive");
    let part = part_series(run.objects);
    let ingest = classes(&part).lists.len();
    assert_eq!(ingest, slots.len(), "one class per (slot, shard)");
    assert_eq!(run.fold.classes, slots.len() as u64);

    let t1 = t1_config(20).predict().expect("predict T1");
    eprintln!("T2: {} aligned classes, T1 {}", slots.len(), t1.classes);
    assert!(
        t1.classes >= 5 * slots.len() as u64,
        "T1 ({}) has at least 5 x the aligned classes ({})",
        t1.classes,
        slots.len()
    );
}

/// T3: on one sender the classes do not depend on the flush delay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t3_one_sender_classes_do_not_depend_on_the_flush_delay() {
    let fast = analyze(
        drive_synthetic(&t1_config(20))
            .await
            .expect("20 ms")
            .objects,
    )
    .expect("analyze 20");
    let slow = analyze(
        drive_synthetic(&t1_config(40))
            .await
            .expect("40 ms")
            .objects,
    )
    .expect("analyze 40");
    assert_eq!(fast.classes, slow.classes);
    assert_eq!(fast.class_size_histogram, slow.class_size_histogram);
}

/// T7: series of different senders can only share a class, never split
/// one, so three senders give at most the model's classes, and in practice
/// close to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t7_three_senders_stay_within_the_predicted_band() {
    let config = SyntheticConfig {
        senders: 3,
        ..t1_config(20)
    };
    let predicted = config.predict().expect("predict");
    let run = drive_synthetic(&config).await.expect("drive");
    let measured = classes(&part_series(run.objects)).lists.len() as u64;
    let ratio = measured as f64 / predicted.classes as f64;
    eprintln!(
        "T7: {measured} classes measured, {} predicted, ratio {ratio:.4}",
        predicted.classes
    );
    // The upper bound holds at any timing: a batch slice is never split, so
    // the model's classes can only merge. The 0.85 floor is predicted: two
    // senders' series share a class only when their objects coincide on
    // every step, which shifting cuts and missing scrapes make rare.
    assert!(measured <= predicted.classes);
    assert!(ratio >= 0.85, "ratio {ratio}");
}

/// T5 on an L1-shaped part: each shard's series split into disjoint
/// ascending runs, two compaction runs with different cuts. Every object is
/// contiguous, and (a) routes each series to exactly its holders.
#[test]
fn t5_l1_shaped_objects_are_contiguous_and_min_max_routes_exactly() {
    let mut objects = Vec::new();
    let mut seq = 0u64;
    for (shard, base) in [(0u32, 1_000u64), (1, 900_000)] {
        for (run, cut) in [(0u32, 10usize), (1, 7)] {
            let keys: Vec<u64> = (0..60).map(|i| base + i * 3).collect();
            for chunk in keys.chunks(cut) {
                seq += 1;
                objects.push(ObjectSeries {
                    key: format!("shard{shard}-run{run}-{seq}"),
                    order: ObjectOrder {
                        ingest_hour_bucket: run,
                        shard,
                        writer_id: [0; 16],
                        epoch: 1,
                        seq,
                    },
                    series: chunk.iter().map(|&k| (k, vec![[1u8; 8]])).collect(),
                });
            }
        }
    }
    let report = analyze(objects).expect("analyze");
    assert_eq!(report.contiguous_objects, report.objects);
    let a = &report.candidates.a_object_min_max_skey;
    assert_eq!(a.cost.routed_incidence, report.holder_incidence);
    assert_eq!(a.cost.extra_objects, 0);
    assert!(a.cost.superset_of_holders);
}

/// The bin's JSON, synthetic mode at T1's parameters, carries every field
/// deliverable 1 names.
#[test]
fn the_bin_reports_every_field() {
    let dir = tempfile::tempdir().expect("tempdir");
    let out = dir.path().join("series_classes.json");
    let status = std::process::Command::new(env!("CARGO_BIN_EXE_metricsbench_series_classes"))
        .args([
            "synthetic",
            "--senders",
            "1",
            "--series-per-sender",
            "410",
            "--batch-size",
            "40",
            "--steps",
            "60",
            "--missing-one-in",
            "83",
            "--max-flush-delay-ms",
            "20",
            "--seed",
            "4146",
            "--out",
        ])
        .arg(&out)
        .status()
        .expect("run the bin");
    assert!(status.success(), "{status}");
    let json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&out).expect("read")).expect("json");
    let paths = [
        "/mode",
        "/order_basis",
        "/timing_note",
        "/synthetic/predicted_classes",
        "/synthetic/predicted_classes_per_series",
        "/synthetic/fold/classes",
        "/synthetic/analysis_matches_fold",
        "/report/series",
        "/report/classes",
        "/report/classes_per_series",
        "/report/objects_per_series/min",
        "/report/objects_per_series/mean",
        "/report/objects_per_series/max",
        "/report/class_size_histogram/1",
        "/report/class_size_histogram/2",
        "/report/class_size_histogram/3",
        "/report/class_size_histogram/4",
        "/report/class_size_histogram/5-8",
        "/report/class_size_histogram/9-16",
        "/report/class_size_histogram/17+",
        "/report/ordinal_gaps/histogram",
        "/report/ordinal_gaps/entropy_bits_per_gap",
        "/report/per_object/0/series",
        "/report/per_object/0/contiguous",
        "/report/contiguous_objects",
        "/report/today/series_label/bytes",
        "/report/today/series_label/pairs",
        "/report/today/series_class/bytes",
        "/report/today/series_class/pairs",
        "/report/today/class_objects/bytes",
        "/report/today/class_objects/pairs",
        "/report/candidates/a_object_min_max_skey/bytes",
        "/report/candidates/a_object_min_max_skey/routed_objects_per_series_mean",
        "/report/candidates/a_object_min_max_skey/routed_incidence",
        "/report/candidates/b_class_postings/bytes",
        "/report/candidates/b_class_postings/routed_objects_per_series_mean",
        "/report/candidates/b_class_postings/routed_incidence",
        "/report/candidates/b_class_postings/note",
        "/report/candidates/c_series_postings/bytes",
        "/report/candidates/c_series_postings/routed_objects_per_series_mean",
        "/report/candidates/c_series_postings/routed_incidence",
        "/report/candidates/d_class_diff_model/bytes",
        "/report/candidates/d_class_diff_model/routed_objects_per_series_mean",
        "/report/candidates/d_class_diff_model/routed_incidence",
        "/report/candidates/d_class_diff_model/note",
    ];
    let missing: Vec<&str> = paths
        .iter()
        .copied()
        .filter(|p| json.pointer(p).is_none())
        .collect();
    assert!(missing.is_empty(), "missing fields: {missing:?}");
    assert_eq!(
        json.pointer("/synthetic/analysis_matches_fold"),
        Some(&serde_json::Value::Bool(true))
    );
}

/// Objects mode reads the listed L0 objects, orders them by shard, writer,
/// epoch and seq with the hour unknown, and skips an L1 object.
#[test]
fn objects_mode_orders_l0_objects_by_writer_sequence_and_skips_l1() {
    use ravel_bench::metrics_holders::ListedObject;
    use ravel_bench::metrics_series_classes::{OBJECTS_ORDER_NOTE, run_objects};
    use ravel_bench::segment_support::build_segment_v5;
    use ravel_types::{Label, LabelSet, Sample, SeriesId, Signal, TenantId};

    let tenant = TenantId::new("series-classes-objects");
    let object = |values: &[&str]| -> Vec<u8> {
        let raw = values
            .iter()
            .map(|v| {
                let labels = LabelSet::new(vec![
                    Label {
                        name: "__name__".into(),
                        value: "m".into(),
                    },
                    Label {
                        name: "k".into(),
                        value: (*v).into(),
                    },
                ])
                .expect("labels");
                let id = SeriesId::compute(&tenant, "m", &labels).expect("id");
                (
                    id,
                    labels,
                    vec![Sample {
                        ts_ns: 1,
                        value: 1.0,
                    }],
                )
            })
            .collect();
        build_segment_v5(raw).bytes.to_vec()
    };
    let writer = uuid::Uuid::from_bytes([7; 16]);
    let key = |seq: u64| {
        ravel_commit::keys::data_key(
            &tenant.hash(),
            Signal::Metrics,
            0,
            writer,
            1,
            seq,
            &[seq as u8; 32],
        )
        .expect("key")
    };
    let files: BTreeMap<String, Vec<u8>> =
        [(key(2), object(&["a", "b"])), (key(1), object(&["a"]))]
            .into_iter()
            .collect();
    let listed = |k: String, level: &str| ListedObject {
        key: k,
        level: level.to_string(),
        min_event_ts_ns: 0,
        max_event_ts_ns: 0,
    };
    let list = vec![
        listed(key(2), "L0"),
        listed(key(1), "L0"),
        listed("t/elsewhere/l1-object".to_string(), "L1"),
    ];
    let run = run_objects(&list, |k| {
        files.get(k).cloned().ok_or_else(|| k.to_string())
    })
    .expect("objects mode");
    let input = run.objects_input.expect("input");
    assert_eq!(
        (input.listed, input.l0_loaded, input.skipped_not_l0),
        (3, 2, 1)
    );
    assert_eq!(run.order_basis, OBJECTS_ORDER_NOTE);
    let report = run.report;
    assert_eq!(report.per_object[0].key, key(1), "seq 1 is ordinal 0");
    assert_eq!(report.per_object[0].series, 1);
    assert_eq!(report.per_object[1].series, 2);
    assert_eq!(report.series, 2);
    assert_eq!(report.classes, 2, "{{0, 1}} and {{1}}");

    // A level other than L0 or L1 is refused, not skipped.
    let unknown = vec![
        listed(key(1), "L0"),
        listed("t/elsewhere/l2-object".to_string(), "L2"),
    ];
    let err = run_objects(&unknown, |k| {
        files.get(k).cloned().ok_or_else(|| k.to_string())
    })
    .expect_err("an unknown level is refused");
    assert!(err.to_string().contains("unknown level `L2`"), "{err}");
}

/// With the analysis forced to disagree with the fold, a writable output
/// path gives exit 70 with the report written and recording the mismatch, and
/// an unwritable one gives exit 74 with no report: the write failure is
/// reported ahead of the mismatch.
#[test]
fn the_bin_exit_codes_on_a_forced_fold_mismatch() {
    let run = |out: &std::path::Path| {
        std::process::Command::new(env!("CARGO_BIN_EXE_metricsbench_series_classes"))
            .args([
                "synthetic",
                "--senders",
                "1",
                "--series-per-sender",
                "410",
                "--batch-size",
                "40",
                "--steps",
                "10",
                "--missing-one-in",
                "83",
                "--max-flush-delay-ms",
                "20",
                "--seed",
                "4146",
                "--force-fold-mismatch",
                "--out",
            ])
            .arg(out)
            .output()
            .expect("run the bin")
    };
    let dir = tempfile::tempdir().expect("tempdir");

    let out = dir.path().join("series_classes.json");
    let output = run(&out);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(70), "writable out: {stderr}");
    assert!(out.exists(), "writable out: no report at {}", out.display());
    let json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&out).expect("read")).expect("json");
    assert_eq!(
        json.pointer("/synthetic/analysis_matches_fold"),
        Some(&serde_json::Value::Bool(false))
    );
    assert!(stderr.contains("does not match the fold"), "{stderr}");

    let out = dir.path().join("missing").join("series_classes.json");
    let output = run(&out);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(74), "unwritable out: {stderr}");
    assert!(!out.exists());
}

fn splitmix(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// A downloaded part in a tempdir: `objects/<key>` per object and
/// `list.jsonl` in the `catalog list --json` form.
struct PartFixture {
    dir: tempfile::TempDir,
    list: Vec<ListedObject>,
}

impl PartFixture {
    fn objects_dir(&self) -> std::path::PathBuf {
        self.dir.path().join("objects")
    }

    fn list_file(&self) -> std::path::PathBuf {
        self.dir.path().join("list.jsonl")
    }

    fn read(&self) -> impl FnMut(&str) -> Result<Vec<u8>, String> + '_ {
        move |key| std::fs::read(self.objects_dir().join(key)).map_err(|e| format!("{key}: {e}"))
    }
}

/// One L0 object of a fixture: its key fields and its series.
struct ObjectSpec {
    shard: u32,
    writer: u8,
    seq: u64,
    series: Vec<(ravel_types::SeriesId, ravel_types::LabelSet)>,
}

fn labelled(
    tenant: &ravel_types::TenantId,
    name: &str,
    pairs: &[(&str, String)],
) -> (ravel_types::SeriesId, ravel_types::LabelSet) {
    let mut labels = vec![ravel_types::Label {
        name: "__name__".into(),
        value: name.into(),
    }];
    labels.extend(pairs.iter().map(|(n, v)| ravel_types::Label {
        name: (*n).into(),
        value: v.clone(),
    }));
    let set = ravel_types::LabelSet::new(labels).expect("labels");
    let id = ravel_types::SeriesId::compute(tenant, name, &set).expect("id");
    (id, set)
}

/// Writes `objects` as RSEG v5 objects and lists them, with `l1_lines` L1
/// lines, in reverse of the order given (so list order is not part order).
fn write_fixture(
    tenant: &ravel_types::TenantId,
    objects: Vec<ObjectSpec>,
    l1_lines: usize,
) -> PartFixture {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut list = Vec::new();
    for spec in objects {
        let key = ravel_commit::keys::data_key(
            &tenant.hash(),
            ravel_types::Signal::Metrics,
            spec.shard,
            uuid::Uuid::from_bytes([spec.writer; 16]),
            1,
            spec.seq,
            &[spec.seq as u8; 32],
        )
        .expect("key");
        let raw = spec
            .series
            .into_iter()
            .map(|(id, labels)| {
                (
                    id,
                    labels,
                    vec![ravel_types::Sample {
                        ts_ns: 1,
                        value: 1.0,
                    }],
                )
            })
            .collect();
        let path = dir.path().join("objects").join(&key);
        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
        std::fs::write(&path, build_segment_v5(raw).bytes.as_ref()).expect("write object");
        list.push(ListedObject {
            key,
            level: "L0".to_string(),
            min_event_ts_ns: 0,
            max_event_ts_ns: 0,
        });
    }
    for i in 0..l1_lines {
        list.push(ListedObject {
            key: format!("t/elsewhere/l1-{i}"),
            level: "L1".to_string(),
            min_event_ts_ns: 0,
            max_event_ts_ns: 0,
        });
    }
    list.reverse();
    let mut lines = String::new();
    for listed in &list {
        lines.push_str(&serde_json::to_string(listed).expect("json"));
        lines.push('\n');
    }
    std::fs::write(dir.path().join("list.jsonl"), lines).expect("write list");
    PartFixture { dir, list }
}

/// `shards x writers x seqs` objects; each shard's `series_per_shard` series
/// held by a seeded half of its shard's objects (at least one), pairs of
/// series sharing a holder set on even shards so some classes hold two.
fn generated_fixture(
    tenant: &ravel_types::TenantId,
    shards: u32,
    writers: u8,
    seqs: u64,
    series_per_shard: u64,
    l1_lines: usize,
) -> PartFixture {
    let mut objects = Vec::new();
    for shard in 0..shards {
        let keys: Vec<(u8, u64)> = (1..=writers)
            .flat_map(|w| (1..=seqs).map(move |s| (w, s)))
            .collect();
        let mut held: Vec<Vec<(ravel_types::SeriesId, ravel_types::LabelSet)>> =
            vec![Vec::new(); keys.len()];
        for i in 0..series_per_shard {
            let n = u64::from(shard) * 1_000 + i;
            let series = labelled(
                tenant,
                &format!("m{}", n % 40),
                &[("i", n.to_string()), ("j", (n % 60).to_string())],
            );
            let set_seed = if shard % 2 == 0 { n / 2 } else { n };
            let mut any = false;
            for (o, slot) in held.iter_mut().enumerate() {
                if splitmix(set_seed * 1_000 + o as u64) & 1 == 1 {
                    slot.push(series.clone());
                    any = true;
                }
            }
            if !any {
                held[(n as usize) % keys.len()].push(series);
            }
        }
        for ((writer, seq), series) in keys.into_iter().zip(held) {
            objects.push(ObjectSpec {
                shard,
                writer,
                seq,
                series,
            });
        }
    }
    write_fixture(tenant, objects, l1_lines)
}

/// D1's checks on one fixture at `limits`: the two paths' runs serialize
/// identically, the streaming load equals the whole load's part, and
/// today's fields and candidates (b) and (c) encode to the same leaves.
/// Returns the streaming fields and (b)'s and (c)'s leaf counts.
fn assert_paths_agree(
    name: &str,
    fixture: &PartFixture,
    limits: &KeyIndexLeafLimits,
) -> (TodayLeaves, usize, usize) {
    let streaming = run_objects_at(
        &fixture.list,
        fixture.read(),
        limits,
        ObjectsPath::Streaming,
    )
    .unwrap_or_else(|e| panic!("{name}: streaming run: {e}"));
    let whole = run_objects_at(
        &fixture.list,
        fixture.read(),
        limits,
        ObjectsPath::WholeLoad,
    )
    .unwrap_or_else(|e| panic!("{name}: whole-load run: {e}"));
    let streaming = serde_json::to_string_pretty(&streaming).expect("json");
    let whole = serde_json::to_string_pretty(&whole).expect("json");
    if let Some((line, (s, w))) = streaming
        .lines()
        .zip(whole.lines())
        .enumerate()
        .find(|(_, (s, w))| s != w)
    {
        panic!("{name}: the two paths' runs differ at line {line}: streaming {s:?}, whole {w:?}");
    }
    assert_eq!(streaming, whole, "{name}: the two paths' runs");

    let (part, _) = load_part_series(&fixture.list, fixture.read()).expect("streaming load");
    let (objects, _) = load_listed_objects(&fixture.list, fixture.read()).expect("whole load");
    assert!(
        part == part_series(objects),
        "{name}: load_part_series differs from part_series"
    );

    let borrowed = class_lists(&part);
    let owned = classes(&part);
    let windowed = today_fields_windowed(&part, &borrowed, limits).expect("windowed");
    let at = today_fields_at(&part, &owned, limits).expect("whole");
    for (field, w, a) in [
        ("series_label", &windowed.series_label, &at.series_label),
        ("series_class", &windowed.series_class, &at.series_class),
        ("class_objects", &windowed.class_objects, &at.class_objects),
    ] {
        assert!(w.leaves == a.leaves, "{name}: {field} leaves differ");
        assert_eq!(
            (w.bytes, w.decompressed_bytes, w.pairs),
            (a.bytes, a.decompressed_bytes, a.pairs),
            "{name}: {field}"
        );
    }

    let n = part.objects.len() as u64;
    let b = class_postings_field(&borrowed.lists, n, limits).expect("b");
    let b_whole = encode_posting_field_at(
        METRICS_SERIES_CLASS_FIELD,
        KeyType::I64,
        &class_postings(&owned),
        n,
        limits,
    )
    .expect("b whole");
    assert!(b.leaves == b_whole.leaves, "{name}: (b) leaves differ");
    let c = series_postings_field(&part, limits).expect("c");
    let c_whole = encode_posting_field_at(
        METRICS_SERIES_CLASS_FIELD,
        KeyType::Id16,
        &series_postings(&part),
        n,
        limits,
    )
    .expect("c whole");
    assert!(c.leaves == c_whole.leaves, "{name}: (c) leaves differ");
    (windowed, b.leaves.len(), c.leaves.len())
}

/// The bin with and without `--old-path` writes the same report, stdout and
/// stderr.
fn assert_bin_paths_agree(name: &str, fixture: &PartFixture) {
    let run = |old_path: bool| {
        let out = fixture
            .dir
            .path()
            .join(if old_path { "old.json" } else { "new.json" });
        let mut command =
            std::process::Command::new(env!("CARGO_BIN_EXE_metricsbench_series_classes"));
        command
            .arg("objects")
            .arg("--objects-list")
            .arg(fixture.list_file())
            .arg("--objects-dir")
            .arg(fixture.objects_dir())
            .arg("--out")
            .arg(&out);
        if old_path {
            command.arg("--old-path");
        }
        let output = command.output().expect("run the bin");
        assert!(
            output.status.success(),
            "{name}: old_path {old_path}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        (
            std::fs::read(&out).expect("read out"),
            output.stdout,
            output.stderr,
        )
    };
    let (new_out, new_stdout, new_stderr) = run(false);
    let (old_out, old_stdout, old_stderr) = run(true);
    assert!(new_out == old_out, "{name}: --out files differ");
    assert_eq!(
        String::from_utf8_lossy(&new_stdout),
        String::from_utf8_lossy(&old_stdout),
        "{name}: stdout"
    );
    assert_eq!(
        String::from_utf8_lossy(&new_stderr),
        String::from_utf8_lossy(&old_stderr),
        "{name}: stderr"
    );
}

/// D1: the streaming objects path and the whole-load path give the same
/// run, the same part, and byte-identical leaves, on three fixtures: F1
/// several shards and writers with an L1 line; F2 one skey under two label
/// sets and one skey twice in an object; F3 a lowered body ceiling at which
/// `class_objects` takes at least 8 leaves and one leaf ends exactly at the
/// ceiling on a class boundary.
#[test]
fn objects_paths_write_identical_reports() {
    let tenant = ravel_types::TenantId::new("series-classes-paths");
    let default_limits = KeyIndexLeafLimits::default();

    // F1.
    let f1 = generated_fixture(&tenant, 3, 2, 4, 20, 1);
    let (_, l0) = load_part_series(&f1.list, f1.read()).expect("F1 load");
    assert_eq!((l0.l0_loaded, l0.skipped_not_l0), (24, 1));
    assert_paths_agree("F1", &f1, &default_limits);
    assert_bin_paths_agree("F1", &f1);

    // F2.
    let x_a = labelled(&tenant, "x", &[("k", "a".to_string())]);
    let x_b = (x_a.0, labelled(&tenant, "x", &[("k", "b".to_string())]).1);
    let y1 = labelled(&tenant, "y", &[("k", "1".to_string())]);
    let mut y2_id = y1.0;
    y2_id.0[15] ^= 0xff;
    let y2 = (y2_id, labelled(&tenant, "y", &[("k", "2".to_string())]).1);
    let z = labelled(&tenant, "z", &[("k", "z".to_string())]);
    let w = labelled(&tenant, "w", &[("k", "w".to_string())]);
    let f2 = write_fixture(
        &tenant,
        vec![
            ObjectSpec {
                shard: 0,
                writer: 1,
                seq: 1,
                series: vec![x_a.clone(), y1.clone(), y2, z.clone()],
            },
            ObjectSpec {
                shard: 0,
                writer: 1,
                seq: 2,
                series: vec![x_b, z],
            },
            ObjectSpec {
                shard: 1,
                writer: 2,
                seq: 1,
                series: vec![w],
            },
        ],
        0,
    );
    assert_paths_agree("F2", &f2, &default_limits);
    assert_bin_paths_agree("F2", &f2);
    // The fixture holds the cases it names.
    let (part, _) = load_part_series(&f2.list, f2.read()).expect("F2 load");
    let skey = |id: &ravel_types::SeriesId| {
        let mut first = [0u8; 8];
        first.copy_from_slice(&id.0[..8]);
        u64::from_be_bytes(first)
    };
    let first_object = &part.objects[0];
    let mut read = f2.read();
    let tuples = object_series(&read(&first_object.key).expect("read")).expect("decode");
    assert_eq!(
        tuples.len(),
        4,
        "F2: four series entries in the first object"
    );
    assert_eq!(first_object.skeys.len(), 3, "F2: y1 and y2 share one skey");
    assert_eq!(
        part.series[&skey(&x_a.0)].pairs.len(),
        3,
        "F2: x keeps __name__ and both k pairs"
    );
    assert_eq!(part.series[&skey(&y1.0)].ordinals, vec![0]);

    // F3: the ceiling is the body of the first k class runs, the smallest
    // such sum at or above 600 B (above every run, series_label posting and
    // candidate posting of this fixture), so the first leaf ends exactly at
    // the ceiling on a class boundary.
    let f3 = generated_fixture(&tenant, 4, 2, 8, 50, 0);
    let (part, _) = load_part_series(&f3.list, f3.read()).expect("F3 load");
    let owned = classes(&part);
    let entries: Vec<KeyIndexLeafEntry> = owned
        .lists
        .iter()
        .enumerate()
        .flat_map(|(class, list)| {
            list.iter().map(move |&entry_ordinal| KeyIndexLeafEntry {
                key8: key8_i64(class as i64),
                entry_ordinal,
                blocks: vec![0],
            })
        })
        .collect();
    let run_bodies: Vec<u64> = entries
        .chunk_by(|a, b| a.key8 == b.key8)
        .map(|run| run.iter().map(encoded_entry_len).sum())
        .collect();
    let mut ceiling = 0u64;
    for body in &run_bodies {
        ceiling += body;
        if ceiling >= 600 {
            break;
        }
    }
    let limits = KeyIndexLeafLimits {
        max_body_bytes: ceiling,
    };
    let slices = windowed_entry_slices(&entries, ceiling).expect("slices");
    let body_of = |range: std::ops::Range<usize>| -> u64 {
        entries[range].iter().map(encoded_entry_len).sum()
    };
    assert!(
        slices[..slices.len() - 1]
            .iter()
            .any(|s| body_of(s.entries.clone()) == ceiling
                && entries[s.entries.end - 1].key8 != entries[s.entries.end].key8),
        "F3: a leaf ends exactly at the {ceiling}-byte ceiling on a class boundary"
    );
    let (windowed, b_leaves, c_leaves) = assert_paths_agree("F3", &f3, &limits);
    eprintln!(
        "F3: ceiling {ceiling} B, {} class_objects entries, leaves: class_objects {}, (b) \
         {b_leaves}, (c) {c_leaves}",
        entries.len(),
        slices.len()
    );
    assert_eq!(windowed.class_objects.leaves.len(), slices.len());
    assert!(
        slices.len() >= 8,
        "F3: class_objects leaves {}",
        slices.len()
    );
    assert!(b_leaves >= 2, "F3: (b) leaves {b_leaves}");
    assert!(c_leaves >= 2, "F3: (c) leaves {c_leaves}");
}

/// A sorted unique `(key8, entry_ordinal)` list: one run per `(gap, len,
/// seed)`, its key8 `gap` past the previous run's (the first at `gap - 1`),
/// `len` ascending ordinals of 1 to 3 uvarint bytes.
fn entry_list(runs: &[(u64, usize, u64)]) -> Vec<KeyIndexLeafEntry> {
    let mut out = Vec::new();
    let mut key: Option<u64> = None;
    for &(gap, len, seed) in runs {
        let k = key.map_or(gap - 1, |prev| prev + gap);
        key = Some(k);
        let mut ordinal = seed % (1 << 20);
        for i in 0..len {
            out.push(KeyIndexLeafEntry {
                key8: k.to_be_bytes(),
                entry_ordinal: ordinal,
                blocks: vec![0],
            });
            ordinal += 1 + splitmix(seed ^ i as u64) % (1 << 14);
        }
    }
    out
}

proptest! {
    /// P1: the windowed split the class_objects encoder uses gives the
    /// catalog's whole-list split, ranges and bounds, at every ceiling from
    /// the largest run's body to the whole list's, and the same
    /// `BodyOverCeiling` below the largest run.
    #[test]
    fn windowed_split_equals_the_catalog_split(
        runs in prop::collection::vec((1u64..=1u64 << 40, 1usize..=40, any::<u64>()), 1..80),
        pick in any::<u64>(),
        narrow in any::<bool>(),
        below in any::<u64>(),
    ) {
        let entries = entry_list(&runs);
        let run_bodies: Vec<u64> = entries
            .chunk_by(|a, b| a.key8 == b.key8)
            .map(|run| run.iter().map(encoded_entry_len).sum())
            .collect();
        let largest = run_bodies.iter().copied().max().unwrap_or(0);
        let total: u64 = run_bodies.iter().sum();
        let span = if narrow {
            largest.min(total - largest)
        } else {
            total - largest
        };
        let ceiling = largest + pick % (span + 1);
        prop_assert_eq!(
            windowed_entry_slices(&entries, ceiling),
            split_key_index_entries(&entries, ceiling)
        );
        let under = below % largest;
        let windowed = windowed_entry_slices(&entries, under);
        prop_assert!(
            matches!(windowed, Err(KeyIndexLeafEncodeError::BodyOverCeiling { .. })),
            "{:?}",
            windowed
        );
        prop_assert_eq!(windowed, split_key_index_entries(&entries, under));
    }
}
