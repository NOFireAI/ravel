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

use ravel_bench::metrics_series_classes::{
    DiffModel, FormReads, LeafReadStatement, PassReads, class_postings_reads, diff_chunk_runs,
    diff_model_reads, leaf_pass, leaf_read_statements, min_max_reads, run_objects,
    run_objects_reads, series_postings_reads, shared_passes, today_reads,
};
use ravel_catalog::{
    KEY_INDEX_SET_PROBE_MAX_RUNS, KeyIndexEntryKind, KeyIndexLeafInput, KeyIndexLeafPrefix,
    KeyIndexLeafRequest, KeyIndexPostingEntry, KeyIndexPostingLeafInput, KeyIndexSetAnswer,
    KeyIndexSetPolicy, encode_key_index_leaf_with_bucket_bits,
    encode_key_index_posting_leaf_with_bucket_bits, plan_key_index_leaf_set,
    probe_key_index_leaf_set_ranged, verify_key_index_leaf,
};
use ravel_codec::key_idx::Key8;

use ravel_bench::metrics_series_classes::{
    OBJECTS_L1_ORDER_NOTE, OBJECTS_ORDER_NOTE, listed_part_order,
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

const Q_SINGLE: &str = r#"rate(m_a{job="api",instance="i0"}[5m])"#;
const Q_JOB: &str = r#"sum by (job) (rate(m_a{job="api"}[5m]))"#;

/// The body ceiling at which some leaf pass of `q_job` on fixture L touches
/// two or more leaves (R1 (ii) asserts it).
const LOWERED_CEILING: u64 = 48;

/// One series of fixture L: `(shard, skey, metric, job, instance, seqs)`.
type FixtureSeries = (
    u32,
    u64,
    &'static str,
    &'static str,
    &'static str,
    &'static [u64],
);

/// Fixture L: shard 0, writer 1, seqs 1 to 4 (ordinals 0 to 3); shard 1,
/// writer 2, seqs 1 to 5 (ordinals 4 to 8). Each SeriesId's first 8 bytes
/// are its skey, big-endian, and each object's event range is `[1000 seq,
/// 1000 seq + 999]`.
fn fixture_l() -> PartFixture {
    let tenant = ravel_types::TenantId::new("series-classes-leaf-reads");
    let rows: [FixtureSeries; 8] = [
        (0, 10, "m_a", "api", "i1", &[2, 4]),
        (0, 20, "m_a", "api", "i0", &[1, 2, 3]),
        (0, 30, "m_a", "db", "i9", &[4]),
        (1, 40, "m_a", "api", "i2", &[1, 3]),
        (1, 50, "m_a", "web", "i0", &[1, 2, 3, 5]),
        (1, 60, "m_b", "api", "i0", &[4]),
        (1, 70, "m_a", "api", "i3", &[1, 3]),
        (1, 80, "m_b", "web", "i5", &[4]),
    ];
    let mut objects = Vec::new();
    for (shard, writer, seqs) in [(0u32, 1u8, 4u64), (1, 2, 5)] {
        for seq in 1..=seqs {
            let series = rows
                .iter()
                .filter(|row| row.0 == shard && row.5.contains(&seq))
                .map(|&(_, skey, metric, job, instance, _)| {
                    let (mut id, labels) = labelled(
                        &tenant,
                        metric,
                        &[("job", job.to_string()), ("instance", instance.to_string())],
                    );
                    id.0[..8].copy_from_slice(&skey.to_be_bytes());
                    (id, labels)
                })
                .collect();
            objects.push(ObjectSpec {
                shard,
                writer,
                seq,
                series,
            });
        }
    }
    let mut fixture = write_fixture(&tenant, objects, 0);
    let mut lines = String::new();
    for listed in &mut fixture.list {
        let seq = ravel_commit::keys::parse_data_key(&listed.key)
            .expect("data key")
            .seq as i64;
        listed.min_event_ts_ns = 1_000 * seq;
        listed.max_event_ts_ns = 1_000 * seq + 999;
        lines.push_str(&serde_json::to_string(listed).expect("json"));
        lines.push('\n');
    }
    std::fs::write(fixture.list_file(), lines).expect("rewrite list");
    fixture
}

/// One holders.json statement: `(id, promql, (start_ns, end_ns),
/// series_holders, named_in_window)`.
type HoldersStatement<'a> = (&'a str, &'a str, (i64, i64), Option<u64>, u64);

/// A holders.json with top-level `objects_l0` and `objects_l1`, and each
/// statement's window and `named_in_window`; a `None` `series_holders`
/// leaves the key out.
fn holders_json_with(objects_l0: u64, objects_l1: u64, statements: &[HoldersStatement]) -> String {
    let statements: Vec<serde_json::Value> = statements
        .iter()
        .map(
            |&(id, promql, (start_ns, end_ns), series_holders, named_in_window)| {
                let mut statement = serde_json::json!({
                    "id": id,
                    "promql": promql,
                    "eval": "range",
                    "fetch_window": {"start_ns": start_ns, "end_ns": end_ns},
                    "named_in_window": named_in_window,
                    "holders": 99,
                });
                if let Some(n) = series_holders {
                    statement["series_holders"] = serde_json::json!(n);
                }
                statement
            },
        )
        .collect();
    serde_json::json!({
        "method": "fixture",
        "objects_l0": objects_l0,
        "objects_l1": objects_l1,
        "statements": statements,
    })
    .to_string()
}

/// A holders.json of fixture L (9 L0 objects, no L1) whose statements all
/// have the window `[2999, 4500]` and `named_in_window` 5; each statement is
/// `(id, promql, series_holders)`, and a `None` leaves the key out.
fn holders_json(statements: &[(&str, &str, Option<u64>)]) -> String {
    let statements: Vec<HoldersStatement> = statements
        .iter()
        .map(|&(id, promql, series_holders)| (id, promql, (2_999, 4_500), series_holders, 5))
        .collect();
    holders_json_with(9, 0, &statements)
}

fn l_holders_json() -> String {
    holders_json(&[("q_single", Q_SINGLE, Some(2)), ("q_job", Q_JOB, Some(4))])
}

fn l_statements() -> Vec<LeafReadStatement> {
    leaf_read_statements(
        &l_holders_json(),
        &["q_single".to_string(), "q_job".to_string()],
    )
    .expect("statements")
}

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime")
        .block_on(future)
}

const ZERO_PART: [u8; 32] = [0u8; 32];

fn leaf_request(field: &str, key_type: KeyType, part_entry_count: u64) -> KeyIndexLeafRequest<'_> {
    KeyIndexLeafRequest {
        tenant_hash: ravel_types::TenantHash([0u8; 16]),
        signal: ravel_types::Signal::Metrics,
        part_blake3: &ZERO_PART,
        part_entry_count,
        field,
        key_type,
    }
}

/// `keys` (sorted) that fall in `leaf`'s slice.
fn keys_in(
    leaf_ref: &ravel_proto::catalog::v1::SnapshotKeyIndexLeafRef,
    keys: &[Key8],
) -> Vec<Key8> {
    keys.iter()
        .copied()
        .filter(|k| {
            let key = u64::from_be_bytes(*k);
            leaf_ref.key8_lo <= key && key <= leaf_ref.key8_hi
        })
        .collect()
}

/// What reading `keys` from `leaves` costs, computed from each leaf's own
/// directory: per touched leaf, GET 1 plus one GET per distinct non-empty
/// bucket the keys locate to, the prefix plus those buckets' ranges on
/// object, and the frames' decompressed bytes from the catalog's decoder
/// over each bucket read alone (no bridging). `bridged_on_object_bytes` is
/// the prefix plus [`bridged_run_bytes`] over the leaf's located ranges.
#[derive(Debug, Default, PartialEq)]
struct Located {
    leaves: u64,
    get_requests: u64,
    prefix_bytes: u64,
    on_object_bytes: u64,
    bridged_on_object_bytes: u64,
    decompressed_bytes: u64,
    most_buckets: usize,
}

/// The bytes `ranges` (one leaf's located bucket ranges) read as at most
/// `b_run` runs, by `bound_runs`' rule: in body order, the `n - b_run`
/// smallest gaps (ties to the earlier gap) are bridged, so the result is the
/// ranges' lengths plus those gaps.
fn bridged_run_bytes(ranges: &[std::ops::Range<u64>], b_run: usize) -> u64 {
    let mut ranges = ranges.to_vec();
    ranges.sort_unstable_by_key(|r| r.start);
    let lengths: u64 = ranges.iter().map(|r| r.end - r.start).sum();
    let b_run = b_run.max(1);
    if ranges.len() <= b_run {
        return lengths;
    }
    let mut gaps: Vec<(u64, usize)> = ranges
        .windows(2)
        .enumerate()
        .map(|(i, pair)| (pair[1].start.saturating_sub(pair[0].end), i))
        .collect();
    gaps.sort_unstable();
    lengths
        + gaps
            .iter()
            .take(ranges.len() - b_run)
            .map(|&(gap, _)| gap)
            .sum::<u64>()
}

fn located(
    field: &str,
    leaves: &[Vec<u8>],
    key_type: KeyType,
    part_entry_count: u64,
    keys: &[Key8],
    limits: &KeyIndexLeafLimits,
) -> Located {
    let mut out = Located::default();
    for leaf in leaves {
        let leaf_ref = verify_key_index_leaf(leaf, limits)
            .expect("verify")
            .leaf_ref();
        let own = keys_in(&leaf_ref, keys);
        if own.is_empty() {
            continue;
        }
        let request = leaf_request(field, key_type, part_entry_count);
        let prefix_len = leaf_ref.prefix_len as usize;
        let prefix =
            KeyIndexLeafPrefix::parse(&leaf[..prefix_len], &leaf_ref, &request).expect("prefix");
        let mut buckets: BTreeMap<u32, std::ops::Range<u64>> = BTreeMap::new();
        for key in &own {
            if let Some(bucket) = prefix.locate(key).expect("locate") {
                buckets.insert(bucket.bucket, bucket.range);
            }
        }
        out.leaves += 1;
        out.get_requests += 1 + buckets.len() as u64;
        out.prefix_bytes += prefix_len as u64;
        out.on_object_bytes +=
            prefix_len as u64 + buckets.values().map(|r| r.end - r.start).sum::<u64>();
        let ranges: Vec<std::ops::Range<u64>> = buckets.values().cloned().collect();
        out.bridged_on_object_bytes +=
            prefix_len as u64 + bridged_run_bytes(&ranges, KEY_INDEX_SET_PROBE_MAX_RUNS);
        out.most_buckets = out.most_buckets.max(buckets.len());
        let plan =
            plan_key_index_leaf_set(&leaf[..prefix_len], &leaf_ref, &request, &own, usize::MAX)
                .expect("plan");
        assert_eq!(plan.runs().len(), buckets.len(), "one run per bucket");
        let read = |run: &std::ops::Range<u64>| &leaf[run.start as usize..run.end as usize];
        out.decompressed_bytes += match plan.entry_kind() {
            KeyIndexEntryKind::Posting => {
                let mut decoder = plan.posting_decoder::<()>();
                for run in plan.runs() {
                    decoder
                        .decode_next_run(read(run), limits, &mut |_| Some(()))
                        .expect("decode");
                }
                decoder.decompressed_bytes()
            }
            KeyIndexEntryKind::Entry => {
                let mut decoder = plan.decoder::<()>();
                for run in plan.runs() {
                    decoder
                        .decode_next_run(read(run), limits, &mut |_| Some(()))
                        .expect("decode");
                }
                decoder.decompressed_bytes()
            }
        };
    }
    out
}

/// `probe_key_index_leaf_set_ranged` over each touched kind-0 leaf (policy
/// `b_run` 64, no bridged-byte bound, an in-memory read, every reservation
/// granted), summed: `(get_requests, wire_bytes, decompressed_bytes)`.
fn catalog_probe(
    field: &str,
    leaves: &[Vec<u8>],
    key_type: KeyType,
    part_entry_count: u64,
    keys: &[Key8],
    limits: &KeyIndexLeafLimits,
) -> (u64, u64, u64) {
    let policy = KeyIndexSetPolicy {
        b_run: KEY_INDEX_SET_PROBE_MAX_RUNS,
        max_bridged_bytes: u64::MAX,
    };
    let mut sum = (0u64, 0u64, 0u64);
    for leaf in leaves {
        let leaf_ref = verify_key_index_leaf(leaf, limits)
            .expect("verify")
            .leaf_ref();
        let own = keys_in(&leaf_ref, keys);
        if own.is_empty() {
            continue;
        }
        let request = leaf_request(field, key_type, part_entry_count);
        let probe = block_on(probe_key_index_leaf_set_ranged(
            &leaf_ref,
            &request,
            &own,
            limits,
            &policy,
            |range: std::ops::Range<u64>| {
                let bytes =
                    bytes::Bytes::copy_from_slice(&leaf[range.start as usize..range.end as usize]);
                async move { Ok::<bytes::Bytes, String>(bytes) }
            },
            |_| Some(()),
        ))
        .expect("probe");
        assert!(
            matches!(probe.answer, KeyIndexSetAnswer::Answered { .. }),
            "{field}: {:?}",
            probe.answer
        );
        sum.0 += u64::from(probe.get_requests);
        sum.1 += probe.wire_bytes;
        sum.2 += probe.decompressed_bytes;
    }
    sum
}

/// One fixture-L part's fields at `limits`, as `analyze_part_reads` encodes
/// them.
struct LFields {
    part: PartSeries,
    today: TodayLeaves,
    b: EncodedFieldOwned,
    c: EncodedFieldOwned,
    rank: EncodedFieldOwned,
    model: DiffModel,
    table: Vec<u8>,
}

type EncodedFieldOwned = ravel_bench::metrics_series_classes::EncodedField;

/// `series_class` keyed by skey with each series' class rank as its value.
fn rank_postings(
    part: &PartSeries,
    class_of: &[u64],
    rank_of_class: &[u64],
) -> Vec<KeyIndexPostingEntry> {
    part.series
        .keys()
        .zip(class_of)
        .map(|(skey, &class)| KeyIndexPostingEntry {
            key8: skey.to_be_bytes(),
            values: vec![rank_of_class[class as usize]],
        })
        .collect()
}

fn l_fields(fixture: &PartFixture, limits: &KeyIndexLeafLimits) -> LFields {
    let (part, _) = load_part_series(&fixture.list, fixture.read()).expect("load");
    let cls = classes(&part);
    let n = part.objects.len() as u64;
    let today = today_fields_at(&part, &cls, limits).expect("today");
    let b = class_postings_field(&class_lists(&part).lists, n, limits).expect("b");
    let c = series_postings_field(&part, limits).expect("c");
    let model = encode_diff_model(&cls.lists, DiffEncoding::Full).expect("d");
    let rank = encode_posting_field_at(
        METRICS_SERIES_CLASS_FIELD,
        KeyType::Id16,
        &rank_postings(&part, &cls.class_of, &model.rank_of_class),
        n,
        limits,
    )
    .expect("rank");
    let table = encode_min_max(&part);
    LFields {
        part,
        today,
        b,
        c,
        rank,
        model,
        table,
    }
}

/// One leaf pass's input: `(pass, field, leaves, key type, keys)`.
type LeafPassInput<'a> = (
    &'static str,
    &'static str,
    &'a [Vec<u8>],
    KeyType,
    Vec<Key8>,
);

/// The six leaf passes of `shared`'s statement over `fields`.
fn six_passes<'a>(
    fields: &'a LFields,
    shared: &ravel_bench::metrics_series_classes::SharedPasses,
) -> Vec<LeafPassInput<'a>> {
    let s: Vec<Key8> = shared.series.iter().map(|s| s.to_be_bytes()).collect();
    let mut c: Vec<Key8> = shared.classes.iter().map(|&c| key8_i64(c as i64)).collect();
    c.sort_unstable();
    vec![
        (
            "series_label",
            METRICS_SERIES_LABEL_FIELD,
            &fields.today.series_label.leaves,
            KeyType::Bytes,
            shared.pair_keys.clone(),
        ),
        (
            "series_class",
            METRICS_SERIES_CLASS_FIELD,
            &fields.today.series_class.leaves,
            KeyType::Id16,
            s.clone(),
        ),
        (
            "class_objects",
            METRICS_CLASS_OBJECTS_FIELD,
            &fields.today.class_objects.leaves,
            KeyType::I64,
            c.clone(),
        ),
        (
            "class_postings",
            METRICS_SERIES_CLASS_FIELD,
            &fields.b.leaves,
            KeyType::I64,
            c,
        ),
        (
            "series_postings",
            METRICS_SERIES_CLASS_FIELD,
            &fields.c.leaves,
            KeyType::Id16,
            s.clone(),
        ),
        (
            "series_rank",
            METRICS_SERIES_CLASS_FIELD,
            &fields.rank.leaves,
            KeyType::Id16,
            s,
        ),
    ]
}

/// R1: every pass's GETs and on-object bytes equal the leaf's own bucket
/// table (the prefix plus the located buckets, bridged by `bound_runs`' rule
/// above 64 buckets); its decompressed bytes equal the catalog's own decoder
/// run one bucket at a time, the same decoder and not an independent
/// figure; the kind-0 pass also equals `probe_key_index_leaf_set_ranged`,
/// which rejects posting leaves. (i) is one bridged leaf of each kind, (ii)
/// `q_job`'s six leaf passes on fixture L at a lowered ceiling.
#[test]
fn leaf_pass_costs_match_the_bucket_table_and_the_kind_0_probe() {
    let limits = KeyIndexLeafLimits::default();

    // (i) One leaf of 3,000 keys at 10 bucket bits, every third key probed.
    let mut keyed: Vec<(Key8, u64)> = (0..3_000u64)
        .map(|i| (splitmix(i ^ 0x4146).to_be_bytes(), i))
        .collect();
    keyed.sort_unstable();
    let postings: Vec<KeyIndexPostingEntry> = keyed
        .iter()
        .map(|&(key8, i)| KeyIndexPostingEntry {
            key8,
            values: vec![i],
        })
        .collect();
    let posting_leaf = encode_key_index_posting_leaf_with_bucket_bits(
        &KeyIndexPostingLeafInput {
            tenant_hash: ravel_types::TenantHash([0u8; 16]),
            signal: ravel_types::Signal::Metrics,
            part_blake3: ZERO_PART,
            part_entry_count: 3_000,
            field: METRICS_SERIES_CLASS_FIELD,
            key_type: KeyType::Id16,
            key8_lo: 0,
            key8_hi: u64::MAX,
            uncovered_entry_ordinals: &[],
            postings: &postings,
        },
        10,
        &limits,
    )
    .expect("posting leaf")
    .bytes;
    let entries: Vec<KeyIndexLeafEntry> = keyed
        .iter()
        .map(|&(key8, i)| KeyIndexLeafEntry {
            key8,
            entry_ordinal: i,
            blocks: vec![0],
        })
        .collect();
    let entry_leaf = encode_key_index_leaf_with_bucket_bits(
        &KeyIndexLeafInput {
            tenant_hash: ravel_types::TenantHash([0u8; 16]),
            signal: ravel_types::Signal::Metrics,
            part_blake3: ZERO_PART,
            part_entry_count: 3_000,
            field: METRICS_CLASS_OBJECTS_FIELD,
            key_type: KeyType::I64,
            key8_lo: 0,
            key8_hi: u64::MAX,
            uncovered_entry_ordinals: &[],
            entries: &entries,
        },
        10,
        &limits,
    )
    .expect("entry leaf")
    .bytes;
    let probed: Vec<Key8> = keyed.iter().step_by(3).map(|&(key8, _)| key8).collect();
    let expected: BTreeMap<Key8, Vec<u64>> = keyed
        .iter()
        .step_by(3)
        .map(|&(key8, i)| (key8, vec![i]))
        .collect();

    let posting_leaves = vec![posting_leaf];
    let posting_located = located(
        METRICS_SERIES_CLASS_FIELD,
        &posting_leaves,
        KeyType::Id16,
        3_000,
        &probed,
        &limits,
    );
    assert!(
        posting_located.most_buckets > 64,
        "precondition: the keys fall in {} buckets",
        posting_located.most_buckets
    );
    let mut answers = BTreeMap::new();
    let posting = leaf_pass(
        "series_class",
        &posting_leaves,
        KeyType::Id16,
        3_000,
        &probed,
        &limits,
        |key, values| {
            answers.insert(*key, values.to_vec());
        },
    )
    .expect("posting pass");
    assert_eq!(answers, expected, "the posting pass answers every key");
    assert_eq!(posting.get_requests, 65, "bridged: 1 + 64 runs");
    assert_eq!(posting.leaves, 1);
    assert_eq!(posting.keys, probed.len() as u64);
    assert_eq!(posting.prefix_on_object_bytes, posting_located.prefix_bytes);
    assert_eq!(
        posting.decompressed_bytes, posting_located.decompressed_bytes,
        "the posting pass decodes the located frames"
    );
    assert!(
        posting_located.bridged_on_object_bytes > posting_located.on_object_bytes,
        "precondition: gaps are bridged: {} <= {}",
        posting_located.bridged_on_object_bytes,
        posting_located.on_object_bytes
    );
    assert_eq!(
        posting.on_object_bytes, posting_located.bridged_on_object_bytes,
        "the posting pass reads the prefix and the bridged located buckets"
    );
    assert_eq!(
        posting.on_object_bytes,
        posting.prefix_on_object_bytes + posting.runs_on_object_bytes
    );

    let entry_leaves = vec![entry_leaf];
    let entry_located = located(
        METRICS_CLASS_OBJECTS_FIELD,
        &entry_leaves,
        KeyType::I64,
        3_000,
        &probed,
        &limits,
    );
    assert!(
        entry_located.most_buckets > 64,
        "precondition: the keys fall in {} buckets",
        entry_located.most_buckets
    );
    let mut answers = BTreeMap::new();
    let entry = leaf_pass(
        "class_objects",
        &entry_leaves,
        KeyType::I64,
        3_000,
        &probed,
        &limits,
        |key, values| {
            answers.insert(*key, values.to_vec());
        },
    )
    .expect("entry pass");
    assert_eq!(answers, expected, "the kind-0 pass answers every key");
    assert_eq!(entry.get_requests, 65, "bridged: 1 + 64 runs");
    assert_eq!(
        entry.on_object_bytes, entry_located.bridged_on_object_bytes,
        "the kind-0 pass reads the prefix and the bridged located buckets"
    );
    let entry_probe = catalog_probe(
        METRICS_CLASS_OBJECTS_FIELD,
        &entry_leaves,
        KeyType::I64,
        3_000,
        &probed,
        &limits,
    );
    assert_eq!(
        entry_probe.1, entry_located.bridged_on_object_bytes,
        "the bridged reference equals the catalog probe's wire bytes"
    );
    assert_eq!(
        (
            entry.get_requests,
            entry.on_object_bytes,
            entry.decompressed_bytes
        ),
        entry_probe,
        "the kind-0 pass equals the catalog set probe"
    );
    eprintln!(
        "R1 (i): posting {posting:?} against {posting_located:?}; kind 0 {entry:?} against \
         {entry_located:?}"
    );

    // No key reads nothing.
    let none = leaf_pass(
        "series_class",
        &posting_leaves,
        KeyType::Id16,
        3_000,
        &[],
        &limits,
        |_, _| panic!("no key, no answer"),
    )
    .expect("no key");
    assert_eq!(
        none,
        PassReads {
            pass: "series_class".to_string(),
            ..PassReads::default()
        }
    );

    // A leaf that does not answer, or lists uncovered entries, is an error
    // naming the pass and the leaf.
    let rejected = leaf_pass(
        "series_class",
        &posting_leaves,
        KeyType::Bytes,
        3_000,
        &probed,
        &limits,
        |_, _| {},
    )
    .expect_err("a key type the leaf does not carry");
    assert!(
        rejected.to_string().contains("series_class pass, leaf 0"),
        "{rejected}"
    );
    let uncovered_leaf = encode_key_index_posting_leaf_with_bucket_bits(
        &KeyIndexPostingLeafInput {
            tenant_hash: ravel_types::TenantHash([0u8; 16]),
            signal: ravel_types::Signal::Metrics,
            part_blake3: ZERO_PART,
            part_entry_count: 3_000,
            field: METRICS_SERIES_CLASS_FIELD,
            key_type: KeyType::Id16,
            key8_lo: 0,
            key8_hi: u64::MAX,
            uncovered_entry_ordinals: &[5],
            postings: &postings,
        },
        10,
        &limits,
    )
    .expect("uncovered leaf")
    .bytes;
    let uncovered = leaf_pass(
        "series_class",
        &[uncovered_leaf],
        KeyType::Id16,
        3_000,
        &probed,
        &limits,
        |_, _| {},
    )
    .expect_err("a leaf with an uncovered entry");
    assert!(
        uncovered
            .to_string()
            .contains("series_class pass, leaf 0: 1 uncovered entries"),
        "{uncovered}"
    );

    // (ii) Fixture L at the lowered ceiling.
    let fixture = fixture_l();
    let low = KeyIndexLeafLimits {
        max_body_bytes: LOWERED_CEILING,
    };
    let fields = l_fields(&fixture, &low);
    let n = fields.part.objects.len() as u64;
    let statements = l_statements();
    let shared = shared_passes(
        &fields.part,
        &fixture.list,
        &statements[1],
        &fields.today,
        &low,
    )
    .expect("shared");
    let mut most_leaves = 0u64;
    for (pass, field, leaves, key_type, keys) in six_passes(&fields, &shared) {
        let got = leaf_pass(pass, leaves, key_type, n, &keys, &low, |_, _| {}).expect(pass);
        let want = located(field, leaves, key_type, n, &keys, &low);
        assert!(want.most_buckets <= 64, "{pass}: unbridged");
        assert_eq!(
            want.bridged_on_object_bytes, want.on_object_bytes,
            "{pass}: unbridged, the bridged reference is the located sum"
        );
        assert_eq!(got.leaves, want.leaves, "{pass}: leaves");
        assert_eq!(got.keys, keys.len() as u64, "{pass}: keys");
        assert_eq!(got.get_requests, want.get_requests, "{pass}: get_requests");
        assert_eq!(
            got.prefix_on_object_bytes, want.prefix_bytes,
            "{pass}: prefix"
        );
        assert_eq!(
            got.on_object_bytes, want.on_object_bytes,
            "{pass}: on_object_bytes"
        );
        assert_eq!(
            got.decompressed_bytes, want.decompressed_bytes,
            "{pass}: decompressed_bytes"
        );
        if key_type == KeyType::I64 && field == METRICS_CLASS_OBJECTS_FIELD {
            assert_eq!(
                (
                    got.get_requests,
                    got.on_object_bytes,
                    got.decompressed_bytes
                ),
                catalog_probe(field, leaves, key_type, n, &keys, &low),
                "{pass}: the catalog set probe"
            );
        }
        eprintln!("R1 (ii) at {LOWERED_CEILING} B: {got:?}");
        most_leaves = most_leaves.max(got.leaves);
    }
    assert!(
        most_leaves >= 2,
        "precondition: some pass touches two or more leaves at {LOWERED_CEILING} B"
    );
}

fn pass_of<'a>(form: &'a FormReads, name: &str) -> &'a PassReads {
    form.passes
        .iter()
        .find(|p| p.pass == name)
        .unwrap_or_else(|| panic!("no pass {name}"))
}

fn routed(form: &FormReads) -> (u64, u64, u64, bool, u64) {
    (
        form.routed_objects_in_part,
        form.routed_objects_in_window,
        form.routed_objects_resolved,
        form.superset_of_holders,
        form.extra_objects_resolved,
    )
}

fn forms(
    statement: &ravel_bench::metrics_series_classes::StatementLeafReads,
) -> [(&'static str, &FormReads); 5] {
    [
        ("today", &statement.today),
        ("a", &statement.a_object_min_max_skey),
        ("b", &statement.b_class_postings),
        ("c", &statement.c_series_postings),
        ("d", &statement.d_class_diff_model),
    ]
}

/// R2: objects mode with both statements routes each form on fixture L as
/// worked out by hand, at the default ceiling and at the lowered one.
#[test]
fn leaf_reads_route_each_form_on_the_fixture() {
    let fixture = fixture_l();
    let statements = l_statements();
    assert_eq!(
        statements
            .iter()
            .map(|s| (s.id.as_str(), s.holders_json_series_holders))
            .collect::<Vec<_>>(),
        vec![("q_single", Some(2)), ("q_job", Some(4))]
    );
    assert_eq!(
        statements[0].fetch_window,
        ravel_bench::metrics_holders::FetchWindow {
            start_ns: 2_999,
            end_ns: 4_500
        }
    );
    let missing = leaf_read_statements(
        &holders_json(&[("q_single", Q_SINGLE, None)]),
        &["q_single".to_string()],
    )
    .expect("a missing series_holders");
    assert_eq!(missing[0].holders_json_series_holders, None);

    let default_limits = KeyIndexLeafLimits::default();
    let run = run_objects_reads(&fixture.list, fixture.read(), &default_limits, &statements)
        .expect("run");
    let r = &run.report;
    assert_eq!(
        (r.objects, r.shards, r.series, r.classes, r.holder_incidence),
        (9, 2, 8, 6, 16)
    );
    let reads = run.leaf_reads.as_ref().expect("leaf_reads");
    assert_eq!(reads.statements.len(), 2);
    let (single, job) = (&reads.statements[0], &reads.statements[1]);
    assert_eq!((single.id.as_str(), job.id.as_str()), ("q_single", "q_job"));
    let figures = |s: &ravel_bench::metrics_series_classes::StatementLeafReads| {
        (
            s.pair_keys,
            s.series,
            s.classes,
            s.objects_in_window,
            s.resolved_objects,
            s.holders_in_part,
            s.holders_resolved,
        )
    };
    assert_eq!(figures(single), (3, 1, 1, 6, 5, 3, 2));
    assert_eq!(figures(job), (2, 4, 3, 6, 5, 6, 4));
    let expected_routes = |s: &ravel_bench::metrics_series_classes::StatementLeafReads| {
        forms(s).map(|(name, form)| (name, routed(form)))
    };
    assert_eq!(
        expected_routes(single),
        [
            ("today", (3, 2, 2, true, 0)),
            ("a", (4, 3, 3, true, 1)),
            ("b", (3, 2, 2, true, 0)),
            ("c", (3, 2, 2, true, 0)),
            ("d", (3, 2, 2, true, 0)),
        ]
    );
    assert_eq!(
        expected_routes(job),
        [
            ("today", (6, 4, 4, true, 0)),
            ("a", (7, 5, 4, true, 0)),
            ("b", (6, 4, 4, true, 0)),
            ("c", (6, 4, 4, true, 0)),
            ("d", (6, 4, 4, true, 0)),
        ]
    );

    let names = |form: &FormReads| {
        form.passes
            .iter()
            .map(|p| p.pass.clone())
            .collect::<Vec<_>>()
    };
    for statement in [single, job] {
        let id = &statement.id;
        assert_eq!(
            names(&statement.today),
            ["series_label", "series_class", "class_objects"],
            "{id}"
        );
        assert_eq!(
            names(&statement.a_object_min_max_skey),
            ["series_label", "min_max_table"],
            "{id}"
        );
        assert_eq!(
            names(&statement.b_class_postings),
            ["series_label", "series_class", "class_postings"],
            "{id}"
        );
        assert_eq!(
            names(&statement.c_series_postings),
            ["series_label", "series_postings"],
            "{id}"
        );
        assert_eq!(
            names(&statement.d_class_diff_model),
            ["series_label", "series_rank", "diff_model_chunks"],
            "{id}"
        );
        for (name, form) in forms(statement) {
            for pass in &form.passes {
                assert_eq!(
                    pass.on_object_bytes,
                    pass.prefix_on_object_bytes + pass.runs_on_object_bytes,
                    "{id} {name} {}",
                    pass.pass
                );
            }
            assert_eq!(
                (
                    form.get_requests,
                    form.on_object_bytes,
                    form.decompressed_bytes
                ),
                (
                    form.passes.iter().map(|p| p.get_requests).sum(),
                    form.passes.iter().map(|p| p.on_object_bytes).sum(),
                    form.passes.iter().map(|p| p.decompressed_bytes).sum(),
                ),
                "{id} {name}: sums"
            );
        }
        let table = pass_of(&statement.a_object_min_max_skey, "min_max_table");
        assert_eq!(
            (
                table.get_requests,
                table.on_object_bytes,
                table.decompressed_bytes
            ),
            (1, 144, 0),
            "{id}"
        );
        let chunks = pass_of(&statement.d_class_diff_model, "diff_model_chunks");
        let d = &r.candidates.d_class_diff_model.cost;
        assert_eq!(
            (
                chunks.get_requests,
                chunks.prefix_on_object_bytes,
                chunks.on_object_bytes,
                Some(chunks.decompressed_bytes)
            ),
            (2, 4, d.bytes, d.decompressed_bytes),
            "{id}"
        );
    }
    let keys_and_leaves = |s: &ravel_bench::metrics_series_classes::StatementLeafReads| {
        [
            pass_of(&s.today, "series_label"),
            pass_of(&s.today, "series_class"),
            pass_of(&s.today, "class_objects"),
            pass_of(&s.b_class_postings, "class_postings"),
            pass_of(&s.c_series_postings, "series_postings"),
            pass_of(&s.d_class_diff_model, "series_rank"),
            pass_of(&s.a_object_min_max_skey, "min_max_table"),
            pass_of(&s.d_class_diff_model, "diff_model_chunks"),
        ]
        .map(|p| (p.keys, p.leaves))
    };
    assert_eq!(
        keys_and_leaves(single),
        [
            (3, 1),
            (1, 1),
            (1, 1),
            (1, 1),
            (1, 1),
            (1, 1),
            (1, 0),
            (1, 0)
        ]
    );
    assert_eq!(
        keys_and_leaves(job),
        [
            (2, 1),
            (4, 1),
            (3, 1),
            (3, 1),
            (4, 1),
            (4, 1),
            (4, 0),
            (3, 0)
        ]
    );

    // The lowered ceiling: the same routes and statement figures, and each
    // leaf pass equal to leaf_pass on the same leaves and keys.
    let low = KeyIndexLeafLimits {
        max_body_bytes: LOWERED_CEILING,
    };
    let low_run =
        run_objects_reads(&fixture.list, fixture.read(), &low, &statements).expect("low run");
    let low_reads = low_run.leaf_reads.as_ref().expect("leaf_reads");
    let fields = l_fields(&fixture, &low);
    let n = fields.part.objects.len() as u64;
    for (default_statement, low_statement) in reads.statements.iter().zip(&low_reads.statements) {
        let id = &low_statement.id;
        assert_eq!(figures(default_statement), figures(low_statement), "{id}");
        assert_eq!(
            expected_routes(default_statement),
            expected_routes(low_statement),
            "{id}"
        );
        let statement = statements.iter().find(|s| &s.id == id).expect("statement");
        let shared = shared_passes(&fields.part, &fixture.list, statement, &fields.today, &low)
            .expect("shared");
        let in_forms = [
            pass_of(&low_statement.today, "series_label"),
            pass_of(&low_statement.today, "series_class"),
            pass_of(&low_statement.today, "class_objects"),
            pass_of(&low_statement.b_class_postings, "class_postings"),
            pass_of(&low_statement.c_series_postings, "series_postings"),
            pass_of(&low_statement.d_class_diff_model, "series_rank"),
        ];
        for ((pass, _, leaves, key_type, keys), reported) in
            six_passes(&fields, &shared).into_iter().zip(in_forms)
        {
            let direct = leaf_pass(pass, leaves, key_type, n, &keys, &low, |_, _| {}).expect(pass);
            assert_eq!(reported, &direct, "{id} {pass}");
        }
        for (name, form) in forms(low_statement) {
            assert_eq!(
                pass_of(form, "series_label"),
                pass_of(&low_statement.today, "series_label"),
                "{id} {name}"
            );
        }
    }
}

/// R3: each form's routes come from the leaves it is given: correct leaves
/// cover `q_job`'s resolved holders, and each defective form misses one.
#[test]
fn a_defective_form_misses_a_holder() {
    let fixture = fixture_l();
    let limits = KeyIndexLeafLimits::default();
    let fields = l_fields(&fixture, &limits);
    let part = &fields.part;
    let n = part.objects.len() as u64;
    let statements = l_statements();
    let shared =
        shared_passes(part, &fixture.list, &statements[1], &fields.today, &limits).expect("shared");
    let resolved = |form: &FormReads| (form.routed_objects_resolved, form.superset_of_holders);

    let correct = [
        (
            "today",
            today_reads(&shared, &fields.today.class_objects, &limits).expect("today"),
        ),
        ("a", min_max_reads(&shared, part, &fields.table).expect("a")),
        (
            "b",
            class_postings_reads(&shared, &fields.b, &limits).expect("b"),
        ),
        (
            "c",
            series_postings_reads(&shared, &fields.c, &limits).expect("c"),
        ),
        (
            "d",
            diff_model_reads(&shared, &fields.rank, &fields.model, &limits).expect("d"),
        ),
    ];
    for (name, form) in &correct {
        assert_eq!(resolved(form), (4, true), "{name}: correct leaves");
    }

    let cls = classes(part);
    assert_eq!(cls.lists[0], vec![1, 3], "class 0 is skey 10's");
    let mut cut = cls.clone();
    cut.lists[0] = vec![1];
    let today_cut = today_fields_at(part, &cut, &limits).expect("cut today");
    let cut_lists: Vec<&[u64]> = cut.lists.iter().map(Vec::as_slice).collect();
    let b_cut = class_postings_field(&cut_lists, n, &limits).expect("cut b");
    let mut part_cut = part.clone();
    part_cut.series.get_mut(&10).expect("skey 10").ordinals = vec![1];
    let c_cut = series_postings_field(&part_cut, &limits).expect("cut c");
    let omit = encode_diff_model(&cls.lists, DiffEncoding::OmitAdded).expect("omit");
    assert_eq!(omit.rank_of_class, fields.model.rank_of_class);
    let mut table_cut = fields.table.clone();
    table_cut[48..56].copy_from_slice(&u64::MAX.to_be_bytes());
    table_cut[56..64].copy_from_slice(&0u64.to_be_bytes());

    let defective = [
        (
            "today",
            today_reads(&shared, &today_cut.class_objects, &limits).expect("today"),
            3,
        ),
        ("a", min_max_reads(&shared, part, &table_cut).expect("a"), 3),
        (
            "b",
            class_postings_reads(&shared, &b_cut, &limits).expect("b"),
            3,
        ),
        (
            "c",
            series_postings_reads(&shared, &c_cut, &limits).expect("c"),
            3,
        ),
        (
            "d",
            diff_model_reads(&shared, &fields.rank, &omit, &limits).expect("d"),
            2,
        ),
    ];
    for (name, form, want) in &defective {
        assert_eq!(resolved(form), (*want, false), "{name}: defective leaves");
    }
}

fn run_bin(
    fixture: &PartFixture,
    out: &std::path::Path,
    extra: &[&std::ffi::OsStr],
) -> std::process::Output {
    std::process::Command::new(env!("CARGO_BIN_EXE_metricsbench_series_classes"))
        .arg("objects")
        .arg("--objects-list")
        .arg(fixture.list_file())
        .arg("--objects-dir")
        .arg(fixture.objects_dir())
        .arg("--out")
        .arg(out)
        .args(extra)
        .output()
        .expect("run the bin")
}

/// R4: leaf reads add one top-level key and change nothing else, in the
/// library's document and in the bin's.
#[test]
fn leaf_reads_leave_the_report_unchanged() {
    let fixture = fixture_l();
    let statements = l_statements();
    let limits = KeyIndexLeafLimits::default();
    let plain = serde_json::to_string_pretty(
        &run_objects_at(
            &fixture.list,
            fixture.read(),
            &limits,
            ObjectsPath::Streaming,
        )
        .expect("plain"),
    )
    .expect("json");
    let with =
        run_objects_reads(&fixture.list, fixture.read(), &limits, &statements).expect("with");
    let mut without = with.clone();
    without.leaf_reads = None;
    assert_eq!(serde_json::to_string_pretty(&without).expect("json"), plain);
    assert!(!plain.contains("leaf_reads"));
    let with_text = serde_json::to_string_pretty(&with).expect("json");
    let top_keys: Vec<&str> = with_text
        .lines()
        .filter(|line| line.starts_with("  \""))
        .collect();
    assert!(
        top_keys
            .last()
            .is_some_and(|line| line.starts_with("  \"leaf_reads\": ")),
        "leaf_reads is the last top-level key: {top_keys:?}"
    );

    let dir = tempfile::tempdir().expect("tempdir");
    let out_plain = dir.path().join("plain.json");
    let output = run_bin(&fixture, &out_plain, &[]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let expected =
        serde_json::to_string_pretty(&run_objects(&fixture.list, fixture.read()).expect("run"))
            .expect("json")
            + "\n";
    assert_eq!(std::fs::read_to_string(&out_plain).expect("read"), expected);

    let holders = dir.path().join("holders.json");
    std::fs::write(&holders, l_holders_json()).expect("holders");
    let out_with = dir.path().join("with.json");
    let with_output = run_bin(
        &fixture,
        &out_with,
        &[
            "--leaf-read-holders".as_ref(),
            holders.as_os_str(),
            "--leaf-read-statements".as_ref(),
            "q_single,q_job".as_ref(),
        ],
    );
    assert!(
        with_output.status.success(),
        "{}",
        String::from_utf8_lossy(&with_output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&with_output.stdout),
        String::from_utf8_lossy(&output.stdout),
        "stdout"
    );
    let mut doc: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&out_with).expect("read")).expect("json");
    let leaf_reads = doc
        .as_object_mut()
        .expect("object")
        .remove("leaf_reads")
        .expect("leaf_reads");
    let plain_doc: serde_json::Value = serde_json::from_str(&expected).expect("json");
    assert_eq!(doc, plain_doc, "the document less leaf_reads");
    assert_eq!(
        leaf_reads,
        serde_json::to_value(with.leaf_reads.as_ref().expect("library leaf_reads")).expect("value"),
        "the bin's leaf_reads is the library's"
    );
    assert_eq!(
        leaf_reads
            .pointer("/statements")
            .and_then(|s| s.as_array())
            .map(|s| s.iter().map(|s| s["id"].clone()).collect::<Vec<_>>()),
        Some(vec![
            serde_json::json!("q_single"),
            serde_json::json!("q_job")
        ])
    );
}

/// R5: the leaf-read flags' refusals: clap's exit 2 for a flag without its
/// partner or beside --old-path, exit 66 naming the file or the id for a bad
/// holders file or statement, and no report in either case.
#[test]
fn the_bin_refuses_bad_leaf_read_inputs() {
    let fixture = fixture_l();
    let dir = tempfile::tempdir().expect("tempdir");
    let holders = dir.path().join("holders.json");
    std::fs::write(
        &holders,
        holders_json(&[
            ("q_single", Q_SINGLE, Some(2)),
            ("q_bare", "rate(m_a[5m])", None),
            (
                "q_two",
                r#"rate(m_a{job="api"}[5m]) / rate(m_b{job="api"}[5m])"#,
                None,
            ),
            ("q_log", r#"rate(ravel_log_lines{job="api"}[5m])"#, None),
            ("q_dup", Q_JOB, None),
            ("q_dup", Q_JOB, None),
        ]),
    )
    .expect("holders");
    let missing = dir.path().join("no-such-holders.json");
    let garbled = dir.path().join("garbled-holders.json");
    std::fs::write(&garbled, "{\"statements\": [").expect("garbled");
    let out = dir.path().join("out.json");
    let with_ids = |file: &std::path::Path, ids: &'static str| -> Vec<std::ffi::OsString> {
        vec![
            "--leaf-read-holders".into(),
            file.as_os_str().to_owned(),
            "--leaf-read-statements".into(),
            ids.into(),
        ]
    };
    let more: Vec<(&str, Vec<std::ffi::OsString>, String)> = vec![
        (
            "an unparsable holders file",
            with_ids(&garbled, "q_single"),
            garbled.display().to_string(),
        ),
        (
            "an id twice in the file",
            with_ids(&holders, "q_dup"),
            "q_dup".to_string(),
        ),
        (
            "an id named twice",
            with_ids(&holders, "q_single,q_single"),
            "q_single".to_string(),
        ),
        (
            "a log metric",
            with_ids(&holders, "q_log"),
            "q_log".to_string(),
        ),
    ];
    for (name, args, names) in more {
        let args: Vec<&std::ffi::OsStr> = args.iter().map(|a| a.as_os_str()).collect();
        let output = run_bin(&fixture, &out, &args);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(66), "{name}: {stderr}");
        assert!(stderr.contains(&names), "{name}: {stderr}");
        assert!(!out.exists(), "{name}: a report was written");
    }
    let cases: Vec<(&str, Vec<&std::ffi::OsStr>, i32, String)> = vec![
        (
            "statements alone",
            vec!["--leaf-read-statements".as_ref(), "q_single".as_ref()],
            2,
            String::new(),
        ),
        (
            "holders alone",
            vec!["--leaf-read-holders".as_ref(), holders.as_os_str()],
            2,
            String::new(),
        ),
        (
            "with --old-path",
            vec![
                "--leaf-read-holders".as_ref(),
                holders.as_os_str(),
                "--leaf-read-statements".as_ref(),
                "q_single".as_ref(),
                "--old-path".as_ref(),
            ],
            2,
            String::new(),
        ),
        (
            "a missing holders file",
            vec![
                "--leaf-read-holders".as_ref(),
                missing.as_os_str(),
                "--leaf-read-statements".as_ref(),
                "q_single".as_ref(),
            ],
            66,
            missing.display().to_string(),
        ),
        (
            "an absent id",
            vec![
                "--leaf-read-holders".as_ref(),
                holders.as_os_str(),
                "--leaf-read-statements".as_ref(),
                "q_single,q_absent".as_ref(),
            ],
            66,
            "q_absent".to_string(),
        ),
        (
            "no positive equality",
            vec![
                "--leaf-read-holders".as_ref(),
                holders.as_os_str(),
                "--leaf-read-statements".as_ref(),
                "q_bare".as_ref(),
            ],
            66,
            "q_bare".to_string(),
        ),
        (
            "two selectors",
            vec![
                "--leaf-read-holders".as_ref(),
                holders.as_os_str(),
                "--leaf-read-statements".as_ref(),
                "q_two".as_ref(),
            ],
            66,
            "q_two".to_string(),
        ),
    ];
    for (name, args, code, names) in cases {
        let output = run_bin(&fixture, &out, &args);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(code), "{name}: {stderr}");
        assert!(stderr.contains(&names), "{name}: {stderr}");
        assert!(!out.exists(), "{name}: a report was written");
    }
}

/// R6: chunk runs are the maximal runs of consecutive chunk indexes.
#[test]
fn diff_chunk_runs_group_consecutive_chunks() {
    assert_eq!(diff_chunk_runs(&[]), Vec::<std::ops::Range<u64>>::new());
    assert_eq!(diff_chunk_runs(&[0, 63]), vec![0..1]);
    assert_eq!(
        diff_chunk_runs(&[1000, 0, 64, 200, 63]),
        vec![0..2, 3..4, 15..16]
    );
}

/// Runs the bin on fixture L with `document` as the holders file and
/// `q_single` named, and asserts exit 66, `expected` in stderr and no
/// report.
fn assert_bin_refuses_holders(fixture: &PartFixture, document: &str, expected: &str) {
    let dir = tempfile::tempdir().expect("tempdir");
    let holders = dir.path().join("holders.json");
    std::fs::write(&holders, document).expect("holders");
    let out = dir.path().join("out.json");
    let output = run_bin(
        fixture,
        &out,
        &[
            "--leaf-read-holders".as_ref(),
            holders.as_os_str(),
            "--leaf-read-statements".as_ref(),
            "q_single".as_ref(),
        ],
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(66), "{stderr}");
    let expected = expected.replace("{holders}", &holders.display().to_string());
    assert!(stderr.contains(&expected), "want {expected:?} in {stderr}");
    assert!(!out.exists(), "a report was written");
}

/// q_single on fixture L's window with `named_in_window` given.
fn q_single_named(named_in_window: u64) -> HoldersStatement<'static> {
    (
        "q_single",
        Q_SINGLE,
        (2_999, 4_500),
        Some(2),
        named_in_window,
    )
}

/// A holders file whose `objects_l0` is not the list's L0 count is another
/// part's, and one without `objects_l0` does not parse.
#[test]
fn refuses_a_holders_file_of_another_part_by_l0() {
    let fixture = fixture_l();
    assert_bin_refuses_holders(
        &fixture,
        &holders_json_with(8, 0, &[q_single_named(5)]),
        "holders.json objects_l0 is 8, the objects list has 9 L0 objects",
    );
    let mut document: serde_json::Value =
        serde_json::from_str(&holders_json_with(9, 0, &[q_single_named(5)])).expect("json");
    document
        .as_object_mut()
        .expect("object")
        .remove("objects_l0")
        .expect("objects_l0");
    assert_bin_refuses_holders(
        &fixture,
        &document.to_string(),
        "{holders}: leaf reads: holders.json does not parse: missing field `objects_l0`",
    );
}

/// A holders file whose `objects_l1` is not the list's L1 count is another
/// part's.
#[test]
fn refuses_a_holders_file_of_another_part_by_l1() {
    let fixture = fixture_l();
    assert_bin_refuses_holders(
        &fixture,
        &holders_json_with(9, 1, &[q_single_named(5)]),
        "holders.json objects_l1 is 1, the objects list has 0 L1 objects",
    );
}

/// With no L1 object listed, a statement's `named_in_window` must equal the
/// tool's resolved set.
#[test]
fn refuses_a_named_in_window_mismatch() {
    let fixture = fixture_l();
    assert_bin_refuses_holders(
        &fixture,
        &holders_json_with(9, 0, &[q_single_named(4)]),
        "statement q_single: holders.json named_in_window is 4, the tool's resolved_objects is 5",
    );
}

/// With an L1 object listed, `named_in_window` (which counts L1 objects) is
/// not compared, and the report carries it beside `resolved_objects`.
#[test]
fn named_in_window_is_reported_with_l1_objects() {
    let fixture = fixture_l();
    let mut list = fixture.list.clone();
    list.push(ListedObject {
        key: "t/elsewhere/l1-0".to_string(),
        level: "L1".to_string(),
        min_event_ts_ns: 0,
        max_event_ts_ns: 0,
    });
    let statements = leaf_read_statements(
        &holders_json_with(9, 1, &[q_single_named(4)]),
        &["q_single".to_string()],
    )
    .expect("statements");
    let run = run_objects_reads(
        &list,
        fixture.read(),
        &KeyIndexLeafLimits::default(),
        &statements,
    )
    .expect("run");
    let reads = run.leaf_reads.as_ref().expect("leaf_reads");
    let single = &reads.statements[0];
    assert_eq!(
        (single.holders_json_named_in_window, single.resolved_objects),
        (4, 5)
    );
}

/// A window that holds no object resolves nothing and routes nothing in it,
/// while the part's holders, the routes in the part and every pass's cost
/// are those of the same selector over a window that holds objects.
#[test]
fn leaf_reads_with_an_empty_window() {
    let fixture = fixture_l();
    let statements = leaf_read_statements(
        &holders_json_with(
            9,
            0,
            &[
                ("q_single", Q_SINGLE, (2_999, 4_500), Some(2), 5),
                ("q_none", Q_SINGLE, (10, 20), Some(2), 0),
            ],
        ),
        &["q_single".to_string(), "q_none".to_string()],
    )
    .expect("statements");
    let run = run_objects_reads(
        &fixture.list,
        fixture.read(),
        &KeyIndexLeafLimits::default(),
        &statements,
    )
    .expect("run");
    let reads = run.leaf_reads.as_ref().expect("leaf_reads");
    let (single, none) = (&reads.statements[0], &reads.statements[1]);
    assert_eq!(
        (single.id.as_str(), none.id.as_str()),
        ("q_single", "q_none")
    );
    assert_eq!(
        (single.holders_json_named_in_window, single.resolved_objects),
        (5, 5)
    );
    assert_eq!(
        (
            none.objects_in_window,
            none.resolved_objects,
            none.holders_json_named_in_window,
            none.holders_in_part,
            none.holders_resolved,
            none.pair_keys,
            none.series,
            none.classes,
        ),
        (0, 0, 0, 3, 0, 3, 1, 1)
    );
    let in_part: Vec<(&str, u64)> = forms(single)
        .iter()
        .map(|(name, form)| (*name, form.routed_objects_in_part))
        .collect();
    assert_eq!(
        in_part,
        [("today", 3), ("a", 4), ("b", 3), ("c", 3), ("d", 3)]
    );
    for ((name, form), (_, single_form)) in forms(none).into_iter().zip(forms(single)) {
        assert_eq!(
            routed(form),
            (single_form.routed_objects_in_part, 0, 0, true, 0),
            "{name}"
        );
        assert_eq!(form.passes, single_form.passes, "{name}: passes");
    }
}

/// (d) on a model of four chunks: each rank `r` routes to entry `r mod 64`
/// of chunk `r / 64`, and the chunks read are runs 0..2 and 3..4 only.
#[test]
fn diff_model_reads_route_across_chunks() {
    let limits = KeyIndexLeafLimits::default();
    let lists: Vec<Vec<u64>> = (0..200u64).map(|k| vec![k]).collect();
    let model = encode_diff_model(&lists, DiffEncoding::Full).expect("model");
    assert_eq!(model.chunks.len(), 4, "precondition: four chunks");
    assert!(
        (0..200u64).all(|k| model.rank_of_class[k as usize] == k),
        "precondition: rank k is class k"
    );
    let skeys = [1_005u64, 1_063, 1_064, 1_199];
    let ranks = [5u64, 63, 64, 199];
    let postings: Vec<KeyIndexPostingEntry> = skeys
        .iter()
        .zip(ranks)
        .map(|(skey, rank)| KeyIndexPostingEntry {
            key8: skey.to_be_bytes(),
            values: vec![rank],
        })
        .collect();
    let rank_field = encode_posting_field_at(
        METRICS_SERIES_CLASS_FIELD,
        KeyType::Id16,
        &postings,
        200,
        &limits,
    )
    .expect("rank field");
    let shared = ravel_bench::metrics_series_classes::SharedPasses {
        statement: LeafReadStatement {
            id: "q_chunks".to_string(),
            promql: Q_SINGLE.to_string(),
            fetch_window: ravel_bench::metrics_holders::FetchWindow {
                start_ns: 0,
                end_ns: 0,
            },
            holders_json_series_holders: None,
            holders_json_objects_l0: 200,
            holders_json_objects_l1: 0,
            holders_json_named_in_window: 0,
        },
        part_entry_count: 200,
        pair_keys: Vec::new(),
        in_window: vec![true; 200],
        resolved: vec![true; 200],
        holders: ranks.to_vec(),
        series: skeys.to_vec(),
        classes: Vec::new(),
        series_label: PassReads {
            pass: "series_label".to_string(),
            ..PassReads::default()
        },
        series_class: PassReads {
            pass: "series_class".to_string(),
            ..PassReads::default()
        },
    };
    let form = diff_model_reads(&shared, &rank_field, &model, &limits).expect("d");

    let series_rank = pass_of(&form, "series_rank");
    assert_eq!((series_rank.keys, series_rank.leaves), (4, 1));
    assert!(
        !model.chunks[2].is_empty(),
        "precondition: chunk 2 has bytes"
    );
    let read = [0usize, 1, 3];
    let runs_bytes: u64 = read.iter().map(|&i| model.chunks[i].len() as u64).sum();
    let decompressed: u64 = read
        .iter()
        .map(|&i| {
            zstd::decode_all(model.chunks[i].as_slice())
                .expect("zstd")
                .len() as u64
        })
        .sum();
    let chunks = pass_of(&form, "diff_model_chunks");
    assert_eq!(
        (
            chunks.keys,
            chunks.get_requests,
            chunks.prefix_on_object_bytes,
            chunks.runs_on_object_bytes,
            chunks.on_object_bytes,
            chunks.decompressed_bytes
        ),
        (4, 3, 16, runs_bytes, 16 + runs_bytes, decompressed)
    );
    assert_eq!(routed(&form), (4, 4, 4, true, 0));
    assert_eq!(
        form.get_requests,
        form.passes.iter().map(|p| p.get_requests).sum::<u64>()
    );
}

/// The blake3 hex of a run's pretty JSON document.
fn run_digest(run: &ravel_bench::metrics_series_classes::SeriesClassRun) -> String {
    let pretty = serde_json::to_string_pretty(run).expect("json");
    blake3::hash(pretty.as_bytes()).to_hex().to_string()
}

/// P1: on lists holding an L0 object, objects mode writes the document the
/// base wrote; the three digests were taken on the base before the L1 order
/// existed.
#[test]
fn objects_documents_on_lists_with_l0_match_the_base() {
    let tenant = ravel_types::TenantId::new("series-classes-paths");
    let fixtures = [
        (
            "fixture L",
            fixture_l(),
            "00c2e9186b04dcfbab2e91c3bcbf41573c52ab3b650f08506ec94199a6056bb3",
        ),
        (
            "4x2x8x50",
            generated_fixture(&tenant, 4, 2, 8, 50, 0),
            "7ecee4945ba1bebe67ec58ef76bf4d6a1853a3fced2401094a80a22815ac00a7",
        ),
        (
            "3x2x4x20 with an L1 line",
            generated_fixture(&tenant, 3, 2, 4, 20, 1),
            "355af80206e0b4c5dd21c9e82017d457722030d44689cfb05922ab040c54b846",
        ),
    ];
    let mut got = Vec::new();
    for (name, fixture, expected) in &fixtures {
        let run = run_objects(&fixture.list, fixture.read())
            .unwrap_or_else(|e| panic!("{name}: objects mode: {e}"));
        let digest = run_digest(&run);
        eprintln!("P1 {name}: {digest}");
        got.push((*name, digest, *expected));
    }
    for (name, digest, expected) in got {
        assert_eq!(digest, expected, "{name}");
    }
}

/// Lowercase hex of `bytes`.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Writes `list` as `catalog list --json` lines at `path`.
fn write_list(path: &std::path::Path, list: &[ListedObject]) {
    let mut lines = String::new();
    for listed in list {
        lines.push_str(&serde_json::to_string(listed).expect("json"));
        lines.push('\n');
    }
    std::fs::write(path, lines).expect("write list");
}

/// The bin's objects mode on the list at `list` and the objects of
/// `fixture`, writing `out`.
fn run_bin_list(
    fixture: &PartFixture,
    list: &std::path::Path,
    out: &std::path::Path,
    extra: &[&std::ffi::OsStr],
) -> std::process::Output {
    std::process::Command::new(env!("CARGO_BIN_EXE_metricsbench_series_classes"))
        .arg("objects")
        .arg("--objects-list")
        .arg(list)
        .arg("--objects-dir")
        .arg(fixture.objects_dir())
        .arg("--out")
        .arg(out)
        .args(extra)
        .output()
        .expect("run the bin")
}

/// The ingest hour of fixtures K and F: the first hour of a UTC day.
const L1_HOUR: u32 = 498_000;

const NS_PER_HOUR: i64 = 3_600 * 1_000_000_000;

/// One L1 object of a fixture: its key fields and its series.
struct L1Spec {
    hour: u32,
    shard: u32,
    input_set_hash16: &'static str,
    part: u32,
    content16: &'static str,
    series: Vec<(ravel_types::SeriesId, ravel_types::LabelSet)>,
}

fn l1_key(tenant: &ravel_types::TenantId, spec: &L1Spec) -> String {
    ravel_commit::keys::l1_part_key(
        &tenant.hash(),
        ravel_types::Signal::Metrics,
        spec.shard,
        spec.hour,
        spec.input_set_hash16,
        spec.part,
        spec.content16,
    )
    .expect("l1 key")
}

/// Writes `specs` as RSEG v5 objects at their L1 keys and lists them as L1
/// objects in the order given.
fn write_l1_fixture(tenant: &ravel_types::TenantId, specs: Vec<L1Spec>) -> PartFixture {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut list = Vec::new();
    for spec in specs {
        let key = l1_key(tenant, &spec);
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
            level: "L1".to_string(),
            min_event_ts_ns: 0,
            max_event_ts_ns: 0,
        });
    }
    write_list(&dir.path().join("list.jsonl"), &list);
    PartFixture { dir, list }
}

const K_TENANT: &str = "series-classes-l1-order";

/// Fixture K's five specs `ka` to `ke`, in list order.
fn k_specs(tenant: &ravel_types::TenantId) -> Vec<L1Spec> {
    let s = |n: u64| labelled(tenant, "k", &[("i", n.to_string())]);
    let h = L1_HOUR;
    vec![
        L1Spec {
            hour: h,
            shard: 0,
            input_set_hash16: "0200000000000000",
            part: 0,
            content16: "dddd000000000000",
            series: vec![s(1), s(2)],
        },
        L1Spec {
            hour: h + 1,
            shard: 0,
            input_set_hash16: "0100000000000000",
            part: 0,
            content16: "ffff000000000000",
            series: vec![s(2), s(3)],
        },
        L1Spec {
            hour: h,
            shard: 0,
            input_set_hash16: "0100000000000000",
            part: 0,
            content16: "bbbb000000000000",
            series: vec![s(1), s(4), s(5)],
        },
        L1Spec {
            hour: h,
            shard: 1,
            input_set_hash16: "0200000000000000",
            part: 0,
            content16: "eeee000000000000",
            series: vec![s(6), s(7)],
        },
        L1Spec {
            hour: h,
            shard: 0,
            input_set_hash16: "0100000000000000",
            part: 1,
            content16: "aaaa000000000000",
            series: vec![s(4), s(8), s(1)],
        },
    ]
}

/// Fixture K: five L1 objects listed as `ka`, `kb`, `kc`, `kd`, `ke`; its
/// fold order is `kc`, `ke`, `ka`, `kd`, `kb`. Returns the keys in list order.
fn fixture_k() -> (PartFixture, Vec<String>) {
    let tenant = ravel_types::TenantId::new(K_TENANT);
    let fixture = write_l1_fixture(&tenant, k_specs(&tenant));
    let keys = fixture.list.iter().map(|o| o.key.clone()).collect();
    (fixture, keys)
}

/// Fixture F: a compacted and folded L1 part, its objects in a tempdir and
/// listed by key descending.
struct FoldedL1 {
    fixture: PartFixture,
    /// The part's entries' L1 keys, in part order.
    expected: Vec<String>,
    /// The fold's own figures for the part.
    fold: SeriesIndexOverCapPart,
    /// Entries per `(hour, shard)`.
    parts_per_bucket: BTreeMap<(u32, u32), usize>,
}

/// The cap that makes some fixture F bucket publish two or more parts.
const F_MAX_L1_PART_BYTES: u64 = 1_500;

/// Series per shard of fixture F.
const F_SERIES_PER_SHARD: usize = 96;

/// Builds fixture F: per shard [`F_SERIES_PER_SHARD`] series, in id order
/// half in the first hour only, a quarter in the second only and a quarter in
/// both, writing 10 to 50 samples a flush; three L0 flushes per `(shard,
/// hour)` bucket written as `build_bucket_of` writes them, each bucket
/// compacted at [`F_MAX_L1_PART_BYTES`], then folded with the series index on
/// at a cap ratio of 1 ppm. The first hour's three buckets in part order end
/// past ordinal 128, so a numbering with the hour taken as 0 moves objects
/// across the one-byte ordinal boundary.
async fn fixture_f() -> FoldedL1 {
    use ravel_object_store::ObjectStoreBackend;
    use ravel_segment::{
        IngestBounds, SegmentIdentity, SegmentWriter, SeriesInputV3, SeriesValues, VERSION_V7,
    };

    let tenant = ravel_types::TenantId::new("series-classes-l1-fold");
    let tenant_hash = tenant.hash();
    let store = std::sync::Arc::new(ravel_object_store::memory::MemoryStore::new());
    let hours = [L1_HOUR, L1_HOUR + 1];
    let now_ns = i64::from(L1_HOUR + 1) * NS_PER_HOUR + 3 * NS_PER_HOUR;

    let mut by_shard: [Vec<(ravel_types::SeriesId, ravel_types::LabelSet)>; 2] =
        [Vec::new(), Vec::new()];
    let mut n = 0u64;
    while by_shard.iter().any(|s| s.len() < F_SERIES_PER_SHARD) {
        let series = labelled(&tenant, &format!("f{}", n % 3), &[("i", n.to_string())]);
        let shard = ravel_types::shard_for(&series.0, 2) as usize;
        if by_shard[shard].len() < F_SERIES_PER_SHARD {
            by_shard[shard].push(series);
        }
        n += 1;
    }
    for list in &mut by_shard {
        list.sort_by(|a, b| a.0.0.cmp(&b.0.0));
    }

    for shard in 0..2u32 {
        for (h, &hour) in hours.iter().enumerate() {
            let hour_start = i64::from(hour) * NS_PER_HOUR;
            let held: Vec<(usize, &(ravel_types::SeriesId, ravel_types::LabelSet))> = by_shard
                [shard as usize]
                .iter()
                .enumerate()
                .filter(|(i, _)| if h == 0 { i % 4 != 2 } else { i % 4 >= 2 })
                .collect();
            for seq in 1..=3u64 {
                let inputs: Vec<SeriesInputV3> = held
                    .iter()
                    .map(|&(i, (id, labels))| SeriesInputV3 {
                        series_id: *id,
                        labels: labels.clone(),
                        values: SeriesValues::Scalar(
                            (0..10 * (1 + i as u64 % 5))
                                .map(|k| {
                                    let step = (seq - 1) * 60 + k;
                                    ravel_types::Sample {
                                        ts_ns: hour_start + step as i64 * 15_000_000_000,
                                        value: (splitmix(
                                            u64::from(shard) << 40
                                                | (h as u64) << 32
                                                | (i as u64) << 16
                                                | step,
                                        ) % 100_000)
                                            as f64
                                            / 7.0,
                                    }
                                })
                                .collect(),
                        ),
                    })
                    .collect();
                let writer_id = uuid::Uuid::from_u128(
                    u128::from(shard) * 1_000 + (h as u128) * 100 + u128::from(seq),
                );
                let created = hour_start + 50 * 60 * 1_000_000_000 + seq as i64;
                let written = SegmentWriter::write_histograms(
                    inputs,
                    SegmentIdentity {
                        tenant_hash: tenant_hash.0,
                        shard,
                        writer_id: writer_id.to_string(),
                        writer_epoch: 1,
                        writer_seq: seq,
                    },
                    IngestBounds {
                        min_ingest_ts_ns: hour_start,
                        max_ingest_ts_ns: created,
                    },
                )
                .expect("write L0");
                let rec = ravel_commit::record::build(ravel_commit::record::NewCommitRecord {
                    tenant_hash,
                    signal: ravel_types::Signal::Metrics,
                    shard,
                    writer_id,
                    writer_epoch: 1,
                    writer_seq: seq,
                    object_size: written.bytes.len() as u64,
                    content_hash: written.summary.blake3,
                    sample_count: written.summary.sample_count,
                    series_count: written.summary.series_count,
                    min_event_ts_ns: written.summary.min_event_ts_ns,
                    max_event_ts_ns: written.summary.max_event_ts_ns,
                    min_ingest_ts_ns: hour_start,
                    max_ingest_ts_ns: created,
                    segment_format_version: u32::from(VERSION_V7),
                    created_unix_ns: created,
                    ingest_hour_bucket: hour,
                })
                .expect("commit record");
                let commit_key =
                    ravel_commit::keys::commit_key_for_record(&rec).expect("commit key");
                for (key, bytes) in [
                    (rec.object_key.clone(), written.bytes.clone()),
                    (
                        commit_key,
                        bytes::Bytes::from(ravel_commit::record::encode(&rec)),
                    ),
                ] {
                    store
                        .put(
                            &key,
                            bytes,
                            ravel_object_store::PutOptions::create_if_absent(),
                        )
                        .await
                        .expect("put L0");
                }
            }
        }
    }

    let compactor = ravel_maintain::CompactorConfig {
        max_l1_part_bytes: F_MAX_L1_PART_BYTES,
        ..ravel_maintain::CompactorConfig::default()
    };
    for shard in 0..2u32 {
        for &hour in &hours {
            let outcome = ravel_maintain::compact_bucket(
                store.as_ref(),
                &ravel_maintain::FixedClock::new(now_ns),
                &compactor,
                &ravel_maintain::Bucket::new(
                    tenant_hash,
                    ravel_types::Signal::Metrics,
                    shard,
                    hour,
                ),
            )
            .await
            .expect("compact_bucket");
            assert!(
                matches!(
                    outcome,
                    ravel_maintain::CompactionOutcome::Compacted {
                        publish: ravel_maintain::PublishOutcome::Published,
                        ..
                    }
                ),
                "precondition: shard {shard} hour {hour} compacts and publishes: {outcome:?}"
            );
        }
    }

    let backend: std::sync::Arc<dyn ObjectStoreBackend> = store.clone();
    let catalog = ravel_catalog::Catalog::new(
        std::sync::Arc::clone(&backend),
        ravel_catalog::CatalogConfig {
            shard_count: 2,
            build_key_index_leaves: true,
            metrics_label_index: true,
            metrics_series_index: true,
            metrics_series_index_max_ratio_ppm: 1,
            ..ravel_catalog::CatalogConfig::default()
        },
    )
    .expect("catalog");
    let report = catalog
        .fold_with_seal_through(
            &tenant_hash,
            ravel_types::Signal::Metrics,
            uuid::Uuid::from_u128(4146),
            now_ns,
            &[],
            None,
            &ravel_catalog::RefoldRequest::new(),
            Some(L1_HOUR + 1),
        )
        .await
        .expect("fold");
    let mut over_cap = report.metrics_series_index_over_cap_parts;
    assert_eq!(over_cap.len(), 1, "precondition: exactly one over-cap part");
    let fold = over_cap.remove(0);

    let get = |key: String| {
        let backend = std::sync::Arc::clone(&backend);
        async move {
            backend
                .get(&key, ravel_object_store::GetRange::Full)
                .await
                .unwrap_or_else(|e| panic!("{key}: {e}"))
                .data
        }
    };
    let head = ravel_catalog::decode_head(
        &get(format!(
            "t/{}/catalog/{}/HEAD",
            tenant_hash.to_hex(),
            ravel_types::Signal::Metrics.key_prefix()
        ))
        .await,
    )
    .expect("HEAD");
    let part_ref = head
        .parts
        .iter()
        .find(|p| hex(&p.blake3) == fold.part_blake3)
        .expect("the over-cap part is in HEAD");
    let part = ravel_catalog::decode_part(
        &get(part_ref.key.clone()).await,
        &ravel_catalog::PartLimits::default(),
    )
    .expect("part");
    assert!(
        part.entries.iter().all(|e| e.level == 1),
        "precondition: every entry is L1"
    );
    let mut parts_per_bucket: BTreeMap<(u32, u32), usize> = BTreeMap::new();
    for e in &part.entries {
        *parts_per_bucket
            .entry((e.ingest_hour_bucket, e.shard))
            .or_default() += 1;
    }
    eprintln!(
        "fixture F: {} entries, parts per (hour, shard) {parts_per_bucket:?}, series per \
         entry {:?}",
        part.entries.len(),
        part.entries
            .iter()
            .map(|e| e.series_count)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        parts_per_bucket
            .keys()
            .map(|(h, _)| *h)
            .collect::<BTreeSet<_>>(),
        hours.into_iter().collect::<BTreeSet<_>>(),
        "precondition: two hours"
    );
    assert_eq!(
        parts_per_bucket
            .keys()
            .map(|(_, s)| *s)
            .collect::<BTreeSet<_>>(),
        [0u32, 1].into_iter().collect::<BTreeSet<_>>(),
        "precondition: two shards"
    );
    assert!(
        parts_per_bucket.values().any(|&n| n >= 2),
        "precondition: a bucket with two or more parts: {parts_per_bucket:?}"
    );
    let expected: Vec<String> = part
        .entries
        .iter()
        .map(|e| {
            ravel_commit::keys::l1_part_key(
                &tenant_hash,
                ravel_types::Signal::Metrics,
                e.shard,
                e.ingest_hour_bucket,
                &hex(&e.writer_id[..8]),
                u32::try_from(e.writer_epoch).expect("part index"),
                &hex(&e.content_hash[..8]),
            )
            .expect("l1 key")
        })
        .collect();
    let mut as_strings = expected.clone();
    as_strings.sort();
    assert_ne!(
        expected, as_strings,
        "precondition: part order is not key order"
    );

    let snapshot = catalog
        .resolve(
            &tenant_hash,
            ravel_types::Signal::Metrics,
            ravel_types::TimeRange {
                start_ns: i64::from(L1_HOUR) * NS_PER_HOUR,
                end_ns: i64::from(L1_HOUR + 2) * NS_PER_HOUR,
            },
            &[],
            now_ns,
        )
        .await
        .expect("resolve");
    let dir = tempfile::tempdir().expect("tempdir");
    let mut list = Vec::new();
    let mut hour_zero = Vec::new();
    for segment in snapshot.segments {
        assert!(
            matches!(segment.level, ravel_catalog::SegmentLevel::L1 { .. }),
            "precondition: {} resolves as L1",
            segment.data_object_key
        );
        let key = segment.data_object_key;
        let bytes = get(key.clone()).await;
        let path = dir.path().join("objects").join(&key);
        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
        std::fs::write(&path, &bytes).expect("write object");
        let parsed = ravel_commit::keys::parse_l1_part_key(&key).expect("l1 key");
        let mut writer_id = [0u8; 16];
        writer_id[..8].copy_from_slice(
            &u64::from_str_radix(&parsed.input_set_hash16, 16)
                .expect("hash16")
                .to_be_bytes(),
        );
        hour_zero.push(ObjectSeries {
            key: key.clone(),
            order: ObjectOrder {
                ingest_hour_bucket: 0,
                shard: parsed.shard,
                writer_id,
                epoch: u64::from(parsed.part_index),
                seq: 0,
            },
            series: object_series(&bytes).expect("object series"),
        });
        list.push(ListedObject {
            key,
            level: "L1".to_string(),
            min_event_ts_ns: segment.min_event_ts_ns,
            max_event_ts_ns: segment.max_event_ts_ns,
        });
    }
    let mut listed_keys: Vec<&str> = list.iter().map(|o| o.key.as_str()).collect();
    listed_keys.sort_unstable();
    assert_eq!(
        listed_keys,
        as_strings.iter().map(String::as_str).collect::<Vec<_>>(),
        "precondition: resolve lists exactly the part's entries"
    );
    let hour_zero = analyze(hour_zero).expect("hour-0 analysis");
    assert_ne!(
        Some(hour_zero.today.class_objects.bytes),
        fold.field_bytes
            .as_ref()
            .and_then(|b| b.get(METRICS_CLASS_OBJECTS_FIELD))
            .copied(),
        "precondition: numbering with the hour taken as 0 changes class_objects bytes"
    );
    list.sort_by(|a, b| b.key.cmp(&a.key));
    write_list(&dir.path().join("list.jsonl"), &list);
    FoldedL1 {
        fixture: PartFixture { dir, list },
        expected,
        fold,
        parts_per_bucket,
    }
}

/// A1: on a compacted and folded L1 part, objects mode numbers the objects
/// in the fold's part order and its report equals the fold's own figures.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn objects_mode_orders_l1_objects_as_the_fold_does() {
    let f = fixture_f().await;
    let n = f.expected.len() as u64;
    eprintln!(
        "fixture F: {n} entries, parts per (hour, shard) {:?}, fold {:?}",
        f.parts_per_bucket, f.fold
    );
    let run = run_objects(&f.fixture.list, f.fixture.read()).expect("objects mode");
    let keys: Vec<&str> = run
        .report
        .per_object
        .iter()
        .map(|o| o.key.as_str())
        .collect();
    assert_eq!(
        keys,
        f.expected.iter().map(String::as_str).collect::<Vec<_>>(),
        "per_object keys in the fold's part order"
    );
    assert!(
        matches_fold(&run.report, &f.fold),
        "the report equals the fold's figures"
    );
    assert_eq!(
        serde_json::to_value(&run.objects_input).expect("json"),
        serde_json::json!({
            "listed": n,
            "l0_loaded": 0,
            "skipped_not_l0": 0,
            "l1_loaded": n,
        })
    );
    assert_eq!(run.order_basis, OBJECTS_L1_ORDER_NOTE);
}

/// The bin on `list` written in `first` and then `second` order: both exit
/// 0 and write byte-equal documents. Returns the document.
fn bin_documents_agree(
    name: &str,
    fixture: &PartFixture,
    first: &[ListedObject],
    second: &[ListedObject],
) -> serde_json::Value {
    let mut documents = Vec::new();
    for (tag, list) in [("first", first), ("second", second)] {
        let list_path = fixture.dir.path().join(format!("{tag}.jsonl"));
        write_list(&list_path, list);
        let out = fixture.dir.path().join(format!("{tag}.json"));
        let output = run_bin_list(fixture, &list_path, &out, &[]);
        assert_eq!(
            output.status.code(),
            Some(0),
            "{name} {tag}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        documents.push(std::fs::read(&out).expect("read out"));
    }
    assert!(
        documents[0] == documents[1],
        "{name}: the --out files differ"
    );
    serde_json::from_slice(&documents[0]).expect("json")
}

fn document_keys(document: &serde_json::Value) -> Vec<String> {
    document
        .pointer("/report/per_object")
        .and_then(serde_json::Value::as_array)
        .expect("per_object")
        .iter()
        .map(|o| o["key"].as_str().expect("key").to_string())
        .collect()
}

/// A2: the bin orders an L1 list as the fold does whatever the list order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_bin_orders_an_l1_list_as_the_fold_does() {
    // Fixture K.
    let (k, keys) = fixture_k();
    let fold_order: Vec<ListedObject> = [2usize, 4, 0, 3, 1]
        .iter()
        .map(|&i| k.list[i].clone())
        .collect();
    let mut descending = k.list.clone();
    descending.sort_by(|a, b| b.key.cmp(&a.key));
    let document = bin_documents_agree("K", &k, &fold_order, &descending);
    assert_eq!(
        document_keys(&document),
        [2usize, 4, 0, 3, 1]
            .iter()
            .map(|&i| keys[i].clone())
            .collect::<Vec<_>>(),
        "K: per_object keys in fold order"
    );
    assert_eq!(
        document.pointer("/objects_input/l1_loaded"),
        Some(&serde_json::json!(5))
    );

    // Fixture F.
    let f = fixture_f().await;
    let n = f.expected.len();
    let fold_order: Vec<ListedObject> = f
        .expected
        .iter()
        .map(|key| {
            f.fixture
                .list
                .iter()
                .find(|o| &o.key == key)
                .expect("listed")
                .clone()
        })
        .collect();
    let document = bin_documents_agree("F", &f.fixture, &fold_order, &f.fixture.list);
    assert_eq!(document_keys(&document), f.expected, "F: per_object keys");
    let field_bytes = f.fold.field_bytes.as_ref().expect("fold field bytes");
    for (name, field) in [
        ("series_label", METRICS_SERIES_LABEL_FIELD),
        ("series_class", METRICS_SERIES_CLASS_FIELD),
        ("class_objects", METRICS_CLASS_OBJECTS_FIELD),
    ] {
        assert_eq!(
            document.pointer(&format!("/report/today/{name}/bytes")),
            Some(&serde_json::json!(field_bytes[field])),
            "F: {name} bytes"
        );
        assert_eq!(
            document.pointer(&format!("/report/today/{name}/pairs")),
            Some(&serde_json::json!(f.fold.field_pairs[field])),
            "F: {name} pairs"
        );
    }
    assert_eq!(
        document.pointer("/objects_input/l1_loaded"),
        Some(&serde_json::json!(n))
    );
}

/// The order of a fixture K object: input-set hash prefix `prefix` followed
/// by seven zero bytes, part index `part`.
fn l1_order(hour: u32, shard: u32, prefix: u8, part: u64) -> ObjectOrder {
    let mut writer_id = [0u8; 16];
    writer_id[0] = prefix;
    ObjectOrder {
        ingest_hour_bucket: hour,
        shard,
        writer_id,
        epoch: part,
        seq: 0,
    }
}

/// `fixture`'s reads, each counted in `reads`.
fn counted_read<'a>(
    fixture: &'a PartFixture,
    reads: &'a mut u64,
) -> impl FnMut(&str) -> Result<Vec<u8>, String> + 'a {
    let mut read = fixture.read();
    move |key| {
        *reads += 1;
        read(key)
    }
}

/// The bin on `list`, written beside `fixture`'s objects as `name.jsonl`,
/// exits 66 with `expected` on stderr and writes no report.
fn assert_bin_refuses_list(
    fixture: &PartFixture,
    name: &str,
    list: &[ListedObject],
    expected: &str,
) {
    let list_path = fixture.dir.path().join(format!("{name}.jsonl"));
    write_list(&list_path, list);
    let out = fixture.dir.path().join(format!("{name}.json"));
    let output = run_bin_list(fixture, &list_path, &out, &[]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(66), "{name}: {stderr}");
    assert!(
        stderr.contains(expected),
        "{name}: want {expected:?} in {stderr}"
    );
    assert!(!out.exists(), "{name}: a report was written");
}

/// A3: an L1 object's order comes from its key's hour, shard, input-set
/// hash prefix and part index; a key that does not parse and two objects in
/// equal order are refused before any read, and a list holding an L0
/// object is handled as before.
#[test]
fn l1_keys_order_by_hour_shard_hash_and_part() {
    let (k, keys) = fixture_k();
    let h = L1_HOUR;
    assert_eq!(
        listed_part_order(&k.list).expect("part order"),
        vec![
            (l1_order(h, 0, 1, 0), 2),
            (l1_order(h, 0, 1, 1), 4),
            (l1_order(h, 0, 2, 0), 0),
            (l1_order(h, 1, 2, 0), 3),
            (l1_order(h + 1, 0, 1, 0), 1),
        ],
        "K: kc, ke, ka, kd, kb"
    );
    let run = run_objects(&k.list, k.read()).expect("objects mode");
    assert_eq!(
        run.report
            .per_object
            .iter()
            .map(|o| o.key.clone())
            .collect::<Vec<_>>(),
        [2usize, 4, 0, 3, 1]
            .iter()
            .map(|&i| keys[i].clone())
            .collect::<Vec<_>>(),
        "K: per_object keys"
    );
    assert_eq!(
        serde_json::to_value(&run.objects_input).expect("json"),
        serde_json::json!({
            "listed": 5,
            "l0_loaded": 0,
            "skipped_not_l0": 0,
            "l1_loaded": 5,
        })
    );
    assert_eq!(run.order_basis, OBJECTS_L1_ORDER_NOTE);

    // kf shares ke's order: hour, shard, hash prefix and part index.
    let tenant = ravel_types::TenantId::new(K_TENANT);
    let mut specs = k_specs(&tenant);
    specs.push(L1Spec {
        hour: h,
        shard: 0,
        input_set_hash16: "0100000000000000",
        part: 1,
        content16: "cccc000000000000",
        series: vec![labelled(&tenant, "k", &[("i", "9".to_string())])],
    });
    let with_kf = write_l1_fixture(&tenant, specs);
    let (ke, kf) = (&with_kf.list[4].key, &with_kf.list[5].key);
    let expected = format!(
        "object {kf}: its part order equals that of {ke}; the two cannot be numbered as the \
         fold numbers them"
    );
    let mut reads = 0;
    let err = run_objects(&with_kf.list, counted_read(&with_kf, &mut reads))
        .expect_err("equal orders are refused");
    assert_eq!(err.to_string(), expected);
    assert_eq!(reads, 0, "equal orders: no object read");
    assert_bin_refuses_list(&with_kf, "equal-orders", &with_kf.list, &expected);

    // An L1 line whose key is not an L1 part key.
    let mut bad_key = k.list.clone();
    bad_key.push(ListedObject {
        key: "t/elsewhere/l1-0".to_string(),
        level: "L1".to_string(),
        min_event_ts_ns: 0,
        max_event_ts_ns: 0,
    });
    let mut reads = 0;
    let err = run_objects(&bad_key, counted_read(&k, &mut reads))
        .expect_err("an unparsable L1 key is refused");
    assert!(
        err.to_string().starts_with("object t/elsewhere/l1-0: "),
        "{err}"
    );
    assert_eq!(reads, 0, "unparsable key: no object read");
    assert_bin_refuses_list(&k, "bad-key", &bad_key, "object t/elsewhere/l1-0: ");

    // An L2 line is refused as before.
    let mut l2 = k.list.clone();
    l2.push(ListedObject {
        key: keys[0].clone(),
        level: "L2".to_string(),
        min_event_ts_ns: 0,
        max_event_ts_ns: 0,
    });
    let expected = format!("object {}: unknown level `L2`", keys[0]);
    let mut reads = 0;
    let err = run_objects(&l2, counted_read(&k, &mut reads)).expect_err("L2 is refused");
    assert_eq!(err.to_string(), expected);
    assert_eq!(reads, 0, "L2: no object read");
    assert_bin_refuses_list(&k, "l2", &l2, &expected);

    // K beside one L0 object: the L0 object alone is loaded, as before.
    let mut mixed = write_fixture(
        &tenant,
        vec![ObjectSpec {
            shard: 0,
            writer: 1,
            seq: 1,
            series: vec![labelled(&tenant, "k", &[("i", "1".to_string())])],
        }],
        0,
    );
    let l0_key = mixed.list[0].key.clone();
    for listed in &k.list {
        let to = mixed.objects_dir().join(&listed.key);
        std::fs::create_dir_all(to.parent().expect("parent")).expect("mkdir");
        std::fs::copy(k.objects_dir().join(&listed.key), &to).expect("copy object");
    }
    mixed.list.extend(k.list.iter().cloned());
    let run = run_objects(&mixed.list, mixed.read()).expect("objects mode on K and L0");
    assert_eq!(
        run.report
            .per_object
            .iter()
            .map(|o| o.key.clone())
            .collect::<Vec<_>>(),
        vec![l0_key],
        "K and L0: the L0 object alone"
    );
    assert_eq!(
        serde_json::to_value(&run.objects_input).expect("json"),
        serde_json::json!({
            "listed": 6,
            "l0_loaded": 1,
            "skipped_not_l0": 5,
        })
    );
    assert_eq!(run.order_basis, OBJECTS_ORDER_NOTE);

    // An empty list names no object.
    let empty = k.dir.path().join("empty.jsonl");
    std::fs::write(&empty, "").expect("write empty list");
    let out = k.dir.path().join("empty.json");
    let output = run_bin_list(&k, &empty, &out, &[]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(65), "{stderr}");
    assert!(stderr.contains("names no object"), "{stderr}");
    assert!(!out.exists(), "empty list: a report was written");
}

/// Fixture L's nine objects at L1 keys of hour [`L1_HOUR`]: input-set hash
/// prefix `0101010101010101` on shard 0 and `0202020202020202` on shard 1,
/// part index the object's seq, each with fixture L's event range. Returns
/// fixture L and the relabelling.
fn fixture_l_as_l1() -> (PartFixture, PartFixture) {
    let l = fixture_l();
    let tenant = ravel_types::TenantId::new("series-classes-leaf-reads");
    let dir = tempfile::tempdir().expect("tempdir");
    let mut list = Vec::new();
    for listed in &l.list {
        let parsed = ravel_commit::keys::parse_data_key(&listed.key).expect("data key");
        let key = ravel_commit::keys::l1_part_key(
            &tenant.hash(),
            ravel_types::Signal::Metrics,
            parsed.shard,
            L1_HOUR,
            if parsed.shard == 0 {
                "0101010101010101"
            } else {
                "0202020202020202"
            },
            u32::try_from(parsed.seq).expect("part index"),
            &format!("{:016x}", parsed.seq),
        )
        .expect("l1 key");
        let to = dir.path().join("objects").join(&key);
        std::fs::create_dir_all(to.parent().expect("parent")).expect("mkdir");
        std::fs::copy(l.objects_dir().join(&listed.key), &to).expect("copy object");
        list.push(ListedObject {
            key,
            level: "L1".to_string(),
            min_event_ts_ns: listed.min_event_ts_ns,
            max_event_ts_ns: listed.max_event_ts_ns,
        });
    }
    write_list(&dir.path().join("list.jsonl"), &list);
    (l, PartFixture { dir, list })
}

/// A4: fixture L relabelled as L1 objects gives fixture L's report, with
/// each object at the ordinal of the L0 object it was copied from.
#[test]
fn an_l1_relabelling_of_fixture_l_gives_its_report() {
    let (l, l1) = fixture_l_as_l1();
    let to_l0: BTreeMap<&str, &str> = l1
        .list
        .iter()
        .zip(&l.list)
        .map(|(a, b)| (a.key.as_str(), b.key.as_str()))
        .collect();
    let base = run_objects(&l.list, l.read()).expect("fixture L");
    let relabelled = run_objects(&l1.list, l1.read()).expect("L1 relabelling");
    assert_eq!(
        relabelled
            .report
            .per_object
            .iter()
            .map(|o| to_l0[o.key.as_str()])
            .collect::<Vec<_>>(),
        base.report
            .per_object
            .iter()
            .map(|o| o.key.as_str())
            .collect::<Vec<_>>(),
        "each L1 object at its L0 object's ordinal"
    );
    let mut report = serde_json::to_value(&relabelled.report).expect("json");
    let per_object = report["per_object"].as_array_mut().expect("per_object");
    assert_eq!(per_object.len(), 9);
    for (object, base_object) in per_object.iter_mut().zip(&base.report.per_object) {
        object["key"] = serde_json::json!(base_object.key);
    }
    assert_eq!(
        serde_json::to_string_pretty(&report).expect("json"),
        serde_json::to_string_pretty(&serde_json::to_value(&base.report).expect("json"))
            .expect("json"),
        "the relabelled report is fixture L's"
    );
}

/// A5: the streaming and whole-load paths agree on an L1 list, in the
/// library and in the bin.
#[test]
fn objects_paths_agree_on_an_l1_list() {
    let (k, _) = fixture_k();
    assert_paths_agree("K", &k, &KeyIndexLeafLimits::default());
    assert_bin_paths_agree("K", &k);
}

/// A6: leaf reads refuse a list with no L0 object before any read.
#[test]
fn leaf_reads_refuse_a_list_with_no_l0_object() {
    let (_, l1) = fixture_l_as_l1();
    let document = holders_json_with(0, 9, &[q_single_named(5)]);
    let statements =
        leaf_read_statements(&document, &["q_single".to_string()]).expect("statements");
    let expected = "leaf reads need L0 objects; the objects list has 9 L1 objects and no L0 object";
    let mut reads = 0;
    let err = run_objects_reads(
        &l1.list,
        counted_read(&l1, &mut reads),
        &KeyIndexLeafLimits::default(),
        &statements,
    )
    .expect_err("leaf reads on an L1 list are refused");
    assert_eq!(err.to_string(), format!("leaf reads: {expected}"));
    assert_eq!(reads, 0, "no object read");
    assert_bin_refuses_holders(&l1, &document, expected);
}
