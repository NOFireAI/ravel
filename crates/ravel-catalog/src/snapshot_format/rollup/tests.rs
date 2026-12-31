#![allow(clippy::expect_used)]

use proptest::prelude::*;
use ravel_segment::{HistogramSpan, ResetHint};
use ravel_types::{Label, LabelSet, SeriesId};

use super::manifest::encode_unchecked;
use super::part::{decode_dictionary, encode_dictionary, encode_with};
use super::row::write_hour_rows;
use super::*;

const DAY: u32 = 20_000;
const TENANT: [u8; 16] = [0xc7; 16];

/// `offset_ns` after the start of `hour` of `day`.
fn at(day: u32, hour: usize, offset_ns: i64) -> i64 {
    (i64::from(day) * 24 + hour as i64) * HOUR_NS + offset_ns
}

fn sample(offset_ns: i64, value: f64) -> RollupFloatSample {
    RollupFloatSample {
        ts_ns: at(DAY, 0, offset_ns),
        value,
    }
}

/// A valid float row of five samples for hour 0 of [`DAY`].
fn float_row() -> RollupFloatRow {
    RollupFloatRow {
        sample_count: 5,
        resets: 1,
        changes: 4,
        min: 1.0,
        max: 9.0,
        first: sample(10, 1.0),
        last: sample(50, 3.0),
        second_last: Some(sample(40, 2.0)),
        reset_correction: 9.0,
    }
}

fn exponential(scale: i32) -> RollupHistogram {
    RollupHistogram {
        counter_reset_hint: ResetHint::Unknown,
        scale,
        zero_threshold: 0.001,
        zero_count: 1.0,
        count: 6.0,
        sum: 12.5,
        positive_spans: vec![HistogramSpan {
            offset: -2,
            length: 2,
        }],
        negative_spans: Vec::new(),
        positive_buckets: vec![2.0, 3.0],
        negative_buckets: Vec::new(),
        custom_values: Vec::new(),
    }
}

fn custom(bounds: &[f64]) -> RollupHistogram {
    RollupHistogram {
        custom_values: bounds.to_vec(),
        ..exponential(-53)
    }
}

fn histogram_sample(offset_ns: i64, value: RollupHistogram) -> RollupHistogramSample {
    RollupHistogramSample {
        ts_ns: at(DAY, 0, offset_ns),
        value,
    }
}

/// A valid exponential row of five samples for hour 0 of [`DAY`].
fn histogram_row() -> RollupHistogramRow {
    RollupHistogramRow {
        sample_count: 5,
        resets: 1,
        changes: 4,
        family: RollupSchemaFamily::Exponential,
        min_scale: 0,
        first: histogram_sample(10, exponential(2)),
        last: histogram_sample(50, exponential(1)),
        second_last: Some(histogram_sample(40, exponential(0))),
        reset_correction: Some(exponential(1)),
    }
}

/// [`histogram_row`] of the custom family.
fn custom_row(bounds: &[f64]) -> RollupHistogramRow {
    RollupHistogramRow {
        family: RollupSchemaFamily::Custom(bounds.to_vec()),
        min_scale: -53,
        first: histogram_sample(10, custom(bounds)),
        last: histogram_sample(50, custom(bounds)),
        second_last: Some(histogram_sample(40, custom(bounds))),
        reset_correction: Some(custom(bounds)),
        ..histogram_row()
    }
}

/// [`histogram_row`] of the mixed family.
fn mixed_family_row() -> RollupHistogramRow {
    RollupHistogramRow {
        family: RollupSchemaFamily::MixedFamily,
        min_scale: -53,
        last: histogram_sample(50, custom(&[1.0, 2.0])),
        reset_correction: None,
        ..histogram_row()
    }
}

fn histogram(row: RollupHistogramRow) -> RollupHourRow {
    RollupHourRow::Histogram(Box::new(row))
}

fn hours_of(row: RollupHourRow) -> RollupHourRows {
    let mut hours = RollupHourRows::default();
    hours[0] = Some(row);
    hours
}

fn series(id: u8, hours: RollupHourRows) -> RollupSeriesRows {
    let labels =
        [("__name__", "requests"), ("pod", &format!("pod-{id}"))].map(|(name, value)| Label {
            name: name.to_string(),
            value: value.to_string(),
        });
    RollupSeriesRows {
        series: RollupSeries {
            series_id: SeriesId([id; 16]),
            labels: LabelSet::new(labels.to_vec()).expect("labels"),
        },
        hours,
    }
}

fn part_of(series: Vec<RollupSeriesRows>) -> RollupPart {
    let mut hour_sources = vec![Vec::new(); ROLLUP_HOURS_PER_DAY];
    hour_sources[0] = vec![[1; 32], [2; 32]];
    RollupPart {
        tenant_hash: TENANT,
        day: DAY,
        min_ingest_hour: DAY * 24,
        max_ingest_hour: DAY * 24 + 30,
        hour_sources,
        series,
    }
}

/// Three series with every kind of slot.
fn fixed_part() -> RollupPart {
    let mut mixed = hours_of(RollupHourRow::MixedKinds);
    mixed[23] = Some(RollupHourRow::MixedKinds);
    part_of(vec![
        series(3, hours_of(RollupHourRow::Float(float_row()))),
        series(5, hours_of(histogram(custom_row(&[1.0, 2.0])))),
        series(9, mixed),
    ])
}

fn manifest_of(parts: Vec<RollupPartRef>) -> RollupManifest {
    let sources = &fixed_part().hour_sources;
    let digests: Vec<[u8; 32]> = sources
        .iter()
        .map(|hour| rollup_coverage_digest(hour).expect("ascending"))
        .collect();
    RollupManifest {
        tenant_hash: TENANT,
        days: vec![RollupDay {
            day: DAY,
            coverage_digests: digests.try_into().expect("24 hours"),
            min_ingest_hour: DAY * 24,
            max_ingest_hour: DAY * 24 + 30,
            parts,
        }],
    }
}

/// The defect the decoder reports for `row`, which the encoder also refuses.
/// The bytes are written past the encoder's row check, with valid checksums.
#[track_caller]
fn defect_of(row: RollupHourRow) -> RollupRowDefect {
    let part = part_of(vec![series(1, hours_of(row))]);
    let bytes = encode_with(&part, |_, hours| write_hour_rows(hours))
        .expect("hand-encoded")
        .bytes;
    let refused = decode_rollup_part(&bytes).expect_err("the decoder refuses the row");
    assert_eq!(encode_rollup_part(&part), Err(refused.clone()));
    match refused {
        RollupFormatError::Row { hour: 0, defect } => defect,
        other => panic!("expected a row defect, got {other:?}"),
    }
}

#[track_caller]
fn float_defect(edit: impl FnOnce(&mut RollupFloatRow)) -> RollupRowDefect {
    let mut row = float_row();
    edit(&mut row);
    defect_of(RollupHourRow::Float(row))
}

#[track_caller]
fn histogram_defect(edit: impl FnOnce(&mut RollupHistogramRow)) -> RollupRowDefect {
    let mut row = histogram_row();
    edit(&mut row);
    defect_of(histogram(row))
}

/// The rows every refusal test below starts from are themselves valid, so a
/// refusal is the edit's.
#[test]
fn the_rows_the_refusal_tests_edit_are_valid() {
    for row in [
        RollupHourRow::Float(float_row()),
        histogram(histogram_row()),
        histogram(custom_row(&[1.0, 2.0])),
        histogram(mixed_family_row()),
    ] {
        let part = part_of(vec![series(1, hours_of(row))]);
        let bytes = encode_rollup_part(&part).expect("encodes").bytes;
        assert_eq!(decode_rollup_part(&bytes), Ok(part));
    }
}

#[test]
fn a_row_without_a_sample_is_refused() {
    let none = |row: &mut RollupFloatRow| (row.sample_count, row.resets, row.changes) = (0, 0, 0);
    assert_eq!(float_defect(none), RollupRowDefect::NoSamples);
    assert_eq!(
        histogram_defect(|row| row.sample_count = 0),
        RollupRowDefect::NoSamples
    );
}

#[test]
fn more_resets_than_sample_pairs_is_refused() {
    let expected = RollupRowDefect::TooManyResets {
        resets: 5,
        samples: 5,
    };
    assert_eq!(float_defect(|row| row.resets = 5), expected);
    assert_eq!(histogram_defect(|row| row.resets = 5), expected);
}

#[test]
fn more_changes_than_sample_pairs_is_refused() {
    let expected = RollupRowDefect::TooManyChanges {
        changes: 5,
        samples: 5,
    };
    assert_eq!(float_defect(|row| row.changes = 5), expected);
    assert_eq!(histogram_defect(|row| row.changes = 5), expected);
}

/// A float reset is a value below the one before it, so it is a change too.
/// A histogram reset can come from a hint between equal histograms.
#[test]
fn more_float_resets_than_changes_is_refused() {
    assert_eq!(
        float_defect(|row| (row.resets, row.changes) = (3, 2)),
        RollupRowDefect::ResetsExceedChanges {
            resets: 3,
            changes: 2
        }
    );
    let equal = RollupHourRow::Float(RollupFloatRow {
        resets: 2,
        changes: 2,
        ..float_row()
    });
    let hinted = histogram(RollupHistogramRow {
        resets: 3,
        changes: 2,
        ..histogram_row()
    });
    for row in [equal, hinted] {
        let part = part_of(vec![series(1, hours_of(row))]);
        let bytes = encode_rollup_part(&part).expect("valid").bytes;
        assert_eq!(decode_rollup_part(&bytes), Ok(part));
    }
}

#[test]
fn one_sample_has_no_reset_and_no_change() {
    let one = |row: &mut RollupFloatRow| {
        (row.sample_count, row.resets, row.changes) = (1, 0, 0);
        (row.second_last, row.last) = (None, row.first);
        row.reset_correction = 0.0;
    };
    assert_eq!(
        float_defect(|row| {
            one(row);
            row.resets = 1;
        }),
        RollupRowDefect::TooManyResets {
            resets: 1,
            samples: 1
        }
    );
    assert_eq!(
        float_defect(|row| {
            one(row);
            row.changes = 1;
        }),
        RollupRowDefect::TooManyChanges {
            changes: 1,
            samples: 1
        }
    );
}

#[test]
fn a_first_timestamp_after_the_last_is_refused() {
    assert_eq!(
        float_defect(|row| row.first = sample(60, 1.0)),
        RollupRowDefect::FirstNotBeforeLast {
            first_ns: at(DAY, 0, 60),
            last_ns: at(DAY, 0, 50),
        }
    );
    assert!(matches!(
        histogram_defect(|row| row.first.ts_ns = at(DAY, 0, 60)),
        RollupRowDefect::FirstNotBeforeLast { .. }
    ));
}

#[test]
fn a_second_last_sample_is_present_exactly_from_two_samples() {
    let missing = RollupRowDefect::SecondLastPresence {
        present: false,
        samples: 5,
    };
    assert_eq!(float_defect(|row| row.second_last = None), missing);
    assert_eq!(histogram_defect(|row| row.second_last = None), missing);
    assert_eq!(
        float_defect(|row| {
            (row.sample_count, row.resets, row.changes) = (1, 0, 0);
            row.reset_correction = 0.0;
        }),
        RollupRowDefect::SecondLastPresence {
            present: true,
            samples: 1
        }
    );
}

#[test]
fn a_second_last_timestamp_outside_first_and_last_is_refused() {
    for offset in [5, 60] {
        let expected = RollupRowDefect::SecondLastOutOfOrder {
            ts_ns: at(DAY, 0, offset),
        };
        let edit = |row: &mut RollupFloatRow| row.second_last = Some(sample(offset, 2.0));
        assert_eq!(float_defect(edit), expected);
        assert_eq!(
            histogram_defect(|row| {
                row.second_last = Some(histogram_sample(offset, exponential(0)));
            }),
            expected
        );
    }
}

/// The hour is left-open and right-closed: its start is out, its end is in.
#[test]
fn a_timestamp_outside_the_event_hour_is_refused() {
    let outside = |offset| RollupRowDefect::OutsideHour {
        ts_ns: at(DAY, 0, offset),
    };
    assert_eq!(float_defect(|row| row.first = sample(0, 1.0)), outside(0));
    assert_eq!(
        float_defect(|row| row.last = sample(HOUR_NS + 1, 3.0)),
        outside(HOUR_NS + 1)
    );
    assert_eq!(
        float_defect(|row| row.second_last = Some(sample(-1, 2.0))),
        outside(-1)
    );
    assert_eq!(
        histogram_defect(|row| row.last.ts_ns = at(DAY, 0, HOUR_NS + 1)),
        outside(HOUR_NS + 1)
    );

    let mut row = float_row();
    row.first = sample(1, 1.0);
    row.last = sample(HOUR_NS, 3.0);
    let part = part_of(vec![series(1, hours_of(RollupHourRow::Float(row)))]);
    let bytes = encode_rollup_part(&part)
        .expect("both edges are inside")
        .bytes;
    assert_eq!(decode_rollup_part(&bytes), Ok(part));
}

/// One sample is the first and the last; of two, the first is second-last;
/// of three, it is not.
#[test]
fn stored_samples_that_contradict_the_sample_count_are_refused() {
    let disagree = |samples| RollupRowDefect::SamplesDisagree { samples };
    assert_eq!(
        float_defect(|row| {
            (row.sample_count, row.resets, row.changes) = (1, 0, 0);
            (row.second_last, row.reset_correction) = (None, 0.0);
        }),
        disagree(1)
    );
    assert_eq!(
        float_defect(|row| (row.sample_count, row.changes) = (2, 1)),
        disagree(2)
    );
    assert_eq!(
        float_defect(|row| row.second_last = Some(row.first)),
        disagree(5)
    );
}

/// Without a reset the correction is positive zero: negative zero is refused
/// too. With one it may be negative zero, the earlier value of the pair.
#[test]
fn a_reset_correction_without_a_reset_is_refused() {
    for correction in [-0.0, 1.0, f64::NAN] {
        assert_eq!(
            float_defect(|row| (row.resets, row.reset_correction) = (0, correction)),
            RollupRowDefect::CorrectionWithoutReset,
            "{correction}"
        );
    }
    assert_eq!(
        histogram_defect(|row| row.resets = 0),
        RollupRowDefect::CorrectionWithoutReset
    );

    let mut row = float_row();
    row.reset_correction = -0.0;
    let part = part_of(vec![series(1, hours_of(RollupHourRow::Float(row)))]);
    let bytes = encode_rollup_part(&part).expect("one reset").bytes;
    assert_eq!(decode_rollup_part(&bytes), Ok(part));
}

#[test]
fn a_histogram_reset_without_a_correction_is_refused() {
    assert_eq!(
        histogram_defect(|row| row.reset_correction = None),
        RollupRowDefect::CorrectionMissing
    );
}

#[test]
fn a_mixed_family_row_with_a_reset_correction_is_refused() {
    let mut row = mixed_family_row();
    row.reset_correction = Some(exponential(1));
    assert_eq!(
        defect_of(histogram(row)),
        RollupRowDefect::MixedFamilyCorrection
    );
}

/// Up to three samples the row stores every histogram, so it shows whether
/// the hour was mixed. In a longer hour a sample that is not stored can be the
/// one of another family.
#[test]
fn a_mixed_family_row_whose_histograms_are_of_one_family_is_refused() {
    let row_of = |samples: u64, [first, second_last, last]: [RollupHistogram; 3]| {
        let first = histogram_sample(10, first);
        RollupHistogramRow {
            sample_count: samples,
            resets: 0,
            changes: 1,
            second_last: Some(if samples == 2 {
                first.clone()
            } else {
                histogram_sample(40, second_last)
            }),
            last: histogram_sample(50, last),
            first,
            ..mixed_family_row()
        }
    };
    let bounds = || custom(&[1.0, 2.0]);
    let negative_zero = || custom(&[-0.0, 2.0]);
    let zero = || custom(&[0.0, 2.0]);
    for samples in [2, 3] {
        for one_family in [
            [bounds(), bounds(), bounds()],
            [exponential(2), exponential(1), exponential(0)],
        ] {
            assert_eq!(
                defect_of(histogram(row_of(samples, one_family))),
                RollupRowDefect::MixedFamilyOfOneFamily,
                "{samples} samples"
            );
        }
    }
    let valid = [
        row_of(2, [bounds(), bounds(), exponential(0)]),
        row_of(3, [bounds(), exponential(0), bounds()]),
        // Bounds compare by bits.
        row_of(3, [zero(), zero(), negative_zero()]),
        // The fourth sample is not stored.
        row_of(4, [bounds(), bounds(), bounds()]),
    ];
    for row in valid {
        let part = part_of(vec![series(1, hours_of(histogram(row)))]);
        let bytes = encode_rollup_part(&part).expect("mixed").bytes;
        assert_eq!(decode_rollup_part(&bytes), Ok(part));
    }
}

#[test]
fn custom_bounds_that_do_not_increase_are_refused() {
    for bounds in [&[][..], &[1.0, 1.0], &[2.0, 1.0], &[1.0, f64::NAN]] {
        assert_eq!(
            defect_of(histogram(custom_row(bounds))),
            RollupRowDefect::CustomBoundsNotIncreasing,
            "{bounds:?}"
        );
    }
    let mut row = mixed_family_row();
    row.last.value.custom_values = vec![2.0, 1.0];
    assert_eq!(
        defect_of(histogram(row)),
        RollupRowDefect::CustomBoundsNotIncreasing
    );
}

#[test]
fn a_histogram_of_another_family_than_its_row_is_refused() {
    assert_eq!(
        histogram_defect(|row| row.last.value = custom(&[1.0])),
        RollupRowDefect::FamilyMismatch
    );
    let mut row = custom_row(&[1.0, 2.0]);
    row.last.value = exponential(1);
    assert_eq!(defect_of(histogram(row)), RollupRowDefect::FamilyMismatch);
}

#[test]
fn a_minimum_scale_the_histograms_contradict_is_refused() {
    let above = |row: &mut RollupHistogramRow| row.min_scale = 1;
    assert_eq!(
        histogram_defect(above),
        RollupRowDefect::MinScaleMismatch { min_scale: 1 }
    );
    let mut row = mixed_family_row();
    row.min_scale = -4;
    assert_eq!(
        defect_of(histogram(row)),
        RollupRowDefect::MinScaleMismatch { min_scale: -4 }
    );
}

#[test]
fn a_histogram_no_segment_could_hold_is_refused() {
    assert_eq!(
        histogram_defect(|row| row.last.value.scale = -54),
        RollupRowDefect::ScaleTooSmall(-54)
    );
    assert_eq!(
        histogram_defect(|row| {
            row.last.value.positive_spans.push(HistogramSpan {
                offset: 1,
                length: 0,
            });
        }),
        RollupRowDefect::EmptySpan
    );
}

/// The bytes give one count per bucket the spans declare, so only a caller of
/// the encoder can hold any other number.
#[test]
fn the_encoder_refuses_buckets_that_do_not_match_the_spans() {
    let mut row = histogram_row();
    row.last.value.positive_buckets.pop();
    assert_eq!(
        encode_rollup_part(&part_of(vec![series(1, hours_of(histogram(row)))])),
        Err(RollupFormatError::Row {
            hour: 0,
            defect: RollupRowDefect::BucketCountMismatch
        })
    );
}

#[test]
fn a_count_above_four_bytes_is_refused_by_the_encoder() {
    let max = u64::from(u32::MAX);
    let encode = |samples, resets, changes| {
        let row = RollupFloatRow {
            sample_count: samples,
            resets,
            changes,
            ..float_row()
        };
        let part = part_of(vec![series(1, hours_of(RollupHourRow::Float(row)))]);
        encode_rollup_part(&part).map(|encoded| (part, encoded.bytes))
    };
    let (part, bytes) = encode(max, max - 1, max - 1).expect("the largest counts");
    assert_eq!(decode_rollup_part(&bytes), Ok(part));

    let big = max + 1;
    let too_large = |field, value| Err(RollupFormatError::CountTooLarge { field, value });
    assert_eq!(encode(big, 1, 1), too_large("sample count", big));
    // Resets and changes stay below the sample count, so a row that reaches
    // their own check is one the sample count already refuses.
    for (samples, resets, changes, field) in
        [(5, big, 1, "reset count"), (5, 1, big, "changes count")]
    {
        let row = RollupFloatRow {
            sample_count: samples,
            resets,
            changes,
            ..float_row()
        };
        assert_eq!(
            write_hour_rows(&hours_of(RollupHourRow::Float(row))),
            Err(RollupFormatError::CountTooLarge { field, value: big })
        );
    }
    let row = RollupHistogramRow {
        sample_count: big,
        ..histogram_row()
    };
    assert_eq!(
        encode_rollup_part(&part_of(vec![series(1, hours_of(histogram(row)))])),
        Err(RollupFormatError::CountTooLarge {
            field: "sample count",
            value: big
        })
    );
}

#[test]
fn unknown_rollup_envelope_version_is_refused() {
    let part = encode_rollup_part(&fixed_part()).expect("part");
    let manifest = encode_rollup_manifest(&manifest_of(vec![part.part_ref])).expect("manifest");
    for version in [0, 2, 255] {
        let unsupported = |object| RollupFormatError::UnsupportedVersion {
            object,
            version: u32::from(version),
        };
        let mut bytes = part.bytes.clone();
        bytes[4] = version;
        let refused = decode_rollup_part(&bytes).expect_err("unknown part version");
        assert_eq!(refused, unsupported("rollup part"));
        assert_eq!(refused.is_newer_format_version(), version > 1);

        let mut bytes = manifest.bytes.clone();
        bytes[4] = version;
        let refused = decode_rollup_manifest(&bytes).expect_err("unknown manifest version");
        assert_eq!(refused, unsupported("rollup manifest"));
        assert_eq!(refused.is_newer_format_version(), version > 1);
    }
}

/// Re-encodes a manifest's body after `edit`, with valid checksums.
fn edited_body(
    bytes: &[u8],
    edit: impl FnOnce(&mut ravel_proto::catalog::v1::RollupManifestBody),
) -> Vec<u8> {
    use prost::Message;
    let (_, body_start) =
        read_envelope("rollup manifest", ROLLUP_MANIFEST_MAGIC, 1, bytes).expect("envelope");
    let body = unseal("body", &bytes[body_start..]).expect("body");
    let mut body = ravel_proto::catalog::v1::RollupManifestBody::decode(body).expect("proto");
    edit(&mut body);
    let mut out = bytes[..body_start].to_vec();
    out.extend_from_slice(&body.encode_to_vec());
    seal(&mut out, body_start);
    out
}

/// A ranged reader never sees the part's own envelope, so the manifest carries
/// the part's version and an unknown one is refused there.
#[test]
fn a_manifest_naming_a_part_of_unknown_version_is_refused() {
    let part = encode_rollup_part(&fixed_part()).expect("part").part_ref;
    let bytes = encode_rollup_manifest(&manifest_of(vec![part]))
        .expect("manifest")
        .bytes;
    let bytes = edited_body(&bytes, |body| body.days[0].parts[0].format_version = 2);
    assert_eq!(
        decode_rollup_manifest(&bytes),
        Err(RollupFormatError::UnsupportedVersion {
            object: "rollup part",
            version: 2
        })
    );
}

#[test]
fn a_manifest_out_of_order_is_refused() {
    let part_ref = |ids: &[u8]| {
        let hours = || hours_of(RollupHourRow::Float(float_row()));
        let part = part_of(ids.iter().map(|id| series(*id, hours())).collect());
        encode_rollup_part(&part).expect("part").part_ref
    };
    let refused = |manifest: &RollupManifest| {
        let bytes = encode_unchecked(manifest).expect("hand-encoded").bytes;
        let refused = decode_rollup_manifest(&bytes).expect_err("the decoder refuses");
        assert_eq!(encode_rollup_manifest(manifest), Err(refused.clone()));
        refused
    };
    let good = manifest_of(vec![part_ref(&[1, 3]), part_ref(&[4]), part_ref(&[6, 9])]);
    let bytes = encode_rollup_manifest(&good).expect("in order").bytes;
    assert_eq!(decode_rollup_manifest(&bytes), Ok(good.clone()));

    let mut swapped = good.clone();
    swapped.days[0].parts.swap(0, 1);
    let not_ascending = |index| RollupFormatError::PartsNotAscending { day: DAY, index };
    assert_eq!(refused(&swapped), not_ascending(1));
    // Overlapping, and touching at one id.
    for ids in [[2, 5], [3, 5]] {
        let overlapping = manifest_of(vec![part_ref(&[1, 3]), part_ref(&ids)]);
        assert_eq!(refused(&overlapping), not_ascending(1));
    }

    let mut repeated = good.clone();
    repeated.days.push(good.days[0].clone());
    assert_eq!(
        refused(&repeated),
        RollupFormatError::DaysNotAscending {
            previous: DAY,
            next: DAY
        }
    );
    assert_eq!(
        refused(&manifest_of(Vec::new())),
        RollupFormatError::NoParts { day: DAY }
    );
    let empty = RollupManifest {
        days: Vec::new(),
        ..good.clone()
    };
    assert_eq!(refused(&empty), RollupFormatError::NoDays);

    let mut inverted = good.clone();
    inverted.days[0].min_ingest_hour = u32::MAX;
    assert!(matches!(
        refused(&inverted),
        RollupFormatError::IngestHoursInverted { .. }
    ));
    let mut wrong_key = good.clone();
    wrong_key.days[0].parts[0].key.push('x');
    assert!(matches!(
        refused(&wrong_key),
        RollupFormatError::PartKeyMismatch { .. }
    ));
    let mut gap = good.clone();
    gap.days[0].parts[0].row_index_offset += 1;
    assert_eq!(
        refused(&gap),
        RollupFormatError::SectionBounds {
            section: "dictionary"
        }
    );
    let mut backwards = good.clone();
    let part = &mut backwards.days[0].parts[0];
    std::mem::swap(&mut part.first_series_id, &mut part.last_series_id);
    assert_eq!(refused(&backwards), RollupFormatError::SeriesRangeInverted);
    let mut past_end = good;
    past_end.days[0].parts[0].row_index_len = u64::MAX;
    assert_eq!(
        refused(&past_end),
        RollupFormatError::SectionBounds {
            section: "row index"
        }
    );
}

/// Edits the row index of [`fixed_part`] at `offset` past its count, reseals
/// it, and decodes the part's dictionary and row index as a ranged reader does.
fn decode_with_row_index_byte(offset: usize, value: u8) -> RollupFormatError {
    let EncodedRollupPart { bytes, part_ref } = encode_rollup_part(&fixed_part()).expect("part");
    let start = part_ref.row_index_offset as usize;
    let end = part_ref.catalog_range().end as usize;
    let mut row_index = bytes[start..end - CRC_LEN].to_vec();
    row_index[4 + offset] = value;
    seal(&mut row_index, 0);
    let dictionary = &bytes[part_ref.dictionary_offset as usize..start];
    part_ref
        .decode_catalog(&[dictionary, &row_index].concat())
        .expect_err("refused")
}

#[test]
fn a_row_index_that_disagrees_with_the_part_is_refused() {
    let entry_len = 32;
    assert_eq!(
        decode_with_row_index_byte(entry_len, 4),
        RollupFormatError::RowIndexSeriesMismatch { series: 1 }
    );
    assert_eq!(
        decode_with_row_index_byte(entry_len, 2),
        RollupFormatError::SeriesNotAscending { index: 1 }
    );
    // The top byte of the second entry's offset, and of its length.
    for offset in [entry_len + 16 + 7, entry_len + 16 + 8 + 3] {
        assert_eq!(
            decode_with_row_index_byte(offset, 1),
            RollupFormatError::SectionBounds { section: "rows" }
        );
    }
}

/// Re-encodes a part's header after `edit`, with a valid checksum.
fn edited_header(
    bytes: &[u8],
    edit: impl FnOnce(&mut ravel_proto::catalog::v1::RollupPartHeader),
) -> Vec<u8> {
    use prost::Message;
    let (header, end) =
        read_envelope("rollup part", ROLLUP_PART_MAGIC, 1, bytes).expect("envelope");
    let mut header = ravel_proto::catalog::v1::RollupPartHeader::decode(header).expect("proto");
    edit(&mut header);
    let mut out =
        write_envelope(ROLLUP_PART_MAGIC, 1, &header.encode_to_vec()).expect("header fits");
    out.extend_from_slice(&bytes[end..]);
    out
}

#[test]
fn a_damaged_part_envelope_or_header_is_refused() {
    let part = fixed_part();
    let good = encode_rollup_part(&part).expect("part").bytes;
    assert_eq!(decode_rollup_part(&edited_header(&good, |_| {})), Ok(part));

    let bytes_with = |at: usize, value: u8| {
        let mut bytes = good.clone();
        bytes[at] = value;
        bytes
    };
    let mut longer = good.clone();
    longer.push(0);
    let no_proto = write_envelope(ROLLUP_PART_MAGIC, 1, &[0xff]).expect("header fits");
    let last = good.len() - 1;
    let checksum = |section| RollupFormatError::ChecksumMismatch { section };
    for (bytes, refused) in [
        (bytes_with(0, b'X'), RollupFormatError::BadMagic),
        (bytes_with(5, 1), RollupFormatError::ReservedNonZero),
        (good[..last].to_vec(), RollupFormatError::Truncated),
        (longer, RollupFormatError::TrailingBytes),
        (bytes_with(PREFIX_LEN, 0xff), checksum("header")),
        (bytes_with(last, !good[last]), checksum("rows")),
    ] {
        assert_eq!(decode_rollup_part(&bytes), Err(refused));
    }
    assert!(matches!(
        decode_rollup_part(&no_proto),
        Err(RollupFormatError::ProtoDecode {
            section: "header",
            ..
        })
    ));

    type Header = ravel_proto::catalog::v1::RollupPartHeader;
    type HeaderEdit = fn(&mut Header);
    type HeaderCase = (HeaderEdit, RollupFormatError);
    let edits: [HeaderCase; 9] = [
        (
            |h| h.format_version = 2,
            RollupFormatError::HeaderVersionMismatch {
                header: 2,
                envelope: 1,
            },
        ),
        (|h| h.signal += 1, RollupFormatError::NotMetrics(2)),
        (
            |h| h.resolution_seconds = 60,
            RollupFormatError::UnsupportedResolution(60),
        ),
        (
            |h| h.day = ROLLUP_MAX_DAY + 1,
            RollupFormatError::DayOutOfRange(ROLLUP_MAX_DAY + 1),
        ),
        (
            |h| h.hour_sources[0].content_hash.reverse(),
            RollupFormatError::SourcesNotAscending { hour: 0 },
        ),
        (
            |h| h.hour_sources[0].content_hash[1] = vec![1; 32],
            RollupFormatError::SourcesNotAscending { hour: 0 },
        ),
        (
            |h| h.tenant_hash.truncate(15),
            RollupFormatError::BadLen {
                field: "tenant_hash",
                expected: 16,
                actual: 15,
            },
        ),
        (
            |h| h.series_count = 4,
            RollupFormatError::CountMismatch {
                field: "series_count",
                declared: 4,
                actual: 3,
            },
        ),
        (
            |h| h.last_series_id = vec![10; 16],
            RollupFormatError::SeriesRangeMismatch,
        ),
    ];
    for (edit, refused) in edits {
        assert_eq!(
            decode_rollup_part(&edited_header(&good, edit)),
            Err(refused)
        );
    }
}

/// A dictionary section holding `body`, decoded as a ranged reader does, with
/// the manifest entry adjusted to its length.
#[track_caller]
fn dictionary_refusal(body: &[u8]) -> RollupFormatError {
    let EncodedRollupPart {
        bytes,
        mut part_ref,
    } = encode_rollup_part(&fixed_part()).expect("part");
    let range = part_ref.catalog_range();
    let row_index = bytes[part_ref.row_index_offset as usize..range.end as usize].to_vec();
    let mut dictionary = body.to_vec();
    seal(&mut dictionary, 0);
    part_ref.dictionary_len = dictionary.len() as u64;
    part_ref.row_index_offset = part_ref.dictionary_offset + part_ref.dictionary_len;
    part_ref.size += part_ref.dictionary_len;
    part_ref
        .decode_catalog(&[dictionary, row_index].concat())
        .expect_err("refused")
}

/// `strings` as a dictionary writes them, then one series of `refs`.
fn dictionary_body(strings: &[&[u8]], refs: &[(u8, u8)]) -> Vec<u8> {
    let mut body = (strings.len() as u32).to_le_bytes().to_vec();
    for string in strings {
        put_uvarint(&mut body, string.len() as u64);
        body.extend_from_slice(string);
    }
    body.extend_from_slice(&1u32.to_le_bytes());
    body.extend_from_slice(&[3; 16]);
    put_uvarint(&mut body, refs.len() as u64);
    body.extend(refs.iter().flat_map(|(name, value)| [*name, *value]));
    body
}

#[test]
fn a_damaged_dictionary_is_refused() {
    let strings: [&[u8]; 2] = [b"a", b"b"];
    let one_series = |refs| dictionary_body(&strings, refs);
    // This dictionary decodes: the refusal is the row index's, whose offsets
    // are those of the part it was taken from.
    assert_eq!(
        dictionary_refusal(&one_series(&[(0, 1), (1, 1)])),
        RollupFormatError::SectionBounds { section: "rows" }
    );
    for (body, refused) in [
        (
            dictionary_body(&[b"b", b"a"], &[]),
            RollupFormatError::StringsNotAscending { index: 1 },
        ),
        (
            dictionary_body(&[b"a", b"a"], &[]),
            RollupFormatError::StringsNotAscending { index: 1 },
        ),
        (
            dictionary_body(&[b"a", &[0xff]], &[]),
            RollupFormatError::StringNotUtf8 { index: 1 },
        ),
        (
            one_series(&[(0, 2)]),
            RollupFormatError::StringRefOutOfRange {
                series: 0,
                string: 2,
            },
        ),
        (
            one_series(&[(1, 0), (0, 0)]),
            RollupFormatError::LabelsNotAscending { series: 0 },
        ),
        (
            one_series(&[(0, 0), (0, 1)]),
            RollupFormatError::LabelsNotAscending { series: 0 },
        ),
        (vec![0; 8], RollupFormatError::NoSeries),
    ] {
        assert_eq!(dictionary_refusal(&body), refused);
    }
}

/// A string length that is overlong, above `u64`, or longer than ten bytes.
#[test]
fn a_varint_that_is_not_the_shortest_u64_is_refused() {
    let above = [&[0xff; 9][..], &[0x02]].concat();
    let endless = [0x80; 11];
    for varint in [&[0x80, 0x00][..], &[0x81, 0x80, 0x00], &above, &endless] {
        let body = [&1u32.to_le_bytes()[..], varint].concat();
        assert_eq!(
            dictionary_refusal(&body),
            RollupFormatError::BadVarint,
            "{varint:x?}"
        );
    }
    let largest = [&1u32.to_le_bytes()[..], &[0xff; 9], &[0x01]].concat();
    assert_eq!(dictionary_refusal(&largest), RollupFormatError::Truncated);
}

/// 256 labels that all name one 1 MiB string ask for more than 256 MiB from
/// an object of about 1 MiB. The labels are refused before any is copied.
#[test]
fn labels_that_expand_past_the_ceiling_are_refused() {
    let long = vec![b'~'; 1 << 20];
    let names: Vec<[u8; 2]> = (0..256u32)
        .map(|n| [b'A' + (n / 16) as u8, b'A' + (n % 16) as u8])
        .collect();
    let mut strings: Vec<&[u8]> = names.iter().map(|name| &name[..]).collect();
    strings.push(&long);
    let mut body = dictionary_body(&strings, &[]);
    body.pop();
    put_uvarint(&mut body, 256);
    for name in 0..256 {
        put_uvarint(&mut body, name);
        put_uvarint(&mut body, 256);
    }
    assert!(body.len() < (1 << 20) + 4_096, "{} bytes", body.len());
    assert_eq!(
        dictionary_refusal(&body),
        RollupFormatError::LabelsTooLarge {
            series: 0,
            limit: ROLLUP_MAX_EXPANDED_LABEL_BYTES
        }
    );
}

/// The charge is each label's bytes plus 48, summed over the part, and the
/// encoder and the decoder refuse at the same byte.
#[test]
fn the_label_ceiling_is_exact_on_both_sides() {
    let part = fixed_part();
    let series: Vec<&RollupSeriesRows> = part.series.iter().collect();
    let labels = part.series.iter().flat_map(|s| s.series.labels.iter());
    let charge: u64 = labels
        .map(|label| (label.name.len() + label.value.len()) as u64 + 48)
        .sum();
    // Per series: `__name__`, `requests`, `pod`, `pod-N` and two labels.
    assert_eq!(charge, 3 * (8 + 8 + 3 + 5 + 96));
    let bytes = encode_dictionary(&series, charge).expect("at the ceiling");
    let decoded = decode_dictionary(&bytes, charge).expect("at the ceiling");
    assert!(decoded.iter().eq(part.series.iter().map(|s| &s.series)));

    let limit = charge - 1;
    let refused = RollupFormatError::LabelsTooLarge { series: 2, limit };
    assert_eq!(encode_dictionary(&series, limit), Err(refused.clone()));
    assert_eq!(decode_dictionary(&bytes, limit), Err(refused));
}

/// The refusal of a part whose one rows block holds `row` with the byte at
/// `at` of the block set to `value`, under valid checksums.
#[track_caller]
fn rows_refusal(row: RollupHourRow, at: usize, value: u8) -> RollupFormatError {
    let part = part_of(vec![series(1, hours_of(row))]);
    let encoded = encode_with(&part, |_, hours| {
        let mut block = write_hour_rows(hours)?;
        block[at] = value;
        Ok(block)
    });
    decode_rollup_part(&encoded.expect("hand-encoded").bytes).expect_err("refused")
}

/// Offsets in the block: 4 bytes of presence, the slot kind, 12 bytes of
/// counts, the family, the flags, the 4-byte minimum scale, then the first
/// sample's 8-byte timestamp and its histogram's reset hint.
#[test]
fn a_rows_block_with_an_unknown_bit_or_tag_is_refused() {
    let float = || RollupHourRow::Float(float_row());
    assert_eq!(
        rows_refusal(float(), 3, 0x01),
        RollupFormatError::PresenceBits(0x0100_0001)
    );
    assert_eq!(rows_refusal(float(), 0, 0), RollupFormatError::NoRows);
    for (row, at, value, field) in [
        (float(), 4, 4, "slot kind"),
        (histogram(histogram_row()), 17, 4, "schema family"),
        (histogram(histogram_row()), 18, 4, "histogram row flags"),
        (histogram(histogram_row()), 31, 4, "reset hint"),
    ] {
        assert_eq!(
            rows_refusal(row, at, value),
            RollupFormatError::UnknownTag { field, value }
        );
    }
}

/// The bytes depend on the content alone, not on the order the series came
/// in, and the digests pin the layout: a change to either is a format change.
#[test]
fn rollup_encoding_is_deterministic() {
    let part = fixed_part();
    let encoded = encode_rollup_part(&part).expect("part");
    let mut reversed = part.clone();
    reversed.series.reverse();
    assert_eq!(encode_rollup_part(&reversed), Ok(encoded.clone()));
    assert_eq!(&encoded.bytes[..8], b"RRD1\x01\0\0\0");
    let digest = |bytes: &[u8]| blake3::hash(bytes).to_hex().to_string();
    assert_eq!(
        encoded.part_ref.blake3,
        *blake3::hash(&encoded.bytes).as_bytes()
    );
    assert_eq!(
        digest(&encoded.bytes),
        "6605965baf762932f9d701f01ca6f6ce9e98d4c22128f9b1e46552886411074c"
    );

    let manifest = manifest_of(vec![encoded.part_ref]);
    let encoded = encode_rollup_manifest(&manifest).expect("manifest");
    assert_eq!(encode_rollup_manifest(&manifest), Ok(encoded.clone()));
    assert_eq!(&encoded.bytes[..8], b"RRM1\x01\0\0\0");
    assert_eq!(
        digest(&encoded.bytes),
        "ac25ca99c31bcc2b0783da79467c2f712a41081d5f7060d626b13b2d8523e861"
    );

    let repeated = part_of(vec![part.series[0].clone(), part.series[0].clone()]);
    assert_eq!(
        encode_rollup_part(&repeated),
        Err(RollupFormatError::SeriesNotAscending { index: 1 })
    );
}

/// A float row's fields take the 84 bytes ADR-0118 gives them, after the
/// 4-byte presence bitmap and the slot's kind byte.
#[test]
fn a_float_row_is_84_bytes() {
    let block = write_hour_rows(&hours_of(RollupHourRow::Float(float_row()))).expect("block");
    assert_eq!(block.len(), 4 + 1 + 84);
}

#[test]
fn a_coverage_digest_hashes_the_ascending_sources() {
    let digest = rollup_coverage_digest(&[[1; 32], [2; 32]]);
    let concatenated = [[1u8; 32], [2; 32]].concat();
    assert_eq!(digest, Some(*blake3::hash(&concatenated).as_bytes()));
    assert_eq!(
        rollup_coverage_digest(&[]),
        Some(*blake3::hash(b"").as_bytes())
    );
    for sources in [[[2; 32], [1; 32]], [[1; 32], [1; 32]]] {
        assert_eq!(rollup_coverage_digest(&sources), None);
    }
}

fn any_float() -> impl Strategy<Value = f64> {
    prop_oneof![
        any::<u64>().prop_map(f64::from_bits),
        Just(-0.0),
        Just(f64::INFINITY),
        Just(f64::NEG_INFINITY),
        // A signalling NaN with a payload, and Prometheus' stale marker.
        Just(f64::from_bits(0x7ff0_0000_0000_0abc)),
        Just(f64::from_bits(0x7ff0_0000_0000_0002)),
    ]
}

/// The counts, and the ascending offsets of the first, second-last and last
/// samples within the hour. An hour of one sample repeats its offset.
fn any_counts() -> impl Strategy<Value = (u64, u64, u64, [i64; 3])> {
    (
        prop_oneof![1u64..5, Just(u64::from(u32::MAX))],
        any::<(prop::sample::Index, prop::sample::Index)>(),
        prop::collection::btree_set(prop_oneof![1..=HOUR_NS, Just(HOUR_NS)], 3),
    )
        .prop_map(|(samples, (resets, changes), offsets)| {
            let below = |i: prop::sample::Index| i.index(samples as usize) as u64;
            let offsets: Vec<i64> = offsets.into_iter().collect();
            let offsets = match samples {
                1 => [offsets[0]; 3],
                2 => [offsets[0], offsets[0], offsets[2]],
                _ => [offsets[0], offsets[1], offsets[2]],
            };
            (samples, below(resets), below(changes), offsets)
        })
}

fn any_float_row(day: u32, hour: usize) -> impl Strategy<Value = RollupHourRow> {
    (any_counts(), prop::array::uniform6(any_float())).prop_map(
        move |((sample_count, resets, changes, ts), v)| {
            // Every float reset is a change.
            let changes = changes.max(resets);
            let sample = |i: usize, value| RollupFloatSample {
                ts_ns: at(day, hour, ts[i]),
                value,
            };
            let first = sample(0, v[0]);
            RollupHourRow::Float(RollupFloatRow {
                sample_count,
                resets,
                changes,
                min: v[1],
                max: v[2],
                first,
                last: if sample_count == 1 {
                    first
                } else {
                    sample(2, v[3])
                },
                second_last: match sample_count {
                    1 => None,
                    2 => Some(first),
                    _ => Some(sample(1, v[4])),
                },
                reset_correction: if resets == 0 { 0.0 } else { v[5] },
            })
        },
    )
}

/// A histogram with the given scale and bounds and arbitrary buckets.
fn any_histogram(
    scale: impl Strategy<Value = i32>,
    bounds: Vec<f64>,
) -> impl Strategy<Value = RollupHistogram> {
    let side = || {
        prop::collection::vec(
            (any::<i32>(), prop::collection::vec(any_float(), 1..3)),
            0..3,
        )
        .prop_map(|spans| {
            let of = |(offset, buckets): &(i32, Vec<f64>)| HistogramSpan {
                offset: *offset,
                length: buckets.len() as u32,
            };
            let declared: Vec<HistogramSpan> = spans.iter().map(of).collect();
            (declared, spans.into_iter().flat_map(|s| s.1).collect())
        })
    };
    let hint = prop::sample::select(vec![
        ResetHint::Unknown,
        ResetHint::Yes,
        ResetHint::No,
        ResetHint::Gauge,
    ]);
    (
        scale,
        hint,
        prop::array::uniform4(any_float()),
        side(),
        side(),
    )
        .prop_map(move |(scale, counter_reset_hint, v, positive, negative)| {
            let (positive_spans, positive_buckets) = positive;
            let (negative_spans, negative_buckets) = negative;
            RollupHistogram {
                counter_reset_hint,
                scale,
                zero_threshold: v[0],
                zero_count: v[1],
                count: v[2],
                sum: v[3],
                positive_spans,
                negative_spans,
                positive_buckets,
                negative_buckets,
                custom_values: bounds.clone(),
            }
        })
}

fn any_custom(bounds: Vec<f64>) -> BoxedStrategy<RollupHistogram> {
    any_histogram(Just(-53), bounds).boxed()
}

fn any_exponential() -> BoxedStrategy<RollupHistogram> {
    any_histogram(-4..9, Vec::new()).boxed()
}

fn any_histogram_row(day: u32, hour: usize) -> impl Strategy<Value = RollupHourRow> {
    let bounds = vec![f64::NEG_INFINITY, -0.0, 2.5];
    // Of each family: the first, second-last and last histograms and the
    // reset correction.
    let histograms = prop_oneof![
        (
            Just(RollupSchemaFamily::Exponential),
            prop::collection::vec(any_exponential(), 4)
        ),
        (
            Just(RollupSchemaFamily::Custom(bounds.clone())),
            prop::collection::vec(any_custom(bounds.clone()), 4)
        ),
        (
            Just(RollupSchemaFamily::MixedFamily),
            vec![
                any_exponential(),
                any_exponential(),
                any_custom(bounds.clone()),
                any_exponential()
            ]
        ),
        (
            Just(RollupSchemaFamily::MixedFamily),
            vec![
                any_custom(bounds),
                any_exponential(),
                any_custom(vec![1.0]),
                any_exponential()
            ]
        ),
    ];
    (any_counts(), histograms).prop_map(
        move |((sample_count, resets, changes, ts), (family, values))| {
            let sample = |i: usize| RollupHistogramSample {
                ts_ns: at(day, hour, ts[i]),
                value: values[i].clone(),
            };
            let mixed = family == RollupSchemaFamily::MixedFamily;
            // One histogram is of one family.
            let family = match (mixed, sample_count) {
                (true, 1) if values[0].custom_values.is_empty() => RollupSchemaFamily::Exponential,
                (true, 1) => RollupSchemaFamily::Custom(values[0].custom_values.clone()),
                _ => family,
            };
            let first = sample(0);
            let (last, second_last) = match sample_count {
                1 => (first.clone(), None),
                2 => (sample(2), Some(first.clone())),
                _ => (sample(2), Some(sample(1))),
            };
            let reset_correction = (resets > 0 && !mixed).then(|| RollupHistogram {
                // The sum is at the hour's lowest scale or above it.
                scale: values[0].scale,
                ..values[3].clone()
            });
            let stored = [Some(&first), Some(&last), second_last.as_ref()];
            let min_scale = stored
                .into_iter()
                .flatten()
                .map(|s| s.value.scale)
                .min()
                .unwrap_or_default();
            histogram(RollupHistogramRow {
                sample_count,
                resets,
                changes,
                family,
                min_scale,
                first,
                last,
                second_last,
                reset_correction,
            })
        },
    )
}

/// One series' day: up to four present slots, always at least one.
fn any_hours(day: u32) -> impl Strategy<Value = RollupHourRows> {
    prop::collection::btree_set(0..ROLLUP_HOURS_PER_DAY, 1..5).prop_flat_map(move |hours| {
        let rows = hours
            .into_iter()
            .map(|hour| {
                let row = prop_oneof![
                    any_float_row(day, hour),
                    any_histogram_row(day, hour),
                    Just(RollupHourRow::MixedKinds)
                ];
                (Just(hour), row)
            })
            .collect::<Vec<_>>();
        rows.prop_map(|rows| {
            let mut hours = RollupHourRows::default();
            for (hour, row) in rows {
                hours[hour] = Some(row);
            }
            hours
        })
    })
}

/// A day's parts: series split across one to three of them.
fn any_day(day: u32) -> impl Strategy<Value = Vec<RollupPart>> {
    prop::collection::btree_map(any::<u8>(), any_hours(day), 1..6).prop_flat_map(move |rows| {
        let rows: Vec<RollupSeriesRows> = rows
            .into_iter()
            .map(|(id, hours)| series(id, hours))
            .collect();
        (1..=rows.len().min(3)).prop_map(move |parts| {
            rows.chunks(rows.len().div_ceil(parts))
                .map(|chunk| RollupPart {
                    day,
                    ..part_of(chunk.to_vec())
                })
                .collect()
        })
    })
}

/// Checks one encoded object: it decodes to `value`, every truncation is a
/// typed error, and with one byte changed it is a typed error or `value`.
fn check_object<T: PartialEq + std::fmt::Debug>(
    bytes: &[u8],
    value: &T,
    flips: &[(prop::sample::Index, u8)],
    decode: impl Fn(&[u8]) -> Result<T, RollupFormatError>,
) -> Result<(), TestCaseError> {
    let decoded = decode(bytes);
    prop_assert_eq!(decoded.as_ref(), Ok(value));
    for len in 0..bytes.len() {
        prop_assert!(decode(&bytes[..len]).is_err(), "truncated to {} bytes", len);
    }
    for (index, mask) in flips {
        let index = index.index(bytes.len());
        let mut flipped = bytes.to_vec();
        flipped[index] ^= mask;
        if let Ok(decoded) = decode(&flipped) {
            prop_assert_eq!(&decoded, value, "byte {} flipped by {:#x}", index, mask);
        }
    }
    Ok(())
}

/// `part` with the sample count of its first statistics row set to 0, encoded
/// with valid checksums; `None` when every slot is the mixed marker.
fn corrupt_first_row(part: &RollupPart) -> Option<Vec<u8>> {
    let mut part = part.clone();
    let mut rows = part.series.iter_mut().flat_map(|s| &mut s.hours).flatten();
    let sample_count = rows.find_map(|row| match row {
        RollupHourRow::Float(row) => Some(&mut row.sample_count),
        RollupHourRow::Histogram(row) => Some(&mut row.sample_count),
        RollupHourRow::MixedKinds => None,
    })?;
    *sample_count = 0;
    let encoded = encode_with(&part, |_, hours| write_hour_rows(hours));
    Some(encoded.expect("hand-encoded").bytes)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn rday_and_rroot_round_trip_and_reject_corruption(
        first_day in any_day(DAY),
        second_day in any_day(DAY + 3),
        flips in prop::collection::vec((any::<prop::sample::Index>(), 1..=u8::MAX), 64),
    ) {
        let mut days = Vec::new();
        for parts in [first_day, second_day] {
            let mut refs = Vec::new();
            for part in &parts {
                let encoded = encode_rollup_part(part).expect("a generated part encodes");
                check_object(&encoded.bytes, part, &flips, decode_rollup_part)?;
                refs.push(encoded.part_ref);
                if let Some(bytes) = corrupt_first_row(part) {
                    let refused = decode_rollup_part(&bytes);
                    prop_assert!(
                        matches!(
                            refused,
                            Err(RollupFormatError::Row {
                                defect: RollupRowDefect::NoSamples,
                                ..
                            })
                        ),
                        "{:?}",
                        refused
                    );
                }
            }
            let day = manifest_of(refs).days.remove(0);
            days.push(RollupDay { day: parts[0].day, ..day });
        }
        let manifest = RollupManifest { tenant_hash: TENANT, days };
        let encoded = encode_rollup_manifest(&manifest).expect("the manifest encodes");
        check_object(&encoded.bytes, &manifest, &flips, decode_rollup_manifest)?;
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// The header of a part read alone, from the bytes before the dictionary
    /// or from more of the object, is the header of the part; a shorter read
    /// and a changed byte of the header are refused.
    #[test]
    fn a_part_header_reads_alone_and_rejects_corruption(
        parts in any_day(DAY),
        flips in prop::collection::vec((any::<prop::sample::Index>(), 1..=u8::MAX), 64),
        noise in prop::collection::vec(any::<u8>(), 0..200),
    ) {
        prop_assert!(decode_rollup_part_header(&noise).is_err());
        for part in &parts {
            let encoded = encode_rollup_part(part).expect("a generated part encodes");
            let (bytes, part_ref) = (&encoded.bytes, &encoded.part_ref);
            let ids = part.series.iter().map(|series| series.series.series_id);
            let expected = DecodedRollupPartHeader {
                tenant_hash: part.tenant_hash,
                day: part.day,
                min_ingest_hour: part.min_ingest_hour,
                max_ingest_hour: part.max_ingest_hour,
                hour_sources: part.hour_sources.clone(),
                series_count: part.series.len() as u32,
                first_series_id: ids.clone().min().expect("a series"),
                last_series_id: ids.max().expect("a series"),
                dictionary_offset: part_ref.dictionary_offset,
                dictionary_len: part_ref.dictionary_len,
                row_index_len: part_ref.row_index_len,
                rows_len: part_ref.size - part_ref.row_index_offset - part_ref.row_index_len,
            };
            prop_assert_eq!(expected.object_len(), Some(part_ref.size));
            let header_len = part_ref.dictionary_offset as usize;
            for len in [header_len, header_len + 1, bytes.len()] {
                let header = decode_rollup_part_header(&bytes[..len]);
                prop_assert_eq!(header.as_ref(), Ok(&expected));
            }
            for (index, mask) in &flips {
                let index = index.index(header_len);
                prop_assert!(decode_rollup_part_header(&bytes[..index]).is_err());
                let mut flipped = bytes[..header_len].to_vec();
                flipped[index] ^= mask;
                prop_assert!(decode_rollup_part_header(&flipped).is_err(), "byte {}", index);
            }
        }
    }
}

/// Every byte of one object of each kind, not a sample of them.
#[test]
fn every_single_byte_change_is_refused() {
    let part = fixed_part();
    let encoded = encode_rollup_part(&part).expect("part");
    let manifest = manifest_of(vec![encoded.part_ref]);
    let manifest_bytes = encode_rollup_manifest(&manifest).expect("manifest").bytes;
    for mask in [0x01, 0x80, 0xff] {
        for at in 0..encoded.bytes.len() {
            let mut bytes = encoded.bytes.clone();
            bytes[at] ^= mask;
            assert!(decode_rollup_part(&bytes).is_err(), "part byte {at}");
        }
        for at in 0..manifest_bytes.len() {
            let mut bytes = manifest_bytes.clone();
            bytes[at] ^= mask;
            assert!(
                decode_rollup_manifest(&bytes).is_err(),
                "manifest byte {at}"
            );
        }
    }
}
