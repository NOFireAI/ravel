//! From one series' merged samples to its hour rows, and from the rows of a
//! day to encoded parts.

use std::sync::Arc;

use ravel_memory::{MemoryBudget, Reservation};
use ravel_promql::hour_stats::{
    FloatHourRow, HistogramHourRow, HourRow, HourRowError, SchemaFamily, hour_of, hour_row,
};
use ravel_promql::series_merge::MergedSeries;
use ravel_promql::{FloatHistogram, HistogramSample, ResetHint, Span};
use ravel_segment::HistogramSpan;
use ravel_types::{Sample, SeriesId};

use super::{RollupBuildCost, RollupBuildError, RollupNotBuilt, Stop, label_bytes};
use crate::snapshot_format::{
    EncodedRollupPart, PartSizeBound, ROLLUP_HOURS_PER_DAY, RollupFloatRow, RollupFloatSample,
    RollupFormatError, RollupHistogram, RollupHistogramRow, RollupHistogramSample, RollupHourRow,
    RollupHourRows, RollupPart, RollupSchemaFamily, RollupSeriesRows, decode_rollup_part,
    encode_rollup_part,
};

/// The samples of hour segment `hour` in a merged stream.
fn of_hour<T>(samples: &[T], hour: i64, ts_ns: impl Fn(&T) -> i64) -> &[T] {
    let start = samples.partition_point(|s| hour_of(ts_ns(s)) < hour);
    let end = samples.partition_point(|s| hour_of(ts_ns(s)) <= hour);
    &samples[start..end]
}

/// The rows of a series' merged samples in the 24 hours of `day`. Samples of
/// other days are left out.
pub(super) fn day_rows(day: u32, merged: &MergedSeries) -> Result<RollupHourRows, HourRowError> {
    let mut rows = RollupHourRows::default();
    let first_hour = i64::from(day) * ROLLUP_HOURS_PER_DAY as i64;
    for (hour, row) in (first_hour..).zip(&mut rows) {
        let samples = of_hour(&merged.samples, hour, |s| s.ts_ns);
        let histograms = of_hour(&merged.histograms, hour, |s| s.ts_ns);
        *row = hour_row(hour, samples, histograms)?.map(stored_row);
    }
    Ok(rows)
}

pub(super) fn stored_row(row: HourRow) -> RollupHourRow {
    match row {
        HourRow::Float(row) => RollupHourRow::Float(stored_float_row(&row)),
        HourRow::Histogram(row) => RollupHourRow::Histogram(Box::new(stored_histogram_row(*row))),
        HourRow::Mixed => RollupHourRow::MixedKinds,
    }
}

fn stored_float_row(row: &FloatHourRow) -> RollupFloatRow {
    let sample = |s: Sample| RollupFloatSample {
        ts_ns: s.ts_ns,
        value: s.value,
    };
    RollupFloatRow {
        sample_count: row.sample_count,
        resets: row.resets,
        changes: row.changes,
        min: row.min,
        max: row.max,
        first: sample(row.first),
        last: sample(row.last),
        second_last: row.second_last.map(sample),
        reset_correction: row.reset_correction,
    }
}

fn stored_histogram_row(row: HistogramHourRow) -> RollupHistogramRow {
    let sample = |s: HistogramSample| RollupHistogramSample {
        ts_ns: s.ts_ns,
        value: stored_histogram(s.value),
    };
    RollupHistogramRow {
        sample_count: row.sample_count,
        resets: row.resets,
        changes: row.changes,
        family: match row.family {
            SchemaFamily::Exponential => RollupSchemaFamily::Exponential,
            SchemaFamily::Custom(bounds) => RollupSchemaFamily::Custom(bounds),
            SchemaFamily::Mixed => RollupSchemaFamily::MixedFamily,
        },
        min_scale: row.min_scale,
        first: sample(row.first),
        last: sample(row.last),
        second_last: row.second_last.map(sample),
        reset_correction: row.reset_correction.map(stored_histogram),
    }
}

fn stored_histogram(h: FloatHistogram) -> RollupHistogram {
    let spans = |spans: Vec<Span>| {
        let span = |s: Span| HistogramSpan {
            offset: s.offset,
            length: s.length,
        };
        spans.into_iter().map(span).collect()
    };
    RollupHistogram {
        counter_reset_hint: match h.counter_reset_hint {
            ResetHint::Unknown => ravel_segment::ResetHint::Unknown,
            ResetHint::Yes => ravel_segment::ResetHint::Yes,
            ResetHint::No => ravel_segment::ResetHint::No,
            ResetHint::Gauge => ravel_segment::ResetHint::Gauge,
        },
        scale: h.scale,
        zero_threshold: h.zero_threshold,
        zero_count: h.zero_count,
        count: h.count,
        sum: h.sum,
        positive_spans: spans(h.positive_spans),
        negative_spans: spans(h.negative_spans),
        positive_buckets: h.positive_buckets,
        negative_buckets: h.negative_buckets,
        custom_values: h.custom_values,
    }
}

fn histogram_bytes(h: &RollupHistogram) -> u64 {
    let spans = h.positive_spans.len() + h.negative_spans.len();
    let floats = h.positive_buckets.len() + h.negative_buckets.len() + h.custom_values.len();
    (spans * size_of::<HistogramSpan>() + floats * size_of::<f64>()) as u64
}

/// The memory a series of the open part takes, its heap included.
fn series_bytes(series: &RollupSeriesRows) -> u64 {
    let rows = series.hours.iter().flatten().map(|row| match row {
        RollupHourRow::Float(_) | RollupHourRow::MixedKinds => 0,
        RollupHourRow::Histogram(row) => {
            let samples = [Some(&row.first), Some(&row.last), row.second_last.as_ref()];
            let histograms = samples.into_iter().flatten().map(|s| &s.value);
            let bounds = match &row.family {
                RollupSchemaFamily::Custom(bounds) => size_of_val(bounds.as_slice()),
                RollupSchemaFamily::Exponential | RollupSchemaFamily::MixedFamily => 0,
            };
            (size_of::<RollupHistogramRow>() + bounds) as u64
                + histograms
                    .chain(&row.reset_correction)
                    .map(histogram_bytes)
                    .sum::<u64>()
        }
    });
    size_of::<RollupSeriesRows>() as u64 + label_bytes(&series.series.labels) + rows.sum::<u64>()
}

/// Cuts the series of a day, given in id order, into encoded parts.
pub(super) struct PartWriter<'a> {
    budget: &'a Arc<MemoryBudget>,
    max_part_bytes: u64,
    /// The part being filled.
    open: RollupPart,
    size: PartSizeBound,
    open_bytes: u64,
    open_charge: Vec<Reservation>,
    parts: Vec<EncodedRollupPart>,
    parts_charge: Vec<Reservation>,
}

impl<'a> PartWriter<'a> {
    /// `empty` is a part with no series, which every part of the day starts
    /// from.
    pub(super) fn new(
        budget: &'a Arc<MemoryBudget>,
        empty: RollupPart,
        max_part_bytes: u64,
    ) -> Self {
        PartWriter {
            budget,
            max_part_bytes,
            size: PartSizeBound::new(&empty),
            open: empty,
            open_bytes: 0,
            open_charge: Vec::new(),
            parts: Vec::new(),
            parts_charge: Vec::new(),
        }
    }

    pub(super) fn push(
        &mut self,
        series: RollupSeriesRows,
        cost: &mut RollupBuildCost,
    ) -> Result<(), Stop> {
        let series_id = series.series.series_id;
        if !self.fits(&series, series_id)? {
            self.close(cost)?;
            self.fits(&series, series_id)?;
        }
        // A vector that grows by doubling holds the old and the new buffer
        // during the copy, and the size bound has the label strings again.
        let rows = size_of::<RollupSeriesRows>() as u64;
        let labels = label_bytes(&series.series.labels);
        let bytes = series_bytes(&series);
        self.open_charge
            .push(self.budget.reserve(bytes + 2 * rows + labels)?);
        self.open_bytes += bytes;
        cost.series += 1;
        for row in series.hours.iter().flatten() {
            match row {
                RollupHourRow::Float(_) => cost.float_rows += 1,
                RollupHourRow::Histogram(_) => cost.histogram_rows += 1,
                RollupHourRow::MixedKinds => cost.mixed_rows += 1,
            }
        }
        self.open.series.push(series);
        Ok(())
    }

    fn fits(&mut self, series: &RollupSeriesRows, series_id: SeriesId) -> Result<bool, Stop> {
        match self.size.try_add(series, self.max_part_bytes) {
            Err(RollupFormatError::CountTooLarge { field, value }) => {
                Err(RollupNotBuilt::CountOutOfRange {
                    series_id,
                    field,
                    value,
                }
                .into())
            }
            added => Ok(added?),
        }
    }

    /// Encodes the open part, checks it, and opens the next.
    fn close(&mut self, cost: &mut RollupBuildCost) -> Result<(), Stop> {
        let encoding = 2 * self.size.bytes();
        let _check = self.budget.reserve(encoding + self.open_bytes)?;
        let encoded = encode_rollup_part(&self.open)?;
        verify_part(&self.open, &encoded)?;
        self.parts_charge
            .push(self.budget.reserve(encoded.bytes.len() as u64)?);
        cost.encoded_bytes += encoded.bytes.len() as u64;
        self.parts.push(encoded);
        // A cleared vector keeps its buffer, which no reservation would cover.
        self.open.series = Vec::new();
        self.open_charge.clear();
        self.open_bytes = 0;
        self.size = PartSizeBound::new(&self.open);
        Ok(())
    }

    /// Closes the last part. The reservations hold the encoded bytes.
    pub(super) fn finish(
        mut self,
        cost: &mut RollupBuildCost,
    ) -> Result<(Vec<EncodedRollupPart>, Vec<Reservation>), Stop> {
        if !self.open.series.is_empty() {
            self.close(cost)?;
        }
        Ok((self.parts, self.parts_charge))
    }
}

/// Decodes `encoded` and compares it with the part it was encoded from, float
/// by float on their bits.
pub(super) fn verify_part(
    part: &RollupPart,
    encoded: &EncodedRollupPart,
) -> Result<(), RollupBuildError> {
    if decode_rollup_part(&encoded.bytes)? == *part {
        return Ok(());
    }
    Err(RollupBuildError::RoundTrip {
        key: encoded.part_ref.key.clone(),
    })
}
