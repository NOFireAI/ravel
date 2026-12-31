//! Hour rows: the wire structs, their byte layout, and the validation both
//! the encoder and the decoder run. A row means what the evaluator's hour
//! statistics mean (`ravel_promql::hour_stats`); `crate::rollup_build` converts
//! one to the other.

use ravel_segment::{HistogramSpan, ResetHint};

use super::{Cursor, HOUR_NS, ROLLUP_HOURS_PER_DAY, RollupFormatError, put_count, put_len};

/// The `scale` of a custom-bounds histogram; every other scale is above it.
const CUSTOM_BUCKETS_SCALE: i32 = -53;

const KIND_FLOAT: u8 = 1;
const KIND_HISTOGRAM: u8 = 2;
const KIND_MIXED_KINDS: u8 = 3;

const FAMILY_EXPONENTIAL: u8 = 1;
const FAMILY_CUSTOM: u8 = 2;
const FAMILY_MIXED: u8 = 3;

const FLAG_SECOND_LAST: u8 = 1;
const FLAG_RESET_CORRECTION: u8 = 2;

/// One series' rows for one day, by event hour. `None` is an hour with no
/// sample.
pub type RollupHourRows = [Option<RollupHourRow>; ROLLUP_HOURS_PER_DAY];

/// One series' statistics for one event hour.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RollupHourRow {
    Float(RollupFloatRow),
    Histogram(Box<RollupHistogramRow>),
    /// ADR-0118's "mixed" marker: the hour holds both float and histogram
    /// samples. It carries no statistic. Not
    /// [`RollupSchemaFamily::MixedFamily`], a histogram row that does.
    MixedKinds,
}

/// A float sample. Equal when the timestamp and the value's bits are.
#[derive(Debug, Clone, Copy)]
pub struct RollupFloatSample {
    pub ts_ns: i64,
    pub value: f64,
}

impl PartialEq for RollupFloatSample {
    fn eq(&self, other: &Self) -> bool {
        self.ts_ns == other.ts_ns && self.value.to_bits() == other.value.to_bits()
    }
}

impl Eq for RollupFloatSample {}

/// The statistics of a float hour. Equal by bit pattern.
#[derive(Debug, Clone, Copy)]
pub struct RollupFloatRow {
    pub sample_count: u64,
    pub resets: u64,
    pub changes: u64,
    /// The hour's `min_over_time` fold.
    pub min: f64,
    /// The hour's `max_over_time` fold.
    pub max: f64,
    pub first: RollupFloatSample,
    pub last: RollupFloatSample,
    /// Present exactly when the hour holds two samples or more.
    pub second_last: Option<RollupFloatSample>,
    /// The earlier value of each reset pair, summed in time order. Positive
    /// zero when `resets` is 0.
    pub reset_correction: f64,
}

impl PartialEq for RollupFloatRow {
    fn eq(&self, other: &Self) -> bool {
        let key = |r: &Self| {
            (
                (r.sample_count, r.resets, r.changes),
                (r.min.to_bits(), r.max.to_bits()),
                (r.first, r.last, r.second_last),
                r.reset_correction.to_bits(),
            )
        };
        key(self) == key(other)
    }
}

impl Eq for RollupFloatRow {}

/// A native histogram with absolute float counts. Equal by bit pattern.
#[derive(Debug, Clone)]
pub struct RollupHistogram {
    pub counter_reset_hint: ResetHint,
    /// -53 for custom bounds, above it for an exponential schema.
    pub scale: i32,
    pub zero_threshold: f64,
    pub zero_count: f64,
    pub count: f64,
    pub sum: f64,
    pub positive_spans: Vec<HistogramSpan>,
    pub negative_spans: Vec<HistogramSpan>,
    /// One count per bucket the positive spans declare.
    pub positive_buckets: Vec<f64>,
    pub negative_buckets: Vec<f64>,
    /// Strictly increasing, and non-empty exactly when `scale` is -53.
    pub custom_values: Vec<f64>,
}

fn same_bits(a: &[f64], b: &[f64]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(a, b)| a.to_bits() == b.to_bits())
}

impl PartialEq for RollupHistogram {
    fn eq(&self, other: &Self) -> bool {
        let scalars = |h: &Self| [h.zero_threshold, h.zero_count, h.count, h.sum].map(f64::to_bits);
        self.counter_reset_hint == other.counter_reset_hint
            && self.scale == other.scale
            && scalars(self) == scalars(other)
            && self.positive_spans == other.positive_spans
            && self.negative_spans == other.negative_spans
            && same_bits(&self.positive_buckets, &other.positive_buckets)
            && same_bits(&self.negative_buckets, &other.negative_buckets)
            && same_bits(&self.custom_values, &other.custom_values)
    }
}

impl Eq for RollupHistogram {}

/// A histogram sample.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RollupHistogramSample {
    pub ts_ns: i64,
    pub value: RollupHistogram,
}

/// The bucket schemas of an hour's histograms.
#[derive(Debug, Clone)]
pub enum RollupSchemaFamily {
    Exponential,
    /// Every histogram has these bounds, by bit pattern.
    Custom(Vec<f64>),
    /// More than one family, or more than one set of custom bounds. The row
    /// keeps its counts and its first, last and second-last histograms and has
    /// no reset correction. Not [`RollupHourRow::MixedKinds`].
    MixedFamily,
}

impl PartialEq for RollupSchemaFamily {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Exponential, Self::Exponential) | (Self::MixedFamily, Self::MixedFamily) => true,
            (Self::Custom(a), Self::Custom(b)) => same_bits(a, b),
            _ => false,
        }
    }
}

impl Eq for RollupSchemaFamily {}

/// The statistics of a native-histogram hour.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RollupHistogramRow {
    pub sample_count: u64,
    pub resets: u64,
    pub changes: u64,
    pub family: RollupSchemaFamily,
    /// The lowest scale of the hour's histograms.
    pub min_scale: i32,
    pub first: RollupHistogramSample,
    pub last: RollupHistogramSample,
    /// Present exactly when the hour holds two samples or more.
    pub second_last: Option<RollupHistogramSample>,
    /// The earlier histogram of each reset pair, summed in time order. Present
    /// exactly when `resets` is above 0 and the family is not
    /// [`RollupSchemaFamily::MixedFamily`].
    pub reset_correction: Option<RollupHistogram>,
}

/// Which rule a row breaks.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RollupRowDefect {
    #[error("a stored row holds no sample")]
    NoSamples,
    #[error("reset count {resets} exceeds the {samples} samples' pairs")]
    TooManyResets { resets: u64, samples: u64 },
    #[error("changes count {changes} exceeds the {samples} samples' pairs")]
    TooManyChanges { changes: u64, samples: u64 },
    /// Float rows only: a value below the one before it differs from it. A
    /// histogram's reset hint can mark a reset between equal histograms.
    #[error("reset count {resets} exceeds changes count {changes}")]
    ResetsExceedChanges { resets: u64, changes: u64 },
    #[error("timestamp {ts_ns} lies outside the event hour")]
    OutsideHour { ts_ns: i64 },
    #[error("first timestamp {first_ns} does not come before last timestamp {last_ns}")]
    FirstNotBeforeLast { first_ns: i64, last_ns: i64 },
    #[error("second-last sample present: {present}, with {samples} samples")]
    SecondLastPresence { present: bool, samples: u64 },
    #[error("second-last timestamp {ts_ns} is not between the first and the last")]
    SecondLastOutOfOrder { ts_ns: i64 },
    /// One sample is both first and last; of two, the first is second-last.
    #[error("the first, second-last and last samples of {samples} samples disagree")]
    SamplesDisagree { samples: u64 },
    #[error("a reset correction with no reset")]
    CorrectionWithoutReset,
    #[error("resets with no reset correction")]
    CorrectionMissing,
    #[error("a mixed-family row holds a reset correction")]
    MixedFamilyCorrection,
    #[error("custom bounds are empty or not strictly increasing")]
    CustomBoundsNotIncreasing,
    #[error("a stored histogram is not of the row's schema family")]
    FamilyMismatch,
    #[error("a mixed-family row holds histograms of one family only")]
    MixedFamilyOfOneFamily,
    #[error("minimum scale {min_scale} does not match the stored histograms")]
    MinScaleMismatch { min_scale: i32 },
    #[error("histogram scale {0} is below -53")]
    ScaleTooSmall(i32),
    #[error("a histogram span has length 0")]
    EmptySpan,
    #[error("bucket counts do not match the spans")]
    BucketCountMismatch,
}

/// What the ordering rules read of a row, float or histogram.
struct Shape<'a, V> {
    samples: u64,
    resets: u64,
    changes: u64,
    first: (i64, &'a V),
    last: (i64, &'a V),
    second_last: Option<(i64, &'a V)>,
}

impl<V: PartialEq> Shape<'_, V> {
    fn check(&self, day: u32, hour: usize) -> Result<(), RollupRowDefect> {
        let samples = self.samples;
        let Some(pairs) = samples.checked_sub(1) else {
            return Err(RollupRowDefect::NoSamples);
        };
        if self.resets > pairs {
            return Err(RollupRowDefect::TooManyResets {
                resets: self.resets,
                samples,
            });
        }
        if self.changes > pairs {
            return Err(RollupRowDefect::TooManyChanges {
                changes: self.changes,
                samples,
            });
        }
        // Left-open, right-closed: (kH, (k+1)H]. `day` is at most
        // ROLLUP_MAX_DAY, so the bounds do not overflow.
        let start_ns = (i64::from(day) * 24 + hour as i64) * HOUR_NS;
        let all = [Some(self.first), self.second_last, Some(self.last)];
        for (ts_ns, _) in all.into_iter().flatten() {
            if ts_ns <= start_ns || ts_ns > start_ns + HOUR_NS {
                return Err(RollupRowDefect::OutsideHour { ts_ns });
            }
        }
        if self.second_last.is_some() != (samples >= 2) {
            return Err(RollupRowDefect::SecondLastPresence {
                present: self.second_last.is_some(),
                samples,
            });
        }
        let (first_ns, last_ns) = (self.first.0, self.last.0);
        let Some(second_last) = self.second_last else {
            if self.first != self.last {
                return Err(RollupRowDefect::SamplesDisagree { samples });
            }
            return Ok(());
        };
        if first_ns >= last_ns {
            return Err(RollupRowDefect::FirstNotBeforeLast { first_ns, last_ns });
        }
        if second_last.0 < first_ns || second_last.0 >= last_ns {
            return Err(RollupRowDefect::SecondLastOutOfOrder {
                ts_ns: second_last.0,
            });
        }
        // Timestamps are distinct, so the first sample is second-last in an
        // hour of two and in no longer one.
        let same = if samples == 2 {
            second_last == self.first
        } else {
            second_last.0 != first_ns
        };
        if !same {
            return Err(RollupRowDefect::SamplesDisagree { samples });
        }
        Ok(())
    }
}

/// Value bits, so [`Shape`] compares floats by bit pattern.
fn float_bits(s: &RollupFloatSample) -> (i64, u64) {
    (s.ts_ns, s.value.to_bits())
}

fn check_float(row: &RollupFloatRow, day: u32, hour: usize) -> Result<(), RollupRowDefect> {
    let (first, last) = (float_bits(&row.first), float_bits(&row.last));
    let second_last = row.second_last.as_ref().map(float_bits);
    Shape {
        samples: row.sample_count,
        resets: row.resets,
        changes: row.changes,
        first: (first.0, &first.1),
        last: (last.0, &last.1),
        second_last: second_last.as_ref().map(|s| (s.0, &s.1)),
    }
    .check(day, hour)?;
    if row.resets > row.changes {
        return Err(RollupRowDefect::ResetsExceedChanges {
            resets: row.resets,
            changes: row.changes,
        });
    }
    // The evaluator's summary starts the correction at 0.0 and first assigns
    // it at a reset, so without one it is positive zero.
    if row.resets == 0 && row.reset_correction.to_bits() != 0 {
        return Err(RollupRowDefect::CorrectionWithoutReset);
    }
    Ok(())
}

fn increasing(bounds: &[f64]) -> bool {
    !bounds.is_empty() && bounds.windows(2).all(|pair| pair[0] < pair[1])
}

/// Whether both are exponential, or both custom with the same bounds by bits.
fn same_family(a: &RollupHistogram, b: &RollupHistogram) -> bool {
    let custom = |h: &RollupHistogram| h.scale == CUSTOM_BUCKETS_SCALE;
    custom(a) == custom(b) && same_bits(&a.custom_values, &b.custom_values)
}

fn check_histogram(h: &RollupHistogram) -> Result<(), RollupRowDefect> {
    if h.scale < CUSTOM_BUCKETS_SCALE {
        return Err(RollupRowDefect::ScaleTooSmall(h.scale));
    }
    if h.scale == CUSTOM_BUCKETS_SCALE {
        if !increasing(&h.custom_values) {
            return Err(RollupRowDefect::CustomBoundsNotIncreasing);
        }
    } else if !h.custom_values.is_empty() {
        return Err(RollupRowDefect::FamilyMismatch);
    }
    for (spans, buckets) in [
        (&h.positive_spans, &h.positive_buckets),
        (&h.negative_spans, &h.negative_buckets),
    ] {
        if spans.iter().any(|span| span.length == 0) {
            return Err(RollupRowDefect::EmptySpan);
        }
        let declared: u64 = spans.iter().map(|span| u64::from(span.length)).sum();
        if declared != buckets.len() as u64 {
            return Err(RollupRowDefect::BucketCountMismatch);
        }
    }
    Ok(())
}

fn check_histogram_row(
    row: &RollupHistogramRow,
    day: u32,
    hour: usize,
) -> Result<(), RollupRowDefect> {
    if matches!(&row.family, RollupSchemaFamily::Custom(bounds) if !increasing(bounds)) {
        return Err(RollupRowDefect::CustomBoundsNotIncreasing);
    }
    let at = |s: &'_ RollupHistogramSample| s.ts_ns;
    Shape {
        samples: row.sample_count,
        resets: row.resets,
        changes: row.changes,
        first: (at(&row.first), &row.first.value),
        last: (at(&row.last), &row.last.value),
        second_last: row.second_last.as_ref().map(|s| (at(s), &s.value)),
    }
    .check(day, hour)?;

    let mixed = row.family == RollupSchemaFamily::MixedFamily;
    match (&row.reset_correction, mixed, row.resets) {
        (Some(_), true, _) => return Err(RollupRowDefect::MixedFamilyCorrection),
        (Some(_), false, 0) => return Err(RollupRowDefect::CorrectionWithoutReset),
        (None, false, 1..) => return Err(RollupRowDefect::CorrectionMissing),
        _ => {}
    }

    let mut lowest = i32::MAX;
    let samples = [Some(&row.first), row.second_last.as_ref(), Some(&row.last)];
    let histograms = samples
        .into_iter()
        .flatten()
        .map(|s| &s.value)
        .chain(row.reset_correction.as_ref());
    for h in histograms {
        check_histogram(h)?;
        lowest = lowest.min(h.scale);
        let of_family = match &row.family {
            RollupSchemaFamily::Exponential => h.scale != CUSTOM_BUCKETS_SCALE,
            RollupSchemaFamily::Custom(bounds) => {
                h.scale == CUSTOM_BUCKETS_SCALE && same_bits(bounds, &h.custom_values)
            }
            // One histogram cannot be of two families.
            RollupSchemaFamily::MixedFamily => row.sample_count >= 2,
        };
        if !of_family {
            return Err(RollupRowDefect::FamilyMismatch);
        }
    }
    // An hour of three samples or fewer stores every one of them. In a longer
    // one a sample that is not stored can be the one of another family.
    let all_stored = row.sample_count <= 3;
    let stored = [Some(&row.last), row.second_last.as_ref()];
    let mut others = stored.into_iter().flatten().map(|s| &s.value);
    if mixed && all_stored && others.all(|h| same_family(&row.first.value, h)) {
        return Err(RollupRowDefect::MixedFamilyOfOneFamily);
    }
    let scale_matches = if all_stored {
        row.min_scale == lowest
    } else {
        row.min_scale <= lowest && row.min_scale >= CUSTOM_BUCKETS_SCALE
    };
    let family_allows = match row.family {
        RollupSchemaFamily::Exponential => row.min_scale != CUSTOM_BUCKETS_SCALE,
        RollupSchemaFamily::Custom(_) => row.min_scale == CUSTOM_BUCKETS_SCALE,
        // Two families include custom bounds, whose scale is the lowest.
        RollupSchemaFamily::MixedFamily => row.min_scale == CUSTOM_BUCKETS_SCALE,
    };
    if !scale_matches || !family_allows {
        return Err(RollupRowDefect::MinScaleMismatch {
            min_scale: row.min_scale,
        });
    }
    Ok(())
}

/// Checks a row against every rule. The encoder runs it before it writes a
/// row and the decoder before it returns one.
fn check_row(row: &RollupHourRow, day: u32, hour: usize) -> Result<(), RollupFormatError> {
    match row {
        RollupHourRow::Float(row) => check_float(row, day, hour),
        RollupHourRow::Histogram(row) => check_histogram_row(row, day, hour),
        RollupHourRow::MixedKinds => Ok(()),
    }
    .map_err(|defect| RollupFormatError::Row { hour, defect })
}

/// Encodes one series' rows block: the presence bitmap, then each present
/// slot in hour order.
pub(super) fn encode_hour_rows(
    day: u32,
    hours: &RollupHourRows,
) -> Result<Vec<u8>, RollupFormatError> {
    for (hour, row) in hours.iter().enumerate() {
        if let Some(row) = row {
            check_row(row, day, hour)?;
        }
    }
    write_hour_rows(hours)
}

/// [`encode_hour_rows`] without the row rules, so a test can hand the decoder
/// a row that breaks one.
pub(super) fn write_hour_rows(hours: &RollupHourRows) -> Result<Vec<u8>, RollupFormatError> {
    let mut presence = 0u32;
    let mut out = vec![0; 4];
    for (hour, row) in hours.iter().enumerate() {
        let Some(row) = row else { continue };
        presence |= 1 << hour;
        match row {
            RollupHourRow::Float(row) => {
                out.push(KIND_FLOAT);
                put_float_row(&mut out, row)?;
            }
            RollupHourRow::Histogram(row) => {
                out.push(KIND_HISTOGRAM);
                put_histogram_row(&mut out, row)?;
            }
            RollupHourRow::MixedKinds => out.push(KIND_MIXED_KINDS),
        }
    }
    if presence == 0 {
        return Err(RollupFormatError::NoRows);
    }
    out[..4].copy_from_slice(&presence.to_le_bytes());
    Ok(out)
}

/// Decodes and validates one series' rows block.
pub(super) fn decode_hour_rows(
    day: u32,
    bytes: &[u8],
) -> Result<RollupHourRows, RollupFormatError> {
    let mut cursor = Cursor::new(bytes);
    let presence = cursor.u32()?;
    if presence == 0 {
        return Err(RollupFormatError::NoRows);
    }
    if presence >> ROLLUP_HOURS_PER_DAY != 0 {
        return Err(RollupFormatError::PresenceBits(presence));
    }
    let mut hours: RollupHourRows = Default::default();
    for (hour, slot) in hours.iter_mut().enumerate() {
        if presence & (1 << hour) == 0 {
            continue;
        }
        let row = match cursor.u8()? {
            KIND_FLOAT => RollupHourRow::Float(read_float_row(&mut cursor)?),
            KIND_HISTOGRAM => {
                RollupHourRow::Histogram(Box::new(read_histogram_row(&mut cursor, hour)?))
            }
            KIND_MIXED_KINDS => RollupHourRow::MixedKinds,
            value => {
                return Err(RollupFormatError::UnknownTag {
                    field: "slot kind",
                    value,
                });
            }
        };
        check_row(&row, day, hour)?;
        *slot = Some(row);
    }
    cursor.finish()?;
    Ok(hours)
}

fn put_f64(out: &mut Vec<u8>, value: f64) {
    out.extend_from_slice(&value.to_bits().to_le_bytes());
}

fn put_counts(
    out: &mut Vec<u8>,
    samples: u64,
    resets: u64,
    changes: u64,
) -> Result<(), RollupFormatError> {
    put_count(out, "sample count", samples)?;
    put_count(out, "reset count", resets)?;
    put_count(out, "changes count", changes)
}

fn put_float_sample(out: &mut Vec<u8>, sample: RollupFloatSample) {
    out.extend_from_slice(&sample.ts_ns.to_le_bytes());
    put_f64(out, sample.value);
}

/// 84 bytes. An absent second-last sample is 16 zero bytes, which no sample
/// of a day this format covers encodes to: hour 0 of day 0 starts after 0 ns.
fn put_float_row(out: &mut Vec<u8>, row: &RollupFloatRow) -> Result<(), RollupFormatError> {
    put_counts(out, row.sample_count, row.resets, row.changes)?;
    put_f64(out, row.min);
    put_f64(out, row.max);
    put_float_sample(out, row.first);
    put_float_sample(out, row.last);
    put_float_sample(
        out,
        row.second_last.unwrap_or(RollupFloatSample {
            ts_ns: 0,
            value: 0.0,
        }),
    );
    put_f64(out, row.reset_correction);
    Ok(())
}

fn read_float_sample(cursor: &mut Cursor<'_>) -> Result<RollupFloatSample, RollupFormatError> {
    Ok(RollupFloatSample {
        ts_ns: cursor.i64()?,
        value: cursor.f64()?,
    })
}

fn read_float_row(cursor: &mut Cursor<'_>) -> Result<RollupFloatRow, RollupFormatError> {
    let (sample_count, resets, changes) = read_counts(cursor)?;
    let (min, max) = (cursor.f64()?, cursor.f64()?);
    let first = read_float_sample(cursor)?;
    let last = read_float_sample(cursor)?;
    let second_last =
        Some(read_float_sample(cursor)?).filter(|s| s.ts_ns != 0 || s.value.to_bits() != 0);
    Ok(RollupFloatRow {
        sample_count,
        resets,
        changes,
        min,
        max,
        first,
        last,
        second_last,
        reset_correction: cursor.f64()?,
    })
}

fn read_counts(cursor: &mut Cursor<'_>) -> Result<(u64, u64, u64), RollupFormatError> {
    Ok((
        cursor.u32()?.into(),
        cursor.u32()?.into(),
        cursor.u32()?.into(),
    ))
}

fn put_bounds(out: &mut Vec<u8>, bounds: &[f64]) -> Result<(), RollupFormatError> {
    put_len(out, "custom bounds", bounds.len())?;
    bounds.iter().for_each(|bound| put_f64(out, *bound));
    Ok(())
}

fn read_bounds(cursor: &mut Cursor<'_>) -> Result<Vec<f64>, RollupFormatError> {
    let count = cursor.count(8)?;
    cursor.f64s(count as u64)
}

fn put_side(
    out: &mut Vec<u8>,
    spans: &[HistogramSpan],
    buckets: &[f64],
) -> Result<(), RollupFormatError> {
    put_len(out, "histogram spans", spans.len())?;
    for span in spans {
        out.extend_from_slice(&span.offset.to_le_bytes());
        out.extend_from_slice(&span.length.to_le_bytes());
    }
    buckets.iter().for_each(|count| put_f64(out, *count));
    Ok(())
}

fn read_side(cursor: &mut Cursor<'_>) -> Result<(Vec<HistogramSpan>, Vec<f64>), RollupFormatError> {
    let count = cursor.count(8)?;
    let spans = (0..count)
        .map(|_| {
            Ok(HistogramSpan {
                offset: cursor.i32()?,
                length: cursor.u32()?,
            })
        })
        .collect::<Result<Vec<_>, RollupFormatError>>()?;
    let buckets = spans.iter().map(|span| u64::from(span.length)).sum();
    let buckets = cursor.f64s(buckets)?;
    Ok((spans, buckets))
}

/// `shared` is a custom-family row's bounds, stored once in the row: its
/// histograms carry none. A custom histogram of a mixed-family row carries its
/// own.
fn put_histogram(
    out: &mut Vec<u8>,
    h: &RollupHistogram,
    shared: Option<&[f64]>,
) -> Result<(), RollupFormatError> {
    out.push(match h.counter_reset_hint {
        ResetHint::Unknown => 0,
        ResetHint::Yes => 1,
        ResetHint::No => 2,
        ResetHint::Gauge => 3,
    });
    out.extend_from_slice(&h.scale.to_le_bytes());
    for value in [h.zero_threshold, h.zero_count, h.count, h.sum] {
        put_f64(out, value);
    }
    if h.scale == CUSTOM_BUCKETS_SCALE && shared.is_none() {
        put_bounds(out, &h.custom_values)?;
    }
    put_side(out, &h.positive_spans, &h.positive_buckets)?;
    put_side(out, &h.negative_spans, &h.negative_buckets)
}

fn read_histogram(
    cursor: &mut Cursor<'_>,
    shared: Option<&[f64]>,
) -> Result<RollupHistogram, RollupFormatError> {
    let counter_reset_hint = match cursor.u8()? {
        0 => ResetHint::Unknown,
        1 => ResetHint::Yes,
        2 => ResetHint::No,
        3 => ResetHint::Gauge,
        value => {
            return Err(RollupFormatError::UnknownTag {
                field: "reset hint",
                value,
            });
        }
    };
    let scale = cursor.i32()?;
    let [zero_threshold, zero_count, count, sum] =
        [cursor.f64()?, cursor.f64()?, cursor.f64()?, cursor.f64()?];
    let custom_values = match shared {
        _ if scale != CUSTOM_BUCKETS_SCALE => Vec::new(),
        Some(bounds) => bounds.to_vec(),
        None => read_bounds(cursor)?,
    };
    let (positive_spans, positive_buckets) = read_side(cursor)?;
    let (negative_spans, negative_buckets) = read_side(cursor)?;
    Ok(RollupHistogram {
        counter_reset_hint,
        scale,
        zero_threshold,
        zero_count,
        count,
        sum,
        positive_spans,
        negative_spans,
        positive_buckets,
        negative_buckets,
        custom_values,
    })
}

fn put_histogram_row(out: &mut Vec<u8>, row: &RollupHistogramRow) -> Result<(), RollupFormatError> {
    put_counts(out, row.sample_count, row.resets, row.changes)?;
    out.push(match row.family {
        RollupSchemaFamily::Exponential => FAMILY_EXPONENTIAL,
        RollupSchemaFamily::Custom(_) => FAMILY_CUSTOM,
        RollupSchemaFamily::MixedFamily => FAMILY_MIXED,
    });
    let mut flags = 0;
    if row.second_last.is_some() {
        flags |= FLAG_SECOND_LAST;
    }
    if row.reset_correction.is_some() {
        flags |= FLAG_RESET_CORRECTION;
    }
    out.push(flags);
    out.extend_from_slice(&row.min_scale.to_le_bytes());
    let shared = match &row.family {
        RollupSchemaFamily::Custom(bounds) => {
            put_bounds(out, bounds)?;
            Some(bounds.as_slice())
        }
        _ => None,
    };
    for sample in [Some(&row.first), Some(&row.last), row.second_last.as_ref()]
        .into_iter()
        .flatten()
    {
        out.extend_from_slice(&sample.ts_ns.to_le_bytes());
        put_histogram(out, &sample.value, shared)?;
    }
    if let Some(correction) = &row.reset_correction {
        put_histogram(out, correction, shared)?;
    }
    Ok(())
}

fn read_histogram_row(
    cursor: &mut Cursor<'_>,
    hour: usize,
) -> Result<RollupHistogramRow, RollupFormatError> {
    let (sample_count, resets, changes) = read_counts(cursor)?;
    let family = cursor.u8()?;
    let flags = cursor.u8()?;
    if flags & !(FLAG_SECOND_LAST | FLAG_RESET_CORRECTION) != 0 {
        return Err(RollupFormatError::UnknownTag {
            field: "histogram row flags",
            value: flags,
        });
    }
    let min_scale = cursor.i32()?;
    let family = match family {
        FAMILY_EXPONENTIAL => RollupSchemaFamily::Exponential,
        FAMILY_CUSTOM => {
            let bounds = read_bounds(cursor)?;
            // Before the histograms copy the bounds, so a defect here is
            // reported as the row's own.
            if !increasing(&bounds) {
                return Err(RollupFormatError::Row {
                    hour,
                    defect: RollupRowDefect::CustomBoundsNotIncreasing,
                });
            }
            RollupSchemaFamily::Custom(bounds)
        }
        FAMILY_MIXED => RollupSchemaFamily::MixedFamily,
        value => {
            return Err(RollupFormatError::UnknownTag {
                field: "schema family",
                value,
            });
        }
    };
    let shared = match &family {
        RollupSchemaFamily::Custom(bounds) => Some(bounds.as_slice()),
        _ => None,
    };
    let mut sample = || {
        Ok::<_, RollupFormatError>(RollupHistogramSample {
            ts_ns: cursor.i64()?,
            value: read_histogram(cursor, shared)?,
        })
    };
    let first = sample()?;
    let last = sample()?;
    let second_last = if flags & FLAG_SECOND_LAST != 0 {
        Some(sample()?)
    } else {
        None
    };
    let reset_correction = if flags & FLAG_RESET_CORRECTION != 0 {
        Some(read_histogram(cursor, shared)?)
    } else {
        None
    };
    Ok(RollupHistogramRow {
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
}
