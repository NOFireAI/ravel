//! Delta-temporality points in the metrics buffer and flush (ADR-5698
//! decisions 3 and 5): which `rseg` versions hold them, why a write of them is
//! refused, and the count of two values at one timestamp.

use std::collections::{BTreeSet, HashMap};

use ravel_segment::merge::histogram_sort_key;
use ravel_segment::{HistogramSample, SegmentVersion, SeriesValues, VERSION_V8, ValueKind};
use ravel_types::Sample;

/// Whether an object at `rseg` version `version` can hold a delta series.
/// Admission and the permit grant both ask here, so they cannot disagree on
/// what a version admits.
pub(crate) fn rseg_admits_delta(version: u16) -> bool {
    SegmentVersion::from_number(version).is_some_and(|v| v.admits(ValueKind::DeltaScalar))
}

/// Why a write that holds a delta-temporality point was refused (ADR-5698
/// decision 3). The two causes are separate variants because they have
/// different remedies: only the first is cured by an activation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DeltaRefusal {
    /// The process follows `sys/compat`, and the version in force there is
    /// below 8.
    #[error(
        "delta-temporality points need rseg version {needed}, which is not active: the active \
         rseg version is {active}",
        needed = VERSION_V8
    )]
    RsegNotActive { active: u16 },
    /// The process has no `sys/compat` activation policy, so it writes its
    /// built-in version and no activation reaches it.
    #[error(
        "delta-temporality points need rseg version {needed}, which is not active: this process \
         has no format activation policy and writes its built-in rseg version {writes}",
        needed = VERSION_V8
    )]
    NoActivationPolicy { writes: u16 },
}

/// How many samples of one delta series share a timestamp with an earlier
/// sample of `values` and equal none of the samples there: for each timestamp,
/// its distinct values less one. Floats compare by bit pattern and histograms
/// by their whole content, so an identical retry adds nothing.
pub(crate) fn timestamp_collisions(values: &SeriesValues) -> u64 {
    match values {
        SeriesValues::Scalar(samples) => scalar_collisions(samples),
        SeriesValues::Histogram(samples) => histogram_collisions(samples),
    }
}

fn scalar_collisions(samples: &[Sample]) -> u64 {
    if samples.windows(2).all(|w| w[0].ts_ns < w[1].ts_ns) {
        return 0;
    }
    let mut points: Vec<(i64, u64)> = samples
        .iter()
        .map(|s| (s.ts_ns, s.value.to_bits()))
        .collect();
    points.sort_unstable();
    points.dedup();
    points.windows(2).filter(|w| w[0].0 == w[1].0).count() as u64
}

fn histogram_collisions(samples: &[HistogramSample]) -> u64 {
    if samples.windows(2).all(|w| w[0].ts_ns < w[1].ts_ns) {
        return 0;
    }
    let mut at: HashMap<i64, Vec<&HistogramSample>> = HashMap::with_capacity(samples.len());
    for sample in samples {
        at.entry(sample.ts_ns).or_default().push(sample);
    }
    at.values()
        .filter(|same_ts| same_ts.len() > 1)
        .map(|same_ts| {
            let distinct: BTreeSet<_> = same_ts
                .iter()
                .map(|s| histogram_sort_key(&s.value))
                .collect();
            distinct.len() as u64 - 1
        })
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn samples(points: &[(i64, f64)]) -> SeriesValues {
        SeriesValues::Scalar(
            points
                .iter()
                .map(|&(ts_ns, value)| Sample { ts_ns, value })
                .collect(),
        )
    }

    #[test]
    fn only_versions_from_8_admit_delta() {
        assert!(!rseg_admits_delta(6));
        assert!(!rseg_admits_delta(7));
        assert!(rseg_admits_delta(8));
    }

    /// -0.0 and 0.0, and two NaN payloads, are different bits at one
    /// timestamp; the same NaN payload twice is one value.
    #[test]
    fn scalar_collisions_compare_bits() {
        let other_nan = f64::from_bits(f64::NAN.to_bits() ^ 1);
        assert_eq!(timestamp_collisions(&samples(&[(1, 0.0), (1, -0.0)])), 1);
        assert_eq!(
            timestamp_collisions(&samples(&[(1, f64::NAN), (1, other_nan)])),
            1
        );
        assert_eq!(
            timestamp_collisions(&samples(&[(1, f64::NAN), (1, f64::NAN)])),
            0
        );
    }

    proptest! {
        /// The sorted count equals the arrival-order definition: a sample
        /// counts when its timestamp was seen and its value was not seen there.
        #[test]
        fn scalar_collisions_match_the_arrival_order_definition(
            points in proptest::collection::vec((0i64..6, 0u8..4), 0..40)
        ) {
            let points: Vec<(i64, f64)> =
                points.into_iter().map(|(ts, v)| (ts, f64::from(v))).collect();
            let mut seen: Vec<(i64, f64)> = Vec::new();
            let mut want = 0u64;
            for &(ts, v) in &points {
                let at: Vec<f64> = seen.iter().filter(|s| s.0 == ts).map(|s| s.1).collect();
                want += u64::from(!at.is_empty() && !at.contains(&v));
                seen.push((ts, v));
            }
            prop_assert_eq!(timestamp_collisions(&samples(&points)), want);
        }
    }
}
