//! Before/after for ticket A1b: the old materialized merged window (a
//! per-series `HashMap<ts, Candidate>` filled from every segment run, then
//! drained and sorted) versus the new lazy k-way merge over per-segment SoA
//! runs (a min-heap keyed by ts, emitting ascending deduplicated samples
//! with no per-ts map and no final sort).
//!
//! The k-way side is `ravel_segment::merge::merge_series_runs`, the merge the
//! engine calls. The materialized side is a standalone implementation of the
//! same normative order (docs/catalog-and-mvcc.md) kept here for comparison.
//! The bench asserts they agree before timing.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::HashMap;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use ravel_segment::merge::{RunPriorities, SeriesRun, Temporality, YieldBudget, merge_series_runs};
use ravel_types::Sample;

#[derive(Clone, Copy)]
struct Candidate {
    value: f64,
    priority: (i64, u64, u64, u32),
}

fn is_greater(a: &Candidate, b: &Candidate) -> bool {
    (a.priority, a.value.to_bits()) > (b.priority, b.value.to_bits())
}

/// OLD: materialize a per-ts map for each series, then drain and sort.
fn merge_materialized(series: &[Vec<SeriesRun>]) -> Vec<Vec<(i64, f64)>> {
    let mut out = Vec::with_capacity(series.len());
    for runs in series {
        let mut map: HashMap<i64, Candidate> = HashMap::new();
        for run in runs {
            for (idx, (&ts, &value)) in run.timestamps.iter().zip(&run.values).enumerate() {
                let candidate = Candidate {
                    value,
                    priority: run.priorities.at(idx).expect("run-wide priority"),
                };
                map.entry(ts)
                    .and_modify(|existing| {
                        if is_greater(&candidate, existing) {
                            *existing = candidate;
                        }
                    })
                    .or_insert(candidate);
            }
        }
        let mut samples: Vec<(i64, f64)> = map.into_iter().map(|(ts, c)| (ts, c.value)).collect();
        samples.sort_by_key(|s| s.0);
        out.push(samples);
    }
    out
}

/// NEW: lazy k-way merge over the already-sorted runs, no per-ts map, no
/// final sort.
fn merge_kway(series: &[Vec<SeriesRun>]) -> Vec<Vec<Sample>> {
    let mut budget = YieldBudget {
        yielded: 0,
        max: usize::MAX,
    };
    series
        .iter()
        .map(|runs| {
            let mut samples = Vec::new();
            merge_series_runs(runs, &mut budget, &mut samples).expect("merge");
            samples
        })
        .collect()
}

const SERIES: usize = 500;
const SEGMENTS: usize = 4;
const SAMPLES_PER_RUN: usize = 60;

/// `SEGMENTS` runs per series over the *same* `SAMPLES_PER_RUN` timestamps,
/// so every timestamp has `SEGMENTS` cross-segment duplicates to resolve:
/// the dedup path (the part A1b rewrote) does real work.
fn build() -> Vec<Vec<SeriesRun>> {
    let mut series = Vec::with_capacity(SERIES);
    for s in 0..SERIES {
        let mut runs = Vec::with_capacity(SEGMENTS);
        for seg in 0..SEGMENTS {
            let timestamps: Vec<i64> = (0..SAMPLES_PER_RUN)
                .map(|j| 1_000_000_000 * j as i64)
                .collect();
            let values: Vec<f64> = (0..SAMPLES_PER_RUN)
                .map(|j| (s as f64) + (seg as f64) * 0.25 + (j as f64) * 0.5)
                .collect();
            runs.push(SeriesRun {
                timestamps,
                values,
                // Distinct created_unix_ns per segment: a real winner each ts.
                priorities: RunPriorities::RunWide((seg as i64, 1, 1)),
                temporality: Temporality::Cumulative,
            });
        }
        series.push(runs);
    }
    series
}

fn bench_merge(c: &mut Criterion) {
    let series = build();
    let deduped: usize = SERIES * SAMPLES_PER_RUN;

    // Correctness guard: both algorithms must agree exactly before timing.
    let a = merge_materialized(&series);
    let b = merge_kway(&series);
    assert_eq!(a.len(), b.len());
    for (x, y) in a.iter().zip(&b) {
        assert_eq!(x.len(), y.len());
        for ((ts, value), merged) in x.iter().zip(y) {
            assert_eq!(*ts, merged.ts_ns);
            assert_eq!(value.to_bits(), merged.value.to_bits());
        }
    }

    let mut group = c.benchmark_group("merge_kway_vs_materialized");
    group.throughput(Throughput::Elements(deduped as u64));
    group.sample_size(50);

    group.bench_function("materialized_window", |bencher| {
        bencher.iter(|| {
            let out = merge_materialized(&series);
            let n: usize = out.iter().map(Vec::len).sum();
            assert_eq!(n, deduped);
        });
    });

    group.bench_function("kway_merge", |bencher| {
        bencher.iter(|| {
            let out = merge_kway(&series);
            let n: usize = out.iter().map(Vec::len).sum();
            assert_eq!(n, deduped);
        });
    });

    group.finish();
}

criterion_group!(benches, bench_merge);
criterion_main!(benches);
