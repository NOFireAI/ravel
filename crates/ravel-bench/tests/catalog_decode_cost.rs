//! Tests of the `catalog_decode_cost` bench (issue #4861): a tiny shape end to
//! end, the report check, the control case's charge and the verdict rule.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use ravel_bench::catalog_decode_cost::{
    AllocProbe, CASE_FIGURES, CASES, CaseKind, Expected, Fixture, MIN_REPETITIONS, PartSize,
    RunConfig, SPLIT_FIGURES, VERDICT_FIGURES, Verdict, VerdictTimes, build_fixture, check_report,
    locate_provenance, measure, measure_case, report_json, verdict,
};
use ravel_segment::SampleProvenance;
use stats_alloc::{INSTRUMENTED_SYSTEM, StatsAlloc};

#[global_allocator]
static GLOBAL: &StatsAlloc<std::alloc::System> = &INSTRUMENTED_SYSTEM;

const PROBE: AllocProbe = AllocProbe {
    allocator: "system",
    allocated_bytes: Some(|| GLOBAL.stats().bytes_allocated as u64),
};

/// 80 series by 12 flushes of 11 scrapes, 10,560 samples.
fn tiny() -> RunConfig {
    RunConfig {
        series: 80,
        samples: 10_560,
        ..RunConfig::default()
    }
}

async fn fixture() -> Fixture {
    build_fixture(&tiny()).await.expect("fixture")
}

fn rendered(fixture: &Fixture) -> String {
    let report = measure(fixture, PROBE).expect("measure");
    serde_json::to_string_pretty(&report_json(&report)).expect("render")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catalog_decode_cost_smoke() {
    let fixture = fixture().await;
    assert_eq!((fixture.full.samples, fixture.full.series), (10_560, 80));
    assert_eq!(
        (fixture.quarter.samples, fixture.quarter.series),
        (2_640, 80)
    );
    assert_eq!(fixture.config.flushes(PartSize::Full), 12);
    assert_eq!(fixture.config.repetitions, MIN_REPETITIONS);

    let report = measure(&fixture, PROBE).expect("measure");
    // 80 series split by the history shares: 24 counters, one classic
    // histogram of ten series, 8 native, 4 build-info, 34 gauges.
    let matched: Vec<u64> = report.cases.iter().map(|c| c.matched_series).collect();
    assert_eq!(matched, [0, 1, 34, 1, 0, 1, 1, 1, 1]);
    for case in &report.cases {
        // The decode allocates at least the records it charges.
        assert!(case.cost.allocated_bytes.expect("counted") > case.peak_charge_bytes);
        assert!(case.cost.min_ns > 0 && case.cost.min_ns <= case.cost.median_ns);
        assert_eq!(
            case.cost.minor_faults.is_some(),
            cfg!(target_os = "linux"),
            "the /proc/self/stat figures are null only off Linux"
        );
    }
    let text = serde_json::to_string_pretty(&report_json(&report)).expect("render");
    let expected = Expected::of(&tiny()).expect("expected");
    check_report(&text, &expected).expect("the report passes its check");
}

/// The split times the same columns the reader decodes: rebuilt into records,
/// they are the provenance the reader returns for every series.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_located_columns_hold_the_provenance_the_reader_returns() {
    let fixture = fixture().await;
    let part = &fixture.full;
    let meta = part.inflate_series_meta().expect("inflate");
    let blocks = locate_provenance(&meta).expect("locate");
    assert_eq!(blocks.flagged_samples, 10_560);
    let [created, epoch, seq, index] = blocks.decode(&meta).expect("columns");
    let located: Vec<SampleProvenance> = (0..blocks.flagged_samples)
        .map(|i| SampleProvenance {
            created_unix_ns: part.base_created_unix_ns() + created[i],
            writer_epoch: epoch[i] as u64,
            writer_seq: seq[i] as u64,
            in_page_index: index[i] as u32,
        })
        .collect();
    let read: Vec<SampleProvenance> = part
        .decode_all()
        .expect("decode")
        .into_iter()
        .flat_map(|e| e.per_sample_provenance)
        .flatten()
        .flatten()
        .collect();
    assert_eq!(located, read);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_or_doubled_figure_fails_the_check() {
    let text = rendered(&fixture().await);
    let expected = Expected::of(&tiny()).expect("expected");
    check_report(&text, &expected).expect("the unedited report passes");

    let fails = |edited: &str, figure: &str| {
        assert_ne!(edited, text, "{figure}: the edit changed nothing");
        let failures = check_report(edited, &expected).expect_err(figure);
        assert!(
            failures
                .iter()
                .any(|f| f.starts_with(&format!("{figure}: emitted"))),
            "{figure}: {failures:?}"
        );
    };
    let figures = CASE_FIGURES
        .iter()
        .chain(&SPLIT_FIGURES)
        .chain(&VERDICT_FIGURES)
        .chain(&["verdict"]);
    for figure in figures {
        let key = format!("\"{figure}\":");
        fails(&text.replacen(&key, "\"renamed\":", 1), figure);
        fails(&text.replacen(&key, &format!("{key} 0, {key}"), 1), figure);
    }

    // One case's count or charge out of band.
    let doc: serde_json::Value = serde_json::from_str(&text).expect("json");
    for (i, (size, kind)) in CASES.iter().enumerate() {
        for figure in [
            "samples",
            "flagged_samples",
            "series",
            "matched_series",
            "peak_charge_bytes",
            "peak_charge_per_sample_bytes",
        ] {
            let mut edited = doc.clone();
            let value = edited["cases"][i][figure].as_f64().expect("number");
            edited["cases"][i][figure] = serde_json::json!(value + 96.0);
            let failures =
                check_report(&edited.to_string(), &expected).expect_err("out of band figure");
            assert_eq!(failures.len(), 1, "{figure}: {failures:?}");
            assert!(
                failures[0].starts_with(&format!("{} {}: ", size.name(), kind.name())),
                "{failures:?}"
            );
        }
    }

    // A verdict the case medians do not give.
    let mut edited = doc.clone();
    edited["verdict"] = serde_json::json!("unstated");
    let failures = check_report(&edited.to_string(), &expected).expect_err("wrong verdict");
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert!(failures[0].starts_with("verdict is "), "{failures:?}");
}

/// Each case charges a 32 B record for each of the 132 samples of each series
/// it matches, and the listing, with the one-series selector, charges none.
///
/// FLIPS: `CaseKind::decodes_provenance` returning `true` for the listing case
/// charges it the one-series case's 4,224 B.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_case_charges_the_records_of_the_series_it_matches() {
    let fixture = fixture().await;
    let charge = |kind| {
        measure_case(&fixture, PartSize::Full, kind, PROBE)
            .expect("case")
            .peak_charge_bytes
    };
    assert_eq!(charge(CaseKind::AbsentValue), 0);
    assert_eq!(charge(CaseKind::OneSeries), 132 * 32);
    assert_eq!(charge(CaseKind::WholeMetric), 34 * 132 * 32);
    assert_eq!(charge(CaseKind::ListingOneSeries), 0);
    assert_eq!(charge(CaseKind::Mixed), 10_560 * 32);
    assert_eq!(charge(CaseKind::RegexOnly), 10_560 * 32);
}

/// FLIPS: a `verdict` that leaves out the quarter part returns `Holds` for the
/// four quarter times below that must give `Partly`.
#[test]
fn the_verdict_follows_the_stated_rule() {
    let of = |absent, one_series, listing, quarter_one_series| {
        verdict(&VerdictTimes {
            absent,
            one_series,
            listing,
            quarter_one_series,
        })
    };
    use Verdict::{Fails, Holds, Partly};
    assert_eq!(of(1_000, 1_000, 100, 250), Holds);
    assert_eq!(of(1_000, 1_000, 300, 250), Partly);
    assert_eq!(of(1_000, 1_000, 600, 250), Fails);

    // b at least 5 times d.
    assert_eq!(of(1_000, 1_000, 200, 250), Holds);
    assert_eq!(of(1_000, 1_000, 201, 250), Partly);
    // a and b less than 15 percent of b apart, on either side.
    assert_eq!(of(851, 1_000, 100, 250), Holds);
    assert_eq!(of(850, 1_000, 100, 250), Partly);
    assert_eq!(of(1_149, 1_000, 100, 250), Holds);
    assert_eq!(of(1_150, 1_000, 100, 250), Partly);
    // The quarter part between 0.15 and 0.40 of b, both ends included.
    assert_eq!(of(1_000, 1_000, 100, 150), Holds);
    assert_eq!(of(1_000, 1_000, 100, 149), Partly);
    assert_eq!(of(1_000, 1_000, 100, 400), Holds);
    assert_eq!(of(1_000, 1_000, 100, 401), Partly);
    assert_eq!(of(1_000, 1_000, 100, 1_000), Partly);
    assert_eq!(of(1_000, 1_000, 100, 10), Partly);
    // d more than half of b.
    assert_eq!(of(1_000, 1_000, 500, 250), Partly);
    assert_eq!(of(1_000, 1_000, 501, 250), Fails);
}
