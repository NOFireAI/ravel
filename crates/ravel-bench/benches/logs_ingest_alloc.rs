//! Allocator share of the logs ingest path's CPU (issue #5195): one
//! `logs_ingest_cpu` repetition per decode arm under the pprof lane, and the
//! share of CPU samples classified as allocator code, by the inline-chain rule
//! (primary) and the leaf rule. See benchmarks/logs-ingest-cpu/allocator.md
//! for how to run it and what the shares do and do not mean.
//!
//! Each arm (the row path, then `--logs-direct-decode`) builds its fixture,
//! runs one unprofiled repetition, then one profiled repetition whose timed
//! window a `WindowProbe` brackets with a `ProfileSession` at `--sample-hz`.
//! Prints a text table to stderr and one JSON object to stdout. Exits 2 on bad
//! arguments or a build without the `profiling` feature, and 1 when any
//! evaluated check fails or the harness returns an error. An arm's allocator
//! share band is evaluated only when the arm is readable.
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "common/logs_ingest_cpu.rs"]
#[allow(dead_code)]
pub mod logs_ingest_cpu;

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use logs_ingest_cpu::{
    Fixture, FixtureBuilds, FixtureConfig, RequestShape, RunConfig, RunReport, WindowProbe, checks,
    host_cpu_model, loadavg, now_ns, run,
};
use ravel_bench::profiling::{
    FramePointerCheck, LeafShare, MAX_UNATTRIBUTED_SHARE, ProfileSession, frame_is_allocator,
    frame_pointer_build_check,
};
use serde_json::{Value, json};

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const USAGE: &str = "logs_ingest_alloc [--shape cluster|grouped] [--lines N] [--seed N] \
[--arms row,direct] [--sample-hz N] [--samples-band LO,HI] [--alloc-share-band LO,HI] \
[--direct-samples-band LO,HI] [--direct-alloc-share-band LO,HI] [--samples-ratio-band LO,HI] \
[--allow-unverified-frame-pointers]";

/// The default sampling rate. The ingest lane keeps 997 Hz (`SAMPLE_HZ` in
/// ravel_bench::profiling); at 49 Hz the profiler kept 0.88 to 0.92 of the
/// samples it expected (issue #5337, comments 7885251208 and 7905858966).
pub const DEFAULT_SAMPLE_HZ: u32 = 49;

/// The rate the default samples bands are stated for.
pub const BAND_SAMPLE_HZ: u32 = 997;

/// The line count the default samples bands are stated for.
pub const BAND_LINES: usize = 2_000_000;

/// Pre-registered on issue #5195, comments 7728413577 and 7856754426, for the
/// cluster shape at 2,000,000 lines and 997 Hz. The row allocator share band
/// and both samples bands keep that source.
pub const ROW_SAMPLES_BAND: (f64, f64) = (25_000.0, 50_000.0);
pub const ROW_ALLOC_SHARE_BAND: (f64, f64) = (0.05, 0.30);
pub const DIRECT_SAMPLES_BAND: (f64, f64) = (15_000.0, 50_000.0);
/// Floor lowered from 0.03 to 0.015 by issue #5337, comment 7909631427. Seven
/// T9 direct readings were 0.0208 to 0.0385, and at 49 Hz an arm keeps about
/// 1,200 samples, where a share of 0.025 has a binomial standard deviation of
/// about 0.0045, so a 0.03 floor fails runs on sampling noise.
pub const DIRECT_ALLOC_SHARE_BAND: (f64, f64) = (0.015, 0.30);

/// Samples over expected samples, both arms, at 997 Hz, pre-registered on
/// issue #5195 (comments 7856754426 and 7858149854).
pub const SAMPLES_RATIO_BAND_997: (f64, f64) = (0.10, 0.35);
/// Samples over expected at 199 Hz, both arms: a measured loss band, decided
/// on issue #5337, comment 7966960584. Measured 0.6372 to 0.7094, from
/// benchmarks/profiling/lanes-stage0.md (runs sw-199-1 and sw-199-2),
/// benchmarks/logs-ingest-cpu/allocator.md ("Rerun, 2026-12-19") and
/// benchmarks/profiling/rerun-two-hosts-ravel-fleet-amd64-3.md. The upper
/// edge is [`MIN_READABLE_SAMPLES_RATIO`], so a ratio above the readable floor
/// fails this band and is seen.
pub const SAMPLES_RATIO_BAND_199: (f64, f64) = (0.55, 0.80);
/// Samples over expected at 49 Hz, both arms: 0.8785 to 0.9166 in eight arm
/// runs on two hosts (issue #5337, comment 7905858966, task T9) and 0.88 to
/// 0.92 in the T2 sweep (comment 7885251208). The band is the maintainer's
/// decision on that issue (comment 7909631427).
pub const SAMPLES_RATIO_BAND_49: (f64, f64) = (0.80, 1.05);

/// The lowest samples over expected at which an arm's allocator share is read
/// (issue #5195, comment 7858149854), whatever ratio band the run passed.
pub const MIN_READABLE_SAMPLES_RATIO: f64 = 0.80;

/// The pre-registered samples ratio band at `hz`; `None` at a rate with no
/// registered band, where `--samples-ratio-band` is required.
pub fn default_samples_ratio_band(hz: u32) -> Option<(f64, f64)> {
    match hz {
        997 => Some(SAMPLES_RATIO_BAND_997),
        49 => Some(SAMPLES_RATIO_BAND_49),
        199 => Some(SAMPLES_RATIO_BAND_199),
        _ => None,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Arm {
    Row,
    Direct,
}

impl Arm {
    pub fn name(self) -> &'static str {
        match self {
            Arm::Row => "row",
            Arm::Direct => "direct",
        }
    }

    fn parse(s: &str) -> Option<Self> {
        match s.trim() {
            "row" => Some(Arm::Row),
            "direct" => Some(Arm::Direct),
            _ => None,
        }
    }
}

/// One arm's two bands, and whether each was given on the command line.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ArmBands {
    pub samples: (f64, f64),
    pub samples_given: bool,
    pub alloc_share: (f64, f64),
    pub alloc_share_given: bool,
}

impl ArmBands {
    fn defaults(arm: Arm) -> Self {
        let (samples, alloc_share) = match arm {
            Arm::Row => (ROW_SAMPLES_BAND, ROW_ALLOC_SHARE_BAND),
            Arm::Direct => (DIRECT_SAMPLES_BAND, DIRECT_ALLOC_SHARE_BAND),
        };
        ArmBands {
            samples,
            samples_given: false,
            alloc_share,
            alloc_share_given: false,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Args {
    pub shape: RequestShape,
    pub lines: usize,
    pub seed: u64,
    pub arms: Vec<Arm>,
    pub sample_hz: u32,
    pub samples_ratio_band: (f64, f64),
    pub samples_ratio_band_given: bool,
    pub row: ArmBands,
    pub direct: ArmBands,
    /// Lets an arm be read on a build whose frame-pointer check was not
    /// evaluated. A refused build stays unreadable.
    pub allow_unverified_frame_pointers: bool,
}

impl Args {
    pub fn bands(&self, arm: Arm) -> ArmBands {
        match arm {
            Arm::Row => self.row,
            Arm::Direct => self.direct,
        }
    }
}

/// A default samples band scaled to `lines` and `hz`; the band is stated for
/// [`BAND_LINES`] at [`BAND_SAMPLE_HZ`], and both scale it linearly.
pub fn scaled_samples_band((lo, hi): (f64, f64), lines: usize, hz: u32) -> (f64, f64) {
    let k = lines as f64 / BAND_LINES as f64 * hz as f64 / BAND_SAMPLE_HZ as f64;
    (lo * k, hi * k)
}

fn parse<T: std::str::FromStr>(s: &str) -> Result<T, String> {
    s.trim()
        .parse::<T>()
        .map_err(|_| format!("cannot parse {s:?}"))
}

fn parse_band(name: &str, v: &str) -> Result<(f64, f64), String> {
    let (lo, hi) = v
        .split_once(',')
        .ok_or_else(|| format!("{name} {v} is not LO,HI"))?;
    let (lo, hi): (f64, f64) = (parse(lo)?, parse(hi)?);
    if lo > hi {
        return Err(format!("{name} {v} has LO above HI"));
    }
    Ok((lo, hi))
}

/// Parses the arguments after the program name. A samples band not given is
/// the default scaled by `--lines` and `--sample-hz`; a given band is used as
/// given. A samples ratio band not given is the one registered for the rate,
/// and a rate with none registered needs `--samples-ratio-band`.
pub fn parse_args<I: IntoIterator<Item = String>>(argv: I) -> Result<Args, String> {
    let mut args = Args {
        shape: RequestShape::Cluster,
        lines: BAND_LINES,
        seed: 0x4956,
        arms: vec![Arm::Row, Arm::Direct],
        sample_hz: DEFAULT_SAMPLE_HZ,
        samples_ratio_band: SAMPLES_RATIO_BAND_49,
        samples_ratio_band_given: false,
        row: ArmBands::defaults(Arm::Row),
        direct: ArmBands::defaults(Arm::Direct),
        allow_unverified_frame_pointers: false,
    };
    let mut it = argv.into_iter();
    while let Some(arg) = it.next() {
        let mut value = |name: &str| it.next().ok_or_else(|| format!("{name} needs a value"));
        match arg.as_str() {
            // cargo bench passes --bench to every harness = false target.
            "--bench" => {}
            "--shape" => {
                let v = value("--shape")?;
                args.shape = RequestShape::parse(&v).ok_or_else(|| format!("unknown shape {v}"))?;
            }
            "--lines" => args.lines = parse(&value("--lines")?)?,
            "--seed" => args.seed = parse(&value("--seed")?)?,
            "--sample-hz" => args.sample_hz = parse(&value("--sample-hz")?)?,
            "--arms" => {
                let v = value("--arms")?;
                let mut arms = Vec::new();
                for part in v.split(',') {
                    let arm = Arm::parse(part).ok_or_else(|| format!("unknown arm {part}"))?;
                    if arms.contains(&arm) {
                        return Err(format!("--arms names {} twice", arm.name()));
                    }
                    arms.push(arm);
                }
                // The row arm runs first whatever the order given.
                arms.sort_by_key(|a| *a == Arm::Direct);
                args.arms = arms;
            }
            "--samples-band" => {
                args.row.samples = parse_band("--samples-band", &value("--samples-band")?)?;
                args.row.samples_given = true;
            }
            "--alloc-share-band" => {
                args.row.alloc_share =
                    parse_band("--alloc-share-band", &value("--alloc-share-band")?)?;
                args.row.alloc_share_given = true;
            }
            "--direct-samples-band" => {
                args.direct.samples =
                    parse_band("--direct-samples-band", &value("--direct-samples-band")?)?;
                args.direct.samples_given = true;
            }
            "--direct-alloc-share-band" => {
                args.direct.alloc_share = parse_band(
                    "--direct-alloc-share-band",
                    &value("--direct-alloc-share-band")?,
                )?;
                args.direct.alloc_share_given = true;
            }
            "--samples-ratio-band" => {
                args.samples_ratio_band =
                    parse_band("--samples-ratio-band", &value("--samples-ratio-band")?)?;
                args.samples_ratio_band_given = true;
            }
            "--allow-unverified-frame-pointers" => args.allow_unverified_frame_pointers = true,
            "--help" | "-h" => return Err(USAGE.to_string()),
            other => return Err(format!("unknown argument {other}\n{USAGE}")),
        }
    }
    if args.lines == 0 {
        return Err("--lines must be non-zero".to_string());
    }
    if args.arms.is_empty() {
        return Err("--arms names no arm".to_string());
    }
    if args.sample_hz == 0 || i32::try_from(args.sample_hz).is_err() {
        return Err(format!(
            "--sample-hz {} is outside 1 to {}",
            args.sample_hz,
            i32::MAX
        ));
    }
    if !args.samples_ratio_band_given {
        args.samples_ratio_band = default_samples_ratio_band(args.sample_hz).ok_or_else(|| {
            format!(
                "--sample-hz {} has no pre-registered samples ratio band; pass \
                 --samples-ratio-band LO,HI",
                args.sample_hz
            )
        })?;
    }
    for bands in [&mut args.row, &mut args.direct] {
        if !bands.samples_given {
            bands.samples = scaled_samples_band(bands.samples, args.lines, args.sample_hz);
        }
    }
    Ok(args)
}

/// One arm's figures, from its profile and its two repetitions.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ArmFigures {
    pub sample_hz: u32,
    pub samples: u64,
    /// `sample_hz` times the profiled repetition's process CPU seconds.
    pub expected_samples: f64,
    /// `samples / expected_samples`.
    pub samples_ratio: f64,
    /// Wall seconds the sampler ran for, from just after it started to just
    /// before it stopped.
    pub wall_s: f64,
    /// `samples / wall_s`.
    pub samples_per_wall_s: f64,
    pub unattributed_share: f64,
    /// Allocator share by the inline-chain rule ([`LeafShare::frame_share`]).
    pub alloc_share: f64,
    /// Allocator share by the leaf rule ([`LeafShare::share`]).
    pub leaf_alloc_share: f64,
    pub unprofiled_cpu_us_per_line: f64,
    pub profiled_cpu_us_per_line: f64,
    /// `alloc_share` times the unprofiled repetition's CPU per line.
    pub alloc_us_per_line: f64,
}

fn ratio_or_zero(num: f64, den: f64) -> f64 {
    if den > 0.0 { num / den } else { 0.0 }
}

/// The figures for one arm. `*_cpu_us_per_line` are the repetitions'
/// process CPU per line; `profiled_cpu_ns` is the profiled window's process
/// CPU and `wall_ns` the sampler's wall time.
pub fn arm_figures(
    leaf: LeafShare,
    sample_hz: u32,
    profiled_cpu_ns: u64,
    wall_ns: u64,
    profiled_cpu_us_per_line: f64,
    unprofiled_cpu_us_per_line: f64,
) -> ArmFigures {
    let expected_samples = sample_hz as f64 * profiled_cpu_ns as f64 / 1e9;
    let wall_s = wall_ns as f64 / 1e9;
    ArmFigures {
        sample_hz,
        samples: leaf.total,
        expected_samples,
        samples_ratio: ratio_or_zero(leaf.total as f64, expected_samples),
        wall_s,
        samples_per_wall_s: ratio_or_zero(leaf.total as f64, wall_s),
        unattributed_share: leaf.unattributed_share(),
        alloc_share: leaf.frame_share(),
        leaf_alloc_share: leaf.share(),
        unprofiled_cpu_us_per_line,
        profiled_cpu_us_per_line,
        alloc_us_per_line: leaf.frame_share() * unprofiled_cpu_us_per_line,
    }
}

/// A check's result. A check that is not evaluated counts neither as a pass
/// nor as a failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckResult {
    Pass,
    Fail,
    NotEvaluated,
}

impl CheckResult {
    pub fn from_ok(ok: bool) -> Self {
        if ok {
            CheckResult::Pass
        } else {
            CheckResult::Fail
        }
    }

    /// The `result` value in the JSON report.
    pub fn json_name(self) -> &'static str {
        match self {
            CheckResult::Pass => "pass",
            CheckResult::Fail => "fail",
            CheckResult::NotEvaluated => "not_evaluated",
        }
    }

    /// The result column of the text table.
    pub fn text_name(self) -> &'static str {
        match self {
            CheckResult::Pass => "pass",
            CheckResult::Fail => "FAIL",
            CheckResult::NotEvaluated => "not evaluated",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct AllocCheck {
    pub name: String,
    pub result: CheckResult,
    pub detail: String,
}

impl AllocCheck {
    pub fn passed(&self) -> bool {
        self.result == CheckResult::Pass
    }

    pub fn failed(&self) -> bool {
        self.result == CheckResult::Fail
    }
}

fn inside((lo, hi): (f64, f64), v: f64) -> bool {
    v >= lo && v <= hi
}

/// One arm's checks: samples, samples ratio and allocator share inside their
/// bands, the unattributed share at most [`MAX_UNATTRIBUTED_SHARE`], and no
/// harness check of either repetition failed. `profiled_failed` and
/// `unprofiled_failed` name the harness checks that ran and failed.
pub fn arm_checks(
    arm: Arm,
    f: &ArmFigures,
    bands: &ArmBands,
    ratio_band: (f64, f64),
    profiled_failed: &[&str],
    unprofiled_failed: &[&str],
) -> Vec<AllocCheck> {
    let a = arm.name();
    let (slo, shi) = bands.samples;
    let (rlo, rhi) = ratio_band;
    let (alo, ahi) = bands.alloc_share;
    vec![
        AllocCheck {
            name: format!("{a}_samples_in_band"),
            result: CheckResult::from_ok(inside(bands.samples, f.samples as f64)),
            detail: format!("{} samples, band [{slo:.0}, {shi:.0}]", f.samples),
        },
        AllocCheck {
            name: format!("{a}_samples_ratio_in_band"),
            result: CheckResult::from_ok(inside(ratio_band, f.samples_ratio)),
            detail: format!(
                "{:.3} samples over expected, band [{rlo}, {rhi}]",
                f.samples_ratio
            ),
        },
        AllocCheck {
            name: format!("{a}_unattributed_share_max"),
            result: CheckResult::from_ok(f.unattributed_share <= MAX_UNATTRIBUTED_SHARE),
            detail: format!(
                "{:.4} unattributed, max {MAX_UNATTRIBUTED_SHARE}",
                f.unattributed_share
            ),
        },
        AllocCheck {
            name: format!("{a}_alloc_share_in_band"),
            result: CheckResult::from_ok(inside(bands.alloc_share, f.alloc_share)),
            detail: format!(
                "{:.4} allocator share (inline-chain rule), band [{alo}, {ahi}]",
                f.alloc_share
            ),
        },
        AllocCheck {
            name: format!("{a}_profiled_harness_checks"),
            result: CheckResult::from_ok(profiled_failed.is_empty()),
            detail: if profiled_failed.is_empty() {
                "every evaluated check passed".to_string()
            } else {
                format!("failed: {}", profiled_failed.join(" "))
            },
        },
        AllocCheck {
            name: format!("{a}_unprofiled_harness_checks"),
            result: CheckResult::from_ok(unprofiled_failed.is_empty()),
            detail: if unprofiled_failed.is_empty() {
                "every evaluated check passed".to_string()
            } else {
                format!("failed: {}", unprofiled_failed.join(" "))
            },
        },
    ]
}

/// Whether a check is an allocator share band check, the one check whose
/// result is read from the profile and so is evaluated only on a readable
/// arm ([`ArmOutput::report_checks`]).
pub fn is_alloc_share_check(name: &str) -> bool {
    name.ends_with("_alloc_share_in_band")
}

/// Whether a check bears on whether the profile is a measurement at all:
/// every check except the allocator share bands.
pub fn is_validity_check(name: &str) -> bool {
    !is_alloc_share_check(name)
}

/// The name of the build check that verifies the frame-pointer build.
pub const FRAME_POINTERS_CHECK: &str = "frame_pointers";

/// The validity checks among `checks` that block reading, as reasons. A
/// failed check is listed by name. A frame-pointer check that was not
/// evaluated is listed as `frame_pointers not evaluated` unless
/// `allow_unverified_frame_pointers` is set; no other check is exempted, and
/// a refused build (a failed check) is never exempted.
pub fn failed_validity_checks(
    checks: &[AllocCheck],
    allow_unverified_frame_pointers: bool,
) -> Vec<String> {
    checks
        .iter()
        .filter(|c| is_validity_check(&c.name) && !c.passed())
        .filter_map(|c| {
            if c.name == FRAME_POINTERS_CHECK && c.result == CheckResult::NotEvaluated {
                (!allow_unverified_frame_pointers).then(|| format!("{} not evaluated", c.name))
            } else {
                Some(c.name.clone())
            }
        })
        .collect()
}

/// Whether the build's frame-pointer check was not evaluated.
pub fn frame_pointers_not_evaluated(build: &[AllocCheck]) -> bool {
    build
        .iter()
        .any(|c| c.name == FRAME_POINTERS_CHECK && c.result == CheckResult::NotEvaluated)
}

/// Whether the build's frame-pointer check verified the executable.
pub fn frame_pointers_verified(build: &[AllocCheck]) -> bool {
    build
        .iter()
        .any(|c| c.name == FRAME_POINTERS_CHECK && c.passed())
}

/// The pre-registered direction, the direct arm allocating a smaller share of
/// its CPU than the row arm, or why it was not evaluated.
#[derive(Clone, Debug, PartialEq)]
pub enum Direction {
    /// Both arms ran and are readable ([`ArmOutput::readable`]): whether the
    /// direct arm's inline-chain share is below the row arm's.
    Evaluated(bool),
    /// The checks that block reading, the samples over expected below
    /// [`MIN_READABLE_SAMPLES_RATIO`], or the arm that did not run.
    NotEvaluated(Vec<String>),
}

/// The direction, evaluated only when both arms are readable
/// ([`ArmOutput::readable`], which includes every validity check of the
/// build). Reported, not checked.
pub fn direction(
    build: &[AllocCheck],
    arms: &[ArmOutput],
    allow_unverified_frame_pointers: bool,
) -> Direction {
    let mut failing = failed_validity_checks(build, allow_unverified_frame_pointers);
    let mut figures = Vec::new();
    for arm in [Arm::Row, Arm::Direct] {
        match arms.iter().find(|o| o.arm == arm) {
            Some(o) => {
                failing.extend(o.arm_unreadable_reasons());
                if let Some(f) = o.figures {
                    figures.push(f);
                }
            }
            None => failing.push(format!("{} arm not run", arm.name())),
        }
    }
    match (failing.is_empty(), figures.as_slice()) {
        (true, [row, direct]) => Direction::Evaluated(direct.alloc_share < row.alloc_share),
        _ => Direction::NotEvaluated(failing),
    }
}

/// The process-wide checks: the `profiling` feature and the frame-pointer
/// build check.
pub fn build_checks(feature_on: bool, fp: &FramePointerCheck) -> Vec<AllocCheck> {
    let fp_check = match fp {
        FramePointerCheck::Verified { count, exe } => AllocCheck {
            name: "frame_pointers".to_string(),
            result: CheckResult::Pass,
            detail: format!("{count} prologues in {exe}"),
        },
        FramePointerCheck::Unverifiable(msg) => AllocCheck {
            name: "frame_pointers".to_string(),
            result: CheckResult::NotEvaluated,
            detail: format!("not evaluated: {msg}"),
        },
        FramePointerCheck::Refused(msg) => AllocCheck {
            name: "frame_pointers".to_string(),
            result: CheckResult::Fail,
            detail: msg.clone(),
        },
    };
    vec![
        AllocCheck {
            name: "profiling_feature".to_string(),
            result: CheckResult::from_ok(feature_on),
            detail: if feature_on {
                "on".to_string()
            } else {
                "off: build with `cargo profile-build` (--features profiling)".to_string()
            },
        },
        fp_check,
    ]
}

pub fn check_json(c: &AllocCheck) -> Value {
    json!({"name": c.name, "result": c.result.json_name(), "detail": c.detail})
}

/// One arm's figures as JSON. `alloc_us_per_line` is null unless the arm is
/// `readable` ([`ArmOutput::readable`]).
pub fn figures_json(f: &ArmFigures, readable: bool) -> Value {
    json!({
        "sample_hz": f.sample_hz,
        "samples": f.samples,
        "expected_samples": f.expected_samples,
        "samples_ratio": f.samples_ratio,
        "wall_s": f.wall_s,
        "samples_per_wall_s": f.samples_per_wall_s,
        "unattributed_share": f.unattributed_share,
        "alloc_share": f.alloc_share,
        "leaf_alloc_share": f.leaf_alloc_share,
        "unprofiled_cpu_us_per_line": f.unprofiled_cpu_us_per_line,
        "profiled_cpu_us_per_line": f.profiled_cpu_us_per_line,
        "alloc_us_per_line": if readable { json!(f.alloc_us_per_line) } else { Value::Null },
    })
}

pub fn bands_json(b: &ArmBands, ratio_band: (f64, f64)) -> Value {
    json!({
        "samples": [b.samples.0, b.samples.1],
        "samples_given": b.samples_given,
        "samples_ratio": [ratio_band.0, ratio_band.1],
        "alloc_share": [b.alloc_share.0, b.alloc_share.1],
        "alloc_share_given": b.alloc_share_given,
    })
}

/// One arm's figures as text. The allocator µs per line row is printed only
/// when `unreadable` ([`ArmOutput::unreadable_reasons`]) is empty; otherwise
/// the reasons are printed in its place.
pub fn figures_table(
    arm: Arm,
    f: &ArmFigures,
    b: &ArmBands,
    ratio_band: (f64, f64),
    unreadable: &[String],
) -> String {
    let mut out = format!(
        "arm {}\n  sample rate Hz             {:>12}\n  \
         samples                    {:>12}   band [{:.0}, {:.0}]\n  \
         expected samples           {:>12.0}   ({} x profiled process CPU s)\n  \
         samples / expected         {:>12.3}   band [{}, {}]\n  \
         profiled wall s            {:>12.3}\n  \
         samples / wall s           {:>12.1}\n  \
         unattributed share         {:>12.4}   max {}\n  \
         allocator share            {:>12.4}   band [{}, {}] (inline-chain rule)\n  \
         allocator share, leaf      {:>12.4}   (leaf rule, same samples)\n  \
         unprofiled CPU us/line     {:>12.3}\n  \
         profiled CPU us/line       {:>12.3}\n",
        arm.name(),
        f.sample_hz,
        f.samples,
        b.samples.0,
        b.samples.1,
        f.expected_samples,
        f.sample_hz,
        f.samples_ratio,
        ratio_band.0,
        ratio_band.1,
        f.wall_s,
        f.samples_per_wall_s,
        f.unattributed_share,
        MAX_UNATTRIBUTED_SHARE,
        f.alloc_share,
        b.alloc_share.0,
        b.alloc_share.1,
        f.leaf_alloc_share,
        f.unprofiled_cpu_us_per_line,
        f.profiled_cpu_us_per_line,
    );
    if unreadable.is_empty() {
        out.push_str(&format!(
            "  allocator us/line          {:>12.3}   (inline-chain share x unprofiled CPU \
             us/line)\n",
            f.alloc_us_per_line
        ));
    } else {
        out.push_str(&format!(
            "  allocator us/line          not printed: {}\n",
            unreadable.join(", ")
        ));
    }
    out
}

pub fn checks_table(checks: &[AllocCheck]) -> String {
    let mut out = String::new();
    for c in checks {
        out.push_str(&format!(
            "  {:<34} {}  {}\n",
            c.name,
            c.result.text_name(),
            c.detail
        ));
    }
    out
}

/// One arm's results as the report prints them.
#[derive(Clone, Debug, PartialEq)]
pub struct ArmOutput {
    pub arm: Arm,
    pub figures: Option<ArmFigures>,
    /// The arm's checks as [`arm_checks`] computed them, the allocator share
    /// band included whatever the arm's readability. The report prints
    /// [`ArmOutput::report_checks`] instead.
    pub checks: Vec<AllocCheck>,
    /// `logs_ingest_cpu::report_json` of each repetition.
    pub unprofiled: Value,
    pub profiled: Value,
    pub flamegraph: String,
}

impl ArmOutput {
    /// Whether every validity check of this arm passed.
    pub fn valid(&self) -> bool {
        self.figures.is_some() && failed_validity_checks(&self.checks, false).is_empty()
    }

    /// Why this arm's own results make its allocator share unreadable: its
    /// failed validity checks, then its samples over expected when that is
    /// below [`MIN_READABLE_SAMPLES_RATIO`]. The build's checks are not
    /// included; [`ArmOutput::unreadable_reasons`] adds them.
    pub fn arm_unreadable_reasons(&self) -> Vec<String> {
        let mut out = failed_validity_checks(&self.checks, false);
        match &self.figures {
            None => out.push(format!("{} arm has no figures", self.arm.name())),
            Some(f) if f.samples_ratio < MIN_READABLE_SAMPLES_RATIO => out.push(format!(
                "{}_samples_ratio {:.3} below MIN_READABLE_SAMPLES_RATIO {:.2}",
                self.arm.name(),
                f.samples_ratio,
                MIN_READABLE_SAMPLES_RATIO
            )),
            Some(_) => {}
        }
        out
    }

    /// Why this arm's allocator share is not read: the build's checks that
    /// block reading, then [`ArmOutput::arm_unreadable_reasons`]. Empty when
    /// the arm is readable.
    pub fn unreadable_reasons(&self, build: &[AllocCheck], allow_unverified: bool) -> Vec<String> {
        let mut out = failed_validity_checks(build, allow_unverified);
        out.extend(self.arm_unreadable_reasons());
        out
    }

    /// Whether this arm is readable: every validity check of the build and
    /// of this arm passed, except that with `allow_unverified_frame_pointers`
    /// a `frame_pointers` check that was not evaluated does not block
    /// reading, and its samples over expected is at least
    /// [`MIN_READABLE_SAMPLES_RATIO`].
    pub fn readable(&self, build: &[AllocCheck], allow_unverified: bool) -> bool {
        self.unreadable_reasons(build, allow_unverified).is_empty()
    }

    /// The arm's checks as the report prints and counts them: the allocator
    /// share band check is not evaluated unless the arm is readable, and its
    /// detail then names the reasons.
    pub fn report_checks(&self, build: &[AllocCheck], allow_unverified: bool) -> Vec<AllocCheck> {
        let reasons = self.unreadable_reasons(build, allow_unverified);
        self.checks
            .iter()
            .map(|c| {
                if is_alloc_share_check(&c.name) && !reasons.is_empty() {
                    AllocCheck {
                        name: c.name.clone(),
                        result: CheckResult::NotEvaluated,
                        detail: format!("not evaluated: {}", reasons.join(", ")),
                    }
                } else {
                    c.clone()
                }
            })
            .collect()
    }

    /// Whether the report evaluated this arm's allocator share band.
    pub fn alloc_share_evaluated(&self, build: &[AllocCheck], allow_unverified: bool) -> bool {
        self.report_checks(build, allow_unverified)
            .iter()
            .any(|c| is_alloc_share_check(&c.name) && c.result != CheckResult::NotEvaluated)
    }
}

/// Run facts the report states beside the figures.
#[derive(Clone, Debug, PartialEq)]
pub struct Host {
    pub cpu_model: Option<String>,
    pub cores: usize,
    pub loadavg_before: String,
    pub loadavg_after: String,
}

/// Every check as the report prints and counts it, build checks first.
pub fn all_checks(
    build: &[AllocCheck],
    arms: &[ArmOutput],
    allow_unverified: bool,
) -> Vec<AllocCheck> {
    let mut out = build.to_vec();
    for o in arms {
        out.extend(o.report_checks(build, allow_unverified));
    }
    out
}

/// Whether no check failed. A check that was not evaluated counts neither
/// way.
pub fn report_ok(checks: &[AllocCheck]) -> bool {
    !checks.iter().any(AllocCheck::failed)
}

pub fn direction_text(d: &Direction) -> String {
    match d {
        Direction::Evaluated(below) => {
            format!("direction (reported, not checked): direct_share_below_row {below}")
        }
        Direction::NotEvaluated(reasons) => format!(
            "direction (reported, not checked): not evaluated: {}",
            reasons.join(", ")
        ),
    }
}

/// The text report printed on stderr.
pub fn report_text(args: &Args, host: &Host, build: &[AllocCheck], arms: &[ArmOutput]) -> String {
    let mut out = format!(
        "--- logs_ingest_alloc: shape {} lines {} seed {:#x} arms {} sample_hz {} | host {} | \
         loadavg before [{}] after [{}]\n",
        args.shape.name(),
        args.lines,
        args.seed,
        args.arms
            .iter()
            .map(|a| a.name())
            .collect::<Vec<_>>()
            .join(","),
        args.sample_hz,
        host.cpu_model.as_deref().unwrap_or("unknown"),
        host.loadavg_before,
        host.loadavg_after,
    );
    for o in arms {
        if let Some(f) = &o.figures {
            out.push_str(&figures_table(
                o.arm,
                f,
                &args.bands(o.arm),
                args.samples_ratio_band,
                &o.unreadable_reasons(build, args.allow_unverified_frame_pointers),
            ));
        }
        out.push_str(&format!("  flamegraph                 {}\n", o.flamegraph));
    }
    out.push_str(&checks_table(&all_checks(
        build,
        arms,
        args.allow_unverified_frame_pointers,
    )));
    if frame_pointers_not_evaluated(build) {
        out.push_str(
            "build not verified: the frame-pointer check was not evaluated on this build\n",
        );
    }
    out.push_str(&direction_text(&direction(
        build,
        arms,
        args.allow_unverified_frame_pointers,
    )));
    out.push('\n');
    out
}

/// The JSON report printed on stdout.
pub fn report_json(args: &Args, host: &Host, build: &[AllocCheck], arms: &[ArmOutput]) -> Value {
    let allow = args.allow_unverified_frame_pointers;
    let checks = all_checks(build, arms, allow);
    let ok = report_ok(&checks);
    let mut out = json!({
        "bench": "logs_ingest_alloc",
        "flags": {
            "shape": args.shape.name(),
            "lines": args.lines,
            "seed": args.seed,
            "arms": args.arms.iter().map(|a| a.name()).collect::<Vec<_>>(),
            "sample_hz": args.sample_hz,
            "samples_ratio_band": [args.samples_ratio_band.0, args.samples_ratio_band.1],
            "samples_ratio_band_given": args.samples_ratio_band_given,
            "allow_unverified_frame_pointers": allow,
        },
        "frame_pointers_verified": frame_pointers_verified(build),
        "sample_hz": args.sample_hz,
        "max_unattributed_share": MAX_UNATTRIBUTED_SHARE,
        "host_cpu_model": host.cpu_model,
        "cores": host.cores,
        "loadavg_before": host.loadavg_before,
        "loadavg_after": host.loadavg_after,
        "arms": arms.iter().map(|o| json!({
            "arm": o.arm.name(),
            "bands": bands_json(&args.bands(o.arm), args.samples_ratio_band),
            "valid": o.valid(),
            "readable": o.readable(build, allow),
            "figures": o.figures.as_ref().map(|f| figures_json(f, o.readable(build, allow))),
            "checks": o.report_checks(build, allow).iter().map(check_json).collect::<Vec<_>>(),
            "unprofiled": o.unprofiled,
            "profiled": o.profiled,
            "flamegraph": o.flamegraph,
        })).collect::<Vec<_>>(),
        "checks": checks.iter().map(check_json).collect::<Vec<_>>(),
        "alloc_share_evaluated_arms": arms
            .iter()
            .filter(|o| o.alloc_share_evaluated(build, allow))
            .map(|o| o.arm.name())
            .collect::<Vec<_>>(),
        "ok": ok,
    });
    match direction(build, arms, allow) {
        Direction::Evaluated(below) => out["direct_share_below_row"] = json!(below),
        Direction::NotEvaluated(failing) => out["direction_not_evaluated"] = json!(failing),
    }
    out
}

/// A classifier the probe passes to `finish_with_leaf_share`.
pub type Classifier = Box<dyn FnMut(&str) -> bool + Send>;

/// Opens a `ProfileSession` at the timed window's start and finishes it at
/// the end, keeping the classified share under its classifier
/// ([`frame_is_allocator`] unless built with [`ProfileProbe::with_classifier`])
/// and the sampler's wall time.
pub struct ProfileProbe {
    label: String,
    path: PathBuf,
    sample_hz: u32,
    classify: Mutex<Classifier>,
    session: Mutex<Option<(ProfileSession, Instant)>>,
    leaf: Mutex<Option<LeafShare>>,
    wall_ns: Mutex<Option<u64>>,
}

impl std::fmt::Debug for ProfileProbe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProfileProbe")
            .field("label", &self.label)
            .field("path", &self.path)
            .field("sample_hz", &self.sample_hz)
            .finish()
    }
}

impl ProfileProbe {
    pub fn new(label: &str, path: PathBuf, sample_hz: u32) -> Self {
        Self::with_classifier(label, path, sample_hz, Box::new(frame_is_allocator))
    }

    pub fn with_classifier(
        label: &str,
        path: PathBuf,
        sample_hz: u32,
        classify: Classifier,
    ) -> Self {
        ProfileProbe {
            label: label.to_string(),
            path,
            sample_hz,
            classify: Mutex::new(classify),
            session: Mutex::new(None),
            leaf: Mutex::new(None),
            wall_ns: Mutex::new(None),
        }
    }

    /// The share `end` kept; `None` before `end` or when no sampler ran.
    pub fn leaf(&self) -> Option<LeafShare> {
        *self.leaf.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The sampler's wall time `end` kept; `None` before `end`.
    pub fn wall_ns(&self) -> Option<u64> {
        *self.wall_ns.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl WindowProbe for ProfileProbe {
    fn start(&self) {
        let hz = i32::try_from(self.sample_hz).unwrap_or(0);
        let session = ProfileSession::to_path_with_hz(&self.label, self.path.clone(), hz);
        *self.session.lock().unwrap_or_else(|e| e.into_inner()) = Some((session, Instant::now()));
    }

    fn end(&self) {
        let session = self
            .session
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some((session, started)) = session {
            let wall_ns = started.elapsed().as_nanos() as u64;
            *self.wall_ns.lock().unwrap_or_else(|e| e.into_inner()) = Some(wall_ns);
            let mut classify = self.classify.lock().unwrap_or_else(|e| e.into_inner());
            let leaf = session.finish_with_leaf_share(|name| (*classify)(name));
            *self.leaf.lock().unwrap_or_else(|e| e.into_inner()) = leaf;
        }
    }
}

/// The harness checks a report evaluated and failed.
pub fn failed_harness_checks(r: &RunReport) -> Vec<&'static str> {
    checks(r)
        .into_iter()
        .filter(|c| c.evaluated && !c.ok)
        .map(|c| c.name)
        .collect()
}

/// Where the flamegraph of `arm` goes: the parent of the directory holding the
/// bench executable, or the current directory when that cannot be resolved.
fn svg_path(arm: Arm) -> PathBuf {
    let dir = std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent()?.parent().map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from("."));
    dir.join(format!("logs_ingest_alloc-{}.svg", arm.name()))
}

fn run_arm(args: &Args, arm: Arm) -> Result<ArmOutput, String> {
    let mut fixture_config = match args.shape {
        RequestShape::Cluster => FixtureConfig::cluster_shape(args.seed, args.lines, 0),
        RequestShape::Grouped => FixtureConfig::grouped_shape(args.seed, args.lines, 0),
    };
    fixture_config.base_ts_ns = now_ns() - fixture_config.ts_span_ns - 10 * 60 * 1_000_000_000;
    let builds = FixtureBuilds::default();
    eprintln!(
        "arm {}: building fixture: shape {}, {} requests x {} lines, seed {:#x}",
        arm.name(),
        fixture_config.shape.name(),
        fixture_config.requests,
        fixture_config.records_per_request,
        fixture_config.seed
    );
    let fixture = Fixture::build(&fixture_config, &builds)
        .map_err(|e| format!("arm {}: fixture: {e:#}", arm.name()))?;
    let base = RunConfig {
        direct_decode: arm == Arm::Direct,
        rows_per_object_band: args.shape.rows_per_object_band(),
        ..RunConfig::default()
    };
    eprintln!("arm {}: unprofiled repetition", arm.name());
    let unprofiled = run(&fixture, &builds, &base)
        .map_err(|e| format!("arm {}: unprofiled run: {e:#}", arm.name()))?;
    let svg = svg_path(arm);
    let probe = Arc::new(ProfileProbe::new(
        &format!("logs_ingest_alloc_{}", arm.name()),
        svg.clone(),
        args.sample_hz,
    ));
    let profiled_cfg = RunConfig {
        probe: Some(probe.clone()),
        ..base
    };
    eprintln!(
        "arm {}: profiled repetition at {} Hz",
        arm.name(),
        args.sample_hz
    );
    let profiled = run(&fixture, &builds, &profiled_cfg)
        .map_err(|e| format!("arm {}: profiled run: {e:#}", arm.name()))?;
    let bands = args.bands(arm);
    let profiled_failed = failed_harness_checks(&profiled);
    let unprofiled_failed = failed_harness_checks(&unprofiled);
    let (figures, checks) = match (probe.leaf(), probe.wall_ns()) {
        (Some(leaf), Some(wall_ns)) => {
            let f = arm_figures(
                leaf,
                args.sample_hz,
                profiled.process_cpu_ns,
                wall_ns,
                profiled.cpu_us_per_line(),
                unprofiled.cpu_us_per_line(),
            );
            let c = arm_checks(
                arm,
                &f,
                &bands,
                args.samples_ratio_band,
                &profiled_failed,
                &unprofiled_failed,
            );
            (Some(f), c)
        }
        _ => (
            None,
            vec![AllocCheck {
                name: format!("{}_profile_present", arm.name()),
                result: CheckResult::Fail,
                detail: "the profiled repetition returned no profile".to_string(),
            }],
        ),
    };
    Ok(ArmOutput {
        arm,
        figures,
        checks,
        unprofiled: logs_ingest_cpu::report_json(&unprofiled),
        profiled: logs_ingest_cpu::report_json(&profiled),
        flamegraph: svg.display().to_string(),
    })
}

fn main() {
    let args = match parse_args(std::env::args().skip(1)) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(2);
        }
    };
    if !cfg!(feature = "profiling") {
        eprintln!(
            "logs_ingest_alloc needs the `profiling` feature: build it with `cargo profile-build \
             --bench logs_ingest_alloc` from crates/ravel-bench (release, --features profiling, \
             forced frame pointers)"
        );
        std::process::exit(2);
    }
    let fp = frame_pointer_build_check();
    let build = build_checks(true, &fp);
    if frame_pointers_not_evaluated(&build) && !args.allow_unverified_frame_pointers {
        let detail = build
            .iter()
            .find(|c| c.name == FRAME_POINTERS_CHECK)
            .map_or("not evaluated", |c| c.detail.as_str());
        eprintln!(
            "logs_ingest_alloc: the frame-pointer build check was {detail}. The arms will run \
             and will not be readable; pass --allow-unverified-frame-pointers to read them \
             anyway."
        );
    }
    if let FramePointerCheck::Refused(msg) = &fp {
        eprintln!("profiling: {msg}. Refusing to run: its profile could not attribute itself.");
        eprint!("{}", checks_table(&build));
        std::process::exit(1);
    }
    let malloc_conf = std::env::var(ravel_server::mem_stats::MALLOC_CONF_ENV).ok();
    let _allocator = ravel_server::mem_stats::configure_background_thread(malloc_conf.as_deref());

    let loadavg_before = loadavg();
    let mut arms = Vec::new();
    for arm in args.arms.clone() {
        match run_arm(&args, arm) {
            Ok(o) => arms.push(o),
            Err(e) => {
                eprintln!("logs_ingest_alloc: harness error: {e}");
                std::process::exit(1);
            }
        }
    }
    let host = Host {
        cpu_model: host_cpu_model(),
        cores: std::thread::available_parallelism().map_or(1, |n| n.get()),
        loadavg_before,
        loadavg_after: loadavg(),
    };
    eprint!("{}", report_text(&args, &host, &build, &arms));
    let out = report_json(&args, &host, &build, &arms);
    println!("{out}");
    if out["ok"] != json!(true) {
        std::process::exit(1);
    }
}
