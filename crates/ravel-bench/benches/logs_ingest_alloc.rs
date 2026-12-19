//! Allocator share of the logs ingest path's CPU (issue #5195): one
//! `logs_ingest_cpu` repetition per decode arm under the pprof lane, and the
//! share of CPU samples whose leaf frame is an allocator symbol. See
//! benchmarks/logs-ingest-cpu/allocator.md for how to run it and what the
//! share does and does not mean.
//!
//! Each arm (the row path, then `--logs-direct-decode`) builds its fixture,
//! runs one unprofiled repetition, then one profiled repetition whose timed
//! window a `WindowProbe` brackets with a `ProfileSession`. Prints a text
//! table to stderr and one JSON object to stdout. Exits 2 on bad arguments or
//! a build without the `profiling` feature, and 1 when any check fails.
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "common/logs_ingest_cpu.rs"]
#[allow(dead_code)]
pub mod logs_ingest_cpu;

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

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
[--arms row,direct] [--samples-band LO,HI] [--alloc-share-band LO,HI] \
[--direct-samples-band LO,HI] [--direct-alloc-share-band LO,HI]";

/// The ingest lane's sampling rate (`SAMPLE_HZ` in ravel_bench::profiling):
/// one sample per 1/997 s of process CPU.
pub const SAMPLE_HZ: f64 = 997.0;

/// The line count the default samples bands are stated for.
pub const BAND_LINES: usize = 2_000_000;

/// Pre-registered on issue #5195, comments 7728413577 and 7856754426, for the
/// cluster shape at 2,000,000 lines.
pub const ROW_SAMPLES_BAND: (f64, f64) = (25_000.0, 50_000.0);
pub const ROW_ALLOC_SHARE_BAND: (f64, f64) = (0.05, 0.30);
pub const DIRECT_SAMPLES_BAND: (f64, f64) = (15_000.0, 50_000.0);
pub const DIRECT_ALLOC_SHARE_BAND: (f64, f64) = (0.03, 0.30);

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
    pub row: ArmBands,
    pub direct: ArmBands,
}

impl Args {
    pub fn bands(&self, arm: Arm) -> ArmBands {
        match arm {
            Arm::Row => self.row,
            Arm::Direct => self.direct,
        }
    }
}

/// A default samples band scaled to `lines`; the band is stated for
/// [`BAND_LINES`].
pub fn scaled_samples_band((lo, hi): (f64, f64), lines: usize) -> (f64, f64) {
    let k = lines as f64 / BAND_LINES as f64;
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
/// the default scaled by `--lines`; a given band is used as given.
pub fn parse_args<I: IntoIterator<Item = String>>(argv: I) -> Result<Args, String> {
    let mut args = Args {
        shape: RequestShape::Cluster,
        lines: BAND_LINES,
        seed: 0x4956,
        arms: vec![Arm::Row, Arm::Direct],
        row: ArmBands::defaults(Arm::Row),
        direct: ArmBands::defaults(Arm::Direct),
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
    for bands in [&mut args.row, &mut args.direct] {
        if !bands.samples_given {
            bands.samples = scaled_samples_band(bands.samples, args.lines);
        }
    }
    Ok(args)
}

/// One arm's figures, from its leaf share and its two repetitions.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ArmFigures {
    pub samples: u64,
    /// [`SAMPLE_HZ`] times the profiled repetition's process CPU seconds.
    pub expected_samples: f64,
    /// `samples / expected_samples`.
    pub samples_ratio: f64,
    pub unattributed_share: f64,
    pub alloc_share: f64,
    pub unprofiled_cpu_us_per_line: f64,
    pub profiled_cpu_us_per_line: f64,
    /// `alloc_share` times the unprofiled repetition's CPU per line.
    pub alloc_us_per_line: f64,
}

/// The figures for one arm. `*_cpu_us_per_line` are the repetitions'
/// process CPU per line; `profiled_cpu_ns` is the profiled window's process
/// CPU.
pub fn arm_figures(
    leaf: LeafShare,
    profiled_cpu_ns: u64,
    profiled_cpu_us_per_line: f64,
    unprofiled_cpu_us_per_line: f64,
) -> ArmFigures {
    let expected_samples = SAMPLE_HZ * profiled_cpu_ns as f64 / 1e9;
    let samples_ratio = if expected_samples > 0.0 {
        leaf.total as f64 / expected_samples
    } else {
        0.0
    };
    ArmFigures {
        samples: leaf.total,
        expected_samples,
        samples_ratio,
        unattributed_share: leaf.unattributed_share(),
        alloc_share: leaf.share(),
        unprofiled_cpu_us_per_line,
        profiled_cpu_us_per_line,
        alloc_us_per_line: leaf.share() * unprofiled_cpu_us_per_line,
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct AllocCheck {
    pub name: String,
    pub ok: bool,
    pub detail: String,
}

fn inside((lo, hi): (f64, f64), v: f64) -> bool {
    v >= lo && v <= hi
}

/// One arm's checks: samples and allocator share inside their bands, the
/// unattributed share at most [`MAX_UNATTRIBUTED_SHARE`], and no harness check
/// of either repetition failed. `profiled_failed` and `unprofiled_failed` name
/// the harness checks that ran and failed.
pub fn arm_checks(
    arm: Arm,
    f: &ArmFigures,
    bands: &ArmBands,
    profiled_failed: &[&str],
    unprofiled_failed: &[&str],
) -> Vec<AllocCheck> {
    let a = arm.name();
    let (slo, shi) = bands.samples;
    let (alo, ahi) = bands.alloc_share;
    vec![
        AllocCheck {
            name: format!("{a}_samples_in_band"),
            ok: inside(bands.samples, f.samples as f64),
            detail: format!("{} samples, band [{slo:.0}, {shi:.0}]", f.samples),
        },
        AllocCheck {
            name: format!("{a}_unattributed_share_max"),
            ok: f.unattributed_share <= MAX_UNATTRIBUTED_SHARE,
            detail: format!(
                "{:.4} unattributed, max {MAX_UNATTRIBUTED_SHARE}",
                f.unattributed_share
            ),
        },
        AllocCheck {
            name: format!("{a}_alloc_share_in_band"),
            ok: inside(bands.alloc_share, f.alloc_share),
            detail: format!("{:.4} allocator share, band [{alo}, {ahi}]", f.alloc_share),
        },
        AllocCheck {
            name: format!("{a}_profiled_harness_checks"),
            ok: profiled_failed.is_empty(),
            detail: if profiled_failed.is_empty() {
                "every evaluated check passed".to_string()
            } else {
                format!("failed: {}", profiled_failed.join(" "))
            },
        },
        AllocCheck {
            name: format!("{a}_unprofiled_harness_checks"),
            ok: unprofiled_failed.is_empty(),
            detail: if unprofiled_failed.is_empty() {
                "every evaluated check passed".to_string()
            } else {
                format!("failed: {}", unprofiled_failed.join(" "))
            },
        },
    ]
}

/// The pre-registered direction: the direct arm allocates a smaller share of
/// its CPU than the row arm. Reported, not checked.
pub fn direction_held(row: &ArmFigures, direct: &ArmFigures) -> bool {
    direct.alloc_share < row.alloc_share
}

/// The process-wide checks: the `profiling` feature and the frame-pointer
/// build check.
pub fn build_checks(feature_on: bool, fp: &FramePointerCheck) -> Vec<AllocCheck> {
    let fp_check = match fp {
        FramePointerCheck::Verified { count, exe } => AllocCheck {
            name: "frame_pointers".to_string(),
            ok: true,
            detail: format!("{count} prologues in {exe}"),
        },
        FramePointerCheck::Unverifiable(msg) => AllocCheck {
            name: "frame_pointers".to_string(),
            ok: true,
            detail: format!("not evaluated: {msg}"),
        },
        FramePointerCheck::Refused(msg) => AllocCheck {
            name: "frame_pointers".to_string(),
            ok: false,
            detail: msg.clone(),
        },
    };
    vec![
        AllocCheck {
            name: "profiling_feature".to_string(),
            ok: feature_on,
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
    json!({"name": c.name, "result": if c.ok { "pass" } else { "fail" }, "detail": c.detail})
}

pub fn figures_json(f: &ArmFigures) -> Value {
    json!({
        "samples": f.samples,
        "expected_samples": f.expected_samples,
        "samples_ratio": f.samples_ratio,
        "unattributed_share": f.unattributed_share,
        "alloc_share": f.alloc_share,
        "unprofiled_cpu_us_per_line": f.unprofiled_cpu_us_per_line,
        "profiled_cpu_us_per_line": f.profiled_cpu_us_per_line,
        "alloc_us_per_line": f.alloc_us_per_line,
    })
}

pub fn bands_json(b: &ArmBands) -> Value {
    json!({
        "samples": [b.samples.0, b.samples.1],
        "samples_given": b.samples_given,
        "alloc_share": [b.alloc_share.0, b.alloc_share.1],
        "alloc_share_given": b.alloc_share_given,
    })
}

pub fn figures_table(arm: Arm, f: &ArmFigures, b: &ArmBands) -> String {
    format!(
        "arm {}\n  samples                    {:>12}   band [{:.0}, {:.0}]\n  \
         expected samples           {:>12.0}   (997 x profiled process CPU s)\n  \
         samples / expected         {:>12.3}\n  \
         unattributed share         {:>12.4}   max {}\n  \
         allocator share            {:>12.4}   band [{}, {}]\n  \
         unprofiled CPU us/line     {:>12.3}\n  \
         profiled CPU us/line       {:>12.3}\n  \
         allocator us/line          {:>12.3}   (share x unprofiled CPU us/line)\n",
        arm.name(),
        f.samples,
        b.samples.0,
        b.samples.1,
        f.expected_samples,
        f.samples_ratio,
        f.unattributed_share,
        MAX_UNATTRIBUTED_SHARE,
        f.alloc_share,
        b.alloc_share.0,
        b.alloc_share.1,
        f.unprofiled_cpu_us_per_line,
        f.profiled_cpu_us_per_line,
        f.alloc_us_per_line,
    )
}

pub fn checks_table(checks: &[AllocCheck]) -> String {
    let mut out = String::new();
    for c in checks {
        out.push_str(&format!(
            "  {:<34} {}  {}\n",
            c.name,
            if c.ok { "pass" } else { "FAIL" },
            c.detail
        ));
    }
    out
}

/// A leaf classifier the probe passes to `finish_with_leaf_share`.
pub type Classifier = Box<dyn FnMut(&str) -> bool + Send>;

/// Opens a `ProfileSession` at the timed window's start and finishes it at
/// the end, keeping the leaf share under its classifier
/// ([`frame_is_allocator`] unless built with [`ProfileProbe::with_classifier`]).
pub struct ProfileProbe {
    label: String,
    path: PathBuf,
    classify: Mutex<Classifier>,
    session: Mutex<Option<ProfileSession>>,
    leaf: Mutex<Option<LeafShare>>,
}

impl std::fmt::Debug for ProfileProbe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProfileProbe")
            .field("label", &self.label)
            .field("path", &self.path)
            .finish()
    }
}

impl ProfileProbe {
    pub fn new(label: &str, path: PathBuf) -> Self {
        Self::with_classifier(label, path, Box::new(frame_is_allocator))
    }

    pub fn with_classifier(label: &str, path: PathBuf, classify: Classifier) -> Self {
        ProfileProbe {
            label: label.to_string(),
            path,
            classify: Mutex::new(classify),
            session: Mutex::new(None),
            leaf: Mutex::new(None),
        }
    }

    /// The leaf share `end` kept; `None` before `end` or when no sampler ran.
    pub fn leaf(&self) -> Option<LeafShare> {
        *self.leaf.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl WindowProbe for ProfileProbe {
    fn start(&self) {
        let session = ProfileSession::to_path(&self.label, self.path.clone());
        *self.session.lock().unwrap_or_else(|e| e.into_inner()) = Some(session);
    }

    fn end(&self) {
        let session = self
            .session
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(session) = session {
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

/// Where the flamegraph of `arm` goes: the target profile directory the bench
/// binary runs from (`target/release` for `target/release/deps/<bench>`).
fn svg_path(arm: Arm) -> PathBuf {
    let dir = std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent()?.parent().map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from("."));
    dir.join(format!("logs_ingest_alloc-{}.svg", arm.name()))
}

struct ArmRun {
    arm: Arm,
    figures: Option<ArmFigures>,
    checks: Vec<AllocCheck>,
    unprofiled: RunReport,
    profiled: RunReport,
    svg: PathBuf,
}

fn run_arm(args: &Args, arm: Arm) -> ArmRun {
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
    let fixture = Fixture::build(&fixture_config, &builds).expect("fixture");
    let base = RunConfig {
        direct_decode: arm == Arm::Direct,
        rows_per_object_band: args.shape.rows_per_object_band(),
        ..RunConfig::default()
    };
    eprintln!("arm {}: unprofiled repetition", arm.name());
    let unprofiled = run(&fixture, &builds, &base).expect("unprofiled run");
    let svg = svg_path(arm);
    let probe = Arc::new(ProfileProbe::new(
        &format!("logs_ingest_alloc_{}", arm.name()),
        svg.clone(),
    ));
    let profiled_cfg = RunConfig {
        probe: Some(probe.clone()),
        ..base
    };
    eprintln!("arm {}: profiled repetition", arm.name());
    let profiled = run(&fixture, &builds, &profiled_cfg).expect("profiled run");
    let bands = args.bands(arm);
    let profiled_failed = failed_harness_checks(&profiled);
    let unprofiled_failed = failed_harness_checks(&unprofiled);
    let (figures, checks) = match probe.leaf() {
        Some(leaf) => {
            let f = arm_figures(
                leaf,
                profiled.process_cpu_ns,
                profiled.cpu_us_per_line(),
                unprofiled.cpu_us_per_line(),
            );
            let c = arm_checks(arm, &f, &bands, &profiled_failed, &unprofiled_failed);
            (Some(f), c)
        }
        None => (
            None,
            vec![AllocCheck {
                name: format!("{}_profile_present", arm.name()),
                ok: false,
                detail: "the profiled repetition returned no profile".to_string(),
            }],
        ),
    };
    ArmRun {
        arm,
        figures,
        checks,
        unprofiled,
        profiled,
        svg,
    }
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
    let mut checks = build_checks(true, &fp);
    if let FramePointerCheck::Refused(msg) = &fp {
        eprintln!("profiling: {msg}. Refusing to run: its profile could not attribute itself.");
        eprint!("{}", checks_table(&checks));
        std::process::exit(1);
    }
    let malloc_conf = std::env::var(ravel_server::mem_stats::MALLOC_CONF_ENV).ok();
    let _allocator = ravel_server::mem_stats::configure_background_thread(malloc_conf.as_deref());

    let load_before = loadavg();
    let mut runs = Vec::new();
    for arm in args.arms.clone() {
        let r = run_arm(&args, arm);
        checks.extend(r.checks.iter().cloned());
        runs.push(r);
    }
    let load_after = loadavg();

    let figures_of = |arm| runs.iter().find(|r| r.arm == arm).and_then(|r| r.figures);
    let direction = match (figures_of(Arm::Row), figures_of(Arm::Direct)) {
        (Some(row), Some(direct)) => Some(direction_held(&row, &direct)),
        _ => None,
    };

    eprintln!(
        "--- logs_ingest_alloc: shape {} lines {} seed {:#x} arms {} | host {} | loadavg before \
         [{load_before}] after [{load_after}]",
        args.shape.name(),
        args.lines,
        args.seed,
        args.arms
            .iter()
            .map(|a| a.name())
            .collect::<Vec<_>>()
            .join(","),
        host_cpu_model().unwrap_or_else(|| "unknown".to_string()),
    );
    for r in &runs {
        if let Some(f) = &r.figures {
            eprint!("{}", figures_table(r.arm, f, &args.bands(r.arm)));
        }
        eprintln!("  flamegraph                 {}", r.svg.display());
    }
    eprint!("{}", checks_table(&checks));
    match direction {
        Some(held) => eprintln!(
            "direction (reported, not checked): direct allocator share below row: {}",
            if held { "held" } else { "did not hold" }
        ),
        None => eprintln!("direction (reported, not checked): needs both arms"),
    }
    let ok = checks.iter().all(|c| c.ok);
    let out = json!({
        "bench": "logs_ingest_alloc",
        "flags": {
            "shape": args.shape.name(),
            "lines": args.lines,
            "seed": args.seed,
            "arms": args.arms.iter().map(|a| a.name()).collect::<Vec<_>>(),
        },
        "sample_hz": SAMPLE_HZ,
        "max_unattributed_share": MAX_UNATTRIBUTED_SHARE,
        "host_cpu_model": host_cpu_model(),
        "cores": std::thread::available_parallelism().map_or(1, |n| n.get()),
        "loadavg_before": load_before,
        "loadavg_after": load_after,
        "arms": runs.iter().map(|r| json!({
            "arm": r.arm.name(),
            "bands": bands_json(&args.bands(r.arm)),
            "figures": r.figures.as_ref().map(figures_json),
            "checks": r.checks.iter().map(check_json).collect::<Vec<_>>(),
            "unprofiled": logs_ingest_cpu::report_json(&r.unprofiled),
            "profiled": logs_ingest_cpu::report_json(&r.profiled),
            "flamegraph": r.svg.display().to_string(),
        })).collect::<Vec<_>>(),
        "checks": checks.iter().map(check_json).collect::<Vec<_>>(),
        "direct_share_below_row": direction,
        "ok": ok,
    });
    println!("{out}");
    if !ok {
        std::process::exit(1);
    }
}
