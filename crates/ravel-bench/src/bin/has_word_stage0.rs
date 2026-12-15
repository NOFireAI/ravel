//! Stage 0 of issue #5198: what share of a `has_word` scan is the word kernel.
//!
//! Builds an RLOG object of synthetic log bodies, then times three loops per
//! case on one thread, each repeated until at least one second has passed:
//!
//! - `decode`: the block scan with an empty `And` predicate and the body
//!   column selected;
//! - `scan`: the same scan with `HasWord` on body;
//! - `reference`: `PhraseMatcher::matches` over the generated bodies, no
//!   reader.
//!
//! Before timing, the scan must return exactly `hit_rows` rows with
//! `rows_predicate_evaluated == rows`, the decode scan must return every row,
//! and the reference must match `hit_rows` bodies.
//!
//! One line per case, each figure once: `rows`, `hit_rows`, `byte_rows`
//! (rows holding the word's bytes inside a longer token, so not hits),
//! `decode_ns_per_row`, `scan_ns_per_row`, `reference_ns_per_row`,
//! `tokenize_share` (scan minus decode, over scan), then PASS, MISS or CLOSE.
//! A case is also a MISS when `reference_ns_per_row` is outside half to twice
//! of scan minus decode: the two estimates of the kernel cost disagree and
//! the run is not a result.
//!
//! Flags (`--flag value`):
//!
//! - `--rows N`: rows in the object (default 1048576, 128 blocks of 8,192).
//! - `--body-bytes N`: mean body length target in bytes (default 83, the mean
//!   body length of the Q01 tenant in issue 5198's result comment of
//!   2026-12-15).
//! - `--absent-share F`: share of rows holding neither the word's bytes nor
//!   its token (default 0.756: 388,354,845 rows evaluated, 94,902,425 hold
//!   the bytes, so 75.6 percent do not; issue 5198 first used 0.80).
//! - `--hit-share F`: share of rows holding the word as a whole token
//!   (default 0.2411: 93,638,388 hits of the 388,354,845 evaluated rows; the
//!   plan's 0.10 is Q01's 93,638,388 hits in one billion rows). The rest of
//!   the rows hold the bytes inside a longer token. Shares are rounded down to
//!   a row count.
//! - `--word W`: the query word (default `error`). It must start and end with
//!   an ASCII letter or digit.
//! - `--layout plain|dict`: a fresh body per row, or rows drawn from 2,000
//!   distinct bodies (default plain).
//! - `--min-share F`: the bar (default 0.30). A share below it is CLOSE.
//! - `--max-share F`: a share above it is a MISS (default 0.95).
//! - `--sweep`: runs absent shares 0.50, 0.80 and 0.95 times body sizes 40,
//!   120 and 300, ignoring `--absent-share` and `--body-bytes`. Each case
//!   keeps the ratio of `--hit-share` to `1 - --absent-share` from the flags.
//!
//! Exit codes: 0 every case PASS; 1 a figure is missing, not finite or not
//! positive, a fixture or scan count differs, tokenize_share is above
//! `--max-share`, scan is not above decode, or the reference disagrees (MISS);
//! 2 not a release build, or bad flags; 3 a tokenize_share is below
//! `--min-share` (CLOSE: the issue closes without a tenant run) and no case
//! is a MISS.
//!
//! A share above the bar proves nothing about the tenant: this fixture has no
//! attributes, one stream and synthetic words, so it measures the kernel's
//! share of a body scan on this host, not of the tenant's query.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::hint::black_box;
use std::time::{Duration, Instant};

use ravel_bench::has_word_stage0::{
    Config, Figures, Fixture, Layout, build_bodies, build_object, format_line, rlog_config,
    run_exit_code, scan_pass, verdict,
};
use ravel_logseg::RlogReader;
use ravel_logseg::reader::PhraseMatcher;

const MIN_TIME: Duration = Duration::from_secs(1);
const SEED: u64 = 5198;

struct Flags {
    cfg: Config,
    min_share: f64,
    max_share: f64,
    sweep: bool,
}

fn parse() -> Result<Flags, String> {
    let mut f = Flags {
        cfg: Config {
            rows: 1_048_576,
            body_bytes: 83,
            absent_share: 0.756,
            hit_share: 0.2411,
            word: "error".into(),
            layout: Layout::Plain,
            seed: SEED,
        },
        min_share: 0.30,
        max_share: 0.95,
        sweep: false,
    };
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        if flag == "--sweep" {
            f.sweep = true;
            continue;
        }
        let value = args.next().ok_or_else(|| format!("{flag} needs a value"))?;
        let num = |v: &str| v.parse::<f64>().map_err(|e| format!("{flag} {v}: {e}"));
        let int = |v: &str| v.parse::<usize>().map_err(|e| format!("{flag} {v}: {e}"));
        match flag.as_str() {
            "--rows" => f.cfg.rows = int(&value)?,
            "--body-bytes" => f.cfg.body_bytes = int(&value)?,
            "--absent-share" => f.cfg.absent_share = num(&value)?,
            "--hit-share" => f.cfg.hit_share = num(&value)?,
            "--word" => f.cfg.word = value,
            "--layout" => {
                f.cfg.layout = match value.as_str() {
                    "plain" => Layout::Plain,
                    "dict" => Layout::Dict,
                    other => return Err(format!("--layout {other}: want plain or dict")),
                }
            }
            "--min-share" => f.min_share = num(&value)?,
            "--max-share" => f.max_share = num(&value)?,
            other => return Err(format!("unknown flag {other}")),
        }
    }
    Ok(f)
}

/// Passes of `pass` until `MIN_TIME` has elapsed; nanoseconds per row.
fn time_per_row(rows: usize, mut pass: impl FnMut()) -> Option<f64> {
    let start = Instant::now();
    let mut passes: u64 = 0;
    while passes == 0 || start.elapsed() < MIN_TIME {
        pass();
        passes += 1;
    }
    Some(start.elapsed().as_nanos() as f64 / (passes as f64 * rows as f64))
        .filter(|ns| ns.is_finite())
}

/// Runs one case; returns the printed line's verdict.
fn run_case(
    cfg: &Config,
    min_share: f64,
    max_share: f64,
) -> Result<ravel_bench::has_word_stage0::Verdict, String> {
    let (bodies, fx) = build_bodies(cfg)?;
    let object = build_object(&bodies)?;
    let reader = RlogReader::new(&object, &rlog_config()).map_err(|e| format!("open: {e}"))?;
    let matcher = PhraseMatcher::new(&cfg.word);

    let decode = scan_pass(&reader, &object, None)?;
    let scan = scan_pass(&reader, &object, Some(&cfg.word))?;
    let reference_rows = bodies
        .iter()
        .filter(|b| matcher.matches(b.as_bytes()))
        .count();
    let fixture_ok = decode.returned == fx.rows as u64
        && scan.returned == fx.hit_rows as u64
        && scan.evaluated == fx.rows as u64
        && reference_rows == fx.hit_rows
        && fx.non_ascii_rows == 0;

    let mut figures = Figures::default();
    if fixture_ok {
        figures.decode_ns = time_per_row(fx.rows, || {
            black_box(scan_pass(&reader, &object, None).expect("decode pass"));
        });
        figures.scan_ns = time_per_row(fx.rows, || {
            black_box(scan_pass(&reader, &object, Some(&cfg.word)).expect("scan pass"));
        });
        figures.reference_ns = time_per_row(fx.rows, || {
            let mut n = 0usize;
            for b in black_box(&bodies) {
                n += usize::from(matcher.matches(b.as_bytes()));
            }
            black_box(n);
        });
    }
    let v = verdict(&figures, fixture_ok, min_share, max_share);
    println!("{}", format_line(cfg, &fx, &figures, v, fixture_ok));
    let _: Fixture = fx;
    Ok(v)
}

fn main() {
    let profile = if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    };
    println!("has_word_stage0 profile={profile}");
    if cfg!(debug_assertions) {
        eprintln!("has_word_stage0: refusing to time a debug build; rerun with --release");
        std::process::exit(2);
    }
    let flags = match parse() {
        Ok(f) => f,
        Err(e) => {
            eprintln!("has_word_stage0: {e}");
            std::process::exit(2);
        }
    };

    let mut cases = Vec::new();
    if flags.sweep {
        let ratio = (flags.cfg.hit_share / (1.0 - flags.cfg.absent_share)).min(1.0);
        for absent in [0.50, 0.80, 0.95] {
            for body_bytes in [40, 120, 300] {
                cases.push(Config {
                    absent_share: absent,
                    hit_share: (1.0 - absent) * ratio,
                    body_bytes,
                    ..flags.cfg.clone()
                });
            }
        }
    } else {
        cases.push(flags.cfg.clone());
    }

    let mut verdicts = Vec::new();
    for case in &cases {
        match run_case(case, flags.min_share, flags.max_share) {
            Ok(v) => verdicts.push(v),
            Err(e) => {
                eprintln!("has_word_stage0 MISS {e}");
                verdicts.push(ravel_bench::has_word_stage0::Verdict::Miss);
            }
        }
    }
    std::process::exit(run_exit_code(&verdicts));
}
