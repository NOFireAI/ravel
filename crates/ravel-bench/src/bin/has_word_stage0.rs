//! Stage 0 of issue #5198: what a byte pre-check could save of a `has_word`
//! scan.
//!
//! The logs word predicate tokenizes every evaluated body. The proposal is a
//! byte pre-check that skips tokenizing a body which does not hold the word's
//! bytes. This bench decides whether that reader change gets built.
//!
//! Builds an RLOG object of synthetic log bodies in three row classes (hit:
//! the word as a whole token; byte-only: the word's bytes inside a longer
//! token; absent), then times seven loops per case, each for at least half a
//! second per repetition:
//!
//! - `decode`: the block scan with an empty `And` predicate and the body
//!   column selected;
//! - `scan`: the same scan with `HasWord` on body;
//! - `reference`, `reference_absent`, `reference_byte`, `reference_hit`:
//!   `PhraseMatcher::matches` over all bodies, and over the absent, the
//!   byte-only and the hit bodies alone (slices built outside the timed
//!   region);
//! - `precheck`: per block of 8,192 bodies, an ASCII-lowercased copy of the
//!   block's concatenated bytes goes into a reused scratch buffer, is searched
//!   for the lowercased word with `memchr::memmem::Finder`, and one bit is set
//!   per row holding a match that lies wholly inside its cell. A match that
//!   spans two cells sets no bit.
//!
//! Each repetition runs every loop once, in an order that rotates by one
//! position per repetition. A figure is the median of its repetitions.
//! `spread_max` is the largest max over min of any timed figure. The clock is
//! `std::time::Instant` on one thread, printed once as `clock=wall`.
//!
//! Before timing: the decode scan returns every row; the scan returns exactly
//! the hit rows with every row evaluated; `PhraseMatcher::matches` matches
//! zero absent bodies, zero byte-only bodies and every hit body; the
//! pre-check sets exactly hit rows plus byte-only rows bits; and the body
//! pages are plain for layout plain and dictionary pages for layout dict
//! (read from the first block through `BodyKernelBench::dict_entries`). A
//! wrong one is WRONG-FIXTURE.
//!
//! One line per case, each figure once: `mean_body_bytes` (measured),
//! `decode_ns_per_row`, `scan_ns_per_row`, `reference_ns_per_row`,
//! `reference_absent_ns_per_row`, `reference_byte_ns_per_row`,
//! `reference_hit_ns_per_row`, `precheck_ns_per_row`, `predicate_share`,
//! `estimated_saving_share`, `spread_max`, then the verdict.
//!
//! `predicate_share` is `(scan - decode) / scan`: the share of the scan that
//! the whole word predicate adds (the selection vector, the matcher's ASCII
//! pass and lowercasing, tokenizing, the match step, and the bloom section
//! read and probe). It is an upper bound on the tokenizer's share and says
//! nothing about what a pre-check would remove. Its bias: the decode loop
//! checks `stream_ref` and `ts` for every row and the scan loop only for
//! surviving rows, so scan minus decode slightly understates the predicate.
//!
//! `estimated_saving_share` is
//! `(a * (reference_absent - precheck) - (1 - a) * precheck) / scan`, with
//! `a` the absent rows over rows as built and every term in ns per row: an
//! absent row skips the matcher and pays the pre-check, every other row pays
//! the pre-check and still matches.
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
//! - `--reps N`: repetitions (default 5; below 3 exits 2).
//! - `--min-share F`: the bar (default 0.30). A `predicate_share` below it is
//!   CLOSE.
//! - `--max-share F`: a `predicate_share` above it is a MISS (default 0.95).
//! - `--min-saving F`: an `estimated_saving_share` below it is CLOSE (default
//!   0.15).
//! - `--max-spread F`: a `spread_max` above it is a MISS (default 1.25).
//! - `--sweep`: runs absent shares 0.50, 0.80 and 0.95 times body sizes 40,
//!   120 and 300, ignoring `--absent-share` and `--body-bytes`, layout plain
//!   only. Each case keeps the ratio of `--hit-share` to `1 - --absent-share`
//!   from the flags.
//!
//! The three shares must be finite and within 0 to 1, `--min-share` not above
//! `--max-share`, `--max-spread` finite and at least 1.
//!
//! PASS needs all of: counts exact, every figure present once and finite,
//! `predicate_share` inside `--min-share` to `--max-share`,
//! `reference_ns_per_row` within half to twice of scan minus decode,
//! `reference_absent` above `reference_hit`, `precheck` at most half of
//! `reference_absent`, `spread_max` at most `--max-spread`, and
//! `estimated_saving_share` at or above `--min-saving`.
//!
//! Exit codes, one meaning each: 0 every case PASS; 1 MISS, the run is not a
//! result (a figure missing, duplicated or not finite, the reference
//! disagreeing with scan minus decode, `reference_absent` not above
//! `reference_hit`, the pre-check above half of `reference_absent`,
//! `predicate_share` above `--max-share`, `spread_max` above `--max-spread`);
//! 2 not a release build, or a bad flag; 3 CLOSE (`predicate_share` below
//! `--min-share` or `estimated_saving_share` below `--min-saving`: the issue
//! closes without the reader change); 4 WRONG-FIXTURE (a count, a per-class
//! match count, the pre-check bit count or the page shape is not what was
//! configured); 5 NO-VERDICT (layout dict). With mixed cases the first
//! present of 4, 1, 3, 5 wins, else 0.
//!
//! Layout dict prints every figure but skips the reference band and the
//! saving bar, and says so on the line: the reader matches once per distinct
//! dictionary entry, so a per-row reference cannot agree with the scan.
//!
//! Limits. The fixture is ASCII only, so the tokenizer's Unicode path is not
//! timed. The pre-check here is a stand-in for the reader change, whose own
//! bench replaces this estimate. A figure above the bar proves nothing about
//! a tenant: the fixture has no attributes, one stream and synthetic words.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::hint::black_box;
use std::time::{Duration, Instant};

use ravel_bench::has_word_stage0::{
    Bars, CellRange, Checks, ClassCells, Config, Figures, Layout, Precheck, PrecheckBlock, Verdict,
    body_page_is_dict, build_classified, build_object, class_cells, class_match_counts,
    count_matches, figures_present_once, format_figures, format_line, mean_body_bytes, median,
    precheck_blocks, reference_mix_ns, rlog_config, rotated_order, run_exit_code, scan_pass,
    spread_max, validate_reps, verdict,
};
use ravel_logseg::RlogReader;
use ravel_logseg::reader::PhraseMatcher;

const MIN_TIME: Duration = Duration::from_millis(500);
const SEED: u64 = 5198;
const DEFAULT_REPS: usize = 5;

struct Flags {
    cfg: Config,
    bars: Bars,
    reps: usize,
    sweep: bool,
}

fn parse() -> Result<Flags, String> {
    parse_from(std::env::args().skip(1))
}

/// Reads the flags; every refusal names its flag and is exit 2.
fn parse_from(args: impl IntoIterator<Item = String>) -> Result<Flags, String> {
    let mut cfg = Config {
        rows: 1_048_576,
        body_bytes: 83,
        absent_share: 0.756,
        hit_share: 0.2411,
        word: "error".into(),
        layout: Layout::Plain,
        seed: SEED,
    };
    let (mut min_share, mut max_share, mut min_saving, mut max_spread, mut max_mix_gap) =
        (0.30, 0.95, 0.15, 1.25, 0.05);
    let mut reps = DEFAULT_REPS;
    let mut sweep = false;
    let mut args = args.into_iter();
    while let Some(flag) = args.next() {
        if flag == "--sweep" {
            sweep = true;
            continue;
        }
        let value = args.next().ok_or_else(|| format!("{flag} needs a value"))?;
        let num = |v: &str| v.parse::<f64>().map_err(|e| format!("{flag} {v}: {e}"));
        let int = |v: &str| v.parse::<usize>().map_err(|e| format!("{flag} {v}: {e}"));
        match flag.as_str() {
            "--rows" => cfg.rows = int(&value)?,
            "--body-bytes" => cfg.body_bytes = int(&value)?,
            "--absent-share" => cfg.absent_share = num(&value)?,
            "--hit-share" => cfg.hit_share = num(&value)?,
            "--word" => cfg.word = value,
            "--layout" => {
                cfg.layout = match value.as_str() {
                    "plain" => Layout::Plain,
                    "dict" => Layout::Dict,
                    other => return Err(format!("--layout {other}: want plain or dict")),
                }
            }
            "--reps" => reps = int(&value)?,
            "--min-share" => min_share = num(&value)?,
            "--max-share" => max_share = num(&value)?,
            "--min-saving" => min_saving = num(&value)?,
            "--max-spread" => max_spread = num(&value)?,
            "--max-mix-gap" => max_mix_gap = num(&value)?,
            other => return Err(format!("unknown flag {other}")),
        }
    }
    if sweep && cfg.layout != Layout::Plain {
        return Err("--sweep runs layout plain only".into());
    }
    cfg.validate()?;
    Ok(Flags {
        cfg,
        bars: Bars::new(min_share, max_share, min_saving, max_spread, max_mix_gap)?,
        reps: validate_reps(reps)?,
        sweep,
    })
}

/// Passes of `pass` until `MIN_TIME` has elapsed; nanoseconds per row. `None`
/// for no rows.
fn time_per_row(rows: usize, mut pass: impl FnMut()) -> Option<f64> {
    if rows == 0 {
        return None;
    }
    let start = Instant::now();
    let mut passes: u64 = 0;
    while passes == 0 || start.elapsed() < MIN_TIME {
        pass();
        passes += 1;
    }
    Some(start.elapsed().as_nanos() as f64 / (passes as f64 * rows as f64))
        .filter(|ns| ns.is_finite())
}

/// Number of timed loops; the order of `LOOPS` is the base order.
const LOOPS: usize = 7;

struct Timed<'a> {
    reader: &'a RlogReader<'a>,
    object: &'a [u8],
    word: &'a str,
    matcher: &'a PhraseMatcher,
    cells: &'a ClassCells,
    blocks: &'a [PrecheckBlock],
}

impl Timed<'_> {
    /// `PhraseMatcher::matches` over `cells`, slices of the blocks' contiguous
    /// bytes. A class's list holds only that class's cells, so the loop tests
    /// no tag. Ns per cell of the list.
    fn reference(&self, cells: &[CellRange]) -> Option<f64> {
        time_per_row(cells.len(), || {
            black_box(count_matches(self.matcher, self.blocks, black_box(cells)));
        })
    }

    /// One timing of loop `id`, in ns per row.
    fn run(&self, id: usize, pre: &mut Precheck) -> Option<f64> {
        let rows = self.cells.all.len();
        match id {
            0 => time_per_row(rows, || {
                black_box(scan_pass(self.reader, self.object, None).expect("decode pass"));
            }),
            1 => time_per_row(rows, || {
                black_box(scan_pass(self.reader, self.object, Some(self.word)).expect("scan pass"));
            }),
            2 => self.reference(&self.cells.all),
            3 => self.reference(&self.cells.absent),
            4 => self.reference(&self.cells.byte),
            5 => self.reference(&self.cells.hit),
            6 => time_per_row(rows, || {
                let mut n = 0usize;
                for b in black_box(self.blocks) {
                    n += pre.run(b);
                }
                black_box(n);
            }),
            _ => None,
        }
    }
}

/// Runs one case; returns the printed line's verdict.
fn run_case(cfg: &Config, bars: &Bars, reps: usize) -> Result<Verdict, String> {
    let (bodies, classes, fx) = build_classified(cfg)?;
    let object = build_object(&bodies)?;
    let reader = RlogReader::new(&object, &rlog_config()).map_err(|e| format!("open: {e}"))?;
    let matcher = PhraseMatcher::new(&cfg.word);
    let blocks = precheck_blocks(&bodies);
    let cells = class_cells(&blocks, &classes);

    let decode = scan_pass(&reader, &object, None)?;
    let scan = scan_pass(&reader, &object, Some(&cfg.word))?;
    let counts = class_match_counts(&matcher, &blocks, &cells);
    let mut pre = Precheck::new(&cfg.word);
    let bits: usize = blocks.iter().map(|b| pre.run(b)).sum();
    let dict_page = body_page_is_dict(&object)?;

    let mut checks = Checks {
        scan_counts_ok: decode.returned == fx.rows as u64
            && scan.returned == fx.hit_rows as u64
            && scan.evaluated == fx.rows as u64
            && fx.non_ascii_rows == 0,
        class_counts_ok: counts == [0, 0, fx.hit_rows],
        precheck_bits_ok: bits == fx.hit_rows + fx.byte_rows,
        page_shape_ok: dict_page == (cfg.layout == Layout::Dict),
        figures_once: true,
    };

    let mut figures = Figures {
        mean_body_bytes: mean_body_bytes(&bodies),
        absent_fraction: Some(fx.absent_rows as f64 / fx.rows as f64),
        ..Figures::default()
    };
    if checks.fixture_ok() {
        let timed = Timed {
            reader: &reader,
            object: &object,
            word: &cfg.word,
            matcher: &matcher,
            cells: &cells,
            blocks: &blocks,
        };
        let mut samples: Vec<Vec<f64>> = vec![Vec::new(); LOOPS];
        let mut complete = true;
        for rep in 0..reps {
            for id in rotated_order(LOOPS, rep) {
                match timed.run(id, &mut pre) {
                    Some(ns) => samples[id].push(ns),
                    None => complete = false,
                }
            }
        }
        let med = |id: usize| median(&samples[id]);
        figures.decode_ns = med(0);
        figures.scan_ns = med(1);
        figures.reference_ns = med(2);
        figures.reference_absent_ns = med(3);
        figures.reference_byte_ns = med(4);
        figures.reference_hit_ns = med(5);
        figures.reference_mix_ns = reference_mix_ns(
            &fx,
            figures.reference_absent_ns,
            figures.reference_byte_ns,
            figures.reference_hit_ns,
        );
        figures.precheck_ns = med(6);
        figures.spread_max = if complete { spread_max(&samples) } else { None };
    }
    let text = format_figures(cfg, &fx, &figures);
    checks.figures_once = figures_present_once(&text);
    let v = verdict(&figures, &checks, bars, cfg.layout);
    println!("{}", format_line(&text, &checks, v));
    Ok(v)
}

fn main() {
    let profile = if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    };
    println!("has_word_stage0 profile={profile} clock=wall");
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
        match run_case(case, &flags.bars, flags.reps) {
            Ok(v) => verdicts.push(v),
            Err(e) => {
                eprintln!("has_word_stage0 MISS {e}");
                verdicts.push(Verdict::Miss);
            }
        }
    }
    std::process::exit(run_exit_code(&verdicts));
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_args(args: &[&str]) -> Result<Flags, String> {
        parse_from(args.iter().map(|a| a.to_string()))
    }

    #[test]
    fn defaults_parse() {
        let f = parse_args(&[]).expect("defaults");
        assert_eq!(f.cfg.rows, 1_048_576);
        assert_eq!(f.bars.max_mix_gap.to_bits(), 0.05f64.to_bits());
    }

    #[test]
    fn bad_flags_are_refused_naming_the_flag() {
        for (args, flag) in [
            (vec!["--absent-share", "1.5"], "--absent-share"),
            (vec!["--absent-share", "-0.1"], "--absent-share"),
            (vec!["--absent-share", "NaN"], "--absent-share"),
            (vec!["--absent-share", "inf"], "--absent-share"),
            (vec!["--hit-share", "1.5"], "--hit-share"),
            (vec!["--hit-share", "-0.1"], "--hit-share"),
            (vec!["--hit-share", "NaN"], "--hit-share"),
            (
                vec!["--absent-share", "0.8", "--hit-share", "0.3"],
                "--hit-share",
            ),
            (vec!["--rows", "0"], "--rows"),
            (vec!["--body-bytes", "7"], "--body-bytes"),
            (vec!["--word", "-error"], "--word"),
            (vec!["--word", ""], "--word"),
            (vec!["--max-mix-gap", "1.5"], "--max-mix-gap"),
            (vec!["--max-mix-gap", "NaN"], "--max-mix-gap"),
            (vec!["--max-mix-gap", "-0.1"], "--max-mix-gap"),
            (vec!["--reps", "2"], "--reps"),
        ] {
            let Err(e) = parse_args(&args) else {
                panic!("{args:?} was accepted");
            };
            assert!(e.contains(flag), "{args:?}: {e}");
        }
        // The edges are accepted.
        assert!(parse_args(&["--body-bytes", "8"]).is_ok());
        assert!(parse_args(&["--absent-share", "0.7", "--hit-share", "0.3"]).is_ok());
        assert!(parse_args(&["--max-mix-gap", "0"]).is_ok());
        assert!(parse_args(&["--max-mix-gap", "1"]).is_ok());
    }
}
