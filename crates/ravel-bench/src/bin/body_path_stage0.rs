//! Stage 0 of epic #5699 (issue #5722): a regular expression over a JSON log
//! body against the typed attribute column holding the same field.
//!
//! Builds one set of records as two RLOG objects, A with the fields also as
//! attributes and B with the body only, and times fourteen loops, each for at
//! least half a second per repetition: the four statements on A and on B, a
//! JSON parse plus one path read over every body, `body_path_value` over every
//! body of B for three paths, the same function over the bodies in memory for
//! the first path, and the body decode of B alone. Each repetition runs every loop once, in an order that
//! rotates by one position per repetition, and a figure is the median over the
//! repetitions. The library module `body_path_stage0` describes the layouts,
//! the statements, the reader entry points and what is not timed.
//!
//! Before timing, every statement's rows on A and on B, and per `status` value
//! for statement 4, must equal the generator's, the parse must find the
//! generator's count of the target `user.id`, `body_path_value` must read the
//! generator's value from every body for each path, the decode must yield the
//! generator's body bytes, and the objects must hold
//! the attribute columns their layout names. Otherwise the verdict is
//! WRONG-FIXTURE and nothing is timed. Each timed pass is checked against the
//! same answer.
//!
//! Prints one line per statement, one each for the fixture, the parse cost,
//! the body decode, `body_path_value`, its two ratios, the object bytes and the
//! spread, each figure once, then the verdict. A MISS is a `parse_ns_per_row`
//! or `bytes_a_over_b` in its miss band, a `scan_text_ns_per_row` above 250, a
//! `scan_over_regex` above 2.5 or a `parse_over_scan` below 3.
//!
//! Flags (`--flag value`):
//!
//! - `--rows N`: records (default 1000000, at least 10000).
//! - `--reps N`: repetitions (default 5, at least 3).
//!
//! Exit codes: 0 PASS (a figure may be OUTSIDE-EXPECTED), 1 MISS, 2 a debug
//! build or a bad flag, 3 STOP-EPIC, 4 WRONG-FIXTURE, 5 BELOW-STOP, 6
//! NO-RESULT (a missing or repeated figure, a spread above the limit, or an
//! error).
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::hint::black_box;
use std::time::{Duration, Instant};

use ravel_bench::body_path_stage0::{
    ATTR_OK, ATTR_STATUS, ATTR_USER_ID, Answer, Figures, Layout, Plan, SCAN_PATHS, STATEMENTS,
    Statement, StatementFigures, USER_IDS, Verdict, attribute_columns, build_object, build_rows,
    decode_pass, figures_present_once, format_figures, mean_body_bytes, open, parse_pass,
    scan_count, scan_text_pass, scan_values_match, total_body_bytes, verdict,
};
use ravel_bench::has_word_stage0::{median, rotated_order, spread_max, validate_reps};
use ravel_logseg::FieldType;

const MIN_TIME: Duration = Duration::from_millis(500);
const SEED: u64 = 5722;
const DEFAULT_ROWS: usize = 1_000_000;
const DEFAULT_REPS: usize = 5;
/// The loops in order: the statements on A, the statements on B, the parse, the
/// scanner per path on B, the scanner on the bodies in memory, the decode of B.
const PARSE_LOOP: usize = 2 * STATEMENTS.len();
const SCAN_LOOP: usize = PARSE_LOOP + 1;
const SCAN_TEXT_LOOP: usize = SCAN_LOOP + SCAN_PATHS.len();
const DECODE_LOOP: usize = SCAN_TEXT_LOOP + 1;
const LOOPS: usize = DECODE_LOOP + 1;

fn parse_from(args: impl IntoIterator<Item = String>) -> Result<(usize, usize), String> {
    let (mut rows, mut reps) = (DEFAULT_ROWS, DEFAULT_REPS);
    let mut args = args.into_iter();
    while let Some(flag) = args.next() {
        let value = args.next().ok_or_else(|| format!("{flag} needs a value"))?;
        let int = |v: &str| v.parse::<usize>().map_err(|e| format!("{flag} {v}: {e}"));
        match flag.as_str() {
            "--rows" => rows = int(&value)?,
            "--reps" => reps = int(&value)?,
            other => return Err(format!("unknown flag {other}")),
        }
    }
    if rows < USER_IDS {
        return Err(format!(
            "--rows {rows} is below {USER_IDS}, the distinct user.id values"
        ));
    }
    Ok((rows, validate_reps(reps)?))
}

/// Passes of `pass` until `MIN_TIME` has elapsed; nanoseconds per row.
fn time_per_row(rows: usize, mut pass: impl FnMut() -> Result<(), String>) -> Result<f64, String> {
    let start = Instant::now();
    let mut passes: u64 = 0;
    while passes == 0 || start.elapsed() < MIN_TIME {
        pass()?;
        passes += 1;
    }
    Ok(start.elapsed().as_nanos() as f64 / (passes as f64 * rows as f64))
}

fn run(row_count: usize, reps: usize) -> Result<Verdict, String> {
    let rows = build_rows(row_count, SEED)?;
    let object_a = build_object(&rows, Layout::A)?;
    let object_b = build_object(&rows, Layout::B)?;
    let reader_a = open(&object_a)?;
    let reader_b = open(&object_b)?;
    let want_columns = [
        (ATTR_OK.to_string(), FieldType::Bool),
        (ATTR_STATUS.to_string(), FieldType::I64),
        (ATTR_USER_ID.to_string(), FieldType::Str),
    ];
    let mut fixture_ok = attribute_columns(&reader_a) == want_columns
        && reader_b.directories().field_dir().is_empty();

    let expected: Vec<Answer> = STATEMENTS.iter().map(|s| s.expected(&rows)).collect();
    let mut figures = Figures {
        bytes_a: Some(object_a.len() as u64),
        bytes_b: Some(object_b.len() as u64),
        mean_body_bytes: mean_body_bytes(&rows),
        ..Figures::default()
    };
    let mut plans = Vec::with_capacity(PARSE_LOOP);
    for layout in [Layout::A, Layout::B] {
        for statement in STATEMENTS {
            plans.push((layout, Plan::new(statement, layout)?));
        }
    }
    let one_pass = |id: usize| {
        let (layout, plan) = &plans[id];
        match layout {
            Layout::A => plan.run(&reader_a, &object_a),
            Layout::B => plan.run(&reader_b, &object_b),
        }
    };
    for (i, want) in expected.iter().enumerate() {
        let a = one_pass(i)?;
        let b = one_pass(STATEMENTS.len() + i)?;
        fixture_ok &= a.answer == *want && b.answer == *want && a.blocks_total == b.blocks_total;
        figures.blocks_total = Some(a.blocks_total);
        figures.statements[i] = StatementFigures {
            rows_expected: Some(want.matched),
            rows_a: Some(a.answer.matched),
            rows_b: Some(b.answer.matched),
            blocks_a: Some(a.blocks_read),
            blocks_b: Some(b.blocks_read),
            ..StatementFigures::default()
        };
    }
    let target_rows = Statement::UserId.expected(&rows).matched;
    fixture_ok &= parse_pass(&rows)? == target_rows;
    fixture_ok &= scan_values_match(&reader_b, &object_b, &rows)?;
    let body_bytes = total_body_bytes(&rows);
    fixture_ok &= decode_pass(&reader_b, &object_b)? == body_bytes;

    if fixture_ok {
        let mut samples: Vec<Vec<f64>> = vec![Vec::new(); LOOPS];
        for rep in 0..reps {
            for id in rotated_order(LOOPS, rep) {
                let ns = if id < plans.len() {
                    let want = &expected[id % STATEMENTS.len()];
                    time_per_row(rows.len(), || {
                        let pass = black_box(one_pass(black_box(id))?);
                        if pass.answer == *want {
                            Ok(())
                        } else {
                            Err(format!("loop {id} returned {:?}", pass.answer))
                        }
                    })?
                } else {
                    let path = id.checked_sub(SCAN_LOOP).and_then(|i| SCAN_PATHS.get(i));
                    let want = match path {
                        Some(p) => p.statement().expected(&rows).matched,
                        None if id == DECODE_LOOP => body_bytes,
                        None => target_rows,
                    };
                    time_per_row(rows.len(), || {
                        let n = black_box(match path {
                            Some(&path) => scan_count(&reader_b, black_box(&object_b), path)?,
                            None if id == PARSE_LOOP => parse_pass(black_box(&rows))?,
                            None if id == DECODE_LOOP => {
                                decode_pass(&reader_b, black_box(&object_b))?
                            }
                            None => scan_text_pass(black_box(&rows)),
                        });
                        if n == want {
                            Ok(())
                        } else {
                            Err(format!("loop {id} returned {n}, not {want}"))
                        }
                    })?
                };
                samples[id].push(ns);
            }
        }
        for (i, s) in figures.statements.iter_mut().enumerate() {
            s.a_ns = median(&samples[i]);
            s.b_ns = median(&samples[STATEMENTS.len() + i]);
        }
        figures.parse_ns = median(&samples[PARSE_LOOP]);
        for (i, ns) in figures.scan_ns.iter_mut().enumerate() {
            *ns = median(&samples[SCAN_LOOP + i]);
        }
        figures.scan_text_ns = median(&samples[SCAN_TEXT_LOOP]);
        figures.decode_ns = median(&samples[DECODE_LOOP]);
        figures.spread_max = spread_max(&samples);
    }
    let text = format_figures(&figures);
    print!("{text}");
    let v = verdict(&figures, fixture_ok, figures_present_once(&text));
    println!("verdict {}", v.name());
    Ok(v)
}

fn main() {
    let profile = if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    };
    if cfg!(debug_assertions) {
        eprintln!("body_path_stage0: refusing to time a debug build; rerun with --release");
        std::process::exit(2);
    }
    let (rows, reps) = match parse_from(std::env::args().skip(1)) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("body_path_stage0: {e}");
            std::process::exit(2);
        }
    };
    println!("body_path_stage0 profile={profile} clock=wall rows={rows} reps={reps} seed={SEED}");
    let code = match run(rows, reps) {
        Ok(v) => v.exit_code(),
        Err(e) => {
            println!("verdict {} {e}", Verdict::NoResult.name());
            Verdict::NoResult.exit_code()
        }
    };
    std::process::exit(code);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flags_parse_and_bad_ones_are_refused() {
        let parse = |args: &[&str]| parse_from(args.iter().map(|a| a.to_string()));
        assert_eq!(parse(&[]), Ok((DEFAULT_ROWS, DEFAULT_REPS)));
        assert_eq!(parse(&["--rows", "20000", "--reps", "3"]), Ok((20_000, 3)));
        for args in [
            &["--reps", "2"][..],
            &["--rows", "x"],
            &["--rows", "9999"],
            &["--rows"],
            &["--other", "1"],
        ] {
            assert!(parse(args).is_err(), "{args:?} was accepted");
        }
    }
}
