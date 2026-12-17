//! Thread CPU per body of tokenizing ASCII log bodies of 150 to 250 bytes held
//! as bytes (issue #4960): the validated path (`std::str::from_utf8`, then
//! `for_each_token`) against `for_each_token_bytes`, alternating arms in one
//! process. Ignored: run it in release,
//!
//! ```sh
//! cargo test --release -p ravel-codec --test tokenizer_bytes_probe -- \
//!     --ignored --nocapture tokenizer_bytes_probe
//! ```
#![allow(clippy::expect_used)]

use std::hint::black_box;

use ravel_codec::tokenizer::{for_each_token, for_each_token_bytes};

const BODIES: usize = 20_000;
/// Passes over the bodies per timed arm, so an arm runs for hundreds of
/// milliseconds against a scheduler clock that can tick in milliseconds.
const PASSES: usize = 50;
/// Alternating repetitions of the two arms.
const REPS: usize = 7;

fn thread_cpu_ns() -> u64 {
    let s = std::fs::read_to_string("/proc/thread-self/schedstat").expect("schedstat");
    s.split_whitespace()
        .next()
        .and_then(|f| f.parse().ok())
        .expect("schedstat first field")
}

fn loadavg() -> String {
    let s = std::fs::read_to_string("/proc/loadavg").expect("loadavg");
    s.split_whitespace().take(3).collect::<Vec<_>>().join(" ")
}

/// ASCII bodies of 150 to 250 bytes in the shape of an access or error log.
fn bodies() -> Vec<Vec<u8>> {
    let mut out = Vec::with_capacity(BODIES);
    for i in 0..BODIES {
        let mut b = format!(
            "2026-12-07T08:{:02}:{:02}.{:03}Z INFO GET /api/v{}/Users/{}/orders?page={} \
             status={} latency_ms={} trace_id=4bf92f3577b34da6a3ce929d0e0e{:04} \
             user_agent=Mozilla/5.0 region=us-east-{}",
            i % 60,
            i * 7 % 60,
            i % 1000,
            i % 3,
            i * 31 % 9973,
            i % 17,
            [200, 404, 500][i % 3],
            i % 997,
            i % 10_000,
            i % 4,
        )
        .into_bytes();
        let target = 150 + i * 37 % 101;
        b.truncate(target);
        while b.len() < target {
            b.extend_from_slice(b" retry");
        }
        b.truncate(target);
        out.push(b);
    }
    out
}

fn run(bodies: &[Vec<u8>], tokenize: impl Fn(&[u8], &mut u64)) -> (f64, u64) {
    let mut sink = 0u64;
    let t0 = thread_cpu_ns();
    for _ in 0..PASSES {
        for b in bodies {
            tokenize(black_box(b), &mut sink);
        }
    }
    let ns = thread_cpu_ns() - t0;
    (ns as f64 / (PASSES * bodies.len()) as f64, black_box(sink))
}

fn validated(b: &[u8], sink: &mut u64) {
    if let Ok(s) = std::str::from_utf8(b) {
        for_each_token(s, |t| *sink += t.len() as u64);
    }
}

fn from_bytes(b: &[u8], sink: &mut u64) {
    for_each_token_bytes(b, |t| *sink += t.len() as u64);
}

#[test]
#[ignore = "timing probe; run in release with --ignored --nocapture"]
fn tokenizer_bytes_probe() {
    let bodies = bodies();
    assert!(
        bodies
            .iter()
            .all(|b| (150..=250).contains(&b.len()) && b.is_ascii())
    );
    // Warm both arms.
    let (_, want) = run(&bodies, validated);
    assert_eq!(
        run(&bodies, from_bytes).1,
        want,
        "both arms emit the same tokens"
    );
    for rep in 0..REPS {
        let load = loadavg();
        // Odd repetitions run the new arm first.
        let ((old, s_old), (new, s_new)) = if rep % 2 == 0 {
            let old = run(&bodies, validated);
            (old, run(&bodies, from_bytes))
        } else {
            let new = run(&bodies, from_bytes);
            (run(&bodies, validated), new)
        };
        assert_eq!((s_old, s_new), (want, want));
        println!("rep={rep} load={load} validated_ns={old:.1} bytes_ns={new:.1}");
    }
}
