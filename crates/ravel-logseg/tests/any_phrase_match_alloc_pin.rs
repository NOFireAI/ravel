//! Allocation pin for `AnyPhraseMatcher` (issue #5021).
//!
//! A pushed OR of `has_word` evaluates every row through one
//! `AnyPhraseMatcher`, built once per scan. Each row's value is tokenized
//! once and the words' match states live on the stack, so a row allocates
//! nothing.
//!
//! EXACTLY ONE test in this file: the instrumented global allocator counts
//! every allocation in the process, so a second test running concurrently in
//! the same binary would pollute the count.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::alloc::System;
use std::hint::black_box;

use ravel_logseg::reader::AnyPhraseMatcher;
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

const CALLS: usize = 10_000;
const WARMUP: usize = 10;
/// Four words of one to three tokens.
const WORDS: [&str; 4] = ["refused", "Connection reset by", "disk full", "OOM"];

/// A body of exactly `len` bytes built by repeating `filler`, with `tail`
/// at its end.
fn body(filler: &str, tail: &str, len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(len);
    while out.len() + filler.len() + tail.len() <= len {
        out.extend_from_slice(filler.as_bytes());
    }
    out.extend_from_slice(tail.as_bytes());
    while out.len() < len {
        out.insert(0, b' ');
    }
    out
}

#[test]
fn any_phrase_match_allocates_nothing_per_row() {
    // ASCII path, matching only the second word in the last tokens so every
    // word's state runs over the whole body; Unicode path, never matching.
    let ascii = body(
        "GET /api/v1/items?id=42 connection timeout reset disk ",
        " connection RESET by peer",
        2048,
    );
    let unicode = body("İstanbul straße ΑΒΓ connection reset disk ", "", 2048);
    assert_eq!(ascii.len(), 2048);
    assert_eq!(unicode.len(), 2048);
    let matcher = AnyPhraseMatcher::new(&WORDS);
    assert!(matcher.matches(&ascii));
    assert!(!matcher.matches(&unicode));

    for _ in 0..WARMUP {
        black_box(matcher.matches(black_box(&ascii)));
        black_box(matcher.matches(black_box(&unicode)));
    }

    let region = Region::new(GLOBAL);
    let mut hits = 0usize;
    for i in 0..CALLS {
        let value = if i % 2 == 0 { &ascii } else { &unicode };
        if matcher.matches(black_box(value)) {
            hits += 1;
        }
    }
    let stats = region.change();

    assert_eq!(hits, CALLS / 2);
    assert_eq!(
        stats.allocations, 0,
        "{CALLS} AnyPhraseMatcher rows allocated {} times ({} bytes)",
        stats.allocations, stats.bytes_allocated
    );
    assert_eq!(stats.reallocations, 0);
}
