//! Allocation pin for `phrase_match` (issue #5020).
//!
//! `phrase_match` runs once per row on every `has_word` query. It used to
//! build a `Vec<Vec<u8>>` for the query and another for the body on every
//! call; now a query of up to 8 tokens is held on the stack and the body is
//! tokenized without allocating, so a call allocates nothing.
//!
//! EXACTLY ONE test in this file: the instrumented global allocator counts
//! every allocation in the process, so a second test running concurrently in
//! the same binary would pollute the count.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::alloc::System;
use std::hint::black_box;

use ravel_logseg::reader::{PhraseMatcher, phrase_match};
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

const CALLS: usize = 10_000;
const WARMUP: usize = 10;
const QUERY: &str = "Connection reset by";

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
fn phrase_match_allocates_nothing_per_call() {
    // ASCII path, matching only in the last tokens so the whole body is
    // scanned; Unicode path, never matching.
    let ascii = body(
        "GET /api/v1/items?id=42 connection timeout reset ",
        " connection RESET by peer",
        2048,
    );
    let unicode = body("İstanbul straße ΑΒΓ connection reset ", "", 2048);
    assert_eq!(ascii.len(), 2048);
    assert_eq!(unicode.len(), 2048);
    assert!(phrase_match(&ascii, QUERY));
    assert!(!phrase_match(&unicode, QUERY));
    let matcher = PhraseMatcher::new(QUERY);
    assert!(matcher.matches(&ascii));
    assert!(!matcher.matches(&unicode));

    for _ in 0..WARMUP {
        black_box(phrase_match(black_box(&ascii), black_box(QUERY)));
        black_box(phrase_match(black_box(&unicode), black_box(QUERY)));
    }

    let region = Region::new(GLOBAL);
    let mut hits = 0usize;
    for i in 0..CALLS {
        let value = if i % 2 == 0 { &ascii } else { &unicode };
        if phrase_match(black_box(value), black_box(QUERY)) {
            hits += 1;
        }
        if matcher.matches(black_box(value)) {
            hits += 1;
        }
    }
    let stats = region.change();

    assert_eq!(hits, CALLS);
    assert_eq!(
        stats.allocations, 0,
        "{CALLS} phrase_match calls allocated {} times ({} bytes)",
        stats.allocations, stats.bytes_allocated
    );
    assert_eq!(stats.reallocations, 0);
}
