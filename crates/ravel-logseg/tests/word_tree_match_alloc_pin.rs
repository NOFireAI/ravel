//! Allocation pin for `WordTreeMatcher` (issue #5097, ADR-5086 decision 3).
//!
//! A pushed AND/OR/NOT tree of `has_word` evaluates every row through one
//! `WordTreeMatcher`, built once per scan. Each row's value is tokenized once
//! and, for up to `TREE_STACK_LEAVES` distinct leaves, the leaves' match
//! states live on the stack, so a row allocates nothing. Above the bound the
//! matcher allocates its states once per row, and this pins that it does.
//!
//! EXACTLY ONE test in this file: the instrumented global allocator counts
//! every allocation in the process, so a second test running concurrently in
//! the same binary would pollute the count.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::alloc::System;
use std::hint::black_box;

use ravel_logseg::WordTree;
use ravel_logseg::phrase::TREE_STACK_LEAVES;
use ravel_logseg::reader::WordTreeMatcher;
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

const CALLS: usize = 10_000;
const WARMUP: usize = 10;

fn leaf(w: &str) -> WordTree {
    WordTree::Leaf(w.to_string())
}

/// Searchbench Q09's shape, at least two of four words, with a phrase and a
/// NOT folded in: `(a AND b) OR (a AND c) OR ... OR (c AND d)`, AND-ed with
/// `NOT 'disk full'`.
fn q09_tree() -> WordTree {
    let words = ["error", "failed", "charge", "cache"];
    let mut pairs = Vec::new();
    for i in 0..words.len() {
        for j in i + 1..words.len() {
            pairs.push(WordTree::And(vec![leaf(words[i]), leaf(words[j])]));
        }
    }
    WordTree::And(vec![
        WordTree::Or(pairs),
        WordTree::Not(Box::new(leaf("disk full"))),
    ])
}

/// An OR of `n` distinct words.
fn wide_tree(n: usize) -> WordTree {
    WordTree::Or((0..n).map(|i| leaf(&format!("w{i}"))).collect())
}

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

fn allocations(matcher: &WordTreeMatcher, values: [&[u8]; 2]) -> (usize, usize, u64) {
    for _ in 0..WARMUP {
        black_box(matcher.matches(black_box(values[0])));
        black_box(matcher.matches(black_box(values[1])));
    }
    let region = Region::new(GLOBAL);
    let mut hits = 0usize;
    for i in 0..CALLS {
        if matcher.matches(black_box(values[i % 2])) {
            hits += 1;
        }
    }
    let stats = region.change();
    assert_eq!(stats.reallocations, 0);
    (hits, stats.allocations, stats.bytes_allocated as u64)
}

#[test]
fn word_tree_match_allocates_nothing_per_row_up_to_the_bound() {
    // ASCII path, the second pair matching only in the last tokens so every
    // leaf's state runs over the whole body; Unicode path, never matching.
    let ascii = body(
        "GET /api/v1/items?id=42 connection timeout reset disk ",
        " payment FAILED with error",
        2048,
    );
    let unicode = body("İstanbul straße ΑΒΓ connection reset disk ", "", 2048);
    assert_eq!(ascii.len(), 2048);
    assert_eq!(unicode.len(), 2048);

    let q09 = WordTreeMatcher::new(&q09_tree());
    assert_eq!(q09.distinct_leaves(), 5, "repeated words share one state");
    assert!(q09.matches(&ascii));
    assert!(!q09.matches(&unicode));
    let (hits, allocs, bytes) = allocations(&q09, [&ascii, &unicode]);
    assert_eq!(hits, CALLS / 2);
    assert_eq!(
        allocs, 0,
        "{CALLS} WordTreeMatcher rows allocated {allocs} times ({bytes} bytes)"
    );

    // At the bound, still on the stack.
    let at = WordTreeMatcher::new(&wide_tree(TREE_STACK_LEAVES));
    assert_eq!(at.distinct_leaves(), TREE_STACK_LEAVES);
    let (hits, allocs, _) = allocations(&at, [&ascii, &unicode]);
    assert_eq!((hits, allocs), (0, 0), "{TREE_STACK_LEAVES} leaves");

    // One past the bound, the fallback allocates its states per row.
    let past = WordTreeMatcher::new(&wide_tree(TREE_STACK_LEAVES + 1));
    let (hits, allocs, _) = allocations(&past, [&ascii, &unicode]);
    assert_eq!(hits, 0);
    assert_eq!(
        allocs,
        2 * CALLS,
        "two state vectors per row past the bound"
    );
}
