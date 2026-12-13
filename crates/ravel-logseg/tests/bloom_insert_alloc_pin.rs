//! Allocation pin for the writer's bloom text insert (issue #3499): tokens are
//! yielded from a stack buffer by `tokenizer::for_each_token`, not collected
//! into one `Vec` per token, so inserting text whose tokens the bloom already
//! staged allocates nothing at all.
//!
//! This file contains EXACTLY ONE test on purpose: the instrumented global
//! allocator counts every allocation in the process, so a second test running
//! concurrently in the same binary would pollute the count, as in
//! `stamp_alloc_pin.rs`.
//!
//! The test harness's own thread can still allocate while the counter runs,
//! and `unsafe_code` is forbidden, so the count cannot be limited to the
//! measuring thread. The loop is measured in [`WINDOWS`] separate windows and
//! the quietest one is asserted: a per-token allocation shows in every window,
//! a stray harness allocation in at most a few.

#![allow(clippy::expect_used)]

use std::alloc::System;

use ravel_logseg::bloom::BloomBuilder;
use ravel_logseg::tokenizer::tokens;
use ravel_logseg::writer::bloom_probe::insert_text;
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, Stats, StatsAlloc};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

/// Bodies of the ingest shape's kind: two past the exact-insert cap, which
/// skip the value front cache, then short ones that go through it.
///
/// The cache picks a slot from a value's column, length and first and last 8
/// bytes. The ASCII pair and the non-ASCII pair (the Unicode tokenizer path)
/// each agree on all of those, so each value evicts its partner and every
/// insert of it is tokenized. Only `"short"` is answered by the cache.
const TEXTS: [&str; 7] = [
    "GET /api/v1/orders/48213 completed in 12ms status=200 region=us-east-1",
    "connection reset by peer while reading response header from upstream",
    "user 7f3a9c2e retried checkout after timeout",
    "user 7f3a41d8 retried checkout after timeout",
    "Größe überschritten: İstanbul café naïve",
    "Größe überschritten: İstanbul kafé naïve",
    "short",
];
/// Of [`TEXTS`], those that go through the value front cache.
const SHORT_TEXTS: u64 = 5;
const COLUMN: u32 = 4;
/// Passes over [`TEXTS`] under the counter, per window.
const MEASURED: usize = 1_000;
/// Separately counted windows of [`MEASURED`] passes each.
const WINDOWS: usize = 5;

/// Each window's counts, in order, from running `measured` once per window.
fn windows(mut measured: impl FnMut()) -> Vec<Stats> {
    let mut counts = Vec::with_capacity(WINDOWS);
    for _ in 0..WINDOWS {
        let region = Region::new(GLOBAL);
        measured();
        counts.push(region.change());
    }
    counts
}

/// The window with the fewest allocations and reallocations.
fn quietest(counts: &[Stats]) -> Stats {
    counts
        .iter()
        .copied()
        .min_by_key(|stats| stats.allocations + stats.reallocations)
        .expect("at least one window")
}

#[test]
fn bloom_text_insert_allocates_nothing_per_token() {
    let token_count: usize = TEXTS.iter().map(|t| tokens(t).len()).sum();
    assert_eq!(token_count, 47, "the shape inserts a fixed token set");

    // Stage every key first: the bloom's own staging of a new key is a
    // one-off allocation per distinct key, not a per-token one.
    let mut builder = BloomBuilder::new(7);
    for text in TEXTS {
        insert_text(&mut builder, COLUMN, text.as_bytes());
    }

    let before = builder.staging_counts();
    let counts = windows(|| {
        for _ in 0..MEASURED {
            for text in TEXTS {
                insert_text(&mut builder, COLUMN, text.as_bytes());
            }
        }
    });
    let after = builder.staging_counts();
    let stats = quietest(&counts);

    let passes = (WINDOWS * MEASURED) as u64;
    assert_eq!(
        (
            after.texts - before.texts,
            after.texts_skipped - before.texts_skipped
        ),
        (passes * SHORT_TEXTS, passes),
        "the value front cache answers one text per pass; the rest are tokenized"
    );
    assert_eq!(after.staged, before.staged, "no new key under the counter");

    assert_eq!(
        stats.allocations,
        0,
        "inserting {} tokens allocated {} times ({} bytes) in the quietest window; \
         allocations per window: {:?}",
        MEASURED * token_count,
        stats.allocations,
        stats.bytes_allocated,
        counts.iter().map(|s| s.allocations).collect::<Vec<_>>()
    );
    assert_eq!(stats.reallocations, 0);

    // The insert still staged what it always did: the filter is a pure
    // function of the distinct keys.
    let mut want = BloomBuilder::new(7);
    for text in TEXTS {
        for tok in tokens(text) {
            want.insert(COLUMN, &tok);
        }
        if text.len() <= 64 {
            want.insert(COLUMN, text.as_bytes());
        }
    }
    assert_eq!(builder.finish_exact(), want.finish_exact());
}
