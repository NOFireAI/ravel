//! Context and allocation pin for page compression (issue #3853).
//!
//! `write_page` compressed every page on a `ZSTD_CCtx` built and freed for
//! that page. It now compresses on a context the thread keeps, so the first
//! page on a thread builds one context and a second page of the same size
//! builds none and leaves the context at the size it had.
//!
//! Two counters, because neither sees everything. libzstd takes a context's
//! memory from the C allocator, which the instrumented Rust allocator below
//! does not see: it counts one allocation per page, the frame's output buffer,
//! whether or not the context is reused. So the context is pinned through
//! `ravel_codec::zstd_frame::compress_context_stats` (contexts built on this
//! thread, and libzstd's own `ZSTD_sizeof_CCtx` for the ones it holds), and
//! the Rust allocator pins that the reuse adds no allocation of its own: one
//! per page, on the first page as on the second.
//!
//! This file contains EXACTLY ONE test on purpose: the instrumented global
//! allocator counts every allocation in the process, so a second test running
//! concurrently in the same binary would pollute the count. The workspace
//! forbids `unsafe_code`, so `stats_alloc`'s allocator is used, as in
//! `stamp_alloc_pin.rs`.

#![allow(clippy::expect_used)]

use std::alloc::System;

use ravel_codec::zstd_frame::{CompressContextStats, compress_context_stats};
use ravel_logseg::encoding::Enc;
use ravel_logseg::page::{COMP_ZSTD, write_page};
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, Stats, StatsAlloc};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

const PAGE_BYTES: usize = 4_000;
const LEVEL: i32 = 3;

fn page(seed: u8) -> Vec<u8> {
    (0..PAGE_BYTES)
        .map(|i| ((i / 9) as u8).wrapping_mul(31).wrapping_add(seed))
        .collect()
}

/// Writes one page into `out`, which has room for it, and returns what the
/// Rust allocator and the thread's contexts did meanwhile.
fn write_counted(out: &mut Vec<u8>, encoded: &[u8]) -> (Stats, CompressContextStats) {
    let before = compress_context_stats();
    let region = Region::new(GLOBAL);
    let desc = write_page(out, 0, Enc::Plain, encoded, LEVEL);
    let allocator = region.change();
    assert_eq!(desc.comp, COMP_ZSTD);
    let after = compress_context_stats();
    (
        allocator,
        CompressContextStats {
            built: after.built - before.built,
            ..after
        },
    )
}

#[test]
fn a_second_page_of_the_same_size_builds_no_context() {
    // A thread of its own, which holds no context yet whatever ran before.
    std::thread::spawn(|| {
        let (first_page, second_page) = (page(1), page(2));
        let mut out = Vec::with_capacity(2 * PAGE_BYTES);
        assert_eq!(compress_context_stats().held, 0);

        let (first_alloc, first) = write_counted(&mut out, &first_page);
        let (second_alloc, second) = write_counted(&mut out, &second_page);

        assert_eq!(first.built, 1, "the first page builds the context");
        assert_eq!(second.built, 0, "the second page builds none");
        assert_eq!((first.held, second.held), (1, 1));
        // The same bytes by libzstd's own count: no growth on the second page.
        assert_eq!(second.held_bytes, first.held_bytes);
        // About 90 KB at level 3 for a 4,000-byte page.
        assert!(
            (80_000..=100_000).contains(&first.held_bytes),
            "{} bytes held",
            first.held_bytes
        );

        // The frame's output buffer, allocated and freed, and nothing else.
        for (name, stats) in [("first", first_alloc), ("second", second_alloc)] {
            assert_eq!(
                (stats.allocations, stats.deallocations, stats.reallocations),
                (1, 1, 0),
                "{name} page: {stats:?}"
            );
        }
        assert_eq!(first_alloc.bytes_allocated, second_alloc.bytes_allocated);
    })
    .join()
    .expect("test thread");
}
