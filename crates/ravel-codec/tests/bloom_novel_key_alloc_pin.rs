//! Allocation pin for staging novel bloom keys (issue #3853): a key the
//! builder has not seen is appended to one arena, not boxed, so staging
//! 20,000 distinct keys allocates a few dozen times (the arena growing by
//! half, the slot table doubling, the front cache), not once per key.
//!
//! This file contains EXACTLY ONE test on purpose: the instrumented global
//! allocator counts every allocation in the process, so a second test running
//! concurrently in the same binary would pollute the count. The harness's own
//! thread can still allocate while the counter runs, so the staging is
//! measured in [`WINDOWS`] separate windows and the quietest one is asserted.

#![allow(clippy::expect_used)]

use std::alloc::System;

use ravel_codec::bloom::BloomBuilder;
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, Stats, StatsAlloc};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

const KEYS: u32 = 20_000;
const WINDOWS: usize = 5;
/// The arena is allocated at 256 bytes and grown by half 17 times to hold
/// 20,000 16-byte entries (18 allocations), the
/// slot table doubles from 16 to 32,768 slots (12), and the key front cache
/// is allocated once: 31 in all, measured. The bound leaves room for a
/// growth policy change; one allocation per key is 20,000.
const MAX_ALLOCATIONS: u64 = 64;

#[test]
fn staging_novel_keys_allocates_logarithmically_not_per_key() {
    let tokens: Vec<Vec<u8>> = (0..KEYS)
        .map(|i| format!("token-{i:05}").into_bytes())
        .collect();
    let mut windows: Vec<Stats> = Vec::with_capacity(WINDOWS);
    let mut filters = Vec::with_capacity(WINDOWS);
    for _ in 0..WINDOWS {
        let mut b = BloomBuilder::new(7);
        let region = Region::new(GLOBAL);
        for t in &tokens {
            b.insert(3, t);
        }
        windows.push(region.change());
        assert_eq!(b.staging_counts().staged, u64::from(KEYS));
        filters.push(b.finish());
    }
    let quietest = windows
        .iter()
        .min_by_key(|s| s.allocations + s.reallocations)
        .expect("at least one window");
    let count = (quietest.allocations + quietest.reallocations) as u64;
    assert!(
        count <= MAX_ALLOCATIONS,
        "staging {KEYS} novel keys allocated {count} times in the quietest window; \
         per window: {:?}",
        windows
            .iter()
            .map(|s| s.allocations + s.reallocations)
            .collect::<Vec<_>>()
    );
    assert!(filters.windows(2).all(|w| w[0] == w[1]));
}
