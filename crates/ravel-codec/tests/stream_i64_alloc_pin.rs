//! Allocation pin for `stream_i64` (issue #4861): handing over the values of
//! an i64 page allocates nothing, in every integer encoding.
//!
//! This file contains EXACTLY ONE test on purpose: it installs the instrumented
//! global allocator, which counts every allocation in the process, so a second
//! test running concurrently in the same binary would pollute the count. The
//! harness's own thread can still allocate while the counter runs, so each page
//! is streamed in [`WINDOWS`] windows and the quietest one is asserted.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::alloc::System;

use ravel_codec::encoding::{Enc, I64Chunk, encode_i64, stream_i64};
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

const VALUES: i64 = 100_000;
/// Separately counted windows of each page.
const WINDOWS: usize = 5;

#[test]
fn streaming_an_i64_page_allocates_nothing() {
    // One input per encoding the writer picks, so each page is a real one.
    let mixed = |i: i64| i.wrapping_mul(0x9E37_79B9_7F4A_7C15_u64 as i64);
    let inputs: [(Enc, Box<dyn Fn(i64) -> i64>); 6] = [
        (Enc::Constant, Box::new(|_| 7)),
        (Enc::Rle, Box::new(move |i| mixed(i / 11))),
        (Enc::ForBitpack, Box::new(|i| i % 11)),
        (
            Enc::Plain,
            Box::new(move |i| if i % 50 == 0 { mixed(i) } else { mixed(i) & 63 }),
        ),
        (
            Enc::DeltaZigzag,
            Box::new(move |i| i * 1_000_000 + (mixed(i) & 63) * i64::from(i % 50 != 0)),
        ),
        (Enc::DoubleDelta, Box::new(|i| i * 1_000_000_007)),
    ];
    for (want, value) in inputs {
        let values: Vec<i64> = (0..VALUES).map(value).collect();
        let (enc, page) = encode_i64(&values);
        assert_eq!(enc, want);
        let sum = values.iter().fold(0i64, |sum, v| sum.wrapping_add(*v));
        let quietest = (0..WINDOWS)
            .map(|_| {
                let region = Region::new(GLOBAL);
                let mut streamed = 0i64;
                let result = stream_i64(enc, &page, values.len(), |chunk| match chunk {
                    I64Chunk::Repeat { value, count } => {
                        streamed = streamed.wrapping_add(value.wrapping_mul(count as i64));
                    }
                    I64Chunk::Values(values) => {
                        streamed = values.iter().fold(streamed, |sum, v| sum.wrapping_add(*v));
                    }
                });
                let change = region.change();
                result.expect("valid page");
                assert_eq!(streamed, sum, "{enc:?}");
                change.allocations + change.reallocations
            })
            .min();
        assert_eq!(quietest, Some(0), "{enc:?}");
    }
}
