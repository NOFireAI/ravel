//! Bloom builder staging, two earlier builders (`old`, issue #3853, and
//! `base`, issue #5421) against new, under a counting allocator: allocations,
//! bytes allocated and peak bytes held per build, with the peak bands (new
//! more than 5% above old, or more than 10% above base). Its CPU figures
//! include the counter's cost on every allocation; `bloom_staging_cpu`
//! measures CPU without it. The shared harness, fixture and earlier builders
//! are in benches/common/bloom_staging.rs.
//!
//! ```sh
//! CARGO_BUILD_JOBS=4 cargo bench -p ravel-codec --bench bloom_staging
//! ```
//!
//! Exits 1 when the builders' filter bytes, keys or novel keys differ, new
//! probes more than base, a block's novel keys per row are outside 1 to 12, a
//! peak was not measured, the new builder's peak is outside a band, the
//! crate's tokenizer and the reference copy yield different tokens, or a phase
//! row is missing, repeated or outside its band.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::alloc::System;

use stats_alloc::{INSTRUMENTED_SYSTEM, StatsAlloc};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

#[path = "common/bloom_staging.rs"]
mod common;

fn main() {
    if common::run(Some(GLOBAL), "system, counted by stats_alloc") {
        std::process::exit(1);
    }
}
