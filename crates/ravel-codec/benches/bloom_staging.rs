//! Bloom builder staging, old against new (issue #3853), under a counting
//! allocator: allocations, bytes allocated and peak bytes held per build,
//! with the peak kill band (new more than 5% above old). Its CPU figures
//! include the counter's cost on every allocation; `bloom_staging_cpu`
//! measures CPU without it. The shared harness, fixture and old builder are
//! in benches/common/bloom_staging.rs.
//!
//! ```sh
//! CARGO_BUILD_JOBS=4 cargo bench -p ravel-codec --bench bloom_staging
//! ```
//!
//! Exits 1 when the two builders' filter bytes or staging counts differ, a
//! block's novel keys per row are outside 1 to 12, a peak was not measured,
//! or the new builder's peak is more than 5% above the old one's.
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
