//! Bloom builder staging CPU, old against new (issue #3853), under the
//! allocator the server binaries ship (jemalloc) with nothing counting
//! allocations, so the thread CPU figures carry no instrumentation cost.
//! Applies the CPU kill band: the saving per L0 line plus per L1 row below
//! 0.5 microseconds. The shared harness, fixture and old builder are in
//! benches/common/bloom_staging.rs.
//!
//! ```sh
//! CARGO_BUILD_JOBS=4 cargo bench -p ravel-codec --bench bloom_staging_cpu
//! ```
//!
//! Exits 1 when the two builders' filter bytes or staging counts differ, a
//! block's novel keys per row are outside 1 to 12, or the saving is below
//! the band.
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[path = "common/bloom_staging.rs"]
mod common;

fn main() {
    if common::run(None, "jemalloc, uncounted") {
        std::process::exit(1);
    }
}
