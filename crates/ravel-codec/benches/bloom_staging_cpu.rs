//! Bloom builder staging CPU, two earlier builders (`old`, issue #3853, and
//! `base`, issue #5421) against new, under the allocator the server binaries
//! ship (jemalloc) with nothing counting allocations, so the thread CPU
//! figures carry no instrumentation cost. Applies the CPU bands: the saving
//! against old per L0 line plus per L1 row below 0.5 microseconds, and new
//! against base more than 2% up on the L0 block or less than 15% down on the
//! L1 block. The shared harness, fixture and earlier builders are in
//! benches/common/bloom_staging.rs.
//!
//! ```sh
//! CARGO_BUILD_JOBS=4 cargo bench -p ravel-codec --bench bloom_staging_cpu
//! ```
//!
//! Exits 1 when the builders' filter bytes, keys or novel keys differ, new
//! probes more than base, a block's novel keys per row are outside 1 to 12, a
//! CPU figure is outside its band, the crate's tokenizer and the reference copy
//! yield different tokens, or a phase row is missing, repeated or outside its
//! band.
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
