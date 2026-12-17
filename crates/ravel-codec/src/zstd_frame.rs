//! zstd frame decompression and compression through per-thread reused
//! contexts. `zstd::bulk::decompress` creates and frees a `ZSTD_DCtx` on every
//! call, which costs more than decoding a small page; read paths decode many
//! such frames back to back, so they go through [`decompress`] instead.
//! `zstd::bulk::compress` does the same with a `ZSTD_CCtx`, and a page writer
//! compresses many small pages back to back, so it goes through [`compress`].

use std::cell::{Cell, RefCell};
use std::io;

use zstd::bulk::{Compressor, Decompressor};

/// Compression levels a thread keeps a context for at once.
pub const COMPRESS_LEVEL_SLOTS: usize = 2;

/// A compression context that libzstd reports above this many bytes after a
/// call is freed instead of kept.
pub const MAX_RETAINED_COMPRESS_CONTEXT_BYTES: usize = 4 << 20;

struct LevelContext {
    level: i32,
    cctx: Compressor<'static>,
}

thread_local! {
    static DCTX: RefCell<Option<Decompressor<'static>>> = const { RefCell::new(None) };
    /// Most recently used first.
    static CCTX: RefCell<[Option<LevelContext>; COMPRESS_LEVEL_SLOTS]> =
        const { RefCell::new([None, None]) };
    static CCTX_BUILT: Cell<u64> = const { Cell::new(0) };
}

/// Compresses `src` into one zstd frame at `level`, through a compression
/// context this thread keeps for `level`. A context is built by
/// `Compressor::new(level)`, which is what `zstd::bulk::compress(src, level)`
/// builds for one call, and nothing else is set on it.
///
/// A call that fails frees its context, so the next call at that level builds
/// a new one. If the thread-local slot is unavailable (the thread is tearing
/// down), the call runs on a context of its own.
///
/// # Memory
///
/// A thread keeps a context for each of the [`COMPRESS_LEVEL_SLOTS`] levels it
/// used last, until the thread exits, and keeps none that libzstd reports
/// above [`MAX_RETAINED_COMPRESS_CONTEXT_BYTES`] after a call: 8 MiB per
/// thread at most. libzstd sizes a context by its level and by the inputs it
/// has compressed. Measured with `ZSTD_sizeof_CCtx` on libzstd 1.5.7, x86_64:
///
/// - level 3 (the RLOG default): about 90 KB after a 4,000-byte input, about
///   665 KB after a 64 KiB one, and about 1.3 MB after a 1 MiB one and after
///   a 16 MiB one;
/// - after a 4 MiB input, about 583 KB at level 1 and about 3.1 MB at level 6;
/// - after a 4 MiB input, about 5.8 MB at level 7 and about 11 MB at level 9,
///   both over the cap, so that call's context is freed. A level 9 context is
///   kept after a 4,000-byte input.
///
/// [`compress_context_stats`] reports what the calling thread holds.
pub fn compress(src: &[u8], level: i32) -> io::Result<Vec<u8>> {
    with_compressor(level, |cctx| cctx.compress(src))
}

/// Runs `call` on this thread's context for `level`, building one when the
/// thread holds none, then keeps the context only if `call` succeeded and
/// left it within [`MAX_RETAINED_COMPRESS_CONTEXT_BYTES`].
fn with_compressor<T>(
    level: i32,
    call: impl FnOnce(&mut Compressor<'static>) -> io::Result<T>,
) -> io::Result<T> {
    let mut cctx = match take_context(level) {
        Some(cctx) => cctx,
        None => {
            let cctx = Compressor::new(level)?;
            let _ = CCTX_BUILT.try_with(|built| built.set(built.get() + 1));
            cctx
        }
    };
    let out = call(&mut cctx);
    if out.is_ok() && cctx.context_mut().sizeof() <= MAX_RETAINED_COMPRESS_CONTEXT_BYTES {
        keep_context(level, cctx);
    }
    out
}

/// Takes this thread's context for `level` out of its slot.
fn take_context(level: i32) -> Option<Compressor<'static>> {
    CCTX.try_with(|cell| {
        let mut slots = cell.try_borrow_mut().ok()?;
        let held = slots
            .iter_mut()
            .find(|slot| slot.as_ref().is_some_and(|held| held.level == level))?;
        held.take().map(|held| held.cctx)
    })
    .ok()
    .flatten()
}

/// Puts `cctx` in the first slot. The slots before the first empty one move
/// down by one; with no empty slot the last one, the least recently used, is
/// freed.
fn keep_context(level: i32, cctx: Compressor<'static>) {
    let _ = CCTX.try_with(|cell| {
        let Ok(mut slots) = cell.try_borrow_mut() else {
            return;
        };
        let last = slots
            .iter()
            .position(Option::is_none)
            .unwrap_or(COMPRESS_LEVEL_SLOTS - 1);
        slots[..=last].rotate_right(1);
        slots[0] = Some(LevelContext { level, cctx });
    });
}

/// What the calling thread's compression contexts cost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompressContextStats {
    /// Contexts [`compress`] has built on this thread since it started.
    pub built: u64,
    /// Contexts this thread holds now.
    pub held: usize,
    /// The sum of `ZSTD_sizeof_CCtx` over the held contexts.
    pub held_bytes: usize,
}

/// The calling thread's [`CompressContextStats`].
pub fn compress_context_stats() -> CompressContextStats {
    let built = CCTX_BUILT.try_with(Cell::get).unwrap_or(0);
    let (held, held_bytes) = CCTX
        .try_with(|cell| {
            let Ok(mut slots) = cell.try_borrow_mut() else {
                return (0, 0);
            };
            slots.iter_mut().flatten().fold((0, 0), |(n, bytes), held| {
                (n + 1, bytes + held.cctx.context_mut().sizeof())
            })
        })
        .unwrap_or((0, 0));
    CompressContextStats {
        built,
        held,
        held_bytes,
    }
}

/// Decompresses one zstd frame into a fresh `Vec` of exactly `capacity`
/// bytes of capacity. Output, bound and errors are those of
/// `zstd::bulk::decompress(src, capacity)`: a frame that decodes to more than
/// `capacity` bytes, or a truncated or corrupt frame, is an `Err`.
///
/// Each frame starts from a reset context, so an earlier call (including a
/// failed one) on the same thread does not affect this one. If the
/// thread-local context is unavailable (re-entered, or the thread is tearing
/// down), this falls back to a one-shot context.
pub fn decompress(src: &[u8], capacity: usize) -> io::Result<Vec<u8>> {
    DCTX.try_with(|cell| {
        let Ok(mut slot) = cell.try_borrow_mut() else {
            return zstd::bulk::decompress(src, capacity);
        };
        let dctx = match &mut *slot {
            Some(dctx) => dctx,
            None => slot.insert(Decompressor::new()?),
        };
        dctx.decompress(src, capacity)
    })
    .unwrap_or_else(|_| zstd::bulk::decompress(src, capacity))
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn payload(len: usize, seed: u8) -> Vec<u8> {
        (0..len)
            .map(|i| ((i / 5) as u8).wrapping_mul(31).wrapping_add(seed))
            .collect()
    }

    #[test]
    fn consecutive_decodes_of_different_sizes_are_exact() {
        let big = payload(70_000, 1);
        let small = payload(900, 2);
        let mid = payload(9_000, 3);
        let zbig = zstd::bulk::compress(&big, 3).expect("compress");
        let zsmall = zstd::bulk::compress(&small, 3).expect("compress");
        let zmid = zstd::bulk::compress(&mid, 3).expect("compress");

        assert_eq!(decompress(&zsmall, small.len()).expect("small"), small);
        assert_eq!(decompress(&zbig, big.len()).expect("big"), big);
        assert_eq!(
            decompress(&zsmall, small.len()).expect("small again"),
            small
        );
        // A truncated frame leaves a streaming context mid-frame; the next
        // frame must still decode from a clean state.
        assert!(decompress(&zbig[..zbig.len() / 2], big.len()).is_err());
        assert_eq!(decompress(&zmid, mid.len()).expect("mid"), mid);
    }

    #[test]
    fn capacity_bound_is_per_call() {
        let small = payload(600, 4);
        let big = payload(50_000, 5);
        let zsmall = zstd::bulk::compress(&small, 3).expect("compress");
        let zbig = zstd::bulk::compress(&big, 3).expect("compress");

        assert_eq!(decompress(&zsmall, small.len()).expect("small"), small);
        // A later call with a larger capacity is not held to the first call's.
        assert_eq!(decompress(&zbig, big.len()).expect("big"), big);
        // And a later call with a smaller capacity is held to its own.
        assert!(decompress(&zbig, big.len() - 1).is_err());
        assert_eq!(decompress(&zsmall, small.len()).expect("small"), small);
    }

    #[test]
    fn corrupt_and_truncated_frames_error_through_the_reused_context() {
        let data = payload(20_000, 6);
        let z = zstd::bulk::compress(&data, 3).expect("compress");
        assert_eq!(decompress(&z, data.len()).expect("warm"), data);

        assert!(decompress(&z[..z.len() - 3], data.len()).is_err());
        let mut corrupt = z.clone();
        corrupt[0] ^= 0xff;
        assert!(decompress(&corrupt, data.len()).is_err());

        assert_eq!(decompress(&z, data.len()).expect("after errors"), data);
    }

    /// Runs `body` on a thread of its own, which holds no context yet.
    fn on_fresh_thread<T: Send + 'static>(body: impl FnOnce() -> T + Send + 'static) -> T {
        std::thread::spawn(body).join().expect("test thread")
    }

    /// Log-like text, so every level finds matches in it.
    fn text(len: usize, seed: u64) -> Vec<u8> {
        const WORDS: [&str; 12] = [
            "GET",
            "POST",
            "/api/v1/query",
            "/healthz",
            "status=200",
            "status=500",
            "took_ms=",
            "timeout",
            "upstream",
            "connection reset",
            "tenant=",
            "trace_id=",
        ];
        let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let mut out = Vec::with_capacity(len + 32);
        while out.len() < len {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            out.extend_from_slice(WORDS[(state % WORDS.len() as u64) as usize].as_bytes());
            if state & 0x30 == 0 {
                out.extend_from_slice(format!("{:x}", state >> 40).as_bytes());
            }
            out.push(if state & 0xf00 == 0 { b'\n' } else { b' ' });
        }
        out.truncate(len);
        out
    }

    #[test]
    fn reused_context_bytes_equal_a_fresh_context_across_sizes_and_levels() {
        // A page after one of a different size, after an empty one, after a
        // one-byte one, and after one of the same size.
        const SIZES: [usize; 10] = [4_000, 600, 70_000, 0, 4_000, 300_000, 1, 9_000, 9_000, 513];
        for level in [-131_072, -5, 0, 1, 3, 4, 6, 7, 9, 12, 15, 19, 22] {
            on_fresh_thread(move || {
                for round in 0..2 {
                    for (i, &len) in SIZES.iter().enumerate() {
                        let page = text(len, i as u64 + 1);
                        let reused = compress(&page, level).expect("reused");
                        let fresh = zstd::bulk::compress(&page, level).expect("fresh");
                        assert!(
                            reused == fresh,
                            "level {level} round {round} page {i} of {len} bytes: \
                             {} reused bytes, {} fresh",
                            reused.len(),
                            fresh.len()
                        );
                    }
                }
                // Not a comparison of two fresh contexts. Through level 6 no
                // page here takes a context over the cap, so one context
                // compressed all twenty; above it the 300,000-byte page does,
                // once a round.
                let built = compress_context_stats().built;
                if level <= 6 {
                    assert_eq!(built, 1, "level {level}");
                } else {
                    assert_eq!(built, 3, "level {level}");
                }
            });
        }
    }

    #[test]
    fn the_first_frame_builds_one_context_and_the_second_none() {
        on_fresh_thread(|| {
            let none = CompressContextStats {
                built: 0,
                held: 0,
                held_bytes: 0,
            };
            assert_eq!(compress_context_stats(), none);
            compress(&text(4_000, 1), 3).expect("first");
            let first = compress_context_stats();
            assert_eq!((first.built, first.held), (1, 1));
            compress(&text(4_000, 2), 3).expect("second");
            // Same count, and libzstd reports the same bytes: the second
            // frame did not grow the context either.
            assert_eq!(compress_context_stats(), first);
        });
    }

    #[test]
    fn a_failed_call_frees_its_context_and_the_next_call_is_exact() {
        on_fresh_thread(|| {
            let page = text(20_000, 7);
            let want = zstd::bulk::compress(&page, 3).expect("fresh");
            assert_eq!(compress(&page, 3).expect("warm"), want);
            assert_eq!(compress_context_stats().held, 1);

            // libzstd refuses a destination that cannot hold the frame.
            let mut too_small = [0u8; 4];
            let err = with_compressor(3, |cctx| cctx.compress_to_buffer(&page, &mut too_small[..]))
                .expect_err("a 4-byte destination");
            assert!(err.to_string().contains("too small"), "{err}");
            let after = compress_context_stats();
            assert_eq!((after.built, after.held, after.held_bytes), (1, 0, 0));

            assert_eq!(compress(&page, 3).expect("after the failure"), want);
            let rebuilt = compress_context_stats();
            assert_eq!((rebuilt.built, rebuilt.held), (2, 1));
        });
    }

    #[test]
    fn a_context_over_the_retention_cap_is_freed_after_its_call() {
        on_fresh_thread(|| {
            let big = text(1_100_000, 3);
            let want = zstd::bulk::compress(&big, 9).expect("fresh");
            assert_eq!(compress(&big, 9).expect("big"), want);
            let after_big = compress_context_stats();
            assert_eq!((after_big.built, after_big.held), (1, 0));

            let small = text(4_000, 4);
            let want = zstd::bulk::compress(&small, 9).expect("fresh");
            assert_eq!(compress(&small, 9).expect("small"), want);
            let after_small = compress_context_stats();
            assert_eq!((after_small.built, after_small.held), (2, 1));
            assert!(after_small.held_bytes <= MAX_RETAINED_COMPRESS_CONTEXT_BYTES);
        });
    }

    #[test]
    fn two_levels_keep_a_context_each_and_a_third_replaces_the_least_recent() {
        on_fresh_thread(|| {
            let page = text(4_000, 5);
            let exact = |level: i32| {
                let want = zstd::bulk::compress(&page, level).expect("fresh");
                assert_eq!(compress(&page, level).expect("reused"), want);
                let stats = compress_context_stats();
                (stats.built, stats.held)
            };
            assert_eq!(exact(1), (1, 1));
            assert_eq!(exact(3), (2, 2));
            assert_eq!(exact(1), (2, 2));
            assert_eq!(exact(3), (2, 2));
            // Level 1 is the least recently used, so level 6 takes its slot.
            assert_eq!(exact(6), (3, 2));
            assert_eq!(exact(3), (3, 2));
            assert_eq!(exact(1), (4, 2));
            // Which freed level 6, the least recent by then.
            assert_eq!(exact(3), (4, 2));
            assert_eq!(exact(6), (5, 2));
        });
    }

    /// `ZSTD_sizeof_CCtx` of a context after it compressed `len` bytes.
    fn context_bytes(level: i32, len: usize) -> usize {
        let mut cctx = Compressor::new(level).expect("context");
        cctx.compress(&text(len, 9)).expect("compress");
        cctx.context_mut().sizeof()
    }

    /// The figures in [`compress`]'s memory section, each within 8% so a
    /// libzstd build with other options does not fail it.
    #[test]
    fn context_sizes_match_the_documented_figures() {
        let near = |got: usize, documented: usize| {
            assert!(
                got.abs_diff(documented) * 100 <= documented * 8,
                "{got} bytes, documented as {documented}"
            );
        };
        near(context_bytes(3, 4_000), 90_000);
        near(context_bytes(3, 64 << 10), 665_000);
        near(context_bytes(3, 1 << 20), 1_300_000);
        near(context_bytes(3, 16 << 20), 1_300_000);
        near(context_bytes(1, 4 << 20), 583_000);
        near(context_bytes(6, 4 << 20), 3_100_000);
        near(context_bytes(7, 4 << 20), 5_800_000);
        near(context_bytes(9, 4 << 20), 11_000_000);
        // The split the doc draws: levels through 6 fit under the cap at any
        // size measured, level 7 does not on a large input.
        assert!(context_bytes(6, 4 << 20) <= MAX_RETAINED_COMPRESS_CONTEXT_BYTES);
        assert!(context_bytes(7, 4 << 20) > MAX_RETAINED_COMPRESS_CONTEXT_BYTES);
        assert_eq!(
            COMPRESS_LEVEL_SLOTS * MAX_RETAINED_COMPRESS_CONTEXT_BYTES,
            8 << 20
        );
    }
}

/// A sequence of frames through this thread's contexts equals the same frames
/// from a fresh context each, for arbitrary bytes (which zstd stores raw) and
/// for bytes from a four-value alphabet (which it finds matches in).
#[cfg(test)]
#[allow(clippy::expect_used)]
mod proptests {
    use super::*;
    use proptest::prelude::*;

    fn page() -> impl Strategy<Value = Vec<u8>> {
        prop_oneof![
            proptest::collection::vec(any::<u8>(), 0..8192),
            proptest::collection::vec(0u8..4, 0..8192),
        ]
    }

    proptest! {
        #[test]
        fn a_frame_sequence_equals_fresh_contexts(
            pages in proptest::collection::vec(page(), 1..6),
            level in proptest::sample::select(vec![-3, 1, 3, 6, 9, 19]),
        ) {
            for page in &pages {
                let reused = compress(page, level).expect("reused");
                let fresh = zstd::bulk::compress(page, level).expect("fresh");
                prop_assert_eq!(reused, fresh, "level {}, {} bytes", level, page.len());
            }
        }
    }
}
