//! Page compression envelope (docs/log-segment-format.md "Page compression
//! envelope"). A page's stored bytes are its encoded codec bytes, optionally
//! zstd-compressed. The writer compresses only when the encoded page is at
//! least the 512-byte floor and zstd is strictly smaller; below the floor the
//! zstd overhead exceeds the win.

use crate::encoding::Enc;
use crate::error::LogSegError;

/// Page compression floor: pages under this many encoded bytes stay raw.
pub const COMPRESSION_FLOOR: usize = 512;
/// `comp` tag: stored raw.
pub const COMP_NONE: u8 = 0;
/// `comp` tag: zstd frame.
pub const COMP_ZSTD: u8 = 2;
/// Default per-page decompressed-size cap (zstd bomb guard).
pub const DEFAULT_MAX_UNCOMP: u64 = 64 << 20;

/// One page's descriptor, stored in the block header.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct PageDesc {
    pub column_id: u32,
    pub enc: Enc,
    pub comp: u8,
    pub len: u64,
    pub uncomp_len: u64,
}

/// The zstd frame the envelope stores for `encoded`, or `None` when it stays
/// raw: below [`COMPRESSION_FLOOR`], when zstd is not strictly smaller, or on a
/// compression backend error.
///
/// The frame comes from a compression context the calling thread keeps
/// ([`ravel_codec::zstd_frame::compress`]), not one built for the page.
/// Between calls a thread holds at most 8 MiB of contexts. At level 3, the
/// default, one is about 90 KB while the thread's pages are near 4 KB and
/// about 1.3 MB after a page of 1 MiB to 16 MiB. A thread keeps its contexts
/// until it exits.
///
/// The threads that hold one are those that have sealed a page. Compaction
/// encodes under the read gate and the ingest flush under the write gate
/// (`ravel-cpu-gate`): each runs its jobs on tokio's blocking pool, at most
/// its permit count at a time (`default_read_permits` is 2 on a server with 2
/// usable cores, otherwise `max(1, cores - 1)`, and `default_write_permits` is
/// `max(1, cores / 2)`), and runs a job below its inline floor on the calling
/// thread. The permits bound the encodes running at once, not the pool threads
/// that have run one, so the bound on threads holding a context is the pool's
/// live thread count plus the callers' threads.
fn compress_if_smaller(encoded: &[u8], zstd_level: i32) -> Option<Vec<u8>> {
    if encoded.len() < COMPRESSION_FLOOR {
        return None;
    }
    match ravel_codec::zstd_frame::compress(encoded, zstd_level) {
        Ok(z) if z.len() < encoded.len() => Some(z),
        _ => None,
    }
}

/// One candidate encoding of a page after the compression envelope: exactly
/// the bytes [`write_page`] would store for it, held so the writer can compare
/// candidates by stored size and then place the winner without compressing it
/// a second time (ADR-2135 decision 4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedPage {
    pub enc: Enc,
    pub comp: u8,
    pub stored: Vec<u8>,
    pub uncomp_len: u64,
}

impl SealedPage {
    /// Appends the stored bytes to `out` and returns the page's descriptor.
    pub fn append(&self, out: &mut Vec<u8>, column_id: u32) -> PageDesc {
        out.extend_from_slice(&self.stored);
        PageDesc {
            column_id,
            enc: self.enc,
            comp: self.comp,
            len: self.stored.len() as u64,
            uncomp_len: self.uncomp_len,
        }
    }
}

/// Passes one encoded page through the envelope, with the same floor and
/// strictly-smaller rule as [`write_page`].
pub fn seal_page(enc: Enc, encoded: Vec<u8>, zstd_level: i32) -> SealedPage {
    #[cfg(test)]
    SEALS.with(|n| n.set(n.get() + 1));
    let uncomp_len = encoded.len() as u64;
    match compress_if_smaller(&encoded, zstd_level) {
        Some(z) => SealedPage {
            enc,
            comp: COMP_ZSTD,
            stored: z,
            uncomp_len,
        },
        None => SealedPage {
            enc,
            comp: COMP_NONE,
            stored: encoded,
            uncomp_len,
        },
    }
}

#[cfg(test)]
thread_local! {
    /// Pages this thread has sealed, so a test can count the candidates a
    /// write sealed.
    pub(crate) static SEALS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Seals every candidate and keeps the one with the fewest stored bytes. The
/// candidates come in priority order and a later one replaces the current best
/// only when strictly smaller, so a tie goes to the earlier candidate. `None`
/// only for an empty candidate list.
pub fn smallest_stored(
    candidates: impl IntoIterator<Item = (Enc, Vec<u8>)>,
    zstd_level: i32,
) -> Option<SealedPage> {
    let mut best: Option<SealedPage> = None;
    for (enc, encoded) in candidates {
        let sealed = seal_page(enc, encoded, zstd_level);
        match &best {
            Some(b) if sealed.stored.len() >= b.stored.len() => {}
            _ => best = Some(sealed),
        }
    }
    best
}

/// Appends one page's stored bytes to `out` and returns its descriptor.
///
/// Compresses with zstd only when `encoded.len() >= COMPRESSION_FLOOR` and the
/// compressed form is strictly smaller; otherwise stores the encoded bytes
/// raw. A compression backend error also falls back to raw, so this never
/// fails.
pub fn write_page(
    out: &mut Vec<u8>,
    column_id: u32,
    enc: Enc,
    encoded: &[u8],
    zstd_level: i32,
) -> PageDesc {
    let uncomp_len = encoded.len() as u64;
    let (comp, stored): (u8, std::borrow::Cow<'_, [u8]>) =
        match compress_if_smaller(encoded, zstd_level) {
            Some(z) => (COMP_ZSTD, std::borrow::Cow::Owned(z)),
            None => (COMP_NONE, std::borrow::Cow::Borrowed(encoded)),
        };
    let len = stored.len() as u64;
    out.extend_from_slice(&stored);
    PageDesc {
        column_id,
        enc,
        comp,
        len,
        uncomp_len,
    }
}

/// Decodes one page's stored bytes back to its encoded codec bytes.
///
/// `bytes` is exactly the page's stored payload (`desc.len` bytes). Rejects a
/// stored length that disagrees with the descriptor, an unknown `comp` tag, an
/// `uncomp_len` above `max_uncomp` (before allocating), and a decompressed
/// length that does not equal `uncomp_len`. The decompressor allocates exactly
/// `uncomp_len` bytes so a lying frame cannot expand past the cap.
pub fn read_page(bytes: &[u8], desc: &PageDesc, max_uncomp: u64) -> Result<Vec<u8>, LogSegError> {
    if bytes.len() as u64 != desc.len {
        return Err(LogSegError::Corrupted(format!(
            "page stored length {} != descriptor {}",
            bytes.len(),
            desc.len
        )));
    }
    if desc.uncomp_len > max_uncomp {
        return Err(LogSegError::Corrupted(format!(
            "page uncomp_len {} exceeds cap {max_uncomp}",
            desc.uncomp_len
        )));
    }
    match desc.comp {
        COMP_NONE => {
            if bytes.len() as u64 != desc.uncomp_len {
                return Err(LogSegError::Corrupted(format!(
                    "raw page length {} != uncomp_len {}",
                    bytes.len(),
                    desc.uncomp_len
                )));
            }
            Ok(bytes.to_vec())
        }
        COMP_ZSTD => {
            let decoded = ravel_codec::zstd_frame::decompress(bytes, desc.uncomp_len as usize)
                .map_err(|e| LogSegError::Corrupted(format!("zstd decompress: {e}")))?;
            if decoded.len() as u64 != desc.uncomp_len {
                return Err(LogSegError::Corrupted(format!(
                    "decompressed length {} != uncomp_len {}",
                    decoded.len(),
                    desc.uncomp_len
                )));
            }
            Ok(decoded)
        }
        other => Err(LogSegError::Corrupted(format!("unknown comp tag {other}"))),
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn raw_page_below_floor_roundtrips() {
        let encoded = vec![7u8; 100];
        let mut buf = Vec::new();
        let desc = write_page(&mut buf, 5, Enc::Plain, &encoded, 3);
        assert_eq!(desc.comp, COMP_NONE);
        assert_eq!(desc.len, 100);
        assert_eq!(desc.uncomp_len, 100);
        let got = read_page(&buf, &desc, DEFAULT_MAX_UNCOMP).expect("read");
        assert_eq!(got, encoded);
    }

    #[test]
    fn compressible_page_above_floor_uses_zstd() {
        let encoded = vec![0u8; 4000];
        let mut buf = Vec::new();
        let desc = write_page(&mut buf, 1, Enc::Bitmap, &encoded, 3);
        assert_eq!(desc.comp, COMP_ZSTD);
        assert!(desc.len < desc.uncomp_len);
        assert_eq!(buf.len() as u64, desc.len);
        let got = read_page(&buf, &desc, DEFAULT_MAX_UNCOMP).expect("read");
        assert_eq!(got, encoded);
    }

    #[test]
    fn incompressible_page_above_floor_stays_raw() {
        // High-entropy bytes (blake3 keystream) that zstd cannot shrink stay
        // raw even above the floor.
        let mut encoded = Vec::new();
        let mut reader = blake3::Hasher::new().finalize_xof();
        let mut chunk = [0u8; 1024];
        blake3::OutputReader::fill(&mut reader, &mut chunk);
        encoded.extend_from_slice(&chunk);
        let mut buf = Vec::new();
        let desc = write_page(&mut buf, 2, Enc::Plain, &encoded, 3);
        assert_eq!(desc.comp, COMP_NONE);
        let got = read_page(&buf, &desc, DEFAULT_MAX_UNCOMP).expect("read");
        assert_eq!(got, encoded);
    }

    #[test]
    fn sealed_page_stores_what_write_page_stores() {
        for encoded in [vec![7u8; 100], vec![0u8; 4000]] {
            let mut direct = Vec::new();
            let desc = write_page(&mut direct, 4, Enc::Rle, &encoded, 3);
            let mut via_seal = Vec::new();
            let sealed_desc = seal_page(Enc::Rle, encoded.clone(), 3).append(&mut via_seal, 4);
            assert_eq!((sealed_desc, via_seal), (desc, direct));
        }
    }

    #[test]
    fn smallest_stored_keeps_the_earlier_candidate_on_a_tie() {
        // Under the floor both stay raw at 3 bytes: a tie.
        let got = smallest_stored([(Enc::Rle, vec![1, 2, 3]), (Enc::Plain, vec![4, 5, 6])], 3)
            .expect("candidate");
        assert_eq!((got.enc, got.stored), (Enc::Rle, vec![1, 2, 3]));
        // A later candidate that is strictly smaller after zstd wins even when
        // it is larger before it.
        let under_floor: Vec<u8> = (0..300u32).map(|i| i as u8).collect();
        let got = smallest_stored([(Enc::Plain, under_floor), (Enc::Rle, vec![0u8; 4000])], 3)
            .expect("candidate");
        assert_eq!((got.enc, got.comp), (Enc::Rle, COMP_ZSTD));
        assert!(got.stored.len() < 300);
        assert_eq!(smallest_stored(std::iter::empty(), 3), None);
    }

    #[test]
    fn rejects_uncomp_len_over_cap_before_alloc() {
        let encoded = vec![0u8; 4000];
        let mut buf = Vec::new();
        let mut desc = write_page(&mut buf, 1, Enc::Plain, &encoded, 3);
        // A hostile descriptor claiming a huge decompressed size.
        desc.uncomp_len = u64::MAX;
        assert!(matches!(
            read_page(&buf, &desc, DEFAULT_MAX_UNCOMP),
            Err(LogSegError::Corrupted(_))
        ));
    }

    #[test]
    fn rejects_lying_uncomp_len_within_cap() {
        let encoded = vec![0u8; 4000];
        let mut buf = Vec::new();
        let mut desc = write_page(&mut buf, 1, Enc::Plain, &encoded, 3);
        // Within the cap but not the true decompressed size.
        desc.uncomp_len = 3999;
        assert!(matches!(
            read_page(&buf, &desc, DEFAULT_MAX_UNCOMP),
            Err(LogSegError::Corrupted(_))
        ));
    }

    #[test]
    fn rejects_unknown_comp_tag() {
        let encoded = vec![1u8; 8];
        let mut buf = Vec::new();
        let mut desc = write_page(&mut buf, 0, Enc::Plain, &encoded, 3);
        desc.comp = 1; // lz4 is not a valid RLOG comp tag
        assert!(matches!(
            read_page(&buf, &desc, DEFAULT_MAX_UNCOMP),
            Err(LogSegError::Corrupted(_))
        ));
    }

    #[test]
    fn rejects_truncated_payload() {
        let encoded = vec![0u8; 4000];
        let mut buf = Vec::new();
        let desc = write_page(&mut buf, 1, Enc::Plain, &encoded, 3);
        assert_eq!(desc.comp, COMP_ZSTD);
        buf.truncate(buf.len() - 1);
        // The descriptor still claims the full stored length.
        assert!(matches!(
            read_page(&buf, &desc, DEFAULT_MAX_UNCOMP),
            Err(LogSegError::Corrupted(_))
        ));
    }

    fn zstd_page(len: usize, seed: u8) -> (Vec<u8>, Vec<u8>, PageDesc) {
        let encoded: Vec<u8> = (0..len)
            .map(|i| ((i / 9) as u8).wrapping_add(seed))
            .collect();
        let mut buf = Vec::new();
        let desc = write_page(&mut buf, 0, Enc::Plain, &encoded, 3);
        assert_eq!(desc.comp, COMP_ZSTD);
        (encoded, buf, desc)
    }

    #[test]
    fn consecutive_pages_of_different_sizes_decode_exactly() {
        let pages = [
            zstd_page(600, 1),
            zstd_page(90_000, 2),
            zstd_page(600, 3),
            zstd_page(7_000, 4),
        ];
        for (encoded, stored, desc) in &pages {
            assert_eq!(
                &read_page(stored, desc, DEFAULT_MAX_UNCOMP).expect("read"),
                encoded
            );
        }
    }

    #[test]
    fn truncated_or_corrupt_frame_is_corrupted_and_next_page_decodes() {
        let (encoded, stored, desc) = zstd_page(40_000, 5);
        assert_eq!(
            read_page(&stored, &desc, DEFAULT_MAX_UNCOMP).expect("warm"),
            encoded
        );

        // Descriptor agrees with the cut length, so only zstd can reject it.
        let cut = &stored[..stored.len() / 2];
        let cut_desc = PageDesc {
            len: cut.len() as u64,
            ..desc
        };
        assert!(matches!(
            read_page(cut, &cut_desc, DEFAULT_MAX_UNCOMP),
            Err(LogSegError::Corrupted(_))
        ));

        let mut bad = stored.clone();
        bad[0] ^= 0xff;
        assert!(matches!(
            read_page(&bad, &desc, DEFAULT_MAX_UNCOMP),
            Err(LogSegError::Corrupted(_))
        ));

        assert_eq!(
            read_page(&stored, &desc, DEFAULT_MAX_UNCOMP).expect("after errors"),
            encoded
        );
    }

    #[test]
    fn stored_bytes_equal_a_context_per_page_across_sizes() {
        // On one thread: a page after a larger one, after an empty one, after
        // one under the floor, and after one of its own size.
        let sizes = [4_000, 90_000, 600, 0, 4_000, 4_000, 100, 7_000, 513];
        std::thread::spawn(move || {
            for level in [1, 3] {
                for (i, len) in sizes.into_iter().enumerate() {
                    // Four byte values in xorshift order: zstd shrinks it,
                    // and which matches it takes depends on the level.
                    let mut state = (i as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
                    let encoded: Vec<u8> = (0..len)
                        .map(|_| {
                            state ^= state << 13;
                            state ^= state >> 7;
                            state ^= state << 17;
                            (state % 4) as u8
                        })
                        .collect();
                    let (comp, stored) = context_per_page(&encoded, level);
                    assert_eq!(comp == COMP_ZSTD, len >= COMPRESSION_FLOOR, "page {i}");

                    let mut written = Vec::new();
                    let desc = write_page(&mut written, 0, Enc::Plain, &encoded, level);
                    assert_eq!(desc.comp, comp, "level {level} page {i}");
                    assert!(written == stored, "level {level} page {i} of {len} bytes");
                    let sealed = seal_page(Enc::Plain, encoded, level);
                    assert_eq!(sealed.comp, comp, "level {level} page {i}");
                    assert!(sealed.stored == stored, "level {level} page {i} sealed");
                }
            }
            // Seven compressed pages a level, each through `write_page` and
            // `seal_page`: 28 frames on two contexts.
            assert_eq!(ravel_codec::zstd_frame::compress_context_stats().built, 2);
        })
        .join()
        .expect("test thread");
    }
}

/// What the envelope stores for `encoded` with a compression context built
/// and freed for the page: the reference the reused context is held to.
#[cfg(test)]
#[allow(clippy::expect_used)]
fn context_per_page(encoded: &[u8], zstd_level: i32) -> (u8, Vec<u8>) {
    if encoded.len() >= COMPRESSION_FLOOR {
        let z = zstd::bulk::compress(encoded, zstd_level).expect("compress");
        if z.len() < encoded.len() {
            return (COMP_ZSTD, z);
        }
    }
    (COMP_NONE, encoded.to_vec())
}

/// Any encoded page round-trips through the envelope, and read_page never
/// panics on an arbitrary stored payload paired with an arbitrary descriptor.
#[cfg(test)]
#[allow(clippy::expect_used)]
mod proptests {
    use super::*;
    use proptest::prelude::*;

    /// The round-trip corpus, and pages from a four-value alphabet, which
    /// zstd shrinks where it stores the corpus's arbitrary bytes raw.
    fn page() -> impl Strategy<Value = Vec<u8>> {
        prop_oneof![
            proptest::collection::vec(any::<u8>(), 0..8192),
            proptest::collection::vec(0u8..4, 0..8192),
        ]
    }

    proptest! {
        #[test]
        fn a_page_sequence_stores_what_a_context_per_page_stores(
            pages in proptest::collection::vec(page(), 1..6),
            level in proptest::sample::select(vec![1, 3, 9]),
        ) {
            for encoded in &pages {
                let (comp, stored) = context_per_page(encoded, level);
                let mut written = Vec::new();
                let desc = write_page(&mut written, 3, Enc::Plain, encoded, level);
                prop_assert_eq!(desc.comp, comp);
                prop_assert_eq!(&written, &stored, "level {}, {} bytes", level, encoded.len());
                let sealed = seal_page(Enc::Plain, encoded.clone(), level);
                prop_assert_eq!((sealed.comp, &sealed.stored), (comp, &stored));
                // The frame itself, which the envelope drops when it is not
                // smaller and never asks for under the floor.
                prop_assert_eq!(
                    ravel_codec::zstd_frame::compress(encoded, level).expect("reused"),
                    zstd::bulk::compress(encoded, level).expect("fresh")
                );
            }
        }

        #[test]
        fn write_then_read_roundtrips(encoded in proptest::collection::vec(any::<u8>(), 0..8192)) {
            let mut buf = Vec::new();
            let desc = write_page(&mut buf, 3, Enc::Plain, &encoded, 3);
            let got = read_page(&buf, &desc, DEFAULT_MAX_UNCOMP).expect("read");
            prop_assert_eq!(got, encoded);
        }

        #[test]
        fn read_never_panics(
            bytes in proptest::collection::vec(any::<u8>(), 0..512),
            comp in any::<u8>(),
            uncomp_len in any::<u64>(),
        ) {
            let desc = PageDesc {
                column_id: 0,
                enc: Enc::Plain,
                comp,
                len: bytes.len() as u64,
                uncomp_len,
            };
            let _ = read_page(&bytes, &desc, DEFAULT_MAX_UNCOMP);
        }
    }
}
