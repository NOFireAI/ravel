//! The bloom staging comparison shared by the `bloom_staging` and
//! `bloom_staging_cpu` benches (issues #3853 and #5421): two private copies
//! of earlier builders, `old` from before one-lookup staging and `base` from
//! before the one-shot key hash and the 16,384-slot key cache, against the
//! crate's `BloomBuilder`, interleaved, over two block shapes:
//!
//! - L0: one block of 5,600 rows of the logs ingest CPU bench's cluster shape
//!   (benchmarks/logs-ingest-cpu/README.md), drawn over one shard's 1,250
//!   streams and sorted by stream, staged as the columnar writer stages a
//!   block: every row's body and severity text, then each string column's
//!   cells in block row order with a repeat of the previous cell skipped, a
//!   stream's constant fields once per block.
//! - L1: one block of 8,192 rows of two streams of the same fleet, staged
//!   the same way.
//!
//! Per shape and implementation it prints keys inserted, front-cache hits,
//! probes, novel keys, thread CPU per build, nanoseconds per novel key and
//! microseconds per row, and with a counting allocator the allocations,
//! bytes allocated and peak bytes held per build. It then prints the change
//! of new against base per shape, the median of the rounds' differences, and
//! the length and BLAKE3 digest of the filter.
//!
//! Then come the phases of the crate builder's build, one row each per shape:
//! tokenizing alone with a private copy of the earlier ASCII loop and with the
//! crate's tokenizer, the staging calls (feed), and `finish_exact` (finish).
//! Feed and finish are read inside the builds the span covers, and must add to
//! the build span within 3%.
//!
//! The copies are compiled into the bench and `new` into the crate: with
//! `new` still the code `base` copies, it read about 2.5% slower than `base`
//! (benchmarks/logs-ingest-cpu/bloom-front-cache-5421.md). All three builders
//! call the crate's tokenizer, so a change to it moves all three.

use std::alloc::System;
use std::hint::black_box;
use std::ops::{ControlFlow, RangeInclusive};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use ravel_codec::bloom::BloomBuilder;
use ravel_codec::tokenizer::for_each_token_bytes;
use stats_alloc::{Region, Stats, StatsAlloc};

mod cluster_blocks;

use cluster_blocks::{Block, EXACT_MAX, l0_and_l1};

/// The counting allocator, when the bench target installs one.
pub type Counter = Option<&'static StatsAlloc<System>>;

const SEED: u64 = 0x3853;
/// A multiple of 3, so each implementation goes first in as many rounds.
const ROUNDS: usize = 12;
/// Builds of one shape by one implementation per round.
const REPS: usize = 20;
/// The acceptance bands of issue #5421, `new` against `base` in percent.
const L0_CPU_BAND_PCT: f64 = 2.0;
const L1_CPU_BAND_PCT: f64 = -15.0;
const PEAK_BASE_BAND_PCT: f64 = 10.0;

const TOKENIZE_REFERENCE: &str = "tokenize-only, reference copy";
const TOKENIZE_CRATE: &str = "tokenize-only, crate tokenizer";
const FEED: &str = "feed";
const FINISH: &str = "finish";
/// The phase bands, in percent: the reference tokenizer of finish, which no
/// tokenizer change moves; the crate's tokenizer of the reference (at least 25%
/// lower, issue #5421); and feed, finish and their sum of the build span.
const TOKENIZE_REFERENCE_BAND_PCT: RangeInclusive<f64> = 50.0..=200.0;
const TOKENIZE_CRATE_BAND_PCT: RangeInclusive<f64> = 0.0..=75.0;
const FEED_BAND_PCT: RangeInclusive<f64> = 50.0..=90.0;
const FINISH_BAND_PCT: RangeInclusive<f64> = 10.0..=50.0;
const SUM_BAND_PCT: RangeInclusive<f64> = 97.0..=103.0;

/// The builder before one-lookup staging, copied from
/// crates/ravel-codec/src/bloom.rs at the dispatch commit: a SipHash
/// `HashSet<Box<[u8]>>` probed with `contains` then `insert`, and a second
/// `HashSet` of hash triples built in `finish` to size the filter.
mod old {
    use std::collections::HashSet;

    use ravel_codec::tokenizer::for_each_token;

    const K: u8 = 7;
    const BLOCK_BITS: u64 = 512;
    const BITS_PER_ELEM: f64 = 9.585;
    const RECENT_MAX: usize = 64;
    const RECENT_KEY_BITS: u32 = 9;
    const RECENT_VALUE_BITS: u32 = 8;
    const EMPTY_SLOT: u8 = u8::MAX;

    #[derive(Clone, Copy)]
    struct RecentSlot {
        column_id: u32,
        len: u8,
        staged: bool,
        bytes: [u8; RECENT_MAX],
    }

    impl RecentSlot {
        const EMPTY: RecentSlot = RecentSlot {
            column_id: 0,
            len: EMPTY_SLOT,
            staged: false,
            bytes: [0; RECENT_MAX],
        };

        fn holds(&self, column_id: u32, bytes: &[u8]) -> bool {
            usize::from(self.len) == bytes.len()
                && self.column_id == column_id
                && self.bytes[..bytes.len()] == *bytes
        }

        fn set(&mut self, column_id: u32, bytes: &[u8], staged: bool) {
            self.column_id = column_id;
            self.len = bytes.len() as u8;
            self.staged = staged;
            self.bytes[..bytes.len()].copy_from_slice(bytes);
        }
    }

    fn recent_index(column_id: u32, bytes: &[u8], bits: u32) -> usize {
        const M: u64 = 0x9E37_79B9_7F4A_7C15;
        let n = bytes.len();
        let mut head = [0u8; 8];
        let mut tail = [0u8; 8];
        if n >= 8 {
            head.copy_from_slice(&bytes[..8]);
            tail.copy_from_slice(&bytes[n - 8..]);
        } else {
            head[..n].copy_from_slice(bytes);
        }
        let mut h = ((u64::from(column_id) << 32) | n as u64).wrapping_mul(M);
        h = (h ^ u64::from_le_bytes(head)).wrapping_mul(M);
        h = (h ^ u64::from_le_bytes(tail)).wrapping_mul(M);
        (h >> (64 - bits)) as usize
    }

    struct KeyHash {
        block: u64,
        g1: u64,
        g2: u64,
    }

    fn key_hash(seed: u64, column_id: u32, token: &[u8]) -> KeyHash {
        let mut hasher = blake3::Hasher::new();
        hasher.update(&seed.to_le_bytes());
        hasher.update(&column_id.to_le_bytes());
        hasher.update(token);
        let digest = hasher.finalize();
        let bytes = digest.as_bytes();
        let le = |range: std::ops::Range<usize>| {
            let mut a = [0u8; 8];
            a.copy_from_slice(&bytes[range]);
            u64::from_le_bytes(a)
        };
        KeyHash {
            block: le(0..8),
            g1: le(8..16),
            g2: le(16..24) | 1,
        }
    }

    fn probe_bits(h: &KeyHash, k: u8, block_count: u64) -> impl Iterator<Item = u64> {
        let base = (h.block % block_count) * BLOCK_BITS;
        let g1 = h.g1;
        let g2 = h.g2;
        (0..u64::from(k)).map(move |i| base + (g1.wrapping_add(i.wrapping_mul(g2)) % BLOCK_BITS))
    }

    fn set_bit(bits: &mut [u8], bit: u64) {
        bits[(bit / 8) as usize] |= 1u8 << ((bit % 8) as u32);
    }

    fn put_uvarint(out: &mut Vec<u8>, mut v: u64) {
        while v >= 0x80 {
            out.push((v as u8) | 0x80);
            v >>= 7;
        }
        out.push(v as u8);
    }

    #[derive(Clone, Copy, Default)]
    pub struct Counts {
        pub keys: u64,
        pub keys_cached: u64,
        pub probes: u64,
        pub staged: u64,
    }

    pub struct OldBuilder {
        seed: u64,
        staged: HashSet<Box<[u8]>>,
        scratch: Vec<u8>,
        recent_keys: Vec<RecentSlot>,
        recent_values: Vec<RecentSlot>,
        pub counts: Counts,
    }

    impl OldBuilder {
        pub fn new(seed: u64) -> Self {
            OldBuilder {
                seed,
                staged: HashSet::default(),
                scratch: Vec::new(),
                recent_keys: Vec::new(),
                recent_values: Vec::new(),
                counts: Counts::default(),
            }
        }

        pub fn insert(&mut self, column_id: u32, token: &[u8]) {
            self.counts.keys += 1;
            if token.len() > RECENT_MAX {
                self.stage(column_id, token);
                return;
            }
            if self.recent_keys.is_empty() {
                self.recent_keys = vec![RecentSlot::EMPTY; 1 << RECENT_KEY_BITS];
            }
            let slot = recent_index(column_id, token, RECENT_KEY_BITS);
            if self.recent_keys[slot].holds(column_id, token) {
                self.counts.keys_cached += 1;
                return;
            }
            self.stage(column_id, token);
            self.recent_keys[slot].set(column_id, token, true);
        }

        fn stage(&mut self, column_id: u32, token: &[u8]) {
            self.scratch.clear();
            self.scratch.extend_from_slice(&column_id.to_le_bytes());
            self.scratch.extend_from_slice(token);
            self.counts.probes += 1;
            if !self.staged.contains(self.scratch.as_slice()) {
                self.counts.staged += 1;
                self.staged.insert(self.scratch.as_slice().into());
            }
        }

        pub fn insert_text(&mut self, column_id: u32, value: &[u8], exact_max: usize) {
            let exact = value.len() <= exact_max;
            let slot = if value.len() <= RECENT_MAX {
                if self.recent_values.is_empty() {
                    self.recent_values = vec![RecentSlot::EMPTY; 1 << RECENT_VALUE_BITS];
                }
                let i = recent_index(column_id, value, RECENT_VALUE_BITS);
                let cached = &self.recent_values[i];
                if cached.holds(column_id, value) {
                    if cached.staged || !exact {
                        return;
                    }
                    self.insert(column_id, value);
                    self.recent_values[i].staged = true;
                    return;
                }
                Some(i)
            } else {
                None
            };
            if let Ok(s) = std::str::from_utf8(value) {
                for_each_token(s, |tok| self.insert(column_id, tok));
            }
            if exact {
                self.insert(column_id, value);
            }
            if let Some(i) = slot {
                self.recent_values[i].set(column_id, value, exact);
            }
        }

        pub fn finish_exact(mut self) -> Vec<u8> {
            drop(std::mem::take(&mut self.recent_keys));
            drop(std::mem::take(&mut self.recent_values));
            let mut triples: HashSet<(u64, u64, u64)> = HashSet::with_capacity(self.staged.len());
            for key in self.staged.drain() {
                let mut col = [0u8; 4];
                col.copy_from_slice(&key[..4]);
                let column_id = u32::from_le_bytes(col);
                let h = key_hash(self.seed, column_id, &key[4..]);
                triples.insert((h.block, h.g1, h.g2));
            }
            let n = triples.len() as f64;
            let target = (n * BITS_PER_ELEM).ceil() as u64;
            let m_bits = target.max(BLOCK_BITS).div_ceil(BLOCK_BITS) * BLOCK_BITS;
            let block_count = m_bits / BLOCK_BITS;
            let mut bits = vec![0u8; (m_bits / 8) as usize];
            for (block, g1, g2) in &triples {
                let h = KeyHash {
                    block: *block,
                    g1: *g1,
                    g2: *g2,
                };
                for bit in probe_bits(&h, K, block_count) {
                    set_bit(&mut bits, bit);
                }
            }
            let mut out = Vec::new();
            put_uvarint(&mut out, m_bits);
            out.push(K);
            out.extend_from_slice(&self.seed.to_le_bytes());
            out.extend_from_slice(&bits);
            out
        }
    }
}

/// The builder before the one-shot key hash and the 16,384-slot key cache
/// (issue #5421), copied from crates/ravel-codec/src/bloom.rs at the dispatch
/// commit a0ce462: a direct-mapped key cache of 512 slots of 72 bytes in
/// front of the arena-staged set, and one BLAKE3 hasher fed three updates per
/// staged key. The token-sink calls and the test hooks are left out.
mod base {
    use std::collections::HashSet;
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};

    use ravel_codec::tokenizer::for_each_token;

    const K: u8 = 7;
    const BLOCK_BITS: u64 = 512;
    const BITS_PER_ELEM: f64 = 9.585;
    const RECENT_MAX: usize = 64;
    const RECENT_KEY_BITS: u32 = 9;
    const RECENT_VALUE_BITS: u32 = 8;
    const EMPTY_SLOT: u8 = u8::MAX;

    #[derive(Clone, Copy)]
    struct RecentSlot {
        column_id: u32,
        len: u8,
        staged: bool,
        bytes: [u8; RECENT_MAX],
    }

    impl RecentSlot {
        const EMPTY: RecentSlot = RecentSlot {
            column_id: 0,
            len: EMPTY_SLOT,
            staged: false,
            bytes: [0; RECENT_MAX],
        };

        fn holds(&self, column_id: u32, bytes: &[u8]) -> bool {
            usize::from(self.len) == bytes.len()
                && self.column_id == column_id
                && self.bytes[..bytes.len()] == *bytes
        }

        fn set(&mut self, column_id: u32, bytes: &[u8], staged: bool) {
            self.column_id = column_id;
            self.len = bytes.len() as u8;
            self.staged = staged;
            self.bytes[..bytes.len()].copy_from_slice(bytes);
        }
    }

    fn recent_index(column_id: u32, bytes: &[u8], bits: u32) -> usize {
        const M: u64 = 0x9E37_79B9_7F4A_7C15;
        let n = bytes.len();
        let mut head = [0u8; 8];
        let mut tail = [0u8; 8];
        if n >= 8 {
            head.copy_from_slice(&bytes[..8]);
            tail.copy_from_slice(&bytes[n - 8..]);
        } else {
            head[..n].copy_from_slice(bytes);
        }
        let mut h = ((u64::from(column_id) << 32) | n as u64).wrapping_mul(M);
        h = (h ^ u64::from_le_bytes(head)).wrapping_mul(M);
        h = (h ^ u64::from_le_bytes(tail)).wrapping_mul(M);
        (h >> (64 - bits)) as usize
    }

    struct KeyHash {
        block: u64,
        g1: u64,
        g2: u64,
    }

    fn key_hash(seed: u64, column_id: u32, token: &[u8]) -> KeyHash {
        let mut hasher = blake3::Hasher::new();
        hasher.update(&seed.to_le_bytes());
        hasher.update(&column_id.to_le_bytes());
        hasher.update(token);
        let digest = hasher.finalize();
        let bytes = digest.as_bytes();
        let le = |range: std::ops::Range<usize>| {
            let mut a = [0u8; 8];
            a.copy_from_slice(&bytes[range]);
            u64::from_le_bytes(a)
        };
        KeyHash {
            block: le(0..8),
            g1: le(8..16),
            g2: le(16..24) | 1,
        }
    }

    fn probe_bits(h: &KeyHash, k: u8, block_count: u64) -> impl Iterator<Item = u64> {
        let base = (h.block % block_count) * BLOCK_BITS;
        let g1 = h.g1;
        let g2 = h.g2;
        (0..u64::from(k)).map(move |i| base + (g1.wrapping_add(i.wrapping_mul(g2)) % BLOCK_BITS))
    }

    fn distinct_triples(triples: &mut [(u64, u64, u64)]) -> usize {
        let n = triples.len();
        if n < 2 {
            return n;
        }
        let bits = n.saturating_mul(8).next_power_of_two().trailing_zeros();
        let bucket = |t: &(u64, u64, u64)| (t.0 >> (64 - bits)) as usize;
        let words = ((1usize << bits) / 64).max(1);
        let mut once = vec![0u64; words];
        let mut twice = vec![0u64; words];
        for t in triples.iter() {
            let b = bucket(t);
            let (w, m) = (b / 64, 1u64 << (b % 64));
            if once[w] & m != 0 {
                twice[w] |= m;
            } else {
                once[w] |= m;
            }
        }
        drop(once);
        let mut shared = 0;
        for i in 0..n {
            let b = bucket(&triples[i]);
            if twice[b / 64] & (1u64 << (b % 64)) != 0 {
                triples.swap(shared, i);
                shared += 1;
            }
        }
        let shared = &mut triples[..shared];
        shared.sort_unstable();
        n - shared.windows(2).filter(|w| w[0] == w[1]).count()
    }

    fn set_bit(bits: &mut [u8], bit: u64) {
        bits[(bit / 8) as usize] |= 1u8 << ((bit % 8) as u32);
    }

    fn put_uvarint(out: &mut Vec<u8>, mut v: u64) {
        while v >= 0x80 {
            out.push((v as u8) | 0x80);
            v >>= 7;
        }
        out.push(v as u8);
    }

    #[derive(Clone, Copy, Default)]
    pub struct Counts {
        pub keys: u64,
        pub keys_cached: u64,
        pub probes: u64,
        pub staged: u64,
    }

    pub struct BaseBuilder {
        seed: u64,
        staged: StagedKeys,
        recent_keys: Vec<RecentSlot>,
        recent_values: Vec<RecentSlot>,
        pub counts: Counts,
    }

    #[derive(Clone, Copy)]
    struct Slot {
        tag: u32,
        at: u32,
    }

    impl Slot {
        const EMPTY: Slot = Slot { tag: 0, at: 0 };
    }

    const LONG_LEN: u8 = u8::MAX;
    const ARENA_LIMIT: usize = u32::MAX as usize - 1;

    #[derive(Default)]
    struct StagedKeys {
        hasher: RandomState,
        bytes: Vec<u8>,
        slots: Vec<Slot>,
        keys: usize,
        overflow: HashSet<Box<[u8]>>,
        limit: usize,
    }

    fn arena_entry(bytes: &[u8], at: usize) -> (u32, &[u8], usize) {
        let mut col = [0u8; 4];
        col.copy_from_slice(&bytes[at..at + 4]);
        let (len, start) = if bytes[at + 4] < LONG_LEN {
            (usize::from(bytes[at + 4]), at + 5)
        } else {
            let mut len = [0u8; 4];
            len.copy_from_slice(&bytes[at + 5..at + 9]);
            (u32::from_le_bytes(len) as usize, at + 9)
        };
        (
            u32::from_le_bytes(col),
            &bytes[start..start + len],
            start + len,
        )
    }

    impl StagedKeys {
        fn new() -> Self {
            StagedKeys {
                limit: ARENA_LIMIT,
                ..StagedKeys::default()
            }
        }

        fn insert(&mut self, column_id: u32, token: &[u8]) -> bool {
            let mut hasher = self.hasher.build_hasher();
            hasher.write(&column_id.to_le_bytes());
            hasher.write(token);
            let tag = (hasher.finish() >> 32) as u32;
            if (self.keys + 1) * 4 > self.slots.len() * 3 {
                self.grow();
            }
            let mask = self.slots.len() - 1;
            let mut i = tag as usize & mask;
            loop {
                let slot = self.slots[i];
                if slot.at == 0 {
                    break;
                }
                if slot.tag == tag {
                    let (c, t, _) = arena_entry(&self.bytes, slot.at as usize - 1);
                    if c == column_id && t == token {
                        return false;
                    }
                }
                i = (i + 1) & mask;
            }
            let at = self.bytes.len();
            let head = if token.len() < usize::from(LONG_LEN) {
                5
            } else {
                9
            };
            let need = head + token.len();
            let fits = at.checked_add(need).is_some_and(|end| end <= self.limit);
            let at_plus_one = match u32::try_from(at + 1) {
                Ok(v) if fits => v,
                _ => return self.insert_overflow(column_id, token),
            };
            if self.bytes.capacity() - at < need {
                self.bytes
                    .reserve_exact(need.max(self.bytes.capacity() / 2).max(256));
            }
            self.bytes.extend_from_slice(&column_id.to_le_bytes());
            if head == 5 {
                self.bytes.push(token.len() as u8);
            } else {
                self.bytes.push(LONG_LEN);
                self.bytes
                    .extend_from_slice(&(token.len() as u32).to_le_bytes());
            }
            self.bytes.extend_from_slice(token);
            self.slots[i] = Slot {
                tag,
                at: at_plus_one,
            };
            self.keys += 1;
            true
        }

        fn insert_overflow(&mut self, column_id: u32, token: &[u8]) -> bool {
            let mut key = Vec::with_capacity(4 + token.len());
            key.extend_from_slice(&column_id.to_le_bytes());
            key.extend_from_slice(token);
            self.overflow.insert(key.into_boxed_slice())
        }

        fn grow(&mut self) {
            let len = (self.slots.len() * 2).max(16);
            let mask = len - 1;
            let mut slots = vec![Slot::EMPTY; len];
            for slot in self.slots.iter().filter(|s| s.at != 0) {
                let mut i = slot.tag as usize & mask;
                while slots[i].at != 0 {
                    i = (i + 1) & mask;
                }
                slots[i] = *slot;
            }
            self.slots = slots;
        }
    }

    impl BaseBuilder {
        pub fn new(seed: u64) -> Self {
            BaseBuilder {
                seed,
                staged: StagedKeys::new(),
                recent_keys: Vec::new(),
                recent_values: Vec::new(),
                counts: Counts::default(),
            }
        }

        pub fn insert(&mut self, column_id: u32, token: &[u8]) {
            self.counts.keys += 1;
            if token.len() > RECENT_MAX {
                self.stage(column_id, token);
                return;
            }
            if self.recent_keys.is_empty() {
                self.recent_keys = vec![RecentSlot::EMPTY; 1 << RECENT_KEY_BITS];
            }
            let slot = recent_index(column_id, token, RECENT_KEY_BITS);
            if self.recent_keys[slot].holds(column_id, token) {
                self.counts.keys_cached += 1;
                return;
            }
            self.stage(column_id, token);
            self.recent_keys[slot].set(column_id, token, true);
        }

        fn stage(&mut self, column_id: u32, token: &[u8]) {
            self.counts.probes += 1;
            if self.staged.insert(column_id, token) {
                self.counts.staged += 1;
            }
        }

        pub fn insert_text(&mut self, column_id: u32, value: &[u8], exact_max: usize) {
            let exact = value.len() <= exact_max;
            let slot = if value.len() <= RECENT_MAX {
                if self.recent_values.is_empty() {
                    self.recent_values = vec![RecentSlot::EMPTY; 1 << RECENT_VALUE_BITS];
                }
                let i = recent_index(column_id, value, RECENT_VALUE_BITS);
                let cached = &self.recent_values[i];
                if cached.holds(column_id, value) {
                    if cached.staged || !exact {
                        return;
                    }
                    self.insert(column_id, value);
                    self.recent_values[i].staged = true;
                    return;
                }
                Some(i)
            } else {
                None
            };
            if let Ok(s) = std::str::from_utf8(value) {
                for_each_token(s, |tok| self.insert(column_id, tok));
            }
            if exact {
                self.insert(column_id, value);
            }
            if let Some(i) = slot {
                self.recent_values[i].set(column_id, value, exact);
            }
        }

        pub fn finish_exact(self) -> Vec<u8> {
            let BaseBuilder {
                seed,
                staged,
                recent_keys,
                recent_values,
                counts: _,
            } = self;
            drop(recent_keys);
            drop(recent_values);
            let StagedKeys {
                bytes,
                slots,
                keys,
                overflow,
                ..
            } = staged;
            drop(slots);
            let mut triples: Vec<(u64, u64, u64)> = Vec::with_capacity(keys + overflow.len());
            let mut at = 0;
            while at < bytes.len() {
                let (column_id, token, next) = arena_entry(&bytes, at);
                let h = key_hash(seed, column_id, token);
                triples.push((h.block, h.g1, h.g2));
                at = next;
            }
            drop(bytes);
            for key in overflow {
                let mut col = [0u8; 4];
                col.copy_from_slice(&key[..4]);
                let h = key_hash(seed, u32::from_le_bytes(col), &key[4..]);
                triples.push((h.block, h.g1, h.g2));
            }
            let n = distinct_triples(&mut triples) as f64;
            let target = (n * BITS_PER_ELEM).ceil() as u64;
            let m_bits = target.max(BLOCK_BITS).div_ceil(BLOCK_BITS) * BLOCK_BITS;
            let block_count = m_bits / BLOCK_BITS;
            let bit_bytes = (m_bits / 8) as usize;
            let mut out = Vec::with_capacity(10 + 1 + 8 + bit_bytes);
            put_uvarint(&mut out, m_bits);
            out.push(K);
            out.extend_from_slice(&seed.to_le_bytes());
            let header = out.len();
            out.resize(header + bit_bytes, 0);
            let bits = &mut out[header..];
            for &(block, g1, g2) in &triples {
                let h = KeyHash { block, g1, g2 };
                for bit in probe_bits(&h, K, block_count) {
                    set_bit(bits, bit);
                }
            }
            out
        }
    }
}

/// The three builders behind one staging surface.
trait Stage {
    fn insert(&mut self, column_id: u32, token: &[u8]);
    fn insert_text(&mut self, column_id: u32, value: &[u8], exact_max: usize);
}

impl Stage for BloomBuilder {
    fn insert(&mut self, column_id: u32, token: &[u8]) {
        BloomBuilder::insert(self, column_id, token);
    }
    fn insert_text(&mut self, column_id: u32, value: &[u8], exact_max: usize) {
        BloomBuilder::insert_text(self, column_id, value, exact_max);
    }
}

impl Stage for old::OldBuilder {
    fn insert(&mut self, column_id: u32, token: &[u8]) {
        old::OldBuilder::insert(self, column_id, token);
    }
    fn insert_text(&mut self, column_id: u32, value: &[u8], exact_max: usize) {
        old::OldBuilder::insert_text(self, column_id, value, exact_max);
    }
}

impl Stage for base::BaseBuilder {
    fn insert(&mut self, column_id: u32, token: &[u8]) {
        base::BaseBuilder::insert(self, column_id, token);
    }
    fn insert_text(&mut self, column_id: u32, value: &[u8], exact_max: usize) {
        base::BaseBuilder::insert_text(self, column_id, value, exact_max);
    }
}

/// The writer's `insert_text` helper: a short value through the builder's
/// value cache, a longer one straight to its tokens.
fn writer_insert_text(b: &mut impl Stage, column_id: u32, bytes: &[u8]) {
    if bytes.len() <= EXACT_MAX {
        b.insert_text(column_id, bytes, EXACT_MAX);
    } else {
        for_each_token_bytes(bytes, |tok| b.insert(column_id, tok));
    }
}

fn stage_block(b: &mut impl Stage, block: &Block) {
    block.for_each_text(|column_id, value| writer_insert_text(b, column_id, value));
}

// ---- Measurement.

fn thread_cpu_ns() -> u64 {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}

/// Bytes held: stats_alloc already counts a realloc's growth in
/// `bytes_allocated` (and its shrink in `bytes_deallocated`), so
/// `bytes_reallocated` is not added again.
fn net_bytes(s: &Stats) -> i64 {
    s.bytes_allocated as i64 - s.bytes_deallocated as i64
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Counts {
    keys: u64,
    keys_cached: u64,
    probes: u64,
    novel: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Imp {
    Old,
    Base,
    New,
}

impl Imp {
    /// Every implementation, at the index `imp as usize`.
    const ALL: [Imp; 3] = [Imp::Old, Imp::Base, Imp::New];

    fn name(self) -> &'static str {
        match self {
            Imp::Old => "old",
            Imp::Base => "base",
            Imp::New => "new",
        }
    }
}

/// Thread CPU of the two phases of a build: its staging calls, builder
/// construction included, and its `finish_exact`.
#[derive(Clone, Copy, Default)]
struct Split {
    feed_ns: u64,
    finish_ns: u64,
}

impl Split {
    fn add(&mut self, start: u64, staged: u64, finished: u64) {
        self.feed_ns += staged - start;
        self.finish_ns += finished - staged;
    }
}

/// One build: the filter bytes and the staging counts, with its phases added
/// to `split`.
fn build(imp: Imp, block: &Block, split: &mut Split) -> (Vec<u8>, Counts) {
    let t0 = thread_cpu_ns();
    match imp {
        Imp::Old => {
            let mut b = old::OldBuilder::new(SEED);
            stage_block(&mut b, block);
            let t1 = thread_cpu_ns();
            let c = b.counts;
            let bytes = b.finish_exact();
            split.add(t0, t1, thread_cpu_ns());
            (
                bytes,
                Counts {
                    keys: c.keys,
                    keys_cached: c.keys_cached,
                    probes: c.probes,
                    novel: c.staged,
                },
            )
        }
        Imp::Base => {
            let mut b = base::BaseBuilder::new(SEED);
            stage_block(&mut b, block);
            let t1 = thread_cpu_ns();
            let c = b.counts;
            let bytes = b.finish_exact();
            split.add(t0, t1, thread_cpu_ns());
            (
                bytes,
                Counts {
                    keys: c.keys,
                    keys_cached: c.keys_cached,
                    probes: c.probes,
                    novel: c.staged,
                },
            )
        }
        Imp::New => {
            let mut b = BloomBuilder::new(SEED);
            stage_block(&mut b, block);
            let t1 = thread_cpu_ns();
            let c = b.staging_counts();
            let bytes = b.finish_exact();
            split.add(t0, t1, thread_cpu_ns());
            (
                bytes,
                Counts {
                    keys: c.keys,
                    keys_cached: c.keys_cached,
                    probes: c.probes,
                    novel: c.staged,
                },
            )
        }
    }
}

struct Timed {
    cpu_ns: u64,
    split: Split,
    allocations: u64,
    bytes_allocated: u64,
}

/// `REPS` builds, timed as one span of thread CPU, with their allocations
/// when a counter is installed.
fn timed(imp: Imp, block: &Block, want: &[u8], counter: Counter) -> Timed {
    let mut split = Split::default();
    let region = counter.map(Region::new);
    let t0 = thread_cpu_ns();
    for _ in 0..REPS {
        let (bytes, _) = build(imp, block, &mut split);
        if bytes != want {
            eprintln!(
                "FAIL: {} filter bytes differ from the old builder's",
                imp.name()
            );
            std::process::exit(1);
        }
    }
    let cpu_ns = thread_cpu_ns() - t0;
    let s = region.map(|r| r.change()).unwrap_or(Stats {
        allocations: 0,
        deallocations: 0,
        reallocations: 0,
        bytes_allocated: 0,
        bytes_deallocated: 0,
        bytes_reallocated: 0,
    });
    Timed {
        cpu_ns,
        split,
        allocations: (s.allocations + s.reallocations) as u64,
        bytes_allocated: s.bytes_allocated as u64,
    }
}

/// The most bytes held at once by one build, from its first staging call to
/// the returned filter: sampled after every staging call on this thread and,
/// for `finish`, by a second thread polling the allocator's counters.
fn peak_bytes(imp: Imp, block: &Block, global: &'static StatsAlloc<System>) -> i64 {
    let base = net_bytes(&global.stats());
    let peak = Arc::new(AtomicU64::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let poller = {
        let (peak, stop) = (Arc::clone(&peak), Arc::clone(&stop));
        std::thread::spawn(move || {
            let mut max = 0i64;
            while !stop.load(Ordering::Relaxed) {
                max = max.max(net_bytes(&global.stats()) - base);
            }
            peak.fetch_max(max.max(0) as u64, Ordering::Relaxed);
        })
    };
    // Let the poller's own start-up allocations settle before the build.
    std::thread::sleep(std::time::Duration::from_millis(20));
    let base = net_bytes(&global.stats());
    struct Sampled<'a, B> {
        inner: &'a mut B,
        global: &'static StatsAlloc<System>,
        base: i64,
        max: i64,
    }
    impl<B: Stage> Stage for Sampled<'_, B> {
        fn insert(&mut self, column_id: u32, token: &[u8]) {
            self.inner.insert(column_id, token);
            self.max = self.max.max(net_bytes(&self.global.stats()) - self.base);
        }
        fn insert_text(&mut self, column_id: u32, value: &[u8], exact_max: usize) {
            self.inner.insert_text(column_id, value, exact_max);
            self.max = self.max.max(net_bytes(&self.global.stats()) - self.base);
        }
    }
    let (staging_max, out) = match imp {
        Imp::Old => {
            let mut b = old::OldBuilder::new(SEED);
            let mut s = Sampled {
                inner: &mut b,
                global,
                base,
                max: 0,
            };
            stage_block(&mut s, block);
            let m = s.max;
            (m, b.finish_exact())
        }
        Imp::Base => {
            let mut b = base::BaseBuilder::new(SEED);
            let mut s = Sampled {
                inner: &mut b,
                global,
                base,
                max: 0,
            };
            stage_block(&mut s, block);
            let m = s.max;
            (m, b.finish_exact())
        }
        Imp::New => {
            let mut b = BloomBuilder::new(SEED);
            let mut s = Sampled {
                inner: &mut b,
                global,
                base,
                max: 0,
            };
            stage_block(&mut s, block);
            let m = s.max;
            (m, b.finish_exact())
        }
    };
    stop.store(true, Ordering::Relaxed);
    poller.join().expect("poller");
    drop(out);
    staging_max.max(peak.load(Ordering::Relaxed) as i64)
}

fn median(v: &mut [f64]) -> f64 {
    v.sort_by(f64::total_cmp);
    let n = v.len();
    if n % 2 == 1 {
        v[n / 2]
    } else {
        (v[n / 2 - 1] + v[n / 2]) / 2.0
    }
}

/// The crate's ASCII tokenizer loop before the word-at-a-time one (issue
/// #5421), copied from crates/ravel-codec/src/tokenizer.rs at 5b7e11f.
fn reference_ascii_tokens<B>(
    text: &[u8],
    f: &mut impl FnMut(&[u8]) -> ControlFlow<B>,
) -> ControlFlow<B> {
    const TOKEN_MAX_BYTES: usize = 64;
    let mut buf = [0u8; TOKEN_MAX_BYTES];
    let mut len = 0;
    for &b in text {
        if b.is_ascii_alphanumeric() {
            if len < TOKEN_MAX_BYTES {
                buf[len] = b.to_ascii_lowercase();
                len += 1;
            }
        } else if len > 0 {
            f(&buf[..len])?;
            len = 0;
        }
    }
    if len > 0 {
        f(&buf[..len])?;
    }
    ControlFlow::Continue(())
}

/// [`reference_ascii_tokens`] behind the scan for a non-ASCII byte that
/// `for_each_token_bytes` makes. The fixture holds only ASCII values, which
/// [`tokenized_texts`] checks.
fn reference_tokens(bytes: &[u8], mut f: impl FnMut(&[u8])) {
    if bytes.is_ascii() {
        let _ = reference_ascii_tokens::<()>(bytes, &mut |t| {
            f(t);
            ControlFlow::Continue(())
        });
    }
}

/// The values one build with the crate's builder tokenizes: every staging call
/// of `block` but the ones its value cache answers. An error when a value is
/// not ASCII, or when the crate's tokenizer and the reference copy yield
/// different tokens for one.
fn tokenized_texts(block: &Block) -> Result<Vec<&[u8]>, String> {
    let mut b = BloomBuilder::new(SEED);
    let mut texts: Vec<&[u8]> = Vec::new();
    let mut bad = None;
    block.for_each_text(|column_id, value| {
        let skipped = b.staging_counts().texts_skipped;
        writer_insert_text(&mut b, column_id, value);
        if b.staging_counts().texts_skipped != skipped {
            return;
        }
        texts.push(value);
        let (mut want, mut got) = (Vec::new(), Vec::new());
        reference_tokens(value, |t| want.push(t.to_vec()));
        for_each_token_bytes(value, |t| got.push(t.to_vec()));
        if !value.is_ascii() || got != want {
            bad.get_or_insert_with(|| String::from_utf8_lossy(value).into_owned());
        }
    });
    match bad {
        None => Ok(texts),
        Some(v) => Err(format!("tokens differ from the reference copy's: {v:?}")),
    }
}

/// Thread CPU of `REPS` passes of `tokenize` over `texts`, per pass.
fn timed_tokenize(texts: &[&[u8]], tokenize: impl Fn(&[u8])) -> f64 {
    let t0 = thread_cpu_ns();
    for _ in 0..REPS {
        for text in texts {
            tokenize(black_box(text));
        }
    }
    (thread_cpu_ns() - t0) as f64 / REPS as f64
}

/// The phases of the crate builder's build, per round, thread CPU nanoseconds
/// per build. The tokenize figures are passes over [`tokenized_texts`] with a
/// closure that only takes the token.
#[derive(Default)]
struct Phases {
    tokenize_reference: Vec<f64>,
    tokenize_crate: Vec<f64>,
    feed: Vec<f64>,
    finish: Vec<f64>,
}

impl Phases {
    fn tokenize(&mut self, round: usize, texts: &[&[u8]]) {
        let reference = || timed_tokenize(texts, |t| reference_tokens(t, take));
        let current = || timed_tokenize(texts, |t| for_each_token_bytes(t, take));
        if round.is_multiple_of(2) {
            self.tokenize_reference.push(reference());
            self.tokenize_crate.push(current());
        } else {
            self.tokenize_crate.push(current());
            self.tokenize_reference.push(reference());
        }
    }
}

fn take(token: &[u8]) {
    black_box(token);
}

/// The median over the rounds of `a` as a percentage of `b`.
fn median_pct(a: &[f64], b: &[f64]) -> f64 {
    let mut pct: Vec<f64> = a.iter().zip(b).map(|(a, b)| a * 100.0 / b).collect();
    median(&mut pct)
}

/// The phase rows printed so far, by name, so a missing or repeated one is
/// caught.
#[derive(Default)]
struct PhaseRows {
    printed: Vec<String>,
    failed: bool,
}

impl PhaseRows {
    /// Prints the row `shape phase`: its median thread CPU per build, and
    /// `pct`, described by `of`, against its band.
    fn row(
        &mut self,
        shape: &str,
        phase: &str,
        ns: &[f64],
        (pct, of): (f64, &str),
        band: RangeInclusive<f64>,
    ) {
        let mut ns = ns.to_vec();
        let med = median(&mut ns);
        println!(
            "phase {shape} {phase}: thread CPU per build median {:.1} us (rounds {:.1}..{:.1}), \
             {pct:.2}% of {of} (band {:.0}%..{:.0}%)",
            med / 1_000.0,
            ns[0] / 1_000.0,
            ns[ns.len() - 1] / 1_000.0,
            band.start(),
            band.end(),
        );
        self.printed.push(format!("{shape} {phase}"));
        if !band.contains(&pct) {
            eprintln!("MISS: phase {shape} {phase}: {pct:.2}% of {of} outside {band:?}");
            self.failed = true;
        }
    }

    /// Prints one shape's rows, and fails when feed plus finish is more than
    /// 3% from the build span of the same rounds.
    fn shape(&mut self, shape: &str, p: &Phases, build_ns: &[f64]) {
        let reference_pct = median_pct(&p.tokenize_reference, &p.finish);
        self.row(
            shape,
            TOKENIZE_REFERENCE,
            &p.tokenize_reference,
            (reference_pct, FINISH),
            TOKENIZE_REFERENCE_BAND_PCT,
        );
        let crate_pct = median_pct(&p.tokenize_crate, &p.tokenize_reference);
        self.row(
            shape,
            TOKENIZE_CRATE,
            &p.tokenize_crate,
            (crate_pct, TOKENIZE_REFERENCE),
            TOKENIZE_CRATE_BAND_PCT,
        );
        for (phase, ns, band) in [
            (FEED, &p.feed, FEED_BAND_PCT),
            (FINISH, &p.finish, FINISH_BAND_PCT),
        ] {
            let pct = median_pct(ns, build_ns);
            self.row(shape, phase, ns, (pct, "the build span"), band);
        }
        let sum: Vec<f64> = p.feed.iter().zip(&p.finish).map(|(a, b)| a + b).collect();
        let sum_pct = median_pct(&sum, build_ns);
        println!("{shape} feed plus finish: {sum_pct:.2}% of the build span (band 97%..103%)");
        if !SUM_BAND_PCT.contains(&sum_pct) {
            eprintln!("FAIL: {shape} feed plus finish is {sum_pct:.2}% of the build span");
            self.failed = true;
        }
    }

    /// True when a row missed its band, or was not printed exactly once for
    /// each of `shapes`.
    fn finish(self, shapes: &[&str]) -> bool {
        let mut failed = self.failed;
        for shape in shapes {
            for phase in [TOKENIZE_REFERENCE, TOKENIZE_CRATE, FEED, FINISH] {
                let name = format!("{shape} {phase}");
                let n = self.printed.iter().filter(|p| **p == name).count();
                if n != 1 {
                    eprintln!("FAIL: phase row {name} printed {n} times");
                    failed = true;
                }
            }
        }
        failed
    }
}

/// One shape's figures; each array is indexed by `Imp as usize`.
struct ShapeReport {
    name: &'static str,
    rows: usize,
    /// The most `new` may cost against `base`, in percent of `base`'s thread
    /// CPU per build.
    cpu_band_pct: f64,
    counts: [Counts; 3],
    ns: [Vec<f64>; 3],
    allocs: [(u64, u64); 3],
    peak: [i64; 3],
    /// The filter's length and the first 16 hex digits of its BLAKE3 digest.
    filter: (usize, String),
    phases: Phases,
}

/// Runs the comparison and prints the report; true when a check failed.
///
/// With a `counter`, it also counts allocations and samples the peak bytes
/// each build holds, and applies the peak bands; its CPU figures then
/// include the counter's own cost on every allocation. Without one, it
/// applies the CPU bands of new against the earlier builders. The phase bands
/// apply either way.
pub fn run(counter: Counter, allocator: &str) -> bool {
    let mut failed = false;
    let (l0, l1) = l0_and_l1();
    let shapes: [(&'static str, &Block, f64); 2] =
        [("L0", &l0, L0_CPU_BAND_PCT), ("L1", &l1, L1_CPU_BAND_PCT)];

    let mut reports: Vec<ShapeReport> = Vec::new();
    let mut texts: Vec<Vec<&[u8]>> = Vec::new();
    for (name, block, cpu_band_pct) in shapes {
        match tokenized_texts(block) {
            Ok(t) => texts.push(t),
            Err(e) => {
                eprintln!("FAIL: {name}: {e}");
                return true;
            }
        }
        let [(want, old), (base_bytes, base), (new_bytes, new)] =
            Imp::ALL.map(|imp| build(imp, block, &mut Split::default()));
        if base_bytes != want || new_bytes != want {
            eprintln!("FAIL: {name}: filter bytes differ");
            failed = true;
        }
        if old != base {
            eprintln!("FAIL: {name}: staging counts differ: old {old:?} base {base:?}");
            failed = true;
        }
        if (new.keys, new.novel) != (base.keys, base.novel)
            || new.probes > base.probes
            || new.keys_cached + new.probes != new.keys
        {
            eprintln!("FAIL: {name}: staging counts: base {base:?} new {new:?}");
            failed = true;
        }
        reports.push(ShapeReport {
            name,
            rows: block.rows,
            cpu_band_pct,
            counts: [old, base, new],
            ns: [const { Vec::new() }; 3],
            allocs: [(0, 0); 3],
            peak: [0; 3],
            filter: (
                new_bytes.len(),
                blake3::hash(&new_bytes).to_hex()[..16].to_string(),
            ),
            phases: Phases::default(),
        });
    }
    // Warm up every path once per shape.
    for ((_, block, _), texts) in shapes.iter().zip(&texts) {
        let (want, _) = build(Imp::Old, block, &mut Split::default());
        for imp in Imp::ALL {
            timed(imp, block, &want, counter);
        }
        Phases::default().tokenize(0, texts);
    }
    for round in 0..ROUNDS {
        for ((r, (_, block, _)), texts) in reports.iter_mut().zip(&shapes).zip(&texts) {
            let (want, _) = build(Imp::Old, block, &mut Split::default());
            let mut order = Imp::ALL;
            order.rotate_left(round % Imp::ALL.len());
            for imp in order {
                let t = timed(imp, block, &want, counter);
                r.ns[imp as usize].push(t.cpu_ns as f64 / REPS as f64);
                if imp == Imp::New {
                    r.phases.feed.push(t.split.feed_ns as f64 / REPS as f64);
                    r.phases.finish.push(t.split.finish_ns as f64 / REPS as f64);
                }
                r.allocs[imp as usize] =
                    (t.allocations / REPS as u64, t.bytes_allocated / REPS as u64);
            }
            r.phases.tokenize(round, texts);
        }
    }
    if let Some(global) = counter {
        for (r, (_, block, _)) in reports.iter_mut().zip(&shapes) {
            r.peak = Imp::ALL.map(|imp| peak_bytes(imp, block, global));
        }
    }

    let mut saved_per_row_sum = 0.0;
    let mut phase_rows = PhaseRows::default();
    println!(
        "allocator: {allocator}; rounds {ROUNDS}, builds per round per implementation {REPS}, \
         old, base and new interleaved"
    );
    for r in &reports {
        let rows = r.rows as f64;
        println!("== {} block: {} rows", r.name, r.rows);
        for imp in [Imp::Base, Imp::New] {
            let c = r.counts[imp as usize];
            println!(
                "{}: keys {} ({:.2}/row), front-cache hits {} ({:.2}/row), probes {} ({:.2}/row), \
                 novel keys {} ({:.3}/row)",
                imp.name(),
                c.keys,
                c.keys as f64 / rows,
                c.keys_cached,
                c.keys_cached as f64 / rows,
                c.probes,
                c.probes as f64 / rows,
                c.novel,
                c.novel as f64 / rows
            );
        }
        println!("filter: {} bytes, blake3 {}", r.filter.0, r.filter.1);
        let novel = r.counts[Imp::New as usize].novel as f64;
        for imp in Imp::ALL {
            let mut ns = r.ns[imp as usize].clone();
            let med = median(&mut ns);
            print!(
                "{}: thread CPU per build median {:.1} us (rounds {:.1}..{:.1}), \
                 {:.1} ns per novel key, {:.3} us per row",
                imp.name(),
                med / 1_000.0,
                ns[0] / 1_000.0,
                ns[ns.len() - 1] / 1_000.0,
                med / novel,
                med / rows / 1_000.0,
            );
            if counter.is_some() {
                let allocs = r.allocs[imp as usize];
                print!(
                    "; allocations per build {} ({} bytes); peak bytes held {}",
                    allocs.0, allocs.1, r.peak[imp as usize]
                );
            }
            println!();
        }
        let [old_ns, base_ns, new_ns] = &r.ns;
        let mut saved: Vec<f64> = old_ns.iter().zip(new_ns).map(|(o, n)| o - n).collect();
        let saved_med = median(&mut saved);
        saved_per_row_sum += saved_med / rows / 1_000.0;
        println!(
            "saved against old: median {:.1} ns per novel key (rounds {:.1}..{:.1}), \
             {:.3} us per row",
            saved_med / novel,
            saved[0] / novel,
            saved[saved.len() - 1] / novel,
            saved_med / rows / 1_000.0,
        );
        let mut change: Vec<f64> = base_ns
            .iter()
            .zip(new_ns)
            .map(|(b, n)| (n - b) * 100.0 / b)
            .collect();
        let change_med = median(&mut change);
        println!(
            "new against base: thread CPU median {change_med:+.2}% (rounds {:+.2}%..{:+.2}%; \
             band at most {:+.0}%)",
            change[0],
            change[change.len() - 1],
            r.cpu_band_pct
        );
        if counter.is_none() && change_med > r.cpu_band_pct {
            eprintln!(
                "MISS: {} thread CPU of new against base {change_med:+.2}% above {:+.0}%",
                r.name, r.cpu_band_pct
            );
            failed = true;
        }
        if counter.is_some() {
            let [old_peak, base_peak, new_peak] = r.peak.map(|p| p as f64);
            println!(
                "peak bytes of new: {:+.1}% against old, {:+.1}% against base \
                 (band at most {PEAK_BASE_BAND_PCT:+.0}%)",
                (new_peak - old_peak) * 100.0 / old_peak,
                (new_peak - base_peak) * 100.0 / base_peak
            );
            if r.peak.iter().any(|p| *p <= 0) {
                eprintln!("FAIL: {} peak bytes not measured", r.name);
                failed = true;
            }
            if new_peak > old_peak * 1.05 {
                eprintln!("KILL: {} peak bytes up more than 5% against old", r.name);
                failed = true;
            }
            if new_peak > base_peak * (1.0 + PEAK_BASE_BAND_PCT / 100.0) {
                eprintln!("MISS: {} peak bytes above the band against base", r.name);
                failed = true;
            }
        }
        // The fixture's density band: the registered prediction assumed
        // about 4.8 novel keys per line.
        let density = novel / rows;
        if !(1.0..=12.0).contains(&density) {
            eprintln!(
                "FAIL: {} novel keys per row {density:.3} outside 1..12",
                r.name
            );
            failed = true;
        }
        phase_rows.shape(r.name, &r.phases, new_ns);
    }
    failed |= phase_rows.finish(&["L0", "L1"]);
    println!(
        "saved against old per L0 line plus per L1 row: {saved_per_row_sum:.3} us (kill below 0.5)"
    );
    if counter.is_none() && saved_per_row_sum < 0.5 {
        eprintln!("KILL: combined saving below 0.5 us");
        failed = true;
    }
    failed
}
