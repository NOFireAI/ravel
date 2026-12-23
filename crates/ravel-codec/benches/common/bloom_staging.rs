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
//! of new against base per shape, the median of the rounds' differences.
//!
//! The copies are compiled into the bench and `new` into the crate: with
//! `new` still the code `base` copies, it read about 2.5% slower than `base`
//! (benchmarks/logs-ingest-cpu/bloom-front-cache-5421.md).

use std::alloc::System;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use ravel_codec::bloom::BloomBuilder;
use ravel_codec::tokenizer::for_each_token_bytes;
use stats_alloc::{Region, Stats, StatsAlloc};

/// The counting allocator, when the bench target installs one.
pub type Counter = Option<&'static StatsAlloc<System>>;

/// The writer's exact-value cap (`EXACT_BLOOM_MAX` in ravel-logseg).
const EXACT_MAX: usize = 64;
const COL_SEVERITY_TEXT: u32 = 4;
const COL_BODY: u32 = 5;
const FIRST_DYNAMIC_COL: u32 = 10;
const SEED: u64 = 0x3853;
/// A multiple of 3, so each implementation goes first in as many rounds.
const ROUNDS: usize = 12;
/// Builds of one shape by one implementation per round.
const REPS: usize = 20;
const L0_ROWS: usize = 5_600;
const L1_ROWS: usize = 8_192;
/// The acceptance bands of issue #5421, `new` against `base` in percent.
const L0_CPU_BAND_PCT: f64 = 2.0;
const L1_CPU_BAND_PCT: f64 = -15.0;
const PEAK_BASE_BAND_PCT: f64 = 10.0;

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

/// One block's staging calls, in the columnar writer's order.
struct Block {
    rows: usize,
    bodies: Vec<String>,
    severities: Vec<&'static str>,
    /// Per string column, in column id order: its cells in staging order.
    columns: Vec<(u32, Vec<String>)>,
}

fn stage_block(b: &mut impl Stage, block: &Block) {
    for (body, sev) in block.bodies.iter().zip(&block.severities) {
        writer_insert_text(b, COL_BODY, body.as_bytes());
        writer_insert_text(b, COL_SEVERITY_TEXT, sev.as_bytes());
    }
    for (cid, cells) in &block.columns {
        let mut prev: Option<&str> = None;
        for cell in cells {
            if prev != Some(cell.as_str()) {
                writer_insert_text(b, *cid, cell.as_bytes());
                prev = Some(cell.as_str());
            }
        }
    }
}

// ---- The cluster fixture (crates/ravel-logseg/tests/support/cluster_fixture.rs).

const HOSTS: usize = 125;
const APPS: usize = 40;
const SHARDS: usize = 4;
const CONSTANT_FIELDS: usize = 48;
const CONSTANT_INT_FIELD: usize = 47;
const ENUM_FIELDS: [(&str, &[&str]); 6] = [
    ("http_method", &["GET", "POST", "PUT", "DELETE", "PATCH"]),
    ("status_class", &["2xx", "3xx", "4xx", "5xx"]),
    ("cache_result", &["hit", "miss", "stale"]),
    ("outcome", &["success", "failure", "retry", "timeout"]),
    ("protocol", &["http1", "http2", "grpc"]),
    ("auth_method", &["token", "mtls", "anonymous"]),
];
const HIGH_FIELDS: [&str; 6] = [
    "request_id",
    "trace_id",
    "path",
    "user_id",
    "duration_ms",
    "response_bytes",
];
const LEVELS: [(&str, u64); 4] = [("debug", 10), ("info", 80), ("warning", 7), ("error", 3)];

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

fn short_value(rng: &mut Rng) -> String {
    const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    let len = 2 + rng.below(15);
    (0..len)
        .map(|_| ALPHABET[rng.below(ALPHABET.len())] as char)
        .collect()
}

fn pick_distinct(rng: &mut Rng, n: usize, k: usize) -> Vec<usize> {
    let mut idx: Vec<usize> = (0..n).collect();
    for i in 0..k {
        let j = i + rng.below(n - i);
        idx.swap(i, j);
    }
    idx.truncate(k);
    idx
}

fn vocabulary(rng: &mut Rng) -> Vec<String> {
    const SYLLABLES: [&str; 24] = [
        "ka", "lo", "mi", "ne", "su", "ta", "ri", "po", "de", "ga", "vu", "xe", "bo", "chi", "fa",
        "ju", "ho", "qui", "ze", "wy", "na", "te", "so", "le",
    ];
    let mut seen = std::collections::HashSet::new();
    let mut words = Vec::new();
    while words.len() < 3_000 {
        let mut w = String::new();
        for _ in 0..1 + rng.below(4) {
            w.push_str(SYLLABLES[rng.below(SYLLABLES.len())]);
        }
        w.truncate(10);
        if w.len() >= 2 && seen.insert(w.clone()) {
            words.push(w);
        }
    }
    words
}

fn body(rng: &mut Rng, vocab: &[String]) -> String {
    let target = 111 + rng.below(90);
    let mut out = String::new();
    loop {
        let w = &vocab[rng.below(vocab.len())];
        let sep = usize::from(!out.is_empty());
        if out.len() + sep + w.len() > target {
            return out;
        }
        if sep == 1 {
            out.push(' ');
        }
        out.push_str(w);
    }
}

#[derive(Clone, Copy)]
enum LineField {
    Enum(usize),
    High(usize),
}

/// A string field value, or `None` for an integer (not bloomed).
type Field = (String, Option<String>);

/// One row: body, severity text, per-line fields.
type Row = (String, &'static str, Vec<Field>);

struct App {
    constants: Vec<Field>,
    per_line: Vec<LineField>,
}

struct Fleet {
    rng: Rng,
    vocab: Vec<String>,
    hosts: Vec<Vec<Field>>,
    apps: Vec<App>,
}

impl Fleet {
    fn new(seed: u64) -> Self {
        let mut rng = Rng(seed);
        let vocab = vocabulary(&mut rng);
        let hosts = (0..HOSTS)
            .map(|_| {
                ["zone", "instance_type", "os_image"]
                    .iter()
                    .zip([10, 6, 4])
                    .map(|(k, n)| (k.to_string(), Some(format!("{k}-{}", rng.below(n)))))
                    .collect()
            })
            .collect();
        let choices: Vec<Vec<Option<String>>> = (0..CONSTANT_FIELDS)
            .map(|f| {
                (0..2 + rng.below(9))
                    .map(|_| {
                        if f == CONSTANT_INT_FIELD {
                            rng.below(12);
                            None
                        } else {
                            Some(short_value(&mut rng))
                        }
                    })
                    .collect()
            })
            .collect();
        let apps = (0..APPS)
            .map(|_| {
                let n = 22 + rng.below(11);
                let k = (n + 5) / 10;
                let constants = pick_distinct(&mut rng, CONSTANT_FIELDS, n - 2 * k)
                    .into_iter()
                    .map(|f| {
                        let v = choices[f][rng.below(choices[f].len())].clone();
                        (format!("const_{f:02}"), v)
                    })
                    .collect();
                let mut per_line: Vec<LineField> = pick_distinct(&mut rng, ENUM_FIELDS.len(), k)
                    .into_iter()
                    .map(LineField::Enum)
                    .collect();
                per_line.extend(
                    pick_distinct(&mut rng, HIGH_FIELDS.len(), k)
                        .into_iter()
                        .map(LineField::High),
                );
                App {
                    constants,
                    per_line,
                }
            })
            .collect();
        Fleet {
            rng,
            vocab,
            hosts,
            apps,
        }
    }

    /// One row of stream `(h, a)`: body, severity, per-line fields.
    fn row(&mut self, a: usize) -> Row {
        let weights: u64 = LEVELS.iter().map(|l| l.1).sum();
        let mut pick = self.rng.next() % weights;
        let mut level = LEVELS[0].0;
        for l in LEVELS {
            if pick < l.1 {
                level = l.0;
                break;
            }
            pick -= l.1;
        }
        let rng = &mut self.rng;
        let vocab = &self.vocab;
        let fields = self.apps[a]
            .per_line
            .iter()
            .map(|f| match *f {
                LineField::Enum(e) => {
                    let values = ENUM_FIELDS[e].1;
                    (
                        ENUM_FIELDS[e].0.to_string(),
                        Some(values[rng.below(values.len())].to_string()),
                    )
                }
                LineField::High(x @ (0 | 1)) => (
                    HIGH_FIELDS[x].to_string(),
                    Some(format!("{:016x}{:016x}", rng.next(), rng.next())),
                ),
                LineField::High(2) => (
                    HIGH_FIELDS[2].to_string(),
                    Some(format!(
                        "/api/v{}/{}/{}",
                        1 + rng.below(3),
                        vocab[rng.below(vocab.len())],
                        rng.below(100_000)
                    )),
                ),
                LineField::High(3) => (
                    HIGH_FIELDS[3].to_string(),
                    Some(format!("user-{:06}", rng.below(1_000_000))),
                ),
                LineField::High(x) => {
                    rng.below(30_000);
                    (HIGH_FIELDS[x].to_string(), None)
                }
            })
            .collect();
        let b = body(&mut self.rng, &self.vocab);
        (b, level, fields)
    }

    /// One block of `rows` rows drawn uniformly over `streams` (host, app)
    /// pairs, sorted by stream as the writer sorts a block.
    fn block(&mut self, streams: &[(usize, usize)], rows: usize) -> Block {
        let mut drawn: Vec<(usize, usize, Row)> = (0..rows)
            .map(|i| {
                let s = self.rng.below(streams.len());
                let r = self.row(streams[s].1);
                (s, i, r)
            })
            .collect();
        drawn.sort_by_key(|(s, i, _)| (*s, *i));
        let mut names: Vec<String> = Vec::new();
        for h in &self.hosts {
            names.extend(h.iter().map(|f| f.0.clone()));
        }
        for a in &self.apps {
            names.extend(a.constants.iter().map(|f| f.0.clone()));
        }
        names.extend(ENUM_FIELDS.iter().map(|e| e.0.to_string()));
        names.extend(HIGH_FIELDS.iter().map(|h| h.to_string()));
        names.sort();
        names.dedup();
        let cid: HashMap<String, u32> = names
            .iter()
            .enumerate()
            .map(|(i, n)| (n.clone(), FIRST_DYNAMIC_COL + i as u32))
            .collect();
        let mut plain: HashMap<u32, Vec<String>> = HashMap::new();
        let mut runs: HashMap<u32, Vec<String>> = HashMap::new();
        let mut bodies = Vec::with_capacity(rows);
        let mut severities = Vec::with_capacity(rows);
        let mut prev_stream = usize::MAX;
        for (s, _, (b, sev, fields)) in drawn {
            bodies.push(b);
            severities.push(sev);
            for (name, v) in fields {
                if let Some(v) = v {
                    plain.entry(cid[&name]).or_default().push(v);
                }
            }
            if s != prev_stream {
                prev_stream = s;
                let (h, a) = streams[s];
                for (name, v) in self.hosts[h].iter().chain(&self.apps[a].constants) {
                    if let Some(v) = v {
                        runs.entry(cid[name]).or_default().push(v.clone());
                    }
                }
            }
        }
        let mut columns: Vec<(u32, Vec<String>)> = Vec::new();
        let mut ids: Vec<u32> = plain.keys().chain(runs.keys()).copied().collect();
        ids.sort_unstable();
        ids.dedup();
        for id in ids {
            let mut cells = plain.remove(&id).unwrap_or_default();
            cells.extend(runs.remove(&id).unwrap_or_default());
            columns.push((id, cells));
        }
        Block {
            rows,
            bodies,
            severities,
            columns,
        }
    }
}

fn shard_streams() -> Vec<(usize, usize)> {
    (0..HOSTS * APPS)
        .filter(|slot| slot % SHARDS == 0)
        .map(|slot| (slot / APPS, slot % APPS))
        .collect()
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

/// One build: the filter bytes and the staging counts.
fn build(imp: Imp, block: &Block) -> (Vec<u8>, Counts) {
    match imp {
        Imp::Old => {
            let mut b = old::OldBuilder::new(SEED);
            stage_block(&mut b, block);
            let c = b.counts;
            (
                b.finish_exact(),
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
            let c = b.counts;
            (
                b.finish_exact(),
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
            let c = b.staging_counts();
            (
                b.finish_exact(),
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
    allocations: u64,
    bytes_allocated: u64,
}

/// `REPS` builds, timed as one span of thread CPU, with their allocations
/// when a counter is installed.
fn timed(imp: Imp, block: &Block, want: &[u8], counter: Counter) -> Timed {
    let region = counter.map(Region::new);
    let t0 = thread_cpu_ns();
    for _ in 0..REPS {
        let (bytes, _) = build(imp, block);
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
}

/// Runs the comparison and prints the report; true when a check failed.
///
/// With a `counter`, it also counts allocations and samples the peak bytes
/// each build holds, and applies the peak bands; its CPU figures then
/// include the counter's own cost on every allocation. Without one, it
/// applies the CPU bands.
pub fn run(counter: Counter, allocator: &str) -> bool {
    let mut failed = false;
    let mut fleet = Fleet::new(0x4980);
    let shard = shard_streams();
    let l0 = fleet.block(&shard, L0_ROWS);
    let two = [shard[17], shard[911]];
    let l1 = fleet.block(&two, L1_ROWS);
    let shapes: [(&'static str, &Block, f64); 2] =
        [("L0", &l0, L0_CPU_BAND_PCT), ("L1", &l1, L1_CPU_BAND_PCT)];

    let mut reports: Vec<ShapeReport> = Vec::new();
    for (name, block, cpu_band_pct) in shapes {
        let [(want, old), (base_bytes, base), (new_bytes, new)] =
            Imp::ALL.map(|imp| build(imp, block));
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
        });
    }
    // Warm up every path once per shape.
    for (_, block, _) in shapes {
        let (want, _) = build(Imp::Old, block);
        for imp in Imp::ALL {
            timed(imp, block, &want, counter);
        }
    }
    for round in 0..ROUNDS {
        for (r, (_, block, _)) in reports.iter_mut().zip(&shapes) {
            let (want, _) = build(Imp::Old, block);
            let mut order = Imp::ALL;
            order.rotate_left(round % Imp::ALL.len());
            for imp in order {
                let t = timed(imp, block, &want, counter);
                r.ns[imp as usize].push(t.cpu_ns as f64 / REPS as f64);
                r.allocs[imp as usize] =
                    (t.allocations / REPS as u64, t.bytes_allocated / REPS as u64);
            }
        }
    }
    if let Some(global) = counter {
        for (r, (_, block, _)) in reports.iter_mut().zip(&shapes) {
            r.peak = Imp::ALL.map(|imp| peak_bytes(imp, block, global));
        }
    }

    let mut saved_per_row_sum = 0.0;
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
    }
    println!(
        "saved against old per L0 line plus per L1 row: {saved_per_row_sum:.3} us (kill below 0.5)"
    );
    if counter.is_none() && saved_per_row_sum < 0.5 {
        eprintln!("KILL: combined saving below 0.5 us");
        failed = true;
    }
    failed
}
