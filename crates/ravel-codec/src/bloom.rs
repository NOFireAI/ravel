//! Blocked token bloom filter, one per row block
//! (docs/log-segment-format.md "BLOOM").
//!
//! A bloom answers "can this block contain this token in this column?" with
//! false positives but never false negatives. That asymmetry is what makes
//! bloom-based pruning sound (ADR-0013): a negative is proof of absence, so
//! skipping is safe; a positive is no information, so the block is scanned and
//! the predicate re-evaluated exactly.
//!
//! Filters are blocked on 512-bit blocks so a probe touches one cache line,
//! and field-scoped (the column id is hashed in) so a `body` match never
//! collides with an `attr.k` match.

use std::collections::HashSet;

use crate::error::CodecError;
use crate::tokenizer::for_each_token;
use crate::varint::{get_uvarint, put_uvarint};

/// Hash count per probe, sized for a ~1% false-positive rate.
const K: u8 = 7;
/// Block size in bits; a probe stays inside one block.
const BLOCK_BITS: u64 = 512;
/// Bits per element for p = 0.01: `-ln(0.01) / (ln 2)^2`.
const BITS_PER_ELEM: f64 = 9.585;

/// Longest token, and longest text value, a front-cache slot holds: the
/// format's 64-byte token and exact-value cap (docs/log-segment-format.md
/// "BLOOM"). Longer input bypasses the caches and is staged as before.
const RECENT_MAX: usize = 64;
/// log2 of the key front cache's slot count.
const RECENT_KEY_BITS: u32 = 9;
/// log2 of the text value front cache's slot count.
const RECENT_VALUE_BITS: u32 = 8;
/// `RecentSlot::len` of a slot that holds nothing (an empty token is a key).
const EMPTY_SLOT: u8 = u8::MAX;

/// One direct-mapped front-cache slot: a column id and up to [`RECENT_MAX`]
/// bytes. `staged` marks, in the value cache, that the value's exact bytes
/// were staged too, not only its tokens.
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

    /// True when the slot holds exactly `column_id` and `bytes`: the hit is
    /// confirmed on the bytes themselves, never on the slot index.
    fn holds(&self, column_id: u32, bytes: &[u8]) -> bool {
        usize::from(self.len) == bytes.len()
            && self.column_id == column_id
            && self.bytes[..bytes.len()] == *bytes
    }

    /// Stores `column_id` and `bytes`, which must be at most [`RECENT_MAX`]
    /// bytes.
    fn set(&mut self, column_id: u32, bytes: &[u8], staged: bool) {
        self.column_id = column_id;
        self.len = bytes.len() as u8;
        self.staged = staged;
        self.bytes[..bytes.len()].copy_from_slice(bytes);
    }
}

/// The slot of `(column_id, bytes)` in a front cache of `1 << bits` slots,
/// from the column id, the length and the first and last 8 bytes only. Two
/// keys that agree on all of those share a slot; [`RecentSlot::holds`]
/// compares the full bytes, so sharing a slot costs a miss, never a key.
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

/// The three 64-bit hashes for a `(column_id, token)` key under `seed`,
/// read from disjoint bytes of the BLAKE3 digest so block selection and the
/// within-block probes are independent.
struct KeyHash {
    /// Selects the 512-bit block.
    block: u64,
    /// Within-block double-hashing base.
    g1: u64,
    /// Within-block double-hashing stride, low bit forced set so it is never
    /// zero (mod 512).
    g2: u64,
}

/// Test-only instrument: counts `key_hash` (BLAKE3) invocations on the
/// current thread. A `debug_assert!` cannot answer "how many", and the tests
/// below assert exact counts, so this needs a queryable value. Thread-local,
/// so parallel tests do not race a shared counter.
#[cfg(test)]
mod hash_calls {
    use std::cell::Cell;

    thread_local! {
        static CALLS: Cell<u64> = const { Cell::new(0) };
    }

    pub(super) fn bump() {
        CALLS.with(|c| c.set(c.get() + 1));
    }

    pub(super) fn reset() {
        CALLS.with(|c| c.set(0));
    }

    pub(super) fn count() -> u64 {
        CALLS.with(Cell::get)
    }
}

/// `h = blake3(seed_le || column_id_le || token)`. `block` is bytes 0..8 LE,
/// `g1` is bytes 8..16 LE, `g2` is bytes 16..24 LE with the low bit forced
/// set. Using disjoint digest bytes for the block and the offsets keeps the
/// first probe from being congruent to the block index (which would collapse
/// most set bits onto two offsets and wreck the false-positive rate).
fn key_hash(seed: u64, column_id: u32, token: &[u8]) -> KeyHash {
    #[cfg(test)]
    hash_calls::bump();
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

/// The `k` bit indices a key sets or probes, given the filter geometry.
fn probe_bits(h: &KeyHash, k: u8, block_count: u64) -> impl Iterator<Item = u64> {
    let base = (h.block % block_count) * BLOCK_BITS;
    let g1 = h.g1;
    let g2 = h.g2;
    (0..u64::from(k)).map(move |i| base + (g1.wrapping_add(i.wrapping_mul(g2)) % BLOCK_BITS))
}

fn set_bit(bits: &mut [u8], bit: u64) {
    bits[(bit / 8) as usize] |= 1u8 << ((bit % 8) as u32);
}

fn get_bit(bits: &[u8], bit: u64) -> bool {
    bits[(bit / 8) as usize] & (1u8 << ((bit % 8) as u32)) != 0
}

/// What a [`BloomBuilder`]'s staging calls did, for the staging-count tests
/// and probes (issue #4943). Not part of the crate's supported API.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StagingCounts {
    /// `insert_text` and `insert_text_str` calls.
    pub texts: u64,
    /// Of `texts`, those the value front cache answered without tokenizing.
    pub texts_skipped: u64,
    /// `insert` calls, from callers and from `insert_text`.
    pub keys: u64,
    /// Of `keys`, those the key front cache answered.
    pub keys_cached: u64,
    /// Probes of the SipHash staged set.
    pub probes: u64,
    /// Of `probes`, those that staged a new key.
    pub staged: u64,
}

/// Accumulates distinct `(column_id, token)` keys, then sizes and serializes a
/// blocked bloom filter for them.
///
/// The staged key is the raw `column_id_le || token` bytes, deduplicated
/// before any BLAKE3 is computed. A CPU profile of ingest attributed 57% of
/// per-row time to `key_hash` before this change (issue #1518) -- a
/// basis-independent figure. Per block (a `BloomBuilder` is one per row
/// block, not per object), `insert` runs `inserts_per_block /
/// distinct_per_block` times more often than there are distinct keys; the
/// object-level ratio (20x-349x, issue #1518) is an upper bound on that
/// per-builder ratio, not the ratio itself, since a token spanning multiple
/// blocks counts once in the per-object distinct total but once per builder.
/// Staging the raw key first defers `key_hash` to `finish`, which runs it
/// exactly once per distinct key: the same `n` BLAKE3 invocations now all run
/// inside one `finish` call instead of being spread across `insert` calls.
/// The emitted bytes are unchanged: `finish` reconstructs the same
/// `(block, g1, g2)` triple set the old insert-time hashing produced (it even
/// re-deduplicates by triple, so a BLAKE3 collision between two distinct raw
/// keys still collapses to one, matching the old distinct-triple count that
/// sizes the filter).
///
/// `finish` takes `self` by value and drains `staged`. `triples` is built
/// with capacity `self.staged.len()` before the drain loop, which reserves
/// the full bucket array up front, so `staged` and `triples` are both fully
/// live at once: draining does not roughly halve peak memory.
///
/// Per-key cost at that peak, on the same basis for both tables (hashbrown
/// adds one control byte per slot and keeps the load factor between about
/// 0.4375 just after a resize and 0.875 just before the next one, so a
/// slot's real cost is `(value_width + 1) / load_factor`, not the bare
/// value width):
/// - `staged: HashSet<Box<[u8]>>` -- each slot holds a `Box<[u8]>` fat
///   pointer (16 bytes: data pointer + length), so the slot itself costs
///   `(16 + 1) / 0.875` to `(16 + 1) / 0.4375`, roughly 19 to 39 bytes. That
///   pointer addresses a separate heap allocation for the raw
///   `column_id_le || token` bytes: up to 4 + 64 = 68 bytes of data (the
///   64-byte token bound `insert` documents below) plus a typical ~16-byte
///   allocator header, roughly 84 bytes. Staged cost: roughly 103 to 123
///   bytes per distinct key.
/// - `triples: HashSet<(u64, u64, u64)>` -- the 24-byte tuple lives inline
///   in the slot, no separate heap allocation, so the slot costs
///   `(24 + 1) / 0.875` to `(24 + 1) / 0.4375`, roughly 29 to 57 bytes per
///   distinct key.
///
/// Both tables are live at peak (above), so the combined peak cost is their
/// sum: roughly 132 to 180 bytes per distinct key. That is an increase over
/// the old builder's single `staged: HashSet<(u64, u64, u64)>` (~29 to 57
/// bytes per distinct key on the same basis), roughly 3x -- negligible in
/// absolute terms at a per-block builder's typical scale (a few MB at
/// ~16k distinct keys).
///
/// Two fixed-size, direct-mapped front caches sit in front of `staged`
/// (issue #4943): `recent_keys`, 512 slots of recently staged keys, and
/// `recent_values`, 256 slots of recently staged text values (see
/// [`BloomBuilder::insert_text`]). Each slot is a [`RecentSlot`] of 72 bytes
/// (a 4-byte column id, a length byte, a flag byte and 64 key bytes), so the
/// two add exactly `(512 + 256) * 72 = 55,296` bytes per builder, whatever
/// the key count. They are allocated on the first insert and freed when
/// `finish` starts, so the per-key peak above is unchanged. The struct itself
/// grows by two `Vec` headers and the six `u64` of [`StagingCounts`],
/// `2 * 24 + 48 = 96` bytes. The staging phase's bound therefore grows by
/// a fixed 55,392 bytes, whatever the key count. A key slot only ever holds
/// a key already in `staged`; a value slot holds a value whose token keys
/// are in `staged`, flagged with whether its exact bytes are too. A hit
/// compares the full bytes, so a cache can skip only work that would stage
/// nothing new; a miss falls through to `staged`.
///
/// Both sets hash with std's SipHash `RandomState`: `staged` holds
/// tenant-chosen tokens, and `triples` follows the same rule so the crate has
/// one hasher policy (owner decision on issue #3228). The hasher does not
/// change which keys are distinct, so it does not change the emitted bytes.
/// The front caches are bounded and index with a cheap multiplicative hash;
/// an adversarial key stream can make every lookup miss, which costs the
/// SipHash probe the builder paid before them plus one slot compare and one
/// slot write of at most 64 bytes.
pub struct BloomBuilder {
    seed: u64,
    /// Distinct `column_id_le || token` byte strings. Queried by `&[u8]` via
    /// `Box<[u8]>: Borrow<[u8]>`, so a duplicate insert probes without
    /// allocating. Hashed with std's SipHash `RandomState`, not a faster
    /// non-SipHash hasher: the keys are tenant-chosen tokens, nothing caps
    /// how many distinct keys a block stages, and the owner declined a
    /// hasher without HashDoS resistance for this data (issue #3228).
    staged: HashSet<Box<[u8]>>,
    /// Reused `column_id_le || token` buffer for the membership probe, so a
    /// duplicate insert copies bytes but allocates nothing.
    scratch: Vec<u8>,
    /// Keys known to be in `staged`, `1 << RECENT_KEY_BITS` slots once the
    /// first key arrives.
    recent_keys: Vec<RecentSlot>,
    /// Text values whose keys are all in `staged`, `1 << RECENT_VALUE_BITS`
    /// slots once the first value arrives.
    recent_values: Vec<RecentSlot>,
    counts: StagingCounts,
}

impl BloomBuilder {
    pub fn new(seed: u64) -> Self {
        BloomBuilder {
            seed,
            staged: HashSet::default(),
            scratch: Vec::new(),
            recent_keys: Vec::new(),
            recent_values: Vec::new(),
            counts: StagingCounts::default(),
        }
    }

    /// What this builder's staging calls have done so far.
    #[doc(hidden)]
    pub fn staging_counts(&self) -> StagingCounts {
        self.counts
    }

    /// Stages one field-scoped token. Duplicates collapse; the filter is
    /// sized by the distinct-*triple* count `finish` computes after hashing
    /// and re-deduping the staged keys, not by the staged distinct-key
    /// count itself. No BLAKE3 here: only distinct keys reach `key_hash`,
    /// in `finish`.
    ///
    /// `token` is not length-checked or truncated here. The crate's
    /// per-key memory bound holds only because every current caller keeps
    /// `token` at or under 64 bytes: `ravel-logseg`'s writer module bounds
    /// whole-value inserts with a private 64-byte const (`EXACT_BLOOM_MAX`,
    /// crates/ravel-logseg/src/writer.rs), and the tokenizer bounds word
    /// tokens with a private 64-byte module const (`TOKEN_MAX_BYTES` in
    /// crates/ravel-codec/src/tokenizer.rs) -- neither const is importable
    /// from here. The governing contract is docs/log-segment-format.md,
    /// which states the 64-byte cap normatively (lines 747, 998) and that it
    /// is not a pinned invariant (line 1002), so it can move without a
    /// format version bump: check that doc, not these consts, for whether
    /// the bound has changed. A caller outside those two paths can pass an
    /// arbitrary-length slice, and this function will stage it as-is.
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

    /// Adds `column_id_le || token` to `staged` unless it is already there.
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

    /// Stages a text value under `column_id`: each word token of `value`
    /// when it is valid UTF-8 ([`crate::tokenizer::for_each_token`]), and
    /// `value` itself when it is at most `exact_max` bytes. Invalid UTF-8
    /// stages no token, only the exact bytes when short enough.
    ///
    /// The keys staged are a function of `(column_id, value, value.len() <=
    /// exact_max)` alone, so a value already staged under the same column in
    /// this builder is skipped without tokenizing it again when the value
    /// front cache still holds it (byte-equal, same column, and with its exact
    /// bytes staged whenever this call would stage them).
    pub fn insert_text(&mut self, column_id: u32, value: &[u8], exact_max: usize) {
        self.insert_text_with(column_id, value, exact_max, |v| std::str::from_utf8(v).ok());
    }

    /// [`BloomBuilder::insert_text`] for a caller that already holds a `str`,
    /// so `value` is not validated as UTF-8 again.
    pub fn insert_text_str(&mut self, column_id: u32, value: &str, exact_max: usize) {
        self.insert_text_with(column_id, value.as_bytes(), exact_max, |_| Some(value));
    }

    fn insert_text_with<'v>(
        &mut self,
        column_id: u32,
        value: &'v [u8],
        exact_max: usize,
        text: impl FnOnce(&'v [u8]) -> Option<&'v str>,
    ) {
        self.counts.texts += 1;
        let exact = value.len() <= exact_max;
        let slot = if value.len() <= RECENT_MAX {
            if self.recent_values.is_empty() {
                self.recent_values = vec![RecentSlot::EMPTY; 1 << RECENT_VALUE_BITS];
            }
            let i = recent_index(column_id, value, RECENT_VALUE_BITS);
            let cached = &self.recent_values[i];
            if cached.holds(column_id, value) {
                if cached.staged || !exact {
                    self.counts.texts_skipped += 1;
                    return;
                }
                // Its tokens are staged; only the exact bytes are missing.
                self.insert(column_id, value);
                self.recent_values[i].staged = true;
                return;
            }
            Some(i)
        } else {
            None
        };
        if let Some(s) = text(value) {
            for_each_token(s, |tok| self.insert(column_id, tok));
        }
        if exact {
            self.insert(column_id, value);
        }
        if let Some(i) = slot {
            self.recent_values[i].set(column_id, value, exact);
        }
    }

    /// Sizes the filter for a ~1% false-positive rate at the staged distinct
    /// count (`m_bits` rounded up to a power of two, at least 512 bits) and
    /// returns the serialized entry bytes: `m_bits` uvarint, `k` u8, `seed`
    /// u64 LE, then the bit array (`m_bits / 8` bytes).
    pub fn finish(self) -> Vec<u8> {
        self.finish_sized(|target| target.max(BLOCK_BITS).next_power_of_two())
    }

    /// Like [`BloomBuilder::finish`], but `m_bits` is `max(512, ceil(9.585 *
    /// n))` rounded up to a multiple of 512 rather than to a power of two, so
    /// the filter never carries up to twice the bits its key count needs.
    /// RLOG from version 5 writes this form; parse it with
    /// [`BloomView::parse_exact`].
    pub fn finish_exact(self) -> Vec<u8> {
        self.finish_sized(|target| target.max(BLOCK_BITS).div_ceil(BLOCK_BITS) * BLOCK_BITS)
    }

    /// The shared body of the two `finish` forms; `size` maps the unrounded
    /// bit target to `m_bits`, which must be a nonzero multiple of 512.
    fn finish_sized(mut self, size: impl FnOnce(u64) -> u64) -> Vec<u8> {
        drop(std::mem::take(&mut self.recent_keys));
        drop(std::mem::take(&mut self.recent_values));
        // Hash each distinct raw key once, then dedup by triple exactly as the
        // old insert-time path did (idempotent for bit-setting, but the
        // distinct-triple count is what sizes the filter). Draining (instead
        // of borrowing) frees each key's `Box<[u8]>` as it is hashed, but the
        // capacity reserved below covers the full table up front, so `staged`
        // and `triples` are both fully live once the loop starts -- see the
        // struct doc for the measured peak and per-key arithmetic.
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
        let m_bits = size(target);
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

/// A parsed, read-only view over one serialized bloom entry.
pub struct BloomView<'a> {
    m_bits: u64,
    k: u8,
    seed: u64,
    bits: &'a [u8],
}

impl<'a> BloomView<'a> {
    /// Parses an entry. Rejects a truncated buffer, an `m_bits` that is not a
    /// power of two or is below 512, a `k` of 0, a bit array whose length is
    /// not `m_bits / 8`, and trailing bytes.
    pub fn parse(bytes: &'a [u8]) -> Result<Self, CodecError> {
        Self::parse_sized(bytes, |m_bits| {
            m_bits >= BLOCK_BITS && m_bits.is_power_of_two()
        })
    }

    /// Parses an entry written by [`BloomBuilder::finish_exact`]: identical to
    /// [`BloomView::parse`] except that `m_bits` must be a nonzero multiple
    /// of 512 rather than a power of two.
    pub fn parse_exact(bytes: &'a [u8]) -> Result<Self, CodecError> {
        Self::parse_sized(bytes, |m_bits| {
            m_bits >= BLOCK_BITS && m_bits % BLOCK_BITS == 0
        })
    }

    fn parse_sized(bytes: &'a [u8], accept: impl FnOnce(u64) -> bool) -> Result<Self, CodecError> {
        let mut pos = 0;
        let m_bits = get_uvarint(bytes, &mut pos)?;
        if !accept(m_bits) {
            return Err(CodecError::Corrupted(format!("bloom m_bits {m_bits}")));
        }
        let k = *bytes
            .get(pos)
            .ok_or_else(|| CodecError::Corrupted("bloom truncated at k".into()))?;
        pos += 1;
        if k == 0 {
            return Err(CodecError::Corrupted("bloom k is zero".into()));
        }
        let seed_bytes = bytes
            .get(pos..pos + 8)
            .ok_or_else(|| CodecError::Corrupted("bloom truncated at seed".into()))?;
        let mut seed_arr = [0u8; 8];
        seed_arr.copy_from_slice(seed_bytes);
        let seed = u64::from_le_bytes(seed_arr);
        pos += 8;
        let bits = bytes
            .get(pos..)
            .ok_or_else(|| CodecError::Corrupted("bloom truncated at bits".into()))?;
        if bits.len() as u64 != m_bits / 8 {
            return Err(CodecError::Corrupted(format!(
                "bloom bits length {} != {}",
                bits.len(),
                m_bits / 8
            )));
        }
        Ok(BloomView {
            m_bits,
            k,
            seed,
            bits,
        })
    }

    /// True if the block may contain `token` in `column_id`. A false result
    /// is proof of absence; a true result may be a false positive.
    pub fn may_contain(&self, column_id: u32, token: &[u8]) -> bool {
        let h = key_hash(self.seed, column_id, token);
        let block_count = self.m_bits / BLOCK_BITS;
        probe_bits(&h, self.k, block_count).all(|bit| get_bit(self.bits, bit))
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    /// Owner decision on issue #3228: `staged` holds tenant tokens and keeps
    /// std's SipHash `RandomState`. Swapping the hasher fails to compile here.
    fn staged_uses_siphash(_: &HashSet<Box<[u8]>, std::collections::hash_map::RandomState>) {}

    #[test]
    fn staged_set_hasher_is_pinned_to_siphash() {
        let builder = BloomBuilder::new(0);
        staged_uses_siphash(&builder.staged);
    }

    #[test]
    fn field_scoping_separates_columns() {
        let mut b = BloomBuilder::new(7);
        b.insert(1, b"timeout");
        let bytes = b.finish();
        let v = BloomView::parse(&bytes).expect("parse");
        assert!(v.may_contain(1, b"timeout"));
        assert!(!v.may_contain(2, b"timeout"));
    }

    #[test]
    fn empty_filter_contains_nothing() {
        let bytes = BloomBuilder::new(0).finish();
        let v = BloomView::parse(&bytes).expect("parse");
        assert!(!v.may_contain(0, b"anything"));
    }

    #[test]
    fn measured_fpr_near_target() {
        let mut b = BloomBuilder::new(42);
        for i in 0..10_000u32 {
            b.insert(3, format!("token-{i}").as_bytes());
        }
        let bytes = b.finish();
        let v = BloomView::parse(&bytes).expect("parse");
        // Inserted tokens never report absent.
        for i in 0..10_000u32 {
            assert!(v.may_contain(3, format!("token-{i}").as_bytes()));
        }
        let mut fp = 0u32;
        let probes = 100_000u32;
        for i in 0..probes {
            if v.may_contain(3, format!("absent-{i}").as_bytes()) {
                fp += 1;
            }
        }
        let fpr = f64::from(fp) / f64::from(probes);
        assert!(fpr < 0.03, "fpr {fpr} too high");
    }

    #[test]
    fn blake3_scales_with_distinct_keys_not_inserts() {
        // Many duplicates of one key: BLAKE3 runs exactly once, in finish.
        let mut b = BloomBuilder::new(9);
        hash_calls::reset();
        for _ in 0..10_000 {
            b.insert(5, b"same-token");
        }
        assert_eq!(hash_calls::count(), 0, "insert must not hash");
        let _ = b.finish();
        assert_eq!(
            hash_calls::count(),
            1,
            "one distinct key must hash exactly once"
        );

        // M distinct keys: exactly M invocations, still none on insert.
        let m: u32 = 500;
        let mut b = BloomBuilder::new(9);
        hash_calls::reset();
        for i in 0..m {
            b.insert(5, format!("token-{i}").as_bytes());
        }
        assert_eq!(hash_calls::count(), 0, "insert must not hash");
        let _ = b.finish();
        assert_eq!(
            u32::try_from(hash_calls::count()).expect("count fits u32"),
            m,
            "distinct-key count must equal BLAKE3 invocations"
        );
    }

    #[test]
    fn parse_rejects_corrupt_entries() {
        // Truncated: empty buffer.
        assert!(matches!(
            BloomView::parse(&[]),
            Err(CodecError::Corrupted(_))
        ));
        // m_bits not a power of two.
        let mut bad = Vec::new();
        put_uvarint(&mut bad, 513);
        bad.push(7);
        bad.extend_from_slice(&0u64.to_le_bytes());
        assert!(matches!(
            BloomView::parse(&bad),
            Err(CodecError::Corrupted(_))
        ));
        // k = 0.
        let mut bad = Vec::new();
        put_uvarint(&mut bad, 512);
        bad.push(0);
        bad.extend_from_slice(&0u64.to_le_bytes());
        bad.extend_from_slice(&[0u8; 64]);
        assert!(matches!(
            BloomView::parse(&bad),
            Err(CodecError::Corrupted(_))
        ));
        // Wrong bit-array length (512 bits needs 64 bytes; give 10).
        let mut bad = Vec::new();
        put_uvarint(&mut bad, 512);
        bad.push(7);
        bad.extend_from_slice(&0u64.to_le_bytes());
        bad.extend_from_slice(&[0u8; 10]);
        assert!(matches!(
            BloomView::parse(&bad),
            Err(CodecError::Corrupted(_))
        ));
    }

    fn exact_filter(n: u32) -> Vec<u8> {
        let mut b = BloomBuilder::new(3);
        for i in 0..n {
            b.insert(1, format!("tok{i}").as_bytes());
        }
        b.finish_exact()
    }

    fn m_bits_of(entry: &[u8]) -> u64 {
        let mut pos = 0;
        get_uvarint(entry, &mut pos).expect("m_bits")
    }

    /// An entry of `m_bits` with a well-formed rest, for the parse checks.
    fn entry_with_m_bits(m_bits: u64) -> Vec<u8> {
        let mut e = Vec::new();
        put_uvarint(&mut e, m_bits);
        e.push(K);
        e.extend_from_slice(&0u64.to_le_bytes());
        e.extend_from_slice(&vec![0u8; (m_bits / 8) as usize]);
        e
    }

    /// `m_bits = max(512, ceil(9.585 n))` rounded up to a multiple of 512:
    /// 107 keys need 1026 bits and get 1536, where the power-of-two form
    /// would give 2048.
    #[test]
    fn finish_exact_sizes_to_a_multiple_of_512() {
        for (n, want) in [
            (0u32, 512u64),
            (53, 512),
            (54, 1024),
            (100, 1024),
            (107, 1536),
            (1000, 9728),
        ] {
            let entry = exact_filter(n);
            assert_eq!(m_bits_of(&entry), want, "n = {n}");
            assert_eq!(entry.len(), entry_with_m_bits(want).len(), "n = {n}");
        }
        assert_eq!(m_bits_of(&build_pow2(107)), 2048);
    }

    fn build_pow2(n: u32) -> Vec<u8> {
        let mut b = BloomBuilder::new(3);
        for i in 0..n {
            b.insert(1, format!("tok{i}").as_bytes());
        }
        b.finish()
    }

    #[test]
    fn exact_filter_has_no_false_negatives() {
        let entry = exact_filter(1000);
        let v = BloomView::parse_exact(&entry).expect("parse_exact");
        for i in 0..1000 {
            assert!(v.may_contain(1, format!("tok{i}").as_bytes()), "tok{i}");
        }
    }

    #[test]
    fn parse_exact_refuses_a_length_not_a_multiple_of_512() {
        for m_bits in [0u64, 256, 513, 1000, 1528] {
            let e = entry_with_m_bits(m_bits);
            assert!(
                matches!(BloomView::parse_exact(&e), Err(CodecError::Corrupted(_))),
                "m_bits {m_bits}"
            );
        }
        for m_bits in [512u64, 1024, 1536, 9728] {
            BloomView::parse_exact(&entry_with_m_bits(m_bits)).expect("multiple of 512");
        }
    }

    #[test]
    fn parse_still_refuses_a_non_power_of_two_length() {
        for m_bits in [1536u64, 9728] {
            assert!(
                matches!(
                    BloomView::parse(&entry_with_m_bits(m_bits)),
                    Err(CodecError::Corrupted(_))
                ),
                "m_bits {m_bits}"
            );
        }
        BloomView::parse(&entry_with_m_bits(2048)).expect("power of two");
    }
}

/// The soundness property: for any corpus, every inserted token probes
/// positive. A false negative is impossible by construction.
#[cfg(test)]
#[allow(clippy::expect_used)]
mod proptests {
    use super::*;
    use proptest::prelude::*;

    /// The pre-#1518 algorithm: hash on every insert, stage the triple, size
    /// and serialize from the distinct-triple set. The new builder must emit
    /// bytes identical to this for every input and every insert order.
    fn reference_filter(seed: u64, inserts: &[(u32, Vec<u8>)]) -> Vec<u8> {
        let mut staged: HashSet<(u64, u64, u64)> = HashSet::new();
        for (col, tok) in inserts {
            let h = key_hash(seed, *col, tok);
            staged.insert((h.block, h.g1, h.g2));
        }
        let n = staged.len() as f64;
        let target = (n * BITS_PER_ELEM).ceil() as u64;
        let m_bits = target.max(BLOCK_BITS).next_power_of_two();
        let block_count = m_bits / BLOCK_BITS;
        let mut bits = vec![0u8; (m_bits / 8) as usize];
        for (block, g1, g2) in &staged {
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
        out.extend_from_slice(&seed.to_le_bytes());
        out.extend_from_slice(&bits);
        out
    }

    fn build(seed: u64, inserts: &[(u32, Vec<u8>)]) -> Vec<u8> {
        let mut b = BloomBuilder::new(seed);
        for (col, tok) in inserts {
            b.insert(*col, tok);
        }
        b.finish()
    }

    /// Word tokens and short exact values of a fixed log corpus over three
    /// columns, with heavy duplication and enough distinct keys that the
    /// filter spans several 512-bit blocks.
    fn fixed_corpus() -> Vec<(u32, Vec<u8>)> {
        let mut out = Vec::new();
        for i in 0..400u32 {
            let body = format!(
                "GET /api/v{}/users/{} status={} latency_ms={} Host=Svc-{} İstanbul ΑΒΓ 世界",
                i % 3,
                i * 7 % 101,
                [200, 404, 500][(i % 3) as usize],
                i * 13 % 257,
                i % 5
            );
            let attr = format!("pod-{}", i % 11);
            for (col, text) in [(0u32, body.as_str()), (1, attr.as_str()), (2, "OK")] {
                for tok in crate::tokenizer::tokens(text) {
                    out.push((col, tok));
                }
                if text.len() <= 64 {
                    out.push((col, text.as_bytes().to_vec()));
                }
            }
        }
        out
    }

    /// The fixed corpus's finished bloom bytes equal the oracle builder's
    /// (power-of-two form) and, in both sizing forms, the length and digest
    /// pinned from the builder as it was before ADR-3492 D4.
    #[test]
    fn bloom_bits_are_unchanged() {
        let corpus = fixed_corpus();
        let seed = 0x005e_ed0f_3495;
        let mut b = BloomBuilder::new(seed);
        let mut e = BloomBuilder::new(seed);
        for (col, tok) in &corpus {
            b.insert(*col, tok);
            e.insert(*col, tok);
        }
        let pow2 = b.finish();
        let exact = e.finish_exact();
        assert_eq!(pow2, reference_filter(seed, &corpus));
        assert_eq!(
            (pow2.len(), blake3::hash(&pow2).to_hex().to_string()),
            (
                523,
                "ebfa2c194ed26b952b4ec775e213da49cfa6dd67d22a3a7231355837dc893e1b".to_string()
            )
        );
        assert_eq!(
            (exact.len(), blake3::hash(&exact).to_hex().to_string()),
            (
                395,
                "779c568c38d754bae581481bf0dc1a7be1c7e67dbe49dc42af0e90106dba0975".to_string()
            )
        );
    }

    proptest! {
        // Byte-for-byte identical to the pre-#1518 output, over random column
        // ids, token lengths (including empty and >64 bytes), seeds, insert
        // orders, and high duplicate densities (a small key pool picked many
        // times). Insert order must not change the bytes.
        //
        // The pool is drawn from two size ranges so both filter geometries
        // stay covered every run: 1..=53 distinct keys keeps `block_count ==
        // 1` reachable (`ceil(n * 9.585) <= 512` iff `n <= 53`), and 54..=599
        // routinely lands above the floor (`block_count > 1`).
        #[test]
        fn byte_identical_to_reference(
            pool in prop_oneof![
                proptest::collection::vec(
                    (0u32..8u32, proptest::collection::vec(any::<u8>(), 0..80usize)),
                    1..54usize),
                proptest::collection::vec(
                    (0u32..8u32, proptest::collection::vec(any::<u8>(), 0..80usize)),
                    54..600usize),
            ],
            picks in proptest::collection::vec(any::<usize>(), 0..1600usize),
            seed in any::<u64>(),
        ) {
            let inserts: Vec<(u32, Vec<u8>)> = picks
                .iter()
                .map(|&i| pool[i % pool.len()].clone())
                .collect();
            let reference = reference_filter(seed, &inserts);
            let mine = build(seed, &inserts);
            prop_assert_eq!(&mine, &reference);

            // Insert order independence: reversed inserts, same bytes.
            let reversed: Vec<(u32, Vec<u8>)> = inserts.iter().rev().cloned().collect();
            prop_assert_eq!(build(seed, &reversed), mine);
        }
    }

    proptest! {
        #[test]
        fn no_false_negatives(
            tokens in proptest::collection::vec(
                proptest::collection::vec(any::<u8>(), 1..32), 1..500),
            col in 0u32..8,
            seed in any::<u64>(),
        ) {
            let mut b = BloomBuilder::new(seed);
            for t in &tokens {
                b.insert(col, t);
            }
            let bytes = b.finish();
            let v = BloomView::parse(&bytes).expect("parse");
            for t in &tokens {
                prop_assert!(v.may_contain(col, t));
            }
        }

        #[test]
        fn parse_arbitrary_bytes_never_panics(
            bytes in proptest::collection::vec(any::<u8>(), 0..256),
        ) {
            if let Ok(v) = BloomView::parse(&bytes) {
                let _ = v.may_contain(0, b"probe");
            }
        }
    }
}

/// The front caches (issue #4943) against the builder as it was before them:
/// a private copy that probes the SipHash set on every insert and tokenizes
/// every text value. The front caches may only skip work that stages nothing
/// new, so every input must finish to the oracle's bytes in both forms.
#[cfg(test)]
#[allow(clippy::expect_used)]
mod front_cache_tests {
    use super::*;
    use proptest::prelude::*;

    /// The writer's exact-value cap (`EXACT_BLOOM_MAX` in ravel-logseg).
    const EXACT_MAX: usize = 64;

    /// The pre-#4943 builder: every insert probes `staged`.
    struct OracleBuilder {
        seed: u64,
        staged: HashSet<Box<[u8]>>,
    }

    impl OracleBuilder {
        fn new(seed: u64) -> Self {
            OracleBuilder {
                seed,
                staged: HashSet::new(),
            }
        }

        fn insert(&mut self, column_id: u32, token: &[u8]) {
            let mut key = column_id.to_le_bytes().to_vec();
            key.extend_from_slice(token);
            if !self.staged.contains(key.as_slice()) {
                self.staged.insert(key.into());
            }
        }

        /// The writer's `insert_text` before #4943.
        fn insert_text(&mut self, column_id: u32, bytes: &[u8], exact_max: usize) {
            if let Ok(s) = std::str::from_utf8(bytes) {
                for_each_token(s, |tok| self.insert(column_id, tok));
            }
            if bytes.len() <= exact_max {
                self.insert(column_id, bytes);
            }
        }

        fn finish_sized(self, size: impl FnOnce(u64) -> u64) -> Vec<u8> {
            let mut triples: HashSet<(u64, u64, u64)> = HashSet::with_capacity(self.staged.len());
            for key in &self.staged {
                let mut col = [0u8; 4];
                col.copy_from_slice(&key[..4]);
                let h = key_hash(self.seed, u32::from_le_bytes(col), &key[4..]);
                triples.insert((h.block, h.g1, h.g2));
            }
            let n = triples.len() as f64;
            let m_bits = size((n * BITS_PER_ELEM).ceil() as u64);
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

    /// One staging call, applied identically to both builders.
    #[derive(Clone, Debug)]
    enum Op {
        /// `insert_text` (or `insert_text_str` when `as_str` and the bytes are
        /// UTF-8) with this exact-value cap.
        Text {
            column_id: u32,
            value: Vec<u8>,
            exact_max: usize,
            as_str: bool,
        },
        /// A direct `insert`.
        Key { column_id: u32, token: Vec<u8> },
    }

    fn apply_new(b: &mut BloomBuilder, ops: &[Op]) {
        for op in ops {
            match op {
                Op::Text {
                    column_id,
                    value,
                    exact_max,
                    as_str,
                } => match std::str::from_utf8(value) {
                    Ok(s) if *as_str => b.insert_text_str(*column_id, s, *exact_max),
                    _ => b.insert_text(*column_id, value, *exact_max),
                },
                Op::Key { column_id, token } => b.insert(*column_id, token),
            }
        }
    }

    fn apply_oracle(b: &mut OracleBuilder, ops: &[Op]) {
        for op in ops {
            match op {
                Op::Text {
                    column_id,
                    value,
                    exact_max,
                    ..
                } => b.insert_text(*column_id, value, *exact_max),
                Op::Key { column_id, token } => b.insert(*column_id, token),
            }
        }
    }

    fn pow2(target: u64) -> u64 {
        target.max(BLOCK_BITS).next_power_of_two()
    }

    fn exact(target: u64) -> u64 {
        target.max(BLOCK_BITS).div_ceil(BLOCK_BITS) * BLOCK_BITS
    }

    /// `finish` and `finish_exact` bytes, in that order.
    type Finished = (Vec<u8>, Vec<u8>);

    /// Both finish forms of the new builder and of the oracle over `ops`.
    fn finish_both(seed: u64, ops: &[Op]) -> (Finished, Finished) {
        let mut a = BloomBuilder::new(seed);
        let mut b = BloomBuilder::new(seed);
        apply_new(&mut a, ops);
        apply_new(&mut b, ops);
        let mut o1 = OracleBuilder::new(seed);
        let mut o2 = OracleBuilder::new(seed);
        apply_oracle(&mut o1, ops);
        apply_oracle(&mut o2, ops);
        (
            (a.finish(), b.finish_exact()),
            (o1.finish_sized(pow2), o2.finish_sized(exact)),
        )
    }

    fn text(column_id: u32, value: &[u8]) -> Op {
        Op::Text {
            column_id,
            value: value.to_vec(),
            exact_max: EXACT_MAX,
            as_str: false,
        }
    }

    /// Two different values of one length that agree on their first and last
    /// 8 bytes: [`recent_index`] reads nothing else, so they share a slot in
    /// both caches at any slot count, and so does any hash of those inputs.
    const SHARED_SLOT: [&[u8]; 2] = [b"prefix00 alpha suffix00", b"prefix00 omega suffix00"];

    #[test]
    fn values_sharing_a_slot_are_both_staged() {
        let [a, b] = SHARED_SLOT;
        assert_eq!(a.len(), b.len());
        assert_ne!(a, b);
        assert_eq!(
            recent_index(3, a, RECENT_VALUE_BITS),
            recent_index(3, b, RECENT_VALUE_BITS)
        );
        // The same value under a second column that lands in the same slot.
        let other = (4u32..)
            .find(|c| {
                recent_index(*c, a, RECENT_VALUE_BITS) == recent_index(3, a, RECENT_VALUE_BITS)
            })
            .expect("some column shares the slot");
        let mut builder = BloomBuilder::new(11);
        // `b` meets `a` in the slot (same column, other bytes), then `other`
        // meets `b` (same bytes, other column).
        builder.insert_text(3, a, EXACT_MAX);
        builder.insert_text(3, b, EXACT_MAX);
        builder.insert_text(other, b, EXACT_MAX);
        let counts = builder.staging_counts();
        assert_eq!(
            counts.texts_skipped, 0,
            "a different value is never skipped"
        );
        let entry = builder.finish_exact();
        let view = BloomView::parse_exact(&entry).expect("parse_exact");
        for (column_id, key) in [
            (3, &b"alpha"[..]),
            (3, b"omega"),
            (3, a),
            (3, b),
            (other, b"omega"),
            (other, b),
        ] {
            assert!(
                view.may_contain(column_id, key),
                "{column_id} {:?}",
                String::from_utf8_lossy(key)
            );
        }
        let ops = [text(3, a), text(3, b), text(other, b)];
        let (mine, oracle) = finish_both(11, &ops);
        assert_eq!(mine, oracle);
    }

    #[test]
    fn keys_sharing_a_slot_are_both_staged() {
        let [a, b] = SHARED_SLOT;
        assert_eq!(
            recent_index(5, a, RECENT_KEY_BITS),
            recent_index(5, b, RECENT_KEY_BITS)
        );
        // The same token under a second column that lands in the same slot.
        let other = (6u32..)
            .find(|c| recent_index(*c, a, RECENT_KEY_BITS) == recent_index(5, a, RECENT_KEY_BITS))
            .expect("some column shares the slot");
        let mut builder = BloomBuilder::new(13);
        builder.insert(5, a);
        builder.insert(5, b);
        builder.insert(other, b);
        let counts = builder.staging_counts();
        assert_eq!(
            (counts.keys_cached, counts.staged),
            (0, 3),
            "no key that shares a slot with a different one is skipped"
        );
        let entry = builder.finish();
        let view = BloomView::parse(&entry).expect("parse");
        assert!(view.may_contain(5, a));
        assert!(view.may_contain(5, b));
        assert!(view.may_contain(other, b));
        let ops = [(5, a), (5, b), (other, b)].map(|(column_id, token)| Op::Key {
            column_id,
            token: token.to_vec(),
        });
        let (mine, oracle) = finish_both(13, &ops);
        assert_eq!(mine, oracle);
    }

    /// A value first staged without its exact bytes (a smaller cap) and then
    /// with them: the cached tokens are reused, the exact bytes are added.
    #[test]
    fn a_cached_value_still_stages_its_exact_bytes_when_asked() {
        let value = b"connection reset";
        let ops = [
            Op::Text {
                column_id: 2,
                value: value.to_vec(),
                exact_max: 4,
                as_str: false,
            },
            text(2, value),
        ];
        let (mine, oracle) = finish_both(17, &ops);
        assert_eq!(mine, oracle);
        let mut builder = BloomBuilder::new(17);
        apply_new(&mut builder, &ops);
        assert_eq!(builder.staging_counts().texts_skipped, 0);
        let entry = builder.finish();
        assert!(
            BloomView::parse(&entry)
                .expect("parse")
                .may_contain(2, value)
        );
    }

    /// Repeats are skipped: the counts the staging tests rely on move.
    #[test]
    fn repeats_skip_the_staged_set() {
        let mut builder = BloomBuilder::new(19);
        for _ in 0..100 {
            builder.insert_text_str(1, "GET /api/v1/orders", EXACT_MAX);
        }
        let c = builder.staging_counts();
        assert_eq!(
            (
                c.texts,
                c.texts_skipped,
                c.keys,
                c.keys_cached,
                c.probes,
                c.staged
            ),
            (100, 99, 5, 0, 5, 5)
        );
    }

    /// The struct doc's arithmetic: 72-byte slots, 512 + 256 of them, 55,296
    /// bytes, allocated once and not grown by further staging, plus 96 inline
    /// bytes of `Vec` headers and counters: 55,392 in all.
    #[test]
    fn front_caches_have_the_documented_fixed_size() {
        assert_eq!(std::mem::size_of::<RecentSlot>(), 72);
        let inline =
            2 * std::mem::size_of::<Vec<RecentSlot>>() + std::mem::size_of::<StagingCounts>();
        assert_eq!(inline, 96);
        let cache_bytes = |b: &BloomBuilder| {
            (b.recent_keys.capacity() + b.recent_values.capacity())
                * std::mem::size_of::<RecentSlot>()
        };
        let mut builder = BloomBuilder::new(0);
        assert_eq!(cache_bytes(&builder), 0, "nothing until the first insert");
        builder.insert_text(1, b"first value", EXACT_MAX);
        assert_eq!(cache_bytes(&builder), 55_296);
        for i in 0..20_000u32 {
            builder.insert_text(i % 7, format!("value {i} of many").as_bytes(), EXACT_MAX);
        }
        assert_eq!(cache_bytes(&builder), 55_296);
        assert_eq!(cache_bytes(&builder) + inline, 55_392);
    }

    fn value_strategy() -> impl Strategy<Value = Vec<u8>> {
        prop_oneof![
            // Short words from a tiny vocabulary: heavy repetition.
            proptest::sample::select(vec!["GET", "get", "INFO", "a b", "", "x"])
                .prop_map(|s| s.as_bytes().to_vec()),
            // Non-ASCII text, some of it past the token cap.
            proptest::sample::select(vec![
                "İstanbul café",
                "ΑΒΓ δέλτα",
                "世界 世界",
                "Größe überschritten: naïve",
            ])
            .prop_map(|s| s.as_bytes().to_vec()),
            // Same length, same first and last 8 bytes, different middle.
            (0u8..4).prop_map(|m| {
                let mut v = b"prefix00 mid_ suffix00".to_vec();
                v[12] = b'a' + m;
                v
            }),
            // Arbitrary bytes, often invalid UTF-8, around the 64-byte cap.
            proptest::collection::vec(any::<u8>(), 0..90usize),
            // ASCII text of words, past 64 bytes or not.
            proptest::collection::vec(
                proptest::sample::select(vec!["alpha", "beta", "GAMMA", "d3lta", "-", " "]),
                0..30usize
            )
            .prop_map(|w| w.concat().into_bytes()),
        ]
    }

    fn op_strategy() -> impl Strategy<Value = Op> {
        prop_oneof![
            8 => (0u32..4, value_strategy(), any::<bool>(), prop_oneof![
                9 => Just(EXACT_MAX),
                1 => 0usize..80,
            ])
                .prop_map(|(column_id, value, as_str, exact_max)| Op::Text {
                    column_id,
                    value,
                    exact_max,
                    as_str,
                }),
            1 => (0u32..4, value_strategy()).prop_map(|(column_id, token)| Op::Key {
                column_id,
                token,
            }),
        ]
    }

    proptest! {
        // Byte-equal to the oracle in both finish forms over random staging
        // sequences: repeated values, values over 64 bytes, non-ASCII text,
        // empty values, invalid UTF-8, the same value under two column ids,
        // values that share a front-cache slot, and per-call exact caps.
        #[test]
        fn staging_matches_the_oracle(
            pool in proptest::collection::vec(op_strategy(), 1..120usize),
            picks in proptest::collection::vec(any::<usize>(), 0..600usize),
            seed in any::<u64>(),
        ) {
            let ops: Vec<Op> = picks.iter().map(|&i| pool[i % pool.len()].clone()).collect();
            let (mine, oracle) = finish_both(seed, &ops);
            prop_assert_eq!(mine.0, oracle.0);
            prop_assert_eq!(mine.1, oracle.1);
        }
    }
}
