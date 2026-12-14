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

use std::collections::HashMap;
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};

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

/// A key's `(block, g1, g2)` from [`key_hash`].
type Triple = (u64, u64, u64);

/// The most heap a builder's staged set keeps from one block to the next
/// ([`BloomBuilder::finish_exact_reset`]): 4 MiB of arena, slot table and
/// triples, counted by capacity. It is sized to stay near the CPU caches:
/// with 16 MiB, `ravel-logseg`'s `bloom_reuse_probe` measured a slower bloom
/// section than a builder per block on its cluster, ingest and staging
/// shapes.
pub const OBJECT_STAGING_MAX_BYTES: usize = 4 << 20;

/// The number of distinct triples in `triples`, which it reorders.
///
/// Equal triples have equal `block`s, so they share the bucket the top bits
/// of `block` pick. Two bitmaps of 8 to 16 buckets per triple each find the
/// buckets holding more than one triple, and only the triples in those are
/// sorted and compared: at most about an eighth of them for BLAKE3 output.
/// Triples ground to share a bucket cost at most a sort of all of them.
fn distinct_triples(triples: &mut [Triple]) -> usize {
    let n = triples.len();
    if n < 2 {
        return n;
    }
    let bits = n.saturating_mul(8).next_power_of_two().trailing_zeros();
    let bucket = |t: &Triple| (t.0 >> (64 - bits)) as usize;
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

/// The serialized filter of `triples`, which it reorders: `m_bits` uvarint,
/// `k` u8, `seed` u64 LE, then the bit array. `size` maps the unrounded bit
/// target for the distinct triple count to `m_bits`, which must be a nonzero
/// multiple of 512.
fn encode_filter(seed: u64, triples: &mut [Triple], size: impl FnOnce(u64) -> u64) -> Vec<u8> {
    let n = distinct_triples(triples) as f64;
    let target = (n * BITS_PER_ELEM).ceil() as u64;
    let m_bits = size(target);
    let block_count = m_bits / BLOCK_BITS;
    let bit_bytes = (m_bits / 8) as usize;
    // At most 10 uvarint bytes, `k`, and the 8-byte seed.
    let mut out = Vec::with_capacity(10 + 1 + 8 + bit_bytes);
    put_uvarint(&mut out, m_bits);
    out.push(K);
    out.extend_from_slice(&seed.to_le_bytes());
    let header = out.len();
    out.resize(header + bit_bytes, 0);
    let bits = &mut out[header..];
    for &(block, g1, g2) in triples.iter() {
        let h = KeyHash { block, g1, g2 };
        for bit in probe_bits(&h, K, block_count) {
            set_bit(bits, bit);
        }
    }
    out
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
/// blocked bloom filter for them. A builder builds one filter
/// ([`BloomBuilder::finish`], [`BloomBuilder::finish_exact`]) or the filters
/// of an object's row blocks in turn ([`BloomBuilder::finish_exact_reset`]).
///
/// The staged key is the raw `column_id_le || token` bytes, deduplicated
/// before any BLAKE3 is computed. A CPU profile of ingest attributed 57% of
/// per-row time to `key_hash` before this change (issue #1518) -- a
/// basis-independent figure. `insert` runs far more often than there are
/// distinct keys: 20x-349x over an object (issue #1518), and less over one
/// block, since a token spanning several blocks counts once in the object's
/// distinct total and once in each block's. Staging the raw key first defers
/// `key_hash` to the finish calls, which run it once per key the staged set
/// holds and has not hashed yet.
/// The emitted bytes are unchanged: a finish reconstructs the same
/// `(block, g1, g2)` triple set the old insert-time hashing produced (it even
/// re-deduplicates by triple, so a BLAKE3 collision between two distinct raw
/// keys still collapses to one, matching the old distinct-triple count that
/// sizes the filter).
///
/// `staged` ([`StagedKeys`]) holds every distinct key back to back in one
/// arena, with an open-addressing table of 8-byte slots (32 bits of the
/// key's SipHash and the key's arena offset) over it. A key the table has not
/// seen costs one SipHash, one probe sequence and an append to the arena,
/// with no allocation of its own (issue #3853): the arena grows by half and
/// the table doubles, so allocations grow with the logarithm of the key
/// count. Per distinct key with a token under 255 bytes, staging holds
/// `13 + token.len()` arena bytes (8 of them the key's block stamp and
/// ordinal) plus up to about half that again in growth headroom, and 8-byte
/// slots at a load between 3/8 (just after a doubling) and 3/4 (just before
/// one), roughly 11 to 21 bytes; while the table doubles, the old and new
/// tables are both live, 32 bytes per key at that moment.
///
/// `finish` and `finish_exact` take `self` by value and free the front
/// caches and the table, then hash each key not hashed yet straight from the
/// arena into a `Vec` of 24-byte triples, and free the arena before counting
/// the distinct triples ([`distinct_triples`], whose two bitmaps take 1 to 2
/// bytes per key each). On a builder that has finished no block before, the
/// triples are sized to the key count and the peak is the arena and the
/// triples together. The filter bits are set in place in the returned `Vec`.
///
/// [`BloomBuilder::finish_exact_reset`] keeps the staged set for the next
/// block instead (issue #3853): the arena, the table, and one 24-byte triple
/// per key, hashed by the first finish after the key was staged. Each key
/// carries the block that last staged it, so staging a key of an earlier
/// block again is the same SipHash probe, a stamp write and a 4-byte ordinal
/// pushed on the block's list, with no arena append and no second BLAKE3. A
/// block's filter is built from the triples of the keys staged in that
/// block. Between blocks the set's heap (arena, table and triples, by
/// capacity) is at most [`OBJECT_STAGING_MAX_BYTES`]: a block that ends above
/// that is finished from the set, and the set is then freed, so the next
/// block stages into an empty one. Inside a block the set grows by the
/// block's novel keys at the per-key cost above, plus the triples. The
/// builder also keeps two buffers sized by its largest block so far: the
/// 4-byte ordinals of the keys staged again, and that block's own copy of
/// its 24-byte triples.
///
/// Two fixed-size, direct-mapped front caches sit in front of `staged`
/// (issue #4943): `recent_keys`, 512 slots of recently staged keys, and
/// `recent_values`, 256 slots of recently staged text values (see
/// [`BloomBuilder::insert_text`]). Each slot is a [`RecentSlot`] of 72 bytes
/// (a 4-byte column id, a length byte, a flag byte and 64 key bytes), so the
/// two add exactly `(512 + 256) * 72 = 55,296` bytes per builder, whatever
/// the key count. They are allocated on the first insert and freed when a
/// by-value finish starts, so the per-key peak above is unchanged;
/// `finish_exact_reset` empties every slot and keeps the allocation. The
/// struct itself grows by two `Vec` headers and the six `u64` of
/// [`StagingCounts`], `2 * 24 + 48 = 96` bytes. The staging phase's bound
/// therefore grows by a fixed 55,392 bytes, whatever the key count. A key
/// slot only ever holds a key staged in the current block; a value slot
/// holds a value whose token keys are staged in the current block, flagged
/// with whether its exact bytes are too. A hit compares the full bytes, so a
/// cache can skip only work that would stage nothing new; a miss falls
/// through to `staged`.
///
/// `staged` hashes with std's SipHash `RandomState`: it holds tenant-chosen
/// tokens (owner decision on issue #3228). The hasher does not change which
/// keys are distinct, so it does not change the emitted bytes. The triples
/// are counted with no hasher at all. The front caches are bounded and index
/// with a cheap multiplicative hash; an adversarial key
/// stream can make every lookup miss, which costs the SipHash probe the
/// builder paid before them plus one slot compare and one slot write of at
/// most 64 bytes.
pub struct BloomBuilder {
    seed: u64,
    /// Distinct `(column_id, token)` keys.
    staged: StagedKeys,
    /// Keys known to be staged in the current block, `1 << RECENT_KEY_BITS`
    /// slots once the first key arrives.
    recent_keys: Vec<RecentSlot>,
    /// Text values whose keys are all staged in the current block,
    /// `1 << RECENT_VALUE_BITS` slots once the first value arrives.
    recent_values: Vec<RecentSlot>,
    /// The current block's staging calls.
    counts: StagingCounts,
    /// `key_hash` calls this builder's finishes have made.
    hashed: u64,
    /// The finished block's triples, kept for its capacity.
    block_triples: Vec<Triple>,
    /// [`OBJECT_STAGING_MAX_BYTES`], lowered by tests.
    retain_limit: usize,
}

/// One slot of [`StagedKeys::slots`]: the high 32 bits of a staged key's
/// SipHash, and the key's entry offset in [`StagedKeys::bytes`] plus one, or
/// `at == 0` for an empty slot.
#[derive(Clone, Copy)]
struct Slot {
    tag: u32,
    at: u32,
}

impl Slot {
    const EMPTY: Slot = Slot { tag: 0, at: 0 };
}

/// Token length byte that announces a 4-byte little-endian length after it.
const LONG_LEN: u8 = u8::MAX;

/// The most bytes [`StagedKeys::bytes`] holds, so every entry offset plus one
/// fits a [`Slot`]'s `u32`. Keys past it go to [`StagedKeys::overflow`].
const ARENA_LIMIT: usize = u32::MAX as usize - 1;

/// Bytes of an arena entry ahead of its column id: the block that last
/// staged the key, then the key's ordinal, 4 bytes LE each.
const ENTRY_HEAD: usize = 8;

/// A key staged once `StagedKeys::bytes` could not take it.
struct OverflowKey {
    /// The block that last staged the key.
    block: u32,
    /// The key's triple, once a finish has hashed it.
    triple: Option<Triple>,
}

/// A set of distinct `(column_id, token)` keys: each key's entry back to back
/// in `bytes`, in staging order, and an open-addressing table over them. The
/// set outlives a block ([`StagedKeys::next_block`]); each key records the
/// block that last staged it, and the keys staged in the current block are
/// the ones stamped with `block`.
///
/// Hashed with std's SipHash `RandomState`, not a faster non-SipHash hasher:
/// the keys are tenant-chosen tokens, nothing caps how many distinct keys a
/// block stages, and the owner declined a hasher without HashDoS resistance
/// for this data (issue #3228). Two keys with equal hashes are both staged
/// unless their column ids and token bytes are equal.
#[derive(Default)]
struct StagedKeys {
    hasher: RandomState,
    /// One entry per key: the block that last staged it and its ordinal
    /// among the entries ([`ENTRY_HEAD`]), the column id (4 bytes LE), the
    /// token length (one byte below [`LONG_LEN`], else [`LONG_LEN`] and 4
    /// bytes LE), then the token bytes.
    bytes: Vec<u8>,
    /// Linear probing over a power-of-two slot count, at most 3/4 full.
    slots: Vec<Slot>,
    /// Keys in `slots`.
    keys: usize,
    /// The triple of each entry before `hashed_at`, by ordinal.
    triples: Vec<Triple>,
    /// The offset in `bytes` of the first entry with no triple yet.
    hashed_at: usize,
    /// The block being staged.
    block: u32,
    /// `keys` when the block started: entries from this ordinal on were
    /// first staged in the current block.
    block_first: usize,
    /// Ordinals below `block_first` staged again in the current block.
    block_repeats: Vec<u32>,
    /// Keys staged once `bytes` could not take them, as `column_id_le ||
    /// token`. Empty unless a builder stages about 4 GiB of keys.
    overflow: HashMap<Box<[u8]>, OverflowKey>,
    /// Keys of `overflow` staged in the current block.
    block_overflow: usize,
    /// Heap charged for `overflow`: each key's bytes and its map entry.
    overflow_bytes: usize,
    /// [`ARENA_LIMIT`], lowered by tests to reach `overflow`.
    limit: usize,
    /// Every key gets tag 0, so every key shares one probe sequence and each
    /// slot it passes is told apart by its bytes alone.
    #[cfg(test)]
    collide: bool,
}

/// The 4 bytes at `at` in `bytes`, little-endian.
fn le_u32(bytes: &[u8], at: usize) -> u32 {
    let mut v = [0u8; 4];
    v.copy_from_slice(&bytes[at..at + 4]);
    u32::from_le_bytes(v)
}

/// The entry at `at` in `bytes`: its column id, its token, and the offset
/// just past it.
fn arena_entry(bytes: &[u8], at: usize) -> (u32, &[u8], usize) {
    let key = at + ENTRY_HEAD;
    let (len, start) = if bytes[key + 4] < LONG_LEN {
        (usize::from(bytes[key + 4]), key + 5)
    } else {
        (le_u32(bytes, key + 5) as usize, key + 9)
    };
    (le_u32(bytes, key), &bytes[start..start + len], start + len)
}

impl StagedKeys {
    fn new() -> Self {
        StagedKeys {
            limit: ARENA_LIMIT,
            ..StagedKeys::default()
        }
    }

    /// Stages `(column_id, token)` in the current block unless the block has
    /// it already; true when it did not. One SipHash and one probe sequence
    /// either way, and no allocation beyond the amortized growth of `bytes`,
    /// `slots` and `block_repeats`; a key past the arena limit also takes
    /// the overflow map's lookup and a box.
    fn insert(&mut self, column_id: u32, token: &[u8]) -> bool {
        let mut hasher = self.hasher.build_hasher();
        hasher.write(&column_id.to_le_bytes());
        hasher.write(token);
        let tag = (hasher.finish() >> 32) as u32;
        #[cfg(test)]
        let tag = if self.collide { 0 } else { tag };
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
                let at = slot.at as usize - 1;
                let (c, t, _) = arena_entry(&self.bytes, at);
                if c == column_id && t == token {
                    return self.stage_again(at);
                }
            }
            i = (i + 1) & mask;
        }
        let at = self.bytes.len();
        let short = token.len() < usize::from(LONG_LEN);
        let need = ENTRY_HEAD + if short { 5 } else { 9 } + token.len();
        // `bytes` only grows until the whole set is freed, so a key that
        // does not fit now never will, and a key is in exactly one of
        // `slots` and `overflow`.
        let fits = at.checked_add(need).is_some_and(|end| end <= self.limit);
        let (at_plus_one, ordinal) = match (u32::try_from(at + 1), u32::try_from(self.keys)) {
            (Ok(at_plus_one), Ok(ordinal)) if fits => (at_plus_one, ordinal),
            _ => return self.insert_overflow(column_id, token),
        };
        if self.bytes.capacity() - at < need {
            // Grow by half, not double: the arena is most of the builder's
            // memory, and its headroom counts toward the peak.
            self.bytes
                .reserve_exact(need.max(self.bytes.capacity() / 2).max(256));
        }
        self.bytes.extend_from_slice(&self.block.to_le_bytes());
        self.bytes.extend_from_slice(&ordinal.to_le_bytes());
        self.bytes.extend_from_slice(&column_id.to_le_bytes());
        if short {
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

    /// Stages the entry at `at` in the current block unless it is stamped
    /// with it already; true when it was not. The entry keeps its bytes and
    /// its triple: only its stamp changes, and its ordinal joins the block.
    fn stage_again(&mut self, at: usize) -> bool {
        if le_u32(&self.bytes, at) == self.block {
            return false;
        }
        let block = self.block.to_le_bytes();
        self.bytes[at..at + 4].copy_from_slice(&block);
        self.block_repeats.push(le_u32(&self.bytes, at + 4));
        true
    }

    /// The staging path for a key `bytes` cannot take: a SipHash map of
    /// boxed keys, each with the block that last staged it.
    fn insert_overflow(&mut self, column_id: u32, token: &[u8]) -> bool {
        let mut key = Vec::with_capacity(4 + token.len());
        key.extend_from_slice(&column_id.to_le_bytes());
        key.extend_from_slice(token);
        if let Some(staged) = self.overflow.get_mut(key.as_slice()) {
            if staged.block == self.block {
                return false;
            }
            staged.block = self.block;
        } else {
            self.overflow_bytes += key.len() + std::mem::size_of::<(Box<[u8]>, OverflowKey)>();
            self.overflow.insert(
                key.into_boxed_slice(),
                OverflowKey {
                    block: self.block,
                    triple: None,
                },
            );
        }
        self.block_overflow += 1;
        true
    }

    /// Hashes every entry that has no triple yet, in arena order, and
    /// returns how many it hashed. `extra` is how many more triples the
    /// caller will push when `triples` is still empty.
    fn hash_new(&mut self, seed: u64, extra: usize) -> u64 {
        let new = self.keys - self.triples.len();
        let free = self.triples.capacity() - self.triples.len();
        if self.triples.is_empty() {
            self.triples.reserve_exact(new + extra);
        } else if free < new {
            // By half, as the arena grows.
            self.triples
                .reserve_exact(new.max(self.triples.capacity() / 2));
        }
        let mut at = self.hashed_at;
        while at < self.bytes.len() {
            let (column_id, token, next) = arena_entry(&self.bytes, at);
            let h = key_hash(seed, column_id, token);
            self.triples.push((h.block, h.g1, h.g2));
            at = next;
        }
        self.hashed_at = at;
        new as u64
    }

    /// Appends to `out` the triple of every overflow key staged in the
    /// current block, hashing those with none yet, and returns how many it
    /// hashed.
    fn overflow_triples(&mut self, seed: u64, out: &mut Vec<Triple>) -> u64 {
        if self.block_overflow == 0 {
            return 0;
        }
        let mut hashed = 0;
        for (key, staged) in &mut self.overflow {
            if staged.block != self.block {
                continue;
            }
            let triple = match staged.triple {
                Some(triple) => triple,
                None => {
                    let h = key_hash(seed, le_u32(key, 0), &key[4..]);
                    hashed += 1;
                    *staged.triple.insert((h.block, h.g1, h.g2))
                }
            };
            out.push(triple);
        }
        hashed
    }

    /// Replaces `out` with the triples of the arena keys staged in the
    /// current block: those staged again, then those first staged in it.
    /// Every entry must have its triple ([`StagedKeys::hash_new`]).
    fn block_triples(&self, out: &mut Vec<Triple>) {
        out.clear();
        let first = &self.triples[self.block_first..];
        out.reserve(self.block_repeats.len() + first.len() + self.block_overflow);
        out.extend(
            self.block_repeats
                .iter()
                .map(|&ordinal| self.triples[ordinal as usize]),
        );
        out.extend_from_slice(first);
    }

    /// The set's heap, by capacity: the arena, the slot table, the triples
    /// and the overflow keys.
    fn retained_bytes(&self) -> usize {
        self.bytes.capacity()
            + self.slots.len() * std::mem::size_of::<Slot>()
            + self.triples.capacity() * std::mem::size_of::<Triple>()
            + self.overflow_bytes
    }

    /// Starts the next block with nothing staged in it. The keys and their
    /// triples stay, unless they hold more than `retain_limit` bytes or the
    /// block counter is spent: then the set is freed and starts empty.
    fn next_block(&mut self, retain_limit: usize) {
        self.block_repeats.clear();
        self.block_overflow = 0;
        if self.block == u32::MAX || self.retained_bytes() > retain_limit {
            self.bytes = Vec::new();
            self.slots = Vec::new();
            self.keys = 0;
            self.triples = Vec::new();
            self.hashed_at = 0;
            self.overflow = HashMap::new();
            self.overflow_bytes = 0;
            self.block = 0;
        } else {
            self.block += 1;
        }
        self.block_first = self.keys;
    }

    /// Doubles the slot table (16 slots at first), placing each key by its
    /// stored tag: no key is hashed again.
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

impl BloomBuilder {
    /// A builder whose staged set reaches its overflow set past `limit` arena
    /// bytes, and gives every key the same tag when `collide`.
    #[cfg(test)]
    fn with_staging(seed: u64, limit: usize, collide: bool) -> Self {
        let mut b = BloomBuilder::new(seed);
        b.staged.limit = limit;
        b.staged.collide = collide;
        b
    }

    pub fn new(seed: u64) -> Self {
        BloomBuilder {
            seed,
            staged: StagedKeys::new(),
            recent_keys: Vec::new(),
            recent_values: Vec::new(),
            counts: StagingCounts::default(),
            hashed: 0,
            block_triples: Vec::new(),
            retain_limit: OBJECT_STAGING_MAX_BYTES,
        }
    }

    /// What this builder's staging calls have done since it was made or last
    /// reset ([`BloomBuilder::finish_exact_reset`]).
    #[doc(hidden)]
    pub fn staging_counts(&self) -> StagingCounts {
        self.counts
    }

    /// BLAKE3 key hashes this builder's finishes have computed since it was
    /// made, over every block it finished. A key staged in several blocks is
    /// hashed once while the builder keeps its staged set between them.
    pub fn keys_hashed(&self) -> u64 {
        self.hashed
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

    /// Stages `column_id_le || token` in the current block unless the block
    /// has it already.
    fn stage(&mut self, column_id: u32, token: &[u8]) {
        self.counts.probes += 1;
        if self.staged.insert(column_id, token) {
            self.counts.staged += 1;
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

    /// [`BloomBuilder::finish_exact`] for the current block, leaving the
    /// builder ready for the object's next block: the returned bytes are the
    /// ones a new builder given this block's staging calls would finish to.
    ///
    /// The next block starts with nothing staged, empty front caches and
    /// zero [`StagingCounts`]. The staged set keeps its keys and their
    /// triples, so a key the next block stages again is not appended or
    /// hashed again, unless the set holds more than
    /// [`OBJECT_STAGING_MAX_BYTES`] when this block ends: then it is freed.
    pub fn finish_exact_reset(&mut self) -> Vec<u8> {
        self.finish_sized_reset(|target| target.max(BLOCK_BITS).div_ceil(BLOCK_BITS) * BLOCK_BITS)
    }

    /// The shared body of the two by-value `finish` forms; `size` maps the
    /// unrounded bit target to `m_bits`, which must be a nonzero multiple of
    /// 512.
    fn finish_sized(mut self, size: impl FnOnce(u64) -> u64) -> Vec<u8> {
        self.recent_keys = Vec::new();
        self.recent_values = Vec::new();
        let seed = self.seed;
        let staged = &mut self.staged;
        staged.slots = Vec::new();
        // Hash each distinct raw key once, then dedup by triple exactly as the
        // old insert-time path did (idempotent for bit-setting, but the
        // distinct-triple count is what sizes the filter).
        staged.hash_new(seed, staged.block_overflow);
        let mut triples = if staged.block_first == 0 {
            // Every arena key was first staged in this block.
            std::mem::take(&mut staged.triples)
        } else {
            let mut block = Vec::new();
            staged.block_triples(&mut block);
            staged.triples = Vec::new();
            block
        };
        staged.bytes = Vec::new();
        staged.overflow_triples(seed, &mut triples);
        encode_filter(seed, &mut triples, size)
    }

    /// The body of [`BloomBuilder::finish_exact_reset`], for any sizing.
    fn finish_sized_reset(&mut self, size: impl FnOnce(u64) -> u64) -> Vec<u8> {
        self.hashed += self.staged.hash_new(self.seed, 0);
        let mut triples = std::mem::take(&mut self.block_triples);
        self.staged.block_triples(&mut triples);
        self.hashed += self.staged.overflow_triples(self.seed, &mut triples);
        let out = encode_filter(self.seed, &mut triples, size);
        triples.clear();
        self.block_triples = triples;
        // A slot says its key is staged in the block that just ended.
        for slot in self
            .recent_keys
            .iter_mut()
            .chain(self.recent_values.iter_mut())
        {
            slot.len = EMPTY_SLOT;
        }
        self.counts = StagingCounts::default();
        self.staged.next_block(self.retain_limit);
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
    fn staged_uses_siphash(_: &RandomState) {}

    #[test]
    fn staged_set_hasher_is_pinned_to_siphash() {
        let builder = BloomBuilder::new(0);
        staged_uses_siphash(&builder.staged.hasher);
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

    /// Four blocks of one object, each staging the same 100 keys and 10 of
    /// its own, every key three times: 140 distinct keys in the object, 110
    /// in a block, 440 summed over the blocks.
    fn object_blocks() -> Vec<Vec<Vec<u8>>> {
        (0..4u32)
            .map(|block| {
                let shared = (0..100u32).map(|i| format!("shared-{i}").into_bytes());
                let own = (0..10u32).map(|i| format!("block-{block}-{i}").into_bytes());
                let keys: Vec<Vec<u8>> = shared.chain(own).collect();
                keys.iter().cycle().take(3 * keys.len()).cloned().collect()
            })
            .collect()
    }

    /// One builder over an object's blocks hashes each distinct key of the
    /// object once, 140 times, where a builder per block hashes each block's
    /// distinct keys, 440 times; both finish every block to the same bytes.
    #[test]
    fn one_builder_hashes_each_key_of_an_object_once() {
        let blocks = object_blocks();

        hash_calls::reset();
        let per_block: Vec<Vec<u8>> = blocks
            .iter()
            .map(|keys| {
                let mut b = BloomBuilder::new(9);
                for key in keys {
                    b.insert(5, key);
                }
                assert_eq!(b.staging_counts().staged, 110);
                b.finish_exact()
            })
            .collect();
        assert_eq!(hash_calls::count(), 440, "a builder per block");

        hash_calls::reset();
        let mut reused = BloomBuilder::new(9);
        for (block, keys) in blocks.iter().enumerate() {
            let before = hash_calls::count();
            for key in keys {
                reused.insert(5, key);
            }
            assert_eq!(hash_calls::count(), before, "insert must not hash");
            assert_eq!(
                reused.staging_counts().staged,
                110,
                "block {block} stages its own distinct keys"
            );
            assert_eq!(
                reused.finish_exact_reset(),
                per_block[block],
                "block {block}"
            );
            assert_eq!(
                hash_calls::count(),
                100 + 10 * (block as u64 + 1),
                "block {block} hashes only the keys new to the object"
            );
            assert_eq!(reused.keys_hashed(), hash_calls::count());
        }
        assert_eq!(hash_calls::count(), 140, "one builder for the object");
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
    use std::collections::HashSet;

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
    use std::collections::HashSet;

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

    /// A key and a text value staged in one block are staged again in the
    /// next: a front-cache slot filled by an earlier block answers nothing.
    /// Per block, `alpha` twice is 2 keys, 1 of them cached and 1 staged, and
    /// the value twice is 1 text tokenized into 5 keys (4 words and its exact
    /// bytes) and 1 skipped. The object holds 6 distinct keys, hashed once.
    #[test]
    fn the_front_caches_start_each_block_empty() {
        let value = "GET /api/v1/orders";
        let mut builder = BloomBuilder::new(23);
        for block in 0..3 {
            for _ in 0..2 {
                builder.insert(1, b"alpha");
                builder.insert_text_str(2, value, EXACT_MAX);
            }
            assert_eq!(
                builder.staging_counts(),
                StagingCounts {
                    texts: 2,
                    texts_skipped: 1,
                    keys: 7,
                    keys_cached: 1,
                    probes: 6,
                    staged: 6,
                },
                "block {block}"
            );
            let entry = builder.finish_exact_reset();
            assert_eq!(builder.staging_counts(), StagingCounts::default());
            assert_eq!(
                (builder.recent_keys.len(), builder.recent_values.len()),
                (512, 256),
                "the caches keep their slots"
            );
            let view = BloomView::parse_exact(&entry).expect("parse_exact");
            assert!(view.may_contain(1, b"alpha"), "block {block}");
            assert!(view.may_contain(2, value.as_bytes()), "block {block}");
            for token in crate::tokenizer::tokens(value) {
                assert!(view.may_contain(2, &token), "block {block}");
            }
            let ops = [
                Op::Key {
                    column_id: 1,
                    token: b"alpha".to_vec(),
                },
                text(2, value.as_bytes()),
            ];
            let (_, (_, oracle)) = finish_both(23, &ops);
            assert_eq!(entry, oracle, "block {block}");
        }
        assert_eq!(builder.keys_hashed(), 6);
    }

    /// What an object's blocks did through reused builders and through a new
    /// builder and a new oracle per block.
    struct Object {
        /// Per block, the reused builders' bytes in both forms.
        reused: Vec<Finished>,
        /// Per block, a new oracle's bytes in both forms.
        oracle: Vec<Finished>,
        /// The last block finished by value on a builder that finished the
        /// earlier blocks with a reset, and the oracle's bytes for it.
        last_by_value: (Vec<u8>, Vec<u8>),
        /// Per block, the reused builder's counts and a new builder's.
        counts: Vec<(StagingCounts, StagingCounts)>,
        /// `key_hash` calls in the reused exact-form builder's finishes, and
        /// the builder's own count of them.
        reused_hashes: (u64, u64),
        /// `key_hash` calls in the finishes of a new builder per block.
        per_block_hashes: u64,
        /// Distinct keys of the object, and of each block summed.
        distinct: (u64, u64),
    }

    fn finish_object(seed: u64, blocks: &[Vec<Op>]) -> Object {
        let mut a = BloomBuilder::new(seed);
        let mut b = BloomBuilder::new(seed);
        let mut by_value = BloomBuilder::new(seed);
        let mut object: HashSet<Box<[u8]>> = HashSet::new();
        let mut out = Object {
            reused: Vec::new(),
            oracle: Vec::new(),
            last_by_value: (Vec::new(), Vec::new()),
            counts: Vec::new(),
            reused_hashes: (0, 0),
            per_block_hashes: 0,
            distinct: (0, 0),
        };
        for (i, ops) in blocks.iter().enumerate() {
            let mut o1 = OracleBuilder::new(seed);
            let mut o2 = OracleBuilder::new(seed);
            apply_oracle(&mut o1, ops);
            apply_oracle(&mut o2, ops);
            out.distinct.1 += o2.staged.len() as u64;
            object.extend(o2.staged.iter().cloned());
            let oracle = (o1.finish_sized(pow2), o2.finish_sized(exact));

            let mut fresh = BloomBuilder::new(seed);
            apply_new(&mut fresh, ops);
            apply_new(&mut a, ops);
            apply_new(&mut b, ops);
            out.counts
                .push((b.staging_counts(), fresh.staging_counts()));
            let before = hash_calls::count();
            let _ = fresh.finish_exact();
            out.per_block_hashes += hash_calls::count() - before;
            let pow2_bytes = a.finish_sized_reset(pow2);
            let before = hash_calls::count();
            let exact_bytes = b.finish_exact_reset();
            out.reused_hashes.0 += hash_calls::count() - before;
            out.reused.push((pow2_bytes, exact_bytes));

            apply_new(&mut by_value, ops);
            if i + 1 < blocks.len() {
                let _ = by_value.finish_exact_reset();
            } else {
                out.last_by_value.1.clone_from(&oracle.1);
            }
            out.oracle.push(oracle);
        }
        out.reused_hashes.1 = b.keys_hashed();
        out.distinct.0 = object.len() as u64;
        out.last_by_value.0 = by_value.finish_exact();
        out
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

        // An object of 1 to 8 blocks drawn from one pool, so blocks share
        // keys and values: a builder reused over the blocks finishes each
        // block, in both forms, to the bytes of a new oracle given that block
        // alone, with the staging counts of a new builder given that block
        // alone, and a by-value finish after resets does the same. Its
        // finishes hash each distinct key of the object once, where a new
        // builder per block hashes each block's distinct keys.
        #[test]
        fn a_reused_builder_matches_a_new_oracle_per_block(
            pool in proptest::collection::vec(op_strategy(), 1..60usize),
            blocks in proptest::collection::vec(
                proptest::collection::vec(any::<usize>(), 0..200usize),
                1..8usize,
            ),
            seed in any::<u64>(),
        ) {
            let blocks: Vec<Vec<Op>> = blocks
                .iter()
                .map(|picks| picks.iter().map(|&i| pool[i % pool.len()].clone()).collect())
                .collect();
            let object = finish_object(seed, &blocks);
            prop_assert_eq!(&object.reused, &object.oracle);
            prop_assert_eq!(&object.last_by_value.0, &object.last_by_value.1);
            for (reused, fresh) in &object.counts {
                prop_assert_eq!(reused, fresh);
            }
            let (object_keys, block_keys) = object.distinct;
            prop_assert_eq!(object.reused_hashes, (object_keys, object_keys));
            prop_assert_eq!(object.per_block_hashes, block_keys);
            prop_assert!(object_keys <= block_keys);
        }
    }
}

/// The arena-staged set (issue #3853) against the builder as it was before
/// it: a private copy that probes a SipHash `HashSet<Box<[u8]>>` with
/// `contains` then `insert` and sizes the filter from a second `HashSet` of
/// triples. Every input must finish to the copy's bytes in both forms, with
/// the same staging counts.
#[cfg(test)]
#[allow(clippy::expect_used)]
mod staged_keys_tests {
    use std::collections::HashSet;

    use super::*;
    use proptest::prelude::*;

    /// The writer's exact-value cap (`EXACT_BLOOM_MAX` in ravel-logseg).
    const EXACT_MAX: usize = 64;

    /// The builder at the commit before issue #3853, front caches included.
    struct CurrentBuilder {
        seed: u64,
        staged: HashSet<Box<[u8]>>,
        scratch: Vec<u8>,
        recent_keys: Vec<RecentSlot>,
        recent_values: Vec<RecentSlot>,
        counts: StagingCounts,
    }

    impl CurrentBuilder {
        fn new(seed: u64) -> Self {
            CurrentBuilder {
                seed,
                staged: HashSet::default(),
                scratch: Vec::new(),
                recent_keys: Vec::new(),
                recent_values: Vec::new(),
                counts: StagingCounts::default(),
            }
        }

        fn insert(&mut self, column_id: u32, token: &[u8]) {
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

        fn insert_text(&mut self, column_id: u32, value: &[u8], exact_max: usize) {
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

        fn finish_sized(mut self, size: impl FnOnce(u64) -> u64) -> Vec<u8> {
            let mut triples: HashSet<(u64, u64, u64)> = HashSet::with_capacity(self.staged.len());
            for key in self.staged.drain() {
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

    fn pow2(target: u64) -> u64 {
        target.max(BLOCK_BITS).next_power_of_two()
    }

    fn exact(target: u64) -> u64 {
        target.max(BLOCK_BITS).div_ceil(BLOCK_BITS) * BLOCK_BITS
    }

    /// One staging call.
    #[derive(Clone, Debug)]
    enum Op {
        Key(u32, Vec<u8>),
        Text(u32, Vec<u8>),
    }

    /// `finish` and `finish_exact` bytes, in that order.
    type Finished = (Vec<u8>, Vec<u8>);

    /// The arena builder in the given staging mode and the current builder
    /// over `ops`: both finish forms of each, and the arena builder's counts
    /// against the current one's.
    fn run(
        seed: u64,
        limit: usize,
        collide: bool,
        ops: &[Op],
    ) -> (Finished, Finished, (StagingCounts, StagingCounts)) {
        let mut a = BloomBuilder::with_staging(seed, limit, collide);
        let mut b = BloomBuilder::with_staging(seed, limit, collide);
        let mut c = CurrentBuilder::new(seed);
        let mut d = CurrentBuilder::new(seed);
        for op in ops {
            match op {
                Op::Key(col, tok) => {
                    a.insert(*col, tok);
                    b.insert(*col, tok);
                    c.insert(*col, tok);
                    d.insert(*col, tok);
                }
                Op::Text(col, v) => {
                    a.insert_text(*col, v, EXACT_MAX);
                    b.insert_text(*col, v, EXACT_MAX);
                    c.insert_text(*col, v, EXACT_MAX);
                    d.insert_text(*col, v, EXACT_MAX);
                }
            }
        }
        let counts = (a.staging_counts(), c.counts);
        (
            (a.finish(), b.finish_exact()),
            (c.finish_sized(pow2), d.finish_sized(exact)),
            counts,
        )
    }

    fn token_strategy() -> impl Strategy<Value = Vec<u8>> {
        prop_oneof![
            // Empty tokens and a tiny vocabulary: heavy duplication.
            proptest::sample::select(vec!["", "a", "GET", "timeout", "ab cd"])
                .prop_map(|s| s.as_bytes().to_vec()),
            // Up to the recent-cache bound.
            proptest::collection::vec(any::<u8>(), 0..=64usize),
            // Past it, past the one-byte arena length (255) too.
            proptest::collection::vec(any::<u8>(), 65..600usize),
        ]
    }

    /// A pool of tokens, each under one or two column ids, so the same token
    /// is staged under two columns.
    fn pool_strategy() -> impl Strategy<Value = Vec<Op>> {
        proptest::collection::vec(
            (token_strategy(), 0u32..4, any::<bool>(), any::<bool>()),
            1..80usize,
        )
        .prop_map(|entries| {
            let mut ops = Vec::new();
            for (tok, col, both, text) in entries {
                for c in [col, col + 1].into_iter().take(1 + usize::from(both)) {
                    ops.push(if text {
                        Op::Text(c, tok.clone())
                    } else {
                        Op::Key(c, tok.clone())
                    });
                }
            }
            ops
        })
    }

    proptest! {
        // Byte-equal to the current builder in both finish forms, with equal
        // staging counts, over random insert sequences with duplicates, keys
        // longer than the recent-cache bound and than a one-byte arena length,
        // one token under two column ids, and empty tokens. `collide` gives
        // every key the same tag, so equal tags must still stage distinct
        // keys; a small `limit` sends some keys to the overflow set.
        #[test]
        fn arena_staging_matches_the_current_builder(
            pool in pool_strategy(),
            picks in proptest::collection::vec(any::<usize>(), 0..600usize),
            seed in any::<u64>(),
            collide in any::<bool>(),
            limit in prop_oneof![
                3 => Just(ARENA_LIMIT),
                1 => 0usize..2_000,
            ],
        ) {
            let ops: Vec<Op> = picks.iter().map(|&i| pool[i % pool.len()].clone()).collect();
            let (mine, current, (mine_counts, current_counts)) = run(seed, limit, collide, &ops);
            prop_assert_eq!(mine.0, current.0);
            prop_assert_eq!(mine.1, current.1);
            prop_assert_eq!(mine_counts, current_counts);
        }
    }

    /// What an object's blocks did through reused arena builders and through
    /// a new current builder per block.
    struct Blocks {
        /// Per block: the reused builders' bytes in both forms, a new
        /// current builder's, and the two builders' counts.
        per_block: Vec<(Finished, Finished, (StagingCounts, StagingCounts))>,
        /// The reused exact-form builder's `keys_hashed`.
        keys_hashed: u64,
        /// Distinct keys of the object, and of each block summed.
        distinct: (u64, u64),
    }

    /// `blocks` through two builders reused over them, in the given staging
    /// mode and with the given retain limit, and through new current
    /// builders for every block.
    fn run_blocks(
        seed: u64,
        limit: usize,
        collide: bool,
        retain: usize,
        blocks: &[Vec<Op>],
    ) -> Blocks {
        let mut a = BloomBuilder::with_staging(seed, limit, collide);
        let mut b = BloomBuilder::with_staging(seed, limit, collide);
        a.retain_limit = retain;
        b.retain_limit = retain;
        let mut object: HashSet<Box<[u8]>> = HashSet::new();
        let mut out = Blocks {
            per_block: Vec::new(),
            keys_hashed: 0,
            distinct: (0, 0),
        };
        for ops in blocks {
            let mut c = CurrentBuilder::new(seed);
            let mut d = CurrentBuilder::new(seed);
            for op in ops {
                match op {
                    Op::Key(col, tok) => {
                        a.insert(*col, tok);
                        b.insert(*col, tok);
                        c.insert(*col, tok);
                        d.insert(*col, tok);
                    }
                    Op::Text(col, v) => {
                        a.insert_text(*col, v, EXACT_MAX);
                        b.insert_text(*col, v, EXACT_MAX);
                        c.insert_text(*col, v, EXACT_MAX);
                        d.insert_text(*col, v, EXACT_MAX);
                    }
                }
            }
            out.distinct.1 += d.staged.len() as u64;
            object.extend(d.staged.iter().cloned());
            let counts = (b.staging_counts(), d.counts);
            out.per_block.push((
                (a.finish_sized_reset(pow2), b.finish_exact_reset()),
                (c.finish_sized(pow2), d.finish_sized(exact)),
                counts,
            ));
        }
        out.keys_hashed = b.keys_hashed();
        out.distinct.0 = object.len() as u64;
        out
    }

    proptest! {
        // An object of 1 to 8 blocks drawn from one pool: builders reused
        // over the blocks finish each block to a new current builder's bytes
        // in both forms, with its staging counts, in every staging mode:
        // equal tags, keys in the overflow map, and a retain limit low enough
        // that the set is freed between some blocks. While the set is kept
        // (the default limit), the finishes hash each distinct key of the
        // object once; a freed set hashes a key again, at most once a block.
        #[test]
        fn a_reused_arena_matches_a_new_current_builder_per_block(
            pool in pool_strategy(),
            blocks in proptest::collection::vec(
                proptest::collection::vec(any::<usize>(), 0..200usize),
                1..8usize,
            ),
            seed in any::<u64>(),
            collide in any::<bool>(),
            limit in prop_oneof![
                3 => Just(ARENA_LIMIT),
                1 => 0usize..2_000,
            ],
            retain in prop_oneof![
                2 => Just(OBJECT_STAGING_MAX_BYTES),
                1 => 0usize..20_000,
            ],
        ) {
            let blocks: Vec<Vec<Op>> = blocks
                .iter()
                .map(|picks| picks.iter().map(|&i| pool[i % pool.len()].clone()).collect())
                .collect();
            let out = run_blocks(seed, limit, collide, retain, &blocks);
            for (mine, current, (mine_counts, current_counts)) in &out.per_block {
                prop_assert_eq!(mine, current);
                prop_assert_eq!(mine_counts, current_counts);
            }
            let (object_keys, block_keys) = out.distinct;
            if retain == OBJECT_STAGING_MAX_BYTES {
                prop_assert_eq!(out.keys_hashed, object_keys);
            } else {
                prop_assert!(
                    object_keys <= out.keys_hashed && out.keys_hashed <= block_keys,
                    "{} hashed, {} in the object, {} over its blocks",
                    out.keys_hashed, object_keys, block_keys
                );
            }
        }
    }

    /// A key of an earlier block is staged again by its stamp alone: the
    /// arena, the key count and the triples do not grow, and its ordinal
    /// joins the block's list once.
    #[test]
    fn a_key_of_an_earlier_block_is_stamped_not_appended() {
        let triple = |column_id: u32, token: &[u8]| {
            let h = key_hash(7, column_id, token);
            (h.block, h.g1, h.g2)
        };
        let mut staged = StagedKeys::new();
        assert!(staged.insert(1, b"alpha"));
        assert!(staged.insert(1, b"omega"));
        assert_eq!(staged.hash_new(7, 0), 2);
        staged.next_block(usize::MAX);
        assert_eq!((staged.bytes.len(), staged.keys), (2 * (13 + 5), 2));

        assert!(staged.insert(1, b"omega"), "new to the block");
        assert!(!staged.insert(1, b"omega"), "already in the block");
        assert_eq!((staged.bytes.len(), staged.keys), (2 * (13 + 5), 2));
        assert!(staged.insert(2, b"omega"), "new to the object");
        assert!(!staged.insert(2, b"omega"));
        assert_eq!(staged.block_repeats, vec![1], "omega's ordinal, once");
        assert_eq!((staged.bytes.len(), staged.keys), (3 * (13 + 5), 3));

        assert_eq!(staged.hash_new(7, 0), 1, "only the new key is hashed");
        assert_eq!(
            staged.triples,
            vec![
                triple(1, b"alpha"),
                triple(1, b"omega"),
                triple(2, b"omega")
            ]
        );
        let mut block = Vec::new();
        staged.block_triples(&mut block);
        assert_eq!(block, vec![triple(1, b"omega"), triple(2, b"omega")]);
    }

    /// Stages `(0, key-NNNN)` for each `NNNN` of `keys`: 8-byte tokens.
    fn stage_numbered(b: &mut BloomBuilder, keys: std::ops::Range<u32>) {
        for i in keys {
            b.insert(0, format!("key-{i:04}").as_bytes());
        }
    }

    /// The staged set outlives a block while it holds at most the retain
    /// limit by capacity, and the block that ends above the limit frees it:
    /// the next block's keys are then appended and hashed again. The filters
    /// are the same either way.
    #[test]
    fn the_staged_set_is_freed_above_the_retain_limit() {
        assert_eq!(OBJECT_STAGING_MAX_BYTES, 4 * 1024 * 1024);
        let mut probe = BloomBuilder::new(3);
        assert_eq!(probe.retain_limit, OBJECT_STAGING_MAX_BYTES);
        stage_numbered(&mut probe, 0..1_000);
        let _ = probe.finish_exact_reset();
        assert_eq!(probe.staged.keys, 1_000, "kept under the default limit");
        // 1,000 keys: the arena, 2,048 slots and 1,000 triples.
        let held = probe.staged.retained_bytes();
        assert_eq!(held, probe.staged.bytes.capacity() + 2_048 * 8 + 1_000 * 24);
        assert_eq!(probe.staged.bytes.len(), 1_000 * (13 + 8));

        for (limit, kept) in [(held, true), (held - 1, false)] {
            let mut b = BloomBuilder::new(3);
            b.retain_limit = limit;
            stage_numbered(&mut b, 0..1_000);
            let first = b.finish_exact_reset();
            assert_eq!(b.keys_hashed(), 1_000);
            assert_eq!(
                (b.staged.keys, b.staged.retained_bytes()),
                if kept { (1_000, held) } else { (0, 0) },
                "limit {limit} of {held}"
            );
            stage_numbered(&mut b, 0..1_000);
            assert_eq!(b.staging_counts().staged, 1_000);
            assert_eq!(b.finish_exact_reset(), first, "same keys, same filter");
            assert_eq!(b.keys_hashed(), if kept { 1_000 } else { 2_000 });
        }
    }

    /// The block after the last stamp value frees the set instead of
    /// stamping a key with a block number an older key may still carry.
    #[test]
    fn a_spent_block_counter_frees_the_set() {
        let mut b = BloomBuilder::new(3);
        b.staged.block = u32::MAX - 1;
        b.insert(0, b"alpha");
        let first = b.finish_exact_reset();
        assert_eq!((b.staged.block, b.staged.keys), (u32::MAX, 1));
        b.insert(0, b"alpha");
        assert_eq!(b.finish_exact_reset(), first);
        assert_eq!(
            (b.staged.block, b.staged.keys, b.keys_hashed()),
            (0, 0, 1),
            "the key was hashed once while the set was kept"
        );
        b.insert(0, b"alpha");
        assert_eq!(b.staging_counts().staged, 1);
        assert_eq!(b.finish_exact_reset(), first);
        assert_eq!(b.keys_hashed(), 2);
    }

    /// The struct doc's per-key arithmetic on a builder kept over 40 blocks
    /// of new keys: `13 + token.len()` arena bytes and one triple per key,
    /// the triples' capacity at most half again their length.
    #[test]
    fn a_kept_set_holds_one_entry_and_one_triple_per_key() {
        let mut b = BloomBuilder::new(3);
        let mut next = 0u32;
        for block in 0..40u32 {
            let add = 1 + (block * 37) % 300;
            stage_numbered(&mut b, next..next + add);
            next += add;
            let _ = b.finish_exact_reset();
            let keys = next as usize;
            let (len, capacity) = (b.staged.triples.len(), b.staged.triples.capacity());
            assert_eq!((b.staged.keys, len), (keys, keys), "block {block}");
            assert_eq!(b.staged.bytes.len(), keys * (13 + 8), "block {block}");
            assert!(
                capacity * 2 <= len * 3,
                "block {block}: {capacity} triples reserved for {len}"
            );
        }
        assert_eq!(b.keys_hashed(), u64::from(next));
    }

    /// Keys in the overflow map keep their block stamp and their triple over
    /// blocks too: with every key there, three blocks of the same 50 keys
    /// hash 50 keys and finish to an arena builder's bytes.
    #[test]
    fn overflow_keys_are_hashed_once_over_an_objects_blocks() {
        let keys: Vec<(u32, Vec<u8>)> = (0..50u32)
            .map(|i| (i % 3, format!("token-{i}").into_bytes()))
            .collect();
        let mut want = BloomBuilder::new(9);
        for (c, t) in &keys {
            want.insert(*c, t);
        }
        let want = want.finish_exact();
        let mut b = BloomBuilder::with_staging(9, 0, false);
        for block in 0..3 {
            for (c, t) in keys.iter().chain(&keys) {
                b.insert(*c, t);
            }
            assert_eq!(b.staging_counts().staged, 50, "block {block}");
            assert_eq!(b.finish_exact_reset(), want, "block {block}");
            assert_eq!(b.keys_hashed(), 50, "block {block}");
        }
        assert!(b.staged.bytes.is_empty());
        assert_eq!(b.staged.overflow.len(), 50);
    }

    /// Two different keys with the same tag are both staged: with every tag
    /// equal, each distinct key is novel once and every repeat is not.
    #[test]
    fn equal_tags_stage_distinct_keys() {
        let ops: Vec<Op> = [(1, &b"alpha"[..]), (1, b"omega"), (2, b"alpha"), (1, b"")]
            .iter()
            .cycle()
            .take(12)
            .map(|(c, t)| Op::Key(*c, t.to_vec()))
            .collect();
        let (mine, current, (mine_counts, _)) = run(5, ARENA_LIMIT, true, &ops);
        assert_eq!(mine, current);
        assert_eq!((mine_counts.keys, mine_counts.staged), (12, 4));
    }

    /// Past the arena limit, keys go to the overflow set and still count
    /// once each.
    #[test]
    fn keys_past_the_arena_limit_stage_in_the_overflow_set() {
        let ops: Vec<Op> = (0..300u32)
            .map(|i| Op::Key(i % 100 % 3, format!("token-{}", i % 100).into_bytes()))
            .collect();
        for limit in [0, 40, 400] {
            let mut b = BloomBuilder::with_staging(9, limit, false);
            for op in &ops {
                if let Op::Key(c, t) = op {
                    b.insert(*c, t);
                }
            }
            assert_eq!(b.staging_counts().staged, 100, "limit {limit}");
            assert!(!b.staged.overflow.is_empty(), "limit {limit}");
            assert!(b.staged.bytes.len() <= limit, "limit {limit}");
            let (mine, current, _) = run(9, limit, false, &ops);
            assert_eq!(mine, current, "limit {limit}");
        }
    }

    /// An arena entry reads back as written on both sides of the one-byte
    /// length, behind its 8-byte stamp and ordinal: 13 bytes ahead of a
    /// token under 255 bytes, 17 ahead of a longer one.
    #[test]
    fn arena_entries_round_trip_short_and_long_tokens() {
        let mut staged = StagedKeys::new();
        let tokens: Vec<Vec<u8>> = [0usize, 1, 254, 255, 256, 1_000]
            .iter()
            .map(|&n| (0..n).map(|i| i as u8).collect())
            .collect();
        for (i, t) in tokens.iter().enumerate() {
            assert!(staged.insert(i as u32, t));
            assert!(!staged.insert(i as u32, t));
        }
        let mut at = 0;
        for (i, t) in tokens.iter().enumerate() {
            assert_eq!(le_u32(&staged.bytes, at), 0, "staged in block 0");
            assert_eq!(le_u32(&staged.bytes, at + 4), i as u32, "its ordinal");
            let (col, tok, next) = arena_entry(&staged.bytes, at);
            assert_eq!((col, tok), (i as u32, t.as_slice()));
            let head = if t.len() < 255 { 13 } else { 17 };
            assert_eq!(next - at, head + t.len());
            at = next;
        }
        assert_eq!(at, staged.bytes.len());
    }

    /// The struct doc's slot width.
    #[test]
    fn a_slot_is_eight_bytes() {
        assert_eq!(std::mem::size_of::<Slot>(), 8);
    }

    /// The slot table stays at most 3/4 full and at least 3/8 full once
    /// grown, and doubles.
    #[test]
    fn the_slot_table_load_stays_between_three_eighths_and_three_quarters() {
        let mut staged = StagedKeys::new();
        for i in 0..5_000u32 {
            staged.insert(0, &i.to_le_bytes());
            let (keys, slots) = (staged.keys, staged.slots.len());
            assert!(slots.is_power_of_two());
            assert!(keys * 4 <= slots * 3, "{keys} keys in {slots} slots");
            if slots > 16 {
                assert!(keys * 8 >= slots * 3, "{keys} keys in {slots} slots");
            }
        }
    }

    proptest! {
        // The bucket pre-filter counts exactly what a full sort and dedup
        // counts. Values are drawn from small ranges so equal triples, and
        // equal blocks with different offsets, are common.
        #[test]
        fn distinct_triples_matches_sort_and_dedup(
            triples in proptest::collection::vec(
                (
                    prop_oneof![0u64..4, any::<u64>(), Just(u64::MAX)],
                    0u64..3,
                    0u64..2,
                ),
                0..400usize,
            ),
        ) {
            let mut want = triples.clone();
            want.sort_unstable();
            want.dedup();
            let mut got = triples.clone();
            prop_assert_eq!(distinct_triples(&mut got), want.len());
            got.sort_unstable();
            let mut sorted = triples;
            sorted.sort_unstable();
            prop_assert_eq!(got, sorted, "only reordered");
        }
    }
}
