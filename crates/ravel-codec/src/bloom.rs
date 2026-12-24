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
use std::sync::Arc;

use crate::error::CodecError;
use crate::tokenizer::for_each_token;
use crate::varint::{get_uvarint, put_uvarint};

/// Hash count per probe, sized for a ~1% false-positive rate.
const K: u8 = 7;
/// Block size in bits; a probe stays inside one block.
const BLOCK_BITS: u64 = 512;
/// Bits per element for p = 0.01: `-ln(0.01) / (ln 2)^2`.
const BITS_PER_ELEM: f64 = 9.585;

/// Longest token, and longest text value, the front caches answer for, and
/// the longest token [`key_hash`] hashes in one call: the format's 64-byte
/// token and exact-value cap (docs/log-segment-format.md "BLOOM"). Longer
/// input bypasses the caches.
const RECENT_MAX: usize = 64;
/// log2 of the key front cache's slot count: 16,384 slots of 8 bytes,
/// 131,072 bytes.
const RECENT_KEY_BITS: u32 = 14;
/// The low bits of a key front-cache slot: the cached key's position in
/// [`StagedKeys`], 0 in an empty slot. The 24 bits above it are a tag, the
/// hash bits after those that index the slot.
const KEY_POS_MASK: u64 = (1 << 40) - 1;
/// log2 of the text value front cache's slot count: 256 slots of 72 bytes,
/// 18,432 bytes.
const RECENT_VALUE_BITS: u32 = 8;
/// `RecentSlot::len` of a slot that holds nothing (an empty token is a key).
const EMPTY_SLOT: u8 = u8::MAX;
/// Token bytes one value-memo slot holds: each distinct token of the cached
/// value as a length byte and its bytes. A value of at most [`RECENT_MAX`]
/// bytes has at most 32 tokens, and an ASCII one fits in `RECENT_MAX + 1`
/// bytes; the rest is room for case folds that grow a token.
const MEMO_BYTES: usize = 2 * RECENT_MAX;
/// One value-memo slot: the bytes used, or [`MEMO_NONE`], then the tokens.
const MEMO_SLOT_BYTES: usize = 1 + MEMO_BYTES;
/// The used-bytes byte of a value-memo slot that holds no token list.
const MEMO_NONE: u8 = u8::MAX;
/// Heap bytes of one builder's value memo, allocated whole on the first value
/// a sink-taking call caches and freed by `finish`: what a count index charges
/// per encode in flight for it.
pub const VALUE_MEMO_BYTES: u64 = (MEMO_SLOT_BYTES << RECENT_VALUE_BITS) as u64;

/// Receives a text value's word tokens, in the order the tokenizer emits
/// them, for the count index of docs/adrs/5255-persistent-count-index.md
/// decision 7 ("One tokenization, counts before dedup").
pub trait TokenSink {
    fn token(&mut self, token: &[u8]);
}

/// The distinct tokens of one value, collected for its value-memo slot.
struct MemoList {
    used: usize,
    fits: bool,
    bytes: [u8; MEMO_BYTES],
}

impl MemoList {
    fn new() -> Self {
        MemoList {
            used: 0,
            fits: true,
            bytes: [0; MEMO_BYTES],
        }
    }

    /// Adds `token` unless it is already listed; a list that runs out of room
    /// stops fitting and is not memoized.
    fn add(&mut self, token: &[u8]) {
        if !self.fits || memo_tokens(&self.bytes[..self.used]).any(|t| t == token) {
            return;
        }
        let end = self.used + 1 + token.len();
        if end > MEMO_BYTES {
            self.fits = false;
            return;
        }
        self.bytes[self.used] = token.len() as u8;
        self.bytes[self.used + 1..end].copy_from_slice(token);
        self.used = end;
    }
}

/// The tokens of a memo list: a length byte, then that many bytes, repeated.
fn memo_tokens(mut list: &[u8]) -> impl Iterator<Item = &[u8]> {
    std::iter::from_fn(move || {
        let (&len, rest) = list.split_first()?;
        let len = usize::from(len).min(rest.len());
        let (token, rest) = rest.split_at(len);
        list = rest;
        Some(token)
    })
}

/// One direct-mapped slot of the value front cache: a column id and a value
/// of up to [`RECENT_MAX`] bytes. `staged` marks that the value's exact bytes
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

/// The slot of `(column_id, bytes)` in a front cache of `1 << bits` slots:
/// the top bits of [`recent_hash`]. Two keys can share a slot; a hit compares
/// the full bytes, so sharing one costs a miss, never a key.
fn recent_index(column_id: u32, bytes: &[u8], bits: u32) -> usize {
    (recent_hash(column_id, bytes) >> (64 - bits)) as usize
}

/// The front caches' hash of `(column_id, bytes)`, from the column id, the
/// length and the first and last 8 bytes only (all of them, zero-padded, when
/// there are fewer than 8).
fn recent_hash(column_id: u32, bytes: &[u8]) -> u64 {
    const M: u64 = 0x9E37_79B9_7F4A_7C15;
    let n = bytes.len();
    let (head, tail) = match (bytes.first_chunk::<8>(), bytes.last_chunk::<8>()) {
        (Some(head), Some(tail)) => (u64::from_le_bytes(*head), u64::from_le_bytes(*tail)),
        _ => (padded_word(bytes), 0),
    };
    let mut h = ((u64::from(column_id) << 32) | n as u64).wrapping_mul(M);
    h = (h ^ head).wrapping_mul(M);
    (h ^ tail).wrapping_mul(M)
}

/// `bytes`, fewer than 8 of them, zero-padded to a little-endian `u64`. Reads
/// overlapping fixed-size pieces: a copy of a length known only at run time
/// is a `memcpy` call, whose cost on every key
/// benchmarks/logs-ingest-cpu/bloom-front-cache-5421.md measures.
pub(crate) fn padded_word(bytes: &[u8]) -> u64 {
    let n = bytes.len();
    if let (Some(a), Some(b)) = (bytes.first_chunk::<4>(), bytes.last_chunk::<4>()) {
        let (a, b) = (u32::from_le_bytes(*a), u32::from_le_bytes(*b));
        return u64::from(a) | (u64::from(b) << (8 * (n - 4)));
    }
    match bytes {
        [] => 0,
        [first, .., last] => {
            u64::from(*first)
                | (u64::from(bytes[n / 2]) << (8 * (n / 2)))
                | (u64::from(*last) << (8 * (n - 1)))
        }
        [only] => u64::from(*only),
    }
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

/// Bytes hashed before the token: the seed and the column id.
const HASH_PREFIX: usize = 8 + 4;

/// `h = blake3(seed_le || column_id_le || token)`. `block` is bytes 0..8 LE,
/// `g1` is bytes 8..16 LE, `g2` is bytes 16..24 LE with the low bit forced
/// set. Using disjoint digest bytes for the block and the offsets keeps the
/// first probe from being congruent to the block index (which would collapse
/// most set bits onto two offsets and wreck the false-positive rate).
///
/// A token of at most [`RECENT_MAX`] bytes is hashed with one call over a
/// stack buffer, a longer one incrementally: the same digest either way.
fn key_hash(seed: u64, column_id: u32, token: &[u8]) -> KeyHash {
    #[cfg(test)]
    hash_calls::bump();
    let digest = if token.len() <= RECENT_MAX {
        let mut buf = [0u8; HASH_PREFIX + RECENT_MAX];
        let end = HASH_PREFIX + token.len();
        buf[..8].copy_from_slice(&seed.to_le_bytes());
        buf[8..HASH_PREFIX].copy_from_slice(&column_id.to_le_bytes());
        buf[HASH_PREFIX..end].copy_from_slice(token);
        blake3::hash(&buf[..end])
    } else {
        let mut hasher = blake3::Hasher::new();
        hasher.update(&seed.to_le_bytes());
        hasher.update(&column_id.to_le_bytes());
        hasher.update(token);
        hasher.finalize()
    };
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

/// [`key_hash`] with one BLAKE3 hasher fed three updates at every token
/// length: the oracle for its one-call path.
#[cfg(test)]
fn key_hash_incremental(seed: u64, column_id: u32, token: &[u8]) -> KeyHash {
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

/// The number of distinct triples in `triples`, which it reorders.
///
/// Equal triples have equal `block`s, so they share the bucket the top bits
/// of `block` pick. Two bitmaps of 8 to 16 buckets per triple each find the
/// buckets holding more than one triple, and only the triples in those are
/// sorted and compared: at most about an eighth of them for BLAKE3 output.
/// Triples ground to share a bucket cost at most a sort of all of them.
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
    /// Of `texts`, those that staged nothing because the value front cache
    /// held the value with every key the call stages. A call that finds its
    /// value cached without the exact bytes stages those, and is not counted
    /// here although it does not tokenize either.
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
/// `staged` ([`StagedKeys`]) holds every distinct key back to back in one
/// arena, with an open-addressing table of 8-byte slots (32 bits of the
/// key's SipHash and the key's arena offset) over it. A key the table has not
/// seen costs one SipHash, one probe sequence and an append to the arena,
/// with no allocation of its own (issue #3853): the arena grows by half and
/// the table doubles, so allocations grow with the logarithm of the key
/// count. Per distinct key with a token under 255 bytes, staging holds
/// `5 + token.len()` arena bytes plus up to about half that again in growth
/// headroom, and 8-byte slots at a load between 3/8 (just after a doubling)
/// and 3/4 (just before one), roughly 11 to 21 bytes; while the table
/// doubles, the old and new tables are both live, 32 bytes per key at that
/// moment.
///
/// `finish` takes `self` by value and frees the front caches and the table,
/// then hashes each key straight from the arena into a `Vec` of 24-byte
/// triples sized to the key count, and frees the arena before counting the
/// distinct triples ([`distinct_triples`], whose two bitmaps take 1 to 2
/// bytes per key each). Its peak is the arena and the triples together. The
/// filter bits are set in place in the returned `Vec`.
///
/// Two fixed-size, direct-mapped front caches sit in front of `staged`
/// (issues #4943 and #5421). `recent_keys` has 16,384 slots of 8 bytes, each
/// the position in `staged` of a recently staged key under a 24-bit tag of
/// its hash. `recent_values` has 256 slots of recently staged text values
/// (see [`BloomBuilder::insert_text`]), each a [`RecentSlot`] of 72 bytes (a
/// 4-byte column id, a length byte, a flag byte and 64 value bytes, padded to
/// 4). The two take `16,384 * 8 + 256 * 72 = 131,072 + 18,432 = 149,504` heap
/// bytes per builder, whatever the key count, and their two `Vec` headers and
/// the six `u64` of [`StagingCounts`] take `2 * 24 + 48 = 96` bytes inline:
/// 149,600 in all. `recent_keys` is allocated on the first key, and
/// `recent_values` on the first text value, of at most [`RECENT_MAX`] bytes;
/// neither grows, and longer keys and values bypass the caches. Both are
/// freed when `finish` starts, so they add to the staging phase's bytes and
/// not to those `finish` holds.
///
/// A key slot is written after its key is in `staged`, whose keys never move
/// or leave, and a hit compares the column id and the full token bytes with
/// the staged key's own. A value slot holds a value whose token keys are in
/// `staged`, flagged with whether its exact bytes are too, and a hit compares
/// the full bytes. So a cache can skip only work that would stage nothing
/// new; a miss falls through to `staged`.
///
/// The token-sink calls ([`BloomBuilder::insert_text_sink`]) add a value memo
/// beside `recent_values`: per slot, the distinct tokens of the value cached
/// there, in [`MEMO_SLOT_BYTES`] (129) bytes, so `256 * 129 = 33,024` bytes
/// allocated on the first value such a call caches, and one more `Vec` header
/// inline. A builder no sink-taking call reaches never allocates it.
///
/// `staged` hashes with std's SipHash `RandomState`: it holds tenant-chosen
/// tokens (owner decision on issue #3228). The hasher does not change which
/// keys are distinct, so it does not change the emitted bytes. The triples
/// are counted with no hasher at all. The front caches are bounded and index
/// with a cheap multiplicative hash; an adversarial key
/// stream can make every lookup miss, which costs the SipHash probe the
/// builder paid before them plus, in the key cache, one slot read, at most one
/// compare with a staged key and one 8-byte slot write, and in the value cache
/// one slot compare and one slot write of at most 64 bytes.
pub struct BloomBuilder {
    seed: u64,
    /// Distinct `(column_id, token)` keys.
    staged: StagedKeys,
    /// Positions in `staged` of recently staged keys, each under its key's
    /// tag ([`KEY_POS_MASK`]): `1 << RECENT_KEY_BITS` slots once the first key
    /// of at most [`RECENT_MAX`] bytes arrives.
    recent_keys: Vec<u64>,
    /// Text values whose token keys are all in `staged`,
    /// `1 << RECENT_VALUE_BITS` slots once the first value of at most
    /// [`RECENT_MAX`] bytes arrives.
    recent_values: Vec<RecentSlot>,
    /// One [`MEMO_SLOT_BYTES`] slot per `recent_values` slot: the distinct
    /// tokens of the value cached there, which a token sink replays on a hit.
    /// Allocated on the first text value a sink-taking call caches.
    memo: Vec<u8>,
    counts: StagingCounts,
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

/// The position [`StagedKeys::insert`] gives the first key of its overflow
/// set; the later ones follow. A key in the arena is at its entry offset plus
/// one, which is below this, and no key is at 0.
const OVERFLOW_POS: u64 = 1 << 32;

/// A set of distinct `(column_id, token)` keys: each key's entry back to back
/// in `bytes`, in staging order, and an open-addressing table over them.
///
/// Hashed with std's SipHash `RandomState`, not a faster non-SipHash hasher:
/// the keys are tenant-chosen tokens, nothing caps how many distinct keys a
/// block stages, and the owner declined a hasher without HashDoS resistance
/// for this data (issue #3228). Two keys with equal hashes are both staged
/// unless their column ids and token bytes are equal.
#[derive(Default)]
struct StagedKeys {
    hasher: RandomState,
    /// One entry per staged key: the column id (4 bytes LE), the token length
    /// (one byte below [`LONG_LEN`], else [`LONG_LEN`] and 4 bytes LE), then
    /// the token bytes.
    bytes: Vec<u8>,
    /// Linear probing over a power-of-two slot count, at most 3/4 full.
    slots: Vec<Slot>,
    /// Keys in `slots`.
    keys: usize,
    /// Keys staged once `bytes` could not take them, as `column_id_le ||
    /// token`, with their index in `overflow_keys`. Empty unless a builder
    /// stages about 4 GiB of keys.
    overflow: HashMap<Arc<[u8]>, u64>,
    /// The keys of `overflow` in staging order.
    overflow_keys: Vec<Arc<[u8]>>,
    /// [`ARENA_LIMIT`], lowered by tests to reach `overflow`.
    limit: usize,
    /// Every key gets tag 0, so every key shares one probe sequence and each
    /// slot it passes is told apart by its bytes alone.
    #[cfg(test)]
    collide: bool,
}

/// The entry at `at` in `bytes`: its column id, its token, and the offset
/// just past it.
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

/// True when the entry at `at` in `bytes` is exactly `(column_id, token)`: its
/// column id, its length and every token byte are compared, never less.
///
/// Inlined by force: as a call it cost feed time on the staging bench
/// (benchmarks/logs-ingest-cpu/staged-key-compare-2026-12-24.md).
#[inline(always)]
fn key_eq(bytes: &[u8], at: usize, column_id: u32, token: &[u8]) -> bool {
    let (c, t, _) = arena_entry(bytes, at);
    c == column_id && t == token
}

impl StagedKeys {
    fn new() -> Self {
        StagedKeys {
            limit: ARENA_LIMIT,
            ..StagedKeys::default()
        }
    }

    /// Stages `(column_id, token)` unless it is already staged: the key's
    /// position, which never changes, and whether it is new. One SipHash and
    /// one probe sequence either way, and no allocation beyond the amortized
    /// growth of `bytes` and `slots`; a key past the arena limit also takes
    /// the overflow set's lookups and an allocation of its own.
    fn insert(&mut self, column_id: u32, token: &[u8]) -> (u64, bool) {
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
            if slot.tag == tag && key_eq(&self.bytes, slot.at as usize - 1, column_id, token) {
                return (u64::from(slot.at), false);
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
        // `bytes` only grows, so a key that does not fit now never will, and
        // a key is in exactly one of `slots` and `overflow`.
        let fits = at.checked_add(need).is_some_and(|end| end <= self.limit);
        let at_plus_one = match u32::try_from(at + 1) {
            Ok(v) if fits => v,
            _ => return self.insert_overflow(column_id, token),
        };
        if self.bytes.capacity() - at < need {
            // Grow by half, not double: the arena is most of the builder's
            // memory, and its headroom counts toward the peak.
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
        (u64::from(at_plus_one), true)
    }

    /// The staging path for a key `bytes` cannot take: a SipHash map of
    /// separately allocated keys.
    fn insert_overflow(&mut self, column_id: u32, token: &[u8]) -> (u64, bool) {
        let mut key = Vec::with_capacity(4 + token.len());
        key.extend_from_slice(&column_id.to_le_bytes());
        key.extend_from_slice(token);
        if let Some(i) = self.overflow.get(key.as_slice()) {
            return (OVERFLOW_POS + i, false);
        }
        let i = self.overflow_keys.len() as u64;
        let key: Arc<[u8]> = key.into();
        self.overflow_keys.push(Arc::clone(&key));
        self.overflow.insert(key, i);
        (OVERFLOW_POS + i, true)
    }

    /// True when the key at `pos`, 0 or a position [`StagedKeys::insert`]
    /// returned, is exactly `(column_id, token)`, compared on its bytes.
    fn holds(&self, pos: u64, column_id: u32, token: &[u8]) -> bool {
        if let Some(i) = pos.checked_sub(OVERFLOW_POS) {
            return self
                .overflow_keys
                .get(i as usize)
                .is_some_and(|k| k[..4] == column_id.to_le_bytes() && k[4..] == *token);
        }
        let Some(at) = pos.checked_sub(1) else {
            return false;
        };
        key_eq(&self.bytes, at as usize, column_id, token)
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
            memo: Vec::new(),
            counts: StagingCounts::default(),
        }
    }

    /// What this builder's staging calls have done so far.
    #[doc(hidden)]
    pub fn staging_counts(&self) -> StagingCounts {
        self.counts
    }

    /// `(keys, token bytes)` that `finish` will hash: the distinct staged
    /// keys, each of which takes one `key_hash` call, and the sum of their
    /// token lengths, without the 12 bytes of seed and column id each call
    /// also hashes. Computes no hash: it reads the length of every staged
    /// entry.
    pub fn distinct_keys(&self) -> (u64, u64) {
        let StagedKeys {
            bytes,
            overflow_keys,
            ..
        } = &self.staged;
        let (mut keys, mut token_bytes) = (0u64, 0u64);
        let mut at = 0;
        while at < bytes.len() {
            let (_, token, next) = arena_entry(bytes, at);
            keys += 1;
            token_bytes += token.len() as u64;
            at = next;
        }
        for key in overflow_keys {
            // An overflow key is its 4-byte column id, then the token.
            keys += 1;
            token_bytes += key.len() as u64 - 4;
        }
        (keys, token_bytes)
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
            self.recent_keys = vec![0; 1 << RECENT_KEY_BITS];
        }
        let hash = recent_hash(column_id, token);
        let i = (hash >> (64 - RECENT_KEY_BITS)) as usize;
        let tag = (hash << RECENT_KEY_BITS) & !KEY_POS_MASK;
        // At most the mask exactly when the slot's tag is `tag`, and then the
        // slot's position.
        let pos = self.recent_keys[i] ^ tag;
        if pos <= KEY_POS_MASK && self.staged.holds(pos, column_id, token) {
            self.counts.keys_cached += 1;
            return;
        }
        self.recent_keys[i] = tag | self.stage(column_id, token);
    }

    /// Adds `(column_id, token)` to `staged` unless it is already there, and
    /// returns its position there.
    fn stage(&mut self, column_id: u32, token: &[u8]) -> u64 {
        self.counts.probes += 1;
        let (pos, new) = self.staged.insert(column_id, token);
        if new {
            self.counts.staged += 1;
        }
        pos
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
            if let Some(used) = self.memo.get_mut(i * MEMO_SLOT_BYTES) {
                *used = MEMO_NONE;
            }
        }
    }

    /// [`BloomBuilder::insert_text`] that also hands each word token of
    /// `value` to `sink`, in tokenizer order and repeats included, before the
    /// key cache and the staged set see it (docs/adrs/5255-persistent-count-index.md
    /// decision 7). When the value front cache holds `value`, the value is not
    /// tokenized for the bloom, and `sink` gets the distinct tokens memoized
    /// for that slot instead; a slot with no memo (its list did not fit, or a
    /// sink-less call cached it) tokenizes `value` for `sink` alone. The keys
    /// staged are those `insert_text` stages.
    pub fn insert_text_sink(
        &mut self,
        column_id: u32,
        value: &[u8],
        exact_max: usize,
        sink: &mut dyn TokenSink,
    ) {
        self.insert_text_sink_with(column_id, value, exact_max, sink, |v| {
            std::str::from_utf8(v).ok()
        });
    }

    /// [`BloomBuilder::insert_text_sink`] for a caller that already holds a
    /// `str`.
    pub fn insert_text_str_sink(
        &mut self,
        column_id: u32,
        value: &str,
        exact_max: usize,
        sink: &mut dyn TokenSink,
    ) {
        self.insert_text_sink_with(column_id, value.as_bytes(), exact_max, sink, |_| {
            Some(value)
        });
    }

    fn insert_text_sink_with<'v>(
        &mut self,
        column_id: u32,
        value: &'v [u8],
        exact_max: usize,
        sink: &mut dyn TokenSink,
        text: impl Fn(&'v [u8]) -> Option<&'v str>,
    ) {
        self.counts.texts += 1;
        let exact = value.len() <= exact_max;
        let slot = if value.len() <= RECENT_MAX {
            if self.recent_values.is_empty() {
                self.recent_values = vec![RecentSlot::EMPTY; 1 << RECENT_VALUE_BITS];
            }
            if self.memo.is_empty() {
                self.memo = vec![MEMO_NONE; MEMO_SLOT_BYTES << RECENT_VALUE_BITS];
            }
            let i = recent_index(column_id, value, RECENT_VALUE_BITS);
            if self.recent_values[i].holds(column_id, value) {
                if !self.replay_memo(i, sink)
                    && let Some(s) = text(value)
                {
                    for_each_token(s, |tok| sink.token(tok));
                }
                let cached = &self.recent_values[i];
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
        let mut list = MemoList::new();
        if let Some(s) = text(value) {
            for_each_token(s, |tok| {
                sink.token(tok);
                if slot.is_some() {
                    list.add(tok);
                }
                self.insert(column_id, tok);
            });
        }
        if exact {
            self.insert(column_id, value);
        }
        if let Some(i) = slot {
            self.recent_values[i].set(column_id, value, exact);
            let at = i * MEMO_SLOT_BYTES;
            if let Some(memo) = self.memo.get_mut(at..at + MEMO_SLOT_BYTES) {
                if list.fits {
                    memo[0] = list.used as u8;
                    memo[1..1 + list.used].copy_from_slice(&list.bytes[..list.used]);
                } else {
                    memo[0] = MEMO_NONE;
                }
            }
        }
    }

    /// Hands `sink` the token list memoized for value slot `i`; false when the
    /// slot holds none.
    fn replay_memo(&self, i: usize, sink: &mut dyn TokenSink) -> bool {
        let at = i * MEMO_SLOT_BYTES;
        let Some(slot) = self.memo.get(at..at + MEMO_SLOT_BYTES) else {
            return false;
        };
        let used = slot[0];
        if used == MEMO_NONE {
            return false;
        }
        for tok in memo_tokens(&slot[1..1 + usize::from(used)]) {
            sink.token(tok);
        }
        true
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
    fn finish_sized(self, size: impl FnOnce(u64) -> u64) -> Vec<u8> {
        let BloomBuilder {
            seed,
            staged,
            recent_keys,
            recent_values,
            memo,
            counts: _,
        } = self;
        drop(recent_keys);
        drop(recent_values);
        drop(memo);
        let StagedKeys {
            bytes,
            slots,
            keys,
            overflow,
            overflow_keys,
            ..
        } = staged;
        drop(slots);
        drop(overflow);
        // Hash each distinct raw key once, then dedup by triple exactly as the
        // old insert-time path did (idempotent for bit-setting, but the
        // distinct-triple count is what sizes the filter).
        let mut triples: Vec<(u64, u64, u64)> = Vec::with_capacity(keys + overflow_keys.len());
        let mut at = 0;
        while at < bytes.len() {
            let (column_id, token, next) = arena_entry(&bytes, at);
            let h = key_hash(seed, column_id, token);
            triples.push((h.block, h.g1, h.g2));
            at = next;
        }
        drop(bytes);
        for key in overflow_keys {
            let mut col = [0u8; 4];
            col.copy_from_slice(&key[..4]);
            let h = key_hash(seed, u32::from_le_bytes(col), &key[4..]);
            triples.push((h.block, h.g1, h.g2));
        }
        let n = distinct_triples(&mut triples) as f64;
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
        for &(block, g1, g2) in &triples {
            let h = KeyHash { block, g1, g2 };
            for bit in probe_bits(&h, K, block_count) {
                set_bit(bits, bit);
            }
        }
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

    /// `distinct_keys` equals the BLAKE3 calls `finish` makes and the token
    /// bytes they hash, over duplicates, a token long enough for the 9-byte
    /// arena header, and keys past the arena limit; reading it changes no
    /// output byte.
    #[test]
    fn the_distinct_key_count_equals_the_hash_calls_at_finish() {
        const SEED: u64 = 9;
        // 41 of the 9-byte entries below fit in 369 bytes. The long token and
        // every later distinct key go to the overflow set.
        const LIMIT: usize = 9 * 41;
        let long = [b'x'; 300];
        let fill = |b: &mut BloomBuilder| {
            for round in 0..3u32 {
                for i in 0..100u32 {
                    b.insert(5, format!("t{i:03}").as_bytes());
                    // A second column makes the same token another key.
                    if i % 10 == 0 {
                        b.insert(6, format!("t{i:03}").as_bytes());
                    }
                }
                b.insert(7, &long);
                b.insert(7, b"");
                if round == 0 {
                    b.insert_text(8, b"alpha beta alpha", 64);
                }
            }
        };
        // 100 + 10 four-byte tokens, one of 300 bytes, one empty, then
        // "alpha", "beta" and the 16-byte exact value.
        const KEYS: u64 = 100 + 10 + 1 + 1 + 3;
        const TOKEN_BYTES: u64 = 110 * 4 + 300 + 5 + 4 + 16;

        for (limit, in_overflow) in [(ARENA_LIMIT, false), (LIMIT, true)] {
            let mut read = BloomBuilder::with_staging(SEED, limit, false);
            let mut unread = BloomBuilder::with_staging(SEED, limit, false);
            fill(&mut read);
            fill(&mut unread);
            assert_eq!(!read.staged.overflow.is_empty(), in_overflow);
            assert_ne!(read.staged.keys, 0, "the arena holds keys");

            hash_calls::reset();
            let (keys, token_bytes) = read.distinct_keys();
            assert_eq!(hash_calls::count(), 0, "the accessor must not hash");
            assert_eq!((keys, token_bytes), (KEYS, TOKEN_BYTES), "limit {limit}");
            let bytes = read.finish();
            assert_eq!(hash_calls::count(), keys, "limit {limit}");
            assert_eq!(bytes, unread.finish(), "limit {limit}");
        }
        assert_eq!(BloomBuilder::new(SEED).distinct_keys(), (0, 0));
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

    fn words(h: &KeyHash) -> (u64, u64, u64) {
        (h.block, h.g1, h.g2)
    }

    /// The one-call hash and the incremental one agree at every token length
    /// on both sides of the 64-byte switch.
    #[test]
    fn key_hash_matches_the_incremental_oracle_at_every_length() {
        let bytes: Vec<u8> = (0..200u32).map(|i| (i * 151 + 7) as u8).collect();
        for seed in [0, 1, 0x005e_ed0f_3495, u64::MAX] {
            for column_id in [0, 1, 5, 0x0102_0304, u32::MAX] {
                for n in 0..=bytes.len() {
                    let token = &bytes[..n];
                    assert_eq!(
                        words(&key_hash(seed, column_id, token)),
                        words(&key_hash_incremental(seed, column_id, token)),
                        "seed {seed} column {column_id} length {n}"
                    );
                }
            }
        }
    }

    proptest! {
        #[test]
        fn key_hash_matches_the_incremental_oracle(
            seed in any::<u64>(),
            column_id in any::<u32>(),
            token in proptest::collection::vec(any::<u8>(), 0..=300usize),
        ) {
            prop_assert_eq!(
                words(&key_hash(seed, column_id, &token)),
                words(&key_hash_incremental(seed, column_id, &token))
            );
        }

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
        let counts = builder.staging_counts();
        assert_eq!(
            (counts.texts_skipped, counts.keys),
            (0, 3),
            "not counted as skipped, and its two tokens are not staged again"
        );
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

    /// The counts no key-cache geometry may move, over a fixed sequence that
    /// evicts and restages keys. `keys`, `staged`, `texts` and `texts_skipped`
    /// are pinned from the builder at commit a0ce462, whose 512-slot key cache
    /// answered 84,847 of the keys.
    #[test]
    fn the_key_cache_moves_only_cached_and_probes() {
        let mut builder = BloomBuilder::new(23);
        for i in 0..6_000u32 {
            let (a, b) = (i * 37 % 2_903, i * 53 % 911);
            let body = format!(
                "request {a} to backend{b} finished with status {} after a wait of {} ms in all",
                200 + i % 4,
                i % 97
            );
            assert!(body.len() > RECENT_MAX);
            builder.insert_text_str(1, &body, EXACT_MAX);
            builder.insert_text(2 + i % 3, format!("svc-{}", i % 331).as_bytes(), EXACT_MAX);
            builder.insert(6, format!("{:032x}", u64::from(i % 1_500)).as_bytes());
        }
        let c = builder.staging_counts();
        assert_eq!(
            (c.keys, c.staged, c.texts, c.texts_skipped),
            (119_850, 7_315, 12_000, 50),
            "{c:?}"
        );
        assert_eq!(c.keys_cached + c.probes, c.keys);
        assert_eq!(c.keys_cached, 106_122, "up from 84,847");
    }

    /// The struct doc's arithmetic: 16,384 key slots of 8 bytes and 256 value
    /// slots of 72, 149,504 bytes, each allocated once and not grown by
    /// further staging, plus 96 inline bytes of `Vec` headers and counters:
    /// 149,600 in all. The key cache stays inside the 147,456-byte bound of
    /// issue #5421.
    #[test]
    fn front_caches_have_the_documented_fixed_size() {
        assert_eq!(std::mem::size_of::<RecentSlot>(), 72);
        let inline = std::mem::size_of::<Vec<u64>>()
            + std::mem::size_of::<Vec<RecentSlot>>()
            + std::mem::size_of::<StagingCounts>();
        assert_eq!(inline, 96);
        let key_bytes = |b: &BloomBuilder| std::mem::size_of_val(b.recent_keys.as_slice());
        let cache_bytes = |b: &BloomBuilder| {
            b.recent_keys.capacity() * std::mem::size_of::<u64>()
                + b.recent_values.capacity() * std::mem::size_of::<RecentSlot>()
        };
        let mut builder = BloomBuilder::new(0);
        builder.insert(1, &[b'k'; RECENT_MAX + 1]);
        assert_eq!(cache_bytes(&builder), 0, "a longer key allocates neither");
        builder.insert_text(1, &[b'v'; RECENT_MAX + 1], EXACT_MAX);
        assert_eq!(
            cache_bytes(&builder),
            16_384 * 8,
            "a longer value allocates only the key cache, for its token"
        );
        assert_eq!(key_bytes(&builder), 131_072);
        assert!(key_bytes(&builder) <= 147_456);
        let key_slots = builder.recent_keys.as_ptr();
        builder.insert_text(1, b"first value", EXACT_MAX);
        assert_eq!(cache_bytes(&builder), 149_504);
        for i in 0..20_000u32 {
            builder.insert_text(i % 7, format!("value {i} of many").as_bytes(), EXACT_MAX);
        }
        assert_eq!(cache_bytes(&builder), 149_504);
        assert_eq!(cache_bytes(&builder) + inline, 149_600);
        assert_eq!(key_bytes(&builder), 131_072);
        assert_eq!(
            builder.recent_keys.as_ptr(),
            key_slots,
            "the key cache is allocated once"
        );
    }

    /// [`recent_hash`] is a function of the zero-padded first word, the last
    /// word and the length, whichever way it loads them, so a value keeps its
    /// value-cache slot.
    #[test]
    fn recent_hash_reads_zero_padded_words() {
        let bytes: Vec<u8> = (0..=64u8).map(|i| 255 - i * 3).collect();
        for n in 0..=RECENT_MAX {
            let b = &bytes[..n];
            let mut head = [0u8; 8];
            let mut tail = [0u8; 8];
            if n >= 8 {
                head.copy_from_slice(&b[..8]);
                tail.copy_from_slice(&b[n - 8..]);
            } else {
                head[..n].copy_from_slice(b);
            }
            const M: u64 = 0x9E37_79B9_7F4A_7C15;
            for column_id in [0, 7, u32::MAX] {
                let mut h = ((u64::from(column_id) << 32) | n as u64).wrapping_mul(M);
                h = (h ^ u64::from_le_bytes(head)).wrapping_mul(M);
                h = (h ^ u64::from_le_bytes(tail)).wrapping_mul(M);
                assert_eq!(recent_hash(column_id, b), h, "length {n}");
            }
        }
    }

    /// Two keys that share a key-cache slot under different tags, so each
    /// evicts the other: the second insert of an evicted key probes `staged`
    /// again, stages nothing, and leaves the bytes as they were.
    #[test]
    fn an_evicted_key_is_not_staged_twice() {
        let a = b"evicted".as_slice();
        let slot = |t: &[u8]| recent_index(3, t, RECENT_KEY_BITS);
        let tag = |t: &[u8]| (recent_hash(3, t) << RECENT_KEY_BITS) & !KEY_POS_MASK;
        let b = (0..1_000_000u32)
            .map(|i| format!("evictor {i}").into_bytes())
            .find(|t| slot(t) == slot(a) && tag(t) != tag(a))
            .expect("a key that shares the slot");
        let key = |token: &[u8]| Op::Key {
            column_id: 3,
            token: token.to_vec(),
        };
        let ops = [key(a), key(&b), key(a), key(a), key(&b)];
        let mut builder = BloomBuilder::new(29);
        apply_new(&mut builder, &ops);
        let c = builder.staging_counts();
        assert_eq!((c.keys, c.keys_cached, c.probes, c.staged), (5, 1, 4, 2));
        let (mine, oracle) = finish_both(29, &ops);
        assert_eq!(mine, oracle);
        let (once, _) = finish_both(29, &ops[..2]);
        assert_eq!(mine, once);
    }

    /// A key staged past the arena limit is answered by the key cache as one
    /// in the arena is, on its own bytes: a key with the same hash is not.
    #[test]
    fn keys_in_the_overflow_set_are_cached() {
        let [a, b] = SHARED_SLOT;
        let mut builder = BloomBuilder::with_staging(31, 0, false);
        for token in [a, a, b, b, a] {
            builder.insert(5, token);
        }
        builder.insert(6, a);
        let c = builder.staging_counts();
        assert_eq!((c.keys, c.keys_cached, c.probes, c.staged), (6, 2, 4, 3));
        assert_eq!(builder.staged.overflow_keys.len(), 3);
    }

    /// Splitmix64 for the pools below.
    fn next(state: &mut u64) -> u64 {
        *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = *state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// `n` keys of 0 to 80 bytes under five columns. About half the pool is
    /// families of four that differ only in bytes [`recent_hash`] does not
    /// read, so a family shares a key-cache slot and its tag.
    fn thrash_pool(n: usize, state: &mut u64) -> Vec<(u32, Vec<u8>)> {
        let mut pool = Vec::with_capacity(n + 3);
        while pool.len() < n {
            let r = next(state);
            let column_id = [0, 1, 2, 9, u32::MAX][(r % 5) as usize];
            let len = (r >> 8) as usize % 81;
            let mut token = Vec::with_capacity(len + 8);
            while token.len() < len {
                if r >> 63 == 0 {
                    token.extend_from_slice(&next(state).to_le_bytes());
                } else {
                    token.extend_from_slice(format!("{:x} ", next(state) >> 36).as_bytes());
                }
            }
            token.truncate(len);
            if len > 17 && r >> 62 & 1 == 0 {
                for m in 0..4 {
                    token[len / 2] = b'a' + m;
                    pool.push((column_id, token.clone()));
                }
            } else {
                pool.push((column_id, token));
            }
        }
        pool
    }

    proptest! {
        // Each case stages tens of thousands of keys through four builders.
        #![proptest_config(ProptestConfig::with_cases(12))]

        // Byte-equal to the oracle in both finish forms over pools of 1 to 4
        // times the key cache's slot count, which fill, overflow and thrash
        // it: three draws in four come from an eighth of the pool, so keys
        // both hit and are staged again after an eviction.
        #[test]
        fn a_thrashed_key_cache_matches_the_oracle(
            quarters in 4usize..=16,
            draw in any::<u64>(),
            seed in any::<u64>(),
        ) {
            let mut state = draw;
            let pool = thrash_pool((quarters << RECENT_KEY_BITS) / 4, &mut state);
            let ops: Vec<Op> = (0..pool.len() * 2)
                .map(|_| {
                    let r = next(&mut state);
                    let among = if r.is_multiple_of(4) { pool.len() } else { pool.len() / 8 };
                    let (column_id, bytes) = pool[(r >> 8) as usize % among].clone();
                    if (r >> 2).is_multiple_of(4) {
                        Op::Text {
                            column_id,
                            value: bytes,
                            exact_max: EXACT_MAX,
                            as_str: r >> 63 == 0,
                        }
                    } else {
                        Op::Key {
                            column_id,
                            token: bytes,
                        }
                    }
                })
                .collect();
            let mut builder = BloomBuilder::new(seed);
            apply_new(&mut builder, &ops);
            let c = builder.staging_counts();
            prop_assert_eq!(c.keys_cached + c.probes, c.keys);
            prop_assert!(c.keys_cached > 0 && c.probes > c.staged, "{:?}", c);
            let (mine, oracle) = finish_both(seed, &ops);
            prop_assert!(mine.0 == oracle.0, "finish bytes differ");
            prop_assert!(mine.1 == oracle.1, "finish_exact bytes differ");
        }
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

    /// log2 of the key front cache's slot count before issue #5421.
    const CURRENT_KEY_BITS: u32 = 9;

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
                self.recent_keys = vec![RecentSlot::EMPTY; 1 << CURRENT_KEY_BITS];
            }
            let slot = recent_index(column_id, token, CURRENT_KEY_BITS);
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
        // staging counts except that the larger key cache may move keys from
        // `probes` to `keys_cached` and never back, over random insert sequences with duplicates, keys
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
            let shared = |c: StagingCounts| (c.texts, c.texts_skipped, c.keys, c.staged);
            prop_assert_eq!(shared(mine_counts), shared(current_counts));
            prop_assert!(mine_counts.probes <= current_counts.probes);
            for c in [mine_counts, current_counts] {
                prop_assert_eq!(c.keys_cached + c.probes, c.keys);
            }
        }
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
    /// length.
    #[test]
    fn arena_entries_round_trip_short_and_long_tokens() {
        let mut staged = StagedKeys::new();
        let tokens: Vec<Vec<u8>> = [0usize, 1, 254, 255, 256, 1_000]
            .iter()
            .map(|&n| (0..n).map(|i| i as u8).collect())
            .collect();
        for (i, t) in tokens.iter().enumerate() {
            let (pos, new) = staged.insert(i as u32, t);
            assert!(new);
            assert_eq!(staged.insert(i as u32, t), (pos, false));
            assert!(staged.holds(pos, i as u32, t));
            assert!(!staged.holds(pos, i as u32 + 1, t));
        }
        let mut at = 0;
        for (i, t) in tokens.iter().enumerate() {
            let (col, tok, next) = arena_entry(&staged.bytes, at);
            assert_eq!((col, tok), (i as u32, t.as_slice()));
            let head = if t.len() < 255 { 5 } else { 9 };
            assert_eq!(next - at, head + t.len());
            at = next;
        }
        assert_eq!(at, staged.bytes.len());
    }

    /// The token of `n` bytes the near-miss tests start from.
    fn plain_token(n: usize) -> Vec<u8> {
        (0..n).map(|i| b'a' + (i % 26) as u8).collect()
    }

    /// Every key that differs from `(column_id, token)` in one bit of one
    /// token byte or of the column id, or by one trailing byte.
    fn near_misses(column_id: u32, token: &[u8]) -> Vec<(u32, Vec<u8>)> {
        let mut keys = Vec::new();
        for i in 0..token.len() {
            for bit in 0..8 {
                let mut t = token.to_vec();
                t[i] ^= 1 << bit;
                keys.push((column_id, t));
            }
        }
        for bit in 0..32 {
            keys.push((column_id ^ (1 << bit), token.to_vec()));
        }
        keys.push((column_id, [token, b"!"].concat()));
        if let Some((_, shorter)) = token.split_last() {
            keys.push((column_id, shorter.to_vec()));
        }
        keys
    }

    /// [`key_eq`], and [`StagedKeys::holds`] over it, accept a staged key and
    /// refuse every near miss of it at every token length to 64, both when
    /// the entry ends the arena and when another follows it.
    #[test]
    fn key_eq_refuses_every_near_miss() {
        const COLUMN: u32 = 0x0403_0201;
        for n in 0..=64usize {
            let token = plain_token(n);
            let mut staged = StagedKeys::new();
            staged.insert(9, b"before");
            let (pos, new) = staged.insert(COLUMN, &token);
            assert!(new, "length {n}");
            let at = pos as usize - 1;
            for followed in [false, true] {
                if followed {
                    // The next entry starts with the trailing byte of the
                    // longer near miss, so only the length refuses it.
                    let (_, new) = staged.insert(u32::from(b'!'), b"after");
                    assert!(new, "length {n}");
                    assert_eq!(staged.bytes[at + 5 + n], b'!', "length {n}");
                }
                assert!(
                    key_eq(&staged.bytes, at, COLUMN, &token),
                    "length {n}, followed {followed}: the identical key"
                );
                assert!(staged.holds(pos, COLUMN, &token), "length {n}");
                for (c, t) in near_misses(COLUMN, &token) {
                    assert!(
                        !key_eq(&staged.bytes, at, c, &t),
                        "length {n}, followed {followed}: accepted column {c:#x} token {:?}",
                        String::from_utf8_lossy(&t)
                    );
                    assert!(!staged.holds(pos, c, &t), "length {n}, column {c:#x}");
                }
            }
        }
    }

    /// The same pairs through the builder with every tag equal, in both
    /// orders: each distinct key is staged once, a repeat is not, and the
    /// filter holds both.
    #[test]
    fn near_misses_with_equal_tags_are_both_staged() {
        const COLUMN: u32 = 0x0403_0201;
        for n in 0..=64usize {
            let plain = (COLUMN, plain_token(n));
            for miss in near_misses(COLUMN, &plain.1) {
                for pair in [[&plain, &miss], [&miss, &plain]] {
                    let mut b = BloomBuilder::with_staging(21, ARENA_LIMIT, true);
                    for (i, (c, t)) in pair.into_iter().enumerate() {
                        b.insert(*c, t);
                        assert_eq!(
                            b.staging_counts().staged,
                            i as u64 + 1,
                            "length {n}: key {i} of {pair:?}"
                        );
                    }
                    for (c, t) in pair {
                        // Past the key cache, so the table answers.
                        b.stage(*c, t);
                    }
                    assert_eq!(b.staging_counts().staged, 2, "length {n}: {pair:?}");
                    let entry = b.finish_exact();
                    let view = BloomView::parse_exact(&entry).expect("parse_exact");
                    for (c, t) in pair {
                        assert!(view.may_contain(*c, t), "length {n}: {pair:?}");
                    }
                }
            }
        }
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

#[cfg(test)]
#[allow(clippy::expect_used)]
mod token_sink_tests;
