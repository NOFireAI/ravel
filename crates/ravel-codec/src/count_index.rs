//! The count-index builder of docs/adrs/5255-persistent-count-index.md
//! decision 7: one pass over an output's blocks, exact from each term's first
//! occurrence, inside a fixed byte share.
//!
//! A caller feeds blocks in order, either directly or through a staged part.
//! Directly: [`CountIndexBuilder::begin_block`], one
//! [`CountIndexBuilder::add_row`] per row with that row's body tokens as the
//! tokenizer emits them, then [`CountIndexBuilder::end_block`]. Staged: the
//! same three calls on a [`StagedPart`] (see "Staging a part" on
//! [`CountIndexBuilder`]), then [`CountIndexBuilder::commit_staged`] or
//! [`CountIndexBuilder::discard_staged`]. A row counts once per distinct
//! token, whatever the repeats. [`CountIndexBuilder::finish`] selects
//! CI(1/16, 4,096) (decision 1) among the terms still tracked;
//! [`merge_workers`] does the same over several level-2 workers' builders.
//!
//! Exactness rests on two rules. A term enters the table only at an
//! occurrence the evicted-term filter does not hold, and every term the
//! builder stops tracking (an eviction, or a term with no room to admit) is
//! inserted into that filter. A bloom filter has no false negatives, so a
//! tracked term has been counted from its first occurrence in the blocks this
//! builder saw. A false positive refuses a new term: coverage is lost,
//! exactness is not.
//!
//! The output keeps each term's counts as the builders' varint streams
//! ([`CountStream`]); this module encodes nothing else, and the derived-index
//! container is #5264.

use std::cmp::Ordering;
use std::collections::hash_map::RandomState;
use std::fmt;
use std::hash::BuildHasher;
use std::mem::{size_of, take};
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

use crate::tokenizer::TokenizerId;
use crate::varint::{get_uvarint, put_uvarint};

/// CI(1/16, 4,096) threshold: a term is selected only when
/// `df * CI_DIVISOR > total_blocks` (decision 1).
pub const CI_DIVISOR: u64 = 16;

/// CI(1/16, 4,096) cap: at most this many terms, by `df` descending, ties by
/// term bytes ascending (decision 1).
pub const CI_CAP: usize = 4_096;

/// Eviction density is `df / max(blocks since first occurrence, 64)`, so a
/// term first seen in the current block starts at 1/64, not 1 (decision 7
/// step 3).
pub const DENSITY_FLOOR_BLOCKS: u64 = 64;

/// The evicted-term filter takes `share / FILTER_SHARE_DIVISOR` bytes, rounded
/// down to whole 64-bit words (decision 7, "Memory budget").
pub const FILTER_SHARE_DIVISOR: u64 = 5;

/// Bit probes per term in the evicted-term filter.
pub const FILTER_HASHES: u64 = 7;

/// Low-water mark of an eviction, in percent. Once eviction starts it goes on
/// until the tracked terms' own bytes (term bytes and count streams) are at
/// most this share of the room the filter, the table's slots and the staged
/// reservations leave, and the tracked terms fill at most this share of the
/// table's slots.
pub const LOW_WATER_PERCENT: u64 = 75;

/// The table's slot arrays (hash index and entry slab, with the eviction
/// scratch reserved per slot) grow only while they stay within this percent
/// of the bytes the filter leaves, so tracked terms always keep the rest.
pub const TABLE_FIXED_PERCENT: u64 = 50;

/// The smallest share [`CountIndexBuilder::new`] accepts.
pub const MIN_SHARE_BYTES: u64 = 4_096;

const EMPTY: u32 = u32::MAX;
const MIN_SLAB: usize = 16;
const MIN_INDEX: usize = 32;
const MAX_SLAB: usize = (u32::MAX - 1) as usize;
/// First allocation of a term's closed-block stream.
const MIN_CLOSED: usize = 16;
/// Two `u32` varints: one closed block's gap and count.
const MAX_PAIR_BYTES: usize = 10;
/// First allocation of a staged buffer, in elements.
const MIN_STAGED: usize = 16;
/// One slab slot: the entry, and the `u32` the eviction scratch holds for it.
const SLAB_SLOT_BYTES: u64 = (size_of::<Entry>() + size_of::<u32>()) as u64;
const INDEX_SLOT_BYTES: u64 = size_of::<u32>() as u64;

static NEXT_BUILDER_ID: AtomicU64 = AtomicU64::new(1);

/// Why an output's count index was abandoned (decision 7, "When a share
/// fills"). The output is published without the index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AbandonCause {
    /// Staged counts, or bytes reserved through
    /// [`CountIndexBuilder::reserve_external`], left a builder no room after
    /// evicting every tracked term.
    StagingOverflow,
    /// The merge would have held more than its budget.
    MergeOverBudget,
    /// A worker committed its parts out of ascending part order, so its blocks
    /// would not sit where the output lists them.
    CommitOrder,
    /// The parts the workers committed are not the parts the output published.
    CommitMismatch,
    /// The builder refused a call its caller made; the caller dropped the index
    /// rather than fail the output.
    BuilderError,
    /// A part's staged blocks differ from the blocks SKIP_IDX level 0 of the
    /// bytes it is PUT with lists, in number or in rows per block, or those
    /// bytes' SKIP_IDX does not decode (ADR-5255 writer-scope amendment).
    BlockGeometry,
    /// Encoding the finished index would hold more than the builder budget
    /// leaves beside the output (decision 7, "Memory budget": the budget
    /// covers the encoder).
    EncodeBudget,
}

impl AbandonCause {
    /// The cause's reported reason: one snake_case word per cause, as logs
    /// and reports name it.
    pub fn reason(&self) -> &'static str {
        match self {
            Self::StagingOverflow => "staging_overflow",
            Self::MergeOverBudget => "merge_over_budget",
            Self::CommitOrder => "commit_order",
            Self::CommitMismatch => "commit_mismatch",
            Self::BuilderError => "builder_error",
            Self::BlockGeometry => "block_geometry",
            Self::EncodeBudget => "encode_budget",
        }
    }
}

impl fmt::Display for AbandonCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::StagingOverflow => "staged or reserved bytes overflowed the builder's share",
            Self::MergeOverBudget => "the merge passed its budget",
            Self::CommitOrder => "a worker committed its parts out of part order",
            Self::CommitMismatch => "the committed parts are not the published parts",
            Self::BuilderError => "the builder refused a call",
            Self::BlockGeometry => "the staged blocks differ from the part's bytes",
            Self::EncodeBudget => "the encode would pass the builder budget",
        })
    }
}

/// What the builder and the merge refuse.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CountIndexError {
    #[error("count-index share {0} B is below the minimum {MIN_SHARE_BYTES} B")]
    ShareTooSmall(u64),
    #[error("count-index share {0} B does not fit this platform's address space")]
    ShareTooLarge(u64),
    #[error("begin_block called while a block is open")]
    BlockOpen,
    #[error("add_row or end_block called with no block open")]
    NoOpenBlock,
    #[error("more than u32::MAX - 1 blocks in one builder")]
    TooManyBlocks,
    #[error("more than u32::MAX rows in one block")]
    TooManyRowsInBlock,
    #[error("more than u64::MAX rows in one builder")]
    TooManyRows,
    #[error("finish was given {given} blocks, the builder saw {built}")]
    BlockCountMismatch { built: u64, given: u64 },
    #[error("workers were built under different tokenizer identifiers")]
    TokenizerMismatch,
    #[error("worker ordinals are invalid: {0}")]
    BadOrdinals(String),
    #[error("a term's count stream does not decode")]
    CorruptCounts,
    #[error("a staged block does not decode")]
    CorruptStaged,
    #[error("the staged part belongs to another builder")]
    ForeignStage,
    #[error("the count index for this output is abandoned: {0}")]
    Abandoned(AbandonCause),
}

/// Build figures, reported per output (S1c reads them, decision 11).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CountIndexStats {
    /// The identifier the counts were built under (decision 2).
    pub tokenizer: TokenizerId,
    /// The share each builder ran under, summed over workers.
    pub share_bytes: u64,
    /// Tracked terms evicted, each inserted into its builder's filter.
    pub evictions: u64,
    /// New terms refused admission because eviction could not make room for
    /// them, each inserted into the filter like an eviction. Not counted in
    /// `evictions`.
    pub room_refusals: u64,
    /// Occurrences of an untracked term the filter refused: evicted terms
    /// seen again, and false positives on new terms. `add_row` counts each
    /// token occurrence, repeats in a row included; a committed staged block
    /// counts the rows holding the term, as staging keeps no repeats.
    pub filter_refusals: u64,
    /// The largest accounted plus staged-reserved bytes each builder reached,
    /// reallocation transients included, summed over workers (they run at
    /// once).
    pub peak_accounted_bytes: u64,
    /// The most bytes the merge held at once: the workers not yet released
    /// and everything the merge allocated (see [`merge_workers`]).
    pub merge_peak_bytes: u64,
    /// Terms a worker tracked that the merge dropped because another worker
    /// saw and stopped tracking them. Zero for a single builder.
    pub merge_dropped: u64,
    /// Terms passing the CI threshold before the cap.
    pub passing_terms: u64,
}

/// One worker's run of a term's counts: that builder's stream, moved.
#[derive(Debug, Clone)]
struct Segment {
    /// Output block number of the run's first block.
    first_block: u64,
    /// Output block number of the run's last block, and its rows.
    last_block: u64,
    last_count: u32,
    /// Every block of the run before `last_block`, as two varints each: the
    /// gap (block minus `first_block` for the first, block minus the
    /// previous block minus one after it) and rows minus one.
    closed: Vec<u8>,
}

/// A term's `(block, rows)` counts, blocks ascending and numbered over the
/// whole output, kept as the builders' varint streams. Every block not
/// listed counts zero. Equality compares the decoded counts.
#[derive(Debug, Clone, Default)]
pub struct CountStream {
    segments: Vec<Segment>,
}

impl CountStream {
    /// A stream holding `pairs`, `(block, rows)` with blocks strictly
    /// ascending and rows in `1..=u32::MAX`, the bounds the builder keeps.
    /// The decoder of the derived-index container builds a term's counts
    /// with it. Any other input is refused as
    /// [`CountIndexError::CorruptCounts`].
    pub fn from_counts<I>(pairs: I) -> Result<Self, CountIndexError>
    where
        I: IntoIterator<Item = (u64, u64)>,
    {
        let mut seg: Option<Segment> = None;
        // The last closed block, which the next closed block's gap is from.
        let mut prev_closed: Option<u64> = None;
        for (block, rows) in pairs {
            let rows = u32::try_from(rows)
                .ok()
                .filter(|&r| r > 0)
                .ok_or(CountIndexError::CorruptCounts)?;
            let Some(s) = seg.as_mut() else {
                seg = Some(Segment {
                    first_block: block,
                    last_block: block,
                    last_count: rows,
                    closed: Vec::new(),
                });
                continue;
            };
            if block <= s.last_block {
                return Err(CountIndexError::CorruptCounts);
            }
            // The open block closes: its gap is from the segment's first
            // block when it is the first closed, else from the last closed.
            let gap = match prev_closed {
                None => s.last_block - s.first_block,
                Some(p) => s.last_block - p - 1,
            };
            put_uvarint(&mut s.closed, gap);
            put_uvarint(&mut s.closed, u64::from(s.last_count) - 1);
            prev_closed = Some(s.last_block);
            s.last_block = block;
            s.last_count = rows;
        }
        Ok(Self {
            segments: seg.into_iter().collect(),
        })
    }

    /// The counts in block order. Decoding uses checked arithmetic; a stream
    /// that does not decode, or whose blocks do not ascend, yields one
    /// [`CountIndexError::CorruptCounts`] and ends.
    pub fn iter(&self) -> CountIter<'_> {
        CountIter {
            segments: self.segments.iter(),
            seg: None,
            pos: 0,
            prev: None,
            last: None,
            done: false,
        }
    }

    /// The term's row count in `block`, zero where it is absent.
    pub fn count_at(&self, block: u64) -> Result<u64, CountIndexError> {
        for pair in self.iter() {
            let (b, rows) = pair?;
            match b.cmp(&block) {
                Ordering::Less => {}
                Ordering::Equal => return Ok(rows),
                Ordering::Greater => break,
            }
        }
        Ok(0)
    }

    /// Heap bytes the stream holds.
    pub fn heap_bytes(&self) -> u64 {
        self.segments.capacity() as u64 * size_of::<Segment>() as u64
            + self
                .segments
                .iter()
                .map(|s| s.closed.capacity() as u64)
                .sum::<u64>()
    }
}

impl PartialEq for CountStream {
    fn eq(&self, other: &Self) -> bool {
        self.iter().eq(other.iter())
    }
}

impl Eq for CountStream {}

/// Iterator over a [`CountStream`].
pub struct CountIter<'a> {
    segments: std::slice::Iter<'a, Segment>,
    seg: Option<&'a Segment>,
    pos: usize,
    /// The last closed block decoded in `seg`.
    prev: Option<u64>,
    /// The last block yielded, over all segments.
    last: Option<u64>,
    done: bool,
}

impl CountIter<'_> {
    fn step(&mut self) -> Option<Result<(u64, u64), CountIndexError>> {
        let seg = match self.seg {
            Some(s) => s,
            None => {
                let s = self.segments.next()?;
                self.seg = Some(s);
                self.pos = 0;
                self.prev = None;
                s
            }
        };
        if self.pos < seg.closed.len() {
            return Some(self.decode_pair(seg));
        }
        self.seg = None;
        let closed_ok = match self.prev {
            Some(p) => p < seg.last_block,
            None => seg.first_block == seg.last_block,
        };
        if !closed_ok || seg.last_count == 0 {
            return Some(Err(CountIndexError::CorruptCounts));
        }
        Some(Ok((seg.last_block, u64::from(seg.last_count))))
    }

    fn decode_pair(&mut self, seg: &Segment) -> Result<(u64, u64), CountIndexError> {
        let corrupt = |_| CountIndexError::CorruptCounts;
        let gap = get_uvarint(&seg.closed, &mut self.pos).map_err(corrupt)?;
        let rows = get_uvarint(&seg.closed, &mut self.pos).map_err(corrupt)?;
        let block = match self.prev {
            None => seg.first_block.checked_add(gap),
            Some(p) => p.checked_add(1).and_then(|b| b.checked_add(gap)),
        }
        .ok_or(CountIndexError::CorruptCounts)?;
        let rows = rows.checked_add(1).ok_or(CountIndexError::CorruptCounts)?;
        self.prev = Some(block);
        Ok((block, rows))
    }
}

impl Iterator for CountIter<'_> {
    type Item = Result<(u64, u64), CountIndexError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let item = match self.step()? {
            Ok((block, rows)) if self.last.is_none_or(|l| block > l) => {
                self.last = Some(block);
                Ok((block, rows))
            }
            Ok(_) => Err(CountIndexError::CorruptCounts),
            Err(e) => Err(e),
        };
        if item.is_err() {
            self.done = true;
        }
        Some(item)
    }
}

/// One selected term.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexedTerm {
    pub term: Vec<u8>,
    /// Blocks holding the term.
    pub df: u64,
    /// Rows holding the term, over the whole output.
    pub rows_total: u64,
    /// The term's per-block counts over the whole output.
    pub counts: CountStream,
}

impl IndexedTerm {
    /// The term's row count in `block`, zero where it is absent.
    pub fn count_at(&self, block: u64) -> Result<u64, CountIndexError> {
        self.counts.count_at(block)
    }

    /// Heap bytes the term holds: its bytes and its count stream.
    pub fn heap_bytes(&self) -> u64 {
        self.term.capacity() as u64 + self.counts.heap_bytes()
    }
}

/// The selected terms of one output, in term byte order, and the build
/// figures. Holds counts only; encoding them is the container's job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CountIndexOutput {
    pub total_blocks: u64,
    /// Empty when `abandoned` is set.
    pub terms: Vec<IndexedTerm>,
    pub stats: CountIndexStats,
    /// Set when the output's index is abandoned; the record is then
    /// published without it (decision 7, "When a share fills").
    pub abandoned: Option<AbandonCause>,
}

impl CountIndexOutput {
    /// Heap bytes the selected terms hold.
    pub fn heap_bytes(&self) -> u64 {
        self.terms.capacity() as u64 * size_of::<IndexedTerm>() as u64
            + self.terms.iter().map(IndexedTerm::heap_bytes).sum::<u64>()
    }
}

struct Entry {
    term: Box<[u8]>,
    hash: u64,
    rows_total: u64,
    /// The row serial that last counted this term, for per-row dedup.
    last_row: u64,
    df: u32,
    first_block: u32,
    /// The last block in `closed`; meaningless while `closed` is empty.
    prev_block: u32,
    /// The latest block holding the term, and its rows so far.
    cur_block: u32,
    cur_count: u32,
    /// Every block holding the term before `cur_block`, ascending, as two
    /// varints each: the gap (block minus `first_block` for the first, block
    /// minus the previous block minus one after it) and rows minus one.
    closed: Vec<u8>,
}

fn entry_heap_bytes(e: &Entry) -> u64 {
    e.term.len() as u64 + e.closed.capacity() as u64
}

fn uvarint_len(v: u64) -> usize {
    (64 - (v | 1).leading_zeros() as usize).div_ceil(7)
}

/// Orders `a` before `b` when `a` is evicted first: lower density at block
/// `now`, ties by term bytes ascending.
fn eviction_cmp(a: &Entry, b: &Entry, now: u32) -> Ordering {
    let span =
        |e: &Entry| (u64::from(now.saturating_sub(e.first_block)) + 1).max(DENSITY_FLOOR_BLOCKS);
    let lhs = u128::from(a.df) * u128::from(span(b));
    let rhs = u128::from(b.df) * u128::from(span(a));
    lhs.cmp(&rhs).then_with(|| a.term.cmp(&b.term))
}

/// splitmix64's finalizer, deriving the filter's probe stride from a hash.
fn mix(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Term hashing: a random key in production, a fixed seed in tests so a
/// property-test failure replays from its checked-in seed.
enum TermHasher {
    Random(RandomState),
    #[cfg(test)]
    Fixed(u64),
}

impl TermHasher {
    fn hash(&self, term: &[u8]) -> u64 {
        match self {
            Self::Random(state) => state.hash_one(term),
            #[cfg(test)]
            Self::Fixed(seed) => {
                let mut h = 0xcbf2_9ce4_8422_2325 ^ mix(*seed);
                for &b in term {
                    h ^= u64::from(b);
                    h = h.wrapping_mul(0x0000_0100_0000_01b3);
                }
                mix(h ^ term.len() as u64)
            }
        }
    }
}

/// The evicted-term filter: a fixed-size bloom over term hashes.
struct EvictedFilter {
    words: Vec<u64>,
    bits: u64,
}

impl EvictedFilter {
    fn new(share: u64) -> Result<Self, CountIndexError> {
        let words = usize::try_from(share / FILTER_SHARE_DIVISOR / 8)
            .map_err(|_| CountIndexError::ShareTooLarge(share))?
            .max(1);
        Ok(Self {
            words: vec![0; words],
            bits: words as u64 * 64,
        })
    }

    fn bytes(&self) -> u64 {
        self.words.capacity() as u64 * 8
    }

    fn probes(bits: u64, hash: u64) -> impl Iterator<Item = (usize, u64)> {
        let stride = mix(hash) | 1;
        (0..FILTER_HASHES).map(move |i| {
            let bit = hash.wrapping_add(i.wrapping_mul(stride)) % bits;
            ((bit / 64) as usize, 1u64 << (bit % 64))
        })
    }

    fn insert(&mut self, hash: u64) {
        for (word, mask) in Self::probes(self.bits, hash) {
            if let Some(w) = self.words.get_mut(word) {
                *w |= mask;
            }
        }
    }

    fn holds(&self, hash: u64) -> bool {
        Self::probes(self.bits, hash)
            .all(|(word, mask)| self.words.get(word).is_some_and(|w| w & mask != 0))
    }
}

/// One staged term of the open block.
struct StagedTerm {
    hash: u64,
    /// Its bytes in `StagedPart::term_bytes`.
    start: u32,
    len: u32,
    /// Rows of the open block holding it so far.
    rows: u32,
    /// The open block's row that last counted it, for per-row dedup.
    last_row: u32,
}

/// The per-block distinct-term row counts of one encode of a part, held
/// beside its bytes until the part closes (decision 7, "Counts follow the
/// bytes that are PUT"). Created by [`CountIndexBuilder::stage_part`]; every
/// byte it holds is reserved from that builder's share. See "Staging a part"
/// on [`CountIndexBuilder`].
pub struct StagedPart {
    owner: u64,
    /// Bytes this part has reserved from its builder: always its heap bytes.
    reserved: u64,
    blocks: u32,
    open: bool,
    rows_in_block: u32,
    abandoned: bool,
    /// Each closed block: rows, term count, then per term its length, its
    /// bytes and its rows, as varints and bytes.
    closed: Vec<Box<[u8]>>,
    /// The open block's distinct terms, in first-appearance order.
    terms: Vec<StagedTerm>,
    term_bytes: Vec<u8>,
    /// Open-addressed linear-probe index into `terms`; length a power of two,
    /// at most three quarters full.
    index: Vec<u32>,
}

impl StagedPart {
    /// Blocks staged so far, the open one included.
    pub fn blocks(&self) -> u64 {
        u64::from(self.blocks)
    }

    /// Whether a block is open: begun and not ended.
    pub fn has_open_block(&self) -> bool {
        self.open
    }

    /// Whether the part was staged by a builder that had abandoned the index,
    /// or abandoned it while staging; such a part keeps no blocks.
    pub fn is_abandoned(&self) -> bool {
        self.abandoned
    }

    /// The rows of each closed block, in staging order, read from its staged
    /// counts: `None` for a block whose staged bytes do not decode. Once the
    /// part or its builder abandons the index, no later block is kept, so the
    /// rows then cover fewer blocks than [`Self::blocks`] counts.
    pub fn closed_block_rows(&self) -> impl Iterator<Item = Option<u32>> + '_ {
        self.closed.iter().map(|block| {
            let mut pos = 0;
            get_uvarint(block, &mut pos)
                .ok()
                .and_then(|rows| u32::try_from(rows).ok())
        })
    }

    /// Heap bytes the part holds, from its allocations' capacities.
    pub fn heap_bytes(&self) -> u64 {
        self.closed.capacity() as u64 * size_of::<Box<[u8]>>() as u64
            + self.closed.iter().map(|b| b.len() as u64).sum::<u64>()
            + self.terms.capacity() as u64 * size_of::<StagedTerm>() as u64
            + self.term_bytes.capacity() as u64
            + self.index.capacity() as u64 * INDEX_SLOT_BYTES
    }

    fn term(&self, t: &StagedTerm) -> &[u8] {
        let start = t.start as usize;
        self.term_bytes
            .get(start..start + t.len as usize)
            .unwrap_or_default()
    }

    fn find(&self, term: &[u8], hash: u64) -> Option<usize> {
        let mask = self.index.len().checked_sub(1)?;
        let mut slot = hash as usize & mask;
        loop {
            let v = *self.index.get(slot)?;
            if v == EMPTY {
                return None;
            }
            let t = self.terms.get(v as usize)?;
            if t.hash == hash && self.term(t) == term {
                return Some(v as usize);
            }
            slot = (slot + 1) & mask;
        }
    }

    fn index_insert(&mut self, hash: u64, value: u32) {
        let Some(mask) = self.index.len().checked_sub(1) else {
            return;
        };
        let mut slot = hash as usize & mask;
        while let Some(v) = self.index.get_mut(slot) {
            if *v == EMPTY {
                *v = value;
                return;
            }
            slot = (slot + 1) & mask;
        }
    }

    /// Frees every buffer; the caller releases the reservation.
    fn free(&mut self) {
        self.closed = Vec::new();
        self.terms = Vec::new();
        self.term_bytes = Vec::new();
        self.index = Vec::new();
    }
}

/// Builds one output's count index, or one level-2 worker's part of it, in
/// one pass inside `share_bytes`.
///
/// `accounted_bytes()` covers every allocation the builder holds between
/// calls: the evicted-term filter, the hash index, the entry slab, a `u32`
/// of eviction scratch per slab slot, and each tracked term's bytes and
/// closed-block count stream. `reserved_bytes()` is the bytes its staged
/// parts hold plus the bytes its caller reserved for memory the index adds
/// elsewhere ([`reserve_external`](Self::reserve_external)). Each growth of
/// either is checked against the share before it
/// happens, with the old and new allocation both counted, and any call that
/// leaves their sum above the share evicts before it returns; so
/// `accounted_bytes() + reserved_bytes()` is at most the share after every
/// call. The allocator's own overhead is not counted.
///
/// # Staging a part
///
/// Every encode of a final part stages its per-block counts beside its bytes
/// (decision 7, "Counts follow the bytes that are PUT"):
///
/// 1. [`stage_part`](Self::stage_part) returns an empty [`StagedPart`].
/// 2. For each block of the encode: [`stage_begin_block`](Self::stage_begin_block),
///    one [`stage_row`](Self::stage_row) per row, then
///    [`stage_end_block`](Self::stage_end_block). The part records each
///    block's distinct terms in first-appearance order with their row
///    counts. Its bytes are reserved from this builder's share as they grow,
///    and making room may evict tracked terms. Staged counts are never
///    evicted.
/// 3. When the part closes with this encode's bytes,
///    [`commit_staged`](Self::commit_staged) applies its blocks as the
///    builder's next blocks, as if their rows had been fed in order through
///    `add_row`: a term is admitted at its first staged block, under the same
///    filter, admission and eviction rules. Each block's reservation is
///    released once it is applied. When the encode is not the one PUT,
///    [`discard_staged`](Self::discard_staged) releases the whole
///    reservation at once.
///
/// A staged part must reach `commit_staged` or `discard_staged` on the
/// builder that made it; dropping it otherwise leaves its bytes reserved.
///
/// When reserving more staged bytes leaves no room after evicting every
/// tracked term, the stage call returns
/// `Abandoned(AbandonCause::StagingOverflow)` and the builder abandons the
/// index for the whole output: it frees its table and filter and that part's
/// staged bytes, and the output of [`finish`](Self::finish) or
/// [`merge_workers`] is marked abandoned with no terms. Every later call on
/// the builder or the part succeeds and only counts blocks and rows, so the
/// caller can keep driving the same calls.
pub struct CountIndexBuilder {
    id: u64,
    share: u64,
    tokenizer: TokenizerId,
    hasher: TermHasher,
    slab: Vec<Entry>,
    /// Open-addressed linear-probe index into `slab`; length a power of two,
    /// at most three quarters full.
    index: Vec<u32>,
    filter: EvictedFilter,
    heap_bytes: u64,
    /// Bytes held by this builder's staged parts, plus `external`.
    reserved: u64,
    /// Bytes reserved through [`Self::reserve_external`].
    external: u64,
    blocks: u32,
    open: bool,
    rows_in_block: u32,
    row: u64,
    evictions: u64,
    room_refusals: u64,
    refusals: u64,
    peak: u64,
    abandoned: bool,
    /// Why, once `abandoned` is set.
    abandon_cause: AbandonCause,
}

impl CountIndexBuilder {
    /// A builder bounded by `share_bytes`, stamping `tokenizer` (normally
    /// [`TOKENIZER_ID`](crate::tokenizer::TOKENIZER_ID)). One fifth of the
    /// share goes to the evicted-term filter at once.
    pub fn new(share_bytes: u64, tokenizer: TokenizerId) -> Result<Self, CountIndexError> {
        Self::with_hasher(
            share_bytes,
            tokenizer,
            TermHasher::Random(RandomState::new()),
        )
    }

    /// A builder whose term hashes depend only on `seed`.
    #[cfg(test)]
    fn with_seed(
        share_bytes: u64,
        tokenizer: TokenizerId,
        seed: u64,
    ) -> Result<Self, CountIndexError> {
        Self::with_hasher(share_bytes, tokenizer, TermHasher::Fixed(seed))
    }

    fn with_hasher(
        share_bytes: u64,
        tokenizer: TokenizerId,
        hasher: TermHasher,
    ) -> Result<Self, CountIndexError> {
        if share_bytes < MIN_SHARE_BYTES {
            return Err(CountIndexError::ShareTooSmall(share_bytes));
        }
        let filter = EvictedFilter::new(share_bytes)?;
        let mut builder = Self {
            id: NEXT_BUILDER_ID.fetch_add(1, AtomicOrdering::Relaxed),
            share: share_bytes,
            tokenizer,
            hasher,
            slab: Vec::new(),
            index: Vec::new(),
            filter,
            heap_bytes: 0,
            reserved: 0,
            external: 0,
            blocks: 0,
            open: false,
            rows_in_block: 0,
            row: 0,
            evictions: 0,
            room_refusals: 0,
            refusals: 0,
            peak: 0,
            abandoned: false,
            abandon_cause: AbandonCause::StagingOverflow,
        };
        builder.note_peak(0);
        Ok(builder)
    }

    pub fn share_bytes(&self) -> u64 {
        self.share
    }

    /// Bytes the builder holds now; see the type's doc for what is counted.
    pub fn accounted_bytes(&self) -> u64 {
        self.filter.bytes() + self.fixed_table_bytes() + self.heap_bytes
    }

    /// Bytes this builder's outstanding staged parts hold, plus
    /// [`Self::external_bytes`].
    pub fn reserved_bytes(&self) -> u64 {
        self.reserved
    }

    /// Bytes reserved through [`Self::reserve_external`] and not released.
    pub fn external_bytes(&self) -> u64 {
        self.external
    }

    /// Whether the builder has abandoned the output's index.
    pub fn is_abandoned(&self) -> bool {
        self.abandoned
    }

    /// Reserves `bytes` from the share for memory the index adds outside this
    /// builder: a caller allocates it only after this returns `Ok`, and
    /// releases it with [`Self::release_external`] once freed. The bytes
    /// count as reserved, so `accounted_bytes() + reserved_bytes()` stays at
    /// most the share. Making room may evict tracked terms. When it cannot,
    /// the builder abandons the index as a staged part's overflow does and
    /// nothing is reserved; an abandoned builder reserves nothing more.
    pub fn reserve_external(&mut self, bytes: u64) -> Result<(), CountIndexError> {
        if self.abandoned {
            return Err(CountIndexError::Abandoned(self.abandon_cause));
        }
        if let Err(e) = self.make_staging_room(bytes) {
            self.abandon();
            return Err(e);
        }
        self.reserved += bytes;
        self.external += bytes;
        self.note_peak(0);
        Ok(())
    }

    /// Releases bytes [`Self::reserve_external`] reserved, at most all of
    /// them.
    pub fn release_external(&mut self, bytes: u64) {
        let bytes = bytes.min(self.external);
        self.external -= bytes;
        self.reserved = self.reserved.saturating_sub(bytes);
    }

    /// Abandons the output's index for `cause`, freeing the table and the
    /// filter; a builder already abandoned keeps its first cause. Blocks and
    /// rows are still counted, as after a staging overflow.
    pub fn abandon_with(&mut self, cause: AbandonCause) {
        if !self.abandoned {
            self.abandon_cause = cause;
        }
        self.release();
        self.abandoned = true;
    }

    /// Blocks begun so far.
    pub fn blocks(&self) -> u64 {
        u64::from(self.blocks)
    }

    pub fn begin_block(&mut self) -> Result<(), CountIndexError> {
        if self.open {
            return Err(CountIndexError::BlockOpen);
        }
        if self.blocks == u32::MAX - 1 {
            return Err(CountIndexError::TooManyBlocks);
        }
        self.blocks += 1;
        self.open = true;
        self.rows_in_block = 0;
        Ok(())
    }

    /// Counts one row of the open block: once for each distinct token in
    /// `tokens`, however often it repeats.
    pub fn add_row<I>(&mut self, tokens: I) -> Result<(), CountIndexError>
    where
        I: IntoIterator,
        I::Item: AsRef<[u8]>,
    {
        if !self.open {
            return Err(CountIndexError::NoOpenBlock);
        }
        self.rows_in_block = self
            .rows_in_block
            .checked_add(1)
            .ok_or(CountIndexError::TooManyRowsInBlock)?;
        self.row = self
            .row
            .checked_add(1)
            .ok_or(CountIndexError::TooManyRows)?;
        if self.abandoned {
            return Ok(());
        }
        let block = self.blocks - 1;
        for token in tokens {
            self.count(token.as_ref(), 1, block);
        }
        Ok(())
    }

    pub fn end_block(&mut self) -> Result<(), CountIndexError> {
        if !self.open {
            return Err(CountIndexError::NoOpenBlock);
        }
        self.open = false;
        Ok(())
    }

    /// An empty staged part for one encode of a part; it reserves nothing
    /// until it grows.
    pub fn stage_part(&mut self) -> StagedPart {
        StagedPart {
            owner: self.id,
            reserved: 0,
            blocks: 0,
            open: false,
            rows_in_block: 0,
            abandoned: self.abandoned,
            closed: Vec::new(),
            terms: Vec::new(),
            term_bytes: Vec::new(),
            index: Vec::new(),
        }
    }

    /// Opens the staged part's next block.
    pub fn stage_begin_block(&mut self, staged: &mut StagedPart) -> Result<(), CountIndexError> {
        self.check_owner(staged)?;
        if staged.open {
            return Err(CountIndexError::BlockOpen);
        }
        if staged.blocks == u32::MAX - 1 {
            return Err(CountIndexError::TooManyBlocks);
        }
        staged.blocks += 1;
        staged.open = true;
        staged.rows_in_block = 0;
        Ok(())
    }

    /// Stages one row of the part's open block: once for each distinct token
    /// in `tokens`, however often it repeats.
    pub fn stage_row<I>(
        &mut self,
        staged: &mut StagedPart,
        tokens: I,
    ) -> Result<(), CountIndexError>
    where
        I: IntoIterator,
        I::Item: AsRef<[u8]>,
    {
        self.check_owner(staged)?;
        if !staged.open {
            return Err(CountIndexError::NoOpenBlock);
        }
        staged.rows_in_block = staged
            .rows_in_block
            .checked_add(1)
            .ok_or(CountIndexError::TooManyRowsInBlock)?;
        if staged.abandoned || self.abandoned {
            return Ok(());
        }
        let row = staged.rows_in_block;
        for token in tokens {
            if let Err(e) = self.stage_token(staged, token.as_ref(), row) {
                self.abandon_staged(staged);
                return Err(e);
            }
        }
        Ok(())
    }

    /// Closes the part's open block, keeping its counts until commit.
    pub fn stage_end_block(&mut self, staged: &mut StagedPart) -> Result<(), CountIndexError> {
        self.check_owner(staged)?;
        if !staged.open {
            return Err(CountIndexError::NoOpenBlock);
        }
        staged.open = false;
        if staged.abandoned || self.abandoned {
            return Ok(());
        }
        let closed = self.stage_close_block(staged);
        if closed.is_err() {
            self.abandon_staged(staged);
        }
        closed
    }

    /// Applies a staged part as the builder's next blocks; see "Staging a
    /// part". The part's blocks and the builder's must all be closed.
    pub fn commit_staged(&mut self, mut staged: StagedPart) -> Result<(), CountIndexError> {
        self.check_owner(&staged)?;
        if staged.open || self.open {
            self.release_staged(&mut staged);
            return Err(CountIndexError::BlockOpen);
        }
        let total = u64::from(self.blocks) + u64::from(staged.blocks);
        if total > u64::from(u32::MAX - 1) {
            self.release_staged(&mut staged);
            return Err(CountIndexError::TooManyBlocks);
        }
        let open_buffers = staged.heap_bytes()
            - staged.closed.capacity() as u64 * size_of::<Box<[u8]>>() as u64
            - staged.closed.iter().map(|b| b.len() as u64).sum::<u64>();
        staged.terms = Vec::new();
        staged.term_bytes = Vec::new();
        staged.index = Vec::new();
        self.unreserve(&mut staged, open_buffers);
        if self.abandoned || staged.abandoned {
            self.blocks = total as u32;
            self.release_staged(&mut staged);
            return Ok(());
        }
        let blocks = take(&mut staged.closed);
        let outer = blocks.capacity() as u64 * size_of::<Box<[u8]>>() as u64;
        let mut result = Ok(());
        for data in blocks {
            if result.is_ok() {
                result = self.apply_staged_block(&data);
                if result.is_err() {
                    self.abandon();
                }
            } else {
                self.blocks += 1;
            }
            let len = data.len() as u64;
            drop(data);
            self.unreserve(&mut staged, len);
        }
        self.unreserve(&mut staged, outer);
        result
    }

    /// Releases a staged part's whole reservation at once, for an encode
    /// whose bytes are not PUT.
    pub fn discard_staged(&mut self, mut staged: StagedPart) -> Result<(), CountIndexError> {
        self.check_owner(&staged)?;
        self.release_staged(&mut staged);
        Ok(())
    }

    /// Selects CI(1/16, 4,096) among the tracked terms over `total_blocks`,
    /// which must equal the blocks this builder saw. The selection is the
    /// merge of this one builder; `merge_budget` is as for [`merge_workers`].
    pub fn finish(
        self,
        total_blocks: u64,
        merge_budget: u64,
    ) -> Result<CountIndexOutput, CountIndexError> {
        let worker = self.finish_worker()?;
        if worker.blocks() != total_blocks {
            return Err(CountIndexError::BlockCountMismatch {
                built: worker.blocks(),
                given: total_blocks,
            });
        }
        merge_workers(vec![worker], &[0], merge_budget)
    }

    /// Ends a level-2 worker's builder for [`merge_workers`].
    pub fn finish_worker(self) -> Result<WorkerResult, CountIndexError> {
        if self.open {
            return Err(CountIndexError::BlockOpen);
        }
        Ok(WorkerResult { builder: self })
    }

    fn used(&self) -> u64 {
        self.accounted_bytes().saturating_add(self.reserved)
    }

    fn fixed_table_bytes(&self) -> u64 {
        self.index.capacity() as u64 * INDEX_SLOT_BYTES
            + self.slab.capacity() as u64 * SLAB_SLOT_BYTES
    }

    fn note_peak(&mut self, transient: u64) {
        self.peak = self.peak.max(self.used().saturating_add(transient));
    }

    fn check_owner(&self, staged: &StagedPart) -> Result<(), CountIndexError> {
        if staged.owner == self.id {
            Ok(())
        } else {
            Err(CountIndexError::ForeignStage)
        }
    }

    /// Frees the table and the filter.
    fn release(&mut self) {
        self.slab = Vec::new();
        self.index = Vec::new();
        self.filter.words = Vec::new();
        self.heap_bytes = 0;
    }

    fn abandon(&mut self) {
        self.abandon_with(AbandonCause::StagingOverflow);
    }

    fn abandon_staged(&mut self, staged: &mut StagedPart) {
        self.release_staged(staged);
        staged.abandoned = true;
        self.abandon();
    }

    fn unreserve(&mut self, staged: &mut StagedPart, bytes: u64) {
        self.reserved = self.reserved.saturating_sub(bytes);
        staged.reserved = staged.reserved.saturating_sub(bytes);
    }

    fn release_staged(&mut self, staged: &mut StagedPart) {
        staged.free();
        let bytes = staged.reserved;
        self.unreserve(staged, bytes);
    }

    /// Makes room for `need` more staged bytes, evicting tracked terms if
    /// that is what it takes.
    fn make_staging_room(&mut self, need: u64) -> Result<(), CountIndexError> {
        if self.used().saturating_add(need) > self.share {
            self.evict_to_low_water(need, false);
        }
        if self.used().saturating_add(need) > self.share {
            return Err(CountIndexError::Abandoned(AbandonCause::StagingOverflow));
        }
        Ok(())
    }

    /// Grows a staged buffer to hold `additional` more elements, reserving
    /// the new allocation (with the old one still counted) first.
    fn stage_grow<T>(
        &mut self,
        part_reserved: &mut u64,
        v: &mut Vec<T>,
        additional: usize,
    ) -> Result<(), CountIndexError> {
        let overflow = CountIndexError::Abandoned(AbandonCause::StagingOverflow);
        let need = v.len().checked_add(additional).ok_or(overflow.clone())?;
        let old = v.capacity();
        if need <= old {
            return Ok(());
        }
        let size = size_of::<T>() as u64;
        let doubled = old.saturating_mul(2).max(MIN_STAGED).max(need);
        let cap = if self
            .used()
            .saturating_add((doubled as u64).saturating_mul(size))
            <= self.share
        {
            doubled
        } else {
            need
        };
        let bytes = (cap as u64).saturating_mul(size);
        self.make_staging_room(bytes)?;
        self.note_peak(bytes);
        v.try_reserve_exact(cap - v.len()).map_err(|_| overflow)?;
        let grown = v.capacity() as u64 * size - old as u64 * size;
        self.reserved += grown;
        *part_reserved += grown;
        Ok(())
    }

    fn stage_token(
        &mut self,
        staged: &mut StagedPart,
        term: &[u8],
        row: u32,
    ) -> Result<(), CountIndexError> {
        let overflow = CountIndexError::Abandoned(AbandonCause::StagingOverflow);
        let hash = self.hasher.hash(term);
        if let Some(t) = staged
            .find(term, hash)
            .and_then(|i| staged.terms.get_mut(i))
        {
            if t.last_row != row {
                t.last_row = row;
                t.rows += 1;
            }
            return Ok(());
        }
        let len = u32::try_from(term.len()).map_err(|_| overflow.clone())?;
        let start = u32::try_from(staged.term_bytes.len()).map_err(|_| overflow.clone())?;
        start.checked_add(len).ok_or(overflow.clone())?;
        let idx = u32::try_from(staged.terms.len())
            .ok()
            .filter(|&i| i < EMPTY)
            .ok_or(overflow)?;
        self.stage_grow(&mut staged.reserved, &mut staged.terms, 1)?;
        self.stage_grow(&mut staged.reserved, &mut staged.term_bytes, term.len())?;
        if (staged.terms.len() + 1) * 4 > staged.index.len() * 3 {
            self.stage_grow_index(staged)?;
        }
        staged.term_bytes.extend_from_slice(term);
        staged.terms.push(StagedTerm {
            hash,
            start,
            len,
            rows: 1,
            last_row: row,
        });
        staged.index_insert(hash, idx);
        Ok(())
    }

    fn stage_grow_index(&mut self, staged: &mut StagedPart) -> Result<(), CountIndexError> {
        let overflow = CountIndexError::Abandoned(AbandonCause::StagingOverflow);
        let mut slots = staged.index.len().max(MIN_INDEX);
        while (staged.terms.len() + 1).saturating_mul(4) > slots.saturating_mul(3) {
            slots = slots.checked_mul(2).ok_or(overflow.clone())?;
        }
        let bytes = slots as u64 * INDEX_SLOT_BYTES;
        self.make_staging_room(bytes)?;
        self.note_peak(bytes);
        let mut index = Vec::new();
        index.try_reserve_exact(slots).map_err(|_| overflow)?;
        index.resize(slots, EMPTY);
        let new = index.capacity() as u64 * INDEX_SLOT_BYTES;
        let old = staged.index.capacity() as u64 * INDEX_SLOT_BYTES;
        staged.index = index;
        for i in 0..staged.terms.len() {
            let hash = staged.terms.get(i).map_or(0, |t| t.hash);
            staged.index_insert(hash, i as u32);
        }
        self.reserved = self.reserved + new - old;
        staged.reserved = staged.reserved + new - old;
        Ok(())
    }

    fn stage_close_block(&mut self, staged: &mut StagedPart) -> Result<(), CountIndexError> {
        let overflow = CountIndexError::Abandoned(AbandonCause::StagingOverflow);
        let mut size =
            uvarint_len(u64::from(staged.rows_in_block)) + uvarint_len(staged.terms.len() as u64);
        for t in &staged.terms {
            size += uvarint_len(u64::from(t.len)) + t.len as usize + uvarint_len(u64::from(t.rows));
        }
        self.stage_grow(&mut staged.reserved, &mut staged.closed, 1)?;
        self.make_staging_room(size as u64)?;
        self.note_peak(size as u64);
        let mut buf = Vec::new();
        buf.try_reserve_exact(size).map_err(|_| overflow)?;
        put_uvarint(&mut buf, u64::from(staged.rows_in_block));
        put_uvarint(&mut buf, staged.terms.len() as u64);
        for t in &staged.terms {
            put_uvarint(&mut buf, u64::from(t.len));
            buf.extend_from_slice(staged.term(t));
            put_uvarint(&mut buf, u64::from(t.rows));
        }
        let block = buf.into_boxed_slice();
        self.reserved += block.len() as u64;
        staged.reserved += block.len() as u64;
        staged.closed.push(block);
        staged.terms.clear();
        staged.term_bytes.clear();
        staged.index.fill(EMPTY);
        Ok(())
    }

    /// Applies one staged block as the builder's next block.
    fn apply_staged_block(&mut self, data: &[u8]) -> Result<(), CountIndexError> {
        let corrupt = |_| CountIndexError::CorruptStaged;
        let mut pos = 0;
        let rows = get_uvarint(data, &mut pos).map_err(corrupt)?;
        let rows = u32::try_from(rows).map_err(|_| CountIndexError::CorruptStaged)?;
        let n = get_uvarint(data, &mut pos).map_err(corrupt)?;
        self.blocks += 1;
        let block = self.blocks - 1;
        // A fresh row serial per staged block: each term occurs once in it.
        self.row = self
            .row
            .checked_add(u64::from(rows))
            .ok_or(CountIndexError::TooManyRows)?;
        for _ in 0..n {
            let len = get_uvarint(data, &mut pos).map_err(corrupt)?;
            let end = usize::try_from(len)
                .ok()
                .and_then(|l| pos.checked_add(l))
                .ok_or(CountIndexError::CorruptStaged)?;
            let term = data.get(pos..end).ok_or(CountIndexError::CorruptStaged)?;
            pos = end;
            let term_rows = get_uvarint(data, &mut pos).map_err(corrupt)?;
            let term_rows = u32::try_from(term_rows)
                .ok()
                .filter(|&r| r >= 1 && r <= rows)
                .ok_or(CountIndexError::CorruptStaged)?;
            self.count(term, term_rows, block);
        }
        if pos != data.len() {
            return Err(CountIndexError::CorruptStaged);
        }
        Ok(())
    }

    /// Counts `rows` rows of `block` holding `term`.
    fn count(&mut self, term: &[u8], rows: u32, block: u32) {
        let hash = self.hasher.hash(term);
        match self.find(term, hash) {
            Some(idx) => self.bump(idx, term, hash, rows, block),
            None if self.filter.holds(hash) => self.refusals += u64::from(rows),
            None => self.admit(term, hash, rows, block),
        }
        if self.used() > self.share {
            self.evict_to_low_water(0, false);
        }
    }

    fn find(&self, term: &[u8], hash: u64) -> Option<usize> {
        let mask = self.index.len().checked_sub(1)?;
        let mut slot = hash as usize & mask;
        loop {
            let v = *self.index.get(slot)?;
            if v == EMPTY {
                return None;
            }
            let e = self.slab.get(v as usize)?;
            if e.hash == hash && *e.term == *term {
                return Some(v as usize);
            }
            slot = (slot + 1) & mask;
        }
    }

    fn slot_holding(&self, value: u32, hash: u64) -> Option<usize> {
        let mask = self.index.len().checked_sub(1)?;
        let mut slot = hash as usize & mask;
        loop {
            let v = *self.index.get(slot)?;
            if v == value {
                return Some(slot);
            }
            if v == EMPTY {
                return None;
            }
            slot = (slot + 1) & mask;
        }
    }

    fn index_insert(&mut self, hash: u64, value: u32) {
        let Some(mask) = self.index.len().checked_sub(1) else {
            return;
        };
        let mut slot = hash as usize & mask;
        while let Some(v) = self.index.get_mut(slot) {
            if *v == EMPTY {
                *v = value;
                return;
            }
            slot = (slot + 1) & mask;
        }
    }

    /// Backward-shift deletion: linear probing keeps no tombstones.
    fn index_remove(&mut self, slot: usize) {
        let Some(mask) = self.index.len().checked_sub(1) else {
            return;
        };
        let mut hole = slot;
        let mut j = slot;
        loop {
            j = (j + 1) & mask;
            let v = match self.index.get(j) {
                Some(&v) if v != EMPTY => v,
                _ => break,
            };
            let home = self
                .slab
                .get(v as usize)
                .map_or(j, |e| e.hash as usize & mask);
            if (j.wrapping_sub(home) & mask) >= (j.wrapping_sub(hole) & mask) {
                if let Some(h) = self.index.get_mut(hole) {
                    *h = v;
                }
                hole = j;
            }
        }
        if let Some(h) = self.index.get_mut(hole) {
            *h = EMPTY;
        }
    }

    fn rebuild_index(&mut self, slots: usize) -> bool {
        let mut index = Vec::new();
        if index.try_reserve_exact(slots).is_err() {
            return false;
        }
        index.resize(slots, EMPTY);
        self.index = index;
        for i in 0..self.slab.len() {
            let hash = self.slab.get(i).map_or(0, |e| e.hash);
            self.index_insert(hash, i as u32);
        }
        true
    }

    fn has_slot(&self, len: usize) -> bool {
        len < self.slab.capacity() && (len + 1) * 4 <= self.index.len() * 3
    }

    fn fits(&self, need: u64, slot: bool) -> bool {
        self.used().saturating_add(need) <= self.share && (!slot || self.has_slot(self.slab.len()))
    }

    fn make_room(&mut self, need: u64, slot: bool) -> bool {
        if !self.fits(need, slot) {
            self.evict_to_low_water(need, slot);
        }
        self.fits(need, slot)
    }

    fn bump(&mut self, idx: usize, term: &[u8], hash: u64, rows: u32, block: u32) {
        let row = self.row;
        let Some(e) = self.slab.get_mut(idx) else {
            return;
        };
        if e.last_row == row {
            return;
        }
        e.last_row = row;
        e.rows_total += u64::from(rows);
        if e.cur_block == block {
            // add_row counts at most one per row of this block, and rows per
            // block are bounded by u32; a staged block counts each term once.
            e.cur_count = e.cur_count.saturating_add(rows);
            return;
        }
        let mut idx = idx;
        let len = e.closed.len();
        let old = e.closed.capacity();
        if len + MAX_PAIR_BYTES > old {
            let new = old
                .saturating_mul(2)
                .max(MIN_CLOSED)
                .max(len + MAX_PAIR_BYTES);
            let grown = self.make_room(new as u64, false);
            match self.find(term, hash) {
                Some(i) => idx = i,
                None => return,
            }
            if grown {
                // The old stream stays allocated until the new one is filled.
                self.note_peak(new as u64);
            }
            let reserved = grown
                && self
                    .slab
                    .get_mut(idx)
                    .is_some_and(|e| e.closed.try_reserve_exact(new - len).is_ok());
            if !reserved {
                self.evict_index(idx);
                return;
            }
            let cap = self.slab.get(idx).map_or(old, |e| e.closed.capacity());
            self.heap_bytes += (cap - old) as u64;
        }
        if let Some(e) = self.slab.get_mut(idx) {
            let gap = if e.closed.is_empty() {
                e.cur_block - e.first_block
            } else {
                e.cur_block - e.prev_block - 1
            };
            put_uvarint(&mut e.closed, u64::from(gap));
            put_uvarint(&mut e.closed, u64::from(e.cur_count - 1));
            e.prev_block = e.cur_block;
            e.cur_block = block;
            e.cur_count = rows;
            e.df += 1;
        }
        self.note_peak(0);
    }

    fn admit(&mut self, term: &[u8], hash: u64, rows: u32, block: u32) {
        let cost = term.len() as u64;
        if !self.has_slot(self.slab.len()) {
            self.try_grow(cost);
        }
        if !self.make_room(cost, true) {
            self.filter.insert(hash);
            self.room_refusals += 1;
            return;
        }
        let entry = Entry {
            term: term.into(),
            hash,
            rows_total: u64::from(rows),
            last_row: self.row,
            df: 1,
            first_block: block,
            prev_block: block,
            cur_block: block,
            cur_count: rows,
            closed: Vec::new(),
        };
        self.heap_bytes += entry_heap_bytes(&entry);
        let idx = self.slab.len() as u32;
        self.slab.push(entry);
        self.index_insert(hash, idx);
        self.note_peak(0);
    }

    /// Doubles the slab (and the index with it) when the share allows both
    /// allocations at once and the table's slots stay within
    /// [`TABLE_FIXED_PERCENT`].
    fn try_grow(&mut self, cost: u64) {
        let len = self.slab.len();
        let cap = self.slab.capacity();
        let new_cap = if len < cap {
            cap
        } else {
            cap.saturating_mul(2).clamp(MIN_SLAB, MAX_SLAB)
        };
        let mut new_index = self.index.len().max(MIN_INDEX);
        while new_index.saturating_mul(3) < new_cap.saturating_mul(4) {
            new_index = new_index.saturating_mul(2);
        }
        if new_cap <= len {
            return;
        }
        let slab_bytes = new_cap as u64 * SLAB_SLOT_BYTES;
        let index_bytes = new_index as u64 * INDEX_SLOT_BYTES;
        let mut transient = 0;
        if new_cap > cap {
            transient += slab_bytes;
        }
        if new_index > self.index.len() {
            transient += index_bytes;
        }
        let room = self.share.saturating_sub(self.filter.bytes());
        let fixed_limit = (u128::from(room) * u128::from(TABLE_FIXED_PERCENT) / 100) as u64;
        if slab_bytes + index_bytes > fixed_limit || self.used() + transient + cost > self.share {
            return;
        }
        self.note_peak(transient);
        if new_cap > cap && self.slab.try_reserve_exact(new_cap - len).is_err() {
            return;
        }
        if new_index > self.index.len() {
            self.rebuild_index(new_index);
        }
    }

    /// Evicts the lowest-density tracked terms until the low-water mark holds
    /// and `need` more bytes (and a free slot, when `slot`) fit.
    fn evict_to_low_water(&mut self, need: u64, slot: bool) {
        let fixed = self.filter.bytes() + self.fixed_table_bytes() + self.reserved;
        let room = self.share.saturating_sub(fixed);
        let heap_target = (u128::from(room) * u128::from(LOW_WATER_PERCENT) / 100) as u64;
        let len_target =
            (self.slab.capacity() as u128 * u128::from(LOW_WATER_PERCENT) / 100) as usize;
        let now = self.blocks.saturating_sub(1);
        let mut order: Vec<u32> = (0..self.slab.len() as u32).collect();
        let slab = &self.slab;
        order.sort_unstable_by(
            |&a, &b| match (slab.get(a as usize), slab.get(b as usize)) {
                (Some(ea), Some(eb)) => eviction_cmp(ea, eb, now),
                _ => a.cmp(&b),
            },
        );
        let mut heap = self.heap_bytes;
        let mut len = slab.len();
        let mut doomed = 0;
        for &i in &order {
            let done = heap <= heap_target
                && len <= len_target
                && fixed.saturating_add(heap).saturating_add(need) <= self.share
                && (!slot || self.has_slot(len));
            if done {
                break;
            }
            heap -= slab.get(i as usize).map_or(0, entry_heap_bytes);
            len -= 1;
            doomed += 1;
        }
        order.truncate(doomed);
        // Highest index first, so each swap_remove moves an entry that stays.
        order.sort_unstable_by(|a, b| b.cmp(a));
        for i in order {
            self.evict_index(i as usize);
        }
    }

    fn evict_index(&mut self, idx: usize) {
        let Some(hash) = self.slab.get(idx).map(|e| e.hash) else {
            return;
        };
        if let Some(slot) = self.slot_holding(idx as u32, hash) {
            self.index_remove(slot);
        }
        let e = self.slab.swap_remove(idx);
        self.heap_bytes -= entry_heap_bytes(&e);
        self.filter.insert(e.hash);
        self.evictions += 1;
        let moved_from = self.slab.len() as u32;
        if let Some(moved_hash) = self.slab.get(idx).map(|m| m.hash)
            && let Some(slot) = self.slot_holding(moved_from, moved_hash)
            && let Some(v) = self.index.get_mut(slot)
        {
            *v = idx as u32;
        }
    }

    fn lookup(&self, term: &[u8]) -> Lookup<'_> {
        let hash = self.hasher.hash(term);
        match self.find(term, hash).and_then(|i| self.slab.get(i)) {
            Some(e) => Lookup::Tracked(e),
            None if self.filter.holds(hash) => Lookup::Dropped,
            None => Lookup::Unseen,
        }
    }

    #[cfg(test)]
    fn is_tracked(&self, term: &[u8]) -> bool {
        self.find(term, self.hasher.hash(term)).is_some()
    }

    #[cfg(test)]
    fn recount_heap(&self) -> u64 {
        self.slab.iter().map(entry_heap_bytes).sum()
    }
}

enum Lookup<'a> {
    Tracked(&'a Entry),
    /// Not tracked, and the filter holds it: seen and stopped, or refused.
    Dropped,
    /// In neither the table nor the filter: never seen.
    Unseen,
}

/// One level-2 worker's finished builder, for [`merge_workers`].
pub struct WorkerResult {
    builder: CountIndexBuilder,
}

impl WorkerResult {
    /// Blocks the worker saw.
    pub fn blocks(&self) -> u64 {
        self.builder.blocks()
    }

    /// Bytes the worker's builder holds: accounted plus staged-reserved.
    pub fn held_bytes(&self) -> u64 {
        self.builder.used()
    }

    /// Whether the worker's builder abandoned the index.
    pub fn is_abandoned(&self) -> bool {
        self.builder.is_abandoned()
    }

    /// [`CountIndexBuilder::abandon_with`] on the finished worker, for a
    /// caller that finds its parts cannot be placed.
    pub fn abandon_with(&mut self, cause: AbandonCause) {
        self.builder.abandon_with(cause);
    }
}

/// A term the merge may select: owned by the first worker (in block order)
/// that tracks it.
#[derive(Clone, Copy)]
struct Candidate {
    df: u64,
    /// The owner's position in block order, and the term's slab index there.
    worker: u32,
    idx: u32,
    /// Workers tracking the term.
    trackers: u32,
}

/// The merge budget that always suffices for `workers` builders: the bytes
/// [`merge_workers`] allocates beyond what the workers hold, at most. It is
/// independent of the data: the block-order permutation, a candidate buffer
/// of `2 * CI_CAP` entries, and at most `CI_CAP` output terms with one
/// stream segment per worker each. Term bytes and count streams are moved
/// out of the workers, not copied.
pub fn merge_scratch_bytes(workers: usize) -> u64 {
    let w = workers as u64;
    let cap = CI_CAP as u64;
    w * size_of::<usize>() as u64
        + 2 * cap * size_of::<Candidate>() as u64
        + cap * (size_of::<IndexedTerm>() as u64 + w * size_of::<Segment>() as u64)
}

/// The merge's byte meter: the workers' held bytes plus what the merge
/// allocated, checked against `limit` before each allocation.
struct MergeMeter {
    limit: u64,
    own: u64,
    peak: u64,
}

impl MergeMeter {
    fn held(&self, parts: &[WorkerResult]) -> u64 {
        parts
            .iter()
            .map(WorkerResult::held_bytes)
            .sum::<u64>()
            .saturating_add(self.own)
    }

    /// Whether `bytes` more fit; records the peak they reach.
    fn charge(&mut self, parts: &[WorkerResult], bytes: u64) -> bool {
        let after = self.held(parts).saturating_add(bytes);
        if after > self.limit {
            return false;
        }
        self.peak = self.peak.max(after);
        true
    }
}

fn candidate_term<'a>(parts: &'a [WorkerResult], order: &[usize], c: &Candidate) -> &'a [u8] {
    order
        .get(c.worker as usize)
        .and_then(|&w| parts.get(w))
        .and_then(|p| p.builder.slab.get(c.idx as usize))
        .map_or(&[], |e| &e.term)
}

/// `df` descending, then term bytes ascending: the CI order.
fn candidate_cmp(
    parts: &[WorkerResult],
    order: &[usize],
    a: &Candidate,
    b: &Candidate,
) -> Ordering {
    b.df.cmp(&a.df)
        .then_with(|| candidate_term(parts, order, a).cmp(candidate_term(parts, order, b)))
}

/// Keeps the `k` first candidates in the CI order, in no particular order.
fn keep_best(cands: &mut Vec<Candidate>, parts: &[WorkerResult], order: &[usize], k: usize) {
    if cands.len() > k && k > 0 {
        cands.select_nth_unstable_by(k - 1, |a, b| candidate_cmp(parts, order, a, b));
        cands.truncate(k);
    }
}

/// Merges level-2 workers' builders into one output (decision 7, "Two-level
/// merges and parallel encodes").
///
/// `first_block_ordinals[i]` is the output block number of `parts[i]`'s first
/// block; the workers' block ranges must tile the output from block 0 with
/// no gap or overlap. A term is emitted only if every worker either tracked
/// it from its first occurrence there or never saw it (in neither its table
/// nor its filter), and a worker that never saw it counts zero in its
/// blocks. A worker that evicted or refused the term makes it unindexable.
/// CI(1/16, 4,096) is applied to the merged counts. If any worker abandoned
/// the index, the output is abandoned.
///
/// # Memory
///
/// The merge holds at most the workers' held bytes at the call (accounted
/// plus staged-reserved, so at most the sum of their shares) plus
/// `merge_budget`, and reports the most it held as
/// [`CountIndexStats::merge_peak_bytes`]. It walks the workers in block
/// order; each selected term's bytes and each worker's count stream for it
/// are moved into the output, never decoded or copied, and each worker's
/// table and filter are freed as soon as its pass ends. Before every
/// allocation the merge checks it against that bound; one that would pass
/// it abandons the output (`AbandonCause::MergeOverBudget`) instead, as does
/// a failed allocation. With a `merge_budget` of [`merge_scratch_bytes`] for
/// the worker count, no check fails.
pub fn merge_workers(
    mut parts: Vec<WorkerResult>,
    first_block_ordinals: &[u64],
    merge_budget: u64,
) -> Result<CountIndexOutput, CountIndexError> {
    if parts.is_empty() {
        return Err(CountIndexError::BadOrdinals("no workers".into()));
    }
    if parts.len() != first_block_ordinals.len() {
        return Err(CountIndexError::BadOrdinals(format!(
            "{} workers, {} ordinals",
            parts.len(),
            first_block_ordinals.len()
        )));
    }
    let start: u64 = parts.iter().map(WorkerResult::held_bytes).sum();
    let mut meter = MergeMeter {
        limit: start.saturating_add(merge_budget),
        own: 0,
        peak: start,
    };
    let mut stats = CountIndexStats {
        tokenizer: parts
            .first()
            .map(|p| p.builder.tokenizer)
            .ok_or_else(|| CountIndexError::BadOrdinals("no workers".into()))?,
        share_bytes: parts.iter().map(|p| p.builder.share).sum(),
        evictions: parts.iter().map(|p| p.builder.evictions).sum(),
        room_refusals: parts.iter().map(|p| p.builder.room_refusals).sum(),
        filter_refusals: parts.iter().map(|p| p.builder.refusals).sum(),
        peak_accounted_bytes: parts.iter().map(|p| p.builder.peak).sum(),
        merge_peak_bytes: start,
        merge_dropped: 0,
        passing_terms: 0,
    };
    if parts.iter().any(|p| p.builder.tokenizer != stats.tokenizer) {
        return Err(CountIndexError::TokenizerMismatch);
    }
    let total_blocks: u64 = parts.iter().map(WorkerResult::blocks).sum();
    let abandoned =
        |cause, parts: &mut Vec<WorkerResult>, meter: &MergeMeter, mut stats: CountIndexStats| {
            for p in parts.iter_mut() {
                p.builder.release();
            }
            stats.merge_peak_bytes = meter.peak;
            CountIndexOutput {
                total_blocks,
                terms: Vec::new(),
                stats,
                abandoned: Some(cause),
            }
        };

    let order_bytes = (parts.len() * size_of::<usize>()) as u64;
    if !meter.charge(&parts, order_bytes) {
        return Ok(abandoned(
            AbandonCause::MergeOverBudget,
            &mut parts,
            &meter,
            stats,
        ));
    }
    let mut order: Vec<usize> = (0..parts.len()).collect();
    meter.own += order_bytes;
    order.sort_by_key(|&i| {
        (
            first_block_ordinals.get(i).copied().unwrap_or(u64::MAX),
            parts.get(i).map_or(0, WorkerResult::blocks),
        )
    });
    let mut next = 0u64;
    for &i in &order {
        let ordinal = first_block_ordinals.get(i).copied().unwrap_or(u64::MAX);
        if ordinal != next {
            return Err(CountIndexError::BadOrdinals(format!(
                "a worker starts at block {ordinal}, expected {next}"
            )));
        }
        next += parts.get(i).map_or(0, WorkerResult::blocks);
    }
    if let Some(cause) = parts
        .iter()
        .find(|p| p.builder.abandoned)
        .map(|p| p.builder.abandon_cause)
    {
        return Ok(abandoned(cause, &mut parts, &meter, stats));
    }

    // Selection: every tracked term once, at its owner, with no allocation
    // beyond a candidate buffer of fixed size.
    let cand_cap = 2 * CI_CAP;
    let cand_bytes = (cand_cap * size_of::<Candidate>()) as u64;
    let mut cands: Vec<Candidate> = Vec::new();
    if !meter.charge(&parts, cand_bytes) || cands.try_reserve_exact(cand_cap).is_err() {
        return Ok(abandoned(
            AbandonCause::MergeOverBudget,
            &mut parts,
            &meter,
            stats,
        ));
    }
    meter.own += cand_bytes;
    for (pos, &wi) in order.iter().enumerate() {
        let Some(w) = parts.get(wi) else { continue };
        for (idx, e) in w.builder.slab.iter().enumerate() {
            let (mut df, mut trackers) = (u64::from(e.df), 1u32);
            let (mut owner, mut eligible) = (true, true);
            for (pos2, &wj) in order.iter().enumerate() {
                if pos2 == pos {
                    continue;
                }
                if pos2 > pos && !eligible {
                    break;
                }
                let Some(other) = parts.get(wj) else { continue };
                match other.builder.lookup(&e.term) {
                    Lookup::Tracked(_) if pos2 < pos => {
                        owner = false;
                        break;
                    }
                    Lookup::Tracked(f) => {
                        df += u64::from(f.df);
                        trackers += 1;
                    }
                    Lookup::Dropped => eligible = false,
                    Lookup::Unseen => {}
                }
            }
            if !owner {
                continue;
            }
            if !eligible {
                stats.merge_dropped += 1;
                continue;
            }
            if df.saturating_mul(CI_DIVISOR) <= total_blocks {
                continue;
            }
            stats.passing_terms += 1;
            if cands.len() == cands.capacity() {
                keep_best(&mut cands, &parts, &order, CI_CAP);
            }
            cands.push(Candidate {
                df,
                worker: pos as u32,
                idx: idx as u32,
                trackers,
            });
        }
    }
    keep_best(&mut cands, &parts, &order, CI_CAP);
    cands.sort_unstable_by(|a, b| {
        candidate_term(&parts, &order, a).cmp(candidate_term(&parts, &order, b))
    });

    // Output: the selected terms, each with one segment slot per tracker.
    let out_bytes = cands.len() as u64 * size_of::<IndexedTerm>() as u64
        + cands
            .iter()
            .map(|c| u64::from(c.trackers) * size_of::<Segment>() as u64)
            .sum::<u64>();
    if !meter.charge(&parts, out_bytes) {
        return Ok(abandoned(
            AbandonCause::MergeOverBudget,
            &mut parts,
            &meter,
            stats,
        ));
    }
    let mut terms: Vec<IndexedTerm> = Vec::new();
    let reserved = terms.try_reserve_exact(cands.len()).is_ok()
        && cands.iter().all(|c| {
            let mut segments = Vec::new();
            let ok = segments.try_reserve_exact(c.trackers as usize).is_ok();
            terms.push(IndexedTerm {
                term: Vec::new(),
                df: c.df,
                rows_total: 0,
                counts: CountStream { segments },
            });
            ok
        });
    if !reserved {
        return Ok(abandoned(
            AbandonCause::MergeOverBudget,
            &mut parts,
            &meter,
            stats,
        ));
    }
    meter.own += terms.capacity() as u64 * size_of::<IndexedTerm>() as u64
        + terms
            .iter()
            .map(|t| t.counts.segments.capacity() as u64 * size_of::<Segment>() as u64)
            .sum::<u64>();

    // Each worker in block order: move its streams out, then free it. A
    // term's owner pass comes before every other tracker's, so the term's
    // bytes are in the output by the time a later worker looks it up.
    for (pos, &wi) in order.iter().enumerate() {
        let ordinal = first_block_ordinals.get(wi).copied().unwrap_or(0);
        let Some(w) = parts.get_mut(wi) else { continue };
        let mut moved = 0u64;
        // Terms owned by an earlier worker first, by lookup: the owner moves
        // in the second round empty the term bytes a lookup compares.
        for owned_here in [false, true] {
            for (c, t) in cands.iter().zip(terms.iter_mut()) {
                let idx = match ((c.worker as usize).cmp(&pos), owned_here) {
                    (Ordering::Less, false) => {
                        let hash = w.builder.hasher.hash(&t.term);
                        w.builder.find(&t.term, hash)
                    }
                    (Ordering::Equal, true) => Some(c.idx as usize),
                    _ => None,
                };
                let Some(e) = idx.and_then(|i| w.builder.slab.get_mut(i)) else {
                    continue;
                };
                if t.counts.segments.len() == t.counts.segments.capacity() {
                    return Err(CountIndexError::CorruptCounts);
                }
                if owned_here {
                    let term = take(&mut e.term);
                    moved += term.len() as u64;
                    t.term = term.into_vec();
                }
                t.rows_total += e.rows_total;
                let closed = take(&mut e.closed);
                moved += closed.capacity() as u64;
                t.counts.segments.push(Segment {
                    first_block: ordinal + u64::from(e.first_block),
                    last_block: ordinal + u64::from(e.cur_block),
                    last_count: e.cur_count,
                    closed,
                });
            }
        }
        w.builder.heap_bytes = w.builder.heap_bytes.saturating_sub(moved);
        meter.own += moved;
        w.builder.release();
    }
    drop(cands);
    meter.own -= cand_bytes;

    stats.merge_peak_bytes = meter.peak;
    Ok(CountIndexOutput {
        total_blocks,
        terms,
        stats,
        abandoned: None,
    })
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::tokenizer::{TOKENIZER_ID, tokens};
    use proptest::prelude::*;
    use proptest::test_runner::{Config, TestRunner};
    use std::cell::Cell;
    use std::collections::{BTreeMap, BTreeSet};

    type Corpus = Vec<Vec<Vec<Vec<u8>>>>;
    /// term -> block -> rows holding it.
    type Census = BTreeMap<Vec<u8>, BTreeMap<u64, u64>>;

    fn census(corpus: &[Vec<Vec<Vec<u8>>>]) -> Census {
        let mut out = Census::new();
        for (b, block) in corpus.iter().enumerate() {
            for row in block {
                let distinct: BTreeSet<&Vec<u8>> = row.iter().collect();
                for t in distinct {
                    *out.entry(t.clone())
                        .or_default()
                        .entry(b as u64)
                        .or_default() += 1;
                }
            }
        }
        out
    }

    /// The CI selection over an exact census, computed independently.
    fn census_selection(c: &Census, total_blocks: u64) -> BTreeSet<Vec<u8>> {
        let mut passing: Vec<(&Vec<u8>, u64)> = c
            .iter()
            .map(|(t, blocks)| (t, blocks.len() as u64))
            .filter(|&(_, df)| df * 16 > total_blocks)
            .collect();
        passing.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
        passing
            .into_iter()
            .take(4096)
            .map(|(t, _)| t.clone())
            .collect()
    }

    fn builder(share: u64) -> CountIndexBuilder {
        CountIndexBuilder::with_seed(share, TOKENIZER_ID, 0).unwrap()
    }

    /// The share bound, with the staged bytes `staged` holds counted from
    /// their allocations, not from the builder's reservation counter.
    fn assert_within_share(b: &CountIndexBuilder, staged: u64) {
        assert!(
            b.accounted_bytes() + staged <= b.share_bytes(),
            "accounted {} + staged {} > share {}",
            b.accounted_bytes(),
            staged,
            b.share_bytes()
        );
        assert_eq!(b.reserved_bytes(), staged);
        assert_eq!(b.heap_bytes, b.recount_heap());
    }

    /// Feeds `corpus`, asserting the share after every row and block.
    fn feed(b: &mut CountIndexBuilder, corpus: &[Vec<Vec<Vec<u8>>>]) {
        for block in corpus {
            b.begin_block().unwrap();
            for row in block {
                b.add_row(row).unwrap();
                assert!(b.used() <= b.share_bytes());
            }
            b.end_block().unwrap();
            assert_within_share(b, 0);
        }
    }

    fn build(share: u64, corpus: &[Vec<Vec<Vec<u8>>>]) -> CountIndexOutput {
        let mut b = builder(share);
        feed(&mut b, corpus);
        b.finish(corpus.len() as u64, merge_scratch_bytes(1))
            .unwrap()
    }

    fn pairs(t: &IndexedTerm) -> Vec<(u64, u64)> {
        t.counts.iter().collect::<Result<_, _>>().unwrap()
    }

    /// Every emitted term's df, rows_total and per-block counts equal the
    /// census, and the output is in term byte order.
    fn assert_exact(out: &CountIndexOutput, c: &Census) {
        for w in out.terms.windows(2) {
            assert!(w[0].term < w[1].term);
        }
        for t in &out.terms {
            let truth = c.get(&t.term).expect("emitted term absent from census");
            assert_eq!(t.df, truth.len() as u64, "df of {:?}", t.term);
            assert_eq!(
                t.rows_total,
                truth.values().sum::<u64>(),
                "rows of {:?}",
                t.term
            );
            let want: Vec<(u64, u64)> = truth.iter().map(|(&b, &n)| (b, n)).collect();
            assert_eq!(pairs(t), want, "counts of {:?}", t.term);
            assert!(t.df * CI_DIVISOR > out.total_blocks);
        }
    }

    fn emitted(out: &CountIndexOutput) -> BTreeSet<Vec<u8>> {
        out.terms.iter().map(|t| t.term.clone()).collect()
    }

    fn get<'a>(out: &'a CountIndexOutput, term: &str) -> &'a IndexedTerm {
        out.terms
            .iter()
            .find(|t| t.term == term.as_bytes())
            .unwrap_or_else(|| panic!("{term} not emitted"))
    }

    fn row(terms: &[&str]) -> Vec<Vec<u8>> {
        terms.iter().map(|t| t.as_bytes().to_vec()).collect()
    }

    fn term(id: u16) -> Vec<u8> {
        format!("{id:x}")
            .repeat(1 + usize::from(id % 5))
            .into_bytes()
    }

    /// A tracked term's counts, decoded from the builder's own entry.
    fn tracked_counts(b: &CountIndexBuilder, t: &[u8]) -> Vec<(u64, u64)> {
        let e = b
            .find(t, b.hasher.hash(t))
            .and_then(|i| b.slab.get(i))
            .expect("term not tracked");
        let stream = CountStream {
            segments: vec![Segment {
                first_block: u64::from(e.first_block),
                last_block: u64::from(e.cur_block),
                last_count: e.cur_count,
                closed: e.closed.clone(),
            }],
        };
        stream.iter().collect::<Result<_, _>>().unwrap()
    }

    fn runner(cases: u32) -> TestRunner {
        TestRunner::new(Config {
            cases,
            source_file: Some(file!()),
            ..Config::default()
        })
    }

    #[test]
    fn count_before_dedup_8192_identical_bodies() {
        let body = tokens("error error");
        assert_eq!(body, vec![b"error".to_vec(), b"error".to_vec()]);
        let corpus: Corpus = vec![vec![body; 8192]];
        let out = build(1 << 20, &corpus);
        assert_eq!(out.terms.len(), 1);
        let t = &out.terms[0];
        assert_eq!(t.term, b"error");
        assert_eq!(t.df, 1);
        assert_eq!(t.rows_total, 8192);
        assert_eq!(pairs(t), vec![(0, 8192)]);
        assert_eq!(t.count_at(0), Ok(8192));
        assert_eq!(t.count_at(1), Ok(0));
    }

    fn corpus_strategy() -> impl Strategy<Value = Vec<Vec<Vec<u16>>>> {
        let token = prop_oneof![
            4 => 0u16..6,
            2 => 6u16..60,
            3 => 60u16..4000,
        ];
        let row = prop::collection::vec(token, 0..10);
        let block = prop::collection::vec(row, 1..24);
        prop::collection::vec(block, 1..48)
    }

    fn to_corpus(ids: &[Vec<Vec<u16>>]) -> Corpus {
        ids.iter()
            .map(|b| {
                b.iter()
                    .map(|r| r.iter().map(|&i| term(i)).collect())
                    .collect()
            })
            .collect()
    }

    /// `corpus` split over `workers` level-2 workers, passed in reverse.
    fn split_merge(
        corpus: &[Vec<Vec<Vec<u8>>>],
        share: u64,
        workers: usize,
        seed: u64,
    ) -> CountIndexOutput {
        let n = corpus.len();
        let bounds: Vec<usize> = (0..=workers).map(|i| i * n / workers).collect();
        let mut parts = Vec::new();
        let mut ordinals = Vec::new();
        for w in bounds.windows(2).rev() {
            let mut b = CountIndexBuilder::with_seed(share, TOKENIZER_ID, seed).unwrap();
            feed(&mut b, &corpus[w[0]..w[1]]);
            parts.push(b.finish_worker().unwrap());
            ordinals.push(w[0] as u64);
        }
        merge_workers(parts, &ordinals, merge_scratch_bytes(workers)).unwrap()
    }

    /// 512 cases, plus the checked-in seeds. At least nine in ten cases emit
    /// terms (single builder and merge both) and at least nine in ten evict,
    /// so the exactness below is checked under eviction, not only beside it.
    #[test]
    fn builder_exact_against_unbounded_census() {
        let cases = 512u32;
        let ran = Cell::new(0u32);
        let emitting = Cell::new(0u32);
        let evicting = Cell::new(0u32);
        let strategy = (
            corpus_strategy(),
            MIN_SHARE_BYTES..24_576u64,
            1usize..=3,
            any::<u64>(),
        );
        let result = runner(cases).run(&strategy, |(ids, share, workers, seed)| {
            let corpus = to_corpus(&ids);
            let c = census(&corpus);
            let total = corpus.len() as u64;

            let mut b = CountIndexBuilder::with_seed(share, TOKENIZER_ID, seed).unwrap();
            feed(&mut b, &corpus);
            let out = b.finish(total, merge_scratch_bytes(1)).unwrap();
            assert_exact(&out, &c);
            prop_assert!(out.stats.peak_accounted_bytes <= share);
            if out.stats.evictions == 0
                && out.stats.room_refusals == 0
                && out.stats.filter_refusals == 0
            {
                prop_assert_eq!(emitted(&out), census_selection(&c, total));
            }

            let merged = split_merge(&corpus, share, workers, seed);
            prop_assert_eq!(merged.total_blocks, total);
            assert_exact(&merged, &c);
            if merged.stats.evictions == 0
                && merged.stats.room_refusals == 0
                && merged.stats.filter_refusals == 0
            {
                prop_assert_eq!(emitted(&merged), census_selection(&c, total));
            }

            ran.set(ran.get() + 1);
            if !out.terms.is_empty() && !merged.terms.is_empty() {
                emitting.set(emitting.get() + 1);
            }
            if out.stats.evictions > 0 {
                evicting.set(evicting.get() + 1);
            }
            Ok(())
        });
        if let Err(e) = result {
            panic!("{e}");
        }
        let (ran, emitting, evicting) = (ran.get(), emitting.get(), evicting.get());
        assert!(ran >= cases, "ran {ran} of {cases} cases");
        assert!(
            emitting * 10 >= ran * 9,
            "{emitting} of {ran} cases emitted terms"
        );
        assert!(
            evicting * 10 >= ran * 9,
            "{evicting} of {ran} cases evicted"
        );
    }

    /// A corpus with far more distinct terms than a small share holds, and a
    /// few heavy terms that pass CI.
    fn churn_corpus(blocks: usize, fresh_per_block: usize) -> Corpus {
        (0..blocks)
            .map(|b| {
                let mut rows = vec![row(&["alpha", "beta"]), row(&["alpha"])];
                if b % 3 == 0 {
                    rows.push(row(&["gamma", "gamma"]));
                }
                // Fresh terms start after block 3: in block 0 every term
                // ties at 1/64 and term bytes alone decide eviction.
                let fresh = if b > 3 { fresh_per_block } else { 0 };
                for i in 0..fresh {
                    rows.push(vec![format!("f{b}x{i}").into_bytes()]);
                }
                rows
            })
            .collect()
    }

    #[test]
    fn exact_and_covering_under_heavy_eviction() {
        let corpus = churn_corpus(200, 40);
        let c = census(&corpus);
        let out = build(MIN_SHARE_BYTES * 2, &corpus);
        assert!(out.stats.evictions > 1000, "{:?}", out.stats);
        assert_exact(&out, &c);
        let got = emitted(&out);
        for t in ["alpha", "beta", "gamma"] {
            assert!(got.contains(t.as_bytes()), "{t} not covered");
        }
    }

    #[test]
    fn accounted_bytes_never_exceed_share() {
        for share in [MIN_SHARE_BYTES, 10_000, 65_536, 1 << 20] {
            let corpus = churn_corpus(150, 60);
            let mut b = builder(share);
            feed(&mut b, &corpus);
            let out = b.finish(150, merge_scratch_bytes(1)).unwrap();
            assert!(out.stats.peak_accounted_bytes <= share);
            assert!(out.stats.evictions > 0, "share {share} forced no eviction");
            // The table filled its share rather than evicting early.
            assert!(
                out.stats.peak_accounted_bytes > share / 2,
                "share {share}: peak {}",
                out.stats.peak_accounted_bytes
            );
        }
    }

    #[test]
    fn filter_is_one_fifth_of_share() {
        let b = CountIndexBuilder::new(160 << 20, TOKENIZER_ID).unwrap();
        assert_eq!(b.filter.bytes(), 32 << 20);
        assert_eq!(b.filter.bits, 268_435_456);
        assert_eq!(b.accounted_bytes(), 32 << 20);
        let b = CountIndexBuilder::new(MIN_SHARE_BYTES, TOKENIZER_ID).unwrap();
        assert_eq!(b.filter.bytes(), 816);
        assert_eq!(
            CountIndexBuilder::new(MIN_SHARE_BYTES - 1, TOKENIZER_ID).err(),
            Some(CountIndexError::ShareTooSmall(MIN_SHARE_BYTES - 1))
        );
    }

    #[test]
    fn min_share_tracks_terms() {
        // The smallest table (16 slots) must fit the smallest share, or the
        // builder would track nothing and emit nothing.
        let corpus: Corpus = vec![vec![row(&["a", "b", "c"])]; 4];
        let mut b = builder(MIN_SHARE_BYTES);
        feed(&mut b, &corpus);
        assert!(b.is_tracked(b"a") && b.is_tracked(b"b") && b.is_tracked(b"c"));
        let out = b.finish(4, merge_scratch_bytes(1)).unwrap();
        assert_eq!(out.stats.evictions, 0);
        assert_eq!(out.terms.len(), 3);
    }

    /// Blocks 0..100 hold "h"; "victim" appears in block 0 only, so by block
    /// 100 its density is 1/100, below the 1/64 floor of a fresh term. A
    /// flood of fresh terms in block 100 evicts it; it then appears in every
    /// block 101..200, where a census passes it (df 101 of 201).
    fn victim_corpus() -> Corpus {
        let mut corpus: Corpus = Vec::new();
        for b in 0..201 {
            let mut rows = vec![row(&["h"])];
            if b == 0 || b > 100 {
                rows.push(row(&["victim"]));
            }
            if b == 100 {
                for i in 0..2000 {
                    rows.push(vec![format!("flood{i}").into_bytes()]);
                }
            }
            corpus.push(rows);
        }
        corpus
    }

    #[test]
    fn evicted_term_never_readmitted() {
        let corpus = victim_corpus();
        let c = census(&corpus);
        assert!(census_selection(&c, 201).contains(b"victim".as_slice()));
        let mut b = builder(16_384);
        feed(&mut b, &corpus[..=100]);
        assert!(!b.is_tracked(b"victim"), "the flood did not evict victim");
        let refusals = b.refusals;
        feed(&mut b, &corpus[101..]);
        assert!(!b.is_tracked(b"victim"), "victim was re-admitted");
        assert!(b.refusals - refusals >= 100);
        let out = b.finish(201, merge_scratch_bytes(1)).unwrap();
        assert!(!emitted(&out).contains(b"victim".as_slice()));
        assert!(emitted(&out).contains(b"h".as_slice()));
        assert_exact(&out, &c);
    }

    /// An evicted term in a committed staged block is refused once per row
    /// holding it; fed directly, once per occurrence.
    #[test]
    fn staged_refusals_count_rows() {
        let corpus = victim_corpus();
        let mut b = builder(16_384);
        feed(&mut b, &corpus[..=100]);
        assert!(!b.is_tracked(b"victim"));
        let block = vec![
            row(&["victim", "victim"]),
            row(&["h"]),
            row(&["victim"]),
            row(&["victim"]),
        ];
        let mut s = b.stage_part();
        assert!(!stage_blocks(&mut b, &mut s, std::slice::from_ref(&block)));
        let refusals = b.refusals;
        b.commit_staged(s).unwrap();
        assert_eq!(b.refusals - refusals, 3);
        assert!(!b.is_tracked(b"victim"));
        let refusals = b.refusals;
        feed(&mut b, std::slice::from_ref(&block));
        assert_eq!(b.refusals - refusals, 4);
    }

    fn filter_fill(b: &CountIndexBuilder) -> f64 {
        let ones: u64 = b
            .filter
            .words
            .iter()
            .map(|w| u64::from(w.count_ones()))
            .sum();
        ones as f64 / b.filter.bits as f64
    }

    #[test]
    fn filter_false_positive_costs_coverage_only() {
        // 40,000 distinct terms, each once, through a 32 KiB share: nearly
        // all are evicted into a 52,416-bit filter, which saturates it.
        let mut b = builder(32_768);
        let flood: Corpus = (0..40)
            .map(|blk| {
                (0..1000)
                    .map(|i| vec![format!("fill{blk}x{i}").into_bytes()])
                    .collect()
            })
            .collect();
        feed(&mut b, &flood);
        assert!(filter_fill(&b) > 0.9, "filter fill {}", filter_fill(&b));
        // Then 64 terms never seen before, each once in one block. A filter
        // refusal in that block can only be a false positive: no term in it
        // was seen before, and none occurs twice in it.
        let fresh: Vec<Vec<u8>> = (0..64).map(|i| format!("new{i}").into_bytes()).collect();
        let first: Corpus = vec![fresh.iter().map(|t| vec![t.clone()]).collect()];
        let before = b.refusals;
        feed(&mut b, &first);
        let false_positives = b.refusals - before;
        assert!(false_positives > 0, "no false positive fired");
        let refused_now: Vec<&Vec<u8>> = fresh.iter().filter(|t| !b.is_tracked(t)).collect();
        assert!(refused_now.len() as u64 >= false_positives);
        // The same 64 terms in each of 40 more blocks: a census passes every
        // one (df 41 of 81), the refused ones are not covered, and every
        // emitted count is exact.
        let rest: Corpus = (0..40)
            .map(|_| fresh.iter().map(|t| vec![t.clone()]).collect())
            .collect();
        feed(&mut b, &rest);
        let whole: Corpus = flood.iter().chain(&first).chain(&rest).cloned().collect();
        let c = census(&whole);
        let out = b.finish(81, merge_scratch_bytes(1)).unwrap();
        assert_exact(&out, &c);
        let got = emitted(&out);
        for t in &refused_now {
            assert!(!got.contains(*t), "a refused term was covered");
        }
        let covered = fresh.iter().filter(|t| got.contains(*t)).count() as u64;
        assert!(covered <= 64 - false_positives);
    }

    #[test]
    fn eviction_order_uses_64_block_floor() {
        // "old" holds blocks 0, 10, ..., 90: df 10 over 100 blocks, density
        // 1/10. Fresh terms in block 99 have df 1 over a span of 1, which the
        // floor makes 1/64; without it they would rank at 1 and "old" would
        // go first.
        let mut corpus: Corpus = (0..100)
            .map(|b| {
                if b % 10 == 0 {
                    vec![row(&["old"])]
                } else {
                    vec![row(&[])]
                }
            })
            .collect();
        corpus[99] = (0..500)
            .map(|i| vec![format!("z{i}").into_bytes()])
            .collect();
        let mut b = builder(MIN_SHARE_BYTES);
        feed(&mut b, &corpus);
        assert!(b.evictions > 0);
        assert!(
            b.is_tracked(b"old"),
            "an established term was evicted before fresh ones"
        );
        let out = b.finish(100, merge_scratch_bytes(1)).unwrap();
        assert!(emitted(&out).contains(b"old".as_slice()));
    }

    #[test]
    fn eviction_cmp_density_then_term_bytes() {
        let e = |t: &str, df: u32, first: u32| Entry {
            term: t.as_bytes().into(),
            hash: 0,
            rows_total: 0,
            last_row: 0,
            df,
            first_block: first,
            prev_block: first,
            cur_block: first,
            cur_count: 1,
            closed: Vec::new(),
        };
        // At block 199: 2 of 200 blocks is below 1 of a floored 64, so the
        // established term goes first; 20 of 200 is above it.
        assert_eq!(
            eviction_cmp(&e("a", 1, 199), &e("b", 2, 0), 199),
            Ordering::Greater
        );
        assert_eq!(
            eviction_cmp(&e("a", 1, 199), &e("b", 20, 0), 199),
            Ordering::Less
        );
        // 2 over a floored 64 ties 4 over 128; the smaller term bytes go first.
        assert_eq!(
            eviction_cmp(&e("b", 2, 190), &e("a", 4, 72), 199),
            Ordering::Greater
        );
        assert_eq!(
            eviction_cmp(&e("a", 2, 190), &e("b", 4, 72), 199),
            Ordering::Less
        );
    }

    fn worker(share: u64, corpus: &[Vec<Vec<Vec<u8>>>]) -> WorkerResult {
        let mut b = builder(share);
        feed(&mut b, corpus);
        b.finish_worker().unwrap()
    }

    #[test]
    fn merge_workers_exact() {
        // Worker A holds blocks 0..4, B 4..10. "both" spans the two, "onlya"
        // is in A only, "onlyb" in B only.
        let a: Corpus = (0..4)
            .map(|b| {
                let mut rows = vec![row(&["both", "onlya"]), row(&["both", "both"])];
                if b == 2 {
                    rows.push(row(&["rare"]));
                }
                rows
            })
            .collect();
        let b: Corpus = (0..6)
            .map(|_| vec![row(&["both"]), row(&["onlyb", "onlyb"])])
            .collect();
        let whole: Corpus = a.iter().chain(b.iter()).cloned().collect();
        let c = census(&whole);
        let out = merge_workers(
            vec![worker(1 << 20, &b), worker(1 << 20, &a)],
            &[4, 0],
            merge_scratch_bytes(2),
        )
        .unwrap();
        assert_eq!(out.total_blocks, 10);
        assert_exact(&out, &c);
        assert_eq!(emitted(&out), census_selection(&c, 10));
        assert_eq!(get(&out, "both").rows_total, 14);
        assert_eq!(get(&out, "both").counts.segments.len(), 2);
        let onlya = get(&out, "onlya");
        assert_eq!(pairs(onlya), vec![(0, 1), (1, 1), (2, 1), (3, 1)]);
        assert_eq!(onlya.count_at(7), Ok(0));
        let onlyb = get(&out, "onlyb");
        assert_eq!(pairs(onlyb).first(), Some(&(4, 1)));
        assert_eq!(onlyb.df, 6);
        assert_eq!(out.stats.merge_dropped, 0);
        // "rare" is in one block of 10: 16 > 10, so it passes too.
        assert_eq!(pairs(get(&out, "rare")), vec![(2, 1)]);
        assert_eq!(build(1 << 20, &whole).terms, out.terms);
    }

    #[test]
    fn merge_drops_term_a_worker_evicted() {
        // Worker A tracks "x" in all of its blocks. Worker B sees "x" in its
        // first block, then 100 blocks later a flood evicts it.
        let a: Corpus = (0..50).map(|_| vec![row(&["x", "keep"])]).collect();
        let mut b: Corpus = (0..150)
            .map(|i| {
                if i == 0 {
                    vec![row(&["x", "keep"])]
                } else {
                    vec![row(&["keep"])]
                }
            })
            .collect();
        b[100] = (0..2000)
            .map(|i| vec![format!("flood{i}").into_bytes()])
            .collect();
        b[100].push(row(&["keep"]));
        let wb = {
            let mut builder = builder(16_384);
            feed(&mut builder, &b);
            assert!(!builder.is_tracked(b"x"), "B did not evict x");
            assert!(builder.is_tracked(b"keep"));
            builder.finish_worker().unwrap()
        };
        let whole: Corpus = a.iter().chain(b.iter()).cloned().collect();
        let c = census(&whole);
        // x passes a census over all 200 blocks: 51 * 16 > 200.
        assert!(census_selection(&c, 200).contains(b"x".as_slice()));
        let out = merge_workers(
            vec![worker(1 << 20, &a), wb],
            &[0, 50],
            merge_scratch_bytes(2),
        )
        .unwrap();
        assert!(!emitted(&out).contains(b"x".as_slice()));
        assert!(emitted(&out).contains(b"keep".as_slice()));
        assert!(out.stats.merge_dropped >= 1);
        assert_exact(&out, &c);
    }

    #[test]
    fn merge_rejects_gaps_overlaps_and_tokenizer_mismatch() {
        let a: Corpus = vec![vec![row(&["t"])]; 3];
        let budget = merge_scratch_bytes(2);
        let gap = merge_workers(
            vec![worker(1 << 16, &a), worker(1 << 16, &a)],
            &[0, 4],
            budget,
        );
        assert!(matches!(gap, Err(CountIndexError::BadOrdinals(_))));
        let overlap = merge_workers(
            vec![worker(1 << 16, &a), worker(1 << 16, &a)],
            &[0, 2],
            budget,
        );
        assert!(matches!(overlap, Err(CountIndexError::BadOrdinals(_))));
        let late = merge_workers(vec![worker(1 << 16, &a)], &[1], budget);
        assert!(matches!(late, Err(CountIndexError::BadOrdinals(_))));
        let other = TokenizerId {
            rules: TOKENIZER_ID.rules + 1,
            ..TOKENIZER_ID
        };
        let mut b = CountIndexBuilder::with_seed(1 << 16, other, 0).unwrap();
        feed(&mut b, &a);
        let mixed = merge_workers(
            vec![worker(1 << 16, &a), b.finish_worker().unwrap()],
            &[0, 3],
            budget,
        );
        assert_eq!(mixed.err(), Some(CountIndexError::TokenizerMismatch));
    }

    /// Fills `b` with fresh 2,000-byte terms in one block until one more could
    /// pass its share, and returns that block. Terms this long fill the bytes
    /// before the table's slots run out, so no eviction stops the fill short.
    fn fill_to_share(b: &mut CountIndexBuilder, tag: &str) -> Vec<Vec<Vec<u8>>> {
        let mut block = Vec::new();
        b.begin_block().unwrap();
        while b.accounted_bytes() + 2_100 < b.share_bytes() {
            let t = vec![format!("{tag}{:0>2000}", block.len()).into_bytes()];
            b.add_row(&t).unwrap();
            block.push(t);
            assert!(block.len() < 100_000, "the fill never reached the share");
        }
        b.end_block().unwrap();
        block
    }

    /// Three workers, each at its full 1 MiB share, holding 600 heavy terms
    /// over 150 blocks each. The merge holds at most the shares plus
    /// merge_scratch_bytes(3), and still emits every heavy term exactly.
    #[test]
    fn merge_peak_within_share() {
        let share = 1u64 << 20;
        let n = 3usize;
        let heavy: Vec<Vec<u8>> = (0..600).map(|i| format!("h{i:03}").into_bytes()).collect();
        let mut parts = Vec::new();
        let mut ordinals = Vec::new();
        let mut whole: Corpus = Vec::new();
        for w in 0..n {
            let mut b = builder(share);
            let mut blocks: Corpus = (0..150).map(|_| vec![heavy.clone()]).collect();
            feed(&mut b, &blocks);
            blocks.push(fill_to_share(&mut b, &format!("w{w}x")));
            assert_within_share(&b, 0);
            assert!(
                b.accounted_bytes() * 100 >= share * 99,
                "worker {w} at {} of {share}",
                b.accounted_bytes()
            );
            ordinals.push(whole.len() as u64);
            whole.extend(blocks);
            parts.push(b.finish_worker().unwrap());
        }
        let held: u64 = parts.iter().map(WorkerResult::held_bytes).sum();
        let budget = merge_scratch_bytes(n);
        let out = merge_workers(parts, &ordinals, budget).unwrap();
        assert_eq!(out.abandoned, None);
        assert!(
            out.stats.merge_peak_bytes <= n as u64 * share + budget,
            "merge peak {} over {} shares and budget {budget}",
            out.stats.merge_peak_bytes,
            n as u64 * share
        );
        assert!(out.stats.merge_peak_bytes >= held);
        // The meter saw everything the output holds.
        assert!(out.stats.merge_peak_bytes >= out.heap_bytes());
        let c = census(&whole);
        assert_exact(&out, &c);
        let got = emitted(&out);
        assert_eq!(got.len(), heavy.len());
        for t in &heavy {
            assert!(got.contains(t));
        }
        // The same counts as (block, rows) pairs of 16 bytes would not fit
        // the budget.
        let as_pairs: u64 = out.terms.iter().map(|t| t.df * 16).sum();
        assert!(as_pairs > budget, "{as_pairs} <= {budget}");
    }

    #[test]
    fn merge_over_budget_abandons() {
        let share = 1u64 << 18;
        let a: Corpus = (0..20).map(|_| vec![row(&["t", "u"])]).collect();
        let parts = vec![worker(share, &a), worker(share, &a)];
        let held: u64 = parts.iter().map(WorkerResult::held_bytes).sum();
        let out = merge_workers(parts, &[0, 20], 1_000).unwrap();
        assert_eq!(out.abandoned, Some(AbandonCause::MergeOverBudget));
        assert!(out.terms.is_empty());
        assert!(out.stats.merge_peak_bytes <= held + 1_000);
        assert_eq!(out.total_blocks, 40);
        // The same workers with the documented budget select both terms.
        let parts = vec![worker(share, &a), worker(share, &a)];
        let out = merge_workers(parts, &[0, 20], merge_scratch_bytes(2)).unwrap();
        assert_eq!(out.abandoned, None);
        assert_eq!(out.terms.len(), 2);
    }

    #[test]
    fn ci_selection_cap_and_ties() {
        // 20 blocks: a term needs df >= 2 (2 * 16 > 20). 4,000 "b" terms in
        // 3 blocks, 2,000 "a" terms in 2 blocks, 500 "c" terms in 1 block.
        let mut corpus: Corpus = vec![Vec::new(); 20];
        for i in 0..4000 {
            for blk in corpus.iter_mut().take(3) {
                blk.push(vec![format!("b{i:05}").into_bytes()]);
            }
        }
        for i in 0..2000 {
            for blk in corpus.iter_mut().skip(5).take(2) {
                blk.push(vec![format!("a{i:05}").into_bytes()]);
            }
        }
        for i in 0..500 {
            corpus[10].push(vec![format!("c{i:05}").into_bytes()]);
        }
        let out = build(64 << 20, &corpus);
        assert_eq!(out.stats.evictions, 0);
        assert_eq!(out.stats.passing_terms, 6000);
        assert_eq!(out.terms.len(), CI_CAP);
        let want: BTreeSet<Vec<u8>> = (0..4000)
            .map(|i| format!("b{i:05}").into_bytes())
            .chain((0..96).map(|i| format!("a{i:05}").into_bytes()))
            .collect();
        assert_eq!(emitted(&out), want);
        assert_exact(&out, &census(&corpus));
    }

    #[test]
    fn ci_threshold_is_strict() {
        // 32 blocks: df 2 gives 32, not above 32; df 3 passes.
        let mut corpus: Corpus = vec![vec![row(&["pad"])]; 32];
        corpus[0].push(row(&["two", "three"]));
        corpus[1].push(row(&["two", "three"]));
        corpus[2].push(row(&["three"]));
        let got = emitted(&build(1 << 20, &corpus));
        assert!(got.contains(b"three".as_slice()));
        assert!(!got.contains(b"two".as_slice()));
    }

    /// `rows` rows holding `t` in each listed block.
    fn put_rows(corpus: &mut Corpus, t: &str, blocks: &[usize], rows: usize) {
        for &b in blocks {
            corpus[b].extend(std::iter::repeat_n(row(&[t]), rows));
        }
    }

    #[test]
    fn multi_byte_varints_in_count_streams() {
        // Selected: "h" in 155 of 2,000 blocks, with per-block counts of 200
        // and 16,400 (two- and three-byte rows) and gaps of 150 and 299
        // (two-byte gaps), every one of those blocks closed by a later one.
        let mut corpus: Corpus = vec![Vec::new(); 2000];
        let dense: Vec<usize> = (0..150).filter(|b| *b != 3 && *b != 4).collect();
        put_rows(&mut corpus, "h", &dense, 1);
        put_rows(&mut corpus, "h", &[3], 200);
        put_rows(&mut corpus, "h", &[4], 16_400);
        put_rows(&mut corpus, "h", &[300, 600, 900, 1200], 129);
        put_rows(&mut corpus, "h", &[1999], 1);
        put_rows(&mut corpus, "pad", &(0..2000).collect::<Vec<_>>(), 1);
        let c = census(&corpus);
        let out = build(1 << 20, &corpus);
        assert_exact(&out, &c);
        let h = get(&out, "h");
        assert_eq!(h.df, 155);
        assert_eq!(h.count_at(4), Ok(16_400));
        assert_eq!(h.count_at(600), Ok(129));
        assert_eq!(h.count_at(601), Ok(0));
        let merged = split_merge(&corpus, 1 << 20, 3, 7);
        assert_exact(&merged, &c);
        assert_eq!(merged.terms, out.terms);
        let staged = build_staged(1 << 20, &corpus, &[500], false, false);
        assert_exact(&staged, &c);
        assert_eq!(staged.terms, out.terms);

        // Tracked, not selected: blocks 16,385 apart (three-byte gaps). "a"
        // has 129 rows in each (five-byte pairs after the first), "c" 16,385
        // (six-byte pairs). Every block holding either is closed by the
        // next; feed checks the accounted stream bytes after every block.
        let step = 16_385;
        let mut corpus: Corpus = vec![Vec::new(); step * 8 + 1];
        let at: Vec<usize> = (0..=8).map(|k| k * step).collect();
        put_rows(&mut corpus, "a", &at, 129);
        put_rows(&mut corpus, "c", &at, 16_385);
        let c = census(&corpus);
        let mut b = builder(1 << 20);
        feed(&mut b, &corpus);
        for t in ["a", "c"] {
            let want: Vec<(u64, u64)> = c[t.as_bytes()].iter().map(|(&b, &n)| (b, n)).collect();
            assert_eq!(tracked_counts(&b, t.as_bytes()), want, "{t}");
        }
    }

    #[test]
    fn decode_counts_rejects_overflow() {
        let stream = |first: u64, last: u64, pairs: &[(u64, u64)]| {
            let mut closed = Vec::new();
            for &(gap, rows) in pairs {
                put_uvarint(&mut closed, gap);
                put_uvarint(&mut closed, rows);
            }
            CountStream {
                segments: vec![Segment {
                    first_block: first,
                    last_block: last,
                    last_count: 1,
                    closed,
                }],
            }
        };
        let decode = |s: &CountStream| s.iter().collect::<Vec<_>>();
        let corrupt = vec![Err(CountIndexError::CorruptCounts)];
        assert_eq!(
            decode(&stream(5, 9, &[(0, 2), (1, 0)])),
            vec![Ok((5, 3)), Ok((7, 1)), Ok((9, 1))]
        );
        // The block passes u64::MAX.
        assert_eq!(decode(&stream(u64::MAX - 1, u64::MAX, &[(5, 0)])), corrupt);
        assert_eq!(
            decode(&stream(0, u64::MAX, &[(u64::MAX - 1, 0), (1, 0)])),
            vec![Ok((u64::MAX - 1, 1)), Err(CountIndexError::CorruptCounts)]
        );
        // Rows minus one of u64::MAX.
        assert_eq!(decode(&stream(0, 9, &[(0, u64::MAX)])), corrupt);
        // A closed block at or after the last block.
        assert_eq!(
            decode(&stream(0, 3, &[(3, 0)])),
            vec![Ok((3, 1)), Err(CountIndexError::CorruptCounts)]
        );
        // A truncated varint.
        let mut s = stream(0, 9, &[(1, 200)]);
        s.segments[0].closed.pop();
        assert_eq!(decode(&s), corrupt);
        assert_eq!(s.count_at(5), Err(CountIndexError::CorruptCounts));
        // A segment that does not start after the previous one ends.
        let mut s = stream(0, 4, &[(0, 0)]);
        s.segments.push(Segment {
            first_block: 4,
            last_block: 4,
            last_count: 1,
            closed: Vec::new(),
        });
        assert_eq!(
            decode(&s),
            vec![Ok((0, 1)), Ok((4, 1)), Err(CountIndexError::CorruptCounts)]
        );
    }

    /// "t" in each of 40 blocks: its stream grows 16, 32, 64, 128 bytes, the
    /// last growth being the builder's last allocation. While the 128-byte
    /// stream is filled the 64-byte one is still live, and the peak says so.
    #[test]
    fn bump_peak_counts_reallocation() {
        let mut b = builder(1 << 20);
        let corpus: Corpus = (0..40).map(|_| vec![row(&["t"])]).collect();
        feed(&mut b, &corpus);
        assert_eq!(b.slab[0].closed.capacity(), 128);
        assert_eq!(b.peak, b.used() + 64);
    }

    #[test]
    fn room_refusal_counted_apart_from_evictions() {
        // A 4,000-byte term cannot fit a 4 KiB share beside its filter.
        let big = vec![b'x'; 4000];
        let mut b = builder(MIN_SHARE_BYTES);
        let corpus: Corpus = vec![vec![vec![big.clone()], row(&["small"])]; 2];
        feed(&mut b, &corpus);
        assert!(!b.is_tracked(&big));
        assert!(b.is_tracked(b"small"));
        let out = b.finish(2, merge_scratch_bytes(1)).unwrap();
        assert_eq!(out.stats.room_refusals, 1);
        assert_eq!(out.stats.evictions, 0);
        // Its second occurrence is a filter refusal.
        assert_eq!(out.stats.filter_refusals, 1);
        assert_eq!(emitted(&out), BTreeSet::from([b"small".to_vec()]));
    }

    /// Two builders under one seed fill identical filters and tables from
    /// one corpus, so a property-test case replays from its seed; another
    /// seed hashes differently.
    #[test]
    fn seeded_hashing_replays() {
        let corpus = churn_corpus(80, 40);
        let run = |seed: u64| {
            let mut b = CountIndexBuilder::with_seed(10_000, TOKENIZER_ID, seed).unwrap();
            feed(&mut b, &corpus);
            let hashes: Vec<u64> = b.slab.iter().map(|e| e.hash).collect();
            (b.filter.words.clone(), hashes, b.evictions, b.refusals)
        };
        let first = run(7);
        assert!(first.2 > 0, "no eviction filled the filter");
        assert_eq!(run(7), first);
        assert_ne!(run(8).0, first.0);
    }

    #[test]
    fn call_order_is_checked() {
        let mut b = builder(MIN_SHARE_BYTES);
        assert_eq!(b.add_row(["a"]), Err(CountIndexError::NoOpenBlock));
        assert_eq!(b.end_block(), Err(CountIndexError::NoOpenBlock));
        b.begin_block().unwrap();
        assert_eq!(b.begin_block(), Err(CountIndexError::BlockOpen));
        b.add_row(["a"]).unwrap();
        b.end_block().unwrap();
        assert_eq!(
            b.finish(2, merge_scratch_bytes(1)).err(),
            Some(CountIndexError::BlockCountMismatch { built: 1, given: 2 })
        );
    }

    #[test]
    fn staged_call_order_and_owner_are_checked() {
        let mut b = builder(MIN_SHARE_BYTES);
        let mut other = builder(MIN_SHARE_BYTES);
        let mut s = b.stage_part();
        assert_eq!(
            b.stage_row(&mut s, ["a"]),
            Err(CountIndexError::NoOpenBlock)
        );
        assert_eq!(b.stage_end_block(&mut s), Err(CountIndexError::NoOpenBlock));
        assert_eq!(
            other.stage_begin_block(&mut s),
            Err(CountIndexError::ForeignStage)
        );
        b.stage_begin_block(&mut s).unwrap();
        assert_eq!(b.stage_begin_block(&mut s), Err(CountIndexError::BlockOpen));
        b.stage_row(&mut s, ["a"]).unwrap();
        assert!(b.reserved_bytes() > 0);
        // A part with an open block does not commit, and its bytes go.
        assert_eq!(b.commit_staged(s), Err(CountIndexError::BlockOpen));
        assert_eq!(b.reserved_bytes(), 0);
        assert_eq!(b.blocks(), 0);
        let s = other.stage_part();
        assert_eq!(b.discard_staged(s), Err(CountIndexError::ForeignStage));
    }

    /// Stages `blocks` into `s`, checking the share after every call.
    /// Returns whether a call abandoned the output.
    fn stage_blocks(
        b: &mut CountIndexBuilder,
        s: &mut StagedPart,
        blocks: &[Vec<Vec<Vec<u8>>>],
    ) -> bool {
        let mut abandoned = false;
        let mut check = |b: &CountIndexBuilder, s: &StagedPart, r: Result<(), CountIndexError>| {
            match r {
                Ok(()) => {}
                Err(CountIndexError::Abandoned(AbandonCause::StagingOverflow)) => abandoned = true,
                Err(e) => panic!("{e}"),
            }
            assert_within_share(b, s.heap_bytes());
            assert_eq!(s.reserved, s.heap_bytes());
        };
        for block in blocks {
            let r = b.stage_begin_block(s);
            check(b, s, r);
            for row in block {
                let r = b.stage_row(s, row);
                check(b, s, r);
            }
            let r = b.stage_end_block(s);
            check(b, s, r);
        }
        abandoned
    }

    /// Feeds `corpus` in parts that end at the cumulative `sizes` (repeated
    /// until the corpus ends). Every part is staged and committed, or fed
    /// directly when `mix_direct` and its index is odd; with `probe`, each
    /// staged part is first staged once and discarded, as a probe that does
    /// not close would.
    fn feed_staged(
        b: &mut CountIndexBuilder,
        corpus: &[Vec<Vec<Vec<u8>>>],
        sizes: &[usize],
        probe: bool,
        mix_direct: bool,
    ) {
        let mut start = 0;
        for (i, &size) in sizes.iter().cycle().enumerate() {
            if start >= corpus.len() {
                break;
            }
            let end = (start + size.max(1)).min(corpus.len());
            let part = &corpus[start..end];
            if mix_direct && i % 2 == 1 {
                feed(b, part);
            } else {
                if probe {
                    let mut s = b.stage_part();
                    stage_blocks(b, &mut s, part);
                    b.discard_staged(s).unwrap();
                    assert_within_share(b, 0);
                }
                let mut s = b.stage_part();
                stage_blocks(b, &mut s, part);
                b.commit_staged(s).unwrap();
                assert_within_share(b, 0);
            }
            start = end;
        }
        assert_eq!(b.blocks(), corpus.len() as u64);
    }

    fn build_staged(
        share: u64,
        corpus: &[Vec<Vec<Vec<u8>>>],
        sizes: &[usize],
        probe: bool,
        mix_direct: bool,
    ) -> CountIndexOutput {
        let mut b = builder(share);
        feed_staged(&mut b, corpus, sizes, probe, mix_direct);
        b.finish(corpus.len() as u64, merge_scratch_bytes(1))
            .unwrap()
    }

    /// Committing staged parts gives the counts feeding their rows directly
    /// gives: with room for every term the whole outputs are equal, and
    /// under eviction every term both emit has equal counts, exact against
    /// the census. Across the cases, both regimes occur often.
    #[test]
    fn staged_commit_equals_direct_feed() {
        let cases = 256u32;
        let roomy = Cell::new(0u32);
        let pressed = Cell::new(0u32);
        let strategy = (
            corpus_strategy(),
            prop::collection::vec(1usize..12, 1..6),
            prop_oneof![Just(1u64 << 22), 16_384..65_536u64],
            any::<bool>(),
            any::<bool>(),
            any::<u64>(),
        );
        let result =
            runner(cases).run(&strategy, |(ids, sizes, share, probe, mix_direct, seed)| {
                let corpus = to_corpus(&ids);
                let c = census(&corpus);
                let total = corpus.len() as u64;
                let mut d = CountIndexBuilder::with_seed(share, TOKENIZER_ID, seed).unwrap();
                feed(&mut d, &corpus);
                let direct = d.finish(total, merge_scratch_bytes(1)).unwrap();
                let mut s = CountIndexBuilder::with_seed(share, TOKENIZER_ID, seed).unwrap();
                feed_staged(&mut s, &corpus, &sizes, probe, mix_direct);
                let staged = s.finish(total, merge_scratch_bytes(1)).unwrap();
                assert_exact(&direct, &c);
                if staged.abandoned.is_some() {
                    prop_assert!(staged.terms.is_empty());
                    return Ok(());
                }
                assert_exact(&staged, &c);
                for t in &staged.terms {
                    if let Some(u) = direct.terms.iter().find(|u| u.term == t.term) {
                        prop_assert_eq!(t, u);
                    }
                }
                let untouched = |o: &CountIndexOutput| {
                    o.stats.evictions == 0
                        && o.stats.room_refusals == 0
                        && o.stats.filter_refusals == 0
                };
                if untouched(&direct) && untouched(&staged) {
                    prop_assert_eq!(&staged.terms, &direct.terms);
                    roomy.set(roomy.get() + 1);
                }
                if staged.stats.evictions > 0 && !staged.terms.is_empty() {
                    pressed.set(pressed.get() + 1);
                }
                Ok(())
            });
        if let Err(e) = result {
            panic!("{e}");
        }
        assert!(roomy.get() * 4 >= cases, "{} roomy cases", roomy.get());
        assert!(
            pressed.get() * 4 >= cases,
            "{} pressed cases",
            pressed.get()
        );
    }

    #[test]
    fn staged_commit_equals_direct_feed_deterministic() {
        let corpus = churn_corpus(60, 30);
        let c = census(&corpus);
        let direct = build(1 << 22, &corpus);
        assert_eq!(direct.stats.evictions, 0);
        for (sizes, probe, mix) in [
            (&[7usize][..], false, false),
            (&[3, 11], true, false),
            (&[5, 1, 9], true, true),
        ] {
            let staged = build_staged(1 << 22, &corpus, sizes, probe, mix);
            assert_eq!(staged.abandoned, None);
            assert_eq!(staged.stats.evictions, 0);
            assert_eq!(staged.terms, direct.terms);
            assert_eq!(staged.stats.filter_refusals, direct.stats.filter_refusals);
            assert_exact(&staged, &c);
        }
    }

    /// A part of 20 blocks of 50 fresh terms each, staged into a builder
    /// already at its share.
    fn staged_part_corpus() -> Corpus {
        (0..20)
            .map(|blk| {
                (0..50)
                    .map(|i| vec![format!("s{blk}x{i}").into_bytes(), b"common".to_vec()])
                    .collect()
            })
            .collect()
    }

    #[test]
    fn staged_bytes_within_share_after_every_call() {
        let share = 256 * 1024;
        let mut b = builder(share);
        fill_to_share(&mut b, "full");
        let evictions = b.evictions;
        let mut s = b.stage_part();
        // stage_blocks asserts accounted + staged <= share after every call,
        // staged counted from the part's allocations.
        assert!(!stage_blocks(&mut b, &mut s, &staged_part_corpus()));
        assert!(s.heap_bytes() > 0);
        assert!(
            b.evictions > evictions,
            "staging into a full builder evicted nothing"
        );
        b.commit_staged(s).unwrap();
        assert_within_share(&b, 0);
        assert_eq!(b.blocks(), 21);
    }

    #[test]
    fn discarded_stage_releases_bytes() {
        let share = 256 * 1024;
        let mut b = builder(share);
        feed(&mut b, &churn_corpus(30, 50));
        let mut s = b.stage_part();
        assert!(!stage_blocks(&mut b, &mut s, &staged_part_corpus()));
        let staged = s.heap_bytes();
        assert!(staged > 0);
        assert_eq!(b.reserved_bytes(), staged);
        let accounted = b.accounted_bytes();
        let blocks = b.blocks();
        b.discard_staged(s).unwrap();
        assert_eq!(b.reserved_bytes(), 0);
        assert_eq!(b.used(), accounted);
        assert_eq!(b.blocks(), blocks);
        assert!(!b.is_tracked(b"common"));
        // The released bytes are room again: a direct block of the same
        // terms is admitted.
        feed(&mut b, &staged_part_corpus()[..1]);
        assert!(b.is_tracked(b"common"));
    }

    #[test]
    fn staging_overflow_abandons() {
        let mut b = builder(MIN_SHARE_BYTES);
        let tracked: Corpus = vec![vec![row(&["a", "b", "c"])]; 3];
        feed(&mut b, &tracked);
        let mut s = b.stage_part();
        b.stage_begin_block(&mut s).unwrap();
        let mut err = None;
        for i in 0..10_000 {
            let r = b.stage_row(&mut s, [format!("overflow{i:0>64}")]);
            assert_within_share(&b, s.heap_bytes());
            if let Err(e) = r {
                err = Some(e);
                break;
            }
        }
        assert_eq!(
            err,
            Some(CountIndexError::Abandoned(AbandonCause::StagingOverflow))
        );
        assert!(b.is_abandoned());
        // Every tracked term was evicted before the builder gave up.
        assert!(b.evictions >= 3);
        assert_eq!(b.accounted_bytes(), 0);
        assert_eq!(b.reserved_bytes(), 0);
        // Later calls succeed and only count blocks.
        b.stage_row(&mut s, ["x"]).unwrap();
        b.stage_end_block(&mut s).unwrap();
        b.commit_staged(s).unwrap();
        feed(&mut b, &tracked);
        let mut s = b.stage_part();
        b.stage_begin_block(&mut s).unwrap();
        b.stage_end_block(&mut s).unwrap();
        b.commit_staged(s).unwrap();
        assert_eq!(b.blocks(), 8);
        let evictions = b.evictions;
        let out = b.finish(8, merge_scratch_bytes(1)).unwrap();
        assert_eq!(out.abandoned, Some(AbandonCause::StagingOverflow));
        assert!(out.terms.is_empty());
        assert_eq!(out.stats.evictions, evictions);

        // One abandoned worker abandons the merged output.
        let mut a = builder(MIN_SHARE_BYTES);
        let mut s = a.stage_part();
        a.stage_begin_block(&mut s).unwrap();
        let r = a.stage_row(&mut s, [vec![b'z'; 8_000]]);
        assert_eq!(
            r,
            Err(CountIndexError::Abandoned(AbandonCause::StagingOverflow))
        );
        a.stage_end_block(&mut s).unwrap();
        a.commit_staged(s).unwrap();
        let out = merge_workers(
            vec![worker(1 << 16, &tracked), a.finish_worker().unwrap()],
            &[0, 3],
            merge_scratch_bytes(2),
        )
        .unwrap();
        assert_eq!(out.abandoned, Some(AbandonCause::StagingOverflow));
        assert!(out.terms.is_empty());
    }

    /// An external reservation into a full builder evicts to make room and
    /// counts as reserved; one that cannot fit abandons the builder and
    /// reserves nothing, and an abandoned builder reserves nothing more.
    #[test]
    fn external_reservation_counts_against_the_share() {
        let share = 256 * 1024;
        let mut b = builder(share);
        fill_to_share(&mut b, "full");
        let evictions = b.evictions;
        b.reserve_external(64 * 1024).unwrap();
        assert!(b.evictions > evictions, "a full builder made room");
        assert_eq!(b.external_bytes(), 64 * 1024);
        assert_eq!(b.reserved_bytes(), 64 * 1024);
        assert_within_share(&b, b.reserved_bytes());
        for block in churn_corpus(10, 50) {
            b.begin_block().unwrap();
            for row in &block {
                b.add_row(row).unwrap();
                assert_within_share(&b, b.reserved_bytes());
            }
            b.end_block().unwrap();
        }
        assert_eq!(b.external_bytes(), 64 * 1024);
        b.release_external(16 * 1024);
        assert_eq!(b.external_bytes(), 48 * 1024);
        assert_eq!(b.reserved_bytes(), 48 * 1024);

        assert_eq!(
            b.reserve_external(share),
            Err(CountIndexError::Abandoned(AbandonCause::StagingOverflow))
        );
        assert!(b.is_abandoned());
        assert_eq!(
            b.external_bytes(),
            48 * 1024,
            "the refused bytes are not held"
        );
        assert_eq!(b.accounted_bytes(), 0);
        assert_eq!(
            b.reserve_external(1),
            Err(CountIndexError::Abandoned(AbandonCause::StagingOverflow))
        );
        b.release_external(u64::MAX);
        assert_eq!(b.reserved_bytes(), 0);
    }

    /// `abandon_with` abandons with its cause, which the merge reports; a
    /// later overflow does not replace it.
    #[test]
    fn abandon_with_reports_its_cause() {
        let tracked: Corpus = vec![vec![row(&["a", "b", "c"])]; 3];
        let mut a = builder(1 << 16);
        feed(&mut a, &tracked);
        a.abandon_with(AbandonCause::CommitOrder);
        assert!(a.is_abandoned());
        assert_eq!(a.accounted_bytes(), 0);
        a.abandon_with(AbandonCause::BuilderError);
        assert_eq!(
            a.reserve_external(1 << 20),
            Err(CountIndexError::Abandoned(AbandonCause::CommitOrder))
        );
        let out = merge_workers(
            vec![worker(1 << 16, &tracked), a.finish_worker().unwrap()],
            &[0, 3],
            merge_scratch_bytes(2),
        )
        .unwrap();
        assert_eq!(out.abandoned, Some(AbandonCause::CommitOrder));
        assert!(out.terms.is_empty());
        assert_eq!(out.total_blocks, 6);
    }

    /// A staged part lists each closed block's rows from its staged counts,
    /// empty rows included, and no block it has not closed.
    #[test]
    fn closed_block_rows_are_the_staged_rows() {
        let mut b = builder(1 << 20);
        let mut s = b.stage_part();
        for rows in [2usize, 0, 5] {
            b.stage_begin_block(&mut s).unwrap();
            for _ in 0..rows {
                b.stage_row(&mut s, ["error", "code"]).unwrap();
            }
            b.stage_end_block(&mut s).unwrap();
        }
        b.stage_begin_block(&mut s).unwrap();
        b.stage_row(&mut s, ["open"]).unwrap();
        assert!(s.has_open_block());
        assert_eq!(s.blocks(), 4);
        assert_eq!(
            s.closed_block_rows().collect::<Vec<_>>(),
            vec![Some(2), Some(0), Some(5)]
        );
        b.stage_end_block(&mut s).unwrap();
        assert!(!s.has_open_block());
        assert_eq!(s.closed_block_rows().count(), 4);
        assert!(!s.is_abandoned());
    }

    /// Each abandon cause reports one distinct snake_case reason.
    #[test]
    fn abandon_reasons_are_distinct() {
        let causes = [
            AbandonCause::StagingOverflow,
            AbandonCause::MergeOverBudget,
            AbandonCause::CommitOrder,
            AbandonCause::CommitMismatch,
            AbandonCause::BuilderError,
            AbandonCause::BlockGeometry,
            AbandonCause::EncodeBudget,
        ];
        let reasons: BTreeSet<&str> = causes.iter().map(AbandonCause::reason).collect();
        assert_eq!(reasons.len(), causes.len());
        assert_eq!(AbandonCause::BlockGeometry.reason(), "block_geometry");
        assert_eq!(AbandonCause::EncodeBudget.reason(), "encode_budget");
        assert!(
            reasons
                .iter()
                .all(|r| r.bytes().all(|c| c.is_ascii_lowercase() || c == b'_'))
        );
    }
}
