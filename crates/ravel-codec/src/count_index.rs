//! The count-index builder of docs/adrs/5255-persistent-count-index.md
//! decision 7: one pass over an output's blocks, exact from each term's first
//! occurrence, inside a fixed byte share.
//!
//! A caller feeds blocks in order: [`CountIndexBuilder::begin_block`], one
//! [`CountIndexBuilder::add_row`] per row with that row's body tokens as the
//! tokenizer emits them, then [`CountIndexBuilder::end_block`]. A row counts
//! once per distinct token, whatever the repeats. [`CountIndexBuilder::finish`]
//! selects CI(1/16, 4,096) (decision 1) among the terms still tracked;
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
//! This module encodes nothing; the derived-index container is #5264.

use std::cmp::Ordering;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::mem::size_of;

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
/// until the tracked terms' own bytes (term bytes and count vectors) are at
/// most this share of the room the filter and the table's slots leave, and
/// the tracked terms fill at most this share of the table's slots.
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
/// One slab slot: the entry, and the `u32` the eviction scratch holds for it.
const SLAB_SLOT_BYTES: u64 = (size_of::<Entry>() + size_of::<u32>()) as u64;
const INDEX_SLOT_BYTES: u64 = size_of::<u32>() as u64;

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
    #[error("a tracked term's count stream does not decode")]
    CorruptCounts,
}

/// Build figures, reported per output (S1c reads them, decision 11).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CountIndexStats {
    /// The identifier the counts were built under (decision 2).
    pub tokenizer: TokenizerId,
    /// The share each builder ran under, summed over workers.
    pub share_bytes: u64,
    /// Terms the builders stopped tracking, each inserted into its builder's
    /// filter: evictions, and new terms with no room to admit.
    pub evictions: u64,
    /// Occurrences of an untracked term the filter refused: evicted terms
    /// seen again, and false positives on new terms. Counted per occurrence.
    pub filter_refusals: u64,
    /// The largest accounted bytes each builder reached, summed over workers
    /// (they run at once).
    pub peak_accounted_bytes: u64,
    /// Terms a worker tracked that the merge dropped because another worker
    /// saw and stopped tracking them. Zero for a single builder.
    pub merge_dropped: u64,
    /// Terms passing the CI threshold before the cap.
    pub passing_terms: u64,
}

/// One selected term.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexedTerm {
    pub term: Vec<u8>,
    /// Blocks holding the term.
    pub df: u64,
    /// Rows holding the term, over the whole output.
    pub rows_total: u64,
    /// `(block, rows)` for every block holding the term, blocks ascending,
    /// numbered over the whole output. Every block not listed counts zero.
    pub counts: Vec<(u64, u64)>,
}

impl IndexedTerm {
    /// The term's row count in `block`, zero where it is absent.
    pub fn count_at(&self, block: u64) -> u64 {
        match self.counts.binary_search_by_key(&block, |&(b, _)| b) {
            Ok(i) => self.counts.get(i).map_or(0, |&(_, c)| c),
            Err(_) => 0,
        }
    }
}

/// The selected terms of one output, in term byte order, and the build
/// figures. Holds counts only; encoding them is the container's job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CountIndexOutput {
    pub total_blocks: u64,
    pub terms: Vec<IndexedTerm>,
    pub stats: CountIndexStats,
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

/// A tracked term's `(block, rows)` over the whole output, blocks shifted by
/// `offset`.
fn decode_counts(e: &Entry, offset: u64) -> Result<Vec<(u64, u64)>, CountIndexError> {
    let mut out = Vec::with_capacity(e.df as usize);
    let mut pos = 0;
    let mut prev: Option<u64> = None;
    while pos < e.closed.len() {
        let gap = get_uvarint(&e.closed, &mut pos).map_err(|_| CountIndexError::CorruptCounts)?;
        let rows = get_uvarint(&e.closed, &mut pos).map_err(|_| CountIndexError::CorruptCounts)?;
        let block = match prev {
            None => u64::from(e.first_block) + gap,
            Some(p) => p + 1 + gap,
        };
        out.push((offset + block, rows + 1));
        prev = Some(block);
    }
    out.push((offset + u64::from(e.cur_block), u64::from(e.cur_count)));
    Ok(out)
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

/// Builds one output's count index, or one level-2 worker's part of it, in
/// one pass inside `share_bytes`.
///
/// `accounted_bytes()` covers every allocation the builder holds between
/// calls: the evicted-term filter, the hash index, the entry slab, a `u32`
/// of eviction scratch per slab slot, each tracked term's bytes and its count
/// vector. Each growth is checked against the share with the old and new
/// allocation both counted, before it happens, and any call that leaves the
/// figure above the share evicts before it returns; so the figure is at most
/// the share after every call. The allocator's own overhead is not counted.
///
/// # Abandoning an output
///
/// The builder evicts only terms it tracks. Counts a caller stages outside
/// it (the per-block counts of an open encode, which cannot be evicted)
/// still have to fit the same share. Before staging `n` more bytes, the
/// caller asks [`would_exceed(n)`](Self::would_exceed): `true` means the
/// staged bytes would not fit even if every tracked term were evicted, and
/// the caller abandons the index for the whole output (decision 7, "When a
/// share fills").
pub struct CountIndexBuilder {
    share: u64,
    tokenizer: TokenizerId,
    hasher: RandomState,
    slab: Vec<Entry>,
    /// Open-addressed linear-probe index into `slab`; length a power of two,
    /// at most three quarters full.
    index: Vec<u32>,
    filter: EvictedFilter,
    heap_bytes: u64,
    blocks: u32,
    open: bool,
    rows_in_block: u32,
    row: u64,
    evictions: u64,
    refusals: u64,
    peak: u64,
}

impl CountIndexBuilder {
    /// A builder bounded by `share_bytes`, stamping `tokenizer` (normally
    /// [`TOKENIZER_ID`](crate::tokenizer::TOKENIZER_ID)). One fifth of the
    /// share goes to the evicted-term filter at once.
    pub fn new(share_bytes: u64, tokenizer: TokenizerId) -> Result<Self, CountIndexError> {
        if share_bytes < MIN_SHARE_BYTES {
            return Err(CountIndexError::ShareTooSmall(share_bytes));
        }
        let filter = EvictedFilter::new(share_bytes)?;
        let mut builder = Self {
            share: share_bytes,
            tokenizer,
            hasher: RandomState::new(),
            slab: Vec::new(),
            index: Vec::new(),
            filter,
            heap_bytes: 0,
            blocks: 0,
            open: false,
            rows_in_block: 0,
            row: 0,
            evictions: 0,
            refusals: 0,
            peak: 0,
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

    /// Whether `extra_bytes` held outside the builder would push it past its
    /// share with every tracked term evicted: the filter and the table's
    /// slot arrays stay. See "Abandoning an output" above.
    pub fn would_exceed(&self, extra_bytes: u64) -> bool {
        self.filter
            .bytes()
            .saturating_add(self.fixed_table_bytes())
            .saturating_add(extra_bytes)
            > self.share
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
        let block = self.blocks - 1;
        for token in tokens {
            self.count(token.as_ref(), block);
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

    /// Selects CI(1/16, 4,096) among the tracked terms over `total_blocks`,
    /// which must equal the blocks this builder saw.
    pub fn finish(self, total_blocks: u64) -> Result<CountIndexOutput, CountIndexError> {
        let worker = self.finish_worker()?;
        if worker.blocks() != total_blocks {
            return Err(CountIndexError::BlockCountMismatch {
                built: worker.blocks(),
                given: total_blocks,
            });
        }
        merge_workers(vec![worker], &[0])
    }

    /// Ends a level-2 worker's builder for [`merge_workers`].
    pub fn finish_worker(self) -> Result<WorkerResult, CountIndexError> {
        if self.open {
            return Err(CountIndexError::BlockOpen);
        }
        Ok(WorkerResult { builder: self })
    }

    fn fixed_table_bytes(&self) -> u64 {
        self.index.capacity() as u64 * INDEX_SLOT_BYTES
            + self.slab.capacity() as u64 * SLAB_SLOT_BYTES
    }

    fn note_peak(&mut self, transient: u64) {
        self.peak = self
            .peak
            .max(self.accounted_bytes().saturating_add(transient));
    }

    fn count(&mut self, term: &[u8], block: u32) {
        let hash = self.hasher.hash_one(term);
        match self.find(term, hash) {
            Some(idx) => self.bump(idx, term, hash, block),
            None if self.filter.holds(hash) => self.refusals += 1,
            None => self.admit(term, hash, block),
        }
        if self.accounted_bytes() > self.share {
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
        self.accounted_bytes().saturating_add(need) <= self.share
            && (!slot || self.has_slot(self.slab.len()))
    }

    fn make_room(&mut self, need: u64, slot: bool) -> bool {
        if !self.fits(need, slot) {
            self.evict_to_low_water(need, slot);
        }
        self.fits(need, slot)
    }

    fn bump(&mut self, idx: usize, term: &[u8], hash: u64, block: u32) {
        let row = self.row;
        let Some(e) = self.slab.get_mut(idx) else {
            return;
        };
        if e.last_row == row {
            return;
        }
        e.last_row = row;
        e.rows_total += 1;
        if e.cur_block == block {
            // At most one count per row of this block, and rows per block
            // are bounded by u32 in add_row.
            e.cur_count += 1;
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
            e.cur_count = 1;
            e.df += 1;
        }
        self.note_peak(0);
    }

    fn admit(&mut self, term: &[u8], hash: u64, block: u32) {
        let cost = term.len() as u64;
        if !self.has_slot(self.slab.len()) {
            self.try_grow(cost);
        }
        if !self.make_room(cost, true) {
            self.filter.insert(hash);
            self.evictions += 1;
            return;
        }
        let entry = Entry {
            term: term.into(),
            hash,
            rows_total: 1,
            last_row: self.row,
            df: 1,
            first_block: block,
            prev_block: block,
            cur_block: block,
            cur_count: 1,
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
            cap.saturating_mul(2).max(MIN_SLAB).min(MAX_SLAB)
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
        if slab_bytes + index_bytes > fixed_limit
            || self.accounted_bytes() + transient + cost > self.share
        {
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
        let fixed = self.filter.bytes() + self.fixed_table_bytes();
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
                && fixed + heap + need <= self.share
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
        if let Some(moved_hash) = self.slab.get(idx).map(|m| m.hash) {
            if let Some(slot) = self.slot_holding(moved_from, moved_hash) {
                if let Some(v) = self.index.get_mut(slot) {
                    *v = idx as u32;
                }
            }
        }
    }

    fn lookup(&self, term: &[u8]) -> Lookup<'_> {
        let hash = self.hasher.hash_one(term);
        match self.find(term, hash).and_then(|i| self.slab.get(i)) {
            Some(e) => Lookup::Tracked(e),
            None if self.filter.holds(hash) => Lookup::Dropped,
            None => Lookup::Unseen,
        }
    }

    #[cfg(test)]
    fn is_tracked(&self, term: &[u8]) -> bool {
        self.find(term, self.hasher.hash_one(term)).is_some()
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
/// CI(1/16, 4,096) is applied to the merged counts.
pub fn merge_workers(
    parts: Vec<WorkerResult>,
    first_block_ordinals: &[u64],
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
    let mut workers: Vec<(u64, &CountIndexBuilder)> = first_block_ordinals
        .iter()
        .copied()
        .zip(parts.iter().map(|p| &p.builder))
        .collect();
    workers.sort_by_key(|&(ordinal, w)| (ordinal, w.blocks()));
    let mut total_blocks = 0u64;
    for &(ordinal, w) in &workers {
        if ordinal != total_blocks {
            return Err(CountIndexError::BadOrdinals(format!(
                "a worker starts at block {ordinal}, expected {total_blocks}"
            )));
        }
        total_blocks += w.blocks();
    }
    let tokenizer = workers
        .first()
        .map(|&(_, w)| w.tokenizer)
        .ok_or_else(|| CountIndexError::BadOrdinals("no workers".into()))?;
    if workers.iter().any(|&(_, w)| w.tokenizer != tokenizer) {
        return Err(CountIndexError::TokenizerMismatch);
    }

    let mut keys: Vec<&[u8]> = workers
        .iter()
        .flat_map(|&(_, w)| w.slab.iter().map(|e| &*e.term))
        .collect();
    keys.sort_unstable();
    keys.dedup();

    let mut merge_dropped = 0u64;
    let mut eligible: Vec<(&[u8], u64, u64)> = Vec::new();
    'keys: for key in keys {
        let (mut df, mut rows) = (0u64, 0u64);
        for &(_, w) in &workers {
            match w.lookup(key) {
                Lookup::Tracked(e) => {
                    df += u64::from(e.df);
                    rows += e.rows_total;
                }
                Lookup::Dropped => {
                    merge_dropped += 1;
                    continue 'keys;
                }
                Lookup::Unseen => {}
            }
        }
        eligible.push((key, df, rows));
    }

    eligible.retain(|&(_, df, _)| df.saturating_mul(CI_DIVISOR) > total_blocks);
    let passing_terms = eligible.len() as u64;
    eligible.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
    eligible.truncate(CI_CAP);
    eligible.sort_unstable_by(|a, b| a.0.cmp(b.0));

    let mut terms = Vec::with_capacity(eligible.len());
    for (key, df, rows_total) in eligible {
        let mut counts = Vec::with_capacity(usize::try_from(df).unwrap_or(0));
        for &(ordinal, w) in &workers {
            if let Lookup::Tracked(e) = w.lookup(key) {
                counts.extend(decode_counts(e, ordinal)?);
            }
        }
        terms.push(IndexedTerm {
            term: key.to_vec(),
            df,
            rows_total,
            counts,
        });
    }

    let stats = CountIndexStats {
        tokenizer,
        share_bytes: workers.iter().map(|&(_, w)| w.share).sum(),
        evictions: workers.iter().map(|&(_, w)| w.evictions).sum(),
        filter_refusals: workers.iter().map(|&(_, w)| w.refusals).sum(),
        peak_accounted_bytes: workers.iter().map(|&(_, w)| w.peak).sum(),
        merge_dropped,
        passing_terms,
    };
    Ok(CountIndexOutput {
        total_blocks,
        terms,
        stats,
    })
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::tokenizer::{TOKENIZER_ID, tokens};
    use proptest::prelude::*;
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

    /// Feeds `corpus`, asserting the share after every row and block.
    fn feed(b: &mut CountIndexBuilder, corpus: &[Vec<Vec<Vec<u8>>>]) {
        for block in corpus {
            b.begin_block().unwrap();
            for row in block {
                b.add_row(row).unwrap();
                assert!(b.accounted_bytes() <= b.share_bytes());
            }
            b.end_block().unwrap();
            assert!(
                b.accounted_bytes() <= b.share_bytes(),
                "accounted {} > share {}",
                b.accounted_bytes(),
                b.share_bytes()
            );
            assert_eq!(b.heap_bytes, b.recount_heap());
        }
    }

    fn build(share: u64, corpus: &[Vec<Vec<Vec<u8>>>]) -> CountIndexOutput {
        let mut b = CountIndexBuilder::new(share, TOKENIZER_ID).unwrap();
        feed(&mut b, corpus);
        b.finish(corpus.len() as u64).unwrap()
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
            assert_eq!(t.counts, want, "counts of {:?}", t.term);
            assert!(t.df * CI_DIVISOR > out.total_blocks);
        }
    }

    fn emitted(out: &CountIndexOutput) -> BTreeSet<Vec<u8>> {
        out.terms.iter().map(|t| t.term.clone()).collect()
    }

    fn row(terms: &[&str]) -> Vec<Vec<u8>> {
        terms.iter().map(|t| t.as_bytes().to_vec()).collect()
    }

    fn term(id: u16) -> Vec<u8> {
        format!("{id:x}")
            .repeat(1 + usize::from(id % 5))
            .into_bytes()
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
        assert_eq!(t.counts, vec![(0, 8192)]);
        assert_eq!(t.count_at(0), 8192);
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

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]

        #[test]
        fn builder_exact_against_unbounded_census(
            ids in corpus_strategy(),
            share in MIN_SHARE_BYTES..24_576u64,
            workers in 1usize..=3,
        ) {
            let corpus = to_corpus(&ids);
            let c = census(&corpus);
            let total = corpus.len() as u64;

            let out = build(share, &corpus);
            assert_exact(&out, &c);
            prop_assert!(out.stats.peak_accounted_bytes <= share);
            if out.stats.evictions == 0 && out.stats.filter_refusals == 0 {
                prop_assert_eq!(emitted(&out), census_selection(&c, total));
            }

            // The same corpus split over level-2 workers, passed in reverse.
            let n = corpus.len();
            let bounds: Vec<usize> = (0..=workers).map(|i| i * n / workers).collect();
            let mut parts = Vec::new();
            let mut ordinals = Vec::new();
            for w in bounds.windows(2).rev() {
                let mut b = CountIndexBuilder::new(share, TOKENIZER_ID).unwrap();
                feed(&mut b, &corpus[w[0]..w[1]]);
                parts.push(b.finish_worker().unwrap());
                ordinals.push(w[0] as u64);
            }
            let merged = merge_workers(parts, &ordinals).unwrap();
            prop_assert_eq!(merged.total_blocks, total);
            assert_exact(&merged, &c);
            if merged.stats.evictions == 0 && merged.stats.filter_refusals == 0 {
                prop_assert_eq!(emitted(&merged), census_selection(&c, total));
            }
        }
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
            let mut b = CountIndexBuilder::new(share, TOKENIZER_ID).unwrap();
            feed(&mut b, &corpus);
            let out = b.finish(150).unwrap();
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
        let mut b = CountIndexBuilder::new(MIN_SHARE_BYTES, TOKENIZER_ID).unwrap();
        feed(&mut b, &corpus);
        assert!(b.is_tracked(b"a") && b.is_tracked(b"b") && b.is_tracked(b"c"));
        let out = b.finish(4).unwrap();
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
        let mut b = CountIndexBuilder::new(16_384, TOKENIZER_ID).unwrap();
        feed(&mut b, &corpus[..=100]);
        assert!(!b.is_tracked(b"victim"), "the flood did not evict victim");
        let refusals = b.refusals;
        feed(&mut b, &corpus[101..]);
        assert!(!b.is_tracked(b"victim"), "victim was re-admitted");
        assert!(b.refusals - refusals >= 100);
        let out = b.finish(201).unwrap();
        assert!(!emitted(&out).contains(b"victim".as_slice()));
        assert!(emitted(&out).contains(b"h".as_slice()));
        assert_exact(&out, &c);
    }

    #[test]
    fn filter_false_positive_costs_coverage_only() {
        // 20,000 distinct terms through a 4 KiB share: nearly all are evicted
        // into a 6,528-bit filter, which saturates it.
        let mut corpus: Corpus = (0..20)
            .map(|b| {
                (0..1000)
                    .map(|i| vec![format!("fill{b}x{i}").into_bytes()])
                    .collect()
            })
            .collect();
        // Then 64 terms never seen before, in every one of 40 more blocks.
        for _ in 0..40 {
            corpus.push(
                (0..64)
                    .map(|i| vec![format!("new{i}").into_bytes()])
                    .collect(),
            );
        }
        let c = census(&corpus);
        let mut b = CountIndexBuilder::new(MIN_SHARE_BYTES, TOKENIZER_ID).unwrap();
        feed(&mut b, &corpus);
        let out = b.finish(60).unwrap();
        assert!(out.stats.filter_refusals > 0);
        let got = emitted(&out);
        let refused = (0..64)
            .filter(|i| !got.contains(format!("new{i}").as_bytes()))
            .count();
        assert!(refused > 0, "no new term was refused: {:?}", out.stats);
        assert_exact(&out, &c);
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
        let mut b = CountIndexBuilder::new(MIN_SHARE_BYTES, TOKENIZER_ID).unwrap();
        feed(&mut b, &corpus);
        assert!(b.evictions > 0);
        assert!(
            b.is_tracked(b"old"),
            "an established term was evicted before fresh ones"
        );
        let out = b.finish(100).unwrap();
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
        let mut b = CountIndexBuilder::new(share, TOKENIZER_ID).unwrap();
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
        let out = merge_workers(vec![worker(1 << 20, &b), worker(1 << 20, &a)], &[4, 0]).unwrap();
        assert_eq!(out.total_blocks, 10);
        assert_exact(&out, &c);
        assert_eq!(emitted(&out), census_selection(&c, 10));
        let get = |t: &str| out.terms.iter().find(|x| x.term == t.as_bytes()).unwrap();
        assert_eq!(get("both").rows_total, 14);
        let onlya = get("onlya");
        assert_eq!(onlya.counts, vec![(0, 1), (1, 1), (2, 1), (3, 1)]);
        assert_eq!(onlya.count_at(7), 0);
        let onlyb = get("onlyb");
        assert_eq!(onlyb.counts.first(), Some(&(4, 1)));
        assert_eq!(onlyb.df, 6);
        assert_eq!(out.stats.merge_dropped, 0);
        // "rare" is in one block of 10: 16 > 10, so it passes too.
        assert_eq!(get("rare").counts, vec![(2, 1)]);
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
            let mut builder = CountIndexBuilder::new(16_384, TOKENIZER_ID).unwrap();
            feed(&mut builder, &b);
            assert!(!builder.is_tracked(b"x"), "B did not evict x");
            assert!(builder.is_tracked(b"keep"));
            builder.finish_worker().unwrap()
        };
        let whole: Corpus = a.iter().chain(b.iter()).cloned().collect();
        let c = census(&whole);
        // x passes a census over all 200 blocks: 51 * 16 > 200.
        assert!(census_selection(&c, 200).contains(b"x".as_slice()));
        let out = merge_workers(vec![worker(1 << 20, &a), wb], &[0, 50]).unwrap();
        assert!(!emitted(&out).contains(b"x".as_slice()));
        assert!(emitted(&out).contains(b"keep".as_slice()));
        assert!(out.stats.merge_dropped >= 1);
        assert_exact(&out, &c);
    }

    #[test]
    fn merge_rejects_gaps_overlaps_and_tokenizer_mismatch() {
        let a: Corpus = vec![vec![row(&["t"])]; 3];
        let gap = merge_workers(vec![worker(1 << 16, &a), worker(1 << 16, &a)], &[0, 4]);
        assert!(matches!(gap, Err(CountIndexError::BadOrdinals(_))));
        let overlap = merge_workers(vec![worker(1 << 16, &a), worker(1 << 16, &a)], &[0, 2]);
        assert!(matches!(overlap, Err(CountIndexError::BadOrdinals(_))));
        let late = merge_workers(vec![worker(1 << 16, &a)], &[1]);
        assert!(matches!(late, Err(CountIndexError::BadOrdinals(_))));
        let other = TokenizerId {
            rules: TOKENIZER_ID.rules + 1,
            ..TOKENIZER_ID
        };
        let mut b = CountIndexBuilder::new(1 << 16, other).unwrap();
        feed(&mut b, &a);
        let mixed = merge_workers(
            vec![worker(1 << 16, &a), b.finish_worker().unwrap()],
            &[0, 3],
        );
        assert_eq!(mixed.err(), Some(CountIndexError::TokenizerMismatch));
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

    #[test]
    fn would_exceed_counts_what_eviction_cannot_free() {
        let mut b = CountIndexBuilder::new(MIN_SHARE_BYTES, TOKENIZER_ID).unwrap();
        let floor = b.filter.bytes();
        assert!(!b.would_exceed(MIN_SHARE_BYTES - floor));
        assert!(b.would_exceed(MIN_SHARE_BYTES - floor + 1));
        feed(&mut b, &churn_corpus(10, 50));
        let fixed = b.filter.bytes() + b.fixed_table_bytes();
        assert!(fixed > floor);
        assert!(!b.would_exceed(MIN_SHARE_BYTES - fixed));
        assert!(b.would_exceed(MIN_SHARE_BYTES - fixed + 1));
        assert!(b.would_exceed(u64::MAX));
    }

    #[test]
    fn call_order_is_checked() {
        let mut b = CountIndexBuilder::new(MIN_SHARE_BYTES, TOKENIZER_ID).unwrap();
        assert_eq!(b.add_row(["a"]), Err(CountIndexError::NoOpenBlock));
        assert_eq!(b.end_block(), Err(CountIndexError::NoOpenBlock));
        b.begin_block().unwrap();
        assert_eq!(b.begin_block(), Err(CountIndexError::BlockOpen));
        b.add_row(["a"]).unwrap();
        b.end_block().unwrap();
        assert_eq!(
            b.finish(2).err(),
            Some(CountIndexError::BlockCountMismatch { built: 1, given: 2 })
        );
    }
}
