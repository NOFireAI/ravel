//! Count index (issue #5165, ADR-5165 step S1b): per compaction output, the
//! per-block row counts of the output's frequent body tokens, measured offline.
//! Report-only, like the rest of the census: nothing in production calls it,
//! and no layout here is a persistent format. `count_index_probe` writes the
//! encoded index to a scratch bucket only to time a cold read of it.
//!
//! `CI(divisor, cap)` over one output of `blocks` blocks holds the terms with
//! `df * divisor > blocks` ([`CiRule::passes`]), at most `cap` of them, chosen
//! by block frequency and then by term bytes ([`select_terms`]). It carries no
//! locators and no row sets:
//!
//! - **dictionary**: the chosen terms, sorted, front coded in blocks of
//!   [`super::DICT_BLOCK_TERMS`] as the census's base dictionary is, each block
//!   and the sparse index zstd compressed. An entry carries the term's block
//!   count, its payload form and its payload length; a block's header carries
//!   the payload offset of its first term.
//! - **payload**: per term the smaller of a bitset over every block followed
//!   by the per-block counts minus one, bit packed in runs, and a dense count
//!   vector over every block, bit packed in runs ([`encode_counts`]); the
//!   bitset form on a tie.
//! - **metadata**: the tokenizer id, the rule id, the divisor, the cap, the
//!   output's block count, the term count and the three layer lengths.
//! - **trailer**: the sparse index's and the metadata's lengths, two u32 LE,
//!   [`CI_TRAILER_LEN`] bytes.
//!
//! [`BoundedCiBuilder`] builds `CI(16, 4096)` from two passes over an output:
//! a count-min sketch of each term's block frequency, then exact counts for the
//! terms the sketch cannot rule out. A sketch never underestimates, so every
//! term that passes the rule is tracked from its first block, and its counts
//! equal the full census's. Its memory is the sketch plus those candidates;
//! the candidate set has no cap of its own.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use ravel_codec::tokenizer::for_each_token_bytes;
use ravel_logseg::RlogConfig;
use ravel_logseg::varint::{get_uvarint, put_uvarint};
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, MultipartUpload, ObjectMeta,
    ObjectStoreBackend, PageToken, Pin, PinnedRead, PutOptions, PutOutcome, StoreError,
};
use serde::{Deserialize, Serialize};

use super::{DictEncoder, Figure, MAX_BLOCK_ROWS, OutputKey, PACK_RUN, TOKENIZER_ID, pack_runs};

/// The divisors the census reports `ci_share` at.
pub const CI_DIVISORS: [u64; 3] = [16, 64, 256];
/// The divisor of the approved rule: the bounded builder, the probe and the
/// figure 6 counts use it.
pub const CI_DIVISOR: u64 = 16;
/// The most terms one output's count index holds.
pub const CI_CAP: usize = 4_096;
/// The caps of the per-object variant, one dictionary per object, at
/// [`CI_DIVISOR`].
pub const CI_PER_OBJECT_CAPS: [usize; 2] = [1_024, 4_096];
/// Names the rule in the metadata: a term is indexed when its block count
/// times the divisor is more than the output's blocks.
pub const CI_RULE_ID: &str = "df_times_divisor_gt_blocks";
/// Rows of the bounded builder's count-min sketch.
pub const CI_SKETCH_DEPTH: usize = 4;
/// Cells per sketch row, by default; a power of two.
pub const CI_SKETCH_WIDTH: usize = 1 << 20;
/// The widest sketch row: a cell's index over every row must fit a u32.
pub const CI_SKETCH_WIDTH_MAX: usize = 1 << 30;
/// Bytes the probe reads from an object's tail first: the trailer, metadata
/// and sparse index, and on a small object everything.
pub const CI_TAIL_READ: u64 = 4_096;
/// The trailer of a count index: the sparse index's and metadata's lengths,
/// each a u32 LE.
pub const CI_TRAILER_LEN: u64 = 8;

/// The sketch row width a builder asked for `requested` cells uses: at least
/// 64, rounded up to a power of two. Refused above [`CI_SKETCH_WIDTH_MAX`].
pub fn sketch_width(requested: usize) -> Result<usize, String> {
    if requested > CI_SKETCH_WIDTH_MAX {
        return Err(format!(
            "--ci-sketch-width {requested} is above 2^30 ({CI_SKETCH_WIDTH_MAX}): the sketch's \
             cell index is a u32 over {CI_SKETCH_DEPTH} rows"
        ));
    }
    Ok(requested.max(64).next_power_of_two())
}

/// The rule and cap of one count index.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CiRule {
    pub divisor: u64,
    pub cap: usize,
}

impl CiRule {
    pub const fn new(divisor: u64, cap: usize) -> Self {
        CiRule { divisor, cap }
    }

    /// The approved rule, `CI(16, 4096)`.
    pub const APPROVED: CiRule = CiRule::new(CI_DIVISOR, CI_CAP);

    /// True when a term in `df` of `blocks` blocks passes the threshold.
    pub fn passes(&self, df: u64, blocks: u64) -> bool {
        df.saturating_mul(self.divisor) > blocks
    }
}

/// One term's `(block, distinct rows)` pairs over one unit, blocks ascending,
/// every count at least 1.
pub type BlockCounts = Vec<(u64, u64)>;

/// The terms a count index holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Selection {
    /// Indices into the terms given, in term byte order.
    pub chosen: Vec<usize>,
    /// Terms passing the threshold before the cap.
    pub passing: u64,
    /// `(df, blocks)` of the most frequent term the cap left out; `None` when
    /// it left none out.
    pub left_out: Option<(u64, u64)>,
}

/// The terms of `terms` (with block counts `dfs`) that `rule` indexes over
/// `blocks` blocks: those passing the threshold, the `rule.cap` of them in the
/// most blocks, ties by term bytes ascending.
pub fn select_terms<T: AsRef<[u8]>>(
    terms: &[T],
    dfs: &[u64],
    blocks: u64,
    rule: CiRule,
) -> Selection {
    let mut passing: Vec<usize> = (0..terms.len().min(dfs.len()))
        .filter(|&i| rule.passes(dfs[i], blocks))
        .collect();
    let count = passing.len() as u64;
    passing.sort_unstable_by(|&a, &b| {
        dfs[b]
            .cmp(&dfs[a])
            .then_with(|| terms[a].as_ref().cmp(terms[b].as_ref()))
    });
    let left_out = passing.get(rule.cap).map(|&i| (dfs[i], blocks));
    passing.truncate(rule.cap);
    passing.sort_unstable_by(|&a, &b| terms[a].as_ref().cmp(terms[b].as_ref()));
    Selection {
        chosen: passing,
        passing: count,
        left_out,
    }
}

/// The form one term's payload takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CiForm {
    /// A bitset over every block, then each held block's count minus one.
    Bitset,
    /// Each block's count, zero where the term is absent.
    Dense,
}

impl CiForm {
    fn code(self) -> u64 {
        match self {
            CiForm::Bitset => 0,
            CiForm::Dense => 1,
        }
    }

    fn of_code(code: u64) -> Result<Self, String> {
        match code {
            0 => Ok(CiForm::Bitset),
            1 => Ok(CiForm::Dense),
            other => Err(format!("payload form {other} names no form")),
        }
    }
}

/// Appends the smaller encoding of `counts` over `blocks` blocks to `out`, the
/// bitset form on a tie, and returns the form chosen.
pub fn encode_counts(
    counts: &[(u64, u64)],
    blocks: u64,
    out: &mut Vec<u8>,
) -> Result<CiForm, String> {
    let n = usize::try_from(blocks).map_err(|_| "more blocks than a usize names".to_string())?;
    let mut bitset = vec![0u8; n.div_ceil(8)];
    let mut dense_values = vec![0u64; n];
    let mut minus_one = Vec::with_capacity(counts.len());
    let mut last: Option<u64> = None;
    for &(b, c) in counts {
        if b >= blocks || c == 0 || last.is_some_and(|l| l >= b) {
            return Err(format!(
                "count ({b}, {c}) is out of order, zero or past {blocks} blocks"
            ));
        }
        last = Some(b);
        bitset[(b / 8) as usize] |= 1 << (b % 8);
        dense_values[b as usize] = c;
        minus_one.push(c - 1);
    }
    pack_runs(&minus_one, &mut bitset);
    let mut dense = Vec::new();
    pack_runs(&dense_values, &mut dense);
    if dense.len() < bitset.len() {
        out.extend_from_slice(&dense);
        Ok(CiForm::Dense)
    } else {
        out.extend_from_slice(&bitset);
        Ok(CiForm::Bitset)
    }
}

/// Reads `n` values packed by [`pack_runs`] from the front of `buf`; returns
/// them and the bytes they took.
fn unpack_runs(buf: &[u8], n: usize) -> Result<(Vec<u64>, usize), String> {
    let mut out = Vec::with_capacity(n);
    let mut pos = 0usize;
    while out.len() < n {
        let run = (n - out.len()).min(PACK_RUN);
        let width = usize::from(*buf.get(pos).ok_or("packed run past the payload")?);
        if width > 64 {
            return Err(format!("packed run width {width}"));
        }
        pos += 1;
        let need = (run * width).div_ceil(8);
        let packed = buf
            .get(pos..pos + need)
            .ok_or("packed run past the payload")?;
        for i in 0..run {
            let mut v = 0u64;
            for bit in 0..width {
                let at = i * width + bit;
                if packed[at / 8] & (1 << (at % 8)) != 0 {
                    v |= 1 << bit;
                }
            }
            out.push(v);
        }
        pos += need;
    }
    Ok((out, pos))
}

/// The counts a payload of form `form` holds for a term in `df` of `blocks`
/// blocks. The payload must be exactly the term's.
pub fn decode_counts(
    payload: &[u8],
    form: CiForm,
    df: u64,
    blocks: u64,
) -> Result<BlockCounts, String> {
    let n = usize::try_from(blocks).map_err(|_| "more blocks than a usize names".to_string())?;
    let (counts, used) = match form {
        CiForm::Bitset => {
            let bits = payload
                .get(..n.div_ceil(8))
                .ok_or("bitset past the payload")?;
            let held: Vec<u64> = (0..blocks)
                .filter(|b| bits[(b / 8) as usize] & (1 << (b % 8)) != 0)
                .collect();
            if held.len() as u64 != df {
                return Err(format!(
                    "bitset holds {} blocks, the entry {df}",
                    held.len()
                ));
            }
            let (minus, used) = unpack_runs(&payload[bits.len()..], held.len())?;
            let counts = held
                .into_iter()
                .zip(minus)
                .map(|(b, m)| (b, m + 1))
                .collect();
            (counts, bits.len() + used)
        }
        CiForm::Dense => {
            let (values, used) = unpack_runs(payload, n)?;
            let counts: BlockCounts = values
                .into_iter()
                .enumerate()
                .filter(|(_, c)| *c > 0)
                .map(|(b, c)| (b as u64, c))
                .collect();
            if counts.len() as u64 != df {
                return Err(format!(
                    "dense vector holds {} blocks, the entry {df}",
                    counts.len()
                ));
            }
            (counts, used)
        }
    };
    if used != payload.len() {
        return Err(format!(
            "payload of {} bytes, {used} decoded",
            payload.len()
        ));
    }
    Ok(counts)
}

/// Encoded bytes of each count-index layer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CiLayerBytes {
    pub dictionary: u64,
    pub payload: u64,
    pub metadata: u64,
    /// [`CI_TRAILER_LEN`] per index.
    #[serde(default)]
    pub trailer: u64,
}

impl CiLayerBytes {
    /// Every layer, the trailer included: the bytes of [`CiEncoded::to_object`].
    pub fn total(&self) -> u64 {
        self.dictionary + self.payload + self.metadata + self.trailer
    }

    fn add(&mut self, o: &CiLayerBytes) {
        self.dictionary += o.dictionary;
        self.payload += o.payload;
        self.metadata += o.metadata;
        self.trailer += o.trailer;
    }
}

/// One unit's count index, every layer encoded.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CiEncoded {
    pub dictionary_blocks: Vec<u8>,
    pub dictionary_index: Vec<u8>,
    pub payload: Vec<u8>,
    pub metadata: Vec<u8>,
    pub blocks: u64,
    pub terms: u64,
    pub dense_terms: u64,
    pub bitset_terms: u64,
}

impl CiEncoded {
    pub fn bytes(&self) -> CiLayerBytes {
        CiLayerBytes {
            dictionary: (self.dictionary_blocks.len() + self.dictionary_index.len()) as u64,
            payload: self.payload.len() as u64,
            metadata: self.metadata.len() as u64,
            trailer: CI_TRAILER_LEN,
        }
    }

    /// blake3 of every layer in object order: equal digests, equal bytes.
    pub fn digest(&self) -> [u8; 32] {
        let mut h = blake3::Hasher::new();
        h.update(&self.dictionary_blocks);
        h.update(&self.payload);
        h.update(&self.dictionary_index);
        h.update(&self.metadata);
        *h.finalize().as_bytes()
    }

    /// The probe's object: dictionary blocks, payload, sparse index, metadata,
    /// then the sparse index's and metadata's lengths as u32 LE.
    pub fn to_object(&self) -> Result<Vec<u8>, String> {
        let index_len = u32::try_from(self.dictionary_index.len())
            .map_err(|_| "sparse index past u32".to_string())?;
        let meta_len =
            u32::try_from(self.metadata.len()).map_err(|_| "metadata past u32".to_string())?;
        let mut out = Vec::with_capacity(
            self.dictionary_blocks.len()
                + self.payload.len()
                + self.dictionary_index.len()
                + self.metadata.len()
                + CI_TRAILER_LEN as usize,
        );
        out.extend_from_slice(&self.dictionary_blocks);
        out.extend_from_slice(&self.payload);
        out.extend_from_slice(&self.dictionary_index);
        out.extend_from_slice(&self.metadata);
        out.extend_from_slice(&index_len.to_le_bytes());
        out.extend_from_slice(&meta_len.to_le_bytes());
        Ok(out)
    }

    /// `term`'s counts read from the encoded layers alone; `None` when the
    /// index does not hold it.
    pub fn lookup(&self, term: &[u8]) -> Result<Option<BlockCounts>, String> {
        let meta = CiMeta::parse(&self.metadata)?;
        let sparse = parse_sparse(&self.dictionary_index)?;
        let Some((start, end)) = dict_block_range(&sparse, term, meta.dictionary_blocks_len) else {
            return Ok(None);
        };
        let block = self
            .dictionary_blocks
            .get(start as usize..end as usize)
            .ok_or("dictionary block past the layer")?;
        let Some(entry) = find_entry(block, term)? else {
            return Ok(None);
        };
        let payload = self
            .payload
            .get(entry.offset as usize..(entry.offset + entry.len) as usize)
            .ok_or("payload past the layer")?;
        decode_counts(payload, entry.form, entry.df, meta.blocks).map(Some)
    }

    fn capacity(&self) -> u64 {
        (self.dictionary_blocks.capacity()
            + self.dictionary_index.capacity()
            + self.payload.capacity()
            + self.metadata.capacity()) as u64
    }
}

/// What a count index's metadata says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CiMeta {
    pub divisor: u64,
    pub cap: u64,
    pub blocks: u64,
    pub terms: u64,
    pub dictionary_blocks_len: u64,
    pub dictionary_index_len: u64,
    pub payload_len: u64,
}

impl CiMeta {
    pub fn parse(meta: &[u8]) -> Result<Self, String> {
        let mut p = 0usize;
        let tok_len = get_uvarint(meta, &mut p).map_err(|e| format!("metadata: {e}"))? as usize;
        let tok = meta.get(p..p + tok_len).ok_or("metadata: tokenizer id")?;
        if tok != TOKENIZER_ID.as_bytes() {
            return Err(format!(
                "metadata names tokenizer {:?}, not {TOKENIZER_ID}",
                String::from_utf8_lossy(tok)
            ));
        }
        p += tok_len;
        let rule_len = get_uvarint(meta, &mut p).map_err(|e| format!("metadata: {e}"))? as usize;
        let rule = meta.get(p..p + rule_len).ok_or("metadata: rule id")?;
        if rule != CI_RULE_ID.as_bytes() {
            return Err(format!(
                "metadata names rule {:?}, not {CI_RULE_ID}",
                String::from_utf8_lossy(rule)
            ));
        }
        p += rule_len;
        let mut v = [0u64; 7];
        for x in &mut v {
            *x = get_uvarint(meta, &mut p).map_err(|e| format!("metadata: {e}"))?;
        }
        if p != meta.len() {
            return Err(format!("metadata of {} bytes, {p} parsed", meta.len()));
        }
        Ok(CiMeta {
            divisor: v[0],
            cap: v[1],
            blocks: v[2],
            terms: v[3],
            dictionary_blocks_len: v[4],
            dictionary_index_len: v[5],
            payload_len: v[6],
        })
    }
}

/// Each dictionary block's first term and offset into the dictionary blocks.
fn parse_sparse(index: &[u8]) -> Result<Vec<(Vec<u8>, u64)>, String> {
    let raw = zstd::decode_all(index).map_err(|e| format!("sparse index: {e}"))?;
    let mut pos = 0usize;
    let n = get_uvarint(&raw, &mut pos).map_err(|e| format!("sparse index: {e}"))?;
    let mut out = Vec::new();
    for _ in 0..n {
        let len = get_uvarint(&raw, &mut pos).map_err(|e| format!("sparse index: {e}"))? as usize;
        let first = raw
            .get(pos..pos + len)
            .ok_or("sparse index: term")?
            .to_vec();
        pos += len;
        let off = get_uvarint(&raw, &mut pos).map_err(|e| format!("sparse index: {e}"))?;
        out.push((first, off));
    }
    if pos != raw.len() {
        return Err("sparse index: trailing bytes".into());
    }
    Ok(out)
}

/// The byte range of the dictionary block that would hold `term`.
fn dict_block_range(sparse: &[(Vec<u8>, u64)], term: &[u8], blocks_len: u64) -> Option<(u64, u64)> {
    let at = sparse.partition_point(|(f, _)| f.as_slice() <= term);
    let i = at.checked_sub(1)?;
    let start = sparse[i].1;
    let end = sparse.get(i + 1).map_or(blocks_len, |n| n.1);
    Some((start, end))
}

struct DictHit {
    df: u64,
    form: CiForm,
    offset: u64,
    len: u64,
}

/// Scans one dictionary block (its length prefix included) for `term`.
fn find_entry(block: &[u8], term: &[u8]) -> Result<Option<DictHit>, String> {
    let mut p = 0usize;
    let zlen = get_uvarint(block, &mut p).map_err(|e| format!("dictionary block: {e}"))? as usize;
    let z = block.get(p..p + zlen).ok_or("dictionary block: length")?;
    let raw = zstd::decode_all(z).map_err(|e| format!("dictionary block: {e}"))?;
    let mut q = 0usize;
    let next = |q: &mut usize| get_uvarint(&raw, q).map_err(|e| format!("dictionary block: {e}"));
    let mut offset = next(&mut q)?;
    let mut cur: Vec<u8> = Vec::new();
    while q < raw.len() {
        let shared = next(&mut q)? as usize;
        let suffix = next(&mut q)? as usize;
        if shared > cur.len() {
            return Err("dictionary block: shared prefix past the last term".into());
        }
        cur.truncate(shared);
        cur.extend_from_slice(raw.get(q..q + suffix).ok_or("dictionary block: suffix")?);
        q += suffix;
        let df = next(&mut q)?;
        let form = CiForm::of_code(next(&mut q)?)?;
        let len = next(&mut q)?;
        if cur == term {
            return Ok(Some(DictHit {
                df,
                form,
                offset,
                len,
            }));
        }
        offset += len;
    }
    Ok(None)
}

/// Encodes one count index, terms given in ascending byte order.
pub struct CiEncoder {
    rule: CiRule,
    out: CiEncoded,
    dict: DictEncoder,
    prev: Option<Vec<u8>>,
}

impl CiEncoder {
    /// An encoder for `terms` terms over `blocks` blocks.
    pub fn new(rule: CiRule, blocks: u64, terms: usize) -> Self {
        CiEncoder {
            rule,
            out: CiEncoded {
                blocks,
                ..CiEncoded::default()
            },
            dict: DictEncoder::new_count(terms),
            prev: None,
        }
    }

    pub fn add(&mut self, term: &[u8], counts: &[(u64, u64)]) -> Result<(), String> {
        if self.prev.as_deref().is_some_and(|p| p >= term) {
            return Err("count index terms out of order".into());
        }
        self.prev = Some(term.to_vec());
        self.dict
            .begin(term, Some(&mut self.out.dictionary_blocks))?;
        let p0 = self.out.payload.len();
        let form = encode_counts(counts, self.out.blocks, &mut self.out.payload)?;
        match form {
            CiForm::Bitset => self.out.bitset_terms += 1,
            CiForm::Dense => self.out.dense_terms += 1,
        }
        let len = (self.out.payload.len() - p0) as u64;
        self.dict
            .entry_count(term, counts.len() as u64, form.code(), len);
        self.out.terms += 1;
        Ok(())
    }

    /// Bytes the encoder holds.
    pub fn capacity(&self) -> u64 {
        self.out.capacity() + self.dict.capacity()
    }

    pub fn finish(mut self) -> Result<CiEncoded, String> {
        let index = self.dict.finish(Some(&mut self.out.dictionary_blocks))?;
        self.out.dictionary_index = index;
        let meta = &mut self.out.metadata;
        put_uvarint(meta, TOKENIZER_ID.len() as u64);
        meta.extend_from_slice(TOKENIZER_ID.as_bytes());
        put_uvarint(meta, CI_RULE_ID.len() as u64);
        meta.extend_from_slice(CI_RULE_ID.as_bytes());
        put_uvarint(meta, self.rule.divisor);
        put_uvarint(meta, self.rule.cap as u64);
        put_uvarint(meta, self.out.blocks);
        put_uvarint(meta, self.out.terms);
        put_uvarint(meta, self.out.dictionary_blocks.len() as u64);
        put_uvarint(meta, self.out.dictionary_index.len() as u64);
        put_uvarint(meta, self.out.payload.len() as u64);
        Ok(self.out)
    }
}

/// One term passing the approved rule, with a digest of its counts, so two
/// builders' counts compare without holding both.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TermDigest {
    pub term: Box<[u8]>,
    pub df: u64,
    pub digest: [u8; 32],
}

/// blake3 over the `(block, count)` pairs as varints.
pub fn counts_digest(counts: &[(u64, u64)]) -> [u8; 32] {
    let mut buf = Vec::with_capacity(counts.len() * 4);
    for &(b, c) in counts {
        put_uvarint(&mut buf, b);
        put_uvarint(&mut buf, c);
    }
    *blake3::hash(&buf).as_bytes()
}

/// Terms of `a` and `b` (each in term order) whose block count or counts
/// differ, or that one holds and the other does not.
pub fn count_mismatches(a: &[TermDigest], b: &[TermDigest]) -> u64 {
    let (mut i, mut j, mut n) = (0, 0, 0u64);
    while i < a.len() || j < b.len() {
        match (a.get(i), b.get(j)) {
            (Some(x), Some(y)) if x.term == y.term => {
                if x.df != y.df || x.digest != y.digest {
                    n += 1;
                }
                i += 1;
                j += 1;
            }
            (Some(x), Some(y)) if x.term < y.term => {
                n += 1;
                i += 1;
            }
            (Some(_), Some(_)) => {
                n += 1;
                j += 1;
            }
            (Some(_), None) => {
                n += 1;
                i += 1;
            }
            (None, Some(_)) => {
                n += 1;
                j += 1;
            }
            (None, None) => break,
        }
    }
    n
}

/// Decodes a census term's postings: `(block gap, rows)` varint pairs, the
/// first gap the block itself.
pub(super) fn decode_postings(postings: &[u8]) -> Result<BlockCounts, String> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    let mut at = 0u64;
    while pos < postings.len() {
        let gap = get_uvarint(postings, &mut pos).map_err(|e| e.to_string())?;
        let rows = get_uvarint(postings, &mut pos).map_err(|e| e.to_string())?;
        at = if out.is_empty() { gap } else { at + gap };
        out.push((at, rows));
    }
    Ok(out)
}

/// One rule's figures over one unit, or summed over units.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CiRuleFigures {
    pub bytes: CiLayerBytes,
    /// Terms passing the threshold before the cap, summed over units.
    pub terms_passing: u64,
    /// The most terms passing in any one unit.
    pub terms_passing_max: u64,
    /// Terms the index holds, after the cap.
    pub terms_indexed: u64,
    pub dense_terms: u64,
    pub bitset_terms: u64,
    /// `(df, blocks)` of the term with the largest block share the cap left
    /// out of any unit.
    pub left_out: Option<(u64, u64)>,
}

impl CiRuleFigures {
    fn of(encoded: &CiEncoded, sel: &Selection) -> Self {
        CiRuleFigures {
            bytes: encoded.bytes(),
            terms_passing: sel.passing,
            terms_passing_max: sel.passing,
            terms_indexed: encoded.terms,
            dense_terms: encoded.dense_terms,
            bitset_terms: encoded.bitset_terms,
            left_out: sel.left_out,
        }
    }

    fn add(&mut self, o: &CiRuleFigures) {
        self.bytes.add(&o.bytes);
        self.terms_passing += o.terms_passing;
        self.terms_passing_max = self.terms_passing_max.max(o.terms_passing_max);
        self.terms_indexed += o.terms_indexed;
        self.dense_terms += o.dense_terms;
        self.bitset_terms += o.bitset_terms;
        self.left_out = match (self.left_out, o.left_out) {
            // df / blocks compared as fractions.
            (Some((a, b)), Some((c, d)))
                if u128::from(c) * u128::from(b) > u128::from(a) * u128::from(d) =>
            {
                Some((c, d))
            }
            (None, x) => x,
            (x, _) => x,
        };
    }

    /// The largest left-out block share, 0 when the cap left nothing out.
    pub fn left_out_share(&self) -> f64 {
        match self.left_out {
            Some((df, blocks)) if blocks > 0 => df as f64 / blocks as f64,
            _ => 0.0,
        }
    }
}

/// One registered query term against the approved count index, per unit or
/// summed over units (figure 6).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CiTermFigures {
    pub term: String,
    pub token: String,
    /// Rows read back from the encoded index, over the units indexing it.
    pub rows_indexed: u64,
    /// Rows from the full census, over the units holding it unindexed.
    pub rows_unindexed: u64,
    /// Rows from the full census over every unit.
    pub rows_total: u64,
    pub outputs_indexed: u64,
    /// Units holding the term that do not index it.
    pub outputs_unindexed: u64,
    /// Units indexing the term whose index rows differ from the census's.
    pub outputs_unequal: u64,
    /// Stored body bytes and blocks holding the term in units not indexing
    /// it: what a count must scan there.
    pub fallback_body_bytes: u64,
    pub fallback_blocks: u64,
}

impl CiTermFigures {
    pub fn rows_sum(&self) -> u64 {
        self.rows_indexed + self.rows_unindexed
    }

    /// Every indexing unit's index rows equal the census's there. With that,
    /// `rows_sum` equals `rows_total` by construction, so figure 6's second
    /// equality is against a registered total ([`expect_checks`]).
    pub fn index_rows_equal(&self) -> bool {
        self.outputs_unequal == 0
    }

    fn add(&mut self, o: &CiTermFigures) {
        self.rows_indexed += o.rows_indexed;
        self.rows_unindexed += o.rows_unindexed;
        self.rows_total += o.rows_total;
        self.outputs_indexed += o.outputs_indexed;
        self.outputs_unindexed += o.outputs_unindexed;
        self.outputs_unequal += o.outputs_unequal;
        self.fallback_body_bytes += o.fallback_body_bytes;
        self.fallback_blocks += o.fallback_blocks;
    }
}

/// A registered row total for one token (figure 6), from
/// `--expect-rows TOKEN=N`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExpectRows {
    /// The token `TOKEN` tokenizes to.
    pub token: String,
    pub rows: u64,
}

/// Parses `TOKEN=N`; `TOKEN` must be one token, and is kept as that token.
pub fn parse_expect_rows(s: &str) -> Result<ExpectRows, String> {
    let (text, rows) = s
        .rsplit_once('=')
        .ok_or_else(|| format!("--expect-rows {s:?} is not TOKEN=N"))?;
    let token = single_token(text)
        .ok_or_else(|| format!("--expect-rows {s:?}: {text:?} is not exactly one token"))?;
    let rows = rows
        .trim()
        .parse::<u64>()
        .map_err(|e| format!("--expect-rows {s:?}: {rows:?} is not a row count: {e}"))?;
    Ok(ExpectRows {
        token: String::from_utf8_lossy(&token).into_owned(),
        rows,
    })
}

/// One registered total against the run: `rows_sum` is the term's indexed
/// plus unindexed rows, `None` when no `--term` names the token.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExpectCheck {
    pub token: String,
    pub expected: u64,
    pub rows_sum: Option<u64>,
}

impl ExpectCheck {
    pub fn holds(&self) -> bool {
        self.rows_sum == Some(self.expected)
    }

    /// `ci_expect_rows token=T expected=N rows_sum=M equal|unequal`.
    pub fn line(&self) -> String {
        let (sum, verdict) = match self.rows_sum {
            Some(s) if s == self.expected => (s.to_string(), "equal"),
            Some(s) => (s.to_string(), "unequal"),
            None => ("none".to_string(), "unequal: no --term names the token"),
        };
        format!(
            "ci_expect_rows token={:?} expected={} rows_sum={sum} {verdict}",
            self.token, self.expected
        )
    }
}

/// Each registered total against the term figures of `ci`, in `expects`'
/// order.
pub fn expect_checks(ci: &CountIndexCensus, expects: &[ExpectRows]) -> Vec<ExpectCheck> {
    expects
        .iter()
        .map(|e| ExpectCheck {
            token: e.token.clone(),
            expected: e.rows,
            rows_sum: ci
                .terms
                .iter()
                .find(|t| t.token == e.token)
                .map(CiTermFigures::rows_sum),
        })
        .collect()
}

/// The count index figures of one unit, or summed over units.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CountIndexCensus {
    /// One per [`CI_DIVISORS`], each at [`CI_CAP`].
    pub rules: [CiRuleFigures; 3],
    /// One per [`CI_PER_OBJECT_CAPS`], at [`CI_DIVISOR`], one index per object.
    pub per_object: [CiRuleFigures; 2],
    /// One per single-token query term, in query order.
    pub terms: Vec<CiTermFigures>,
    /// Every term passing the approved rule in this unit, in term order; empty
    /// once combined.
    pub passing: Vec<TermDigest>,
    /// [`CiEncoded::digest`] of this unit's approved index; zero once combined.
    pub approved_digest: [u8; 32],
}

impl CountIndexCensus {
    pub(super) fn add(&mut self, o: &CountIndexCensus) {
        for (a, b) in self.rules.iter_mut().zip(&o.rules) {
            a.add(b);
        }
        for (a, b) in self.per_object.iter_mut().zip(&o.per_object) {
            a.add(b);
        }
        if self.terms.is_empty() {
            self.terms = o.terms.clone();
        } else {
            for (a, b) in self.terms.iter_mut().zip(&o.terms) {
                a.add(b);
            }
        }
    }

    /// The approved rule's figures.
    pub fn approved(&self) -> &CiRuleFigures {
        &self.rules[0]
    }
}

/// A census query term's answer in one unit, as the count index reads it.
pub(super) struct UnitTerm<'a> {
    pub term: &'a str,
    pub token: &'a [u8],
    /// `(rows, blocks, scan floor bytes)` from the full census; `None` when
    /// the unit does not hold the token.
    pub census: Option<(u64, u64, u64)>,
}

/// Encodes the index `rule` selects over `terms` (sorted, with `dfs`), with
/// each chosen term's counts from `counts_of`.
fn encode_selection<T: AsRef<[u8]>>(
    terms: &[T],
    dfs: &[u64],
    blocks: u64,
    rule: CiRule,
    mut counts_of: impl FnMut(usize) -> Result<BlockCounts, String>,
) -> Result<(CiEncoded, Selection), String> {
    let sel = select_terms(terms, dfs, blocks, rule);
    let mut enc = CiEncoder::new(rule, blocks, sel.chosen.len());
    for &i in &sel.chosen {
        let counts = counts_of(i)?;
        enc.add(terms[i].as_ref(), &counts)?;
    }
    Ok((enc.finish()?, sel))
}

/// The count index figures of one census unit, from its sorted terms
/// (`order`), each term's block count and postings, and its objects' block
/// counts in order.
pub(super) fn unit_count_index(
    order: &[(Box<[u8]>, u32)],
    dfs: &[u64],
    postings: &[Vec<u8>],
    object_blocks: &[u32],
    blocks: u64,
    queries: &[UnitTerm<'_>],
) -> Result<CountIndexCensus, String> {
    if dfs.len() != order.len() || postings.len() != order.len() {
        return Err(format!(
            "{} block counts and {} postings for {} terms",
            dfs.len(),
            postings.len(),
            order.len()
        ));
    }
    let terms: Vec<&[u8]> = order.iter().map(|(t, _)| &t[..]).collect();
    let mut ci = CountIndexCensus::default();
    let mut approved = None;
    for (slot, divisor) in CI_DIVISORS.into_iter().enumerate() {
        let rule = CiRule::new(divisor, CI_CAP);
        let (enc, sel) =
            encode_selection(&terms, dfs, blocks, rule, |i| decode_postings(&postings[i]))?;
        ci.rules[slot] = CiRuleFigures::of(&enc, &sel);
        if divisor == CI_DIVISOR {
            approved = Some(enc);
        }
    }
    let approved = approved.ok_or("no approved rule among the divisors")?;
    ci.approved_digest = approved.digest();
    for (i, term) in terms.iter().enumerate() {
        if CiRule::APPROVED.passes(dfs[i], blocks) {
            let counts = decode_postings(&postings[i])?;
            ci.passing.push(TermDigest {
                term: (*term).into(),
                df: dfs[i],
                digest: counts_digest(&counts),
            });
        }
    }
    for q in queries {
        let mut f = CiTermFigures {
            term: q.term.to_string(),
            token: String::from_utf8_lossy(q.token).into_owned(),
            ..CiTermFigures::default()
        };
        if let Some((rows, df, floor)) = q.census {
            f.rows_total = rows;
            match approved.lookup(q.token)? {
                Some(counts) => {
                    let index_rows: u64 = counts.iter().map(|c| c.1).sum();
                    f.rows_indexed = index_rows;
                    f.outputs_indexed = 1;
                    if index_rows != rows {
                        f.outputs_unequal = 1;
                    }
                }
                None => {
                    f.rows_unindexed = rows;
                    f.outputs_unindexed = 1;
                    f.fallback_body_bytes = floor;
                    f.fallback_blocks = df;
                }
            }
        }
        ci.terms.push(f);
    }

    // The per-object variant: each object's own block numbering and dictionary.
    let mut starts = Vec::with_capacity(object_blocks.len() + 1);
    let mut at = 0u64;
    for &b in object_blocks {
        starts.push(at);
        at += u64::from(b);
    }
    starts.push(at);
    if at != blocks {
        return Err(format!("objects hold {at} blocks, the unit {blocks}"));
    }
    // Per object, `(term index, df in the object)` of each term passing there.
    let mut per_object: Vec<Vec<(usize, u64)>> = vec![Vec::new(); object_blocks.len()];
    for (i, p) in postings.iter().enumerate() {
        let counts = decode_postings(p)?;
        let mut o = 0usize;
        let mut n = 0u64;
        for &(b, _) in &counts {
            while b >= starts[o + 1] {
                flush_object(&mut per_object, o, i, n, object_blocks);
                n = 0;
                o += 1;
            }
            n += 1;
        }
        flush_object(&mut per_object, o, i, n, object_blocks);
    }
    for (slot, cap) in CI_PER_OBJECT_CAPS.into_iter().enumerate() {
        let rule = CiRule::new(CI_DIVISOR, cap);
        let mut total = CiRuleFigures::default();
        for (o, held) in per_object.iter().enumerate() {
            let obj_terms: Vec<&[u8]> = held.iter().map(|&(i, _)| terms[i]).collect();
            let obj_dfs: Vec<u64> = held.iter().map(|&(_, n)| n).collect();
            let (lo, hi) = (starts[o], starts[o + 1]);
            let (enc, sel) = encode_selection(&obj_terms, &obj_dfs, hi - lo, rule, |k| {
                Ok(decode_postings(&postings[held[k].0])?
                    .into_iter()
                    .filter(|&(b, _)| b >= lo && b < hi)
                    .map(|(b, c)| (b - lo, c))
                    .collect())
            })?;
            let mut f = CiRuleFigures::of(&enc, &sel);
            // Per object, `terms_passing_max` is the largest object's.
            f.terms_passing_max = sel.passing;
            total.add(&f);
        }
        ci.per_object[slot] = total;
    }
    Ok(ci)
}

fn flush_object(
    per_object: &mut [Vec<(usize, u64)>],
    o: usize,
    term: usize,
    n: u64,
    object_blocks: &[u32],
) {
    if n > 0 && CiRule::APPROVED.passes(n, u64::from(object_blocks[o])) {
        per_object[o].push((term, n));
    }
}

/// A 64-bit hash of a token and a second, odd one for the sketch's rows.
fn token_hashes(token: &[u8]) -> (u64, u64) {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in token {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    (mix(h), mix(h ^ 0x9e37_79b9_7f4a_7c15) | 1)
}

/// The sketch's estimate of `tok`'s block count: the least of its cells,
/// never below the true count.
fn estimate(cells: &[u32], width: usize, mask: u64, tok: &[u8]) -> u64 {
    let (h1, h2) = token_hashes(tok);
    (0..CI_SKETCH_DEPTH as u64)
        .map(|d| {
            let cell = d as usize * width + (h1.wrapping_add(d.wrapping_mul(h2)) & mask) as usize;
            cells.get(cell).map_or(0, |&c| u64::from(c))
        })
        .min()
        .unwrap_or(0)
}

fn mix(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

#[derive(Default)]
struct Candidate {
    last_row: u64,
    cur_block: u64,
    cur_count: u64,
    df: u64,
    last_block: u64,
    /// `(block gap, rows)` varint pairs of every block before `cur_block`.
    postings: Vec<u8>,
}

impl Candidate {
    fn flush(&mut self) -> u64 {
        if self.cur_count == 0 {
            return 0;
        }
        let before = self.postings.capacity();
        let gap = if self.df == 0 {
            self.cur_block
        } else {
            self.cur_block - self.last_block
        };
        put_uvarint(&mut self.postings, gap);
        put_uvarint(&mut self.postings, self.cur_count);
        self.df += 1;
        self.last_block = self.cur_block;
        self.cur_count = 0;
        (self.postings.capacity() - before) as u64
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Sketch,
    Exact,
}

/// What a bounded build of one output produced.
#[derive(Clone, Debug)]
pub struct BoundedCi {
    pub encoded: CiEncoded,
    /// Every term passing the rule, in term order, with its counts' digest.
    pub passing: Vec<TermDigest>,
    /// Every term passing the rule with its counts, when asked for.
    pub passing_counts: Option<Vec<(Box<[u8]>, BlockCounts)>>,
    pub terms_passing: u64,
    /// Terms the sketch could not rule out, and so tracked exactly.
    pub candidates: u64,
    pub blocks: u64,
    pub rows: u64,
    /// The most bytes the builder's own structures held at once, from their
    /// capacities; an accounting, not the process RSS.
    pub peak_tracked_bytes: u64,
}

/// Builds one output's count index in two passes over its blocks: a count-min
/// sketch of block frequency ([`Self::add_block`] before
/// [`Self::start_exact`]), then exact counts for the terms whose sketch
/// estimate passes the rule. Its memory is the sketch plus the candidates,
/// not every term of the output.
pub struct BoundedCiBuilder {
    rule: CiRule,
    width: usize,
    mask: u64,
    phase: Phase,
    /// `CI_SKETCH_DEPTH` rows of `width` block counts.
    cells: Vec<u32>,
    /// One bit per cell: incremented in the current block.
    seen: Vec<u64>,
    touched: Vec<u32>,
    sketch_blocks: u64,
    sketch_rows: u64,
    block: u64,
    rows: u64,
    candidates: HashMap<Box<[u8]>, u32>,
    key_bytes: u64,
    states: Vec<Candidate>,
    postings_capacity: u64,
    keep_counts: bool,
    peak: u64,
}

impl BoundedCiBuilder {
    /// A builder for `rule` with sketch rows of [`sketch_width`]`(width)`
    /// cells; refused above [`CI_SKETCH_WIDTH_MAX`].
    pub fn new(rule: CiRule, width: usize) -> Result<Self, String> {
        let width = sketch_width(width)?;
        let cells = width * CI_SKETCH_DEPTH;
        let mut b = BoundedCiBuilder {
            rule,
            width,
            mask: width as u64 - 1,
            phase: Phase::Sketch,
            cells: vec![0; cells],
            seen: vec![0; cells.div_ceil(64)],
            touched: Vec::new(),
            sketch_blocks: 0,
            sketch_rows: 0,
            block: 0,
            rows: 0,
            candidates: HashMap::new(),
            key_bytes: 0,
            states: Vec::new(),
            postings_capacity: 0,
            keep_counts: false,
            peak: 0,
        };
        b.note_peak(0);
        Ok(b)
    }

    /// Also return every passing term's counts from [`Self::finish`].
    pub fn keep_counts(mut self) -> Self {
        self.keep_counts = true;
        self
    }

    fn tracked(&self) -> u64 {
        let slot = std::mem::size_of::<(Box<[u8]>, u32)>() as u64 + 1;
        self.cells.capacity() as u64 * 4
            + self.seen.capacity() as u64 * 8
            + self.touched.capacity() as u64 * 4
            + self.candidates.capacity() as u64 * slot
            + self.key_bytes
            + self.states.capacity() as u64 * std::mem::size_of::<Candidate>() as u64
            + self.postings_capacity
    }

    fn note_peak(&mut self, extra: u64) {
        self.peak = self.peak.max(self.tracked() + extra);
    }

    /// The rows each pass has seen.
    pub fn rows(&self) -> u64 {
        self.rows
    }

    /// Adds the next block's bodies, `None` for a row without one.
    pub fn add_block<'b>(
        &mut self,
        bodies: impl IntoIterator<Item = Option<&'b [u8]>>,
    ) -> Result<(), String> {
        match self.phase {
            Phase::Sketch => self.sketch_block(bodies),
            Phase::Exact => self.exact_block(bodies),
        }
    }

    fn sketch_block<'b>(
        &mut self,
        bodies: impl IntoIterator<Item = Option<&'b [u8]>>,
    ) -> Result<(), String> {
        let BoundedCiBuilder {
            width,
            mask,
            seen,
            touched,
            rows,
            ..
        } = self;
        for (in_block, body) in bodies.into_iter().enumerate() {
            if in_block == MAX_BLOCK_ROWS {
                return Err(format!("a block holds more than {MAX_BLOCK_ROWS} rows"));
            }
            *rows += 1;
            let Some(body) = body else { continue };
            for_each_token_bytes(body, |tok| {
                let (h1, h2) = token_hashes(tok);
                for d in 0..CI_SKETCH_DEPTH as u64 {
                    let cell = d as usize * *width
                        + (h1.wrapping_add(d.wrapping_mul(h2)) & *mask) as usize;
                    let (w, bit) = (cell / 64, 1u64 << (cell % 64));
                    if seen[w] & bit == 0 {
                        seen[w] |= bit;
                        touched.push(cell as u32);
                    }
                }
            });
        }
        self.note_peak(0);
        for &cell in &self.touched {
            let c = &mut self.cells[cell as usize];
            *c = c.saturating_add(1);
            self.seen[cell as usize / 64] = 0;
        }
        self.touched.clear();
        self.sketch_blocks += 1;
        Ok(())
    }

    /// Ends the sketch pass; the same blocks come again, in the same order.
    pub fn start_exact(&mut self) -> Result<(), String> {
        if self.phase != Phase::Sketch {
            return Err("the exact pass has already started".into());
        }
        self.phase = Phase::Exact;
        self.sketch_rows = self.rows;
        self.rows = 0;
        self.seen = Vec::new();
        self.touched = Vec::new();
        self.note_peak(0);
        Ok(())
    }

    fn exact_block<'b>(
        &mut self,
        bodies: impl IntoIterator<Item = Option<&'b [u8]>>,
    ) -> Result<(), String> {
        if self.block >= self.sketch_blocks {
            return Err(format!(
                "the exact pass saw more than the sketch pass's {} blocks",
                self.sketch_blocks
            ));
        }
        let block = self.block;
        let blocks = self.sketch_blocks;
        let mut fault = None;
        let mut grown = 0u64;
        let BoundedCiBuilder {
            rule,
            width,
            mask,
            cells,
            rows,
            candidates,
            key_bytes,
            states,
            ..
        } = self;
        for (in_block, body) in bodies.into_iter().enumerate() {
            if in_block == MAX_BLOCK_ROWS {
                return Err(format!("a block holds more than {MAX_BLOCK_ROWS} rows"));
            }
            *rows += 1;
            let row_marker = *rows;
            let Some(body) = body else { continue };
            for_each_token_bytes(body, |tok| {
                let id = match candidates.get(tok) {
                    Some(&id) => id,
                    None => {
                        if !rule.passes(estimate(cells, *width, *mask, tok), blocks) {
                            return;
                        }
                        let Ok(id) = u32::try_from(states.len()) else {
                            fault = Some("more candidates than a u32 id names".to_string());
                            return;
                        };
                        candidates.insert(tok.into(), id);
                        *key_bytes += tok.len() as u64;
                        states.push(Candidate::default());
                        id
                    }
                };
                let st = &mut states[id as usize];
                if st.last_row == row_marker {
                    return;
                }
                st.last_row = row_marker;
                if st.cur_count > 0 && st.cur_block != block {
                    grown += st.flush();
                }
                st.cur_block = block;
                st.cur_count += 1;
            });
            if let Some(f) = fault.take() {
                return Err(f);
            }
        }
        self.postings_capacity += grown;
        self.block += 1;
        self.note_peak(0);
        Ok(())
    }

    /// Ends the exact pass and encodes the index.
    pub fn finish(mut self) -> Result<BoundedCi, String> {
        if self.phase != Phase::Exact {
            return Err("finish before the exact pass".into());
        }
        if self.block != self.sketch_blocks || self.rows != self.sketch_rows {
            return Err(format!(
                "the exact pass saw {} blocks and {} rows, the sketch pass {} and {}",
                self.block, self.rows, self.sketch_blocks, self.sketch_rows
            ));
        }
        let blocks = self.sketch_blocks;
        self.cells = Vec::new();
        let mut grown = 0u64;
        for st in &mut self.states {
            grown += st.flush();
        }
        self.postings_capacity += grown;
        self.note_peak(0);

        let candidates = std::mem::take(&mut self.candidates);
        let mut order: Vec<(Box<[u8]>, u32)> = candidates
            .into_iter()
            .filter(|(_, id)| self.rule.passes(self.states[*id as usize].df, blocks))
            .collect();
        order.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let order_bytes = order.capacity() as u64 * std::mem::size_of::<(Box<[u8]>, u32)>() as u64;
        self.note_peak(order_bytes);
        let terms: Vec<&[u8]> = order.iter().map(|(t, _)| &t[..]).collect();
        let dfs: Vec<u64> = order
            .iter()
            .map(|(_, id)| self.states[*id as usize].df)
            .collect();

        let pair = std::mem::size_of::<(u64, u64)>() as u64;
        let mut passing = Vec::with_capacity(order.len());
        let mut passing_term_bytes = 0u64;
        let mut passing_counts = self.keep_counts.then(Vec::new);
        for (term, id) in &order {
            let counts = decode_postings(&self.states[*id as usize].postings)?;
            passing_term_bytes += term.len() as u64;
            passing.push(TermDigest {
                term: term.clone(),
                df: self.states[*id as usize].df,
                digest: counts_digest(&counts),
            });
            if let Some(kept) = &mut passing_counts {
                kept.push((term.clone(), counts));
            }
        }
        // What `finish` holds beside the candidates: the sorted terms, their
        // block counts and the passing digests (the kept counts are a test
        // aid and not counted).
        let held = order_bytes
            + terms.capacity() as u64 * std::mem::size_of::<&[u8]>() as u64
            + dfs.capacity() as u64 * 8
            + passing.capacity() as u64 * std::mem::size_of::<TermDigest>() as u64
            + passing_term_bytes;
        self.note_peak(held);
        let sel = select_terms(&terms, &dfs, blocks, self.rule);
        let held = held + sel.chosen.capacity() as u64 * 8;
        let mut enc = CiEncoder::new(self.rule, blocks, sel.chosen.len());
        for &i in &sel.chosen {
            let counts = decode_postings(&self.states[order[i].1 as usize].postings)?;
            enc.add(terms[i], &counts)?;
            let now = held + enc.capacity() + counts.capacity() as u64 * pair;
            self.note_peak(now);
        }
        let encoded = enc.finish()?;
        self.note_peak(held + encoded.capacity());
        Ok(BoundedCi {
            encoded,
            terms_passing: sel.passing,
            passing,
            passing_counts,
            candidates: self.states.len() as u64,
            blocks,
            rows: self.rows,
            peak_tracked_bytes: self.peak,
        })
    }
}

/// Feeds every block of one RLOG object's body column to `builder`.
pub fn bounded_object(
    builder: &mut BoundedCiBuilder,
    key: &str,
    bytes: &[u8],
    cfg: &RlogConfig,
) -> Result<(), String> {
    super::scan_object(key, bytes, cfg, |_, view| {
        let rows = view.surviving_count();
        builder.add_block((0..rows).map(|i| view.body(i)))
    })
}

/// The bounded builder over `objects` of one output, both passes.
pub fn bounded_output(
    objects: &[(&str, &[u8])],
    rule: CiRule,
    width: usize,
    keep_counts: bool,
) -> Result<BoundedCi, String> {
    let cfg = RlogConfig::default();
    let mut b = BoundedCiBuilder::new(rule, width)?;
    if keep_counts {
        b = b.keep_counts();
    }
    for (key, bytes) in objects {
        bounded_object(&mut b, key, bytes, &cfg)?;
    }
    b.start_exact()?;
    for (key, bytes) in objects {
        bounded_object(&mut b, key, bytes, &cfg)?;
    }
    b.finish()
}

/// How far a bounded build of one output is from the full census's count
/// index of the same output: the terms passing the rule whose block counts or
/// counts differ or that one side lacks, plus 1 when the encoded indexes
/// differ in any byte.
pub fn bounded_mismatches(built: &BoundedCi, census: &CountIndexCensus) -> u64 {
    let mut n = count_mismatches(&built.passing, &census.passing);
    if built.encoded.digest() != census.approved_digest {
        n += 1;
    }
    n
}

/// Resolves `tenant`'s served logs objects through `data` and builds each
/// compaction output's approved count index with the bounded builder, one
/// output at a time, each object read whole once per pass.
pub async fn probe_build(
    data: Arc<dyn ObjectStoreBackend>,
    tenant: ravel_types::TenantHash,
    now_ns: i64,
    shard_count: Option<u32>,
    width: usize,
) -> Result<Vec<(OutputKey, CiEncoded)>, String> {
    let served =
        crate::token_census_tenant::resolve_served(Arc::clone(&data), tenant, now_ns, shard_count)
            .await?;
    let cfg = RlogConfig::default();
    let mut built = Vec::new();
    for (key, segs) in served.outputs() {
        let mut b = BoundedCiBuilder::new(CiRule::APPROVED, width)?;
        for exact in [false, true] {
            if exact {
                b.start_exact()?;
            }
            for seg in &segs {
                let k = &seg.data_object_key;
                let got = data
                    .get(k, GetRange::Full)
                    .await
                    .map_err(|e| format!("get {k}: {e}"))?;
                bounded_object(&mut b, k, &got.data, &cfg)?;
            }
        }
        built.push((key, b.finish()?.encoded));
    }
    Ok(built)
}

/// Count index share at or under which a cell may go (ADR-5165).
pub const CI_GO_SHARE: f64 = 0.02;
/// Count index share above which a cell stops.
pub const CI_STOP_SHARE: f64 = 0.04;
/// Bounded build CPU over the decode-and-tokenize baseline, µs per row.
pub const CI_GO_CPU_US_PER_ROW: f64 = 2.5;
pub const CI_STOP_CPU_US_PER_ROW: f64 = 4.0;
/// Bounded builder peak, bytes.
pub const CI_GO_PEAK_BYTES: f64 = 256.0 * 1024.0 * 1024.0;
pub const CI_STOP_PEAK_BYTES: f64 = 1024.0 * 1024.0 * 1024.0;
/// Cold read of a Q01 count, seconds.
pub const CI_GO_COLD_READ_S: f64 = 0.4;
pub const CI_STOP_COLD_READ_S: f64 = 0.6;
/// Figure 9's registered limits on one Q01 count read over every output:
/// GET requests, and bytes the GETs return (decimal megabytes, 20 MB).
pub const CI_Q01_MAX_GETS: u64 = 24;
pub const CI_Q01_MAX_BYTES: u64 = 20_000_000;
/// Passes the bounded builder decodes and tokenizes each object in: the
/// sketch pass and the exact pass.
pub const CI_BOUNDED_PASSES: f64 = 2.0;

/// GO at or under `go`, STOP above `stop`, EXPERIMENTAL between.
pub fn decide_band(value: f64, go: f64, stop: f64) -> super::Decision {
    if value > stop {
        super::Decision::Stop
    } else if value <= go {
        super::Decision::Go
    } else {
        super::Decision::Experimental
    }
}

fn decision_name(d: super::Decision) -> &'static str {
    match d {
        super::Decision::Go => "GO",
        super::Decision::Experimental => "EXPERIMENTAL",
        super::Decision::Stop => "STOP",
    }
}

/// The count index figures the census reports for every run, in order.
pub const CI_FIGURES: [&str; 21] = [
    "ci_bytes.d16",
    "ci_share.d16",
    "ci_bytes.d64",
    "ci_share.d64",
    "ci_bytes.d256",
    "ci_share.d256",
    "ci_terms_passing_total.d16",
    "ci_terms_passing_largest.d16",
    "ci_terms_indexed_total.d16",
    "ci_cap_left_out_block_share_max.d16",
    "ci_per_object_bytes.cap1024",
    "ci_per_object_share.cap1024",
    "ci_per_object_bytes.cap4096",
    "ci_per_object_share.cap4096",
    "ci_bounded_candidates_total",
    "ci_bounded_candidates_largest",
    "ci_bounded_cpu_s_median",
    "ci_bounded_cpu_us_per_row",
    "ci_bounded_peak_tracked_bytes",
    "ci_bounded_process_hwm_bytes",
    "ci_count_mismatches",
];

/// The per-term figures, each suffixed `.<token>`, in order.
pub const CI_TERM_FIGURES: [&str; 8] = [
    "ci_term_rows_indexed",
    "ci_term_rows_unindexed",
    "ci_term_rows_sum",
    "ci_term_rows_total",
    "ci_term_outputs_indexed",
    "ci_term_outputs_unequal",
    "ci_term_fallback_body_bytes",
    "ci_term_fallback_blocks",
];

/// The per-term figure names for `tokens`, in report order.
pub fn term_figure_names(tokens: &[String]) -> Vec<String> {
    tokens
        .iter()
        .flat_map(|t| CI_TERM_FIGURES.iter().map(move |f| format!("{f}.{t}")))
        .collect()
}

/// What the bounded builder pass measured over a run.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct BoundedRun {
    /// Process CPU of each repeat's bounded pass, both passes and the encode.
    pub cpu_s: Vec<f64>,
    /// Terms tracked exactly, summed over outputs.
    pub candidates_total: u64,
    /// The most terms any one output's builder tracked exactly.
    pub candidates_max: u64,
    /// The largest output's tracked peak.
    pub peak_tracked_bytes: u64,
    /// The process's resident high-water while a builder was alive, the
    /// largest over outputs; `None` when it could not be read.
    pub process_hwm_bytes: Option<u64>,
    /// Terms whose bounded counts differ from the full census's, plus outputs
    /// whose encoded indexes differ.
    pub mismatches: u64,
}

/// The count index figures: [`CI_FIGURES`], then [`CI_TERM_FIGURES`] per
/// term. `rows` and `tokenize_cpu_s` price the bounded pass per row over the
/// decode-and-tokenize baseline: the bounded build decodes and tokenizes every
/// object in each of its [`CI_BOUNDED_PASSES`] passes, so that many baseline
/// medians come off its median.
pub fn ci_figures(
    ci: &CountIndexCensus,
    bounded: &BoundedRun,
    live_bytes: u64,
    rows: u64,
    tokenize_cpu_s: &[f64],
) -> Vec<(String, Option<f64>)> {
    let share = |b: u64| (live_bytes > 0).then(|| b as f64 / live_bytes as f64);
    let mut out: Vec<(String, Option<f64>)> = Vec::new();
    for (divisor, r) in CI_DIVISORS.iter().zip(&ci.rules) {
        let b = r.bytes.total();
        out.push((format!("ci_bytes.d{divisor}"), Some(b as f64)));
        out.push((format!("ci_share.d{divisor}"), share(b)));
    }
    let a = ci.approved();
    out.push((
        "ci_terms_passing_total.d16".into(),
        Some(a.terms_passing as f64),
    ));
    out.push((
        "ci_terms_passing_largest.d16".into(),
        Some(a.terms_passing_max as f64),
    ));
    out.push((
        "ci_terms_indexed_total.d16".into(),
        Some(a.terms_indexed as f64),
    ));
    out.push((
        "ci_cap_left_out_block_share_max.d16".into(),
        Some(a.left_out_share()),
    ));
    for (cap, r) in CI_PER_OBJECT_CAPS.iter().zip(&ci.per_object) {
        let b = r.bytes.total();
        out.push((format!("ci_per_object_bytes.cap{cap}"), Some(b as f64)));
        out.push((format!("ci_per_object_share.cap{cap}"), share(b)));
    }
    out.push((
        "ci_bounded_candidates_total".into(),
        Some(bounded.candidates_total as f64),
    ));
    out.push((
        "ci_bounded_candidates_largest".into(),
        Some(bounded.candidates_max as f64),
    ));
    let cpu = crate::t13::median(&bounded.cpu_s);
    let tokenize = crate::t13::median(tokenize_cpu_s);
    out.push(("ci_bounded_cpu_s_median".into(), cpu));
    let per_row = match (tokenize, cpu) {
        (Some(t), Some(c)) if rows > 0 => Some((c - CI_BOUNDED_PASSES * t) * 1e6 / rows as f64),
        _ => None,
    };
    out.push(("ci_bounded_cpu_us_per_row".into(), per_row));
    out.push((
        "ci_bounded_peak_tracked_bytes".into(),
        Some(bounded.peak_tracked_bytes as f64),
    ));
    out.push((
        "ci_bounded_process_hwm_bytes".into(),
        bounded.process_hwm_bytes.map(|b| b as f64),
    ));
    out.push((
        "ci_count_mismatches".into(),
        Some(bounded.mismatches as f64),
    ));
    for t in &ci.terms {
        let tok = &t.token;
        for (name, v) in [
            ("ci_term_rows_indexed", t.rows_indexed),
            ("ci_term_rows_unindexed", t.rows_unindexed),
            ("ci_term_rows_sum", t.rows_sum()),
            ("ci_term_rows_total", t.rows_total),
            ("ci_term_outputs_indexed", t.outputs_indexed),
            ("ci_term_outputs_unequal", t.outputs_unequal),
            ("ci_term_fallback_body_bytes", t.fallback_body_bytes),
            ("ci_term_fallback_blocks", t.fallback_blocks),
        ] {
            out.push((format!("{name}.{tok}"), Some(v as f64)));
        }
    }
    out
}

/// Figure 6: every term's index rows equal the census's in each output
/// indexing it, and every registered total in `checks` equals its term's
/// indexed plus unindexed rows, with a `--term` naming each.
pub fn figure_six(ci: &CountIndexCensus, checks: &[ExpectCheck]) -> bool {
    ci.terms.iter().all(CiTermFigures::index_rows_equal) && checks.iter().all(ExpectCheck::holds)
}

/// True when every count the run compared was equal: no bounded mismatch,
/// and figure 6 holds.
pub fn exact(ci: &CountIndexCensus, bounded: &BoundedRun, checks: &[ExpectCheck]) -> bool {
    bounded.mismatches == 0 && figure_six(ci, checks)
}

/// The ADR-5165 bands, one line each.
pub fn band_lines() -> Vec<String> {
    vec![
        format!("ci_band ci_share GO <= {CI_GO_SHARE} STOP > {CI_STOP_SHARE}"),
        format!(
            "ci_band ci_bounded_cpu_us_per_row GO <= {CI_GO_CPU_US_PER_ROW} STOP > {CI_STOP_CPU_US_PER_ROW}"
        ),
        format!(
            "ci_band ci_bounded_peak_bytes GO <= {CI_GO_PEAK_BYTES} STOP > {CI_STOP_PEAK_BYTES}"
        ),
        "ci_band exactness GO equal STOP any difference".to_string(),
        format!(
            "ci_band cold_read_s GO <= {CI_GO_COLD_READ_S} STOP > {CI_STOP_COLD_READ_S} (count_index_probe)"
        ),
        format!(
            "ci_band q01_read gets <= {CI_Q01_MAX_GETS} bytes <= {CI_Q01_MAX_BYTES} (count_index_probe)"
        ),
    ]
}

/// One decision line per cell of the size, CPU, peak and exactness figures.
pub fn decision_lines(
    figures: &[Figure],
    ci: &CountIndexCensus,
    bounded: &BoundedRun,
    checks: &[ExpectCheck],
) -> Vec<String> {
    let mut out = Vec::new();
    let band = |cell: &str, name: &str, go: f64, stop: f64| -> String {
        match figures.iter().find(|f| f.name == name) {
            Some(f) if f.noisy => format!("ci_decide {cell} refused: {name} is noisy; no decision"),
            Some(Figure { value: Some(v), .. }) => {
                let shown = if v.fract() == 0.0 && v.abs() < 1e15 {
                    format!("{}", *v as i64)
                } else {
                    format!("{v:.6}")
                };
                format!(
                    "ci_decide {cell} {} {name}={shown} (GO <= {go}, STOP > {stop})",
                    decision_name(decide_band(*v, go, stop))
                )
            }
            _ => format!("ci_decide {cell} missing: {name} absent"),
        }
    };
    for d in CI_DIVISORS {
        out.push(band(
            &format!("size.d{d}"),
            &format!("ci_share.d{d}"),
            CI_GO_SHARE,
            CI_STOP_SHARE,
        ));
    }
    out.push(band(
        "cpu",
        "ci_bounded_cpu_us_per_row",
        CI_GO_CPU_US_PER_ROW,
        CI_STOP_CPU_US_PER_ROW,
    ));
    out.push(band(
        "peak.tracked",
        "ci_bounded_peak_tracked_bytes",
        CI_GO_PEAK_BYTES,
        CI_STOP_PEAK_BYTES,
    ));
    out.push(band(
        "peak.process_hwm",
        "ci_bounded_process_hwm_bytes",
        CI_GO_PEAK_BYTES,
        CI_STOP_PEAK_BYTES,
    ));
    out.push(format!(
        "ci_decide exactness {} ci_count_mismatches={} figure6={} expected_totals={}/{} \
         (GO: equal; STOP: any difference)",
        if exact(ci, bounded, checks) {
            "GO"
        } else {
            "STOP"
        },
        bounded.mismatches,
        if figure_six(ci, checks) {
            "equal"
        } else {
            "unequal"
        },
        checks.iter().filter(|c| c.holds()).count(),
        checks.len(),
    ));
    out
}

/// Refuses a scratch bucket that is empty or names the data bucket: the probe
/// writes there and must never write to the tenant's data.
pub fn refuse_same_bucket(data_bucket: &str, scratch_bucket: &str) -> Result<(), String> {
    if scratch_bucket.trim().is_empty() {
        return Err("refused: RAVEL_PROBE_BUCKET is unset or empty; name a scratch bucket".into());
    }
    if scratch_bucket.trim() == data_bucket.trim() {
        return Err(format!(
            "refused: RAVEL_PROBE_BUCKET {scratch_bucket:?} is the data bucket; the probe writes \
             only to a scratch bucket that differs from it"
        ));
    }
    Ok(())
}

/// A store that refuses every write: the probe reads the tenant's data
/// through it, so a write to the data bucket fails instead of landing.
pub struct ReadOnlyStore(pub Arc<dyn ObjectStoreBackend>);

impl ReadOnlyStore {
    fn refuse<T>(operation: &str, key: &str) -> Result<T, StoreError> {
        Err(StoreError::ReadOnly {
            operation: format!("{operation} {key}"),
            store: "the probe's data store".to_string(),
        })
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for ReadOnlyStore {
    async fn put(
        &self,
        key: &str,
        _data: Bytes,
        _opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        Self::refuse("put", key)
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.0.get(key, range).await
    }

    async fn get_pinned(
        &self,
        key: &str,
        range: GetRange,
        pin: &Pin,
    ) -> Result<PinnedRead, StoreError> {
        self.0.get_pinned(key, range, pin).await
    }

    async fn get_with_pin(&self, key: &str, range: GetRange) -> Result<PinnedRead, StoreError> {
        self.0.get_with_pin(key, range).await
    }

    async fn pin_of(&self, key: &str) -> Result<(ObjectMeta, Pin), StoreError> {
        self.0.pin_of(key).await
    }

    async fn put_multipart<'a>(
        &'a self,
        key: &str,
    ) -> Result<Box<dyn MultipartUpload + 'a>, StoreError> {
        Self::refuse("multipart upload", key)
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.0.head(key).await
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.0.list(prefix, page).await
    }

    async fn list_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        page: Option<PageToken>,
    ) -> Result<ListPage, StoreError> {
        self.0.list_after(prefix, start_after, page).await
    }

    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.0.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        Self::refuse("delete", key)
    }

    fn capabilities(&self) -> Capabilities {
        self.0.capabilities()
    }

    fn observed_store_time_ns(&self) -> Option<i64> {
        self.0.observed_store_time_ns()
    }
}

/// The probe manifest's name under its prefix.
pub const PROBE_MANIFEST: &str = "manifest.json";

/// One output's index as the probe wrote it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeOutput {
    pub shard: u32,
    pub ingest_hour_bucket: u32,
    pub key: String,
    pub size: u64,
    pub blocks: u64,
    pub terms: u64,
}

/// One registered term's counts as written, per output in manifest order;
/// `None` where the output does not index it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeExpected {
    pub term: String,
    pub token: String,
    pub per_output: Vec<Option<BlockCounts>>,
}

/// What the probe wrote under its prefix, beside the indexes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeManifest {
    pub tenant: String,
    pub tokenizer: String,
    pub rule: CiRule,
    pub outputs: Vec<ProbeOutput>,
    pub expected: Vec<ProbeExpected>,
}

/// The single token of `term`, or `None` when it tokenizes to nothing or to
/// more than one token.
pub fn single_token(term: &str) -> Option<Vec<u8>> {
    let mut toks: Vec<Vec<u8>> = Vec::new();
    for_each_token_bytes(term.as_bytes(), |t| toks.push(t.to_vec()));
    (toks.len() == 1).then(|| toks.remove(0))
}

/// The key the probe writes output `(shard, hour)`'s index under.
pub fn probe_index_key(prefix: &str, shard: u32, hour: u32) -> String {
    format!("{prefix}/s{shard:05}-h{hour:010}.ci")
}

/// Writes each output's encoded index under `prefix` in `scratch`, then the
/// manifest with each of `terms`' counts as written. Every key it puts is
/// pushed to `written` as soon as the put succeeds, so a write that fails part
/// way still names what it left.
pub async fn probe_write(
    scratch: &dyn ObjectStoreBackend,
    prefix: &str,
    tenant: &str,
    built: &[(OutputKey, CiEncoded)],
    terms: &[String],
    written: &mut Vec<String>,
) -> Result<ProbeManifest, String> {
    let mut outputs = Vec::with_capacity(built.len());
    for (key, enc) in built {
        let object = enc.to_object()?;
        let name = probe_index_key(prefix, key.shard, key.ingest_hour_bucket);
        let size = object.len() as u64;
        scratch
            .put(&name, Bytes::from(object), PutOptions::default())
            .await
            .map_err(|e| format!("put {name}: {e}"))?;
        written.push(name.clone());
        outputs.push(ProbeOutput {
            shard: key.shard,
            ingest_hour_bucket: key.ingest_hour_bucket,
            key: name,
            size,
            blocks: enc.blocks,
            terms: enc.terms,
        });
    }
    let mut expected = Vec::new();
    for term in terms {
        let Some(token) = single_token(term) else {
            continue;
        };
        let mut per_output = Vec::with_capacity(built.len());
        for (_, enc) in built {
            per_output.push(enc.lookup(&token)?);
        }
        expected.push(ProbeExpected {
            term: term.clone(),
            token: String::from_utf8_lossy(&token).into_owned(),
            per_output,
        });
    }
    let manifest = ProbeManifest {
        tenant: tenant.to_string(),
        tokenizer: TOKENIZER_ID.to_string(),
        rule: CiRule::APPROVED,
        outputs,
        expected,
    };
    let json = serde_json::to_vec_pretty(&manifest).map_err(|e| format!("manifest: {e}"))?;
    let name = format!("{prefix}/{PROBE_MANIFEST}");
    scratch
        .put(&name, Bytes::from(json), PutOptions::default())
        .await
        .map_err(|e| format!("put {name}: {e}"))?;
    written.push(name);
    Ok(manifest)
}

/// The keys a write run put under `prefix`, as its `manifest` records them:
/// each output's index, then the manifest. Refused when an index key is not
/// the name [`probe_index_key`] gives that output under `prefix`.
pub fn probe_manifest_keys(manifest: &ProbeManifest, prefix: &str) -> Result<Vec<String>, String> {
    let mut keys = Vec::with_capacity(manifest.outputs.len() + 1);
    for o in &manifest.outputs {
        let want = probe_index_key(prefix, o.shard, o.ingest_hour_bucket);
        if o.key != want {
            return Err(format!(
                "the manifest names {:?} for output s{}-h{}, not the probe's {want:?}",
                o.key, o.shard, o.ingest_hour_bucket
            ));
        }
        keys.push(want);
    }
    keys.push(format!("{prefix}/{PROBE_MANIFEST}"));
    Ok(keys)
}

/// Reads the manifest under `prefix`.
pub async fn probe_manifest(
    scratch: &dyn ObjectStoreBackend,
    prefix: &str,
) -> Result<ProbeManifest, String> {
    let name = format!("{prefix}/{PROBE_MANIFEST}");
    let got = scratch
        .get(&name, GetRange::Full)
        .await
        .map_err(|e| format!("get {name}: {e}"))?;
    serde_json::from_slice(&got.data).map_err(|e| format!("{name}: {e}"))
}

/// Requests and bytes of one read.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadCost {
    /// GET requests, each one ranged read.
    pub gets: u64,
    /// Bytes the GETs returned (wire payload bytes, no retries counted).
    pub bytes: u64,
}

/// Byte ranges of one object fetched so far.
struct Fetched<'a> {
    store: &'a dyn ObjectStoreBackend,
    key: &'a str,
    pieces: Vec<(u64, Bytes)>,
    cost: ReadCost,
}

impl Fetched<'_> {
    /// `[start, end)` of the object, from a piece already fetched when one
    /// holds it, else from one ranged GET.
    async fn range(&mut self, start: u64, end: u64) -> Result<Bytes, String> {
        if end <= start {
            return Ok(Bytes::new());
        }
        for (at, data) in &self.pieces {
            if *at <= start && end <= at + data.len() as u64 {
                return Ok(data.slice((start - at) as usize..(end - at) as usize));
            }
        }
        let got = self
            .store
            .get(self.key, GetRange::Range(start, end))
            .await
            .map_err(|e| format!("get {}: {e}", self.key))?;
        self.cost.gets += 1;
        self.cost.bytes += got.data.len() as u64;
        if got.data.len() as u64 != end - start {
            return Err(format!(
                "{}: asked for {} bytes, got {}",
                self.key,
                end - start,
                got.data.len()
            ));
        }
        self.pieces.push((start, got.data.clone()));
        Ok(got.data)
    }
}

/// Reads what a count of `term` needs from one probe object of `size` bytes:
/// its tail (trailer, metadata and sparse index, and more when the object is
/// small), then the dictionary block that would hold the term, then the term's
/// payload, each read skipped when an earlier one already holds its bytes.
pub async fn read_term_counts(
    store: &dyn ObjectStoreBackend,
    key: &str,
    size: u64,
    term: &[u8],
) -> Result<(Option<BlockCounts>, ReadCost), String> {
    if size < CI_TRAILER_LEN {
        return Err(format!("{key}: {size} bytes, shorter than the trailer"));
    }
    let mut f = Fetched {
        store,
        key,
        pieces: Vec::new(),
        cost: ReadCost::default(),
    };
    let tail_start = size - size.min(CI_TAIL_READ);
    f.range(tail_start, size).await?;
    let trailer = f.range(size - CI_TRAILER_LEN, size).await?;
    let index_len = u64::from(u32::from_le_bytes([
        trailer[0], trailer[1], trailer[2], trailer[3],
    ]));
    let meta_len = u64::from(u32::from_le_bytes([
        trailer[4], trailer[5], trailer[6], trailer[7],
    ]));
    let meta_end = size - CI_TRAILER_LEN;
    let index_start = meta_end
        .checked_sub(meta_len + index_len)
        .ok_or_else(|| format!("{key}: trailer names more bytes than the object holds"))?;
    let head = f.range(index_start, meta_end).await?;
    let (index, meta) = head.split_at(index_len as usize);
    let meta = CiMeta::parse(meta)?;
    if meta.dictionary_blocks_len + meta.payload_len != index_start {
        return Err(format!("{key}: layer lengths do not add up to the object"));
    }
    let sparse = parse_sparse(index)?;
    let Some((start, end)) = dict_block_range(&sparse, term, meta.dictionary_blocks_len) else {
        return Ok((None, f.cost));
    };
    let block = f.range(start, end).await?;
    let Some(hit) = find_entry(&block, term)? else {
        return Ok((None, f.cost));
    };
    let p0 = meta.dictionary_blocks_len + hit.offset;
    let payload = f.range(p0, p0 + hit.len).await?;
    let counts = decode_counts(&payload, hit.form, hit.df, meta.blocks)?;
    Ok((Some(counts), f.cost))
}

/// One Q01 count read over every output of a manifest.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ProbeRead {
    pub cost: ReadCost,
    pub wall_s: f64,
    /// Outputs whose index holds the token.
    pub outputs_hit: u64,
    /// Rows summed from every hit's counts.
    pub rows: u64,
}

/// Reads `token`'s counts from every output in `manifest` at once and checks
/// each against the counts the manifest says were written. `now_s` is the wall
/// clock the read is timed with.
pub async fn probe_read(
    scratch: Arc<dyn ObjectStoreBackend>,
    manifest: &ProbeManifest,
    token: &str,
    now_s: &dyn Fn() -> f64,
) -> Result<ProbeRead, String> {
    let expected = manifest
        .expected
        .iter()
        .find(|e| e.token == token)
        .ok_or_else(|| format!("the manifest holds no counts for token {token:?}"))?;
    let t0 = now_s();
    let mut tasks = tokio::task::JoinSet::new();
    for (i, o) in manifest.outputs.iter().enumerate() {
        let store = Arc::clone(&scratch);
        let key = o.key.clone();
        let size = o.size;
        let token = token.as_bytes().to_vec();
        tasks.spawn(async move {
            let r = read_term_counts(store.as_ref(), &key, size, &token).await;
            (i, r)
        });
    }
    let mut results: Vec<Option<(Option<BlockCounts>, ReadCost)>> =
        vec![None; manifest.outputs.len()];
    while let Some(joined) = tasks.join_next().await {
        let (i, r) = joined.map_err(|e| format!("read task: {e}"))?;
        results[i] = Some(r?);
    }
    let wall_s = now_s() - t0;
    let mut read = ProbeRead {
        cost: ReadCost::default(),
        wall_s,
        outputs_hit: 0,
        rows: 0,
    };
    for (i, r) in results.into_iter().enumerate() {
        let (counts, cost) = r.ok_or("a read task never reported")?;
        read.cost.gets += cost.gets;
        read.cost.bytes += cost.bytes;
        let want = expected
            .per_output
            .get(i)
            .ok_or("manifest expected counts short")?;
        if &counts != want {
            return Err(format!(
                "{}: read back {:?} for {token:?}, wrote {:?}",
                manifest.outputs[i].key, counts, want
            ));
        }
        if let Some(c) = counts {
            read.outputs_hit += 1;
            read.rows += c.iter().map(|x| x.1).sum::<u64>();
        }
    }
    Ok(read)
}

/// Deletes exactly `keys` from `scratch`, never a listing; returns how many.
pub async fn probe_delete_keys(
    scratch: &dyn ObjectStoreBackend,
    keys: &[String],
) -> Result<u64, String> {
    for key in keys {
        scratch
            .delete(key)
            .await
            .map_err(|e| format!("delete {key}: {e}"))?;
    }
    Ok(keys.len() as u64)
}

/// The probe's figures and decision lines over one invocation's reads.
#[derive(Clone, Debug, PartialEq)]
pub struct ProbeSummary {
    /// `(name, value)`, `None` for a warm median with no warm read.
    pub figures: Vec<(String, Option<f64>)>,
    pub decisions: Vec<String>,
    /// False when a term's read passes figure 9's GET or byte limit.
    pub within_limits: bool,
}

/// Per token, a figure name suffix.
pub const PROBE_TERM_FIGURES: [&str; 6] = [
    "probe_gets",
    "probe_bytes",
    "probe_outputs_hit",
    "probe_rows",
    "probe_warm_reads",
    "probe_warm_wall_s_median",
];

/// Figures and decisions over `reads`, per token in read order, each token's
/// reads in order. The invocation's first read (the first token's first) is
/// the cold read, and the cold-read band is decided on it alone; every later
/// read is warm, and each token's warm reads are reported apart. Figure 9's
/// GET and byte limits are decided per token. Refused when a token has no
/// read, or its reads moved different requests or rows.
pub fn probe_summary(reads: &[(String, Vec<ProbeRead>)]) -> Result<ProbeSummary, String> {
    let cold = reads
        .first()
        .and_then(|(t, r)| r.first().map(|r| (t, r.wall_s)))
        .ok_or("no read")?;
    let mut figures: Vec<(String, Option<f64>)> = vec![("probe_cold_read_s".into(), Some(cold.1))];
    let mut decisions = vec![format!(
        "probe_decide cold_read {} probe_cold_read_s={:.6} token={:?} (GO <= {CI_GO_COLD_READ_S}, \
         STOP > {CI_STOP_COLD_READ_S}; the invocation's first read, cold only when the page cache \
         was dropped before it)",
        decision_name(decide_band(cold.1, CI_GO_COLD_READ_S, CI_STOP_COLD_READ_S)),
        cold.1,
        cold.0,
    )];
    let mut within_limits = true;
    for (i, (token, rs)) in reads.iter().enumerate() {
        let first = rs.first().ok_or_else(|| format!("no read of {token:?}"))?;
        if rs
            .iter()
            .any(|r| (r.cost, r.outputs_hit, r.rows) != (first.cost, first.outputs_hit, first.rows))
        {
            return Err(format!(
                "reads of {token:?} moved different requests or rows"
            ));
        }
        let warm: Vec<f64> = rs
            .iter()
            .skip(usize::from(i == 0))
            .map(|r| r.wall_s)
            .collect();
        for (name, v) in [
            ("probe_gets", Some(first.cost.gets as f64)),
            ("probe_bytes", Some(first.cost.bytes as f64)),
            ("probe_outputs_hit", Some(first.outputs_hit as f64)),
            ("probe_rows", Some(first.rows as f64)),
            ("probe_warm_reads", Some(warm.len() as f64)),
            ("probe_warm_wall_s_median", crate::t13::median(&warm)),
        ] {
            figures.push((format!("{name}.{token}"), v));
        }
        let ok = first.cost.gets <= CI_Q01_MAX_GETS && first.cost.bytes <= CI_Q01_MAX_BYTES;
        within_limits &= ok;
        decisions.push(format!(
            "probe_decide q01_read.{token} {} gets={} bytes={} (figure 9: gets <= \
             {CI_Q01_MAX_GETS}, bytes <= {CI_Q01_MAX_BYTES})",
            if ok { "GO" } else { "STOP" },
            first.cost.gets,
            first.cost.bytes,
        ));
    }
    Ok(ProbeSummary {
        figures,
        decisions,
        within_limits,
    })
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::token_census::{Census, CensusBuilder, CensusConfig, census, rlog_object};
    use ravel_object_store::memory::MemoryStore;
    use std::collections::{BTreeMap, BTreeSet};

    fn cfg(terms: &[&str]) -> CensusConfig {
        CensusConfig {
            indexing: true,
            tokenize: false,
            row_sets: false,
            keep_encoded: true,
            splits: false,
            count_index: true,
            query_terms: terms.iter().map(|s| s.to_string()).collect(),
        }
    }

    /// Bodies of each block of a unit of `blocks` blocks, `rows(b)` for block
    /// `b`.
    fn bodies(blocks: u64, rows: impl Fn(u64) -> Vec<String>) -> Vec<Vec<String>> {
        (0..blocks).map(rows).collect()
    }

    /// One unit over `blocks` (block `b`'s body page at `b * 1000`, `100 + b`
    /// bytes long), as the census builds it.
    fn unit_census(blocks: &[Vec<String>], config: CensusConfig) -> Census {
        let mut b = CensusBuilder::new(config);
        let o = b.begin_object("k", b"object").unwrap();
        for (i, rows) in blocks.iter().enumerate() {
            let i = i as u64;
            b.add_block(
                o,
                (i * 1000, 100 + i),
                rows.iter().map(|r| Some(r.as_bytes())),
            )
            .unwrap();
        }
        b.finish().unwrap()
    }

    /// The bounded builder over the same blocks.
    fn unit_bounded(blocks: &[Vec<String>], rule: CiRule, width: usize) -> BoundedCi {
        let mut b = BoundedCiBuilder::new(rule, width).unwrap().keep_counts();
        for exact in [false, true] {
            if exact {
                b.start_exact().unwrap();
            }
            for rows in blocks {
                b.add_block(rows.iter().map(|r| Some(r.as_bytes())))
                    .unwrap();
            }
        }
        b.finish().unwrap()
    }

    /// Every term's counts straight from the bodies: per block, the distinct
    /// rows whose tokens hold it.
    fn oracle(blocks: &[Vec<String>]) -> BTreeMap<Vec<u8>, BlockCounts> {
        let mut per: BTreeMap<Vec<u8>, BTreeMap<u64, BTreeSet<usize>>> = BTreeMap::new();
        for (b, rows) in blocks.iter().enumerate() {
            for (r, body) in rows.iter().enumerate() {
                for_each_token_bytes(body.as_bytes(), |t| {
                    per.entry(t.to_vec())
                        .or_default()
                        .entry(b as u64)
                        .or_default()
                        .insert(r);
                });
            }
        }
        per.into_iter()
            .map(|(t, m)| (t, m.into_iter().map(|(b, s)| (b, s.len() as u64)).collect()))
            .collect()
    }

    /// 32 blocks. Per block, row 1 holds `all`, `half` in even blocks,
    /// `three` in 0, 10 and 20, `two` in 5 and 6 and `one` in 7; row 2 holds
    /// `all`, and `half` in block 0; odd blocks add a row 3 of `all`.
    ///
    /// | term | blocks | counts | passes 1/16 of 32 |
    /// |---|---|---|---|
    /// | all | 32 | 2 even, 3 odd | yes |
    /// | half | 16 | 2 in block 0, else 1 | yes |
    /// | three | 3 | 1 | yes (48 > 32) |
    /// | two | 2 | 1 | no (32 = 32) |
    /// | one | 1 | 1 | no |
    fn ci_fixture() -> Vec<Vec<String>> {
        bodies(32, |b| {
            let mut r1 = vec!["all"];
            if b % 2 == 0 {
                r1.push("half");
            }
            if [0, 10, 20].contains(&b) {
                r1.push("three");
            }
            if b == 5 || b == 6 {
                r1.push("two");
            }
            if b == 7 {
                r1.push("one");
            }
            let mut rows = vec![
                r1.join(" "),
                if b == 0 { "all half" } else { "all" }.to_string(),
            ];
            if b % 2 == 1 {
                rows.push("all".to_string());
            }
            rows
        })
    }

    /// `all`: a dense vector, width byte 2 then 2, 3, 2, 3, .. at 2 bits.
    const ALL_DENSE: [u8; 9] = [2, 0xEE, 0xEE, 0xEE, 0xEE, 0xEE, 0xEE, 0xEE, 0xEE];
    /// `half`: the even-block bitset, then counts minus one (1, then zeros) at
    /// width 1.
    const HALF_BITSET: [u8; 7] = [0x55, 0x55, 0x55, 0x55, 1, 0x01, 0x00];
    /// `three`: blocks 0, 10 and 20, then three zeros at width 0.
    const THREE_BITSET: [u8; 5] = [0x01, 0x04, 0x10, 0x00, 0];
    /// The zstd-encoded dictionaries (blocks and sparse index), as zstd level
    /// 3 encodes them.
    const DICT_3_TERMS: u64 = 53;
    const DICT_2_TERMS: u64 = 43;

    #[test]
    fn exact_ci_bytes_above_and_below_one_sixteenth_and_under_a_cap_that_bites() {
        let blocks = ci_fixture();
        let c = unit_census(&blocks, cfg(&[]));
        assert_eq!((c.blocks, c.rows), (32, 32 * 2 + 16));
        let ci = &c.count_index;
        let a = ci.approved();
        assert_eq!(
            (a.terms_passing, a.terms_passing_max, a.terms_indexed),
            (3, 3, 3)
        );
        assert_eq!((a.dense_terms, a.bitset_terms, a.left_out), (1, 2, None));
        // Metadata: tokenizer id 1 + 19, rule id 1 + 26, divisor 1, cap 4096
        // 2, blocks 1, terms 1, three 1-byte layer lengths.
        assert_eq!(
            a.bytes,
            CiLayerBytes {
                dictionary: DICT_3_TERMS,
                payload: 9 + 7 + 5,
                metadata: 20 + 27 + 1 + 2 + 1 + 1 + 3,
                trailer: CI_TRAILER_LEN,
            }
        );

        // The same index from the encoder, every layer byte for byte.
        let counts = oracle(&blocks);
        let rule = CiRule::APPROVED;
        let terms: Vec<&Vec<u8>> = counts.keys().collect();
        let dfs: Vec<u64> = counts.values().map(|c| c.len() as u64).collect();
        let (enc, sel) =
            encode_selection(&terms, &dfs, 32, rule, |i| Ok(counts[terms[i]].clone())).unwrap();
        assert_eq!(enc.digest(), ci.approved_digest);
        // The counted bytes are the probe object's, trailer included.
        assert_eq!(enc.to_object().unwrap().len() as u64, a.bytes.total());
        assert_eq!(a.bytes.total(), DICT_3_TERMS + 21 + 55 + 8);
        let want_payload: Vec<u8> = [&ALL_DENSE[..], &HALF_BITSET, &THREE_BITSET].concat();
        assert_eq!(enc.payload, want_payload);
        assert_eq!(sel.passing, 3);
        for t in ["all", "half", "three"] {
            assert_eq!(
                enc.lookup(t.as_bytes()).unwrap().as_ref(),
                Some(&counts[t.as_bytes()]),
                "{t}"
            );
        }
        for t in ["two", "one", "absent", "a", "zz"] {
            assert_eq!(enc.lookup(t.as_bytes()).unwrap(), None, "{t}");
        }
        let meta = CiMeta::parse(&enc.metadata).unwrap();
        assert_eq!(
            (
                meta.divisor,
                meta.cap,
                meta.blocks,
                meta.terms,
                meta.payload_len
            ),
            (16, 4096, 32, 3, 21)
        );

        // A cap of 2 keeps the two terms in the most blocks and leaves out
        // `three`, in 3 of 32.
        let (capped, sel) = encode_selection(&terms, &dfs, 32, CiRule::new(16, 2), |i| {
            Ok(counts[terms[i]].clone())
        })
        .unwrap();
        assert_eq!((sel.passing, sel.left_out), (3, Some((3, 32))));
        assert_eq!(capped.payload, [&ALL_DENSE[..], &HALF_BITSET].concat());
        assert_eq!(
            capped.bytes(),
            CiLayerBytes {
                dictionary: DICT_2_TERMS,
                payload: 16,
                metadata: 20 + 27 + 1 + 1 + 1 + 1 + 3,
                trailer: CI_TRAILER_LEN,
            }
        );
        assert_eq!(capped.lookup(b"three").unwrap(), None);
        assert_eq!(
            capped.to_object().unwrap().len() as u64,
            capped.bytes().total()
        );

        // At 1/64 and 1/256 of 32 blocks every term passes; their metadata
        // carries divisor 64 in 1 byte and 256 in 2.
        assert_eq!(ci.rules[1].terms_passing, 5);
        assert_eq!(ci.rules[2].terms_passing, 5);
        assert_eq!(ci.rules[2].bytes.metadata, ci.rules[1].bytes.metadata + 1);
        // One object: the per-object variant is the output's index.
        assert_eq!(ci.per_object[0].bytes, a.bytes);
        assert_eq!(ci.per_object[1].bytes, a.bytes);
    }

    #[test]
    fn the_count_index_leaves_the_base_layers_and_the_peak_byte_identical() {
        let blocks = ci_fixture();
        let with = unit_census(&blocks, cfg(&["all"]));
        let without = unit_census(
            &blocks,
            CensusConfig {
                count_index: false,
                ..cfg(&["all"])
            },
        );
        assert_eq!(without.count_index, CountIndexCensus::default());
        assert_ne!(with.count_index, CountIndexCensus::default());
        assert_eq!(with.layers, without.layers);
        assert_eq!(with.encoded, without.encoded);
        assert_eq!(with.queries, without.queries);
        assert_eq!(with.peak_tracked_bytes, without.peak_tracked_bytes);
        assert_eq!(with.distinct_term_blocks, without.distinct_term_blocks);
    }

    #[test]
    fn the_dense_or_bitset_choice_is_the_smaller_per_term() {
        let mut out = Vec::new();
        // Sparse: 5 bytes either way, the bitset on a tie.
        let sparse = [(0, 1), (10, 1), (20, 1)];
        assert_eq!(encode_counts(&sparse, 32, &mut out), Ok(CiForm::Bitset));
        assert_eq!(out, THREE_BITSET);
        // Every block, counts 2 and 3: dense 9 bytes, the bitset 4 + 9.
        let every: Vec<(u64, u64)> = (0..32).map(|b| (b, 2 + b % 2)).collect();
        out.clear();
        assert_eq!(encode_counts(&every, 32, &mut out), Ok(CiForm::Dense));
        assert_eq!(out, ALL_DENSE);
        // Every block at count 2: dense 1 + 8, the bitset 4 + 1 + 4: a tie.
        let twos: Vec<(u64, u64)> = (0..32).map(|b| (b, 2)).collect();
        out.clear();
        assert_eq!(encode_counts(&twos, 32, &mut out), Ok(CiForm::Bitset));
        assert_eq!(out.len(), 9);
        // Half the blocks with large counts: the bitset carries 16 counts,
        // dense 32 at the same width, so the bitset wins.
        let half_big: Vec<(u64, u64)> = (0..32).step_by(2).map(|b| (b, 200)).collect();
        out.clear();
        assert_eq!(encode_counts(&half_big, 32, &mut out), Ok(CiForm::Bitset));
        assert_eq!(out.len(), 4 + 1 + 16);
        for (counts, form) in [
            (&sparse[..], CiForm::Bitset),
            (&every[..], CiForm::Dense),
            (&twos[..], CiForm::Bitset),
            (&half_big[..], CiForm::Bitset),
        ] {
            let mut buf = Vec::new();
            assert_eq!(encode_counts(counts, 32, &mut buf), Ok(form));
            assert_eq!(
                decode_counts(&buf, form, counts.len() as u64, 32).unwrap(),
                counts
            );
        }
        // Out of order, a zero count and a block past the unit are refused.
        assert!(encode_counts(&[(3, 1), (2, 1)], 32, &mut out).is_err());
        assert!(encode_counts(&[(3, 0)], 32, &mut out).is_err());
        assert!(encode_counts(&[(32, 1)], 32, &mut out).is_err());
    }

    #[test]
    fn the_cap_chooses_by_block_frequency_then_term_bytes() {
        // c in 9 blocks, a and b in 5 (a first by bytes), d in 1.
        let sel = select_terms(&["b", "a", "c", "d"], &[5, 5, 9, 1], 10, CiRule::new(16, 2));
        assert_eq!(sel.chosen, [1, 2]);
        assert_eq!((sel.passing, sel.left_out), (4, Some((5, 10))));
        // Below the threshold nothing passes, and nothing is left out.
        let sel = select_terms(&["a"], &[1], 16, CiRule::new(16, 2));
        assert_eq!((sel.chosen.len(), sel.passing, sel.left_out), (0, 0, None));
    }

    /// Two blocks. Block 0 holds three rows of `a0000` .. `a4096` (4,097
    /// terms in one block, 3 rows each) and `zz0` .. `zz2`; block 1 holds
    /// `zz0` .. `zz2`. 4,100 terms pass (16 > 2); the cap keeps the three
    /// `zz` terms, in 2 blocks with 2 rows, over `a` terms with 3 rows in 1
    /// block, then `a0000` .. `a4092` by bytes.
    fn cap_fixture() -> Vec<Vec<String>> {
        let a: Vec<String> = (0..4_097).map(|i| format!("a{i:04}")).collect();
        let row = a.join(" ");
        vec![
            vec![row.clone(), row.clone(), row, "zz0 zz1 zz2".to_string()],
            vec!["zz0 zz1 zz2".to_string()],
        ]
    }

    #[test]
    fn a_cap_that_bites_keeps_the_terms_in_the_most_blocks_not_the_most_rows() {
        let blocks = cap_fixture();
        for (path, enc, sel_passing, left_out) in [
            {
                let c = unit_census(&blocks, cfg(&[]));
                let a = *c.count_index.approved();
                ("census", None, a.terms_passing, a.left_out_share())
            },
            {
                let b = unit_bounded(&blocks, CiRule::APPROVED, 1 << 12);
                ("bounded", Some(b.encoded), b.terms_passing, f64::NAN)
            },
        ] {
            assert_eq!(sel_passing, 4_100, "{path}");
            if let Some(enc) = enc {
                assert_eq!(enc.terms, 4_096, "{path}");
                for kept in ["zz0", "zz1", "zz2", "a0000", "a4092"] {
                    assert!(
                        enc.lookup(kept.as_bytes()).unwrap().is_some(),
                        "{path} {kept}"
                    );
                }
                for dropped in ["a4093", "a4096"] {
                    assert_eq!(
                        enc.lookup(dropped.as_bytes()).unwrap(),
                        None,
                        "{path} {dropped}"
                    );
                }
                assert_eq!(enc.lookup(b"zz1").unwrap(), Some(vec![(0, 1), (1, 1)]));
            } else {
                // The most frequent term left out is in 1 of 2 blocks.
                assert_eq!(left_out.to_bits(), 0.5f64.to_bits(), "{path}");
            }
        }
        let c = unit_census(&blocks, cfg(&[]));
        let b = unit_bounded(&blocks, CiRule::APPROVED, 1 << 12);
        assert_eq!(bounded_mismatches(&b, &c.count_index), 0);
    }

    /// 64 blocks: `every` in each; `early` in blocks 0 to 8; `late` in block
    /// 0 and then 56 to 63, crossing 1/16 only in the last eighth; `rare` in
    /// 3 and 40 (2 * 16 = 32, not past 64); ten terms unique to each block; and in
    /// block 0 a second row with `late` and `every`.
    fn late_fixture() -> Vec<Vec<String>> {
        bodies(64, |b| {
            let mut r = vec!["every".to_string()];
            r.extend((0..10).map(|k| format!("u{b}x{k}")));
            if b <= 8 {
                r.push("early".into());
            }
            if b == 0 || b >= 56 {
                r.push("late".into());
            }
            if b == 3 || b == 40 {
                r.push("rare".into());
            }
            let mut rows = vec![r.join(" ")];
            if b == 0 {
                rows.push("late every".into());
            }
            rows
        })
    }

    #[test]
    fn bounded_counts_equal_the_full_census_per_output_for_late_crossing_terms() {
        let blocks = late_fixture();
        let truth = oracle(&blocks);
        // A 64-cell sketch: collisions make candidates of terms that do not
        // pass, which must not change a count.
        for width in [64, 1 << 16] {
            let b = unit_bounded(&blocks, CiRule::APPROVED, width);
            let got = b.passing_counts.clone().unwrap();
            let want: Vec<(Box<[u8]>, BlockCounts)> = truth
                .iter()
                .filter(|(_, c)| CiRule::APPROVED.passes(c.len() as u64, 64))
                .map(|(t, c)| (t.clone().into_boxed_slice(), c.clone()))
                .collect();
            assert_eq!(got, want, "width {width}");
            let names: Vec<&[u8]> = got.iter().map(|(t, _)| &t[..]).collect();
            assert_eq!(names, [&b"early"[..], b"every", b"late"]);
            // `late`: two rows in block 0, then one in each of 56 to 63.
            let late: BlockCounts = std::iter::once((0, 2))
                .chain((56..64).map(|b| (b, 1)))
                .collect();
            assert_eq!(got[2].1, late);
            assert_eq!(b.encoded.lookup(b"late").unwrap(), Some(late));
            assert_eq!(b.encoded.lookup(b"rare").unwrap(), None);
            let c = unit_census(&blocks, cfg(&[]));
            assert_eq!(bounded_mismatches(&b, &c.count_index), 0, "width {width}");
            if width == 64 {
                assert!(
                    b.candidates > b.terms_passing,
                    "{} candidates",
                    b.candidates
                );
            }
        }
    }

    #[test]
    fn bounded_counts_equal_the_census_over_rlog_outputs() {
        let x = rlog_object(
            &[
                "alpha shared",
                "beta",
                "alpha",
                "shared gamma",
                "alpha alpha",
            ],
            1_000,
            1,
        )
        .unwrap();
        let y = rlog_object(&["shared", "delta shared", "epsilon", "zeta"], 9_000, 2).unwrap();
        for group in [
            vec![("x", &x[..])],
            vec![("y", &y[..])],
            vec![("x", &x[..]), ("y", &y[..])],
        ] {
            let c = census(&group, cfg(&[])).unwrap();
            let b = bounded_output(&group, CiRule::APPROVED, 1 << 10, true).unwrap();
            assert_eq!((b.rows, b.blocks), (c.rows, c.blocks));
            assert_eq!(bounded_mismatches(&b, &c.count_index), 0);
            assert_eq!(b.encoded.digest(), c.count_index.approved_digest);
        }
    }

    #[test]
    fn a_count_that_differs_is_a_mismatch() {
        let blocks = late_fixture();
        let c = unit_census(&blocks, cfg(&[]));
        let b = unit_bounded(&blocks, CiRule::APPROVED, 1 << 12);
        let mut off = b.clone();
        off.passing[1].digest[0] ^= 1;
        assert_eq!(bounded_mismatches(&off, &c.count_index), 1);
        let mut short = b.clone();
        short.passing.pop();
        assert_eq!(bounded_mismatches(&short, &c.count_index), 1);
        let mut bytes = b;
        bytes.encoded.payload[0] ^= 1;
        assert_eq!(bounded_mismatches(&bytes, &c.count_index), 1);
    }

    #[test]
    fn the_bounded_peak_counts_the_sketch_and_resets_per_output() {
        let big = late_fixture();
        let small = bodies(2, |_| vec!["every one".to_string()]);
        let width = 1 << 12;
        let sketch = (width * CI_SKETCH_DEPTH) as u64 * 4;
        let b_big = unit_bounded(&big, CiRule::APPROVED, width);
        let b_small = unit_bounded(&small, CiRule::APPROVED, width);
        assert!(
            b_big.peak_tracked_bytes > sketch,
            "{}",
            b_big.peak_tracked_bytes
        );
        assert!(b_small.peak_tracked_bytes > sketch);
        assert!(b_small.peak_tracked_bytes < b_big.peak_tracked_bytes);
        let wider = unit_bounded(&small, CiRule::APPROVED, width * 2);
        assert!(wider.peak_tracked_bytes > b_small.peak_tracked_bytes + sketch / 2);
    }

    fn key(shard: u32, hour: u32) -> OutputKey {
        OutputKey {
            shard,
            ingest_hour_bucket: hour,
        }
    }

    /// Output A: 4 blocks, `foo bar` in each, so `foo` is indexed there.
    /// Output B: 32 blocks of `bar`, with two `foo` rows in block 3, so `foo`
    /// is in 1 of 32 blocks and not indexed; block 3's body is 103 bytes.
    #[test]
    fn figure_six_sums_index_rows_and_census_rows_over_a_partly_indexed_term() {
        let a = bodies(4, |_| vec!["foo bar".to_string()]);
        let b = bodies(32, |b| {
            if b == 3 {
                vec!["foo".to_string(), "bar foo".to_string()]
            } else {
                vec!["bar".to_string()]
            }
        });
        let tenant = Census::combine(vec![
            (key(0, 0), unit_census(&a, cfg(&["FOO", "bar"]))),
            (key(0, 1), unit_census(&b, cfg(&["FOO", "bar"]))),
        ]);
        let foo = &tenant.count_index.terms[0];
        assert_eq!((foo.term.as_str(), foo.token.as_str()), ("FOO", "foo"));
        assert_eq!(
            (foo.rows_indexed, foo.rows_unindexed, foo.rows_total),
            (4, 2, 6)
        );
        assert_eq!(
            (
                foo.outputs_indexed,
                foo.outputs_unindexed,
                foo.outputs_unequal
            ),
            (1, 1, 0)
        );
        assert_eq!((foo.fallback_body_bytes, foo.fallback_blocks), (103, 1));
        // The index alone does not hold the total; with the census rows of
        // the unindexed output it does.
        assert_ne!(foo.rows_indexed, foo.rows_total);
        assert_eq!(foo.rows_sum(), foo.rows_total);
        assert!(foo.index_rows_equal());
        // `bar` is indexed in both outputs: no fallback.
        let bar = &tenant.count_index.terms[1];
        assert_eq!(
            (
                bar.rows_indexed,
                bar.rows_unindexed,
                bar.rows_total,
                bar.outputs_indexed
            ),
            (4 + 32, 0, 4 + 32, 2)
        );
        assert!(bar.index_rows_equal());
        // The census figures carry the same numbers, once each.
        let figs = ci_figures(&tenant.count_index, &BoundedRun::default(), 1, 1, &[]);
        let value = |n: &str| {
            let hits: Vec<_> = figs.iter().filter(|(name, _)| name == n).collect();
            assert_eq!(hits.len(), 1, "{n}");
            hits[0].1
        };
        assert_eq!(value("ci_term_rows_indexed.foo"), Some(4.0));
        assert_eq!(value("ci_term_rows_unindexed.foo"), Some(2.0));
        assert_eq!(value("ci_term_rows_sum.foo"), Some(6.0));
        assert_eq!(value("ci_term_rows_total.foo"), Some(6.0));
        assert_eq!(value("ci_term_fallback_body_bytes.foo"), Some(103.0));
        assert!(exact(&tenant.count_index, &BoundedRun::default(), &[]));
    }

    /// Figure 6 against registered totals, through the census of the
    /// partly indexed fixture above: `foo` has 6 rows (4 indexed, 2 not).
    #[test]
    fn a_registered_total_that_differs_from_the_row_sum_stops_exactness() {
        let a = bodies(4, |_| vec!["foo bar".to_string()]);
        let b = bodies(32, |b| {
            if b == 3 {
                vec!["foo".to_string(), "bar foo".to_string()]
            } else {
                vec!["bar".to_string()]
            }
        });
        let tenant = Census::combine(vec![
            (key(0, 0), unit_census(&a, cfg(&["FOO", "bar"]))),
            (key(0, 1), unit_census(&b, cfg(&["FOO", "bar"]))),
        ]);
        let ci = &tenant.count_index;
        let run = BoundedRun::default();
        let decide = |expects: &[&str]| {
            let expects: Vec<ExpectRows> = expects
                .iter()
                .map(|e| parse_expect_rows(e).unwrap())
                .collect();
            let checks = expect_checks(ci, &expects);
            let lines = decision_lines(&[], ci, &run, &checks);
            (
                exact(ci, &run, &checks),
                lines[lines.len() - 1].clone(),
                checks,
            )
        };

        // The registered totals: `FOO` names the token `foo`.
        let (ok, line, checks) = decide(&["FOO=6", "bar=36"]);
        assert!(ok, "{line}");
        assert_eq!(
            line,
            "ci_decide exactness GO ci_count_mismatches=0 figure6=equal expected_totals=2/2 \
             (GO: equal; STOP: any difference)"
        );
        assert_eq!(
            checks[0].line(),
            "ci_expect_rows token=\"foo\" expected=6 rows_sum=6 equal"
        );

        // One row off, either way, stops it.
        for wrong in ["foo=5", "foo=7"] {
            let (ok, line, checks) = decide(&["bar=36", wrong]);
            assert!(!ok, "{wrong}");
            assert!(
                line.starts_with(
                    "ci_decide exactness STOP ci_count_mismatches=0 figure6=unequal \
                     expected_totals=1/2"
                ),
                "{line}"
            );
            assert!(checks[1].line().ends_with(" rows_sum=6 unequal"), "{wrong}");
        }

        // A total for a token no --term names stops it too.
        let (ok, line, checks) = decide(&["baz=0"]);
        assert!(!ok);
        assert!(line.starts_with("ci_decide exactness STOP "), "{line}");
        assert_eq!(
            checks[0].line(),
            "ci_expect_rows token=\"baz\" expected=0 rows_sum=none unequal: no --term names the token"
        );

        // Not TOKEN=N, two tokens, or no count: refused.
        for bad in ["foo", "foo bar=6", "=6", "foo=", "foo=-1"] {
            assert!(parse_expect_rows(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_bounded_cpu_figure_takes_off_both_passes_decode_and_tokenize() {
        // A bounded build of 5 s per repeat over a decode-and-tokenize
        // baseline of 2 s, over 1,000,000 rows: its own work is 5 - 2 * 2 s,
        // 1 us per row (one pass off would leave 3).
        let run = BoundedRun {
            cpu_s: vec![5.0, 9.0, 4.0],
            ..BoundedRun::default()
        };
        let figs = ci_figures(
            &CountIndexCensus::default(),
            &run,
            1,
            1_000_000,
            &[2.0, 1.0, 3.0],
        );
        let value = |n: &str| figs.iter().find(|(name, _)| name == n).unwrap().1;
        assert_eq!(value("ci_bounded_cpu_s_median"), Some(5.0));
        assert_eq!(
            value("ci_bounded_cpu_us_per_row").map(f64::to_bits),
            Some(1.0f64.to_bits())
        );
    }

    #[test]
    fn a_sketch_wider_than_two_to_the_thirty_is_refused() {
        assert_eq!(sketch_width(1 << 30), Ok(1 << 30));
        assert_eq!(sketch_width(1), Ok(64));
        assert_eq!(sketch_width(1000), Ok(1024));
        let err = sketch_width((1 << 30) + 1).unwrap_err();
        assert!(err.contains("above 2^30"), "{err}");
        assert!(BoundedCiBuilder::new(CiRule::APPROVED, (1 << 30) + 1).is_err());
        assert!(BoundedCiBuilder::new(CiRule::APPROVED, usize::MAX).is_err());
    }

    #[test]
    fn decision_lines_apply_each_band() {
        let fig = |name: &str, v: f64| Figure {
            name: name.into(),
            value: Some(v),
            noisy: false,
        };
        let figs = vec![
            fig("ci_share.d16", 0.02),
            fig("ci_share.d64", 0.0201),
            fig("ci_share.d256", 0.0401),
            fig("ci_bounded_cpu_us_per_row", 2.5),
            fig("ci_bounded_peak_tracked_bytes", CI_STOP_PEAK_BYTES + 1.0),
            Figure {
                name: "ci_bounded_process_hwm_bytes".into(),
                value: None,
                noisy: false,
            },
        ];
        let ci = CountIndexCensus::default();
        let lines = decision_lines(&figs, &ci, &BoundedRun::default(), &[]);
        assert_eq!(
            lines,
            [
                "ci_decide size.d16 GO ci_share.d16=0.020000 (GO <= 0.02, STOP > 0.04)",
                "ci_decide size.d64 EXPERIMENTAL ci_share.d64=0.020100 (GO <= 0.02, STOP > 0.04)",
                "ci_decide size.d256 STOP ci_share.d256=0.040100 (GO <= 0.02, STOP > 0.04)",
                "ci_decide cpu GO ci_bounded_cpu_us_per_row=2.500000 (GO <= 2.5, STOP > 4)",
                "ci_decide peak.tracked STOP ci_bounded_peak_tracked_bytes=1073741825 \
                 (GO <= 268435456, STOP > 1073741824)",
                "ci_decide peak.process_hwm missing: ci_bounded_process_hwm_bytes absent",
                "ci_decide exactness GO ci_count_mismatches=0 figure6=equal expected_totals=0/0 \
                 (GO: equal; STOP: any difference)",
            ]
        );
        let bad = BoundedRun {
            mismatches: 2,
            ..BoundedRun::default()
        };
        let lines = decision_lines(&figs, &ci, &bad, &[]);
        assert!(
            lines[6].starts_with("ci_decide exactness STOP ci_count_mismatches=2"),
            "{}",
            lines[6]
        );
        let noisy = vec![Figure {
            name: "ci_bounded_cpu_us_per_row".into(),
            value: Some(-1.0),
            noisy: true,
        }];
        let lines = decision_lines(&noisy, &ci, &BoundedRun::default(), &[]);
        assert_eq!(
            lines[3],
            "ci_decide cpu refused: ci_bounded_cpu_us_per_row is noisy; no decision"
        );
    }

    #[test]
    fn the_probe_refuses_a_scratch_bucket_that_is_the_data_bucket() {
        let err = refuse_same_bucket("tenant-data", "tenant-data").unwrap_err();
        assert!(
            err.starts_with("refused: RAVEL_PROBE_BUCKET \"tenant-data\" is the data bucket"),
            "{err}"
        );
        assert!(refuse_same_bucket("tenant-data", " tenant-data ").is_err());
        assert!(refuse_same_bucket("tenant-data", "").is_err());
        assert_eq!(refuse_same_bucket("tenant-data", "probe-scratch"), Ok(()));
    }

    #[tokio::test]
    async fn the_data_store_refuses_every_write() {
        let inner = Arc::new(MemoryStore::new());
        inner
            .put("a/key", Bytes::from_static(b"x"), PutOptions::default())
            .await
            .unwrap();
        let ro = ReadOnlyStore(inner.clone());
        let err = ro
            .put("a/other", Bytes::from_static(b"y"), PutOptions::default())
            .await
            .unwrap_err();
        assert!(matches!(err, StoreError::ReadOnly { .. }), "{err}");
        assert!(matches!(
            ro.delete("a/key").await,
            Err(StoreError::ReadOnly { .. })
        ));
        assert!(matches!(
            ro.put_multipart("a/m").await,
            Err(StoreError::ReadOnly { .. })
        ));
        assert_eq!(
            &ro.get("a/key", GetRange::Full).await.unwrap().data[..],
            b"x"
        );
        let keys: Vec<String> = inner
            .list("a/", None)
            .await
            .unwrap()
            .objects
            .into_iter()
            .map(|o| o.key)
            .collect();
        assert_eq!(keys, ["a/key"]);
    }

    /// 400 terms over 512 blocks, each in every block with counts up to 4:
    /// four dictionary blocks and a payload past the probe's tail read.
    fn big_index() -> CiEncoded {
        let mut enc = CiEncoder::new(CiRule::APPROVED, 512, 400);
        for i in 0..400u64 {
            let counts: BlockCounts = (0..512).map(|b| (b, 1 + (b + i) % 4)).collect();
            enc.add(format!("term{i:04}").as_bytes(), &counts).unwrap();
        }
        enc.finish().unwrap()
    }

    #[tokio::test]
    async fn the_probe_reads_back_exactly_the_counts_it_wrote() {
        let scratch: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::with_page_size(2));
        let big = big_index();
        let small = {
            let blocks = ci_fixture();
            let counts = oracle(&blocks);
            let terms: Vec<&Vec<u8>> = counts.keys().collect();
            let dfs: Vec<u64> = counts.values().map(|c| c.len() as u64).collect();
            encode_selection(&terms, &dfs, 32, CiRule::APPROVED, |i| {
                Ok(counts[terms[i]].clone())
            })
            .unwrap()
            .0
        };
        let built = vec![(key(0, 0), big.clone()), (key(1, 0), small.clone())];
        let terms = ["term0000", "term0399", "termzzzz", "all", "nope"].map(String::from);
        // An object this run did not write, under the same prefix.
        scratch
            .put(
                "p/run/not-the-probes",
                Bytes::from_static(b"x"),
                PutOptions::default(),
            )
            .await
            .unwrap();
        let mut written = Vec::new();
        let manifest = probe_write(scratch.as_ref(), "p/run", "t", &built, &terms, &mut written)
            .await
            .unwrap();
        assert_eq!(
            written,
            [
                "p/run/s00000-h0000000000.ci",
                "p/run/s00001-h0000000000.ci",
                "p/run/manifest.json"
            ]
        );
        assert_eq!(probe_manifest_keys(&manifest, "p/run").unwrap(), written);
        let mut moved = manifest.clone();
        moved.outputs[1].key = "p/run/not-the-probes".into();
        assert!(probe_manifest_keys(&moved, "p/run").is_err());
        assert_eq!(
            manifest,
            probe_manifest(scratch.as_ref(), "p/run").await.unwrap()
        );
        assert_eq!(manifest.outputs[0].key, "p/run/s00000-h0000000000.ci");
        let big_size = manifest.outputs[0].size;
        assert_eq!(big_size, big.to_object().unwrap().len() as u64);
        assert!(big_size > 2 * CI_TAIL_READ, "{big_size}");
        let small_size = manifest.outputs[1].size;
        assert!(small_size < CI_TAIL_READ);

        let clock = || 0.0;
        let meta = CiMeta::parse(&big.metadata).unwrap();
        let sparse = parse_sparse(&big.dictionary_index).unwrap();
        let tail_start = big_size - CI_TAIL_READ;
        // `all` and `nope` sort before every `term`, so no dictionary block
        // of the big index can hold them; `termzzzz` sorts after them all and
        // falls in the last block, which does not hold it.
        for (token, rows_small) in [
            ("term0000", None),
            ("term0399", None),
            ("termzzzz", None),
            ("all", Some(80u64)),
            ("nope", None),
        ] {
            let read = probe_read(Arc::clone(&scratch), &manifest, token, &clock)
                .await
                .unwrap();
            let want_big = big.lookup(token.as_bytes()).unwrap();
            // Per object the tail, then the dictionary block and the payload
            // unless the tail already holds them; the small object is all
            // tail.
            let mut gets = 1 + 1;
            let mut bytes = CI_TAIL_READ + small_size;
            if let Some((start, end)) =
                dict_block_range(&sparse, token.as_bytes(), meta.dictionary_blocks_len)
            {
                if start < tail_start {
                    gets += 1;
                    bytes += end - start;
                }
                let block = &big.dictionary_blocks[start as usize..end as usize];
                if let Some(hit) = find_entry(block, token.as_bytes()).unwrap() {
                    let p0 = meta.dictionary_blocks_len + hit.offset;
                    if p0 < tail_start {
                        gets += 1;
                        bytes += hit.len;
                    }
                }
            }
            assert_eq!((read.cost.gets, read.cost.bytes), (gets, bytes), "{token}");
            let big_rows: u64 = want_big.iter().flatten().map(|c| c.1).sum();
            assert_eq!(read.rows, big_rows + rows_small.unwrap_or(0), "{token}");
            assert_eq!(
                read.outputs_hit,
                u64::from(want_big.is_some()) + u64::from(rows_small.is_some()),
                "{token}"
            );
        }
        // term0000's dictionary block and payload lie before the tail: three
        // GETs on the big object, one on the small. term0399's payload is
        // the last before the sparse index, inside the tail: two GETs there.
        // termzzzz reads the last dictionary block and stops; `all` and
        // `nope` stop at the sparse index.
        for (token, gets) in [
            ("term0000", 4),
            ("term0399", 3),
            ("termzzzz", 3),
            ("all", 2),
            ("nope", 2),
        ] {
            let r = probe_read(Arc::clone(&scratch), &manifest, token, &clock)
                .await
                .unwrap();
            assert_eq!(r.cost.gets, gets, "{token}");
        }
        // A token the manifest holds no counts for is refused.
        assert!(
            probe_read(Arc::clone(&scratch), &manifest, "other", &clock)
                .await
                .is_err()
        );

        // Counts that differ from the manifest's fail the read.
        let mut lying = manifest.clone();
        lying.expected[0].per_output[0] = Some(vec![(0, 1)]);
        let err = probe_read(Arc::clone(&scratch), &lying, "term0000", &clock)
            .await
            .unwrap_err();
        assert!(err.contains("read back"), "{err}");

        // Cleanup removes both indexes and the manifest, and leaves the
        // object it did not write under the same prefix.
        assert_eq!(
            probe_delete_keys(scratch.as_ref(), &written).await.unwrap(),
            3
        );
        let left: Vec<String> = scratch
            .list("p/", None)
            .await
            .unwrap()
            .objects
            .into_iter()
            .map(|o| o.key)
            .collect();
        assert_eq!(left, ["p/run/not-the-probes"]);
    }

    /// A write that fails at the manifest still names the two indexes it put,
    /// so the cleanup deletes them and nothing else.
    #[tokio::test]
    async fn a_write_that_fails_part_way_names_the_keys_it_left() {
        use ravel_object_store::fault::{
            FaultKind, FaultPlan, FaultStore, Op, Rule, ScriptedFault,
        };
        let fault = Arc::new(FaultStore::new(
            MemoryStore::new(),
            FaultPlan::empty().with_rule(
                Rule::new(Op::Put, ScriptedFault::Permanent("full".into()))
                    .with_key_contains(PROBE_MANIFEST),
            ),
        ));
        fault
            .put(
                "p/run/other",
                Bytes::from_static(b"x"),
                PutOptions::default(),
            )
            .await
            .unwrap();
        let built = vec![(key(0, 0), big_index()), (key(1, 0), big_index())];
        let mut written = Vec::new();
        let err = probe_write(
            fault.as_ref(),
            "p/run",
            "t",
            &built,
            &["term0000".to_string()],
            &mut written,
        )
        .await
        .unwrap_err();
        assert!(err.contains("manifest.json"), "{err}");
        assert_eq!(fault.fault_count(Op::Put, FaultKind::Permanent), 1);
        assert_eq!(
            written,
            ["p/run/s00000-h0000000000.ci", "p/run/s00001-h0000000000.ci"]
        );
        assert_eq!(
            probe_delete_keys(fault.as_ref(), &written).await.unwrap(),
            2
        );
        let left: Vec<String> = fault
            .list("p/", None)
            .await
            .unwrap()
            .objects
            .into_iter()
            .map(|o| o.key)
            .collect();
        assert_eq!(left, ["p/run/other"]);
    }

    fn read(gets: u64, bytes: u64, wall_s: f64) -> ProbeRead {
        ProbeRead {
            cost: ReadCost { gets, bytes },
            wall_s,
            outputs_hit: 1,
            rows: 7,
        }
    }

    #[test]
    fn the_probe_decides_the_cold_read_on_the_first_read_and_reports_warm_reads_apart() {
        // The first read is 0.5 s, past GO; every warm read is 0.1 s. A
        // median over all of `error`'s reads (0.1), or over the warm ones,
        // would decide GO.
        let reads = vec![
            (
                "error".to_string(),
                vec![read(3, 446, 0.5), read(3, 446, 0.1), read(3, 446, 0.1)],
            ),
            ("cache".to_string(), vec![read(24, 20_000_000, 0.1)]),
        ];
        let s = probe_summary(&reads).unwrap();
        assert_eq!(
            s.decisions[0],
            "probe_decide cold_read EXPERIMENTAL probe_cold_read_s=0.500000 token=\"error\" \
             (GO <= 0.4, STOP > 0.6; the invocation's first read, cold only when the page cache \
             was dropped before it)"
        );
        let value = |n: &str| {
            let hits: Vec<_> = s.figures.iter().filter(|(name, _)| name == n).collect();
            assert_eq!(hits.len(), 1, "{n}");
            hits[0].1
        };
        assert_eq!(value("probe_cold_read_s"), Some(0.5));
        assert_eq!(value("probe_warm_reads.error"), Some(2.0));
        assert_eq!(value("probe_warm_wall_s_median.error"), Some(0.1));
        // A later token's first read is warm: the tails are already read.
        assert_eq!(value("probe_warm_reads.cache"), Some(1.0));
        assert_eq!(value("probe_warm_wall_s_median.cache"), Some(0.1));
        assert_eq!(s.figures.len(), 1 + 2 * PROBE_TERM_FIGURES.len());
        // Figure 9's limits, inclusive.
        assert!(s.within_limits);
        assert_eq!(
            s.decisions[1..],
            [
                "probe_decide q01_read.error GO gets=3 bytes=446 (figure 9: gets <= 24, bytes \
                 <= 20000000)",
                "probe_decide q01_read.cache GO gets=24 bytes=20000000 (figure 9: gets <= 24, \
                 bytes <= 20000000)",
            ]
        );

        // One read alone: cold, and no warm median.
        let s = probe_summary(&[("error".to_string(), vec![read(3, 446, 0.7)])]).unwrap();
        assert!(s.decisions[0].starts_with("probe_decide cold_read STOP "));
        assert_eq!(
            s.figures.last(),
            Some(&("probe_warm_wall_s_median.error".to_string(), None))
        );

        // One GET or one byte past figure 9 stops the read.
        for (gets, bytes) in [(25, 1), (1, 20_000_001)] {
            let s = probe_summary(&[("error".to_string(), vec![read(gets, bytes, 0.1)])]).unwrap();
            assert!(!s.within_limits, "{gets} {bytes}");
            assert!(
                s.decisions[1].starts_with("probe_decide q01_read.error STOP "),
                "{}",
                s.decisions[1]
            );
        }
        // Reads that moved different bytes, or no read, are refused.
        assert!(
            probe_summary(&[(
                "error".to_string(),
                vec![read(3, 446, 0.1), read(3, 447, 0.1)]
            )])
            .is_err()
        );
        assert!(probe_summary(&[("error".to_string(), vec![])]).is_err());
        assert!(probe_summary(&[]).is_err());
    }

    #[tokio::test]
    async fn the_fixture_probe_writes_nothing_to_the_data_store() {
        let inner: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = ravel_types::TenantId::new("token-census-fixture").hash();
        crate::token_census_tenant::publish_fixture(Arc::clone(&inner), tenant)
            .await
            .unwrap();
        let all_keys = |s: Arc<dyn ObjectStoreBackend>| async move {
            let mut keys = Vec::new();
            let mut page = None;
            loop {
                let got = s.list("", page).await.unwrap();
                keys.extend(got.objects.into_iter().map(|o| (o.key, o.size)));
                match got.next {
                    Some(n) => page = Some(n),
                    None => break keys,
                }
            }
        };
        let before = all_keys(Arc::clone(&inner)).await;
        let data: Arc<dyn ObjectStoreBackend> = Arc::new(ReadOnlyStore(Arc::clone(&inner)));
        let scratch: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let built = probe_build(
            data,
            tenant,
            crate::token_census_tenant::FIXTURE_NOW_NS,
            None,
            1 << 10,
        )
        .await
        .unwrap();
        assert_eq!(built.len(), 3);
        let mut written = Vec::new();
        let manifest = probe_write(
            scratch.as_ref(),
            "probe",
            "t",
            &built,
            &["ERROR".to_string()],
            &mut written,
        )
        .await
        .unwrap();
        let read = probe_read(Arc::clone(&scratch), &manifest, "error", &|| 0.0)
            .await
            .unwrap();
        // Three outputs, each index under the tail read: one GET each, 446
        // bytes in all; `error` is indexed in two, 4 rows.
        assert_eq!(
            (read.cost.gets, read.cost.bytes, read.outputs_hit, read.rows),
            (3, 446, 2, 4)
        );
        assert_eq!(
            probe_delete_keys(scratch.as_ref(), &written).await.unwrap(),
            4
        );
        assert!(scratch.list("", None).await.unwrap().objects.is_empty());
        assert_eq!(all_keys(Arc::clone(&inner)).await, before);
    }
}
