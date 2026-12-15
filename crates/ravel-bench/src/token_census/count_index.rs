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
//!
//! [`BoundedCiBuilder`] builds `CI(16, 4096)` from two passes over an output:
//! a count-min sketch of each term's block frequency, then exact counts for the
//! terms the sketch cannot rule out. A sketch never underestimates, so every
//! term that passes the rule is tracked from its first block, and its counts
//! equal the full census's.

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
/// Bytes the probe reads from an object's tail first: the trailer, metadata
/// and sparse index, and on a small object everything.
pub const CI_TAIL_READ: u64 = 4_096;
/// The trailer of a probe object: the sparse index's and metadata's lengths,
/// each a u32 LE.
pub const CI_TRAILER_LEN: u64 = 8;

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
}

impl CiLayerBytes {
    pub fn total(&self) -> u64 {
        self.dictionary + self.payload + self.metadata
    }

    fn add(&mut self, o: &CiLayerBytes) {
        self.dictionary += o.dictionary;
        self.payload += o.payload;
        self.metadata += o.metadata;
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

    /// Figure 6 under the approved reading: every indexing unit's index rows
    /// equal the census's there, and indexed plus unindexed rows equal the
    /// census total.
    pub fn holds(&self) -> bool {
        self.outputs_unequal == 0 && self.rows_sum() == self.rows_total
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
    /// A builder for `rule` with sketch rows of `width` cells, rounded up to a
    /// power of two.
    pub fn new(rule: CiRule, width: usize) -> Self {
        let width = width.max(64).next_power_of_two();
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
        b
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
        let mut in_block = 0usize;
        for body in bodies {
            if in_block == MAX_BLOCK_ROWS {
                return Err(format!("a block holds more than {MAX_BLOCK_ROWS} rows"));
            }
            in_block += 1;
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
        let mut in_block = 0usize;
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
        for body in bodies {
            if in_block == MAX_BLOCK_ROWS {
                return Err(format!("a block holds more than {MAX_BLOCK_ROWS} rows"));
            }
            in_block += 1;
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

        let mut passing = Vec::with_capacity(order.len());
        let mut passing_counts = self.keep_counts.then(Vec::new);
        for (term, id) in &order {
            let counts = decode_postings(&self.states[*id as usize].postings)?;
            passing.push(TermDigest {
                term: term.clone(),
                df: self.states[*id as usize].df,
                digest: counts_digest(&counts),
            });
            if let Some(kept) = &mut passing_counts {
                kept.push((term.clone(), counts));
            }
        }
        let sel = select_terms(&terms, &dfs, blocks, self.rule);
        let mut enc = CiEncoder::new(self.rule, blocks, sel.chosen.len());
        for &i in &sel.chosen {
            let counts = decode_postings(&self.states[order[i].1 as usize].postings)?;
            enc.add(terms[i], &counts)?;
            let held = enc.capacity() + order_bytes;
            self.note_peak(held);
        }
        let encoded = enc.finish()?;
        self.note_peak(order_bytes + encoded.capacity());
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
    let mut b = BoundedCiBuilder::new(rule, width);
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
pub const CI_FIGURES: [&str; 20] = [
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
    pub candidates_total: u64,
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
/// decode-and-tokenize baseline.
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
    let cpu = crate::t13::median(&bounded.cpu_s);
    let tokenize = crate::t13::median(tokenize_cpu_s);
    out.push(("ci_bounded_cpu_s_median".into(), cpu));
    let per_row = match (tokenize, cpu) {
        (Some(t), Some(c)) if rows > 0 => Some((c - t) * 1e6 / rows as f64),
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

/// True when every count the run compared was equal: no bounded mismatch,
/// and figure 6 holds for every term.
pub fn exact(ci: &CountIndexCensus, bounded: &BoundedRun) -> bool {
    bounded.mismatches == 0 && ci.terms.iter().all(CiTermFigures::holds)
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
    ]
}

/// One decision line per cell of the size, CPU, peak and exactness figures.
pub fn decision_lines(
    figures: &[Figure],
    ci: &CountIndexCensus,
    bounded: &BoundedRun,
) -> Vec<String> {
    let mut out = Vec::new();
    let band = |cell: &str, name: &str, go: f64, stop: f64| -> String {
        match figures.iter().find(|f| f.name == name) {
            Some(f) if f.noisy => format!("ci_decide {cell} refused: {name} is noisy; no decision"),
            Some(Figure { value: Some(v), .. }) => format!(
                "ci_decide {cell} {} {name}={v:.6} (GO <= {go}, STOP > {stop})",
                decision_name(decide_band(*v, go, stop))
            ),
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
    let figure6 = ci.terms.iter().all(CiTermFigures::holds);
    out.push(format!(
        "ci_decide exactness {} ci_count_mismatches={} figure6={} (GO: equal; STOP: any difference)",
        if exact(ci, bounded) { "GO" } else { "STOP" },
        bounded.mismatches,
        if figure6 { "equal" } else { "unequal" },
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

/// Writes each output's encoded index under `prefix` in `scratch`, then the
/// manifest with each of `terms`' counts as written.
pub async fn probe_write(
    scratch: &dyn ObjectStoreBackend,
    prefix: &str,
    tenant: &str,
    built: &[(OutputKey, CiEncoded)],
    terms: &[String],
) -> Result<ProbeManifest, String> {
    let mut outputs = Vec::with_capacity(built.len());
    for (key, enc) in built {
        let object = enc.to_object()?;
        let name = format!(
            "{prefix}/s{:05}-h{:010}.ci",
            key.shard, key.ingest_hour_bucket
        );
        let size = object.len() as u64;
        scratch
            .put(&name, Bytes::from(object), PutOptions::default())
            .await
            .map_err(|e| format!("put {name}: {e}"))?;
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
    Ok(manifest)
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

/// Deletes every object under `prefix` in `scratch`; returns how many.
pub async fn probe_delete_prefix(
    scratch: &dyn ObjectStoreBackend,
    prefix: &str,
) -> Result<u64, String> {
    let list_prefix = format!("{prefix}/");
    let mut keys = Vec::new();
    let mut page = None;
    loop {
        let got = scratch
            .list(&list_prefix, page)
            .await
            .map_err(|e| format!("list {list_prefix}: {e}"))?;
        keys.extend(got.objects.into_iter().map(|o| o.key));
        match got.next {
            Some(next) => page = Some(next),
            None => break,
        }
    }
    for key in &keys {
        scratch
            .delete(key)
            .await
            .map_err(|e| format!("delete {key}: {e}"))?;
    }
    Ok(keys.len() as u64)
}
