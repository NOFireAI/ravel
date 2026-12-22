//! Token census (issue #5062, ADR-5060 decision 1): what an exact token index
//! over log bodies would cost, measured offline before any index format
//! exists. Report-only: nothing in production calls this module, and nothing it
//! encodes is written anywhere.
//!
//! The unit is one compaction output (ADR-5060 decision 3: one derived object
//! per compaction output): the served objects of one `(shard,
//! ingest_hour_bucket)` pair, [`OutputKey`]. For each unit the census decodes
//! the body column of every block and builds, in memory, one index over that
//! unit's objects, then encodes each layer for real and reports its encoded
//! length. A tenant's figures are the sum over its units ([`Census::combine`]),
//! so a term held by two outputs is counted in both dictionaries; peak memory
//! is the largest unit's. Block numbering, locators and the dictionary are per
//! unit:
//!
//! - **dictionary**: every distinct body token, sorted, front coded in blocks
//!   of [`DICT_BLOCK_TERMS`] terms, each block zstd compressed at
//!   [`ZSTD_LEVEL`], plus a zstd compressed sparse index (first term, offset
//!   and length of each block). A dictionary entry carries the term's block
//!   count and the lengths of its block postings and counts, and a block's
//!   header carries the layer offsets of its first term, so a term's postings
//!   are located from the dictionary alone.
//! - **block postings**: per term, its blocks over the unit's block numbering
//!   (objects in the order given, blocks ascending). A bitset of every block
//!   when the term is in more than 1/[`BITSET_DIVISOR`] of the blocks, else
//!   the first block and then each gap minus one, bit packed in runs of
//!   [`PACK_RUN`] values with one width byte per run. Not compressed.
//! - **counts**: per term per block, the number of distinct rows of the block
//!   whose body holds the term, minus one, bit packed the same way. Not
//!   compressed.
//! - **locators**: per block of the unit, its object ordinal, block ordinal, row
//!   count, and the offset (into BLOCKS) and stored length of its body pages
//!   as PAGE_DIR records them; zstd compressed.
//! - **metadata**: the tokenizer id, each object's blake3 and block count, and
//!   the layer lengths. Not compressed.
//!
//! Row sets are optional ([`CensusConfig::row_sets`]) and reported apart from
//! the base index: per term per block, the rows holding the term as sorted
//! 13-bit offsets when there are at most [`ROW_SET_LIST_MAX`] of them, else a
//! bitset over the block's rows. Not compressed. Their bytes are reported by
//! term frequency class ([`RowSetClass`]).
//!
//! Splits are optional ([`CensusConfig::splits`]): the base layers split by
//! term four ways ([`Splits`]), by frequency class ([`RowSetClass`]), by
//! postings form ([`PostingsForm`]), by [`TokenClass`] and by
//! [`TokenLength`]. Within a family each split's terms, pairs, postings bytes
//! and counts bytes sum to the base index's ([`Splits::check_sums`]); each
//! split's dictionary is encoded from its terms alone and carries no sum rule.
//! A single-token query also reports its scan floor: the stored body length of
//! the blocks holding the token, from the locators.
//!
//! Counting is from the tokenizer's output with a per-term marker of the last
//! row that counted it, so a row holding a token twice counts once and no
//! cache stands between a token and its count.
//!
//! The count index ([`count_index`], issue #5165) is optional
//! ([`CensusConfig::count_index`]): per unit, the per-block counts of its
//! frequent terms, encoded from the base pass's postings in a phase of
//! [`CensusBuilder::finish_timed`] timed apart, with no base layer changed.
//!
//! S1c ([`s1c`], issue #5263) re-runs each output's rows through RLOG
//! compaction with the shipping count-index builder on, and compares what it
//! built with this census over the parts that compaction published.

pub mod count_index;
pub mod s1c;
pub mod selection;

use std::collections::{BTreeMap, HashMap};

use ravel_codec::tokenizer::for_each_token_bytes;
use ravel_logseg::record::COL_BODY;
use ravel_logseg::varint::{get_uvarint, put_uvarint};
use ravel_logseg::{ColumnSelection, Predicate, RlogConfig, RlogReader};
use serde::{Deserialize, Serialize};

/// Names the tokenizer the index was built with: the word tokenizer of
/// docs/log-segment-format.md, "Tokenizer" (`ravel_codec::tokenizer`).
pub const TOKENIZER_ID: &str = "rlog-word-tokenizer";
/// Terms per dictionary block.
pub const DICT_BLOCK_TERMS: usize = 128;
/// Values per bit-packed run in block postings and counts.
pub const PACK_RUN: usize = 128;
/// A term in more than `blocks / BITSET_DIVISOR` blocks gets a bitset.
pub const BITSET_DIVISOR: u64 = 16;
/// The most rows a row set lists as offsets; above it, a bitset.
pub const ROW_SET_LIST_MAX: usize = 512;
/// Bits per row-set offset.
pub const ROW_OFFSET_BITS: u32 = 13;
/// The most rows a block may hold for a 13-bit offset to name each of them.
pub const MAX_BLOCK_ROWS: usize = 1 << ROW_OFFSET_BITS;
/// zstd level of every compressed layer.
pub const ZSTD_LEVEL: i32 = 3;

/// What the builder does with each row.
#[derive(Clone, Debug, Default)]
pub struct CensusConfig {
    /// Off: decode and walk every body, index nothing.
    pub indexing: bool,
    /// With `indexing` off: also run the tokenizer over every body and drop
    /// each token. The ADR-5060 decision 1 CPU baseline, since the index
    /// reuses the bloom builder's token stream (decision 3).
    pub tokenize: bool,
    /// With `indexing` on: also build each term's row set per block. Off, the
    /// builder builds the base layers only and [`Census::row_sets`] is zero.
    pub row_sets: bool,
    /// Keep every encoded layer in [`Census::encoded`], for tests.
    pub keep_encoded: bool,
    /// With `indexing` on: also split the base layers ([`Census::splits`]),
    /// in a phase of [`CensusBuilder::finish_timed`] timed apart.
    pub splits: bool,
    /// With `indexing` on: also build the count index figures
    /// ([`Census::count_index`]), in the timed-apart phase the splits use.
    pub count_index: bool,
    /// Words to answer from the finished index.
    pub query_terms: Vec<String>,
}

/// A term frequency class, by the number of one unit's blocks holding the
/// term. Classes are tested in the order listed, so in a unit of fewer than 272
/// blocks the third class is empty.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RowSetClass {
    /// One block.
    #[serde(rename = "df_1")]
    Df1,
    /// 2 to 16 blocks.
    #[serde(rename = "df_2_16")]
    Df2To16,
    /// 17 blocks up to 1/16 of the unit's blocks.
    #[serde(rename = "df_17_to_1_16")]
    Df17To1_16,
    /// More than 1/16 of the unit's blocks.
    #[serde(rename = "df_above_1_16")]
    DfAbove1_16,
}

impl RowSetClass {
    pub const ALL: [RowSetClass; 4] = [
        RowSetClass::Df1,
        RowSetClass::Df2To16,
        RowSetClass::Df17To1_16,
        RowSetClass::DfAbove1_16,
    ];

    pub fn of(df: u64, blocks: u64) -> Self {
        match df {
            0 | 1 => RowSetClass::Df1,
            2..=16 => RowSetClass::Df2To16,
            _ if PostingsForm::of(df, blocks) == PostingsForm::Bitset => RowSetClass::DfAbove1_16,
            _ => RowSetClass::Df17To1_16,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            RowSetClass::Df1 => "df_1",
            RowSetClass::Df2To16 => "df_2_16",
            RowSetClass::Df17To1_16 => "df_17_to_1_16",
            RowSetClass::DfAbove1_16 => "df_above_1_16",
        }
    }

    fn index(self) -> usize {
        self as usize
    }
}

/// Encoded bytes of each base layer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LayerBytes {
    pub dictionary: u64,
    pub block_postings: u64,
    pub counts: u64,
    pub locators: u64,
    pub metadata: u64,
}

impl LayerBytes {
    pub fn named(&self) -> [(&'static str, u64); 5] {
        [
            ("dictionary", self.dictionary),
            ("block_postings", self.block_postings),
            ("counts", self.counts),
            ("locators", self.locators),
            ("metadata", self.metadata),
        ]
    }

    /// The base index: every layer above.
    pub fn base(&self) -> u64 {
        self.dictionary + self.block_postings + self.counts + self.locators + self.metadata
    }
}

/// The postings form a term's block postings take: a bitset when the term is
/// in more than `blocks / BITSET_DIVISOR` blocks, else packed gaps. It differs
/// from [`RowSetClass`] in a unit of fewer than 272 blocks, where a term in 2
/// to 16 blocks can take a bitset.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PostingsForm {
    Bitset,
    Packed,
}

impl PostingsForm {
    pub const ALL: [PostingsForm; 2] = [PostingsForm::Bitset, PostingsForm::Packed];

    pub fn of(df: u64, blocks: u64) -> Self {
        if df * BITSET_DIVISOR > blocks {
            PostingsForm::Bitset
        } else {
            PostingsForm::Packed
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            PostingsForm::Bitset => "bitset",
            PostingsForm::Packed => "packed",
        }
    }
}

/// What a token's bytes hold, tested in the order listed. The tokenizer's
/// ASCII tokens are alphanumeric, so the three classes cover every token.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TokenClass {
    /// At least one ASCII digit.
    Digit,
    /// At least one non-ASCII byte and no ASCII digit.
    NonAscii,
    /// ASCII letters only.
    Letters,
}

impl TokenClass {
    /// In the order the figures report them.
    pub const ALL: [TokenClass; 3] = [TokenClass::Digit, TokenClass::Letters, TokenClass::NonAscii];

    pub fn of(token: &[u8]) -> Self {
        if token.iter().any(u8::is_ascii_digit) {
            TokenClass::Digit
        } else if !token.is_ascii() {
            TokenClass::NonAscii
        } else {
            TokenClass::Letters
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            TokenClass::Digit => "digit",
            TokenClass::Letters => "letters",
            TokenClass::NonAscii => "non_ascii",
        }
    }

    fn index(self) -> usize {
        match self {
            TokenClass::Digit => 0,
            TokenClass::Letters => 1,
            TokenClass::NonAscii => 2,
        }
    }
}

/// A token's length in bytes, by bucket.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TokenLength {
    Len1To4,
    Len5To8,
    Len9To16,
    Len17Plus,
}

impl TokenLength {
    pub const ALL: [TokenLength; 4] = [
        TokenLength::Len1To4,
        TokenLength::Len5To8,
        TokenLength::Len9To16,
        TokenLength::Len17Plus,
    ];

    pub fn of(token: &[u8]) -> Self {
        match token.len() {
            0..=4 => TokenLength::Len1To4,
            5..=8 => TokenLength::Len5To8,
            9..=16 => TokenLength::Len9To16,
            _ => TokenLength::Len17Plus,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            TokenLength::Len1To4 => "len_1_4",
            TokenLength::Len5To8 => "len_5_8",
            TokenLength::Len9To16 => "len_9_16",
            TokenLength::Len17Plus => "len_17_plus",
        }
    }
}

/// The terms of one split of the base index and their part of it. Over one
/// family of splits, `terms`, `pairs`, `postings_bytes` and `counts_bytes` sum
/// to the base index's; `dictionary_bytes` is a dictionary encoded from the
/// split's terms alone, and front coding and zstd blocks do not add, so the
/// splits' dictionaries do not sum to the base dictionary.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SplitFigures {
    pub terms: u64,
    /// `(term, block)` pairs.
    pub pairs: u64,
    pub postings_bytes: u64,
    pub counts_bytes: u64,
    pub dictionary_bytes: u64,
}

impl SplitFigures {
    fn add(&mut self, o: &SplitFigures) {
        self.terms += o.terms;
        self.pairs += o.pairs;
        self.postings_bytes += o.postings_bytes;
        self.counts_bytes += o.counts_bytes;
        self.dictionary_bytes += o.dictionary_bytes;
    }

    /// Each figure with its name, in report order.
    pub fn named(&self) -> [(&'static str, u64); 5] {
        [
            ("terms", self.terms),
            ("pairs", self.pairs),
            ("postings_bytes", self.postings_bytes),
            ("counts_bytes", self.counts_bytes),
            ("dictionary_bytes", self.dictionary_bytes),
        ]
    }
}

/// The base layers split four ways, each family indexed in its `ALL` order.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Splits {
    /// By [`RowSetClass`], the term's frequency class in its unit.
    pub frequency: [SplitFigures; 4],
    /// By [`PostingsForm`].
    pub postings_form: [SplitFigures; 2],
    /// By [`TokenClass`].
    pub token_class: [SplitFigures; 3],
    /// By [`TokenLength`].
    pub token_length: [SplitFigures; 4],
}

impl Splits {
    /// Each family's name and its splits' names and figures, in report order.
    pub fn families(&self) -> [(&'static str, Vec<(&'static str, SplitFigures)>); 4] {
        [
            (
                "frequency",
                RowSetClass::ALL
                    .iter()
                    .zip(self.frequency)
                    .map(|(c, f)| (c.name(), f))
                    .collect(),
            ),
            (
                "postings_form",
                PostingsForm::ALL
                    .iter()
                    .zip(self.postings_form)
                    .map(|(c, f)| (c.name(), f))
                    .collect(),
            ),
            (
                "token_class",
                TokenClass::ALL
                    .iter()
                    .zip(self.token_class)
                    .map(|(c, f)| (c.name(), f))
                    .collect(),
            ),
            (
                "token_length",
                TokenLength::ALL
                    .iter()
                    .zip(self.token_length)
                    .map(|(c, f)| (c.name(), f))
                    .collect(),
            ),
        ]
    }

    /// Family `family` in [`Self::families`] order.
    fn family_mut(&mut self, family: usize) -> &mut [SplitFigures] {
        match family {
            0 => &mut self.frequency,
            1 => &mut self.postings_form,
            2 => &mut self.token_class,
            _ => &mut self.token_length,
        }
    }

    fn add(&mut self, o: &Splits) {
        let mut o = *o;
        for family in 0..4 {
            for (mine, theirs) in self.family_mut(family).iter_mut().zip(o.family_mut(family)) {
                mine.add(theirs);
            }
        }
    }

    /// `Err` naming the first family whose terms, pairs, postings bytes or
    /// counts bytes do not sum to `terms`, `pairs` and `layers`'.
    pub fn check_sums(&self, terms: u64, pairs: u64, layers: &LayerBytes) -> Result<(), String> {
        let want = (terms, pairs, layers.block_postings, layers.counts);
        for (family, splits) in self.families() {
            let mut got = (0, 0, 0, 0);
            for (_, s) in &splits {
                got.0 += s.terms;
                got.1 += s.pairs;
                got.2 += s.postings_bytes;
                got.3 += s.counts_bytes;
            }
            if got != want {
                return Err(format!(
                    "{family} splits sum to (terms, pairs, postings, counts) {got:?}, \
                     the base index holds {want:?}"
                ));
            }
        }
        Ok(())
    }
}

/// Row sets of one class.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowSetFigures {
    /// Encoded bytes.
    pub bytes: u64,
    /// `(term, block)` pairs whose row set the bytes hold.
    pub pairs: u64,
}

/// One object the census read.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectEntry {
    pub key: String,
    pub blake3: String,
    pub blocks: u32,
}

/// The answer the index gives for one query word.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum QueryAnswer {
    /// The word is exactly one token: the blocks holding it and the rows
    /// holding it, summed from the counts; the summed stored body length of
    /// those blocks, from the locators; and each unit holding it.
    Single {
        term: String,
        token: String,
        blocks: u64,
        rows: u64,
        scan_floor_bytes: u64,
        units: Vec<TermInUnit>,
    },
    /// The word tokenizes to nothing: no token, nothing counted.
    TokenizesToNothing { term: String },
    /// The word is a phrase; a block count does not answer it.
    NotSingleToken { term: String, tokens: Vec<String> },
}

/// One query term in one unit that holds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TermInUnit {
    /// `None` for a [`CensusUnit::Single`] census.
    pub output: Option<OutputKey>,
    pub blocks: u64,
    /// The stored body length of the unit's blocks holding the term.
    pub scan_floor_bytes: u64,
    /// The term's frequency class in the unit.
    pub class: RowSetClass,
}

/// Every layer as encoded, kept when [`CensusConfig::keep_encoded`] is set.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EncodedLayers {
    pub dictionary_blocks: Vec<u8>,
    pub dictionary_index: Vec<u8>,
    pub block_postings: Vec<u8>,
    pub counts: Vec<u8>,
    pub locators: Vec<u8>,
    pub metadata: Vec<u8>,
}

/// What one census measured.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Census {
    pub objects: Vec<ObjectEntry>,
    pub rows: u64,
    pub blocks: u64,
    pub layers: LayerBytes,
    /// The base layers split by term; zero unless [`CensusConfig::splits`].
    pub splits: Splits,
    /// Indexed by [`RowSetClass`] in [`RowSetClass::ALL`] order.
    pub row_sets: [RowSetFigures; 4],
    pub distinct_terms: u64,
    pub distinct_term_blocks: u64,
    /// The most bytes the builder's own structures held at once, from their
    /// capacities; an accounting, not the process RSS.
    /// Over several units, the largest unit's: units are built one at a time.
    pub peak_tracked_bytes: u64,
    pub queries: Vec<QueryAnswer>,
    /// One unit's layers; `None` for a census combined over several units.
    pub encoded: Option<EncodedLayers>,
    /// What one index covers.
    pub unit: CensusUnit,
    /// Each unit the census built, in build order.
    pub units: Vec<UnitFigures>,
    /// The count index figures; zero unless [`CensusConfig::count_index`].
    pub count_index: count_index::CountIndexCensus,
}

impl Census {
    pub fn row_set(&self, class: RowSetClass) -> RowSetFigures {
        self.row_sets[class.index()]
    }

    /// The unit whose builder held the most bytes, the first such in build
    /// order on a tie.
    pub fn largest_unit(&self) -> Option<&UnitFigures> {
        self.units.iter().rev().max_by_key(|u| u.peak_tracked_bytes)
    }

    /// Every unit's peak, summed: what one builder over all of them would have
    /// held at least, and what the census never holds at once.
    pub fn peak_tracked_bytes_sum(&self) -> u64 {
        self.units.iter().map(|u| u.peak_tracked_bytes).sum()
    }

    /// The census of a tenant whose compaction outputs are `outputs`, each
    /// built alone, in the order given: every layer, row-set, row, block, term
    /// and query figure summed, the objects and units concatenated, and the
    /// peak the largest output's.
    pub fn combine(outputs: Vec<(OutputKey, Census)>) -> Census {
        let mut total = Census {
            unit: CensusUnit::CompactionOutput,
            ..Census::default()
        };
        for (key, c) in outputs {
            total.rows += c.rows;
            total.blocks += c.blocks;
            total.layers.dictionary += c.layers.dictionary;
            total.layers.block_postings += c.layers.block_postings;
            total.layers.counts += c.layers.counts;
            total.layers.locators += c.layers.locators;
            total.layers.metadata += c.layers.metadata;
            total.splits.add(&c.splits);
            for (t, r) in total.row_sets.iter_mut().zip(c.row_sets) {
                t.bytes += r.bytes;
                t.pairs += r.pairs;
            }
            total.distinct_terms += c.distinct_terms;
            total.distinct_term_blocks += c.distinct_term_blocks;
            total.count_index.add(&c.count_index);
            total.peak_tracked_bytes = total.peak_tracked_bytes.max(c.peak_tracked_bytes);
            let mut queries = c.queries;
            for q in &mut queries {
                if let QueryAnswer::Single { units, .. } = q {
                    for u in units {
                        u.output = Some(key);
                    }
                }
            }
            if total.queries.is_empty() {
                total.queries = queries;
            } else {
                for (t, q) in total.queries.iter_mut().zip(queries) {
                    if let (
                        QueryAnswer::Single {
                            blocks,
                            rows,
                            scan_floor_bytes,
                            units,
                            ..
                        },
                        QueryAnswer::Single {
                            blocks: b,
                            rows: r,
                            scan_floor_bytes: f,
                            units: u,
                            ..
                        },
                    ) = (t, q)
                    {
                        *blocks += b;
                        *rows += r;
                        *scan_floor_bytes += f;
                        units.extend(u);
                    }
                }
            }
            total.objects.extend(c.objects);
            total.units.extend(c.units.into_iter().map(|u| UnitFigures {
                output: Some(key),
                ..u
            }));
        }
        total
    }
}

/// What one index covers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CensusUnit {
    /// Every object given, in one index: [`census`].
    #[default]
    Single,
    /// One index per compaction output: [`census_outputs`], and the tenant
    /// binary.
    CompactionOutput,
}

impl CensusUnit {
    pub fn name(self) -> &'static str {
        match self {
            CensusUnit::Single => "single",
            CensusUnit::CompactionOutput => "compaction_output",
        }
    }
}

/// A compaction output: the objects of one shard and ingest hour. Orders by
/// shard, then hour.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct OutputKey {
    pub shard: u32,
    pub ingest_hour_bucket: u32,
}

/// One unit's own figures.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnitFigures {
    /// `None` for a [`CensusUnit::Single`] census.
    pub output: Option<OutputKey>,
    pub objects: u64,
    pub rows: u64,
    pub blocks: u64,
    pub peak_tracked_bytes: u64,
}

/// `items` grouped by compaction output: groups by shard, then hour, and the
/// order of `items` inside a group.
pub fn group_by_output<T>(items: &[T], key: impl Fn(&T) -> OutputKey) -> Vec<(OutputKey, Vec<&T>)> {
    let mut groups: BTreeMap<OutputKey, Vec<&T>> = BTreeMap::new();
    for item in items {
        groups.entry(key(item)).or_default().push(item);
    }
    groups.into_iter().collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct BlockLocator {
    object: u32,
    block: u32,
    rows: u32,
    body_offset: u64,
    body_len: u64,
}

#[derive(Default)]
struct TermState {
    /// Global row ordinal plus one of the last row that counted this term.
    last_row: u64,
    df: u64,
    last_block: u64,
    /// `(block gap, distinct row count)` varint pairs; the first gap is the
    /// block itself.
    postings: Vec<u8>,
    rows: u64,
    row_set_bytes: u64,
    row_set_pairs: u64,
}

enum Query {
    Single { term: String, token: Vec<u8> },
    Answered(QueryAnswer),
}

/// Builds one census over the objects given to it, in order.
pub struct CensusBuilder {
    cfg: CensusConfig,
    terms: HashMap<Box<[u8]>, u32>,
    key_bytes: u64,
    states: Vec<TermState>,
    postings_capacity: u64,
    objects: Vec<ObjectEntry>,
    object_hashes: Vec<[u8; 32]>,
    locators: Vec<BlockLocator>,
    /// `(term id, row in block)` for every row a term counted in this block.
    scratch: Vec<(u32, u16)>,
    row_buf: Vec<u8>,
    rows: u64,
    peak: u64,
    queries: Vec<Query>,
}

impl CensusBuilder {
    pub fn new(cfg: CensusConfig) -> Self {
        let queries = cfg
            .query_terms
            .iter()
            .map(|term| {
                let mut toks: Vec<Vec<u8>> = Vec::new();
                for_each_token_bytes(term.as_bytes(), |t| toks.push(t.to_vec()));
                match toks.len() {
                    0 => Query::Answered(QueryAnswer::TokenizesToNothing { term: term.clone() }),
                    1 => Query::Single {
                        term: term.clone(),
                        token: toks.remove(0),
                    },
                    _ => Query::Answered(QueryAnswer::NotSingleToken {
                        term: term.clone(),
                        tokens: toks
                            .iter()
                            .map(|t| String::from_utf8_lossy(t).into_owned())
                            .collect(),
                    }),
                }
            })
            .collect();
        CensusBuilder {
            cfg,
            terms: HashMap::new(),
            key_bytes: 0,
            states: Vec::new(),
            postings_capacity: 0,
            objects: Vec::new(),
            object_hashes: Vec::new(),
            locators: Vec::new(),
            scratch: Vec::new(),
            row_buf: Vec::new(),
            rows: 0,
            peak: 0,
            queries,
        }
    }

    /// Starts the next object and returns its ordinal.
    pub fn begin_object(&mut self, key: &str, bytes: &[u8]) -> Result<u32, String> {
        let ordinal = u32::try_from(self.objects.len())
            .map_err(|_| "more objects than a u32 ordinal names".to_string())?;
        let digest = blake3::hash(bytes);
        let hash = *digest.as_bytes();
        self.objects.push(ObjectEntry {
            key: key.to_string(),
            blake3: digest.to_hex().to_string(),
            blocks: 0,
        });
        self.object_hashes.push(hash);
        Ok(ordinal)
    }

    /// Adds the next block of object `object`: its body page extent in BLOCKS
    /// and each row's body, `None` for a row without one.
    pub fn add_block<'b>(
        &mut self,
        object: u32,
        body_page: (u64, u64),
        bodies: impl IntoIterator<Item = Option<&'b [u8]>>,
    ) -> Result<(), String> {
        let entry = self
            .objects
            .get_mut(object as usize)
            .ok_or_else(|| format!("block for object {object}, which was never begun"))?;
        let block = entry.blocks;
        entry.blocks += 1;
        let global = self.locators.len() as u64;
        let mut in_block = 0usize;
        for body in bodies {
            if in_block == MAX_BLOCK_ROWS {
                return Err(format!(
                    "object {object} block {block} holds more than {MAX_BLOCK_ROWS} rows, \
                     past what a {ROW_OFFSET_BITS}-bit row offset names"
                ));
            }
            self.rows += 1;
            let row_marker = self.rows;
            let row = in_block as u16;
            in_block += 1;
            let Some(body) = body else { continue };
            if !self.cfg.indexing {
                if self.cfg.tokenize {
                    for_each_token_bytes(body, |tok| {
                        std::hint::black_box(tok);
                    });
                } else {
                    std::hint::black_box(body);
                }
                continue;
            }
            let CensusBuilder {
                terms,
                key_bytes,
                states,
                scratch,
                ..
            } = self;
            let mut fault = None;
            for_each_token_bytes(body, |tok| {
                let id = match terms.get(tok) {
                    Some(&id) => id,
                    None => {
                        let Ok(id) = u32::try_from(states.len()) else {
                            fault = Some("more terms than a u32 id names".to_string());
                            return;
                        };
                        terms.insert(tok.into(), id);
                        *key_bytes += tok.len() as u64;
                        states.push(TermState::default());
                        id
                    }
                };
                let st = &mut states[id as usize];
                if st.last_row != row_marker {
                    st.last_row = row_marker;
                    scratch.push((id, row));
                }
            });
            if let Some(f) = fault {
                return Err(f);
            }
        }
        self.locators.push(BlockLocator {
            object,
            block,
            rows: in_block as u32,
            body_offset: body_page.0,
            body_len: body_page.1,
        });
        if self.cfg.indexing {
            self.seal_block(global, in_block);
        }
        Ok(())
    }

    /// Turns the block's `(term, row)` hits into one posting, one count and one
    /// row set per term.
    fn seal_block(&mut self, global: u64, block_rows: usize) {
        self.scratch.sort_unstable();
        let mut i = 0;
        while i < self.scratch.len() {
            let id = self.scratch[i].0;
            let mut j = i;
            while j < self.scratch.len() && self.scratch[j].0 == id {
                j += 1;
            }
            let n = j - i;
            if self.cfg.row_sets {
                self.encode_row_set(i, j, block_rows);
            }
            let st = &mut self.states[id as usize];
            let gap = if st.df == 0 {
                global
            } else {
                global - st.last_block
            };
            let before = st.postings.capacity();
            put_uvarint(&mut st.postings, gap);
            put_uvarint(&mut st.postings, n as u64);
            self.postings_capacity += (st.postings.capacity() - before) as u64;
            st.df += 1;
            st.last_block = global;
            st.rows += n as u64;
            if self.cfg.row_sets {
                st.row_set_bytes += self.row_buf.len() as u64;
                st.row_set_pairs += 1;
            }
            i = j;
        }
        self.scratch.clear();
        self.note_peak(0);
    }

    /// Encodes the row set of `scratch[i..j]`, one term's hits in a block of
    /// `block_rows` rows, into `row_buf`.
    fn encode_row_set(&mut self, i: usize, j: usize, block_rows: usize) {
        self.row_buf.clear();
        if j - i <= ROW_SET_LIST_MAX {
            let mut packer = BitPacker::new(&mut self.row_buf);
            for &(_, r) in &self.scratch[i..j] {
                packer.put(u64::from(r), ROW_OFFSET_BITS);
            }
            packer.flush();
        } else {
            self.row_buf.resize(block_rows.div_ceil(8), 0);
            for &(_, r) in &self.scratch[i..j] {
                self.row_buf[usize::from(r) / 8] |= 1 << (r % 8);
            }
        }
    }

    fn tracked(&self) -> u64 {
        let slot = std::mem::size_of::<(Box<[u8]>, u32)>() as u64 + 1;
        self.terms.capacity() as u64 * slot
            + self.key_bytes
            + self.states.capacity() as u64 * std::mem::size_of::<TermState>() as u64
            + self.postings_capacity
            + self.scratch.capacity() as u64 * std::mem::size_of::<(u32, u16)>() as u64
            + self.row_buf.capacity() as u64
            + self.locators.capacity() as u64 * std::mem::size_of::<BlockLocator>() as u64
            + self.objects.capacity() as u64 * std::mem::size_of::<ObjectEntry>() as u64
            + self.object_hashes.capacity() as u64 * 32
    }

    fn note_peak(&mut self, extra: u64) {
        self.peak = self.peak.max(self.tracked() + extra);
    }

    fn unit_figures(&self) -> UnitFigures {
        UnitFigures {
            output: None,
            objects: self.objects.len() as u64,
            rows: self.rows,
            blocks: self.locators.len() as u64,
            peak_tracked_bytes: self.peak,
        }
    }

    /// Encodes every layer and returns the census of this one unit.
    pub fn finish(self) -> Result<Census, String> {
        self.finish_timed(&mut || 0.0).map(|(c, _)| c)
    }

    /// [`finish`](Self::finish), also returning the seconds `clock` advanced
    /// over the report phase: the splits ([`CensusConfig::splits`]) and the
    /// count index ([`CensusConfig::count_index`]). The phase runs after every
    /// base layer is encoded, so a caller timing the finish can take it out.
    /// Its buffers, and the postings the count index keeps past their encode,
    /// are not in [`Census::peak_tracked_bytes`].
    pub fn finish_timed(mut self, clock: &mut dyn FnMut() -> f64) -> Result<(Census, f64), String> {
        let blocks = self.locators.len() as u64;
        let mut census = Census {
            rows: self.rows,
            blocks,
            ..Census::default()
        };
        if !self.cfg.indexing {
            census.units = vec![self.unit_figures()];
            census.objects = self.objects;
            return Ok((census, 0.0));
        }

        let terms = std::mem::take(&mut self.terms);
        let mut order: Vec<(Box<[u8]>, u32)> = terms.into_iter().collect();
        order.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let order_bytes = order.capacity() as u64 * std::mem::size_of::<(Box<[u8]>, u32)>() as u64;
        // The map's keys moved into `order`; its slots are gone.
        self.note_peak(order_bytes);

        let mut out = EncodedLayers::default();
        let mut dict = DictEncoder::new(order.len());
        // Each term's postings and counts lengths, in `order`, for the splits.
        let mut lens: Vec<(u64, u64)> = Vec::new();
        let mut block_list = Vec::new();
        let mut count_list = Vec::new();
        let mut packed = Vec::new();
        // Each term's postings, in `order`, kept past their encode for the
        // count index phase; not in the tracked peak.
        let mut kept_postings: Vec<Vec<u8>> = Vec::new();
        let mut answers: HashMap<Vec<u8>, TermAnswer> = HashMap::new();
        let wanted: Vec<Vec<u8>> = self
            .queries
            .iter()
            .filter_map(|q| match q {
                Query::Single { token, .. } => Some(token.clone()),
                Query::Answered(_) => None,
            })
            .collect();

        for (term, id) in &order {
            if dict.begin(term, Some(&mut out.dictionary_blocks))? {
                self.note_peak(order_bytes + encoded_capacity(&out) + dict.raw.capacity() as u64);
            }
            let st = &mut self.states[*id as usize];
            let postings = std::mem::take(&mut st.postings);
            self.postings_capacity -= postings.capacity() as u64;
            block_list.clear();
            count_list.clear();
            let mut pos = 0usize;
            let mut at = 0u64;
            while pos < postings.len() {
                let gap = get_uvarint(&postings, &mut pos).map_err(|e| e.to_string())?;
                let count = get_uvarint(&postings, &mut pos).map_err(|e| e.to_string())?;
                at = if block_list.is_empty() { gap } else { at + gap };
                block_list.push(at);
                count_list.push(count - 1);
            }

            let p0 = out.block_postings.len();
            if PostingsForm::of(st.df, blocks) == PostingsForm::Bitset {
                let base = out.block_postings.len();
                out.block_postings
                    .resize(base + blocks.div_ceil(8) as usize, 0);
                for &b in &block_list {
                    out.block_postings[base + (b / 8) as usize] |= 1 << (b % 8);
                }
            } else {
                packed.clear();
                let mut last = 0u64;
                for (i, &b) in block_list.iter().enumerate() {
                    packed.push(if i == 0 { b } else { b - last - 1 });
                    last = b;
                }
                pack_runs(&packed, &mut out.block_postings);
            }
            let c0 = out.counts.len();
            pack_runs(&count_list, &mut out.counts);

            let plen = (out.block_postings.len() - p0) as u64;
            let clen = (out.counts.len() - c0) as u64;
            dict.entry(term, st.df, plen, clen);
            if self.cfg.splits {
                lens.push((plen, clen));
            }

            let class = RowSetClass::of(st.df, blocks);
            census.row_sets[class.index()].bytes += st.row_set_bytes;
            census.row_sets[class.index()].pairs += st.row_set_pairs;
            census.distinct_term_blocks += st.df;
            if wanted.iter().any(|w| w.as_slice() == &term[..]) {
                let scan_floor_bytes = block_list
                    .iter()
                    .map(|&b| self.locators[b as usize].body_len)
                    .sum();
                answers.insert(
                    term.to_vec(),
                    TermAnswer {
                        blocks: st.df,
                        rows: st.rows,
                        scan_floor_bytes,
                        class,
                    },
                );
            }
            if self.cfg.count_index {
                kept_postings.push(postings);
            }
        }
        out.dictionary_index = dict.finish(Some(&mut out.dictionary_blocks))?;

        let mut loc_raw = Vec::new();
        for l in &self.locators {
            put_uvarint(&mut loc_raw, u64::from(l.object));
            put_uvarint(&mut loc_raw, u64::from(l.block));
            put_uvarint(&mut loc_raw, u64::from(l.rows));
            put_uvarint(&mut loc_raw, l.body_offset);
            put_uvarint(&mut loc_raw, l.body_len);
        }
        out.locators = zstd::bulk::compress(&loc_raw, ZSTD_LEVEL)
            .map_err(|e| format!("zstd locators: {e}"))?;
        self.note_peak(order_bytes + encoded_capacity(&out) + loc_raw.capacity() as u64);

        let meta = &mut out.metadata;
        put_uvarint(meta, TOKENIZER_ID.len() as u64);
        meta.extend_from_slice(TOKENIZER_ID.as_bytes());
        put_uvarint(meta, self.object_hashes.len() as u64);
        for (hash, entry) in self.object_hashes.iter().zip(&self.objects) {
            meta.extend_from_slice(hash);
            put_uvarint(meta, u64::from(entry.blocks));
        }
        put_uvarint(meta, blocks);
        put_uvarint(meta, self.rows);
        put_uvarint(meta, order.len() as u64);
        for len in [
            out.dictionary_blocks.len(),
            out.dictionary_index.len(),
            out.block_postings.len(),
            out.counts.len(),
            out.locators.len(),
        ] {
            put_uvarint(meta, len as u64);
        }

        census.layers = LayerBytes {
            dictionary: (out.dictionary_blocks.len() + out.dictionary_index.len()) as u64,
            block_postings: out.block_postings.len() as u64,
            counts: out.counts.len() as u64,
            locators: out.locators.len() as u64,
            metadata: out.metadata.len() as u64,
        };
        census.distinct_terms = order.len() as u64;
        census.queries = self
            .queries
            .iter()
            .map(|q| match q {
                Query::Answered(a) => a.clone(),
                Query::Single { term, token } => {
                    let a = answers.get(token.as_slice());
                    QueryAnswer::Single {
                        term: term.clone(),
                        token: String::from_utf8_lossy(token).into_owned(),
                        blocks: a.map_or(0, |a| a.blocks),
                        rows: a.map_or(0, |a| a.rows),
                        scan_floor_bytes: a.map_or(0, |a| a.scan_floor_bytes),
                        units: a
                            .map(|a| TermInUnit {
                                output: None,
                                blocks: a.blocks,
                                scan_floor_bytes: a.scan_floor_bytes,
                                class: a.class,
                            })
                            .into_iter()
                            .collect(),
                    }
                }
            })
            .collect();
        self.note_peak(order_bytes + encoded_capacity(&out));
        census.peak_tracked_bytes = self.peak;

        let split_start = clock();
        if self.cfg.splits {
            census.splits = split_layers(&order, &self.states, &lens, blocks)?;
            census.splits.check_sums(
                census.distinct_terms,
                census.distinct_term_blocks,
                &census.layers,
            )?;
        }
        if self.cfg.count_index {
            let dfs: Vec<u64> = order
                .iter()
                .map(|(_, id)| self.states[*id as usize].df)
                .collect();
            let object_blocks: Vec<u32> = self.objects.iter().map(|o| o.blocks).collect();
            let queries: Vec<count_index::UnitTerm<'_>> = self
                .queries
                .iter()
                .filter_map(|q| match q {
                    Query::Single { term, token } => Some(count_index::UnitTerm {
                        term,
                        token,
                        census: answers
                            .get(token.as_slice())
                            .map(|a| (a.rows, a.blocks, a.scan_floor_bytes)),
                    }),
                    Query::Answered(_) => None,
                })
                .collect();
            census.count_index = count_index::unit_count_index(
                &order,
                &dfs,
                &kept_postings,
                &object_blocks,
                blocks,
                &queries,
            )?;
        }
        let split_s = clock() - split_start;

        census.units = vec![self.unit_figures()];
        census.objects = self.objects;
        if self.cfg.keep_encoded {
            census.encoded = Some(out);
        }
        Ok((census, split_s))
    }
}

struct TermAnswer {
    blocks: u64,
    rows: u64,
    scan_floor_bytes: u64,
    class: RowSetClass,
}

/// The base layers of one unit split four ways: `order` is the unit's sorted
/// terms, `lens` each term's postings and counts lengths in that order.
fn split_layers(
    order: &[(Box<[u8]>, u32)],
    states: &[TermState],
    lens: &[(u64, u64)],
    blocks: u64,
) -> Result<Splits, String> {
    if lens.len() != order.len() {
        return Err(format!(
            "{} postings lengths for {} terms",
            lens.len(),
            order.len()
        ));
    }
    let split_of = |term: &[u8], df: u64| -> [usize; 4] {
        [
            RowSetClass::of(df, blocks).index(),
            PostingsForm::of(df, blocks) as usize,
            TokenClass::of(term).index(),
            TokenLength::of(term) as usize,
        ]
    };
    let mut splits = Splits::default();
    let mut counts = [[0usize; 4]; 4];
    for (term, id) in order {
        for (family, at) in split_of(term, states[*id as usize].df)
            .into_iter()
            .enumerate()
        {
            counts[family][at] += 1;
        }
    }
    let mut encoders: Vec<Vec<DictEncoder>> = (0..4)
        .map(|family| {
            counts[family][..splits.family_mut(family).len()]
                .iter()
                .map(|&n| DictEncoder::new(n))
                .collect()
        })
        .collect();
    for ((term, id), &(plen, clen)) in order.iter().zip(lens) {
        let df = states[*id as usize].df;
        for (family, at) in split_of(term, df).into_iter().enumerate() {
            let figures = &mut splits.family_mut(family)[at];
            figures.terms += 1;
            figures.pairs += df;
            figures.postings_bytes += plen;
            figures.counts_bytes += clen;
            let enc = &mut encoders[family][at];
            enc.begin(term, None)?;
            enc.entry(term, df, plen, clen);
        }
    }
    for (family, encs) in encoders.into_iter().enumerate() {
        for (figures, enc) in splits.family_mut(family).iter_mut().zip(encs) {
            figures.dictionary_bytes = enc.finish_len()?;
        }
    }
    Ok(splits)
}

/// The dictionary layer's encoder: sorted terms front coded in blocks of
/// [`DICT_BLOCK_TERMS`], each block zstd compressed and headed by the layer
/// offsets of its first term's postings and counts, and a zstd compressed
/// sparse index of each block's first term and offset. The offsets count the
/// postings and counts of the terms given to it, in the order given.
///
/// A count-index encoder ([`Self::new_count`]) front codes the same way; its
/// block header carries one offset, of the first term's payload, and its
/// entries a block count, a payload form and a payload length.
struct DictEncoder {
    sparse: Vec<u8>,
    raw: Vec<u8>,
    blocks_len: u64,
    terms: usize,
    prev: Vec<u8>,
    postings_at: u64,
    counts_at: u64,
    count_index: bool,
}

impl DictEncoder {
    /// An encoder for a dictionary of `terms` terms.
    fn new(terms: usize) -> Self {
        let mut sparse = Vec::new();
        put_uvarint(&mut sparse, terms.div_ceil(DICT_BLOCK_TERMS) as u64);
        DictEncoder {
            sparse,
            raw: Vec::new(),
            blocks_len: 0,
            terms: 0,
            prev: Vec::new(),
            postings_at: 0,
            counts_at: 0,
            count_index: false,
        }
    }

    /// A count-index dictionary of `terms` terms.
    fn new_count(terms: usize) -> Self {
        DictEncoder {
            count_index: true,
            ..DictEncoder::new(terms)
        }
    }

    fn capacity(&self) -> u64 {
        (self.sparse.capacity() + self.raw.capacity() + self.prev.capacity()) as u64
    }

    /// Starts a block when `term` is the first of one, sealing the one before
    /// into `blocks` (`None`: only its length is kept). True when it started
    /// one.
    fn begin(&mut self, term: &[u8], blocks: Option<&mut Vec<u8>>) -> Result<bool, String> {
        if !self.terms.is_multiple_of(DICT_BLOCK_TERMS) {
            return Ok(false);
        }
        if self.terms > 0 {
            self.seal(blocks)?;
        }
        put_uvarint(&mut self.sparse, term.len() as u64);
        self.sparse.extend_from_slice(term);
        put_uvarint(&mut self.sparse, self.blocks_len);
        put_uvarint(&mut self.raw, self.postings_at);
        if !self.count_index {
            put_uvarint(&mut self.raw, self.counts_at);
        }
        self.prev.clear();
        Ok(true)
    }

    /// Front codes `term` against the term before it.
    fn front_code(&mut self, term: &[u8]) {
        let shared = self
            .prev
            .iter()
            .zip(term.iter())
            .take_while(|(a, b)| a == b)
            .count();
        put_uvarint(&mut self.raw, shared as u64);
        put_uvarint(&mut self.raw, (term.len() - shared) as u64);
        self.raw.extend_from_slice(&term[shared..]);
        self.prev.clear();
        self.prev.extend_from_slice(term);
        self.terms += 1;
    }

    /// Adds `term`, held in `df` blocks, with `plen` bytes of postings and
    /// `clen` of counts. [`Self::begin`] comes first.
    fn entry(&mut self, term: &[u8], df: u64, plen: u64, clen: u64) {
        self.front_code(term);
        put_uvarint(&mut self.raw, df);
        put_uvarint(&mut self.raw, plen);
        put_uvarint(&mut self.raw, clen);
        self.postings_at += plen;
        self.counts_at += clen;
    }

    /// Adds a count-index `term`, held in `df` blocks, whose payload of form
    /// `form` is `len` bytes. [`Self::begin`] comes first.
    fn entry_count(&mut self, term: &[u8], df: u64, form: u64, len: u64) {
        self.front_code(term);
        put_uvarint(&mut self.raw, df);
        put_uvarint(&mut self.raw, form);
        put_uvarint(&mut self.raw, len);
        self.postings_at += len;
    }

    fn seal(&mut self, blocks: Option<&mut Vec<u8>>) -> Result<(), String> {
        let z = zstd::bulk::compress(&self.raw, ZSTD_LEVEL)
            .map_err(|e| format!("zstd dictionary: {e}"))?;
        let mut len_only = Vec::new();
        let out = blocks.unwrap_or(&mut len_only);
        let start = out.len();
        put_uvarint(out, z.len() as u64);
        out.extend_from_slice(&z);
        self.blocks_len += (out.len() - start) as u64;
        self.raw.clear();
        Ok(())
    }

    /// Seals the last block into `blocks` and returns the compressed sparse
    /// index.
    fn finish(mut self, blocks: Option<&mut Vec<u8>>) -> Result<Vec<u8>, String> {
        if !self.raw.is_empty() {
            self.seal(blocks)?;
        }
        zstd::bulk::compress(&self.sparse, ZSTD_LEVEL)
            .map_err(|e| format!("zstd dictionary index: {e}"))
    }

    /// The dictionary's encoded bytes, blocks and sparse index; 0 when it
    /// holds no term, since a split with no term writes no dictionary.
    fn finish_len(mut self) -> Result<u64, String> {
        if self.terms == 0 {
            return Ok(0);
        }
        if !self.raw.is_empty() {
            self.seal(None)?;
        }
        let blocks_len = self.blocks_len;
        Ok(blocks_len + self.finish(None)?.len() as u64)
    }
}

fn encoded_capacity(out: &EncodedLayers) -> u64 {
    (out.dictionary_blocks.capacity()
        + out.dictionary_index.capacity()
        + out.block_postings.capacity()
        + out.counts.capacity()
        + out.locators.capacity()
        + out.metadata.capacity()) as u64
}

/// Appends `values` in runs of [`PACK_RUN`]: per run one byte naming the bit
/// width of its largest value, then the run packed at that width, LSB first.
pub fn pack_runs(values: &[u64], out: &mut Vec<u8>) {
    for run in values.chunks(PACK_RUN) {
        let max = run.iter().copied().max().unwrap_or(0);
        let width = 64 - max.leading_zeros();
        out.push(width as u8);
        let mut packer = BitPacker::new(out);
        for &v in run {
            packer.put(v, width);
        }
        packer.flush();
    }
}

struct BitPacker<'a> {
    out: &'a mut Vec<u8>,
    acc: u128,
    bits: u32,
}

impl<'a> BitPacker<'a> {
    fn new(out: &'a mut Vec<u8>) -> Self {
        BitPacker {
            out,
            acc: 0,
            bits: 0,
        }
    }

    fn put(&mut self, v: u64, width: u32) {
        self.acc |= u128::from(v) << self.bits;
        self.bits += width;
        while self.bits >= 8 {
            self.out.push(self.acc as u8);
            self.acc >>= 8;
            self.bits -= 8;
        }
    }

    fn flush(&mut self) {
        if self.bits > 0 {
            self.out.push(self.acc as u8);
        }
        self.acc = 0;
        self.bits = 0;
    }
}

/// Decodes the body column of every block of one RLOG object into `builder`,
/// taking each block's body page extent from PAGE_DIR.
pub fn census_object(
    builder: &mut CensusBuilder,
    key: &str,
    bytes: &[u8],
    cfg: &RlogConfig,
) -> Result<(), String> {
    let object = builder.begin_object(key, bytes)?;
    scan_object(key, bytes, cfg, |page, view| {
        let rows = view.surviving_count();
        builder.add_block(object, page, (0..rows).map(|i| view.body(i)))
    })
}

/// Decodes the body column of every block of one RLOG object and hands `f`
/// each block's body page extent from PAGE_DIR and its decoded view.
fn scan_object(
    key: &str,
    bytes: &[u8],
    cfg: &RlogConfig,
    mut f: impl FnMut((u64, u64), &ravel_logseg::ColumnarBlockView<'_>) -> Result<(), String>,
) -> Result<(), String> {
    let reader = RlogReader::new(bytes, cfg).map_err(|e| format!("{key}: open: {e}"))?;
    let mut scan = reader
        .scan_blocks(
            &Predicate::And(Vec::new()),
            &[],
            &ColumnSelection::fixed_only().with_body(),
        )
        .map_err(|e| format!("{key}: scan: {e}"))?;
    let page_dir = std::sync::Arc::clone(scan.page_dir());
    let mut expect = 0usize;
    while let Some(index) = scan.next_block_index() {
        if index != expect {
            return Err(format!("{key}: block {index} read where {expect} was due"));
        }
        expect += 1;
        let page = body_extent(&page_dir, index)
            .ok_or_else(|| format!("{key}: block {index}: body pages not contiguous"))?;
        let Some(view) = scan
            .next_block_columnar(bytes)
            .map_err(|e| format!("{key}: decode block {index}: {e}"))?
        else {
            break;
        };
        f(page, &view)?;
    }
    Ok(())
}

/// `(offset into BLOCKS, stored length)` of block `block`'s body pages,
/// `(0, 0)` when it has none, `None` when they are not contiguous.
fn body_extent(page_dir: &ravel_logseg::page_dir::PageDir, block: usize) -> Option<(u64, u64)> {
    let pages = page_dir.block_pages(u32::try_from(block).ok()?)?;
    let mut extent: Option<(u64, u64)> = None;
    for p in pages.iter().filter(|p| p.desc.column_id == COL_BODY) {
        extent = Some(match extent {
            None => (p.offset, p.desc.len),
            Some((start, len)) if start + len == p.offset => (start, len + p.desc.len),
            Some(_) => return None,
        });
    }
    Some(extent.unwrap_or((0, 0)))
}

/// A census over `objects` (`(key, bytes)`), in order, as one unit: one index
/// over all of them ([`CensusUnit::Single`]).
pub fn census(objects: &[(&str, &[u8])], config: CensusConfig) -> Result<Census, String> {
    let cfg = RlogConfig::default();
    let mut builder = CensusBuilder::new(config);
    for (key, bytes) in objects {
        census_object(&mut builder, key, bytes, &cfg)?;
    }
    builder.finish()
}

/// A census over `objects` (`(output, key, bytes)`) with one index per
/// compaction output ([`CensusUnit::CompactionOutput`]): outputs in
/// [`group_by_output`] order, each built and finished before the next begins.
pub fn census_outputs(
    objects: &[(OutputKey, &str, &[u8])],
    config: CensusConfig,
) -> Result<Census, String> {
    let mut outputs = Vec::new();
    for (key, group) in group_by_output(objects, |o| o.0) {
        let input: Vec<(&str, &[u8])> = group.iter().map(|o| (o.1, o.2)).collect();
        outputs.push((key, census(&input, config.clone())?));
    }
    Ok(Census::combine(outputs))
}

/// The ADR-5060 decision 1 gate for one corpus.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Decision {
    Go,
    Experimental,
    Stop,
}

/// Base index share at or under which a corpus may go.
pub const GO_SHARE: f64 = 0.08;
/// Base index share above which a corpus stops.
pub const STOP_SHARE: f64 = 0.12;
/// Build CPU, microseconds per row, at or under which a corpus may go.
pub const GO_CPU_US_PER_ROW: f64 = 2.5;
/// Build CPU, microseconds per row, above which a corpus stops.
pub const STOP_CPU_US_PER_ROW: f64 = 4.0;

/// GO when both figures are inside the go bound, STOP when either is past its
/// stop bound, EXPERIMENTAL otherwise. One corpus; nothing is averaged.
pub fn decide(base_index_share: f64, cpu_us_per_row: f64) -> Decision {
    if base_index_share > STOP_SHARE || cpu_us_per_row > STOP_CPU_US_PER_ROW {
        Decision::Stop
    } else if base_index_share <= GO_SHARE && cpu_us_per_row <= GO_CPU_US_PER_ROW {
        Decision::Go
    } else {
        Decision::Experimental
    }
}

/// Every figure the binary reports, each exactly once.
pub const FIGURES: &[&str] = &[
    "live_bytes",
    "rows",
    "blocks",
    "layer_bytes.dictionary",
    "layer_share.dictionary",
    "layer_bytes.block_postings",
    "layer_share.block_postings",
    "layer_bytes.counts",
    "layer_share.counts",
    "layer_bytes.locators",
    "layer_share.locators",
    "layer_bytes.metadata",
    "layer_share.metadata",
    "base_index_bytes",
    "base_index_share",
    "row_set_bytes.df_1",
    "row_set_share.df_1",
    "row_set_bytes.df_2_16",
    "row_set_share.df_2_16",
    "row_set_bytes.df_17_to_1_16",
    "row_set_share.df_17_to_1_16",
    "row_set_bytes.df_above_1_16",
    "row_set_share.df_above_1_16",
    "row_set_cpu_s_median",
    "row_set_cpu_us_per_row",
    "distinct_terms",
    "distinct_term_blocks",
    "split_terms.frequency.df_1",
    "split_pairs.frequency.df_1",
    "split_postings_bytes.frequency.df_1",
    "split_counts_bytes.frequency.df_1",
    "split_dictionary_bytes.frequency.df_1",
    "split_terms.frequency.df_2_16",
    "split_pairs.frequency.df_2_16",
    "split_postings_bytes.frequency.df_2_16",
    "split_counts_bytes.frequency.df_2_16",
    "split_dictionary_bytes.frequency.df_2_16",
    "split_terms.frequency.df_17_to_1_16",
    "split_pairs.frequency.df_17_to_1_16",
    "split_postings_bytes.frequency.df_17_to_1_16",
    "split_counts_bytes.frequency.df_17_to_1_16",
    "split_dictionary_bytes.frequency.df_17_to_1_16",
    "split_terms.frequency.df_above_1_16",
    "split_pairs.frequency.df_above_1_16",
    "split_postings_bytes.frequency.df_above_1_16",
    "split_counts_bytes.frequency.df_above_1_16",
    "split_dictionary_bytes.frequency.df_above_1_16",
    "split_terms.postings_form.bitset",
    "split_pairs.postings_form.bitset",
    "split_postings_bytes.postings_form.bitset",
    "split_counts_bytes.postings_form.bitset",
    "split_dictionary_bytes.postings_form.bitset",
    "split_terms.postings_form.packed",
    "split_pairs.postings_form.packed",
    "split_postings_bytes.postings_form.packed",
    "split_counts_bytes.postings_form.packed",
    "split_dictionary_bytes.postings_form.packed",
    "split_terms.token_class.digit",
    "split_pairs.token_class.digit",
    "split_postings_bytes.token_class.digit",
    "split_counts_bytes.token_class.digit",
    "split_dictionary_bytes.token_class.digit",
    "split_terms.token_class.letters",
    "split_pairs.token_class.letters",
    "split_postings_bytes.token_class.letters",
    "split_counts_bytes.token_class.letters",
    "split_dictionary_bytes.token_class.letters",
    "split_terms.token_class.non_ascii",
    "split_pairs.token_class.non_ascii",
    "split_postings_bytes.token_class.non_ascii",
    "split_counts_bytes.token_class.non_ascii",
    "split_dictionary_bytes.token_class.non_ascii",
    "split_terms.token_length.len_1_4",
    "split_pairs.token_length.len_1_4",
    "split_postings_bytes.token_length.len_1_4",
    "split_counts_bytes.token_length.len_1_4",
    "split_dictionary_bytes.token_length.len_1_4",
    "split_terms.token_length.len_5_8",
    "split_pairs.token_length.len_5_8",
    "split_postings_bytes.token_length.len_5_8",
    "split_counts_bytes.token_length.len_5_8",
    "split_dictionary_bytes.token_length.len_5_8",
    "split_terms.token_length.len_9_16",
    "split_pairs.token_length.len_9_16",
    "split_postings_bytes.token_length.len_9_16",
    "split_counts_bytes.token_length.len_9_16",
    "split_dictionary_bytes.token_length.len_9_16",
    "split_terms.token_length.len_17_plus",
    "split_pairs.token_length.len_17_plus",
    "split_postings_bytes.token_length.len_17_plus",
    "split_counts_bytes.token_length.len_17_plus",
    "split_dictionary_bytes.token_length.len_17_plus",
    "peak_tracked_bytes",
    "decode_cpu_s_median",
    "tokenize_cpu_s_median",
    "index_cpu_s_median",
    "build_cpu_us_per_row_incl_tokenize",
    "build_cpu_us_per_row",
    // count_index::CI_FIGURES, in its order.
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

/// The figures of [`FIGURES`] reported only when row sets are built.
pub const ROW_SET_FIGURES: [&str; 10] = [
    "row_set_bytes.df_1",
    "row_set_share.df_1",
    "row_set_bytes.df_2_16",
    "row_set_share.df_2_16",
    "row_set_bytes.df_17_to_1_16",
    "row_set_share.df_17_to_1_16",
    "row_set_bytes.df_above_1_16",
    "row_set_share.df_above_1_16",
    "row_set_cpu_s_median",
    "row_set_cpu_us_per_row",
];

/// The figures a run reports, in order: [`FIGURES`], less
/// [`ROW_SET_FIGURES`] when row sets are not built.
pub fn figure_names(row_sets: bool) -> Vec<&'static str> {
    FIGURES
        .iter()
        .copied()
        .filter(|n| row_sets || !ROW_SET_FIGURES.contains(n))
        .collect()
}

/// One reported figure; `None` when it could not be computed. `noisy` marks
/// a CPU-per-row figure of [`CPU_PER_ROW_FIGURES`] that is negative or not
/// finite: a difference of medians that noise pushed below zero, not a cost.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Figure {
    pub name: String,
    pub value: Option<f64>,
    #[serde(default)]
    pub noisy: bool,
}

/// The figures of `census` over `live_bytes`, with the build CPU medians of
/// the decode-only, decode-and-tokenize and base index passes, and, when row
/// sets were built, of the index-with-row-sets pass. Without it the figures of
/// [`ROW_SET_FIGURES`] are left out. The count index figures follow
/// ([`count_index::ci_figures`]), from `census.count_index` and `bounded`,
/// then one set of [`count_index::CI_TERM_FIGURES`] per single-token query.
pub fn figures(
    census: &Census,
    live_bytes: u64,
    decode_cpu_s: &[f64],
    tokenize_cpu_s: &[f64],
    index_cpu_s: &[f64],
    row_set_cpu_s: Option<&[f64]>,
    bounded: &count_index::BoundedRun,
) -> Vec<Figure> {
    let share = |b: u64| (live_bytes > 0).then(|| b as f64 / live_bytes as f64);
    let index = crate::t13::median(index_cpu_s);
    let per_row = |base: Option<f64>, over: Option<f64>| match (base, over) {
        (Some(b), Some(i)) if census.rows > 0 => Some((i - b) * 1e6 / census.rows as f64),
        _ => None,
    };
    let mut out = Vec::new();
    let mut put = |name: String, value: Option<f64>| {
        let noisy = CPU_PER_ROW_FIGURES.contains(&name.as_str())
            && value.is_some_and(|v| !(v.is_finite() && v >= 0.0));
        out.push(Figure { name, value, noisy })
    };
    put("live_bytes".into(), Some(live_bytes as f64));
    put("rows".into(), Some(census.rows as f64));
    put("blocks".into(), Some(census.blocks as f64));
    for (name, bytes) in census.layers.named() {
        put(format!("layer_bytes.{name}"), Some(bytes as f64));
        put(format!("layer_share.{name}"), share(bytes));
    }
    let base = census.layers.base();
    put("base_index_bytes".into(), Some(base as f64));
    put("base_index_share".into(), share(base));
    if let Some(row_set_cpu_s) = row_set_cpu_s {
        for class in RowSetClass::ALL {
            let b = census.row_set(class).bytes;
            put(format!("row_set_bytes.{}", class.name()), Some(b as f64));
            put(format!("row_set_share.{}", class.name()), share(b));
        }
        let row_set = crate::t13::median(row_set_cpu_s);
        put("row_set_cpu_s_median".into(), row_set);
        put("row_set_cpu_us_per_row".into(), per_row(index, row_set));
    }
    put("distinct_terms".into(), Some(census.distinct_terms as f64));
    put(
        "distinct_term_blocks".into(),
        Some(census.distinct_term_blocks as f64),
    );
    for (family, splits) in census.splits.families() {
        for (split, f) in splits {
            for (metric, v) in f.named() {
                put(format!("split_{metric}.{family}.{split}"), Some(v as f64));
            }
        }
    }
    put(
        "peak_tracked_bytes".into(),
        Some(census.peak_tracked_bytes as f64),
    );
    let decode = crate::t13::median(decode_cpu_s);
    let tokenize = crate::t13::median(tokenize_cpu_s);
    put("decode_cpu_s_median".into(), decode);
    put("tokenize_cpu_s_median".into(), tokenize);
    put("index_cpu_s_median".into(), index);
    put(
        "build_cpu_us_per_row_incl_tokenize".into(),
        per_row(decode, index),
    );
    put("build_cpu_us_per_row".into(), per_row(tokenize, index));
    for (name, value) in count_index::ci_figures(
        &census.count_index,
        bounded,
        live_bytes,
        census.rows,
        tokenize_cpu_s,
    ) {
        put(name, value);
    }
    out
}

/// The tokens of `census`'s single-token queries, in query order: the
/// suffixes of the per-term count index figures.
pub fn query_tokens(census: &Census) -> Vec<String> {
    census
        .count_index
        .terms
        .iter()
        .map(|t| t.token.clone())
        .collect()
}

/// The CPU figure the gate reads: the base index over a decode-and-tokenize
/// baseline, since the index reuses the bloom builder's tokens.
pub const GATED_CPU_FIGURE: &str = "build_cpu_us_per_row";

/// The differences of CPU medians, marked noisy when negative or not finite.
/// Only [`GATED_CPU_FIGURE`] can stop a decision; the others are diagnostic.
pub const CPU_PER_ROW_FIGURES: [&str; 4] = [
    "row_set_cpu_us_per_row",
    "build_cpu_us_per_row_incl_tokenize",
    GATED_CPU_FIGURE,
    "ci_bounded_cpu_us_per_row",
];

/// The gate over `figures`, with the share and gated CPU figure it read.
///
/// A `base_index_share` past [`STOP_SHARE`] is STOP whatever the CPU figures
/// are. Otherwise a [`GATED_CPU_FIGURE`] that is negative or not finite is
/// `Err`: the decision would rest on noise. `Ok(None)` when the share, or the
/// gated figure below the stop share, is absent. The diagnostic CPU figures
/// are never read.
pub fn gate(figures: &[Figure]) -> Result<Option<(Decision, f64, Option<f64>)>, String> {
    let share = figure(figures, "base_index_share");
    let cpu = figure(figures, GATED_CPU_FIGURE);
    let Some(s) = share else { return Ok(None) };
    if s > STOP_SHARE {
        return Ok(Some((Decision::Stop, s, cpu)));
    }
    let Some(c) = cpu else { return Ok(None) };
    if !(c.is_finite() && c >= 0.0) {
        return Err(format!(
            "{GATED_CPU_FIGURE} is {c}, negative or not finite: the index passes cost no \
             more than their baseline within noise; rerun with a larger --repeat"
        ));
    }
    Ok(Some((decide(s, c), s, Some(c))))
}

/// True when every name of [`figure_names`]`(row_sets)`, and every per-term
/// count index figure of `tokens`, appears exactly once with a value and
/// nothing else appears.
pub fn complete(figures: &[Figure], row_sets: bool, tokens: &[String]) -> bool {
    let mut names: Vec<String> = figure_names(row_sets)
        .into_iter()
        .map(str::to_string)
        .collect();
    names.extend(count_index::term_figure_names(tokens));
    figures.len() == names.len()
        && names.iter().all(|name| {
            let mut hits = figures.iter().filter(|f| f.name == *name);
            matches!((hits.next(), hits.next()), (Some(f), None) if f.value.is_some())
        })
}

/// The value of figure `name` when it appears exactly once with a value.
pub fn figure(figures: &[Figure], name: &str) -> Option<f64> {
    let mut hits = figures.iter().filter(|f| f.name == name);
    match (hits.next(), hits.next()) {
        (Some(f), None) => f.value,
        _ => None,
    }
}

/// One printed line per figure: `figure <name> <value>`, or `missing` in place
/// of a value that could not be computed, with ` noisy` after a noisy one.
pub fn figure_line(f: &Figure) -> String {
    let line = match f.value {
        Some(v) if v.fract() == 0.0 && v.abs() < 1e15 => format!("figure {} {}", f.name, v as i64),
        Some(v) => format!("figure {} {v:.6}", f.name),
        None => format!("figure {} missing", f.name),
    };
    if f.noisy {
        format!("{line} noisy")
    } else {
        line
    }
}

/// The host a census ran on: git HEAD, `uname -m`, CPU count and total
/// memory in KiB.
pub fn host() -> (String, String, usize, u64) {
    use crate::string_fingerprint_report::{command_out, git_head, mem_total_kib};
    (
        git_head(),
        command_out("uname", &["-m"]),
        std::thread::available_parallelism().map_or(1, usize::from),
        mem_total_kib(),
    )
}

/// The two RLOG objects of the hand-built fixture: the first holds two blocks
/// of three rows, the second one block of two.
pub fn fixture_objects() -> Result<Vec<Vec<u8>>, String> {
    let objects: [&[&str]; 2] = [
        &[
            "error disk full",
            "Error ERROR retry",
            "ok",
            "disk ok",
            "",
            "İstanbul error",
        ],
        &["retry disk", "istanbul ok ok"],
    ];
    let mut out = Vec::new();
    let mut ts = 1_000i64;
    for (seq, bodies) in objects.iter().enumerate() {
        out.push(rlog_object(bodies, ts, seq as u64 + 1)?);
        ts += 1_000 * bodies.len() as i64;
    }
    Ok(out)
}

/// One RLOG object of one stream holding `bodies`, three rows to a block,
/// event times `first_ts_ns` and on in steps of 1,000 ns.
pub fn rlog_object(bodies: &[&str], first_ts_ns: i64, writer_seq: u64) -> Result<Vec<u8>, String> {
    use ravel_logseg::{AttrValue, LogRecord, ObjectIdentity, RlogWriter, stream_attrs_bytes};
    use ravel_types::logstream::log_stream_id;
    let cfg = RlogConfig {
        block_target_records: 3,
        ..RlogConfig::default()
    };
    let resource = vec![(
        "service.name".to_string(),
        AttrValue::Str("token-census-fixture".to_string()),
    )];
    let stream_id = log_stream_id(&resource, "token_census", "1", &[]);
    let stream_attrs = stream_attrs_bytes(&resource, "token_census", "1", &[]);
    let mut writer = RlogWriter::new(
        cfg,
        ObjectIdentity {
            tenant_hash: [0x5e; 16],
            shard: 0,
            writer_id: [0x62; 16],
            writer_epoch: 1,
            writer_seq,
        },
    );
    let mut ts = first_ts_ns;
    for body in bodies {
        writer
            .push(LogRecord {
                stream_id,
                stream_attrs: stream_attrs.clone(),
                ts_ns: ts,
                observed_ts_ns: ts,
                severity_num: 9,
                severity_text: "INFO".to_string(),
                body: (*body).to_string(),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: Vec::new(),
            })
            .map_err(|e| format!("fixture push: {e}"))?;
        ts += 1_000;
    }
    writer.finish().map_err(|e| format!("fixture finish: {e}"))
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;

    fn indexing(query_terms: &[&str]) -> CensusConfig {
        CensusConfig {
            indexing: true,
            tokenize: false,
            row_sets: true,
            keep_encoded: true,
            splits: true,
            count_index: true,
            query_terms: query_terms.iter().map(|s| s.to_string()).collect(),
        }
    }

    /// A bounded pass of 6 s per repeat with a process high-water read, so
    /// every count index figure has a value.
    fn bounded() -> count_index::BoundedRun {
        count_index::BoundedRun {
            cpu_s: vec![6.0],
            process_hwm_bytes: Some(1 << 20),
            ..count_index::BoundedRun::default()
        }
    }

    fn one_block(bodies: &[&[u8]], query_terms: &[&str]) -> Census {
        let mut b = CensusBuilder::new(indexing(query_terms));
        let o = b.begin_object("k", b"object").unwrap();
        b.add_block(o, (0, 0), bodies.iter().map(|x| Some(*x)))
            .unwrap();
        b.finish().unwrap()
    }

    fn single(census: &Census, i: usize) -> (u64, u64) {
        match &census.queries[i] {
            QueryAnswer::Single { blocks, rows, .. } => (*blocks, *rows),
            other => panic!("not a single token: {other:?}"),
        }
    }

    #[test]
    fn counts_repeated_tokens_once_per_row_across_dedup_cache_hits() {
        let same: Vec<&[u8]> = vec![b"error error"; 8_192];
        let c = one_block(&same, &["error"]);
        assert_eq!(single(&c, 0), (1, 8_192));

        let alternating: Vec<&[u8]> = (0..8_192)
            .map(|i| {
                if i % 2 == 0 {
                    &b"error alpha"[..]
                } else {
                    &b"beta error"[..]
                }
            })
            .collect();
        let c = one_block(&alternating, &["error", "alpha", "beta"]);
        assert_eq!(single(&c, 0), (1, 8_192));
        assert_eq!(single(&c, 1), (1, 4_096));
        assert_eq!(single(&c, 2), (1, 4_096));
    }

    /// The census unit here is one index over both fixture objects
    /// ([`CensusUnit::Single`]): they are one compaction output, shard 0 hour 0
    /// of the fixture tenant, so the single-unit figures are that output's.
    ///
    /// The fixture's terms, by block (0 and 1 in the first object, 2 in the
    /// second), with each block's distinct-row count:
    ///
    /// disk 0:1 1:1 2:1; error 0:2 1:1; full 0:1; istanbul 1:1 2:1;
    /// ok 0:1 1:1 2:1; retry 0:1 2:1.
    ///
    /// `Error ERROR retry` holds `error` twice and counts one row; `İstanbul`
    /// folds to `istanbul` and `istanbul ok ok` holds `ok` twice.
    fn fixture_census() -> Census {
        let objs = fixture_objects().unwrap();
        census(
            &[("a", &objs[0]), ("b", &objs[1])],
            indexing(&["disk", "ERROR", "  ", "ok ok", "İstanbul", "absent"]),
        )
        .unwrap()
    }

    /// The stored length of each fixture block's body pages, read from each
    /// object's PAGE_DIR, blocks numbered across both objects.
    fn fixture_body_lens() -> Vec<u64> {
        let mut out = Vec::new();
        for bytes in fixture_objects().unwrap() {
            let reader = RlogReader::new(&bytes, &RlogConfig::default()).unwrap();
            let scan = reader
                .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
                .unwrap();
            for b in 0..scan.page_dir().block_count() {
                let pages = scan.page_dir().block_pages(b as u32).unwrap();
                out.push(
                    pages
                        .iter()
                        .filter(|p| p.desc.column_id == COL_BODY)
                        .map(|p| p.desc.len)
                        .sum(),
                );
            }
        }
        out
    }

    #[test]
    fn exact_layer_bytes_on_fixture() {
        let c = fixture_census();
        assert_eq!(c.unit, CensusUnit::Single);
        assert_eq!(c.units.len(), 1);
        assert_eq!(c.rows, 8);
        assert_eq!(c.blocks, 3);
        assert_eq!(c.distinct_terms, 6);
        assert_eq!(c.distinct_term_blocks, 13);
        let enc = c.encoded.clone().unwrap();
        // Every term is in more than 1/16 of 3 blocks: a 1-byte bitset each.
        assert_eq!(
            enc.block_postings,
            vec![0b111, 0b011, 0b001, 0b110, 0b111, 0b101]
        );
        assert_eq!(c.layers.block_postings, 6);
        // Counts minus one, one run per term: a width byte, then the run.
        // error (1, 0) packs at width 1 into one byte; every other term is all
        // zeros, width 0 and no packed byte.
        assert_eq!(enc.counts, vec![0, 1, 0b01, 0, 0, 0, 0]);
        assert_eq!(c.layers.counts, 7);
        // Metadata: tokenizer id (1 + 19), object count 1, two objects of
        // 32 + 1 bytes, blocks 1, rows 1, terms 1, five 1-byte lengths.
        assert_eq!(c.layers.metadata, 1 + 19 + 1 + 2 * 33 + 1 + 1 + 1 + 5);
        assert_eq!(c.layers.metadata, enc.metadata.len() as u64);
        // The zstd layers: pinned, and equal to the bytes kept.
        assert_eq!(
            c.layers.dictionary,
            (enc.dictionary_blocks.len() + enc.dictionary_index.len()) as u64
        );
        assert_eq!(c.layers.locators, enc.locators.len() as u64);
        assert_eq!(c.layers.dictionary, DICTIONARY_BYTES);
        assert_eq!(c.layers.locators, LOCATOR_BYTES);
        assert_eq!(
            c.layers.base(),
            DICTIONARY_BYTES + 6 + 7 + LOCATOR_BYTES + 95
        );

        // Row sets: 13-bit offsets, 2 bytes for one row and 4 for two (error
        // in block 0). `full` is the one term in a single block.
        assert_eq!(
            c.row_set(RowSetClass::Df1),
            RowSetFigures { bytes: 2, pairs: 1 }
        );
        assert_eq!(
            c.row_set(RowSetClass::Df2To16),
            RowSetFigures {
                bytes: 11 * 2 + 4,
                pairs: 12
            }
        );
        assert_eq!(c.row_set(RowSetClass::Df17To1_16), RowSetFigures::default());
        assert_eq!(
            c.row_set(RowSetClass::DfAbove1_16),
            RowSetFigures::default()
        );

        // Every term decodes back from the encoded layers alone.
        let want: &[(&str, &[u64], &[u64])] = &[
            ("disk", &[0, 1, 2], &[1, 1, 1]),
            ("error", &[0, 1], &[2, 1]),
            ("full", &[0], &[1]),
            ("istanbul", &[1, 2], &[1, 1]),
            ("ok", &[0, 1, 2], &[1, 1, 1]),
            ("retry", &[0, 2], &[1, 1]),
        ];
        for (term, blocks, counts) in want {
            assert_eq!(
                lookup(&enc, 3, term.as_bytes()),
                Some((blocks.to_vec(), counts.to_vec())),
                "{term}"
            );
        }
        assert_eq!(lookup(&enc, 3, b"absent"), None);
        assert_eq!(lookup(&enc, 3, b"a"), None);
        assert_eq!(lookup(&enc, 3, b"zz"), None);
    }

    /// The two zstd layers of the fixture, as zstd level 3 encodes them; a
    /// change to the dictionary or locator layout, to the fixture's page
    /// offsets, or to zstd moves them.
    const DICTIONARY_BYTES: u64 = 86;
    const LOCATOR_BYTES: u64 = 24;

    #[test]
    fn fixture_locators_name_each_blocks_body_pages() {
        let objs = fixture_objects().unwrap();
        let c = fixture_census();
        let raw = zstd::decode_all(&c.encoded.unwrap().locators[..]).unwrap();
        let mut pos = 0;
        let mut rows = Vec::new();
        for (o, bytes) in objs.iter().enumerate() {
            let reader = RlogReader::new(bytes, &RlogConfig::default()).unwrap();
            let scan = reader
                .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
                .unwrap();
            let blocks = scan.page_dir().block_count();
            for b in 0..blocks {
                let mut v = [0u64; 5];
                for x in &mut v {
                    *x = get_uvarint(&raw, &mut pos).unwrap();
                }
                let pages = scan.page_dir().block_pages(b as u32).unwrap();
                let body: Vec<_> = pages
                    .iter()
                    .filter(|p| p.desc.column_id == COL_BODY)
                    .collect();
                assert!(!body.is_empty());
                let len: u64 = body.iter().map(|p| p.desc.len).sum();
                assert_eq!(v[0], o as u64);
                assert_eq!(v[1], b);
                assert_eq!(v[3], body[0].offset);
                assert_eq!(v[4], len);
                rows.push(v[2]);
            }
        }
        assert_eq!(pos, raw.len());
        assert_eq!(rows, vec![3, 3, 2]);
    }

    #[test]
    fn query_terms_are_answered_and_empty_ones_never_counted() {
        let c = fixture_census();
        // Each block's stored body length, from PAGE_DIR, in block order.
        let body = fixture_body_lens();
        let answer = |term: &str, token: &str, rows: u64, held: &[usize]| {
            let floor: u64 = held.iter().map(|&b| body[b]).sum();
            QueryAnswer::Single {
                term: term.into(),
                token: token.into(),
                blocks: held.len() as u64,
                rows,
                scan_floor_bytes: floor,
                units: vec![TermInUnit {
                    output: None,
                    blocks: held.len() as u64,
                    scan_floor_bytes: floor,
                    class: RowSetClass::Df2To16,
                }],
            }
        };
        assert_eq!(
            c.queries,
            vec![
                answer("disk", "disk", 3, &[0, 1, 2]),
                answer("ERROR", "error", 3, &[0, 1]),
                QueryAnswer::TokenizesToNothing { term: "  ".into() },
                QueryAnswer::NotSingleToken {
                    term: "ok ok".into(),
                    tokens: vec!["ok".into(), "ok".into()]
                },
                answer("İstanbul", "istanbul", 2, &[1, 2]),
                QueryAnswer::Single {
                    term: "absent".into(),
                    token: "absent".into(),
                    blocks: 0,
                    rows: 0,
                    scan_floor_bytes: 0,
                    units: Vec::new(),
                },
            ]
        );
        let plain = census(
            &[
                ("a", &fixture_objects().unwrap()[0]),
                ("b", &fixture_objects().unwrap()[1]),
            ],
            indexing(&[]),
        )
        .unwrap();
        assert_eq!(plain.layers, c.layers);
        assert_eq!(plain.distinct_terms, c.distinct_terms);
    }

    #[test]
    fn zero_rows_and_zero_objects() {
        let empty = census(&[], indexing(&["x"])).unwrap();
        assert_eq!((empty.rows, empty.blocks, empty.distinct_terms), (0, 0, 0));
        assert_eq!(empty.layers.block_postings, 0);
        assert_eq!(empty.layers.counts, 0);
        assert_eq!(single(&empty, 0), (0, 0));
        let f = figures(&empty, 0, &[0.0], &[0.0], &[0.0], Some(&[0.0]), &bounded());
        assert!(
            !complete(&f, true, &query_tokens(&empty)),
            "no live bytes leaves every share missing"
        );
        assert_eq!(figure(&f, "base_index_share"), None);
        assert_eq!(figure(&f, "build_cpu_us_per_row"), None);

        let mut b = CensusBuilder::new(indexing(&[]));
        let o = b.begin_object("k", b"o").unwrap();
        b.add_block(o, (0, 0), std::iter::empty()).unwrap();
        let c = b.finish().unwrap();
        assert_eq!((c.rows, c.blocks, c.distinct_terms), (0, 1, 0));
    }

    #[test]
    fn empty_and_absent_bodies_yield_no_token() {
        let mut b = CensusBuilder::new(indexing(&[]));
        let o = b.begin_object("k", b"o").unwrap();
        b.add_block(o, (0, 0), [Some(&b""[..]), None, Some(&b" ,.;"[..])])
            .unwrap();
        let c = b.finish().unwrap();
        assert_eq!(c.rows, 3);
        assert_eq!(c.distinct_terms, 0);
        assert_eq!(c.distinct_term_blocks, 0);
    }

    #[test]
    fn unicode_and_full_case_mapping_match_the_tokenizer() {
        let bodies = [
            "İstanbul",
            "ISTANBUL",
            "STRASSE",
            "ΑΒΓ",
            "МОСКВА",
            "a\u{0301}\u{0300}\u{0307}",
        ];
        let raw: Vec<&[u8]> = bodies.iter().map(|b| b.as_bytes()).collect();
        let c = one_block(
            &raw,
            &["istanbul", "strasse", "αβγ", "москва", "a", "İSTANBUL"],
        );
        // The pins of ravel_codec's tokenizer tests
        // (`dotted_i_folds_to_ascii_across_case`, `unicode_word_is_lowercased`,
        // `combining_marks_after_letter_fold_to_letter`).
        assert_eq!(single(&c, 0), (1, 2));
        assert_eq!(single(&c, 1), (1, 1));
        assert_eq!(single(&c, 2), (1, 1));
        assert_eq!(single(&c, 3), (1, 1));
        assert_eq!(single(&c, 4), (1, 1));
        assert_eq!(single(&c, 5), (1, 2));
        let mut distinct: Vec<Vec<u8>> = bodies
            .iter()
            .flat_map(|b| ravel_codec::tokenizer::tokens(b))
            .collect();
        distinct.sort();
        distinct.dedup();
        assert_eq!(c.distinct_terms, distinct.len() as u64);
        assert_eq!(c.distinct_terms, 5);
    }

    #[test]
    fn tokens_truncate_at_64_bytes() {
        let long = "x".repeat(100);
        let multi = "é".repeat(40);
        let c = one_block(
            &[long.as_bytes(), multi.as_bytes(), "x".repeat(64).as_bytes()],
            &[&"x".repeat(64), &"x".repeat(80), &"é".repeat(32)],
        );
        // 100 x's and 64 x's are one term; 40 é's truncate to 32.
        assert_eq!(c.distinct_terms, 2);
        assert_eq!(single(&c, 0), (1, 2));
        assert_eq!(single(&c, 1), (1, 2));
        assert_eq!(single(&c, 2), (1, 1));
    }

    #[test]
    fn invalid_utf8_bodies_yield_no_token() {
        let bad: &[&[u8]] = &[
            &[0xff, 0xfe, b'a'],
            &[b'o', b'k', 0xc3],
            &[0xed, 0xa0, 0x80],
        ];
        let mut bodies = bad.to_vec();
        bodies.push(b"ok");
        let c = one_block(&bodies, &["ok"]);
        assert_eq!(c.rows, 4);
        assert_eq!(c.distinct_terms, 1);
        assert_eq!(single(&c, 0), (1, 1));
    }

    #[test]
    fn row_sets_switch_to_a_bitset_past_512_rows() {
        let bodies: Vec<&[u8]> = (0..1_000)
            .map(|i| if i < 513 { &b"many"[..] } else { &b"few"[..] })
            .collect();
        let c = one_block(&bodies, &[]);
        // many: 513 rows, a bitset of 1000 rows (125 bytes); few: 487 rows as
        // 13-bit offsets, ceil(487 * 13 / 8) = 792 bytes.
        assert_eq!(
            c.row_set(RowSetClass::Df1),
            RowSetFigures {
                bytes: 125 + 792,
                pairs: 2
            }
        );
    }

    #[test]
    fn a_block_past_8192_rows_is_refused() {
        let mut b = CensusBuilder::new(indexing(&[]));
        let o = b.begin_object("k", b"o").unwrap();
        let err = b
            .add_block(o, (0, 0), (0..=MAX_BLOCK_ROWS).map(|_| Some(&b"a"[..])))
            .unwrap_err();
        assert!(err.contains("more than 8192 rows"), "{err}");
    }

    #[test]
    fn block_postings_pack_gaps_below_the_bitset_bound() {
        let mut b = CensusBuilder::new(indexing(&["rare"]));
        let o = b.begin_object("k", b"o").unwrap();
        for i in 0..40u32 {
            let body: &[u8] = if i == 3 || i == 10 {
                b"rare common"
            } else {
                b"common"
            };
            b.add_block(o, (0, 0), [Some(body)]).unwrap();
        }
        let c = b.finish().unwrap();
        let enc = c.encoded.clone().unwrap();
        // common: 40 of 40 blocks, a 5-byte bitset; rare: 2 of 40, under
        // 1/16, so the run (3, 10 - 3 - 1 = 6) at width 3: 1 + 1 bytes.
        assert_eq!(c.layers.block_postings, 5 + 2);
        assert_eq!(lookup(&enc, 40, b"rare"), Some((vec![3, 10], vec![1, 1])));
        assert_eq!(single(&c, 0), (2, 2));
    }

    const H0: OutputKey = OutputKey {
        shard: 0,
        ingest_hour_bucket: 0,
    };
    const H1: OutputKey = OutputKey {
        shard: 0,
        ingest_hour_bucket: 1,
    };
    const S1: OutputKey = OutputKey {
        shard: 1,
        ingest_hour_bucket: 0,
    };

    /// Two hours of shard 0, one object each, sharing the term `shared`.
    fn two_hours() -> (Vec<u8>, Vec<u8>) {
        (
            rlog_object(&["alpha shared", "beta", "alpha"], 1_000, 1).unwrap(),
            rlog_object(&["shared gamma"], 9_000, 2).unwrap(),
        )
    }

    #[test]
    fn a_term_in_two_outputs_is_in_both_dictionaries() {
        let (x, y) = two_hours();
        let grouped = census_outputs(
            &[(H0, "x", &x[..]), (H1, "y", &y[..])],
            indexing(&["shared"]),
        )
        .unwrap();
        let alone_x = census(&[("x", &x[..])], indexing(&["shared"])).unwrap();
        let alone_y = census(&[("y", &y[..])], indexing(&["shared"])).unwrap();
        let tenant_wide = census(&[("x", &x[..]), ("y", &y[..])], indexing(&["shared"])).unwrap();

        assert_eq!(grouped.unit, CensusUnit::CompactionOutput);
        // alpha, beta, shared; gamma, shared: `shared` counted in each output.
        assert_eq!((alone_x.distinct_terms, alone_y.distinct_terms), (3, 2));
        assert_eq!(grouped.distinct_terms, 5);
        assert_eq!(tenant_wide.distinct_terms, 4);
        // Each output's dictionary is encoded on its own and the tenant's is
        // their sum, not the one dictionary holding `shared` once.
        // The zstd-encoded dictionaries as zstd level 3 encodes them.
        assert_eq!(alone_x.layers.dictionary, 59);
        assert_eq!(alone_y.layers.dictionary, 50);
        assert_eq!(grouped.layers.dictionary, 109);
        assert_eq!(tenant_wide.layers.dictionary, 69);
        // Metadata carries the tokenizer id and layer lengths once per output:
        // 29 + 33 per object, twice, where one index pays 29 + 2 * 33.
        assert_eq!(grouped.layers.metadata, 2 * (29 + 33));
        assert_eq!(tenant_wide.layers.metadata, 29 + 2 * 33);
        assert_eq!(
            grouped.layers.base(),
            alone_x.layers.base() + alone_y.layers.base()
        );
        assert_eq!((grouped.rows, grouped.blocks), (4, 2));
        // The query sums over outputs: one block and row in each.
        assert_eq!(single(&grouped, 0), (2, 2));
        let keys: Vec<Option<OutputKey>> = grouped.units.iter().map(|u| u.output).collect();
        assert_eq!(keys, [Some(H0), Some(H1)]);
        assert_eq!(grouped.encoded, None);
    }

    #[test]
    fn peak_is_the_largest_outputs_not_the_sum() {
        let (x, y) = two_hours();
        let bodies: Vec<String> = (0..30).map(|i| format!("big{i} tail{}", i % 7)).collect();
        let refs: Vec<&str> = bodies.iter().map(String::as_str).collect();
        let big = rlog_object(&refs, 20_000, 3).unwrap();
        let grouped = census_outputs(
            &[(H0, "x", &x[..]), (S1, "big", &big[..]), (H1, "y", &y[..])],
            indexing(&[]),
        )
        .unwrap();
        let peaks: Vec<u64> = [&x, &big, &y]
            .iter()
            .map(|o| {
                census(&[("o", &o[..])], indexing(&[]))
                    .unwrap()
                    .peak_tracked_bytes
            })
            .collect();
        let largest = *peaks.iter().max().unwrap();
        assert_eq!(largest, peaks[1], "the 30-row output is the largest");
        assert_eq!(grouped.peak_tracked_bytes, largest);
        assert_eq!(grouped.peak_tracked_bytes_sum(), peaks.iter().sum::<u64>());
        assert!(grouped.peak_tracked_bytes < grouped.peak_tracked_bytes_sum());
        let l = grouped.largest_unit().unwrap();
        assert_eq!((l.output, l.objects, l.rows), (Some(S1), 1, 30));
        assert_eq!(grouped.units.len(), 3);
    }

    /// #5116: each group's peak is its own builder's, reset per group, so a
    /// small group built after a large one reports its own smaller peak.
    #[test]
    fn a_group_reports_its_own_peak_not_the_peak_before_it() {
        let (_, y) = two_hours();
        let bodies: Vec<String> = (0..30).map(|i| format!("big{i} tail{}", i % 7)).collect();
        let refs: Vec<&str> = bodies.iter().map(String::as_str).collect();
        let big = rlog_object(&refs, 20_000, 3).unwrap();
        let grouped =
            census_outputs(&[(H0, "big", &big[..]), (H1, "y", &y[..])], indexing(&[])).unwrap();
        let alone = |o: &[u8]| {
            census(&[("o", o)], indexing(&[]))
                .unwrap()
                .peak_tracked_bytes
        };
        let peaks: Vec<(Option<OutputKey>, u64)> = grouped
            .units
            .iter()
            .map(|u| (u.output, u.peak_tracked_bytes))
            .collect();
        assert_eq!(peaks, [(Some(H0), alone(&big)), (Some(H1), alone(&y))]);
        assert!(peaks[1].1 < peaks[0].1, "{peaks:?}");
        assert_eq!(grouped.peak_tracked_bytes, peaks[0].1);
        assert_eq!(grouped.largest_unit().unwrap().output, Some(H0));
    }

    /// One unit of 300 blocks, one row each plus a second `disk` row in block
    /// 0. Block `b`'s body page is at `b * 1000`, `100 + b` bytes long.
    ///
    /// | term | blocks | frequency | postings | token class | length |
    /// |---|---|---|---|---|---|
    /// | a1 | 0 | df_1 | packed | digit | 1-4 |
    /// | authenticationfailure | 299 | df_1 | packed | letters | 17+ |
    /// | café | 5, 9 | df_2_16 | packed | non_ascii | 5-8 |
    /// | connection | 0, 15, .., 270 (19) | df_above_1_16 | bitset | letters | 9-16 |
    /// | disk | all 300 | df_above_1_16 | bitset | letters | 1-4 |
    /// | timeout | 0, 10, .., 160 (17) | df_17_to_1_16 | packed | letters | 5-8 |
    fn class_fixture(cfg: CensusConfig) -> Census {
        let mut b = CensusBuilder::new(cfg);
        let o = b.begin_object("k", b"object").unwrap();
        for blk in 0..300u64 {
            let mut toks = vec!["disk"];
            if blk == 0 {
                toks.push("a1");
            }
            if blk == 5 || blk == 9 {
                toks.push("café");
            }
            if blk % 10 == 0 && blk <= 160 {
                toks.push("timeout");
            }
            if blk % 15 == 0 && blk <= 270 {
                toks.push("connection");
            }
            if blk == 299 {
                toks.push("authenticationfailure");
            }
            let row = toks.join(" ");
            let mut rows = vec![row.as_bytes()];
            if blk == 0 {
                rows.push(b"disk");
            }
            b.add_block(o, (blk * 1000, 100 + blk), rows.into_iter().map(Some))
                .unwrap();
        }
        b.finish().unwrap()
    }

    fn split(terms: u64, pairs: u64, postings: u64, counts: u64, dict: u64) -> SplitFigures {
        SplitFigures {
            terms,
            pairs,
            postings_bytes: postings,
            counts_bytes: counts,
            dictionary_bytes: dict,
        }
    }

    /// Every family's terms, pairs, postings and counts sum to the base.
    fn assert_splits_sum(c: &Census) {
        c.splits
            .check_sums(c.distinct_terms, c.distinct_term_blocks, &c.layers)
            .unwrap();
        for (family, splits) in c.splits.families() {
            let sum = |f: fn(&SplitFigures) -> u64| splits.iter().map(|(_, s)| f(s)).sum::<u64>();
            assert_eq!(sum(|s| s.terms), c.distinct_terms, "{family}");
            assert_eq!(sum(|s| s.pairs), c.distinct_term_blocks, "{family}");
            assert_eq!(
                sum(|s| s.postings_bytes),
                c.layers.block_postings,
                "{family}"
            );
            assert_eq!(sum(|s| s.counts_bytes), c.layers.counts, "{family}");
        }
    }

    #[test]
    fn splits_by_frequency_and_token_class_on_the_class_fixture() {
        let c = class_fixture(indexing(&["Timeout", "connection"]));
        assert_eq!(
            (c.blocks, c.distinct_terms, c.distinct_term_blocks),
            (300, 6, 340)
        );
        // Postings: a1 1 (width byte, value 0 at width 0), authenticationfailure
        // 3 (299 at width 9), café 2 (5, 3 at width 3), connection 38 and disk
        // 38 (300-block bitsets), timeout 10 (0 then sixteen 9s at width 4).
        assert_eq!(c.layers.block_postings, 1 + 3 + 2 + 38 + 38 + 10);
        // Counts: one width byte per run of 128; disk's first run holds the
        // 1 of block 0 at width 1 (1 + 16 bytes), then two zero runs.
        assert_eq!(c.layers.counts, 1 + 1 + 1 + 1 + 19 + 1);
        assert_splits_sum(&c);
        let s = &c.splits;
        // The dictionary bytes are each split's own front-coded, zstd level 3
        // dictionary, as zstd encodes it; they do not sum to the base's.
        assert_eq!(
            s.frequency,
            [
                split(2, 2, 1 + 3, 2, 58),
                split(1, 2, 2, 1, 39),
                split(1, 17, 10, 1, 43),
                split(2, 319, 76, 20, 59),
            ]
        );
        // 300 blocks are past 272: here the postings form follows the class.
        assert_eq!(
            s.postings_form,
            [split(2, 319, 76, 20, 59), split(4, 21, 16, 4, 80)]
        );
        assert_eq!(
            s.token_class,
            [
                split(1, 1, 1, 1, 33),
                split(4, 337, 89, 22, 108),
                split(1, 2, 2, 1, 39),
            ]
        );
        assert_eq!(
            s.token_length,
            [
                split(2, 301, 39, 20, 43),
                split(2, 19, 12, 2, 51),
                split(1, 19, 38, 1, 49),
                split(1, 1, 3, 1, 71),
            ]
        );

        // The scan floor: timeout's 17 blocks, each 100 + b bytes of body.
        let timeout_floor: u64 = (0..=160).step_by(10).map(|b| 100 + b).sum();
        assert_eq!(timeout_floor, 3060);
        let connection_floor: u64 = (0..=270).step_by(15).map(|b| 100 + b).sum();
        assert_eq!(connection_floor, 4465);
        let floors: Vec<(u64, u64, Vec<TermInUnit>)> = c
            .queries
            .iter()
            .map(|q| match q {
                QueryAnswer::Single {
                    blocks,
                    scan_floor_bytes,
                    units,
                    ..
                } => (*blocks, *scan_floor_bytes, units.clone()),
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(
            floors,
            [
                (
                    17,
                    3060,
                    vec![TermInUnit {
                        output: None,
                        blocks: 17,
                        scan_floor_bytes: 3060,
                        class: RowSetClass::Df17To1_16,
                    }]
                ),
                (
                    19,
                    4465,
                    vec![TermInUnit {
                        output: None,
                        blocks: 19,
                        scan_floor_bytes: 4465,
                        class: RowSetClass::DfAbove1_16,
                    }]
                ),
            ]
        );
    }

    /// In 200 blocks a term in 13 or more blocks takes a bitset (13 * 16 >
    /// 200), so a term in 13 to 16 blocks is df_2_16 by class and a bitset by
    /// postings form: `rare`, in 14.
    #[test]
    fn under_272_blocks_the_postings_form_and_the_class_differ() {
        let mut b = CensusBuilder::new(indexing(&[]));
        let o = b.begin_object("k", b"o").unwrap();
        for blk in 0..200u64 {
            let mut toks = vec!["all"];
            if blk % 15 == 0 {
                toks.push("rare");
            }
            if blk == 3 || blk == 7 {
                toks.push("few");
            }
            let row = toks.join(" ");
            b.add_block(o, (0, 0), [Some(row.as_bytes())]).unwrap();
        }
        let c = b.finish().unwrap();
        assert_splits_sum(&c);
        // all: a 25-byte bitset, counts in runs of 128 and 72 at width 0.
        // rare (0, 15, .., 195; 14 blocks): a 25-byte bitset, one count run.
        // few: 3 then 7 - 3 - 1 = 3 at width 2, 1 + 1 bytes.
        assert_eq!(c.layers.block_postings, 25 + 25 + 2);
        let s = &c.splits;
        assert_eq!(s.frequency[RowSetClass::Df2To16.index()].terms, 2);
        assert_eq!(
            s.frequency
                .map(|f| (f.terms, f.pairs, f.postings_bytes, f.counts_bytes)),
            [(0, 0, 0, 0), (2, 16, 27, 2), (0, 0, 0, 0), (1, 200, 25, 2)]
        );
        assert_eq!(
            s.postings_form
                .map(|f| (f.terms, f.pairs, f.postings_bytes, f.counts_bytes)),
            [(2, 214, 50, 3), (1, 2, 2, 1)]
        );
    }

    #[test]
    fn splits_leave_the_base_layers_and_the_peak_byte_identical() {
        let with = class_fixture(indexing(&["disk"]));
        let without = class_fixture(CensusConfig {
            splits: false,
            ..indexing(&["disk"])
        });
        assert_eq!(without.splits, Splits::default());
        assert_ne!(with.splits, Splits::default());
        assert_eq!(with.layers, without.layers);
        assert_eq!(with.encoded, without.encoded);
        assert_eq!(with.queries, without.queries);
        assert_eq!(with.peak_tracked_bytes, without.peak_tracked_bytes);
        assert_eq!(with.row_sets, without.row_sets);

        // A split that holds every term encodes the base dictionary itself.
        let f = fixture_census();
        assert_splits_sum(&f);
        assert_eq!(
            f.splits.postings_form[0],
            split(6, 13, 6, 7, DICTIONARY_BYTES)
        );
        assert_eq!(f.splits.token_class[1].dictionary_bytes, DICTIONARY_BYTES);
        // A split with no term writes no dictionary.
        assert_eq!(f.splits.postings_form[1], SplitFigures::default());
    }

    #[test]
    fn a_split_family_that_misses_the_base_is_refused() {
        let c = class_fixture(indexing(&[]));
        let mut off = c.splits;
        off.token_length[0].postings_bytes += 1;
        let err = off
            .check_sums(c.distinct_terms, c.distinct_term_blocks, &c.layers)
            .unwrap_err();
        assert!(err.starts_with("token_length splits sum"), "{err}");
    }

    #[test]
    fn token_class_and_length_are_functions_of_the_bytes() {
        let cases: &[(&str, TokenClass, TokenLength)] = &[
            ("a", TokenClass::Letters, TokenLength::Len1To4),
            ("disk", TokenClass::Letters, TokenLength::Len1To4),
            ("error", TokenClass::Letters, TokenLength::Len5To8),
            ("404", TokenClass::Digit, TokenLength::Len1To4),
            ("err42abc", TokenClass::Digit, TokenLength::Len5To8),
            ("é1", TokenClass::Digit, TokenLength::Len1To4),
            ("café", TokenClass::NonAscii, TokenLength::Len5To8),
            ("١٢٣", TokenClass::NonAscii, TokenLength::Len5To8),
            ("connection", TokenClass::Letters, TokenLength::Len9To16),
            (
                "abcdefghijklmnop",
                TokenClass::Letters,
                TokenLength::Len9To16,
            ),
            (
                "abcdefghijklmnopq",
                TokenClass::Letters,
                TokenLength::Len17Plus,
            ),
        ];
        for (tok, class, len) in cases {
            assert_eq!(TokenClass::of(tok.as_bytes()), *class, "{tok}");
            assert_eq!(TokenLength::of(tok.as_bytes()), *len, "{tok}");
        }
    }

    #[test]
    fn snapshot_order_across_outputs_does_not_change_a_byte() {
        let (x, y) = two_hours();
        let x2 = rlog_object(&["alpha delta"], 5_000, 4).unwrap();
        let z = rlog_object(&["shared zeta"], 7_000, 5).unwrap();
        // x before x2 inside shard 0 hour 0 in every order: the order inside
        // an output is the snapshot's and is kept.
        let orders: [[(OutputKey, &str, &[u8]); 4]; 3] = [
            [(H0, "x", &x), (H0, "x2", &x2), (H1, "y", &y), (S1, "z", &z)],
            [(S1, "z", &z), (H1, "y", &y), (H0, "x", &x), (H0, "x2", &x2)],
            [(H1, "y", &y), (H0, "x", &x), (S1, "z", &z), (H0, "x2", &x2)],
        ];
        let first = census_outputs(&orders[0], indexing(&["shared"])).unwrap();
        for order in &orders[1..] {
            assert_eq!(census_outputs(order, indexing(&["shared"])).unwrap(), first);
        }
        let keys: Vec<Option<OutputKey>> = first.units.iter().map(|u| u.output).collect();
        // Shard first, then hour: shard 1 hour 0 sorts after shard 0 hour 1.
        assert_eq!(keys, [Some(H0), Some(H1), Some(S1)]);
        let objects: Vec<&str> = first.objects.iter().map(|o| o.key.as_str()).collect();
        assert_eq!(objects, ["x", "x2", "y", "z"]);
    }

    #[test]
    fn decide_applies_each_bound() {
        assert_eq!(decide(0.08, 2.5), Decision::Go);
        assert_eq!(decide(0.0801, 2.5), Decision::Experimental);
        assert_eq!(decide(0.08, 2.51), Decision::Experimental);
        assert_eq!(decide(0.12, 4.0), Decision::Experimental);
        assert_eq!(decide(0.1201, 1.0), Decision::Stop);
        assert_eq!(decide(0.01, 4.01), Decision::Stop);
    }

    /// A gate over `figures` of the fixture census with these per-pass CPU
    /// seconds (decode, decode and tokenize, index), over a share of 0.01.
    fn gate_on(decode: f64, tokenize: f64, index: f64) -> Result<Option<Decision>, String> {
        let c = fixture_census();
        let live = c.layers.base() * 100;
        let f = figures(&c, live, &[decode], &[tokenize], &[index], None, &bounded());
        gate(&f).map(|g| g.map(|(d, _, _)| d))
    }

    #[test]
    fn gate_refuses_a_negative_or_non_finite_gated_figure() {
        // index - tokenize = -1 s over 8 rows: noise, not a cost of zero.
        let err = gate_on(1.0, 3.0, 2.0).unwrap_err();
        assert!(err.contains("build_cpu_us_per_row is -125000"), "{err}");
        // incl_tokenize negative while the gated figure is 125000 us/row.
        assert_eq!(gate_on(3.0, 1.0, 2.0), Ok(Some(Decision::Stop)));
        assert!(gate_on(1.0, f64::NAN, 2.0).is_err());
        assert!(gate_on(1.0, 1.0, f64::INFINITY).is_err());
        // Zero is a figure, not a refusal: 0.01 share and 0 us/row go.
        assert_eq!(gate_on(1.0, 2.0, 2.0), Ok(Some(Decision::Go)));
        // The gate reads build_cpu_us_per_row, not the figure with the
        // tokenizer in it: 2.0 us/row incl. tokenize would be EXPERIMENTAL
        // at 3.0, and is GO when the tokenizer's 0.6e-6 s/row is taken out.
        let c = fixture_census();
        let rows = c.rows as f64;
        assert_eq!(
            gate_on(0.0, 0.6e-6 * rows, 3.0e-6 * rows),
            Ok(Some(Decision::Go))
        );
    }

    /// A gate over the fixture census's figures with these per-pass CPU
    /// seconds (decode, decode and tokenize, index), over live bytes of
    /// `live_per_base` times the base index bytes.
    fn gate_at(
        live_per_base: u64,
        decode: f64,
        tokenize: f64,
        index: f64,
    ) -> Result<Option<Decision>, String> {
        let c = fixture_census();
        let f = figures(
            &c,
            c.layers.base() * live_per_base,
            &[decode],
            &[tokenize],
            &[index],
            None,
            &bounded(),
        );
        gate(&f).map(|g| g.map(|(d, _, _)| d))
    }

    #[test]
    fn a_share_past_the_stop_bound_stops_whatever_the_cpu_figures() {
        // Share 0.2: both CPU figures negative, then non-finite.
        assert_eq!(gate_at(5, 3.0, 3.0, 1.0), Ok(Some(Decision::Stop)));
        assert_eq!(gate_at(5, 1.0, f64::NAN, 1.0), Ok(Some(Decision::Stop)));
    }

    #[test]
    fn a_negative_gated_figure_at_a_go_share_refuses() {
        // Share 0.0125 (<= 0.08); index - tokenize = -1 s over 8 rows.
        let err = gate_at(80, 1.0, 3.0, 2.0).unwrap_err();
        assert!(err.starts_with("build_cpu_us_per_row is -125000"), "{err}");
    }

    #[test]
    fn a_negative_diagnostic_figure_never_refuses() {
        // Share 0.0125; index - decode = -1 s (diagnostic, noisy) while
        // index - tokenize = 0.5 s over 8 rows = 62500 us/row: STOP on the
        // gated figure, not a refusal.
        assert_eq!(gate_at(80, 3.0, 1.5, 2.0), Ok(Some(Decision::Stop)));
        // And GO when the gated figure is inside the go bound.
        let rows = fixture_census().rows as f64;
        assert_eq!(gate_at(80, 1.0, 0.0, 1.0e-6 * rows), Ok(Some(Decision::Go)));
    }

    #[test]
    fn tokenize_baseline_walks_tokens_and_builds_nothing() {
        let objs = fixture_objects().unwrap();
        let input: Vec<(&str, &[u8])> = vec![("a", &objs[0]), ("b", &objs[1])];
        let cfg = CensusConfig {
            tokenize: true,
            ..CensusConfig::default()
        };
        let c = census(&input, cfg).unwrap();
        assert_eq!((c.rows, c.blocks), (8, 3));
        assert_eq!((c.distinct_terms, c.distinct_term_blocks), (0, 0));
        assert_eq!(c.layers.base(), 0);
    }

    #[test]
    fn figures_are_complete_exactly_once() {
        let c = fixture_census();
        // Medians: decode 2.0, decode and tokenize 2.5, index 3.0, index
        // with row sets 3.5, over 8 rows.
        let f = figures(
            &c,
            10_000,
            &[1.0, 2.0, 3.0],
            &[2.5, 2.0, 3.0],
            &[2.0, 3.0, 4.0],
            Some(&[3.5, 3.0, 4.0]),
            &bounded(),
        );
        let tokens = query_tokens(&c);
        assert_eq!(tokens, ["disk", "error", "istanbul", "absent"]);
        assert!(complete(&f, true, &tokens));
        assert!(!complete(&f, false, &tokens));
        assert!(!complete(&f, true, &tokens[..3]));
        let names: Vec<&str> = f.iter().map(|x| x.name.as_str()).collect();
        let term_names = count_index::term_figure_names(&tokens);
        assert_eq!(names[..FIGURES.len()], *FIGURES);
        assert_eq!(names[FIGURES.len()..], term_names);
        assert_eq!(term_names.len(), 4 * count_index::CI_TERM_FIGURES.len());
        assert_eq!(
            FIGURES[FIGURES.len() - count_index::CI_FIGURES.len()..],
            count_index::CI_FIGURES
        );
        // The bounded pass's 6 s over two passes of the tokenize median
        // 2.5 s, per row.
        assert_eq!(figure(&f, "ci_bounded_cpu_s_median"), Some(6.0));
        assert_eq!(figure(&f, "ci_bounded_cpu_us_per_row"), Some(1e6 / 8.0));
        assert_eq!(figure(&f, "tokenize_cpu_s_median"), Some(2.5));
        assert_eq!(
            figure(&f, "build_cpu_us_per_row_incl_tokenize"),
            Some(1e6 / 8.0)
        );
        assert_eq!(figure(&f, "build_cpu_us_per_row"), Some(0.5e6 / 8.0));
        assert_eq!(figure(&f, "row_set_cpu_s_median"), Some(3.5));
        assert_eq!(figure(&f, "row_set_cpu_us_per_row"), Some(0.5e6 / 8.0));
        assert!(f.iter().all(|x| !x.noisy));
        let mut twice = f.clone();
        twice.push(f[0].clone());
        assert!(!complete(&twice, true, &tokens));
        let mut short = f.clone();
        short.pop();
        assert!(!complete(&short, true, &tokens));
        // A process high-water that could not be read is missing, and the
        // run incomplete.
        let no_hwm = figures(
            &c,
            10_000,
            &[1.0],
            &[1.0],
            &[1.0],
            Some(&[1.0]),
            &count_index::BoundedRun {
                process_hwm_bytes: None,
                ..bounded()
            },
        );
        assert_eq!(figure(&no_hwm, "ci_bounded_process_hwm_bytes"), None);
        assert!(!complete(&no_hwm, true, &tokens));

        // Without row sets their figures are left out, not reported missing.
        let f = figures(&c, 10_000, &[1.0], &[1.0], &[1.0], None, &bounded());
        assert!(complete(&f, false, &tokens));
        assert!(!complete(&f, true, &tokens));
        let names: Vec<&str> = f.iter().map(|x| x.name.as_str()).collect();
        assert_eq!(names[..names.len() - term_names.len()], figure_names(false));
        assert_eq!(
            names.len(),
            FIGURES.len() - ROW_SET_FIGURES.len() + term_names.len()
        );
    }

    #[test]
    fn negative_or_non_finite_cpu_per_row_figures_are_marked_noisy() {
        let c = fixture_census();
        // index - decode = -1 s, index - tokenize = NaN, row sets - index =
        // -0.5 s, over 8 rows.
        // The bounded pass's 6 s over the NaN tokenize median is NaN too.
        let f = figures(
            &c,
            10_000,
            &[3.0],
            &[f64::NAN],
            &[2.0],
            Some(&[1.5]),
            &bounded(),
        );
        let noisy: Vec<&str> = f
            .iter()
            .filter(|x| x.noisy)
            .map(|x| x.name.as_str())
            .collect();
        assert_eq!(
            noisy,
            [
                "row_set_cpu_us_per_row",
                "build_cpu_us_per_row_incl_tokenize",
                "build_cpu_us_per_row",
                "ci_bounded_cpu_us_per_row",
            ]
        );
        let lines: Vec<String> = f.iter().filter(|x| x.noisy).map(figure_line).collect();
        assert_eq!(
            lines,
            [
                "figure row_set_cpu_us_per_row -62500 noisy",
                "figure build_cpu_us_per_row_incl_tokenize -125000 noisy",
                "figure build_cpu_us_per_row NaN noisy",
                "figure ci_bounded_cpu_us_per_row NaN noisy",
            ]
        );
        let at = |name: &str| f.iter().position(|x| x.name == name).unwrap();
        let json = serde_json::to_value(&f[at("build_cpu_us_per_row_incl_tokenize")]).unwrap();
        assert_eq!(json["noisy"], serde_json::Value::Bool(true));
        assert_eq!(json["value"].as_f64(), Some(-125000.0));
        let json = serde_json::to_value(&f[at("build_cpu_us_per_row")]).unwrap();
        assert_eq!(json["noisy"], serde_json::Value::Bool(true));
        assert!(json["value"].is_null(), "{json}");
        // Zero is a cost, not noise.
        let f = figures(
            &c,
            10_000,
            &[1.0],
            &[1.0],
            &[1.0],
            Some(&[1.0]),
            &count_index::BoundedRun {
                cpu_s: vec![2.0],
                ..bounded()
            },
        );
        assert!(f.iter().all(|x| !x.noisy));
        assert_eq!(figure(&f, "ci_bounded_cpu_us_per_row"), Some(0.0));
    }

    #[test]
    fn row_sets_off_builds_the_same_base_layers_and_no_row_set() {
        let objs = fixture_objects().unwrap();
        let input: Vec<(&str, &[u8])> = vec![("a", &objs[0]), ("b", &objs[1])];
        let with = census(&input, indexing(&["disk"])).unwrap();
        let without = census(
            &input,
            CensusConfig {
                row_sets: false,
                ..indexing(&["disk"])
            },
        )
        .unwrap();
        assert_eq!(without.layers, with.layers);
        assert_eq!(without.encoded, with.encoded);
        assert_eq!(without.queries, with.queries);
        assert_eq!(without.row_sets, [RowSetFigures::default(); 4]);
        assert_ne!(with.row_sets, [RowSetFigures::default(); 4]);
    }

    /// The blocks and counts of `term`, read from the encoded layers alone.
    fn lookup(enc: &EncodedLayers, blocks: u64, term: &[u8]) -> Option<(Vec<u64>, Vec<u64>)> {
        let sparse = zstd::decode_all(&enc.dictionary_index[..]).unwrap();
        let mut pos = 0;
        let n = get_uvarint(&sparse, &mut pos).unwrap();
        let mut firsts = Vec::new();
        for _ in 0..n {
            let len = get_uvarint(&sparse, &mut pos).unwrap() as usize;
            let first = sparse[pos..pos + len].to_vec();
            pos += len;
            let off = get_uvarint(&sparse, &mut pos).unwrap() as usize;
            firsts.push((first, off));
        }
        assert_eq!(pos, sparse.len());
        let at = firsts.partition_point(|(f, _)| f.as_slice() <= term);
        let (_, off) = firsts.get(at.checked_sub(1)?)?;
        let mut p = *off;
        let zlen = get_uvarint(&enc.dictionary_blocks, &mut p).unwrap() as usize;
        let raw = zstd::decode_all(&enc.dictionary_blocks[p..p + zlen]).unwrap();
        let mut q = 0;
        let mut post_at = get_uvarint(&raw, &mut q).unwrap() as usize;
        let mut count_at = get_uvarint(&raw, &mut q).unwrap() as usize;
        let mut cur: Vec<u8> = Vec::new();
        while q < raw.len() {
            let shared = get_uvarint(&raw, &mut q).unwrap() as usize;
            let suffix = get_uvarint(&raw, &mut q).unwrap() as usize;
            cur.truncate(shared);
            cur.extend_from_slice(&raw[q..q + suffix]);
            q += suffix;
            let df = get_uvarint(&raw, &mut q).unwrap();
            let plen = get_uvarint(&raw, &mut q).unwrap() as usize;
            let clen = get_uvarint(&raw, &mut q).unwrap() as usize;
            if cur == term {
                let post = &enc.block_postings[post_at..post_at + plen];
                let list = if df * BITSET_DIVISOR > blocks {
                    (0..blocks)
                        .filter(|b| post[(b / 8) as usize] & (1 << (b % 8)) != 0)
                        .collect()
                } else {
                    let gaps = unpack_runs(post, df as usize);
                    let mut out = Vec::new();
                    for (i, g) in gaps.iter().enumerate() {
                        out.push(if i == 0 { *g } else { out[i - 1] + g + 1 });
                    }
                    out
                };
                let counts = unpack_runs(&enc.counts[count_at..count_at + clen], df as usize)
                    .into_iter()
                    .map(|c| c + 1)
                    .collect();
                return Some((list, counts));
            }
            post_at += plen;
            count_at += clen;
        }
        None
    }

    fn unpack_runs(buf: &[u8], n: usize) -> Vec<u64> {
        let mut out = Vec::new();
        let mut pos = 0;
        while out.len() < n {
            let run = (n - out.len()).min(PACK_RUN);
            let width = buf[pos] as usize;
            pos += 1;
            let base = pos * 8;
            for i in 0..run {
                let mut v = 0u64;
                for bit in 0..width {
                    let at = base + i * width + bit;
                    if buf[at / 8] & (1 << (at % 8)) != 0 {
                        v |= 1 << bit;
                    }
                }
                out.push(v);
            }
            pos += (run * width).div_ceil(8);
        }
        assert_eq!(pos, buf.len());
        out
    }
}
