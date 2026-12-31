//! Copy census for an RLOG compaction bucket (issue #4902).
//!
//! The census answers one question before any copy path exists: how many of a
//! bucket's input rows and stored bytes could reach the L1 output as whole
//! blocks, page bytes copied, rather than decoded and re-encoded. It writes
//! nothing and changes no compaction behaviour.
//!
//! # Definitions
//!
//! **Global key.** A row's global key is `(stream identity, ts)`, where the
//! stream identity is its 16-byte `LogStreamId` from STREAM_DIR. The census
//! maps every input's object-local `stream_ref` to a global stream ordinal: the
//! position of its identity in the sorted union of every input's STREAM_DIR. A
//! STREAM_DIR is sorted by identity and `stream_ref` is its entry ordinal, so
//! the mapping preserves order within one object. A block's key range is the
//! closed range from `(first stream, min ts of that stream's rows in the
//! block)` to `(last stream, max ts of that stream's rows in the block)`.
//!
//! **(a) Overlap.** A block fails (a) when a row of another input has a global
//! key inside the block's closed key range. A shared boundary key counts as
//! overlap. The census decides (a) from SKIP_IDX block bounds and STREAM_DIR
//! block spans where they settle it, and decodes only the `ts` and
//! `stream_ref` columns of the blocks they leave undecided (exact mode).
//!
//! **(b) Descriptor.** A block fails (b) when its input's sort descriptor or
//! clustering generation differs from the output's. The output takes them from
//! the first input, in the order given, carrying the highest clustering
//! generation, as the compactor's output clustering does.
//!
//! **(c) Column ids.** The output's dynamic column ids are assigned the way the
//! writer assigns them for the whole bucket: the distinct `(name, type)` pairs
//! of every input's FIELD_DIR, sorted by name bytes then type byte, reordered
//! by [`CensusParams::output_chunk_order`] (empty for the compactor), and the
//! first [`CensusParams::max_dynamic_columns`] get ids from
//! `FIRST_DYNAMIC_COL` upward. The body paths any input lists come before every
//! attribute, sorted by encoded path then type, as a merge writing RLOG 6 lays
//! them out. A block uses a column when PAGE_DIR holds a page
//! of it for the block or its SKIP_IDX entry carries a stat for it. A block
//! fails (c) in the conflict tier when a name it uses is carried with another
//! type anywhere in the bucket, since its merged-view values and stats then
//! change. It fails (c) in the renumber tier when a column it uses gets a
//! different output id: a copy would need its pages re-labelled and its bloom
//! rebuilt. So does every block of an input that does not list a body path the
//! output lists, whose values have to be read out of its bodies first. A path
//! listed under two types is two columns and no conflict. A block with columns in both tiers counts as a conflict.
//!
//! **(d) Column cap.** A block fails (d) when a `(name, type)` it uses falls
//! past the output's dynamic-column cap and so has no output column.
//!
//! **(e) Shared dictionary.** A block fails (e) when it shares a row-group
//! dictionary page, directly or through a chain of blocks sharing pages, with
//! another block that fails (a), (b), (c), (d) or (f).
//!
//! **(f) Minimum rows.** A block fails (f) when it holds fewer than
//! [`CensusParams::min_block_rows`] rows.
//!
//! A block that fails none of them is copyable. A failing block is attributed
//! to the first reason it fails, in the order a, b, c, d, e, f.
//!
//! # Bytes
//!
//! A block's stored bytes are its pages' stored lengths in PAGE_DIR. A
//! dictionary page is charged to the lowest block of its chunk that has a page
//! in that chunk. The per-reason byte figures therefore sum to the inputs'
//! BLOCKS section lengths when every page lies in a chunk, which the bench
//! checks against the sections it reads itself.
//!
//! # Store cost
//!
//! The census reports its own GET requests and response body bytes per phase:
//! `catalog` (footer probe and directory sections), `exact` (the `ts` and
//! `stream_ref` pages exact mode reads, one ranged GET per page) and `what_if`
//! (one whole-BLOCKS GET per input). Retries inside the store are not visible
//! here.
//!
//! # What-if tables
//!
//! With [`CensusParams::what_if`] set, the census decodes the `(stream, ts)`
//! columns of every block and adds three tables ([`WhatIf`]):
//!
//! - Per-stream chunks: an input lands in flush window `footer min_ts / W`
//!   (or its own window, "as written"); a chunk is one stream's rows in one
//!   window. A chunk is copyable when it holds at least the minimum rows and
//!   its closed ts range meets no other window's chunk of the same stream.
//! - Relaxed order: inputs whose footer ts ranges meet form one time slice,
//!   and L1 would order rows by `(slice, stream, ts)`. It reports the copyable
//!   share under that key, and for a one-stream read over the whole bucket the
//!   blocks and stored bytes touched, median and p99 (nearest rank) over
//!   streams, against today's stream-major output cut every
//!   [`CensusParams::output_block_records`] rows. Bytes of re-encoded blocks
//!   are predicted at the bucket's mean stored bytes per row; kept blocks
//!   count their own stored bytes.
//!
//! - Stream order: the rows a merge sees out of `(stream, ts)` order when it
//!   reads the inputs in the order given (the compactor's canonical order,
//!   `(writer_id, writer_epoch, writer_seq)`), each input's blocks and rows in
//!   stored order ([`StreamOrder`]). Every global stream keeps a running
//!   maximum ts. A row is out of order when its ts is strictly below its
//!   stream's maximum; an equal ts is in order, since the merge resolves a tie
//!   by input order. A row's displacement is its input's position less the
//!   position of the earliest input that carried a larger ts for its stream,
//!   which is how far back an ordered merge has to reach for that row. The
//!   table reports the out-of-order rows and their share of all rows, the
//!   streams with at least one, the most any one stream has, and the largest
//!   displacement. Its footer-level check reads only footer bounds: an input
//!   is flagged when its min ts is strictly below the largest max ts of the
//!   earlier inputs with rows. This is not rule (a)'s test, which counts a
//!   shared boundary key as overlap.
//!
//! The full decode also yields an all-rows overlap verdict for (a), and
//! [`CopyCensus::overlap_cross_check_mismatches`] counts the blocks where it
//! disagrees with the metadata-and-exact verdict.

use std::collections::{BTreeSet, HashMap, HashSet};

use bytes::Bytes;
use ravel_logseg::block::{ColumnPlan, PageCounters, read_block_pages};
use ravel_logseg::encoding::Enc;
use ravel_logseg::field_dir::{FieldDir, FieldEntry, FieldOrigin};
use ravel_logseg::footer::{self, SectionDesc, SortDescriptor, SuffixOutcome, kind};
use ravel_logseg::page::{DEFAULT_MAX_UNCOMP, read_page};
use ravel_logseg::page_dir::{PageDir, PageLoc};
use ravel_logseg::record::{COL_STREAM_REF, COL_TS, FIRST_DYNAMIC_COL};
use ravel_logseg::skip_index::{Level0Entry, SkipIndex};
use ravel_logseg::stream_dir::StreamDir;
use ravel_logseg::{LogStreamId, RlogConfig, decode_section};
use ravel_object_store::{GetRange, ObjectStoreBackend};

use crate::config::DEFAULT_RLOG_FOOTER_PROBE_BYTES;
use crate::error::{MaintainError, Result};

// Directory entry caps, matching the reader's own (`ravel_logseg::reader`).
const MAX_STREAMS: u64 = 1 << 24;
const MAX_FIELDS: u64 = 1 << 20;
const MAX_BLOCKS: u64 = 1 << 24;

/// Flush windows of the per-stream chunk table, in nanoseconds; `None` is each
/// input as written.
pub const WHAT_IF_WINDOWS_NS: [Option<i64>; 4] = [
    None,
    Some(2_000_000_000),
    Some(10_000_000_000),
    Some(60_000_000_000),
];

/// Minimum chunk rows of the per-stream chunk table.
pub const WHAT_IF_MIN_ROWS: [u64; 4] = [64, 256, 1024, 4096];

/// Census settings.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CensusParams {
    /// Rule (f): a block with fewer rows is not copyable.
    pub min_block_rows: u32,
    /// Decode every block's `(stream, ts)` columns and fill [`CopyCensus::what_if`].
    pub what_if: bool,
    /// Bytes of the footer probe, a suffix GET.
    pub footer_probe_bytes: u64,
    /// The output writer's dynamic-column cap.
    pub max_dynamic_columns: usize,
    /// The output writer's `chunk_order`.
    pub output_chunk_order: Vec<String>,
    /// The output writer's block size in rows, for the relaxed-order read cost.
    pub output_block_records: u32,
}

impl Default for CensusParams {
    fn default() -> Self {
        let cfg = RlogConfig::default();
        CensusParams {
            min_block_rows: 1024,
            what_if: false,
            footer_probe_bytes: DEFAULT_RLOG_FOOTER_PROBE_BYTES,
            max_dynamic_columns: cfg.max_dynamic_columns,
            output_chunk_order: cfg.chunk_order.iter().map(|s| (*s).to_string()).collect(),
            output_block_records: cfg.block_target_records as u32,
        }
    }
}

/// Why a block is not copyable, in attribution order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Reason {
    /// (a) a row of another input falls in the block's key range.
    Overlap,
    /// (b) sort descriptor or clustering generation differs from the output's.
    Descriptor,
    /// (c) a used column gets another output id, or the input lacks a body
    /// path column the output fills.
    ColumnRenumber,
    /// (c) a used name is carried with another type in the bucket.
    ColumnConflict,
    /// (d) a used `(name, type)` falls past the output's column cap.
    ColumnCap,
    /// (e) shares a dictionary page with a non-copyable block.
    SharedDict,
    /// (f) fewer rows than the minimum.
    MinRows,
}

impl Reason {
    /// Every reason, in attribution order.
    pub const ALL: [Reason; 7] = [
        Reason::Overlap,
        Reason::Descriptor,
        Reason::ColumnRenumber,
        Reason::ColumnConflict,
        Reason::ColumnCap,
        Reason::SharedDict,
        Reason::MinRows,
    ];

    /// Stable snake_case label for reports.
    pub fn label(self) -> &'static str {
        match self {
            Reason::Overlap => "overlap",
            Reason::Descriptor => "descriptor",
            Reason::ColumnRenumber => "column_renumber",
            Reason::ColumnConflict => "column_conflict",
            Reason::ColumnCap => "column_cap",
            Reason::SharedDict => "shared_dict",
            Reason::MinRows => "min_rows",
        }
    }
}

/// Blocks, rows and stored BLOCKS bytes of one class.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Tally {
    pub blocks: u64,
    pub rows: u64,
    pub bytes: u64,
}

impl Tally {
    fn add(&mut self, rows: u64, bytes: u64) {
        self.blocks += 1;
        self.rows += rows;
        self.bytes += bytes;
    }
}

/// GET requests issued and response body bytes received in one phase.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PhaseCost {
    pub requests: u64,
    pub bytes: u64,
}

/// One classification of every input block.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Classification {
    pub total: Tally,
    pub copyable: Tally,
    /// One entry per [`Reason::ALL`], in that order.
    pub reasons: Vec<(Reason, Tally)>,
}

impl Classification {
    /// Copyable rows over total rows; 0 for an empty bucket.
    pub fn copyable_row_share(&self) -> f64 {
        ratio(self.copyable.rows, self.total.rows)
    }

    /// Copyable stored bytes over total stored bytes; 0 for an empty bucket.
    pub fn copyable_byte_share(&self) -> f64 {
        ratio(self.copyable.bytes, self.total.bytes)
    }

    /// The tally of one reason.
    pub fn reason(&self, r: Reason) -> Tally {
        self.reasons
            .iter()
            .find(|(x, _)| *x == r)
            .map(|(_, t)| *t)
            .unwrap_or_default()
    }
}

/// The census result.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CopyCensus {
    pub inputs: u64,
    pub classification: Classification,
    /// Sum of the inputs' footer `record_count`.
    pub footer_records: u64,
    /// Sum of the inputs' BLOCKS section lengths, as their footers state them.
    pub blocks_section_bytes: u64,
    /// Blocks whose (a) verdict metadata settled.
    pub metadata_decided_blocks: u64,
    /// Blocks whose (a) verdict needed exact mode.
    pub exact_blocks: u64,
    /// Distinct blocks exact mode decoded (the undecided blocks and their
    /// undecided partners).
    pub exact_decoded_blocks: u64,
    /// Dynamic columns the output gets.
    pub output_dynamic_columns: u64,
    /// Distinct `(name, type)` pairs past the output's cap.
    pub output_overflow_columns: u64,
    /// Inputs whose own FIELD_DIR is at the cap: they may carry overflow
    /// names in `attrs_raw`, which the column rules do not see.
    pub inputs_at_column_cap: u64,
    pub catalog_cost: PhaseCost,
    pub exact_cost: PhaseCost,
    pub what_if_cost: PhaseCost,
    /// With `what_if`: blocks whose metadata-and-exact (a) verdict differs from
    /// the all-rows verdict.
    pub overlap_cross_check_mismatches: Option<u64>,
    pub what_if: Option<WhatIf>,
}

/// The what-if tables.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct WhatIf {
    /// One row per [`WHAT_IF_WINDOWS_NS`] entry.
    pub chunk_windows: Vec<ChunkWindow>,
    pub relaxed: RelaxedOrder,
    pub stream_order: StreamOrder,
}

/// The stream-order table: rows that arrive out of `(stream, ts)` order when
/// the inputs are read in the order given.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StreamOrder {
    pub rows: u64,
    /// Rows whose ts is strictly below their stream's running maximum.
    pub out_of_order_rows: u64,
    /// Global streams with at least one row.
    pub streams: u64,
    /// Streams with at least one out-of-order row.
    pub streams_out_of_order: u64,
    /// The largest number of out-of-order rows of one stream.
    pub max_stream_out_of_order_rows: u64,
    /// The largest number of inputs between an out-of-order row's input and
    /// the earliest input that carried a larger ts for its stream: how far
    /// back an ordered merge has to reach for that row.
    pub max_displacement_inputs: u64,
    /// Positions, in the order given, of the inputs whose footer min ts is
    /// strictly below the largest footer max ts of the earlier inputs.
    pub footer_out_of_order_inputs: Vec<u64>,
}

impl StreamOrder {
    /// Out-of-order rows over all rows; 0 for an empty bucket.
    pub fn out_of_order_row_share(&self) -> f64 {
        ratio(self.out_of_order_rows, self.rows)
    }
}

/// The per-stream chunk table row of one flush window.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ChunkWindow {
    /// `None`: each input as written.
    pub window_ns: Option<i64>,
    pub chunks: u64,
    /// `(min chunk rows, copyable rows)`, one per [`WHAT_IF_MIN_ROWS`].
    pub copyable_rows: Vec<(u64, u64)>,
    pub total_rows: u64,
}

impl ChunkWindow {
    /// Copyable row share at `min_rows`, if that column exists.
    pub fn share(&self, min_rows: u64) -> Option<f64> {
        self.copyable_rows
            .iter()
            .find(|(m, _)| *m == min_rows)
            .map(|(_, rows)| ratio(*rows, self.total_rows))
    }
}

/// The relaxed-order table.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RelaxedOrder {
    pub slices: u64,
    pub classification: Classification,
    pub streams: u64,
    pub today: ReadCost,
    pub relaxed: ReadCost,
}

/// Blocks and stored bytes a one-stream read over the bucket touches.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReadCost {
    pub blocks_median: u64,
    pub blocks_p99: u64,
    pub bytes_median: u64,
    pub bytes_p99: u64,
}

fn ratio(num: u64, den: u64) -> f64 {
    if den == 0 {
        0.0
    } else {
        num as f64 / den as f64
    }
}

/// One input's catalog.
struct Input {
    key: String,
    footer_min_ts: i64,
    footer_max_ts: i64,
    record_count: u64,
    sort_descriptor: Option<SortDescriptor>,
    clustering_generation: u64,
    blocks: SectionDesc,
    /// Global stream ordinal per local `stream_ref`, strictly ascending.
    gref: Vec<u32>,
    stream_ids: Vec<LogStreamId>,
    /// STREAM_DIR `(first_blk, last_blk)` per local `stream_ref`.
    stream_blocks: Vec<(u32, u32)>,
    /// FIELD_DIR's column count, body paths' included.
    dynamic_columns: usize,
    fields: Vec<FieldEntry>,
    l0: Vec<Level0Entry>,
    page_dir: PageDir,
}

impl Input {
    fn local_of(&self, g: u32) -> Option<usize> {
        self.gref.binary_search(&g).ok()
    }
}

/// One input block, as classified.
struct Blk {
    input: usize,
    idx: u32,
    rows: u32,
    min_ts: i64,
    max_ts: i64,
    ga: u32,
    gb: u32,
    /// Local refs of `ga` and `gb`.
    la: u32,
    lb: u32,
    bytes: u64,
    /// First failing rule of (b), (c), (d), if any.
    fixed: Option<Reason>,
    small: bool,
}

/// Runs the copy census over the `.rlog` objects at `inputs`, in the
/// compactor's input order.
pub async fn census(
    store: &dyn ObjectStoreBackend,
    inputs: &[String],
    params: &CensusParams,
) -> Result<CopyCensus> {
    let mut out = CopyCensus {
        inputs: inputs.len() as u64,
        ..CopyCensus::default()
    };
    let mut cats = Vec::with_capacity(inputs.len());
    for key in inputs {
        cats.push(load_input(store, key, params.footer_probe_bytes, &mut out.catalog_cost).await?);
    }
    assign_global_refs(&mut cats)?;
    for c in &cats {
        out.footer_records += c.record_count;
        out.blocks_section_bytes += c.blocks.len;
        if c.dynamic_columns >= params.max_dynamic_columns {
            out.inputs_at_column_cap += 1;
        }
    }

    let columns = OutputColumns::new(&cats, params);
    out.output_dynamic_columns = columns.id_of.len() as u64;
    out.output_overflow_columns = columns.overflow;
    let (out_desc, out_gen) = output_clustering(&cats);

    let mut blocks = Vec::new();
    let mut uf = UnionFind::default();
    let mut block_base = Vec::with_capacity(cats.len());
    for (i, c) in cats.iter().enumerate() {
        block_base.push(blocks.len());
        let layout = block_layout(c)?;
        let lacks_path = columns.body_paths_held(c) < columns.body_paths;
        for (b, l0) in c.l0.iter().enumerate() {
            let ga = *c.gref.get(l0.min_stream_ref as usize).ok_or_else(|| {
                MaintainError::Invariant(format!("{}: block min_stream_ref out of range", c.key))
            })?;
            let gb = *c.gref.get(l0.max_stream_ref as usize).ok_or_else(|| {
                MaintainError::Invariant(format!("{}: block max_stream_ref out of range", c.key))
            })?;
            let fixed = if c.sort_descriptor != out_desc || c.clustering_generation != out_gen {
                Some(Reason::Descriptor)
            } else {
                let cols = layout.cols.get(b).map_or(&[][..], Vec::as_slice);
                columns.verdict(c, cols, lacks_path)?
            };
            blocks.push(Blk {
                input: i,
                idx: b as u32,
                rows: l0.record_count,
                min_ts: l0.min_ts,
                max_ts: l0.max_ts,
                ga,
                gb,
                la: l0.min_stream_ref,
                lb: l0.max_stream_ref,
                bytes: layout.bytes.get(b).copied().unwrap_or(0),
                fixed,
                small: l0.record_count < params.min_block_rows,
            });
        }
        let base = block_base.last().copied().unwrap_or(0);
        for set in &layout.dict_sharing {
            for pair in set.windows(2) {
                if let [x, y] = pair {
                    uf.union(base + *x as usize, base + *y as usize);
                }
            }
        }
    }
    uf.grow(blocks.len());

    let overlap = metadata_overlap(store, &cats, &blocks, &block_base, &mut out).await?;
    out.classification = classify(&blocks, &overlap, &mut uf);

    if params.what_if {
        let rows = decode_all(store, &cats, &mut out.what_if_cost).await?;
        let brute = brute_overlap(&cats, &blocks, &rows, &vec![0; cats.len()]);
        out.overlap_cross_check_mismatches = Some(
            brute
                .iter()
                .zip(overlap.iter())
                .filter(|(a, b)| a != b)
                .count() as u64,
        );
        out.what_if = Some(what_if(&cats, &blocks, &rows, &mut uf, params));
    }
    Ok(out)
}

async fn get_counted(
    store: &dyn ObjectStoreBackend,
    key: &str,
    range: GetRange,
    cost: &mut PhaseCost,
) -> Result<(Bytes, u64)> {
    cost.requests += 1;
    let got = store.get(key, range).await?;
    cost.bytes += got.data.len() as u64;
    Ok((got.data, got.total_size))
}

async fn load_input(
    store: &dyn ObjectStoreBackend,
    key: &str,
    probe_bytes: u64,
    cost: &mut PhaseCost,
) -> Result<Input> {
    let (probe, total) =
        get_counted(store, key, GetRange::Suffix(probe_bytes.max(1)), cost).await?;
    let probe_start = total.saturating_sub(probe.len() as u64);
    let ftr = match footer::open_from_suffix(&probe, total)? {
        SuffixOutcome::Ready(f) => f,
        SuffixOutcome::NeedRange { offset, len } => {
            let end = offset.checked_add(len).ok_or_else(|| {
                MaintainError::Invariant(format!("{key}: footer range overflows"))
            })?;
            let (tail, _) = get_counted(store, key, GetRange::Range(offset, end), cost).await?;
            match footer::open_from_suffix(&tail, total)? {
                SuffixOutcome::Ready(f) => f,
                SuffixOutcome::NeedRange { .. } => {
                    return Err(MaintainError::Invariant(format!(
                        "{key}: rlog footer not covered by ranged fetch"
                    )));
                }
            }
        }
    };
    let section = |k: u32| {
        ftr.section(k).copied().ok_or_else(|| {
            MaintainError::Invariant(format!("{key}: input carries no section of kind {k}"))
        })
    };
    let blocks = section(kind::BLOCKS)?;
    let probe = Probe {
        start: probe_start,
        total,
        bytes: probe,
    };
    let streams = StreamDir::decode(
        &fetch_section(store, key, &probe, section(kind::STREAM_DIR)?, cost).await?,
        MAX_STREAMS,
    )?;
    let fields = FieldDir::decode_for(
        &ftr,
        &fetch_section(store, key, &probe, section(kind::FIELD_DIR)?, cost).await?,
        MAX_FIELDS,
    )?;
    let skip = SkipIndex::decode(
        &fetch_section(store, key, &probe, section(kind::SKIP_IDX)?, cost).await?,
        MAX_BLOCKS,
    )?;
    let page_dir =
        PageDir::decode(&fetch_section(store, key, &probe, section(kind::PAGE_DIR)?, cost).await?)?;
    page_dir.validate_extents(blocks.len)?;
    if skip.l0.len() as u64 != ftr.block_count {
        return Err(MaintainError::Invariant(format!(
            "{key}: SKIP_IDX holds {} blocks, footer {}",
            skip.l0.len(),
            ftr.block_count
        )));
    }
    Ok(Input {
        key: key.to_string(),
        footer_min_ts: ftr.min_ts_ns,
        footer_max_ts: ftr.max_ts_ns,
        record_count: ftr.record_count,
        sort_descriptor: ftr.sort_descriptor.clone(),
        clustering_generation: ftr.clustering_generation,
        blocks,
        gref: Vec::new(),
        stream_ids: streams.entries().iter().map(|e| e.stream_id).collect(),
        stream_blocks: streams
            .entries()
            .iter()
            .map(|e| (e.first_blk, e.last_blk))
            .collect(),
        dynamic_columns: fields.len(),
        fields: fields.all_entries().to_vec(),
        l0: skip.l0,
        page_dir,
    })
}

/// The footer probe: a suffix of the object starting at `start`.
struct Probe {
    start: u64,
    total: u64,
    bytes: Bytes,
}

/// A directory section's decoded bytes: sliced from the probe when it holds
/// them, one ranged GET otherwise.
async fn fetch_section(
    store: &dyn ObjectStoreBackend,
    key: &str,
    probe: &Probe,
    desc: SectionDesc,
    cost: &mut PhaseCost,
) -> Result<Vec<u8>> {
    let end = desc
        .offset
        .checked_add(desc.len)
        .ok_or_else(|| MaintainError::Invariant(format!("{key}: section extent overflows")))?;
    let stored = if desc.offset >= probe.start && end <= probe.total {
        let from = (desc.offset - probe.start) as usize;
        let to = (end - probe.start) as usize;
        probe.bytes.slice(from..to)
    } else if desc.len == 0 {
        Bytes::new()
    } else {
        get_counted(store, key, GetRange::Range(desc.offset, end), cost)
            .await?
            .0
    };
    Ok(decode_section(&stored, &desc, &RlogConfig::default())?)
}

fn assign_global_refs(cats: &mut [Input]) -> Result<()> {
    let ids: BTreeSet<LogStreamId> = cats
        .iter()
        .flat_map(|c| c.stream_ids.iter().copied())
        .collect();
    let ord: HashMap<LogStreamId, u32> = ids
        .into_iter()
        .enumerate()
        .map(|(i, id)| (id, i as u32))
        .collect();
    for c in cats.iter_mut() {
        let gref: Vec<u32> = c
            .stream_ids
            .iter()
            .map(|id| ord.get(id).copied().unwrap_or(u32::MAX))
            .collect();
        if gref.windows(2).any(|w| matches!(w, [a, b] if a >= b)) {
            return Err(MaintainError::Invariant(format!(
                "{}: STREAM_DIR is not strictly sorted by stream id",
                c.key
            )));
        }
        c.gref = gref;
    }
    Ok(())
}

fn output_clustering(cats: &[Input]) -> (Option<SortDescriptor>, u64) {
    let mut source: Option<&Input> = None;
    for c in cats {
        match source {
            Some(s) if s.clustering_generation >= c.clustering_generation => {}
            _ => source = Some(c),
        }
    }
    source.map_or((None, 0), |s| {
        (s.sort_descriptor.clone(), s.clustering_generation)
    })
}

/// One output column: whether an attribute holds it (body paths sort first),
/// its FIELD_DIR name and its type byte.
type ColumnKey = (bool, String, u8);

fn column_key(f: &FieldEntry) -> ColumnKey {
    (
        f.origin == FieldOrigin::Attribute,
        f.name.clone(),
        f.ty.to_u8(),
    )
}

/// The output's dynamic column assignment over the whole bucket.
struct OutputColumns {
    id_of: HashMap<ColumnKey, u32>,
    /// Attribute names carried under more than one type.
    multi_typed: HashSet<String>,
    /// Body path columns among `id_of`.
    body_paths: usize,
    overflow: u64,
}

impl OutputColumns {
    fn new(cats: &[Input], params: &CensusParams) -> Self {
        let distinct: BTreeSet<ColumnKey> = cats
            .iter()
            .flat_map(|c| c.fields.iter().map(column_key))
            .collect();
        let total = distinct.len();
        let (attributes, body): (Vec<_>, Vec<_>) =
            distinct.into_iter().partition(|(attribute, ..)| *attribute);
        let mut types: HashMap<&str, u32> = HashMap::new();
        for (_, name, _) in &attributes {
            *types.entry(name.as_str()).or_default() += 1;
        }
        let multi_typed = types
            .into_iter()
            .filter(|(_, n)| *n > 1)
            .map(|(name, _)| name.to_string())
            .collect();
        let mut position: HashMap<&str, usize> = HashMap::new();
        for (i, name) in params.output_chunk_order.iter().enumerate() {
            position.entry(name.as_str()).or_insert(i);
        }
        let (mut ordered, rest): (Vec<_>, Vec<_>) = attributes
            .into_iter()
            .partition(|(_, name, _)| position.contains_key(name.as_str()));
        ordered.sort_by_key(|(_, name, _)| position.get(name.as_str()).copied());
        ordered.extend(rest);
        let body_paths = body.len().min(params.max_dynamic_columns);
        let id_of: HashMap<ColumnKey, u32> = body
            .into_iter()
            .chain(ordered)
            .take(params.max_dynamic_columns)
            .enumerate()
            .map(|(i, key)| (key, FIRST_DYNAMIC_COL + i as u32))
            .collect();
        let overflow = total.saturating_sub(id_of.len()) as u64;
        OutputColumns {
            id_of,
            multi_typed,
            body_paths,
            overflow,
        }
    }

    /// How many of the output's body path columns `c` has.
    fn body_paths_held(&self, c: &Input) -> usize {
        c.fields
            .iter()
            .filter(|f| f.origin == FieldOrigin::BodyPath)
            .filter(|f| self.id_of.contains_key(&column_key(f)))
            .count()
    }

    /// The (c) or (d) verdict for a block of `c` using dynamic columns `cols`,
    /// where `lacks_path` says `c` lacks a body path column of the output.
    fn verdict(&self, c: &Input, cols: &[u32], lacks_path: bool) -> Result<Option<Reason>> {
        let mut renumber = lacks_path;
        let mut capped = false;
        for &col in cols {
            let f = c
                .fields
                .iter()
                .find(|f| f.column_id == col)
                .ok_or_else(|| {
                    MaintainError::Invariant(format!(
                        "{}: block uses column {col} absent from FIELD_DIR",
                        c.key
                    ))
                })?;
            if f.origin == FieldOrigin::Attribute && self.multi_typed.contains(&f.name) {
                return Ok(Some(Reason::ColumnConflict));
            }
            match self.id_of.get(&column_key(f)) {
                Some(&id) if id == col => {}
                Some(_) => renumber = true,
                None => capped = true,
            }
        }
        Ok(if renumber {
            Some(Reason::ColumnRenumber)
        } else if capped {
            Some(Reason::ColumnCap)
        } else {
            None
        })
    }
}

/// Per block of one input: stored bytes, dynamic columns used, and the sets
/// of blocks sharing one dictionary page.
struct BlockLayout {
    bytes: Vec<u64>,
    cols: Vec<Vec<u32>>,
    dict_sharing: Vec<Vec<u32>>,
}

fn block_layout(c: &Input) -> Result<BlockLayout> {
    let n = c.l0.len();
    let mut bytes = vec![0u64; n];
    let mut cols: Vec<Vec<u32>> = vec![Vec::new(); n];
    let mut dict_sharing = Vec::new();
    let bad =
        || MaintainError::Invariant(format!("{}: PAGE_DIR names a block past SKIP_IDX", c.key));
    for g in &c.page_dir.groups {
        for chunk in &g.chunks {
            let mut members: Vec<u32> = Vec::new();
            let mut dict_len = 0u64;
            for p in &chunk.pages {
                if p.enc == Enc::DictPage {
                    dict_len += p.len;
                    continue;
                }
                let b = g.first_block.checked_add(p.block).ok_or_else(bad)?;
                *bytes.get_mut(b as usize).ok_or_else(bad)? += p.len;
                if chunk.column_id >= FIRST_DYNAMIC_COL {
                    cols.get_mut(b as usize)
                        .ok_or_else(bad)?
                        .push(chunk.column_id);
                }
                if members.last() != Some(&b) {
                    members.push(b);
                }
            }
            if chunk.dict_page().is_some() {
                let owner = members.iter().min().copied().unwrap_or(g.first_block);
                *bytes.get_mut(owner as usize).ok_or_else(bad)? += dict_len;
                if members.len() > 1 {
                    dict_sharing.push(members);
                }
            }
        }
    }
    for (b, l0) in c.l0.iter().enumerate() {
        if let Some(v) = cols.get_mut(b) {
            v.extend(l0.stats.iter().map(|s| s.column_id));
            v.sort_unstable();
            v.dedup();
        }
    }
    Ok(BlockLayout {
        bytes,
        cols,
        dict_sharing,
    })
}

#[derive(Default)]
struct UnionFind {
    parent: Vec<usize>,
}

impl UnionFind {
    fn grow(&mut self, n: usize) {
        while self.parent.len() < n {
            self.parent.push(self.parent.len());
        }
    }

    fn find(&mut self, x: usize) -> usize {
        self.grow(x + 1);
        let mut r = x;
        while let Some(&p) = self.parent.get(r) {
            if p == r {
                break;
            }
            r = p;
        }
        let mut cur = x;
        while let Some(&p) = self.parent.get(cur) {
            if p == r {
                break;
            }
            if let Some(slot) = self.parent.get_mut(cur) {
                *slot = r;
            }
            cur = p;
        }
        r
    }

    fn union(&mut self, a: usize, b: usize) {
        let (ra, rb) = (self.find(a), self.find(b));
        if ra != rb
            && let Some(slot) = self.parent.get_mut(ra)
        {
            *slot = rb;
        }
    }
}

fn classify(blocks: &[Blk], overlap: &[bool], uf: &mut UnionFind) -> Classification {
    let seed: Vec<bool> = blocks
        .iter()
        .zip(overlap.iter())
        .map(|(b, &o)| o || b.fixed.is_some() || b.small)
        .collect();
    let mut seeds_in: HashMap<usize, u64> = HashMap::new();
    for (i, &s) in seed.iter().enumerate() {
        if s {
            *seeds_in.entry(uf.find(i)).or_default() += 1;
        }
    }
    let mut out = Classification {
        reasons: Reason::ALL.iter().map(|r| (*r, Tally::default())).collect(),
        ..Classification::default()
    };
    for (i, b) in blocks.iter().enumerate() {
        let rows = u64::from(b.rows);
        out.total.add(rows, b.bytes);
        let own = u64::from(seed.get(i).copied().unwrap_or(false));
        let shared = seeds_in.get(&uf.find(i)).copied().unwrap_or(0) > own;
        let reason = if overlap.get(i).copied().unwrap_or(false) {
            Some(Reason::Overlap)
        } else if b.fixed.is_some() {
            b.fixed
        } else if shared {
            Some(Reason::SharedDict)
        } else if b.small {
            Some(Reason::MinRows)
        } else {
            None
        };
        match reason {
            None => out.copyable.add(rows, b.bytes),
            Some(r) => {
                if let Some((_, t)) = out.reasons.iter_mut().find(|(x, _)| *x == r) {
                    t.add(rows, b.bytes);
                }
            }
        }
    }
    out
}

/// `key` lies in the closed range `[lo, hi]`.
fn key_in_range<K: PartialOrd>(key: &K, lo: &K, hi: &K) -> bool {
    key >= lo && key <= hi
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Partner {
    Inside,
    Outside,
    Unknown,
}

/// Whether block `k` of another input holds a row of global stream `g` inside
/// `b`'s key range, from bounds alone.
fn partner_verdict(b: &Blk, g: u32, k: &Level0Entry) -> Partner {
    let single = k.min_stream_ref == k.max_stream_ref;
    if b.ga == b.gb {
        if k.max_ts < b.min_ts || k.min_ts > b.max_ts {
            Partner::Outside
        } else if single
            && (key_in_range(&k.min_ts, &b.min_ts, &b.max_ts)
                || key_in_range(&k.max_ts, &b.min_ts, &b.max_ts))
        {
            Partner::Inside
        } else {
            Partner::Unknown
        }
    } else if g == b.ga {
        // A row of `ga` is inside iff its ts reaches the block's first key ts,
        // which lies in `[min_ts, max_ts]`.
        if k.max_ts < b.min_ts {
            Partner::Outside
        } else if single && k.max_ts >= b.max_ts {
            Partner::Inside
        } else {
            Partner::Unknown
        }
    } else if k.min_ts > b.max_ts {
        Partner::Outside
    } else if single && k.min_ts <= b.min_ts {
        Partner::Inside
    } else {
        Partner::Unknown
    }
}

/// The (a) verdict per block: metadata first, exact mode for the rest.
async fn metadata_overlap(
    store: &dyn ObjectStoreBackend,
    cats: &[Input],
    blocks: &[Blk],
    block_base: &[usize],
    out: &mut CopyCensus,
) -> Result<Vec<bool>> {
    let n_streams = cats
        .iter()
        .filter_map(|c| c.gref.last())
        .max()
        .map_or(0, |g| *g as usize + 1);
    let mut presence = vec![0u64; n_streams + 1];
    for c in cats {
        for &g in &c.gref {
            if let Some(p) = presence.get_mut(g as usize + 1) {
                *p += 1;
            }
        }
    }
    for i in 1..presence.len() {
        let prev = presence.get(i - 1).copied().unwrap_or(0);
        if let Some(p) = presence.get_mut(i) {
            *p += prev;
        }
    }
    // Inputs' streams in global ordinals `[lo, hi)`.
    let carried = |lo: u32, hi: u32| -> u64 {
        let at = |g: u32| presence.get(g as usize).copied().unwrap_or(0);
        at(hi).saturating_sub(at(lo))
    };

    let mut verdict = vec![false; blocks.len()];
    let mut cache: HashMap<usize, Vec<(u32, i64)>> = HashMap::new();
    for (bi, b) in blocks.iter().enumerate() {
        if b.ga < b.gb {
            let own_between = u64::from(b.lb.saturating_sub(b.la).saturating_sub(1));
            if carried(b.ga + 1, b.gb) > own_between {
                verdict[bi] = true;
                out.metadata_decided_blocks += 1;
                continue;
            }
        }
        let mut inside = false;
        let mut unknown: Vec<usize> = Vec::new();
        'inputs: for (j, other) in cats.iter().enumerate() {
            if j == b.input {
                continue;
            }
            let ends: &[u32] = if b.ga == b.gb { &[b.ga] } else { &[b.ga, b.gb] };
            for &g in ends {
                let Some(local) = other.local_of(g) else {
                    continue;
                };
                let Some(&(first, last)) = other.stream_blocks.get(local) else {
                    continue;
                };
                for k in first..=last {
                    let Some(l0) = other.l0.get(k as usize) else {
                        return Err(MaintainError::Invariant(format!(
                            "{}: STREAM_DIR names block {k} past SKIP_IDX",
                            other.key
                        )));
                    };
                    match partner_verdict(b, g, l0) {
                        Partner::Inside => {
                            inside = true;
                            break 'inputs;
                        }
                        Partner::Outside => {}
                        Partner::Unknown => {
                            unknown.push(block_base.get(j).copied().unwrap_or(0) + k as usize);
                        }
                    }
                }
            }
        }
        if inside || unknown.is_empty() {
            verdict[bi] = inside;
            out.metadata_decided_blocks += 1;
            continue;
        }
        out.exact_blocks += 1;
        unknown.sort_unstable();
        unknown.dedup();
        let own = exact_rows(store, cats, blocks, bi, &mut cache, out).await?;
        let lo = (
            b.ga,
            own.iter()
                .filter(|(g, _)| *g == b.ga)
                .map(|(_, t)| *t)
                .min()
                .unwrap_or(b.min_ts),
        );
        let hi = (
            b.gb,
            own.iter()
                .filter(|(g, _)| *g == b.gb)
                .map(|(_, t)| *t)
                .max()
                .unwrap_or(b.max_ts),
        );
        for k in unknown {
            let rows = exact_rows(store, cats, blocks, k, &mut cache, out).await?;
            if rows.iter().any(|key| key_in_range(key, &lo, &hi)) {
                verdict[bi] = true;
                break;
            }
        }
    }
    Ok(verdict)
}

/// The global `(stream, ts)` keys of block `bi`, read with exact mode's ranged
/// page GETs and cached.
async fn exact_rows(
    store: &dyn ObjectStoreBackend,
    cats: &[Input],
    blocks: &[Blk],
    bi: usize,
    cache: &mut HashMap<usize, Vec<(u32, i64)>>,
    out: &mut CopyCensus,
) -> Result<Vec<(u32, i64)>> {
    if let Some(rows) = cache.get(&bi) {
        return Ok(rows.clone());
    }
    let b = blocks
        .get(bi)
        .ok_or_else(|| MaintainError::Invariant("exact mode block out of range".into()))?;
    let c = cats
        .get(b.input)
        .ok_or_else(|| MaintainError::Invariant("exact mode input out of range".into()))?;
    let locs = block_locs(c, b.idx)?;
    let mut stored = Vec::with_capacity(locs.len());
    for loc in &locs {
        if is_key_column(loc) {
            let start = c.blocks.offset.checked_add(loc.offset);
            let end = start.and_then(|s| s.checked_add(loc.desc.len));
            let (Some(start), Some(end)) = (start, end) else {
                return Err(MaintainError::Invariant(format!(
                    "{}: page extent overflows",
                    c.key
                )));
            };
            let (data, _) = get_counted(
                store,
                &c.key,
                GetRange::Range(start, end),
                &mut out.exact_cost,
            )
            .await?;
            stored.push(Some(data));
        } else {
            stored.push(None);
        }
    }
    let rows = decode_keys(c, b.idx, &locs, &stored)?;
    out.exact_decoded_blocks += 1;
    cache.insert(bi, rows.clone());
    Ok(rows)
}

fn is_key_column(loc: &PageLoc) -> bool {
    loc.desc.column_id == COL_TS || loc.desc.column_id == COL_STREAM_REF
}

fn block_locs(c: &Input, idx: u32) -> Result<Vec<PageLoc>> {
    c.page_dir
        .block_pages(idx)
        .ok_or_else(|| MaintainError::Invariant(format!("{}: block {idx} not in PAGE_DIR", c.key)))
}

/// Decodes one block's `ts` and `stream_ref` from the stored bytes of its key
/// pages (`None` for every other page) into global keys.
fn decode_keys(
    c: &Input,
    idx: u32,
    locs: &[PageLoc],
    stored: &[Option<Bytes>],
) -> Result<Vec<(u32, i64)>> {
    let l0 = c
        .l0
        .get(idx as usize)
        .ok_or_else(|| MaintainError::Invariant(format!("{}: block {idx} past SKIP_IDX", c.key)))?;
    let mut pages = Vec::with_capacity(locs.len());
    for (loc, bytes) in locs.iter().zip(stored.iter()) {
        match bytes {
            Some(b) => {
                if crc32c::crc32c(b) != loc.crc32c {
                    return Err(MaintainError::Invariant(format!(
                        "{}: block {idx} column {} page crc mismatch",
                        c.key, loc.desc.column_id
                    )));
                }
                pages.push(Some(read_page(b, &loc.desc, DEFAULT_MAX_UNCOMP)?));
            }
            None => pages.push(None),
        }
    }
    let descs: Vec<_> = locs.iter().map(|l| l.desc).collect();
    let plans: Vec<ColumnPlan> = c
        .fields
        .iter()
        .map(|f| ColumnPlan {
            column_id: f.column_id,
            ty: f.ty,
        })
        .collect();
    let decoded = read_block_pages(
        l0.record_count as usize,
        &descs,
        &pages,
        &plans,
        PageCounters::default(),
    )?;
    let missing = |what: &str| {
        MaintainError::Invariant(format!("{}: block {idx} has no {what} value", c.key))
    };
    let ts = decoded.i64_col(COL_TS).ok_or_else(|| missing("ts"))?;
    let refs = decoded
        .i64_col(COL_STREAM_REF)
        .ok_or_else(|| missing("stream_ref"))?;
    let mut rows = Vec::with_capacity(ts.len());
    for (t, r) in ts.into_iter().zip(refs) {
        let t = t.ok_or_else(|| missing("ts"))?;
        let r = r.ok_or_else(|| missing("stream_ref"))?;
        let g = usize::try_from(r)
            .ok()
            .and_then(|r| c.gref.get(r))
            .ok_or_else(|| missing("in-range stream_ref"))?;
        rows.push((*g, t));
    }
    if rows.len() != l0.record_count as usize {
        return Err(missing("full row count of"));
    }
    Ok(rows)
}

/// Every block's global keys, indexed like `blocks`, from one whole-BLOCKS GET
/// per input.
async fn decode_all(
    store: &dyn ObjectStoreBackend,
    cats: &[Input],
    cost: &mut PhaseCost,
) -> Result<Vec<Vec<(u32, i64)>>> {
    let mut all = Vec::new();
    for c in cats {
        let section = if c.blocks.len == 0 {
            Bytes::new()
        } else {
            let end = c.blocks.offset.checked_add(c.blocks.len).ok_or_else(|| {
                MaintainError::Invariant(format!("{}: BLOCKS extent overflows", c.key))
            })?;
            get_counted(store, &c.key, GetRange::Range(c.blocks.offset, end), cost)
                .await?
                .0
        };
        for idx in 0..c.l0.len() as u32 {
            let locs = block_locs(c, idx)?;
            let mut stored = Vec::with_capacity(locs.len());
            for loc in &locs {
                if !is_key_column(loc) {
                    stored.push(None);
                    continue;
                }
                let end = loc.offset.checked_add(loc.desc.len);
                let Some(end) = end.filter(|e| *e <= section.len() as u64) else {
                    return Err(MaintainError::Invariant(format!(
                        "{}: page past BLOCKS",
                        c.key
                    )));
                };
                stored.push(Some(section.slice(loc.offset as usize..end as usize)));
            }
            all.push(decode_keys(c, idx, &locs, &stored)?);
        }
    }
    Ok(all)
}

/// The (a) verdict from every row, with rows keyed `(slice of input, stream,
/// ts)`.
fn brute_overlap(
    cats: &[Input],
    blocks: &[Blk],
    rows: &[Vec<(u32, i64)>],
    slice_of: &[u32],
) -> Vec<bool> {
    type Key = (u32, u32, i64);
    let mut all: Vec<Key> = Vec::new();
    let mut per_input: Vec<Vec<Key>> = vec![Vec::new(); cats.len()];
    for (b, r) in blocks.iter().zip(rows.iter()) {
        let s = slice_of.get(b.input).copied().unwrap_or(0);
        for &(g, t) in r {
            all.push((s, g, t));
            if let Some(v) = per_input.get_mut(b.input) {
                v.push((s, g, t));
            }
        }
    }
    all.sort_unstable();
    for v in &mut per_input {
        v.sort_unstable();
    }
    let count = |v: &[Key], lo: &Key, hi: &Key| -> usize {
        v.partition_point(|k| k <= hi)
            .saturating_sub(v.partition_point(|k| k < lo))
    };
    blocks
        .iter()
        .zip(rows.iter())
        .map(|(b, r)| {
            let s = slice_of.get(b.input).copied().unwrap_or(0);
            let t1 = r.iter().filter(|(g, _)| *g == b.ga).map(|(_, t)| *t).min();
            let t2 = r.iter().filter(|(g, _)| *g == b.gb).map(|(_, t)| *t).max();
            let (Some(t1), Some(t2)) = (t1, t2) else {
                return false;
            };
            let (lo, hi) = ((s, b.ga, t1), (s, b.gb, t2));
            let own = per_input.get(b.input).map_or(0, |v| count(v, &lo, &hi));
            count(&all, &lo, &hi) > own
        })
        .collect()
}

fn what_if(
    cats: &[Input],
    blocks: &[Blk],
    rows: &[Vec<(u32, i64)>],
    uf: &mut UnionFind,
    params: &CensusParams,
) -> WhatIf {
    let total_rows: u64 = rows.iter().map(|r| r.len() as u64).sum();
    let chunk_windows = WHAT_IF_WINDOWS_NS
        .iter()
        .map(|w| chunk_window(cats, blocks, rows, *w, total_rows))
        .collect();

    // Time slices: connected components of the inputs' closed footer ranges.
    let mut order: Vec<usize> = (0..cats.len()).collect();
    order.sort_by_key(|&i| cats.get(i).map(|c| (c.footer_min_ts, c.footer_max_ts)));
    let mut slice_of = vec![0u32; cats.len()];
    let mut slices = 0u32;
    let mut reach: Option<i64> = None;
    for i in order {
        let Some(c) = cats.get(i) else { continue };
        match reach {
            Some(r) if c.footer_min_ts <= r => reach = Some(r.max(c.footer_max_ts)),
            _ => {
                slices += 1;
                reach = Some(c.footer_max_ts);
            }
        }
        if let Some(s) = slice_of.get_mut(i) {
            *s = slices - 1;
        }
    }
    let relaxed_overlap = brute_overlap(cats, blocks, rows, &slice_of);
    let classification = classify(blocks, &relaxed_overlap, uf);
    let kept = copyable_mask(blocks, &relaxed_overlap, uf);

    let total_bytes: u64 = blocks.iter().map(|b| b.bytes).sum();
    let per_row = |n: u64| -> u64 {
        if total_rows == 0 {
            0
        } else {
            (u128::from(n) * u128::from(total_bytes) / u128::from(total_rows)) as u64
        }
    };
    let block_rows = u64::from(params.output_block_records.max(1));
    let n_streams = cats
        .iter()
        .filter_map(|c| c.gref.last())
        .max()
        .map_or(0, |g| *g as usize + 1);

    // Today: every row re-encoded in stream-major order.
    let mut per_stream = vec![0u64; n_streams];
    for r in rows {
        for &(g, _) in r {
            if let Some(n) = per_stream.get_mut(g as usize) {
                *n += 1;
            }
        }
    }
    let mut today_blocks = vec![0u64; n_streams];
    let mut today_bytes = vec![0u64; n_streams];
    cut_blocks(&per_stream, block_rows, |g, b, r| {
        if let (Some(x), Some(y)) = (today_blocks.get_mut(g), today_bytes.get_mut(g)) {
            *x += b;
            *y += per_row(r);
        }
    });

    // Relaxed: per slice, kept blocks stay as stored and the rest re-encodes
    // in stream-major order within the slice.
    let mut relaxed_blocks = vec![0u64; n_streams];
    let mut relaxed_bytes = vec![0u64; n_streams];
    for s in 0..slices {
        let mut rewrite = vec![0u64; n_streams];
        for (i, (b, r)) in blocks.iter().zip(rows.iter()).enumerate() {
            if slice_of.get(b.input).copied() != Some(s) {
                continue;
            }
            if kept.get(i).copied().unwrap_or(false) {
                let streams: BTreeSet<u32> = r.iter().map(|(g, _)| *g).collect();
                for g in streams {
                    if let (Some(x), Some(y)) = (
                        relaxed_blocks.get_mut(g as usize),
                        relaxed_bytes.get_mut(g as usize),
                    ) {
                        *x += 1;
                        *y += b.bytes;
                    }
                }
            } else {
                for &(g, _) in r {
                    if let Some(n) = rewrite.get_mut(g as usize) {
                        *n += 1;
                    }
                }
            }
        }
        cut_blocks(&rewrite, block_rows, |g, b, r| {
            if let (Some(x), Some(y)) = (relaxed_blocks.get_mut(g), relaxed_bytes.get_mut(g)) {
                *x += b;
                *y += per_row(r);
            }
        });
    }

    WhatIf {
        chunk_windows,
        stream_order: stream_order(cats, blocks, rows),
        relaxed: RelaxedOrder {
            slices: u64::from(slices),
            classification,
            streams: n_streams as u64,
            today: read_cost(&today_blocks, &today_bytes),
            relaxed: read_cost(&relaxed_blocks, &relaxed_bytes),
        },
    }
}

/// Walks the inputs in the order given and each input's blocks and rows in
/// stored order, keeping a running maximum ts per global stream.
fn stream_order(cats: &[Input], blocks: &[Blk], rows: &[Vec<(u32, i64)>]) -> StreamOrder {
    let mut out = StreamOrder::default();
    // Global stream -> its running-maximum checkpoints, ascending in both
    // input and ts: (an input, the stream's maximum ts after that input).
    // The input of the first checkpoint whose maximum exceeds a row's ts is
    // the earliest input carrying a larger ts for that stream.
    let mut max: HashMap<u32, Vec<(usize, i64)>> = HashMap::new();
    let mut late: HashMap<u32, u64> = HashMap::new();
    for (b, r) in blocks.iter().zip(rows.iter()) {
        for &(g, t) in r {
            out.rows += 1;
            let marks = max.entry(g).or_default();
            match marks.last().copied() {
                Some((_, m)) if t < m => {
                    out.out_of_order_rows += 1;
                    *late.entry(g).or_insert(0) += 1;
                    let first = marks.partition_point(|&(_, m)| m <= t);
                    if let Some(&(at, _)) = marks.get(first) {
                        let back = b.input.saturating_sub(at) as u64;
                        out.max_displacement_inputs = out.max_displacement_inputs.max(back);
                    }
                }
                Some((_, m)) if t == m => {}
                Some((at, _)) if at == b.input => {
                    if let Some(last) = marks.last_mut() {
                        last.1 = t;
                    }
                }
                _ => marks.push((b.input, t)),
            }
        }
    }
    out.streams = max.len() as u64;
    out.streams_out_of_order = late.len() as u64;
    out.max_stream_out_of_order_rows = late.values().copied().max().unwrap_or(0);

    let mut reach: Option<i64> = None;
    for (i, c) in cats.iter().enumerate() {
        if c.record_count == 0 {
            continue;
        }
        if reach.is_some_and(|r| c.footer_min_ts < r) {
            out.footer_out_of_order_inputs.push(i as u64);
        }
        reach = Some(reach.map_or(c.footer_max_ts, |r| r.max(c.footer_max_ts)));
    }
    out
}

fn copyable_mask(blocks: &[Blk], overlap: &[bool], uf: &mut UnionFind) -> Vec<bool> {
    let seed: Vec<bool> = blocks
        .iter()
        .zip(overlap.iter())
        .map(|(b, &o)| o || b.fixed.is_some() || b.small)
        .collect();
    let mut seeded: HashSet<usize> = HashSet::new();
    for (i, &s) in seed.iter().enumerate() {
        if s {
            seeded.insert(uf.find(i));
        }
    }
    (0..blocks.len())
        .map(|i| !seed.get(i).copied().unwrap_or(true) && !seeded.contains(&uf.find(i)))
        .collect()
}

/// Lays `per_stream` row counts out in stream order, cuts every `block_rows`
/// rows, and reports per stream with rows `(stream, blocks touched, rows of
/// the touched blocks)`.
fn cut_blocks(per_stream: &[u64], block_rows: u64, mut f: impl FnMut(usize, u64, u64)) {
    let total: u64 = per_stream.iter().sum();
    let mut pos = 0u64;
    for (g, &n) in per_stream.iter().enumerate() {
        if n == 0 {
            continue;
        }
        let first = pos / block_rows;
        let last = (pos + n - 1) / block_rows;
        let covered = ((last + 1) * block_rows).min(total) - first * block_rows;
        f(g, last - first + 1, covered);
        pos += n;
    }
}

fn read_cost(blocks: &[u64], bytes: &[u64]) -> ReadCost {
    let pick = |v: &[u64]| -> (u64, u64) {
        let mut v: Vec<u64> = v.iter().copied().filter(|x| *x > 0).collect();
        v.sort_unstable();
        (nearest_rank(&v, 50), nearest_rank(&v, 99))
    };
    let (blocks_median, blocks_p99) = pick(blocks);
    let (bytes_median, bytes_p99) = pick(bytes);
    ReadCost {
        blocks_median,
        blocks_p99,
        bytes_median,
        bytes_p99,
    }
}

/// The nearest-rank `pct` percentile of sorted `v`; 0 when empty.
fn nearest_rank(v: &[u64], pct: u64) -> u64 {
    if v.is_empty() {
        return 0;
    }
    let rank = (pct * v.len() as u64).div_ceil(100).max(1);
    v.get(rank as usize - 1).copied().unwrap_or(0)
}

fn chunk_window(
    cats: &[Input],
    blocks: &[Blk],
    rows: &[Vec<(u32, i64)>],
    window_ns: Option<i64>,
    total_rows: u64,
) -> ChunkWindow {
    // (stream, window) -> (rows, min ts, max ts)
    let mut chunks: HashMap<(u32, i64), (u64, i64, i64)> = HashMap::new();
    for (b, r) in blocks.iter().zip(rows.iter()) {
        let w = match (window_ns, cats.get(b.input)) {
            (Some(w), Some(c)) => c.footer_min_ts.div_euclid(w.max(1)),
            _ => b.input as i64,
        };
        for &(g, t) in r {
            let e = chunks.entry((g, w)).or_insert((0, t, t));
            e.0 += 1;
            e.1 = e.1.min(t);
            e.2 = e.2.max(t);
        }
    }
    let mut by_stream: HashMap<u32, Vec<(i64, i64, u64)>> = HashMap::new();
    for ((g, _), (n, lo, hi)) in &chunks {
        by_stream.entry(*g).or_default().push((*lo, *hi, *n));
    }
    // Chunks that meet no other chunk of their stream, as (rows).
    let mut clean: Vec<u64> = Vec::new();
    for v in by_stream.values_mut() {
        v.sort_unstable();
        let mut reach: Option<i64> = None;
        for (i, &(lo, hi, n)) in v.iter().enumerate() {
            let meets_before = reach.is_some_and(|r| r >= lo);
            let meets_after = v.get(i + 1).is_some_and(|next| next.0 <= hi);
            if !meets_before && !meets_after {
                clean.push(n);
            }
            reach = Some(reach.map_or(hi, |r| r.max(hi)));
        }
    }
    ChunkWindow {
        window_ns,
        chunks: chunks.len() as u64,
        copyable_rows: WHAT_IF_MIN_ROWS
            .iter()
            .map(|&m| (m, clean.iter().filter(|n| **n >= m).sum()))
            .collect(),
        total_rows,
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;
    use ravel_logseg::record::stream_attrs_bytes;
    use ravel_logseg::{AttrValue, LogRecord, ObjectIdentity, RlogWriter};
    use ravel_object_store::PutOptions;
    use ravel_object_store::memory::MemoryStore;
    use ravel_types::logstream::log_stream_id;

    fn stream_ident(n: u32) -> (LogStreamId, Vec<u8>) {
        let res = vec![(
            "service.name".to_string(),
            AttrValue::Str(format!("svc{n}")),
        )];
        let id = log_stream_id(&res, "scope", "1", &[]);
        let blob = stream_attrs_bytes(&res, "scope", "1", &[]);
        (id, blob)
    }

    fn record(stream_n: u32, ts: i64, attrs: Vec<(String, AttrValue)>) -> LogRecord {
        let (stream_id, stream_attrs) = stream_ident(stream_n);
        LogRecord {
            stream_id,
            stream_attrs,
            ts_ns: ts,
            observed_ts_ns: ts,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: format!("line {ts}"),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs,
        }
    }

    /// Stream numbers ordered by stream identity, so a fixture can place
    /// streams at known global ordinals.
    fn streams_by_id(n: u32) -> Vec<u32> {
        let mut v: Vec<u32> = (0..n).collect();
        v.sort_by_key(|s| stream_ident(*s).0);
        v
    }

    fn rows(stream: u32, ts: impl IntoIterator<Item = i64>) -> Vec<LogRecord> {
        ts.into_iter().map(|t| record(stream, t, vec![])).collect()
    }

    fn encode(cfg: RlogConfig, seq: u64, records: Vec<LogRecord>) -> Vec<u8> {
        let mut w = RlogWriter::new(
            cfg,
            ObjectIdentity {
                tenant_hash: [7; 16],
                shard: 0,
                writer_id: [seq as u8; 16],
                writer_epoch: 1,
                writer_seq: seq,
            },
        );
        for r in records {
            w.push(r).expect("push");
        }
        w.finish().expect("finish")
    }

    /// Writes each object under `in/<n>` and returns the keys and bytes.
    async fn bucket(store: &MemoryStore, objects: Vec<Vec<u8>>) -> (Vec<String>, Vec<Vec<u8>>) {
        let mut keys = Vec::new();
        for (i, o) in objects.iter().enumerate() {
            let key = format!("in/{i:04}");
            store
                .put(&key, Bytes::from(o.clone()), PutOptions::default())
                .await
                .expect("put");
            keys.push(key);
        }
        (keys, objects)
    }

    fn plain(records: Vec<LogRecord>, seq: u64) -> Vec<u8> {
        encode(RlogConfig::default(), seq, records)
    }

    fn params(min: u32) -> CensusParams {
        CensusParams {
            min_block_rows: min,
            ..CensusParams::default()
        }
    }

    fn only(c: &CopyCensus, r: Reason) {
        for (x, t) in &c.classification.reasons {
            if *x != r {
                assert_eq!(t.blocks, 0, "unexpected {x:?}: {t:?}");
            }
        }
    }

    #[tokio::test]
    async fn disjoint_streams_are_fully_copyable() {
        // Inputs share their time range but not their streams: A holds the two
        // lowest identities, B the two highest, so B's object-local refs equal
        // A's and only identity tells them apart.
        let s = streams_by_id(4);
        let mut a = rows(s[0], 0..2000);
        a.extend(rows(s[1], 0..2000));
        let mut b = rows(s[2], 0..2000);
        b.extend(rows(s[3], 0..2000));
        let store = MemoryStore::new();
        let (keys, _) = bucket(&store, vec![plain(a, 1), plain(b, 2)]).await;
        let c = census(&store, &keys, &params(1024)).await.expect("census");
        assert_eq!(c.classification.total.rows, 8000);
        assert_eq!(c.classification.copyable.rows, 8000);
        assert_eq!(c.classification.copyable_row_share(), 1.0);
        assert_eq!(c.classification.copyable_byte_share(), 1.0);
        only(&c, Reason::Overlap);
        assert_eq!(c.classification.reason(Reason::Overlap).blocks, 0);
    }

    #[tokio::test]
    async fn interleaved_streams_are_all_overlap() {
        let s = streams_by_id(3);
        let mut a = Vec::new();
        let mut b = Vec::new();
        for st in &s {
            a.extend(rows(*st, (0..1500).map(|i| i * 2)));
            b.extend(rows(*st, (0..1500).map(|i| i * 2 + 1)));
        }
        let store = MemoryStore::new();
        let (keys, _) = bucket(&store, vec![plain(a, 1), plain(b, 2)]).await;
        let c = census(&store, &keys, &params(1024)).await.expect("census");
        assert_eq!(c.classification.copyable, Tally::default());
        assert_eq!(c.classification.copyable_row_share(), 0.0);
        let ov = c.classification.reason(Reason::Overlap);
        assert_eq!(ov.blocks, c.classification.total.blocks);
        assert_eq!(ov.rows, 9000);
        assert_eq!(ov.bytes, c.classification.total.bytes);
        only(&c, Reason::Overlap);
        // Each block's stream range strictly contains the other input's middle
        // stream, so metadata decides every block without exact-mode reads.
        assert_eq!(c.metadata_decided_blocks, c.classification.total.blocks);
        assert_eq!(c.exact_blocks, 0);
        assert_eq!(c.exact_cost, PhaseCost::default());
    }

    /// Body paths take the output's first columns, so an input that lacks one
    /// the output lists has no block that could be copied, and an input whose
    /// list is the output's keeps its ids. A path listed under two types is no
    /// conflict.
    #[tokio::test]
    async fn a_listed_body_path_an_input_lacks_is_renumber_tier() {
        use ravel_logseg::{BodyPathColumn, BodyPathType, WriteVersion};

        let s = streams_by_id(2);
        let with = |stream: u32, seq: u64, types: &[BodyPathType]| {
            let mut w = RlogWriter::new(
                RlogConfig::default(),
                ObjectIdentity {
                    tenant_hash: [7; 16],
                    shard: 0,
                    writer_id: [seq as u8; 16],
                    writer_epoch: 1,
                    writer_seq: seq,
                },
            )
            .with_write_version(WriteVersion::new(6).expect("in the window"))
            .with_body_paths(
                types
                    .iter()
                    .map(|&ty| BodyPathColumn {
                        path: vec!["id".into()],
                        ty,
                        postings: false,
                        key_index: false,
                    })
                    .collect(),
            );
            for t in 0..1100 {
                let mut r = record(s[stream as usize], t, vec![]);
                r.body = format!(r#"{{"id":{t}}}"#);
                w.push(r).expect("push");
            }
            w.finish().expect("finish")
        };
        let both = [BodyPathType::Str, BodyPathType::I64];
        for (second, copyable, renumbered) in [(&both[..], 2200, 0), (&[], 1100, 1100)] {
            let store = MemoryStore::new();
            let (keys, _) = bucket(&store, vec![with(0, 1, &both), with(1, 2, second)]).await;
            let c = census(&store, &keys, &params(1024)).await.expect("census");
            assert_eq!(c.output_dynamic_columns, 2);
            assert_eq!(c.classification.copyable.rows, copyable);
            only(&c, Reason::ColumnRenumber);
            let renumber = c.classification.reason(Reason::ColumnRenumber);
            assert_eq!(renumber.rows, renumbered);
        }
    }

    #[tokio::test]
    async fn column_order_difference_is_renumber_tier() {
        let s = streams_by_id(2);
        let attrs = |i: i64| {
            vec![
                ("a".to_string(), AttrValue::Str(format!("x{}", i % 3))),
                ("b".to_string(), AttrValue::Str(format!("y{}", i % 5))),
            ]
        };
        let a: Vec<_> = (0..1100).map(|t| record(s[0], t, attrs(t))).collect();
        let b: Vec<_> = (0..1100).map(|t| record(s[1], t, attrs(t))).collect();
        let reordered = RlogConfig {
            chunk_order: &["b"],
            ..RlogConfig::default()
        };
        let store = MemoryStore::new();
        let (keys, _) = bucket(&store, vec![encode(reordered, 1, a), plain(b, 2)]).await;
        let c = census(&store, &keys, &params(1024)).await.expect("census");
        let renumber = c.classification.reason(Reason::ColumnRenumber);
        assert_eq!(renumber.blocks, 1);
        assert_eq!(renumber.rows, 1100);
        assert_eq!(c.classification.reason(Reason::ColumnConflict).blocks, 0);
        assert_eq!(c.classification.copyable.rows, 1100);
        only(&c, Reason::ColumnRenumber);
    }

    #[tokio::test]
    async fn column_past_output_cap_is_cap_tier() {
        let s = streams_by_id(2);
        let attr = |name: &str| vec![(name.to_string(), AttrValue::Str("v".into()))];
        let a: Vec<_> = (0..1100).map(|t| record(s[0], t, attr("a"))).collect();
        let b: Vec<_> = (0..1100).map(|t| record(s[1], t, attr("z"))).collect();
        let store = MemoryStore::new();
        let (keys, _) = bucket(&store, vec![plain(a, 1), plain(b, 2)]).await;
        let capped = CensusParams {
            max_dynamic_columns: 1,
            ..params(1024)
        };
        let c = census(&store, &keys, &capped).await.expect("census");
        let cap = c.classification.reason(Reason::ColumnCap);
        assert_eq!(cap.blocks, 1);
        assert_eq!(cap.rows, 1100);
        assert_eq!(c.classification.copyable.rows, 1100);
        only(&c, Reason::ColumnCap);
        // Without the cap "z" gets output id 11 and the block keeps 10.
        let c = census(&store, &keys, &params(1024)).await.expect("census");
        assert_eq!(c.classification.reason(Reason::ColumnRenumber).rows, 1100);
        only(&c, Reason::ColumnRenumber);
    }

    #[tokio::test]
    async fn clustering_generation_difference_is_descriptor() {
        let s = streams_by_id(2);
        let mut w = RlogWriter::new(
            RlogConfig::default(),
            ObjectIdentity {
                tenant_hash: [7; 16],
                shard: 0,
                writer_id: [1; 16],
                writer_epoch: 1,
                writer_seq: 1,
            },
        )
        .with_sort_descriptor(None, 2);
        for r in rows(s[0], 0..1100) {
            w.push(r).expect("push");
        }
        let regenerated = w.finish().expect("finish");
        let store = MemoryStore::new();
        let (keys, _) = bucket(&store, vec![regenerated, plain(rows(s[1], 0..1100), 2)]).await;
        let c = census(&store, &keys, &params(1024)).await.expect("census");
        // The output takes generation 2 from the first input, so only the
        // generation-0 input's block fails (b).
        let d = c.classification.reason(Reason::Descriptor);
        assert_eq!(d.blocks, 1);
        assert_eq!(d.rows, 1100);
        assert_eq!(c.classification.copyable.rows, 1100);
        only(&c, Reason::Descriptor);
    }

    #[tokio::test]
    async fn type_conflict_on_one_name_is_conflict_tier() {
        let s = streams_by_id(2);
        let a: Vec<_> = (0..1100)
            .map(|t| record(s[0], t, vec![("status".into(), AttrValue::I64(t))]))
            .collect();
        let b: Vec<_> = (0..1100)
            .map(|t| {
                record(
                    s[1],
                    t,
                    vec![("status".into(), AttrValue::Str("ok".into()))],
                )
            })
            .collect();
        let store = MemoryStore::new();
        let (keys, _) = bucket(&store, vec![plain(a, 1), plain(b, 2)]).await;
        let c = census(&store, &keys, &params(1024)).await.expect("census");
        let conflict = c.classification.reason(Reason::ColumnConflict);
        assert_eq!(conflict.blocks, 2);
        assert_eq!(conflict.rows, 2200);
        assert_eq!(c.classification.reason(Reason::ColumnRenumber).blocks, 0);
        assert_eq!(c.classification.copyable, Tally::default());
        only(&c, Reason::ColumnConflict);
    }

    #[tokio::test]
    async fn block_below_minimum_is_min_rows() {
        let s = streams_by_id(2);
        let store = MemoryStore::new();
        let (keys, _) = bucket(
            &store,
            vec![plain(rows(s[0], 0..10), 1), plain(rows(s[1], 0..2000), 2)],
        )
        .await;
        let c = census(&store, &keys, &params(1024)).await.expect("census");
        let small = c.classification.reason(Reason::MinRows);
        assert_eq!((small.blocks, small.rows), (1, 10));
        assert_eq!(c.classification.copyable.rows, 2000);
        only(&c, Reason::MinRows);

        let c = census(&store, &keys, &params(10)).await.expect("census");
        assert_eq!(c.classification.copyable.rows, 2010);
    }

    #[tokio::test]
    async fn totals_equal_footer_records_and_blocks_lengths() {
        let s = streams_by_id(4);
        let small_blocks = RlogConfig {
            block_target_records: 300,
            ..RlogConfig::default()
        };
        let mut a = rows(s[0], 0..1000);
        a.extend(rows(s[2], 500..1700));
        let mut b = rows(s[1], 0..900);
        b.extend(rows(s[2], 1600..2000));
        let objects = vec![
            encode(small_blocks, 1, a),
            encode(small_blocks, 2, b),
            plain(rows(s[3], 0..50), 3),
        ];
        // Pagination does not apply to GETs, but the census must not depend on
        // listing either.
        let store = MemoryStore::with_page_size(2);
        let (keys, objects) = bucket(&store, objects).await;
        let c = census(&store, &keys, &params(1024)).await.expect("census");

        let mut records = 0u64;
        let mut blocks_len = 0u64;
        for o in &objects {
            let f = footer::open(o).expect("footer");
            records += f.record_count;
            blocks_len += f.section(kind::BLOCKS).expect("blocks").len;
        }
        assert_eq!(records, 3550);
        let cl = &c.classification;
        assert_eq!(cl.total.rows, records);
        assert_eq!(cl.total.bytes, blocks_len);
        let sum = |f: fn(&Tally) -> u64| -> u64 {
            f(&cl.copyable) + cl.reasons.iter().map(|(_, t)| f(t)).sum::<u64>()
        };
        assert_eq!(sum(|t| t.rows), records);
        assert_eq!(sum(|t| t.bytes), blocks_len);
        assert_eq!(sum(|t| t.blocks), cl.total.blocks);
        assert_eq!(c.footer_records, records);
        assert_eq!(c.blocks_section_bytes, blocks_len);
        // One suffix probe per input covers every directory of these small
        // objects.
        assert_eq!(c.catalog_cost.requests, 3);
    }

    #[tokio::test]
    async fn shared_boundary_key_from_metadata_is_overlap() {
        // Single-stream blocks meeting at ts 100: metadata decides it.
        let s = streams_by_id(1);
        let store = MemoryStore::new();
        let (keys, _) = bucket(
            &store,
            vec![
                plain(rows(s[0], 0..=100), 1),
                plain(rows(s[0], 100..200), 2),
            ],
        )
        .await;
        let c = census(&store, &keys, &params(1)).await.expect("census");
        assert_eq!(c.exact_blocks, 0);
        assert_eq!(c.classification.reason(Reason::Overlap).blocks, 2);

        let (keys, _) = bucket(
            &store,
            vec![plain(rows(s[0], 0..100), 1), plain(rows(s[0], 100..200), 2)],
        )
        .await;
        let c = census(&store, &keys, &params(1)).await.expect("census");
        assert_eq!(c.classification.copyable.blocks, 2);
    }

    /// A: (s0 at 0..50, s1 at 0..=last); B: (s1 at last..200, s2 at 0..50).
    /// Both blocks are multi-stream, so metadata cannot settle the s1 edge.
    async fn boundary_exact(last: i64, b_first: i64) -> CopyCensus {
        let s = streams_by_id(3);
        let mut a = rows(s[0], 0..50);
        a.extend(rows(s[1], 0..=last));
        let mut b = rows(s[1], b_first..200);
        b.extend(rows(s[2], 0..50));
        let store = MemoryStore::new();
        let (keys, _) = bucket(&store, vec![plain(a, 1), plain(b, 2)]).await;
        census(
            &store,
            &keys,
            &CensusParams {
                what_if: true,
                ..params(1)
            },
        )
        .await
        .expect("census")
    }

    #[tokio::test]
    async fn shared_boundary_key_in_exact_mode_is_overlap() {
        let c = boundary_exact(100, 100).await;
        assert_eq!(c.exact_blocks, 2);
        assert_eq!(c.exact_decoded_blocks, 2);
        assert_eq!(c.classification.reason(Reason::Overlap).blocks, 2);
        assert_eq!(c.overlap_cross_check_mismatches, Some(0));
        // Four GETs: ts and stream_ref pages of each decoded block.
        assert_eq!(c.exact_cost.requests, 4);

        let c = boundary_exact(100, 101).await;
        assert_eq!(c.exact_blocks, 2);
        assert_eq!(c.classification.copyable.blocks, 2);
        assert_eq!(c.overlap_cross_check_mismatches, Some(0));
    }

    #[tokio::test]
    async fn share_counts_rows_not_blocks() {
        let s = streams_by_id(2);
        let store = MemoryStore::new();
        let (keys, _) = bucket(
            &store,
            vec![
                plain(rows(s[0], 0..2000), 1),
                plain(rows(s[1], 0..10), 2),
                plain(rows(s[1], 5..15), 3),
            ],
        )
        .await;
        let c = census(&store, &keys, &params(1)).await.expect("census");
        assert_eq!(c.classification.copyable.blocks, 1);
        assert_eq!(c.classification.total.blocks, 3);
        assert_eq!(c.classification.copyable_row_share(), 2000.0 / 2020.0);
    }

    #[tokio::test]
    async fn shared_dictionary_pulls_in_its_group() {
        // Input A has two blocks in one row group sharing a dictionary; B
        // overlaps only the second, so the first fails (e).
        let s = streams_by_id(2);
        let cfg = RlogConfig {
            block_target_records: 1100,
            ..RlogConfig::default()
        };
        // 300 long distinct values repeated across both blocks store smaller
        // on one row-group dictionary than on per-block pages.
        let keyed = |st: u32| -> Vec<LogRecord> {
            (0..1100)
                .map(|t| {
                    let v = AttrValue::Str(
                        blake3::hash(&(t % 300i64).to_le_bytes())
                            .to_hex()
                            .to_string(),
                    );
                    record(st, t, vec![("k".into(), v)])
                })
                .collect()
        };
        let mut a = keyed(s[0]);
        a.extend(keyed(s[1]));
        let store = MemoryStore::new();
        let (keys, objects) = bucket(
            &store,
            vec![encode(cfg, 1, a), plain(rows(s[1], 50..60), 2)],
        )
        .await;
        let f = footer::open(&objects[0]).expect("footer");
        let pd = f.section(kind::PAGE_DIR).expect("page dir");
        let raw = decode_section(
            &objects[0][pd.offset as usize..(pd.offset + pd.len) as usize],
            pd,
            &RlogConfig::default(),
        )
        .expect("decode");
        let dir = PageDir::decode(&raw).expect("page dir");
        assert!(
            dir.groups
                .iter()
                .flat_map(|g| &g.chunks)
                .any(|c| c.dict_page().is_some()),
            "fixture must carry a shared dictionary page"
        );
        let c = census(&store, &keys, &params(1)).await.expect("census");
        assert_eq!(c.classification.reason(Reason::Overlap).blocks, 2);
        let shared = c.classification.reason(Reason::SharedDict);
        assert_eq!((shared.blocks, shared.rows), (1, 1100));
        assert_eq!(c.classification.copyable, Tally::default());
    }

    #[tokio::test]
    async fn metadata_and_exact_agree_with_all_rows() {
        // The highest identity is kept for one extra input, so its block has
        // no partner and stays copyable.
        let s = streams_by_id(7);
        let small_blocks = RlogConfig {
            block_target_records: 128,
            ..RlogConfig::default()
        };
        let mut objects = Vec::new();
        for i in 0..5u64 {
            let mut recs = Vec::new();
            for (k, st) in s.iter().take(6).enumerate() {
                if (k as u64 + i).is_multiple_of(3) {
                    continue;
                }
                let base = (i as i64) * 400 + (k as i64) * 37;
                recs.extend(rows(*st, (0..300).map(|j| base + j * 3)));
            }
            objects.push(encode(small_blocks, i + 1, recs));
        }
        objects.push(plain(rows(s[6], 0..2000), 6));
        let store = MemoryStore::new();
        let (keys, _) = bucket(&store, objects).await;
        let c = census(
            &store,
            &keys,
            &CensusParams {
                what_if: true,
                ..params(1)
            },
        )
        .await
        .expect("census");
        assert_eq!(c.overlap_cross_check_mismatches, Some(0));
        assert!(c.exact_blocks > 0, "fixture must exercise exact mode");
        assert!(c.classification.reason(Reason::Overlap).blocks > 0);
        assert!(c.classification.copyable.blocks > 0);
        assert_eq!(c.what_if_cost.requests, 6);
    }

    #[tokio::test]
    async fn what_if_tables_on_disjoint_windows() {
        // Stream s0 in two inputs 30 s apart; s1 once, overlapping nothing.
        let s = streams_by_id(2);
        let sec = 1_000_000_000i64;
        let store = MemoryStore::new();
        let (keys, _) = bucket(
            &store,
            vec![
                plain(rows(s[0], (0..300).map(|i| i * sec / 100)), 1),
                plain(rows(s[0], (0..300).map(|i| 30 * sec + i * sec / 100)), 2),
                plain(rows(s[1], (0..100).map(|i| i * sec / 100)), 3),
            ],
        )
        .await;
        let c = census(
            &store,
            &keys,
            &CensusParams {
                what_if: true,
                ..params(1)
            },
        )
        .await
        .expect("census");
        let w = c.what_if.expect("what_if");
        let as_written = &w.chunk_windows[0];
        assert_eq!(as_written.chunks, 3);
        assert_eq!(as_written.total_rows, 700);
        assert_eq!(
            as_written.copyable_rows,
            vec![(64, 700), (256, 600), (1024, 0), (4096, 0)]
        );
        // A 60 s window joins both s0 inputs into one chunk.
        let w60 = &w.chunk_windows[3];
        assert_eq!(w60.window_ns, Some(60 * sec));
        assert_eq!(w60.chunks, 2);
        assert_eq!(w60.share(256), Some(600.0 / 700.0));
        // Inputs 1 and 3 meet in time, input 2 does not: two slices.
        assert_eq!(w.relaxed.slices, 2);
        assert_eq!(w.relaxed.classification.copyable.rows, 700);
        assert_eq!(w.relaxed.streams, 2);
        // Today one 8192-row block holds every stream; relaxed keeps three
        // blocks, two of them s0's.
        assert_eq!(w.relaxed.today.blocks_p99, 1);
        assert_eq!(w.relaxed.relaxed.blocks_p99, 2);
        assert_eq!(w.relaxed.relaxed.blocks_median, 1);
    }

    async fn stream_order_of(objects: Vec<Vec<u8>>) -> StreamOrder {
        let store = MemoryStore::new();
        let (keys, _) = bucket(&store, objects).await;
        stream_order_at(&store, &keys).await
    }

    async fn stream_order_at(store: &MemoryStore, keys: &[String]) -> StreamOrder {
        let c = census(
            store,
            keys,
            &CensusParams {
                what_if: true,
                ..params(1)
            },
        )
        .await
        .expect("census");
        c.what_if.expect("what_if").stream_order
    }

    #[tokio::test]
    async fn stream_order_in_order_inputs_have_none_out_of_order() {
        let s = streams_by_id(2);
        let mut a = rows(s[0], 0..100);
        a.extend(rows(s[1], 0..100));
        let mut b = rows(s[0], 100..200);
        b.extend(rows(s[1], 100..200));
        let o = stream_order_of(vec![plain(a, 1), plain(b, 2)]).await;
        assert_eq!(
            o,
            StreamOrder {
                rows: 400,
                streams: 2,
                ..StreamOrder::default()
            }
        );
        assert_eq!(o.out_of_order_row_share(), 0.0);
    }

    #[tokio::test]
    async fn stream_order_counts_rows_below_an_earlier_inputs_maximum() {
        // s0 reaches 999 in input 0; input 1 holds only s1; input 2 brings 30
        // s0 rows at 900..930, two inputs after the maximum was set.
        let s = streams_by_id(2);
        let o = stream_order_of(vec![
            plain(rows(s[0], 0..1000), 1),
            plain(rows(s[1], 2000..3000), 2),
            plain(rows(s[0], 900..930), 3),
        ])
        .await;
        assert_eq!(o.rows, 2030);
        assert_eq!(o.out_of_order_rows, 30);
        assert_eq!(o.out_of_order_row_share(), 30.0 / 2030.0);
        assert_eq!(o.streams, 2);
        assert_eq!(o.streams_out_of_order, 1);
        assert_eq!(o.max_stream_out_of_order_rows, 30);
        assert_eq!(o.max_displacement_inputs, 2);
        assert_eq!(o.footer_out_of_order_inputs, vec![2]);
    }

    #[tokio::test]
    async fn stream_order_displacement_reaches_the_earliest_larger_input() {
        // Input 1 raises s0's maximum to 199 after input 0 reached 99; input 2
        // brings s0 rows at 50..60. Input 0 already carried rows above 50, so
        // an ordered merge reaches back 2 inputs, not 1.
        let s = streams_by_id(1);
        let o = stream_order_of(vec![
            plain(rows(s[0], 0..100), 1),
            plain(rows(s[0], 100..200), 2),
            plain(rows(s[0], 50..60), 3),
        ])
        .await;
        assert_eq!(o.out_of_order_rows, 10);
        assert_eq!(o.max_displacement_inputs, 2);
        // A row above input 0's maximum but below input 1's reaches back 1.
        let o = stream_order_of(vec![
            plain(rows(s[0], 0..100), 1),
            plain(rows(s[0], 100..200), 2),
            plain(rows(s[0], 150..160), 3),
        ])
        .await;
        assert_eq!(o.out_of_order_rows, 10);
        assert_eq!(o.max_displacement_inputs, 1);
    }

    #[tokio::test]
    async fn stream_order_equal_ts_across_inputs_is_in_order() {
        // Input 0 ends at ts 100 and input 1 starts at ts 100.
        let s = streams_by_id(1);
        let o = stream_order_of(vec![
            plain(rows(s[0], 0..=100), 1),
            plain(rows(s[0], 100..200), 2),
        ])
        .await;
        assert_eq!(o.rows, 201);
        assert_eq!(o.out_of_order_rows, 0);
        assert_eq!(o.max_displacement_inputs, 0);
        assert!(o.footer_out_of_order_inputs.is_empty());
    }

    #[tokio::test]
    async fn stream_order_counts_only_the_disordered_stream() {
        let s = streams_by_id(2);
        let mut a = rows(s[0], 0..100);
        a.extend(rows(s[1], 0..100));
        let mut b = rows(s[0], 50..60);
        b.extend(rows(s[1], 100..200));
        let o = stream_order_of(vec![plain(a, 1), plain(b, 2)]).await;
        assert_eq!(o.out_of_order_rows, 10);
        assert_eq!(o.streams, 2);
        assert_eq!(o.streams_out_of_order, 1);
        assert_eq!(o.max_stream_out_of_order_rows, 10);
        assert_eq!(o.max_displacement_inputs, 1);
    }

    #[tokio::test]
    async fn stream_order_keys_the_maximum_by_global_stream() {
        // Input 0 holds s0 (local ref 0) late and s1 (local ref 1) early;
        // input 1 holds only s1, at local ref 0, after s1's maximum but before
        // s0's. Keyed by identity nothing is out of order.
        let s = streams_by_id(2);
        let mut a = rows(s[0], 5000..5100);
        a.extend(rows(s[1], 0..100));
        let o = stream_order_of(vec![plain(a, 1), plain(rows(s[1], 200..300), 2)]).await;
        assert_eq!(o.rows, 300);
        assert_eq!(o.out_of_order_rows, 0);
        assert_eq!(o.streams, 2);
        // The footers do meet: input 1's min 200 is below input 0's max 5099.
        assert_eq!(o.footer_out_of_order_inputs, vec![1]);
    }

    #[tokio::test]
    async fn stream_order_walks_inputs_in_the_order_given() {
        // Stored under in/0000 (ts 0..100) and in/0001 (ts 500..600), given in
        // the reverse order: in/0001 is read first, so all of in/0000's rows
        // fall below the maximum.
        let s = streams_by_id(1);
        let store = MemoryStore::new();
        let (keys, _) = bucket(
            &store,
            vec![plain(rows(s[0], 0..100), 1), plain(rows(s[0], 500..600), 2)],
        )
        .await;
        let given = vec![keys[1].clone(), keys[0].clone()];
        let o = stream_order_at(&store, &given).await;
        assert_eq!(o.out_of_order_rows, 100);
        assert_eq!(o.max_displacement_inputs, 1);
        assert_eq!(o.footer_out_of_order_inputs, vec![1]);
        let in_key_order = stream_order_at(&store, &keys).await;
        assert_eq!(in_key_order.out_of_order_rows, 0);
    }

    #[tokio::test]
    async fn stream_order_footer_check_flags_exactly_the_overlapping_input() {
        // Rows are in order per stream, but input 1's s1 starts below input
        // 0's s0 maximum, so its footer range meets input 0's.
        let s = streams_by_id(2);
        let o = stream_order_of(vec![
            plain(rows(s[0], 0..100), 1),
            plain(rows(s[1], 50..150), 2),
            plain(rows(s[0], 200..300), 3),
        ])
        .await;
        assert_eq!(o.out_of_order_rows, 0);
        assert_eq!(o.footer_out_of_order_inputs, vec![1]);
    }

    #[test]
    fn nearest_rank_percentiles() {
        let v: Vec<u64> = (1..=100).collect();
        assert_eq!(nearest_rank(&v, 50), 50);
        assert_eq!(nearest_rank(&v, 99), 99);
        assert_eq!(nearest_rank(&[10, 20, 30], 50), 20);
        let ten: Vec<u64> = (1..=10).collect();
        assert_eq!(nearest_rank(&ten, 99), 10);
        assert_eq!(nearest_rank(&[7], 99), 7);
        assert_eq!(nearest_rank(&[], 50), 0);
    }
}
