//! What the ADR-4146 series index costs on one metrics part, and what
//! cheaper object-routing forms would cost (issue #4146).
//!
//! [`analyze`] takes a part's data objects, each with its series as
//! `(skey, sorted pair key8s)`, numbers them in the fold's part order and
//! reports the series and class counts, the class shapes, and the bytes of
//! today's three fields (`series_label`, `series_class`, `class_objects`),
//! numbered and encoded as the fold's series-index build does. Beside them
//! it encodes four candidate routing forms, decodes each one back, and
//! reports the objects each routes every series to.
//!
//! Objects mode ([`run_objects`]) reads a downloaded part one object at a
//! time ([`load_part_series`]) and analyzes it with [`analyze_part`], which
//! encodes `class_objects` one leaf at a time; [`analyze`] runs the same
//! analysis. [`ObjectsPath::WholeLoad`] keeps the earlier analysis, which
//! holds every object's series list and every `class_objects` entry at
//! once, for comparison; both give the same report.
//!
//! A list holding an L0 object is analysed as before: its L0 objects in
//! (shard, writer id, epoch, seq) order with the hour taken as 0, its L1
//! objects skipped. A list with no L0 object is a compacted part: its L1
//! objects are all loaded and numbered in the fold's part order, each
//! ordered by the ingest hour, shard, input-set hash prefix and part index
//! its key carries ([`listed_part_order`]). Before any object is read, such
//! a list is refused when a key is not an L1 part key or when two objects
//! have equal orders, and leaf reads refuse it outright.
//!
//! Given named statements of a `holders.json` written for the same part
//! (the bin's `--leaf-read-holders` and `--leaf-read-statements`),
//! [`run_objects_reads`] adds what reading the index costs each statement
//! per candidate and pass, computed from the bytes the analysis encodes
//! plus (d)'s modelled offset table of 4 B per chunk, which is not encoded,
//! and where each candidate's decoded answers route it ([`LeafReadReport`]).
//! The passes: today `series_label`, `series_class`, `class_objects`; (a)
//! `series_label`, `min_max_table`; (b) `series_label`, `series_class`,
//! `class_postings`; (c) `series_label`, `series_postings`; (d)
//! `series_label`, `series_rank`, `diff_model_chunks`. Each pass counts
//! `on_object` bytes, what ranged GETs of the stored index objects return
//! (for (a)'s table and (d)'s chunks, under the layout the tool models),
//! and `decompressed` bytes, the decoded frames' declared uncompressed
//! lengths. Routes are judged on the resolved set: the objects whose listed
//! event range overlaps the statement's window and that hold a series of
//! its metric. A holders.json of another part is refused: its `objects_l0`
//! or `objects_l1` differs from the objects list's L0 or L1 count, or, when
//! the list has no L1 object, a statement's `named_in_window` differs from
//! the tool's `resolved_objects`.
//!
//! [`predict_classes`] is the batching model: the classes the Remote Write
//! lane's sender batching implies with one request in flight per sender and
//! one flush per batch slice, with no ingest. [`drive_synthetic`] drives a
//! scaled cardinality stream through the real ingest flush path into a
//! [`MemoryStore`], folds it with the series index on, and returns the part's
//! objects and the fold's own over-cap figures.
//!
//! Gap entropy and the bytes of candidates (b), (c) and (d) depend on how
//! flushes cut the stream, so figures measured on a synthetic run do not
//! carry over to a part ingested on S3.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Range;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ravel_catalog::{
    Catalog, CatalogConfig, KEY_INDEX_LEAF_FORMAT_VERSION_3, KEY_INDEX_SET_PROBE_MAX_RUNS,
    KeyIndexEntryKind, KeyIndexKeyAnswer, KeyIndexLeafEncodeError, KeyIndexLeafEntry,
    KeyIndexLeafInput, KeyIndexLeafLimits, KeyIndexLeafRequest, KeyIndexPostingEntry,
    KeyIndexPostingLeafInput, KeyIndexPostingSetAnswer, KeyIndexSetAnswer, KeyIndexSlice,
    METRICS_CLASS_OBJECTS_FIELD, METRICS_SERIES_CLASS_FIELD, METRICS_SERIES_LABEL_FIELD,
    RefoldRequest, SERIES_LABEL_METRIC_NAME, SeriesIndexOverCapPart, encode_key_index_leaf,
    encode_key_index_posting_leaf, encoded_entry_len, plan_key_index_leaf_set,
    restamp_key_index_leaf_version, select_key_index_slice, series_label_pair_key8,
    split_key_index_entries, split_key_index_postings, verify_key_index_leaf,
};
use ravel_codec::key_idx::{Key8, KeyType, key8_i64, key8_id16};
use ravel_commit::keys::{parse_data_key, parse_l1_part_key};
use ravel_ingest::{Clock, IngestConfig, IngestPoint, IngestRouter, PendingAckBudget, WriteMode};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, list_all};
use ravel_proto::catalog::v1::SnapshotKeyIndexLeafRef;
use ravel_segment::{ReaderLimits, decode_catalog_v5, open_from_full};
use ravel_types::{CommitToken, Signal, TenantHash, TenantId, shard_for};
use serde::{Deserialize, Serialize};

use crate::metrics_gen::Generator;
use crate::metrics_holders::{FetchWindow, ListedObject, is_log};
use crate::metrics_ingest::{
    GeneratedStream, LaneError, LogicalPoint, Producer, Receiver, SampleBatches, ingest_point,
    series_shard,
};
use crate::metrics_workload::{Profile, WorkloadFile};
use crate::promql_corpus::selector_matches;

/// The tenant every synthetic run and [`predict_classes`] compute series ids
/// under; a series' ingest shard depends on it.
pub const SYNTHETIC_TENANT: &str = "metricsbench-series-classes";

/// The ingest hour the synthetic run's clock starts in (2026-03-23T00:00Z),
/// one second into it, so a run shorter than 59 minutes folds into one part.
pub const SYNTHETIC_BASE_HOUR: u32 = 492_840;

/// Classes per chunk of the candidate (d) model; each chunk starts with a
/// keyframe.
pub const DIFF_MODEL_KEYFRAME_EVERY: usize = 64;

/// The zstd level candidate (d) compresses each chunk at.
pub const DIFF_MODEL_ZSTD_LEVEL: i32 = 3;

/// The manifest the synthetic stream scales.
const WORKLOAD_JSON: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../benchmarks/metrics/workload.json"
));

const NS_PER_HOUR: i64 = 3_600 * 1_000_000_000;

/// Everything this module can fail on.
#[derive(Debug, thiserror::Error)]
pub enum SeriesClassError {
    #[error(transparent)]
    Lane(#[from] LaneError),
    #[error("synthetic configuration: {0}")]
    Config(String),
    #[error("ingest: {0}")]
    Ingest(String),
    #[error("object store: {0}")]
    Store(String),
    #[error("fold: {0}")]
    Fold(String),
    #[error("object {key}: {detail}")]
    Object { key: String, detail: String },
    #[error("leaf encode: {0}")]
    Encode(String),
    /// A holders file or a named statement leaf reads cannot take.
    #[error("leaf reads: {0}")]
    LeafRead(String),
}

fn encode_error(e: impl std::fmt::Display) -> SeriesClassError {
    SeriesClassError::Encode(e.to_string())
}

impl From<KeyIndexLeafEncodeError> for SeriesClassError {
    fn from(e: KeyIndexLeafEncodeError) -> Self {
        encode_error(e)
    }
}

/// The part order of an L0 entry: the fold sorts a part's entries by
/// `(ingest_hour_bucket, shard, writer_id, writer_epoch, writer_seq)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct ObjectOrder {
    pub ingest_hour_bucket: u32,
    pub shard: u32,
    pub writer_id: [u8; 16],
    pub epoch: u64,
    pub seq: u64,
}

/// One data object of the part and its series.
#[derive(Clone, Debug)]
pub struct ObjectSeries {
    pub key: String,
    pub order: ObjectOrder,
    /// `(skey, sorted deduped pair key8s)` per series of its SERIES_IDS.
    pub series: Vec<(u64, Vec<Key8>)>,
}

/// The series of an RSEG object, as the fold's series build reads them: the
/// skey (first 8 `SeriesId` bytes, big-endian) and the key8 of every pair of
/// the stored label set, `__name__` included, sorted and deduped.
pub fn object_series(bytes: &[u8]) -> Result<Vec<(u64, Vec<Key8>)>, String> {
    let limits = ReaderLimits::default();
    let location = open_from_full(bytes, limits).map_err(|e| e.to_string())?;
    let catalog = decode_catalog_v5(&location.footer, bytes, limits).map_err(|e| e.to_string())?;
    catalog
        .iter()
        .map(|decoded| {
            let entry = &decoded.entry;
            let mut pairs = entry
                .labels
                .iter()
                .map(|label| series_label_pair_key8(&label.name, &label.value))
                .collect::<Result<Vec<Key8>, _>>()
                .map_err(|e| format!("label pair: {e}"))?;
            pairs.sort_unstable();
            pairs.dedup();
            Ok((u64::from_be_bytes(key8_id16(&entry.series_id.0)), pairs))
        })
        .collect()
}

/// One object of a [`PartSeries`], at its part ordinal.
#[derive(Clone, Debug, PartialEq)]
pub struct PartObject {
    pub key: String,
    pub shard: u32,
    /// The object's distinct skeys, ascending.
    pub skeys: Vec<u64>,
}

/// One series of a [`PartSeries`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SeriesHolders {
    /// The part ordinals of the objects holding it, ascending.
    pub ordinals: Vec<u64>,
    /// Its pair key8s, ascending.
    pub pairs: Vec<Key8>,
}

/// A part's objects in part order and its series keyed by skey.
#[derive(Clone, Debug, PartialEq)]
pub struct PartSeries {
    pub objects: Vec<PartObject>,
    pub series: BTreeMap<u64, SeriesHolders>,
}

/// Sorts `objects` into part order (by [`ObjectOrder`]) and gathers each
/// series' holders and pairs, as the fold's series build accumulates them.
pub fn part_series(mut objects: Vec<ObjectSeries>) -> PartSeries {
    objects.sort_by(|a, b| a.order.cmp(&b.order).then_with(|| a.key.cmp(&b.key)));
    let mut series: BTreeMap<u64, (BTreeSet<u64>, BTreeSet<Key8>)> = BTreeMap::new();
    let mut part_objects = Vec::with_capacity(objects.len());
    for (ordinal, object) in objects.into_iter().enumerate() {
        let mut skeys = Vec::with_capacity(object.series.len());
        for (skey, pairs) in object.series {
            let acc = series.entry(skey).or_default();
            acc.0.insert(ordinal as u64);
            acc.1.extend(pairs);
            skeys.push(skey);
        }
        skeys.sort_unstable();
        skeys.dedup();
        part_objects.push(PartObject {
            key: object.key,
            shard: object.order.shard,
            skeys,
        });
    }
    PartSeries {
        objects: part_objects,
        series: series
            .into_iter()
            .map(|(skey, (ordinals, pairs))| {
                (
                    skey,
                    SeriesHolders {
                        ordinals: ordinals.into_iter().collect(),
                        pairs: pairs.into_iter().collect(),
                    },
                )
            })
            .collect(),
    }
}

/// The classes of a part: distinct holder sets, numbered in ascending order
/// of their smallest member skey.
#[derive(Clone, Debug)]
pub struct Classes {
    /// Each series' class, in skey order (the order of `PartSeries::series`).
    pub class_of: Vec<u64>,
    /// Each class's ordinal list, by class number.
    pub lists: Vec<Vec<u64>>,
    /// Each class's series count, by class number.
    pub sizes: Vec<u64>,
}

/// The classes of a part as [`Classes`] numbers them, each list borrowed
/// from its first member series' ordinals instead of copied.
#[derive(Clone, Debug)]
pub struct ClassLists<'a> {
    /// Each series' class, in skey order (the order of `PartSeries::series`).
    pub class_of: Vec<u64>,
    /// Each class's ordinal list, by class number.
    pub lists: Vec<&'a [u64]>,
    /// Each class's series count, by class number.
    pub sizes: Vec<u64>,
}

/// Numbers the classes of `part` as [`classes`] does, borrowing each list.
pub fn class_lists(part: &PartSeries) -> ClassLists<'_> {
    let mut class_of_set: HashMap<&[u64], u64> = HashMap::new();
    let mut lists: Vec<&[u64]> = Vec::new();
    let mut sizes: Vec<u64> = Vec::new();
    let mut class_of = Vec::with_capacity(part.series.len());
    for holders in part.series.values() {
        let class = match class_of_set.get(holders.ordinals.as_slice()) {
            Some(&class) => class,
            None => {
                let class = lists.len() as u64;
                class_of_set.insert(holders.ordinals.as_slice(), class);
                lists.push(holders.ordinals.as_slice());
                sizes.push(0);
                class
            }
        };
        sizes[class as usize] += 1;
        class_of.push(class);
    }
    ClassLists {
        class_of,
        lists,
        sizes,
    }
}

/// Numbers the classes of `part` as the fold's `series_index_entries` does.
pub fn classes(part: &PartSeries) -> Classes {
    let borrowed = class_lists(part);
    Classes {
        class_of: borrowed.class_of,
        lists: borrowed.lists.iter().map(|list| list.to_vec()).collect(),
        sizes: borrowed.sizes,
    }
}

/// One field's encoded leaves.
#[derive(Clone, Debug, Default)]
pub struct EncodedField {
    pub leaves: Vec<Vec<u8>>,
    /// The leaves' encoded bytes, summed.
    pub bytes: u64,
    /// The leaves' decompressed bodies, summed (each frame's declared
    /// `uncompressed_len`, as `verify_key_index_leaf` reads it).
    pub decompressed_bytes: u64,
    /// Posting values for a posting field, entries for a kind-0 field.
    pub pairs: u64,
}

/// One field's cost, as the report carries it.
#[derive(Clone, Debug, Serialize)]
pub struct FieldCost {
    /// Encoded leaf bytes, summed over the field's leaves.
    pub bytes: u64,
    /// Decompressed body bytes, summed over the field's leaves.
    pub decompressed_bytes: u64,
    /// Posting values for `series_label` and `series_class`, entries for
    /// `class_objects`: the fold's `field_pairs`.
    pub pairs: u64,
    pub leaves: u64,
}

impl From<&EncodedField> for FieldCost {
    fn from(field: &EncodedField) -> Self {
        FieldCost {
            bytes: field.bytes,
            decompressed_bytes: field.decompressed_bytes,
            pairs: field.pairs,
            leaves: field.leaves.len() as u64,
        }
    }
}

fn leaf_limits() -> KeyIndexLeafLimits {
    KeyIndexLeafLimits::default()
}

/// The tenant hash and part BLAKE3 written into each leaf header. Both are
/// fixed-width header fields, so their values do not change a leaf's size.
const HEADER_TENANT: TenantHash = TenantHash([0u8; 16]);
const HEADER_PART: [u8; 32] = [0u8; 32];

fn summarize(
    leaves: Vec<Vec<u8>>,
    pairs: u64,
    limits: &KeyIndexLeafLimits,
) -> Result<EncodedField, SeriesClassError> {
    let mut decompressed_bytes = 0u64;
    for leaf in &leaves {
        decompressed_bytes += verify_key_index_leaf(leaf, limits)
            .map_err(encode_error)?
            .body_uncompressed_len;
    }
    Ok(EncodedField {
        bytes: leaves.iter().map(|l| l.len() as u64).sum(),
        decompressed_bytes,
        pairs,
        leaves,
    })
}

/// Slices and encodes `postings` (sorted ascending by key8, one per key) as
/// version-3 posting leaves of `field`, as the fold encodes `series_label`
/// and `series_class`. `field` must be a posting field.
pub fn encode_posting_field(
    field: &str,
    key_type: KeyType,
    postings: &[KeyIndexPostingEntry],
    part_entry_count: u64,
) -> Result<EncodedField, SeriesClassError> {
    encode_posting_field_at(field, key_type, postings, part_entry_count, &leaf_limits())
}

/// [`encode_posting_field`] at the body ceiling `limits` gives.
pub fn encode_posting_field_at(
    field: &str,
    key_type: KeyType,
    postings: &[KeyIndexPostingEntry],
    part_entry_count: u64,
    limits: &KeyIndexLeafLimits,
) -> Result<EncodedField, SeriesClassError> {
    let mut leaves = Vec::new();
    for slice in split_key_index_postings(postings, limits.max_body_bytes).map_err(encode_error)? {
        let leaf = encode_key_index_posting_leaf(
            &KeyIndexPostingLeafInput {
                tenant_hash: HEADER_TENANT,
                signal: Signal::Metrics,
                part_blake3: HEADER_PART,
                part_entry_count,
                field,
                key_type,
                key8_lo: slice.key8_lo,
                key8_hi: slice.key8_hi,
                uncovered_entry_ordinals: &[],
                postings: &postings[slice.entries],
            },
            limits,
        )
        .map_err(encode_error)?;
        leaves.push(leaf.bytes);
    }
    let pairs = postings.iter().map(|p| p.values.len() as u64).sum();
    summarize(leaves, pairs, limits)
}

/// One `class_objects` leaf of `entries` (one slice's share, sorted by
/// `(key8, entry_ordinal)`), encoded as the fold does: kind 0, restamped to
/// version 3.
fn encode_class_objects_leaf(
    entries: &[KeyIndexLeafEntry],
    key8_lo: u64,
    key8_hi: u64,
    part_entry_count: u64,
    limits: &KeyIndexLeafLimits,
) -> Result<Vec<u8>, SeriesClassError> {
    let leaf = encode_key_index_leaf(
        &KeyIndexLeafInput {
            tenant_hash: HEADER_TENANT,
            signal: Signal::Metrics,
            part_blake3: HEADER_PART,
            part_entry_count,
            field: METRICS_CLASS_OBJECTS_FIELD,
            key_type: KeyType::I64,
            key8_lo,
            key8_hi,
            uncovered_entry_ordinals: &[],
            entries,
        },
        limits,
    )
    .map_err(encode_error)?;
    let restamped = restamp_key_index_leaf_version(&leaf.bytes, KEY_INDEX_LEAF_FORMAT_VERSION_3)
        .map_err(encode_error)?;
    Ok(restamped.bytes)
}

/// Encodes `class_objects` (sorted by `(key8, entry_ordinal)`) as the fold
/// does: kind-0 leaves, restamped to version 3.
fn encode_class_objects(
    entries: &[KeyIndexLeafEntry],
    part_entry_count: u64,
    limits: &KeyIndexLeafLimits,
) -> Result<EncodedField, SeriesClassError> {
    let mut leaves = Vec::new();
    for slice in split_key_index_entries(entries, limits.max_body_bytes).map_err(encode_error)? {
        leaves.push(encode_class_objects_leaf(
            &entries[slice.entries],
            slice.key8_lo,
            slice.key8_hi,
            part_entry_count,
            limits,
        )?);
    }
    summarize(leaves, entries.len() as u64, limits)
}

/// Splits a `(key8, entry_ordinal)`-sorted entry stream, delivered as whole
/// `key8` runs, into the slices [`split_key_index_entries`] cuts from the
/// whole list, while holding one window of entries at a time. A window holds
/// whole runs, appended until its body (by [`encoded_entry_len`]) passes
/// `max_body_bytes`, so it ends on the first run that does not fit; it is
/// split with [`split_key_index_entries`]; if it holds the stream's last
/// run every slice is emitted, otherwise only the first; each emitted
/// slice's `key8_lo` is the previous emitted `key8_hi` plus one (0 for the
/// first), its entry range counts from the stream's start, and the next
/// window starts at the emitted slice's end. One run alone over the ceiling
/// is [`KeyIndexLeafEncodeError::BodyOverCeiling`], as the whole-list split
/// reports it. `emit` receives each slice with its entries.
fn split_windowed<R, E>(
    runs: R,
    max_body_bytes: u64,
    mut emit: impl FnMut(&[KeyIndexLeafEntry], KeyIndexSlice) -> Result<(), E>,
) -> Result<(), E>
where
    R: Iterator,
    R::Item: IntoIterator<Item = KeyIndexLeafEntry>,
    E: From<KeyIndexLeafEncodeError>,
{
    let mut runs = runs.peekable();
    let mut window: Vec<KeyIndexLeafEntry> = Vec::new();
    let mut window_body = 0u64;
    let mut base = 0usize;
    let mut next_lo = 0u64;
    loop {
        while window_body <= max_body_bytes {
            let Some(run) = runs.next() else {
                break;
            };
            for entry in run {
                window_body = window_body.saturating_add(encoded_entry_len(&entry));
                window.push(entry);
            }
        }
        let holds_last = runs.peek().is_none();
        let slices = split_key_index_entries(&window, max_body_bytes)?;
        let emitted = if holds_last { slices.len() } else { 1 };
        let mut end = 0usize;
        for slice in slices.into_iter().take(emitted) {
            end = slice.entries.end;
            emit(
                &window[slice.entries.clone()],
                KeyIndexSlice {
                    key8_lo: next_lo,
                    key8_hi: slice.key8_hi,
                    entries: base + slice.entries.start..base + slice.entries.end,
                },
            )?;
            next_lo = slice.key8_hi.wrapping_add(1);
        }
        if holds_last {
            return Ok(());
        }
        window_body -= window[..end].iter().map(encoded_entry_len).sum::<u64>();
        window.drain(..end);
        base += end;
    }
}

/// The slices [`split_windowed`] emits for `entries`, sorted and unique by
/// `(key8, entry_ordinal)`: the routine `class_objects` is encoded with,
/// fed from a list instead of from class lists. They equal
/// [`split_key_index_entries`]`(entries, max_body_bytes)`, errors included;
/// an unsorted list gets that function's own refusal.
pub fn windowed_entry_slices(
    entries: &[KeyIndexLeafEntry],
    max_body_bytes: u64,
) -> Result<Vec<KeyIndexSlice>, KeyIndexLeafEncodeError> {
    if entries
        .windows(2)
        .any(|w| (w[0].key8, w[0].entry_ordinal) >= (w[1].key8, w[1].entry_ordinal))
    {
        return split_key_index_entries(entries, max_body_bytes);
    }
    let mut slices = Vec::new();
    split_windowed(
        entries
            .chunk_by(|a, b| a.key8 == b.key8)
            .map(|run| run.iter().cloned()),
        max_body_bytes,
        |_, slice| {
            slices.push(slice);
            Ok::<(), KeyIndexLeafEncodeError>(())
        },
    )?;
    Ok(slices)
}

/// `class_objects` of `lists` encoded as [`today_fields_at`] encodes it,
/// generated in `(key8, entry_ordinal)` order and encoded one leaf at a time
/// by [`split_windowed`], so at most one window of entries exists at once.
fn encode_class_objects_windowed(
    lists: &[&[u64]],
    part_entry_count: u64,
    limits: &KeyIndexLeafLimits,
) -> Result<EncodedField, SeriesClassError> {
    let runs = lists.iter().enumerate().map(|(class, list)| {
        list.iter().map(move |&entry_ordinal| KeyIndexLeafEntry {
            key8: key8_i64(class as i64),
            entry_ordinal,
            blocks: vec![0],
        })
    });
    let mut field = EncodedField::default();
    split_windowed(runs, limits.max_body_bytes, |entries, slice| {
        let leaf = encode_class_objects_leaf(
            entries,
            slice.key8_lo,
            slice.key8_hi,
            part_entry_count,
            limits,
        )?;
        field.decompressed_bytes += verify_key_index_leaf(&leaf, limits)
            .map_err(encode_error)?
            .body_uncompressed_len;
        field.bytes += leaf.len() as u64;
        field.pairs += entries.len() as u64;
        field.leaves.push(leaf);
        Ok::<(), SeriesClassError>(())
    })?;
    Ok(field)
}

/// The `series_class` postings of `part`: each skey to its class, with the
/// class numbers `class_number` gives.
fn series_class_postings(
    part: &PartSeries,
    class_of: &[u64],
    class_number: impl Fn(u64) -> u64,
) -> Vec<KeyIndexPostingEntry> {
    part.series
        .keys()
        .zip(class_of)
        .map(|(skey, &class)| KeyIndexPostingEntry {
            key8: skey.to_be_bytes(),
            values: vec![class_number(class)],
        })
        .collect()
}

/// Today's three fields of a part, encoded as the fold encodes them.
#[derive(Clone, Debug)]
pub struct TodayLeaves {
    pub series_label: EncodedField,
    pub series_class: EncodedField,
    pub class_objects: EncodedField,
}

/// Encodes today's three fields of `part` exactly as the fold's
/// `series_index_entries` and `encode_series_index` do when the fold read
/// every entry: the leaves list no uncovered entry ordinals, where the fold
/// lists the entries it could not read.
pub fn today_fields(part: &PartSeries, classes: &Classes) -> Result<TodayLeaves, SeriesClassError> {
    today_fields_at(part, classes, &leaf_limits())
}

/// The `series_label` postings of `part`: each pair key8 to the ascending
/// skeys of the series carrying it.
fn series_label_postings(part: &PartSeries) -> Vec<KeyIndexPostingEntry> {
    let mut pair_postings: BTreeMap<Key8, Vec<u64>> = BTreeMap::new();
    for (skey, holders) in &part.series {
        for pair in &holders.pairs {
            pair_postings.entry(*pair).or_default().push(*skey);
        }
    }
    pair_postings
        .into_iter()
        .map(|(key8, values)| KeyIndexPostingEntry { key8, values })
        .collect()
}

/// [`today_fields`] at the body ceiling `limits` gives. It builds and sorts
/// every `class_objects` entry at once.
pub fn today_fields_at(
    part: &PartSeries,
    classes: &Classes,
    limits: &KeyIndexLeafLimits,
) -> Result<TodayLeaves, SeriesClassError> {
    let part_entry_count = part.objects.len() as u64;
    let series_label = series_label_postings(part);
    let series_class = series_class_postings(part, &classes.class_of, |c| c);
    let mut class_objects: Vec<KeyIndexLeafEntry> = classes
        .lists
        .iter()
        .enumerate()
        .flat_map(|(class, list)| {
            list.iter().map(move |&entry_ordinal| KeyIndexLeafEntry {
                key8: key8_i64(class as i64),
                entry_ordinal,
                blocks: vec![0],
            })
        })
        .collect();
    class_objects.sort_by_key(|e| (e.key8, e.entry_ordinal));
    Ok(TodayLeaves {
        series_label: encode_posting_field_at(
            METRICS_SERIES_LABEL_FIELD,
            KeyType::Bytes,
            &series_label,
            part_entry_count,
            limits,
        )?,
        series_class: encode_posting_field_at(
            METRICS_SERIES_CLASS_FIELD,
            KeyType::Id16,
            &series_class,
            part_entry_count,
            limits,
        )?,
        class_objects: encode_class_objects(&class_objects, part_entry_count, limits)?,
    })
}

/// [`today_fields_at`] with `class_objects` encoded one leaf at a time: its
/// entries are generated in `(key8, entry_ordinal)` order from `classes`'
/// lists one window at a time (see [`windowed_entry_slices`]), so at most one
/// window of them exists at once. `series_label` and `series_class` are built and
/// encoded as [`today_fields_at`] builds them. The leaves are the same
/// bytes.
pub fn today_fields_windowed(
    part: &PartSeries,
    classes: &ClassLists<'_>,
    limits: &KeyIndexLeafLimits,
) -> Result<TodayLeaves, SeriesClassError> {
    let part_entry_count = part.objects.len() as u64;
    let series_label = encode_posting_field_at(
        METRICS_SERIES_LABEL_FIELD,
        KeyType::Bytes,
        &series_label_postings(part),
        part_entry_count,
        limits,
    )?;
    let series_class = encode_posting_field_at(
        METRICS_SERIES_CLASS_FIELD,
        KeyType::Id16,
        &series_class_postings(part, &classes.class_of, |c| c),
        part_entry_count,
        limits,
    )?;
    let class_objects = encode_class_objects_windowed(&classes.lists, part_entry_count, limits)?;
    Ok(TodayLeaves {
        series_label,
        series_class,
        class_objects,
    })
}

/// Candidate (b)'s postings: each class to its ascending ordinals, keyed by
/// `key8_i64(class)`.
pub fn class_postings(classes: &Classes) -> Vec<KeyIndexPostingEntry> {
    let mut postings: Vec<KeyIndexPostingEntry> = classes
        .lists
        .iter()
        .enumerate()
        .map(|(class, list)| KeyIndexPostingEntry {
            key8: key8_i64(class as i64),
            values: list.clone(),
        })
        .collect();
    postings.sort_by_key(|p| p.key8);
    postings
}

/// Candidate (c)'s postings: each skey to its ascending ordinals.
pub fn series_postings(part: &PartSeries) -> Vec<KeyIndexPostingEntry> {
    part.series
        .iter()
        .map(|(skey, holders)| KeyIndexPostingEntry {
            key8: skey.to_be_bytes(),
            values: holders.ordinals.clone(),
        })
        .collect()
}

/// Candidate (b)'s field as [`analyze_part`] encodes it: each class of
/// `lists` to its ordinals as kind-1 postings under the field name
/// `series_class`, at the ceiling `limits` gives.
pub fn class_postings_field(
    lists: &[&[u64]],
    part_entry_count: u64,
    limits: &KeyIndexLeafLimits,
) -> Result<EncodedField, SeriesClassError> {
    let mut postings: Vec<KeyIndexPostingEntry> = lists
        .iter()
        .enumerate()
        .map(|(class, list)| KeyIndexPostingEntry {
            key8: key8_i64(class as i64),
            values: list.to_vec(),
        })
        .collect();
    postings.sort_by_key(|p| p.key8);
    encode_posting_field_at(
        METRICS_SERIES_CLASS_FIELD,
        KeyType::I64,
        &postings,
        part_entry_count,
        limits,
    )
}

/// Candidate (c)'s field as [`analyze_part`] encodes it: each skey to its
/// ordinals as kind-1 postings under the field name `series_class`, at the
/// ceiling `limits` gives.
pub fn series_postings_field(
    part: &PartSeries,
    limits: &KeyIndexLeafLimits,
) -> Result<EncodedField, SeriesClassError> {
    encode_posting_field_at(
        METRICS_SERIES_CLASS_FIELD,
        KeyType::Id16,
        &series_postings(part),
        part.objects.len() as u64,
        limits,
    )
}

/// Decodes posting leaves back to key8 to values.
pub fn decode_postings(leaves: &[Vec<u8>]) -> Result<HashMap<Key8, Vec<u64>>, SeriesClassError> {
    decode_postings_at(leaves, &leaf_limits())
}

/// [`decode_postings`] at the body ceiling `limits` gives.
pub fn decode_postings_at(
    leaves: &[Vec<u8>],
    limits: &KeyIndexLeafLimits,
) -> Result<HashMap<Key8, Vec<u64>>, SeriesClassError> {
    let mut out = HashMap::new();
    for leaf in leaves {
        let summary = verify_key_index_leaf(leaf, limits).map_err(encode_error)?;
        for posting in summary.postings {
            out.insert(posting.key8, posting.values);
        }
    }
    Ok(out)
}

fn write_uvarint(out: &mut Vec<u8>, mut value: u64) {
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        if value == 0 {
            out.push(byte);
            return;
        }
        out.push(byte | 0x80);
    }
}

fn read_uvarint(bytes: &[u8], pos: &mut usize) -> Result<u64, String> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let byte = *bytes
            .get(*pos)
            .ok_or_else(|| "model stream truncated inside a uvarint".to_string())?;
        *pos += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err("uvarint longer than 10 bytes".to_string())
}

/// Writes `values` (ascending) as a count and deltas from -1.
fn write_list(out: &mut Vec<u8>, values: &[u64]) {
    write_uvarint(out, values.len() as u64);
    let mut prev = u64::MAX;
    for &value in values {
        write_uvarint(out, value.wrapping_sub(prev));
        prev = value;
    }
}

fn read_list(bytes: &[u8], pos: &mut usize) -> Result<Vec<u64>, String> {
    let n = read_uvarint(bytes, pos)?;
    let mut prev = u64::MAX;
    let mut out = Vec::new();
    for _ in 0..n {
        prev = prev.wrapping_add(read_uvarint(bytes, pos)?);
        out.push(prev);
    }
    Ok(out)
}

/// What candidate (d)'s model writes for a class that has a predecessor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiffEncoding {
    /// Removed and added ordinals: the model.
    Full,
    /// Removed ordinals only: a defective model a test uses to show the
    /// superset check failing.
    OmitAdded,
}

/// Candidate (d), a model encoding, not a format: the classes sorted by
/// ordinal list, each written as a diff from its lexicographic predecessor.
#[derive(Clone, Debug)]
pub struct DiffModel {
    /// Each chunk of [`DIFF_MODEL_KEYFRAME_EVERY`] classes, zstd compressed.
    pub chunks: Vec<Vec<u8>>,
    /// The chunks' uncompressed bytes, summed.
    pub decompressed_bytes: u64,
    /// Each class's position in the sorted order, by class number.
    pub rank_of_class: Vec<u64>,
}

impl DiffModel {
    /// The model's bytes: the compressed chunks plus a 4-byte offset per
    /// chunk.
    pub fn bytes(&self) -> u64 {
        self.chunks.iter().map(|c| c.len() as u64 + 4).sum()
    }
}

/// Encodes `lists` (one ascending ordinal list per class) as candidate (d):
/// classes in lexicographic order of their lists; per class `uvarint
/// predecessor offset` (0 on a keyframe, else 1), then the removed and the
/// added ordinals, each as a count and uvarint deltas from -1; a keyframe
/// writes no removed ordinals and its whole list as added. Each chunk of
/// [`DIFF_MODEL_KEYFRAME_EVERY`] classes starts with a keyframe and is
/// compressed on its own at [`DIFF_MODEL_ZSTD_LEVEL`].
pub fn encode_diff_model<L: AsRef<[u64]>>(
    lists: &[L],
    encoding: DiffEncoding,
) -> Result<DiffModel, SeriesClassError> {
    let mut order: Vec<usize> = (0..lists.len()).collect();
    order.sort_by(|&a, &b| lists[a].as_ref().cmp(lists[b].as_ref()));
    let mut rank_of_class = vec![0u64; lists.len()];
    for (rank, &class) in order.iter().enumerate() {
        rank_of_class[class] = rank as u64;
    }
    let mut chunks = Vec::new();
    let mut decompressed_bytes = 0u64;
    for (chunk_index, chunk) in order.chunks(DIFF_MODEL_KEYFRAME_EVERY).enumerate() {
        let mut raw = Vec::new();
        for (i, &class) in chunk.iter().enumerate() {
            let list = lists[class].as_ref();
            if i == 0 {
                write_uvarint(&mut raw, 0);
                write_list(&mut raw, &[]);
                write_list(&mut raw, list);
                continue;
            }
            let prev: BTreeSet<u64> = lists[order[chunk_index * DIFF_MODEL_KEYFRAME_EVERY + i - 1]]
                .as_ref()
                .iter()
                .copied()
                .collect();
            let current: BTreeSet<u64> = list.iter().copied().collect();
            let removed: Vec<u64> = prev.difference(&current).copied().collect();
            let added: Vec<u64> = current.difference(&prev).copied().collect();
            write_uvarint(&mut raw, 1);
            write_list(&mut raw, &removed);
            match encoding {
                DiffEncoding::Full => write_list(&mut raw, &added),
                DiffEncoding::OmitAdded => write_list(&mut raw, &[]),
            }
        }
        decompressed_bytes += raw.len() as u64;
        chunks.push(zstd::encode_all(raw.as_slice(), DIFF_MODEL_ZSTD_LEVEL).map_err(encode_error)?);
    }
    Ok(DiffModel {
        chunks,
        decompressed_bytes,
        rank_of_class,
    })
}

/// Decodes a [`DiffModel`] back to one ordinal list per rank.
pub fn decode_diff_model(model: &DiffModel) -> Result<Vec<Vec<u64>>, SeriesClassError> {
    let mut out: Vec<Vec<u64>> = Vec::new();
    for chunk in &model.chunks {
        let raw = zstd::decode_all(chunk.as_slice()).map_err(encode_error)?;
        let mut pos = 0usize;
        while pos < raw.len() {
            let offset = read_uvarint(&raw, &mut pos).map_err(SeriesClassError::Encode)?;
            let removed = read_list(&raw, &mut pos).map_err(SeriesClassError::Encode)?;
            let added = read_list(&raw, &mut pos).map_err(SeriesClassError::Encode)?;
            let mut list: BTreeSet<u64> = match offset {
                0 => BTreeSet::new(),
                n => {
                    let at = out.len().checked_sub(n as usize).ok_or_else(|| {
                        SeriesClassError::Encode("predecessor offset before the stream".into())
                    })?;
                    out[at].iter().copied().collect()
                }
            };
            for r in &removed {
                list.remove(r);
            }
            list.extend(added);
            out.push(list.into_iter().collect());
        }
    }
    Ok(out)
}

/// Each object's `(min skey, max skey)` as candidate (a)'s 16-byte record,
/// big-endian, in part order. An object holding no series writes
/// `(u64::MAX, 0)`, which routes nothing.
pub fn encode_min_max(part: &PartSeries) -> Vec<u8> {
    let mut out = Vec::with_capacity(part.objects.len() * 16);
    for object in &part.objects {
        let (lo, hi) = match (object.skeys.first(), object.skeys.last()) {
            (Some(&lo), Some(&hi)) => (lo, hi),
            _ => (u64::MAX, 0),
        };
        out.extend_from_slice(&lo.to_be_bytes());
        out.extend_from_slice(&hi.to_be_bytes());
    }
    out
}

/// Decodes candidate (a)'s records.
pub fn decode_min_max(bytes: &[u8]) -> Result<Vec<(u64, u64)>, SeriesClassError> {
    if !bytes.len().is_multiple_of(16) {
        return Err(SeriesClassError::Encode(format!(
            "min/max table of {} bytes is not a whole number of 16-byte records",
            bytes.len()
        )));
    }
    let (records, _) = bytes.as_chunks::<16>();
    Ok(records
        .iter()
        .map(|r| {
            let (lo, hi) = r.split_at(8);
            let mut lo8 = [0u8; 8];
            let mut hi8 = [0u8; 8];
            lo8.copy_from_slice(lo);
            hi8.copy_from_slice(hi);
            (u64::from_be_bytes(lo8), u64::from_be_bytes(hi8))
        })
        .collect())
}

/// Candidate (a)'s routing: the objects of the series' shards whose
/// `[min, max]` covers its skey.
pub struct MinMaxRouter {
    ranges: Vec<(u64, u64)>,
    by_shard: BTreeMap<u32, Vec<u64>>,
}

impl MinMaxRouter {
    pub fn new(part: &PartSeries, ranges: Vec<(u64, u64)>) -> Self {
        let mut by_shard: BTreeMap<u32, Vec<u64>> = BTreeMap::new();
        for (ordinal, object) in part.objects.iter().enumerate() {
            by_shard
                .entry(object.shard)
                .or_default()
                .push(ordinal as u64);
        }
        MinMaxRouter { ranges, by_shard }
    }

    /// The ordinals routed for `skey` among the objects of `shards`,
    /// ascending.
    pub fn route(&self, skey: u64, shards: &BTreeSet<u32>) -> Vec<u64> {
        let mut out: Vec<u64> = shards
            .iter()
            .filter_map(|s| self.by_shard.get(s))
            .flatten()
            .copied()
            .filter(|&o| {
                let (lo, hi) = self.ranges[o as usize];
                lo <= skey && skey <= hi
            })
            .collect();
        out.sort_unstable();
        out
    }

    /// Objects of `shard`.
    pub fn shard_objects(&self, shard: u32) -> u64 {
        self.by_shard.get(&shard).map_or(0, |v| v.len() as u64)
    }
}

/// Whether ascending `routed` contains every element of ascending `holders`.
pub fn is_superset(routed: &[u64], holders: &[u64]) -> bool {
    let mut it = routed.iter().peekable();
    for h in holders {
        loop {
            match it.peek() {
                Some(&&r) if r < *h => {
                    it.next();
                }
                Some(&&r) if r == *h => break,
                _ => return false,
            }
        }
    }
    true
}

/// Minimum, mean and maximum of a distribution.
#[derive(Clone, Copy, Debug, Serialize)]
pub struct MinMeanMax {
    pub min: u64,
    pub mean: f64,
    pub max: u64,
}

fn min_mean_max(values: impl Iterator<Item = u64>) -> MinMeanMax {
    let (mut min, mut max, mut sum, mut n) = (u64::MAX, 0u64, 0u128, 0u64);
    for v in values {
        min = min.min(v);
        max = max.max(v);
        sum += u128::from(v);
        n += 1;
    }
    if n == 0 {
        return MinMeanMax {
            min: 0,
            mean: 0.0,
            max: 0,
        };
    }
    MinMeanMax {
        min,
        mean: sum as f64 / n as f64,
        max,
    }
}

/// Classes by series count.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct ClassSizeHistogram {
    #[serde(rename = "1")]
    pub s1: u64,
    #[serde(rename = "2")]
    pub s2: u64,
    #[serde(rename = "3")]
    pub s3: u64,
    #[serde(rename = "4")]
    pub s4: u64,
    #[serde(rename = "5-8")]
    pub s5_8: u64,
    #[serde(rename = "9-16")]
    pub s9_16: u64,
    #[serde(rename = "17+")]
    pub s17_plus: u64,
}

impl ClassSizeHistogram {
    pub fn of(sizes: impl Iterator<Item = u64>) -> Self {
        let mut h = ClassSizeHistogram::default();
        for size in sizes {
            match size {
                0 => {}
                1 => h.s1 += 1,
                2 => h.s2 += 1,
                3 => h.s3 += 1,
                4 => h.s4 += 1,
                5..=8 => h.s5_8 += 1,
                9..=16 => h.s9_16 += 1,
                _ => h.s17_plus += 1,
            }
        }
        h
    }
}

/// One bucket of the ordinal-gap histogram: gaps in `lo..=hi`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct GapBucket {
    pub lo: u64,
    pub hi: u64,
    pub count: u64,
}

/// The gaps between consecutive ordinals of every class's list (a list of
/// `n` ordinals gives `n - 1` gaps; the first ordinal is not a gap).
#[derive(Clone, Debug, Serialize)]
pub struct GapReport {
    pub gaps: u64,
    /// Buckets 1, 2, 3-4, 5-8, ..., doubling, up to the largest gap.
    pub histogram: Vec<GapBucket>,
    /// `-sum p log2 p` over the distinct gap values: the empirical order-0
    /// entropy of the gaps, in bits per gap.
    pub entropy_bits_per_gap: f64,
}

fn gap_report<L: AsRef<[u64]>>(lists: &[L]) -> GapReport {
    let mut counts: BTreeMap<u64, u64> = BTreeMap::new();
    for list in lists {
        for w in list.as_ref().windows(2) {
            *counts.entry(w[1] - w[0]).or_insert(0) += 1;
        }
    }
    let gaps: u64 = counts.values().sum();
    let mut entropy = 0.0;
    for &c in counts.values() {
        let p = c as f64 / gaps as f64;
        entropy -= p * p.log2();
    }
    let mut histogram = Vec::new();
    if let Some(&largest) = counts.keys().next_back() {
        let (mut lo, mut hi) = (1u64, 1u64);
        loop {
            let count = counts.range(lo..=hi).map(|(_, c)| c).sum();
            histogram.push(GapBucket { lo, hi, count });
            if hi >= largest {
                break;
            }
            lo = hi + 1;
            hi = hi.saturating_mul(2);
        }
    }
    GapReport {
        gaps,
        histogram,
        entropy_bits_per_gap: entropy,
    }
}

/// One object of the report.
#[derive(Clone, Debug, Serialize)]
pub struct ObjectReport {
    pub ordinal: u64,
    pub key: String,
    pub shard: u32,
    pub series: u64,
    /// Whether its skeys are a contiguous run of the sorted skeys of its
    /// shard's series in the part.
    pub contiguous: bool,
}

/// Today's three fields.
#[derive(Clone, Debug, Serialize)]
pub struct TodayFields {
    pub series_label: FieldCost,
    pub series_class: FieldCost,
    pub class_objects: FieldCost,
    /// The three fields' encoded bytes, summed: the fold's `leaf_bytes`.
    pub total_bytes: u64,
}

/// One candidate routing form.
#[derive(Clone, Debug, Serialize)]
pub struct CandidateCost {
    pub description: String,
    /// The fields of today's index it replaces.
    pub replaces: Vec<String>,
    /// Its own encoded bytes.
    pub bytes: u64,
    /// Its decompressed bytes, where it is compressed.
    pub decompressed_bytes: Option<u64>,
    /// Today's total less the replaced fields, plus `bytes` (and, for (d),
    /// `series_class` renumbered by rank instead of today's `series_class`).
    pub index_bytes: u64,
    /// Objects the decoded candidate routes a series to, mean over series.
    pub routed_objects_per_series_mean: f64,
    /// Routed (series, object) pairs, summed over series.
    pub routed_incidence: u64,
    /// `routed_incidence` less the (series, holder) pairs: when
    /// `superset_of_holders`, the routed (series, object) pairs whose object
    /// does not hold the series.
    pub extra_objects: u64,
    /// Whether every series' routed set holds all its holders.
    pub superset_of_holders: bool,
    pub note: String,
}

/// Candidate (a)'s extras.
#[derive(Clone, Debug, Serialize)]
pub struct MinMaxCandidate {
    #[serde(flatten)]
    pub cost: CandidateCost,
    /// Mean over series of routed objects over its shard's object count.
    pub mean_fraction_of_shard_objects: f64,
}

/// Candidate (d)'s extras.
#[derive(Clone, Debug, Serialize)]
pub struct DiffCandidate {
    #[serde(flatten)]
    pub cost: CandidateCost,
    pub chunks: u64,
    pub keyframe_every: u64,
    pub zstd_level: i32,
    /// `series_class` encoded with each series' class rank in place of its
    /// class number, which (d)'s routing reads.
    pub series_class_by_rank_bytes: u64,
}

/// The four candidates.
#[derive(Clone, Debug, Serialize)]
pub struct Candidates {
    pub a_object_min_max_skey: MinMaxCandidate,
    pub b_class_postings: CandidateCost,
    pub c_series_postings: CandidateCost,
    pub d_class_diff_model: DiffCandidate,
}

/// What [`analyze`] reports for one part.
#[derive(Clone, Debug, Serialize)]
pub struct SeriesClassReport {
    pub objects: u64,
    pub shards: u64,
    pub series: u64,
    pub classes: u64,
    pub classes_per_series: f64,
    /// Holder objects per series.
    pub objects_per_series: MinMeanMax,
    /// (series, holder) pairs, summed over series.
    pub holder_incidence: u64,
    pub class_size_histogram: ClassSizeHistogram,
    pub ordinal_gaps: GapReport,
    pub per_object: Vec<ObjectReport>,
    pub contiguous_objects: u64,
    /// Contiguous objects among those holding 5 or more series.
    pub contiguous_objects_with_5_or_more_series: u64,
    pub today: TodayFields,
    pub candidates: Candidates,
}

/// The routed sets of one candidate, summarized.
struct RouteTally {
    incidence: u64,
    superset: bool,
}

impl RouteTally {
    fn new() -> Self {
        RouteTally {
            incidence: 0,
            superset: true,
        }
    }

    fn add(&mut self, routed: &[u64], holders: &[u64]) {
        self.incidence += routed.len() as u64;
        self.superset &= is_superset(routed, holders);
    }
}

#[allow(clippy::too_many_arguments)]
fn candidate(
    description: &str,
    replaces: &[&str],
    bytes: u64,
    decompressed_bytes: Option<u64>,
    index_bytes: u64,
    tally: &RouteTally,
    series: u64,
    holder_incidence: u64,
    note: &str,
) -> CandidateCost {
    CandidateCost {
        description: description.to_string(),
        replaces: replaces.iter().map(|s| s.to_string()).collect(),
        bytes,
        decompressed_bytes,
        index_bytes,
        routed_objects_per_series_mean: if series == 0 {
            0.0
        } else {
            tally.incidence as f64 / series as f64
        },
        routed_incidence: tally.incidence,
        extra_objects: tally.incidence.saturating_sub(holder_incidence),
        superset_of_holders: tally.superset,
        note: note.to_string(),
    }
}

/// Analyzes one part's objects: [`part_series`], then [`analyze_part`] at
/// the default body ceiling.
pub fn analyze(objects: Vec<ObjectSeries>) -> Result<SeriesClassReport, SeriesClassError> {
    analyze_part(part_series(objects), &leaf_limits())
}

/// The earlier analysis, kept for comparison with [`analyze_part`]: it
/// holds every object's series list and every `class_objects` entry at
/// once, copies each class's ordinal list, and keeps every candidate's
/// postings and decoded map to its end. Its report is the same.
pub fn analyze_whole_load(
    objects: Vec<ObjectSeries>,
    limits: &KeyIndexLeafLimits,
) -> Result<SeriesClassReport, SeriesClassError> {
    let part = part_series(objects);
    let classes = classes(&part);
    let series = part.series.len() as u64;
    let part_entry_count = part.objects.len() as u64;
    let holder_incidence: u64 = part.series.values().map(|h| h.ordinals.len() as u64).sum();

    // Contiguity: each object's skeys against the sorted skeys of its shard.
    let mut shard_keys: BTreeMap<u32, BTreeSet<u64>> = BTreeMap::new();
    for object in &part.objects {
        shard_keys
            .entry(object.shard)
            .or_default()
            .extend(object.skeys.iter().copied());
    }
    let shard_rank: BTreeMap<u32, HashMap<u64, usize>> = shard_keys
        .iter()
        .map(|(&shard, keys)| {
            (
                shard,
                keys.iter().enumerate().map(|(i, &k)| (k, i)).collect(),
            )
        })
        .collect();
    let mut per_object = Vec::with_capacity(part.objects.len());
    for (ordinal, object) in part.objects.iter().enumerate() {
        let contiguous = match (object.skeys.first(), object.skeys.last()) {
            (Some(lo), Some(hi)) => {
                let ranks = &shard_rank[&object.shard];
                ranks[hi] - ranks[lo] + 1 == object.skeys.len()
            }
            _ => false,
        };
        per_object.push(ObjectReport {
            ordinal: ordinal as u64,
            key: object.key.clone(),
            shard: object.shard,
            series: object.skeys.len() as u64,
            contiguous,
        });
    }
    let contiguous_objects = per_object.iter().filter(|o| o.contiguous).count() as u64;
    let contiguous_objects_with_5_or_more_series = per_object
        .iter()
        .filter(|o| o.contiguous && o.series >= 5)
        .count() as u64;

    let today = today_fields_at(&part, &classes, limits)?;
    let today_total =
        today.series_label.bytes + today.series_class.bytes + today.class_objects.bytes;

    // The shards of each series' holders: one, since shard_for maps a series
    // to one shard, as a router would derive it from the id.
    let series_shards: Vec<BTreeSet<u32>> = part
        .series
        .values()
        .map(|h| {
            h.ordinals
                .iter()
                .map(|&o| part.objects[o as usize].shard)
                .collect()
        })
        .collect();

    // (a) per-object min/max skey.
    let table = encode_min_max(&part);
    let router = MinMaxRouter::new(&part, decode_min_max(&table)?);
    let mut tally_a = RouteTally::new();
    let mut fraction_sum = 0.0;
    for ((skey, holders), shards) in part.series.iter().zip(&series_shards) {
        let routed = router.route(*skey, shards);
        let shard_objects: u64 = shards.iter().map(|&s| router.shard_objects(s)).sum();
        if shard_objects > 0 {
            fraction_sum += routed.len() as f64 / shard_objects as f64;
        }
        tally_a.add(&routed, &holders.ordinals);
    }
    let a = MinMaxCandidate {
        cost: candidate(
            "per-object min and max skey, 16 bytes per object; a series routes to every object \
             of its shard whose range covers its skey",
            &[METRICS_SERIES_CLASS_FIELD, METRICS_CLASS_OBJECTS_FIELD],
            table.len() as u64,
            None,
            today.series_label.bytes + table.len() as u64,
            &tally_a,
            series,
            holder_incidence,
            "uncompressed fixed-width records",
        ),
        mean_fraction_of_shard_objects: if series == 0 {
            0.0
        } else {
            fraction_sum / series as f64
        },
    };

    // (b) class to ordinals as kind-1 postings.
    let b_postings = class_postings(&classes);
    let b_field = encode_posting_field_at(
        METRICS_SERIES_CLASS_FIELD,
        KeyType::I64,
        &b_postings,
        part_entry_count,
        limits,
    )?;
    let b_decoded = decode_postings_at(&b_field.leaves, limits)?;
    let mut tally_b = RouteTally::new();
    for (holders, &class) in part.series.values().zip(&classes.class_of) {
        let routed = b_decoded
            .get(&key8_i64(class as i64))
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        tally_b.add(routed, &holders.ordinals);
    }
    let b = candidate(
        "class_objects as kind-1 postings: each class to its ascending ordinals",
        &[METRICS_CLASS_OBJECTS_FIELD],
        b_field.bytes,
        Some(b_field.decompressed_bytes),
        today_total - today.class_objects.bytes + b_field.bytes,
        &tally_b,
        series,
        holder_incidence,
        "encoded with encode_key_index_posting_leaf under the field name series_class: the \
         encoder refuses a field key_index_field_entry_kind does not list as a posting field, \
         and class_objects is a kind-0 field",
    );

    // (c) skey to ordinals as kind-1 postings, no classes.
    let c_postings = series_postings(&part);
    let c_field = encode_posting_field_at(
        METRICS_SERIES_CLASS_FIELD,
        KeyType::Id16,
        &c_postings,
        part_entry_count,
        limits,
    )?;
    let c_decoded = decode_postings_at(&c_field.leaves, limits)?;
    let mut tally_c = RouteTally::new();
    for (skey, holders) in &part.series {
        let routed = c_decoded
            .get(&skey.to_be_bytes())
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        tally_c.add(routed, &holders.ordinals);
    }
    let c = candidate(
        "no classes: each skey to its ascending ordinals as kind-1 postings",
        &[METRICS_SERIES_CLASS_FIELD, METRICS_CLASS_OBJECTS_FIELD],
        c_field.bytes,
        Some(c_field.decompressed_bytes),
        today.series_label.bytes + c_field.bytes,
        &tally_c,
        series,
        holder_incidence,
        "encoded with encode_key_index_posting_leaf under the field name series_class, for the \
         same reason as (b)",
    );

    // (d) each class as a diff from its lexicographic predecessor.
    let model = encode_diff_model(&classes.lists, DiffEncoding::Full)?;
    let by_rank = decode_diff_model(&model)?;
    let mut tally_d = RouteTally::new();
    for (holders, &class) in part.series.values().zip(&classes.class_of) {
        let rank = model.rank_of_class[class as usize];
        let routed = by_rank.get(rank as usize).map(Vec::as_slice).unwrap_or(&[]);
        tally_d.add(routed, &holders.ordinals);
    }
    let rank_class = encode_posting_field_at(
        METRICS_SERIES_CLASS_FIELD,
        KeyType::Id16,
        &series_class_postings(&part, &classes.class_of, |c| {
            model.rank_of_class[c as usize]
        }),
        part_entry_count,
        limits,
    )?;
    let d = DiffCandidate {
        cost: candidate(
            "each class as a diff from its lexicographic predecessor (classes sorted by ordinal \
             list): predecessor offset, removed ordinals, added ordinals, uvarint delta coded, \
             zstd compressed per chunk with a keyframe every 64 classes",
            &[METRICS_SERIES_CLASS_FIELD, METRICS_CLASS_OBJECTS_FIELD],
            model.bytes(),
            Some(model.decompressed_bytes),
            today.series_label.bytes + rank_class.bytes + model.bytes(),
            &tally_d,
            series,
            holder_incidence,
            "model encoding, not a format: bytes are the compressed chunks plus a 4-byte offset \
             per chunk",
        ),
        chunks: model.chunks.len() as u64,
        keyframe_every: DIFF_MODEL_KEYFRAME_EVERY as u64,
        zstd_level: DIFF_MODEL_ZSTD_LEVEL,
        series_class_by_rank_bytes: rank_class.bytes,
    };

    Ok(SeriesClassReport {
        objects: part_entry_count,
        shards: shard_keys.len() as u64,
        series,
        classes: classes.lists.len() as u64,
        classes_per_series: if series == 0 {
            0.0
        } else {
            classes.lists.len() as f64 / series as f64
        },
        objects_per_series: min_mean_max(part.series.values().map(|h| h.ordinals.len() as u64)),
        holder_incidence,
        class_size_histogram: ClassSizeHistogram::of(classes.sizes.iter().copied()),
        ordinal_gaps: gap_report(&classes.lists),
        per_object,
        contiguous_objects,
        contiguous_objects_with_5_or_more_series,
        today: TodayFields {
            series_label: FieldCost::from(&today.series_label),
            series_class: FieldCost::from(&today.series_class),
            class_objects: FieldCost::from(&today.class_objects),
            total_bytes: today_total,
        },
        candidates: Candidates {
            a_object_min_max_skey: a,
            b_class_postings: b,
            c_series_postings: c,
            d_class_diff_model: d,
        },
    })
}

/// Analyzes a part: the report [`analyze_whole_load`] gives for the same
/// objects, with less held at once. The classes borrow their ordinal lists
/// from the part (a class's list is its first member series' ordinals);
/// `class_objects` is encoded one leaf at a time
/// ([`today_fields_windowed`]); and the candidates run one at a time, each
/// candidate's postings dropped before its leaves are decoded and its
/// decoded map dropped before the next candidate starts. It is
/// [`analyze_part_reads`] with no statement.
pub fn analyze_part(
    part: PartSeries,
    limits: &KeyIndexLeafLimits,
) -> Result<SeriesClassReport, SeriesClassError> {
    Ok(analyze_part_reads(part, limits, &[], &[])?.0)
}

/// [`analyze_part`], plus the leaf reads of `statements` (see
/// [`LeafReadReport`]) over `listed`, the objects list the part was loaded
/// from. Each candidate's reads run in that candidate's block, while its
/// leaves exist, with each field's leaf refs built once and shared by the
/// statements; only each statement's [`SharedPasses`] and its finished
/// [`FormReads`] outlive a block. With no statement no ref is built and no
/// leaf is read.
pub fn analyze_part_reads(
    part: PartSeries,
    limits: &KeyIndexLeafLimits,
    listed: &[ListedObject],
    statements: &[LeafReadStatement],
) -> Result<(SeriesClassReport, LeafReadReport), SeriesClassError> {
    let mut shared: Vec<SharedPasses> = Vec::with_capacity(statements.len());
    let mut today_reads_of: Vec<FormReads> = Vec::with_capacity(statements.len());
    let mut a_reads: Vec<FormReads> = Vec::with_capacity(statements.len());
    let mut b_reads: Vec<FormReads> = Vec::with_capacity(statements.len());
    let mut c_reads: Vec<FormReads> = Vec::with_capacity(statements.len());
    let mut d_reads: Vec<FormReads> = Vec::with_capacity(statements.len());
    let classes = class_lists(&part);
    let series = part.series.len() as u64;
    let part_entry_count = part.objects.len() as u64;
    let holder_incidence: u64 = part.series.values().map(|h| h.ordinals.len() as u64).sum();

    // Contiguity: each object's skeys against the sorted skeys of its shard.
    let (per_object, shards) = {
        let mut shard_keys: BTreeMap<u32, BTreeSet<u64>> = BTreeMap::new();
        for object in &part.objects {
            shard_keys
                .entry(object.shard)
                .or_default()
                .extend(object.skeys.iter().copied());
        }
        let shard_rank: BTreeMap<u32, HashMap<u64, usize>> = shard_keys
            .iter()
            .map(|(&shard, keys)| {
                (
                    shard,
                    keys.iter().enumerate().map(|(i, &k)| (k, i)).collect(),
                )
            })
            .collect();
        let mut per_object = Vec::with_capacity(part.objects.len());
        for (ordinal, object) in part.objects.iter().enumerate() {
            let contiguous = match (object.skeys.first(), object.skeys.last()) {
                (Some(lo), Some(hi)) => {
                    let ranks = &shard_rank[&object.shard];
                    ranks[hi] - ranks[lo] + 1 == object.skeys.len()
                }
                _ => false,
            };
            per_object.push(ObjectReport {
                ordinal: ordinal as u64,
                key: object.key.clone(),
                shard: object.shard,
                series: object.skeys.len() as u64,
                contiguous,
            });
        }
        (per_object, shard_keys.len() as u64)
    };
    let contiguous_objects = per_object.iter().filter(|o| o.contiguous).count() as u64;
    let contiguous_objects_with_5_or_more_series = per_object
        .iter()
        .filter(|o| o.contiguous && o.series >= 5)
        .count() as u64;

    let today = {
        let leaves = today_fields_windowed(&part, &classes, limits)?;
        if !statements.is_empty() {
            let label = FieldLeaves::new(&leaves.series_label.leaves, limits)?;
            let class = FieldLeaves::new(&leaves.series_class.leaves, limits)?;
            let objects = FieldLeaves::new(&leaves.class_objects.leaves, limits)?;
            for statement in statements {
                let passes = shared_passes_with(&part, listed, statement, &label, &class, limits)?;
                today_reads_of.push(today_reads_with(&passes, &objects, limits)?);
                shared.push(passes);
            }
        }
        TodayFields {
            series_label: FieldCost::from(&leaves.series_label),
            series_class: FieldCost::from(&leaves.series_class),
            class_objects: FieldCost::from(&leaves.class_objects),
            total_bytes: leaves.series_label.bytes
                + leaves.series_class.bytes
                + leaves.class_objects.bytes,
        }
    };
    let today_total = today.total_bytes;

    // (a) per-object min/max skey; each series' shards are those of its
    // holders: one, since shard_for maps a series to one shard, as a router
    // would derive it from the id.
    let a = {
        let table = encode_min_max(&part);
        for passes in &shared {
            a_reads.push(min_max_reads(passes, &part, &table)?);
        }
        let router = MinMaxRouter::new(&part, decode_min_max(&table)?);
        let mut tally_a = RouteTally::new();
        let mut fraction_sum = 0.0;
        for (skey, holders) in &part.series {
            let shards: BTreeSet<u32> = holders
                .ordinals
                .iter()
                .map(|&o| part.objects[o as usize].shard)
                .collect();
            let routed = router.route(*skey, &shards);
            let shard_objects: u64 = shards.iter().map(|&s| router.shard_objects(s)).sum();
            if shard_objects > 0 {
                fraction_sum += routed.len() as f64 / shard_objects as f64;
            }
            tally_a.add(&routed, &holders.ordinals);
        }
        MinMaxCandidate {
            cost: candidate(
                "per-object min and max skey, 16 bytes per object; a series routes to every \
                 object of its shard whose range covers its skey",
                &[METRICS_SERIES_CLASS_FIELD, METRICS_CLASS_OBJECTS_FIELD],
                table.len() as u64,
                None,
                today.series_label.bytes + table.len() as u64,
                &tally_a,
                series,
                holder_incidence,
                "uncompressed fixed-width records",
            ),
            mean_fraction_of_shard_objects: if series == 0 {
                0.0
            } else {
                fraction_sum / series as f64
            },
        }
    };

    // (b) class to ordinals as kind-1 postings.
    let b = {
        let b_field = class_postings_field(&classes.lists, part_entry_count, limits)?;
        if !shared.is_empty() {
            let leaves = FieldLeaves::new(&b_field.leaves, limits)?;
            for passes in &shared {
                b_reads.push(class_postings_reads_with(passes, &leaves, limits)?);
            }
        }
        let b_decoded = decode_postings_at(&b_field.leaves, limits)?;
        let mut tally_b = RouteTally::new();
        for (holders, &class) in part.series.values().zip(&classes.class_of) {
            let routed = b_decoded
                .get(&key8_i64(class as i64))
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            tally_b.add(routed, &holders.ordinals);
        }
        candidate(
            "class_objects as kind-1 postings: each class to its ascending ordinals",
            &[METRICS_CLASS_OBJECTS_FIELD],
            b_field.bytes,
            Some(b_field.decompressed_bytes),
            today_total - today.class_objects.bytes + b_field.bytes,
            &tally_b,
            series,
            holder_incidence,
            "encoded with encode_key_index_posting_leaf under the field name series_class: the \
             encoder refuses a field key_index_field_entry_kind does not list as a posting \
             field, and class_objects is a kind-0 field",
        )
    };

    // (c) skey to ordinals as kind-1 postings, no classes.
    let c = {
        let c_field = series_postings_field(&part, limits)?;
        if !shared.is_empty() {
            let leaves = FieldLeaves::new(&c_field.leaves, limits)?;
            for passes in &shared {
                c_reads.push(series_postings_reads_with(passes, &leaves, limits)?);
            }
        }
        let c_decoded = decode_postings_at(&c_field.leaves, limits)?;
        let mut tally_c = RouteTally::new();
        for (skey, holders) in &part.series {
            let routed = c_decoded
                .get(&skey.to_be_bytes())
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            tally_c.add(routed, &holders.ordinals);
        }
        candidate(
            "no classes: each skey to its ascending ordinals as kind-1 postings",
            &[METRICS_SERIES_CLASS_FIELD, METRICS_CLASS_OBJECTS_FIELD],
            c_field.bytes,
            Some(c_field.decompressed_bytes),
            today.series_label.bytes + c_field.bytes,
            &tally_c,
            series,
            holder_incidence,
            "encoded with encode_key_index_posting_leaf under the field name series_class, for \
             the same reason as (b)",
        )
    };

    // (d) each class as a diff from its lexicographic predecessor.
    let d = {
        let model = encode_diff_model(&classes.lists, DiffEncoding::Full)?;
        let tally_d = {
            let by_rank = decode_diff_model(&model)?;
            let mut tally_d = RouteTally::new();
            for (holders, &class) in part.series.values().zip(&classes.class_of) {
                let rank = model.rank_of_class[class as usize];
                let routed = by_rank.get(rank as usize).map(Vec::as_slice).unwrap_or(&[]);
                tally_d.add(routed, &holders.ordinals);
            }
            tally_d
        };
        let rank_class = encode_posting_field_at(
            METRICS_SERIES_CLASS_FIELD,
            KeyType::Id16,
            &series_class_postings(&part, &classes.class_of, |c| {
                model.rank_of_class[c as usize]
            }),
            part_entry_count,
            limits,
        )?;
        if !shared.is_empty() {
            let leaves = FieldLeaves::new(&rank_class.leaves, limits)?;
            for passes in &shared {
                d_reads.push(diff_model_reads_with(passes, &leaves, &model, limits)?);
            }
        }
        DiffCandidate {
            cost: candidate(
                "each class as a diff from its lexicographic predecessor (classes sorted by \
                 ordinal list): predecessor offset, removed ordinals, added ordinals, uvarint \
                 delta coded, zstd compressed per chunk with a keyframe every 64 classes",
                &[METRICS_SERIES_CLASS_FIELD, METRICS_CLASS_OBJECTS_FIELD],
                model.bytes(),
                Some(model.decompressed_bytes),
                today.series_label.bytes + rank_class.bytes + model.bytes(),
                &tally_d,
                series,
                holder_incidence,
                "model encoding, not a format: bytes are the compressed chunks plus a 4-byte \
                 offset per chunk",
            ),
            chunks: model.chunks.len() as u64,
            keyframe_every: DIFF_MODEL_KEYFRAME_EVERY as u64,
            zstd_level: DIFF_MODEL_ZSTD_LEVEL,
            series_class_by_rank_bytes: rank_class.bytes,
        }
    };

    let report = SeriesClassReport {
        objects: part_entry_count,
        shards,
        series,
        classes: classes.lists.len() as u64,
        classes_per_series: if series == 0 {
            0.0
        } else {
            classes.lists.len() as f64 / series as f64
        },
        objects_per_series: min_mean_max(part.series.values().map(|h| h.ordinals.len() as u64)),
        holder_incidence,
        class_size_histogram: ClassSizeHistogram::of(classes.sizes.iter().copied()),
        ordinal_gaps: gap_report(&classes.lists),
        per_object,
        contiguous_objects,
        contiguous_objects_with_5_or_more_series,
        today,
        candidates: Candidates {
            a_object_min_max_skey: a,
            b_class_postings: b,
            c_series_postings: c,
            d_class_diff_model: d,
        },
    };
    let statements = shared
        .into_iter()
        .zip(today_reads_of)
        .zip(a_reads)
        .zip(b_reads)
        .zip(c_reads)
        .zip(d_reads)
        .map(|(((((passes, today), a), b), c), d)| statement_leaf_reads(passes, today, a, b, c, d))
        .collect();
    Ok((
        report,
        LeafReadReport {
            note: LEAF_READ_NOTE.to_string(),
            statements,
        },
    ))
}

/// What leaf reads report on: how they are computed and what each byte
/// figure counts.
pub const LEAF_READ_NOTE: &str = "leaf reads: computed from the bytes this tool encodes for the \
     part (the index leaves, (a)'s min/max table, (d)'s diff-model chunks), not measured on a \
     store; on_object bytes are the bytes ranged GETs of the stored index objects would return \
     (for a leaf, each touched leaf's prefix plus its planned bucket runs, a bridged run \
     counting its gap bytes), \
     decompressed bytes the decoded frames' declared uncompressed lengths (for (d), the zstd \
     output of the chunks read); no allowance (Q_A, Q_BC, S_max), GET ceiling, cache or read \
     concurrency is applied; one part, its L0 objects only, and no object a min_commit_token \
     adds; (a)'s one-GET table read and (d)'s layout are modelled: (a) reads its whole min/max \
     table in one GET; (d) reads the model's offset table (4 B per chunk), which is not \
     encoded, in one GET, then one GET per run of consecutive chunks holding the statement's \
     class ranks, its chunks taken as stored contiguously in rank order so that a run of \
     consecutive chunks is one GET; (b) and (c) are encoded under the field name series_class; \
     superset_of_holders is true when no holder is in the resolved set; \
     holders_json_named_in_window is holders.json's figure beside resolved_objects; each \
     statement's fetch window is the one holders.json gives, and each object's event times \
     those of the objects list";

/// One pass of a statement's leaf reads: what reading the index for its
/// keys costs. A leaf pass reads, per leaf holding a key, the leaf's prefix
/// (one GET) and its planned bucket runs (one GET each).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct PassReads {
    pub pass: String,
    /// Leaves holding at least one key; 0 for a pass over a model table.
    pub leaves: u64,
    /// The pass's distinct keys.
    pub keys: u64,
    pub get_requests: u64,
    /// The touched leaves' prefixes, on object; for (d)'s chunks, its
    /// offset table as modelled, 4 B per chunk, which is not encoded.
    pub prefix_on_object_bytes: u64,
    /// The runs read past the prefixes, on object, gaps of a bridged run
    /// included; for (a), its whole min/max table, and for (d), the
    /// compressed chunks of the runs read.
    pub runs_on_object_bytes: u64,
    /// `prefix_on_object_bytes + runs_on_object_bytes`.
    pub on_object_bytes: u64,
    /// The decoded frames' declared uncompressed bytes, or (d)'s
    /// decompressed chunks.
    pub decompressed_bytes: u64,
}

impl PassReads {
    fn none(pass: &str) -> Self {
        PassReads {
            pass: pass.to_string(),
            ..PassReads::default()
        }
    }
}

/// One candidate's reads for a statement, and where its decoded answers
/// route the statement.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct FormReads {
    /// Its passes, in read order.
    pub passes: Vec<PassReads>,
    /// The passes' `get_requests`, summed.
    pub get_requests: u64,
    /// The passes' `on_object_bytes`, summed.
    pub on_object_bytes: u64,
    /// The passes' `decompressed_bytes`, summed.
    pub decompressed_bytes: u64,
    /// Distinct part ordinals the answers route to.
    pub routed_objects_in_part: u64,
    /// Those in the statement's fetch window.
    pub routed_objects_in_window: u64,
    /// Those in the resolved set.
    pub routed_objects_resolved: u64,
    /// Whether the routed resolved objects hold every resolved holder; true
    /// when no holder is resolved.
    pub superset_of_holders: bool,
    /// `routed_objects_resolved` less `holders_resolved`, saturating.
    pub extra_objects_resolved: u64,
}

/// One statement's leaf reads.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct StatementLeafReads {
    pub id: String,
    pub promql: String,
    pub fetch_window: FetchWindow,
    /// `series_holders` as holders.json gives it, for comparison.
    pub holders_json_series_holders: Option<u64>,
    /// Distinct `(name, value)` pair keys: `__name__` plus the selector's
    /// positive equalities.
    pub pair_keys: u64,
    /// Series keys carrying every pair (`S`), from `series_label`.
    pub series: u64,
    /// Their distinct classes (`C`), from `series_class`.
    pub classes: u64,
    pub objects_in_window: u64,
    /// Objects in the window holding a series of the statement's metric.
    pub resolved_objects: u64,
    /// `named_in_window` as holders.json gives it, for comparison with
    /// `resolved_objects`.
    pub holders_json_named_in_window: u64,
    /// Objects holding a series that carries every pair, from the part's
    /// series, not from a leaf.
    pub holders_in_part: u64,
    pub holders_resolved: u64,
    pub today: FormReads,
    pub a_object_min_max_skey: FormReads,
    pub b_class_postings: FormReads,
    pub c_series_postings: FormReads,
    pub d_class_diff_model: FormReads,
}

/// The `leaf_reads` key of an objects-mode run given named statements.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct LeafReadReport {
    /// [`LEAF_READ_NOTE`].
    pub note: String,
    /// One per statement, in the order named.
    pub statements: Vec<StatementLeafReads>,
}

/// A statement to read, from holders.json.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeafReadStatement {
    pub id: String,
    pub promql: String,
    pub fetch_window: FetchWindow,
    pub holders_json_series_holders: Option<u64>,
    /// The file's top-level `objects_l0` and `objects_l1`, which
    /// [`run_objects_reads`] compares with the objects list.
    pub holders_json_objects_l0: u64,
    pub holders_json_objects_l1: u64,
    /// The statement's `named_in_window`, which the leaf reads compare with
    /// `resolved_objects` when no listed object is L1.
    pub holders_json_named_in_window: u64,
}

#[derive(Deserialize)]
struct HoldersJson {
    objects_l0: u64,
    objects_l1: u64,
    statements: Vec<HoldersJsonStatement>,
}

#[derive(Deserialize)]
struct HoldersJsonStatement {
    id: String,
    promql: String,
    fetch_window: HoldersJsonWindow,
    #[serde(default)]
    series_holders: Option<u64>,
    named_in_window: u64,
}

#[derive(Deserialize)]
struct HoldersJsonWindow {
    start_ns: i64,
    end_ns: i64,
}

/// The statements `ids` names, in that order, from the text of a
/// `holders.json` `metricsbench_holders` wrote for the same part. Each id
/// must be named once and appear once in the file, and each statement must
/// have one selector, not a log metric, with a positive equality matcher;
/// otherwise [`SeriesClassError::LeafRead`] names the id and why. The file's
/// `objects_l0` and `objects_l1` and each statement's `named_in_window` are
/// required: a file without them does not parse.
pub fn leaf_read_statements(
    holders_json: &str,
    ids: &[String],
) -> Result<Vec<LeafReadStatement>, SeriesClassError> {
    let file: HoldersJson = serde_json::from_str(holders_json)
        .map_err(|e| SeriesClassError::LeafRead(format!("holders.json does not parse: {e}")))?;
    let mut out = Vec::with_capacity(ids.len());
    for (n, id) in ids.iter().enumerate() {
        if ids[..n].contains(id) {
            return Err(SeriesClassError::LeafRead(format!(
                "statement {id} is named twice"
            )));
        }
        let mut found = file.statements.iter().filter(|s| &s.id == id);
        let (Some(statement), None) = (found.next(), found.next()) else {
            let count = file.statements.iter().filter(|s| &s.id == id).count();
            return Err(SeriesClassError::LeafRead(format!(
                "statement {id} appears {count} times in holders.json, not once"
            )));
        };
        statement_keys(id, &statement.promql)?;
        out.push(LeafReadStatement {
            id: id.clone(),
            promql: statement.promql.clone(),
            fetch_window: FetchWindow {
                start_ns: statement.fetch_window.start_ns,
                end_ns: statement.fetch_window.end_ns,
            },
            holders_json_series_holders: statement.series_holders,
            holders_json_objects_l0: file.objects_l0,
            holders_json_objects_l1: file.objects_l1,
            holders_json_named_in_window: statement.named_in_window,
        });
    }
    Ok(out)
}

/// A statement's `__name__` pair key and its sorted, distinct pair keys:
/// `("__name__", metric)` plus its one selector's positive equalities.
fn statement_keys(id: &str, promql: &str) -> Result<(Key8, Vec<Key8>), SeriesClassError> {
    let refuse = |why: String| SeriesClassError::LeafRead(format!("statement {id}: {why}"));
    let selectors =
        selector_matches(promql).map_err(|e| refuse(format!("selectors do not parse: {e}")))?;
    let [selector] = selectors.as_slice() else {
        return Err(refuse(format!(
            "{} selectors; leaf reads take a statement of one",
            selectors.len()
        )));
    };
    if is_log(selector) {
        return Err(refuse(format!(
            "{} is a log metric, which the metrics resolve never reads",
            selector.metric
        )));
    }
    if selector.positive_equalities.is_empty() {
        return Err(refuse(format!(
            "{} has no label=\"value\" matcher",
            selector.text
        )));
    }
    let mut pairs: BTreeSet<(&str, &str)> = BTreeSet::new();
    pairs.insert((SERIES_LABEL_METRIC_NAME, selector.metric.as_str()));
    pairs.extend(
        selector
            .positive_equalities
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str())),
    );
    let mut keys = pairs
        .iter()
        .map(|(name, value)| series_label_pair_key8(name, value))
        .collect::<Result<Vec<Key8>, _>>()?;
    keys.sort_unstable();
    keys.dedup();
    Ok((
        series_label_pair_key8(SERIES_LABEL_METRIC_NAME, &selector.metric)?,
        keys,
    ))
}

/// A field's leaves with each leaf's ref, built once by
/// `verify_key_index_leaf(..).leaf_ref()`.
struct FieldLeaves<'a> {
    leaves: &'a [Vec<u8>],
    refs: Vec<SnapshotKeyIndexLeafRef>,
}

impl<'a> FieldLeaves<'a> {
    fn new(leaves: &'a [Vec<u8>], limits: &KeyIndexLeafLimits) -> Result<Self, SeriesClassError> {
        let refs = leaves
            .iter()
            .enumerate()
            .map(|(i, leaf)| {
                verify_key_index_leaf(leaf, limits)
                    .map(|summary| summary.leaf_ref())
                    .map_err(|e| SeriesClassError::Encode(format!("leaf {i}: {e}")))
            })
            .collect::<Result<_, _>>()?;
        Ok(FieldLeaves { leaves, refs })
    }
}

/// The leaf field a pass reads: (b), (c) and (d)'s rank field are encoded
/// under `series_class`.
fn pass_field(pass: &str) -> Result<&'static str, SeriesClassError> {
    match pass {
        "series_label" => Ok(METRICS_SERIES_LABEL_FIELD),
        "series_class" | "class_postings" | "series_postings" | "series_rank" => {
            Ok(METRICS_SERIES_CLASS_FIELD)
        }
        "class_objects" => Ok(METRICS_CLASS_OBJECTS_FIELD),
        other => Err(SeriesClassError::Encode(format!(
            "unknown leaf pass {other}"
        ))),
    }
}

/// The leaf pass `pass` over `leaves` for `keys` (sorted, distinct): each
/// key goes to its leaf by `select_key_index_slice`; for each leaf holding
/// a key, its prefix is planned with `plan_key_index_leaf_set` at
/// [`KEY_INDEX_SET_PROBE_MAX_RUNS`] runs, counted as one GET plus one per
/// run, and its runs decoded in order from the in-memory leaf. `each`
/// receives each key the leaves answer, with its posting (kind 1) or the
/// entry ordinals holding it (kind 0). A leaf that does not answer
/// (rejected, or declined) or that lists uncovered entries is
/// [`SeriesClassError::Encode`] naming the pass and the leaf. No allowance
/// is applied. Empty `keys` read nothing.
pub fn leaf_pass(
    pass: &str,
    leaves: &[Vec<u8>],
    key_type: KeyType,
    part_entry_count: u64,
    keys: &[Key8],
    limits: &KeyIndexLeafLimits,
    each: impl FnMut(&Key8, &[u64]),
) -> Result<PassReads, SeriesClassError> {
    if keys.is_empty() {
        return Ok(PassReads::none(pass));
    }
    let field = FieldLeaves::new(leaves, limits)?;
    leaf_pass_with(pass, &field, key_type, part_entry_count, keys, limits, each)
}

fn leaf_pass_with(
    pass: &str,
    field: &FieldLeaves<'_>,
    key_type: KeyType,
    part_entry_count: u64,
    keys: &[Key8],
    limits: &KeyIndexLeafLimits,
    mut each: impl FnMut(&Key8, &[u64]),
) -> Result<PassReads, SeriesClassError> {
    let mut reads = PassReads {
        keys: keys.len() as u64,
        ..PassReads::none(pass)
    };
    if keys.is_empty() {
        return Ok(reads);
    }
    let field_name = pass_field(pass)?;
    let fail = |leaf: Option<usize>, detail: String| {
        SeriesClassError::Encode(match leaf {
            Some(leaf) => format!("{pass} pass, leaf {leaf}: {detail}"),
            None => format!("{pass} pass: {detail}"),
        })
    };
    let mut by_leaf: BTreeMap<usize, Vec<Key8>> = BTreeMap::new();
    for key8 in keys {
        let selected = select_key_index_slice(&field.refs, field_name, key8)
            .map_err(|e| fail(None, e.to_string()))?
            .ok_or_else(|| fail(None, format!("no {field_name} leaf")))?;
        let leaf = field
            .refs
            .iter()
            .position(|r| std::ptr::eq(r, selected))
            .ok_or_else(|| fail(None, "the selected slice is not a leaf ref".to_string()))?;
        by_leaf.entry(leaf).or_default().push(*key8);
    }
    let request = KeyIndexLeafRequest {
        tenant_hash: HEADER_TENANT,
        signal: Signal::Metrics,
        part_blake3: &HEADER_PART,
        part_entry_count,
        field: field_name,
        key_type,
    };
    let mut reserve = |_: u64| Some(());
    for (index, leaf_keys) in by_leaf {
        let (leaf, leaf_ref) = (&field.leaves[index], &field.refs[index]);
        let prefix_len = u64::from(leaf_ref.prefix_len);
        let prefix = leaf.get(..prefix_len as usize).ok_or_else(|| {
            fail(
                Some(index),
                format!("prefix_len {prefix_len} past its {} bytes", leaf.len()),
            )
        })?;
        let plan = plan_key_index_leaf_set(
            prefix,
            leaf_ref,
            &request,
            &leaf_keys,
            KEY_INDEX_SET_PROBE_MAX_RUNS,
        )
        .map_err(|e| fail(Some(index), e.to_string()))?;
        reads.leaves += 1;
        reads.get_requests += 1 + plan.runs().len() as u64;
        reads.prefix_on_object_bytes += prefix_len;
        let mut runs: Vec<&[u8]> = Vec::with_capacity(plan.runs().len());
        for run in plan.runs() {
            reads.runs_on_object_bytes += run.end - run.start;
            runs.push(
                leaf.get(run.start as usize..run.end as usize)
                    .ok_or_else(|| fail(Some(index), format!("run {run:?} past the leaf")))?,
            );
        }
        let refused = |answer: String| fail(Some(index), answer);
        match plan.entry_kind() {
            KeyIndexEntryKind::Posting => {
                let mut decoder = plan.posting_decoder::<()>();
                for bytes in &runs {
                    decoder
                        .decode_next_run(bytes, limits, &mut reserve)
                        .map_err(|e| refused(format!("{e:?}")))?;
                }
                reads.decompressed_bytes += decoder.decompressed_bytes();
                match decoder.finish() {
                    KeyIndexPostingSetAnswer::Answered {
                        per_key,
                        uncovered_entry_ordinals,
                    } => {
                        if !uncovered_entry_ordinals.is_empty() {
                            return Err(refused(format!(
                                "{} uncovered entries",
                                uncovered_entry_ordinals.len()
                            )));
                        }
                        for (key8, posting) in leaf_keys.iter().zip(per_key) {
                            if let Some(values) = posting {
                                each(key8, &values);
                            }
                        }
                    }
                    KeyIndexPostingSetAnswer::Declined(decline) => {
                        return Err(refused(format!("declined: {decline:?}")));
                    }
                    KeyIndexPostingSetAnswer::Rejected(rejection) => {
                        return Err(refused(format!("rejected: {rejection}")));
                    }
                }
            }
            KeyIndexEntryKind::Entry => {
                let mut decoder = plan.decoder::<()>();
                for bytes in &runs {
                    decoder
                        .decode_next_run(bytes, limits, &mut reserve)
                        .map_err(|e| refused(format!("{e:?}")))?;
                }
                reads.decompressed_bytes += decoder.decompressed_bytes();
                match decoder.finish() {
                    KeyIndexSetAnswer::Answered {
                        per_key,
                        uncovered_entry_ordinals,
                    } => {
                        if !uncovered_entry_ordinals.is_empty() {
                            return Err(refused(format!(
                                "{} uncovered entries",
                                uncovered_entry_ordinals.len()
                            )));
                        }
                        for (key8, answer) in leaf_keys.iter().zip(per_key) {
                            if let KeyIndexKeyAnswer::Matches(matches) = answer {
                                let ordinals: Vec<u64> =
                                    matches.iter().map(|m| m.entry_ordinal).collect();
                                each(key8, &ordinals);
                            }
                        }
                    }
                    KeyIndexSetAnswer::Declined(decline) => {
                        return Err(refused(format!("declined: {decline:?}")));
                    }
                    KeyIndexSetAnswer::Rejected(rejection) => {
                        return Err(refused(format!("rejected: {rejection}")));
                    }
                }
            }
        }
    }
    reads.on_object_bytes = reads.prefix_on_object_bytes + reads.runs_on_object_bytes;
    Ok(reads)
}

/// What every candidate of one statement shares: the statement's keys and
/// sets, and the reads of `series_label` (giving `S`) and `series_class`
/// (giving `C`), which today's form and (b) read and (a), (c) and (d)
/// read the first of.
#[derive(Clone, Debug)]
pub struct SharedPasses {
    pub statement: LeafReadStatement,
    pub part_entry_count: u64,
    /// The statement's pair keys, sorted and distinct.
    pub pair_keys: Vec<Key8>,
    /// Per part ordinal: its listed object's event range overlaps the
    /// statement's window.
    pub in_window: Vec<bool>,
    /// Per part ordinal: in the window and holding a series of the
    /// statement's metric.
    pub resolved: Vec<bool>,
    /// Part ordinals holding a series that carries every pair, ascending,
    /// from the part's series.
    pub holders: Vec<u64>,
    /// `S`: the skeys every pair key's `series_label` posting holds,
    /// ascending.
    pub series: Vec<u64>,
    /// `C`: the distinct classes `series_class` gives `S`, ascending.
    pub classes: Vec<u64>,
    pub series_label: PassReads,
    pub series_class: PassReads,
}

impl SharedPasses {
    fn is_resolved(&self, ordinal: u64) -> bool {
        self.resolved
            .get(ordinal as usize)
            .copied()
            .unwrap_or(false)
    }

    fn series_keys(&self) -> Vec<Key8> {
        self.series.iter().map(|skey| skey.to_be_bytes()).collect()
    }

    fn class_keys(&self) -> Vec<Key8> {
        let mut keys: Vec<Key8> = self.classes.iter().map(|&c| key8_i64(c as i64)).collect();
        keys.sort_unstable();
        keys.dedup();
        keys
    }
}

/// `statement`'s [`SharedPasses`] over `part`, `listed` (the objects list,
/// for event times) and today's `series_label` and `series_class` leaves.
pub fn shared_passes(
    part: &PartSeries,
    listed: &[ListedObject],
    statement: &LeafReadStatement,
    today: &TodayLeaves,
    limits: &KeyIndexLeafLimits,
) -> Result<SharedPasses, SeriesClassError> {
    let label = FieldLeaves::new(&today.series_label.leaves, limits)?;
    let class = FieldLeaves::new(&today.series_class.leaves, limits)?;
    shared_passes_with(part, listed, statement, &label, &class, limits)
}

fn shared_passes_with(
    part: &PartSeries,
    listed: &[ListedObject],
    statement: &LeafReadStatement,
    label: &FieldLeaves<'_>,
    class: &FieldLeaves<'_>,
    limits: &KeyIndexLeafLimits,
) -> Result<SharedPasses, SeriesClassError> {
    let part_entry_count = part.objects.len() as u64;
    let (name_key, pair_keys) = statement_keys(&statement.id, &statement.promql)?;
    let listed_by_key: HashMap<&str, &ListedObject> =
        listed.iter().map(|o| (o.key.as_str(), o)).collect();
    let in_window: Vec<bool> = part
        .objects
        .iter()
        .map(|object| {
            listed_by_key
                .get(object.key.as_str())
                .is_some_and(|listed| statement.fetch_window.overlaps(listed))
        })
        .collect();
    let resolved: Vec<bool> = part
        .objects
        .iter()
        .zip(&in_window)
        .map(|(object, &in_window)| {
            in_window
                && object.skeys.iter().any(|skey| {
                    part.series
                        .get(skey)
                        .is_some_and(|h| h.pairs.binary_search(&name_key).is_ok())
                })
        })
        .collect();
    if !listed.iter().any(|o| o.level == "L1") {
        let resolved_objects = resolved.iter().filter(|&&r| r).count() as u64;
        if statement.holders_json_named_in_window != resolved_objects {
            return Err(SeriesClassError::LeafRead(format!(
                "statement {}: holders.json named_in_window is {}, the tool's resolved_objects \
                 is {resolved_objects}",
                statement.id, statement.holders_json_named_in_window
            )));
        }
    }
    let holders: BTreeSet<u64> = part
        .series
        .values()
        .filter(|h| pair_keys.iter().all(|k| h.pairs.binary_search(k).is_ok()))
        .flat_map(|h| h.ordinals.iter().copied())
        .collect();

    let mut postings: HashMap<Key8, Vec<u64>> = HashMap::new();
    let series_label = leaf_pass_with(
        "series_label",
        label,
        KeyType::Bytes,
        part_entry_count,
        &pair_keys,
        limits,
        |key8, values| {
            postings.insert(*key8, values.to_vec());
        },
    )?;
    let mut series: Option<BTreeSet<u64>> = None;
    for key8 in &pair_keys {
        let posting: BTreeSet<u64> = postings
            .get(key8)
            .map(|values| values.iter().copied().collect())
            .unwrap_or_default();
        series = Some(match series {
            None => posting,
            Some(so_far) => so_far.intersection(&posting).copied().collect(),
        });
    }
    let series: Vec<u64> = series.unwrap_or_default().into_iter().collect();
    let series_keys: Vec<Key8> = series.iter().map(|skey| skey.to_be_bytes()).collect();
    let mut classes: BTreeSet<u64> = BTreeSet::new();
    let series_class = leaf_pass_with(
        "series_class",
        class,
        KeyType::Id16,
        part_entry_count,
        &series_keys,
        limits,
        |_, values| classes.extend(values.iter().copied()),
    )?;
    Ok(SharedPasses {
        statement: statement.clone(),
        part_entry_count,
        pair_keys,
        in_window,
        resolved,
        holders: holders.into_iter().collect(),
        series,
        classes: classes.into_iter().collect(),
        series_label,
        series_class,
    })
}

/// A form's reads from its passes and the ordinals its answers route to.
fn form_reads(shared: &SharedPasses, passes: Vec<PassReads>, routed: &BTreeSet<u64>) -> FormReads {
    let in_window = routed
        .iter()
        .filter(|&&o| shared.in_window.get(o as usize).copied().unwrap_or(false))
        .count() as u64;
    let routed_resolved = routed.iter().filter(|&&o| shared.is_resolved(o)).count() as u64;
    let holders_resolved: Vec<u64> = shared
        .holders
        .iter()
        .copied()
        .filter(|&o| shared.is_resolved(o))
        .collect();
    let superset = holders_resolved.iter().all(|o| routed.contains(o));
    let holders_resolved = holders_resolved.len() as u64;
    FormReads {
        get_requests: passes.iter().map(|p| p.get_requests).sum(),
        on_object_bytes: passes.iter().map(|p| p.on_object_bytes).sum(),
        decompressed_bytes: passes.iter().map(|p| p.decompressed_bytes).sum(),
        passes,
        routed_objects_in_part: routed.len() as u64,
        routed_objects_in_window: in_window,
        routed_objects_resolved: routed_resolved,
        superset_of_holders: superset,
        extra_objects_resolved: routed_resolved.saturating_sub(holders_resolved),
    }
}

/// Today's form: `series_label`, `series_class`, then `class_objects` (the
/// given leaves) for `C`, routing to the entries its answers name.
pub fn today_reads(
    shared: &SharedPasses,
    class_objects: &EncodedField,
    limits: &KeyIndexLeafLimits,
) -> Result<FormReads, SeriesClassError> {
    today_reads_with(
        shared,
        &FieldLeaves::new(&class_objects.leaves, limits)?,
        limits,
    )
}

fn today_reads_with(
    shared: &SharedPasses,
    class_objects: &FieldLeaves<'_>,
    limits: &KeyIndexLeafLimits,
) -> Result<FormReads, SeriesClassError> {
    let mut routed = BTreeSet::new();
    let pass = leaf_pass_with(
        "class_objects",
        class_objects,
        KeyType::I64,
        shared.part_entry_count,
        &shared.class_keys(),
        limits,
        |_, ordinals| routed.extend(ordinals.iter().copied()),
    )?;
    Ok(form_reads(
        shared,
        vec![
            shared.series_label.clone(),
            shared.series_class.clone(),
            pass,
        ],
        &routed,
    ))
}

/// Candidate (a): `series_label`, then the whole min/max `table` (given)
/// in one GET when `S` is not empty; each skey of `S` routes, as the (a)
/// tally routes it, to the objects of its holders' shards whose range
/// covers it.
pub fn min_max_reads(
    shared: &SharedPasses,
    part: &PartSeries,
    table: &[u8],
) -> Result<FormReads, SeriesClassError> {
    let mut routed = BTreeSet::new();
    let mut pass = PassReads::none("min_max_table");
    if !shared.series.is_empty() {
        let ranges = decode_min_max(table)?;
        if ranges.len() != part.objects.len() {
            return Err(SeriesClassError::Encode(format!(
                "min_max_table: {} records for {} objects",
                ranges.len(),
                part.objects.len()
            )));
        }
        let router = MinMaxRouter::new(part, ranges);
        for skey in &shared.series {
            let shards: BTreeSet<u32> = part
                .series
                .get(skey)
                .map(|h| {
                    h.ordinals
                        .iter()
                        .filter_map(|&o| part.objects.get(o as usize))
                        .map(|object| object.shard)
                        .collect()
                })
                .unwrap_or_default();
            routed.extend(router.route(*skey, &shards));
        }
        pass = PassReads {
            keys: shared.series.len() as u64,
            get_requests: 1,
            runs_on_object_bytes: table.len() as u64,
            on_object_bytes: table.len() as u64,
            ..pass
        };
    }
    Ok(form_reads(
        shared,
        vec![shared.series_label.clone(), pass],
        &routed,
    ))
}

/// Candidate (b): `series_label`, `series_class`, then `class_postings`
/// (the given leaves) for `C`, routing to its postings.
pub fn class_postings_reads(
    shared: &SharedPasses,
    b: &EncodedField,
    limits: &KeyIndexLeafLimits,
) -> Result<FormReads, SeriesClassError> {
    class_postings_reads_with(shared, &FieldLeaves::new(&b.leaves, limits)?, limits)
}

fn class_postings_reads_with(
    shared: &SharedPasses,
    b: &FieldLeaves<'_>,
    limits: &KeyIndexLeafLimits,
) -> Result<FormReads, SeriesClassError> {
    let mut routed = BTreeSet::new();
    let pass = leaf_pass_with(
        "class_postings",
        b,
        KeyType::I64,
        shared.part_entry_count,
        &shared.class_keys(),
        limits,
        |_, ordinals| routed.extend(ordinals.iter().copied()),
    )?;
    Ok(form_reads(
        shared,
        vec![
            shared.series_label.clone(),
            shared.series_class.clone(),
            pass,
        ],
        &routed,
    ))
}

/// Candidate (c): `series_label`, then `series_postings` (the given
/// leaves) for `S`, routing to its postings.
pub fn series_postings_reads(
    shared: &SharedPasses,
    c: &EncodedField,
    limits: &KeyIndexLeafLimits,
) -> Result<FormReads, SeriesClassError> {
    series_postings_reads_with(shared, &FieldLeaves::new(&c.leaves, limits)?, limits)
}

fn series_postings_reads_with(
    shared: &SharedPasses,
    c: &FieldLeaves<'_>,
    limits: &KeyIndexLeafLimits,
) -> Result<FormReads, SeriesClassError> {
    let mut routed = BTreeSet::new();
    let pass = leaf_pass_with(
        "series_postings",
        c,
        KeyType::Id16,
        shared.part_entry_count,
        &shared.series_keys(),
        limits,
        |_, ordinals| routed.extend(ordinals.iter().copied()),
    )?;
    Ok(form_reads(
        shared,
        vec![shared.series_label.clone(), pass],
        &routed,
    ))
}

/// The maximal runs of consecutive chunk indexes (`rank /`
/// [`DIFF_MODEL_KEYFRAME_EVERY`]) of `ranks`, ascending; `ranks` may be in
/// any order and repeat.
pub fn diff_chunk_runs(ranks: &[u64]) -> Vec<Range<u64>> {
    let chunks: BTreeSet<u64> = ranks
        .iter()
        .map(|&rank| rank / DIFF_MODEL_KEYFRAME_EVERY as u64)
        .collect();
    let mut runs: Vec<Range<u64>> = Vec::new();
    for chunk in chunks {
        match runs.last_mut() {
            Some(run) if run.end == chunk => run.end = chunk + 1,
            _ => runs.push(chunk..chunk + 1),
        }
    }
    runs
}

/// Candidate (d): `series_label`, `series_rank` (the given rank field) for
/// `S` giving the class ranks `R`, then, when `R` is not empty, `model`'s
/// offset table in one GET and one GET per run of [`diff_chunk_runs`];
/// each chunk read is decoded alone, and rank `r` routes to entry `r mod
/// 64` of chunk `r / 64`.
pub fn diff_model_reads(
    shared: &SharedPasses,
    rank_field: &EncodedField,
    model: &DiffModel,
    limits: &KeyIndexLeafLimits,
) -> Result<FormReads, SeriesClassError> {
    diff_model_reads_with(
        shared,
        &FieldLeaves::new(&rank_field.leaves, limits)?,
        model,
        limits,
    )
}

fn diff_model_reads_with(
    shared: &SharedPasses,
    rank_field: &FieldLeaves<'_>,
    model: &DiffModel,
    limits: &KeyIndexLeafLimits,
) -> Result<FormReads, SeriesClassError> {
    let mut ranks: BTreeSet<u64> = BTreeSet::new();
    let series_rank = leaf_pass_with(
        "series_rank",
        rank_field,
        KeyType::Id16,
        shared.part_entry_count,
        &shared.series_keys(),
        limits,
        |_, values| ranks.extend(values.iter().copied()),
    )?;
    let ranks: Vec<u64> = ranks.into_iter().collect();
    let every = DIFF_MODEL_KEYFRAME_EVERY as u64;
    let mut routed = BTreeSet::new();
    let mut chunks = PassReads::none("diff_model_chunks");
    if !ranks.is_empty() {
        let runs = diff_chunk_runs(&ranks);
        chunks.keys = ranks.len() as u64;
        chunks.get_requests = 1 + runs.len() as u64;
        chunks.prefix_on_object_bytes = 4 * model.chunks.len() as u64;
        for chunk_index in runs.iter().flat_map(|run| run.clone()) {
            let chunk = model.chunks.get(chunk_index as usize).ok_or_else(|| {
                SeriesClassError::Encode(format!(
                    "diff_model_chunks: chunk {chunk_index} past the model's {} chunks",
                    model.chunks.len()
                ))
            })?;
            chunks.runs_on_object_bytes += chunk.len() as u64;
            chunks.decompressed_bytes += zstd::decode_all(chunk.as_slice())
                .map_err(encode_error)?
                .len() as u64;
            let lists = decode_diff_model(&DiffModel {
                chunks: vec![chunk.clone()],
                decompressed_bytes: 0,
                rank_of_class: Vec::new(),
            })?;
            let first = ranks.partition_point(|&r| r < chunk_index * every);
            let end = ranks.partition_point(|&r| r < (chunk_index + 1) * every);
            for &rank in &ranks[first..end] {
                if let Some(list) = lists.get((rank % every) as usize) {
                    routed.extend(list.iter().copied());
                }
            }
        }
        chunks.on_object_bytes = chunks.prefix_on_object_bytes + chunks.runs_on_object_bytes;
    }
    Ok(form_reads(
        shared,
        vec![shared.series_label.clone(), series_rank, chunks],
        &routed,
    ))
}

fn statement_leaf_reads(
    shared: SharedPasses,
    today: FormReads,
    a: FormReads,
    b: FormReads,
    c: FormReads,
    d: FormReads,
) -> StatementLeafReads {
    let count = |mask: &[bool]| mask.iter().filter(|&&m| m).count() as u64;
    StatementLeafReads {
        pair_keys: shared.pair_keys.len() as u64,
        series: shared.series.len() as u64,
        classes: shared.classes.len() as u64,
        objects_in_window: count(&shared.in_window),
        resolved_objects: count(&shared.resolved),
        holders_json_named_in_window: shared.statement.holders_json_named_in_window,
        holders_in_part: shared.holders.len() as u64,
        holders_resolved: shared
            .holders
            .iter()
            .filter(|&&o| shared.is_resolved(o))
            .count() as u64,
        id: shared.statement.id,
        promql: shared.statement.promql,
        fetch_window: shared.statement.fetch_window,
        holders_json_series_holders: shared.statement.holders_json_series_holders,
        today,
        a_object_min_max_skey: a,
        b_class_postings: b,
        c_series_postings: c,
        d_class_diff_model: d,
    }
}

/// A point's skey and ingest shard under [`SYNTHETIC_TENANT`].
pub fn point_route(point: &LogicalPoint, shard_count: u32) -> Result<(u64, u32), LaneError> {
    let ingest = ingest_point(&TenantId::new(SYNTHETIC_TENANT), point)?;
    Ok((
        u64::from_be_bytes(key8_id16(&ingest.series_id.0)),
        shard_for(&ingest.series_id, shard_count),
    ))
}

/// One batch's share of one ingest shard, as the model predicts it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PredictedSlice {
    pub sender: usize,
    /// The batch's position in its sender's sequence.
    pub batch: u64,
    pub shard: u32,
    /// The slice's distinct skeys, ascending.
    pub skeys: Vec<u64>,
}

/// What [`predict_classes`] returns.
#[derive(Clone, Debug)]
pub struct PredictedClasses {
    pub series: u64,
    pub classes: u64,
    pub class_size_histogram: ClassSizeHistogram,
    /// Every predicted slice, in the order the batches were cut.
    pub slices: Vec<PredictedSlice>,
}

impl PredictedClasses {
    pub fn classes_per_series(&self) -> f64 {
        if self.series == 0 {
            0.0
        } else {
            self.classes as f64 / self.series as f64
        }
    }
}

struct SliceRecorder {
    shard_count: u32,
    next_batch: Vec<u64>,
    slices: Vec<PredictedSlice>,
    holders: BTreeMap<u64, Vec<usize>>,
}

impl SliceRecorder {
    fn record(&mut self, sender: usize, chunk: &[LogicalPoint]) -> Result<(), LaneError> {
        let batch = self.next_batch[sender];
        self.next_batch[sender] += 1;
        let mut by_shard: BTreeMap<u32, Vec<u64>> = BTreeMap::new();
        for point in chunk {
            let (skey, shard) = point_route(point, self.shard_count)?;
            by_shard.entry(shard).or_default().push(skey);
        }
        for (shard, mut skeys) in by_shard {
            skeys.sort_unstable();
            skeys.dedup();
            let index = self.slices.len();
            for skey in &skeys {
                self.holders.entry(*skey).or_default().push(index);
            }
            self.slices.push(PredictedSlice {
                sender,
                batch,
                shard,
                skeys,
            });
        }
        Ok(())
    }
}

/// The classes the sender batching alone implies, with no ingest: the
/// stream is routed to `senders` senders by `series_shard` and cut into
/// batches of `batch_size` by the lane's `Producer` (buffers kept across
/// steps; each sender's partial batch sent at the end); each batch's points
/// go to ingest shard `shard_for(series_id, shard_count)`; and each (batch,
/// shard) slice is taken to be one object, as a sender with one request in
/// flight and a strict ack produces when no other sender shares the flush.
/// A class is a distinct set of slices among the series.
pub fn predict_classes<S: SampleBatches + ?Sized>(
    stream: &mut S,
    senders: usize,
    batch_size: usize,
    shard_count: u32,
) -> Result<PredictedClasses, SeriesClassError> {
    let senders = senders.max(1);
    let mut producer = Producer::new(Receiver::Ravel, senders, batch_size.max(1));
    let mut recorder = SliceRecorder {
        shard_count: shard_count.max(1),
        next_batch: vec![0; senders],
        slices: Vec::new(),
        holders: BTreeMap::new(),
    };
    while let Some(full) =
        producer.round(stream, |p| series_shard(p, senders), || Duration::ZERO)?
    {
        for (sender, chunk) in full {
            recorder.record(sender, &chunk)?;
        }
    }
    for (sender, buffer) in producer.buffers.iter_mut().enumerate() {
        let chunk = std::mem::take(buffer);
        if !chunk.is_empty() {
            recorder.record(sender, &chunk)?;
        }
    }
    let mut class_sizes: HashMap<&[usize], u64> = HashMap::new();
    for slices in recorder.holders.values() {
        *class_sizes.entry(slices.as_slice()).or_insert(0) += 1;
    }
    let classes = class_sizes.len() as u64;
    let class_size_histogram = ClassSizeHistogram::of(class_sizes.values().copied());
    Ok(PredictedClasses {
        series: recorder.holders.len() as u64,
        classes,
        class_size_histogram,
        slices: recorder.slices,
    })
}

/// A synthetic run's parameters.
#[derive(Clone, Debug, Serialize)]
pub struct SyntheticConfig {
    pub senders: usize,
    pub series_per_sender: u64,
    pub batch_size: usize,
    pub steps: u64,
    /// One instance-step in N misses its scrape; 0 disables it.
    pub missing_one_in: u64,
    #[serde(serialize_with = "serialize_millis")]
    pub max_flush_delay: Duration,
    pub shard_count: u32,
    /// Replaces the manifest's seed when set.
    pub seed: Option<u64>,
}

fn serialize_millis<S: serde::Serializer>(d: &Duration, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_u64(d.as_millis() as u64)
}

impl SyntheticConfig {
    /// The manifest and the scaled cardinality profile: `senders x
    /// series_per_sender` active series (split across the manifest's
    /// families by their permille shares), `steps` scrapes, no churn, and
    /// the missing-scrape rate replaced by `missing_one_in`. The other
    /// anomalies keep the manifest's rates.
    pub fn workload(&self) -> Result<(WorkloadFile, Profile), SeriesClassError> {
        let mut workload: WorkloadFile = serde_json::from_str(WORKLOAD_JSON)
            .map_err(|e| SeriesClassError::Config(format!("workload manifest: {e}")))?;
        if let Some(seed) = self.seed {
            workload.seed = seed;
        }
        workload.generator.anomalies.missing_sample_one_in = self.missing_one_in;
        let mut profile = workload
            .profile("cardinality")
            .cloned()
            .ok_or_else(|| SeriesClassError::Config("no cardinality profile".to_string()))?;
        let active = self.senders as u64 * self.series_per_sender;
        profile.active_series = active;
        profile.samples_per_series = self.steps;
        profile.duration_secs = self.steps * profile.scrape_interval_secs;
        profile.total_samples = active * self.steps;
        profile.churn_basis_points_per_hour = 0;
        Ok((workload, profile))
    }

    /// The first scrape's timestamp: the start of [`SYNTHETIC_BASE_HOUR`].
    pub fn base_ts_ms(&self) -> i64 {
        i64::from(SYNTHETIC_BASE_HOUR) * 3_600_000
    }

    /// [`predict_classes`] over this run's stream.
    pub fn predict(&self) -> Result<PredictedClasses, SeriesClassError> {
        let (workload, profile) = self.workload()?;
        let generator = Generator::for_profile(&workload, &profile, self.base_ts_ms());
        let mut stream = GeneratedStream::new(generator, self.steps);
        predict_classes(&mut stream, self.senders, self.batch_size, self.shard_count)
    }
}

/// A wall clock started at a fixed hour: `base + elapsed`, so the age
/// trigger runs on real time and the ingest hour is the same on every run.
struct OffsetClock {
    base_ns: i64,
    origin: Instant,
}

impl Clock for OffsetClock {
    fn now_ns(&self) -> i64 {
        self.base_ns
            .saturating_add(i64::try_from(self.origin.elapsed().as_nanos()).unwrap_or(i64::MAX))
    }
}

/// What [`drive_synthetic`] returns.
#[derive(Clone, Debug)]
pub struct SyntheticPart {
    /// Every L0 object of the run with its series.
    pub objects: Vec<ObjectSeries>,
    /// The fold's own figures for the one part.
    pub fold: SeriesIndexOverCapPart,
    /// Strict writes acknowledged.
    pub writes: u64,
    /// Distinct commit tokens the acks returned.
    pub commit_tokens: u64,
    pub ingest_hours: Vec<u32>,
    pub ingest_secs: f64,
    pub fold_secs: f64,
}

async fn send_loop(
    router: Arc<IngestRouter>,
    tenant: TenantId,
    mut batches: tokio::sync::mpsc::Receiver<Vec<IngestPoint>>,
    results: tokio::sync::mpsc::UnboundedSender<Result<Vec<CommitToken>, String>>,
) {
    while let Some(points) = batches.recv().await {
        let written = router
            .write_values(
                tenant.clone(),
                points,
                WriteMode::Strict,
                Duration::from_secs(120),
            )
            .await;
        let failed = written.is_err();
        let sent = results.send(written.map(|r| r.tokens).map_err(|e| e.to_string()));
        if sent.is_err() || failed {
            return;
        }
    }
}

/// Drives `config`'s stream through the real ingest flush path and folds
/// it: the lane's `Producer` cuts per-sender batches (routed by
/// `series_shard`), each of `config.senders` tasks writes its batches with
/// `IngestRouter::write_values` and `WriteMode::Strict` one at a time, the
/// fold runs with `metrics_label_index`, `build_key_index_leaves` and
/// `metrics_series_index` on and `metrics_series_index_max_ratio_ppm` 1 (a
/// cap of a millionth of the part's object bytes, so the fold reports the
/// part as over its cap with its own figures; a run whose fold reports other
/// than exactly one over-cap part is an error), and every L0 object is read
/// back with the ingest hour of the commit token that names it.
pub async fn drive_synthetic(config: &SyntheticConfig) -> Result<SyntheticPart, SeriesClassError> {
    let senders = config.senders.max(1);
    let shard_count = config.shard_count.max(1);
    let (workload, profile) = config.workload()?;
    let generator = Generator::for_profile(&workload, &profile, config.base_ts_ms());
    let mut stream = GeneratedStream::new(generator, config.steps);

    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let clock = Arc::new(OffsetClock {
        base_ns: i64::from(SYNTHETIC_BASE_HOUR) * NS_PER_HOUR + 1_000_000_000,
        origin: Instant::now(),
    });
    let ingest_config = IngestConfig {
        shard_count,
        max_flush_delay: config.max_flush_delay,
        ..IngestConfig::default()
    };
    let router = Arc::new(IngestRouter::new(
        ingest_config,
        Arc::clone(&store),
        Signal::Metrics,
        Arc::clone(&clock) as Arc<dyn Clock>,
        Arc::new(PendingAckBudget::new(0)),
    ));
    let tenant = TenantId::new(SYNTHETIC_TENANT);

    let started = Instant::now();
    let (results_tx, mut results_rx) = tokio::sync::mpsc::unbounded_channel();
    let mut tasks = tokio::task::JoinSet::new();
    let mut queues = Vec::with_capacity(senders);
    for _ in 0..senders {
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        tasks.spawn(send_loop(
            Arc::clone(&router),
            tenant.clone(),
            rx,
            results_tx.clone(),
        ));
        queues.push(tx);
    }
    drop(results_tx);

    let mut producer = Producer::new(Receiver::Ravel, senders, config.batch_size.max(1));
    let mut queued: Result<(), SeriesClassError> = Ok(());
    'produce: {
        loop {
            let full = match producer.round(
                &mut stream,
                |p| series_shard(p, senders),
                || Duration::ZERO,
            ) {
                Ok(Some(full)) => full,
                Ok(None) => break,
                Err(e) => {
                    queued = Err(e.into());
                    break 'produce;
                }
            };
            for (sender, chunk) in full {
                if let Err(e) = queue(&tenant, &queues[sender], &chunk).await {
                    queued = Err(e);
                    break 'produce;
                }
            }
        }
        for sender in 0..senders {
            let chunk = std::mem::take(&mut producer.buffers[sender]);
            if !chunk.is_empty()
                && let Err(e) = queue(&tenant, &queues[sender], &chunk).await
            {
                queued = Err(e);
                break 'produce;
            }
        }
    }
    drop(queues);
    let mut tokens: Vec<CommitToken> = Vec::new();
    let mut writes = 0u64;
    let mut write_error = None;
    while let Some(result) = results_rx.recv().await {
        match result {
            Ok(t) => {
                writes += 1;
                tokens.extend(t);
            }
            Err(e) => write_error = Some(e),
        }
    }
    while tasks.join_next().await.is_some() {}
    if let Some(e) = write_error {
        return Err(SeriesClassError::Ingest(format!(
            "a strict write failed: {e}"
        )));
    }
    queued?;
    router.flush_all().await;
    let ingest_secs = started.elapsed().as_secs_f64();

    let tenant_hash = tenant.hash();
    let now_ns = clock.now_ns();
    let hour = u32::try_from(now_ns.div_euclid(NS_PER_HOUR))
        .map_err(|_| SeriesClassError::Fold("clock has no ingest hour".to_string()))?;
    let catalog = Catalog::new(
        Arc::clone(&store),
        CatalogConfig {
            shard_count,
            build_key_index_leaves: true,
            metrics_label_index: true,
            metrics_series_index: true,
            metrics_series_index_max_ratio_ppm: 1,
            ..CatalogConfig::default()
        },
    )
    .map_err(|e| SeriesClassError::Fold(e.to_string()))?;
    let fold_started = Instant::now();
    let report = catalog
        .fold_with_seal_through(
            &tenant_hash,
            Signal::Metrics,
            uuid::Uuid::new_v4(),
            now_ns,
            &[],
            None,
            &RefoldRequest::new(),
            Some(hour),
        )
        .await
        .map_err(|e| SeriesClassError::Fold(e.to_string()))?;
    let fold_secs = fold_started.elapsed().as_secs_f64();
    let mut parts = report.metrics_series_index_over_cap_parts;
    if parts.len() != 1 {
        return Err(SeriesClassError::Fold(format!(
            "the fold reported {} over-cap metrics parts; the run expects exactly one",
            parts.len()
        )));
    }
    let fold = parts.remove(0);

    let mut hour_of: HashMap<(u32, [u8; 16], u64, u64), u32> = HashMap::new();
    for token in &tokens {
        hour_of.insert(
            (
                token.shard,
                *token.writer_id.as_bytes(),
                token.epoch,
                token.seq,
            ),
            token.ingest_hour_bucket,
        );
    }
    let listed = list_all(store.as_ref(), &format!("t/{}/", tenant_hash.to_hex()))
        .await
        .map_err(|e| SeriesClassError::Store(e.to_string()))?;
    let mut objects = Vec::new();
    for meta in listed {
        let Ok(parsed) = parse_data_key(&meta.key) else {
            continue;
        };
        if parsed.signal != Signal::Metrics {
            continue;
        }
        let writer_id = *parsed.writer_id.as_bytes();
        let fail = |detail: String| SeriesClassError::Object {
            key: meta.key.clone(),
            detail,
        };
        let hour = *hour_of
            .get(&(parsed.shard, writer_id, parsed.epoch, parsed.seq))
            .ok_or_else(|| fail("no commit token names it".to_string()))?;
        let bytes = store
            .get(&meta.key, GetRange::Full)
            .await
            .map_err(|e| fail(e.to_string()))?
            .data;
        let series = object_series(&bytes).map_err(fail)?;
        objects.push(ObjectSeries {
            key: meta.key.clone(),
            order: ObjectOrder {
                ingest_hour_bucket: hour,
                shard: parsed.shard,
                writer_id,
                epoch: parsed.epoch,
                seq: parsed.seq,
            },
            series,
        });
    }
    let ingest_hours: BTreeSet<u32> = objects.iter().map(|o| o.order.ingest_hour_bucket).collect();
    Ok(SyntheticPart {
        objects,
        fold,
        writes,
        commit_tokens: hour_of.len() as u64,
        ingest_hours: ingest_hours.into_iter().collect(),
        ingest_secs,
        fold_secs,
    })
}

async fn queue(
    tenant: &TenantId,
    queue: &tokio::sync::mpsc::Sender<Vec<IngestPoint>>,
    chunk: &[LogicalPoint],
) -> Result<(), SeriesClassError> {
    let points = chunk
        .iter()
        .map(|p| ingest_point(tenant, p))
        .collect::<Result<Vec<_>, _>>()?;
    queue
        .send(points)
        .await
        .map_err(|_| SeriesClassError::Ingest("a sender stopped before the stream ended".into()))
}

/// Whether `report` equals the fold's own figures for the part: classes,
/// series, and each of the three fields' pairs and encoded bytes.
pub fn matches_fold(report: &SeriesClassReport, fold: &SeriesIndexOverCapPart) -> bool {
    let today = [
        (METRICS_SERIES_LABEL_FIELD, &report.today.series_label),
        (METRICS_SERIES_CLASS_FIELD, &report.today.series_class),
        (METRICS_CLASS_OBJECTS_FIELD, &report.today.class_objects),
    ];
    report.classes == fold.classes
        && report.series == fold.series
        && today.iter().all(|(field, cost)| {
            fold.field_pairs.get(*field) == Some(&cost.pairs)
                && fold.field_bytes.as_ref().and_then(|b| b.get(*field)) == Some(&cost.bytes)
        })
}

/// A synthetic run's figures beside the analysis.
#[derive(Clone, Debug, Serialize)]
pub struct SyntheticSummary {
    pub config: SyntheticConfig,
    pub predicted_series: u64,
    pub predicted_classes: u64,
    pub predicted_classes_per_series: f64,
    pub predicted_class_size_histogram: ClassSizeHistogram,
    /// The analysis' classes over the predicted classes.
    pub measured_over_predicted_classes: f64,
    /// The fold's own figures for the part (series-index cap ratio 1 ppm).
    pub fold: SeriesIndexOverCapPart,
    /// [`matches_fold`] of the analysis against `fold`.
    pub analysis_matches_fold: bool,
    pub writes: u64,
    pub commit_tokens: u64,
    pub ingest_hours: Vec<u32>,
    pub ingest_secs: f64,
    pub fold_secs: f64,
}

/// What an objects-mode run read.
#[derive(Clone, Debug, Serialize)]
pub struct ObjectsInput {
    pub listed: u64,
    pub l0_loaded: u64,
    /// Listed L1 objects skipped in a list holding an L0 object: an L0 key
    /// carries no ingest hour, so the two levels cannot be put in one part
    /// order. Zero for a list with no L0 object, whose L1 objects are loaded.
    /// A level other than L0 or L1 is refused.
    pub skipped_not_l0: u64,
    /// L1 objects loaded from a list holding no L0 object; absent when zero.
    #[serde(skip_serializing_if = "is_zero")]
    pub l1_loaded: u64,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

impl ObjectsInput {
    /// The input of a run over `listed` that loaded `loaded` objects.
    fn of(listed: &[ListedObject], loaded: usize) -> Self {
        let loaded = loaded as u64;
        let l1 = listed.iter().filter(|o| o.level == "L1").count() as u64;
        if has_l0(listed) {
            ObjectsInput {
                listed: listed.len() as u64,
                l0_loaded: loaded,
                skipped_not_l0: l1,
                l1_loaded: 0,
            }
        } else {
            ObjectsInput {
                listed: listed.len() as u64,
                l0_loaded: 0,
                skipped_not_l0: 0,
                l1_loaded: loaded,
            }
        }
    }
}

fn has_l0(listed: &[ListedObject]) -> bool {
    listed.iter().any(|o| o.level == "L0")
}

impl SeriesClassRun {
    /// Whether this is a synthetic run whose analysis does not match the
    /// fold's own figures.
    pub fn disagrees_with_fold(&self) -> bool {
        self.synthetic
            .as_ref()
            .is_some_and(|summary| !summary.analysis_matches_fold)
    }
}

/// The JSON document the bin writes.
#[derive(Clone, Debug, Serialize)]
pub struct SeriesClassRun {
    pub tool: String,
    /// `synthetic` or `objects`.
    pub mode: String,
    pub synthetic: Option<SyntheticSummary>,
    pub objects_input: Option<ObjectsInput>,
    pub order_basis: String,
    pub timing_note: String,
    pub report: SeriesClassReport,
    /// Objects mode with named statements only ([`run_objects_reads`]);
    /// absent from the document otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub leaf_reads: Option<LeafReadReport>,
}

/// Runs `config` end to end: the prediction, the synthetic ingest and fold,
/// and the analysis of the part.
pub async fn run_synthetic(config: &SyntheticConfig) -> Result<SeriesClassRun, SeriesClassError> {
    let predicted = config.predict()?;
    let part = drive_synthetic(config).await?;
    let report = analyze(part.objects)?;
    let analysis_matches_fold = matches_fold(&report, &part.fold);
    Ok(SeriesClassRun {
        tool: "metricsbench_series_classes".to_string(),
        mode: "synthetic".to_string(),
        synthetic: Some(SyntheticSummary {
            config: config.clone(),
            predicted_series: predicted.series,
            predicted_classes: predicted.classes,
            predicted_classes_per_series: predicted.classes_per_series(),
            predicted_class_size_histogram: predicted.class_size_histogram,
            measured_over_predicted_classes: if predicted.classes == 0 {
                0.0
            } else {
                report.classes as f64 / predicted.classes as f64
            },
            fold: part.fold,
            analysis_matches_fold,
            writes: part.writes,
            commit_tokens: part.commit_tokens,
            ingest_hours: part.ingest_hours,
            ingest_secs: part.ingest_secs,
            fold_secs: part.fold_secs,
        }),
        objects_input: None,
        order_basis: SYNTHETIC_ORDER_NOTE.to_string(),
        timing_note: TIMING_NOTE.to_string(),
        report,
        leaf_reads: None,
    })
}

/// The order of every object an objects-mode run over `listed` loads, with
/// its index in `listed`, in part order (by [`ObjectOrder`], then key). No
/// object is read.
///
/// A list holding an L0 line gives each L0 object its order from its data
/// key with the hour taken as 0 and leaves its L1 lines out. A list with no
/// L0 line gives each L1 object the order the fold gives its entry, read
/// from its key: the ingest hour, the shard, the input-set hash prefix (8
/// bytes, then 8 zero bytes) as the writer id, the part index as the epoch,
/// and seq 0.
///
/// Refused, in this order: a level other than L0 or L1 on any line; for a
/// list with no L0 line, the first key in list order that is not an L1 part
/// key; then, for such a list, the first pair of objects in part order whose
/// orders are equal.
pub fn listed_part_order(
    listed: &[ListedObject],
) -> Result<Vec<(ObjectOrder, usize)>, SeriesClassError> {
    let fail = |key: &str, detail: String| SeriesClassError::Object {
        key: key.to_string(),
        detail,
    };
    for listed_object in listed {
        match listed_object.level.as_str() {
            "L0" | "L1" => {}
            other => {
                return Err(fail(&listed_object.key, format!("unknown level `{other}`")));
            }
        }
    }
    let l0 = has_l0(listed);
    let mut order: Vec<(ObjectOrder, usize)> = Vec::new();
    for (index, listed_object) in listed.iter().enumerate() {
        let key = listed_object.key.as_str();
        let object_order = if l0 {
            if listed_object.level != "L0" {
                continue;
            }
            let parsed = parse_data_key(key).map_err(|e| fail(key, e.to_string()))?;
            ObjectOrder {
                ingest_hour_bucket: 0,
                shard: parsed.shard,
                writer_id: *parsed.writer_id.as_bytes(),
                epoch: parsed.epoch,
                seq: parsed.seq,
            }
        } else {
            let parsed = parse_l1_part_key(key).map_err(|e| fail(key, e.to_string()))?;
            let prefix = u64::from_str_radix(&parsed.input_set_hash16, 16)
                .map_err(|e| fail(key, format!("input set hash: {e}")))?;
            let mut writer_id = [0u8; 16];
            writer_id[..8].copy_from_slice(&prefix.to_be_bytes());
            ObjectOrder {
                ingest_hour_bucket: parsed.ingest_hour_bucket,
                shard: parsed.shard,
                writer_id,
                epoch: u64::from(parsed.part_index),
                seq: 0,
            }
        };
        order.push((object_order, index));
    }
    order.sort_by(|a, b| {
        a.0.cmp(&b.0)
            .then_with(|| listed[a.1].key.cmp(&listed[b.1].key))
    });
    if !l0 && let Some(pair) = order.windows(2).find(|pair| pair[0].0 == pair[1].0) {
        return Err(fail(
            &listed[pair[1].1].key,
            format!(
                "its part order equals that of {}; the two cannot be numbered as the fold \
                 numbers them",
                listed[pair[0].1].key
            ),
        ));
    }
    Ok(order)
}

/// Loads the objects of a downloaded part that [`listed_part_order`] orders:
/// `listed` as `catalog list --json` prints them, `read(key)` their bytes,
/// read in list order.
pub fn load_listed_objects(
    listed: &[crate::metrics_holders::ListedObject],
    mut read: impl FnMut(&str) -> Result<Vec<u8>, String>,
) -> Result<(Vec<ObjectSeries>, ObjectsInput), SeriesClassError> {
    let mut order_of: Vec<Option<ObjectOrder>> = vec![None; listed.len()];
    for (object_order, index) in listed_part_order(listed)? {
        order_of[index] = Some(object_order);
    }
    let mut objects = Vec::new();
    for (listed_object, object_order) in listed.iter().zip(order_of) {
        let Some(order) = object_order else {
            continue;
        };
        let key = &listed_object.key;
        let fail = |detail: String| SeriesClassError::Object {
            key: key.clone(),
            detail,
        };
        let bytes = read(key).map_err(fail)?;
        let series = object_series(&bytes).map_err(fail)?;
        objects.push(ObjectSeries {
            key: key.clone(),
            order,
            series,
        });
    }
    let input = ObjectsInput::of(listed, objects.len());
    Ok((objects, input))
}

/// The [`PartSeries`] [`part_series`] builds from [`load_listed_objects`]'s
/// objects, read one object at a time. [`listed_part_order`] gives the part
/// order and its refusals before any object is read; the objects are then
/// read in part order, each decoded by [`object_series`] and dropped before
/// the next is read, so only one object's bytes and series list exist at
/// once. Each series' ordinal list is allocated at its exact holder count
/// after the last object. A read or decode error names the first failing
/// object in part order, where [`load_listed_objects`] names the first in
/// list order; the bin's exit code for both (66) is the same.
pub fn load_part_series(
    listed: &[crate::metrics_holders::ListedObject],
    mut read: impl FnMut(&str) -> Result<Vec<u8>, String>,
) -> Result<(PartSeries, ObjectsInput), SeriesClassError> {
    let order = listed_part_order(listed)?;

    // Per series: its holder count and the union of its pair sets.
    let mut acc: HashMap<u64, (u64, Vec<Key8>)> = HashMap::new();
    let mut objects = Vec::with_capacity(order.len());
    for (object_order, index) in &order {
        let key = listed[*index].key.as_str();
        let fail = |detail: String| SeriesClassError::Object {
            key: key.to_string(),
            detail,
        };
        let mut series = {
            let bytes = read(key).map_err(fail)?;
            object_series(&bytes).map_err(fail)?
        };
        series.sort_unstable_by_key(|(skey, _)| *skey);
        let mut skeys: Vec<u64> = Vec::with_capacity(series.len());
        for (skey, pairs) in series {
            let entry = acc.entry(skey).or_default();
            if skeys.last() != Some(&skey) {
                skeys.push(skey);
                entry.0 += 1;
            }
            union_sorted(&mut entry.1, pairs);
        }
        skeys.shrink_to_fit();
        objects.push(PartObject {
            key: key.to_string(),
            shard: object_order.shard,
            skeys,
        });
    }

    let mut sorted: Vec<(u64, (u64, Vec<Key8>))> = acc.into_iter().collect();
    sorted.sort_unstable_by_key(|(skey, _)| *skey);
    let index: HashMap<u64, usize> = sorted
        .iter()
        .enumerate()
        .map(|(i, (skey, _))| (*skey, i))
        .collect();
    let mut holders: Vec<SeriesHolders> = sorted
        .iter_mut()
        .map(|(_, (count, pairs))| SeriesHolders {
            ordinals: Vec::with_capacity(*count as usize),
            pairs: std::mem::take(pairs),
        })
        .collect();
    for (ordinal, object) in objects.iter().enumerate() {
        for skey in &object.skeys {
            holders[index[skey]].ordinals.push(ordinal as u64);
        }
    }
    drop(index);
    let series: BTreeMap<u64, SeriesHolders> = sorted
        .into_iter()
        .map(|(skey, _)| skey)
        .zip(holders)
        .collect();
    let input = ObjectsInput::of(listed, objects.len());
    Ok((PartSeries { objects, series }, input))
}

/// Merges ascending, deduped `add` into ascending, deduped `into`.
fn union_sorted(into: &mut Vec<Key8>, add: Vec<Key8>) {
    if *into == add {
        return;
    }
    if into.is_empty() {
        *into = add;
        return;
    }
    let mut merged = Vec::with_capacity(into.len() + add.len());
    let (mut i, mut j) = (0usize, 0usize);
    while i < into.len() && j < add.len() {
        match into[i].cmp(&add[j]) {
            std::cmp::Ordering::Less => {
                merged.push(into[i]);
                i += 1;
            }
            std::cmp::Ordering::Greater => {
                merged.push(add[j]);
                j += 1;
            }
            std::cmp::Ordering::Equal => {
                merged.push(into[i]);
                i += 1;
                j += 1;
            }
        }
    }
    merged.extend_from_slice(&into[i..]);
    merged.extend_from_slice(&add[j..]);
    merged.shrink_to_fit();
    *into = merged;
}

/// Which analysis objects mode runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ObjectsPath {
    /// [`load_part_series`] then [`analyze_part`].
    Streaming,
    /// [`load_listed_objects`] then [`analyze_whole_load`]: every object's
    /// series list and every `class_objects` entry held at once. Kept only
    /// to compare against `Streaming`.
    WholeLoad,
}

/// Analyzes a downloaded part on the [`ObjectsPath::Streaming`] path at the
/// default body ceiling.
pub fn run_objects(
    listed: &[crate::metrics_holders::ListedObject],
    read: impl FnMut(&str) -> Result<Vec<u8>, String>,
) -> Result<SeriesClassRun, SeriesClassError> {
    run_objects_at(
        listed,
        read,
        &KeyIndexLeafLimits::default(),
        ObjectsPath::Streaming,
    )
}

/// Analyzes a downloaded part on `path`, encoding every field at the body
/// ceiling `limits` gives.
pub fn run_objects_at(
    listed: &[crate::metrics_holders::ListedObject],
    read: impl FnMut(&str) -> Result<Vec<u8>, String>,
    limits: &KeyIndexLeafLimits,
    path: ObjectsPath,
) -> Result<SeriesClassRun, SeriesClassError> {
    let (report, input) = match path {
        ObjectsPath::Streaming => {
            let (part, input) = load_part_series(listed, read)?;
            (analyze_part(part, limits)?, input)
        }
        ObjectsPath::WholeLoad => {
            let (objects, input) = load_listed_objects(listed, read)?;
            (analyze_whole_load(objects, limits)?, input)
        }
    };
    Ok(SeriesClassRun {
        tool: "metricsbench_series_classes".to_string(),
        mode: "objects".to_string(),
        synthetic: None,
        objects_input: Some(input),
        order_basis: objects_order_basis(listed).to_string(),
        timing_note: TIMING_NOTE.to_string(),
        report,
        leaf_reads: None,
    })
}

/// The `order_basis` of an objects-mode run over `listed`.
fn objects_order_basis(listed: &[ListedObject]) -> &'static str {
    if has_l0(listed) {
        OBJECTS_ORDER_NOTE
    } else {
        OBJECTS_L1_ORDER_NOTE
    }
}

/// [`run_objects_at`] on the [`ObjectsPath::Streaming`] path
/// ([`load_part_series`], then [`analyze_part_reads`]) with the leaf reads
/// of `statements`, which `leaf_reads` carries; the rest of the run is the
/// one [`run_objects_at`] gives. Before any object is read, a list with no
/// L0 object is [`SeriesClassError::LeafRead`]: leaf reads are modelled on
/// L0 objects only. Then a statement whose holders.json `objects_l0` or
/// `objects_l1` differs from `listed`'s L0 or L1 count is refused the same
/// way: the file belongs to another part. When no listed object is L1, a
/// statement whose `named_in_window` differs from its `resolved_objects` is
/// refused the same way.
pub fn run_objects_reads(
    listed: &[ListedObject],
    read: impl FnMut(&str) -> Result<Vec<u8>, String>,
    limits: &KeyIndexLeafLimits,
    statements: &[LeafReadStatement],
) -> Result<SeriesClassRun, SeriesClassError> {
    let level_count = |level: &str| listed.iter().filter(|o| o.level == level).count() as u64;
    let (l0, l1) = (level_count("L0"), level_count("L1"));
    if !has_l0(listed) {
        return Err(SeriesClassError::LeafRead(format!(
            "leaf reads need L0 objects; the objects list has {l1} L1 objects and no L0 object"
        )));
    }
    for statement in statements {
        if statement.holders_json_objects_l0 != l0 {
            return Err(SeriesClassError::LeafRead(format!(
                "holders.json objects_l0 is {}, the objects list has {l0} L0 objects",
                statement.holders_json_objects_l0
            )));
        }
        if statement.holders_json_objects_l1 != l1 {
            return Err(SeriesClassError::LeafRead(format!(
                "holders.json objects_l1 is {}, the objects list has {l1} L1 objects",
                statement.holders_json_objects_l1
            )));
        }
    }
    let (part, input) = load_part_series(listed, read)?;
    let (report, leaf_reads) = analyze_part_reads(part, limits, listed, statements)?;
    Ok(SeriesClassRun {
        tool: "metricsbench_series_classes".to_string(),
        mode: "objects".to_string(),
        synthetic: None,
        objects_input: Some(input),
        order_basis: OBJECTS_ORDER_NOTE.to_string(),
        timing_note: TIMING_NOTE.to_string(),
        report,
        leaf_reads: Some(leaf_reads),
    })
}

/// The note every report carries on which figures depend on flush timing.
pub const TIMING_NOTE: &str = "synthetic: the ordinal-gap histogram and its entropy, the class \
     counts of a run with more than one sender, and the bytes of candidates (b), (c) and (d) \
     depend on how flushes cut the stream (flush delay, sender count, request latency); values \
     from a synthetic MemoryStore run do not carry over to a part ingested on S3";

/// The note an objects-mode report carries on its part order.
pub const OBJECTS_ORDER_NOTE: &str = "objects mode: the ingest hour of a downloaded object is \
     unknown, so the part order is (shard, writer id, epoch, seq) with the hour taken as 0; the \
     fold orders by hour first, so ordinals (and the gap histogram, the class_objects and \
     candidate bytes) can differ from the fold's where the part spans several hours; listed L1 \
     objects are skipped (objects_input.skipped_not_l0), so ordinals run over the L0 objects \
     only, and where the part holds L1 entries the ordinal-derived figures can differ from the \
     fold's, which numbers L1 and L0 entries together";

/// The note an objects-mode report over a list with no L0 object carries on
/// its part order.
pub const OBJECTS_L1_ORDER_NOTE: &str = "objects mode, L1 list: the part order is the fold's \
     (ingest hour, shard, writer id, epoch, seq); each L1 object's hour, shard, input-set hash \
     prefix (8 bytes, as the writer id) and part index (as the epoch) come from its key and its \
     seq is 0; this matches the fold's order unless two of its records of one hour and shard \
     share that prefix, and objects whose orders are equal are refused; a list holding an L0 \
     object is ordered as OBJECTS_ORDER_NOTE says";

/// The note a synthetic report carries on its part order.
pub const SYNTHETIC_ORDER_NOTE: &str = "synthetic mode: the part order is (ingest hour, shard, \
     writer id, epoch, seq), the hour taken from the commit token each strict write returned";
