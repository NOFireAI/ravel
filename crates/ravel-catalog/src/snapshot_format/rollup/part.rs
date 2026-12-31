//! The rollup part (`.rday`): the RRD1 envelope, the dictionary and row index
//! a reader GETs together, and one checksummed rows block per series.

use std::collections::{BTreeSet, HashSet};
use std::ops::Range;

use prost::Message;
use ravel_proto::catalog::v1::{RollupHourSources, RollupPartHeader};
use ravel_types::{Label, LabelSet, SeriesId, TenantHash};

use super::row::{decode_hour_rows, encode_hour_rows};
use super::{
    CRC_LEN, Cursor, LABEL_OVERHEAD_BYTES, PREFIX_LEN, ROLLUP_HOURS_PER_DAY,
    ROLLUP_MAX_EXPANDED_LABEL_BYTES, ROLLUP_PART_FORMAT_VERSION, ROLLUP_PART_MAGIC,
    ROLLUP_RESOLUTION_SECONDS, RollupFormatError, RollupHourRows, check_day, check_header,
    check_ingest_hours, fixed, metrics_signal, put_len, put_uvarint, read_envelope, seal, unseal,
    write_envelope,
};
use crate::fold::rollup_part_object_key;

/// Bytes of one row-index entry: series id, offset, length, crc32c.
const ROW_INDEX_ENTRY_LEN: usize = 16 + 8 + 4 + 4;

/// The fewest bytes of a dictionary series record: its id and a label count.
const MIN_SERIES_LEN: usize = 16 + 1;

/// A series' identity and labels, `__name__` included. The id is not checked
/// against the labels: that needs the tenant id, which the catalog does not
/// store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RollupSeries {
    pub series_id: SeriesId,
    pub labels: LabelSet,
}

/// One series of a part.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RollupSeriesRows {
    pub series: RollupSeries,
    pub hours: RollupHourRows,
}

/// The content of a rollup part.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RollupPart {
    pub tenant_hash: [u8; 16],
    /// UTC event day, unix days.
    pub day: u32,
    /// The ingest hours (unix hours, both inclusive) the sources sit in.
    pub min_ingest_hour: u32,
    pub max_ingest_hour: u32,
    /// Per event hour, the content hash of each source snapshot entry,
    /// strictly ascending. 24 lists.
    pub hour_sources: Vec<Vec<[u8; 32]>>,
    /// Strictly ascending by series id once decoded; the encoder sorts.
    pub series: Vec<RollupSeriesRows>,
}

/// What a manifest records about a part: enough to GET its dictionary and row
/// index, and through them any series' rows, with no footer or header read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RollupPartRef {
    pub key: String,
    pub blake3: [u8; 32],
    pub size: u64,
    pub first_series_id: SeriesId,
    pub last_series_id: SeriesId,
    pub dictionary_offset: u64,
    pub dictionary_len: u64,
    pub row_index_offset: u64,
    pub row_index_len: u64,
}

/// An encoded part and the manifest entry that names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedRollupPart {
    pub bytes: Vec<u8>,
    pub part_ref: RollupPartRef,
}

/// Where one series' rows block lies in the object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RollupRowIndexEntry {
    pub series_id: SeriesId,
    offset: u64,
    len: u32,
    crc32c: u32,
}

impl RollupRowIndexEntry {
    /// The byte range of the series' rows block.
    pub fn rows_range(&self) -> Range<u64> {
        self.offset..self.offset + u64::from(self.len)
    }
}

/// The dictionary and row index of a part, entry `i` of each naming the same
/// series.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedRollupCatalog {
    pub series: Vec<RollupSeries>,
    pub row_index: Vec<RollupRowIndexEntry>,
}

/// blake3 of an event hour's source list: the 32-byte content hashes in
/// ascending order, concatenated. Refuses a list that is not strictly
/// ascending.
pub fn rollup_coverage_digest(sources: &[[u8; 32]]) -> Option<[u8; 32]> {
    ascending(sources).then(|| *blake3::hash(sources.as_flattened()).as_bytes())
}

fn ascending<T: Ord>(items: &[T]) -> bool {
    items.windows(2).all(|pair| pair[0] < pair[1])
}

fn check_sources(sources: &[Vec<[u8; 32]>]) -> Result<(), RollupFormatError> {
    if sources.len() != ROLLUP_HOURS_PER_DAY {
        return Err(RollupFormatError::BadLen {
            field: "hour_sources",
            expected: ROLLUP_HOURS_PER_DAY,
            actual: sources.len(),
        });
    }
    match sources.iter().position(|hour| !ascending(hour)) {
        Some(hour) => Err(RollupFormatError::SourcesNotAscending { hour }),
        None => Ok(()),
    }
}

impl RollupPartRef {
    /// The one range a reader GETs first: the dictionary and the row index,
    /// which are adjacent.
    pub fn catalog_range(&self) -> Range<u64> {
        self.dictionary_offset..self.rows_offset()
    }

    /// Where the first rows block starts: right after the row index.
    fn rows_offset(&self) -> u64 {
        self.row_index_offset + self.row_index_len
    }

    /// Checks the ranges and the series-id order, so [`Self::catalog_range`]
    /// cannot overflow and lies inside the object.
    pub(super) fn check(&self) -> Result<(), RollupFormatError> {
        let end = |offset: u64, len: u64, section| {
            offset
                .checked_add(len)
                .ok_or(RollupFormatError::SectionBounds { section })
        };
        let dictionary = "dictionary";
        let dictionary_end = end(self.dictionary_offset, self.dictionary_len, dictionary)?;
        if self.dictionary_offset < (PREFIX_LEN + CRC_LEN) as u64
            || dictionary_end != self.row_index_offset
        {
            return Err(RollupFormatError::SectionBounds {
                section: dictionary,
            });
        }
        let row_index = "row index";
        if end(self.row_index_offset, self.row_index_len, row_index)? >= self.size {
            return Err(RollupFormatError::SectionBounds { section: row_index });
        }
        if self.first_series_id > self.last_series_id {
            return Err(RollupFormatError::SeriesRangeInverted);
        }
        Ok(())
    }

    /// Decodes the bytes of [`Self::catalog_range`]. Each section is checked
    /// under its own checksum, the two must name the same series, the series
    /// must span exactly this part's id range, and the rows blocks must tile
    /// the rest of the object.
    pub fn decode_catalog(&self, bytes: &[u8]) -> Result<DecodedRollupCatalog, RollupFormatError> {
        self.check()?;
        if bytes.len() as u64 != self.dictionary_len + self.row_index_len {
            return Err(RollupFormatError::Truncated);
        }
        let split = usize::try_from(self.dictionary_len)
            .ok()
            .and_then(|at| bytes.split_at_checked(at));
        let (dictionary, row_index) = split.ok_or(RollupFormatError::Truncated)?;
        let series = decode_dictionary(dictionary, ROLLUP_MAX_EXPANDED_LABEL_BYTES)?;
        let row_index = decode_row_index(row_index, self.rows_offset(), self.size)?;
        if series.len() != row_index.len() {
            return Err(RollupFormatError::CountMismatch {
                field: "row index",
                declared: row_index.len() as u64,
                actual: series.len() as u64,
            });
        }
        if let Some(index) = series
            .iter()
            .zip(&row_index)
            .position(|(series, entry)| series.series_id != entry.series_id)
        {
            return Err(RollupFormatError::RowIndexSeriesMismatch { series: index });
        }
        let ends = series.first().zip(series.last());
        if ends.map(|(first, last)| (first.series_id, last.series_id))
            != Some((self.first_series_id, self.last_series_id))
        {
            return Err(RollupFormatError::SeriesRangeMismatch);
        }
        Ok(DecodedRollupCatalog { series, row_index })
    }
}

/// Decodes one series' rows from the bytes of
/// [`RollupRowIndexEntry::rows_range`], `day` being the day the manifest names
/// the part under. Checks the block against the row index's checksum, then
/// validates every row.
pub fn decode_rollup_series_rows(
    day: u32,
    entry: &RollupRowIndexEntry,
    bytes: &[u8],
) -> Result<RollupHourRows, RollupFormatError> {
    check_day(day)?;
    if bytes.len() as u64 != u64::from(entry.len) {
        return Err(RollupFormatError::Truncated);
    }
    if crc32c::crc32c(bytes) != entry.crc32c {
        return Err(RollupFormatError::ChecksumMismatch { section: "rows" });
    }
    decode_hour_rows(day, bytes)
}

/// What is left of a part's expanded-label ceiling.
struct LabelBudget {
    limit: u64,
    left: u64,
}

impl LabelBudget {
    fn new(limit: u64) -> Self {
        LabelBudget { limit, left: limit }
    }

    /// Charges the labels of series `series`, given each label's name and value
    /// lengths.
    fn charge(
        &mut self,
        series: usize,
        labels: impl Iterator<Item = (usize, usize)>,
    ) -> Result<(), RollupFormatError> {
        let bytes = labels.fold(0u64, |sum, (name, value)| {
            [name as u64, value as u64, LABEL_OVERHEAD_BYTES]
                .into_iter()
                .fold(sum, u64::saturating_add)
        });
        self.left = self
            .left
            .checked_sub(bytes)
            .ok_or(RollupFormatError::LabelsTooLarge {
                series,
                limit: self.limit,
            })?;
        Ok(())
    }
}

pub(super) fn encode_dictionary(
    series: &[&RollupSeriesRows],
    max_label_bytes: u64,
) -> Result<Vec<u8>, RollupFormatError> {
    let mut budget = LabelBudget::new(max_label_bytes);
    for (index, row) in series.iter().enumerate() {
        let labels = row.series.labels.iter();
        budget.charge(index, labels.map(|l| (l.name.len(), l.value.len())))?;
    }
    let strings: BTreeSet<&str> = series
        .iter()
        .flat_map(|s| s.series.labels.iter())
        .flat_map(|label| [label.name.as_str(), label.value.as_str()])
        .collect();
    let strings: Vec<&str> = strings.into_iter().collect();
    let mut out = Vec::new();
    put_len(&mut out, "dictionary strings", strings.len())?;
    for string in &strings {
        put_uvarint(&mut out, string.len() as u64);
        out.extend_from_slice(string.as_bytes());
    }
    put_len(&mut out, "dictionary series", series.len())?;
    for (index, row) in series.iter().enumerate() {
        out.extend_from_slice(&row.series.series_id.0);
        put_uvarint(&mut out, row.series.labels.len() as u64);
        for label in row.series.labels.iter() {
            for string in [&label.name, &label.value] {
                let at = strings.binary_search(&string.as_str()).map_err(|at| {
                    RollupFormatError::StringRefOutOfRange {
                        series: index,
                        string: at as u64,
                    }
                })?;
                put_uvarint(&mut out, at as u64);
            }
        }
    }
    seal(&mut out, 0);
    Ok(out)
}

pub(super) fn decode_dictionary(
    bytes: &[u8],
    max_label_bytes: u64,
) -> Result<Vec<RollupSeries>, RollupFormatError> {
    let mut budget = LabelBudget::new(max_label_bytes);
    let mut cursor = Cursor::new(unseal("dictionary", bytes)?);
    let string_count = cursor.count(1)?;
    let mut strings: Vec<&str> = Vec::with_capacity(string_count);
    for index in 0..string_count {
        let len = usize::try_from(cursor.uvarint()?).map_err(|_| RollupFormatError::Truncated)?;
        let string = std::str::from_utf8(cursor.take(len)?)
            .map_err(|_| RollupFormatError::StringNotUtf8 { index })?;
        if strings.last().is_some_and(|previous| *previous >= string) {
            return Err(RollupFormatError::StringsNotAscending { index });
        }
        strings.push(string);
    }
    let series_count = cursor.count(MIN_SERIES_LEN)?;
    if series_count == 0 {
        return Err(RollupFormatError::NoSeries);
    }
    let mut series: Vec<RollupSeries> = Vec::with_capacity(series_count);
    for index in 0..series_count {
        let series_id = SeriesId(cursor.array()?);
        if series.last().is_some_and(|p| p.series_id >= series_id) {
            return Err(RollupFormatError::SeriesNotAscending { index });
        }
        let label_count = cursor.uvarint()?;
        cursor.check_room(label_count, 2)?;
        let mut pairs: Vec<(&str, &str)> = Vec::with_capacity(label_count as usize);
        for _ in 0..label_count {
            let mut string = || {
                let at = cursor.uvarint()?;
                usize::try_from(at)
                    .ok()
                    .and_then(|at| strings.get(at))
                    .copied()
                    .ok_or(RollupFormatError::StringRefOutOfRange {
                        series: index,
                        string: at,
                    })
            };
            let (name, value) = (string()?, string()?);
            if pairs.last().is_some_and(|(previous, _)| *previous >= name) {
                return Err(RollupFormatError::LabelsNotAscending { series: index });
            }
            pairs.push((name, value));
        }
        budget.charge(index, pairs.iter().map(|(n, v)| (n.len(), v.len())))?;
        let labels = pairs
            .into_iter()
            .map(|(name, value)| Label {
                name: name.to_string(),
                value: value.to_string(),
            })
            .collect();
        let labels = LabelSet::new(labels)
            .map_err(|_| RollupFormatError::LabelsNotAscending { series: index })?;
        series.push(RollupSeries { series_id, labels });
    }
    cursor.finish()?;
    Ok(series)
}

/// `rows_offset` is where the first block has to start and `size` where the
/// last one has to end, so no byte of the object is outside every checksum.
fn decode_row_index(
    bytes: &[u8],
    rows_offset: u64,
    size: u64,
) -> Result<Vec<RollupRowIndexEntry>, RollupFormatError> {
    let mut cursor = Cursor::new(unseal("row index", bytes)?);
    let count = cursor.count(ROW_INDEX_ENTRY_LEN)?;
    let mut entries: Vec<RollupRowIndexEntry> = Vec::with_capacity(count);
    let mut next = rows_offset;
    for index in 0..count {
        let entry = RollupRowIndexEntry {
            series_id: SeriesId(cursor.array()?),
            offset: cursor.u64()?,
            len: cursor.u32()?,
            crc32c: cursor.u32()?,
        };
        if entries
            .last()
            .is_some_and(|p| p.series_id >= entry.series_id)
        {
            return Err(RollupFormatError::SeriesNotAscending { index });
        }
        if entry.offset != next {
            return Err(RollupFormatError::SectionBounds { section: "rows" });
        }
        next = next
            .checked_add(u64::from(entry.len))
            .filter(|end| *end <= size)
            .ok_or(RollupFormatError::SectionBounds { section: "rows" })?;
        entries.push(entry);
    }
    cursor.finish()?;
    if next != size {
        return Err(RollupFormatError::SectionBounds { section: "rows" });
    }
    Ok(entries)
}

/// What a part's header says beside the content of [`RollupPart`].
struct PartShape {
    series_count: u32,
    first_series_id: SeriesId,
    last_series_id: SeriesId,
    dictionary_len: u64,
    row_index_len: u64,
    rows_len: u64,
}

fn part_header(part: &RollupPart, shape: &PartShape) -> RollupPartHeader {
    RollupPartHeader {
        format_version: u32::from(ROLLUP_PART_FORMAT_VERSION),
        tenant_hash: part.tenant_hash.to_vec(),
        signal: metrics_signal(),
        day: part.day,
        resolution_seconds: ROLLUP_RESOLUTION_SECONDS,
        series_count: shape.series_count,
        first_series_id: shape.first_series_id.0.to_vec(),
        last_series_id: shape.last_series_id.0.to_vec(),
        dictionary_len: shape.dictionary_len,
        row_index_len: shape.row_index_len,
        rows_len: shape.rows_len,
        min_ingest_hour: part.min_ingest_hour,
        max_ingest_hour: part.max_ingest_hour,
        hour_sources: part
            .hour_sources
            .iter()
            .map(|sources| RollupHourSources {
                content_hash: sources.iter().map(|hash| hash.to_vec()).collect(),
            })
            .collect(),
    }
}

fn row_index_len(series: usize) -> u64 {
    4 + (series * ROW_INDEX_ENTRY_LEN + CRC_LEN) as u64
}

fn uvarint_len(value: u64) -> u64 {
    u64::from(64 - (value | 1).leading_zeros()).div_ceil(7)
}

/// What the series of a part add to its size.
#[derive(Default)]
struct PartSizes {
    /// The dictionary's strings with their length prefixes.
    string_bytes: u64,
    /// The dictionary's series records without the string references.
    record_bytes: u64,
    string_refs: u64,
    rows_bytes: u64,
    series: usize,
    expanded_label_bytes: u64,
}

impl PartSizes {
    fn plus(&self, added: &PartSizes) -> PartSizes {
        PartSizes {
            string_bytes: self.string_bytes + added.string_bytes,
            record_bytes: self.record_bytes + added.record_bytes,
            string_refs: self.string_refs + added.string_refs,
            rows_bytes: self.rows_bytes + added.rows_bytes,
            series: self.series + added.series,
            expanded_label_bytes: self.expanded_label_bytes + added.expanded_label_bytes,
        }
    }
}

/// An upper bound on the encoded size of a part, kept while series are added
/// to it. Exact but for the header's varints and the dictionary's string
/// references, which are taken at the widest any of them can be.
pub(crate) struct PartSizeBound {
    day: u32,
    header_len: u64,
    strings: HashSet<Box<str>>,
    sizes: PartSizes,
}

impl PartSizeBound {
    /// The bound of `part` with none of its series.
    pub(crate) fn new(part: &RollupPart) -> Self {
        let widest = PartShape {
            series_count: u32::MAX,
            first_series_id: SeriesId([0xff; 16]),
            last_series_id: SeriesId([0xff; 16]),
            dictionary_len: u64::MAX,
            row_index_len: u64::MAX,
            rows_len: u64::MAX,
        };
        let header_len = part_header(part, &widest).encoded_len();
        PartSizeBound {
            day: part.day,
            header_len: (PREFIX_LEN + header_len + CRC_LEN) as u64,
            strings: HashSet::new(),
            sizes: PartSizes::default(),
        }
    }

    /// Adds `series` when the part then stays within `max_bytes` and the
    /// expanded-label ceiling. `false` leaves the bound as it was, and the part
    /// has to close first. An empty part takes any series. Refuses a row the
    /// encoder refuses.
    pub(crate) fn try_add(
        &mut self,
        series: &RollupSeriesRows,
        max_bytes: u64,
    ) -> Result<bool, RollupFormatError> {
        let rows_bytes = encode_hour_rows(self.day, &series.hours)?.len() as u64;
        let labels = &series.series.labels;
        let added = PartSizes {
            string_bytes: 0,
            record_bytes: 16 + uvarint_len(labels.len() as u64),
            string_refs: 2 * labels.len() as u64,
            rows_bytes,
            series: 1,
            expanded_label_bytes: labels
                .iter()
                .map(|l| l.name.len() as u64 + l.value.len() as u64 + LABEL_OVERHEAD_BYTES)
                .sum(),
        };
        let mut next = self.sizes.plus(&added);
        let new_strings: HashSet<&str> = labels
            .iter()
            .flat_map(|l| [l.name.as_str(), l.value.as_str()])
            .filter(|string| !self.strings.contains(*string))
            .collect();
        for string in &new_strings {
            next.string_bytes += uvarint_len(string.len() as u64) + string.len() as u64;
        }
        let strings = self.strings.len() + new_strings.len();
        let fits = self.bytes_of(&next, strings) <= max_bytes
            && next.expanded_label_bytes <= ROLLUP_MAX_EXPANDED_LABEL_BYTES;
        if !fits && self.sizes.series > 0 {
            return Ok(false);
        }
        self.strings.extend(new_strings.into_iter().map(Box::from));
        self.sizes = next;
        Ok(true)
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.bytes_of(&self.sizes, self.strings.len())
    }

    fn bytes_of(&self, sizes: &PartSizes, strings: usize) -> u64 {
        let widest_ref = uvarint_len(strings.saturating_sub(1) as u64);
        let dictionary = 4 + sizes.string_bytes + 4 + sizes.record_bytes + CRC_LEN as u64;
        self.header_len
            + dictionary
            + sizes.string_refs * widest_ref
            + row_index_len(sizes.series)
            + sizes.rows_bytes
    }
}

/// Encodes a rollup part. The series are sorted by id first, so their order
/// in `part` does not change the bytes. Refuses whatever the decoder refuses,
/// and a count that does not fit its 4 bytes.
pub fn encode_rollup_part(part: &RollupPart) -> Result<EncodedRollupPart, RollupFormatError> {
    encode_with(part, encode_hour_rows)
}

/// [`encode_rollup_part`] with the rows encoder given, so a test can write a
/// block the real one refuses.
pub(super) fn encode_with(
    part: &RollupPart,
    encode_rows: impl Fn(u32, &RollupHourRows) -> Result<Vec<u8>, RollupFormatError>,
) -> Result<EncodedRollupPart, RollupFormatError> {
    check_day(part.day)?;
    check_ingest_hours(part.min_ingest_hour, part.max_ingest_hour)?;
    check_sources(&part.hour_sources)?;
    let mut series: Vec<&RollupSeriesRows> = part.series.iter().collect();
    series.sort_by_key(|s| s.series.series_id);
    if let Some(at) = series
        .windows(2)
        .position(|pair| pair[0].series.series_id == pair[1].series.series_id)
    {
        return Err(RollupFormatError::SeriesNotAscending { index: at + 1 });
    }
    let (Some(first), Some(last)) = (series.first(), series.last()) else {
        return Err(RollupFormatError::NoSeries);
    };
    let (first_series_id, last_series_id) = (first.series.series_id, last.series.series_id);

    let dictionary = encode_dictionary(&series, ROLLUP_MAX_EXPANDED_LABEL_BYTES)?;
    let blocks = series
        .iter()
        .map(|s| encode_rows(part.day, &s.hours))
        .collect::<Result<Vec<_>, _>>()?;
    let row_index_len = row_index_len(series.len());
    let mut series_count = Vec::with_capacity(4);
    put_len(&mut series_count, "row index", series.len())?;

    let header = part_header(
        part,
        &PartShape {
            series_count: series.len() as u32,
            first_series_id,
            last_series_id,
            dictionary_len: dictionary.len() as u64,
            row_index_len,
            rows_len: blocks.iter().map(|block| block.len() as u64).sum(),
        },
    );
    let mut bytes = write_envelope(
        ROLLUP_PART_MAGIC,
        ROLLUP_PART_FORMAT_VERSION,
        &header.encode_to_vec(),
    )?;
    let dictionary_offset = bytes.len() as u64;
    bytes.extend_from_slice(&dictionary);
    let row_index_start = bytes.len();
    let row_index_offset = row_index_start as u64;
    bytes.extend_from_slice(&series_count);
    let mut offset = row_index_offset + row_index_len;
    for (s, block) in series.iter().zip(&blocks) {
        bytes.extend_from_slice(&s.series.series_id.0);
        bytes.extend_from_slice(&offset.to_le_bytes());
        put_len(&mut bytes, "rows block", block.len())?;
        bytes.extend_from_slice(&crc32c::crc32c(block).to_le_bytes());
        offset += block.len() as u64;
    }
    seal(&mut bytes, row_index_start);
    blocks
        .iter()
        .for_each(|block| bytes.extend_from_slice(block));

    let blake3 = *blake3::hash(&bytes).as_bytes();
    let part_ref = RollupPartRef {
        key: rollup_part_object_key(&TenantHash(part.tenant_hash), part.day, &blake3),
        blake3,
        size: bytes.len() as u64,
        first_series_id,
        last_series_id,
        dictionary_offset,
        dictionary_len: dictionary.len() as u64,
        row_index_offset,
        row_index_len,
    };
    Ok(EncodedRollupPart { bytes, part_ref })
}

/// The header of a rollup part, checked. What a manifest's [`RollupPartRef`]
/// does not carry: the tenant, the sources and the row bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedRollupPartHeader {
    pub tenant_hash: [u8; 16],
    /// UTC event day, unix days.
    pub day: u32,
    pub min_ingest_hour: u32,
    pub max_ingest_hour: u32,
    /// As [`RollupPart::hour_sources`].
    pub hour_sources: Vec<Vec<[u8; 32]>>,
    pub series_count: u32,
    pub first_series_id: SeriesId,
    pub last_series_id: SeriesId,
    /// Bytes of the envelope with its header and checksum: where the
    /// dictionary starts.
    pub dictionary_offset: u64,
    pub dictionary_len: u64,
    pub row_index_len: u64,
    pub rows_len: u64,
}

impl DecodedRollupPartHeader {
    /// Bytes of the whole object, or `None` when the declared sections pass
    /// `u64`.
    pub fn object_len(&self) -> Option<u64> {
        self.dictionary_offset
            .checked_add(self.dictionary_len)?
            .checked_add(self.row_index_len)?
            .checked_add(self.rows_len)
    }
}

/// Decodes and validates the header of a rollup part from the object's first
/// bytes: at least those before its dictionary, whose offset the manifest
/// gives ([`RollupPartRef::dictionary_offset`]). Bytes after them are not
/// looked at. The header's checksum covers every byte this reads.
pub fn decode_rollup_part_header(
    bytes: &[u8],
) -> Result<DecodedRollupPartHeader, RollupFormatError> {
    let (header, dictionary_start) = read_envelope(
        "rollup part",
        ROLLUP_PART_MAGIC,
        ROLLUP_PART_FORMAT_VERSION,
        bytes,
    )?;
    let header = RollupPartHeader::decode(header).map_err(|e| RollupFormatError::ProtoDecode {
        section: "header",
        detail: e.to_string(),
    })?;
    check_header(
        header.format_version,
        ROLLUP_PART_FORMAT_VERSION,
        header.signal,
        header.resolution_seconds,
    )?;
    check_day(header.day)?;
    check_ingest_hours(header.min_ingest_hour, header.max_ingest_hour)?;
    let hour_sources = header
        .hour_sources
        .iter()
        .map(|hour| {
            let hashes = hour.content_hash.iter();
            hashes.map(|hash| fixed("content_hash", hash)).collect()
        })
        .collect::<Result<Vec<Vec<[u8; 32]>>, _>>()?;
    check_sources(&hour_sources)?;
    Ok(DecodedRollupPartHeader {
        tenant_hash: fixed("tenant_hash", &header.tenant_hash)?,
        day: header.day,
        min_ingest_hour: header.min_ingest_hour,
        max_ingest_hour: header.max_ingest_hour,
        hour_sources,
        series_count: header.series_count,
        first_series_id: SeriesId(fixed("first_series_id", &header.first_series_id)?),
        last_series_id: SeriesId(fixed("last_series_id", &header.last_series_id)?),
        dictionary_offset: dictionary_start as u64,
        dictionary_len: header.dictionary_len,
        row_index_len: header.row_index_len,
        rows_len: header.rows_len,
    })
}

/// Decodes and validates a whole rollup part. Every byte is untrusted and
/// every byte lies under a checksum this checks.
pub fn decode_rollup_part(bytes: &[u8]) -> Result<RollupPart, RollupFormatError> {
    let header = decode_rollup_part_header(bytes)?;
    let size = bytes.len() as u64;
    let end = header.object_len().ok_or(RollupFormatError::Truncated)?;
    if end > size {
        return Err(RollupFormatError::Truncated);
    }
    if end < size {
        return Err(RollupFormatError::TrailingBytes);
    }
    let blake3 = *blake3::hash(bytes).as_bytes();
    let part_ref = RollupPartRef {
        key: rollup_part_object_key(&TenantHash(header.tenant_hash), header.day, &blake3),
        blake3,
        size,
        first_series_id: header.first_series_id,
        last_series_id: header.last_series_id,
        dictionary_offset: header.dictionary_offset,
        dictionary_len: header.dictionary_len,
        row_index_offset: header.dictionary_offset + header.dictionary_len,
        row_index_len: header.row_index_len,
    };
    let range = |range: Range<u64>| {
        let start = usize::try_from(range.start).ok()?;
        bytes.get(start..usize::try_from(range.end).ok()?)
    };
    let catalog = range(part_ref.catalog_range()).ok_or(RollupFormatError::Truncated)?;
    let catalog = part_ref.decode_catalog(catalog)?;
    if catalog.series.len() as u64 != u64::from(header.series_count) {
        return Err(RollupFormatError::CountMismatch {
            field: "series_count",
            declared: header.series_count.into(),
            actual: catalog.series.len() as u64,
        });
    }
    let series = catalog
        .series
        .into_iter()
        .zip(&catalog.row_index)
        .map(|(series, entry)| {
            let block = range(entry.rows_range()).ok_or(RollupFormatError::Truncated)?;
            let hours = decode_rollup_series_rows(header.day, entry, block)?;
            Ok(RollupSeriesRows { series, hours })
        })
        .collect::<Result<Vec<_>, RollupFormatError>>()?;
    Ok(RollupPart {
        tenant_hash: header.tenant_hash,
        day: header.day,
        min_ingest_hour: header.min_ingest_hour,
        max_ingest_hour: header.max_ingest_hour,
        hour_sources: header.hour_sources,
        series,
    })
}
