//! Codecs of the exact rollup tier's two catalog objects (ADR-0118 decision
//! (a)): the rollup part (`.rday`, [`encode_rollup_part`]) holds the hourly
//! statistics of a series-id range for one UTC event day, and the rollup
//! manifest (`.rroot`, [`encode_rollup_manifest`]) names the parts of every
//! day. `docs/catalog-and-mvcc.md`, "Rollup objects", is the normative layout.
//!
//! [`crate::Catalog::build_rollups`] encodes parts and the manifests that name
//! them. A fold decodes the manifest its HEAD names and encodes one with fewer
//! days when it drops some. No query reads either object.
//!
//! Neither object is compressed, so the bytes are a function of the input
//! alone and every range the manifest or the row index gives is a range of the
//! stored object. Integers and floats are little-endian; a float is stored and
//! compared by bit pattern.

mod coverage;
mod manifest;
mod part;
mod row;
#[cfg(test)]
mod tests;

use ravel_types::Signal;

pub(crate) use coverage::{DaySources, overlapped_hours, select_day_sources, source_hours};
pub use coverage::{rollup_day_sources, stale_rollup_hours};
pub use manifest::{
    EncodedRollupManifest, RollupDay, RollupManifest, decode_rollup_manifest,
    encode_rollup_manifest,
};
pub(crate) use part::PartSizeBound;
pub use part::{
    DecodedRollupCatalog, DecodedRollupPartHeader, EncodedRollupPart, RollupPart, RollupPartRef,
    RollupRowIndexEntry, RollupSeries, RollupSeriesRows, decode_rollup_part,
    decode_rollup_part_header, decode_rollup_series_rows, encode_rollup_part,
    rollup_coverage_digest,
};
pub use row::{
    RollupFloatRow, RollupFloatSample, RollupHistogram, RollupHistogramRow, RollupHistogramSample,
    RollupHourRow, RollupHourRows, RollupRowDefect, RollupSchemaFamily,
};

/// First 4 bytes of every rollup part.
pub const ROLLUP_PART_MAGIC: [u8; 4] = *b"RRD1";

/// Rollup part envelope version: the one version this build reads, and the
/// one [`encode_rollup_part`] stamps.
pub const ROLLUP_PART_FORMAT_VERSION: u8 = 1;

/// First 4 bytes of every rollup manifest.
pub const ROLLUP_MANIFEST_MAGIC: [u8; 4] = *b"RRM1";

/// Rollup manifest envelope version: the one version this build reads, and
/// the one [`encode_rollup_manifest`] stamps.
pub const ROLLUP_MANIFEST_FORMAT_VERSION: u8 = 1;

/// Seconds one row covers: one hour, the only resolution version 1 has.
pub const ROLLUP_RESOLUTION_SECONDS: u32 = 3_600;

/// Row slots per series and day.
pub const ROLLUP_HOURS_PER_DAY: usize = 24;

/// The most a part's expanded labels may take, 256 MiB. The dictionary stores
/// each distinct string once and a decode copies it into every label that
/// names it, so a small object can ask for far more memory than its own size.
/// Each label is charged its name and value bytes plus 48 bytes, the two
/// string headers of a [`ravel_types::Label`] on a 64-bit target. Checked per
/// series, before that series' labels are allocated; the encoder refuses the
/// same parts.
pub const ROLLUP_MAX_EXPANDED_LABEL_BYTES: u64 = 256 << 20;

const LABEL_OVERHEAD_BYTES: u64 = 48;

pub(crate) const HOUR_NS: i64 = 3_600_000_000_000;

/// The last UTC event day (unix days) whose hour bounds fit `i64` nanoseconds.
pub const ROLLUP_MAX_DAY: u32 = (i64::MAX / (HOUR_NS * 24) - 1) as u32;

/// Why a rollup object or section was refused, on encode or decode.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RollupFormatError {
    #[error("bad magic bytes")]
    BadMagic,
    #[error("unsupported {object} format version {version}")]
    UnsupportedVersion { object: &'static str, version: u32 },
    #[error("reserved envelope bytes are non-zero")]
    ReservedNonZero,
    #[error("stored data is truncated")]
    Truncated,
    #[error("stored data has bytes past the declared structure")]
    TrailingBytes,
    #[error("{section} crc32c mismatch")]
    ChecksumMismatch { section: &'static str },
    #[error("{section} protobuf failed to decode: {detail}")]
    ProtoDecode {
        section: &'static str,
        detail: String,
    },
    #[error("header format_version {header} does not match envelope version {envelope}")]
    HeaderVersionMismatch { header: u32, envelope: u8 },
    #[error("{field} must hold {expected}, got {actual}")]
    BadLen {
        field: &'static str,
        expected: usize,
        actual: usize,
    },
    #[error("{field} declares {declared}, the object holds {actual}")]
    CountMismatch {
        field: &'static str,
        declared: u64,
        actual: u64,
    },
    #[error("signal {0} is not metrics")]
    NotMetrics(u32),
    #[error("resolution of {0} s is not one hour")]
    UnsupportedResolution(u32),
    #[error("day {0} has hour bounds outside i64 nanoseconds")]
    DayOutOfRange(u32),
    #[error("ingest-hour range [{min}, {max}] is inverted")]
    IngestHoursInverted { min: u32, max: u32 },
    #[error("sources of event hour {hour} are not strictly ascending")]
    SourcesNotAscending { hour: usize },
    #[error("a manifest names no day")]
    NoDays,
    #[error("day {next} does not follow day {previous}")]
    DaysNotAscending { previous: u32, next: u32 },
    #[error("day {day} names no part")]
    NoParts { day: u32 },
    #[error("part {index} of day {day} does not start after the part before it")]
    PartsNotAscending { day: u32, index: usize },
    #[error("a part's first series id is above its last")]
    SeriesRangeInverted,
    #[error("the series-id range does not match the series held")]
    SeriesRangeMismatch,
    #[error("part key {key:?} is not {expected:?}, the key of its day and hash")]
    PartKeyMismatch { key: String, expected: String },
    #[error("{section} does not lie where the layout puts it")]
    SectionBounds { section: &'static str },
    #[error("a varint is overlong or above u64")]
    BadVarint,
    #[error("a part holds no series")]
    NoSeries,
    #[error("series {index} does not follow the one before it")]
    SeriesNotAscending { index: usize },
    #[error("dictionary string {index} does not follow the one before it")]
    StringsNotAscending { index: usize },
    #[error("dictionary string {index} is not UTF-8")]
    StringNotUtf8 { index: usize },
    #[error("series {series} names dictionary string {string}, which does not exist")]
    StringRefOutOfRange { series: usize, string: u64 },
    #[error("series {series} has label names out of order")]
    LabelsNotAscending { series: usize },
    #[error("labels up to series {series} expand past {limit} bytes")]
    LabelsTooLarge { series: usize, limit: u64 },
    #[error("series {series} differs between the dictionary and the row index")]
    RowIndexSeriesMismatch { series: usize },
    #[error("a series holds no row")]
    NoRows,
    #[error("presence bitmap {0:#010x} names an hour past the day")]
    PresenceBits(u32),
    #[error("unknown {field} value {value}")]
    UnknownTag { field: &'static str, value: u8 },
    /// Counts are 4 bytes on the wire.
    #[error("{field} {value} does not fit in 4 bytes")]
    CountTooLarge { field: &'static str, value: u64 },
    #[error("event hour {hour}: {defect}")]
    Row {
        hour: usize,
        #[source]
        defect: RollupRowDefect,
    },
}

impl RollupFormatError {
    /// True when the object carries a format version above the one this build
    /// reads, so a newer build wrote it.
    pub fn is_newer_format_version(&self) -> bool {
        matches!(
            self,
            RollupFormatError::UnsupportedVersion { version, .. }
                if *version > u32::from(ROLLUP_PART_FORMAT_VERSION.max(ROLLUP_MANIFEST_FORMAT_VERSION))
        )
    }
}

/// Bytes of the shared envelope prefix: magic, version, three reserved bytes,
/// `header_len`.
const PREFIX_LEN: usize = 4 + 1 + 3 + 4;
const CRC_LEN: usize = 4;

/// `magic | version | reserved | header_len | header | header_crc32c`.
fn write_envelope(
    magic: [u8; 4],
    version: u8,
    header: &[u8],
) -> Result<Vec<u8>, RollupFormatError> {
    let mut out = Vec::with_capacity(PREFIX_LEN + header.len() + CRC_LEN);
    out.extend_from_slice(&magic);
    out.push(version);
    out.extend_from_slice(&[0; 3]);
    put_len(&mut out, "header_len", header.len())?;
    out.extend_from_slice(header);
    seal(&mut out, 0);
    Ok(out)
}

/// The header bytes of an envelope and the offset right after its checksum.
/// The magic and version are read before anything else, so an unknown version
/// is reported as one whatever the rest of the object holds.
fn read_envelope<'a>(
    object: &'static str,
    magic: [u8; 4],
    version: u8,
    bytes: &'a [u8],
) -> Result<(&'a [u8], usize), RollupFormatError> {
    let mut cursor = Cursor::new(bytes);
    if cursor.take(4)? != magic {
        return Err(RollupFormatError::BadMagic);
    }
    let stored = cursor.u8()?;
    if stored != version {
        return Err(RollupFormatError::UnsupportedVersion {
            object,
            version: u32::from(stored),
        });
    }
    if cursor.take(3)? != [0; 3] {
        return Err(RollupFormatError::ReservedNonZero);
    }
    let header_len = cursor.u32()? as usize;
    let header = cursor.take(header_len)?;
    let end = PREFIX_LEN + header.len() + CRC_LEN;
    unseal(
        "header",
        bytes.get(..end).ok_or(RollupFormatError::Truncated)?,
    )?;
    Ok((header, end))
}

/// Checks the header fields both objects share.
fn check_header(
    format_version: u32,
    envelope: u8,
    signal: u32,
    resolution_seconds: u32,
) -> Result<(), RollupFormatError> {
    if format_version != u32::from(envelope) {
        return Err(RollupFormatError::HeaderVersionMismatch {
            header: format_version,
            envelope,
        });
    }
    if signal != metrics_signal() {
        return Err(RollupFormatError::NotMetrics(signal));
    }
    if resolution_seconds != ROLLUP_RESOLUTION_SECONDS {
        return Err(RollupFormatError::UnsupportedResolution(resolution_seconds));
    }
    Ok(())
}

fn metrics_signal() -> u32 {
    ravel_commit::signal::to_proto(Signal::Metrics) as u32
}

fn check_day(day: u32) -> Result<(), RollupFormatError> {
    if day > ROLLUP_MAX_DAY {
        return Err(RollupFormatError::DayOutOfRange(day));
    }
    Ok(())
}

fn check_ingest_hours(min: u32, max: u32) -> Result<(), RollupFormatError> {
    if min > max {
        return Err(RollupFormatError::IngestHoursInverted { min, max });
    }
    Ok(())
}

fn fixed<const N: usize>(field: &'static str, bytes: &[u8]) -> Result<[u8; N], RollupFormatError> {
    bytes.try_into().map_err(|_| RollupFormatError::BadLen {
        field,
        expected: N,
        actual: bytes.len(),
    })
}

/// Appends the crc32c of `out[from..]`.
fn seal(out: &mut Vec<u8>, from: usize) {
    let crc = crc32c::crc32c(out.get(from..).unwrap_or_default());
    out.extend_from_slice(&crc.to_le_bytes());
}

/// The bytes of a section without its trailing crc32c, once that verifies.
fn unseal<'a>(section: &'static str, bytes: &'a [u8]) -> Result<&'a [u8], RollupFormatError> {
    let (body, crc) = bytes
        .split_last_chunk::<CRC_LEN>()
        .ok_or(RollupFormatError::Truncated)?;
    if crc32c::crc32c(body) != u32::from_le_bytes(*crc) {
        return Err(RollupFormatError::ChecksumMismatch { section });
    }
    Ok(body)
}

fn put_count(out: &mut Vec<u8>, field: &'static str, value: u64) -> Result<(), RollupFormatError> {
    let narrow =
        u32::try_from(value).map_err(|_| RollupFormatError::CountTooLarge { field, value })?;
    out.extend_from_slice(&narrow.to_le_bytes());
    Ok(())
}

fn put_len(out: &mut Vec<u8>, field: &'static str, len: usize) -> Result<(), RollupFormatError> {
    put_count(out, field, len as u64)
}

fn put_uvarint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

/// A bounds-checked reader over untrusted bytes.
struct Cursor<'a> {
    rest: &'a [u8],
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Cursor { rest: bytes }
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], RollupFormatError> {
        let (head, rest) = self
            .rest
            .split_at_checked(len)
            .ok_or(RollupFormatError::Truncated)?;
        self.rest = rest;
        Ok(head)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], RollupFormatError> {
        let (head, rest) = self
            .rest
            .split_first_chunk::<N>()
            .ok_or(RollupFormatError::Truncated)?;
        self.rest = rest;
        Ok(*head)
    }

    fn u8(&mut self) -> Result<u8, RollupFormatError> {
        Ok(u8::from_le_bytes(self.array()?))
    }

    fn u32(&mut self) -> Result<u32, RollupFormatError> {
        Ok(u32::from_le_bytes(self.array()?))
    }

    fn i32(&mut self) -> Result<i32, RollupFormatError> {
        Ok(i32::from_le_bytes(self.array()?))
    }

    fn u64(&mut self) -> Result<u64, RollupFormatError> {
        Ok(u64::from_le_bytes(self.array()?))
    }

    fn i64(&mut self) -> Result<i64, RollupFormatError> {
        Ok(i64::from_le_bytes(self.array()?))
    }

    fn f64(&mut self) -> Result<f64, RollupFormatError> {
        Ok(f64::from_bits(self.u64()?))
    }

    /// A `u32` element count, refused when that many elements of at least
    /// `min_len` bytes cannot follow, so no allocation outruns the input.
    fn count(&mut self, min_len: usize) -> Result<usize, RollupFormatError> {
        let count = self.u32()? as usize;
        self.check_room(count as u64, min_len)?;
        Ok(count)
    }

    fn check_room(&self, count: u64, min_len: usize) -> Result<(), RollupFormatError> {
        if count > (self.rest.len() / min_len.max(1)) as u64 {
            return Err(RollupFormatError::Truncated);
        }
        Ok(())
    }

    /// LEB128, at most ten bytes and in its shortest form.
    fn uvarint(&mut self) -> Result<u64, RollupFormatError> {
        let mut value = 0u64;
        for shift in (0..64).step_by(7) {
            let byte = self.u8()?;
            let bits = u64::from(byte & 0x7f);
            if (shift == 63 && bits > 1) || (shift > 0 && byte == 0) {
                return Err(RollupFormatError::BadVarint);
            }
            value |= bits << shift;
            if byte & 0x80 == 0 {
                return Ok(value);
            }
        }
        Err(RollupFormatError::BadVarint)
    }

    fn f64s(&mut self, count: u64) -> Result<Vec<f64>, RollupFormatError> {
        self.check_room(count, 8)?;
        (0..count).map(|_| self.f64()).collect()
    }

    fn finish(self) -> Result<(), RollupFormatError> {
        if self.rest.is_empty() {
            Ok(())
        } else {
            Err(RollupFormatError::TrailingBytes)
        }
    }
}
