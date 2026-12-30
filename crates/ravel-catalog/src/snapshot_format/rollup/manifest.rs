//! The rollup manifest (`.rroot`): the RRM1 envelope and a checksummed
//! protobuf body listing every day's coverage and parts.

use prost::Message;
use ravel_proto::catalog::v1::{
    RollupDayEntry, RollupManifestBody, RollupManifestHeader, RollupPartEntry,
};
use ravel_types::{SeriesId, TenantHash};

use super::{
    ROLLUP_HOURS_PER_DAY, ROLLUP_MANIFEST_FORMAT_VERSION, ROLLUP_MANIFEST_MAGIC,
    ROLLUP_PART_FORMAT_VERSION, ROLLUP_RESOLUTION_SECONDS, RollupFormatError, RollupPartRef,
    check_day, check_header, check_ingest_hours, fixed, metrics_signal, read_envelope, seal,
    unseal, write_envelope,
};
use crate::fold::rollup_part_object_key;

/// One UTC event day of a manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RollupDay {
    /// Unix days.
    pub day: u32,
    /// Per event hour, [`super::rollup_coverage_digest`] of its sources.
    pub coverage_digests: [[u8; 32]; ROLLUP_HOURS_PER_DAY],
    /// The ingest hours (unix hours, both inclusive) the day's sources sit in.
    pub min_ingest_hour: u32,
    pub max_ingest_hour: u32,
    /// Ascending by series-id range, no two overlapping. At least one.
    pub parts: Vec<RollupPartRef>,
}

/// The content of a rollup manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RollupManifest {
    pub tenant_hash: [u8; 16],
    /// Strictly ascending by day. At least one.
    pub days: Vec<RollupDay>,
}

/// An encoded manifest and the hash its key and HEAD reference carry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedRollupManifest {
    pub bytes: Vec<u8>,
    pub blake3: [u8; 32],
}

impl RollupManifest {
    fn check(&self) -> Result<(), RollupFormatError> {
        if self.days.is_empty() {
            return Err(RollupFormatError::NoDays);
        }
        if let Some(pair) = self.days.windows(2).find(|pair| pair[0].day >= pair[1].day) {
            return Err(RollupFormatError::DaysNotAscending {
                previous: pair[0].day,
                next: pair[1].day,
            });
        }
        self.days.iter().try_for_each(|day| self.check_parts(day))
    }

    fn check_parts(&self, entry: &RollupDay) -> Result<(), RollupFormatError> {
        let day = entry.day;
        check_day(day)?;
        check_ingest_hours(entry.min_ingest_hour, entry.max_ingest_hour)?;
        if entry.parts.is_empty() {
            return Err(RollupFormatError::NoParts { day });
        }
        for part in &entry.parts {
            part.check()?;
            let expected = rollup_part_object_key(&TenantHash(self.tenant_hash), day, &part.blake3);
            if part.key != expected {
                return Err(RollupFormatError::PartKeyMismatch {
                    key: part.key.clone(),
                    expected,
                });
            }
        }
        if let Some(at) = entry
            .parts
            .windows(2)
            .position(|pair| pair[0].last_series_id >= pair[1].first_series_id)
        {
            return Err(RollupFormatError::PartsNotAscending { day, index: at + 1 });
        }
        Ok(())
    }
}

/// Encodes a rollup manifest. Refuses whatever the decoder refuses.
pub fn encode_rollup_manifest(
    manifest: &RollupManifest,
) -> Result<EncodedRollupManifest, RollupFormatError> {
    manifest.check()?;
    encode_unchecked(manifest)
}

/// [`encode_rollup_manifest`] without the content rules, so a test can hand
/// the decoder a manifest that breaks one.
pub(super) fn encode_unchecked(
    manifest: &RollupManifest,
) -> Result<EncodedRollupManifest, RollupFormatError> {
    let days = manifest.days.iter().map(day_entry).collect::<Vec<_>>();
    let header = RollupManifestHeader {
        format_version: u32::from(ROLLUP_MANIFEST_FORMAT_VERSION),
        tenant_hash: manifest.tenant_hash.to_vec(),
        signal: metrics_signal(),
        resolution_seconds: ROLLUP_RESOLUTION_SECONDS,
        day_count: days.len() as u32,
    };
    let mut bytes = write_envelope(
        ROLLUP_MANIFEST_MAGIC,
        ROLLUP_MANIFEST_FORMAT_VERSION,
        &header.encode_to_vec(),
    )?;
    let body_start = bytes.len();
    bytes.extend_from_slice(&RollupManifestBody { days }.encode_to_vec());
    seal(&mut bytes, body_start);
    let blake3 = *blake3::hash(&bytes).as_bytes();
    Ok(EncodedRollupManifest { bytes, blake3 })
}

fn day_entry(day: &RollupDay) -> RollupDayEntry {
    RollupDayEntry {
        day: day.day,
        coverage_digests: day.coverage_digests.iter().map(|d| d.to_vec()).collect(),
        min_ingest_hour: day.min_ingest_hour,
        max_ingest_hour: day.max_ingest_hour,
        parts: day
            .parts
            .iter()
            .map(|part| RollupPartEntry {
                key: part.key.clone(),
                blake3: part.blake3.to_vec(),
                size: part.size,
                format_version: u32::from(ROLLUP_PART_FORMAT_VERSION),
                first_series_id: part.first_series_id.0.to_vec(),
                last_series_id: part.last_series_id.0.to_vec(),
                dictionary_offset: part.dictionary_offset,
                dictionary_len: part.dictionary_len,
                row_index_offset: part.row_index_offset,
                row_index_len: part.row_index_len,
            })
            .collect(),
    }
}

/// Decodes and validates a rollup manifest. Every byte is untrusted.
pub fn decode_rollup_manifest(bytes: &[u8]) -> Result<RollupManifest, RollupFormatError> {
    let (header, body_start) = read_envelope(
        "rollup manifest",
        ROLLUP_MANIFEST_MAGIC,
        ROLLUP_MANIFEST_FORMAT_VERSION,
        bytes,
    )?;
    let proto = |section, e: prost::DecodeError| RollupFormatError::ProtoDecode {
        section,
        detail: e.to_string(),
    };
    let header = RollupManifestHeader::decode(header).map_err(|e| proto("header", e))?;
    check_header(
        header.format_version,
        ROLLUP_MANIFEST_FORMAT_VERSION,
        header.signal,
        header.resolution_seconds,
    )?;
    let tenant_hash = fixed("tenant_hash", &header.tenant_hash)?;
    let body = unseal("body", bytes.get(body_start..).unwrap_or_default())?;
    let body = RollupManifestBody::decode(body).map_err(|e| proto("body", e))?;
    if u64::from(header.day_count) != body.days.len() as u64 {
        return Err(RollupFormatError::CountMismatch {
            field: "day_count",
            declared: header.day_count.into(),
            actual: body.days.len() as u64,
        });
    }
    let days = body
        .days
        .iter()
        .map(read_day)
        .collect::<Result<Vec<_>, _>>()?;
    let manifest = RollupManifest { tenant_hash, days };
    manifest.check()?;
    Ok(manifest)
}

fn read_day(entry: &RollupDayEntry) -> Result<RollupDay, RollupFormatError> {
    if entry.coverage_digests.len() != ROLLUP_HOURS_PER_DAY {
        return Err(RollupFormatError::BadLen {
            field: "coverage_digests",
            expected: ROLLUP_HOURS_PER_DAY,
            actual: entry.coverage_digests.len(),
        });
    }
    let mut coverage_digests = [[0; 32]; ROLLUP_HOURS_PER_DAY];
    for (digest, stored) in coverage_digests.iter_mut().zip(&entry.coverage_digests) {
        *digest = fixed("coverage digest", stored)?;
    }
    Ok(RollupDay {
        day: entry.day,
        coverage_digests,
        min_ingest_hour: entry.min_ingest_hour,
        max_ingest_hour: entry.max_ingest_hour,
        parts: entry
            .parts
            .iter()
            .map(read_part)
            .collect::<Result<_, _>>()?,
    })
}

fn read_part(entry: &RollupPartEntry) -> Result<RollupPartRef, RollupFormatError> {
    // A ranged reader never opens the part's envelope, so the version it
    // needs to know is the one the manifest carries.
    if entry.format_version != u32::from(ROLLUP_PART_FORMAT_VERSION) {
        return Err(RollupFormatError::UnsupportedVersion {
            object: "rollup part",
            version: entry.format_version,
        });
    }
    Ok(RollupPartRef {
        key: entry.key.clone(),
        blake3: fixed("part blake3", &entry.blake3)?,
        size: entry.size,
        first_series_id: SeriesId(fixed("first_series_id", &entry.first_series_id)?),
        last_series_id: SeriesId(fixed("last_series_id", &entry.last_series_id)?),
        dictionary_offset: entry.dictionary_offset,
        dictionary_len: entry.dictionary_len,
        row_index_offset: entry.row_index_offset,
        row_index_len: entry.row_index_len,
    })
}
