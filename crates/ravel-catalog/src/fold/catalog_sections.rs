//! The ranged read of a metrics object's series: its footer, then the one
//! range that spans the sections a catalog decode takes.

use bytes::Bytes;
use ravel_object_store::{GetRange, ObjectStoreBackend};
use ravel_segment::{
    CatalogCharge, Footer, FooterLocation, FooterOutcome, ReaderLimits, SegmentError, SeriesEntry,
};

use super::{KEY_INDEX_FOOTER_SUFFIX_LEN, KeyIdxReadCost, PostingsBuildError};

/// RSEG section kinds of a series catalog (docs/segment-format.md).
mod section_kind {
    pub(super) const LABEL_DICT: u32 = 1;
    pub(super) const SERIES_IDS: u32 = 5;
    pub(super) const SERIES_META: u32 = 6;
    pub(super) const SERIES_IDX: u32 = 8;
    pub(super) const SERIES_META_CHUNKS: u32 = 9;
}

/// Opens the footer of the metrics object at `key` by range: a suffix GET, and
/// a second footer GET only when the footer is longer than
/// [`KEY_INDEX_FOOTER_SUFFIX_LEN`]. Whose object it is, is the caller's check.
pub(super) async fn open_rseg_footer(
    store: &dyn ObjectStoreBackend,
    key: &str,
    object_size: u64,
    cost: &mut KeyIdxReadCost,
) -> Result<FooterLocation, PostingsBuildError> {
    let limits = ReaderLimits::default();
    let mut range = GetRange::Suffix(object_size.min(KEY_INDEX_FOOTER_SUFFIX_LEN));
    let mut total_size = None;
    for _ in 0..2 {
        cost.footer_gets += 1;
        let got = store.get(key, range).await?;
        cost.footer_bytes += got.data.len() as u64;
        let total = *total_size.get_or_insert(got.total_size);
        match ravel_segment::open_from_suffix(&got.data, total, limits)? {
            FooterOutcome::Ready(location) => return Ok(location),
            FooterOutcome::NeedRange { offset, len } => {
                let end = offset
                    .checked_add(len)
                    .ok_or(SegmentError::InvalidFooterLen)?;
                range = GetRange::Range(offset, end);
            }
        }
    }
    Err(SegmentError::Truncated.into())
}

/// Where a footer puts the sections of its series catalog: LABEL_DICT,
/// SERIES_IDS and SERIES_META, or SERIES_IDX and SERIES_META_CHUNKS in place
/// of the last for a sparse object.
pub(super) struct CatalogSpan {
    /// Absolute `[start, end)` of each section, in the order the decoders take
    /// them.
    ranges: Vec<(u64, u64)>,
    chunked: bool,
    start: u64,
    end: u64,
}

impl CatalogSpan {
    pub(super) fn of(footer: &Footer) -> Result<Self, SegmentError> {
        let section = |kind: u32| footer.sections.iter().find(|s| s.kind == kind);
        let chunked = section(section_kind::SERIES_META_CHUNKS).is_some();
        let kinds: &[(u32, &'static str)] = if chunked {
            &[
                (section_kind::LABEL_DICT, "LABEL_DICT"),
                (section_kind::SERIES_IDS, "SERIES_IDS"),
                (section_kind::SERIES_IDX, "SERIES_IDX"),
                (section_kind::SERIES_META_CHUNKS, "SERIES_META_CHUNKS"),
            ]
        } else {
            &[
                (section_kind::LABEL_DICT, "LABEL_DICT"),
                (section_kind::SERIES_IDS, "SERIES_IDS"),
                (section_kind::SERIES_META, "SERIES_META"),
            ]
        };
        let ranges = kinds
            .iter()
            .map(|&(kind, name)| {
                let found = section(kind).ok_or(SegmentError::MissingSection(name))?;
                let end = found
                    .offset
                    .checked_add(found.len)
                    .ok_or(SegmentError::SectionOutOfBounds)?;
                Ok((found.offset, end))
            })
            .collect::<Result<Vec<_>, SegmentError>>()?;
        Ok(Self {
            start: ranges.iter().map(|r| r.0).min().unwrap_or(0),
            end: ranges.iter().map(|r| r.1).max().unwrap_or(0),
            ranges,
            chunked,
        })
    }

    pub(super) fn len(&self) -> u64 {
        self.end - self.start
    }

    /// The sections, read with one GET.
    pub(super) async fn read(
        self,
        store: &dyn ObjectStoreBackend,
        key: &str,
        cost: &mut KeyIdxReadCost,
    ) -> Result<CatalogSections, PostingsBuildError> {
        cost.section_gets += 1;
        let got = store
            .get(key, GetRange::Range(self.start, self.end))
            .await?;
        cost.section_bytes += got.data.len() as u64;
        if got.data.len() as u64 != self.len() {
            return Err(SegmentError::SectionOutOfBounds.into());
        }
        let sections = self
            .ranges
            .iter()
            .map(|&(lo, hi)| {
                got.data
                    .slice((lo - self.start) as usize..(hi - self.start) as usize)
            })
            .collect();
        Ok(CatalogSections {
            sections,
            chunked: self.chunked,
        })
    }
}

/// The stored bytes of an object's catalog sections, in decoder order.
pub(super) struct CatalogSections {
    sections: Vec<Bytes>,
    chunked: bool,
}

impl CatalogSections {
    /// The object's series. Each section's length and crc32c are checked
    /// before its bytes are used.
    pub(super) fn series(
        &self,
        location: &FooterLocation,
        charge: &mut dyn CatalogCharge,
    ) -> Result<Vec<SeriesEntry>, SegmentError> {
        let (footer, version) = (&location.footer, location.version);
        let limits = ReaderLimits::default();
        let decoded = match (self.chunked, self.sections.as_slice()) {
            (true, [dict, ids, idx, chunks]) => ravel_segment::decode_catalog_v5_chunked_charged(
                footer, version, dict, ids, idx, chunks, limits, charge,
            )?,
            (false, [dict, ids, meta]) => ravel_segment::decode_catalog_v4_charged(
                footer, version, dict, ids, meta, limits, charge,
            )?,
            _ => return Err(SegmentError::SparseSectionsIncomplete),
        };
        Ok(decoded.into_iter().map(|e| e.entry).collect())
    }
}
