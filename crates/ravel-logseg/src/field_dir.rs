//! FIELD_DIR section (docs/log-segment-format.md "FIELD_DIR").
//!
//! Maps each dynamic column to its column id and object-wide stats. Fixed
//! columns (ids 0..=9) never appear here; dynamic columns start at
//! [`crate::record::FIRST_DYNAMIC_COL`]. A column holds either an attribute or,
//! from trailer version 6, the values at a declared body path ([`FieldOrigin`]).
//! An attribute observed with two value types yields two entries (per-type
//! splitting). Entries are sorted ascending by `(origin, name bytes, type)`.
//! Decode is untrusted: a non-ascending sequence, a count over the cap, an
//! unknown type or origin byte, a body path that does not decode or has a type
//! JSON has no token for, or truncation is `Corrupted`.
//!
//! A body path's column is not an attribute (ADR-5699 decision 8), so the plain
//! names here ([`FieldDir::entries`], [`FieldDir::column`]) mean attributes
//! only: a caller that does not know about body paths never sees one.

use crate::body_path::{BodyPathType, decode_body_path, encode_body_path};
use crate::error::LogSegError;
use crate::footer::{BodyPath, LogFooter, has_body_paths};
use crate::record::{FieldSel, FieldType, Predicate};
use crate::skip_index::{NumArm, NumRangeArm};
use crate::varint::{get_uvarint, put_uvarint};

/// Where a dynamic column's values come from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum FieldOrigin {
    /// A per-record attribute; the entry's name is the attribute's.
    Attribute = 0,
    /// The JSON body text at a declared path; the entry's name is the path
    /// ([`crate::body_path::encode_body_path`]).
    BodyPath = 1,
}

impl FieldOrigin {
    /// Maps a stored origin byte; an unknown byte is the caller's to reject.
    pub fn from_u8(v: u8) -> Option<FieldOrigin> {
        Some(match v {
            0 => FieldOrigin::Attribute,
            1 => FieldOrigin::BodyPath,
            _ => return None,
        })
    }

    /// The stored origin byte.
    pub fn to_u8(self) -> u8 {
        self as u8
    }
}

/// One FIELD_DIR entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FieldEntry {
    pub origin: FieldOrigin,
    /// The attribute name, or the encoded path. Compare names of one origin
    /// only: an attribute may be called what a path encodes as.
    pub name: String,
    pub ty: FieldType,
    pub column_id: u32,
    pub present_blocks: u32,
    pub null_count: u64,
}

/// The decoded FIELD_DIR: entries sorted ascending by
/// `(origin, name bytes, type)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FieldDir {
    entries: Vec<FieldEntry>,
    /// How many entries are attributes. They come first.
    attributes: usize,
}

impl FieldDir {
    /// Builds a directory from entries already sorted by
    /// `(origin, name bytes, type)`.
    pub fn new(entries: Vec<FieldEntry>) -> Self {
        let attributes = entries.partition_point(|e| e.origin == FieldOrigin::Attribute);
        FieldDir {
            entries,
            attributes,
        }
    }

    /// The attribute columns, ascending by `(name bytes, type)`.
    pub fn entries(&self) -> &[FieldEntry] {
        &self.entries[..self.attributes]
    }

    /// The body-path columns, ascending by `(encoded path bytes, type)`.
    pub fn body_path_entries(&self) -> &[FieldEntry] {
        &self.entries[self.attributes..]
    }

    /// Every column of both origins, for what works by column id alone: page
    /// decode, page validation and sizing.
    pub fn all_entries(&self) -> &[FieldEntry] {
        &self.entries
    }

    /// How many columns there are, of both origins.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether there is no column of either origin.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The attribute column `(name, ty)`, if present. Never a body path's.
    pub fn column(&self, name: &str, ty: FieldType) -> Option<&FieldEntry> {
        lookup(self.entries(), name, ty)
    }

    /// The column of the values of type `ty` at body path `path`, if present.
    /// `None` does not mean the path is null in every body: only an object that
    /// lists the path ([`LogFooter::body_paths`]) extracted it.
    pub fn body_path_column<K: AsRef<str>>(
        &self,
        path: &[K],
        ty: BodyPathType,
    ) -> Option<&FieldEntry> {
        lookup(
            self.body_path_entries(),
            &encode_body_path(path),
            ty.field_type(),
        )
    }

    /// The dynamic column of `field`'s values of type `ty`, if this object has
    /// one. The one place a predicate's selector becomes a column: an attribute
    /// is looked up among the attributes and a body path among the body paths, by
    /// its full `(path, type)` pair, so neither answers for the other. `None` for
    /// the fixed columns, and for a body path at a type no body path has.
    pub fn selected_column(&self, field: &FieldSel, ty: FieldType) -> Option<&FieldEntry> {
        match field {
            FieldSel::Body | FieldSel::SeverityText => None,
            FieldSel::Attr(name) => self.column(name, ty),
            FieldSel::BodyPath(path) => {
                self.body_path_column(path, BodyPathType::from_field_type(ty)?)
            }
        }
    }

    /// The entry with the given column id, if present, whatever its origin.
    pub fn by_column_id(&self, column_id: u32) -> Option<&FieldEntry> {
        self.entries.iter().find(|e| e.column_id == column_id)
    }

    /// Resolve prune-only [`Predicate::NumRange`] and [`Predicate::NumNotEq`] arms to
    /// [`SkipIndex::candidate_blocks`](crate::skip_index::SkipIndex::
    /// candidate_blocks) inputs, using this object's own column ids.
    ///
    /// Each arm names an attribute or a body path and its exact column type; it
    /// resolves to the column [`FieldDir::selected_column`] returns. An
    /// arm whose field does not resolve to such a column -- an unknown name or
    /// path, one stored only under other types, or a fixed column -- yields
    /// no [`NumArm`] and so prunes nothing, the same degrade-safe
    /// fallthrough the unindexed POSTINGS field takes (ADR-0013). The bounds pass
    /// straight through as bit patterns; the range is prune-only, so the exact
    /// residual stays the caller's job (ADR-0095 decision 6). A `NumNotEq` arm
    /// resolves the same way, with the type fixed to `I64`. Other arms
    /// (a POSTINGS `Equals`, an `And`) are ignored: they are not skip-index
    /// pruning primitives.
    ///
    /// Shared by [`RlogReader::scan_blocks`](crate::RlogReader::scan_blocks) at
    /// decode and by the query-side block-range fetcher at fetch, so both resolve
    /// the exact same arms against the exact same directory (the arms a fetch
    /// prunes on are byte-for-byte the arms decode prunes on).
    pub fn numeric_range_arms(&self, prune: &[&Predicate]) -> Vec<NumArm> {
        let mut out = Vec::new();
        for a in prune {
            match a {
                Predicate::NumRange {
                    field,
                    ty,
                    min,
                    max,
                } => {
                    if let Some(entry) = self.selected_column(field, *ty) {
                        out.push(NumArm::Range(NumRangeArm {
                            column_id: entry.column_id,
                            ty: *ty,
                            min_bits: *min,
                            max_bits: *max,
                        }));
                    }
                }
                Predicate::NumNotEq { field, value } => {
                    if let Some(entry) = self.selected_column(field, FieldType::I64) {
                        out.push(NumArm::NotEq {
                            column_id: entry.column_id,
                            value: *value,
                        });
                    }
                }
                _ => {}
            }
        }
        out
    }

    /// Serializes the section in its uncompressed form, as an object of trailer
    /// version `version` holds it. Version 5 has no origin byte and no body-path
    /// column, so only the attributes are written under it.
    pub fn encode(&self, version: u16) -> Vec<u8> {
        let with_origin = has_body_paths(version);
        let entries = if with_origin {
            self.all_entries()
        } else {
            self.entries()
        };
        let mut out = Vec::new();
        out.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        for e in entries {
            if with_origin {
                out.push(e.origin.to_u8());
            }
            put_uvarint(&mut out, e.name.len() as u64);
            out.extend_from_slice(e.name.as_bytes());
            out.push(e.ty.to_u8());
            put_uvarint(&mut out, u64::from(e.column_id));
            put_uvarint(&mut out, u64::from(e.present_blocks));
            put_uvarint(&mut out, e.null_count);
        }
        out
    }

    /// Decodes the FIELD_DIR of the object `footer` is the footer of, and checks
    /// it against the footer's BODY_PATHS: each listed path has a column, and
    /// each body-path column is listed. This is how a reader opens an object;
    /// [`FieldDir::decode`] alone leaves the two unchecked.
    pub fn decode_for(
        footer: &LogFooter,
        bytes: &[u8],
        max_entries: u64,
    ) -> Result<Self, LogSegError> {
        let dir = Self::decode(bytes, max_entries, footer.version)?;
        dir.check_body_paths(&footer.body_paths)?;
        Ok(dir)
    }

    /// Refuses a body path listed without a column, and a body-path column that
    /// is not listed. Neither side holds a `(path, type)` twice, so equal counts
    /// and every listed path found make the two sets equal.
    pub(crate) fn check_body_paths(&self, body_paths: &[BodyPath]) -> Result<(), LogSegError> {
        for b in body_paths {
            if self.body_path_column(&b.path, b.ty).is_none() {
                return Err(LogSegError::Corrupted(format!(
                    "body path {:?} of type {:?} is listed but has no column",
                    b.path, b.ty
                )));
            }
        }
        let columns = self.body_path_entries().len();
        if columns != body_paths.len() {
            return Err(LogSegError::Corrupted(format!(
                "{columns} body path columns but {} listed body paths",
                body_paths.len()
            )));
        }
        Ok(())
    }

    /// Decodes the uncompressed section form of an object of trailer version
    /// `version`. Rejects a count over `max_entries`, an unknown type or origin
    /// byte, a body path that does not decode or is not str, i64 or bool, a
    /// non-ascending `(origin, name, type)` sequence, truncation, and trailing
    /// bytes. A caller with the object's footer uses [`FieldDir::decode_for`].
    pub fn decode(bytes: &[u8], max_entries: u64, version: u16) -> Result<Self, LogSegError> {
        let count_bytes = bytes
            .get(0..4)
            .ok_or_else(|| LogSegError::Corrupted("field_dir truncated at count".into()))?;
        let count = u32::from_le_bytes([
            count_bytes[0],
            count_bytes[1],
            count_bytes[2],
            count_bytes[3],
        ]) as u64;
        if count > max_entries {
            return Err(LogSegError::Corrupted(format!(
                "field_dir count {count} over cap {max_entries}"
            )));
        }
        let mut pos = 4usize;
        let mut entries: Vec<FieldEntry> = Vec::with_capacity(count.min(1 << 16) as usize);
        for _ in 0..count {
            let origin = if has_body_paths(version) {
                let byte = *bytes.get(pos).ok_or_else(|| {
                    LogSegError::Corrupted("field_dir truncated at origin".into())
                })?;
                pos += 1;
                FieldOrigin::from_u8(byte)
                    .ok_or_else(|| LogSegError::Corrupted(format!("field_dir bad origin {byte}")))?
            } else {
                FieldOrigin::Attribute
            };
            let name_len = get_uvarint(bytes, &mut pos)?;
            let name_len = usize::try_from(name_len)
                .map_err(|_| LogSegError::Corrupted("field_dir name len".into()))?;
            let end = pos
                .checked_add(name_len)
                .ok_or_else(|| LogSegError::Corrupted("field_dir name overflow".into()))?;
            let name_bytes = bytes
                .get(pos..end)
                .ok_or_else(|| LogSegError::Corrupted("field_dir name truncated".into()))?;
            let name = std::str::from_utf8(name_bytes)
                .map_err(|_| LogSegError::Corrupted("field_dir name not utf-8".into()))?
                .to_string();
            pos = end;
            let ty_byte = *bytes
                .get(pos)
                .ok_or_else(|| LogSegError::Corrupted("field_dir truncated at type".into()))?;
            pos += 1;
            let ty = FieldType::from_u8(ty_byte)
                .ok_or_else(|| LogSegError::Corrupted(format!("field_dir bad type {ty_byte}")))?;
            if origin == FieldOrigin::BodyPath {
                decode_body_path(&name)?;
                if BodyPathType::from_field_type(ty).is_none() {
                    return Err(LogSegError::Corrupted(format!(
                        "field_dir body path {name:?} has type {ty:?}"
                    )));
                }
            }
            if entries
                .last()
                .is_some_and(|p| (origin, name.as_str(), ty) <= (p.origin, p.name.as_str(), p.ty))
            {
                return Err(LogSegError::Corrupted("field_dir not ascending".into()));
            }
            let column_id = u32::try_from(get_uvarint(bytes, &mut pos)?)
                .map_err(|_| LogSegError::Corrupted("field_dir column_id range".into()))?;
            let present_blocks = u32::try_from(get_uvarint(bytes, &mut pos)?)
                .map_err(|_| LogSegError::Corrupted("field_dir present_blocks range".into()))?;
            let null_count = get_uvarint(bytes, &mut pos)?;
            entries.push(FieldEntry {
                origin,
                name,
                ty,
                column_id,
                present_blocks,
                null_count,
            });
        }
        if pos != bytes.len() {
            return Err(LogSegError::Corrupted("field_dir trailing bytes".into()));
        }
        Ok(FieldDir::new(entries))
    }
}

/// The `(name, ty)` entry of `entries`, which are of one origin and sorted.
fn lookup<'a>(entries: &'a [FieldEntry], name: &str, ty: FieldType) -> Option<&'a FieldEntry> {
    entries
        .binary_search_by(|e| {
            e.name
                .as_bytes()
                .cmp(name.as_bytes())
                .then_with(|| e.ty.to_u8().cmp(&ty.to_u8()))
        })
        .ok()
        .map(|i| &entries[i])
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use crate::footer::VERSION;

    fn dir() -> FieldDir {
        // Sorted by (name bytes, type). "http" appears as both Str and I64.
        FieldDir::new(vec![
            FieldEntry {
                origin: FieldOrigin::Attribute,
                name: "http".into(),
                ty: FieldType::Str,
                column_id: 10,
                present_blocks: 3,
                null_count: 100,
            },
            FieldEntry {
                origin: FieldOrigin::Attribute,
                name: "http".into(),
                ty: FieldType::I64,
                column_id: 11,
                present_blocks: 2,
                null_count: 5,
            },
            FieldEntry {
                origin: FieldOrigin::Attribute,
                name: "level".into(),
                ty: FieldType::Str,
                column_id: 12,
                present_blocks: 8,
                null_count: 0,
            },
        ])
    }

    #[test]
    fn roundtrip_and_lookup() {
        let d = dir();
        let bytes = d.encode(VERSION);
        let got = FieldDir::decode(&bytes, 1000, VERSION).expect("decode");
        assert_eq!(got, d);
        assert_eq!(
            got.column("http", FieldType::Str).map(|e| e.column_id),
            Some(10)
        );
        assert_eq!(
            got.column("http", FieldType::I64).map(|e| e.column_id),
            Some(11)
        );
        assert_eq!(
            got.column("level", FieldType::Str).map(|e| e.column_id),
            Some(12)
        );
        assert!(got.column("level", FieldType::I64).is_none());
        assert!(got.column("missing", FieldType::Str).is_none());
        assert_eq!(got.by_column_id(11).map(|e| e.name.as_str()), Some("http"));
    }

    #[test]
    fn rejects_unsorted_and_bad_type() {
        let d = FieldDir::new(vec![
            FieldEntry {
                origin: FieldOrigin::Attribute,
                name: "b".into(),
                ty: FieldType::Str,
                column_id: 10,
                present_blocks: 0,
                null_count: 0,
            },
            FieldEntry {
                origin: FieldOrigin::Attribute,
                name: "a".into(),
                ty: FieldType::Str,
                column_id: 11,
                present_blocks: 0,
                null_count: 0,
            },
        ]);
        assert!(matches!(
            FieldDir::decode(&d.encode(VERSION), 1000, VERSION),
            Err(LogSegError::Corrupted(_))
        ));
        // Corrupt the type byte of a single-entry directory to an unknown value.
        let single = FieldDir::new(vec![FieldEntry {
            origin: FieldOrigin::Attribute,
            name: "a".into(),
            ty: FieldType::Str,
            column_id: 10,
            present_blocks: 0,
            null_count: 0,
        }]);
        let mut bytes = single.encode(VERSION);
        // layout: count(4) name_len(1) 'a'(1) type(1) ...
        bytes[6] = 0xff;
        assert!(matches!(
            FieldDir::decode(&bytes, 1000, VERSION),
            Err(LogSegError::Corrupted(_))
        ));
    }

    #[test]
    fn rejects_count_over_cap_and_truncation() {
        let bytes = dir().encode(VERSION);
        assert!(matches!(
            FieldDir::decode(&bytes, 1, VERSION),
            Err(LogSegError::Corrupted(_))
        ));
        assert!(matches!(
            FieldDir::decode(&bytes[..bytes.len() - 1], 1000, VERSION),
            Err(LogSegError::Corrupted(_))
        ));
    }
}
