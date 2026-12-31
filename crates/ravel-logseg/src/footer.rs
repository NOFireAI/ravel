//! LogFooter, the 16-byte trailer, and the reader open protocol
//! (docs/log-segment-format.md "Reader protocol", "LogFooter").
//!
//! The footer is the `ravel.logseg.v1.LogFooter` protobuf; the trailer mirrors
//! RSEG's shape. `footer_crc32c` covers the footer bytes plus every trailer
//! byte except the crc field itself (ADR-0010 §4). [`open`] performs the full
//! reader protocol on a whole object and validates the section table before
//! returning any descriptor.

use std::collections::HashSet;

use prost::Message;
use ravel_codec::key_idx::key_idx_prefix_range;
use ravel_proto::logseg::v1 as pb;

use crate::body_path::{BodyPathType, encode_body_path};
use crate::error::LogSegError;
use crate::source::ByteSource;

/// Trailer magic, last 4 bytes of every RLOG object.
pub const MAGIC: [u8; 4] = *b"RLG1";
/// RLOG trailer version. Bumped 1 -> 2 by ADR-0032 to carry compaction
/// identity (`level`, `input_set_hash`, `part_index`) in the footer, and 2 -> 3
/// by ADR-0095, which redefined what a SKIP_IDX numeric stat (`NumStat`) means:
/// an I64/F64/Bool stat now bounds the value each row *resolves* for the
/// column's attribute name -- its resource and scope layers overridden by its
/// own attributes, cross-type duplicates resolved -- rather than the raw
/// columnar occurrence. A row that carries no occurrence of the name at all is
/// bounded too, by whatever its stream layer gives it. The bytes are unchanged
/// in shape, so nothing but this version byte distinguishes the two meanings.
///
/// Bumped 3 -> 4 by ADR-0699, which moved BLOCKS to row groups whose pages are
/// stored column-major and moved the page descriptors out of the block header
/// into the new PAGE_DIR section. A version-4 block is not a contiguous byte
/// range and has no header, so nothing but this version byte tells a reader
/// which of the two layouts BLOCKS holds.
///
/// Bumped 4 -> 5 by ADR-2135, which added the footer sort descriptor and
/// clustering generation, put the covered-column list at the head of BLOOM,
/// sized each bloom filter to a multiple of 512 bits instead of a power of
/// two, and reserved encoding tags 10-13.
///
/// Versions 3 and 4 are not readable: ADR-0892 and ADR-2135 deleted their
/// readers. This is the older of the two versions this build reads and writes,
/// and the one a writer emits until `rlog` is activated at [`VERSION_6`]
/// (ADR-4233 decision 2). A stored object of a version outside
/// [`SUPPORTED_VERSIONS`] is rejected with [`LogSegError::UnsupportedVersion`].
pub const VERSION: u16 = 5;

/// RLOG trailer version 6 (ADR-5699 decision 5): version 5 with an origin byte
/// in every FIELD_DIR entry and the BODY_PATHS list in the footer, so an object
/// can hold typed columns copied out of the JSON body text beside its attribute
/// columns. Nothing else in the layout changes. Written only once an operator
/// activates `rlog` at 6.
pub const VERSION_6: u16 = 6;

/// The set of RLOG trailer versions this build's reader accepts. The window is
/// contiguous and never accepts anything below its floor, so a retired version
/// stays rejected.
/// This is the single source the reader gate and the CLI
/// `audit-versions`/`migrate` paths all read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SupportedVersions {
    newest: u16,
    oldest: u16,
}

impl SupportedVersions {
    /// A window accepting exactly one version.
    pub const fn single(version: u16) -> Self {
        Self {
            newest: version,
            oldest: version,
        }
    }

    /// The N/N-1 window: accept `newest` and the immediately preceding version
    /// (ADR-0066 decision 1).
    pub const fn n_and_prev(newest: u16) -> Self {
        // `newest` is always a real format version (>= 1), so the predecessor
        // never underflows.
        Self {
            newest,
            oldest: newest - 1,
        }
    }

    /// The newest accepted version, which a writer emits only once it is
    /// activated.
    pub const fn newest(&self) -> u16 {
        self.newest
    }

    /// The oldest accepted version (the window floor).
    pub const fn oldest(&self) -> u16 {
        self.oldest
    }

    /// Whether `version` is inside the accepted window.
    pub const fn contains(&self, version: u16) -> bool {
        version >= self.oldest && version <= self.newest
    }
}

/// RLOG's supported-version window, `{5, 6}`: the reader accepts these, and a
/// writer may be told to emit any of them ([`WriteVersion::new`] refuses
/// anything else). This is the window the reader gate, `audit-versions` and
/// `migrate` read. `newest()` is not the version this build writes by default:
/// that is [`WriteVersion::CURRENT`].
#[cfg(not(feature = "format-drill"))]
pub const SUPPORTED_VERSIONS: SupportedVersions = SupportedVersions::n_and_prev(VERSION_6);

/// Under the test-only `format-drill` feature the window has the drill version
/// on top, so it is one wider than a release build's (ADR-4233 decision 9).
#[cfg(feature = "format-drill")]
pub const SUPPORTED_VERSIONS: SupportedVersions = SupportedVersions {
    newest: VERSION_DRILL,
    oldest: VERSION,
};

/// The drill version (ADR-4233 decision 9): [`VERSION_6`]'s bytes under a
/// trailer version one higher, so the release after the newest real version can
/// be rehearsed without bumping a production one. No reader behaviour differs
/// between the two; only the trailer field (and the footer crc over it) does.
/// Exists only under the test-only `format-drill` feature, which
/// `scripts/guards/check-release-profile.sh` refuses in the published-image
/// build.
#[cfg(feature = "format-drill")]
pub const VERSION_DRILL: u16 = VERSION_6 + 1;

/// Whether an object of `version` has the FIELD_DIR origin byte and may list
/// body paths.
pub(crate) const fn has_body_paths(version: u16) -> bool {
    version >= VERSION_6
}

/// The trailer version an [`crate::writer::RlogWriter`] emits (ADR-4233
/// decision 2). Holds only a version inside [`SUPPORTED_VERSIONS`]: the one
/// constructor refuses anything else, so a writer cannot be asked to emit an
/// object this build's reader would reject.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriteVersion(u16);

impl WriteVersion {
    /// What a writer emits unless told otherwise: [`VERSION`], since a writer
    /// emits the oldest window version until a newer one is activated (ADR-4233
    /// decision 2).
    pub const CURRENT: WriteVersion = WriteVersion(VERSION);

    /// `version` as a write version, or [`LogSegError::UnsupportedVersion`]
    /// when it is outside [`SUPPORTED_VERSIONS`].
    pub fn new(version: u16) -> Result<Self, LogSegError> {
        if SUPPORTED_VERSIONS.contains(version) {
            Ok(WriteVersion(version))
        } else {
            Err(LogSegError::UnsupportedVersion(version))
        }
    }

    /// The trailer version number.
    pub const fn number(self) -> u16 {
        self.0
    }
}

const _: () = assert!(SUPPORTED_VERSIONS.contains(WriteVersion::CURRENT.number()));

/// Signal byte for log segments.
pub const SIGNAL_LOGS: u8 = 2;
/// Reserved trailer byte; must be zero.
pub const RESERVED: u8 = 0;
/// Trailer size: footer_len(4) + footer_crc32c(4) + version(2) + signal(1) +
/// reserved(1) + magic(4).
pub const TRAILER_LEN: usize = 16;

/// Section `comp` tag: stored raw.
pub const COMP_NONE: u8 = 0;
/// Section `comp` tag: zstd frame.
pub const COMP_ZSTD: u8 = 2;

/// Default per-section decompressed-size cap used during open validation.
pub const DEFAULT_MAX_SECTION_UNCOMP: u64 = 1 << 30;

/// Section kinds (docs/log-segment-format.md). The five v1 kinds are mandatory;
/// any other kind is skipped. POSTINGS (added by ADR-0049) is optional: absent
/// is always legal, so it is validated separately from the mandatory-five loop
/// below rather than added to `known`.
pub mod kind {
    pub const STREAM_DIR: u32 = 1;
    pub const FIELD_DIR: u32 = 2;
    pub const BLOCKS: u32 = 3;
    pub const SKIP_IDX: u32 = 4;
    pub const BLOOM: u32 = 5;
    pub const POSTINGS: u32 = 6;
    // Kind 7 is reserved for GRAM_IDX (ADR-0105), which has no implementation
    // yet; PAGE_DIR takes the next free number rather than that one.
    /// Per-row-group, per-column-chunk, per-page directory
    /// (ADR-0699 decision 2). Mandatory since trailer version 4, and in
    /// version 5, the only version this build reads.
    pub const PAGE_DIR: u32 = 8;
    /// Exact-key index from declared field values (and `trace_id`) to the
    /// level-0 block ordinals holding them (ADR-2707 decision 3). Optional:
    /// written only when the tenant declares indexed fields, so a version 5
    /// object without it is legal. Its footer entry carries `prefix_len`.
    pub const KEY_IDX: u32 = 9;
}

/// One section table entry (mirrors `ravel.logseg.v1.Section`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct SectionDesc {
    pub kind: u32,
    pub offset: u64,
    pub len: u64,
    pub crc32c: u32,
    pub comp: u8,
    pub uncomp_len: u64,
    /// KEY_IDX prefix length (header plus field directories). Written only on
    /// the [`kind::KEY_IDX`] entry and validated only there; readers ignore it
    /// on every other kind.
    pub prefix_len: u32,
}

/// One BODY_PATHS entry: a declared body path every record of the object was
/// extracted for, and the type of its column (ADR-5699 decision 5).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct BodyPath {
    /// Object keys, outermost first.
    pub path: Vec<String>,
    pub ty: BodyPathType,
}

/// The decoded footer (mirrors `ravel.logseg.v1.LogFooter`).
#[derive(Clone, Debug, PartialEq)]
pub struct LogFooter {
    /// The trailer version the footer was read under, or is to be written
    /// under. It is in the trailer, not in the footer message, and it selects
    /// the FIELD_DIR grammar.
    pub version: u16,
    pub tenant_hash: [u8; 16],
    pub shard: u32,
    pub writer_id: [u8; 16],
    pub writer_epoch: u64,
    pub writer_seq: u64,
    pub min_ts_ns: i64,
    pub max_ts_ns: i64,
    pub min_observed_ts_ns: i64,
    pub max_observed_ts_ns: i64,
    pub record_count: u64,
    pub block_count: u64,
    pub stream_count: u64,
    pub sections: Vec<SectionDesc>,
    /// Compaction level: 0 = L0 flush object, 1 = L1 compacted part (ADR-0032).
    pub level: u32,
    /// Hash over the sorted input list of a compaction (empty on an L0 object),
    /// same canonical convention as RSEG's `input_set_hash`.
    pub input_set_hash: Vec<u8>,
    /// Part ordinal within one compaction output (0 on an L0 object).
    pub part_index: u32,
    /// The object's row order (ADR-2135 decision 2). `None` is the default
    /// `(stream_ref, ts)` order.
    pub sort_descriptor: Option<SortDescriptor>,
    /// The tenant clustering generation the object was written under: 0 when
    /// the tenant never set a key. A cleared key leaves `sort_descriptor`
    /// `None` with a nonzero generation; a descriptor with generation 0 is
    /// refused as corrupt.
    pub clustering_generation: u64,
    /// The body paths this object holds a column for, and extracted for every
    /// one of its records. Always empty in a version 5 object. A path that is
    /// not here says nothing about the bodies: it was not extracted.
    pub body_paths: Vec<BodyPath>,
    /// Section kind ids this object's directory names that this build does
    /// not recognize (ADR-4233 decision 4, hazard H6, reader side). Every
    /// such kind is skipped over, bounds-checked but otherwise untouched
    /// (docs/log-segment-format.md: unknown kinds are skipped); this is the
    /// list of what was skipped. Empty for an object this build wrote.
    /// Sorted ascending, deduplicated. Populated by `open`/`open_from_suffix`
    /// via `validate_sections`; empty on a `LogFooter` built any other way.
    pub unknown_section_kinds: Vec<u32>,
}

/// Width of the time bucket leading a clustered sort key.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum SortBucketWidth {
    OneHour,
    SixHours,
    OneDay,
}

impl SortBucketWidth {
    /// The bucket width in nanoseconds, the divisor of `ts.div_euclid`.
    pub fn width_ns(self) -> i64 {
        const NS_PER_HOUR: i64 = 3_600_000_000_000;
        match self {
            SortBucketWidth::OneHour => NS_PER_HOUR,
            SortBucketWidth::SixHours => 6 * NS_PER_HOUR,
            SortBucketWidth::OneDay => 24 * NS_PER_HOUR,
        }
    }
}

/// Value type of one sort key column.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum SortKeyType {
    Str,
    I64,
    Bool,
    Bytes,
}

/// One sort key column: a declared typed attribute name and its type.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct SortKeyColumn {
    pub name: String,
    pub ty: SortKeyType,
}

/// Most key columns a sort descriptor may name (ADR-2135 decision 1).
pub const MAX_SORT_KEY_COLUMNS: usize = 4;

/// A clustered row order: `(stream_ref, ts.div_euclid(bucket), key_columns in
/// order, ts)`. `key_columns` holds 1 to [`MAX_SORT_KEY_COLUMNS`] entries.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct SortDescriptor {
    pub bucket_width: SortBucketWidth,
    pub key_columns: Vec<SortKeyColumn>,
}

impl SortDescriptor {
    fn to_proto(&self) -> pb::SortDescriptor {
        let bucket_width = match self.bucket_width {
            SortBucketWidth::OneHour => pb::SortBucketWidth::OneHour,
            SortBucketWidth::SixHours => pb::SortBucketWidth::SixHours,
            SortBucketWidth::OneDay => pb::SortBucketWidth::OneDay,
        };
        pb::SortDescriptor {
            bucket_width: bucket_width as i32,
            key_columns: self
                .key_columns
                .iter()
                .map(|c| {
                    let ty = match c.ty {
                        SortKeyType::Str => pb::SortKeyColumnType::Str,
                        SortKeyType::I64 => pb::SortKeyColumnType::I64,
                        SortKeyType::Bool => pb::SortKeyColumnType::Bool,
                        SortKeyType::Bytes => pb::SortKeyColumnType::Bytes,
                    };
                    pb::SortKeyColumn {
                        name: c.name.clone(),
                        r#type: ty as i32,
                    }
                })
                .collect(),
        }
    }

    fn from_proto(p: pb::SortDescriptor, generation: u64) -> Result<Self, LogSegError> {
        let bucket_width = match pb::SortBucketWidth::try_from(p.bucket_width) {
            Ok(pb::SortBucketWidth::OneHour) => SortBucketWidth::OneHour,
            Ok(pb::SortBucketWidth::SixHours) => SortBucketWidth::SixHours,
            Ok(pb::SortBucketWidth::OneDay) => SortBucketWidth::OneDay,
            Ok(pb::SortBucketWidth::Unspecified) | Err(_) => {
                return Err(LogSegError::Corrupted(format!(
                    "footer sort descriptor bucket width {} unknown",
                    p.bucket_width
                )));
            }
        };
        let mut key_columns: Vec<SortKeyColumn> = Vec::with_capacity(p.key_columns.len());
        for c in p.key_columns {
            let ty = match pb::SortKeyColumnType::try_from(c.r#type) {
                Ok(pb::SortKeyColumnType::Str) => SortKeyType::Str,
                Ok(pb::SortKeyColumnType::I64) => SortKeyType::I64,
                Ok(pb::SortKeyColumnType::Bool) => SortKeyType::Bool,
                Ok(pb::SortKeyColumnType::Bytes) => SortKeyType::Bytes,
                Ok(pb::SortKeyColumnType::Unspecified) | Err(_) => {
                    return Err(LogSegError::Corrupted(format!(
                        "footer sort key column {:?} type {} unknown",
                        c.name, c.r#type
                    )));
                }
            };
            key_columns.push(SortKeyColumn { name: c.name, ty });
        }
        let d = SortDescriptor {
            bucket_width,
            key_columns,
        };
        d.validate(generation).map_err(|e| match e {
            LogSegError::InvalidSortDescriptor(why) => {
                LogSegError::Corrupted(format!("footer sort descriptor: {why}"))
            }
            other => other,
        })?;
        Ok(d)
    }

    /// Refuses a descriptor no writer, footer or catalog key may carry: one
    /// paired with clustering generation 0, one with a key column count outside
    /// 1..=[`MAX_SORT_KEY_COLUMNS`], an empty key column name, or a name given
    /// twice. The bucket width and column types are closed enums, so an
    /// unspecified width or type cannot reach this check; the footer decoder
    /// refuses those while it builds the descriptor. Every refusal is
    /// [`LogSegError::InvalidSortDescriptor`]; the footer decoder reports the
    /// same message as `Corrupted`.
    pub fn validate(&self, generation: u64) -> Result<(), LogSegError> {
        if generation == 0 {
            return Err(LogSegError::InvalidSortDescriptor(
                "a descriptor needs a nonzero clustering generation".into(),
            ));
        }
        let n = self.key_columns.len();
        if n == 0 || n > MAX_SORT_KEY_COLUMNS {
            return Err(LogSegError::InvalidSortDescriptor(format!(
                "{n} key columns, not 1..={MAX_SORT_KEY_COLUMNS}"
            )));
        }
        for (i, c) in self.key_columns.iter().enumerate() {
            if c.name.is_empty() {
                return Err(LogSegError::InvalidSortDescriptor(
                    "key column name empty".into(),
                ));
            }
            if self.key_columns[..i].iter().any(|k| k.name == c.name) {
                return Err(LogSegError::InvalidSortDescriptor(format!(
                    "key column {:?} named twice",
                    c.name
                )));
            }
        }
        Ok(())
    }
}

/// Decodes BODY_PATHS. Refuses an entry of an unknown type, with no key or with
/// an empty key, one given twice, more entries than an object can have columns,
/// and any entry under a version that has none.
fn body_paths_from_proto(
    entries: Vec<pb::BodyPath>,
    version: u16,
) -> Result<Vec<BodyPath>, LogSegError> {
    if entries.is_empty() {
        return Ok(Vec::new());
    }
    if !has_body_paths(version) {
        return Err(LogSegError::Corrupted(format!(
            "footer of a version {version} object lists {} body paths",
            entries.len()
        )));
    }
    if entries.len() as u64 > crate::writer::MAX_DYNAMIC_COLUMNS {
        return Err(LogSegError::Corrupted(format!(
            "footer lists {} body paths, more than an object has columns",
            entries.len()
        )));
    }
    let mut out = Vec::with_capacity(entries.len());
    let mut seen = HashSet::with_capacity(entries.len());
    for e in entries {
        let ty = match pb::BodyPathValueType::try_from(e.r#type) {
            Ok(pb::BodyPathValueType::Str) => BodyPathType::Str,
            Ok(pb::BodyPathValueType::I64) => BodyPathType::I64,
            Ok(pb::BodyPathValueType::Bool) => BodyPathType::Bool,
            Ok(pb::BodyPathValueType::Unspecified) | Err(_) => {
                return Err(LogSegError::Corrupted(format!(
                    "footer body path {:?} type {} unknown",
                    e.path, e.r#type
                )));
            }
        };
        if e.path.is_empty() || e.path.iter().any(String::is_empty) {
            return Err(LogSegError::Corrupted(format!(
                "footer body path {:?} is empty or has an empty key",
                e.path
            )));
        }
        if !seen.insert((encode_body_path(&e.path), ty)) {
            return Err(LogSegError::Corrupted(format!(
                "footer body path {:?} listed twice as {ty:?}",
                e.path
            )));
        }
        out.push(BodyPath { path: e.path, ty });
    }
    Ok(out)
}

impl LogFooter {
    /// The descriptor for a known section kind, if present.
    pub fn section(&self, kind: u32) -> Option<&SectionDesc> {
        self.sections.iter().find(|s| s.kind == kind)
    }

    fn to_proto(&self) -> pb::LogFooter {
        pb::LogFooter {
            tenant_hash: self.tenant_hash.to_vec(),
            shard: self.shard,
            writer_id: self.writer_id.to_vec(),
            writer_epoch: self.writer_epoch,
            writer_seq: self.writer_seq,
            min_ts_ns: self.min_ts_ns,
            max_ts_ns: self.max_ts_ns,
            min_observed_ts_ns: self.min_observed_ts_ns,
            max_observed_ts_ns: self.max_observed_ts_ns,
            record_count: self.record_count,
            block_count: self.block_count,
            stream_count: self.stream_count,
            sections: self
                .sections
                .iter()
                .map(|s| pb::Section {
                    kind: s.kind,
                    offset: s.offset,
                    len: s.len,
                    crc32c: s.crc32c,
                    comp: i32::from(s.comp),
                    uncompressed_len: s.uncomp_len,
                    prefix_len: s.prefix_len,
                })
                .collect(),
            level: self.level,
            input_set_hash: self.input_set_hash.clone(),
            part_index: self.part_index,
            sort_descriptor: self.sort_descriptor.as_ref().map(SortDescriptor::to_proto),
            clustering_generation: self.clustering_generation,
            body_paths: self
                .body_paths
                .iter()
                .map(|b| {
                    let ty = match b.ty {
                        BodyPathType::Str => pb::BodyPathValueType::Str,
                        BodyPathType::I64 => pb::BodyPathValueType::I64,
                        BodyPathType::Bool => pb::BodyPathValueType::Bool,
                    };
                    pb::BodyPath {
                        path: b.path.clone(),
                        r#type: ty as i32,
                    }
                })
                .collect(),
        }
    }

    fn from_proto(p: pb::LogFooter, version: u16) -> Result<Self, LogSegError> {
        let tenant_hash = <[u8; 16]>::try_from(p.tenant_hash.as_slice())
            .map_err(|_| LogSegError::Corrupted("footer tenant_hash not 16 bytes".into()))?;
        let writer_id = <[u8; 16]>::try_from(p.writer_id.as_slice())
            .map_err(|_| LogSegError::Corrupted("footer writer_id not 16 bytes".into()))?;
        let mut sections = Vec::with_capacity(p.sections.len());
        for s in p.sections {
            let comp = u8::try_from(s.comp)
                .map_err(|_| LogSegError::Corrupted("footer section comp range".into()))?;
            sections.push(SectionDesc {
                kind: s.kind,
                offset: s.offset,
                len: s.len,
                crc32c: s.crc32c,
                comp,
                uncomp_len: s.uncompressed_len,
                prefix_len: s.prefix_len,
            });
        }
        let sort_descriptor = p
            .sort_descriptor
            .map(|d| SortDescriptor::from_proto(d, p.clustering_generation))
            .transpose()?;
        Ok(LogFooter {
            version,
            tenant_hash,
            shard: p.shard,
            writer_id,
            writer_epoch: p.writer_epoch,
            writer_seq: p.writer_seq,
            min_ts_ns: p.min_ts_ns,
            max_ts_ns: p.max_ts_ns,
            min_observed_ts_ns: p.min_observed_ts_ns,
            max_observed_ts_ns: p.max_observed_ts_ns,
            record_count: p.record_count,
            block_count: p.block_count,
            stream_count: p.stream_count,
            sections,
            level: p.level,
            input_set_hash: p.input_set_hash,
            part_index: p.part_index,
            sort_descriptor,
            clustering_generation: p.clustering_generation,
            body_paths: body_paths_from_proto(p.body_paths, version)?,
            unknown_section_kinds: Vec::new(),
        })
    }
}

/// `footer_crc32c`: covers the footer protobuf bytes (including the v2
/// compaction-identity fields `level`/`input_set_hash`/`part_index`, which live
/// inside the same encoded `LogFooter` message and so need no separate
/// checksum), then `footer_len`
/// (u32 LE), `version` (u16 LE), `signal`, `reserved`, `magic` — every trailer
/// byte except the crc field itself (ADR-0010 §4).
pub(crate) fn footer_crc(
    footer_bytes: &[u8],
    footer_len: u32,
    version: u16,
    signal: u8,
    reserved: u8,
) -> u32 {
    let mut crc = crc32c::crc32c(footer_bytes);
    crc = crc32c::crc32c_append(crc, &footer_len.to_le_bytes());
    crc = crc32c::crc32c_append(crc, &version.to_le_bytes());
    crc = crc32c::crc32c_append(crc, &[signal, reserved]);
    crc32c::crc32c_append(crc, &MAGIC)
}

/// Appends the footer protobuf bytes and the 16-byte trailer, of the version
/// `footer` names, to `out`.
pub fn write_footer_and_trailer(out: &mut Vec<u8>, footer: &LogFooter) {
    write_footer_and_trailer_versioned(out, footer, footer.version);
}

/// [`write_footer_and_trailer`] with a trailer version other than the footer's.
///
/// It takes a bare `u16` so a test can stamp a version the reader does not accept, and assert the typed rejection, without
/// a second copy of the trailer arithmetic: a hand-rolled trailer whose
/// `footer_crc32c` did not cover the substituted version byte would be refused
/// as corruption and prove nothing about the version gate.
pub fn write_footer_and_trailer_versioned(out: &mut Vec<u8>, footer: &LogFooter, version: u16) {
    let footer_bytes = footer.to_proto().encode_to_vec();
    let footer_len = footer_bytes.len() as u32;
    let crc = footer_crc(&footer_bytes, footer_len, version, SIGNAL_LOGS, RESERVED);
    out.extend_from_slice(&footer_bytes);
    out.extend_from_slice(&footer_len.to_le_bytes());
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&version.to_le_bytes());
    out.push(SIGNAL_LOGS);
    out.push(RESERVED);
    out.extend_from_slice(&MAGIC);
}

/// Rewrites the trailer version of a whole `.rlog` object in place and
/// recomputes `footer_crc32c` over it, so the object differs from a valid one
/// only in its version and a reader rejects it with
/// [`LogSegError::UnsupportedVersion`], never as corruption.
///
/// For a test that needs an object of another version written through the
/// normal writer path. Fails `Corrupted` when `bytes` is too short to hold
/// the trailer and the footer it names.
#[cfg(feature = "test-support")]
pub fn rewrite_trailer_version(bytes: &mut [u8], version: u16) -> Result<(), LogSegError> {
    let footer_end = bytes
        .len()
        .checked_sub(TRAILER_LEN)
        .ok_or_else(|| LogSegError::Corrupted("object smaller than trailer".into()))?;
    let trailer = &bytes[footer_end..];
    let footer_len = u32::from_le_bytes([trailer[0], trailer[1], trailer[2], trailer[3]]);
    let signal = trailer[10];
    let reserved = trailer[11];
    let footer_start = footer_end
        .checked_sub(footer_len as usize)
        .ok_or_else(|| LogSegError::Corrupted("footer_len past object".into()))?;
    let crc = footer_crc(
        &bytes[footer_start..footer_end],
        footer_len,
        version,
        signal,
        reserved,
    );
    bytes[footer_end + 4..footer_end + 8].copy_from_slice(&crc.to_le_bytes());
    bytes[footer_end + 8..footer_end + 10].copy_from_slice(&version.to_le_bytes());
    Ok(())
}

/// Outcome of opening a `.rlog` object from a suffix probe (the ranged reader
/// protocol): either the footer parsed, or the suffix did not reach the whole
/// footer and the caller must fetch the named absolute byte range (itself a
/// true suffix of the object) and call [`open_from_suffix`] again with it.
#[derive(Clone, Debug, PartialEq)]
// `LogFooter` (the `Ready` variant) outgrew `NeedRange` once H6 added
// `unknown_section_kinds`; boxing it would change the public return type of
// `open_from_suffix` for callers in other crates, which is out of scope here.
#[allow(clippy::large_enum_variant)]
pub enum SuffixOutcome {
    /// The footer was fully covered and validated.
    Ready(LogFooter),
    /// The suffix covered the trailer but not the whole footer. Fetch
    /// `[offset, offset + len)` (footer + trailer) and retry.
    NeedRange { offset: u64, len: u64 },
}

/// Opens a whole RLOG object: verifies the trailer, the footer crc, decodes the
/// footer, and validates the section table. Every violation is `Corrupted`.
/// The whole object always covers the footer, so this never asks for a range.
pub fn open(bytes: &[u8]) -> Result<LogFooter, LogSegError> {
    match open_from_suffix(bytes, bytes.len() as u64)? {
        SuffixOutcome::Ready(footer) => Ok(footer),
        // Unreachable: a whole object covers its own footer.
        SuffixOutcome::NeedRange { .. } => Err(LogSegError::Corrupted(
            "footer not covered by whole object".into(),
        )),
    }
}

/// [`open`] over a [`ByteSource`]: reads the trailer, then the footer and
/// trailer range it names, through [`open_from_suffix`]. On a whole buffer this
/// runs the same checks in the same order as [`open`] and returns the same
/// footer or error; on a [`crate::SparseObject`] it needs only those two
/// ranges placed.
pub fn open_source<S: ByteSource + ?Sized>(src: &S) -> Result<LogFooter, LogSegError> {
    let total = src.object_len();
    let trailer_len = TRAILER_LEN as u64;
    if total < trailer_len {
        return Err(LogSegError::Corrupted("object smaller than trailer".into()));
    }
    let trailer = src.read(total - trailer_len, trailer_len)?;
    let (offset, len) = match open_from_suffix(&trailer, total)? {
        SuffixOutcome::Ready(footer) => return Ok(footer),
        SuffixOutcome::NeedRange { offset, len } => (offset, len),
    };
    match open_from_suffix(&src.read(offset, len)?, total)? {
        SuffixOutcome::Ready(footer) => Ok(footer),
        SuffixOutcome::NeedRange { .. } => Err(LogSegError::Corrupted(
            "footer not covered by whole object".into(),
        )),
    }
}

/// The trailer's format version, without decoding the footer.
///
/// The version is what selects the BLOCKS layout (ADR-0699 decision 3), so a
/// reader needs it alongside the section table, which does not carry it. This
/// only reads the two trailer bytes; every other trailer and footer check is
/// [`open`]'s, and a caller is expected to have called it.
pub fn trailer_version(bytes: &[u8]) -> Result<u16, LogSegError> {
    let trailer = bytes
        .len()
        .checked_sub(TRAILER_LEN)
        .and_then(|at| bytes.get(at..))
        .ok_or_else(|| LogSegError::Corrupted("object smaller than trailer".into()))?;
    Ok(u16::from_le_bytes([trailer[8], trailer[9]]))
}

/// Opens a `.rlog` object from a suffix of its bytes (docs/log-segment-format.md
/// "Reader protocol"). `suffix` is the last `suffix.len()` bytes of an object of
/// `total_size` bytes. When the suffix covers the footer and trailer, this
/// validates the trailer, the footer crc, and the section table, then returns
/// the footer; when it covers the trailer but not the whole footer, it returns
/// [`SuffixOutcome::NeedRange`] naming the absolute footer+trailer range to
/// fetch and retry. This is the RLOG analogue of `ravel_segment::open_from_suffix`
/// and lets a caller read the footer and section directory with one or two
/// ranged GETs instead of the whole object. Every violation is `Corrupted`.
pub fn open_from_suffix(suffix: &[u8], total_size: u64) -> Result<SuffixOutcome, LogSegError> {
    let total = usize::try_from(total_size)
        .map_err(|_| LogSegError::Corrupted("total_size range".into()))?;
    if total < TRAILER_LEN {
        return Err(LogSegError::Corrupted("object smaller than trailer".into()));
    }
    if suffix.len() < TRAILER_LEN || suffix.len() > total {
        return Err(LogSegError::Corrupted(
            "suffix does not cover the trailer".into(),
        ));
    }
    let trailer = &suffix[suffix.len() - TRAILER_LEN..];
    let footer_len = u32::from_le_bytes([trailer[0], trailer[1], trailer[2], trailer[3]]);
    let footer_crc32c = u32::from_le_bytes([trailer[4], trailer[5], trailer[6], trailer[7]]);
    let version = u16::from_le_bytes([trailer[8], trailer[9]]);
    let signal = trailer[10];
    let reserved = trailer[11];
    let magic = &trailer[12..16];

    if magic != MAGIC {
        return Err(LogSegError::Corrupted("bad magic".into()));
    }
    if !SUPPORTED_VERSIONS.contains(version) {
        return Err(LogSegError::UnsupportedVersion(version));
    }
    if signal != SIGNAL_LOGS {
        return Err(LogSegError::Corrupted(format!(
            "unsupported signal {signal}"
        )));
    }
    if reserved != RESERVED {
        return Err(LogSegError::Corrupted("reserved byte nonzero".into()));
    }
    if footer_len == 0 {
        return Err(LogSegError::Corrupted("footer_len is zero".into()));
    }
    // Absolute footer region [footer_start, total - TRAILER_LEN).
    let footer_start = total
        .checked_sub(TRAILER_LEN)
        .and_then(|v| v.checked_sub(footer_len as usize))
        .ok_or_else(|| LogSegError::Corrupted("footer_len past object".into()))?;

    // The suffix covers [suffix_start, total). If the footer starts before it,
    // ask the caller for the footer+trailer range and retry.
    let suffix_start = total - suffix.len();
    if footer_start < suffix_start {
        return Ok(SuffixOutcome::NeedRange {
            offset: footer_start as u64,
            len: (total - footer_start) as u64,
        });
    }
    let rel_start = footer_start - suffix_start;
    let rel_end = suffix.len() - TRAILER_LEN;
    let footer_bytes = &suffix[rel_start..rel_end];

    let expected = footer_crc(footer_bytes, footer_len, version, signal, reserved);
    if expected != footer_crc32c {
        return Err(LogSegError::Corrupted("footer crc mismatch".into()));
    }

    let proto = pb::LogFooter::decode(footer_bytes)
        .map_err(|e| LogSegError::Corrupted(format!("footer decode: {e}")))?;
    let footer = LogFooter::from_proto(proto, version)?;

    let unknown_section_kinds =
        validate_sections(&footer, footer_start as u64, DEFAULT_MAX_SECTION_UNCOMP)?;
    let footer = LogFooter {
        unknown_section_kinds,
        ..footer
    };
    Ok(SuffixOutcome::Ready(footer))
}

/// Every section kind this build recognizes, mandatory or not (ADR-4233
/// decision 4, hazard H6): the five v1 kinds, PAGE_DIR (ADR-0699, mandatory
/// since trailer version 4 but not independently counted below), KEY_IDX and
/// POSTINGS (both optional). A kind outside this set is reported through
/// [`validate_sections`]'s return value rather than silently skipped.
fn is_known_kind(k: u32) -> bool {
    matches!(
        k,
        kind::STREAM_DIR
            | kind::FIELD_DIR
            | kind::BLOCKS
            | kind::SKIP_IDX
            | kind::BLOOM
            | kind::PAGE_DIR
            | kind::KEY_IDX
            | kind::POSTINGS
    )
}

/// Validates the section table: at most one of each known kind, all five v1
/// kinds present, every range inside the section area with overflow-checked
/// arithmetic, every `uncomp_len` within the cap, and at most one KEY_IDX
/// entry, stored raw with a `prefix_len` that is non-zero, not past the
/// section, and at most `KEY_IDX_PREFIX_MAX`. Returns the sorted,
/// deduplicated list of section kind ids present that [`is_known_kind`] does
/// not recognize (ADR-4233 decision 4, hazard H6); empty for an object this
/// build wrote.
pub fn validate_sections(
    footer: &LogFooter,
    section_area_end: u64,
    max_uncomp: u64,
) -> Result<Vec<u32>, LogSegError> {
    let known = [
        kind::STREAM_DIR,
        kind::FIELD_DIR,
        kind::BLOCKS,
        kind::SKIP_IDX,
        kind::BLOOM,
    ];
    for k in known {
        let n = footer.sections.iter().filter(|s| s.kind == k).count();
        if n == 0 {
            return Err(LogSegError::Corrupted(format!("missing section kind {k}")));
        }
        if n > 1 {
            return Err(LogSegError::Corrupted(format!(
                "duplicate section kind {k}"
            )));
        }
    }
    let mut unknown_kinds = Vec::new();
    for s in &footer.sections {
        // Unknown kinds are skipped but their ranges are still bounds-checked so
        // a hostile descriptor cannot point outside the object.
        let end = s
            .offset
            .checked_add(s.len)
            .ok_or_else(|| LogSegError::Corrupted("section range overflow".into()))?;
        if end > section_area_end {
            return Err(LogSegError::Corrupted("section range out of bounds".into()));
        }
        if s.uncomp_len > max_uncomp {
            return Err(LogSegError::Corrupted("section uncomp_len over cap".into()));
        }
        if s.comp != COMP_NONE && s.comp != COMP_ZSTD {
            return Err(LogSegError::Corrupted(format!(
                "unknown comp tag {}",
                s.comp
            )));
        }
        if s.kind == kind::KEY_IDX {
            // The probe ranges into the stored bytes, so they must be the
            // section itself.
            if s.comp != COMP_NONE || s.uncomp_len != s.len {
                return Err(LogSegError::Corrupted(
                    "KEY_IDX section must be stored raw".into(),
                ));
            }
            key_idx_prefix_range(s.prefix_len, s.len)?;
        }
        if !is_known_kind(s.kind) && !unknown_kinds.contains(&s.kind) {
            unknown_kinds.push(s.kind);
        }
    }
    unknown_kinds.sort_unstable();
    if footer
        .sections
        .iter()
        .filter(|s| s.kind == kind::KEY_IDX)
        .count()
        > 1
    {
        return Err(LogSegError::Corrupted(
            "duplicate section kind KEY_IDX".into(),
        ));
    }
    // POSTINGS (ADR-0049) is optional: 0 or 1 occurrences, never mandatory.
    // Absent is always legal (docs/adrs/0049-rlog-postings.md decision 5).
    let postings_count = footer
        .sections
        .iter()
        .filter(|s| s.kind == kind::POSTINGS)
        .count();
    if postings_count > 1 {
        return Err(LogSegError::Corrupted(
            "duplicate section kind POSTINGS".into(),
        ));
    }
    Ok(unknown_kinds)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn sample_footer(sections: Vec<SectionDesc>) -> LogFooter {
        LogFooter {
            version: VERSION,
            tenant_hash: [1u8; 16],
            shard: 7,
            writer_id: [2u8; 16],
            writer_epoch: 3,
            writer_seq: 4,
            min_ts_ns: -5,
            max_ts_ns: 900,
            min_observed_ts_ns: 0,
            max_observed_ts_ns: 1000,
            record_count: 42,
            block_count: 2,
            stream_count: 3,
            sections,
            level: 0,
            input_set_hash: Vec::new(),
            part_index: 0,
            sort_descriptor: None,
            clustering_generation: 0,
            body_paths: Vec::new(),
            unknown_section_kinds: Vec::new(),
        }
    }

    /// Builds a minimal valid object: a body area of `body_len` zero bytes
    /// carrying the five mandatory sections, then footer+trailer.
    fn build_object(body_len: usize) -> Vec<u8> {
        let sections = vec![
            SectionDesc {
                kind: kind::STREAM_DIR,
                offset: 0,
                len: 1,
                crc32c: 0,
                comp: COMP_ZSTD,
                uncomp_len: 1,
                prefix_len: 0,
            },
            SectionDesc {
                kind: kind::FIELD_DIR,
                offset: 1,
                len: 1,
                crc32c: 0,
                comp: COMP_ZSTD,
                uncomp_len: 1,
                prefix_len: 0,
            },
            SectionDesc {
                kind: kind::BLOCKS,
                offset: 2,
                len: 1,
                crc32c: 0,
                comp: COMP_NONE,
                uncomp_len: 1,
                prefix_len: 0,
            },
            SectionDesc {
                kind: kind::SKIP_IDX,
                offset: 3,
                len: 1,
                crc32c: 0,
                comp: COMP_ZSTD,
                uncomp_len: 1,
                prefix_len: 0,
            },
            SectionDesc {
                kind: kind::BLOOM,
                offset: 4,
                len: 1,
                crc32c: 0,
                comp: COMP_NONE,
                uncomp_len: 1,
                prefix_len: 0,
            },
        ];
        let mut obj = vec![0u8; body_len];
        write_footer_and_trailer(&mut obj, &sample_footer(sections));
        obj
    }

    #[test]
    fn roundtrip_open() {
        let obj = build_object(5);
        let got = open(&obj).expect("open");
        assert_eq!(got.shard, 7);
        assert_eq!(got.record_count, 42);
        assert_eq!(got.section(kind::BLOCKS).map(|s| s.offset), Some(2));
    }

    /// A footer carrying non-default compaction identity round-trips exactly
    /// through encode then decode (the fields ADR-0032 added in v2, carried
    /// unchanged by v3). The three fields live inside the same protobuf
    /// `LogFooter` the `footer_crc32c` already covers.
    #[test]
    fn footer_round_trips_level_input_set_hash_part_index() {
        let mut footer = sample_footer(sample_sections());
        footer.level = 1;
        footer.input_set_hash = vec![0xde, 0xad, 0xbe, 0xef, 0x00, 0xff];
        footer.part_index = 7;

        let mut obj = vec![0u8; 5];
        write_footer_and_trailer(&mut obj, &footer);
        let got = open(&obj).expect("open");

        assert_eq!(got.level, 1);
        assert_eq!(got.input_set_hash, vec![0xde, 0xad, 0xbe, 0xef, 0x00, 0xff]);
        assert_eq!(got.part_index, 7);
        assert_eq!(got, footer);
    }

    /// Hand-build a structurally valid trailer whose version is one higher than
    /// the supported constant and assert the reader rejects it with the typed
    /// `UnsupportedVersion(N)` variant, not `Corrupted` (ADR-0066 decision 2:
    /// fail-closed-on-newer, typed). Only the trailer `version` field differs
    /// from a valid object; the crc is recomputed for that version so the
    /// rejection is the version check, not an incidental crc mismatch.
    #[test]
    fn rejects_newer_trailer_as_unsupported_version() {
        let newer = SUPPORTED_VERSIONS.newest() + 1;
        let footer = sample_footer(sample_sections());
        let footer_bytes = footer.to_proto().encode_to_vec();
        let footer_len = footer_bytes.len() as u32;
        let crc = footer_crc(&footer_bytes, footer_len, newer, SIGNAL_LOGS, RESERVED);

        let mut obj = vec![0u8; 5];
        obj.extend_from_slice(&footer_bytes);
        obj.extend_from_slice(&footer_len.to_le_bytes());
        obj.extend_from_slice(&crc.to_le_bytes());
        obj.extend_from_slice(&newer.to_le_bytes());
        obj.push(SIGNAL_LOGS);
        obj.push(RESERVED);
        obj.extend_from_slice(&MAGIC);

        match open(&obj) {
            Err(LogSegError::UnsupportedVersion(v)) => assert_eq!(v, newer),
            other => panic!("expected UnsupportedVersion, got {other:?}"),
        }
    }

    /// The immediately preceding version (v2) is rejected too, and with the
    /// typed variant: ADR-0095 deletes v2 read support in the same change that
    /// introduces v3, so there is no dual-reader window. A stored v2 object is
    /// unreadable by this build by design, and it must say so as
    /// `UnsupportedVersion(2)` rather than looking like corruption.
    #[test]
    fn rejects_v2_trailer_as_unsupported_version() {
        const V2: u16 = 2;
        let footer = sample_footer(sample_sections());
        let footer_bytes = footer.to_proto().encode_to_vec();
        let footer_len = footer_bytes.len() as u32;
        let crc = footer_crc(&footer_bytes, footer_len, V2, SIGNAL_LOGS, RESERVED);

        let mut obj = vec![0u8; 5];
        obj.extend_from_slice(&footer_bytes);
        obj.extend_from_slice(&footer_len.to_le_bytes());
        obj.extend_from_slice(&crc.to_le_bytes());
        obj.extend_from_slice(&V2.to_le_bytes());
        obj.push(SIGNAL_LOGS);
        obj.push(RESERVED);
        obj.extend_from_slice(&MAGIC);

        assert!(matches!(
            open(&obj),
            Err(LogSegError::UnsupportedVersion(2))
        ));
    }

    /// The version/corruption split is real: an older version (v1) is also the
    /// typed `UnsupportedVersion` variant, never `Corrupted`.
    #[test]
    fn rejects_v1_trailer_as_unsupported_version() {
        const V1: u16 = 1;
        let footer = sample_footer(sample_sections());
        let footer_bytes = footer.to_proto().encode_to_vec();
        let footer_len = footer_bytes.len() as u32;
        let crc = footer_crc(&footer_bytes, footer_len, V1, SIGNAL_LOGS, RESERVED);

        let mut obj = vec![0u8; 5];
        obj.extend_from_slice(&footer_bytes);
        obj.extend_from_slice(&footer_len.to_le_bytes());
        obj.extend_from_slice(&crc.to_le_bytes());
        obj.extend_from_slice(&V1.to_le_bytes());
        obj.push(SIGNAL_LOGS);
        obj.push(RESERVED);
        obj.extend_from_slice(&MAGIC);

        assert!(matches!(
            open(&obj),
            Err(LogSegError::UnsupportedVersion(1))
        ));
    }

    /// The window is versions 5 and 6, both readable and both writable, and a
    /// writer emits 5 unless told otherwise. The numbers are spelled out so a
    /// bump that forgets to revisit this window fails here.
    #[cfg(not(feature = "format-drill"))]
    #[test]
    fn the_window_is_versions_5_and_6() {
        assert_eq!((VERSION, VERSION_6), (5, 6));
        assert_eq!(SUPPORTED_VERSIONS.oldest(), 5);
        assert_eq!(SUPPORTED_VERSIONS.newest(), 6);
        for v in [5, 6] {
            assert!(SUPPORTED_VERSIONS.contains(v));
            assert_eq!(WriteVersion::new(v).expect("writable").number(), v);
        }
        assert!(!SUPPORTED_VERSIONS.contains(7));
        assert_eq!(WriteVersion::CURRENT.number(), 5);
    }

    /// The retired versions are outside the window: ADR-2135 deleted the
    /// version-4 reader and ADR-0892 the version-3 one. `format-drill` widens
    /// the window at the top only.
    #[test]
    fn the_previous_version_is_excluded_from_the_window() {
        assert_eq!(SUPPORTED_VERSIONS.oldest(), VERSION);
        assert_eq!(VERSION, 5);
        assert!(!SUPPORTED_VERSIONS.contains(4));
        assert!(!SUPPORTED_VERSIONS.contains(3));
    }

    /// The exclusion is the reader's behaviour, not just the constant's: a
    /// structurally valid object whose trailer says 3, with the crc recomputed
    /// over that version so nothing else can be what fails, is rejected with
    /// the typed `UnsupportedVersion(3)`.
    #[test]
    fn rejects_v3_trailer_as_unsupported_version() {
        const V3: u16 = 3;
        let footer = sample_footer(sample_sections());
        let footer_bytes = footer.to_proto().encode_to_vec();
        let footer_len = footer_bytes.len() as u32;
        let crc = footer_crc(&footer_bytes, footer_len, V3, SIGNAL_LOGS, RESERVED);

        let mut obj = vec![0u8; 5];
        obj.extend_from_slice(&footer_bytes);
        obj.extend_from_slice(&footer_len.to_le_bytes());
        obj.extend_from_slice(&crc.to_le_bytes());
        obj.extend_from_slice(&V3.to_le_bytes());
        obj.push(SIGNAL_LOGS);
        obj.push(RESERVED);
        obj.extend_from_slice(&MAGIC);

        assert!(matches!(
            open(&obj),
            Err(LogSegError::UnsupportedVersion(3))
        ));
    }

    /// `rewrite_trailer_version` changes only the version: the rewritten
    /// object is refused as `UnsupportedVersion`, not as a crc mismatch, and
    /// rewriting it back to [`VERSION`] reopens to the original footer.
    #[cfg(feature = "test-support")]
    #[test]
    fn rewrite_trailer_version_yields_unsupported_version_not_corruption() {
        let footer = sample_footer(sample_sections());
        let mut obj = vec![0u8; 5];
        write_footer_and_trailer(&mut obj, &footer);
        let original = obj.clone();

        rewrite_trailer_version(&mut obj, 3).expect("rewrite");
        assert!(matches!(
            open(&obj),
            Err(LogSegError::UnsupportedVersion(3))
        ));

        rewrite_trailer_version(&mut obj, VERSION).expect("rewrite back");
        assert_eq!(obj, original);
        assert_eq!(open(&obj).expect("reopen"), footer);
        assert!(matches!(
            rewrite_trailer_version(&mut [0u8; 4], 3),
            Err(LogSegError::Corrupted(_))
        ));
    }

    /// The N/N-1 window shape, proven on a synthetic version number (no RLOG
    /// version below v2 has a byte fixture). The window is exactly two versions
    /// wide with a hard floor at N-1: it accepts N and N-1, rejects N-2 and
    /// older, and must never silently widen past N-1.
    #[test]
    fn n_and_prev_window_is_exactly_two_wide_with_a_floor() {
        const N: u16 = 100;
        let window = SupportedVersions::n_and_prev(N);
        assert_eq!(window.newest(), N);
        assert_eq!(window.oldest(), N - 1);
        assert!(window.contains(N));
        assert!(window.contains(N - 1));
        assert!(!window.contains(N - 2), "N-2 is below the floor, rejected");
        assert!(!window.contains(N + 1));
    }

    /// An L0 object built through the normal writer path stamps the compaction
    /// identity at its L0 defaults (ADR-0032): level=0, empty input_set_hash,
    /// part_index=0.
    #[test]
    fn l0_object_stamps_level_zero_sentinels() {
        use ravel_types::logstream::{AttrValue, LogStreamId};

        use crate::record::{LogRecord, stream_attrs_bytes};
        use crate::writer::{ObjectIdentity, RlogConfig, RlogWriter};

        let stream_id = LogStreamId([3u8; 16]);
        let stream_attrs = stream_attrs_bytes(
            &[("service.name".into(), AttrValue::Str("svc".into()))],
            "scope",
            "1.0",
            &[],
        );
        let record = LogRecord {
            stream_id,
            stream_attrs,
            ts_ns: 10,
            observed_ts_ns: 11,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: "hello world".into(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: Vec::new(),
        };

        let identity = ObjectIdentity {
            tenant_hash: [1u8; 16],
            shard: 0,
            writer_id: [2u8; 16],
            writer_epoch: 1,
            writer_seq: 1,
        };
        let mut w = RlogWriter::new(RlogConfig::default(), identity);
        w.push(record).expect("push");
        let object = w.finish().expect("finish");

        let footer = open(&object).expect("open");
        assert_eq!(footer.level, 0);
        assert!(footer.input_set_hash.is_empty());
        assert_eq!(footer.part_index, 0);
    }

    #[test]
    fn rejects_each_corruption() {
        let obj = build_object(5);
        // Too small.
        assert!(matches!(open(&obj[..8]), Err(LogSegError::Corrupted(_))));

        // Bad magic.
        let mut bad = obj.clone();
        let n = bad.len();
        bad[n - 1] ^= 0xff;
        assert!(matches!(open(&bad), Err(LogSegError::Corrupted(_))));

        // Wrong signal.
        let mut bad = obj.clone();
        bad[n - 6] = 1;
        assert!(matches!(open(&bad), Err(LogSegError::Corrupted(_))));

        // Reserved nonzero.
        let mut bad = obj.clone();
        bad[n - 5] = 9;
        assert!(matches!(open(&bad), Err(LogSegError::Corrupted(_))));

        // footer crc mismatch (flip a footer proto byte, which the crc covers;
        // the 5-byte body area precedes the footer).
        let mut bad = obj.clone();
        bad[n - TRAILER_LEN - 1] ^= 0xff;
        assert!(matches!(open(&bad), Err(LogSegError::Corrupted(_))));

        // footer_len overflow (huge).
        let mut bad = obj.clone();
        bad[n - 16..n - 12].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(matches!(open(&bad), Err(LogSegError::Corrupted(_))));
    }

    #[test]
    fn rejects_missing_and_out_of_range_sections() {
        // Missing BLOOM.
        let sections = vec![
            SectionDesc {
                kind: kind::STREAM_DIR,
                offset: 0,
                len: 1,
                crc32c: 0,
                comp: COMP_ZSTD,
                uncomp_len: 1,
                prefix_len: 0,
            },
            SectionDesc {
                kind: kind::FIELD_DIR,
                offset: 1,
                len: 1,
                crc32c: 0,
                comp: COMP_ZSTD,
                uncomp_len: 1,
                prefix_len: 0,
            },
            SectionDesc {
                kind: kind::BLOCKS,
                offset: 2,
                len: 1,
                crc32c: 0,
                comp: COMP_NONE,
                uncomp_len: 1,
                prefix_len: 0,
            },
            SectionDesc {
                kind: kind::SKIP_IDX,
                offset: 3,
                len: 1,
                crc32c: 0,
                comp: COMP_ZSTD,
                uncomp_len: 1,
                prefix_len: 0,
            },
        ];
        let mut obj = vec![0u8; 5];
        write_footer_and_trailer(&mut obj, &sample_footer(sections));
        assert!(matches!(open(&obj), Err(LogSegError::Corrupted(_))));

        // A section pointing past the section area.
        let mut sections = sample_sections();
        sections[2].len = 10_000;
        let mut obj = vec![0u8; 5];
        write_footer_and_trailer(&mut obj, &sample_footer(sections));
        assert!(matches!(open(&obj), Err(LogSegError::Corrupted(_))));
    }

    /// Opens a footer carrying the five mandatory sections plus one KEY_IDX
    /// entry at offset 5 that `edit` may alter, over a body of `body_len` bytes.
    fn open_with_key_idx(
        body_len: usize,
        edit: &dyn Fn(&mut SectionDesc),
    ) -> Result<LogFooter, LogSegError> {
        let mut key_idx = SectionDesc {
            kind: kind::KEY_IDX,
            offset: 5,
            len: 1,
            crc32c: 0,
            comp: COMP_NONE,
            uncomp_len: 1,
            prefix_len: 1,
        };
        edit(&mut key_idx);
        let mut sections = sample_sections();
        sections.push(key_idx);
        let mut obj = vec![0u8; body_len];
        write_footer_and_trailer(&mut obj, &sample_footer(sections));
        open(&obj)
    }

    fn assert_corrupted_naming(result: Result<LogFooter, LogSegError>, needle: &str) {
        match result {
            Err(LogSegError::Corrupted(message)) => {
                assert!(message.contains(needle), "{message:?} lacks {needle:?}");
            }
            other => panic!("expected Corrupted naming {needle:?}, got {other:?}"),
        }
    }

    /// An object with no KEY_IDX entry opens (the section is optional); one
    /// with a well-formed entry opens and keeps its `prefix_len`; a zero,
    /// past-the-section, or over-the-cap `prefix_len`, a compressed or
    /// length-mismatched entry, and a second KEY_IDX entry are each
    /// `Corrupted` at open.
    #[test]
    fn key_idx_footer_entry_is_validated_at_open() {
        use ravel_codec::key_idx::KEY_IDX_PREFIX_MAX;

        let without = open(&build_object(5)).expect("KEY_IDX is optional");
        assert!(without.section(kind::KEY_IDX).is_none());

        let with = open_with_key_idx(6, &|_| {}).expect("well-formed entry");
        assert_eq!(with.section(kind::KEY_IDX).map(|s| s.prefix_len), Some(1));

        assert_corrupted_naming(
            open_with_key_idx(6, &|s| s.prefix_len = 0),
            "prefix_len is zero",
        );
        assert_corrupted_naming(
            open_with_key_idx(6, &|s| s.prefix_len = 2),
            "past the section length",
        );
        assert_corrupted_naming(
            open_with_key_idx(6, &|s| s.prefix_len = KEY_IDX_PREFIX_MAX + 1),
            "over KEY_IDX_PREFIX_MAX",
        );
        assert_corrupted_naming(open_with_key_idx(6, &|s| s.comp = COMP_ZSTD), "stored raw");
        assert_corrupted_naming(open_with_key_idx(6, &|s| s.uncomp_len = 2), "stored raw");

        // Exactly at the cap is accepted when the section is that long.
        let cap = KEY_IDX_PREFIX_MAX as usize;
        let at_cap = open_with_key_idx(5 + cap, &|s| {
            s.len = u64::from(KEY_IDX_PREFIX_MAX);
            s.uncomp_len = s.len;
            s.prefix_len = KEY_IDX_PREFIX_MAX;
        })
        .expect("prefix_len at the cap");
        assert_eq!(
            at_cap.section(kind::KEY_IDX).map(|s| s.prefix_len),
            Some(KEY_IDX_PREFIX_MAX)
        );

        let mut sections = sample_sections();
        for offset in [5, 6] {
            sections.push(SectionDesc {
                kind: kind::KEY_IDX,
                offset,
                len: 1,
                crc32c: 0,
                comp: COMP_NONE,
                uncomp_len: 1,
                prefix_len: 1,
            });
        }
        let mut obj = vec![0u8; 7];
        write_footer_and_trailer(&mut obj, &sample_footer(sections));
        assert_corrupted_naming(open(&obj), "duplicate section kind KEY_IDX");
    }

    fn sample_sections() -> Vec<SectionDesc> {
        vec![
            SectionDesc {
                kind: kind::STREAM_DIR,
                offset: 0,
                len: 1,
                crc32c: 0,
                comp: COMP_ZSTD,
                uncomp_len: 1,
                prefix_len: 0,
            },
            SectionDesc {
                kind: kind::FIELD_DIR,
                offset: 1,
                len: 1,
                crc32c: 0,
                comp: COMP_ZSTD,
                uncomp_len: 1,
                prefix_len: 0,
            },
            SectionDesc {
                kind: kind::BLOCKS,
                offset: 2,
                len: 1,
                crc32c: 0,
                comp: COMP_NONE,
                uncomp_len: 1,
                prefix_len: 0,
            },
            SectionDesc {
                kind: kind::SKIP_IDX,
                offset: 3,
                len: 1,
                crc32c: 0,
                comp: COMP_ZSTD,
                uncomp_len: 1,
                prefix_len: 0,
            },
            SectionDesc {
                kind: kind::BLOOM,
                offset: 4,
                len: 1,
                crc32c: 0,
                comp: COMP_NONE,
                uncomp_len: 1,
                prefix_len: 0,
            },
        ]
    }

    /// A footer proto whose `input_set_hash` (field 15) length prefix claims
    /// more bytes than follow is a typed `Corrupted` error at decode, never a
    /// panic and never a silently truncated hash. The crc is computed over the
    /// crafted bytes so the reader reaches the prost decode step rather than
    /// failing the crc check first.
    #[test]
    fn truncated_input_set_hash_is_corrupted_not_truncated() {
        let mut footer_bytes = sample_footer(sample_sections()).to_proto().encode_to_vec();
        // field 15, wire type 2 (LEN): tag, a claimed length of 10, then only 2
        // payload bytes so the field runs past the buffer end.
        footer_bytes.push((15 << 3) | 2);
        footer_bytes.push(10);
        footer_bytes.extend_from_slice(&[0xaa, 0xbb]);

        let footer_len = footer_bytes.len() as u32;
        let crc = footer_crc(&footer_bytes, footer_len, VERSION, SIGNAL_LOGS, RESERVED);
        let mut obj = vec![0u8; 5];
        obj.extend_from_slice(&footer_bytes);
        obj.extend_from_slice(&footer_len.to_le_bytes());
        obj.extend_from_slice(&crc.to_le_bytes());
        obj.extend_from_slice(&VERSION.to_le_bytes());
        obj.push(SIGNAL_LOGS);
        obj.push(RESERVED);
        obj.extend_from_slice(&MAGIC);

        assert!(matches!(open(&obj), Err(LogSegError::Corrupted(_))));
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 256, ..ProptestConfig::default() })]

        /// Arbitrary compaction-identity values survive a footer encode/decode
        /// round-trip exactly (ADR-0032's fields, carried unchanged by v3).
        #[test]
        fn footer_compaction_identity_fields_round_trip(
            level in any::<u32>(),
            part_index in any::<u32>(),
            hash in proptest::collection::vec(any::<u8>(), 0..40),
        ) {
            let mut footer = sample_footer(sample_sections());
            footer.level = level;
            footer.part_index = part_index;
            footer.input_set_hash = hash.clone();

            let mut obj = vec![0u8; 5];
            write_footer_and_trailer(&mut obj, &footer);
            let got = open(&obj).expect("open");

            prop_assert_eq!(got.level, level);
            prop_assert_eq!(got.part_index, part_index);
            prop_assert_eq!(got.input_set_hash, hash);
        }

        /// Corrupting any byte inside the footer proto region (which carries
        /// `input_set_hash`) is always caught as a typed `Corrupted` error via
        /// the footer crc, never a panic and never a silently altered footer.
        #[test]
        fn footer_corruption_is_typed_error(
            hash in proptest::collection::vec(any::<u8>(), 1..40),
            flip in any::<usize>(),
            xor in any::<u8>(),
        ) {
            let mut footer = sample_footer(sample_sections());
            footer.input_set_hash = hash;
            let mut obj = vec![0u8; 5];
            write_footer_and_trailer(&mut obj, &footer);

            // Footer proto bytes occupy [5, total - TRAILER_LEN).
            let start = 5usize;
            let end = obj.len() - TRAILER_LEN;
            let i = start + (flip % (end - start));
            obj[i] ^= xor | 1;

            prop_assert!(matches!(open(&obj), Err(LogSegError::Corrupted(_))));
        }
    }

    fn key(name: &str, ty: SortKeyType) -> SortKeyColumn {
        SortKeyColumn {
            name: name.into(),
            ty,
        }
    }

    fn descriptor(key_columns: Vec<SortKeyColumn>) -> pb::SortDescriptor {
        SortDescriptor {
            bucket_width: SortBucketWidth::OneHour,
            key_columns,
        }
        .to_proto()
    }

    /// A sort key names each column once and names it with a nonempty string.
    /// A repeat is refused whether or not its type differs, and an empty name
    /// is refused in any position; distinct names of one type still decode.
    #[test]
    fn sort_descriptor_refuses_duplicate_and_empty_key_names() {
        let ok = descriptor(vec![
            key("region", SortKeyType::Str),
            key("zone", SortKeyType::Str),
        ]);
        let decoded = SortDescriptor::from_proto(ok, 1).expect("distinct names decode");
        assert_eq!(decoded.key_columns.len(), 2);

        let refused = [
            (
                vec![
                    key("region", SortKeyType::Str),
                    key("region", SortKeyType::Str),
                ],
                "named twice",
            ),
            (
                vec![
                    key("region", SortKeyType::Str),
                    key("status", SortKeyType::I64),
                    key("region", SortKeyType::I64),
                ],
                "named twice",
            ),
            (vec![key("", SortKeyType::Str)], "name empty"),
            (
                vec![key("region", SortKeyType::Str), key("", SortKeyType::Bool)],
                "name empty",
            ),
        ];
        for (columns, needle) in refused {
            match SortDescriptor::from_proto(descriptor(columns.clone()), 1) {
                Err(LogSegError::Corrupted(m)) => assert!(m.contains(needle), "{m}"),
                other => panic!("{columns:?}: expected Corrupted({needle}), got {other:?}"),
            }
        }
    }

    /// The shapes `SortDescriptor::validate` refuses, each with the generation
    /// it is paired with and the exact message.
    fn refused_shapes() -> Vec<(Vec<SortKeyColumn>, u64, &'static str)> {
        let s = |n: &str| key(n, SortKeyType::Str);
        vec![
            (Vec::new(), 1, "0 key columns, not 1..=4"),
            (
                vec![s("a"), s("b"), s("c"), s("d"), s("e")],
                1,
                "5 key columns, not 1..=4",
            ),
            (
                vec![s("code")],
                0,
                "a descriptor needs a nonzero clustering generation",
            ),
            (vec![s("a"), s("")], 1, "key column name empty"),
            (
                vec![s("code"), key("code", SortKeyType::I64)],
                1,
                "key column \"code\" named twice",
            ),
        ]
    }

    /// One case per rule: an empty column list under a nonzero generation, more
    /// than the maximum, a descriptor under generation 0, an empty name and a
    /// repeated name. The width and column types are closed enums here, so an
    /// unspecified width has no domain value to pass; the footer decoder
    /// refuses it from the proto (`rejects_an_unspecified_bucket_width`).
    #[test]
    fn validate_refuses_each_rule_with_its_message() {
        for (columns, generation, want) in refused_shapes() {
            let d = SortDescriptor {
                bucket_width: SortBucketWidth::OneHour,
                key_columns: columns.clone(),
            };
            match d.validate(generation) {
                Err(LogSegError::InvalidSortDescriptor(m)) => assert_eq!(m, want, "{columns:?}"),
                other => panic!("{columns:?}/{generation}: expected {want:?}, got {other:?}"),
            }
        }
        let max = SortDescriptor {
            bucket_width: SortBucketWidth::OneDay,
            key_columns: ["a", "b", "c", "d"]
                .iter()
                .map(|n| key(n, SortKeyType::Bytes))
                .collect(),
        };
        max.validate(1)
            .expect("four distinct columns under generation 1");
        max.validate(u64::MAX).expect("any nonzero generation");
    }

    /// The footer decoder refuses every shape `validate` refuses, as
    /// `Corrupted` carrying validate's own message.
    #[test]
    fn footer_decode_refuses_the_shapes_validate_refuses() {
        for (columns, generation, want) in refused_shapes() {
            let mut f = sample_footer(Vec::new());
            f.sort_descriptor = Some(SortDescriptor {
                bucket_width: SortBucketWidth::SixHours,
                key_columns: columns.clone(),
            });
            f.clustering_generation = generation;
            match LogFooter::from_proto(f.to_proto(), VERSION) {
                Err(LogSegError::Corrupted(m)) => {
                    assert_eq!(m, format!("footer sort descriptor: {want}"), "{columns:?}")
                }
                other => panic!("{columns:?}/{generation}: expected Corrupted, got {other:?}"),
            }
        }
    }

    #[test]
    fn rejects_an_unspecified_bucket_width() {
        let mut p = descriptor(vec![key("code", SortKeyType::Str)]);
        p.bucket_width = pb::SortBucketWidth::Unspecified as i32;
        assert!(matches!(
            SortDescriptor::from_proto(p, 1),
            Err(LogSegError::Corrupted(m)) if m == "footer sort descriptor bucket width 0 unknown"
        ));
    }

    /// A section kind id no `kind` constant names: real objects this build
    /// writes never carry it.
    const UNKNOWN_KIND: u32 = 0xFEED_0001;

    /// H6 (ADR-4233 decision 4): a section kind this build does not
    /// recognize is skipped, not rejected, and its kind id is reported on
    /// the opened footer rather than silently dropped.
    #[test]
    fn unknown_section_kind_is_reported() {
        let before = open(&{
            let mut obj = vec![0u8; 5];
            write_footer_and_trailer(&mut obj, &sample_footer(sample_sections()));
            obj
        })
        .expect("open before splice");
        assert_eq!(
            before.unknown_section_kinds,
            Vec::<u32>::new(),
            "an object this build wrote reports no unknown kinds"
        );

        let mut sections = sample_sections();
        sections.push(SectionDesc {
            kind: UNKNOWN_KIND,
            offset: 5,
            len: 3,
            crc32c: 0,
            comp: COMP_NONE,
            uncomp_len: 3,
            prefix_len: 0,
        });
        let mut obj = vec![0u8; 5];
        obj.extend_from_slice(b"fut");
        write_footer_and_trailer(&mut obj, &sample_footer(sections));

        let after = open(&obj).expect("open spliced");
        assert_eq!(after.unknown_section_kinds, vec![UNKNOWN_KIND]);
        // Data still decodes correctly: every known section is unaffected.
        assert_eq!(after.section(kind::BLOCKS).map(|s| s.offset), Some(2));
        assert_eq!(after.record_count, before.record_count);
    }

    /// Rules out an implementation that always reports an empty list
    /// regardless of what the directory holds: a second, distinct unknown
    /// kind is reported too, and the list is sorted and deduplicated.
    #[test]
    fn multiple_unknown_kinds_are_all_reported_sorted_and_deduped() {
        let mut sections = sample_sections();
        let kinds = [
            UNKNOWN_KIND + 2,
            UNKNOWN_KIND,
            UNKNOWN_KIND + 2,
            UNKNOWN_KIND + 1,
        ];
        let mut offset = 5u64;
        for k in kinds {
            sections.push(SectionDesc {
                kind: k,
                offset,
                len: 1,
                crc32c: 0,
                comp: COMP_NONE,
                uncomp_len: 1,
                prefix_len: 0,
            });
            offset += 1;
        }
        let mut obj = vec![0u8; offset as usize];
        write_footer_and_trailer(&mut obj, &sample_footer(sections));

        let got = open(&obj).expect("open spliced");
        assert_eq!(
            got.unknown_section_kinds,
            vec![UNKNOWN_KIND, UNKNOWN_KIND + 1, UNKNOWN_KIND + 2]
        );
    }
}
