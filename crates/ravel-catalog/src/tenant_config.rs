//! Per-tenant durable config record (ADR-0066 decision 6).
//!
//! Each tenant carries a config record at `t/<tenant_hash>/config` recording the
//! per-tenant overrides that used to live only in process flags: a lifecycle
//! state (`active` / `suspended` / `offboarding`), admission-limit overrides,
//! a retention override, and an indexed-field override. Defaults still come from
//! flags/limits-file at startup; a field present here overrides the default for
//! this tenant, an absent one leaves the default in place.
//!
//! The record is tenant-scoped, not per-signal, because lifecycle, limits, and
//! retention apply across every signal, so it sits directly under the tenant
//! prefix beside the tenant-scoped `enc` record and the per-signal `<sig>/prov`
//! records, never a bucket-root `sys/` object.
//!
//! Mutation shape: whole-record CAS-replace, mirroring
//! [`ravel_maintain`-style `set_gc_config`](../../ravel-maintain/src/gc_config.rs)
//! (read the current version, swap under `PutMode::CasVersion`), NOT the
//! append-only repeated-field shape of `provisioning`'s `generations` /
//! `format_floors` or `key_epoch`'s `epochs`. Those histories are append-only
//! because each entry is an immutable historical fact whose order is load-bearing
//! and which must never be lost. A config override is the opposite: mutable
//! current state whose latest value is the only one that matters, and which must
//! support lowering a limit or clearing an override entirely — a change an
//! append-only list cannot express. So the current value is stored in place and
//! swapped under `CasVersion`; a concurrent write is a caught
//! [`TenantConfigError::CasConflict`] the loser re-reads, never a silent
//! overwrite. On a tenant with no record yet, [`set_tenant_config`] bootstraps it
//! with `CreateIfAbsent`, the race-safe first-write precedent
//! [`crate::provisioning::validate_or_adopt`] and `set_gc_config` both use.
//!
//! This module builds and verifies the durable record only. The bounded-staleness
//! refresh loop that reads it on a horizon and re-invokes the admission
//! controller's `set_tenant_limits` (the hot-path-untouched application of these
//! overrides) is a separate hot-path step, not this module's.

use prost::Message;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutMode, PutOptions, StoreError, Version};
use ravel_proto::sys::v1 as sysproto;
use ravel_types::TenantHash;

use crate::declared_body_path::{
    BodyPathError, DeclaredBodyPath, StoredBodyPath, StoredBodyPaths, is_body_column_name,
    validate_body_paths, validate_stored_body_paths,
};

/// Format version [`set_tenant_config`], create and CAS-replace rewrite alike,
/// stamps on a record that carries neither `clustering_key` (field 13) nor a
/// non-default `bloom_scope` (field 14). A record carrying either is stamped
/// [`TENANT_CONFIG_STORAGE_LAYOUT_WRITER_VERSION`] instead, and only the
/// opted-in storage-layout setters can put either field on a config. A record
/// carrying a key-index declaration is stamped
/// [`TENANT_CONFIG_KEY_INDEX_WRITER_VERSION`], and one carrying a declared body
/// path [`TENANT_CONFIG_BODY_PATH_WRITER_VERSION`].
///
/// ADR-0066 R2 raised this from 1 to 2, the writer half of the
/// readers-before-writers sequence R1 opened. Version 2 carries the same field
/// set as version 1; the bump is a floor signal, so a binary predating R1 --
/// whose gate ceiling is 1 -- refuses these records instead of rewriting them
/// whole and stripping `typed_attr_columns` (field 12) and anything else it does
/// not model. That fail-closed refusal is the point (issue #1300), and it is
/// safe only because R1's reader accepts 2 fleet-wide already.
pub const TENANT_CONFIG_FORMAT_VERSION: u32 = 2;

/// Highest record version a reader accepts: the supported read set is
/// `TENANT_CONFIG_MIN_READ_VERSION..=TENANT_CONFIG_MAX_READ_VERSION` (ADR-0066
/// decision 4). A record declaring a higher version is refused rather than
/// misread under this layout, matching the `prov` / `enc` records' version
/// guards.
///
/// R1 raised this to 2 one release ahead of the writer (readers-before-writers),
/// so a lagging binary reading a record a newer peer wrote did not fail closed.
/// The lifecycle refresh loop reads this record on a bounded-staleness horizon; a
/// single-release bump that refused the newer version would have broken that
/// refresh across a rolling upgrade. R2 flipped the writer into that
/// already-accepted ceiling.
///
/// Version 3 (ADR-2135, `clustering_key` field 13 and `bloom_scope` field 14)
/// repeats the sequence: this ceiling is raised to 3 while
/// [`TENANT_CONFIG_FORMAT_VERSION`] stays 2, so the reader ships before a
/// writer stamps 3 by default. Until then a version-3 record is written only on
/// demand, behind the operator opt-in [`StorageLayoutWrite::ReadersRolledOut`].
/// The two constants are separate so the writer flip changes only the writer's.
///
/// Version 4 (ADR-2707, `TypedAttrColumn.key_index` and `index_trace_id` field
/// 15) repeats it once more: this ceiling is 4 while the default writer version
/// stays 2, and a version-4 record is written only behind the same opt-in.
///
/// Version 5 (ADR-5699, `body_path_columns` field 16) does the same: this
/// ceiling is 5, and a version-5 record is written only behind that opt-in.
pub const TENANT_CONFIG_MAX_READ_VERSION: u32 = 5;

/// The record version that carries `clustering_key` (field 13) and
/// `bloom_scope` (field 14). [`set_tenant_config`] stamps it on a record that
/// carries either field and no key-index declaration.
/// [`TenantConfig::set_clustering_key`],
/// [`TenantConfig::clear_clustering_key`] and [`TenantConfig::set_bloom_scope`]
/// refuse with [`StorageLayoutConfigError::WriterCannotEmit`] unless given
/// [`StorageLayoutWrite::ReadersRolledOut`].
pub const TENANT_CONFIG_STORAGE_LAYOUT_WRITER_VERSION: u32 = 3;

/// The record version that carries the exact-key index declaration (ADR-2707):
/// `TypedAttrColumn.key_index` and `index_trace_id` (field 15).
/// [`set_tenant_config`] stamps it on a record that carries a key-indexed column
/// or `index_trace_id` and no declared body path.
/// [`TenantConfig::set_key_index_columns`] and
/// [`TenantConfig::set_index_trace_id`] refuse to turn either on with
/// [`StorageLayoutConfigError::WriterCannotEmit`] unless given
/// [`StorageLayoutWrite::ReadersRolledOut`].
pub const TENANT_CONFIG_KEY_INDEX_WRITER_VERSION: u32 = 4;

/// The record version that carries declared log body paths (ADR-5699):
/// `body_path_columns` (field 16). [`set_tenant_config`] stamps it on a record
/// that carries at least one, whatever else the record carries.
/// [`TenantConfig::set_body_paths`] refuses to declare one with
/// [`BodyPathError::WriterCannotEmit`] unless given
/// [`StorageLayoutWrite::ReadersRolledOut`].
///
/// It is also the highest version a whole-record rewrite reproduces, since this
/// build models every field of it, so [`set_tenant_config`] refuses to rewrite a
/// record declaring a version above it rather than strip a field it does not
/// model (ADR-0066 decision 5).
pub const TENANT_CONFIG_BODY_PATH_WRITER_VERSION: u32 = 5;

/// The operator's opt-in to write a version-3, version-4 or version-5 record
/// (ADR-2135 decision 7, ADR-2707, ADR-5699, ADR-0066 R1). Such a record is
/// refused by any process still running a release whose reader predates its
/// version. The storage-layout, key-index and body-path setters take this token
/// so that writing one is a named decision, never a default.
///
/// The token records a decision its caller makes, the operator's CLI once one
/// sets these fields; it does not enforce one. Nothing here checks which
/// releases the bucket's readers run. [`ReadersRolledOut`] is public, and a key
/// or scope decoded from any version-3 record carries it, so copying a stored
/// key or scope from such a config into another carries the opt-in with it.
///
/// [`ReadersRolledOut`]: StorageLayoutWrite::ReadersRolledOut
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StorageLayoutWrite {
    /// No opt-in: the storage-layout setters refuse with
    /// [`StorageLayoutConfigError::WriterCannotEmit`].
    #[default]
    Disabled,
    /// The operator states that every process reading this bucket's tenant
    /// config records runs a release whose reader accepts the version the
    /// written field needs: 3 for the storage layout, 4 for the key index, 5 for
    /// a declared body path.
    ReadersRolledOut,
}

/// Lowest record version a reader accepts: the supported read set is a closed
/// interval `TENANT_CONFIG_MIN_READ_VERSION..=TENANT_CONFIG_MAX_READ_VERSION`, a
/// set with a floor and not a ceiling. Version 0 is an unstamped record from a
/// writer that never set `format_version`; admitting it would let a valid-shaped
/// but unstamped record be applied by `read_config` and rewritten by the CAS
/// `set_tenant_config` path, so it is refused with
/// [`TenantConfigError::VersionBelowFloor`] -- a distinct error from the
/// ceiling's, because the remediation is distinct (ADR-0066 decision 4).
pub const TENANT_CONFIG_MIN_READ_VERSION: u32 = 1;

/// Object key for a tenant's config record: `t/<hex>/config`. Tenant-scoped, not
/// per-signal (ADR-0066 decision 6). Under the tenant's own prefix, alongside its
/// per-signal `<sig>/prov` and tenant-scoped `enc` records, never a bucket-root
/// `sys/` object.
pub fn config_key(tenant_hash: &TenantHash) -> String {
    format!("t/{}/config", tenant_hash.to_hex())
}

/// A tenant's lifecycle state (ADR-0066 decision 6), decoded into a domain enum
/// so consumers never touch the proto `i32`. The three real states of the
/// durable record; a record carrying the proto `UNSPECIFIED` sentinel is corrupt
/// and refused on decode ([`TenantConfigError::InvalidLifecycleState`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TenantLifecycleState {
    /// Unrestricted: ingest, query, and maintenance all run.
    Active,
    /// Refuse ingest and query; keep maintenance running.
    Suspended,
    /// Refuse ingest and query; keep maintenance and retention running until the
    /// tenant's data is gone (the offboarding hook consumes).
    Offboarding,
}

impl TenantLifecycleState {
    /// Map to the persisted proto enum value.
    fn to_proto(self) -> sysproto::TenantLifecycleState {
        match self {
            TenantLifecycleState::Active => sysproto::TenantLifecycleState::Active,
            TenantLifecycleState::Suspended => sysproto::TenantLifecycleState::Suspended,
            TenantLifecycleState::Offboarding => sysproto::TenantLifecycleState::Offboarding,
        }
    }

    /// Map from the persisted proto `i32`. `UNSPECIFIED` (0) and any unknown
    /// value are refused: a written record always names a real state, so an
    /// absent or unknown one is corruption, not a default to guess at.
    fn from_proto_i32(value: i32) -> Option<Self> {
        match sysproto::TenantLifecycleState::try_from(value).ok()? {
            sysproto::TenantLifecycleState::Unspecified => None,
            sysproto::TenantLifecycleState::Active => Some(TenantLifecycleState::Active),
            sysproto::TenantLifecycleState::Suspended => Some(TenantLifecycleState::Suspended),
            sysproto::TenantLifecycleState::Offboarding => Some(TenantLifecycleState::Offboarding),
        }
    }
}

/// The logical type an operator declares for a promoted logs attribute column
/// (ADR-0090 decision 1), decoded into a domain enum so consumers never touch
/// the proto `i32`. Exactly the four declarable v1 types; `f64`, date, and
/// timestamp are deferred by ADR-0090 and have no variant here. A record
/// carrying the proto `UNSPECIFIED` sentinel is corrupt and refused on decode
/// ([`TenantConfigError::InvalidTypedAttrColumnType`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeclaredColumnType {
    /// UTF-8 string column.
    Str,
    /// Signed 64-bit integer column.
    I64,
    /// Boolean column.
    Bool,
    /// Opaque bytes column.
    Bytes,
}

impl DeclaredColumnType {
    /// Map to the persisted proto enum value.
    fn to_proto(self) -> sysproto::TypedAttrColumnType {
        match self {
            DeclaredColumnType::Str => sysproto::TypedAttrColumnType::Str,
            DeclaredColumnType::I64 => sysproto::TypedAttrColumnType::I64,
            DeclaredColumnType::Bool => sysproto::TypedAttrColumnType::Bool,
            DeclaredColumnType::Bytes => sysproto::TypedAttrColumnType::Bytes,
        }
    }

    /// Map from the persisted proto `i32`. `UNSPECIFIED` (0) and any unknown
    /// value are refused: a written column always names a real type, so an
    /// absent or unknown one is corruption, not a default to guess at (matching
    /// the `lifecycle_state` and commit-token version-prefix refuse-on-decode
    /// discipline).
    fn from_proto_i32(value: i32) -> Option<Self> {
        match sysproto::TypedAttrColumnType::try_from(value).ok()? {
            sysproto::TypedAttrColumnType::Unspecified => None,
            sysproto::TypedAttrColumnType::Str => Some(DeclaredColumnType::Str),
            sysproto::TypedAttrColumnType::I64 => Some(DeclaredColumnType::I64),
            sysproto::TypedAttrColumnType::Bool => Some(DeclaredColumnType::Bool),
            sysproto::TypedAttrColumnType::Bytes => Some(DeclaredColumnType::Bytes),
        }
    }
}

/// One operator-declared typed attribute column (ADR-0090 decision 1): an
/// attribute key promoted to a native typed logs SQL column, paired with the
/// logical type it is read as. The SQL column name is `key` verbatim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredTypedColumn {
    /// The attribute key; the SQL column name, verbatim (never mangled).
    pub key: String,
    /// The declared logical type the column is read as.
    pub ty: DeclaredColumnType,
}

/// The nine fixed logs SQL column names (ADR-0090 decision 1). A declared typed
/// attribute column may not collide with any of these. Defined locally rather
/// than imported from `ravel-sql`: `ravel-catalog` must not gain a dependency on
/// `ravel-sql`, and these names are a small, stable list.
pub const FIXED_LOGS_SQL_COLUMNS: [&str; 9] = [
    "ts",
    "observed_ts",
    "severity_num",
    "severity_text",
    "body",
    "trace_id",
    "span_id",
    "flags",
    "attrs",
];

/// A typed-attribute-column declaration rejected at construction from operator
/// input (ADR-0090 decision 1). Distinct from the durable [`TenantConfigError`]:
/// these are operator-input validation failures, caught before any durable
/// write, never a decode-time corruption signal.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum TypedAttrColumnError {
    /// A declared column has an empty key.
    #[error("a declared typed attribute column has an empty key")]
    EmptyKey,
    /// The same key appears more than once with the same declared type.
    #[error("declared typed attribute column key {key:?} is declared more than once")]
    DuplicateKey { key: String },
    /// The same key appears more than once with conflicting declared types.
    #[error(
        "declared typed attribute column key {key:?} is declared with conflicting types \
         (already {existing:?}, then {conflicting:?})"
    )]
    ConflictingType {
        key: String,
        existing: DeclaredColumnType,
        conflicting: DeclaredColumnType,
    },
    /// A declared key collides with one of the nine fixed logs SQL column names.
    #[error(
        "declared typed attribute column key {key:?} collides with a fixed logs SQL column name"
    )]
    FixedColumnCollision { key: String },
    /// A declared key starts with [`RESERVED_COLUMN_PREFIX`].
    #[error(
        "declared typed attribute column key {key:?} starts with the reserved prefix \
         {RESERVED_COLUMN_PREFIX:?}, which names Ravel's own synthetic columns"
    )]
    ReservedPrefix { key: String },
}

/// The prefix of the column names Ravel itself adds to a logs plan or result
/// (`__ravel_attr[k]`, `__ravel_row_ref`, the MCP tools' `__ravel_group`). A
/// new declared typed attribute column may not start with it. Compared
/// case-sensitively, as those names are spelled: `__Ravel_x` is an ordinary
/// key.
pub const RESERVED_COLUMN_PREFIX: &str = "__ravel_";

/// Validate an operator-provided typed-attribute-column declaration (ADR-0090
/// decision 1). Rejects an empty key, a duplicate key within the declaration,
/// the same key declared with two different types, a key colliding with any
/// fixed logs SQL column name, and a key starting with
/// [`RESERVED_COLUMN_PREFIX`]. This is the operator-input gate, called before a
/// durable write, NOT at proto decode time (a durable record predating a rule
/// is read, not re-validated): a record stored before the reserved-prefix rule
/// existed is held to [`validate_stored_typed_attr_columns`] instead, which
/// keeps its `__ravel_` keys.
pub fn validate_typed_attr_columns(
    columns: &[DeclaredTypedColumn],
) -> Result<(), TypedAttrColumnError> {
    check_typed_attr_columns(columns, |_| false)
}

/// The rules a declaration already in a durable record is held to when it is
/// applied: every rule of [`validate_typed_attr_columns`] except the
/// reserved-prefix rule, which binds new declarations only, so a record stored
/// before that rule keeps resolving to the columns it declares. A key under
/// [`BODY_COLUMN_PREFIX`](crate::BODY_COLUMN_PREFIX) is the exception: decode
/// moves it to [`TenantConfig::ignored_attr_columns`] before this check.
pub fn validate_stored_typed_attr_columns(
    columns: &[DeclaredTypedColumn],
) -> Result<(), TypedAttrColumnError> {
    check_typed_attr_columns(columns, |_| true)
}

/// The declaration rules, with `reserved_allowed` deciding which keys
/// starting with [`RESERVED_COLUMN_PREFIX`] pass.
fn check_typed_attr_columns(
    columns: &[DeclaredTypedColumn],
    reserved_allowed: impl Fn(&str) -> bool,
) -> Result<(), TypedAttrColumnError> {
    let mut seen: std::collections::HashMap<&str, DeclaredColumnType> =
        std::collections::HashMap::new();
    for col in columns {
        if col.key.is_empty() {
            return Err(TypedAttrColumnError::EmptyKey);
        }
        if FIXED_LOGS_SQL_COLUMNS.contains(&col.key.as_str()) {
            return Err(TypedAttrColumnError::FixedColumnCollision {
                key: col.key.clone(),
            });
        }
        if col.key.starts_with(RESERVED_COLUMN_PREFIX) && !reserved_allowed(&col.key) {
            return Err(TypedAttrColumnError::ReservedPrefix {
                key: col.key.clone(),
            });
        }
        match seen.get(col.key.as_str()) {
            Some(&existing) if existing == col.ty => {
                return Err(TypedAttrColumnError::DuplicateKey {
                    key: col.key.clone(),
                });
            }
            Some(&existing) => {
                return Err(TypedAttrColumnError::ConflictingType {
                    key: col.key.clone(),
                    existing,
                    conflicting: col.ty,
                });
            }
            None => {
                seen.insert(col.key.as_str(), col.ty);
            }
        }
    }
    Ok(())
}

/// The most columns a clustering key may name (ADR-2135).
pub const MAX_CLUSTERING_KEY_COLUMNS: usize = 4;

/// The time-bucket width a clustering key groups rows by (ADR-2135): exactly the
/// three accepted widths. The proto `UNSPECIFIED` value and unknown values have
/// no variant; [`TenantConfig::clustering_key`] refuses them on a set key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusteringBucketWidth {
    /// One-hour buckets.
    OneHour,
    /// Six-hour buckets.
    SixHours,
    /// One-day buckets.
    OneDay,
}

impl ClusteringBucketWidth {
    /// Map to the persisted proto enum value.
    fn to_proto(self) -> sysproto::ClusteringBucketWidth {
        match self {
            ClusteringBucketWidth::OneHour => sysproto::ClusteringBucketWidth::OneHour,
            ClusteringBucketWidth::SixHours => sysproto::ClusteringBucketWidth::SixHours,
            ClusteringBucketWidth::OneDay => sysproto::ClusteringBucketWidth::OneDay,
        }
    }

    /// Map from the persisted proto `i32`, refusing `UNSPECIFIED` and unknown
    /// values with distinct errors.
    fn from_proto_i32(value: i32) -> Result<Self, StorageLayoutConfigError> {
        match sysproto::ClusteringBucketWidth::try_from(value) {
            Ok(sysproto::ClusteringBucketWidth::Unspecified) => {
                Err(StorageLayoutConfigError::UnspecifiedBucketWidth)
            }
            Ok(sysproto::ClusteringBucketWidth::OneHour) => Ok(ClusteringBucketWidth::OneHour),
            Ok(sysproto::ClusteringBucketWidth::SixHours) => Ok(ClusteringBucketWidth::SixHours),
            Ok(sysproto::ClusteringBucketWidth::OneDay) => Ok(ClusteringBucketWidth::OneDay),
            Err(_) => Err(StorageLayoutConfigError::UnknownBucketWidth { got: value }),
        }
    }
}

/// A validated set clustering key (ADR-2135), carried by
/// [`ClusteringKeyState::Set`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusteringKey {
    /// Declared typed attribute column names, in key order.
    pub columns: Vec<String>,
    /// The time-bucket width.
    pub bucket_width: ClusteringBucketWidth,
    /// The clustering generation, at least 1.
    pub generation: u64,
}

/// A tenant's validated clustering-key state (ADR-2135 decision 1), as returned
/// by [`TenantConfig::clustering_key`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClusteringKeyState {
    /// Record field 13 is absent: no key was ever set, clustering generation 0.
    NeverSet,
    /// Field 13 is present with no columns: the key was cleared at `generation`
    /// (at least 1). ADR-2135 ranks a clear like a new key, above every key
    /// with a lower generation.
    Cleared { generation: u64 },
    /// Field 13 is present with 1 to [`MAX_CLUSTERING_KEY_COLUMNS`] columns.
    Set(ClusteringKey),
}

/// A clustering key exactly as the record stores it, unvalidated. Opaque so that
/// its content is only read through the validating
/// [`TenantConfig::clustering_key`], and only produced by
/// [`TenantConfig::set_clustering_key`], [`TenantConfig::clear_clustering_key`]
/// or record decode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredClusteringKey {
    columns: Vec<String>,
    bucket_width: i32,
    generation: u64,
    /// The opt-in the value was produced under: the setter's argument, or
    /// `ReadersRolledOut` for a key decoded from a version-3 record.
    write: StorageLayoutWrite,
}

/// Which attribute columns get bloom filters for a tenant (ADR-2135). This
/// module only carries the value; nothing in it applies the scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BloomScope {
    /// Proto `BLOOM_SCOPE_ALL`, the value an absent field 14 reads as.
    All,
    /// Proto `BLOOM_SCOPE_UNDECLARED`.
    Undeclared,
    /// Proto `BLOOM_SCOPE_TEXT`.
    Text,
}

impl BloomScope {
    /// Map to the persisted proto enum value.
    fn to_proto(self) -> sysproto::BloomScope {
        match self {
            BloomScope::All => sysproto::BloomScope::All,
            BloomScope::Undeclared => sysproto::BloomScope::Undeclared,
            BloomScope::Text => sysproto::BloomScope::Text,
        }
    }
}

/// A bloom scope exactly as the record stores it, unvalidated. The default is
/// the proto zero value, `ALL`, which is what an absent field 14 decodes to.
/// Opaque for the same reason as [`StoredClusteringKey`]; read it through
/// [`TenantConfig::bloom_scope`].
#[derive(Debug, Clone, Copy, Eq, Default)]
pub struct StoredBloomScope {
    value: i32,
    /// As [`StoredClusteringKey`]'s, and always `Disabled` for the zero value,
    /// which is not written to the record.
    write: StorageLayoutWrite,
    /// Whether [`TenantConfig::set_bloom_scope`] changed the value to this one.
    /// The write gate refuses a scope that differs from the stored record's
    /// without it. Not part of equality: it is not in the record. It holds only
    /// for a config used for one [`set_tenant_config`] call: the gate compares
    /// against whatever record that call reads, so a config written again, or
    /// read before another writer changed the scope, can carry it over a scope
    /// the setter never saw.
    from_setter: bool,
}

impl PartialEq for StoredBloomScope {
    fn eq(&self, other: &Self) -> bool {
        self.value == other.value && self.write == other.write
    }
}

impl StoredBloomScope {
    fn new(value: i32, write: StorageLayoutWrite) -> Self {
        let write = if value == 0 {
            StorageLayoutWrite::Disabled
        } else {
            write
        };
        StoredBloomScope {
            value,
            write,
            from_setter: false,
        }
    }

    /// Whether the record carries field 14: a zero value is not written.
    fn is_set(self) -> bool {
        self.value != 0
    }
}

/// The opt-in a value decoded from a record of `format_version` carries.
fn decoded_write(format_version: u32) -> StorageLayoutWrite {
    decoded_write_at(format_version, TENANT_CONFIG_STORAGE_LAYOUT_WRITER_VERSION)
}

/// The opt-in a value that needs record version `required` carries when decoded
/// from a record of `format_version`.
fn decoded_write_at(format_version: u32, required: u32) -> StorageLayoutWrite {
    if format_version >= required {
        StorageLayoutWrite::ReadersRolledOut
    } else {
        StorageLayoutWrite::Disabled
    }
}

/// The exact-key index declaration exactly as the record stores it (ADR-2707):
/// the declared typed columns whose `key_index` flag is set, and
/// `index_trace_id`. Opaque, like [`StoredClusteringKey`]: read it through
/// [`TenantConfig::key_index_columns`] and [`TenantConfig::index_trace_id`],
/// change it only through [`TenantConfig::set_key_index_columns`] and
/// [`TenantConfig::set_index_trace_id`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StoredKeyIndex {
    /// Keys of the declared typed columns flagged `key_index`. A set: the record
    /// carries the flag on each column, so order is the declaration's.
    columns: std::collections::BTreeSet<String>,
    /// The opt-in `columns` was produced under; `Disabled` when it is empty.
    columns_write: StorageLayoutWrite,
    trace_id: bool,
    /// The opt-in `trace_id` was produced under; `Disabled` when it is false.
    trace_id_write: StorageLayoutWrite,
}

impl StoredKeyIndex {
    /// Whether the record carries any part of the declaration, which stamps it
    /// [`TENANT_CONFIG_KEY_INDEX_WRITER_VERSION`].
    fn is_set(&self) -> bool {
        !self.columns.is_empty() || self.trace_id
    }
}

/// A clustering-key or bloom-scope value refused by the accessor, a setter, or
/// the write gate in [`set_tenant_config`] (ADR-2135). Record decode does not
/// raise these: a well-formed but invalid
/// stored value leaves the rest of the record readable and fails only the
/// accessor for that field. A stored key can fail decode only by making the
/// record invalid protobuf, as a key column name that is not valid UTF-8 does.
#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum StorageLayoutConfigError {
    /// [`TenantConfig::set_clustering_key`] was given no columns.
    #[error(
        "cannot set a clustering key with no columns: a key needs 1 to 4 columns, and removing \
         a key is a clear"
    )]
    EmptyClusteringKey,
    /// A stored clustering key is present with generation 0, which only an
    /// absent (never set) key may carry.
    #[error(
        "the stored clustering key is present with generation 0: every set or clear stores a \
         generation of at least 1"
    )]
    ZeroClusteringGeneration,
    /// The stored clustering generation is `u64::MAX`, so no later change can
    /// carry a higher one.
    #[error("the clustering generation {generation} cannot be incremented")]
    ClusteringGenerationExhausted { generation: u64 },
    /// A clustering key names more columns than the maximum.
    #[error("the clustering key names {count} columns, more than the maximum of {max}")]
    TooManyClusteringKeyColumns { count: usize, max: usize },
    /// A clustering key names the same column twice.
    #[error("the clustering key names column {column:?} more than once")]
    DuplicateClusteringKeyColumn { column: String },
    /// A clustering key column is not in the config record's own
    /// `typed_attr_columns`, the list ingest resolves the key against.
    #[error(
        "clustering key column {column:?} is not a declared typed attribute column in this \
         tenant's config record: declare it in the record's typed_attr_columns first"
    )]
    UndeclaredClusteringKeyColumn { column: String },
    /// [`TenantConfig::clear_clustering_key`] on a config whose key was never
    /// set.
    #[error("there is no clustering key to clear: this tenant never set one")]
    ClusteringKeyNeverSet,
    /// [`TenantConfig::clear_clustering_key`] on a config whose key is already
    /// absent: cleared, or never set and given a generation by
    /// [`TenantConfig::set_bloom_scope`].
    #[error(
        "there is no clustering key to clear: this tenant's clustering key is already absent at \
         generation {generation}"
    )]
    ClusteringKeyAlreadyCleared { generation: u64 },
    /// A write carries a lower clustering generation than the stored record,
    /// which would let an older generation name a second key.
    #[error(
        "the config carries clustering generation {proposed}, below the stored record's \
         {stored}: change the key with set_clustering_key or clear_clustering_key on the config \
         read from the record"
    )]
    ClusteringGenerationRegressed { stored: u64, proposed: u64 },
    /// A write carries a clustering key that differs from the stored record's
    /// at the same generation, so one generation would name two keys.
    #[error(
        "the config carries a clustering key different from the stored record's at the same \
         generation {generation}: every key change must go through set_clustering_key or \
         clear_clustering_key, which increment the generation"
    )]
    ClusteringKeyChangedWithoutGeneration { generation: u64 },
    /// A write drops a typed attribute column the current clustering key names.
    #[error(
        "typed attribute column {column:?} is named by the current clustering key and cannot be \
         removed: clear the clustering key first"
    )]
    ClusteringKeyColumnRemoved { column: String },
    /// A write changes the type of a typed attribute column the current
    /// clustering key names.
    #[error(
        "typed attribute column {column:?} is named by the current clustering key and cannot be \
         retyped from {from:?} to {to:?}: clear the clustering key first"
    )]
    ClusteringKeyColumnRetyped {
        column: String,
        from: DeclaredColumnType,
        to: DeclaredColumnType,
    },
    /// A clustering key carries the proto `UNSPECIFIED` bucket width.
    #[error("the clustering key has no bucket width: it must be one hour, six hours, or one day")]
    UnspecifiedBucketWidth,
    /// A clustering key carries a bucket width value this build does not know.
    #[error(
        "the clustering key has an unknown bucket width {got}: it must be one hour, six hours, \
         or one day"
    )]
    UnknownBucketWidth { got: i32 },
    /// The record carries a bloom scope value this build does not know.
    #[error("the bloom scope has an unknown value {got}: it must be all, undeclared, or text")]
    UnknownBloomScope { got: i32 },
    /// A write carries a bloom scope that differs from the stored record's and
    /// that [`TenantConfig::set_bloom_scope`] did not produce, such as the
    /// default `ALL` of a config built without reading the record, or a config
    /// read before another writer changed the scope.
    #[error(
        "the config carries bloom scope value {proposed} where the stored record carries \
         {stored}, and set_bloom_scope did not produce it, or the config was read before \
         another writer changed the scope: change the scope only with set_bloom_scope on the \
         config read from the record"
    )]
    BloomScopeChangedOutsideSetter { stored: i32, proposed: i32 },
    /// A write carries a bloom scope that differs from the stored record's at
    /// the same clustering generation, so one generation would name two scopes.
    #[error(
        "the config carries a bloom scope different from the stored record's at the same \
         clustering generation {generation}: set_bloom_scope increments the generation, so this \
         config was not read from the current record"
    )]
    BloomScopeChangedWithoutGeneration { generation: u64 },
    /// A key-index column is not in the config record's own
    /// `typed_attr_columns`, where the record carries the flag.
    #[error(
        "key-index column {column:?} is not a declared typed attribute column in this tenant's \
         config record: declare it in the record's typed_attr_columns first"
    )]
    UndeclaredKeyIndexColumn { column: String },
    /// A key-index column is declared with a type the exact-key index does not
    /// cover. Eligible types are i64, str and bytes.
    #[error(
        "typed attribute column {column:?} is declared {ty:?}, which the exact-key index does \
         not cover: key_index applies to i64, str and bytes columns only"
    )]
    KeyIndexIneligibleType {
        column: String,
        ty: DeclaredColumnType,
    },
    /// [`TenantConfig::set_key_index_columns`] was given the same column twice.
    #[error("the key-index column list names {column:?} more than once")]
    DuplicateKeyIndexColumn { column: String },
    /// More key-index columns than one KEY_IDX section can name alongside
    /// `trace_id`.
    #[error(
        "{count} key-index columns exceed the limit of {max}: a KEY_IDX section names at most 64 \
         fields, one of them reserved for trace_id"
    )]
    TooManyKeyIndexColumns { count: usize, max: usize },
    /// A key-index column's key is longer than a KEY_IDX field name may be.
    #[error(
        "key-index column key of {len} bytes exceeds the limit of {max}: a KEY_IDX field name \
         is at most {max} bytes"
    )]
    KeyIndexColumnKeyTooLong { len: usize, max: usize },
    /// A storage-layout field was set, or reached [`set_tenant_config`],
    /// without [`StorageLayoutWrite::ReadersRolledOut`]. The message names the
    /// setter that produces the field, which is the only remediation:
    /// [`set_tenant_config`] takes no opt-in of its own.
    #[error(
        "cannot set {field} without the storage-layout write opt-in: this build's config record \
         writer stamps format_version {writer_version} by default, and {field} needs a \
         version-{required} record, which a reader from a release that predates version \
         {required} refuses. Produce {field} with {setter} given \
         StorageLayoutWrite::ReadersRolledOut, and only once every process reading this \
         bucket runs a release whose reader accepts version {required} (ADR-0066 R1)",
        setter = setter_for(field)
    )]
    WriterCannotEmit {
        field: &'static str,
        writer_version: u32,
        required: u32,
    },
}

/// The clustering-key rules that do not depend on the tenant's declared columns:
/// a present key needs generation at least 1; no columns is a clear, whose
/// bucket width is not read; otherwise 1 to [`MAX_CLUSTERING_KEY_COLUMNS`]
/// distinct columns and a known, specified width.
fn validate_clustering_key_shape(
    stored: &StoredClusteringKey,
) -> Result<ClusteringKeyState, StorageLayoutConfigError> {
    if stored.generation == 0 {
        return Err(StorageLayoutConfigError::ZeroClusteringGeneration);
    }
    let columns = &stored.columns;
    if columns.is_empty() {
        return Ok(ClusteringKeyState::Cleared {
            generation: stored.generation,
        });
    }
    if columns.len() > MAX_CLUSTERING_KEY_COLUMNS {
        return Err(StorageLayoutConfigError::TooManyClusteringKeyColumns {
            count: columns.len(),
            max: MAX_CLUSTERING_KEY_COLUMNS,
        });
    }
    for (i, column) in columns.iter().enumerate() {
        if columns[..i].contains(column) {
            return Err(StorageLayoutConfigError::DuplicateClusteringKeyColumn {
                column: column.clone(),
            });
        }
    }
    let bucket_width = ClusteringBucketWidth::from_proto_i32(stored.bucket_width)?;
    Ok(ClusteringKeyState::Set(ClusteringKey {
        columns: columns.clone(),
        bucket_width,
        generation: stored.generation,
    }))
}

/// The full clustering-key validation, shared by [`TenantConfig::clustering_key`],
/// [`TenantConfig::set_clustering_key`] and the write gate in
/// [`set_tenant_config`]: the shape rules, then every column of a set key must be
/// in `declared`, the config record's own `typed_attr_columns`.
fn validate_clustering_key(
    stored: &StoredClusteringKey,
    declared: &[DeclaredTypedColumn],
) -> Result<ClusteringKeyState, StorageLayoutConfigError> {
    let state = validate_clustering_key_shape(stored)?;
    if let ClusteringKeyState::Set(key) = &state
        && let Some(column) = key
            .columns
            .iter()
            .find(|column| !declared.iter().any(|d| &d.key == *column))
    {
        return Err(StorageLayoutConfigError::UndeclaredClusteringKeyColumn {
            column: column.clone(),
        });
    }
    Ok(state)
}

/// Refuse a write of `field` that was not given the storage-layout opt-in.
fn check_opted_in(
    field: &'static str,
    write: StorageLayoutWrite,
) -> Result<(), StorageLayoutConfigError> {
    match write {
        StorageLayoutWrite::ReadersRolledOut => Ok(()),
        StorageLayoutWrite::Disabled => Err(StorageLayoutConfigError::WriterCannotEmit {
            field,
            writer_version: TENANT_CONFIG_FORMAT_VERSION,
            required: required_version_for(field),
        }),
    }
}

/// The record version a record carrying `field` is stamped.
fn required_version_for(field: &str) -> u32 {
    match field {
        KEY_INDEX_FIELD | INDEX_TRACE_ID_FIELD => TENANT_CONFIG_KEY_INDEX_WRITER_VERSION,
        _ => TENANT_CONFIG_STORAGE_LAYOUT_WRITER_VERSION,
    }
}

/// The field names [`StorageLayoutConfigError::WriterCannotEmit`] reports for
/// the key-index declaration.
const KEY_INDEX_FIELD: &str = "key_index";
const INDEX_TRACE_ID_FIELD: &str = "index_trace_id";

/// The setters that produce the storage-layout `field`, for
/// [`StorageLayoutConfigError::WriterCannotEmit`]'s message.
fn setter_for(field: &str) -> &'static str {
    match field {
        "clustering_key" => {
            "TenantConfig::set_clustering_key or TenantConfig::clear_clustering_key"
        }
        "bloom_scope" => "TenantConfig::set_bloom_scope",
        KEY_INDEX_FIELD => "TenantConfig::set_key_index_columns",
        INDEX_TRACE_ID_FIELD => "TenantConfig::set_index_trace_id",
        _ => "the field's TenantConfig setter",
    }
}

/// The declared type of `column` in `columns`, if it is declared.
fn declared_type(columns: &[DeclaredTypedColumn], column: &str) -> Option<DeclaredColumnType> {
    columns.iter().find(|d| d.key == column).map(|d| d.ty)
}

/// The most typed attribute columns that may carry `key_index`: a KEY_IDX
/// section names at most 64 fields, and one is kept for `trace_id`.
pub const MAX_KEY_INDEX_COLUMNS: usize = 63;

/// The longest key a key-index column may have: a KEY_IDX field name is at
/// most 128 bytes.
pub const MAX_KEY_INDEX_COLUMN_KEY_LEN: usize = 128;

/// Refuse a key-index column `declared` does not carry, carries as a type the
/// exact-key index does not cover (ADR-2707: i64, str and bytes), or whose key
/// is too long to name a KEY_IDX field.
fn validate_key_index_columns(
    columns: &std::collections::BTreeSet<String>,
    declared: &[DeclaredTypedColumn],
) -> Result<(), StorageLayoutConfigError> {
    if columns.len() > MAX_KEY_INDEX_COLUMNS {
        return Err(StorageLayoutConfigError::TooManyKeyIndexColumns {
            count: columns.len(),
            max: MAX_KEY_INDEX_COLUMNS,
        });
    }
    for column in columns {
        if column.len() > MAX_KEY_INDEX_COLUMN_KEY_LEN {
            return Err(StorageLayoutConfigError::KeyIndexColumnKeyTooLong {
                len: column.len(),
                max: MAX_KEY_INDEX_COLUMN_KEY_LEN,
            });
        }
        match declared_type(declared, column) {
            None => {
                return Err(StorageLayoutConfigError::UndeclaredKeyIndexColumn {
                    column: column.clone(),
                });
            }
            Some(DeclaredColumnType::Bool) => {
                return Err(StorageLayoutConfigError::KeyIndexIneligibleType {
                    column: column.clone(),
                    ty: DeclaredColumnType::Bool,
                });
            }
            Some(DeclaredColumnType::I64 | DeclaredColumnType::Str | DeclaredColumnType::Bytes) => {
            }
        }
    }
    Ok(())
}

/// A tenant's durable config, decoded into a plain struct so consumers (the
/// refresh loop, the admission controller) never touch the proto type. An
/// absent optional override means "use the deployment default"; a present one
/// overrides it for this tenant (a present `0` is a real override, an explicit
/// zero cap, never "unset").
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TenantConfig {
    /// The lifecycle state gating ingest/query/maintenance.
    pub lifecycle_state: TenantLifecycleState,
    /// Active-series cap override (ADR-0051 admission dimension).
    pub max_active_series: Option<u64>,
    /// Active-streams cap override.
    pub max_active_streams: Option<u64>,
    /// Ingest byte-rate cap override.
    pub max_ingest_byte_rate: Option<u64>,
    /// Series/stream creation-rate cap override.
    pub max_series_creation_rate: Option<u64>,
    /// Retention override, in ns.
    pub retention_ns: Option<i64>,
    /// Indexed-field override: `None` = no override (deployment default);
    /// `Some(vec![])` = override to no indexed fields; `Some(non-empty)` = the
    /// explicit indexed-field set.
    pub indexed_fields: Option<Vec<String>>,
    /// Declared typed logs SQL columns override (ADR-0090 decision 1): `None` =
    /// no override (deployment default); `Some(vec![])` = override to no declared
    /// columns; `Some(non-empty)` = the explicit ordered declaration. Order is
    /// stable and preserved verbatim through the round-trip, never re-sorted.
    pub typed_attr_columns: Option<Vec<DeclaredTypedColumn>>,
    /// The stored clustering key (ADR-2135, record field 13), unvalidated: `None`
    /// when the record carries none. Read it through
    /// [`TenantConfig::clustering_key`]; change it only through
    /// [`TenantConfig::set_clustering_key`] and
    /// [`TenantConfig::clear_clustering_key`]. The value type has no public
    /// constructor, and [`set_tenant_config`] runs the accessor's validation on
    /// whatever this field carries.
    pub stored_clustering_key: Option<StoredClusteringKey>,
    /// The stored bloom scope (ADR-2135, record field 14), unvalidated. Read it
    /// through [`TenantConfig::bloom_scope`]; change it only through
    /// [`TenantConfig::set_bloom_scope`].
    pub stored_bloom_scope: StoredBloomScope,
    /// The stored exact-key index declaration (ADR-2707, record version 4).
    /// Read it through [`TenantConfig::key_index_columns`] and
    /// [`TenantConfig::index_trace_id`]; change it only through
    /// [`TenantConfig::set_key_index_columns`] and
    /// [`TenantConfig::set_index_trace_id`].
    pub stored_key_index: StoredKeyIndex,
    /// The stored declared log body paths (ADR-5699, record field 16),
    /// unvalidated. They are not attribute columns, so no other field of this
    /// struct mentions them. Read them through [`TenantConfig::body_paths`];
    /// change them only through [`TenantConfig::set_body_paths`] and
    /// [`TenantConfig::remove_body_path`].
    pub stored_body_paths: StoredBodyPaths,
    /// Stored attribute declarations that resolve to no column because their
    /// key is under [`BODY_COLUMN_PREFIX`](crate::BODY_COLUMN_PREFIX) (ADR-5699
    /// decision 5). Decode moves them here out of `typed_attr_columns`, and a
    /// write that keeps this field puts them back in the record. The default
    /// value drops them.
    pub ignored_attr_columns: IgnoredAttrColumns,
}

/// See [`TenantConfig::ignored_attr_columns`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct IgnoredAttrColumns {
    /// Each declaration with its position in the stored list, ascending.
    columns: Vec<(usize, DeclaredTypedColumn)>,
}

impl IgnoredAttrColumns {
    /// The ignored attribute keys, in declaration order.
    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.columns.iter().map(|(_, column)| column.key.as_str())
    }
}

impl TenantConfig {
    /// A config that overrides nothing but the lifecycle state: every limit,
    /// retention, and indexed-field override left at the deployment default. The
    /// minimal record for a tenant whose only durable fact is its lifecycle.
    pub fn new(lifecycle_state: TenantLifecycleState) -> Self {
        TenantConfig {
            lifecycle_state,
            max_active_series: None,
            max_active_streams: None,
            max_ingest_byte_rate: None,
            max_series_creation_rate: None,
            retention_ns: None,
            indexed_fields: None,
            typed_attr_columns: None,
            stored_clustering_key: None,
            stored_bloom_scope: StoredBloomScope::default(),
            stored_key_index: StoredKeyIndex::default(),
            stored_body_paths: StoredBodyPaths::default(),
            ignored_attr_columns: IgnoredAttrColumns::default(),
        }
    }

    /// The tenant's declared log body paths (ADR-5699), in declaration order.
    /// They are never in `typed_attr_columns`. A stored list that is not usable
    /// is refused with a typed error, and the rest of the record stays readable:
    /// a type other than str, i64 or bool, or a break of any other declaration
    /// rule but the size limits, which bind new declarations only.
    pub fn body_paths(&self) -> Result<Vec<DeclaredBodyPath>, BodyPathError> {
        let mut paths = Vec::with_capacity(self.stored_body_paths.entries.len());
        for stored in &self.stored_body_paths.entries {
            let ty = DeclaredColumnType::from_proto_i32(stored.ty).ok_or_else(|| {
                BodyPathError::InvalidStoredType {
                    path: stored.path.clone(),
                    got: stored.ty,
                }
            })?;
            paths.push(DeclaredBodyPath {
                path: stored.path.clone(),
                ty,
                name: stored.name.clone(),
            });
        }
        validate_stored_body_paths(&paths, self.own_typed_columns())?;
        Ok(paths)
    }

    /// Every stored body path as `(SQL name, type, path)`, unvalidated, in
    /// declaration order, with the record's own number for a type this build does
    /// not know. For showing an operator a list [`TenantConfig::body_paths`]
    /// refuses; any other reader uses that accessor.
    pub fn unvalidated_body_paths(
        &self,
    ) -> impl Iterator<Item = (&str, Result<DeclaredColumnType, i32>, &[String])> {
        self.stored_body_paths.entries.iter().map(|stored| {
            let ty = DeclaredColumnType::from_proto_i32(stored.ty).ok_or(stored.ty);
            (stored.name.as_str(), ty, stored.path.as_slice())
        })
    }

    /// Replace the tenant's declared body paths with `paths`. An empty list
    /// removes them all and needs no opt-in. A list that breaks a declaration
    /// rule is refused with the matching [`BodyPathError`]; then a non-empty
    /// list is refused with [`BodyPathError::WriterCannotEmit`] unless `write` is
    /// [`StorageLayoutWrite::ReadersRolledOut`]. On any error the config is
    /// unchanged.
    ///
    /// The list replaces the one in the record that is written over, so a caller
    /// that derived it from a read writes with
    /// [`TenantConfig::write_if_unchanged`].
    pub fn set_body_paths(
        &mut self,
        paths: Vec<DeclaredBodyPath>,
        write: StorageLayoutWrite,
    ) -> Result<(), BodyPathError> {
        validate_body_paths(&paths, self.own_typed_columns())?;
        let entries = paths
            .into_iter()
            .map(|declared| StoredBodyPath {
                path: declared.path,
                ty: declared.ty.to_proto() as i32,
                name: declared.name,
            })
            .collect();
        let stored = StoredBodyPaths {
            from_setter: true,
            ..StoredBodyPaths::new(entries, write)
        };
        stored.check_opted_in()?;
        self.stored_body_paths = stored;
        Ok(())
    }

    /// Remove every declared body path whose SQL column name is `name` (a stored
    /// list can repeat one), and return whether there was any. Needs no opt-in, and works on a stored list
    /// [`TenantConfig::body_paths`] refuses.
    pub fn remove_body_path(&mut self, name: &str) -> bool {
        let stored = &self.stored_body_paths;
        let mut entries = stored.entries.clone();
        entries.retain(|entry| entry.name != name);
        if entries.len() == stored.entries.len() {
            return false;
        }
        self.stored_body_paths = StoredBodyPaths {
            from_setter: true,
            ..StoredBodyPaths::new(entries, stored.write)
        };
        true
    }

    /// This config with the body paths of `record`, the one being replaced,
    /// when no setter changed them here and they differ. A writer of another
    /// field that read the record before a body path was declared or removed
    /// would otherwise undo that change.
    fn with_record_body_paths(&self, record: &TenantConfig) -> Option<TenantConfig> {
        if self.stored_body_paths.from_setter || self.stored_body_paths == record.stored_body_paths
        {
            return None;
        }
        Some(TenantConfig {
            stored_body_paths: record.stored_body_paths.clone(),
            ..self.clone()
        })
    }

    /// The [`set_tenant_config`] gate on field 16, against `stored`, the config
    /// decoded from the record being replaced. A write that adds neither a body
    /// path nor an attribute key is not a new declaration and is not validated,
    /// so a stored list a later rule refuses blocks neither a lifecycle or limit
    /// change nor the removals that repair it one entry at a time. The size
    /// limits are checked only when a body path is added.
    fn check_body_paths_writable(
        &self,
        stored: Option<&TenantConfig>,
    ) -> Result<(), BodyPathError> {
        self.stored_body_paths.check_opted_in()?;
        let stored_entries: &[StoredBodyPath] = stored
            .map(|s| s.stored_body_paths.entries.as_slice())
            .unwrap_or_default();
        let stored_columns: &[DeclaredTypedColumn] = stored
            .map(TenantConfig::own_typed_columns)
            .unwrap_or_default();
        let adds_path = self
            .stored_body_paths
            .entries
            .iter()
            .any(|entry| !stored_entries.contains(entry));
        let adds_attribute = self
            .own_typed_columns()
            .iter()
            .any(|column| !stored_columns.iter().any(|s| s.key == column.key));
        if !self.stored_body_paths.is_set() || !(adds_path || adds_attribute) {
            return Ok(());
        }
        let paths = self.body_paths()?;
        if adds_path {
            validate_body_paths(&paths, self.own_typed_columns())?;
        }
        Ok(())
    }

    /// Every attribute column the record declares, the ignored ones included.
    /// The write gate checks a clustering key against these, so a key that names
    /// an ignored column does not block a write of another field.
    fn record_typed_columns(&self) -> Vec<DeclaredTypedColumn> {
        let ignored = self.ignored_attr_columns.columns.iter().map(|(_, c)| c);
        self.own_typed_columns()
            .iter()
            .chain(ignored)
            .cloned()
            .collect()
    }

    /// The declared typed columns the logs flush writes into the RLOG KEY_IDX
    /// section (ADR-2707 decision 3), in this config's declaration order. Each
    /// key-index column must be in this config's own `typed_attr_columns` and
    /// declared i64, str or bytes; otherwise the first offending column is
    /// refused with [`StorageLayoutConfigError::UndeclaredKeyIndexColumn`] or
    /// [`StorageLayoutConfigError::KeyIndexIneligibleType`].
    pub fn key_index_columns(&self) -> Result<Vec<DeclaredTypedColumn>, StorageLayoutConfigError> {
        validate_key_index_columns(&self.stored_key_index.columns, self.own_typed_columns())?;
        Ok(self
            .own_typed_columns()
            .iter()
            .filter(|column| self.stored_key_index.columns.contains(&column.key))
            .cloned()
            .collect())
    }

    /// Whether the logs flush adds `trace_id` to the RLOG KEY_IDX section
    /// (ADR-2707 decision 6, record field 15).
    pub fn index_trace_id(&self) -> bool {
        self.stored_key_index.trace_id
    }

    /// Replace the set of key-index columns with `columns`, each the key of a
    /// typed attribute column in this config's own `typed_attr_columns`,
    /// declared i64, str or bytes. An empty list turns the column index off and
    /// needs no opt-in. A column named twice, undeclared, or of another type is
    /// refused with the matching [`StorageLayoutConfigError`]; then a non-empty
    /// list is refused with [`StorageLayoutConfigError::WriterCannotEmit`]
    /// unless `write` is [`StorageLayoutWrite::ReadersRolledOut`]. On any error
    /// the config is unchanged.
    pub fn set_key_index_columns(
        &mut self,
        columns: Vec<String>,
        write: StorageLayoutWrite,
    ) -> Result<(), StorageLayoutConfigError> {
        let mut set = std::collections::BTreeSet::new();
        for column in columns {
            if set.contains(&column) {
                return Err(StorageLayoutConfigError::DuplicateKeyIndexColumn { column });
            }
            set.insert(column);
        }
        validate_key_index_columns(&set, self.own_typed_columns())?;
        let columns_write = if set.is_empty() {
            StorageLayoutWrite::Disabled
        } else {
            check_opted_in(KEY_INDEX_FIELD, write)?;
            write
        };
        self.stored_key_index.columns = set;
        self.stored_key_index.columns_write = columns_write;
        Ok(())
    }

    /// Turn the `trace_id` key index on or off. Turning it on is refused with
    /// [`StorageLayoutConfigError::WriterCannotEmit`] unless `write` is
    /// [`StorageLayoutWrite::ReadersRolledOut`], leaving the config unchanged;
    /// turning it off needs no opt-in.
    pub fn set_index_trace_id(
        &mut self,
        on: bool,
        write: StorageLayoutWrite,
    ) -> Result<(), StorageLayoutConfigError> {
        let trace_id_write = if on {
            check_opted_in(INDEX_TRACE_ID_FIELD, write)?;
            write
        } else {
            StorageLayoutWrite::Disabled
        };
        self.stored_key_index.trace_id = on;
        self.stored_key_index.trace_id_write = trace_id_write;
        Ok(())
    }

    /// The tenant's clustering-key state, validated against this config's own
    /// `typed_attr_columns` (no columns when it is `None`), the list ingest
    /// resolves the key against. The base columns a server falls back to when
    /// the record declares none never satisfy a key column.
    ///
    /// An absent field 13 is [`ClusteringKeyState::NeverSet`], and a present one
    /// with no columns is [`ClusteringKeyState::Cleared`] whatever its bucket
    /// width. A present key with generation 0 is refused, and so is a set key with
    /// more than [`MAX_CLUSTERING_KEY_COLUMNS`] columns, a duplicate column, a
    /// column this config does not declare, or an unspecified or unknown bucket
    /// width, each with the matching [`StorageLayoutConfigError`].
    pub fn clustering_key(&self) -> Result<ClusteringKeyState, StorageLayoutConfigError> {
        match self.stored_clustering_key.as_ref() {
            None => Ok(ClusteringKeyState::NeverSet),
            Some(stored) => validate_clustering_key(stored, self.own_typed_columns()),
        }
    }

    /// This config's own declared typed attribute columns, empty when it
    /// declares none.
    fn own_typed_columns(&self) -> &[DeclaredTypedColumn] {
        self.typed_attr_columns.as_deref().unwrap_or(&[])
    }

    /// The stored clustering generation, 0 when the record carries no clustering
    /// key. Not validated: a generation is any `u64`.
    pub fn clustering_generation(&self) -> u64 {
        self.stored_clustering_key
            .as_ref()
            .map_or(0, |stored| stored.generation)
    }

    /// The tenant's bloom scope, [`BloomScope::All`] when the record carries
    /// none. An unknown stored value is refused with
    /// [`StorageLayoutConfigError::UnknownBloomScope`].
    pub fn bloom_scope(&self) -> Result<BloomScope, StorageLayoutConfigError> {
        let got = self.stored_bloom_scope.value;
        match sysproto::BloomScope::try_from(got) {
            Ok(sysproto::BloomScope::All) => Ok(BloomScope::All),
            Ok(sysproto::BloomScope::Undeclared) => Ok(BloomScope::Undeclared),
            Ok(sysproto::BloomScope::Text) => Ok(BloomScope::Text),
            Err(_) => Err(StorageLayoutConfigError::UnknownBloomScope { got }),
        }
    }

    /// Set the clustering key to `columns` (1 to [`MAX_CLUSTERING_KEY_COLUMNS`])
    /// and `bucket_width`, at the stored generation plus one: 1 when no key was
    /// ever set, `g + 1` when the key was last set or cleared at `g`.
    ///
    /// Every column must be in this config's own `typed_attr_columns`, not the
    /// tenant's base columns a server falls back to when the record declares
    /// none, since ingest resolves the key against the record's own list. No
    /// columns is refused with [`StorageLayoutConfigError::EmptyClusteringKey`],
    /// since removing a key is [`TenantConfig::clear_clustering_key`]; otherwise
    /// the key runs the same validation as the accessor. A stored generation of
    /// `u64::MAX` is refused with
    /// [`StorageLayoutConfigError::ClusteringGenerationExhausted`]. Then the call
    /// refuses with [`StorageLayoutConfigError::WriterCannotEmit`] unless `write`
    /// is [`StorageLayoutWrite::ReadersRolledOut`]. On any error the config is
    /// unchanged.
    pub fn set_clustering_key(
        &mut self,
        columns: Vec<String>,
        bucket_width: ClusteringBucketWidth,
        write: StorageLayoutWrite,
    ) -> Result<(), StorageLayoutConfigError> {
        if columns.is_empty() {
            return Err(StorageLayoutConfigError::EmptyClusteringKey);
        }
        let key = StoredClusteringKey {
            columns,
            bucket_width: bucket_width.to_proto() as i32,
            generation: self.next_clustering_generation()?,
            write,
        };
        validate_clustering_key(&key, self.own_typed_columns())?;
        check_opted_in("clustering_key", write)?;
        self.stored_clustering_key = Some(key);
        Ok(())
    }

    /// Clear the clustering key: field 13 stays present with no columns, an
    /// unspecified bucket width and the stored generation plus one, the higher
    /// generation that lets ADR-2135 decision 1 rank the clear above every
    /// earlier key. Refuses with
    /// [`StorageLayoutConfigError::ClusteringKeyNeverSet`] when no key was ever
    /// set, with [`StorageLayoutConfigError::ClusteringKeyAlreadyCleared`] when
    /// field 13 is present with no columns (a clear changes nothing there, so it
    /// takes no generation), and with
    /// [`StorageLayoutConfigError::ClusteringGenerationExhausted`] and
    /// [`StorageLayoutConfigError::WriterCannotEmit`] as
    /// [`TenantConfig::set_clustering_key`] does; on any error the config is
    /// unchanged.
    pub fn clear_clustering_key(
        &mut self,
        write: StorageLayoutWrite,
    ) -> Result<(), StorageLayoutConfigError> {
        match self.stored_clustering_key.as_ref() {
            None => return Err(StorageLayoutConfigError::ClusteringKeyNeverSet),
            Some(stored) if stored.columns.is_empty() => {
                return Err(StorageLayoutConfigError::ClusteringKeyAlreadyCleared {
                    generation: stored.generation,
                });
            }
            Some(_) => {}
        }
        let key = StoredClusteringKey {
            columns: Vec::new(),
            bucket_width: sysproto::ClusteringBucketWidth::Unspecified as i32,
            generation: self.next_clustering_generation()?,
            write,
        };
        check_opted_in("clustering_key", write)?;
        self.stored_clustering_key = Some(key);
        Ok(())
    }

    /// The generation the next set or clear stores: the stored one plus one.
    fn next_clustering_generation(&self) -> Result<u64, StorageLayoutConfigError> {
        let generation = self.clustering_generation();
        generation
            .checked_add(1)
            .ok_or(StorageLayoutConfigError::ClusteringGenerationExhausted { generation })
    }

    /// Set the bloom scope. A scope that differs from the stored one also
    /// increments the clustering generation and leaves the key's descriptor as
    /// it was, so one generation names one key and one scope (and, under
    /// [`BloomScope::Undeclared`], one declared column set, which
    /// [`set_tenant_config`] keeps by taking a generation itself): a set key keeps
    /// its columns and width, a cleared key stays cleared, and a key that was
    /// never set takes field 13 in the cleared form (no columns) at generation
    /// 1, since field 13 is where the generation lives. Setting the scope the
    /// config already carries changes nothing, the generation included.
    ///
    /// Refuses with [`StorageLayoutConfigError::WriterCannotEmit`] unless
    /// `write` is [`StorageLayoutWrite::ReadersRolledOut`], and with
    /// [`StorageLayoutConfigError::ClusteringGenerationExhausted`] when a change
    /// needs a generation above `u64::MAX`; on any error the config is
    /// unchanged. [`BloomScope::All`] is the proto zero value, which the record
    /// does not carry, so setting it removes field 14.
    pub fn set_bloom_scope(
        &mut self,
        scope: BloomScope,
        write: StorageLayoutWrite,
    ) -> Result<(), StorageLayoutConfigError> {
        check_opted_in("bloom_scope", write)?;
        let value = scope.to_proto() as i32;
        if value == self.stored_bloom_scope.value {
            return Ok(());
        }
        self.stored_clustering_key = Some(self.key_at_next_generation(write)?);
        self.stored_bloom_scope = StoredBloomScope {
            from_setter: true,
            ..StoredBloomScope::new(value, write)
        };
        Ok(())
    }

    /// Field 13 with the key's descriptor as it is at the next generation: a set
    /// key keeps its columns and width, a cleared key stays cleared, and a key
    /// that was never set takes the cleared form.
    fn key_at_next_generation(
        &self,
        write: StorageLayoutWrite,
    ) -> Result<StoredClusteringKey, StorageLayoutConfigError> {
        let generation = self.next_clustering_generation()?;
        Ok(match self.stored_clustering_key.clone() {
            Some(stored) => StoredClusteringKey {
                generation,
                write,
                ..stored
            },
            None => StoredClusteringKey {
                columns: Vec::new(),
                bucket_width: sysproto::ClusteringBucketWidth::Unspecified as i32,
                generation,
                write,
            },
        })
    }

    /// The config [`set_tenant_config`] writes in place of this one, when this
    /// one moves bloom coverage without a new clustering generation: under
    /// [`BloomScope::Undeclared`] the writer leaves out of the filter every
    /// string column whose name the record declares as a typed column of any
    /// type, so adding or removing a declared name at the stored generation
    /// changes the coverage that generation names. The returned config carries
    /// the key's descriptor at the next generation. `None` when the scope is not
    /// undeclared, when this config already takes a new generation, or when the
    /// declared names are the stored ones (a retype or a reorder keeps
    /// coverage). Called after the write gate, which checks key columns against
    /// the stored record only at the stored generation.
    fn with_coverage_generation(
        &self,
        stored: &TenantConfig,
    ) -> Result<Option<TenantConfig>, StorageLayoutConfigError> {
        let declared_names = |config: &TenantConfig| {
            config
                .own_typed_columns()
                .iter()
                .map(|column| column.key.clone())
                .collect::<std::collections::BTreeSet<_>>()
        };
        if self.stored_bloom_scope.value != sysproto::BloomScope::Undeclared as i32
            || self.clustering_generation() != stored.clustering_generation()
            || declared_names(self) == declared_names(stored)
        {
            return Ok(None);
        }
        let mut bumped = self.clone();
        bumped.stored_clustering_key =
            Some(self.key_at_next_generation(self.stored_bloom_scope.write)?);
        Ok(Some(bumped))
    }

    /// The format version [`build_record`] stamps for this config:
    /// [`TENANT_CONFIG_BODY_PATH_WRITER_VERSION`] when it carries a declared
    /// body path, else
    /// [`TENANT_CONFIG_KEY_INDEX_WRITER_VERSION`] when it carries a key-index
    /// column or `index_trace_id`, else
    /// [`TENANT_CONFIG_STORAGE_LAYOUT_WRITER_VERSION`] when it carries field 13
    /// or a nonzero field 14, else [`TENANT_CONFIG_FORMAT_VERSION`].
    fn record_format_version(&self) -> u32 {
        if self.stored_body_paths.is_set() {
            TENANT_CONFIG_BODY_PATH_WRITER_VERSION
        } else if self.stored_key_index.is_set() {
            TENANT_CONFIG_KEY_INDEX_WRITER_VERSION
        } else if self.stored_clustering_key.is_some() || self.stored_bloom_scope.is_set() {
            TENANT_CONFIG_STORAGE_LAYOUT_WRITER_VERSION
        } else {
            TENANT_CONFIG_FORMAT_VERSION
        }
    }

    /// The part of the [`set_tenant_config`] gate on fields 13 and 14 that
    /// needs no stored record, checked before any I/O: a carried value must have
    /// been produced under the opt-in.
    fn check_storage_layout_opted_in(&self) -> Result<(), StorageLayoutConfigError> {
        if let Some(stored) = self.stored_clustering_key.as_ref() {
            check_opted_in("clustering_key", stored.write)?;
        }
        if self.stored_bloom_scope.is_set() {
            check_opted_in("bloom_scope", self.stored_bloom_scope.write)?;
        }
        let key_index = &self.stored_key_index;
        if !key_index.columns.is_empty() {
            check_opted_in(KEY_INDEX_FIELD, key_index.columns_write)?;
        }
        if key_index.trace_id {
            check_opted_in(INDEX_TRACE_ID_FIELD, key_index.trace_id_write)?;
        }
        Ok(())
    }

    /// The rest of the [`set_tenant_config`] gate, checked against `stored`, the
    /// config decoded from the record being replaced (`None` when there is none).
    ///
    /// A bloom scope that differs from the stored one must have been produced
    /// by [`TenantConfig::set_bloom_scope`], so a config that carries no scope
    /// (the default `ALL`) while the stored record carries one is refused unless
    /// `set_bloom_scope(BloomScope::All)` produced it; a config built without
    /// reading the record would otherwise drop the stored scope. The clustering
    /// generation may not fall below the stored one, and at the stored
    /// generation the key must be the stored key and the scope the stored
    /// scope. When the key is the stored set key, the write may neither drop
    /// nor retype a typed attribute column it names: that changes the key's
    /// descriptor without a new generation (ADR-2135 decision 2). Then a
    /// carried key runs the setter's validation, shape and membership in this
    /// config's own `typed_attr_columns`, and a carried bloom scope must be
    /// known. The scope check trusts `from_setter`, so it holds for a config
    /// used for one write, against the record it was read from.
    fn check_storage_layout_writable(
        &self,
        stored: Option<&TenantConfig>,
    ) -> Result<(), StorageLayoutConfigError> {
        if let Some(stored_cfg) = stored {
            let stored_scope = stored_cfg.stored_bloom_scope.value;
            let proposed_scope = self.stored_bloom_scope.value;
            let scope_changed = proposed_scope != stored_scope;
            if scope_changed && !self.stored_bloom_scope.from_setter {
                return Err(StorageLayoutConfigError::BloomScopeChangedOutsideSetter {
                    stored: stored_scope,
                    proposed: proposed_scope,
                });
            }
            let stored_generation = stored_cfg.clustering_generation();
            let proposed = self.clustering_generation();
            if scope_changed && proposed == stored_generation {
                return Err(
                    StorageLayoutConfigError::BloomScopeChangedWithoutGeneration {
                        generation: proposed,
                    },
                );
            }
            if proposed < stored_generation {
                return Err(StorageLayoutConfigError::ClusteringGenerationRegressed {
                    stored: stored_generation,
                    proposed,
                });
            }
            if proposed == stored_generation
                && let (Some(new), Some(old)) = (
                    self.stored_clustering_key.as_ref(),
                    stored_cfg.stored_clustering_key.as_ref(),
                )
            {
                if new.columns != old.columns
                    || (!new.columns.is_empty() && new.bucket_width != old.bucket_width)
                {
                    return Err(
                        StorageLayoutConfigError::ClusteringKeyChangedWithoutGeneration {
                            generation: proposed,
                        },
                    );
                }
                // A column the stored record never declared is left to the
                // membership check below.
                for column in &old.columns {
                    let Some(from) = declared_type(stored_cfg.own_typed_columns(), column) else {
                        continue;
                    };
                    match declared_type(self.own_typed_columns(), column) {
                        None => {
                            return Err(StorageLayoutConfigError::ClusteringKeyColumnRemoved {
                                column: column.clone(),
                            });
                        }
                        Some(to) if to != from => {
                            return Err(StorageLayoutConfigError::ClusteringKeyColumnRetyped {
                                column: column.clone(),
                                from,
                                to,
                            });
                        }
                        Some(_) => {}
                    }
                }
            }
        }
        if let Some(key) = self.stored_clustering_key.as_ref() {
            validate_clustering_key(key, &self.record_typed_columns())?;
        }
        if self.stored_bloom_scope.is_set() {
            self.bloom_scope()?;
        }
        validate_key_index_columns(&self.stored_key_index.columns, self.own_typed_columns())?;
        Ok(())
    }
}

/// The one retention-window precedence shared by the catalog fold and the
/// retention sweep: the durable per-tenant [`TenantConfig::retention_ns`] wins
/// when the record is present and carries `Some`, otherwise
/// `default_retention_ns` -- the deployment-wide window the caller already
/// resolved from the CLI-derived config (the per-tenant override if set, else
/// the deployment default). An absent record (`None`) or one whose
/// `retention_ns` is unset both fall through to the default; a tenant with
/// neither resolves to `None` (no retention). The durable record wins over the
/// CLI per-tenant override when both are set. Stated once here so the fold and
/// the sweep never resolve different windows for the same tenant.
pub fn resolve_retention_window(
    tenant_config: Option<&TenantConfig>,
    default_retention_ns: Option<i64>,
) -> Option<i64> {
    tenant_config
        .and_then(|cfg| cfg.retention_ns)
        .or(default_retention_ns)
}

/// The tenant's effective declared typed attribute columns: the record's
/// [`TenantConfig::typed_attr_columns`] override, which never holds a declared
/// body path, when the record is present and
/// carries a `Some` list that passes [`validate_stored_typed_attr_columns`]
/// (including `Some(vec![])`, an override to no declared columns), otherwise
/// `base_columns`, which is the tenant's base columns as the server resolves
/// them (`TypedAttrColumnConfig::columns_for`: the tenant's
/// `--typed-attr-column-tenant` override when one is set, else the
/// process-wide `--typed-attr-column` default), not the process-wide default
/// alone.
///
/// A decodable list that fails validation falls back to `base_columns`, as the
/// server's declared-column overlay treats it like a failed read. The overlay
/// serves its last-good cached list when it has one; this stateless form has
/// none, so it serves the base columns.
pub fn resolve_declared_columns<'a>(
    tenant_config: Option<&'a TenantConfig>,
    base_columns: &'a [DeclaredTypedColumn],
) -> &'a [DeclaredTypedColumn] {
    match tenant_config.and_then(|cfg| cfg.typed_attr_columns.as_deref()) {
        Some(list) if validate_stored_typed_attr_columns(list).is_ok() => list,
        _ => base_columns,
    }
}

/// A typed config-record failure. Every variant is fatal to the touch that
/// raised it, the fail-closed-on-any-anomaly discipline `ProvisioningError` and
/// `KeyEpochError` follow. None warn and continue.
#[derive(Debug, thiserror::Error)]
pub enum TenantConfigError {
    #[error("object store error on config record {key:?}: {source}")]
    Store {
        key: String,
        #[source]
        source: StoreError,
    },
    #[error("config record {key:?} could not be decoded: {source}")]
    Decode {
        key: String,
        #[source]
        source: prost::DecodeError,
    },
    /// The record declares a version ABOVE the reader's ceiling: a newer writer
    /// produced it, and this build cannot know which fields it carries. Refused
    /// rather than misread. The remediation is to upgrade this binary, which is
    /// why this is a separate variant from
    /// [`TenantConfigError::VersionBelowFloor`] (a below-floor record is not a
    /// future format and upgrading fixes nothing).
    #[error(
        "config record {key:?} declares format_version {got}, above the highest version this build \
         reads ({ceiling}): a newer writer produced it, so refusing rather than misread it. \
         Upgrade this binary to one whose reader accepts version {got}"
    )]
    UnsupportedVersion { key: String, got: u32, ceiling: u32 },
    /// The record declares a version BELOW the reader's floor. Version 0 is the
    /// case that occurs in practice: an unstamped record from a writer that never
    /// set `format_version`. This is not a future format, so upgrading changes
    /// nothing; the record itself has to be migrated or rewritten by a writer of
    /// a supported version.
    #[error(
        "config record {key:?} declares format_version {got}, below the lowest version this build \
         reads ({floor}): the record is unstamped or predates the supported floor, not a future \
         format. Refusing rather than admit a record no supported writer produced"
    )]
    VersionBelowFloor { key: String, got: u32, floor: u32 },
    /// [`set_tenant_config`] read a record declaring a version this build's writer
    /// cannot reproduce (> [`TENANT_CONFIG_BODY_PATH_WRITER_VERSION`]). The whole-record
    /// CAS-replace rebuilds the body from this build's field set, so a field a
    /// newer writer added would be silently dropped; the write is refused and
    /// nothing is persisted (ADR-0066 decision 5). Checked before the decode
    /// gate, so the diagnostic on the write path names the rewrite hazard rather
    /// than the read ceiling.
    #[error(
        "config record {key:?} declares format_version {got}, newer than this build's writer \
         version {TENANT_CONFIG_BODY_PATH_WRITER_VERSION}: refusing to rewrite it whole and \
         strip fields this \
         build does not model (ADR-0066 decision 5)"
    )]
    RefusingToRewriteNewerRecord { key: String, got: u32 },
    #[error(
        "config record {key:?} is misfiled: it records {field} {actual}, but the key it was read \
         under expects {expected}"
    )]
    CorruptRecord {
        key: String,
        field: &'static str,
        expected: String,
        actual: String,
    },
    /// The record's `lifecycle_state` is the `UNSPECIFIED` sentinel or an unknown
    /// value. A written record always names a real state; refusing fail-closed
    /// rather than guessing a default keeps a corrupt record from silently
    /// admitting or refusing a tenant.
    #[error(
        "config record {key:?} has an invalid lifecycle_state {got}: a written record must name \
         active, suspended, or offboarding (ADR-0066 decision 6)"
    )]
    InvalidLifecycleState { key: String, got: i32 },
    /// A concurrent write moved the record's version between this write's read and
    /// its `CasVersion` swap (or created it between a not-found read and the
    /// `CreateIfAbsent`). The loser re-reads rather than silently overwriting the
    /// winner (the `set_gc_config` / `append_generation` CAS-conflict pattern).
    #[error(
        "a concurrent write changed config record {key:?} since this one read it (CAS precondition \
         failed): re-read and retry rather than overwrite the other write"
    )]
    CasConflict { key: String },
    /// A stored typed-attribute column carries the `UNSPECIFIED` type sentinel or
    /// an unknown value. A written column always names a real type; refusing
    /// fail-closed rather than guessing keeps a corrupt record from silently
    /// resolving a column to the wrong type (ADR-0090 decision 1).
    #[error(
        "config record {key:?} has a typed_attr_column with an invalid type {got}: a written \
         column must name str, i64, bool, or bytes (ADR-0090 decision 1)"
    )]
    InvalidTypedAttrColumnType { key: String, got: i32 },
    /// A [`set_tenant_config`] write carried a typed-attribute-column declaration
    /// that failed operator-input validation (ADR-0090 decision 1). Caught before
    /// the durable write, so an invalid declaration never persists.
    #[error("config record {key:?} has an invalid typed_attr_columns declaration: {source}")]
    InvalidTypedAttrColumns {
        key: String,
        #[source]
        source: TypedAttrColumnError,
    },
    /// A [`set_tenant_config`] write carried a clustering key or bloom scope that
    /// this build's writer cannot emit or that fails validation (ADR-2135).
    /// Caught before the durable write, so nothing persists.
    #[error("config record {key:?} cannot be written with this storage layout config: {source}")]
    InvalidStorageLayoutConfig {
        key: String,
        #[source]
        source: StorageLayoutConfigError,
    },
    /// A [`set_tenant_config`] write carried a declared body path that fails
    /// validation or was not produced under the opt-in (ADR-5699), or declared
    /// an attribute column whose key is a body path's SQL column name. Caught
    /// before the durable write, so nothing persists.
    #[error("config record {key:?} cannot be written with these declared body paths: {source}")]
    InvalidBodyPaths {
        key: String,
        #[source]
        source: BodyPathError,
    },
}

impl TenantConfigError {
    fn store(key: &str, source: StoreError) -> Self {
        TenantConfigError::Store {
            key: key.to_string(),
            source,
        }
    }
}

/// Classify a record's declared `format_version` against a closed supported read
/// interval `min_read_version..=max_read_version` (ADR-0066 decision 4). The one
/// gate every reader of this record goes through.
///
/// Below the floor and above the ceiling are separate errors because the
/// remediation is opposite: an above-ceiling record needs a newer binary, a
/// below-floor record needs the record migrated and would not be helped by any
/// upgrade.
///
/// The bounds are parameters rather than direct reads of the two constants so a
/// test can instantiate the gate another release of this code carries. Under
/// readers-before-writers sequencing two adjacent releases hold different bounds
/// over this same gate, and reproducing an older binary's refusal is exactly what
/// proves the version bump fails closed instead of stripping fields.
fn check_read_version(
    format_version: u32,
    min_read_version: u32,
    max_read_version: u32,
    key: &str,
) -> Result<(), TenantConfigError> {
    if format_version < min_read_version {
        return Err(TenantConfigError::VersionBelowFloor {
            key: key.to_string(),
            got: format_version,
            floor: min_read_version,
        });
    }
    if format_version > max_read_version {
        return Err(TenantConfigError::UnsupportedVersion {
            key: key.to_string(),
            got: format_version,
            ceiling: max_read_version,
        });
    }
    Ok(())
}

/// Decode a proto record into the domain [`TenantConfig`], validating the
/// version, the (tenant) misfile guard, and the lifecycle state fail-closed. A
/// record from a future format, one misfiled under the wrong tenant's `config`
/// key, or one carrying an invalid lifecycle state is refused rather than read as
/// this tenant's config.
fn decode_record(
    record: &sysproto::TenantConfigRecord,
    key: &str,
    tenant_hash: &TenantHash,
) -> Result<TenantConfig, TenantConfigError> {
    check_read_version(
        record.format_version,
        TENANT_CONFIG_MIN_READ_VERSION,
        TENANT_CONFIG_MAX_READ_VERSION,
        key,
    )?;
    if record.tenant_hash.as_slice() != tenant_hash.0.as_slice() {
        return Err(TenantConfigError::CorruptRecord {
            key: key.to_string(),
            field: "tenant_hash",
            expected: tenant_hash.to_hex(),
            actual: hex::encode(&record.tenant_hash),
        });
    }
    let lifecycle_state = TenantLifecycleState::from_proto_i32(record.lifecycle_state).ok_or(
        TenantConfigError::InvalidLifecycleState {
            key: key.to_string(),
            got: record.lifecycle_state,
        },
    )?;
    let mut ignored_attr_columns = IgnoredAttrColumns::default();
    let typed_attr_columns = match record.typed_attr_columns.as_ref() {
        None => None,
        Some(config) => {
            let mut columns = Vec::with_capacity(config.columns.len());
            for (position, col) in config.columns.iter().enumerate() {
                let ty = DeclaredColumnType::from_proto_i32(col.r#type).ok_or(
                    TenantConfigError::InvalidTypedAttrColumnType {
                        key: key.to_string(),
                        got: col.r#type,
                    },
                )?;
                let column = DeclaredTypedColumn {
                    key: col.key.clone(),
                    ty,
                };
                if is_body_column_name(&column.key) {
                    tracing::warn!(
                        tenant = %tenant_hash.to_hex(),
                        attribute_key = %column.key,
                        "a stored typed attribute column has a key under the prefix reserved for \
                         body path columns; it is ignored and resolves to no column (ADR-5699)"
                    );
                    ignored_attr_columns.columns.push((position, column));
                } else {
                    columns.push(column);
                }
            }
            Some(columns)
        }
    };
    Ok(TenantConfig {
        lifecycle_state,
        max_active_series: record.max_active_series,
        max_active_streams: record.max_active_streams,
        max_ingest_byte_rate: record.max_ingest_byte_rate,
        max_series_creation_rate: record.max_series_creation_rate,
        retention_ns: record.retention_ns,
        indexed_fields: record.indexed_fields.as_ref().map(|c| c.fields.clone()),
        typed_attr_columns,
        // Carried unvalidated: an invalid stored key or scope fails only its
        // accessor, never the decode every other reader of this record relies on.
        stored_clustering_key: record.clustering_key.as_ref().map(|k| StoredClusteringKey {
            columns: k.columns.clone(),
            bucket_width: k.bucket_width,
            generation: k.generation,
            write: decoded_write(record.format_version),
        }),
        stored_bloom_scope: StoredBloomScope::new(
            record.bloom_scope,
            decoded_write(record.format_version),
        ),
        stored_key_index: decode_key_index(record),
        // Unvalidated too: an unusable list fails only its accessor.
        stored_body_paths: StoredBodyPaths::new(
            record
                .body_path_columns
                .iter()
                .map(|column| StoredBodyPath {
                    path: column.path.clone(),
                    ty: column.r#type,
                    name: column.name.clone(),
                })
                .collect(),
            decoded_write_at(
                record.format_version,
                TENANT_CONFIG_BODY_PATH_WRITER_VERSION,
            ),
        ),
        ignored_attr_columns,
    })
}

/// The key-index declaration a record carries, unvalidated, each part carrying
/// the opt-in only when the record is version 4 or above, so a lower record
/// that carries one is refused on rewrite. The flag of a column in
/// [`TenantConfig::ignored_attr_columns`] is dropped: a declaration that
/// resolves to no column has nothing to index.
fn decode_key_index(record: &sysproto::TenantConfigRecord) -> StoredKeyIndex {
    let write = decoded_write_at(
        record.format_version,
        TENANT_CONFIG_KEY_INDEX_WRITER_VERSION,
    );
    let columns: std::collections::BTreeSet<String> = record
        .typed_attr_columns
        .iter()
        .flat_map(|config| config.columns.iter())
        .filter(|column| column.key_index && !is_body_column_name(&column.key))
        .map(|column| column.key.clone())
        .collect();
    let columns_write = if columns.is_empty() {
        StorageLayoutWrite::Disabled
    } else {
        write
    };
    let trace_id_write = if record.index_trace_id {
        write
    } else {
        StorageLayoutWrite::Disabled
    };
    StoredKeyIndex {
        columns,
        columns_write,
        trace_id: record.index_trace_id,
        trace_id_write,
    }
}

/// Build the proto record to persist for a tenant's config.
fn build_record(
    tenant_hash: &TenantHash,
    config: &TenantConfig,
    created_unix_ns: i64,
    updated_unix_ns: i64,
) -> sysproto::TenantConfigRecord {
    sysproto::TenantConfigRecord {
        format_version: config.record_format_version(),
        tenant_hash: tenant_hash.0.to_vec(),
        lifecycle_state: config.lifecycle_state.to_proto() as i32,
        max_active_series: config.max_active_series,
        max_active_streams: config.max_active_streams,
        max_ingest_byte_rate: config.max_ingest_byte_rate,
        max_series_creation_rate: config.max_series_creation_rate,
        retention_ns: config.retention_ns,
        indexed_fields: config
            .indexed_fields
            .as_ref()
            .map(|fields| sysproto::IndexedFieldConfig {
                fields: fields.clone(),
            }),
        typed_attr_columns: config.typed_attr_columns.as_ref().map(|columns| {
            let mut columns: Vec<sysproto::TypedAttrColumn> = columns
                .iter()
                .map(|col| sysproto::TypedAttrColumn {
                    key: col.key.clone(),
                    r#type: col.ty.to_proto() as i32,
                    key_index: config.stored_key_index.columns.contains(&col.key),
                })
                .collect();
            for (position, col) in &config.ignored_attr_columns.columns {
                columns.insert(
                    (*position).min(columns.len()),
                    sysproto::TypedAttrColumn {
                        key: col.key.clone(),
                        r#type: col.ty.to_proto() as i32,
                        key_index: false,
                    },
                );
            }
            sysproto::TypedAttrColumnConfig { columns }
        }),
        created_unix_ns,
        updated_unix_ns,
        clustering_key: config.stored_clustering_key.as_ref().map(|k| {
            sysproto::ClusteringKeyConfig {
                columns: k.columns.clone(),
                bucket_width: k.bucket_width,
                generation: k.generation,
            }
        }),
        bloom_scope: config.stored_bloom_scope.value,
        index_trace_id: config.stored_key_index.trace_id,
        body_path_columns: config
            .stored_body_paths
            .entries
            .iter()
            .map(|stored| sysproto::BodyPathColumn {
                path: stored.path.clone(),
                r#type: stored.ty,
                name: stored.name.clone(),
            })
            .collect(),
    }
}

/// Read a tenant's config record, returning the decoded config and the store
/// version needed for a later `CasVersion` swap. `Ok(None)` when no record
/// exists: absence means "no per-tenant overrides; the tenant runs on the
/// deployment defaults", a valid state, not an error. A present record is fully
/// version/misfile/lifecycle-checked, so a corrupt or misfiled record fails
/// closed rather than being read as this tenant's config.
pub async fn read_config(
    store: &dyn ObjectStoreBackend,
    tenant_hash: &TenantHash,
) -> Result<Option<(TenantConfig, Version)>, TenantConfigError> {
    let key = config_key(tenant_hash);
    match store.get(&key, GetRange::Full).await {
        Ok(outcome) => {
            let record =
                sysproto::TenantConfigRecord::decode(outcome.data.as_ref()).map_err(|source| {
                    TenantConfigError::Decode {
                        key: key.clone(),
                        source,
                    }
                })?;
            let config = decode_record(&record, &key, tenant_hash)?;
            Ok(Some((config, outcome.version)))
        }
        Err(StoreError::NotFound) => Ok(None),
        Err(err) => Err(TenantConfigError::store(&key, err)),
    }
}

/// Read a tenant's config, dropping the store version. The convenience form for
/// a caller that only needs the values (the refresh loop's read), not a version
/// to swap against. `Ok(None)` is the no-overrides case, identical to
/// [`read_config`].
pub async fn read_config_values(
    store: &dyn ObjectStoreBackend,
    tenant_hash: &TenantHash,
) -> Result<Option<TenantConfig>, TenantConfigError> {
    Ok(read_config(store, tenant_hash).await?.map(|(c, _v)| c))
}

/// The result of a [`set_tenant_config`] write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOutcome {
    /// No record existed and one was created with `CreateIfAbsent`.
    Created,
    /// A record existed and was swapped in place under `CasVersion`.
    Updated,
}

/// Write a tenant's config, whole-record CAS-replace (ADR-0066 decision 6,
/// mirroring `set_gc_config`). The single legal mutation of the record: it reads
/// the current record and its version, then swaps in the new values under
/// `PutMode::CasVersion`, so a concurrent write is a
/// [`TenantConfigError::CasConflict`], never a silent overwrite. On a tenant with
/// no record yet it creates one with `CreateIfAbsent` (a concurrent creator
/// winning that race is also a `CasConflict`, since this call's read observed no
/// object).
///
/// `now_ns` is stamped as `updated_unix_ns`, and as `created_unix_ns` too when
/// the record is first created; on an update the existing `created_unix_ns` is
/// carried through verbatim.
///
/// The record is stamped [`TENANT_CONFIG_FORMAT_VERSION`] unless `config`
/// carries a clustering key or a non-default bloom scope, which stamps
/// [`TENANT_CONFIG_STORAGE_LAYOUT_WRITER_VERSION`]. Either field is refused with
/// [`StorageLayoutConfigError::WriterCannotEmit`], before any I/O, unless it was
/// produced under [`StorageLayoutWrite::ReadersRolledOut`] (by a setter, or by
/// decoding a version-3 record); the error names that setter. Against the
/// record being replaced, a bloom scope that differs from the stored one must
/// come from [`TenantConfig::set_bloom_scope`] (so a config that carries no
/// scope while the record carries one is refused unless
/// `set_bloom_scope(BloomScope::All)` produced it), the clustering generation
/// may not regress, neither the key nor the scope may change without a new
/// generation, and a typed attribute column the current key names may be
/// neither removed nor retyped; a carried key must also pass the setter's
/// validation against `config`'s own `typed_attr_columns`. Each refusal is a
/// [`TenantConfigError::InvalidStorageLayoutConfig`] and writes nothing.
///
/// A config carrying a key-index column or `index_trace_id` stamps
/// [`TENANT_CONFIG_KEY_INDEX_WRITER_VERSION`] instead, and each is refused the
/// same way unless produced under the opt-in (by
/// [`TenantConfig::set_key_index_columns`] or
/// [`TenantConfig::set_index_trace_id`], or by decoding a version-4 record). A
/// key-index column must be one of `config`'s own `typed_attr_columns`,
/// declared i64, str or bytes: a bool column is refused with
/// [`StorageLayoutConfigError::KeyIndexIneligibleType`] naming it.
///
/// A config carrying a declared body path stamps
/// [`TENANT_CONFIG_BODY_PATH_WRITER_VERSION`], refused with
/// [`TenantConfigError::InvalidBodyPaths`] unless produced under the opt-in (by
/// [`TenantConfig::set_body_paths`] or by decoding a version-5 record). A
/// `config` whose body paths no setter changed is written with the body paths
/// of the record it replaces, so a writer of another field neither drops nor
/// restores one, whatever it read. A body path's SQL column name may not be the
/// key of one of `config`'s own `typed_attr_columns`, whichever of the two the
/// write adds.
///
/// Under [`BloomScope::Undeclared`], a write at the stored clustering generation
/// that changes the set of declared typed column names is written at the next
/// generation, with the key's descriptor unchanged, since the declared names
/// decide which string columns the bloom filter covers; so a generation names
/// one key, one scope and, under undeclared, one declared column set.
///
/// The read here is this call's own, so a record that moved after the caller
/// read `config` is overwritten (the gate above still applies to it). A caller
/// that read `config` with [`read_config`] and must not overwrite a write in
/// between uses [`TenantConfig::write_if_unchanged`].
pub async fn set_tenant_config(
    store: &dyn ObjectStoreBackend,
    tenant_hash: &TenantHash,
    config: &TenantConfig,
    now_ns: i64,
) -> Result<SetOutcome, TenantConfigError> {
    write_config(
        store,
        tenant_hash,
        config,
        now_ns,
        ReadExpectation::Unchecked,
    )
    .await
}

impl TenantConfig {
    /// [`set_tenant_config`], refused unless the record is still the one this
    /// config was read from: `read_version` is the version [`read_config`]
    /// returned with it, `None` when it returned no record. A record written,
    /// created or deleted since is a [`TenantConfigError::CasConflict`], whose
    /// message says to re-read and retry, and nothing is written.
    pub async fn write_if_unchanged(
        &self,
        store: &dyn ObjectStoreBackend,
        tenant_hash: &TenantHash,
        read_version: Option<&Version>,
        now_ns: i64,
    ) -> Result<SetOutcome, TenantConfigError> {
        let expectation = match read_version {
            Some(version) => ReadExpectation::At(version),
            None => ReadExpectation::Absent,
        };
        write_config(store, tenant_hash, self, now_ns, expectation).await
    }
}

/// Which record a [`write_config`] call may replace.
#[derive(Clone, Copy)]
enum ReadExpectation<'a> {
    /// Whatever record the write's own read finds.
    Unchecked,
    /// No record: the caller's read found none.
    Absent,
    /// The record at this version, the one the caller read.
    At(&'a Version),
}

/// Refuse a declared key starting with [`RESERVED_COLUMN_PREFIX`] unless the
/// record being replaced already declares a column with that key, so a
/// read-modify-write over a record stored before the rule still succeeds. The
/// match is by key alone: such a write may change the stored column's type,
/// but it cannot add a reserved name.
fn refuse_new_reserved_keys(
    config: &TenantConfig,
    existing: Option<&TenantConfig>,
) -> Result<(), TypedAttrColumnError> {
    let Some(columns) = config.typed_attr_columns.as_deref() else {
        return Ok(());
    };
    let stored = existing
        .and_then(|cfg| cfg.typed_attr_columns.as_deref())
        .unwrap_or_default();
    check_typed_attr_columns(columns, |key| stored.iter().any(|col| col.key == key))
}

async fn write_config(
    store: &dyn ObjectStoreBackend,
    tenant_hash: &TenantHash,
    config: &TenantConfig,
    now_ns: i64,
    expectation: ReadExpectation<'_>,
) -> Result<SetOutcome, TenantConfigError> {
    let key = config_key(tenant_hash);

    // Validate the operator-provided declared-column list before any durable
    // write (ADR-0090 decision 1: "any durable write" rejects an empty key, a
    // duplicate, a conflicting type, or a fixed-column collision). Decode never
    // re-runs this; it is the write-time operator-input gate. The
    // reserved-prefix rule needs the record being replaced, so it runs below.
    let invalid_columns = |source| TenantConfigError::InvalidTypedAttrColumns {
        key: key.clone(),
        source,
    };
    if let Some(columns) = config.typed_attr_columns.as_ref() {
        validate_stored_typed_attr_columns(columns).map_err(invalid_columns)?;
    }
    let storage_layout_error = |source| TenantConfigError::InvalidStorageLayoutConfig {
        key: key.clone(),
        source,
    };
    config
        .check_storage_layout_opted_in()
        .map_err(storage_layout_error)?;
    let body_path_error = |source| TenantConfigError::InvalidBodyPaths {
        key: key.clone(),
        source,
    };
    config
        .stored_body_paths
        .check_opted_in()
        .map_err(body_path_error)?;

    match store.get(&key, GetRange::Full).await {
        Ok(outcome) => {
            match expectation {
                ReadExpectation::Unchecked => {}
                ReadExpectation::At(version) if *version == outcome.version => {}
                ReadExpectation::Absent | ReadExpectation::At(_) => {
                    return Err(TenantConfigError::CasConflict { key });
                }
            }
            // A record exists. Decode it only to carry its created_unix_ns
            // through (and to fail closed on a misfiled/future record rather than
            // overwrite one that is not this tenant's), then swap under
            // CasVersion.
            let existing =
                sysproto::TenantConfigRecord::decode(outcome.data.as_ref()).map_err(|source| {
                    TenantConfigError::Decode {
                        key: key.clone(),
                        source,
                    }
                })?;
            // Rewrite refusal (ADR-0066 decision 5): the CAS-replace below rebuilds
            // the body from this build's field set. A record a newer writer wrote
            // (version above the highest this build writes) may carry a field this
            // build does not model, which the rebuild would strip. Nothing is
            // written.
            //
            // Checked BEFORE decode_record, whose ceiling is the read ceiling: on
            // a write path the operator needs to hear that nothing was persisted
            // and why, not that the record could not be read.
            if existing.format_version > TENANT_CONFIG_BODY_PATH_WRITER_VERSION {
                return Err(TenantConfigError::RefusingToRewriteNewerRecord {
                    key,
                    got: existing.format_version,
                });
            }
            // Guard version and misfile before writing back: set_tenant_config
            // persists the record, so trusting a misfiled or below-floor read
            // would durably corrupt it.
            let existing_config = decode_record(&existing, &key, tenant_hash)?;
            let carried = config.with_record_body_paths(&existing_config);
            let config = carried.as_ref().unwrap_or(config);
            refuse_new_reserved_keys(config, Some(&existing_config)).map_err(invalid_columns)?;
            config
                .check_storage_layout_writable(Some(&existing_config))
                .map_err(storage_layout_error)?;
            config
                .check_body_paths_writable(Some(&existing_config))
                .map_err(body_path_error)?;
            let bumped = config
                .with_coverage_generation(&existing_config)
                .map_err(storage_layout_error)?;
            let config = bumped.as_ref().unwrap_or(config);
            let created_unix_ns = existing.created_unix_ns;
            let record = build_record(tenant_hash, config, created_unix_ns, now_ns);
            match store
                .put(
                    &key,
                    record.encode_to_vec().into(),
                    PutOptions {
                        mode: PutMode::CasVersion(outcome.version),
                        checksum: None,
                    },
                )
                .await
            {
                Ok(_) => Ok(SetOutcome::Updated),
                Err(StoreError::PreconditionFailed) => Err(TenantConfigError::CasConflict { key }),
                Err(err) => Err(TenantConfigError::store(&key, err)),
            }
        }
        Err(StoreError::NotFound) => {
            if let ReadExpectation::At(_) = expectation {
                return Err(TenantConfigError::CasConflict { key });
            }
            refuse_new_reserved_keys(config, None).map_err(invalid_columns)?;
            config
                .check_storage_layout_writable(None)
                .map_err(storage_layout_error)?;
            config
                .check_body_paths_writable(None)
                .map_err(body_path_error)?;
            let record = build_record(tenant_hash, config, now_ns, now_ns);
            match store
                .put(
                    &key,
                    record.encode_to_vec().into(),
                    PutOptions::create_if_absent(),
                )
                .await
            {
                Ok(_) => Ok(SetOutcome::Created),
                Err(StoreError::AlreadyExists) => Err(TenantConfigError::CasConflict { key }),
                Err(err) => Err(TenantConfigError::store(&key, err)),
            }
        }
        Err(err) => Err(TenantConfigError::store(&key, err)),
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod body_path_tests;

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use ravel_object_store::fault::{FaultPlan, FaultStore, Op, Rule, ScriptedFault};
    use ravel_object_store::memory::MemoryStore;
    use std::sync::Arc;

    fn tenant() -> TenantHash {
        TenantHash([0x11u8; 16])
    }

    fn mem() -> Arc<dyn ObjectStoreBackend> {
        Arc::new(MemoryStore::new())
    }

    /// A config exercising every field: a non-default lifecycle, every optional
    /// override present, and a non-empty indexed-field list.
    fn full_config() -> TenantConfig {
        TenantConfig {
            lifecycle_state: TenantLifecycleState::Suspended,
            max_active_series: Some(1_000_000),
            max_active_streams: Some(2_000),
            max_ingest_byte_rate: Some(5_000_000),
            max_series_creation_rate: Some(100),
            retention_ns: Some(72 * 3_600_000_000_000),
            indexed_fields: Some(vec!["service.name".into(), "http.route".into()]),
            typed_attr_columns: Some(vec![
                DeclaredTypedColumn {
                    key: "http.status_code".into(),
                    ty: DeclaredColumnType::I64,
                },
                DeclaredTypedColumn {
                    key: "k8s.namespace.name".into(),
                    ty: DeclaredColumnType::Str,
                },
                DeclaredTypedColumn {
                    key: "error".into(),
                    ty: DeclaredColumnType::Bool,
                },
            ]),
            stored_clustering_key: None,
            stored_bloom_scope: StoredBloomScope::default(),
            stored_key_index: StoredKeyIndex::default(),
            stored_body_paths: StoredBodyPaths::default(),
            ignored_attr_columns: IgnoredAttrColumns::default(),
        }
    }

    #[test]
    fn config_key_is_tenant_scoped() {
        assert_eq!(
            config_key(&tenant()),
            format!("t/{}/config", tenant().to_hex()),
            "the key is tenant-scoped, not per-signal or bucket-root"
        );
    }

    /// A full config round-trips through the store byte-for-byte on the domain
    /// values: every override, the lifecycle state, and the indexed-field list
    /// read back exactly as written.
    #[tokio::test]
    async fn full_config_round_trips() {
        let store = mem();
        let cfg = full_config();
        let outcome = set_tenant_config(store.as_ref(), &tenant(), &cfg, 1_000)
            .await
            .expect("first write creates the record");
        assert_eq!(outcome, SetOutcome::Created);

        let (read, _version) = read_config(store.as_ref(), &tenant())
            .await
            .expect("read")
            .expect("record present");
        assert_eq!(read, cfg, "every field round-trips unchanged");
    }

    /// The minimal config (only a lifecycle state, every override absent)
    /// round-trips with all overrides `None`, distinct from a present-but-empty
    /// override.
    #[tokio::test]
    async fn minimal_config_round_trips_with_absent_overrides() {
        let store = mem();
        let cfg = TenantConfig::new(TenantLifecycleState::Active);
        set_tenant_config(store.as_ref(), &tenant(), &cfg, 1_000)
            .await
            .expect("create");
        let (read, _v) = read_config(store.as_ref(), &tenant())
            .await
            .expect("read")
            .expect("present");
        assert_eq!(read, cfg);
        assert!(read.max_active_series.is_none());
        assert!(read.indexed_fields.is_none(), "absent, not empty");
    }

    /// A present-but-empty indexed-field override ("override to no indexed
    /// fields") is distinct from an absent one ("use the deployment default") and
    /// round-trips as `Some(vec![])`, not `None`.
    #[tokio::test]
    async fn empty_indexed_fields_override_is_distinct_from_absent() {
        let store = mem();
        let cfg = TenantConfig {
            indexed_fields: Some(vec![]),
            ..TenantConfig::new(TenantLifecycleState::Active)
        };
        set_tenant_config(store.as_ref(), &tenant(), &cfg, 1)
            .await
            .expect("create");
        let (read, _v) = read_config(store.as_ref(), &tenant())
            .await
            .expect("read")
            .expect("present");
        assert_eq!(
            read.indexed_fields,
            Some(vec![]),
            "present-but-empty override must not decode as absent"
        );
    }

    /// An absent record is `Ok(None)`, not an error: the tenant runs on
    /// deployment defaults.
    #[tokio::test]
    async fn read_absent_record_is_none_not_error() {
        let store = mem();
        let got = read_config_values(store.as_ref(), &tenant())
            .await
            .expect("an absent record is not an error");
        assert!(got.is_none(), "no per-tenant overrides configured");
    }

    /// A second write updates in place under CasVersion, carrying the original
    /// created_unix_ns through and stamping a new updated_unix_ns.
    #[tokio::test]
    async fn second_write_updates_in_place_and_preserves_created_ts() {
        let store = mem();
        set_tenant_config(
            store.as_ref(),
            &tenant(),
            &TenantConfig::new(TenantLifecycleState::Active),
            1_000,
        )
        .await
        .expect("create");

        let updated = TenantConfig::new(TenantLifecycleState::Offboarding);
        let outcome = set_tenant_config(store.as_ref(), &tenant(), &updated, 2_000)
            .await
            .expect("update");
        assert_eq!(outcome, SetOutcome::Updated);

        let (read, _v) = read_config(store.as_ref(), &tenant())
            .await
            .expect("read")
            .expect("present");
        assert_eq!(read.lifecycle_state, TenantLifecycleState::Offboarding);

        // created_unix_ns is preserved (the first write's), updated_unix_ns is
        // the second write's. Inspect the raw proto to check the timestamps.
        let raw = store
            .get(&config_key(&tenant()), GetRange::Full)
            .await
            .expect("get");
        let proto =
            sysproto::TenantConfigRecord::decode(raw.data.as_ref()).expect("decode raw record");
        assert_eq!(proto.created_unix_ns, 1_000, "created_unix_ns preserved");
        assert_eq!(proto.updated_unix_ns, 2_000, "updated_unix_ns refreshed");
    }

    /// A concurrent update racing the same tenant: the first CAS wins, the
    /// second reads the same version and its stale CAS write is rejected as a
    /// typed `CasConflict`, never silently overwriting the winner. Proven with
    /// `FaultStore` turning the loser's CAS `put` into a `PreconditionFailed`,
    /// exactly what a concurrent update that moved the version would cause.
    #[tokio::test]
    async fn cas_conflict_on_concurrent_update() {
        let inner = MemoryStore::new();
        // Seed an existing record so set_tenant_config takes the CasVersion path.
        let seed = build_record(
            &tenant(),
            &TenantConfig::new(TenantLifecycleState::Active),
            1,
            1,
        );
        inner
            .put(
                &config_key(&tenant()),
                seed.encode_to_vec().into(),
                PutOptions {
                    mode: PutMode::Overwrite,
                    checksum: None,
                },
            )
            .await
            .expect("seed record");

        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::FailedConditionalWrite).with_key_contains("/config"),
        );
        let store = FaultStore::new(inner, plan);

        let err = set_tenant_config(
            &store,
            &tenant(),
            &TenantConfig::new(TenantLifecycleState::Suspended),
            2,
        )
        .await
        .expect_err("a CAS precondition failure must surface as a typed conflict");
        assert!(
            matches!(err, TenantConfigError::CasConflict { .. }),
            "got: {err}"
        );
        assert_eq!(
            store.fault_count(
                Op::Put,
                ravel_object_store::fault::FaultKind::FailedConditionalWrite
            ),
            1,
            "the injected precondition failure must have fired"
        );
    }

    /// A concurrent create race: two writers both see no record, one wins the
    /// CreateIfAbsent, the loser's CreateIfAbsent returns AlreadyExists and
    /// surfaces as a typed conflict, never a silent overwrite.
    #[tokio::test]
    async fn cas_conflict_on_concurrent_create() {
        let inner = MemoryStore::new();
        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::FailedConditionalWrite).with_key_contains("/config"),
        );
        let store = FaultStore::new(inner, plan);
        let err = set_tenant_config(
            &store,
            &tenant(),
            &TenantConfig::new(TenantLifecycleState::Active),
            1,
        )
        .await
        .expect_err("a losing CreateIfAbsent race must surface as a typed conflict");
        assert!(
            matches!(err, TenantConfigError::CasConflict { .. }),
            "got: {err}"
        );
    }

    /// A record misfiled under another tenant's `config` key is refused rather
    /// than read as this tenant's config.
    #[tokio::test]
    async fn read_rejects_misfiled_tenant() {
        let store = mem();
        let other = TenantHash([0xEE; 16]);
        let body = build_record(
            &other,
            &TenantConfig::new(TenantLifecycleState::Active),
            0,
            0,
        )
        .encode_to_vec();
        // Write `other`'s record under `tenant()`'s key: a misfile.
        store
            .put(&config_key(&tenant()), body.into(), PutOptions::default())
            .await
            .expect("put misfiled record");
        let err = read_config(store.as_ref(), &tenant())
            .await
            .expect_err("a record for a different tenant must be refused");
        assert!(matches!(
            err,
            TenantConfigError::CorruptRecord {
                field: "tenant_hash",
                ..
            }
        ));
    }

    /// A record past the supported read set (version 4, above
    /// TENANT_CONFIG_MAX_READ_VERSION) is refused rather than misread. Version 3
    /// is inside the set and accepted (see
    /// reader_accepts_versions_one_to_three_and_refuses_zero_and_four).
    #[tokio::test]
    async fn read_rejects_future_format_version() {
        let store = mem();
        let mut record = build_record(
            &tenant(),
            &TenantConfig::new(TenantLifecycleState::Active),
            0,
            0,
        );
        record.format_version = TENANT_CONFIG_MAX_READ_VERSION + 1;
        store
            .put(
                &config_key(&tenant()),
                record.encode_to_vec().into(),
                PutOptions::default(),
            )
            .await
            .expect("put future record");
        let err = read_config(store.as_ref(), &tenant())
            .await
            .expect_err("a future format_version must be refused");
        assert!(matches!(err, TenantConfigError::UnsupportedVersion { .. }));
    }

    /// The read-side supported set is exactly {1, 2, 3, 4, 5}, a set with a floor
    /// and a ceiling: version-1 to -5 records all read back through
    /// `read_config`; both a version-0 record (below the floor: an unstamped
    /// record from a writer that never set format_version) and a version-6 record
    /// (above the ceiling) are refused, with the two refusals carrying DIFFERENT
    /// typed errors: VersionBelowFloor and UnsupportedVersion. Pins ADR-0066
    /// decision 4 for the tenant-config reader gate (decode_record), and the
    /// split diagnostic an operator reads off it.
    #[tokio::test]
    async fn reader_accepts_versions_one_to_five_and_refuses_zero_and_six() {
        for version in [1u32, 2u32, 3u32, 4u32, 5u32] {
            let store = mem();
            let mut record = build_record(
                &tenant(),
                &TenantConfig::new(TenantLifecycleState::Active),
                0,
                0,
            );
            record.format_version = version;
            store
                .put(
                    &config_key(&tenant()),
                    record.encode_to_vec().into(),
                    PutOptions::default(),
                )
                .await
                .expect("seed record");
            let read = read_config(store.as_ref(), &tenant())
                .await
                .unwrap_or_else(|e| panic!("version {version} must read-accept: {e}"));
            assert!(read.is_some(), "version {version} decodes to a config");
        }

        let store = mem();
        let mut v6 = build_record(
            &tenant(),
            &TenantConfig::new(TenantLifecycleState::Active),
            0,
            0,
        );
        v6.format_version = 6;
        store
            .put(
                &config_key(&tenant()),
                v6.encode_to_vec().into(),
                PutOptions::default(),
            )
            .await
            .expect("seed v6");
        let err = read_config(store.as_ref(), &tenant())
            .await
            .expect_err("version 6 must be refused");
        assert!(
            matches!(
                err,
                TenantConfigError::UnsupportedVersion {
                    got: 6,
                    ceiling: 5,
                    ..
                }
            ),
            "got: {err}"
        );

        // Version 0 (below the floor: an unstamped record) is refused too, and
        // with the below-floor error rather than the ceiling's: an operator who
        // upgrades on reading "a newer writer produced it" learns nothing here,
        // the record itself is the problem. A supported set has a floor as well
        // as a ceiling.
        let store = mem();
        let mut v0 = build_record(
            &tenant(),
            &TenantConfig::new(TenantLifecycleState::Active),
            0,
            0,
        );
        v0.format_version = 0;
        store
            .put(
                &config_key(&tenant()),
                v0.encode_to_vec().into(),
                PutOptions::default(),
            )
            .await
            .expect("seed v0");
        let err = read_config(store.as_ref(), &tenant())
            .await
            .expect_err("version 0 must be refused");
        assert!(
            matches!(
                err,
                TenantConfigError::VersionBelowFloor {
                    got: 0,
                    floor: 1,
                    ..
                }
            ),
            "got: {err}"
        );
    }

    /// A record from a writer newer than this build (version 6, above the
    /// highest version this build writes) put through `set_tenant_config`'s
    /// whole-record CAS-replace is REFUSED, not rebuilt: the rebuild names every
    /// field explicitly and would drop any field that newer writer added. The
    /// stored bytes must be exactly unchanged, and the error must be the
    /// write-path one (nothing was persisted), not the read gate's ceiling error.
    #[tokio::test]
    async fn set_tenant_config_refuses_a_record_from_a_newer_writer() {
        let store = mem();
        let key = config_key(&tenant());
        let mut seeded_record = build_record(&tenant(), &full_config(), 1_000, 1_000);
        seeded_record.format_version = 6;
        let seeded = seeded_record.encode_to_vec();
        store
            .put(&key, seeded.clone().into(), PutOptions::default())
            .await
            .expect("seed a version-6 config record");

        let err = set_tenant_config(
            store.as_ref(),
            &tenant(),
            &TenantConfig::new(TenantLifecycleState::Active),
            2_000,
        )
        .await
        .expect_err("overwriting a newer record must be refused");
        assert!(
            matches!(
                err,
                TenantConfigError::RefusingToRewriteNewerRecord { got: 6, .. }
            ),
            "got: {err}"
        );

        let after = store.get(&key, GetRange::Full).await.expect("re-read").data;
        assert_eq!(
            after.as_ref(),
            seeded.as_slice(),
            "the stored version-6 record must be byte-for-byte unchanged"
        );
    }

    /// A version-3 record read back and written through `set_tenant_config`
    /// unchanged (the CLI's read-modify-write shape) is rewritten at version 3
    /// with fields 13 and 14 exactly as stored: this build writes version 3, so
    /// the rebuild drops neither.
    #[tokio::test]
    async fn a_version_three_record_rewrites_with_its_storage_layout_fields() {
        let store = mem();
        let key = config_key(&tenant());
        let mut seeded_record = build_record(&tenant(), &full_config(), 1_000, 1_000);
        seeded_record.format_version = 3;
        seeded_record.clustering_key = Some(sysproto::ClusteringKeyConfig {
            columns: vec!["http.status_code".into()],
            bucket_width: sysproto::ClusteringBucketWidth::OneDay as i32,
            generation: 4,
        });
        seeded_record.bloom_scope = sysproto::BloomScope::Undeclared as i32;
        store
            .put(
                &key,
                seeded_record.encode_to_vec().into(),
                PutOptions::default(),
            )
            .await
            .expect("seed a version-3 config record");

        let (read_back, _v) = read_config(store.as_ref(), &tenant())
            .await
            .expect("version 3 is inside the read set")
            .expect("present");
        let outcome = set_tenant_config(store.as_ref(), &tenant(), &read_back, 3_000)
            .await
            .expect("a decoded version-3 config writes back");
        assert_eq!(outcome, SetOutcome::Updated);

        let after = store.get(&key, GetRange::Full).await.expect("re-read").data;
        let rewritten = sysproto::TenantConfigRecord::decode(after.as_ref()).expect("decode");
        assert_eq!(
            rewritten,
            sysproto::TenantConfigRecord {
                updated_unix_ns: 3_000,
                ..seeded_record
            }
        );
    }

    /// An UNSPECIFIED (0) lifecycle state is a corrupt record refused on decode,
    /// never defaulted to active.
    #[tokio::test]
    async fn read_rejects_unspecified_lifecycle_state() {
        let store = mem();
        let mut record = build_record(
            &tenant(),
            &TenantConfig::new(TenantLifecycleState::Active),
            0,
            0,
        );
        record.lifecycle_state = sysproto::TenantLifecycleState::Unspecified as i32;
        store
            .put(
                &config_key(&tenant()),
                record.encode_to_vec().into(),
                PutOptions::default(),
            )
            .await
            .expect("put record with unspecified lifecycle");
        let err = read_config(store.as_ref(), &tenant())
            .await
            .expect_err("an unspecified lifecycle state must be refused");
        assert!(matches!(
            err,
            TenantConfigError::InvalidLifecycleState { got: 0, .. }
        ));
    }

    /// A corrupt (undecodable) record body is a typed `Decode` error, never a
    /// panic.
    #[tokio::test]
    async fn corrupt_record_is_typed_decode_error() {
        let store = mem();
        store
            .put(
                &config_key(&tenant()),
                vec![0xFF, 0xFF, 0xFF, 0x07].into(),
                PutOptions::default(),
            )
            .await
            .expect("seed garbage");
        let err = read_config(store.as_ref(), &tenant())
            .await
            .expect_err("garbage must be a typed decode error, not a panic");
        assert!(
            matches!(err, TenantConfigError::Decode { .. }),
            "got: {err}"
        );
    }

    /// The version constants this record is governed by, pinned at their exact
    /// values so any move is a deliberate edit here.
    ///
    /// ADR-0090 said `typed_attr_columns` being additive did not by itself
    /// justify a bump, and it did not get one. ADR-0066 R2 bumps the writer for a
    /// different reason: not to describe a field, but to make a binary predating
    /// the first round refuse these records rather than rewrite them whole and
    /// strip fields it does not model.
    #[test]
    fn tenant_config_version_constants() {
        assert_eq!(
            TENANT_CONFIG_FORMAT_VERSION, 2,
            "the writer stamps 2 (ADR-0066 R2)"
        );
        assert_eq!(
            TENANT_CONFIG_MIN_READ_VERSION, 1,
            "version 1 records stay readable"
        );
        assert_eq!(
            TENANT_CONFIG_MAX_READ_VERSION, 5,
            "readers accept versions 1 to 5 (ADR-5699 reader-first step)"
        );
        assert_eq!(
            TENANT_CONFIG_STORAGE_LAYOUT_WRITER_VERSION, 3,
            "fields 13 and 14 need a version-3 writer"
        );
        assert_eq!(
            TENANT_CONFIG_KEY_INDEX_WRITER_VERSION, 4,
            "key_index and index_trace_id need a version-4 writer"
        );
        assert_eq!(
            TENANT_CONFIG_BODY_PATH_WRITER_VERSION, 5,
            "a declared body path needs a version-5 writer"
        );
    }

    // ---- ADR-0066 R2: the writer stamps 2 and a pre-R1 binary fails closed ----

    /// Tag for field 17, varint wire type (`17 << 3` as a two-byte varint): a
    /// field number no `TenantConfigRecord` this build models uses (1..=16 are
    /// taken). Appended to
    /// an encoded record it is, on the wire, exactly an additive field a newer
    /// writer added, and prost keeps no unknown fields, so any whole-record
    /// re-encode through this build's field set drops it. That is the strip issue
    /// #1300 is about, reproduced without needing a second binary.
    const UNMODELED_FIELD_TAG: [u8; 2] = [0x88, 0x01];
    const UNMODELED_FIELD_VALUE: u8 = 0x2A;

    fn with_unmodeled_field(mut encoded: Vec<u8>) -> Vec<u8> {
        encoded.extend_from_slice(&UNMODELED_FIELD_TAG);
        encoded.push(UNMODELED_FIELD_VALUE);
        encoded
    }

    /// The read-modify-write a binary predating the first round performs: its
    /// reader gate is this same shared gate at the pre-R1 bounds (a supported set
    /// of exactly {1}), and its write rebuilds the body from its own field set, so
    /// any field it does not model is gone from the bytes it puts back. Built from
    /// the shared gate rather than by running a second binary.
    fn pre_r1_rewrite(stored: &[u8], key: &str) -> Result<Vec<u8>, TenantConfigError> {
        let record = sysproto::TenantConfigRecord::decode(stored).map_err(|source| {
            TenantConfigError::Decode {
                key: key.to_string(),
                source,
            }
        })?;
        check_read_version(record.format_version, 1, 1, key)?;
        Ok(record.encode_to_vec())
    }

    /// The test issue #1300 asks for, for the TenantConfigRecord family. A record
    /// the current writer produced, carrying a field a version-1 writer never
    /// emits, is REFUSED by a binary that predates the first round, with the
    /// above-ceiling error, and the stored bytes are unchanged. The last assertion
    /// shows the alternative is a real strip.
    ///
    /// Flip the writer back to stamping 1 and this fails twice over: the stamp
    /// assertion, and then the refusal, because the old gate accepts a version-1
    /// record and strips the field.
    #[tokio::test]
    async fn a_pre_r1_binary_refuses_a_current_record_instead_of_stripping_it() {
        let store = mem();
        let key = config_key(&tenant());
        let seeded = with_unmodeled_field(
            build_record(&tenant(), &full_config(), 1_000, 1_000).encode_to_vec(),
        );
        store
            .put(&key, seeded.clone().into(), PutOptions::default())
            .await
            .expect("seed a current-writer record carrying an unmodeled field");

        let stored = sysproto::TenantConfigRecord::decode(seeded.as_slice()).expect("decode");
        assert_eq!(
            stored.format_version, 2,
            "the current writer stamps exactly version 2"
        );

        let err = pre_r1_rewrite(&seeded, &key)
            .expect_err("a binary predating R1 must refuse this record, not rewrite it");
        assert!(
            matches!(
                err,
                TenantConfigError::UnsupportedVersion {
                    got: 2,
                    ceiling: 1,
                    ..
                }
            ),
            "got: {err}"
        );

        let after = store.get(&key, GetRange::Full).await.expect("re-read").data;
        assert_eq!(
            after.as_ref(),
            seeded.as_slice(),
            "the refused record must be byte-for-byte unchanged"
        );

        // And the strip the refusal prevents is real: the bytes a whole-record
        // re-encode produces are the seeded bytes minus exactly the unmodeled
        // field's three.
        let re_encoded = sysproto::TenantConfigRecord::decode(seeded.as_slice())
            .expect("decode")
            .encode_to_vec();
        assert_eq!(
            re_encoded.as_slice(),
            &seeded[..seeded.len() - UNMODELED_FIELD_TAG.len() - 1],
            "a whole-record re-encode drops the unmodeled field"
        );
    }

    /// Both writers of this record stamp 2 on the wire: the CreateIfAbsent create
    /// and the CAS-replace update. Asserted on the bytes read back from the store
    /// and decoded, at the exact value. The update case starts from a stored
    /// version-1 record, so it also pins that the rewrite re-stamps rather than
    /// carrying the read version through.
    #[tokio::test]
    async fn every_writer_stamps_version_two_on_the_wire() {
        /// The `format_version` on the wire at `key`, decoded from the stored
        /// bytes rather than read off any in-memory struct.
        async fn stamped(store: &dyn ObjectStoreBackend, key: &str) -> u32 {
            let bytes = store.get(key, GetRange::Full).await.expect("re-read").data;
            sysproto::TenantConfigRecord::decode(bytes.as_ref())
                .expect("decode")
                .format_version
        }

        let store = mem();
        let key = config_key(&tenant());

        // 1. Create.
        set_tenant_config(
            store.as_ref(),
            &tenant(),
            &TenantConfig::new(TenantLifecycleState::Active),
            1_000,
        )
        .await
        .expect("create");
        assert_eq!(
            stamped(store.as_ref(), &key).await,
            2,
            "the create path stamps 2"
        );

        // 2. CAS-replace over a stored version-1 record.
        let mut v1 = build_record(
            &tenant(),
            &TenantConfig::new(TenantLifecycleState::Active),
            1_000,
            1_000,
        );
        v1.format_version = 1;
        store
            .put(&key, v1.encode_to_vec().into(), PutOptions::default())
            .await
            .expect("seed a version-1 record");
        set_tenant_config(
            store.as_ref(),
            &tenant(),
            &TenantConfig::new(TenantLifecycleState::Suspended),
            2_000,
        )
        .await
        .expect("update");
        assert_eq!(
            stamped(store.as_ref(), &key).await,
            2,
            "the CAS-replace re-stamps a version-1 record as 2"
        );
    }

    /// A non-trivial declared-column list (three entries, three distinct types)
    /// round-trips through the real `set_tenant_config`/`read_config` path
    /// against a real store, matching exactly and in declaration order.
    #[tokio::test]
    async fn typed_attr_columns_round_trip_in_order() {
        let store = mem();
        let columns = vec![
            DeclaredTypedColumn {
                key: "http.status_code".into(),
                ty: DeclaredColumnType::I64,
            },
            DeclaredTypedColumn {
                key: "k8s.namespace.name".into(),
                ty: DeclaredColumnType::Str,
            },
            DeclaredTypedColumn {
                key: "error".into(),
                ty: DeclaredColumnType::Bool,
            },
            DeclaredTypedColumn {
                key: "payload".into(),
                ty: DeclaredColumnType::Bytes,
            },
        ];
        let cfg = TenantConfig {
            typed_attr_columns: Some(columns.clone()),
            ..TenantConfig::new(TenantLifecycleState::Active)
        };
        set_tenant_config(store.as_ref(), &tenant(), &cfg, 1_000)
            .await
            .expect("create");
        let (read, _v) = read_config(store.as_ref(), &tenant())
            .await
            .expect("read")
            .expect("present");
        assert_eq!(
            read.typed_attr_columns,
            Some(columns),
            "the declared list round-trips exactly, in order"
        );
    }

    /// A present-but-empty declared-column override is distinct from absent and
    /// round-trips as `Some(vec![])`, not `None` (mirrors the indexed-field
    /// present-empty-vs-absent distinction).
    #[tokio::test]
    async fn empty_typed_attr_columns_override_is_distinct_from_absent() {
        let store = mem();
        let cfg = TenantConfig {
            typed_attr_columns: Some(vec![]),
            ..TenantConfig::new(TenantLifecycleState::Active)
        };
        set_tenant_config(store.as_ref(), &tenant(), &cfg, 1)
            .await
            .expect("create");
        let (read, _v) = read_config(store.as_ref(), &tenant())
            .await
            .expect("read")
            .expect("present");
        assert_eq!(
            read.typed_attr_columns,
            Some(vec![]),
            "present-empty, not absent"
        );
    }

    /// Forward-compat: a record with every other field set but field 12 absent
    /// (an older-format record) decodes with `typed_attr_columns == None` — no
    /// error, no panic. This is the property behind ADR-0090's "no dual-reader
    /// window" claim; proven, not assumed.
    #[tokio::test]
    async fn record_without_field_12_decodes_as_none() {
        let store = mem();
        // Build a full record, then strip field 12 to simulate an older writer.
        let mut record = build_record(&tenant(), &full_config(), 5, 7);
        record.typed_attr_columns = None;
        assert!(
            record.indexed_fields.is_some(),
            "every other field is set; only field 12 is absent"
        );
        store
            .put(
                &config_key(&tenant()),
                record.encode_to_vec().into(),
                PutOptions::default(),
            )
            .await
            .expect("put older-format record");
        let (read, _v) = read_config(store.as_ref(), &tenant())
            .await
            .expect("an absent field 12 must decode cleanly")
            .expect("present");
        assert!(
            read.typed_attr_columns.is_none(),
            "field 12 absent reads as None, not empty, and never errors"
        );
    }

    /// A stored column carrying the `UNSPECIFIED` type sentinel is corrupt and
    /// refused on decode, never guessed at.
    #[tokio::test]
    async fn read_rejects_unspecified_typed_attr_column_type() {
        let store = mem();
        let mut record = build_record(
            &tenant(),
            &TenantConfig::new(TenantLifecycleState::Active),
            0,
            0,
        );
        record.typed_attr_columns = Some(sysproto::TypedAttrColumnConfig {
            columns: vec![sysproto::TypedAttrColumn {
                key: "http.status_code".into(),
                r#type: sysproto::TypedAttrColumnType::Unspecified as i32,
                key_index: false,
            }],
        });
        store
            .put(
                &config_key(&tenant()),
                record.encode_to_vec().into(),
                PutOptions::default(),
            )
            .await
            .expect("put record with unspecified column type");
        let err = read_config(store.as_ref(), &tenant())
            .await
            .expect_err("an unspecified declared-column type must be refused");
        assert!(
            matches!(
                err,
                TenantConfigError::InvalidTypedAttrColumnType { got: 0, .. }
            ),
            "got: {err}"
        );
    }

    /// Validation rejects an empty key.
    #[test]
    fn validation_rejects_empty_key() {
        let err = validate_typed_attr_columns(&[DeclaredTypedColumn {
            key: String::new(),
            ty: DeclaredColumnType::Str,
        }])
        .expect_err("empty key must be rejected");
        assert_eq!(err, TypedAttrColumnError::EmptyKey);
    }

    /// Validation rejects the same key declared twice with the same type.
    #[test]
    fn validation_rejects_duplicate_key() {
        let err = validate_typed_attr_columns(&[
            DeclaredTypedColumn {
                key: "k".into(),
                ty: DeclaredColumnType::I64,
            },
            DeclaredTypedColumn {
                key: "k".into(),
                ty: DeclaredColumnType::I64,
            },
        ])
        .expect_err("a duplicate key must be rejected");
        assert_eq!(err, TypedAttrColumnError::DuplicateKey { key: "k".into() });
    }

    /// Validation rejects the same key declared twice with different types.
    #[test]
    fn validation_rejects_conflicting_type() {
        let err = validate_typed_attr_columns(&[
            DeclaredTypedColumn {
                key: "k".into(),
                ty: DeclaredColumnType::I64,
            },
            DeclaredTypedColumn {
                key: "k".into(),
                ty: DeclaredColumnType::Str,
            },
        ])
        .expect_err("a key declared with two types must be rejected");
        assert_eq!(
            err,
            TypedAttrColumnError::ConflictingType {
                key: "k".into(),
                existing: DeclaredColumnType::I64,
                conflicting: DeclaredColumnType::Str,
            }
        );
    }

    /// Validation rejects a key colliding with each fixed logs SQL column name.
    #[test]
    fn validation_rejects_fixed_column_collision() {
        for fixed in FIXED_LOGS_SQL_COLUMNS {
            let err = validate_typed_attr_columns(&[DeclaredTypedColumn {
                key: fixed.into(),
                ty: DeclaredColumnType::Str,
            }])
            .expect_err("a collision with a fixed column name must be rejected");
            assert_eq!(
                err,
                TypedAttrColumnError::FixedColumnCollision { key: fixed.into() },
                "collision with {fixed:?} must report FixedColumnCollision"
            );
        }
    }

    /// Validation rejects a key starting with the reserved `__ravel_` prefix,
    /// and the message names the key and the prefix.
    #[test]
    fn validation_rejects_reserved_prefix() {
        for key in ["__ravel_x", "__ravel_group"] {
            let err = validate_typed_attr_columns(&[str_col(key)])
                .expect_err("a key with the reserved prefix must be rejected");
            assert_eq!(
                err,
                TypedAttrColumnError::ReservedPrefix { key: key.into() }
            );
            let message = err.to_string();
            assert!(message.contains(&format!("{key:?}")), "{message}");
            assert!(message.contains("\"__ravel_\""), "{message}");
        }
    }

    /// The prefix is compared case-sensitively and in full: near misses are
    /// ordinary keys.
    #[test]
    fn validation_accepts_keys_that_only_resemble_the_reserved_prefix() {
        for key in ["_ravel_x", "ravel_x", "__Ravel_x"] {
            assert_eq!(
                validate_typed_attr_columns(&[str_col(key)]),
                Ok(()),
                "{key:?} does not start with the reserved prefix"
            );
        }
    }

    /// A record stored before the reserved-prefix rule still decodes and its
    /// declaration still resolves: the rule binds new declarations only.
    #[tokio::test]
    async fn a_stored_record_with_a_reserved_key_still_loads() {
        let stored = vec![str_col("__ravel_x"), str_col("user.id")];
        let record = build_record(
            &tenant(),
            &TenantConfig {
                typed_attr_columns: Some(stored.clone()),
                ..TenantConfig::new(TenantLifecycleState::Active)
            },
            1,
            1,
        );
        let decoded = store_and_read(&record).await;
        assert_eq!(decoded.typed_attr_columns.as_deref(), Some(&stored[..]));
        assert!(validate_typed_attr_columns(&stored).is_err());
        assert_eq!(validate_stored_typed_attr_columns(&stored), Ok(()));
        let base = [str_col("base")];
        assert_eq!(resolve_declared_columns(Some(&decoded), &base), &stored[..]);
    }

    /// `set_tenant_config` refuses a reserved key a new record would declare,
    /// writing nothing.
    #[tokio::test]
    async fn set_tenant_config_refuses_a_new_reserved_key() {
        let store = mem();
        let cfg = TenantConfig {
            typed_attr_columns: Some(vec![str_col("__ravel_x")]),
            ..TenantConfig::new(TenantLifecycleState::Active)
        };
        let err = set_tenant_config(store.as_ref(), &tenant(), &cfg, 1)
            .await
            .expect_err("a reserved key must fail the durable write");
        assert!(
            matches!(
                err,
                TenantConfigError::InvalidTypedAttrColumns {
                    source: TypedAttrColumnError::ReservedPrefix { ref key },
                    ..
                } if key == "__ravel_x"
            ),
            "got: {err}"
        );
        assert!(
            read_config(store.as_ref(), &tenant())
                .await
                .expect("read")
                .is_none(),
            "a refused declaration must not persist"
        );
    }

    /// Over a record stored before the rule, a write carrying its reserved key
    /// through succeeds, and one adding a second reserved key is refused.
    #[tokio::test]
    async fn set_tenant_config_keeps_a_stored_reserved_key_and_refuses_a_new_one() {
        let store = mem();
        let stored = TenantConfig {
            typed_attr_columns: Some(vec![str_col("__ravel_x")]),
            ..TenantConfig::new(TenantLifecycleState::Active)
        };
        store
            .put(
                &config_key(&tenant()),
                build_record(&tenant(), &stored, 1, 1)
                    .encode_to_vec()
                    .into(),
                PutOptions::default(),
            )
            .await
            .expect("seed a record stored before the rule");

        let carried = TenantConfig {
            retention_ns: Some(3_600_000_000_000),
            ..stored.clone()
        };
        set_tenant_config(store.as_ref(), &tenant(), &carried, 2)
            .await
            .expect("carrying a stored reserved key through must succeed");

        let added = TenantConfig {
            typed_attr_columns: Some(vec![str_col("__ravel_x"), str_col("__ravel_y")]),
            ..carried.clone()
        };
        let err = set_tenant_config(store.as_ref(), &tenant(), &added, 3)
            .await
            .expect_err("a reserved key the stored record lacks must be refused");
        assert!(
            matches!(
                err,
                TenantConfigError::InvalidTypedAttrColumns {
                    source: TypedAttrColumnError::ReservedPrefix { ref key },
                    ..
                } if key == "__ravel_y"
            ),
            "got: {err}"
        );
        let (now, _) = read_config(store.as_ref(), &tenant())
            .await
            .expect("read")
            .expect("present");
        assert_eq!(
            now, carried,
            "the refused write must leave the record as it was"
        );
    }

    /// A durable write carrying an invalid declaration is refused before it
    /// persists (validation is the `set_tenant_config` write-time gate).
    #[tokio::test]
    async fn set_tenant_config_rejects_invalid_declaration() {
        let store = mem();
        let cfg = TenantConfig {
            typed_attr_columns: Some(vec![DeclaredTypedColumn {
                key: "ts".into(),
                ty: DeclaredColumnType::I64,
            }]),
            ..TenantConfig::new(TenantLifecycleState::Active)
        };
        let err = set_tenant_config(store.as_ref(), &tenant(), &cfg, 1)
            .await
            .expect_err("a fixed-column collision must fail the durable write");
        assert!(
            matches!(
                err,
                TenantConfigError::InvalidTypedAttrColumns {
                    source: TypedAttrColumnError::FixedColumnCollision { .. },
                    ..
                }
            ),
            "got: {err}"
        );
        // Nothing was written: the record must not exist.
        assert!(
            read_config(store.as_ref(), &tenant())
                .await
                .expect("read")
                .is_none(),
            "an invalid declaration must not persist"
        );
    }

    // ---- ADR-2135: clustering_key (field 13) and bloom_scope (field 14) ----

    fn str_col(key: &str) -> DeclaredTypedColumn {
        DeclaredTypedColumn {
            key: key.into(),
            ty: DeclaredColumnType::Str,
        }
    }

    fn names(columns: &[&str]) -> Vec<String> {
        columns.iter().map(|c| c.to_string()).collect()
    }

    /// Store `record` at the tenant's config key and read it back through the
    /// real `read_config`, which must succeed.
    async fn store_and_read(record: &sysproto::TenantConfigRecord) -> TenantConfig {
        let store = mem();
        store
            .put(
                &config_key(&tenant()),
                record.encode_to_vec().into(),
                PutOptions::default(),
            )
            .await
            .expect("seed record");
        read_config(store.as_ref(), &tenant())
            .await
            .expect("record decode must not fail")
            .expect("present")
            .0
    }

    /// A version-3 record carrying `declared` as its typed columns and the given
    /// stored clustering key, decoded through `read_config`. The record also
    /// carries a retention override and an indexed field, so a test can show that
    /// an invalid key leaves those readable.
    async fn decoded_v3_with_key(
        declared: Vec<DeclaredTypedColumn>,
        columns: &[&str],
        bucket_width: i32,
    ) -> TenantConfig {
        decoded_v3_with_stored_key(Some(declared), columns, bucket_width, 9).await
    }

    /// As [`decoded_v3_with_key`], with the record's own `typed_attr_columns`
    /// override (`None` = the record declares none) and the
    /// stored generation chosen by the caller.
    async fn decoded_v3_with_stored_key(
        record_declared: Option<Vec<DeclaredTypedColumn>>,
        columns: &[&str],
        bucket_width: i32,
        generation: u64,
    ) -> TenantConfig {
        let cfg = TenantConfig {
            retention_ns: Some(48 * 3_600_000_000_000),
            indexed_fields: Some(vec!["service.name".into()]),
            typed_attr_columns: record_declared,
            ..TenantConfig::new(TenantLifecycleState::Active)
        };
        let mut record = build_record(&tenant(), &cfg, 0, 0);
        record.format_version = 3;
        record.clustering_key = Some(sysproto::ClusteringKeyConfig {
            columns: names(columns),
            bucket_width,
            generation,
        });
        store_and_read(&record).await
    }

    /// The `Set` key of a validated state, failing the test on any other state.
    fn set_key(state: ClusteringKeyState) -> ClusteringKey {
        match state {
            ClusteringKeyState::Set(key) => key,
            other => panic!("expected a set key, got {other:?}"),
        }
    }

    const SIX_HOURS: i32 = sysproto::ClusteringBucketWidth::SixHours as i32;
    const UNSPECIFIED: i32 = sysproto::ClusteringBucketWidth::Unspecified as i32;

    /// A version-3 record encoded here decodes with its clustering key and bloom
    /// scope at their exact values, and every earlier field is preserved.
    #[tokio::test]
    async fn v3_record_decodes_clustering_key_and_bloom_scope() {
        let mut record = build_record(&tenant(), &full_config(), 1_000, 2_000);
        record.format_version = 3;
        record.clustering_key = Some(sysproto::ClusteringKeyConfig {
            columns: names(&["k8s.namespace.name", "http.status_code"]),
            bucket_width: SIX_HOURS,
            generation: 7,
        });
        record.bloom_scope = sysproto::BloomScope::Text as i32;

        let read = store_and_read(&record).await;

        assert_eq!(
            read.clustering_key().expect("a valid stored key"),
            ClusteringKeyState::Set(ClusteringKey {
                columns: names(&["k8s.namespace.name", "http.status_code"]),
                bucket_width: ClusteringBucketWidth::SixHours,
                generation: 7,
            })
        );
        assert_eq!(read.clustering_generation(), 7);
        assert_eq!(read.bloom_scope().expect("a known scope"), BloomScope::Text);
        assert_eq!(
            TenantConfig {
                stored_clustering_key: None,
                stored_bloom_scope: StoredBloomScope::default(),
                ..read
            },
            full_config(),
            "every field 1 to 12 decodes exactly as a version-2 record's would"
        );
    }

    /// Each bucket width and bloom scope maps to its own domain variant.
    #[tokio::test]
    async fn v3_record_maps_every_bucket_width_and_bloom_scope() {
        for (proto, domain) in [
            (
                sysproto::ClusteringBucketWidth::OneHour,
                ClusteringBucketWidth::OneHour,
            ),
            (
                sysproto::ClusteringBucketWidth::SixHours,
                ClusteringBucketWidth::SixHours,
            ),
            (
                sysproto::ClusteringBucketWidth::OneDay,
                ClusteringBucketWidth::OneDay,
            ),
        ] {
            let read = decoded_v3_with_key(vec![str_col("a")], &["a"], proto as i32).await;
            let key = set_key(read.clustering_key().expect("valid"));
            assert_eq!(key.bucket_width, domain, "proto {proto:?}");
        }
        for (proto, domain) in [
            (sysproto::BloomScope::All, BloomScope::All),
            (sysproto::BloomScope::Undeclared, BloomScope::Undeclared),
            (sysproto::BloomScope::Text, BloomScope::Text),
        ] {
            let mut record = build_record(
                &tenant(),
                &TenantConfig::new(TenantLifecycleState::Active),
                0,
                0,
            );
            record.format_version = 3;
            record.bloom_scope = proto as i32;
            let read = store_and_read(&record).await;
            assert_eq!(
                read.bloom_scope().expect("known"),
                domain,
                "proto {proto:?}"
            );
        }
    }

    /// A version-2 record, as this build's writer produces it, decodes with no
    /// clustering key, generation 0 and bloom scope ALL.
    #[tokio::test]
    async fn v2_record_decodes_with_no_key_generation_zero_and_scope_all() {
        let store = mem();
        set_tenant_config(store.as_ref(), &tenant(), &full_config(), 1_000)
            .await
            .expect("create");
        let raw = store
            .get(&config_key(&tenant()), GetRange::Full)
            .await
            .expect("get")
            .data;
        let proto = sysproto::TenantConfigRecord::decode(raw.as_ref()).expect("decode raw");
        assert_eq!(proto.format_version, 2);
        assert_eq!(
            proto.clustering_key, None,
            "a version-2 writer emits no key"
        );

        let (read, _v) = read_config(store.as_ref(), &tenant())
            .await
            .expect("read")
            .expect("present");
        assert_eq!(
            read.clustering_key().expect("absent is valid"),
            ClusteringKeyState::NeverSet
        );
        assert_eq!(read.clustering_generation(), 0);
        assert_eq!(read.bloom_scope().expect("absent is ALL"), BloomScope::All);
    }

    /// A reader at the bounds the previous release carries (read set {1, 2})
    /// refuses a version-3 record with the above-ceiling error, so it cannot
    /// rewrite one without fields 13 and 14.
    #[test]
    fn a_version_two_reader_refuses_a_version_three_record() {
        let err = check_read_version(3, 1, 2, "k").expect_err("3 is above {1, 2}");
        assert!(
            matches!(
                err,
                TenantConfigError::UnsupportedVersion {
                    got: 3,
                    ceiling: 2,
                    ..
                }
            ),
            "got: {err}"
        );
    }

    /// Without the opt-in, every setter refuses with the typed writer error and
    /// leaves the config unchanged, and `set_tenant_config` refuses a config
    /// carrying either field without writing anything.
    #[tokio::test]
    async fn setters_refuse_without_the_opt_in() {
        let disabled = StorageLayoutWrite::Disabled;
        let mut cfg = TenantConfig {
            typed_attr_columns: Some(vec![str_col("a"), str_col("b")]),
            ..TenantConfig::new(TenantLifecycleState::Active)
        };
        let before = cfg.clone();

        assert_eq!(
            cfg.set_clustering_key(names(&["a", "b"]), ClusteringBucketWidth::OneHour, disabled),
            Err(StorageLayoutConfigError::WriterCannotEmit {
                field: "clustering_key",
                writer_version: 2,
                required: 3,
            })
        );
        assert_eq!(
            cfg.set_bloom_scope(BloomScope::Undeclared, disabled),
            Err(StorageLayoutConfigError::WriterCannotEmit {
                field: "bloom_scope",
                writer_version: 2,
                required: 3,
            })
        );
        assert_eq!(cfg, before, "a refused setter changes nothing");
        let mut with_set_key = cfg.clone();
        with_set_key
            .set_clustering_key(
                names(&["a"]),
                ClusteringBucketWidth::OneHour,
                StorageLayoutWrite::ReadersRolledOut,
            )
            .expect("opted in");
        let set_before = with_set_key.clone();
        assert_eq!(
            with_set_key.clear_clustering_key(disabled),
            Err(StorageLayoutConfigError::WriterCannotEmit {
                field: "clustering_key",
                writer_version: 2,
                required: 3,
            })
        );
        assert_eq!(with_set_key, set_before, "a refused clear changes nothing");

        let with_key = TenantConfig {
            stored_clustering_key: Some(StoredClusteringKey {
                columns: names(&["a"]),
                bucket_width: SIX_HOURS,
                generation: 1,
                write: disabled,
            }),
            ..before.clone()
        };
        let with_cleared_key = TenantConfig {
            stored_clustering_key: Some(StoredClusteringKey {
                columns: Vec::new(),
                bucket_width: UNSPECIFIED,
                generation: 2,
                write: disabled,
            }),
            ..before.clone()
        };
        let with_scope = TenantConfig {
            stored_bloom_scope: StoredBloomScope::new(sysproto::BloomScope::Text as i32, disabled),
            ..before.clone()
        };
        for (cfg, field) in [
            (with_key, "clustering_key"),
            (with_cleared_key, "clustering_key"),
            (with_scope, "bloom_scope"),
        ] {
            let store = mem();
            let err = set_tenant_config(store.as_ref(), &tenant(), &cfg, 1)
                .await
                .expect_err("the writer cannot emit field 13 or 14");
            match err {
                TenantConfigError::InvalidStorageLayoutConfig {
                    source:
                        StorageLayoutConfigError::WriterCannotEmit {
                            field: got,
                            writer_version: 2,
                            required: 3,
                        },
                    ..
                } => assert_eq!(got, field),
                other => panic!("{field}: got {other}"),
            }
            assert!(
                read_config(store.as_ref(), &tenant())
                    .await
                    .expect("read")
                    .is_none(),
                "{field}: nothing persists"
            );
        }
    }

    /// Asserts that a stored key decodes (the record read succeeds, and its
    /// retention and indexed fields are intact) and that both the accessor and the
    /// setter refuse `columns` with `expected`, the setter before its writer
    /// refusal.
    async fn assert_key_refused(
        declared: Vec<DeclaredTypedColumn>,
        columns: &[&str],
        expected: StorageLayoutConfigError,
    ) {
        let read = decoded_v3_with_key(declared, columns, SIX_HOURS).await;
        assert_eq!(read.retention_ns, Some(48 * 3_600_000_000_000));
        assert_eq!(read.indexed_fields, Some(vec!["service.name".to_string()]));
        assert_eq!(
            resolve_retention_window(Some(&read), None),
            Some(48 * 3_600_000_000_000),
            "retention still resolves from a record whose stored key is invalid"
        );
        assert_eq!(read.clustering_key(), Err(expected.clone()), "accessor");

        let mut cfg = TenantConfig {
            stored_clustering_key: None,
            ..read
        };
        assert_eq!(
            cfg.set_clustering_key(
                names(columns),
                ClusteringBucketWidth::SixHours,
                StorageLayoutWrite::ReadersRolledOut,
            ),
            Err(expected),
            "setter, even with the opt-in"
        );
        assert_eq!(
            cfg.stored_clustering_key, None,
            "a refused set changes nothing"
        );
    }

    #[tokio::test]
    async fn clustering_key_refuses_a_column_that_is_not_a_declared_typed_column() {
        // "service.name" is an indexed attribute field of this tenant, but not a
        // declared typed column.
        assert_key_refused(
            vec![str_col("a"), str_col("b")],
            &["a", "service.name"],
            StorageLayoutConfigError::UndeclaredClusteringKeyColumn {
                column: "service.name".into(),
            },
        )
        .await;
        // No declaration at all: every key column is undeclared.
        assert_key_refused(
            vec![],
            &["a"],
            StorageLayoutConfigError::UndeclaredClusteringKeyColumn { column: "a".into() },
        )
        .await;
    }

    #[tokio::test]
    async fn clustering_key_refuses_more_than_four_columns() {
        let declared: Vec<_> = ["c1", "c2", "c3", "c4", "c5"]
            .iter()
            .map(|c| str_col(c))
            .collect();
        assert_key_refused(
            declared.clone(),
            &["c1", "c2", "c3", "c4", "c5"],
            StorageLayoutConfigError::TooManyClusteringKeyColumns { count: 5, max: 4 },
        )
        .await;

        // Four is the maximum and accepted.
        let read = decoded_v3_with_key(declared, &["c4", "c3", "c2", "c1"], SIX_HOURS).await;
        assert_eq!(
            set_key(read.clustering_key().expect("four columns are valid")).columns,
            names(&["c4", "c3", "c2", "c1"])
        );
    }

    #[tokio::test]
    async fn clustering_key_refuses_a_duplicate_column() {
        assert_key_refused(
            vec![str_col("a"), str_col("b")],
            &["a", "b", "a"],
            StorageLayoutConfigError::DuplicateClusteringKeyColumn { column: "a".into() },
        )
        .await;
    }

    /// Setting a key with no columns is refused, even with the opt-in: removing
    /// a key is a clear, not an empty set. Clearing a key that was never set is
    /// refused too.
    #[test]
    fn set_clustering_key_refuses_an_empty_column_list() {
        let mut cfg = TenantConfig {
            typed_attr_columns: Some(vec![str_col("a")]),
            ..TenantConfig::new(TenantLifecycleState::Active)
        };
        assert_eq!(
            cfg.set_clustering_key(
                Vec::new(),
                ClusteringBucketWidth::OneHour,
                StorageLayoutWrite::ReadersRolledOut,
            ),
            Err(StorageLayoutConfigError::EmptyClusteringKey)
        );
        assert_eq!(
            cfg.clear_clustering_key(StorageLayoutWrite::ReadersRolledOut),
            Err(StorageLayoutConfigError::ClusteringKeyNeverSet)
        );
        assert_eq!(cfg.stored_clustering_key, None);
    }

    /// A cleared key (field 13 present, no columns, generation at least 1)
    /// decodes as cleared at its generation, not as an error and not as never
    /// set, and its bucket width is not read.
    #[tokio::test]
    async fn a_cleared_key_decodes_as_cleared_at_its_generation() {
        for width in [UNSPECIFIED, SIX_HOURS, 99] {
            let read = decoded_v3_with_stored_key(Some(vec![str_col("a")]), &[], width, 1).await;
            assert_eq!(
                read.clustering_key(),
                Ok(ClusteringKeyState::Cleared { generation: 1 }),
                "width {width}"
            );
            assert_eq!(read.clustering_generation(), 1);
            assert_eq!(read.retention_ns, Some(48 * 3_600_000_000_000));
        }
        // No declared columns at all: a clear names none, so nothing is undeclared.
        let read = decoded_v3_with_stored_key(None, &[], UNSPECIFIED, 5).await;
        assert_eq!(
            read.clustering_key(),
            Ok(ClusteringKeyState::Cleared { generation: 5 })
        );
    }

    /// Generation 0 means only "never set", so a present key carrying it is
    /// refused, whether it is a set key or a cleared one.
    #[tokio::test]
    async fn a_present_key_with_generation_zero_is_refused() {
        for columns in [&["a"][..], &[]] {
            let read =
                decoded_v3_with_stored_key(Some(vec![str_col("a")]), columns, SIX_HOURS, 0).await;
            assert_eq!(
                read.clustering_key(),
                Err(StorageLayoutConfigError::ZeroClusteringGeneration),
                "columns {columns:?}"
            );
            assert_eq!(read.retention_ns, Some(48 * 3_600_000_000_000));
        }
    }

    /// Every set and every clear stores the previous generation plus one, never a
    /// caller's value, starting from 0 for a key that was never set. A clear keeps
    /// field 13 present with no columns through the record round trip. A second
    /// clear has its own test, `a_clear_of_an_absent_key_is_refused`.
    #[tokio::test]
    async fn set_and_clear_increment_the_stored_generation() {
        let v3 = StorageLayoutWrite::ReadersRolledOut;
        let declared = vec![str_col("a"), str_col("b")];

        let mut cfg =
            decoded_v3_with_stored_key(Some(declared.clone()), &["a"], SIX_HOURS, 7).await;
        let mut seen = Vec::new();
        cfg.set_clustering_key(names(&["b"]), ClusteringBucketWidth::OneDay, v3)
            .expect("set");
        seen.push(cfg.clustering_key().expect("valid"));
        cfg.set_clustering_key(names(&["b"]), ClusteringBucketWidth::OneDay, v3)
            .expect("set the same key again");
        seen.push(cfg.clustering_key().expect("valid"));
        cfg.clear_clustering_key(v3).expect("clear");
        seen.push(cfg.clustering_key().expect("valid"));
        cfg.set_clustering_key(names(&["a", "b"]), ClusteringBucketWidth::OneHour, v3)
            .expect("set after a clear");
        seen.push(cfg.clustering_key().expect("valid"));

        let b_one_day = |generation| {
            ClusteringKeyState::Set(ClusteringKey {
                columns: names(&["b"]),
                bucket_width: ClusteringBucketWidth::OneDay,
                generation,
            })
        };
        assert_eq!(
            seen,
            vec![
                b_one_day(8),
                b_one_day(9),
                ClusteringKeyState::Cleared { generation: 10 },
                ClusteringKeyState::Set(ClusteringKey {
                    columns: names(&["a", "b"]),
                    bucket_width: ClusteringBucketWidth::OneHour,
                    generation: 11,
                }),
            ]
        );

        // From never set, the first change stores generation 1.
        let fresh = TenantConfig {
            typed_attr_columns: Some(declared.clone()),
            ..TenantConfig::new(TenantLifecycleState::Active)
        };
        let mut cleared = fresh;
        cleared
            .set_clustering_key(names(&["a"]), ClusteringBucketWidth::SixHours, v3)
            .expect("set");
        assert_eq!(cleared.clustering_generation(), 1);
        cleared.clear_clustering_key(v3).expect("clear");

        // A clear round-trips through the record as a present field 13.
        let record = build_record(&tenant(), &cleared, 0, 0);
        assert_eq!(record.format_version, 3);
        assert_eq!(
            record.clustering_key,
            Some(sysproto::ClusteringKeyConfig {
                columns: Vec::new(),
                bucket_width: UNSPECIFIED,
                generation: 2,
            })
        );
        let read = store_and_read(&record).await;
        assert_eq!(
            read.clustering_key(),
            Ok(ClusteringKeyState::Cleared { generation: 2 })
        );

        // The last generation cannot be incremented; both changes refuse and
        // leave the config as it was.
        let mut exhausted =
            decoded_v3_with_stored_key(Some(declared.clone()), &["a"], SIX_HOURS, u64::MAX).await;
        let before = exhausted.clone();
        let err = StorageLayoutConfigError::ClusteringGenerationExhausted {
            generation: u64::MAX,
        };
        assert_eq!(
            exhausted.set_clustering_key(names(&["b"]), ClusteringBucketWidth::OneDay, v3),
            Err(err.clone())
        );
        assert_eq!(exhausted.clear_clustering_key(v3), Err(err));
        assert_eq!(exhausted, before);
    }

    /// Key columns are checked against the record's own `typed_attr_columns`,
    /// the list ingest resolves the key against: a record that declares none
    /// declares no key column, whatever base columns a server falls back to.
    #[tokio::test]
    async fn key_columns_validate_against_the_records_own_list() {
        let v3 = StorageLayoutWrite::ReadersRolledOut;

        let read = decoded_v3_with_stored_key(None, &["a"], SIX_HOURS, 3).await;
        let undeclared_a =
            StorageLayoutConfigError::UndeclaredClusteringKeyColumn { column: "a".into() };
        assert_eq!(read.clustering_key(), Err(undeclared_a.clone()));
        let mut cfg = read;
        let before = cfg.clone();
        assert_eq!(
            cfg.set_clustering_key(names(&["a"]), ClusteringBucketWidth::OneHour, v3),
            Err(undeclared_a)
        );
        assert_eq!(cfg, before);

        let read = decoded_v3_with_stored_key(Some(vec![str_col("b")]), &["b"], SIX_HOURS, 3).await;
        assert_eq!(
            read.clustering_key(),
            Ok(ClusteringKeyState::Set(ClusteringKey {
                columns: names(&["b"]),
                bucket_width: ClusteringBucketWidth::SixHours,
                generation: 3,
            }))
        );
        let mut cfg = read;
        cfg.set_clustering_key(names(&["b"]), ClusteringBucketWidth::OneHour, v3)
            .expect("a column the record declares");
        assert_eq!(cfg.clustering_generation(), 4);
    }

    /// The setter's width type has no unspecified or unknown value, so these two
    /// cases reach the shared validation only through the stored record.
    #[tokio::test]
    async fn clustering_key_refuses_an_unspecified_or_unknown_bucket_width() {
        let read = decoded_v3_with_key(vec![str_col("a")], &["a"], UNSPECIFIED).await;
        assert_eq!(
            read.clustering_key(),
            Err(StorageLayoutConfigError::UnspecifiedBucketWidth)
        );
        assert_eq!(read.clustering_generation(), 9);

        let read = decoded_v3_with_key(vec![str_col("a")], &["a"], 99).await;
        assert_eq!(
            read.clustering_key(),
            Err(StorageLayoutConfigError::UnknownBucketWidth { got: 99 })
        );
    }

    #[tokio::test]
    async fn bloom_scope_refuses_an_unknown_value() {
        let mut record = build_record(
            &tenant(),
            &TenantConfig::new(TenantLifecycleState::Active),
            0,
            0,
        );
        record.format_version = 3;
        record.bloom_scope = 42;
        let read = store_and_read(&record).await;
        assert_eq!(
            read.bloom_scope(),
            Err(StorageLayoutConfigError::UnknownBloomScope { got: 42 })
        );
    }

    /// The opted-in setter stores each bloom scope as its own proto value in
    /// field 14, and the value reads back as the same scope through the record.
    /// The sequence starts from the default `ALL` and changes the scope on every
    /// step, so a setter that stores nothing fails too. `ALL` is the zero value,
    /// which leaves field 14 off the record; the record stays at version 3
    /// because each change put its generation in field 13.
    #[tokio::test]
    async fn set_bloom_scope_stores_every_variant_through_the_record() {
        let v3 = StorageLayoutWrite::ReadersRolledOut;
        let mut cfg = TenantConfig::new(TenantLifecycleState::Active);
        for (scope, proto, generation) in [
            (BloomScope::Text, sysproto::BloomScope::Text, 1),
            (BloomScope::Undeclared, sysproto::BloomScope::Undeclared, 2),
            (BloomScope::All, sysproto::BloomScope::All, 3),
        ] {
            cfg.set_bloom_scope(scope, v3).expect("opted in");
            assert_eq!(cfg.stored_bloom_scope.value, proto as i32);
            assert_eq!(cfg.bloom_scope(), Ok(scope));

            let record = build_record(&tenant(), &cfg, 0, 0);
            assert_eq!(record.bloom_scope, proto as i32);
            assert_eq!(record.format_version, 3, "{scope:?}");
            assert_eq!(
                record.clustering_key.as_ref().map(|key| key.generation),
                Some(generation),
                "{scope:?}"
            );
            let read = store_and_read(&record).await;
            assert_eq!(read.stored_bloom_scope, cfg.stored_bloom_scope);
            assert_eq!(read.bloom_scope(), Ok(scope));
        }
    }

    /// A scope change at clustering generation N stores N+1 and leaves the
    /// key's descriptor as it was: a set key keeps its columns and width, a
    /// cleared key stays cleared, and a never-set key takes the cleared form at
    /// generation 1. Setting the scope the config already carries changes
    /// nothing, and an exhausted generation refuses the change.
    #[tokio::test]
    async fn set_bloom_scope_increments_the_generation_and_keeps_the_descriptor() {
        let v3 = StorageLayoutWrite::ReadersRolledOut;
        let declared = vec![str_col("a"), str_col("b")];

        let mut keyed =
            decoded_v3_with_stored_key(Some(declared.clone()), &["a", "b"], SIX_HOURS, 7).await;
        keyed.set_bloom_scope(BloomScope::Text, v3).expect("set");
        let a_b_six_hours = |generation| {
            Ok(ClusteringKeyState::Set(ClusteringKey {
                columns: names(&["a", "b"]),
                bucket_width: ClusteringBucketWidth::SixHours,
                generation,
            }))
        };
        assert_eq!(keyed.clustering_key(), a_b_six_hours(8));
        let unchanged = keyed.clone();
        keyed
            .set_bloom_scope(BloomScope::Text, v3)
            .expect("same scope");
        assert_eq!(keyed.clustering_key(), a_b_six_hours(8));
        assert_eq!(keyed, unchanged);
        keyed
            .set_bloom_scope(BloomScope::Undeclared, v3)
            .expect("set");
        assert_eq!(keyed.clustering_key(), a_b_six_hours(9));
        let read = store_and_read(&build_record(&tenant(), &keyed, 0, 0)).await;
        assert_eq!(read.clustering_key(), a_b_six_hours(9));
        assert_eq!(read.bloom_scope(), Ok(BloomScope::Undeclared));

        let mut cleared =
            decoded_v3_with_stored_key(Some(declared.clone()), &[], UNSPECIFIED, 4).await;
        cleared.set_bloom_scope(BloomScope::Text, v3).expect("set");
        assert_eq!(
            cleared.clustering_key(),
            Ok(ClusteringKeyState::Cleared { generation: 5 })
        );

        let mut never = TenantConfig::new(TenantLifecycleState::Active);
        never.set_bloom_scope(BloomScope::Text, v3).expect("set");
        let record = build_record(&tenant(), &never, 0, 0);
        assert_eq!(
            record.clustering_key,
            Some(sysproto::ClusteringKeyConfig {
                columns: Vec::new(),
                bucket_width: UNSPECIFIED,
                generation: 1,
            })
        );
        assert_eq!(
            store_and_read(&record).await.clustering_key(),
            Ok(ClusteringKeyState::Cleared { generation: 1 })
        );

        let mut exhausted =
            decoded_v3_with_stored_key(Some(declared), &["a"], SIX_HOURS, u64::MAX).await;
        let before = exhausted.clone();
        assert_eq!(
            exhausted.set_bloom_scope(BloomScope::Text, v3),
            Err(StorageLayoutConfigError::ClusteringGenerationExhausted {
                generation: u64::MAX
            })
        );
        assert_eq!(exhausted, before);
    }

    /// The write gate protects the stored bloom scope. A config that carries no
    /// scope while the record carries one is refused when it was built without
    /// reading the record, or had its scope reset by hand before another setter
    /// raised its generation, and accepted when `set_bloom_scope(All)` produced
    /// it. A scope set on a config read before another scope change lands at the
    /// stored generation and is refused too. Each refusal writes nothing.
    #[tokio::test]
    async fn the_write_gate_refuses_a_bloom_scope_the_setter_did_not_produce() {
        let v3 = StorageLayoutWrite::ReadersRolledOut;
        let text = sysproto::BloomScope::Text as i32;
        let store = mem();
        let base = TenantConfig {
            typed_attr_columns: Some(vec![str_col("a")]),
            ..TenantConfig::new(TenantLifecycleState::Active)
        };
        let mut scoped = base.clone();
        scoped.set_bloom_scope(BloomScope::Text, v3).expect("set");
        set_tenant_config(store.as_ref(), &tenant(), &scoped, 1)
            .await
            .expect("write the scope");
        let stored_bytes = || async {
            store
                .get(&config_key(&tenant()), GetRange::Full)
                .await
                .expect("read")
                .data
        };
        let seeded = stored_bytes().await;
        let read = || async {
            read_config(store.as_ref(), &tenant())
                .await
                .expect("read")
                .expect("present")
                .0
        };
        let refused = |cfg: TenantConfig| {
            let store = store.clone();
            async move {
                match set_tenant_config(store.as_ref(), &tenant(), &cfg, 2).await {
                    Err(TenantConfigError::InvalidStorageLayoutConfig { source, .. }) => source,
                    other => panic!("expected a storage-layout refusal, got {other:?}"),
                }
            }
        };

        let outside = StorageLayoutConfigError::BloomScopeChangedOutsideSetter {
            stored: text,
            proposed: 0,
        };
        assert_eq!(refused(base.clone()).await, outside);
        let mut reset = read().await;
        reset.stored_bloom_scope = StoredBloomScope::default();
        reset
            .set_clustering_key(names(&["a"]), ClusteringBucketWidth::OneHour, v3)
            .expect("set");
        assert_eq!(reset.clustering_generation(), 2);
        assert_eq!(refused(reset).await, outside);
        assert_eq!(stored_bytes().await, seeded, "the refusals write nothing");

        let stale = read().await;
        let mut other = read().await;
        other
            .set_bloom_scope(BloomScope::Undeclared, v3)
            .expect("set");
        set_tenant_config(store.as_ref(), &tenant(), &other, 3)
            .await
            .expect("another scope change lands first");
        let after_other = stored_bytes().await;
        let mut late = stale;
        late.set_bloom_scope(BloomScope::All, v3).expect("set");
        assert_eq!(
            refused(late).await,
            StorageLayoutConfigError::BloomScopeChangedWithoutGeneration { generation: 2 }
        );
        assert_eq!(stored_bytes().await, after_other);

        let mut all = read().await;
        all.set_bloom_scope(BloomScope::All, v3).expect("set");
        set_tenant_config(store.as_ref(), &tenant(), &all, 4)
            .await
            .expect("set_bloom_scope(All) may drop the scope");
        let back = read().await;
        assert_eq!(back.bloom_scope(), Ok(BloomScope::All));
        assert_eq!(back.clustering_generation(), 3);

        // A record written with a scope before the scope took a generation
        // carries generation 0, so only the scope rule refuses a fresh config.
        let legacy = mem();
        let mut record = build_record(&tenant(), &base, 0, 0);
        record.format_version = 3;
        record.bloom_scope = text;
        legacy
            .put(
                &config_key(&tenant()),
                record.encode_to_vec().into(),
                PutOptions::default(),
            )
            .await
            .expect("seed");
        match set_tenant_config(legacy.as_ref(), &tenant(), &base, 5).await {
            Err(TenantConfigError::InvalidStorageLayoutConfig { source, .. }) => {
                assert_eq!(source, outside)
            }
            other => panic!("expected a storage-layout refusal, got {other:?}"),
        }
    }

    /// A clear needs a key to clear. A never-set key refuses with
    /// `ClusteringKeyNeverSet`; a cleared key, and the cleared form a scope
    /// change gives a never-set key, refuse with `ClusteringKeyAlreadyCleared`
    /// at the stored generation. Neither refusal changes the config, so the
    /// generation does not move.
    #[tokio::test]
    async fn a_clear_of_an_absent_key_is_refused() {
        let v3 = StorageLayoutWrite::ReadersRolledOut;
        let mut never = TenantConfig::new(TenantLifecycleState::Active);
        assert_eq!(
            never.clear_clustering_key(v3),
            Err(StorageLayoutConfigError::ClusteringKeyNeverSet)
        );
        assert_eq!(never, TenantConfig::new(TenantLifecycleState::Active));

        let mut cleared =
            decoded_v3_with_stored_key(Some(vec![str_col("a")]), &[], UNSPECIFIED, 10).await;
        let before = cleared.clone();
        assert_eq!(
            cleared.clear_clustering_key(v3),
            Err(StorageLayoutConfigError::ClusteringKeyAlreadyCleared { generation: 10 })
        );
        assert_eq!(cleared, before);
        assert_eq!(cleared.clustering_generation(), 10);

        let mut scoped = TenantConfig::new(TenantLifecycleState::Active);
        scoped.set_bloom_scope(BloomScope::Text, v3).expect("set");
        assert_eq!(
            scoped.clear_clustering_key(v3),
            Err(StorageLayoutConfigError::ClusteringKeyAlreadyCleared { generation: 1 })
        );
        assert_eq!(scoped.clustering_generation(), 1);
    }

    /// The writer refusal `set_tenant_config` raises for a field produced
    /// without the opt-in names the setter that produces the field, with
    /// `ReadersRolledOut`, since `set_tenant_config` takes no opt-in itself.
    #[tokio::test]
    async fn writer_cannot_emit_names_the_setter_and_the_opt_in() {
        let disabled = StorageLayoutWrite::Disabled;
        let with_key = TenantConfig {
            typed_attr_columns: Some(vec![str_col("a")]),
            stored_clustering_key: Some(StoredClusteringKey {
                columns: names(&["a"]),
                bucket_width: SIX_HOURS,
                generation: 1,
                write: disabled,
            }),
            ..TenantConfig::new(TenantLifecycleState::Active)
        };
        let with_scope = TenantConfig {
            stored_bloom_scope: StoredBloomScope::new(sysproto::BloomScope::Text as i32, disabled),
            ..TenantConfig::new(TenantLifecycleState::Active)
        };
        let tail = "given StorageLayoutWrite::ReadersRolledOut, and only once every process \
                    reading this bucket runs a release whose reader accepts version 3 (ADR-0066 R1)";
        for (cfg, expected) in [
            (
                with_key,
                format!(
                    "cannot set clustering_key without the storage-layout write opt-in: this \
                     build's config record writer stamps format_version 2 by default, and \
                     clustering_key needs a version-3 record, which a reader from a release that \
                     predates version 3 refuses. Produce clustering_key with \
                     TenantConfig::set_clustering_key or TenantConfig::clear_clustering_key {tail}"
                ),
            ),
            (
                with_scope,
                format!(
                    "cannot set bloom_scope without the storage-layout write opt-in: this \
                     build's config record writer stamps format_version 2 by default, and \
                     bloom_scope needs a version-3 record, which a reader from a release that \
                     predates version 3 refuses. Produce bloom_scope with \
                     TenantConfig::set_bloom_scope {tail}"
                ),
            ),
        ] {
            match set_tenant_config(mem().as_ref(), &tenant(), &cfg, 1).await {
                Err(TenantConfigError::InvalidStorageLayoutConfig { source, .. }) => {
                    assert_eq!(source.to_string(), expected)
                }
                other => panic!("expected the writer refusal, got {other:?}"),
            }
        }
    }

    /// The declared-column precedence: a present record's valid `Some` override
    /// wins, an empty override included; an absent record, an unset override, or
    /// an override that fails validation all fall through to the base columns.
    #[test]
    fn resolve_declared_columns_prefers_the_record_override() {
        let default = vec![str_col("d")];
        let with = |columns: Option<Vec<DeclaredTypedColumn>>| TenantConfig {
            typed_attr_columns: columns,
            ..TenantConfig::new(TenantLifecycleState::Active)
        };

        let overridden = with(Some(vec![str_col("a"), str_col("b")]));
        assert_eq!(
            resolve_declared_columns(Some(&overridden), &default),
            &[str_col("a"), str_col("b")][..]
        );
        let emptied = with(Some(Vec::new()));
        assert_eq!(resolve_declared_columns(Some(&emptied), &default), &[][..]);

        let unset = with(None);
        assert_eq!(
            resolve_declared_columns(Some(&unset), &default),
            &default[..]
        );
        assert_eq!(resolve_declared_columns(None, &default), &default[..]);

        let duplicated = with(Some(vec![str_col("a"), str_col("a")]));
        assert_eq!(
            resolve_declared_columns(Some(&duplicated), &default),
            &default[..]
        );
    }

    /// A key column name that is not valid UTF-8 makes the record invalid
    /// protobuf, so it fails record decode rather than the accessor.
    #[tokio::test]
    async fn a_key_column_that_is_not_utf8_fails_record_decode() {
        let mut record = build_record(
            &tenant(),
            &TenantConfig::new(TenantLifecycleState::Active),
            0,
            0,
        );
        record.format_version = 3;
        record.clustering_key = Some(sysproto::ClusteringKeyConfig {
            columns: vec!["\u{1}KEY\u{1}".into()],
            bucket_width: SIX_HOURS,
            generation: 1,
        });
        let mut bytes = record.encode_to_vec();
        let at = bytes
            .windows(5)
            .position(|w| w == b"\x01KEY\x01")
            .expect("the column name is in the encoding");
        bytes[at] = 0xFF;
        let store = mem();
        store
            .put(&config_key(&tenant()), bytes.into(), PutOptions::default())
            .await
            .expect("seed record");
        let err = read_config(store.as_ref(), &tenant())
            .await
            .expect_err("invalid UTF-8 is invalid protobuf");
        assert!(
            matches!(err, TenantConfigError::Decode { .. }),
            "got: {err}"
        );
    }

    /// Re-declare the stored config's typed columns as `columns` and write it
    /// at the generation it was read at.
    async fn redeclare(
        store: &dyn ObjectStoreBackend,
        columns: &[(&str, DeclaredColumnType)],
    ) -> Result<SetOutcome, TenantConfigError> {
        let mut cfg = read_config(store, &tenant())
            .await
            .expect("read")
            .expect("present")
            .0;
        cfg.typed_attr_columns = Some(
            columns
                .iter()
                .map(|(key, ty)| DeclaredTypedColumn {
                    key: (*key).into(),
                    ty: *ty,
                })
                .collect(),
        );
        set_tenant_config(store, &tenant(), &cfg, 2).await
    }

    /// The stored clustering key state and bloom scope.
    async fn stored_layout(store: &dyn ObjectStoreBackend) -> (ClusteringKeyState, BloomScope) {
        let cfg = read_config(store, &tenant())
            .await
            .expect("read")
            .expect("present")
            .0;
        (
            cfg.clustering_key().expect("valid key"),
            cfg.bloom_scope().expect("known scope"),
        )
    }

    /// A store holding a config that declares `a:str`, keys on `a` at six-hour
    /// buckets, and carries `scope`, at the generation those setters gave it.
    async fn keyed_on_a(scope: BloomScope) -> Arc<dyn ObjectStoreBackend> {
        let v3 = StorageLayoutWrite::ReadersRolledOut;
        let store = mem();
        let mut cfg = TenantConfig {
            typed_attr_columns: Some(vec![str_col("a")]),
            ..TenantConfig::new(TenantLifecycleState::Active)
        };
        cfg.set_clustering_key(names(&["a"]), ClusteringBucketWidth::SixHours, v3)
            .expect("set key");
        cfg.set_bloom_scope(scope, v3).expect("set scope");
        set_tenant_config(store.as_ref(), &tenant(), &cfg, 1)
            .await
            .expect("seed");
        store
    }

    fn key_a_at(generation: u64) -> ClusteringKeyState {
        ClusteringKeyState::Set(ClusteringKey {
            columns: names(&["a"]),
            bucket_width: ClusteringBucketWidth::SixHours,
            generation,
        })
    }

    /// Under the undeclared scope the writer leaves out of the bloom filter
    /// every string column whose name is declared, whatever the declared type,
    /// so a write that adds or removes a declared name at the stored generation
    /// takes the next generation, the key's columns and width unchanged. A
    /// retype or a reorder keeps the names, the coverage and the generation.
    /// The gate still runs at the stored generation first, so dropping or
    /// retyping a key column alongside a name change is refused as before.
    #[tokio::test]
    async fn an_undeclared_scope_takes_a_generation_when_the_declared_names_change() {
        use DeclaredColumnType::{I64, Str};
        let store = keyed_on_a(BloomScope::Undeclared).await;
        let store = store.as_ref();
        assert_eq!(
            stored_layout(store).await,
            (key_a_at(2), BloomScope::Undeclared)
        );

        redeclare(store, &[("a", Str), ("b", Str)])
            .await
            .expect("add b:str");
        assert_eq!(
            stored_layout(store).await,
            (key_a_at(3), BloomScope::Undeclared)
        );
        redeclare(store, &[("a", Str), ("b", Str), ("c", I64)])
            .await
            .expect("add c:i64");
        assert_eq!(stored_layout(store).await.0, key_a_at(4));
        redeclare(store, &[("a", Str), ("b", I64), ("c", I64)])
            .await
            .expect("retype b");
        assert_eq!(stored_layout(store).await.0, key_a_at(4));
        redeclare(store, &[("c", I64), ("b", I64), ("a", Str)])
            .await
            .expect("reorder");
        assert_eq!(stored_layout(store).await.0, key_a_at(4));
        redeclare(store, &[("a", Str), ("b", I64)])
            .await
            .expect("remove c");
        assert_eq!(
            stored_layout(store).await,
            (key_a_at(5), BloomScope::Undeclared)
        );

        let refused = |result: Result<SetOutcome, TenantConfigError>| match result {
            Err(TenantConfigError::InvalidStorageLayoutConfig { source, .. }) => source,
            other => panic!("expected a storage-layout refusal, got {other:?}"),
        };
        assert_eq!(
            refused(redeclare(store, &[("b", I64)]).await),
            StorageLayoutConfigError::ClusteringKeyColumnRemoved { column: "a".into() }
        );
        assert_eq!(
            refused(redeclare(store, &[("a", I64), ("b", I64), ("d", Str)]).await),
            StorageLayoutConfigError::ClusteringKeyColumnRetyped {
                column: "a".into(),
                from: Str,
                to: I64,
            }
        );
        assert_eq!(
            stored_layout(store).await.0,
            key_a_at(5),
            "refusals write nothing"
        );
    }

    /// A key never set under the undeclared scope sits in the cleared form at
    /// the scope's generation, and a declared name change moves it to the next
    /// generation still cleared.
    #[tokio::test]
    async fn an_undeclared_scope_without_a_key_takes_a_generation_in_the_cleared_form() {
        let v3 = StorageLayoutWrite::ReadersRolledOut;
        let store = mem();
        let mut cfg = TenantConfig::new(TenantLifecycleState::Active);
        cfg.set_bloom_scope(BloomScope::Undeclared, v3)
            .expect("set");
        set_tenant_config(store.as_ref(), &tenant(), &cfg, 1)
            .await
            .expect("seed");
        redeclare(store.as_ref(), &[("b", DeclaredColumnType::Str)])
            .await
            .expect("add b");
        assert_eq!(
            stored_layout(store.as_ref()).await,
            (
                ClusteringKeyState::Cleared { generation: 2 },
                BloomScope::Undeclared
            )
        );
    }

    /// Under the text and all scopes the declared names decide no coverage, so
    /// adding or removing a declared column of either type keeps the generation.
    #[tokio::test]
    async fn text_and_all_scopes_keep_the_generation_across_declared_name_changes() {
        use DeclaredColumnType::{I64, Str};
        for (scope, generation) in [(BloomScope::Text, 2), (BloomScope::All, 1)] {
            let store = keyed_on_a(scope).await;
            let store = store.as_ref();
            assert_eq!(stored_layout(store).await, (key_a_at(generation), scope));
            redeclare(store, &[("a", Str), ("b", Str)])
                .await
                .expect("add b");
            redeclare(store, &[("a", Str), ("b", Str), ("c", I64)])
                .await
                .expect("add c");
            redeclare(store, &[("a", Str), ("c", I64)])
                .await
                .expect("remove b");
            assert_eq!(
                stored_layout(store).await,
                (key_a_at(generation), scope),
                "{scope:?}"
            );
        }
    }

    /// `write_if_unchanged` writes only over the record version the config was
    /// read at. A record another writer changed, deleted or created since is a
    /// `CasConflict` saying to re-read and retry, and writes nothing; at the
    /// version just read it writes.
    #[tokio::test]
    async fn write_if_unchanged_refuses_a_record_that_moved_since_the_read() {
        let store = mem();
        let key = config_key(&tenant());
        let read = || async {
            read_config(store.as_ref(), &tenant())
                .await
                .expect("read")
                .expect("present")
        };
        let bytes = || async { store.get(&key, GetRange::Full).await.expect("present").data };
        #[track_caller]
        fn conflict(result: Result<SetOutcome, TenantConfigError>) {
            match result {
                Err(err @ TenantConfigError::CasConflict { .. }) => {
                    assert!(err.to_string().contains("re-read and retry"), "got: {err}");
                }
                other => panic!("expected a CAS conflict, got {other:?}"),
            }
        }
        let seed = TenantConfig {
            retention_ns: Some(1),
            ..TenantConfig::new(TenantLifecycleState::Active)
        };
        set_tenant_config(store.as_ref(), &tenant(), &seed, 1)
            .await
            .expect("seed");

        let (mine, version) = read().await;
        let theirs = TenantConfig {
            retention_ns: Some(2),
            ..mine.clone()
        };
        set_tenant_config(store.as_ref(), &tenant(), &theirs, 2)
            .await
            .expect("the other write");
        let moved = bytes().await;
        let mine = TenantConfig {
            max_active_series: Some(7),
            ..mine
        };
        conflict(
            mine.write_if_unchanged(store.as_ref(), &tenant(), Some(&version), 3)
                .await,
        );
        assert_eq!(bytes().await, moved, "the refusal writes nothing");

        let (fresh, version) = read().await;
        let fresh = TenantConfig {
            max_active_series: Some(7),
            ..fresh
        };
        assert_eq!(
            fresh
                .write_if_unchanged(store.as_ref(), &tenant(), Some(&version), 4)
                .await
                .expect("unchanged"),
            SetOutcome::Updated
        );
        let (written, version) = read().await;
        assert_eq!(
            (written.retention_ns, written.max_active_series),
            (Some(2), Some(7))
        );

        store.delete(&key).await.expect("delete");
        conflict(
            written
                .write_if_unchanged(store.as_ref(), &tenant(), Some(&version), 5)
                .await,
        );
        assert!(
            read_config(store.as_ref(), &tenant())
                .await
                .expect("read")
                .is_none(),
            "a deleted record is not re-created"
        );

        set_tenant_config(store.as_ref(), &tenant(), &seed, 6)
            .await
            .expect("another writer creates it");
        let created = bytes().await;
        conflict(
            written
                .write_if_unchanged(store.as_ref(), &tenant(), None, 7)
                .await,
        );
        assert_eq!(bytes().await, created, "the refusal writes nothing");

        let empty = mem();
        assert_eq!(
            written
                .write_if_unchanged(empty.as_ref(), &tenant(), None, 8)
                .await
                .expect("still absent"),
            SetOutcome::Created
        );
    }

    // ---- ADR-2707: key_index (TypedAttrColumn field 3) and index_trace_id (field 15) ----

    fn typed(key: &str, ty: DeclaredColumnType) -> DeclaredTypedColumn {
        DeclaredTypedColumn {
            key: key.into(),
            ty,
        }
    }

    fn key_index_declared() -> TenantConfig {
        TenantConfig {
            typed_attr_columns: Some(vec![
                typed("user_id", DeclaredColumnType::I64),
                typed("request_id", DeclaredColumnType::Str),
                typed("blob", DeclaredColumnType::Bytes),
                typed("is_error", DeclaredColumnType::Bool),
            ]),
            ..TenantConfig::new(TenantLifecycleState::Active)
        }
    }

    /// A BOOL column is refused by the setter with a typed error naming the
    /// column, before the opt-in is looked at, and the config is unchanged; the
    /// write gate refuses the same column carried on a stored record.
    #[tokio::test]
    async fn key_index_refuses_a_bool_column_naming_it() {
        let mut cfg = key_index_declared();
        let before = cfg.clone();
        assert_eq!(
            cfg.set_key_index_columns(names(&["is_error"]), StorageLayoutWrite::ReadersRolledOut),
            Err(StorageLayoutConfigError::KeyIndexIneligibleType {
                column: "is_error".into(),
                ty: DeclaredColumnType::Bool,
            })
        );
        assert_eq!(cfg, before, "a refused setter changes nothing");
        let message = StorageLayoutConfigError::KeyIndexIneligibleType {
            column: "is_error".into(),
            ty: DeclaredColumnType::Bool,
        }
        .to_string();
        assert!(message.contains("\"is_error\""), "{message}");

        // A record whose typed column carries key_index on a BOOL column
        // decodes, the accessor refuses it, and a rewrite is refused.
        let mut record = build_record(&tenant(), &key_index_declared(), 0, 0);
        record.format_version = 4;
        for column in &mut record
            .typed_attr_columns
            .as_mut()
            .expect("declared")
            .columns
        {
            column.key_index = column.key == "is_error";
        }
        let decoded = store_and_read(&record).await;
        assert_eq!(
            decoded.key_index_columns(),
            Err(StorageLayoutConfigError::KeyIndexIneligibleType {
                column: "is_error".into(),
                ty: DeclaredColumnType::Bool,
            })
        );
        let err = set_tenant_config(mem().as_ref(), &tenant(), &decoded, 1)
            .await
            .expect_err("the write gate refuses a BOOL key-index column");
        assert!(
            matches!(
                err,
                TenantConfigError::InvalidStorageLayoutConfig {
                    source: StorageLayoutConfigError::KeyIndexIneligibleType { ref column, .. },
                    ..
                } if column == "is_error"
            ),
            "got: {err}"
        );
    }

    /// An undeclared column, a repeated column, and more columns than the
    /// section can name are each refused with their own typed error.
    #[test]
    fn key_index_refuses_undeclared_repeated_and_too_many_columns() {
        let rolled = StorageLayoutWrite::ReadersRolledOut;
        let mut cfg = key_index_declared();
        assert_eq!(
            cfg.set_key_index_columns(names(&["missing"]), rolled),
            Err(StorageLayoutConfigError::UndeclaredKeyIndexColumn {
                column: "missing".into()
            })
        );
        assert_eq!(
            cfg.set_key_index_columns(names(&["user_id", "user_id"]), rolled),
            Err(StorageLayoutConfigError::DuplicateKeyIndexColumn {
                column: "user_id".into()
            })
        );
        let many: Vec<String> = (0..=MAX_KEY_INDEX_COLUMNS)
            .map(|i| format!("c{i:03}"))
            .collect();
        let mut wide = TenantConfig {
            typed_attr_columns: Some(
                many.iter()
                    .map(|k| typed(k, DeclaredColumnType::I64))
                    .collect(),
            ),
            ..TenantConfig::new(TenantLifecycleState::Active)
        };
        assert_eq!(
            wide.set_key_index_columns(many.clone(), rolled),
            Err(StorageLayoutConfigError::TooManyKeyIndexColumns {
                count: MAX_KEY_INDEX_COLUMNS + 1,
                max: MAX_KEY_INDEX_COLUMNS,
            })
        );
        wide.set_key_index_columns(many[..MAX_KEY_INDEX_COLUMNS].to_vec(), rolled)
            .expect("exactly the limit is accepted");

        let at_cap = "k".repeat(MAX_KEY_INDEX_COLUMN_KEY_LEN);
        let over_cap = "k".repeat(MAX_KEY_INDEX_COLUMN_KEY_LEN + 1);
        let mut long = TenantConfig {
            typed_attr_columns: Some(vec![
                typed(&at_cap, DeclaredColumnType::Str),
                typed(&over_cap, DeclaredColumnType::Str),
            ]),
            ..TenantConfig::new(TenantLifecycleState::Active)
        };
        assert_eq!(
            long.set_key_index_columns(vec![over_cap.clone()], rolled),
            Err(StorageLayoutConfigError::KeyIndexColumnKeyTooLong {
                len: MAX_KEY_INDEX_COLUMN_KEY_LEN + 1,
                max: MAX_KEY_INDEX_COLUMN_KEY_LEN,
            })
        );
        long.set_key_index_columns(vec![at_cap], rolled)
            .expect("a key of exactly the limit is accepted");
    }

    /// Without the opt-in, both setters refuse with the writer error naming
    /// version 4, and `set_tenant_config` refuses a config carrying either
    /// declaration without writing anything.
    #[tokio::test]
    async fn key_index_without_the_opt_in_is_refused() {
        let disabled = StorageLayoutWrite::Disabled;
        let mut cfg = key_index_declared();
        let before = cfg.clone();
        assert_eq!(
            cfg.set_key_index_columns(names(&["user_id"]), disabled),
            Err(StorageLayoutConfigError::WriterCannotEmit {
                field: "key_index",
                writer_version: 2,
                required: 4,
            })
        );
        assert_eq!(
            cfg.set_index_trace_id(true, disabled),
            Err(StorageLayoutConfigError::WriterCannotEmit {
                field: "index_trace_id",
                writer_version: 2,
                required: 4,
            })
        );
        assert_eq!(cfg, before, "a refused setter changes nothing");
        cfg.set_key_index_columns(Vec::new(), disabled)
            .expect("turning the column index off needs no opt-in");
        cfg.set_index_trace_id(false, disabled)
            .expect("turning the trace_id index off needs no opt-in");

        let with_columns = TenantConfig {
            stored_key_index: StoredKeyIndex {
                columns: ["user_id".to_string()].into_iter().collect(),
                columns_write: disabled,
                ..StoredKeyIndex::default()
            },
            ..before.clone()
        };
        let with_trace = TenantConfig {
            stored_key_index: StoredKeyIndex {
                trace_id: true,
                trace_id_write: disabled,
                ..StoredKeyIndex::default()
            },
            ..before.clone()
        };
        for (cfg, field) in [(with_columns, "key_index"), (with_trace, "index_trace_id")] {
            let store = mem();
            let err = set_tenant_config(store.as_ref(), &tenant(), &cfg, 1)
                .await
                .expect_err("the writer cannot emit a key-index declaration");
            match err {
                TenantConfigError::InvalidStorageLayoutConfig {
                    source:
                        StorageLayoutConfigError::WriterCannotEmit {
                            field: got,
                            writer_version: 2,
                            required: 4,
                        },
                    ..
                } => assert_eq!(got, field),
                other => panic!("{field}: got {other}"),
            }
            assert!(
                read_config(store.as_ref(), &tenant())
                    .await
                    .expect("read")
                    .is_none(),
                "{field}: nothing persists"
            );
        }
    }

    async fn stored_record(store: &dyn ObjectStoreBackend) -> sysproto::TenantConfigRecord {
        let bytes = store
            .get(&config_key(&tenant()), GetRange::Full)
            .await
            .expect("read back")
            .data;
        sysproto::TenantConfigRecord::decode(bytes.as_ref()).expect("decode")
    }

    /// With the opt-in, a record carrying key_index and index_trace_id is
    /// stamped 4 on the wire, carries both fields, and reads back with the same
    /// columns in declaration order; a rewrite of the read-back config succeeds
    /// at 4. Clearing both drops the stamp back to 2.
    #[tokio::test]
    async fn key_index_with_the_opt_in_stamps_four_and_reads_back() {
        let rolled = StorageLayoutWrite::ReadersRolledOut;
        let mut cfg = key_index_declared();
        cfg.set_key_index_columns(names(&["request_id", "user_id", "blob"]), rolled)
            .expect("opted in");
        cfg.set_index_trace_id(true, rolled).expect("opted in");
        let store = mem();
        set_tenant_config(store.as_ref(), &tenant(), &cfg, 1)
            .await
            .expect("write");

        let record = stored_record(store.as_ref()).await;
        assert_eq!(record.format_version, 4);
        assert!(record.index_trace_id);
        let flagged: Vec<(&str, bool)> = record
            .typed_attr_columns
            .as_ref()
            .expect("declared")
            .columns
            .iter()
            .map(|c| (c.key.as_str(), c.key_index))
            .collect();
        assert_eq!(
            flagged,
            vec![
                ("user_id", true),
                ("request_id", true),
                ("blob", true),
                ("is_error", false)
            ]
        );

        let (read, _) = read_config(store.as_ref(), &tenant())
            .await
            .expect("read")
            .expect("present");
        assert_eq!(
            read.key_index_columns().expect("valid"),
            vec![
                typed("user_id", DeclaredColumnType::I64),
                typed("request_id", DeclaredColumnType::Str),
                typed("blob", DeclaredColumnType::Bytes),
            ]
        );
        assert!(read.index_trace_id());

        set_tenant_config(store.as_ref(), &tenant(), &read, 2)
            .await
            .expect("a version-4 record read back rewrites unchanged");
        assert_eq!(stored_record(store.as_ref()).await, {
            let mut expected = record.clone();
            expected.updated_unix_ns = 2;
            expected
        });

        let mut cleared = read.clone();
        cleared
            .set_key_index_columns(Vec::new(), StorageLayoutWrite::Disabled)
            .expect("off");
        cleared
            .set_index_trace_id(false, StorageLayoutWrite::Disabled)
            .expect("off");
        set_tenant_config(store.as_ref(), &tenant(), &cleared, 3)
            .await
            .expect("write cleared");
        let record = stored_record(store.as_ref()).await;
        assert_eq!(
            record.format_version, 2,
            "no layout field left to stamp 3 or 4"
        );
        assert!(!record.index_trace_id);
        assert!(
            record
                .typed_attr_columns
                .expect("declared")
                .columns
                .iter()
                .all(|c| !c.key_index)
        );
    }

    /// A record below version 4 that carries either field (a writer outside
    /// the readers-first rollout) decodes, but a whole-record rewrite of it is
    /// refused: its parts carry no opt-in.
    #[tokio::test]
    async fn a_record_below_four_carrying_a_key_index_is_refused_on_rewrite() {
        let mut columns = build_record(&tenant(), &key_index_declared(), 0, 0);
        columns.format_version = 3;
        for column in &mut columns
            .typed_attr_columns
            .as_mut()
            .expect("declared")
            .columns
        {
            column.key_index = column.key == "user_id";
        }
        let mut trace = build_record(&tenant(), &key_index_declared(), 0, 0);
        trace.format_version = 3;
        trace.index_trace_id = true;
        for (record, field) in [(columns, "key_index"), (trace, "index_trace_id")] {
            let decoded = store_and_read(&record).await;
            let err = set_tenant_config(mem().as_ref(), &tenant(), &decoded, 1)
                .await
                .expect_err("a below-4 record carrying the field is refused");
            match err {
                TenantConfigError::InvalidStorageLayoutConfig {
                    source:
                        StorageLayoutConfigError::WriterCannotEmit {
                            field: got,
                            required: 4,
                            ..
                        },
                    ..
                } => assert_eq!(got, field),
                other => panic!("{field}: got {other}"),
            }
        }
    }
}
