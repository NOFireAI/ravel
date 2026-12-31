//! The durable activation record `sys/compat` and a process's view of it
//! (ADR-4233 decisions 3 and 4).
//!
//! `sys/compat` is a class C record: protobuf, `format_version` 1, replaced
//! only by a CAS on the store version, and authenticated by a MAC under the
//! deployment key like the heartbeat records. It holds one entry per format
//! family with the version writers emit, and one store-wide `compat_epoch`
//! raised by every activation of any family.
//!
//! The values writers act on are monotone: `compat_epoch`, each family's
//! `active_write_version` and `activated_epoch`, and the certificate's
//! version. [`activate_family`] raises one family by exactly one and the
//! epoch by one; [`update_compat`] refuses any change that would lower one of
//! those or drop a family entry. Other fields are not guarded here: the
//! baseline release, `max_publish_lifetime_ns` and `adopted` are written by
//! `compat init`, and a same-version re-certify (ADR-4233 decision 7) replaces
//! the certificate, resets `late_writes_verified_through_unix_ns` and clears
//! `contradicted`. A
//! [`CompatView`] never lowers a value it has seen in this run, whatever a
//! later read returns.
//!
//! The MAC is `blake3::keyed_hash(record_key, claim)` with
//! `record_key = blake3::derive_key(`[`COMPAT_RECORD_KEY_CONTEXT`]`,
//! file_key)`, one key per configured file key: the first mints, any
//! verifies. The claim is built from field values, not from the encoded
//! bytes, so it does not depend on protobuf field order. All integers are
//! big-endian; each string or byte field is a u64 length followed by its
//! bytes; a repeated field is a u64 count followed by its entries; an
//! optional message is a one-byte presence flag followed by its fields:
//!
//! ```text
//! format_version u32, baseline_release_major u32, baseline_release_minor u32,
//! compat_epoch u64, max_publish_lifetime_ns i64,
//! families: count, then per family:
//!   family str, active_write_version u32, activated_epoch u64,
//!   activated_unix_ns i64, activated_by str,
//!   certificate: present u8, then version u32, certified_unix_ns i64,
//!     member_count u64, newest_created_unix_ns i64, buckets_scanned u64,
//!     tenant_set_digest bytes,
//!   fence_complete_unix_ns i64, late_writes_verified_through_unix_ns i64,
//!   contradicted u8,
//! adopted: count, then per entry: family str, version u32, count u64
//! ```
//!
//! A record whose `format_version` is above [`COMPAT_MAX_READ_VERSION`] is
//! [`CompatError::CompatRecordNewer`] before its MAC is checked: a newer
//! release may authenticate a claim this build cannot rebuild, and a newer
//! record is never read as absent and never overwritten.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::time::Duration;

use bytes::Bytes;
use parking_lot::RwLock;
use prost::Message;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutMode, PutOptions, StoreError, Version};
use ravel_proto::sys::v1 as sysproto;

use crate::snapshot_format::{
    HEAD_FOLD_MAX_WRITE_VERSION, HEAD_FORMAT_VERSION_3, HEAD_FORMAT_VERSIONS,
};

/// The object key of the store-wide activation record.
pub const COMPAT_KEY: &str = "sys/compat";

/// The `format_version` this build stamps on `sys/compat`.
pub const COMPAT_FORMAT_VERSION: u32 = 1;
/// The lowest `sys/compat` `format_version` this build reads.
pub const COMPAT_MIN_READ_VERSION: u32 = 1;
/// The highest `sys/compat` `format_version` this build reads. Above it the
/// read is [`CompatError::CompatRecordNewer`].
pub const COMPAT_MAX_READ_VERSION: u32 = 1;

/// The `blake3::derive_key` context the `sys/compat` MAC keys are derived
/// under. Distinct from every other record context, so a MAC minted for one
/// record kind never verifies as another.
pub const COMPAT_RECORD_KEY_CONTEXT: &str = "ravel compat record v1";

/// The hard staleness horizon `H`: a writer refuses to start encoding an
/// object, and refuses every PUT attempt, once its last successful read of
/// `sys/compat` is at least this old.
pub const COMPAT_VIEW_HORIZON: Duration = Duration::from_secs(10 * 60);
/// [`COMPAT_VIEW_HORIZON`] in nanoseconds.
pub const COMPAT_VIEW_HORIZON_NS: i64 = 10 * 60 * 1_000_000_000;

/// How often a process re-reads `sys/compat`: the `GenerationSwitch`
/// refresh interval.
pub const DEFAULT_COMPAT_REFRESH_INTERVAL: Duration = Duration::from_secs(60);

/// Data families (decision 2).
pub const FAMILY_RSEG: &str = "rseg";
pub const FAMILY_RLOG: &str = "rlog";
pub const FAMILY_RSPAN: &str = "rspan";
/// Catalog families (decision 8).
pub const FAMILY_CATALOG_HEAD: &str = "catalog-head";
pub const FAMILY_CSNAP: &str = "csnap";
pub const FAMILY_NPOST: &str = "npost";
pub const FAMILY_CSTAT: &str = "cstat";
pub const FAMILY_KIDX: &str = "kidx";
/// Record families.
pub const FAMILY_COMMIT_RECORD: &str = "commit-record";
pub const FAMILY_COMPACTION_RECORD: &str = "compaction-record";
pub const FAMILY_REWRITE_RECORD: &str = "rewrite-record";
pub const FAMILY_RETENTION_TOMBSTONE: &str = "retention-tombstone";
/// The derived-index container (ADR-5255 decision 6).
pub const FAMILY_DIDX: &str = "didx";
/// The metrics rollup part and manifest, `.rday` and `.rroot` (ADR-0118).
pub const FAMILY_ROLLUP: &str = "rollup";

/// The `didx` container versions this build writes (ADR-5255 decision 6).
/// Version 0 is not among them: it is the family's baseline, "write no
/// index", and is never stored in a `sys/compat` entry.
pub const DIDX_CONTAINER_VERSIONS: [u16; 1] = [1];

/// The active `rollup` versions [`rollup_gate`] opens for: version 1 means
/// envelope version 1 of both rollup objects. Version 0 is the family's
/// baseline, "write nothing", and is never stored in a `sys/compat` entry.
pub const ROLLUP_FAMILY_VERSIONS: [u16; 1] = [1];

/// The families whose baseline is version 0, "write nothing" (ADR-4233,
/// ADR-5255 amendment, ADR-0118). `compat init` writes no entry for one, a missing
/// entry reads as active at 0, and `compat activate` inserts the entry at
/// version 1.
pub const BASELINE_ZERO_FAMILIES: [&str; 2] = [FAMILY_DIDX, FAMILY_ROLLUP];

/// Whether `family` is a family this build knows whose baseline is 0.
pub fn is_baseline_zero_family(family: &str) -> bool {
    BASELINE_ZERO_FAMILIES.contains(&family)
}

/// The activations that must already hold before `family` may be activated
/// at `version`: each `(family, minimum active version)`, in the order an
/// operator runs them (ADR-5255 decision 6). `didx` at any version needs
/// `compaction-record` at 3 and `rewrite-record` at 2, because only those
/// record versions can name an index. `rewrite-record` at 2 or more needs
/// `compaction-record` at 3, so the binary-rollback limit starts at
/// `compaction-record` 3: a build older than release R writes only
/// `rewrite-record` 1 and would refuse every erasure rewrite. `rollup` at any
/// version needs `catalog-head` at 3, the only HEAD version that names a
/// rollup manifest (ADR-0118).
pub fn activation_prerequisites(family: &str, version: u32) -> &'static [(&'static str, u32)] {
    const DIDX: [(&str, u32); 2] = [(FAMILY_COMPACTION_RECORD, 3), (FAMILY_REWRITE_RECORD, 2)];
    const REWRITE_RECORD_2: [(&str, u32); 1] = [(FAMILY_COMPACTION_RECORD, 3)];
    const ROLLUP: [(&str, u32); 1] = [(FAMILY_CATALOG_HEAD, HEAD_FORMAT_VERSION_3)];
    match family {
        FAMILY_DIDX if version >= 1 => &DIDX,
        FAMILY_ROLLUP if version >= 1 => &ROLLUP,
        FAMILY_REWRITE_RECORD if version >= 2 => &REWRITE_RECORD_2,
        _ => &[],
    }
}

/// The first prerequisite of activating `family` at `version` that `record`
/// does not meet, as `(family, minimum, active)`; `active` is 0 for a family
/// with no entry. `None` when every prerequisite holds.
pub fn missing_activation_prerequisite(
    record: &sysproto::CompatRecord,
    family: &str,
    version: u32,
) -> Option<(&'static str, u32, u32)> {
    activation_prerequisites(family, version)
        .iter()
        .find_map(|(needed, minimum)| {
            let active = record
                .families
                .iter()
                .find(|f| f.family == *needed)
                .map_or(0, |f| f.active_write_version);
            (active < *minimum).then_some((*needed, *minimum, active))
        })
}

/// Every family name this build knows, in a fixed order.
pub const KNOWN_FAMILIES: [&str; 14] = [
    FAMILY_RSEG,
    FAMILY_RLOG,
    FAMILY_RSPAN,
    FAMILY_CATALOG_HEAD,
    FAMILY_CSNAP,
    FAMILY_NPOST,
    FAMILY_CSTAT,
    FAMILY_KIDX,
    FAMILY_COMMIT_RECORD,
    FAMILY_COMPACTION_RECORD,
    FAMILY_REWRITE_RECORD,
    FAMILY_RETENTION_TOMBSTONE,
    FAMILY_DIDX,
    FAMILY_ROLLUP,
];

/// Whether `family` is a well-formed family name: non-empty, lowercase ASCII
/// letters, digits and `-`. Names this build does not know are well-formed
/// too; a newer release may add a family.
pub fn is_valid_family_name(family: &str) -> bool {
    !family.is_empty()
        && family
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// Whether a certificate written at `certified_unix_ns` is still waiting on a
/// late-write pass: uncontradicted, with the watermark not strictly past
/// `certified_unix_ns`. This is the retired-reader gate's
/// `WatermarkNotPastCensus` refusal (ADR-4233 decision 7), and `certify`
/// reports `FinalizationPending` only in this state. A contradicted
/// certificate is not pending: the gate refuses it as contradicted, and
/// `certify` drops its finalizing cursor instead of finishing floor raises.
pub fn certificate_finalization_pending(
    contradicted: bool,
    watermark_unix_ns: i64,
    certified_unix_ns: i64,
) -> bool {
    !contradicted && watermark_unix_ns <= certified_unix_ns
}

/// [`certificate_finalization_pending`] for a `sys/compat` family entry;
/// `false` when the entry carries no certificate.
pub fn finalization_pending(entry: &sysproto::CompatFamily) -> bool {
    entry.certificate.as_ref().is_some_and(|certificate| {
        certificate_finalization_pending(
            entry.contradicted,
            entry.late_writes_verified_through_unix_ns,
            certificate.certified_unix_ns,
        )
    })
}

/// The `sys/compat` MAC keys: one per configured file key, each
/// `blake3::derive_key(`[`COMPAT_RECORD_KEY_CONTEXT`]`, file_key)`. The first
/// mints; a MAC verifies under any of them. Never empty.
#[derive(Clone)]
pub struct CompatKeys {
    keys: Vec<[u8; 32]>,
}

impl CompatKeys {
    /// Derive one key per file key, in order. An empty list is
    /// [`CompatError::NoKeys`]: an unauthenticated record is never written or
    /// trusted.
    pub fn from_file_keys(file_keys: &[[u8; 32]]) -> Result<Self, CompatError> {
        if file_keys.is_empty() {
            return Err(CompatError::NoKeys);
        }
        let keys = file_keys
            .iter()
            .map(|file_key| blake3::derive_key(COMPAT_RECORD_KEY_CONTEXT, file_key))
            .collect();
        Ok(CompatKeys { keys })
    }

    fn mac(&self, claim: &[u8]) -> blake3::Hash {
        // `from_file_keys` refuses an empty list, so `keys[0]` always exists;
        // the fallback keeps the type total without a panic path.
        let mint = self.keys.first().copied().unwrap_or([0; 32]);
        blake3::keyed_hash(&mint, claim)
    }

    /// Each comparison is `blake3::Hash`'s constant-time equality.
    fn verifies(&self, claim: &[u8], presented: &blake3::Hash) -> bool {
        self.keys
            .iter()
            .any(|key| blake3::keyed_hash(key, claim) == *presented)
    }
}

impl std::fmt::Debug for CompatKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompatKeys")
            .field("keys", &self.keys.len())
            .finish()
    }
}

/// A failure reading or writing `sys/compat`.
#[derive(Debug, thiserror::Error)]
pub enum CompatError {
    #[error("{key}: object store: {source}")]
    Store {
        key: String,
        #[source]
        source: StoreError,
    },
    #[error("{key}: protobuf decode: {source}")]
    Decode {
        key: String,
        #[source]
        source: prost::DecodeError,
    },
    /// The record was written by a newer release. It is neither absent nor
    /// corrupt, and this build never overwrites it.
    #[error(
        "{key}: format_version {got} is newer than this build reads (up to {ceiling}); refusing to read or overwrite it"
    )]
    CompatRecordNewer { key: String, got: u32, ceiling: u32 },
    #[error("{key}: format_version {got} is below the lowest this build reads ({floor})")]
    VersionBelowFloor { key: String, got: u32, floor: u32 },
    #[error("{key}: record carries no MAC")]
    MissingMac { key: String },
    #[error("{key}: MAC does not verify under any configured file key")]
    BadMac { key: String },
    #[error("{key}: corrupt record: {defect}")]
    Corrupt { key: String, defect: String },
    #[error("{key}: already exists")]
    AlreadyExists { key: String },
    /// The record changed between the read and the CAS write. Retryable:
    /// re-read and re-apply.
    #[error("{key}: changed since it was read")]
    CasConflict { key: String },
    #[error("{key}: no record; `compat init` creates it")]
    RecordAbsent { key: String },
    #[error("{key}: the update would lower {what}")]
    WouldLower { key: String, what: String },
    #[error("family {family}: version {requested} is not above the active version {active}")]
    VersionNotAboveActive {
        family: String,
        active: u32,
        requested: u32,
    },
    #[error(
        "family {family}: version {requested} is more than one above the active version {active}"
    )]
    VersionJump {
        family: String,
        active: u32,
        requested: u32,
    },
    #[error("family {family} has no entry in {COMPAT_KEY}")]
    FamilyNotInRecord { family: String },
    /// Version 0 is a baseline-0 family's "write nothing"; no activation
    /// targets it.
    #[error("family {family}: version 0 is not an activation target")]
    ZeroVersion { family: String },
    /// A cross-family precondition of this activation does not hold:
    /// `requires` must be active at `minimum` or more first.
    #[error(
        "family {family} version {version} needs {requires} active at {minimum} or more; it is at {active}, so run compat activate --family {requires} --version {next} first"
    )]
    PrerequisiteNotActive {
        family: String,
        version: u32,
        requires: String,
        minimum: u32,
        active: u32,
        /// The next activation step of `requires`: activation moves one
        /// version at a time.
        next: u32,
    },
    #[error("{family:?} is not a family name (lowercase letters, digits and '-')")]
    FamilyInvalid { family: String },
    #[error("{key}: compat_epoch is exhausted")]
    EpochExhausted { key: String },
    #[error("no file keys configured; {COMPAT_KEY} cannot be authenticated")]
    NoKeys,
}

impl CompatError {
    pub fn is_retryable(&self) -> bool {
        match self {
            CompatError::Store { source, .. } => source.is_retryable(),
            CompatError::CasConflict { .. } => true,
            _ => false,
        }
    }

    /// Whether the store refused the request with a 403
    /// ([`StoreError::AccessDenied`], or [`StoreError::ClockSkewed`] for a
    /// rejected request clock). Every other failure, a 5xx, a timeout or a
    /// record this build cannot read included, is not.
    pub fn is_access_denied(&self) -> bool {
        matches!(
            self,
            CompatError::Store {
                source: StoreError::AccessDenied(_) | StoreError::ClockSkewed(_),
                ..
            }
        )
    }

    fn store(err: StoreError) -> Self {
        CompatError::Store {
            key: COMPAT_KEY.to_string(),
            source: err,
        }
    }

    fn corrupt(defect: impl Into<String>) -> Self {
        CompatError::Corrupt {
            key: COMPAT_KEY.to_string(),
            defect: defect.into(),
        }
    }
}

struct Claim(Vec<u8>);

impl Claim {
    fn u8(&mut self, v: u8) {
        self.0.push(v);
    }
    fn u32(&mut self, v: u32) {
        self.0.extend_from_slice(&v.to_be_bytes());
    }
    fn u64(&mut self, v: u64) {
        self.0.extend_from_slice(&v.to_be_bytes());
    }
    fn i64(&mut self, v: i64) {
        self.0.extend_from_slice(&v.to_be_bytes());
    }
    fn bytes(&mut self, v: &[u8]) {
        self.u64(v.len() as u64);
        self.0.extend_from_slice(v);
    }
}

fn claim(record: &sysproto::CompatRecord) -> Vec<u8> {
    let mut c = Claim(Vec::new());
    c.u32(record.format_version);
    c.u32(record.baseline_release_major);
    c.u32(record.baseline_release_minor);
    c.u64(record.compat_epoch);
    c.i64(record.max_publish_lifetime_ns);
    c.u64(record.families.len() as u64);
    for f in &record.families {
        c.bytes(f.family.as_bytes());
        c.u32(f.active_write_version);
        c.u64(f.activated_epoch);
        c.i64(f.activated_unix_ns);
        c.bytes(f.activated_by.as_bytes());
        match &f.certificate {
            None => c.u8(0),
            Some(cert) => {
                c.u8(1);
                c.u32(cert.version);
                c.i64(cert.certified_unix_ns);
                c.u64(cert.member_count);
                c.i64(cert.newest_created_unix_ns);
                c.u64(cert.buckets_scanned);
                c.bytes(&cert.tenant_set_digest);
            }
        }
        c.i64(f.fence_complete_unix_ns);
        c.i64(f.late_writes_verified_through_unix_ns);
        c.u8(u8::from(f.contradicted));
    }
    c.u64(record.adopted.len() as u64);
    for a in &record.adopted {
        c.bytes(a.family.as_bytes());
        c.u32(a.version);
        c.u64(a.count);
    }
    c.0
}

fn seal(record: &mut sysproto::CompatRecord, keys: &CompatKeys) {
    record.mac = keys.mac(&claim(record)).as_bytes().to_vec();
}

fn check_version(got: u32) -> Result<(), CompatError> {
    if got > COMPAT_MAX_READ_VERSION {
        return Err(CompatError::CompatRecordNewer {
            key: COMPAT_KEY.to_string(),
            got,
            ceiling: COMPAT_MAX_READ_VERSION,
        });
    }
    if got < COMPAT_MIN_READ_VERSION {
        return Err(CompatError::VersionBelowFloor {
            key: COMPAT_KEY.to_string(),
            got,
            floor: COMPAT_MIN_READ_VERSION,
        });
    }
    Ok(())
}

fn validate(record: &sysproto::CompatRecord) -> Result<(), CompatError> {
    let mut seen = HashSet::new();
    for f in &record.families {
        if !is_valid_family_name(&f.family) {
            return Err(CompatError::corrupt(format!(
                "family name {:?} is not a family name",
                f.family
            )));
        }
        if !seen.insert(f.family.as_str()) {
            return Err(CompatError::corrupt(format!(
                "family {} appears more than once",
                f.family
            )));
        }
        if f.activated_epoch > record.compat_epoch {
            return Err(CompatError::corrupt(format!(
                "family {} was activated at epoch {}, above the record's compat_epoch {}",
                f.family, f.activated_epoch, record.compat_epoch
            )));
        }
    }
    for a in &record.adopted {
        if !is_valid_family_name(&a.family) {
            return Err(CompatError::corrupt(format!(
                "adopted family name {:?} is not a family name",
                a.family
            )));
        }
    }
    Ok(())
}

/// Decode and authenticate the bytes of `sys/compat`, in this order: decode,
/// version check (a newer record is refused before its MAC), MAC, then the
/// structural checks.
pub fn decode_compat(
    bytes: &[u8],
    keys: &CompatKeys,
) -> Result<sysproto::CompatRecord, CompatError> {
    let record = sysproto::CompatRecord::decode(bytes).map_err(|source| CompatError::Decode {
        key: COMPAT_KEY.to_string(),
        source,
    })?;
    check_version(record.format_version)?;
    if record.mac.is_empty() {
        return Err(CompatError::MissingMac {
            key: COMPAT_KEY.to_string(),
        });
    }
    let presented: [u8; 32] =
        record
            .mac
            .as_slice()
            .try_into()
            .map_err(|_| CompatError::BadMac {
                key: COMPAT_KEY.to_string(),
            })?;
    if !keys.verifies(&claim(&record), &blake3::Hash::from_bytes(presented)) {
        return Err(CompatError::BadMac {
            key: COMPAT_KEY.to_string(),
        });
    }
    validate(&record)?;
    Ok(record)
}

/// Read `sys/compat`. Absent is `Ok(None)`; a newer record is
/// [`CompatError::CompatRecordNewer`], never absent.
pub async fn read_compat(
    store: &dyn ObjectStoreBackend,
    keys: &CompatKeys,
) -> Result<Option<(sysproto::CompatRecord, Version)>, CompatError> {
    match store.get(COMPAT_KEY, GetRange::Full).await {
        Ok(outcome) => Ok(Some((
            decode_compat(outcome.data.as_ref(), keys)?,
            outcome.version,
        ))),
        Err(StoreError::NotFound) => Ok(None),
        Err(err) => Err(CompatError::store(err)),
    }
}

/// Create `sys/compat` with `CreateIfAbsent`. Stamps
/// [`COMPAT_FORMAT_VERSION`] and the MAC; an existing record, whatever its
/// version, is [`CompatError::AlreadyExists`] and is left untouched.
pub async fn create_compat(
    store: &dyn ObjectStoreBackend,
    keys: &CompatKeys,
    mut record: sysproto::CompatRecord,
) -> Result<(sysproto::CompatRecord, Version), CompatError> {
    record.format_version = COMPAT_FORMAT_VERSION;
    validate(&record)?;
    seal(&mut record, keys);
    match store
        .put(
            COMPAT_KEY,
            Bytes::from(record.encode_to_vec()),
            PutOptions::create_if_absent(),
        )
        .await
    {
        Ok(outcome) => Ok((record, outcome.version)),
        Err(StoreError::AlreadyExists) => Err(CompatError::AlreadyExists {
            key: COMPAT_KEY.to_string(),
        }),
        Err(err) => Err(CompatError::store(err)),
    }
}

/// Refuse `after` if it lowers anything `before` holds: the epoch, a family's
/// active version or activation epoch, a family's certificate version, or a
/// family entry altogether.
fn check_monotone(
    before: &sysproto::CompatRecord,
    after: &sysproto::CompatRecord,
) -> Result<(), CompatError> {
    let lower = |what: String| CompatError::WouldLower {
        key: COMPAT_KEY.to_string(),
        what,
    };
    if after.compat_epoch < before.compat_epoch {
        return Err(lower(format!(
            "compat_epoch from {} to {}",
            before.compat_epoch, after.compat_epoch
        )));
    }
    for old in &before.families {
        let Some(new) = after.families.iter().find(|f| f.family == old.family) else {
            return Err(lower(format!("family {} by removing it", old.family)));
        };
        if new.active_write_version < old.active_write_version {
            return Err(lower(format!(
                "family {} active_write_version from {} to {}",
                old.family, old.active_write_version, new.active_write_version
            )));
        }
        if new.activated_epoch < old.activated_epoch {
            return Err(lower(format!(
                "family {} activated_epoch from {} to {}",
                old.family, old.activated_epoch, new.activated_epoch
            )));
        }
        if let Some(old_cert) = &old.certificate {
            let new_version = new.certificate.as_ref().map(|c| c.version);
            if new_version.is_none_or(|v| v < old_cert.version) {
                return Err(lower(format!(
                    "family {} certificate from version {}",
                    old.family, old_cert.version
                )));
            }
        }
    }
    Ok(())
}

/// One CAS update of `sys/compat`: read it, apply `change`, refuse anything
/// that lowers a value, re-stamp and re-MAC, and replace it only if the store
/// version is still the one read. An absent record is
/// [`CompatError::RecordAbsent`], a newer one
/// [`CompatError::CompatRecordNewer`], and a lost race
/// [`CompatError::CasConflict`]; none of them writes anything.
pub async fn update_compat<F>(
    store: &dyn ObjectStoreBackend,
    keys: &CompatKeys,
    change: F,
) -> Result<(sysproto::CompatRecord, Version), CompatError>
where
    F: FnOnce(&mut sysproto::CompatRecord) -> Result<(), CompatError>,
{
    let Some((before, version)) = read_compat(store, keys).await? else {
        return Err(CompatError::RecordAbsent {
            key: COMPAT_KEY.to_string(),
        });
    };
    let mut after = before.clone();
    change(&mut after)?;
    after.format_version = COMPAT_FORMAT_VERSION;
    check_monotone(&before, &after)?;
    validate(&after)?;
    seal(&mut after, keys);
    let opts = PutOptions {
        mode: PutMode::CasVersion(version),
        checksum: None,
    };
    match store
        .put(COMPAT_KEY, Bytes::from(after.encode_to_vec()), opts)
        .await
    {
        Ok(outcome) => Ok((after, outcome.version)),
        Err(StoreError::PreconditionFailed) => Err(CompatError::CasConflict {
            key: COMPAT_KEY.to_string(),
        }),
        Err(err) => Err(CompatError::store(err)),
    }
}

/// The [`CompatError::PrerequisiteNotActive`] for activating `family` at
/// `version` over `record`, if a prerequisite is missing.
pub fn check_activation_prerequisites(
    record: &sysproto::CompatRecord,
    family: &str,
    version: u32,
) -> Result<(), CompatError> {
    match missing_activation_prerequisite(record, family, version) {
        None => Ok(()),
        Some((requires, minimum, active)) => Err(CompatError::PrerequisiteNotActive {
            family: family.to_string(),
            version,
            requires: requires.to_string(),
            minimum,
            active,
            next: active.saturating_add(1),
        }),
    }
}

/// Activate `version` for `family`: raise its `active_write_version` by
/// exactly one and the store-wide `compat_epoch` by one, recording the new
/// epoch and `activated_by` in the family entry. A baseline-0 family
/// ([`is_baseline_zero_family`]) with no entry reads as active at 0, and its
/// activation at 1 inserts the entry. Refuses an absent record, version 0, a
/// family without an entry that is not baseline 0, an unmet
/// [`activation_prerequisites`], an equal or lower version, and a jump of
/// more than one. The certificate and fence fields are kept: the fence of this
/// activation is complete once `fence_complete_unix_ns` is at or after
/// `activated_unix_ns`, so the entry is stamped `now_ns` or one past the
/// `fence_complete_unix_ns` of the record the CAS replaces, whichever is
/// later.
pub async fn activate_family(
    store: &dyn ObjectStoreBackend,
    keys: &CompatKeys,
    family: &str,
    version: u32,
    activated_by: &str,
    now_ns: i64,
) -> Result<(sysproto::CompatRecord, Version), CompatError> {
    if !is_valid_family_name(family) {
        return Err(CompatError::FamilyInvalid {
            family: family.to_string(),
        });
    }
    if version == 0 {
        return Err(CompatError::ZeroVersion {
            family: family.to_string(),
        });
    }
    update_compat(store, keys, |record| {
        let epoch =
            record
                .compat_epoch
                .checked_add(1)
                .ok_or_else(|| CompatError::EpochExhausted {
                    key: COMPAT_KEY.to_string(),
                })?;
        check_activation_prerequisites(record, family, version)?;
        let index = match record.families.iter().position(|f| f.family == family) {
            Some(index) => index,
            None if is_baseline_zero_family(family) && version == 1 => {
                record.families.push(sysproto::CompatFamily {
                    family: family.to_string(),
                    ..Default::default()
                });
                record.families.len() - 1
            }
            None if is_baseline_zero_family(family) => {
                return Err(CompatError::VersionJump {
                    family: family.to_string(),
                    active: 0,
                    requested: version,
                });
            }
            None => {
                return Err(CompatError::FamilyNotInRecord {
                    family: family.to_string(),
                });
            }
        };
        let entry =
            record
                .families
                .get_mut(index)
                .ok_or_else(|| CompatError::FamilyNotInRecord {
                    family: family.to_string(),
                })?;
        let active = entry.active_write_version;
        if version <= active {
            return Err(CompatError::VersionNotAboveActive {
                family: family.to_string(),
                active,
                requested: version,
            });
        }
        if active.checked_add(1) != Some(version) {
            return Err(CompatError::VersionJump {
                family: family.to_string(),
                active,
                requested: version,
            });
        }
        entry.active_write_version = version;
        entry.activated_epoch = epoch;
        entry.activated_unix_ns = now_ns.max(entry.fence_complete_unix_ns.saturating_add(1));
        entry.activated_by = activated_by.to_string();
        record.compat_epoch = epoch;
        Ok(())
    })
    .await
}

/// The wall clock a [`CompatView`] stamps its reads with. Injected so tests
/// control time; the wall-clock implementation lives in the service layer.
pub trait CompatClock: Send + Sync {
    fn now_unix_ns(&self) -> i64;
}

/// Why a [`CompatView`] refuses a publish.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CompatRefusal {
    /// The last successful read of `sys/compat` is at least
    /// [`COMPAT_VIEW_HORIZON`] old, or there has been none. Only a blind view
    /// is exempt: one no refresh has ever succeeded for, whose latest
    /// finished refresh (if any) failed with an `AccessDenied`, writing a
    /// bucket that carries no `compat_epoch`. It answers the baseline
    /// (ADR-4233 decision 1).
    #[error(
        "{COMPAT_KEY} view is stale: last successful read {last_read_unix_ns:?}, now {now_unix_ns}"
    )]
    ViewStale {
        last_read_unix_ns: Option<i64>,
        now_unix_ns: i64,
    },
    /// This build cannot write the family's active version.
    #[error(
        "family {family}: active write version {active} is not one this build writes ({writable:?})"
    )]
    ActiveVersionNotWritable {
        family: String,
        active: u32,
        writable: Vec<u16>,
    },
    /// `sys/compat` is absent although an activation is on record: the
    /// bucket's provisioning record carries a `compat_epoch`, or this view
    /// has seen one. The record is restored from bucket versioning, never
    /// re-created at the baseline.
    #[error(
        "{COMPAT_KEY} is absent but an activation is on record (bucket compat_epoch {bucket_compat_epoch}, seen compat_epoch {seen_compat_epoch})"
    )]
    CompatRecordMissing {
        bucket_compat_epoch: u64,
        seen_compat_epoch: u64,
    },
}

impl CompatRefusal {
    /// Staleness and an unwritable version clear on a later refresh or a
    /// rollout; a missing record needs an operator restore.
    pub fn is_retryable(&self) -> bool {
        !matches!(self, CompatRefusal::CompatRecordMissing { .. })
    }
}

/// The highest values a [`CompatView`] has seen for one family in this run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeenFamily {
    pub active_write_version: u32,
    pub activated_epoch: u64,
    /// The certificate with the highest certified version seen.
    pub certificate: Option<sysproto::Certificate>,
}

/// A family whose read value was below the value the view had already seen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RolledBackFamily {
    pub family: String,
    pub seen: u32,
    pub read: u32,
}

/// What one [`CompatView::refresh`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompatRefresh {
    /// Whether `sys/compat` exists.
    pub present: bool,
    /// The record's `compat_epoch`, if present.
    pub read_epoch: Option<u64>,
    /// The highest epoch the view has seen, after this read.
    pub seen_epoch: u64,
    /// Families whose read version was below the seen one. The view kept the
    /// seen version.
    pub rolled_back: Vec<RolledBackFamily>,
}

#[derive(Debug, Default)]
struct ViewState {
    last_read_unix_ns: Option<i64>,
    /// The start ticket of the read `present` and `last_record` come from.
    /// A read that started earlier never replaces them.
    merged_ticket: Option<u64>,
    present: bool,
    /// Whether any GET of `sys/compat` in this run returned an object, read
    /// or not: a decoded record, or one this build refused to decode.
    record_seen: bool,
    /// Whether the refresh that started last and has finished failed with a
    /// store error other than `AccessDenied`. Such a failure says nothing
    /// about the grant, so while no read has succeeded the view cannot tell
    /// whether an activation happened and is not blind. Ordered by
    /// [`Self::latest_outcome_ticket`], not by finish time: a slow error that
    /// finishes after a later refresh never overwrites the later refresh's
    /// outcome.
    latest_failed_not_denied: bool,
    /// The start ticket of the refresh [`Self::latest_failed_not_denied`]
    /// reflects. A refresh that started earlier never overwrites it, the same
    /// ordering [`Self::merged_ticket`] gives the record.
    latest_outcome_ticket: Option<u64>,
    last_record: Option<sysproto::CompatRecord>,
    seen_epoch: u64,
    families: BTreeMap<String, SeenFamily>,
}

impl ViewState {
    /// Record whether the refresh of start-order `ticket` failed with a
    /// non-denied store error, but only when it started later than the one
    /// already recorded. Two overlapping refreshes finish in either order, so
    /// the finish order cannot decide the latest outcome: a slow non-denied
    /// error completing after a later success must not revive the blind-view
    /// suspension the success cleared, and vice versa.
    fn note_latest_outcome(&mut self, ticket: u64, failed_not_denied: bool) {
        if self
            .latest_outcome_ticket
            .is_none_or(|merged| ticket > merged)
        {
            self.latest_outcome_ticket = Some(ticket);
            self.latest_failed_not_denied = failed_not_denied;
        }
    }

    fn merge(
        &mut self,
        record: Option<sysproto::CompatRecord>,
        ticket: u64,
        read_unix_ns: i64,
    ) -> CompatRefresh {
        let mut rolled_back = Vec::new();
        let read_epoch = record.as_ref().map(|r| r.compat_epoch);
        if let Some(record) = &record {
            self.record_seen = true;
            self.seen_epoch = self.seen_epoch.max(record.compat_epoch);
            for f in &record.families {
                let read_cert = f.certificate.clone();
                match self.families.get_mut(&f.family) {
                    None => {
                        self.families.insert(
                            f.family.clone(),
                            SeenFamily {
                                active_write_version: f.active_write_version,
                                activated_epoch: f.activated_epoch,
                                certificate: read_cert,
                            },
                        );
                    }
                    Some(seen) => {
                        if f.active_write_version < seen.active_write_version {
                            rolled_back.push(RolledBackFamily {
                                family: f.family.clone(),
                                seen: seen.active_write_version,
                                read: f.active_write_version,
                            });
                        } else if f.active_write_version > seen.active_write_version {
                            seen.active_write_version = f.active_write_version;
                        }
                        seen.activated_epoch = seen.activated_epoch.max(f.activated_epoch);
                        if let Some(cert) = read_cert {
                            let higher = seen
                                .certificate
                                .as_ref()
                                .is_none_or(|old| cert.version > old.version);
                            if higher {
                                seen.certificate = Some(cert);
                            }
                        }
                    }
                }
            }
        }
        if self.merged_ticket.is_none_or(|merged| ticket > merged) {
            self.merged_ticket = Some(ticket);
            self.present = record.is_some();
            self.last_record = record;
        }
        self.last_read_unix_ns = Some(
            self.last_read_unix_ns
                .map_or(read_unix_ns, |last| last.max(read_unix_ns)),
        );
        CompatRefresh {
            present: self.present,
            read_epoch,
            seen_epoch: self.seen_epoch,
            rolled_back,
        }
    }
}

struct ViewInner {
    store: Arc<dyn ObjectStoreBackend>,
    keys: CompatKeys,
    clock: Arc<dyn CompatClock>,
    /// Orders reads by when they started, so a slow read that finishes after
    /// a later one does not replace the later one's record.
    next_ticket: AtomicU64,
    state: RwLock<ViewState>,
}

/// A process's monotone view of `sys/compat`. Clones share one view.
///
/// [`CompatView::refresh`] reads the record and merges it in without ever
/// lowering a seen version, epoch or certificate. [`CompatView::write_policy`]
/// answers which version a writer emits for a family, or why it must not
/// publish. Nothing here spawns a task; the owner calls `refresh` at startup
/// and every [`DEFAULT_COMPAT_REFRESH_INTERVAL`].
#[derive(Clone)]
pub struct CompatView {
    inner: Arc<ViewInner>,
}

impl std::fmt::Debug for CompatView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.inner.state.read();
        f.debug_struct("CompatView")
            .field("last_read_unix_ns", &state.last_read_unix_ns)
            .field("present", &state.present)
            .field("seen_epoch", &state.seen_epoch)
            .field("families", &state.families)
            .finish()
    }
}

impl CompatView {
    /// A view that has read nothing yet. Until a refresh finds a record,
    /// `write_policy` answers as for an absent one: the baseline, or, on a
    /// bucket whose provisioning record carries a `compat_epoch`,
    /// [`CompatRefusal::ViewStale`] before the first successful read and
    /// [`CompatRefusal::CompatRecordMissing`] after it. Before the first
    /// successful read, a refresh that fails with a store error other than
    /// `AccessDenied` makes the view stale for every bucket until a later
    /// refresh succeeds or fails with `AccessDenied`.
    pub fn new(
        store: Arc<dyn ObjectStoreBackend>,
        keys: CompatKeys,
        clock: Arc<dyn CompatClock>,
    ) -> Self {
        CompatView {
            inner: Arc::new(ViewInner {
                store,
                keys,
                clock,
                next_ticket: AtomicU64::new(0),
                state: RwLock::new(ViewState::default()),
            }),
        }
    }

    /// Read `sys/compat` and merge it in. The read is stamped with the clock
    /// before the GET, so staleness is never understated. A failed read
    /// keeps the last successful read and its age. One that failed after the
    /// GET returned an object (a newer, unauthenticated or corrupt record)
    /// still marks a record as seen, so the view refuses once it goes stale.
    /// While no read has succeeded, a store error other than `AccessDenied`
    /// suspends the blind-view exemption until a later refresh succeeds or
    /// fails with `AccessDenied`.
    /// Overlapping refreshes merge every monotone value they read, but the
    /// record and its presence come from the read that started last.
    pub async fn refresh(&self) -> Result<CompatRefresh, CompatError> {
        let ticket = self.inner.next_ticket.fetch_add(1, AtomicOrdering::SeqCst);
        let started = self.inner.clock.now_unix_ns();
        let read = match read_compat(self.inner.store.as_ref(), &self.inner.keys).await {
            Ok(read) => read,
            Err(err) => {
                let mut state = self.inner.state.write();
                if matches!(err, CompatError::Store { .. }) {
                    state.note_latest_outcome(ticket, !err.is_access_denied());
                } else {
                    state.record_seen = true;
                }
                return Err(err);
            }
        };
        let mut state = self.inner.state.write();
        state.note_latest_outcome(ticket, false);
        Ok(state.merge(read.map(|(record, _)| record), ticket, started))
    }

    /// The version a writer of `family` emits at `now_unix_ns`, given the
    /// versions its build writes. `baseline` is the family's baseline version,
    /// used when the record is absent or has no entry for the family;
    /// `bucket` is the provisioning record of the bucket being written, if
    /// any, whose `compat_epoch` is evidence that an activation happened.
    ///
    /// A view past [`COMPAT_VIEW_HORIZON`] refuses with
    /// [`CompatRefusal::ViewStale`] unless it is blind: no refresh has ever
    /// succeeded, the refresh that finished last (if any) failed with an
    /// `AccessDenied` from a credential without the grant, and the bucket
    /// carries no `compat_epoch`. A blind view answers the baseline.
    pub fn write_policy(
        &self,
        now_unix_ns: i64,
        family: &str,
        writable: &[u16],
        baseline: u16,
        bucket: Option<&sysproto::ProvisioningRecord>,
    ) -> Result<u16, CompatRefusal> {
        let bucket_compat_epoch = bucket.map_or(0, |b| b.compat_epoch);
        self.check_fresh(now_unix_ns, bucket_compat_epoch)?;
        let state = self.inner.state.read();
        if !state.present && (bucket_compat_epoch > 0 || state.seen_epoch > 0) {
            return Err(CompatRefusal::CompatRecordMissing {
                bucket_compat_epoch,
                seen_compat_epoch: state.seen_epoch,
            });
        }
        let active = state
            .families
            .get(family)
            .map_or(u32::from(baseline), |seen| seen.active_write_version);
        match u16::try_from(active) {
            Ok(v) if writable.contains(&v) => Ok(v),
            _ => Err(CompatRefusal::ActiveVersionNotWritable {
                family: family.to_string(),
                active,
                writable: writable.to_vec(),
            }),
        }
    }

    /// Whether the view is fresh enough to publish under at `now_unix_ns`,
    /// the freshness rule [`Self::write_policy`] applies, for writers that
    /// recheck it before every PUT. [`CompatRefusal::ViewStale`] when the
    /// last successful read is at least [`COMPAT_VIEW_HORIZON_NS`] old, or
    /// there has been none, unless the view is blind: no refresh has
    /// succeeded, the refresh that finished last (if any) did not fail with
    /// a store error other than `AccessDenied`, no object was seen, and
    /// `bucket_compat_epoch` is 0.
    pub fn check_fresh(
        &self,
        now_unix_ns: i64,
        bucket_compat_epoch: u64,
    ) -> Result<(), CompatRefusal> {
        let state = self.inner.state.read();
        let fresh = state
            .last_read_unix_ns
            .is_some_and(|last| now_unix_ns.saturating_sub(last) < COMPAT_VIEW_HORIZON_NS);
        let blind = state.last_read_unix_ns.is_none()
            && !state.latest_failed_not_denied
            && !state.record_seen;
        if !fresh && !(blind && bucket_compat_epoch == 0) {
            return Err(CompatRefusal::ViewStale {
                last_read_unix_ns: state.last_read_unix_ns,
                now_unix_ns,
            });
        }
        Ok(())
    }

    /// The highest values seen for `family`, if any read carried it.
    pub fn seen_family(&self, family: &str) -> Option<SeenFamily> {
        self.inner.state.read().families.get(family).cloned()
    }

    /// The highest `compat_epoch` seen in this run.
    pub fn seen_epoch(&self) -> u64 {
        self.inner.state.read().seen_epoch
    }

    /// The record as last read, `None` if it was absent or never read.
    pub fn last_record(&self) -> Option<sysproto::CompatRecord> {
        self.inner.state.read().last_record.clone()
    }

    /// Whether any refresh in this run found an object at `sys/compat`.
    pub fn record_seen(&self) -> bool {
        self.inner.state.read().record_seen
    }

    /// When the last successful read started.
    pub fn last_read_unix_ns(&self) -> Option<i64> {
        self.inner.state.read().last_read_unix_ns
    }
}

/// Why [`rollup_gate`] is closed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RollupGateClosed {
    #[error("no sys/compat write policy is installed")]
    NoPolicy,
    #[error(transparent)]
    Refused(#[from] CompatRefusal),
    #[error("the rollup family is active at 0, write nothing")]
    RollupInactive,
    #[error("catalog-head is active at {active}; naming a rollup needs {needed}", needed = HEAD_FORMAT_VERSION_3)]
    CatalogHeadBelow { active: u16 },
}

/// Whether a rollup may be built and named in a HEAD at `now_unix_ns`:
/// `rollup` active at a version in [`ROLLUP_FAMILY_VERSIONS`] and
/// `catalog-head` active at 3 or above. `Ok` is yes; no policy, a stale view
/// and a missing record are all no. No production code calls this: this build
/// builds no rollup, and a fold that carries a named manifest forward asks
/// [`rollup_head_gate`] alone.
pub fn rollup_gate(
    view: Option<&CompatView>,
    now_unix_ns: i64,
    bucket: Option<&sysproto::ProvisioningRecord>,
) -> Result<(), RollupGateClosed> {
    let view = view.ok_or(RollupGateClosed::NoPolicy)?;
    let [rollup] = ROLLUP_FAMILY_VERSIONS;
    if view.write_policy(now_unix_ns, FAMILY_ROLLUP, &[0, rollup], 0, bucket)? == 0 {
        return Err(RollupGateClosed::RollupInactive);
    }
    rollup_head_gate(view, now_unix_ns, bucket)
}

/// Whether a HEAD that names a rollup manifest may be published at
/// `now_unix_ns`: `catalog-head` active at 3 or above, the half of
/// [`rollup_gate`] a fold asks when it carries a manifest forward. The
/// `rollup` family is not asked: it governs building one.
pub(crate) fn rollup_head_gate(
    view: &CompatView,
    now_unix_ns: i64,
    bucket: Option<&sysproto::ProvisioningRecord>,
) -> Result<(), RollupGateClosed> {
    let head_versions = HEAD_FORMAT_VERSIONS.map(|v| v as u16);
    let active = view.write_policy(
        now_unix_ns,
        FAMILY_CATALOG_HEAD,
        &head_versions,
        HEAD_FOLD_MAX_WRITE_VERSION as u16,
        bucket,
    )?;
    if u32::from(active) < HEAD_FORMAT_VERSION_3 {
        return Err(RollupGateClosed::CatalogHeadBelow { active });
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use ravel_object_store::fault::{
        FaultKind, FaultPlan, FaultStore, Op, Rule, ScriptedFault, Sequence,
    };
    use ravel_object_store::memory::MemoryStore;
    use std::sync::atomic::{AtomicI64, Ordering};

    const T0: i64 = 1_800_000_000_000_000_000;

    /// Pending until the watermark is strictly past the certificate, never
    /// when contradicted, never without a certificate.
    #[test]
    fn finalization_pending_boundary_and_contradicted() {
        let entry =
            |certificate: bool, watermark: i64, contradicted: bool| sysproto::CompatFamily {
                family: FAMILY_RSEG.to_string(),
                certificate: certificate.then(|| sysproto::Certificate {
                    version: 8,
                    certified_unix_ns: T0,
                    ..Default::default()
                }),
                late_writes_verified_through_unix_ns: watermark,
                contradicted,
                ..Default::default()
            };
        assert!(finalization_pending(&entry(true, T0 - 1, false)));
        assert!(finalization_pending(&entry(true, T0, false)));
        assert!(!finalization_pending(&entry(true, T0 + 1, false)));
        assert!(!finalization_pending(&entry(true, T0 - 1, true)));
        assert!(!finalization_pending(&entry(true, T0, true)));
        assert!(!finalization_pending(&entry(false, T0 - 1, false)));
    }

    #[derive(Debug)]
    struct ManualClock(AtomicI64);

    impl ManualClock {
        fn at(ns: i64) -> Arc<Self> {
            Arc::new(ManualClock(AtomicI64::new(ns)))
        }
        fn set(&self, ns: i64) {
            self.0.store(ns, Ordering::SeqCst);
        }
    }

    impl CompatClock for ManualClock {
        fn now_unix_ns(&self) -> i64 {
            self.0.load(Ordering::SeqCst)
        }
    }

    fn keys() -> CompatKeys {
        CompatKeys::from_file_keys(&[[7; 32]]).expect("one key")
    }

    fn family(name: &str, version: u32) -> sysproto::CompatFamily {
        sysproto::CompatFamily {
            family: name.to_string(),
            active_write_version: version,
            ..Default::default()
        }
    }

    fn baseline_record() -> sysproto::CompatRecord {
        sysproto::CompatRecord {
            format_version: COMPAT_FORMAT_VERSION,
            baseline_release_major: 0,
            baseline_release_minor: 34,
            families: vec![
                family(FAMILY_RSEG, 7),
                family(FAMILY_RLOG, 5),
                family(FAMILY_RSPAN, 5),
            ],
            max_publish_lifetime_ns: 3_600_000_000_000,
            ..Default::default()
        }
    }

    /// Write `record` over whatever is at `sys/compat`, sealed under `keys`,
    /// bypassing every helper's checks: how a rollback or a newer release's
    /// write looks to this build.
    async fn put_raw(store: &dyn ObjectStoreBackend, mut record: sysproto::CompatRecord) {
        seal(&mut record, &keys());
        store
            .put(
                COMPAT_KEY,
                Bytes::from(record.encode_to_vec()),
                PutOptions::default(),
            )
            .await
            .expect("raw put");
    }

    async fn stored_bytes(store: &dyn ObjectStoreBackend) -> (Bytes, Version) {
        let out = store
            .get(COMPAT_KEY, GetRange::Full)
            .await
            .expect("record present");
        (out.data, out.version)
    }

    fn view(store: Arc<dyn ObjectStoreBackend>, clock: Arc<ManualClock>) -> CompatView {
        CompatView::new(store, keys(), clock)
    }

    #[test]
    fn constants_match_the_adr() {
        assert_eq!(COMPAT_KEY, "sys/compat");
        assert_eq!(COMPAT_VIEW_HORIZON, Duration::from_secs(600));
        assert_eq!(
            i128::from(COMPAT_VIEW_HORIZON_NS),
            i128::try_from(COMPAT_VIEW_HORIZON.as_nanos()).expect("fits")
        );
        assert_eq!(DEFAULT_COMPAT_REFRESH_INTERVAL, Duration::from_secs(60));
        assert_eq!(
            (
                COMPAT_FORMAT_VERSION,
                COMPAT_MIN_READ_VERSION,
                COMPAT_MAX_READ_VERSION
            ),
            (1, 1, 1)
        );
        for name in KNOWN_FAMILIES {
            assert!(is_valid_family_name(name), "{name}");
        }
        assert!(!is_valid_family_name("RSEG"));
        assert!(!is_valid_family_name(""));
    }

    #[tokio::test]
    async fn stale_view_past_h_refuses_and_never_lowers_a_seen_version() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let mut at_six = baseline_record();
        at_six.compat_epoch = 1;
        at_six.families[0] = sysproto::CompatFamily {
            activated_epoch: 1,
            ..family(FAMILY_RSEG, 6)
        };
        create_compat(store.as_ref(), &keys(), at_six)
            .await
            .expect("create");
        let clock = ManualClock::at(T0);
        let view = view(store.clone(), clock.clone());

        // Never read and no record seen: the baseline, unless the bucket
        // carries a compat_epoch.
        assert_eq!(view.write_policy(T0, FAMILY_RSEG, &[5, 6], 5, None), Ok(5));
        let fenced = sysproto::ProvisioningRecord {
            compat_epoch: 1,
            ..Default::default()
        };
        assert!(matches!(
            view.write_policy(T0, FAMILY_RSEG, &[5, 6], 5, Some(&fenced)),
            Err(CompatRefusal::ViewStale {
                last_read_unix_ns: None,
                ..
            })
        ));

        view.refresh().await.expect("refresh");
        assert_eq!(
            view.write_policy(
                T0 + COMPAT_VIEW_HORIZON_NS - 1,
                FAMILY_RSEG,
                &[5, 6],
                5,
                None
            ),
            Ok(6)
        );
        assert_eq!(
            view.write_policy(T0 + COMPAT_VIEW_HORIZON_NS, FAMILY_RSEG, &[5, 6], 5, None),
            Err(CompatRefusal::ViewStale {
                last_read_unix_ns: Some(T0),
                now_unix_ns: T0 + COMPAT_VIEW_HORIZON_NS,
            })
        );

        // A rolled-back record reads 5; the view keeps the 6 it has seen.
        let mut at_five = baseline_record();
        at_five.families[0] = family(FAMILY_RSEG, 5);
        put_raw(store.as_ref(), at_five).await;
        let t1 = T0 + COMPAT_VIEW_HORIZON_NS;
        clock.set(t1);
        let refresh = view.refresh().await.expect("refresh");
        assert_eq!(
            refresh.rolled_back,
            vec![RolledBackFamily {
                family: FAMILY_RSEG.to_string(),
                seen: 6,
                read: 5,
            }]
        );
        assert_eq!(refresh.read_epoch, Some(0));
        assert_eq!(refresh.seen_epoch, 1);
        assert_eq!(view.write_policy(t1, FAMILY_RSEG, &[5, 6], 5, None), Ok(6));
        assert_eq!(
            view.write_policy(t1, FAMILY_RSEG, &[5], 5, None),
            Err(CompatRefusal::ActiveVersionNotWritable {
                family: FAMILY_RSEG.to_string(),
                active: 6,
                writable: vec![5],
            })
        );
        let seen = view.seen_family(FAMILY_RSEG).expect("seen");
        assert_eq!((seen.active_write_version, seen.activated_epoch), (6, 1));
        assert_eq!(view.seen_epoch(), 1);

        // A clone shares the view.
        let clone = view.clone();
        assert_eq!(clone.write_policy(t1, FAMILY_RSEG, &[5, 6], 5, None), Ok(6));
    }

    #[tokio::test]
    async fn failed_refresh_keeps_the_last_read_and_its_age() {
        let inner = MemoryStore::new();
        create_compat(&inner, &keys(), baseline_record())
            .await
            .expect("create");
        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Get, ScriptedFault::Permanent("down".to_string()))
                .with_key_contains(COMPAT_KEY)
                .with_occurrence(ravel_object_store::fault::Occurrence::Nth(2)),
        );
        let store = Arc::new(FaultStore::new(inner, plan));
        let clock = ManualClock::at(T0);
        let view = view(store.clone(), clock.clone());
        view.refresh().await.expect("first refresh");
        clock.set(T0 + 1_000);
        view.refresh().await.expect_err("second refresh fails");
        assert_eq!(store.fault_count(Op::Get, FaultKind::Permanent), 1);
        assert_eq!(view.last_read_unix_ns(), Some(T0));
        assert!(matches!(
            view.write_policy(T0 + COMPAT_VIEW_HORIZON_NS, FAMILY_RSEG, &[7], 7, None),
            Err(CompatRefusal::ViewStale { .. })
        ));
    }

    /// Answers every `get` of `sys/compat` with `AccessDenied` while `deny`
    /// is set, as AWS S3 does for a credential without the GET grant or, on an
    /// absent key, without a list grant covering it.
    struct DeniedCompatGet {
        inner: MemoryStore,
        deny: std::sync::atomic::AtomicBool,
        denied: std::sync::atomic::AtomicUsize,
    }

    impl DeniedCompatGet {
        fn new(deny: bool) -> Arc<Self> {
            Arc::new(Self::unshared(deny))
        }

        fn unshared(deny: bool) -> Self {
            DeniedCompatGet {
                inner: MemoryStore::new(),
                deny: std::sync::atomic::AtomicBool::new(deny),
                denied: std::sync::atomic::AtomicUsize::new(0),
            }
        }
    }

    #[async_trait::async_trait]
    impl ObjectStoreBackend for DeniedCompatGet {
        async fn put(
            &self,
            key: &str,
            data: Bytes,
            opts: PutOptions,
        ) -> Result<ravel_object_store::PutOutcome, StoreError> {
            self.inner.put(key, data, opts).await
        }
        async fn get(
            &self,
            key: &str,
            range: GetRange,
        ) -> Result<ravel_object_store::GetOutcome, StoreError> {
            if key == COMPAT_KEY && self.deny.load(Ordering::SeqCst) {
                self.denied.fetch_add(1, Ordering::SeqCst);
                return Err(StoreError::AccessDenied("no s3:GetObject".to_string()));
            }
            self.inner.get(key, range).await
        }
        async fn head(&self, key: &str) -> Result<ravel_object_store::ObjectMeta, StoreError> {
            self.inner.head(key).await
        }
        async fn list(
            &self,
            prefix: &str,
            page: Option<ravel_object_store::PageToken>,
        ) -> Result<ravel_object_store::ListPage, StoreError> {
            self.inner.list(prefix, page).await
        }
        async fn list_after(
            &self,
            prefix: &str,
            start_after: Option<&str>,
            page: Option<ravel_object_store::PageToken>,
        ) -> Result<ravel_object_store::ListPage, StoreError> {
            self.inner.list_after(prefix, start_after, page).await
        }
        async fn list_delimited(
            &self,
            prefix: &str,
        ) -> Result<ravel_object_store::DelimitedList, StoreError> {
            self.inner.list_delimited(prefix).await
        }
        async fn delete(&self, key: &str) -> Result<(), StoreError> {
            self.inner.delete(key).await
        }
        fn capabilities(&self) -> ravel_object_store::Capabilities {
            self.inner.capabilities()
        }
    }

    /// A never-activated store whose `sys/compat` reads are refused with
    /// `AccessDenied` from the start: no record is ever seen and no refresh
    /// fails any other way, so the view stays blind and answers the baseline
    /// at and past the horizon, however far past, and refuses only a bucket
    /// whose provisioning record carries a `compat_epoch`.
    #[tokio::test]
    async fn access_denied_on_a_never_activated_store_answers_the_baseline() {
        let denied = DeniedCompatGet::new(true);
        let store: Arc<dyn ObjectStoreBackend> = denied.clone();
        let clock = ManualClock::at(T0);
        let view = view(store, clock.clone());
        for at in [
            T0,
            T0 + COMPAT_VIEW_HORIZON_NS,
            T0 + 1_000 * COMPAT_VIEW_HORIZON_NS,
        ] {
            clock.set(at);
            let err = view.refresh().await.expect_err("denied");
            assert!(
                matches!(
                    err,
                    CompatError::Store {
                        source: StoreError::AccessDenied(_),
                        ..
                    }
                ),
                "got: {err}"
            );
            assert!(err.is_access_denied());
            assert_eq!(view.write_policy(at, FAMILY_RSEG, &[7], 7, None), Ok(7));
        }
        assert_eq!(denied.denied.load(Ordering::SeqCst), 3);
        assert!(!view.record_seen());
        assert_eq!(view.last_read_unix_ns(), None);
        let fenced = sysproto::ProvisioningRecord {
            compat_epoch: 1,
            ..Default::default()
        };
        assert!(matches!(
            view.write_policy(T0, FAMILY_RSEG, &[7], 7, Some(&fenced)),
            Err(CompatRefusal::ViewStale {
                last_read_unix_ns: None,
                ..
            })
        ));
        assert_eq!(view.check_fresh(T0 + 3 * COMPAT_VIEW_HORIZON_NS, 0), Ok(()));
        assert!(matches!(
            view.check_fresh(T0, 1),
            Err(CompatRefusal::ViewStale {
                last_read_unix_ns: None,
                ..
            })
        ));
    }

    /// Once a record has been read, the same `AccessDenied` refusals leave
    /// the view at its last read until the horizon, and refuse from there.
    #[tokio::test]
    async fn access_denied_after_a_seen_record_refuses_past_the_horizon() {
        let denied = DeniedCompatGet::new(false);
        let store: Arc<dyn ObjectStoreBackend> = denied.clone();
        create_compat(store.as_ref(), &keys(), baseline_record())
            .await
            .expect("create");
        let clock = ManualClock::at(T0);
        let view = view(store, clock.clone());
        view.refresh().await.expect("first refresh");
        assert!(view.record_seen());
        denied.deny.store(true, Ordering::SeqCst);
        clock.set(T0 + COMPAT_VIEW_HORIZON_NS - 1);
        view.refresh().await.expect_err("denied");
        assert_eq!(
            view.write_policy(T0 + COMPAT_VIEW_HORIZON_NS - 1, FAMILY_RSEG, &[7], 7, None),
            Ok(7)
        );
        clock.set(T0 + COMPAT_VIEW_HORIZON_NS);
        view.refresh().await.expect_err("denied");
        assert_eq!(denied.denied.load(Ordering::SeqCst), 2);
        assert_eq!(
            view.write_policy(T0 + COMPAT_VIEW_HORIZON_NS, FAMILY_RSEG, &[7], 7, None),
            Err(CompatRefusal::ViewStale {
                last_read_unix_ns: Some(T0),
                now_unix_ns: T0 + COMPAT_VIEW_HORIZON_NS,
            })
        );
        for bucket_compat_epoch in [0, 1] {
            assert_eq!(
                view.check_fresh(T0 + COMPAT_VIEW_HORIZON_NS - 1, bucket_compat_epoch),
                Ok(())
            );
            assert_eq!(
                view.check_fresh(T0 + COMPAT_VIEW_HORIZON_NS, bucket_compat_epoch),
                Err(CompatRefusal::ViewStale {
                    last_read_unix_ns: Some(T0),
                    now_unix_ns: T0 + COMPAT_VIEW_HORIZON_NS,
                })
            );
        }
    }

    fn activated_record() -> sysproto::CompatRecord {
        let mut record = baseline_record();
        record.compat_epoch = 1;
        record.families[0] = sysproto::CompatFamily {
            activated_epoch: 1,
            ..family(FAMILY_RSEG, 8)
        };
        record
    }

    /// A view no read has ever succeeded for has no read inside the horizon,
    /// so it is already past it. Once a refresh fails with anything but
    /// `AccessDenied` (a 5xx, a timeout, throttling) the failure says nothing
    /// about a missing grant, and the view refuses at once, on a bucket with
    /// no `compat_epoch` too, and keeps refusing while every later refresh
    /// fails the same way. Here the store holds an activated record the view
    /// never got to read: answering the baseline would publish version 7
    /// under an activation of 8.
    #[tokio::test]
    async fn a_never_read_view_with_a_non_access_denied_error_refuses_at_once() {
        let faults = [
            ScriptedFault::Transient("503 Service Unavailable".to_string()),
            ScriptedFault::Permanent("500 Internal Error".to_string()),
            ScriptedFault::Timeout,
            ScriptedFault::Throttled { retry_after_ms: 1 },
        ];
        for fault in faults {
            let kind = fault.kind();
            let inner = MemoryStore::new();
            create_compat(&inner, &keys(), activated_record())
                .await
                .expect("create");
            let plan = FaultPlan::empty()
                .with_rule(Rule::new(Op::Get, fault).with_key_contains(COMPAT_KEY));
            let store = Arc::new(FaultStore::new(inner, plan));
            let clock = ManualClock::at(T0);
            let view = view(store.clone(), clock.clone());
            let err = view.refresh().await.expect_err("refresh fails");
            assert!(!err.is_access_denied(), "{kind:?}: {err}");
            assert_eq!(store.fault_count(Op::Get, kind), 1, "{kind:?}");
            assert_eq!(
                view.check_fresh(T0, 0),
                Err(CompatRefusal::ViewStale {
                    last_read_unix_ns: None,
                    now_unix_ns: T0,
                }),
                "{kind:?}"
            );
            clock.set(T0 + 1);
            let err = view.refresh().await.expect_err("refresh fails again");
            assert!(!err.is_access_denied(), "{kind:?}: {err}");
            assert_eq!(store.fault_count(Op::Get, kind), 2, "{kind:?}");
            for at in [
                T0 + 1,
                T0 + COMPAT_VIEW_HORIZON_NS,
                T0 + 3 * COMPAT_VIEW_HORIZON_NS,
            ] {
                assert_eq!(
                    view.check_fresh(at, 0),
                    Err(CompatRefusal::ViewStale {
                        last_read_unix_ns: None,
                        now_unix_ns: at,
                    }),
                    "{kind:?} at {at}"
                );
                assert_eq!(
                    view.write_policy(at, FAMILY_RSEG, &[7, 8], 7, None),
                    Err(CompatRefusal::ViewStale {
                        last_read_unix_ns: None,
                        now_unix_ns: at,
                    }),
                    "{kind:?} at {at}"
                );
            }
            assert!(!view.record_seen());
            assert_eq!(view.last_read_unix_ns(), None);
        }
    }

    /// A read that finds no `sys/compat` is a successful read: the view is
    /// no longer blind, and an outage after it is bounded by the horizon
    /// like any other.
    #[tokio::test]
    async fn a_not_found_read_then_an_outage_goes_stale_after_the_horizon() {
        let plan = FaultPlan::empty().with_sequence(
            Sequence::new(Op::Get)
                .with_key_contains(COMPAT_KEY)
                .then_passthrough()
                .then_fault(ScriptedFault::Transient("503".to_string()))
                .then_fault(ScriptedFault::Transient("503".to_string())),
        );
        let store = Arc::new(FaultStore::new(MemoryStore::new(), plan));
        let clock = ManualClock::at(T0);
        let view = view(store.clone(), clock.clone());
        let read = view.refresh().await.expect("absent record reads");
        assert!(!read.present);
        assert!(!view.record_seen());
        assert_eq!(view.last_read_unix_ns(), Some(T0));

        clock.set(T0 + COMPAT_VIEW_HORIZON_NS - 1);
        view.refresh().await.expect_err("outage");
        assert_eq!(
            view.write_policy(T0 + COMPAT_VIEW_HORIZON_NS - 1, FAMILY_RSEG, &[7], 7, None),
            Ok(7)
        );
        clock.set(T0 + COMPAT_VIEW_HORIZON_NS);
        view.refresh().await.expect_err("outage");
        assert_eq!(store.fault_count(Op::Get, FaultKind::Transient), 2);
        for at in [T0 + COMPAT_VIEW_HORIZON_NS, T0 + 3 * COMPAT_VIEW_HORIZON_NS] {
            assert_eq!(
                view.check_fresh(at, 0),
                Err(CompatRefusal::ViewStale {
                    last_read_unix_ns: Some(T0),
                    now_unix_ns: at,
                })
            );
            assert_eq!(
                view.write_policy(at, FAMILY_RSEG, &[7], 7, None),
                Err(CompatRefusal::ViewStale {
                    last_read_unix_ns: Some(T0),
                    now_unix_ns: at,
                })
            );
        }
    }

    /// Before the first successful read only the latest refresh outcome
    /// counts. A 5xx says nothing about the grant, so the view refuses; an
    /// `AccessDenied` after it says the grant is missing, and the blind
    /// exemption holds again for a bucket with no `compat_epoch`.
    #[tokio::test]
    async fn a_5xx_then_access_denied_is_exempt_again() {
        let plan = FaultPlan::empty().with_sequence(
            Sequence::new(Op::Get)
                .with_key_contains(COMPAT_KEY)
                .then_fault(ScriptedFault::Transient("503".to_string())),
        );
        let store = Arc::new(FaultStore::new(DeniedCompatGet::unshared(true), plan));
        let clock = ManualClock::at(T0);
        let view = view(store.clone(), clock.clone());

        let err = view.refresh().await.expect_err("5xx");
        assert!(!err.is_access_denied(), "{err}");
        assert_eq!(store.fault_count(Op::Get, FaultKind::Transient), 1);
        assert_eq!(
            view.check_fresh(T0, 0),
            Err(CompatRefusal::ViewStale {
                last_read_unix_ns: None,
                now_unix_ns: T0,
            })
        );

        clock.set(T0 + 1);
        let err = view.refresh().await.expect_err("denied");
        assert!(err.is_access_denied(), "{err}");
        assert_eq!(store.inner().denied.load(Ordering::SeqCst), 1);
        for at in [T0 + 1, T0 + 3 * COMPAT_VIEW_HORIZON_NS] {
            assert_eq!(view.check_fresh(at, 0), Ok(()), "at {at}");
            assert_eq!(
                view.write_policy(at, FAMILY_RSEG, &[7], 7, None),
                Ok(7),
                "at {at}"
            );
        }
        assert_eq!(
            view.check_fresh(T0 + 1, 1),
            Err(CompatRefusal::ViewStale {
                last_read_unix_ns: None,
                now_unix_ns: T0 + 1,
            })
        );
    }

    /// An `AccessDenied` leaves a never-read view blind. A 5xx after it
    /// suspends the exemption: the view has never read, so it is past the
    /// horizon and refuses at once and however long the outage lasts. The
    /// next `AccessDenied` restores the exemption.
    #[tokio::test]
    async fn access_denied_then_a_5xx_refuses_until_the_next_refresh() {
        let plan = FaultPlan::empty().with_sequence(
            Sequence::new(Op::Get)
                .with_key_contains(COMPAT_KEY)
                .then_passthrough()
                .then_fault(ScriptedFault::Transient("503".to_string())),
        );
        let store = Arc::new(FaultStore::new(DeniedCompatGet::unshared(true), plan));
        let clock = ManualClock::at(T0);
        let view = view(store.clone(), clock.clone());

        let err = view.refresh().await.expect_err("denied");
        assert!(err.is_access_denied(), "{err}");
        assert_eq!(view.write_policy(T0, FAMILY_RSEG, &[7], 7, None), Ok(7));

        clock.set(T0 + 1);
        let err = view.refresh().await.expect_err("5xx");
        assert!(!err.is_access_denied(), "{err}");
        assert_eq!(store.fault_count(Op::Get, FaultKind::Transient), 1);
        for at in [
            T0 + 1,
            T0 + COMPAT_VIEW_HORIZON_NS,
            T0 + 3 * COMPAT_VIEW_HORIZON_NS,
        ] {
            assert_eq!(
                view.write_policy(at, FAMILY_RSEG, &[7], 7, None),
                Err(CompatRefusal::ViewStale {
                    last_read_unix_ns: None,
                    now_unix_ns: at,
                })
            );
            assert_eq!(
                view.check_fresh(at, 0),
                Err(CompatRefusal::ViewStale {
                    last_read_unix_ns: None,
                    now_unix_ns: at,
                })
            );
        }

        clock.set(T0 + 3 * COMPAT_VIEW_HORIZON_NS + 1);
        let err = view.refresh().await.expect_err("denied again");
        assert!(err.is_access_denied(), "{err}");
        assert_eq!(store.inner().denied.load(Ordering::SeqCst), 2);
        for at in [
            T0 + 3 * COMPAT_VIEW_HORIZON_NS + 1,
            T0 + 6 * COMPAT_VIEW_HORIZON_NS,
        ] {
            assert_eq!(
                view.write_policy(at, FAMILY_RSEG, &[7], 7, None),
                Ok(7),
                "at {at}"
            );
            assert_eq!(view.check_fresh(at, 0), Ok(()), "at {at}");
        }
    }

    /// Holds the first `get` of `sys/compat` after the wrapped read returned,
    /// until released: a slow read that finishes after a later one.
    struct HeldFirstGet {
        inner: MemoryStore,
        gets: std::sync::atomic::AtomicUsize,
        read_done: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl ObjectStoreBackend for HeldFirstGet {
        async fn put(
            &self,
            key: &str,
            data: Bytes,
            opts: PutOptions,
        ) -> Result<ravel_object_store::PutOutcome, StoreError> {
            self.inner.put(key, data, opts).await
        }
        async fn get(
            &self,
            key: &str,
            range: GetRange,
        ) -> Result<ravel_object_store::GetOutcome, StoreError> {
            let out = self.inner.get(key, range).await;
            if self.gets.fetch_add(1, Ordering::SeqCst) == 0 {
                self.read_done.notify_one();
                self.release.notified().await;
            }
            out
        }
        async fn head(&self, key: &str) -> Result<ravel_object_store::ObjectMeta, StoreError> {
            self.inner.head(key).await
        }
        async fn list(
            &self,
            prefix: &str,
            page: Option<ravel_object_store::PageToken>,
        ) -> Result<ravel_object_store::ListPage, StoreError> {
            self.inner.list(prefix, page).await
        }
        async fn list_after(
            &self,
            prefix: &str,
            start_after: Option<&str>,
            page: Option<ravel_object_store::PageToken>,
        ) -> Result<ravel_object_store::ListPage, StoreError> {
            self.inner.list_after(prefix, start_after, page).await
        }
        async fn list_delimited(
            &self,
            prefix: &str,
        ) -> Result<ravel_object_store::DelimitedList, StoreError> {
            self.inner.list_delimited(prefix).await
        }
        async fn delete(&self, key: &str) -> Result<(), StoreError> {
            self.inner.delete(key).await
        }
        fn capabilities(&self) -> ravel_object_store::Capabilities {
            self.inner.capabilities()
        }
    }

    /// Two overlapping refreshes: the one that started first read the record
    /// before an activation and finishes last. The record and its presence
    /// stay those of the later-started read; the monotone values never drop.
    #[tokio::test]
    async fn an_earlier_started_read_never_replaces_a_later_one() {
        let held = Arc::new(HeldFirstGet {
            inner: MemoryStore::new(),
            gets: std::sync::atomic::AtomicUsize::new(0),
            read_done: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        let store: Arc<dyn ObjectStoreBackend> = held.clone();
        // The slow read sees no record at all.
        let clock = ManualClock::at(T0);
        let view = view(store.clone(), clock.clone());
        let slow = {
            let view = view.clone();
            tokio::spawn(async move { view.refresh().await })
        };
        held.read_done.notified().await;

        create_compat(store.as_ref(), &keys(), baseline_record())
            .await
            .expect("create");
        activate_family(store.as_ref(), &keys(), FAMILY_RLOG, 6, "test", T0)
            .await
            .expect("activate");
        clock.set(T0 + 1_000);
        let fast = view.refresh().await.expect("later read");
        assert!(fast.present);
        assert_eq!(fast.seen_epoch, 1);

        held.release.notify_one();
        let slow = slow.await.expect("join").expect("earlier read");
        assert_eq!(slow.read_epoch, None, "the slow read saw no record");
        assert!(slow.present, "presence is the later read's");
        let record = view.last_record().expect("the later read's record");
        assert_eq!(record.compat_epoch, 1);
        assert_eq!(view.seen_epoch(), 1);
        assert_eq!(view.last_read_unix_ns(), Some(T0 + 1_000));
        assert_eq!(
            view.write_policy(T0 + 2_000, FAMILY_RLOG, &[5, 6], 5, None),
            Ok(6)
        );
    }

    /// A `NotFound` read is a successful read: it stamps `last_read_unix_ns`,
    /// so the view is no longer blind, and losing the grant afterwards does
    /// not revive the blind exemption. A role that reads an empty store and
    /// then loses its grant must go stale past the horizon, not keep writing
    /// the baseline through an activation it can no longer see. This pins the
    /// `last_read_unix_ns.is_none()` term of the blind rule: without it,
    /// `blind = !latest_failed_not_denied && !record_seen` would answer the
    /// baseline here forever.
    #[tokio::test]
    async fn a_not_found_read_then_access_denied_refuses_past_the_horizon() {
        let denied = DeniedCompatGet::new(false);
        let store: Arc<dyn ObjectStoreBackend> = denied.clone();
        let clock = ManualClock::at(T0);
        let view = view(store, clock.clone());

        // deny=false on an empty store: a NotFound read, a success at T0.
        let read = view.refresh().await.expect("absent record reads");
        assert!(!read.present);
        assert!(!view.record_seen());
        assert_eq!(view.last_read_unix_ns(), Some(T0));

        // The grant is lost; refreshes now fail AccessDenied.
        denied.deny.store(true, Ordering::SeqCst);
        clock.set(T0 + COMPAT_VIEW_HORIZON_NS);
        let err = view.refresh().await.expect_err("denied");
        assert!(err.is_access_denied(), "{err}");

        // The NotFound stamped a read, so the view is not blind: it goes
        // stale at the horizon on a bucket with no compat_epoch too.
        let stale = CompatRefusal::ViewStale {
            last_read_unix_ns: Some(T0),
            now_unix_ns: T0 + COMPAT_VIEW_HORIZON_NS,
        };
        assert_eq!(
            view.check_fresh(T0 + COMPAT_VIEW_HORIZON_NS, 0),
            Err(stale.clone())
        );
        assert_eq!(
            view.write_policy(T0 + COMPAT_VIEW_HORIZON_NS, FAMILY_RSEG, &[7], 7, None),
            Err(stale)
        );
    }

    /// The first `get` of `sys/compat` fails with a non-denied 5xx, but only
    /// after a later get has returned; every later get fails `AccessDenied`.
    struct SlowFirst5xxThenDenied {
        gets: std::sync::atomic::AtomicUsize,
        first_entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl ObjectStoreBackend for SlowFirst5xxThenDenied {
        async fn put(
            &self,
            _key: &str,
            _data: Bytes,
            _opts: PutOptions,
        ) -> Result<ravel_object_store::PutOutcome, StoreError> {
            Err(StoreError::Unsupported {
                operation: "put".to_string(),
            })
        }
        async fn get(
            &self,
            _key: &str,
            _range: GetRange,
        ) -> Result<ravel_object_store::GetOutcome, StoreError> {
            if self.gets.fetch_add(1, Ordering::SeqCst) == 0 {
                self.first_entered.notify_one();
                self.release.notified().await;
                Err(StoreError::Permanent("500 Internal Error".to_string()))
            } else {
                Err(StoreError::AccessDenied("no s3:GetObject".to_string()))
            }
        }
        async fn head(&self, key: &str) -> Result<ravel_object_store::ObjectMeta, StoreError> {
            let _ = key;
            Err(StoreError::NotFound)
        }
        async fn list(
            &self,
            _prefix: &str,
            _page: Option<ravel_object_store::PageToken>,
        ) -> Result<ravel_object_store::ListPage, StoreError> {
            Err(StoreError::Unsupported {
                operation: "list".to_string(),
            })
        }
        async fn list_after(
            &self,
            _prefix: &str,
            _start_after: Option<&str>,
            _page: Option<ravel_object_store::PageToken>,
        ) -> Result<ravel_object_store::ListPage, StoreError> {
            Err(StoreError::Unsupported {
                operation: "list_after".to_string(),
            })
        }
        async fn list_delimited(
            &self,
            _prefix: &str,
        ) -> Result<ravel_object_store::DelimitedList, StoreError> {
            Err(StoreError::Unsupported {
                operation: "list_delimited".to_string(),
            })
        }
        async fn delete(&self, _key: &str) -> Result<(), StoreError> {
            Err(StoreError::Unsupported {
                operation: "delete".to_string(),
            })
        }
        fn capabilities(&self) -> ravel_object_store::Capabilities {
            ravel_object_store::Capabilities::mandatory()
        }
    }

    /// Two overlapping refreshes decide the latest outcome by start order, not
    /// by finish order. The refresh that started first fails with a 5xx and
    /// finishes last; the one that started last fails with `AccessDenied` and
    /// finishes first. Neither read succeeds, so the view stays never-read.
    /// The blind exemption must hold: the later-started refusal is the
    /// `AccessDenied` that says the grant is missing, and the earlier 5xx
    /// finishing after it must not revive the suspension. Ordering the outcome
    /// flag by finish time would let the slow 5xx refuse the baseline.
    #[tokio::test]
    async fn the_latest_refresh_outcome_is_the_latest_started_not_the_latest_finished() {
        let store = Arc::new(SlowFirst5xxThenDenied {
            gets: std::sync::atomic::AtomicUsize::new(0),
            first_entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        let view = view(store.clone(), ManualClock::at(T0));

        // The slow refresh takes ticket 0 and parks in its get.
        let slow = {
            let view = view.clone();
            tokio::spawn(async move { view.refresh().await })
        };
        store.first_entered.notified().await;

        // The fast refresh takes ticket 1, fails AccessDenied, and merges.
        let fast = view.refresh().await.expect_err("denied");
        assert!(fast.is_access_denied(), "{fast}");

        // Release the slow refresh: it fails with a 5xx, started earlier.
        store.release.notify_one();
        let slow = slow.await.expect("join").expect_err("5xx");
        assert!(!slow.is_access_denied(), "{slow}");

        // The later-started AccessDenied is the latest outcome, so the
        // never-read view stays blind and answers the baseline on a bucket
        // with no compat_epoch, however far past the horizon.
        for at in [
            T0,
            T0 + COMPAT_VIEW_HORIZON_NS,
            T0 + 100 * COMPAT_VIEW_HORIZON_NS,
        ] {
            assert_eq!(view.check_fresh(at, 0), Ok(()), "at {at}");
            assert_eq!(
                view.write_policy(at, FAMILY_RSEG, &[7], 7, None),
                Ok(7),
                "at {at}"
            );
        }
        assert!(!view.record_seen());
        assert_eq!(view.last_read_unix_ns(), None);
    }

    #[tokio::test]
    async fn refresh_never_lowers_a_certificate_or_the_epoch() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let cert = |version| sysproto::Certificate {
            version,
            certified_unix_ns: T0,
            ..Default::default()
        };
        let mut high = baseline_record();
        high.compat_epoch = 3;
        high.families[0].certificate = Some(cert(7));
        put_raw(store.as_ref(), high).await;
        let view = view(store.clone(), ManualClock::at(T0));
        view.refresh().await.expect("refresh");

        let mut low = baseline_record();
        low.compat_epoch = 1;
        low.families[0].certificate = Some(cert(6));
        put_raw(store.as_ref(), low).await;
        view.refresh().await.expect("refresh");
        let seen = view.seen_family(FAMILY_RSEG).expect("seen");
        assert_eq!(seen.certificate.map(|c| c.version), Some(7));
        assert_eq!(view.seen_epoch(), 3);

        put_raw(store.as_ref(), baseline_record()).await;
        view.refresh().await.expect("refresh");
        let seen = view.seen_family(FAMILY_RSEG).expect("seen");
        assert_eq!(seen.certificate.map(|c| c.version), Some(7));
    }

    #[tokio::test]
    async fn newer_compat_record_is_typed_and_never_overwritten() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let mut newer = baseline_record();
        newer.format_version = COMPAT_MAX_READ_VERSION + 1;
        put_raw(store.as_ref(), newer).await;
        let before = stored_bytes(store.as_ref()).await;

        let newer_err = |err: &CompatError| {
            matches!(
                err,
                CompatError::CompatRecordNewer { got, ceiling, .. }
                    if *got == COMPAT_MAX_READ_VERSION + 1 && *ceiling == COMPAT_MAX_READ_VERSION
            )
        };
        let err = read_compat(store.as_ref(), &keys())
            .await
            .expect_err("a newer record is not absent");
        assert!(newer_err(&err), "got: {err}");

        let err = update_compat(store.as_ref(), &keys(), |_| Ok(()))
            .await
            .expect_err("update refuses");
        assert!(newer_err(&err), "got: {err}");

        let err = activate_family(store.as_ref(), &keys(), FAMILY_RSEG, 8, "test", T0)
            .await
            .expect_err("activation refuses");
        assert!(newer_err(&err), "got: {err}");

        let err = create_compat(store.as_ref(), &keys(), baseline_record())
            .await
            .expect_err("create refuses");
        assert!(
            matches!(err, CompatError::AlreadyExists { .. }),
            "got: {err}"
        );

        let view = view(store.clone(), ManualClock::at(T0));
        let err = view.refresh().await.expect_err("refresh refuses");
        assert!(newer_err(&err), "got: {err}");
        assert!(view.record_seen(), "a newer record is a record seen");
        assert!(matches!(
            view.write_policy(T0, FAMILY_RSEG, &[7], 7, None),
            Err(CompatRefusal::ViewStale { .. })
        ));

        let after = stored_bytes(store.as_ref()).await;
        assert_eq!(before.0, after.0, "the newer record's bytes are unchanged");
        assert_eq!(before.1, after.1, "the newer record's version is unchanged");
    }

    #[tokio::test]
    async fn activation_raises_by_exactly_one_and_bumps_the_epoch() {
        let store = MemoryStore::new();
        let err = activate_family(&store, &keys(), FAMILY_RSEG, 8, "op", T0)
            .await
            .expect_err("absent record");
        assert!(
            matches!(err, CompatError::RecordAbsent { .. }),
            "got: {err}"
        );

        create_compat(&store, &keys(), baseline_record())
            .await
            .expect("create");
        let (record, _) = activate_family(&store, &keys(), FAMILY_RSEG, 8, "op-a", T0)
            .await
            .expect("activate rseg 8");
        assert_eq!(record.compat_epoch, 1);
        let rseg = &record.families[0];
        assert_eq!(
            (
                rseg.family.as_str(),
                rseg.active_write_version,
                rseg.activated_epoch,
                rseg.activated_unix_ns,
                rseg.activated_by.as_str()
            ),
            (FAMILY_RSEG, 8, 1, T0, "op-a")
        );
        assert_eq!(record.families[1], family(FAMILY_RLOG, 5));
        assert_eq!(record.families[2], family(FAMILY_RSPAN, 5));
        let (read, _) = read_compat(&store, &keys())
            .await
            .expect("read")
            .expect("present");
        assert_eq!(read, record);

        let before = stored_bytes(&store).await;
        for (version, equal_or_lower) in [(8, true), (7, true), (10, false)] {
            let err = activate_family(&store, &keys(), FAMILY_RSEG, version, "op", T0 + 1)
                .await
                .expect_err("refused");
            if equal_or_lower {
                assert!(
                    matches!(
                        err,
                        CompatError::VersionNotAboveActive { active: 8, requested, .. }
                            if requested == version
                    ),
                    "got: {err}"
                );
            } else {
                assert!(
                    matches!(
                        err,
                        CompatError::VersionJump {
                            active: 8,
                            requested: 10,
                            ..
                        }
                    ),
                    "got: {err}"
                );
            }
        }
        let err = activate_family(&store, &keys(), "csnap", 2, "op", T0 + 1)
            .await
            .expect_err("no entry");
        assert!(
            matches!(err, CompatError::FamilyNotInRecord { .. }),
            "got: {err}"
        );
        let err = activate_family(&store, &keys(), "RSEG", 9, "op", T0 + 1)
            .await
            .expect_err("bad name");
        assert!(
            matches!(err, CompatError::FamilyInvalid { .. }),
            "got: {err}"
        );
        assert_eq!(stored_bytes(&store).await, before, "refusals write nothing");

        let (record, _) = activate_family(&store, &keys(), FAMILY_RLOG, 6, "op-b", T0 + 2)
            .await
            .expect("activate rlog 6");
        assert_eq!(record.compat_epoch, 2);
        assert_eq!(record.families[1].activated_epoch, 2);
        assert_eq!(record.families[0].activated_epoch, 1);
        assert_eq!(record.families[0].active_write_version, 8);
    }

    #[tokio::test]
    async fn activation_is_stamped_after_the_fence_complete_it_replaces() {
        let store = MemoryStore::new();
        let mut start = baseline_record();
        start.compat_epoch = 1;
        start.families[0].activated_epoch = 1;
        start.families[0].activated_unix_ns = T0 + 40;
        start.families[0].fence_complete_unix_ns = T0 + 50;
        create_compat(&store, &keys(), start).await.expect("create");

        // A clock behind the stored fence_complete is stamped one past it;
        // a family with no fence_complete takes the clock as it is.
        let (record, _) = activate_family(&store, &keys(), FAMILY_RSEG, 8, "op", T0)
            .await
            .expect("activate rseg 8");
        assert_eq!(record.families[0].activated_unix_ns, T0 + 51);
        assert_eq!(record.families[0].fence_complete_unix_ns, T0 + 50);
        let (record, _) = activate_family(&store, &keys(), FAMILY_RLOG, 6, "op", T0)
            .await
            .expect("activate rlog 6");
        assert_eq!(record.families[1].activated_unix_ns, T0);

        // A clock past it is kept.
        let (record, _) = activate_family(&store, &keys(), FAMILY_RSEG, 9, "op", T0 + 100)
            .await
            .expect("activate rseg 9");
        assert_eq!(record.families[0].activated_unix_ns, T0 + 100);
    }

    #[tokio::test]
    async fn update_refuses_to_lower_anything() {
        let store = MemoryStore::new();
        let mut start = baseline_record();
        start.compat_epoch = 2;
        start.families[0].activated_epoch = 2;
        start.families[0].certificate = Some(sysproto::Certificate {
            version: 7,
            ..Default::default()
        });
        create_compat(&store, &keys(), start).await.expect("create");
        let before = stored_bytes(&store).await;
        type Change = fn(&mut sysproto::CompatRecord);
        let changes: [Change; 5] = [
            |r| r.compat_epoch = 1,
            |r| r.families[0].active_write_version = 6,
            |r| r.families[0].activated_epoch = 1,
            |r| r.families[0].certificate = None,
            |r| {
                r.families.remove(1);
            },
        ];
        for change in changes {
            let err = update_compat(&store, &keys(), |r| {
                change(r);
                Ok(())
            })
            .await
            .expect_err("lowering is refused");
            assert!(matches!(err, CompatError::WouldLower { .. }), "got: {err}");
        }
        assert_eq!(stored_bytes(&store).await, before);
    }

    #[tokio::test]
    async fn update_cas_conflict_is_typed_and_retryable() {
        let inner = MemoryStore::new();
        create_compat(&inner, &keys(), baseline_record())
            .await
            .expect("create");
        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::FailedConditionalWrite).with_key_contains(COMPAT_KEY),
        );
        let store = FaultStore::new(inner, plan);
        let err = activate_family(&store, &keys(), FAMILY_RSEG, 8, "op", T0)
            .await
            .expect_err("conflict");
        assert!(matches!(err, CompatError::CasConflict { .. }), "got: {err}");
        assert!(err.is_retryable());
        assert_eq!(
            store.fault_count(Op::Put, FaultKind::FailedConditionalWrite),
            1
        );
    }

    #[tokio::test]
    async fn compat_record_missing_when_a_fenced_bucket_exists() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let view = view(store.clone(), ManualClock::at(T0));
        let refresh = view.refresh().await.expect("refresh");
        assert!(!refresh.present);

        let unfenced = sysproto::ProvisioningRecord {
            format_version: 3,
            ..Default::default()
        };
        let fenced = sysproto::ProvisioningRecord {
            format_version: 4,
            compat_epoch: 3,
            ..Default::default()
        };
        // No evidence of an activation: the caller's baseline.
        assert_eq!(view.write_policy(T0, FAMILY_RSEG, &[7], 7, None), Ok(7));
        assert_eq!(
            view.write_policy(T0, FAMILY_RSEG, &[7], 7, Some(&unfenced)),
            Ok(7)
        );
        assert_eq!(
            view.write_policy(T0, FAMILY_RSEG, &[7], 7, Some(&fenced)),
            Err(CompatRefusal::CompatRecordMissing {
                bucket_compat_epoch: 3,
                seen_compat_epoch: 0,
            })
        );

        // A record seen at an epoch above zero and then deleted.
        let mut activated = baseline_record();
        activated.compat_epoch = 1;
        create_compat(store.as_ref(), &keys(), activated)
            .await
            .expect("create");
        view.refresh().await.expect("refresh");
        assert_eq!(
            view.write_policy(T0, FAMILY_RSEG, &[7], 7, Some(&fenced)),
            Ok(7)
        );
        store.delete(COMPAT_KEY).await.expect("delete");
        view.refresh().await.expect("refresh");
        let refusal = view
            .write_policy(T0, FAMILY_RSEG, &[7], 7, None)
            .expect_err("missing");
        assert_eq!(
            refusal,
            CompatRefusal::CompatRecordMissing {
                bucket_compat_epoch: 0,
                seen_compat_epoch: 1,
            }
        );
        assert!(!refusal.is_retryable());
    }

    #[tokio::test]
    async fn mac_is_checked_and_verifies_under_any_key() {
        let store = MemoryStore::new();
        let two = CompatKeys::from_file_keys(&[[1; 32], [7; 32]]).expect("keys");
        create_compat(&store, &keys(), baseline_record())
            .await
            .expect("create");
        // Minted under [7; 32], the second of `two`.
        read_compat(&store, &two)
            .await
            .expect("verifies under any key")
            .expect("present");
        let other = CompatKeys::from_file_keys(&[[1; 32]]).expect("keys");
        let err = read_compat(&store, &other).await.expect_err("bad mac");
        assert!(matches!(err, CompatError::BadMac { .. }), "got: {err}");

        let (bytes, _) = stored_bytes(&store).await;
        let mut tampered = sysproto::CompatRecord::decode(bytes.as_ref()).expect("decode");
        tampered.families[0].active_write_version = 6;
        let err = decode_compat(&tampered.encode_to_vec(), &keys()).expect_err("tampered");
        assert!(matches!(err, CompatError::BadMac { .. }), "got: {err}");
        tampered.mac.clear();
        let err = decode_compat(&tampered.encode_to_vec(), &keys()).expect_err("no mac");
        assert!(matches!(err, CompatError::MissingMac { .. }), "got: {err}");

        assert!(matches!(
            CompatKeys::from_file_keys(&[]),
            Err(CompatError::NoKeys)
        ));
    }

    #[tokio::test]
    async fn malformed_records_are_typed() {
        let store = MemoryStore::new();
        let mut dup = baseline_record();
        dup.families.push(family(FAMILY_RSEG, 7));
        let err = create_compat(&store, &keys(), dup).await.expect_err("dup");
        assert!(matches!(err, CompatError::Corrupt { .. }), "got: {err}");

        let mut upper = baseline_record();
        upper.families[0].family = "RSEG".to_string();
        put_raw(&store, upper).await;
        let err = read_compat(&store, &keys()).await.expect_err("upper");
        assert!(matches!(err, CompatError::Corrupt { .. }), "got: {err}");

        let mut zero = baseline_record();
        zero.format_version = 0;
        let mut bytes_zero = zero.clone();
        seal(&mut bytes_zero, &keys());
        let err = decode_compat(&bytes_zero.encode_to_vec(), &keys()).expect_err("v0");
        assert!(
            matches!(err, CompatError::VersionBelowFloor { got: 0, .. }),
            "got: {err}"
        );
    }

    /// [`baseline_record`] with the record families at the versions `didx`
    /// activation needs (ADR-5255 decision 6), and no `didx` entry.
    fn record_ready_for_didx() -> sysproto::CompatRecord {
        let mut record = baseline_record();
        record.families.push(family(FAMILY_COMPACTION_RECORD, 3));
        record.families.push(family(FAMILY_REWRITE_RECORD, 2));
        record
    }

    #[tokio::test]
    async fn write_policy_didx_answers_zero_when_absent() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let view = view(store.clone(), ManualClock::at(T0));
        let writable = [0, DIDX_CONTAINER_VERSIONS[0]];
        // No record at all: the baseline, 0.
        assert_eq!(
            view.write_policy(T0, FAMILY_DIDX, &writable, 0, None),
            Ok(0)
        );

        create_compat(store.as_ref(), &keys(), record_ready_for_didx())
            .await
            .expect("create");
        view.refresh().await.expect("refresh");
        // A record without a didx entry: still 0, "write no index".
        assert_eq!(
            view.write_policy(T0, FAMILY_DIDX, &writable, 0, None),
            Ok(0)
        );
        // A caller without 0 in its writable set is refused, which a
        // publisher also reads as no index.
        assert!(matches!(
            view.write_policy(T0, FAMILY_DIDX, &DIDX_CONTAINER_VERSIONS, 0, None),
            Err(CompatRefusal::ActiveVersionNotWritable { active: 0, .. })
        ));

        activate_family(store.as_ref(), &keys(), FAMILY_DIDX, 1, "op", T0)
            .await
            .expect("activate didx 1");
        view.refresh().await.expect("refresh");
        assert_eq!(
            view.write_policy(T0, FAMILY_DIDX, &writable, 0, None),
            Ok(1)
        );
    }

    #[tokio::test]
    async fn a_baseline_zero_family_entry_is_inserted_only_at_1() {
        let store = MemoryStore::new();
        create_compat(&store, &keys(), record_ready_for_didx())
            .await
            .expect("create");
        let before = stored_bytes(&store).await;
        for (family_name, version) in [(FAMILY_DIDX, 0), ("zidx", 0)] {
            let err = activate_family(&store, &keys(), family_name, version, "op", T0)
                .await
                .expect_err("zero");
            assert!(matches!(err, CompatError::ZeroVersion { .. }), "got: {err}");
        }
        let err = activate_family(&store, &keys(), FAMILY_DIDX, 2, "op", T0)
            .await
            .expect_err("a jump from the absent entry");
        assert!(
            matches!(
                err,
                CompatError::VersionJump {
                    active: 0,
                    requested: 2,
                    ..
                }
            ),
            "got: {err}"
        );
        // A family this build does not know gets no entry, whatever its name.
        let err = activate_family(&store, &keys(), "zidx", 1, "op", T0)
            .await
            .expect_err("unknown family");
        assert!(
            matches!(err, CompatError::FamilyNotInRecord { .. }),
            "got: {err}"
        );
        assert_eq!(stored_bytes(&store).await, before, "refusals write nothing");

        let (record, _) = activate_family(&store, &keys(), FAMILY_DIDX, 1, "op", T0)
            .await
            .expect("activate didx 1");
        let didx = record
            .families
            .iter()
            .find(|f| f.family == FAMILY_DIDX)
            .expect("inserted");
        assert_eq!(
            (didx.active_write_version, didx.activated_epoch),
            (1, record.compat_epoch)
        );
        assert_eq!(record.compat_epoch, 1);
    }

    /// [`baseline_record`] with the record families at their baseline, 1, as
    /// `compat init` writes them.
    fn record_with_record_families_at_1() -> sysproto::CompatRecord {
        let mut record = baseline_record();
        record.families.push(family(FAMILY_COMPACTION_RECORD, 1));
        record.families.push(family(FAMILY_REWRITE_RECORD, 1));
        record
    }

    fn active_of(record: &sysproto::CompatRecord, name: &str) -> u32 {
        record
            .families
            .iter()
            .find(|f| f.family == name)
            .map_or(0, |f| f.active_write_version)
    }

    /// Activating `family` at `version` over `store` refuses
    /// `PrerequisiteNotActive` and writes nothing; returns `(requires,
    /// minimum, active, next)` and the refusal's text.
    async fn refused_prerequisite(
        store: &MemoryStore,
        family_name: &str,
        version: u32,
    ) -> ((String, u32, u32, u32), String) {
        let before = stored_bytes(store).await;
        let err = activate_family(store, &keys(), family_name, version, "op", T0)
            .await
            .expect_err("refused");
        assert_eq!(
            stored_bytes(store).await,
            before,
            "a refusal writes nothing"
        );
        let text = err.to_string();
        match err {
            CompatError::PrerequisiteNotActive {
                family: refused,
                version: refused_version,
                requires,
                minimum,
                active,
                next,
            } => {
                assert_eq!((refused.as_str(), refused_version), (family_name, version));
                ((requires, minimum, active, next), text)
            }
            other => panic!("expected PrerequisiteNotActive, got {other:?}"),
        }
    }

    /// `rewrite-record` 2 needs `compaction-record` active at 3 (ADR-5255
    /// decision 6): a build older than release R writes only `rewrite-record`
    /// 1, so the binary-rollback limit must not start before `compaction-record`
    /// 3. Each refusal names the next `compaction-record` step as a full
    /// command; once it is at 3, the activation succeeds.
    #[tokio::test]
    async fn rewrite_record_2_needs_compaction_record_3() {
        let store = MemoryStore::new();
        create_compat(&store, &keys(), record_with_record_families_at_1())
            .await
            .expect("create");
        let cr = FAMILY_COMPACTION_RECORD.to_string();

        let (refusal, text) = refused_prerequisite(&store, FAMILY_REWRITE_RECORD, 2).await;
        assert_eq!(refusal, (cr.clone(), 3, 1, 2));
        assert!(
            text.contains("run compat activate --family compaction-record --version 2 first"),
            "{text}"
        );

        activate_family(&store, &keys(), FAMILY_COMPACTION_RECORD, 2, "op", T0)
            .await
            .expect("compaction-record 2");
        let (refusal, text) = refused_prerequisite(&store, FAMILY_REWRITE_RECORD, 2).await;
        assert_eq!(refusal, (cr, 3, 2, 3));
        assert!(
            text.contains("run compat activate --family compaction-record --version 3 first"),
            "{text}"
        );

        activate_family(&store, &keys(), FAMILY_COMPACTION_RECORD, 3, "op", T0)
            .await
            .expect("compaction-record 3");
        let (record, _) = activate_family(&store, &keys(), FAMILY_REWRITE_RECORD, 2, "op", T0)
            .await
            .expect("rewrite-record 2 once compaction-record is at 3");
        assert_eq!(active_of(&record, FAMILY_REWRITE_RECORD), 2);
        assert_eq!(active_of(&record, FAMILY_COMPACTION_RECORD), 3);
    }

    /// The order check runs inside `activate_family`'s own CAS, not only in a
    /// caller's pre-check: called directly over a record at the record
    /// families' baseline, `didx` 1 and `rewrite-record` 2 both refuse and
    /// write nothing, and the record still holds every family where it was.
    #[tokio::test]
    async fn activate_family_checks_order_inside_cas() {
        let store = MemoryStore::new();
        create_compat(&store, &keys(), record_with_record_families_at_1())
            .await
            .expect("create");
        let cr = FAMILY_COMPACTION_RECORD.to_string();

        let (refusal, _) = refused_prerequisite(&store, FAMILY_DIDX, 1).await;
        assert_eq!(refusal, (cr.clone(), 3, 1, 2));
        let (refusal, _) = refused_prerequisite(&store, FAMILY_REWRITE_RECORD, 2).await;
        assert_eq!(refusal, (cr, 3, 1, 2));

        let (record, _) = read_compat(&store, &keys())
            .await
            .expect("read")
            .expect("present");
        assert_eq!(record.compat_epoch, 0);
        assert_eq!(active_of(&record, FAMILY_REWRITE_RECORD), 1);
        assert!(record.families.iter().all(|f| f.family != FAMILY_DIDX));
    }

    /// The previous release's `activate_family` change, copied: it edits the
    /// named entry in place and refuses a family the record lacks. It knows
    /// no baseline-0 family and no cross-family prerequisite. Run through
    /// [`update_compat`], which this release did not change, it is the
    /// previous release's whole update path.
    fn previous_release_activate(
        record: &mut sysproto::CompatRecord,
        family: &str,
        version: u32,
        now_ns: i64,
    ) -> Result<(), CompatError> {
        let epoch = record.compat_epoch + 1;
        let entry = record
            .families
            .iter_mut()
            .find(|f| f.family == family)
            .ok_or_else(|| CompatError::FamilyNotInRecord {
                family: family.to_string(),
            })?;
        entry.active_write_version = version;
        entry.activated_epoch = epoch;
        entry.activated_unix_ns = now_ns;
        entry.activated_by = "previous release".to_string();
        record.compat_epoch = epoch;
        Ok(())
    }

    #[tokio::test]
    async fn previous_release_keeps_didx_compat_entry() {
        let store = MemoryStore::new();
        create_compat(&store, &keys(), record_ready_for_didx())
            .await
            .expect("create");
        let (record, _) = activate_family(&store, &keys(), FAMILY_DIDX, 1, "op", T0)
            .await
            .expect("activate didx 1");
        let didx = record
            .families
            .iter()
            .find(|f| f.family == FAMILY_DIDX)
            .cloned()
            .expect("didx entry");

        let (after, _) = update_compat(&store, &keys(), |r| {
            previous_release_activate(r, FAMILY_RSEG, 8, T0 + 1)
        })
        .await
        .expect("the previous release activates rseg");
        assert_eq!(after.families[0].active_write_version, 8);
        let (read, _) = read_compat(&store, &keys())
            .await
            .expect("read")
            .expect("present");
        assert_eq!(read, after);
        assert_eq!(
            read.families.iter().find(|f| f.family == FAMILY_DIDX),
            Some(&didx),
            "the didx entry survives unchanged"
        );

        // A rewrite that dropped the entry, as a build rebuilding the list from
        // its own known families would, is refused rather than written.
        let before = stored_bytes(&store).await;
        let err = update_compat(&store, &keys(), |r| {
            r.families.retain(|f| f.family != FAMILY_DIDX);
            Ok(())
        })
        .await
        .expect_err("removal");
        assert!(matches!(err, CompatError::WouldLower { .. }), "got: {err}");
        assert_eq!(stored_bytes(&store).await, before);
    }

    fn record_with_catalog_head(version: u32) -> sysproto::CompatRecord {
        let mut record = baseline_record();
        record.families.push(family(FAMILY_CATALOG_HEAD, version));
        record
    }

    #[tokio::test]
    async fn rollup_family_starts_at_zero_and_needs_catalog_head_three() {
        assert!(KNOWN_FAMILIES.contains(&FAMILY_ROLLUP));
        assert!(is_baseline_zero_family(FAMILY_ROLLUP));
        assert_eq!(rollup_gate(None, T0, None), Err(RollupGateClosed::NoPolicy));

        let store: Arc<MemoryStore> = Arc::new(MemoryStore::new());
        let view = view(store.clone(), ManualClock::at(T0));
        create_compat(store.as_ref(), &keys(), record_with_catalog_head(2))
            .await
            .expect("create");
        view.refresh().await.expect("refresh");
        // No entry reads as 0, "write nothing".
        assert_eq!(
            view.write_policy(T0, FAMILY_ROLLUP, &[0, 1], 0, None),
            Ok(0)
        );
        assert_eq!(
            rollup_gate(Some(&view), T0, None),
            Err(RollupGateClosed::RollupInactive)
        );

        let (refusal, text) = refused_prerequisite(&store, FAMILY_ROLLUP, 1).await;
        assert_eq!(refusal, (FAMILY_CATALOG_HEAD.to_string(), 3, 2, 3));
        assert!(
            text.contains("run compat activate --family catalog-head --version 3 first"),
            "{text}"
        );

        activate_family(store.as_ref(), &keys(), FAMILY_CATALOG_HEAD, 3, "op", T0)
            .await
            .expect("catalog-head 3");
        view.refresh().await.expect("refresh");
        assert_eq!(
            rollup_gate(Some(&view), T0, None),
            Err(RollupGateClosed::RollupInactive),
            "catalog-head 3 alone builds nothing"
        );
        let (record, _) = activate_family(store.as_ref(), &keys(), FAMILY_ROLLUP, 1, "op", T0)
            .await
            .expect("rollup 1 once catalog-head is at 3");
        assert_eq!(active_of(&record, FAMILY_ROLLUP), 1);
        view.refresh().await.expect("refresh");
        assert_eq!(rollup_gate(Some(&view), T0, None), Ok(()));
        assert!(matches!(
            rollup_gate(Some(&view), T0 + COMPAT_VIEW_HORIZON_NS, None),
            Err(RollupGateClosed::Refused(CompatRefusal::ViewStale { .. }))
        ));
    }

    /// The gate checks `catalog-head` itself, so a record that reached
    /// `rollup` 1 past the activation order still builds nothing.
    #[tokio::test]
    async fn rollup_gate_is_closed_below_catalog_head_three() {
        for active in [1u16, 2] {
            let store = Arc::new(MemoryStore::new());
            let mut record = record_with_catalog_head(active.into());
            record.families.push(family(FAMILY_ROLLUP, 1));
            put_raw(store.as_ref(), record).await;
            let view = view(store, ManualClock::at(T0));
            view.refresh().await.expect("refresh");
            assert_eq!(
                rollup_gate(Some(&view), T0, None),
                Err(RollupGateClosed::CatalogHeadBelow { active })
            );
        }
    }

    /// What a build that does not know `rollup` does with the entry, shown
    /// with a name this build does not know: it reads the record, answers for
    /// its own families, and carries the entry through its own activation.
    #[tokio::test]
    async fn a_family_this_build_does_not_know_is_tolerated() {
        let unknown = "a-later-family";
        assert!(!KNOWN_FAMILIES.contains(&unknown));
        let store = Arc::new(MemoryStore::new());
        let mut record = baseline_record();
        record.families.push(family(unknown, 1));
        put_raw(store.as_ref(), record).await;
        let view = view(store.clone(), ManualClock::at(T0));
        view.refresh().await.expect("the record is accepted");
        assert_eq!(view.write_policy(T0, FAMILY_RSEG, &[7], 7, None), Ok(7));

        let (after, _) = activate_family(store.as_ref(), &keys(), FAMILY_RSEG, 8, "op", T0)
            .await
            .expect("activate a known family");
        assert_eq!(active_of(&after, unknown), 1);
    }

    proptest! {
        #[test]
        fn arbitrary_bytes_never_panic_and_never_verify(bytes in proptest::collection::vec(any::<u8>(), 0..256)) {
            if let Ok(record) = decode_compat(&bytes, &keys()) {
                // Only a record carrying a genuine MAC can decode.
                let mut resealed = record.clone();
                seal(&mut resealed, &keys());
                prop_assert_eq!(resealed.mac, record.mac);
            }
        }

        #[test]
        fn a_sealed_record_round_trips(epoch in 0u64..1_000, version in 1u32..100, by in "[a-z]{0,8}") {
            let mut record = baseline_record();
            record.compat_epoch = epoch;
            record.families[0].active_write_version = version;
            record.families[0].activated_by = by;
            record.format_version = COMPAT_FORMAT_VERSION;
            seal(&mut record, &keys());
            let decoded = decode_compat(&record.encode_to_vec(), &keys()).expect("round trip");
            prop_assert_eq!(decoded, record);
        }
    }
}
