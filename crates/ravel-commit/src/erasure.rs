//! Selective-erasure record construction, encoding/decoding, and validation
//! (ADR-0064, docs/catalog-and-mvcc.md). Three durable record types:
//!
//! - [`ErasureRequest`] (`.dreq`): a durable, immutable erasure predicate. It
//!   necessarily names the subject, so it is deletable after completion plus
//!   the protection horizon (ADR-0064 decision 5).
//! - [`ErasureCompletion`] (`.done`): permanent, PII-free audit evidence. By
//!   construction it carries no predicate key or value, only a blake3 hash of
//!   the canonical predicate encoding, per-bucket dropped counts, timestamps,
//!   and a closed-enum deferral cause.
//! - [`RewriteRecord`] (`rw.<hash16>.cmt`): the publish record for one bucket
//!   rewrite that physically drops matching records (ADR-0064 decision 3).
//!
//! Every timestamp is caller-supplied: this crate never reads the system
//! clock. Validation on decode matches the rigor of [`crate::record`]: a
//! `format_version` check, a `tenant_hash` length check, and the additional
//! frozen-format invariants each message carries.

use prost::Message;
use ravel_proto::commit::v1::{
    CompactionInputIdentity, ErasureCompletion, ErasureDeferralCause, ErasureRequest, RewriteRecord,
};
use uuid::Uuid;

use crate::keys::{
    compaction_record_key, parse_compaction_record_key, parse_rewrite_record_key,
    rewrite_record_key,
};
use crate::signal;

/// The only supported `format_version` of an erasure request and an erasure
/// completion, and the `RewriteRecord.format_version` of a rewrite that
/// carries no `count_index`.
pub const FORMAT_VERSION: u32 = 1;
/// The `RewriteRecord.format_version` of a rewrite that carries
/// `count_index` (field 12), and the ceiling of the rewrite record's
/// supported range (ADR-5255 decision 5).
pub const REWRITE_COUNT_INDEX_FORMAT_VERSION: u32 = 2;

/// Errors building, validating, or decoding a selective-erasure record.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ErasureError {
    #[error("invalid tenant_hash length: expected 16 bytes, got {0}")]
    InvalidTenantHashLen(usize),
    #[error("unsupported format_version: expected {expected}, got {actual}")]
    UnsupportedFormatVersion { expected: u32, actual: u32 },
    #[error("unsupported rewrite record format_version: supported {min}..={max}, got {actual}")]
    UnsupportedRewriteFormatVersion { min: u32, max: u32, actual: u32 },
    #[error(
        "format_version {0} rewrite record carries no count_index: only a record that sets it is version 2"
    )]
    MissingCountIndex(u32),
    #[error(
        "format_version {0} rewrite record sets count_index: only a format_version 2 record may"
    )]
    CountIndexOnVersionOne(u32),
    #[error("rewrite record count_index is invalid: {0}")]
    InvalidCountIndex(crate::record::CountIndexRefError),
    #[error("unknown or unspecified signal enum value {0}")]
    UnknownSignal(i32),
    #[error("invalid request id {0:?}: not a UUID")]
    InvalidRequestId(String),
    #[error("empty predicate: an erasure predicate must have at least one matcher")]
    EmptyPredicate,
    #[error("empty predicate matcher key: every matcher must name a label/attribute key")]
    EmptyPredicateMatcherKey,
    #[error("event-time window out of order: window_start_ns {start} > window_end_ns {end}")]
    WindowOutOfOrder { start: i64, end: i64 },
    #[error("invalid predicate_hash length: expected 32 bytes, got {0}")]
    InvalidPredicateHashLen(usize),
    #[error(
        "erasure timestamps out of order: requested_unix_ns {requested} > completed_unix_ns {completed}"
    )]
    TimestampsOutOfOrder { requested: i64, completed: i64 },
    #[error("unknown deferral cause enum value {0}")]
    UnknownDeferralCause(i32),
    #[error("invalid input_set_hash length: expected 32 bytes, got {0}")]
    InvalidInputSetHashLen(usize),
    #[error(
        "rewrite record sets both `inputs` and `superseded_record_key`: exactly one may be set"
    )]
    BothInputsAndSuperseded,
    #[error(
        "rewrite record sets neither `inputs` nor `superseded_record_key`: exactly one must be set"
    )]
    NeitherInputsNorSuperseded,
    #[error(
        "input_set_hash mismatch: the record's input_set_hash is not the hash computed from its own inputs/superseded_record_key and applied request ids"
    )]
    InputSetHashMismatch,
    #[error("superseded_record_key {0:?} does not parse as a compaction or rewrite record key")]
    InvalidSupersededRecordKey(String),
    #[error(
        "superseded_record_key {0:?} of a rewrite record is not the canonical rendering of the key it parses to"
    )]
    NonCanonicalSupersededRecordKey(String),
    #[error(
        "superseded_record_key names a different bucket than this record: key names \
         (tenant={key_tenant_hex}, signal={key_signal:?}, shard={key_shard}, hour={key_hour}), \
         record is (tenant={record_tenant_hex}, signal={record_signal:?}, shard={record_shard}, hour={record_hour})"
    )]
    SupersededRecordKeyBucketMismatch {
        key_tenant_hex: String,
        key_signal: i32,
        key_shard: u32,
        key_hour: u32,
        record_tenant_hex: String,
        record_signal: i32,
        record_shard: u32,
        record_hour: u32,
    },
    #[error("duplicate applied request id {0:?} across a rewrite record's drops")]
    DuplicateAppliedRequestId(String),
    #[error("rewrite record inputs are not sorted canonically (index {index})")]
    InputsNotSorted { index: usize },
    #[error(
        "bucket drop signal {bucket_drop} does not match the completion's top-level signal {completion}"
    )]
    BucketDropSignalMismatch { completion: i32, bucket_drop: i32 },
    #[error("empty drops: a rewrite record must apply at least one erasure request")]
    EmptyDrops,
    #[error("invalid output part content_hash length: expected 32 bytes, got {0}")]
    InvalidPartContentHashLen(usize),
    #[error("protobuf decode error: {0}")]
    Decode(#[from] prost::DecodeError),
}

impl ErasureError {
    /// True when the record carries a format version above the highest this
    /// build reads: a peer on a newer build can read it during a rolling
    /// upgrade, so a query surface answers it as retryable. A version below
    /// the supported one (proto3's default 0, an unstamped field) is false,
    /// like every other variant: it is a fault in immutable stored bytes that
    /// no build reads.
    ///
    /// An unknown signal is false for every value. Requests and rewrite
    /// records are read only under their own signal's key prefix and checked
    /// against it, and a newer build writes a new signal under a prefix this
    /// build never lists, so an unknown signal read here is a record that
    /// disagrees with its own key. An unknown deferral cause is false too: it
    /// comes only from a completion record, which no query route decodes.
    ///
    /// Every variant is named, so a new one fails to compile until it is
    /// classified here.
    pub fn is_newer_format_version(&self) -> bool {
        match self {
            ErasureError::UnsupportedFormatVersion { expected, actual } => actual > expected,
            ErasureError::UnsupportedRewriteFormatVersion { max, actual, .. } => actual > max,

            ErasureError::MissingCountIndex(_)
            | ErasureError::CountIndexOnVersionOne(_)
            | ErasureError::InvalidCountIndex(_)
            | ErasureError::UnknownSignal(_)
            | ErasureError::UnknownDeferralCause(_)
            | ErasureError::InvalidTenantHashLen(_)
            | ErasureError::InvalidRequestId(_)
            | ErasureError::EmptyPredicate
            | ErasureError::EmptyPredicateMatcherKey
            | ErasureError::WindowOutOfOrder { .. }
            | ErasureError::InvalidPredicateHashLen(_)
            | ErasureError::TimestampsOutOfOrder { .. }
            | ErasureError::InvalidInputSetHashLen(_)
            | ErasureError::BothInputsAndSuperseded
            | ErasureError::NeitherInputsNorSuperseded
            | ErasureError::InputSetHashMismatch
            | ErasureError::InvalidSupersededRecordKey(_)
            | ErasureError::NonCanonicalSupersededRecordKey(_)
            | ErasureError::SupersededRecordKeyBucketMismatch { .. }
            | ErasureError::DuplicateAppliedRequestId(_)
            | ErasureError::InputsNotSorted { .. }
            | ErasureError::BucketDropSignalMismatch { .. }
            | ErasureError::EmptyDrops
            | ErasureError::InvalidPartContentHashLen(_)
            | ErasureError::Decode(_) => false,
        }
    }
}

fn check_tenant_hash(bytes: &[u8]) -> Result<(), ErasureError> {
    if bytes.len() == 16 {
        Ok(())
    } else {
        Err(ErasureError::InvalidTenantHashLen(bytes.len()))
    }
}

fn check_format_version(actual: u32) -> Result<(), ErasureError> {
    if actual == FORMAT_VERSION {
        Ok(())
    } else {
        Err(ErasureError::UnsupportedFormatVersion {
            expected: FORMAT_VERSION,
            actual,
        })
    }
}

fn check_signal(raw: i32) -> Result<(), ErasureError> {
    signal::from_proto(raw)
        .map(|_| ())
        .map_err(|_| ErasureError::UnknownSignal(raw))
}

fn check_request_id(s: &str) -> Result<(), ErasureError> {
    Uuid::parse_str(s)
        .map(|_| ())
        .map_err(|_| ErasureError::InvalidRequestId(s.to_string()))
}

// --- ErasureRequest ---

/// Structural invariants every [`ErasureRequest`] must satisfy. Rejects the
/// empty predicate (an empty conjunction matches every record, which for an
/// irreversible erasure is catastrophic) and an out-of-order event-time
/// window. Zero/zero window means "no range restriction" and is valid.
pub fn validate_request(record: &ErasureRequest) -> Result<(), ErasureError> {
    check_format_version(record.format_version)?;
    check_tenant_hash(&record.tenant_hash)?;
    check_signal(record.signal)?;
    check_request_id(&record.request_id)?;
    if record.predicate.is_empty() {
        return Err(ErasureError::EmptyPredicate);
    }
    if record.predicate.iter().any(|m| m.key.is_empty()) {
        return Err(ErasureError::EmptyPredicateMatcherKey);
    }
    // Zero on either bound means "unset" (no restriction on that side); only a
    // fully-specified window is order-checked, matching this file's
    // zero-as-unset convention for scalar timestamp fields.
    if record.window_start_ns != 0
        && record.window_end_ns != 0
        && record.window_start_ns > record.window_end_ns
    {
        return Err(ErasureError::WindowOutOfOrder {
            start: record.window_start_ns,
            end: record.window_end_ns,
        });
    }
    Ok(())
}

/// Serialize an [`ErasureRequest`]. Infallible: encoding a well-formed message
/// cannot fail.
pub fn encode_request(record: &ErasureRequest) -> bytes::Bytes {
    record.encode_to_vec().into()
}

/// Deserialize and validate an [`ErasureRequest`].
pub fn decode_request(bytes: &[u8]) -> Result<ErasureRequest, ErasureError> {
    let record = ErasureRequest::decode(bytes)?;
    validate_request(&record)?;
    Ok(record)
}

// --- ErasureCompletion ---

/// Structural invariants every [`ErasureCompletion`] must satisfy. The
/// predicate is represented only by its 32-byte blake3 hash; there is no
/// field here that could hold a plaintext predicate key or value, so the
/// PII-exclusion guarantee is structural (see the module docs and the
/// `completion_encoding_carries_no_predicate_plaintext` test).
pub fn validate_completion(record: &ErasureCompletion) -> Result<(), ErasureError> {
    check_format_version(record.format_version)?;
    check_tenant_hash(&record.tenant_hash)?;
    check_signal(record.signal)?;
    check_request_id(&record.request_id)?;
    if record.predicate_hash.len() != 32 {
        return Err(ErasureError::InvalidPredicateHashLen(
            record.predicate_hash.len(),
        ));
    }
    // Reject unknown enum values, so a completion written by a future writer
    // with a deferral cause this version cannot interpret is a typed error
    // rather than a silently-misread integer.
    ErasureDeferralCause::try_from(record.deferral_cause)
        .map_err(|_| ErasureError::UnknownDeferralCause(record.deferral_cause))?;
    // Every per-bucket drop belongs to this completion's own request, so its
    // signal must equal the completion's top-level signal. A mismatch means a
    // bucket drop for the wrong signal was folded in and is rejected, never
    // silently accepted (ADR-0064 decision 4, amended).
    for drop in &record.bucket_drops {
        if drop.signal != record.signal {
            return Err(ErasureError::BucketDropSignalMismatch {
                completion: record.signal,
                bucket_drop: drop.signal,
            });
        }
    }
    if record.requested_unix_ns != 0
        && record.completed_unix_ns != 0
        && record.requested_unix_ns > record.completed_unix_ns
    {
        return Err(ErasureError::TimestampsOutOfOrder {
            requested: record.requested_unix_ns,
            completed: record.completed_unix_ns,
        });
    }
    Ok(())
}

/// Serialize an [`ErasureCompletion`]. Infallible.
pub fn encode_completion(record: &ErasureCompletion) -> bytes::Bytes {
    record.encode_to_vec().into()
}

/// Deserialize and validate an [`ErasureCompletion`].
pub fn decode_completion(bytes: &[u8]) -> Result<ErasureCompletion, ErasureError> {
    let record = ErasureCompletion::decode(bytes)?;
    validate_completion(&record)?;
    Ok(record)
}

// --- CompactionRecord ---

/// Domain-separation prefix for [`compute_compaction_input_set_hash`].
/// Distinct from [`REWRITE_INPUT_SET_HASH_DOMAIN`] so the two hashes can
/// never collide even if the same input byte sequence were fed to both.
pub const COMPACTION_INPUT_SET_HASH_DOMAIN: &[u8] = b"ravel-compaction-input-set-v1\0";

/// Canonical `input_set_hash` for a `CompactionRecord`
/// (docs/catalog-and-mvcc.md): blake3 over a domain-separated, length-framed
/// encoding of the sorted input identities.
///
/// The preimage is [`COMPACTION_INPUT_SET_HASH_DOMAIN`], then a
/// little-endian `u64` count of `inputs`, then for each input its
/// `writer_id` UTF-8 bytes (length-prefixed by a little-endian `u64`), then
/// its `writer_epoch` and `writer_seq` as little-endian `u64`.
///
/// This function does not sort: `inputs` must already be in canonical order
/// by `(writer_id, writer_epoch, writer_seq)`, the same discipline
/// [`compute_rewrite_input_set_hash`] documents for its own `inputs` case
/// (whose preimage shape this mirrors).
///
/// The single source of truth for this hash (issue #830): both the
/// compactor (`ravel_maintain::read::input_set_hash`, which builds the
/// identity list from its decoded, canonically-sorted `InputRecord`s before
/// calling this) and `ravel_catalog`'s `seal_divergence` (which recomputes
/// this from a stored compaction record's own declared `inputs`, in whatever
/// order the record carries them, to check against its declared
/// `input_set_hash`) call this rather than keeping their own copies that
/// could drift apart.
pub fn compute_compaction_input_set_hash(inputs: &[CompactionInputIdentity]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(COMPACTION_INPUT_SET_HASH_DOMAIN);
    hasher.update(&(inputs.len() as u64).to_le_bytes());
    for input in inputs {
        let wid = input.writer_id.as_bytes();
        hasher.update(&(wid.len() as u64).to_le_bytes());
        hasher.update(wid);
        hasher.update(&input.writer_epoch.to_le_bytes());
        hasher.update(&input.writer_seq.to_le_bytes());
    }
    *hasher.finalize().as_bytes()
}

/// Domain-separation prefix for
/// [`compute_superseding_compaction_input_set_hash`]. Distinct from both
/// [`COMPACTION_INPUT_SET_HASH_DOMAIN`] and [`REWRITE_INPUT_SET_HASH_DOMAIN`],
/// so a version 2 record never hashes to its predecessor's key.
pub const SUPERSEDING_COMPACTION_INPUT_SET_HASH_DOMAIN: &[u8] =
    b"ravel-compaction-input-set-v2-superseding\0";

/// Canonical `input_set_hash` for a `format_version` 2 `CompactionRecord`
/// (ADR-0066, force 2 amendment, item 2): blake3 over
/// `(inputs, superseded_record_key)`.
///
/// The preimage is [`SUPERSEDING_COMPACTION_INPUT_SET_HASH_DOMAIN`], then the
/// inputs framed exactly as [`compute_compaction_input_set_hash`] frames them
/// (a little-endian `u64` count, then per input its length-prefixed
/// `writer_id`, `writer_epoch` and `writer_seq`), then the UTF-8 bytes of
/// `superseded_record_key` prefixed by their length as a little-endian `u64`.
/// Like the version 1 hash it does not sort `inputs`.
///
/// The one preimage shared by the writer of a version 2 record and the
/// decode-time check in [`crate::record::validate_compaction`].
pub fn compute_superseding_compaction_input_set_hash(
    inputs: &[CompactionInputIdentity],
    superseded_record_key: &str,
) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(SUPERSEDING_COMPACTION_INPUT_SET_HASH_DOMAIN);
    hasher.update(&(inputs.len() as u64).to_le_bytes());
    for input in inputs {
        let wid = input.writer_id.as_bytes();
        hasher.update(&(wid.len() as u64).to_le_bytes());
        hasher.update(wid);
        hasher.update(&input.writer_epoch.to_le_bytes());
        hasher.update(&input.writer_seq.to_le_bytes());
    }
    hasher.update(&(superseded_record_key.len() as u64).to_le_bytes());
    hasher.update(superseded_record_key.as_bytes());
    *hasher.finalize().as_bytes()
}

// --- RewriteRecord ---

/// Domain-separation prefix for [`compute_rewrite_input_set_hash`]. Distinct
/// from [`COMPACTION_INPUT_SET_HASH_DOMAIN`] so the two hashes can never
/// collide even if the same input byte sequence were fed to both.
pub const REWRITE_INPUT_SET_HASH_DOMAIN: &[u8] = b"ravel-rewrite-input-set-v1\0";

/// Compute the canonical `input_set_hash` for a [`RewriteRecord`]
/// (ADR-0064 decision 3, amended). This hash names the rewrite by exactly
/// what it supersedes and which erasure requests it applied, and is what the
/// rewrite record is keyed by (`rw.<hash16>.cmt`) under `CreateIfAbsent`.
///
/// The preimage, in order, is:
///
/// 1. the [`REWRITE_INPUT_SET_HASH_DOMAIN`] tag;
/// 2. a single case-discriminant byte, `0x00` for the inputs case or `0x01`
///    for the superseded case;
/// 3. exactly one of
///    - (inputs, discriminant `0x00`) if `inputs` is non-empty: a
///      little-endian `u64` count of the inputs, then for each input its
///      `writer_id` UTF-8 bytes (length-prefixed by a little-endian `u64`),
///      then its `writer_epoch` and `writer_seq` as little-endian `u64` —
///      the same shape [`compute_compaction_input_set_hash`] uses; or
///    - (superseded, discriminant `0x01`) if `superseded_record_key` is
///      `Some`: its UTF-8 bytes prefixed by their length as a little-endian
///      `u64`;
/// 4. a little-endian `u64` count of `applied_request_ids`, then each
///    request id's UTF-8 bytes (length-prefixed the same way).
///
/// The discriminant byte makes the two cases produce disjoint preimages by
/// construction: with only length-prefix framing and no discriminant, a
/// crafted `inputs` set and a crafted `superseded_record_key` string could
/// in principle produce byte-identical preimages (the count field of one
/// case and the length field of the other occupy the same position), even
/// though this crate's own validation makes that unreachable in practice
/// today (every `RewriteDrop.request_id` must be UUID-shaped). The
/// discriminant makes the "distinct by construction" claim actually true,
/// not merely true for every input this crate currently accepts.
///
/// This function does NOT sort. Inputs must already arrive sorted canonically
/// by `(writer_id, writer_epoch, writer_seq)` (per the proto comment on
/// `RewriteRecord.inputs`), matching how the sibling compaction hash works.
/// Callers MUST likewise sort `applied_request_ids` lexicographically before
/// calling. That sorting is exactly what makes an identical-batch retry
/// idempotent: the same sorted set yields the same hash, hence the same
/// `CreateIfAbsent` key, so a retry addresses the same object; two batches
/// that applied a different set of requests hash differently and diverge into
/// distinct records.
///
/// # Panics
///
/// Panics unless exactly one of `inputs` (non-empty) or
/// `superseded_record_key` (`Some` and non-empty) holds. Both-set or
/// neither-set is a caller contract violation the type system cannot express;
/// this is a library invariant check on malformed caller input, not a
/// data-path unwrap on untrusted external bytes.
pub fn compute_rewrite_input_set_hash(
    inputs: &[CompactionInputIdentity],
    superseded_record_key: Option<&str>,
    applied_request_ids: &[String],
) -> [u8; 32] {
    let has_inputs = !inputs.is_empty();
    let superseded = superseded_record_key.filter(|k| !k.is_empty());
    assert!(
        has_inputs != superseded.is_some(),
        "compute_rewrite_input_set_hash: exactly one of `inputs` (non-empty) or \
         `superseded_record_key` (non-empty) must be set \
         (inputs_present={has_inputs}, superseded_present={})",
        superseded.is_some()
    );

    let mut hasher = blake3::Hasher::new();
    hasher.update(REWRITE_INPUT_SET_HASH_DOMAIN);
    if has_inputs {
        hasher.update(&[0x00]);
        hasher.update(&(inputs.len() as u64).to_le_bytes());
        for input in inputs {
            let wid = input.writer_id.as_bytes();
            hasher.update(&(wid.len() as u64).to_le_bytes());
            hasher.update(wid);
            hasher.update(&input.writer_epoch.to_le_bytes());
            hasher.update(&input.writer_seq.to_le_bytes());
        }
    } else if let Some(key) = superseded {
        hasher.update(&[0x01]);
        hasher.update(&(key.len() as u64).to_le_bytes());
        hasher.update(key.as_bytes());
    }
    hasher.update(&(applied_request_ids.len() as u64).to_le_bytes());
    for id in applied_request_ids {
        hasher.update(&(id.len() as u64).to_le_bytes());
        hasher.update(id.as_bytes());
    }
    *hasher.finalize().as_bytes()
}

/// Extract and lexicographically sort the applied request ids from a rewrite
/// record's drops, the canonical order [`compute_rewrite_input_set_hash`]
/// expects.
fn sorted_applied_request_ids(record: &RewriteRecord) -> Vec<String> {
    let mut ids: Vec<String> = record.drops.iter().map(|d| d.request_id.clone()).collect();
    ids.sort();
    ids
}

/// Structural invariants every [`RewriteRecord`] must satisfy. A rewrite
/// supersedes at least one input and applies at least one erasure request;
/// its output parts may be empty (a bucket whose every record matched is
/// rewritten to nothing). Each output part's `content_hash` must be 32 bytes
/// because the part key is reconstructed from it (ADR-0010 §7 discipline).
///
/// The version must be the one [`rewrite_format_version_for`] stamps for the
/// record's content: `count_index` is set exactly when the record is version
/// 2 (ADR-5255 decision 5), and a set one must pass
/// [`crate::record::validate_count_index_ref`]. `count_index` is outside the `input_set_hash`
/// preimage, so every other check is the same for both versions.
pub fn validate_rewrite(record: &RewriteRecord) -> Result<(), ErasureError> {
    if !(FORMAT_VERSION..=REWRITE_COUNT_INDEX_FORMAT_VERSION).contains(&record.format_version) {
        return Err(ErasureError::UnsupportedRewriteFormatVersion {
            min: FORMAT_VERSION,
            max: REWRITE_COUNT_INDEX_FORMAT_VERSION,
            actual: record.format_version,
        });
    }
    match (record.format_version, &record.count_index) {
        (REWRITE_COUNT_INDEX_FORMAT_VERSION, None) => {
            return Err(ErasureError::MissingCountIndex(record.format_version));
        }
        (FORMAT_VERSION, Some(_)) => {
            return Err(ErasureError::CountIndexOnVersionOne(record.format_version));
        }
        (_, Some(index)) => {
            crate::record::validate_count_index_ref(index)
                .map_err(ErasureError::InvalidCountIndex)?;
        }
        (_, None) => {}
    }
    check_tenant_hash(&record.tenant_hash)?;
    check_signal(record.signal)?;
    if record.input_set_hash.len() != 32 {
        return Err(ErasureError::InvalidInputSetHashLen(
            record.input_set_hash.len(),
        ));
    }
    // Exactly one of `inputs` (raw L0/L1 identities) or `superseded_record_key`
    // (a whole live compaction/rewrite record superseded as a unit) names what
    // this rewrite replaces (ADR-0064 decision 3, amended). Both-set or
    // neither-set is malformed.
    let has_inputs = !record.inputs.is_empty();
    let superseded =
        (!record.superseded_record_key.is_empty()).then_some(record.superseded_record_key.as_str());
    match (has_inputs, superseded.is_some()) {
        (true, true) => return Err(ErasureError::BothInputsAndSuperseded),
        (false, false) => return Err(ErasureError::NeitherInputsNorSuperseded),
        _ => {}
    }
    if has_inputs {
        // Inputs must arrive sorted canonically by (writer_id, writer_epoch,
        // writer_seq), matching CompactionRecord.inputs's own discipline and
        // `compute_rewrite_input_set_hash`'s no-sort contract (the hash is
        // only well-defined, and only idempotent under CreateIfAbsent for a
        // retried batch, if callers never disagree about ordering).
        fn sort_key(i: &CompactionInputIdentity) -> (&str, u64, u64) {
            (i.writer_id.as_str(), i.writer_epoch, i.writer_seq)
        }
        for (index, pair) in record.inputs.windows(2).enumerate() {
            if sort_key(&pair[0]) > sort_key(&pair[1]) {
                return Err(ErasureError::InputsNotSorted { index: index + 1 });
            }
        }
    }
    // A `superseded_record_key` is a stored key string: never trust it at
    // face value (ADR-0010 §7 discipline, applied here the same way every
    // other stored key in this crate is verified). It must parse as either a
    // live compaction record's key or a prior rewrite record's key, and it
    // must name the exact same bucket this record itself is in -- a
    // wrong-bucket value here would let a rewrite silently supersede the
    // wrong tenant/signal/shard/hour's records, either resurrecting records
    // that should have stayed erased or excluding records that were never
    // actually rewritten.
    if let Some(key) = superseded {
        let invalid = || ErasureError::InvalidSupersededRecordKey(key.to_string());
        // The parsers accept either hex case; only the builder's own rendering
        // string-equals the key the resolver's supersession sets compare
        // against, so the key must be that rendering.
        let (key_tenant, key_signal, key_shard, key_hour, canonical) =
            match parse_compaction_record_key(key) {
                Ok(p) => {
                    let canonical = compaction_record_key(
                        &p.tenant_hash,
                        p.signal,
                        p.shard,
                        p.ingest_hour_bucket,
                        &p.input_set_hash16.to_ascii_lowercase(),
                    )
                    .map_err(|_| invalid())?;
                    (
                        p.tenant_hash.0,
                        p.signal,
                        p.shard,
                        p.ingest_hour_bucket,
                        canonical,
                    )
                }
                Err(_) => {
                    let p = parse_rewrite_record_key(key).map_err(|_| invalid())?;
                    let canonical = rewrite_record_key(
                        &p.tenant_hash,
                        p.signal,
                        p.shard,
                        p.ingest_hour_bucket,
                        &p.input_set_hash16.to_ascii_lowercase(),
                    )
                    .map_err(|_| invalid())?;
                    (
                        p.tenant_hash.0,
                        p.signal,
                        p.shard,
                        p.ingest_hour_bucket,
                        canonical,
                    )
                }
            };
        if canonical != key {
            return Err(ErasureError::NonCanonicalSupersededRecordKey(
                key.to_string(),
            ));
        }
        let record_signal = signal::from_proto(record.signal)
            .map_err(|_| ErasureError::UnknownSignal(record.signal))?;
        if key_tenant.as_slice() != record.tenant_hash.as_slice()
            || key_signal != record_signal
            || key_shard != record.shard
            || key_hour != record.ingest_hour_bucket
        {
            return Err(ErasureError::SupersededRecordKeyBucketMismatch {
                key_tenant_hex: hex::encode(key_tenant),
                key_signal: signal::to_proto(key_signal) as i32,
                key_shard,
                key_hour,
                record_tenant_hex: hex::encode(&record.tenant_hash),
                record_signal: record.signal,
                record_shard: record.shard,
                record_hour: record.ingest_hour_bucket,
            });
        }
    }
    if record.drops.is_empty() {
        return Err(ErasureError::EmptyDrops);
    }
    {
        let mut seen = std::collections::HashSet::new();
        for drop in &record.drops {
            check_request_id(&drop.request_id)?;
            if !seen.insert(drop.request_id.as_str()) {
                return Err(ErasureError::DuplicateAppliedRequestId(
                    drop.request_id.clone(),
                ));
            }
        }
    }
    for part in &record.parts {
        if part.content_hash.len() != 32 {
            return Err(ErasureError::InvalidPartContentHashLen(
                part.content_hash.len(),
            ));
        }
    }
    // Verify the stored input_set_hash actually is the canonical hash of this
    // record's own inputs/superseded key and its sorted applied request ids,
    // not merely a well-formed 32-byte value (ADR-0064 decision 3, amended).
    // This is what makes an identical-batch retry idempotent under
    // CreateIfAbsent and what prevents two logically different rewrites from
    // colliding on one key.
    let expected = compute_rewrite_input_set_hash(
        &record.inputs,
        superseded,
        &sorted_applied_request_ids(record),
    );
    if record.input_set_hash.as_slice() != expected.as_slice() {
        return Err(ErasureError::InputSetHashMismatch);
    }
    Ok(())
}

/// The `format_version` a rewrite record's content requires (ADR-5255
/// decision 5): [`REWRITE_COUNT_INDEX_FORMAT_VERSION`] when `count_index` is
/// set, else [`FORMAT_VERSION`]. The one rule every writer stamps by and
/// [`validate_rewrite`] checks.
pub fn rewrite_format_version_for(record: &RewriteRecord) -> u32 {
    if record.count_index.is_some() {
        REWRITE_COUNT_INDEX_FORMAT_VERSION
    } else {
        FORMAT_VERSION
    }
}

/// Set `record.format_version` to [`rewrite_format_version_for`] its content.
pub fn stamp_rewrite_format_version(record: &mut RewriteRecord) {
    record.format_version = rewrite_format_version_for(record);
}

/// Serialize a [`RewriteRecord`]. Infallible.
pub fn encode_rewrite(record: &RewriteRecord) -> bytes::Bytes {
    record.encode_to_vec().into()
}

/// Deserialize and validate a [`RewriteRecord`].
pub fn decode_rewrite(bytes: &[u8]) -> Result<RewriteRecord, ErasureError> {
    let record = RewriteRecord::decode(bytes)?;
    validate_rewrite(&record)?;
    Ok(record)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use ravel_proto::commit::v1::{
        CompactionInputIdentity, CompactionPart, CountIndexRef, ErasureBucketDrop,
        ErasurePredicateMatcher, RewriteDrop,
    };

    const VALID_SIGNALS: [i32; 6] = [1, 2, 3, 4, 5, 6]; // METRICS..AUDIT

    fn uuid_string() -> impl Strategy<Value = String> {
        any::<u128>().prop_map(|n| Uuid::from_u128(n).to_string())
    }

    fn matcher_strategy() -> impl Strategy<Value = ErasurePredicateMatcher> {
        ("[a-zA-Z0-9_.-]{1,12}", "[a-zA-Z0-9_.:-]{0,16}")
            .prop_map(|(key, value)| ErasurePredicateMatcher { key, value })
    }

    prop_compose! {
        fn request_strategy()(
            tenant_hash in prop::collection::vec(any::<u8>(), 16),
            signal in prop::sample::select(VALID_SIGNALS.to_vec()),
            request_id in uuid_string(),
            created_unix_ns in any::<i64>(),
            predicate in prop::collection::vec(matcher_strategy(), 1..6),
            has_window in any::<bool>(),
            window_start in 1i64..1_000_000,
            window_len in 0i64..1_000_000,
            reason in "[a-zA-Z0-9 ._-]{0,24}",
        ) -> ErasureRequest {
            let (window_start_ns, window_end_ns) = if has_window {
                (window_start, window_start + window_len)
            } else {
                (0, 0)
            };
            ErasureRequest {
                format_version: 1,
                tenant_hash,
                signal,
                request_id,
                created_unix_ns,
                predicate,
                window_start_ns,
                window_end_ns,
                reason,
            }
        }
    }

    fn bucket_drop_strategy() -> impl Strategy<Value = ErasureBucketDrop> {
        (
            prop::sample::select(VALID_SIGNALS.to_vec()),
            any::<u32>(),
            any::<u32>(),
            any::<u64>(),
        )
            .prop_map(|(signal, shard, ingest_hour_bucket, dropped_count)| {
                ErasureBucketDrop {
                    signal,
                    shard,
                    ingest_hour_bucket,
                    dropped_count,
                }
            })
    }

    prop_compose! {
        fn completion_strategy()(
            tenant_hash in prop::collection::vec(any::<u8>(), 16),
            signal in prop::sample::select(VALID_SIGNALS.to_vec()),
            request_id in uuid_string(),
            predicate_hash in prop::collection::vec(any::<u8>(), 32),
            bucket_drops in prop::collection::vec(bucket_drop_strategy(), 0..5),
            has_ts in any::<bool>(),
            requested in 1i64..1_000_000,
            elapsed in 0i64..1_000_000,
            deferral_cause in prop::sample::select(vec![0i32, 1]),
        ) -> ErasureCompletion {
            let (requested_unix_ns, completed_unix_ns) = if has_ts {
                (requested, requested + elapsed)
            } else {
                (0, 0)
            };
            // Every bucket drop belongs to this completion's request, so its
            // signal must equal the top-level signal (validate_completion now
            // enforces this); align the generated drops accordingly.
            let bucket_drops = bucket_drops
                .into_iter()
                .map(|mut d| {
                    d.signal = signal;
                    d
                })
                .collect();
            ErasureCompletion {
                format_version: 1,
                tenant_hash,
                signal,
                request_id,
                predicate_hash,
                bucket_drops,
                requested_unix_ns,
                completed_unix_ns,
                deferral_cause,
            }
        }
    }

    fn input_strategy() -> impl Strategy<Value = CompactionInputIdentity> {
        (uuid_string(), any::<u64>(), any::<u64>()).prop_map(
            |(writer_id, writer_epoch, writer_seq)| CompactionInputIdentity {
                writer_id,
                writer_epoch,
                writer_seq,
            },
        )
    }

    fn part_strategy() -> impl Strategy<Value = CompactionPart> {
        (
            any::<u32>(),
            prop::collection::vec(any::<u8>(), 32),
            any::<u64>(),
            any::<u64>(),
        )
            .prop_map(|(part_index, content_hash, object_size, sample_count)| {
                CompactionPart {
                    part_index,
                    first_series_id: vec![0; 16],
                    last_series_id: vec![0xff; 16],
                    content_hash,
                    object_size,
                    sample_count,
                    series_count: 1,
                    run_count: 1,
                    min_event_ts_ns: 0,
                    max_event_ts_ns: 0,
                    segment_format_version: 3,
                    declared_column_stats: Vec::new(),
                }
            })
    }

    fn drop_strategy() -> impl Strategy<Value = RewriteDrop> {
        (uuid_string(), any::<u64>()).prop_map(|(request_id, dropped_count)| RewriteDrop {
            request_id,
            dropped_count,
        })
    }

    prop_compose! {
        fn rewrite_strategy()(
            tenant_hash in prop::collection::vec(any::<u8>(), 16),
            signal in prop::sample::select(VALID_SIGNALS.to_vec()),
            shard in any::<u32>(),
            ingest_hour_bucket in any::<u32>(),
            inputs in prop::collection::vec(input_strategy(), 1..5),
            parts in prop::collection::vec(part_strategy(), 0..4),
            drops in prop::collection::vec(drop_strategy(), 1..4),
            created_unix_ns in any::<i64>(),
        ) -> RewriteRecord {
            // A valid rewrite carries the canonical hash of its own inputs and
            // sorted applied request ids, so it survives validate_rewrite's
            // recomputation check on decode. `inputs` must also be in
            // validate_rewrite's required sorted order, same as
            // CompactionRecord.inputs.
            let mut inputs = inputs;
            inputs.sort_by(|a, b| {
                (a.writer_id.as_str(), a.writer_epoch, a.writer_seq)
                    .cmp(&(b.writer_id.as_str(), b.writer_epoch, b.writer_seq))
            });
            let mut request_ids: Vec<String> =
                drops.iter().map(|d| d.request_id.clone()).collect();
            request_ids.sort();
            let input_set_hash =
                compute_rewrite_input_set_hash(&inputs, None, &request_ids).to_vec();
            RewriteRecord {
                format_version: 1,
                tenant_hash,
                signal,
                shard,
                ingest_hour_bucket,
                inputs,
                input_set_hash,
                parts,
                drops,
                created_unix_ns,
                superseded_record_key: String::new(),
                count_index: None,
            }
        }
    }

    proptest! {
        #[test]
        fn request_round_trips(record in request_strategy()) {
            let bytes = encode_request(&record);
            let decoded = decode_request(&bytes).expect("decode");
            prop_assert_eq!(decoded, record);
        }

        #[test]
        fn completion_round_trips(record in completion_strategy()) {
            let bytes = encode_completion(&record);
            let decoded = decode_completion(&bytes).expect("decode");
            prop_assert_eq!(decoded, record);
        }

        #[test]
        fn rewrite_round_trips(record in rewrite_strategy()) {
            let bytes = encode_rewrite(&record);
            let decoded = decode_rewrite(&bytes).expect("decode");
            prop_assert_eq!(decoded, record);
        }

        // Truncated bytes must produce a typed error, never a panic or wrong
        // data (repo corrupt-input rule).
        #[test]
        fn truncated_request_bytes_never_panic(record in request_strategy(), cut in 0usize..64) {
            let bytes = encode_request(&record);
            let n = cut.min(bytes.len());
            let _ = decode_request(&bytes[..n]); // must not panic
        }

        #[test]
        fn arbitrary_bytes_never_panic(raw in prop::collection::vec(any::<u8>(), 0..128)) {
            let _ = decode_request(&raw);
            let _ = decode_completion(&raw);
            let _ = decode_rewrite(&raw);
        }
    }

    fn valid_request() -> ErasureRequest {
        ErasureRequest {
            format_version: 1,
            tenant_hash: vec![0x11; 16],
            signal: 1,
            request_id: Uuid::from_u128(1).to_string(),
            created_unix_ns: 0,
            predicate: vec![ErasurePredicateMatcher {
                key: "user_id".to_string(),
                value: "u123".to_string(),
            }],
            window_start_ns: 0,
            window_end_ns: 0,
            reason: String::new(),
        }
    }

    fn valid_completion() -> ErasureCompletion {
        ErasureCompletion {
            format_version: 1,
            tenant_hash: vec![0x11; 16],
            signal: 1,
            request_id: Uuid::from_u128(1).to_string(),
            predicate_hash: vec![0x22; 32],
            bucket_drops: vec![],
            requested_unix_ns: 0,
            completed_unix_ns: 0,
            deferral_cause: 0,
        }
    }

    fn valid_rewrite() -> RewriteRecord {
        let inputs = vec![CompactionInputIdentity {
            writer_id: Uuid::from_u128(9).to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        }];
        let drops = vec![RewriteDrop {
            request_id: Uuid::from_u128(1).to_string(),
            dropped_count: 5,
        }];
        let mut request_ids: Vec<String> = drops.iter().map(|d| d.request_id.clone()).collect();
        request_ids.sort();
        let input_set_hash = compute_rewrite_input_set_hash(&inputs, None, &request_ids).to_vec();
        RewriteRecord {
            format_version: 1,
            tenant_hash: vec![0x11; 16],
            signal: 1,
            shard: 0,
            ingest_hour_bucket: 0,
            inputs,
            input_set_hash,
            parts: vec![],
            drops,
            created_unix_ns: 0,
            superseded_record_key: String::new(),
            count_index: None,
        }
    }

    /// A valid rewrite that supersedes a whole live record key instead of a
    /// raw input set (the amended second case): `inputs` empty,
    /// `superseded_record_key` set, hash recomputed from that key. The key
    /// must be a real, correctly-shaped `CompactionRecord`/`RewriteRecord`
    /// key naming exactly this record's own bucket (validate_rewrite now
    /// parses and checks it, not just checks it's non-empty).
    fn valid_superseding_rewrite() -> RewriteRecord {
        let tenant = ravel_types::TenantHash([0x11; 16]);
        let superseded = crate::keys::compaction_record_key(
            &tenant,
            ravel_types::Signal::Metrics,
            1,
            0,
            "0011223344556677",
        )
        .expect("build a well-formed compaction record key for the fixture");
        let drops = vec![RewriteDrop {
            request_id: Uuid::from_u128(1).to_string(),
            dropped_count: 5,
        }];
        let mut request_ids: Vec<String> = drops.iter().map(|d| d.request_id.clone()).collect();
        request_ids.sort();
        let input_set_hash =
            compute_rewrite_input_set_hash(&[], Some(&superseded), &request_ids).to_vec();
        RewriteRecord {
            format_version: 1,
            tenant_hash: vec![0x11; 16],
            signal: 1,
            shard: 1,
            ingest_hour_bucket: 0,
            inputs: vec![],
            input_set_hash,
            parts: vec![],
            drops,
            created_unix_ns: 0,
            superseded_record_key: superseded,
            count_index: None,
        }
    }

    #[test]
    fn request_rejects_wrong_format_version() {
        let mut r = valid_request();
        r.format_version = 2;
        assert_eq!(
            validate_request(&r),
            Err(ErasureError::UnsupportedFormatVersion {
                expected: 1,
                actual: 2
            })
        );
    }

    #[test]
    fn request_rejects_bad_tenant_hash_len() {
        let mut r = valid_request();
        r.tenant_hash = vec![0; 15];
        assert_eq!(
            validate_request(&r),
            Err(ErasureError::InvalidTenantHashLen(15))
        );
    }

    #[test]
    fn request_rejects_empty_predicate() {
        let mut r = valid_request();
        r.predicate.clear();
        assert_eq!(validate_request(&r), Err(ErasureError::EmptyPredicate));
    }

    #[test]
    fn request_rejects_empty_matcher_key() {
        let mut r = valid_request();
        r.predicate[0].key = String::new();
        assert_eq!(
            validate_request(&r),
            Err(ErasureError::EmptyPredicateMatcherKey)
        );
    }

    #[test]
    fn request_rejects_out_of_order_window() {
        let mut r = valid_request();
        r.window_start_ns = 100;
        r.window_end_ns = 50;
        assert_eq!(
            validate_request(&r),
            Err(ErasureError::WindowOutOfOrder {
                start: 100,
                end: 50
            })
        );
    }

    #[test]
    fn request_rejects_unspecified_signal() {
        let mut r = valid_request();
        r.signal = 0; // SIGNAL_UNSPECIFIED
        assert_eq!(validate_request(&r), Err(ErasureError::UnknownSignal(0)));
    }

    #[test]
    fn request_rejects_non_uuid_request_id() {
        let mut r = valid_request();
        r.request_id = "not-a-uuid".to_string();
        assert!(matches!(
            validate_request(&r),
            Err(ErasureError::InvalidRequestId(_))
        ));
    }

    #[test]
    fn completion_rejects_bad_predicate_hash_len() {
        let mut c = valid_completion();
        c.predicate_hash = vec![0; 31];
        assert_eq!(
            validate_completion(&c),
            Err(ErasureError::InvalidPredicateHashLen(31))
        );
    }

    #[test]
    fn completion_rejects_out_of_order_timestamps() {
        let mut c = valid_completion();
        c.requested_unix_ns = 100;
        c.completed_unix_ns = 50;
        assert_eq!(
            validate_completion(&c),
            Err(ErasureError::TimestampsOutOfOrder {
                requested: 100,
                completed: 50
            })
        );
    }

    #[test]
    fn completion_rejects_unknown_deferral_cause() {
        let mut c = valid_completion();
        c.deferral_cause = 99;
        assert_eq!(
            validate_completion(&c),
            Err(ErasureError::UnknownDeferralCause(99))
        );
    }

    #[test]
    fn rewrite_rejects_neither_inputs_nor_superseded() {
        // inputs empty and superseded_record_key empty: the amended one-of
        // invariant is violated in the neither direction.
        let mut rw = valid_rewrite();
        rw.inputs.clear();
        assert!(rw.superseded_record_key.is_empty());
        assert_eq!(
            validate_rewrite(&rw),
            Err(ErasureError::NeitherInputsNorSuperseded)
        );
    }

    #[test]
    fn rewrite_rejects_both_inputs_and_superseded() {
        // inputs non-empty AND superseded_record_key non-empty: violated in
        // the both direction.
        let mut rw = valid_rewrite();
        rw.superseded_record_key = "t/aa/m/c/0001/20260726T14/l1.0011223344556677.cmt".to_string();
        assert!(!rw.inputs.is_empty());
        assert_eq!(
            validate_rewrite(&rw),
            Err(ErasureError::BothInputsAndSuperseded)
        );
    }

    #[test]
    fn rewrite_accepts_superseded_record_key() {
        let rw = valid_superseding_rewrite();
        assert!(rw.inputs.is_empty());
        assert!(!rw.superseded_record_key.is_empty());
        assert_eq!(validate_rewrite(&rw), Ok(()));
        // And it round-trips through encode/decode under the new validation.
        let bytes = encode_rewrite(&rw);
        assert_eq!(decode_rewrite(&bytes).expect("decode"), rw);
    }

    #[test]
    fn rewrite_rejects_input_set_hash_mismatch() {
        // A well-formed 32-byte hash that is not the canonical hash of this
        // record's own inputs/drops is rejected (regression: validation used
        // to accept any 32-byte value).
        let mut rw = valid_rewrite();
        rw.input_set_hash = vec![0x33; 32];
        assert_eq!(
            validate_rewrite(&rw),
            Err(ErasureError::InputSetHashMismatch)
        );
    }

    #[test]
    fn rewrite_rejects_empty_drops() {
        let mut rw = valid_rewrite();
        rw.drops.clear();
        assert_eq!(validate_rewrite(&rw), Err(ErasureError::EmptyDrops));
    }

    #[test]
    fn compute_rewrite_input_set_hash_is_deterministic() {
        // Same inputs, same (already sorted) request ids: identical hash. This
        // is what makes an identical-batch retry idempotent under
        // CreateIfAbsent.
        let inputs = vec![CompactionInputIdentity {
            writer_id: Uuid::from_u128(9).to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        }];
        let ids = vec!["req-a".to_string(), "req-b".to_string()];
        let h1 = compute_rewrite_input_set_hash(&inputs, None, &ids);
        let h2 = compute_rewrite_input_set_hash(&inputs, None, &ids);
        assert_eq!(h1, h2);
    }

    #[test]
    fn compute_rewrite_input_set_hash_differs_on_request_ids() {
        // The collision this guards against: two batches over the same
        // inputs that applied a different set of requests must diverge.
        let inputs = vec![CompactionInputIdentity {
            writer_id: Uuid::from_u128(9).to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        }];
        let one = vec!["req-a".to_string()];
        let two = vec!["req-a".to_string(), "req-b".to_string()];
        assert_ne!(
            compute_rewrite_input_set_hash(&inputs, None, &one),
            compute_rewrite_input_set_hash(&inputs, None, &two)
        );
    }

    #[test]
    fn compute_rewrite_input_set_hash_no_cross_case_collision() {
        // The same logical value fed through the `inputs` case versus the
        // `superseded_record_key` case must not collide: the length-prefix
        // framing separates the two cases by construction, not by luck.
        let writer = Uuid::from_u128(9).to_string();
        let inputs = vec![CompactionInputIdentity {
            writer_id: writer.clone(),
            writer_epoch: 0,
            writer_seq: 0,
        }];
        let ids = vec!["req-a".to_string()];
        let via_inputs = compute_rewrite_input_set_hash(&inputs, None, &ids);
        let via_superseded = compute_rewrite_input_set_hash(&[], Some(&writer), &ids);
        assert_ne!(via_inputs, via_superseded);
    }

    /// End-to-end guard against the input-set-hash collision:
    /// two full `RewriteRecord`s over the same inputs but different applied
    /// request sets must produce two different `rw.<hash16>.cmt` object
    /// keys via `keys::rewrite_record_key_for`, not just two different
    /// `compute_rewrite_input_set_hash` outputs in isolation. This is what
    /// actually proves `CreateIfAbsent` can never collide the two batches --
    /// the hash-level test above is necessary but not sufficient on its own.
    #[test]
    fn two_batches_over_same_bucket_produce_different_object_keys() {
        let inputs = vec![CompactionInputIdentity {
            writer_id: Uuid::from_u128(9).to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        }];
        let build = |request_ids: &[String]| -> RewriteRecord {
            let input_set_hash =
                compute_rewrite_input_set_hash(&inputs, None, request_ids).to_vec();
            RewriteRecord {
                format_version: 1,
                tenant_hash: vec![0x11; 16],
                signal: 1,
                shard: 0,
                ingest_hour_bucket: 0,
                inputs: inputs.clone(),
                input_set_hash,
                parts: vec![],
                drops: request_ids
                    .iter()
                    .map(|id| RewriteDrop {
                        request_id: id.clone(),
                        dropped_count: 1,
                    })
                    .collect(),
                created_unix_ns: 0,
                superseded_record_key: String::new(),
                count_index: None,
            }
        };
        let first = build(&[Uuid::from_u128(1).to_string()]);
        let second = build(&[
            Uuid::from_u128(1).to_string(),
            Uuid::from_u128(2).to_string(),
        ]);
        assert_eq!(validate_rewrite(&first), Ok(()));
        assert_eq!(validate_rewrite(&second), Ok(()));
        let key_one = crate::keys::rewrite_record_key_for(&first).expect("reconstruct first key");
        let key_two = crate::keys::rewrite_record_key_for(&second).expect("reconstruct second key");
        assert_ne!(
            key_one, key_two,
            "a second erasure batch over the same bucket must not collide with the first \
             batch's rw.<hash16>.cmt key under CreateIfAbsent"
        );
        // A retry of the exact same first batch still lands on the same key
        // (idempotent under CreateIfAbsent), the other half of the fix.
        let first_retry = build(&[Uuid::from_u128(1).to_string()]);
        let key_one_retry =
            crate::keys::rewrite_record_key_for(&first_retry).expect("reconstruct retry key");
        assert_eq!(key_one, key_one_retry);
    }

    #[test]
    fn rewrite_rejects_unsorted_inputs() {
        let mut rw = valid_rewrite();
        rw.inputs = vec![
            CompactionInputIdentity {
                writer_id: Uuid::from_u128(9).to_string(),
                writer_epoch: 1,
                writer_seq: 1,
            },
            CompactionInputIdentity {
                writer_id: Uuid::from_u128(1).to_string(),
                writer_epoch: 0,
                writer_seq: 0,
            },
        ];
        // input_set_hash is intentionally left stale (from valid_rewrite's
        // single input): sortedness is checked before the hash recompute, so
        // this must fail with InputsNotSorted, not InputSetHashMismatch.
        assert_eq!(
            validate_rewrite(&rw),
            Err(ErasureError::InputsNotSorted { index: 1 })
        );
    }

    #[test]
    fn rewrite_rejects_duplicate_applied_request_id() {
        let mut rw = valid_rewrite();
        let id = rw.drops[0].request_id.clone();
        rw.drops.push(RewriteDrop {
            request_id: id.clone(),
            dropped_count: 1,
        });
        assert_eq!(
            validate_rewrite(&rw),
            Err(ErasureError::DuplicateAppliedRequestId(id))
        );
    }

    #[test]
    fn rewrite_rejects_malformed_superseded_record_key() {
        let mut rw = valid_superseding_rewrite();
        rw.superseded_record_key = "not-a-real-key".to_string();
        assert_eq!(
            validate_rewrite(&rw),
            Err(ErasureError::InvalidSupersededRecordKey(
                "not-a-real-key".to_string()
            ))
        );
    }

    /// A `superseded_record_key` that parses, names this record's own bucket
    /// and is bound into a matching hash, but is not the builder's rendering of
    /// the key it parses to: uppercase hex in the hash16 or the tenant field,
    /// for both a compaction and a rewrite predecessor. The resolver compares
    /// keys as strings, so such a key would name no listed record.
    #[test]
    fn rewrite_rejects_non_canonical_superseded_record_key() {
        let tenant = ravel_types::TenantHash([0xab; 16]);
        let tenant_hex = tenant.to_hex();
        let compaction = crate::keys::compaction_record_key(
            &tenant,
            ravel_types::Signal::Metrics,
            1,
            0,
            "aabbccddeeff0011",
        )
        .expect("build a well-formed compaction record key for the fixture");
        let rewrite = crate::keys::rewrite_record_key(
            &tenant,
            ravel_types::Signal::Metrics,
            1,
            0,
            "aabbccddeeff0011",
        )
        .expect("build a well-formed rewrite record key for the fixture");
        let variants = [
            compaction.replace("aabbccddeeff0011", "AABBCCDDEEFF0011"),
            compaction.replace(&tenant_hex, &tenant_hex.to_uppercase()),
            rewrite.replace("aabbccddeeff0011", "AABBCCDDEEFF0011"),
            rewrite.replace(&tenant_hex, &tenant_hex.to_uppercase()),
        ];
        let build = |key: &str| {
            let mut rw = valid_superseding_rewrite();
            rw.tenant_hash = tenant.0.to_vec();
            let mut request_ids: Vec<String> =
                rw.drops.iter().map(|d| d.request_id.clone()).collect();
            request_ids.sort();
            rw.input_set_hash =
                compute_rewrite_input_set_hash(&[], Some(key), &request_ids).to_vec();
            rw.superseded_record_key = key.to_string();
            rw
        };
        // The canonical keys pass, so each refusal below is the rendering
        // check, not the parser, the bucket match or the hash.
        assert_eq!(validate_rewrite(&build(&compaction)), Ok(()));
        assert_eq!(validate_rewrite(&build(&rewrite)), Ok(()));
        for key in variants {
            assert!(key != compaction && key != rewrite, "{key} differs");
            assert!(
                parse_compaction_record_key(&key).is_ok() || parse_rewrite_record_key(&key).is_ok(),
                "fixture key {key} must parse"
            );
            assert_eq!(
                validate_rewrite(&build(&key)),
                Err(ErasureError::NonCanonicalSupersededRecordKey(key))
            );
        }
    }

    #[test]
    fn rewrite_rejects_superseded_record_key_naming_a_different_bucket() {
        // A real, well-formed key -- but for a different tenant than this
        // record's own. Must be rejected, not silently trusted (ADR-0010 §7).
        let mut rw = valid_superseding_rewrite();
        let other_tenant = ravel_types::TenantHash([0x22; 16]);
        rw.superseded_record_key = crate::keys::compaction_record_key(
            &other_tenant,
            ravel_types::Signal::Metrics,
            1,
            0,
            "0011223344556677",
        )
        .expect("build a well-formed compaction record key for a different tenant");
        match validate_rewrite(&rw) {
            Err(ErasureError::SupersededRecordKeyBucketMismatch { .. }) => {}
            other => panic!("expected SupersededRecordKeyBucketMismatch, got {other:?}"),
        }
    }

    #[test]
    fn rewrite_accepts_superseded_record_key_naming_a_prior_rewrite_record() {
        // The recursive case: a rewrite superseding a prior RewriteRecord
        // (not a CompactionRecord) is also a valid, parseable predecessor.
        let tenant = ravel_types::TenantHash([0x11; 16]);
        let superseded = crate::keys::rewrite_record_key(
            &tenant,
            ravel_types::Signal::Metrics,
            1,
            0,
            "aabbccddeeff0011",
        )
        .expect("build a well-formed rewrite record key for the fixture");
        let drops = vec![RewriteDrop {
            request_id: Uuid::from_u128(1).to_string(),
            dropped_count: 5,
        }];
        let request_ids: Vec<String> = drops.iter().map(|d| d.request_id.clone()).collect();
        let input_set_hash =
            compute_rewrite_input_set_hash(&[], Some(&superseded), &request_ids).to_vec();
        let rw = RewriteRecord {
            format_version: 1,
            tenant_hash: vec![0x11; 16],
            signal: 1,
            shard: 1,
            ingest_hour_bucket: 0,
            inputs: vec![],
            input_set_hash,
            parts: vec![],
            drops,
            created_unix_ns: 0,
            superseded_record_key: superseded,
            count_index: None,
        };
        assert_eq!(validate_rewrite(&rw), Ok(()));
    }

    #[test]
    #[should_panic(expected = "exactly one")]
    fn compute_rewrite_input_set_hash_panics_on_neither() {
        let _ = compute_rewrite_input_set_hash(&[], None, &["req-a".to_string()]);
    }

    #[test]
    #[should_panic(expected = "exactly one")]
    fn compute_rewrite_input_set_hash_panics_on_both() {
        let inputs = vec![CompactionInputIdentity {
            writer_id: Uuid::from_u128(9).to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        }];
        let _ = compute_rewrite_input_set_hash(&inputs, Some("some-key"), &["req-a".to_string()]);
    }

    #[test]
    fn compute_compaction_input_set_hash_is_deterministic() {
        let inputs = vec![CompactionInputIdentity {
            writer_id: Uuid::from_u128(9).to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        }];
        let h1 = compute_compaction_input_set_hash(&inputs);
        let h2 = compute_compaction_input_set_hash(&inputs);
        assert_eq!(h1, h2);
    }

    #[test]
    fn compute_compaction_input_set_hash_matches_pinned_value() {
        // Pins the exact bytes this move must reproduce (issue #830): this
        // hash is a persisted value existing compaction records already
        // carry, so the move from ravel-maintain must not change a single
        // bit of it. The literal below was computed once, by this exact
        // function, over this exact fixture, before the move landed;
        // comparing two live calls against each other would prove nothing.
        let inputs = vec![
            CompactionInputIdentity {
                writer_id: Uuid::from_u128(1).to_string(),
                writer_epoch: 1,
                writer_seq: 1,
            },
            CompactionInputIdentity {
                writer_id: Uuid::from_u128(2).to_string(),
                writer_epoch: 2,
                writer_seq: 5,
            },
        ];
        let expected: [u8; 32] =
            hex::decode("6b5a67d1ce5414d90dce8238974565661c29f659bc977dff0de3e8ad61ef0927")
                .expect("valid hex")
                .try_into()
                .expect("32 bytes");
        assert_eq!(compute_compaction_input_set_hash(&inputs), expected);
    }

    fn two_inputs() -> Vec<CompactionInputIdentity> {
        vec![
            CompactionInputIdentity {
                writer_id: Uuid::from_u128(1).to_string(),
                writer_epoch: 1,
                writer_seq: 1,
            },
            CompactionInputIdentity {
                writer_id: Uuid::from_u128(2).to_string(),
                writer_epoch: 2,
                writer_seq: 5,
            },
        ]
    }

    const PREDECESSOR_KEY: &str =
        "t/00000000000000000000000000000000/m/c/0001/20260928T10/l1.0123456789abcdef.cmt";

    /// The preimage spelled out byte by byte, independently of the function,
    /// so a change to the framing fails here rather than silently rekeying
    /// every version 2 record.
    #[test]
    fn superseding_compaction_hash_matches_its_documented_preimage() {
        let inputs = two_inputs();
        let mut preimage = Vec::new();
        preimage.extend_from_slice(b"ravel-compaction-input-set-v2-superseding\0");
        preimage.extend_from_slice(&2u64.to_le_bytes());
        for input in &inputs {
            preimage.extend_from_slice(&36u64.to_le_bytes());
            preimage.extend_from_slice(input.writer_id.as_bytes());
            preimage.extend_from_slice(&input.writer_epoch.to_le_bytes());
            preimage.extend_from_slice(&input.writer_seq.to_le_bytes());
        }
        preimage.extend_from_slice(&(PREDECESSOR_KEY.len() as u64).to_le_bytes());
        preimage.extend_from_slice(PREDECESSOR_KEY.as_bytes());
        let hash = compute_superseding_compaction_input_set_hash(&inputs, PREDECESSOR_KEY);
        assert_eq!(hash, *blake3::hash(&preimage).as_bytes());
        assert_eq!(
            hex::encode(hash),
            "3247ea62e0bb822b7e5bf3cf6a38b316b46b7b3b0fc889d597546fe691a5e315"
        );
    }

    #[test]
    fn superseding_compaction_hash_differs_from_the_version_one_and_rewrite_hashes() {
        let inputs = two_inputs();
        let v2 = compute_superseding_compaction_input_set_hash(&inputs, PREDECESSOR_KEY);
        assert_ne!(v2, compute_compaction_input_set_hash(&inputs));
        assert_ne!(v2, compute_rewrite_input_set_hash(&inputs, None, &[]));
        assert_ne!(
            v2,
            compute_rewrite_input_set_hash(&[], Some(PREDECESSOR_KEY), &[])
        );
        // An empty key still hashes under its own domain, never to version 1.
        assert_ne!(
            compute_superseding_compaction_input_set_hash(&inputs, ""),
            compute_compaction_input_set_hash(&inputs)
        );
        let other_key = PREDECESSOR_KEY.replace("0123456789abcdef", "fedcba9876543210");
        assert_ne!(
            v2,
            compute_superseding_compaction_input_set_hash(&inputs, &other_key)
        );
    }

    #[test]
    fn superseding_compaction_hash_domain_is_distinct() {
        assert_ne!(
            SUPERSEDING_COMPACTION_INPUT_SET_HASH_DOMAIN,
            COMPACTION_INPUT_SET_HASH_DOMAIN
        );
        assert_ne!(
            SUPERSEDING_COMPACTION_INPUT_SET_HASH_DOMAIN,
            REWRITE_INPUT_SET_HASH_DOMAIN
        );
    }

    #[test]
    fn completion_rejects_bucket_drop_signal_mismatch() {
        let mut c = valid_completion();
        c.signal = 1; // METRICS
        c.bucket_drops = vec![ErasureBucketDrop {
            signal: 2, // LOGS: differs from the completion's top-level signal
            shard: 0,
            ingest_hour_bucket: 0,
            dropped_count: 3,
        }];
        assert_eq!(
            validate_completion(&c),
            Err(ErasureError::BucketDropSignalMismatch {
                completion: 1,
                bucket_drop: 2,
            })
        );
    }

    #[test]
    fn rewrite_rejects_bad_input_set_hash_len() {
        let mut rw = valid_rewrite();
        rw.input_set_hash = vec![0; 16];
        assert_eq!(
            validate_rewrite(&rw),
            Err(ErasureError::InvalidInputSetHashLen(16))
        );
    }

    #[test]
    fn rewrite_allows_empty_parts() {
        // A bucket whose every record matched is rewritten to nothing.
        let rw = valid_rewrite();
        assert!(rw.parts.is_empty());
        assert!(validate_rewrite(&rw).is_ok());
    }

    /// Structural PII-exclusion (ADR-0064 decision 1): the `.done` completion
    /// record must carry no plaintext predicate value. Proven structurally,
    /// not by convention: a subject sentinel present in the `.dreq` encoding
    /// is absent from the `.done` encoding built for the same request.
    #[test]
    fn completion_encoding_carries_no_predicate_plaintext() {
        const SUBJECT: &str = "SUBJECT-SENTINEL-u123-should-never-appear";
        let request = ErasureRequest {
            predicate: vec![ErasurePredicateMatcher {
                key: "user_id".to_string(),
                value: SUBJECT.to_string(),
            }],
            ..valid_request()
        };
        let request_bytes = encode_request(&request);
        // The request necessarily contains the subject identifier.
        assert!(contains_subsequence(&request_bytes, SUBJECT.as_bytes()));

        // The completion for the same request carries only a hash of the
        // predicate, never its plaintext.
        let completion = ErasureCompletion {
            request_id: request.request_id.clone(),
            predicate_hash: vec![0xab; 32],
            deferral_cause: ErasureDeferralCause::LegalHold as i32,
            ..valid_completion()
        };
        let completion_bytes = encode_completion(&completion);
        assert!(!contains_subsequence(&completion_bytes, SUBJECT.as_bytes()));
    }

    fn contains_subsequence(haystack: &[u8], needle: &[u8]) -> bool {
        haystack.windows(needle.len()).any(|w| w == needle)
    }

    /// Only a format version above the supported one is newer. A version of
    /// 0 (an unstamped field) is not, and neither is any unknown signal or
    /// deferral cause, including one above the highest value this build
    /// knows.
    #[test]
    fn only_a_format_version_above_the_supported_one_is_newer() {
        let above_max_signal = ravel_proto::commit::v1::Signal::Audit as i32 + 1;
        let above_max_cause = ErasureDeferralCause::LegalHold as i32 + 1;
        assert_eq!(
            check_signal(above_max_signal),
            Err(ErasureError::UnknownSignal(above_max_signal))
        );
        assert_eq!(
            validate_completion(&ErasureCompletion {
                deferral_cause: above_max_cause,
                ..valid_completion()
            }),
            Err(ErasureError::UnknownDeferralCause(above_max_cause))
        );

        assert!(
            ErasureError::UnsupportedFormatVersion {
                expected: FORMAT_VERSION,
                actual: FORMAT_VERSION + 1,
            }
            .is_newer_format_version()
        );

        let not_newer = [
            ErasureError::UnsupportedFormatVersion {
                expected: FORMAT_VERSION,
                actual: 0,
            },
            ErasureError::UnknownSignal(above_max_signal),
            ErasureError::UnknownSignal(0),
            ErasureError::UnknownSignal(-1),
            ErasureError::UnknownDeferralCause(above_max_cause),
            ErasureError::UnknownDeferralCause(-1),
            ErasureError::InvalidTenantHashLen(3),
        ];
        for err in &not_newer {
            assert!(!err.is_newer_format_version(), "{err:?}");
        }
    }

    fn count_index_ref() -> CountIndexRef {
        CountIndexRef {
            kind: 1,
            container_version: 1,
            blake3: vec![0xc1; 32],
            size: 4096,
        }
    }

    fn with_count_index(record: RewriteRecord) -> RewriteRecord {
        let mut record = RewriteRecord {
            count_index: Some(count_index_ref()),
            ..record
        };
        stamp_rewrite_format_version(&mut record);
        record
    }

    #[test]
    fn rewrite_v2_round_trips() {
        for record in [
            with_count_index(valid_rewrite()),
            with_count_index(valid_superseding_rewrite()),
        ] {
            assert_eq!(record.format_version, REWRITE_COUNT_INDEX_FORMAT_VERSION);
            let decoded = decode_rewrite(&encode_rewrite(&record)).expect("decode v2");
            assert_eq!(decoded, record);
        }
    }

    /// Field 12 is outside the rewrite `input_set_hash` preimage: a v2 rewrite
    /// and a v1 rewrite of the same inputs and applied requests carry the same
    /// hash and so the same `rw.<hash16>.cmt` key.
    #[test]
    fn rewrite_v2_and_v1_records_same_inputs_same_key() {
        for v1 in [valid_rewrite(), valid_superseding_rewrite()] {
            let v2 = with_count_index(v1.clone());
            assert_eq!(v1.format_version, FORMAT_VERSION);
            assert_eq!(v2.format_version, REWRITE_COUNT_INDEX_FORMAT_VERSION);
            assert_eq!(v2.input_set_hash, v1.input_set_hash);
            validate_rewrite(&v1).expect("v1 validates");
            validate_rewrite(&v2).expect("v2 validates with the v1 hash");
            assert_eq!(
                crate::keys::rewrite_record_key_for(&v2).expect("v2 key"),
                crate::keys::rewrite_record_key_for(&v1).expect("v1 key")
            );
        }
    }

    #[test]
    fn rewrite_v2_without_field_12_is_refused() {
        let mut record = valid_rewrite();
        record.format_version = REWRITE_COUNT_INDEX_FORMAT_VERSION;
        assert_eq!(
            decode_rewrite(&record.encode_to_vec()),
            Err(ErasureError::MissingCountIndex(2))
        );
    }

    #[test]
    fn rewrite_field_12_on_v1_is_refused() {
        let mut record = with_count_index(valid_rewrite());
        record.format_version = FORMAT_VERSION;
        assert_eq!(
            decode_rewrite(&record.encode_to_vec()),
            Err(ErasureError::CountIndexOnVersionOne(1))
        );
    }

    /// A v2 rewrite, plain or superseding, whose `count_index` breaks one
    /// field rule is refused on decode with the typed error for that rule.
    #[test]
    fn rewrite_v2_count_index_fields_are_validated_on_decode() {
        use crate::record::CountIndexRefError;
        type Corruption = (fn(&mut CountIndexRef), CountIndexRefError);
        let cases: [Corruption; 6] = [
            (|i| i.blake3.truncate(31), CountIndexRefError::Blake3Len(31)),
            (|i| i.blake3.push(0), CountIndexRefError::Blake3Len(33)),
            (|i| i.blake3.clear(), CountIndexRefError::Blake3Len(0)),
            (|i| i.size = 0, CountIndexRefError::ZeroSize),
            (|i| i.kind = 0, CountIndexRefError::ZeroKind),
            (
                |i| i.container_version = 0,
                CountIndexRefError::ZeroContainerVersion,
            ),
        ];
        for record in [valid_rewrite(), valid_superseding_rewrite()] {
            let valid = with_count_index(record);
            decode_rewrite(&valid.encode_to_vec()).expect("the valid v2 rewrite decodes");
            for (corrupt, expected) in cases {
                let mut v2 = valid.clone();
                corrupt(v2.count_index.as_mut().expect("field 12 set"));
                let err = decode_rewrite(&v2.encode_to_vec())
                    .expect_err("a corrupt count_index is refused");
                assert_eq!(err, ErasureError::InvalidCountIndex(expected));
                assert!(!err.is_newer_format_version(), "{err:?}");
            }
        }
    }

    /// A kind this build does not know decodes and round-trips with the kind
    /// unchanged: the reader classifies it as incompatible (ADR-5255
    /// decision 3), so decode must not refuse the whole record.
    #[test]
    fn unknown_count_index_kind_decodes_for_rewrite_record() {
        for record in [valid_rewrite(), valid_superseding_rewrite()] {
            for kind in [2, u32::MAX] {
                let mut v2 = with_count_index(record.clone());
                v2.count_index.as_mut().expect("field 12 set").kind = kind;
                let bytes = encode_rewrite(&v2);
                let decoded = decode_rewrite(&bytes).expect("an unknown kind decodes");
                assert_eq!(decoded, v2);
                assert_eq!(
                    decoded.count_index.as_ref().expect("field 12 kept").kind,
                    kind
                );
                assert_eq!(encode_rewrite(&decoded), bytes);
            }
        }
    }

    #[test]
    fn count_index_kind_zero_is_refused() {
        for record in [valid_rewrite(), valid_superseding_rewrite()] {
            let mut v2 = with_count_index(record);
            v2.count_index.as_mut().expect("field 12 set").kind = 0;
            let err = decode_rewrite(&v2.encode_to_vec()).expect_err("kind 0 is refused");
            assert_eq!(
                err,
                ErasureError::InvalidCountIndex(crate::record::CountIndexRefError::ZeroKind)
            );
            assert!(!err.is_newer_format_version(), "{err:?}");
        }
    }

    #[test]
    fn rewrite_version_outside_one_to_two_is_refused() {
        for version in [0, REWRITE_COUNT_INDEX_FORMAT_VERSION + 1] {
            let mut record = with_count_index(valid_rewrite());
            record.format_version = version;
            let err = decode_rewrite(&record.encode_to_vec()).expect_err("refused");
            assert_eq!(
                err,
                ErasureError::UnsupportedRewriteFormatVersion {
                    min: 1,
                    max: 2,
                    actual: version,
                }
            );
            assert_eq!(err.is_newer_format_version(), version > 2);
        }
    }

    #[test]
    fn rewrite_encode_stamps_version_by_content() {
        for (record, expected) in [(valid_rewrite(), 1), (with_count_index(valid_rewrite()), 2)] {
            let mut stamped = record;
            stamped.format_version = 0;
            stamp_rewrite_format_version(&mut stamped);
            assert_eq!(stamped.format_version, expected);
            let decoded = decode_rewrite(&encode_rewrite(&stamped)).expect("decode");
            assert_eq!(decoded.format_version, expected);
        }
    }

    /// Any reference `validate_count_index_ref` accepts.
    fn count_index_strategy() -> impl Strategy<Value = CountIndexRef> {
        (
            prop_oneof![Just(crate::record::COUNT_INDEX_KIND), 1u32..=u32::MAX],
            1u32..=u32::MAX,
            prop::collection::vec(any::<u8>(), 32),
            1u64..=u64::MAX,
        )
            .prop_map(|(kind, container_version, blake3, size)| CountIndexRef {
                kind,
                container_version,
                blake3,
                size,
            })
    }

    proptest! {
        #[test]
        fn rewrite_v2_round_trips_and_keeps_its_key(
            record in rewrite_strategy(),
            index in count_index_strategy(),
        ) {
            let mut v2 = RewriteRecord { count_index: Some(index), ..record.clone() };
            stamp_rewrite_format_version(&mut v2);
            prop_assert_eq!(v2.format_version, REWRITE_COUNT_INDEX_FORMAT_VERSION);
            let decoded = decode_rewrite(&encode_rewrite(&v2)).expect("decode v2");
            prop_assert_eq!(&decoded, &v2);
            prop_assert_eq!(decoded.input_set_hash, record.input_set_hash);
        }

        #[test]
        fn truncated_or_flipped_v2_rewrite_never_panics(
            record in rewrite_strategy(),
            index in count_index_strategy(),
            flips in prop::collection::vec((any::<prop::sample::Index>(), any::<u8>()), 1..6),
            cut in any::<prop::sample::Index>(),
        ) {
            let mut v2 = RewriteRecord { count_index: Some(index), ..record };
            stamp_rewrite_format_version(&mut v2);
            let mut bytes = encode_rewrite(&v2).to_vec();
            for (at, value) in flips {
                let i = at.index(bytes.len());
                bytes[i] = value;
            }
            let len = cut.index(bytes.len() + 1);
            let _ = decode_rewrite(&bytes[..len]);
        }
    }
}
