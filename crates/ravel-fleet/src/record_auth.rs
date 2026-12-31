//! Registry-record authentication shared by the query-worker registry
//! (ADR-1918), the maintain-worker registry (ADR-3130) and the gateway records
//! (ADR-5812 decision 4).
//!
//! The first two sign each heartbeat record with a keyed BLAKE3 MAC under a
//! record key derived from an operator key file and count every rejected record
//! by the same closed set of reasons. A gateway record is signed under a key
//! derived from the deployment key, or not at all on an unkeyed bucket, and its
//! reader returns each reject with its reason and counts none. All three read a
//! record with a bounded range read. Each keeps its own `blake3::derive_key`
//! context, so a record MAC minted for one never verifies in another, even when
//! they are keyed from the same bytes.

use std::sync::atomic::{AtomicU64, Ordering};

use ravel_object_store::{GetOutcome, GetRange, ObjectMeta, ObjectStoreBackend, StoreError};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// The largest registry record a live-set read accepts (ADR-1918 decision 5,
/// ADR-3130 decision 4). The reader asks for one byte more, so a longer
/// object is recognised as oversize without being decoded.
pub const MAX_RECORD_BYTES: u64 = 4096;

/// The heartbeat stamp a stopping worker writes over its own record, in any of
/// the three registries. `worker_set::is_stale` saturates, so for a reader
/// clock at or after the Unix epoch and a window short of `i64::MAX`
/// nanoseconds this stamp is outside the liveness window.
pub const DRAINED_STAMP_NS: i64 = i64::MIN;

/// Why a live-set read skipped a sibling's registry record (ADR-1918 decision
/// 4, ADR-3130 decision 4). Rendered as the closed `reason` label of
/// `ravel_query_worker_record_rejects_total` and
/// `ravel_maintain_worker_record_rejects_total`. A key that is not a UUID, a
/// record skipped before the GET because its LIST modification time is outside
/// the liveness window, and a verified record stamped [`DRAINED_STAMP_NS`] are
/// not rejects. Serializes as [`reason`](Self::reason).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecordReject {
    /// The record decoded but carried no MAC (for the maintain registry, also
    /// any record whose `format_version` is not the current one).
    MissingMac,
    /// The MAC is not well formed or verifies under no record key.
    BadMac,
    /// The object is longer than [`MAX_RECORD_BYTES`]; it was not decoded.
    Oversize,
    /// The object is empty or does not decode, or its `process_id` disagrees
    /// with its key (for a gateway record, also any `format_version` but the
    /// current one).
    Malformed,
    /// The record verified, but its stamp is outside the liveness window
    /// although its modification time is inside it: a replayed older heartbeat
    /// or a clock skewed past the window.
    StaleStamp,
}

impl RecordReject {
    /// Every reason, in the fixed order the counters are indexed by.
    pub const ALL: [RecordReject; 5] = [
        RecordReject::MissingMac,
        RecordReject::BadMac,
        RecordReject::Oversize,
        RecordReject::Malformed,
        RecordReject::StaleStamp,
    ];

    /// The stable `reason` metric label value.
    pub fn reason(self) -> &'static str {
        match self {
            RecordReject::MissingMac => "missing_mac",
            RecordReject::BadMac => "bad_mac",
            RecordReject::Oversize => "oversize",
            RecordReject::Malformed => "malformed",
            RecordReject::StaleStamp => "stale_stamp",
        }
    }

    pub(crate) fn index(self) -> usize {
        match self {
            RecordReject::MissingMac => 0,
            RecordReject::BadMac => 1,
            RecordReject::Oversize => 2,
            RecordReject::Malformed => 3,
            RecordReject::StaleStamp => 4,
        }
    }
}

/// One registry record a detail read did not admit, and the first check it
/// failed. A detail read reports a record that verified with a stamp outside
/// the window as stale instead, so `reason` is not
/// [`RecordReject::StaleStamp`] there.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RejectedRecord {
    pub key: String,
    pub reason: RecordReject,
}

/// A registry key whose LIST modification time is past the liveness window. It
/// was not fetched, so nothing in its record was checked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnfetchedRecord {
    pub key: String,
    /// The process id the key names.
    pub process_id: Uuid,
    pub last_modified_unix_ms: i64,
}

/// Why [`parse_record_key_file`] refused a key file. Names a line, not its
/// content.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordKeyFileError {
    /// This 1-based line is neither blank, a comment, nor 64 hex characters.
    MalformedLine(usize),
    /// The file has no key line.
    Empty,
}

impl std::fmt::Display for RecordKeyFileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RecordKeyFileError::MalformedLine(line) => write!(
                f,
                "line {line} is not a 32-byte key: expected exactly 64 hex characters"
            ),
            RecordKeyFileError::Empty => f.write_str(
                "must contain at least one 32-byte key (64 hex characters on its own line)",
            ),
        }
    }
}

impl std::error::Error for RecordKeyFileError {}

/// Parse the text of a record key file: one 32-byte key per non-empty line, as
/// 64 hex characters, in file order (the first mints). Whitespace around a line
/// is trimmed; blank lines and lines starting with `#` are ignored.
pub fn parse_record_key_file(text: &str) -> Result<Vec<[u8; 32]>, RecordKeyFileError> {
    let mut keys = Vec::new();
    for (index, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut key = [0u8; 32];
        hex::decode_to_slice(line, &mut key)
            .map_err(|_| RecordKeyFileError::MalformedLine(index + 1))?;
        keys.push(key);
    }
    if keys.is_empty() {
        return Err(RecordKeyFileError::Empty);
    }
    Ok(keys)
}

/// Cumulative [`RecordReject`] counts of one process's live-set reads.
#[derive(Debug, Default)]
pub struct RecordRejectMetrics {
    rejects: [AtomicU64; RecordReject::ALL.len()],
}

impl RecordRejectMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    /// Records rejected for `reason` so far.
    pub fn get(&self, reason: RecordReject) -> u64 {
        self.rejects[reason.index()].load(Ordering::Relaxed)
    }

    /// Every reason with its count, in [`RecordReject::ALL`] order.
    pub fn by_reason(&self) -> [(RecordReject, u64); RecordReject::ALL.len()] {
        RecordReject::ALL.map(|reason| (reason, self.get(reason)))
    }

    pub(crate) fn record(&self, reason: RecordReject) {
        self.rejects[reason.index()].fetch_add(1, Ordering::Relaxed);
    }
}

/// One registry's record keys: one per file key, each
/// `blake3::derive_key(context, file_key)`. The first mints; a MAC verifies
/// under any of them. Never empty.
#[derive(Clone)]
pub(crate) struct DerivedKeys {
    keys: Vec<[u8; 32]>,
}

impl DerivedKeys {
    /// Derive one key per file key, in order, or `None` for an empty list.
    pub(crate) fn derive(context: &str, file_keys: &[[u8; 32]]) -> Option<Self> {
        if file_keys.is_empty() {
            return None;
        }
        let keys = file_keys
            .iter()
            .map(|file_key| blake3::derive_key(context, file_key))
            .collect();
        Some(DerivedKeys { keys })
    }

    /// The registry key of a single `source` key.
    pub(crate) fn from_one(context: &str, source: &[u8; 32]) -> Self {
        DerivedKeys {
            keys: vec![blake3::derive_key(context, source)],
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.keys.len()
    }

    /// The MAC of `claim` under the minting (first) key.
    pub(crate) fn mac(&self, claim: &[u8]) -> blake3::Hash {
        // `derive` refuses an empty list, so `keys[0]` always exists; the
        // fallback keeps the type total without a panic path.
        let mint = self.keys.first().copied().unwrap_or([0; 32]);
        blake3::keyed_hash(&mint, claim)
    }

    /// Whether `presented` is the MAC of `claim` under any key. Each
    /// comparison is `blake3::Hash`'s constant-time equality.
    pub(crate) fn verifies(&self, claim: &[u8], presented: &blake3::Hash) -> bool {
        self.keys
            .iter()
            .any(|key| blake3::keyed_hash(key, claim) == *presented)
    }
}

impl std::fmt::Debug for DerivedKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DerivedKeys")
            .field("keys", &self.keys.len())
            .finish()
    }
}

/// Read the record at `meta` with a range read of [`MAX_RECORD_BYTES`] plus
/// one byte. The outer `Err` is a store failure; the inner one is
/// [`RecordReject::Malformed`] for an empty object or
/// [`RecordReject::Oversize`] for a longer one, which is never decoded.
pub(crate) async fn read_bounded(
    store: &dyn ObjectStoreBackend,
    meta: &ObjectMeta,
) -> Result<Result<GetOutcome, RecordReject>, StoreError> {
    if meta.size == 0 {
        return Ok(Err(RecordReject::Malformed));
    }
    let got = match store
        .get(&meta.key, GetRange::Range(0, MAX_RECORD_BYTES + 1))
        .await
    {
        Ok(got) => got,
        // The object shrank to nothing between the LIST and the GET.
        Err(StoreError::InvalidRange(_)) => return Ok(Err(RecordReject::Malformed)),
        Err(err) => return Err(err),
    };
    if u64::try_from(got.data.len()).unwrap_or(u64::MAX) > MAX_RECORD_BYTES {
        return Ok(Err(RecordReject::Oversize));
    }
    Ok(Ok(got))
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    /// The cases the server's tests of its private copy cover (a first key, a
    /// comment, a blank line and a second key; a line that is no key; a file of
    /// comments only), plus each length and character boundary.
    #[test]
    fn parse_record_key_file_accepts_and_refuses_as_the_server_does() {
        let (cd, ef) = ("cd".repeat(32), "ef".repeat(32));
        let ok = |text: &str| parse_record_key_file(text).expect("accepted");
        assert_eq!(ok(&format!("{}\n", "ab".repeat(32))), [[0xab; 32]]);
        assert_eq!(
            ok(&format!("# new first\n{cd}\n\n{ef}\n")),
            [[0xcd; 32], [0xef; 32]],
            "file order"
        );
        assert_eq!(
            ok(&format!(
                "  {}\t\r\n  # indented comment\n{ef}",
                cd.to_uppercase()
            )),
            [[0xcd; 32], [0xef; 32]],
            "trimmed, either hex case, no final newline"
        );

        let err = |text: &str| parse_record_key_file(text).expect_err("refused");
        assert_eq!(err("not a key\n"), RecordKeyFileError::MalformedLine(1));
        for bad in [
            cd[..62].to_string(),
            cd[..63].to_string(),
            format!("{cd}cd"),
            format!("{}zz", &cd[..62]),
            format!("{cd} # trailing comment"),
        ] {
            assert_eq!(
                err(&format!("# c\n{ef}\n{bad}\n")),
                RecordKeyFileError::MalformedLine(3),
                "{bad}"
            );
        }
        for empty in ["", "\n \n", "# comments only\n\n"] {
            assert_eq!(err(empty), RecordKeyFileError::Empty, "{empty:?}");
        }

        assert_eq!(
            RecordKeyFileError::MalformedLine(3).to_string(),
            "line 3 is not a 32-byte key: expected exactly 64 hex characters"
        );
        assert_eq!(
            RecordKeyFileError::Empty.to_string(),
            "must contain at least one 32-byte key (64 hex characters on its own line)"
        );
    }

    /// The serialized reason is the metric label.
    #[test]
    fn a_reject_serializes_as_its_metric_label() {
        for reason in RecordReject::ALL {
            let json = serde_json::to_string(&reason).expect("serialize");
            assert_eq!(json, format!("\"{}\"", reason.reason()));
            assert_eq!(
                serde_json::from_str::<RecordReject>(&json).expect("deserialize"),
                reason
            );
        }
    }
}
