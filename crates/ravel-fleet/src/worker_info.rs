//! The information block of a registry record (ADR-5812): the release a process
//! runs, its mode, when it started and, in a maintain heartbeat (decision 1),
//! the address an operator set for it. A query worker record (decision 3)
//! carries no such address: it names a fragment endpoint already.
//!
//! The block has its own version. In those two records it also has its own MAC,
//! and [`worker_set`](crate::worker_set) and
//! [`query_workers`](crate::query_workers) read it only after they have decided
//! whether to admit the record. It describes a member and decides nothing about
//! membership or ownership. A gateway record (decision 4) carries the block with
//! the address, under the record's one MAC; see
//! [`gateway_workers`](crate::gateway_workers).

use ravel_proto::sys::v1::WorkerInfo;

/// The one `WorkerInfo.info_version` this build writes and shows. A reader
/// rejects a block with any other version.
pub const WORKER_INFO_VERSION: u32 = 1;

/// The longest `build_version`, in bytes.
pub const MAX_BUILD_VERSION_BYTES: usize = 64;

/// The longest `mode`, in bytes.
pub const MAX_MODE_BYTES: usize = 16;

/// The longest `advertised_address`, in bytes.
pub const MAX_ADVERTISED_ADDRESS_BYTES: usize = 255;

/// What a process says about itself in its registry record.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProcessInfo {
    /// The crate version, at most [`MAX_BUILD_VERSION_BYTES`].
    pub build_version: String,
    /// `all`, `gateway`, `query` or `maintain`, at most [`MAX_MODE_BYTES`].
    /// Only the length is checked.
    pub mode: String,
    /// Where an operator reaches the process, at most
    /// [`MAX_ADVERTISED_ADDRESS_BYTES`]; empty when not set.
    pub advertised_address: String,
}

/// A [`ProcessInfo`] value is longer than its cap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcessInfoTooLong {
    /// The field, by its `WorkerInfo` name.
    pub field: &'static str,
    pub bytes: usize,
    pub max_bytes: usize,
}

impl std::fmt::Display for ProcessInfoTooLong {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} is {} bytes long, more than the {} a registry record carries",
            self.field, self.bytes, self.max_bytes
        )
    }
}

impl std::error::Error for ProcessInfoTooLong {}

impl ProcessInfo {
    /// The first field over its cap, as an error.
    pub(crate) fn check_caps(&self) -> Result<(), ProcessInfoTooLong> {
        for (field, value, max_bytes) in [
            (
                "build_version",
                &self.build_version,
                MAX_BUILD_VERSION_BYTES,
            ),
            ("mode", &self.mode, MAX_MODE_BYTES),
            (
                "advertised_address",
                &self.advertised_address,
                MAX_ADVERTISED_ADDRESS_BYTES,
            ),
        ] {
            if value.len() > max_bytes {
                return Err(ProcessInfoTooLong {
                    field,
                    bytes: value.len(),
                    max_bytes,
                });
            }
        }
        Ok(())
    }
}

/// The values of a block a reader shows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReportedInfo {
    pub process: ProcessInfo,
    /// When the process started.
    pub process_started_unix_ns: i64,
}

impl ReportedInfo {
    /// The values of `info`, or `None` when its version is not
    /// [`WORKER_INFO_VERSION`] or a value is over its cap.
    pub(crate) fn from_block(info: &WorkerInfo) -> Option<Self> {
        if info.info_version != WORKER_INFO_VERSION {
            return None;
        }
        let process = ProcessInfo {
            build_version: info.build_version.clone(),
            mode: info.mode.clone(),
            advertised_address: info.advertised_address.clone(),
        };
        process.check_caps().ok()?;
        Some(ReportedInfo {
            process,
            process_started_unix_ns: info.process_started_unix_ns,
        })
    }

    pub(crate) fn to_block(&self) -> WorkerInfo {
        WorkerInfo {
            info_version: WORKER_INFO_VERSION,
            build_version: self.process.build_version.clone(),
            mode: self.process.mode.clone(),
            advertised_address: self.process.advertised_address.clone(),
            process_started_unix_ns: self.process_started_unix_ns,
        }
    }
}

/// Append the block's part of an information block claim: `info_version` (u32
/// BE), `build_version`, `mode` and `advertised_address` (each a u64 BE length,
/// then the bytes) and `process_started_unix_ns` (i64 BE).
pub(crate) fn push_info(claim: &mut Vec<u8>, info: &WorkerInfo) {
    claim.extend_from_slice(&info.info_version.to_be_bytes());
    push_sized(claim, info.build_version.as_bytes());
    push_sized(claim, info.mode.as_bytes());
    push_sized(claim, info.advertised_address.as_bytes());
    claim.extend_from_slice(&info.process_started_unix_ns.to_be_bytes());
}

/// Append the length of `bytes` (u64 BE), then `bytes`.
pub(crate) fn push_sized(claim: &mut Vec<u8>, bytes: &[u8]) {
    let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    claim.extend_from_slice(&len.to_be_bytes());
    claim.extend_from_slice(bytes);
}

/// What a reader found in the block of a record it decoded.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum InfoBlock {
    /// The record carries no block.
    #[default]
    Absent,
    /// The MAC that covers the block verified under a key of the reader.
    Verified(ReportedInfo),
    /// The reader holds no key, so it checked no MAC of the record or of the
    /// block.
    Unverified(ReportedInfo),
    /// The block does not decode, has another version or a value over its cap,
    /// or its own MAC verifies under no key of the reader. The record it came in
    /// is not rejected for it. A gateway record's block has no MAC of its own.
    Rejected,
}
