//! The identity of a catalog HEAD: what a fold reports as `head_digest` and
//! a resolve reports as the HEAD it read (ADR-5060 decision 8).

use std::fmt;
use std::ops::Deref;
use std::sync::OnceLock;

use ravel_proto::catalog::v1::SnapshotHead;

use crate::snapshot_format::{self, SnapshotFormatError};

/// Hex characters of the canonical digest [`HeadIdentity`] displays.
const DISPLAYED_DIGEST_HEX: usize = 32;

/// blake3 of `head` encoded with `folder_id` set to sixteen zero bytes and
/// `created_unix_ns` to zero: two folds that publish the same parts, postings
/// and watermark give the same digest whichever process ran them and when.
pub(crate) fn canonical_head_digest(
    head: &SnapshotHead,
) -> Result<blake3::Hash, SnapshotFormatError> {
    let canonical = SnapshotHead {
        folder_id: vec![0; 16],
        created_unix_ns: 0,
        ..head.clone()
    };
    let bytes = snapshot_format::encode_head(&canonical)?;
    Ok(blake3::hash(&bytes))
}

/// Which catalog HEAD a resolve read. Displays as
/// `v<format_version>:<32 hex>`, the hex being the first 32 characters of the
/// lowercase digest a fold reports as `FoldReport::head_digest`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeadIdentity {
    format_version: u32,
    digest: blake3::Hash,
    watermark_hour: u32,
}

impl HeadIdentity {
    pub(crate) fn of(head: &SnapshotHead) -> Result<Self, SnapshotFormatError> {
        Ok(HeadIdentity {
            format_version: head.format_version,
            digest: canonical_head_digest(head)?,
            watermark_hour: head.watermark_hour,
        })
    }

    /// The HEAD's `format_version`.
    pub fn format_version(&self) -> u32 {
        self.format_version
    }

    /// The whole canonical digest, 64 lowercase hex characters: the value a
    /// fold reports as `FoldReport::head_digest` for the same HEAD.
    pub fn digest_hex(&self) -> String {
        self.digest.to_hex().to_string()
    }

    /// The HEAD's `watermark_hour`. Not part of the displayed identity.
    pub fn watermark_hour(&self) -> u32 {
        self.watermark_hour
    }
}

impl fmt::Display for HeadIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let hex = self.digest.to_hex();
        write!(
            f,
            "v{}:{:.width$}",
            self.format_version,
            hex.as_str(),
            width = DISPLAYED_DIGEST_HEX
        )
    }
}

/// A decoded HEAD with its identity, computed when a resolve first asks for
/// it and kept with the HEAD. The HEAD cache holds this value, so a resolve it
/// serves reports the HEAD it was served.
pub(crate) struct DecodedHead {
    head: SnapshotHead,
    identity: OnceLock<HeadIdentity>,
}

impl DecodedHead {
    /// The HEAD's identity, computed from the decoded HEAD with no store
    /// request.
    pub(crate) fn identity(&self) -> Result<HeadIdentity, SnapshotFormatError> {
        if let Some(identity) = self.identity.get() {
            return Ok(*identity);
        }
        let identity = HeadIdentity::of(&self.head)?;
        Ok(*self.identity.get_or_init(|| identity))
    }
}

impl From<SnapshotHead> for DecodedHead {
    fn from(head: SnapshotHead) -> Self {
        DecodedHead {
            head,
            identity: OnceLock::new(),
        }
    }
}

impl Deref for DecodedHead {
    type Target = SnapshotHead;

    fn deref(&self) -> &SnapshotHead {
        &self.head
    }
}
