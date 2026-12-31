//! HEAD record: small, mutable, CAS-updated; bare protobuf (like commit
//! records), no envelope.

use prost::Message;
use ravel_proto::catalog::v1::SnapshotHead;

use super::error::SnapshotFormatError;

/// HEAD `format_version` 1: no part ref carries `retired_hours`.
pub const HEAD_FORMAT_VERSION_1: u32 = 1;

/// HEAD `format_version` 2: at least one part ref carries a non-empty
/// `retired_hours` (ADR-3939 decision 6). A reader that knows only 1 rejects
/// it, so it never serves a retired hour's entries.
pub const HEAD_FORMAT_VERSION_2: u32 = 2;

/// HEAD `format_version` 3: the HEAD names a rollup manifest
/// (`SnapshotHead.rollups`, field 14, ADR-0118 decision (a)). A part ref may
/// carry `retired_hours` as well: version 3 includes what version 2 means. A
/// reader that knows only 1 and 2 rejects it, so it never drops the manifest
/// reference while it rewrites HEAD.
pub const HEAD_FORMAT_VERSION_3: u32 = 3;

/// The highest HEAD `format_version` a fold of this build writes over a HEAD
/// that names no rollup manifest, which is what the `catalog-head`
/// write-policy check of every fold and `compat init` use. A fold writes
/// [`HEAD_FORMAT_VERSION_3`] only when it carries forward a manifest the HEAD
/// it replaces names; it then asks the policy for 3 separately
/// (`Catalog::read_named_manifest`), so a deployment with `catalog-head`
/// active at 2 keeps folding.
pub const HEAD_FOLD_MAX_WRITE_VERSION: u32 = HEAD_FORMAT_VERSION_2;

/// Every HEAD `format_version` this build reads. Which one a HEAD carries is
/// a function of its content, [`head_format_version_for`]; a version above
/// all of these is newer ([`head_format_version_is_newer`]).
pub const HEAD_FORMAT_VERSIONS: [u32; 3] = [
    HEAD_FORMAT_VERSION_1,
    HEAD_FORMAT_VERSION_2,
    HEAD_FORMAT_VERSION_3,
];

/// The `format_version` `head`'s content requires: 3 exactly when it names a
/// rollup manifest, else 2 when some part ref carries a retired hour, else 1.
/// Every HEAD writer stamps this, and
/// `validate_head` rejects a HEAD stamped otherwise.
pub fn head_format_version_for(head: &SnapshotHead) -> u32 {
    if head.rollups.is_some() {
        HEAD_FORMAT_VERSION_3
    } else if head.parts.iter().any(|part| !part.retired_hours.is_empty()) {
        HEAD_FORMAT_VERSION_2
    } else {
        HEAD_FORMAT_VERSION_1
    }
}

/// Whether a rejected HEAD `format_version` is above every version this build
/// reads, so the HEAD was written by a newer build (ADR-0066 decision 2).
pub fn head_format_version_is_newer(format_version: u32) -> bool {
    HEAD_FORMAT_VERSIONS
        .iter()
        .all(|known| format_version > *known)
}

/// Encodes a HEAD record. Validates the same fields `decode_head` enforces,
/// so a HEAD this function writes can never fail its own decode.
pub fn encode_head(head: &SnapshotHead) -> Result<Vec<u8>, SnapshotFormatError> {
    validate_head(head)?;
    Ok(head.encode_to_vec())
}

/// Decodes and validates a HEAD record. Every byte is untrusted; every
/// failure is a typed error, never a panic.
pub fn decode_head(bytes: &[u8]) -> Result<SnapshotHead, SnapshotFormatError> {
    let head =
        SnapshotHead::decode(bytes).map_err(|e| SnapshotFormatError::HeadDecode(e.to_string()))?;
    validate_head(&head)?;
    Ok(head)
}

fn validate_head(head: &SnapshotHead) -> Result<(), SnapshotFormatError> {
    if !HEAD_FORMAT_VERSIONS.contains(&head.format_version) {
        return Err(SnapshotFormatError::UnsupportedHeadVersion(
            head.format_version,
        ));
    }
    if head.tenant_hash.len() != 16 {
        return Err(SnapshotFormatError::BadHeadTenantHashLen(
            head.tenant_hash.len(),
        ));
    }
    if head.folder_id.len() != 16 {
        return Err(SnapshotFormatError::BadFolderIdLen(head.folder_id.len()));
    }
    if head.parts.is_empty() {
        return Err(SnapshotFormatError::HeadNoParts);
    }

    let mut max_watermark = 0u32;
    for (index, part) in head.parts.iter().enumerate() {
        if part.blake3.len() != 32 {
            return Err(SnapshotFormatError::BadPartRefFieldLen {
                index,
                field: "blake3",
                expected: 32,
                actual: part.blake3.len(),
            });
        }
        if part.key.is_empty() {
            return Err(SnapshotFormatError::EmptyPartKey { index });
        }
        if let Some(pair) = part
            .retired_hours
            .windows(2)
            .find(|pair| pair[0] >= pair[1])
        {
            return Err(SnapshotFormatError::RetiredHoursNotAscending {
                index,
                previous: pair[0],
                next: pair[1],
            });
        }
        if let Some(&hour) = part
            .retired_hours
            .iter()
            .find(|&&hour| hour < part.min_hour || hour > part.watermark_hour)
        {
            return Err(SnapshotFormatError::RetiredHourOutsidePart {
                index,
                hour,
                min_hour: part.min_hour,
                watermark: part.watermark_hour,
            });
        }
        max_watermark = max_watermark.max(part.watermark_hour);
    }

    // Multi-part ordering rules (ADR-0063). A single-part head keeps v1
    // semantics unchanged: its part's min_hour is unconstrained (a legacy
    // ref decodes min_hour to 0, but a non-zero value is equally valid), so
    // none of these apply when there is exactly one part.
    if head.parts.len() > 1 {
        for (index, part) in head.parts.iter().enumerate() {
            // Each part's own range must be sane; the head cannot open the
            // part object to verify this against its header, so it checks the
            // mirrored ref fields directly.
            if part.min_hour > part.watermark_hour {
                return Err(SnapshotFormatError::PartRefRangeInverted {
                    index,
                    min_hour: part.min_hour,
                    watermark: part.watermark_hour,
                });
            }
        }
        for index in 1..head.parts.len() {
            let prev = &head.parts[index - 1];
            let cur = &head.parts[index];
            // Ascending by min_hour.
            if cur.min_hour < prev.min_hour {
                return Err(SnapshotFormatError::PartsNotSortedByMinHour { index });
            }
            // Ranges strictly disjoint: an hour bucket belongs to exactly one
            // part, so the next part must start strictly after the previous
            // part's watermark.
            if prev.watermark_hour >= cur.min_hour {
                return Err(SnapshotFormatError::PartRangesOverlap {
                    index,
                    prev_watermark: prev.watermark_hour,
                    next_min_hour: cur.min_hour,
                });
            }
        }
    }
    let required = head_format_version_for(head);
    if head.format_version != required {
        return Err(SnapshotFormatError::HeadVersionContentMismatch {
            format_version: head.format_version,
            required,
        });
    }
    if head.watermark_hour != max_watermark {
        return Err(SnapshotFormatError::HeadWatermarkMismatch {
            head: head.watermark_hour,
            max_part: max_watermark,
        });
    }

    if let Some(postings) = &head.postings {
        if postings.blake3.len() != 32 {
            return Err(SnapshotFormatError::BadPostingsRefBlake3Len(
                postings.blake3.len(),
            ));
        }
        if postings.key.is_empty() {
            return Err(SnapshotFormatError::EmptyPostingsKey);
        }
        if postings.part_blake3.len() != head.parts.len() {
            return Err(SnapshotFormatError::PostingsRefPartCountMismatch {
                postings_parts: postings.part_blake3.len(),
                head_parts: head.parts.len(),
            });
        }
        for (index, (postings_hash, part)) in postings
            .part_blake3
            .iter()
            .zip(head.parts.iter())
            .enumerate()
        {
            if postings_hash.len() != 32 {
                return Err(SnapshotFormatError::BadPostingsRefPartBlake3Len {
                    index,
                    actual: postings_hash.len(),
                });
            }
            if postings_hash != &part.blake3 {
                return Err(SnapshotFormatError::PostingsRefPartBlake3Mismatch { index });
            }
        }
    }

    if let Some(rollups) = &head.rollups {
        if rollups.blake3.len() != 32 {
            return Err(SnapshotFormatError::BadRollupRefBlake3Len(
                rollups.blake3.len(),
            ));
        }
        if rollups.key.is_empty() {
            return Err(SnapshotFormatError::EmptyRollupRefKey);
        }
    }

    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use ravel_proto::catalog::v1::{SnapshotPartRef, SnapshotRollupRef};

    use super::*;

    fn head(retired: bool, rollups: bool) -> SnapshotHead {
        SnapshotHead {
            tenant_hash: vec![1; 16],
            folder_id: vec![2; 16],
            watermark_hour: 9,
            parts: vec![SnapshotPartRef {
                key: "part".to_string(),
                blake3: vec![3; 32],
                watermark_hour: 9,
                retired_hours: if retired { vec![4] } else { Vec::new() },
                ..Default::default()
            }],
            rollups: rollups.then(|| SnapshotRollupRef {
                key: "manifest".to_string(),
                blake3: vec![5; 32],
                size: 6,
            }),
            ..Default::default()
        }
    }

    #[test]
    fn head_version_is_three_exactly_when_rollups_are_named() {
        for (retired, rollups, required) in [
            (false, false, 1),
            (true, false, 2),
            (false, true, 3),
            (true, true, 3),
        ] {
            let mut head = head(retired, rollups);
            assert_eq!(
                head_format_version_for(&head),
                required,
                "retired hours: {retired}, rollups: {rollups}"
            );
            for format_version in HEAD_FORMAT_VERSIONS {
                head.format_version = format_version;
                if format_version == required {
                    let bytes = encode_head(&head).expect("the required version encodes");
                    assert_eq!(decode_head(&bytes), Ok(head.clone()));
                } else {
                    // Covers a 3 without field 14 and a 1 or 2 with it.
                    let refused = Err(SnapshotFormatError::HeadVersionContentMismatch {
                        format_version,
                        required,
                    });
                    assert_eq!(decode_head(&head.encode_to_vec()), refused);
                    assert_eq!(encode_head(&head), refused.map(|_| Vec::new()));
                }
            }
        }
    }

    #[test]
    fn a_malformed_rollup_reference_is_refused() {
        let mut head = head(false, true);
        head.format_version = 3;
        let mut short = head.clone();
        short.rollups.as_mut().expect("named").blake3.pop();
        assert_eq!(
            decode_head(&short.encode_to_vec()),
            Err(SnapshotFormatError::BadRollupRefBlake3Len(31))
        );
        head.rollups.as_mut().expect("named").key.clear();
        assert_eq!(
            decode_head(&head.encode_to_vec()),
            Err(SnapshotFormatError::EmptyRollupRefKey)
        );
    }
}
