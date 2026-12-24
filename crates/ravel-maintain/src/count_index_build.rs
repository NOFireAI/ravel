//! Whether a store's `sys/compat` lets a logs compaction record name a count
//! index (docs/adrs/5255-persistent-count-index.md decisions 6 and 12): the
//! check a process makes once, before it turns
//! [`crate::CompactorConfig::count_index_build`] on, so that no builder runs
//! where its index could not be published.
//!
//! `ravel-server` asks it at startup, and `ravel-cli maintain migrate
//! --count-index-build` before its walk. Each has reasons of its own on top,
//! such as a `sys/compat` it could not read.

use ravel_catalog::compat::{DIDX_CONTAINER_VERSIONS, FAMILY_COMPACTION_RECORD, FAMILY_DIDX};
use ravel_commit::record::{COMPACTION_COUNT_INDEX_FORMAT_VERSION, COMPACTION_FORMAT_VERSION};
use ravel_proto::sys::v1::CompatRecord;

use crate::compat_policy::FamilyVersions;
use crate::rlog::count_index::{
    NOT_PUBLISHED_DIDX_INACTIVE, NOT_PUBLISHED_DIDX_REFUSED, NOT_PUBLISHED_RECORD_CEILING,
};

/// Why no count index built under a store's `sys/compat` could be published.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CountIndexBuildOff {
    #[error("no compat policy: sys/compat is absent")]
    NoCompatRecord,
    #[error("didx is not active in sys/compat")]
    DidxInactive,
    #[error("didx is active at version {0}, which this build does not write")]
    DidxNotWritable(u32),
    #[error(
        "compaction-record is active at {active} in sys/compat, and a record naming an index \
         needs {COMPACTION_COUNT_INDEX_FORMAT_VERSION}"
    )]
    CompactionRecordBelow { active: u32 },
    #[error("compaction-record is active at version {0}, which this build does not write")]
    CompactionRecordNotWritable(u32),
}

impl CountIndexBuildOff {
    /// The one-token reason a per-output report names. Where the publish step
    /// would give an output the same answer, it is that step's
    /// `NOT_PUBLISHED_*` reason.
    pub fn reason(&self) -> &'static str {
        match self {
            CountIndexBuildOff::NoCompatRecord => "compat_absent",
            CountIndexBuildOff::DidxInactive => NOT_PUBLISHED_DIDX_INACTIVE,
            CountIndexBuildOff::DidxNotWritable(_) => NOT_PUBLISHED_DIDX_REFUSED,
            CountIndexBuildOff::CompactionRecordBelow { .. } => NOT_PUBLISHED_RECORD_CEILING,
            CountIndexBuildOff::CompactionRecordNotWritable(_) => "compaction_record_not_writable",
        }
    }
}

/// Whether a compaction record written under `record`, the store's
/// `sys/compat` or `None` when it is absent, may name a count index: `didx`
/// active at a container version this build writes, and `compaction-record`
/// active at 3 or above and at a version this build writes.
pub fn count_index_publishable(record: Option<&CompatRecord>) -> Result<(), CountIndexBuildOff> {
    let record = record.ok_or(CountIndexBuildOff::NoCompatRecord)?;
    let active = |family: &str, baseline: u32| {
        record
            .families
            .iter()
            .find(|entry| entry.family == family)
            .map_or(baseline, |entry| entry.active_write_version)
    };
    match active(FAMILY_DIDX, 0) {
        0 => return Err(CountIndexBuildOff::DidxInactive),
        v if !DIDX_CONTAINER_VERSIONS
            .into_iter()
            .any(|w| u32::from(w) == v) =>
        {
            return Err(CountIndexBuildOff::DidxNotWritable(v));
        }
        _ => {}
    }
    let compaction_record = active(FAMILY_COMPACTION_RECORD, COMPACTION_FORMAT_VERSION);
    if compaction_record < COMPACTION_COUNT_INDEX_FORMAT_VERSION {
        return Err(CountIndexBuildOff::CompactionRecordBelow {
            active: compaction_record,
        });
    }
    if !FamilyVersions::for_family(FAMILY_COMPACTION_RECORD).is_some_and(|versions| {
        versions
            .writable
            .iter()
            .any(|w| u32::from(*w) == compaction_record)
    }) {
        return Err(CountIndexBuildOff::CompactionRecordNotWritable(
            compaction_record,
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use ravel_catalog::compat::COMPAT_FORMAT_VERSION;
    use ravel_proto::sys::v1::CompatFamily;

    use super::*;

    #[test]
    fn publishable_needs_didx_1_and_compaction_record_3() {
        let didx = |v| (FAMILY_DIDX, v);
        let compaction = |v| (FAMILY_COMPACTION_RECORD, v);
        let below = |active| Err(CountIndexBuildOff::CompactionRecordBelow { active });
        for (families, want) in [
            (vec![], Err(CountIndexBuildOff::DidxInactive)),
            (vec![compaction(3)], Err(CountIndexBuildOff::DidxInactive)),
            (vec![didx(1)], below(1)),
            (vec![didx(1), compaction(2)], below(2)),
            (
                vec![didx(2), compaction(3)],
                Err(CountIndexBuildOff::DidxNotWritable(2)),
            ),
            (
                vec![didx(1), compaction(4)],
                Err(CountIndexBuildOff::CompactionRecordNotWritable(4)),
            ),
            (vec![didx(1), compaction(3)], Ok(())),
        ] {
            let record = CompatRecord {
                format_version: COMPAT_FORMAT_VERSION,
                compat_epoch: 1,
                families: families
                    .iter()
                    .map(|(family, version)| CompatFamily {
                        family: (*family).to_string(),
                        active_write_version: *version,
                        activated_epoch: 1,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            };
            assert_eq!(count_index_publishable(Some(&record)), want, "{families:?}");
        }
        assert_eq!(
            count_index_publishable(None),
            Err(CountIndexBuildOff::NoCompatRecord)
        );
    }
}
