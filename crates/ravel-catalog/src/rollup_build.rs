//! Computes the metrics rollup of one UTC event day from its source segments
//! (ADR-0118 decision (a)): [`build_rollup_day`], which
//! [`crate::Catalog::build_rollups`] runs for each day it chooses.
//!
//! `source` fetches and holds the sources and decodes one series' runs;
//! `rows` turns the merged samples into hour rows and the rows into parts.

mod rows;
mod source;
#[cfg(test)]
mod tests;

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::sync::Arc;

use ravel_memory::{MemoryBudget, MemoryExhausted, Reservation};
use ravel_object_store::{ObjectStoreBackend, StoreError};
use ravel_promql::hour_stats::HourRowError;
use ravel_promql::series_merge::{SeriesMergeError, merge_series};
use ravel_proto::catalog::v1::{SnapshotEntry, SnapshotPartRef};
use ravel_segment::ValueKind;
use ravel_types::{LabelSet, SeriesId, TenantHash};

use crate::fold::PostingsBuildError;
use crate::snapshot_format::{
    DaySources, EncodedRollupPart, ROLLUP_HOURS_PER_DAY, RollupDay, RollupFormatError, RollupPart,
    RollupPartRef, RollupSeries, RollupSeriesRows, rollup_coverage_digest, select_day_sources,
};
use rows::{PartWriter, day_rows};
use source::HeldSource;

/// Ceilings of one [`build_rollup_day`] call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RollupBuildLimits {
    /// Encoded bytes of one part. A series larger than this gets a part of its
    /// own, which then passes the ceiling.
    pub max_part_bytes: u64,
    /// Bytes the sources may hold together. They are all in memory at once.
    pub max_fetched_bytes: u64,
}

/// What a build did, up to where it ended.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RollupBuildCost {
    /// `get` calls on the store, one for each source. Retries inside the store
    /// are not counted.
    pub gets: u64,
    /// Object bytes those calls returned.
    pub fetched_bytes: u64,
    /// Samples decoded from the sources: duplicates, staleness markers and
    /// samples of other days included.
    pub samples_decoded: u64,
    /// Series with a row in some part.
    pub series: u64,
    pub float_rows: u64,
    pub histogram_rows: u64,
    /// Rows that hold only the marker of an hour with both kinds.
    pub mixed_rows: u64,
    /// Bytes of the encoded parts.
    pub encoded_bytes: u64,
}

/// The rollup of one day.
#[derive(Debug)]
pub struct BuiltRollupDay {
    /// The entry a manifest would list. Its parts are those of `parts`.
    pub day: RollupDay,
    /// Ascending by series id, no id in two of them. The caller stores them.
    pub parts: Vec<EncodedRollupPart>,
    pub cost: RollupBuildCost,
    /// Holds the bytes of `parts` against the budget until this is dropped.
    _charge: Vec<Reservation>,
}

/// The outcome of a build that met no error.
#[derive(Debug)]
pub enum RollupDayBuild {
    Built(Box<BuiltRollupDay>),
    /// The day has no rollup and its hours are read raw.
    NotBuilt {
        reason: RollupNotBuilt,
        cost: RollupBuildCost,
    },
}

/// Why a day has no rollup.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RollupNotBuilt {
    /// No snapshot entry overlaps the day.
    #[error("the day has no source")]
    NoSource,
    /// No sample of the day is left once the staleness markers are dropped.
    #[error("the day's sources hold no sample of it")]
    NoRows,
    /// An ingest hour between the lowest and the highest one the day's sources
    /// sit in, both included, is retired. A fold drops such a day from the
    /// manifest whatever its digests are, so building it would only have it
    /// dropped again.
    #[error("ingest hour {hour}, inside the range of the day's sources, is retired")]
    RetiredHour { hour: u32 },
    /// Decided from the entries' `object_size`, before the first GET.
    #[error("the sources hold {needed} bytes, above the ceiling of {ceiling}")]
    FetchCeiling { needed: u64, ceiling: u64 },
    /// A source holds a series whose samples are deltas. A query that selects
    /// the series is refused, so the whole day is.
    #[error("series {series_id:?} has value kind {}", kind.wire_name())]
    DeltaSeries {
        series_id: SeriesId,
        kind: ValueKind,
    },
    /// A count of a row does not fit the 4 bytes the format gives it.
    #[error("series {series_id:?} has a {field} of {value}, above 4 bytes")]
    CountOutOfRange {
        series_id: SeriesId,
        field: &'static str,
        value: u64,
    },
}

/// A failure of the build. Nothing was built.
#[derive(Debug, thiserror::Error)]
pub enum RollupBuildError {
    #[error("reading source {key:?}: {source}")]
    Store {
        key: String,
        #[source]
        source: StoreError,
    },
    /// The object names another tenant than the one the build is for. The
    /// caller counts it as an isolation breach.
    #[error("source {key:?} belongs to another tenant")]
    IsolationBreach { key: String },
    /// A source that does not open, does not decode, or is not the object its
    /// key names.
    #[error("source {key:?}: {source}")]
    Source {
        key: String,
        #[source]
        source: PostingsBuildError,
    },
    #[error("source {key:?} does not have the content hash of its snapshot entry")]
    ContentHashMismatch { key: String },
    /// The object breaks a bound its snapshot entry states.
    #[error("source {key:?} does not match the {field} of its snapshot entry")]
    EntryMismatch { key: String, field: &'static str },
    /// Two snapshot entries with one content hash name different writes, so
    /// they give one object's samples two priorities.
    #[error("two snapshot entries of content hash {content_hash} name different writes")]
    EntriesDisagree { content_hash: String },
    /// Two sources give one series id different labels.
    #[error("series {series_id:?} has two label sets")]
    LabelsDisagree { series_id: SeriesId },
    #[error("memory budget refused {} bytes ({} of {} reserved)", .0.requested, .0.reserved, .0.limit)]
    Memory(MemoryExhausted),
    #[error("merging series {series_id:?}: {source}")]
    Merge {
        series_id: SeriesId,
        #[source]
        source: SeriesMergeError,
    },
    #[error("hour rows of series {series_id:?}: {source}")]
    HourRow {
        series_id: SeriesId,
        #[source]
        source: HourRowError,
    },
    #[error("rollup format: {0}")]
    Format(#[from] RollupFormatError),
    /// An encoded part decoded to other content than was encoded.
    #[error("rollup part {key:?} does not decode to what was encoded")]
    RoundTrip { key: String },
}

/// What a caller of [`crate::Catalog::build_rollups`] can do about a build that
/// failed, without reading the error's text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RollupBuildFailure {
    /// The memory budget refused `requested` bytes, with `reserved` of `limit`
    /// held.
    Memory {
        requested: u64,
        reserved: u64,
        limit: u64,
    },
    /// The store did not return the source under `key`. `not_found` when it
    /// says there is no such object.
    Store { key: String, not_found: bool },
    /// The sources are corrupt, contradict their snapshot entries or each
    /// other, or are of a format this build does not read. `key` is `None` when
    /// it takes more than one source to see it.
    Source { key: Option<String> },
    /// The object under `key` names another tenant.
    ForeignTenant { key: String },
    /// None of the above: a snapshot entry or a rollup part breaks the format, a
    /// part did not decode to what was encoded, or the build task ended early.
    Other,
}

impl RollupBuildError {
    pub(crate) fn failure(&self) -> RollupBuildFailure {
        match self {
            Self::Memory(refused) => RollupBuildFailure::Memory {
                requested: refused.requested,
                reserved: refused.reserved,
                limit: refused.limit,
            },
            Self::Store { key, source } => RollupBuildFailure::Store {
                key: key.clone(),
                not_found: matches!(source, StoreError::NotFound),
            },
            Self::Source { key, .. }
            | Self::ContentHashMismatch { key }
            | Self::EntryMismatch { key, .. } => RollupBuildFailure::Source {
                key: Some(key.clone()),
            },
            Self::EntriesDisagree { .. }
            | Self::LabelsDisagree { .. }
            | Self::Merge { .. }
            | Self::HourRow { .. } => RollupBuildFailure::Source { key: None },
            Self::IsolationBreach { key } => RollupBuildFailure::ForeignTenant { key: key.clone() },
            Self::Format(_) | Self::RoundTrip { .. } => RollupBuildFailure::Other,
        }
    }
}

impl From<MemoryExhausted> for RollupBuildError {
    fn from(refused: MemoryExhausted) -> Self {
        RollupBuildError::Memory(refused)
    }
}

/// Why a step of the build ended early.
enum Stop {
    NotBuilt(RollupNotBuilt),
    Failed(RollupBuildError),
}

impl<E: Into<RollupBuildError>> From<E> for Stop {
    fn from(error: E) -> Self {
        Stop::Failed(error.into())
    }
}

impl From<RollupNotBuilt> for Stop {
    fn from(reason: RollupNotBuilt) -> Self {
        Stop::NotBuilt(reason)
    }
}

/// Computes the rollup parts of UTC event day `day` (unix days) of `tenant`'s
/// metrics from the segments that hold it. Writes nothing.
///
/// `parts` is every snapshot part one HEAD names, each with that HEAD's
/// reference to it, as [`rollup_day_sources`](crate::rollup_day_sources) takes
/// them. The sources, the digests of the returned [`RollupDay`] and its
/// ingest-hour range all come from one pass over it by that function's rule.
///
/// **Result.** The parts, or the reason the day has none, or an error. Each
/// row is what [`hour_row`](ravel_promql::hour_stats::hour_row) gives for the
/// samples a query of the same objects evaluates: the runs of a series from
/// every source go through
/// [`merge_series`](ravel_promql::series_merge::merge_series) with the
/// priorities the query engine reads, samples of other days are dropped after
/// the merge, and staleness markers after that. An hour with no sample left has
/// no row and a series with no row is in no part. The same sources give the
/// same bytes, whatever the order of `parts`.
///
/// **Preconditions.** The function cannot check them, and a rollup built
/// without them can answer wrongly or go stale at once. The caller checks that
/// - no erasure request pending for the tenant covers the day, where a request
///   is pending for as long as its `.dreq` is listed,
/// - the day is settled, so no late sample is still to be folded, and
/// - `sys/compat` lets this build write rollup objects.
///
/// **Exemplars** of the sources are not read and are not part of a rollup.
///
/// **Memory**, charged to `budget`, whose refusal is
/// [`RollupBuildError::Memory`]. The peak is about
///
/// ```text
///   object bytes of all sources
/// + held catalogs: per series and source its runs and packed provenance,
///   per series its labels
/// + the larger of
///     one object's catalog decode: its catalog sections decompressed, its
///       entries, 32 bytes for each sample with a provenance of its own (96
///       in the frame being decoded when the catalog is chunked), and 128 more
///       for each sample of the longest run that has one
///     one series, its pages decompressed: at most 80 bytes for each float
///       sample decoded, 128 with provenance; for a histogram series twice
///       the heap of its samples and five structs for each
///     + the open part: its rows up to four times and its encoding twice, the
///       check below included
/// + the parts already encoded
/// ```
///
/// Packed provenance is four integer columns in the codecs the object uses,
/// without the object's section compression. No more than one series' samples
/// are decoded at a time. A decoded catalog's entries, what is held of them and
/// a series' new rows are charged right after they are allocated, the other
/// terms before. The lists of source hashes, 32 bytes for each source and event
/// hour, are not charged.
///
/// **Check.** Each part is decoded again and compared with what was encoded,
/// and a difference is an error. It costs one decode of the part and holds a
/// second copy of its rows meanwhile.
///
/// **Where to run it.** The decoding and merging run on the calling task between
/// the GETs and do not yield, so the caller must not await this on a runtime
/// that serves requests. All source objects are held at once, up to
/// `max_fetched_bytes`, and what a build holds is refused to every other user of
/// `budget`: pass a budget of its own, or a ceiling well below the shared limit.
pub async fn build_rollup_day<'a>(
    store: &dyn ObjectStoreBackend,
    budget: &Arc<MemoryBudget>,
    tenant: &TenantHash,
    day: u32,
    parts: impl IntoIterator<Item = (&'a SnapshotPartRef, &'a [SnapshotEntry])>,
    limits: RollupBuildLimits,
) -> Result<RollupDayBuild, RollupBuildError> {
    let mut cost = RollupBuildCost::default();
    build_rollup_day_costed(store, budget, tenant, day, parts, limits, &mut cost).await
}

/// [`build_rollup_day`], which leaves what it did in `cost` when it fails too.
pub(crate) async fn build_rollup_day_costed<'a>(
    store: &dyn ObjectStoreBackend,
    budget: &Arc<MemoryBudget>,
    tenant: &TenantHash,
    day: u32,
    parts: impl IntoIterator<Item = (&'a SnapshotPartRef, &'a [SnapshotEntry])>,
    limits: RollupBuildLimits,
    cost: &mut RollupBuildCost,
) -> Result<RollupDayBuild, RollupBuildError> {
    let chosen = select_day_sources(day, parts)?;
    let built = build(store, budget, tenant, day, chosen, limits, cost).await;
    let cost = *cost;
    match built {
        Ok((day, parts, charge)) => Ok(RollupDayBuild::Built(Box::new(BuiltRollupDay {
            day,
            parts,
            cost,
            _charge: charge,
        }))),
        Err(Stop::NotBuilt(reason)) => Ok(RollupDayBuild::NotBuilt { reason, cost }),
        Err(Stop::Failed(error)) => Err(error),
    }
}

/// The entries sorted by content hash, each hash once, so the order the caller
/// gives them in reaches neither the bytes nor the cost.
fn distinct_sources(
    mut entries: Vec<&SnapshotEntry>,
) -> Result<Vec<&SnapshotEntry>, RollupBuildError> {
    entries.sort_by(|a, b| {
        let key = |e: &SnapshotEntry| (e.level, e.shard, e.ingest_hour_bucket, e.writer_epoch);
        (&a.content_hash, key(a), &a.writer_id).cmp(&(&b.content_hash, key(b), &b.writer_id))
    });
    // What an L0 object's samples are ranked by comes from its entry. Those of
    // a compacted object come from the object, so its entry does not matter.
    let write = |e: &SnapshotEntry| {
        (e.level == 0).then(|| {
            (
                (e.created_unix_ns, e.writer_epoch, e.writer_seq),
                (e.shard, e.writer_id.clone()),
            )
        })
    };
    if let Some(pair) = entries.windows(2).find(|pair| {
        pair[0].content_hash == pair[1].content_hash && write(pair[0]) != write(pair[1])
    }) {
        return Err(RollupBuildError::EntriesDisagree {
            content_hash: hex::encode(&pair[0].content_hash),
        });
    }
    entries.dedup_by(|a, b| a.content_hash == b.content_hash);
    Ok(entries)
}

#[allow(clippy::too_many_arguments)]
async fn build(
    store: &dyn ObjectStoreBackend,
    budget: &Arc<MemoryBudget>,
    tenant: &TenantHash,
    day: u32,
    chosen: DaySources<'_>,
    limits: RollupBuildLimits,
    cost: &mut RollupBuildCost,
) -> Result<(RollupDay, Vec<EncodedRollupPart>, Vec<Reservation>), Stop> {
    let DaySources {
        hours,
        entries,
        retired_hours,
    } = chosen;
    let ingest_hours = || entries.iter().map(|e| e.ingest_hour_bucket);
    let (Some(min_ingest_hour), Some(max_ingest_hour)) =
        (ingest_hours().min(), ingest_hours().max())
    else {
        return Err(RollupNotBuilt::NoSource.into());
    };
    let retired = retired_hours
        .into_iter()
        .filter(|hour| (min_ingest_hour..=max_ingest_hour).contains(hour))
        .min();
    if let Some(hour) = retired {
        return Err(RollupNotBuilt::RetiredHour { hour }.into());
    }
    let mut coverage_digests = [[0; 32]; ROLLUP_HOURS_PER_DAY];
    for (hour, (digest, sources)) in coverage_digests.iter_mut().zip(&hours).enumerate() {
        *digest = rollup_coverage_digest(sources)
            .ok_or(RollupFormatError::SourcesNotAscending { hour })?;
    }

    let entries = distinct_sources(entries)?;
    let needed = entries
        .iter()
        .fold(0u64, |sum, e| sum.saturating_add(e.object_size));
    if needed > limits.max_fetched_bytes {
        return Err(RollupNotBuilt::FetchCeiling {
            needed,
            ceiling: limits.max_fetched_bytes,
        }
        .into());
    }

    let mut labels = SeriesLabels::default();
    let mut sources = Vec::with_capacity(entries.len());
    for entry in entries {
        sources.push(HeldSource::fetch(store, budget, tenant, entry, &mut labels, cost).await?);
    }

    let mut writer = PartWriter::new(
        budget,
        RollupPart {
            tenant_hash: tenant.0,
            day,
            min_ingest_hour,
            max_ingest_hour,
            hour_sources: hours.to_vec(),
            series: Vec::new(),
        },
        limits.max_part_bytes,
    );
    // The next series of each source; the smallest id is the next to build.
    let mut next: BinaryHeap<Reverse<(SeriesId, usize)>> = sources
        .iter()
        .enumerate()
        .filter_map(|(at, source)| Some(Reverse((source.next_series_id()?, at))))
        .collect();
    while let Some(&Reverse((series_id, _))) = next.peek() {
        let mut held = Vec::new();
        while let Some(&Reverse((id, at))) = next.peek().filter(|n| n.0.0 == series_id) {
            next.pop();
            held.extend(sources[at].take_series(id).map(|series| (at, series)));
            next.extend(sources[at].next_series_id().map(|id| Reverse((id, at))));
        }

        let Some(labels) = held.first().map(|(_, series)| Arc::clone(&series.labels)) else {
            continue;
        };
        let mut _charge = Vec::with_capacity(held.len());
        for (at, series) in &held {
            _charge.push(budget.reserve(sources[*at].decode_bytes(series)?)?);
        }
        let mut runs = Vec::new();
        for (at, series) in held {
            sources[at].decode_series(series, &mut runs, cost)?;
        }
        let merged =
            merge_series(runs).map_err(|source| RollupBuildError::Merge { series_id, source })?;
        let hours = day_rows(day, &merged)
            .map_err(|source| RollupBuildError::HourRow { series_id, source })?;
        if hours.iter().any(Option::is_some) {
            let series = RollupSeries {
                series_id,
                labels: LabelSet::clone(&labels),
            };
            writer.push(RollupSeriesRows { series, hours }, cost)?;
        }
    }
    drop(sources);

    let (parts, charge) = writer.finish(cost)?;
    if parts.is_empty() {
        return Err(RollupNotBuilt::NoRows.into());
    }
    let part_refs: Vec<RollupPartRef> = parts.iter().map(|part| part.part_ref.clone()).collect();
    let day = RollupDay {
        day,
        coverage_digests,
        min_ingest_hour,
        max_ingest_hour,
        parts: part_refs,
    };
    Ok((day, parts, charge))
}

/// The labels of every series in the sources, shared between the sources that
/// hold it.
#[derive(Default)]
struct SeriesLabels(HashMap<SeriesId, Arc<LabelSet>>);

impl SeriesLabels {
    /// The shared copy of `labels`, and whether this call made it.
    fn share(
        &mut self,
        series_id: SeriesId,
        labels: LabelSet,
    ) -> Result<(Arc<LabelSet>, bool), RollupBuildError> {
        match self.0.get(&series_id) {
            Some(known) if **known == labels => Ok((Arc::clone(known), false)),
            Some(_) => Err(RollupBuildError::LabelsDisagree { series_id }),
            None => {
                let labels = Arc::new(labels);
                self.0.insert(series_id, Arc::clone(&labels));
                Ok((labels, true))
            }
        }
    }
}

/// Heap bytes of a label set.
fn label_bytes(labels: &LabelSet) -> u64 {
    labels
        .iter()
        .map(|label| (size_of_val(label) + label.name.len() + label.value.len()) as u64)
        .sum()
}
