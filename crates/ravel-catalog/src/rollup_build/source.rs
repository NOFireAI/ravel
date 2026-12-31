//! One source object of a rollup build: its fetch and checks, the part of its
//! catalog the build keeps, and the decode of one series' runs.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use ravel_codec::encoding::{Enc, decode_i64, encode_i64};
use ravel_memory::{MemoryBudget, Reservation};
use ravel_object_store::ObjectStoreBackend;
use ravel_promql::HistogramSample as FloatHistogramSample;
use ravel_promql::series_merge::{RunValues, SourceRun};
use ravel_proto::catalog::v1::SnapshotEntry;
use ravel_segment::merge::RunPriorities;
use ravel_segment::{
    Footer, HistogramSample, PlannedRunRange, ReaderLimits, RunEntry, SampleProvenance,
    SegmentError, SeriesEntryV4, ValueKind, decode_catalog_v5_charged, decode_run_histogram_pages,
    decode_run_pages_soa, hist_page_heap_bound, page_payload_len, plan_ranges_v4,
};
use ravel_types::{LabelSet, SeriesId, Signal, TenantHash};

use super::{RollupBuildCost, RollupBuildError, RollupNotBuilt, SeriesLabels, Stop, label_bytes};
use crate::BudgetCatalogCharge;
use crate::fold::{PostingsBuildError, fetch_segment_at, segment_object_identity};

/// The kinds of the sections a catalog decode decompresses: LABEL_DICT,
/// SERIES_IDS, SERIES_META, SERIES_IDX and SERIES_META_CHUNKS
/// (docs/segment-format.md).
const CATALOG_SECTIONS: [u32; 5] = [1, 5, 6, 8, 9];

/// Bytes one float sample takes at most while its series is built: 16 decoded,
/// 48 in the merged samples (their buffer grows by doubling, and its old half
/// is alive during the copy), and 16 in the hour without markers.
const FLOAT_SAMPLE_BYTES: u64 = 80;

/// What a provenance of its own adds to a sample: the decoded key, and the two
/// columns' worth of buffer the unpacking holds beside it.
const PROVENANCE_SAMPLE_BYTES: u64 = size_of::<SampleProvenance>() as u64 + 2 * 8;

/// Bytes [`PackedProvenance::pack`] holds per sample at most: the column's
/// copy, 8, and what `encode_i64` keeps of its candidates, at most 11 bytes a
/// value each, in buffers that grow by doubling.
const PACK_SAMPLE_BYTES: u64 = 128;

/// A source object held whole, with what its series' decode needs of its
/// catalog.
pub(super) struct HeldSource {
    key: String,
    data: Bytes,
    /// `(created_unix_ns, writer_epoch, writer_seq)` of the commit record of
    /// an L0 object, as its snapshot entry carries them. `None` for a
    /// compacted object, whose runs each have their own.
    commit: Option<(i64, u64, u64)>,
    /// The series not built yet, ascending by id.
    series: VecDeque<HeldSeries>,
    _charge: [Reservation; 2],
}

/// One series of a source.
pub(super) struct HeldSeries {
    series_id: SeriesId,
    pub(super) labels: Arc<LabelSet>,
    kind: ValueKind,
    runs: Box<[HeldRun]>,
}

struct HeldRun {
    run: RunEntry,
    /// Ranges of the object.
    timestamps: Range<usize>,
    values: Range<usize>,
    provenance: Option<PackedProvenance>,
}

/// A run's per-sample provenance as four integer columns, the way the object
/// stores it. Decoded it takes 32 bytes a sample, twice the sample.
struct PackedProvenance {
    samples: usize,
    columns: [(Enc, Box<[u8]>); 4],
}

impl PackedProvenance {
    fn pack(column: &[SampleProvenance]) -> Self {
        let pack = |value: fn(&SampleProvenance) -> i64| {
            let values: Vec<i64> = column.iter().map(value).collect();
            let (enc, bytes) = encode_i64(&values);
            (enc, bytes.into_boxed_slice())
        };
        PackedProvenance {
            samples: column.len(),
            columns: [
                pack(|p| p.created_unix_ns),
                pack(|p| p.writer_epoch as i64),
                pack(|p| p.writer_seq as i64),
                pack(|p| i64::from(p.in_page_index)),
            ],
        }
    }

    fn bytes(&self) -> u64 {
        self.columns.iter().map(|(_, b)| b.len() as u64).sum()
    }

    fn unpack_into(&self, out: &mut Vec<SampleProvenance>) -> Result<(), SegmentError> {
        let start = out.len();
        for (column, (enc, bytes)) in self.columns.iter().enumerate() {
            let values = decode_i64(*enc, bytes, self.samples)
                .map_err(|e| SegmentError::ProvenanceColumnCodec(e.to_string()))?;
            if column == 0 {
                out.extend(values.iter().map(|&created_unix_ns| SampleProvenance {
                    created_unix_ns,
                    writer_epoch: 0,
                    writer_seq: 0,
                    in_page_index: 0,
                }));
                continue;
            }
            for (key, &value) in out[start..].iter_mut().zip(&values) {
                match column {
                    1 => key.writer_epoch = value as u64,
                    2 => key.writer_seq = value as u64,
                    _ => {
                        key.in_page_index =
                            u32::try_from(value).map_err(|_| SegmentError::FieldOverflow)?;
                    }
                }
            }
        }
        Ok(())
    }
}

fn is_foreign_tenant(error: &PostingsBuildError) -> bool {
    matches!(
        error,
        PostingsBuildError::Segment(SegmentError::IdentityMismatch("tenant_hash"))
    )
}

fn segment_error(key: &str, source: SegmentError) -> RollupBuildError {
    RollupBuildError::Source {
        key: key.to_string(),
        source: source.into(),
    }
}

/// The bytes a catalog decode decompresses.
fn catalog_section_bytes(footer: &Footer) -> u64 {
    footer
        .sections
        .iter()
        .filter(|section| CATALOG_SECTIONS.contains(&section.kind))
        .fold(0, |sum, s| sum.saturating_add(s.uncompressed_len))
}

impl HeldSource {
    /// GETs `entry`'s object once and checks it: the identity in its footer,
    /// its content hash, its size, that no run leaves the entry's event-time
    /// bounds (which decide what days the entry is a source of), and that no
    /// series is of a delta kind.
    pub(super) async fn fetch(
        store: &dyn ObjectStoreBackend,
        budget: &Arc<MemoryBudget>,
        tenant: &TenantHash,
        entry: &SnapshotEntry,
        labels: &mut SeriesLabels,
        cost: &mut RollupBuildCost,
    ) -> Result<HeldSource, Stop> {
        // An entry that gives no key has only its content hash to name it by.
        let (key, expected) =
            segment_object_identity(tenant, Signal::Metrics, entry).map_err(|source| {
                RollupBuildError::Source {
                    key: format!("content hash {}", hex::encode(&entry.content_hash)),
                    source,
                }
            })?;
        let object = budget.reserve(entry.object_size)?;
        cost.gets += 1;
        let (data, location) =
            fetch_segment_at(store, &key, &expected)
                .await
                .map_err(|source| match source {
                    PostingsBuildError::Store(source) => RollupBuildError::Store {
                        key: key.clone(),
                        source,
                    },
                    source if is_foreign_tenant(&source) => {
                        RollupBuildError::IsolationBreach { key: key.clone() }
                    }
                    source => RollupBuildError::Source {
                        key: key.clone(),
                        source,
                    },
                })?;
        cost.fetched_bytes += data.len() as u64;
        if data.len() as u64 != entry.object_size {
            let field = "object size";
            return Err(RollupBuildError::EntryMismatch { key, field }.into());
        }
        if blake3::hash(&data).as_bytes()[..] != entry.content_hash {
            return Err(RollupBuildError::ContentHashMismatch { key }.into());
        }

        let sections = budget.reserve(catalog_section_bytes(&location.footer))?;
        let mut provenance = BudgetCatalogCharge::new(budget);
        let decoded = decode_catalog_v5_charged(
            &location.footer,
            location.version,
            &data,
            ReaderLimits::default(),
            &mut provenance,
        );
        let catalog = match (decoded, provenance.refused()) {
            (Ok(catalog), _) => catalog,
            (Err(_), Some(refused)) => return Err((*refused).into()),
            (Err(source), None) => return Err(segment_error(&key, source).into()),
        };
        drop(sections);
        // The decoded catalog, and the held form that replaces it below.
        let decoded_bytes = catalog.iter().map(decoded_entry_bytes).sum();
        let _decoded = budget.reserve(decoded_bytes)?;
        let packed_samples = catalog
            .iter()
            .flat_map(|series| series.per_sample_provenance.iter().flatten())
            .map(|column| column.len() as u64)
            .max();
        let _packing = budget.reserve(packed_samples.unwrap_or(0) * PACK_SAMPLE_BYTES)?;

        if let Some(delta) = catalog.iter().find(|s| s.entry.value_kind.is_delta()) {
            return Err(RollupNotBuilt::DeltaSeries {
                series_id: delta.entry.series_id,
                kind: delta.entry.value_kind,
            }
            .into());
        }
        let runs = || catalog.iter().flat_map(|series| &series.runs);
        if runs().any(|run| {
            run.sample_count > 0
                && (run.min_ts_ns < entry.min_event_ts_ns || run.max_ts_ns > entry.max_event_ts_ns)
        }) {
            let field = "event-time bounds";
            return Err(RollupBuildError::EntryMismatch { key, field }.into());
        }
        let planned = plan_ranges_v4(&location.footer, &catalog.iter().collect::<Vec<_>>())
            .map_err(|source| segment_error(&key, source))?;
        let mut planned = planned.into_iter();
        let mut held_bytes = 0;
        let mut series = VecDeque::with_capacity(catalog.len());
        for decoded in catalog {
            let new_label_bytes = label_bytes(&decoded.entry.labels);
            let (shared, new) = labels.share(decoded.entry.series_id, decoded.entry.labels)?;
            if new {
                held_bytes += new_label_bytes + SHARED_LABELS_BYTES;
            }
            let mut columns = decoded.per_sample_provenance.into_iter();
            let mut runs = Vec::with_capacity(decoded.runs.len());
            for (run, plan) in decoded.runs.into_iter().zip(planned.by_ref()) {
                let held = HeldRun::new(run, plan, columns.next().flatten())
                    .map_err(|source| segment_error(&key, source))?;
                let packed = held.provenance.as_ref().map_or(0, PackedProvenance::bytes);
                held_bytes += size_of::<HeldRun>() as u64 + packed;
                runs.push(held);
            }
            held_bytes += size_of::<HeldSeries>() as u64;
            series.push_back(HeldSeries {
                series_id: decoded.entry.series_id,
                labels: shared,
                kind: decoded.entry.value_kind,
                runs: runs.into_boxed_slice(),
            });
        }
        let held = budget.reserve(held_bytes)?;
        Ok(HeldSource {
            key,
            data,
            commit: (entry.level == 0).then_some((
                entry.created_unix_ns,
                entry.writer_epoch,
                entry.writer_seq,
            )),
            series,
            _charge: [object, held],
        })
    }

    pub(super) fn next_series_id(&self) -> Option<SeriesId> {
        self.series.front().map(|series| series.series_id)
    }

    /// The next series, when it is `series_id`.
    pub(super) fn take_series(&mut self, series_id: SeriesId) -> Option<HeldSeries> {
        self.series
            .pop_front_if(|series| series.series_id == series_id)
    }

    fn page(&self, range: &Range<usize>) -> Result<&[u8], SegmentError> {
        self.data
            .get(range.clone())
            .ok_or(SegmentError::SectionOutOfBounds)
    }

    /// An upper bound on the bytes decoding and merging `series` takes, from
    /// the runs' sample counts and the pages' headers.
    pub(super) fn decode_bytes(&self, series: &HeldSeries) -> Result<u64, RollupBuildError> {
        let bytes = |run: &HeldRun| -> Result<u64, SegmentError> {
            let samples = u64::from(run.run.sample_count);
            let values = page_payload_len(self.page(&run.values)?)?;
            let payloads = page_payload_len(self.page(&run.timestamps)?)?.saturating_add(values);
            let decoded = if series.kind.is_histogram() {
                // Storage form decoded and merged, then the merged one beside
                // the evaluator's form.
                let structs = 4 * size_of::<HistogramSample>() + size_of::<FloatHistogramSample>();
                hist_page_heap_bound(values, run.run.sample_count)
                    .saturating_mul(2)
                    .saturating_add(samples * structs as u64)
            } else {
                samples * FLOAT_SAMPLE_BYTES
            };
            let provenance = run
                .provenance
                .as_ref()
                .map_or(0, |_| samples * PROVENANCE_SAMPLE_BYTES);
            Ok(decoded.saturating_add(provenance).saturating_add(payloads))
        };
        series.runs.iter().try_fold(0u64, |sum, run| {
            let run = bytes(run).map_err(|source| segment_error(&self.key, source))?;
            Ok(sum.saturating_add(run))
        })
    }

    /// Decodes `series` into the runs [`merge_series`] takes, whole: every
    /// sample's position in its run is part of its rank.
    ///
    /// [`merge_series`]: ravel_promql::series_merge::merge_series
    pub(super) fn decode_series(
        &self,
        series: HeldSeries,
        out: &mut Vec<SourceRun>,
        cost: &mut RollupBuildCost,
    ) -> Result<(), RollupBuildError> {
        // The query engine reads an L0 object's runs of a series as one run and
        // a compacted object's each on its own.
        let unit = match self.commit {
            Some(_) => series.runs.len().max(1),
            None => 1,
        };
        for runs in series.runs.chunks(unit) {
            let run = self
                .decode_unit(&series, runs)
                .map_err(|source| segment_error(&self.key, source))?;
            cost.samples_decoded += run.timestamps.len() as u64;
            out.push(run);
        }
        Ok(())
    }

    fn decode_unit(
        &self,
        series: &HeldSeries,
        runs: &[HeldRun],
    ) -> Result<SourceRun, SegmentError> {
        let samples = runs.iter().map(|run| run.run.sample_count as usize).sum();
        let limits = ReaderLimits::default();
        let id = &series.series_id;
        let mut timestamps = Vec::with_capacity(samples);
        let values = if series.kind.is_histogram() {
            let mut values = Vec::with_capacity(samples);
            for run in runs {
                let (ts, hist) = (self.page(&run.timestamps)?, self.page(&run.values)?);
                for sample in decode_run_histogram_pages(id, &run.run, ts, hist, limits)? {
                    timestamps.push(sample.ts_ns);
                    values.push(sample.value);
                }
            }
            RunValues::Histogram(values)
        } else {
            let mut values = Vec::with_capacity(samples);
            let mut scratch = Vec::new();
            for run in runs {
                decode_run_pages_soa(
                    id,
                    &run.run,
                    self.page(&run.timestamps)?,
                    self.page(&run.values)?,
                    limits,
                    &mut scratch,
                    &mut timestamps,
                    &mut values,
                )?;
            }
            RunValues::Scalar(values)
        };
        Ok(SourceRun {
            kind: series.kind,
            timestamps,
            values,
            priorities: self.priorities(runs)?,
        })
    }

    /// The rank of the samples of `runs`, which are read as one run: their own
    /// provenance where every one of them has a column, otherwise the commit
    /// record's values for an L0 object and the run's own entry for a
    /// compacted one.
    fn priorities(&self, runs: &[HeldRun]) -> Result<RunPriorities, SegmentError> {
        let columns: Option<Vec<&PackedProvenance>> =
            runs.iter().map(|run| run.provenance.as_ref()).collect();
        if let Some(columns) = columns {
            let mut keys = Vec::with_capacity(columns.iter().map(|c| c.samples).sum());
            for column in columns {
                column.unpack_into(&mut keys)?;
            }
            return Ok(RunPriorities::PerSample(keys));
        }
        let own = |run: &HeldRun| {
            let run = &run.run;
            (run.created_unix_ns, run.writer_epoch, run.writer_seq)
        };
        self.commit
            .or_else(|| runs.first().map(own))
            .map(RunPriorities::RunWide)
            .ok_or(SegmentError::SectionOutOfBounds)
    }
}

/// Bytes one series adds to the shared labels beside the labels: the map slot
/// at its lowest load, twice while the map grows, and the allocation's counts.
const SHARED_LABELS_BYTES: u64 =
    (3 * size_of::<(SeriesId, Arc<LabelSet>)>() + size_of::<LabelSet>() + 16) as u64;

fn decoded_entry_bytes(series: &SeriesEntryV4) -> u64 {
    let runs = series.runs.len()
        * (size_of::<RunEntry>() + size_of::<PlannedRunRange>() + size_of::<HeldRun>());
    let columns = size_of_val(series.per_sample_provenance.as_slice());
    let entry = size_of::<SeriesEntryV4>() + size_of::<HeldSeries>();
    (runs + columns + entry) as u64 + label_bytes(&series.entry.labels)
}

impl HeldRun {
    fn new(
        run: RunEntry,
        plan: PlannedRunRange,
        provenance: Option<Vec<SampleProvenance>>,
    ) -> Result<Self, SegmentError> {
        let range = |(offset, len): (u64, u64)| {
            let start = usize::try_from(offset).ok()?;
            Some(start..start.checked_add(usize::try_from(len).ok()?)?)
        };
        // A planned run has a value range or a histogram range, never both.
        let values = if plan.hist_range.1 > 0 {
            plan.hist_range
        } else {
            plan.val_range
        };
        Ok(HeldRun {
            run,
            timestamps: range(plan.ts_range).ok_or(SegmentError::SectionOutOfBounds)?,
            values: range(values).ok_or(SegmentError::SectionOutOfBounds)?,
            provenance: provenance.as_deref().map(PackedProvenance::pack),
        })
    }
}
