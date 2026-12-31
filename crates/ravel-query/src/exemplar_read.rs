//! The exemplar read: one RSEG object's `EXEMPLARS` section (ADR-0047) joined
//! to the object's series catalog.
//!
//! `GET /api/v1/query_exemplars` and the SQL `exemplars` table both read
//! through [`ExemplarReader::read_segment`], so identity verification, series
//! selection, the selective-erasure filter and request accounting are one
//! implementation for the two surfaces.
//!
//! The read is one whole-object GET per segment. It is issued directly against
//! the store, not through the read cache. An object with no `EXEMPLARS`
//! section costs that GET and a footer parse, and nothing is decoded.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use ravel_catalog::{BudgetCatalogCharge, SegmentRef, tallied_get};
use ravel_cpu_gate::{JobSize, ReadGate, ReadSite};
use ravel_memory::{MemoryBudget, Reservation};
use ravel_object_store::get_latency::{GetPhase, InGetPhase};
use ravel_object_store::{GetRange, ObjectStoreBackend, StoreError};
use ravel_promql::{LabelMatcher, matches_series};
use ravel_segment::{
    ExemplarRecord, Footer, FooterLocation, ReaderLimits, SegmentError, decode_catalog_v5_charged,
    decode_exemplars_section, open_from_full,
};
use ravel_types::accounting::{AccountedOp, QueryAccounting};
use ravel_types::{LabelSet, SeriesId, TenantHash};

use crate::erasure::ErasurePredicate;
use crate::fetcher::{
    FetchError, SECTION_LABEL_DICT, content_hash_matches, corrupt, gate_failed, run_decode_inline,
    run_gate_job, verify_segment_identity, whole_object_catalog_decode_len,
};
use crate::limiter::GetLimiter;

/// The `EXEMPLARS` section kind (docs/segment-format.md). `ravel-segment`'s
/// own constant is crate-private.
const SECTION_EXEMPLARS: u32 = 10;

/// Which exemplars of a segment a read returns.
#[derive(Debug, Clone)]
pub struct ExemplarSelection {
    /// Series selectors, combined as a union: a series is selected when every
    /// matcher of any one set matches it. One empty set selects every series;
    /// no set at all selects none.
    pub matcher_sets: Vec<Vec<LabelMatcher>>,
    /// When set, a selected series must also be one of these.
    pub series_ids: Option<Vec<SeriesId>>,
    /// Pending selective-erasure predicates (ADR-0064 decision 1).
    pub erasure: Vec<ErasurePredicate>,
    /// Inclusive bounds on the exemplar's own timestamp.
    pub start_ns: i64,
    pub end_ns: i64,
}

impl ExemplarSelection {
    fn selects(&self, series_id: SeriesId, labels: &LabelSet) -> bool {
        self.matcher_sets
            .iter()
            .any(|matchers| matches_series(matchers, labels))
            && self
                .series_ids
                .as_ref()
                .is_none_or(|ids| ids.contains(&series_id))
    }
}

/// Whether an exemplar owned by `labels` at `ts_ns` is erased by any pending
/// predicate: the predicate's conjunction matches the series labels and, when
/// it is windowed, `ts_ns` falls in its half-open window.
pub fn is_erased_exemplar(labels: &LabelSet, ts_ns: i64, preds: &[ErasurePredicate]) -> bool {
    preds
        .iter()
        .any(|p| p.matches_labels(labels) && (!p.has_window() || p.ts_in_window(ts_ns)))
}

/// An exemplar's full stored identity: series id, timestamp, trace id, span
/// id, value bit pattern, and attributes verbatim (order and duplicate names
/// included). During ADR-0018's overlap window a snapshot can hold an L1 part
/// and its inputs, whose copies are equal under this key. Records that differ
/// in any one field are distinct exemplars.
pub type ExemplarDedupKey = (SeriesId, i64, [u8; 16], [u8; 8], u64, Vec<(String, String)>);

/// The [`ExemplarDedupKey`] of `record`, owned by `series_id`.
pub fn exemplar_dedup_key(series_id: SeriesId, record: &ExemplarRecord) -> ExemplarDedupKey {
    (
        series_id,
        record.ts_ns,
        record.trace_id,
        record.span_id,
        record.value.to_bits(),
        record.attrs.clone(),
    )
}

/// The exemplars one segment contributes to a read, in stored order.
#[derive(Debug, Default)]
pub struct SegmentExemplars {
    /// The series that own at least one entry of `records`.
    pub series: Vec<(SeriesId, LabelSet)>,
    /// Each exemplar with the index in `series` of the series that owns it.
    pub records: Vec<(usize, ExemplarRecord)>,
}

/// Reads exemplars out of RSEG objects. Cheap to clone: every field is shared.
#[derive(Clone)]
pub struct ExemplarReader {
    store: Arc<dyn ObjectStoreBackend>,
    get_limiter: Arc<GetLimiter>,
    memory_budget: Arc<MemoryBudget>,
    read_gate: Option<Arc<ReadGate>>,
    limits: ReaderLimits,
    reserve_buffers: bool,
    typed_version_refusals: bool,
}

impl ExemplarReader {
    /// A reader over `store`. `get_limiter` bounds its GETs together with
    /// every other holder's, and the per-sample provenance a catalog decode
    /// materializes is charged to `memory_budget`.
    pub fn new(
        store: Arc<dyn ObjectStoreBackend>,
        get_limiter: Arc<GetLimiter>,
        memory_budget: Arc<MemoryBudget>,
    ) -> Self {
        ExemplarReader {
            store,
            get_limiter,
            memory_budget,
            read_gate: None,
            limits: ReaderLimits::default(),
            reserve_buffers: false,
            typed_version_refusals: false,
        }
    }

    /// Runs each segment's section decodes on `gate` as one
    /// [`ReadSite::SegmentSection`] job. `None` decodes on the calling task.
    #[must_use]
    pub fn with_read_gate(mut self, gate: Option<Arc<ReadGate>>) -> Self {
        self.read_gate = gate;
        self
    }

    /// Also reserves the object's bytes before its GET and the declared
    /// section lengths before their decode, refusing with
    /// [`FetchError::FetchMemoryExhausted`].
    #[must_use]
    pub fn with_buffer_reservations(mut self) -> Self {
        self.reserve_buffers = true;
        self
    }

    /// Refuses an object whose trailer declares a version outside this build's
    /// window as the `samples` read does: [`FetchError::UnsupportedVersion`]
    /// when its bytes match the recorded content hash and
    /// [`FetchError::ContentHashMismatch`] when they do not. Without this it is
    /// [`FetchError::Corrupt`], which is what the endpoint answers.
    #[must_use]
    pub fn with_typed_version_refusals(mut self) -> Self {
        self.typed_version_refusals = true;
        self
    }

    /// The error for an object of `seg` that did not open.
    fn open_refused(&self, seg: &SegmentRef, object: &Bytes, source: SegmentError) -> FetchError {
        let key = seg.data_object_key.as_str();
        match source {
            SegmentError::UnsupportedVersion(version) if self.typed_version_refusals => {
                let key = key.to_string();
                if content_hash_matches(seg, object) {
                    FetchError::UnsupportedVersion {
                        key,
                        version: u32::from(version),
                    }
                } else {
                    FetchError::ContentHashMismatch { key, version }
                }
            }
            source => corrupt(key, source),
        }
    }

    fn reserve(&self, bytes: u64) -> Result<Option<Reservation>, FetchError> {
        if !self.reserve_buffers {
            return Ok(None);
        }
        self.memory_budget
            .reserve(bytes)
            .map(Some)
            .map_err(memory_refused)
    }

    /// The exemplars of `seg` that `selection` keeps.
    ///
    /// The GET, its bytes, the opened segment, the selected series and the
    /// decoded section's bytes are recorded on `accounting`. The request is
    /// recorded before the store call, so a store that refuses calls by
    /// reading the same accounting sees this one. A vanished object is
    /// [`FetchError::Store`] over [`StoreError::NotFound`], which callers use
    /// to resolve a fresh snapshot.
    pub async fn read_segment(
        &self,
        tenant_hash: TenantHash,
        seg: &SegmentRef,
        selection: &Arc<ExemplarSelection>,
        accounting: &QueryAccounting,
    ) -> Result<SegmentExemplars, FetchError> {
        let key = seg.data_object_key.as_str();
        let _object_reservation = self.reserve(seg.object_size)?;
        let object = self.get_object(key, accounting).await?;
        let loc = open_from_full(&object, self.limits)
            .map_err(|source| self.open_refused(seg, &object, source))?;
        // ADR-0010 section 7: an object of another tenant sitting under this
        // tenant's key is refused before anything in it is decoded.
        verify_segment_identity(&loc.footer, tenant_hash, seg)
            .map_err(|source| corrupt(key, source))?;

        let Some(section) = section(&object, &loc.footer, SECTION_EXEMPLARS)
            .map_err(|source| corrupt(key, source))?
        else {
            return Ok(SegmentExemplars::default());
        };
        // Without LABEL_DICT the decoder gets an empty slice and reports the
        // missing section itself.
        let label_dict = self::section(&object, &loc.footer, SECTION_LABEL_DICT)
            .map_err(|source| corrupt(key, source))?
            .map(|dict| dict.stored)
            .unwrap_or_default();

        let decode_len = whole_object_catalog_decode_len(&loc.footer, &object, self.limits)
            .saturating_add(ravel_memory::decoded_charge(
                section.uncompressed_len,
                self.limits.max_section_uncompressed_bytes,
            ));
        let job = DecodeJob {
            key: key.to_string(),
            object,
            loc,
            section,
            label_dict,
            limits: self.limits,
            memory_budget: Arc::clone(&self.memory_budget),
            selection: Arc::clone(selection),
            accounting: accounting.clone(),
            _reservation: self.reserve(decode_len)?,
        };
        match &self.read_gate {
            None => run_decode_inline(|| job.run()),
            Some(gate) => run_gate_job(
                gate,
                ReadSite::SegmentSection,
                JobSize::Bytes(decode_len),
                move || job.run(),
            )
            .await
            .map_err(|err| gate_failed(key, err))?,
        }
    }

    /// The whole object, under one permit of the shared GET limiter. The
    /// permit is released before the decode, which waits on the CPU gate.
    async fn get_object(
        &self,
        key: &str,
        accounting: &QueryAccounting,
    ) -> Result<Bytes, FetchError> {
        let store_error = |source| FetchError::Store {
            key: key.to_string(),
            source,
        };
        let _permit = self.get_limiter.acquire().await.map_err(|_| {
            store_error(StoreError::Transient(
                "GetLimiter semaphore closed unexpectedly".into(),
            ))
        })?;
        accounting.record_s3_request(AccountedOp::Get);
        let got = tallied_get(accounting, self.store.get(key, GetRange::Full))
            .in_get_phase(GetPhase::Scan)
            .await
            .map_err(store_error)?;
        accounting.add_s3_bytes(AccountedOp::Get, got.data.len() as u64);
        accounting.add_segments_opened(1);
        Ok(got.data)
    }
}

/// One section's stored bytes and its declared uncompressed length.
struct SectionBytes {
    stored: Bytes,
    uncompressed_len: u64,
}

/// The section of `kind`, or `None` when the object does not carry it.
fn section(
    object: &Bytes,
    footer: &Footer,
    kind: u32,
) -> Result<Option<SectionBytes>, SegmentError> {
    let Some(section) = footer.sections.iter().find(|s| s.kind == kind) else {
        return Ok(None);
    };
    let offset = usize::try_from(section.offset).map_err(|_| SegmentError::SectionOutOfBounds)?;
    let len = usize::try_from(section.len).map_err(|_| SegmentError::SectionOutOfBounds)?;
    let end = offset
        .checked_add(len)
        .filter(|end| *end <= object.len())
        .ok_or(SegmentError::SectionOutOfBounds)?;
    Ok(Some(SectionBytes {
        stored: object.slice(offset..end),
        uncompressed_len: section.uncompressed_len,
    }))
}

fn memory_refused(exhausted: ravel_memory::MemoryExhausted) -> FetchError {
    FetchError::FetchMemoryExhausted {
        requested: exhausted.requested,
        reserved: exhausted.reserved,
        limit: exhausted.limit,
        cause: exhausted.cause,
    }
}

/// One segment's decode, owning everything it reads so it can run on the
/// blocking pool.
struct DecodeJob {
    key: String,
    object: Bytes,
    loc: FooterLocation,
    section: SectionBytes,
    label_dict: Bytes,
    limits: ReaderLimits,
    memory_budget: Arc<MemoryBudget>,
    selection: Arc<ExemplarSelection>,
    accounting: QueryAccounting,
    _reservation: Option<Reservation>,
}

impl DecodeJob {
    fn run(self) -> Result<SegmentExemplars, FetchError> {
        let key = self.key.as_str();
        // Entries come back in the object's SERIES_IDS order, the index space
        // an exemplar's `series_index` is in. This read has no use for the
        // per-sample provenance (ADR-0092), so it and its charge are released
        // as soon as the decode returns.
        let mut charge = BudgetCatalogCharge::new(&self.memory_budget);
        let decoded = decode_catalog_v5_charged(
            &self.loc.footer,
            self.loc.version,
            &self.object,
            self.limits,
            &mut charge,
        );
        let mut entries = match decoded {
            Ok(entries) => entries,
            Err(SegmentError::CatalogChargeRefused) => {
                return Err(match charge.refused() {
                    Some(exhausted) => memory_refused(*exhausted),
                    None => corrupt(key, SegmentError::CatalogChargeRefused),
                });
            }
            Err(source) => return Err(corrupt(key, source)),
        };
        for entry in &mut entries {
            entry.per_sample_provenance = Vec::new();
        }
        drop(charge);

        let selected: Vec<bool> = entries
            .iter()
            .map(|e| self.selection.selects(e.entry.series_id, &e.entry.labels))
            .collect();
        self.accounting
            .add_series_matched(selected.iter().filter(|m| **m).count() as u64);

        let records = decode_exemplars_section(
            &self.loc.footer,
            &self.label_dict,
            &self.section.stored,
            self.limits,
        )
        .map_err(|source| corrupt(key, source))?;
        self.accounting
            .add_decompressed_bytes(self.section.uncompressed_len);

        let mut out = SegmentExemplars::default();
        let mut slots: HashMap<usize, usize> = HashMap::new();
        for record in records {
            let index = usize::try_from(record.series_index).unwrap_or(usize::MAX);
            let Some(entry) = entries.get(index) else {
                return Err(corrupt(
                    key,
                    SegmentError::ExemplarSeriesIndexOutOfRange(record.series_index),
                ));
            };
            // An exemplar's timestamp can lie outside its object's event
            // bounds, so it is checked per record whatever segments were
            // resolved.
            if !selected[index]
                || is_erased_exemplar(&entry.entry.labels, record.ts_ns, &self.selection.erasure)
                || record.ts_ns < self.selection.start_ns
                || record.ts_ns > self.selection.end_ns
            {
                continue;
            }
            let slot = *slots.entry(index).or_insert_with(|| {
                out.series
                    .push((entry.entry.series_id, entry.entry.labels.clone()));
                out.series.len() - 1
            });
            out.records.push((slot, record));
        }
        Ok(out)
    }
}
