//! The query id and the diagnostic record one PromQL query leaves on every
//! exit after admission (ADR-4802 decision 1, "What a deadline or a
//! cancellation leaves behind" and "The id").
//!
//! The `/api/v1/query` and `/api/v1/query_range` handlers own one
//! [`QueryDiagnosticGuard`] per request. It is armed when the query passes
//! admission and emits exactly one [`QueryDiagnosticRecord`] to the
//! [`QueryDiagnosticSink`]: from [`QueryDiagnosticGuard::finish_ok`],
//! [`QueryDiagnosticGuard::finish_err`], or its `Drop` when the request's
//! future is dropped. A request refused before admission leaves none.
//!
//! The record holds the request's sealed timings block, the stage in flight
//! when the query failed, and each phase's spend read from the live per-phase
//! handles. Every string in it is from a closed set or hex: no query text, no
//! matcher, no label, no tenant name and no error message.

use std::sync::{Arc, Mutex, MutexGuard};

use ravel_types::TenantHash;
use serde::Serialize;

use crate::http::ApiError;
use crate::http::json::{PhaseCostJson, TimingsJson, ms, phase_costs, slice_entry_json_bytes};
use crate::http::service::{UsageStatus, usage_status_of};
use crate::phase_accounting::{PhaseAccountingSnapshot, UnattributedGets};
use crate::timings::FanoutSnapshot;
use crate::{LiveQueryAccounting, QueryStage, QueryTimings, QueryTrace, TimingsSnapshot};

/// The most bytes one serialized [`QueryDiagnosticRecord`] may take.
///
/// The record holds by construction: a closed set of fields, no list longer
/// than `QueryPhase::ALL` but the fan-out entries, and one free string, a
/// worker name, cut to [`MAX_RECORD_WORKER_BYTES`]. The fan-out entries are
/// listed in the response block's order while the serialized record, measured
/// on its bytes, stays within this bound: the first entry that does not fit
/// and every later one are counted in `slicesOmitted`, so the record lists a
/// prefix, never skipping an entry to list a later one. A record that holds at
/// least [`MIN_RECORD_FANOUT_SLICES`] entries lists at least that many. The
/// response block keeps its own cap of 64 entries.
pub const MAX_DIAGNOSTIC_RECORD_BYTES: usize = 16 * 1024;

/// The slice entries a record always lists when it holds that many, whatever
/// their figures: the count whose worst-case record (every figure at
/// `u64::MAX`, every phase reported, 128-byte worker names that JSON escapes
/// to six bytes a byte) fits [`MAX_DIAGNOSTIC_RECORD_BYTES`], pinned by
/// `a_worst_case_record_fits_its_bound`. The worst case, not a cap: no code
/// path reads it.
#[cfg_attr(not(test), allow(dead_code))]
pub const MIN_RECORD_FANOUT_SLICES: usize = 4;

/// The most bytes of a slice entry's worker name a record keeps.
pub const MAX_RECORD_WORKER_BYTES: usize = 128;

/// Parses an `X-Ravel-Query-Id` value: 32 hex digits, or the 36-character
/// `8-4-4-4-12` dashed form, in any case. `None` for anything else.
pub fn parse_query_id(value: &str) -> Option<[u8; 16]> {
    const DASHES: [usize; 4] = [8, 13, 18, 23];
    let digits: Vec<u8> = match value.len() {
        32 => value.bytes().collect(),
        36 => {
            let mut digits = Vec::with_capacity(32);
            for (index, byte) in value.bytes().enumerate() {
                match (DASHES.contains(&index), byte) {
                    (true, b'-') => {}
                    (false, b'-') | (true, _) => return None,
                    (false, digit) => digits.push(digit),
                }
            }
            digits
        }
        _ => return None,
    };
    let mut id = [0u8; 16];
    let (pairs, _) = digits.as_chunks::<2>();
    for (slot, [high, low]) in id.iter_mut().zip(pairs) {
        *slot = (hex_digit(*high)? << 4) | hex_digit(*low)?;
    }
    Some(id)
}

fn hex_digit(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// A query id as 32 lowercase hex digits, the one form it is rendered in.
pub fn query_id_hex(id: [u8; 16]) -> String {
    use std::fmt::Write;
    id.iter().fold(String::with_capacity(32), |mut out, byte| {
        let _ = write!(out, "{byte:02x}");
        out
    })
}

/// Where a process keeps the records its queries leave. `record` takes the
/// record by value and must not block and must not panic: it runs on the
/// request's exit path, including inside a `Drop`, and a panic there while
/// the guard drops during an unwind aborts the process.
pub trait QueryDiagnosticSink: Send + Sync {
    fn record(&self, record: QueryDiagnosticRecord);
}

/// Keeps nothing. The default until a process installs its own sink.
pub struct NoopQueryDiagnosticSink;

impl QueryDiagnosticSink for NoopQueryDiagnosticSink {
    fn record(&self, _record: QueryDiagnosticRecord) {}
}

/// The PromQL endpoint a record's query came through.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryEndpoint {
    /// `/api/v1/query`.
    Query,
    /// `/api/v1/query_range`.
    QueryRange,
}

impl QueryEndpoint {
    pub fn name(self) -> &'static str {
        match self {
            QueryEndpoint::Query => "query",
            QueryEndpoint::QueryRange => "query_range",
        }
    }
}

fn status_name(status: UsageStatus) -> &'static str {
    match status {
        UsageStatus::Success => "ok",
        UsageStatus::Error => "error",
        UsageStatus::Timeout => "timeout",
        UsageStatus::Canceled => "canceled",
    }
}

/// How one admitted PromQL query ended. Built only by a
/// [`QueryDiagnosticGuard`].
#[derive(Debug, Clone)]
pub struct QueryDiagnosticRecord {
    query_id: [u8; 16],
    tenant_hash: TenantHash,
    endpoint: QueryEndpoint,
    status: UsageStatus,
    error_type: Option<&'static str>,
    in_flight: Option<(QueryStage, u64)>,
    timings: TimingsSnapshot,
    phases: PhaseAccountingSnapshot,
    unattributed: UnattributedGets,
}

impl QueryDiagnosticRecord {
    pub fn query_id(&self) -> [u8; 16] {
        self.query_id
    }

    pub fn tenant_hash(&self) -> TenantHash {
        self.tenant_hash
    }

    pub fn endpoint(&self) -> QueryEndpoint {
        self.endpoint
    }

    pub fn status(&self) -> UsageStatus {
        self.status
    }

    /// The record as JSON: `queryId`, `tenant` (the tenant hash in hex),
    /// `endpoint`, `status` (`ok`, `error`, `timeout` or `canceled`),
    /// `errorType` (the response's, `null` on `ok` and `canceled`),
    /// `inFlightStage` and `inFlightMs` (`null` on `ok` and when no stage was
    /// open), `timings` (the sealed `stats.timings` block) and `phases` (the
    /// `stats.phases` entries).
    pub fn to_json(&self) -> serde_json::Value {
        self.to_json_listing(self.listed_slices())
    }

    /// How many slice entries the record lists: the longest prefix whose
    /// predicted record fits [`MAX_DIAGNOSTIC_RECORD_BYTES`]. One pass,
    /// measuring each entry once and stopping at the first that does not fit;
    /// an entry that does not serialize does not fit.
    fn listed_slices(&self) -> usize {
        let Some(fanout) = self.timings.fanout.as_ref() else {
            return 0;
        };
        if fanout.slices.is_empty() {
            return 0;
        }
        let Ok(base) = serde_json::to_vec(&self.to_json_listing(0)).map(|bytes| bytes.len()) else {
            return 0;
        };
        let mut entry_bytes = Vec::with_capacity(fanout.slices.len());
        for entry in &fanout.slices {
            let Some(bytes) = slice_entry_json_bytes(entry, Some(MAX_RECORD_WORKER_BYTES)) else {
                break;
            };
            entry_bytes.push(bytes);
            if predicted_record_bytes(base, fanout, &entry_bytes) > MAX_DIAGNOSTIC_RECORD_BYTES {
                entry_bytes.pop();
                break;
            }
        }
        entry_bytes.len()
    }

    /// [`Self::to_json`] listing at most `max_slices` slice entries.
    fn to_json_listing(&self, max_slices: usize) -> serde_json::Value {
        let record = RecordJson {
            query_id: query_id_hex(self.query_id),
            tenant: self.tenant_hash.to_hex(),
            endpoint: self.endpoint.name(),
            status: status_name(self.status),
            error_type: self.error_type,
            in_flight_stage: self.in_flight.map(|(stage, _)| stage.name()),
            in_flight_ms: self.in_flight.map(|(_, ns)| ms(ns)),
            timings: TimingsJson::with_slice_cap(
                &self.timings,
                self.query_id,
                max_slices,
                Some(MAX_RECORD_WORKER_BYTES),
            ),
            phases: phase_costs(&self.phases, self.unattributed),
        };
        serde_json::to_value(record).unwrap_or_default()
    }
}

/// The serialized length of the record listing the first
/// `entry_bytes.len()` of `fanout`'s entries, whose own lengths
/// `entry_bytes` holds, from `base`, its length listing none: the
/// `slicesOmitted` digits change with the count listed, and each listed entry
/// after the first adds a comma.
fn predicted_record_bytes(base: usize, fanout: &FanoutSnapshot, entry_bytes: &[usize]) -> usize {
    let listed = entry_bytes.len();
    let omitted = |listed: usize| {
        let unlisted = fanout.slices.len().saturating_sub(listed);
        fanout
            .slices_omitted
            .saturating_add(u64::try_from(unlisted).unwrap_or(u64::MAX))
    };
    let entries = entry_bytes
        .iter()
        .fold(0usize, |sum, bytes| sum.saturating_add(*bytes));
    base.saturating_sub(decimal_digits(omitted(0)))
        .saturating_add(decimal_digits(omitted(listed)))
        .saturating_add(entries)
        .saturating_add(listed.saturating_sub(1))
}

/// The digits of `value` in decimal.
fn decimal_digits(value: u64) -> usize {
    value
        .checked_ilog10()
        .and_then(|log| usize::try_from(log).ok())
        .map_or(1, |log| log.saturating_add(1))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RecordJson {
    query_id: String,
    tenant: String,
    endpoint: &'static str,
    status: &'static str,
    error_type: Option<&'static str>,
    in_flight_stage: Option<&'static str>,
    in_flight_ms: Option<f64>,
    timings: TimingsJson,
    phases: Vec<PhaseCostJson>,
}

/// The stage open when a query failed, and how long it had run.
#[derive(Debug, Clone, Copy)]
struct ExitPoint {
    stage: Option<QueryStage>,
    elapsed_ns: u64,
}

impl ExitPoint {
    fn of(snapshot: &TimingsSnapshot) -> ExitPoint {
        ExitPoint {
            stage: snapshot.open_stage,
            elapsed_ns: snapshot.open_stage_elapsed_ns,
        }
    }
}

#[derive(Default)]
struct ExitState {
    admitted: Option<(TenantHash, LiveQueryAccounting)>,
    exit: Option<ExitPoint>,
}

/// What a [`QueryTrace`] and its guard share: the tenant and the live
/// per-phase handles once admission passed, and the first exit point
/// written.
#[derive(Default)]
pub(crate) struct QueryExitCell {
    state: Mutex<ExitState>,
}

impl std::fmt::Debug for QueryExitCell {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.lock();
        f.debug_struct("QueryExitCell")
            .field(
                "tenant",
                &state.admitted.as_ref().map(|(tenant, _)| tenant.to_hex()),
            )
            .field("exit", &state.exit)
            .finish()
    }
}

impl QueryExitCell {
    pub(crate) fn admit(&self, tenant_hash: TenantHash, live: LiveQueryAccounting) {
        self.lock().admitted = Some((tenant_hash, live));
    }

    /// Keeps the open stage of one `timings` snapshot unless an exit point
    /// is already kept. The snapshot is read without this cell's lock held.
    pub(crate) fn note_exit(&self, timings: &QueryTimings) {
        if self.lock().exit.is_some() {
            return;
        }
        let point = ExitPoint::of(&timings.snapshot());
        self.lock().exit.get_or_insert(point);
    }

    /// The tenant, the live handles and the kept exit point; `None` before
    /// admission.
    fn read(&self) -> Option<(TenantHash, LiveQueryAccounting, Option<ExitPoint>)> {
        let state = self.lock();
        let (tenant_hash, live) = state.admitted.as_ref()?;
        Some((*tenant_hash, live.clone(), state.exit))
    }

    /// Recovers a poisoned guard: the state is plain values written whole.
    fn lock(&self) -> MutexGuard<'_, ExitState> {
        match self.state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }
}

/// Emits exactly one [`QueryDiagnosticRecord`] for one admitted request,
/// on whichever path it exits.
///
/// [`Self::finish_ok`] and [`Self::finish_err`] consume the guard; its
/// `Drop`, reached only when the request's future is dropped first, records
/// `canceled`. Not `Clone`: one guard, one record. A request that never
/// passed admission leaves no record on any path.
///
/// The guard reads only the request's own timings and exit cell, takes the
/// timings block from the one seal it calls, never awaits and makes no
/// store call.
pub struct QueryDiagnosticGuard {
    sink: Arc<dyn QueryDiagnosticSink>,
    query_id: [u8; 16],
    endpoint: QueryEndpoint,
    timings: Arc<QueryTimings>,
    exit: Arc<QueryExitCell>,
    armed: bool,
}

impl QueryDiagnosticGuard {
    /// A guard for the request `trace` describes. Create it after the
    /// trace's query id is final.
    pub fn new(
        sink: Arc<dyn QueryDiagnosticSink>,
        trace: &QueryTrace,
        endpoint: QueryEndpoint,
    ) -> Self {
        QueryDiagnosticGuard {
            sink,
            query_id: trace.query_id(),
            endpoint,
            timings: Arc::clone(&trace.timings),
            exit: Arc::clone(trace.exit_cell()),
            armed: true,
        }
    }

    /// The request answered. Its timings are already sealed by the
    /// handler, so this reads no clock.
    pub fn finish_ok(mut self) {
        self.emit(UsageStatus::Success, None);
    }

    /// The request ended with `err`, the error its response renders.
    pub fn finish_err(mut self, err: &ApiError) {
        self.emit(usage_status_of(err), Some(err.error_type()));
    }

    fn emit(&mut self, status: UsageStatus, error_type: Option<&'static str>) {
        if !self.armed {
            return;
        }
        self.armed = false;
        let Some((tenant_hash, live, kept)) = self.exit.read() else {
            return;
        };
        let in_flight = if status == UsageStatus::Success {
            None
        } else {
            let point = kept.unwrap_or_else(|| ExitPoint::of(&self.timings.snapshot()));
            point.stage.map(|stage| (stage, point.elapsed_ns))
        };
        let timings = self.timings.seal();
        self.sink.record(QueryDiagnosticRecord {
            query_id: self.query_id,
            tenant_hash,
            endpoint: self.endpoint,
            status,
            error_type,
            in_flight,
            timings,
            phases: live.phase_snapshot(),
            unattributed: live.unattributed(),
        });
    }
}

impl Drop for QueryDiagnosticGuard {
    fn drop(&mut self) {
        self.emit(UsageStatus::Canceled, None);
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::time::Duration;

    use ravel_catalog::ResolveTimings;
    use ravel_types::accounting::QueryAccountingSnapshot;

    use super::*;
    use crate::phase_accounting::QueryPhase;
    use crate::timings::{PhaseTimes, SliceStatus};
    use crate::{FallbackReason, QueryRoute};

    #[test]
    fn a_query_id_parses_from_32_hex_or_the_dashed_form_in_any_case() {
        let want: [u8; 16] = [
            0x0f, 0x1e, 0x2d, 0x3c, 0x4b, 0x5a, 0x69, 0x78, 0x87, 0x96, 0xa5, 0xb4, 0xc3, 0xd2,
            0xe1, 0xf0,
        ];
        for value in [
            "0f1e2d3c4b5a69788796a5b4c3d2e1f0",
            "0F1E2D3C4B5A69788796A5B4C3D2E1F0",
            "0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0",
            "0F1E2D3C-4B5A-6978-8796-A5B4C3D2E1F0",
        ] {
            assert_eq!(parse_query_id(value), Some(want), "{value}");
        }
        assert_eq!(query_id_hex(want), "0f1e2d3c4b5a69788796a5b4c3d2e1f0");
        for value in [
            "",
            "0f1e2d3c4b5a69788796a5b4c3d2e1f",
            "0f1e2d3c4b5a69788796a5b4c3d2e1f0a",
            "0f1e2d3c4b5a69788796a5b4c3d2e1fg",
            "0f1e2d3c-4b5a-6978-8796a5b4c3d2e1f0",
            "0f1e2d3c4-b5a-6978-8796-a5b4c3d2e1f0",
            "0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f-",
            "{0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0}",
            "urn:uuid:0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0",
            "0f1e2d3c4b5a69788796a5b4c3d2e1\u{e9}",
        ] {
            assert_eq!(parse_query_id(value), None, "{value:?}");
        }
    }

    /// A slice entry at its largest: every figure at `u64::MAX`, the longest
    /// status name, every phase reported with every field, and a worker
    /// name of `worker_bytes` control bytes, each of which JSON escapes to
    /// six.
    fn worst_case_slice(worker_bytes: usize) -> crate::timings::SliceEntry {
        use crate::distrib::codec::{WorkerPhase, WorkerSliceReport};
        use ravel_proto::queryfrag::v1::status::Code;
        let codes = [
            Code::Ok,
            Code::BadData,
            Code::Unsupported,
            Code::Corrupt,
            Code::Unavailable,
            Code::Timeout,
            Code::SnapshotInvalidated,
            Code::BudgetExceeded,
            Code::Internal,
        ];
        let entry = |status| crate::timings::SliceEntry {
            index: u64::MAX,
            segments: u64::MAX,
            status,
            start_ns: 0,
            received_ns: u64::MAX,
            folded_ns: u64::MAX,
            first_frame_ns: Some(u64::MAX),
            worker: Some("\u{1}".repeat(worker_bytes)),
            report: Some(WorkerSliceReport {
                wall_ns: u64::MAX,
                phases: [Some(WorkerPhase {
                    busy_ns: u64::MAX,
                    union_ns: u64::MAX,
                    wait_ns: Some(u64::MAX),
                    compute_ns: Some(u64::MAX),
                    get_requests: u64::MAX,
                    get_wire_bytes: u64::MAX,
                }); QueryPhase::ALL.len()],
                reduce_ns: Some(u64::MAX),
                peak_reserved_bytes: u64::MAX,
                record_get_requests: u64::MAX,
                record_get_wire_bytes: u64::MAX,
                timer_reads: u64::MAX,
            }),
        };
        let status = codes
            .into_iter()
            .map(SliceStatus::Answered)
            .chain([SliceStatus::Error, SliceStatus::Abandoned])
            .max_by_key(|status| entry(*status).status_name().len())
            .expect("statuses");
        entry(status)
    }

    /// A slice entry of ordinary size: walls of a few ms, 37 segments, the
    /// short worker name `10.0.3.17:9411` and a raw slice's report of real
    /// size (resolve, plan, probe and scan reported, no reduce).
    fn ordinary_slice(index: u64) -> crate::timings::SliceEntry {
        use crate::distrib::codec::{WorkerPhase, WorkerSliceReport};
        use ravel_proto::queryfrag::v1::status::Code;
        let phase = |busy_ns, union_ns, wait_ns, compute_ns, get_requests, get_wire_bytes| {
            Some(WorkerPhase {
                busy_ns,
                union_ns,
                wait_ns,
                compute_ns,
                get_requests,
                get_wire_bytes,
            })
        };
        let mut phases = [None; QueryPhase::ALL.len()];
        phases[QueryPhase::Resolve.index()] = phase(410_000, 410_000, None, None, 3, 18_432);
        phases[QueryPhase::Plan.index()] =
            phase(220_000, 180_000, Some(12_000), Some(95_000), 37, 151_552);
        phases[QueryPhase::Probe.index()] =
            phase(1_350_000, 900_000, Some(40_000), Some(610_000), 12, 393_216);
        phases[QueryPhase::Scan.index()] = phase(
            1_800_000,
            1_200_000,
            Some(75_000),
            Some(1_020_000),
            37,
            2_621_440,
        );
        crate::timings::SliceEntry {
            index,
            segments: 37,
            status: SliceStatus::Answered(Code::Ok),
            start_ns: 1_000_000,
            received_ns: 4_250_000,
            folded_ns: 4_300_000,
            first_frame_ns: Some(1_900_000),
            worker: Some("10.0.3.17:9411".to_string()),
            report: Some(WorkerSliceReport {
                wall_ns: 3_100_000,
                phases,
                reduce_ns: None,
                peak_reserved_bytes: 8_388_608,
                record_get_requests: 3,
                record_get_wire_bytes: 18_432,
                timer_reads: 214,
            }),
        }
    }

    /// The serialized length of `value`.
    fn bytes(value: &serde_json::Value) -> usize {
        serde_json::to_vec(value).expect("serialize").len()
    }

    /// The `index` of each slice entry `json` lists.
    fn listed(json: &serde_json::Value) -> Vec<u64> {
        json["timings"]["fanout"]["slices"]
            .as_array()
            .expect("slices")
            .iter()
            .map(|slice| slice["index"].as_u64().expect("index"))
            .collect()
    }

    /// The fit pass's prediction of `to_json_listing(k)`'s length, from the
    /// record with none listed and each entry's own length.
    fn predicted(record: &QueryDiagnosticRecord, k: usize) -> usize {
        let fanout = record.timings.fanout.as_ref().expect("fanout");
        let base = bytes(&record.to_json_listing(0));
        let entry_bytes: Vec<usize> = fanout
            .slices
            .iter()
            .map(|entry| {
                crate::http::json::slice_entry_json_bytes(entry, Some(MAX_RECORD_WORKER_BYTES))
                    .expect("entry serializes")
            })
            .collect();
        predicted_record_bytes(base, fanout, &entry_bytes[..k])
    }

    /// Issue #4818: with every figure at `u64::MAX`, the longest names,
    /// every phase and 128-byte worker names of control bytes, the record
    /// lists exactly [`MIN_RECORD_FANOUT_SLICES`] of 8 entries within
    /// [`MAX_DIAGNOSTIC_RECORD_BYTES`], one more would not fit, and the rest
    /// are counted in `slicesOmitted`, saturating at `u64::MAX`.
    #[test]
    fn a_worst_case_record_fits_its_bound() {
        // A worker name longer than the cut, so the record cuts it.
        let worst = vec![worst_case_slice(MAX_RECORD_WORKER_BYTES + 64); 8];

        // (a) Nothing omitted before: 4 listed, 4 counted.
        let record = worst_case_record(worst.clone(), 0);
        let json = record.to_json();
        assert_eq!(
            json["phases"].as_array().expect("phases").len(),
            QueryPhase::ALL.len() + 1,
            "every phase and the unattributed entry"
        );
        assert_eq!(
            json["timings"]["phases"]
                .as_object()
                .expect("timing phases")
                .len(),
            QueryPhase::ALL.len()
        );
        assert_eq!(listed(&json).len(), MIN_RECORD_FANOUT_SLICES);
        assert_eq!(json["timings"]["fanout"]["slicesOmitted"].as_u64(), Some(4));
        for slice in json["timings"]["fanout"]["slices"]
            .as_array()
            .expect("slices")
        {
            assert_eq!(
                slice["worker"].as_str().map(str::len),
                Some(MAX_RECORD_WORKER_BYTES)
            );
            assert_eq!(
                slice["phases"].as_object().map(serde_json::Map::len),
                Some(QueryPhase::ALL.len())
            );
        }
        let four = bytes(&json);
        let five = bytes(&record.to_json_listing(MIN_RECORD_FANOUT_SLICES + 1));
        assert!(four <= MAX_DIAGNOSTIC_RECORD_BYTES, "{four} bytes: {json}");
        assert!(five > MAX_DIAGNOSTIC_RECORD_BYTES, "{five} bytes with five");
        // The figures docs/query-engine.md states.
        assert_eq!((four, five), (15_796, 18_342));

        // (b) u64::MAX omitted before: 4 listed, the count saturated.
        let record = worst_case_record(worst, u64::MAX);
        let json = record.to_json();
        assert_eq!(listed(&json).len(), MIN_RECORD_FANOUT_SLICES);
        assert_eq!(
            json["timings"]["fanout"]["slicesOmitted"].as_u64(),
            Some(u64::MAX)
        );
        let four = bytes(&json);
        let five = bytes(&record.to_json_listing(MIN_RECORD_FANOUT_SLICES + 1));
        assert_eq!((four, five), (15_815, 18_361));
    }

    /// Issue #4818: 8 ordinary entries, beside the rest of the record at its
    /// worst case, are all listed.
    #[test]
    fn eight_ordinary_slices_fit_the_record() {
        let record = worst_case_record((0..8).map(ordinary_slice).collect(), 0);
        let json = record.to_json();
        assert_eq!(listed(&json), (0..8).collect::<Vec<_>>());
        assert_eq!(json["timings"]["fanout"]["slicesOmitted"].as_u64(), Some(0));
        let entry = crate::http::json::slice_entry_json_bytes(
            &ordinary_slice(0),
            Some(MAX_RECORD_WORKER_BYTES),
        )
        .expect("entry serializes");
        // The figures docs/query-engine.md states.
        assert_eq!((entry, bytes(&json)), (698, 11_204));
    }

    /// Entries 0 and 1 ordinary, 2 to 6 at their worst case, 7 to 11
    /// ordinary, entry 1 replaced by `tuned` when that is `Some`. The ledger
    /// is zero, nothing is unattributed, the record's `fetch` and `rollup`
    /// phases are zero and no slice reports `rollup`, which leaves room to
    /// tune.
    fn prefix_record(tuned: Option<crate::timings::SliceEntry>) -> QueryDiagnosticRecord {
        let mut slices: Vec<_> = (0..12)
            .map(|index| match index {
                2..=6 => crate::timings::SliceEntry {
                    index,
                    ..worst_case_slice(MAX_RECORD_WORKER_BYTES)
                },
                _ => ordinary_slice(index),
            })
            .collect();
        if let Some(tuned) = tuned {
            slices[1] = tuned;
        }
        for report in slices.iter_mut().filter_map(|slice| slice.report.as_mut()) {
            report.phases[QueryPhase::Rollup.index()] = None;
        }
        let mut record = worst_case_record(slices, 0);
        record.unattributed = UnattributedGets::default();
        record.phases.fetch = QueryAccountingSnapshot::default();
        record.phases.rollup = QueryAccountingSnapshot::default();
        for phase in [QueryPhase::Fetch, QueryPhase::Rollup] {
            record.timings.phases[phase.index()] = PhaseTimes::default();
        }
        record.timings.fanout.as_mut().expect("fanout").ledger =
            crate::timings::FanoutLedger::default();
        record
    }

    /// Entry 1 with every figure at `u64::MAX`, every phase reported until
    /// [`prefix_record`] takes `rollup` out, status
    /// `ok` and an ASCII worker name of `control` bytes 0x01, which JSON
    /// escapes to six bytes each, then `plain` bytes `w`.
    fn tuned_slice(control: usize, plain: usize) -> crate::timings::SliceEntry {
        use ravel_proto::queryfrag::v1::status::Code;
        crate::timings::SliceEntry {
            index: 1,
            status: SliceStatus::Answered(Code::Ok),
            worker: Some("\u{1}".repeat(control) + &"w".repeat(plain)),
            ..worst_case_slice(0)
        }
    }

    /// Issue #4818: the record lists the longest prefix of the entries that
    /// fits, cut at the first entry that does not even when a later one
    /// would, and the fit pass's prediction is the serialized length for
    /// every count listed. A record listing 6 entries in exactly
    /// [`MAX_DIAGNOSTIC_RECORD_BYTES`] lists them; one byte more lists 5.
    #[test]
    fn the_record_lists_the_prefix_that_fits() {
        let record = prefix_record(None);
        let sizes: Vec<usize> = (0..=12)
            .map(|k| bytes(&record.to_json_listing(k)))
            .collect();
        assert_eq!((sizes[6], sizes[7]), (15_429, 17_762));
        for (k, size) in sizes.iter().enumerate() {
            assert_eq!(predicted(&record, k), *size, "{k} listed");
        }
        let json = record.to_json();
        // Cut at entry 6, at its worst case: 6 listed, 6 counted, though
        // entry 7, ordinary, would fit after entry 5 on its own.
        assert_eq!(listed(&json), (0..6).collect::<Vec<_>>());
        assert_eq!(json["timings"]["fanout"]["slicesOmitted"].as_u64(), Some(6));
        assert!(bytes(&json) <= MAX_DIAGNOSTIC_RECORD_BYTES);
        assert!(sizes[7] > MAX_DIAGNOSTIC_RECORD_BYTES);
        let ordinary = crate::http::json::slice_entry_json_bytes(
            &ordinary_slice(7),
            Some(MAX_RECORD_WORKER_BYTES),
        )
        .expect("entry serializes");
        assert!(sizes[6] + 1 + ordinary <= MAX_DIAGNOSTIC_RECORD_BYTES);
        assert_eq!(
            serde_json::to_vec(&json).expect("serialize"),
            serde_json::to_vec(&record.to_json()).expect("serialize")
        );

        // The exact boundary. Entry 1 at its largest figures with an empty
        // worker name leaves 107 bytes of slack at 6 listed. Its 22-byte ASCII
        // name is 17 control bytes (102 serialized) and 5 plain ones, so the
        // fit counts the escaped length.
        let untuned = bytes(&prefix_record(Some(tuned_slice(0, 0))).to_json_listing(6));
        assert_eq!(untuned, 16_277);
        let exact = prefix_record(Some(tuned_slice(17, 5)));
        let json = exact.to_json();
        assert_eq!(bytes(&json), MAX_DIAGNOSTIC_RECORD_BYTES);
        assert_eq!(listed(&json), (0..6).collect::<Vec<_>>());
        // One byte more on that name: 5 listed.
        let over = prefix_record(Some(tuned_slice(17, 6)));
        let json = over.to_json();
        assert_eq!(listed(&json), (0..5).collect::<Vec<_>>());
        assert_eq!(json["timings"]["fanout"]["slicesOmitted"].as_u64(), Some(7));
        assert_eq!(
            bytes(&over.to_json_listing(6)),
            MAX_DIAGNOSTIC_RECORD_BYTES + 1
        );
    }

    /// The rest of a record at its largest, every counter at `u64::MAX`,
    /// the longest stage, status and errorType names and every phase, with
    /// `slices` and `slices_omitted` as its fan-out.
    fn worst_case_record(
        slices: Vec<crate::timings::SliceEntry>,
        slices_omitted: u64,
    ) -> QueryDiagnosticRecord {
        let max_times = PhaseTimes {
            busy_ns: u64::MAX,
            union_ns: u64::MAX,
            wait_ns: Some(u64::MAX),
            compute_ns: Some(u64::MAX),
            gets: u64::MAX,
            get_wire_bytes: u64::MAX,
        };
        let timings = TimingsSnapshot {
            wall_ns: u64::MAX,
            other_ns: u64::MAX,
            stages_ns: [u64::MAX; 7],
            open_stage: Some(QueryStage::Admission),
            open_stage_elapsed_ns: u64::MAX,
            route: QueryRoute::Fallback(FallbackReason::Unsupported),
            l0_segments: Some(u64::MAX),
            l1_parts: Some(u64::MAX),
            segments_predicted: Some(u64::MAX),
            segments_opened: Some(u64::MAX),
            series_folded: Some(u64::MAX),
            samples_folded: Some(u64::MAX),
            peak_reserved_bytes: u64::MAX,
            timer_reads: u64::MAX,
            resolve_parts: ResolveTimings {
                generations: Duration::MAX,
                list_wave: Duration::MAX,
                records: Duration::MAX,
                other: Duration::MAX,
            },
            phases: [max_times; QueryPhase::ALL.len()],
            fanout: Some(crate::timings::FanoutSnapshot {
                slices,
                slices_omitted,
                wire_union_ns: Some(u64::MAX),
                ledger: crate::timings::FanoutLedger {
                    record_get_requests: u64::MAX,
                    record_get_wire_bytes: u64::MAX,
                    slices_unreported: u64::MAX,
                    slices_retried: u64::MAX,
                    slices_lost: u64::MAX,
                    slices_cancelled: u64::MAX,
                },
            }),
        };
        // Every figure a `stats.phases` entry renders.
        let max_accounting = QueryAccountingSnapshot {
            s3_requests: [u64::MAX; ravel_types::accounting::ACCOUNTED_OP_COUNT],
            s3_bytes: [u64::MAX; ravel_types::accounting::ACCOUNTED_OP_COUNT],
            cache_hits: u64::MAX,
            cache_misses: u64::MAX,
            cache_bytes: u64::MAX,
            late_served_bytes: u64::MAX,
            decompressed_bytes: u64::MAX,
            segments_opened: u64::MAX,
            series_matched: u64::MAX,
            bytes_reused: u64::MAX,
            ..QueryAccountingSnapshot::default()
        };
        let phases = PhaseAccountingSnapshot {
            resolve: max_accounting,
            plan: max_accounting,
            probe: max_accounting,
            scan: max_accounting,
            key_index: max_accounting,
            fetch: max_accounting,
            rollup: max_accounting,
            plan_wire: crate::phase_accounting::PlanWireSplit::default(),
            probe_wire: crate::phase_accounting::ProbeWireSplit::default(),
            refetch: crate::refetch::RefetchCounts::default(),
        };
        let longest_stage = QueryStage::ALL
            .into_iter()
            .max_by_key(|stage| stage.name().len())
            .expect("stages");
        let longest_status = [
            UsageStatus::Success,
            UsageStatus::Error,
            UsageStatus::Timeout,
            UsageStatus::Canceled,
        ]
        .into_iter()
        .max_by_key(|status| status_name(*status).len())
        .expect("statuses");
        let longest_error_type = [
            ApiError::BadData(String::new()),
            ApiError::Unsupported(String::new()),
            ApiError::BudgetExceeded(String::new()),
            ApiError::Corrupt(String::new()),
            ApiError::Unavailable(String::new()),
            ApiError::Timeout(String::new()),
            ApiError::Unauthenticated,
        ]
        .iter()
        .map(ApiError::error_type)
        .max_by_key(|name| name.len())
        .expect("error types");
        QueryDiagnosticRecord {
            query_id: [0xff; 16],
            tenant_hash: TenantHash([0xff; 16]),
            endpoint: QueryEndpoint::QueryRange,
            status: longest_status,
            error_type: Some(longest_error_type),
            in_flight: Some((longest_stage, u64::MAX)),
            timings,
            phases,
            // Splits the scan entry's GETs into two figures of 19 digits.
            unattributed: UnattributedGets {
                requests: u64::MAX / 2,
                wire_bytes: u64::MAX / 2,
            },
        }
    }
}
