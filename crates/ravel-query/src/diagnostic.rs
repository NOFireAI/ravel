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
use crate::http::json::{PhaseCostJson, TimingsJson, ms, phase_costs};
use crate::http::service::{UsageStatus, usage_status_of};
use crate::phase_accounting::PhaseAccountingSnapshot;
use crate::{LiveQueryAccounting, QueryStage, QueryTimings, QueryTrace, TimingsSnapshot};

/// The most bytes one serialized [`QueryDiagnosticRecord`] may take.
///
/// The record holds today by construction: a closed set of fields, and no
/// list longer than `QueryPhase::ALL`. A list added later keeps it, by this
/// rule: per-slice fan-out entries (`fanout.slices[]`, over 1 KiB each at
/// worst, so 64 of them cannot fit) are listed in completion order only
/// while the serialized record stays within this bound, and the rest are
/// counted in `slicesOmitted`; the response block keeps its own cap of 64; a
/// free string such as a worker name is cut to a fixed length; and the
/// worst-case record test grows with every list.
pub const MAX_DIAGNOSTIC_RECORD_BYTES: usize = 16 * 1024;

/// The most `timings.fanout.slices` entries a record lists: the largest count
/// whose worst-case record fits [`MAX_DIAGNOSTIC_RECORD_BYTES`], pinned by
/// `a_worst_case_record_fits_its_bound`. The rest are counted in
/// `slicesOmitted`.
pub const MAX_RECORD_FANOUT_SLICES: usize = 5;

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
    /// open), `timings` (the sealed `stats.timings` block) and `phases` (one
    /// `stats.phases` entry per query phase).
    pub fn to_json(&self) -> serde_json::Value {
        self.to_json_listing(MAX_RECORD_FANOUT_SLICES)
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
            phases: phase_costs(&self.phases),
        };
        serde_json::to_value(record).unwrap_or_default()
    }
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
    use crate::timings::PhaseTimes;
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
            .map(Some)
            .chain([None])
            .max_by_key(|status| entry(*status).status_name().len())
            .expect("statuses");
        entry(status)
    }

    /// Issue #4818: a record at its largest, every counter at `u64::MAX`,
    /// the longest stage, status and errorType names, every phase and
    /// [`MAX_RECORD_FANOUT_SLICES`] slice entries at their largest with
    /// 128-byte worker names, serializes within
    /// [`MAX_DIAGNOSTIC_RECORD_BYTES`], and one more entry would not.
    #[test]
    fn a_worst_case_record_fits_its_bound() {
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
            l0_segments: u64::MAX,
            l1_parts: u64::MAX,
            segments_predicted: u64::MAX,
            segments_opened: u64::MAX,
            series_folded: u64::MAX,
            samples_folded: u64::MAX,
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
                // A worker name longer than the cut, so the record cuts it.
                slices: vec![
                    worst_case_slice(MAX_RECORD_WORKER_BYTES + 64);
                    MAX_RECORD_FANOUT_SLICES + 1
                ],
                slices_omitted: u64::MAX,
                wire_union_ns: Some(u64::MAX),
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
        let record = QueryDiagnosticRecord {
            query_id: [0xff; 16],
            tenant_hash: TenantHash([0xff; 16]),
            endpoint: QueryEndpoint::QueryRange,
            status: longest_status,
            error_type: Some(longest_error_type),
            in_flight: Some((longest_stage, u64::MAX)),
            timings,
            phases,
        };
        let json = record.to_json();
        assert_eq!(
            json["phases"].as_array().expect("phases").len(),
            QueryPhase::ALL.len()
        );
        assert_eq!(
            json["timings"]["phases"]
                .as_object()
                .expect("timing phases")
                .len(),
            QueryPhase::ALL.len()
        );
        let fanout = &json["timings"]["fanout"];
        let slices = fanout["slices"].as_array().expect("slices");
        assert_eq!(slices.len(), MAX_RECORD_FANOUT_SLICES);
        assert_eq!(fanout["slicesOmitted"].as_u64(), Some(u64::MAX));
        for slice in slices {
            assert_eq!(
                slice["worker"].as_str().map(str::len),
                Some(MAX_RECORD_WORKER_BYTES)
            );
            assert_eq!(
                slice["phases"].as_object().map(serde_json::Map::len),
                Some(QueryPhase::ALL.len())
            );
        }
        let bytes = serde_json::to_vec(&json).expect("serialize").len();
        assert!(
            bytes <= MAX_DIAGNOSTIC_RECORD_BYTES,
            "{bytes} bytes: {json}"
        );
        let one_more = serde_json::to_vec(&record.to_json_listing(MAX_RECORD_FANOUT_SLICES + 1))
            .expect("serialize")
            .len();
        assert!(
            one_more > MAX_DIAGNOSTIC_RECORD_BYTES,
            "{one_more} bytes with one more entry: the cap is not the largest that fits"
        );

        // N + 1 slices and nothing omitted before: N listed, one counted.
        let mut fanout = record.timings.fanout.clone().expect("fanout");
        fanout.slices_omitted = 0;
        let counted = QueryDiagnosticRecord {
            timings: TimingsSnapshot {
                fanout: Some(fanout),
                ..record.timings.clone()
            },
            ..record
        }
        .to_json();
        assert_eq!(
            counted["timings"]["fanout"]["slices"]
                .as_array()
                .map(Vec::len),
            Some(MAX_RECORD_FANOUT_SLICES)
        );
        assert_eq!(
            counted["timings"]["fanout"]["slicesOmitted"].as_u64(),
            Some(1)
        );
    }
}
