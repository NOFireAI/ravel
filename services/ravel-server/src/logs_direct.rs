//! OTLP/HTTP log requests decoded straight to columnar pieces (ADR-5213).
//!
//! With `--logs-direct-decode` on, `POST /v1/logs` walks the request's
//! protobuf bytes once with [`ravel_otlp::logs_direct::walk_logs`] (an
//! identity body as one slice, a gzip body as its inflate chunks) into one
//! [`ColumnarLogBatch`] piece per shard, and
//! [`crate::logs_ingest::handle_export_logs_walked`] submits the pieces
//! through `LogIngestRouter::submit_pieces`. A request the walker does not
//! take runs today's prost path on the same bytes, and so does one whose
//! pieces the router hands back for a shard count that moved between the
//! peek here and the submit. Each such fallback is counted by
//! [`FallbackReason`] and rendered on `/metrics` as
//! `ravel_ingest_logs_direct_decode_fallbacks_total`; a request written as
//! pieces counts on `ravel_ingest_logs_direct_decode_requests_total`.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use ravel_ipcrypt::rules::TenantRules;
use ravel_logseg::{ColumnarLogBatch, LogSegError, RlogConfig};
use ravel_otlp::logs_direct::{
    BailReason, RequestBytes, WalkConfig, WalkOutcome, Walked, walk_logs,
};
use ravel_types::TenantId;
use ravel_types::logstream::LogStreamId;

use crate::logs_ingest::LogIngestState;

/// Whether the OTLP/HTTP logs handler walks a request into pieces
/// (`--logs-direct-decode`). On unless set to `false`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DirectDecode {
    Off,
    #[default]
    On,
}

/// Why a request the direct path started took today's row path instead.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum FallbackReason {
    /// The walker did not take the request. An IPCrypt rule set that could
    /// not be resolved is counted as [`BailReason::IpcryptRules`], since the
    /// walker takes only a tenant whose set is known to be empty.
    Bail(BailReason),
    /// `submit_pieces` handed the pieces back: the tenant's route view gave
    /// another shard count than the one they were split for.
    ShardCountMismatch,
    /// Removing the rows of a stream the active-stream cap turned away from a
    /// piece failed in `ColumnarLogBatch::slice` or `append`, or met a row
    /// whose stream reference is out of range ([`retain_admitted`]). The kept
    /// rows are a subset of a piece the walker built, so no request is known
    /// to reach it.
    PieceFilter,
}

/// One counter per [`BailReason`], then one each for the two others.
const FALLBACK_SLOTS: usize = BailReason::ALL.len() + 2;

impl FallbackReason {
    /// Every reason, in the order `/metrics` renders them.
    pub fn all() -> impl Iterator<Item = FallbackReason> {
        BailReason::ALL
            .iter()
            .map(|&reason| FallbackReason::Bail(reason))
            .chain([
                FallbackReason::ShardCountMismatch,
                FallbackReason::PieceFilter,
            ])
    }

    /// The `reason` label value: the walker's own label for a bail.
    pub fn as_str(self) -> &'static str {
        match self {
            FallbackReason::Bail(reason) => reason.as_str(),
            FallbackReason::ShardCountMismatch => "shard_count_mismatch",
            FallbackReason::PieceFilter => "piece_filter",
        }
    }

    fn slot(self) -> Option<usize> {
        match self {
            FallbackReason::Bail(reason) => BailReason::ALL.iter().position(|&r| r == reason),
            FallbackReason::ShardCountMismatch => Some(BailReason::ALL.len()),
            FallbackReason::PieceFilter => Some(BailReason::ALL.len() + 1),
        }
    }
}

/// The direct-decode switch and its counters. One per process, carried in
/// [`crate::normalize_reject_metrics::NormalizeRejectMetrics`], which every
/// ingest surface and the `/metrics` renderer already share.
#[derive(Debug)]
pub struct LogsDirectDecode {
    switch: DirectDecode,
    /// The distinct-column cap a piece is built under: the writer's
    /// `max_dynamic_columns`, which the log flush keeps at
    /// `RlogConfig::default()`'s (`flush_rlog_config` in ravel-ingest), so a
    /// piece never carries more distinct columns than an object keeps.
    max_columns: usize,
    direct_requests: AtomicU64,
    fallbacks: [AtomicU64; FALLBACK_SLOTS],
}

impl Default for LogsDirectDecode {
    fn default() -> Self {
        Self::new(DirectDecode::default())
    }
}

impl LogsDirectDecode {
    pub fn new(switch: DirectDecode) -> Self {
        LogsDirectDecode {
            switch,
            max_columns: RlogConfig::default().max_dynamic_columns,
            direct_requests: AtomicU64::new(0),
            fallbacks: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }

    pub fn enabled(&self) -> bool {
        self.switch == DirectDecode::On
    }

    /// The distinct-column cap each piece is built under.
    pub fn max_columns(&self) -> usize {
        self.max_columns
    }

    /// Requests whose pieces `submit_pieces` took.
    pub fn direct_requests(&self) -> u64 {
        self.direct_requests.load(Ordering::Relaxed)
    }

    /// Requests that fell back to the row path for `reason`.
    pub fn fallbacks(&self, reason: FallbackReason) -> u64 {
        reason
            .slot()
            .and_then(|slot| self.fallbacks.get(slot))
            .map_or(0, |count| count.load(Ordering::Relaxed))
    }

    pub(crate) fn record_direct(&self) {
        self.direct_requests.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_fallback(&self, reason: FallbackReason) {
        if let Some(count) = reason.slot().and_then(|slot| self.fallbacks.get(slot)) {
            count.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// A request the walker took, with what the handler needs to write it.
pub struct WalkedRequest {
    pub(crate) walked: Walked,
    /// The shard count the pieces are split for.
    pub(crate) shard_count: u32,
    /// The tenant's IPCrypt rule set, empty by construction.
    pub(crate) rules: Arc<TenantRules>,
}

impl WalkedRequest {
    pub fn walked(&self) -> &Walked {
        &self.walked
    }

    pub fn shard_count(&self) -> u32 {
        self.shard_count
    }
}

/// The outcome of [`walk_request`].
pub enum Walk {
    Walked(Box<WalkedRequest>),
    Bail(BailReason),
}

/// Walks one request's bytes for `tenant`, reading normalization's inputs
/// from `state`: its limits, the tenant's IPCrypt rule set (looked up and
/// checked empty before the walk, a non-empty or unresolvable set bailing as
/// [`BailReason::IpcryptRules`]), and `ingest_ts_ns`, the one clock reading
/// the handler then admits and writes the request under. The pieces are split
/// for the shard count the router's cached route view gives
/// (`peek_shard_count`), or its configured default when the view is missing
/// or stale; `submit_pieces` checks that count against the view it routes
/// with. Charges, admits and writes nothing.
pub fn walk_request(
    state: &LogIngestState,
    tenant: &TenantId,
    bytes: RequestBytes<'_>,
    ingest_ts_ns: i64,
) -> Walk {
    let rules = match state.ipcrypt.rules_for(tenant) {
        Ok(rules) if rules.is_empty() => rules,
        _ => return Walk::Bail(BailReason::IpcryptRules),
    };
    let shard_count = state
        .router
        .peek_shard_count(tenant.hash())
        .unwrap_or_else(|| state.router.shard_count());
    let cfg = WalkConfig {
        limits: &state.limits,
        rules: &rules,
        ingest_ts_ns,
        shard_count,
        max_columns: state.normalize_metrics.logs_direct().max_columns(),
    };
    match walk_logs(bytes, &cfg) {
        WalkOutcome::Walked(walked) => Walk::Walked(Box::new(WalkedRequest {
            walked,
            shard_count,
            rules,
        })),
        WalkOutcome::Bail(reason) => Walk::Bail(reason),
    }
}

/// `pieces` with the rows of every stream outside `admitted` removed, each
/// piece's remaining rows kept in order. A piece left with no row is dropped.
/// A piece's rows are sorted by stream id (the walker's order), so each
/// stream's rows are one run, and a piece that loses some is rebuilt from
/// [`ColumnarLogBatch::slice`]s of the runs it keeps, joined with
/// [`ColumnarLogBatch::append`]. A row of such a piece whose stream
/// reference is past the piece's streams is refused with
/// [`LogSegError::MalformedColumnarBatch`] rather than dropped.
pub(crate) fn retain_admitted(
    pieces: Vec<(u32, ColumnarLogBatch)>,
    admitted: &HashSet<LogStreamId>,
) -> Result<Vec<(u32, ColumnarLogBatch)>, LogSegError> {
    let mut out = Vec::with_capacity(pieces.len());
    for (shard, piece) in pieces {
        let keep: Vec<bool> = piece
            .stream_ids
            .iter()
            .map(|id| admitted.contains(id))
            .collect();
        if keep.iter().all(|&k| k) {
            out.push((shard, piece));
            continue;
        }
        let mut runs = Vec::new();
        let mut start = None;
        for (row, &stream) in piece.stream_refs.iter().enumerate() {
            let kept = *keep.get(stream as usize).ok_or_else(|| {
                LogSegError::MalformedColumnarBatch(format!(
                    "stream_refs[{row}] = {stream} is past the piece's {} streams",
                    keep.len()
                ))
            })?;
            match (kept, start) {
                (true, None) => start = Some(row),
                (false, Some(from)) => {
                    runs.push(from..row);
                    start = None;
                }
                _ => {}
            }
        }
        if let Some(from) = start {
            runs.push(from..piece.stream_refs.len());
        }
        let mut rebuilt: Option<ColumnarLogBatch> = None;
        for run in runs {
            let slice = piece.slice(run)?;
            match rebuilt.as_mut() {
                None => rebuilt = Some(slice),
                Some(batch) => batch.append(&slice)?,
            }
        }
        if let Some(batch) = rebuilt {
            out.push((shard, batch));
        }
    }
    Ok(out)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;

    use super::*;

    /// Every bail reason has its own counter slot, distinct from the two
    /// server-side reasons, and `all` lists each reason once. The match
    /// names every `BailReason` variant, so a variant added to the walker
    /// fails to compile here until this module counts it.
    #[test]
    fn every_fallback_reason_has_its_own_slot() {
        let slots: HashSet<usize> = FallbackReason::all()
            .map(|reason| reason.slot().expect("a slot"))
            .collect();
        assert_eq!(slots.len(), FALLBACK_SLOTS);
        assert_eq!(FallbackReason::all().count(), FALLBACK_SLOTS);
        for reason in BailReason::ALL {
            match reason {
                BailReason::Truncated
                | BailReason::BadVarint
                | BailReason::BadKey
                | BailReason::Group
                | BailReason::WireType
                | BailReason::DuplicateField
                | BailReason::InvalidUtf8
                | BailReason::EntityRefs
                | BailReason::TooManyRecords
                | BailReason::ResolvedLabelBytes
                | BailReason::TooManyResourceAttributes
                | BailReason::TooManyScopeAttributes
                | BailReason::TooManyAttributes
                | BailReason::AttributeKeyTooLong
                | BailReason::AttributeValueTooLong
                | BailReason::MissingValue
                | BailReason::StrindexValue
                | BailReason::BodyTooLong
                | BailReason::NonStringBody
                | BailReason::FutureSkew
                | BailReason::TooOld
                | BailReason::Severity
                | BailReason::IdLength
                | BailReason::EmptyGroup
                | BailReason::StructuredValue
                | BailReason::IpcryptRules
                | BailReason::ColumnCap
                | BailReason::StreamCollision
                | BailReason::TooLarge
                | BailReason::NoShards
                | BailReason::AppenderRefused => {}
            }
        }
        let labels: HashSet<&str> = FallbackReason::all().map(FallbackReason::as_str).collect();
        assert_eq!(labels.len(), FALLBACK_SLOTS, "labels are distinct");
    }

    /// [`request_message`] encoded, with no stream of its own column.
    fn request(streams: &[usize]) -> Vec<u8> {
        use prost::Message as _;
        request_message(streams, None).encode_to_vec()
    }

    /// A request of one `ResourceLogs` per entry of `streams` (its
    /// `service.name`), three records each, every value a scalar. The records
    /// of stream `alone`, if given, also carry an `alone.only` attribute that
    /// no other stream's records have.
    fn request_message(streams: &[usize], alone: Option<usize>) -> ExportLogsServiceRequest {
        use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
        use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
        use opentelemetry_proto::tonic::resource::v1::Resource;
        let string = |key: &str, value: String| KeyValue {
            key: key.to_string(),
            value: Some(AnyValue {
                value: Some(any_value::Value::StringValue(value)),
            }),
            ..Default::default()
        };
        ExportLogsServiceRequest {
            resource_logs: streams
                .iter()
                .map(|&stream| ResourceLogs {
                    resource: Some(Resource {
                        attributes: vec![string("service.name", format!("svc-{stream}"))],
                        ..Default::default()
                    }),
                    scope_logs: vec![ScopeLogs {
                        log_records: (0..3)
                            .map(|i| LogRecord {
                                time_unix_nano: TS_NS as u64 + (stream * 3 + i) as u64,
                                observed_time_unix_nano: TS_NS as u64,
                                severity_number: 9,
                                body: Some(AnyValue {
                                    value: Some(any_value::Value::StringValue(format!(
                                        "line {i} of {stream}"
                                    ))),
                                }),
                                attributes: std::iter::once(string(
                                    "route",
                                    format!("/r/{stream}/{i}"),
                                ))
                                .chain(
                                    (alone == Some(stream))
                                        .then(|| string("alone.only", format!("{stream}-{i}"))),
                                )
                                .collect(),
                                ..Default::default()
                            })
                            .collect(),
                        ..Default::default()
                    }],
                    ..Default::default()
                })
                .collect(),
        }
    }

    const TS_NS: i64 = 1_767_225_600_000_000_000;

    fn walk(bytes: &[u8]) -> Walked {
        walk_over(bytes, 2)
    }

    fn walk_over(bytes: &[u8], shard_count: u32) -> Walked {
        let limits = ravel_otlp::LogIngestLimits::default();
        let rules = TenantRules::none();
        let cfg = WalkConfig {
            limits: &limits,
            rules: &rules,
            ingest_ts_ns: TS_NS,
            shard_count,
            max_columns: RlogConfig::default().max_dynamic_columns,
        };
        match walk_logs(RequestBytes::Contiguous(bytes), &cfg) {
            WalkOutcome::Walked(walked) => walked,
            WalkOutcome::Bail(reason) => panic!("the walk bailed: {reason:?}"),
        }
    }

    /// `retain_admitted` over a request's pieces keeps exactly the admitted
    /// streams' rows: its output equals the pieces the walk builds from a
    /// request holding only those streams. The fixture drops streams from
    /// the middle of a piece, so a piece is rebuilt from more than one run.
    /// Admitting every stream returns the pieces unchanged, and admitting
    /// none returns no piece.
    #[test]
    fn retain_admitted_keeps_exactly_the_admitted_streams() {
        let all = [0, 1, 2, 3, 4, 5, 6, 7];
        let kept = [0, 2, 3, 5, 7];
        let full = walk(&request(&all));
        let want = walk(&request(&kept));
        let admitted: HashSet<LogStreamId> = want.streams.iter().map(|s| s.stream_id).collect();
        let rebuilt_from_runs = full.pieces.iter().any(|(_, piece)| {
            let flags: Vec<bool> = piece
                .stream_refs
                .iter()
                .map(|&s| {
                    piece
                        .stream_ids
                        .get(s as usize)
                        .is_some_and(|id| admitted.contains(id))
                })
                .collect();
            flags.windows(3).any(|w| w[0] && !w[1] && w[2])
                || flags.windows(2).filter(|w| w[0] != w[1]).count() > 1
        });
        assert!(
            rebuilt_from_runs,
            "some piece keeps two runs around a dropped one"
        );
        let retained = retain_admitted(full.pieces.clone(), &admitted).expect("retain");
        assert_eq!(retained, want.pieces);

        let every: HashSet<LogStreamId> = full.streams.iter().map(|s| s.stream_id).collect();
        assert_eq!(
            retain_admitted(full.pieces.clone(), &every).expect("retain"),
            full.pieces
        );
        assert!(
            retain_admitted(full.pieces, &HashSet::new())
                .expect("retain")
                .is_empty()
        );
    }

    /// A dropped stream that owns a column no other stream has takes the
    /// column with it: walked into one piece and filtered, the result equals
    /// `ColumnarLogBatch::try_from_rows` over the surviving rows (the row
    /// path's normalized records of the other streams, stably sorted by
    /// stream id). The dropped stream sits between kept ones, so the piece is
    /// rebuilt from two runs.
    #[test]
    fn retain_admitted_drops_a_column_only_a_dropped_stream_has() {
        let all: Vec<usize> = (0..8).collect();
        let mut ids: Vec<(LogStreamId, usize)> = all
            .iter()
            .map(|&s| (walk(&request(&[s])).streams[0].stream_id, s))
            .collect();
        ids.sort();
        let (dropped_id, dropped) = ids[ids.len() / 2];
        let message = request_message(&all, Some(dropped));
        let full = walk_over(&prost::Message::encode_to_vec(&message), 1);
        let [(0, piece)] = full.pieces.as_slice() else {
            panic!("one shard, one piece: {:?}", full.pieces.len());
        };
        let has_alone =
            |batch: &ColumnarLogBatch| batch.dyn_columns.iter().any(|c| c.name == "alone.only");
        assert!(has_alone(piece), "the dropped stream owns a column");
        let dropped_ref = piece
            .stream_ids
            .iter()
            .position(|id| *id == dropped_id)
            .expect("the dropped stream is in the piece") as u32;
        assert!(
            piece.stream_refs.first() != Some(&dropped_ref)
                && piece.stream_refs.last() != Some(&dropped_ref),
            "kept rows on both sides of the dropped run"
        );
        let admitted: HashSet<LogStreamId> = ids
            .iter()
            .map(|&(id, _)| id)
            .filter(|&id| id != dropped_id)
            .collect();

        let retained = retain_admitted(full.pieces.clone(), &admitted).expect("retain");

        let mut rows: Vec<_> = ravel_otlp::normalize_logs(
            message,
            &ravel_otlp::LogIngestLimits::default(),
            &TenantRules::none(),
            TS_NS,
        )
        .records
        .into_iter()
        .filter(|r| r.stream_id != dropped_id)
        .collect();
        assert_eq!(rows.len(), 21, "seven streams of three records");
        rows.sort_by_key(|r| r.stream_id);
        let want = ColumnarLogBatch::try_from_rows(&rows).expect("try_from_rows");
        assert!(!has_alone(&want));
        assert_eq!(retained, vec![(0, want)]);
    }

    /// A row whose stream reference is past its piece's streams is refused
    /// with a typed error naming the row, which the caller answers with the
    /// `piece_filter` fallback, rather than dropped from the piece.
    #[test]
    fn retain_admitted_refuses_an_out_of_range_stream_ref() {
        let full = walk(&request(&[0, 1, 2, 3, 4, 5]));
        let (shard, mut piece) = full.pieces[0].clone();
        assert!(piece.stream_ids.len() > 1, "a piece of several streams");
        let last = piece.num_rows - 1;
        let streams = piece.stream_ids.len();
        piece.stream_refs[last] = streams as u32;
        let admitted: HashSet<LogStreamId> = piece.stream_ids[1..].iter().copied().collect();
        match retain_admitted(vec![(shard, piece)], &admitted) {
            Err(LogSegError::MalformedColumnarBatch(message)) => assert_eq!(
                message,
                format!("stream_refs[{last}] = {streams} is past the piece's {streams} streams")
            ),
            other => panic!("an out-of-range stream ref was not refused: {other:?}"),
        }
    }

    #[test]
    fn counters_count_per_reason() {
        let direct = LogsDirectDecode::new(DirectDecode::On);
        direct.record_fallback(FallbackReason::Bail(BailReason::StructuredValue));
        direct.record_fallback(FallbackReason::Bail(BailReason::StructuredValue));
        direct.record_fallback(FallbackReason::ShardCountMismatch);
        direct.record_direct();
        assert_eq!(
            direct.fallbacks(FallbackReason::Bail(BailReason::StructuredValue)),
            2
        );
        assert_eq!(direct.fallbacks(FallbackReason::ShardCountMismatch), 1);
        assert_eq!(direct.fallbacks(FallbackReason::PieceFilter), 0);
        assert_eq!(direct.direct_requests(), 1);
        assert!(direct.enabled());
        assert!(LogsDirectDecode::default().enabled());
        assert!(!LogsDirectDecode::new(DirectDecode::Off).enabled());
        assert_eq!(
            direct.max_columns(),
            1_000,
            "the writer's default max_dynamic_columns"
        );
    }
}
