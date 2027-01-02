//! One actor per log shard: actor-local buffering, pipelined flush, and the
//! pinned-identity commit sequence, the log-pipeline counterpart of
//! [`crate::shard`] (docs/ingest.md "Shard actor", docs/catalog-and-mvcc.md
//! "Pinned flush identity" and "Commit sequence").
//!
//! Buffer ownership and flush execution are split (ADR-0067 decision 1): the
//! actor is the single-threaded owner of buffered state and, at flush trigger,
//! pins the flush's identity and moves its `LogTenantBuf` (including its
//! waiters and its ADR-0069 byte charges) into a task spawned onto
//! [`LogFlushCtx::run_flush`], then keeps draining its channel.
//! `max_inflight_flushes` (ADR-0067 decision 2) bounds how many such tasks may
//! run at once per shard via a semaphore acquired INSIDE the spawned task
//! (issue #1641): the actor spawns and returns, so a stalled flush -- a tenant
//! whose S3 key prefix is being throttled -- parks only its own task on the
//! permit, never the actor, so every co-resident tenant's age tick and channel
//! drain keep running. Backpressure at the bound propagates through the
//! ADR-0069 byte budget (charges held until a flush completes), not through
//! parking the actor; ADR-1642 supersedes ADR-0067 decision 2 with that. The
//! permit wait is measured as its own span (`flush_permit_wait_ns`, issue #865)
//! inside the task. This ports ADR-0067 decisions 1 and 2 from the metrics
//! [`crate::shard`]; the adaptive flush delay (decision 3) is metrics-only and
//! deliberately absent here (the age trigger stays the fixed
//! `max_flush_delay`/`max_flush_delay_idle`, plus the opt-in ADR-1737
//! sub-floor hold shared with the metrics actor, in
//! [`LogShardActor::age_threshold_ns`]).
//!
//! The divergences from the metrics shard actor are otherwise deliberate and
//! narrow: the buffer holds [`NormalizedLogRecord`]s instead of points, the
//! flush builds an RLOG object with [`RlogWriter`] instead of an RSEG segment,
//! and identity is a `stream_id` rather than a `series_id`. One difference is
//! worth restating: a merge of one shape into a buffer of the same shape runs
//! no stream-identity collision check. Unlike
//! [`crate::shard::TenantBuf::merge`]'s ADR-0005 series-id check, the
//! fail-loud check for logs runs at flush (`check_stream_attrs` over a row
//! buffer, the writer's directory merge over columnar batches), which the
//! flush step maps to [`LogWriteError::StreamIdCollision`]. A merge of the
//! other shape converts the buffer's row side into batches (ADR-5213 decision
//! 6), and only that merge checks at merge time: the row side against itself,
//! as the flush would, and against the columnar side's blobs, refusing the
//! incoming write on a conflict (`convert_row_side`).

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;

use bytes::Bytes;
use ravel_commit::keys;
use ravel_commit::publish::{self, PublishError, RetryPolicy};
use ravel_commit::record::{self, NewCommitRecord};
use ravel_commit::rng::RngSource;
#[cfg(test)]
use ravel_logseg::LogRecord;
use ravel_logseg::body_path::encode_body_path;
use ravel_logseg::footer::{SortDescriptor, VERSION_6, WriteVersion};
use ravel_logseg::record::canonical_value_bytes;
use ravel_logseg::{
    BodyPathColumn, BodyPathType, ColumnarLogBatch, DynCells, DynColumn, FieldType, LogRowRef,
    LogSegError, ObjectIdentity, RlogConfig, RlogWriter, StrColumnDict, VAR_BYTES_MAX, VarBytes,
};
use ravel_object_store::{ObjectStoreBackend, RequestTally};
use ravel_otlp::logs_normalize::NormalizedLogRecord;
use ravel_proto::commit::v1::CommitRecord;
use ravel_types::logstream::{AttrValue, LogStreamId};
use ravel_types::{CommitToken, Signal, TenantHash, TenantId, shard_for_log};

use crate::indexed_fields::{DeclaredColumns, IndexedFieldsOverlay};
use crate::log_coalesce::PieceTail;
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::task::{self, JoinError, JoinSet};
use tokio::time::Duration;
use uuid::Uuid;

use crate::acked_rows::{AckedLossCause, AckedRuns};
use crate::budget::{BufferBudgetCeiling, IngestByteCharge};
use crate::clock::Clock;
use crate::compat::{
    CompatPublishRefusal, PublishGrant, PutAbort, stale_view_wait, warn_publish_refused,
};
use crate::config::{
    DrainIntent, FlushClockError, IngestConfig, LagCheck, MAX_FLUSH_ALL_PASSES,
    MAX_FLUSH_CLOCK_HOLD_NS, StoreClockLag, checked_ingest_hour_bucket, duration_nanos_saturating,
    grant_deadline_ns, idle_age_threshold, memory_backstop_crossed, object_backstop_crossed,
    size_trigger_fires, store_clock_lag,
};
use crate::deferral::{DEFERRAL_CAP_ABANDONED, DeferralCapFlag, deferral_cap_reached};
use crate::flush_log::{CommittedFlush, EndedCall, FlushLog, outcome_of};
use crate::flush_requests::FlushPut;
use crate::flush_share::TenantFlushShares;
use crate::format_floor::{
    BelowFormatFloor, FormatFamily, warn_flush_refused, warn_flush_written_below,
};
use crate::generation::{
    FloorCheck, FlushScope, HandBackArrival, HandBackReason, HandedBack, HoldState,
    STALE_VIEW_ABANDONED, ScanCheck, StaleViewHold, mismatch_retry_spent, reread_and_check,
    send_hand_back,
};
use crate::log_declared_stats::{DeclaredStatAccum, declared_type_tag};
use crate::log_error::LogWriteError;
use crate::log_latency::{FlushPhase, StrictAckPhase, elapsed_ns};
use crate::log_metrics::{LinesRefusedReason, LogIngestMetrics};
use crate::log_router::partition_columnar;
use crate::metrics::FlushTrigger;
use crate::shard::{InPlaceCause, InPlaceWarnings};
#[cfg(feature = "stage-timing")]
use crate::stage_timing::{
    EncodeCpuSplit, EncodeJobCpu, EncodeSplit, EncodeTimer, LogCpuStage, LogStage, LogStageTimings,
    PollCpu,
};
use crate::storage_layout::{WriterLayout, writer_layout};
use crate::unwritten_age::{FlushRows, HandedArrival, OpenFlush, ShardUnwritten};
use crate::write_gate::{GATE_DEADLINE_MESSAGE, WriteGateSlot};
use ravel_cpu_gate::WriteSite;

pub(crate) type LogAck = oneshot::Sender<Result<CommitToken, LogWriteError>>;

/// One shard's share of a row-major write, carrying the [`est_record_bytes`]
/// sum the router already computed to charge the byte budget, so the shard
/// buffers it without walking every record's attributes a second time.
#[derive(Debug, Default)]
pub(crate) struct ShardRecords {
    records: Vec<NormalizedLogRecord>,
    est_bytes: usize,
}

impl ShardRecords {
    /// Appends `record`, whose [`est_record_bytes`] the caller computed as
    /// `est_bytes`.
    pub(crate) fn push(&mut self, record: NormalizedLogRecord, est_bytes: usize) {
        self.records.push(record);
        self.est_bytes += est_bytes;
    }

    fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    pub(crate) fn len(&self) -> usize {
        self.records.len()
    }

    /// The [`est_record_bytes`] sum of the records.
    pub(crate) fn est_bytes(&self) -> usize {
        self.est_bytes
    }
}

impl From<Vec<NormalizedLogRecord>> for ShardRecords {
    fn from(records: Vec<NormalizedLogRecord>) -> Self {
        let est_bytes = records.iter().map(est_record_bytes).sum();
        Self { records, est_bytes }
    }
}

pub(crate) enum LogShardMsg {
    Write {
        tenant: TenantId,
        records: ShardRecords,
        ack: Option<LogAck>,
        /// This request's global ingest-byte-budget charge (ADR-0069), held in
        /// the tenant buffer until it flushes, then dropped -- refunding the
        /// bytes -- when the flush's outcome is reached. `None` only for a test
        /// write that bypasses the budget; production charges via
        /// [`crate::LogIngestRouter`].
        charge: Option<Arc<IngestByteCharge>>,
        /// Set for a [`crate::WriteMode::StrictArrival`] write that carries an
        /// ack: the actor opens the tenant's flush on arrival rather than on
        /// the age tick (ADR-2793 decision 2).
        arrival: bool,
    },
    /// The columnar counterpart of [`LogShardMsg::Write`] (ADR-0109 decision
    /// 5): one already-partitioned [`ColumnarLogBatch`] for this shard,
    /// buffered column-major and pushed to the writer with
    /// [`RlogWriter::push_columnar`] at flush. A tenant buffer that holds
    /// row-major records converts them into batches ahead of this one, and a
    /// columnar buffer converts a row write it receives (ADR-5213 decision 6).
    WriteColumnar {
        tenant: TenantId,
        /// Boxed to keep the enum small: a [`ColumnarLogBatch`] is far larger
        /// than the other variants, and boxing moves that size off every
        /// `LogShardMsg` the channel carries.
        batch: Box<ColumnarLogBatch>,
        ack: Option<LogAck>,
        /// This request's ADR-0069 byte-budget charge, held until flush exactly
        /// as [`LogShardMsg::Write`]'s `charge` is.
        charge: Option<Arc<IngestByteCharge>>,
        /// As [`LogShardMsg::Write`]'s `arrival`.
        arrival: bool,
    },
    /// Records a retiring shard handed back at flush open instead of writing
    /// them outside the scan set of the hour they would have pinned (ADR-1642
    /// scan-set amendment), routed to this shard under the tenant's current
    /// generation. Already admitted and charged; no strict waiter rides along.
    HandBack {
        tenant: TenantId,
        payload: FlushPayload,
        /// How each of `payload`'s rows was acknowledged, in the same order.
        acked: AckedRuns,
        charges: Vec<Arc<IngestByteCharge>>,
        arrival: HandBackArrival,
        /// Keeps the oldest unwritten age at these rows' arrival until the
        /// receiving actor has them.
        unwritten: HandedArrival,
    },
    /// Flush every buffered tenant now, regardless of size/age thresholds.
    FlushNow { done: oneshot::Sender<()> },
    /// Flush every buffered tenant, then stop the actor loop.
    Shutdown { done: oneshot::Sender<()> },
}

/// Estimated buffered byte cost of one attribute value, for the process-wide
/// ingest byte budget it feeds
/// (ADR-0069). Every container charges its per-element struct header at its own
/// nesting level, not only at the top: a `Map` charges
/// `size_of::<(String, AttrValue)>()` per entry and a `List` charges
/// `size_of::<AttrValue>()` per item, each in addition to the recursive cost of
/// the contained value. The buffer holds those structs whatever the leaf bytes
/// contain, so counting leaf bytes alone would undercharge a nested value
/// against the shared ceiling by the header width at every level below the top
/// (up to ~56x for a wide `Map` of one-byte values). This is a sizing estimate
/// only, not the RLOG encoder's exact output.
fn attr_value_len(value: &AttrValue) -> usize {
    match value {
        AttrValue::Str(s) => s.len(),
        AttrValue::Bytes(b) => b.len(),
        AttrValue::I64(_) | AttrValue::F64(_) => 8,
        AttrValue::Bool(_) => 1,
        AttrValue::List(items) => items
            .iter()
            .map(|v| size_of::<AttrValue>() + attr_value_len(v))
            .sum(),
        AttrValue::Map(entries) => entries
            .iter()
            .map(|(k, v)| size_of::<(String, AttrValue)>() + k.len() + attr_value_len(v))
            .sum(),
    }
}

/// Estimated buffered byte cost of one record, per the `est_bytes` rule
/// (docs/ingest.md, mirroring [`crate::shard::TenantBuf::merge`]'s register):
/// the two string fields, the stream_attrs blob, every attribute key/value
/// encoded length, plus a fixed 32 covering the two i64 timestamps,
/// severity_num, flags, and the optional trace/span ids. A `target_bytes`
/// flush-trigger estimate, not a byte-exact accounting of the RLOG output.
///
/// Each attribute also costs its `(String, AttrValue)` pair header, the log
/// analogue of the `size_of::<Label>()` term [`crate::shard::TenantBuf::merge`]
/// and [`crate::value::IngestPoint::est_charge_bytes`] apply per label: the
/// buffer holds that struct whatever the key and value bytes contain, and all
/// three signals charge the one process-wide byte budget (ADR-0069), so leaving
/// the header term out here would undercharge the shared ceiling on exactly the
/// attribute-heavy records it exists to bound while metrics charge it honestly.
pub(crate) fn est_record_bytes(rec: &NormalizedLogRecord) -> usize {
    let attr_bytes: usize = rec
        .attrs
        .iter()
        .map(|(k, v)| size_of::<(String, AttrValue)>() + k.len() + attr_value_len(v))
        .sum();
    rec.body.len() + rec.severity_text.len() + rec.stream_attrs.len() + attr_bytes + 32
}

/// The bytes a [`ColumnarLogBatch`] holds, charged against the process-wide
/// ingest byte budget (ADR-0069) and added to a columnar shard buffer's
/// `est_bytes` (ADR-5200 decision 1). Every term is the length, not the
/// capacity, of a buffer the batch owns, times its element width, so the
/// figure depends only on the batch's content:
///
/// - the [`ColumnarLogBatch`] struct itself, once per batch: a buffer holds
///   its batches in a `Vec`, one struct each, and small pieces stay separate
///   until their run reaches the coalesce marks ([`crate::log_coalesce`]);
/// - the fixed per-row columns: `ts_ns` and `observed_ts_ns` at 8 bytes,
///   `severity_num` at 1, `flags` at 4 and `stream_refs` at 4, per entry;
/// - `body` and `severity_text`: their value bytes plus 4 per offset (one per
///   row and the leading one);
/// - `trace_id` and `span_id`: their packed bytes plus their validity bitmaps;
/// - the stream directory: one `LogStreamId` and one `Vec<u8>` header per
///   distinct stream, plus each distinct `stream_attrs` blob's bytes once;
/// - per dynamic column: its [`DynColumn`] struct, its name's bytes once, its
///   validity bitmap, and its cells ([`cells_held_bytes`]);
/// - `dyn_col_dicts`: one `Option<StrColumnDict>` per entry, and for a present
///   dictionary one `Vec<u8>` header plus the bytes of each distinct value
///   and 4 per id;
/// - `residual_attrs`: one `Vec` header per row, and per entry the
///   `(String, AttrValue)` pair it holds, its key bytes and its
///   [`attr_value_len`].
///
/// The row path's [`est_record_bytes`] is a different figure on purpose: a
/// row buffer holds a `(String, AttrValue)` pair per attribute and the
/// stream blob per record, a columnar batch holds neither per cell. Rows a
/// columnar buffer converts ([`convert_row_side`]) keep the
/// [`est_record_bytes`] charge they were admitted with, which is also what
/// the buffer's `est_bytes` adds for them.
pub(crate) fn est_columnar_bytes(batch: &ColumnarLogBatch) -> usize {
    let fixed = size_of::<ColumnarLogBatch>()
        + batch.ts_ns.len() * size_of::<i64>()
        + batch.observed_ts_ns.len() * size_of::<i64>()
        + batch.severity_num.len() * size_of::<u8>()
        + batch.flags.len() * size_of::<u32>()
        + batch.stream_refs.len() * size_of::<u32>();
    let text = var_bytes_held(&batch.body) + var_bytes_held(&batch.severity_text);
    let ids = batch.trace_id.len()
        + batch.trace_id_validity.bytes().len()
        + batch.span_id.len()
        + batch.span_id_validity.bytes().len();
    let streams = batch.stream_ids.len() * size_of::<LogStreamId>()
        + batch.stream_attrs.len() * size_of::<Vec<u8>>()
        + batch.stream_attrs.iter().map(Vec::len).sum::<usize>();
    let columns: usize = batch
        .dyn_columns
        .iter()
        .map(|col| {
            size_of::<DynColumn>()
                + col.name.len()
                + col.validity.bytes().len()
                + cells_held_bytes(&col.cells)
        })
        .sum();
    let dicts: usize = batch.dyn_col_dicts.len() * size_of::<Option<StrColumnDict>>()
        + batch
            .dyn_col_dicts
            .iter()
            .flatten()
            .map(|d| {
                d.distinct.len() * size_of::<Vec<u8>>()
                    + d.distinct.iter().map(Vec::len).sum::<usize>()
                    + d.ids.len() * size_of::<u32>()
            })
            .sum::<usize>();
    let residual: usize = batch.residual_attrs.len() * size_of::<Vec<(String, AttrValue)>>()
        + batch
            .residual_attrs
            .iter()
            .flatten()
            .map(|(k, v)| size_of::<(String, AttrValue)>() + k.len() + attr_value_len(v))
            .sum::<usize>();
    fixed + text + ids + streams + columns + dicts + residual
}

/// The charge for the columns the writer builds for `paths` over a batch of
/// `rows` rows whose bodies are `body_bytes` long together, counted as
/// [`est_columnar_bytes`] counts a batch's own dynamic columns, by length and
/// without the spare capacity of a column that grew by doubling: the [`DynColumn`]
/// struct, the name, the validity bitmap, which covers null rows too, and the
/// cells by length, taken as if no row were null. The string values of every
/// path together are at most the bodies' bytes, because each is a different
/// token of a body and unescaping one never lengthens it.
fn body_cells_held_bytes(paths: &[BodyPathColumn], rows: usize, body_bytes: usize) -> usize {
    if paths.is_empty() {
        return 0;
    }
    let columns: usize = paths
        .iter()
        .map(|p| {
            let cells = match p.ty {
                BodyPathType::Str => (rows + 1) * size_of::<u32>(),
                BodyPathType::I64 => rows * size_of::<i64>(),
                BodyPathType::Bool => rows * size_of::<bool>(),
            };
            size_of::<DynColumn>() + encode_body_path(&p.path).len() + rows.div_ceil(8) + cells
        })
        .sum();
    let strings = paths.iter().any(|p| p.ty == BodyPathType::Str);
    columns + if strings { body_bytes } else { 0 }
}

/// The bytes a [`VarBytes`] holds: its value bytes plus 4 per `u32` offset.
fn var_bytes_held(values: &VarBytes) -> usize {
    values.data().len() + std::mem::size_of_val(values.offsets())
}

/// The bytes one dynamic column's cells hold, by length: a `Str` column's
/// [`var_bytes_held`]; a `Bytes` column's [`var_bytes_held`] of its resolved
/// values, plus for every `List` or `Map` cell its `(u32, AttrValue)` entry
/// and the [`attr_value_len`] of the original value it keeps beside the
/// canonical bytes; 8 per `I64` or `F64` cell and 1 per `Bool` cell.
fn cells_held_bytes(cells: &DynCells) -> usize {
    match cells {
        DynCells::Str(v) => var_bytes_held(v),
        DynCells::Bytes(b) => {
            var_bytes_held(&b.values)
                + b.nested.len() * size_of::<(u32, AttrValue)>()
                + b.nested
                    .iter()
                    .map(|(_, v)| attr_value_len(v))
                    .sum::<usize>()
        }
        DynCells::I64(v) => v.len() * size_of::<i64>(),
        DynCells::F64(v) => v.len() * size_of::<f64>(),
        DynCells::Bool(v) => v.len() * size_of::<bool>(),
    }
}

/// The sum of `value_len` over a typed column's cells, read off the typed
/// payload: a `Str` or `Bytes` cell is its stored length, an `I64` or `F64`
/// cell 8 and a `Bool` cell 1, as both value-length rules count them. A `List`
/// or `Map` cell's stored bytes are its canonical encoding, which neither rule
/// counts, so those cells are charged `value_len` of their original value
/// instead.
///
/// Exact on a batch that passes `ColumnarLogBatch::validate()`, which requires
/// every nested slot to index a stored cell and the offsets to be monotonic. On
/// one that does not, the arithmetic saturates and a slot past the column
/// counts 0 bytes, so the estimate is wrong but never panics.
fn cells_value_len(cells: &DynCells, value_len: fn(&AttrValue) -> usize) -> usize {
    match cells {
        DynCells::Str(v) => v.data().len(),
        DynCells::Bytes(b) => {
            let offsets = b.values.offsets();
            let canonical: usize = b
                .nested
                .iter()
                .map(|(slot, _)| {
                    let slot = *slot as usize;
                    match (offsets.get(slot), offsets.get(slot.saturating_add(1))) {
                        (Some(&start), Some(&end)) => end.saturating_sub(start) as usize,
                        _ => 0,
                    }
                })
                .fold(0, usize::saturating_add);
            let original: usize = b
                .nested
                .iter()
                .map(|(_, v)| value_len(v))
                .fold(0, usize::saturating_add);
            b.values
                .data()
                .len()
                .saturating_sub(canonical)
                .saturating_add(original)
        }
        DynCells::I64(v) => 8 * v.len(),
        DynCells::F64(v) => 8 * v.len(),
        DynCells::Bool(v) => v.len(),
    }
}

/// Fixed per-record cost in the object a log flush writes: the two i64
/// timestamps, severity_num, flags, and the 16-byte trace id with its 8-byte
/// span id. Above `est_record_bytes`'s own fixed 32 on purpose: that one
/// registers buffered memory, where the ids sit inside the record struct this
/// estimator must instead account for in stored form.
const LOG_RECORD_OBJECT_FIXED_BYTES: usize = 48;

/// Object-side length of one attribute value, the size-trigger counterpart of
/// [`attr_value_len`] (issue #1305): the same leaf bytes, without the
/// `AttrValue` and `(String, AttrValue)` struct headers the buffer holds and
/// the object never stores.
fn attr_value_object_len(value: &AttrValue) -> usize {
    match value {
        AttrValue::Str(s) => s.len(),
        AttrValue::Bytes(b) => b.len(),
        AttrValue::I64(_) | AttrValue::F64(_) => 8,
        AttrValue::Bool(_) => 1,
        AttrValue::List(items) => items.iter().map(attr_value_object_len).sum(),
        AttrValue::Map(entries) => entries
            .iter()
            .map(|(k, v)| k.len() + attr_value_object_len(v))
            .sum(),
    }
}

/// Estimated bytes one record contributes to the object a log flush writes,
/// for the size trigger only (`target_bytes` and `min_flush_bytes`, issue
/// #1305). The memory-side figure stays [`est_record_bytes`], which the
/// ADR-0069 ceiling charges.
///
/// Model: the record's stored payload -- body, severity text, stream attribute
/// blob, and every attribute key and value byte -- plus
/// [`LOG_RECORD_OBJECT_FIXED_BYTES`] for the fixed columns. No
/// `(String, AttrValue)` header appears, because none reaches the object; a
/// ten-attribute record charges about 560 bytes of struct headers to the
/// ceiling that the object does not hold, which is what made the size trigger
/// fire at a fraction of `target_bytes`.
///
/// Direction: an upper bound on the bytes the flush writes, for the reason
/// [`crate::value::IngestPoint::est_object_sample_bytes`] states. RLOG
/// dictionary-encodes repeated attribute keys and zstd-compresses its column
/// blocks, both strictly below the raw bytes counted here.
pub(crate) fn est_record_object_bytes(rec: &NormalizedLogRecord) -> usize {
    let attr_bytes: usize = rec
        .attrs
        .iter()
        .map(|(k, v)| k.len() + attr_value_object_len(v))
        .sum();
    rec.body.len()
        + rec.severity_text.len()
        + rec.stream_attrs.len()
        + attr_bytes
        + LOG_RECORD_OBJECT_FIXED_BYTES
}

/// [`est_record_object_bytes`] computed column-wise over a
/// [`ColumnarLogBatch`] (ADR-0109 decision 6), term for term: the two
/// representations must give the same size trigger the same number for the same records, or a
/// tenant's object size would depend on which wire path admitted it.
pub(crate) fn est_columnar_object_bytes(batch: &ColumnarLogBatch) -> usize {
    let body = batch.body.data().len();
    let severity_text = batch.severity_text.data().len();
    let stream_attrs: usize = batch
        .stream_refs
        .iter()
        .map(|&r| batch.stream_attrs[r as usize].len())
        .sum();

    let mut attr_bytes = 0usize;
    for col in &batch.dyn_columns {
        attr_bytes +=
            col.cells.len() * col.name.len() + cells_value_len(&col.cells, attr_value_object_len);
    }
    for row in &batch.residual_attrs {
        for (k, v) in row {
            attr_bytes += k.len() + attr_value_object_len(v);
        }
    }

    body + severity_text
        + stream_attrs
        + attr_bytes
        + LOG_RECORD_OBJECT_FIXED_BYTES * batch.num_rows
}

/// The object-bytes figure a log shard buffer's size trigger adds for `batch`
/// ([`est_columnar_object_bytes`]). Public so a bulk loader can size
/// `target_bytes` in rows from one decoded batch.
pub fn est_columnar_log_batch_object_bytes(batch: &ColumnarLogBatch) -> usize {
    est_columnar_object_bytes(batch)
}

/// The row-path counterpart of [`est_columnar_log_batch_object_bytes`]:
/// [`est_record_object_bytes`] summed over `records`.
pub fn est_log_records_object_bytes(records: &[NormalizedLogRecord]) -> usize {
    records.iter().map(est_record_object_bytes).sum()
}

/// The writer configuration of an ingest flush. The page choice comes from
/// [`IngestConfig::rlog_page_choice`]: the server's logs ingest flush and the
/// bulk loader estimate each page's encoding by default, and the loader seals
/// every candidate under `--page-choice exhaustive` (ADR-3492 decision 1).
fn flush_rlog_config(config: &IngestConfig) -> RlogConfig {
    RlogConfig {
        zstd_level: config.rlog_zstd_level.get(),
        group_target_blocks: config.rlog_group_target_blocks.get(),
        chunk_order: config.rlog_chunk_order.get(),
        page_choice: config.rlog_page_choice,
        ..RlogConfig::default()
    }
}

/// Type-level bridge from the OTLP-independent [`NormalizedLogRecord`] to the
/// writer's [`LogRecord`]. Every field maps one to one; the only copy is the
/// shared `stream_attrs` blob, which `LogRecord` owns per record. Production
/// paths build from the records in place; tests use this to drive the row
/// writer.
#[cfg(test)]
fn to_logseg_record(rec: NormalizedLogRecord) -> LogRecord {
    LogRecord {
        stream_id: rec.stream_id,
        stream_attrs: rec.stream_attrs.to_vec(),
        ts_ns: rec.ts_ns,
        observed_ts_ns: rec.observed_ts_ns,
        severity_num: rec.severity_num,
        severity_text: rec.severity_text,
        body: rec.body,
        trace_id: rec.trace_id,
        span_id: rec.span_id,
        flags: rec.flags,
        attrs: rec.attrs,
    }
}

/// The most value bytes one batch of a row-side conversion holds: body,
/// severity text and every `Str`, `Bytes` and nested attribute cell, summed.
/// A column's `VarBytes` offsets are `u32`, so a batch under this bound cannot
/// take any of its columns past them. A newtype so a test can lower it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ValueByteLimit(usize);

impl Default for ValueByteLimit {
    fn default() -> Self {
        ValueByteLimit(VAR_BYTES_MAX)
    }
}

/// The column type an attribute value takes in a batch, as a tag.
fn attr_column_tag(value: &AttrValue) -> u8 {
    let ty = match value {
        AttrValue::Str(_) => FieldType::Str,
        AttrValue::I64(_) => FieldType::I64,
        AttrValue::F64(_) => FieldType::F64,
        AttrValue::Bool(_) => FieldType::Bool,
        AttrValue::Bytes(_) | AttrValue::List(_) | AttrValue::Map(_) => FieldType::Bytes,
    };
    ty.to_u8()
}

/// The bytes `rec` adds to the `VarBytes` columns of a batch built from it:
/// its body and severity text, each `Str` and `Bytes` attribute value, and
/// each nested value's canonical encoding. A within-record duplicate counts
/// too, though it lands in `residual_attrs`, so this is an upper bound.
fn record_value_bytes(rec: &NormalizedLogRecord) -> usize {
    rec.attrs
        .iter()
        .map(|(_, v)| match v {
            AttrValue::Str(s) => s.len(),
            AttrValue::Bytes(b) => b.len(),
            AttrValue::I64(_) | AttrValue::F64(_) | AttrValue::Bool(_) => 0,
            AttrValue::List(_) | AttrValue::Map(_) => canonical_value_bytes(v).len(),
        })
        .fold(
            rec.body.len().saturating_add(rec.severity_text.len()),
            usize::saturating_add,
        )
}

/// Where a row-side conversion cuts `records` into batches, in order. A batch
/// ends before the record that would take its value bytes past `limit`, and
/// after the record at which its validity bitmaps, one bit per row for each
/// distinct `(name, type)` column, first outweigh the [`est_record_bytes`] of
/// its rows. The second cut bounds the rows-times-columns term ADR-2467 names
/// at sparse attribute shapes. It fires only once a batch's distinct columns
/// pass eight times its rows' mean estimate in bytes, so rows drawn from fewer
/// names convert as the one batch the row flush builds (test
/// `a_sparse_conversion_cuts_where_bitmaps_outweigh_rows`). A record whose own
/// value bytes pass `limit` refuses the whole conversion with
/// [`LogWriteError::SegmentBuild`] before any batch is built.
fn conversion_chunks(
    records: &[NormalizedLogRecord],
    limit: ValueByteLimit,
) -> Result<Vec<std::ops::Range<usize>>, LogWriteError> {
    let mut chunks = Vec::new();
    let mut start = 0;
    let mut value_bytes = 0usize;
    let mut est_bytes = 0usize;
    let mut columns: HashSet<(&str, u8)> = HashSet::new();
    for (i, rec) in records.iter().enumerate() {
        let bytes = record_value_bytes(rec);
        if bytes > limit.0 {
            return Err(LogWriteError::SegmentBuild(format!(
                "record {i} holds {bytes} value bytes, past the {} bytes one columnar batch's \
                 u32 offsets address",
                limit.0
            )));
        }
        if i > start && value_bytes.saturating_add(bytes) > limit.0 {
            chunks.push(start..i);
            start = i;
            value_bytes = 0;
            est_bytes = 0;
            columns.clear();
        }
        value_bytes += bytes;
        est_bytes = est_bytes.saturating_add(est_record_bytes(rec));
        for (name, value) in &rec.attrs {
            columns.insert((name.as_str(), attr_column_tag(value)));
        }
        let rows = i + 1 - start;
        if columns.len().saturating_mul(rows) / 8 > est_bytes {
            chunks.push(start..i + 1);
            start = i + 1;
            value_bytes = 0;
            est_bytes = 0;
            columns.clear();
        }
    }
    if start < records.len() {
        chunks.push(start..records.len());
    }
    Ok(chunks)
}

/// `records`, in their order, as the batches [`conversion_chunks`] cuts, each
/// built by `ColumnarLogBatch::try_from_rows` over its records by reference.
/// All or nothing: a refusal builds no batch the caller keeps, and `records`
/// is never modified.
fn rows_to_batches(
    records: &[NormalizedLogRecord],
    limit: ValueByteLimit,
) -> Result<Vec<ColumnarLogBatch>, LogWriteError> {
    conversion_chunks(records, limit)?
        .into_iter()
        .map(|chunk| {
            ColumnarLogBatch::try_from_rows(&records[chunk])
                .map_err(|e| LogWriteError::SegmentBuild(e.to_string()))
        })
        .collect()
}

/// Why a write could not merge into its tenant buffer, with the error a
/// waiter is answered with.
#[derive(Debug)]
struct MergeRefusal {
    reason: LinesRefusedReason,
    error: LogWriteError,
}

/// A hand-back that could not merge whole, with how many of the rows it did
/// not merge were acknowledged in buffered mode.
#[derive(Debug)]
struct HandBackRefusal {
    refusal: MergeRefusal,
    buffered_rows: u64,
}

/// Fails if a stream id has one `stream_attrs` blob in `rows` and another in
/// `batches`, naming the first such stream in `batches` order.
fn check_across_shapes(
    rows: &HashMap<LogStreamId, &Arc<[u8]>>,
    batches: &[ColumnarLogBatch],
) -> Result<(), String> {
    for batch in batches {
        for (id, blob) in batch.stream_ids.iter().zip(&batch.stream_attrs) {
            if let Some(row_blob) = rows.get(id)
                && row_blob[..] != blob[..]
            {
                return Err(format!(
                    "stream {} carries two different stream_attrs blobs across the row and \
                     columnar sides of one shard buffer ({} and {} bytes)",
                    id.to_hex(),
                    row_blob.len(),
                    blob.len(),
                ));
            }
        }
    }
    Ok(())
}

/// The row side of a buffer whose two shapes meet, as columnar batches
/// (ADR-5213 decision 6 and its row-side check clarification). First the row
/// flush's own directory check over `rows` ([`check_stream_attrs`]), then the
/// blobs of `rows` against those of `batches`, the columnar side, for the same
/// stream ids, then the conversion ([`rows_to_batches`]). Nothing is modified
/// on a refusal.
fn convert_row_side(
    rows: &[NormalizedLogRecord],
    batches: &[ColumnarLogBatch],
    limit: ValueByteLimit,
) -> Result<Vec<ColumnarLogBatch>, MergeRefusal> {
    let blobs = first_stream_blobs(rows).map_err(|e| MergeRefusal {
        reason: LinesRefusedReason::StreamCollisionWithinRows,
        error: match e {
            LogSegError::InconsistentStreamAttrs(msg) => LogWriteError::StreamIdCollision(msg),
            other => LogWriteError::SegmentBuild(other.to_string()),
        },
    })?;
    check_across_shapes(&blobs, batches).map_err(|msg| MergeRefusal {
        reason: LinesRefusedReason::StreamCollisionAcrossShapes,
        error: LogWriteError::StreamIdCollision(msg),
    })?;
    rows_to_batches(rows, limit).map_err(|error| MergeRefusal {
        reason: LinesRefusedReason::ConversionLimit,
        error,
    })
}

/// A row buffer's flush input as one columnar batch (ADR-3492 decision 2).
/// The writer produces the same bytes from it as from the records pushed one
/// by one, but the batch keeps only the first `stream_attrs` blob per stream
/// id, so the row writer's directory check runs first, over the records in
/// arrival order, and its refusal is reported where the row writer reports
/// it, from `finish`. `order` decides only the order of the batch's rows.
#[cfg_attr(all(feature = "stage-timing", not(test)), allow(dead_code))]
fn flush_rows_batch(
    records: Vec<NormalizedLogRecord>,
    order: FlushRowOrder,
) -> Result<ColumnarLogBatch, RlogEncodeError> {
    check_stream_attrs(&records).map_err(RlogEncodeError::Finish)?;
    match order {
        FlushRowOrder::Arrival => ColumnarLogBatch::try_from_rows(&records),
        FlushRowOrder::Writer => ColumnarLogBatch::try_from_rows(&in_writer_order(&records)),
    }
    .map_err(RlogEncodeError::Push)
}

/// [`flush_rows_batch`] with its thread CPU split into `RowSort` (the
/// writer-order sort) and `Pivot` (the rest, the drop of the records
/// included). The flush calls this one under the feature.
#[cfg(feature = "stage-timing")]
fn flush_rows_batch_cpu(
    records: Vec<NormalizedLogRecord>,
    order: FlushRowOrder,
    cpu: &EncodeJobCpu,
) -> Result<ColumnarLogBatch, RlogEncodeError> {
    cpu.pivot(|| {
        #[cfg(test)]
        cpu.on_stage(LogCpuStage::Pivot);
        let batch = check_stream_attrs(&records)
            .map_err(RlogEncodeError::Finish)
            .and_then(|()| {
                match order {
                    FlushRowOrder::Arrival => ColumnarLogBatch::try_from_rows(&records),
                    FlushRowOrder::Writer => {
                        let ordered = cpu.row_sort(|| {
                            #[cfg(test)]
                            cpu.on_stage(LogCpuStage::RowSort);
                            in_writer_order(&records)
                        });
                        ColumnarLogBatch::try_from_rows(&ordered)
                    }
                }
                .map_err(RlogEncodeError::Push)
            });
        drop(records);
        batch
    })
}

/// The order a row flush hands its records to the writer in (#3853).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FlushRowOrder {
    /// As buffered.
    Arrival,
    /// The order the writer sorts an object without a clustering key into:
    /// by stream id, then timestamp, ties in arrival order. The writer's
    /// stable sort on the same key then moves no row, and the object is the
    /// one the arrival order writes.
    Writer,
}

impl FlushRowOrder {
    /// `Writer` when the object has no clustering key. The writer then sorts
    /// rows stably by `(stream_ref, ts)`, and a stream ref is the stream's
    /// position in the stream directory, which is in stream-id order.
    /// `Arrival` under a clustering key, whose order the flush does not
    /// reproduce.
    fn for_descriptor(descriptor: Option<&SortDescriptor>) -> Self {
        match descriptor {
            None => FlushRowOrder::Writer,
            Some(_) => FlushRowOrder::Arrival,
        }
    }
}

/// One buffered record, borrowed, so a batch can be built over the records
/// in another order than the buffer holds them.
struct RecordRef<'a>(&'a NormalizedLogRecord);

impl LogRowRef for RecordRef<'_> {
    fn stream_id(&self) -> LogStreamId {
        self.0.stream_id()
    }
    fn stream_attrs(&self) -> &[u8] {
        self.0.stream_attrs()
    }
    fn ts_ns(&self) -> i64 {
        self.0.ts_ns()
    }
    fn observed_ts_ns(&self) -> i64 {
        self.0.observed_ts_ns()
    }
    fn severity_num(&self) -> u8 {
        self.0.severity_num()
    }
    fn flags(&self) -> u32 {
        self.0.flags()
    }
    fn severity_text(&self) -> &str {
        self.0.severity_text()
    }
    fn body(&self) -> &str {
        self.0.body()
    }
    fn trace_id(&self) -> Option<&[u8; 16]> {
        self.0.trace_id()
    }
    fn span_id(&self) -> Option<&[u8; 8]> {
        self.0.span_id()
    }
    fn attrs(&self) -> &[(String, AttrValue)] {
        self.0.attrs()
    }
}

/// `records` in [`FlushRowOrder::Writer`] order. The arrival position is the
/// last sort key, so the unstable sort keeps ties in arrival order; the
/// big-endian `u128` of a stream id orders as the id's bytes do.
fn in_writer_order(records: &[NormalizedLogRecord]) -> Vec<RecordRef<'_>> {
    let mut keyed: Vec<(u128, i64, usize, &NormalizedLogRecord)> = records
        .iter()
        .enumerate()
        .map(|(i, r)| (u128::from_be_bytes(r.stream_id.0), r.ts_ns, i, r))
        .collect();
    keyed.sort_unstable_by_key(|&(stream, ts, arrival, _)| (stream, ts, arrival));
    keyed.into_iter().map(|(.., r)| RecordRef(r)).collect()
}

/// The row writer's stream-directory check, with its message: the first
/// record, in push order, whose `stream_attrs` differ from the first blob seen
/// for its stream id refuses the whole object.
fn check_stream_attrs(records: &[NormalizedLogRecord]) -> Result<(), LogSegError> {
    first_stream_blobs(records).map(drop)
}

/// [`check_stream_attrs`], returning the first blob seen for each stream id.
fn first_stream_blobs(
    records: &[NormalizedLogRecord],
) -> Result<HashMap<LogStreamId, &Arc<[u8]>>, LogSegError> {
    let mut streams: HashMap<LogStreamId, &Arc<[u8]>> = HashMap::new();
    for r in records {
        let first = *streams.entry(r.stream_id).or_insert(&r.stream_attrs);
        if !Arc::ptr_eq(first, &r.stream_attrs) && first[..] != r.stream_attrs[..] {
            return Err(LogSegError::InconsistentStreamAttrs(format!(
                "stream {} carries two different stream_attrs blobs ({} and {} bytes)",
                r.stream_id.to_hex(),
                first.len(),
                r.stream_attrs.len(),
            )));
        }
    }
    Ok(streams)
}

/// The inverse of [`to_logseg_record`].
#[cfg(test)]
fn from_logseg_record(rec: LogRecord) -> NormalizedLogRecord {
    NormalizedLogRecord {
        stream_id: rec.stream_id,
        stream_attrs: rec.stream_attrs.into(),
        ts_ns: rec.ts_ns,
        observed_ts_ns: rec.observed_ts_ns,
        severity_num: rec.severity_num,
        severity_text: rec.severity_text,
        body: rec.body,
        trace_id: rec.trace_id,
        span_id: rec.span_id,
        flags: rec.flags,
        attrs: rec.attrs,
    }
}

/// A tenant's buffered payload: one representation at a time. `Empty` is the
/// pre-first-write state that accepts either shape; once a write lands, the
/// buffer is `Rows` or `Columnar`. A `Rows` buffer that receives columnar
/// batches converts its rows and becomes `Columnar`, and a `Columnar` one
/// converts the rows it receives (ADR-5213 decision 6, amending ADR-0109
/// decision 5).
#[derive(Default)]
enum BufContent {
    #[default]
    Empty,
    Rows(Vec<NormalizedLogRecord>),
    Columnar(Vec<ColumnarLogBatch>),
}

/// One tenant's accumulated log records in a single shard buffer, the
/// log-pipeline counterpart of [`crate::shard::TenantBuf`].
///
/// No stream-identity bookkeeping lives here on purpose (see the module
/// docs): the fail-loud collision check is [`RlogWriter::finish`]'s job.
#[derive(Default)]
struct LogTenantBuf {
    content: BufContent,
    /// How each row of `content` was acknowledged, in the same order
    /// (ADR-5479 decision 5). `waiters` cannot say it: a strict waiter can be
    /// answered while its rows stay buffered.
    acked: AckedRuns,
    est_bytes: usize,
    /// Estimated bytes the object this buffer's flush writes will hold, the
    /// size trigger's own figure (issue #1305, [`est_record_object_bytes`]).
    /// `est_bytes` above stays the buffered-memory charge behind the ADR-0069
    /// ceiling.
    flush_est_bytes: usize,
    oldest_arrival_ns: Option<i64>,
    min_ingest_ts_ns: Option<i64>,
    max_ingest_ts_ns: Option<i64>,
    waiters: Vec<LogAck>,
    /// Parallel to `waiters`: the actor's arrival reading for the write that
    /// registered each one, the start of its `queued` span (issue #3533).
    /// Changed only through [`LogTenantBuf::push_waiter`] and
    /// [`LogTenantBuf::take_waiters`], so the two stay the same length.
    waiter_registered_ns: Vec<i64>,
    /// Global ingest-byte-budget charges (ADR-0069) for every request whose
    /// records this buffer holds. Dropped -- refunding the bytes -- when the
    /// buffer flushes (or its flush fails), never before.
    charges: Vec<Arc<IngestByteCharge>>,
    // No declared-column statistics live here: the flush folds them over the
    // batch it writes, once the tenant's declared set is resolved, and only
    // when that set holds a stamp-eligible column (ADR-0873 wave 5a, issue
    // #4957). A merge does no work for them.
    /// When this buffer's flush trigger was first refused at the queued-flush
    /// cap, carried across every later refusal (issue #1916); see
    /// [`crate::shard`]'s `TenantBuf::deferred_since_ns`.
    deferred_since_ns: Option<i64>,
    /// See [`crate::shard`]'s `TenantBuf::stale_view_counted`.
    stale_view_counted: bool,
    /// See [`crate::shard`]'s `TenantBuf::stale_view_hold`.
    stale_view_hold: StaleViewHold,
    /// See [`crate::shard`]'s `TenantBuf::hand_back_blocked`.
    hand_back_blocked: bool,
    /// See [`crate::shard`]'s `TenantBuf::mismatch_held_since_ns`.
    mismatch_held_since_ns: Option<i64>,
    /// See [`crate::shard`]'s `TenantBuf::arrival_pending`.
    arrival_pending: bool,
    /// Bounds each batch a row-side conversion builds.
    value_byte_limit: ValueByteLimit,
    /// The run of small columnar batches at the end of `content`, merged into
    /// one once it passes a mark (issue #5285).
    piece_tail: PieceTail,
}

impl LogTenantBuf {
    fn push_waiter(&mut self, ack: LogAck, registered_ns: i64) {
        self.waiters.push(ack);
        self.waiter_registered_ns.push(registered_ns);
    }

    /// Takes every waiter out of a buffer that stays live, with its
    /// registration reading, so a later flush neither re-acks nor re-times it.
    fn take_waiters(&mut self) -> Vec<LogAck> {
        self.waiter_registered_ns.clear();
        std::mem::take(&mut self.waiters)
    }

    /// Merges records that are already admitted and charged: records handed
    /// back to this shard, or records a failed hand-back send returned.
    /// `acked` holds one flag per row of `payload`, in its order.
    fn absorb(
        &mut self,
        payload: FlushPayload,
        acked: AckedRuns,
        charges: Vec<Arc<IngestByteCharge>>,
        arrival: HandBackArrival,
    ) -> Result<(), HandBackRefusal> {
        let held = self.record_count();
        if let Err(refusal) = self.merge_hand_back(payload) {
            return Err(HandBackRefusal {
                refusal,
                buffered_rows: self.keep_merged_flags(held, &acked),
            });
        }
        self.acked.append(acked);
        self.charges.extend(charges);
        arrival.fold_into(
            &mut self.oldest_arrival_ns,
            &mut self.min_ingest_ts_ns,
            &mut self.max_ingest_ts_ns,
        );
        Ok(())
    }

    /// After a hand-back was refused on a buffer that held `held` rows before
    /// it: keeps the flags of the rows merged ahead of the refusal, which are
    /// the first ones of `acked`, and returns how many of the others were
    /// acknowledged in buffered mode.
    fn keep_merged_flags(&mut self, held: u64, acked: &AckedRuns) -> u64 {
        let mut merged = self.record_count().saturating_sub(held);
        let mut refused_buffered = 0;
        for buffered in acked.row_flags() {
            if merged > 0 {
                merged -= 1;
                self.acked.push(1, buffered);
            } else {
                refused_buffered += u64::from(buffered);
            }
        }
        refused_buffered
    }

    fn note_arrival(&mut self, arrival_ns: i64) {
        self.oldest_arrival_ns.get_or_insert(arrival_ns);
        self.min_ingest_ts_ns = Some(match self.min_ingest_ts_ns {
            Some(m) => m.min(arrival_ns),
            None => arrival_ns,
        });
        self.max_ingest_ts_ns = Some(match self.max_ingest_ts_ns {
            Some(m) => m.max(arrival_ns),
            None => arrival_ns,
        });
    }

    /// Appends row-major `records` to this buffer and returns the estimated
    /// byte cost added (per [`est_record_bytes`]). Into a buffer of columnar
    /// batches the records are converted first ([`convert_row_side`]), which
    /// can refuse them; no state is mutated on a refusal. Into an empty or row
    /// buffer this never fails: the stream-identity check of rows against rows
    /// is the flush's ([`check_stream_attrs`]).
    fn merge_rows(
        &mut self,
        records: ShardRecords,
        arrival_ns: i64,
    ) -> Result<usize, MergeRefusal> {
        let bytes_added = self.merge_rows_unstamped(records)?;
        self.note_arrival(arrival_ns);
        Ok(bytes_added)
    }

    /// [`Self::merge_rows`] without the arrival stamp, for handed-back records
    /// whose arrival bookkeeping travels with them ([`HandBackArrival`]).
    fn merge_rows_unstamped(&mut self, records: ShardRecords) -> Result<usize, MergeRefusal> {
        let ShardRecords {
            records,
            est_bytes: bytes_added,
        } = records;
        let object_bytes_added: usize = records.iter().map(est_record_object_bytes).sum();
        let limit = self.value_byte_limit;
        match &mut self.content {
            BufContent::Columnar(batches) => {
                let converted = convert_row_side(&records, batches, limit)?;
                drop(records);
                batches.extend(converted);
                self.piece_tail.restart(batches.len());
            }
            BufContent::Empty => self.content = BufContent::Rows(records),
            BufContent::Rows(existing) => existing.extend(records),
        }
        self.est_bytes += bytes_added;
        self.flush_est_bytes += object_bytes_added;
        Ok(bytes_added)
    }

    /// Appends one columnar `batch` to this buffer and returns the estimated
    /// byte cost added (per [`est_columnar_bytes`], the bytes the batch
    /// holds). A buffer of rows converts them first
    /// ([`convert_row_side`]) and `batch` follows them, or the conversion
    /// refuses `batch`; no state is mutated on a refusal. The caller passes
    /// only non-empty batches.
    fn merge_columnar(
        &mut self,
        batch: ColumnarLogBatch,
        arrival_ns: i64,
        metrics: &LogIngestMetrics,
    ) -> Result<usize, MergeRefusal> {
        let bytes_added = self.merge_columnar_unstamped(batch, Some(metrics))?;
        self.note_arrival(arrival_ns);
        Ok(bytes_added)
    }

    /// [`Self::merge_columnar`] without the arrival stamp, for handed-back
    /// batches. `batch` joins the run of small batches at the buffer's end,
    /// which is merged into one batch once it passes a mark ([`PieceTail`]);
    /// the estimates stay the sums over the batches as pushed. `metrics`, when
    /// given, counts the merges made and refused: a submitted batch passes it,
    /// a handed-back one none, and [`Self::merge_hand_back`] keeps handed-back
    /// batches in a run of their own.
    fn merge_columnar_unstamped(
        &mut self,
        batch: ColumnarLogBatch,
        metrics: Option<&LogIngestMetrics>,
    ) -> Result<usize, MergeRefusal> {
        let bytes_added = est_columnar_bytes(&batch);
        let object_bytes_added = est_columnar_object_bytes(&batch);
        match &mut self.content {
            BufContent::Empty => {
                self.content = BufContent::Columnar(vec![batch]);
                self.piece_tail.restart(0);
            }
            BufContent::Columnar(existing) => existing.push(batch),
            BufContent::Rows(records) => {
                let mut converted =
                    convert_row_side(records, std::slice::from_ref(&batch), self.value_byte_limit)?;
                self.piece_tail.restart(converted.len());
                converted.push(batch);
                self.content = BufContent::Columnar(converted);
            }
        }
        if let BufContent::Columnar(batches) = &mut self.content {
            self.piece_tail.pushed(batches, bytes_added, metrics);
        }
        self.est_bytes += bytes_added;
        self.flush_est_bytes += object_bytes_added;
        Ok(bytes_added)
    }

    /// Turns a `Rows` buffer into a `Columnar` one ahead of `incoming`, the
    /// batches about to join it, through [`convert_row_side`]. The rows stay
    /// in place until every batch is built, so a refusal leaves the buffer as
    /// it was. Any other buffer is left alone.
    fn convert_buffered_rows(&mut self, incoming: &[ColumnarLogBatch]) -> Result<(), MergeRefusal> {
        if let BufContent::Rows(records) = &self.content {
            let converted = convert_row_side(records, incoming, self.value_byte_limit)?;
            self.piece_tail.restart(converted.len());
            self.content = BufContent::Columnar(converted);
        }
        Ok(())
    }

    /// Merges handed-back records (ADR-1642 scan-set amendment) whatever
    /// representation this buffer holds, as a write of their shape merges:
    /// rows into a columnar buffer are converted, and batches into a row
    /// buffer convert its rows, checked against every handed-back batch. A
    /// refusal from that conversion leaves the buffer as it was; a refusal
    /// from a later batch leaves the batches merged before it in the buffer,
    /// in a closed run that no later piece joins. Handed-back batches form
    /// their own run, shared with no submitted piece before or after them:
    /// they merge among themselves, uncounted, so every counted run holds
    /// only submitted pieces.
    fn merge_hand_back(&mut self, payload: FlushPayload) -> Result<(), MergeRefusal> {
        match payload {
            FlushPayload::Rows(records) => {
                self.merge_rows_unstamped(records.into())?;
            }
            FlushPayload::Columnar(batches) => {
                self.convert_buffered_rows(&batches)?;
                self.merge_hand_back_batches(batches, |buf, batch| {
                    buf.merge_columnar_unstamped(batch, None)
                })?;
            }
        }
        Ok(())
    }

    /// Appends `batches` through `merge_one` in a piece run of their own:
    /// the tail is restarted before the first batch and again after the loop,
    /// whether it ended with every batch merged or with a refusal, which is
    /// returned once the run is closed.
    fn merge_hand_back_batches(
        &mut self,
        batches: Vec<ColumnarLogBatch>,
        mut merge_one: impl FnMut(&mut Self, ColumnarLogBatch) -> Result<usize, MergeRefusal>,
    ) -> Result<(), MergeRefusal> {
        self.restart_piece_tail();
        let merged = batches
            .into_iter()
            .try_for_each(|batch| merge_one(self, batch).map(drop));
        self.restart_piece_tail();
        merged
    }

    /// Starts an empty piece run after every batch the buffer holds.
    fn restart_piece_tail(&mut self) {
        let len = match &self.content {
            BufContent::Columnar(batches) => batches.len(),
            BufContent::Empty | BufContent::Rows(_) => 0,
        };
        self.piece_tail.restart(len);
    }

    /// Total buffered record (row) count across whichever representation the
    /// buffer holds, for the channel-close summary line.
    fn record_count(&self) -> u64 {
        match &self.content {
            BufContent::Empty => 0,
            BufContent::Rows(records) => records.len() as u64,
            BufContent::Columnar(batches) => batches.iter().map(|b| b.num_rows as u64).sum(),
        }
    }
}

/// Everything one log flush task needs to encode, PUT twice, and ack, bundled
/// so it can be handed to a spawned task by move (ADR-0067 decision 1: "no
/// shared mutable state is introduced"). Built once per shard actor and shared
/// by every flush's task through an `Arc`; nothing here is mutated after
/// construction (the atomics inside `metrics` are already safe for concurrent
/// access from many in-flight flush tasks at once).
struct LogFlushCtx {
    shard: u32,
    writer_id: Uuid,
    epoch: u64,
    store: Arc<dyn ObjectStoreBackend>,
    clock: Arc<dyn Clock>,
    rng: Arc<dyn RngSource>,
    config: IngestConfig,
    metrics: Arc<LogIngestMetrics>,
    /// Resolves each tenant's POSTINGS indexed-field list at flush time
    /// (ADR-0049 decision 3), now via the durable-override cache-aside overlay
    /// (ADR-0079). Shared across shards by `Arc`; its per-tenant cache is the
    /// one place a tenant's `TenantConfig.indexed_fields` override is read.
    indexed_fields: Arc<IndexedFieldsOverlay>,
    /// Per-stage timing accumulator (ADR-0104 decision 1), shared by `Arc` with
    /// the router and every shard. The flush task records `encode` here; the
    /// actor reaches it through `self.ctx` to record `merge`. Present only under
    /// the `stage-timing` feature.
    #[cfg(feature = "stage-timing")]
    stage_timings: Arc<LogStageTimings>,
    /// The ADR-1702 write gate the encode runs on, shared with the router.
    write_gate: WriteGateSlot,
    /// Runs inside the permit-wait, encode and commit-build brackets, so a test
    /// can advance its clock within a phase that makes no store call.
    #[cfg(test)]
    phase_hook: std::sync::OnceLock<PhaseHook>,
    /// Replaces the row order the flush picks for a row payload.
    #[cfg(test)]
    row_order_override: std::sync::OnceLock<FlushRowOrder>,
    /// Sees every batch the encode pushes into the writer, before the push.
    #[cfg(test)]
    pushed_batch_hook: std::sync::OnceLock<PushedBatchHook>,
    /// Set to leave every shard buffer's pieces uncoalesced.
    #[cfg(test)]
    coalesce_disabled: std::sync::OnceLock<()>,
}

#[cfg(test)]
type PhaseHook = Arc<dyn Fn(FlushPhase) + Send + Sync>;

#[cfg(test)]
type PushedBatchHook = Arc<dyn Fn(&ColumnarLogBatch) + Send + Sync>;

/// What a log flush's encode job hands back to the flush task: the RLOG bytes
/// with their writer stats and blake3 hash, and the byte charges the job held
/// while it waited and ran.
struct EncodedLogFlush {
    encoded: Result<EncodedRlog, RlogEncodeError>,
    charges: Vec<Arc<IngestByteCharge>>,
    /// The declared-column fold over exactly the batches pushed into this
    /// object's writer, or `None` when the tenant declares no stamp-eligible
    /// column.
    declared_stats: Option<DeclaredStatAccum>,
    #[cfg(feature = "stage-timing")]
    encode_split: EncodeSplit,
    #[cfg(feature = "stage-timing")]
    encode_cpu: EncodeCpuSplit,
}

/// Which writer step refused the payload: only `finish` reports a stream-id
/// collision.
enum RlogEncodeError {
    Push(LogSegError),
    Finish(LogSegError),
}

struct EncodedRlog {
    bytes: Vec<u8>,
    stats: ravel_logseg::writer::WriteStats,
    content_hash: [u8; 32],
}

/// One log flush's identity and payload, pinned by the actor before the flush
/// task takes over (docs/catalog-and-mvcc.md "Pinned flush identity"): `seq`,
/// `ingest_hour_bucket`, and every field derived from the clock are fixed here
/// and carried verbatim into the task. Nothing in [`LogFlushCtx::run_flush`]
/// may re-read the clock or re-derive any of these.
struct LogPinnedFlush {
    /// What opened the flush, for the data-PUT counters (ADR-5559 decision 3).
    trigger: FlushTrigger,
    tenant_hash: ravel_types::TenantHash,
    seq: u64,
    identity: ObjectIdentity,
    ingest_hour_bucket: u32,
    flush_open_ns: i64,
    deadline_ns: i64,
    min_ingest_ts_ns: i64,
    max_ingest_ts_ns: i64,
    payload: FlushPayload,
    /// How many of `payload`'s rows were acknowledged in buffered mode.
    buffered_rows: u64,
    /// The buffer's `est_bytes`, which sizes the encode against the write
    /// gate's inline floor.
    input_bytes: u64,
    /// The buffer's `deferred_since_ns`, for the `flush committed` line.
    deferred_since_ns: Option<i64>,
    waiters: Vec<LogAck>,
    /// The global ingest-byte-budget charges this flush's buffer held (ADR-0069).
    /// Carried into the flush task purely so they are dropped -- and the bytes
    /// refunded -- when the flush's terminal outcome is reached, no earlier.
    charges: Vec<Arc<IngestByteCharge>>,
}

/// One flush's buffered payload, in whichever representation the tenant buffer
/// held (ADR-0109 decision 5). The row and columnar arms produce byte-identical
/// RLOG objects for the same records; the writer-level differential test in
/// `ravel-logseg` (#602) is the proof of that.
pub(crate) enum FlushPayload {
    Rows(Vec<NormalizedLogRecord>),
    Columnar(Vec<ColumnarLogBatch>),
}

impl FlushPayload {
    /// The rows the payload holds.
    fn row_count(&self) -> u64 {
        match self {
            FlushPayload::Rows(records) => records.len() as u64,
            FlushPayload::Columnar(batches) => batches.iter().map(|b| b.num_rows as u64).sum(),
        }
    }

    /// Distinct stream count, event-time bounds, and total row count over the
    /// payload, the commit-record fields [`RlogWriter`] does not surface after
    /// `finish()`. Computed identically to the row path's single pass whichever
    /// representation this is: a `ColumnarLogBatch` already carries its distinct
    /// stream ids, so the union across batches is the same distinct set the row
    /// path derives by inserting every record's `stream_id`.
    fn commit_stats(&self) -> (u64, i64, i64, u64) {
        let mut stream_ids: HashSet<LogStreamId> = HashSet::new();
        let mut min_event_ts_ns = i64::MAX;
        let mut max_event_ts_ns = i64::MIN;
        let mut sample_count: u64 = 0;
        match self {
            FlushPayload::Rows(records) => {
                for rec in records {
                    stream_ids.insert(rec.stream_id);
                    min_event_ts_ns = min_event_ts_ns.min(rec.ts_ns);
                    max_event_ts_ns = max_event_ts_ns.max(rec.ts_ns);
                }
                sample_count = records.len() as u64;
            }
            FlushPayload::Columnar(batches) => {
                for batch in batches {
                    for id in &batch.stream_ids {
                        stream_ids.insert(*id);
                    }
                    for &ts in &batch.ts_ns {
                        min_event_ts_ns = min_event_ts_ns.min(ts);
                        max_event_ts_ns = max_event_ts_ns.max(ts);
                    }
                    sample_count += batch.num_rows as u64;
                }
            }
        }
        (
            stream_ids.len() as u64,
            min_event_ts_ns,
            max_event_ts_ns,
            sample_count,
        )
    }
}

impl LogFlushCtx {
    /// Runs the full pinned-identity commit sequence for one flush, mirroring
    /// [`crate::shard::FlushCtx::run_flush`] step for step: the serialized RLOG
    /// object and its blake3 hash are each computed exactly once here and reused
    /// verbatim by every retry (docs/catalog-and-mvcc.md "Pinned flush
    /// identity"). Nothing below may re-serialize, accrete new records, or
    /// re-read the clock for identity purposes.
    ///
    /// The one log-specific step is `finish()` error mapping: an
    /// `InconsistentStreamAttrs` becomes [`LogWriteError::StreamIdCollision`]
    /// and increments `stream_id_collisions`; every other `LogSegError` becomes
    /// [`LogWriteError::SegmentBuild`]. This is the only site that constructs
    /// `StreamIdCollision`, because the collision check itself lives in
    /// `finish()`, not in this module.
    async fn run_flush(&self, pinned: LogPinnedFlush, grant: PublishGrant) {
        let LogPinnedFlush {
            trigger,
            tenant_hash,
            seq,
            identity,
            ingest_hour_bucket,
            flush_open_ns,
            deadline_ns,
            min_ingest_ts_ns,
            max_ingest_ts_ns,
            payload,
            buffered_rows,
            input_bytes,
            deferred_since_ns,
            waiters,
            charges,
        } = pinned;

        // The version was chosen at permit grant (ADR-4233 decision 2); with
        // no activation policy it is `WriteVersion::CURRENT`.
        let Ok(write_version) = WriteVersion::new(grant.version()) else {
            self.refuse_compat(tenant_hash, buffered_rows, waiters, grant.unencodable());
            drop(charges);
            return;
        };
        // One pass over the payload computes the commit-record fields
        // RlogWriter does not surface after `finish()`: the distinct stream
        // count (the log analogue of series_count) and the event-time bounds.
        // The payload is never empty here: the actor's `flush_tenant` returns
        // before spawning for an empty buffer, so `min_event_ts_ns`/
        // `max_event_ts_ns` always see at least one record. The row and columnar
        // arms derive an identical distinct-stream set, event-time range, and
        // row count for the same records.
        let (series_count, min_event_ts_ns, max_event_ts_ns, sample_count) = payload.commit_stats();

        // Resolve this tenant's POSTINGS indexed-field list (ADR-0049 decision
        // 3) once per object and hand it to the writer. An empty list leaves the
        // object without a POSTINGS section, which is always legal (decision 5).
        //
        // Cache-aside over the durable per-tenant override (ADR-0079): a sync fast path on a
        // fresh cached entry, else an async single-GET refresh installed and
        // proceeded on. `now_ns` is the flush's own pinned `flush_open_ns`
        // (log_shard.rs's pinned-identity contract forbids re-reading the clock
        // in `run_flush`), which also keeps the cache deterministic under test.
        // A stale-cache/failed-read/validation fallback is degraded, never fatal:
        // it counts the visibility metric and proceeds on the last-known-good or
        // CLI-only list, never failing the flush closed (ADR-0079 Safety).
        //
        // The clock readings from here on bracket the flush phases (issue
        // #3533) and the store calls, and feed nothing but those histograms
        // and the flush's log lines.
        let resolve_start_ns = self.clock.now_ns();
        let indexed_fields = match self
            .indexed_fields
            .fields_for_cached(&tenant_hash, flush_open_ns)
        {
            Some(fields) => fields,
            None => {
                let outcome = self
                    .indexed_fields
                    .refresh(self.store.as_ref(), &tenant_hash, flush_open_ns)
                    .await;
                if outcome.is_fallback() {
                    self.metrics.record_indexed_fields_stale_fallback();
                }
                outcome.into_fields()
            }
        };
        // ADR-0873 wave 5a: the declared typed columns resolved from the SAME
        // durable read the indexed-field resolution above just performed (fast
        // path hit, or the `refresh` that ran on a miss). An empty list leaves
        // every column of this object uncovered, the permanent legal default.
        // The declared body paths (ADR-5699) come with them. They are not in
        // the declared-column statistics below, so no stamp names one.
        let DeclaredColumns {
            typed_columns,
            layout,
            key_index: key_index_fields,
            mut body_paths,
        } = self
            .indexed_fields
            .declared_layout_cached(&tenant_hash, flush_open_ns);
        // The writer ignores them below version 6; cleared here so that such a
        // flush does not charge for cells it never builds.
        if write_version.number() < VERSION_6 {
            body_paths.clear();
        }
        // ADR-2135 decisions 1 and 5: the tenant's clustering key and bloom
        // scope from that same entry, key column types and `undeclared` names
        // taken from the typed columns stamped below. A layout that does not
        // resolve writes the unkeyed default and is counted rather than
        // failing the flush.
        let writer_layout = match writer_layout(&layout, &typed_columns) {
            Some(resolved) => resolved,
            None => {
                self.metrics.record_clustering_key_unresolved(tenant_hash);
                WriterLayout::unkeyed()
            }
        };
        self.metrics.record_flush_phase(
            FlushPhase::Resolve,
            elapsed_ns(resolve_start_ns, self.clock.now_ns()),
        );
        let declared_columns: Vec<(String, u32)> = typed_columns
            .into_iter()
            .map(|col| (col.key, declared_type_tag(col.ty)))
            .collect();
        // ADR-0873 wave 5a, issue #4957: the declared-column statistics are
        // folded here, over each batch the encode pushes into the writer, so
        // they cover exactly this object's rows under the declared set this
        // flush resolved. With no stamp-eligible declared column there is no
        // fold at all.
        let mut declared_stats = DeclaredStatAccum::for_declared(&declared_columns);
        let rlog_config = flush_rlog_config(&self.config);
        let row_order = FlushRowOrder::for_descriptor(writer_layout.descriptor.as_ref());
        #[cfg(test)]
        let row_order = self.row_order_override.get().copied().unwrap_or(row_order);
        #[cfg(test)]
        let pushed_batch_hook = self.pushed_batch_hook.get().cloned();
        // The encode runs on the write gate when one is attached (ADR-1702).
        // The job takes the byte charges with the payload and returns them with
        // the object, so they stay held through the permit wait and the encode
        // whether or not this task is still waiting. The wait is bounded by the
        // flush's deadline, as its store calls are. At or above the gate's
        // inline floor the job seals its column page jobs under its own permit
        // while page tasks that get a free permit seal others in parallel
        // (ADR-3492 decision 7); below it, serially as one inline job.
        #[cfg(test)]
        let phase_hook = self.phase_hook.get().cloned();
        #[cfg(feature = "stage-timing")]
        let encode_timings = Arc::clone(&self.stage_timings);
        let encode_start_ns = self.clock.now_ns();
        let encode = self
            .write_gate
            .encode_pages(WriteSite::LogFlush, input_bytes, move |pages| {
                #[cfg(test)]
                if let Some(hook) = phase_hook {
                    hook(FlushPhase::Encode);
                }
                // Encode: RLOG serialization only (RlogWriter push + finish),
                // excluding the indexed-field and layout resolution above, this
                // job's own permit wait and the object-store PUT below. With
                // page tasks it includes the wait for page jobs they took, from
                // the blocking-pool handoff to the sealed page, but never a
                // page task's permit wait, which ends before it takes a job.
                // The content hash is taken in the same job, after the stage
                // closes. The declared-column fold, when the tenant declares a
                // stamp-eligible column, runs on each batch just before its
                // push, inside this window; its intervals are timed as
                // `DeclaredStatFold` and cut out of `Encode`.
                #[cfg(feature = "stage-timing")]
                let encode_cpu = EncodeJobCpu::start(Arc::clone(&encode_timings));
                #[cfg(feature = "stage-timing")]
                let mut encode_timer = EncodeTimer::start(encode_timings);
                let mut body_cells = 0usize;
                let mut writer = RlogWriter::new(rlog_config, identity)
                    .with_write_version(write_version)
                    .with_indexed_fields(indexed_fields)
                    .with_key_index_fields(key_index_fields)
                    .with_body_paths(body_paths.clone())
                    .with_sort_descriptor(writer_layout.descriptor, writer_layout.generation)
                    .with_bloom_scope(writer_layout.bloom_scope);
                let mut push = |batch: ColumnarLogBatch| {
                    #[cfg(test)]
                    if let Some(hook) = &pushed_batch_hook {
                        hook(&batch);
                    }
                    if let Some(fold) = declared_stats.as_mut() {
                        #[cfg(feature = "stage-timing")]
                        encode_timer.fold(|| {
                            encode_cpu.fold(|| {
                                #[cfg(test)]
                                encode_cpu.on_stage(LogCpuStage::DeclaredStatFold);
                                fold.observe_batch(&batch)
                            })
                        });
                        #[cfg(not(feature = "stage-timing"))]
                        fold.observe_batch(&batch);
                    }
                    body_cells +=
                        body_cells_held_bytes(&body_paths, batch.num_rows, batch.body.data().len());
                    writer.push_columnar(batch)
                };
                let push_result = match payload {
                    #[cfg(not(feature = "stage-timing"))]
                    FlushPayload::Rows(records) => flush_rows_batch(records, row_order)
                        .and_then(|batch| push(batch).map_err(RlogEncodeError::Push)),
                    #[cfg(feature = "stage-timing")]
                    FlushPayload::Rows(records) => {
                        flush_rows_batch_cpu(records, row_order, &encode_cpu)
                            .and_then(|batch| push(batch).map_err(RlogEncodeError::Push))
                    }
                    FlushPayload::Columnar(batches) => batches
                        .into_iter()
                        .try_for_each(push)
                        .map_err(RlogEncodeError::Push),
                };
                // The cells of the declared body paths, which `finish` builds and
                // frees, held on the gauge that already holds the payload's
                // attribute cells. A payload with no charge has no gauge.
                let body_cells_charge = charges
                    .first()
                    .filter(|_| body_cells > 0)
                    .map(|c| c.budget().charge_for_flush(body_cells as u64));
                #[cfg(not(feature = "stage-timing"))]
                let finish_result = push_result.and_then(|()| {
                    match pages {
                        Some(pages) => writer.finish_with_stats_on(pages),
                        None => writer.finish_with_stats(),
                    }
                    .map_err(RlogEncodeError::Finish)
                });
                #[cfg(feature = "stage-timing")]
                let finish_result = push_result.and_then(|()| {
                    match pages {
                        Some(pages) => writer.finish_with_encode_stats_on(pages),
                        None => writer.finish_with_encode_stats(),
                    }
                    .map(|(bytes, stats, encode)| {
                        encode_cpu.writer(encode);
                        (bytes, stats)
                    })
                    .map_err(RlogEncodeError::Finish)
                });
                drop(body_cells_charge);
                // `Encode` closes here, immediately after `finish_with_stats`
                // returns: the hash below and the bloom-sample fold and
                // `record_postings` after the job are bookkeeping on an
                // already-finished object, not part of RLOG serialization, and
                // must not grow the figure this stage exists to attribute
                // precisely.
                #[cfg(feature = "stage-timing")]
                let encode_split = encode_timer.finish();
                // Fields evaluate in order, so `encode_cpu` closes the job's
                // CPU window after the content hash.
                EncodedLogFlush {
                    encoded: finish_result.map(|(bytes, stats)| EncodedRlog {
                        #[cfg(not(feature = "stage-timing"))]
                        content_hash: *blake3::hash(&bytes).as_bytes(),
                        #[cfg(feature = "stage-timing")]
                        content_hash: encode_cpu.content_hash(|| {
                            #[cfg(test)]
                            encode_cpu.on_stage(LogCpuStage::ContentHash);
                            *blake3::hash(&bytes).as_bytes()
                        }),
                        bytes,
                        stats,
                    }),
                    charges,
                    declared_stats,
                    #[cfg(feature = "stage-timing")]
                    encode_split,
                    #[cfg(feature = "stage-timing")]
                    encode_cpu: encode_cpu.finish(),
                }
            });
        let encode_outcome = self.bound_to_deadline(deadline_ns, encode).await;
        self.metrics.record_flush_phase(
            FlushPhase::Encode,
            elapsed_ns(encode_start_ns, self.clock.now_ns()),
        );
        let encoded = match encode_outcome {
            Some(Ok(encoded)) => encoded,
            Some(Err(err)) => {
                // Gate fault: see `GATE_DEADLINE_MESSAGE`.
                self.metrics.record_flush_gate_fault();
                self.lose(tenant_hash, AckedLossCause::GateFault, buffered_rows);
                tracing::error!(
                    shard = self.shard,
                    error = %err,
                    "ravel-ingest: write gate returned no log flush encode result"
                );
                self.ack_waiters(waiters, Err(LogWriteError::ShardUnavailable));
                return;
            }
            None => {
                // Deadline: see `GATE_DEADLINE_MESSAGE`.
                self.metrics.record_abandoned_queue_deadline();
                self.lose(tenant_hash, AckedLossCause::QueueDeadline, buffered_rows);
                self.ack_waiters(
                    waiters,
                    Err(LogWriteError::Abandoned(GATE_DEADLINE_MESSAGE.into())),
                );
                return;
            }
        };
        // Held to this flush's terminal outcome (every early `return` below is
        // still inside this scope), then dropped here: that drop is the
        // ADR-0069 budget refund for exactly the bytes this buffer held.
        let _charges = encoded.charges;
        let declared_stats = encoded.declared_stats;
        #[cfg(feature = "stage-timing")]
        let encode_split = encoded.encode_split;
        #[cfg(feature = "stage-timing")]
        let encode_cpu = encoded.encode_cpu;
        let (bytes, content_hash) = match encoded.encoded {
            Ok(EncodedRlog {
                bytes,
                stats,
                content_hash,
            }) => {
                // Per-block bloom-construction time (issue #1516). The measurement
                // itself is nested inside the `Encode` window, taken inside
                // `finish_with_stats`; this fold is not, and runs after
                // the encode window closed. Folded in as one `bloom_blocks`-sample
                // batch, read before `record_postings` moves `stats`.
                #[cfg(feature = "stage-timing")]
                self.stage_timings.record_n(
                    LogStage::Bloom,
                    u64::from(stats.bloom_blocks),
                    Duration::from_nanos(stats.bloom_total_ns),
                );
                // Write-side POSTINGS metrics: section bytes, per-field distinct
                // counts, the cap-exceeded counter, and the bodies the declared
                // body paths could not parse. The retries below resend this
                // object, so each of them counts once per flush.
                self.metrics.record_postings(stats);
                (bytes, content_hash)
            }
            Err(RlogEncodeError::Finish(LogSegError::InconsistentStreamAttrs(msg))) => {
                self.metrics.record_stream_id_collision();
                self.lose(tenant_hash, AckedLossCause::MergeRefused, buffered_rows);
                self.ack_waiters(waiters, Err(LogWriteError::StreamIdCollision(msg)));
                return;
            }
            Err(RlogEncodeError::Push(e) | RlogEncodeError::Finish(e)) => {
                self.metrics.record_abandoned_input_rejected();
                self.lose(tenant_hash, AckedLossCause::InputRejected, buffered_rows);
                self.ack_waiters(waiters, Err(LogWriteError::SegmentBuild(e.to_string())));
                return;
            }
        };
        // Counted only once the encode completed: a refused object folded
        // cells for stamps that are never written.
        self.metrics.record_declared_stat_fold_cells(
            declared_stats
                .as_ref()
                .map_or(0, DeclaredStatAccum::cells_visited),
        );
        #[cfg(feature = "stage-timing")]
        self.stage_timings.record_encode(encode_split);
        #[cfg(feature = "stage-timing")]
        self.stage_timings.record_encode_cpu(encode_cpu);

        let data = Bytes::from(bytes);

        let data_key = match keys::data_key(
            &tenant_hash,
            Signal::Logs,
            self.shard,
            self.writer_id,
            self.epoch,
            seq,
            &content_hash,
        ) {
            Ok(k) => k,
            Err(e) => {
                self.metrics.record_abandoned_input_rejected();
                self.lose(tenant_hash, AckedLossCause::InputRejected, buffered_rows);
                self.ack_waiters(waiters, Err(LogWriteError::SegmentBuild(e.to_string())));
                return;
            }
        };

        // ADR-4233 decision 4: the bucket is fenced before the first PUT of
        // an object above the family's baseline.
        if let Err(refused) = grant
            .ensure_fenced(
                self.store.as_ref(),
                Signal::Logs,
                self.clock.as_ref(),
                self.rng.as_ref(),
                deadline_ns,
            )
            .await
        {
            self.refuse_compat(tenant_hash, buffered_rows, waiters, refused);
            return;
        }

        let mut log = FlushLog::new(
            Signal::Logs,
            self.shard,
            tenant_hash,
            seq,
            self.metrics.slow_lines(),
        );
        let data_put_start_ns = self.clock.now_ns();
        let data_put =
            self.put_data_object_with_retry(&data_key, data.clone(), deadline_ns, &grant, &mut log);
        #[cfg(feature = "stage-timing")]
        let data_put = PollCpu::new(Arc::clone(&self.stage_timings), LogCpuStage::Put, data_put);
        let data_put = data_put.await;
        self.metrics.record_flush_phase(
            FlushPhase::DataPut,
            elapsed_ns(data_put_start_ns, self.clock.now_ns()),
        );
        match data_put {
            Ok(()) => self.metrics.record_data_put(trigger, data.len() as u64),
            Err(PutAbort::Refused(refused)) => {
                self.refuse_compat(tenant_hash, buffered_rows, waiters, refused);
                return;
            }
            Err(PutAbort::Exhausted) => {
                self.metrics.record_abandoned_retry_exhausted();
                self.lose(tenant_hash, AckedLossCause::RetryExhausted, buffered_rows);
                self.ack_waiters(
                    waiters,
                    Err(LogWriteError::Abandoned(
                        "data object put exhausted retry budget or exceeded max_flush_lifetime"
                            .into(),
                    )),
                );
                return;
            }
        }

        let commit_build_start_ns = self.clock.now_ns();
        #[cfg(feature = "stage-timing")]
        let commit_build_cpu = self.stage_timings.cpu_now();
        #[cfg(test)]
        self.on_phase(FlushPhase::CommitBuild);
        let built = record::build(NewCommitRecord {
            tenant_hash,
            signal: Signal::Logs,
            shard: self.shard,
            writer_id: self.writer_id,
            writer_epoch: self.epoch,
            writer_seq: seq,
            object_size: data.len() as u64,
            content_hash,
            sample_count,
            series_count,
            min_event_ts_ns,
            max_event_ts_ns,
            min_ingest_ts_ns,
            max_ingest_ts_ns,
            segment_format_version: u32::from(write_version.number()),
            created_unix_ns: flush_open_ns,
            ingest_hour_bucket,
        })
        .map(|mut record| {
            // ADR-0873 wave 5a: stamp the declared-column extrema the encode
            // folded onto the commit record beside `sample_count`, against the
            // same row count. `build_stamps` gates on the {I64, BOOL} allowlist
            // and derives every `null_count` as `sample_count - non_null`, so
            // no stamp it emits is one this flush's own reader would drop
            // (decision 3). A declared set with no I64 or BOOL column or an
            // empty stamp list leaves the field absent, the legal default. An
            // I64 stamp's sum and zero count ride along unless the process
            // opted out (ADR-4628 decision 8); a BOOL stamp carries neither
            // (ADR-4628, BOOL zero count amendment).
            if let Some(declared_stats) = &declared_stats {
                let stamps = declared_stats.build_stamps(
                    &declared_columns,
                    record.sample_count,
                    self.config.emit_declared_stat_aggregates,
                );
                if !stamps.is_empty() {
                    ravel_commit::declared_stats::stamp_commit_record(&mut record, &stamps);
                }
            }
            record
        });
        #[cfg(feature = "stage-timing")]
        self.stage_timings.record_cpu(
            LogCpuStage::CommitBuild,
            self.stage_timings
                .cpu_now()
                .saturating_sub(commit_build_cpu),
        );
        self.metrics.record_flush_phase(
            FlushPhase::CommitBuild,
            elapsed_ns(commit_build_start_ns, self.clock.now_ns()),
        );
        let record = match built {
            Ok(r) => r,
            Err(e) => {
                self.metrics.record_abandoned_input_rejected();
                self.lose(tenant_hash, AckedLossCause::InputRejected, buffered_rows);
                self.ack_waiters(waiters, Err(LogWriteError::SegmentBuild(e.to_string())));
                return;
            }
        };

        let publish_start_ns = self.clock.now_ns();
        let published = self.publish_with_retry(&record, deadline_ns, &grant, &mut log);
        #[cfg(feature = "stage-timing")]
        let published = PollCpu::new(
            Arc::clone(&self.stage_timings),
            LogCpuStage::CommitPublish,
            published,
        );
        let published = published.await;
        self.metrics.record_flush_phase(
            FlushPhase::CommitPublish,
            elapsed_ns(publish_start_ns, self.clock.now_ns()),
        );
        match published {
            Ok(token) => {
                // Both PUTs landed: attribute this flush's PUT cost to the
                // tenant (ADR-0076 decision 2, success-time). `tenant_hash` is
                // `Copy` and untouched by the commit-record build above.
                self.metrics.record_flush_puts(tenant_hash);
                self.metrics.acked_rows().record_written(buffered_rows);
                self.ack_waiters(waiters, Ok(token));
                log.committed(CommittedFlush {
                    rows: record.sample_count,
                    input_bytes,
                    trigger,
                    flush_open_ns,
                    deferred_since_ns,
                });
            }
            Err(PutAbort::Refused(refused)) => {
                self.refuse_compat(tenant_hash, buffered_rows, waiters, refused);
            }
            Err(PutAbort::Exhausted) => {
                self.metrics.record_abandoned_retry_exhausted();
                self.lose(tenant_hash, AckedLossCause::RetryExhausted, buffered_rows);
                // NoPublishAfterAbandon is deliberately metrics-shard only: the
                // catalog-maintenance workload writes logs across forward clock
                // jumps of +9000 s and more, so a logs flush still in flight
                // when a write times out could land past the seal on correct
                // code, which would make the property fire false here.
                self.ack_waiters(
                    waiters,
                    Err(LogWriteError::Abandoned(
                        "commit publish exhausted retry budget or exceeded max_flush_lifetime"
                            .into(),
                    )),
                );
            }
        }
    }

    #[cfg(test)]
    fn on_phase(&self, phase: FlushPhase) {
        if let Some(hook) = self.phase_hook.get() {
            hook(phase);
        }
    }

    /// Counts the `buffered_rows` of one dropped flush, buffer or write of
    /// `tenant` under `cause` (ADR-5479 decision 5).
    fn lose(&self, tenant: TenantHash, cause: AckedLossCause, buffered_rows: u64) {
        self.metrics.acked_rows().record_lost(
            Signal::Logs,
            self.shard,
            tenant,
            cause,
            buffered_rows,
        );
    }

    /// Acks exactly this flush's own waiters with exactly this flush's own
    /// result: `waiters` was moved out of this flush's `LogTenantBuf` at pin
    /// time and never merged with another flush's, so there is no other waiter
    /// list this call could reach.
    fn ack_waiters(&self, waiters: Vec<LogAck>, result: Result<CommitToken, LogWriteError>) {
        let ok = result.is_ok();
        self.metrics.record_acks(waiters.len(), ok);
        for waiter in waiters {
            let _ = waiter.send(result.clone());
        }
    }

    /// Abandons a flush whose flush-open deadline already elapsed while it was
    /// queued for a permit, before it took one or attempted any store call
    /// (issue #1739). Its waiters are acked with a retryable `Abandoned` error
    /// and its byte charges are dropped, refunding the ADR-0069 budget.
    fn abandon_in_queue(&self, pinned: LogPinnedFlush) {
        let LogPinnedFlush {
            tenant_hash,
            buffered_rows,
            waiters,
            charges,
            ..
        } = pinned;
        self.metrics.record_abandoned_queue_deadline();
        self.lose(tenant_hash, AckedLossCause::QueueDeadline, buffered_rows);
        self.ack_waiters(
            waiters,
            Err(LogWriteError::Abandoned(
                "flush lifetime elapsed while queued for a shard flush permit".into(),
            )),
        );
        drop(charges);
    }

    /// Abandons a flush granted its permit at or past its pinned ingest hour's
    /// end plus `max_flush_lifetime`, before any store call (ADR-2708 D3). Its
    /// waiters are acked with a retryable `Abandoned` error and its byte
    /// charges are dropped.
    fn abandon_hour_bound(&self, pinned: LogPinnedFlush) {
        let LogPinnedFlush {
            tenant_hash,
            buffered_rows,
            waiters,
            charges,
            ..
        } = pinned;
        self.metrics.record_abandoned_hour_bound();
        self.lose(tenant_hash, AckedLossCause::HourBound, buffered_rows);
        self.ack_waiters(
            waiters,
            Err(LogWriteError::Abandoned(
                "flush permit granted past its ingest hour's flush bound".into(),
            )),
        );
        drop(charges);
    }

    /// Fails a flush the activation policy refused (ADR-4233): counted under
    /// its reason, its `buffered_rows` counted as lost, and its waiters acked
    /// with the refusal. The caller drops the flush's byte charges. The count
    /// is an upper bound for a refusal between commit retries: a commit PUT
    /// whose reply was lost may have landed.
    fn refuse_compat(
        &self,
        tenant_hash: TenantHash,
        buffered_rows: u64,
        waiters: Vec<LogAck>,
        refused: CompatPublishRefusal,
    ) {
        self.metrics.record_compat_refused(refused.reason());
        self.lose(tenant_hash, AckedLossCause::CompatRefused, buffered_rows);
        warn_publish_refused(Signal::Logs, Some(self.shard), tenant_hash, &refused);
        self.ack_waiters(waiters, Err(LogWriteError::CompatRefused(refused)));
    }

    /// Abandons a flush the activation policy refused at permit grant, before
    /// any store call, dropping its byte charges.
    fn abandon_compat(&self, pinned: LogPinnedFlush, refused: CompatPublishRefusal) {
        let LogPinnedFlush {
            tenant_hash,
            buffered_rows,
            waiters,
            charges,
            ..
        } = pinned;
        self.refuse_compat(tenant_hash, buffered_rows, waiters, refused);
        drop(charges);
    }

    /// Abandons a flush whose version chosen at permit grant sits below the
    /// tenant's format floor (ADR-1746 decision 4), before any store call.
    fn abandon_below_floor(&self, pinned: LogPinnedFlush, refused: BelowFormatFloor) {
        let LogPinnedFlush {
            tenant_hash,
            buffered_rows,
            waiters,
            charges,
            ..
        } = pinned;
        warn_flush_refused(Signal::Logs, self.shard, tenant_hash, &refused);
        self.lose(tenant_hash, AckedLossCause::FormatFloor, buffered_rows);
        self.ack_waiters(waiters, Err(LogWriteError::BelowFormatFloor(refused)));
        drop(charges);
    }

    /// Races `fut` against the remaining budget to `deadline_ns` on the injected
    /// `Clock`, returning `None` if the deadline is already past or elapses
    /// while `fut` is still in flight. Built on `tokio::select!` racing
    /// `self.clock.sleep(..)` rather than `tokio::time::timeout`, so the
    /// deadline stays on the injected clock a test can pin and advance.
    async fn bound_to_deadline<F, T>(&self, deadline_ns: i64, fut: F) -> Option<T>
    where
        F: Future<Output = T>,
    {
        let remaining_ns = deadline_ns.saturating_sub(self.clock.now_ns());
        if remaining_ns <= 0 {
            return None;
        }
        let remaining = Duration::from_nanos(u64::try_from(remaining_ns).unwrap_or(u64::MAX));
        tokio::select! {
            result = fut => Some(result),
            () = self.clock.sleep(remaining) => None,
        }
    }

    /// Retries the data-object PUT on a retryable store error until
    /// `deadline_ns`, or until `put_retry_max_attempts` retries when that sets
    /// a count limit, reusing the pinned `key`/`bytes` on every attempt. Each
    /// attempt is bounded to `deadline_ns` via [`Self::bound_to_deadline`], so
    /// one still running then is treated exactly like the abandonment path.
    /// The activation policy is asked before every attempt (ADR-4233
    /// decision 3).
    async fn put_data_object_with_retry(
        &self,
        key: &str,
        bytes: Bytes,
        deadline_ns: i64,
        grant: &PublishGrant,
        log: &mut FlushLog<'_>,
    ) -> Result<(), PutAbort> {
        // The flush answers it as a data PUT that exhausted its retries,
        // with no store call issued.
        if ravel_invariant::inv_fault!("ingest/data-put-refused") {
            return Err(PutAbort::Exhausted);
        }
        let mut attempt: u32 = 0;
        loop {
            grant
                .attempt_when_fresh(self.clock.as_ref(), deadline_ns)
                .await
                .map_err(PutAbort::Refused)?;
            let tally = RequestTally::new();
            let call = tally.scope(publish::put_data_object(
                self.store.as_ref(),
                key,
                bytes.clone(),
            ));
            let started_ns = self.clock.now_ns();
            let outcome = self.bound_to_deadline(deadline_ns, call).await;
            let ended_ns = self.clock.now_ns();
            self.metrics
                .record_flush_store_requests(FlushPut::Data, tally.requests());
            log.call_ended(EndedCall {
                put: FlushPut::Data,
                started_ns,
                ended_ns,
                requests: tally.requests(),
                outcome: outcome_of(&outcome),
            });
            match outcome {
                Some(Ok(())) => return Ok(()),
                Some(Err(PublishError::Store { source, .. })) if source.is_retryable() => {
                    // The deadline ends the retries. A `put_retry_max_attempts`
                    // below `u32::MAX` also limits their count, the first
                    // attempt not included (total attempts = this + 1).
                    if attempt >= self.config.put_retry_max_attempts
                        || self.clock.now_ns() >= deadline_ns
                    {
                        return Err(PutAbort::Exhausted);
                    }
                    self.metrics.record_put_retry();
                    self.backoff_sleep(attempt).await;
                    attempt = attempt.saturating_add(1);
                }
                Some(Err(_)) | None => return Err(PutAbort::Exhausted),
            }
        }
    }

    /// Retries the commit-record PUT under the same bounds as
    /// [`Self::put_data_object_with_retry`], passing `publish` a zero-retry
    /// policy so it attempts once per call and this loop checks `deadline_ns`
    /// between attempts. Includes the pinned-identity
    /// split-brain panic: identity is fixed at flush open, so a split-brain
    /// cannot fire on a benign retry and means the pinning invariant was broken
    /// upstream. The activation policy is asked before every attempt.
    async fn publish_with_retry(
        &self,
        record: &CommitRecord,
        deadline_ns: i64,
        grant: &PublishGrant,
        log: &mut FlushLog<'_>,
    ) -> Result<CommitToken, PutAbort> {
        let single_attempt = RetryPolicy {
            max_attempts: 0,
            base_delay: self.config.put_retry_base_delay,
            max_delay: self.config.put_retry_max_delay,
        };
        let mut attempt: u32 = 0;
        loop {
            grant
                .attempt_when_fresh(self.clock.as_ref(), deadline_ns)
                .await
                .map_err(PutAbort::Refused)?;
            let tally = RequestTally::new();
            let call = tally.scope(publish::publish_deferring_evidence(
                self.store.as_ref(),
                record,
                &single_attempt,
            ));
            let started_ns = self.clock.now_ns();
            let outcome = self.bound_to_deadline(deadline_ns, call).await;
            let ended_ns = self.clock.now_ns();
            self.metrics
                .record_flush_store_requests(FlushPut::Commit, tally.requests());
            log.call_ended(EndedCall {
                put: FlushPut::Commit,
                started_ns,
                ended_ns,
                requests: tally.requests(),
                outcome: outcome_of(&outcome),
            });
            match outcome {
                Some(Ok(token)) => {
                    // After the race, so the instrumented build's evidence
                    // read cannot abandon a landed commit, and bounded so it
                    // cannot hold the ack either.
                    publish::assert_commit_has_data_unless(self.store.as_ref(), record, || {
                        self.clock.sleep(publish::EVIDENCE_HEAD_TIMEOUT)
                    })
                    .await;
                    return Ok(token);
                }
                Some(Err(PublishError::SplitBrain { this, stored })) => {
                    panic!(
                        "ravel-ingest: fatal split-brain on pinned log flush identity: this={this} stored={stored}"
                    );
                }
                Some(Err(PublishError::Store { source, .. })) if source.is_retryable() => {
                    // Same bounds as `put_data_object_with_retry`: the deadline,
                    // and a count only below `u32::MAX`.
                    if attempt >= self.config.put_retry_max_attempts
                        || self.clock.now_ns() >= deadline_ns
                    {
                        return Err(PutAbort::Exhausted);
                    }
                    self.metrics.record_put_retry();
                    self.backoff_sleep(attempt).await;
                    attempt = attempt.saturating_add(1);
                }
                Some(Err(_)) | None => return Err(PutAbort::Exhausted),
            }
        }
    }

    async fn backoff_sleep(&self, attempt: u32) {
        let shift = attempt.min(20);
        let exp = self
            .config
            .put_retry_base_delay
            .saturating_mul(1u32 << shift);
        let capped = exp.min(self.config.put_retry_max_delay);
        let capped_ms = u64::try_from(capped.as_millis()).unwrap_or(u64::MAX);
        let jittered_ms = self.rng.jitter_ms(capped_ms);
        // Route the backoff wait through the injected `Clock`, not the tokio
        // timer, so retry timing shares the one clock the rest of the flush path
        // already uses (`bound_to_deadline`) and a test can drive it
        // deterministically by advancing that clock, with no real sleep.
        self.clock.sleep(Duration::from_millis(jittered_ms)).await;
    }
}

/// Handles one reaped flush task's outcome. A panic inside
/// [`LogFlushCtx::run_flush`] (the `SplitBrain` panic on a broken pinning
/// invariant, or any other) must still take this shard actor down with it,
/// exactly as it did before flush execution moved into its own spawned task:
/// resuming the unwind here propagates it out of `run()`'s own task, which
/// drops this actor (and `rx` with it), so the router observes the closed
/// mailbox and reports `ShardUnavailable`. A task ending by cancellation (never
/// triggered in today's code; `flushes` is never explicitly aborted) is merely
/// logged, since it carries no panic payload to propagate.
fn handle_flush_join_result(shard: u32, result: Result<(), JoinError>) {
    if let Err(join_err) = result {
        if join_err.is_panic() {
            std::panic::resume_unwind(join_err.into_panic());
        }
        tracing::error!(
            shard,
            error = %join_err,
            "ravel-ingest: log flush task ended abnormally (cancelled)"
        );
    }
}

/// RAII in-flight-flush accounting, the log-pipeline counterpart of
/// [`crate::shard`]'s guard. [`InFlightFlushGuard::new`] is the only way to
/// construct one and it performs the `+1`; `Drop` performs the `-1`. Pairing
/// them in one value is what keeps the gauge unbiased: an increment written as
/// a separate statement inside the spawned task never runs for a task dropped
/// before its first poll (a `JoinSet` dropped with tasks still queued, when the
/// actor unwinds out of `handle_flush_join_result` or the router drops the
/// actor), while dropping that task's future still fires the `Drop`. The gauge
/// clamps at 0 on read so nothing underflows, but the negative bias would
/// persist in that shard index's entry of the shared [`LogIngestMetrics`] map
/// for the process lifetime: entries are never removed, and every shard-actor
/// set (one per active `shard_count`, ADR-0052) records into the same entry
/// for a given index, so an entry biased to -2 would report 0 in flight while
/// two real flushes ran on another set's actor at that index.
///
/// The guard is constructed on the actor, in the same non-awaiting region that
/// moves the buffer into the flush task, so the gauge counts a flush from the
/// moment its memory leaves the actor: a task still waiting for a permit holds
/// its buffer and its ADR-0069 byte charge exactly as an executing one does, and
/// that memory is what ADR-0067's in-flight consequence is about.
struct InFlightFlushGuard {
    metrics: Arc<LogIngestMetrics>,
    shard: u32,
}

impl InFlightFlushGuard {
    fn new(metrics: Arc<LogIngestMetrics>, shard: u32) -> Self {
        metrics.record_inflight_flush_delta(shard, 1);
        InFlightFlushGuard { metrics, shard }
    }
}

impl Drop for InFlightFlushGuard {
    fn drop(&mut self) {
        self.metrics.record_inflight_flush_delta(self.shard, -1);
    }
}

pub(crate) struct LogShardActor {
    shard: u32,
    writer_id: Uuid,
    epoch: u64,
    next_seq: u64,
    /// Per-writer monotonic floor for the flush-open stamp (ADR-1307): the
    /// largest `created_unix_ns` this actor has stamped. `flush_tenant` raises
    /// each raw clock reading to this floor before stamping, so a backwards
    /// wall-clock step never mints a `created_unix_ns` below one already
    /// committed. In-process state only, never persisted: it resets to 0 on
    /// restart by construction (a fresh actor starts the floor at 0). The
    /// guarantee is therefore per-process; ADR-1307 records the cross-restart
    /// limitation (see [`LogShardActor::monotonic_flush_open_ns`]).
    last_flush_open_ns: i64,
    clock: Arc<dyn Clock>,
    config: IngestConfig,
    metrics: Arc<LogIngestMetrics>,
    /// Immutable bundle handed by `Arc::clone` to every spawned flush task
    /// (ADR-0067 decision 1).
    ctx: Arc<LogFlushCtx>,
    /// Bounds concurrently in-flight flush tasks (ADR-0067 decision 2). The
    /// shard's one FIFO flush semaphore.
    semaphore: Arc<Semaphore>,
    /// Each tenant's flush share on this shard (ADR-2708 D3).
    shares: TenantFlushShares,
    /// Tracks spawned flush tasks so `join_all_flushes` can await durability
    /// before `FlushNow`/`Shutdown`/the channel-close drain return, and so the
    /// actor loop can opportunistically reap finished ones (the `select!` branch
    /// in `run`) rather than growing this set for the shard's whole lifetime.
    flushes: JoinSet<()>,
    /// The arrivals of `flushes`, and the oldest arrival this actor publishes
    /// over them and `tenants`.
    unwritten: ShardUnwritten,
    rx: mpsc::Receiver<LogShardMsg>,
    tenants: HashMap<TenantId, LogTenantBuf>,
    /// The configured ADR-0069 ceiling, shared live with the router so the
    /// per-buffer memory backstop is a fraction of the limit the operator set.
    /// Read at trigger time rather than resolved once, because the router
    /// installs the budget after the actors are spawned.
    backstop_ceiling: BufferBudgetCeiling,
    /// [`IngestConfig::flush_deferral_cap_ns`], resolved once.
    deferral_cap_ns: i64,
    /// The earliest `deferred_since_ns` across `tenants`, `None` when no buffer
    /// is deferred. Lowered on every refusal and recomputed after each age
    /// tick and drain, so between those it can only read older than the
    /// truth, which errs toward refusing an append rather than accepting one.
    /// Published to `cap_flag` on every change.
    oldest_deferral_ns: Option<i64>,
    /// This shard's at-cap flag, shared with the router's `LogShardHandle` so
    /// the router refuses a write to a shard at the deferral cap before
    /// enqueue, buffered mode included.
    cap_flag: DeferralCapFlag,
    /// The router's generation state, for the scan-set check at flush open
    /// and the hand-back it may lead to (ADR-1642 scan-set amendment).
    scope: Arc<dyn FlushScope<LogShardMsg>>,
    /// See [`crate::shard`]'s `ShardActor::handing_back`.
    handing_back: bool,
    /// See [`crate::shard`]'s `ShardActor::in_place_warnings`.
    in_place_warnings: InPlaceWarnings,
    /// See [`crate::shard`]'s `ShardActor::mismatch_in_place`.
    mismatch_in_place: bool,
    /// See [`crate::shard`]'s `ShardActor::drain_rereads`.
    drain_rereads: Option<HashSet<TenantHash>>,
}

impl LogShardActor {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        shard: u32,
        writer_id: Uuid,
        epoch: u64,
        store: Arc<dyn ObjectStoreBackend>,
        clock: Arc<dyn Clock>,
        rng: Arc<dyn RngSource>,
        config: IngestConfig,
        metrics: Arc<LogIngestMetrics>,
        rx: mpsc::Receiver<LogShardMsg>,
        indexed_fields: Arc<IndexedFieldsOverlay>,
        backstop_ceiling: BufferBudgetCeiling,
        cap_flag: DeferralCapFlag,
        scope: Arc<dyn FlushScope<LogShardMsg>>,
        write_gate: WriteGateSlot,
        #[cfg(feature = "stage-timing")] stage_timings: Arc<LogStageTimings>,
    ) -> Self {
        cap_flag.publish(None, clock.now_ns());
        let unwritten = metrics.unwritten_arrivals().actor();
        let ctx = Arc::new(LogFlushCtx {
            shard,
            writer_id,
            epoch,
            store,
            clock: Arc::clone(&clock),
            rng,
            config,
            metrics: Arc::clone(&metrics),
            indexed_fields,
            #[cfg(feature = "stage-timing")]
            stage_timings,
            write_gate,
            #[cfg(test)]
            phase_hook: std::sync::OnceLock::new(),
            #[cfg(test)]
            row_order_override: std::sync::OnceLock::new(),
            #[cfg(test)]
            pushed_batch_hook: std::sync::OnceLock::new(),
            #[cfg(test)]
            coalesce_disabled: std::sync::OnceLock::new(),
        });
        LogShardActor {
            shard,
            writer_id,
            epoch,
            next_seq: 0,
            last_flush_open_ns: 0,
            clock,
            config,
            metrics,
            ctx,
            semaphore: Arc::new(Semaphore::new(config.max_inflight_flushes as usize)),
            shares: TenantFlushShares::new(config.flush_share_per_tenant()),
            flushes: JoinSet::new(),
            unwritten,
            rx,
            tenants: HashMap::new(),
            backstop_ceiling,
            deferral_cap_ns: config.flush_deferral_cap_ns(),
            oldest_deferral_ns: None,
            cap_flag,
            scope,
            handing_back: false,
            in_place_warnings: InPlaceWarnings::default(),
            mismatch_in_place: false,
            drain_rereads: None,
        }
    }

    pub(crate) async fn run(mut self) {
        // Dropped after every other local and before `self`, so a return or a
        // panic clears this actor's deferral before its mailbox closes.
        let _clear_cap_on_exit = self.cap_flag.clear_on_exit();
        // The flush-tick cadence runs on the injected `Clock`, not the tokio
        // timer, exactly as [`crate::shard::ShardActor::run`] does it: age-based
        // flush timing shares the one clock the age check itself reads, so a
        // test that advances the injected clock past `max_flush_delay` drives a
        // flush tick deterministically with no real sleep.
        let clock = Arc::clone(&self.clock);
        let flush_tick_ns =
            i64::try_from(self.config.effective_flush_tick().as_nanos()).unwrap_or(i64::MAX);
        let mut next_tick_ns = clock.now_ns().saturating_add(flush_tick_ns);
        loop {
            let until_ns = next_tick_ns.saturating_sub(clock.now_ns()).max(0);
            let until = Duration::from_nanos(u64::try_from(until_ns).unwrap_or(u64::MAX));
            tokio::select! {
                msg = self.rx.recv() => {
                    match msg {
                        Some(LogShardMsg::Write { tenant, records, ack, charge, arrival }) => {
                            // Per-shard skew (issue #865), identical bracketing
                            // to `crate::shard::ShardActor::run`: time the
                            // serial on-actor section only. The flush this may
                            // open runs in a spawned task, timed off-actor, and
                            // the `max_inflight_flushes` acquire now parks that
                            // task rather than the actor (issue #1641), so there
                            // is no on-actor permit wait left to exclude: this
                            // delta is pure merge-and-pin work.
                            let started_ns = self.clock.now_ns();
                            self.handle_write(tenant, records, ack, charge, arrival).await;
                            let on_actor_ns =
                                self.clock.now_ns().saturating_sub(started_ns).max(0) as u64;
                            self.metrics.record_shard_processed(self.shard, on_actor_ns);
                        }
                        Some(LogShardMsg::WriteColumnar { tenant, batch, ack, charge, arrival }) => {
                            let started_ns = self.clock.now_ns();
                            self.handle_write_columnar(tenant, *batch, ack, charge, arrival)
                                .await;
                            let on_actor_ns =
                                self.clock.now_ns().saturating_sub(started_ns).max(0) as u64;
                            self.metrics.record_shard_processed(self.shard, on_actor_ns);
                        }
                        Some(LogShardMsg::HandBack {
                            tenant,
                            payload,
                            acked,
                            charges,
                            arrival,
                            unwritten,
                        }) => {
                            self.handle_hand_back(tenant, payload, acked, charges, arrival)
                                .await;
                            self.unwritten.take_over(unwritten);
                        }
                        Some(LogShardMsg::FlushNow { done }) => {
                            // Not a teardown: this arm does not break, so the
                            // actor keeps running and anything the drain could
                            // not stamp is retried by a later trigger.
                            self.flush_all(FlushTrigger::Manual, DrainIntent::Retryable)
                                .await;
                            let _ = done.send(());
                        }
                        Some(LogShardMsg::Shutdown { done }) => {
                            let unprocessed = self.close_mailbox().await;
                            self.flush_all(FlushTrigger::Manual, DrainIntent::Teardown)
                                .await;
                            drop(unprocessed);
                            let _ = done.send(());
                            break;
                        }
                        None => {
                            // Every sender was dropped without an explicit
                            // shutdown. A graceful teardown is not a crash, and
                            // buffered records are only permitted to be lost to
                            // a crash (docs/consistency-model.md), so flush
                            // before breaking; log first so the close is
                            // observable even if the flush is abandoned.
                            if !self.tenants.is_empty() {
                                let (tenant_count, buffered_records) = self.buffered_summary();
                                tracing::warn!(
                                    shard = self.shard,
                                    tenant_count,
                                    buffered_records,
                                    "log shard actor channel closed without shutdown; \
                                     flushing buffered tenants before stopping"
                                );
                            }
                            self.flush_all(FlushTrigger::Manual, DrainIntent::Teardown)
                                .await;
                            break;
                        }
                    }
                }
                _ = clock.sleep(until) => {
                    self.flush_aged().await;
                    next_tick_ns = clock.now_ns().saturating_add(flush_tick_ns);
                }
                Some(result) = self.flushes.join_next_with_id(), if !self.flushes.is_empty() => {
                    self.flush_reaped(result);
                    self.shares.prune();
                    self.flush_arrival_pending().await;
                    self.record_queued_flushes();
                }
            }
        }
    }

    /// Closes this actor's mailbox before its teardown flush and absorbs every
    /// hand-back already queued; see `shard::ShardActor::close_mailbox`.
    async fn close_mailbox(&mut self) -> Vec<LogShardMsg> {
        self.rx.close();
        let mut unprocessed = Vec::new();
        while let Some(msg) = self.rx.recv().await {
            match msg {
                LogShardMsg::HandBack {
                    tenant,
                    payload,
                    acked,
                    charges,
                    arrival,
                    unwritten,
                } => {
                    self.absorb_records(&tenant, payload, acked, charges, arrival);
                    self.unwritten.take_over(unwritten);
                }
                other => unprocessed.push(other),
            }
        }
        unprocessed
    }

    /// Buffers `records` for `tenant` and opens a size-triggered flush if the
    /// buffer crossed its threshold. Everything here runs on the actor and
    /// returns once the flush task is spawned; the `max_inflight_flushes`
    /// acquire happens inside that task (ADR-1642).
    async fn handle_write(
        &mut self,
        tenant: TenantId,
        records: ShardRecords,
        mut ack: Option<LogAck>,
        charge: Option<Arc<IngestByteCharge>>,
        arrival: bool,
    ) {
        if records.is_empty() && ack.is_none() {
            // Nothing buffered: dropping `charge` here refunds its bytes.
            return;
        }
        let arrival_ns = self.clock.now_ns();
        if self.refuse_at_deferral_cap(&mut ack, arrival_ns) {
            return;
        }
        let records_len = records.len() as u64;

        // Grab the timing handle before the mutable buffer borrow so recording
        // `merge` does not clash with the `&mut self.tenants` borrow held below.
        #[cfg(feature = "stage-timing")]
        let merge_timings = Arc::clone(&self.ctx.stage_timings);
        let buf = self.tenants.entry(tenant.clone()).or_default();
        #[cfg(feature = "stage-timing")]
        let merge_start = std::time::Instant::now();
        #[cfg(feature = "stage-timing")]
        let merge_cpu = merge_timings.cpu_now();
        #[cfg(all(test, feature = "stage-timing"))]
        merge_timings.on_cpu_stage(LogCpuStage::Merge);
        let bytes_added = match buf.merge_rows(records, arrival_ns) {
            Ok(bytes_added) => bytes_added,
            Err(refusal) => {
                // A row write into a columnar buffer that its conversion
                // refused. Nothing was buffered, so dropping the charge refunds
                // its bytes (ADR-0069).
                drop(charge);
                self.refuse_merge(&tenant, ack, refusal, records_len);
                return;
            }
        };
        #[cfg(feature = "stage-timing")]
        merge_timings.record(LogStage::Merge, merge_start.elapsed());
        #[cfg(feature = "stage-timing")]
        merge_timings.record_cpu(
            LogCpuStage::Merge,
            merge_timings.cpu_now().saturating_sub(merge_cpu),
        );
        buf.acked.push(records_len, ack.is_none());
        // The records are now buffered: hold their budget charge with the buffer
        // until it flushes (ADR-0069).
        if let Some(charge) = charge {
            buf.charges.push(charge);
        }
        if let Some(ack) = ack {
            buf.push_waiter(ack, arrival_ns);
        }
        self.metrics
            .record_buffered(bytes_added as u64, records_len);
        self.unwritten.arrived(arrival_ns);

        let should_flush = self
            .tenants
            .get(&tenant)
            .map(|b| {
                size_trigger_fires(
                    b.flush_est_bytes,
                    b.est_bytes,
                    &self.config,
                    self.backstop_ceiling.get(),
                )
            })
            .unwrap_or(false);
        if should_flush {
            if let Some(buf) = self.take_for_flush(&tenant) {
                self.flush_tenant(tenant, buf, FlushTrigger::Size, LagCheck::Enforced)
                    .await;
            }
        } else if arrival {
            self.open_arrival_flush(tenant).await;
        }
    }

    /// Merges records another shard handed back at flush open (ADR-1642
    /// scan-set amendment), the log counterpart of
    /// `shard::ShardActor::handle_hand_back`: no deferral-cap refusal, their
    /// charges join this buffer's, and their arrival bookkeeping widens it.
    async fn handle_hand_back(
        &mut self,
        tenant: TenantId,
        payload: FlushPayload,
        acked: AckedRuns,
        charges: Vec<Arc<IngestByteCharge>>,
        arrival: HandBackArrival,
    ) {
        if !self.absorb_records(&tenant, payload, acked, charges, arrival) {
            return;
        }
        let should_flush = self.tenants.get(&tenant).is_some_and(|buf| {
            size_trigger_fires(
                buf.flush_est_bytes,
                buf.est_bytes,
                &self.config,
                self.backstop_ceiling.get(),
            )
        });
        if should_flush && let Some(buf) = self.take_for_flush(&tenant) {
            self.flush_tenant(tenant, buf, FlushTrigger::Size, LagCheck::Enforced)
                .await;
        }
    }

    /// Merges records that are already admitted and charged into `tenant`'s
    /// buffer: a hand-back arriving here, or records a failed hand-back send
    /// returned to this shard. Returns `false` when they could not merge and
    /// were dropped, their buffered rows counted as lost by this shard.
    fn absorb_records(
        &mut self,
        tenant: &TenantId,
        payload: FlushPayload,
        acked: AckedRuns,
        charges: Vec<Arc<IngestByteCharge>>,
        arrival: HandBackArrival,
    ) -> bool {
        let lines = payload.row_count();
        let buf = self.tenants.entry(tenant.clone()).or_default();
        #[cfg(test)]
        {
            buf.piece_tail.disabled = self.ctx.coalesce_disabled.get().is_some();
        }
        if let Err(HandBackRefusal {
            refusal,
            buffered_rows,
        }) = buf.absorb(payload, acked, charges, arrival)
        {
            self.metrics
                .record_lines_refused_without_waiter(refusal.reason, lines);
            self.ctx
                .lose(tenant.hash(), AckedLossCause::MergeRefused, buffered_rows);
            tracing::error!(
                shard = self.shard,
                tenant_hash = %tenant.hash().to_hex(),
                lines,
                reason = refusal.reason.as_str(),
                error = %refusal.error,
                "ravel-ingest: handed-back log records could not merge into this shard's \
                 buffer; dropping them"
            );
            return false;
        }
        true
    }

    /// Answers a write its tenant buffer refused at merge: the waiter with the
    /// typed error, or, for a write with none (buffered mode, where the router
    /// already returned success), a count of its `lines` under the refusal's
    /// reason and one WARN line, and its lines counted as acknowledged rows
    /// lost, so the loss is visible.
    fn refuse_merge(
        &self,
        tenant: &TenantId,
        ack: Option<LogAck>,
        refusal: MergeRefusal,
        lines: u64,
    ) {
        match ack {
            Some(ack) => {
                let _ = ack.send(Err(refusal.error));
            }
            None => {
                self.metrics
                    .record_lines_refused_without_waiter(refusal.reason, lines);
                self.ctx
                    .lose(tenant.hash(), AckedLossCause::MergeRefused, lines);
                tracing::warn!(
                    shard = self.shard,
                    tenant_hash = %tenant.hash().to_hex(),
                    lines,
                    reason = refusal.reason.as_str(),
                    error = %refusal.error,
                    "ravel-ingest: refused a buffered log write its shard buffer could not \
                     merge; its lines are not stored"
                );
            }
        }
    }

    /// Hands `buf`'s records to the shards of the `count`-shard set that
    /// `shard_for_log` routes them to, the log counterpart of
    /// `shard::ShardActor::hand_back`: every target's liveness first, the
    /// buffer back untouched if one is not live, then strict waiters answered
    /// `Abandoned` and a clone of every charge to each target. Columnar batches
    /// are re-partitioned by the same rule the router's columnar path uses.
    /// Each target gets the acknowledgement flags of its own rows, in their
    /// order. A failed send returns its records, flags and charges in
    /// [`HandedBack::kept`], as in the metrics actor, and so does a full
    /// mailbox on a send that may not wait.
    async fn hand_back(
        &mut self,
        tenant: &TenantId,
        mut buf: LogTenantBuf,
        count: u32,
        reason: HandBackReason,
    ) -> HandedBack<LogTenantBuf> {
        let mut targets: Vec<u32> = match &buf.content {
            BufContent::Empty => Vec::new(),
            BufContent::Rows(records) => records
                .iter()
                .map(|r| shard_for_log(&r.stream_id, count))
                .collect(),
            BufContent::Columnar(batches) => batches
                .iter()
                .flat_map(|b| {
                    b.stream_refs
                        .iter()
                        .map(|&r| shard_for_log(&b.stream_ids[r as usize], count))
                })
                .collect(),
        };
        targets.sort_unstable();
        targets.dedup();
        let mut senders = Vec::with_capacity(targets.len());
        for &target in &targets {
            match self.scope.live_sender(count, target) {
                Some(tx) => senders.push(tx),
                None => {
                    return HandedBack {
                        delivered: false,
                        kept: Some(buf),
                        target_dead: true,
                    };
                }
            }
        }

        let waiters = buf.take_waiters();
        self.ctx.ack_waiters(
            waiters,
            Err(LogWriteError::Abandoned(reason.abandoned_message().into())),
        );
        let LogTenantBuf {
            content,
            acked,
            oldest_arrival_ns,
            min_ingest_ts_ns,
            max_ingest_ts_ns,
            charges,
            deferred_since_ns,
            hand_back_blocked,
            mismatch_held_since_ns,
            ..
        } = buf;
        let arrival = HandBackArrival {
            oldest_arrival_ns,
            min_ingest_ts_ns,
            max_ingest_ts_ns,
        };
        let mut payloads: HashMap<u32, (FlushPayload, AckedRuns)> = HashMap::new();
        // One flag per buffered row. Driven by the rows, so a missing flag
        // could cost a count and not a row.
        let mut row_flags = acked.row_flags();
        match content {
            BufContent::Empty => {}
            BufContent::Rows(records) => {
                for record in records {
                    let target = shard_for_log(&record.stream_id, count);
                    let (part, part_acked) = payloads
                        .entry(target)
                        .or_insert_with(|| (FlushPayload::Rows(Vec::new()), AckedRuns::default()));
                    if let FlushPayload::Rows(into) = part {
                        into.push(record);
                        part_acked.push(1, row_flags.next().unwrap_or(false));
                    }
                }
            }
            BufContent::Columnar(batches) => {
                for batch in batches {
                    let mut batch_flags = row_flags.by_ref().take(batch.num_rows);
                    let stream_targets: Vec<u32> = batch
                        .stream_ids
                        .iter()
                        .map(|id| shard_for_log(id, count))
                        .collect();
                    let mut batch_acked: HashMap<u32, AckedRuns> = HashMap::new();
                    for (&stream, buffered) in batch.stream_refs.iter().zip(&mut batch_flags) {
                        batch_acked
                            .entry(stream_targets[stream as usize])
                            .or_default()
                            .push(1, buffered);
                    }
                    // This refusal cannot happen: every buffered batch is a write
                    // the router's `validate()` accepted, or a partition of one,
                    // a piece `submit_pieces` accepted (its `check_pieces` runs
                    // the full `validate()` too), a conversion `try_from_rows`
                    // built, or a merge of such batches (`merge_batches`, whose
                    // output is the batch `append` builds from them and so
                    // validates), and a partition of a valid batch validates.
                    // `validate()` covers a strict superset of what
                    // `partition_columnar` refuses on (column lengths, stream
                    // refs, cell counts). A refusal is a bug, dropped loudly and
                    // its buffered rows counted, as a hand-back that cannot merge
                    // is below.
                    let parts = match partition_columnar(batch, count) {
                        Ok(parts) => parts,
                        Err(err) => {
                            tracing::error!(
                                shard = self.shard,
                                error = %err,
                                "ravel-ingest: a buffered columnar batch could not be \
                                 re-partitioned for hand-back; dropping it"
                            );
                            self.ctx.lose(
                                tenant.hash(),
                                AckedLossCause::MergeRefused,
                                batch_acked.values().map(AckedRuns::buffered_rows).sum(),
                            );
                            continue;
                        }
                    };
                    for (target, part) in parts {
                        let (into, into_acked) = payloads.entry(target).or_insert_with(|| {
                            (FlushPayload::Columnar(Vec::new()), AckedRuns::default())
                        });
                        if let FlushPayload::Columnar(into) = into {
                            into.push(part);
                            into_acked.append(batch_acked.remove(&target).unwrap_or_default());
                        }
                    }
                }
            }
        }
        let wait = self.scope.may_wait_on(count);
        let mut delivered = false;
        let mut kept: Option<LogTenantBuf> = None;
        let mut target_dead = false;
        for (target, tx) in targets.into_iter().zip(senders) {
            let Some((payload, acked)) = payloads.remove(&target) else {
                continue;
            };
            let unwritten = self
                .metrics
                .unwritten_arrivals()
                .hand_over(oldest_arrival_ns, acked.buffered_rows() > 0);
            let msg = LogShardMsg::HandBack {
                tenant: tenant.clone(),
                payload,
                acked,
                charges: charges.clone(),
                arrival,
                unwritten,
            };
            let Err(refused) = send_hand_back(&tx, msg, wait).await else {
                delivered = true;
                continue;
            };
            target_dead |= refused.closed;
            let LogShardMsg::HandBack {
                payload,
                acked,
                charges: returned,
                unwritten,
                ..
            } = refused.msg
            else {
                continue;
            };
            unwritten.returned();
            let charges = if kept.is_some() { Vec::new() } else { returned };
            let rest = kept.get_or_insert_with(|| LogTenantBuf {
                deferred_since_ns,
                hand_back_blocked,
                mismatch_held_since_ns,
                ..LogTenantBuf::default()
            });
            // Every payload here is cut from one buffer, so all share its
            // shape and merge with no conversion: this refusal cannot fire.
            let lines = payload.row_count();
            if let Err(HandBackRefusal {
                refusal,
                buffered_rows,
            }) = rest.absorb(payload, acked, charges, arrival)
            {
                self.metrics
                    .record_lines_refused_without_waiter(refusal.reason, lines);
                self.ctx
                    .lose(tenant.hash(), AckedLossCause::MergeRefused, buffered_rows);
                tracing::error!(
                    shard = self.shard,
                    lines,
                    reason = refusal.reason.as_str(),
                    error = %refusal.error,
                    "ravel-ingest: returned hand-back log records could not merge; dropping them"
                );
            }
        }
        HandedBack {
            delivered,
            kept,
            target_dead,
        }
    }

    /// The scan-set check at flush open, re-reading an untrusted view once per
    /// drain and never waiting on the store outside one; see
    /// `shard::ShardActor::scan_check`.
    async fn scan_check(
        &mut self,
        tenant: TenantHash,
        hour: u32,
        now_ns: i64,
        hold: &mut StaleViewHold,
        lag_check: LagCheck,
    ) -> ScanCheck {
        let verdict = self.scope.check(tenant, self.shard, hour, now_ns);
        if verdict != ScanCheck::Unknown
            || !self
                .drain_rereads
                .as_mut()
                .is_some_and(|reread| reread.insert(tenant))
            || hold.advance(
                self.scope.as_ref(),
                tenant,
                now_ns,
                self.config.max_flush_lifetime,
                matches!(lag_check, LagCheck::Enforced),
            ) == HoldState::Drop
        {
            return verdict;
        }
        reread_and_check(
            self.scope.as_ref(),
            self.clock.as_ref(),
            self.config.max_flush_lifetime,
            tenant,
            self.shard,
            hour,
            now_ns,
        )
        .await
    }

    /// Whether a flush on a generation view this router cannot trust stays
    /// unopened, its buffer kept whole for a later trigger; see
    /// `shard::ShardActor::keeps_unconfirmed_flush`.
    fn keeps_unconfirmed_flush(&self, lag_check: LagCheck, reason: &str) -> bool {
        if matches!(lag_check, LagCheck::Enforced) {
            return true;
        }
        tracing::warn!(
            signal = ?Signal::Logs,
            shard = self.shard,
            reason,
            "ravel-ingest: teardown bypass pass: writing a flush in place although it could \
             not be confirmed inside the read-side scan set"
        );
        false
    }

    /// Drops a buffer held closed on an untrusted generation view for
    /// `max_flush_lifetime` once a read issued after the hold was spent
    /// failed, or `max_flush_lifetime` more passed with no read confirming the
    /// view, or a teardown drain did not confirm it; see `shard::ShardActor::drop_stale_view_flush`.
    fn drop_stale_view_flush(
        &self,
        tenant_hash: TenantHash,
        buf: LogTenantBuf,
        lag_check: LagCheck,
    ) {
        self.metrics.record_abandoned_stale_provisioning();
        self.ctx.lose(
            tenant_hash,
            AckedLossCause::StaleProvisioning,
            buf.acked.buffered_rows(),
        );
        tracing::error!(
            signal = ?Signal::Logs,
            shard = self.shard,
            tenant_hash = %tenant_hash.to_hex(),
            rows = buf.record_count(),
            bytes = buf.est_bytes,
            teardown = !matches!(lag_check, LagCheck::Enforced),
            "ravel-ingest: dropping a flush held closed for max_flush_lifetime on a provisioning \
             view this router cannot trust: a read issued after the hold was spent failed, or \
             max_flush_lifetime more passed with no read confirming the view, or a teardown \
             drain did not confirm it; its records are not written"
        );
        self.ctx.ack_waiters(
            buf.waiters,
            Err(LogWriteError::Abandoned(STALE_VIEW_ABANDONED.into())),
        );
    }

    /// The columnar counterpart of [`Self::handle_write`] (ADR-0109 decision 5):
    /// buffers one already-partitioned [`ColumnarLogBatch`] for `tenant`,
    /// converting the buffer's rows first if it holds any
    /// ([`LogTenantBuf::merge_columnar`]). The flush-trigger accounting
    /// (`flush_est_bytes >= target_bytes`, or `est_bytes` past the memory
    /// backstop), the charge and waiter handling, a refusal's answer
    /// ([`Self::refuse_merge`]), and the size-flush path are identical to the
    /// row path.
    ///
    /// Every sender must check the batch first, with
    /// [`ColumnarLogBatch::validate`] (or on the parent it was partitioned
    /// from) or [`ColumnarLogBatch::validate_structure`]:
    /// [`est_columnar_object_bytes`] runs on arrival and indexes `stream_attrs` by `stream_refs` unchecked.
    /// [`crate::LogIngestRouter`] is the only production sender: its columnar
    /// path validates before it partitions, and its pieces path checks the
    /// structure of each piece.
    async fn handle_write_columnar(
        &mut self,
        tenant: TenantId,
        batch: ColumnarLogBatch,
        mut ack: Option<LogAck>,
        charge: Option<Arc<IngestByteCharge>>,
        arrival: bool,
    ) {
        if batch.is_empty() && ack.is_none() {
            // Nothing buffered: dropping `charge` here refunds its bytes.
            return;
        }
        let arrival_ns = self.clock.now_ns();
        if self.refuse_at_deferral_cap(&mut ack, arrival_ns) {
            return;
        }
        let records_len = batch.num_rows as u64;

        #[cfg(feature = "stage-timing")]
        let merge_timings = Arc::clone(&self.ctx.stage_timings);
        let buf = self.tenants.entry(tenant.clone()).or_default();
        #[cfg(test)]
        {
            buf.piece_tail.disabled = self.ctx.coalesce_disabled.get().is_some();
        }
        #[cfg(feature = "stage-timing")]
        let merge_start = std::time::Instant::now();
        #[cfg(feature = "stage-timing")]
        let merge_cpu = merge_timings.cpu_now();
        #[cfg(all(test, feature = "stage-timing"))]
        merge_timings.on_cpu_stage(LogCpuStage::Merge);
        let bytes_added = match buf.merge_columnar(batch, arrival_ns, &self.metrics) {
            Ok(bytes_added) => bytes_added,
            Err(refusal) => {
                // A columnar write into a row buffer whose conversion refused
                // it, as the row path refuses the reverse.
                drop(charge);
                self.refuse_merge(&tenant, ack, refusal, records_len);
                return;
            }
        };
        #[cfg(feature = "stage-timing")]
        merge_timings.record(LogStage::Merge, merge_start.elapsed());
        #[cfg(feature = "stage-timing")]
        merge_timings.record_cpu(
            LogCpuStage::Merge,
            merge_timings.cpu_now().saturating_sub(merge_cpu),
        );
        buf.acked.push(records_len, ack.is_none());
        if let Some(charge) = charge {
            buf.charges.push(charge);
        }
        if let Some(ack) = ack {
            buf.push_waiter(ack, arrival_ns);
        }
        self.metrics
            .record_buffered(bytes_added as u64, records_len);
        self.unwritten.arrived(arrival_ns);

        let should_flush = self
            .tenants
            .get(&tenant)
            .map(|b| {
                size_trigger_fires(
                    b.flush_est_bytes,
                    b.est_bytes,
                    &self.config,
                    self.backstop_ceiling.get(),
                )
            })
            .unwrap_or(false);
        if should_flush {
            if let Some(buf) = self.take_for_flush(&tenant) {
                self.flush_tenant(tenant, buf, FlushTrigger::Size, LagCheck::Enforced)
                    .await;
            }
        } else if arrival {
            self.open_arrival_flush(tenant).await;
        }
    }

    /// A buffer with a strict-mode waiter, or one whose flush would write at
    /// least `min_flush_bytes` of object,
    /// already justifies a PUT on the fast `max_flush_delay` clock; anything
    /// else is idle and waits for the slower `max_flush_delay_idle` instead
    /// (ADR-0051 section 7), or, below a non-zero `idle_flush_byte_floor`, for
    /// the sub-floor hold, `max_flush_lifetime` less one `effective_flush_tick()`
    /// (ADR-1737, [`idle_age_threshold`]). "Worth a PUT"
    /// is a claim about the object, so this
    /// reads the object-bytes estimate, not the buffered-memory charge (issue
    /// #1305). Strict-mode ack latency is unaffected:
    /// a strict write always leaves `waiters` non-empty for its whole flush
    /// window. Returns the trigger to record alongside the threshold.
    fn age_threshold_ns(&self, buf: &LogTenantBuf) -> (i64, FlushTrigger) {
        let has_priority =
            !buf.waiters.is_empty() || buf.flush_est_bytes >= self.config.min_flush_bytes;
        if has_priority {
            (
                duration_nanos_saturating(self.config.max_flush_delay),
                FlushTrigger::Age,
            )
        } else {
            idle_age_threshold(buf.flush_est_bytes, &self.config)
        }
    }

    /// Fires every due age trigger, deferred buffers first and oldest deferral
    /// first, exactly as [`crate::shard`]'s `ShardActor::flush_aged` does.
    async fn flush_aged(&mut self) {
        let now = self.clock.now_ns();
        let mut due: Vec<(i64, i64, TenantId, FlushTrigger)> = self
            .tenants
            .iter()
            .filter_map(|(tenant, buf)| {
                let oldest = buf.oldest_arrival_ns?;
                let (threshold_ns, trigger) = self.age_threshold_ns(buf);
                (buf.deferred_since_ns.is_some() || now.saturating_sub(oldest) >= threshold_ns)
                    .then(|| {
                        let since = buf.deferred_since_ns.unwrap_or(i64::MAX);
                        (since, oldest, tenant.clone(), trigger)
                    })
            })
            .collect();
        due.sort_unstable_by_key(|(since, oldest, ..)| (*since, *oldest));
        for (_, _, tenant, trigger) in due {
            if let Some(buf) = self.take_for_flush(&tenant) {
                self.flush_tenant(tenant, buf, trigger, LagCheck::Enforced)
                    .await;
            }
        }
        self.refresh_oldest_deferral();
        self.publish_unwritten();
    }

    /// The log counterpart of `crate::shard::ShardActor::take_for_flush`.
    fn take_for_flush(&mut self, tenant: &TenantId) -> Option<LogTenantBuf> {
        let mut buf = self.tenants.remove(tenant)?;
        buf.arrival_pending = false;
        Some(buf)
    }

    /// The log counterpart of `crate::shard::ShardActor::open_arrival_flush`.
    async fn open_arrival_flush(&mut self, tenant: TenantId) {
        if self.shares.in_flight(tenant.hash()) == 0 {
            if let Some(buf) = self.take_for_flush(&tenant) {
                self.flush_tenant(tenant, buf, FlushTrigger::Arrival, LagCheck::Enforced)
                    .await;
            }
        } else if let Some(buf) = self.tenants.get_mut(&tenant) {
            buf.arrival_pending = true;
            self.metrics.record_arrival_coalesced();
        }
    }

    /// Opens the flush of every buffer a strict-arrival write marked pending
    /// whose tenant now has no flush in flight, in [`Self::flush_aged`]'s
    /// order. The scan is over buffers the actor already holds, so it costs
    /// the tenant count per reap and nothing per write.
    async fn flush_arrival_pending(&mut self) {
        let mut due: Vec<(i64, i64, TenantId)> = self
            .tenants
            .iter()
            .filter(|(tenant, buf)| {
                buf.arrival_pending
                    && !buf.waiters.is_empty()
                    && self.shares.in_flight(tenant.hash()) == 0
            })
            .map(|(tenant, buf)| {
                (
                    buf.deferred_since_ns.unwrap_or(i64::MAX),
                    buf.oldest_arrival_ns.unwrap_or(i64::MAX),
                    tenant.clone(),
                )
            })
            .collect();
        if due.is_empty() {
            return;
        }
        due.sort_unstable_by_key(|(since, oldest, _)| (*since, *oldest));
        for (_, _, tenant) in due {
            if let Some(buf) = self.take_for_flush(&tenant) {
                self.flush_tenant(tenant, buf, FlushTrigger::Arrival, LagCheck::Enforced)
                    .await;
            }
        }
        self.refresh_oldest_deferral();
    }

    /// Answers a strict-mode write with [`LogWriteError::DeferralCapReached`],
    /// taking its ack, when a deferred flush on this shard has reached the
    /// deferral cap; the router refuses such a write before enqueue, and this
    /// catches one enqueued before the shard reached the cap. The caller
    /// returns on `true`, dropping the write's charge, which refunds it. A
    /// buffered-mode write carries no ack because the router already
    /// acknowledged it, so it is never refused here.
    fn refuse_at_deferral_cap(&self, ack: &mut Option<LogAck>, now_ns: i64) -> bool {
        let reached = self
            .oldest_deferral_ns
            .is_some_and(|since| deferral_cap_reached(since, now_ns, self.deferral_cap_ns));
        match ack.take() {
            Some(ack) if reached => {
                self.metrics.record_deferral_cap_refused();
                self.cap_flag.note_refusal(Signal::Logs, self.shard);
                self.ctx
                    .ack_waiters(vec![ack], Err(LogWriteError::DeferralCapReached));
                true
            }
            other => {
                *ack = other;
                false
            }
        }
    }

    /// Recomputes `oldest_deferral_ns` from the buffers, clearing it once every
    /// deferred flush has opened, and publishes it to the router.
    fn refresh_oldest_deferral(&mut self) {
        self.oldest_deferral_ns = self
            .tenants
            .values()
            .filter_map(|buf| buf.deferred_since_ns)
            .min();
        self.cap_flag
            .publish(self.oldest_deferral_ns, self.clock.now_ns());
    }

    /// Returns `(tenant_count, buffered_record_count)` across every buffered
    /// tenant, for the channel-close log line.
    fn buffered_summary(&self) -> (usize, u64) {
        let records: u64 = self.tenants.values().map(|buf| buf.record_count()).sum();
        (self.tenants.len(), records)
    }

    /// Drains every buffered tenant, then awaits durability (ADR-1307 finding
    /// F1). A clock-refused flush re-buffers its tenant (`flush_tenant`'s
    /// `RegressionRefused` arm), so a single snapshot of the key set is not
    /// exhaustive: a tenant re-inserted after the snapshot consumed its key
    /// would never be retried in this call. On the `Shutdown` and channel-close
    /// paths there is no later actor tick to retry it, so the re-buffered
    /// tenant would drop on teardown -- the exact loss the channel-close arm
    /// forbids. Retry over fresh snapshots until the map empties, bounded by
    /// [`MAX_FLUSH_ALL_PASSES`]. A *regression* refusal (ADR-1307) re-anchors
    /// the monotonic floor to the raw reading, so the next pass stamps it and
    /// proceeds; for that refusal the bound only guards a pathological clock
    /// stepping back on every reading.
    ///
    /// A *lag* refusal (ADR-1685) re-anchors nothing, so the bound is what ends
    /// the enforced loop and a [`DrainIntent::Teardown`] then keeps making
    /// passes with [`LagCheck::BypassedAtTeardown`] while tenants remain, under
    /// the same bound, rather than strand acknowledged buffered-mode rows; see
    /// [`MAX_FLUSH_ALL_PASSES`] for why those passes are a loop, and the
    /// ADR-1685 teardown amendment for what teardown residue takes.
    /// [`DrainIntent::Retryable`] never bypasses: its
    /// actor keeps running, so a later trigger retries once the host clock
    /// converges.
    ///
    /// Residue left by the bounds is never dropped silently, but it is only a
    /// durability defect when nothing will retry it, so `intent` decides how it
    /// is reported: an ERROR and the `flush_all_residue_tenants` bump on a
    /// [`DrainIntent::Teardown`], a WARN on [`DrainIntent::Retryable`], where
    /// the residue is still in the tenant map with its arrival bookkeeping and
    /// the actor is still running to flush it. Records a generation-mismatch
    /// hand-back returned from a full mailbox get one last pass that writes
    /// them in place, and can still be left buffered by the cases
    /// `shard::ShardActor::flush_all` names.
    async fn flush_all(&mut self, trigger: FlushTrigger, intent: DrainIntent) {
        self.drain_rereads = Some(HashSet::new());
        let mut passes = 0;
        while !self.tenants.is_empty() && passes < MAX_FLUSH_ALL_PASSES {
            self.flush_all_pass(trigger, LagCheck::Enforced).await;
            passes += 1;
            if self.holds_mismatch_rows() {
                tokio::task::yield_now().await;
            }
        }
        if matches!(intent, DrainIntent::Retryable) && self.holds_mismatch_rows() {
            self.mismatch_in_place = true;
            let held: Vec<TenantId> = self
                .tenants
                .iter()
                .filter(|(_, buf)| buf.mismatch_held_since_ns.is_some())
                .map(|(tenant, _)| tenant.clone())
                .collect();
            for tenant in held {
                if let Some(buf) = self.take_for_flush(&tenant) {
                    self.flush_tenant(tenant, buf, trigger, LagCheck::Enforced)
                        .await;
                }
            }
            self.mismatch_in_place = false;
        }
        let mut bypass_passes = 0;
        if matches!(intent, DrainIntent::Teardown) {
            while !self.tenants.is_empty() && bypass_passes < MAX_FLUSH_ALL_PASSES {
                self.flush_all_pass(trigger, LagCheck::BypassedAtTeardown)
                    .await;
                bypass_passes += 1;
            }
        }
        if !self.tenants.is_empty() {
            let (tenant_count, buffered_records) = self.buffered_summary();
            match intent {
                DrainIntent::Teardown => {
                    self.metrics.record_flush_all_residue(tenant_count as u64);
                    for (tenant, buf) in &self.tenants {
                        self.ctx.lose(
                            tenant.hash(),
                            AckedLossCause::ShutdownResidue,
                            buf.acked.buffered_rows(),
                        );
                    }
                    tracing::error!(
                        shard = self.shard,
                        tenant_count,
                        buffered_records,
                        passes,
                        bypass_passes,
                        "ravel-ingest: flush_all left buffered tenants unflushed after \
                         exhausting retry passes; acknowledged buffered-mode rows lost \
                         on this graceful drain"
                    );
                }
                DrainIntent::Retryable => {
                    tracing::warn!(
                        shard = self.shard,
                        tenant_count,
                        buffered_records,
                        passes,
                        "ravel-ingest: flush_all left buffered tenants unflushed after \
                         exhausting retry passes; the actor keeps running and these \
                         tenants stay buffered, so the next trigger (age tick or \
                         explicit flush) retries them"
                    );
                }
            }
        }
        self.drain_rereads = None;
        self.join_all_flushes().await;
        self.refresh_oldest_deferral();
        match intent {
            DrainIntent::Retryable => self.publish_unwritten(),
            DrainIntent::Teardown => self.unwritten.drained(),
        }
    }

    /// Whether a buffer still holds records a generation-mismatch hand-back
    /// left undelivered.
    fn holds_mismatch_rows(&self) -> bool {
        self.tenants
            .values()
            .any(|buf| buf.mismatch_held_since_ns.is_some())
    }

    /// One drain pass: a fresh snapshot of the buffered tenant keys, each
    /// flushed under `lag_check`. A refused flush re-inserts its key, which the
    /// next pass's snapshot picks up.
    async fn flush_all_pass(&mut self, trigger: FlushTrigger, lag_check: LagCheck) {
        let tenants: Vec<TenantId> = self.tenants.keys().cloned().collect();
        for tenant in tenants {
            if let Some(buf) = self.take_for_flush(&tenant) {
                self.flush_tenant(tenant, buf, trigger, lag_check).await;
            }
        }
    }

    /// Awaits every spawned flush task, not only ones triggered by this call:
    /// any still in flight from an earlier size/age trigger too. So a caller of
    /// `flush_all` (`FlushNow`, `Shutdown`, or the channel-close drain) only
    /// observes completion once every flush this shard has ever opened is
    /// durable or abandoned. Without this, pipelining would let `Shutdown`
    /// return (and the process exit) while an earlier flush's PUT was still in
    /// flight, silently discarding an acknowledged record -- and
    /// docs/consistency-model.md's buffered-mode contract tolerates only crash
    /// loss, not a graceful shutdown racing its own flushes.
    async fn join_all_flushes(&mut self) {
        while let Some(result) = self.flushes.join_next_with_id().await {
            self.flush_reaped(result);
            self.record_queued_flushes();
            self.publish_unwritten();
        }
        self.shares.prune();
    }

    /// Takes one ended flush task off the unwritten record, then hands its
    /// outcome to [`handle_flush_join_result`], which ends this actor when the
    /// task panicked.
    fn flush_reaped(&mut self, result: Result<(task::Id, ()), JoinError>) {
        match &result {
            Ok((id, ())) => self.unwritten.reaped(*id),
            Err(err) if err.is_panic() => {
                let buffered = self
                    .tenants
                    .values()
                    .filter(|buf| buf.acked.buffered_rows() > 0);
                self.unwritten
                    .leave(buffered.map(|buf| buf.oldest_arrival_ns));
            }
            Err(err) => self.unwritten.reaped(err.id()),
        }
        handle_flush_join_result(self.shard, result.map(|(_, ())| ()));
    }

    /// Publishes this shard's oldest unwritten arrival. It reads every buffer,
    /// so it does not run on a message: it runs at the age tick, after each
    /// flush that a drain reaps, and at the end of a drain that leaves the
    /// actor running.
    fn publish_unwritten(&self) {
        let buffers = self.tenants.values();
        self.unwritten
            .publish(buffers.map(|buf| buf.oldest_arrival_ns));
    }

    /// Whether `trigger` must be refused because this shard already has
    /// `max_queued_flushes` flush tasks spawned and not yet reaped (issue
    /// #1740), the log counterpart of
    /// [`crate::shard::ShardActor::queued_flush_cap_reached`]. `JoinSet::len`
    /// is exactly that count: a task leaves the set only when the select
    /// loop's reap arm or a drain joins it, so it covers both the flushes
    /// executing against the object store and the ones parked on the
    /// `max_inflight_flushes` semaphore. That parked queue is what ADR-1642
    /// left unbounded, and under `IngestByteBudgetLimit::Unlimited` nothing
    /// else bounds it.
    ///
    /// [`FlushTrigger::Manual`] is never refused. A drain (`FlushNow`,
    /// shutdown, channel close) has no later tick to retry a refusal, so
    /// refusing there would strand acknowledged buffered-mode records on
    /// teardown; it also needs no bound of its own, since `flush_all` awaits
    /// every spawned flush before it returns.
    ///
    /// A buffer that has crossed its per-(shard, tenant) memory backstop
    /// ([`memory_backstop_crossed`]) is never refused either, whatever the
    /// trigger, for the reasons on
    /// [`crate::shard::ShardActor::queued_flush_cap_reached`]: that backstop is
    /// the only bound on one buffer's resident memory, so the queue may exceed
    /// `max_queued_flushes` under memory pressure rather than let the buffer
    /// grow without one (PR #1903 review finding 1). The exempt path is this
    /// early return, the only way past the length check below; a refusal
    /// always counts on `flush_trigger_deferred`.
    ///
    /// The per-tenant share and the object backstop (ADR-2708 D3) apply as on
    /// [`crate::shard::ShardActor::queued_flush_cap_reached`]: an object-backstop
    /// crossing is exempt, a tenant at its share is refused, and a tenant with
    /// nothing spawned is never refused by the queue cap.
    fn queued_flush_cap_reached(
        &self,
        trigger: FlushTrigger,
        tenant_hash: TenantHash,
        buf: &LogTenantBuf,
    ) -> bool {
        if matches!(trigger, FlushTrigger::Manual) {
            return false;
        }
        if memory_backstop_crossed(buf.est_bytes, &self.config, self.backstop_ceiling.get())
            || object_backstop_crossed(buf.flush_est_bytes, &self.config)
        {
            return false;
        }
        if self.shares.at_share(tenant_hash) {
            return true;
        }
        if self.shares.in_flight(tenant_hash) == 0 {
            return false;
        }
        self.flushes.len() >= self.config.queued_flush_cap()
    }

    /// Publishes this shard's spawned-but-unreaped flush-task count (issue
    /// #1740). Called wherever `flushes` changes length, so the gauge always
    /// reads the value the next trigger will be tested against.
    fn record_queued_flushes(&self) {
        self.metrics
            .record_shard_flushes_queued(self.shard, self.flushes.len() as u64);
    }

    /// The flush-open stamp for this flush: `raw_ns` (the single flush-open
    /// clock reading) raised to this writer's monotonic floor (ADR-1307),
    /// mirroring [`crate::shard::ShardActor::monotonic_flush_open_ns`].
    ///
    /// `raw_ns` is plausibility-checked here first
    /// (`checked_ingest_hour_bucket`), so a sub-floor or otherwise garbage
    /// reading fails loud before the floor can hide it: raising a garbage
    /// reading to an armed floor would defeat that check.
    ///
    /// The reading carries no ordering guarantee on its own: a backwards
    /// wall-clock step (an NTP correction, a manual set) can read below a stamp
    /// this writer already committed. Stamping that raw reading as
    /// `created_unix_ns` would let a stale duplicate entry outrank its own
    /// correction under the query-time dedup order (docs/catalog-and-mvcc.md
    /// "Cross-segment duplicate samples"), whose primary key is
    /// `created_unix_ns`. Raising each reading to `last_flush_open_ns` keeps
    /// stamps non-decreasing within this writer's process lifetime and counts
    /// every step it absorbs (`clock_regressions`).
    ///
    /// A backwards step is absorbed only up to [`MAX_FLUSH_CLOCK_HOLD_NS`].
    /// Beyond that the flush is refused with a typed error rather than stamped
    /// (`clock_regressions_refused`) and the floor re-anchors to `raw_ns`, so a
    /// single spurious forward glitch that ratcheted the floor into a future
    /// ingest hour cannot pin every later flush there.
    ///
    /// The floor is in-process state, never persisted, so it resets to 0 on
    /// restart by construction. The guarantee is per-process; ADR-1307 records
    /// the cross-restart limitation.
    fn monotonic_flush_open_ns(
        &mut self,
        raw_ns: i64,
        lag_check: LagCheck,
    ) -> Result<i64, FlushClockError> {
        checked_ingest_hour_bucket(raw_ns).map_err(FlushClockError::InvalidReading)?;
        match store_clock_lag(raw_ns, self.ctx.store.observed_store_time_ns()) {
            StoreClockLag::WithinAllowance => {}
            StoreClockLag::Unobserved => self.metrics.record_clock_lag_unchecked(),
            StoreClockLag::Refused { lag_ns, msg } => match lag_check {
                LagCheck::Enforced => {
                    self.metrics.record_clock_lag_refused();
                    tracing::warn!(
                        shard = self.shard,
                        raw_ns,
                        lag_ns,
                        "ravel-ingest: log flush clock lags the object store's observed clock beyond the clock-skew allowance; refusing the flush"
                    );
                    return Err(FlushClockError::LagRefused(msg));
                }
                LagCheck::BypassedAtTeardown => {
                    self.metrics.record_clock_lag_bypassed_at_shutdown();
                    tracing::warn!(
                        shard = self.shard,
                        raw_ns,
                        lag_ns,
                        "ravel-ingest: log teardown bypass pass: publishing despite store-clock lag; the commit may land in a sealed hour"
                    );
                }
            },
        }
        if raw_ns >= self.last_flush_open_ns {
            self.last_flush_open_ns = raw_ns;
            return Ok(raw_ns);
        }
        let held_ns = self.last_flush_open_ns - raw_ns;
        if held_ns > MAX_FLUSH_CLOCK_HOLD_NS {
            self.last_flush_open_ns = raw_ns;
            self.metrics.record_clock_regression_refused();
            tracing::warn!(
                shard = self.shard,
                held_ns,
                bound_ns = MAX_FLUSH_CLOCK_HOLD_NS,
                "ravel-ingest: flush clock regressed beyond the monotonic hold bound; refusing the flush and re-anchoring the floor"
            );
            return Err(FlushClockError::RegressionRefused(format!(
                "flush clock regressed {held_ns} ns below the previous flush-open stamp, \
                 beyond the monotonic hold bound of {MAX_FLUSH_CLOCK_HOLD_NS} ns; \
                 refusing the flush (ADR-1307)"
            )));
        }
        self.metrics.record_clock_regression();
        tracing::warn!(
            shard = self.shard,
            regression_ns = held_ns,
            "ravel-ingest: flush clock stepped backwards; held flush-open stamp to per-writer monotonic floor"
        );
        Ok(self.last_flush_open_ns)
    }

    /// Pins `buf`'s flush identity, then moves `buf`'s payload, waiters, and
    /// ADR-0069 charges into a task spawned onto [`LogFlushCtx::run_flush`]
    /// (ADR-0067 decision 1), mirroring [`crate::shard::ShardActor::flush_tenant`].
    /// Everything up to the spawn runs here, on the actor; nothing after it
    /// does. The `max_inflight_flushes` acquire is inside the spawned task
    /// (ADR-1642), so neither a slow encode, a slow PUT, nor a wait for a permit
    /// blocks the actor from processing its next message. True even at
    /// `max_inflight_flushes == 1`: the actor returns from this call, and
    /// therefore drains its channel and keeps ticking its age trigger, the
    /// moment the task is spawned.
    ///
    /// An empty buffer never reaches a spawned task: there is nothing to encode,
    /// and a flush identity pinned for nothing would burn a `seq` for no object.
    async fn flush_tenant(
        &mut self,
        tenant: TenantId,
        mut buf: LogTenantBuf,
        trigger: FlushTrigger,
        lag_check: LagCheck,
    ) {
        // `waiters` is empty on the record-less path below by construction: the
        // log router mints a strict-mode ack only for a shard that actually
        // received records (`by_shard`/the columnar partition only holds shards
        // with at least one row, and the ack rides that same shard message), so
        // a record-less buffer has nobody to answer. If that ever changes, this
        // returns without acking and the router reads the dropped oneshot as a
        // dead shard; the assert makes the invariant loud rather than silently
        // dropping. Dropping `charges` on that path is the ADR-0069 refund.
        //
        // Emptiness is checked by reference, before the flush clock is read and
        // before the buffer is consumed: an empty buffer must neither advance the
        // monotonic floor nor be re-buffered on the refuse arm below, and the
        // retryable arm re-inserts `buf` whole (ADR-1307 finding 1).
        let is_empty = match &buf.content {
            BufContent::Empty => true,
            BufContent::Rows(records) => records.is_empty(),
            BufContent::Columnar(batches) => batches.iter().all(|b| b.is_empty()),
        };
        if is_empty {
            drop(buf.charges);
            debug_assert!(buf.waiters.is_empty());
            return;
        }
        let raw_ns = self.clock.now_ns();
        let tenant_hash = tenant.hash();
        let refused = self.queued_flush_cap_reached(trigger, tenant_hash, &buf);
        if refused {
            buf.deferred_since_ns.get_or_insert(raw_ns);
        }
        if buf
            .deferred_since_ns
            .is_some_and(|since| deferral_cap_reached(since, raw_ns, self.deferral_cap_ns))
            && !buf.waiters.is_empty()
        {
            // Deferred for the whole deferral cap, so a flush opening from here
            // on pins past the read-side slack for this buffer's strict
            // records. Its strict-mode waiters are not acknowledged from that
            // flush; the records are still written, by the flush that opens
            // past the cap, so the answer is the outcome-unknown `Abandoned`
            // (503), and a client retry stores them twice: logs have no
            // query-time dedup.
            let waiters = buf.take_waiters();
            self.ctx.ack_waiters(
                waiters,
                Err(LogWriteError::Abandoned(DEFERRAL_CAP_ABANDONED.into())),
            );
        }
        if refused {
            // Issue #1740: this shard is already holding `max_queued_flushes`
            // flush windows, and this buffer is still under its memory
            // backstop. Refuse the trigger rather than spawn another task
            // to park on the semaphore, and put the buffer back exactly as it
            // arrived: records, waiters, `charges`, and the trigger bookkeeping
            // (`flush_est_bytes`, `est_bytes`, `oldest_arrival_ns`) all ride
            // back, so the age clock is not reset and the next tick re-fires
            // this same trigger once a flush has been reaped. Nothing is acked
            // and nothing is dropped, so this is a deferral, not a shed
            // (ADR-1642 amendment).
            //
            // The rows carry no ingest-hour bucket across the deferral, and
            // `deferred_since_ns` dates the first refusal so the deferral cap
            // bounds it; see `shard::ShardActor::flush_tenant` for why moving
            // that pin ahead of this check is not the fix it looks like.
            self.metrics.record_shard_flush_trigger_deferred(self.shard);
            let since = buf.deferred_since_ns.unwrap_or(raw_ns);
            self.oldest_deferral_ns = Some(self.oldest_deferral_ns.map_or(since, |o| o.min(since)));
            self.cap_flag.publish(self.oldest_deferral_ns, raw_ns);
            self.tenants.insert(tenant, buf);
            return;
        }
        // The flush-open stamp is decided before the buffer is consumed and before
        // `record_flush`: a refused flush never touched the store, so it must not
        // be counted as a flush that happened, and (on the retryable arm) its rows
        // must be re-buffered rather than dropped (ADR-1307 finding 1).
        let flush_open_ns = match self.monotonic_flush_open_ns(raw_ns, lag_check) {
            Ok(ns) => ns,
            Err(FlushClockError::InvalidReading(msg)) => {
                // A grossly broken raw reading is fail-loud and non-retryable
                // (`SegmentBuild`, 400): the buffer is dropped, `charges` refund
                // on drop.
                self.metrics.record_abandoned_input_rejected();
                self.ctx.lose(
                    tenant_hash,
                    AckedLossCause::InputRejected,
                    buf.acked.buffered_rows(),
                );
                self.ctx
                    .ack_waiters(buf.waiters, Err(LogWriteError::SegmentBuild(msg)));
                return;
            }
            Err(FlushClockError::RegressionRefused(msg) | FlushClockError::LagRefused(msg)) => {
                // Both arms are already counted inside the helper
                // (`clock_regressions_refused`, `clock_lag_refused`) and are
                // transient server conditions a later flush recovers from, so
                // both are retryable (`Abandoned`, 503), not a client
                // `SegmentBuild` (400) that would drop the buffered rows on a
                // conformant exporter. What recovers them differs.
                //
                // A REGRESSION refusal re-anchored the floor to `raw_ns` inside
                // the helper, so the next reading at or above `raw_ns`
                // proceeds: the bound is per backwards step, not global, and a
                // single backwards step refuses exactly one flush. It is not a
                // guarantee that only one flush is refused over the process
                // lifetime (ADR-1307 Consequences). A clock that keeps stepping
                // back beyond the bound refuses every flush for as long as that
                // continues, and within one drain the absorb path returns the held
                // stamp without advancing the floor, so a receding clock can refuse
                // one tenant, absorb the next few against the re-anchored value,
                // and refuse again.
                //
                // A LAG refusal (ADR-1685) re-anchors nothing, so every retry
                // against the same clock refuses identically until the host
                // clock converges. `MAX_FLUSH_ALL_PASSES` carries what that
                // means inside a drain, including the teardown bypass passes.
                //
                // Re-buffer the rows
                // so that next trigger flushes them (finding 1): `charges` ride
                // back with the buffer (the byte budget is not refunded, the bytes
                // are still held), and the whole buffer -- content and the
                // trigger bookkeeping (`flush_est_bytes`, which
                // drives the size trigger, `est_bytes`, which drives the memory
                // backstop, and `oldest_arrival_ns`) -- is preserved intact. Only `waiters` are
                // acked here and taken out of the re-inserted buffer: a waiter left
                // in it would be re-acked by the next flush against an
                // already-answered oneshot. A strict-mode waiter that retries on the
                // 503 re-enqueues records this buffer still holds; logs do not dedup
                // at query time, so the retry can duplicate a record, which is the
                // at-least-once contract strict mode already carries on any retry.
                let waiters = buf.take_waiters();
                self.ctx
                    .ack_waiters(waiters, Err(LogWriteError::Abandoned(msg)));
                self.tenants.insert(tenant, buf);
                return;
            }
        };
        let ingest_hour_bucket = match checked_ingest_hour_bucket(flush_open_ns) {
            Ok(bucket) => bucket,
            Err(msg) => {
                // Defensive: `flush_open_ns` was already hour-bucket-validated;
                // if it ever fails here it is fail-loud like InvalidReading.
                self.metrics.record_abandoned_input_rejected();
                self.ctx.lose(
                    tenant_hash,
                    AckedLossCause::InputRejected,
                    buf.acked.buffered_rows(),
                );
                self.ctx
                    .ack_waiters(buf.waiters, Err(LogWriteError::SegmentBuild(msg)));
                return;
            }
        };
        // ADR-1642 scan-set amendment: write under this shard index only if
        // the read side scans it for the hour this flush is about to pin, and
        // no other generation owns that hour alone (issue #2429).
        let verdict = self
            .scan_check(
                tenant_hash,
                ingest_hour_bucket,
                raw_ns,
                &mut buf.stale_view_hold,
                lag_check,
            )
            .await;
        let buf = match verdict {
            ScanCheck::InScanSet => {
                self.handing_back = false;
                self.in_place_warnings.rearm(tenant_hash);
                buf.stale_view_hold.clear();
                buf
            }
            ScanCheck::HandBack {
                target_count,
                reason: HandBackReason::GenerationMismatch,
                ..
            } if mismatch_retry_spent(
                buf.mismatch_held_since_ns,
                buf.deferred_since_ns,
                raw_ns,
                self.deferral_cap_ns,
            ) =>
            {
                // This flush opens at or past the cap, so, as on the deferral
                // path, no strict waiter is acknowledged from it.
                buf.stale_view_hold.clear();
                let waiters = buf.take_waiters();
                self.ctx.ack_waiters(
                    waiters,
                    Err(LogWriteError::Abandoned(DEFERRAL_CAP_ABANDONED.into())),
                );
                self.metrics.record_generation_mismatch_written_in_place();
                self.handing_back = false;
                if self.in_place_warnings.should_warn(
                    tenant_hash,
                    InPlaceCause::RetrySpent,
                    ingest_hour_bucket,
                ) {
                    tracing::warn!(
                        signal = ?Signal::Logs,
                        shard = self.shard,
                        tenant_hash = %tenant_hash.to_hex(),
                        ingest_hour_bucket,
                        target_count,
                        "ravel-ingest: a generation-mismatch hand-back kept failing for the \
                         flush deferral cap; writing the flush in place in an ingest hour \
                         another shard generation owns; readers find the records, but a \
                         pushdown split over this hour may see their streams at two shard \
                         indices"
                    );
                }
                buf
            }
            ScanCheck::HandBack {
                scan_count,
                target_count,
                reason,
            } => {
                let handed = self.hand_back(&tenant, buf, target_count, reason).await;
                if handed.delivered {
                    self.metrics.record_rerouted_flush(reason);
                    if !std::mem::replace(&mut self.handing_back, true) {
                        tracing::warn!(
                            signal = ?Signal::Logs,
                            shard = self.shard,
                            ingest_hour_bucket,
                            scan_count,
                            target_count,
                            reason = reason.label(),
                            "ravel-ingest: flush would write outside the read-side scan set \
                             of its ingest hour, or into an hour another shard generation \
                             owns; handing its rows to that hour's shard generation"
                        );
                    }
                }
                let target_dead = handed.target_dead;
                let Some(mut buf) = handed.kept else {
                    self.in_place_warnings.rearm(tenant_hash);
                    return;
                };
                buf.stale_view_counted = false;
                buf.stale_view_hold.clear();
                let enforced = matches!(lag_check, LagCheck::Enforced);
                // A target that is not live cannot take the records on a
                // later flush, so only a full mailbox is retried.
                if reason == HandBackReason::GenerationMismatch
                    && (target_dead || !enforced || self.mismatch_in_place)
                {
                    self.metrics.record_generation_mismatch_written_in_place();
                    if !handed.delivered {
                        self.handing_back = false;
                    }
                    if self.in_place_warnings.should_warn(
                        tenant_hash,
                        InPlaceCause::DeadTarget,
                        ingest_hour_bucket,
                    ) {
                        tracing::warn!(
                            signal = ?Signal::Logs,
                            shard = self.shard,
                            tenant_hash = %tenant_hash.to_hex(),
                            ingest_hour_bucket,
                            target_count,
                            target_dead,
                            "ravel-ingest: writing a flush in place in an ingest hour another \
                             shard generation owns, because a hand-back target shard is dead, \
                             condemned or closed, or a drain found its mailbox still full; \
                             readers find the records, but a pushdown split over this hour \
                             may see their streams at two shard indices"
                        );
                    }
                    buf
                } else if enforced {
                    if reason == HandBackReason::GenerationMismatch {
                        buf.mismatch_held_since_ns.get_or_insert(raw_ns);
                    }
                    if !std::mem::replace(&mut buf.hand_back_blocked, true) {
                        self.metrics.record_hand_back_failure();
                        tracing::error!(
                            signal = ?Signal::Logs,
                            shard = self.shard,
                            tenant_hash = %tenant_hash.to_hex(),
                            ingest_hour_bucket,
                            target_count,
                            "ravel-ingest: a hand-back target log shard is dead, condemned, \
                             closed, or its mailbox full on a send that may not wait; keeping \
                             the records in this shard's buffer for a later flush to retry"
                        );
                    }
                    self.tenants.insert(tenant, buf);
                    return;
                } else {
                    self.metrics.record_teardown_unscanned_write();
                    tracing::error!(
                        signal = ?Signal::Logs,
                        shard = self.shard,
                        tenant_hash = %tenant_hash.to_hex(),
                        ingest_hour_bucket,
                        scan_count,
                        target_count,
                        "ravel-ingest: teardown bypass pass: writing a flush in place under a \
                         shard index readers do not scan for its ingest hour, because a \
                         hand-back target shard is dead or condemned; the records are stored \
                         but no query returns them"
                    );
                    buf
                }
            }
            ScanCheck::Unknown => {
                let mut buf = buf;
                if !std::mem::replace(&mut buf.stale_view_counted, true) {
                    self.metrics.record_stale_provisioning_flush();
                }
                let enforced = matches!(lag_check, LagCheck::Enforced);
                if buf
                    .stale_view_hold
                    .advance(
                        self.scope.as_ref(),
                        tenant_hash,
                        raw_ns,
                        self.config.max_flush_lifetime,
                        enforced,
                    )
                    .drops(enforced)
                {
                    self.drop_stale_view_flush(tenant_hash, buf, lag_check);
                    return;
                }
                if self.keeps_unconfirmed_flush(lag_check, "no trusted generation view") {
                    self.tenants.insert(tenant, buf);
                    return;
                }
                buf
            }
        };
        // ADR-1746 decision 4, as in the metrics shard: refused on the cached
        // record before a `seq` is pinned or the PUT task is spawned.
        let open_version = self.scope.writing_version(FormatFamily::Rlog);
        let buf = match self
            .scope
            .floor_check(tenant_hash, FormatFamily::Rlog, open_version)
        {
            FloorCheck::Write => buf,
            FloorCheck::WriteBelow(below) => {
                warn_flush_written_below(Signal::Logs, self.shard, tenant_hash, &below);
                buf
            }
            FloorCheck::Refuse(refused) => {
                warn_flush_refused(Signal::Logs, self.shard, tenant_hash, &refused);
                self.ctx.lose(
                    tenant_hash,
                    AckedLossCause::FormatFloor,
                    buf.acked.buffered_rows(),
                );
                self.ctx
                    .ack_waiters(buf.waiters, Err(LogWriteError::BelowFormatFloor(refused)));
                return;
            }
            FloorCheck::NoView => {
                if self.keeps_unconfirmed_flush(lag_check, "no cached format floor") {
                    self.tenants.insert(tenant, buf);
                    return;
                }
                buf
            }
        };
        let LogTenantBuf {
            content,
            acked,
            est_bytes,
            oldest_arrival_ns,
            min_ingest_ts_ns,
            max_ingest_ts_ns,
            waiters,
            waiter_registered_ns,
            charges,
            deferred_since_ns,
            ..
        } = buf;
        let payload = match content {
            BufContent::Rows(records) => FlushPayload::Rows(records),
            BufContent::Columnar(batches) => FlushPayload::Columnar(batches),
            BufContent::Empty => {
                // Emptiness (including `BufContent::Empty`) returned at the top
                // of this function, so this arm is dead today. It is defence in
                // depth for a future content variant that reaches here empty,
                // and it fails closed with a typed error rather than panicking:
                // a panic in a shard actor kills the actor and every tenant it
                // serves, so a defensive residue here should cost one refused
                // flush, not the shard. Refund `charges` on drop and ack any
                // waiter with a typed error rather than dropping its oneshot
                // (which the router reads as a dead shard).
                self.metrics.record_abandoned_input_rejected();
                self.ctx.lose(
                    tenant_hash,
                    AckedLossCause::InputRejected,
                    acked.buffered_rows(),
                );
                drop(charges);
                self.ctx.ack_waiters(
                    waiters,
                    Err(LogWriteError::SegmentBuild(
                        "empty log buffer reached the flush payload stage".to_string(),
                    )),
                );
                return;
            }
        };
        // Last, after every arm that can refuse this flush: a `seq` is a flush
        // identity, and an empty or unbucketable buffer must not burn one for an
        // object that is never written.
        let seq = self.next_seq;
        self.next_seq += 1;
        self.metrics.record_flush(self.shard, trigger);
        // The deadline pinned here is the flush-open deadline. It bounds how
        // long the flush may sit queued for a permit: the spawned task checks it
        // before acquiring and abandons a flush already past it without taking a
        // permit (issue #1739 part 2). The budget for the flush's own store
        // calls is re-derived from the moment the permit is granted (part 1), so
        // a flush that waited behind a stalled prefix does not spend its lifetime
        // in the queue and drop already-acked rows with no PUT.
        // ADR-1307 finding 4: it derives from the raw clock reading, not the
        // (possibly floor-raised) stamp.
        let deadline_ns =
            raw_ns.saturating_add(duration_nanos_saturating(self.config.max_flush_lifetime));

        let identity = ObjectIdentity {
            tenant_hash: tenant_hash.0,
            shard: self.shard,
            writer_id: self.writer_id.into_bytes(),
            writer_epoch: self.epoch,
            writer_seq: seq,
        };
        let min_ingest_ts_ns = min_ingest_ts_ns.unwrap_or(flush_open_ns);
        let max_ingest_ts_ns = max_ingest_ts_ns.unwrap_or(flush_open_ns);

        let pinned = LogPinnedFlush {
            trigger,
            tenant_hash,
            seq,
            identity,
            ingest_hour_bucket,
            flush_open_ns,
            deadline_ns,
            min_ingest_ts_ns,
            max_ingest_ts_ns,
            payload,
            buffered_rows: acked.buffered_rows(),
            input_bytes: est_bytes as u64,
            deferred_since_ns,
            waiters,
            charges,
        };

        // ADR-0067 decision 2, amended for tenant isolation (issue #1641): the
        // `max_inflight_flushes` acquire runs INSIDE the spawned flush task, not
        // on the actor. Acquiring on the actor parked the whole `select!` loop at
        // the bound -- it stopped pulling channel messages, stopped the age-flush
        // tick, and stopped reaping finished flushes -- so one tenant whose
        // key prefix was throttled (S3 `503 SlowDown` is per-prefix) stalled
        // every co-resident tenant on the shard, including their age triggers.
        // Handing the acquire to the task keeps the actor draining and ticking no
        // matter how long a flush is stalled. Backpressure now propagates through
        // the ADR-0069 global byte budget: each flush's `charges` are held until
        // it completes, so a shard wedged on a throttled prefix drains the budget
        // and `try_charge` sheds at the ceiling, rather than parking the actor and
        // filling the bounded channel. ADR-1642 supersedes ADR-0067 decision 2
        // with exactly this, for all three ingest pipelines.
        //
        // The in-flight gauge is incremented here, by the guard's constructor,
        // and decremented by its `Drop` inside the task: see
        // [`InFlightFlushGuard`] for why the two must be one value. A flush
        // still waiting for a permit counts as in flight, because it is holding
        // a flush window of memory.
        let guard = InFlightFlushGuard::new(Arc::clone(&self.metrics), self.shard);
        let slot = self.shares.enter(tenant_hash);
        let semaphore = Arc::clone(&self.semaphore);
        let ctx = Arc::clone(&self.ctx);
        // Per-shard skew (issue #865): time the whole flush, which runs here off
        // the actor (ADR-0067). Bracketing `run_flush` from outside, rather than
        // inside it, keeps the measurement out of the pinned-identity path and
        // captures every exit `run_flush` takes, abandonment included. The
        // permit wait is bracketed separately, before the flush's own span, so
        // the two never overlap.
        let clock = Arc::clone(&self.clock);
        let metrics = Arc::clone(&self.metrics);
        let scope = Arc::clone(&self.scope);
        let shard = self.shard;
        // Issue #3533: the spawn reading closes every carried waiter's `queued`
        // span and opens the flush's `total`, which the task records on
        // whichever exit it takes.
        let spawn_ns = self.clock.now_ns();
        for registered_ns in waiter_registered_ns {
            self.metrics.record_strict_ack_phase(
                StrictAckPhase::Queued,
                elapsed_ns(registered_ns, spawn_ns),
            );
        }
        #[cfg(feature = "stage-timing")]
        let flush_timings = Arc::clone(&self.ctx.stage_timings);
        let rows = FlushRows::new(pinned.buffered_rows > 0);
        let open = OpenFlush::new(oldest_arrival_ns.unwrap_or(raw_ns), &rows);
        let flush_task = async move {
            let _guard = guard;
            let _rows = rows;
            let flush = async {
                let slot = slot;
                let mut pinned = pinned;
                // Issue #1739 part 2: a flush whose flush-open deadline already
                // elapsed while it sat in the spawn queue must not take a permit only
                // to fail the deadline check inside `run_flush` and waste the slot.
                // Check the pinned flush-open deadline here, before the acquire; if
                // it has passed, abandon in the queue with no permit taken. In normal
                // operation the deadline is a full `max_flush_lifetime` ahead of
                // flush-open, so this fires only when this task is scheduled
                // pathologically late.
                if ctx
                    .bound_to_deadline(pinned.deadline_ns, std::future::ready(()))
                    .await
                    .is_none()
                {
                    ctx.abandon_in_queue(pinned);
                    return;
                }
                // Wait for a flush permit here, off the actor. At the bound this task
                // parks; the actor does not. The wait is this shard's
                // `flush_permit_wait_ns` (issue #865), measured on the injected clock
                // and no longer subtracted from any on-actor figure because it is no
                // longer on-actor time. It is the figure that says whether
                // `max_inflight_flushes` is the binding window on a bulk load (issue
                // #800): it stays at zero unless a shard is actually asked for a
                // second concurrent flush.
                let mut first_grant_deadline_ns = None;
                let (_permit, grant) = loop {
                    let permit_wait_start_ns = clock.now_ns();
                    #[cfg(test)]
                    ctx.on_phase(FlushPhase::PermitWait);
                    // The tenant's share permit is taken first (ADR-2708 D3).
                    let permit = match slot.acquire(&semaphore).await {
                        Ok(permit) => permit,
                        Err(_) => {
                            panic!(
                                "ravel-ingest: log flush semaphore closed unexpectedly on shard {shard}"
                            )
                        }
                    };
                    let permit_wait_ns =
                        clock.now_ns().saturating_sub(permit_wait_start_ns).max(0) as u64;
                    metrics.record_shard_flush_permit_wait_ns(shard, permit_wait_ns);
                    metrics.record_flush_phase(FlushPhase::PermitWait, permit_wait_ns);
                    // Issue #1739 part 1: re-derive the abandonment deadline from the
                    // moment the permit is granted, not from flush-open. A flush that
                    // queued behind a stalled prefix must get its full
                    // `max_flush_lifetime` for its own store calls; pinning at flush-open
                    // spent that budget in the queue and dropped already-acked buffered
                    // rows with no PUT. The re-derived value only ever moves the deadline
                    // later (grant is at or after open), so it never shortens a flush's
                    // store budget. A flush requeued for a stale view keeps the
                    // deadline of its first grant.
                    //
                    // ADR-2708 D3 clamps it to the pinned hour's end plus
                    // `max_flush_lifetime` and abandons a flush granted past that bound
                    // without a PUT. The hour is not re-pinned.
                    pinned.deadline_ns = match first_grant_deadline_ns {
                        Some(deadline_ns) => deadline_ns,
                        None => match grant_deadline_ns(
                            clock.now_ns(),
                            pinned.ingest_hour_bucket,
                            ctx.config.max_flush_lifetime,
                        ) {
                            Some(deadline_ns) => deadline_ns,
                            None => {
                                ctx.abandon_hour_bound(pinned);
                                return;
                            }
                        },
                    };
                    first_grant_deadline_ns = Some(pinned.deadline_ns);
                    // ADR-4233 decision 2: the version is chosen here, at grant,
                    // as in the metrics shard, and a stale view requeues the
                    // flush until its deadline the same way.
                    match scope.compat_grant(pinned.tenant_hash, FormatFamily::Rlog) {
                        Ok(grant) => break (permit, grant),
                        Err(refused) if refused.is_view_stale() => {
                            drop(permit);
                            if !stale_view_wait(clock.as_ref(), pinned.deadline_ns).await {
                                ctx.abandon_compat(pinned, refused);
                                return;
                            }
                        }
                        Err(refused) => {
                            ctx.abandon_compat(pinned, refused);
                            return;
                        }
                    }
                };
                if u32::from(grant.version()) != open_version {
                    match scope.floor_check(
                        pinned.tenant_hash,
                        FormatFamily::Rlog,
                        u32::from(grant.version()),
                    ) {
                        FloorCheck::Write | FloorCheck::NoView => {}
                        FloorCheck::WriteBelow(below) => {
                            warn_flush_written_below(
                                Signal::Logs,
                                shard,
                                pinned.tenant_hash,
                                &below,
                            );
                        }
                        FloorCheck::Refuse(refused) => {
                            ctx.abandon_below_floor(pinned, refused);
                            return;
                        }
                    }
                }
                let started_ns = clock.now_ns();
                ctx.run_flush(pinned, grant).await;
                let off_actor_ns = clock.now_ns().saturating_sub(started_ns).max(0) as u64;
                metrics.record_shard_off_actor_ns(shard, off_actor_ns);
            };
            flush.await;
            metrics.record_flush_phase(FlushPhase::Total, elapsed_ns(spawn_ns, clock.now_ns()));
        };
        #[cfg(feature = "stage-timing")]
        let flush_task = PollCpu::new(flush_timings, LogCpuStage::FlushTask, flush_task);
        let task = self.flushes.spawn(flush_task);
        self.unwritten.spawned(task.id(), open);
        self.record_queued_flushes();
    }
}

/// The ADR-3492 benchmark's record shape, shared with ravel-logseg's bench
/// and differential test so the flush test encodes the same records.
#[cfg(test)]
#[path = "../.."]
mod bench_corpus {
    #[path = "ravel-logseg/benches/common/ingest_shape.rs"]
    #[allow(dead_code)]
    pub mod ingest_shape;
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use std::pin::Pin;
    use std::sync::atomic::{AtomicI64, Ordering};

    use ravel_commit::rng::RngSource;
    use ravel_commit::{keys, record};
    use ravel_logseg::{BytesCells, PageChoice, Predicate, RlogReader, stream_attrs_bytes};
    use ravel_object_store::fault::{
        FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault, Sequence,
    };
    use ravel_object_store::memory::MemoryStore;
    use ravel_object_store::{GetRange, list_all};
    use ravel_types::TenantHash;
    use ravel_types::logstream::log_stream_id;
    use tokio::sync::watch;
    use tokio::task::JoinHandle;

    use super::*;
    use crate::acked_rows::AckedRowsSnapshot;
    use crate::budget::{IngestByteBudget, IngestByteBudgetLimit};
    use crate::compat::IngestCompatPolicy;
    use crate::compat_signal_tests::{CompatTestClock, above_baseline};
    use crate::format_floor::{FormatFloorMetrics, FormatFloorPolicy};
    use crate::generation::{ScriptedRead, WarnCapture};
    use crate::log_metrics::FlushTriggerMix;
    use crate::log_router::{LogIngestRouter, LogSubmitted};
    use crate::pending_ack::PendingAckBudget;
    use crate::router::WriteMode;

    const BASE_NS: i64 = 1_700_000_000_000_000_000;

    /// Deterministic injected clock, the shard actor's flush tick sleeps on it
    /// (mirrors `tests/common`'s `TestClock`, restated here because unit tests
    /// cannot import the integration-test harness).
    struct TestClock {
        now_ns: AtomicI64,
        wake_tx: watch::Sender<()>,
    }

    impl TestClock {
        fn new(start_ns: i64) -> Arc<Self> {
            let (wake_tx, _rx) = watch::channel(());
            Arc::new(TestClock {
                now_ns: AtomicI64::new(start_ns),
                wake_tx,
            })
        }

        fn advance_ns(&self, delta_ns: i64) {
            self.now_ns.fetch_add(delta_ns, Ordering::SeqCst);
            let _ = self.wake_tx.send(());
        }
    }

    impl Clock for TestClock {
        fn now_ns(&self) -> i64 {
            self.now_ns.load(Ordering::SeqCst)
        }

        fn sleep(&self, dur: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            let deadline = self
                .now_ns()
                .saturating_add(i64::try_from(dur.as_nanos()).unwrap_or(i64::MAX));
            let mut rx = self.wake_tx.subscribe();
            Box::pin(async move {
                loop {
                    if self.now_ns() >= deadline {
                        return;
                    }
                    if rx.changed().await.is_err() {
                        return;
                    }
                }
            })
        }
    }

    /// Flushes on the first write (`target_bytes: 1`) and never on age, so a
    /// strict write drives one complete flush inline.
    fn flush_on_first() -> IngestConfig {
        IngestConfig {
            shard_count: 1,
            target_bytes: 1,
            max_flush_delay: Duration::from_secs(3600),
            flush_tick: Duration::from_millis(10),
            put_retry_base_delay: Duration::from_millis(1),
            put_retry_max_delay: Duration::from_millis(5),
            ..IngestConfig::default()
        }
    }

    /// Never flushes on size (`target_bytes` huge); only age or manual can.
    fn no_size_flush(max_flush_delay: Duration) -> IngestConfig {
        IngestConfig {
            shard_count: 1,
            target_bytes: 8 * 1024 * 1024,
            max_flush_delay,
            // Age a buffer with no strict waiter on the same clock, so a
            // buffered (no-ack) fixture ages deterministically rather than
            // waiting out the much longer idle threshold.
            max_flush_delay_idle: max_flush_delay,
            flush_tick: Duration::from_millis(10),
            put_retry_base_delay: Duration::from_millis(1),
            put_retry_max_delay: Duration::from_millis(5),
            ..IngestConfig::default()
        }
    }

    struct Harness {
        tx: mpsc::Sender<LogShardMsg>,
        task: JoinHandle<()>,
        store: Arc<dyn ObjectStoreBackend>,
        metrics: Arc<LogIngestMetrics>,
        clock: Arc<TestClock>,
    }

    impl Harness {
        fn spawn(config: IngestConfig) -> Self {
            Self::spawn_with_store(config, Arc::new(MemoryStore::new()))
        }

        fn spawn_with_store(config: IngestConfig, store: Arc<dyn ObjectStoreBackend>) -> Self {
            Self::spawn_on_clock(config, store, TestClock::new(BASE_NS), None)
        }

        /// [`Self::spawn_with_store`] on a caller's clock, with `phase_hook`
        /// run inside the flush phases that make no store call.
        fn spawn_on_clock(
            config: IngestConfig,
            store: Arc<dyn ObjectStoreBackend>,
            clock: Arc<TestClock>,
            phase_hook: Option<PhaseHook>,
        ) -> Self {
            Self::spawn_configured(
                config,
                store,
                clock,
                Uuid::new_v4(),
                Arc::new(ravel_commit::rng::SystemRng),
                |ctx| {
                    if let Some(hook) = phase_hook {
                        let _ = ctx.phase_hook.set(hook);
                    }
                },
            )
        }

        /// A harness whose writer id and random draws are fixed, so two runs
        /// of the same writes publish the same bytes, with `configure` run on
        /// the flush context before the actor starts.
        fn spawn_seeded(
            config: IngestConfig,
            store: Arc<dyn ObjectStoreBackend>,
            configure: impl FnOnce(&LogFlushCtx),
        ) -> Self {
            Self::spawn_configured(
                config,
                store,
                TestClock::new(BASE_NS),
                Uuid::from_u128(0x5eed),
                Arc::new(ravel_commit::rng::SeededRng::new(7)),
                configure,
            )
        }

        fn spawn_configured(
            config: IngestConfig,
            store: Arc<dyn ObjectStoreBackend>,
            clock: Arc<TestClock>,
            writer_id: Uuid,
            rng: Arc<dyn RngSource>,
            configure: impl FnOnce(&LogFlushCtx),
        ) -> Self {
            let metrics = Arc::new(LogIngestMetrics::default());
            let (tx, rx) = mpsc::channel(64);
            let actor = LogShardActor::new(
                0,
                writer_id,
                7,
                Arc::clone(&store),
                clock.clone(),
                rng,
                config,
                Arc::clone(&metrics),
                rx,
                Arc::new(IndexedFieldsOverlay::new(Arc::new(
                    crate::log_router::NoIndexedFields,
                ))),
                BufferBudgetCeiling::unlimited(),
                DeferralCapFlag::new(config.flush_deferral_cap_ns()),
                Arc::new(crate::generation::AlwaysInScope),
                WriteGateSlot::default(),
                #[cfg(feature = "stage-timing")]
                Arc::new(LogStageTimings::new()),
            );
            configure(&actor.ctx);
            let task = tokio::spawn(actor.run());
            Harness {
                tx,
                task,
                store,
                metrics,
                clock,
            }
        }

        async fn shutdown(self) {
            let (done_tx, done_rx) = oneshot::channel();
            let _ = self.tx.send(LogShardMsg::Shutdown { done: done_tx }).await;
            let _ = done_rx.await;
            let _ = self.task.await;
        }

        /// This single-shard harness's trigger mix for shard 0, or an all-zero
        /// mix if it never flushed.
        fn shard0_mix(&self) -> crate::log_metrics::FlushTriggerMix {
            self.metrics
                .flush_trigger_mix_by_shard()
                .into_iter()
                .find(|(shard, _)| *shard == 0)
                .map(|(_, mix)| mix)
                .unwrap_or_default()
        }

        /// Buffered (no-ack) write of one record for `tenant`. The record only
        /// reaches the store via an age or shutdown flush, never a size one on
        /// the `no_size_flush` config.
        async fn buffer_one(&self, tenant: &TenantId, body: &str) {
            self.tx
                .send(LogShardMsg::Write {
                    arrival: false,
                    tenant: tenant.clone(),
                    records: vec![norm_record(
                        &[("service.name", "api")],
                        "scope",
                        1_000,
                        body,
                    )]
                    .into(),
                    ack: None,
                    charge: None,
                })
                .await
                .expect("send buffered write");
        }
    }

    /// A consistently-built record: `stream_id` and `stream_attrs` derived from
    /// the same resource+scope inputs, so `finish()`'s collision check passes.
    fn norm_record(
        resource: &[(&str, &str)],
        scope_name: &str,
        ts_ns: i64,
        body: &str,
    ) -> NormalizedLogRecord {
        let res: Vec<(String, AttrValue)> = resource
            .iter()
            .map(|(k, v)| ((*k).to_string(), AttrValue::Str((*v).to_string())))
            .collect();
        let scope_attrs: Vec<(String, AttrValue)> = Vec::new();
        let stream_id = log_stream_id(&res, scope_name, "", &scope_attrs);
        let stream_attrs = stream_attrs_bytes(&res, scope_name, "", &scope_attrs);
        NormalizedLogRecord {
            stream_id,
            stream_attrs: stream_attrs.into(),
            ts_ns,
            observed_ts_ns: ts_ns,
            severity_num: 9,
            severity_text: "INFO".to_string(),
            body: body.to_string(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: Vec::new(),
        }
    }

    /// Follows the commit token to its RLOG object and returns the decoded
    /// commit record plus every record an unfiltered scan yields.
    async fn read_back(
        store: &dyn ObjectStoreBackend,
        tenant_hash: &TenantHash,
        token: &CommitToken,
    ) -> (CommitRecord, Vec<LogRecord>) {
        let commit_key =
            keys::commit_key_for_token(tenant_hash, Signal::Logs, token).expect("commit key");
        let commit_bytes = store
            .get(&commit_key, GetRange::Full)
            .await
            .expect("get commit record")
            .data;
        let rec = record::decode(&commit_bytes).expect("decode commit record");
        let data_bytes = store
            .get(&rec.object_key, GetRange::Full)
            .await
            .expect("get data object")
            .data;
        let reader = RlogReader::new(&data_bytes, &RlogConfig::default()).expect("open rlog");
        let (records, _stats) = reader
            .scan(&Predicate::And(Vec::new()))
            .expect("unfiltered scan");
        (rec, records)
    }

    #[tokio::test]
    async fn size_flush_round_trips_to_a_readable_rlog_object() {
        let h = Harness::spawn(flush_on_first());
        let tenant = TenantId::new("acme");
        let records = vec![
            norm_record(&[("service.name", "api")], "scope", 1_000, "first"),
            norm_record(&[("service.name", "api")], "scope", 2_000, "second"),
        ];

        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            records: records.into(),
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send write");
        // The strict ack only fires after the commit publishes.
        let token = ack_rx
            .await
            .expect("ack sender not dropped")
            .expect("strict write commits");

        let (rec, scanned) = read_back(h.store.as_ref(), &tenant.hash(), &token).await;
        assert_eq!(
            rec.segment_format_version,
            u32::from(crate::LOG_SEGMENT_FORMAT_VERSION)
        );
        assert_eq!(rec.sample_count, 2, "both records are one RLOG object");
        assert_eq!(rec.series_count, 1, "both share one stream");
        assert_eq!(scanned.len(), 2, "every pushed record reads back");

        let snap = h.metrics.snapshot();
        assert_eq!(snap.flushes_by_size, 1);
        assert_eq!(snap.acks_ok, 1);
        assert_eq!(snap.stream_id_collisions, 0);
        h.shutdown().await;
    }

    /// The `(first_block, block_count)` of every PAGE_DIR row group in the
    /// RLOG object one flush of `blocks` full blocks writes under
    /// `group_target_blocks`.
    async fn flushed_row_groups(blocks: usize, group_target_blocks: usize) -> Vec<(u32, u32)> {
        let h = Harness::spawn(IngestConfig {
            rlog_group_target_blocks: crate::RlogGroupTargetBlocks::new(group_target_blocks)
                .expect("nonzero group size"),
            ..flush_on_first()
        });
        let tenant = TenantId::new("acme");
        let block_records = RlogConfig::default().block_target_records;
        let records: Vec<NormalizedLogRecord> = (0..blocks * block_records)
            .map(|i| norm_record(&[("service.name", "api")], "scope", 1_000 + i as i64, ""))
            .collect();

        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            records: records.into(),
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send write");
        let token = ack_rx
            .await
            .expect("ack sender not dropped")
            .expect("strict write commits");

        let commit_key =
            keys::commit_key_for_token(&tenant.hash(), Signal::Logs, &token).expect("commit key");
        let commit_bytes = h
            .store
            .get(&commit_key, GetRange::Full)
            .await
            .expect("get commit record")
            .data;
        let rec = record::decode(&commit_bytes).expect("decode commit record");
        assert_eq!(
            rec.sample_count,
            (blocks * block_records) as u64,
            "the whole write is one RLOG object"
        );
        let data_bytes = h
            .store
            .get(&rec.object_key, GetRange::Full)
            .await
            .expect("get data object")
            .data;
        let footer = ravel_logseg::footer::open(&data_bytes).expect("footer");
        let page_dir = footer
            .section(ravel_logseg::footer::kind::PAGE_DIR)
            .expect("PAGE_DIR present");
        let page_dir = ravel_logseg::read_section(&data_bytes, page_dir, &RlogConfig::default())
            .expect("PAGE_DIR decompresses");
        let groups = ravel_logseg::page_dir::PageDir::decode(&page_dir)
            .expect("PAGE_DIR decodes")
            .groups
            .iter()
            .map(|g| (g.first_block, g.block_count))
            .collect();
        h.shutdown().await;
        groups
    }

    /// ADR-3492 decision 1: the ingest flush estimates page encodings and
    /// carries the configured writer knobs; nothing else departs from the
    /// writer default.
    #[test]
    fn the_flush_writer_estimates_page_encodings() {
        let config = flush_on_first();
        let cfg = flush_rlog_config(&config);
        assert_eq!(cfg.page_choice, PageChoice::Estimated);
        assert_eq!(RlogConfig::default().page_choice, PageChoice::Exhaustive);
        assert_eq!(cfg.zstd_level, config.rlog_zstd_level.get());
        assert_eq!(
            cfg.group_target_blocks,
            config.rlog_group_target_blocks.get()
        );
        assert_eq!(cfg.chunk_order, config.rlog_chunk_order.get());
        let default = RlogConfig::default();
        assert_eq!(cfg.block_target_records, default.block_target_records);
        assert_eq!(cfg.block_max_bytes, default.block_max_bytes);
        assert_eq!(cfg.max_dynamic_columns, default.max_dynamic_columns);
    }

    /// ADR-3492 decision 1: a config that asks for the exhaustive page choice,
    /// as the bulk loader's does, builds a flush writer that seals every
    /// candidate.
    #[test]
    fn the_flush_writer_follows_the_configured_page_choice() {
        let config = IngestConfig {
            rlog_page_choice: PageChoice::Exhaustive,
            ..flush_on_first()
        };
        assert_eq!(
            flush_rlog_config(&config).page_choice,
            PageChoice::Exhaustive
        );
    }

    /// ADR-3492 decision 5: the shard buffers a write at the estimate the
    /// router carried with it, not at one it recomputes from the records.
    #[test]
    fn the_shard_buffers_the_carried_record_estimate() {
        let records = interleaved_tie_records();
        let computed: usize = records.iter().map(est_record_bytes).sum();
        let mut carried = ShardRecords::default();
        for record in records.clone() {
            carried.push(record, 1_000);
        }
        let mut buf = LogTenantBuf::default();
        let added = buf
            .merge_rows(carried, 7)
            .expect("rows into an empty buffer");
        assert_eq!(added, 1_000 * records.len());
        assert_eq!(buf.est_bytes, 1_000 * records.len());
        assert_ne!(buf.est_bytes, computed);
        assert_eq!(ShardRecords::from(records).est_bytes, computed);
    }

    /// Records of two streams interleaved in arrival order, each stream holding
    /// timestamp ties with distinct bodies, so any reordering before the
    /// writer's stable sort moves a body.
    fn interleaved_tie_records() -> Vec<NormalizedLogRecord> {
        (0..48)
            .map(|i: i64| {
                let service = if i % 3 == 0 { "api" } else { "worker" };
                let mut rec = norm_record(
                    &[("service.name", service)],
                    "scope",
                    1_000 + i / 4,
                    &format!("body {i:03}"),
                );
                rec.attrs = vec![
                    (
                        "region".to_string(),
                        AttrValue::Str(["eu", "us"][(i % 2) as usize].to_string()),
                    ),
                    ("n".to_string(), AttrValue::I64(i * 7 % 5)),
                ];
                rec
            })
            .collect()
    }

    fn flush_identity() -> ObjectIdentity {
        ObjectIdentity {
            tenant_hash: TenantId::new("acme").hash().0,
            shard: 3,
            writer_id: [7; 16],
            writer_epoch: 2,
            writer_seq: 11,
        }
    }

    fn region_sort_descriptor() -> ravel_logseg::footer::SortDescriptor {
        use ravel_logseg::footer::{SortBucketWidth, SortDescriptor, SortKeyColumn, SortKeyType};
        SortDescriptor {
            bucket_width: SortBucketWidth::SixHours,
            key_columns: vec![SortKeyColumn {
                name: "region".to_string(),
                ty: SortKeyType::Str,
            }],
        }
    }

    /// The object the row writer produces from `records`, pushed one by one.
    fn row_written(
        cfg: RlogConfig,
        sort: Option<ravel_logseg::footer::SortDescriptor>,
        records: Vec<NormalizedLogRecord>,
    ) -> Vec<u8> {
        let mut writer = RlogWriter::new(cfg, flush_identity()).with_sort_descriptor(sort, 4);
        for rec in records {
            writer.push(to_logseg_record(rec)).expect("row push");
        }
        writer.finish().expect("row finish")
    }

    /// The object the ingest flush produces from a row buffer's `records`.
    fn flush_written(
        cfg: RlogConfig,
        sort: Option<ravel_logseg::footer::SortDescriptor>,
        records: Vec<NormalizedLogRecord>,
    ) -> Vec<u8> {
        let order = FlushRowOrder::for_descriptor(sort.as_ref());
        let mut writer = RlogWriter::new(cfg, flush_identity()).with_sort_descriptor(sort, 4);
        let Ok(batch) = flush_rows_batch(records, order) else {
            panic!("the flush batch builds");
        };
        writer.push_columnar(batch).expect("columnar push");
        writer.finish().expect("columnar finish")
    }

    /// ADR-3492 decision 2: the flush's columnar write of a row buffer is the
    /// row writer's object, byte for byte, under either page choice, with and
    /// without a clustering key.
    #[test]
    fn the_columnar_flush_writes_the_row_writers_bytes() {
        let records = interleaved_tie_records();
        for page_choice in [PageChoice::Exhaustive, PageChoice::Estimated] {
            for sort in [None, Some(region_sort_descriptor())] {
                let cfg = RlogConfig {
                    page_choice,
                    ..flush_rlog_config(&IngestConfig::default())
                };
                let row = row_written(cfg, sort.clone(), records.clone());
                let flushed = flush_written(cfg, sort.clone(), records.clone());
                assert!(
                    row == flushed,
                    "{page_choice:?}, sort {}: the flush's object differs from the row \
                     writer's ({} and {} bytes)",
                    sort.is_some(),
                    flushed.len(),
                    row.len(),
                );
            }
        }
    }

    /// ADR-3492 decision 2 (#3557): the flush builds its batch from the
    /// buffered records in place, and for the benchmark's ingest shape (7,500
    /// records over 50 streams, each stream's records sharing one blob as the
    /// buffer holds them) its object is the row writer's, byte for byte, under
    /// either page choice.
    #[test]
    fn the_columnar_flush_writes_the_row_writers_bytes_for_the_ingest_shape() {
        let mut blobs: HashMap<LogStreamId, Arc<[u8]>> = HashMap::new();
        let records: Vec<NormalizedLogRecord> = bench_corpus::ingest_shape::ingest_records(7_500)
            .into_iter()
            .map(|rec| {
                let mut norm = from_logseg_record(rec);
                norm.stream_attrs = Arc::clone(
                    blobs
                        .entry(norm.stream_id)
                        .or_insert_with(|| Arc::clone(&norm.stream_attrs)),
                );
                norm
            })
            .collect();
        assert_eq!(blobs.len(), bench_corpus::ingest_shape::STREAMS);
        for page_choice in [PageChoice::Exhaustive, PageChoice::Estimated] {
            let cfg = RlogConfig {
                page_choice,
                ..flush_rlog_config(&IngestConfig::default())
            };
            let row = row_written(cfg, None, records.clone());
            let flushed = flush_written(cfg, None, records.clone());
            assert!(
                row == flushed,
                "{page_choice:?}: the flush's object differs from the row writer's \
                 ({} and {} bytes)",
                flushed.len(),
                row.len(),
            );
        }
    }

    /// Issue #4957 probe: merge plus flush-side batch build and declared
    /// statistics for 2,000 ingest-shape records (about 38 attributes each) in
    /// 20 writes, before the change (a per-record fold at every merge) and
    /// after it (one fold over the flush's batch, only for a declared
    /// column), with no declared column and with one. Interleaved, 5 reps,
    /// load average beside each run. The writer's encode is common to both and
    /// left out. Run with `--ignored --nocapture` on an optimised build.
    #[test]
    #[ignore = "timing probe for issue #4957"]
    fn declared_fold_merge_and_flush_probe() {
        use std::time::{Duration, Instant};

        const RECORDS: usize = 2_000;
        const WRITES: usize = 20;
        const REPS: usize = 5;

        let mut blobs: HashMap<LogStreamId, Arc<[u8]>> = HashMap::new();
        let records: Vec<NormalizedLogRecord> = bench_corpus::ingest_shape::ingest_records(RECORDS)
            .into_iter()
            .map(|rec| {
                let mut norm = from_logseg_record(rec);
                norm.stream_attrs = Arc::clone(
                    blobs
                        .entry(norm.stream_id)
                        .or_insert_with(|| Arc::clone(&norm.stream_attrs)),
                );
                norm
            })
            .collect();
        let attr_cells: u64 = records.iter().map(|r| r.attrs.len() as u64).sum();
        let writes: Vec<Vec<NormalizedLogRecord>> = records
            .chunks(RECORDS / WRITES)
            .map(<[NormalizedLogRecord]>::to_vec)
            .collect();
        assert_eq!(writes.len(), WRITES);

        let undeclared: Vec<(String, u32)> = Vec::new();
        let one_declared = vec![(
            "duration_us".to_string(),
            ravel_types::declared_stats::TYPED_ATTR_COLUMN_TYPE_I64,
        )];

        let take_rows = |buf: &mut LogTenantBuf| match std::mem::take(&mut buf.content) {
            BufContent::Rows(rows) => rows,
            _ => panic!("the buffer holds rows"),
        };
        let before = |declared: &[(String, u32)], writes: Vec<Vec<NormalizedLogRecord>>| {
            let start = Instant::now();
            let mut buf = LogTenantBuf::default();
            let mut fold = DeclaredStatAccum::default();
            for write in writes {
                fold.observe_records(&write);
                buf.merge_rows_unstamped(write.into()).expect("merge");
            }
            let rows = take_rows(&mut buf);
            let n = rows.len() as u64;
            let Ok(batch) = flush_rows_batch(rows, FlushRowOrder::Arrival) else {
                panic!("the records build a batch");
            };
            let stamps = fold.build_stamps(declared, n, true);
            let elapsed = start.elapsed();
            drop(batch);
            (elapsed, fold.cells_visited(), stamps)
        };
        let after = |declared: &[(String, u32)], writes: Vec<Vec<NormalizedLogRecord>>| {
            let start = Instant::now();
            let mut buf = LogTenantBuf::default();
            for write in writes {
                buf.merge_rows_unstamped(write.into()).expect("merge");
            }
            let rows = take_rows(&mut buf);
            let n = rows.len() as u64;
            let mut fold = DeclaredStatAccum::for_declared(declared);
            let Ok(batch) = flush_rows_batch(rows, FlushRowOrder::Arrival) else {
                panic!("the records build a batch");
            };
            if let Some(fold) = fold.as_mut() {
                fold.observe_batch(&batch);
            }
            let stamps = fold
                .as_ref()
                .map(|fold| fold.build_stamps(declared, n, true))
                .unwrap_or_default();
            let elapsed = start.elapsed();
            drop(batch);
            (
                elapsed,
                fold.as_ref().map_or(0, DeclaredStatAccum::cells_visited),
                stamps,
            )
        };
        let loadavg = || {
            std::fs::read_to_string("/proc/loadavg")
                .map(|s| s.split_whitespace().take(3).collect::<Vec<_>>().join(" "))
                .unwrap_or_else(|_| "unavailable".to_string())
        };

        let us_per_line = |d: Duration| d.as_secs_f64() * 1e6 / RECORDS as f64;
        let mut runs: HashMap<&str, Vec<f64>> = HashMap::new();
        println!("records {RECORDS}, writes {WRITES}, attribute cells {attr_cells}");
        for rep in 0..REPS {
            for (label, declared, new) in [
                ("before/none", &undeclared, false),
                ("after/none", &undeclared, true),
                ("before/one", &one_declared, false),
                ("after/one", &one_declared, true),
            ] {
                let input = writes.clone();
                let load = loadavg();
                let (elapsed, cells, stamps) = if new {
                    after(declared, input)
                } else {
                    before(declared, input)
                };
                let (_, _, oracle) = before(declared, writes.clone());
                assert_eq!(stamps, oracle, "{label}: same stamps");
                let expected_cells = match (new, declared.is_empty()) {
                    (false, _) => attr_cells,
                    (true, true) => 0,
                    (true, false) => RECORDS as u64,
                };
                assert_eq!(cells, expected_cells, "{label}: cells visited");
                let us = us_per_line(elapsed);
                println!(
                    "rep {rep} {label:<12} {us:>8.3} us/line  cells {cells:>6}  loadavg {load}"
                );
                runs.entry(label).or_default().push(us);
            }
        }
        let median = |label: &str| {
            let mut v = runs.get(label).cloned().unwrap_or_default();
            v.sort_by(f64::total_cmp);
            v.get(v.len() / 2).copied().unwrap_or(f64::NAN)
        };
        for set in ["none", "one"] {
            let old = median(&format!("before/{set}"));
            let new = median(&format!("after/{set}"));
            println!(
                "median {set}: before {old:.3} after {new:.3} us/line, saved {:.3} us/line",
                old - new
            );
        }
        assert!(
            median("after/none") < median("before/none"),
            "no declared column: the flush-time fold must cost less than the merge fold"
        );
    }

    /// #3557: normalize gives each `ScopeLogs` its own `stream_attrs` blob, so
    /// two `ScopeLogs` with the same resource and scope buffer one stream id
    /// under two equal, separately allocated blobs. The flush's object for
    /// that shape is the row writer's, byte for byte.
    #[test]
    fn the_columnar_flush_writes_the_row_writers_bytes_for_two_scope_logs_sharing_a_stream() {
        let res = [("service.name", "api")];
        let with = |mut r: NormalizedLogRecord, attrs: Vec<(&str, AttrValue)>, traced: bool| {
            r.attrs = attrs.into_iter().map(|(k, v)| (k.to_owned(), v)).collect();
            if traced {
                r.trace_id = Some([r.ts_ns as u8; 16]);
                r.span_id = Some([r.ts_ns as u8; 8]);
            }
            r
        };
        let route = |v: &str| AttrValue::Str(v.to_owned());
        // One blob per ScopeLogs, as normalize allocates them.
        let first_scope = norm_record(&res, "lib", 1, "a");
        let second_scope = norm_record(&res, "lib", 3, "c");
        let other_stream = norm_record(&[("service.name", "db")], "lib", 5, "e");
        let mut second_scope_next = second_scope.clone();
        second_scope_next.ts_ns = 4;
        second_scope_next.observed_ts_ns = 4;
        let mut first_scope_next = first_scope.clone();
        first_scope_next.ts_ns = 2;
        first_scope_next.observed_ts_ns = 2;
        let records = vec![
            with(
                first_scope,
                vec![("route", route("/a")), ("code", AttrValue::I64(200))],
                true,
            ),
            with(
                first_scope_next,
                vec![("code", AttrValue::I64(404)), ("route", route("/b"))],
                false,
            ),
            with(
                second_scope,
                vec![
                    ("code", route("x")),
                    ("code", AttrValue::I64(500)),
                    ("code", AttrValue::I64(501)),
                ],
                false,
            ),
            with(second_scope_next, Vec::new(), true),
            with(other_stream, vec![("zone", route("eu"))], false),
        ];
        assert_eq!(records[0].stream_id, records[2].stream_id);
        assert!(!Arc::ptr_eq(
            &records[0].stream_attrs,
            &records[2].stream_attrs
        ));
        assert_ne!(records[0].stream_id, records[4].stream_id);
        for page_choice in [PageChoice::Exhaustive, PageChoice::Estimated] {
            let cfg = RlogConfig {
                page_choice,
                ..flush_rlog_config(&IngestConfig::default())
            };
            let row = row_written(cfg, None, records.clone());
            let flushed = flush_written(cfg, None, records.clone());
            assert!(
                row == flushed,
                "{page_choice:?}: the flush's object differs from the row writer's \
                 ({} and {} bytes)",
                flushed.len(),
                row.len(),
            );
        }
    }

    /// The flush batch refuses a stream id carrying two blobs with the row
    /// writer's error and message, reported from `finish` as the row writer
    /// reports it, so the flush still answers with a stream-id collision.
    /// Under either row order: the check reads the records in arrival order,
    /// also when the diverging record is the first of its stream in writer
    /// order (timestamp 0), where a check over the sorted rows would name
    /// its blob first and swap the two byte counts in the message.
    #[test]
    fn the_flush_batch_refuses_diverging_stream_attrs_as_the_row_writer_does() {
        for diverging_ts in [None, Some(0)] {
            let mut records = interleaved_tie_records();
            records[5].stream_attrs = b"different".as_slice().into();
            if let Some(ts) = diverging_ts {
                records[5].ts_ns = ts;
            }
            let mut writer = RlogWriter::new(RlogConfig::default(), flush_identity());
            for rec in records.clone() {
                writer.push(to_logseg_record(rec)).expect("row push");
            }
            let Err(LogSegError::InconsistentStreamAttrs(row_msg)) = writer.finish() else {
                panic!("the row writer refuses the object");
            };
            for order in [FlushRowOrder::Arrival, FlushRowOrder::Writer] {
                let Err(RlogEncodeError::Finish(LogSegError::InconsistentStreamAttrs(flush_msg))) =
                    flush_rows_batch(records.clone(), order)
                else {
                    panic!("the flush batch refuses the records from finish");
                };
                assert_eq!(
                    flush_msg, row_msg,
                    "{order:?}, diverging ts {diverging_ts:?}"
                );
            }
        }
    }

    /// ADR-3217 decision 5: `rlog_group_target_blocks` reaches the flush's
    /// writer. A 100-block flush at 512 is one row group of all 100 blocks; the
    /// same flush at the default is 32/32/32/4.
    ///
    /// Non-vacuity: dropping `group_target_blocks` from the `RlogConfig` the
    /// flush builds leaves the 512 flush at 4 groups.
    #[tokio::test]
    async fn rlog_group_target_blocks_sets_the_flushed_objects_row_groups() {
        assert_eq!(
            flushed_row_groups(100, 512).await,
            vec![(0, 100)],
            "one row group of every block"
        );
        assert_eq!(
            flushed_row_groups(100, crate::RlogGroupTargetBlocks::DEFAULT.get()).await,
            vec![(0, 32), (32, 32), (64, 32), (96, 4)],
            "the default writes 32-block groups"
        );
    }

    /// `(name, column_id)` of every FIELD_DIR entry in the RLOG object one
    /// flush writes under `chunk_order`, for records carrying `Age`,
    /// `SearchPhrase` and `UserID` attributes.
    async fn flushed_column_ids(chunk_order: crate::RlogChunkOrder) -> Vec<(String, u32)> {
        let h = Harness::spawn(IngestConfig {
            rlog_chunk_order: chunk_order,
            ..flush_on_first()
        });
        let tenant = TenantId::new("acme");
        let records: Vec<NormalizedLogRecord> = (0..8)
            .map(|i| {
                let mut rec = norm_record(&[("service.name", "api")], "scope", 1_000 + i, "");
                rec.attrs = vec![
                    ("Age".to_string(), AttrValue::I64(i)),
                    (
                        "SearchPhrase".to_string(),
                        AttrValue::Str(format!("phrase {i}")),
                    ),
                    ("UserID".to_string(), AttrValue::I64(1_000 + i)),
                ];
                rec
            })
            .collect();

        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            records: records.into(),
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send write");
        let token = ack_rx
            .await
            .expect("ack sender not dropped")
            .expect("strict write commits");

        let commit_key =
            keys::commit_key_for_token(&tenant.hash(), Signal::Logs, &token).expect("commit key");
        let commit_bytes = h
            .store
            .get(&commit_key, GetRange::Full)
            .await
            .expect("get commit record")
            .data;
        let rec = record::decode(&commit_bytes).expect("decode commit record");
        let data_bytes = h
            .store
            .get(&rec.object_key, GetRange::Full)
            .await
            .expect("get data object")
            .data;
        let footer = ravel_logseg::footer::open(&data_bytes).expect("footer");
        let field_dir = footer
            .section(ravel_logseg::footer::kind::FIELD_DIR)
            .expect("FIELD_DIR present");
        let field_dir = ravel_logseg::read_section(&data_bytes, field_dir, &RlogConfig::default())
            .expect("FIELD_DIR decompresses");
        let ids = ravel_logseg::field_dir::FieldDir::decode(&field_dir, 1 << 16, footer.version)
            .expect("FIELD_DIR decodes")
            .entries()
            .iter()
            .map(|e| (e.name.clone(), e.column_id))
            .collect();
        h.shutdown().await;
        ids
    }

    /// ADR-3217 decision 8: `rlog_chunk_order` reaches the flush's writer.
    /// Declaring `UserID,SearchPhrase` gives them the first two dynamic ids,
    /// 10 and 11, in that order; the default is the alphabetical assignment.
    ///
    /// Non-vacuity: dropping `chunk_order` from the `RlogConfig` the flush
    /// builds leaves the declared flush alphabetical.
    #[tokio::test]
    async fn rlog_chunk_order_sets_the_flushed_objects_column_ids() {
        let named = |pairs: &[(&str, u32)]| -> Vec<(String, u32)> {
            pairs.iter().map(|(n, id)| (n.to_string(), *id)).collect()
        };
        let order = crate::RlogChunkOrder::new(vec!["UserID".into(), "SearchPhrase".into()])
            .expect("valid order");
        assert_eq!(
            flushed_column_ids(order).await,
            named(&[("Age", 12), ("SearchPhrase", 11), ("UserID", 10)]),
            "declared names first, in the declared order"
        );
        assert_eq!(
            flushed_column_ids(crate::RlogChunkOrder::DEFAULT).await,
            named(&[("Age", 10), ("SearchPhrase", 11), ("UserID", 12)]),
            "the default is alphabetical"
        );
    }

    #[tokio::test]
    async fn age_flush_fires_when_the_injected_clock_advances() {
        let h = Harness::spawn(no_size_flush(Duration::from_millis(50)));
        let tenant = TenantId::new("acme");
        let records = vec![norm_record(&[("service.name", "api")], "scope", 1_000, "x")];

        // Buffer first (so oldest_arrival is the pre-advance time), then push
        // the clock past max_flush_delay from the joined arm.
        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            records: records.into(),
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send write");

        let (ack, ()) = tokio::join!(ack_rx, async {
            while h.metrics.snapshot().buffered_records_total < 1 {
                tokio::task::yield_now().await;
            }
            h.clock.advance_ns(100_000_000);
        });
        let token = ack
            .expect("ack sender not dropped")
            .expect("age flush commits");

        let (_rec, scanned) = read_back(h.store.as_ref(), &tenant.hash(), &token).await;
        assert_eq!(scanned.len(), 1);
        let snap = h.metrics.snapshot();
        assert_eq!(snap.flushes_by_age, 1);
        assert_eq!(snap.flushes_by_size, 0);
        h.shutdown().await;
    }

    #[tokio::test]
    async fn shutdown_drains_buffered_records() {
        let h = Harness::spawn(no_size_flush(Duration::from_secs(3600)));
        let tenant = TenantId::new("acme");
        // Buffered (no ack): the record only reaches the store via the drain.
        h.tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            records: vec![norm_record(&[("service.name", "api")], "scope", 1_000, "x")].into(),
            ack: None,
            charge: None,
        })
        .await
        .expect("send write");
        while h.metrics.snapshot().buffered_records_total < 1 {
            tokio::task::yield_now().await;
        }

        let store = Arc::clone(&h.store);
        let metrics = Arc::clone(&h.metrics);
        h.shutdown().await;

        let objects = list_all(store.as_ref(), "t/").await.expect("list");
        assert!(
            objects.iter().any(|o| o.key.contains("/l0/")),
            "the shutdown drain stored a data object"
        );
        assert!(
            objects.iter().any(|o| o.key.contains("/c/")),
            "the shutdown drain stored a commit record"
        );
        assert_eq!(metrics.snapshot().flushes_manual, 1);
    }

    /// Count the RLOG data objects (`/l0/`) durable in the store: one per flush
    /// that reached a commit, the ground truth the trigger mix must sum to.
    async fn data_object_count(store: &dyn ObjectStoreBackend) -> u64 {
        let objects = list_all(store, "t/").await.expect("list");
        objects.iter().filter(|o| o.key.contains("/l0/")).count() as u64
    }

    /// Test 1a (issue #983): a shard filled to the size target records exactly
    /// one size-triggered flush per write and zero age flushes. `flush_on_first`
    /// sets `target_bytes: 1`, so each Strict write flushes inside its own
    /// `handle_write`; N writes are N size flushes, and nothing is left to age
    /// or drain at close.
    #[tokio::test]
    async fn size_flushes_record_exact_count_and_no_age() {
        const N: u64 = 3;
        let h = Harness::spawn(flush_on_first());
        let tenant = TenantId::new("acme");
        for i in 0..N {
            let (ack_tx, ack_rx) = oneshot::channel();
            h.tx.send(LogShardMsg::Write {
                arrival: false,
                tenant: tenant.clone(),
                records: vec![norm_record(&[("service.name", "api")], "scope", 1_000, "x")].into(),
                ack: Some(ack_tx),
                charge: None,
            })
            .await
            .expect("send write");
            ack_rx
                .await
                .expect("ack sender not dropped")
                .unwrap_or_else(|_| panic!("size flush {i} commits"));
        }

        let mix = h.shard0_mix();
        assert_eq!(
            mix,
            FlushTriggerMix {
                size: N,
                arrival: 0,
                age: 0,
                final_drain: 0,
            },
            "each of the N size-target writes is one size flush, none age or drain"
        );
        // Every flush already committed before shutdown, so the drain adds none.
        h.shutdown().await;
    }

    /// Test 1b (issue #983): buffers that trickle below the size target and are
    /// released only when the injected clock passes `max_flush_delay` record
    /// exactly M age flushes, zero size flushes. M distinct tenants buffer one
    /// record each (no size flush can fire on `no_size_flush`'s huge target),
    /// then a single clock advance ages all M at once. Time is injected, never
    /// slept.
    #[tokio::test]
    async fn age_flushes_record_exact_count() {
        const M: u64 = 3;
        let h = Harness::spawn(no_size_flush(Duration::from_millis(50)));
        let tenants: Vec<TenantId> = (0..M).map(|i| TenantId::new(format!("t{i}"))).collect();
        for t in &tenants {
            h.buffer_one(t, "x").await;
        }
        // All M records buffered before the clock moves, so their arrival is the
        // pre-advance time and one advance ages every one of them.
        while h.metrics.snapshot().buffered_records_total < M {
            tokio::task::yield_now().await;
        }
        h.clock.advance_ns(100_000_000);
        while h.shard0_mix().age < M {
            tokio::task::yield_now().await;
        }

        let mix = h.shard0_mix();
        assert_eq!(
            mix,
            FlushTriggerMix {
                size: 0,
                arrival: 0,
                age: M,
                final_drain: 0,
            },
            "each of the M aged buffers is one age flush, none by size"
        );
        h.shutdown().await;
    }

    /// Test 1c (issue #983): the final drain at close records exactly the
    /// buffered-tenant count as final flushes. `no_size_flush` with an hour-long
    /// delay means neither size nor age can fire; only the shutdown drain
    /// flushes, once per buffered tenant.
    #[tokio::test]
    async fn close_records_exact_final_drain_count() {
        const K: u64 = 3;
        let h = Harness::spawn(no_size_flush(Duration::from_secs(3600)));
        let tenants: Vec<TenantId> = (0..K).map(|i| TenantId::new(format!("t{i}"))).collect();
        for t in &tenants {
            h.buffer_one(t, "x").await;
        }
        while h.metrics.snapshot().buffered_records_total < K {
            tokio::task::yield_now().await;
        }

        let store = Arc::clone(&h.store);
        let metrics = Arc::clone(&h.metrics);
        h.shutdown().await;

        let mix = metrics
            .flush_trigger_mix_by_shard()
            .into_iter()
            .find(|(shard, _)| *shard == 0)
            .map(|(_, mix)| mix)
            .unwrap_or_default();
        assert_eq!(
            mix,
            FlushTriggerMix {
                size: 0,
                arrival: 0,
                age: 0,
                final_drain: K,
            },
            "the shutdown drain flushes each buffered tenant once, as final"
        );
        assert_eq!(data_object_count(store.as_ref()).await, K);
    }

    /// Test 2 (issue #983): the sum invariant on known geometry. Two tenants age
    /// out, a third drains at close; size never fires. The per-cause counts are
    /// exactly (0, 2, 1), and `size + age + final == total == objects written`
    /// holds as exact equality, not a lower bound.
    #[tokio::test]
    async fn trigger_mix_sum_equals_total_and_objects_written() {
        let h = Harness::spawn(no_size_flush(Duration::from_millis(50)));
        let aged = [TenantId::new("aged0"), TenantId::new("aged1")];
        for t in &aged {
            h.buffer_one(t, "x").await;
        }
        while h.metrics.snapshot().buffered_records_total < 2 {
            tokio::task::yield_now().await;
        }
        h.clock.advance_ns(100_000_000);
        while h.shard0_mix().age < 2 {
            tokio::task::yield_now().await;
        }

        // A third tenant buffered after the advance: its arrival is now, the
        // clock does not move again, so it cannot age and drains at close.
        let drained = TenantId::new("drained");
        h.buffer_one(&drained, "x").await;
        while h.metrics.snapshot().buffered_records_total < 3 {
            tokio::task::yield_now().await;
        }

        let store = Arc::clone(&h.store);
        let metrics = Arc::clone(&h.metrics);
        h.shutdown().await;

        let mix = metrics
            .flush_trigger_mix_by_shard()
            .into_iter()
            .find(|(shard, _)| *shard == 0)
            .map(|(_, m)| m)
            .unwrap_or_default();
        assert_eq!(
            mix,
            FlushTriggerMix {
                size: 0,
                arrival: 0,
                age: 2,
                final_drain: 1,
            }
        );
        let objects = data_object_count(store.as_ref()).await;
        assert_eq!(mix.size + mix.age + mix.final_drain, mix.total());
        assert_eq!(mix.total(), 3, "known geometry: two aged, one drained");
        assert_eq!(
            mix.total(),
            objects,
            "every counted flush wrote exactly one object; the sum is the object count"
        );
    }

    #[tokio::test]
    async fn two_tenants_in_one_shard_flush_independently() {
        let h = Harness::spawn(flush_on_first());
        let mut tokens = Vec::new();
        for name in ["acme", "globex"] {
            let tenant = TenantId::new(name);
            let (ack_tx, ack_rx) = oneshot::channel();
            h.tx.send(LogShardMsg::Write {
                arrival: false,
                tenant: tenant.clone(),
                records: vec![norm_record(&[("service.name", name)], "scope", 1_000, "x")].into(),
                ack: Some(ack_tx),
                charge: None,
            })
            .await
            .expect("send write");
            let token = ack_rx.await.expect("ack").expect("commit");
            let (_rec, scanned) = read_back(h.store.as_ref(), &tenant.hash(), &token).await;
            assert_eq!(scanned.len(), 1);
            tokens.push(token);
        }
        assert_ne!(tokens[0], tokens[1], "each tenant flushes its own object");
        h.shutdown().await;
    }

    #[tokio::test]
    async fn shared_stream_id_with_diverging_attrs_flushes_to_stream_id_collision() {
        let h = Harness::spawn(flush_on_first());
        let tenant = TenantId::new("acme");

        // Two records sharing a stream_id but carrying different stream_attrs:
        // the exact state RlogWriter::finish()'s real collision check rejects.
        // Not something normalize_logs would ever produce; hand-built here.
        let good = norm_record(&[("service.name", "api")], "scope", 1_000, "x");
        let mut collider = good.clone();
        collider.stream_attrs = b"deliberately-different-attrs".as_slice().into();
        assert_eq!(
            good.stream_id, collider.stream_id,
            "the fixture must share a stream_id for finish() to compare attrs"
        );

        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            records: vec![good, collider].into(),
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send write");
        let err = ack_rx
            .await
            .expect("ack sender not dropped")
            .expect_err("a stream-id collision fails the flush");
        assert!(
            matches!(err, LogWriteError::StreamIdCollision(_)),
            "the finish() InconsistentStreamAttrs must map to StreamIdCollision, got {err:?}"
        );

        let snap = h.metrics.snapshot();
        assert_eq!(
            snap.stream_id_collisions, 1,
            "the collision increments its own counter exactly once"
        );
        assert_eq!(
            snap.abandoned_input_rejected, 0,
            "a collision is not a generic segment-build failure"
        );
        h.shutdown().await;
    }

    #[tokio::test]
    async fn shared_stream_id_with_identical_attrs_flushes_ok() {
        let h = Harness::spawn(flush_on_first());
        let tenant = TenantId::new("acme");
        let first = norm_record(&[("service.name", "api")], "scope", 1_000, "a");
        let second = norm_record(&[("service.name", "api")], "scope", 2_000, "b");
        assert_eq!(first.stream_id, second.stream_id);
        assert_eq!(first.stream_attrs, second.stream_attrs);

        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            records: vec![first, second].into(),
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send write");
        let token = ack_rx
            .await
            .expect("ack")
            .expect("identical attrs flush successfully");

        let (rec, scanned) = read_back(h.store.as_ref(), &tenant.hash(), &token).await;
        assert_eq!(rec.series_count, 1);
        assert_eq!(scanned.len(), 2);
        assert_eq!(h.metrics.snapshot().stream_id_collisions, 0);
        h.shutdown().await;
    }

    /// Flushes on the first write with zero backoff, so a retry-exhaustion
    /// count is deterministic with no clock advance.
    fn exhaustion_config(max_attempts: u32) -> IngestConfig {
        IngestConfig {
            shard_count: 1,
            target_bytes: 1,
            max_flush_delay: Duration::from_secs(3600),
            flush_tick: Duration::from_millis(10),
            put_retry_max_attempts: max_attempts,
            put_retry_base_delay: Duration::from_millis(0),
            put_retry_max_delay: Duration::from_millis(0),
            ..IngestConfig::default()
        }
    }

    /// A permanently-retryable fault on every RLOG data-object PUT drives
    /// exactly `put_retry_max_attempts + 1` inner PUT calls: one
    /// first attempt plus `max_attempts` retries, counted off the FaultStore.
    #[tokio::test]
    async fn log_data_put_makes_exactly_max_attempts_plus_one_calls() {
        let max_attempts = 3;
        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::Transient("data down".into()))
                .with_key_contains("/l0/"),
        );
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), plan));
        let store: Arc<dyn ObjectStoreBackend> = fault.clone();
        let h = Harness::spawn_with_store(exhaustion_config(max_attempts), Arc::clone(&store));

        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: TenantId::new("acme"),
            records: vec![norm_record(&[("service.name", "api")], "scope", 1_000, "x")].into(),
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send write");
        let err = ack_rx
            .await
            .expect("ack sender not dropped")
            .expect_err("a data PUT that always fails must abandon the flush");
        assert!(matches!(err, LogWriteError::Abandoned(_)));

        assert_eq!(
            fault.fault_count(Op::Put, FaultKind::Transient),
            u64::from(max_attempts) + 1,
            "total data PUT calls must be max_attempts + 1"
        );
        let snap = h.metrics.snapshot();
        assert_eq!(snap.put_retries, u64::from(max_attempts));
        assert_eq!(snap.abandoned_retry_exhausted, 1);
        h.shutdown().await;
    }

    /// Same budget on the commit-record PUT: the data object lands, then every
    /// commit PUT fails, giving `max_attempts + 1` commit PUT calls.
    #[tokio::test]
    async fn log_commit_put_makes_exactly_max_attempts_plus_one_calls() {
        let max_attempts = 3;
        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::Transient("commit down".into()))
                .with_key_contains("/c/"),
        );
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), plan));
        let store: Arc<dyn ObjectStoreBackend> = fault.clone();
        let h = Harness::spawn_with_store(exhaustion_config(max_attempts), Arc::clone(&store));

        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: TenantId::new("acme"),
            records: vec![norm_record(&[("service.name", "api")], "scope", 1_000, "x")].into(),
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send write");
        let err = ack_rx
            .await
            .expect("ack sender not dropped")
            .expect_err("a commit PUT that always fails must abandon the flush");
        assert!(matches!(err, LogWriteError::Abandoned(_)));

        assert_eq!(
            fault.fault_count(Op::Put, FaultKind::Transient),
            u64::from(max_attempts) + 1,
            "total commit PUT calls must be max_attempts + 1"
        );
        let snap = h.metrics.snapshot();
        assert_eq!(snap.put_retries, u64::from(max_attempts));
        assert_eq!(snap.abandoned_retry_exhausted, 1);

        let objects = list_all(store.as_ref(), "t/").await.expect("list");
        assert!(
            objects.iter().any(|o| o.key.contains("/l0/")),
            "the data object landed (orphan) before the commit PUT failed"
        );
        assert!(
            !objects.iter().any(|o| o.key.contains("/c/")),
            "no commit record ever lands"
        );
        h.shutdown().await;
    }

    /// The NoCommitWithoutData evidence read runs after the commit PUT's
    /// deadline race: a HEAD held past the flush deadline delays the ack of a
    /// landed log commit but does not abandon it.
    #[tokio::test]
    async fn a_slow_evidence_read_does_not_abandon_a_landed_log_commit() {
        if !crate::router::invariant_capture::capturing() {
            return;
        }
        let tenant = TenantId::new("no-commit-without-data-slow-log-head");
        let data_prefix = format!(
            "t/{}/{}/l0/",
            tenant.hash().to_hex(),
            Signal::Logs.key_prefix()
        );
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        let gate = fault.hold(Op::Head, Some(data_prefix.clone()), Occurrence::Nth(1));
        let store: Arc<dyn ObjectStoreBackend> = fault.clone();
        // Twice this stays inside `EVIDENCE_HEAD_TIMEOUT`, so the held read
        // still completes and evaluates.
        let lifetime = Duration::from_millis(500);
        let h = Harness::spawn_with_store(
            IngestConfig {
                max_flush_lifetime: lifetime,
                ..flush_on_first()
            },
            Arc::clone(&store),
        );

        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            records: vec![norm_record(&[("service.name", "api")], "scope", 1_000, "x")].into(),
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send write");
        tokio::time::timeout(Duration::from_secs(10), gate.wait_until_held(1))
            .await
            .expect("the commit's evidence read reached the store");
        let objects = list_all(store.as_ref(), &format!("t/{}/", tenant.hash().to_hex()))
            .await
            .expect("list");
        assert!(
            objects.iter().any(|o| o.key.contains("/c/")),
            "the commit record landed before the evidence read"
        );
        h.clock
            .advance_ns(2 * i64::try_from(lifetime.as_nanos()).expect("fits"));
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        for id in gate.held() {
            assert!(gate.release(id));
        }
        ack_rx
            .await
            .expect("ack sender not dropped")
            .expect("the landed commit is acked although its evidence read outlived the deadline");
        assert_eq!(h.metrics.snapshot().abandoned_retry_exhausted, 0);
        let evaluations = crate::router::invariant_capture::evaluations(
            "commit: a commit record never exists without its data object",
            &data_prefix,
        );
        assert_eq!(evaluations.len(), 1, "{evaluations:?}");
        assert!(evaluations[0].0, "{evaluations:?}");
        h.shutdown().await;
    }

    /// A NoCommitWithoutData evidence read that never answers holds the ack
    /// only until `EVIDENCE_HEAD_TIMEOUT` on the injected clock, and its
    /// expiry evaluates nothing.
    #[tokio::test]
    async fn a_stalled_evidence_read_gives_up_at_the_timeout_for_logs() {
        if !crate::router::invariant_capture::capturing() {
            return;
        }
        let tenant = TenantId::new("no-commit-without-data-stalled-log-head");
        let data_prefix = format!(
            "t/{}/{}/l0/",
            tenant.hash().to_hex(),
            Signal::Logs.key_prefix()
        );
        let commit_prefix = format!(
            "t/{}/{}/c/",
            tenant.hash().to_hex(),
            Signal::Logs.key_prefix()
        );
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        let gate = fault.hold(Op::Head, Some(data_prefix.clone()), Occurrence::Nth(1));
        let store: Arc<dyn ObjectStoreBackend> = fault.clone();
        let h = Harness::spawn_with_store(
            IngestConfig {
                max_flush_lifetime: Duration::from_secs(60),
                ..flush_on_first()
            },
            Arc::clone(&store),
        );

        let (ack_tx, mut ack_rx) = oneshot::channel();
        h.tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            records: vec![norm_record(&[("service.name", "api")], "scope", 1_000, "x")].into(),
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send write");
        tokio::time::timeout(Duration::from_secs(10), gate.wait_until_held(1))
            .await
            .expect("the commit's evidence read reached the store");
        for _ in 0..200 {
            tokio::task::yield_now().await;
        }
        assert!(
            ack_rx.try_recv().is_err(),
            "the ack waits for the evidence read until the timeout"
        );
        h.clock
            .advance_ns(i64::try_from(publish::EVIDENCE_HEAD_TIMEOUT.as_nanos()).expect("fits"));
        tokio::time::timeout(Duration::from_secs(10), ack_rx)
            .await
            .expect("the ack follows the evidence timeout")
            .expect("ack sender not dropped")
            .expect("the landed commit is acked");
        assert_eq!(gate.held_count(), 1, "the evidence read is still held");
        assert_eq!(h.metrics.snapshot().abandoned_retry_exhausted, 0);
        let evaluations = crate::router::invariant_capture::evaluations(
            "commit: a commit record never exists without its data object",
            &data_prefix,
        );
        assert!(evaluations.is_empty(), "{evaluations:?}");
        let completed = crate::router::invariant_capture::evaluations(
            "commit: a commit's data-object evidence read completes before it gives up",
            &commit_prefix,
        );
        assert_eq!(completed.len(), 1, "{completed:?}");
        assert!(!completed[0].0, "{completed:?}");
        for id in gate.held() {
            assert!(gate.release(id));
        }
        h.shutdown().await;
    }

    /// The retry backoff waits on the injected `Clock`: with a huge backoff
    /// delay the flush parks after one retryable data-PUT fault and does not
    /// ack until the test advances the injected clock past that delay. A real
    /// timer would ignore the advance and could only finish by truly sleeping.
    #[tokio::test]
    async fn log_retry_backoff_waits_on_the_injected_clock() {
        let plan = FaultPlan::empty().with_sequence(
            Sequence::new(Op::Put)
                .with_key_contains("/l0/")
                .then_fault(ScriptedFault::Transient("blip".into()))
                .then_passthrough(),
        );
        let store: Arc<dyn ObjectStoreBackend> =
            Arc::new(FaultStore::new(MemoryStore::new(), plan));
        let backoff = Duration::from_secs(1_000);
        let config = IngestConfig {
            shard_count: 1,
            target_bytes: 1,
            max_flush_delay: Duration::from_secs(3600),
            flush_tick: Duration::from_millis(10),
            put_retry_max_attempts: 4,
            put_retry_base_delay: backoff,
            put_retry_max_delay: backoff,
            ..IngestConfig::default()
        };
        let h = Harness::spawn_with_store(config, Arc::clone(&store));
        let tenant = TenantId::new("acme");

        let (ack_tx, mut ack_rx) = oneshot::channel();
        h.tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            records: vec![norm_record(&[("service.name", "api")], "scope", 1_000, "x")].into(),
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send write");

        // Wait until the one retry is taken and the flush parks in backoff.
        while h.metrics.snapshot().put_retries < 1 {
            tokio::task::yield_now().await;
        }
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        assert!(
            matches!(
                ack_rx.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            ),
            "the flush must stay parked in backoff while the injected clock is still"
        );

        h.clock.advance_ns(1_100 * 1_000_000_000);
        let token = ack_rx
            .await
            .expect("ack sender not dropped")
            .expect("the retried flush commits once the clock advances");
        let (_rec, scanned) = read_back(h.store.as_ref(), &tenant.hash(), &token).await;
        assert_eq!(scanned.len(), 1);
        assert_eq!(h.metrics.snapshot().put_retries, 1);
        h.shutdown().await;
    }

    /// An `RngSource` whose jitter draw panics, used only to inject a panic
    /// inside a spawned flush task's retry backoff (`backoff_sleep` is the one
    /// call site that touches the rng). `new_uuid` is never reached on that
    /// path, so it returns a fixed value rather than panicking.
    struct PanicOnJitterRng;

    impl RngSource for PanicOnJitterRng {
        fn jitter_ms(&self, _max_ms: u64) -> u64 {
            panic!("injected panic inside the flush task");
        }

        fn new_uuid(&self) -> Uuid {
            Uuid::nil()
        }
    }

    /// ADR-0067 decision 1 + requirement 5: `Shutdown` must not return until
    /// every in-flight flush is durable. The flush's data PUT is held so the
    /// flush is provably in flight when `Shutdown` is requested; the actor must
    /// stay inside `join_all_flushes` (its `done` unfired) until the PUT is
    /// released and the object and commit record are durable.
    ///
    /// Flip proof: deleting `self.join_all_flushes().await;` from
    /// `LogShardActor::flush_all` makes this test fail -- `done` then fires while
    /// the data PUT is still held, so the `try_recv() == Empty` assertion below
    /// trips and no `/l0/` object is durable. Verified by removing that one line
    /// during development, observing the failure, and restoring it.
    #[tokio::test]
    async fn shutdown_joins_inflight_flush_before_returning() {
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        let store: Arc<dyn ObjectStoreBackend> = fault.clone();
        let h = Harness::spawn_with_store(flush_on_first(), Arc::clone(&store));
        // Hold the data-object PUT: the spawned flush task parks on it.
        let gate = fault.hold(Op::Put, Some("/l0/".to_string()), Occurrence::Nth(1));

        // target_bytes == 1, so this write triggers a size flush at once.
        h.tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: TenantId::new("acme"),
            records: vec![norm_record(&[("service.name", "api")], "scope", 1_000, "x")].into(),
            ack: None,
            charge: None,
        })
        .await
        .expect("send write");
        gate.wait_until_held(1).await;

        // Request shutdown while the flush is parked mid-PUT.
        let (done_tx, mut done_rx) = oneshot::channel();
        h.tx.send(LogShardMsg::Shutdown { done: done_tx })
            .await
            .expect("send shutdown");
        for _ in 0..200 {
            tokio::task::yield_now().await;
        }
        assert!(
            matches!(
                done_rx.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            ),
            "shutdown returned while a flush PUT was still in flight"
        );
        let before = list_all(store.as_ref(), "t/").await.expect("list");
        assert!(
            !before.iter().any(|o| o.key.contains("/l0/")),
            "the held PUT has written no object yet"
        );

        // Release the PUT: the flush drains, and only now may shutdown return.
        let ids = gate.held();
        assert_eq!(ids.len(), 1, "exactly one PUT is held");
        gate.release(ids[0]);
        done_rx
            .await
            .expect("shutdown completes once the flush is durable");

        let objects = list_all(store.as_ref(), "t/").await.expect("list");
        assert!(
            objects.iter().any(|o| o.key.contains("/l0/")),
            "the joined flush stored its data object before shutdown returned"
        );
        assert!(
            objects.iter().any(|o| o.key.contains("/c/")),
            "the joined flush stored its commit record before shutdown returned"
        );
        let _ = h.task.await;
    }

    /// Issue #3662: `flush_object_backstop_multiple` is config now, not the
    /// hardcoded 4. A tenant held at its one-flush share (`max_inflight_flushes:
    /// 1`) has its ordinary size trigger deferred past `target_bytes`
    /// (`queued_flush_cap_reached`) until the deferred buffer's own object
    /// estimate crosses `multiple * target_bytes`, the only point at which
    /// [`object_backstop_crossed`] exempts it from the share.
    ///
    /// `target_bytes` is set to the size of exactly one record
    /// ([`est_record_object_bytes`]), so each further record is one more
    /// multiple of the target: `expected_records` is both the record count
    /// and the multiple under test.
    async fn object_backstop_spawns_the_deferred_buffer_at_its_configured_multiple(
        multiple: usize,
        expected_records: usize,
    ) {
        let record = norm_record(&[("service.name", "api")], "scope", 1_000, "x");
        let record_bytes = est_record_object_bytes(&record);
        let config = IngestConfig {
            shard_count: 1,
            target_bytes: record_bytes,
            max_flush_delay: Duration::from_secs(3600),
            max_flush_delay_idle: Duration::from_secs(3600),
            flush_tick: Duration::from_millis(10),
            max_inflight_flushes: 1,
            max_queued_flushes: 8,
            flush_object_backstop_multiple: multiple,
            put_retry_base_delay: Duration::from_millis(1),
            put_retry_max_delay: Duration::from_millis(5),
            ..IngestConfig::default()
        };
        assert_eq!(
            config.flush_share_per_tenant(),
            1,
            "max_inflight_flushes: 1 gives a share of 1"
        );

        let fault = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        let store: Arc<dyn ObjectStoreBackend> = fault.clone();
        let h = Harness::spawn_with_store(config, store);
        let tenant = TenantId::new("acme");
        let gate = fault.hold(Op::Put, Some("/l0/".to_string()), Occurrence::Always);

        async fn send(h: &Harness, tenant: &TenantId, record: &NormalizedLogRecord) {
            h.tx.send(LogShardMsg::Write {
                arrival: false,
                tenant: tenant.clone(),
                records: vec![record.clone()].into(),
                ack: None,
                charge: None,
            })
            .await
            .expect("send write");
        }

        // Size-triggered first flush fills the tenant's one-flush share and
        // parks on its data-object PUT.
        send(&h, &tenant, &record).await;
        gate.wait_until_held(1).await;

        // Every record short of the configured multiple stays deferred: the
        // tenant is at its share and the object backstop has not crossed.
        for _ in 0..expected_records.saturating_sub(1) {
            send(&h, &tenant, &record).await;
        }
        for _ in 0..200 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            gate.held().len(),
            1,
            "{} of {expected_records} records ({} of {} bytes) must stay deferred below \
             {multiple} x target_bytes",
            expected_records.saturating_sub(1),
            expected_records.saturating_sub(1) * record_bytes,
            multiple * record_bytes,
        );

        // The record that reaches multiple * target_bytes crosses the object
        // backstop: the deferred buffer is taken for a second flush task,
        // exempt from the share, rather than refused and re-merged again.
        // With `max_inflight_flushes: 1` the tenant's one permit is still held
        // by the first flush, so the second task cannot reach its own PUT
        // until the first is released; releasing it is what proves the
        // second task was actually spawned rather than silently re-buffered
        // forever (the bug this test must catch).
        send(&h, &tenant, &record).await;
        for _ in 0..200 {
            tokio::task::yield_now().await;
        }
        let first_ids = gate.held();
        assert_eq!(
            first_ids.len(),
            1,
            "the crossing record's flush task waits on the tenant's one permit, not on a second PUT"
        );
        gate.release(first_ids[0]);
        tokio::time::timeout(Duration::from_secs(5), gate.wait_until_held(1))
            .await
            .expect(
                "the deferred buffer's second flush reached its data-object PUT once the \
                 tenant's permit freed, proving it was spawned at the configured object backstop",
            );

        for id in gate.held() {
            gate.release(id);
        }
        h.shutdown().await;
    }

    #[tokio::test]
    async fn object_backstop_multiple_one_spawns_the_deferred_buffer_at_target_bytes() {
        object_backstop_spawns_the_deferred_buffer_at_its_configured_multiple(1, 1).await;
    }

    #[tokio::test]
    async fn object_backstop_multiple_four_spawns_the_deferred_buffer_at_four_times_target_bytes() {
        object_backstop_spawns_the_deferred_buffer_at_its_configured_multiple(4, 4).await;
    }

    /// ADR-0069 refund on the happy path: the charge the buffer held is dropped
    /// inside the flush task at its terminal outcome, so the process-wide gauge
    /// returns to exactly the sentinel it started at (never leaking the flush's
    /// bytes, never double-refunding below the sentinel). Asserted against the
    /// budget's own `in_flight_bytes` counter.
    #[tokio::test]
    async fn charge_refunded_once_on_successful_flush() {
        const SENTINEL: u64 = 4_242;
        const FLUSH: u64 = 777;
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(1_000_000));
        let _sentinel = budget.try_charge(SENTINEL).expect("sentinel charge");
        let charge = Arc::new(budget.try_charge(FLUSH).expect("flush charge"));
        assert_eq!(budget.in_flight_bytes(), SENTINEL + FLUSH);

        let h = Harness::spawn(flush_on_first());
        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: TenantId::new("acme"),
            records: vec![norm_record(&[("service.name", "api")], "scope", 1_000, "x")].into(),
            ack: Some(ack_tx),
            charge: Some(charge),
        })
        .await
        .expect("send write");
        ack_rx.await.expect("ack").expect("strict write commits");
        // shutdown joins the flush task, so `_charges` is provably dropped.
        h.shutdown().await;
        assert_eq!(
            budget.in_flight_bytes(),
            SENTINEL,
            "the flush charge refunded exactly once on a successful flush"
        );
    }

    /// ADR-0069 refund when the flush is abandoned at the commit PUT: the charge
    /// must still refund exactly once. Same sentinel assertion.
    #[tokio::test]
    async fn charge_refunded_once_on_publish_failure() {
        const SENTINEL: u64 = 4_242;
        const FLUSH: u64 = 777;
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(1_000_000));
        let _sentinel = budget.try_charge(SENTINEL).expect("sentinel charge");
        let charge = Arc::new(budget.try_charge(FLUSH).expect("flush charge"));

        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::Transient("commit down".into()))
                .with_key_contains("/c/"),
        );
        let store: Arc<dyn ObjectStoreBackend> =
            Arc::new(FaultStore::new(MemoryStore::new(), plan));
        let h = Harness::spawn_with_store(exhaustion_config(2), Arc::clone(&store));
        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: TenantId::new("acme"),
            records: vec![norm_record(&[("service.name", "api")], "scope", 1_000, "x")].into(),
            ack: Some(ack_tx),
            charge: Some(charge),
        })
        .await
        .expect("send write");
        let err = ack_rx
            .await
            .expect("ack")
            .expect_err("commit PUT that always fails abandons the flush");
        assert!(matches!(err, LogWriteError::Abandoned(_)));
        h.shutdown().await;
        assert_eq!(
            budget.in_flight_bytes(),
            SENTINEL,
            "the flush charge refunded exactly once on publish failure"
        );
    }

    /// ADR-0069 refund when the flush task panics: `_charges` is on the task's
    /// stack, so its `Drop` runs during the unwind and the bytes still refund
    /// exactly once. A panicking rng in the retry backoff supplies the panic;
    /// the actor is constructed directly here to inject it.
    #[tokio::test]
    async fn charge_refunded_once_on_flush_task_panic() {
        const SENTINEL: u64 = 4_242;
        const FLUSH: u64 = 777;
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(1_000_000));
        let _sentinel = budget.try_charge(SENTINEL).expect("sentinel charge");
        let charge = Arc::new(budget.try_charge(FLUSH).expect("flush charge"));

        // A permanently-retryable data PUT drives the flush into its retry
        // backoff, where the panicking rng fires.
        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::Transient("data down".into()))
                .with_key_contains("/l0/"),
        );
        let store: Arc<dyn ObjectStoreBackend> =
            Arc::new(FaultStore::new(MemoryStore::new(), plan));
        let clock = TestClock::new(BASE_NS);
        let metrics = Arc::new(LogIngestMetrics::default());
        let (tx, rx) = mpsc::channel(64);
        let actor = LogShardActor::new(
            0,
            Uuid::new_v4(),
            7,
            Arc::clone(&store),
            clock.clone(),
            Arc::new(PanicOnJitterRng),
            exhaustion_config(4),
            Arc::clone(&metrics),
            rx,
            Arc::new(IndexedFieldsOverlay::new(Arc::new(
                crate::log_router::NoIndexedFields,
            ))),
            BufferBudgetCeiling::unlimited(),
            DeferralCapFlag::new(exhaustion_config(4).flush_deferral_cap_ns()),
            Arc::new(crate::generation::AlwaysInScope),
            WriteGateSlot::default(),
            #[cfg(feature = "stage-timing")]
            Arc::new(LogStageTimings::new()),
        );
        let task = tokio::spawn(actor.run());

        tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: TenantId::new("acme"),
            records: vec![norm_record(&[("service.name", "api")], "scope", 1_000, "x")].into(),
            ack: None,
            charge: Some(charge),
        })
        .await
        .expect("send write");

        // The flush task panics during backoff; its `_charges` drop refunds the
        // bytes. Poll the budget until it returns to the sentinel.
        let mut refunded = false;
        for _ in 0..100_000 {
            if budget.in_flight_bytes() == SENTINEL {
                refunded = true;
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            refunded,
            "the panicking flush task must still refund the charge exactly once (gauge {} != {SENTINEL})",
            budget.in_flight_bytes()
        );
        // The actor reaps the panicked task and resumes the unwind, so its own
        // task ends by panic; awaiting it here just drains that outcome.
        let _ = task.await;
    }

    /// Logs do not dedup at query time (docs/consistency-model.md), so
    /// resolution over pipelined flushes must include BOTH landed commits even
    /// when a higher seq lands first. Two concurrent flushes are forced
    /// out-of-order: seq0's commit PUT is held so seq1 commits first, then seq0
    /// is released. Both objects resolve independently and every record survives
    /// with no loss and no duplication.
    #[tokio::test]
    async fn catalog_resolve_correct_over_out_of_order_commit_landings() {
        let config = IngestConfig {
            max_inflight_flushes: 2,
            max_inflight_flushes_per_tenant: Some(2),
            ..flush_on_first()
        };
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        let store: Arc<dyn ObjectStoreBackend> = fault.clone();
        let h = Harness::spawn_with_store(config, Arc::clone(&store));
        let tenant = TenantId::new("acme");
        // Hold the first commit-record PUT: that is seq0's.
        let gate = fault.hold(Op::Put, Some("/c/".to_string()), Occurrence::Nth(1));

        // Write A -> flush seq0. Its data PUT lands; its commit PUT is held.
        let (ack_a_tx, mut ack_a_rx) = oneshot::channel();
        h.tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            records: vec![norm_record(&[("service.name", "api")], "scope", 1_000, "a")].into(),
            ack: Some(ack_a_tx),
            charge: None,
        })
        .await
        .expect("send A");
        gate.wait_until_held(1).await;

        // Write B -> flush seq1. Nothing is held for it, so it commits while A
        // is still parked: seq1 lands before seq0.
        let (ack_b_tx, ack_b_rx) = oneshot::channel();
        h.tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            records: vec![norm_record(&[("service.name", "api")], "scope", 2_000, "b")].into(),
            ack: Some(ack_b_tx),
            charge: None,
        })
        .await
        .expect("send B");
        let token_b = ack_b_rx.await.expect("ack B").expect("B commits first");
        assert!(
            matches!(
                ack_a_rx.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            ),
            "seq0 must still be in flight while seq1 has already committed"
        );

        // Release seq0's commit; A now commits too.
        let ids = gate.held();
        assert_eq!(ids.len(), 1);
        gate.release(ids[0]);
        let token_a = ack_a_rx
            .await
            .expect("ack A")
            .expect("A commits after release");

        let (rec_a, recs_a) = read_back(store.as_ref(), &tenant.hash(), &token_a).await;
        let (rec_b, recs_b) = read_back(store.as_ref(), &tenant.hash(), &token_b).await;
        assert_eq!(rec_a.writer_seq, 0, "A pinned first -> seq 0");
        assert_eq!(
            rec_b.writer_seq, 1,
            "B pinned second -> seq 1, though it landed first"
        );
        assert_ne!(token_a, token_b, "each flush resolves to its own object");
        assert_eq!(recs_a.len(), 1);
        assert_eq!(recs_b.len(), 1);
        assert_eq!(
            recs_a[0].body, "a",
            "seq0's record resolves to its own body"
        );
        assert_eq!(
            recs_b[0].body, "b",
            "seq1's record resolves to its own body"
        );
        h.shutdown().await;
    }

    /// A log record on a fixed stream carrying one per-record attribute, so a
    /// durable indexed-field override on that attribute has something to index.
    fn norm_record_with_status(status: &str) -> NormalizedLogRecord {
        let mut rec = norm_record(&[("service.name", "api")], "scope", 1_000, "x");
        rec.attrs = vec![(
            "http.status_code".to_string(),
            AttrValue::Str(status.to_string()),
        )];
        rec
    }

    /// ADR-0079 acceptance test: a durable `TenantConfig.indexed_fields` override
    /// genuinely changes what a REAL log flush indexes, driven end to end through
    /// `LogFlushCtx::run_flush` (not a bare overlay unit test). The overlay's base
    /// is `NoIndexedFields` (indexes nothing), so any indexing observed comes
    /// solely from the durable override the overlay read off the store the flush
    /// path passes it. Then the override is cleared and, once the cache goes stale
    /// past the horizon, a second real flush reverts to indexing nothing -- a
    /// no-restart change in both directions.
    ///
    /// Observed through the write-side POSTINGS counters, the same "observable
    /// behaviour changed" signal `postings_config.rs`'s acceptance tests use, and
    /// templated on `lifecycle.rs`'s
    /// `refresh_reinvokes_set_tenant_limits_and_admission_behaviour_changes`
    /// (write override, drive the real refresh, assert live behaviour changed,
    /// clear it, assert it reverts).
    ///
    /// Prove-the-test: stubbing the overlay's durable branch to always resolve the
    /// base (i.e. ignoring `TenantConfig.indexed_fields`) makes the first
    /// assertion below fail -- `postings_indexed_fields_total` stays 0 because the
    /// `NoIndexedFields` base indexes nothing, so the override never took effect.
    #[tokio::test]
    async fn durable_indexed_fields_override_changes_a_real_flush_then_reverts() {
        use ravel_catalog::{TenantConfig, TenantLifecycleState, set_tenant_config};

        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = TenantId::new("acme");

        // Write the durable override: index `http.status_code`. The overlay's base
        // is NoIndexedFields, so this is the only thing that can index anything.
        set_tenant_config(
            store.as_ref(),
            &tenant.hash(),
            &TenantConfig {
                indexed_fields: Some(vec!["http.status_code".to_string()]),
                ..TenantConfig::new(TenantLifecycleState::Active)
            },
            1,
        )
        .await
        .expect("write durable override");

        let h = Harness::spawn_with_store(flush_on_first(), Arc::clone(&store));

        // First real flush: the override applies, so the object carries a POSTINGS
        // section indexing exactly the one overridden field.
        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            records: vec![
                norm_record_with_status("200"),
                norm_record_with_status("500"),
            ]
            .into(),
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send first write");
        ack_rx.await.expect("ack").expect("first flush commits");

        let snap = h.metrics.snapshot();
        assert_eq!(
            snap.postings_objects, 1,
            "the durable override made the first flush index a field, so the object \
             carries a POSTINGS section"
        );
        assert_eq!(
            snap.postings_indexed_fields_total, 1,
            "exactly the one overridden field (http.status_code) is indexed"
        );
        assert_eq!(
            snap.indexed_fields_stale_fallbacks, 0,
            "a healthy store resolves the override from a fresh durable read, not a fallback"
        );

        // Clear the override (no per-tenant indexed-field record => the base
        // NoIndexedFields governs again).
        set_tenant_config(
            store.as_ref(),
            &tenant.hash(),
            &TenantConfig::new(TenantLifecycleState::Active),
            2,
        )
        .await
        .expect("clear durable override");

        // Age the overlay's cached entry past the staleness horizon so the next
        // flush re-reads the (now cleared) durable config rather than serving the
        // still-fresh cached override.
        h.clock
            .advance_ns(ravel_ingest_default_lifecycle_horizon_ns().saturating_add(1_000_000_000));

        // Second real flush: the override is gone, so the object indexes nothing
        // and the POSTINGS counters do not move.
        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            records: vec![norm_record_with_status("200")].into(),
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send second write");
        ack_rx.await.expect("ack").expect("second flush commits");

        let snap = h.metrics.snapshot();
        assert_eq!(
            snap.postings_objects, 1,
            "clearing the override reverts to indexing nothing: the second object \
             carries no POSTINGS section, so the object count does not move"
        );
        assert_eq!(
            snap.postings_indexed_fields_total, 1,
            "the second flush indexed no field, so the cumulative indexed-fields \
             count stays at the first flush's 1"
        );
        assert_eq!(
            snap.indexed_fields_stale_fallbacks, 0,
            "both re-reads succeeded against a healthy store; nothing fell back"
        );
        h.shutdown().await;
    }

    /// The staleness horizon the overlay uses by default, restated here so the
    /// acceptance test can age the cache past it without depending on the private
    /// constant. Kept in sync with `IndexedFieldsOverlay::new`'s horizon.
    fn ravel_ingest_default_lifecycle_horizon_ns() -> i64 {
        crate::DEFAULT_LIFECYCLE_REFRESH_INTERVAL_NS
    }

    /// A `List` charges the `size_of::<AttrValue>()` slot header for each item,
    /// on top of the item's own recursive cost. Pre-fix the `List` arm summed
    /// the item costs alone, so three `Bool`s charged 3 bytes; the fix charges
    /// the per-item header at this level too.
    #[test]
    fn list_charges_the_per_item_slot_header() {
        let item = size_of::<AttrValue>();
        let v = AttrValue::List(vec![
            AttrValue::Bool(true),
            AttrValue::Bool(false),
            AttrValue::Bool(true),
        ]);
        assert_eq!(
            attr_value_len(&v),
            3 * (item + 1),
            "each of the three Bool items must charge its AttrValue slot header \
             plus its one payload byte"
        );
    }

    /// The "every level" claim: a `Map` containing a `List` containing a `Map`
    /// charges a per-element struct header at all three nesting levels, not only
    /// the top. Pre-fix, `attr_value_len` counted no struct header at any level,
    /// so this value measured 3 bytes (two one-char keys plus one Bool payload);
    /// the fix charges a `(String, AttrValue)` header per map entry and a
    /// `size_of::<AttrValue>()` header per list item at their own levels.
    #[test]
    fn nested_map_list_map_charges_headers_at_every_level() {
        let pair = size_of::<(String, AttrValue)>();
        let item = size_of::<AttrValue>();

        // Map{ "a": List[ Map{ "b": Bool } ] }
        let inner_map = AttrValue::Map(vec![("b".to_string(), AttrValue::Bool(false))]);
        let list = AttrValue::List(vec![inner_map]);
        let top = AttrValue::Map(vec![("a".to_string(), list)]);

        // Hand-computed bottom-up, a header at each level:
        //   inner Map entry: pair header + key "b" (1) + Bool payload (1)
        //   List item:       item header + inner-map cost
        //   top Map entry:   pair header + key "a" (1) + list cost
        let inner_cost = pair + 1 + 1;
        let list_cost = item + inner_cost;
        let expected = pair + 1 + list_cost;

        assert_eq!(
            attr_value_len(&top),
            expected,
            "a header must be charged at the top Map, the List, and the inner Map"
        );
    }

    // ---- ADR-0109 columnar path (decisions 3, 5, 6) ----

    use proptest::prelude::*;

    /// A record built consistently (stream id derived from its resource attrs,
    /// so `stream_attrs` is stable for a stream id), carrying an arbitrary
    /// dynamic-attribute list -- keys and value types may repeat within one
    /// record, exercising the residual (`attrs_raw`) fold.
    fn record_strategy() -> impl Strategy<Value = NormalizedLogRecord> {
        (
            proptest::collection::vec(("[a-z]{1,4}", "[a-z0-9]{0,6}"), 1..3),
            proptest::collection::vec(("[a-z]{1,5}", attr_value_strategy()), 0..8),
            "[ -~]{0,12}",
            "[A-Z]{0,6}",
            any::<u8>(),
            any::<u32>(),
            proptest::option::of(any::<[u8; 16]>()),
            proptest::option::of(any::<[u8; 8]>()),
        )
            .prop_map(
                |(res_kv, attrs, body, severity_text, severity_num, flags, trace_id, span_id)| {
                    let res: Vec<(String, AttrValue)> = res_kv
                        .into_iter()
                        .map(|(k, v)| (k, AttrValue::Str(v)))
                        .collect();
                    let stream_id = ravel_types::logstream::log_stream_id(&res, "scope", "", &[]);
                    let stream_attrs = stream_attrs_bytes(&res, "scope", "", &[]);
                    NormalizedLogRecord {
                        stream_id,
                        stream_attrs: stream_attrs.into(),
                        ts_ns: 1,
                        observed_ts_ns: 1,
                        severity_num,
                        severity_text,
                        body,
                        trace_id,
                        span_id,
                        flags,
                        attrs,
                    }
                },
            )
    }

    /// An arbitrary [`AttrValue`], including nested `List`/`Map` so the per-level
    /// header terms of the estimate are exercised.
    fn attr_value_strategy() -> impl Strategy<Value = AttrValue> {
        let leaf = prop_oneof![
            any::<String>().prop_map(AttrValue::Str),
            any::<i64>().prop_map(AttrValue::I64),
            any::<f64>().prop_map(AttrValue::F64),
            any::<bool>().prop_map(AttrValue::Bool),
            proptest::collection::vec(any::<u8>(), 0..8).prop_map(AttrValue::Bytes),
        ];
        leaf.prop_recursive(3, 16, 4, |inner| {
            prop_oneof![
                proptest::collection::vec(inner.clone(), 0..4).prop_map(AttrValue::List),
                proptest::collection::vec(("[a-z]{1,4}", inner), 0..4).prop_map(AttrValue::Map),
            ]
        })
    }

    proptest! {
        /// ADR-5200 decision 1: the columnar charge is the bytes the batch's
        /// buffers hold ([`held_by_buffers`]), over generated records,
        /// including attribute-heavy and nested ones. ADR-0109 decision 6
        /// still holds for the size trigger's object-bytes estimate: it
        /// equals the row path's sum for the same records exactly, so a
        /// tenant's object size does not depend on which wire path admitted
        /// its records.
        #[test]
        fn columnar_charge_is_what_the_buffers_hold(
            records in proptest::collection::vec(record_strategy(), 0..12)
        ) {
            let object_total: usize = records.iter().map(est_record_object_bytes).sum();
            let logrecords: Vec<LogRecord> =
                records.iter().map(|r| to_logseg_record(r.clone())).collect();
            let batch = ColumnarLogBatch::from_records(&logrecords);
            prop_assert_eq!(est_columnar_bytes(&batch), held_by_buffers(&batch));
            prop_assert_eq!(est_columnar_object_bytes(&batch), object_total);
        }
    }

    /// The bytes `batch` holds, read buffer by buffer off its fields: each
    /// buffer's length times its element width. The oracle for
    /// [`est_columnar_bytes`] (ADR-5200 decision 1). Every struct it walks is
    /// destructured without a rest pattern, so a field added to one of them
    /// does not compile here until this oracle, and the formula it checks,
    /// account for it.
    fn held_by_buffers(batch: &ColumnarLogBatch) -> usize {
        // `VarBytes` and `Bitmap` keep their fields private; their accessors
        // expose every buffer they own (`VarBytes::limit` is a bound, not a
        // buffer, and `Bitmap`'s length is a count, not a buffer).
        fn var(v: &VarBytes) -> usize {
            v.data().len() + 4 * v.offsets().len()
        }
        let ColumnarLogBatch {
            // A count; the struct size below covers it.
            num_rows: _,
            ts_ns,
            observed_ts_ns,
            severity_num,
            flags,
            severity_text,
            body,
            trace_id,
            trace_id_validity,
            span_id,
            span_id_validity,
            stream_refs,
            stream_ids,
            stream_attrs,
            dyn_columns,
            dyn_col_dicts,
            residual_attrs,
        } = batch;
        let mut held = size_of::<ColumnarLogBatch>()
            + 8 * ts_ns.len()
            + 8 * observed_ts_ns.len()
            + severity_num.len()
            + 4 * flags.len()
            + 4 * stream_refs.len()
            + var(body)
            + var(severity_text)
            + trace_id.len()
            + trace_id_validity.bytes().len()
            + span_id.len()
            + span_id_validity.bytes().len();
        for (id, blob) in stream_ids.iter().zip(stream_attrs) {
            held += size_of_val(id) + size_of::<Vec<u8>>() + blob.len();
        }
        for col in dyn_columns {
            let DynColumn {
                name,
                // An enum tag inside the struct, no buffer of its own.
                field_type: _,
                cells,
                validity,
            } = col;
            held += size_of::<DynColumn>() + name.len() + validity.bytes().len();
            held += match cells {
                DynCells::Str(v) => var(v),
                DynCells::Bytes(BytesCells { values, nested }) => {
                    var(values)
                        + nested
                            .iter()
                            .map(|(_, v)| size_of::<(u32, AttrValue)>() + attr_value_len(v))
                            .sum::<usize>()
                }
                DynCells::I64(v) => 8 * v.len(),
                DynCells::F64(v) => 8 * v.len(),
                DynCells::Bool(v) => v.len(),
            };
        }
        for dict in dyn_col_dicts {
            held += size_of::<Option<StrColumnDict>>();
            if let Some(StrColumnDict { distinct, ids }) = dict {
                held += distinct
                    .iter()
                    .map(|v| size_of::<Vec<u8>>() + v.len())
                    .sum::<usize>()
                    + 4 * ids.len();
            }
        }
        for row in residual_attrs {
            held += size_of::<Vec<(String, AttrValue)>>();
            for (k, v) in row {
                held += size_of::<(String, AttrValue)>() + k.len() + attr_value_len(v);
            }
        }
        held
    }

    /// Three records over two streams whose attributes give a batch one
    /// column of each cell type (string, bytes, i64, f64, bool, and a list
    /// and a map, which resolve to bytes cells keeping their originals), with
    /// most columns holding more than one cell, and one residual attribute.
    fn every_cell_type_batch() -> ColumnarLogBatch {
        let mut a0 = norm_record(&[("service.name", "api")], "scope", 1_000, "hello");
        a0.trace_id = Some([1; 16]);
        a0.span_id = Some([2; 8]);
        a0.attrs = vec![
            ("s".into(), AttrValue::Str("abc".into())),
            ("b".into(), AttrValue::Bytes(vec![1, 2, 3])),
            ("i".into(), AttrValue::I64(7)),
            ("f".into(), AttrValue::F64(1.5)),
            ("t".into(), AttrValue::Bool(true)),
            (
                "l".into(),
                AttrValue::List(vec![AttrValue::I64(1), AttrValue::Str("x".into())]),
            ),
            (
                "m".into(),
                AttrValue::Map(vec![("k".into(), AttrValue::Str("v".into()))]),
            ),
            ("s".into(), AttrValue::Str("dup".into())),
        ];
        let mut b1 = norm_record(&[("service.name", "web")], "scope", 2_000, "world!");
        b1.severity_text = "WARN".into();
        b1.attrs = vec![
            ("s".into(), AttrValue::Str("de".into())),
            ("i".into(), AttrValue::I64(8)),
            ("f".into(), AttrValue::F64(-0.0)),
            ("t".into(), AttrValue::Bool(false)),
        ];
        let mut a2 = norm_record(&[("service.name", "api")], "scope", 3_000, "");
        a2.severity_text = String::new();
        a2.attrs = vec![
            ("s".into(), AttrValue::Str("f".into())),
            ("b".into(), AttrValue::Bytes(Vec::new())),
            ("i".into(), AttrValue::I64(9)),
        ];
        ColumnarLogBatch::try_from_rows(&[a0, b1, a2]).expect("the records convert")
    }

    /// ADR-5200 decision 1: a batch with every cell type, two streams and a
    /// residual attribute is charged exactly its struct plus the bytes its
    /// buffers hold, counted here term by term from the batch's own buffers, and that sum
    /// is pinned as a number. The old charge (a `(String, AttrValue)` header
    /// and the name per cell), a value-bytes-only charge (no offsets or
    /// slots) and a name-per-cell charge each give another number.
    #[test]
    fn a_columnar_batch_is_charged_the_bytes_its_buffers_hold() {
        let batch = every_cell_type_batch();
        assert_eq!(batch.num_rows, 3);
        assert_eq!(batch.stream_ids.len(), 2, "two streams");
        assert_eq!(batch.dyn_columns.len(), 7, "one column per name and type");
        assert_eq!(
            batch
                .residual_attrs
                .iter()
                .map(Vec::len)
                .collect::<Vec<_>>(),
            vec![1, 0, 0],
            "the second (s, Str) of row 0 is a residual"
        );
        let column = |name: &str| {
            batch
                .dyn_columns
                .iter()
                .find(|c| c.name == name)
                .expect("the column")
        };
        assert_eq!(column("s").cells.len(), 3);
        assert_eq!(column("i").cells.len(), 3);
        let DynCells::Bytes(lists) = &column("l").cells else {
            panic!("a list resolves to a bytes cell");
        };
        let DynCells::Bytes(maps) = &column("m").cells else {
            panic!("a map resolves to a bytes cell");
        };
        let blobs: usize = batch.stream_attrs.iter().map(Vec::len).sum();
        let attr = size_of::<AttrValue>();
        let pair = size_of::<(String, AttrValue)>();
        let nested_slot = size_of::<(u32, AttrValue)>();
        let directory = size_of::<DynColumn>();
        let batch_struct = size_of::<ColumnarLogBatch>();

        // Three rows: timestamps 8 + 8, severity_num 1, flags 4, stream_ref 4.
        let fixed = 3 * (8 + 8 + 1 + 4 + 4);
        // body "hello" "world!" "" and severity "INFO" "WARN" "", each with
        // four u32 offsets.
        let text = (5 + 6) + 4 * 4 + (4 + 4) + 4 * 4;
        // One trace id and one span id present, one bitmap byte each.
        let ids = 16 + 1 + 8 + 1;
        // Two distinct streams: an id, a blob header and the blob once each.
        let streams = 2 * (16 + size_of::<Vec<u8>>()) + blobs;
        // Each column: its struct, its name once, one bitmap byte, its cells.
        let columns = 7 * (directory + 1 + 1)
            + (3 + 2 + 1) + 4 * 4 // s: "abc" "de" "f"
            + 3 + 4 * 3 // b: [1, 2, 3] and []
            + 3 * 8 // i
            + 2 * 8 // f
            + 2 // t
            + lists.values.data().len() + 4 * 2 + nested_slot + (2 * attr + 8 + 1) // l
            + maps.values.data().len() + 4 * 2 + nested_slot + (pair + 1 + 1); // m
        // A Vec header per row, and the one residual ("s", "dup") as the pair
        // it is.
        let residual = 3 * size_of::<Vec<(String, AttrValue)>>() + (pair + 1 + 3);
        let held = batch_struct + fixed + text + ids + streams + columns + residual;

        assert_eq!(est_columnar_bytes(&batch), held);
        assert_eq!(held_by_buffers(&batch), held);
        // The widths and lengths behind the pinned total, on a 64-bit target.
        assert_eq!(
            (attr, pair, nested_slot, directory, batch_struct),
            (32, 56, 40, 144, 472)
        );
        assert_eq!(
            (blobs, lists.values.data().len(), maps.values.data().len()),
            (54, 9, 9)
        );
        assert_eq!(est_columnar_bytes(&batch), 2_236);
    }

    /// The same rule on a deliberately attribute-heavy record: 200 distinct
    /// names each observed with two types (so 400 dynamic columns), a within-
    /// record duplicate `(name, type)` that folds into `residual_attrs`, and a
    /// nested `Map`/`List` value. The size trigger's object estimate still
    /// equals the row path's for the same record.
    #[test]
    fn columnar_charge_is_what_the_buffers_hold_attribute_heavy() {
        let mut attrs: Vec<(String, AttrValue)> = Vec::new();
        for i in 0..200u32 {
            attrs.push((format!("k{i}"), AttrValue::Str(format!("value-{i}"))));
            attrs.push((format!("k{i}"), AttrValue::I64(i as i64)));
        }
        // A duplicate (k0, Str): the first won the column cell above, so this
        // folds into residual_attrs on both paths.
        attrs.push(("k0".to_string(), AttrValue::Str("dup".to_string())));
        attrs.push((
            "nested".to_string(),
            AttrValue::Map(vec![(
                "a".to_string(),
                AttrValue::List(vec![AttrValue::I64(1), AttrValue::Str("x".to_string())]),
            )]),
        ));
        let res = vec![(
            "service.name".to_string(),
            AttrValue::Str("api".to_string()),
        )];
        let rec = NormalizedLogRecord {
            stream_id: ravel_types::logstream::log_stream_id(&res, "scope", "", &[]),
            stream_attrs: stream_attrs_bytes(&res, "scope", "", &[]).into(),
            ts_ns: 1,
            observed_ts_ns: 1,
            severity_num: 9,
            severity_text: "INFO".to_string(),
            body: "hello".to_string(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs,
        };
        let object_total = est_record_object_bytes(&rec);
        let batch = ColumnarLogBatch::from_records(&[to_logseg_record(rec)]);
        assert_eq!(batch.dyn_columns.len(), 401);
        assert_eq!(est_columnar_bytes(&batch), held_by_buffers(&batch));
        assert_eq!(est_columnar_object_bytes(&batch), object_total);
    }

    /// Sends `tenant` one write of `shape` carrying `records`, rows as rows and
    /// columns as one batch built from them, with `ack` as its waiter.
    async fn send_shaped(
        h: &Harness,
        tenant: &TenantId,
        shape: Shape,
        records: Vec<NormalizedLogRecord>,
        ack: Option<LogAck>,
    ) {
        let msg = match shape {
            Shape::Rows => LogShardMsg::Write {
                arrival: false,
                tenant: tenant.clone(),
                records: records.into(),
                ack,
                charge: None,
            },
            Shape::Columns => LogShardMsg::WriteColumnar {
                arrival: false,
                tenant: tenant.clone(),
                batch: Box::new(ColumnarLogBatch::from_records(
                    &records
                        .into_iter()
                        .map(to_logseg_record)
                        .collect::<Vec<_>>(),
                )),
                ack,
                charge: None,
            },
        };
        h.tx.send(msg).await.expect("send write");
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Shape {
        Rows,
        Columns,
    }

    /// A seeded harness whose flush records the bodies of each batch it
    /// pushes into the writer, one entry per batch, in push order.
    fn batch_recording_harness(
        config: IngestConfig,
        store: Arc<dyn ObjectStoreBackend>,
    ) -> (Harness, Arc<std::sync::Mutex<Vec<Vec<String>>>>) {
        let pushed: Arc<std::sync::Mutex<Vec<Vec<String>>>> = Arc::default();
        let seen = Arc::clone(&pushed);
        let h = Harness::spawn_seeded(config, store, move |ctx| {
            let _ = ctx
                .pushed_batch_hook
                .set(Arc::new(move |batch: &ColumnarLogBatch| {
                    seen.lock().expect("hook lock").push(
                        (0..batch.num_rows)
                            .map(|row| String::from_utf8_lossy(batch.body.get(row)).into_owned())
                            .collect(),
                    );
                }));
        });
        (h, pushed)
    }

    /// `bodies` as records of one stream at one timestamp: ties the writer's
    /// stable (stream, timestamp) sort keeps in the order the flush pushes.
    fn tied_records(bodies: &[&str]) -> Vec<NormalizedLogRecord> {
        bodies
            .iter()
            .map(|body| norm_record(&[("service.name", "api")], "scope", 1_000, body))
            .collect()
    }

    /// ADR-5213 decision 6, amending ADR-0109 decision 5: a strict write of
    /// either shape into a buffer of the other is converted, not refused. Both
    /// waiters are answered with the one flush's token, and its object holds
    /// both writes' records. `no_size_flush` keeps the first write buffered,
    /// so the second meets a populated buffer of the other shape. Replaces
    /// `mixed_representation_write_is_refused_in_both_directions`, which
    /// pinned the refusal this decision removes.
    ///
    /// Every record shares one stream and one timestamp, so the writer's sort
    /// cannot reorder them, and the order is pinned twice: the flush pushes
    /// the first write's batch before the second's in both directions (the
    /// converted rows before the piece, the piece before the converted rows),
    /// and the object stores the first write's records first.
    #[tokio::test]
    async fn a_strict_mixed_write_is_converted_in_both_directions() {
        for (first, second) in [(Shape::Rows, Shape::Columns), (Shape::Columns, Shape::Rows)] {
            let (h, pushed) = batch_recording_harness(
                no_size_flush(Duration::from_secs(3600)),
                Arc::new(MemoryStore::new()),
            );
            let tenant = TenantId::new("acme");
            let (a1, r1) = oneshot::channel();
            let first_records = tied_records(&["first-0", "first-1"]);
            send_shaped(&h, &tenant, first, first_records, Some(a1)).await;
            let (a2, r2) = oneshot::channel();
            let second_records = tied_records(&["second-0", "second-1"]);
            send_shaped(&h, &tenant, second, second_records, Some(a2)).await;
            let (done, flushed) = oneshot::channel();
            h.tx.send(LogShardMsg::FlushNow { done })
                .await
                .expect("send flush");
            flushed.await.expect("flush done");
            let t1 = r1.await.expect("ack sent").expect("first write commits");
            let t2 = r2.await.expect("ack sent").expect("second write commits");
            assert_eq!(t1, t2, "{first:?} then {second:?}: one flush");
            assert_eq!(
                *pushed.lock().expect("hook lock"),
                vec![
                    vec!["first-0".to_string(), "first-1".to_string()],
                    vec!["second-0".to_string(), "second-1".to_string()],
                ],
                "{first:?} then {second:?}: the batches in write order"
            );
            let (_, scanned) = read_back(h.store.as_ref(), &tenant.hash(), &t1).await;
            let bodies: Vec<&str> = scanned.iter().map(|r| r.body.as_str()).collect();
            assert_eq!(
                bodies,
                ["first-0", "first-1", "second-0", "second-1"],
                "{first:?} then {second:?}"
            );
            assert_eq!(h.metrics.snapshot().lines_refused_without_waiter.total(), 0);
            h.shutdown().await;
        }
    }

    /// A strict write refused at conversion has a waiter, so it is answered
    /// with the typed error and is not counted in
    /// `lines_refused_without_waiter`, in both directions. The buffered side
    /// is untouched: the flush stores the first write alone.
    #[tokio::test]
    async fn a_strict_write_refused_at_conversion_is_answered_and_not_counted() {
        for (first, second) in [(Shape::Rows, Shape::Columns), (Shape::Columns, Shape::Rows)] {
            let h = Harness::spawn(no_size_flush(Duration::from_secs(3600)));
            let tenant = TenantId::new("acme");
            let seed = tied_records(&["seed"]);
            let (a1, r1) = oneshot::channel();
            send_shaped(&h, &tenant, first, seed.clone(), Some(a1)).await;
            let (a2, r2) = oneshot::channel();
            send_shaped(
                &h,
                &tenant,
                second,
                vec![colliding_with(&seed, 2_000)],
                Some(a2),
            )
            .await;
            let refused = r2.await.expect("ack sent");
            assert!(
                matches!(refused, Err(LogWriteError::StreamIdCollision(_))),
                "{first:?} then {second:?}: got {refused:?}"
            );
            let (done, flushed) = oneshot::channel();
            h.tx.send(LogShardMsg::FlushNow { done })
                .await
                .expect("send flush");
            flushed.await.expect("flush done");
            let token = r1.await.expect("ack sent").expect("the seed commits");
            let (_, scanned) = read_back(h.store.as_ref(), &tenant.hash(), &token).await;
            let bodies: Vec<&str> = scanned.iter().map(|r| r.body.as_str()).collect();
            assert_eq!(bodies, ["seed"], "{first:?} then {second:?}");
            assert_eq!(
                h.metrics.snapshot().lines_refused_without_waiter,
                crate::LinesRefusedSnapshot::default(),
                "{first:?} then {second:?}"
            );
            h.shutdown().await;
        }
    }

    /// The conversion's output, compared byte for byte: 999 rows whose 10
    /// attribute keys are all new, so the bitmap cut of `conversion_chunks`
    /// splits them into more than one batch (656 and 343 rows), then a one-row columnar write that
    /// converts them. Every row shares one stream and one timestamp, so the
    /// writer's sort keeps the pushed order. The flush pushes the converted
    /// chunks, in order, then the one-row batch, and the stored object and
    /// commit record are byte for byte the ones the same 1,000 records store
    /// as rows, which the row flush pushes as one batch.
    #[tokio::test]
    async fn a_multi_batch_conversion_stores_the_all_rows_bytes() {
        let bodies: Vec<String> = (0..1_000).map(|i| format!("row {i:04}")).collect();
        let mut records = tied_records(&bodies.iter().map(String::as_str).collect::<Vec<_>>());
        for (row, rec) in records.iter_mut().enumerate() {
            rec.attrs = (0..10)
                .map(|j| {
                    (
                        format!("attr.{:05}", row * 10 + j),
                        AttrValue::Str(format!("value-{row}")),
                    )
                })
                .collect();
        }
        let last = records.pop().expect("a record");
        let chunks =
            conversion_chunks(&records, ValueByteLimit::default()).expect("every record fits");
        assert_eq!(chunks, vec![0..656, 656..999], "the bitmap cut fires");

        let run = |shape: Shape| {
            let records = records.clone();
            let last = last.clone();
            async move {
                let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
                let (h, pushed) = batch_recording_harness(
                    no_size_flush(Duration::from_secs(3600)),
                    Arc::clone(&store),
                );
                let tenant = TenantId::new("acme");
                let (a1, r1) = oneshot::channel();
                send_shaped(&h, &tenant, Shape::Rows, records, Some(a1)).await;
                let (a2, r2) = oneshot::channel();
                send_shaped(&h, &tenant, shape, vec![last], Some(a2)).await;
                let (done, flushed) = oneshot::channel();
                h.tx.send(LogShardMsg::FlushNow { done })
                    .await
                    .expect("send flush");
                flushed.await.expect("flush done");
                r1.await.expect("ack sent").expect("the rows commit");
                r2.await.expect("ack sent").expect("the last row commits");
                h.shutdown().await;
                let pushed = pushed.lock().expect("hook lock").clone();
                (
                    crate::log_router::collect_objects(store.as_ref()).await,
                    pushed,
                )
            }
        };
        let (want, row_batches) = run(Shape::Rows).await;
        let (got, converted_batches) = run(Shape::Columns).await;

        assert_eq!(want.len(), 2, "one data object and one commit record");
        crate::log_router::assert_same_objects(&want, &got);
        assert_eq!(row_batches.len(), 1, "the row flush pushes one batch");
        assert_eq!(row_batches.concat(), bodies);
        let sizes: Vec<usize> = converted_batches.iter().map(Vec::len).collect();
        let mut want_sizes: Vec<usize> = chunks.iter().map(|c| c.len()).collect();
        want_sizes.push(1);
        assert_eq!(sizes, want_sizes, "the converted chunks, then the one row");
        assert_eq!(converted_batches.concat(), bodies, "every row, in order");
    }

    /// Twelve writes of 400 rows. Every row has one timestamp, so within each
    /// of the two streams the rows are ties the writer's stable sort keeps in
    /// push order. Each row carries two string attributes drawn from 200
    /// keys, so each write holds most of them as columns; even writes add an
    /// integer column, absent from the odd ones, and every third row a trace
    /// and span id.
    fn coalesce_writes() -> Vec<Vec<NormalizedLogRecord>> {
        (0..12u8)
            .map(|w| {
                (0..400i64)
                    .map(|r| {
                        let svc = if r % 2 == 0 { "api" } else { "web" };
                        let mut rec = norm_record(
                            &[("service.name", svc)],
                            "scope",
                            1_000,
                            &format!("w{w:02}-r{r:03}"),
                        );
                        rec.attrs = (0..2)
                            .map(|j| {
                                let k = (r * 7 + i64::from(w) * 13 + j * 101) % 200;
                                (format!("k{k:03}"), AttrValue::Str(format!("v{}", r % 9)))
                            })
                            .collect();
                        if w % 2 == 0 {
                            rec.attrs.push(("n".into(), AttrValue::I64(r)));
                        }
                        if r % 3 == 0 {
                            rec.trace_id = Some([w; 16]);
                            rec.span_id = Some([r as u8; 8]);
                        }
                        rec
                    })
                    .collect()
            })
            .collect()
    }

    /// A seeded harness whose flush records the bodies of each batch it
    /// pushes, one entry per batch, with the shard buffer's coalescing on or
    /// off.
    fn coalesce_harness(
        store: Arc<dyn ObjectStoreBackend>,
        coalesce: bool,
    ) -> (Harness, Arc<std::sync::Mutex<Vec<Vec<String>>>>) {
        let pushed: Arc<std::sync::Mutex<Vec<Vec<String>>>> = Arc::default();
        let seen = Arc::clone(&pushed);
        let h = Harness::spawn_seeded(
            no_size_flush(Duration::from_secs(3600)),
            store,
            move |ctx| {
                if !coalesce {
                    let _ = ctx.coalesce_disabled.set(());
                }
                let _ = ctx
                    .pushed_batch_hook
                    .set(Arc::new(move |batch: &ColumnarLogBatch| {
                        seen.lock().expect("hook lock").push(
                            (0..batch.num_rows)
                                .map(|row| {
                                    String::from_utf8_lossy(batch.body.get(row)).into_owned()
                                })
                                .collect(),
                        );
                    }));
            },
        );
        (h, pushed)
    }

    /// `records` as one strict columnar write, as `submit_pieces` hands a
    /// piece to its shard, charged `charge` when given.
    async fn send_piece(
        h: &Harness,
        tenant: &TenantId,
        records: &[NormalizedLogRecord],
        charge: Option<Arc<IngestByteCharge>>,
    ) -> oneshot::Receiver<Result<CommitToken, LogWriteError>> {
        let (ack, rx) = oneshot::channel();
        h.tx.send(LogShardMsg::WriteColumnar {
            arrival: false,
            tenant: tenant.clone(),
            batch: Box::new(ColumnarLogBatch::try_from_rows(records).expect("a piece")),
            ack: Some(ack),
            charge,
        })
        .await
        .expect("send piece");
        rx
    }

    async fn flush_now(h: &Harness) {
        let (done, flushed) = oneshot::channel();
        h.tx.send(LogShardMsg::FlushNow { done })
            .await
            .expect("send flush");
        flushed.await.expect("flush done");
    }

    /// Issue #5285: the twelve writes as pieces, with the buffer's coalescing
    /// on and off. On, the first eleven (4,400 rows, past the 4,096-row mark)
    /// reach the writer as one batch and the twelfth alone; off, as twelve.
    /// The stored data object and commit record are byte for byte the same,
    /// and every row reaches the writer in write order.
    #[tokio::test]
    async fn coalesced_pieces_store_the_uncoalesced_bytes() {
        let writes = coalesce_writes();
        let run = |coalesce: bool| {
            let writes = writes.clone();
            async move {
                let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
                let (h, pushed) = coalesce_harness(Arc::clone(&store), coalesce);
                let tenant = TenantId::new("acme");
                let mut acks = Vec::new();
                for records in &writes {
                    acks.push(send_piece(&h, &tenant, records, None).await);
                }
                flush_now(&h).await;
                for rx in acks {
                    rx.await.expect("ack sent").expect("the piece commits");
                }
                h.shutdown().await;
                let pushed = pushed.lock().expect("hook lock").clone();
                (
                    crate::log_router::collect_objects(store.as_ref()).await,
                    pushed,
                )
            }
        };
        let (want, uncoalesced) = run(false).await;
        let (got, coalesced) = run(true).await;

        assert_eq!(want.len(), 2, "one data object and one commit record");
        crate::log_router::assert_same_objects(&want, &got);
        let sizes = |pushed: &[Vec<String>]| pushed.iter().map(Vec::len).collect::<Vec<_>>();
        assert_eq!(sizes(&uncoalesced), vec![400; 12]);
        assert_eq!(sizes(&coalesced), vec![4_400, 400]);
        let in_write_order: Vec<String> = writes.concat().into_iter().map(|r| r.body).collect();
        assert_eq!(uncoalesced.concat(), in_write_order);
        assert_eq!(coalesced.concat(), in_write_order);
    }

    /// ADR-5200 decision 1 leaves the objects alone: 10,000 records over four
    /// streams, sent at the default config as forty 250-row pieces (charged
    /// what they hold) and as forty row writes (charged `est_record_bytes`,
    /// the figure the columnar charge equalled before), flush at the size
    /// trigger at the same rows and store the same bytes. The data objects'
    /// lengths and digests are pinned.
    #[tokio::test]
    async fn the_columnar_charge_leaves_default_config_objects_unchanged() {
        let records: Vec<NormalizedLogRecord> = (0..10_000i64)
            .map(|i| {
                let svc = ["api", "web", "db", "q"][(i % 4) as usize];
                let mut rec = norm_record(
                    &[("service.name", svc)],
                    "scope",
                    1_000 + i,
                    &format!("{i:08} ").repeat(222),
                );
                rec.attrs = vec![
                    ("k".into(), AttrValue::Str(format!("v{}", i % 7))),
                    ("n".into(), AttrValue::I64(i)),
                    ("ok".into(), AttrValue::Bool(i % 3 == 0)),
                ];
                rec
            })
            .collect();
        let run = |shape: Shape| {
            let records = records.clone();
            async move {
                let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
                let h = Harness::spawn_seeded(IngestConfig::default(), Arc::clone(&store), |_| {});
                let tenant = TenantId::new("acme");
                for chunk in records.chunks(250) {
                    send_shaped(&h, &tenant, shape, chunk.to_vec(), None).await;
                }
                flush_now(&h).await;
                let mix = h.shard0_mix();
                h.shutdown().await;
                (
                    crate::log_router::collect_objects(store.as_ref()).await,
                    mix,
                )
            }
        };
        let (want, row_mix) = run(Shape::Rows).await;
        let (got, columnar_mix) = run(Shape::Columns).await;
        crate::log_router::assert_same_objects(&want, &got);
        assert_eq!(row_mix, columnar_mix);
        let data: Vec<(usize, String)> = got
            .iter()
            .filter(|(key, _)| !key.contains("/c/"))
            .map(|(_, bytes)| (bytes.len(), blake3::hash(bytes).to_hex().to_string()))
            .collect();
        assert_eq!(columnar_mix.size, 2, "two size flushes");
        assert_eq!(columnar_mix.final_drain, 1, "and the remainder");
        let data: Vec<(usize, &str)> = data.iter().map(|(n, h)| (*n, h.as_str())).collect();
        assert_eq!(
            data,
            vec![
                (
                    16_374,
                    "1ab041808bf29cae7f012c7168b48c76306e6544563743c6bcc2f4b20b3c62d5"
                ),
                (
                    16_435,
                    "96615baae864294f4f391adea9657e9e2e76ea7e609c81e63ceb259f25d6ad9b"
                ),
                (
                    6_338,
                    "a2f4149681e3155070fc879ef7fc73aa9f31198f0bb875eb699e0b3eebf3b7a7"
                ),
            ]
        );
    }

    /// Issue #5285: coalescing changes no write's answer. Twelve strict
    /// pieces, the first eleven merged into one batch, then a row write whose
    /// stream blob conflicts with the merged batch's: that write is refused
    /// with `StreamIdCollision`, and every piece's waiter is answered once,
    /// with the one flush's token. The conflicting stream is held by one row
    /// of the fourth piece only, so only the merged batch can refuse it.
    #[tokio::test]
    async fn a_coalesced_buffer_answers_every_writes_waiter() {
        let mut writes = coalesce_writes();
        let solo = norm_record(&[("service.name", "solo")], "scope", 1_000, "solo");
        writes[3][7].stream_id = solo.stream_id;
        writes[3][7].stream_attrs = Arc::clone(&solo.stream_attrs);
        let holders: Vec<usize> = (0..writes.len())
            .filter(|&w| writes[w].iter().any(|r| r.stream_id == solo.stream_id))
            .collect();
        assert_eq!(holders, vec![3], "only the fourth piece holds the stream");
        let (h, pushed) = coalesce_harness(Arc::new(MemoryStore::new()), true);
        let tenant = TenantId::new("acme");
        let mut acks = Vec::new();
        for records in &writes {
            acks.push(send_piece(&h, &tenant, records, None).await);
        }
        let (refused_ack, refused_rx) = oneshot::channel();
        send_shaped(
            &h,
            &tenant,
            Shape::Rows,
            vec![colliding_with(std::slice::from_ref(&solo), 1_000)],
            Some(refused_ack),
        )
        .await;
        // Buffered, the write would be answered only by a flush, which comes
        // after this wait.
        let refused = tokio::time::timeout(Duration::from_secs(10), refused_rx)
            .await
            .expect("the colliding write is answered before any flush")
            .expect("ack sent");
        assert!(
            matches!(refused, Err(LogWriteError::StreamIdCollision(_))),
            "got {refused:?}"
        );
        flush_now(&h).await;
        let mut tokens = Vec::new();
        for (w, rx) in acks.into_iter().enumerate() {
            let answer = rx
                .await
                .unwrap_or_else(|_| panic!("write {w}'s waiter dropped"));
            tokens.push(answer.unwrap_or_else(|e| panic!("write {w} refused: {e:?}")));
        }
        assert!(tokens.iter().all(|t| *t == tokens[0]), "one flush");
        let sizes: Vec<usize> = pushed
            .lock()
            .expect("hook lock")
            .iter()
            .map(Vec::len)
            .collect();
        assert_eq!(sizes, vec![4_400, 400], "the first eleven pieces merged");
        let snapshot = h.metrics.snapshot();
        assert_eq!(snapshot.acks_ok, 12);
        assert_eq!(snapshot.lines_refused_without_waiter.total(), 0);
        h.shutdown().await;
    }

    /// Issue #5285 and ADR-5200 decision 1: each piece's charge is its
    /// `est_columnar_bytes`, the bytes its buffers hold. Coalescing the first
    /// eleven pieces holds every charge, adds none, and the flush refunds
    /// each once: in flight is the sentinel plus the twelve charges while
    /// buffered, and the sentinel alone after the flush. The buffered-bytes
    /// counter adds up to the pieces' charges.
    #[tokio::test]
    async fn coalesced_pieces_hold_and_refund_their_charge() {
        const SENTINEL: u64 = 4_242;
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited);
        let _sentinel = budget.try_charge(SENTINEL).expect("sentinel charge");
        let writes = coalesce_writes();
        let (h, pushed) = coalesce_harness(Arc::new(MemoryStore::new()), true);
        let tenant = TenantId::new("acme");
        let mut acks = Vec::new();
        let mut charged = 0usize;
        for records in &writes {
            let piece = ColumnarLogBatch::try_from_rows(records).expect("piece");
            let est = est_columnar_bytes(&piece);
            assert_eq!(est, held_by_buffers(&piece));
            charged += est;
            let charge = Arc::new(budget.try_charge(est as u64).expect("charge"));
            acks.push(send_piece(&h, &tenant, records, Some(charge)).await);
        }
        for _ in 0..1_000 {
            if h.metrics.snapshot().buffered_records_total == 4_800 {
                break;
            }
            tokio::task::yield_now().await;
        }
        let snapshot = h.metrics.snapshot();
        assert_eq!(snapshot.buffered_records_total, 4_800);
        assert_eq!(snapshot.buffered_bytes_total, charged as u64);
        assert_eq!(budget.in_flight_bytes(), SENTINEL + charged as u64);
        flush_now(&h).await;
        for rx in acks {
            rx.await.expect("ack sent").expect("the piece commits");
        }
        h.shutdown().await;
        let sizes: Vec<usize> = pushed
            .lock()
            .expect("hook lock")
            .iter()
            .map(Vec::len)
            .collect();
        assert_eq!(sizes, vec![4_400, 400], "the first eleven pieces merged");
        assert_eq!(
            budget.in_flight_bytes(),
            SENTINEL,
            "every charge refunded once"
        );
        assert_eq!(budget.peak_bytes(), SENTINEL + charged as u64);
    }

    /// Nine 500-row pieces of one stream whose rows carry `attrs(piece, row)`.
    fn nine_pieces(
        attrs: impl Fn(usize, i64) -> Vec<(String, AttrValue)>,
    ) -> Vec<Vec<NormalizedLogRecord>> {
        (0..9)
            .map(|p| {
                (0..500i64)
                    .map(|r| {
                        let mut rec = norm_record(&[("service.name", "api")], "scope", 1_000, "x");
                        rec.attrs = attrs(p, r);
                        rec
                    })
                    .collect()
            })
            .collect()
    }

    /// Issue #5304: the shard buffer counts each merge, the pieces it folds,
    /// and each run past a mark a rule refuses, by rule. Tenant `merged`
    /// sends the twelve coalescing writes: the first eleven merge, and the
    /// twelfth never reaches a mark. Tenant `dense` sends nine pieces of one
    /// dense column, refused for copy cost at the ninth; tenant `disjoint`
    /// nine pieces with disjoint columns, refused for directory bytes at the
    /// ninth. No other push is a refusal.
    #[tokio::test]
    async fn the_shard_buffer_counts_merges_made_and_refused() {
        use crate::log_metrics::{PieceMergeRefusal, PieceMergesSnapshot};
        let dense = nine_pieces(|_, r| vec![("k".into(), AttrValue::Str(format!("v{r}")))]);
        let disjoint = nine_pieces(|p, r| {
            (0..2)
                .map(|k| (format!("p{p}.{}", (r * 2 + k) % 1_000), AttrValue::I64(1)))
                .collect()
        });
        let (h, pushed) = coalesce_harness(Arc::new(MemoryStore::new()), true);
        let mut acks = Vec::new();
        for (tenant, writes) in [
            ("merged", coalesce_writes()),
            ("dense", dense),
            ("disjoint", disjoint),
        ] {
            let tenant = TenantId::new(tenant);
            for records in &writes {
                acks.push(send_piece(&h, &tenant, records, None).await);
            }
        }
        flush_now(&h).await;
        for rx in acks {
            rx.await.expect("ack sent").expect("the piece commits");
        }
        let mut sizes: Vec<usize> = pushed
            .lock()
            .expect("hook lock")
            .iter()
            .map(Vec::len)
            .collect();
        sizes.sort_unstable();
        let mut want = vec![500; 18];
        want.extend([400, 4_400]);
        want.sort_unstable();
        assert_eq!(sizes, want, "only the first eleven writes merged");
        let merges = h.metrics.snapshot().piece_merges;
        assert_eq!(
            merges,
            PieceMergesSnapshot {
                merges: 1,
                inputs: 11,
                refused_dictionary: 0,
                refused_two_blobs: 0,
                refused_directory_bytes: 1,
                refused_copy_cost: 1,
            }
        );
        let refused: Vec<u64> = PieceMergeRefusal::ALL
            .iter()
            .map(|&r| merges.refused(r))
            .collect();
        assert_eq!(refused, vec![0, 0, 1, 1]);
        h.shutdown().await;
    }

    /// Issue #5304: pieces handed back between shards were counted when first
    /// submitted, so a hand-back adds nothing to the merge counters, while it
    /// still merges exactly as a submit does. Tenant `dense` submits the nine
    /// dense pieces (one refusal, copy cost) and tenant `merged` the first
    /// eleven coalescing writes (one merge of eleven pieces). The same twenty
    /// batches are then handed back to tenant `back` in one payload, as a
    /// buffer holding a refused run and the pieces of a merged batch: the
    /// snapshot is the same before and after, and the flush still pushes the
    /// handed-back eleven as one 4,400-row batch and the nine dense pieces
    /// alone.
    #[tokio::test]
    async fn a_hand_back_does_not_count_merges_again() {
        use crate::log_metrics::PieceMergesSnapshot;
        let dense = nine_pieces(|_, r| vec![("k".into(), AttrValue::Str(format!("v{r}")))]);
        let mut merged = coalesce_writes();
        merged.truncate(11);
        let (h, pushed) = coalesce_harness(Arc::new(MemoryStore::new()), true);
        let mut acks = Vec::new();
        for (tenant, writes) in [("dense", &dense), ("merged", &merged)] {
            let tenant = TenantId::new(tenant);
            for records in writes {
                acks.push(send_piece(&h, &tenant, records, None).await);
            }
        }
        let submitted = PieceMergesSnapshot {
            merges: 1,
            inputs: 11,
            refused_dictionary: 0,
            refused_two_blobs: 0,
            refused_directory_bytes: 0,
            refused_copy_cost: 1,
        };
        flush_now(&h).await;
        for rx in acks {
            rx.await.expect("ack sent").expect("the piece commits");
        }
        assert_eq!(h.metrics.snapshot().piece_merges, submitted);

        let handed: Vec<ColumnarLogBatch> = dense
            .iter()
            .chain(&merged)
            .map(|records| ColumnarLogBatch::try_from_rows(records).expect("a piece"))
            .collect();
        h.tx.send(LogShardMsg::HandBack {
            tenant: TenantId::new("back"),
            payload: FlushPayload::Columnar(handed),
            acked: AckedRuns::default(),
            charges: Vec::new(),
            arrival: HandBackArrival {
                oldest_arrival_ns: Some(BASE_NS),
                min_ingest_ts_ns: Some(BASE_NS),
                max_ingest_ts_ns: Some(BASE_NS),
            },
            unwritten: HandedArrival::untracked(),
        })
        .await
        .expect("send hand-back");
        flush_now(&h).await;
        assert_eq!(
            h.metrics.snapshot().piece_merges,
            submitted,
            "the hand-back counts no merge and no refusal"
        );
        let mut sizes: Vec<usize> = pushed
            .lock()
            .expect("hook lock")
            .iter()
            .map(Vec::len)
            .collect();
        sizes.sort_unstable();
        let mut want = vec![500; 18];
        want.extend([4_400, 4_400]);
        want.sort_unstable();
        assert_eq!(
            sizes, want,
            "the handed-back run merges as the submitted one"
        );
        h.shutdown().await;
    }

    /// Hands `writes` back to `tenant` as one columnar payload, in order with
    /// the writes already sent.
    async fn hand_back_pieces(h: &Harness, tenant: &TenantId, writes: &[Vec<NormalizedLogRecord>]) {
        let handed: Vec<ColumnarLogBatch> = writes
            .iter()
            .map(|records| ColumnarLogBatch::try_from_rows(records).expect("a piece"))
            .collect();
        h.tx.send(LogShardMsg::HandBack {
            tenant: tenant.clone(),
            payload: FlushPayload::Columnar(handed),
            acked: AckedRuns::default(),
            charges: Vec::new(),
            arrival: HandBackArrival {
                oldest_arrival_ns: Some(BASE_NS),
                min_ingest_ts_ns: Some(BASE_NS),
                max_ingest_ts_ns: Some(BASE_NS),
            },
            unwritten: HandedArrival::untracked(),
        })
        .await
        .expect("send hand-back");
    }

    /// Issue #5304: a hand-back landing on a tail run of submitted pieces
    /// starts its own run, and the next submitted piece starts another, so no
    /// counted merge takes a handed-back piece as an input. The tenant submits
    /// five coalescing writes (2,000 rows), receives five more handed back
    /// (2,000 rows, still under both marks), then submits the eleventh: had
    /// the three shared one run, the eleventh would cross the 4,096-row mark
    /// and count one merge of eleven inputs, five of them handed back.
    /// Instead no merge is made or counted and every piece reaches the writer
    /// alone.
    #[tokio::test]
    async fn a_hand_back_onto_a_submitted_run_starts_its_own_run() {
        use crate::log_metrics::PieceMergesSnapshot;
        let writes = coalesce_writes();
        let (h, pushed) = coalesce_harness(Arc::new(MemoryStore::new()), true);
        let tenant = TenantId::new("mixed");
        let mut acks = Vec::new();
        for records in &writes[..5] {
            acks.push(send_piece(&h, &tenant, records, None).await);
        }
        hand_back_pieces(&h, &tenant, &writes[5..10]).await;
        acks.push(send_piece(&h, &tenant, &writes[10], None).await);
        flush_now(&h).await;
        for rx in acks {
            rx.await.expect("ack sent").expect("the piece commits");
        }
        assert_eq!(
            h.metrics.snapshot().piece_merges,
            PieceMergesSnapshot::default(),
            "no run of submitted pieces reached a mark"
        );
        let sizes: Vec<usize> = pushed
            .lock()
            .expect("hook lock")
            .iter()
            .map(Vec::len)
            .collect();
        assert_eq!(sizes, vec![400; 11], "every piece reaches the writer alone");
        h.shutdown().await;
    }

    /// Issue #5304: a hand-back whose pieces would carry a run of submitted
    /// pieces past a mark merges among themselves instead, uncounted. The
    /// tenant submits five coalescing writes (2,000 rows), then receives the
    /// first eleven handed back (4,400 rows): the five submitted pieces stay
    /// as they are and the eleven handed-back ones merge into one 4,400-row
    /// batch, with no merge or refusal counted.
    #[tokio::test]
    async fn a_hand_back_past_a_mark_merges_only_its_own_pieces() {
        use crate::log_metrics::PieceMergesSnapshot;
        let writes = coalesce_writes();
        let (h, pushed) = coalesce_harness(Arc::new(MemoryStore::new()), true);
        let tenant = TenantId::new("mixed");
        let mut acks = Vec::new();
        for records in &writes[..5] {
            acks.push(send_piece(&h, &tenant, records, None).await);
        }
        hand_back_pieces(&h, &tenant, &writes[..11]).await;
        flush_now(&h).await;
        for rx in acks {
            rx.await.expect("ack sent").expect("the piece commits");
        }
        assert_eq!(
            h.metrics.snapshot().piece_merges,
            PieceMergesSnapshot::default(),
            "a merge of handed-back pieces is not counted"
        );
        let sizes: Vec<usize> = pushed
            .lock()
            .expect("hook lock")
            .iter()
            .map(Vec::len)
            .collect();
        assert_eq!(
            sizes,
            vec![400, 400, 400, 400, 400, 4_400],
            "the submitted pieces stay alone and the handed-back ones merge"
        );
        h.shutdown().await;
    }

    /// The row count of each batch in a columnar buffer.
    fn buffered_rows(buf: &LogTenantBuf) -> Vec<usize> {
        let BufContent::Columnar(batches) = &buf.content else {
            panic!("the buffer holds columnar batches");
        };
        batches.iter().map(|b| b.num_rows).collect()
    }

    /// Issue #5310, after a buffer holds `handed`, ten handed-back pieces of
    /// 400 rows: the next submitted piece (the first of `submitted`, the
    /// eleven coalescing pieces) joins no run with them and counts nothing,
    /// and the ten after it merge among themselves, one merge of eleven
    /// inputs.
    fn assert_hand_back_run_closed(
        buf: &mut LogTenantBuf,
        metrics: &LogIngestMetrics,
        handed: &[ColumnarLogBatch],
        submitted: Vec<ColumnarLogBatch>,
    ) {
        use crate::log_metrics::PieceMergesSnapshot;
        assert_eq!(
            buffered_rows(buf),
            vec![400; 10],
            "ten handed-back pieces, 4,000 rows, no merge among them"
        );
        assert_eq!(
            buf.est_bytes,
            handed.iter().map(est_columnar_bytes).sum::<usize>(),
            "the estimate is the sum over the ten handed-back pieces"
        );
        let mut submitted = submitted.into_iter();
        let first = submitted.next().expect("eleven pieces");
        buf.merge_columnar(first, BASE_NS, metrics)
            .expect("a piece into a columnar buffer");
        assert_eq!(
            metrics.snapshot().piece_merges,
            PieceMergesSnapshot::default(),
            "nothing counted on the next submitted piece"
        );
        assert_eq!(
            buffered_rows(buf),
            vec![400; 11],
            "the submitted piece stays alone"
        );
        for piece in submitted {
            buf.merge_columnar(piece, BASE_NS, metrics)
                .expect("a piece into a columnar buffer");
        }
        assert_eq!(
            metrics.snapshot().piece_merges,
            PieceMergesSnapshot {
                merges: 1,
                inputs: 11,
                ..PieceMergesSnapshot::default()
            },
            "one merge of the eleven submitted pieces"
        );
        let mut want = vec![400; 10];
        want.push(4_400);
        assert_eq!(
            buffered_rows(buf),
            want,
            "the handed-back pieces stay alone and the submitted ones merge"
        );
    }

    fn coalesce_pieces(n: usize) -> Vec<ColumnarLogBatch> {
        coalesce_writes()
            .iter()
            .take(n)
            .map(|records| ColumnarLogBatch::try_from_rows(records).expect("a piece"))
            .collect()
    }

    /// Issue #5310: a hand-back whose eleventh batch is refused keeps the ten
    /// merged before it in a closed run. The refusal is injected through the
    /// per-batch step, which no shipped input refuses after the conversion.
    #[test]
    fn a_hand_back_that_fails_partway_closes_its_run() {
        let metrics = LogIngestMetrics::default();
        let mut buf = LogTenantBuf::default();
        let handed = coalesce_pieces(11);
        let mut calls = 0usize;
        let refusal = buf
            .merge_hand_back_batches(handed.clone(), |buf, batch| {
                calls += 1;
                if calls == 11 {
                    return Err(MergeRefusal {
                        reason: LinesRefusedReason::StreamCollisionAcrossShapes,
                        error: LogWriteError::StreamIdCollision("injected".into()),
                    });
                }
                buf.merge_columnar_unstamped(batch, None)
            })
            .expect_err("the eleventh batch is refused");
        assert_eq!(
            refusal.reason,
            LinesRefusedReason::StreamCollisionAcrossShapes
        );
        assert_eq!(calls, 11);
        let merged = handed[..10].to_vec();
        assert_hand_back_run_closed(&mut buf, &metrics, &merged, handed);
    }

    /// Issue #5310: a hand-back whose every batch merges closes its run too.
    #[test]
    fn a_hand_back_that_succeeds_closes_its_run() {
        let metrics = LogIngestMetrics::default();
        let mut buf = LogTenantBuf::default();
        let pieces = coalesce_pieces(11);
        buf.merge_hand_back(FlushPayload::Columnar(pieces[..10].to_vec()))
            .expect("the handed-back pieces merge");
        let merged = pieces[..10].to_vec();
        assert_hand_back_run_closed(&mut buf, &metrics, &merged, pieces);
    }

    /// Issue #5285 probe: thread CPU per line of the shard buffer's merge of
    /// 500-row pieces plus the flush's encode (writer push and finish), with
    /// coalescing off and on, for 20,000 rows of ADR-2467's sparse shape at
    /// 1,000 keys and 20,000 rows of the benchmark's ingest shape. Interleaved,
    /// 7 reps, medians; thread CPU from /proc/thread-self/schedstat. Fails if
    /// coalescing's merge plus encode is above the uncoalesced figure plus 2%.
    /// Run with `--ignored --nocapture` on an optimised build.
    #[test]
    #[ignore = "timing probe for issue #5285"]
    fn coalesced_pieces_encode_cpu_probe() {
        const ROWS: usize = 20_000;
        const PIECE_ROWS: usize = 500;
        const REPS: usize = 7;

        let thread_cpu_ns = || -> u64 {
            std::fs::read_to_string("/proc/thread-self/schedstat")
                .expect("schedstat")
                .split_whitespace()
                .next()
                .and_then(|ns| ns.parse().ok())
                .expect("on-CPU nanoseconds")
        };
        let sparse = |keys: usize| -> Vec<NormalizedLogRecord> {
            (0..ROWS)
                .map(|row| {
                    let svc = format!("svc-{}", row % 100);
                    let mut r = norm_record(
                        &[("service.name", svc.as_str())],
                        "scope",
                        BASE_NS + row as i64,
                        &format!("log line {row}"),
                    );
                    let mut j = 0u64;
                    while r.attrs.len() < 10 {
                        let x = (row as u64)
                            .wrapping_mul(6_364_136_223_846_793_005)
                            .wrapping_add(j * 1_442_695_040_888_963_407);
                        let k = ((x >> 17) as usize + j as usize * (keys / 10)) % keys;
                        j += 1;
                        let name = format!("attr.{k:05}");
                        if r.attrs.iter().all(|(n, _)| *n != name) {
                            r.attrs
                                .push((name, AttrValue::Str(format!("value-{}", row % 997))));
                        }
                    }
                    r
                })
                .collect()
        };
        let sparse_1k = sparse(1_000);
        let sparse_100 = sparse(100);
        let mut blobs: HashMap<LogStreamId, Arc<[u8]>> = HashMap::new();
        let ingest: Vec<NormalizedLogRecord> = bench_corpus::ingest_shape::ingest_records(ROWS)
            .into_iter()
            .map(|rec| {
                let mut norm = from_logseg_record(rec);
                norm.stream_attrs = Arc::clone(
                    blobs
                        .entry(norm.stream_id)
                        .or_insert_with(|| Arc::clone(&norm.stream_attrs)),
                );
                norm
            })
            .collect();

        let run = |pieces: Vec<ColumnarLogBatch>, coalesce: bool| -> (u64, u64, usize, Vec<u8>) {
            let start = thread_cpu_ns();
            let mut buf = LogTenantBuf::default();
            buf.piece_tail.disabled = !coalesce;
            for piece in pieces {
                buf.merge_columnar_unstamped(piece, Some(&LogIngestMetrics::default()))
                    .expect("merge");
            }
            let merged = thread_cpu_ns();
            let BufContent::Columnar(batches) = std::mem::take(&mut buf.content) else {
                panic!("the buffer holds batches");
            };
            let pushed = batches.len();
            let mut writer = RlogWriter::new(
                flush_rlog_config(&IngestConfig::default()),
                flush_identity(),
            );
            for batch in batches {
                writer.push_columnar(batch).expect("push");
            }
            let bytes = writer.finish().expect("finish");
            let encoded = thread_cpu_ns();
            (merged - start, encoded - merged, pushed, bytes)
        };
        let per_line = |ns: u64| ns as f64 / 1e3 / ROWS as f64;
        let median = |mut v: Vec<f64>| {
            v.sort_by(f64::total_cmp);
            v[v.len() / 2]
        };
        for (shape, records) in [
            ("sparse K=1000", &sparse_1k),
            ("sparse K=100", &sparse_100),
            ("ingest shape", &ingest),
        ] {
            let pieces: Vec<ColumnarLogBatch> = records
                .chunks(PIECE_ROWS)
                .map(|c| ColumnarLogBatch::try_from_rows(c).expect("a piece"))
                .collect();
            let instances: usize = pieces.iter().map(|p| p.dyn_columns.len()).sum();
            let cells: usize = pieces
                .iter()
                .flat_map(|p| &p.dyn_columns)
                .map(|c| c.cells.len())
                .sum();
            println!(
                "{shape}: {} pieces, {instances} column instances, {:.0} cells per instance",
                pieces.len(),
                cells as f64 / instances as f64
            );
            let mut totals: [Vec<f64>; 2] = [Vec::new(), Vec::new()];
            let mut encodes: [Vec<f64>; 2] = [Vec::new(), Vec::new()];
            let mut objects: [Vec<u8>; 2] = [Vec::new(), Vec::new()];
            for rep in 0..REPS {
                for (arm, coalesce) in [(0, false), (1, true)] {
                    let (merge_ns, encode_ns, pushed, bytes) = run(pieces.clone(), coalesce);
                    println!(
                        "{shape} rep {rep} coalesce {coalesce:<5}: merge {:.3} encode {:.3} \
                         total {:.3} us/line, {pushed} batches pushed",
                        per_line(merge_ns),
                        per_line(encode_ns),
                        per_line(merge_ns + encode_ns),
                    );
                    totals[arm].push(per_line(merge_ns + encode_ns));
                    encodes[arm].push(per_line(encode_ns));
                    objects[arm] = bytes;
                }
            }
            assert!(objects[0] == objects[1], "{shape}: the same object");
            let [off, on] = totals.map(median);
            let [off_encode, on_encode] = encodes.map(median);
            println!(
                "{shape} median us/line: uncoalesced {off:.3} (encode {off_encode:.3}), \
                 coalesced {on:.3} (encode {on_encode:.3}), {:+.1}%",
                (on / off - 1.0) * 100.0
            );
            assert!(
                on <= off * 1.02,
                "{shape}: coalesced merge plus encode {on:.3} us/line above {off:.3} plus 2%"
            );
        }
    }

    /// ADR-5200 decision 1 probe: the rows a columnar log flush holds when its
    /// `est_bytes`, the write gate's `input_bytes`, is just under the gate's
    /// default inline floor, and the wall time of that flush's encode (writer
    /// push and finish, on one thread, as an inline job runs it). Records
    /// follow the logs_ingest_cpu bench's cluster shape (125 hosts by 40
    /// apps, 22 to 32 record attributes per line, a 100 to 200 byte body),
    /// buffered as 500-row pieces. "Before" charges each row its
    /// `est_record_bytes`, which the previous `est_columnar_bytes` equalled
    /// exactly; "after" charges each piece its `est_columnar_bytes`. Fails if
    /// the after encode's median is above 25 ms. Run with `--ignored
    /// --nocapture` on an optimised build.
    #[test]
    #[ignore = "timing probe for ADR-5200 decision 1"]
    fn columnar_flush_under_the_inline_floor_encode_probe() {
        const FLOOR: usize = ravel_cpu_gate::DEFAULT_WRITE_INLINE_FLOOR_BYTES as usize;
        const PIECE_ROWS: usize = 500;
        const ROWS: usize = 40_000;
        const REPS: usize = 7;
        const CONSTANTS: [&str; 48] = [
            "namespace",
            "team",
            "env",
            "tier",
            "component",
            "app_version",
            "runtime",
            "cpu_request",
            "memory_request",
            "cpu_limit",
            "memory_limit",
            "cluster",
            "region",
            "owner",
            "cost_center",
            "product",
            "release_channel",
            "deploy_strategy",
            "language",
            "framework",
            "build_id",
            "git_branch",
            "base_image",
            "log_format",
            "service_mesh",
            "ingress_class",
            "storage_class",
            "queue_name",
            "db_engine",
            "cache_backend",
            "feature_set",
            "oncall_rotation",
            "slo_tier",
            "compliance",
            "data_class",
            "partner",
            "locale",
            "timezone",
            "scheduler",
            "autoscaler",
            "network_policy",
            "secret_backend",
            "config_source",
            "tracing_backend",
            "metrics_backend",
            "alert_channel",
            "rollout_group",
            "replicas",
        ];
        const ENUMS: [(&str, &[&str]); 6] = [
            ("http_method", &["GET", "POST", "PUT", "DELETE", "PATCH"]),
            ("status_class", &["2xx", "3xx", "4xx", "5xx"]),
            ("cache_result", &["hit", "miss", "stale"]),
            ("outcome", &["success", "failure", "retry", "timeout"]),
            ("protocol", &["http1", "http2", "grpc"]),
            ("auth_method", &["token", "mtls", "anonymous"]),
        ];
        const HIGH: [&str; 6] = [
            "request_id",
            "trace_id",
            "path",
            "user_id",
            "duration_ms",
            "response_bytes",
        ];
        let mut state = 0x5200_u64;
        let mut below = |n: u64| -> u64 {
            state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            (z ^ (z >> 31)) % n
        };
        let short = |below: &mut dyn FnMut(u64) -> u64| -> String {
            (0..2 + below(15))
                .map(|_| b"abcdefghijklmnopqrstuvwxyz0123456789"[below(36) as usize] as char)
                .collect()
        };
        let hosts: Vec<(String, Vec<(String, AttrValue)>)> = (0..125)
            .map(|h| {
                let fields = ["zone", "instance_type", "os_image"]
                    .iter()
                    .map(|k| ((*k).to_string(), AttrValue::Str(short(&mut below))))
                    .collect();
                (format!("node{h:03}"), fields)
            })
            .collect();
        type Fields = Vec<(String, AttrValue)>;
        let apps: Vec<(String, Fields, Vec<usize>, Vec<usize>)> = (0..40)
            .map(|a| {
                let n = 22 + below(11) as usize;
                let k = (n + 5) / 10;
                let mut idx: Vec<usize> = (0..CONSTANTS.len()).collect();
                for i in 0..n - 2 * k {
                    idx.swap(i, i + below((CONSTANTS.len() - i) as u64) as usize);
                }
                let constants = idx[..n - 2 * k]
                    .iter()
                    .map(|&f| {
                        let v = if CONSTANTS[f] == "replicas" {
                            AttrValue::I64(1 + below(12) as i64)
                        } else {
                            AttrValue::Str(short(&mut below))
                        };
                        (CONSTANTS[f].to_string(), v)
                    })
                    .collect();
                let enums = (0..k).map(|i| (a + i) % ENUMS.len()).collect();
                let high = (0..k).map(|i| (a * 7 + i) % HIGH.len()).collect();
                (format!("app{a:02}"), constants, enums, high)
            })
            .collect();
        let records: Vec<NormalizedLogRecord> = (0..ROWS)
            .map(|row| {
                let slot = below(125 * 40) as usize;
                let (host, host_fields) = &hosts[slot / 40];
                let (app, constants, enums, high) = &apps[slot % 40];
                let body_len = 100 + below(101) as usize;
                let mut body = String::with_capacity(body_len);
                while body.len() < body_len {
                    if !body.is_empty() {
                        body.push(' ');
                    }
                    body.push_str(&short(&mut below));
                }
                body.truncate(body_len);
                let mut r = norm_record(
                    &[("host.name", host.as_str()), ("service.name", app.as_str())],
                    "",
                    BASE_NS + row as i64,
                    &body,
                );
                r.attrs = host_fields.iter().chain(constants).cloned().collect();
                for &e in enums {
                    let (key, values) = ENUMS[e];
                    let v = values[below(values.len() as u64) as usize];
                    r.attrs.push((key.into(), AttrValue::Str(v.into())));
                }
                for &h in high {
                    let v = match HIGH[h] {
                        "request_id" | "trace_id" => AttrValue::Str(format!(
                            "{:016x}{:016x}",
                            below(u64::MAX),
                            below(u64::MAX)
                        )),
                        "path" => AttrValue::Str(format!(
                            "/api/v{}/{}/{}",
                            1 + below(3),
                            short(&mut below),
                            below(100_000)
                        )),
                        "user_id" => AttrValue::Str(format!("user-{:06}", below(1_000_000))),
                        "duration_ms" => AttrValue::I64(below(30_000) as i64),
                        _ => AttrValue::I64(below(2_000_000) as i64),
                    };
                    r.attrs.push((HIGH[h].into(), v));
                }
                r
            })
            .collect();

        // The most rows whose charge stays under the floor, pieces cut every
        // PIECE_ROWS rows and the last one partial.
        let pieces_of = |rows: usize| -> Vec<ColumnarLogBatch> {
            records[..rows]
                .chunks(PIECE_ROWS)
                .map(|c| ColumnarLogBatch::try_from_rows(c).expect("a piece"))
                .collect()
        };
        let after_charge =
            |rows: usize| -> usize { pieces_of(rows).iter().map(est_columnar_bytes).sum() };
        let before_charge =
            |rows: usize| -> usize { records[..rows].iter().map(est_record_bytes).sum() };
        let under_floor = |charge: &dyn Fn(usize) -> usize| -> usize {
            let (mut lo, mut hi) = (0, ROWS);
            while lo < hi {
                let mid = (lo + hi).div_ceil(2);
                if charge(mid) < FLOOR {
                    lo = mid;
                } else {
                    hi = mid - 1;
                }
            }
            lo
        };
        let encode_ms = |rows: usize| -> f64 {
            let mut times: Vec<f64> = (0..REPS)
                .map(|_| {
                    let mut buf = LogTenantBuf::default();
                    for piece in pieces_of(rows) {
                        buf.merge_columnar_unstamped(piece, Some(&LogIngestMetrics::default()))
                            .expect("merge");
                    }
                    let BufContent::Columnar(batches) = std::mem::take(&mut buf.content) else {
                        panic!("the buffer holds batches");
                    };
                    let start = std::time::Instant::now();
                    let mut writer = RlogWriter::new(
                        flush_rlog_config(&IngestConfig::default()),
                        flush_identity(),
                    );
                    for batch in batches {
                        writer.push_columnar(batch).expect("push");
                    }
                    writer.finish().expect("finish");
                    start.elapsed().as_secs_f64() * 1e3
                })
                .collect();
            times.sort_by(f64::total_cmp);
            times[REPS / 2]
        };
        let mut figures = Vec::new();
        for (arm, charge) in [
            ("before", &before_charge as &dyn Fn(usize) -> usize),
            ("after", &after_charge),
        ] {
            let rows = under_floor(charge);
            assert!(rows < ROWS, "{arm}: {ROWS} rows stay under the floor");
            assert!(charge(rows) < FLOOR && charge(rows + 1) >= FLOOR);
            let ms = encode_ms(rows);
            println!(
                "{arm}: {rows} rows charged {} bytes (floor {FLOOR}), encode median {ms:.2} ms",
                charge(rows)
            );
            figures.push((rows, ms));
        }
        let (after_rows, after_ms) = figures[1];
        println!(
            "rows ratio after/before {:.2}",
            after_rows as f64 / figures[0].0 as f64
        );
        assert!(
            after_ms <= 25.0,
            "{after_rows} rows encode in {after_ms:.2} ms"
        );
    }

    /// A seeded four-shard router over `store` on a clock pinned at
    /// `BASE_NS`, so two of them publish the same bytes for the same writes.
    fn seeded_router(store: &Arc<dyn ObjectStoreBackend>) -> crate::LogIngestRouter {
        use crate::log_router::{FixedClock, buffer_all, overlay};
        crate::LogIngestRouter::with_rng(
            buffer_all(),
            Arc::clone(store),
            Arc::new(FixedClock(BASE_NS)),
            overlay(),
            Arc::new(ravel_commit::rng::SeededRng::new(0x5213)),
            Arc::new(crate::PendingAckBudget::new(0)),
        )
    }

    /// One buffered write through `router`: rows as rows, pieces split by the
    /// shard count the route view peeks (the config's four before any write
    /// resolved the view) and appended cell by cell.
    async fn write_shaped(
        router: &crate::LogIngestRouter,
        tenant: &TenantId,
        shape: Shape,
        records: &[NormalizedLogRecord],
    ) {
        match shape {
            Shape::Rows => router
                .write(
                    tenant.clone(),
                    records.to_vec(),
                    WriteMode::Buffered,
                    Duration::from_secs(5),
                )
                .await
                .map(drop)
                .expect("a buffered row write is accepted"),
            Shape::Columns => {
                let count = router.peek_shard_count(tenant.hash()).unwrap_or(4);
                router
                    .submit_pieces(
                        tenant.clone(),
                        count,
                        crate::log_router::appended_pieces(records, count),
                        WriteMode::Buffered,
                        Duration::from_secs(5),
                        None,
                    )
                    .await
                    .map(drop)
                    .expect("buffered pieces are accepted");
            }
        }
    }

    /// Every record stored in `store`, through each commit record's object,
    /// sorted by timestamp.
    async fn stored_records(store: &dyn ObjectStoreBackend) -> Vec<LogRecord> {
        let objects: HashMap<String, Vec<u8>> = crate::log_router::collect_objects(store)
            .await
            .into_iter()
            .collect();
        let mut out = Vec::new();
        for (key, bytes) in &objects {
            if !key.contains("/c/") {
                continue;
            }
            let commit = record::decode(bytes).expect("decode commit record");
            let data = &objects[&commit.object_key];
            let reader = RlogReader::new(data, &RlogConfig::default()).expect("open rlog");
            let (scanned, _) = reader
                .scan(&Predicate::And(Vec::new()))
                .expect("unfiltered scan");
            out.extend(scanned);
        }
        out.sort_by_key(|r| r.ts_ns);
        out
    }

    /// The shards of a four-shard set that `records` route to.
    fn shards_of(records: &[NormalizedLogRecord]) -> HashSet<u32> {
        records
            .iter()
            .map(|r| shard_for_log(&r.stream_id, 4))
            .collect()
    }

    /// ADR-5213 decision 6: buffered writes of both shapes into one tenant's
    /// buffers, driven through the router: rows, then pieces (pieces into a
    /// row buffer convert its rows), then rows again (rows into the columnar
    /// buffer that left are converted). Every line is stored, nothing is
    /// counted refused, and every object and commit record is byte for byte
    /// what the same three writes store when all are rows. One shard takes
    /// rows from all three writes, so both directions convert there, and each
    /// write also carries a record tied with that shard's first record of
    /// `a`: same stream, same timestamp. The writer's stable (stream,
    /// timestamp) sort leaves those ties in the order the flush pushes them,
    /// so the stored order `tie a`, `tie b`, `tie c` pins that the converted
    /// rows of `a` precede the pieces of `b` and the pieces precede the
    /// converted rows of `c`.
    #[tokio::test]
    async fn a_mixed_buffered_write_is_converted_and_stored() {
        let tenant = TenantId::new("acme");
        let records = crate::log_router::diverse_records();
        let (a, rest) = records.split_at(16);
        let (b, c) = rest.split_at(16);
        let both = &(&shards_of(a) & &shards_of(b)) & &shards_of(c);
        assert!(!both.is_empty(), "one shard takes rows from every write");
        let anchor = a
            .iter()
            .find(|r| both.contains(&shard_for_log(&r.stream_id, 4)))
            .expect("a record of `a` on that shard");
        let tie = |body: &str| {
            let mut rec = anchor.clone();
            rec.body = body.to_string();
            rec
        };
        let (mut a, mut b, mut c) = (a.to_vec(), b.to_vec(), c.to_vec());
        a.push(tie("tie a"));
        b.push(tie("tie b"));
        c.push(tie("tie c"));

        let all_rows: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let router = seeded_router(&all_rows);
        for part in [&a, &b, &c] {
            write_shaped(&router, &tenant, Shape::Rows, part).await;
        }
        router.flush_all().await;
        router.shutdown().await;

        let mixed: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let router = seeded_router(&mixed);
        write_shaped(&router, &tenant, Shape::Rows, &a).await;
        write_shaped(&router, &tenant, Shape::Columns, &b).await;
        write_shaped(&router, &tenant, Shape::Rows, &c).await;
        router.flush_all().await;
        let refused = router.metrics_snapshot().lines_refused_without_waiter;
        router.shutdown().await;

        assert_eq!(refused, crate::LinesRefusedSnapshot::default());
        let want = crate::log_router::collect_objects(all_rows.as_ref()).await;
        let got = crate::log_router::collect_objects(mixed.as_ref()).await;
        let stored: Vec<(i64, String)> = stored_records(mixed.as_ref())
            .await
            .into_iter()
            .map(|r| (r.ts_ns, r.body))
            .collect();
        let mut sent: Vec<(i64, String)> = [a, b, c]
            .concat()
            .into_iter()
            .map(|r| (r.ts_ns, r.body))
            .collect();
        sent.sort_by_key(|(ts, _)| *ts);
        assert_eq!(stored, sent, "every line is stored");
        let ties: Vec<&str> = stored
            .iter()
            .filter(|(_, body)| body.starts_with("tie "))
            .map(|(_, body)| body.as_str())
            .collect();
        assert_eq!(ties, ["tie a", "tie b", "tie c"]);
        crate::log_router::assert_same_objects(&want, &got);
    }

    /// `records` with the first one's stream id carried under another
    /// `stream_attrs` blob, for a conflict with those records.
    fn colliding_with(records: &[NormalizedLogRecord], ts_ns: i64) -> NormalizedLogRecord {
        let mut collider = records[0].clone();
        collider.stream_attrs = b"another blob".to_vec().into();
        collider.ts_ns = ts_ns;
        collider.body = "collider".to_string();
        collider
    }

    /// ADR-5213 decision 6: a buffered write whose stream blob differs from
    /// the other shape's already buffered for the same stream id is refused,
    /// in both directions. With no waiter to answer, its lines are counted
    /// under `stream_collision_across_shapes` on the router's metrics
    /// surface, by exactly the refused write's line count, and the buffered
    /// side is untouched: the flush stores exactly the first write's records,
    /// the bytes a run without the refused write stores.
    #[tokio::test]
    async fn a_buffered_cross_shape_stream_conflict_is_refused_and_counted() {
        let tenant = TenantId::new("acme");
        let records = crate::log_router::diverse_records();
        let (seed, later) = records.split_at(16);
        // The collider and every later record on its shard: one shard's
        // write, so the refusal is the whole write's.
        let shard = shard_for_log(&seed[0].stream_id, 4);
        let mut refused = vec![colliding_with(seed, 5_000)];
        refused.extend(
            later
                .iter()
                .filter(|r| shard_for_log(&r.stream_id, 4) == shard)
                .cloned(),
        );
        assert!(refused.len() > 2, "{}", refused.len());
        assert_eq!(shards_of(&refused), HashSet::from([shard]));
        for (first, second) in [(Shape::Rows, Shape::Columns), (Shape::Columns, Shape::Rows)] {
            let alone: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
            let router = seeded_router(&alone);
            write_shaped(&router, &tenant, first, seed).await;
            router.flush_all().await;
            router.shutdown().await;

            let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
            let router = seeded_router(&store);
            write_shaped(&router, &tenant, first, seed).await;
            write_shaped(&router, &tenant, second, &refused).await;
            router.flush_all().await;
            let after = router.metrics_snapshot().lines_refused_without_waiter;
            router.shutdown().await;

            assert_eq!(
                after.get(LinesRefusedReason::StreamCollisionAcrossShapes),
                refused.len() as u64,
                "{first:?} then {second:?}"
            );
            assert_eq!(
                after.total(),
                refused.len() as u64,
                "{first:?} then {second:?}"
            );
            crate::log_router::assert_same_objects(
                &crate::log_router::collect_objects(alone.as_ref()).await,
                &crate::log_router::collect_objects(store.as_ref()).await,
            );
        }
    }

    /// ADR-5213's row-side check clarification: a buffered write whose
    /// conversion meets two blobs for one stream id within the rows is
    /// refused, in both directions, and counted under
    /// `stream_collision_within_rows`. Rows into a columnar buffer: the
    /// incoming rows carry the conflict, so they are refused and the pieces
    /// buffered before them are stored alone. Pieces into a row buffer: the
    /// buffered rows carry it, so the pieces are refused, and the rows stay
    /// buffered, where their own flush refuses them as before this change.
    #[tokio::test]
    async fn a_buffered_within_rows_stream_conflict_is_refused_and_counted() {
        let tenant = TenantId::new("acme");
        let records = crate::log_router::diverse_records();
        let shard = shard_for_log(&records[0].stream_id, 4);
        let on_shard: Vec<NormalizedLogRecord> = records
            .iter()
            .filter(|r| shard_for_log(&r.stream_id, 4) == shard)
            .cloned()
            .collect();
        assert!(on_shard.len() >= 4, "{}", on_shard.len());
        let (pieces, rows) = on_shard.split_at(on_shard.len() / 2);
        let mut conflicted = rows.to_vec();
        conflicted.push(colliding_with(rows, 6_000));

        // Rows into a columnar buffer.
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let router = seeded_router(&store);
        write_shaped(&router, &tenant, Shape::Columns, pieces).await;
        write_shaped(&router, &tenant, Shape::Rows, &conflicted).await;
        router.flush_all().await;
        let counted = router.metrics_snapshot().lines_refused_without_waiter;
        router.shutdown().await;
        assert_eq!(
            counted.get(LinesRefusedReason::StreamCollisionWithinRows),
            conflicted.len() as u64
        );
        assert_eq!(counted.total(), conflicted.len() as u64);
        let stored: Vec<i64> = stored_records(store.as_ref())
            .await
            .iter()
            .map(|r| r.ts_ns)
            .collect();
        let want: Vec<i64> = pieces.iter().map(|r| r.ts_ns).collect();
        assert_eq!(stored, want, "the pieces alone are stored");

        // Pieces into a row buffer.
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let router = seeded_router(&store);
        write_shaped(&router, &tenant, Shape::Rows, &conflicted).await;
        write_shaped(&router, &tenant, Shape::Columns, pieces).await;
        router.flush_all().await;
        let flushed = router.metrics_snapshot();
        router.shutdown().await;
        let counted = flushed.lines_refused_without_waiter;
        assert_eq!(
            counted.get(LinesRefusedReason::StreamCollisionWithinRows),
            pieces.len() as u64
        );
        assert_eq!(
            counted.total(),
            pieces.len() as u64,
            "the rows' own flush refusal is a flush failure, not counted here"
        );
        assert_eq!(
            flushed.stream_id_collisions, 1,
            "the row flush refuses the rows"
        );
        assert!(stored_records(store.as_ref()).await.is_empty());
    }

    /// A handed-back batch whose stream blob conflicts with the receiving
    /// buffer's rows cannot merge: there is no waiter (the sending shard
    /// answered them), so its lines are counted under the refusal's reason,
    /// and the receiving buffer's rows are stored as they were.
    #[tokio::test]
    async fn a_refused_hand_back_is_counted() {
        let h = Harness::spawn(no_size_flush(Duration::from_secs(3600)));
        let tenant = TenantId::new("acme");
        let rows = shared_stream_records();
        let (a1, r1) = oneshot::channel();
        send_shaped(&h, &tenant, Shape::Rows, rows.clone(), Some(a1)).await;
        let handed = ColumnarLogBatch::try_from_rows(&[
            colliding_with(&rows, 5_000),
            norm_record(&[("service.name", "svc-c")], "scope", 5_100, "c1"),
        ])
        .expect("two rows convert");
        h.tx.send(LogShardMsg::HandBack {
            tenant: tenant.clone(),
            payload: FlushPayload::Columnar(vec![handed]),
            acked: AckedRuns::default(),
            charges: Vec::new(),
            arrival: HandBackArrival {
                oldest_arrival_ns: Some(BASE_NS),
                min_ingest_ts_ns: Some(BASE_NS),
                max_ingest_ts_ns: Some(BASE_NS),
            },
            unwritten: HandedArrival::untracked(),
        })
        .await
        .expect("send hand-back");
        let (done, flushed) = oneshot::channel();
        h.tx.send(LogShardMsg::FlushNow { done })
            .await
            .expect("send flush");
        flushed.await.expect("flush done");
        let token = r1.await.expect("ack sent").expect("the rows commit");
        let counted = h.metrics.snapshot().lines_refused_without_waiter;
        assert_eq!(
            counted.get(LinesRefusedReason::StreamCollisionAcrossShapes),
            2
        );
        assert_eq!(counted.total(), 2);
        let (_, scanned) = read_back(h.store.as_ref(), &tenant.hash(), &token).await;
        let mut bodies: Vec<&str> = scanned.iter().map(|r| r.body.as_str()).collect();
        bodies.sort_unstable();
        assert_eq!(bodies, ["a1", "a2", "b1", "b2"]);
        h.shutdown().await;
    }

    /// A columnar buffer round-trips through the flush to a readable RLOG object
    /// exactly as the row path does: same commit-record fields and the same
    /// scanned records. Proves `run_flush`'s columnar arm (push_columnar +
    /// commit_stats) is wired, not just that it compiles.
    #[tokio::test]
    async fn columnar_size_flush_round_trips_to_a_readable_rlog_object() {
        let h = Harness::spawn(flush_on_first());
        let tenant = TenantId::new("acme");
        let records = [
            to_logseg_record(norm_record(
                &[("service.name", "api")],
                "scope",
                1_000,
                "first",
            )),
            to_logseg_record(norm_record(
                &[("service.name", "api")],
                "scope",
                2_000,
                "second",
            )),
        ];
        let batch = ColumnarLogBatch::from_records(&records);

        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(LogShardMsg::WriteColumnar {
            arrival: false,
            tenant: tenant.clone(),
            batch: Box::new(batch),
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send columnar write");
        let token = ack_rx
            .await
            .expect("ack sender not dropped")
            .expect("strict columnar write commits");

        let (rec, scanned) = read_back(h.store.as_ref(), &tenant.hash(), &token).await;
        assert_eq!(rec.sample_count, 2, "both rows in one RLOG object");
        assert_eq!(rec.series_count, 1, "both rows share one stream");
        assert_eq!(scanned.len(), 2, "every row reads back");

        let snap = h.metrics.snapshot();
        assert_eq!(snap.flushes_by_size, 1);
        assert_eq!(snap.acks_ok, 1);
        assert_eq!(snap.stream_id_collisions, 0);
        h.shutdown().await;
    }

    /// A malformed columnar batch is refused at push with its own error and
    /// maps to `SegmentBuild`, not `StreamIdCollision`: the collision counter
    /// stays at zero and the generic input-rejected counter moves once.
    #[tokio::test]
    async fn malformed_columnar_batch_flushes_to_segment_build_not_collision() {
        let h = Harness::spawn(flush_on_first());
        let tenant = TenantId::new("acme");
        let mut batch = ColumnarLogBatch::from_records(&[to_logseg_record(norm_record(
            &[("service.name", "api")],
            "scope",
            1_000,
            "first",
        ))]);
        // A surplus blob keeps every `stream_refs` value in range, which the
        // byte estimate at write time indexes without a check.
        batch.stream_attrs.push(b"surplus".to_vec());

        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(LogShardMsg::WriteColumnar {
            arrival: false,
            tenant,
            batch: Box::new(batch),
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send columnar write");
        let err = ack_rx
            .await
            .expect("ack sender not dropped")
            .expect_err("a malformed batch fails the flush");
        assert!(
            matches!(&err, LogWriteError::SegmentBuild(msg) if msg.contains("malformed columnar batch")),
            "MalformedColumnarBatch must map to SegmentBuild, got {err:?}"
        );
        let snap = h.metrics.snapshot();
        assert_eq!(snap.stream_id_collisions, 0);
        assert_eq!(snap.abandoned_input_rejected, 1);
        h.shutdown().await;
    }

    /// One log shard actor (index 3) whose scan-set check and hand-back target
    /// the test scripts, the log counterpart of `crate::shard`'s
    /// `HandBackRig`. The clock never advances, so only the test's
    /// `FlushNow`/`Shutdown` messages flush.
    struct HandBackRig {
        tx: mpsc::Sender<LogShardMsg>,
        scope: Arc<crate::generation::ScriptedScope<LogShardMsg>>,
        metrics: Arc<LogIngestMetrics>,
        store: Arc<dyn ObjectStoreBackend>,
        budget: Arc<IngestByteBudget>,
        clock: Arc<TestClock>,
        task: JoinHandle<()>,
    }

    const HAND_BACK: ScanCheck = ScanCheck::HandBack {
        scan_count: 3,
        target_count: 2,
        reason: HandBackReason::RetiredIndex,
    };

    /// The same two-shard target, for an hour another generation owns.
    const MISMATCH: ScanCheck = ScanCheck::HandBack {
        scan_count: 4,
        target_count: 2,
        reason: HandBackReason::GenerationMismatch,
    };

    /// See `crate::shard`'s `ticking_config`.
    fn ticking_config() -> IngestConfig {
        IngestConfig {
            shard_count: 4,
            max_flush_delay: Duration::from_millis(50),
            max_flush_delay_idle: Duration::from_millis(50),
            flush_tick: Duration::from_millis(10),
            ..IngestConfig::default()
        }
    }

    /// A hand-back target whose two-slot mailbox is already full.
    fn full_target() -> (mpsc::Sender<LogShardMsg>, mpsc::Receiver<LogShardMsg>) {
        let (tx, rx) = mpsc::channel(2);
        fill(&tx);
        (tx, rx)
    }

    fn fill(tx: &mpsc::Sender<LogShardMsg>) {
        while tx
            .try_send(LogShardMsg::FlushNow {
                done: oneshot::channel().0,
            })
            .is_ok()
        {}
    }

    /// Advances the clock one 10 ms tick at a time, yielding after each,
    /// until `probe` holds or 400 ticks pass.
    async fn tick_until(clock: &TestClock, mut probe: impl FnMut() -> bool) -> bool {
        for _ in 0..400 {
            if probe() {
                return true;
            }
            clock.advance_ns(10_000_000);
            for _ in 0..20 {
                tokio::task::yield_now().await;
            }
        }
        probe()
    }

    /// Yields, without moving the clock, until `probe` holds or the budget
    /// runs out.
    async fn yields_until(mut probe: impl FnMut() -> bool) -> bool {
        for _ in 0..10_000 {
            if probe() {
                return true;
            }
            tokio::task::yield_now().await;
        }
        probe()
    }

    impl HandBackRig {
        fn new(target: Option<mpsc::Sender<LogShardMsg>>) -> Self {
            let config = IngestConfig {
                shard_count: 4,
                ..IngestConfig::default()
            };
            Self::with(HAND_BACK, target, config)
        }

        fn with(
            verdict: ScanCheck,
            target: Option<mpsc::Sender<LogShardMsg>>,
            config: IngestConfig,
        ) -> Self {
            let (rig, start) = Self::parked(verdict, target, config);
            start.send(()).expect("actor task waits for its start");
            rig
        }

        /// See `crate::shard`'s `HandBackRig::parked`.
        fn parked(
            verdict: ScanCheck,
            target: Option<mpsc::Sender<LogShardMsg>>,
            config: IngestConfig,
        ) -> (Self, oneshot::Sender<()>) {
            let scope = crate::generation::ScriptedScope::new(verdict, target);
            let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
            let metrics = Arc::new(LogIngestMetrics::default());
            let clock = TestClock::new(BASE_NS);
            scope.set_clock(clock.clone());
            let (tx, rx) = mpsc::channel(64);
            let actor = Self::actor(
                config,
                scope.clone(),
                Arc::clone(&store),
                Arc::clone(&metrics),
                clock.clone(),
                rx,
            );
            let (start, started) = oneshot::channel::<()>();
            let rig = HandBackRig {
                tx,
                scope,
                metrics,
                store,
                budget: IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(1 << 30)),
                clock,
                task: tokio::spawn(async move {
                    if started.await.is_ok() {
                        actor.run().await;
                    }
                }),
            };
            (rig, start)
        }

        /// The shard-3 actor a rig runs.
        fn actor(
            config: IngestConfig,
            scope: Arc<crate::generation::ScriptedScope<LogShardMsg>>,
            store: Arc<dyn ObjectStoreBackend>,
            metrics: Arc<LogIngestMetrics>,
            clock: Arc<TestClock>,
            rx: mpsc::Receiver<LogShardMsg>,
        ) -> LogShardActor {
            LogShardActor::new(
                3,
                Uuid::new_v4(),
                1,
                store,
                clock,
                Arc::new(ravel_commit::rng::SystemRng),
                config,
                metrics,
                rx,
                Arc::new(IndexedFieldsOverlay::new(Arc::new(
                    crate::log_router::NoIndexedFields,
                ))),
                BufferBudgetCeiling::unlimited(),
                DeferralCapFlag::new(config.flush_deferral_cap_ns()),
                scope,
                WriteGateSlot::default(),
                #[cfg(feature = "stage-timing")]
                Arc::new(LogStageTimings::new()),
            )
        }

        /// An actor over `config` that never runs, for a test that calls its
        /// methods directly.
        fn idle_actor(config: IngestConfig) -> LogShardActor {
            Self::actor(
                config,
                crate::generation::ScriptedScope::new(ScanCheck::InScanSet, None),
                Arc::new(MemoryStore::new()),
                Arc::new(LogIngestMetrics::default()),
                TestClock::new(BASE_NS),
                mpsc::channel(1).1,
            )
        }

        /// Commit records written under this rig's shard index, 3.
        async fn own_commits(&self) -> usize {
            list_all(self.store.as_ref(), "t/")
                .await
                .expect("list")
                .into_iter()
                .filter(|o| o.key.contains("/c/0003/"))
                .count()
        }

        /// Records across the commit records written under shard index 3.
        async fn own_records(&self) -> u64 {
            let mut records = 0;
            for object in list_all(self.store.as_ref(), "t/").await.expect("list") {
                if object.key.contains("/c/0003/") {
                    let bytes = self
                        .store
                        .get(&object.key, GetRange::Full)
                        .await
                        .expect("get commit record")
                        .data;
                    records += record::decode(&bytes).expect("decode").sample_count;
                }
            }
            records
        }

        /// Buffers six records of tenant `acme` on six streams, under one
        /// charge of `bytes`.
        async fn write(&self, bytes: u64) -> Arc<IngestByteCharge> {
            self.write_acked(bytes, None).await
        }

        /// [`Self::write`] with a strict waiter, answered on the returned
        /// receiver.
        async fn write_strict(
            &self,
            bytes: u64,
        ) -> (
            Arc<IngestByteCharge>,
            oneshot::Receiver<Result<CommitToken, LogWriteError>>,
        ) {
            let (ack, answer) = oneshot::channel();
            (self.write_acked(bytes, Some(ack)).await, answer)
        }

        async fn write_acked(&self, bytes: u64, ack: Option<LogAck>) -> Arc<IngestByteCharge> {
            self.write_as("acme", bytes, ack).await
        }

        /// Buffers the six records for `tenant`, under one charge of `bytes`.
        async fn write_tenant(&self, tenant: &str, bytes: u64) -> Arc<IngestByteCharge> {
            self.write_as(tenant, bytes, None).await
        }

        async fn write_as(
            &self,
            tenant: &str,
            bytes: u64,
            ack: Option<LogAck>,
        ) -> Arc<IngestByteCharge> {
            let charge = Arc::new(self.budget.try_charge(bytes).expect("charge"));
            self.tx
                .send(LogShardMsg::Write {
                    arrival: false,
                    tenant: TenantId::new(tenant),
                    records: Self::six_records().into(),
                    ack,
                    charge: Some(Arc::clone(&charge)),
                })
                .await
                .expect("send write");
            charge
        }

        /// Six records on six streams, which split across a two-shard set.
        fn six_records() -> Vec<NormalizedLogRecord> {
            let records: Vec<NormalizedLogRecord> = (0..6)
                .map(|i| {
                    norm_record(
                        &[("service.name", &format!("svc-{i}"))],
                        "scope",
                        1_000,
                        "x",
                    )
                })
                .collect();
            let targets: HashSet<u32> = records
                .iter()
                .map(|r| shard_for_log(&r.stream_id, 2))
                .collect();
            assert_eq!(targets.len(), 2, "the records split across both targets");
            records
        }

        async fn flush_now(&self) {
            let (done, wait) = oneshot::channel();
            self.tx
                .send(LogShardMsg::FlushNow { done })
                .await
                .expect("send FlushNow");
            wait.await.expect("FlushNow answered");
        }

        /// Hands the buffer to a live test-owned target and returns every
        /// record and charge the actor sends it.
        async fn drain_to_live_target(&self) -> (usize, Vec<Arc<IngestByteCharge>>) {
            let (target, mut inbox) = mpsc::channel(16);
            self.scope.set(HAND_BACK, Some(target));
            self.flush_now().await;
            let (mut records, mut charges) = (0, Vec::new());
            while let Ok(msg) = inbox.try_recv() {
                if let LogShardMsg::HandBack {
                    payload,
                    charges: c,
                    ..
                } = msg
                {
                    records += match payload {
                        FlushPayload::Rows(rows) => rows.len(),
                        FlushPayload::Columnar(batches) => batches.iter().map(|b| b.num_rows).sum(),
                    };
                    charges.extend(c);
                }
            }
            (records, charges)
        }
    }

    /// The log counterpart of `crate::shard`'s
    /// `a_target_closed_after_the_liveness_check_returns_the_rows`.
    ///
    /// Guard: the `rest.absorb(..)` call in `hand_back`'s failed-send branch.
    #[tokio::test]
    async fn a_target_closed_after_the_liveness_check_returns_the_records() {
        let (closed, inbox) = mpsc::channel(16);
        drop(inbox);
        let rig = HandBackRig::new(Some(closed));
        let charge = rig.write(4_096).await;
        let charge_ptr = Arc::as_ptr(&charge);
        drop(charge);

        rig.flush_now().await;
        let snap = rig.metrics.snapshot();
        assert_eq!(
            rig.budget.in_flight_bytes(),
            4_096,
            "the charge is still held"
        );
        assert_eq!(snap.hand_back_failures, 1);
        assert_eq!(snap.rerouted_flushes, 0);

        let (records, charges) = rig.drain_to_live_target().await;
        assert_eq!(records, 6, "every record stayed in the source buffer");
        assert_eq!(charges.len(), 2, "one clone per target message");
        assert!(
            charges
                .iter()
                .all(|c| std::ptr::eq(Arc::as_ptr(c), charge_ptr))
        );
        drop(charges);
        assert_eq!(rig.budget.in_flight_bytes(), 0);
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// A dead or condemned target keeps the whole buffer, counted once.
    ///
    /// Guard: `self.tenants.insert(tenant, buf)` in the `else if enforced`
    /// branch of `flush_tenant`'s hand-back arm.
    #[tokio::test]
    async fn a_dead_target_keeps_the_whole_source_buffer() {
        let rig = HandBackRig::new(None);
        drop(rig.write(4_096).await);

        rig.flush_now().await;
        rig.flush_now().await;
        assert_eq!(rig.metrics.snapshot().hand_back_failures, 1);
        assert_eq!(rig.budget.in_flight_bytes(), 4_096);
        let (records, charges) = rig.drain_to_live_target().await;
        assert_eq!(records, 6);
        drop(charges);
        assert!(
            list_all(rig.store.as_ref(), "t/")
                .await
                .expect("list")
                .is_empty()
        );
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// A teardown whose hand-back target is not live writes in place and
    /// counts it.
    ///
    /// Guard: `self.metrics.record_teardown_unscanned_write()` in the last
    /// branch of `flush_tenant`'s hand-back arm, and the `buf` it falls
    /// through with.
    #[tokio::test]
    async fn a_teardown_with_a_dead_target_writes_in_place_and_counts_it() {
        let rig = HandBackRig::new(None);
        drop(rig.write(4_096).await);

        let (done, wait) = oneshot::channel();
        rig.tx
            .send(LogShardMsg::Shutdown { done })
            .await
            .expect("send Shutdown");
        wait.await.expect("Shutdown answered");
        let snap = rig.metrics.snapshot();
        assert_eq!(snap.teardown_unscanned_writes, 1);
        assert_eq!(snap.flush_all_residue_tenants, 0);
        assert_eq!(rig.budget.in_flight_bytes(), 0);
        let commits: Vec<String> = list_all(rig.store.as_ref(), "t/")
            .await
            .expect("list")
            .into_iter()
            .map(|o| o.key)
            .filter(|k| k.contains("/c/0003/"))
            .collect();
        assert_eq!(commits.len(), 1, "one commit under shard 3, {commits:?}");
        rig.task.await.expect("actor ends");
    }

    /// The log counterpart of `crate::shard`'s
    /// `a_full_upward_mailbox_is_retried_until_the_deferral_cap`.
    ///
    /// Guards: the `mismatch_retry_spent(..)` arm of `flush_tenant` and its
    /// waiter strip, and the `rest.absorb(..)` call in `hand_back`.
    #[tokio::test]
    async fn a_full_upward_mailbox_is_retried_until_the_deferral_cap() {
        let config = ticking_config();
        let (target, mut inbox) = full_target();
        let rig = HandBackRig::with(MISMATCH, Some(target.clone()), config);
        rig.scope.set_wait(false);
        drop(rig.write(4_096).await);

        assert!(
            tick_until(&rig.clock, || rig.metrics.snapshot().hand_back_failures
                == 1)
            .await,
            "the age trigger tries the hand-back"
        );
        let snap = rig.metrics.snapshot();
        assert_eq!(
            rig.budget.in_flight_bytes(),
            4_096,
            "the records and their charge are back in the source buffer"
        );
        assert_eq!(snap.rerouted_flushes, 0);
        assert_eq!(snap.generation_mismatch_written_in_place, 0);

        while inbox.try_recv().is_ok() {}
        assert!(
            tick_until(&rig.clock, || rig.metrics.snapshot().rerouted_flushes == 1).await,
            "a later trigger with room hands the records over"
        );
        let (mut records, mut charges) = (0, Vec::new());
        while let Ok(msg) = inbox.try_recv() {
            if let LogShardMsg::HandBack {
                payload,
                charges: c,
                ..
            } = msg
            {
                records += match payload {
                    FlushPayload::Rows(rows) => rows.len(),
                    FlushPayload::Columnar(batches) => batches.iter().map(|b| b.num_rows).sum(),
                };
                charges.extend(c);
            }
        }
        assert_eq!(records, 6, "every record is handed over");
        assert_eq!(
            rig.metrics.snapshot().rerouted_flushes_generation_mismatch,
            1
        );
        drop(charges);
        assert_eq!(rig.budget.in_flight_bytes(), 0);

        fill(&target);
        drop(rig.write(4_096).await);
        assert!(
            tick_until(&rig.clock, || rig.metrics.snapshot().hand_back_failures
                == 2)
            .await,
            "the second buffer's hand-back fails on the full mailbox"
        );
        let cap_ns = config.flush_deferral_cap_ns();
        rig.clock.advance_ns(cap_ns - 1);
        assert!(!yields_until(|| rig.budget.in_flight_bytes() == 0).await);
        assert_eq!(
            rig.metrics.snapshot().generation_mismatch_written_in_place,
            0,
            "retried, not written, short of the cap"
        );
        // A strict write joining after that retry is still attached when the
        // cap is reached.
        let (charge, answer) = rig.write_strict(4_096).await;
        drop(charge);
        // Before the clock moves, or the tick can win the actor's select and
        // write the buffer before the strict write joins it.
        assert!(
            yields_until(|| rig.tx.capacity() == rig.tx.max_capacity()).await,
            "the actor takes the strict write"
        );
        assert!(
            tick_until(&rig.clock, || rig.budget.in_flight_bytes() == 0).await,
            "written once the deferral reaches the cap"
        );
        for _ in 0..5 {
            rig.clock.advance_ns(10_000_000);
            yields_until(|| false).await;
        }
        let snap = rig.metrics.snapshot();
        assert_eq!(snap.generation_mismatch_written_in_place, 1);
        assert_eq!(snap.rerouted_flushes, 1);
        assert_eq!(rig.own_commits().await, 1, "written under shard 3");
        match answer.await.expect("waiter answered") {
            Err(LogWriteError::Abandoned(msg)) => assert_eq!(
                msg, DEFERRAL_CAP_ABANDONED,
                "not acknowledged from a flush at the cap"
            ),
            other => panic!("expected the deferral-cap Abandoned, got {other:?}"),
        }
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The log counterpart of `crate::shard`'s
    /// `a_drain_with_a_full_upward_target_answers_with_nothing_buffered`.
    ///
    /// Guard: the `DrainIntent::Retryable` last pass in `flush_all`.
    #[tokio::test]
    async fn a_drain_with_a_full_upward_target_answers_with_nothing_buffered() {
        let config = IngestConfig {
            shard_count: 4,
            ..IngestConfig::default()
        };
        let (target, _inbox) = full_target();
        let rig = HandBackRig::with(MISMATCH, Some(target), config);
        rig.scope.set_wait(false);
        drop(rig.write(4_096).await);

        rig.flush_now().await;
        let snap = rig.metrics.snapshot();
        assert_eq!(
            rig.budget.in_flight_bytes(),
            0,
            "nothing is left buffered when the drain answers"
        );
        assert_eq!(snap.generation_mismatch_written_in_place, 1);
        assert_eq!(snap.rerouted_flushes, 0);
        assert_eq!(rig.own_commits().await, 1, "written under shard 3");
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// See `crate::shard`'s `first_mismatch_flush`.
    async fn first_mismatch_flush(
        rig: &HandBackRig,
    ) -> crate::log_metrics::LogIngestMetricsSnapshot {
        assert!(
            tick_until(&rig.clock, || {
                let snap = rig.metrics.snapshot();
                snap.generation_mismatch_written_in_place + snap.hand_back_failures > 0
            })
            .await,
            "the age trigger opens the flush"
        );
        for _ in 0..5 {
            rig.clock.advance_ns(10_000_000);
            yields_until(|| false).await;
        }
        rig.metrics.snapshot()
    }

    /// The log counterpart of `crate::shard`'s
    /// `a_strict_waiter_on_a_spent_stale_view_hold_is_abandoned`.
    #[tokio::test]
    async fn a_strict_waiter_on_a_spent_stale_view_hold_is_abandoned() {
        let config = IngestConfig {
            shard_count: 4,
            max_flush_lifetime: Duration::from_secs(60),
            ..IngestConfig::default()
        };
        let rig = HandBackRig::with(ScanCheck::Unknown, None, config);
        let (charge, mut answer) = rig.write_strict(4_096).await;
        drop(charge);
        rig.flush_now().await;
        rig.clock.advance_ns(60_000_000_000 - 1);
        rig.flush_now().await;
        assert!(
            matches!(answer.try_recv(), Err(oneshot::error::TryRecvError::Empty)),
            "held one nanosecond inside the bound"
        );
        assert_eq!(rig.budget.in_flight_bytes(), 4_096);

        rig.clock.advance_ns(1);
        rig.flush_now().await;
        match answer.try_recv() {
            Ok(Err(LogWriteError::Abandoned(msg))) => assert_eq!(msg, STALE_VIEW_ABANDONED),
            other => panic!("expected the stale-view Abandoned, got {other:?}"),
        }
        let snap = rig.metrics.snapshot();
        assert_eq!(snap.abandoned_stale_provisioning, 1);
        assert_eq!(snap.stale_provisioning_flushes, 1);
        assert_eq!(rig.budget.in_flight_bytes(), 0, "the bytes are refunded");
        assert_eq!(rig.own_commits().await, 0, "nothing is written");
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// A spent stale-view hold whose provisioning read never answers does not
    /// stop the actor: twice its mailbox's capacity of `beta` writes is queued
    /// without waiting, and `beta`'s buffer is published on its age trigger
    /// while `acme`'s stays held (issue #4363).
    ///
    /// Guard: the actor only requesting the read outside a drain
    /// (`StaleViewHold::advance`), never awaiting it. Awaiting the re-read on
    /// the trigger that finds the hold spent, bounded by `max_flush_lifetime`
    /// or unbounded, parks the actor: the 65th write finds the mailbox full and `beta` is never published.
    #[tokio::test]
    async fn a_hanging_read_on_a_spent_hold_does_not_stop_the_actor() {
        let config = IngestConfig {
            max_flush_lifetime: Duration::from_secs(60),
            ..ticking_config()
        };
        let rig = HandBackRig::with(ScanCheck::Unknown, None, config);
        rig.scope.set_read(ScriptedRead::Hangs);
        drop(rig.write(4_096).await);
        assert!(
            tick_until(&rig.clock, || rig
                .metrics
                .snapshot()
                .stale_provisioning_flushes
                == 1)
            .await,
            "the age trigger holds the flush"
        );
        rig.clock.advance_ns(STALE_BOUND_NS);
        for _ in 0..200 {
            tokio::task::yield_now().await;
        }
        assert_eq!(rig.scope.reads(), 1, "the spent hold requested a read");

        rig.scope
            .set_tenant_verdict(TenantId::new("beta").hash(), ScanCheck::InScanSet);
        for i in 0..2 * rig.tx.max_capacity() {
            let sent = rig.tx.try_send(LogShardMsg::Write {
                arrival: false,
                tenant: TenantId::new("beta"),
                records: HandBackRig::six_records().into(),
                ack: None,
                charge: None,
            });
            assert!(sent.is_ok(), "write {i} found room");
            rig.clock.advance_ns(1_000_000);
            for _ in 0..20 {
                tokio::task::yield_now().await;
            }
        }
        drop(rig.write_tenant("beta", 8_192).await);
        assert!(
            tick_until(&rig.clock, || rig.budget.in_flight_bytes() == 4_096).await,
            "beta is published; acme is held"
        );
        assert_eq!(rig.metrics.snapshot().abandoned_stale_provisioning, 0);
        assert_eq!(rig.scope.reads(), 1, "the later triggers joined the read");

        let HandBackRig {
            tx, clock, task, ..
        } = rig;
        drop(tx);
        for _ in 0..10 {
            if task.is_finished() {
                break;
            }
            clock.advance_ns(STALE_BOUND_NS);
            for _ in 0..200 {
                tokio::task::yield_now().await;
            }
        }
        task.await.expect("actor ends");
    }

    /// The stale-view bound of [`stale_view_config`].
    const STALE_BOUND_NS: i64 = 60_000_000_000;

    fn stale_view_config() -> IngestConfig {
        IngestConfig {
            shard_count: 4,
            max_flush_lifetime: Duration::from_secs(60),
            ..IngestConfig::default()
        }
    }

    /// Drains the rig under an untrusted view and returns how many flushes it
    /// has dropped on a spent stale-view hold so far.
    async fn unknown_flush(rig: &HandBackRig) -> u64 {
        rig.scope.set(ScanCheck::Unknown, None);
        rig.flush_now().await;
        rig.metrics.snapshot().abandoned_stale_provisioning
    }

    /// Asserts one more bound after the hold restarted drops the buffer, and
    /// ends the rig.
    async fn assert_dropped_one_bound_later(rig: HandBackRig) {
        rig.clock.advance_ns(STALE_BOUND_NS - 1);
        assert_eq!(unknown_flush(&rig).await, 0, "inside the restarted hold");
        assert_eq!(rig.budget.in_flight_bytes(), 4_096);
        rig.clock.advance_ns(1);
        assert_eq!(unknown_flush(&rig).await, 1, "the restarted hold is spent");
        assert_eq!(rig.budget.in_flight_bytes(), 0);
        assert_eq!(rig.own_commits().await, 0);
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The log counterpart of `crate::shard`'s
    /// `a_successful_read_during_a_stale_view_hold_restarts_it`.
    #[tokio::test]
    async fn a_successful_read_during_a_stale_view_hold_restarts_it() {
        let rig = HandBackRig::with(ScanCheck::Unknown, None, stale_view_config());
        drop(rig.write(4_096).await);
        assert_eq!(unknown_flush(&rig).await, 0);
        rig.scope.set_refreshed_at(Some(BASE_NS + 1_000_000));
        rig.clock.advance_ns(2 * STALE_BOUND_NS);
        assert_eq!(unknown_flush(&rig).await, 0, "the read restarted the hold");
        assert_eq!(rig.metrics.snapshot().stale_provisioning_flushes, 1);
        assert_dropped_one_bound_later(rig).await;
    }

    /// The log counterpart of `crate::shard`'s
    /// `a_read_from_before_a_stale_view_hold_does_not_restart_it`.
    #[tokio::test]
    async fn a_read_from_before_a_stale_view_hold_does_not_restart_it() {
        let rig = HandBackRig::with(ScanCheck::Unknown, None, stale_view_config());
        rig.scope.set_refreshed_at(Some(BASE_NS - 1));
        drop(rig.write(4_096).await);
        assert_eq!(unknown_flush(&rig).await, 0);
        rig.clock.advance_ns(STALE_BOUND_NS - 1);
        assert_eq!(unknown_flush(&rig).await, 0);
        rig.clock.advance_ns(1);
        assert_eq!(unknown_flush(&rig).await, 1, "no read since the hold began");
        assert_eq!(rig.budget.in_flight_bytes(), 0);
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The log counterpart of `crate::shard`'s
    /// `assert_kept_hand_back_restarts_the_hold`.
    async fn assert_kept_hand_back_restarts_the_hold(target: Option<mpsc::Sender<LogShardMsg>>) {
        let rig = HandBackRig::with(ScanCheck::Unknown, None, stale_view_config());
        rig.scope.set_wait(false);
        drop(rig.write(4_096).await);
        assert_eq!(unknown_flush(&rig).await, 0);
        rig.scope.set(HAND_BACK, target);
        rig.clock.advance_ns(1_000_000_000);
        rig.flush_now().await;
        assert_eq!(rig.metrics.snapshot().hand_back_failures, 1);
        assert_eq!(rig.budget.in_flight_bytes(), 4_096, "the rows were kept");
        rig.clock.advance_ns(STALE_BOUND_NS - 1_000_000_000);
        assert_eq!(unknown_flush(&rig).await, 0, "the hold restarted here");
        assert_dropped_one_bound_later(rig).await;
    }

    /// The log counterpart of `crate::shard`'s
    /// `a_hand_back_to_a_dead_target_restarts_the_stale_view_hold`.
    #[tokio::test]
    async fn a_hand_back_to_a_dead_target_restarts_the_stale_view_hold() {
        assert_kept_hand_back_restarts_the_hold(None).await;
    }

    /// The log counterpart of `crate::shard`'s
    /// `a_hand_back_to_a_full_mailbox_restarts_the_stale_view_hold`.
    #[tokio::test]
    async fn a_hand_back_to_a_full_mailbox_restarts_the_stale_view_hold() {
        let (target, _inbox) = full_target();
        assert_kept_hand_back_restarts_the_hold(Some(target)).await;
    }

    /// The log counterpart of `crate::shard`'s
    /// `a_scan_set_verdict_restarts_the_stale_view_hold`.
    #[tokio::test]
    async fn a_scan_set_verdict_restarts_the_stale_view_hold() {
        let rig = HandBackRig::with(ScanCheck::Unknown, None, stale_view_config());
        rig.scope.set_floor(FloorCheck::NoView);
        drop(rig.write(4_096).await);
        assert_eq!(unknown_flush(&rig).await, 0);
        rig.scope.set(ScanCheck::InScanSet, None);
        rig.clock.advance_ns(1_000_000_000);
        rig.flush_now().await;
        assert_eq!(rig.budget.in_flight_bytes(), 4_096, "the floor held it");
        rig.clock.advance_ns(STALE_BOUND_NS - 1_000_000_000);
        assert_eq!(unknown_flush(&rig).await, 0, "the hold restarted here");
        assert_dropped_one_bound_later(rig).await;
    }

    /// The log counterpart of `crate::shard`'s
    /// `a_spent_mismatch_retry_restarts_the_stale_view_hold`.
    #[tokio::test]
    async fn a_spent_mismatch_retry_restarts_the_stale_view_hold() {
        let config = stale_view_config();
        let cap_ns = config.flush_deferral_cap_ns();
        assert!(cap_ns > STALE_BOUND_NS);
        let rig = HandBackRig::with(MISMATCH, None, config);
        rig.scope.set_wait(false);
        rig.scope.set_floor(FloorCheck::NoView);
        let (target, _inbox) = full_target();
        rig.scope.set(MISMATCH, Some(target.clone()));
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(rig.metrics.snapshot().hand_back_failures, 1);
        rig.clock.advance_ns(1_000_000_000);
        assert_eq!(unknown_flush(&rig).await, 0, "the hold begins");
        rig.clock.advance_ns(cap_ns);
        rig.scope.set(MISMATCH, Some(target));
        let in_place = rig.metrics.snapshot().generation_mismatch_written_in_place;
        rig.flush_now().await;
        assert!(rig.metrics.snapshot().generation_mismatch_written_in_place > in_place);
        assert_eq!(rig.budget.in_flight_bytes(), 4_096, "the floor held it");
        rig.clock.advance_ns(1_000_000_000);
        assert_eq!(unknown_flush(&rig).await, 0, "the hold restarted");
        assert_dropped_one_bound_later(rig).await;
    }

    /// The log counterpart of `crate::shard`'s
    /// `a_mismatch_to_a_target_not_live_at_the_check_is_written_in_place_at_once`.
    ///
    /// Guard: `target_dead` in the condition of the in-place branch of
    /// `flush_tenant`'s hand-back arm. Without it `hand_back_failures` reads
    /// 1 and nothing is written.
    #[tokio::test]
    async fn a_mismatch_to_a_target_not_live_at_the_check_is_written_in_place_at_once() {
        let rig = HandBackRig::with(MISMATCH, None, ticking_config());
        rig.scope.set_wait(false);
        let (charge, answer) = rig.write_strict(4_096).await;
        drop(charge);

        let snap = first_mismatch_flush(&rig).await;
        assert_eq!(snap.hand_back_failures, 0, "not kept for a retry");
        assert_eq!(snap.generation_mismatch_written_in_place, 1);
        assert_eq!(snap.flushes_by_age, 1, "exactly one flush");
        assert_eq!(snap.rerouted_flushes, 0);
        answer
            .await
            .expect("waiter answered")
            .expect("the in-place write acknowledges the strict waiter");
        assert!(yields_until(|| rig.budget.in_flight_bytes() == 0).await);
        assert_eq!(rig.own_commits().await, 1, "written under shard 3");
        assert_eq!(rig.own_records().await, 6, "every record, once");
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The log counterpart of `crate::shard`'s
    /// `a_mismatch_to_a_target_closed_at_the_send_is_written_in_place_at_once`.
    ///
    /// Guard: `target_dead |= refused.closed` in `hand_back`.
    #[tokio::test]
    async fn a_mismatch_to_a_target_closed_at_the_send_is_written_in_place_at_once() {
        let (closed, inbox) = mpsc::channel(16);
        drop(inbox);
        let rig = HandBackRig::with(MISMATCH, Some(closed), ticking_config());
        rig.scope.set_wait(false);
        let (charge, answer) = rig.write_strict(4_096).await;
        drop(charge);

        let snap = first_mismatch_flush(&rig).await;
        assert_eq!(snap.hand_back_failures, 0, "not kept for a retry");
        assert_eq!(snap.generation_mismatch_written_in_place, 1);
        assert_eq!(snap.flushes_by_age, 1, "exactly one flush");
        assert!(matches!(
            answer.await.expect("waiter answered"),
            Err(LogWriteError::Abandoned(_))
        ));
        assert!(yields_until(|| rig.budget.in_flight_bytes() == 0).await);
        assert_eq!(rig.own_commits().await, 1, "written under shard 3");
        assert_eq!(rig.own_records().await, 6, "every record, once");
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The log counterpart of `crate::shard`'s
    /// `a_hand_back_queued_behind_shutdown_is_written_exactly_once`.
    ///
    /// Guard: the `self.absorb_records(..)` call in `close_mailbox`. Pushing
    /// the queued `HandBack` to `unprocessed` instead drops it after the
    /// drain, and the commit count reads 0.
    #[tokio::test]
    async fn a_hand_back_queued_behind_shutdown_is_written_exactly_once() {
        let config = IngestConfig {
            shard_count: 4,
            ..IngestConfig::default()
        };
        let (rig, start) = HandBackRig::parked(ScanCheck::InScanSet, None, config);
        let charge = Arc::new(rig.budget.try_charge(4_096).expect("charge"));
        let (done, answered) = oneshot::channel();
        rig.tx
            .send(LogShardMsg::Shutdown { done })
            .await
            .expect("send Shutdown");
        rig.tx
            .send(LogShardMsg::HandBack {
                tenant: TenantId::new("acme"),
                payload: FlushPayload::Rows(HandBackRig::six_records()),
                acked: AckedRuns::default(),
                charges: vec![Arc::clone(&charge)],
                arrival: HandBackArrival {
                    oldest_arrival_ns: Some(BASE_NS),
                    min_ingest_ts_ns: Some(BASE_NS),
                    max_ingest_ts_ns: Some(BASE_NS),
                },
                unwritten: HandedArrival::untracked(),
            })
            .await
            .expect("send HandBack behind Shutdown");
        drop(charge);
        start.send(()).expect("actor task waits for its start");

        answered.await.expect("Shutdown answered");
        let snap = rig.metrics.snapshot();
        assert_eq!(snap.flush_all_residue_tenants, 0);
        assert_eq!(rig.budget.in_flight_bytes(), 0, "the charge is released");
        assert_eq!(rig.own_commits().await, 1, "one teardown write");
        assert_eq!(rig.own_records().await, 6, "every handed-back record, once");
        rig.task.await.expect("actor ends");
    }

    /// See `crate::shard`'s `HAND_BACK_WARN` and its two neighbours.
    const HAND_BACK_WARN: &str = "handing its rows to that hour's shard generation";
    const DEAD_TARGET_WARN: &str = "because a hand-back target shard is dead";
    const RETRY_SPENT_WARN: &str = "kept failing for the flush deferral cap";

    /// The log counterpart of `crate::shard`'s
    /// `a_run_of_in_place_mismatch_writes_warns_once`.
    ///
    /// Guards: `self.in_place_warnings.should_warn(..)` gating the WARN in
    /// the in-place branch of `flush_tenant`'s hand-back arm, and
    /// `self.in_place_warnings.rearm(tenant_hash)` in the `InScanSet` arm.
    #[tokio::test]
    async fn a_run_of_in_place_mismatch_writes_warns_once() {
        let warns = crate::generation::WarnCapture::default();
        let _capture = warns.install();
        let config = IngestConfig {
            shard_count: 4,
            ..IngestConfig::default()
        };
        let rig = HandBackRig::with(MISMATCH, None, config);
        for _ in 0..3 {
            drop(rig.write(4_096).await);
            rig.flush_now().await;
        }
        assert_eq!(
            rig.metrics.snapshot().generation_mismatch_written_in_place,
            3
        );
        assert_eq!(rig.own_commits().await, 3);
        assert_eq!(warns.count(DEAD_TARGET_WARN), 1, "one WARN for the run");

        rig.scope.set(ScanCheck::InScanSet, None);
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        rig.scope.set(MISMATCH, None);
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(
            rig.metrics.snapshot().generation_mismatch_written_in_place,
            4
        );
        assert_eq!(rig.own_commits().await, 5);
        assert_eq!(
            warns.count(DEAD_TARGET_WARN),
            2,
            "the in-scan flush ended the run"
        );
        assert_eq!(warns.count(HAND_BACK_WARN), 0);
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The log counterpart of `crate::shard`'s
    /// `a_run_of_retry_spent_in_place_writes_warns_once`.
    ///
    /// Guard: `self.in_place_warnings.should_warn(..)` gating the WARN in
    /// `flush_tenant`'s `mismatch_retry_spent(..)` arm.
    #[tokio::test]
    async fn a_run_of_retry_spent_in_place_writes_warns_once() {
        let warns = crate::generation::WarnCapture::default();
        let _capture = warns.install();
        let config = IngestConfig {
            shard_count: 4,
            max_flush_lifetime: Duration::from_secs(7200),
            ..IngestConfig::default()
        };
        assert_eq!(config.flush_deferral_cap_ns(), 0);
        let (target, _inbox) = full_target();
        let rig = HandBackRig::with(MISMATCH, Some(target), config);
        rig.scope.set_wait(false);
        for _ in 0..2 {
            drop(rig.write(4_096).await);
            rig.flush_now().await;
        }
        let snap = rig.metrics.snapshot();
        assert_eq!(snap.hand_back_failures, 2, "each buffer was retried once");
        assert_eq!(snap.generation_mismatch_written_in_place, 2);
        assert_eq!(warns.count(RETRY_SPENT_WARN), 1, "one WARN for the run");
        assert_eq!(warns.count(DEAD_TARGET_WARN), 0);
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The log counterpart of `crate::shard`'s
    /// `an_in_place_write_ends_a_hand_back_run`.
    ///
    /// Guard: `self.handing_back = false` under `!handed.delivered` in the
    /// in-place branch of `flush_tenant`'s hand-back arm.
    #[tokio::test]
    async fn an_in_place_write_ends_a_hand_back_run() {
        let warns = crate::generation::WarnCapture::default();
        let _capture = warns.install();
        let config = IngestConfig {
            shard_count: 4,
            ..IngestConfig::default()
        };
        let (target, _inbox) = mpsc::channel(64);
        let rig = HandBackRig::with(HAND_BACK, Some(target.clone()), config);
        for _ in 0..2 {
            drop(rig.write(4_096).await);
            rig.flush_now().await;
        }
        assert_eq!(rig.metrics.snapshot().rerouted_flushes, 2);
        assert_eq!(warns.count(HAND_BACK_WARN), 1, "one WARN for the run");

        rig.scope.set(MISMATCH, None);
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(
            rig.metrics.snapshot().generation_mismatch_written_in_place,
            1
        );
        assert_eq!(warns.count(DEAD_TARGET_WARN), 1);

        rig.scope.set(HAND_BACK, Some(target));
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(rig.metrics.snapshot().rerouted_flushes, 3);
        assert_eq!(
            warns.count(HAND_BACK_WARN),
            2,
            "the in-place write ended the run"
        );
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// See `crate::shard`'s `spent_at_once_config`.
    fn spent_at_once_config() -> IngestConfig {
        let config = IngestConfig {
            shard_count: 4,
            max_flush_lifetime: Duration::from_secs(7200),
            ..IngestConfig::default()
        };
        assert_eq!(config.flush_deferral_cap_ns(), 0);
        config
    }

    /// The log counterpart of `crate::shard`'s
    /// `in_place_mismatch_warnings_are_kept_per_tenant`.
    ///
    /// Guard: the tenant in `InPlaceWarnings::should_warn`'s key.
    #[tokio::test]
    async fn in_place_mismatch_warnings_are_kept_per_tenant() {
        let warns = crate::generation::WarnCapture::default();
        let _capture = warns.install();
        let rig = HandBackRig::with(MISMATCH, None, spent_at_once_config());
        drop(rig.write_tenant("acme", 4_096).await);
        rig.flush_now().await;
        drop(rig.write_tenant("beta", 4_096).await);
        rig.flush_now().await;
        assert_eq!(
            rig.metrics.snapshot().generation_mismatch_written_in_place,
            2
        );
        assert_eq!(warns.count(DEAD_TARGET_WARN), 2, "one WARN per tenant");
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The log counterpart of `crate::shard`'s
    /// `a_second_in_place_cause_in_the_same_hour_warns_again`.
    ///
    /// Guard: the cause in `InPlaceWarnings::should_warn`'s key.
    #[tokio::test]
    async fn a_second_in_place_cause_in_the_same_hour_warns_again() {
        let warns = crate::generation::WarnCapture::default();
        let _capture = warns.install();
        let rig = HandBackRig::with(MISMATCH, None, spent_at_once_config());
        rig.scope.set_wait(false);
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(warns.count(DEAD_TARGET_WARN), 1);

        let (target, _inbox) = full_target();
        rig.scope.set(MISMATCH, Some(target));
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        let snap = rig.metrics.snapshot();
        assert_eq!(snap.hand_back_failures, 1, "retried once");
        assert_eq!(snap.generation_mismatch_written_in_place, 2);
        assert_eq!(warns.count(RETRY_SPENT_WARN), 1, "the second cause warns");
        assert_eq!(warns.count(DEAD_TARGET_WARN), 1);
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The log counterpart of `crate::shard`'s
    /// `an_in_place_write_in_the_next_hour_warns_again`.
    ///
    /// Guard: the hour in `InPlaceWarnings::should_warn`'s comparison.
    #[tokio::test]
    async fn an_in_place_write_in_the_next_hour_warns_again() {
        let warns = crate::generation::WarnCapture::default();
        let _capture = warns.install();
        let rig = HandBackRig::with(MISMATCH, None, spent_at_once_config());
        for _ in 0..2 {
            drop(rig.write(4_096).await);
            rig.flush_now().await;
        }
        assert_eq!(warns.count(DEAD_TARGET_WARN), 1, "one WARN for the hour");

        rig.clock.advance_ns(3_600_000_000_000);
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(
            rig.metrics.snapshot().generation_mismatch_written_in_place,
            3
        );
        assert_eq!(warns.count(DEAD_TARGET_WARN), 2, "the next hour warns");
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The log counterpart of `crate::shard`'s
    /// `a_full_hand_over_ends_an_in_place_episode`.
    ///
    /// Guard: `self.in_place_warnings.rearm(tenant_hash)` where `handed.kept`
    /// is `None` in `flush_tenant`'s hand-back arm.
    #[tokio::test]
    async fn a_full_hand_over_ends_an_in_place_episode() {
        let warns = crate::generation::WarnCapture::default();
        let _capture = warns.install();
        let rig = HandBackRig::with(MISMATCH, None, spent_at_once_config());
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(warns.count(DEAD_TARGET_WARN), 1);

        let (target, _inbox) = mpsc::channel(64);
        rig.scope.set(MISMATCH, Some(target));
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(rig.metrics.snapshot().rerouted_flushes, 1);

        rig.scope.set(MISMATCH, None);
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(
            rig.metrics.snapshot().generation_mismatch_written_in_place,
            2
        );
        assert_eq!(
            warns.count(DEAD_TARGET_WARN),
            2,
            "the full hand-over ended the episode"
        );
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The log counterpart of `crate::shard`'s
    /// `a_partial_hand_over_written_in_place_stays_in_the_hand_back_run`.
    ///
    /// Guard: `if !handed.delivered` around `self.handing_back = false` in
    /// the in-place branch of `flush_tenant`'s hand-back arm.
    #[tokio::test]
    async fn a_partial_hand_over_written_in_place_stays_in_the_hand_back_run() {
        let warns = crate::generation::WarnCapture::default();
        let _capture = warns.install();
        let rig = HandBackRig::with(MISMATCH, None, spent_at_once_config());
        let (live, _inbox) = mpsc::channel(64);
        let (closed, gone) = mpsc::channel(64);
        drop(gone);
        rig.scope.set_split(MISMATCH, vec![live.clone(), closed]);
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        let snap = rig.metrics.snapshot();
        assert_eq!(snap.rerouted_flushes, 1, "one target took its records");
        assert_eq!(snap.generation_mismatch_written_in_place, 1);
        assert_eq!(warns.count(HAND_BACK_WARN), 1);
        assert_eq!(warns.count(DEAD_TARGET_WARN), 1);

        rig.scope.set(HAND_BACK, Some(live));
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(rig.metrics.snapshot().rerouted_flushes, 2);
        assert_eq!(warns.count(HAND_BACK_WARN), 1, "still one run");
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The log counterpart of `crate::shard`'s
    /// `a_retry_spent_write_ends_a_hand_back_run`.
    ///
    /// Guard: `self.handing_back = false` in `flush_tenant`'s
    /// `mismatch_retry_spent(..)` arm.
    #[tokio::test]
    async fn a_retry_spent_write_ends_a_hand_back_run() {
        let warns = crate::generation::WarnCapture::default();
        let _capture = warns.install();
        let (live, _inbox) = mpsc::channel(64);
        let rig = HandBackRig::with(HAND_BACK, Some(live.clone()), spent_at_once_config());
        rig.scope.set_wait(false);
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(warns.count(HAND_BACK_WARN), 1);

        let (full, _full_inbox) = full_target();
        rig.scope.set(MISMATCH, Some(full));
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(warns.count(RETRY_SPENT_WARN), 1);

        rig.scope.set(HAND_BACK, Some(live));
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(rig.metrics.snapshot().rerouted_flushes, 2);
        assert_eq!(
            warns.count(HAND_BACK_WARN),
            2,
            "the retry-spent write ended the run"
        );
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The log counterpart of `crate::shard`'s
    /// `a_max_flush_delay_past_i64_nanos_never_ages_a_waiting_buffer`.
    ///
    /// Guard: `duration_nanos_saturating(self.config.max_flush_delay)` in
    /// `age_threshold_ns`: cast with `as i64`, the threshold reads -1 and the
    /// buffer is flushed on the first tick.
    #[tokio::test]
    async fn a_max_flush_delay_past_i64_nanos_never_ages_a_waiting_buffer() {
        let config = IngestConfig {
            max_flush_delay: Duration::from_nanos(u64::MAX),
            ..ticking_config()
        };
        let rig = HandBackRig::with(ScanCheck::InScanSet, None, config);
        let (charge, mut answer) = rig.write_strict(4_096).await;
        drop(charge);
        assert!(
            yields_until(|| rig.tx.capacity() == rig.tx.max_capacity()).await,
            "the actor takes the strict write"
        );
        assert!(
            !tick_until(&rig.clock, || rig.metrics.snapshot().flushes_by_age > 0).await,
            "a waiting buffer is not due by age"
        );
        assert!(matches!(
            answer.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert_eq!(rig.own_commits().await, 0);
        drop(rig.tx);
        rig.task.await.expect("actor ends");

        let mut buf = LogTenantBuf::default();
        buf.push_waiter(oneshot::channel().0, 0);
        assert_eq!(
            HandBackRig::idle_actor(config).age_threshold_ns(&buf),
            (i64::MAX, FlushTrigger::Age)
        );
    }

    /// The log counterpart of `crate::shard`'s
    /// `a_max_flush_lifetime_past_i64_nanos_never_abandons_a_flush`.
    ///
    /// Guards: `duration_nanos_saturating(self.config.max_flush_lifetime)` in
    /// `flush_tenant`'s flush-open deadline: cast, `abandoned_queue_deadline`
    /// reads 1. And `duration_nanos_saturating(ctx.config.max_flush_lifetime)`
    /// at the permit grant: cast, `abandoned_retry_exhausted` reads 1.
    #[tokio::test]
    async fn a_max_flush_lifetime_past_i64_nanos_never_abandons_a_flush() {
        let config = IngestConfig {
            shard_count: 4,
            max_flush_lifetime: Duration::from_nanos(u64::MAX),
            ..IngestConfig::default()
        };
        let rig = HandBackRig::with(ScanCheck::InScanSet, None, config);
        let (charge, answer) = rig.write_strict(4_096).await;
        drop(charge);

        rig.flush_now().await;
        let snap = rig.metrics.snapshot();
        assert_eq!(snap.abandoned_queue_deadline, 0);
        assert_eq!(snap.abandoned_retry_exhausted, 0);
        answer
            .await
            .expect("waiter answered")
            .expect("the flush is written");
        assert_eq!(rig.own_commits().await, 1);
        assert_eq!(rig.own_records().await, 6, "every record, once");
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// Writes `hand_backs` into a fresh shard-0 actor with a pinned writer id,
    /// seed and clock, flushes it once, and returns every stored object.
    async fn write_hand_backs(
        hand_backs: Vec<(FlushPayload, HandBackArrival)>,
    ) -> Vec<(String, Vec<u8>)> {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let (tx, rx) = mpsc::channel(16);
        let config = IngestConfig {
            shard_count: 3,
            ..IngestConfig::default()
        };
        let actor = LogShardActor::new(
            0,
            Uuid::from_u128(0x2624),
            1,
            Arc::clone(&store),
            TestClock::new(BASE_NS),
            Arc::new(ravel_commit::rng::SeededRng::new(0x00C0_FFEE)),
            config,
            Arc::new(LogIngestMetrics::default()),
            rx,
            Arc::new(IndexedFieldsOverlay::new(Arc::new(
                crate::log_router::NoIndexedFields,
            ))),
            BufferBudgetCeiling::unlimited(),
            DeferralCapFlag::new(config.flush_deferral_cap_ns()),
            crate::generation::ScriptedScope::new(ScanCheck::InScanSet, None),
            WriteGateSlot::default(),
            #[cfg(feature = "stage-timing")]
            Arc::new(LogStageTimings::new()),
        );
        let task = tokio::spawn(actor.run());
        for (payload, arrival) in hand_backs {
            tx.send(LogShardMsg::HandBack {
                tenant: TenantId::new("acme"),
                payload,
                acked: AckedRuns::default(),
                charges: Vec::new(),
                arrival,
                unwritten: HandedArrival::untracked(),
            })
            .await
            .expect("send HandBack");
        }
        let (done, wait) = oneshot::channel();
        tx.send(LogShardMsg::Shutdown { done })
            .await
            .expect("send Shutdown");
        wait.await.expect("Shutdown answered");
        drop(tx);
        task.await.expect("actor ends");
        crate::log_router::collect_objects(store.as_ref()).await
    }

    /// A retiring shard's columnar buffer of two writes, handed back to a
    /// three-shard set and written there in one flush, stores the same objects
    /// as the cloning reference partition gives for the same writes. Each
    /// write, carrying dictionaries on Str and Bytes columns (one holding a
    /// `Map` cell), is partitioned for four shards and shard 3's part is
    /// buffered here; the hand-back re-partitions those parts for three
    /// shards, and one actor takes every target's message into one buffer.
    /// No handed-back part carries a dictionary. The reference payloads are
    /// the cloning partition applied the same two times, grouped the way
    /// `hand_back` groups them: per target, ascending, each write's part in
    /// write order.
    #[tokio::test]
    async fn a_handed_back_columnar_buffer_stores_the_same_objects_as_the_cloning_reference() {
        use crate::log_router::{
            assert_no_child_dictionaries, assert_parent_dictionaries, assert_same_objects,
            cloning_partition_reference_pre_2624, dictionary_writes,
        };
        let shard_of = |parts: Vec<(u32, ColumnarLogBatch)>, shard: u32| {
            parts
                .into_iter()
                .find(|(s, _)| *s == shard)
                .map(|(_, part)| part)
                .expect("the shard receives rows")
        };
        let writes = dictionary_writes();
        for write in &writes {
            assert_parent_dictionaries(write, &["svc", "raw", "blob"], "blob");
        }

        let rig = HandBackRig::new(None);
        let (target, mut inbox) = mpsc::channel(16);
        // Every stream on shard 3 of 4 is on shard 1 of 2, so a two-shard
        // target set would not split the part; three shards do.
        let to_three = ScanCheck::HandBack {
            scan_count: 3,
            target_count: 3,
            reason: HandBackReason::RetiredIndex,
        };
        rig.scope.set(to_three, Some(target));
        for write in &writes {
            rig.tx
                .send(LogShardMsg::WriteColumnar {
                    arrival: false,
                    tenant: TenantId::new("acme"),
                    batch: Box::new(shard_of(
                        partition_columnar(write.clone(), 4).expect("a valid batch partitions"),
                        3,
                    )),
                    ack: None,
                    charge: None,
                })
                .await
                .expect("send columnar write");
        }
        rig.flush_now().await;
        assert_eq!(rig.metrics.snapshot().rerouted_flushes, 1, "one hand-back");
        let mut moved = Vec::new();
        while let Ok(msg) = inbox.try_recv() {
            if let LogShardMsg::HandBack {
                payload, arrival, ..
            } = msg
            {
                moved.push((payload, arrival));
            }
        }

        let mut reference: Vec<(u32, Vec<ColumnarLogBatch>)> = Vec::new();
        for write in &writes {
            let part = shard_of(cloning_partition_reference_pre_2624(write, 4), 3);
            for (target, sub) in cloning_partition_reference_pre_2624(&part, 3) {
                match reference.iter_mut().find(|(t, _)| *t == target) {
                    Some((_, batches)) => batches.push(sub),
                    None => reference.push((target, vec![sub])),
                }
            }
        }
        reference.sort_by_key(|(target, _)| *target);
        assert!(reference.len() > 1, "the part splits across targets");
        assert_eq!(
            moved.len(),
            reference.len(),
            "one hand-back message per target"
        );

        for (t, (payload, _)) in moved.iter().enumerate() {
            let FlushPayload::Columnar(batches) = payload else {
                panic!("target {t}: a columnar buffer hands back columnar batches");
            };
            assert_eq!(batches.len(), 2, "target {t}: a part of each write");
            assert_no_child_dictionaries(batches.iter().map(|part| (t as u32, part)));
        }

        let reference: Vec<(FlushPayload, HandBackArrival)> = reference
            .into_iter()
            .zip(&moved)
            .map(|((_, batches), (_, arrival))| (FlushPayload::Columnar(batches), *arrival))
            .collect();
        let objs_ref = write_hand_backs(reference).await;
        let objs_new = write_hand_backs(moved).await;
        let commits = objs_ref
            .iter()
            .filter(|(key, _)| key.contains("/c/"))
            .count();
        assert_eq!(commits, 1, "every target's parts are written in one flush");
        assert_same_objects(&objs_ref, &objs_new);
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// After columnar writes, each shard buffer's registered `est_bytes`, the
    /// figure charged against the ADR-0069 ceiling, equals
    /// `est_columnar_bytes` of the batches it holds, and those batches carry
    /// no dictionaries. Across shards the registered bytes are the sum of
    /// `est_columnar_bytes` over the shard parts, the charge the router takes
    /// for a columnar write (ADR-5200 decision 1).
    #[test]
    fn a_columnar_buffer_registers_the_estimate_of_what_it_holds() {
        use crate::log_router::{
            assert_no_child_dictionaries, assert_parent_dictionaries, dictionary_writes,
        };
        let writes = dictionary_writes();
        let mut charged = 0usize;
        let mut bufs: HashMap<u32, LogTenantBuf> = HashMap::new();
        for write in writes {
            assert_parent_dictionaries(&write, &["svc", "raw", "blob"], "blob");
            for (shard, part) in partition_columnar(write, 4).expect("a valid batch partitions") {
                charged += est_columnar_bytes(&part);
                bufs.entry(shard)
                    .or_default()
                    .merge_columnar(part, BASE_NS, &LogIngestMetrics::default())
                    .expect("a columnar write into a columnar buffer");
            }
        }
        assert!(bufs.len() > 1, "the writes span several shards");
        let mut registered = 0;
        for (shard, buf) in &bufs {
            let BufContent::Columnar(batches) = &buf.content else {
                panic!("shard {shard}: the buffer holds columnar batches");
            };
            let held: usize = batches.iter().map(est_columnar_bytes).sum();
            assert_eq!(
                buf.est_bytes, held,
                "shard {shard}: registered bytes are the estimate of what the buffer holds"
            );
            assert_no_child_dictionaries(batches.iter().map(|batch| (*shard, batch)));
            registered += buf.est_bytes;
        }
        assert_eq!(
            registered, charged,
            "the shards register what the writes charged"
        );
    }

    /// ADR-5200 decision 1: a buffer of 1,000 one-row pieces, a run below
    /// both coalesce marks, holds 1,000 `ColumnarLogBatch` structs, and is
    /// charged each of them on top of the row's payload. The struct is most
    /// of a one-row piece's charge.
    #[test]
    fn one_row_pieces_are_charged_their_batch_struct() {
        use crate::log_coalesce::{COALESCE_MARK_BYTES, COALESCE_MARK_ROWS};
        const PIECES: usize = 1_000;
        let mut buf = LogTenantBuf::default();
        for i in 0..PIECES {
            let rec = norm_record(
                &[("service.name", "api")],
                "scope",
                1_000 + i as i64,
                "hello",
            );
            let piece = ColumnarLogBatch::try_from_rows(&[rec]).expect("the record converts");
            buf.merge_columnar(piece, BASE_NS, &LogIngestMetrics::default())
                .expect("a columnar write into a columnar buffer");
        }
        let BufContent::Columnar(batches) = &buf.content else {
            panic!("the buffer holds columnar batches");
        };
        assert_eq!(batches.len(), PIECES, "no piece merged");
        assert!(batches.iter().map(|b| b.num_rows).sum::<usize>() < COALESCE_MARK_ROWS);

        let batch_struct = size_of::<ColumnarLogBatch>();
        // Timestamps 8 + 8, severity_num 1, flags 4, stream_ref 4.
        let fixed = 8 + 8 + 1 + 4 + 4;
        // "hello" and "INFO", each with two u32 offsets.
        let text = 5 + 2 * 4 + 4 + 2 * 4;
        // No trace or span id: one bitmap byte each.
        let ids = 2;
        // One stream: its id, its blob header and its 27-byte blob.
        let streams = 16 + size_of::<Vec<u8>>() + 27;
        // The row's empty residual list.
        let residual = size_of::<Vec<(String, AttrValue)>>();
        let payload = fixed + text + ids + streams + residual;
        assert_eq!((batch_struct, payload), (472, 143));
        assert_eq!(buf.est_bytes, PIECES * (batch_struct + payload));
        assert_eq!(buf.est_bytes, 615_000);
        assert!(buf.est_bytes < COALESCE_MARK_BYTES);
    }

    /// ADR-5200 decision 1: rows written into a columnar buffer are converted
    /// into batches, and the buffer's `est_bytes` grows by their row figure,
    /// `est_record_bytes` summed, the charge the router admitted them with,
    /// not by the `est_columnar_bytes` of the batches they became.
    #[test]
    fn a_row_write_into_a_columnar_buffer_adds_its_row_charge() {
        let records = coalesce_writes().swap_remove(0);
        let (head, tail) = records.split_at(200);
        let mut buf = LogTenantBuf::default();
        let piece = ColumnarLogBatch::try_from_rows(head).expect("the records convert");
        let piece_bytes = est_columnar_bytes(&piece);
        buf.merge_columnar(piece, BASE_NS, &LogIngestMetrics::default())
            .expect("a piece into an empty buffer");
        assert_eq!(buf.est_bytes, piece_bytes);

        let row_bytes: usize = tail.iter().map(est_record_bytes).sum();
        let converted = rows_to_batches(tail, ValueByteLimit::default()).expect("convert");
        let converted_bytes: usize = converted.iter().map(est_columnar_bytes).sum();
        // The two figures differ, so the assertions below tell them apart.
        // Here the converted batches hold more than the row figure: 200 rows
        // drawing two keys each from 200 keys make a column per key.
        assert_eq!(converted.len(), 1);
        assert_eq!((row_bytes, converted_bytes), (52_000, 55_642));
        let added = buf
            .merge_rows_unstamped(tail.to_vec().into())
            .expect("rows into a columnar buffer");
        let BufContent::Columnar(batches) = &buf.content else {
            panic!("the buffer stays columnar");
        };
        assert_eq!(
            batches.len(),
            1 + converted.len(),
            "the rows were converted"
        );
        assert_eq!(added, row_bytes);
        assert_eq!(buf.est_bytes, piece_bytes + row_bytes);
    }

    /// A columnar hand-back into a buffer holding rows converts those rows
    /// into one batch ahead of the handed-back ones, with the registered
    /// estimate unchanged by the conversion.
    #[test]
    fn a_columnar_hand_back_converts_the_buffered_rows_into_the_first_batch() {
        let rows = HandBackRig::six_records();
        let handed = HandBackRig::six_records();
        let mut buf = LogTenantBuf::default();
        buf.merge_rows_unstamped(rows.clone().into())
            .expect("rows into an empty buffer");
        let before = buf.est_bytes;
        let handed_batch = ColumnarLogBatch::try_from_rows(&handed).expect("the records convert");
        let handed_bytes = est_columnar_bytes(&handed_batch);
        buf.merge_hand_back(FlushPayload::Columnar(vec![handed_batch.clone()]))
            .expect("the handed-back batch agrees with the rows");

        let BufContent::Columnar(batches) = &buf.content else {
            panic!("the buffer now holds columnar batches");
        };
        let converted = rows_to_batches(&rows, ValueByteLimit::default()).expect("convert");
        assert_eq!(converted.len(), 1, "six dense rows convert as one batch");
        assert_eq!(
            batches,
            &vec![
                ColumnarLogBatch::try_from_rows(&rows).expect("the records convert"),
                handed_batch
            ]
        );
        assert_eq!(buf.est_bytes, before + handed_bytes);
    }

    /// Four records over two streams, each stream's two records sharing one
    /// `stream_attrs` allocation, in the order a, b, a, b.
    fn shared_stream_records() -> Vec<NormalizedLogRecord> {
        let a = norm_record(&[("service.name", "svc-a")], "scope", 1_000, "a1");
        let b = norm_record(&[("service.name", "svc-b")], "scope", 1_100, "b1");
        let mut a2 = a.clone();
        a2.ts_ns = 1_200;
        a2.body = "a2".to_string();
        let mut b2 = b.clone();
        b2.ts_ns = 1_300;
        b2.body = "b2".to_string();
        vec![a, b, a2, b2]
    }

    /// A successful hand-back conversion takes the rows out of the buffer and
    /// builds the batch `try_from_rows` builds from the same records, with one
    /// stream directory entry per shared `stream_attrs` blob.
    #[test]
    fn a_hand_back_conversion_takes_the_rows_on_success() {
        let original = shared_stream_records();
        let expected = ColumnarLogBatch::try_from_rows(&original).expect("the records convert");
        let mut buf = LogTenantBuf::default();
        buf.merge_rows_unstamped(original.clone().into())
            .expect("rows into an empty buffer");
        buf.convert_buffered_rows(&[]).expect("the records convert");
        let BufContent::Columnar(mut batches) = std::mem::take(&mut buf.content) else {
            panic!("the rows are gone from the buffer");
        };
        assert_eq!(batches.len(), 1);
        let batch = batches.remove(0);
        assert_eq!(batch, expected);
        assert_eq!(batch.num_rows, 4);
        assert_eq!(batch.stream_ids.len(), 2);
        assert_eq!(batch.stream_refs.len(), 4);
        assert_eq!(batch.stream_attrs.len(), 2);
        assert!(
            batch
                .stream_attrs
                .contains(&original[0].stream_attrs.to_vec())
        );
        assert!(
            batch
                .stream_attrs
                .contains(&original[1].stream_attrs.to_vec())
        );
    }

    /// A refused conversion leaves the buffer exactly as it was: the same
    /// records in the same order and the same allocation, each `stream_attrs`
    /// the same allocation with the same reference count. Refused here by a
    /// handed-back batch whose blob for stream `a` differs from the rows'.
    #[test]
    fn a_refused_hand_back_conversion_leaves_the_row_buffer_untouched() {
        let records = shared_stream_records();
        let expected = records.clone();
        let attrs: Vec<Arc<[u8]>> = records
            .iter()
            .map(|r| Arc::clone(&r.stream_attrs))
            .collect();
        let mut buf = LogTenantBuf::default();
        buf.merge_rows_unstamped(records.into())
            .expect("rows into an empty buffer");
        let BufContent::Rows(records) = &buf.content else {
            panic!("the buffer holds rows");
        };
        let counts: Vec<usize> = records
            .iter()
            .map(|r| Arc::strong_count(&r.stream_attrs))
            .collect();
        // a, a2, the clone in `expected` and the one in `attrs` per stream.
        assert_eq!(counts, vec![6, 6, 6, 6]);
        let buffer = records.as_ptr();
        let est_bytes = buf.est_bytes;

        let mut collider = expected[0].clone();
        collider.stream_attrs = b"another blob".to_vec().into();
        collider.ts_ns = 1_400;
        let handed = ColumnarLogBatch::try_from_rows(&[collider]).expect("one row converts");
        let refusal = buf
            .merge_hand_back(FlushPayload::Columnar(vec![handed]))
            .expect_err("stream a's blobs disagree across the two shapes");
        assert_eq!(
            refusal.reason,
            LinesRefusedReason::StreamCollisionAcrossShapes
        );
        assert!(
            matches!(&refusal.error, LogWriteError::StreamIdCollision(msg) if msg.contains("row and columnar sides")),
            "got {refusal:?}"
        );

        let BufContent::Rows(records) = &buf.content else {
            panic!("the buffer still holds rows");
        };
        assert!(
            std::ptr::eq(records.as_ptr(), buffer),
            "the same allocation"
        );
        assert_eq!(buf.est_bytes, est_bytes);
        assert_eq!(records, &expected);
        for (i, (rec, original)) in records.iter().zip(&attrs).enumerate() {
            assert!(
                Arc::ptr_eq(&rec.stream_attrs, original),
                "record {i} keeps its stream_attrs allocation"
            );
        }
        let after: Vec<usize> = records
            .iter()
            .map(|r| Arc::strong_count(&r.stream_attrs))
            .collect();
        assert_eq!(after, counts);
    }

    /// ADR-5213's row-side check clarification: a columnar hand-back into a
    /// row buffer whose records carry one stream id with two different
    /// `stream_attrs` blobs is refused with `StreamIdCollision`, as the row
    /// flush refuses those rows, rather than converted with the first blob
    /// winning. The buffer keeps its rows. Replaces
    /// `a_columnar_hand_back_over_colliding_rows_matches_the_owned_record_build`,
    /// which pinned the silent first-blob merge.
    #[test]
    fn a_columnar_hand_back_over_colliding_rows_is_refused() {
        let mut rows = shared_stream_records();
        let mut collider = rows[0].clone();
        collider.stream_attrs = b"another blob".to_vec().into();
        collider.ts_ns = 1_400;
        rows.push(collider);
        let expected = rows.clone();

        let mut buf = LogTenantBuf::default();
        buf.merge_rows_unstamped(rows.into())
            .expect("rows into an empty buffer");
        let refusal = buf
            .merge_hand_back(FlushPayload::Columnar(Vec::new()))
            .expect_err("the rows disagree on stream a's blob");
        assert_eq!(
            refusal.reason,
            LinesRefusedReason::StreamCollisionWithinRows
        );
        assert!(
            matches!(&refusal.error, LogWriteError::StreamIdCollision(msg) if msg.contains("two different stream_attrs blobs")),
            "got {refusal:?}"
        );
        let BufContent::Rows(records) = &buf.content else {
            panic!("the buffer keeps its rows");
        };
        assert_eq!(records, &expected);
    }

    /// The conversion's chunks: each batch ends before the record that would
    /// take its value bytes (body, severity text and `Str` cells) past the
    /// limit, so no batch's `u32` offsets can wrap. With a 30-byte limit and
    /// 14 value bytes a record (a 10-byte body and `INFO`), the cut falls
    /// after every second record, and the batches hold every record in order.
    #[test]
    fn a_conversion_cuts_its_batches_before_the_value_byte_limit() {
        let record = |i: i64| {
            norm_record(
                &[("service.name", "api")],
                "scope",
                1_000 + i,
                &format!("body-{i:05}"),
            )
        };
        let records: Vec<NormalizedLogRecord> = (0..5).map(record).collect();
        assert_eq!(record_value_bytes(&records[0]), 14);
        let limit = ValueByteLimit(30);
        assert_eq!(
            conversion_chunks(&records, limit).expect("every record fits"),
            vec![0..2, 2..4, 4..5]
        );
        let batches = rows_to_batches(&records, limit).expect("convert");
        assert_eq!(batches.len(), 3);
        for batch in &batches {
            assert!(batch.body.data().len() + batch.severity_text.data().len() <= limit.0);
        }
        let bodies: Vec<&[u8]> = batches
            .iter()
            .flat_map(|b| (0..b.num_rows).map(move |i| b.body.get(i)))
            .collect();
        let want: Vec<&[u8]> = records.iter().map(|r| r.body.as_bytes()).collect();
        assert_eq!(bodies, want, "every record, in order");
        // At the boundary: two records' 28 bytes fit a 28-byte limit.
        let two: Vec<NormalizedLogRecord> = (0..2).map(record).collect();
        assert_eq!(
            conversion_chunks(&two, ValueByteLimit(28)).expect("fits"),
            vec![0..2]
        );
        assert_eq!(
            conversion_chunks(&two, ValueByteLimit(27)).expect("fits"),
            vec![0..1, 1..2]
        );
    }

    /// A record whose own value bytes pass the limit cannot be placed in any
    /// batch: the conversion refuses with a typed `SegmentBuild` before it
    /// builds one, and a buffer meeting it is left as it was, with the
    /// refusal's reason `ConversionLimit`.
    #[test]
    fn a_record_past_the_value_byte_limit_refuses_the_conversion() {
        let rows = vec![norm_record(
            &[("service.name", "api")],
            "scope",
            1_000,
            "0123456789",
        )];
        let err = conversion_chunks(&rows, ValueByteLimit(13)).expect_err("14 bytes, limit 13");
        assert!(
            matches!(&err, LogWriteError::SegmentBuild(msg) if msg.contains("record 0 holds 14 value bytes, past the 13 bytes")),
            "got {err:?}"
        );

        let mut buf = LogTenantBuf {
            value_byte_limit: ValueByteLimit(13),
            ..LogTenantBuf::default()
        };
        buf.merge_rows(rows.clone().into(), BASE_NS)
            .expect("rows into an empty buffer");
        let piece = ColumnarLogBatch::from_records(&[to_logseg_record(norm_record(
            &[("service.name", "api")],
            "scope",
            2_000,
            "x",
        ))]);
        let refusal = buf
            .merge_columnar(piece, BASE_NS, &LogIngestMetrics::default())
            .expect_err("the buffered row cannot convert");
        assert_eq!(refusal.reason, LinesRefusedReason::ConversionLimit);
        assert!(matches!(refusal.error, LogWriteError::SegmentBuild(_)));
        let BufContent::Rows(records) = &buf.content else {
            panic!("the buffer keeps its rows");
        };
        assert_eq!(records, &rows);
    }

    /// The conversion's second cut, for ADR-2467's rows-times-keys term: a
    /// batch ends at the first row where its validity bitmaps, one bit per
    /// row for each distinct column, outweigh the `est_record_bytes` of its
    /// rows. Over 2,000 rows of 10 attributes from 100 keys it never cuts and
    /// the conversion is the one batch the row flush builds. Over rows whose
    /// 10 keys are all new, each chunk ends exactly at that first row: the
    /// rule holds at its last row and fails one row earlier.
    #[test]
    fn a_sparse_conversion_cuts_where_bitmaps_outweigh_rows() {
        let shaped = |key: &dyn Fn(usize, usize) -> usize| -> Vec<NormalizedLogRecord> {
            (0..2_000usize)
                .map(|row| {
                    let mut rec = norm_record(
                        &[("service.name", &format!("svc-{:02}", row % 100))],
                        "scope",
                        BASE_NS + row as i64,
                        &format!("line {row:05}"),
                    );
                    rec.attrs = (0..10)
                        .map(|j| {
                            (
                                format!("attr.{:05}", key(row, j)),
                                AttrValue::Str(format!("value-{:03}", row % 997)),
                            )
                        })
                        .collect();
                    rec
                })
                .collect()
        };
        let dense = shaped(&|row, j| (row * 7 + j * 10) % 100);
        assert_eq!(
            conversion_chunks(&dense, ValueByteLimit::default()).expect("fits"),
            vec![0..2_000]
        );

        let sparse = shaped(&|row, j| row * 10 + j);
        let chunks = conversion_chunks(&sparse, ValueByteLimit::default()).expect("fits");
        let outweighs = |rows: &[NormalizedLogRecord]| {
            let est: usize = rows.iter().map(est_record_bytes).sum();
            rows.len() * 10 * rows.len() / 8 > est
        };
        assert!(chunks.len() > 1, "{chunks:?}");
        assert_eq!(chunks.last().map(|c| c.end), Some(2_000));
        let mut start = 0;
        for chunk in &chunks[..chunks.len() - 1] {
            assert_eq!(chunk.start, start);
            assert!(outweighs(&sparse[chunk.clone()]), "{chunk:?}");
            assert!(!outweighs(&sparse[chunk.start..chunk.end - 1]), "{chunk:?}");
            start = chunk.end;
        }
    }

    /// Calls `advance` with a fixed amount inside every GET or PUT whose key
    /// contains a given substring, so a store-bound flush phase takes an exact
    /// duration on the clock `advance` moves.
    struct AdvancingStore {
        inner: MemoryStore,
        advance: Arc<dyn Fn(i64) + Send + Sync>,
        get_advances: Vec<(&'static str, i64)>,
        put_advances: Vec<(&'static str, i64)>,
    }

    impl AdvancingStore {
        fn advance_for(&self, rules: &[(&'static str, i64)], key: &str) {
            for (pattern, delta_ns) in rules {
                if key.contains(pattern) {
                    (self.advance)(*delta_ns);
                }
            }
        }
    }

    #[async_trait::async_trait]
    impl ObjectStoreBackend for AdvancingStore {
        async fn put(
            &self,
            key: &str,
            data: Bytes,
            opts: ravel_object_store::PutOptions,
        ) -> Result<ravel_object_store::PutOutcome, ravel_object_store::StoreError> {
            self.advance_for(&self.put_advances, key);
            self.inner.put(key, data, opts).await
        }

        async fn get(
            &self,
            key: &str,
            range: GetRange,
        ) -> Result<ravel_object_store::GetOutcome, ravel_object_store::StoreError> {
            self.advance_for(&self.get_advances, key);
            self.inner.get(key, range).await
        }

        async fn put_multipart<'a>(
            &'a self,
            key: &str,
        ) -> Result<Box<dyn ravel_object_store::MultipartUpload + 'a>, ravel_object_store::StoreError>
        {
            self.inner.put_multipart(key).await
        }

        async fn head(
            &self,
            key: &str,
        ) -> Result<ravel_object_store::ObjectMeta, ravel_object_store::StoreError> {
            self.inner.head(key).await
        }

        async fn list(
            &self,
            prefix: &str,
            page: Option<ravel_object_store::PageToken>,
        ) -> Result<ravel_object_store::ListPage, ravel_object_store::StoreError> {
            self.inner.list(prefix, page).await
        }

        async fn list_delimited(
            &self,
            prefix: &str,
        ) -> Result<ravel_object_store::DelimitedList, ravel_object_store::StoreError> {
            self.inner.list_delimited(prefix).await
        }

        async fn delete(&self, key: &str) -> Result<(), ravel_object_store::StoreError> {
            self.inner.delete(key).await
        }

        fn capabilities(&self) -> ravel_object_store::Capabilities {
            self.inner.capabilities()
        }
    }

    /// Sends one strict single-record write and returns its ack.
    async fn strict_write_one(h: &Harness) -> Result<CommitToken, LogWriteError> {
        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: TenantId::new("acme"),
            records: vec![norm_record(&[("service.name", "api")], "scope", 1_000, "x")].into(),
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send write");
        ack_rx.await.expect("ack sender not dropped")
    }

    /// Issue #3533: each flush phase records exactly the injected-clock time
    /// spent inside it. The store advances the clock inside the config GET
    /// (resolve), the data PUT and the commit PUT; the phase hook advances it
    /// inside the permit wait, the encode job and the commit build. Every
    /// duration is distinct, so a phase charged with its neighbour's time
    /// fails, and `total` is their exact sum because nothing advances the
    /// clock between phases.
    #[tokio::test]
    async fn flush_phases_are_measured_on_the_injected_clock() {
        const PERMIT_WAIT: i64 = 1_000_000;
        const RESOLVE: i64 = 2_000_000;
        const ENCODE: i64 = 3_000_000;
        const DATA_PUT: i64 = 5_000_000;
        const COMMIT_BUILD: i64 = 7_000_000;
        const COMMIT_PUBLISH: i64 = 11_000_000;

        let clock = TestClock::new(BASE_NS);
        let store_clock = Arc::clone(&clock);
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(AdvancingStore {
            inner: MemoryStore::new(),
            advance: Arc::new(move |ns| store_clock.advance_ns(ns)),
            get_advances: vec![("/config", RESOLVE)],
            put_advances: vec![("/l/l0/", DATA_PUT), ("/l/c/", COMMIT_PUBLISH)],
        });
        let hook_clock = Arc::clone(&clock);
        let hook: PhaseHook = Arc::new(move |phase| {
            let delta_ns = match phase {
                FlushPhase::PermitWait => PERMIT_WAIT,
                FlushPhase::Encode => ENCODE,
                FlushPhase::CommitBuild => COMMIT_BUILD,
                _ => 0,
            };
            hook_clock.advance_ns(delta_ns);
        });
        let h = Harness::spawn_on_clock(flush_on_first(), store, clock, Some(hook));
        let metrics = Arc::clone(&h.metrics);

        strict_write_one(&h).await.expect("strict write commits");
        // `total` is recorded after the ack fan-out, when the flush task
        // returns; shutdown joins it.
        h.shutdown().await;

        let latency = metrics.snapshot().latency;
        let expected = [
            (FlushPhase::PermitWait, PERMIT_WAIT),
            (FlushPhase::Resolve, RESOLVE),
            (FlushPhase::Encode, ENCODE),
            (FlushPhase::DataPut, DATA_PUT),
            (FlushPhase::CommitBuild, COMMIT_BUILD),
            (FlushPhase::CommitPublish, COMMIT_PUBLISH),
            (
                FlushPhase::Total,
                PERMIT_WAIT + RESOLVE + ENCODE + DATA_PUT + COMMIT_BUILD + COMMIT_PUBLISH,
            ),
        ];
        for (phase, ns) in expected {
            let histogram = latency.flush(phase);
            assert_eq!(histogram.count(), 1, "{} count", phase.name());
            assert_eq!(histogram.sum_ns, ns as u64, "{} sum", phase.name());
        }
        let queued = latency.strict_ack(StrictAckPhase::Queued);
        assert_eq!(queued.count(), 1, "one strict waiter rode the flush");
        assert_eq!(
            queued.sum_ns, 0,
            "nothing advanced the clock between the write and the spawn"
        );
    }

    /// Issue #3533: a data PUT that fails permanently still records the
    /// `data_put` step that failed, records neither commit phase it never
    /// reached, and records `total` on the early exit.
    #[tokio::test]
    async fn an_early_error_flush_records_its_failed_step_and_total() {
        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::Permanent("data refused".into()))
                .with_key_contains("/l0/"),
        );
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), plan));
        let store: Arc<dyn ObjectStoreBackend> = fault.clone();
        let h = Harness::spawn_with_store(flush_on_first(), store);
        let metrics = Arc::clone(&h.metrics);

        let err = strict_write_one(&h)
            .await
            .expect_err("a refused data PUT abandons the flush");
        assert!(matches!(err, LogWriteError::Abandoned(_)));
        h.shutdown().await;

        assert_eq!(
            fault.fault_count(Op::Put, FaultKind::Permanent),
            1,
            "the data PUT fault fired once, with no retry"
        );
        let latency = metrics.snapshot().latency;
        let counts: Vec<(&str, u64)> = FlushPhase::ALL
            .into_iter()
            .map(|phase| (phase.name(), latency.flush(phase).count()))
            .collect();
        assert_eq!(
            counts,
            vec![
                ("permit_wait", 1),
                ("resolve", 1),
                ("encode", 1),
                ("data_put", 1),
                ("commit_build", 0),
                ("commit_publish", 0),
                ("total", 1),
            ]
        );
    }

    // ---- #3853: a row flush hands the writer its rows in the writer's order ----

    fn order_tenant() -> TenantId {
        TenantId::new("row-order")
    }

    /// A format-version-3 tenant config declaring `n` (I64), `flag` (BOOL)
    /// and `k` (STR), and with `clustering` a clustering key on `k`.
    async fn put_order_layout(store: &dyn ObjectStoreBackend, clustering: bool) {
        use prost::Message;
        use ravel_proto::sys::v1::{
            BloomScope, ClusteringBucketWidth, ClusteringKeyConfig, TenantConfigRecord,
            TenantLifecycleState, TypedAttrColumn, TypedAttrColumnConfig, TypedAttrColumnType,
        };
        let tenant_hash = order_tenant().hash();
        let column = |key: &str, ty: TypedAttrColumnType| TypedAttrColumn {
            key: key.to_string(),
            r#type: ty as i32,
            key_index: false,
        };
        let rec = TenantConfigRecord {
            format_version: 3,
            tenant_hash: tenant_hash.0.to_vec(),
            lifecycle_state: TenantLifecycleState::Active as i32,
            typed_attr_columns: Some(TypedAttrColumnConfig {
                columns: vec![
                    column("n", TypedAttrColumnType::I64),
                    column("flag", TypedAttrColumnType::Bool),
                    column("k", TypedAttrColumnType::Str),
                ],
            }),
            clustering_key: clustering.then(|| ClusteringKeyConfig {
                columns: vec!["k".to_string()],
                bucket_width: ClusteringBucketWidth::SixHours as i32,
                generation: 3,
            }),
            bloom_scope: BloomScope::All as i32,
            created_unix_ns: 1,
            updated_unix_ns: 1,
            ..Default::default()
        };
        store
            .put(
                &ravel_catalog::config_key(&tenant_hash),
                rec.encode_to_vec().into(),
                ravel_object_store::PutOptions::default(),
            )
            .await
            .expect("put config record");
    }

    /// What one row flush published, and the bodies of the rows its encode
    /// pushed into the writer, in the order pushed.
    struct OrderedFlush {
        object: Vec<u8>,
        commit: Vec<u8>,
        pushed_bodies: Vec<String>,
    }

    /// One strict write of `records` through the real flush of a seeded
    /// harness, under the layout [`put_order_layout`] writes, with the row
    /// order forced to `order` when set.
    async fn flush_in_order(
        records: Vec<NormalizedLogRecord>,
        clustering: bool,
        order: Option<FlushRowOrder>,
    ) -> OrderedFlush {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        put_order_layout(store.as_ref(), clustering).await;
        let pushed: Arc<std::sync::Mutex<Vec<String>>> = Arc::default();
        let seen = Arc::clone(&pushed);
        let h = Harness::spawn_seeded(flush_on_first(), Arc::clone(&store), move |ctx| {
            if let Some(order) = order {
                let _ = ctx.row_order_override.set(order);
            }
            let _ = ctx
                .pushed_batch_hook
                .set(Arc::new(move |batch: &ColumnarLogBatch| {
                    let mut seen = seen.lock().expect("hook lock");
                    for row in 0..batch.num_rows {
                        seen.push(String::from_utf8_lossy(batch.body.get(row)).into_owned());
                    }
                }));
        });
        let tenant = order_tenant();
        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            records: records.into(),
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send write");
        let token = ack_rx
            .await
            .expect("ack sender not dropped")
            .expect("strict write commits");
        let commit_key =
            keys::commit_key_for_token(&tenant.hash(), Signal::Logs, &token).expect("commit key");
        let commit = store
            .get(&commit_key, GetRange::Full)
            .await
            .expect("get commit record")
            .data
            .to_vec();
        let object_key = record::decode(&commit)
            .expect("decode commit record")
            .object_key;
        let object = store
            .get(&object_key, GetRange::Full)
            .await
            .expect("get data object")
            .data
            .to_vec();
        h.shutdown().await;
        let pushed_bodies = std::mem::take(&mut *pushed.lock().expect("hook lock"));
        OrderedFlush {
            object,
            commit,
            pushed_bodies,
        }
    }

    /// The bodies of `records` in the writer's unclustered order, computed
    /// independently of the flush: a stable sort by stream id, then
    /// timestamp.
    fn writer_order_bodies(records: &[NormalizedLogRecord]) -> Vec<String> {
        let mut sorted: Vec<&NormalizedLogRecord> = records.iter().collect();
        sorted.sort_by(|a, b| a.stream_id.cmp(&b.stream_id).then(a.ts_ns.cmp(&b.ts_ns)));
        sorted.into_iter().map(|r| r.body.clone()).collect()
    }

    fn arrival_bodies(records: &[NormalizedLogRecord]) -> Vec<String> {
        records.iter().map(|r| r.body.clone()).collect()
    }

    /// Attribute names from a small set, so names repeat within a record and
    /// one name takes several types across and within records; values from
    /// few choices, with `0.0`, `-0.0` and NaN, and nested lists and maps.
    fn order_attr_strategy() -> impl Strategy<Value = (String, AttrValue)> {
        let leaf = prop_oneof![
            (-3i64..3).prop_map(AttrValue::I64),
            any::<bool>().prop_map(AttrValue::Bool),
            prop_oneof![Just("eu"), Just("us")].prop_map(|s| AttrValue::Str(s.to_string())),
            prop_oneof![Just(0.0), Just(-0.0), Just(f64::NAN), Just(1.5)].prop_map(AttrValue::F64),
            proptest::collection::vec(0u8..3, 0..3).prop_map(AttrValue::Bytes),
        ];
        let value = leaf.prop_recursive(2, 8, 3, |inner| {
            prop_oneof![
                proptest::collection::vec(inner.clone(), 0..3).prop_map(AttrValue::List),
                proptest::collection::vec(
                    (
                        prop_oneof![Just("a"), Just("b")].prop_map(String::from),
                        inner
                    ),
                    0..3
                )
                .prop_map(AttrValue::Map),
            ]
        });
        (
            prop_oneof![Just("n"), Just("flag"), Just("k"), Just("x")].prop_map(String::from),
            value,
        )
    }

    /// One of three streams, one of four timestamps (so a stream holds equal
    /// timestamps), a severity, a trace id or none, and up to five attributes
    /// (so any name can be absent on a row).
    type OrderRow = (usize, i64, u8, bool, Vec<(String, AttrValue)>);

    fn order_row_strategy() -> impl Strategy<Value = OrderRow> {
        (
            0usize..3,
            0i64..4,
            any::<u8>(),
            any::<bool>(),
            proptest::collection::vec(order_attr_strategy(), 0..5),
        )
    }

    /// Records from generated rows, each body naming its arrival position so
    /// two rows never encode alike and a reordered tie changes the object.
    fn order_records(rows: Vec<OrderRow>) -> Vec<NormalizedLogRecord> {
        rows.into_iter()
            .enumerate()
            .map(|(i, (stream, ts, severity, traced, attrs))| {
                let service = ["api", "db", "web"][stream];
                let mut rec = norm_record(
                    &[("service.name", service)],
                    "scope",
                    BASE_NS + ts,
                    &format!("row {i}"),
                );
                rec.severity_num = severity;
                rec.trace_id = traced.then_some([i as u8; 16]);
                rec.attrs = attrs;
                rec
            })
            .collect()
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 96, ..ProptestConfig::default() })]

        /// #3853: a flush without a clustering key pushes its rows in the
        /// writer's order (by stream id, then timestamp, ties in arrival
        /// order), and publishes the object and commit record, declared-column
        /// stamps included, that the same flush in arrival order publishes,
        /// byte for byte.
        #[test]
        fn a_writer_ordered_row_flush_publishes_the_arrival_ordered_bytes(
            rows in proptest::collection::vec(order_row_strategy(), 1..48)
        ) {
            let records = order_records(rows);
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            let (arrival, writer) = runtime.block_on(async {
                let arrival =
                    flush_in_order(records.clone(), false, Some(FlushRowOrder::Arrival)).await;
                let writer = flush_in_order(records.clone(), false, None).await;
                (arrival, writer)
            });
            prop_assert_eq!(&arrival.pushed_bodies, &arrival_bodies(&records));
            prop_assert_eq!(&writer.pushed_bodies, &writer_order_bodies(&records));
            prop_assert!(writer.object == arrival.object, "the objects differ");
            prop_assert!(writer.commit == arrival.commit, "the commit records differ");
            let commit = record::decode(&writer.commit).expect("decode commit record");
            let stamps = ravel_commit::declared_stats::read_commit_record(&commit);
            prop_assert!(stamps.column("n").is_some(), "n is stamped");
            prop_assert!(stamps.column("flag").is_some(), "flag is stamped");
        }

        /// ADR-5213, T3: the declared-column statistics a flush folds over
        /// the pieces it pushes, appended cell by cell and cut anywhere, equal
        /// the fold over the one batch the row flush builds from the same
        /// records: min, max, null count, sum and zero count of the I64
        /// column `n` and the BOOL column `flag`, each of which a row can
        /// omit, repeat, or carry under another type.
        #[test]
        fn declared_stats_folded_over_pieces_equal_the_row_batchs(
            rows in proptest::collection::vec(order_row_strategy(), 1..48),
            cuts in proptest::collection::vec(any::<proptest::sample::Index>(), 0..4),
        ) {
            use ravel_types::declared_stats::{
                TYPED_ATTR_COLUMN_TYPE_BOOL, TYPED_ATTR_COLUMN_TYPE_I64,
            };
            let records = order_records(rows);
            let declared = vec![
                ("n".to_string(), TYPED_ATTR_COLUMN_TYPE_I64),
                ("flag".to_string(), TYPED_ATTR_COLUMN_TYPE_BOOL),
            ];
            let n = records.len() as u64;
            let mut bounds: Vec<usize> = cuts.iter().map(|c| c.index(records.len())).collect();
            bounds.extend([0, records.len()]);
            bounds.sort_unstable();
            bounds.dedup();
            let pieces: Vec<ColumnarLogBatch> = bounds
                .windows(2)
                .flat_map(|w| crate::log_router::appended_pieces(&records[w[0]..w[1]], 1))
                .map(|(_, piece)| piece)
                .collect();
            prop_assert_eq!(pieces.len(), bounds.len() - 1);

            let mut over_pieces = DeclaredStatAccum::for_declared(&declared).expect("declared");
            for piece in &pieces {
                over_pieces.observe_batch(piece);
            }
            let Ok(batch) = flush_rows_batch(records, FlushRowOrder::Writer) else {
                panic!("the records build a batch");
            };
            let mut over_rows = DeclaredStatAccum::for_declared(&declared).expect("declared");
            over_rows.observe_batch(&batch);
            let want = over_rows.build_stamps(&declared, n, true);
            prop_assert_eq!(want.len(), 2);
            prop_assert_eq!(over_pieces.build_stamps(&declared, n, true), want);
        }
    }

    /// #3853: under a clustering key the flush leaves its rows in arrival
    /// order, which here differs from the writer's unclustered order.
    #[tokio::test]
    async fn a_clustered_row_flush_hands_the_writer_its_rows_in_arrival_order() {
        assert_eq!(
            FlushRowOrder::for_descriptor(Some(&region_sort_descriptor())),
            FlushRowOrder::Arrival
        );
        assert_eq!(FlushRowOrder::for_descriptor(None), FlushRowOrder::Writer);
        let records: Vec<NormalizedLogRecord> = (0..24)
            .map(|i: i64| {
                let service = ["api", "db"][(i % 2) as usize];
                let mut rec = norm_record(
                    &[("service.name", service)],
                    "scope",
                    BASE_NS + (24 - i) / 3,
                    &format!("row {i}"),
                );
                rec.attrs = vec![(
                    "k".to_string(),
                    AttrValue::Str(["us", "eu", "ap"][(i % 3) as usize].to_string()),
                )];
                rec
            })
            .collect();
        assert_ne!(arrival_bodies(&records), writer_order_bodies(&records));
        let clustered = flush_in_order(records.clone(), true, None).await;
        assert_eq!(clustered.pushed_bodies, arrival_bodies(&records));
        let forced = flush_in_order(records, true, Some(FlushRowOrder::Arrival)).await;
        assert!(clustered.object == forced.object, "the objects differ");
    }

    /// The thread-CPU stages (ADR-0104, thread-CPU stages amendment), read
    /// from the real flush path with a test CPU clock that only the test's
    /// hooks advance.
    #[cfg(feature = "stage-timing")]
    mod cpu_stages {
        use std::cell::Cell;
        use std::sync::Mutex;
        use std::thread::ThreadId;

        use super::*;

        const ENCODE_NS: u64 = 1_000_000;
        const COMMIT_BUILD_NS: u64 = 7;
        const MERGE_NS: u64 = 11;
        const ROW_SORT_NS: u64 = 13;
        const PIVOT_NS: u64 = 17;
        const FOLD_NS: u64 = 19;
        const CONTENT_HASH_NS: u64 = 23;
        const PUT_NS: u64 = 29;
        const PUBLISH_NS: u64 = 31;
        /// One row flush's encode job with no declared column: the pushed
        /// batch, the row sort, the rest of the pivot and the content hash.
        const JOB_NS: u64 = ENCODE_NS + ROW_SORT_NS + PIVOT_NS + CONTENT_HASH_NS;

        thread_local! {
            /// The fake CPU clock of this thread: what the hooks on this
            /// thread have advanced it by.
            static CPU: Cell<u64> = const { Cell::new(0) };
        }

        fn advance(ns: u64) {
            CPU.with(|c| c.set(c.get() + ns));
        }

        /// The thread each hooked flush phase ran on, in hook order.
        type PhaseThreads = Arc<Mutex<Vec<(FlushPhase, ThreadId)>>>;

        struct CpuHarness {
            h: Harness,
            timings: Arc<LogStageTimings>,
            threads: PhaseThreads,
        }

        impl CpuHarness {
            fn threads_of(&self, phase: FlushPhase) -> Vec<ThreadId> {
                self.threads
                    .lock()
                    .expect("thread log lock")
                    .iter()
                    .filter(|(p, _)| *p == phase)
                    .map(|(_, t)| *t)
                    .collect()
            }
        }

        /// A harness whose CPU clock is the calling thread's [`CPU`]. Inside
        /// the encode job `pushed_batch_hook` advances it by [`ENCODE_NS`];
        /// the CPU stage hook advances it inside the merge, row sort, pivot,
        /// declared-statistics fold and content hash windows by that stage's
        /// constant; the commit-build phase hook advances it by
        /// [`COMMIT_BUILD_NS`]. The encode and commit-build phase hooks log
        /// their thread. `gate` is attached when given.
        fn cpu_harness(
            config: IngestConfig,
            store: Arc<dyn ObjectStoreBackend>,
            gate: Option<Arc<ravel_cpu_gate::WriteGate>>,
        ) -> CpuHarness {
            let timings = Arc::new(std::sync::OnceLock::<Arc<LogStageTimings>>::new());
            let seen = Arc::clone(&timings);
            let threads: PhaseThreads = Arc::default();
            let log = Arc::clone(&threads);
            let h = Harness::spawn_seeded(config, store, move |ctx| {
                ctx.stage_timings
                    .set_test_cpu_clock(Arc::new(|| CPU.with(Cell::get)));
                ctx.stage_timings.set_test_cpu_hook(Arc::new(|stage| {
                    advance(match stage {
                        LogCpuStage::Merge => MERGE_NS,
                        LogCpuStage::RowSort => ROW_SORT_NS,
                        LogCpuStage::Pivot => PIVOT_NS,
                        LogCpuStage::DeclaredStatFold => FOLD_NS,
                        LogCpuStage::ContentHash => CONTENT_HASH_NS,
                        _ => 0,
                    });
                }));
                let _ = seen.set(Arc::clone(&ctx.stage_timings));
                let _ = ctx
                    .pushed_batch_hook
                    .set(Arc::new(|_: &ColumnarLogBatch| advance(ENCODE_NS)));
                let _ = ctx.phase_hook.set(Arc::new(move |phase| {
                    if matches!(phase, FlushPhase::Encode | FlushPhase::CommitBuild) {
                        log.lock()
                            .expect("thread log lock")
                            .push((phase, std::thread::current().id()));
                    }
                    if phase == FlushPhase::CommitBuild {
                        advance(COMMIT_BUILD_NS);
                    }
                }));
                if let Some(gate) = gate {
                    ctx.write_gate.set(gate);
                }
            });
            let timings = Arc::clone(timings.get().expect("configure ran"));
            CpuHarness {
                h,
                timings,
                threads,
            }
        }

        /// A store that advances the calling thread's [`CPU`] by [`PUT_NS`]
        /// inside the data object PUT and by [`PUBLISH_NS`] inside the commit
        /// record PUT.
        fn cpu_advancing_store() -> Arc<dyn ObjectStoreBackend> {
            Arc::new(AdvancingStore {
                inner: MemoryStore::new(),
                advance: Arc::new(|ns| advance(u64::try_from(ns).expect("non-negative"))),
                get_advances: Vec::new(),
                put_advances: vec![
                    ("/l/l0/", i64::try_from(PUT_NS).expect("fits")),
                    ("/l/c/", i64::try_from(PUBLISH_NS).expect("fits")),
                ],
            })
        }

        /// Sends one strict single-record write for `tenant` and returns its
        /// ack.
        async fn strict_write_one_for(
            h: &Harness,
            tenant: TenantId,
        ) -> Result<CommitToken, LogWriteError> {
            let (ack_tx, ack_rx) = oneshot::channel();
            h.tx.send(LogShardMsg::Write {
                arrival: false,
                tenant,
                records: vec![norm_record(&[("service.name", "api")], "scope", 1_000, "x")].into(),
                ack: Some(ack_tx),
                charge: None,
            })
            .await
            .expect("send write");
            ack_rx.await.expect("ack sender not dropped")
        }

        fn totals(snap: &crate::stage_timing::LogCpuSnapshot, stage: LogCpuStage) -> (u64, u64) {
            let t = snap
                .get(stage)
                .unwrap_or_else(|| panic!("{} recorded no sample", stage.name()));
            (t.samples, t.total_ns)
        }

        /// With no write gate the encode job runs inside the flush task's
        /// poll, on the flush task's thread. Every stage the fake clock moves
        /// in records exactly its own distinct figure: `buffer_merge` 11 ns,
        /// `encode_row_sort` 13 ns, `encode_pivot` 17 ns (the pivot window
        /// less the row sort inside it), `declared_stats_fold` 19 ns,
        /// `content_hash` 23 ns, `put` 29 ns, `commit_build` 7 ns and
        /// `commit_publish` 31 ns. The job's CPU is recorded as `encode_job`
        /// and carved out of that poll, so `flush_task` holds 7 + 29 + 31 ns
        /// and not the 1,000,072 ns of the job besides.
        #[tokio::test]
        async fn cpu_stages_carve_the_inline_encode_out_of_the_flush_task() {
            let store = cpu_advancing_store();
            // Declares `n` and `flag`, so the flush folds declared statistics,
            // and no clustering key, so the rows are sorted into writer order.
            put_order_layout(store.as_ref(), false).await;
            let c = cpu_harness(flush_on_first(), store, None);
            strict_write_one_for(&c.h, order_tenant())
                .await
                .expect("strict write commits");
            let encode_threads = c.threads_of(FlushPhase::Encode);
            let flush_threads = c.threads_of(FlushPhase::CommitBuild);
            c.h.shutdown().await;

            assert_eq!(
                encode_threads, flush_threads,
                "the ungated encode job runs on the flush task's thread"
            );
            assert_eq!(encode_threads.len(), 1);
            let snap = c.timings.cpu_snapshot();
            assert_eq!(totals(&snap, LogCpuStage::EncodeJob), (1, JOB_NS + FOLD_NS));
            assert_eq!(
                totals(&snap, LogCpuStage::FlushTask).1,
                COMMIT_BUILD_NS + PUT_NS + PUBLISH_NS,
                "the inline encode is carved out of the flush task's poll"
            );
            assert_eq!(
                totals(&snap, LogCpuStage::CommitBuild),
                (1, COMMIT_BUILD_NS)
            );
            let (put_samples, put_ns) = totals(&snap, LogCpuStage::Put);
            assert_eq!(put_ns, PUT_NS);
            assert!(
                (1..=2).contains(&put_samples),
                "one PUT attempt polls once, or twice if it parks: {put_samples}"
            );
            let (publish_samples, publish_ns) = totals(&snap, LogCpuStage::CommitPublish);
            assert_eq!(publish_ns, PUBLISH_NS);
            assert!(
                (1..=3).contains(&publish_samples),
                "one publish attempt and its evidence read: {publish_samples}"
            );
            // The harness spawns its actor without the router's wrapper.
            assert_eq!(snap.get(LogCpuStage::ShardActor), None);
            assert_eq!(totals(&snap, LogCpuStage::Merge), (1, MERGE_NS));
            assert_eq!(totals(&snap, LogCpuStage::RowSort), (1, ROW_SORT_NS));
            assert_eq!(totals(&snap, LogCpuStage::Pivot), (1, PIVOT_NS));
            assert_eq!(totals(&snap, LogCpuStage::DeclaredStatFold), (1, FOLD_NS));
            assert_eq!(
                totals(&snap, LogCpuStage::ContentHash),
                (1, CONTENT_HASH_NS)
            );
            assert_eq!(snap.get(LogCpuStage::PageTasks), None);
            for stage in [
                LogCpuStage::EncSortGroup,
                LogCpuStage::EncColumnBuild,
                LogCpuStage::EncPageEncode,
                LogCpuStage::EncGroupLayout,
                LogCpuStage::EncSectionZstd,
                LogCpuStage::EncBloom,
                LogCpuStage::EncPostings,
                LogCpuStage::EncSkipKeyIdx,
                LogCpuStage::EncFraming,
            ] {
                assert_eq!(
                    snap.get(stage).map(|t| t.samples),
                    Some(1),
                    "{} records one sample per flush",
                    stage.name()
                );
            }
        }

        /// With a write gate above its floor the encode job runs on the
        /// blocking pool, on a thread other than the flush task's:
        /// `encode_job` records the job once per flush, and the flush task's
        /// figure is not reduced by it, because the carve lands on the thread
        /// that ran the job. One permit leaves no page task a permit, so
        /// `page_tasks` records nothing.
        #[tokio::test]
        async fn a_gated_encode_job_is_its_own_sample_and_leaves_the_flush_task_alone() {
            let gate = Arc::new(ravel_cpu_gate::WriteGate::new(
                ravel_cpu_gate::CpuGateConfig {
                    inline_floor_bytes: 0,
                    ..ravel_cpu_gate::CpuGateConfig::with_permits(1)
                },
                Arc::new(ravel_cpu_gate::InstantClock::new()),
            ));
            let c = cpu_harness(
                flush_on_first(),
                Arc::new(MemoryStore::new()),
                Some(Arc::clone(&gate)),
            );
            strict_write_one(&c.h).await.expect("first flush commits");
            strict_write_one(&c.h).await.expect("second flush commits");
            let encode_threads = c.threads_of(FlushPhase::Encode);
            let flush_threads = c.threads_of(FlushPhase::CommitBuild);
            c.h.shutdown().await;

            assert_eq!(encode_threads.len(), 2);
            assert_eq!(flush_threads.len(), 2);
            for job in &encode_threads {
                assert!(
                    !flush_threads.contains(job),
                    "the gated encode job ran on a flush task's thread: {encode_threads:?} \
                     {flush_threads:?}"
                );
            }
            let snap = c.timings.cpu_snapshot();
            assert_eq!(totals(&snap, LogCpuStage::EncodeJob), (2, 2 * JOB_NS));
            assert_eq!(
                totals(&snap, LogCpuStage::FlushTask).1,
                2 * COMMIT_BUILD_NS,
                "an encode on another thread is not carved out of the flush task"
            );
            assert_eq!(snap.get(LogCpuStage::PageTasks), None);
        }

        /// A data PUT that fails until its retries run out still records the
        /// flush task's and the PUT's polls, and no commit is built or
        /// published.
        #[tokio::test]
        async fn an_exhausted_data_put_records_put_and_no_commit_publish() {
            let max_attempts = 3;
            let plan = FaultPlan::empty().with_rule(
                Rule::new(Op::Put, ScriptedFault::Transient("data down".into()))
                    .with_key_contains("/l0/"),
            );
            let fault = Arc::new(FaultStore::new(MemoryStore::new(), plan));
            let c = cpu_harness(exhaustion_config(max_attempts), fault.clone(), None);
            let err = strict_write_one(&c.h)
                .await
                .expect_err("a data PUT that always fails abandons the flush");
            assert!(matches!(err, LogWriteError::Abandoned(_)));
            c.h.shutdown().await;
            assert_eq!(
                fault.fault_count(Op::Put, FaultKind::Transient),
                u64::from(max_attempts) + 1
            );

            let snap = c.timings.cpu_snapshot();
            assert_eq!(totals(&snap, LogCpuStage::EncodeJob), (1, JOB_NS));
            assert_eq!(totals(&snap, LogCpuStage::FlushTask).1, 0);
            let (put_samples, put_ns) = totals(&snap, LogCpuStage::Put);
            assert_eq!(put_ns, 0);
            // Each attempt parks at most at its PUT and its backoff sleep.
            let attempts = u64::from(max_attempts) + 1;
            assert!(
                (1..=2 * attempts).contains(&put_samples),
                "PUT polls {put_samples} outside 1..={}",
                2 * attempts
            );
            assert_eq!(snap.get(LogCpuStage::CommitBuild), None);
            assert_eq!(snap.get(LogCpuStage::CommitPublish), None);
        }

        /// A stream-id collision refuses the object at `finish`: like
        /// `encode`, no `encode_job` sample and none of its nested stages.
        /// The refused job's CPU is still carved out of the flush task.
        #[tokio::test]
        async fn a_stream_id_collision_records_no_encode_job() {
            let c = cpu_harness(flush_on_first(), Arc::new(MemoryStore::new()), None);
            let good = norm_record(&[("service.name", "api")], "scope", 1_000, "x");
            let mut collider = good.clone();
            collider.stream_attrs = b"deliberately-different-attrs".as_slice().into();
            let (ack_tx, ack_rx) = oneshot::channel();
            c.h.tx
                .send(LogShardMsg::Write {
                    arrival: false,
                    tenant: TenantId::new("acme"),
                    records: vec![good, collider].into(),
                    ack: Some(ack_tx),
                    charge: None,
                })
                .await
                .expect("send write");
            let err = ack_rx
                .await
                .expect("ack sender not dropped")
                .expect_err("a stream-id collision fails the flush");
            assert!(matches!(err, LogWriteError::StreamIdCollision(_)));
            assert_eq!(c.h.metrics.snapshot().stream_id_collisions, 1);
            c.h.shutdown().await;

            let snap = c.timings.cpu_snapshot();
            assert_eq!(
                snap.stages().collect::<Vec<_>>(),
                vec![LogCpuStage::FlushTask, LogCpuStage::Merge],
                "a refused encode records none of its stages"
            );
            assert_eq!(totals(&snap, LogCpuStage::FlushTask).1, 0);
            assert_eq!(totals(&snap, LogCpuStage::Merge), (1, MERGE_NS));
        }
    }

    /// Rows [`interleaved_writes`] sends in buffered and in strict mode. They
    /// differ, so a count of the strict rows, of every row, of flushes or of
    /// batches cannot read as the buffered count.
    const BUFFERED_ROWS: u64 = 7;
    const STRICT_ROWS: u64 = 5;

    const LOST_LINE: &str = "dropped rows acknowledged in buffered mode";

    /// The router path [`interleaved_writes`] sends its writes down.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Path {
        /// [`crate::LogIngestRouter::submit`].
        Rows,
        /// [`crate::LogIngestRouter::submit_columnar`].
        Columnar,
        /// [`crate::LogIngestRouter::submit_pieces`].
        Pieces,
        /// The first and last write as rows and the two between as columns, so
        /// each shape carries a buffered and a strict write, and the buffer
        /// converts rows both when they are buffered and when they arrive.
        Mixed,
    }

    impl Path {
        const ALL: [Path; 4] = [Path::Rows, Path::Columnar, Path::Pieces, Path::Mixed];

        /// The path of the `nth` interleaved write.
        fn of_write(self, nth: usize) -> Path {
            match self {
                Path::Mixed if nth == 0 || nth == 3 => Path::Rows,
                Path::Mixed => Path::Columnar,
                path => path,
            }
        }
    }

    /// One shard that flushes only when a drain asks, with every retry
    /// immediate.
    fn drained_config() -> IngestConfig {
        IngestConfig {
            max_flush_delay_idle: Duration::from_secs(3600),
            put_retry_max_attempts: 3,
            put_retry_base_delay: Duration::ZERO,
            put_retry_max_delay: Duration::ZERO,
            ..no_size_flush(Duration::from_secs(3600))
        }
    }

    fn log_router(
        config: IngestConfig,
        store: Arc<dyn ObjectStoreBackend>,
        clock: Arc<dyn Clock>,
    ) -> LogIngestRouter {
        LogIngestRouter::new(config, store, clock, Arc::new(PendingAckBudget::new(0)))
    }

    fn rows_of(rows: u64) -> Vec<NormalizedLogRecord> {
        (0..rows)
            .map(|i| {
                norm_record(
                    &[("service.name", &format!("svc-{i}"))],
                    "scope",
                    1_000,
                    "x",
                )
            })
            .collect()
    }

    async fn submit_records<'a>(
        router: &'a LogIngestRouter,
        tenant: &str,
        path: Path,
        records: Vec<NormalizedLogRecord>,
        mode: WriteMode,
    ) -> LogSubmitted<'a> {
        let tenant = TenantId::new(tenant);
        let deadline = Duration::from_secs(60);
        let batch = || ColumnarLogBatch::try_from_rows(&records).expect("a batch");
        match path {
            Path::Rows | Path::Mixed => router
                .submit(tenant, records, mode, deadline)
                .await
                .expect("rows submitted"),
            Path::Columnar => router
                .submit_columnar(tenant, batch(), mode, deadline)
                .await
                .expect("a batch submitted"),
            Path::Pieces => router
                .submit_pieces(tenant, 1, vec![(0, batch())], mode, deadline, None)
                .await
                .expect("a piece submitted"),
        }
    }

    /// Four writes of tenant `acme` through the router, 3 buffered, 2 strict,
    /// 4 buffered and 3 strict rows, into one shard's one buffer, the last one
    /// built by `last`. Returns the strict ones.
    async fn interleaved_writes_ending(
        router: &LogIngestRouter,
        path: Path,
        last: impl Fn(u64) -> Vec<NormalizedLogRecord>,
    ) -> Vec<LogSubmitted<'_>> {
        let before = router.metrics().acked_rows().unwritten_signed();
        let mut strict = Vec::new();
        let (mut buffered_rows, mut strict_rows) = (0, 0);
        for (nth, (rows, mode)) in [
            (3, WriteMode::Buffered),
            (2, WriteMode::Strict),
            (4, WriteMode::Buffered),
            (3, WriteMode::Strict),
        ]
        .into_iter()
        .enumerate()
        {
            let records = if nth == 3 { last(rows) } else { rows_of(rows) };
            let path = path.of_write(nth);
            let submitted = submit_records(router, "acme", path, records, mode).await;
            if mode == WriteMode::Strict {
                strict.push(submitted);
                strict_rows += rows;
            } else {
                buffered_rows += rows;
            }
        }
        assert_eq!((buffered_rows, strict_rows), (BUFFERED_ROWS, STRICT_ROWS));
        assert_eq!(
            router.metrics().acked_rows().unwritten_signed() - before,
            BUFFERED_ROWS as i64,
            "the gauge rises by the buffered rows alone"
        );
        strict
    }

    async fn interleaved_writes(router: &LogIngestRouter, path: Path) -> Vec<LogSubmitted<'_>> {
        interleaved_writes_ending(router, path, rows_of).await
    }

    /// Asserts every strict write of [`interleaved_writes`] was answered with
    /// an error `expected` accepts.
    async fn assert_strict_errors(
        label: &str,
        strict: Vec<LogSubmitted<'_>>,
        expected: impl Fn(&LogWriteError) -> bool,
    ) {
        assert_eq!(strict.len(), 2);
        for submitted in strict {
            let err = submitted
                .acks()
                .await
                .expect_err("a strict write whose flush is lost fails");
            assert!(expected(&err), "{label}: unexpected {err:?}");
        }
    }

    /// The snapshot of `lost` rows under `cause` alone.
    fn only_lost(cause: AckedLossCause, lost: u64, unwritten: u64) -> AckedRowsSnapshot {
        AckedRowsSnapshot {
            lost_by_cause: AckedLossCause::ALL.map(|c| if c == cause { lost } else { 0 }),
            unwritten,
        }
    }

    /// Asserts one ERROR line per entry of `lost` with its tenant and rows,
    /// under `cause`, and no other loss line for that cause.
    fn assert_loss_lines(
        label: &str,
        capture: &WarnCapture,
        cause: AckedLossCause,
        lost: &[(&str, u64)],
    ) {
        let cause = format!("cause=\"{}\";", cause.as_str());
        let mut lines = capture.errors(LOST_LINE);
        lines.retain(|line| line.contains(&cause));
        assert_eq!(lines.len(), lost.len(), "{label}: {lines:?}");
        for (tenant, rows) in lost {
            let fields = format!(
                "tenant_hash={};{cause}rows={rows};",
                TenantId::new(*tenant).hash().to_hex(),
            );
            assert_eq!(
                lines
                    .iter()
                    .filter(|line| line.contains("signal=Logs;") && line.contains(&fields))
                    .count(),
                1,
                "{label}: no line with {fields} in {lines:?}"
            );
        }
    }

    /// Asserts the metrics snapshot counts exactly `lost` under `cause` and
    /// nothing under any other, that the gauge is back at 0, and that one
    /// ERROR line per tenant carries its rows.
    fn assert_lost(
        label: &str,
        metrics: &LogIngestMetrics,
        capture: &WarnCapture,
        cause: AckedLossCause,
        lost: &[(&str, u64)],
    ) {
        let total: u64 = lost.iter().map(|(_, rows)| rows).sum();
        assert_eq!(
            metrics.snapshot().acked_rows,
            only_lost(cause, total, 0),
            "{label}"
        );
        assert_eq!(metrics.acked_rows().unwritten_signed(), 0, "{label}");
        assert_eq!(capture.errors(LOST_LINE).len(), lost.len(), "{label}");
        assert_loss_lines(label, capture, cause, lost);
    }

    const ACME_LOST: &[(&str, u64)] = &[("acme", BUFFERED_ROWS)];

    fn is_abandoned(err: &LogWriteError) -> bool {
        matches!(err, LogWriteError::Abandoned(_))
    }

    /// Lets every other task on the test's thread run until none has work
    /// that needs no clock advance.
    async fn settle() {
        yields_until(|| false).await;
    }

    /// Longer than any flush lifetime, hour bound included, from
    /// [`BASE_NS`].
    const PAST_EVERY_BOUND_NS: i64 = 3 * 3_600_000_000_000;

    /// Steps back by more than the monotonic hold bound on every reading once
    /// armed.
    struct RecedingClock {
        now_ns: AtomicI64,
        step_ns: AtomicI64,
    }

    impl Clock for RecedingClock {
        fn now_ns(&self) -> i64 {
            self.now_ns
                .fetch_sub(self.step_ns.load(Ordering::SeqCst), Ordering::SeqCst)
        }
    }

    /// ADR-5479 decision 5: a lost flush counts the rows its buffer took from
    /// buffered writes, once for each cause the shard decides, through the
    /// real router and shard actor, for each path a write takes and for a
    /// buffer that mixes them. `merge_refused` is pinned by the four
    /// `merge_refused_*` tests.
    #[tokio::test]
    async fn abandoned_buffered_flush_counts_acked_rows() {
        for path in Path::ALL {
            retry_exhausted_counts_acked_rows(path, "/l0/").await;
            retry_exhausted_counts_acked_rows(path, "/c/").await;
            queue_deadline_counts_acked_rows(path).await;
            gate_deadline_counts_acked_rows(path).await;
            hour_bound_counts_acked_rows(path).await;
            stale_provisioning_counts_acked_rows(path).await;
            input_rejected_counts_acked_rows(path).await;
            gate_fault_counts_acked_rows(path, ravel_cpu_gate::CpuGateError::Panicked).await;
            gate_fault_counts_acked_rows(path, ravel_cpu_gate::CpuGateError::Cancelled).await;
            format_floor_at_open_counts_acked_rows(path).await;
            format_floor_at_grant_counts_acked_rows(path).await;
            compat_refused_counts_acked_rows(path, CompatStage::Grant).await;
            compat_refused_counts_acked_rows(path, CompatStage::DataPut).await;
            compat_refused_counts_acked_rows(path, CompatStage::CommitPut).await;
            compat_fence_failure_counts_acked_rows(path).await;
            compat_unencodable_counts_acked_rows(path).await;
            shutdown_residue_counts_acked_rows(path).await;
        }
    }

    async fn retry_exhausted_counts_acked_rows(path: Path, put: &str) {
        let label = format!("{path:?} {put}");
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::Transient("down".into())).with_key_contains(put),
        );
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), plan));
        let router = log_router(drained_config(), fault.clone(), TestClock::new(BASE_NS));
        let strict = interleaved_writes(&router, path).await;
        router.flush_all().await;
        assert_eq!(
            fault.fault_count(Op::Put, FaultKind::Transient),
            4,
            "{label}"
        );
        assert_strict_errors(&label, strict, is_abandoned).await;
        assert_eq!(router.metrics_snapshot().abandoned_retry_exhausted, 1);
        assert_lost(
            &label,
            router.metrics(),
            &capture,
            AckedLossCause::RetryExhausted,
            ACME_LOST,
        );
    }

    /// A zero flush lifetime puts the flush past its deadline at its first
    /// poll, before it takes a permit.
    async fn queue_deadline_counts_acked_rows(path: Path) {
        let label = format!("{path:?} queue deadline");
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let config = IngestConfig {
            max_flush_lifetime: Duration::ZERO,
            ..drained_config()
        };
        let router = log_router(
            config,
            Arc::new(MemoryStore::new()),
            TestClock::new(BASE_NS),
        );
        let strict = interleaved_writes(&router, path).await;
        router.flush_all().await;
        assert_strict_errors(&label, strict, |err| {
            matches!(err, LogWriteError::Abandoned(msg) if msg.contains("queued for a shard flush permit"))
        })
        .await;
        assert_eq!(router.metrics_snapshot().abandoned_queue_deadline, 1);
        assert_lost(
            &label,
            router.metrics(),
            &capture,
            AckedLossCause::QueueDeadline,
            ACME_LOST,
        );
    }

    fn one_permit_gate() -> Arc<ravel_cpu_gate::WriteGate> {
        Arc::new(ravel_cpu_gate::WriteGate::new(
            ravel_cpu_gate::CpuGateConfig {
                inline_floor_bytes: 0,
                ..ravel_cpu_gate::CpuGateConfig::with_permits(1)
            },
            Arc::new(ravel_cpu_gate::InstantClock::new()),
        ))
    }

    /// The flush's encode waits behind a job that holds the write gate's one
    /// permit until the flush's lifetime is over.
    async fn gate_deadline_counts_acked_rows(path: Path) {
        let label = format!("{path:?} gate deadline");
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let gate = one_permit_gate();
        let (release, parked) = std::sync::mpsc::channel::<()>();
        let blocker = tokio::spawn({
            let gate = Arc::clone(&gate);
            async move {
                gate.run(
                    WriteSite::OtapDecode,
                    ravel_cpu_gate::JobSize::Bytes(0),
                    move || {
                        let _ = parked.recv();
                    },
                )
                .await
            }
        });
        assert!(yields_until(|| gate.running() == 1).await);
        let clock = TestClock::new(BASE_NS);
        let router = log_router(
            drained_config(),
            Arc::new(MemoryStore::new()),
            clock.clone(),
        )
        .with_write_gate(Arc::clone(&gate));
        let strict = interleaved_writes(&router, path).await;
        tokio::join!(router.flush_all(), async {
            assert!(yields_until(|| gate.queued() == 1).await);
            clock.advance_ns(PAST_EVERY_BOUND_NS);
        });
        release.send(()).expect("the parked job waits");
        blocker.await.expect("joined").expect("the parked job ran");
        assert_strict_errors(
            &label,
            strict,
            |err| matches!(err, LogWriteError::Abandoned(msg) if msg == GATE_DEADLINE_MESSAGE),
        )
        .await;
        assert_lost(
            &label,
            router.metrics(),
            &capture,
            AckedLossCause::QueueDeadline,
            ACME_LOST,
        );
    }

    /// `parked`'s flush holds the shard's one permit until the clock is past
    /// the hour bound of `acme`'s flush behind it. `parked` is strict, so its
    /// own abandoned flush counts nothing.
    async fn hour_bound_counts_acked_rows(path: Path) {
        let label = format!("{path:?} hour bound");
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let config = IngestConfig {
            max_inflight_flushes: 1,
            ..drained_config()
        };
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        let gate = fault.hold(Op::Put, Some("/l0/".to_string()), Occurrence::Nth(1));
        let clock = TestClock::new(BASE_NS);
        let router = log_router(config, fault.clone(), clock.clone());
        let parked = submit_records(
            &router,
            "parked",
            path,
            rows_of(6),
            WriteMode::StrictArrival,
        )
        .await;
        gate.wait_until_held(1).await;
        let strict = interleaved_writes(&router, path).await;
        tokio::join!(router.flush_all(), async {
            let in_flight = || router.metrics_snapshot().in_flight_flushes_total;
            assert!(yields_until(|| in_flight() == 2).await);
            settle().await;
            clock.advance_ns(PAST_EVERY_BOUND_NS);
        });
        assert!(is_abandoned(&parked.acks().await.expect_err("abandoned")));
        assert_strict_errors(&label, strict, |err| {
            matches!(err, LogWriteError::Abandoned(msg) if msg.contains("ingest hour's flush bound"))
        })
        .await;
        let snap = router.metrics_snapshot();
        assert_eq!(
            (snap.abandoned_hour_bound, snap.abandoned_retry_exhausted),
            (1, 1)
        );
        assert_lost(
            &label,
            router.metrics(),
            &capture,
            AckedLossCause::HourBound,
            ACME_LOST,
        );
    }

    /// The tenant's provisioning record stops decoding after the writes, so
    /// no read confirms the view again.
    async fn stale_provisioning_counts_acked_rows(path: Path) {
        let label = format!("{path:?} stale provisioning");
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let config = IngestConfig {
            max_flush_lifetime: Duration::from_secs(60),
            ..drained_config()
        };
        let store = Arc::new(MemoryStore::new());
        let clock = TestClock::new(BASE_NS);
        let router = log_router(config, store.clone(), clock.clone());
        let strict = interleaved_writes(&router, path).await;
        store
            .put(
                &format!("t/{}/l/prov", TenantId::new("acme").hash().to_hex()),
                Bytes::from_static(b"not a provisioning record"),
                ravel_object_store::PutOptions::default(),
            )
            .await
            .expect("overwrite the provisioning record");
        settle().await;
        for _ in 0..3 {
            clock.advance_ns(PAST_EVERY_BOUND_NS);
            router.flush_all().await;
        }
        assert_strict_errors(
            &label,
            strict,
            |err| matches!(err, LogWriteError::Abandoned(msg) if msg == STALE_VIEW_ABANDONED),
        )
        .await;
        let snap = router.metrics_snapshot();
        assert_eq!(snap.abandoned_stale_provisioning, 1);
        assert!(snap.provisioning_read_failures_decode > 0);
        assert_lost(
            &label,
            router.metrics(),
            &capture,
            AckedLossCause::StaleProvisioning,
            ACME_LOST,
        );
    }

    /// The flush opens on a clock reading that names no ingest hour.
    async fn input_rejected_counts_acked_rows(path: Path) {
        let label = format!("{path:?} input rejected");
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let clock = TestClock::new(BASE_NS);
        let router = log_router(
            drained_config(),
            Arc::new(MemoryStore::new()),
            clock.clone(),
        );
        let strict = interleaved_writes(&router, path).await;
        settle().await;
        clock.now_ns.store(0, Ordering::SeqCst);
        router.flush_all().await;
        assert_strict_errors(&label, strict, |err| {
            matches!(err, LogWriteError::SegmentBuild(_))
        })
        .await;
        assert_eq!(router.metrics_snapshot().abandoned_input_rejected, 1);
        assert_lost(
            &label,
            router.metrics(),
            &capture,
            AckedLossCause::InputRejected,
            ACME_LOST,
        );
    }

    async fn data_objects(store: &dyn ObjectStoreBackend) -> usize {
        list_all(store, "t/")
            .await
            .expect("list")
            .iter()
            .filter(|o| o.key.contains("/l0/"))
            .count()
    }

    async fn gate_fault_counts_acked_rows(path: Path, injected: ravel_cpu_gate::CpuGateError) {
        let label = format!("{path:?} gate fault {injected:?}");
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let router = log_router(
            drained_config(),
            Arc::new(MemoryStore::new()),
            TestClock::new(BASE_NS),
        )
        .with_write_gate(one_permit_gate());
        router.write_gate.fail_next_encode(injected);
        let strict = interleaved_writes(&router, path).await;
        router.flush_all().await;
        assert_strict_errors(&label, strict, |err| {
            matches!(err, LogWriteError::ShardUnavailable)
        })
        .await;
        assert_eq!(router.metrics_snapshot().flush_gate_faults, 1);
        assert_lost(
            &label,
            router.metrics(),
            &capture,
            AckedLossCause::GateFault,
            ACME_LOST,
        );
    }

    /// The tenant's floor rises above this build after the writes, and a
    /// refused write refreshes the view the flush then opens on.
    async fn format_floor_at_open_counts_acked_rows(path: Path) {
        let label = format!("{path:?} floor at open");
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let acme = TenantId::new("acme");
        let family = FormatFamily::Rlog;
        let store = Arc::new(MemoryStore::new());
        provision(store.as_ref()).await;
        let floors = Arc::new(FormatFloorMetrics::default());
        let clock = TestClock::new(BASE_NS);
        let router = log_router(drained_config(), store.clone(), clock.clone())
            .with_format_floor_policy(FormatFloorPolicy::new(false, Arc::clone(&floors)));
        let strict = interleaved_writes(&router, path).await;
        ravel_catalog::raise_format_floor(
            store.as_ref(),
            &acme.hash(),
            Signal::Logs,
            family.as_str(),
            family.writable_version() + 1,
            ravel_catalog::FloorBasis {
                observed_entries: 0,
                observed_newest_created_unix_ns: 0,
                observed_shards: 1,
            },
            "test",
            BASE_NS,
        )
        .await
        .expect("raise floor");
        clock.advance_ns(61_000_000_000);
        router
            .write(
                acme,
                rows_of(2),
                WriteMode::Buffered,
                Duration::from_secs(60),
            )
            .await
            .expect_err("the refreshed view carries the floor");
        router.flush_all().await;
        assert_strict_errors(&label, strict, |err| {
            matches!(err, LogWriteError::BelowFormatFloor(_))
        })
        .await;
        assert_eq!(floors.refused(family), 2, "the write and the flush");
        assert_lost(
            &label,
            router.metrics(),
            &capture,
            AckedLossCause::FormatFloor,
            ACME_LOST,
        );
    }

    /// Creates tenant `acme`'s one-shard logs provisioning record.
    async fn provision(store: &dyn ObjectStoreBackend) {
        ravel_catalog::validate_or_adopt(
            store,
            &TenantId::new("acme").hash(),
            Signal::Logs,
            1,
            BASE_NS,
            ravel_catalog::AbsentPolicy::CreateFromConfig,
        )
        .await
        .expect("provision");
    }

    /// The flush opens at a version above the floor and is granted one below
    /// it. The scope is scripted, so the writes go to the actor directly and
    /// the test raises the gauge the router would have.
    async fn format_floor_at_grant_counts_acked_rows(path: Path) {
        let label = format!("{path:?} floor at grant");
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let rig = HandBackRig::with(ScanCheck::InScanSet, None, drained_config());
        let writing = FormatFamily::Rlog.writable_version();
        rig.scope.set_open_version(writing + 1);
        rig.scope.set_floor(FloorCheck::Refuse(BelowFormatFloor {
            family: FormatFamily::Rlog,
            floor: writing + 1,
            writing,
        }));
        let mut answers = Vec::new();
        for (nth, (rows, strict)) in [(3, false), (2, true), (4, false), (3, true)]
            .into_iter()
            .enumerate()
        {
            let shape = match path.of_write(nth) {
                Path::Rows => Shape::Rows,
                _ => Shape::Columns,
            };
            answers.extend(rig.write_rows(shape, rows_of(rows), strict).await);
        }
        rig.flush_now().await;
        for answer in answers {
            assert!(matches!(
                answer.await.expect("waiter answered"),
                Err(LogWriteError::BelowFormatFloor(_))
            ));
        }
        assert_eq!(rig.metrics.snapshot().flushes_manual, 1, "the flush opened");
        assert_lost(
            &label,
            &rig.metrics,
            &capture,
            AckedLossCause::FormatFloor,
            ACME_LOST,
        );
    }

    /// What the flush is about to do when its `sys/compat` view goes stale.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum CompatStage {
        /// Take its permit.
        Grant,
        /// Retry its data PUT, whose first attempt failed.
        DataPut,
        /// Attempt its commit PUT, the data object being stored.
        CommitPut,
    }

    /// A view of `store`, whose `sys/compat` is absent, read once.
    async fn absent_compat_view(
        store: &Arc<dyn ObjectStoreBackend>,
        clock: &Arc<CompatTestClock>,
    ) -> ravel_catalog::CompatView {
        let view = ravel_catalog::CompatView::new(
            Arc::clone(store),
            ravel_catalog::CompatKeys::from_file_keys(&[[4; 32]]).expect("one key"),
            clock.clone(),
        );
        view.refresh().await.expect("absent reads");
        view
    }

    /// The `sys/compat` view goes stale at `stage` and stays stale for the
    /// rest of the flush's lifetime.
    async fn compat_refused_counts_acked_rows(path: Path, stage: CompatStage) {
        let label = format!("{path:?} compat refused at {stage:?}");
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let plan = if stage == CompatStage::DataPut {
            let mut rule = Rule::new(Op::Put, ScriptedFault::Transient("down".into()))
                .with_key_contains("/l0/");
            rule.occurrence = Occurrence::Nth(1);
            FaultPlan::empty().with_rule(rule)
        } else {
            FaultPlan::empty()
        };
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), plan));
        let store: Arc<dyn ObjectStoreBackend> = fault.clone();
        provision(store.as_ref()).await;
        let compat_clock = Arc::new(CompatTestClock(AtomicI64::new(BASE_NS)));
        let view = absent_compat_view(&store, &compat_clock).await;
        let clock = TestClock::new(BASE_NS);
        let router = log_router(drained_config(), Arc::clone(&store), clock.clone())
            .with_compat_policy(Some(Arc::new(IngestCompatPolicy::new(
                view,
                compat_clock.clone(),
            ))))
            .expect("no publish bound");
        let strict = interleaved_writes(&router, path).await;
        let go_stale = || {
            compat_clock.0.fetch_add(
                ravel_catalog::compat::COMPAT_VIEW_HORIZON_NS,
                Ordering::SeqCst,
            )
        };
        let gate = (stage != CompatStage::Grant)
            .then(|| fault.hold(Op::Put, Some("/l0/".into()), Occurrence::Nth(1)));
        if gate.is_none() {
            go_stale();
        }
        tokio::join!(router.flush_all(), async {
            if let Some(gate) = &gate {
                gate.wait_until_held(1).await;
                go_stale();
                assert!(gate.release(gate.held()[0]));
            }
            settle().await;
            clock.advance_ns(PAST_EVERY_BOUND_NS);
        });
        assert_strict_errors(&label, strict, |err| {
            matches!(err, LogWriteError::CompatRefused(_))
        })
        .await;
        assert_eq!(
            (
                data_objects(store.as_ref()).await,
                fault.fault_count(Op::Put, FaultKind::Transient)
            ),
            match stage {
                CompatStage::Grant => (0, 0),
                CompatStage::DataPut => (0, 1),
                CompatStage::CommitPut => (1, 0),
            },
            "{label}"
        );
        assert_eq!(
            router.metrics_snapshot().compat_publish_refused.view_stale,
            1
        );
        assert_lost(
            &label,
            router.metrics(),
            &capture,
            AckedLossCause::CompatRefused,
            ACME_LOST,
        );
    }

    /// The flush's version needs the bucket fenced first, and the fence's PUT
    /// does not return inside the flush's lifetime.
    async fn compat_fence_failure_counts_acked_rows(path: Path) {
        let label = format!("{path:?} compat fence");
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let (fault, _compat_clock, policy) =
            above_baseline(&TenantId::new("acme"), Signal::Logs, FormatFamily::Rlog).await;
        let clock = TestClock::new(BASE_NS);
        let router = log_router(drained_config(), fault.clone(), clock.clone())
            .with_compat_policy(Some(policy))
            .expect("no publish bound");
        let strict = interleaved_writes(&router, path).await;
        let gate = fault.hold(Op::Put, Some("/prov".into()), Occurrence::Nth(1));
        tokio::join!(router.flush_all(), async {
            gate.wait_until_held(1).await;
            clock.advance_ns(PAST_EVERY_BOUND_NS);
        });
        assert_strict_errors(&label, strict, |err| {
            matches!(err, LogWriteError::CompatRefused(_))
        })
        .await;
        let refused = router.metrics_snapshot().compat_publish_refused;
        assert_eq!((refused.fence_failed, refused.total()), (1, 1));
        assert_lost(
            &label,
            router.metrics(),
            &capture,
            AckedLossCause::CompatRefused,
            ACME_LOST,
        );
    }

    /// The policy grants a version the RLOG writer cannot encode.
    async fn compat_unencodable_counts_acked_rows(path: Path) {
        const NO_SUCH_VERSION: u16 = 200;
        let label = format!("{path:?} compat unencodable");
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        provision(store.as_ref()).await;
        let compat_clock = Arc::new(CompatTestClock(AtomicI64::new(BASE_NS)));
        let view = absent_compat_view(&store, &compat_clock).await;
        let policy = IngestCompatPolicy::new(view, compat_clock.clone()).with_family_versions(
            FormatFamily::Rlog,
            vec![NO_SUCH_VERSION],
            NO_SUCH_VERSION,
        );
        let router = log_router(drained_config(), store, TestClock::new(BASE_NS))
            .with_compat_policy(Some(Arc::new(policy)))
            .expect("no publish bound");
        let strict = interleaved_writes(&router, path).await;
        router.flush_all().await;
        assert_strict_errors(&label, strict, |err| {
            matches!(err, LogWriteError::CompatRefused(_))
        })
        .await;
        assert_eq!(router.metrics_snapshot().compat_publish_refused.total(), 1);
        assert_lost(
            &label,
            router.metrics(),
            &capture,
            AckedLossCause::CompatRefused,
            ACME_LOST,
        );
    }

    /// Every flush of the drain is refused by a clock that keeps stepping
    /// back. The refusals before the teardown answer the strict waiters and
    /// leave their rows buffered, so the residue has no waiter and still
    /// counts only the buffered rows, one line per tenant.
    async fn shutdown_residue_counts_acked_rows(path: Path) {
        let label = format!("{path:?} shutdown residue");
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let clock = Arc::new(RecedingClock {
            now_ns: AtomicI64::new(BASE_NS),
            step_ns: AtomicI64::new(0),
        });
        let config = IngestConfig {
            flush_tick: Duration::from_secs(3600),
            ..drained_config()
        };
        let router = log_router(config, Arc::new(MemoryStore::new()), clock.clone());
        let metrics = router.metrics_handle();
        // One commit arms the monotonic floor the later readings fall below.
        submit_records(&router, "acme", path, rows_of(1), WriteMode::StrictArrival)
            .await
            .acks()
            .await
            .expect("commits");
        let strict = interleaved_writes(&router, path).await;
        drop(submit_records(&router, "beta", path, rows_of(2), WriteMode::Buffered).await);
        clock
            .step_ns
            .store(MAX_FLUSH_CLOCK_HOLD_NS + 1, Ordering::SeqCst);
        router.flush_all().await;
        assert_strict_errors(&label, strict, is_abandoned).await;
        assert_eq!(
            metrics.snapshot().acked_rows,
            AckedRowsSnapshot {
                unwritten: BUFFERED_ROWS + 2,
                ..Default::default()
            },
            "a refused flush keeps its rows and counts nothing"
        );
        router.shutdown().await;
        assert_eq!(metrics.snapshot().flush_all_residue_tenants, 2);
        assert_lost(
            &label,
            &metrics,
            &capture,
            AckedLossCause::ShutdownResidue,
            &[("acme", BUFFERED_ROWS), ("beta", 2)],
        );
    }

    const STAMPED_AT_BASE: HandBackArrival = HandBackArrival {
        oldest_arrival_ns: Some(BASE_NS),
        min_ingest_ts_ns: Some(BASE_NS),
        max_ingest_ts_ns: Some(BASE_NS),
    };

    fn runs_of(runs: &[(u64, bool)]) -> AckedRuns {
        let mut acked = AckedRuns::default();
        for (rows, buffered) in runs {
            acked.push(*rows, *buffered);
        }
        acked
    }

    /// The encode, the data key and the commit record can each refuse a flush
    /// that opened. A write through the router does not reach these, so each
    /// case feeds the actor one crafted hand-back of 7 buffered and 5 strict rows.
    #[tokio::test]
    async fn a_flush_that_cannot_be_built_counts_acked_rows() {
        let mut surplus_blob = ColumnarLogBatch::try_from_rows(&rows_of(12)).expect("a batch");
        surplus_blob.stream_attrs.push(b"surplus".to_vec());
        // Arrival stamps out of order invert the commit record's ingest range.
        let inverted = HandBackArrival {
            max_ingest_ts_ns: Some(BASE_NS - 1),
            ..STAMPED_AT_BASE
        };
        for (label, shard, payload, arrival, stored) in [
            (
                "encode",
                0,
                FlushPayload::Columnar(vec![surplus_blob]),
                STAMPED_AT_BASE,
                0,
            ),
            // A shard index past the four digits an object key holds.
            (
                "data key",
                10_000,
                FlushPayload::Rows(rows_of(12)),
                STAMPED_AT_BASE,
                0,
            ),
            (
                "commit record",
                0,
                FlushPayload::Rows(rows_of(12)),
                inverted,
                1,
            ),
        ] {
            let capture = WarnCapture::default();
            let _guard = capture.install();
            let rig = HandBackRig::on_shard(shard, Arc::default());
            let acked = runs_of(&[(3, true), (2, false), (4, true), (3, false)]);
            rig.metrics
                .acked_rows()
                .raise_unwritten(BUFFERED_ROWS)
                .enqueued();
            let msg = LogShardMsg::HandBack {
                tenant: TenantId::new("acme"),
                payload,
                acked,
                charges: Vec::new(),
                arrival,
                unwritten: HandedArrival::untracked(),
            };
            assert!(rig.tx.send(msg).await.is_ok());
            rig.flush_now().await;
            let snap = rig.metrics.snapshot();
            assert_eq!(
                (snap.flushes_manual, snap.abandoned_input_rejected),
                (1, 1),
                "{label}"
            );
            assert_eq!(data_objects(rig.store.as_ref()).await, stored, "{label}");
            assert_lost(
                label,
                &rig.metrics,
                &capture,
                AckedLossCause::InputRejected,
                ACME_LOST,
            );
        }
    }

    /// `rows` rows whose first one carries [`rows_of`]'s first stream id under
    /// another blob.
    fn colliding_rows(rows: u64) -> Vec<NormalizedLogRecord> {
        let mut records = rows_of(rows);
        records[0] = colliding_with(&records, 1_000);
        records
    }

    /// `merge_refused`, first case: the flush finds two blobs for one stream
    /// id. Rows and columns of one buffer are checked against each other when
    /// they meet, so a mixed buffer refuses the write instead (the next test).
    #[tokio::test]
    async fn merge_refused_at_flush_counts_acked_rows() {
        for path in [Path::Rows, Path::Columnar, Path::Pieces] {
            let label = format!("{path:?} collision");
            let capture = WarnCapture::default();
            let _guard = capture.install();
            let router = log_router(
                drained_config(),
                Arc::new(MemoryStore::new()),
                TestClock::new(BASE_NS),
            );
            let strict = interleaved_writes_ending(&router, path, colliding_rows).await;
            router.flush_all().await;
            assert_strict_errors(&label, strict, |err| {
                matches!(err, LogWriteError::StreamIdCollision(_))
            })
            .await;
            let snap = router.metrics_snapshot();
            assert_eq!(snap.stream_id_collisions, 1, "{label}");
            assert_eq!(snap.lines_refused_without_waiter.total(), 0, "{label}");
            assert_lost(
                &label,
                router.metrics(),
                &capture,
                AckedLossCause::MergeRefused,
                ACME_LOST,
            );
        }
    }

    /// `merge_refused`, second case: a buffer of the other shape refuses a
    /// write at admission. The 4 rows of the buffered one are counted at once,
    /// beside the lines counter; the 2 of the strict one are not. The buffer
    /// gained neither, so its own later loss counts the 3 rows it took.
    #[tokio::test]
    async fn merge_refused_at_admission_counts_acked_rows() {
        for (first, second) in [
            (Path::Rows, Path::Columnar),
            (Path::Rows, Path::Pieces),
            (Path::Columnar, Path::Rows),
            (Path::Pieces, Path::Rows),
        ] {
            let label = format!("{first:?} then {second:?}");
            let capture = WarnCapture::default();
            let _guard = capture.install();
            let clock = TestClock::new(BASE_NS);
            let router = log_router(
                drained_config(),
                Arc::new(MemoryStore::new()),
                clock.clone(),
            );
            let send = |path, records, mode| submit_records(&router, "acme", path, records, mode);
            drop(send(first, rows_of(3), WriteMode::Buffered).await);
            drop(send(second, colliding_rows(4), WriteMode::Buffered).await);
            let strict = send(second, colliding_rows(2), WriteMode::Strict).await;
            assert!(matches!(
                strict.acks().await,
                Err(LogWriteError::StreamIdCollision(_))
            ));
            let snap = router.metrics_snapshot();
            assert_eq!(snap.lines_refused_without_waiter.total(), 4, "{label}");
            assert_eq!(
                snap.acked_rows,
                only_lost(AckedLossCause::MergeRefused, 4, 3),
                "{label}"
            );
            assert_loss_lines(
                &label,
                &capture,
                AckedLossCause::MergeRefused,
                &[("acme", 4)],
            );

            clock.now_ns.store(0, Ordering::SeqCst);
            router.flush_all().await;
            let acked = router.metrics_snapshot().acked_rows;
            assert_eq!(
                (
                    acked.lost(AckedLossCause::MergeRefused),
                    acked.lost(AckedLossCause::InputRejected),
                ),
                (4, 3),
                "{label}"
            );
            assert_eq!(router.metrics().acked_rows().unwritten_signed(), 0);
            assert_loss_lines(
                &label,
                &capture,
                AckedLossCause::InputRejected,
                &[("acme", 3)],
            );
        }
    }

    /// `merge_refused`, third case: a retired shard hands back a buffer of 6
    /// buffered and 3 strict rows of one stream, and the target, shard 1,
    /// holds that stream under another blob in the other shape. The target
    /// counts the 6, keeps its own 2 buffered rows and commits them.
    #[tokio::test]
    async fn merge_refused_at_a_hand_back_target_counts_acked_rows() {
        for (shape, held) in [(Shape::Rows, Shape::Columns), (Shape::Columns, Shape::Rows)] {
            let label = format!("{shape:?} into {held:?}");
            let capture = WarnCapture::default();
            let _guard = capture.install();
            let source = HandBackRig::new(None);
            let target = HandBackRig::on_shard(1, Arc::clone(&source.metrics));
            source.scope.set(HAND_BACK, Some(target.tx.clone()));
            let one_stream = |rows| vec![colliding_rows(1).remove(0); rows];
            target.write_rows(held, rows_of(2), false).await;
            let mut answers = Vec::new();
            for (rows, strict) in [(2, false), (3, true), (4, false)] {
                answers.extend(source.write_rows(shape, one_stream(rows), strict).await);
            }
            source.flush_now().await;
            for answer in answers {
                assert!(is_abandoned(
                    &answer
                        .await
                        .expect("waiter answered")
                        .expect_err("abandoned")
                ));
            }
            target.flush_now().await;
            let snap = source.metrics.snapshot();
            assert_eq!(snap.lines_refused_without_waiter.total(), 9, "{label}");
            assert_lost(
                &label,
                &source.metrics,
                &capture,
                AckedLossCause::MergeRefused,
                &[("acme", 6)],
            );
            let lines = capture.errors(LOST_LINE);
            assert!(lines[0].contains("shard=1;"), "{label}: {lines:?}");
            assert_eq!(data_objects(target.store.as_ref()).await, 1, "{label}");
        }
    }

    /// `merge_refused`, fourth case: a buffered batch the hand-back cannot
    /// split by stream. The router's checks keep such a batch out, so the test
    /// sends it to the actor. Its 4 buffered rows are counted, a malformed
    /// strict batch counts nothing, and the batches between them keep their
    /// own flags.
    #[tokio::test]
    async fn merge_refused_at_a_failed_columnar_split_counts_acked_rows() {
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let (target, mut inbox) = mpsc::channel(4);
        let rig = HandBackRig::new(Some(target));
        let mut answers = Vec::new();
        for (rows, strict, malformed) in [
            (2, true, false),
            (4, false, true),
            (3, false, false),
            (5, true, true),
            (6, false, false),
        ] {
            let mut batch = ColumnarLogBatch::try_from_rows(&rows_of(rows)).expect("a batch");
            if malformed {
                batch.stream_attrs.push(b"surplus".to_vec());
            }
            answers.extend(rig.write_batch(batch, strict).await);
        }
        rig.flush_now().await;
        assert_eq!(
            rig.metrics.snapshot().acked_rows,
            only_lost(AckedLossCause::MergeRefused, 4, 9)
        );
        assert_loss_lines(
            "split",
            &capture,
            AckedLossCause::MergeRefused,
            &[("acme", 4)],
        );
        let (mut rows, mut buffered) = (0, 0);
        while let Ok(msg) = inbox.try_recv() {
            if let LogShardMsg::HandBack { payload, acked, .. } = msg {
                rows += payload.row_count();
                assert_eq!(acked.row_flags().count() as u64, payload.row_count());
                buffered += acked.buffered_rows();
            }
        }
        assert_eq!((rows, buffered), (11, 9));
        assert_eq!(answers.len(), 2);
    }

    /// A hand-back refused after its first batch merged keeps that batch's
    /// flags with its rows and reports the buffered rows of the rest. The
    /// refusal is injected through the per-batch step, which no shipped input
    /// refuses after the conversion.
    #[test]
    fn a_hand_back_refused_partway_counts_only_the_rows_it_did_not_merge() {
        let batch = |rows| ColumnarLogBatch::try_from_rows(&rows_of(rows)).expect("a batch");
        let mut buf = LogTenantBuf::default();
        buf.merge_columnar(batch(2), BASE_NS, &LogIngestMetrics::default())
            .expect("merges");
        buf.acked.push(2, false);
        let held = buf.record_count();
        let mut calls = 0;
        buf.merge_hand_back_batches(vec![batch(4), batch(5)], |buf, batch| {
            calls += 1;
            if calls == 2 {
                return Err(MergeRefusal {
                    reason: LinesRefusedReason::StreamCollisionAcrossShapes,
                    error: LogWriteError::StreamIdCollision("injected".into()),
                });
            }
            buf.merge_columnar_unstamped(batch, None)
        })
        .expect_err("the second batch is refused");
        let acked = runs_of(&[(3, true), (2, false), (4, true)]);
        assert_eq!(buf.keep_merged_flags(held, &acked), 4);
        assert_eq!(buf.acked, runs_of(&[(2, false), (3, true), (1, false)]));
        assert_eq!(buf.record_count(), 6);
    }

    /// A strict waiter answered `Abandoned` at the deferral cap leaves its
    /// rows buffered, so the later loss of that buffer, with no waiter left,
    /// counts the buffered writes' rows alone.
    #[tokio::test]
    async fn a_loss_after_the_deferral_cap_answered_the_waiters_counts_buffered_rows() {
        for path in Path::ALL {
            let label = format!("{path:?} deferral cap");
            let capture = WarnCapture::default();
            let _guard = capture.install();
            let config = IngestConfig {
                max_flush_delay: Duration::from_millis(50),
                max_inflight_flushes: 1,
                ..drained_config()
            };
            let fault = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
            let gate = fault.hold(Op::Put, Some("/l0/".to_string()), Occurrence::Nth(1));
            let clock = TestClock::new(BASE_NS);
            let router = log_router(config, fault.clone(), clock.clone());
            let parked =
                submit_records(&router, "acme", path, rows_of(1), WriteMode::StrictArrival).await;
            gate.wait_until_held(1).await;
            let strict = interleaved_writes(&router, path).await;
            settle().await;
            clock.advance_ns(60_000_000);
            let deferred = || router.metrics_snapshot().flush_trigger_deferred_total;
            assert!(
                yields_until(|| deferred() > 0).await,
                "acme is at its flush share"
            );
            clock.advance_ns(config.flush_deferral_cap_ns());
            assert_strict_errors(
                &label,
                strict,
                |err| matches!(err, LogWriteError::Abandoned(msg) if msg == DEFERRAL_CAP_ABANDONED),
            )
            .await;
            assert_eq!(
                router.metrics_snapshot().acked_rows,
                AckedRowsSnapshot {
                    unwritten: BUFFERED_ROWS,
                    ..Default::default()
                },
                "every row is still buffered"
            );

            assert!(gate.release(gate.held()[0]));
            parked.acks().await.expect("the held flush commits");
            clock.now_ns.store(0, Ordering::SeqCst);
            router.flush_all().await;
            assert_lost(
                &label,
                router.metrics(),
                &capture,
                AckedLossCause::InputRejected,
                ACME_LOST,
            );
        }
    }

    /// A published flush of buffered and strict rows counts nothing and
    /// returns the gauge to 0.
    #[tokio::test]
    async fn a_published_flush_counts_no_lost_rows_and_lowers_the_gauge() {
        for path in Path::ALL {
            let capture = WarnCapture::default();
            let _guard = capture.install();
            let router = log_router(
                drained_config(),
                Arc::new(MemoryStore::new()),
                TestClock::new(BASE_NS),
            );
            let strict = interleaved_writes(&router, path).await;
            assert_eq!(
                router.metrics_snapshot().acked_rows.unwritten,
                BUFFERED_ROWS
            );
            router.flush_all().await;
            for submitted in strict {
                submitted.acks().await.expect("the flush commits");
            }
            assert_eq!(
                router.metrics_snapshot().acked_rows,
                AckedRowsSnapshot::default()
            );
            assert_eq!(router.metrics().acked_rows().unwritten_signed(), 0);
            assert!(capture.errors(LOST_LINE).is_empty());
        }
    }

    type Answer = oneshot::Receiver<Result<CommitToken, LogWriteError>>;

    impl HandBackRig {
        /// A rig whose actor is shard `shard`, in scope, over `metrics`: a
        /// hand-back target shares its source's, as two sets of one router do.
        fn on_shard(shard: u32, metrics: Arc<LogIngestMetrics>) -> Self {
            let scope = crate::generation::ScriptedScope::new(ScanCheck::InScanSet, None);
            let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
            let clock = TestClock::new(BASE_NS);
            let (tx, rx) = mpsc::channel(64);
            let mut actor = Self::actor(
                drained_config(),
                scope.clone(),
                Arc::clone(&store),
                Arc::clone(&metrics),
                clock.clone(),
                rx,
            );
            actor.shard = shard;
            Arc::get_mut(&mut actor.ctx)
                .expect("no flush holds the context yet")
                .shard = shard;
            HandBackRig {
                tx,
                scope,
                metrics,
                store,
                budget: IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(1 << 30)),
                clock,
                task: tokio::spawn(actor.run()),
            }
        }

        /// Sends `records` of tenant `acme` as one write of `shape`, returning
        /// a strict one's answer, and raises the gauge a buffered one raises
        /// in the router.
        async fn write_rows(
            &self,
            shape: Shape,
            records: Vec<NormalizedLogRecord>,
            strict: bool,
        ) -> Option<Answer> {
            if shape == Shape::Columns {
                let batch = ColumnarLogBatch::try_from_rows(&records).expect("a batch");
                return self.write_batch(batch, strict).await;
            }
            let rows = records.len() as u64;
            self.send_write(rows, strict, |ack| LogShardMsg::Write {
                arrival: false,
                tenant: TenantId::new("acme"),
                records: records.into(),
                ack,
                charge: None,
            })
            .await
        }

        /// [`Self::write_rows`] for one columnar batch.
        async fn write_batch(&self, batch: ColumnarLogBatch, strict: bool) -> Option<Answer> {
            self.send_write(batch.num_rows as u64, strict, |ack| {
                LogShardMsg::WriteColumnar {
                    arrival: false,
                    tenant: TenantId::new("acme"),
                    batch: Box::new(batch),
                    ack,
                    charge: None,
                }
            })
            .await
        }

        async fn send_write(
            &self,
            rows: u64,
            strict: bool,
            msg: impl FnOnce(Option<LogAck>) -> LogShardMsg,
        ) -> Option<Answer> {
            let (ack, answer) = oneshot::channel();
            if !strict {
                self.metrics.acked_rows().raise_unwritten(rows).enqueued();
            }
            assert!(self.tx.send(msg(strict.then_some(ack))).await.is_ok());
            strict.then_some(answer)
        }
    }

    /// The body of every row of `payload`, in its order.
    fn payload_bodies(payload: &FlushPayload) -> Vec<String> {
        match payload {
            FlushPayload::Rows(records) => records.iter().map(|r| r.body.clone()).collect(),
            FlushPayload::Columnar(batches) => batches
                .iter()
                .flat_map(|b| (0..b.num_rows).map(|row| b.body.get(row)))
                .map(|body| String::from_utf8(body.to_vec()).expect("utf-8"))
                .collect(),
        }
    }

    /// Handed-back rows stay in the oldest unwritten age while no actor has
    /// them. When the message dies with its target, they stay in it if a
    /// buffered-mode write brought them, as in the unwritten gauge.
    #[tokio::test]
    async fn handed_back_rows_keep_their_age_between_shards() {
        const SECOND: i64 = 1_000_000_000;
        let age = |rig: &HandBackRig| {
            let arrivals = rig.metrics.unwritten_arrivals();
            i64::try_from(arrivals.oldest_age_ns(rig.clock.as_ref())).expect("fits")
        };
        for strict in [false, true] {
            let (tx, mut inbox) = mpsc::channel(4);
            let source = HandBackRig::new(Some(tx));
            let _answer = source
                .write_rows(Shape::Columns, HandBackRig::six_records(), strict)
                .await;
            source.flush_now().await;
            source.clock.advance_ns(SECOND);
            assert_eq!(age(&source), SECOND, "in two messages");

            let target = HandBackRig::with(ScanCheck::InScanSet, None, drained_config());
            target.clock.advance_ns(SECOND);
            let handed = inbox.try_recv().expect("one message");
            assert!(target.tx.send(handed).await.is_ok());
            for _ in 0..100 {
                tokio::task::yield_now().await;
            }
            assert_eq!(age(&target), SECOND, "in the target's buffer");
            assert_eq!(age(&source), SECOND, "in the other message");
            target.flush_now().await;
            assert_eq!(age(&target), 0);

            assert_eq!(inbox.len(), 1);
            drop(inbox);
            assert_eq!(age(&source), if strict { 0 } else { SECOND });
        }

        // A full mailbox sends the rows back, and this shard writes them later.
        let (full, _full_inbox) = full_target();
        let source = HandBackRig::new(Some(full));
        source.scope.set_wait(false);
        let _answer = source
            .write_rows(Shape::Columns, HandBackRig::six_records(), false)
            .await;
        source.flush_now().await;
        source.clock.advance_ns(SECOND);
        assert_eq!(age(&source), SECOND, "back in the source's buffer");
        source.scope.set(ScanCheck::InScanSet, None);
        source.flush_now().await;
        assert_eq!(age(&source), 0);
    }

    /// A buffer of interleaved buffered and strict writes handed back to two
    /// targets, one of which refuses the send, splits its buffered total
    /// between them: each row's flag travels with it, and a later loss at the
    /// source, then at the target, counts its own share. Once for a buffer of
    /// rows and once for one of batches.
    #[tokio::test]
    async fn a_partial_hand_back_moves_the_buffered_rows_it_sends() {
        for shape in [Shape::Rows, Shape::Columns] {
            let capture = WarnCapture::default();
            let _guard = capture.install();
            let rig = HandBackRig::new(None);
            let (live, mut inbox) = mpsc::channel(4);
            let (full, _full_inbox) = full_target();
            rig.scope.set_split(HAND_BACK, vec![live, full]);
            rig.scope.set_wait(false);

            // The body marks the write's mode, so a row's flag can be checked
            // after it moved. `shares[target]` is (buffered, strict) rows.
            let writes: [(&[u8], bool); 5] = [
                (&[1, 2, 3], false),
                (&[4, 1, 5], true),
                (&[6, 2, 4, 1], false),
                (&[3, 6], true),
                (&[5, 5], false),
            ];
            let mut shares = [(0u64, 0u64); 2];
            let mut answers = Vec::new();
            for (streams, strict) in writes {
                let body = if strict { "strict" } else { "buffered" };
                let records: Vec<NormalizedLogRecord> = streams
                    .iter()
                    .map(|stream| {
                        let service = format!("svc-{stream}");
                        norm_record(&[("service.name", &service)], "scope", 1_000, body)
                    })
                    .collect();
                for record in &records {
                    let share = &mut shares[shard_for_log(&record.stream_id, 2) as usize];
                    if strict {
                        share.1 += 1;
                    } else {
                        share.0 += 1;
                    }
                }
                answers.extend(rig.write_rows(shape, records, strict).await);
            }
            let [(sent, sent_strict), (kept, kept_strict)] = shares;
            assert_eq!((sent + kept, sent_strict + kept_strict), (9, 5));
            assert!(
                sent > 0 && kept > 0 && sent != kept && sent_strict > 0 && kept_strict > 0,
                "both targets get rows of both modes: {shares:?}"
            );

            rig.flush_now().await;
            for answer in answers {
                assert!(is_abandoned(
                    &answer
                        .await
                        .expect("waiter answered")
                        .expect_err("abandoned")
                ));
            }
            let handed = inbox.try_recv().expect("the live target got its rows");
            assert!(inbox.try_recv().is_err(), "one message for one target");
            let LogShardMsg::HandBack { payload, acked, .. } = &handed else {
                panic!("expected a hand-back");
            };
            assert_eq!(acked.buffered_rows(), sent, "{shape:?}");
            assert_eq!(
                acked.row_flags().collect::<Vec<_>>(),
                payload_bodies(payload)
                    .iter()
                    .map(|body| body == "buffered")
                    .collect::<Vec<_>>(),
                "{shape:?}: each row brings its own flag"
            );
            assert_eq!(
                rig.metrics.snapshot().acked_rows,
                AckedRowsSnapshot {
                    unwritten: 9,
                    ..Default::default()
                },
                "a hand-back neither loses nor admits a row"
            );

            let target = HandBackRig::on_shard(0, Arc::clone(&rig.metrics));
            assert!(target.tx.send(handed).await.is_ok());

            rig.clock.now_ns.store(0, Ordering::SeqCst);
            rig.flush_now().await;
            let snap = rig.metrics.snapshot().acked_rows;
            assert_eq!(
                (snap.lost(AckedLossCause::InputRejected), snap.unwritten),
                (kept, sent),
                "{shape:?}: the source loses the rows it kept"
            );

            settle().await;
            target.clock.now_ns.store(0, Ordering::SeqCst);
            target.flush_now().await;
            assert_lost(
                "hand-back",
                &rig.metrics,
                &capture,
                AckedLossCause::InputRejected,
                &[("acme", kept), ("acme", sent)],
            );
        }
    }
}

#[cfg(test)]
mod inflight_guard_tests {
    use super::*;

    /// The log-pipeline counterpart of
    /// `crate::shard::inflight_guard_tests::a_flush_task_dropped_before_its_first_poll_leaves_the_gauge_balanced`.
    /// A flush task spawned and then dropped before its first poll has to leave
    /// the gauge exactly where it found it; pairing the `+1` and the `-1` in one
    /// value is what makes that hold, and the public reader's clamp at 0 is why
    /// this asserts on the raw signed count.
    #[test]
    fn a_flush_task_dropped_before_its_first_poll_leaves_the_gauge_balanced() {
        let metrics = Arc::new(LogIngestMetrics::new(1));
        assert_eq!(metrics.in_flight_flushes_signed(0), 0);

        let guard = InFlightFlushGuard::new(Arc::clone(&metrics), 0);
        assert_eq!(
            metrics.in_flight_flushes_signed(0),
            1,
            "the buffer has left the actor, so the flush counts as in flight"
        );

        let flush_task = async move {
            let _guard = guard;
        };
        drop(flush_task);

        assert_eq!(
            metrics.in_flight_flushes_signed(0),
            0,
            "the guard's own Drop ran, so the pair balanced"
        );
    }
}
