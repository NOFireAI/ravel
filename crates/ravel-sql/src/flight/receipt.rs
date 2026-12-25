//! The investigation receipt a Flight SQL statement's audit record carries
//! (ADR-5060 decision 8).
//!
//! What the statement read comes from the decoded client ticket, never from
//! the run, so the record of a statement that failed or was cancelled names
//! the same objects as the record of one that finished. The result is digested
//! batch by batch as the stream hands each one to the encoder, because no
//! place on this path ever holds the whole result.
//!
//! Nothing here resolves, fetches or fails. A field this path cannot supply is
//! left `None`, which the record names in `query.receipt.unknown`.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::Schema;
use ravel_maintain::receipt::{
    BudgetFigures, BudgetLimit, ErasureSet, ObjectSet, QueryReceipt, ReceiptCoverage,
    ReceiptOutcome, ReceiptResult, ReceiptTable, Refusal, ResultState, TableObjects,
    TenantReceiptKeys, WindowBasis,
};
use ravel_maintain::{QueryAuditSink, QueryStatus};
use ravel_query::erasure::ErasurePredicate;
use ravel_query::{ByteLimit, EngineConfig, RequestBudgets, RequestLimit};

use crate::error::{ErrorClass, SqlError};
use crate::executor::{SqlExecutor, TargetSignal};
use crate::flight_ticket::{FlightTicket, SegmentPin};
use crate::result_digest::{BatchDigester, RESULT_DIGEST_ROW_CAP};
use crate::statement::signal_table_name;

/// How a statement ended, as its caller saw it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StatementEnd {
    /// The stream reached its end with no error item.
    Finished,
    /// The caller received an error, before the stream or in it.
    Failed,
    /// The caller dropped the stream before its end.
    Canceled,
}

impl StatementEnd {
    /// `query.status`: `error` for every end but a clean one, as the audit
    /// guide's `query.outcome` row says, a client cancel included.
    pub(super) fn status(self) -> QueryStatus {
        match self {
            StatementEnd::Finished => QueryStatus::Ok,
            StatementEnd::Failed | StatementEnd::Canceled => QueryStatus::Error,
        }
    }
}

/// One statement's receipt while the statement runs. The stream feeds it
/// ([`Self::started`], [`Self::emitted`], [`Self::failed`]) and the audit
/// context reads it once, at the end ([`Self::finish`]).
pub(super) struct StatementReceipt {
    /// The fields the ticket supplies, which hold however the statement ends.
    pinned: QueryReceipt,
    /// The run's own figures, or `None` when the sink records nothing and no
    /// row is worth hashing.
    run: Option<Mutex<Run>>,
}

struct Run {
    /// The key of the result digest, or `None` when the process holds none.
    key: Option<[u8; 32]>,
    /// The most rows the digest covers.
    digest_row_cap: u64,
    /// Whether the statement got as far as a result stream.
    streaming: bool,
    /// `None` with no key, before the stream starts, and after a batch or a
    /// schema the encoding cannot carry.
    digester: Option<BatchDigester>,
    digested: u64,
    /// Rows handed to the encoder.
    rows: u64,
    /// The outcome of the error the statement failed with.
    failure: Option<ReceiptOutcome>,
}

impl StatementReceipt {
    /// The receipt of the statement `ticket` pins, running under `ceiling` as
    /// the ticket's budgets lower it, for a record that goes to `sink`.
    pub(super) fn of(
        ticket: &FlightTicket,
        ceiling: &EngineConfig,
        sink: &dyn QueryAuditSink,
    ) -> Arc<Self> {
        Self::with_row_cap(ticket, ceiling, sink, RESULT_DIGEST_ROW_CAP as u64)
    }

    fn with_row_cap(
        ticket: &FlightTicket,
        ceiling: &EngineConfig,
        sink: &dyn QueryAuditSink,
        digest_row_cap: u64,
    ) -> Arc<Self> {
        if !sink.records() {
            return Arc::new(StatementReceipt {
                pinned: QueryReceipt {
                    window_basis: Some(WindowBasis::Pinned),
                    ..QueryReceipt::default()
                },
                run: None,
            });
        }
        let keys = sink
            .receipt_keys()
            .map(|keys| keys.for_tenant(&ticket.tenant));
        Arc::new(StatementReceipt {
            pinned: pinned(ticket, ceiling, keys.as_ref()),
            run: Some(Mutex::new(Run {
                key: keys.map(|keys| keys.result),
                digest_row_cap,
                streaming: false,
                digester: None,
                digested: 0,
                rows: 0,
                failure: None,
            })),
        })
    }

    fn run(&self) -> Option<MutexGuard<'_, Run>> {
        self.run
            .as_ref()
            .map(|run| run.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// The statement has a result stream, of `schema`.
    pub(super) fn started(&self, schema: &Schema) {
        if let Some(mut run) = self.run() {
            run.streaming = true;
            run.digester = run
                .key
                .and_then(|key| known(BatchDigester::new(key, schema)));
        }
    }

    /// `batch` is about to be handed to the encoder.
    pub(super) fn emitted(&self, batch: &RecordBatch) {
        if let Some(mut run) = self.run() {
            run.emitted(batch);
        }
    }

    /// The caller is about to be handed `err`.
    pub(super) fn failed(&self, err: &SqlError) {
        if let Some(mut run) = self.run() {
            run.failure = Some(outcome_of(err));
        }
    }

    /// The receipt of the statement, which ended as `end`. Called once: the
    /// digest is finalised here, over every batch emitted so far.
    pub(super) fn finish(&self, end: StatementEnd) -> QueryReceipt {
        let Some(mut run) = self.run() else {
            return self.pinned.clone();
        };
        QueryReceipt {
            // A statement reads one cluster, so an answer is a whole one.
            coverage: (end == StatementEnd::Finished).then_some(ReceiptCoverage::Complete),
            outcome: Some(match end {
                StatementEnd::Finished => ReceiptOutcome::Ok,
                StatementEnd::Failed => run.failure.unwrap_or(ReceiptOutcome::Error),
                StatementEnd::Canceled => ReceiptOutcome::Canceled,
            }),
            result: Some(run.result(end)),
            ..self.pinned.clone()
        }
    }
}

impl Run {
    fn emitted(&mut self, batch: &RecordBatch) {
        self.rows += batch.num_rows() as u64;
        let left = self.digest_row_cap.saturating_sub(self.digested);
        let take = (batch.num_rows() as u64).min(left);
        if take == 0 {
            return;
        }
        if let Some(mut digester) = self.digester.take() {
            // At most the batch's own row count.
            let covered = batch.slice(0, take as usize);
            self.digester = known(digester.update(&covered)).map(|()| digester);
            self.digested += take;
        }
    }

    fn result(&mut self, end: StatementEnd) -> ReceiptResult {
        if !self.streaming {
            return ReceiptResult {
                state: ResultState::None,
                digest: None,
                rows: None,
                unstable: None,
            };
        }
        let digest = self.digester.take().map(BatchDigester::finish);
        let state = if end != StatementEnd::Finished {
            ResultState::Incomplete
        } else if self.key.is_none() {
            ResultState::NoKey
        } else if digest.is_some_and(|digest| digest.rows < self.rows) {
            ResultState::TruncatedDigest
        } else {
            ResultState::Complete
        };
        ReceiptResult {
            state,
            digest,
            rows: Some(self.rows),
            unstable: None,
        }
    }
}

/// `result`, or `None` for a result the digest's encoding cannot carry.
fn known<T, E: std::fmt::Display>(result: Result<T, E>) -> Option<T> {
    result
        .inspect_err(|error| tracing::debug!(%error, "Flight SQL receipt has no result digest"))
        .ok()
}

/// The fields `ticket` supplies.
fn pinned(
    ticket: &FlightTicket,
    ceiling: &EngineConfig,
    keys: Option<&TenantReceiptKeys>,
) -> QueryReceipt {
    let tables = tables_read(ticket);
    let keys_of = |pins: &[SegmentPin]| ObjectSet::of(object_keys(pins));
    QueryReceipt {
        window_basis: Some(WindowBasis::Pinned),
        // A Parquet table's files are in no segment pin, so a set that left
        // them out would pass for the whole.
        objects: tables
            .as_ref()
            .filter(|_| ticket.parquet_tables.is_empty())
            .map(|tables| {
                ObjectSet::of(tables.iter().flat_map(|table| object_keys(table.segments)))
            }),
        tables: tables.as_ref().and_then(|tables| {
            tables
                .iter()
                .map(|table| {
                    Some(TableObjects {
                        table: ReceiptTable::from_name(signal_table_name(table.signal)?)?,
                        objects: keys_of(table.segments),
                    })
                })
                .collect()
        }),
        erasure: tables.as_ref().map(|tables| {
            ErasureSet::of(
                keys.map(|keys| &keys.erasure),
                tables
                    .iter()
                    .flat_map(|table| table.pending_erasure)
                    .map(ErasurePredicate::canonical_bytes)
                    .collect(),
            )
        }),
        budgets_requested: Some(ticket.budgets.as_ref().map_or_else(Default::default, named)),
        budgets_enforced: Some(enforced(ticket.budgets.as_ref(), ceiling)),
        ..QueryReceipt::default()
    }
}

fn object_keys(pins: &[SegmentPin]) -> impl Iterator<Item = &str> {
    pins.iter().map(|pin| pin.data_object_key.as_str())
}

/// What a ticket pins for one signal table.
struct PinnedTable<'a> {
    signal: TargetSignal,
    segments: &'a [SegmentPin],
    pending_erasure: &'a [ErasurePredicate],
}

/// The signal tables the ticket's statement names, each with its pins: none
/// for a statement naming none, whose ticket still pins the default `samples`
/// snapshot it does not read. `None` when the statement does not parse.
fn tables_read(ticket: &FlightTicket) -> Option<Vec<PinnedTable<'_>>> {
    if !ticket.signal_groups.is_empty() {
        return Some(
            ticket
                .signal_groups
                .iter()
                .map(|group| PinnedTable {
                    signal: group.signal,
                    segments: &group.segments,
                    pending_erasure: &group.pending_erasure,
                })
                .collect(),
        );
    }
    let named = SqlExecutor::statement_tables(&ticket.statement).ok()?;
    Some(
        named
            .signals
            .first()
            .map(|signal| PinnedTable {
                signal: *signal,
                segments: &ticket.segments,
                pending_erasure: &ticket.pending_erasure,
            })
            .into_iter()
            .collect(),
    )
}

/// The outcome of a statement that failed with `err`, as the HTTP SQL surface
/// records the same error.
fn outcome_of(err: &SqlError) -> ReceiptOutcome {
    match err.class() {
        ErrorClass::Timeout => ReceiptOutcome::Timeout,
        ErrorClass::BudgetExceeded => ReceiptOutcome::Refused(match err {
            SqlError::TooManyBytesScanned { .. } => Some(Refusal::BudgetBytes),
            SqlError::RequestBudgetExceeded { .. } => Some(Refusal::BudgetRequests),
            SqlError::TooManySegments { .. } => Some(Refusal::BudgetSegments),
            _ => None,
        }),
        ErrorClass::BadRequest
        | ErrorClass::Unsupported
        | ErrorClass::Unavailable
        | ErrorClass::Internal => ReceiptOutcome::Error,
    }
}

/// The budgets the caller named, before any clamp.
fn named(budgets: &RequestBudgets) -> BudgetFigures {
    BudgetFigures {
        bytes: budgets.max_bytes_scanned.map(bytes_limit),
        requests: budgets.max_store_requests.map(requests_limit),
        segments: budgets.max_segments.map(segments_limit),
    }
}

/// The three budgets the statement runs under.
fn enforced(budgets: Option<&RequestBudgets>, ceiling: &EngineConfig) -> BudgetFigures {
    let effective = RequestBudgets::clamp_optional(budgets, ceiling);
    BudgetFigures {
        bytes: Some(bytes_limit(effective.max_bytes_scanned)),
        requests: Some(requests_limit(effective.max_store_requests)),
        segments: Some(segments_limit(effective.max_segments)),
    }
}

fn bytes_limit(limit: ByteLimit) -> BudgetLimit {
    match limit {
        ByteLimit::Bounded(max) => BudgetLimit::Bounded(max),
        ByteLimit::Unlimited => BudgetLimit::Unlimited,
    }
}

fn requests_limit(limit: RequestLimit) -> BudgetLimit {
    match limit {
        RequestLimit::Bounded(max) => BudgetLimit::Bounded(max),
        RequestLimit::Unlimited => BudgetLimit::Unlimited,
    }
}

fn segments_limit(max: usize) -> BudgetLimit {
    BudgetLimit::Bounded(max as u64)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, Int64Array, new_empty_array};
    use datafusion::arrow::datatypes::{DataType, Field, UnionFields, UnionMode};
    use ravel_catalog::SegmentLevel;
    use ravel_maintain::receipt::ResultDigest;
    use ravel_maintain::{AuditEvent, MaintainError, NoopQueryAuditSink, ReceiptKeys};
    use ravel_types::TenantHash;

    use super::*;
    use crate::flight_ticket::SignalGroup;
    use crate::parquet::ParquetPin;

    const TENANT: TenantHash = TenantHash([7; 16]);

    /// A sink that records, with receipt keys or without.
    struct Recording(Option<Arc<ReceiptKeys>>);

    impl Recording {
        fn keyed() -> Self {
            Recording(Some(Arc::new(ReceiptKeys::derive(&[9; 32]))))
        }
    }

    #[async_trait::async_trait]
    impl QueryAuditSink for Recording {
        async fn submit(&self, _event: AuditEvent) -> Result<(), MaintainError> {
            Ok(())
        }

        fn receipt_keys(&self) -> Option<Arc<ReceiptKeys>> {
            self.0.clone()
        }
    }

    fn pin(key: &str) -> SegmentPin {
        SegmentPin {
            data_object_key: key.to_string(),
            object_size: 1,
            min_event_ts_ns: 0,
            max_event_ts_ns: 1,
            ingest_hour_bucket: 0,
            sample_count: 1,
            series_count: 1,
            shard: 0,
            content_hash: [0; 32],
            writer_id: uuid::Uuid::nil(),
            writer_epoch: 1,
            writer_seq: 1,
            created_unix_ns: 1,
            level: SegmentLevel::L0,
            segment_format_version: 1,
        }
    }

    fn erasing(value: &str) -> ErasurePredicate {
        ErasurePredicate::windowless(vec![("user".to_string(), value.to_string())])
    }

    fn ticket(statement: &str) -> FlightTicket {
        FlightTicket {
            tenant: TENANT,
            statement: statement.to_string(),
            segments: vec![pin("b"), pin("a")],
            min_commit_tokens: Vec::new(),
            now_ns: 1,
            deadline_ns: 2,
            slice_index: 0,
            slice_count: 1,
            pending_erasure: vec![erasing("x"), erasing("x")],
            declared_columns: Vec::new(),
            parquet_tables: Vec::new(),
            budgets: None,
            signal_groups: Vec::new(),
        }
    }

    fn receipt(ticket: &FlightTicket) -> QueryReceipt {
        StatementReceipt::of(ticket, &EngineConfig::default(), &Recording::keyed())
            .finish(StatementEnd::Failed)
    }

    fn set(keys: &[&str]) -> ObjectSet {
        ObjectSet::of(keys.iter().copied())
    }

    fn erasure(predicates: &[ErasurePredicate]) -> ErasureSet {
        let keys = ReceiptKeys::derive(&[9; 32]).for_tenant(&TENANT);
        ErasureSet::of(
            Some(&keys.erasure),
            predicates
                .iter()
                .map(ErasurePredicate::canonical_bytes)
                .collect(),
        )
    }

    fn batch(values: &[i64]) -> RecordBatch {
        let column: ArrayRef = Arc::new(Int64Array::from(values.to_vec()));
        RecordBatch::try_from_iter([("n", column)]).expect("batch")
    }

    fn digest(values: &[i64]) -> ResultDigest {
        let keys = ReceiptKeys::derive(&[9; 32]).for_tenant(&TENANT);
        let batch = batch(values);
        let mut digester = BatchDigester::new(keys.result, batch.schema_ref()).expect("digester");
        digester.update(&batch).expect("update");
        digester.finish()
    }

    /// A ticket over two signal tables has one entry per table, and its whole
    /// set and erasure set are the union over both groups.
    #[test]
    fn a_two_signal_ticket_names_each_group_and_their_union() {
        let group = |signal, keys: &[&str], user: &str| SignalGroup {
            signal,
            segments: keys.iter().map(|key| pin(key)).collect(),
            pending_erasure: vec![erasing(user)],
        };
        let mut two = ticket("SELECT 1 FROM logs JOIN spans ON logs.trace_id = spans.trace_id");
        two.segments.clear();
        two.pending_erasure.clear();
        two.signal_groups = vec![
            group(TargetSignal::Logs, &["l1", "l2"], "x"),
            group(TargetSignal::Spans, &["s1"], "y"),
        ];
        let receipt = receipt(&two);
        assert_eq!(receipt.objects, Some(set(&["l1", "l2", "s1"])));
        assert_eq!(
            receipt.tables,
            Some(vec![
                TableObjects {
                    table: ReceiptTable::Logs,
                    objects: set(&["l1", "l2"]),
                },
                TableObjects {
                    table: ReceiptTable::Spans,
                    objects: set(&["s1"]),
                },
            ])
        );
        let both = erasure(&[erasing("x"), erasing("y")]);
        assert_eq!(both.count, 2);
        assert_eq!(receipt.erasure, Some(both));
    }

    /// One signal table: its pins and its distinct pending predicates.
    #[test]
    fn a_one_signal_ticket_names_its_table_and_its_erasure() {
        let receipt = receipt(&ticket("SELECT value FROM samples"));
        assert_eq!(receipt.objects, Some(set(&["a", "b"])));
        assert_eq!(
            receipt.tables,
            Some(vec![TableObjects {
                table: ReceiptTable::Samples,
                objects: set(&["a", "b"]),
            }])
        );
        let one = erasure(&[erasing("x")]);
        assert_eq!(one.count, 1);
        assert_eq!(receipt.erasure, Some(one));
    }

    /// A statement naming no table still has the default `samples` snapshot in
    /// its ticket, which it does not read.
    #[test]
    fn a_ticket_for_a_statement_with_no_table_read_nothing() {
        let receipt = receipt(&ticket("SELECT 1"));
        assert_eq!(receipt.objects, Some(set(&[])));
        assert_eq!(receipt.tables, Some(Vec::new()));
        assert_eq!(receipt.erasure, Some(erasure(&[])));
    }

    /// The pins hold no Parquet file, so the set they make is not the whole.
    #[test]
    fn a_ticket_with_a_parquet_table_leaves_the_object_set_unknown() {
        let mut parquet = ticket("SELECT count(*) FROM hits");
        parquet.segments.clear();
        parquet.parquet_tables = vec![ParquetPin {
            table: "hits".to_string(),
            version: 7,
        }];
        let receipt = receipt(&parquet);
        assert_eq!(receipt.objects, None);
        assert_eq!(receipt.tables, Some(Vec::new()));
    }

    /// The digest stops at its cap inside a batch, and says so; a stream that
    /// also ended early is incomplete first.
    #[test]
    fn a_digest_past_its_cap_is_truncated() {
        for (end, state) in [
            (StatementEnd::Finished, ResultState::TruncatedDigest),
            (StatementEnd::Canceled, ResultState::Incomplete),
        ] {
            let receipt = StatementReceipt::with_row_cap(
                &ticket("SELECT 1"),
                &EngineConfig::default(),
                &Recording::keyed(),
                3,
            );
            receipt.started(batch(&[]).schema_ref());
            receipt.emitted(&batch(&[1, 2]));
            receipt.emitted(&batch(&[3, 4]));
            receipt.emitted(&batch(&[5]));
            assert_eq!(
                receipt.finish(end).result,
                Some(ReceiptResult {
                    state,
                    digest: Some(digest(&[1, 2, 3])),
                    rows: Some(5),
                    unstable: None,
                })
            );
        }
    }

    /// With no key there is no digest, and a stream that ended early still
    /// says so.
    #[test]
    fn without_a_key_the_rows_are_counted_and_not_digested() {
        for (end, state) in [
            (StatementEnd::Finished, ResultState::NoKey),
            (StatementEnd::Canceled, ResultState::Incomplete),
        ] {
            let receipt = StatementReceipt::of(
                &ticket("SELECT 1"),
                &EngineConfig::default(),
                &Recording(None),
            );
            receipt.started(batch(&[]).schema_ref());
            receipt.emitted(&batch(&[1, 2]));
            assert_eq!(
                receipt.finish(end).result,
                Some(ReceiptResult {
                    state,
                    digest: None,
                    rows: Some(2),
                    unstable: None,
                })
            );
        }
    }

    /// A column the encoding cannot carry leaves the digest unknown and the
    /// rows counted.
    #[test]
    fn a_result_with_no_encoding_has_rows_and_no_digest() {
        let union = DataType::Union(
            UnionFields::from_iter([(0, Arc::new(Field::new("i", DataType::Int64, true)))]),
            UnionMode::Sparse,
        );
        let empty = RecordBatch::try_from_iter([("u", new_empty_array(&union))]).expect("batch");
        let receipt = StatementReceipt::of(
            &ticket("SELECT 1"),
            &EngineConfig::default(),
            &Recording::keyed(),
        );
        receipt.started(empty.schema_ref());
        receipt.emitted(&empty);
        assert_eq!(
            receipt.finish(StatementEnd::Finished).result,
            Some(ReceiptResult {
                state: ResultState::Complete,
                digest: None,
                rows: Some(0),
                unstable: None,
            })
        );
    }

    /// A deployment with the audit off hashes no pin and no row.
    #[test]
    fn a_sink_that_records_nothing_gets_a_receipt_with_only_its_window_basis() {
        let receipt = StatementReceipt::of(
            &ticket("SELECT value FROM samples"),
            &EngineConfig::default(),
            &NoopQueryAuditSink,
        );
        receipt.started(batch(&[]).schema_ref());
        receipt.emitted(&batch(&[1]));
        assert_eq!(
            receipt.finish(StatementEnd::Finished),
            QueryReceipt {
                window_basis: Some(WindowBasis::Pinned),
                ..QueryReceipt::default()
            }
        );
    }

    #[test]
    fn each_failure_has_the_outcome_the_guide_lists() {
        for (err, outcome) in [
            (
                SqlError::DeadlineExceeded { millis: 1 },
                ReceiptOutcome::Timeout,
            ),
            (
                SqlError::TooManyBytesScanned { scanned: 2, max: 1 },
                ReceiptOutcome::Refused(Some(Refusal::BudgetBytes)),
            ),
            (
                SqlError::RequestBudgetExceeded {
                    requests: 2,
                    max: 1,
                    fold_lag: ravel_query::FoldLag::Healthy,
                    table: None,
                },
                ReceiptOutcome::Refused(Some(Refusal::BudgetRequests)),
            ),
            (
                SqlError::TooManySegments { count: 2, max: 1 },
                ReceiptOutcome::Refused(Some(Refusal::BudgetSegments)),
            ),
            (
                SqlError::ResourcesExhausted("full".to_string()),
                ReceiptOutcome::Refused(None),
            ),
            (SqlError::SnapshotInvalidated, ReceiptOutcome::Error),
        ] {
            assert_eq!(outcome_of(&err), outcome, "{err}");
        }
    }
}
