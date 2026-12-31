//! The statement's byte and request budgets as every signal scan checks them
//! (ADR-0061 decision 1, ADR-0073 decision 4, issue #1409).
//!
//! A [`ScanBudget`] carries the effective `max_bytes_scanned` and
//! `max_s3_requests` and the statement total they are compared against, the
//! sum over every table the statement reads ([`StatementAccounting`]). Each
//! scan calls [`ScanBudget::check`] once per completed fetch, so a statement
//! that has passed either budget is refused with a typed error rather than
//! truncated. The samples, logs, spans, alerts and audit scans check before
//! they decode what they fetched. The exemplars scan checks after, because its
//! read fetches and decodes a segment in one call.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use ravel_query::{
    ByteLimit, EngineConfig, PhaseAccounting, QueryError, ReadBound, RequestLimit,
    request_budget_exceeded,
};

use crate::error::SqlError;
use crate::statement_accounting::StatementAccounting;

/// The budgets one signal table's scan checked, as [`crate::SignalStats`]
/// reports them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnforcedBudgets {
    /// The byte ceiling the scan compared the statement's scanned bytes with.
    pub max_bytes_scanned: ByteLimit,
    /// The request ceiling (`max_store_requests` on the wire) the scan
    /// compared the statement's store requests with.
    pub max_store_requests: RequestLimit,
    /// How many times the scan checked both: once per completed fetch.
    pub checks: u64,
}

/// What one lane's installed budget recorded: the limits it was built with and
/// how many checks its scans ran.
#[derive(Debug, Default)]
pub(crate) struct BudgetLedger {
    limits: Mutex<Option<(ByteLimit, RequestLimit)>>,
    checks: AtomicU64,
}

impl BudgetLedger {
    /// `None` until a budget was installed on this lane's provider.
    pub(crate) fn report(&self) -> Option<EnforcedBudgets> {
        let limits = *self.limits.lock().unwrap_or_else(PoisonError::into_inner);
        limits.map(|(max_bytes_scanned, max_store_requests)| EnforcedBudgets {
            max_bytes_scanned,
            max_store_requests,
            checks: self.checks.load(Ordering::Relaxed),
        })
    }

    fn install(&self, max_bytes_scanned: ByteLimit, max_s3_requests: RequestLimit) {
        *self.limits.lock().unwrap_or_else(PoisonError::into_inner) =
            Some((max_bytes_scanned, max_s3_requests));
    }
}

/// The effective byte and request budgets and the statement total a scan
/// checks them against.
#[derive(Debug, Clone)]
pub(crate) struct ScanBudget {
    max_bytes_scanned: ByteLimit,
    max_s3_requests: RequestLimit,
    statement: StatementAccounting,
    ledger: Option<Arc<BudgetLedger>>,
}

impl ScanBudget {
    /// `engine`'s budgets checked against `statement`, recording into
    /// `ledger` when one is given.
    pub(crate) fn new(
        engine: &EngineConfig,
        statement: StatementAccounting,
        ledger: Option<Arc<BudgetLedger>>,
    ) -> Self {
        if let Some(ledger) = &ledger {
            ledger.install(engine.max_bytes_scanned, engine.max_s3_requests);
        }
        ScanBudget {
            max_bytes_scanned: engine.max_bytes_scanned,
            max_s3_requests: engine.max_s3_requests,
            statement,
            ledger,
        }
    }

    /// No ceiling, over `own`: what a provider built outside the executor
    /// checks until a budget is installed on it.
    pub(crate) fn unlimited(own: &PhaseAccounting) -> Self {
        ScanBudget {
            max_bytes_scanned: ByteLimit::Unlimited,
            max_s3_requests: RequestLimit::Unlimited,
            statement: StatementAccounting::One(own.clone()),
            ledger: None,
        }
    }

    /// The byte ceiling, for a distributed fan-out that folds its workers'
    /// bytes against it.
    #[cfg(feature = "flight-sql")]
    pub(crate) fn max_bytes_scanned(&self) -> ByteLimit {
        self.max_bytes_scanned
    }

    /// Refuses once the statement total has passed either budget.
    ///
    /// Reads [`StatementAccounting::pooled_snapshot`], not
    /// `snapshot().pooled()`: a handle built with `PhaseAccounting::pooled_over`
    /// shares one counter across its phases, and summing them would
    /// report a multiple of the real total.
    ///
    /// A request refusal names no fold lag: this budget carries no resolve
    /// verdict, so the resolve-boundary check in `executor.rs` is where a SQL
    /// refusal names it (ADR-1306 decision 6).
    pub(crate) fn check(&self) -> Result<(), SqlError> {
        if let Some(ledger) = &self.ledger {
            ledger.checks.fetch_add(1, Ordering::Relaxed);
        }
        let total = self.statement.pooled_snapshot();
        let scanned = total.total_s3_bytes();
        if let ByteLimit::Bounded(max) = self.max_bytes_scanned
            && scanned > max
        {
            return Err(SqlError::TooManyBytesScanned { scanned, max });
        }
        if let Some(QueryError::RequestBudgetExceeded {
            requests,
            max,
            fold_lag,
        }) = request_budget_exceeded(total.total_s3_requests(), self.max_s3_requests)
        {
            return Err(SqlError::RequestBudgetExceeded {
                requests,
                max,
                fold_lag,
                table: None,
            });
        }
        Ok(())
    }
}

/// What a logs scan's reads not yet issued will still take from the
/// statement's request and byte budgets, shared by the scan's partitions
/// (ADR-2677, wanted-bytes amendment). A suffix probe and its ranges are
/// admitted only out of what this leaves ([`ScanBudget::reserve_probe`]).
#[derive(Debug, Default)]
pub(crate) struct ReadReservations {
    state: Mutex<Reserved>,
}

#[derive(Debug, Default)]
struct Reserved {
    /// The reads every live [`ReadHold`] still promises.
    promised: ReadBound,
    /// Live holds whose reads have no known bound.
    unbounded: u64,
    /// What the statement issues after the scan, `None` until
    /// [`ReadReservations::set_owed_after`] and wherever it has no bound.
    owed_after: Option<ReadBound>,
    /// Whether a probe was admitted, so the scan may issue more than its
    /// whole reads would.
    probed: bool,
}

impl ReadReservations {
    fn lock(&self) -> std::sync::MutexGuard<'_, Reserved> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(test)]
    pub(crate) fn promised(&self) -> ReadBound {
        self.lock().promised
    }

    /// Records the reads the statement can still issue once the scan is done;
    /// `None` when nothing bounds them.
    pub(crate) fn set_owed_after(&self, owed: Option<ReadBound>) {
        self.lock().owed_after = owed;
    }

    /// Promises one unit's open and one row-path reopen of it, until the hold
    /// drops. `open` is `None` for a unit whose reads have no known bound, and
    /// `reopen` is zero for a scan that never reopens.
    pub(crate) fn hold(
        self: &Arc<Self>,
        open: Option<ReadBound>,
        reopen: ReadBound,
    ) -> Arc<ReadHold> {
        let promise = open.map_or(Promise::Unbounded, |open| {
            Promise::Reads(open.saturating_add(reopen))
        });
        self.lock().add(promise);
        Arc::new(ReadHold {
            reservations: Arc::clone(self),
            promise: Mutex::new(promise),
            reopen,
        })
    }
}

impl Reserved {
    fn add(&mut self, promise: Promise) {
        match promise {
            Promise::Reads(reads) => self.promised = self.promised.saturating_add(reads),
            Promise::Unbounded => self.unbounded = self.unbounded.saturating_add(1),
        }
    }

    fn remove(&mut self, promise: Promise) {
        match promise {
            Promise::Reads(reads) => self.promised = self.promised.saturating_sub(reads),
            Promise::Unbounded => self.unbounded = self.unbounded.saturating_sub(1),
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum Promise {
    Reads(ReadBound),
    Unbounded,
}

/// One unit's promise in a [`ReadReservations`], given back on drop.
#[derive(Debug)]
pub(crate) struct ReadHold {
    reservations: Arc<ReadReservations>,
    promise: Mutex<Promise>,
    /// What one row-path reopen of the unit reads.
    reopen: ReadBound,
}

impl ReadHold {
    /// The unit's open is done: its reopen alone stays promised.
    pub(crate) fn opened(&self) {
        self.replace(&mut self.reservations.lock(), Promise::Reads(self.reopen));
    }

    /// The unit issues no further read.
    pub(crate) fn finished_reading(&self) {
        let none = Promise::Reads(ReadBound::default());
        self.replace(&mut self.reservations.lock(), none);
    }

    fn promise(&self) -> Promise {
        *self.promise.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn replace(&self, reserved: &mut Reserved, with: Promise) {
        let mut promise = self.promise.lock().unwrap_or_else(PoisonError::into_inner);
        reserved.remove(*promise);
        *promise = with;
        reserved.add(with);
    }
}

impl Drop for ReadHold {
    fn drop(&mut self) {
        let promise = self.promise();
        self.reservations.lock().remove(promise);
    }
}

impl ScanBudget {
    /// A hold for each unit of a scan under a bounded request or byte budget;
    /// `None` under neither, which refuses no reservation.
    pub(crate) fn hold(
        &self,
        reservations: &Arc<ReadReservations>,
        open: Option<ReadBound>,
        reopen: ReadBound,
    ) -> Option<Arc<ReadHold>> {
        self.is_bounded().then(|| reservations.hold(open, reopen))
    }

    fn is_bounded(&self) -> bool {
        matches!(self.max_s3_requests, RequestLimit::Bounded(_))
            || matches!(self.max_bytes_scanned, ByteLimit::Bounded(_))
    }

    /// Whether both budgets have room for `reads` by `hold`'s unit beside every
    /// other live promise and what the statement owes after the scan. `false`
    /// when any of those has no bound.
    ///
    /// A read another partition has issued out of a promise it has not yet
    /// settled counts twice here, so an open in flight can only make this
    /// refuse more.
    fn fits(&self, reserved: &Reserved, hold: &ReadHold, reads: ReadBound) -> bool {
        let Promise::Reads(own) = hold.promise() else {
            return false;
        };
        let (0, Some(owed_after)) = (reserved.unbounded, reserved.owed_after) else {
            return false;
        };
        let spent = self.statement.pooled_snapshot();
        let needed = ReadBound {
            requests: spent.total_s3_requests(),
            bytes: spent.total_s3_bytes(),
        }
        .saturating_add(reserved.promised.saturating_sub(own))
        .saturating_add(reads)
        .saturating_add(owed_after);
        let requests = match self.max_s3_requests {
            RequestLimit::Bounded(max) => needed.requests <= max,
            RequestLimit::Unlimited => true,
        };
        let bytes = match self.max_bytes_scanned {
            ByteLimit::Bounded(max) => needed.bytes <= max,
            ByteLimit::Unlimited => true,
        };
        requests && bytes
    }

    /// Admits a ranged open that has still to issue `ranged`, if the budgets
    /// also have room for `whole`, the whole read it falls back to, and for the
    /// unit's reopen after either. Refuses, changing nothing, when they have
    /// not.
    pub(crate) fn reserve_probe(
        &self,
        hold: Option<&ReadHold>,
        ranged: ReadBound,
        whole: ReadBound,
    ) -> bool {
        if !self.is_bounded() {
            return true;
        }
        let Some(hold) = hold else {
            return false;
        };
        let reads = ranged.saturating_add(whole).saturating_add(hold.reopen);
        let mut reserved = hold.reservations.lock();
        if !self.fits(&reserved, hold, reads) {
            return false;
        }
        reserved.probed = true;
        hold.replace(&mut reserved, Promise::Reads(reads));
        true
    }

    /// Whether a unit that has just been reopened may go back to the columnar
    /// path, where a later block can make it reopen again.
    ///
    /// It may when the budgets have room for that reopen, which stays promised,
    /// or when no probe was admitted: the scan then issues what it would
    /// without the wanted-bytes rule, and no probe is admitted while this unit
    /// is open. Otherwise the unit stays on the row path and reads no more.
    pub(crate) fn may_reopen_again(&self, hold: &ReadHold) -> bool {
        let mut reserved = hold.reservations.lock();
        let (again, promise) = if self.fits(&reserved, hold, hold.reopen) {
            (true, Promise::Reads(hold.reopen))
        } else if reserved.probed {
            (false, Promise::Reads(ReadBound::default()))
        } else {
            (true, Promise::Unbounded)
        };
        hold.replace(&mut reserved, promise);
        again
    }
}

/// Fixtures the per-table budget tests share.
#[cfg(test)]
#[allow(clippy::expect_used)]
pub(crate) mod test_support {
    use std::collections::HashMap;

    use bytes::Bytes;
    use datafusion::execution::TaskContext;
    use datafusion::physical_plan::ExecutionPlan;
    use futures::StreamExt;
    use ravel_catalog::{SegmentLevel, SegmentRef};
    use ravel_logseg::writer::ObjectIdentity;
    use ravel_logseg::{LogRecord, RlogConfig, RlogWriter};
    use ravel_object_store::{
        Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta,
        ObjectStoreBackend, PageToken, PutOptions, PutOutcome, StoreError,
    };
    use ravel_types::accounting::AccountedOp;

    use super::*;
    use crate::executor::TargetSignal;

    /// The tenant every fixture object is written for and read as.
    pub(crate) const TENANT: [u8; 16] = [7u8; 16];

    /// A pass-through backend that counts GETs per key.
    pub(crate) struct KeyGets {
        inner: Arc<dyn ObjectStoreBackend>,
        gets: Mutex<HashMap<String, u64>>,
    }

    impl KeyGets {
        pub(crate) fn wrap(inner: Arc<dyn ObjectStoreBackend>) -> Arc<Self> {
            Arc::new(KeyGets {
                inner,
                gets: Mutex::new(HashMap::new()),
            })
        }

        /// GETs of each key in `segments`, in order.
        pub(crate) fn of(&self, segments: &[SegmentRef]) -> Vec<u64> {
            let gets = self.gets.lock().expect("gets lock");
            segments
                .iter()
                .map(|s| gets.get(&s.data_object_key).copied().unwrap_or(0))
                .collect()
        }
    }

    #[async_trait::async_trait]
    impl ObjectStoreBackend for KeyGets {
        async fn put(
            &self,
            key: &str,
            data: Bytes,
            opts: PutOptions,
        ) -> Result<PutOutcome, StoreError> {
            self.inner.put(key, data, opts).await
        }
        async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
            *self
                .gets
                .lock()
                .expect("gets lock")
                .entry(key.to_string())
                .or_insert(0) += 1;
            self.inner.get(key, range).await
        }
        async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
            self.inner.head(key).await
        }
        async fn list(
            &self,
            prefix: &str,
            page: Option<PageToken>,
        ) -> Result<ListPage, StoreError> {
            self.inner.list(prefix, page).await
        }
        async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
            self.inner.list_delimited(prefix).await
        }
        async fn delete(&self, key: &str) -> Result<(), StoreError> {
            self.inner.delete(key).await
        }
        fn capabilities(&self) -> Capabilities {
            Capabilities {
                multipart: false,
                ..self.inner.capabilities()
            }
        }
    }

    pub(crate) fn bytes_budget(max: u64) -> EngineConfig {
        EngineConfig {
            max_bytes_scanned: ByteLimit::Bounded(max),
            ..EngineConfig::default()
        }
    }

    pub(crate) fn requests_budget(max: u64) -> EngineConfig {
        EngineConfig {
            max_s3_requests: RequestLimit::Bounded(max),
            ..EngineConfig::default()
        }
    }

    /// A fresh statement with `bytes` and `requests` already charged to the
    /// samples lane, standing for another table the same statement read.
    pub(crate) fn statement_with(bytes: u64, requests: u64) -> StatementAccounting {
        let statement = StatementAccounting::new();
        let samples = statement.lane(TargetSignal::Metrics).scan();
        for _ in 0..requests {
            samples.record_s3_request(AccountedOp::Get);
        }
        samples.add_s3_bytes(AccountedOp::Get, bytes);
        statement
    }

    /// `(bytes, requests)` the whole statement has charged.
    pub(crate) fn total(statement: &StatementAccounting) -> (u64, u64) {
        let total = statement.pooled_snapshot();
        (total.total_s3_bytes(), total.total_s3_requests())
    }

    /// Write `records` as one RLOG object at `key`, a block per record, and
    /// return its L0 `SegmentRef`.
    pub(crate) async fn write_rlog(
        store: &dyn ObjectStoreBackend,
        key: &str,
        records: &[LogRecord],
    ) -> SegmentRef {
        let mut writer = RlogWriter::new(
            RlogConfig {
                block_target_records: 1,
                ..RlogConfig::default()
            },
            ObjectIdentity {
                tenant_hash: TENANT,
                shard: 0,
                writer_id: [2u8; 16],
                writer_epoch: 1,
                writer_seq: 1,
            },
        );
        for record in records {
            writer.push(record.clone()).expect("push");
        }
        let bytes = writer.finish().expect("finish");
        let object_size = bytes.len() as u64;
        store
            .put(key, Bytes::from(bytes), PutOptions::default())
            .await
            .expect("put");
        SegmentRef {
            data_object_key: key.to_string(),
            object_size,
            min_event_ts_ns: records.iter().map(|r| r.ts_ns).min().expect("records"),
            max_event_ts_ns: records.iter().map(|r| r.ts_ns).max().expect("records"),
            ingest_hour_bucket: 0,
            sample_count: records.len() as u64,
            series_count: 0,
            shard: 0,
            content_hash: [0u8; 32],
            writer_id: uuid::Uuid::from_u128(1),
            writer_epoch: 1,
            writer_seq: 1,
            created_unix_ns: 0,
            level: SegmentLevel::L0,
            segment_format_version: u32::from(ravel_logseg::footer::VERSION),
            declared_column_stats: Default::default(),
        }
    }

    /// What one budgeted single-partition scan did.
    #[derive(Debug)]
    pub(crate) struct BudgetRun {
        /// Rows delivered before the first error.
        pub(crate) rows: usize,
        pub(crate) error: Option<SqlError>,
        /// GETs of each fixture object, in snapshot order.
        pub(crate) gets: Vec<u64>,
        /// `(bytes, requests)` the statement charged.
        pub(crate) total: (u64, u64),
    }

    /// Drain `plan` and collect what it did against `store` and `statement`.
    pub(crate) async fn budget_run(
        plan: &dyn ExecutionPlan,
        store: &KeyGets,
        segments: &[SegmentRef],
        statement: &StatementAccounting,
    ) -> BudgetRun {
        let (rows, error) = drain(plan).await;
        BudgetRun {
            rows,
            error,
            gets: store.of(segments),
            total: total(statement),
        }
    }

    /// Rows partition 0 of `plan` delivered before its first error, and that
    /// error.
    pub(crate) async fn drain(plan: &dyn ExecutionPlan) -> (usize, Option<SqlError>) {
        let mut stream = plan
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute");
        let mut rows = 0;
        while let Some(next) = stream.next().await {
            match next {
                Ok(batch) => rows += batch.num_rows(),
                Err(e) => {
                    let sql = crate::executor::take_sql_error(e).expect("a SqlError");
                    return (rows, Some(sql));
                }
            }
        }
        (rows, None)
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use ravel_types::accounting::AccountedOp;

    use super::*;
    use crate::executor::TargetSignal;

    fn engine(bytes: u64, requests: u64) -> EngineConfig {
        EngineConfig {
            max_bytes_scanned: ByteLimit::Bounded(bytes),
            max_s3_requests: RequestLimit::Bounded(requests),
            ..EngineConfig::default()
        }
    }

    /// The check reads the statement total: two lanes each under the byte
    /// ceiling are refused once their sum passes it, at the summed figure.
    ///
    /// FLIP: checking `statement.lane(..)` (one table's own handle) instead of
    /// `pooled_snapshot()` reports Ok at 60 of 100 and fails the `expect_err`.
    #[test]
    fn a_budget_checks_the_statement_total_not_one_lane() {
        let statement = StatementAccounting::new();
        let budget = ScanBudget::new(&engine(100, 10), statement.clone(), None);
        let logs = statement.lane(TargetSignal::Logs).scan();
        logs.record_s3_request(AccountedOp::Get);
        logs.add_s3_bytes(AccountedOp::Get, 60);
        budget.check().expect("60 of 100");
        let spans = statement.lane(TargetSignal::Spans).scan();
        spans.record_s3_request(AccountedOp::Get);
        spans.add_s3_bytes(AccountedOp::Get, 60);
        let err = budget.check().expect_err("120 of 100");
        assert!(
            matches!(
                err,
                SqlError::TooManyBytesScanned {
                    scanned: 120,
                    max: 100
                }
            ),
            "{err:?}"
        );
    }

    /// Spend charged to `rollup` alone reaches both budgets of a statement: 4
    /// GETs of 100 bytes each are refused at 399 bytes and at 3 requests, and
    /// admitted at 400 and 4. On split handles and on one shared handle.
    ///
    /// FLIP: `PhaseAccountingSnapshot::pooled` without `Rollup` admits all
    /// four budgets on the split handles.
    #[test]
    fn the_rollup_phase_counts_toward_every_budget() {
        let shared = ravel_types::accounting::QueryAccounting::new();
        for statement in [
            StatementAccounting::new(),
            StatementAccounting::One(PhaseAccounting::pooled_over(&shared)),
        ] {
            let rollup = statement.lane(TargetSignal::Metrics).rollup();
            for _ in 0..4 {
                rollup.record_s3_request(AccountedOp::Get);
                rollup.add_s3_bytes(AccountedOp::Get, 100);
            }
            let check = |bytes, requests| {
                ScanBudget::new(&engine(bytes, requests), statement.clone(), None).check()
            };
            check(400, 4).expect("400 of 400 bytes, 4 of 4 requests");
            let err = check(399, 4).expect_err("400 of 399 bytes");
            assert!(
                matches!(
                    err,
                    SqlError::TooManyBytesScanned {
                        scanned: 400,
                        max: 399
                    }
                ),
                "{err:?}"
            );
            let err = check(400, 3).expect_err("4 of 3 requests");
            assert!(
                matches!(
                    err,
                    SqlError::RequestBudgetExceeded {
                        requests: 4,
                        max: 3,
                        ..
                    }
                ),
                "{err:?}"
            );
        }
    }

    /// A pooled handle is read once, not once per phase.
    ///
    /// FLIP: `statement.snapshot().pooled()` reads the shared counter once
    /// per phase, 50 bytes become 350 and the first check refuses.
    #[test]
    fn a_pooled_handle_counts_once() {
        let shared = ravel_types::accounting::QueryAccounting::new();
        let statement = StatementAccounting::One(PhaseAccounting::pooled_over(&shared));
        let budget = ScanBudget::new(&engine(100, 3), statement, None);
        shared.record_s3_request(AccountedOp::Get);
        shared.add_s3_bytes(AccountedOp::Get, 50);
        budget.check().expect("50 bytes, 1 request");
        for _ in 0..3 {
            shared.record_s3_request(AccountedOp::Get);
        }
        let err = budget.check().expect_err("4 requests of 3");
        assert!(
            matches!(
                err,
                SqlError::RequestBudgetExceeded {
                    requests: 4,
                    max: 3,
                    table: None,
                    ..
                }
            ),
            "{err:?}"
        );
    }

    fn reads(requests: u64, bytes: u64) -> ReadBound {
        ReadBound { requests, bytes }
    }

    /// A budget over a statement that has issued one 10-byte GET.
    fn after_one_get(max_bytes: u64, max_requests: u64) -> (ScanBudget, PhaseAccounting) {
        let statement = StatementAccounting::new();
        let logs = statement.lane(TargetSignal::Logs).clone();
        logs.scan().record_s3_request(AccountedOp::Get);
        logs.scan().add_s3_bytes(AccountedOp::Get, 10);
        let budget = ScanBudget::new(&engine(max_bytes, max_requests), statement, None);
        (budget, logs)
    }

    /// Two units of one scan reserve from one count. Fourteen requests, one
    /// issued and three owed after the scan, leave ten: each unit promises its
    /// open and its reopen. The first unit's probe adds its own requests to
    /// both, so six fit and seven do not; at four, the second unit has room
    /// for two and not for three. An opened unit keeps its reopen alone.
    ///
    /// FLIP: leaving `reserved.promised` out of `needed` admits the second
    /// unit's three, and leaving `hold.reopen` out of `reads` admits the first
    /// unit's seven.
    #[test]
    fn two_units_cannot_reserve_the_same_requests() {
        let (budget, logs) = after_one_get(10_000, 14);
        let reservations = Arc::new(ReadReservations::default());
        reservations.set_owed_after(Some(reads(3, 30)));
        let one = reads(1, 100);
        let first = budget.hold(&reservations, Some(one), one);
        let second = budget.hold(&reservations, Some(one), one);
        let probe = |unit: &Option<Arc<ReadHold>>, requests| {
            budget.reserve_probe(unit.as_deref(), reads(requests, 0), one)
        };
        assert!(!probe(&first, 7));
        assert!(probe(&first, 6));
        assert!(probe(&first, 4));
        assert!(!probe(&second, 3));
        assert!(probe(&second, 2));
        assert_eq!(reservations.lock().promised, reads(10, 400));

        logs.scan().record_s3_request(AccountedOp::Get);
        first.as_ref().expect("bounded").opened();
        assert_eq!(reservations.lock().promised, reads(5, 300));
        assert!(!probe(&second, 7));
        assert!(probe(&second, 6));
        first.as_ref().expect("bounded").finished_reading();
        assert_eq!(reservations.lock().promised, reads(8, 200));
        drop(first);
        drop(second);
        assert_eq!(reservations.lock().promised, ReadBound::default());
    }

    /// Bytes are reserved as requests are: of 1,000, 10 are read and 90 owed
    /// after the scan, the other unit's open and reopen take 200 and this
    /// one's whole read and reopen 200, so a probe and its ranges fit at 500
    /// bytes and not at 501.
    ///
    /// FLIP: testing requests alone admits 501.
    #[test]
    fn a_probe_reserves_its_bytes_and_those_of_its_fallback() {
        let (budget, _logs) = after_one_get(1_000, 1_000);
        let reservations = Arc::new(ReadReservations::default());
        reservations.set_owed_after(Some(reads(1, 90)));
        let one = reads(1, 100);
        let unit = budget.hold(&reservations, Some(one), one);
        let _other = budget.hold(&reservations, Some(one), one);
        assert!(!budget.reserve_probe(unit.as_deref(), reads(2, 501), one));
        assert!(budget.reserve_probe(unit.as_deref(), reads(2, 500), one));
    }

    /// A unit reopened once may reopen again while there is room for it. With
    /// none it reads no more if a probe was admitted; if none was, it may, and
    /// no probe is admitted until it drops.
    ///
    /// FLIP: answering `true` without room and with a probe admitted lets the
    /// scan pass a budget its whole reads fit.
    #[test]
    fn a_second_reopen_needs_room_once_a_probe_was_admitted() {
        let one = reads(1, 100);
        for (max_requests, probed, again, after) in [
            (3, false, true, Some(reads(1, 100))),
            (1, false, true, None),
            (1, true, false, Some(ReadBound::default())),
        ] {
            let (budget, _logs) = after_one_get(10_000, max_requests);
            let reservations = Arc::new(ReadReservations::default());
            reservations.set_owed_after(Some(ReadBound::default()));
            reservations.lock().probed = probed;
            let unit = budget.hold(&reservations, Some(one), one).expect("bounded");
            assert_eq!(
                budget.may_reopen_again(&unit),
                again,
                "{max_requests} {probed}"
            );
            let state = reservations.lock();
            let promised = (state.unbounded == 0).then_some(state.promised);
            assert_eq!(promised, after, "{max_requests} {probed}");
        }
    }

    /// Nothing is admitted while any read ahead has no known bound: a live
    /// unit with none, or a statement that never said what it owes after the
    /// scan. An unlimited budget admits everything.
    #[test]
    fn an_unknown_debt_admits_no_probe() {
        let one = reads(1, 1);
        let budget = ScanBudget::new(&engine(100, 1_000), StatementAccounting::new(), None);
        let reservations = Arc::new(ReadReservations::default());
        let unit = budget.hold(&reservations, Some(one), one);
        let probe = |unit: &Option<Arc<ReadHold>>| budget.reserve_probe(unit.as_deref(), one, one);
        assert!(!probe(&unit), "owed after: unknown");
        reservations.set_owed_after(Some(ReadBound::default()));
        assert!(probe(&unit));
        let unbounded = budget.hold(&reservations, None, ReadBound::default());
        assert!(!probe(&unit), "an unbounded unit");
        assert!(!probe(&unbounded));
        drop(unbounded);
        assert!(probe(&unit));

        let unlimited = ScanBudget::unlimited(&PhaseAccounting::new());
        assert!(unlimited.hold(&reservations, Some(one), one).is_none());
        assert!(unlimited.reserve_probe(None, reads(u64::MAX, u64::MAX), one));
    }

    /// The ledger reports the installed limits and every check, a refused one
    /// included.
    ///
    /// FLIP: a `report` that returns `Unlimited` for both limits instead of
    /// the installed ones fails the first `assert_eq!`.
    #[test]
    fn the_ledger_counts_every_check() {
        let ledger = Arc::new(BudgetLedger::default());
        assert_eq!(ledger.report(), None);
        let statement = StatementAccounting::new();
        let budget = ScanBudget::new(&engine(0, 0), statement.clone(), Some(Arc::clone(&ledger)));
        budget.check().expect("nothing read");
        statement
            .lane(TargetSignal::Alerts)
            .scan()
            .record_s3_request(AccountedOp::Get);
        budget.check().expect_err("1 request of 0");
        assert_eq!(
            ledger.report(),
            Some(EnforcedBudgets {
                max_bytes_scanned: ByteLimit::Bounded(0),
                max_store_requests: RequestLimit::Bounded(0),
                checks: 2,
            })
        );
    }
}
