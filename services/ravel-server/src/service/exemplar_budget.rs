//! The budgets of one exemplar read whose caller has only part of the
//! server's allowance left.
//!
//! The read takes a store, a live cost view and the engine's limits, but no
//! budget. [`BudgetedStore`] stands in front of that store: before each segment
//! GET it compares what the read has spent with the budgets, and refuses the
//! GET once nothing is left. The catalog resolve goes through the catalog's own
//! store, so its cost is counted but it is not refused midway.

use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_query::http::LiveUsage;
use ravel_query::{ByteLimit, EffectiveBudgets, FoldLag, QueryError, RequestLimit};
use ravel_types::accounting::{AccountedOp, QueryAccountingSnapshot};

use super::{LiveCost, ServiceError};

pub(super) struct BudgetedStore {
    inner: Arc<dyn ObjectStoreBackend>,
    live: LiveCost,
    budgets: EffectiveBudgets,
    refused: Mutex<Option<ServiceError>>,
}

impl BudgetedStore {
    /// `live` is the view the read installs its accounting into.
    pub(super) fn new(
        inner: Arc<dyn ObjectStoreBackend>,
        live: LiveCost,
        budgets: EffectiveBudgets,
    ) -> Self {
        BudgetedStore {
            inner,
            live,
            budgets,
            refused: Mutex::new(None),
        }
    }

    /// The read's result: the budget refusal when a segment GET was refused or
    /// a finished read spent more than its budget, else `collected`.
    pub(super) fn settle<T>(&self, collected: Result<T, ServiceError>) -> Result<T, ServiceError> {
        if let Some(refused) = self.lock().take() {
            return Err(refused);
        }
        let collected = collected?;
        let spent = self.live.snapshot();
        let (requests, bytes) = (spent.total_s3_requests(), spent.total_s3_bytes());
        match (
            self.budgets.max_store_requests,
            self.budgets.max_bytes_scanned,
        ) {
            (RequestLimit::Bounded(max), _) if requests > max => Err(over_requests(requests, max)),
            (_, ByteLimit::Bounded(max)) if bytes > max => Err(over_bytes(bytes, max)),
            _ => Ok(collected),
        }
    }

    /// Why the segment GET the read has just counted may not be issued. It is
    /// issued only when the requests, that one included, stay within the
    /// budget and a byte of the byte budget is left.
    fn refusal(&self) -> Option<ServiceError> {
        let spent = self.live.snapshot();
        let (requests, bytes) = (spent.total_s3_requests(), spent.total_s3_bytes());
        match (
            self.budgets.max_store_requests,
            self.budgets.max_bytes_scanned,
        ) {
            (RequestLimit::Bounded(max), _) if requests > max => {
                Some(over_requests(requests.saturating_sub(1), max))
            }
            (_, ByteLimit::Bounded(max)) if bytes >= max => Some(over_bytes(bytes, max)),
            _ => None,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<ServiceError>> {
        self.refused.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn over_requests(requests: u64, max: u64) -> ServiceError {
    let mut error = ServiceError::from_query(QueryError::RequestBudgetExceeded {
        requests,
        max,
        fold_lag: FoldLag::Healthy,
    });
    error.message = format!(
        "the exemplar read stopped after {requests} store requests under a budget of {max}"
    );
    error
}

fn over_bytes(scanned: u64, max: u64) -> ServiceError {
    let mut error = ServiceError::from_query(QueryError::TooManyBytesScanned { scanned, max });
    error.message =
        format!("the exemplar read stopped after {scanned} bytes scanned under a budget of {max}");
    error
}

/// The read's spend. A refused segment GET was counted before it reached the
/// store, and was not issued.
impl LiveUsage for BudgetedStore {
    fn snapshot(&self) -> QueryAccountingSnapshot {
        let mut spent = self.live.snapshot();
        if self.lock().is_some() {
            let gets = &mut spent.s3_requests[AccountedOp::Get.index()];
            *gets = gets.saturating_sub(1);
        }
        spent
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for BudgetedStore {
    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        if let Some(refusal) = self.refusal() {
            *self.lock() = Some(refusal);
            return Err(StoreError::Permanent(
                "the read's budget refused this get".to_string(),
            ));
        }
        self.inner.get(key, range).await
    }

    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.inner.head(key).await
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.inner.list(prefix, page).await
    }

    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.inner.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }

    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }
}
