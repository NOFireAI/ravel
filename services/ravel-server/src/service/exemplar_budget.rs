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
    refused: Mutex<Option<Refused>>,
}

/// The budget a read ran out of, and what it had spent of it.
#[derive(Clone, Copy)]
enum Refused {
    Requests { spent: u64, max: u64 },
    Bytes { spent: u64, max: u64 },
}

impl From<Refused> for ServiceError {
    fn from(refused: Refused) -> ServiceError {
        let (query, message) = match refused {
            Refused::Requests { spent, max } => (
                QueryError::RequestBudgetExceeded {
                    requests: spent,
                    max,
                    fold_lag: FoldLag::Healthy,
                },
                format!(
                    "the exemplar read stopped after {spent} store requests under a budget of {max}"
                ),
            ),
            Refused::Bytes { spent, max } => (
                QueryError::TooManyBytesScanned {
                    scanned: spent,
                    max,
                },
                format!(
                    "the exemplar read stopped after {spent} bytes scanned under a budget of {max}"
                ),
            ),
        };
        let mut error = ServiceError::from_query(query);
        error.message = message;
        error
    }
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
    /// a finished read spent more than its budget, else `collected`. The
    /// refusal stays, so [`LiveUsage::snapshot`] keeps leaving its GET out.
    pub(super) fn settle<T>(&self, collected: Result<T, ServiceError>) -> Result<T, ServiceError> {
        if let Some(refused) = *self.lock() {
            return Err(refused.into());
        }
        let collected = collected?;
        let spent = self.live.snapshot();
        let (requests, bytes) = (spent.total_s3_requests(), spent.total_s3_bytes());
        match (
            self.budgets.max_store_requests,
            self.budgets.max_bytes_scanned,
        ) {
            (RequestLimit::Bounded(max), _) if requests > max => Err(Refused::Requests {
                spent: requests,
                max,
            }
            .into()),
            (_, ByteLimit::Bounded(max)) if bytes > max => {
                Err(Refused::Bytes { spent: bytes, max }.into())
            }
            _ => Ok(collected),
        }
    }

    /// Why the segment GET the read has just counted may not be issued. It is
    /// issued only when the requests, that one included, stay within the
    /// budget and a byte of the byte budget is left.
    fn refusal(&self) -> Option<Refused> {
        let spent = self.live.snapshot();
        let (requests, bytes) = (spent.total_s3_requests(), spent.total_s3_bytes());
        match (
            self.budgets.max_store_requests,
            self.budgets.max_bytes_scanned,
        ) {
            (RequestLimit::Bounded(max), _) if requests > max => Some(Refused::Requests {
                spent: requests.saturating_sub(1),
                max,
            }),
            (_, ByteLimit::Bounded(max)) if bytes >= max => {
                Some(Refused::Bytes { spent: bytes, max })
            }
            _ => None,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Refused>> {
        self.refused.lock().unwrap_or_else(PoisonError::into_inner)
    }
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
