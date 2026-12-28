//! A test store that simulates the HTTP requests behind each GET call, for
//! tests of the per-query count of extra GET requests (ADR-5171 decision 2).
//! Built only for this crate's tests and with the `test-support` feature.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError, tally_request,
};

/// A clock that stands still, for an
/// [`InstrumentedStore`](ravel_object_store::instrument::InstrumentedStore)
/// read only for its counters.
pub struct StillClock;

impl ravel_object_store::instrument::MonotonicClock for StillClock {
    fn now_nanos(&self) -> u64 {
        0
    }
}

/// One `get` call a [`TallyingStore`] served.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TalliedGet {
    pub key: String,
    pub range: GetRange,
    /// The HTTP requests the call simulated.
    pub requests: u64,
}

/// The HTTP requests a `get` of a key and range simulates.
type RequestsFn = Box<dyn Fn(&str, &GetRange) -> u64 + Send + Sync>;

/// A decorator whose `get` calls [`tally_request`] a caller-chosen number of
/// times before it reads from the inner store, the way an adapter's HTTP
/// connector would for a split read or a retried one. It yields between
/// requests, so a call spans several polls. Every other method delegates.
pub struct TallyingStore {
    inner: Arc<dyn ObjectStoreBackend>,
    requests: RequestsFn,
    fail_gets: AtomicBool,
    calls: Mutex<Vec<TalliedGet>>,
}

impl TallyingStore {
    /// A store whose `get` of `key` and `range` simulates
    /// `requests(key, range)` HTTP requests.
    pub fn new(
        inner: Arc<dyn ObjectStoreBackend>,
        requests: impl Fn(&str, &GetRange) -> u64 + Send + Sync + 'static,
    ) -> Self {
        TallyingStore {
            inner,
            requests: Box::new(requests),
            fail_gets: AtomicBool::new(false),
            calls: Mutex::new(Vec::new()),
        }
    }

    /// A store that simulates 5 requests for a whole-object read, 4 for a
    /// suffix read and 3 for a bounded range.
    pub fn by_range_kind(inner: Arc<dyn ObjectStoreBackend>) -> Self {
        Self::new(inner, |_, range| match range {
            GetRange::Full => 5,
            GetRange::Suffix(_) => 4,
            GetRange::Range(..) => 3,
        })
    }

    /// While set, every `get` fails with a transient error after simulating
    /// its requests.
    pub fn fail_gets(&self, fail: bool) {
        self.fail_gets.store(fail, Ordering::SeqCst);
    }

    /// Every `get` call served so far, in call order.
    pub fn calls(&self) -> Vec<TalliedGet> {
        self.calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Calls served so far as `(whole-object, suffix, bounded range)` counts.
    pub fn calls_by_kind(&self) -> (u64, u64, u64) {
        let mut kinds = (0, 0, 0);
        for call in self.calls() {
            match call.range {
                GetRange::Full => kinds.0 += 1,
                GetRange::Suffix(_) => kinds.1 += 1,
                GetRange::Range(..) => kinds.2 += 1,
            }
        }
        kinds
    }

    /// The requests simulated beyond one per call, summed over every call:
    /// what a caller charging each call's tally less one reports in total.
    pub fn extra_requests(&self) -> u64 {
        self.calls()
            .iter()
            .map(|call| call.requests.saturating_sub(1))
            .sum()
    }
}

#[async_trait]
impl ObjectStoreBackend for TallyingStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        let requests = (self.requests)(key, &range);
        self.calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(TalliedGet {
                key: key.to_string(),
                range,
                requests,
            });
        for _ in 0..requests {
            tally_request();
            tokio::task::yield_now().await;
        }
        if self.fail_gets.load(Ordering::SeqCst) {
            return Err(StoreError::Transient(
                "TallyingStore: injected GET failure".to_string(),
            ));
        }
        self.inner.get(key, range).await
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
