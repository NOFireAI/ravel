//! `ravel_ingest_flush_store_requests_total` on `/metrics` of a running server
//! (ADR-5567 task 1b): all six samples from the start, and each of a logs
//! flush's two store calls under its own `put`.
#![allow(clippy::expect_used)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::AnyValue;
use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValueKind;
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use prost::Message;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::request_tally::tally_request;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_server::Mode;

#[path = "support/delta_ingest.rs"]
mod support;

const FAMILY: &str = "ravel_ingest_flush_store_requests_total";
/// What [`TallyingStore`] tallies for each PUT of a log data object.
const DATA_REQUESTS: u64 = 3;
/// What it tallies for each PUT of a log commit record.
const COMMIT_REQUESTS: u64 = 5;

/// A `MemoryStore` whose PUTs of log data objects and log commit records tally
/// a fixed number of requests each, from the future the caller awaits, as a
/// store client that retried would.
struct TallyingStore {
    inner: MemoryStore,
    data_puts: AtomicU64,
    commit_puts: AtomicU64,
}

#[async_trait]
impl ObjectStoreBackend for TallyingStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        let requests = if key.contains("/l/l0/") {
            self.data_puts.fetch_add(1, Ordering::SeqCst);
            DATA_REQUESTS
        } else if key.contains("/l/c/") {
            self.commit_puts.fetch_add(1, Ordering::SeqCst);
            COMMIT_REQUESTS
        } else {
            0
        };
        for _ in 0..requests {
            tally_request();
            tokio::task::yield_now().await;
        }
        self.inner.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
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
        // multipart: false to match the refusing default `put_multipart` this
        // double inherits.
        Capabilities {
            multipart: false,
            ..self.inner.capabilities()
        }
    }
}

/// The family's samples on the scraped page, by label set.
async fn samples(base: &str) -> BTreeMap<String, u64> {
    let page = reqwest::get(format!("{base}/metrics"))
        .await
        .expect("metrics request completes")
        .text()
        .await
        .expect("metrics body is text");
    page.lines()
        .filter_map(|line| line.strip_prefix(FAMILY)?.split_once(' '))
        .map(|(labels, value)| (labels.to_string(), value.parse().expect("a whole number")))
        .collect()
}

/// All six samples, 0 but for the two of the logs signal.
fn expected(logs_data: u64, logs_commit: u64) -> BTreeMap<String, u64> {
    [
        ("metrics", "data", 0),
        ("metrics", "commit", 0),
        ("logs", "data", logs_data),
        ("logs", "commit", logs_commit),
        ("spans", "data", 0),
        ("spans", "commit", 0),
    ]
    .into_iter()
    .map(|(signal, put, value)| {
        let labels = format!("{{mode=\"gateway\",signal=\"{signal}\",put=\"{put}\"}}");
        (labels, value)
    })
    .collect()
}

fn logs_body() -> Vec<u8> {
    let now_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos() as u64;
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records: vec![LogRecord {
                    time_unix_nano: now_ns,
                    body: Some(AnyValue {
                        value: Some(AnyValueKind::StringValue("line".to_string())),
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

#[tokio::test]
async fn flush_store_requests_are_on_the_metrics_page() {
    let tallying = Arc::new(TallyingStore {
        inner: MemoryStore::new(),
        data_puts: AtomicU64::new(0),
        commit_puts: AtomicU64::new(0),
    });
    let store: Arc<dyn ObjectStoreBackend> = tallying.clone();
    let running = support::start(&store, support::config(Mode::Gateway)).await;
    let base = format!("http://{}", running.http_addr);
    assert_eq!(samples(&base).await, expected(0, 0));

    // Strict: the answer comes once the commit record is published.
    let response = reqwest::Client::new()
        .post(format!("{base}/v1/logs"))
        .header("authorization", format!("Bearer {}", support::TOKEN))
        .header("content-type", "application/x-protobuf")
        .header("x-ravel-ingest-mode", "strict")
        .body(logs_body())
        .send()
        .await
        .expect("export completes");
    assert_eq!(response.status().as_u16(), 200);

    let puts = [&tallying.data_puts, &tallying.commit_puts].map(|n| n.load(Ordering::SeqCst));
    assert_eq!(puts, [1, 1], "one flush, one call of each kind");
    assert_eq!(
        samples(&base).await,
        expected(DATA_REQUESTS, COMMIT_REQUESTS)
    );
    support::stop(running).await;
}
