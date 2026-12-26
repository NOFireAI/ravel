//! The investigation receipt on an ES|QL statement's audit record (ADR-5060
//! decision 8), end to end: `POST /api/v1/esql` on a real
//! [`ravel_server::start`] server, its real audit pipeline, and the record
//! read back from the stored object.

#![cfg(feature = "esql")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/receipt.rs"]
mod support;

use std::sync::Arc;

use ravel_maintain::ReceiptKeys;
use ravel_maintain::receipt::{ErasureSet, object_set_digest};
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::memory::MemoryStore;
use ravel_query::RequestLimit;
use support::*;

/// Runs `query` over the first four hours, which hold every object published
/// here.
async fn esql(server: &Server, query: &str) -> (u16, serde_json::Value) {
    let body = serde_json::json!({"query": query, "start": 0.0, "end": NOW_S as f64});
    server.post("/api/v1/esql", body).await
}

fn digest(keys: &[&str]) -> String {
    hex::encode(object_set_digest(keys.iter().copied()))
}

/// The digest of an erasure set holding no predicate, under the test's key.
fn no_erasure() -> String {
    let keys = ReceiptKeys::derive(&TOKEN_KEY).for_tenant(&tenant());
    let none = ErasureSet::of(Some(&keys.erasure), Vec::new());
    format!("v1:{}", hex::encode(none.digest.expect("keyed")))
}

/// A tenant with two log objects and two metrics objects, and the log
/// objects' keys.
async fn logs_and_metrics() -> (Arc<dyn ObjectStoreBackend>, [String; 2]) {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    for seq in 1..=2u64 {
        publish_segment(store.as_ref(), seq, &[(100 * seq as i64, 1.0)]).await;
    }
    let logs = [
        publish_logs(store.as_ref(), 1, &[(100, "one"), (101, "two")]).await,
        publish_logs(store.as_ref(), 2, &[(200, "three")]).await,
    ];
    (store, logs)
}

/// `FROM logs` records the tenant's log objects and no metrics object, and
/// the rest of the receipt a SQL statement records. Its window is the one the
/// statement resolved, not the clock.
#[tokio::test]
async fn an_esql_statement_records_the_object_set_it_read() {
    let (store, logs) = logs_and_metrics().await;
    let server = Server::start(&store, redacted()).await;
    let (status, value) = esql(&server, "FROM logs | KEEP body | LIMIT 10").await;
    assert_eq!(status, 200, "{value}");
    assert_eq!(value["data"]["rows"].as_array().map(Vec::len), Some(3));
    server.stop().await;

    let record = stored_record(store.as_ref()).await;
    let logs = digest(&logs.each_ref().map(String::as_str));
    assert_eq!(
        attrs_under(&record, &["objects.", "erasure."]),
        [
            ("erasure.count", "0"),
            ("erasure.digest", no_erasure().as_str()),
            ("objects.count", "2"),
            ("objects.digest", logs.as_str()),
            ("objects.logs.count", "2"),
            ("objects.logs.digest", logs.as_str()),
            ("objects.logs.head", "none"),
        ]
    );
    assert_eq!(record["query.window.basis"], "statement");
    assert_eq!(record["query.window_start_ns"], "0");
    assert_eq!(record["query.window_end_ns"], NOW_NS.to_string());
    assert_eq!(record["query.status"], "ok");
    assert_eq!(record["query.outcome"], "ok");
    assert_eq!(record["query.coverage"], "complete");
    assert_eq!(record["query.cost.basis"], "phases");
    assert_eq!(record["query.result.state"], "complete");
    assert_eq!(record["query.result.rows"], "3");
    assert_eq!(record["query.result.digest.rows"], "3");
    assert_eq!(record["query.result.unstable"], "unordered_limit");
    assert!(record.contains_key("query.fingerprint"), "{record:?}");
    assert!(unknown(&record).is_empty(), "{record:?}");
}

/// With no bounds in the request, the recorded window is the one the
/// statement's own text gives.
#[tokio::test]
async fn an_esql_statement_records_the_window_its_text_gives() {
    let (store, _) = logs_and_metrics().await;
    let server = Server::start(&store, redacted()).await;
    let body =
        serde_json::json!({"query": "FROM logs | WHERE @timestamp >= NOW() - 1 hour | LIMIT 10"});
    let (status, value) = server.post("/api/v1/esql", body).await;
    assert_eq!(status, 200, "{value}");
    server.stop().await;

    let record = stored_record(store.as_ref()).await;
    let bound = |name: &str| -> i64 { record[name].parse().expect("a number") };
    assert_eq!(record["query.window.basis"], "statement");
    assert_eq!(
        bound("query.window_end_ns") - bound("query.window_start_ns"),
        // The end is exclusive, so a row at the query clock is kept.
        NS_PER_HOUR + 1
    );
}

/// A `ROW` statement has no window and reads no object, on a tenant that has
/// both kinds. The two sets are recorded as empty and not as unknown. None of
/// the three query budgets applies to it, and its one row has nothing unstable
/// about it whatever the statement does with it, so both of those are absent
/// and not named.
///
/// FLIP: `None` for the budgets a `ROW` runs under names `budgets.enforced`;
/// the executor's ceilings for it write the attribute. `None` for the reasons
/// in `SqlRun::tableless` names `result.unstable`.
#[tokio::test]
async fn a_row_statement_records_no_window_and_no_objects() {
    for query in ["ROW a = 1, b = \"x\"", "ROW a = 1.5 | STATS m = AVG(a)"] {
        assert_row_record(query).await;
    }
}

async fn assert_row_record(query: &str) {
    let (store, _) = logs_and_metrics().await;
    let server = Server::start(&store, redacted()).await;
    let (status, value) = esql(&server, query).await;
    assert_eq!(status, 200, "{value}");
    server.stop().await;

    let record = stored_record(store.as_ref()).await;
    assert_eq!(attrs_under(&record, &["budgets.", "result.unstable"]), []);
    assert_eq!(
        attrs_under(&record, &["window", "objects.", "erasure.", "cost."]),
        [
            ("cost.basis", "pooled"),
            ("cost.total", "get=0,list=0,head=0,wire_bytes=0"),
            ("erasure.count", "0"),
            ("erasure.digest", no_erasure().as_str()),
            ("objects.count", "0"),
            ("objects.digest", digest(&[]).as_str()),
            ("window.basis", "none"),
        ]
    );
    assert_eq!(record["query.outcome"], "ok");
    assert_eq!(record["query.result.state"], "complete");
    assert_eq!(record["query.result.rows"], "1");
    assert_eq!(record["query.result.digest.rows"], "1");
    assert_eq!(
        unknown(&record),
        ["budgets.exceeded", "budgets.report", "strategy"]
    );
}

/// A statement that ran out of a budget is recorded as refused with that
/// budget, what it spent as one total, and no result digest. One that bound
/// no column is an error with no refusal and no window. A failed `FROM` records
/// the budgets it ran under, and a failed `ROW`, which ran under none, neither
/// records them nor names them unknown.
#[tokio::test]
async fn a_failed_esql_statement_records_how_it_ended() {
    let failed = [
        "budgets.exceeded",
        "budgets.report",
        "coverage",
        "erasure.count",
        "erasure.digest",
        "objects.count",
        "objects.digest",
        "objects.tables",
        "strategy",
        "strategy.count_index",
    ];
    for (query, limit, outcome, refusal, window, total, enforced) in [
        (
            "FROM logs | LIMIT 10",
            RequestLimit::Bounded(1),
            "refused",
            Some("budget_requests"),
            &[
                ("window.basis", "statement"),
                ("window_end_ns", "14400000000000"),
                ("window_start_ns", "0"),
            ][..],
            "get=5,list=2,head=0,wire_bytes=566",
            Some("bytes=unlimited,requests=1,segments=1024"),
        ),
        (
            "FROM logs | WHERE no_such_column == 1",
            RequestLimit::Unlimited,
            "error",
            None,
            &[("window.basis", "none")],
            "get=0,list=0,head=0,wire_bytes=0",
            Some("bytes=unlimited,requests=unlimited,segments=1024"),
        ),
        (
            "ROW a = 1 | WHERE no_such_column == 1",
            RequestLimit::Unlimited,
            "error",
            None,
            &[("window.basis", "none")],
            "get=0,list=0,head=0,wire_bytes=0",
            None,
        ),
    ] {
        let (store, _) = logs_and_metrics().await;
        let server = Server::start_with(&store, redacted(), limit).await;
        let (status, value) = esql(&server, query).await;
        assert!(status >= 400, "{value}");
        server.stop().await;

        let record = stored_record(store.as_ref()).await;
        assert_eq!(record["query.status"], "error", "{query}");
        assert_eq!(record["query.outcome"], outcome, "{query}");
        assert_eq!(record.get("query.refusal").map(String::as_str), refusal);
        assert_eq!(attrs_under(&record, &["window"]), window, "{query}");
        let recorded = record.get("query.budgets.enforced").map(String::as_str);
        assert_eq!(recorded, enforced, "{query}");
        assert_eq!(
            attrs_under(&record, &["cost.", "result."]),
            [
                ("cost.basis", "pooled"),
                ("cost.total", total),
                ("result.key_id", ReceiptKeys::derive(&TOKEN_KEY).key_id()),
                ("result.state", "none"),
            ],
            "{query}"
        );
        assert_eq!(unknown(&record), failed, "{query}");
    }
}
