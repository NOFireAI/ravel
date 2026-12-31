//! The investigation receipt on an analytics and an exemplars record
//! (ADR-5060 decision 8), end to end: a real [`ravel_server::start`] server,
//! its real audit pipeline, and the record read back from the stored object.
//! Neither surface returns the snapshot it read, so each records how it ended,
//! where its window came from and what it spent, and names the rest unknown.

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/receipt.rs"]
mod support;

use std::sync::Arc;

use ravel_maintain::ReceiptKeys;
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::memory::MemoryStore;
use ravel_query::RequestLimit;
use support::*;

/// What a statement that failed names unknown, whatever its surface.
const FAILED: [&str; 10] = [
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

async fn analytics(server: &Server) -> (u16, serde_json::Value) {
    let body = serde_json::json!({
        "query": "m",
        "start": 0.0,
        "end": NOW_S as f64,
        "step": 60.0,
        "op": {"type": "summary", "percentiles": [0.5]},
    });
    server.post("/api/v1/analytics", body).await
}

async fn exemplars(server: &Server) -> (u16, serde_json::Value) {
    let end = NOW_S.to_string();
    server
        .get(
            "/api/v1/query_exemplars",
            &[("query", "m"), ("start", "0"), ("end", &end)],
        )
        .await
}

async fn one_metric() -> Arc<dyn ObjectStoreBackend> {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), 1, &[(100, 1.0)]).await;
    store
}

/// What every one of these records says, whichever way the read ended.
fn assert_common(record: &Attrs, language: &str) {
    assert_eq!(record["query.language"], language);
    assert_eq!(record["query.receipt.version"], "1");
    assert!(record.contains_key("query.fingerprint"), "{record:?}");
    assert_eq!(
        attrs_under(record, &["window"]),
        [
            ("window.basis", "request"),
            ("window_end_ns", NOW_NS.to_string().as_str()),
            ("window_start_ns", "0"),
        ]
    );
    for name in unknown(record) {
        assert!(!record.contains_key(&format!("query.{name}")), "{name}");
    }
}

/// An analytics query records its window, outcome, coverage, strategy, and
/// its cost by phase, which adds up to what the response reports.
#[tokio::test]
async fn an_analytics_record_names_what_it_cannot_supply() {
    let store = one_metric().await;
    let server = Server::start(&store, redacted()).await;
    let (status, value) = analytics(&server).await;
    assert_eq!(status, 200, "{value}");
    server.stop().await;

    let record = stored_record(store.as_ref()).await;
    assert_common(&record, "analytics");
    assert_eq!(record["query.status"], "ok");
    assert_eq!(record["query.outcome"], "ok");
    assert_eq!(record["query.coverage"], "complete");
    assert_eq!(record["query.strategy"], "exhaustive_scan");
    let nothing = "get=0,list=0,head=0,wire_bytes=0,retried=0,retried_wire_bytes=0";
    assert_eq!(
        attrs_under(&record, &["cost."]),
        [
            ("cost.basis", "phases"),
            ("cost.fetch", nothing),
            ("cost.keyIndex", nothing),
            (
                "cost.plan",
                "get=1,list=0,head=0,wire_bytes=316,retried=0,retried_wire_bytes=0"
            ),
            ("cost.probe", nothing),
            (
                "cost.resolve",
                "get=4,list=2,head=0,wire_bytes=283,retried=0,retried_wire_bytes=0"
            ),
            ("cost.rollup", nothing),
            ("cost.scan", nothing),
        ]
    );
    let spent = &value["stats"]["accounting"];
    assert_eq!(spent["s3GetRequests"], 5, "{spent}");
    assert_eq!(spent["s3ListRequests"], 2, "{spent}");
    assert_eq!(
        attrs_under(&record, &["budgets."]),
        [(
            "budgets.enforced",
            "bytes=unlimited,requests=1527800,segments=1024"
        )]
    );
    assert_eq!(
        unknown(&record),
        [
            "budgets.exceeded",
            "budgets.report",
            "erasure.count",
            "erasure.digest",
            "objects.count",
            "objects.digest",
            "objects.tables",
            "result.digest",
            "result.digest.rows",
            "result.rows",
            "result.state",
            "result.unstable",
        ]
    );
}

/// An exemplars read records its window, its outcome and one total cost. It
/// runs under no scanned-bytes budget, so `enforced` names the other two.
#[tokio::test]
async fn an_exemplars_record_names_what_it_cannot_supply() {
    let store = one_metric().await;
    let server = Server::start(&store, redacted()).await;
    let (status, value) = exemplars(&server).await;
    assert_eq!(status, 200, "{value}");
    server.stop().await;

    let record = stored_record(store.as_ref()).await;
    assert_common(&record, "exemplars");
    assert_eq!(record["query.status"], "ok");
    assert_eq!(record["query.outcome"], "ok");
    assert_eq!(
        attrs_under(&record, &["cost."]),
        [
            ("cost.basis", "pooled"),
            ("cost.total", "get=5,list=2,head=0,wire_bytes=599"),
        ]
    );
    assert_eq!(
        attrs_under(&record, &["budgets."]),
        [("budgets.enforced", "requests=1527800,segments=1024")]
    );
    assert_eq!(
        unknown(&record),
        [
            "budgets.exceeded",
            "budgets.report",
            "coverage",
            "erasure.count",
            "erasure.digest",
            "objects.count",
            "objects.digest",
            "objects.tables",
            "result.digest",
            "result.digest.rows",
            "result.rows",
            "result.state",
            "result.unstable",
            "strategy",
        ]
    );
}

/// Out of its request budget, each is recorded as refused with that budget,
/// what it spent, and no result.
#[tokio::test]
async fn a_refused_read_records_the_budget_that_refused_it() {
    for (language, spent) in [
        // Refused once its plan is priced, before the segment is read.
        ("analytics", "get=4,list=2,head=0,wire_bytes=283"),
        // Refused by the read that ends past the budget.
        ("exemplars", "get=5,list=2,head=0,wire_bytes=599"),
    ] {
        let store = one_metric().await;
        let server = Server::start_with(&store, redacted(), RequestLimit::Bounded(1)).await;
        let (status, value) = match language {
            "analytics" => analytics(&server).await,
            _ => exemplars(&server).await,
        };
        assert!(status >= 400, "{language}: {value}");
        server.stop().await;

        let record = stored_record(store.as_ref()).await;
        assert_common(&record, language);
        assert_eq!(record["query.status"], "error", "{language}");
        assert_eq!(record["query.outcome"], "refused", "{language}");
        assert_eq!(record["query.refusal"], "budget_requests", "{language}");
        assert_eq!(
            attrs_under(&record, &["cost.", "result."]),
            [
                ("cost.basis", "pooled"),
                ("cost.total", spent),
                ("result.key_id", ReceiptKeys::derive(&TOKEN_KEY).key_id()),
                ("result.state", "none"),
            ],
            "{language}"
        );
        assert_eq!(unknown(&record), FAILED, "{language}");
    }
}
