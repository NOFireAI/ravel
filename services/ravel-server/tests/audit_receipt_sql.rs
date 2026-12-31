//! The investigation receipt on a SQL statement's audit record (ADR-5060
//! decision 8), end to end: a real [`ravel_server::start`] server over a
//! `MemoryStore`, its real audit pipeline, and the record read back either
//! through the tenant's own `audit` table or from the stored object.

#![cfg(feature = "sql")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/receipt.rs"]
mod support;

use std::collections::BTreeMap;
use std::sync::Arc;

use ravel_catalog::{Catalog, CatalogConfig};
use ravel_commit::keys;
use ravel_maintain::ReceiptKeys;
use ravel_maintain::receipt::{ErasureSet, object_set_digest};
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_query::erasure::ErasurePredicate;
use ravel_server::config::AuditTextArg;
use ravel_types::{Signal, TimeRange};
use support::*;
use uuid::Uuid;

/// `sql` run by an executor of the test's own over `store`: what the
/// statement's resolve returns, reported by the executor and not by a receipt.
async fn executor_outcome(store: &Arc<dyn ObjectStoreBackend>, sql: &str) -> ravel_sql::SqlOutcome {
    let catalog =
        Arc::new(Catalog::new(Arc::clone(store), CatalogConfig::default()).expect("catalog"));
    ravel_sql::SqlExecutor::new(
        catalog,
        ravel_query::SegmentFetcher::new(Arc::clone(store)),
        ravel_query::LogSegmentFetcher::new(Arc::clone(store)),
        ravel_sql::SpanSegmentFetcher::new(Arc::clone(store)),
        ravel_sql::SqlConfig::default(),
        1 << 30,
    )
    .execute(
        tenant(),
        &ravel_sql::SqlRequest {
            sql: sql.to_string(),
            window: TimeRange {
                start_ns: 0,
                end_ns: NOW_NS,
            },
            window_defaulted: false,
            min_tokens: Vec::new(),
            now_ns: NOW_NS,
            deadline: std::time::Duration::from_secs(30),
            row_window: false,
            max_rows: None,
            budgets: None,
        },
    )
    .await
    .expect("the statement runs")
}

/// The digest and the count a record carries are those of the segment set the
/// executor ran over, read back through the tenant's own `audit` table.
#[tokio::test]
async fn an_audited_sql_statement_records_the_executors_object_set_digest() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let mut published = Vec::new();
    for seq in [2u64, 3, 1] {
        let ts = 100 * seq as i64;
        published.push(publish_segment(store.as_ref(), seq, &[(ts, 1.0), (ts + 1, 2.5)]).await);
    }
    let sql = "SELECT ts, value FROM samples";
    let outcome = executor_outcome(&store, sql).await;
    published.sort_unstable();
    assert_eq!(outcome.segment_set, published, "every published segment");

    let server = Server::start(&store, redacted()).await;
    let (status, value) = server.sql(sql, 0, NOW_S).await;
    assert_eq!(status, 200, "{value}");
    assert_eq!(value["data"]["rows"].as_array().map(Vec::len), Some(6));

    let read = server
        .audit_table(&[
            "query.objects.digest",
            "query.objects.count",
            "query.objects.samples.digest",
            "query.objects.samples.count",
            "query.objects.samples.head",
            "query.receipt.version",
            "query.receipt.unknown",
            "query.window.basis",
            "query.coverage",
            "query.erasure.count",
            "query.outcome",
            "query.status",
            "query.result.state",
            "query.result.rows",
            "query.result.digest",
            "query.result.digest.rows",
            "query.result.key_id",
            "query.result.unstable",
        ])
        .await;
    let digest = hex::encode(object_set_digest(
        outcome.segment_set.iter().map(String::as_str),
    ));
    let count = outcome.segment_set.len().to_string();
    let keys = ReceiptKeys::derive(&TOKEN_KEY);
    let result = ravel_sql::result_digest::digest_output(
        keys.for_tenant(&tenant()).result,
        &outcome.output,
        None,
    )
    .await
    .expect("the result digests");
    let want = [
        Some(digest.as_str()),
        Some(count.as_str()),
        Some(digest.as_str()),
        Some(count.as_str()),
        Some("none"),
        Some("1"),
        // Every field is supplied.
        None,
        Some("request"),
        Some("complete"),
        Some("0"),
        Some("ok"),
        Some("ok"),
        Some("complete"),
        Some("6"),
        Some(&format!("v1:{}", hex::encode(result.digest))),
        Some("6"),
        Some(keys.key_id()),
        None,
    ];
    let read: Vec<Option<&str>> = read.iter().map(Option::as_deref).collect();
    assert_eq!(read, want);
    server.stop().await;
}

/// A join of `exemplars` and `spans` records the objects and the HEAD of each
/// under the table's own name, and names nothing unknown.
///
/// FLIP: a `ReceiptTable` without `Exemplars` leaves the per-table attributes
/// out and names `objects.tables` unknown.
#[tokio::test]
async fn a_join_of_exemplars_and_spans_records_each_tables_objects() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let (exemplars, spans) = publish_exemplar_and_span(store.as_ref()).await;
    let server = Server::start(&store, redacted()).await;
    let (status, value) = server
        .sql(
            "SELECT e.value, s.name FROM exemplars e JOIN spans s ON e.trace_id = s.trace_id",
            0,
            NOW_S,
        )
        .await;
    assert_eq!(status, 200, "{value}");
    assert_eq!(
        value["data"]["rows"],
        serde_json::json!([[0.5, "checkout"]]),
        "{value}"
    );
    server.stop().await;

    let record = stored_record(store.as_ref()).await;
    assert_eq!(unknown(&record), Vec::<&str>::new());
    let digest = |keys: &[&str]| hex::encode(object_set_digest(keys.iter().copied()));
    let mut both = [exemplars.as_str(), spans.as_str()];
    both.sort_unstable();
    let (both, exemplars, spans) = (digest(&both), digest(&[&exemplars]), digest(&[&spans]));
    assert_eq!(
        attrs_under(&record, &["objects."]),
        [
            ("objects.count", "2"),
            ("objects.digest", both.as_str()),
            ("objects.exemplars.count", "1"),
            ("objects.exemplars.digest", exemplars.as_str()),
            ("objects.exemplars.head", "none"),
            ("objects.spans.count", "1"),
            ("objects.spans.digest", spans.as_str()),
            ("objects.spans.head", "none"),
        ]
    );
}

/// The record names the objects the statement read, not the ones a resolve
/// after it would find: a segment committed while the statement is fetching is
/// in neither the answer nor the digest.
#[tokio::test]
async fn an_object_committed_during_the_statement_is_not_in_its_digest() {
    let store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    let backend: Arc<dyn ObjectStoreBackend> = store.clone();
    let first = publish_segment(backend.as_ref(), 1, &[(100, 1.0)]).await;
    let gate = store.hold(Op::Get, Some("/m/l0/".to_string()), Occurrence::Nth(1));
    let server = Server::start(&backend, redacted()).await;

    let sql = "SELECT ts, value FROM samples";
    let (statement, second) = tokio::join!(server.sql(sql, 0, NOW_S), async {
        gate.wait_until_held(1).await;
        let second = publish_segment(backend.as_ref(), 2, &[(200, 2.0)]).await;
        for id in gate.held() {
            gate.release(id);
        }
        second
    });
    assert_eq!(statement.0, 200, "{}", statement.1);
    assert_eq!(
        statement.1["data"]["rows"].as_array().map(Vec::len),
        Some(1),
        "the statement read its own snapshot"
    );

    let digest = |keys: &[&str]| hex::encode(object_set_digest(keys.iter().copied()));
    let record = stored_record(backend.as_ref()).await;
    assert_eq!(record["query.objects.count"], "1");
    assert_eq!(record["query.objects.digest"], digest(&[&first]));

    // A resolve now does find the second one, so the check above could fail.
    let later = executor_outcome(&backend, sql).await;
    let later: Vec<&str> = later.segment_set.iter().map(String::as_str).collect();
    assert_eq!(digest(&later), digest(&[&first, &second]));
    server.stop().await;
}

/// Submits one pending metrics erasure request on `user` = `value`.
async fn submit_erasure(store: &dyn ObjectStoreBackend, value: &str) {
    let request_id = Uuid::from_u128(77);
    let request = ravel_proto::commit::v1::ErasureRequest {
        format_version: 1,
        tenant_hash: tenant().0.to_vec(),
        signal: ravel_commit::signal::to_proto(Signal::Metrics) as i32,
        request_id: request_id.to_string(),
        created_unix_ns: 1,
        predicate: vec![ravel_proto::commit::v1::ErasurePredicateMatcher {
            key: "user".to_string(),
            value: value.to_string(),
        }],
        window_start_ns: 0,
        window_end_ns: 0,
        reason: String::new(),
    };
    let key =
        keys::erasure_request_key(&tenant(), Signal::Metrics, request_id).expect("erasure key");
    store
        .put(
            &key,
            ravel_commit::erasure::encode_request(&request),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("erasure request written");
}

/// Neither a literal of the statement nor a value of a pending erasure
/// predicate reaches a decoded attribute through the receipt. Under
/// `redacted` no attribute holds either; under `plaintext` each is in
/// `query.text` when the statement holds it, which shows the search finds what
/// is there, and nowhere else. The fingerprint and the erasure digest are the
/// same under both, and the fingerprint is the same for another literal.
#[tokio::test]
async fn no_literal_and_no_erased_value_reaches_the_record_through_the_receipt() {
    const LITERAL: &str = "sekrit-literal-7f3a";
    const ERASED: &str = "erased.person@example.com";
    let mut fingerprints = Vec::new();
    for (text, literal, holds_literal, holds_erased) in [
        (AuditTextArg::Redacted, LITERAL, &[][..], &[][..]),
        (AuditTextArg::Plaintext, LITERAL, &["query.text"], &[]),
        (AuditTextArg::Redacted, ERASED, &[], &[]),
        (
            AuditTextArg::Plaintext,
            ERASED,
            &["query.text"],
            &["query.text"],
        ),
    ] {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        publish_segment(store.as_ref(), 1, &[(100, 1.0)]).await;
        submit_erasure(store.as_ref(), ERASED).await;
        let server = Server::start(&store, policy(text, Some(TOKEN_KEY_HEX))).await;
        let sql = format!("SELECT value FROM samples WHERE label(labels, 'job') = '{literal}'");
        let (status, value) = server.sql(&sql, 0, NOW_S).await;
        assert_eq!(status, 200, "{value}");
        server.stop().await;

        let record = stored_record(store.as_ref()).await;
        let holding = |needle: &str| -> Vec<&str> {
            record
                .iter()
                .filter(|(key, value)| key.contains(needle) || value.contains(needle))
                .map(|(key, _)| key.as_str())
                .collect()
        };
        assert_eq!(holding(literal), holds_literal, "{text:?} {literal}");
        assert_eq!(holding(ERASED), holds_erased, "{text:?} {literal}");

        let predicate =
            ErasurePredicate::windowless(vec![("user".to_string(), ERASED.to_string())]);
        let keys = ReceiptKeys::derive(&TOKEN_KEY).for_tenant(&tenant());
        let erasure = ErasureSet::of(Some(&keys.erasure), vec![predicate.canonical_bytes()]);
        assert_eq!(record["query.erasure.count"], "1");
        assert_eq!(
            record["query.erasure.digest"],
            format!("v1:{}", hex::encode(erasure.digest.expect("keyed")))
        );
        fingerprints.push(record["query.fingerprint"].clone());
    }
    let first = fingerprints[0].clone();
    assert_eq!(fingerprints, vec![first; 4]);
}

/// A statement naming no table read no object and met no pending erasure, on
/// a tenant that has both; one naming `logs` read the log objects and no
/// other.
///
/// Flipped: a rule that drops only the per-table entries records the three
/// objects and the one predicate of the default `samples` lane.
#[tokio::test]
async fn a_statement_records_the_objects_of_the_tables_it_names_and_no_others() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    for seq in 1..=3u64 {
        publish_segment(store.as_ref(), seq, &[(100 * seq as i64, 1.0)]).await;
    }
    let logs = [
        publish_logs(store.as_ref(), 1, &[(100, "one"), (101, "two")]).await,
        publish_logs(store.as_ref(), 2, &[(200, "three")]).await,
    ];
    submit_erasure(store.as_ref(), "u1").await;
    let digest = |keys: &[String]| hex::encode(object_set_digest(keys.iter().map(String::as_str)));
    let receipt_keys = ReceiptKeys::derive(&TOKEN_KEY).for_tenant(&tenant());
    let no_erasure = format!(
        "v1:{}",
        hex::encode(
            ErasureSet::of(Some(&receipt_keys.erasure), Vec::new())
                .digest
                .expect("keyed")
        )
    );

    let server = Server::start(&store, redacted()).await;
    for (sql, rows, objects, tables) in [
        ("SELECT 1", 1, &[][..], &[][..]),
        ("SELECT column1 FROM (VALUES (1), (2)) t", 2, &[], &[]),
        ("SELECT body FROM logs", 3, &logs, &["logs"]),
    ] {
        let before = stored_records(store.as_ref()).await;
        let (status, value) = server.sql(sql, 0, NOW_S).await;
        assert_eq!(status, 200, "{sql}: {value}");
        assert_eq!(value["data"]["rows"].as_array().map(Vec::len), Some(rows));
        let mut new = stored_records(store.as_ref()).await;
        new.retain(|record| !before.contains(record));
        assert_eq!(new.len(), 1, "{sql}: {new:?}");
        let record = &new[0];

        assert_eq!(
            record["query.objects.count"],
            objects.len().to_string(),
            "{sql}"
        );
        assert_eq!(record["query.objects.digest"], digest(objects), "{sql}");
        assert_eq!(record["query.erasure.count"], "0", "{sql}");
        assert_eq!(record["query.erasure.digest"], no_erasure, "{sql}");
        let named: Vec<&str> = record
            .keys()
            .filter_map(|key| key.strip_prefix("query.objects.")?.strip_suffix(".count"))
            .collect();
        assert_eq!(named, tables, "{sql}");
        for table in tables {
            assert_eq!(
                record[&format!("query.objects.{table}.digest")],
                digest(objects),
                "{sql}"
            );
        }
    }
    // The tenant's metrics lane is not empty, so the zeros above are the rule.
    let (status, _) = server.sql("SELECT value FROM samples", 0, NOW_S).await;
    assert_eq!(status, 200);
    server.stop().await;
    let metrics: Vec<_> = stored_records(store.as_ref())
        .await
        .into_iter()
        .filter(|record| record.contains_key("query.objects.samples.count"))
        .collect();
    assert_eq!(metrics.len(), 1);
    assert_eq!(metrics[0]["query.objects.count"], "3");
    assert_eq!(metrics[0]["query.erasure.count"], "1");
}

/// Each reason a statement can be given reaches the stored record, wherever in
/// the statement it comes from, and a statement with none has no attribute.
#[tokio::test]
async fn the_reasons_a_result_may_differ_are_on_the_stored_record() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), 1, &[(100, 1.0), (101, 2.0)]).await;
    let server = Server::start(&store, redacted()).await;
    for (sql, want) in [
        ("SELECT count(*) FROM samples", None),
        (
            "SELECT ts FROM samples GROUP BY ts HAVING sum(value) > 0",
            Some("float_aggregate"),
        ),
        (
            "SELECT CAST(sum(value) AS BIGINT) FROM samples",
            Some("float_aggregate"),
        ),
        (
            "SELECT row_number() OVER (ORDER BY ts) FROM samples",
            Some("order_dependent_window"),
        ),
        // Marked though it cuts nothing.
        ("SELECT ts FROM samples LIMIT 100", Some("unordered_limit")),
    ] {
        let before = stored_records(store.as_ref()).await;
        let (status, value) = server.sql(sql, 0, NOW_S).await;
        assert_eq!(status, 200, "{sql}: {value}");
        let mut new = stored_records(store.as_ref()).await;
        new.retain(|record| !before.contains(record));
        assert_eq!(new.len(), 1, "{sql}: {new:?}");
        assert_eq!(
            new[0].get("query.result.unstable").map(String::as_str),
            want,
            "{sql}"
        );
    }
    server.stop().await;
}

/// What the guide says the keys do not stop: a statement returning a guessed
/// value under the recorded column's name and type has the digest of the
/// statement that read it from the data. Another guess does not.
#[tokio::test]
async fn a_tenant_can_confirm_a_guessed_result_against_its_own_record() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), 1, &[(100, 7.5)]).await;
    let server = Server::start(&store, redacted()).await;
    for sql in [
        "SELECT value FROM samples",
        "SELECT CAST(7.5 AS DOUBLE) AS value",
        "SELECT CAST(7.6 AS DOUBLE) AS value",
    ] {
        let (status, value) = server.sql(sql, 0, NOW_S).await;
        assert_eq!(status, 200, "{sql}: {value}");
    }
    server.stop().await;
    let mut digests: BTreeMap<String, usize> = BTreeMap::new();
    for record in stored_records(store.as_ref()).await {
        *digests
            .entry(record["query.result.digest"].clone())
            .or_default() += 1;
    }
    let mut counts: Vec<usize> = digests.into_values().collect();
    counts.sort_unstable();
    assert_eq!(
        counts,
        [1, 2],
        "the right guess matches and the wrong one does not"
    );
}

/// One row past the digest's cap, the stored record says that the digest stops
/// at a million rows and that the caller got one more.
#[tokio::test]
async fn a_result_past_the_digest_cap_is_recorded_as_a_truncated_digest() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let server = Server::start(&store, redacted()).await;
    let digits = "(VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9))";
    let sql = format!(
        "SELECT a.column1 AS n FROM {digits} a CROSS JOIN {digits} b CROSS JOIN {digits} c \
         CROSS JOIN {digits} d CROSS JOIN {digits} e CROSS JOIN {digits} f \
         UNION ALL SELECT 0 AS n"
    );
    let response = server
        .client
        .post(format!("{}/api/v1/sql", server.base))
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("accept", "application/vnd.apache.arrow.stream")
        .json(&serde_json::json!({"query": sql, "start": 0, "end": NOW_S}))
        .send()
        .await
        .expect("sql request sent");
    let status = response.status();
    let body = response.bytes().await.expect("the body arrives");
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    server.stop().await;

    let record = stored_record(store.as_ref()).await;
    assert_eq!(record["query.result.state"], "truncated_digest");
    assert_eq!(record["query.result.digest.rows"], "1000000");
    assert_eq!(record["query.result.rows"], "1000001");
    assert_eq!(record["query.result.unstable"], "unordered_limit");
}

/// A required-mode flush that fails still refuses the answer, with the same
/// message, when the record it was flushing carries a receipt.
#[tokio::test]
async fn a_failed_flush_still_answers_503_with_a_receipt_on_the_record() {
    let plan = FaultPlan::empty().with_rule(
        Rule::new(
            Op::Put,
            ScriptedFault::Permanent("audit store down".to_string()),
        )
        .with_key_contains("/u/"),
    );
    let store = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    let backend: Arc<dyn ObjectStoreBackend> = store.clone();
    publish_segment(backend.as_ref(), 1, &[(100, 1.0)]).await;
    let server = Server::start(&backend, redacted()).await;
    let (status, value) = server.sql("SELECT value FROM samples", 0, NOW_S).await;
    assert_eq!(status, 503, "{value}");
    assert!(
        value
            .to_string()
            .contains("query audit is temporarily unavailable"),
        "{value}"
    );
    assert_eq!(store.fault_count(Op::Put, FaultKind::Permanent), 1);
    server.stop().await;
}

/// With `--audit-text plaintext` and no key, the process starts and records
/// what needs none. The three keyed digests are absent and named unknown, and
/// no unkeyed one stands in for them, the erasure digest of a statement that
/// names no table included.
#[tokio::test]
async fn a_process_with_no_key_records_no_key_and_no_digest() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), 1, &[(100, 1.0), (101, 2.0)]).await;
    submit_erasure(store.as_ref(), "u1").await;
    let server = Server::start(&store, policy(AuditTextArg::Plaintext, None)).await;
    let (status, value) = server.sql("SELECT value FROM samples", 0, NOW_S).await;
    assert_eq!(status, 200, "{value}");
    server.stop().await;

    let record = stored_record(store.as_ref()).await;
    assert_eq!(record["query.result.state"], "no_key");
    assert_eq!(record["query.result.rows"], "2");
    assert_eq!(record["query.erasure.count"], "1");
    assert_eq!(record["query.objects.count"], "1");
    assert_eq!(
        unknown(&record),
        [
            "erasure.digest",
            "fingerprint",
            "result.digest",
            "result.digest.rows",
            "result.key_id",
        ]
    );
    for name in unknown(&record) {
        assert!(!record.contains_key(&format!("query.{name}")), "{name}");
    }

    // A statement naming no table: both sets are empty, and only the object
    // set, whose digest takes no key, has one.
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let server = Server::start(&store, policy(AuditTextArg::Plaintext, None)).await;
    let (status, value) = server.sql("SELECT 1", 0, NOW_S).await;
    assert_eq!(status, 200, "{value}");
    server.stop().await;
    let record = stored_record(store.as_ref()).await;
    assert_eq!(record["query.objects.count"], "0");
    assert_eq!(
        record["query.objects.digest"],
        hex::encode(object_set_digest(std::iter::empty()))
    );
    assert_eq!(record["query.erasure.count"], "0");
    assert!(!record.contains_key("query.erasure.digest"), "{record:?}");
    assert!(unknown(&record).contains(&"erasure.digest"), "{record:?}");
}

/// A statement that failed is recorded with how it ended, what it spent as one
/// total, and the objects as unknown rather than as none.
#[tokio::test]
async fn a_failed_statement_records_its_outcome_and_no_objects() {
    let unbounded = ravel_query::RequestLimit::Unlimited;
    for (sql, limit, outcome, refusal) in [
        (
            "SELECT no_such_column FROM samples",
            unbounded,
            "error",
            None,
        ),
        (
            "SELECT value FROM samples",
            ravel_query::RequestLimit::Bounded(1),
            "refused",
            Some("budget_requests"),
        ),
    ] {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        publish_segment(store.as_ref(), 1, &[(100, 1.0)]).await;
        let server = Server::start_with(&store, redacted(), limit).await;
        let (status, value) = server.sql(sql, 0, NOW_S).await;
        assert!(status >= 400, "{value}");
        server.stop().await;

        let record = stored_record(store.as_ref()).await;
        assert_eq!(record["query.status"], "error", "{sql}");
        assert_eq!(record["query.outcome"], outcome, "{sql}");
        assert_eq!(record.get("query.refusal").map(String::as_str), refusal);
        assert_eq!(record["query.result.state"], "none");
        assert_eq!(record["query.cost.basis"], "pooled");
        // Both end after the resolve and before any segment is fetched.
        assert_eq!(
            record["query.cost.total"], "get=4,list=2,head=0,wire_bytes=283",
            "{sql}"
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
                "strategy",
                "strategy.count_index",
            ],
            "{sql}"
        );
    }
}

/// A statement a budget refused records the refusal, that budget's code, what
/// it spent as one total and no result digest.
#[tokio::test]
async fn a_refused_statement_records_the_refusal_and_no_result_digest() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), 1, &[(100, 1.0)]).await;
    let limit = ravel_query::RequestLimit::Bounded(1);
    let server = Server::start_with(&store, redacted(), limit).await;
    let (status, value) = server.sql("SELECT value FROM samples", 0, NOW_S).await;
    assert_eq!(status, 422, "{value}");
    server.stop().await;

    let record = stored_record(store.as_ref()).await;
    assert_eq!(
        attrs_under(&record, &["outcome", "refusal", "cost.", "result."]),
        [
            ("cost.basis", "pooled"),
            ("cost.total", "get=4,list=2,head=0,wire_bytes=283"),
            ("outcome", "refused"),
            ("refusal", "budget_requests"),
            ("result.key_id", ReceiptKeys::derive(&TOKEN_KEY).key_id()),
            ("result.state", "none"),
        ]
    );
}

/// The record of a statement that failed holds nothing of the statement before
/// it on the same client, which answered and recorded its digests. Both are
/// SQL over the same table.
#[tokio::test]
async fn an_error_record_never_carries_the_previous_receipt() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), 1, &[(100, 1.0)]).await;
    let server = Server::start(&store, redacted()).await;
    let (status, value) = server.sql("SELECT value FROM samples", 0, NOW_S).await;
    assert_eq!(status, 200, "{value}");
    let before = stored_records(store.as_ref()).await;
    let answered = stored_record(store.as_ref()).await;
    let (status, value) = server
        .sql("SELECT no_such_column FROM samples", 0, NOW_S)
        .await;
    assert_eq!(status, 422, "{value}");
    server.stop().await;

    let failed = new_record(store.as_ref(), &before).await;
    assert_eq!(answered["query.outcome"], "ok");
    assert_eq!(failed["query.outcome"], "error");
    let digests = [
        "query.erasure.digest",
        "query.fingerprint",
        "query.objects.digest",
        "query.objects.samples.digest",
        "query.result.digest",
    ];
    for name in digests {
        let digest = &answered[name];
        assert!(!failed.values().any(|value| value == digest), "{name}");
    }
    for name in digests.iter().filter(|name| **name != "query.fingerprint") {
        assert!(!failed.contains_key(*name), "{name}");
    }
}

/// Every phase's cost is recorded, and they add up to what the response
/// reported; a statement naming no table reads none.
#[tokio::test]
async fn the_cost_by_phase_is_the_responses_and_no_table_is_named_for_none() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), 1, &[(100, 1.0)]).await;
    let server = Server::start(&store, redacted()).await;
    let (status, value) = server.sql("SELECT value FROM samples", 0, NOW_S).await;
    assert_eq!(status, 200, "{value}");
    let record = stored_record(store.as_ref()).await;
    assert_eq!(record["query.cost.basis"], "phases");
    let figure = |phase: &str, name: &str| -> u64 {
        record[&format!("query.cost.{phase}")]
            .split(',')
            .find_map(|pair| pair.strip_prefix(&format!("{name}=")))
            .expect("the figure is there")
            .parse()
            .expect("a number")
    };
    let phases = value["stats"]["ioShape"]["phases"]
        .as_array()
        .expect("phases");
    assert_eq!(phases.len(), 6);
    for phase in phases {
        let name = phase["phase"].as_str().expect("name");
        for (ours, theirs) in [
            ("get", "getRequests"),
            ("list", "listRequests"),
            ("head", "headRequests"),
            ("wire_bytes", "wireBytes"),
            ("retried", "retriedRequests"),
            ("retried_wire_bytes", "retriedWireBytes"),
        ] {
            assert_eq!(
                phase[theirs].as_u64(),
                Some(figure(name, ours)),
                "{name} {ours}"
            );
        }
    }
    assert!(figure("resolve", "list") > 0, "the resolve listed");
    let fetched: u64 = ["plan", "probe", "scan"]
        .map(|phase| figure(phase, "get"))
        .iter()
        .sum();
    assert!(fetched > 0, "the segment was fetched: {record:?}");
    server.stop().await;

    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let server = Server::start(&store, redacted()).await;
    let (status, value) = server.sql("SELECT 1", 0, NOW_S).await;
    assert_eq!(status, 200, "{value}");
    server.stop().await;
    let record = stored_record(store.as_ref()).await;
    assert_eq!(record["query.result.rows"], "1");
    assert!(!record.contains_key("query.receipt.unknown"), "{record:?}");
    assert!(!record.keys().any(|key| key.contains(".samples.")));
}

/// A PromQL record holds the fingerprint and key id the sink adds beside the
/// receipt of its own run: the object the instant's window holds and not the
/// one after it, the cost by phase, the outcome and the state of the result.
/// The fingerprint is the keyed hash of the query with its literal replaced,
/// so another literal has the same one.
#[tokio::test]
async fn a_promql_record_is_fingerprinted_and_holds_the_receipt_of_its_run() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let read = publish_segment(store.as_ref(), 1, &[(100, 1.0)]).await;
    publish_segment(store.as_ref(), 2, &[(2_000_000_000, 2.0)]).await;
    let server = Server::start(&store, redacted()).await;
    for query in ["m{job=\"a\"}", "m{job=\"b\"}"] {
        let status = server
            .client
            .get(format!("{}/api/v1/query", server.base))
            .header("authorization", format!("Bearer {TOKEN}"))
            .query(&[("query", query), ("time", "1")])
            .send()
            .await
            .expect("query request sent")
            .status();
        assert_eq!(status, 200);
    }
    server.stop().await;

    // Derived here from the token key, not through `ReceiptKeys`.
    let key = blake3::derive_key("ravel audit receipt fingerprint v1", &TOKEN_KEY);
    let key = blake3::keyed_hash(&key, &tenant().0);
    let hash = blake3::keyed_hash(key.as_bytes(), b"m{job=?}").to_hex();
    let fingerprint = format!("v1:{}", &hash[..32]);

    let digest = hex::encode(object_set_digest(std::iter::once(read.as_str())));
    let records = stored_records(store.as_ref()).await;
    assert_eq!(records.len(), 2, "{records:?}");
    assert_ne!(
        records[0]["query.text"], records[1]["query.text"],
        "the two literals have their own tokens"
    );
    for record in &records {
        assert_eq!(record["query.language"], "promql");
        assert_eq!(record["query.receipt.version"], "1");
        assert_eq!(record["query.fingerprint"], fingerprint);
        assert_eq!(
            record["query.result.key_id"],
            ReceiptKeys::derive(&TOKEN_KEY).key_id()
        );
        // The five-minute lookback before the instant at one second.
        assert_eq!(record["query.window.basis"], "read");
        assert_eq!(record["query.window_start_ns"], "-299000000000");
        assert_eq!(record["query.window_end_ns"], "1000000000");
        assert_eq!(record["query.objects.digest"], digest);
        assert_eq!(record["query.objects.count"], "1");
        assert_eq!(record["query.cost.basis"], "phases");
        assert_eq!(record["query.outcome"], "ok");
        // `m` has no `job` label, so the whole result is no rows.
        assert_eq!(record["query.result.state"], "complete");
        assert_eq!(record["query.result.rows"], "0");
        assert_eq!(record["query.objects.samples.head"], "none");
        assert_eq!(unknown(record), ["budgets.exceeded", "budgets.report"]);
    }
}

/// Folds `signal` at `now_ns`, with a catalog of its own.
async fn fold(store: &Arc<dyn ObjectStoreBackend>, signal: Signal, now_ns: i64) {
    Catalog::new(Arc::clone(store), CatalogConfig::default())
        .expect("catalog")
        .fold(&tenant(), signal, Uuid::from_u128(5), now_ns, &[], None)
        .await
        .expect("fold");
}

/// What `SnapshotParts::head` of a resolve of `signal` reports now.
async fn head_of(store: &Arc<dyn ObjectStoreBackend>, signal: Signal) -> Option<String> {
    let (_, _, parts) = Catalog::new(Arc::clone(store), CatalogConfig::default())
        .expect("catalog")
        .resolve_pruned_with_parts(
            &tenant(),
            signal,
            TimeRange {
                start_ns: 0,
                end_ns: NOW_NS,
            },
            &[],
            NOW_NS,
            None,
            &ravel_types::accounting::QueryAccounting::new(),
        )
        .await
        .expect("resolve");
    parts.head().map(ToString::to_string)
}

/// The record of `sql`, run by a server that has cached no HEAD yet.
async fn record_of(store: &Arc<dyn ObjectStoreBackend>, sql: &str) -> Attrs {
    let before = stored_records(store.as_ref()).await;
    let server = Server::start(store, redacted()).await;
    let (status, value) = server.sql(sql, 0, NOW_S).await;
    assert_eq!(status, 200, "{sql}: {value}");
    server.stop().await;
    new_record(store.as_ref(), &before).await
}

/// The `(table, head)` pairs of `record`.
fn heads(record: &Attrs) -> Vec<(&str, &str)> {
    assert!(
        !unknown(record).iter().any(|name| name.ends_with(".head")),
        "{record:?}"
    );
    attrs_under(record, &["objects."])
        .into_iter()
        .filter_map(|(name, value)| {
            let table = name.strip_prefix("objects.")?.strip_suffix(".head")?;
            Some((table, value))
        })
        .collect()
}

const METRICS_AND_LOGS: &str =
    "SELECT count(*) AS n FROM samples UNION ALL SELECT count(*) AS n FROM logs";

async fn metrics_and_logs() -> Arc<dyn ObjectStoreBackend> {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), 1, &[(100, 1.0)]).await;
    publish_logs(store.as_ref(), 1, &[(100, "one")]).await;
    store
}

/// A statement over two folded tables records the HEAD each table's resolve
/// read. A fold of one of them before the next statement changes that table's
/// value and leaves the other's.
#[tokio::test]
async fn an_audited_statement_records_the_head_its_resolve_read() {
    let store = metrics_and_logs().await;
    fold(&store, Signal::Metrics, NOW_NS).await;
    fold(&store, Signal::Logs, NOW_NS).await;
    let metrics = head_of(&store, Signal::Metrics).await.expect("folded");
    let logs = head_of(&store, Signal::Logs).await.expect("folded");
    assert_ne!(metrics, logs);
    let first = record_of(&store, METRICS_AND_LOGS).await;
    assert_eq!(
        heads(&first),
        [("logs", logs.as_str()), ("samples", metrics.as_str())]
    );

    fold(&store, Signal::Logs, NOW_NS + NS_PER_HOUR).await;
    let refolded = head_of(&store, Signal::Logs).await.expect("folded");
    assert_ne!(refolded, logs, "the fold published another HEAD");
    let second = record_of(&store, METRICS_AND_LOGS).await;
    assert_eq!(
        heads(&second),
        [("logs", refolded.as_str()), ("samples", metrics.as_str())]
    );
}

/// With only one of its two tables folded, a statement records that HEAD on
/// that table alone.
///
/// FLIP: taking the first signal's HEAD for every entry in `tables`
/// (`src/service/receipt.rs`) records one value on both tables.
#[tokio::test]
async fn a_multi_table_statement_does_not_stamp_one_head_on_every_table() {
    for (folded, other) in [
        (("samples", Signal::Metrics), "logs"),
        (("logs", Signal::Logs), "samples"),
    ] {
        let store = metrics_and_logs().await;
        fold(&store, folded.1, NOW_NS).await;
        let head = head_of(&store, folded.1).await.expect("folded");
        let mut want = [(folded.0, head.as_str()), (other, "none")];
        want.sort_unstable();
        let record = record_of(&store, METRICS_AND_LOGS).await;
        assert_eq!(heads(&record), want);
    }
}

/// Alerts and audit are never folded. Their tables record `none` on a tenant
/// whose metrics are folded, the audit table when it holds records.
#[tokio::test]
async fn a_never_folded_signal_records_none() {
    let store = metrics_and_logs().await;
    fold(&store, Signal::Metrics, NOW_NS).await;
    let alerts = record_of(&store, "SELECT count(*) AS n FROM alerts").await;
    assert_eq!(heads(&alerts), [("alerts", "none")]);

    // The record of the statement above is in the audit table by now, stamped
    // with real time.
    let server = Server::start(&store, redacted()).await;
    let read = server.audit_table(&["query.objects.alerts.head"]).await;
    assert_eq!(read, [Some("none".to_string())]);
    server.stop().await;
    let records = stored_records(store.as_ref()).await;
    let audit = records
        .iter()
        .find(|record| record.contains_key("query.objects.audit.count"))
        .expect("the audit statement's own record");
    assert_eq!(audit["query.objects.audit.count"], "1");
    assert_eq!(heads(audit), [("audit", "none")]);
}

/// A tenant with no HEAD in any signal records `none` for each table it reads.
#[tokio::test]
async fn an_unfolded_tenant_records_none() {
    let store = metrics_and_logs().await;
    assert_eq!(head_of(&store, Signal::Metrics).await, None);
    let record = record_of(
        &store,
        &format!("{METRICS_AND_LOGS} UNION ALL SELECT count(*) AS n FROM spans"),
    )
    .await;
    assert_eq!(
        heads(&record),
        [("logs", "none"), ("samples", "none"), ("spans", "none")]
    );
}

struct AtNow;

impl ravel_ingest::Clock for AtNow {
    fn now_ns(&self) -> i64 {
        NOW_NS
    }
}

/// Keeps the attributes of each record it is given.
#[derive(Default)]
struct KeepingSink(std::sync::Mutex<Vec<Attrs>>);

#[async_trait::async_trait]
impl ravel_maintain::QueryAuditSink for KeepingSink {
    async fn submit(
        &self,
        event: ravel_maintain::AuditEvent,
    ) -> Result<(), ravel_maintain::MaintainError> {
        let attrs = event.attrs.into_iter().map(|(name, value)| match value {
            ravel_logseg::AttrValue::Str(value) => (name, value),
            other => panic!("{name} is not a string: {other:?}"),
        });
        self.0.lock().expect("lock").push(attrs.collect());
        Ok(())
    }
}

/// The status of `POST /api/v1/sql` for a sum over `samples` in `store`,
/// audited to `sink`, with a request budget of `max` and a catalog that has
/// memory for no charge at all.
async fn sum_samples_within(
    store: &Arc<dyn ObjectStoreBackend>,
    sink: Arc<dyn ravel_maintain::QueryAuditSink>,
    max: u64,
) -> (u16, serde_json::Value) {
    use tower::ServiceExt;

    let catalog = Catalog::new(Arc::clone(store), CatalogConfig::default())
        .expect("catalog")
        .with_memory_budget(Arc::new(ravel_memory::MemoryBudget::new(0)));
    let config = ravel_sql::SqlConfig {
        engine: ravel_query::EngineConfig {
            max_s3_requests: ravel_query::RequestLimit::Bounded(max),
            ..ravel_query::EngineConfig::default()
        },
        ..ravel_sql::SqlConfig::default()
    };
    let tokens =
        std::collections::HashMap::from([(TOKEN.to_string(), ravel_types::TenantId::new(TENANT))]);
    let app = ravel_server::sql::router(ravel_server::sql::SqlState {
        executor: Arc::new(ravel_sql::SqlExecutor::new(
            Arc::new(catalog),
            ravel_query::SegmentFetcher::new(Arc::clone(store)),
            ravel_query::LogSegmentFetcher::new(Arc::clone(store)),
            ravel_sql::SpanSegmentFetcher::new(Arc::clone(store)),
            config,
            1 << 30,
        )),
        tenant_resolver: Arc::new(ravel_query::http::StaticBearerTokenResolver::new(tokens)),
        store: Arc::clone(store),
        clock: Arc::new(AtNow),
        max_deadline: std::time::Duration::from_secs(60),
        query_accounting: Arc::new(ravel_server::metrics::QueryAccountingMetrics::new(
            std::collections::HashSet::new(),
        )),
        query_admission: ravel_query::QueryAdmissionController::shared(
            ravel_query::QueryConcurrencyLimit::Unlimited,
        ),
        audit_sink: sink,
    });
    let body = serde_json::json!({
        "query": "SELECT sum(value) AS total FROM samples",
        "start": 0,
        "end": NOW_S,
    });
    let request = axum::http::Request::post("/api/v1/sql")
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/json")
        .body(axum::body::Body::from(body.to_string()))
        .expect("request");
    let response = app.oneshot(request).await.expect("infallible");
    let status = response.status().as_u16();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (status, serde_json::from_slice(&body).expect("json"))
}

/// A statement over samples costs four requests to resolve and one to read its
/// object, with the audit on and off, when the catalog refuses every memory
/// charge. A request budget of five answers it and one of four refuses it.
///
/// FLIP: a samples lane that takes the parts and resolves again when their
/// charge is refused spends seven requests on its resolves alone.
#[tokio::test]
async fn a_request_budget_that_fits_one_resolve_answers_audited_or_not() {
    const EXACT: u64 = 5;
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), 1, &[(100, 1.5)]).await;

    let off = || Arc::new(ravel_maintain::NoopQueryAuditSink);
    let (status, value) = sum_samples_within(&store, off(), EXACT).await;
    assert_eq!(status, 200, "{value}");
    assert_eq!(value["data"]["rows"], serde_json::json!([[1.5]]));
    let (status, value) = sum_samples_within(&store, off(), EXACT - 1).await;
    assert_ne!(status, 200, "{value}");

    let sink = Arc::new(KeepingSink::default());
    let (status, value) = sum_samples_within(&store, sink.clone(), EXACT).await;
    assert_eq!(status, 200, "{value}");
    let (status, value) = sum_samples_within(&store, sink.clone(), EXACT - 1).await;
    assert_ne!(status, 200, "{value}");
    let records = sink.0.lock().expect("lock").clone();
    let outcomes: Vec<_> = records
        .iter()
        .map(|record| record["query.outcome"].as_str())
        .collect();
    assert_eq!(outcomes, ["ok", "refused"]);
    assert_eq!(heads(&records[0]), [("samples", "none")]);
}

/// The pre-registered band of issue #5070: `auditMs`, which holds the receipt
/// and the wait for the record to be durable, stays under 5 ms for a
/// 1,000-row result. The statements are paced past the pipeline's default
/// 25 ms batch window: one sent sooner waits out that window, which measures
/// `--audit-max-age` and not the receipt. Run in release, on its own:
/// `cargo test --release -p ravel-server --features sql --test
/// audit_receipt_sql -- --ignored --nocapture`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a wall-clock measurement"]
async fn audit_ms_of_a_thousand_row_result_is_under_five() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let samples: Vec<(i64, f64)> = (0..1_000).map(|n| (100 + n, n as f64 / 3.0)).collect();
    publish_segment(store.as_ref(), 1, &samples).await;
    let server = Server::start(&store, redacted()).await;
    let mut times = Vec::new();
    for _ in 0..21 {
        tokio::time::sleep(std::time::Duration::from_millis(60)).await;
        let (status, value) = server.sql("SELECT ts, value FROM samples", 0, NOW_S).await;
        assert_eq!(status, 200, "{value}");
        assert_eq!(value["data"]["rows"].as_array().map(Vec::len), Some(1_000));
        times.push(
            value["stats"]["timings"]["auditMs"]
                .as_f64()
                .expect("auditMs is reported"),
        );
    }
    server.stop().await;
    times.sort_by(f64::total_cmp);
    let (median, worst) = (times[times.len() / 2], times[times.len() - 1]);
    println!("auditMs of a 1,000-row result: median {median:.3}, worst {worst:.3}");
    assert!(worst < 5.0, "all samples: {times:?}");
}
