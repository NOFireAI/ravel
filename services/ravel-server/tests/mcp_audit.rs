//! Audit rows for MCP tool calls on the shipping start path (issue #1384,
//! ADR-1374 decisions 3 and 7), with the audit pipeline in `required` mode,
//! so a call's record is durable before the call answers.
//!
//! Each call is keyed by the records it added to the audit shard, compared as
//! a multiset against the shard before the call, and every one of those
//! records names the call (issue #3734, ADR-1374 decision 3 item 6):
//! `query.language = mcp:<tool>`, the engine's own language under
//! `query.engine_language`, and `query.id` equal to the envelope's
//! `ids.query_id`. A query over HTTP keeps its engine language and carries
//! neither attribute.
//!
//! Already pinned elsewhere and not repeated here: `ravel_get_trace`'s record
//! carrying the caller's configured subject
//! (`trace_by_id.rs::get_trace_over_mcp_audits_the_callers_configured_subject`),
//! and a dropped call's usage record with its exact spend
//! (`mcp_e2e.rs::dropped_stream_releases_admission_permit`).

#![cfg(feature = "mcp")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/mcp.rs"]
mod support;

use std::sync::Arc;
use std::time::Duration;

use ravel_logseg::LogRecord;
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, StoreMetrics, list_all};
use ravel_server::metrics::{QueryCostCounters, QueryOutcomeStatus};
use rmcp::model::CallToolRequestParams;
use serde_json::json;
use support::*;

/// The records in `after` that `before` does not hold, as a multiset: the
/// audit shard lists in key order, so a new record is not necessarily last.
fn new_records(before: &[LogRecord], after: Vec<LogRecord>) -> Vec<LogRecord> {
    let mut seen: Vec<String> = before.iter().map(|row| format!("{row:?}")).collect();
    after
        .into_iter()
        .filter(|row| {
            let key = format!("{row:?}");
            match seen.iter().position(|old| *old == key) {
                Some(at) => {
                    seen.swap_remove(at);
                    false
                }
                None => true,
            }
        })
        .collect()
}

/// A redacting policy that holds a token key, which a digest needs.
fn keyed_audit_text() -> ravel_maintain::AuditTextPolicy {
    ravel_server::config::resolve_audit_policy(
        ravel_server::Mode::All,
        ravel_server::config::AuditModeArg::Required,
        ravel_server::config::AuditTextArg::Redacted,
        Some(&"01".repeat(32)),
        None,
    )
    .expect("a redacting policy with receipt keys")
}

/// The engine language (`query.engine_language`) and `query.text` each tool's
/// fixture call is audited under, or `None` for a tool that writes no audit
/// record.
fn expected_record(tool: &str) -> Option<(&'static str, String)> {
    let text = match tool {
        // Answers from compile-time facts and the resolved caller, reads no
        // object storage, and so submits no audit event (ADR-1374 decision 3
        // item 6 as amended 2026-11-04).
        "ravel_capabilities" => return None,
        "ravel_describe_data" => (
            "describe_data",
            "describe_data signal=metrics after_name=None limit=100".to_string(),
        ),
        // No selector: the matcher set is every series.
        "ravel_find_labels" => ("label_values", "{}".to_string()),
        "ravel_explain_query" | "ravel_query_sql" => {
            ("sql", "SELECT value FROM samples".to_string())
        }
        "ravel_query_promql" => ("promql", "m".to_string()),
        "ravel_analyze_timeseries" => ("analytics", r#"m{k="quad"}"#.to_string()),
        "ravel_search_logs" => (
            "sql",
            "SELECT * FROM (SELECT * FROM logs WHERE has_word(\"body\", 'timeout')) \
             AS ravel_page ORDER BY \"ts\" ASC, \"observed_ts\" ASC"
                .to_string(),
        ),
        "ravel_get_trace" => ("sql", ravel_server::traces::trace_statement(&[0x7a; 16])),
        other => panic!("no expected audit record for {other}"),
    };
    Some(text)
}

/// The envelope's `ids.query_id`, asserted non-empty, with its not-reported
/// warning gone.
fn envelope_query_id(name: &str, envelope: &serde_json::Value) -> String {
    let id = envelope["ids"]["query_id"]
        .as_str()
        .unwrap_or_else(|| panic!("{name}: no ids.query_id in {envelope}"))
        .to_string();
    assert!(!id.is_empty(), "{name}: empty ids.query_id");
    let warnings = envelope["warnings"].as_array().cloned().unwrap_or_default();
    assert!(
        !warnings.contains(&json!("ids.query_id is not reported by this operation")),
        "{name}: {warnings:?}"
    );
    id
}

/// Each of the nine read tools, called once over the fixture, adds exactly
/// one `kind=query` record to the tenant's audit shard (none for
/// `ravel_capabilities`, which reads nothing), with `query.status=ok`, the
/// caller's tenant, `query.language = mcp:<tool>`, the engine's language and
/// statement, and `query.id` equal to the envelope's non-empty
/// `ids.query_id`. Every call's id is distinct.
///
/// FLIP: replacing `self.audit_sink.submit(event).await...?` in
/// `QueryControls::audit` (`crates/ravel-query/src/http/service.rs`) with a
/// dropped `event` leaves every audited call with zero records; submitting
/// it twice leaves two. Dropping `.with_audit_call(..)` in the adapter's
/// `call_tool` leaves the engine's language in `query.language`; minting the
/// envelope's id separately from the audit record's fails the `query.id`
/// equality.
#[tokio::test]
async fn every_tool_call_writes_exactly_one_audit_record() {
    let (store, metrics) = instrumented_memory();
    seed_fixture(store.as_ref()).await;
    let running = start_with(server_config(), Arc::clone(&store), metrics).await;
    let client = connect(&running).await;

    let mut audited = 0;
    let mut ids = Vec::new();
    for (name, arguments) in nine_tool_calls() {
        let before = query_audit_records(store.as_ref()).await;
        let (is_error, envelope) = call(&client, name, arguments).await;
        assert_eq!(is_error, Some(false), "{name}: {envelope}");
        let query_id = envelope_query_id(name, &envelope);
        assert!(!ids.contains(&query_id), "{name} reused {query_id}");
        ids.push(query_id.clone());
        let new = new_records(&before, query_audit_records(store.as_ref()).await);

        let Some((engine_language, text)) = expected_record(name) else {
            assert!(new.is_empty(), "{name} wrote {new:?}");
            continue;
        };
        audited += 1;
        assert_eq!(new.len(), 1, "{name} wrote {new:?}");
        let record = &new[0];
        let language = format!("mcp:{name}");
        assert_eq!(
            audit_attr(record, "query.language"),
            Some(language.as_str()),
            "{name}"
        );
        assert_eq!(
            audit_attr(record, "query.engine_language"),
            Some(engine_language),
            "{name}"
        );
        assert_eq!(
            audit_attr(record, "query.id"),
            Some(query_id.as_str()),
            "{name}"
        );
        assert_eq!(record.body, format!("{language} query ok"), "{name}");
        assert_eq!(
            audit_attr(record, "query.text"),
            Some(text.as_str()),
            "{name}"
        );
        assert_eq!(audit_attr(record, "query.status"), Some("ok"), "{name}");
        assert_eq!(
            audit_attr(record, "query.tenant"),
            Some(expected_tenant().to_hex().as_str()),
            "{name}"
        );
    }
    assert_eq!(audited, 8);

    client.cancel().await.expect("client stops");
    running.shutdown().await.expect("server stops");
}

/// A call cancelled by its own `deadline_ms`, while its first catalog LIST is
/// held in the store, writes one audit record with `query.status=error`, and
/// the spend it reached is recorded in the same call's usage record, with
/// the `Timeout` outcome.
///
/// The deadline is the cancellation mode chosen because the server observes
/// it: the service layer ends the engine call and still runs the audit step.
/// A client drop is not observable there; the service layer documents that a
/// dropped future never reaches the audit step and leaves only its usage
/// record, which `mcp_e2e.rs::dropped_stream_releases_admission_permit`
/// pins. The audit record carries no spend attribute at all
/// (`ravel_maintain::query_audit` has none), so the spend is asserted on the
/// usage record, the one place the server records it.
///
/// FLIP: `UsageGuard::finish_failed` (`crates/ravel-query/src/http/service.rs`)
/// recording `QueryAccountingSnapshot::default()` instead of
/// `self.live.snapshot()` leaves the Timeout row at `s3_requests: 0` and
/// `cache_misses: 0`.
#[tokio::test]
async fn a_call_ended_by_its_deadline_audits_and_records_its_spend() {
    let faults = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    let store: Arc<dyn ObjectStoreBackend> = faults.clone();
    seed_fixture(store.as_ref()).await;
    let mut config = server_config();
    // One catalog LIST at a time, so the held LIST parks the whole resolve
    // and the spend reached before it is one exact figure.
    config.catalog_resolve_concurrency = Some(1);
    let running = start_with(
        config,
        Arc::clone(&store),
        Arc::new(ravel_object_store::StoreMetrics::default()),
    )
    .await;
    let client = connect(&running).await;
    let before = query_audit_records(store.as_ref()).await;

    let gate = faults.hold(Op::List, None, Occurrence::Nth(1));
    let (is_error, late) = tokio::time::timeout(
        Duration::from_secs(30),
        call(
            &client,
            "ravel_query_promql",
            json!({
                "query": "m",
                "evaluation_time": (100 * NS_PER_SEC).to_string(),
                // Long enough that a loaded machine still reaches the held
                // LIST before it fires; the hold, not this figure, decides
                // that the deadline ends the call.
                "deadline_ms": 1000,
            }),
        ),
    )
    .await
    .expect("the deadline ends the call");
    assert_eq!(is_error, Some(true), "{late}");
    assert_eq!(late["failure"]["class"], json!("deadline"), "{late}");
    assert_eq!(late["budget"]["effective"]["deadline_ms"], json!(1000));
    // The call reached the store and was parked there when it ended, so the
    // deadline, not the route, ended it.
    let held = gate.held();
    assert_eq!(held.len(), 1);
    for id in held {
        gate.release(id);
    }

    let new = new_records(&before, query_audit_records(store.as_ref()).await);
    assert_eq!(new.len(), 1, "{new:?}");
    assert_eq!(
        audit_attr(&new[0], "query.language"),
        Some("mcp:ravel_query_promql")
    );
    assert_eq!(audit_attr(&new[0], "query.engine_language"), Some("promql"));
    let query_id = envelope_query_id("ravel_query_promql", &late);
    assert_eq!(audit_attr(&new[0], "query.id"), Some(query_id.as_str()));
    assert_eq!(audit_attr(&new[0], "query.text"), Some("m"));
    assert_eq!(audit_attr(&new[0], "query.status"), Some("error"));

    let outcomes = running.query_accounting.outcome_snapshot();
    let timed_out: Vec<_> = outcomes
        .iter()
        .filter(|row| row.status == QueryOutcomeStatus::Timeout)
        .collect();
    assert_eq!(timed_out.len(), 1, "{outcomes:?}");
    // Three store requests completed before the fourth, the held LIST; no
    // bytes had arrived, and the HEAD lookup was the one cache miss. No plan
    // completed, so there is no estimate.
    assert_eq!(
        timed_out[0].counters,
        QueryCostCounters {
            queries: 1,
            s3_requests: 3,
            s3_bytes: 0,
            cache_hits: 0,
            cache_misses: 1,
            decompressed_bytes: 0,
            estimated_requests: 0,
            estimated_store_bytes: 0,
            estimated_decompressed_bytes: 0,
        }
    );

    client.cancel().await.expect("client stops");
    running.shutdown().await.expect("server stops");
}

/// `ravel_search_logs` with a predicate makes two service calls, a
/// `describe_data` that checks the key is declared and the SQL page itself.
/// Both records carry the one call's language and the one `query.id` the
/// envelope reports.
///
/// FLIP: minting a second id for the backend in the adapter's `call_tool`
/// leaves both records on an id the envelope does not carry.
#[tokio::test]
async fn a_two_statement_call_audits_both_under_one_query_id() {
    let (store, metrics) = instrumented_memory();
    seed_fixture(store.as_ref()).await;
    let config = ravel_catalog::TenantConfig {
        typed_attr_columns: Some(vec![ravel_catalog::DeclaredTypedColumn {
            key: "attr_00".to_string(),
            ty: ravel_catalog::DeclaredColumnType::Str,
        }]),
        ..ravel_catalog::TenantConfig::new(ravel_catalog::TenantLifecycleState::Active)
    };
    // The config write's own timestamp; nothing here reads it back as time.
    ravel_catalog::set_tenant_config(store.as_ref(), &expected_tenant(), &config, 1)
        .await
        .expect("tenant config written");
    let running = start_with(server_config(), Arc::clone(&store), metrics).await;
    let client = connect(&running).await;

    let before = query_audit_records(store.as_ref()).await;
    let (is_error, envelope) = call(
        &client,
        "ravel_search_logs",
        json!({
            "time_range": window(),
            "predicates": [{"key": "attr_00", "op": "exists"}],
        }),
    )
    .await;
    assert_eq!(is_error, Some(false), "{envelope}");
    let query_id = envelope_query_id("ravel_search_logs", &envelope);
    let new = new_records(&before, query_audit_records(store.as_ref()).await);

    let mut engines: Vec<&str> = new
        .iter()
        .map(|record| audit_attr(record, "query.engine_language").expect("engine language"))
        .collect();
    engines.sort_unstable();
    assert_eq!(engines, ["describe_data", "sql"], "{new:?}");
    for record in &new {
        assert_eq!(
            audit_attr(record, "query.language"),
            Some("mcp:ravel_search_logs")
        );
        assert_eq!(audit_attr(record, "query.id"), Some(query_id.as_str()));
    }

    client.cancel().await.expect("client stops");
    running.shutdown().await.expect("server stops");
}

/// Rows a tool drops after the statement ran are recorded: the state is
/// `truncated`, `query.result.rows` is what the response carries, and
/// `query.result.digest.rows` is what the statement returned and the digest
/// covers. A response that drops none records `complete` and one count.
///
/// The byte cap drops rows in the first call. In the second, `max_rows` lets
/// two rows through and the search holds back the second, which starts a
/// group of rows equal under its order that the page does not hold whole.
///
/// FLIP: submitting the record as the statement ends, without
/// `holding_sql_audit`, leaves the first call `complete` with 40 rows and the
/// second with 2.
#[tokio::test]
async fn a_response_that_drops_rows_is_recorded_as_truncated() {
    let (store, metrics) = instrumented_memory();
    let long = "x".repeat(10_000);
    let mut lines: Vec<(i64, &str)> = (1..=40).map(|n| (n * NS_PER_SEC, long.as_str())).collect();
    // Two rows equal under the search's order.
    lines.extend([(50 * NS_PER_SEC, "one"), (51 * NS_PER_SEC, "two")]);
    lines.push((51 * NS_PER_SEC, "three"));
    publish_logs(store.as_ref(), &lines).await;
    let mut config = server_config();
    config.audit_text = keyed_audit_text();
    let running = start_with(config, Arc::clone(&store), metrics).await;
    let client = connect(&running).await;

    let late = json!({
        "start_ns": (50 * NS_PER_SEC).to_string(),
        "end_ns": (100 * NS_PER_SEC).to_string(),
    });
    let cut_by_bytes = json!({
        "query": "SELECT ts, body FROM logs WHERE body LIKE 'x%' ORDER BY ts",
        "time_range": window(),
        "max_response_bytes": 1,
    });
    let held_back = json!({"time_range": late, "max_rows": 2});
    let whole = json!({"query": "SELECT ts, body FROM logs", "time_range": late});
    let mut seen = Vec::new();
    for (tool, arguments) in [
        ("ravel_query_sql", cut_by_bytes),
        ("ravel_search_logs", held_back),
        ("ravel_query_sql", whole),
    ] {
        let before = query_audit_records(store.as_ref()).await;
        let (is_error, envelope) = call(&client, tool, arguments).await;
        assert_eq!(is_error, Some(false), "{envelope}");
        let new = new_records(&before, query_audit_records(store.as_ref()).await);
        assert_eq!(new.len(), 1, "{new:?}");
        let shown = envelope["data"]["rows"].as_array().expect("rows").len();
        assert_eq!(
            audit_attr(&new[0], "query.result.rows"),
            Some(shown.to_string().as_str()),
            "{tool}: the record counts the rows the caller got"
        );
        let attr = |name: &str| audit_attr(&new[0], name).expect("recorded").to_string();
        seen.push((
            shown,
            attr("query.result.state"),
            attr("query.result.digest.rows"),
        ));
    }
    let want = |shown: usize, state: &str, digested: &str| {
        (shown, state.to_string(), digested.to_string())
    };
    assert_eq!(
        seen,
        [
            want(25, "truncated", "40"),
            want(1, "truncated", "2"),
            want(3, "complete", "3"),
        ]
    );

    client.cancel().await.expect("client stops");
    running.shutdown().await.expect("server stops");
}

/// A later page the tool refuses after its statement ran is recorded as a
/// result cut to no rows: `query.result.rows` is `0` and the state is
/// `truncated`, while `query.result.digest.rows` keeps the two rows the
/// statement returned. The page is refused because the walk's order is a
/// count, and a segment published between the pages moved the set page one
/// read.
///
/// FLIP: skipping the cut in `ServiceBackend::submit_held_audit`
/// (`src/mcp/service_impl.rs`) when the envelope carries a failure records
/// `complete` with 2 rows.
#[tokio::test]
async fn a_page_refused_after_its_statement_ran_is_recorded_with_no_rows() {
    let (store, metrics) = instrumented_memory();
    seed_fixture(store.as_ref()).await;
    let mut config = server_config();
    config.audit_text = keyed_audit_text();
    let running = start_with(config, Arc::clone(&store), metrics).await;
    let client = connect(&running).await;

    let mut arguments = json!({
        "query": "SELECT ts, count(*) AS n FROM samples GROUP BY ts ORDER BY count(*) DESC, ts",
        "time_range": window(),
        "max_rows": 3,
    });
    let (is_error, one) = call(&client, "ravel_query_sql", arguments.clone()).await;
    assert_eq!(is_error, Some(false), "{one}");
    assert_eq!(one["data"]["rows"].as_array().map(Vec::len), Some(3));
    arguments["cursor"] = one["presentation"]["cursor"].clone();
    assert!(arguments["cursor"].is_string(), "{one}");

    publish_series(
        store.as_ref(),
        0,
        2,
        &[(Some("late"), &[(50 * NS_PER_SEC, 1.0)])],
    )
    .await;
    let before = query_audit_records(store.as_ref()).await;
    let (is_error, two) = call(&client, "ravel_query_sql", arguments).await;
    assert_eq!(is_error, Some(true), "{two}");
    assert_eq!(two["failure"]["class"], json!("cursor_expired"), "{two}");
    assert_eq!(two["data"]["rows"], json!([]), "{two}");

    let new = new_records(&before, query_audit_records(store.as_ref()).await);
    assert_eq!(new.len(), 1, "{new:?}");
    let attr = |name: &str| audit_attr(&new[0], name);
    assert_eq!(
        (
            attr("query.outcome"),
            attr("query.result.state"),
            attr("query.result.rows"),
            attr("query.result.digest.rows"),
        ),
        (Some("ok"), Some("truncated"), Some("0"), Some("2"))
    );

    client.cancel().await.expect("client stops");
    running.shutdown().await.expect("server stops");
}

/// The three ceilings of [`with_ceilings`], as `query.budgets.enforced`
/// renders them.
const CEILINGS: &str = "bytes=1000000,requests=400,segments=50";

/// [`server_config`] with a ceiling on each of the three query budgets.
fn with_ceilings() -> ravel_server::ServerConfig {
    let mut config = server_config();
    config.limits.query_defaults.max_bytes_scanned = ravel_query::ByteLimit::Bounded(1_000_000);
    config.max_s3_requests = ravel_query::RequestLimit::Bounded(400);
    config.query_budgets.max_segments = 50;
    config
}

/// `query.budgets.requested` is what the caller named, before any clamp, and
/// `query.budgets.enforced` what the statement ran under: a caller that names
/// no budget records no `requested`, one over a ceiling records its own figure
/// beside the ceiling, one under it the same figure in both, and one that
/// names a single budget records that one alone.
///
/// FLIP: a receipt that reads the clamped request the tool sends records all
/// three clamped budgets as `requested`, which is wrong in the first, second
/// and fourth calls. One that drops `requested` unless the caller named all
/// three fails the fourth.
#[tokio::test]
async fn a_sql_tool_call_records_the_budgets_its_caller_named() {
    let (store, metrics) = instrumented_memory();
    seed_fixture(store.as_ref()).await;
    let running = start_with(with_ceilings(), Arc::clone(&store), metrics).await;
    let client = connect(&running).await;

    let cases = [
        (json!({}), None, CEILINGS),
        (
            json!({
                "max_bytes_scanned": 2_000_000,
                "max_store_requests": 800,
                "max_segments": 90,
            }),
            Some("bytes=2000000,requests=800,segments=90"),
            CEILINGS,
        ),
        (
            json!({
                "max_bytes_scanned": 900_000,
                "max_store_requests": 300,
                "max_segments": 40,
            }),
            Some("bytes=900000,requests=300,segments=40"),
            "bytes=900000,requests=300,segments=40",
        ),
        (
            json!({"max_segments": 40}),
            Some("segments=40"),
            "bytes=1000000,requests=400,segments=40",
        ),
    ];
    for (budgets, requested, enforced) in cases {
        let mut arguments = budgets.clone();
        arguments["query"] = json!("SELECT value FROM samples");
        arguments["time_range"] = window();
        let before = query_audit_records(store.as_ref()).await;
        let (is_error, envelope) = call(&client, "ravel_query_sql", arguments).await;
        assert_eq!(is_error, Some(false), "{envelope}");
        let new = new_records(&before, query_audit_records(store.as_ref()).await);
        assert_eq!(new.len(), 1, "{new:?}");
        assert_eq!(
            audit_attr(&new[0], "query.budgets.requested"),
            requested,
            "{budgets}"
        );
        assert_eq!(
            audit_attr(&new[0], "query.budgets.enforced"),
            Some(enforced),
            "{budgets}"
        );
        let unknown = audit_attr(&new[0], "query.receipt.unknown").unwrap_or_default();
        assert!(!unknown.contains("budgets"), "{budgets}: {unknown}");
    }

    client.cancel().await.expect("client stops");
    running.shutdown().await.expect("server stops");
}

/// The other two tools that run SQL record the caller's figure as well, on
/// each statement. `ravel_get_trace`'s logs statement runs under what its span
/// lookup left of the budgets, so its record's `enforced` is lower than the
/// first record's and its `requested` is the same.
///
/// FLIP: the clamped request as `requested` records all three budgets on every
/// record. `enforced` computed from the caller's figures, not from the request
/// that ran, records the ceilings on the logs statement too.
#[tokio::test]
async fn every_sql_statement_of_a_tool_records_the_callers_budgets() {
    let (store, metrics) = instrumented_memory();
    seed_fixture(store.as_ref()).await;
    let running = start_with(with_ceilings(), Arc::clone(&store), metrics).await;
    let client = connect(&running).await;

    let before = query_audit_records(store.as_ref()).await;
    let search = json!({"time_range": window(), "max_segments": 90});
    let (is_error, envelope) = call(&client, "ravel_search_logs", search).await;
    assert_eq!(is_error, Some(false), "{envelope}");
    let new = new_records(&before, query_audit_records(store.as_ref()).await);
    let budgets = |record| {
        (
            audit_attr(record, "query.budgets.requested"),
            audit_attr(record, "query.budgets.enforced"),
        )
    };
    let seen: Vec<_> = new.iter().map(budgets).collect();
    assert_eq!(seen, [(Some("segments=90"), Some(CEILINGS))]);

    let before = query_audit_records(store.as_ref()).await;
    let trace = json!({
        "trace_id": ABSENT_TRACE_HEX,
        "time_range": window(),
        "include_logs": true,
        "max_segments": 90,
    });
    let (is_error, envelope) = call(&client, "ravel_get_trace", trace).await;
    assert_eq!(is_error, Some(false), "{envelope}");
    let spent = envelope["logs"]["span_lookup_budget"]["actual"]["store_requests"]
        .as_u64()
        .expect("the span lookup's requests");
    assert!(spent > 0, "{envelope}");
    let new = new_records(&before, query_audit_records(store.as_ref()).await);
    let mut seen: Vec<_> = new.iter().map(budgets).collect();
    seen.sort_unstable();
    let left = format!("bytes=1000000,requests={},segments=50", 400 - spent);
    let mut want = [
        (Some("segments=90"), Some(CEILINGS)),
        (Some("segments=90"), Some(left.as_str())),
    ];
    want.sort_unstable();
    assert_eq!(seen, want);

    client.cancel().await.expect("client stops");
    running.shutdown().await.expect("server stops");
}

/// In `required` mode a record the MCP adapter held back and then could not
/// make durable refuses the call, for each tool that holds one
/// (`HELD_AUDIT_TOOLS` in `src/mcp/adapter.rs`): the result is an
/// `unavailable` error, no row is anywhere in it, and the audit prefix stays
/// empty. The same calls over the same data with the fault gone return their
/// rows and write one record each.
///
/// FLIP: each of these in `ServiceBackend::submit_held_audit`
/// (`src/mcp/service_impl.rs`) fails here. Answering `Err(_) => envelope`
/// releases the rows. Returning `envelope` before `audit.submit()` does too,
/// with no PUT for the fault to hit. Setting `failure` on the envelope that
/// holds the rows, in place of `d4::refused`, leaves them in the result.
#[tokio::test]
async fn a_held_record_that_cannot_be_written_refuses_the_call() {
    const ROW: &str = "disk timeout on node";
    let calls = [
        (
            "ravel_query_sql",
            json!({"query": "SELECT ts, body FROM logs ORDER BY ts", "time_range": window()}),
            2,
        ),
        (
            "ravel_search_logs",
            json!({"time_range": window(), "has_word": "timeout"}),
            1,
        ),
    ];
    let memory = Arc::new(MemoryStore::new());
    seed_fixture(memory.as_ref()).await;
    let audit_prefix = format!("t/{}/u/", expected_tenant().to_hex());
    let record_objects = format!("{audit_prefix}l0/{:04}/", ravel_maintain::QUERY_AUDIT_SHARD);

    let faults = Arc::new(FaultStore::new(
        Arc::clone(&memory),
        FaultPlan::empty().with_rule(
            Rule::new(
                Op::Put,
                ScriptedFault::Permanent("audit store down".to_string()),
            )
            .with_key_contains(record_objects),
        ),
    ));
    let running = start_with(
        server_config(),
        faults.clone(),
        Arc::new(StoreMetrics::default()),
    )
    .await;
    let client = connect(&running).await;
    for (fired_before, (tool, arguments, _)) in calls.iter().enumerate() {
        let result = client
            .call_tool(
                CallToolRequestParams::new(*tool)
                    .with_arguments(arguments.as_object().expect("an object").clone()),
            )
            .await
            .expect("the tool answers");
        assert_eq!(
            faults.fault_count(Op::Put, FaultKind::Permanent),
            fired_before as u64 + 1,
            "{tool}: the call put its record once"
        );
        assert_eq!(result.is_error, Some(true), "{tool}: {result:?}");
        let whole = serde_json::to_string(&result).expect("a JSON result");
        assert!(!whole.contains(ROW), "{tool}: {whole}");
        let envelope = result.structured_content.expect("an envelope");
        assert_eq!(envelope["status"], json!("error"), "{tool}: {envelope}");
        assert_eq!(envelope["data"]["rows"], json!([]), "{tool}: {envelope}");
        assert_eq!(
            envelope["failure"]["class"],
            json!("unavailable"),
            "{tool}: {envelope}"
        );
        assert_eq!(
            envelope["failure"]["message"],
            json!("query audit is temporarily unavailable; retry"),
            "{tool}: {envelope}"
        );
    }
    client.cancel().await.expect("client stops");
    running.shutdown().await.expect("server stops");
    let left = list_all(memory.as_ref(), &audit_prefix)
        .await
        .expect("list the audit prefix");
    assert!(left.is_empty(), "{left:?}");

    let running = start_with(
        server_config(),
        memory.clone(),
        Arc::new(StoreMetrics::default()),
    )
    .await;
    let client = connect(&running).await;
    for (tool, arguments, rows) in calls {
        let before = query_audit_records(memory.as_ref()).await;
        let (is_error, envelope) = call(&client, tool, arguments).await;
        assert_eq!(is_error, Some(false), "{tool}: {envelope}");
        assert_eq!(
            envelope["data"]["rows"].as_array().map(Vec::len),
            Some(rows),
            "{tool}: {envelope}"
        );
        assert!(envelope.to_string().contains(ROW), "{tool}: {envelope}");
        let new = new_records(&before, query_audit_records(memory.as_ref()).await);
        assert_eq!(new.len(), 1, "{tool}: {new:?}");
        assert_eq!(
            audit_attr(&new[0], "query.language"),
            Some(format!("mcp:{tool}").as_str())
        );
        assert_eq!(audit_attr(&new[0], "query.status"), Some("ok"), "{tool}");
    }
    client.cancel().await.expect("client stops");
    running.shutdown().await.expect("server stops");
}

/// A query over the HTTP API is not an MCP call: its record keeps the
/// engine's language and carries no `query.id` or `query.engine_language`.
#[tokio::test]
async fn an_http_query_keeps_the_engine_language() {
    let (store, metrics) = instrumented_memory();
    seed_fixture(store.as_ref()).await;
    let running = start_with(server_config(), Arc::clone(&store), metrics).await;

    let before = query_audit_records(store.as_ref()).await;
    let response = reqwest::Client::new()
        .get(format!(
            "http://{}/api/v1/query?query=m&time=100",
            running.http_addr
        ))
        .header("authorization", format!("Bearer {TOKEN}"))
        .send()
        .await
        .expect("request sent");
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let new = new_records(&before, query_audit_records(store.as_ref()).await);

    assert_eq!(new.len(), 1, "{new:?}");
    assert_eq!(audit_attr(&new[0], "query.language"), Some("promql"));
    assert_eq!(audit_attr(&new[0], "query.text"), Some("m"));
    assert_eq!(audit_attr(&new[0], "query.engine_language"), None);
    assert_eq!(audit_attr(&new[0], "query.id"), None);
    assert_eq!(new[0].body, "promql query ok");

    running.shutdown().await.expect("server stops");
}
