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

#[path = "support/correlate.rs"]
mod correlate_support;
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
/// fixture call is audited under, one per audit record it writes.
fn expected_records(tool: &str) -> Vec<(&'static str, String)> {
    let text = match tool {
        // Answers from compile-time facts and the resolved caller, reads no
        // object storage, and so submits no audit event (ADR-1374 decision 3
        // item 6 as amended 2026-11-04).
        "ravel_capabilities" => return Vec::new(),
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
        // Asks whether logs index trace_id, then looks the trace up. The
        // trace is absent, so there is no window to read logs in.
        "ravel_correlate_signals" => {
            return vec![
                (
                    "describe_data",
                    "describe_data signal=logs after_name=None limit=1".to_string(),
                ),
                ("sql", ravel_server::traces::trace_statement(&[0x7a; 16])),
            ];
        }
        other => panic!("no expected audit record for {other}"),
    };
    vec![text]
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

/// Each of the ten read tools, called once over the fixture, adds exactly
/// one `kind=query` record to the tenant's audit shard (none for
/// `ravel_capabilities`, which reads nothing, and one per read for
/// `ravel_correlate_signals`), with `query.status=ok`, the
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
async fn every_tool_call_writes_one_audit_record_per_read() {
    let (store, metrics) = instrumented_memory();
    seed_fixture(store.as_ref()).await;
    let running = start_with(server_config(), Arc::clone(&store), metrics).await;
    let client = connect(&running).await;

    let mut audited = 0;
    let mut ids = Vec::new();
    for (name, arguments) in read_tool_calls() {
        let before = query_audit_records(store.as_ref()).await;
        let (is_error, envelope) = call(&client, name, arguments).await;
        assert_eq!(is_error, Some(false), "{name}: {envelope}");
        let query_id = envelope_query_id(name, &envelope);
        assert!(!ids.contains(&query_id), "{name} reused {query_id}");
        ids.push(query_id.clone());
        let mut new = new_records(&before, query_audit_records(store.as_ref()).await);
        // One call's records are listed in no fixed order.
        new.sort_by_key(|record| audit_attr(record, "query.engine_language").map(str::to_string));

        let expected = expected_records(name);
        assert_eq!(new.len(), expected.len(), "{name} wrote {new:?}");
        audited += new.len();
        let language = format!("mcp:{name}");
        for (record, (engine_language, text)) in new.iter().zip(expected) {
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
    }
    assert_eq!(audited, 10);

    client.cancel().await.expect("client stops");
    running.shutdown().await.expect("server stops");
}

/// An alert start of `ravel_correlate_signals` that runs all four phases
/// writes one record per read, five in all: the alerts read, the logs
/// describe, the exemplar read, the trace lookup and the logs read. Each names
/// the tool, the call's one id, the tenant and the caller's subject.
///
/// FLIP: dropping `self.audit_subject.as_ref()` from the audit call of
/// `QueryService::exemplars_run` (`src/service/mod.rs`) leaves the exemplar
/// record with no subject.
#[tokio::test]
async fn an_alert_correlation_audits_each_read_under_the_callers_subject() {
    use correlate_support::{
        CHECKOUT, CORRELATE_RULES, HOUR_NS, LATENCY_RULE, MINUTE_NS, Seeder, TRACE_NEW, phase,
        rules, this_hour_ns,
    };
    use ravel_alerting::AlertState::{Firing, Resolved};

    let (store, metrics) = instrumented_memory();
    let hour = this_hour_ns().await - 2 * HOUR_NS;
    let at = hour + 30 * MINUTE_NS;
    let seed = Seeder::new(store.as_ref(), TENANT, rules(CORRELATE_RULES));
    let id = seed
        .alert(
            LATENCY_RULE,
            &CHECKOUT,
            &[
                (hour + MINUTE_NS, Resolved),
                (hour + 20 * MINUTE_NS, Firing),
                (hour + 50 * MINUTE_NS, Resolved),
            ],
        )
        .await;
    seed.exemplars(&CHECKOUT, &[(at, TRACE_NEW)]).await;
    seed.spans("checkout", "op", &[(TRACE_NEW, 1, at, 1_000, false)])
        .await;
    seed.logs("checkout", &[(at, "charge", Some(TRACE_NEW))])
        .await;
    seed.turn_on_index_trace_id().await;

    let mut principal =
        ravel_tenant_resolve::Principal::tenant_only(ravel_types::TenantId::new(TENANT));
    principal.subject = Some(
        ravel_tenant_resolve::Subject::new(
            ravel_tenant_resolve::SubjectSource::StaticToken,
            "alice",
        )
        .expect("a valid subject"),
    );
    let mut config = server_config();
    config.alerting.rules = rules(CORRELATE_RULES);
    config.tenant_resolver = Arc::new(
        ravel_tenant_resolve::StaticBearerTokenResolver::with_principals(
            std::collections::HashMap::from([(TOKEN.to_string(), principal)]),
        ),
    );
    let running = start_with(config, Arc::clone(&store), metrics).await;
    let client = connect(&running).await;

    let name = "ravel_correlate_signals";
    let (is_error, envelope) = call(&client, name, json!({"alert_id": id})).await;
    assert_eq!(is_error, Some(false), "{envelope}");
    for phase_name in ["resolve", "exemplars", "traces", "logs"] {
        assert_eq!(phase(&envelope, phase_name)["status"], "ok", "{envelope}");
    }
    let query_id = envelope_query_id(name, &envelope);
    let records = query_audit_records(store.as_ref()).await;
    let attr = |record, key| audit_attr(record, key).unwrap_or("-").to_string();
    let mut seen: Vec<(String, String)> = records
        .iter()
        .map(|record| {
            assert_eq!(attr(record, "query.language"), format!("mcp:{name}"));
            assert_eq!(attr(record, "query.id"), query_id);
            assert_eq!(attr(record, "query.status"), "ok");
            assert_eq!(attr(record, "query.tenant"), expected_tenant().to_hex());
            assert_eq!(
                (
                    attr(record, ravel_maintain::ATTR_PRINCIPAL_SUBJECT),
                    attr(record, ravel_maintain::ATTR_PRINCIPAL_SUBJECT_SOURCE),
                ),
                ("alice".to_string(), "static_token".to_string()),
                "{record:?}"
            );
            (
                attr(record, "query.engine_language"),
                attr(record, "query.text"),
            )
        })
        .collect();
    // One call's records are listed in no fixed order.
    seen.sort();
    let trace = correlate_support::hex_id(TRACE_NEW);
    let mut want = [
        (
            "sql",
            format!(
                "SELECT \"ts_ns\", \"rule_id\", \"state\", \"attrs\" FROM alerts WHERE \"alert_id\" = \
                 '{id}' ORDER BY \"ts_ns\" DESC, \"writer_epoch\" DESC, \"writer_seq\" DESC, \
                 \"writer_id\" DESC LIMIT 1000"
            ),
        ),
        (
            "describe_data",
            "describe_data signal=logs after_name=None limit=1".to_string(),
        ),
        (
            "exemplars",
            r#"{__name__="latency_seconds",route="/pay"}"#.to_string(),
        ),
        ("sql", ravel_server::traces::trace_statement(&TRACE_NEW)),
        (
            "sql",
            format!(
                "SELECT * FROM logs WHERE \"trace_id\" IN (X'{trace}') ORDER BY \"ts\", \
                 \"observed_ts\""
            ),
        ),
    ]
    .map(|(language, text)| (language.to_string(), text));
    want.sort();
    assert_eq!(seen, want);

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
/// pins. The audit record's receipt says the call timed out and holds the same
/// spend as one total, since a run that failed hands back no split by phase.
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
    // One catalog request at a time, so the held LIST parks the whole resolve
    // and the spend at the deadline is one exact figure.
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
    assert_eq!(audit_attr(&new[0], "query.outcome"), Some("timeout"));
    assert_eq!(audit_attr(&new[0], "query.cost.basis"), Some("pooled"));
    // get=3: the provisioning check, the generation history and the catalog
    // HEAD, all completed. list=1: the held shard LIST, in flight at the
    // deadline. The pending-erasure LIST waits for the one resolve permit the
    // held LIST has, so it was not issued.
    assert_eq!(
        audit_attr(&new[0], "query.cost.total"),
        Some("get=3,list=1,head=0,wire_bytes=0")
    );

    let outcomes = running.query_accounting.outcome_snapshot();
    let timed_out: Vec<_> = outcomes
        .iter()
        .filter(|row| row.status == QueryOutcomeStatus::Timeout)
        .collect();
    assert_eq!(timed_out.len(), 1, "{outcomes:?}");
    // 4 = the three completed GETs plus the held LIST, in flight at the
    // deadline; no bytes had arrived, and the HEAD lookup was the one cache
    // miss. No plan completed, so there is no estimate.
    assert_eq!(
        timed_out[0].counters,
        QueryCostCounters {
            queries: 1,
            s3_requests: 4,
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

/// A later page under `SegmentSetPin::Required` whose set moved is refused, and
/// its record says so: outcome `refused` for `cursor_pin`, over the two objects
/// its own resolve returned and not the one page one's cursor pins. The caller
/// got no rows, so `query.result.rows` is `0` and the state `truncated`, while
/// `query.result.digest.rows` keeps the two rows the statement returned.
/// `query.status` is `error`, as the caller's answer is, and the cost stays by
/// phase. The walk requires the pin because its order is a count.
///
/// FLIP: only cutting the rows in `ServiceBackend::submit_held_audit`
/// (`src/mcp/service_impl.rs`) when the envelope carries a failure leaves the
/// outcome `ok` with no refusal; `Refused(None)` names the refusal unknown;
/// skipping the cut records `complete` with 2 rows.
#[tokio::test]
async fn a_page_whose_required_set_moved_is_recorded_as_refused() {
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
    let moved = object_set(store.as_ref(), "m").await;
    assert_eq!(moved.0, "2");
    for (name, want) in [
        ("query.status", Some("error")),
        ("query.outcome", Some("refused")),
        ("query.refusal", Some("cursor_pin")),
        ("query.objects.count", Some("2")),
        ("query.objects.digest", Some(moved.1.as_str())),
        ("query.objects.samples.digest", Some(moved.1.as_str())),
        ("query.cost.basis", Some("phases")),
        ("query.result.state", Some("truncated")),
        ("query.result.rows", Some("0")),
        ("query.result.digest.rows", Some("2")),
        ("query.objects.samples.head", Some("none")),
        ("query.receipt.unknown", None),
    ] {
        assert_eq!(audit_attr(&new[0], name), want, "{name}");
    }

    client.cancel().await.expect("client stops");
    running.shutdown().await.expect("server stops");
}

/// A pending erasure request on the tenant's metrics.
async fn request_metrics_erasure(store: &dyn ObjectStoreBackend) {
    use ravel_commit::{erasure, keys, signal};
    use ravel_proto::commit::v1::{ErasurePredicateMatcher, ErasureRequest};

    let id = uuid::Uuid::from_u128(0x5070);
    let request = ErasureRequest {
        format_version: 1,
        tenant_hash: expected_tenant().0.to_vec(),
        signal: signal::to_proto(ravel_types::Signal::Metrics) as i32,
        request_id: id.to_string(),
        created_unix_ns: 1,
        predicate: vec![ErasurePredicateMatcher {
            key: "user".to_string(),
            value: "u1".to_string(),
        }],
        window_start_ns: 0,
        window_end_ns: 0,
        reason: String::new(),
    };
    let key = keys::erasure_request_key(&expected_tenant(), ravel_types::Signal::Metrics, id)
        .expect("erasure request key");
    store
        .put(
            &key,
            erasure::encode_request(&request),
            ravel_object_store::PutOptions::default(),
        )
        .await
        .expect("erasure request written");
}

/// The other two ways a finished statement's answer becomes a failure. A later
/// page whose cursor an erasure expired is refused for `cursor_pin`, whatever
/// the walk's order. A result with a column JSON has no form for is a fault and
/// not a refusal, so it is an `error` with no code. Neither is `ok`: the status
/// of both is `error`.
///
/// FLIP: one outcome for every failure class records the encoding fault as a
/// refusal, or the expired cursor as an error.
#[tokio::test]
async fn an_answer_that_fails_after_its_statement_ran_is_not_recorded_as_ok() {
    let (store, metrics) = instrumented_memory();
    seed_fixture(store.as_ref()).await;
    let running = start_with(server_config(), Arc::clone(&store), metrics).await;
    let client = connect(&running).await;

    let mut paged = json!({
        "query": "SELECT ts, series_id, value FROM samples ORDER BY ts, series_id",
        "time_range": window(),
        "max_rows": 3,
    });
    let (is_error, one) = call(&client, "ravel_query_sql", paged.clone()).await;
    assert_eq!(is_error, Some(false), "{one}");
    paged["cursor"] = one["presentation"]["cursor"].clone();
    assert!(paged["cursor"].is_string(), "{one}");
    request_metrics_erasure(store.as_ref()).await;
    let unencodable = json!({
        "query": "SELECT arrow_cast(1700000000123, 'Date64') AS d FROM samples",
        "time_range": window(),
    });

    for (arguments, class, outcome, refusal) in [
        (paged, "cursor_expired", "refused", Some("cursor_pin")),
        (unencodable, "unsupported", "error", None),
    ] {
        let before = query_audit_records(store.as_ref()).await;
        let (is_error, envelope) = call(&client, "ravel_query_sql", arguments).await;
        assert_eq!(is_error, Some(true), "{envelope}");
        assert_eq!(envelope["failure"]["class"], json!(class), "{envelope}");
        let new = new_records(&before, query_audit_records(store.as_ref()).await);
        assert_eq!(new.len(), 1, "{new:?}");
        for (name, want) in [
            ("query.status", Some("error")),
            ("query.outcome", Some(outcome)),
            ("query.refusal", refusal),
            ("query.cost.basis", Some("phases")),
            ("query.result.rows", Some("0")),
        ] {
            assert_eq!(audit_attr(&new[0], name), want, "{class}: {name}");
        }
    }

    client.cancel().await.expect("client stops");
    running.shutdown().await.expect("server stops");
}

/// `query.receipt.unknown` on the record of a describe call that answered, when
/// the server holds no token key: every field.
const EMPTY_RECEIPT: &str = "budgets.enforced,budgets.exceeded,budgets.report,\
     budgets.requested,cost.basis,coverage,erasure.count,erasure.digest,fingerprint,\
     objects.count,objects.digest,objects.tables,outcome,result.digest,result.digest.rows,\
     result.key_id,result.rows,result.state,result.unstable,strategy,strategy.count_index,\
     window.basis";

/// A later `ravel_describe_data` page whose cursor an erasure expired is
/// refused after the catalog read that found the erasure, and its one record
/// says what the caller got: status `error`, outcome `refused` for
/// `cursor_pin`, and a `truncated` result of 0 rows. The same page before the
/// erasure is answered, and its one record is `ok` with nothing in its receipt,
/// as page one's is.
///
/// FLIP: submitting the record inside the service call, without
/// `holding_describe_audit`, records the refused page as `ok`. Setting only the
/// status in `DescribeAudit::answer_failed` (`src/service/describe.rs`) leaves
/// the outcome, the refusal and the result unknown. Submitting there and again
/// in `ServiceBackend::submit_held_audit` writes two records.
#[tokio::test]
async fn a_describe_page_refused_for_its_cursor_is_recorded_as_refused() {
    const TOOL: &str = "ravel_describe_data";
    let (store, metrics) = instrumented_memory();
    seed_fixture(store.as_ref()).await;
    let families: Vec<_> = (0..150)
        .map(|index| ravel_catalog::MetricMetadataEntry {
            family_name: format!("m_{index:03}"),
            kind: ravel_catalog::MetricKind::Gauge,
            help: String::new(),
            unit: String::new(),
            updated_unix_ns: 1,
        })
        .collect();
    ravel_catalog::write_metrics_meta(store.as_ref(), &expected_tenant(), &families, None)
        .await
        .expect("metadata record written");
    let running = start_with(server_config(), Arc::clone(&store), metrics).await;
    let client = connect(&running).await;

    let first = json!({"signal": "metrics"});
    let before = query_audit_records(store.as_ref()).await;
    let (is_error, one) = call(&client, TOOL, first.clone()).await;
    assert_eq!(is_error, Some(false), "{one}");
    let mut pages = vec![(
        "None",
        new_records(&before, query_audit_records(store.as_ref()).await),
    )];
    let mut later = first;
    later["cursor"] = one["presentation"]["cursor"].clone();
    assert!(later["cursor"].is_string(), "{one}");

    let before = query_audit_records(store.as_ref()).await;
    let (is_error, two) = call(&client, TOOL, later.clone()).await;
    assert_eq!(is_error, Some(false), "{two}");
    assert_eq!(two["data"]["rows"].as_array().map(Vec::len), Some(50));
    pages.push((
        "Some(\"m_099\")",
        new_records(&before, query_audit_records(store.as_ref()).await),
    ));
    for (after, new) in &pages {
        assert_eq!(new.len(), 1, "{after}: {new:?}");
        assert_eq!(new[0].body, format!("mcp:{TOOL} query ok"));
        let text = format!("describe_data signal=metrics after_name={after} limit=100");
        for (name, want) in [
            ("query.text", Some(text.as_str())),
            ("query.status", Some("ok")),
            ("query.outcome", None),
            ("query.refusal", None),
            ("query.result.state", None),
            ("query.result.rows", None),
            ("query.receipt.unknown", Some(EMPTY_RECEIPT)),
        ] {
            assert_eq!(audit_attr(&new[0], name), want, "{after}: {name}");
        }
    }

    request_metrics_erasure(store.as_ref()).await;
    let before = query_audit_records(store.as_ref()).await;
    let (is_error, refused) = call(&client, TOOL, later).await;
    assert_eq!(is_error, Some(true), "{refused}");
    assert_eq!(refused["failure"]["class"], json!("cursor_expired"));
    assert_eq!(refused["data"]["rows"], json!([]), "{refused}");
    let new = new_records(&before, query_audit_records(store.as_ref()).await);
    assert_eq!(new.len(), 1, "{new:?}");
    assert_eq!(new[0].body, format!("mcp:{TOOL} query error"));
    let query_id = envelope_query_id(TOOL, &refused);
    let unknown = EMPTY_RECEIPT
        .split(',')
        .filter(|field| !["outcome", "result.rows", "result.state"].contains(field))
        .collect::<Vec<_>>()
        .join(",");
    for (name, want) in [
        ("query.id", Some(query_id.as_str())),
        ("query.engine_language", Some("describe_data")),
        (
            "query.text",
            Some("describe_data signal=metrics after_name=Some(\"m_099\") limit=100"),
        ),
        ("query.status", Some("error")),
        ("query.outcome", Some("refused")),
        ("query.refusal", Some("cursor_pin")),
        ("query.result.state", Some("truncated")),
        ("query.result.rows", Some("0")),
        ("query.receipt.unknown", Some(unknown.as_str())),
    ] {
        assert_eq!(audit_attr(&new[0], name), want, "{name}");
    }

    client.cancel().await.expect("client stops");
    running.shutdown().await.expect("server stops");
}

/// `ravel_search_logs` submits the record of its `describe_data` call before
/// its statement reads any log data: with the statement's first read of a log
/// object held in the store, that record is there and the statement's is not.
///
/// FLIP: a `ServiceBackend` that holds the describe record for this tool too
/// has written nothing while the read is held.
#[tokio::test]
async fn a_search_writes_its_describe_record_before_its_statement_runs() {
    let faults = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    let store: Arc<dyn ObjectStoreBackend> = faults.clone();
    seed_fixture(store.as_ref()).await;
    let config = ravel_catalog::TenantConfig {
        typed_attr_columns: Some(vec![ravel_catalog::DeclaredTypedColumn {
            key: "attr_00".to_string(),
            ty: ravel_catalog::DeclaredColumnType::Str,
        }]),
        ..ravel_catalog::TenantConfig::new(ravel_catalog::TenantLifecycleState::Active)
    };
    ravel_catalog::set_tenant_config(store.as_ref(), &expected_tenant(), &config, 1)
        .await
        .expect("tenant config written");
    let running = start_with(
        server_config(),
        Arc::clone(&store),
        Arc::new(StoreMetrics::default()),
    )
    .await;
    let client = connect(&running).await;

    let engines = |records: Vec<LogRecord>| {
        let mut engines: Vec<String> = records
            .iter()
            .map(|record| audit_attr(record, "query.engine_language").expect("engine language"))
            .map(str::to_string)
            .collect();
        engines.sort_unstable();
        engines
    };
    let search = json!({
        "time_range": window(),
        "predicates": [{"key": "attr_00", "op": "exists"}],
    });
    let gate = faults.hold(Op::Get, Some("/l/l0/".to_string()), Occurrence::Nth(1));
    let ((is_error, envelope), during) =
        tokio::join!(call(&client, "ravel_search_logs", search), async {
            tokio::time::timeout(Duration::from_secs(30), gate.wait_until_held(1))
                .await
                .expect("the statement reads a log object");
            let during = engines(query_audit_records(store.as_ref()).await);
            for id in gate.held() {
                gate.release(id);
            }
            during
        });
    assert_eq!(is_error, Some(false), "{envelope}");
    assert_eq!(during, ["describe_data"]);
    let after = engines(query_audit_records(store.as_ref()).await);
    assert_eq!(after, ["describe_data", "sql"]);

    client.cancel().await.expect("client stops");
    running.shutdown().await.expect("server stops");
}

/// A held describe record keeps its call's admission permit until it is
/// written: with the write held in the store and a ceiling of one query, a
/// second call is refused for the ceiling, and admitted once the first ended.
///
/// FLIP: a `DescribeAudit` (`src/service/describe.rs`) that does not carry the
/// permit admits the second call, which then waits behind the first record.
#[tokio::test]
async fn a_held_describe_record_keeps_its_admission_permit() {
    const TOOL: &str = "ravel_describe_data";
    let faults = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    let store: Arc<dyn ObjectStoreBackend> = faults.clone();
    seed_fixture(store.as_ref()).await;
    let mut config = server_config();
    config.query_concurrency_limit = ravel_query::QueryConcurrencyLimit::Bounded(1);
    let running = start_with(
        config,
        Arc::clone(&store),
        Arc::new(StoreMetrics::default()),
    )
    .await;
    let client = connect(&running).await;

    let describe = || call(&client, TOOL, json!({"signal": "metrics"}));
    let records = format!(
        "t/{}/u/l0/{:04}/",
        expected_tenant().to_hex(),
        ravel_maintain::QUERY_AUDIT_SHARD
    );
    let gate = faults.hold(Op::Put, Some(records), Occurrence::Nth(1));
    let ((is_error, first), second) = tokio::join!(describe(), async {
        // Under the 30 s query deadline, so a second call that is admitted and
        // waits fails here and not as the first call's deadline.
        let limit = Duration::from_secs(10);
        tokio::time::timeout(limit, gate.wait_until_held(1))
            .await
            .expect("the first call writes its record");
        let second = tokio::time::timeout(limit, describe()).await;
        for id in gate.held() {
            gate.release(id);
        }
        second
    });
    assert_eq!(is_error, Some(false), "{first}");
    let (is_error, second) = second.expect("the ceiling refuses the second call at once");
    assert_eq!(is_error, Some(true), "{second}");
    assert_eq!(
        second["failure"]["message"],
        json!("fleet query concurrency ceiling reached; retry"),
        "{second}"
    );
    let (is_error, third) = describe().await;
    assert_eq!(is_error, Some(false), "{third}");

    client.cancel().await.expect("client stops");
    running.shutdown().await.expect("server stops");
}

/// The tenant's data-object keys under `signal`'s prefix, in key order.
async fn data_objects(store: &dyn ObjectStoreBackend, signal: &str) -> Vec<String> {
    let prefix = format!("t/{}/{signal}/l0/", expected_tenant().to_hex());
    let listed = list_all(store, &prefix).await.expect("list data objects");
    listed.into_iter().map(|meta| meta.key).collect()
}

/// `query.objects.count` and `query.objects.digest` of every data object under
/// `signal`'s prefix.
async fn object_set(store: &dyn ObjectStoreBackend, signal: &str) -> (String, String) {
    let keys = data_objects(store, signal).await;
    let digest = ravel_maintain::receipt::object_set_digest(keys.iter().map(String::as_str));
    (keys.len().to_string(), hex::encode(digest))
}

/// A later page under `SegmentSetPin::Advisory`, which both tools page under
/// here, records the set its own resolve returned: page one's when nothing
/// moved, and the moved set when an object was published between the pages. A
/// moved set is served with a warning, so the outcome is `ok` with no refusal.
///
/// FLIP: a receipt that copies the cursor's pinned digest records page one's
/// set on the moved pages.
#[tokio::test]
async fn a_later_page_records_the_set_its_own_resolve_returned() {
    let sql = "SELECT ts, series_id, value FROM samples ORDER BY ts, series_id";
    for (tool, table, signal, moves) in [
        ("ravel_query_sql", "samples", "m", true),
        ("ravel_search_logs", "logs", "l", false),
        ("ravel_search_logs", "logs", "l", true),
    ] {
        let (store, metrics) = instrumented_memory();
        seed_fixture(store.as_ref()).await;
        let running = start_with(server_config(), Arc::clone(&store), metrics).await;
        let client = connect(&running).await;

        let mut arguments = json!({"time_range": window(), "max_rows": 1});
        if tool == "ravel_query_sql" {
            arguments["query"] = json!(sql);
        }
        let first = object_set(store.as_ref(), signal).await;
        let (is_error, one) = call(&client, tool, arguments.clone()).await;
        assert_eq!(is_error, Some(false), "{one}");
        arguments["cursor"] = one["presentation"]["cursor"].clone();
        assert!(arguments["cursor"].is_string(), "{one}");
        if moves {
            let late: SeriesEntry<'_> = (Some("late"), &[(50 * NS_PER_SEC, 1.0)]);
            publish_series(store.as_ref(), 0, 2, &[late]).await;
            publish_logs_as(store.as_ref(), 2, &[(50 * NS_PER_SEC, "late")]).await;
        }
        let now = object_set(store.as_ref(), signal).await;
        assert_eq!(now != first, moves);

        let before = query_audit_records(store.as_ref()).await;
        let (is_error, two) = call(&client, tool, arguments).await;
        assert_eq!(is_error, Some(false), "{two}");
        let warned = two["warnings"].as_array().is_some_and(|warnings| {
            warnings.iter().any(|warning| {
                warning
                    .as_str()
                    .is_some_and(|text| text.starts_with("segment set changed since page one"))
            })
        });
        assert_eq!(warned, moves, "{two}");

        let new = new_records(&before, query_audit_records(store.as_ref()).await);
        assert_eq!(new.len(), 1, "{new:?}");
        for (name, want) in [
            ("query.outcome".to_string(), Some("ok")),
            ("query.refusal".to_string(), None),
            ("query.objects.count".to_string(), Some(now.0.as_str())),
            ("query.objects.digest".to_string(), Some(now.1.as_str())),
            (
                format!("query.objects.{table}.digest"),
                Some(now.1.as_str()),
            ),
        ] {
            assert_eq!(
                audit_attr(&new[0], &name),
                want,
                "{tool}, moved {moves}: {name}"
            );
        }

        client.cancel().await.expect("client stops");
        running.shutdown().await.expect("server stops");
    }
}

/// The set on a later page's record is the one its statement resolved, and is
/// not resolved again when the envelope is built: a segment published while
/// page two is reading is not in it, though a resolve made when the page is
/// done finds that segment. Nothing moved before page two resolved, so the set
/// is also page one's, and the one page one's cursor is pinned to.
///
/// The cursor is signed and not encrypted, so the test reads the pin out of
/// it: the presence byte of its `segment_set_digest` and the 32 bytes after.
///
/// FLIP: a receipt whose object set comes from a resolve made as the envelope
/// is built records two objects on page two.
#[tokio::test]
async fn an_mcp_sql_page_does_not_resolve_its_object_set_again_for_the_envelope() {
    use base64::Engine as _;

    let faults = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    let store: Arc<dyn ObjectStoreBackend> = faults.clone();
    seed_fixture(store.as_ref()).await;
    let objects = data_objects(store.as_ref(), "m").await;
    assert_eq!(objects.len(), 1);
    let digest = ravel_maintain::receipt::object_set_digest(objects.iter().map(String::as_str));
    let mut config = server_config();
    config.audit_text = keyed_audit_text();
    // Page two has to read the segment again for its read to be held.
    config.disable_cache = true;
    let running = start_with(
        config,
        Arc::clone(&store),
        Arc::new(StoreMetrics::default()),
    )
    .await;
    let client = connect(&running).await;

    let mut arguments = json!({
        "query": "SELECT ts, series_id, value FROM samples ORDER BY ts, series_id",
        "time_range": window(),
        "max_rows": 3,
    });
    let before = query_audit_records(store.as_ref()).await;
    let (is_error, one) = call(&client, "ravel_query_sql", arguments.clone()).await;
    assert_eq!(is_error, Some(false), "{one}");
    let page_one = new_records(&before, query_audit_records(store.as_ref()).await);
    let cursor = one["presentation"]["cursor"].as_str().expect("a cursor");
    let pinned: Vec<u8> = std::iter::once(1).chain(digest).collect();
    let token = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(cursor)
        .expect("a base64url token");
    assert!(
        token.windows(pinned.len()).any(|bytes| bytes == pinned),
        "the cursor is pinned to the published segment"
    );
    arguments["cursor"] = json!(cursor);

    let before = query_audit_records(store.as_ref()).await;
    let gate = faults.hold(Op::Get, Some("/m/l0/".to_string()), Occurrence::Nth(1));
    let ((is_error, two), ()) = tokio::join!(call(&client, "ravel_query_sql", arguments), async {
        gate.wait_until_held(1).await;
        let late: SeriesEntry<'_> = (Some("late"), &[(50 * NS_PER_SEC, 1.0)]);
        publish_series(store.as_ref(), 0, 2, &[late]).await;
        for id in gate.held() {
            gate.release(id);
        }
    });
    assert_eq!(is_error, Some(false), "{two}");
    assert_eq!(two["data"]["rows"].as_array().map(Vec::len), Some(3));
    assert_eq!(data_objects(store.as_ref(), "m").await.len(), 2);

    let page_two = new_records(&before, query_audit_records(store.as_ref()).await);
    let digest = hex::encode(digest);
    for page in [page_one, page_two] {
        assert_eq!(page.len(), 1, "{page:?}");
        for (name, want) in [
            ("query.objects.count", "1"),
            ("query.objects.digest", digest.as_str()),
            ("query.objects.samples.digest", digest.as_str()),
            ("query.window.basis", "request"),
            ("query.outcome", "ok"),
            ("query.result.digest.rows", "3"),
        ] {
            assert_eq!(audit_attr(&page[0], name), Some(want), "{name}");
        }
    }

    client.cancel().await.expect("client stops");
    running.shutdown().await.expect("server stops");
}

/// Which receipt each tool's fixture call records. Every tool that runs a
/// query records its outcome, window basis and cost, the two on the PromQL
/// engine included: `ravel_query_promql` over the window its selector `read`,
/// and `ravel_find_labels` over the window its call names.
/// `ravel_describe_data`, which runs no statement, names all three unknown.
#[tokio::test]
async fn each_tool_that_runs_a_statement_records_its_receipt() {
    let (store, metrics) = instrumented_memory();
    seed_fixture(store.as_ref()).await;
    let running = start_with(server_config(), Arc::clone(&store), metrics).await;
    let client = connect(&running).await;

    let mut seen = Vec::new();
    for (name, arguments) in read_tool_calls() {
        let before = query_audit_records(store.as_ref()).await;
        let (is_error, envelope) = call(&client, name, arguments).await;
        assert_eq!(is_error, Some(false), "{name}: {envelope}");
        for record in new_records(&before, query_audit_records(store.as_ref()).await) {
            let attr = |name: &str| audit_attr(&record, name).unwrap_or("-").to_string();
            let unknown = attr("query.receipt.unknown");
            let named = |field: &str| unknown.split(',').any(|name| name == field);
            for field in ["outcome", "window.basis", "cost.basis"] {
                let present = audit_attr(&record, &format!("query.{field}")).is_some();
                assert_ne!(present, named(field), "{name} {field}: {unknown}");
            }
            seen.push([
                name.to_string(),
                attr("query.outcome"),
                attr("query.window.basis"),
                attr("query.cost.basis"),
            ]);
        }
    }
    // One call's records are listed in no fixed order.
    seen.sort();
    let mut want = [
        ["ravel_describe_data", "-", "-", "-"],
        ["ravel_find_labels", "ok", "request", "phases"],
        ["ravel_explain_query", "ok", "request", "pooled"],
        ["ravel_query_sql", "ok", "request", "phases"],
        ["ravel_query_promql", "ok", "read", "phases"],
        ["ravel_analyze_timeseries", "ok", "request", "phases"],
        ["ravel_search_logs", "ok", "request", "phases"],
        ["ravel_get_trace", "ok", "request", "phases"],
        ["ravel_correlate_signals", "-", "-", "-"],
        ["ravel_correlate_signals", "ok", "request", "phases"],
    ];
    want.sort_unstable();
    assert_eq!(seen, want.map(|row| row.map(str::to_string)));

    client.cancel().await.expect("client stops");
    running.shutdown().await.expect("server stops");
}

/// An MCP statement refused over the caller's own request budget records the
/// refusal, that budget's code and one total, and no object set or digest.
#[tokio::test]
async fn a_refused_mcp_statement_records_the_refusal() {
    let (store, metrics) = instrumented_memory();
    seed_fixture(store.as_ref()).await;
    let mut config = server_config();
    config.audit_text = keyed_audit_text();
    let running = start_with(config, Arc::clone(&store), metrics).await;
    let client = connect(&running).await;

    let before = query_audit_records(store.as_ref()).await;
    let arguments = json!({
        "query": "SELECT value FROM samples",
        "time_range": window(),
        "max_store_requests": 1,
    });
    let (is_error, envelope) = call(&client, "ravel_query_sql", arguments).await;
    assert_eq!(is_error, Some(true), "{envelope}");
    assert_eq!(envelope["failure"]["class"], json!("budget_exceeded"));
    let new = new_records(&before, query_audit_records(store.as_ref()).await);
    assert_eq!(new.len(), 1, "{new:?}");
    for (name, want) in [
        ("query.status", Some("error")),
        ("query.outcome", Some("refused")),
        ("query.refusal", Some("budget_requests")),
        ("query.budgets.requested", Some("requests=1")),
        (
            "query.budgets.enforced",
            Some("bytes=unlimited,requests=1,segments=1024"),
        ),
        ("query.cost.basis", Some("pooled")),
        (
            "query.cost.total",
            Some("get=4,list=2,head=0,wire_bytes=283"),
        ),
        ("query.objects.digest", None),
        ("query.result.state", Some("none")),
        ("query.result.digest", None),
    ] {
        assert_eq!(audit_attr(&new[0], name), want, "{name}");
    }

    client.cancel().await.expect("client stops");
    running.shutdown().await.expect("server stops");
}

/// An explained statement records its fingerprint, how the explain ended,
/// where its window came from, what it spent as one total, and that it has no
/// result, with the rest named unknown. An explain that fails records the
/// same fields.
#[tokio::test]
async fn an_explain_record_names_what_it_cannot_supply() {
    let (store, metrics) = instrumented_memory();
    seed_fixture(store.as_ref()).await;
    let mut config = server_config();
    config.audit_text = keyed_audit_text();
    let running = start_with(config, Arc::clone(&store), metrics).await;
    let client = connect(&running).await;

    for (query, failed, outcome, total) in [
        (
            "SELECT value FROM samples WHERE value > 1",
            false,
            "ok",
            "get=4,list=2,head=0,wire_bytes=283",
        ),
        (
            "SELECT no_such_column FROM samples",
            true,
            // The explain before it left the commit record in the cache.
            "error",
            "get=2,list=2,head=0,wire_bytes=0",
        ),
    ] {
        let before = query_audit_records(store.as_ref()).await;
        let arguments = json!({"query": query, "time_range": window(), "max_segments": 2_000});
        let (is_error, envelope) = call(&client, "ravel_explain_query", arguments).await;
        assert_eq!(is_error, Some(failed), "{envelope}");
        let new = new_records(&before, query_audit_records(store.as_ref()).await);
        assert_eq!(new.len(), 1, "{new:?}");
        let mut attrs: Vec<(&str, &str)> = new[0]
            .attrs
            .iter()
            .filter_map(|(name, _)| Some((name.as_str(), audit_attr(&new[0], name)?)))
            .filter(|(name, _)| {
                [
                    "budgets.", "cost.", "outcome", "refusal", "result.", "window",
                ]
                .iter()
                .any(|field| {
                    name.strip_prefix("query.")
                        .is_some_and(|name| name.starts_with(field))
                })
            })
            .collect();
        attrs.sort_unstable();
        let end = (3_600 * NS_PER_SEC).to_string();
        let keys = ravel_maintain::ReceiptKeys::derive(&[1; 32]);
        assert_eq!(
            attrs,
            [
                (
                    "query.budgets.enforced",
                    "bytes=unlimited,requests=1527800,segments=1024"
                ),
                ("query.budgets.requested", "segments=2000"),
                ("query.cost.basis", "pooled"),
                ("query.cost.total", total),
                ("query.outcome", outcome),
                ("query.result.key_id", keys.key_id()),
                ("query.result.state", "none"),
                ("query.window.basis", "request"),
                ("query.window_end_ns", end.as_str()),
                ("query.window_start_ns", "0"),
            ],
            "{query}"
        );
        assert!(audit_attr(&new[0], "query.fingerprint").is_some());
        assert_eq!(
            audit_attr(&new[0], "query.receipt.unknown"),
            Some(
                "budgets.exceeded,budgets.report,coverage,erasure.count,erasure.digest,\
                 objects.count,objects.digest,objects.tables,strategy,strategy.count_index"
            ),
            "{query}"
        );
    }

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

/// The tools on the PromQL engine record the caller's own budgets too, on a
/// call that names none, one over the ceilings, and one that names a single
/// budget.
///
/// FLIP: dropping `named` in `Run::new` (`crates/ravel-query/src/http/receipt.rs`)
/// names `budgets.requested` unknown on every call; filling it in from the
/// clamped request records the ceilings.
#[tokio::test]
async fn a_promql_or_labels_tool_call_records_the_budgets_its_caller_named() {
    let (store, metrics) = instrumented_memory();
    seed_fixture(store.as_ref()).await;
    let running = start_with(with_ceilings(), Arc::clone(&store), metrics).await;
    let client = connect(&running).await;

    let over = json!({
        "max_bytes_scanned": 2_000_000,
        "max_store_requests": 800,
        "max_segments": 90,
    });
    for (tool, call_arguments) in read_tool_calls() {
        if !["ravel_query_promql", "ravel_find_labels"].contains(&tool) {
            continue;
        }
        for (budgets, requested, enforced) in [
            (json!({}), None, CEILINGS),
            (
                over.clone(),
                Some("bytes=2000000,requests=800,segments=90"),
                CEILINGS,
            ),
            (
                json!({"max_segments": 40}),
                Some("segments=40"),
                "bytes=1000000,requests=400,segments=40",
            ),
        ] {
            let mut arguments = call_arguments.clone();
            for (name, value) in budgets.as_object().expect("an object") {
                arguments[name] = value.clone();
            }
            let before = query_audit_records(store.as_ref()).await;
            let (is_error, envelope) = call(&client, tool, arguments).await;
            assert_eq!(is_error, Some(false), "{envelope}");
            let new = new_records(&before, query_audit_records(store.as_ref()).await);
            assert_eq!(new.len(), 1, "{new:?}");
            assert_eq!(
                audit_attr(&new[0], "query.budgets.requested"),
                requested,
                "{tool} {budgets}"
            );
            assert_eq!(
                audit_attr(&new[0], "query.budgets.enforced"),
                Some(enforced),
                "{tool} {budgets}"
            );
            let unknown = audit_attr(&new[0], "query.receipt.unknown").unwrap_or_default();
            assert!(!unknown.contains("budgets.requested"), "{tool}: {unknown}");
        }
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
/// (`HELD_AUDIT_TOOLS` and `HELD_DESCRIBE_TOOL` in `src/mcp/adapter.rs`): the
/// result is an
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
    // Each call's text that only its rows hold.
    const LINE: &str = "disk timeout on node";
    let calls = [
        (
            "ravel_query_sql",
            json!({"query": "SELECT ts, body FROM logs ORDER BY ts", "time_range": window()}),
            2,
            LINE,
        ),
        (
            "ravel_search_logs",
            json!({"time_range": window(), "has_word": "timeout"}),
            1,
            LINE,
        ),
        (
            "ravel_describe_data",
            json!({"signal": "metrics"}),
            // The table and each of its columns.
            1 + ravel_sql::public_schema().fields().len(),
            "families_total",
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
    for (fired_before, (tool, arguments, _, row)) in calls.iter().enumerate() {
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
        assert!(!whole.contains(row), "{tool}: {whole}");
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
    for (tool, arguments, rows, row) in calls {
        let before = query_audit_records(memory.as_ref()).await;
        let (is_error, envelope) = call(&client, tool, arguments).await;
        assert_eq!(is_error, Some(false), "{tool}: {envelope}");
        assert_eq!(
            envelope["data"]["rows"].as_array().map(Vec::len),
            Some(rows),
            "{tool}: {envelope}"
        );
        assert!(envelope.to_string().contains(row), "{tool}: {envelope}");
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
