//! The query-audit record of an alert rule's evaluation (ADR-5060 decision 8):
//! the real evaluator ticked by hand over a real catalog, engine, executor and
//! audit pipeline, or run by a real [`ravel_server::start`] server, with the
//! record read back from the stored object.

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/receipt.rs"]
mod support;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::Duration;

use ravel_alerting::{AlertState, Rule, RuleCondition, RuleQuery, ThresholdOp};
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_commit::keys;
use ravel_ingest::Clock;
use ravel_maintain::receipt::{ReceiptKeys, object_set_digest};
use ravel_maintain::{AuditEvent, AuditMode, AuditPipeline, AuditPipelineConfig, QueryAuditSink};
use ravel_object_store::fault::{FaultKind, FaultPlan, FaultStore, Op, ScriptedFault, Sequence};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, list_all};
use ravel_query::{EngineConfig, QueryEngine};
use ravel_server::alerting::{
    ALERT_SHARD, AlertEvalConfig, AlertEvalReport, AlertEvaluator, AlertQueryEngines,
    PublishedAlerts, PublishedRead, RuleHealth, TenantAlertSnapshot, spawn,
};
use ravel_types::{Signal, TimeRange};
use support::*;
use uuid::Uuid;

const NS_PER_MIN: i64 = 60 * 1_000_000_000;
/// When the evaluators tick: in the first ingest hour, which holds every
/// commit the support module publishes.
const TICK_NS: i64 = 30 * NS_PER_MIN;
/// Longer than a PromQL selector's 5 minutes, so the two windows differ.
const SQL_LOOKBACK: Duration = Duration::from_secs(10 * 60);
const PROMQL: &str = "m";
#[cfg(feature = "sql")]
const SQL: &str = "SELECT ts, value FROM samples WHERE value > 0.5";

struct TestClock(AtomicI64);

impl TestClock {
    fn at(now_ns: i64) -> Arc<Self> {
        Arc::new(TestClock(AtomicI64::new(now_ns)))
    }

    fn advance(&self, by_ns: i64) {
        self.0.fetch_add(by_ns, Ordering::SeqCst);
    }
}

impl Clock for TestClock {
    fn now_ns(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

fn promql_rule(rule_id: &str, query: &str) -> Rule {
    Rule {
        rule_id: rule_id.to_string(),
        query: RuleQuery::Promql(query.to_string()),
        condition: RuleCondition::Threshold {
            op: ThresholdOp::Gt,
            threshold: 0.5,
        },
        labels: Vec::new(),
        annotations: Vec::new(),
        for_duration: None,
        max_alert_generation: None,
        repeat_interval: None,
    }
}

#[cfg(feature = "sql")]
fn sql_rule(rule_id: &str, query: &str) -> Rule {
    Rule {
        query: RuleQuery::Sql(query.to_string()),
        condition: RuleCondition::NonEmptyResult,
        ..promql_rule(rule_id, PROMQL)
    }
}

fn catalog(store: &Arc<dyn ObjectStoreBackend>) -> Arc<Catalog> {
    Arc::new(Catalog::new(Arc::clone(store), CatalogConfig::default()).expect("catalog"))
}

#[cfg(feature = "sql")]
fn executor(store: &Arc<dyn ObjectStoreBackend>) -> Arc<ravel_sql::SqlExecutor> {
    Arc::new(ravel_sql::SqlExecutor::new(
        catalog(store),
        ravel_query::SegmentFetcher::new(Arc::clone(store)),
        ravel_query::LogSegmentFetcher::new(Arc::clone(store)),
        ravel_sql::SpanSegmentFetcher::new(Arc::clone(store)),
        ravel_sql::SqlConfig::default(),
        1 << 30,
    ))
}

/// A pipeline over `store` in `mode`, which flushes a lone record at once.
fn pipeline(store: &Arc<dyn ObjectStoreBackend>, mode: AuditMode) -> Arc<AuditPipeline> {
    Arc::new(AuditPipeline::spawn(
        Arc::clone(store),
        AuditPipelineConfig {
            audit_mode: mode,
            ..Default::default()
        },
    ))
}

/// The engines a server gives its evaluators, over `store`.
fn engines(store: &Arc<dyn ObjectStoreBackend>) -> AlertQueryEngines {
    AlertQueryEngines {
        promql: Arc::new(QueryEngine::new(
            catalog(store),
            Arc::clone(store),
            EngineConfig::default(),
        )),
        #[cfg(feature = "sql")]
        sql: Some(executor(store)),
    }
}

/// A sink that stores nothing and counts what reaches it.
struct CountingSink {
    records: bool,
    submitted: AtomicU64,
    /// How often a surface asked for the receipt keys, which building the
    /// receipt of an answered query does once.
    receipts: AtomicU64,
}

impl CountingSink {
    /// A sink whose `records()` is `records`.
    fn new(records: bool) -> Arc<Self> {
        Arc::new(CountingSink {
            records,
            submitted: AtomicU64::new(0),
            receipts: AtomicU64::new(0),
        })
    }

    /// Submissions, and receipts built.
    fn seen(&self) -> (u64, u64) {
        (
            self.submitted.load(Ordering::SeqCst),
            self.receipts.load(Ordering::SeqCst),
        )
    }
}

#[async_trait::async_trait]
impl QueryAuditSink for CountingSink {
    async fn submit(&self, _event: AuditEvent) -> ravel_maintain::Result<()> {
        self.submitted.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn receipt_keys(&self) -> Option<Arc<ReceiptKeys>> {
        self.receipts.fetch_add(1, Ordering::SeqCst);
        None
    }

    fn records(&self) -> bool {
        self.records
    }
}

/// One evaluator of the tenant's `rules`, and what it publishes.
struct Evaluator {
    evaluator: AlertEvaluator,
    published: PublishedAlerts,
}

impl Evaluator {
    /// Submits to `audit` under the default text posture, or to nothing.
    fn new(
        store: &Arc<dyn ObjectStoreBackend>,
        clock: &Arc<TestClock>,
        rules: Vec<Rule>,
        audit: Option<&Arc<AuditPipeline>>,
    ) -> Self {
        let config = AlertEvalConfig {
            enabled: true,
            rules: Arc::new(HashMap::from([(tenant(), rules.clone())])),
            sql_lookback: SQL_LOOKBACK,
            ..AlertEvalConfig::default()
        };
        let published = PublishedAlerts::for_config(&config);
        let mut evaluator = AlertEvaluator::new(
            Arc::clone(store),
            engines(store),
            clock.clone(),
            tenant(),
            rules,
            &config,
        )
        .expect("evaluator")
        .with_published(published.clone());
        if let Some(pipeline) = audit {
            let sink: Arc<dyn QueryAuditSink> = pipeline.clone();
            evaluator = evaluator.with_audit_sink(redacted().wrap(sink));
        }
        Evaluator {
            evaluator,
            published,
        }
    }

    /// Submits to `sink` itself, with no text posture around it.
    fn submitting_to(self, sink: Arc<dyn QueryAuditSink>) -> Self {
        Evaluator {
            evaluator: self.evaluator.with_audit_sink(sink),
            ..self
        }
    }

    async fn tick(&mut self) -> AlertEvalReport {
        self.evaluator.run_tick().await
    }

    fn snapshot(&self) -> Arc<TenantAlertSnapshot> {
        match self.published.read(&tenant()) {
            PublishedRead::Published(snapshot) => snapshot,
            other => panic!("no published snapshot: {other:?}"),
        }
    }

    /// The state of each pending or firing alert, by rule id.
    fn states(&self) -> Vec<(String, AlertState)> {
        self.snapshot()
            .alerts
            .as_ref()
            .expect("history was read")
            .iter()
            .map(|alert| (alert.rule_id.clone(), alert.state))
            .collect()
    }
}

/// How many transitions the tenant's alert history holds.
async fn transitions(store: &dyn ObjectStoreBackend) -> usize {
    let prefix =
        keys::commit_shard_prefix(&tenant(), Signal::Alerts, ALERT_SHARD).expect("alerts prefix");
    list_all(store, &prefix).await.expect("list alerts").len()
}

/// Three segments of `m`: one older than either rule's window, one inside the
/// SQL lookback alone, and one inside both windows. Returned in that order.
async fn three_segments(store: &dyn ObjectStoreBackend) -> [String; 3] {
    [
        publish_segment(store, 1, &[(NS_PER_MIN, 1.0)]).await,
        publish_segment(store, 2, &[(22 * NS_PER_MIN, 1.0)]).await,
        publish_segment(store, 3, &[(29 * NS_PER_MIN, 1.0)]).await,
    ]
}

/// What a resolve of the tenant's metrics over `window`, made by a catalog of
/// the test's own, returns: the sorted object keys and the HEAD it read.
async fn resolve(
    store: &Arc<dyn ObjectStoreBackend>,
    window: TimeRange,
) -> (Vec<String>, Option<String>) {
    let (snapshot, _, _, head, _) = catalog(store)
        .resolve_pruned_with_head_timed(
            &tenant(),
            Signal::Metrics,
            window,
            &[],
            TICK_NS,
            None,
            &ravel_types::accounting::QueryAccounting::new(),
        )
        .await
        .expect("resolve");
    let mut keys: Vec<String> = snapshot
        .segments
        .into_iter()
        .map(|segment| segment.data_object_key)
        .collect();
    keys.sort_unstable();
    (keys, head.map(|head| head.to_string()))
}

/// One tick of one rule of each kind over a folded tenant.
///
/// The record's window is what a resolve of the test's own is made over, so
/// the object set, the window and the HEAD have to agree with each other and
/// with the segments published.
#[tokio::test]
async fn a_rule_evaluation_writes_one_audit_record_with_its_object_set() {
    #[cfg_attr(not(feature = "sql"), allow(unused_mut))]
    let mut cases = vec![(
        promql_rule("high-m", PROMQL),
        "promql",
        Duration::from_secs(5 * 60),
        1,
        vec!["budgets.exceeded", "budgets.report"],
    )];
    #[cfg(feature = "sql")]
    cases.push((sql_rule("rows-of-m", SQL), "sql", SQL_LOOKBACK, 2, vec![]));

    for (rule, engine, lookback, objects, not_known) in cases {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let mut published = three_segments(store.as_ref()).await.to_vec();
        catalog(&store)
            .fold(
                &tenant(),
                Signal::Metrics,
                Uuid::from_u128(5),
                NOW_NS,
                &[],
                None,
            )
            .await
            .expect("fold");
        let audit = pipeline(&store, AuditMode::Required);
        let clock = TestClock::at(TICK_NS);
        let mut evaluator = Evaluator::new(&store, &clock, vec![rule.clone()], Some(&audit));

        let report = evaluator.tick().await;
        assert_eq!((report.rules_evaluated, report.records_written), (1, 1));
        let record = stored_record(store.as_ref()).await;

        assert_eq!(record["kind"], "query");
        assert_eq!(record["query.language"], format!("alert:{engine}"));
        assert_eq!(record["query.engine_language"], engine);
        assert_eq!(record["query.id"], rule.rule_id);
        assert_eq!(record["query.tenant"], tenant().to_hex());
        assert_eq!(record["query.status"], "ok");
        assert_eq!(record["query.outcome"], "ok");
        assert_eq!(record["query.coverage"], "complete");
        assert_eq!(record["query.cost.basis"], "phases");
        assert_eq!(record["query.result.state"], "complete");
        assert_eq!(record["query.window.basis"], "read");
        assert_eq!(unknown(&record), not_known, "{engine}");
        assert_eq!(
            record.contains_key("query.receipt.unknown"),
            !not_known.is_empty(),
            "{engine}"
        );
        assert!(record.contains_key("query.fingerprint"), "{record:?}");
        assert!(record.contains_key("query.budgets.enforced"), "{record:?}");
        assert!(
            attrs_under(&record, &["principal", "budgets.requested"]).is_empty(),
            "no caller asked for this: {record:?}"
        );

        let start_ns = TICK_NS - i64::try_from(lookback.as_nanos()).expect("fits");
        assert_eq!(record["query.window_start_ns"], start_ns.to_string());
        assert_eq!(record["query.window_end_ns"], TICK_NS.to_string());
        let (keys, head) = resolve(
            &store,
            TimeRange {
                start_ns,
                end_ns: TICK_NS,
            },
        )
        .await;
        let mut want = published.split_off(3 - objects);
        want.sort_unstable();
        assert_eq!(keys, want, "{engine}");
        let digest = hex::encode(object_set_digest(keys.iter().map(String::as_str)));
        let count = objects.to_string();
        let head = head.expect("the tenant is folded");
        assert_eq!(
            attrs_under(&record, &["objects."]),
            [
                ("objects.count", count.as_str()),
                ("objects.digest", digest.as_str()),
                ("objects.samples.count", count.as_str()),
                ("objects.samples.digest", digest.as_str()),
                ("objects.samples.head", head.as_str()),
            ],
            "{engine}"
        );
    }
}

/// A SQL rule's window is the evaluator's lookback, which no caller put on a
/// request: its basis says the query read it.
#[cfg(feature = "sql")]
#[tokio::test]
async fn the_sql_lookback_is_not_recorded_as_a_request_window() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    three_segments(store.as_ref()).await;
    let audit = pipeline(&store, AuditMode::Required);
    let clock = TestClock::at(TICK_NS);
    let rules = vec![
        sql_rule("answers", SQL),
        sql_rule("fails", "SELECT nope FROM samples"),
    ];
    Evaluator::new(&store, &clock, rules, Some(&audit))
        .tick()
        .await;

    let records = stored_records(store.as_ref()).await;
    assert_eq!(records.len(), 2, "{records:?}");
    for record in &records {
        assert_eq!(
            attrs_under(record, &["window"]),
            [
                ("window.basis", "read"),
                ("window_end_ns", (30 * NS_PER_MIN).to_string().as_str()),
                ("window_start_ns", (20 * NS_PER_MIN).to_string().as_str()),
            ],
            "{record:?}"
        );
    }
}

/// Under `required`, a tick whose audit PUT fails leaves the alert history and
/// the rule's state as they were, for an alert that would fire and for one
/// that would resolve. The next tick runs the rule again.
#[tokio::test]
async fn a_failed_audit_flush_under_required_writes_no_transition() {
    let down = || ScriptedFault::Permanent("audit store down".to_string());
    // The audit PUTs of four ticks: a refused data object, a data object and
    // its commit record, a refused data object, and two that pass.
    let puts = Sequence::new(Op::Put)
        .with_key_contains("/u/")
        .then_fault(down())
        .then_passthrough()
        .then_passthrough()
        .then_fault(down());
    let faults = Arc::new(FaultStore::new(
        MemoryStore::new(),
        FaultPlan::empty().with_sequence(puts),
    ));
    let store: Arc<dyn ObjectStoreBackend> = faults.clone();
    three_segments(store.as_ref()).await;
    let audit = pipeline(&store, AuditMode::Required);
    let clock = TestClock::at(TICK_NS);
    let mut evaluator = Evaluator::new(
        &store,
        &clock,
        vec![promql_rule("high-m", PROMQL)],
        Some(&audit),
    );
    let firing = vec![("high-m".to_string(), AlertState::Firing)];
    let refused = RuleHealth::Err(
        "alert rule refused: the audit record of its query could not be written".to_string(),
    );

    // (audit PUT failures, rules failed, alert records written this tick,
    // transitions stored, audit records stored, alerts)
    let expected = [
        (1, 1, 0, 0, 0, vec![]),
        (1, 0, 1, 1, 1, firing.clone()),
        (2, 1, 0, 1, 1, firing),
        (2, 0, 1, 2, 2, vec![]),
    ];
    for (tick, (failures, failed, written, stored, audited, alerts)) in
        expected.into_iter().enumerate()
    {
        if tick == 2 {
            // Past the lookback of the newest sample, so the alert resolves.
            clock.advance(10 * NS_PER_MIN);
        }
        let report = evaluator.tick().await;
        assert_eq!(
            faults.fault_count(Op::Put, FaultKind::Permanent),
            failures,
            "tick {tick}"
        );
        assert_eq!(
            (report.rules_failed, report.rules_evaluated),
            (failed, 1 - failed),
            "tick {tick}"
        );
        assert_eq!(report.records_written, written, "tick {tick}");
        assert_eq!(transitions(store.as_ref()).await, stored, "tick {tick}");
        assert_eq!(
            stored_records(store.as_ref()).await.len(),
            audited,
            "tick {tick}"
        );
        assert_eq!(evaluator.states(), alerts, "tick {tick}");
        let health = &evaluator.snapshot().rule_health["high-m"];
        assert_eq!(*health == refused, failed == 1, "tick {tick}: {health:?}");
    }
    assert_eq!(audit.flush_failures(), 0, "required returns its failures");
}

/// The SQL path refuses for the same failure.
#[cfg(feature = "sql")]
#[tokio::test]
async fn a_failed_audit_flush_under_required_refuses_a_sql_rule() {
    let puts = Sequence::new(Op::Put)
        .with_key_contains("/u/")
        .then_fault(ScriptedFault::Permanent("audit store down".to_string()));
    let faults = Arc::new(FaultStore::new(
        MemoryStore::new(),
        FaultPlan::empty().with_sequence(puts),
    ));
    let store: Arc<dyn ObjectStoreBackend> = faults.clone();
    three_segments(store.as_ref()).await;
    let audit = pipeline(&store, AuditMode::Required);
    let clock = TestClock::at(TICK_NS);
    let mut evaluator = Evaluator::new(
        &store,
        &clock,
        vec![sql_rule("rows-of-m", SQL)],
        Some(&audit),
    );

    let first = evaluator.tick().await;
    assert_eq!(faults.fault_count(Op::Put, FaultKind::Permanent), 1);
    assert_eq!((first.rules_failed, first.records_written), (1, 0));
    assert_eq!(transitions(store.as_ref()).await, 0);

    let second = evaluator.tick().await;
    assert_eq!((second.rules_failed, second.records_written), (0, 1));
    assert_eq!(transitions(store.as_ref()).await, 1);
    assert_eq!(stored_records(store.as_ref()).await.len(), 1);
}

/// Under `best-effort` the same failure is counted and the rule still fires.
#[tokio::test]
async fn a_failed_audit_flush_under_best_effort_is_counted_and_the_rule_fires() {
    let puts = Sequence::new(Op::Put)
        .with_key_contains("/u/")
        .then_fault(ScriptedFault::Permanent("audit store down".to_string()));
    let faults = Arc::new(FaultStore::new(
        MemoryStore::new(),
        FaultPlan::empty().with_sequence(puts),
    ));
    let store: Arc<dyn ObjectStoreBackend> = faults.clone();
    three_segments(store.as_ref()).await;
    let audit = pipeline(&store, AuditMode::BestEffort);
    let clock = TestClock::at(TICK_NS);
    let mut evaluator = Evaluator::new(
        &store,
        &clock,
        vec![promql_rule("high-m", PROMQL)],
        Some(&audit),
    );
    let report = evaluator.tick().await;
    assert_eq!(faults.fault_count(Op::Put, FaultKind::Permanent), 1);
    assert_eq!(audit.flush_failures(), 1);
    assert_eq!((report.rules_failed, report.records_written), (0, 1));
    assert_eq!(transitions(store.as_ref()).await, 1);
    assert_eq!(stored_records(store.as_ref()).await.len(), 0);
}

/// Each rule has its own record on every tick, one that writes no transition
/// included.
#[tokio::test]
async fn two_rules_on_one_tick_write_two_records() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    three_segments(store.as_ref()).await;
    let audit = pipeline(&store, AuditMode::Required);
    let clock = TestClock::at(TICK_NS);
    let rules = vec![promql_rule("fires", PROMQL), promql_rule("quiet", "m * 0")];
    let mut evaluator = Evaluator::new(&store, &clock, rules, Some(&audit));
    for tick in 1..=2 {
        assert_eq!(evaluator.tick().await.rules_evaluated, 2);
        let mut ids: Vec<String> = stored_records(store.as_ref())
            .await
            .iter()
            .map(|record| record["query.id"].clone())
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, [vec!["fires"; tick], vec!["quiet"; tick]].concat());
    }
    assert_eq!(transitions(store.as_ref()).await, 1);
}

/// A replica that does not hold the tenant's lease runs no rule, and records
/// none.
#[tokio::test]
async fn a_replica_without_the_lease_writes_no_record() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    three_segments(store.as_ref()).await;
    let audit = pipeline(&store, AuditMode::Required);
    let clock = TestClock::at(TICK_NS);
    let rules = || vec![promql_rule("high-m", PROMQL)];
    let mut holder = Evaluator::new(&store, &clock, rules(), Some(&audit));
    let mut standby = Evaluator::new(&store, &clock, rules(), Some(&audit));
    assert_eq!(holder.tick().await.rules_evaluated, 1);
    assert!(standby.tick().await.lease_not_held);
    assert_eq!(stored_records(store.as_ref()).await.len(), 1);
}

/// A rule whose query fails has a record that says so.
#[tokio::test]
async fn a_failed_rule_query_is_recorded_as_an_error() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    three_segments(store.as_ref()).await;
    let audit = pipeline(&store, AuditMode::Required);
    let clock = TestClock::at(TICK_NS);
    #[cfg_attr(not(feature = "sql"), allow(unused_mut))]
    let mut rules = vec![promql_rule("bad-promql", "m{")];
    #[cfg(feature = "sql")]
    rules.push(sql_rule("bad-sql", "SELECT nope FROM samples"));
    let count = rules.len();
    let report = Evaluator::new(&store, &clock, rules, Some(&audit))
        .tick()
        .await;
    assert_eq!(report.rules_failed as usize, count);
    let records = stored_records(store.as_ref()).await;
    assert_eq!(records.len(), count);
    for record in &records {
        assert_eq!(record["query.status"], "error");
        assert_eq!(record["query.outcome"], "error");
        assert_eq!(record["query.result.state"], "none");
        assert_eq!(record["query.cost.basis"], "pooled");
        assert!(unknown(record).contains(&"objects.digest"), "{record:?}");
    }
}

/// The record's language names the rule surface, and its text is still
/// redacted as the language it is written in: the structure stays readable.
#[tokio::test]
async fn a_rule_query_is_redacted_as_its_engine_language() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    three_segments(store.as_ref()).await;
    let audit = pipeline(&store, AuditMode::Required);
    let clock = TestClock::at(TICK_NS);
    #[cfg_attr(not(feature = "sql"), allow(unused_mut))]
    let mut cases = vec![(
        promql_rule("p", "m{job!=\"hunter2\"}"),
        ["m{job!=\"tok_", "\"}"],
    )];
    #[cfg(feature = "sql")]
    cases.push((
        sql_rule(
            "s",
            "SELECT value FROM samples WHERE label(labels, 'job') = 'hunter2'",
        ),
        ["SELECT value FROM samples WHERE label(labels, 'tok_", "'"],
    ));
    let rules = cases.iter().map(|(rule, _)| rule.clone()).collect();
    Evaluator::new(&store, &clock, rules, Some(&audit))
        .tick()
        .await;
    let records = stored_records(store.as_ref()).await;
    assert_eq!(records.len(), cases.len());
    for (rule, [start, end]) in &cases {
        let record = records
            .iter()
            .find(|record| record["query.id"] == rule.rule_id)
            .expect("the rule's record");
        let text = &record["query.text"];
        assert!(text.starts_with(start) && text.ends_with(end), "{text}");
        assert!(!format!("{record:?}").contains("hunter2"), "{record:?}");
    }
}

/// How often a spawned evaluator ticks in the tests below.
const SERVER_INTERVAL: Duration = Duration::from_millis(50);

/// A server that audits, and evaluates one rule which fires with no data.
async fn server(store: &Arc<dyn ObjectStoreBackend>) -> ravel_server::Running {
    let mut config = server_config(redacted(), EngineConfig::default().max_s3_requests);
    config.alerting = AlertEvalConfig {
        enabled: true,
        interval: SERVER_INTERVAL,
        rules: Arc::new(HashMap::from([(
            tenant(),
            vec![promql_rule("always", "vector(1)")],
        )])),
        ..AlertEvalConfig::default()
    };
    ravel_server::start(
        config,
        store.clone(),
        store.clone(),
        Arc::new(ravel_object_store::StoreMetrics::default()),
        None,
    )
    .await
    .expect("server starts")
}

/// A server whose audit store is down says why its rule is refused where the
/// audit guide sends a reader: `lastError` on `/api/v1/rules` and the
/// failed-rules counter on `/metrics`.
#[tokio::test]
async fn a_refused_rule_is_reported_on_the_rules_route_and_the_metrics() {
    let down = ravel_object_store::fault::Rule::new(
        Op::Put,
        ScriptedFault::Permanent("audit store down".to_string()),
    )
    .with_key_contains("/u/");
    let faults = Arc::new(FaultStore::new(
        MemoryStore::new(),
        FaultPlan::empty().with_rule(down),
    ));
    let store: Arc<dyn ObjectStoreBackend> = faults.clone();
    let running = server(&store).await;
    let server = Server {
        base: format!("http://{}", running.http_addr),
        running,
        client: reqwest::Client::new(),
    };
    let last_error = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let (_, body) = server.get("/api/v1/rules", &[]).await;
            let rule = &body["data"]["groups"][0]["rules"][0];
            if let Some(error) = rule["lastError"].as_str() {
                return error.to_string();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the rule reports an error");
    assert_eq!(
        last_error,
        "alert rule refused: the audit record of its query could not be written"
    );
    let metrics = server
        .client
        .get(format!("{}/metrics", server.base))
        .send()
        .await
        .expect("metrics")
        .text()
        .await
        .expect("metrics text");
    let failed: u64 = metrics
        .lines()
        .filter(|line| line.starts_with("ravel_alert_rules_failed_total"))
        .find_map(|line| line.rsplit(' ').next()?.parse().ok())
        .expect("the family is rendered with a count");
    assert!(failed >= 1, "{failed}");
    assert!(faults.fault_count(Op::Put, FaultKind::Permanent) >= 1);
    assert_eq!(transitions(store.as_ref()).await, 0);
    server.stop().await;
}

async fn until_a_transition(store: &dyn ObjectStoreBackend) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while transitions(store).await == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the server's evaluator fires the rule");
}

/// The evaluator a server spawns submits to that server's own pipeline. The
/// rule has no selector, so its record holds one evaluation time and no
/// object.
#[tokio::test]
async fn a_servers_evaluator_writes_through_its_audit_pipeline() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let running = server(&store).await;
    until_a_transition(store.as_ref()).await;
    running.shutdown().await.expect("graceful shutdown");
    let records = stored_records(store.as_ref()).await;
    assert!(!records.is_empty(), "the transition's query is audited");
    for record in &records {
        assert_eq!(record["query.language"], "alert:promql");
        assert_eq!(record["query.id"], "always");
        assert_eq!(record["query.window.basis"], "instant");
        assert_eq!(
            record["query.window_start_ns"],
            record["query.window_end_ns"]
        );
        assert_eq!(record["query.objects.count"], "0");
    }
}

/// One tick of one firing rule of each kind, submitting to a sink whose
/// `records()` is `records`. Returns the rules evaluated, each of which wrote
/// its transition, and the submissions and receipts the sink saw.
async fn tick_into_a_counting_sink(records: bool) -> (u64, (u64, u64)) {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    three_segments(store.as_ref()).await;
    let clock = TestClock::at(TICK_NS);
    #[cfg_attr(not(feature = "sql"), allow(unused_mut))]
    let mut rules = vec![promql_rule("high-m", PROMQL)];
    #[cfg(feature = "sql")]
    rules.push(sql_rule("rows-of-m", SQL));
    let count = rules.len();
    let sink = CountingSink::new(records);
    let report = Evaluator::new(&store, &clock, rules, None)
        .submitting_to(sink.clone())
        .tick()
        .await;
    assert_eq!(report.rules_evaluated as usize, count);
    assert_eq!(transitions(store.as_ref()).await, count);
    (count as u64, sink.seen())
}

/// Under `--audit-mode off` the evaluator holds a sink that records nothing.
/// It evaluates its rules, builds no receipt and submits nothing.
#[tokio::test]
async fn a_sink_that_records_nothing_is_never_submitted_to() {
    let (_, seen) = tick_into_a_counting_sink(false).await;
    assert_eq!(seen, (0, 0), "(submitted, receipts built)");
}

/// The control of the test above: the counts it asserts are zero move by one
/// for each rule when the sink does record.
#[tokio::test]
async fn a_sink_that_records_sees_one_submission_and_one_receipt_per_rule() {
    let (rules, seen) = tick_into_a_counting_sink(true).await;
    assert_eq!(seen, (rules, rules), "(submitted, receipts built)");
}

/// Rules have no switch of their own: `enabled` turns all of them off. Two
/// spawns that differ in nothing else run side by side, and the one that is on
/// says when the other has had the time to submit.
#[tokio::test]
async fn evaluation_turned_off_submits_no_record() {
    let spawn_one = |enabled| {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let sink = CountingSink::new(true);
        let config = AlertEvalConfig {
            enabled,
            interval: SERVER_INTERVAL,
            rules: Arc::new(HashMap::from([(
                tenant(),
                vec![promql_rule("always", "vector(1)")],
            )])),
            ..AlertEvalConfig::default()
        };
        let published = PublishedAlerts::for_config(&config);
        let tasks = spawn(
            Arc::clone(&store),
            engines(&store),
            TestClock::at(TICK_NS),
            config,
            published,
            None,
            sink.clone(),
        )
        .expect("spawn");
        (tasks, sink)
    };
    let (off_tasks, off) = spawn_one(false);
    let (on_tasks, on) = spawn_one(true);
    tokio::time::timeout(Duration::from_secs(30), async {
        while on.seen().0 < 3 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the evaluator that is on submits its records");
    on_tasks.shutdown().await;
    off_tasks.shutdown().await;
    assert_eq!(off.seen(), (0, 0), "(submitted, receipts built)");
}
