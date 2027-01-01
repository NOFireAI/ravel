//! The query-audit record of an alert rule's evaluation (ADR-5060 decision 8):
//! the real evaluator ticked by hand over a real catalog, engine, executor and
//! audit pipeline, or run by a real [`ravel_server::start`] server, with the
//! record read back from the stored object.

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/receipt.rs"]
mod support;

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use ravel_alerting::{AlertState, Rule, RuleCondition, RuleQuery, ThresholdOp};
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_commit::keys;
use ravel_ingest::Clock;
use ravel_maintain::receipt::{ReceiptKeys, object_set_digest};
use ravel_maintain::{
    AuditEvent, AuditMode, AuditPipeline, AuditPipelineConfig, QUERY_AUDIT_SHARD, QueryAuditSink,
};
use ravel_object_store::fault::{FaultKind, FaultPlan, FaultStore, Op, ScriptedFault, Sequence};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError, list_all,
};
use ravel_query::{EngineConfig, QueryEngine};
use ravel_segment::ValueKind;
use ravel_server::alerting::{
    ALERT_SHARD, AlertEvalConfig, AlertEvalReport, AlertEvaluator, AlertQueryEngines,
    PublishedAlerts, PublishedRead, RuleHealth, TenantAlertSnapshot, spawn,
};
use ravel_types::{Signal, TimeRange};
use support::*;
use tokio::time::Instant;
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

/// A rule refused because its window holds both temporalities ran its query, so
/// the query has the record of one that answered: no series had a value. The
/// alert the rule raised before the switch gets no transition.
#[tokio::test]
async fn a_rule_refused_over_a_mixed_window_has_its_audit_record() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let totals = [(28 * NS_PER_MIN, 1.0), (30 * NS_PER_MIN, 3.0)];
    publish_segment(store.as_ref(), 1, &totals).await;
    let audit = pipeline(&store, AuditMode::Required);
    let clock = TestClock::at(TICK_NS);
    let rules = vec![promql_rule("grows", "increase(m[5m])")];
    let mut evaluator = Evaluator::new(&store, &clock, rules, Some(&audit));
    assert_eq!(evaluator.tick().await.records_written, 1);
    assert_eq!(stored_records(store.as_ref()).await.len(), 1);

    let changes = [(31 * NS_PER_MIN, 1.0)];
    publish_segment_of_kind(store.as_ref(), 2, ValueKind::DeltaScalar, &changes).await;
    clock.advance(NS_PER_MIN);
    let report = evaluator.tick().await;
    assert_eq!((report.rules_evaluated, report.rules_failed), (0, 1));
    assert_eq!(transitions(store.as_ref()).await, 1);
    assert_eq!(
        evaluator.states(),
        [("grows".to_string(), AlertState::Firing)]
    );
    match &evaluator.snapshot().rule_health["grows"] {
        RuleHealth::Err(error) => assert_eq!(
            error,
            "alert rule refused: series {__name__=\"m\"} has both cumulative and delta samples \
             where it is evaluated, so it has no value there"
        ),
        other => panic!("the rule is refused: {other:?}"),
    }

    let end = (TICK_NS + NS_PER_MIN).to_string();
    let records: Vec<_> = stored_records(store.as_ref())
        .await
        .into_iter()
        .filter(|record| record["query.window_end_ns"] == end)
        .collect();
    assert_eq!(records.len(), 1, "{records:?}");
    let record = &records[0];
    assert_eq!(record["query.id"], "grows");
    assert_eq!(record["query.language"], "alert:promql");
    assert_eq!(record["query.status"], "ok");
    assert_eq!(record["query.outcome"], "ok");
    assert_eq!(record["query.coverage"], "complete");
    assert_eq!(record["query.objects.count"], "2");
    assert_eq!(record["query.result.state"], "complete");
    assert_eq!(record["query.result.rows"], "0");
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

/// The longest a measured tick may run, in virtual time.
const TICK_CAP: Duration = Duration::from_secs(600);

/// A request that ended: its key or prefix, and for a PUT its start and end.
type Ended = (String, Option<(Instant, Instant)>);

/// A store whose every PUT takes `delay` of tokio time. It notes each request
/// as it ends.
struct SlowPuts {
    inner: MemoryStore,
    delay: Duration,
    ended: Mutex<Vec<Ended>>,
}

impl SlowPuts {
    fn new(delay: Duration) -> Arc<Self> {
        Arc::new(SlowPuts {
            inner: MemoryStore::new(),
            delay,
            ended: Mutex::new(Vec::new()),
        })
    }

    fn note(&self, key: &str, put: Option<(Instant, Instant)>) {
        self.ended
            .lock()
            .expect("ended")
            .push((key.to_string(), put));
    }

    fn ended(&self) -> Vec<Ended> {
        self.ended.lock().expect("ended").clone()
    }

    /// How long each finished audit batch took, from the start of its data
    /// PUT to the end of its commit PUT. The pipeline writes one at a time.
    fn audit_batches(&self) -> Vec<Duration> {
        let commits = keys::commit_shard_prefix(&tenant(), Signal::Audit, QUERY_AUDIT_SHARD)
            .expect("audit commit prefix");
        let audit = format!("t/{}/u/", tenant().to_hex());
        let mut data_started = None;
        let mut batches = Vec::new();
        for (key, put) in self.ended() {
            let Some((started, ended)) = put.filter(|_| key.starts_with(&audit)) else {
                continue;
            };
            if key.starts_with(&commits) {
                let from: Instant = data_started.take().expect("a data PUT precedes its commit");
                batches.push(ended - from);
            } else {
                data_started = Some(started);
            }
        }
        batches
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for SlowPuts {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        let started = Instant::now();
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        let outcome = self.inner.put(key, data, opts).await;
        self.note(key, Some((started, Instant::now())));
        outcome
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.note(key, None);
        self.inner.get(key, range).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.note(key, None);
        self.inner.head(key).await
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.note(prefix, None);
        self.inner.list(prefix, page).await
    }

    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.note(prefix, None);
        self.inner.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }

    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }
}

/// What one measured tick took.
struct MeasuredTick {
    /// Virtual time, or `None` for a tick still running at [`TICK_CAP`].
    took: Option<Duration>,
    /// How long each audit batch written by then took.
    batches: Vec<Duration>,
    /// How many audit records were stored by then.
    records: usize,
    /// How many PUTs of any kind had ended by then.
    puts: usize,
}

/// One tick of `count` rules with the query `vector(<value>)`, which reads no
/// object and so takes no virtual time, over a store whose PUTs take `delay`.
/// `audit` is the mode of a pipeline with the server's defaults, or `None` for
/// `--audit-mode off`. The caller's clock must be paused.
async fn measured_tick(
    count: usize,
    value: u8,
    delay: Duration,
    audit: Option<AuditMode>,
) -> MeasuredTick {
    let slow = SlowPuts::new(delay);
    let store: Arc<dyn ObjectStoreBackend> = slow.clone();
    let audit = audit.map(|mode| pipeline(&store, mode));
    let rules = (0..count)
        .map(|rule| promql_rule(&format!("rule-{rule}"), &format!("vector({value})")))
        .collect();
    let mut evaluator = Evaluator::new(&store, &TestClock::at(TICK_NS), rules, audit.as_ref());
    let started = Instant::now();
    let report = tokio::time::timeout(TICK_CAP, evaluator.tick()).await;
    let took = started.elapsed();
    let puts = slow.ended().iter().filter(|(_, put)| put.is_some()).count();
    if let Ok(report) = &report {
        assert_eq!(report.rules_evaluated as usize, count, "{report:?}");
    }
    MeasuredTick {
        took: report.is_ok().then_some(took),
        batches: slow.audit_batches(),
        records: stored_records(&slow.inner).await.len(),
        puts,
    }
}

/// The virtual time a tick of `count` rules spends on its audit records, which
/// is what it takes over the same tick with the audit off, is within `band`,
/// and the records are in `batches` batches of one PUT pair each.
async fn assert_audit_wait(count: usize, delay: Duration, band: Duration, batches: usize) {
    for mode in [AuditMode::Required, AuditMode::BestEffort] {
        let off = measured_tick(count, 0, delay, None).await;
        let on = measured_tick(count, 0, delay, Some(mode)).await;
        let off_took = off.took.expect("a tick with the audit off ends");
        let wait = on.took.map(|took| took - off_took);
        println!(
            "rules={count} put_delay={delay:?} mode={mode:?} audit_wait={wait:?} band={band:?} \
             batches={} longest_batch={:?} records={}",
            on.batches.len(),
            on.batches.iter().max(),
            on.records,
        );
        let wait = wait.expect("the tick ends inside the cap");
        // hygiene-allow: wall-clock -- tokio's paused clock, which moves only
        // by the store's delays and the pipeline's window, not real time.
        assert!(wait <= band, "{mode:?}: waited {wait:?}, band {band:?}");
        assert_eq!(on.records, count, "one record for each rule");
        assert_eq!(on.batches, vec![delay * 2; batches], "{mode:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn ten_rules_wait_at_most_5_s_for_their_records_when_a_put_takes_1_s() {
    assert_audit_wait(10, Duration::from_secs(1), Duration::from_secs(5), 1).await;
}

#[tokio::test(start_paused = true)]
async fn a_hundred_rules_wait_at_most_10_s_for_their_records_when_a_put_takes_1_s() {
    assert_audit_wait(100, Duration::from_secs(1), Duration::from_secs(10), 1).await;
}

#[tokio::test(start_paused = true)]
async fn a_thousand_rules_wait_at_most_30_s_for_their_records_when_a_put_takes_1_s() {
    assert_audit_wait(1_000, Duration::from_secs(1), Duration::from_secs(30), 4).await;
}

#[tokio::test(start_paused = true)]
async fn a_thousand_rules_wait_at_most_1_s_for_their_records_on_an_instant_store() {
    assert_audit_wait(1_000, Duration::ZERO, Duration::from_secs(1), 4).await;
}

/// With the audit off a tick makes the PUTs of its lease and its state memo,
/// and the two of each transition, one after another.
#[tokio::test(start_paused = true)]
async fn a_tick_with_the_audit_off_takes_only_its_own_puts() {
    for (count, value, puts) in [(10, 0, 2), (100, 0, 2), (1_000, 0, 2), (10, 1, 22)] {
        let tick = measured_tick(count, value, Duration::from_secs(1), None).await;
        println!(
            "rules={count} value={value} audit=off took={:?} puts={}",
            tick.took, tick.puts
        );
        // hygiene-allow: wall-clock -- tokio's paused clock, which moves only
        // by the store's delays and the pipeline's window, not real time.
        assert_eq!(tick.took, Some(Duration::from_secs(puts)), "{count} rules");
        assert_eq!(tick.puts as u64, puts, "{count} rules");
        assert_eq!((tick.records, tick.batches.len()), (0, 0));
    }
}

/// Commit and data PUTs of the tenant's alert history, and reads of its
/// metrics, in the order they ended. Repeats are folded into one.
fn reads_and_transitions(slow: &SlowPuts) -> Vec<&'static str> {
    let metrics = format!("t/{}/m/", tenant().to_hex());
    let alerts = format!("t/{}/a/", tenant().to_hex());
    let mut seen: Vec<&'static str> = slow
        .ended()
        .iter()
        .filter_map(|(key, put)| match put {
            Some(_) if key.starts_with(&alerts) && key.contains("/l0/") => Some("transition"),
            None if key.starts_with(&metrics) => Some("query"),
            _ => None,
        })
        .collect();
    seen.dedup();
    seen
}

/// With the audit off each rule writes its transitions before the next rule's
/// query runs. With it on every query runs before the first transition.
#[tokio::test]
async fn only_an_audited_tick_runs_every_query_before_the_first_transition() {
    for (audited, order) in [
        (false, vec!["query", "transition", "query", "transition"]),
        (true, vec!["query", "transition"]),
    ] {
        let slow = SlowPuts::new(Duration::ZERO);
        three_segments(&slow.inner).await;
        let store: Arc<dyn ObjectStoreBackend> = slow.clone();
        let audit = audited.then(|| pipeline(&store, AuditMode::Required));
        let rules = vec![promql_rule("first", PROMQL), promql_rule("second", PROMQL)];
        let report = Evaluator::new(&store, &TestClock::at(TICK_NS), rules, audit.as_ref())
            .tick()
            .await;
        assert_eq!(report.records_written, 2, "{report:?}");
        assert_eq!(reads_and_transitions(&slow), order, "audited: {audited}");
    }
}

/// A sink that holds every submission until the test lets it go.
struct HeldSink {
    arrived: AtomicU64,
    release: tokio::sync::Semaphore,
}

#[async_trait::async_trait]
impl QueryAuditSink for HeldSink {
    async fn submit(&self, _event: AuditEvent) -> ravel_maintain::Result<()> {
        self.arrived.fetch_add(1, Ordering::SeqCst);
        self.release.acquire().await.expect("open").forget();
        Ok(())
    }
}

/// Every rule's record is submitted while no record has ended, and no rule's
/// transition is written until the last one has.
#[tokio::test]
async fn no_transition_is_written_before_every_record_of_the_tick_has_ended() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    three_segments(store.as_ref()).await;
    #[cfg_attr(not(feature = "sql"), allow(unused_mut))]
    let mut rules = vec![promql_rule("one", PROMQL), promql_rule("two", PROMQL)];
    #[cfg(feature = "sql")]
    rules.push(sql_rule("three", SQL));
    let count = rules.len();
    let sink = Arc::new(HeldSink {
        arrived: AtomicU64::new(0),
        release: tokio::sync::Semaphore::new(0),
    });
    let mut evaluator =
        Evaluator::new(&store, &TestClock::at(TICK_NS), rules, None).submitting_to(sink.clone());
    let tick = tokio::spawn(async move { evaluator.tick().await });
    tokio::time::timeout(Duration::from_secs(30), async {
        while sink.arrived.load(Ordering::SeqCst) < count as u64 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("every rule submits its record while the first is still held");

    for released in 0..count {
        // The store is in memory and this runtime has one thread, so a tick
        // that could go on would write in these turns.
        for _ in 0..1_000 {
            tokio::task::yield_now().await;
        }
        assert_eq!(transitions(store.as_ref()).await, 0, "{released} released");
        assert!(!tick.is_finished(), "{released} released");
        sink.release.add_permits(1);
    }
    let report = tick.await.expect("tick");
    assert_eq!(report.rules_evaluated as usize, count, "{report:?}");
    assert_eq!(transitions(store.as_ref()).await, count);
}

/// What a scoped subscriber wrote.
#[derive(Clone, Default)]
struct CapturedLog(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for CapturedLog {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("log").extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl CapturedLog {
    /// Capture what this thread logs at warn or above until the guard drops.
    fn start() -> (Self, tracing::subscriber::DefaultGuard) {
        // With one live dispatcher, tracing caches a callsite's interest from
        // the first thread that reaches it, which can be another test's. A
        // second one kept alive makes the interest per dispatcher.
        static KEEP_TWO_DISPATCHERS: std::sync::OnceLock<tracing::Dispatch> =
            std::sync::OnceLock::new();
        KEEP_TWO_DISPATCHERS
            .get_or_init(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));
        let log = CapturedLog::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        (log, tracing::subscriber::set_default(subscriber))
    }

    /// The captured lines that hold `text`.
    fn lines_with(&self, text: &str) -> Vec<String> {
        let log = self.0.lock().expect("log").clone();
        String::from_utf8(log)
            .expect("utf-8")
            .lines()
            .filter(|line| line.contains(text))
            .map(str::to_string)
            .collect()
    }
}

/// One tick of three firing rules whose records are each flushed on their own,
/// the second flush failing. Returns the tick's report, the evaluator, the
/// ids of the rules whose record is stored, and the pipeline's own count of
/// failures it released.
async fn tick_with_one_failed_record(
    mode: AuditMode,
) -> (AlertEvalReport, Evaluator, Vec<String>, u64) {
    let puts = Sequence::new(Op::Put)
        .with_key_contains("/u/")
        .then_passthrough()
        .then_passthrough()
        .then_fault(ScriptedFault::Permanent("audit store down".to_string()));
    let faults = Arc::new(FaultStore::new(
        MemoryStore::new(),
        FaultPlan::empty().with_sequence(puts),
    ));
    let store: Arc<dyn ObjectStoreBackend> = faults.clone();
    three_segments(store.as_ref()).await;
    let audit = Arc::new(AuditPipeline::spawn(
        Arc::clone(&store),
        AuditPipelineConfig {
            audit_mode: mode,
            max_batch: 1,
            ..Default::default()
        },
    ));
    let rules = ["one", "two", "three"].map(|id| promql_rule(id, PROMQL));
    let mut evaluator = Evaluator::new(
        &store,
        &TestClock::at(TICK_NS),
        rules.to_vec(),
        Some(&audit),
    );
    let report = evaluator.tick().await;
    assert_eq!(faults.fault_count(Op::Put, FaultKind::Permanent), 1);
    let mut stored: Vec<String> = stored_records(store.as_ref())
        .await
        .iter()
        .map(|record| record["query.id"].clone())
        .collect();
    stored.sort_unstable();
    assert_eq!(stored.len(), 2, "one record of three failed: {stored:?}");
    assert_eq!(
        transitions(store.as_ref()).await,
        report.records_written as usize
    );
    (report, evaluator, stored, audit.flush_failures())
}

/// Under `required` a failed record refuses its own rule, and the rules whose
/// records are stored fire.
#[tokio::test]
async fn one_failed_record_under_required_refuses_only_its_own_rule() {
    let (log, _guard) = CapturedLog::start();
    let (report, evaluator, stored, released) =
        tick_with_one_failed_record(AuditMode::Required).await;
    let refusals = log.lines_with("query audit submission failed; refusing the rule");
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!((report.rules_failed, report.rules_evaluated), (1, 2));
    assert_eq!(report.records_written, 2);
    let firing: Vec<_> = stored
        .iter()
        .map(|id| (id.clone(), AlertState::Firing))
        .collect();
    assert_eq!(
        evaluator.states(),
        firing,
        "the audited rules, and no other"
    );
    for (id, health) in &evaluator.snapshot().rule_health {
        let refused = RuleHealth::Err(
            "alert rule refused: the audit record of its query could not be written".to_string(),
        );
        let expected = if stored.contains(id) {
            RuleHealth::Ok
        } else {
            refused
        };
        assert_eq!(*health, expected, "{id}");
    }
    assert_eq!(released, 0, "required returns its failures");
}

/// Under `best-effort` a failed record is logged and counted, and every rule
/// fires.
#[tokio::test]
async fn one_failed_record_under_best_effort_is_logged_and_every_rule_fires() {
    let (log, _guard) = CapturedLog::start();
    let (report, evaluator, _, released) = tick_with_one_failed_record(AuditMode::BestEffort).await;
    assert_eq!((report.rules_failed, report.rules_evaluated), (0, 3));
    assert_eq!(report.records_written, 3);
    assert_eq!(evaluator.states().len(), 3);
    assert_eq!(released, 1);
    let failures = log.lines_with("audit batch flush failed");
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert!(failures[0].contains("ERROR"), "{failures:?}");
    let refusals = log.lines_with("refusing the rule");
    assert!(refusals.is_empty(), "{refusals:?}");
}
