//! Rules over a series that switches between cumulative and delta samples
//! (ADR-5698 decision 7): a window that holds both refuses the rule.
//!
//! Times are in minutes. Every series has one sample a minute and grows by
//! [`STEP`] in it, so `increase(...[5m])` is [`FIVE_MINUTES`] over a window of
//! either kind.

use ravel_promql::Temporality::{self, Cumulative, Delta};
use ravel_segment::{SegmentVersion, SeriesInputV3, SeriesValues, ValueKind};

use super::*;
use crate::config::Mode;
use crate::metrics::{AlertSnapshot, render_alert_family};

const MIN: i64 = 60 * NS_PER_SEC;
const STEP: f64 = 1.0;
const FIVE_MINUTES: f64 = 5.0 * STEP;
/// The last minute a switching series has a cumulative sample in.
const SWITCH: i64 = 30;

/// The refusal of a rule whose first affected series is `instance`.
fn refusal(instance: &str, more: &str) -> String {
    format!(
        "alert rule refused: series {{__name__=\"cpu_usage\", instance=\"{instance}\"}} has both \
         cumulative and delta samples where it is evaluated, so it has no value there{more}"
    )
}

/// An instance, the kind of its samples, and the samples as `(minute, value)`.
type Run<'a> = (&'a str, Temporality, Vec<(i64, f64)>);

/// One segment holding each of `series`.
async fn publish_runs(store: &dyn ObjectStoreBackend, writer_seq: u64, series: &[Run<'_>]) {
    let tenant = TenantId::new(TENANT);
    let inputs = series
        .iter()
        .map(|(instance, temporality, samples)| {
            let labels = instance_label_set(instance);
            SeriesInputV3 {
                series_id: SeriesId::compute(&tenant, METRIC, &labels).expect("series id"),
                labels,
                value_kind: match temporality {
                    Cumulative => ValueKind::Scalar,
                    Delta => ValueKind::DeltaScalar,
                },
                values: SeriesValues::Scalar(
                    samples
                        .iter()
                        .map(|&(minute, value)| Sample {
                            ts_ns: minute * MIN,
                            value,
                        })
                        .collect(),
                ),
            }
        })
        .collect();
    let writer_id = Uuid::from_u128(9_002);
    let written = SegmentWriter::write_histograms_with_exemplars_at(
        SegmentVersion::V8,
        inputs,
        SegmentIdentity {
            tenant_hash: tenant.hash().0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq,
        },
        IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        },
        Vec::new(),
    )
    .expect("write segment");
    let version = u32::from(SegmentVersion::V8.number());
    commit_segment(
        store,
        tenant.hash(),
        written,
        writer_id,
        writer_seq,
        version,
    )
    .await;
}

/// A running total at each of `minutes`.
fn totals(minutes: std::ops::RangeInclusive<i64>) -> Vec<(i64, f64)> {
    minutes
        .map(|minute| (minute, minute as f64 * STEP))
        .collect()
}

/// A change of `value` at each of `minutes`.
fn changes(minutes: std::ops::RangeInclusive<i64>, value: f64) -> Vec<(i64, f64)> {
    minutes.map(|minute| (minute, value)).collect()
}

/// Each of `switching` is cumulative up to [`SWITCH`] and delta after it, and
/// each of `steady` is cumulative throughout.
async fn store_with_a_switch(switching: &[&str], steady: &[&str]) -> Arc<dyn ObjectStoreBackend> {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let before = switching
        .iter()
        .map(|&i| (i, Cumulative, totals(20..=SWITCH)));
    let after = switching
        .iter()
        .map(|&i| (i, Delta, changes(SWITCH + 1..=50, STEP)));
    let steady = steady.iter().map(|&i| (i, Cumulative, totals(20..=50)));
    let first: Vec<_> = before.chain(steady).collect();
    publish_runs(store.as_ref(), 1, &first).await;
    publish_runs(store.as_ref(), 2, &after.collect::<Vec<_>>()).await;
    store
}

fn rule(query: &str, op: ThresholdOp, threshold: f64) -> Rule {
    Rule {
        query: RuleQuery::Promql(query.to_string()),
        condition: RuleCondition::Threshold { op, threshold },
        ..threshold_rule()
    }
}

/// One evaluator at `minute`, what it publishes, and its counters.
struct Harness {
    evaluator: AlertEvaluator,
    clock: Arc<TestClock>,
    view: PublishedAlerts,
    metrics: Arc<AlertMetrics>,
    store: Arc<dyn ObjectStoreBackend>,
}

impl Harness {
    fn new(store: &Arc<dyn ObjectStoreBackend>, minute: i64, rules: Vec<Rule>) -> Self {
        let clock = TestClock::at(minute * MIN);
        let view = tenant_published();
        let metrics = Arc::new(AlertMetrics::default());
        let evaluator = evaluator_for_rules(
            Arc::clone(store),
            Arc::clone(&clock),
            Vec::new(),
            Arc::clone(&metrics),
            rules,
        )
        .with_published(view.clone());
        Harness {
            evaluator,
            clock,
            view,
            metrics,
            store: Arc::clone(store),
        }
    }

    /// Ticks at `minute`: the rules evaluated, the rules failed, and the
    /// records written.
    async fn tick_at(&mut self, minute: i64) -> (u32, u32, u32) {
        self.clock.set(minute * MIN);
        let report = self.evaluator.run_tick().await;
        assert_eq!(report.outcome(), AlertTickOutcome::Evaluated);
        (
            report.rules_evaluated,
            report.rules_failed,
            report.records_written,
        )
    }

    async fn records(&self) -> Vec<AlertRecord> {
        read_alert_records(self.store.as_ref(), TenantId::new(TENANT).hash()).await
    }

    /// The `(state, value)` of every alert `/api/v1/alerts` serves.
    async fn served_alerts(&self) -> Vec<(String, Option<String>)> {
        let (status, body) = serve(&self.view, crate::alerts_api::ALERTS_ROUTE).await;
        assert_eq!(status, 200);
        let text = |value: &serde_json::Value| value.as_str().map(str::to_string);
        body["data"]["alerts"]
            .as_array()
            .expect("alerts")
            .iter()
            .map(|alert| (text(&alert["state"]).expect("state"), text(&alert["value"])))
            .collect()
    }

    /// The infos the engine raises for `query` at `minute`.
    async fn infos(&self, query: &str, minute: i64) -> Vec<String> {
        let (_, annotations, _) = self
            .evaluator
            .engines
            .promql
            .instant_with_stats_annotated(
                TenantId::new(TENANT).hash(),
                query,
                minute * MIN / NS_PER_MS,
                &[],
                minute * MIN,
                DEFAULT_QUERY_DEADLINE,
            )
            .await
            .expect("the query answers");
        annotations.infos().to_vec()
    }

    /// What the engine answers for `query` at `minute`: each value, the
    /// warnings, and whether a mixed window was among them.
    async fn answer(&self, query: &str, minute: i64) -> (Vec<f64>, Vec<String>, bool) {
        let (value, annotations, _) = self
            .evaluator
            .engines
            .promql
            .instant_with_stats_annotated(
                TenantId::new(TENANT).hash(),
                query,
                minute * MIN / NS_PER_MS,
                &[],
                minute * MIN,
                DEFAULT_QUERY_DEADLINE,
            )
            .await
            .expect("the query answers");
        let PromqlValue::Vector(samples) = value else {
            panic!("expected a vector, got {value:?}");
        };
        (
            samples.iter().map(|sample| sample.value).collect(),
            annotations.warnings().to_vec(),
            annotations.mixed_temporality().is_some(),
        )
    }
}

/// The rule is refused from the first delta sample until the last cumulative
/// one leaves its window. Then it reads delta samples alone, and the alert
/// follows them.
///
/// FLIP: in `run_query`, dropping the `mixed_temporality` refusal, or turning
/// it into a log line, resolves the alert at minute 32, and so does answering
/// with an empty result.
#[tokio::test]
async fn a_firing_alert_does_not_resolve_when_its_series_switches_temporality() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_runs(store.as_ref(), 1, &[("a", Cumulative, totals(20..=SWITCH))]).await;
    let query = "increase(cpu_usage[5m])";
    let mut h = Harness::new(&store, SWITCH, vec![rule(query, ThresholdOp::Gt, 0.9)]);

    assert_eq!(h.tick_at(SWITCH).await, (1, 0, 1));
    let firing = h.records().await;
    assert_eq!(firing.len(), 1);
    assert_eq!(firing[0].state, AlertState::Firing);
    assert_eq!(
        h.served_alerts().await,
        [("firing".to_string(), Some("5".to_string()))]
    );

    // The sender switches, and stops growing after minute 35.
    let mut delta = changes(SWITCH + 1..=35, STEP);
    delta.extend(changes(36..=41, 0.0));
    publish_runs(store.as_ref(), 2, &[("a", Delta, delta)]).await;

    // At 34 the window (29, 34] still holds the total of minute 30.
    for minute in [32, 34] {
        assert_eq!(h.tick_at(minute).await, (0, 1, 0), "minute {minute}");
        assert_eq!(h.records().await, firing, "minute {minute}");
        assert_eq!(h.served_alerts().await, [("firing".to_string(), None)]);
        let served = served_rule(&h.view).await;
        assert_eq!(served_error(&served), refusal("a", ""));
        assert_eq!(served["state"], "firing");
    }

    // (30, 35] holds delta samples only, and the condition still holds.
    assert_eq!(h.tick_at(35).await, (1, 0, 0));
    assert_eq!(
        h.served_alerts().await,
        [("firing".to_string(), Some("5".to_string()))]
    );
    let served = served_rule(&h.view).await;
    assert_eq!(served["health"], "ok", "{served}");
    assert!(served.get("lastError").is_none(), "{served}");

    // (35, 40] holds changes of 0.
    assert_eq!(h.tick_at(40).await, (1, 0, 1));
    let records = h.records().await;
    assert_eq!(records.len(), 2);
    assert_eq!(records[1].state, AlertState::Resolved);
    assert_eq!(h.served_alerts().await, []);
}

/// A refused tick leaves a pending alert pending, and its `for` keeps running:
/// it is measured from the pending record.
#[tokio::test]
async fn a_pending_alert_stays_pending_over_a_switch_and_its_for_keeps_running() {
    let store = store_with_a_switch(&["a"], &[]).await;
    let guarded = Rule {
        for_duration: Some(Duration::from_secs(5 * 60)),
        ..rule("increase(cpu_usage[5m])", ThresholdOp::Gt, 0.9)
    };
    let mut h = Harness::new(&store, SWITCH, vec![guarded]);

    assert_eq!(h.tick_at(SWITCH).await, (1, 0, 1));
    let pending = h.records().await;
    assert_eq!(pending[0].state, AlertState::Pending);

    for minute in 31..=34 {
        assert_eq!(h.tick_at(minute).await, (0, 1, 0), "minute {minute}");
        assert_eq!(h.records().await, pending, "minute {minute}");
        assert_eq!(h.served_alerts().await, [("pending".to_string(), None)]);
    }

    assert_eq!(h.tick_at(35).await, (1, 0, 1));
    let records = h.records().await;
    assert_eq!(records.len(), 2);
    assert_eq!(records[1].state, AlertState::Firing);
}

/// The sum is 10 before and after the switch and 5 in between, over the one
/// series that still has a value. That 5 resolves the alert of the first rule
/// and fires the second.
#[tokio::test]
async fn a_mixed_window_refuses_an_aggregating_rule() {
    let store = store_with_a_switch(&["a"], &["b"]).await;
    let query = "sum(increase(cpu_usage[5m]))";
    let high = rule(query, ThresholdOp::Gt, 7.0);
    let low = Rule {
        rule_id: "low-cpu".to_string(),
        ..rule(query, ThresholdOp::Lt, 7.0)
    };
    let mut h = Harness::new(&store, SWITCH, vec![high.clone(), low.clone()]);

    assert_eq!(h.answer(query, SWITCH).await.0, [2.0 * FIVE_MINUTES]);
    assert_eq!(h.tick_at(SWITCH).await, (2, 0, 1));
    let before = h.records().await;
    assert_eq!(before[0].rule_id, high.rule_id);

    let (wrong, _, mixed) = h.answer(query, 32).await;
    assert_eq!((wrong.as_slice(), mixed), ([FIVE_MINUTES].as_slice(), true));
    let summary = QueryResultSummary::Numeric(vec![(LabelSet::default(), wrong[0])]);
    for (rule, matches) in [(&high, 0), (&low, 1)] {
        let matched = alert_instances(rule, &summary).expect("decides");
        assert_eq!(matched.len(), matches, "{}", rule.rule_id);
    }

    assert_eq!(h.tick_at(32).await, (0, 2, 0));
    assert_eq!(h.records().await, before);
    let served = served_rule(&h.view).await;
    assert_eq!(served_error(&served), refusal("a", ""));

    assert_eq!(h.answer(query, 35).await.0, [2.0 * FIVE_MINUTES]);
    assert_eq!(h.tick_at(35).await, (2, 0, 0));
    assert_eq!(h.records().await, before);
}

/// The query also raises the info that `cpu_usage` is not named as a counter,
/// which refuses nothing.
#[tokio::test]
async fn a_rule_over_a_series_of_one_temporality_is_evaluated() {
    for (temporality, samples) in [
        (Cumulative, totals(20..=SWITCH)),
        (Delta, changes(20..=SWITCH, STEP)),
    ] {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        publish_runs(store.as_ref(), 1, &[("a", temporality, samples)]).await;
        let query = "increase(cpu_usage[5m])";
        let firing = rule(query, ThresholdOp::Gt, 0.9);
        let mut h = Harness::new(&store, SWITCH, vec![firing]);
        let infos = h.infos(query, SWITCH).await;
        assert_eq!(infos.len(), 1, "{temporality:?}: {infos:?}");
        assert!(infos[0].contains("might not be a counter"), "{infos:?}");
        assert_eq!(h.tick_at(SWITCH).await, (1, 0, 1), "{temporality:?}");
        assert_eq!(
            h.served_alerts().await,
            [("firing".to_string(), Some("5".to_string()))],
            "{temporality:?}"
        );
        assert_eq!(served_rule(&h.view).await["health"], "ok");
    }
}

/// FLIP: refusing when `annotations.warnings()` is not empty fails this.
#[tokio::test]
async fn a_rule_whose_query_raises_another_warning_is_evaluated() {
    let store = store_with_a_switch(&[], &["a"]).await;
    let query = "quantile_over_time(1.5, cpu_usage[5m])";
    let mut h = Harness::new(&store, SWITCH, vec![rule(query, ThresholdOp::Gt, 0.9)]);
    assert_eq!(
        h.answer(query, SWITCH).await,
        (
            vec![f64::INFINITY],
            vec!["quantile value should be between 0 and 1, got 1.5".to_string()],
            false
        )
    );
    assert_eq!(h.tick_at(SWITCH).await, (1, 0, 1));
    assert_eq!(h.records().await[0].state, AlertState::Firing);
    assert_eq!(served_rule(&h.view).await["health"], "ok");
}

/// The series switched 15 minutes before the tick. A 15 minute window starts
/// just after the last total and a 16 minute one holds it.
#[tokio::test]
async fn a_series_mixed_only_outside_the_rules_window_does_not_refuse_it() {
    for (range, want) in [("5m", (1, 0, 1)), ("15m", (1, 0, 1)), ("16m", (0, 1, 0))] {
        let store = store_with_a_switch(&["a"], &[]).await;
        let query = format!("increase(cpu_usage[{range}])");
        let firing = rule(&query, ThresholdOp::Gt, 0.9);
        let mut h = Harness::new(&store, SWITCH + 15, vec![firing]);
        assert_eq!(h.tick_at(SWITCH + 15).await, want, "{range}");
    }
}

/// How long a switch holds a rule back: the range, and on top of it an `offset`
/// or the range of a subquery around it.
#[tokio::test]
async fn a_switch_refuses_a_rule_for_at_most_its_range_offset_and_subquery_range() {
    for (query, last_refused, evaluated) in [
        ("increase(cpu_usage[5m])", 4, 5),
        ("increase(cpu_usage[5m] offset 10m)", 14, 15),
        // The subquery window is left-open, so its first step at 14 is 5.
        ("max_over_time(increase(cpu_usage[5m])[10m:1m])", 13, 14),
    ] {
        let store = store_with_a_switch(&["a"], &[]).await;
        let firing = rule(query, ThresholdOp::Gt, 0.9);
        let mut h = Harness::new(&store, SWITCH, vec![firing]);
        let refused = h.tick_at(SWITCH + last_refused).await;
        assert_eq!(refused, (0, 1, 0), "{query}");
        assert_eq!(h.tick_at(SWITCH + evaluated).await, (1, 0, 1), "{query}");
    }
}

/// Twelve series switch at once. Each refused evaluation counts once and logs
/// one warning, and the message names one series and counts the others.
#[tokio::test]
async fn a_refused_evaluation_counts_once_and_logs_one_line() {
    use tracing_subscriber::layer::SubscriberExt as _;

    let instances: Vec<String> = (0..12).map(|i| format!("s{i:02}")).collect();
    let instances: Vec<&str> = instances.iter().map(String::as_str).collect();
    let store = store_with_a_switch(&instances, &[]).await;
    let firing = rule("increase(cpu_usage[5m])", ThresholdOp::Gt, 0.9);
    let mut h = Harness::new(&store, SWITCH, vec![firing]);
    assert_eq!(h.tick_at(SWITCH).await, (1, 0, 12));

    let lines = WarnLines::default();
    let guard = capture_on_this_thread(tracing_subscriber::registry().with(lines.clone()));
    for refused in 1..=3 {
        assert_eq!(h.tick_at(SWITCH + refused).await, (0, 1, 0));
        let refused = u64::try_from(refused).expect("small");
        assert_eq!(h.metrics.rules_failed(), refused);
        assert_eq!(rendered_rules_failed(&h.metrics), refused);
    }
    drop(guard);
    let message = refusal("s00", " (and 11 more series)");
    assert_eq!(served_error(&served_rule(&h.view).await), message);
    let line = format!(
        "tenant={} rule_id=high-cpu error={message} \
         message=alert evaluation: rule failed; retried next tick",
        TenantId::new(TENANT).hash().to_hex()
    );
    let got: Vec<String> = lines.0.lock().clone();
    assert_eq!(got, vec![line; 3]);

    assert_eq!(h.tick_at(35).await, (1, 0, 0));
    assert_eq!(h.metrics.rules_failed(), 3);
}

/// `ravel_alert_rules_failed_total` as `/metrics` renders it from `metrics`.
fn rendered_rules_failed(metrics: &AlertMetrics) -> u64 {
    let mut out = String::new();
    let snapshot = AlertSnapshot {
        rules_failed: metrics.rules_failed(),
        ..AlertSnapshot::default()
    };
    render_alert_family(&mut out, Mode::All, &snapshot);
    out.lines()
        .find(|line| line.starts_with("ravel_alert_rules_failed_total{"))
        .and_then(|line| line.rsplit(' ').next()?.parse().ok())
        .expect("the family is rendered")
}

/// Every warn-level event of `alerting.rs`, as `name=value` fields with the
/// message last.
#[derive(Clone, Default)]
struct WarnLines(Arc<parking_lot::Mutex<Vec<String>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for WarnLines {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        struct Fields(Vec<String>, Vec<String>);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                let text = format!("{}={value:?}", field.name());
                if field.name() == "message" {
                    self.1.push(text);
                } else {
                    self.0.push(text);
                }
            }
        }
        let meta = event.metadata();
        if *meta.level() == tracing::Level::WARN && meta.target() == "ravel_server::alerting" {
            let mut fields = Fields(Vec::new(), Vec::new());
            event.record(&mut fields);
            fields.0.append(&mut fields.1);
            self.0.lock().push(fields.0.join(" "));
        }
    }
}

/// As `cache_warm`'s helper of this name: with one dispatcher registered, a
/// sibling test thread without a subscriber can disable a callsite for this
/// thread's capture too.
fn capture_on_this_thread(
    subscriber: impl tracing::Subscriber + Send + Sync + 'static,
) -> tracing::subscriber::DefaultGuard {
    static KEEP_TWO_DISPATCHERS: std::sync::OnceLock<tracing::Dispatch> =
        std::sync::OnceLock::new();
    KEEP_TWO_DISPATCHERS
        .get_or_init(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));
    tracing::subscriber::set_default(subscriber)
}
