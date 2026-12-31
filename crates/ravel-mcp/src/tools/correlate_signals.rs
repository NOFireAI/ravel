//! `ravel_correlate_signals`: from one alert, trace or service to its
//! exemplars, traces and logs, in one call (ADR-5697 decision 7).
//!
//! The call runs four phases in order, each a bounded read through the
//! [`QueryBackend`] port:
//!
//! - `resolve` turns the start into a window, a service and, for an alert,
//!   the rule and its labels. It also asks whether logs index `trace_id`.
//! - `exemplars` reads exemplars for the alert's selector and collects trace
//!   ids, newest first.
//! - `traces` looks each id up, or with no id searches the service's spans,
//!   traces with an error first, then the longest.
//! - `logs` is one statement: `trace_id IN (..)` over literal ids in the
//!   window, or the window and service when logs do not index `trace_id`.
//!   It is never a join.
//!
//! # Output
//!
//! Three columns: `phase`, `kind` and `value`. The first four rows have kind
//! `phase` and report the four phases in the order above, whether they ran or
//! not: a `status` of `ok`, `empty`, `skipped` or `failed`, what the phase
//! asked and found, `reasons` for anything other than a full answer, and its
//! store requests, wire bytes and segments. The rows after them are the
//! `span` (or, for a search, `trace`) rows, then the `log` rows, so a byte
//! cut takes logs first and the phase rows last.
//!
//! # The budget
//!
//! The call has one budget and one deadline. Each read runs under what the
//! reads before it left, and a phase with nothing left is skipped and says
//! so. The logs describe is the exception: it reads the tenant's
//! configuration and no catalog, and is charged nothing. A failed read is
//! charged what it reports as spent. A failure for a budget the caller named,
//! or for the deadline, stops the later phases; an exemplar read the server's
//! own limit refused does not.

use std::collections::BTreeMap;

use ravel_query::{ByteLimit, EffectiveBudgets, RequestBudgets, RequestLimit};
use ravel_sql::SqlRequest;
use ravel_types::TimeRange;
use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::budget::MAX_ROWS_CEILING;
use crate::catalog::CorrelateSignalsInput;
use crate::envelope::{
    AnyJson, Budget, Cell, Column, Data, Envelope, Failure, FailureClass, NextStep, Row,
};
use crate::service::{
    AlertRule, ExemplarsFailure, QueryBackend, ReadSpend, ServerLimit, TraceLookupRequest,
};

use super::ToolContext;
use super::capabilities::{budget_ceilings, refused};
use super::get_trace::parse_trace_id;
use super::search_logs::{Literal, render_literal};

const TOOL: &str = "ravel_correlate_signals";

const MINUTE_NS: i64 = 60 * 1_000_000_000;
const HOUR_NS: i64 = 60 * MINUTE_NS;

/// How far before the episode's first transition the window starts.
pub const ONSET_PAD_NS: i64 = 15 * MINUTE_NS;
/// The longest window an alert start gives; a longer one keeps its start.
pub const MAX_WINDOW_NS: i64 = 6 * HOUR_NS;
/// How far back alert transitions are read when the call names no range.
pub const ALERT_LOOKBACK_NS: i64 = 24 * HOUR_NS;
/// Added on each side of a trace's spans to make its logs window.
pub const TRACE_LOGS_PAD_NS: i64 = 5 * MINUTE_NS;

/// Transitions one call reads, newest first.
const MAX_TRANSITIONS: usize = 1_000;

const DEFAULT_MAX_TRACES: u32 = 5;
const MAX_TRACES_CEILING: u32 = 20;
const DEFAULT_MAX_LOGS: u32 = 100;

/// The label a service is read from, first present wins.
const SERVICE_LABELS: [&str; 4] = ["service.name", "service_name", "service", JOB];

/// The label OTLP ingest makes of `service.name`, as `<namespace>/<name>` when
/// the resource has a `service.namespace`.
const JOB: &str = "job";

/// The attribute-map prefix an alert transition stores its labels under.
const LABEL_PREFIX: &str = "label.";

const METRIC_NAME: &str = "__name__";
const TRACE_ID: &str = "trace_id";

pub async fn run<B: QueryBackend>(args: Value, ctx: &ToolContext<'_>, backend: &B) -> Envelope {
    let call = match Call::from_args(args) {
        Ok(call) => call,
        Err(failure) => return refused(failure, ctx),
    };
    let mut correlation = Correlation {
        ctx,
        backend,
        call: &call,
        spent: Spend::default(),
        stopped: None,
        complete: true,
        warnings: Vec::new(),
        next_steps: Vec::new(),
        rows_omitted: 0,
        rows: Vec::new(),
    };
    let (resolve, target) = match correlation.resolve().await {
        Ok(resolved) => resolved,
        Err(failure) => return refused(failure, ctx),
    };
    let (exemplars, ids) = correlation.exemplars(&target).await;
    let (traces, found) = correlation.traces(&target, ids).await;
    let (logs, logs_window) = correlation.logs(&target, &found).await;
    let phases = [resolve, exemplars, traces, logs];
    correlation.finish(phases, target.window.or(logs_window))
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Start {
    Alert(String),
    Trace([u8; 16]),
    Service(String),
}

#[derive(Debug)]
struct Call {
    start: Start,
    time_range: Option<TimeRange>,
    max_traces: usize,
    max_logs: usize,
}

impl Call {
    fn from_args(args: Value) -> Result<Call, Failure> {
        let input = CorrelateSignalsInput::deserialize(args)
            .map_err(|err| invalid(format!("{TOOL} arguments: {err}")))?;
        let start = match (input.alert_id, input.trace_id, input.service) {
            (Some(raw), None, None) => Start::Alert(alert_id(&raw)?),
            (None, Some(raw), None) => Start::Trace(parse_trace_id(&raw)?),
            (None, None, Some(service)) if service.is_empty() => {
                return Err(invalid("service must not be empty".to_string()));
            }
            (None, None, Some(service)) => Start::Service(service),
            _ => {
                return Err(invalid(format!(
                    "{TOOL} takes exactly one of alert_id, trace_id or service"
                )));
            }
        };
        let time_range = input
            .time_range
            .as_ref()
            .map(crate::time::window)
            .transpose()?;
        if matches!(start, Start::Service(_)) && time_range.is_none() {
            return Err(Failure {
                class: FailureClass::MissingArgument,
                message: "service requires time_range".to_string(),
                counter: None,
            });
        }
        Ok(Call {
            start,
            time_range,
            max_traces: count(
                "max_traces",
                input.max_traces,
                DEFAULT_MAX_TRACES,
                MAX_TRACES_CEILING,
            )?,
            max_logs: count(
                "max_logs",
                input.max_logs,
                DEFAULT_MAX_LOGS,
                MAX_ROWS_CEILING,
            )?,
        })
    }
}

/// A count argument: the default when absent, lowered to `ceiling`, and
/// refused at zero.
fn count(name: &str, asked: Option<u32>, default: u32, ceiling: u32) -> Result<usize, Failure> {
    match asked.unwrap_or(default) {
        0 => Err(invalid(format!("{name} must be at least 1"))),
        n => Ok(n.min(ceiling) as usize),
    }
}

/// An alert id is 32 hexadecimal characters, stored in lowercase.
fn alert_id(raw: &str) -> Result<String, Failure> {
    if raw.len() == 32 && raw.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Ok(raw.to_ascii_lowercase());
    }
    Err(invalid(format!(
        "alert_id {raw:?} is not 32 hexadecimal characters"
    )))
}

/// Store requests, wire bytes and segments of one or more finished reads.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Spend {
    requests: u64,
    bytes: u64,
    segments: u64,
}

impl Spend {
    fn of(envelope: &Envelope) -> Spend {
        let figure = |key: &str| {
            envelope
                .budget
                .actual
                .0
                .get(key)
                .and_then(Value::as_u64)
                .unwrap_or(0)
        };
        Spend {
            requests: figure("store_requests"),
            bytes: figure("bytes_scanned"),
            segments: figure("segments_read"),
        }
    }

    fn reported(read: ReadSpend) -> Spend {
        Spend {
            requests: read.store_requests,
            bytes: read.bytes_scanned,
            segments: read.segments_read,
        }
    }

    fn add(&mut self, other: Spend) {
        self.requests = self.requests.saturating_add(other.requests);
        self.bytes = self.bytes.saturating_add(other.bytes);
        self.segments = self.segments.saturating_add(other.segments);
    }

    /// What `call` has left after this spend, or which budget ran out.
    fn left_of(&self, call: &EffectiveBudgets) -> Result<EffectiveBudgets, &'static str> {
        let max_bytes_scanned = match call.max_bytes_scanned {
            ByteLimit::Bounded(max) => match max.saturating_sub(self.bytes) {
                0 => return Err("nothing was left of the call's max_bytes_scanned"),
                left => ByteLimit::Bounded(left),
            },
            ByteLimit::Unlimited => ByteLimit::Unlimited,
        };
        let max_store_requests = match call.max_store_requests {
            RequestLimit::Bounded(max) => match max.saturating_sub(self.requests) {
                0 => return Err("nothing was left of the call's max_store_requests"),
                left => RequestLimit::Bounded(left),
            },
            RequestLimit::Unlimited => RequestLimit::Unlimited,
        };
        let segments = usize::try_from(self.segments).unwrap_or(usize::MAX);
        let max_segments = match call.max_segments.saturating_sub(segments) {
            0 => return Err("nothing was left of the call's max_segments"),
            left => left,
        };
        Ok(EffectiveBudgets {
            max_bytes_scanned,
            max_store_requests,
            max_segments,
        })
    }
}

/// Half of `left`, at least one of each.
fn half(left: &EffectiveBudgets) -> EffectiveBudgets {
    EffectiveBudgets {
        max_bytes_scanned: match left.max_bytes_scanned {
            ByteLimit::Bounded(max) => ByteLimit::Bounded((max / 2).max(1)),
            ByteLimit::Unlimited => ByteLimit::Unlimited,
        },
        max_store_requests: match left.max_store_requests {
            RequestLimit::Bounded(max) => RequestLimit::Bounded((max / 2).max(1)),
            RequestLimit::Unlimited => RequestLimit::Unlimited,
        },
        max_segments: (left.max_segments / 2).max(1),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PhaseStatus {
    Ok,
    Empty,
    Skipped,
    Failed,
}

/// One phase's report, a `phase` row of the answer.
#[derive(Debug)]
struct Phase {
    name: &'static str,
    status: PhaseStatus,
    asked: Map<String, Value>,
    found: Map<String, Value>,
    reasons: Vec<String>,
    spend: Spend,
    /// Whether `spend` holds every read the phase made: false once one failed
    /// without reporting its cost.
    measured: bool,
}

impl Phase {
    fn new(name: &'static str) -> Phase {
        Phase {
            name,
            status: PhaseStatus::Ok,
            asked: Map::new(),
            found: Map::new(),
            reasons: Vec::new(),
            spend: Spend::default(),
            measured: true,
        }
    }

    fn asked(&mut self, key: &str, value: Value) {
        self.asked.insert(key.to_string(), value);
    }

    fn found(&mut self, key: &str, value: Value) {
        self.found.insert(key.to_string(), value);
    }

    fn skipped(mut self, reason: impl Into<String>) -> Phase {
        self.status = PhaseStatus::Skipped;
        self.reasons.push(reason.into());
        self
    }

    fn empty(&mut self, reason: impl Into<String>) {
        self.status = PhaseStatus::Empty;
        self.reasons.push(reason.into());
    }

    fn row(self) -> Row {
        let status = match self.status {
            PhaseStatus::Ok => "ok",
            PhaseStatus::Empty => "empty",
            PhaseStatus::Skipped => "skipped",
            PhaseStatus::Failed => "failed",
        };
        let measured = self.measured;
        let figure = |n: u64| if measured { json!(n) } else { Value::Null };
        let mut value = Map::new();
        value.insert("status".to_string(), json!(status));
        value.insert("asked".to_string(), Value::Object(self.asked));
        value.insert("found".to_string(), Value::Object(self.found));
        value.insert("reasons".to_string(), json!(self.reasons));
        value.insert("store_requests".to_string(), figure(self.spend.requests));
        value.insert("wire_bytes".to_string(), figure(self.spend.bytes));
        value.insert("segments_read".to_string(), figure(self.spend.segments));
        item(self.name, "phase", value)
    }
}

fn item(phase: &str, kind: &str, value: Map<String, Value>) -> Row {
    vec![
        Cell::Str(phase.to_string()),
        Cell::Str(kind.to_string()),
        Cell::Map(value),
    ]
}

/// What the resolve phase hands the later ones.
#[derive(Debug, Default)]
struct Target {
    /// The correlation window. `None` for a trace start without a
    /// `time_range`, and for an alert with no transition in the bound.
    window: Option<TimeRange>,
    service: Option<Service>,
    trace_id: Option<[u8; 16]>,
    /// The alert and its rule, for the exemplar selector.
    alert: Option<Alert>,
    trace_index: TraceIndex,
    /// Set when the start named nothing the later phases could read.
    nothing: Option<String>,
}

/// Whether the tenant's logs index `trace_id`.
#[derive(Debug, Default)]
enum TraceIndex {
    #[default]
    Off,
    On,
    /// The describe did not answer, and why.
    Unknown(String),
}

/// The service the start names.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Service {
    name: String,
    /// The alert label it was read from; `None` for a `service` start.
    label: Option<&'static str>,
}

impl Service {
    /// The names spans and logs are searched by, in order: the value as it
    /// is, then for a `job` of the form `<namespace>/<name>` the name.
    fn forms(&self) -> Vec<&str> {
        let mut forms = vec![self.name.as_str()];
        if self.label == Some(JOB)
            && let Some((_, name)) = self.name.rsplit_once('/')
            && !name.is_empty()
        {
            forms.push(name);
        }
        forms
    }

    fn compared(&self) -> &'static str {
        match self.forms().len() {
            1 => "verbatim",
            _ => "verbatim, then the part after the last slash",
        }
    }
}

/// Say which form of `service` a search matched.
fn matched(phase: &mut Phase, service: &Service, form: &str) {
    phase.found("service_matched", json!(form));
    if form != service.name {
        phase.reasons.push(format!(
            "nothing matched service {:?} verbatim; {form:?}, the part of the {JOB} label after \
             its last slash, matched, and the part before it was not compared",
            service.name
        ));
    }
}

/// What is stored of the alert before the bound of the alerts read.
#[derive(Debug)]
enum Before {
    /// The alerts read already shows the episode's onset.
    NotRead,
    Nothing,
    Last(Transition),
    Unknown(String),
}

#[derive(Debug)]
struct Alert {
    rule_id: String,
    rule: AlertRule,
    labels: BTreeMap<String, String>,
}

/// What the traces phase hands the logs phase.
#[derive(Debug, Default)]
struct FoundTraces {
    ids: Vec<[u8; 16]>,
    /// The earliest span start and the latest span end.
    span_bounds: Option<(i64, i64)>,
    /// Whether spans were left unread, so `span_bounds` may be too narrow.
    cut: bool,
    service: Option<String>,
}

struct Correlation<'a, B> {
    ctx: &'a ToolContext<'a>,
    backend: &'a B,
    call: &'a Call,
    spent: Spend,
    /// Why no later phase may run: a budget or the deadline ran out.
    stopped: Option<String>,
    /// Whether every read that was due ran to its end.
    complete: bool,
    warnings: Vec<String>,
    next_steps: Vec<NextStep>,
    rows_omitted: u64,
    rows: Vec<Row>,
}

impl<B: QueryBackend> Correlation<'_, B> {
    /// The budgets the next read runs under, or why it cannot run.
    fn left(&mut self) -> Result<EffectiveBudgets, String> {
        let left = match &self.stopped {
            Some(reason) => Err(reason.clone()),
            None if self.backend.time_left().is_some_and(|left| left.is_zero()) => {
                Err("no time was left of the call's deadline".to_string())
            }
            None => self
                .spent
                .left_of(&self.ctx.budgets.query)
                .map_err(str::to_string),
        };
        if left.is_err() {
            self.complete = false;
        }
        left
    }

    fn charge(&mut self, phase: &mut Phase, spend: Spend) {
        phase.spend.add(spend);
        self.spent.add(spend);
    }

    /// Take a finished read's spend, coverage and warnings.
    fn took(&mut self, phase: &mut Phase, envelope: &mut Envelope) {
        self.charge(phase, Spend::of(envelope));
        self.complete &= envelope.coverage.complete;
        for warning in envelope.warnings.drain(..) {
            let warning = format!("{}: {warning}", phase.name);
            if !self.warnings.contains(&warning) {
                self.warnings.push(warning);
            }
        }
    }

    /// Charge a failed read what the backend says it spent, or warn that its
    /// cost is missing.
    fn charge_failed(&mut self, phase: &mut Phase) {
        if let Some(spend) = self.backend.last_read_spend() {
            self.charge(phase, Spend::reported(spend));
            return;
        }
        phase.measured = false;
        let what = match phase.status {
            PhaseStatus::Failed => "the",
            _ => "a read of the",
        };
        self.warnings.push(format!(
            "{what} {} phase failed: its cost is not in budget.actual",
            phase.name
        ));
    }

    /// Record a failed read. A budget or deadline failure stops the phases
    /// after this one; any other leaves them to run.
    fn failed(&mut self, phase: &mut Phase, failure: Failure) {
        self.complete = false;
        phase.status = PhaseStatus::Failed;
        phase.reasons.push(failure.message);
        if matches!(
            failure.class,
            FailureClass::BudgetExceeded | FailureClass::Deadline
        ) {
            self.stopped = Some(format!(
                "the {} phase used up the call's budget or deadline",
                phase.name
            ));
        }
        self.charge_failed(phase);
    }

    /// Record a failed exemplar read. One the server's own limit refused
    /// leaves the later phases to run, on what is left of the budget.
    fn exemplars_failed(&mut self, phase: &mut Phase, failed: ExemplarsFailure, apart: &[&str]) {
        let Some(limit) = failed.server_limit else {
            return self.failed(phase, failed.failure);
        };
        self.complete = false;
        phase.status = PhaseStatus::Failed;
        let named = match limit.value {
            Some(value) => format!("{} of {value}", limit.name),
            None => limit.name.to_string(),
        };
        phase.reasons.push(format!(
            "the server's own limit, {named}, refused the exemplar read, so the call goes on \
             without exemplar trace ids: {}",
            failed.failure.message
        ));
        if limit.name == ServerLimit::MAX_EXEMPLARS && !apart.is_empty() {
            phase.reasons.push(format!(
                "the read cannot match {}, so exemplars of other series counted toward that \
                 limit",
                apart.join(", ")
            ));
        }
        self.charge_failed(phase);
    }

    async fn sql(
        &self,
        statement: String,
        window: TimeRange,
        max_rows: usize,
        budgets: &EffectiveBudgets,
    ) -> Result<Envelope, Failure> {
        let request = SqlRequest {
            sql: statement,
            window,
            window_defaulted: false,
            min_tokens: Vec::new(),
            now_ns: self.ctx.now_ns,
            deadline: self.ctx.budgets.deadline,
            row_window: true,
            max_rows: Some(max_rows),
            budgets: Some(RequestBudgets {
                max_bytes_scanned: Some(budgets.max_bytes_scanned),
                max_store_requests: Some(budgets.max_store_requests),
                max_segments: Some(budgets.max_segments),
            }),
        };
        self.backend
            .sql_execute(self.ctx.tenant_hash, &request, self.ctx.now_ns, &[])
            .await
            .map(|draft| draft.envelope)
    }

    async fn resolve(&mut self) -> Result<(Phase, Target), Failure> {
        let mut phase = Phase::new("resolve");
        let mut target = Target {
            window: self.call.time_range,
            ..Target::default()
        };
        match &self.call.start {
            Start::Alert(id) => {
                phase.asked("alert_id", json!(id));
                self.resolve_alert(id, &mut phase, &mut target).await?;
            }
            Start::Trace(id) => {
                phase.asked(TRACE_ID, json!(hex(id)));
                target.trace_id = Some(*id);
            }
            Start::Service(service) => {
                phase.asked("service", json!(service));
                target.service = Some(Service {
                    name: service.clone(),
                    label: None,
                });
            }
        }
        if let Some(range) = self.call.time_range {
            phase.asked("time_range", range_json(range));
        }
        if target.nothing.is_some() {
            return Ok((phase, target));
        }
        target.trace_index = self.trace_index(&mut phase).await;
        phase.found(
            "logs_trace_id_indexed",
            match target.trace_index {
                TraceIndex::On => json!(true),
                TraceIndex::Off => json!(false),
                TraceIndex::Unknown(_) => Value::Null,
            },
        );
        if let Some(window) = target.window {
            phase.found("window", range_json(window));
        }
        if let Some(service) = &target.service {
            phase.found("service", json!(service.name));
            phase.found("service_label", json!(service.label));
            phase.found("service_compared", json!(service.compared()));
        }
        Ok((phase, target))
    }

    /// Ask whether the tenant's logs index `trace_id`. A describe that does
    /// not answer costs the call this fact, not what it resolved. The read
    /// resolves no catalog and is charged nothing, so it takes no budget; it
    /// is still not made for a call with nothing left.
    async fn trace_index(&mut self, phase: &mut Phase) -> TraceIndex {
        let why = match self.left() {
            Err(reason) => reason,
            Ok(_) => match self
                .backend
                .logs_indexed_keys(self.ctx.tenant_hash, self.ctx.now_ns)
                .await
            {
                Ok(indexed) => {
                    if indexed.stale {
                        phase.reasons.push(
                            "the tenant configuration could not be refreshed, so whether logs \
                             index trace_id comes from the last copy this process read"
                                .to_string(),
                        );
                    }
                    return match indexed.keys.iter().any(|key| key == TRACE_ID) {
                        true => TraceIndex::On,
                        false => TraceIndex::Off,
                    };
                }
                Err(failure) => {
                    self.complete = false;
                    self.charge_failed(phase);
                    failure.message
                }
            },
        };
        phase.reasons.push(format!(
            "the logs describe did not answer, so whether logs index trace_id is not known: {why}"
        ));
        TraceIndex::Unknown(why)
    }

    /// The alert's latest transition before `bound_ns`, one record. It runs
    /// under half of what is left, so a long history leaves the later phases
    /// a budget.
    async fn transition_before(&mut self, id: &str, bound_ns: i64, phase: &mut Phase) -> Before {
        if bound_ns <= 0 {
            return Before::Nothing;
        }
        let budgets = match self.left() {
            Ok(left) => half(&left),
            Err(reason) => return Before::Unknown(reason),
        };
        let range = TimeRange {
            start_ns: 0,
            end_ns: bound_ns,
        };
        phase.asked("earlier_transition_read", range_json(range));
        let already = phase.spend.requests;
        let statement =
            transitions_statement(id, " AND \"state\" IN ('pending', 'firing', 'resolved')", 1);
        let before = match self.sql(statement, range, 1, &budgets).await {
            Ok(mut read) => {
                self.took(phase, &mut read);
                match transitions(&read.data).pop() {
                    Some(last) => Before::Last(last),
                    None => Before::Nothing,
                }
            }
            Err(failure) => {
                self.complete = false;
                self.charge_failed(phase);
                Before::Unknown(failure.message)
            }
        };
        phase.found(
            "earlier_transition_requests",
            match phase.measured {
                true => json!(phase.spend.requests - already),
                false => Value::Null,
            },
        );
        before
    }

    async fn resolve_alert(
        &mut self,
        id: &str,
        phase: &mut Phase,
        target: &mut Target,
    ) -> Result<(), Failure> {
        let now_ns = self.ctx.now_ns;
        let bound = self.call.time_range.unwrap_or(TimeRange {
            start_ns: now_ns.saturating_sub(ALERT_LOOKBACK_NS),
            // The read's end is exclusive, and a transition at the call's own
            // instant counts.
            end_ns: now_ns.saturating_add(1),
        });
        phase.asked("alerts_read", range_json(bound));
        let budgets = self.ctx.budgets.query;
        let mut read = self
            .sql(
                transitions_statement(id, "", MAX_TRANSITIONS),
                bound,
                MAX_TRANSITIONS,
                &budgets,
            )
            .await?;
        self.took(phase, &mut read);

        let mut held = transitions(&read.data);
        let read_cut = held.len() >= MAX_TRANSITIONS;
        held.reverse();
        let mut latest = latest_episode(&held);
        let before = match &latest {
            Some(episode) if episode.after_resolved || read_cut => Before::NotRead,
            _ => self.transition_before(id, bound.start_ns, phase).await,
        };
        if let Before::Last(last) = &before
            && last.state != "resolved"
        {
            held.insert(0, last.clone());
            latest = latest_episode(&held);
        }
        let Some(episode) = latest else {
            let bound_text = match self.call.time_range {
                Some(_) => "in time_range",
                None => "in the 24 hours before this call",
            };
            let earlier = match before {
                Before::Last(_) => ", and its latest one before that is resolved".to_string(),
                Before::Unknown(why) => format!("; whether it has one before that: {why}"),
                Before::Nothing | Before::NotRead => ", and none before that".to_string(),
            };
            phase.empty(format!(
                "alert {id} has no pending, firing or resolved transition {bound_text}{earlier}"
            ));
            target.window = None;
            target.nothing = Some(format!("no transition of the alert was found {bound_text}"));
            self.next_steps.push(step(
                TOOL,
                "pass a time_range that covers the alert's transitions, or start from a service",
            ));
            return Ok(());
        };
        let late = late_start(&episode, &before, read_cut);

        let open_end = now_ns.min(self.call.time_range.map_or(now_ns, |range| range.end_ns));
        let end_ns = episode.end_ns.unwrap_or(open_end).max(episode.start_ns);
        let (window, cut) = episode_window(episode.start_ns, end_ns);
        phase.found("rule_id", json!(episode.rule_id));
        phase.found("labels", json!(episode.labels));
        phase.found("transitions", json!(episode.transitions));
        phase.found("episode_start_ns", json!(episode.start_ns.to_string()));
        phase.found(
            "episode_end_ns",
            episode
                .end_ns
                .map_or(Value::Null, |end| json!(end.to_string())),
        );
        phase.found("window_cut", json!(cut));
        if cut {
            let warning = "the episode's window is over 6 hours and was cut to its first 6 hours";
            phase.reasons.push(warning.to_string());
            self.warnings.push(warning.to_string());
        }
        if episode.end_ns.is_none() {
            phase.reasons.push(
                "the episode has no resolved transition in the alerts read, so it ends where \
                 the read does"
                    .to_string(),
            );
        }
        phase.found("onset_seen", json!(late.is_none()));
        if let Some(why) = late {
            phase
                .reasons
                .push(format!("the window may start after the onset: {why}"));
        }
        target.window = Some(window);
        target.service = service_of(&episode.labels);
        if target.service.is_none() {
            phase.reasons.push(format!(
                "the alert carries none of the labels {}, so it names no service",
                SERVICE_LABELS.join(", ")
            ));
        }
        target.alert = Some(Alert {
            rule: self
                .backend
                .alert_rule(self.ctx.tenant_hash, &episode.rule_id),
            rule_id: episode.rule_id,
            labels: episode.labels,
        });
        Ok(())
    }

    async fn exemplars(&mut self, target: &Target) -> (Phase, Vec<[u8; 16]>) {
        let mut phase = Phase::new("exemplars");
        if let Some(reason) = &target.nothing {
            return (phase.skipped(reason.clone()), Vec::new());
        }
        let (Some(alert), Some(window)) = (&target.alert, target.window) else {
            return (
                phase.skipped("only an alert_id start names the metrics to read exemplars for"),
                Vec::new(),
            );
        };
        let selector = match selector(alert) {
            Ok(selector) => selector,
            Err(reason) => return (phase.skipped(reason), Vec::new()),
        };
        phase.reasons.extend(selector.unused.iter().cloned());
        phase.asked("selector", json!(selector.query));
        if !selector.kept_apart.is_empty() {
            phase.asked("series_labels", json!(selector.kept_apart));
        }
        phase.asked("window", range_json(window));
        let budgets = match self.left() {
            Ok(budgets) => budgets,
            Err(reason) => return (phase.skipped(reason), Vec::new()),
        };
        if window.start_ns >= window.end_ns {
            phase.empty("the window is empty");
            return (phase, Vec::new());
        }
        // The exemplar range is inclusive at both ends, the window is not.
        let request = AnyJson(json!({
            "query": selector.query,
            "start_ns": window.start_ns,
            "end_ns": window.end_ns - 1,
        }));
        let mut read = match self
            .backend
            .exemplars(self.ctx.tenant_hash, &request, &budgets)
            .await
        {
            Ok(read) => read,
            Err(failed) => {
                let apart: Vec<&str> = selector.kept_apart.keys().map(String::as_str).collect();
                self.exemplars_failed(&mut phase, failed, &apart);
                return (phase, Vec::new());
            }
        };
        self.took(&mut phase, &mut read);
        let seen = trace_ids(&read.data, &selector.kept_apart);
        phase.found("series", json!(seen.series));
        phase.found("exemplars", json!(seen.exemplars));
        phase.found("distinct_trace_ids", json!(seen.ids.len()));
        let mut ids = seen.ids;
        if ids.len() > self.call.max_traces {
            phase.reasons.push(format!(
                "kept the newest {} of {} trace ids (max_traces)",
                self.call.max_traces,
                ids.len()
            ));
            ids.truncate(self.call.max_traces);
        }
        phase.found("trace_ids", hex_list(&ids));
        if ids.is_empty() {
            phase.empty("no exemplar with a trace id matches the selector in the window");
        }
        (phase, ids)
    }

    async fn traces(
        &mut self,
        target: &Target,
        exemplar_ids: Vec<[u8; 16]>,
    ) -> (Phase, FoundTraces) {
        let mut phase = Phase::new("traces");
        if let Some(reason) = &target.nothing {
            return (phase.skipped(reason.clone()), FoundTraces::default());
        }
        let ids = match target.trace_id {
            Some(id) => vec![id],
            None => exemplar_ids,
        };
        if ids.is_empty() {
            return self.search_traces(phase, target).await;
        }
        phase.asked("mode", json!("lookup"));
        phase.asked("trace_ids", hex_list(&ids));
        if let Some(window) = target.window {
            phase.asked("window", range_json(window));
        }
        let mut found = FoundTraces {
            ids: ids.clone(),
            ..FoundTraces::default()
        };
        let max_rows = self.ctx.budgets.max_rows as usize;
        let (mut kept, mut omitted) = (0usize, 0u64);
        let mut per_trace = Vec::with_capacity(ids.len());
        let mut unread = 0usize;
        for (index, id) in ids.iter().enumerate() {
            let budgets = match self.left() {
                Ok(budgets) => budgets,
                Err(reason) => {
                    unread = ids.len() - index;
                    phase.reasons.push(format!(
                        "{unread} of {} trace ids were not looked up: {reason}",
                        ids.len()
                    ));
                    if index == 0 {
                        phase.status = PhaseStatus::Skipped;
                    }
                    break;
                }
            };
            let request = TraceLookupRequest {
                trace_id: *id,
                window: target.window,
                budgets: Some(budgets),
            };
            let mut read = match self
                .backend
                .trace_lookup(self.ctx.tenant_hash, &request)
                .await
            {
                Ok(read) => read,
                Err(failure) => {
                    self.failed(&mut phase, failure);
                    unread = ids.len() - index;
                    break;
                }
            };
            self.took(&mut phase, &mut read);
            found.cut |= read.presentation.row_cap_hit;
            let spans = objects(&read.data);
            let mut trace = Map::new();
            trace.insert(TRACE_ID.to_string(), json!(hex(id)));
            trace.insert("spans".to_string(), json!(spans.len()));
            trace.insert(
                "row_cap_hit".to_string(),
                json!(read.presentation.row_cap_hit),
            );
            per_trace.push(Value::Object(trace));
            for span in spans {
                if let (Some(start), Some(end)) = (int(&span, "start_ts"), int(&span, "end_ts")) {
                    let bounds = found.span_bounds.get_or_insert((start, end));
                    bounds.0 = bounds.0.min(start);
                    bounds.1 = bounds.1.max(end);
                }
                if found.service.is_none() {
                    found.service = text(&span, "service_name");
                }
                if kept < max_rows {
                    kept += 1;
                    self.rows.push(item("traces", "span", span));
                } else {
                    omitted += 1;
                }
            }
        }
        phase.found("traces", Value::Array(per_trace));
        phase.found("spans", json!(kept as u64 + omitted));
        found.cut |= omitted > 0;
        if omitted > 0 {
            self.rows_omitted += omitted;
            phase.reasons.push(format!(
                "at least {omitted} spans were left out by max_rows {max_rows}"
            ));
            let raise = raise_step("max_rows", max_rows, MAX_ROWS_CEILING);
            self.next_steps.push(step(
                "ravel_get_trace",
                &format!(
                    "spans were left out by max_rows; read one trace with ravel_get_trace{raise}"
                ),
            ));
        }
        if kept == 0 && unread == 0 {
            phase.empty(match target.window {
                Some(_) => "no span with these trace ids starts in the window",
                None => "no stored span has this trace id",
            });
        }
        (phase, found)
    }

    async fn search_traces(&mut self, mut phase: Phase, target: &Target) -> (Phase, FoundTraces) {
        phase.asked("mode", json!("search"));
        let mut found = FoundTraces::default();
        let (Some(service), Some(window)) = (&target.service, target.window) else {
            return (
                phase.skipped("there is no trace id to look up and no service to search spans by"),
                found,
            );
        };
        phase.asked("window", range_json(window));
        phase.asked("order", json!("errors first, then longest span"));
        let max_traces = self.call.max_traces;
        // The row past the cap says that more traces match.
        let limit = max_traces + 1;
        let mut asked = Vec::new();
        for form in service.forms() {
            let budgets = match self.left() {
                Ok(budgets) => budgets,
                Err(reason) if asked.is_empty() => return (phase.skipped(reason), found),
                Err(reason) => {
                    phase
                        .reasons
                        .push(format!("service {form:?} was not searched: {reason}"));
                    break;
                }
            };
            asked.push(form);
            phase.asked("services", json!(asked));
            let statement = format!(
                "SELECT \"trace_id\", MAX(CASE WHEN \"status_code\" = 2 THEN 1 ELSE 0 END) AS \
                 \"errored\", MAX(\"duration_ns\") AS \"longest_ns\", COUNT(*) AS \"spans\" \
                 FROM spans WHERE \"service_name\" = {} GROUP BY \"trace_id\" \
                 ORDER BY \"errored\" DESC, \"longest_ns\" DESC, \"trace_id\" LIMIT {limit}",
                render_literal(&Literal::Text(form.to_string()))
            );
            let mut read = match self.sql(statement, window, limit, &budgets).await {
                Ok(read) => read,
                Err(failure) => {
                    self.failed(&mut phase, failure);
                    return (phase, found);
                }
            };
            self.took(&mut phase, &mut read);
            let mut traces = objects(&read.data);
            let cut = traces.len() > max_traces;
            traces.truncate(max_traces);
            for trace in traces {
                if let Some(id) = text(&trace, TRACE_ID).and_then(|raw| parse_trace_id(&raw).ok()) {
                    found.ids.push(id);
                }
                self.rows.push(item("traces", "trace", trace));
            }
            if cut {
                self.traces_cut(&mut phase);
            }
            if !found.ids.is_empty() {
                matched(&mut phase, service, form);
                found.service = Some(form.to_string());
                break;
            }
        }
        phase.found("trace_ids", hex_list(&found.ids));
        if found.ids.is_empty() {
            phase.empty("the service has no span in the window");
        } else {
            self.next_steps.push(step(
                "ravel_get_trace",
                "the traces came from a search, which returns no spans; read one with \
                 ravel_get_trace and its trace_id",
            ));
        }
        (phase, found)
    }

    /// Say that a search matched more than `max_traces` traces. The search
    /// asks for one row past the cap, so how many more is not known.
    fn traces_cut(&mut self, phase: &mut Phase) {
        let max_traces = self.call.max_traces;
        self.rows_omitted += 1;
        phase.reasons.push(format!(
            "more traces match than max_traces {max_traces}; those with an error, then the \
             longest, are returned"
        ));
        let raise = raise_step("max_traces", max_traces, MAX_TRACES_CEILING);
        self.next_steps.push(step(
            "ravel_query_sql",
            &format!(
                "more traces match than max_traces; list them from the spans table with \
                 ravel_query_sql over the traces phase's window{raise}"
            ),
        ));
    }

    /// Read the logs of `condition` in `window` into the answer. `None` when
    /// the read failed, which `phase` then says.
    async fn read_logs(
        &mut self,
        phase: &mut Phase,
        condition: &str,
        window: TimeRange,
        budgets: &EffectiveBudgets,
    ) -> Option<usize> {
        let max_logs = self.call.max_logs;
        let statement =
            format!("SELECT * FROM logs WHERE {condition} ORDER BY \"ts\", \"observed_ts\"");
        let mut read = match self.sql(statement, window, max_logs, budgets).await {
            Ok(read) => read,
            Err(failure) => {
                self.failed(phase, failure);
                return None;
            }
        };
        self.took(phase, &mut read);
        let mut logs = objects(&read.data);
        let omitted = logs.len().saturating_sub(max_logs) as u64;
        logs.truncate(max_logs);
        phase.found("logs", json!(logs.len()));
        if omitted > 0 {
            self.rows_omitted += omitted;
            phase.reasons.push(format!(
                "more logs match than max_logs {max_logs}; the earliest are returned"
            ));
            let raise = raise_step("max_logs", max_logs, MAX_ROWS_CEILING);
            self.next_steps.push(step(
                "ravel_search_logs",
                &format!(
                    "more logs match than max_logs; page through them with ravel_search_logs \
                     over the logs phase's window{raise}"
                ),
            ));
        }
        let kept = logs.len();
        self.rows
            .extend(logs.into_iter().map(|log| item("logs", "log", log)));
        Some(kept)
    }

    /// The logs of the service in `window`, for a tenant whose logs are not
    /// known to index `trace_id`.
    async fn logs_by_service(
        &mut self,
        mut phase: Phase,
        target: &Target,
        found: &FoundTraces,
        window: TimeRange,
    ) -> Phase {
        // A span's own service name settles which form of the alert's label
        // is the stored one.
        let forms: Vec<&str> = match (&target.service, &found.service) {
            (Some(service), Some(stored)) if service.forms().contains(&stored.as_str()) => {
                vec![stored]
            }
            (Some(service), _) => service.forms(),
            (None, Some(stored)) => vec![stored],
            (None, None) => return phase.skipped("there is no service to read logs by"),
        };
        let mut asked = Vec::new();
        for form in forms {
            let budgets = match self.left() {
                Ok(budgets) => budgets,
                Err(reason) if asked.is_empty() => return phase.skipped(reason),
                Err(reason) => {
                    phase
                        .reasons
                        .push(format!("service {form:?} was not searched: {reason}"));
                    break;
                }
            };
            asked.push(form);
            phase.asked("services", json!(asked));
            let condition = format!(
                "attrs['service.name'] = {}",
                render_literal(&Literal::Text(form.to_string()))
            );
            match self
                .read_logs(&mut phase, &condition, window, &budgets)
                .await
            {
                None => return phase,
                Some(0) => {}
                Some(_) => {
                    match &target.service {
                        Some(service) => matched(&mut phase, service, form),
                        None => phase.found("service_matched", json!(form)),
                    }
                    return phase;
                }
            }
        }
        phase.empty("no log record matches in the window");
        phase
    }

    async fn logs(&mut self, target: &Target, found: &FoundTraces) -> (Phase, Option<TimeRange>) {
        let mut phase = Phase::new("logs");
        if let Some(reason) = &target.nothing {
            return (phase.skipped(reason.clone()), None);
        }
        if let Some(reason) = self.stopped.clone() {
            return (phase.skipped(reason), None);
        }
        let from_spans = found.span_bounds.map(|(start, end)| TimeRange {
            start_ns: start.saturating_sub(TRACE_LOGS_PAD_NS),
            end_ns: end.saturating_add(TRACE_LOGS_PAD_NS),
        });
        let Some(window) = target.window.or(from_spans) else {
            return (
                phase.skipped(
                    "no span was found for the trace id and the call has no time_range, so \
                     there is no window to read logs in",
                ),
                None,
            );
        };
        if target.window.is_none() && found.cut {
            phase.reasons.push(
                "the span list was cut, so this window, taken from the spans read, may be short"
                    .to_string(),
            );
            self.next_steps.push(step(
                TOOL,
                "the logs window came from a cut span list; pass time_range to set it, or raise \
                 max_rows",
            ));
        }
        phase.asked("window", range_json(window));
        let unindexed = match &target.trace_index {
            TraceIndex::On => None,
            TraceIndex::Off => Some(
                "logs do not index trace_id for this tenant (index_trace_id is off), so logs are \
                 read by window and service, not by trace id"
                    .to_string(),
            ),
            TraceIndex::Unknown(why) => Some(format!(
                "whether logs index trace_id is not known, so logs are read by window and \
                 service, not by trace id: {why}"
            )),
        };
        if let Some(reason) = unindexed {
            phase.asked("mode", json!("service"));
            phase.reasons.push(reason.clone());
            self.warnings.push(reason);
            let phase = self.logs_by_service(phase, target, found, window).await;
            return (phase, Some(window));
        }
        phase.asked("mode", json!("trace_ids"));
        if found.ids.is_empty() {
            self.next_steps.push(step(
                "ravel_search_logs",
                "no trace id was found to read logs by; search the window's logs with \
                 ravel_search_logs",
            ));
            return (
                phase.skipped("no trace id was found to read logs by"),
                Some(window),
            );
        }
        phase.asked("trace_ids", hex_list(&found.ids));
        let budgets = match self.left() {
            Ok(budgets) => budgets,
            Err(reason) => return (phase.skipped(reason), Some(window)),
        };
        let condition = logs_by_trace_ids(&found.ids);
        let kept = self
            .read_logs(&mut phase, &condition, window, &budgets)
            .await;
        if kept == Some(0) {
            phase.empty("no log record matches in the window");
        }
        (phase, Some(window))
    }

    fn finish(self, phases: [Phase; 4], window: Option<TimeRange>) -> Envelope {
        let mut rows: Vec<Row> = phases.into_iter().map(Phase::row).collect();
        rows.extend(self.rows);
        let produced = rows.len() as u64 + self.rows_omitted;
        let mut envelope = Envelope {
            data: Data {
                columns: [("phase", "string"), ("kind", "string"), ("value", "json")]
                    .iter()
                    .map(|(name, kind)| Column {
                        name: (*name).to_string(),
                        r#type: (*kind).to_string(),
                    })
                    .collect(),
                row_count: produced,
                rows,
            },
            warnings: self.warnings,
            next_steps: self.next_steps,
            budget: Budget {
                effective: AnyJson(budget_ceilings(self.ctx)),
                actual: AnyJson(json!({
                    "bytes_scanned": self.spent.bytes,
                    "store_requests": self.spent.requests,
                    "segments_read": self.spent.segments,
                })),
                estimate: AnyJson(Value::Null),
                estimate_is_upper_envelope: false,
            },
            ..Envelope::default()
        };
        envelope.scope.signal = "mixed".to_string();
        envelope.scope.table = "correlation".to_string();
        envelope.scope.time_range = window.map(|window| crate::envelope::TimeRange {
            start_ns: window.start_ns.to_string(),
            end_ns: window.end_ns.to_string(),
        });
        envelope.presentation.max_rows = self.ctx.budgets.max_rows;
        envelope.coverage.complete = self.complete;
        envelope.coverage.partial = !self.complete;
        envelope.accuracy.exact = true;

        let cap = self.ctx.budgets.max_response_bytes;
        let fitted = envelope.clone().fit_row_capped(cap, self.rows_omitted);
        let fitted = if fitted.presentation.bytes_cap_hit && fitted.failure.is_none() {
            let fewer = "the response byte cap cut this answer; lower max_logs or max_traces";
            let ceiling = self.ctx.budgets.max_response_bytes_ceiling;
            let next = if fitted.presentation.effective_max_response_bytes < ceiling {
                step(
                    "raise_max_response_bytes",
                    &format!("{fewer}, or raise max_response_bytes (ceiling {ceiling})"),
                )
            } else {
                step("lower_max_logs", fewer)
            };
            envelope.next_steps.insert(0, next);
            envelope.fit_row_capped(cap, self.rows_omitted)
        } else {
            fitted
        };
        fitted.finish(false)
    }
}

/// The condition of the logs statement for `ids`: a literal list, never a
/// subquery or a join.
fn logs_by_trace_ids(ids: &[[u8; 16]]) -> String {
    let literals: Vec<String> = ids
        .iter()
        .map(|id| render_literal(&Literal::Bytes(id.to_vec())))
        .collect();
    format!("\"trace_id\" IN ({})", literals.join(", "))
}

/// The read of `id`'s transitions, newest first. `filter` is appended to the
/// `WHERE` clause.
fn transitions_statement(id: &str, filter: &str, limit: usize) -> String {
    format!(
        "SELECT \"ts_ns\", \"rule_id\", \"state\", \"attrs\" FROM alerts \
         WHERE \"alert_id\" = {}{filter} ORDER BY \"ts_ns\" DESC, \"writer_epoch\" DESC, \
         \"writer_seq\" DESC, \"writer_id\" DESC LIMIT {limit}",
        render_literal(&Literal::Text(id.to_string()))
    )
}

/// One stored transition of the alert.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Transition {
    ts_ns: i64,
    state: String,
    rule_id: String,
    labels: BTreeMap<String, String>,
}

/// One run of an alert from its first pending or firing transition to its
/// resolved one.
#[derive(Debug, PartialEq, Eq)]
struct Episode {
    start_ns: i64,
    /// `None` while no resolved transition closed it.
    end_ns: Option<i64>,
    /// Whether a resolved transition is right before the first one.
    after_resolved: bool,
    /// Whether the first transition is itself a resolved one.
    opener_missing: bool,
    transitions: usize,
    rule_id: String,
    labels: BTreeMap<String, String>,
}

fn transitions(data: &Data) -> Vec<Transition> {
    objects(data)
        .iter()
        .filter_map(|row| {
            let labels = row
                .get("attrs")
                .and_then(Value::as_object)
                .into_iter()
                .flatten()
                .filter_map(|(key, value)| {
                    let name = key.strip_prefix(LABEL_PREFIX)?;
                    Some((name.to_string(), value.as_str()?.to_string()))
                })
                .collect();
            Some(Transition {
                ts_ns: int(row, "ts_ns")?,
                state: text(row, "state")?,
                rule_id: text(row, "rule_id")?,
                labels,
            })
        })
        .collect()
}

/// The last episode in `transitions`, oldest first.
fn latest_episode(transitions: &[Transition]) -> Option<Episode> {
    let mut latest: Option<Episode> = None;
    for transition in transitions {
        let resolved = match transition.state.as_str() {
            "pending" | "firing" => false,
            "resolved" => true,
            // A suppressed record is about a notification, not the alert.
            _ => continue,
        };
        let end_ns = resolved.then_some(transition.ts_ns);
        match &mut latest {
            Some(open) if open.end_ns.is_none() => {
                open.end_ns = end_ns;
                open.transitions += 1;
                open.rule_id.clone_from(&transition.rule_id);
                open.labels.clone_from(&transition.labels);
            }
            closed => {
                let after_resolved = closed.is_some();
                latest = Some(Episode {
                    start_ns: transition.ts_ns,
                    end_ns,
                    after_resolved,
                    opener_missing: resolved,
                    transitions: 1,
                    rule_id: transition.rule_id.clone(),
                    labels: transition.labels.clone(),
                });
            }
        }
    }
    latest
}

/// Why the episode may have begun before its first transition here, or `None`
/// when that one is known to be the onset: it follows a resolved one, or
/// nothing is stored before it.
fn late_start(episode: &Episode, before: &Before, read_cut: bool) -> Option<String> {
    if episode.opener_missing {
        return Some("the alerts read holds only the episode's resolved transition".to_string());
    }
    if episode.after_resolved {
        return None;
    }
    match before {
        Before::Last(last) if last.state == "resolved" => None,
        Before::Last(last) => Some(format!(
            "the alert was already {} before the alerts read, and only its latest transition \
             there was read",
            last.state
        )),
        Before::Nothing => None,
        Before::NotRead if read_cut => Some(format!(
            "the alerts read stopped at {MAX_TRANSITIONS} transitions"
        )),
        Before::NotRead => Some("no transition before the alerts read was read".to_string()),
        Before::Unknown(why) => Some(format!(
            "the transition before the alerts read is not known: {why}"
        )),
    }
}

/// The correlation window of an episode, and whether it was cut. The cut
/// keeps the start: what happened around the onset explains the alert.
fn episode_window(start_ns: i64, end_ns: i64) -> (TimeRange, bool) {
    let window = TimeRange {
        start_ns: start_ns.saturating_sub(ONSET_PAD_NS),
        end_ns,
    };
    let limit = window.start_ns.saturating_add(MAX_WINDOW_NS);
    if window.end_ns <= limit {
        return (window, false);
    }
    (
        TimeRange {
            end_ns: limit,
            ..window
        },
        true,
    )
}

fn service_of(labels: &BTreeMap<String, String>) -> Option<Service> {
    SERVICE_LABELS.iter().find_map(|label| {
        let name = labels.get(*label).filter(|value| !value.is_empty())?;
        Some(Service {
            name: name.clone(),
            label: Some(label),
        })
    })
}

/// The exemplar read's query, and the labels it cannot state.
#[derive(Debug, PartialEq, Eq)]
struct Selector {
    query: String,
    /// Labels whose names are not PromQL identifiers, such as
    /// `service.name`. They are matched against the returned series instead.
    kept_apart: BTreeMap<String, String>,
    /// What of the rule's query the selector leaves out.
    unused: Vec<String>,
}

/// The selector for the series that raised `alert`: its labels without those
/// the rule adds, for each metric the rule reads. `Err` says why there is
/// none.
fn selector(alert: &Alert) -> Result<Selector, String> {
    let rule_id = &alert.rule_id;
    let (metric_names, unnamed, narrowed, added) = match &alert.rule {
        AlertRule::Promql {
            metric_names,
            unnamed_selectors,
            matched_selectors,
            label_names,
        } => (
            metric_names,
            unnamed_selectors,
            matched_selectors,
            label_names,
        ),
        AlertRule::Sql => {
            return Err(format!(
                "rule {rule_id} is a SQL rule, which names no metric to read exemplars for"
            ));
        }
        AlertRule::Scalar => {
            return Err(format!(
                "rule {rule_id} evaluates to a scalar, which has no series to read exemplars for"
            ));
        }
        AlertRule::NotLoaded => {
            return Err(format!(
                "rule {rule_id} is not among the alert rules this server loaded, so its metrics \
                 are not known"
            ));
        }
        AlertRule::NotServed => {
            return Err(format!(
                "this server does not give its MCP route the alert rules, so the metrics of \
                 rule {rule_id} are not known"
            ));
        }
        AlertRule::Unparsed => {
            return Err(format!(
                "the query of rule {rule_id} could not be read, so its metrics are not known"
            ));
        }
    };
    let mut matchers = Vec::new();
    let mut kept_apart = BTreeMap::new();
    for (name, value) in &alert.labels {
        if added.contains(name) || name == METRIC_NAME {
            continue;
        }
        if is_promql_label(name) {
            matchers.push(format!("{name}={}", promql_string(value)));
        } else {
            kept_apart.insert(name.clone(), value.clone());
        }
    }
    let terms: Vec<String> = metric_names
        .iter()
        .map(|metric| {
            let mut all = vec![format!("{METRIC_NAME}={}", promql_string(metric))];
            all.extend(matchers.iter().cloned());
            format!("{{{}}}", all.join(","))
        })
        .collect();
    if terms.is_empty() {
        let listed = match unnamed.is_empty() {
            true => String::new(),
            false => format!(": {}", unnamed.join(", ")),
        };
        return Err(format!(
            "the query of rule {rule_id} names no metric literally to read exemplars for{listed}"
        ));
    }
    let mut unused = Vec::new();
    if !unnamed.is_empty() {
        unused.push(format!(
            "no exemplar was read for these selectors of rule {rule_id}, which name no metric \
             literally: {}",
            unnamed.join(", ")
        ));
    }
    if !narrowed.is_empty() {
        unused.push(format!(
            "the matchers of rule {rule_id} were not applied, so exemplars of series the rule \
             does not read can be here: {}",
            narrowed.join(", ")
        ));
    }
    Ok(Selector {
        query: terms.join(" or "),
        kept_apart,
        unused,
    })
}

fn is_promql_label(name: &str) -> bool {
    let mut bytes = name.bytes();
    bytes
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn promql_string(raw: &str) -> String {
    let escaped = raw
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n");
    format!("\"{escaped}\"")
}

/// The trace ids of an exemplar answer.
#[derive(Debug, Default)]
struct SeenExemplars {
    series: usize,
    exemplars: usize,
    /// Distinct, newest exemplar first.
    ids: Vec<[u8; 16]>,
}

/// Read the trace ids off the exemplars of every series that carries
/// `required`. Exemplars at one instant order by id.
fn trace_ids(data: &Data, required: &BTreeMap<String, String>) -> SeenExemplars {
    let mut seen = SeenExemplars::default();
    let mut stamped: Vec<(f64, [u8; 16])> = Vec::new();
    for row in &data.rows {
        let Some(Cell::Map(series)) = row.first() else {
            continue;
        };
        let labels = series.get("seriesLabels");
        let carries = |(name, value): (&String, &String)| {
            labels
                .and_then(|labels| labels.get(name))
                .and_then(Value::as_str)
                == Some(value.as_str())
        };
        if !required.iter().all(carries) {
            continue;
        }
        seen.series += 1;
        for exemplar in series
            .get("exemplars")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            seen.exemplars += 1;
            let id = exemplar
                .pointer("/labels/trace_id")
                .and_then(Value::as_str)
                .and_then(|raw| parse_trace_id(raw).ok());
            let at = exemplar.get("timestamp").and_then(Value::as_f64);
            if let (Some(id), Some(at)) = (id, at) {
                stamped.push((at, id));
            }
        }
    }
    stamped.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
    for (_, id) in stamped {
        if !seen.ids.contains(&id) {
            seen.ids.push(id);
        }
    }
    seen
}

/// Each row as an object keyed by column name, nulls left out.
fn objects(data: &Data) -> Vec<Map<String, Value>> {
    data.rows
        .iter()
        .map(|row| {
            data.columns
                .iter()
                .zip(row)
                .filter(|(_, cell)| !matches!(cell, Cell::Null))
                .map(|(column, cell)| (column.name.clone(), cell.to_value()))
                .collect()
        })
        .collect()
}

/// An integer cell, which [`Cell::to_value`] writes as a decimal string.
fn int(row: &Map<String, Value>, key: &str) -> Option<i64> {
    row.get(key)?.as_str()?.parse().ok()
}

fn text(row: &Map<String, Value>, key: &str) -> Option<String> {
    row.get(key)?.as_str().map(str::to_string)
}

fn range_json(range: TimeRange) -> Value {
    json!({
        "start_ns": range.start_ns.to_string(),
        "end_ns": range.end_ns.to_string(),
    })
}

fn hex(id: &[u8; 16]) -> String {
    id.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn hex_list(ids: &[[u8; 16]]) -> Value {
    Value::Array(ids.iter().map(|id| json!(hex(id))).collect())
}

fn step(action: &str, detail: &str) -> NextStep {
    NextStep {
        action: action.to_string(),
        detail: detail.to_string(),
    }
}

/// The end of a cap's step: raising the cap, unless it is at its ceiling.
fn raise_step(cap: &str, value: usize, ceiling: u32) -> String {
    if value >= ceiling as usize {
        return String::new();
    }
    format!(", or raise {cap} (ceiling {ceiling})")
}

fn invalid(message: String) -> Failure {
    Failure {
        class: FailureClass::InvalidArgument,
        message,
        counter: None,
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::super::tests::{Stub, block_on, test_context};
    use super::*;
    use crate::cursor::{CURSOR_KEY_LEN, CursorKey};
    use crate::draft::Draft;
    use crate::envelope::Status;
    use crate::service::LogsIndexedKeys;
    use ravel_types::Signal;

    const ALERT: &str = "00112233445566778899aabbccddeeff";
    const RULE: &str = "HighLatency";
    const ONE: [u8; 16] = [0x11; 16];
    const TWO: [u8; 16] = [0x22; 16];
    /// `test_context`'s clock.
    const NOW_NS: i64 = 3 * HOUR_NS;

    fn key() -> CursorKey {
        CursorKey::from_process_secret([0x52u8; CURSOR_KEY_LEN])
    }

    fn labels(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(name, value)| ((*name).to_string(), (*value).to_string()))
            .collect()
    }

    fn transition(minute: i64, state: &str) -> Transition {
        Transition {
            ts_ns: minute * MINUTE_NS,
            state: state.to_string(),
            rule_id: RULE.to_string(),
            labels: labels(&[("service.name", "checkout")]),
        }
    }

    fn spent(mut envelope: Envelope, requests: u64) -> Envelope {
        envelope.budget.actual = AnyJson(json!({
            "store_requests": requests, "bytes_scanned": requests * 100, "segments_read": 1,
        }));
        envelope.coverage.complete = true;
        envelope
    }

    fn table(columns: &[&str], rows: Vec<Row>, requests: u64) -> Envelope {
        let mut envelope = Envelope::default();
        envelope.data.columns = columns
            .iter()
            .map(|name| Column {
                name: (*name).to_string(),
                r#type: "test".to_string(),
            })
            .collect();
        envelope.data.row_count = rows.len() as u64;
        envelope.data.rows = rows;
        spent(envelope, requests)
    }

    fn draft(envelope: Envelope) -> Draft {
        Draft::new(
            envelope,
            Ok(Signal::Logs),
            Vec::new(),
            Vec::new(),
            Some(2),
            None,
            NOW_NS,
        )
    }

    /// The alerts read's answer: `(minute, state)` pairs, newest first, each
    /// carrying a series label and the rule's own `severity`.
    fn alerts(rows: &[(i64, &str)]) -> Draft {
        let rows = rows
            .iter()
            .map(|(minute, state)| {
                let Value::Object(attrs) = json!({
                    "label.service.name": "checkout",
                    "label.route": "/pay",
                    "label.severity": "page",
                    "summary": "not a label",
                }) else {
                    panic!("an object");
                };
                vec![
                    Cell::Int(i128::from(minute * MINUTE_NS)),
                    Cell::Str(RULE.to_string()),
                    Cell::Str((*state).to_string()),
                    Cell::Map(attrs),
                ]
            })
            .collect();
        draft(table(&["ts_ns", "rule_id", "state", "attrs"], rows, 3))
    }

    fn exemplar_series(service: &str, ids: &[([u8; 16], f64)]) -> Row {
        let exemplars: Vec<Value> = ids
            .iter()
            .map(|(id, at)| json!({"labels": {"trace_id": hex(id)}, "value": "1", "timestamp": at}))
            .collect();
        let Value::Object(series) = json!({
            "seriesLabels": {"__name__": "latency", "service.name": service},
            "exemplars": exemplars,
        }) else {
            panic!("an object");
        };
        vec![Cell::Map(series)]
    }

    fn spans(rows: &[(i64, i64)]) -> Envelope {
        let rows = rows
            .iter()
            .map(|(start, end)| {
                vec![
                    Cell::Int(i128::from(*start)),
                    Cell::Int(i128::from(*end)),
                    Cell::Str("checkout".to_string()),
                    Cell::Null,
                ]
            })
            .collect();
        table(
            &["start_ts", "end_ts", "service_name", "status_message"],
            rows,
            2,
        )
    }

    fn logs(count: usize) -> Draft {
        let rows = (0..count)
            .map(|n| vec![Cell::Str(format!("line {n}"))])
            .collect();
        draft(table(&["body"], rows, 1))
    }

    fn promql_rule() -> AlertRule {
        AlertRule::Promql {
            metric_names: vec!["latency".to_string()],
            unnamed_selectors: Vec::new(),
            matched_selectors: Vec::new(),
            label_names: vec!["severity".to_string()],
        }
    }

    fn stub(indexed: bool) -> Stub {
        let stub = Stub {
            rules: [(RULE.to_string(), promql_rule())].into(),
            ..Stub::default()
        };
        let keys = indexed.then(|| TRACE_ID.to_string()).into_iter().collect();
        stub.indexed_keys
            .borrow_mut()
            .push_back(Ok(LogsIndexedKeys { keys, stale: false }));
        stub
    }

    fn call(args: Value, stub: &Stub) -> Envelope {
        let key = key();
        block_on(run(args, &test_context(&key), stub))
    }

    fn phase(envelope: &Envelope, name: &str) -> Map<String, Value> {
        let mut rows = envelope.data.rows.iter().filter(|row| {
            row[0] == Cell::Str(name.to_string()) && row[1] == Cell::Str("phase".to_string())
        });
        let Some(Cell::Map(value)) = rows.next().map(|row| &row[2]) else {
            panic!("no {name} phase row");
        };
        assert!(rows.next().is_none(), "one {name} phase row");
        value.clone()
    }

    fn kinds(envelope: &Envelope, kind: &str) -> usize {
        envelope
            .data
            .rows
            .iter()
            .filter(|row| row[1] == Cell::Str(kind.to_string()))
            .count()
    }

    fn reasons(phase: &Map<String, Value>) -> String {
        phase["reasons"].to_string()
    }

    /// FLIP: an episode that swallowed the resolved transition before it, or
    /// one opened only by `firing`, starts at minute 0 or 61.
    #[test]
    fn the_latest_episode_starts_after_the_previous_resolved_transition() {
        let all = [
            transition(0, "pending"),
            transition(1, "firing"),
            transition(10, "resolved"),
            transition(60, "pending"),
            transition(61, "firing"),
            transition(62, "suppressed"),
            transition(70, "resolved"),
        ];
        let latest = latest_episode(&all).expect("an episode");
        assert_eq!(latest.start_ns, 60 * MINUTE_NS);
        assert_eq!(latest.end_ns, Some(70 * MINUTE_NS));
        assert_eq!(latest.transitions, 3);
        assert_eq!(late_start(&latest, &Before::NotRead, false), None);

        let open = latest_episode(&all[..5]).expect("an episode");
        assert_eq!((open.start_ns, open.end_ns), (60 * MINUTE_NS, None));

        let first = latest_episode(&all[..3]).expect("an episode");
        assert_eq!(first.start_ns, 0);
        assert_eq!(first.end_ns, Some(10 * MINUTE_NS));
    }

    /// The onset is known only when the episode follows a resolved transition
    /// or nothing is stored before the read.
    ///
    /// FLIP: `late_start` answering `None` for any episode that opens with
    /// `firing` fails the cut read, the open one and the unknown one.
    #[test]
    fn an_episode_whose_onset_was_not_read_says_so() {
        let episode = |state| latest_episode(&[transition(5, state)]).expect("an episode");
        let tail = episode("resolved");
        assert_eq!(tail.end_ns, Some(5 * MINUTE_NS));
        let firing = episode("firing");
        let resolved = Before::Last(transition(1, "resolved"));
        let open = Before::Last(transition(1, "pending"));
        let unknown = Before::Unknown("no budget".to_string());
        for (episode, before, cut, says) in [
            (
                &tail,
                &Before::Nothing,
                false,
                "only the episode's resolved",
            ),
            (
                &firing,
                &Before::NotRead,
                true,
                "stopped at 1000 transitions",
            ),
            (
                &firing,
                &open,
                false,
                "already pending before the alerts read",
            ),
            (&firing, &unknown, false, "is not known: no budget"),
        ] {
            let why = late_start(episode, before, cut).expect("a late start");
            assert!(why.contains(says), "{why}");
        }
        assert_eq!(late_start(&firing, &Before::Nothing, false), None);
        assert_eq!(late_start(&firing, &resolved, false), None);
        assert_eq!(latest_episode(&[transition(5, "suppressed")]), None);
        assert_eq!(latest_episode(&[]), None);
    }

    /// FLIP: cutting to the last six hours gives a window that ends at the
    /// episode's end; an off-by-one limit cuts the exact six hours.
    #[test]
    fn a_long_window_keeps_its_first_six_hours() {
        let onset = 100 * HOUR_NS;
        let exact = onset - ONSET_PAD_NS + MAX_WINDOW_NS;
        let (window, cut) = episode_window(onset, exact);
        assert_eq!(
            (window.start_ns, window.end_ns, cut),
            (onset - ONSET_PAD_NS, exact, false)
        );
        let (window, cut) = episode_window(onset, exact + 1);
        assert_eq!(
            (window.start_ns, window.end_ns, cut),
            (onset - ONSET_PAD_NS, exact, true)
        );
    }

    /// FLIP: keeping the rule's own `severity` puts it in the query; putting
    /// `service.name` in the query makes a statement PromQL cannot parse.
    #[test]
    fn the_selector_drops_the_labels_the_rule_adds() {
        let alert = |rule| Alert {
            rule_id: RULE.to_string(),
            rule,
            labels: labels(&[
                ("service.name", "checkout"),
                ("route", "/p\"a\\y"),
                ("severity", "page"),
            ]),
        };
        let rule = AlertRule::Promql {
            metric_names: vec!["a".to_string(), "b:c".to_string()],
            unnamed_selectors: Vec::new(),
            matched_selectors: Vec::new(),
            label_names: vec!["severity".to_string()],
        };
        assert_eq!(
            selector(&alert(rule)),
            Ok(Selector {
                query: "{__name__=\"a\",route=\"/p\\\"a\\\\y\"} or \
                        {__name__=\"b:c\",route=\"/p\\\"a\\\\y\"}"
                    .to_string(),
                kept_apart: labels(&[("service.name", "checkout")]),
                unused: Vec::new(),
            })
        );
        for (rule, says) in [
            (AlertRule::Sql, "is a SQL rule"),
            (AlertRule::Scalar, "evaluates to a scalar"),
            (AlertRule::NotLoaded, "is not among the alert rules"),
            (AlertRule::NotServed, "does not give its MCP route"),
            (AlertRule::Unparsed, "could not be read"),
        ] {
            let reason = selector(&alert(rule)).expect_err("no selector");
            assert!(reason.contains(says), "{reason}");
            assert!(reason.contains(RULE), "{reason}");
        }
    }

    #[test]
    fn the_service_is_the_first_present_label() {
        let service = |name: &str, label| {
            Some(Service {
                name: name.to_string(),
                label: Some(label),
            })
        };
        let all = [
            ("job", "j"),
            ("service", "s"),
            ("service_name", "n"),
            ("service.name", "d"),
        ];
        for (index, (label, value)) in all.iter().enumerate() {
            assert_eq!(
                service_of(&labels(&all[..=index])),
                service(value, label),
                "{label}"
            );
        }
        assert_eq!(
            service_of(&labels(&[("service.name", ""), ("job", "j")])),
            service("j", "job")
        );
        assert_eq!(service_of(&labels(&[("host", "h")])), None);
    }

    /// Only a `job` is split at its last slash, and only after its own value.
    #[test]
    fn only_a_job_with_a_namespace_has_a_second_form() {
        let forms = |label, name: &str| {
            let service = Service {
                name: name.to_string(),
                label,
            };
            service
                .forms()
                .into_iter()
                .map(str::to_string)
                .collect::<Vec<_>>()
        };
        assert_eq!(forms(Some("job"), "a/b/pay"), ["a/b/pay", "pay"]);
        assert_eq!(forms(Some("job"), "pay"), ["pay"]);
        assert_eq!(forms(Some("job"), "pay/"), ["pay/"]);
        assert_eq!(forms(Some("service.name"), "a/pay"), ["a/pay"]);
        assert_eq!(forms(None, "a/pay"), ["a/pay"]);
    }

    /// The whole alert path: each phase's statement, window and spend.
    ///
    /// FLIP: an oldest-first order keeps trace TWO; a series without the
    /// alert's `service.name` counted adds a third id.
    #[test]
    fn an_alert_start_runs_all_four_phases() {
        let stub = stub(true);
        stub.sql
            .borrow_mut()
            .extend([alerts(&[(100, "resolved"), (60, "firing")]), logs(2)]);
        stub.exemplars.borrow_mut().push_back(Ok(table(
            &["series"],
            vec![
                exemplar_series("checkout", &[(TWO, 10.0), (ONE, 20.0), (ONE, 5.0)]),
                exemplar_series("billing", &[([0x33; 16], 99.0)]),
            ],
            4,
        )));
        stub.trace
            .borrow_mut()
            .push_back(Ok(spans(&[(1, 2), (3, 4), (5, 6)])));

        let envelope = call(json!({"alert_id": ALERT, "max_traces": 1}), &stub);
        assert_eq!(envelope.status, Status::Ok, "{:?}", envelope.failure);
        assert!(envelope.coverage.complete);

        let window = TimeRange {
            start_ns: 45 * MINUTE_NS,
            end_ns: 100 * MINUTE_NS,
        };
        let exemplified = stub.exemplified.borrow();
        assert_eq!(
            exemplified[0].0.0,
            json!({
                "query": "{__name__=\"latency\",route=\"/pay\"}",
                "start_ns": window.start_ns,
                "end_ns": window.end_ns - 1,
            })
        );
        let exemplars = phase(&envelope, "exemplars");
        assert_eq!(exemplars["found"]["distinct_trace_ids"], json!(2));
        assert_eq!(exemplars["found"]["trace_ids"], json!([hex(&ONE)]));
        assert!(reasons(&exemplars).contains("kept the newest 1 of 2"));

        let traced = stub.traced.borrow();
        assert_eq!(traced.len(), 1);
        assert_eq!((traced[0].trace_id, traced[0].window), (ONE, Some(window)));

        let executed = stub.executed.borrow();
        assert_eq!(executed.len(), 2);
        assert_eq!(
            executed[1].request.sql,
            format!(
                "SELECT * FROM logs WHERE \"trace_id\" IN (X'{}') ORDER BY \"ts\", \"observed_ts\"",
                hex(&ONE)
            )
        );
        assert_eq!(executed[1].request.window, window);
        assert!(executed[1].request.row_window);

        assert_eq!((kinds(&envelope, "span"), kinds(&envelope, "log")), (3, 2));
        let requests = ["resolve", "exemplars", "traces", "logs"]
            .map(|name| phase(&envelope, name)["store_requests"].clone());
        assert_eq!(requests, [json!(3), json!(4), json!(2), json!(1)]);
        assert_eq!(
            envelope.budget.actual.0,
            json!({"store_requests": 10, "bytes_scanned": 1000, "segments_read": 4})
        );
    }

    /// Each phase runs under what the ones before it left, and a phase with
    /// nothing left is skipped by name.
    ///
    /// FLIP: handing every phase the call's own budget gives the exemplar
    /// read and the lookup 9 requests each, and runs a logs read the stub has no answer for.
    #[test]
    fn the_phases_share_one_budget() {
        let key = key();
        let mut ctx = test_context(&key);
        ctx.budgets.query.max_store_requests = RequestLimit::Bounded(9);
        let stub = stub(true);
        stub.sql.borrow_mut().push_back(alerts(&[(60, "firing")]));
        stub.exemplars.borrow_mut().push_back(Ok(table(
            &["series"],
            vec![exemplar_series("checkout", &[(ONE, 1.0)])],
            4,
        )));
        stub.trace.borrow_mut().push_back(Ok(spans(&[(1, 2)])));
        let envelope = block_on(run(json!({"alert_id": ALERT}), &ctx, &stub));
        assert_eq!(
            stub.exemplified.borrow()[0].1.max_store_requests,
            RequestLimit::Bounded(6)
        );
        let traced = stub.traced.borrow();
        assert_eq!(
            traced[0].budgets.map(|budgets| budgets.max_store_requests),
            Some(RequestLimit::Bounded(2))
        );
        let logs = phase(&envelope, "logs");
        assert_eq!(logs["status"], json!("skipped"));
        assert!(reasons(&logs).contains("max_store_requests"));
        assert!(!envelope.coverage.complete);
    }

    /// A budget the caller named, run out in one phase, stops the later ones;
    /// the server's own limit on the exemplar read does not: the call names
    /// it, charges what the read spent and searches the service.
    ///
    /// FLIP: `exemplars_failed` calling `failed` for every failure skips the
    /// traces of the second case.
    /// FLIP: `failed` not setting `stopped` reaches, in the first case, a stub
    /// with no answer.
    #[test]
    fn a_phase_out_of_budget_is_named_and_stops_the_rest() {
        let refused = |message: &str, server_limit| {
            Err(ExemplarsFailure {
                failure: Failure {
                    class: FailureClass::BudgetExceeded,
                    message: message.to_string(),
                    counter: None,
                },
                server_limit,
            })
        };

        let named = stub(true);
        named.sql.borrow_mut().push_back(alerts(&[(60, "firing")]));
        named
            .exemplars
            .borrow_mut()
            .push_back(refused("too many bytes", None));
        let envelope = call(json!({"alert_id": ALERT}), &named);
        assert_ne!(envelope.status, Status::Error);
        assert!(envelope.coverage.partial);
        assert_eq!(phase(&envelope, "resolve")["store_requests"], json!(3));
        let exemplars = phase(&envelope, "exemplars");
        assert_eq!(exemplars["status"], json!("failed"));
        assert_eq!(exemplars["store_requests"], Value::Null);
        assert!(reasons(&exemplars).contains("too many bytes"));
        assert!(
            envelope
                .warnings
                .iter()
                .any(|w| w.contains("exemplars phase failed: its cost is not in budget.actual")),
            "{:?}",
            envelope.warnings
        );
        for name in ["traces", "logs"] {
            let phase = phase(&envelope, name);
            assert_eq!(phase["status"], json!("skipped"), "{name}");
            assert!(
                reasons(&phase).contains("the exemplars phase used up"),
                "{name}"
            );
        }

        let limited = Stub {
            failed_spend: Some(ReadSpend {
                store_requests: 7,
                bytes_scanned: 70,
                segments_read: 5,
            }),
            ..stub(true)
        };
        limited
            .sql
            .borrow_mut()
            .extend([alerts(&[(60, "firing")]), searched(&[ONE]), logs(1)]);
        limited.exemplars.borrow_mut().push_back(refused(
            "query matched more than 100000 exemplars",
            Some(ServerLimit {
                name: ServerLimit::MAX_EXEMPLARS,
                value: Some(100_000),
            }),
        ));
        let envelope = call(json!({"alert_id": ALERT}), &limited);
        let exemplars = phase(&envelope, "exemplars");
        assert_eq!(exemplars["status"], json!("failed"));
        assert_eq!(exemplars["store_requests"], json!(7));
        let said = reasons(&exemplars);
        assert!(said.contains("max_exemplars of 100000"), "{said}");
        assert!(said.contains("cannot match service.name"), "{said}");
        let traces = phase(&envelope, "traces");
        assert_eq!(traces["asked"]["mode"], json!("search"));
        assert_eq!(traces["found"]["trace_ids"], json!([hex(&ONE)]));
        assert_eq!(phase(&envelope, "logs")["status"], json!("ok"));
        assert!(envelope.coverage.partial);
        assert_eq!(
            envelope.budget.actual.0,
            json!({"store_requests": 13, "bytes_scanned": 670, "segments_read": 8})
        );
        assert!(
            !envelope.warnings.iter().any(|w| w.contains("its cost")),
            "{:?}",
            envelope.warnings
        );
    }

    /// What a search of the spans answers.
    fn searched(ids: &[[u8; 16]]) -> Draft {
        let rows = ids.iter().map(|id| vec![Cell::Str(hex(id))]).collect();
        draft(table(&["trace_id"], rows, 2))
    }

    /// An alerts answer of one row whose only series label is `job`.
    fn job_alert(job: &str) -> Draft {
        let Value::Object(attrs) = json!({"label.job": job}) else {
            panic!("an object");
        };
        let row = vec![
            Cell::Int(i128::from(60 * MINUTE_NS)),
            Cell::Str("NotLoaded".to_string()),
            Cell::Str("firing".to_string()),
            Cell::Map(attrs),
        ];
        draft(table(&["ts_ns", "rule_id", "state", "attrs"], vec![row], 3))
    }

    /// A namespaced `job` is searched as it is, then by the part after its
    /// last slash, for spans and, with no trace index, for logs; the form that
    /// matched is stated.
    ///
    /// FLIP: `Service::forms` giving the verbatim value alone finds no trace;
    /// giving the short form first asks for it before the verbatim one.
    #[test]
    fn a_namespaced_job_is_tried_verbatim_and_then_without_its_namespace() {
        let namespaced = stub(false);
        namespaced.sql.borrow_mut().extend([
            job_alert("shop/checkout"),
            searched(&[]),
            searched(&[ONE]),
            logs(1),
        ]);
        let envelope = call(json!({"alert_id": ALERT}), &namespaced);
        let resolve = phase(&envelope, "resolve");
        assert_eq!(resolve["found"]["service"], json!("shop/checkout"));
        assert_eq!(resolve["found"]["service_label"], json!("job"));
        assert_eq!(
            resolve["found"]["service_compared"],
            json!("verbatim, then the part after the last slash")
        );
        let traces = phase(&envelope, "traces");
        assert_eq!(
            traces["asked"]["services"],
            json!(["shop/checkout", "checkout"])
        );
        assert_eq!(traces["found"]["service_matched"], json!("checkout"));
        assert!(reasons(&traces).contains("was not compared"), "{traces:?}");
        let logs = phase(&envelope, "logs");
        assert_eq!(logs["asked"]["services"], json!(["checkout"]));
        assert_eq!(logs["found"]["service_matched"], json!("checkout"));
        let executed = namespaced.executed.borrow();
        assert!(executed[1].request.sql.contains("= 'shop/checkout'"));
        assert!(executed[2].request.sql.contains("= 'checkout'"));

        let verbatim = stub(true);
        verbatim.sql.borrow_mut().extend([
            job_alert("shop/checkout"),
            searched(&[ONE]),
            super::tests::logs(1),
        ]);
        let envelope = call(json!({"alert_id": ALERT}), &verbatim);
        let traces = phase(&envelope, "traces");
        assert_eq!(traces["found"]["service_matched"], json!("shop/checkout"));
        assert_eq!(reasons(&traces), "[]");
    }

    /// An alert already firing when the read starts is found from the one
    /// transition before it; one that resolved before it is not.
    ///
    /// FLIP: `transition_before` never asked answers `empty` for the first.
    /// FLIP: a resolved earlier transition taken as an episode answers a
    /// window for the second.
    #[test]
    fn an_episode_open_before_the_read_is_found_from_one_earlier_transition() {
        let range = json!({
            "start_ns": (90 * MINUTE_NS).to_string(),
            "end_ns": (100 * MINUTE_NS).to_string(),
        });
        let args = json!({"alert_id": ALERT, "time_range": range});
        let open = stub(true);
        open.sql
            .borrow_mut()
            .extend([alerts(&[]), alerts(&[(60, "firing")]), searched(&[])]);
        open.exemplars
            .borrow_mut()
            .push_back(Ok(table(&["series"], Vec::new(), 4)));
        let envelope = call(args.clone(), &open);
        let resolve = phase(&envelope, "resolve");
        assert_eq!(resolve["status"], json!("ok"));
        assert_eq!(
            resolve["found"]["window"],
            range_json(TimeRange {
                start_ns: 45 * MINUTE_NS,
                end_ns: 100 * MINUTE_NS,
            })
        );
        assert_eq!(resolve["found"]["onset_seen"], json!(false));
        assert!(reasons(&resolve).contains("already firing before the alerts read"));
        assert_eq!(resolve["found"]["earlier_transition_requests"], json!(3));
        assert_eq!(resolve["store_requests"], json!(6));
        let earlier = &open.executed.borrow()[1].request;
        assert!(earlier.sql.ends_with("LIMIT 1"), "{}", earlier.sql);
        assert_eq!(
            (earlier.window.start_ns, earlier.window.end_ns),
            (0, 90 * MINUTE_NS)
        );

        let resolved = stub(true);
        resolved
            .sql
            .borrow_mut()
            .extend([alerts(&[]), alerts(&[(60, "resolved")])]);
        let envelope = call(args.clone(), &resolved);
        let resolve = phase(&envelope, "resolve");
        assert_eq!(resolve["status"], json!("empty"));
        assert!(reasons(&resolve).contains("its latest one before that is resolved"));

        for (earlier, seen) in [("resolved", true), ("pending", false)] {
            let stub = stub(true);
            stub.sql.borrow_mut().extend([
                alerts(&[(95, "firing")]),
                alerts(&[(60, earlier)]),
                searched(&[]),
            ]);
            stub.exemplars
                .borrow_mut()
                .push_back(Ok(table(&["series"], Vec::new(), 4)));
            let envelope = call(args.clone(), &stub);
            let resolve = phase(&envelope, "resolve");
            assert_eq!(resolve["found"]["onset_seen"], json!(seen), "{earlier}");
        }
    }

    /// The read of the earlier transition gets half of what the alerts read
    /// left, so a long history cannot take the later phases' budget.
    ///
    /// FLIP: `transition_before` passing `left` instead of `half(&left)` gives
    /// it all 97 requests.
    #[test]
    fn the_earlier_transition_read_runs_under_half_of_what_is_left() {
        let key = key();
        let mut ctx = test_context(&key);
        ctx.budgets.query.max_store_requests = RequestLimit::Bounded(100);
        let stub = stub(true);
        stub.sql
            .borrow_mut()
            .extend([alerts(&[]), alerts(&[(60, "resolved")])]);
        let range = json!({
            "start_ns": (90 * MINUTE_NS).to_string(),
            "end_ns": (100 * MINUTE_NS).to_string(),
        });
        let args = json!({"alert_id": ALERT, "time_range": range});
        block_on(run(args, &ctx, &stub));
        let given: Vec<_> = stub
            .executed
            .borrow()
            .iter()
            .map(|read| read.request.budgets.and_then(|b| b.max_store_requests))
            .collect();
        assert_eq!(
            given,
            [
                Some(RequestLimit::Bounded(100)),
                Some(RequestLimit::Bounded(48))
            ]
        );
    }

    /// A failed logs describe costs the call the index fact, not the episode:
    /// the logs are read by service, and the failure is named.
    ///
    /// FLIP: `resolve` returning the describe's failure refuses the call.
    #[test]
    fn a_failed_logs_describe_keeps_the_resolved_episode() {
        // What the server's backend answers for a configuration it never read.
        let unread = "the tenant configuration could not be read or did not validate, and this \
                      process holds no earlier copy of it; retry";
        let stub = stub(true);
        *stub.indexed_keys.borrow_mut() = [Err(Failure {
            class: FailureClass::Unavailable,
            message: unread.to_string(),
            counter: None,
        })]
        .into();
        stub.sql
            .borrow_mut()
            .extend([alerts(&[(100, "resolved"), (60, "firing")]), logs(1)]);
        stub.exemplars.borrow_mut().push_back(Ok(table(
            &["series"],
            vec![exemplar_series("checkout", &[(ONE, 1.0)])],
            4,
        )));
        stub.trace.borrow_mut().push_back(Ok(spans(&[(1, 2)])));
        let envelope = call(json!({"alert_id": ALERT}), &stub);
        assert_eq!(envelope.failure.as_ref().map(|f| &f.message), None);
        let resolve = phase(&envelope, "resolve");
        assert_eq!(resolve["found"]["rule_id"], json!(RULE));
        assert_eq!(resolve["found"]["logs_trace_id_indexed"], Value::Null);
        assert!(reasons(&resolve).contains(unread));
        let logs = phase(&envelope, "logs");
        assert_eq!(logs["asked"]["mode"], json!("service"));
        assert!(reasons(&logs).contains("is not known"), "{logs:?}");
        assert!(reasons(&logs).contains(unread), "{logs:?}");
        assert!(!envelope.coverage.complete);
    }

    /// An answer from an earlier copy of the configuration is used, and said
    /// to be one.
    ///
    /// FLIP: `trace_index` not reading `stale` leaves the reason out.
    #[test]
    fn a_stale_configuration_is_used_and_named() {
        for stale in [true, false] {
            let stub = stub(true);
            *stub.indexed_keys.borrow_mut() = [Ok(LogsIndexedKeys {
                keys: vec![TRACE_ID.to_string()],
                stale,
            })]
            .into();
            stub.trace.borrow_mut().push_back(Ok(spans(&[(1, 2)])));
            stub.sql.borrow_mut().push_back(logs(1));
            let envelope = call(json!({"trace_id": hex(&ONE)}), &stub);
            let resolve = phase(&envelope, "resolve");
            assert_eq!(resolve["found"]["logs_trace_id_indexed"], json!(true));
            assert_eq!(
                reasons(&resolve).contains("could not be refreshed"),
                stale,
                "{resolve:?}"
            );
            let logs = phase(&envelope, "logs");
            assert_eq!(logs["asked"]["mode"], json!("trace_ids"));
            assert!(envelope.coverage.complete);
        }
    }

    /// The describe is not run once the alerts read used up the budget. With
    /// one request left it runs, and leaves that request to the next phase.
    ///
    /// FLIP: `trace_index` calling the backend without `left` pops the stub's
    /// describe answer.
    /// FLIP: `trace_index` charging a request for the describe skips the
    /// exemplar read of the second call.
    #[test]
    fn the_logs_describe_runs_only_on_what_is_left() {
        let key = key();
        let mut ctx = test_context(&key);
        ctx.budgets.query.max_store_requests = RequestLimit::Bounded(3);
        let stub = stub(true);
        stub.sql.borrow_mut().push_back(alerts(&[(60, "firing")]));
        let envelope = block_on(run(json!({"alert_id": ALERT}), &ctx, &stub));
        assert_eq!(stub.indexed_keys.borrow().len(), 1);
        let resolve = phase(&envelope, "resolve");
        assert_eq!(resolve["found"]["rule_id"], json!(RULE));
        assert!(reasons(&resolve).contains("max_store_requests"));
        for name in ["exemplars", "traces", "logs"] {
            assert_eq!(phase(&envelope, name)["status"], json!("skipped"), "{name}");
        }

        ctx.budgets.query.max_store_requests = RequestLimit::Bounded(4);
        let stub = super::tests::stub(true);
        stub.sql.borrow_mut().push_back(alerts(&[(60, "firing")]));
        stub.exemplars.borrow_mut().push_back(Ok(table(
            &["series"],
            vec![exemplar_series("checkout", &[(ONE, 1.0)])],
            1,
        )));
        let envelope = block_on(run(json!({"alert_id": ALERT}), &ctx, &stub));
        assert!(stub.indexed_keys.borrow().is_empty());
        let resolve = phase(&envelope, "resolve");
        assert_eq!(resolve["found"]["logs_trace_id_indexed"], json!(true));
        assert_eq!(resolve["store_requests"], json!(3));
        assert_eq!(
            stub.exemplified.borrow()[0].1.max_store_requests,
            RequestLimit::Bounded(1)
        );
        assert_eq!(envelope.budget.actual.0["store_requests"], json!(4));
    }

    /// A failed read that reports its spend is charged for it.
    ///
    /// FLIP: `charge_failed` only warning leaves `budget.actual` at 0.
    #[test]
    fn a_failed_read_is_charged_what_it_reports() {
        let key = key();
        let mut ctx = test_context(&key);
        ctx.budgets.query.max_store_requests = RequestLimit::Bounded(1_000);
        let stub = Stub {
            failed_spend: Some(ReadSpend {
                store_requests: 40,
                bytes_scanned: 1,
                segments_read: 1,
            }),
            ..stub(false)
        };
        let window = TimeRange {
            start_ns: 0,
            end_ns: 10,
        };
        stub.trace.borrow_mut().push_back(Err(Failure {
            class: FailureClass::Unavailable,
            message: "store down".to_string(),
            counter: None,
        }));
        let envelope = block_on(run(
            json!({"trace_id": hex(&ONE), "time_range": range_json(window)}),
            &ctx,
            &stub,
        ));
        let traces = phase(&envelope, "traces");
        assert_eq!(traces["status"], json!("failed"));
        assert_eq!(traces["store_requests"], json!(40));
        assert_eq!(envelope.budget.actual.0["store_requests"], json!(40));
        assert!(
            !envelope.warnings.iter().any(|w| w.contains("its cost")),
            "{:?}",
            envelope.warnings
        );
    }

    /// The selectors the tool cannot use, and the matchers it does not apply,
    /// are named in the answer.
    ///
    /// FLIP: `selector` leaving `unused` empty fails both.
    #[test]
    fn the_parts_of_the_rule_the_selector_leaves_out_are_named() {
        let regex = r#"{__name__=~"http_.*"}"#.to_string();
        let narrowed = r#"{__name__="latency",code="500"}"#.to_string();
        let alert = |metric_names| Alert {
            rule_id: RULE.to_string(),
            rule: AlertRule::Promql {
                metric_names,
                unnamed_selectors: vec![regex.clone()],
                matched_selectors: vec![narrowed.clone()],
                label_names: Vec::new(),
            },
            labels: BTreeMap::new(),
        };
        let unused = selector(&alert(vec!["latency".to_string()]))
            .expect("a selector")
            .unused;
        assert!(unused[0].contains(&regex), "{unused:?}");
        assert!(unused[1].contains(&narrowed), "{unused:?}");
        assert!(unused[1].contains("were not applied"), "{unused:?}");
        let none = selector(&alert(Vec::new())).expect_err("no metric");
        assert!(none.contains(&regex), "{none}");
    }

    /// A logs window taken from a cut span list is said to be short, with the
    /// way to set it.
    ///
    /// FLIP: `FoundTraces::cut` never set leaves the reason out.
    #[test]
    fn a_logs_window_from_a_cut_span_list_says_it_may_be_short() {
        let key = key();
        let mut ctx = test_context(&key);
        ctx.budgets.max_rows = 2;
        for (rows, cut) in [(3, true), (2, false)] {
            let stub = stub(true);
            let all: Vec<(i64, i64)> = (0..rows).map(|n| (n, n + 1)).collect();
            stub.trace.borrow_mut().push_back(Ok(spans(&all)));
            stub.sql.borrow_mut().push_back(logs(1));
            let envelope = block_on(run(json!({"trace_id": hex(&ONE)}), &ctx, &stub));
            let said = reasons(&phase(&envelope, "logs"));
            assert_eq!(said.contains("may be short"), cut, "{said}");
            let stepped = envelope
                .next_steps
                .iter()
                .any(|step| step.detail.contains("pass time_range to set it"));
            assert_eq!(stepped, cut, "{:?}", envelope.next_steps);
        }
    }

    /// FLIP: an answer that left the alerts bound out, or read later phases
    /// without a window, fails here; the stub has no answer for one.
    #[test]
    fn an_alert_with_no_transition_names_the_bound_it_read() {
        let stub = stub(true);
        stub.sql.borrow_mut().push_back(alerts(&[]));
        let envelope = call(json!({"alert_id": ALERT}), &stub);
        let resolve = phase(&envelope, "resolve");
        assert_eq!(resolve["status"], json!("empty"));
        assert!(reasons(&resolve).contains("in the 24 hours before this call"));
        assert_eq!(
            resolve["asked"]["alerts_read"]["start_ns"],
            json!((NOW_NS - ALERT_LOOKBACK_NS).to_string())
        );
        for name in ["exemplars", "traces", "logs"] {
            assert_eq!(phase(&envelope, name)["status"], json!("skipped"), "{name}");
        }
    }

    /// The row caps are reported, spans under `max_rows` and logs under
    /// `max_logs`, and the answer is `ok_bounded`.
    #[test]
    fn the_row_caps_are_reported_per_phase() {
        let key = key();
        let mut ctx = test_context(&key);
        ctx.budgets.max_rows = 2;
        let stub = stub(true);
        stub.trace
            .borrow_mut()
            .push_back(Ok(spans(&[(1, 2), (3, 4), (5, 6)])));
        stub.sql.borrow_mut().push_back(logs(2));
        let args = json!({"trace_id": hex(&ONE), "max_logs": 1});
        let envelope = block_on(run(args, &ctx, &stub));
        assert_eq!(envelope.status, Status::OkBounded);
        assert_eq!((kinds(&envelope, "span"), kinds(&envelope, "log")), (2, 1));
        assert_eq!(envelope.presentation.rows_omitted, 2);
        assert!(reasons(&phase(&envelope, "traces")).contains("max_rows 2"));
        assert!(reasons(&phase(&envelope, "logs")).contains("max_logs 1"));
        let actions: Vec<&str> = envelope
            .next_steps
            .iter()
            .map(|step| step.action.as_str())
            .collect();
        assert_eq!(actions, ["ravel_get_trace", TOOL, "ravel_search_logs"]);
    }

    /// A byte cut takes logs before spans, and leaves the four phase rows.
    ///
    /// FLIP: logs placed before the spans leaves more logs than spans.
    #[test]
    fn a_byte_cut_takes_logs_first() {
        let key = key();
        let mut ctx = test_context(&key);
        ctx.budgets.max_response_bytes = 256 * 1024;
        let stub = stub(true);
        stub.trace.borrow_mut().push_back(Ok(spans(&[(1, 2)])));
        let rows = (0..100)
            .map(|_| vec![Cell::Str("x".repeat(8 * 1024))])
            .collect();
        stub.sql
            .borrow_mut()
            .push_back(draft(table(&["body"], rows, 1)));
        let envelope = block_on(run(json!({"trace_id": hex(&ONE)}), &ctx, &stub));
        assert_eq!(envelope.status, Status::OkBounded);
        assert!(envelope.presentation.bytes_cap_hit);
        assert_eq!(
            (kinds(&envelope, "phase"), kinds(&envelope, "span")),
            (4, 1)
        );
        assert!(kinds(&envelope, "log") < 100);
        assert_eq!(envelope.next_steps[0].action, "raise_max_response_bytes");
    }

    /// Every refused argument is refused before any read: the stub answers
    /// nothing.
    #[test]
    fn unusable_arguments_are_refused_before_any_read() {
        let range = json!({"start_ns": "0", "end_ns": "1"});
        for (args, class, says) in [
            (json!({}), FailureClass::InvalidArgument, "exactly one of"),
            (
                json!({"alert_id": ALERT, "trace_id": hex(&ONE)}),
                FailureClass::InvalidArgument,
                "exactly one of",
            ),
            (
                json!({"service": "checkout"}),
                FailureClass::MissingArgument,
                "service requires time_range",
            ),
            (
                json!({"service": "", "time_range": range}),
                FailureClass::InvalidArgument,
                "must not be empty",
            ),
            (
                json!({"alert_id": "xyz"}),
                FailureClass::InvalidArgument,
                "32 hexadecimal",
            ),
            (
                json!({"trace_id": "xyz"}),
                FailureClass::InvalidArgument,
                "32 hexadecimal",
            ),
            (
                json!({"alert_id": ALERT, "max_traces": 0}),
                FailureClass::InvalidArgument,
                "max_traces must be at least 1",
            ),
            (
                json!({"alert_id": ALERT, "max_logs": 0}),
                FailureClass::InvalidArgument,
                "max_logs must be at least 1",
            ),
        ] {
            let failure = call(args.clone(), &Stub::default())
                .failure
                .expect("refused");
            assert_eq!(failure.class, class, "{args}");
            assert!(failure.message.contains(says), "{}", failure.message);
        }
        let capped = Call::from_args(json!({
            "trace_id": hex(&ONE), "max_traces": 500, "max_logs": 500_000,
        }))
        .expect("lowered");
        assert_eq!((capped.max_traces, capped.max_logs), (20, 5_000));
    }
}
