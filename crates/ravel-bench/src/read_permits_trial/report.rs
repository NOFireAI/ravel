//! The figures of a trial run, the decision rule, and the report's own check.
//!
//! **The rule**, fixed before the signal's first run: [`Rule::METRICS`] on
//! issue #5966, [`Rule::LOGS`] on issue #5985. Ratios are two permits over one:
//!
//! - `query_p50`: 1 client, no writes, at most [`QUERY_P50_RATIO`] for metrics
//!   and [`LOGS_QUERY_P50_RATIO`] for logs;
//! - `query_p99`: 16 clients, each write mode, at most [`QUERY_P99_RATIO`];
//! - `write_ack_p99`: each client count. For metrics, each write mode, at most
//!   [`WRITE_P99_RATIO`]. For logs, buffered writes only, at most
//!   [`WRITE_P99_RATIO`] or the ratio that adds [`LOGS_WRITE_P99_SLACK_MS`],
//!   whichever is larger; the strict figures are in the cells and decide
//!   nothing;
//! - `health_healthz`, `health_readyz`: with two permits, in every cell, every
//!   probe answered 200 and the slowest under [`PROBE_LIMIT_MS`];
//! - `query_failed`, `write_refused`, `write_failed`: in every cell no more
//!   than with one permit;
//! - `peak_rss`: with two permits, in every cell, under [`PEAK_RSS_LIMIT_MIB`].
//!
//! The verdict is `flip` when every line holds and `keep` when one fails. It is
//! `could_not_measure` when a line could not be decided: a figure is absent or
//! recorded twice, a percentile rests on fewer than [`MIN_P99_SAMPLES`] or
//! [`MIN_P50_SAMPLES`] samples, `decode_proof` (one read gate decode per query
//! and part for metrics or block for logs, none inline) does not hold in a cell, or a ratio lies closer to
//! its limit than the control's ratio lies to 1. Lines that failed are named
//! under that verdict too.

use std::fmt;

use serde::Deserialize;
use serde::de::{MapAccess, SeqAccess, Visitor};
use serde_json::{Value, json};

use super::load::{CellRun, ProbeTally};
use super::{Arm, Cell, TrialConfig, TrialSignal, Writes, load_name};
use crate::ingest_query_trial::{TrialFigureError, TrialFigures};

pub const QUERY_P50_RATIO: f64 = 0.70;
pub const QUERY_P99_RATIO: f64 = 1.10;
pub const WRITE_P99_RATIO: f64 = 1.25;
pub const LOGS_QUERY_P50_RATIO: f64 = 1.05;
pub const LOGS_WRITE_P99_SLACK_MS: f64 = 5.0;
pub const PROBE_LIMIT_MS: f64 = 250.0;
pub const PEAK_RSS_LIMIT_MIB: f64 = 6.0 * 1024.0;
/// Fewest samples a p99 is read from.
pub const MIN_P99_SAMPLES: f64 = 100.0;
/// Fewest samples a median is read from.
pub const MIN_P50_SAMPLES: f64 = 20.0;

/// The client counts and the write modes the rule names.
pub const RULE_CLIENTS: [usize; 3] = [1, 4, 16];
const RULE_P50_CLIENTS: usize = 1;
const RULE_P99_CLIENTS: usize = 16;

/// What the signals' rules differ in.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Rule {
    query_p50: f64,
    /// The write modes whose acknowledgements are judged.
    judged_writes: &'static [Writes],
    /// A write p99 this much above one permit's holds whatever the ratio.
    write_p99_slack_ms: Option<f64>,
}

impl Rule {
    pub const METRICS: Rule = Rule {
        query_p50: QUERY_P50_RATIO,
        judged_writes: &[Writes::Strict, Writes::Buffered],
        write_p99_slack_ms: None,
    };
    pub const LOGS: Rule = Rule {
        query_p50: LOGS_QUERY_P50_RATIO,
        judged_writes: &[Writes::Buffered],
        write_p99_slack_ms: Some(LOGS_WRITE_P99_SLACK_MS),
    };

    pub fn of(signal: TrialSignal) -> Rule {
        match signal {
            TrialSignal::Metrics => Rule::METRICS,
            TrialSignal::Logs => Rule::LOGS,
        }
    }
}

/// The largest ratio of two permits to one that holds.
#[derive(Debug, Clone, Copy)]
struct Limit {
    ratio: f64,
    /// Two permits this much above one hold whatever `ratio` says.
    slack_ms: Option<f64>,
}

impl Limit {
    fn ratio(ratio: f64) -> Self {
        Limit {
            ratio,
            slack_ms: None,
        }
    }

    /// The limit on the ratio when one permit measured `one` ms.
    fn at(self, one: f64) -> f64 {
        match self.slack_ms {
            Some(slack) => self.ratio.max((one + slack) / one),
            None => self.ratio,
        }
    }
}

/// The figures of every cell.
pub const METRICS: [&str; 29] = [
    "window_s",
    "query_count",
    "query_failed",
    "query_p50_ms",
    "query_p99_ms",
    "query_mean_ms",
    "health_healthz_sent",
    "health_healthz_answered",
    "health_healthz_max_ms",
    "health_readyz_sent",
    "health_readyz_answered",
    "health_readyz_max_ms",
    "main_healthz_sent",
    "main_healthz_answered",
    "main_healthz_max_ms",
    "heartbeat_age_max_s",
    "rss_at_start_mib",
    "rss_peak_mib",
    "server_cpu_s",
    "read_gate_queries",
    "read_gate_decode_jobs",
    "read_gate_decode_inline",
    "read_gate_jobs",
    "read_gate_wait_s",
    "read_gate_run_s",
    "load1_before",
    "load1_after",
    "other_cpu_cores_before",
    "other_cpu_cores",
];

/// The figures a cell with writes has besides [`METRICS`].
pub const WRITE_METRICS: [&str; 5] = [
    "write_count",
    "write_ack_p50_ms",
    "write_ack_p99_ms",
    "write_refused",
    "write_failed",
];

/// The figures a cell under `writes` reports, in report order.
pub fn metrics(writes: Writes) -> impl Iterator<Item = &'static str> {
    let of_writes = match writes {
        Writes::None => &[][..],
        Writes::Strict | Writes::Buffered => &WRITE_METRICS[..],
    };
    METRICS.iter().chain(of_writes).copied()
}

/// The name one cell's pooled figure is recorded under.
pub fn figure(cell: &Cell, metric: &str) -> String {
    format!("{}/{metric}", cell.name())
}

/// The cells of a report and the repetitions each one pools.
pub type CellPlan = Vec<(Cell, usize)>;

/// Records the figures of `runs`, pooled, under `name(metric)`.
fn record(
    figs: &mut TrialFigures,
    writes: Writes,
    runs: &[&CellRun],
    name: impl Fn(&str) -> String,
) {
    let sum = |f: fn(&CellRun) -> f64| runs.iter().map(|r| f(r)).sum::<f64>();
    let max = |f: fn(&CellRun) -> f64| runs.iter().map(|r| f(r)).reduce(f64::max);
    if runs.is_empty() {
        return;
    }
    let queries: Vec<_> = runs.iter().flat_map(|r| r.queries.clone()).collect();
    figs.record(name("window_s"), sum(|r| r.window_s));
    figs.record(name("query_count"), queries.len() as f64);
    figs.record(name("query_failed"), sum(|r| r.queries_failed as f64));
    figs.record_percentile(name("query_p50_ms"), &queries, 0.50);
    figs.record_percentile(name("query_p99_ms"), &queries, 0.99);
    if !queries.is_empty() {
        let total: f64 = queries.iter().map(|d| d.as_secs_f64() * 1000.0).sum();
        figs.record(name("query_mean_ms"), total / queries.len() as f64);
    }
    type TallyOf = fn(&CellRun) -> ProbeTally;
    let probes: [(&str, TallyOf); 3] = [
        ("health_healthz", |r| r.health_healthz),
        ("health_readyz", |r| r.health_readyz),
        ("main_healthz", |r| r.main_healthz),
    ];
    for (probe, tally) in probes {
        let tallies: Vec<ProbeTally> = runs.iter().map(|r| tally(r)).collect();
        let total = |f: fn(&ProbeTally) -> u64| tallies.iter().map(f).sum::<u64>() as f64;
        figs.record(name(&format!("{probe}_sent")), total(|t| t.sent));
        figs.record(name(&format!("{probe}_answered")), total(|t| t.answered));
        if let Some(slowest) = tallies.iter().filter_map(|t| t.max_ms).reduce(f64::max) {
            figs.record(name(&format!("{probe}_max_ms")), slowest);
        }
    }
    let maxima: [(&str, Option<f64>); 7] = [
        (
            "heartbeat_age_max_s",
            runs.iter()
                .filter_map(|r| r.heartbeat_age_max_s)
                .reduce(f64::max),
        ),
        ("rss_at_start_mib", max(|r| r.rss_at_start_mib)),
        ("rss_peak_mib", max(|r| r.rss_peak_mib)),
        ("load1_before", max(|r| r.load1_before)),
        ("load1_after", max(|r| r.load1_after)),
        ("other_cpu_cores_before", max(|r| r.other_cpu_cores_before)),
        ("other_cpu_cores", max(|r| r.other_cpu_cores)),
    ];
    for (metric, value) in maxima {
        if let Some(value) = value {
            figs.record(name(metric), value);
        }
    }
    figs.record(name("server_cpu_s"), sum(|r| r.server_cpu_s));
    figs.record(name("read_gate_queries"), sum(|r| r.queries_issued as f64));
    figs.record(name("read_gate_decode_jobs"), sum(|r| r.decode_jobs));
    figs.record(name("read_gate_decode_inline"), sum(|r| r.decode_inline));
    figs.record(name("read_gate_jobs"), sum(|r| r.gate_jobs));
    figs.record(name("read_gate_wait_s"), sum(|r| r.gate_wait_s));
    figs.record(name("read_gate_run_s"), sum(|r| r.gate_run_s));
    if writes != Writes::None {
        let acks: Vec<_> = runs.iter().flat_map(|r| r.acks.clone()).collect();
        figs.record(name("write_count"), acks.len() as f64);
        figs.record_percentile(name("write_ack_p50_ms"), &acks, 0.50);
        figs.record_percentile(name("write_ack_p99_ms"), &acks, 0.99);
        figs.record(name("write_refused"), sum(|r| r.writes_refused as f64));
        figs.record(name("write_failed"), sum(|r| r.writes_failed as f64));
    }
}

/// The figures of every run and, pooled, of every cell.
#[derive(Debug, Default, Clone)]
pub struct Figures {
    pub pooled: TrialFigures,
    /// Each run's figures by `<cell>/<metric>/<repetition>`.
    runs: TrialFigures,
}

fn run_figure(cell: &Cell, metric: &str, repetition: usize) -> String {
    format!("{}/{repetition}", figure(cell, metric))
}

impl Figures {
    pub fn of(runs: &[CellRun]) -> (Figures, CellPlan) {
        let mut plan: CellPlan = Vec::new();
        let mut figs = Figures::default();
        for run in runs {
            let repetition = match plan.iter_mut().find(|(c, _)| *c == run.cell) {
                Some((_, n)) => {
                    *n += 1;
                    *n - 1
                }
                None => {
                    plan.push((run.cell, 1));
                    0
                }
            };
            record(&mut figs.runs, run.cell.writes, &[run], |metric| {
                run_figure(&run.cell, metric, repetition)
            });
        }
        for (cell, _) in &plan {
            let of_cell: Vec<&CellRun> = runs.iter().filter(|r| r.cell == *cell).collect();
            record(&mut figs.pooled, cell.writes, &of_cell, |metric| {
                figure(cell, metric)
            });
        }
        (figs, plan)
    }
}

/// What a line of the decision came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Holds,
    Fails,
    CouldNotMeasure,
}

impl Outcome {
    pub fn name(self) -> &'static str {
        match self {
            Outcome::Holds => "holds",
            Outcome::Fails => "fails",
            Outcome::CouldNotMeasure => "could_not_measure",
        }
    }
}

/// One rule read at one load.
#[derive(Debug, Clone, PartialEq)]
pub struct RuleLine {
    pub rule: &'static str,
    /// `c<clients>/<writes>`.
    pub load: String,
    pub one_permit: Option<f64>,
    pub two_permits: Option<f64>,
    /// What is held against the limit: a ratio or the two-permit figure.
    pub value: Option<f64>,
    pub limit: f64,
    /// How far the control's ratio lies from 1; `None` without a control.
    pub noise: Option<f64>,
    pub outcome: Outcome,
    pub note: Option<String>,
}

impl RuleLine {
    pub fn id(&self) -> String {
        format!("{}@{}", self.rule, self.load)
    }

    fn undecided(rule: &'static str, load: String, limit: f64, note: String) -> Self {
        RuleLine {
            rule,
            load,
            one_permit: None,
            two_permits: None,
            value: None,
            limit,
            noise: None,
            outcome: Outcome::CouldNotMeasure,
            note: Some(note),
        }
    }
}

/// [`evaluate_rule`] of [`Rule::METRICS`], for a fixture of `parts` parts.
pub fn evaluate(
    figs: &TrialFigures,
    plan: &CellPlan,
    parts: usize,
    control_clients: Option<usize>,
) -> Vec<RuleLine> {
    evaluate_rule(Rule::METRICS, figs, plan, parts, control_clients)
}

/// The lines of `rule` for a run whose queries each need `decodes` read gate
/// decodes, whose control cells have `control_clients` clients, and whose cells
/// are those of `plan`. Every line of the rule is present whatever the plan
/// holds.
pub fn evaluate_rule(
    rule: Rule,
    figs: &TrialFigures,
    plan: &CellPlan,
    decodes: usize,
    control_clients: Option<usize>,
) -> Vec<RuleLine> {
    let mut lines = vec![ratio_line(
        figs,
        "query_p50",
        ("query_p50_ms", "query_count", MIN_P50_SAMPLES),
        (RULE_P50_CLIENTS, Writes::None),
        Limit::ratio(rule.query_p50),
        control_clients,
    )];
    for writes in Writes::ALL {
        lines.push(ratio_line(
            figs,
            "query_p99",
            ("query_p99_ms", "query_count", MIN_P99_SAMPLES),
            (RULE_P99_CLIENTS, writes),
            Limit::ratio(QUERY_P99_RATIO),
            control_clients,
        ));
    }
    let loads = || {
        Writes::ALL
            .into_iter()
            .flat_map(|w| RULE_CLIENTS.map(|c| (c, w)))
    };
    for (clients, writes) in loads().filter(|(_, w)| rule.judged_writes.contains(w)) {
        lines.push(ratio_line(
            figs,
            "write_ack_p99",
            ("write_ack_p99_ms", "write_count", MIN_P99_SAMPLES),
            (clients, writes),
            Limit {
                ratio: WRITE_P99_RATIO,
                slack_ms: rule.write_p99_slack_ms,
            },
            control_clients,
        ));
    }
    for (clients, writes) in loads() {
        for (rule, probe) in [
            ("health_healthz", "health_healthz"),
            ("health_readyz", "health_readyz"),
        ] {
            lines.push(probe_line(figs, rule, probe, clients, writes));
        }
        let counts: &[(&'static str, &str)] = match writes {
            Writes::None => &[("query_failed", "query_failed")],
            _ => &[
                ("query_failed", "query_failed"),
                ("write_refused", "write_refused"),
                ("write_failed", "write_failed"),
            ],
        };
        for (rule, metric) in counts {
            lines.push(count_line(figs, rule, metric, clients, writes));
        }
        lines.push(rss_line(figs, clients, writes));
    }
    for (cell, _) in plan {
        lines.push(decode_line(figs, cell, decodes));
    }
    lines
}

fn cell(arm: Arm, (clients, writes): (usize, Writes)) -> Cell {
    Cell {
        arm,
        clients,
        writes,
    }
}

fn pair(
    figs: &TrialFigures,
    load: (usize, Writes),
    metric: &str,
) -> Result<(f64, f64), TrialFigureError> {
    Ok((
        figs.get(&figure(&cell(Arm::One, load), metric))?,
        figs.get(&figure(&cell(Arm::Two, load), metric))?,
    ))
}

fn ratio_line(
    figs: &TrialFigures,
    rule: &'static str,
    (metric, count, min_samples): (&str, &str, f64),
    load: (usize, Writes),
    limit: Limit,
    control_clients: Option<usize>,
) -> RuleLine {
    let name = load_name(load.0, load.1);
    let arms: &[Arm] = if control_clients == Some(load.0) {
        &[Arm::One, Arm::Two, Arm::Control]
    } else {
        &[Arm::One, Arm::Two]
    };
    let read = || -> Result<Vec<f64>, String> {
        let mut values = Vec::with_capacity(arms.len());
        for arm in arms {
            let cell = cell(*arm, load);
            let samples = figs.get(&figure(&cell, count)).map_err(|e| e.to_string())?;
            if samples < min_samples {
                return Err(format!(
                    "{metric} of {} rests on {samples} samples, needs {min_samples}",
                    cell.name()
                ));
            }
            let value = figs
                .get(&figure(&cell, metric))
                .map_err(|e| e.to_string())?;
            if !(value > 0.0 && value.is_finite()) {
                return Err(format!("{metric} of {} is {value}", cell.name()));
            }
            values.push(value);
        }
        Ok(values)
    };
    let values = match read() {
        Ok(values) => values,
        Err(note) => return RuleLine::undecided(rule, name, limit.ratio, note),
    };
    let (one, two) = (values[0], values[1]);
    let limit = limit.at(one);
    let ratio = two / one;
    let noise = values.get(2).map(|control| (control / one - 1.0).abs());
    let margin = (ratio - limit).abs();
    let (outcome, note) = match noise {
        Some(noise) if noise > margin => (
            Outcome::CouldNotMeasure,
            Some(format!(
                "noise {noise:.3} is larger than the margin {margin:.3}"
            )),
        ),
        _ if ratio <= limit => (Outcome::Holds, None),
        _ => (Outcome::Fails, None),
    };
    RuleLine {
        rule,
        load: name,
        one_permit: Some(one),
        two_permits: Some(two),
        value: Some(ratio),
        limit,
        noise,
        outcome,
        note,
    }
}

fn probe_line(
    figs: &TrialFigures,
    rule: &'static str,
    probe: &str,
    clients: usize,
    writes: Writes,
) -> RuleLine {
    let load = (clients, writes);
    let name = load_name(clients, writes);
    let read = || -> Result<_, TrialFigureError> {
        Ok((
            pair(figs, load, &format!("{probe}_max_ms"))?,
            pair(figs, load, &format!("{probe}_sent"))?,
            pair(figs, load, &format!("{probe}_answered"))?,
        ))
    };
    let ((one, two), sent, answered) = match read() {
        Ok(v) => v,
        Err(e) => return RuleLine::undecided(rule, name, PROBE_LIMIT_MS, e.to_string()),
    };
    if sent.1 < 1.0 {
        return RuleLine::undecided(rule, name, PROBE_LIMIT_MS, "no probe was sent".to_owned());
    }
    let mut notes = Vec::new();
    if answered.1 != sent.1 {
        notes.push(format!("{} of {} probes answered", answered.1, sent.1));
    }
    if two >= PROBE_LIMIT_MS && one >= PROBE_LIMIT_MS {
        notes.push(
            "one permit misses the limit too: it says nothing about the second permit".to_owned(),
        );
    }
    RuleLine {
        rule,
        load: name,
        one_permit: Some(one),
        two_permits: Some(two),
        value: Some(two),
        limit: PROBE_LIMIT_MS,
        noise: None,
        outcome: if two < PROBE_LIMIT_MS && answered.1 == sent.1 {
            Outcome::Holds
        } else {
            Outcome::Fails
        },
        note: (!notes.is_empty()).then(|| notes.join("; ")),
    }
}

fn count_line(
    figs: &TrialFigures,
    rule: &'static str,
    metric: &str,
    clients: usize,
    writes: Writes,
) -> RuleLine {
    let name = load_name(clients, writes);
    match pair(figs, (clients, writes), metric) {
        Ok((one, two)) => RuleLine {
            rule,
            load: name,
            one_permit: Some(one),
            two_permits: Some(two),
            value: Some(two),
            limit: one,
            noise: None,
            outcome: if two <= one {
                Outcome::Holds
            } else {
                Outcome::Fails
            },
            note: None,
        },
        Err(e) => RuleLine::undecided(rule, name, 0.0, e.to_string()),
    }
}

fn rss_line(figs: &TrialFigures, clients: usize, writes: Writes) -> RuleLine {
    let name = load_name(clients, writes);
    match pair(figs, (clients, writes), "rss_peak_mib") {
        Ok((one, two)) => RuleLine {
            rule: "peak_rss",
            load: name,
            one_permit: Some(one),
            two_permits: Some(two),
            value: Some(two),
            limit: PEAK_RSS_LIMIT_MIB,
            noise: None,
            outcome: if two < PEAK_RSS_LIMIT_MIB {
                Outcome::Holds
            } else {
                Outcome::Fails
            },
            note: None,
        },
        Err(e) => RuleLine::undecided("peak_rss", name, PEAK_RSS_LIMIT_MIB, e.to_string()),
    }
}

/// `decodes` read gate decodes for every query that succeeded, and for every
/// query when none failed; none inline. A failed query may stop part way, so
/// with failures the jobs lie between the two. Proves nothing when no query
/// succeeded.
fn decode_line(figs: &TrialFigures, cell: &Cell, decodes: usize) -> RuleLine {
    let decodes = decodes as f64;
    let read = || -> Result<_, TrialFigureError> {
        let get = |metric| figs.get(&figure(cell, metric));
        Ok((
            get("read_gate_queries")?,
            get("query_failed")?,
            get("read_gate_decode_jobs")?,
            get("read_gate_decode_inline")?,
        ))
    };
    let (queries, failed, jobs, inline) = match read() {
        Ok(v) => v,
        Err(e) => return RuleLine::undecided("decode_proof", cell.name(), decodes, e.to_string()),
    };
    let proven = queries > failed
        && inline == 0.0
        && jobs <= queries * decodes
        && jobs >= (queries - failed) * decodes;
    RuleLine {
        rule: "decode_proof",
        load: cell.name(),
        one_permit: None,
        two_permits: None,
        value: (queries > 0.0).then(|| jobs / queries),
        limit: decodes,
        noise: None,
        outcome: if proven {
            Outcome::Holds
        } else {
            Outcome::CouldNotMeasure
        },
        note: (!proven).then(|| {
            format!(
                "{jobs} decode jobs and {inline} inline for {queries} queries of {decodes} decodes"
            )
        }),
    }
}

/// The answer to the trial's question.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Verdict {
    pub answer: Answer,
    /// Lines that failed, whatever the answer.
    pub failed: Vec<String>,
    /// Lines that could not be decided.
    pub undecided: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Answer {
    Flip,
    Keep,
    CouldNotMeasure,
}

impl Answer {
    pub fn name(self) -> &'static str {
        match self {
            Answer::Flip => "flip",
            Answer::Keep => "keep",
            Answer::CouldNotMeasure => "could_not_measure",
        }
    }
}

/// The module's rule over `lines`.
pub fn verdict(lines: &[RuleLine]) -> Verdict {
    let of = |outcome| -> Vec<String> {
        lines
            .iter()
            .filter(|l| l.outcome == outcome)
            .map(RuleLine::id)
            .collect()
    };
    let (failed, undecided) = (of(Outcome::Fails), of(Outcome::CouldNotMeasure));
    let answer = if lines.is_empty() || !undecided.is_empty() {
        Answer::CouldNotMeasure
    } else if failed.is_empty() {
        Answer::Flip
    } else {
        Answer::Keep
    };
    Verdict {
        answer,
        failed,
        undecided,
    }
}

/// Everything a report states.
pub struct Report {
    /// Host, fixture and run settings.
    pub stamp: Value,
    pub figures: Figures,
    pub plan: CellPlan,
    pub lines: Vec<RuleLine>,
    pub verdict: Verdict,
}

impl Report {
    pub fn new(config: &TrialConfig, stamp: Value, runs: &[CellRun]) -> Self {
        let (figures, plan) = Figures::of(runs);
        let lines = evaluate_rule(
            Rule::of(config.fixture.signal()),
            &figures.pooled,
            &plan,
            config.fixture.decodes_per_query(),
            config.control_clients,
        );
        let verdict = verdict(&lines);
        Report {
            stamp,
            figures,
            plan,
            lines,
            verdict,
        }
    }
}

fn rounded(v: f64) -> Value {
    json!((v * 1000.0).round() / 1000.0)
}

fn optional(v: Option<f64>) -> Value {
    v.map_or(Value::Null, rounded)
}

/// The report as one JSON document, one line to a cell and to a rule line. A
/// figure recorded twice is printed twice and an absent one not at all, for
/// [`check_report`] to refuse.
pub fn report_json(report: &Report) -> String {
    let cells: Vec<String> = report
        .plan
        .iter()
        .map(|(cell, repetitions)| {
            let mut fields = vec![
                format!("\"cell\":{}", json!(cell.name())),
                format!("\"repetitions\":{repetitions}"),
            ];
            for metric in metrics(cell.writes) {
                let runs: Vec<Value> = (0..*repetitions)
                    .flat_map(|i| {
                        report
                            .figures
                            .runs
                            .all(&run_figure(cell, metric, i))
                            .map(rounded)
                            .collect::<Vec<_>>()
                    })
                    .collect();
                for pooled in report.figures.pooled.all(&figure(cell, metric)) {
                    fields.push(format!(
                        "\"{metric}\":{{\"pooled\":{},\"runs\":{}}}",
                        rounded(pooled),
                        Value::Array(runs.clone())
                    ));
                }
            }
            format!("{{{}}}", fields.join(","))
        })
        .collect();
    let lines: Vec<String> = report
        .lines
        .iter()
        .map(|l| {
            json!({
                "line": l.id(),
                "one_permit": optional(l.one_permit),
                "two_permits": optional(l.two_permits),
                "value": optional(l.value),
                "limit": rounded(l.limit),
                "noise": optional(l.noise),
                "outcome": l.outcome.name(),
                "note": l.note,
            })
            .to_string()
        })
        .collect();
    format!(
        "{{\n\"trial\":\"read_permits_trial\",\n\"stamp\":{},\n\"cells\":[\n{}\n],\n\
         \"rules\":[\n{}\n],\n\"verdict\":{}\n}}",
        report.stamp,
        cells.join(",\n"),
        lines.join(",\n"),
        json!({
            "answer": report.verdict.answer.name(),
            "failed": report.verdict.failed,
            "undecided": report.verdict.undecided,
        })
    )
}

/// A JSON value that keeps an object's repeated keys, which
/// [`serde_json::Value`] drops.
#[derive(Debug, Clone, PartialEq)]
enum Node {
    Scalar(Option<f64>),
    Text(String),
    List(Vec<Node>),
    Object(Vec<(String, Node)>),
}

impl Node {
    fn named<'a>(&'a self, key: &str) -> Vec<&'a Node> {
        match self {
            Node::Object(fields) => fields
                .iter()
                .filter(|(k, _)| k == key)
                .map(|(_, v)| v)
                .collect(),
            _ => Vec::new(),
        }
    }

    fn items(&self) -> &[Node] {
        match self {
            Node::List(items) => items,
            _ => &[],
        }
    }

    fn is_number(&self) -> bool {
        matches!(self, Node::Scalar(Some(v)) if v.is_finite())
    }
}

impl<'de> Deserialize<'de> for Node {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct NodeVisitor;
        impl<'de> Visitor<'de> for NodeVisitor {
            type Value = Node;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON value")
            }
            fn visit_unit<E>(self) -> Result<Node, E> {
                Ok(Node::Scalar(None))
            }
            fn visit_bool<E>(self, _: bool) -> Result<Node, E> {
                Ok(Node::Scalar(None))
            }
            fn visit_f64<E>(self, v: f64) -> Result<Node, E> {
                Ok(Node::Scalar(Some(v)))
            }
            fn visit_u64<E>(self, v: u64) -> Result<Node, E> {
                Ok(Node::Scalar(Some(v as f64)))
            }
            fn visit_i64<E>(self, v: i64) -> Result<Node, E> {
                Ok(Node::Scalar(Some(v as f64)))
            }
            fn visit_str<E>(self, v: &str) -> Result<Node, E> {
                Ok(Node::Text(v.to_owned()))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Node, A::Error> {
                let mut items = Vec::new();
                while let Some(item) = seq.next_element()? {
                    items.push(item);
                }
                Ok(Node::List(items))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Node, A::Error> {
                let mut fields = Vec::new();
                while let Some(field) = map.next_entry()? {
                    fields.push(field);
                }
                Ok(Node::Object(fields))
            }
        }
        d.deserialize_any(NodeVisitor)
    }
}

/// Whether the rendered report holds every cell of `plan` once, every figure of
/// each cell once as a number with one number per repetition, every line of
/// `line_ids` once, and one verdict. Returns each failure.
pub fn check_report(text: &str, plan: &CellPlan, line_ids: &[String]) -> Result<(), Vec<String>> {
    let doc: Node =
        serde_json::from_str(text).map_err(|e| vec![format!("not a JSON document: {e}")])?;
    let mut failures = Vec::new();
    for section in ["stamp", "cells", "rules", "verdict"] {
        let n = doc.named(section).len();
        if n != 1 {
            failures.push(format!("{section}: emitted {n} times"));
        }
    }
    let entries = |section: &str| -> Vec<&Node> {
        doc.named(section)
            .into_iter()
            .flat_map(Node::items)
            .collect()
    };
    let named_entries = |section: &str, key: &str, name: &str| -> Vec<&Node> {
        entries(section)
            .into_iter()
            .filter(|n| n.named(key).contains(&&Node::Text(name.to_owned())))
            .collect()
    };
    for (cell, repetitions) in plan {
        let name = cell.name();
        let found = named_entries("cells", "cell", &name);
        let [entry] = found.as_slice() else {
            failures.push(format!("{name}: emitted {} times", found.len()));
            continue;
        };
        for metric in metrics(cell.writes) {
            let values = entry.named(metric);
            let [value] = values.as_slice() else {
                failures.push(format!("{name}/{metric}: emitted {} times", values.len()));
                continue;
            };
            let pooled = value.named("pooled");
            if pooled.len() != 1 || !pooled.iter().all(|n| n.is_number()) {
                failures.push(format!("{name}/{metric}: no single pooled number"));
            }
            let runs: Vec<&Node> = value
                .named("runs")
                .into_iter()
                .flat_map(Node::items)
                .collect();
            if runs.len() != *repetitions || !runs.iter().all(|n| n.is_number()) {
                failures.push(format!(
                    "{name}/{metric}: {} numbers for {repetitions} repetitions",
                    runs.len()
                ));
            }
        }
    }
    if entries("cells").len() != plan.len() {
        failures.push(format!(
            "cells: {} emitted for {} planned",
            entries("cells").len(),
            plan.len()
        ));
    }
    for id in line_ids {
        let n = named_entries("rules", "line", id).len();
        if n != 1 {
            failures.push(format!("{id}: emitted {n} times"));
        }
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures)
    }
}

/// The table for stderr: one row to a cell, then one to a rule line.
pub fn report_table(report: &Report) -> String {
    const COLUMNS: [(&str, &str); 14] = [
        ("queries", "query_count"),
        ("q_p50_ms", "query_p50_ms"),
        ("q_p99_ms", "query_p99_ms"),
        ("q_fail", "query_failed"),
        ("writes", "write_count"),
        ("ack_p50", "write_ack_p50_ms"),
        ("ack_p99", "write_ack_p99_ms"),
        ("refused", "write_refused"),
        ("w_fail", "write_failed"),
        ("hz_max", "health_healthz_max_ms"),
        ("rz_max", "health_readyz_max_ms"),
        ("main_max", "main_healthz_max_ms"),
        ("hb_s", "heartbeat_age_max_s"),
        ("rss_mib", "rss_peak_mib"),
    ];
    let mut out = format!("{:<24}{:>5}", "cell", "reps");
    for (title, _) in COLUMNS {
        out.push_str(&format!("{title:>10}"));
    }
    out.push('\n');
    for (cell, repetitions) in &report.plan {
        out.push_str(&format!("{:<24}{repetitions:>5}", cell.name()));
        for (_, metric) in COLUMNS {
            let value = report
                .figures
                .pooled
                .get(&figure(cell, metric))
                .map_or_else(|_| "-".to_owned(), |v| format!("{v:.1}"));
            out.push_str(&format!("{value:>10}"));
        }
        out.push('\n');
    }
    out.push('\n');
    for l in &report.lines {
        let show = |v: Option<f64>| v.map_or_else(|| "-".to_owned(), |v| format!("{v:.3}"));
        out.push_str(&format!(
            "{:<32} one {:>10} two {:>10} value {:>10} limit {:>10.3} noise {:>6} {}{}\n",
            l.id(),
            show(l.one_permit),
            show(l.two_permits),
            show(l.value),
            l.limit,
            show(l.noise),
            l.outcome.name(),
            l.note
                .as_ref()
                .map_or_else(String::new, |n| format!(" ({n})")),
        ));
    }
    out.push_str(&format!("\nverdict: {}\n", report.verdict.answer.name()));
    for (what, ids) in [
        ("failed", &report.verdict.failed),
        ("undecided", &report.verdict.undecided),
    ] {
        if !ids.is_empty() {
            out.push_str(&format!("{what}: {}\n", ids.join(", ")));
        }
    }
    out
}

/// Whether more repetitions of the control cells under `writes` could decide a
/// line that is undecided now for noise or for too few samples.
pub fn wants_more(report: &Report, control_clients: usize, writes: Writes) -> bool {
    let load = load_name(control_clients, writes);
    report.lines.iter().any(|l| {
        l.load == load
            && matches!(l.rule, "query_p99" | "write_ack_p99")
            && l.outcome == Outcome::CouldNotMeasure
    })
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
pub(super) mod tests {
    use std::time::Duration;

    use super::*;

    const PARTS: usize = 8;
    const CONTROL: Option<usize> = Some(16);

    fn plan() -> CellPlan {
        let mut plan = Vec::new();
        for writes in Writes::ALL {
            for clients in RULE_CLIENTS {
                plan.push((cell(Arm::One, (clients, writes)), 1));
                plan.push((cell(Arm::Two, (clients, writes)), 1));
            }
            plan.push((cell(Arm::Control, (16, writes)), 1));
        }
        plan
    }

    /// A value for each figure at which every line of the rule holds.
    fn passing(metric: &str) -> f64 {
        match metric {
            "query_count" | "write_count" => 100.0,
            "read_gate_queries" => 120.0,
            "read_gate_decode_jobs" => 960.0,
            "read_gate_decode_inline" | "query_failed" | "write_refused" | "write_failed" => 0.0,
            "health_healthz_sent" | "health_healthz_answered" => 400.0,
            "health_readyz_sent" | "health_readyz_answered" => 400.0,
            _ => 100.0,
        }
    }

    /// Every figure of every cell, with `edits` in place of some. A `None`
    /// leaves the figure out.
    fn figures(edits: &[(&str, Option<f64>)]) -> TrialFigures {
        let mut figs = TrialFigures::new();
        for (cell, _) in plan() {
            for metric in metrics(cell.writes) {
                let name = figure(&cell, metric);
                let value = match (metric, cell.arm) {
                    ("query_p50_ms", Arm::Two) => 50.0,
                    _ => passing(metric),
                };
                let edit = edits.iter().find(|(n, _)| *n == name).map(|(_, v)| *v);
                if let Some(value) = edit.unwrap_or(Some(value)) {
                    figs.record(name, value);
                }
            }
        }
        for (name, _) in edits {
            assert!(
                plan()
                    .iter()
                    .any(|(c, _)| metrics(c.writes).any(|m| figure(c, m) == *name)),
                "{name} is no figure"
            );
        }
        figs
    }

    fn decide(edits: &[(&str, Option<f64>)]) -> Verdict {
        verdict(&evaluate(&figures(edits), &plan(), PARTS, CONTROL))
    }

    fn keeps(edits: &[(&str, f64)], failed: &[&str]) {
        let edits: Vec<_> = edits.iter().map(|(n, v)| (*n, Some(*v))).collect();
        let v = decide(&edits);
        assert_eq!(v.failed, failed, "{edits:?}");
        assert_eq!(v.undecided, Vec::<String>::new(), "{edits:?}");
        assert_eq!(v.answer, Answer::Keep, "{edits:?}");
    }

    fn flips(edits: &[(&str, f64)]) {
        let edits: Vec<_> = edits.iter().map(|(n, v)| (*n, Some(*v))).collect();
        assert_eq!(
            decide(&edits),
            Verdict {
                answer: Answer::Flip,
                failed: Vec::new(),
                undecided: Vec::new()
            },
            "{edits:?}"
        );
    }

    fn undecided(edits: &[(&str, Option<f64>)], lines: &[&str]) {
        let v = decide(edits);
        assert_eq!(v.undecided, lines, "{edits:?}");
        assert_eq!(v.answer, Answer::CouldNotMeasure, "{edits:?}");
    }

    #[test]
    fn the_verdict_follows_the_stated_rule() {
        flips(&[]);

        // Ratios, one permit at 100: at the limit holds, past it fails.
        flips(&[("p2/c1/none/query_p50_ms", 70.0)]);
        keeps(&[("p2/c1/none/query_p50_ms", 70.1)], &["query_p50@c1/none"]);
        for writes in Writes::ALL {
            let load = load_name(16, writes);
            let name = format!("p2/{load}/query_p99_ms");
            flips(&[(&name, 110.0)]);
            keeps(&[(&name, 110.1)], &[&format!("query_p99@{load}")]);
        }
        for writes in [Writes::Strict, Writes::Buffered] {
            for clients in RULE_CLIENTS {
                let load = load_name(clients, writes);
                let name = format!("p2/{load}/write_ack_p99_ms");
                flips(&[(&name, 125.0)]);
                keeps(&[(&name, 125.1)], &[&format!("write_ack_p99@{load}")]);
            }
        }
        // The rule reads the p99: a mean or a median past the limit decides
        // nothing, and a p99 past it fails whatever they are.
        flips(&[
            ("p2/c16/none/query_mean_ms", 900.0),
            ("p2/c16/none/query_p50_ms", 900.0),
            ("p2/c16/strict/write_ack_p50_ms", 900.0),
        ]);
        keeps(
            &[
                ("p2/c16/none/query_mean_ms", 1.0),
                ("p2/c16/none/query_p99_ms", 150.0),
            ],
            &["query_p99@c16/none"],
        );

        for writes in Writes::ALL {
            for clients in RULE_CLIENTS {
                let load = load_name(clients, writes);
                for probe in ["health_healthz", "health_readyz"] {
                    let line = format!("{probe}@{load}");
                    let max = format!("p2/{load}/{probe}_max_ms");
                    flips(&[(&max, 249.9)]);
                    keeps(&[(&max, 250.0)], &[&line]);
                    keeps(&[(&format!("p2/{load}/{probe}_answered"), 399.0)], &[&line]);
                }
                let rss = format!("p2/{load}/rss_peak_mib");
                flips(&[(&rss, 6143.9)]);
                keeps(&[(&rss, 6144.0)], &[&format!("peak_rss@{load}")]);
                // One failed query still leaves the decode proof standing.
                let failed = format!("p2/{load}/query_failed");
                keeps(&[(&failed, 1.0)], &[&format!("query_failed@{load}")]);
                flips(&[(&failed, 1.0), (&format!("p1/{load}/query_failed"), 1.0)]);
                if writes == Writes::None {
                    continue;
                }
                for count in ["write_refused", "write_failed"] {
                    let name = format!("p2/{load}/{count}");
                    keeps(&[(&name, 1.0)], &[&format!("{count}@{load}")]);
                    flips(&[(&name, 1.0), (&format!("p1/{load}/{count}"), 1.0)]);
                }
            }
        }

        // Too few samples, in either arm or in the control.
        for (name, line) in [
            ("p1/c16/none/query_count", "query_p99@c16/none"),
            ("p2/c16/strict/query_count", "query_p99@c16/strict"),
            ("p1_control/c16/none/query_count", "query_p99@c16/none"),
            ("p2/c4/buffered/write_count", "write_ack_p99@c4/buffered"),
        ] {
            undecided(&[(name, Some(99.0))], &[line]);
            flips(&[(name, 100.0)]);
        }
        undecided(
            &[("p2/c1/none/query_count", Some(19.0))],
            &["query_p50@c1/none"],
        );
        flips(&[("p2/c1/none/query_count", 20.0)]);

        // Noise past the margin decides nothing, at the margin it does. The
        // two-permit ratio is 1.0, 0.10 below its limit.
        let control = "p1_control/c16/none/query_p99_ms";
        undecided(&[(control, Some(111.0))], &["query_p99@c16/none"]);
        undecided(&[(control, Some(89.0))], &["query_p99@c16/none"]);
        flips(&[(control, 109.0)]);

        // A gate that ran no decode for a query, or ran one inline.
        undecided(
            &[("p2/c4/none/read_gate_decode_jobs", Some(959.0))],
            &["decode_proof@p2/c4/none"],
        );
        undecided(
            &[("p1/c4/none/read_gate_decode_inline", Some(1.0))],
            &["decode_proof@p1/c4/none"],
        );
        undecided(
            &[
                ("p1/c4/none/query_failed", Some(120.0)),
                ("p1/c4/none/read_gate_decode_jobs", Some(0.0)),
            ],
            &["decode_proof@p1/c4/none"],
        );

        // An undecided line outranks a failed one, which stays named.
        let v = decide(&[
            ("p2/c1/none/rss_peak_mib", None),
            ("p2/c16/none/query_p99_ms", Some(200.0)),
        ]);
        assert_eq!(v.answer, Answer::CouldNotMeasure);
        assert_eq!(v.undecided, ["peak_rss@c1/none"]);
        assert_eq!(v.failed, ["query_p99@c16/none"]);
        assert_eq!(verdict(&[]).answer, Answer::CouldNotMeasure);
    }

    /// The logs verdict keeps one permit for the lines in `failed`, or flips
    /// when there is none, with every line decided.
    fn logs_decide(edits: &[(&str, f64)], failed: &[&str]) {
        let edited: Vec<_> = edits.iter().map(|(n, v)| (*n, Some(*v))).collect();
        let figs = figures(&edited);
        let v = verdict(&evaluate_rule(Rule::LOGS, &figs, &plan(), PARTS, CONTROL));
        assert_eq!(v.undecided, Vec::<String>::new(), "{edits:?}");
        assert_eq!(v.failed, failed, "{edits:?}");
        let answer = match failed {
            [] => Answer::Flip,
            _ => Answer::Keep,
        };
        assert_eq!(v.answer, answer, "{edits:?}");
    }

    #[test]
    fn the_logs_verdict_follows_its_rule() {
        logs_decide(&[], &[]);

        logs_decide(&[("p2/c1/none/query_p50_ms", 105.0)], &[]);
        logs_decide(
            &[("p2/c1/none/query_p50_ms", 105.1)],
            &["query_p50@c1/none"],
        );
        for writes in Writes::ALL {
            let load = load_name(16, writes);
            let name = format!("p2/{load}/query_p99_ms");
            logs_decide(&[(&name, 110.0)], &[]);
            logs_decide(&[(&name, 110.1)], &[&format!("query_p99@{load}")]);
        }

        // One permit's p99, and the largest p99 of two that holds: 5 ms more
        // below 20 ms, 1.25 times above it, and both at 20 ms.
        for clients in RULE_CLIENTS {
            let load = load_name(clients, Writes::Buffered);
            let line = format!("write_ack_p99@{load}");
            let p99 = |arm: Arm| format!("{}/{load}/write_ack_p99_ms", arm.name());
            for (one, limit) in [
                (2.0, 7.0),
                (10.0, 15.0),
                (20.0, 25.0),
                (40.0, 50.0),
                (100.0, 125.0),
            ] {
                let judge = |two: f64, failed: &[&str]| {
                    let mut edits = vec![(p99(Arm::One), one), (p99(Arm::Two), two)];
                    if CONTROL == Some(clients) {
                        edits.push((p99(Arm::Control), one));
                    }
                    let edits: Vec<_> = edits.iter().map(|(n, v)| (n.as_str(), *v)).collect();
                    logs_decide(&edits, failed);
                };
                judge(limit, &[]);
                judge(limit + 0.1, &[&line]);
            }
            // Strict acknowledgements decide nothing, however slow or few.
            let strict = load_name(clients, Writes::Strict);
            logs_decide(
                &[
                    (&format!("p2/{strict}/write_ack_p99_ms"), 9_000.0),
                    (&format!("p2/{strict}/write_count"), 1.0),
                ],
                &[],
            );
        }

        for writes in Writes::ALL {
            for clients in RULE_CLIENTS {
                let load = load_name(clients, writes);
                for probe in ["health_healthz", "health_readyz"] {
                    let line = format!("{probe}@{load}");
                    let max = format!("p2/{load}/{probe}_max_ms");
                    logs_decide(&[(&max, 249.9)], &[]);
                    logs_decide(&[(&max, 250.0)], &[&line]);
                    logs_decide(&[(&format!("p2/{load}/{probe}_answered"), 399.0)], &[&line]);
                }
                let rss = format!("p2/{load}/rss_peak_mib");
                logs_decide(&[(&rss, 6143.9)], &[]);
                logs_decide(&[(&rss, 6144.0)], &[&format!("peak_rss@{load}")]);
                let counts: &[&str] = match writes {
                    Writes::None => &["query_failed"],
                    _ => &["query_failed", "write_refused", "write_failed"],
                };
                for count in counts {
                    let (one, two) = (format!("p1/{load}/{count}"), format!("p2/{load}/{count}"));
                    logs_decide(&[(&two, 1.0)], &[&format!("{count}@{load}")]);
                    logs_decide(&[(&two, 1.0), (&one, 1.0)], &[]);
                }
            }
        }

        // The noise is held against the limit the slack gives: with 10 ms in
        // both arms the margin is 0.5.
        let with_control = |control: f64| {
            let figs = figures(&[
                ("p1/c16/buffered/write_ack_p99_ms", Some(10.0)),
                ("p2/c16/buffered/write_ack_p99_ms", Some(10.0)),
                ("p1_control/c16/buffered/write_ack_p99_ms", Some(control)),
            ]);
            verdict(&evaluate_rule(Rule::LOGS, &figs, &plan(), PARTS, CONTROL))
        };
        assert_eq!(with_control(14.9).answer, Answer::Flip);
        let noisy = with_control(15.1);
        assert_eq!(noisy.answer, Answer::CouldNotMeasure);
        assert_eq!(noisy.undecided, ["write_ack_p99@c16/buffered"]);
    }

    #[test]
    fn a_probe_limit_both_arms_miss_says_so() {
        let both = figures(&[
            ("p1/c16/none/health_healthz_max_ms", Some(300.0)),
            ("p2/c16/none/health_healthz_max_ms", Some(310.0)),
        ]);
        let lines = evaluate(&both, &plan(), PARTS, CONTROL);
        let line = lines
            .iter()
            .find(|l| l.id() == "health_healthz@c16/none")
            .unwrap();
        assert_eq!(line.outcome, Outcome::Fails);
        assert!(
            line.note
                .as_ref()
                .unwrap()
                .contains("says nothing about the second permit")
        );
    }

    /// A run of `cell` in which every query and write took `latency_ms`.
    pub(in crate::read_permits_trial) fn a_run(cell: Cell, latency_ms: u64) -> CellRun {
        let tally = ProbeTally {
            sent: 400,
            answered: 400,
            max_ms: Some(3.0),
        };
        CellRun {
            cell,
            window_s: 40.0,
            queries: vec![Duration::from_millis(latency_ms); 60],
            queries_issued: 70,
            queries_failed: 0,
            acks: vec![Duration::from_millis(latency_ms); 60],
            writes_refused: 0,
            writes_failed: 0,
            health_healthz: tally,
            health_readyz: tally,
            main_healthz: tally,
            heartbeat_age_max_s: Some(1.0),
            rss_at_start_mib: 500.0,
            rss_peak_mib: 900.0,
            server_cpu_s: 50.0,
            decode_jobs: 560.0,
            decode_inline: 0.0,
            gate_jobs: 600.0,
            gate_wait_s: 1.0,
            gate_run_s: 2.0,
            load1_before: 0.1,
            load1_after: 2.0,
            other_cpu_cores_before: 0.0,
            other_cpu_cores: 0.1,
        }
    }

    fn a_report(change: impl Fn(&mut Vec<CellRun>)) -> Report {
        let mut runs: Vec<CellRun> = (1..=2)
            .flat_map(|repetition| {
                plan()
                    .into_iter()
                    .map(move |(cell, _)| a_run(cell, 100 * repetition))
            })
            .collect();
        change(&mut runs);
        let (figures, plan) = Figures::of(&runs);
        let lines = evaluate(&figures.pooled, &plan, PARTS, CONTROL);
        Report {
            stamp: json!({}),
            verdict: verdict(&lines),
            figures,
            plan,
            lines,
        }
    }

    fn check(report: &Report, text: &str) -> Result<(), Vec<String>> {
        let ids: Vec<String> = report.lines.iter().map(RuleLine::id).collect();
        check_report(text, &report.plan, &ids)
    }

    #[test]
    fn a_percentile_pools_the_samples_of_the_repetitions() {
        let report = a_report(|_| {});
        let get = |metric: &str| {
            report
                .figures
                .pooled
                .get(&format!("p2/c4/strict/{metric}"))
                .unwrap()
        };
        assert_eq!(report.plan.iter().map(|(_, n)| *n).max(), Some(2));
        assert_eq!(get("query_count"), 120.0);
        assert_eq!(get("query_p50_ms"), 100.0);
        assert_eq!(get("query_p99_ms"), 200.0);
        assert_eq!(get("query_mean_ms"), 150.0);
        assert_eq!(get("write_ack_p99_ms"), 200.0);
        assert_eq!(get("rss_peak_mib"), 900.0);
        assert_eq!(get("server_cpu_s"), 100.0);
    }

    #[test]
    fn a_missing_or_doubled_figure_fails_the_check() {
        let report = a_report(|_| {});
        let text = report_json(&report);
        check(&report, &text).expect("the unedited report passes");

        for metric in METRICS.iter().chain(&WRITE_METRICS) {
            let key = format!("\"{metric}\":");
            let fails = |edited: String, times: usize| {
                let failures = check(&report, &edited).expect_err(metric);
                let expected = format!("{metric}: emitted {times} times");
                assert!(
                    failures.iter().any(|f| f.ends_with(&expected)),
                    "{failures:?}"
                );
            };
            fails(text.replacen(&key, "\"renamed\":", 1), 0);
            fails(text.replacen(&key, &format!("{key}0,{key}"), 1), 2);
        }
        for section in ["cells", "rules", "verdict", "stamp"] {
            let key = format!("\"{section}\":");
            assert!(check(&report, &text.replacen(&key, "\"renamed\":", 1)).is_err());
            assert!(check(&report, &text.replacen(&key, &format!("{key}0,{key}"), 1)).is_err());
        }
        let line = "\"query_p50@c1/none\"";
        assert!(text.contains(line));
        assert!(check(&report, &text.replacen(line, "\"renamed\"", 1)).is_err());

        // A figure the run did not take is left out of the report, and both
        // the check and the rule refuse it.
        let silent = a_report(|runs| {
            for run in runs.iter_mut().filter(|r| r.cell.name() == "p2/c4/none") {
                run.health_healthz.max_ms = None;
            }
        });
        let failures = check(&silent, &report_json(&silent)).expect_err("absent");
        assert_eq!(
            failures,
            ["p2/c4/none/health_healthz_max_ms: emitted 0 times"]
        );
        assert!(
            silent
                .verdict
                .undecided
                .contains(&"health_healthz@c4/none".to_owned())
        );

        // So is one recorded twice.
        let mut doubled = a_report(|_| {});
        doubled
            .figures
            .pooled
            .record("p1/c1/none/query_p50_ms".to_owned(), 1.0);
        let failures = check(&doubled, &report_json(&doubled)).expect_err("doubled");
        assert_eq!(failures, ["p1/c1/none/query_p50_ms: emitted 2 times"]);
        let lines = evaluate(&doubled.figures.pooled, &doubled.plan, PARTS, CONTROL);
        assert_eq!(lines[0].outcome, Outcome::CouldNotMeasure);
    }
}
