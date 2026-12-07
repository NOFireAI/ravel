//! Process CPU, CPU per input record, peak RSS and the two-level RLOG merge's
//! per-level CPU split for `maintain compact-bucket` and `maintain
//! compact-tenant` (issue #4905).
//!
//! The split is cut at the same four compactor events, with the same window
//! definitions, as `two_level_report` in
//! crates/ravel-bench/src/bin/rlog_compaction_profile.rs, so a bench run and a
//! CLI run over the same bucket are comparable.
//!
//! [`CostMeter`] owns a [`Dispatch`] that forwards every span and event to the
//! dispatcher that was the default when the meter started (the binary's stderr
//! subscriber, or none) and records the four events, and the scatter route's
//! built and refused lines, on the side. The caller runs its compaction future
//! under that dispatch with
//! [`tracing::instrument::WithSubscriber::with_subscriber`]; the compactor
//! propagates the current dispatcher to the tasks it spawns, so events from
//! level-1 and level-2 workers reach it too.

use std::io::{self, Write};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use tracing::field::{Field, Visit};
use tracing::span;
use tracing::subscriber::Interest;
use tracing::{Dispatch, Event, Level, Metadata, Subscriber};
use tracing_subscriber::Layer;
use tracing_subscriber::layer::{Context, SubscriberExt};

/// `ravel_maintain::compact`'s line when a bucket's merge starts.
pub const MERGE_STARTED_EVENT: &str = "compaction merge started";
/// The RLOG merge's read-mode decision, emitted once per merge after the
/// input catalogs are loaded and the bucket is planned. It carries the
/// merge's `input_records`.
pub const READ_MODE_EVENT: &str = "rlog merge read mode";
/// Emitted by the two-level merge once level 1 has finished, the run catalogs
/// are loaded and level 2 is planned, before level 2 merges.
pub const TWO_LEVEL_EVENT: &str = "rlog two-level merge (ADR-3853)";
/// `ravel_maintain::compact`'s line when a bucket's merge ends, before its
/// publish.
pub const MERGE_ENDED_EVENT: &str = "compaction merge ended";
/// The scatter route's line when it built a unit, in place of the two-level
/// merge.
pub const SCATTER_BUILT_EVENT: &str = "scatter route built the unit";
/// The scatter route's line when it refused a unit, before the two-level
/// merge builds it.
pub const SCATTER_REFUSED_EVENT: &str = "scatter route refused the unit";

/// This process's CPU time in seconds: every thread, user and system.
pub fn process_cpu_s() -> f64 {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::ProcessCPUTime);
    t.tv_sec as f64 + t.tv_nsec as f64 * 1e-9
}

/// This process's peak resident set size in bytes over its whole life, read
/// from `VmHWM` in /proc/self/status (reported in kB, multiplied by 1024).
/// `None` off Linux or when the line cannot be read.
pub fn peak_rss_bytes() -> Option<u64> {
    if cfg!(target_os = "linux") {
        let status = std::fs::read_to_string("/proc/self/status").ok()?;
        vm_hwm_bytes(&status)
    } else {
        None
    }
}

/// The `VmHWM:` figure of a /proc/<pid>/status text, in bytes.
fn vm_hwm_bytes(status: &str) -> Option<u64> {
    let line = status.lines().find(|l| l.starts_with("VmHWM:"))?;
    let mut fields = line.split_whitespace().skip(1);
    let kb: u64 = fields.next()?.parse().ok()?;
    match fields.next() {
        Some("kB") => kb.checked_mul(1024),
        _ => None,
    }
}

/// Wall seconds and process CPU seconds since the call started, at one event.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Mark {
    pub wall_s: f64,
    pub cpu_s: f64,
}

/// Which of the four split events, or of the scatter route's two, a
/// [`Captured`] is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CostEvent {
    MergeStarted,
    ReadMode,
    TwoLevel,
    MergeEnded,
    ScatterBuilt,
    ScatterRefused,
}

impl CostEvent {
    fn of_message(message: &str) -> Option<Self> {
        [
            (MERGE_STARTED_EVENT, CostEvent::MergeStarted),
            (READ_MODE_EVENT, CostEvent::ReadMode),
            (TWO_LEVEL_EVENT, CostEvent::TwoLevel),
            (MERGE_ENDED_EVENT, CostEvent::MergeEnded),
            (SCATTER_BUILT_EVENT, CostEvent::ScatterBuilt),
            (SCATTER_REFUSED_EVENT, CostEvent::ScatterRefused),
        ]
        .into_iter()
        .find(|(needle, _)| message.contains(needle))
        .map(|(_, event)| event)
    }
}

/// One recorded event: which, when, and the read-mode event's `input_records`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Captured {
    pub event: CostEvent,
    pub mark: Mark,
    pub input_records: Option<u64>,
}

/// The wall and CPU seconds between two marks.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Window {
    pub wall_s: f64,
    pub cpu_s: f64,
}

impl Window {
    fn between(a: Mark, b: Mark) -> Self {
        Window {
            wall_s: b.wall_s - a.wall_s,
            cpu_s: b.cpu_s - a.cpu_s,
        }
    }
}

/// One two-level merge's windows: plan (merge started to the read-mode event:
/// input catalog load and bucket plan), level 1 (to the two-level event; it
/// includes the run catalog load and the level-2 plan), level 2 (to merge
/// ended) and publish (merge ended to the end of the call). The compactor
/// publishes its compaction record before it emits merge ended, so that
/// publish is inside `level2`, and `publish` is only the call's tail after the
/// merge; the cut matches `rlog_compaction_profile`'s. Every record
/// passes through both levels, so each level's CPU per record divides by the
/// merge's input records.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct LevelSplit {
    pub plan: Window,
    pub level1: Window,
    pub level2: Window,
    pub publish: Window,
    pub input_records: u64,
}

impl LevelSplit {
    /// `window`'s CPU in microseconds per input record; `None` with no records.
    pub fn cpu_us_per_record(&self, window: Window) -> Option<f64> {
        (self.input_records > 0).then(|| window.cpu_s * 1e6 / self.input_records as f64)
    }
}

/// The per-level split of a call, or why it is null. The split is defined only
/// when exactly one bucket merge ran in the call and it routed two-level:
/// process CPU is one clock for every thread, so with a second merge in the
/// call another bucket's work would land inside the windows (concurrent
/// merges) or inside the publish window (a later merge). A merge the scatter
/// route built has no levels, and one it refused would carry the route's
/// attempt inside level 1, so both leave the split null.
pub fn level_split(events: &[Captured], end: Mark) -> Result<LevelSplit, String> {
    let first = |kind: CostEvent| events.iter().find(|e| e.event == kind);
    let merges = events
        .iter()
        .filter(|e| e.event == CostEvent::MergeStarted)
        .count();
    if merges == 0 {
        return Err("no bucket merge ran".to_string());
    }
    if merges > 1 {
        return Err(if merges_overlap(events) {
            format!(
                "{merges} bucket merges ran concurrently in this call; their windows overlap, \
                 so process CPU cannot be split per level"
            )
        } else {
            format!(
                "{merges} bucket merges ran in this call; a later bucket's work would fall \
                 inside the publish window, so the split covers a call with one merge"
            )
        });
    }
    if first(CostEvent::ScatterBuilt).is_some() {
        return Err("the scatter route built the merge, which has no levels".to_string());
    }
    let Some(two_level) = first(CostEvent::TwoLevel) else {
        return Err("the merge ran single-level".to_string());
    };
    if first(CostEvent::ScatterRefused).is_some() {
        return Err(
            "the scatter route refused the merge before the two-level merge built it, \
             so level 1's window would hold the route's attempt"
                .to_string(),
        );
    }
    let (Some(started), Some(plan), Some(ended)) = (
        first(CostEvent::MergeStarted),
        first(CostEvent::ReadMode),
        first(CostEvent::MergeEnded),
    ) else {
        return Err("the merge did not emit every event the split is cut at".to_string());
    };
    Ok(LevelSplit {
        plan: Window::between(started.mark, plan.mark),
        level1: Window::between(plan.mark, two_level.mark),
        level2: Window::between(two_level.mark, ended.mark),
        publish: Window::between(ended.mark, end),
        input_records: plan.input_records.unwrap_or(0),
    })
}

/// Whether two merges' started/ended windows overlap: in time order the
/// started and ended events of disjoint merges alternate.
fn merges_overlap(events: &[Captured]) -> bool {
    let mut edges: Vec<(f64, i32)> = events
        .iter()
        .filter_map(|e| match e.event {
            CostEvent::MergeStarted => Some((e.mark.wall_s, 1)),
            CostEvent::MergeEnded => Some((e.mark.wall_s, -1)),
            _ => None,
        })
        .collect();
    edges.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
    let mut open = 0;
    edges.into_iter().any(|(_, step)| {
        open += step;
        open > 1
    })
}

/// A call's cost figures, printed after `wall_time_ms`.
#[derive(Clone, Debug, PartialEq)]
pub struct CallCost {
    /// Process CPU seconds from the call start to its end, every thread.
    pub process_cpu_s: f64,
    /// The `input_records` of every read-mode event in the call, summed: the
    /// records the call's RLOG merges read.
    pub input_records: u64,
    pub peak_rss_bytes: Option<u64>,
    pub split: Result<LevelSplit, String>,
}

impl CallCost {
    /// Builds the figures from a call's events and its end mark.
    pub fn from_events(events: &[Captured], end: Mark, peak_rss_bytes: Option<u64>) -> Self {
        let input_records = events
            .iter()
            .filter(|e| e.event == CostEvent::ReadMode)
            .filter_map(|e| e.input_records)
            .fold(0u64, u64::saturating_add);
        CallCost {
            process_cpu_s: end.cpu_s,
            input_records,
            peak_rss_bytes,
            split: level_split(events, end),
        }
    }

    /// Process CPU in microseconds per input record; `None` with no records.
    pub fn cpu_us_per_input_record(&self) -> Option<f64> {
        (self.input_records > 0).then(|| self.process_cpu_s * 1e6 / self.input_records as f64)
    }

    /// The report lines, one `name: value` per figure, `null` where a figure
    /// is undefined, and one `level_split: null (...)` line naming why when
    /// the per-level figures are null.
    pub fn write_lines(&self, out: &mut dyn Write) -> io::Result<()> {
        fn value<T: std::fmt::Display>(v: Option<T>) -> String {
            v.map_or_else(|| "null".to_string(), |v| v.to_string())
        }
        writeln!(out, "process_cpu_s: {}", self.process_cpu_s)?;
        writeln!(out, "input_records: {}", self.input_records)?;
        writeln!(
            out,
            "cpu_us_per_input_record: {}",
            value(self.cpu_us_per_input_record())
        )?;
        writeln!(out, "peak_rss_bytes: {}", value(self.peak_rss_bytes))?;
        let split = self.split.as_ref().ok();
        let wall = |w: fn(&LevelSplit) -> Window| value(split.map(|s| w(s).wall_s));
        let cpu = |w: fn(&LevelSplit) -> Window| value(split.map(|s| w(s).cpu_s));
        let per_record =
            |w: fn(&LevelSplit) -> Window| value(split.and_then(|s| s.cpu_us_per_record(w(s))));
        writeln!(out, "plan_wall_s: {}", wall(|s| s.plan))?;
        writeln!(out, "plan_cpu_s: {}", cpu(|s| s.plan))?;
        writeln!(out, "level1_wall_s: {}", wall(|s| s.level1))?;
        writeln!(out, "level1_cpu_s: {}", cpu(|s| s.level1))?;
        writeln!(
            out,
            "level1_cpu_us_per_record: {}",
            per_record(|s| s.level1)
        )?;
        writeln!(out, "level2_wall_s: {}", wall(|s| s.level2))?;
        writeln!(out, "level2_cpu_s: {}", cpu(|s| s.level2))?;
        writeln!(
            out,
            "level2_cpu_us_per_record: {}",
            per_record(|s| s.level2)
        )?;
        writeln!(out, "publish_wall_s: {}", wall(|s| s.publish))?;
        writeln!(out, "publish_cpu_s: {}", cpu(|s| s.publish))?;
        if let Err(reason) = &self.split {
            writeln!(out, "level_split: null ({reason})")?;
        }
        Ok(())
    }
}

/// Measures one CLI call: start it at the call start, run the call's work
/// under [`CostMeter::dispatch`], and read [`CostMeter::finish`] at the end.
pub struct CostMeter {
    started: Instant,
    cpu0: f64,
    events: Arc<Mutex<Vec<Captured>>>,
    dispatch: Dispatch,
}

impl CostMeter {
    pub fn start() -> Self {
        let prev = tracing::dispatcher::get_default(Clone::clone);
        let started = Instant::now();
        let cpu0 = process_cpu_s();
        let events = Arc::new(Mutex::new(Vec::new()));
        let layer = CaptureLayer {
            started,
            cpu0,
            events: Arc::clone(&events),
        };
        CostMeter {
            started,
            cpu0,
            events,
            dispatch: Dispatch::new(Forward { prev }.with(layer)),
        }
    }

    /// The dispatch to run the call's work under.
    pub fn dispatch(&self) -> Dispatch {
        self.dispatch.clone()
    }

    /// The call's figures, with its end taken now.
    pub fn finish(&self) -> CallCost {
        let end = Mark {
            wall_s: self.started.elapsed().as_secs_f64(),
            cpu_s: process_cpu_s() - self.cpu0,
        };
        let events = match self.events.lock() {
            Ok(events) => events.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        };
        CallCost::from_events(&events, end, peak_rss_bytes())
    }
}

/// Whether `metadata` can be one of the compactor events recorded.
fn is_compactor_event(metadata: &Metadata<'_>) -> bool {
    metadata.is_event()
        && *metadata.level() == Level::INFO
        && metadata.target().starts_with("ravel_maintain")
}

/// Records the compactor events with their marks.
struct CaptureLayer {
    started: Instant,
    cpu0: f64,
    events: Arc<Mutex<Vec<Captured>>>,
}

impl<S: Subscriber> Layer<S> for CaptureLayer {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        if !is_compactor_event(event.metadata()) {
            return;
        }
        let mut visitor = EventVisitor::default();
        event.record(&mut visitor);
        let Some(kind) = CostEvent::of_message(&visitor.message) else {
            return;
        };
        let captured = Captured {
            event: kind,
            mark: Mark {
                wall_s: self.started.elapsed().as_secs_f64(),
                cpu_s: process_cpu_s() - self.cpu0,
            },
            input_records: visitor.input_records,
        };
        match self.events.lock() {
            Ok(mut events) => events.push(captured),
            Err(poisoned) => poisoned.into_inner().push(captured),
        }
    }
}

#[derive(Default)]
struct EventVisitor {
    message: String,
    input_records: Option<u64>,
}

impl Visit for EventVisitor {
    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == "input_records" {
            self.input_records = Some(value);
        }
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message = value.to_string();
        }
    }
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.message = format!("{value:?}");
        }
    }
}

/// Hands every span and event on to `prev`, so the meter changes nothing the
/// binary's own subscriber prints. It also enables the compactor's INFO events
/// when `prev` would not, so the capture layer sees them under any log filter;
/// `prev` still receives only what it enables.
struct Forward {
    prev: Dispatch,
}

impl Subscriber for Forward {
    fn register_callsite(&self, _metadata: &'static Metadata<'static>) -> Interest {
        Interest::sometimes()
    }
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        self.prev.enabled(metadata) || is_compactor_event(metadata)
    }
    fn new_span(&self, span: &span::Attributes<'_>) -> span::Id {
        self.prev.new_span(span)
    }
    fn record(&self, span: &span::Id, values: &span::Record<'_>) {
        self.prev.record(span, values)
    }
    fn record_follows_from(&self, span: &span::Id, follows: &span::Id) {
        self.prev.record_follows_from(span, follows)
    }
    fn event(&self, event: &Event<'_>) {
        if self.prev.enabled(event.metadata()) {
            self.prev.event(event)
        }
    }
    fn enter(&self, span: &span::Id) {
        self.prev.enter(span)
    }
    fn exit(&self, span: &span::Id) {
        self.prev.exit(span)
    }
    fn clone_span(&self, id: &span::Id) -> span::Id {
        self.prev.clone_span(id)
    }
    fn current_span(&self) -> tracing_core::span::Current {
        self.prev.current_span()
    }
    fn try_close(&self, id: span::Id) -> bool {
        self.prev.try_close(id)
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn at(event: CostEvent, wall_s: f64, cpu_s: f64) -> Captured {
        Captured {
            event,
            mark: Mark { wall_s, cpu_s },
            input_records: None,
        }
    }

    fn read_mode(wall_s: f64, cpu_s: f64, records: u64) -> Captured {
        Captured {
            input_records: Some(records),
            ..at(CostEvent::ReadMode, wall_s, cpu_s)
        }
    }

    const END: Mark = Mark {
        wall_s: 34.0,
        cpu_s: 96.0,
    };

    /// The bench's `two_level_report_splits_at_the_events` marks.
    fn two_level_events() -> Vec<Captured> {
        vec![
            at(CostEvent::MergeStarted, 1.0, 1.0),
            read_mode(3.0, 5.0, 1_000_000),
            at(CostEvent::TwoLevel, 13.0, 45.0),
            at(CostEvent::MergeEnded, 33.0, 95.0),
        ]
    }

    fn bits(v: Option<f64>) -> Option<u64> {
        v.map(f64::to_bits)
    }

    #[test]
    fn the_split_is_cut_at_the_events() {
        let split = level_split(&two_level_events(), END).expect("a split");
        assert_eq!(
            split,
            LevelSplit {
                plan: Window {
                    wall_s: 2.0,
                    cpu_s: 4.0
                },
                level1: Window {
                    wall_s: 10.0,
                    cpu_s: 40.0
                },
                level2: Window {
                    wall_s: 20.0,
                    cpu_s: 50.0
                },
                publish: Window {
                    wall_s: 1.0,
                    cpu_s: 1.0
                },
                input_records: 1_000_000,
            }
        );
        assert_eq!(
            bits(split.cpu_us_per_record(split.level1)),
            bits(Some(40.0))
        );
        assert_eq!(
            bits(split.cpu_us_per_record(split.level2)),
            bits(Some(50.0))
        );
    }

    /// The per-record figures divide by the read-mode event's input records,
    /// never by what the merge wrote: 1,000,000 records in, and the published
    /// parts' 250,000 records out (as a deduplicating merge would) play no
    /// part.
    #[test]
    fn per_record_figures_divide_by_input_records() {
        let input_records = 1_000_000u64;
        let output_records = 250_000u64;
        assert_ne!(input_records, output_records);
        let cost = CallCost::from_events(&two_level_events(), END, Some(4096));
        let split = cost.split.as_ref().expect("a split");
        assert_eq!(cost.input_records, input_records);
        assert_eq!(
            bits(split.cpu_us_per_record(split.level1)),
            bits(Some(40.0))
        );
        assert_eq!(
            bits(split.cpu_us_per_record(split.level2)),
            bits(Some(50.0 * 1e6 / input_records as f64))
        );
        assert_eq!(
            bits(cost.cpu_us_per_input_record()),
            bits(Some(96.0 * 1e6 / input_records as f64))
        );
        assert_ne!(
            bits(cost.cpu_us_per_input_record()),
            bits(Some(96.0 * 1e6 / output_records as f64))
        );
    }

    #[test]
    fn cpu_per_input_record_is_process_cpu_over_records_exactly() {
        let end = Mark {
            wall_s: 2.5,
            cpu_s: 7.123_456_789,
        };
        let events = [
            at(CostEvent::MergeStarted, 0.1, 0.2),
            read_mode(0.3, 0.4, 333_333),
            at(CostEvent::MergeEnded, 2.0, 7.0),
        ];
        let cost = CallCost::from_events(&events, end, None);
        assert_eq!(cost.process_cpu_s.to_bits(), 7.123_456_789f64.to_bits());
        assert_eq!(
            bits(cost.cpu_us_per_input_record()),
            bits(Some(7.123_456_789 * 1e6 / 333_333.0))
        );
        assert_eq!(cost.split, Err("the merge ran single-level".to_string()));

        let none = CallCost::from_events(&[], end, None);
        assert_eq!(none.cpu_us_per_input_record(), None);
    }

    /// A merge the scatter route built is not called single-level, and one it
    /// refused before the two-level merge built it is not split.
    #[test]
    fn a_scatter_merge_leaves_the_split_null_with_its_route() {
        let built = [
            at(CostEvent::MergeStarted, 1.0, 1.0),
            read_mode(3.0, 5.0, 10),
            at(CostEvent::ScatterBuilt, 13.0, 45.0),
            at(CostEvent::MergeEnded, 33.0, 95.0),
        ];
        assert_eq!(
            level_split(&built, END),
            Err("the scatter route built the merge, which has no levels".to_string())
        );
        let refused = [
            at(CostEvent::MergeStarted, 1.0, 1.0),
            read_mode(3.0, 5.0, 10),
            at(CostEvent::ScatterRefused, 4.0, 6.0),
            at(CostEvent::TwoLevel, 13.0, 45.0),
            at(CostEvent::MergeEnded, 33.0, 95.0),
        ];
        let reason = level_split(&refused, END).expect_err("null");
        assert!(
            reason.starts_with("the scatter route refused the merge"),
            "{reason}"
        );
        assert_eq!(
            [
                "scatter route built the unit",
                "scatter route refused the unit; the two-level merge builds it",
            ]
            .map(CostEvent::of_message),
            [
                Some(CostEvent::ScatterBuilt),
                Some(CostEvent::ScatterRefused)
            ]
        );
    }

    #[test]
    fn concurrent_merges_leave_the_split_null() {
        let events = [
            at(CostEvent::MergeStarted, 1.0, 1.0),
            at(CostEvent::MergeStarted, 1.5, 1.5),
            read_mode(3.0, 5.0, 10),
            at(CostEvent::TwoLevel, 13.0, 45.0),
            at(CostEvent::MergeEnded, 20.0, 60.0),
            at(CostEvent::MergeEnded, 33.0, 95.0),
        ];
        let reason = level_split(&events, END).expect_err("null");
        assert!(reason.contains("overlap"), "{reason}");

        let sequential = [
            at(CostEvent::MergeStarted, 1.0, 1.0),
            at(CostEvent::MergeEnded, 2.0, 2.0),
            at(CostEvent::MergeStarted, 3.0, 3.0),
            at(CostEvent::TwoLevel, 13.0, 45.0),
            at(CostEvent::MergeEnded, 33.0, 95.0),
        ];
        let reason = level_split(&sequential, END).expect_err("null");
        assert!(
            reason.starts_with("2 bucket merges ran in this call;"),
            "{reason}"
        );
    }

    #[test]
    fn report_lines_name_null_and_why() {
        let cost = CallCost::from_events(&[], END, None);
        let mut out = Vec::new();
        cost.write_lines(&mut out).expect("write");
        let text = String::from_utf8(out).expect("utf-8");
        assert_eq!(
            text,
            "process_cpu_s: 96\ninput_records: 0\ncpu_us_per_input_record: null\n\
             peak_rss_bytes: null\nplan_wall_s: null\nplan_cpu_s: null\n\
             level1_wall_s: null\nlevel1_cpu_s: null\nlevel1_cpu_us_per_record: null\n\
             level2_wall_s: null\nlevel2_cpu_s: null\nlevel2_cpu_us_per_record: null\n\
             publish_wall_s: null\npublish_cpu_s: null\n\
             level_split: null (no bucket merge ran)\n"
        );
    }

    #[test]
    fn vm_hwm_is_read_in_bytes() {
        let status =
            "Name:\travel-cli\nVmPeak:\t  9000 kB\nVmHWM:\t    1234 kB\nVmRSS:\t 1000 kB\n";
        assert_eq!(vm_hwm_bytes(status), Some(1234 * 1024));
        assert_eq!(vm_hwm_bytes("VmRSS:\t 1000 kB\n"), None);
        if cfg!(target_os = "linux") {
            assert!(peak_rss_bytes().is_some_and(|b| b > 0));
        }
    }

    /// The meter sees an event emitted on another thread under its dispatch
    /// and still forwards to no subscriber when none was installed.
    #[test]
    fn the_meter_records_the_events_it_is_run_under() {
        let meter = CostMeter::start();
        tracing::dispatcher::with_default(&meter.dispatch(), || {
            let dispatch = tracing::dispatcher::get_default(Clone::clone);
            std::thread::spawn(move || {
                tracing::dispatcher::with_default(&dispatch, || {
                    emit_as_maintain(MERGE_STARTED_EVENT, None);
                    emit_as_maintain(READ_MODE_EVENT, Some(42));
                    emit_as_maintain(MERGE_ENDED_EVENT, None);
                })
            })
            .join()
            .expect("thread");
        });
        let cost = meter.finish();
        assert_eq!(cost.input_records, 42);
        assert_eq!(cost.split, Err("the merge ran single-level".to_string()));
    }

    /// `Span::current()` under the meter names the span the work entered,
    /// as it does under the binary's own subscriber, so a `record` on it
    /// still lands.
    #[test]
    fn the_meter_forwards_the_current_span() {
        let prev = Dispatch::new(tracing_subscriber::registry());
        tracing::dispatcher::with_default(&prev, || {
            let meter = CostMeter::start();
            tracing::dispatcher::with_default(&meter.dispatch(), || {
                let span = tracing::info_span!("compaction");
                let _entered = span.enter();
                let current = tracing::Span::current();
                assert!(
                    !current.is_none(),
                    "Span::current() is none under the meter"
                );
                assert_eq!(current.id(), span.id());
            });
        });
    }

    fn emit_as_maintain(message: &str, input_records: Option<u64>) {
        match input_records {
            Some(n) => {
                tracing::info!(target: "ravel_maintain::rlog", input_records = n, "{message}")
            }
            None => tracing::info!(target: "ravel_maintain::compact", "{message}"),
        }
    }
}
