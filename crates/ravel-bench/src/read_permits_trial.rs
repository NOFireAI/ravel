//! Issues #5966 (metrics) and #5985 (logs) trial: what a second read CPU gate
//! permit does to queries, write acknowledgements and health probes on a 2-core
//! server. [`TrialSignal`] names what a run stores, queries and writes, and
//! [`report::Rule`] what the two decision rules differ in; the rest is shared.
//!
//! One permit is `max(1, cores - 1)` on 2 cores, the read gate's default there
//! before issue #5985 (ADR-1702 decision 3). The `read_permits_trial` bin
//! (feature `saturation`) measures it against two permits and sets the flag in
//! both arms, so the server's own default plays no part.
//!
//! **Processes.** The bin starts itself again under `taskset -c 0,1` as the
//! server process ([`server`]), so the limit holds before that process has a
//! runtime. The server refuses to start unless it reads exactly two cores. The
//! parent limits itself to the other cores and runs the load and the probes
//! ([`load`]). Each cell of each repetition gets a fresh server process.
//!
//! **Metrics fixture.** [`fixture`] writes L0 flushes of `l1_listing_charge`'s
//! series mix and compacts them with `ravel_maintain::compact_bucket`, one part to an
//! ingest hour, the parts adjacent in event time.
//!
//! **Logs fixture.** [`logs_fixture`] does the same with flushes of
//! [`log_lines`]. For both signals the flushes a compaction record names are
//! left out, as garbage collection leaves them, and the catalog is folded. The
//! fixture is built once and written to files. Each server process loads it
//! into its in-memory store, and then resets its peak resident size, so the
//! store's bytes count in both resident figures.
//!
//! **Metrics query.** One PromQL instant query, `count_over_time` over the whole
//! span of one series named by equality. An answer with any other count is a failed
//! query. The server must run one `segment_section` job per part and query on
//! its read gate and none inline ([`report`], `decode_proof`), which an answer
//! from a result cache would not.
//!
//! **Logs query.** One SQL statement that counts the lines whose body holds a
//! word, over the whole span. It must run one `log_block` job per block. An
//! answer with any other count, or whose `stats` name another number of scanned
//! blocks, a count index or a decoded-column cache, is a failed query
//! (`scanned_every_block` in [`logs_fixture`]).
//!
//! **Writes.** OTLP requests of the same signal, to `/v1/metrics` or
//! `/v1/logs`, at one rate set before the first cell.
//!
//! **Cells.** [`Arm`]s one permit and two permits, by query clients, by
//! [`Writes`]. The cells with [`TrialConfig::control_clients`] clients also run
//! a second one-permit arm, the control: its ratio to the first is the noise of
//! the two-permit ratio. The order of the arms is reversed on every other
//! repetition.
//!
//! **What counts.** Query latencies are those of queries that completed inside
//! the window, which opens after the warm-up; the clients stop at its end. A
//! write belongs to the window when it was due in it, and its latency runs from
//! the time it was due ([`load::WriteRecord::latency`]). Failures and refusals
//! count over the whole cell, warm-up and drain included, and so do the gate's
//! jobs, wait and run time. CPU seconds, probes and heartbeat ages are the
//! window's. Pooled percentiles are taken over the samples of every
//! repetition.
//!
//! [`report`] holds the decision rules, each fixed before its signal's first
//! run.

use std::path::PathBuf;
use std::time::Duration;

use ravel_cpu_gate::ReadSite;
use serde::{Deserialize, Serialize};

pub mod fixture;
pub mod load;
pub mod log_lines;
pub mod logs_fixture;
pub mod report;
pub mod run;
pub mod server;

/// The cores the server process is limited to.
pub const SERVER_CPU_LIST: &str = "0,1";
/// How many cores that is, and what the server process must read.
pub const SERVER_CORES: usize = 2;
/// Fewest cores a measuring run accepts.
pub const MIN_HOST_CORES: usize = 6;
/// CPU, in cores, writes alone should use at the calibrated rate.
pub const WRITE_TARGET_CORES: f64 = 0.3;

/// What a run stores, queries and writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, clap::ValueEnum)]
pub enum TrialSignal {
    Metrics,
    Logs,
}

impl TrialSignal {
    pub fn name(self) -> &'static str {
        match self {
            TrialSignal::Metrics => "metrics",
            TrialSignal::Logs => "logs",
        }
    }

    /// The read gate site of the decodes the signal's query runs.
    pub fn decode_site(self) -> ReadSite {
        match self {
            TrialSignal::Metrics => ReadSite::SegmentSection,
            TrialSignal::Logs => ReadSite::LogBlock,
        }
    }
}

/// The write load of a cell.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Writes {
    None,
    Strict,
    Buffered,
}

impl Writes {
    pub const ALL: [Writes; 3] = [Writes::None, Writes::Strict, Writes::Buffered];

    pub fn name(self) -> &'static str {
        match self {
            Writes::None => "none",
            Writes::Strict => "strict",
            Writes::Buffered => "buffered",
        }
    }
}

/// What the server of a cell is started with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Arm {
    /// One read permit, the default on two cores before issue #5985.
    One,
    /// Two read permits.
    Two,
    /// One read permit again.
    Control,
}

impl Arm {
    pub fn read_permits(self) -> usize {
        match self {
            Arm::One | Arm::Control => 1,
            Arm::Two => 2,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Arm::One => "p1",
            Arm::Two => "p2",
            Arm::Control => "p1_control",
        }
    }
}

/// One cell of the trial.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Cell {
    pub arm: Arm,
    pub clients: usize,
    pub writes: Writes,
}

impl Cell {
    pub fn name(&self) -> String {
        format!("{}/{}", self.arm.name(), self.load_name())
    }

    /// The cell without its arm: what two arms of one comparison share.
    pub fn load_name(&self) -> String {
        load_name(self.clients, self.writes)
    }
}

/// `c<clients>/<writes>`.
pub fn load_name(clients: usize, writes: Writes) -> String {
    format!("c{clients}/{}", writes.name())
}

/// One run of the trial.
#[derive(Debug, Clone)]
pub struct TrialConfig {
    pub fixture: fixture::FixtureShape,
    /// Where the fixture's files go. A complete fixture of the same shape
    /// found there is used again.
    pub fixture_dir: PathBuf,
    pub clients: Vec<usize>,
    pub writes: Vec<Writes>,
    /// The client count whose cells also run the control arm, if any.
    pub control_clients: Option<usize>,
    pub repetitions: usize,
    /// Most repetitions added to one write mode's control cells when their
    /// noise, or their sample count, does not let a rule decide.
    pub max_extra_repetitions: usize,
    pub warmup: Duration,
    pub window: Duration,
    /// Writes a second; `None` calibrates one to [`WRITE_TARGET_CORES`].
    pub write_rate: Option<f64>,
    /// No extra repetition starts that is expected to end past this.
    pub budget: Duration,
    /// Runs the trial in parts, for a caller that cannot wait for all of it.
    pub parts: Option<Parts>,
    /// Longest wait for other work on the host to end before a cell.
    pub patience: Duration,
    /// Fewest cores the host must offer.
    pub min_cores: usize,
}

/// How a trial is split over several invocations.
#[derive(Debug, Clone)]
pub struct Parts {
    /// Keeps every sample taken so far between invocations.
    pub progress_file: PathBuf,
    /// After its first cell, an invocation starts none that is expected to end
    /// past this. A wait for other work on the host to end is not expected.
    pub length: Duration,
}

impl TrialConfig {
    /// The cells of repetition `repetition`, in running order.
    pub fn cells(&self, repetition: usize) -> Vec<Cell> {
        let mut out = Vec::new();
        for &writes in &self.writes {
            for &clients in &self.clients {
                out.extend(self.arms(repetition, clients, writes));
            }
        }
        out
    }

    /// The arms of one load in repetition `repetition`, in running order.
    pub fn arms(&self, repetition: usize, clients: usize, writes: Writes) -> Vec<Cell> {
        let mut arms = vec![Arm::One, Arm::Two];
        if self.control_clients == Some(clients) {
            arms.push(Arm::Control);
        }
        if !repetition.is_multiple_of(2) {
            arms.reverse();
        }
        arms.into_iter()
            .map(|arm| Cell {
                arm,
                clients,
                writes,
            })
            .collect()
    }
}
