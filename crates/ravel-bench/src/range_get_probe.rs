//! The library half of the `range_get_probe` binary (issue #5355, ADR-5480
//! decision 6): plan ranged GETs over listed objects, run them under one
//! [`GetLimiter`], and report what each range size costs. Report-only.
//! docs/internal/bench-reports.md, "range_get_probe", describes the sequence
//! and the figures.
//!
//! # Wall per GET is not a latency
//!
//! `wall_per_get_ms` is a cell's wall time divided by its requests. With `P`
//! GETs in flight it is about a `P`-th of the `latency_*` figures, which time
//! single GETs.
//!
//! # Where a GET's latency comes from
//!
//! Each GET goes through an [`InstrumentedStore`] of its own, whose clock
//! records the readings the decorator takes: at the issue, at the first byte
//! when the backend marks one, and at the end of the call. The figures are
//! computed from those readings, kept per cell and round, and never from the
//! decorator's histograms, whose size buckets would pool neighbouring cells
//! and every round. [`ravel_object_store::get_latency`] documents what the two
//! durations cover; both start after the permit is granted.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::str::FromStr;
use std::sync::{Arc, Mutex, PoisonError};

use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use ravel_object_store::instrument::MonotonicClock;
use ravel_object_store::{
    GetRange, InstrumentedStore, ObjectStoreBackend, StoreMetrics, StoreOp, list_all_reporting,
};
use ravel_query::GetLimiter;
use serde::Serialize;
use tokio::task::{JoinError, JoinSet};
use tokio::time::Instant;

use crate::token_census::count_index::ReadOnlyStore;

/// One object the probe may read, as listed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProbeObject {
    pub key: String,
    pub size: u64,
}

/// What every GET of one cell reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cell {
    /// Exactly this many bytes, at a random offset inside one object.
    Range(u64),
    /// One whole object, as [`GetRange::Full`].
    Whole,
}

impl Cell {
    /// The smallest object this cell can read. An empty object has nothing to
    /// read, so `whole` leaves it out.
    fn min_object_bytes(self) -> u64 {
        match self {
            Cell::Range(bytes) => bytes,
            Cell::Whole => 1,
        }
    }
}

impl fmt::Display for Cell {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Cell::Range(bytes) => write!(f, "{bytes}"),
            Cell::Whole => f.write_str("whole"),
        }
    }
}

impl FromStr for Cell {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        match s.trim() {
            "whole" => Ok(Cell::Whole),
            n => match n.parse::<u64>() {
                Ok(bytes) if bytes > 0 => Ok(Cell::Range(bytes)),
                _ => Err(format!(
                    "{s:?} is neither a positive byte count nor \"whole\""
                )),
            },
        }
    }
}

#[derive(Clone, Debug)]
pub struct ProbeConfig {
    pub cells: Vec<Cell>,
    /// GETs per cell and round.
    pub requests: usize,
    pub permits: usize,
    pub rounds: usize,
    pub seed: u64,
}

/// One planned GET.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlannedRead {
    /// Index into the object list the plan was made from.
    pub object: usize,
    pub range: GetRange,
    /// The bytes the GET must return.
    pub bytes: u64,
}

/// One cell of one round.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlannedRun {
    /// From 1.
    pub round: usize,
    /// Index into [`ProbeConfig::cells`].
    pub cell: usize,
    pub reads: Vec<PlannedRead>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Plan {
    /// Objects each cell can read, in [`ProbeConfig::cells`] order.
    pub eligible: Vec<usize>,
    /// In execution order: odd rounds run the cells as given, even rounds in
    /// reverse.
    pub runs: Vec<PlannedRun>,
}

impl Plan {
    pub fn bytes(&self) -> u64 {
        self.runs
            .iter()
            .flat_map(|r| &r.reads)
            .map(|r| r.bytes)
            .sum()
    }
}

/// Plan every GET of the run: a pure function of the objects, the config and
/// its seed. Each GET draws one eligible object uniformly (whatever its size),
/// then, for a range, a start uniform over `0..=size - range`.
pub fn plan(objects: &[ProbeObject], config: &ProbeConfig) -> Result<Plan, String> {
    for (name, n) in [
        ("cells", config.cells.len()),
        ("requests", config.requests),
        ("permits", config.permits),
        ("rounds", config.rounds),
    ] {
        if n == 0 {
            return Err(format!("{name} must be at least 1"));
        }
    }
    let mut eligible = Vec::with_capacity(config.cells.len());
    for (i, cell) in config.cells.iter().enumerate() {
        if config.cells[..i].contains(cell) {
            return Err(format!("cell {cell} is given twice"));
        }
        let of_cell: Vec<usize> = (0..objects.len())
            .filter(|&o| objects[o].size >= cell.min_object_bytes())
            .collect();
        if of_cell.is_empty() {
            let largest = match objects.iter().max_by_key(|o| o.size) {
                Some(o) => format!("the largest object is {} at {} bytes", o.key, o.size),
                None => "there are no objects".to_string(),
            };
            return Err(format!("cell {cell} has no eligible object: {largest}"));
        }
        eligible.push(of_cell);
    }
    let mut rng = StdRng::seed_from_u64(config.seed);
    let mut runs = Vec::with_capacity(config.rounds * config.cells.len());
    for round in 1..=config.rounds {
        let mut order: Vec<usize> = (0..config.cells.len()).collect();
        if round % 2 == 0 {
            order.reverse();
        }
        for cell in order {
            let reads = (0..config.requests)
                .map(|_| {
                    let object = eligible[cell][rng.random_range(0..eligible[cell].len())];
                    let size = objects[object].size;
                    let (range, bytes) = match config.cells[cell] {
                        Cell::Whole => (GetRange::Full, size),
                        Cell::Range(bytes) => {
                            let start = rng.random_range(0..=size - bytes);
                            (GetRange::Range(start, start + bytes), bytes)
                        }
                    };
                    PlannedRead {
                        object,
                        range,
                        bytes,
                    }
                })
                .collect();
            runs.push(PlannedRun { round, cell, reads });
        }
    }
    Ok(Plan {
        eligible: eligible.iter().map(Vec::len).collect(),
        runs,
    })
}

/// The store the probe lists and reads through: it refuses every write, and
/// counts completed calls into the block the backend counts its HTTP attempts
/// into.
#[derive(Clone)]
pub struct ProbeStore {
    store: Arc<dyn ObjectStoreBackend>,
    metrics: Arc<StoreMetrics>,
    counts_attempts: bool,
}

impl ProbeStore {
    /// `metrics` is the handle `inner` was built with. `counts_attempts` says
    /// whether `inner` records its HTTP requests there; an in-process store
    /// sends none.
    pub fn new(
        inner: Arc<dyn ObjectStoreBackend>,
        metrics: Arc<StoreMetrics>,
        counts_attempts: bool,
    ) -> Self {
        let counted = InstrumentedStore::with_metrics(inner, Arc::clone(&metrics));
        ProbeStore {
            store: Arc::new(ReadOnlyStore(Arc::new(counted))),
            metrics,
            counts_attempts,
        }
    }

    pub fn backend(&self) -> &Arc<dyn ObjectStoreBackend> {
        &self.store
    }

    /// Completed GET calls and the HTTP requests behind them, so far.
    fn gets(&self) -> (u64, u64) {
        let snapshot = self.metrics.snapshot();
        let get = snapshot.op(StoreOp::Get);
        (get.calls, get.attempts)
    }
}

/// Every object under `prefixes`, each key once and in key order, and how many
/// keys the listing left out because no read can address them. A prefix with
/// no object is an error.
pub async fn list_objects(
    store: &ProbeStore,
    prefixes: &[String],
) -> Result<(Vec<ProbeObject>, u64), String> {
    let mut objects = BTreeMap::new();
    let mut unaddressable = 0;
    for prefix in prefixes {
        if prefix.is_empty() {
            return Err("--prefix is empty; name the prefix whose objects are read".into());
        }
        let listing = list_all_reporting(store.backend().as_ref(), prefix)
            .await
            .map_err(|e| format!("list {prefix}: {e}"))?;
        if listing.objects.is_empty() {
            return Err(format!("prefix {prefix} holds no object"));
        }
        unaddressable += listing.unaddressable.count;
        objects.extend(listing.objects.into_iter().map(|o| (o.key, o.size)));
    }
    let objects = objects
        .into_iter()
        .map(|(key, size)| ProbeObject { key, size })
        .collect();
    Ok((objects, unaddressable))
}

/// The clock of one GET's [`InstrumentedStore`]: nanoseconds since the cell's
/// origin on tokio's clock, keeping every reading taken.
struct RequestClock {
    origin: Instant,
    readings: Mutex<Vec<u64>>,
}

impl MonotonicClock for RequestClock {
    fn now_nanos(&self) -> u64 {
        let nanos = u64::try_from(self.origin.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.readings
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(nanos);
        nanos
    }
}

/// One completed GET, in nanoseconds since its cell's origin.
#[derive(Clone, Copy, Debug)]
struct Sample {
    issued: u64,
    first_byte: u64,
    last_byte: u64,
    bytes: u64,
}

/// Issue one GET and hold it to its planned byte count.
async fn timed_get(
    store: Arc<dyn ObjectStoreBackend>,
    timings: Arc<StoreMetrics>,
    origin: Instant,
    key: String,
    read: PlannedRead,
) -> Result<Sample, String> {
    let clock = Arc::new(RequestClock {
        origin,
        readings: Mutex::new(Vec::with_capacity(3)),
    });
    let timed = InstrumentedStore::with_clock_and_metrics(
        store,
        Arc::clone(&clock) as Arc<dyn MonotonicClock>,
        timings,
    );
    let got = timed
        .get(&key, read.range)
        .await
        .map_err(|e| format!("GET {key} {:?}: {e}", read.range))?;
    let bytes = got.data.len() as u64;
    if bytes != read.bytes {
        return Err(format!(
            "GET {key} {:?} returned {bytes} bytes, not {}",
            read.range, read.bytes
        ));
    }
    let readings = clock
        .readings
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    // An unmarked first byte equals the last, as `InstrumentedStore` records it.
    let (issued, first_byte, last_byte) = match readings[..] {
        [issued, last] => (issued, last, last),
        [issued, first, last] => (issued, first, last),
        _ => {
            return Err(format!(
                "GET {key}: {} clock readings, not 2 or 3",
                readings.len()
            ));
        }
    };
    Ok(Sample {
        issued,
        first_byte,
        last_byte,
        bytes,
    })
}

/// What one run of one cell measured.
struct CellRun {
    samples: Vec<Sample>,
    wall_nanos: u64,
    completed_calls: u64,
    http_attempts: u64,
}

fn joined(done: Result<Result<Sample, String>, JoinError>) -> Result<Sample, String> {
    done.map_err(|e| format!("GET task: {e}"))?
}

/// Run one cell of one round. The first failed or short GET ends it, and the
/// GETs still in flight are dropped. A GET can still be issued between the
/// failure and the moment this loop collects it.
async fn run_cell(
    store: &ProbeStore,
    limiter: &GetLimiter,
    objects: &[ProbeObject],
    reads: &[PlannedRead],
) -> Result<CellRun, String> {
    let timings = Arc::new(StoreMetrics::default());
    let (calls_before, attempts_before) = store.gets();
    let origin = Instant::now();
    let mut tasks = JoinSet::new();
    let mut samples = Vec::with_capacity(reads.len());
    for &read in reads {
        let permit = limiter.acquire().await.map_err(|e| e.to_string())?;
        while let Some(done) = tasks.try_join_next() {
            samples.push(joined(done)?);
        }
        let get = timed_get(
            Arc::clone(store.backend()),
            Arc::clone(&timings),
            origin,
            objects[read.object].key.clone(),
            read,
        );
        tasks.spawn(async move {
            let sample = get.await;
            // The call above returns with the whole body in hand.
            drop(permit);
            sample
        });
    }
    while let Some(done) = tasks.join_next().await {
        samples.push(joined(done)?);
    }
    let (calls, attempts) = store.gets();
    let first_issue = samples.iter().map(|s| s.issued).min().unwrap_or(0);
    let last_end = samples.iter().map(|s| s.last_byte).max().unwrap_or(0);
    Ok(CellRun {
        samples,
        wall_nanos: last_end - first_issue,
        completed_calls: calls - calls_before,
        http_attempts: attempts - attempts_before,
    })
}

/// The figures of one cell, over one round or all of them. Over all rounds the
/// wall and every count but `eligible_objects` are sums over the rounds, and
/// the latencies are quantiles over every round's GETs.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Figures {
    /// GETs that returned exactly the bytes asked for.
    pub requests_completed: u64,
    /// Objects large enough for the cell; the same in every round.
    pub eligible_objects: u64,
    /// Body bytes the completed GETs returned.
    pub bytes_received: u64,
    /// First GET's issue to last body's end.
    pub wall_s: f64,
    /// `wall_s` over `requests_completed`, in milliseconds. Not a latency.
    pub wall_per_get_ms: f64,
    /// `wall_s` per 10^9 of `bytes_received`.
    pub wall_per_gb_s: f64,
    /// Issue to response headers of a single GET. Equal to the last byte for a
    /// store that marks no first byte.
    pub latency_first_byte_ms_median: f64,
    pub latency_first_byte_ms_p90: f64,
    pub latency_first_byte_ms_p99: f64,
    /// Issue to end of body of a single GET.
    pub latency_last_byte_ms_median: f64,
    pub latency_last_byte_ms_p90: f64,
    pub latency_last_byte_ms_p99: f64,
    /// GET calls the store completed, failed ones included.
    pub completed_calls: u64,
    /// HTTP requests sent for those calls, the client's retries included. Zero
    /// for an in-process store.
    pub http_attempts: u64,
}

/// Figures in one [`Figures`].
pub const FIGURE_COUNT: usize = 14;

impl Figures {
    fn from_runs(eligible: usize, runs: &[&CellRun]) -> Self {
        let samples = || runs.iter().flat_map(|r| &r.samples);
        let requests = samples().count() as u64;
        let bytes: u64 = samples().map(|s| s.bytes).sum();
        let wall = runs.iter().map(|r| r.wall_nanos).sum::<u64>() as f64;
        let first = sorted(samples().map(|s| s.first_byte - s.issued));
        let last = sorted(samples().map(|s| s.last_byte - s.issued));
        Figures {
            requests_completed: requests,
            eligible_objects: eligible as u64,
            bytes_received: bytes,
            wall_s: wall / 1e9,
            wall_per_get_ms: wall / 1e6 / requests as f64,
            // Nanoseconds per byte are seconds per 10^9 bytes.
            wall_per_gb_s: wall / bytes as f64,
            latency_first_byte_ms_median: quantile_ms(&first, 50),
            latency_first_byte_ms_p90: quantile_ms(&first, 90),
            latency_first_byte_ms_p99: quantile_ms(&first, 99),
            latency_last_byte_ms_median: quantile_ms(&last, 50),
            latency_last_byte_ms_p90: quantile_ms(&last, 90),
            latency_last_byte_ms_p99: quantile_ms(&last, 99),
            completed_calls: runs.iter().map(|r| r.completed_calls).sum(),
            http_attempts: runs.iter().map(|r| r.http_attempts).sum(),
        }
    }

    /// Every figure under its field name.
    pub fn named(&self) -> [(&'static str, f64); FIGURE_COUNT] {
        [
            ("requests_completed", self.requests_completed as f64),
            ("eligible_objects", self.eligible_objects as f64),
            ("bytes_received", self.bytes_received as f64),
            ("wall_s", self.wall_s),
            ("wall_per_get_ms", self.wall_per_get_ms),
            ("wall_per_gb_s", self.wall_per_gb_s),
            (
                "latency_first_byte_ms_median",
                self.latency_first_byte_ms_median,
            ),
            ("latency_first_byte_ms_p90", self.latency_first_byte_ms_p90),
            ("latency_first_byte_ms_p99", self.latency_first_byte_ms_p99),
            (
                "latency_last_byte_ms_median",
                self.latency_last_byte_ms_median,
            ),
            ("latency_last_byte_ms_p90", self.latency_last_byte_ms_p90),
            ("latency_last_byte_ms_p99", self.latency_last_byte_ms_p99),
            ("completed_calls", self.completed_calls as f64),
            ("http_attempts", self.http_attempts as f64),
        ]
    }
}

fn sorted(nanos: impl Iterator<Item = u64>) -> Vec<u64> {
    let mut nanos: Vec<u64> = nanos.collect();
    nanos.sort_unstable();
    nanos
}

/// The nearest-rank `percent` quantile of ascending nanoseconds, in
/// milliseconds: the smallest value that at least `percent` % of them do not
/// exceed.
fn quantile_ms(sorted: &[u64], percent: usize) -> f64 {
    let rank = (sorted.len() * percent).div_ceil(100).max(1);
    sorted
        .get(rank - 1)
        .map_or(f64::NAN, |&nanos| nanos as f64 / 1e6)
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct RoundReport {
    /// From 1.
    pub round: usize,
    /// The cell's place in the round's execution order, from 1.
    pub position: usize,
    #[serde(flatten)]
    pub figures: Figures,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct CellReport {
    /// The range size in bytes, or `whole`.
    pub cell: String,
    pub all_rounds: Figures,
    pub rounds: Vec<RoundReport>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct ProbeReport {
    pub objects: usize,
    /// Summed size of `objects`.
    pub object_bytes: u64,
    pub permits: usize,
    /// GETs per cell and round.
    pub requests: usize,
    pub round_count: usize,
    pub seed: u64,
    /// In the order the cells were given.
    pub cells: Vec<CellReport>,
}

impl ProbeReport {
    /// Every figure as `<cell>.<all|round N>.<figure>`.
    pub fn figures(&self) -> Vec<(String, f64)> {
        let mut out = Vec::new();
        for cell in &self.cells {
            let scopes = std::iter::once(("all".to_string(), &cell.all_rounds)).chain(
                cell.rounds
                    .iter()
                    .map(|r| (format!("round{}", r.round), &r.figures)),
            );
            for (scope, figures) in scopes {
                for (name, value) in figures.named() {
                    out.push((format!("{}.{scope}.{name}", cell.cell), value));
                }
            }
        }
        out
    }
}

/// Plan the run, issue every GET, and return a report that passed
/// [`check`]. Nothing is read when the plan is refused. A failed GET, or one
/// that returned another byte count than asked, ends the run with an error
/// naming its cell and round.
pub async fn run(
    store: &ProbeStore,
    objects: &[ProbeObject],
    config: &ProbeConfig,
) -> Result<ProbeReport, String> {
    let plan = plan(objects, config)?;
    let limiter = GetLimiter::new(config.permits).map_err(|e| e.to_string())?;
    // Per cell, one entry a round: its position in the round and its run.
    let mut measured: Vec<Vec<(usize, CellRun)>> =
        config.cells.iter().map(|_| Vec::new()).collect();
    for (i, planned) in plan.runs.iter().enumerate() {
        let done = run_cell(store, &limiter, objects, &planned.reads)
            .await
            .map_err(|e| {
                format!(
                    "cell {} round {}: {e}",
                    config.cells[planned.cell], planned.round
                )
            })?;
        measured[planned.cell].push((i % config.cells.len() + 1, done));
    }
    let cells = config
        .cells
        .iter()
        .zip(&plan.eligible)
        .zip(&measured)
        .map(|((cell, &eligible), runs)| CellReport {
            cell: cell.to_string(),
            all_rounds: Figures::from_runs(
                eligible,
                &runs.iter().map(|(_, run)| run).collect::<Vec<_>>(),
            ),
            rounds: runs
                .iter()
                .enumerate()
                .map(|(i, (position, run))| RoundReport {
                    round: i + 1,
                    position: *position,
                    figures: Figures::from_runs(eligible, &[run]),
                })
                .collect(),
        })
        .collect();
    let report = ProbeReport {
        objects: objects.len(),
        object_bytes: objects.iter().map(|o| o.size).sum(),
        permits: config.permits,
        requests: config.requests,
        round_count: config.rounds,
        seed: config.seed,
        cells,
    };
    check(&report, &plan, config, store.counts_attempts)?;
    Ok(report)
}

/// Hold a report to its plan: every cell of every round completed the asked
/// number of GETs and received the planned bytes, the store's own counters
/// agree, and each figure is there once with a finite value.
pub fn check(
    report: &ProbeReport,
    plan: &Plan,
    config: &ProbeConfig,
    counts_attempts: bool,
) -> Result<(), String> {
    let figures = report.figures();
    let expected = config.cells.len() * (config.rounds + 1) * FIGURE_COUNT;
    let names: BTreeSet<&str> = figures.iter().map(|(name, _)| name.as_str()).collect();
    if figures.len() != expected || names.len() != expected {
        return Err(format!(
            "{} figures under {} names, not {expected}",
            figures.len(),
            names.len()
        ));
    }
    if let Some((name, value)) = figures.iter().find(|(_, value)| !value.is_finite()) {
        return Err(format!("figure {name} is {value}"));
    }
    for (index, cell) in config.cells.iter().enumerate() {
        let reported = report
            .cells
            .iter()
            .find(|c| c.cell == cell.to_string())
            .ok_or_else(|| format!("cell {cell} is not in the report"))?;
        let mut all = (0, 0);
        for round in 1..=config.rounds {
            let bytes = plan
                .runs
                .iter()
                .filter(|r| r.round == round && r.cell == index)
                .flat_map(|r| &r.reads)
                .map(|r| r.bytes)
                .sum();
            let figures = &reported
                .rounds
                .iter()
                .find(|r| r.round == round)
                .ok_or_else(|| format!("cell {cell} round {round} is not in the report"))?
                .figures;
            let scope = format!("cell {cell} round {round}");
            check_counts(
                &scope,
                figures,
                config.requests as u64,
                bytes,
                counts_attempts,
            )?;
            all = (all.0 + config.requests as u64, all.1 + bytes);
        }
        let scope = format!("cell {cell} over all rounds");
        check_counts(&scope, &reported.all_rounds, all.0, all.1, counts_attempts)?;
    }
    Ok(())
}

fn check_counts(
    scope: &str,
    figures: &Figures,
    requests: u64,
    bytes: u64,
    counts_attempts: bool,
) -> Result<(), String> {
    for (name, got, want) in [
        ("requests_completed", figures.requests_completed, requests),
        ("completed_calls", figures.completed_calls, requests),
        ("bytes_received", figures.bytes_received, bytes),
    ] {
        if got != want {
            return Err(format!("{scope}: {name} is {got}, not {want}"));
        }
    }
    if counts_attempts && figures.http_attempts < requests {
        return Err(format!(
            "{scope}: http_attempts is {}, under the {requests} completed calls",
            figures.http_attempts
        ));
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use bytes::Bytes;
    use proptest::prelude::*;
    use ravel_object_store::get_latency::mark_first_byte;
    use ravel_object_store::memory::MemoryStore;
    use ravel_object_store::{
        Capabilities, DelimitedList, GetOutcome, ListPage, ObjectMeta, PageToken, PutOptions,
        PutOutcome, StoreError,
    };

    use super::*;

    #[derive(Clone, Copy)]
    enum Fault {
        /// The nth GET (from 0) returns one byte too few.
        Short(usize),
        /// The nth GET (from 0) fails.
        Fail(usize),
        /// Every GET takes two HTTP requests.
        RetryEach,
    }

    /// A store whose GET takes 5 ms to the headers and 5 ms more for the body,
    /// and which counts the GETs it has open until the body ends.
    struct SlowStore {
        inner: MemoryStore,
        metrics: Arc<StoreMetrics>,
        fault: Option<Fault>,
        gets: AtomicUsize,
        open: AtomicUsize,
        max_open: AtomicUsize,
        read: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl ObjectStoreBackend for SlowStore {
        async fn put(
            &self,
            key: &str,
            data: Bytes,
            opts: PutOptions,
        ) -> Result<PutOutcome, StoreError> {
            self.inner.put(key, data, opts).await
        }

        async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
            let nth = self.gets.fetch_add(1, Ordering::SeqCst);
            self.read.lock().expect("read log").push(key.to_string());
            let open = self.open.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_open.fetch_max(open, Ordering::SeqCst);
            self.metrics.record_attempt(StoreOp::Get);
            tokio::time::sleep(Duration::from_millis(5)).await;
            mark_first_byte();
            tokio::time::sleep(Duration::from_millis(5)).await;
            self.open.fetch_sub(1, Ordering::SeqCst);
            let mut got = self.inner.get(key, range).await?;
            match self.fault {
                Some(Fault::Short(n)) if n == nth => {
                    got.data.truncate(got.data.len() - 1);
                }
                Some(Fault::Fail(n)) if n == nth => {
                    return Err(StoreError::Permanent("injected".into()));
                }
                Some(Fault::RetryEach) => self.metrics.record_attempt(StoreOp::Get),
                _ => {}
            }
            Ok(got)
        }

        async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
            self.inner.head(key).await
        }

        async fn list(
            &self,
            prefix: &str,
            page: Option<PageToken>,
        ) -> Result<ListPage, StoreError> {
            self.inner.list(prefix, page).await
        }

        async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
            self.inner.list_delimited(prefix).await
        }

        async fn delete(&self, key: &str) -> Result<(), StoreError> {
            self.inner.delete(key).await
        }

        fn capabilities(&self) -> Capabilities {
            self.inner.capabilities()
        }
    }

    /// Objects `o/0`, `o/1`, ... of these sizes behind a [`SlowStore`].
    async fn slow_store(
        sizes: &[usize],
        fault: Option<Fault>,
    ) -> (Arc<SlowStore>, ProbeStore, Vec<ProbeObject>) {
        let metrics = Arc::new(StoreMetrics::default());
        let slow = Arc::new(SlowStore {
            inner: MemoryStore::with_page_size(2),
            metrics: Arc::clone(&metrics),
            fault,
            gets: AtomicUsize::new(0),
            open: AtomicUsize::new(0),
            max_open: AtomicUsize::new(0),
            read: Mutex::new(Vec::new()),
        });
        for (i, &size) in sizes.iter().enumerate() {
            slow.put(
                &format!("o/{i}"),
                Bytes::from(vec![7u8; size]),
                PutOptions::default(),
            )
            .await
            .expect("put");
        }
        let store = ProbeStore::new(
            Arc::clone(&slow) as Arc<dyn ObjectStoreBackend>,
            metrics,
            true,
        );
        let (objects, unaddressable) = list_objects(&store, &["o/".to_string()])
            .await
            .expect("list");
        assert_eq!((objects.len(), unaddressable), (sizes.len(), 0));
        (slow, store, objects)
    }

    fn config(cells: &[Cell], requests: usize, permits: usize, rounds: usize) -> ProbeConfig {
        ProbeConfig {
            cells: cells.to_vec(),
            requests,
            permits,
            rounds,
            seed: 1,
        }
    }

    fn objects(sizes: &[u64]) -> Vec<ProbeObject> {
        sizes
            .iter()
            .enumerate()
            .map(|(i, &size)| ProbeObject {
                key: format!("o/{i}"),
                size,
            })
            .collect()
    }

    proptest! {
        /// Every range lies inside an eligible object and is exactly the
        /// cell's size; an object exactly as large as the range is read from
        /// offset 0. A whole read is a full GET of a non-empty object.
        #[test]
        fn every_planned_range_lies_inside_its_object(
            sizes in proptest::collection::vec(0u64..5_000, 1..8),
            exact in 1u64..5_000,
            seed in any::<u64>(),
        ) {
            let mut sizes = sizes;
            sizes.push(exact);
            let objects = objects(&sizes);
            let config = ProbeConfig {
                cells: vec![Cell::Range(exact), Cell::Whole],
                requests: 20,
                permits: 1,
                rounds: 2,
                seed,
            };
            let plan = plan(&objects, &config).expect("plan");
            prop_assert_eq!(plan.runs.len(), 4);
            for run in &plan.runs {
                prop_assert_eq!(run.reads.len(), 20);
                for read in &run.reads {
                    let size = objects[read.object].size;
                    match (config.cells[run.cell], read.range) {
                        (Cell::Range(want), GetRange::Range(start, end)) => {
                            prop_assert_eq!(end - start, want);
                            prop_assert_eq!(read.bytes, want);
                            prop_assert!(end <= size, "{}..{} of {}", start, end, size);
                            if size == want {
                                prop_assert_eq!(start, 0);
                            }
                        }
                        (Cell::Whole, GetRange::Full) => {
                            prop_assert!(size > 0);
                            prop_assert_eq!(read.bytes, size);
                        }
                        other => prop_assert!(false, "{:?}", other),
                    }
                }
            }
        }
    }

    /// Both ends of an object are reachable: two offsets fit, and both are
    /// drawn.
    #[test]
    fn the_first_and_last_offset_are_drawn() {
        let plan = plan(&objects(&[101]), &config(&[Cell::Range(100)], 64, 1, 1)).expect("plan");
        let ranges: BTreeSet<String> = plan.runs[0]
            .reads
            .iter()
            .map(|r| format!("{:?}", r.range))
            .collect();
        assert_eq!(
            ranges.into_iter().collect::<Vec<_>>(),
            ["Range(0, 100)", "Range(1, 101)"]
        );
    }

    /// Rounds 1 and 3 run the cells in the same order, so a generator started
    /// again each round would repeat round 1 there.
    #[test]
    fn the_seed_decides_the_plan_and_rounds_differ() {
        let objects = objects(&[1_000_000, 2_000_000]);
        let mut config = config(&[Cell::Range(100), Cell::Range(200)], 50, 1, 3);
        let first = plan(&objects, &config).expect("plan");
        assert_eq!(first, plan(&objects, &config).expect("plan"));
        let reads = |round: usize, cell: usize| {
            first
                .runs
                .iter()
                .find(|r| (r.round, r.cell) == (round, cell))
                .map(|r| r.reads.clone())
                .expect("run")
        };
        for cell in 0..2 {
            for (a, b) in [(1, 2), (1, 3), (2, 3)] {
                assert_ne!(reads(a, cell), reads(b, cell), "cell {cell} {a} {b}");
            }
        }
        config.seed += 1;
        assert_ne!(first, plan(&objects, &config).expect("plan"));
    }

    #[test]
    fn even_rounds_run_the_cells_in_reverse() {
        let cells = [Cell::Range(1), Cell::Range(2), Cell::Whole];
        let plan = plan(&objects(&[10]), &config(&cells, 1, 1, 3)).expect("plan");
        let order: Vec<(usize, usize)> = plan.runs.iter().map(|r| (r.round, r.cell)).collect();
        assert_eq!(
            order,
            [
                (1, 0),
                (1, 1),
                (1, 2),
                (2, 2),
                (2, 1),
                (2, 0),
                (3, 0),
                (3, 1),
                (3, 2)
            ]
        );
    }

    #[test]
    fn a_plan_of_nothing_or_of_one_cell_twice_is_refused() {
        let o = objects(&[10]);
        let one = [Cell::Range(1)];
        for (config, want) in [
            (config(&[], 1, 1, 1), "cells must be at least 1"),
            (config(&one, 0, 1, 1), "requests must be at least 1"),
            (config(&one, 1, 0, 1), "permits must be at least 1"),
            (config(&one, 1, 1, 0), "rounds must be at least 1"),
            (
                config(&[Cell::Whole, Cell::Whole], 1, 1, 1),
                "cell whole is given twice",
            ),
        ] {
            assert_eq!(plan(&o, &config).expect_err("refused"), want);
        }
        assert_eq!(" whole".parse(), Ok(Cell::Whole));
        assert_eq!("64".parse(), Ok(Cell::Range(64)));
        for bad in ["0", "-1", "", "16k"] {
            assert!(bad.parse::<Cell>().is_err(), "{bad:?}");
        }
    }

    /// The store counts a GET open until its body ends, so a permit let go at
    /// the headers would show as more than `permits` open.
    #[tokio::test(start_paused = true)]
    async fn exactly_the_permitted_gets_are_in_flight() {
        for permits in [32, 1] {
            let (slow, store, objects) = slow_store(&[1_000], None).await;
            run(
                &store,
                &objects,
                &config(&[Cell::Range(10)], 100, permits, 1),
            )
            .await
            .expect("run");
            assert_eq!(slow.max_open.load(Ordering::SeqCst), permits);
            assert_eq!(slow.gets.load(Ordering::SeqCst), 100);
        }
    }

    /// 64 GETs of 10 ms at 32 permits are two waves: 20 ms of wall a round,
    /// 0.3125 ms of wall a GET, and still 10 ms of latency.
    #[tokio::test(start_paused = true)]
    async fn wall_per_get_is_not_the_latency_and_wall_is_not_their_sum() {
        let (_, store, objects) = slow_store(&[1_000], None).await;
        let report = run(&store, &objects, &config(&[Cell::Range(500)], 64, 32, 2))
            .await
            .expect("run");
        let cell = &report.cells[0];
        let round = Figures {
            requests_completed: 64,
            eligible_objects: 1,
            bytes_received: 32_000,
            wall_s: 0.02,
            wall_per_get_ms: 0.3125,
            wall_per_gb_s: 625.0,
            latency_first_byte_ms_median: 5.0,
            latency_first_byte_ms_p90: 5.0,
            latency_first_byte_ms_p99: 5.0,
            latency_last_byte_ms_median: 10.0,
            latency_last_byte_ms_p90: 10.0,
            latency_last_byte_ms_p99: 10.0,
            completed_calls: 64,
            http_attempts: 64,
        };
        assert_eq!(cell.rounds[0].figures, round);
        assert_eq!(cell.rounds[1].figures, round);
        assert_eq!(
            cell.all_rounds,
            Figures {
                requests_completed: 128,
                bytes_received: 64_000,
                wall_s: 0.04,
                completed_calls: 128,
                http_attempts: 128,
                ..round
            }
        );
    }

    #[test]
    fn quantiles_are_nearest_rank() {
        let nanos: Vec<u64> = (1..=200).map(|ms| ms * 1_000_000).collect();
        assert_eq!(quantile_ms(&nanos, 50), 100.0);
        assert_eq!(quantile_ms(&nanos, 90), 180.0);
        assert_eq!(quantile_ms(&nanos, 99), 198.0);
        assert_eq!(quantile_ms(&nanos[..1], 50), 1.0);
        assert_eq!(quantile_ms(&nanos[..3], 50), 2.0);
    }

    /// Each latency figure holds its own quantile of its own duration, a
    /// round's figures come from that round alone, and the printed name of a
    /// figure carries the value the JSON gives under that name.
    #[test]
    fn each_latency_figure_is_its_own_quantile_of_its_own_rounds() {
        // GET `i` has its headers after `i` ms and its last byte at 1,000 + `i`.
        let cell_run = |ms: std::ops::RangeInclusive<u64>| CellRun {
            samples: ms
                .map(|i| Sample {
                    issued: 7,
                    first_byte: 7 + i * 1_000_000,
                    last_byte: 7 + (1_000 + i) * 1_000_000,
                    bytes: 10,
                })
                .collect(),
            wall_nanos: 1,
            completed_calls: 100,
            http_attempts: 100,
        };
        let (one, two) = (cell_run(1..=100), cell_run(101..=200));
        for (runs, first, last) in [
            (&[&one][..], [50.0, 90.0, 99.0], [1_050.0, 1_090.0, 1_099.0]),
            (&[&two], [150.0, 190.0, 199.0], [1_150.0, 1_190.0, 1_199.0]),
            (
                &[&one, &two],
                [100.0, 180.0, 198.0],
                [1_100.0, 1_180.0, 1_198.0],
            ),
        ] {
            let f = Figures::from_runs(1, runs);
            assert_eq!(
                [
                    f.latency_first_byte_ms_median,
                    f.latency_first_byte_ms_p90,
                    f.latency_first_byte_ms_p99,
                ],
                first
            );
            assert_eq!(
                [
                    f.latency_last_byte_ms_median,
                    f.latency_last_byte_ms_p90,
                    f.latency_last_byte_ms_p99,
                ],
                last
            );
            let json = serde_json::to_value(&f).expect("json");
            for (name, value) in f.named() {
                assert_eq!(json[name].as_f64(), Some(value), "{name}");
            }
        }
    }

    /// A request the client repeated is an attempt, not a completed GET.
    #[tokio::test(start_paused = true)]
    async fn a_retry_is_an_attempt_and_not_a_completed_request() {
        let (_, store, objects) = slow_store(&[1_000], Some(Fault::RetryEach)).await;
        let cells = [Cell::Range(600), Cell::Range(700)];
        let report = run(&store, &objects, &config(&cells, 8, 4, 1))
            .await
            .expect("run");
        for (cell, bytes) in report.cells.iter().zip([4_800, 5_600]) {
            let f = &cell.all_rounds;
            assert_eq!(
                (f.requests_completed, f.completed_calls, f.http_attempts),
                (8, 8, 16)
            );
            assert_eq!(f.bytes_received, bytes);
            assert_eq!(f.wall_per_get_ms, 2.5);
        }
    }

    /// With one round of 8 GETs a cell, GET 9 is cell 20's.
    #[tokio::test(start_paused = true)]
    async fn a_short_or_failed_get_ends_the_run_and_names_the_cell() {
        let cells = [Cell::Range(10), Cell::Range(20), Cell::Range(30)];
        for (fault, want) in [
            (Fault::Short(9), "returned 19 bytes, not 20"),
            (Fault::Fail(9), "injected"),
        ] {
            let (slow, store, objects) = slow_store(&[1_000], Some(fault)).await;
            let err = run(&store, &objects, &config(&cells, 8, 2, 1))
                .await
                .expect_err("the run fails");
            assert!(err.starts_with("cell 20 round 1: GET o/0 "), "{err}");
            assert!(err.contains(want), "{err}");
            assert!(slow.gets.load(Ordering::SeqCst) < 16, "cell 30 never ran");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_object_smaller_than_the_range_is_not_read() {
        let (slow, store, objects) = slow_store(&[99, 100, 0, 5_000], None).await;
        let report = run(&store, &objects, &config(&[Cell::Range(100)], 64, 8, 1))
            .await
            .expect("run");
        assert_eq!(report.cells[0].all_rounds.eligible_objects, 2);
        let read: BTreeSet<String> = slow.read.lock().expect("read log").drain(..).collect();
        assert_eq!(read.into_iter().collect::<Vec<_>>(), ["o/1", "o/3"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_cell_with_no_eligible_object_is_refused_before_any_get() {
        let (slow, store, objects) = slow_store(&[50, 99, 10], None).await;
        let cells = [Cell::Range(10), Cell::Range(100)];
        let err = run(&store, &objects, &config(&cells, 4, 2, 1))
            .await
            .expect_err("refused");
        assert_eq!(
            err,
            "cell 100 has no eligible object: the largest object is o/1 at 99 bytes"
        );
        assert_eq!(slow.gets.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn the_probe_store_refuses_a_put() {
        let memory = Arc::new(MemoryStore::new());
        let store = ProbeStore::new(
            Arc::clone(&memory) as Arc<dyn ObjectStoreBackend>,
            Arc::new(StoreMetrics::default()),
            false,
        );
        let backend = store.backend();
        let put = backend
            .put("o/new", Bytes::from_static(b"x"), PutOptions::default())
            .await;
        assert!(matches!(put, Err(StoreError::ReadOnly { .. })), "{put:?}");
        let delete = backend.delete("o/new").await;
        assert!(matches!(delete, Err(StoreError::ReadOnly { .. })));
        assert!(matches!(
            memory.head("o/new").await,
            Err(StoreError::NotFound)
        ));
    }

    /// The listing is paged to its end, overlapping prefixes give a key once,
    /// and a prefix that is empty or holds nothing is refused.
    #[tokio::test(start_paused = true)]
    async fn the_listing_is_whole_and_each_key_is_listed_once() {
        let (_, store, objects) = slow_store(&[1, 2, 3, 4, 5], None).await;
        assert_eq!(objects, super::tests::objects(&[1, 2, 3, 4, 5]));
        let list = |prefixes: &[&str]| {
            let prefixes: Vec<String> = prefixes.iter().map(|p| p.to_string()).collect();
            let store = store.clone();
            async move { list_objects(&store, &prefixes).await }
        };
        assert_eq!(list(&["o/", "o/3"]).await.expect("list").0, objects);
        let err = list(&["o/", "none/"]).await.expect_err("nothing there");
        assert_eq!(err, "prefix none/ holds no object");
        assert!(list(&[""]).await.is_err());
    }

    /// `check` refuses a report with a round missing, a round twice, a count
    /// or byte figure off by one, too few attempts or a figure with no value.
    #[tokio::test(start_paused = true)]
    async fn check_refuses_a_report_that_misses_its_plan() {
        let (_, store, objects) = slow_store(&[1_000], None).await;
        let config = config(&[Cell::Range(10), Cell::Whole], 4, 2, 2);
        let plan = plan(&objects, &config).expect("plan");
        let good = run(&store, &objects, &config).await.expect("run");
        check(&good, &plan, &config, true).expect("the report as run");
        type Edit = fn(&mut ProbeReport);
        let edits: [(&str, Edit); 7] = [
            ("figures under", |r| {
                r.cells[1].rounds.pop();
            }),
            ("figures under", |r| r.cells[1].rounds[1].round = 1),
            ("requests_completed is 5, not 4", |r| {
                r.cells[0].rounds[1].figures.requests_completed += 1
            }),
            ("completed_calls is 9, not 8", |r| {
                r.cells[0].all_rounds.completed_calls += 1
            }),
            ("bytes_received is 3999, not 4000", |r| {
                r.cells[1].rounds[0].figures.bytes_received -= 1
            }),
            ("http_attempts is 3", |r| {
                r.cells[0].rounds[0].figures.http_attempts -= 1
            }),
            ("figure 10.all.wall_per_gb_s is NaN", |r| {
                r.cells[0].all_rounds.wall_per_gb_s = f64::NAN
            }),
        ];
        for (want, edit) in edits {
            let mut bad = good.clone();
            edit(&mut bad);
            let err = check(&bad, &plan, &config, true).expect_err(want);
            assert!(err.contains(want), "{err}");
        }
    }
}
