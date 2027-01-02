//! The whole run: fixture, write rate, cells, extra repetitions, report.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::fixture::{FixtureIndex, ensure_fixture};
use super::load::{
    self, CellLoad, CellRun, LINES_PER_WRITE, POINTS_PER_WRITE, host_before, run_cell,
};
use super::report::{Report, wants_more};
use super::server::{Ready, ServerProcess};
use super::{Arm, Cell, TrialConfig, TrialSignal, WRITE_TARGET_CORES, Writes};
use crate::saturation::HostStamp;

/// Rate the calibration starts from, in writes a second.
const FIRST_RATE: f64 = 20.0;
/// How near [`WRITE_TARGET_CORES`] the calibrated rate must come, relative.
const RATE_TOLERANCE: f64 = 0.10;
const RATE_ATTEMPTS: usize = 6;
const CALIBRATION_WARMUP: Duration = Duration::from_secs(4);
const CALIBRATION_WINDOW: Duration = Duration::from_secs(12);

struct Trial<'a> {
    config: &'a TrialConfig,
    exe: &'a Path,
    fixture: Arc<FixtureIndex>,
    runtime: &'a tokio::runtime::Runtime,
    /// What the first server came up as.
    server: Option<Ready>,
}

impl Trial<'_> {
    fn cell(&mut self, cell: Cell, load: &CellLoad) -> anyhow::Result<CellRun> {
        let host = host_before(load.patience)?;
        let server =
            ServerProcess::start(self.exe, cell.arm.read_permits(), &self.config.fixture_dir)?;
        self.server.get_or_insert_with(|| server.ready.clone());
        run_cell(cell, load, server, &self.fixture, self.runtime, host).with_context(|| cell.name())
    }

    /// [`Self::cell`] of repetition `repetition`, with a line on stderr.
    fn cell_logged(
        &mut self,
        cell: Cell,
        load: &CellLoad,
        repetition: usize,
        started: Instant,
    ) -> anyhow::Result<CellRun> {
        let run = self.cell(cell, load)?;
        eprintln!(
            "{:>5.0} s rep {repetition} {:<22} {:>4} queries p50 {:>8.1} ms, {:>6} acks p99 \
             {:>8.1} ms, healthz max {:>6.1} ms, peak {:>5.0} MiB, other {:.2} cores",
            started.elapsed().as_secs_f64(),
            cell.name(),
            run.queries.len(),
            ms(&run.queries, 0.5),
            run.acks.len(),
            ms(&run.acks, 0.99),
            run.health_healthz.max_ms.unwrap_or(f64::NAN),
            run.rss_peak_mib,
            run.other_cpu_cores,
        );
        Ok(run)
    }

    /// Cores a server with one permit uses for writes alone at `rate`.
    fn write_cores(&mut self, writes: Writes, rate: f64) -> anyhow::Result<f64> {
        let cell = Cell {
            arm: Arm::One,
            clients: 0,
            writes,
        };
        let load = CellLoad {
            warmup: CALIBRATION_WARMUP.min(self.config.warmup),
            window: CALIBRATION_WINDOW.min(self.config.window),
            write_rate: rate,
            patience: self.config.patience,
        };
        let run = self.cell(cell, &load)?;
        if run.writes_refused + run.writes_failed > 0 {
            bail!(
                "{} writes refused and {} failed at {rate:.1} a second with no query",
                run.writes_refused,
                run.writes_failed
            );
        }
        Ok(run.server_cpu_s / run.window_s)
    }

    /// The rate at which strict writes alone use [`WRITE_TARGET_CORES`].
    fn calibrate(&mut self) -> anyhow::Result<f64> {
        let mut rate = FIRST_RATE;
        for _ in 0..RATE_ATTEMPTS {
            let cores = self.write_cores(Writes::Strict, rate)?;
            eprintln!("calibration: {rate:.1} strict writes a second use {cores:.3} cores");
            if (cores / WRITE_TARGET_CORES - 1.0).abs() <= RATE_TOLERANCE {
                return Ok(rate);
            }
            rate *= (WRITE_TARGET_CORES / cores.max(0.001)).clamp(0.2, 10.0);
        }
        bail!("no write rate used {WRITE_TARGET_CORES} cores in {RATE_ATTEMPTS} attempts")
    }
}

fn host_stamp(load_cores: &str) -> Value {
    let host = HostStamp::detect();
    let first = |file: &str, key: &str| {
        std::fs::read_to_string(file).ok().and_then(|text| {
            text.lines()
                .find(|l| l.starts_with(key))
                .and_then(|l| l.split_once(':'))
                .map(|(_, v)| v.trim().to_owned())
        })
    };
    json!({
        "arch": host.arch,
        "cpu": first("/proc/cpuinfo", "model name"),
        "mem_total_kib": host.mem_total_kib,
        "load_cores": load_cores,
    })
}

/// What a trial has done so far: what a part of it leaves for the next.
#[derive(Serialize, Deserialize)]
struct Progress {
    /// What the parts must agree on.
    settings: Value,
    /// Invocations so far, and the time they took together.
    parts: usize,
    spent: Duration,
    /// The write rate and, by write mode, the cores writes alone used.
    rate: Option<f64>,
    alone: BTreeMap<String, f64>,
    /// What the first server came up as.
    server: Option<Ready>,
    /// Every cell to run with its repetition, in order. `runs` holds the
    /// results of the first ones.
    queue: Vec<(usize, Cell)>,
    runs: Vec<CellRun>,
}

impl Progress {
    /// The progress in the config's file, or a trial not yet begun.
    fn resume(config: &TrialConfig, exe: &Path) -> anyhow::Result<Progress> {
        let exe = std::fs::metadata(exe)?;
        let settings = json!({
            "fixture": config.fixture,
            "clients": config.clients,
            "writes": config.writes,
            "control_clients": config.control_clients,
            "repetitions": config.repetitions,
            "max_extra_repetitions": config.max_extra_repetitions,
            "warmup": config.warmup,
            "window": config.window,
            "write_rate": config.write_rate,
            "budget": config.budget,
            "exe_bytes": exe.len(),
            "exe_modified": exe.modified()?,
        });
        if let Some(parts) = &config.parts
            && parts.progress_file.exists()
        {
            let text = std::fs::read(&parts.progress_file)?;
            let progress: Progress = serde_json::from_slice(&text)
                .with_context(|| format!("read {}", parts.progress_file.display()))?;
            ensure!(
                progress.settings == settings,
                "{} holds a trial with other settings or of another build",
                parts.progress_file.display()
            );
            return Ok(progress);
        }
        Ok(Progress {
            settings,
            parts: 0,
            spent: Duration::ZERO,
            rate: None,
            alone: BTreeMap::new(),
            server: None,
            queue: (0..config.repetitions)
                .flat_map(|r| config.cells(r).into_iter().map(move |cell| (r, cell)))
                .collect(),
            runs: Vec::new(),
        })
    }

    /// Writes the progress to the config's file, if it has one, by a rename,
    /// so a part that dies leaves the last complete state.
    fn save(&self, config: &TrialConfig) -> anyhow::Result<()> {
        let Some(parts) = &config.parts else {
            return Ok(());
        };
        let partial = parts.progress_file.with_extension("partial");
        std::fs::write(&partial, serde_json::to_vec(self)?)?;
        std::fs::rename(&partial, &parts.progress_file)?;
        Ok(())
    }

    /// Extra repetitions queued for the control cells under `writes`.
    fn extra(&self, config: &TrialConfig, writes: Writes) -> usize {
        self.queue
            .iter()
            .filter(|(r, c)| {
                *r >= config.repetitions && c.writes == writes && c.arm == Arm::Control
            })
            .count()
    }

    /// Queues one more repetition of the control cells of each write mode that
    /// needs one and has room for it. Repetitions beyond the planned ones go
    /// only to the cells with a control, the ones whose noise is known.
    fn queue_extra(&mut self, config: &TrialConfig) {
        let Some(control_clients) = config.control_clients else {
            return;
        };
        let one_set = cell_time(config) * 3;
        let now = Report::new(config, Value::Null, &self.runs);
        let mut ends = self.spent;
        for &writes in &config.writes {
            let n = self.extra(config, writes);
            if n < config.max_extra_repetitions
                && ends + one_set <= config.budget
                && wants_more(&now, control_clients, writes)
            {
                ends += one_set;
                let repetition = config.repetitions + n;
                let cells = config.arms(repetition, control_clients, writes);
                self.queue
                    .extend(cells.into_iter().map(|c| (repetition, c)));
            }
        }
    }
}

/// Time to allow for a cell, its server's start and its drain included, on a
/// quiet host.
fn cell_time(config: &TrialConfig) -> Duration {
    config.warmup + config.window + Duration::from_secs(10)
}

/// Runs the trial, or the next part of it. `exe` is started as the server
/// process of every cell, and `load_cores` is the list this process was limited
/// to. `None` when cells are left for another part.
pub fn run_trial(
    config: &TrialConfig,
    exe: &Path,
    load_cores: &str,
) -> anyhow::Result<Option<Report>> {
    let started = Instant::now();
    let mut progress = Progress::resume(config, exe)?;
    progress.parts += 1;
    let before = progress.spent;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .thread_name("read-permits-load")
        .build()?;
    let fixture = Arc::new(ensure_fixture(
        &config.fixture_dir,
        config.fixture,
        &runtime,
    )?);
    eprintln!(
        "fixture: {}, after {:.0} s",
        fixture.stamp,
        started.elapsed().as_secs_f64()
    );
    let mut trial = Trial {
        config,
        exe,
        fixture: Arc::clone(&fixture),
        runtime: &runtime,
        server: progress.server.take(),
    };
    let rate = match progress.rate {
        Some(rate) => rate,
        None => {
            let rate = match config.write_rate {
                Some(rate) => rate,
                None => trial.calibrate()?,
            };
            for &writes in config.writes.iter().filter(|w| **w != Writes::None) {
                let cores = trial.write_cores(writes, rate)?;
                progress.alone.insert(writes.name().to_owned(), cores);
            }
            progress.rate = Some(rate);
            rate
        }
    };
    let load = CellLoad {
        warmup: config.warmup,
        window: config.window,
        write_rate: rate,
        patience: config.patience,
    };
    let mut cells_here = 0;
    loop {
        if progress.runs.len() == progress.queue.len() {
            progress.queue_extra(config);
        }
        let Some(&(repetition, cell)) = progress.queue.get(progress.runs.len()) else {
            break;
        };
        if let Some(parts) = &config.parts
            && cells_here > 0
            && started.elapsed() + cell_time(config) > parts.length
        {
            eprintln!(
                "{} of {} cells done",
                progress.runs.len(),
                progress.queue.len()
            );
            return Ok(None);
        }
        let run = trial.cell_logged(cell, &load, repetition, started)?;
        progress.runs.push(run);
        cells_here += 1;
        progress.server.clone_from(&trial.server);
        progress.spent = before + started.elapsed();
        progress.save(config)?;
    }
    let server = progress.server.as_ref().context("no server was started")?;
    let extra: serde_json::Map<String, Value> = config
        .writes
        .iter()
        .map(|w| (w.name().to_owned(), json!(progress.extra(config, *w))))
        .collect();
    let signal = config.fixture.signal();
    let (per_write, size) = match signal {
        TrialSignal::Metrics => ("points_per_write", POINTS_PER_WRITE),
        TrialSignal::Logs => ("lines_per_write", LINES_PER_WRITE),
    };
    let stamp = json!({
        "signal": signal.name(),
        "host": host_stamp(load_cores),
        "server": server,
        "fixture": fixture.stamp,
        "writes": {
            "rate_per_s": rate,
            per_write: size,
            "max_in_flight": load::MAX_WRITES_IN_FLIGHT,
            "server_cores_writes_alone": progress.alone,
        },
        "warmup_s": config.warmup.as_secs_f64(),
        "window_s": config.window.as_secs_f64(),
        "repetitions": config.repetitions,
        "extra_repetitions": extra,
        "invocations": progress.parts,
        "run_wall_s": progress.spent.as_secs_f64().round(),
    });
    Ok(Some(Report::new(config, stamp, &progress.runs)))
}

fn ms(samples: &[Duration], q: f64) -> f64 {
    crate::ingest_query_trial::percentile(samples, q).map_or(f64::NAN, |d| d.as_secs_f64() * 1000.0)
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::super::fixture::{FixtureConfig, FixtureShape};
    use super::super::report::tests::a_run;
    use super::*;

    const CLIENTS: usize = 16;

    fn config(writes: &[Writes], budget: Duration) -> TrialConfig {
        TrialConfig {
            fixture: FixtureShape::from(&FixtureConfig::PRODUCTION),
            fixture_dir: std::path::PathBuf::new(),
            clients: vec![CLIENTS],
            writes: writes.to_vec(),
            control_clients: Some(CLIENTS),
            repetitions: 1,
            max_extra_repetitions: 2,
            warmup: Duration::from_secs(5),
            window: Duration::from_secs(40),
            write_rate: Some(1.0),
            budget,
            parts: None,
            patience: Duration::ZERO,
            min_cores: 0,
        }
    }

    /// Runs every queued cell: 100 ms to every query and write, `control_ms`
    /// in the control, with enough samples for every percentile.
    fn run_queued(progress: &mut Progress, control_ms: u64) {
        for (_, cell) in progress.queue.iter().skip(progress.runs.len()) {
            let latency_ms = match cell.arm {
                Arm::Control => control_ms,
                Arm::One | Arm::Two => 100,
            };
            let mut run = a_run(*cell, latency_ms);
            run.queries = vec![Duration::from_millis(latency_ms); 200];
            run.acks.clone_from(&run.queries);
            progress.runs.push(run);
        }
    }

    /// A trial whose planned repetition is done.
    fn planned(config: &TrialConfig, control_ms: u64) -> Progress {
        let exe = std::env::current_exe().unwrap();
        let mut progress = Progress::resume(config, &exe).unwrap();
        assert_eq!(progress.queue.len(), 3 * config.writes.len());
        run_queued(&mut progress, control_ms);
        progress
    }

    /// The cells queued and not run.
    fn waiting(progress: &Progress) -> Vec<(usize, String)> {
        progress
            .queue
            .iter()
            .skip(progress.runs.len())
            .map(|(r, c)| (*r, c.name()))
            .collect()
    }

    /// The set of repetition `repetition` under `writes`, in running order.
    fn set(repetition: usize, writes: Writes) -> Vec<(usize, String)> {
        let mut arms = ["p1", "p2", "p1_control"];
        if repetition % 2 == 1 {
            arms.reverse();
        }
        arms.map(|arm| (repetition, format!("{arm}/c16/{}", writes.name())))
            .to_vec()
    }

    /// Both ratios are 1.0, 0.10 below the query limit: a control 20 % off
    /// leaves the line undecided and one 5 % off does not.
    #[test]
    fn a_noisy_control_queues_repetitions_until_the_cap_or_the_budget() {
        let hour = Duration::from_secs(3_600);
        let noisy = 120;

        let quiet_trial = config(&[Writes::None], hour);
        let mut quiet = planned(&quiet_trial, 105);
        quiet.queue_extra(&quiet_trial);
        assert_eq!(waiting(&quiet), []);

        // The cap of two stops a control that stays noisy.
        let capped = config(&[Writes::None], hour);
        let mut progress = planned(&capped, noisy);
        for repetition in [1, 2] {
            progress.queue_extra(&capped);
            assert_eq!(waiting(&progress), set(repetition, Writes::None));
            run_queued(&mut progress, noisy);
        }
        assert_eq!(progress.extra(&capped, Writes::None), 2);
        progress.queue_extra(&capped);
        assert_eq!(waiting(&progress), []);

        // A set is three cells of 55 s. It is queued when it ends on the
        // budget, and not when it ends past it.
        let one_set = Duration::from_secs(3 * 55);
        let spent = Duration::from_secs(1_000);
        for (budget, queued) in [
            (spent + one_set, set(1, Writes::None)),
            (spent + one_set - Duration::from_millis(1), Vec::new()),
        ] {
            let bounded = config(&[Writes::None], budget);
            let mut progress = planned(&bounded, noisy);
            progress.spent = spent;
            progress.queue_extra(&bounded);
            assert_eq!(waiting(&progress), queued, "{budget:?}");
        }

        // Two noisy write modes share what the budget leaves.
        let both = [Writes::None, Writes::Buffered];
        for (sets, queued) in [
            (1, set(1, Writes::None)),
            (2, [set(1, Writes::None), set(1, Writes::Buffered)].concat()),
        ] {
            let shared = config(&both, spent + one_set * sets);
            let mut progress = planned(&shared, noisy);
            progress.spent = spent;
            progress.queue_extra(&shared);
            assert_eq!(waiting(&progress), queued, "{sets} sets");
        }
    }
}
