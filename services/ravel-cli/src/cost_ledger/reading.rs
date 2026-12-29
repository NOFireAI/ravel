//! What the ledger reads off two scrapes: the families, which of them must be
//! there, and the difference of each series.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use ravel_object_store::instrument::{StoreErrorClass, StoreOp};
use ravel_object_store::{AttemptKind, StoreTask};

use super::scrape::{CountError, Labels, Scrape, ScrapeError, Series};

pub const CALLS: Family = family("ravel_store_calls_total", &["op", "task"]);
pub const ATTEMPTS: Family = family("ravel_store_attempts_total", &["op", "task", "kind"]);
pub const ERRORS: Family = family("ravel_store_errors_total", &["op", "task", "error_kind"]);
pub const BYTES: Family = family("ravel_store_bytes_total", &["op", "task"]);
/// The four counts that a store may not have. A series of them that is absent
/// from both scrapes is a figure nobody counted, not a zero.
pub const RETRIES: Family = family("ravel_store_retries_total", &["op", "task"]);
pub const CANCELLED: Family = family("ravel_store_cancelled_total", &["op", "task"]);
pub const WIRE_SENT: Family = family("ravel_store_wire_bytes_sent_total", &["op", "task"]);
pub const WIRE_RECEIVED: Family = family("ravel_store_wire_bytes_received_total", &["op", "task"]);
pub const CONTROL_PLANE: Family = family("ravel_store_control_plane_requests_total", &[]);

/// Rows, whatever the signal calls them. Counted when a shard buffer takes
/// them, which is as near as `/metrics` comes to a count of acknowledged rows.
pub const ROWS: Family = family("ravel_ingest_buffered_items_total", &["signal"]);
pub const PROBES: Family = family("ravel_ingest_idempotency_probe_gets_total", &["signal"]);
pub const QUERIES: Family = family(
    "ravel_query_queries_total",
    &["tenant_hash", "workload_class"],
);

/// The trigger, and its families of data objects and of their bytes.
pub const DATA_PUTS: [(&str, Family, Family); 6] = [
    (
        "size",
        family("ravel_ingest_data_puts_by_size_total", &["signal"]),
        family("ravel_ingest_data_put_bytes_by_size_total", &["signal"]),
    ),
    (
        "age",
        family("ravel_ingest_data_puts_by_age_total", &["signal"]),
        family("ravel_ingest_data_put_bytes_by_age_total", &["signal"]),
    ),
    (
        "age_adaptive",
        family("ravel_ingest_data_puts_by_age_adaptive_total", &["signal"]),
        family(
            "ravel_ingest_data_put_bytes_by_age_adaptive_total",
            &["signal"],
        ),
    ),
    (
        "age_floor",
        family("ravel_ingest_data_puts_by_age_floor_total", &["signal"]),
        family(
            "ravel_ingest_data_put_bytes_by_age_floor_total",
            &["signal"],
        ),
    ),
    (
        "arrival",
        family("ravel_ingest_data_puts_by_arrival_total", &["signal"]),
        family("ravel_ingest_data_put_bytes_by_arrival_total", &["signal"]),
    ),
    (
        "manual",
        family("ravel_ingest_data_puts_manual_total", &["signal"]),
        family("ravel_ingest_data_put_bytes_manual_total", &["signal"]),
    ),
];

pub const SIGNALS: [&str; 3] = ["metrics", "logs", "spans"];
/// Metrics requests take no idempotency key.
pub const PROBE_SIGNALS: [&str; 2] = ["logs", "spans"];

/// A metric family and the labels its series have beside `mode`.
#[derive(Debug, Clone, Copy)]
pub struct Family {
    pub name: &'static str,
    labels: &'static [&'static str],
}

const fn family(name: &'static str, labels: &'static [&'static str]) -> Family {
    Family { name, labels }
}

/// Which of the two scrapes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Before,
    After,
}

impl fmt::Display for Side {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Side::Before => "--before",
            Side::After => "--after",
        })
    }
}

/// Why two scrapes give no ledger.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ReadingError {
    #[error("{side}: {error}")]
    Scrape { side: Side, error: ScrapeError },
    #[error("{side}: no ravel_ sample has a mode label, so this is no scrape of ravel-server")]
    NoMode { side: Side },
    #[error("{side}: the scrape holds the modes {}; pick one with --mode", .modes.join(", "))]
    SeveralModes { side: Side, modes: Vec<String> },
    #[error("{side}: no sample has mode {mode:?}; the scrape holds {}", .modes.join(", "))]
    ModeAbsent {
        side: Side,
        mode: String,
        modes: Vec<String>,
    },
    #[error("--before is a scrape of mode {before:?} and --after of mode {after:?}")]
    ModeDiffers { before: String, after: String },
    #[error("the two scrapes are of different builds: --before has {before}, --after has {after}")]
    BuildDiffers { before: String, after: String },
    #[error("--after was scraped before --before: {after} is less than {before} (Unix ms)")]
    OutOfOrder { before: i64, after: i64 },
    #[error("{side}: the family {family} is missing")]
    FamilyMissing { side: Side, family: &'static str },
    #[error("{side}: the series {series} is missing")]
    SeriesMissing { side: Side, series: Series },
    #[error("{side}: the series {series} is missing, and the other scrape has it")]
    SeriesInOneScrape { side: Side, series: Series },
    #[error("{side}: the file is larger than {} MiB, the most a scrape may have", .limit >> 20)]
    TooLarge { side: Side, limit: u64 },
    #[error("{side}: the ledger does not know the series {series}: {problem}")]
    UnknownSeries {
        side: Side,
        series: Series,
        problem: String,
    },
    #[error("{side}: {series} has the value {value}: {error}")]
    NotACount {
        side: Side,
        series: Series,
        value: String,
        error: CountError,
    },
    #[error(
        "the counter {series} fell from {before} to {after}: the process restarted between the \
         two scrapes, or the files are swapped"
    )]
    Fell {
        series: Series,
        before: u64,
        after: u64,
    },
}

/// Whether the ledger knows a label value. A tenant hash and a workload class
/// are taken as they come: the first is summed over, the second only printed.
fn known(label: &str, value: &str) -> bool {
    match label {
        "op" => StoreOp::ALL.iter().any(|op| op.name() == value),
        "task" => StoreTask::ALL.iter().any(|task| task.name() == value),
        "kind" => AttemptKind::ALL.iter().any(|kind| kind.name() == value),
        "error_kind" => StoreErrorClass::ALL
            .iter()
            .any(|class| class.name() == value),
        "signal" => SIGNALS.contains(&value),
        _ => true,
    }
}

/// The label values of a series, in the order of [`Family::labels`].
type Key = Vec<String>;

fn key(values: &[&str]) -> Key {
    values.iter().map(|value| value.to_string()).collect()
}

/// The samples of one process mode in the two scrapes.
#[derive(Debug)]
pub struct Reading {
    before: Scrape,
    after: Scrape,
    pub mode: String,
    pub before_ms: Option<i64>,
    pub after_ms: Option<i64>,
}

impl Reading {
    pub fn new(before: Scrape, after: Scrape, mode: Option<&str>) -> Result<Self, ReadingError> {
        let before_mode = pick_mode(Side::Before, &before, mode)?;
        let after_mode = pick_mode(Side::After, &after, mode)?;
        if before_mode != after_mode {
            return Err(ReadingError::ModeDiffers {
                before: before_mode,
                after: after_mode,
            });
        }
        let mode = before_mode;
        let (before_build, after_build) = (build(&before, &mode), build(&after, &mode));
        if before_build != after_build {
            return Err(ReadingError::BuildDiffers {
                before: before_build,
                after: after_build,
            });
        }
        let (before_ms, after_ms) = (scraped_at(&before, &mode), scraped_at(&after, &mode));
        if let (Some(before), Some(after)) = (before_ms, after_ms)
            && after < before
        {
            return Err(ReadingError::OutOfOrder { before, after });
        }
        Ok(Reading {
            before,
            after,
            mode,
            before_ms,
            after_ms,
        })
    }

    /// Whether either scrape has a series of `family` for the mode.
    pub fn in_either(&self, family: &Family) -> bool {
        [&self.before, &self.after]
            .into_iter()
            .flat_map(|scrape| scrape.samples(family.name))
            .any(|sample| sample.labels.get("mode") == Some(&self.mode))
    }

    /// A family that both scrapes must have, with every series of `dense` in
    /// both. Any other series may start between the scrapes, from zero: the
    /// server renders it once it has a count.
    pub fn needed<'a>(
        &self,
        family: &Family,
        dense: impl IntoIterator<Item = Vec<&'a str>>,
    ) -> Result<BTreeMap<Key, u64>, ReadingError> {
        for (side, scrape) in [(Side::Before, &self.before), (Side::After, &self.after)] {
            if !scrape.has(family.name) {
                return Err(ReadingError::FamilyMissing {
                    side,
                    family: family.name,
                });
            }
        }
        let before = self.counts(Side::Before, family)?;
        let after = self.counts(Side::After, family)?;
        let missing = |side, key: &Key| ReadingError::SeriesMissing {
            side,
            series: self.series(family, key),
        };
        for key in dense {
            let key = self::key(&key);
            if !before.contains_key(&key) {
                return Err(missing(Side::Before, &key));
            }
            if !after.contains_key(&key) {
                return Err(missing(Side::After, &key));
            }
        }
        // A series does not go away while the process runs.
        if let Some(key) = before.keys().find(|key| !after.contains_key(*key)) {
            return Err(missing(Side::After, key));
        }
        after
            .into_iter()
            .map(|(key, after)| {
                let before = before.get(&key).copied().unwrap_or(0);
                let difference = self.difference(family, &key, before, after)?;
                Ok((key, difference))
            })
            .collect()
    }

    /// A family that a store may not count. A series is in both scrapes or in
    /// neither: what records into a store is fixed when the process builds it.
    pub fn counted(&self, family: &Family) -> Result<BTreeMap<Key, u64>, ReadingError> {
        let before = self.counts(Side::Before, family)?;
        let after = self.counts(Side::After, family)?;
        let one_sided = |side, key: &Key| ReadingError::SeriesInOneScrape {
            side,
            series: self.series(family, key),
        };
        if let Some(key) = before.keys().find(|key| !after.contains_key(*key)) {
            return Err(one_sided(Side::After, key));
        }
        after
            .into_iter()
            .map(|(key, after)| {
                let before = *before
                    .get(&key)
                    .ok_or_else(|| one_sided(Side::Before, &key))?;
                let difference = self.difference(family, &key, before, after)?;
                Ok((key, difference))
            })
            .collect()
    }

    fn difference(
        &self,
        family: &Family,
        key: &Key,
        before: u64,
        after: u64,
    ) -> Result<u64, ReadingError> {
        after.checked_sub(before).ok_or_else(|| ReadingError::Fell {
            series: self.series(family, key),
            before,
            after,
        })
    }

    fn series(&self, family: &Family, key: &Key) -> Series {
        let mut labels: Labels = family
            .labels
            .iter()
            .map(|label| label.to_string())
            .zip(key.iter().cloned())
            .collect();
        labels.insert("mode".to_string(), self.mode.clone());
        Series {
            family: family.name.to_string(),
            labels,
        }
    }

    fn counts(&self, side: Side, family: &Family) -> Result<BTreeMap<Key, u64>, ReadingError> {
        let scrape = match side {
            Side::Before => &self.before,
            Side::After => &self.after,
        };
        let mut counts = BTreeMap::new();
        for sample in scrape.samples(family.name) {
            if sample.labels.get("mode") != Some(&self.mode) {
                continue;
            }
            let series = || Series {
                family: family.name.to_string(),
                labels: sample.labels.clone(),
            };
            let unknown = |problem| ReadingError::UnknownSeries {
                side,
                series: series(),
                problem,
            };
            let mut key = Vec::with_capacity(family.labels.len());
            for label in family.labels {
                let value = sample
                    .labels
                    .get(*label)
                    .ok_or_else(|| unknown(format!("it has no {label} label")))?;
                if !known(label, value) {
                    return Err(unknown(format!("{value:?} is no {label} it can place")));
                }
                key.push(value.clone());
            }
            if let Some(extra) = sample
                .labels
                .keys()
                .find(|name| *name != "mode" && !family.labels.contains(&name.as_str()))
            {
                return Err(unknown(format!(
                    "the label {extra} is not one of the family"
                )));
            }
            let count = sample.count().map_err(|error| ReadingError::NotACount {
                side,
                series: series(),
                value: sample.value.clone(),
                error,
            })?;
            // The labels are the key and `mode`, and a scrape has a series once.
            counts.insert(key, count);
        }
        Ok(counts)
    }
}

fn pick_mode(side: Side, scrape: &Scrape, wanted: Option<&str>) -> Result<String, ReadingError> {
    let modes: BTreeSet<&String> = scrape
        .families()
        .filter(|(name, _)| name.starts_with("ravel_"))
        .flat_map(|(_, samples)| samples)
        .filter_map(|sample| sample.labels.get("mode"))
        .collect();
    let modes: Vec<String> = modes.into_iter().cloned().collect();
    match (wanted, modes.as_slice()) {
        (_, []) => Err(ReadingError::NoMode { side }),
        (Some(wanted), _) if modes.iter().any(|mode| mode == wanted) => Ok(wanted.to_string()),
        (Some(wanted), _) => Err(ReadingError::ModeAbsent {
            side,
            mode: wanted.to_string(),
            modes,
        }),
        (None, [mode]) => Ok(mode.clone()),
        (None, _) => Err(ReadingError::SeveralModes { side, modes }),
    }
}

/// The `*_build_info` series of a scrape, the usual way for a process to name
/// its build. `ravel-server` renders none today, and then this is the same text
/// for both scrapes.
fn build(scrape: &Scrape, mode: &str) -> String {
    let series: BTreeSet<String> = scrape
        .families()
        .filter(|(name, _)| name.ends_with("_build_info"))
        .flat_map(|(name, samples)| samples.iter().map(move |sample| (name, sample)))
        .filter(|(_, sample)| sample.labels.get("mode").is_none_or(|m| m == mode))
        .map(|(name, sample)| {
            Series {
                family: name.to_string(),
                labels: sample.labels.clone(),
            }
            .to_string()
        })
        .collect();
    if series.is_empty() {
        return "no build_info series".to_string();
    }
    series.into_iter().collect::<Vec<_>>().join(" ")
}

/// The latest timestamp on a sample of `mode`.
fn scraped_at(scrape: &Scrape, mode: &str) -> Option<i64> {
    scrape
        .families()
        .filter(|(name, _)| name.starts_with("ravel_"))
        .flat_map(|(_, samples)| samples)
        .filter(|sample| sample.labels.get("mode").is_some_and(|m| m == mode))
        .filter_map(|sample| sample.timestamp_ms)
        .max()
}
