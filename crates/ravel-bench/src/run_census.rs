//! Run-space census over RLOG L0 objects (issue #3853, M0).
//!
//! Measures, on a set of real L0 objects, the premise of run-space merge
//! and encode: how many attribute cells repeat one value over a run, and how
//! long those runs are. A *run* is the consecutive rows of one stream inside
//! one object, in the object's stored row order. A cell is a record
//! attribute `(name, type, value)`; the k-th occurrence of a `(name, type)`
//! in one record is its own column. A cell is *constant over its run* when
//! every row of the run carries that column with the same type-tagged value
//! (floats by bit pattern, so `-0.0` and `0.0` differ).
//!
//! Under a minimum run length `m`, a constant column of a run at least `m`
//! rows long is *admitted* in run form: `a` is the share of all cells that
//! sit in admitted columns, and `L` the mean length of the admitted column
//! runs (admitted cells over admitted column runs). The predicted CPU ratio
//! of a run-space route against today's is
//! `1 - SAVING x (a / SHARE) x (1 - 1 / L)`, with [`ABLATION_SAVING`] and
//! [`ABLATION_CONSTANT_SHARE`] taken from the synthetic ablation of
//! `benchmarks/rlog-compaction/run-space-ablation-2026-12-09.md`. That ratio
//! is a model, not a measurement.
//!
//! Distinct constant sets are counted in merge order, the order the L1
//! output holds the rows: `(stream, ts)`, ties by object then stored row.
//! Each row carries its run's constant set (the sorted constant cells of
//! the run) when its run is admitted at `m`, and none otherwise; a window
//! is [`SET_WINDOW_ROWS`] consecutive rows in that order, and only full
//! windows count unless no window is full.

use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::path::{Path, PathBuf};

use ravel_logseg::footer::{self, LogFooter};
use ravel_logseg::{AttrValue, LogRecord, LogSegError, Predicate, RlogConfig, RlogReader};
use ravel_types::logstream::LogStreamId;

/// The CPU share per row the synthetic ablation saved by dropping every
/// stream-constant cell: `1 - 0.515`.
pub const ABLATION_SAVING: f64 = 0.485;
/// The constant-cell share of the ablation's cluster bucket, rounded.
pub const ABLATION_CONSTANT_SHARE: f64 = 0.82;
/// The minimum run lengths the census reports.
pub const MIN_RUN_LENGTHS: [usize; 4] = [1, 2, 4, 8];
/// Rows per window for the distinct constant set count.
pub const SET_WINDOW_ROWS: usize = 8_192;

/// Why [`load_l0_dir`] refused a directory.
#[derive(Debug, thiserror::Error)]
pub enum L0DirError {
    /// The directory or a file in it could not be read.
    #[error("read {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    /// A `.rseg` file is not an RLOG object: its trailer or footer did not
    /// parse, or its rows did not decode.
    #[error("{path} is not an RLOG object: {source}")]
    NotRlog {
        path: PathBuf,
        #[source]
        source: LogSegError,
    },
    /// A `.rseg` file is an RLOG object above level 0.
    #[error("{path} is an RLOG level {level} object, not an L0 object")]
    NotL0 { path: PathBuf, level: u32 },
    /// A `.rseg` file belongs to another tenant or shard than the first.
    #[error("{path} is in another tenant or shard than the directory's first object")]
    MixedBucket { path: PathBuf },
    /// The directory holds no `.rseg` file.
    #[error("{dir} holds no .rseg object")]
    Empty { dir: PathBuf },
}

/// One L0 object read from a directory.
#[derive(Debug, Clone)]
pub struct L0File {
    pub path: PathBuf,
    pub bytes: Vec<u8>,
    pub footer: LogFooter,
}

/// Every `.rseg` file in `dir`, each checked to be an RLOG level-0 object of
/// one tenant and shard, sorted by writer, epoch and sequence. Files with
/// another extension (a manifest) are skipped and returned by name.
pub fn load_l0_dir(dir: &Path) -> Result<(Vec<L0File>, Vec<PathBuf>), L0DirError> {
    let io = |path: &Path| {
        let path = path.to_path_buf();
        move |source| L0DirError::Io { path, source }
    };
    let mut paths: Vec<PathBuf> = std::fs::read_dir(dir)
        .map_err(io(dir))?
        .map(|e| e.map(|e| e.path()).map_err(io(dir)))
        .collect::<Result<_, _>>()?;
    paths.sort();
    let mut files = Vec::new();
    let mut skipped = Vec::new();
    for path in paths {
        if !path.is_file() {
            continue;
        }
        if path.extension().and_then(|e| e.to_str()) != Some("rseg") {
            skipped.push(path);
            continue;
        }
        let bytes = std::fs::read(&path).map_err(io(&path))?;
        let footer = match footer::open(&bytes) {
            Ok(f) => f,
            Err(source) => return Err(L0DirError::NotRlog { path, source }),
        };
        if footer.level != 0 {
            return Err(L0DirError::NotL0 {
                path,
                level: footer.level,
            });
        }
        if let Some(first) = files.first().map(|f: &L0File| &f.footer)
            && (first.tenant_hash != footer.tenant_hash || first.shard != footer.shard)
        {
            return Err(L0DirError::MixedBucket { path });
        }
        files.push(L0File {
            path,
            bytes,
            footer,
        });
    }
    if files.is_empty() {
        return Err(L0DirError::Empty {
            dir: dir.to_path_buf(),
        });
    }
    files.sort_by_key(|f| {
        (
            f.footer.writer_id,
            f.footer.writer_epoch,
            f.footer.writer_seq,
        )
    });
    Ok((files, skipped))
}

/// The rows of one RLOG object in stored order.
pub fn decode_rows(file: &L0File) -> Result<Vec<LogRecord>, L0DirError> {
    let not_rlog = |source| L0DirError::NotRlog {
        path: file.path.clone(),
        source,
    };
    let reader = RlogReader::new(&file.bytes[..], &RlogConfig::default()).map_err(not_rlog)?;
    let (rows, _) = reader.scan(&Predicate::And(Vec::new())).map_err(not_rlog)?;
    Ok(rows)
}

/// The type tag of an attribute value, as the canonical stream encoding
/// numbers them.
fn type_tag(v: &AttrValue) -> u8 {
    match v {
        AttrValue::Str(_) => 1,
        AttrValue::I64(_) => 2,
        AttrValue::F64(_) => 3,
        AttrValue::Bool(_) => 4,
        AttrValue::Bytes(_) => 5,
        AttrValue::List(_) => 6,
        AttrValue::Map(_) => 7,
    }
}

/// A column: an interned `(name, type)` and its occurrence in the record.
type Column = (u32, u16);

/// One row: its stream, timestamp and cells, sorted by column.
struct Row {
    stream: LogStreamId,
    ts_ns: i64,
    cells: Vec<(Column, u32)>,
}

impl Row {
    fn get(&self, column: Column) -> Option<u32> {
        self.cells
            .binary_search_by_key(&column, |c| c.0)
            .ok()
            .map(|i| self.cells[i].1)
    }
}

#[derive(Default)]
struct Interner {
    fields: HashMap<(String, u8), u32>,
    values: HashMap<Vec<u8>, u32>,
}

impl Interner {
    fn row(&mut self, r: &LogRecord) -> Row {
        let mut occurrences: HashMap<u32, u16> = HashMap::new();
        let mut cells = Vec::with_capacity(r.attrs.len());
        for (name, value) in &r.attrs {
            let next = self.fields.len() as u32;
            let field = *self
                .fields
                .entry((name.clone(), type_tag(value)))
                .or_insert(next);
            let occ = occurrences.entry(field).or_insert(0);
            let column = (field, *occ);
            *occ = occ.saturating_add(1);
            let canonical =
                ravel_types::logstream::canonical_attr_bytes(&[(name.clone(), value.clone())]);
            let next = self.values.len() as u32;
            let cell = *self.values.entry(canonical).or_insert(next);
            cells.push((column, cell));
        }
        cells.sort_unstable();
        Row {
            stream: r.stream_id,
            ts_ns: r.ts_ns,
            cells,
        }
    }
}

/// The columns of `rows[0]` that every row of `rows` carries with the same
/// cell, with that cell.
fn constant_columns(rows: &[&Row]) -> Vec<(Column, u32)> {
    let Some((first, rest)) = rows.split_first() else {
        return Vec::new();
    };
    first
        .cells
        .iter()
        .copied()
        .filter(|(column, cell)| rest.iter().all(|r| r.get(*column) == Some(*cell)))
        .collect()
}

/// The runs of one object's rows: maximal ranges of consecutive rows of one
/// stream.
fn runs_of(rows: &[Row]) -> Vec<Range<usize>> {
    let mut runs = Vec::new();
    let mut start = 0;
    for i in 1..=rows.len() {
        if i == rows.len() || rows[i].stream != rows[i - 1].stream {
            runs.push(start..i);
            start = i;
        }
    }
    runs
}

/// Mean, median and 90th percentile (nearest rank) of a set of counts.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Spread {
    pub mean: f64,
    pub median: u64,
    pub p90: u64,
}

fn spread(values: &mut [u64]) -> Option<Spread> {
    if values.is_empty() {
        return None;
    }
    values.sort_unstable();
    let rank = |q: f64| values[((q * values.len() as f64).ceil() as usize).max(1) - 1];
    Some(Spread {
        mean: values.iter().sum::<u64>() as f64 / values.len() as f64,
        median: rank(0.5),
        p90: rank(0.9),
    })
}

/// The census figures under one minimum run length `m`.
#[derive(Debug, Clone, PartialEq)]
pub struct MinRunFigures {
    pub min_run: usize,
    /// Cells in constant columns of runs at least `min_run` rows long.
    pub admitted_cells: u64,
    /// Constant columns of runs at least `min_run` rows long.
    pub admitted_column_runs: u64,
    /// `admitted_cells / cells`.
    pub a: f64,
    /// `admitted_cells / admitted_column_runs`; `None` when nothing is
    /// admitted.
    pub mean_run_length: Option<f64>,
    /// `a x (1 - 1 / L)`, 0 when nothing is admitted.
    pub a_times_saving: f64,
    /// `1 - ABLATION_SAVING x (a / ABLATION_CONSTANT_SHARE) x (1 - 1 / L)`.
    pub predicted_cpu_ratio: f64,
    /// Most distinct constant sets in one window.
    pub sets_per_window_max: u64,
    /// Mean distinct constant sets per window.
    pub sets_per_window_mean: f64,
}

/// What [`census`] measured over a set of objects.
#[derive(Debug, Clone, PartialEq)]
pub struct RunCensus {
    pub objects: u64,
    pub rows: u64,
    pub streams: u64,
    /// `(object, stream)` pairs.
    pub stream_object_pairs: u64,
    /// Runs; equal to the pairs when every stream's rows sit together in
    /// every object.
    pub runs: u64,
    /// Rows per `(object, stream)` pair.
    pub rows_per_stream_per_object: Option<Spread>,
    pub cells: u64,
    pub fields_per_row: Option<f64>,
    /// Cells constant over their run, at any run length (a run of one row
    /// is constant in every cell).
    pub run_constant_cells: u64,
    pub run_constant_share: Option<f64>,
    /// Cells constant over every row of their stream in every object.
    pub stream_constant_cells: u64,
    pub stream_constant_share: Option<f64>,
    pub window_rows: u64,
    pub windows: u64,
    pub by_min_run: Vec<MinRunFigures>,
}

/// One run: where its rows are, its length and its constant columns.
struct RunInfo {
    object: usize,
    rows: Range<usize>,
    constant: Vec<(Column, u32)>,
}

/// The census of `objects`, each the rows of one object in stored order,
/// the objects in sequence order, under the minimum run lengths `min_runs`
/// with windows of `window_rows` rows.
pub fn census(objects: &[Vec<LogRecord>], min_runs: &[usize], window_rows: usize) -> RunCensus {
    let mut interner = Interner::default();
    let rows: Vec<Vec<Row>> = objects
        .iter()
        .map(|o| o.iter().map(|r| interner.row(r)).collect())
        .collect();
    let total_rows: u64 = rows.iter().map(|o| o.len() as u64).sum();
    let cells: u64 = rows.iter().flatten().map(|r| r.cells.len() as u64).sum();

    let mut runs = Vec::new();
    let mut pair_rows = Vec::new();
    let mut streams: HashSet<LogStreamId> = HashSet::new();
    for (object, object_rows) in rows.iter().enumerate() {
        let mut pairs: HashMap<LogStreamId, u64> = HashMap::new();
        for r in object_rows {
            *pairs.entry(r.stream).or_insert(0) += 1;
            streams.insert(r.stream);
        }
        pair_rows.extend(pairs.into_values());
        for run in runs_of(object_rows) {
            let members: Vec<&Row> = object_rows[run.clone()].iter().collect();
            runs.push(RunInfo {
                object,
                constant: constant_columns(&members),
                rows: run,
            });
        }
    }
    let run_constant_cells: u64 = runs
        .iter()
        .map(|r| r.constant.len() as u64 * r.rows.len() as u64)
        .sum();

    let mut by_stream: HashMap<LogStreamId, Vec<&Row>> = HashMap::new();
    for r in rows.iter().flatten() {
        by_stream.entry(r.stream).or_default().push(r);
    }
    let stream_constant_cells: u64 = by_stream
        .values()
        .map(|members| constant_columns(members).len() as u64 * members.len() as u64)
        .sum();

    // Merge order: (stream, ts), ties by object and stored row, each row
    // tagged with its run.
    let mut run_of_row: Vec<Vec<usize>> = rows.iter().map(|o| vec![0; o.len()]).collect();
    for (i, run) in runs.iter().enumerate() {
        for row in run.rows.clone() {
            run_of_row[run.object][row] = i;
        }
    }
    let mut merged: Vec<(LogStreamId, i64, usize, usize)> = rows
        .iter()
        .enumerate()
        .flat_map(|(o, object_rows)| {
            object_rows
                .iter()
                .enumerate()
                .map(move |(i, r)| (r.stream, r.ts_ns, o, i))
        })
        .collect();
    merged.sort_unstable();
    let merged_runs: Vec<usize> = merged
        .iter()
        .map(|&(_, _, o, i)| run_of_row[o][i])
        .collect();
    let window_rows = window_rows.max(1);
    let full = merged_runs.len() / window_rows;
    let windows: Vec<&[usize]> = if full == 0 {
        vec![&merged_runs[..]]
    } else {
        merged_runs.chunks_exact(window_rows).collect()
    };

    let mut set_ids: HashMap<&[(Column, u32)], u64> = HashMap::new();
    let run_set: Vec<Option<u64>> = runs
        .iter()
        .map(|r| {
            (!r.constant.is_empty()).then(|| {
                let next = set_ids.len() as u64;
                *set_ids.entry(&r.constant[..]).or_insert(next)
            })
        })
        .collect();

    let ratio = |num: u64, den: u64| (den > 0).then(|| num as f64 / den as f64);
    let by_min_run = min_runs
        .iter()
        .map(|&m| {
            let admitted = |r: &RunInfo| r.rows.len() >= m;
            let (admitted_cells, admitted_column_runs) =
                runs.iter()
                    .filter(|r| admitted(r))
                    .fold((0u64, 0u64), |(c, k), r| {
                        let cols = r.constant.len() as u64;
                        (c + cols * r.rows.len() as u64, k + cols)
                    });
            let a = ratio(admitted_cells, cells).unwrap_or(0.0);
            let mean_run_length = ratio(admitted_cells, admitted_column_runs);
            let a_times_saving = mean_run_length.map_or(0.0, |l| a * (1.0 - 1.0 / l));
            let predicted_cpu_ratio =
                1.0 - ABLATION_SAVING * a_times_saving / ABLATION_CONSTANT_SHARE;
            let counts: Vec<u64> = windows
                .iter()
                .map(|w| {
                    w.iter()
                        .filter(|&&run| admitted(&runs[run]))
                        .filter_map(|&run| run_set[run])
                        .collect::<HashSet<u64>>()
                        .len() as u64
                })
                .collect();
            MinRunFigures {
                min_run: m,
                admitted_cells,
                admitted_column_runs,
                a,
                mean_run_length,
                a_times_saving,
                predicted_cpu_ratio,
                sets_per_window_max: counts.iter().copied().max().unwrap_or(0),
                sets_per_window_mean: counts.iter().sum::<u64>() as f64
                    / counts.len().max(1) as f64,
            }
        })
        .collect();

    RunCensus {
        objects: objects.len() as u64,
        rows: total_rows,
        streams: streams.len() as u64,
        stream_object_pairs: pair_rows.len() as u64,
        runs: runs.len() as u64,
        rows_per_stream_per_object: spread(&mut pair_rows),
        cells,
        fields_per_row: ratio(cells, total_rows),
        run_constant_cells,
        run_constant_share: ratio(run_constant_cells, cells),
        stream_constant_cells,
        stream_constant_share: ratio(stream_constant_cells, cells),
        window_rows: window_rows as u64,
        windows: windows.len() as u64,
        by_min_run,
    }
}

/// The minimum run length [`set_breaks`] is run at by the profile binary:
/// `RunGatherConfig::default().min_run_rows`, the gather's admission.
pub const SET_BREAK_MIN_RUN: usize = 4;
/// The counts of most-changing columns [`set_breaks`] leaves out of the
/// sets.
pub const SET_BREAK_KS: [usize; 6] = [0, 1, 2, 3, 5, 10];

/// One attribute column's changes between consecutive admitted runs of one
/// stream ([`set_breaks`]).
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnBreaks {
    pub name: String,
    /// The type tag, numbered as the canonical stream encoding numbers them.
    pub type_tag: u8,
    /// Which occurrence of `(name, type)` in a record; 0 for the first.
    pub occurrence: u16,
    /// Boundaries at which the column is constant over both runs and its
    /// value differs.
    pub changes: u64,
    /// `changes` over [`SetBreaks::boundaries`].
    pub share_of_boundaries: f64,
    /// `changes` over [`SetBreaks::changes`].
    pub share_of_changes: f64,
    /// Boundaries at which the column is constant over exactly one of the
    /// two runs: it varies over the other run or is absent from a row of
    /// it.
    pub flips: u64,
    /// `changes + flips` over [`SetBreaks::changes`] plus
    /// [`SetBreaks::flips`].
    pub share_of_breaks: f64,
}

/// What breaks a stream's constant set from one object to the next.
#[derive(Debug, Clone, PartialEq)]
pub struct SetBreaks {
    /// Runs shorter than this are not admitted and take no part.
    pub min_run: usize,
    /// Streams with at least one admitted run.
    pub streams: u64,
    /// Admitted runs.
    pub runs: u64,
    /// Pairs of consecutive admitted runs of one stream, the stream's runs
    /// ordered by object sequence, then stored row.
    pub boundaries: u64,
    /// Boundaries whose two runs' constant sets differ.
    pub set_changes: u64,
    /// The sum of every column's [`ColumnBreaks::changes`].
    pub changes: u64,
    /// The sum of every column's [`ColumnBreaks::flips`].
    pub flips: u64,
    /// Every column with a change, most changes first, ties in `(name,
    /// type, occurrence)` order.
    pub columns: Vec<ColumnBreaks>,
    /// Every column with a change or a flip, most `changes + flips` first,
    /// ties in `(name, type, occurrence)` order.
    pub columns_by_breaks: Vec<ColumnBreaks>,
    /// For each `k` asked for, the mean over [`SetBreaks::streams`] of the
    /// distinct constant sets of a stream's admitted runs with the first
    /// `k` of [`SetBreaks::columns`] left out of every set. A set left
    /// empty counts as one set.
    pub sets_per_stream: Vec<(usize, f64)>,
    /// As [`SetBreaks::sets_per_stream`], leaving out the first `k` of
    /// [`SetBreaks::columns_by_breaks`].
    pub sets_per_stream_by_breaks: Vec<(usize, f64)>,
}

/// Which columns break a stream's constant set between its consecutive
/// admitted runs (runs of at least `min_run` rows), over `objects` in
/// sequence order, and how many distinct sets a stream keeps with the `k`
/// most-changing columns left out, for each `k` of `ks`.
pub fn set_breaks(objects: &[Vec<LogRecord>], min_run: usize, ks: &[usize]) -> SetBreaks {
    let mut interner = Interner::default();
    let rows: Vec<Vec<Row>> = objects
        .iter()
        .map(|o| o.iter().map(|r| interner.row(r)).collect())
        .collect();
    let mut field_names: Vec<(String, u8)> = vec![(String::new(), 0); interner.fields.len()];
    for (key, &id) in &interner.fields {
        field_names[id as usize] = key.clone();
    }

    let mut by_stream: HashMap<LogStreamId, Vec<Vec<(Column, u32)>>> = HashMap::new();
    let mut stream_order: Vec<LogStreamId> = Vec::new();
    let mut admitted_runs = 0u64;
    for object_rows in &rows {
        for run in runs_of(object_rows) {
            if run.len() < min_run.max(1) {
                continue;
            }
            let members: Vec<&Row> = object_rows[run.clone()].iter().collect();
            let stream = object_rows[run.start].stream;
            let sets = by_stream.entry(stream).or_insert_with(|| {
                stream_order.push(stream);
                Vec::new()
            });
            sets.push(constant_columns(&members));
            admitted_runs += 1;
        }
    }

    // Per column: (changes, flips).
    let mut breaks_of: HashMap<Column, (u64, u64)> = HashMap::new();
    let mut boundaries = 0u64;
    let mut set_changes = 0u64;
    for sets in by_stream.values() {
        for pair in sets.windows(2) {
            let (before, after) = (&pair[0], &pair[1]);
            boundaries += 1;
            set_changes += u64::from(before != after);
            for &(column, cell) in before {
                match after.binary_search_by_key(&column, |c| c.0) {
                    Ok(i) if after[i].1 != cell => breaks_of.entry(column).or_default().0 += 1,
                    Ok(_) => {}
                    Err(_) => breaks_of.entry(column).or_default().1 += 1,
                }
            }
            for &(column, _) in after {
                if before.binary_search_by_key(&column, |c| c.0).is_err() {
                    breaks_of.entry(column).or_default().1 += 1;
                }
            }
        }
    }
    let changes: u64 = breaks_of.values().map(|b| b.0).sum();
    let flips: u64 = breaks_of.values().map(|b| b.1).sum();
    let ratio = |num: u64, den: u64| {
        if den == 0 {
            0.0
        } else {
            num as f64 / den as f64
        }
    };
    let key = |c: &Column| (&field_names[c.0 as usize], c.1);
    let ranked_by = |weight: &dyn Fn(&(u64, u64)) -> u64| {
        let mut ranked: Vec<(Column, (u64, u64))> = breaks_of
            .iter()
            .filter(|(_, b)| weight(b) > 0)
            .map(|(c, b)| (*c, *b))
            .collect();
        ranked.sort_by(|a, b| {
            weight(&b.1)
                .cmp(&weight(&a.1))
                .then_with(|| key(&a.0).cmp(&key(&b.0)))
        });
        ranked
    };
    let by_changes = ranked_by(&|b| b.0);
    let by_breaks = ranked_by(&|b| b.0 + b.1);
    let describe = |ranked: &[(Column, (u64, u64))]| -> Vec<ColumnBreaks> {
        ranked
            .iter()
            .map(|&(column, (n, f))| {
                let (name, type_tag) = field_names[column.0 as usize].clone();
                ColumnBreaks {
                    name,
                    type_tag,
                    occurrence: column.1,
                    changes: n,
                    share_of_boundaries: ratio(n, boundaries),
                    share_of_changes: ratio(n, changes),
                    flips: f,
                    share_of_breaks: ratio(n + f, changes + flips),
                }
            })
            .collect()
    };

    let streams = by_stream.len() as u64;
    let sets_left_out = |ranked: &[(Column, (u64, u64))]| -> Vec<(usize, f64)> {
        ks.iter()
            .map(|&k| {
                let left_out: HashSet<Column> = ranked.iter().take(k).map(|c| c.0).collect();
                let distinct: u64 = stream_order
                    .iter()
                    .map(|s| {
                        by_stream[s]
                            .iter()
                            .map(|set| {
                                set.iter()
                                    .filter(|(column, _)| !left_out.contains(column))
                                    .copied()
                                    .collect::<Vec<_>>()
                            })
                            .collect::<HashSet<_>>()
                            .len() as u64
                    })
                    .sum();
                (k, ratio(distinct, streams))
            })
            .collect()
    };

    SetBreaks {
        min_run,
        streams,
        runs: admitted_runs,
        boundaries,
        set_changes,
        changes,
        flips,
        columns: describe(&by_changes),
        columns_by_breaks: describe(&by_breaks),
        sets_per_stream: sets_left_out(&by_changes),
        sets_per_stream_by_breaks: sets_left_out(&by_breaks),
    }
}

/// `objects` with every cell that is constant over its whole stream, across
/// all of `objects`, removed; every other cell, and every row, kept in
/// place. Returns the rows and the number of cells removed.
pub fn drop_stream_constant_cells(objects: &[Vec<LogRecord>]) -> (Vec<Vec<LogRecord>>, u64) {
    let mut interner = Interner::default();
    let rows: Vec<Vec<Row>> = objects
        .iter()
        .map(|o| o.iter().map(|r| interner.row(r)).collect())
        .collect();
    let mut by_stream: HashMap<LogStreamId, Vec<&Row>> = HashMap::new();
    for r in rows.iter().flatten() {
        by_stream.entry(r.stream).or_default().push(r);
    }
    let constant: HashMap<LogStreamId, HashSet<Column>> = by_stream
        .iter()
        .map(|(s, members)| {
            let cols = constant_columns(members).into_iter().map(|c| c.0).collect();
            (*s, cols)
        })
        .collect();
    let mut dropped = 0u64;
    let out = objects
        .iter()
        .map(|o| {
            o.iter()
                .map(|r| {
                    let cols = &constant[&r.stream_id];
                    let mut occurrences: HashMap<u32, u16> = HashMap::new();
                    let mut kept = r.clone();
                    kept.attrs = r
                        .attrs
                        .iter()
                        .filter(|(name, value)| {
                            let field = interner.fields[&(name.clone(), type_tag(value))];
                            let occ = occurrences.entry(field).or_insert(0);
                            let column = (field, *occ);
                            *occ = occ.saturating_add(1);
                            let keep = !cols.contains(&column);
                            dropped += u64::from(!keep);
                            keep
                        })
                        .cloned()
                        .collect();
                    kept
                })
                .collect()
        })
        .collect();
    (out, dropped)
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    fn sid(n: u8) -> LogStreamId {
        LogStreamId([n; 16])
    }

    fn rec(stream: u8, ts: i64, attrs: &[(&str, AttrValue)]) -> LogRecord {
        LogRecord {
            stream_id: sid(stream),
            stream_attrs: Vec::new(),
            ts_ns: ts,
            observed_ts_ns: ts,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: String::new(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: attrs
                .iter()
                .map(|(k, v)| ((*k).to_string(), v.clone()))
                .collect(),
        }
    }

    fn s(v: &str) -> AttrValue {
        AttrValue::Str(v.into())
    }

    /// Two objects, worked by hand. Object 0: stream 1 rows (h=a, r=1),
    /// (h=a, r=2), (h=a, r=1); stream 2 rows (h=a, r=1), (h=a, r=1).
    /// Object 1: stream 1 row (h=b, r=1).
    ///
    /// Runs: [s1 x3] constant {h}: 3 cells; [s2 x2] constant {h, r}: 4
    /// cells; [s1 x1] constant {h, r}: 2 cells. 12 cells in all, 9 run
    /// constant. Whole stream: s1 has h=a,a,a,b and r=1,2,1,1, nothing
    /// constant; s2 keeps {h, r} over its 2 rows: 4 cells.
    #[test]
    fn census_matches_a_hand_worked_bucket() {
        let objects = vec![
            vec![
                rec(1, 10, &[("h", s("a")), ("r", AttrValue::I64(1))]),
                rec(1, 11, &[("h", s("a")), ("r", AttrValue::I64(2))]),
                rec(1, 12, &[("h", s("a")), ("r", AttrValue::I64(1))]),
                rec(2, 10, &[("h", s("a")), ("r", AttrValue::I64(1))]),
                rec(2, 11, &[("h", s("a")), ("r", AttrValue::I64(1))]),
            ],
            vec![rec(1, 20, &[("h", s("b")), ("r", AttrValue::I64(1))])],
        ];
        let c = census(&objects, &[1, 2, 3], 4);
        assert_eq!((c.objects, c.rows, c.streams), (2, 6, 2));
        assert_eq!((c.stream_object_pairs, c.runs), (3, 3));
        assert_eq!(
            c.rows_per_stream_per_object,
            Some(Spread {
                mean: 2.0,
                median: 2,
                p90: 3
            })
        );
        assert_eq!((c.cells, c.fields_per_row), (12, Some(2.0)));
        assert_eq!(
            (c.run_constant_cells, c.run_constant_share),
            (9, Some(0.75))
        );
        assert_eq!(
            (c.stream_constant_cells, c.stream_constant_share),
            (4, Some(4.0 / 12.0))
        );
        // m = 1: all three runs, 9 cells in 1 + 2 + 2 = 5 column runs.
        // m = 2: [s1 x3] and [s2 x2], 7 cells in 3 column runs.
        // m = 3: [s1 x3], 3 cells in 1 column run.
        let got: Vec<(u64, u64)> = c
            .by_min_run
            .iter()
            .map(|f| (f.admitted_cells, f.admitted_column_runs))
            .collect();
        assert_eq!(got, vec![(9, 5), (7, 3), (3, 1)]);
        assert_eq!(c.by_min_run[1].a, 7.0 / 12.0);
        assert_eq!(c.by_min_run[1].mean_run_length, Some(7.0 / 3.0));
        let saving = 7.0 / 12.0 * (1.0 - 1.0 / (7.0 / 3.0));
        assert_eq!(c.by_min_run[1].a_times_saving, saving);
        assert_eq!(
            c.by_min_run[1].predicted_cpu_ratio,
            1.0 - ABLATION_SAVING * saving / ABLATION_CONSTANT_SHARE
        );
        // Merge order: s1@10, s1@11, s1@12, s1@20 | s2@10, s2@11. With
        // windows of 4 rows, the one full window holds runs [s1 x3] (set
        // {h=a}) and [s1 x1] (set {h=b, r=1}): 2 sets at m = 1, 1 at m = 2.
        assert_eq!(c.windows, 1);
        let sets: Vec<u64> = c.by_min_run.iter().map(|f| f.sets_per_window_max).collect();
        assert_eq!(sets, vec![2, 1, 1]);
    }

    /// The set breaks of the hand-worked bucket of
    /// [`census_matches_a_hand_worked_bucket`] and of a second, worked by
    /// hand too.
    ///
    /// Bucket one at m = 1: stream 1's runs are object 0's (constant {h=a})
    /// and object 1's (constant {h=b, r=1}); `h` is constant on both sides
    /// and changes, `r` is constant only after: one boundary, one change,
    /// all of it `h`, and one flip, `r`. Stream 2 has one run, {h=a, r=1}.
    /// Sets per stream: 2 and 1 at k = 0; with `h` left out, {} and {r=1}
    /// against {r=1}, so 2 and 1 again; ranked by breaks, `h` and `r` tie
    /// and `h` sorts first, and with both left out every set is {}, so 1
    /// and 1. At m = 2 object 1's one-row run is not admitted: no boundary,
    /// one set per stream.
    ///
    /// Bucket two: stream 1 in three objects, two rows each, constant sets
    /// {h=a, z=1}, {h=a, z=2, r=5}, {h=b, z=3, r=5} (`r` varies in object
    /// 0). Boundaries: 0 to 1 changes `z` and flips `r`; 1 to 2 changes `h`
    /// and `z`, `r` holds. So `z` 2 changes, `h` 1, 3 in all, and 1 flip.
    /// Sets: 3 at k = 0; 3 with `z` left out; {}, {r=5}, {r=5} with `z` and
    /// `h` left out, so 2, and 2 for every larger k. By breaks the order is
    /// `z`, `h`, `r`, and with all three left out one set remains.
    #[test]
    fn set_breaks_match_the_hand_worked_buckets() {
        let one = vec![
            vec![
                rec(1, 10, &[("h", s("a")), ("r", AttrValue::I64(1))]),
                rec(1, 11, &[("h", s("a")), ("r", AttrValue::I64(2))]),
                rec(1, 12, &[("h", s("a")), ("r", AttrValue::I64(1))]),
                rec(2, 10, &[("h", s("a")), ("r", AttrValue::I64(1))]),
                rec(2, 11, &[("h", s("a")), ("r", AttrValue::I64(1))]),
            ],
            vec![rec(1, 20, &[("h", s("b")), ("r", AttrValue::I64(1))])],
        ];
        let b = set_breaks(&one, 1, &[0, 1, 2]);
        assert_eq!(
            (
                b.streams,
                b.runs,
                b.boundaries,
                b.set_changes,
                b.changes,
                b.flips
            ),
            (2, 3, 1, 1, 1, 1)
        );
        let h = ColumnBreaks {
            name: "h".into(),
            type_tag: 1,
            occurrence: 0,
            changes: 1,
            share_of_boundaries: 1.0,
            share_of_changes: 1.0,
            flips: 0,
            share_of_breaks: 0.5,
        };
        let r = ColumnBreaks {
            name: "r".into(),
            type_tag: 2,
            occurrence: 0,
            changes: 0,
            share_of_boundaries: 0.0,
            share_of_changes: 0.0,
            flips: 1,
            share_of_breaks: 0.5,
        };
        assert_eq!(b.columns, vec![h.clone()]);
        assert_eq!(b.columns_by_breaks, vec![h, r]);
        assert_eq!(b.sets_per_stream, vec![(0, 1.5), (1, 1.5), (2, 1.5)]);
        assert_eq!(
            b.sets_per_stream_by_breaks,
            vec![(0, 1.5), (1, 1.5), (2, 1.0)]
        );
        let b = set_breaks(&one, 2, &[0]);
        assert_eq!(
            (
                b.streams,
                b.runs,
                b.boundaries,
                b.set_changes,
                b.changes,
                b.flips
            ),
            (2, 2, 0, 0, 0, 0)
        );
        assert_eq!(
            (b.columns.len(), b.sets_per_stream.clone()),
            (0, vec![(0, 1.0)])
        );

        let row = |ts: i64, h: &str, z: i64, r: i64| {
            rec(
                1,
                ts,
                &[
                    ("h", s(h)),
                    ("z", AttrValue::I64(z)),
                    ("r", AttrValue::I64(r)),
                ],
            )
        };
        let two = vec![
            vec![row(1, "a", 1, 1), row(2, "a", 1, 2)],
            vec![row(3, "a", 2, 5), row(4, "a", 2, 5)],
            vec![row(5, "b", 3, 5), row(6, "b", 3, 5)],
        ];
        let b = set_breaks(&two, 2, &SET_BREAK_KS);
        assert_eq!(
            (
                b.streams,
                b.runs,
                b.boundaries,
                b.set_changes,
                b.changes,
                b.flips
            ),
            (1, 3, 2, 2, 3, 1)
        );
        let fields = |cols: &[ColumnBreaks]| -> Vec<(String, u8, u64, f64, f64, u64, f64)> {
            cols.iter()
                .map(|c| {
                    (
                        c.name.clone(),
                        c.type_tag,
                        c.changes,
                        c.share_of_boundaries,
                        c.share_of_changes,
                        c.flips,
                        c.share_of_breaks,
                    )
                })
                .collect()
        };
        let z = ("z".to_string(), 2, 2, 1.0, 2.0 / 3.0, 0, 0.5);
        let h = ("h".to_string(), 1, 1, 0.5, 1.0 / 3.0, 0, 0.25);
        let r = ("r".to_string(), 2, 0, 0.0, 0.0, 1, 0.25);
        assert_eq!(fields(&b.columns), vec![z.clone(), h.clone()]);
        assert_eq!(fields(&b.columns_by_breaks), vec![z, h, r]);
        assert_eq!(
            b.sets_per_stream,
            vec![(0, 3.0), (1, 3.0), (2, 2.0), (3, 2.0), (5, 2.0), (10, 2.0)]
        );
        assert_eq!(
            b.sets_per_stream_by_breaks,
            vec![(0, 3.0), (1, 3.0), (2, 2.0), (3, 1.0), (5, 1.0), (10, 1.0)]
        );

        // A flip seen from the earlier run: `q` is constant over object 0's
        // run and varies over object 1's, so the sets are {q=1} and {}.
        let three = vec![
            vec![
                rec(1, 1, &[("q", AttrValue::I64(1))]),
                rec(1, 2, &[("q", AttrValue::I64(1))]),
            ],
            vec![
                rec(1, 3, &[("q", AttrValue::I64(1))]),
                rec(1, 4, &[("q", AttrValue::I64(2))]),
            ],
        ];
        let b = set_breaks(&three, 2, &[0, 1]);
        assert_eq!(
            (b.boundaries, b.set_changes, b.changes, b.flips),
            (1, 1, 0, 1)
        );
        assert_eq!(
            fields(&b.columns_by_breaks),
            vec![("q".to_string(), 2, 0, 0.0, 0.0, 1, 1.0)]
        );
        assert_eq!(b.sets_per_stream_by_breaks, vec![(0, 2.0), (1, 1.0)]);
    }

    /// A seeded bucket: 3 objects of 5 streams in stream order. Each stream
    /// keeps `host` for the whole bucket, except streams 1 and 2, which
    /// share one; `zone` holds per stream within an object and changes
    /// between objects for even streams; `ratio` is 0.0 in object 0 and
    /// -0.0 elsewhere for stream 3; `req` is drawn per row from 3 values;
    /// `opt` is present in half the rows.
    fn seeded_bucket(seed: u64) -> Vec<Vec<LogRecord>> {
        let mut rng = StdRng::seed_from_u64(seed);
        let mut ts = 0i64;
        (0..3u8)
            .map(|object| {
                let mut rows = Vec::new();
                for stream in 0..5u8 {
                    let host = if stream == 2 { 1 } else { stream };
                    let zone = if stream % 2 == 0 {
                        format!("z{stream}-{object}")
                    } else {
                        format!("z{stream}")
                    };
                    let ratio = if stream == 3 && object > 0 { -0.0 } else { 0.0 };
                    for _ in 0..rng.random_range(1..=9) {
                        ts += 1;
                        let mut attrs = vec![
                            ("host", s(&format!("h{host}"))),
                            ("zone", s(&zone)),
                            ("ratio", AttrValue::F64(ratio)),
                            ("req", AttrValue::I64(rng.random_range(0..3))),
                        ];
                        if rng.random_bool(0.5) {
                            attrs.push(("opt", AttrValue::Bool(true)));
                        }
                        rows.push(rec(stream, ts, &attrs));
                    }
                }
                rows
            })
            .collect()
    }

    /// The seeded bucket's figures, pinned. A census that judged constancy
    /// over the whole object rather than per stream run, or that let a run
    /// continue across a stream boundary, moves the constant counts, `a`,
    /// `L` and the set counts.
    #[test]
    fn census_pins_the_seeded_bucket() {
        let objects = seeded_bucket(3853);
        let c = census(&objects, &MIN_RUN_LENGTHS, 8);
        let summary = (
            c.objects,
            c.rows,
            c.streams,
            c.stream_object_pairs,
            c.runs,
            c.cells,
            c.run_constant_cells,
            c.stream_constant_cells,
            c.windows,
        );
        assert_eq!(summary, (3, 82, 5, 15, 15, 366, 252, 176, 10));
        let per_m: Vec<(usize, u64, u64, u64, f64)> = c
            .by_min_run
            .iter()
            .map(|f| {
                (
                    f.min_run,
                    f.admitted_cells,
                    f.admitted_column_runs,
                    f.sets_per_window_max,
                    f.sets_per_window_mean,
                )
            })
            .collect();
        assert_eq!(
            per_m,
            vec![
                (1, 252, 49, 3, 21.0 / 10.0),
                (2, 247, 44, 3, 20.0 / 10.0),
                (4, 222, 33, 2, 17.0 / 10.0),
                (8, 96, 12, 2, 7.0 / 10.0),
            ]
        );
        assert_eq!(
            c.rows_per_stream_per_object,
            Some(Spread {
                mean: 82.0 / 15.0,
                median: 6,
                p90: 8
            })
        );
        let m4 = &c.by_min_run[2];
        assert_eq!(m4.a, 222.0 / 366.0);
        assert_eq!(m4.mean_run_length, Some(222.0 / 33.0));
        let saving = 222.0 / 366.0 * (1.0 - 1.0 / (222.0 / 33.0));
        assert_eq!(m4.a_times_saving, saving);
        assert_eq!(
            m4.predicted_cpu_ratio,
            1.0 - ABLATION_SAVING * saving / ABLATION_CONSTANT_SHARE
        );
    }

    #[test]
    fn drop_removes_only_stream_constant_cells() {
        let objects = seeded_bucket(3853);
        let before = census(&objects, &[1], 8);
        let (dropped, removed) = drop_stream_constant_cells(&objects);
        assert_eq!(removed, before.stream_constant_cells);
        let after = census(&dropped, &[1], 8);
        assert_eq!(after.rows, before.rows);
        assert_eq!(after.cells, before.cells - removed);
        assert_eq!(after.stream_constant_cells, 0);
        for (a, b) in objects.iter().flatten().zip(dropped.iter().flatten()) {
            assert_eq!((a.stream_id, a.ts_ns), (b.stream_id, b.ts_ns));
            assert!(b.attrs.iter().all(|kv| a.attrs.contains(kv)));
        }
    }

    #[test]
    fn loader_refuses_a_non_rlog_file_and_skips_other_extensions() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("MANIFEST.txt"), b"not an object").expect("write");
        assert!(matches!(
            load_l0_dir(dir.path()),
            Err(L0DirError::Empty { .. })
        ));
        std::fs::write(dir.path().join("x.rseg"), b"plain text, no RLOG trailer").expect("write");
        let err = load_l0_dir(dir.path()).expect_err("a text file is refused");
        assert!(matches!(err, L0DirError::NotRlog { ref path, .. } if path.ends_with("x.rseg")));
    }

    #[test]
    fn loader_reads_l0_objects_in_sequence_order() {
        use ravel_logseg::{ObjectIdentity, RlogWriter};
        let dir = tempfile::tempdir().expect("tempdir");
        for seq in [2u64, 1] {
            let mut w = RlogWriter::new(
                RlogConfig::default(),
                ObjectIdentity {
                    tenant_hash: [7; 16],
                    shard: 0,
                    writer_id: [1; 16],
                    writer_epoch: 1,
                    writer_seq: seq,
                },
            );
            let res = vec![("app".to_string(), s("a"))];
            let mut r = rec(1, seq as i64, &[("h", s("a"))]);
            r.stream_id = ravel_types::logstream::log_stream_id(&res, "", "", &[]);
            r.stream_attrs = ravel_logseg::stream_attrs_bytes(&res, "", "", &[]);
            w.push(r).expect("push");
            let bytes = w.finish().expect("finish");
            std::fs::write(dir.path().join(format!("a{seq}.rseg")), bytes).expect("write");
        }
        std::fs::write(dir.path().join("MANIFEST.txt"), b"manifest").expect("write");
        let (files, skipped) = load_l0_dir(dir.path()).expect("load");
        let seqs: Vec<u64> = files.iter().map(|f| f.footer.writer_seq).collect();
        assert_eq!(seqs, vec![1, 2]);
        assert_eq!(skipped.len(), 1);
        let rows = decode_rows(&files[0]).expect("decode");
        assert_eq!(rows.len(), 1);
    }
}
