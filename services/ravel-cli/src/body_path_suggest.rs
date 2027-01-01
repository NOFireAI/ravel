//! `ravel-cli body-path suggest` (ADR-5699 decision 2, issue #5764): which JSON
//! body paths of a tenant's logs are worth declaring, from a bounded sample.
//!
//! The objects are the ones a query over the window would read: one catalog
//! snapshot, resolved as `export` resolves it, with its retention tombstones,
//! its superseded objects and its pending erasure requests applied. Nothing is
//! written to the bucket.
//!
//! The sample is a function of the snapshot and the limits. The objects are
//! chosen by event time ([`nearest_to_even_instants`]) and not by their number,
//! because an old hour is compacted into few objects and the last one has an
//! object for each flush and shard. `--max-records` is split evenly over them,
//! and what an object has no records for goes to larger ones. Inside an object
//! the blocks, and inside a block the records, are taken at even distances,
//! because an object is sorted by log stream.
//!
//! What a path and a type are is decided by [`walk_body_paths`], which runs the
//! scanner of the function that defines a column's value.
//!
//! The output shows key names and no value. Each string that came from a body or
//! from the tenant's record goes through [`path_json`], [`shown`] or, for the
//! whole JSON document, [`escape_hidden`].

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasher, RandomState};
use std::io::Write;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use ravel_catalog::{
    BodyPathError, DeclaredBodyPath, DeclaredColumnType, FIXED_LOGS_SQL_COLUMNS, MAX_BODY_PATHS,
    SegmentRef, TENANT_CONFIG_BODY_PATH_WRITER_VERSION, TenantConfig, TenantLifecycleState,
    read_config_values, validate_body_paths,
};
use ravel_logseg::{BodyJson, BodyPathType, ColumnSelection, LogRecord, walk_body_paths};
use ravel_object_store::{ObjectStoreBackend, StoreError};
use ravel_query::erasure::{
    ErasurePredicate, retain_unerased_log_records, snapshot_pending_erasure_predicates,
};
use ravel_query::{LogFetchError, LogQuery, LogSegmentFetcher};
use ravel_types::accounting::QueryAccounting;
use ravel_types::{Signal, TenantHash, TenantId};
use serde::Serialize;

use crate::body_path::{ESQL_RESERVED_NAMES, escape_hidden, path_json, shown};
use crate::erase::shell_word;
use crate::export::{fetch_range_end_ns, resolve_snapshot};
use crate::store::{StoreSelection, require_tenant_data_present};
use crate::typed_attr_column::spelling;

/// The window of a command without `--start`.
const DEFAULT_WINDOW_NS: i64 = 24 * 3_600_000_000_000;

/// The most distinct paths one run holds.
pub const MAX_DISTINCT_PATHS: usize = 10_000;

/// The most key bytes the held paths have together.
pub const MAX_PATH_BYTES: usize = 16 << 20;

/// What `body-path suggest` was asked to do.
#[derive(Debug, Clone)]
pub struct SuggestOptions {
    pub tenant: String,
    /// The event-time window `[start, end)`; `None` is 24 hours before the end,
    /// and the command's clock reading.
    pub start_ns: Option<i64>,
    pub end_ns: Option<i64>,
    pub max_objects: u64,
    pub max_records: u64,
    /// The most paths to print.
    pub top: u64,
    pub json: bool,
    pub shards: u32,
    pub max_ingest_lag_ns: Option<i64>,
}

/// The report, as `--json` prints it.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Report {
    pub tenant: String,
    /// RFC 3339, in the form `--start` and `--end` take.
    pub start: String,
    pub end: String,
    pub objects_in_window: u64,
    pub objects_read: u64,
    /// What the log objects cost: the GET calls that read them, a retry not
    /// counted, and the bytes those returned. The reads of the catalog and of the
    /// tenant's config record are in neither.
    pub object_requests: u64,
    pub object_bytes_read: u64,
    /// The records sampled, each a body that was scanned.
    pub records_read: u64,
    /// The records read whose body is one JSON object.
    pub json_object_records: u64,
    /// `--max-objects` left an object of the window out.
    pub stopped_by_max_objects: bool,
    /// `--max-records` left a record of the chosen objects out.
    pub stopped_by_max_records: bool,
    /// Distinct paths held, of which `paths` has the first `--top`.
    pub distinct_paths: u64,
    pub path_limit_reached: bool,
    /// Records with a path that the limits left out: no path that is missing
    /// has more.
    pub records_past_path_limit: u64,
    pub paths: Vec<PathReport>,
    /// A command that declares the first path that can be declared.
    pub declare_command: Option<String>,
    /// What has to be true before the command is run: it asserts this with
    /// `--readers-rolled-out`. `None` without a command.
    pub declare_command_requires: Option<String>,
}

/// One body path of the sample.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PathReport {
    pub path: Vec<String>,
    /// Sampled records with a value other than an object at the path.
    pub records: u64,
    /// `records` over all sampled records.
    pub share: f64,
    #[serde(flatten)]
    pub types: TypeCounts,
    /// The most frequent declarable type; of equal counts the first of str,
    /// i64, bool. `None` when no value has a declarable type.
    pub suggested_type: Option<&'static str>,
    /// Of `records`, those that read null in a column of the suggested type.
    pub null_as_suggested: Option<u64>,
    /// The declared columns of the path, as `name:type`.
    pub declared_as: Vec<String>,
    /// Why `body-path declare` refuses the path.
    pub refused: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct TypeCounts {
    pub str: u64,
    pub i64: u64,
    pub bool: u64,
    /// A number with a fraction or an exponent or outside `i64`, `null`, or an
    /// array.
    pub other: u64,
}

impl TypeCounts {
    fn add(&mut self, ty: Option<BodyPathType>) {
        *match ty {
            Some(BodyPathType::Str) => &mut self.str,
            Some(BodyPathType::I64) => &mut self.i64,
            Some(BodyPathType::Bool) => &mut self.bool,
            None => &mut self.other,
        } += 1;
    }

    fn records(&self) -> u64 {
        self.str + self.i64 + self.bool + self.other
    }

    fn commonest(&self) -> Option<(DeclaredColumnType, u64)> {
        let mut best = None;
        for (ty, count) in [
            (DeclaredColumnType::Str, self.str),
            (DeclaredColumnType::I64, self.i64),
            (DeclaredColumnType::Bool, self.bool),
        ] {
            if count > best.map_or(0, |(_, most)| most) {
                best = Some((ty, count));
            }
        }
        best
    }
}

/// The paths seen so far, as a tree by key. A path is held from its first record
/// or never, so the counts of a held path are complete whatever the limits left
/// out.
struct PathTally<S = RandomState> {
    max_paths: usize,
    max_bytes: usize,
    /// The node of a key below the node before it. Node 0 is the body.
    nodes: HashMap<(usize, Cow<'static, str>), usize, S>,
    /// Per node, the values found there. A node without one is on the way to a
    /// held path and not held itself.
    counts: Vec<TypeCounts>,
    /// Held paths, and the key bytes they have together, each path with all of
    /// its keys.
    paths: usize,
    bytes: usize,
    json_object_records: u64,
    records_past_limit: u64,
}

impl PathTally {
    fn new(max_paths: usize, max_bytes: usize) -> Self {
        PathTally::with_hasher(max_paths, max_bytes, RandomState::new())
    }
}

impl<S: BuildHasher> PathTally<S> {
    fn with_hasher(max_paths: usize, max_bytes: usize, hasher: S) -> Self {
        PathTally {
            max_paths,
            max_bytes,
            nodes: HashMap::with_hasher(hasher),
            counts: vec![TypeCounts::default()],
            paths: 0,
            bytes: 0,
            json_object_records: 0,
            records_past_limit: 0,
        }
    }

    /// Looks up each key of the body once and adds it at most once, so the work is
    /// linear in the size of the body whatever the length of its paths.
    fn add_body(&mut self, body: &str) {
        let mut past_limit = false;
        // Per key of the last path, its node if it has one, and the key bytes up
        // to it.
        let mut at: Vec<(Option<usize>, usize)> = Vec::new();
        let json = walk_body_paths(body, |path, shared, ty| {
            at.truncate(shared);
            for key in &path[shared..] {
                let (parent, bytes) = at.last().copied().unwrap_or((Some(0), 0));
                let node = parent.and_then(|parent| {
                    let nodes: &HashMap<(usize, Cow<'_, str>), usize, S> = &self.nodes;
                    nodes.get(&(parent, Cow::Borrowed(key))).copied()
                });
                at.push((node, bytes + key.len()));
            }
            let (found, path_bytes) = at.last().copied().unwrap_or((Some(0), 0));
            if let Some(counts) = found.map(|node| &mut self.counts[node])
                && counts.records() > 0
            {
                counts.add(ty);
                return;
            }
            // `bytes` only grows, so a path refused here is refused again.
            let bytes = self.bytes + path_bytes;
            if self.paths >= self.max_paths || bytes > self.max_bytes {
                past_limit = true;
                return;
            }
            self.paths += 1;
            self.bytes = bytes;
            let mut node = 0;
            for (key, (known, _)) in path.iter().zip(&mut at) {
                node = *known.get_or_insert_with(|| {
                    let added = self.counts.len();
                    self.counts.push(TypeCounts::default());
                    self.nodes.insert((node, Cow::Owned(key.clone())), added);
                    added
                });
            }
            self.counts[node].add(ty);
        });
        self.json_object_records += u64::from(json == BodyJson::Object);
        self.records_past_limit += u64::from(past_limit);
    }

    /// The held paths, in no order.
    fn held(&self) -> Vec<(Vec<String>, TypeCounts)> {
        let mut above = vec![(0, ""); self.counts.len()];
        for ((parent, key), &node) in &self.nodes {
            above[node] = (*parent, key);
        }
        let held = self.counts.iter().enumerate();
        held.filter(|(_, counts)| counts.records() > 0)
            .map(|(mut node, counts)| {
                let mut path = Vec::new();
                while node > 0 {
                    path.push(above[node].1.to_string());
                    node = above[node].0;
                }
                path.reverse();
                (path, *counts)
            })
            .collect()
    }
}

/// `take` of `len` positions at even distances, ascending.
fn spread(len: u64, take: u64) -> impl Iterator<Item = u64> {
    let take = take.min(len);
    (0..take).map(move |i| at_fraction(2 * i + 1, 2 * take, len))
}

/// `len * part / whole`, rounded down.
fn at_fraction(part: u64, whole: u64, len: u64) -> u64 {
    u64::try_from(u128::from(len) * u128::from(part) / u128::from(whole.max(1))).unwrap_or(u64::MAX)
}

/// `take` positions of the ascending `times`, ascending, or all of them when
/// there are not more. The span of the times has `take` equal parts, and for the
/// middle of each, oldest first, the nearest time not taken yet is taken, of two
/// equally near the earlier.
fn nearest_to_even_instants(times: &[i64], take: u64) -> Vec<usize> {
    let mut free: Vec<usize> = (0..times.len()).collect();
    let (Some(first), Some(last)) = (times.first(), times.last()) else {
        return free;
    };
    if take >= times.len() as u64 {
        return free;
    }
    let mut taken = Vec::new();
    for i in 0..take {
        let after_first = at_fraction(2 * i + 1, 2 * take, last.abs_diff(*first));
        let instant = first.saturating_add_unsigned(after_first);
        let nearest = (0..free.len()).min_by_key(|&at| instant.abs_diff(times[free[at]]));
        taken.extend(nearest.map(|at| free.remove(at)));
    }
    taken.sort_unstable();
    taken
}

/// The records sampled from a tenant's objects.
struct Sample {
    tally: PathTally,
    objects_read: u64,
    /// The reads of the log objects.
    accounting: QueryAccounting,
    records_read: u64,
    /// `--max-records` left a record out.
    records_left_out: bool,
}

impl Sample {
    /// Samples `quota` records of one object, fewer when the window or an
    /// erasure leaves fewer, and returns how many it took.
    async fn read_object(
        &mut self,
        fetcher: &LogSegmentFetcher,
        segment: &SegmentRef,
        tenant_hash: TenantHash,
        query: &LogQuery,
        predicates: &[ErasurePredicate],
        quota: u64,
    ) -> anyhow::Result<u64> {
        // An erasure matches attributes; nothing else here reads one.
        let columns = if predicates.is_empty() {
            ColumnSelection::fixed_only().with_body()
        } else {
            ColumnSelection::all()
        };
        let failed = |err: &dyn std::fmt::Display| {
            anyhow::anyhow!(
                "failed to read log segment {}: {err}",
                segment.data_object_key
            )
        };
        let Some(mut scan) = fetcher
            .scan_accounted_with_tenant(segment, tenant_hash, query, &columns, &self.accounting)
            .await
            .map_err(|err| match err {
                LogFetchError::Store {
                    source: StoreError::NotFound,
                    ..
                } => failed(
                    &"the object is not in the store. A compaction or retention can have removed \
                      it after this command listed it: run the command again",
                ),
                err => failed(&err),
            })?
        else {
            return Ok(0);
        };
        self.objects_read += 1;
        let blocks = scan.remaining_blocks() as u64;
        let chosen: Vec<u64> = spread(blocks, quota).collect();
        self.records_left_out |= (chosen.len() as u64) < blocks;
        let whole = quota >= segment.sample_count;
        let (mut at, mut taken) = (0, 0);
        for (i, &block) in chosen.iter().enumerate() {
            while at < block {
                scan.skip_next_block();
                at += 1;
            }
            at += 1;
            let Some(mut records) = scan.next_block().map_err(|err| failed(&err))? else {
                break;
            };
            retain_unerased_log_records(&mut records, predicates).map_err(|err| failed(&err))?;
            let len = records.len() as u64;
            // Blocks differ in size, so an even split could leave records of an
            // object that fits its quota.
            let take = if whole {
                len
            } else {
                let blocks_left = (chosen.len() - i) as u64;
                (quota - taken).div_ceil(blocks_left).min(len)
            };
            self.records_left_out |= take < len;
            self.add_records(&records, take);
            taken += take;
        }
        Ok(taken)
    }

    fn add_records(&mut self, records: &[LogRecord], take: u64) {
        for index in spread(records.len() as u64, take) {
            self.tally.add_body(&records[index as usize].body);
        }
        self.records_read += take;
    }
}

/// Sample the tenant's logs and print the report. `cli_flags` are the store and
/// tenancy flags of this invocation, for the command the report prints.
pub async fn suggest_to(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    opts: &SuggestOptions,
    cli_flags: &[String],
    now_ns: i64,
    out: &mut dyn Write,
) -> anyhow::Result<()> {
    let report = suggest(store, selection, opts, cli_flags, now_ns).await?;
    if opts.json {
        let json = serde_json::to_string_pretty(&report)?;
        writeln!(out, "{}", escape_hidden(&json))?;
    } else {
        write_text(&report, out)?;
    }
    Ok(())
}

pub async fn suggest(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    opts: &SuggestOptions,
    cli_flags: &[String],
    now_ns: i64,
) -> anyhow::Result<Report> {
    let end_ns = opts.end_ns.unwrap_or(now_ns);
    let start_ns = opts
        .start_ns
        .unwrap_or_else(|| end_ns.saturating_sub(DEFAULT_WINDOW_NS).max(0));
    if start_ns >= end_ns {
        anyhow::bail!("--start must be before --end");
    }
    let tenant_hash = TenantId::new(&opts.tenant).hash();
    require_tenant_data_present(
        selection,
        store.as_ref(),
        "body-path suggest",
        &opts.tenant,
        &tenant_hash,
    )
    .await?;
    let config = read_config_values(store.as_ref(), &tenant_hash)
        .await?
        .unwrap_or_else(|| TenantConfig::new(TenantLifecycleState::Active));

    let snapshot = resolve_snapshot(
        &store,
        &tenant_hash,
        Signal::Logs,
        start_ns,
        end_ns,
        opts.shards,
        opts.max_ingest_lag_ns,
        now_ns,
    )
    .await?;
    let predicates = snapshot_pending_erasure_predicates(&snapshot);
    let last_ns = fetch_range_end_ns(end_ns);
    let query = LogQuery::new(start_ns, last_ns).with_erasure(predicates.clone());
    let mut segments: Vec<&SegmentRef> = snapshot
        .segments
        .iter()
        .filter(|segment| LogSegmentFetcher::ts_range_relevant(segment, start_ns, last_ns))
        .collect();
    // An object's time is that of its last record, at most the end of the window.
    // Its first record can be a late one of any old hour.
    let time = |segment: &SegmentRef| segment.max_event_ts_ns.min(last_ns);
    segments.sort_by_key(|s| (time(s), s.data_object_key.as_str()));
    let times: Vec<i64> = segments.iter().map(|segment| time(segment)).collect();
    // A chosen object gives at least one record, so `--max-records` limits the
    // objects too.
    let wanted = opts.max_objects.min(segments.len() as u64);
    let take = wanted.min(opts.max_records);
    let mut chosen: Vec<&SegmentRef> = nearest_to_even_instants(&times, take)
        .into_iter()
        .map(|index| segments[index])
        .collect();
    // Smallest first: what an object has no records for is split over the rest.
    chosen.sort_by_key(|segment| segment.sample_count);

    let fetcher = LogSegmentFetcher::new(store);
    let mut sample = Sample {
        tally: PathTally::new(MAX_DISTINCT_PATHS, MAX_PATH_BYTES),
        objects_read: 0,
        accounting: QueryAccounting::new(),
        records_read: 0,
        records_left_out: take < wanted,
    };
    let mut left = opts.max_records;
    for (i, segment) in chosen.iter().enumerate() {
        let quota = left / (chosen.len() - i) as u64;
        let taken = sample
            .read_object(&fetcher, segment, tenant_hash, &query, &predicates, quota)
            .await?;
        left = left.saturating_sub(taken);
    }

    Ok(report(
        opts,
        cli_flags,
        (start_ns, end_ns),
        segments.len() as u64,
        &config,
        sample,
    ))
}

fn report(
    opts: &SuggestOptions,
    cli_flags: &[String],
    (start_ns, end_ns): (i64, i64),
    objects_in_window: u64,
    config: &TenantConfig,
    sample: Sample,
) -> Report {
    let tally = sample.tally;
    let reads = sample.accounting.snapshot();
    let mut counts = tally.held();
    let distinct_paths = counts.len() as u64;
    counts.sort_by(|(a_path, a), (b_path, b)| {
        b.records()
            .cmp(&a.records())
            .then_with(|| a_path.cmp(b_path))
    });
    let mut paths = counts.into_iter().map(|(path, types)| {
        let commonest = types.commonest();
        PathReport {
            records: types.records(),
            share: types.records() as f64 / sample.records_read as f64,
            types,
            suggested_type: commonest.map(|(ty, _)| spelling(ty)),
            null_as_suggested: commonest.map(|(_, count)| types.records() - count),
            declared_as: declared_as(config, &path),
            refused: refusal(&path),
            path,
        }
    });
    // The command may name a path past `--top`, which is a limit on the print.
    let mut shown = Vec::new();
    let mut first = None;
    for path in &mut paths {
        if first.is_none()
            && path.suggested_type.is_some()
            && path.declared_as.is_empty()
            && path.refused.is_none()
        {
            first = Some(path.clone());
        }
        if (shown.len() as u64) < opts.top {
            shown.push(path);
        } else if first.is_some() {
            break;
        }
    }
    let declare_command = first
        .filter(|_| accepts_another_path(config))
        .and_then(|path| declare_command_for(&opts.tenant, cli_flags, config, &path));
    Report {
        tenant: opts.tenant.clone(),
        start: rfc3339(start_ns),
        end: rfc3339(end_ns),
        objects_in_window,
        objects_read: sample.objects_read,
        object_requests: reads.total_s3_requests(),
        object_bytes_read: reads.total_s3_bytes(),
        records_read: sample.records_read,
        json_object_records: tally.json_object_records,
        stopped_by_max_objects: objects_in_window > opts.max_objects,
        stopped_by_max_records: sample.records_left_out,
        distinct_paths,
        path_limit_reached: tally.records_past_limit > 0,
        records_past_path_limit: tally.records_past_limit,
        paths: shown,
        declare_command_requires: declare_command.as_ref().map(|_| {
            format!(
                "every process that reads this bucket runs a release that reads tenant config \
                 record version {TENANT_CONFIG_BODY_PATH_WRITER_VERSION}"
            )
        }),
        declare_command,
    }
}

fn rfc3339(ns: i64) -> String {
    let at = UNIX_EPOCH + Duration::from_nanos(u64::try_from(ns).unwrap_or(0));
    humantime::format_rfc3339(at).to_string()
}

fn declared_as(config: &TenantConfig, path: &[String]) -> Vec<String> {
    config
        .unvalidated_body_paths()
        .filter(|(_, _, declared)| *declared == path)
        .map(|(name, ty, _)| match ty {
            Ok(ty) => format!("{name}:{}", spelling(ty)),
            Err(got) => format!("{name}:<invalid type {got}>"),
        })
        .collect()
}

/// Why `declare` refuses `path` whatever its type and its name.
fn refusal(path: &[String]) -> Option<String> {
    let declared = DeclaredBodyPath {
        path: path.to_vec(),
        ty: DeclaredColumnType::Str,
        name: FALLBACK_NAME.to_string(),
    };
    Some(match validate_body_paths(&[declared], &[]).err()? {
        BodyPathError::EmptyPathKey { .. } => "it has an empty key".to_string(),
        BodyPathError::TooManyPathKeys { count, max } => {
            format!("it has {count} keys, over the limit of {max}")
        }
        BodyPathError::PathTooLong { len, max, .. } => {
            format!("its reserved column name would be {len} bytes, over the limit of {max}")
        }
        other => other.to_string(),
    })
}

/// Whether `declare` can add a path to the tenant's stored list at all.
fn accepts_another_path(config: &TenantConfig) -> bool {
    config
        .body_paths()
        .is_ok_and(|paths| paths.len() < MAX_BODY_PATHS)
}

/// The SQL name of a path with no ASCII letter or digit.
const FALLBACK_NAME: &str = "body_path";

/// A SQL column name for `path` that `declare` accepts and no statement has to
/// quote: `body_`, which no SQL keyword starts with, and the ASCII letters and
/// digits of the keys in lower case. A name that is taken, in any letter case,
/// gets a number.
fn column_name(config: &TenantConfig, path: &[String]) -> String {
    let taken: HashSet<String> = FIXED_LOGS_SQL_COLUMNS
        .into_iter()
        .chain(ESQL_RESERVED_NAMES)
        .chain(config.unvalidated_body_paths().map(|(name, _, _)| name))
        .chain(
            config
                .typed_attr_columns
                .iter()
                .flatten()
                .map(|c| c.key.as_str()),
        )
        .map(str::to_lowercase)
        .collect();
    let words: Vec<String> = path
        .iter()
        .flat_map(|key| key.split(|c: char| !c.is_ascii_alphanumeric()))
        .filter(|word| !word.is_empty())
        .map(str::to_ascii_lowercase)
        .collect();
    let base = if words.is_empty() {
        FALLBACK_NAME.to_string()
    } else {
        format!("body_{}", words.join("_"))
    };
    let mut name = base.clone();
    let mut number = 2;
    while taken.contains(&name) {
        name = format!("{base}_{number}");
        number += 1;
    }
    name
}

fn declare_command_for(
    tenant: &str,
    cli_flags: &[String],
    config: &TenantConfig,
    path: &PathReport,
) -> Option<String> {
    let flags: String = cli_flags
        .iter()
        .map(|word| format!("{} ", shell_word(word)))
        .collect();
    Some(format!(
        "ravel-cli {flags}body-path declare --tenant={} --path-json {} --type {} --name {} \
         --readers-rolled-out",
        shell_word(tenant),
        shell_word(&path_json(&path.path)),
        path.suggested_type?,
        column_name(config, &path.path),
    ))
}

fn write_text(report: &Report, out: &mut dyn Write) -> anyhow::Result<()> {
    writeln!(
        out,
        "tenant {}, logs from {} to {}",
        report.tenant, report.start, report.end
    )?;
    if report.objects_in_window == 0 {
        writeln!(out, "no logs in the window")?;
        return Ok(());
    }
    writeln!(
        out,
        "sampled: {} record(s) from {} of {} log object(s) in the window",
        report.records_read, report.objects_read, report.objects_in_window
    )?;
    writeln!(
        out,
        "read: {} byte(s) in {} request(s) from those objects, without the catalog and config \
         reads",
        report.object_bytes_read, report.object_requests
    )?;
    let stopped = match (report.stopped_by_max_objects, report.stopped_by_max_records) {
        (false, false) => "no limit stopped the sample",
        (true, false) => "--max-objects stopped the sample",
        (false, true) => "--max-records stopped the sample",
        (true, true) => "--max-objects and --max-records stopped the sample",
    };
    writeln!(out, "{stopped}")?;
    writeln!(
        out,
        "records whose body is a JSON object: {}",
        report.json_object_records
    )?;
    if report.path_limit_reached {
        writeln!(
            out,
            "distinct paths: {} held, and the limit on paths or on key bytes is reached. Some paths \
             first seen after that are left out: {} sampled record(s) have one, and no path that \
             is missing is in more. The counts below are complete",
            report.distinct_paths, report.records_past_path_limit
        )?;
    } else {
        writeln!(out, "distinct paths: {}", report.distinct_paths)?;
    }
    if report.paths.is_empty() {
        return Ok(());
    }
    writeln!(
        out,
        "the {} path(s) in the most sampled records (key names come from the log bodies and can \
         be personal data):",
        report.paths.len()
    )?;
    for path in &report.paths {
        let TypeCounts {
            str,
            i64,
            bool,
            other,
        } = path.types;
        let json = path_json(&path.path);
        write!(
            out,
            "  {json} records={} share={:.1}% str={str} i64={i64} bool={bool} other={other}",
            path.records,
            path.share * 100.0
        )?;
        match (path.suggested_type, path.null_as_suggested) {
            (Some(ty), Some(null)) => write!(out, " type={ty} null={null}")?,
            _ => write!(out, " type=none")?,
        }
        for declared in &path.declared_as {
            write!(out, " [declared as {}]", shown(declared))?;
        }
        if let Some(reason) = &path.refused {
            write!(out, " [cannot be declared: {}]", shown(reason))?;
        }
        writeln!(out)?;
    }
    writeln!(
        out,
        "type is the most frequent declarable type, null the records with a value of another \
         type, which read NULL in a column of it. other is a number with a fraction or an \
         exponent or outside i64, null, or an array"
    )?;
    match (&report.declare_command, &report.declare_command_requires) {
        (Some(command), Some(requires)) => writeln!(
            out,
            "to declare the first path that can be, once {requires}:\n  {command}"
        )?,
        _ => writeln!(
            out,
            "no declare command: each path is declared or refused or has no declarable type, or \
             the tenant's stored list is full or not usable (see `ravel-cli body-path list`)"
        )?,
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use ravel_catalog::DeclaredTypedColumn;

    use super::*;

    fn path(keys: &[&str]) -> Vec<String> {
        keys.iter().map(|k| k.to_string()).collect()
    }

    fn declared(keys: &[&str], name: &str) -> DeclaredBodyPath {
        DeclaredBodyPath {
            path: path(keys),
            ty: DeclaredColumnType::Str,
            name: name.to_string(),
        }
    }

    fn config(paths: Vec<DeclaredBodyPath>) -> TenantConfig {
        let mut config = TenantConfig::new(TenantLifecycleState::Active);
        config
            .set_body_paths(paths, ravel_catalog::StorageLayoutWrite::ReadersRolledOut)
            .expect("valid paths");
        config
    }

    #[test]
    fn spread_takes_the_middle_of_equal_parts() {
        let of = |len, take| spread(len, take).collect::<Vec<_>>();
        assert_eq!(of(10, 1), [5]);
        assert_eq!(of(10, 3), [1, 5, 8]);
        assert_eq!(of(3, 3), [0, 1, 2]);
        assert_eq!(of(3, 9), [0, 1, 2]);
        assert!(of(0, 9).is_empty());
        assert!(of(9, 0).is_empty());
        assert_eq!(of(u64::MAX, 1), [u64::MAX / 2]);
    }

    /// Of equal counts the first of str, i64, bool, and a value that no column
    /// takes is not a type.
    #[test]
    fn the_commonest_type_is_one_that_can_be_declared() {
        let counts = |str, i64, bool, other| TypeCounts {
            str,
            i64,
            bool,
            other,
        };
        assert_eq!(
            counts(2, 2, 2, 9).commonest(),
            Some((DeclaredColumnType::Str, 2))
        );
        assert_eq!(
            counts(1, 2, 2, 0).commonest(),
            Some((DeclaredColumnType::I64, 2))
        );
        assert_eq!(
            counts(1, 2, 3, 0).commonest(),
            Some((DeclaredColumnType::Bool, 3))
        );
        assert_eq!(counts(0, 0, 0, 9).commonest(), None);
    }

    #[test]
    fn the_nearest_times_to_even_instants_are_taken_once() {
        // The instants are 10, 30, 50, 70 and 90.
        let times = [0, 2, 31, 90, 91, 92, 93, 100];
        assert_eq!(nearest_to_even_instants(&times, 5), [1, 2, 3, 4, 5]);
        // The one instant is 5, as near to 4 as to 6.
        assert_eq!(nearest_to_even_instants(&[0, 4, 6, 10], 1), [1]);
        assert_eq!(nearest_to_even_instants(&[7, 7, 7], 2), [0, 1]);
        assert_eq!(nearest_to_even_instants(&[1, 2], 2), [0, 1]);
        assert_eq!(nearest_to_even_instants(&[1, 2], 9), [0, 1]);
        assert!(nearest_to_even_instants(&[], 9).is_empty());
        assert_eq!(nearest_to_even_instants(&[i64::MIN, 0, i64::MAX], 1), [1]);
    }

    /// Both limits leave a path out for good: one that would fit after a longer
    /// one was refused is held, and its count is complete.
    #[test]
    fn a_path_is_held_from_its_first_record_or_never() {
        let bodies = [
            r#"{"aa":1,"bbbb":1}"#,
            r#"{"cccc":1,"dd":1,"aa":1}"#,
            r#"{"cccc":1,"dd":1}"#,
            r#"{"aa":"x"}"#,
        ];
        for (max_paths, max_bytes, held, past) in [
            (2, 100, vec![("aa", 3), ("bbbb", 1)], 2),
            (9, 8, vec![("aa", 3), ("bbbb", 1), ("dd", 2)], 2),
            (
                9,
                12,
                vec![("aa", 3), ("bbbb", 1), ("cccc", 2), ("dd", 2)],
                0,
            ),
        ] {
            let mut tally = PathTally::new(max_paths, max_bytes);
            for body in bodies {
                tally.add_body(body);
            }
            let found = tally.held();
            let mut counts: Vec<(&str, u64)> = found
                .iter()
                .map(|(path, types)| (path[0].as_str(), types.records()))
                .collect();
            counts.sort_unstable();
            assert_eq!(counts, held, "{max_paths} {max_bytes}");
            assert_eq!(tally.records_past_limit, past, "{max_paths} {max_bytes}");
        }
    }

    /// A key is the same path only below the same keys, a path can lead to a
    /// value in one record and to an object in another, and the byte limit counts
    /// all keys of each path, 3 + 3 + 1 + 2 here.
    #[test]
    fn held_paths_are_told_apart_by_all_their_keys() {
        for (max_bytes, past) in [(9, 0), (8, 1)] {
            let mut tally = PathTally::new(9, max_bytes);
            tally.add_body(r#"{"a":{"b":{"c":1},"b2":{}},"x":{"b":{"c":"s"}}}"#);
            tally.add_body(r#"{"a":true,"x":{"b":{"c":1}}}"#);
            tally.add_body(r#"{"a":{"b":7}}"#);
            let mut held = tally.held();
            held.sort_by(|(a, _), (b, _)| a.cmp(b));
            let counts = |str, i64, bool| TypeCounts {
                str,
                i64,
                bool,
                other: 0,
            };
            let mut want = vec![
                (path(&["a"]), counts(0, 0, 1)),
                (path(&["a", "b"]), counts(0, 1, 0)),
                (path(&["a", "b", "c"]), counts(0, 1, 0)),
                (path(&["x", "b", "c"]), counts(1, 1, 0)),
            ];
            if past > 0 {
                want.remove(1);
            }
            assert_eq!(held, want, "{max_bytes}");
            assert_eq!(tally.records_past_limit, past, "{max_bytes}");
        }
    }

    /// Counts the key bytes it hashes, and not the node numbers and the
    /// terminators that go with them.
    #[derive(Clone, Default)]
    struct CountKeyBytes(std::rc::Rc<std::cell::Cell<usize>>, RandomState);

    struct CountingHasher(CountKeyBytes, std::hash::DefaultHasher);

    impl BuildHasher for CountKeyBytes {
        type Hasher = CountingHasher;

        fn build_hasher(&self) -> CountingHasher {
            CountingHasher(self.clone(), self.1.build_hasher())
        }
    }

    impl std::hash::Hasher for CountingHasher {
        fn write(&mut self, bytes: &[u8]) {
            self.0.0.set(self.0.0.get() + bytes.len());
            self.1.write(bytes);
        }

        fn write_u8(&mut self, n: u8) {
            self.1.write_u8(n);
        }

        fn write_usize(&mut self, n: usize) {
            self.1.write_usize(n);
        }

        fn finish(&self) -> u64 {
            self.1.finish()
        }
    }

    /// A 64 KiB body whose outer key is half of it and is on the path of each of
    /// its 3,000 values. The keys are hashed once to be found and once to be
    /// added, whether the limits hold the paths or refuse them.
    ///
    /// FLIP (`add_body`): `shared` taken as 0, which looks up the whole path for
    /// each value.
    #[test]
    fn the_keys_of_a_body_are_hashed_a_fixed_number_of_times() {
        let outer = "k".repeat(32 << 10);
        let values: Vec<String> = (0..3_000).map(|i| format!(r#""{i:04}":1"#)).collect();
        let body = format!(r#"{{"{outer}":{{{}}}}}"#, values.join(","));
        let keys = outer.len() + 4 * values.len();
        // `first` has 4 bytes less than two times the keys: below an `outer` with
        // no node, the first value is added and not looked up.
        for (max_bytes, held, first, again) in [
            (usize::MAX, 3_001, 2 * keys - 4, keys),
            // One path of the body fits beside the path `x`.
            (1 + outer.len() + 4, 2, keys + outer.len(), keys),
            // None does, so `outer` has no node and no key below it is looked up.
            (1 + outer.len(), 1, outer.len(), outer.len()),
        ] {
            let hasher = CountKeyBytes::default();
            let mut tally = PathTally::with_hasher(MAX_DISTINCT_PATHS, max_bytes, hasher.clone());
            // A table that grows hashes its keys again.
            tally.nodes.reserve(MAX_DISTINCT_PATHS);
            // An empty table is not hashed for.
            tally.add_body(r#"{"x":1}"#);
            for expected in [first, again] {
                hasher.0.set(0);
                tally.add_body(&body);
                assert_eq!(hasher.0.get(), expected, "{max_bytes}");
            }
            assert_eq!(tally.paths, held, "{max_bytes}");
        }
    }

    /// Every name is one `declare` takes beside what the record has, and none
    /// differs from a taken one in letter case alone.
    #[test]
    fn a_suggested_name_is_free_and_accepted() {
        let mut config = config(vec![
            declared(&["x"], "body_level"),
            declared(&["y"], "Body_Level_2"),
        ]);
        config.typed_attr_columns = Some(vec![DeclaredTypedColumn {
            key: "body_ok".to_string(),
            ty: DeclaredColumnType::Bool,
        }]);
        for (keys, name) in [
            (&["user", "id"][..], "body_user_id"),
            (&["http.route"], "body_http_route"),
            (&["Level"], "body_level_3"),
            (&["ok"], "body_ok_2"),
            (&["body"], "body_body"),
            (&["message"], "body_message"),
            (&["@timestamp"], "body_timestamp"),
            (&["select"], "body_select"),
            (&["1st"], "body_1st"),
            (&["é", "\n"], "body_path"),
        ] {
            let suggested = column_name(&config, &path(keys));
            assert_eq!(suggested, name, "{keys:?}");
            let mut paths = config.body_paths().expect("valid");
            paths.push(declared(keys, &suggested));
            let attributes = config.typed_attr_columns.clone().unwrap_or_default();
            validate_body_paths(&paths, &attributes).expect("declare takes it");
        }
    }

    /// The command repeats the flags of this run and quotes what a shell would
    /// split, and there is none once the list of the tenant is full.
    #[test]
    fn the_command_is_quoted_and_needs_a_free_place() {
        let sampled = PathReport {
            path: path(&["it's"]),
            records: 1,
            share: 1.0,
            types: TypeCounts::default(),
            suggested_type: Some("str"),
            null_as_suggested: Some(0),
            declared_as: Vec::new(),
            refused: None,
        };
        let flags = ["--store", "s3", "--s3-bucket", "my bucket"].map(str::to_string);
        assert_eq!(
            declare_command_for("a b", &flags, &config(Vec::new()), &sampled).as_deref(),
            Some(
                "ravel-cli --store s3 --s3-bucket 'my bucket' body-path declare --tenant='a b' \
                 --path-json '[\"it'\\''s\"]' --type str --name body_it_s --readers-rolled-out"
            )
        );
        let full = |count: usize| {
            config(
                (0..count)
                    .map(|i| declared(&[&format!("k{i}")], &format!("c{i}")))
                    .collect(),
            )
        };
        assert!(accepts_another_path(&full(MAX_BODY_PATHS - 1)));
        assert!(!accepts_another_path(&full(MAX_BODY_PATHS)));
    }
}
