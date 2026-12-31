//! S1c (issue #5263, docs/adrs/5255-persistent-count-index.md decisions 7 and
//! 11): the shipping count-index builder in the census. Report-only: nothing
//! in production calls this module, and nothing it builds leaves memory.
//!
//! Per compaction output the census groups, [`S1cSeed`] re-creates the L0
//! inputs that output was compacted from and writes them into a
//! [`MemoryStore`] under the same `(shard, ingest_hour_bucket)`:
//!
//! - **Cut by time.** The output's rows are ordered by ingest time (the row's
//!   observed timestamp, which ingest sets to the receive time when the
//!   client sends none; the event timestamp where it is zero) and an input
//!   closes every [`S1cGeometry::seed_input_rows`] rows of that order. Each
//!   input then spans every stream that was active in its window, as an
//!   ingest flush does, so the compactor's geometry check sees the decode
//!   amplification a production bucket shows and picks its route the same way.
//! - **Written as the served objects were.** What compaction learns from its
//!   inputs ([`InputSettings`]: POSTINGS fields, KEY_IDX fields, declared
//!   columns, sort descriptor and clustering generation, bloom scope) is read
//!   from the output's served objects, and every seeded input is written with
//!   it. A setting that cannot be read or reproduced refuses the cell
//!   ([`S1cError::Setting`]).
//!
//! [`run_output`] then compacts that bucket with
//! `ravel_maintain::compact_bucket`, the code a server compaction runs, at the
//! cell's [`S1cGeometry`]: `count_index_build` on at the builder budget, the
//! stored-target probe and its reuse at the geometry's stored target, and the
//! level-2 worker count pinned to the production value
//! ([`S1cGeometry::level2_workers`]) or, when none is given, derived by the
//! compactor and stamped with where its cores came from. The scatter route is
//! off, where a default server's is on ([`S1cPartsKind::DefaultServer`] names
//! that divergence), unless the geometry turns it on
//! ([`S1cGeometry::with_scatter_route`], cell S1, issue #5340): a unit the
//! compactor then sends to the route is built by the route's range workers,
//! one count-index builder each, and any other unit runs as with it off.
//!
//! The reference is the unbounded census ([`super::CensusBuilder`]) over the
//! parts that compaction published, read back in part order, so the builder
//! and the census number the same blocks. An abandoned or not-built output
//! counts as not indexed in every coverage row, and its block count is the
//! census's: an abandoned builder's `total_blocks` counts only the blocks it
//! committed before it gave up. The coverage rows read each output's first
//! index-on run; the abandoned and not-built rows read all of them.
//!
//! [`S1cGeometry::with_range_workers`] sets the route's range workers and
//! prices each unit as a server with ingest idle and one unit running does
//! ([`unloaded_grant`], issue #5440), and each index-on run's builders are
//! reported from its build result ([`S1cBuilderRun`]). With the
//! `stage-timing` feature each index-on run's CPU is also split by what
//! reading probe-closed parts back costs ([`S1cIndexOnCpu`], issue #5389).
//!
//! The build CPU is process CPU around each compaction, plus, for the index-on
//! run, around encoding its `.cidx` object, minus the index-off run of the
//! same seeded inputs, paired per repeat.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use ravel_codec::count_index::{CountIndexBuilder, CountIndexOutput};
use ravel_codec::didx::{CountIndexBinding, CountIndexMeta, CoveredObject, encode_count_index};
use ravel_codec::tokenizer::{TOKENIZER_ID as CODEC_TOKENIZER_ID, for_each_token_bytes};
use ravel_commit::keys;
use ravel_commit::record::{self, NewCommitRecord};
use ravel_logseg::field_dir::FieldDir;
use ravel_logseg::footer::{self, SortDescriptor, kind};
use ravel_logseg::key_index::{self, KeyType};
use ravel_logseg::postings::PostingsSection;
use ravel_logseg::rlog_bloom::RlogBloomSection;
use ravel_logseg::{
    AttrValue, BloomScope, ColumnSelection, FieldType, LogRecord, LogSegError, ObjectIdentity,
    Predicate, RlogConfig, RlogReader, RlogWriter, read_section, stream_attr_pairs,
};
use ravel_maintain::compact::{
    AdmissionDecision, UnitGrant, UnitPacing, decide_admission_under_plan, route_unit_estimate,
    unit_estimate,
};
use ravel_maintain::cpu_share::{
    CpuSharePolicy, CpuShareReason, DEFAULT_INGEST_IDLE, IngestActivity, UnitCpuPlan, plan_unit_cpu,
};
use ravel_maintain::rlog::{estimate_record, listing_level1_shape, scatter_route_available};
use ravel_maintain::{
    Bucket, CompactionOutcome, CompactorConfig, CountIndexReport, CountIndexResult,
    DEFAULT_COUNT_INDEX_BUILDER_BUDGET_BYTES, FixedClock, L1PartMemoryTargetSource,
    MergeMemoryTracker, NOT_BUILT_SHARE_TOO_SMALL, RequestLedger, ResolvedL1PartMemoryTarget,
    RunRequestReport, compact_bucket, deduct_count_index_budget, host_memory_budget_bytes,
    merge_memory_budget_bytes,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, list_all};
use ravel_proto::commit::v1::CompactionRecord;
use ravel_server::config::{CgroupLimitScope, HostProfile};
use ravel_types::declared_stats::{DeclaredColumnStat, DeclaredStatType, DeclaredStatValue};
use ravel_types::logstream::LogStreamId;
use ravel_types::{Signal, TenantHash};
use serde::Serialize;
use tracing::instrument::WithSubscriber;
use tracing_subscriber::filter::{FilterFn, LevelFilter};
use tracing_subscriber::layer::{Context, SubscriberExt};
use uuid::Uuid;

use super::count_index::{
    ExpectRows, TermDigest, counts_digest, decide_band, parse_expect_rows, single_token,
};
use super::{CensusBuilder, CensusConfig, Decision, Figure, OutputKey};

const NS_PER_HOUR: i64 = 3_600_000_000_000;
/// The FIELD_DIR entry cap compaction decodes an input's directory under.
const MAX_FIELD_DIR_ENTRIES: u64 = 1 << 20;

/// The stored-size cap of the server-parts geometry: `--max-l1-part-bytes
/// 5500000`, the cap A2, C2 and D2 were compacted at (ADR-5255, "How A2 was
/// compacted").
pub const SERVER_PART_BYTES: u64 = 5_500_000;
/// Rows at which a seeded L0 input closes, by default (`--input-rows`).
pub const SEED_INPUT_ROWS: usize = 65_536;
/// Decoded rows the seeder holds for its open inputs before it encodes the
/// largest of them aside, to bound its memory.
pub const SEED_SPILL_ROWS: usize = 1 << 21;
/// META's builder id on the encoded index whose bytes `s1c_ci_share` counts.
pub const BUILDER_ID: &str = "ravel-bench-s1c";
/// The repeat count below which the CPU row reports but does not decide
/// (ADR-5255 decision 11: "median of 5").
pub const S1C_CPU_MIN_REPEAT: usize = 5;

/// Count index share at or under which a cell may go, and above which it
/// stops (ADR-5255 decision 11, `5165.md:364`).
pub const S1C_GO_SHARE: f64 = 0.02;
pub const S1C_STOP_SHARE: f64 = 0.04;
/// Build CPU over the same encode without the sink, µs per row.
pub const S1C_GO_CPU_US_PER_ROW: f64 = 2.5;
pub const S1C_STOP_CPU_US_PER_ROW: f64 = 4.0;
/// Rows per thousand of an output whose input order is in doubt (ordered
/// outside the output's ingest hour, or by event time), at or under which
/// the order row may go; above it the cut is not ingest order and the cell
/// is between.
pub const S1C_ORDER_MAX_PER_MILLE: u64 = 1;

/// `CompactorConfig::min_compaction_inputs` of every S1c compaction, below
/// the production `DEFAULT_MIN_COMPACTION_INPUTS` (2). An output of one
/// served object under `--input-rows` rows seeds one input, and at 2 the
/// compactor would skip its bucket and measure nothing. The setting only
/// decides whether a bucket compacts, so an output seeded into two or more
/// inputs compacts as production would; a one-input output is one production
/// leaves uncompacted and unindexed. The cell stamp prints it.
pub const S1C_MIN_COMPACTION_INPUTS: usize = 1;

/// True when `count` of an output's `rows` is at most
/// [`S1C_ORDER_MAX_PER_MILLE`] per thousand of them.
pub fn order_within(count: u64, rows: u64) -> bool {
    u128::from(count) * 1_000 <= u128::from(rows) * u128::from(S1C_ORDER_MAX_PER_MILLE)
}

/// Why S1c could not run a cell.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum S1cError {
    /// The seeded inputs cannot carry what compaction would learn from the
    /// served objects: `setting` names it.
    #[error(
        "S1c refused: the seeded inputs cannot reproduce the served objects' {setting} \
         ({object}: {detail})"
    )]
    Setting {
        setting: &'static str,
        object: String,
        detail: String,
    },
    #[error("{0}")]
    Run(String),
}

impl From<String> for S1cError {
    fn from(e: String) -> Self {
        S1cError::Run(e)
    }
}

impl From<&str> for S1cError {
    fn from(e: &str) -> Self {
        S1cError::Run(e.to_string())
    }
}

fn refuse(setting: &'static str, object: &str, detail: impl std::fmt::Display) -> S1cError {
    S1cError::Setting {
        setting,
        object: object.to_string(),
        detail: detail.to_string(),
    }
}

/// Compactor settings a test sets so a small fixture reaches a route a
/// census-sized output reaches at the defaults. A census run sets none, and
/// the cell stamp prints them.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct S1cOverrides {
    pub merge_resident_ceiling_bytes: Option<u64>,
    pub geometry_floor_decoded_rows: Option<u64>,
    pub rlog_range_records: Option<u64>,
    pub level1_workers: Option<usize>,
    pub rlog_run_memory_target_bytes: Option<u64>,
}

impl S1cOverrides {
    /// `none`, or `name=value` pairs joined by commas.
    pub fn stamp(&self) -> String {
        let mut v = Vec::new();
        if let Some(x) = self.merge_resident_ceiling_bytes {
            v.push(format!("merge_resident_ceiling_bytes={x}"));
        }
        if let Some(x) = self.geometry_floor_decoded_rows {
            v.push(format!("geometry_floor_decoded_rows={x}"));
        }
        if let Some(x) = self.rlog_range_records {
            v.push(format!("rlog_range_records={x}"));
        }
        if let Some(x) = self.level1_workers {
            v.push(format!("level1_workers={x}"));
        }
        if let Some(x) = self.rlog_run_memory_target_bytes {
            v.push(format!("rlog_run_memory_target_bytes={x}"));
        }
        if v.is_empty() {
            "none".to_string()
        } else {
            v.join(",")
        }
    }
}

/// `--range-workers`: the scatter route's range worker count.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RangeWorkers {
    /// A count, at most the unloaded core share.
    Count(usize),
    /// `max`: the count the route derives at the unloaded core share, which
    /// memory or the unit's ranges can lower.
    Max,
}

/// Parses `max` or a count of at least 1.
pub fn parse_range_workers(s: &str) -> Result<RangeWorkers, String> {
    if s == "max" {
        return Ok(RangeWorkers::Max);
    }
    match s.parse::<usize>() {
        Ok(n) if n > 0 => Ok(RangeWorkers::Count(n)),
        _ => Err(format!(
            "--range-workers {s:?}: expected max or a count above 0"
        )),
    }
}

/// A [`RangeWorkers`] resolved on the simulated server host
/// ([`S1cGeometry::range_worker_pin`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct RangeWorkersPin {
    /// The given count, or for `max` the count the route's sizing gives an
    /// index-on run before the unit's ranges are known.
    pub workers: usize,
    /// `range_workers_flag` for a count, `range_workers_max` for `max`.
    pub source: &'static str,
    /// [`DefaultServerParts::unloaded_core_share`].
    pub unloaded_core_share: usize,
}

/// Which part geometry a cell runs at, without its derived settings.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum S1cPartsKind {
    /// A hypothetical writer-on `ravel-cli maintain`'s
    /// ([`S1cGeometry::production`]): the memory target derived for one merge,
    /// with the stored target equal to it.
    Cli,
    /// `--server-parts`: the stored target at [`SERVER_PART_BYTES`], below
    /// the memory target, so parts close on the stored-target probe.
    Server,
    /// `--default-server-parts`: the part targets a ravel-server started with
    /// default flags and the count-index writer on derives, and the
    /// admission grant it gives each unit ([`DefaultServerParts`]). Two
    /// settings diverge from that server: the scatter route stays off (a
    /// default server sends a unit that fails the geometry check to the route
    /// first, and with the writer on builds its index there), unless
    /// [`S1cGeometry::with_scatter_route`] turns it on, and the unit is
    /// compacted alone, with no other unit's grant held.
    DefaultServer,
}

impl S1cPartsKind {
    /// The stamp's `geometry=` value.
    pub fn name(self) -> &'static str {
        match self {
            S1cPartsKind::Cli => "cli_parts",
            S1cPartsKind::Server => "server_parts",
            S1cPartsKind::DefaultServer => "default_server_parts",
        }
    }

    /// Whether an abandoned output reads STOP: on both server geometries,
    /// whose parts are a server's; between on the CLI's.
    pub fn abandoned_is_stop(self) -> bool {
        self != S1cPartsKind::Cli
    }
}

/// The host the default-server derivation runs on, field for field the
/// `HostProfile` ravel-server reads at startup. A field no
/// `--server-host-*` flag sets is the census host's own reading
/// ([`ServerHost::census_host`]).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ServerHost {
    pub cores: usize,
    /// `/proc/meminfo` `MemTotal`, not capped by the cgroup limit.
    pub mem_total_bytes: Option<u64>,
    /// `/proc/meminfo` `MemAvailable`.
    pub mem_available_bytes: Option<u64>,
    /// The server process's own resident set at startup.
    pub own_rss_bytes: Option<u64>,
    /// The cgroup memory limit; `None` for no finite limit.
    pub cgroup_limit_bytes: Option<u64>,
    /// The `--server-host-*` flags given, by field name (`cores`,
    /// `mem_total`, `mem_available`, `rss`, `cgroup_limit`).
    pub flags: Vec<&'static str>,
}

/// `--server-host-cgroup-limit-bytes`: a limit in bytes, or `none` for no
/// finite limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CgroupLimit(pub Option<u64>);

/// Parses `none` or a byte count of at least 1.
pub fn parse_cgroup_limit(s: &str) -> Result<CgroupLimit, String> {
    if s == "none" {
        return Ok(CgroupLimit(None));
    }
    match s.parse::<u64>() {
        Ok(b) if b > 0 => Ok(CgroupLimit(Some(b))),
        _ => Err(format!(
            "--server-host-cgroup-limit-bytes {s:?}: expected none or a byte count above 0"
        )),
    }
}

impl ServerHost {
    /// The census host as ravel-server's `HostProfile::detect` reads it.
    pub fn census_host() -> Self {
        let h = HostProfile::detect();
        ServerHost {
            cores: h.cores,
            mem_total_bytes: h.mem_total_raw_bytes,
            mem_available_bytes: h.mem_available_bytes,
            own_rss_bytes: h.own_rss_bytes,
            cgroup_limit_bytes: h.cgroup_memory_limit_bytes,
            flags: Vec::new(),
        }
    }

    /// The profile ravel-server builds from these readings: its
    /// `mem_total_bytes` is `MemTotal` capped by a finite cgroup limit, the
    /// figure its detection gives, and the raw total is `MemTotal` itself. A
    /// limit is taken as the server's own: these readings do not record that a
    /// census host's limit is shared, under which a server derives a budget no
    /// larger than this one.
    pub fn profile(&self) -> HostProfile {
        let capped = match (self.mem_total_bytes, self.cgroup_limit_bytes) {
            (Some(total), Some(limit)) => Some(total.min(limit)),
            (total, None) => total,
            (None, limit) => limit,
        };
        HostProfile::new(
            self.cores,
            capped,
            self.mem_total_bytes,
            self.cgroup_limit_bytes,
            None,
            self.cgroup_limit_bytes.map(|_| CgroupLimitScope::Own),
            None,
            self.mem_available_bytes,
            self.own_rss_bytes,
        )
    }

    /// The stamp's host fields, space-separated.
    pub fn stamp(&self) -> String {
        let shown = |v: Option<u64>| v.map_or_else(|| "none".to_string(), |b| b.to_string());
        format!(
            "server_host_cores={} server_host_mem_total_bytes={} \
             server_host_mem_available_bytes={} server_host_rss_bytes={} \
             server_host_cgroup_limit_bytes={} server_host_flags={}",
            self.cores,
            shown(self.mem_total_bytes),
            shown(self.mem_available_bytes),
            shown(self.own_rss_bytes),
            shown(self.cgroup_limit_bytes),
            if self.flags.is_empty() {
                "none_census_host".to_string()
            } else {
                self.flags.join(",")
            },
        )
    }
}

/// The part targets and admission inputs of a ravel-server started with
/// default flags and the count-index writer on, on [`Self::host`], as the
/// server's own startup resolution derives them
/// ([`derive_default_server_parts`]).
#[derive(Clone, Debug, Serialize)]
pub struct DefaultServerParts {
    pub host: ServerHost,
    /// The server's `memory_budget_bytes` and its source (`derived-available`
    /// on a host with `MemAvailable` and no cgroup limit).
    pub memory_budget_bytes: u64,
    pub memory_budget_source: &'static str,
    /// `CompactorConfig::unit_concurrency`: `--maintain-unit-concurrency`'s
    /// default, the concurrent merges the memory target is shared over and
    /// the most units admission runs at once.
    pub unit_concurrency: usize,
    /// The memory target the server derives with the count-index writer off
    /// (its `resolve_l1_part_memory_target`), and the bound that set it.
    pub writer_off_target_bytes: u64,
    pub writer_off_target_bound: &'static str,
    /// The merge memory budget the writer-off target was derived from;
    /// `None` when the target is a fallback or a flag.
    pub merge_memory_budget_bytes: Option<u64>,
    /// What the server's `--count-index-build` took from that budget: the
    /// writer-off target's merge budget less the writer-on target's, the
    /// builder budget times the unit concurrency (ADR-5255 decision 7).
    pub count_index_deduction_bytes: u64,
    /// The memory target with the writer on, derived from the merge memory
    /// budget less the deduction, and its source and bound; the cell runs at
    /// it.
    pub memory_target_bytes: u64,
    pub memory_target_source: &'static str,
    pub memory_target_bound: &'static str,
    /// `rlog_stored_target_bytes()`: equal to the memory target on a derived
    /// or fallback target.
    pub stored_target_bytes: u64,
    pub max_l1_part_bytes: u64,
    pub l1_part_memory_target_bytes: u64,
    pub rlog_run_memory_target_bytes: u64,
    pub rlog_range_records: u64,
    pub geometry_floor_decoded_rows: u64,
    pub rlog_zstd_level: i32,
    /// The plan of a unit planned while the server ingests (the steady
    /// state), from its CPU share policy on [`ServerHost::cores`].
    #[serde(skip)]
    pub steady_plan: UnitCpuPlan,
    /// The plan of a unit planned once ingest has been idle for the policy's
    /// idle period: every core of [`ServerHost::cores`].
    #[serde(skip)]
    pub unloaded_plan: UnitCpuPlan,
    /// Whether the server's configuration has the scatter route available
    /// (`scatter_route_available`), which admission reads.
    pub scatter_route_available: bool,
    /// `--maintain-unit-admission-fraction`.
    pub admission_fraction: f64,
    /// The server's compactor configuration with the writer-on target
    /// applied, which admission prices a unit against.
    #[serde(skip)]
    pub config: Arc<CompactorConfig>,
}

impl DefaultServerParts {
    /// The core share the server gives a unit with ingest idle and no other
    /// unit: `unit_core_share` of [`ServerHost::cores`] under the unloaded
    /// plan at a unit concurrency of 1. The route derives at most this many
    /// range workers and encode tasks.
    pub fn unloaded_core_share(&self) -> usize {
        CompactorConfig {
            unit_cpu: Some(self.unloaded_plan),
            unit_concurrency: 1,
            ..(*self.config).clone()
        }
        .unit_core_share(self.host.cores)
    }

    /// The stamp's default-server fields, space-separated.
    pub fn stamp(&self) -> String {
        format!(
            "{} server_memory_budget_bytes={} server_memory_budget_source={} \
             server_unit_concurrency={} server_merge_memory_budget_bytes={} \
             server_memory_target_writer_off_bytes={} server_memory_target_writer_off_bound={} \
             server_count_index_deduction_bytes={} server_memory_target_writer_on_bytes={} \
             server_memory_target_writer_on_bound={} server_memory_target_source={} \
             server_stored_target_bytes={} server_max_l1_part_bytes={} \
             server_rlog_run_memory_target_bytes={} server_rlog_range_records={} \
             server_geometry_floor_decoded_rows={} server_rlog_zstd_level={} \
             server_plan_reason={} server_plan_cores={} server_usable_cores={} \
             server_admission_fraction={} server_scatter_route_available={}",
            self.host.stamp(),
            self.memory_budget_bytes,
            self.memory_budget_source,
            self.unit_concurrency,
            self.merge_memory_budget_bytes
                .map_or_else(|| "none".to_string(), |b| b.to_string()),
            self.writer_off_target_bytes,
            self.writer_off_target_bound,
            self.count_index_deduction_bytes,
            self.memory_target_bytes,
            self.memory_target_bound,
            self.memory_target_source,
            self.stored_target_bytes,
            self.max_l1_part_bytes,
            self.rlog_run_memory_target_bytes,
            self.rlog_range_records,
            self.geometry_floor_decoded_rows,
            self.rlog_zstd_level,
            self.steady_plan.reason.label(),
            self.steady_plan.cores,
            self.steady_plan.usable_cores,
            self.admission_fraction,
            self.scatter_route_available,
        )
    }
}

/// One `ravel-server` startup resolution on a census host: the parsed `Cli`,
/// its performance defaults, the compactor config `resolve_compactor_config`
/// builds, and that config's RLOG memory target with its provenance.
struct ServerResolution {
    cli: ravel_server::Cli,
    performance: ravel_server::config::ResolvedPerformanceDefaults,
    config: CompactorConfig,
    target: ResolvedL1PartMemoryTarget,
}

/// `ravel-server`'s own parse of `flags`, then `resolve_performance` on
/// `host`'s profile, `resolve_gc_runtime` and `resolve_compactor_config`, the
/// sequence its `main` runs. The target's provenance comes from
/// `resolve_l1_part_memory_target`, and is refused when its bytes differ from
/// the config's.
fn resolve_server(host: &ServerHost, flags: &[&str]) -> Result<ServerResolution, String> {
    use clap::Parser;
    let argv = std::iter::once("ravel-server").chain(flags.iter().copied());
    let cli = ravel_server::Cli::try_parse_from(argv)
        .map_err(|e| format!("ravel-server flags {flags:?}: {e}"))?;
    let performance = cli
        .resolve_performance(&host.profile())
        .map_err(|e| format!("ravel-server performance defaults: {e:#}"))?;
    let gc = cli
        .resolve_gc_runtime(performance.query_deadline)
        .map_err(|e| format!("ravel-server gc runtime: {e:#}"))?;
    let config = cli
        .resolve_compactor_config(&gc, &performance)
        .map_err(|e| format!("ravel-server compactor config: {e:#}"))?;
    let target = cli
        .resolve_l1_part_memory_target(
            &performance,
            config.claim_lease_duration,
            config.merge_cursor_budget_bytes,
            config.count_index_builder_budget_bytes,
        )
        .map_err(|e| format!("ravel-server memory target: {e:#}"))?;
    if target.bytes != config.rlog_memory_target_bytes() {
        return Err(format!(
            "ravel-server memory target {} differs from its compactor configuration's {}",
            target.bytes,
            config.rlog_memory_target_bytes()
        ));
    }
    Ok(ServerResolution {
        cli,
        performance,
        config,
        target,
    })
}

/// The part settings `ravel-server` derives at startup with default flags on
/// `host`, with the count-index writer on ([`resolve_server`]). A parse of
/// `--count-index-build=false` gives the writer-off memory target; a parse of
/// `--count-index-build` alone gives the writer-on target and the config, the
/// server having deducted the builder budget over the unit concurrency from
/// the merge memory budget itself (ADR-5255 decision 7).
pub fn derive_default_server_parts(host: ServerHost) -> Result<DefaultServerParts, String> {
    let writer_off = resolve_server(&host, &["--count-index-build=false"])?.target;
    let ServerResolution {
        cli,
        performance,
        config,
        target: writer_on,
    } = resolve_server(&host, &["--count-index-build"])?;
    if !config.count_index_build {
        return Err("ravel-server's --count-index-build did not reach its compactor".to_string());
    }
    let (merge_memory_budget_bytes, deduction) = match (writer_off.source, writer_on.source) {
        (
            L1PartMemoryTargetSource::Derived {
                memory_budget_bytes: off,
                ..
            },
            L1PartMemoryTargetSource::Derived {
                memory_budget_bytes: on,
                ..
            },
        ) => (Some(off), off.saturating_sub(on)),
        // No derived budget to deduct from: the fallback and the flag stand.
        _ => (None, 0),
    };
    let steady_plan = plan_unit_cpu(cli.maintain_cpu_share_policy().as_ref(), host.cores);
    let unloaded_plan = UnitCpuPlan::whole(host.cores, CpuShareReason::IdleWidening);
    if !cli.maintain_unit_admission {
        return Err("ravel-server's default flags turned unit admission off".to_string());
    }
    Ok(DefaultServerParts {
        memory_budget_bytes: performance.memory_budget_bytes,
        memory_budget_source: performance.sources.memory_budget_bytes,
        unit_concurrency: config.unit_concurrency,
        writer_off_target_bytes: writer_off.bytes,
        writer_off_target_bound: writer_off.bound_name().unwrap_or("none"),
        merge_memory_budget_bytes,
        count_index_deduction_bytes: deduction,
        memory_target_bytes: config.rlog_memory_target_bytes(),
        memory_target_source: writer_on.source_name(),
        memory_target_bound: writer_on.bound_name().unwrap_or("none"),
        stored_target_bytes: config.rlog_stored_target_bytes(),
        max_l1_part_bytes: config.max_l1_part_bytes,
        l1_part_memory_target_bytes: config.l1_part_memory_target_bytes,
        rlog_run_memory_target_bytes: config.rlog_run_memory_target_bytes,
        rlog_range_records: config.rlog_range_records,
        geometry_floor_decoded_rows: config.geometry_floor_decoded_rows,
        rlog_zstd_level: config.rlog_zstd_level,
        steady_plan,
        unloaded_plan,
        scatter_route_available: scatter_route_available(&config),
        admission_fraction: cli.maintain_unit_admission_fraction,
        config: Arc::new(config),
        host,
    })
}

/// What admission grants one unit on the default-server geometry
/// ([`server_grant`], or [`unloaded_grant`] under a range worker pin): the
/// plan it runs on, and the share of the merge budget and of the plan's cores
/// it gets.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct S1cGrant {
    /// The plan's reason: `share_route` for a unit held on the share for the
    /// scatter route whose estimate fits at no grant on the share, `share`
    /// for one that fits a grant on the share (its `k = 1` grant priced by
    /// the route model when it can take the route), `deadline_widening` for
    /// one widened past it, `idle_widening` for one planned with ingest idle.
    pub reason: &'static str,
    /// The cores the plan divides, and the usable cores it was planned on.
    pub plan_cores: usize,
    pub usable_cores: usize,
    /// `k`: the unit runs as if `k` units shared the process; the run's
    /// `unit_concurrency`.
    pub unit_concurrency: usize,
    /// `merge_cursor_budget_bytes / k`: the run's resident ceiling.
    pub ceiling_bytes: u64,
    /// `plan_cores / k`, at least 1: the cores `W1` and `W2` derive on.
    pub core_share: usize,
    /// Admitted although its estimate passes the limit at every grant.
    pub forced: bool,
    /// The estimate admission priced the grant at, and its limit.
    pub estimate_secs: f64,
    pub limit_secs: f64,
    /// The label of the model that priced `estimate_secs`: `route` or
    /// `two_level`.
    pub estimate_model: &'static str,
}

impl S1cGrant {
    /// The stamp's grant fields, space-separated.
    pub fn stamp(&self) -> String {
        format!(
            "grant_reason={} grant_plan_cores={} grant_usable_cores={} \
             grant_unit_concurrency={} grant_ceiling_bytes={} grant_core_share={} \
             grant_forced={} grant_estimate_secs={:.1} grant_limit_secs={:.1} \
             grant_estimate_model={}",
            self.reason,
            self.plan_cores,
            self.usable_cores,
            self.unit_concurrency,
            self.ceiling_bytes,
            self.core_share,
            self.forced,
            self.estimate_secs,
            self.limit_secs,
            self.estimate_model,
        )
    }
}

/// The grant ravel-server's admission gives a unit of `object_sizes` stored
/// bytes and `input_records` rows planned in the steady state, with no other
/// unit running: `decide_admission_under_plan` over the server's
/// configuration ([`DefaultServerParts::config`]), its steady plan and its
/// scatter route availability, pricing each grant with `unit_estimate` on
/// the shape `listing_level1_shape` gives, with the route flag
/// `decide_admission_under_plan` passes, as the server's own admission does
/// for a unit with no learned shape. `level2_workers` pins `W2` in the
/// pricing as it pins it in the run, and `scatter_build` is the run's
/// `count_index_scatter_build`, whose budget the route model takes out of the
/// ceiling before it predicts the range workers. It replaces the server's own
/// value, which `--count-index-build` sets, so a run with the scatter route
/// off is priced without that budget.
pub fn server_grant(
    d: &DefaultServerParts,
    level2_workers: Option<usize>,
    scatter_build: bool,
    object_sizes: &[u64],
    input_records: &[u64],
) -> Result<S1cGrant, String> {
    grant_on(
        d,
        d.steady_plan,
        d.steady_plan.bound_units(d.config.unit_concurrency),
        level2_workers,
        scatter_build,
        object_sizes,
        input_records,
    )
}

/// The grant of the same unit with ingest idle and room for one unit only:
/// [`server_grant`] on [`DefaultServerParts::unloaded_plan`] at `k = 1`, so a
/// core share of [`DefaultServerParts::unloaded_core_share`] and the whole
/// merge budget as its ceiling. An idle server that admits the unit at a
/// larger `k` gives it less of both. Admission prices a whole-machine plan by
/// the two-level model.
pub fn unloaded_grant(
    d: &DefaultServerParts,
    level2_workers: Option<usize>,
    scatter_build: bool,
    object_sizes: &[u64],
    input_records: &[u64],
) -> Result<S1cGrant, String> {
    let grant = grant_on(
        d,
        d.unloaded_plan,
        1,
        level2_workers,
        scatter_build,
        object_sizes,
        input_records,
    )?;
    if grant.core_share != d.unloaded_core_share() {
        return Err(format!(
            "admission gives a lone unit {} cores with ingest idle, and unit_core_share {}",
            grant.core_share,
            d.unloaded_core_share()
        ));
    }
    Ok(grant)
}

/// The grant of a lone unit planned on `cpu`, of at most `max_units` shares.
fn grant_on(
    d: &DefaultServerParts,
    cpu: UnitCpuPlan,
    max_units: usize,
    level2_workers: Option<usize>,
    scatter_build: bool,
    object_sizes: &[u64],
    input_records: &[u64],
) -> Result<S1cGrant, String> {
    let config = CompactorConfig {
        level2_workers,
        count_index_scatter_build: scatter_build,
        ..(*d.config).clone()
    };
    let rows = input_records.iter().fold(0u64, |a, r| a.saturating_add(*r));
    let shape = listing_level1_shape(&config, object_sizes, input_records);
    let limit_secs = config.max_compaction_lifetime_ns as f64 / 1e9 * d.admission_fraction;
    let decision = decide_admission_under_plan(
        &[],
        max_units,
        &cpu,
        config.merge_cursor_budget_bytes,
        limit_secs,
        d.scatter_route_available,
        |g, route_model| unit_estimate(&config, &shape, None, rows, g, route_model),
    );
    match decision {
        AdmissionDecision::Admit {
            grant,
            estimate,
            forced,
            widened,
        } => {
            let plan = widened.map_or(cpu, |w| w.plan(&cpu));
            Ok(S1cGrant {
                reason: plan.reason.label(),
                plan_cores: plan.cores,
                usable_cores: plan.usable_cores,
                unit_concurrency: grant.units,
                ceiling_bytes: grant.ceiling,
                core_share: grant.core_share,
                forced,
                estimate_secs: estimate.secs,
                limit_secs,
                estimate_model: estimate.model.label(),
            })
        }
        AdmissionDecision::Defer { reason, .. } => Err(format!(
            "ravel-server admission deferred a lone unit ({})",
            reason.name()
        )),
    }
}

/// The pacing a default-server run is given so that the compactor plans it
/// on `plan_cores` of the census host's `census_cores`: a CPU share of
/// `plan_cores / census_cores` with ingest active, and no admission, so the
/// run keeps the grant [`S1cGeometry::config`] wrote. The clocks are fixed
/// at 0, before every run's start, so no deadline check fires.
fn grant_pacing(plan_cores: usize, census_cores: usize) -> UnitPacing {
    let clock: Arc<FixedClock> = Arc::new(FixedClock::new(0));
    let fraction = plan_cores as f64 / census_cores.max(1) as f64;
    UnitPacing::new(clock.clone()).with_cpu_share(CpuSharePolicy::new(
        fraction,
        DEFAULT_INGEST_IDLE,
        Arc::new(IngestActivity::new(clock)),
    ))
}

/// The census host's cores, as the compactor reads them.
fn census_cores() -> usize {
    std::thread::available_parallelism().map_or(1, std::num::NonZero::get)
}

/// A cell's part geometry with what it derived.
#[derive(Clone, Debug, Serialize)]
pub enum S1cParts {
    Cli,
    Server,
    DefaultServer(Box<DefaultServerParts>),
}

impl S1cParts {
    pub fn kind(&self) -> S1cPartsKind {
        match self {
            S1cParts::Cli => S1cPartsKind::Cli,
            S1cParts::Server => S1cPartsKind::Server,
            S1cParts::DefaultServer(_) => S1cPartsKind::DefaultServer,
        }
    }

    fn default_server(&self) -> Option<&DefaultServerParts> {
        match self {
            S1cParts::DefaultServer(d) => Some(d),
            S1cParts::Cli | S1cParts::Server => None,
        }
    }
}

/// The compaction settings one cell runs at.
#[derive(Clone, Debug, Serialize)]
pub struct S1cGeometry {
    /// The part geometry ([`S1cPartsKind`]).
    pub parts: S1cParts,
    /// `count_index_builder_budget_bytes`.
    pub budget_bytes: u64,
    /// `rlog_l1_part_memory_target_bytes`.
    pub memory_target_bytes: u64,
    /// Where the memory target came from: `derived`, `fallback` or `flag`.
    pub memory_target_source: &'static str,
    /// `rlog_max_l1_part_bytes`, the stored-size target the probe closes on.
    pub stored_target_bytes: u64,
    /// The two-level merge's scratch root.
    pub scratch_dir: PathBuf,
    /// Rows of ingest-time order each seeded input holds (`--input-rows`).
    pub seed_input_rows: usize,
    /// [`SEED_SPILL_ROWS`], or lower in a test.
    pub seed_spill_rows: usize,
    /// `CompactorConfig::level2_workers`: `Some` pins `W2` to the production
    /// value (`--level2-workers`); `None` leaves the compactor's derivation,
    /// which on the default-server geometry divides the grant's core share
    /// and ceiling, and on the others the census host's cores.
    pub level2_workers: Option<usize>,
    /// The scatter route's range workers, set by [`Self::with_range_workers`];
    /// `None` leaves them to the route on the loaded grant.
    pub range_workers: Option<RangeWorkers>,
    pub overrides: S1cOverrides,
    /// The compactor tries the scatter route and builds its count index
    /// (`rlog_scatter_route`, and on the index-on run
    /// `count_index_scatter_build`). Set by [`Self::with_scatter_route`].
    pub scatter_route: bool,
    /// The admission grant of the output being run, on the default-server
    /// geometry ([`Self::for_output`]); `None` on the cell's own geometry and
    /// on the other geometries.
    pub grant: Option<S1cGrant>,
}

impl S1cGeometry {
    /// The settings of a hypothetical `ravel-cli maintain` with the
    /// count-index writer on, for one merge at a time. The shipped CLI's
    /// compactor (outside `maintain migrate --count-index-build`) builds no
    /// index and deducts no builder budget: its
    /// `build_compactor_config` derives the RLOG memory target from
    /// `host_memory_total_bytes` less the overhead reserve and the merge
    /// cursor budget. This derivation also takes the builder budget out, as
    /// `ravel-server --count-index-build` does over its concurrent merges, so
    /// its target can be lower than the shipped CLI's on the same host. The
    /// stored target follows the memory target, or is [`SERVER_PART_BYTES`]
    /// with `server_parts`. `level2_workers` pins `W2`; `None` leaves it to
    /// the compactor's own derivation.
    pub fn production(
        server_parts: bool,
        host_memory_total_bytes: Option<u64>,
        scratch_dir: PathBuf,
        level2_workers: Option<usize>,
    ) -> Self {
        let budget = DEFAULT_COUNT_INDEX_BUILDER_BUDGET_BYTES;
        let base = CompactorConfig::default();
        let memory_budget = host_memory_total_bytes.map(|total| {
            deduct_count_index_budget(
                merge_memory_budget_bytes(
                    host_memory_budget_bytes(total),
                    base.merge_cursor_budget_bytes,
                ),
                true,
                budget,
                1,
            )
        });
        let target = ResolvedL1PartMemoryTarget::resolve(
            None,
            memory_budget,
            1,
            ravel_maintain::config::DEFAULT_CLAIM_LEASE_DURATION,
        );
        let mut config = base;
        target.apply_to(&mut config);
        let stored_target_bytes = if server_parts {
            SERVER_PART_BYTES
        } else {
            config.rlog_stored_target_bytes()
        };
        S1cGeometry {
            parts: if server_parts {
                S1cParts::Server
            } else {
                S1cParts::Cli
            },
            budget_bytes: budget,
            memory_target_bytes: config.rlog_memory_target_bytes(),
            memory_target_source: target.source_name(),
            stored_target_bytes,
            scratch_dir,
            seed_input_rows: SEED_INPUT_ROWS,
            seed_spill_rows: SEED_SPILL_ROWS,
            level2_workers,
            range_workers: None,
            overrides: S1cOverrides::default(),
            scatter_route: false,
            grant: None,
        }
    }

    /// The default-server geometry: the writer-on memory target, the stored
    /// target and the other part settings from [`derive_default_server_parts`]
    /// for `host`, at the server's builder budget. Each output then runs on
    /// the admission grant [`Self::for_output`] derives. `level2_workers`
    /// pins `W2` as in [`Self::production`].
    pub fn default_server(
        host: ServerHost,
        scratch_dir: PathBuf,
        level2_workers: Option<usize>,
    ) -> Result<Self, String> {
        let d = derive_default_server_parts(host)?;
        Ok(S1cGeometry {
            budget_bytes: d.config.count_index_builder_budget_bytes,
            memory_target_bytes: d.memory_target_bytes,
            memory_target_source: d.memory_target_source,
            stored_target_bytes: d.stored_target_bytes,
            parts: S1cParts::DefaultServer(Box::new(d)),
            scratch_dir,
            seed_input_rows: SEED_INPUT_ROWS,
            seed_spill_rows: SEED_SPILL_ROWS,
            level2_workers,
            range_workers: None,
            overrides: S1cOverrides::default(),
            scatter_route: false,
            grant: None,
        })
    }

    /// This geometry with the scatter route on, as a default server has it, and
    /// the route's count-index builders on, as `--count-index-build` sets them.
    /// Refused on any other geometry: the route refuses a stored target below
    /// the memory target, and `ravel-cli maintain` keeps it off.
    ///
    /// A server's run also carries its admission, under which the route
    /// refuses a unit it estimates to finish past the compaction lifetime. A
    /// census run carries none, so that check does not run here and the stamp
    /// reads `scatter_lifetime_check=not_run`: a unit a server would refuse
    /// for its lifetime, and merge in two levels, counts as a scatter output.
    /// Admission's own price of the unit is on its output line, as
    /// `grant_estimate_secs` against `grant_limit_secs`.
    pub fn with_scatter_route(mut self) -> Result<Self, String> {
        let Some(d) = self.parts.default_server() else {
            return Err(format!(
                "the scatter route runs only on the default-server geometry, not {}",
                self.name()
            ));
        };
        if !d.scatter_route_available {
            return Err("ravel-server's default configuration has no scatter route".into());
        }
        self.scatter_route = true;
        Ok(self)
    }

    /// This geometry with every unit run as a server with ingest idle and one
    /// unit running runs it ([`unloaded_grant`]), its range workers set to
    /// `workers`. The core share the route sizes with is then the unloaded
    /// one, so its encode tasks are as many as the unloaded server's at that
    /// worker count, and not the loaded grant's.
    ///
    /// A count is `CompactorConfig::level2_workers` of every run. `max` leaves
    /// that unset, so the route itself takes the largest count up to the share
    /// that its ceiling holds, and the index-off runs take the count the first
    /// index-on run started. The route starts at most one worker per range of
    /// the unit, and refuses a count its ceiling does not hold; the
    /// [`S1cBuilderRun`] lines print what each run started.
    ///
    /// `CompactorConfig` has one knob for the route's range workers and a
    /// two-level merge's `W2`, so an output that runs two-level runs the count
    /// too, or with `max` the `W2` derived on the unloaded share.
    ///
    /// Refused without the scatter route, beside a pinned
    /// [`Self::level2_workers`], which sets the same knob, and for a count
    /// above the unloaded core share, which no unit of that host derives.
    pub fn with_range_workers(mut self, workers: RangeWorkers) -> Result<Self, String> {
        if !self.scatter_route {
            return Err(
                "--range-workers needs --scatter-route or --cell S1: with the scatter route off \
                 no output has range workers"
                    .into(),
            );
        }
        if self.level2_workers.is_some() {
            return Err(
                "--range-workers cannot be used with --level2-workers: both set the \
                        range worker count"
                    .into(),
            );
        }
        self.range_workers = Some(workers);
        self.range_worker_pin()?;
        Ok(self)
    }

    /// [`Self::range_workers`] resolved on the simulated server host, `None`
    /// without it. `max` is the route's own sizing ([`route_unit_estimate`])
    /// of an index-on run at the unloaded grant's ceiling and core share.
    pub fn range_worker_pin(&self) -> Result<Option<RangeWorkersPin>, String> {
        let (Some(range_workers), Some(d)) = (self.range_workers, self.parts.default_server())
        else {
            return Ok(None);
        };
        let unloaded_core_share = d.unloaded_core_share();
        let (workers, source) = match range_workers {
            RangeWorkers::Count(n) if n > unloaded_core_share => {
                return Err(format!(
                    "--range-workers {n} is above the unloaded core share \
                     {unloaded_core_share} of the server host ({} cores): no unit there derives \
                     more range workers than that share; give at most {unloaded_core_share}, or max",
                    d.host.cores
                ));
            }
            RangeWorkers::Count(n) => (n, "range_workers_flag"),
            RangeWorkers::Max => {
                let mut unloaded = self.clone();
                unloaded.grant = Some(unloaded_grant(d, None, true, &[], &[])?);
                let config = unloaded.config(
                    true,
                    &CountIndexReport::new(),
                    &MergeMemoryTracker::new(),
                    &RequestLedger::new(),
                );
                let grant = UnitGrant {
                    units: 1,
                    ceiling: config.merge_resident_ceiling(),
                    core_share: unloaded_core_share,
                };
                let sized = route_unit_estimate(&config, 0, 0, &grant).ok_or_else(|| {
                    format!(
                        "--range-workers max: a resident ceiling of {} bytes holds no range \
                         worker beside the {}-byte builder budget",
                        grant.ceiling, self.budget_bytes
                    )
                })?;
                (sized.range_workers, "range_workers_max")
            }
        };
        Ok(Some(RangeWorkersPin {
            workers,
            source,
            unloaded_core_share,
        }))
    }

    /// `CompactorConfig::level2_workers` of every run: a range worker count,
    /// or [`Self::level2_workers`].
    pub fn pinned_workers(&self) -> Option<usize> {
        match self.range_workers {
            Some(RangeWorkers::Count(n)) => Some(n),
            Some(RangeWorkers::Max) => None,
            None => self.level2_workers,
        }
    }

    /// The geometry `seeded` runs at: on the default-server geometry, this
    /// one with the grant [`server_grant`] gives its inputs, or
    /// [`unloaded_grant`] with [`Self::range_workers`] set; any other
    /// geometry unchanged. Refused when the census host has fewer cores than
    /// the grant's plan, or a share of them the CPU share policy cannot
    /// express, since the merge would then derive its workers on other cores.
    pub fn for_output(&self, seeded: &SeededOutput) -> Result<S1cGeometry, String> {
        let Some(d) = self.parts.default_server() else {
            return Ok(self.clone());
        };
        let price = if self.range_workers.is_some() {
            unloaded_grant
        } else {
            server_grant
        };
        let grant = price(
            d,
            self.pinned_workers(),
            self.scatter_route,
            &seeded.input_object_sizes,
            &seeded.input_records,
        )?;
        let census = census_cores();
        let planned = grant_pacing(grant.plan_cores, census).plan_unit_cpu();
        if planned.cores != grant.plan_cores {
            return Err(format!(
                "the server grant plans {} cores ({}); on this census host of {census} cores \
                 the compactor would plan {}, so W1 and W2 would derive on other cores",
                grant.plan_cores, grant.reason, planned.cores
            ));
        }
        let mut g = self.clone();
        g.grant = Some(grant);
        Ok(g)
    }

    /// The core share a merge run with `config` divides into its workers on
    /// this census host: `compact_bucket` plans the run's CPU from the
    /// config's pacing, and the merge takes `unit_core_share` of the host's
    /// cores under that plan.
    pub fn run_core_share(config: &CompactorConfig) -> usize {
        let run = CompactorConfig {
            unit_cpu: config.unit_pacing.as_ref().map(|p| p.plan_unit_cpu()),
            ..config.clone()
        };
        run.unit_core_share(census_cores())
    }

    /// The compactor configuration of one run, with the build on or off.
    pub fn config(
        &self,
        build: bool,
        report: &CountIndexReport,
        tracker: &MergeMemoryTracker,
        ledger: &RequestLedger,
    ) -> CompactorConfig {
        let base = CompactorConfig::default();
        let o = &self.overrides;
        let server = self.parts.default_server();
        // The grant overwrites the server's configured concurrency and
        // ceiling, as `compact_bucket` applies an admitted unit's grant.
        let grant = self.grant.as_ref();
        CompactorConfig {
            merge_memory_tracker: Some(tracker.clone()),
            request_ledger: Some(ledger.clone()),
            scratch_dir: Some(self.scratch_dir.clone()),
            rlog_scatter_route: self.scatter_route,
            count_index_scatter_build: build && self.scatter_route,
            min_compaction_inputs: S1C_MIN_COMPACTION_INPUTS,
            rlog_l1_part_memory_target_bytes: Some(self.memory_target_bytes),
            rlog_max_l1_part_bytes: Some(self.stored_target_bytes),
            max_l1_part_bytes: match &self.parts {
                S1cParts::Server => self.stored_target_bytes,
                S1cParts::DefaultServer(d) => d.max_l1_part_bytes,
                S1cParts::Cli => base.max_l1_part_bytes,
            },
            l1_part_memory_target_bytes: server.map_or(base.l1_part_memory_target_bytes, |d| {
                d.l1_part_memory_target_bytes
            }),
            unit_concurrency: match (grant, server) {
                (Some(g), _) => g.unit_concurrency,
                (None, Some(d)) => d.unit_concurrency,
                (None, None) => base.unit_concurrency,
            },
            unit_pacing: grant.map(|g| Arc::new(grant_pacing(g.plan_cores, census_cores()))),
            rlog_zstd_level: server.map_or(base.rlog_zstd_level, |d| d.rlog_zstd_level),
            rlog_unit_cpu_budget: server
                .map_or(base.rlog_unit_cpu_budget, |d| d.config.rlog_unit_cpu_budget),
            rlog_unit_cpu_idle_cores: server.map_or(base.rlog_unit_cpu_idle_cores, |d| {
                d.config.rlog_unit_cpu_idle_cores
            }),
            rlog_unit_cpu_low_priority: server.map_or(base.rlog_unit_cpu_low_priority, |d| {
                d.config.rlog_unit_cpu_low_priority
            }),
            count_index_build: build,
            count_index_builder_budget_bytes: self.budget_bytes,
            count_index_report: build.then(|| report.clone()),
            level2_workers: self.pinned_workers(),
            merge_resident_ceiling_bytes: o.merge_resident_ceiling_bytes.or(
                match (grant, server) {
                    (Some(g), _) => Some(g.ceiling_bytes),
                    (None, Some(d)) => d.config.merge_resident_ceiling_bytes,
                    (None, None) => base.merge_resident_ceiling_bytes,
                },
            ),
            geometry_floor_decoded_rows: o.geometry_floor_decoded_rows.unwrap_or(
                server.map_or(base.geometry_floor_decoded_rows, |d| {
                    d.geometry_floor_decoded_rows
                }),
            ),
            rlog_range_records: o
                .rlog_range_records
                .unwrap_or(server.map_or(base.rlog_range_records, |d| d.rlog_range_records)),
            level1_workers: o.level1_workers.or(base.level1_workers),
            rlog_run_memory_target_bytes: o.rlog_run_memory_target_bytes.unwrap_or(
                server.map_or(base.rlog_run_memory_target_bytes, |d| {
                    d.rlog_run_memory_target_bytes
                }),
            ),
            ..base
        }
    }

    pub fn name(&self) -> &'static str {
        self.parts.kind().name()
    }

    /// `range_workers_flag` or `range_workers_max` under
    /// [`Self::range_workers`], `flag` when [`Self::level2_workers`] pins
    /// `W2`; otherwise `derived_from_server_grant` on
    /// the default-server geometry, where the compactor derives it from the
    /// grant's ceiling and core share, and `derived_on_census_host` on the
    /// others.
    pub fn w2_source(&self) -> &'static str {
        if let Some(range_workers) = self.range_workers {
            match range_workers {
                RangeWorkers::Count(_) => "range_workers_flag",
                RangeWorkers::Max => "range_workers_max",
            }
        } else if self.level2_workers.is_some() {
            "flag"
        } else if self.parts.kind() == S1cPartsKind::DefaultServer {
            "derived_from_server_grant"
        } else {
            "derived_on_census_host"
        }
    }

    /// The warning a run whose `W2` is derived on the census host prints,
    /// once; `None` otherwise.
    pub fn w2_warning(&self) -> Option<String> {
        (self.w2_source() == "derived_on_census_host").then(|| {
            "s1c_warning --level2-workers not given: each two-level output's W2 is the \
             compactor's derivation on this census host, not the production value \
             (w2_source=derived_on_census_host)"
                .to_string()
        })
    }
}

/// The route the compactor took for an output.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum S1cRoute {
    Single,
    TwoLevel,
    Scatter,
}

impl S1cRoute {
    pub fn name(self) -> &'static str {
        match self {
            S1cRoute::Single => "single",
            S1cRoute::TwoLevel => "two-level",
            S1cRoute::Scatter => "scatter",
        }
    }

    /// The route one run took, from its request ledger: the scatter route
    /// counts the rows it published, and a two-level merge its level-1
    /// groups. A unit the route refused has neither count of it and runs
    /// two-level.
    pub fn of_run(report: &RunRequestReport) -> Self {
        if report.scatter_rows > 0 {
            S1cRoute::Scatter
        } else if report.level1_groups > 0 {
            S1cRoute::TwoLevel
        } else {
            S1cRoute::Single
        }
    }
}

/// What the scatter route ran for one output.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct S1cScatter {
    /// The range workers the route started, each with its own builder.
    pub range_workers: u64,
    /// Each range worker's share of the builder budget, derived from the
    /// summed share, not read from each worker
    /// ([`derived_worker_budget_shares`]); empty when the route started no
    /// builder.
    pub worker_budget_share_derived: Vec<u64>,
}

/// The count-index builders of one index-on run, from the run's
/// [`CountIndexResult`] and the merge memory tracker's or request ledger's
/// worker count. Only `encode_tasks` is read from a log event, the one place
/// the route reports it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct S1cBuilderRun {
    /// The run's index-on repeat, from 1.
    pub run: u64,
    pub route: S1cRoute,
    /// The scatter route's range workers, a two-level merge's level-2 workers,
    /// or 1 for a single-level merge, each given one builder.
    pub workers: u64,
    /// The encode tasks each range worker ran with, each opening a staging
    /// charged to its worker's builder share; 0 on another route.
    pub encode_tasks: u64,
    /// The core share the run's configuration gave its unit
    /// ([`S1cGeometry::run_core_share`]), which the route sizes its workers
    /// and encode tasks with.
    pub core_share: u64,
    /// The builders that ran: all of [`Self::workers`], or none when the
    /// output's index was not built.
    pub builders_started: u64,
    /// The builders refused for their share: every worker's when the result
    /// is `NotBuilt` for [`NOT_BUILT_SHARE_TOO_SMALL`], the shares being
    /// equal, else 0.
    pub share_too_small: u64,
    /// Each worker's share of the builder budget: the budget over the
    /// workers, rounded down, whether or not the builder started.
    pub builder_share_bytes: Vec<u64>,
    pub result: S1cResult,
}

impl S1cBuilderRun {
    /// The run whose `result` came from `workers` workers sharing
    /// `budget_bytes`, at its encode tasks and core share. Refused when the
    /// builders report running under another summed share than that many
    /// equal shares, since `workers` is then not the number that started.
    pub fn of(
        run: u64,
        route: S1cRoute,
        workers: u64,
        (encode_tasks, core_share): (u64, u64),
        budget_bytes: u64,
        result: &CountIndexResult,
    ) -> Result<Self, String> {
        let workers = workers.max(1);
        let share = budget_bytes / workers;
        let (builders_started, share_too_small) = match result {
            CountIndexResult::Built(built) => {
                let summed = built.stats.share_bytes;
                // An output whose workers could not be ended reports 0.
                if summed > 0 && summed != share * workers {
                    return Err(format!(
                        "{workers} workers of a {budget_bytes}-byte builder budget share {share} \
                         bytes each, and the builders report a summed share of {summed}"
                    ));
                }
                (workers, 0)
            }
            CountIndexResult::NotBuilt { reason } if *reason == NOT_BUILT_SHARE_TOO_SMALL => {
                (0, workers)
            }
            CountIndexResult::NotBuilt { .. } => (0, 0),
        };
        Ok(S1cBuilderRun {
            run,
            route,
            workers,
            encode_tasks,
            core_share,
            builders_started,
            share_too_small,
            builder_share_bytes: (0..workers).map(|_| share).collect(),
            result: S1cResult::of(result),
        })
    }

    pub fn abandoned(&self) -> bool {
        matches!(self.result, S1cResult::Abandoned { .. })
    }
}

/// One index-on run's process CPU split three ways (issue #5389), in a build
/// with ravel-bench's `stage-timing` feature. The three parts sum to
/// [`Self::index_on_cpu_ns`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct S1cIndexOnCpu {
    /// The run's index-on repeat, from 1.
    pub run: u64,
    /// Published parts a stored-target probe closed, counted where the build
    /// takes a probe's bytes as the part's.
    pub probe_closed_parts: u64,
    /// Opening those parts and decoding their blocks again.
    pub read_back_cpu_ns: u64,
    /// Tokenizing the decoded bodies and staging their counts.
    pub tokenize_cpu_ns: u64,
    /// The rest of the run: the merge, the encodes, the index merge and the
    /// index encode.
    pub other_cpu_ns: u64,
    /// The run's process CPU, the index-on side of the CPU figure
    /// ([`S1cOutput::cpu_on_s`]).
    pub index_on_cpu_ns: u64,
}

impl S1cIndexOnCpu {
    /// The split of `index_on_s` seconds. Refused when the two measured parts
    /// pass the total.
    pub fn split(
        run: u64,
        index_on_s: f64,
        probe_closed_parts: u64,
        read_back_cpu_ns: u64,
        tokenize_cpu_ns: u64,
    ) -> Result<Self, String> {
        let index_on_cpu_ns = (index_on_s * 1e9).round() as u64;
        let other_cpu_ns = read_back_cpu_ns
            .checked_add(tokenize_cpu_ns)
            .and_then(|measured| index_on_cpu_ns.checked_sub(measured))
            .ok_or_else(|| {
                format!(
                    "read-back CPU {read_back_cpu_ns} ns and tokenization CPU {tokenize_cpu_ns} \
                     ns pass the index-on run's {index_on_cpu_ns} ns"
                )
            })?;
        Ok(S1cIndexOnCpu {
            run,
            probe_closed_parts,
            read_back_cpu_ns,
            tokenize_cpu_ns,
            other_cpu_ns,
            index_on_cpu_ns,
        })
    }
}

/// Each of `workers` builders' share of the budget, derived: `summed`, the
/// share they report running under summed over them
/// (`CountIndexStats::share_bytes`), over `workers`. `ravel_maintain` starts
/// them with equal shares. Refused when the sum does not divide equally or
/// passes `budget_bytes`, which the range workers of one unit share
/// (ADR-5255, S3-setup amendment).
pub fn derived_worker_budget_shares(
    summed: u64,
    workers: u64,
    budget_bytes: u64,
) -> Result<Vec<u64>, String> {
    if workers == 0 || !summed.is_multiple_of(workers) || summed > budget_bytes {
        return Err(format!(
            "{workers} range workers' builders report a summed share of {summed} bytes, which \
             is not an equal split of one budget of {budget_bytes}"
        ));
    }
    Ok((0..workers).map(|_| summed / workers).collect())
}

/// `--expect-route`: the route every output of the cell should take.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum ExpectRoute {
    Single,
    TwoLevel,
    /// Reachable only with [`S1cGeometry::scatter_route`] on.
    Scatter,
    Any,
}

impl ExpectRoute {
    pub fn name(self) -> &'static str {
        match self {
            ExpectRoute::Single => "single",
            ExpectRoute::TwoLevel => "two-level",
            ExpectRoute::Scatter => "scatter",
            ExpectRoute::Any => "any",
        }
    }

    pub fn admits(self, route: S1cRoute) -> bool {
        match self {
            ExpectRoute::Any => true,
            ExpectRoute::Single => route == S1cRoute::Single,
            ExpectRoute::TwoLevel => route == S1cRoute::TwoLevel,
            ExpectRoute::Scatter => route == S1cRoute::Scatter,
        }
    }
}

/// Parses `single`, `two-level`, `scatter` or `any`.
pub fn parse_expect_route(s: &str) -> Result<ExpectRoute, String> {
    match s {
        "single" => Ok(ExpectRoute::Single),
        "two-level" => Ok(ExpectRoute::TwoLevel),
        "scatter" => Ok(ExpectRoute::Scatter),
        "any" => Ok(ExpectRoute::Any),
        _ => Err(format!(
            "--expect-route {s:?}: expected single, two-level, scatter or any"
        )),
    }
}

/// `--expect-indexed TOKEN=N`: the outputs that must index the token for its
/// coverage row to go.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ExpectIndexed {
    pub token: String,
    pub outputs: u64,
}

/// Parses `TOKEN=N` as [`parse_expect_rows`] does, `N` an output count.
pub fn parse_expect_indexed(s: &str) -> Result<ExpectIndexed, String> {
    let e = parse_expect_rows(s).map_err(|e| e.replace("--expect-rows", "--expect-indexed"))?;
    Ok(ExpectIndexed {
        token: e.token,
        outputs: e.rows,
    })
}

/// One of the six S1b cells (ADR-5255, "What S1b measured"), one of the
/// three default-server cells (A3, C3 and D3 are A2, C2 and D2 at
/// `--default-server-parts`), or S1, the scatter builder's own cell (ADR-5255,
/// writer-scope amendment): `--default-server-parts` with the scatter route
/// and its builders on, over a tenant ingested in real order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum S1cCellName {
    A,
    A2,
    A3,
    C1,
    C2,
    C3,
    D1,
    D2,
    D3,
    S1,
}

/// What `--cell` sets: the ADR's registered totals and indexed-output counts
/// for the cell, and its part geometry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct S1cCellPreset {
    pub cell: S1cCellName,
    pub expect_rows: Vec<ExpectRows>,
    pub expect_indexed: Vec<ExpectIndexed>,
    pub parts: S1cPartsKind,
    /// The cell runs with [`S1cGeometry::with_scatter_route`]. Its tenant is
    /// not a registered corpus, so its totals come from `--expect-rows`.
    pub scatter_route: bool,
}

/// `error`'s registered total on A and A2 (comment 7748510702).
pub const CELL_A_ERROR_ROWS: u64 = 93_638_388;
/// `payment`'s registered total on A and A2 (comment 7753702930).
pub const CELL_A_PAYMENT_ROWS: u64 = 2_066_686;

/// Parses a cell name, case-insensitively, into its preset. The ADR registers
/// token totals and indexed-output counts for A and A2 only (A3 carries A2's);
/// C1, C2, D1 and D2 register exactness, which every cell gates, and their
/// part geometry. S1 registers neither: the operator gives its totals.
pub fn parse_cell(s: &str) -> Result<S1cCellPreset, String> {
    let cell = match s.to_ascii_uppercase().as_str() {
        "A" => S1cCellName::A,
        "A2" => S1cCellName::A2,
        "A3" => S1cCellName::A3,
        "C1" => S1cCellName::C1,
        "C2" => S1cCellName::C2,
        "C3" => S1cCellName::C3,
        "D1" => S1cCellName::D1,
        "D2" => S1cCellName::D2,
        "D3" => S1cCellName::D3,
        "S1" => S1cCellName::S1,
        _ => {
            return Err(format!(
                "--cell {s:?}: expected A, A2, A3, C1, C2, C3, D1, D2, D3 or S1"
            ));
        }
    };
    Ok(cell_preset(cell))
}

/// The preset of `cell` (ADR-5255 decision 11 and the S1b table).
pub fn cell_preset(cell: S1cCellName) -> S1cCellPreset {
    let a_rows = || {
        vec![
            ExpectRows {
                token: "error".into(),
                rows: CELL_A_ERROR_ROWS,
            },
            ExpectRows {
                token: "payment".into(),
                rows: CELL_A_PAYMENT_ROWS,
            },
        ]
    };
    let error_in = |outputs| {
        vec![ExpectIndexed {
            token: "error".into(),
            outputs,
        }]
    };
    let (expect_rows, expect_indexed, parts) = match cell {
        S1cCellName::A => (a_rows(), error_in(5), S1cPartsKind::Cli),
        S1cCellName::A2 => (a_rows(), error_in(8), S1cPartsKind::Server),
        S1cCellName::A3 => (a_rows(), error_in(8), S1cPartsKind::DefaultServer),
        S1cCellName::C1 | S1cCellName::D1 => (Vec::new(), Vec::new(), S1cPartsKind::Cli),
        S1cCellName::C2 | S1cCellName::D2 => (Vec::new(), Vec::new(), S1cPartsKind::Server),
        S1cCellName::C3 | S1cCellName::D3 | S1cCellName::S1 => {
            (Vec::new(), Vec::new(), S1cPartsKind::DefaultServer)
        }
    };
    S1cCellPreset {
        cell,
        expect_rows,
        expect_indexed,
        parts,
        scatter_route: cell == S1cCellName::S1,
    }
}

/// The tokens S1c reports coverage for, in order and each once: the single
/// tokens of `terms`, then the tokens of `expect_rows` and `expect_indexed`
/// not already named.
pub fn s1c_tokens(
    terms: &[String],
    expect_rows: &[ExpectRows],
    expect_indexed: &[ExpectIndexed],
) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let named = terms
        .iter()
        .filter_map(|t| single_token(t))
        .map(|t| String::from_utf8_lossy(&t).into_owned())
        .chain(expect_rows.iter().map(|e| e.token.clone()))
        .chain(expect_indexed.iter().map(|e| e.token.clone()));
    for t in named {
        if !out.contains(&t) {
            out.push(t);
        }
    }
    out
}

/// What compaction learns from its inputs, as one output's served objects
/// carry it (`ravel_maintain::rlog`: `merged_indexed_fields`,
/// `merged_key_index_fields`, `declared_columns_from_inputs`,
/// `OutputClustering::from_inputs` and `read_bloom_scope`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InputSettings {
    /// POSTINGS field names, the union over the objects, sorted.
    pub indexed_fields: Vec<String>,
    /// KEY_IDX fields, the union over the objects, sorted by name.
    pub key_index_fields: Vec<(String, KeyType)>,
    /// Declared stamp-eligible columns, the union over the objects' records,
    /// sorted by name.
    pub declared: Vec<(String, DeclaredStatType)>,
    pub sort_descriptor: Option<SortDescriptor>,
    pub clustering_generation: u64,
    pub bloom_scope: BloomScope,
}

fn list_or_none(v: &[String]) -> String {
    if v.is_empty() {
        "none".to_string()
    } else {
        v.join(",")
    }
}

impl InputSettings {
    /// `s1c_input_settings ...` fields, space-separated.
    pub fn stamp(&self) -> String {
        let key_idx: Vec<String> = self
            .key_index_fields
            .iter()
            .map(|(n, t)| format!("{n}:{t:?}"))
            .collect();
        let declared: Vec<String> = self
            .declared
            .iter()
            .map(|(n, t)| format!("{n}:{t:?}"))
            .collect();
        let sort = match &self.sort_descriptor {
            None => "none".to_string(),
            Some(d) => {
                let cols: Vec<String> = d
                    .key_columns
                    .iter()
                    .map(|c| format!("{}:{:?}", c.name, c.ty))
                    .collect();
                format!("{:?}/{}", d.bucket_width, cols.join(","))
            }
        };
        let bloom = match &self.bloom_scope {
            BloomScope::All => "all".to_string(),
            BloomScope::Text => "text".to_string(),
            BloomScope::Undeclared { declared } => format!("undeclared({})", declared.join(",")),
        };
        format!(
            "indexed_fields={} key_index_fields={} declared_columns={} sort_descriptor={sort} \
             clustering_generation={} bloom_scope={bloom}",
            list_or_none(&self.indexed_fields),
            list_or_none(&key_idx),
            list_or_none(&declared),
            self.clustering_generation,
        )
    }
}

/// [`InputSettings`] gathered object by object.
#[derive(Default)]
struct SettingsReader {
    indexed: BTreeSet<String>,
    key_index: BTreeMap<String, (KeyType, String)>,
    declared: BTreeMap<String, (DeclaredStatType, String)>,
    clustering: Option<(Option<SortDescriptor>, u64, String)>,
    /// Per object with string columns: its string column names and those its
    /// BLOOM leaves uncovered.
    bloom: Vec<(Vec<String>, Vec<String>)>,
}

impl SettingsReader {
    fn add(
        &mut self,
        key: &str,
        bytes: &[u8],
        declared: &[(String, DeclaredStatType)],
    ) -> Result<(), S1cError> {
        let cfg = RlogConfig::default();
        let ftr = footer::open(bytes).map_err(|e| refuse("footer", key, e))?;
        let field_dir = match ftr.section(kind::FIELD_DIR) {
            Some(desc) => {
                let raw =
                    read_section(bytes, desc, &cfg).map_err(|e| refuse("field_dir", key, e))?;
                FieldDir::decode_for(&ftr, &raw, MAX_FIELD_DIR_ENTRIES)
                    .map_err(|e| refuse("field_dir", key, e))?
            }
            None => FieldDir::new(Vec::new()),
        };
        let field_dir = &field_dir;

        match &self.clustering {
            None => {
                self.clustering = Some((
                    ftr.sort_descriptor.clone(),
                    ftr.clustering_generation,
                    key.to_string(),
                ));
            }
            Some((sort, generation, first)) => {
                if *sort != ftr.sort_descriptor {
                    return Err(refuse(
                        "sort_descriptor",
                        key,
                        format!("{:?} differs from {first}'s {sort:?}", ftr.sort_descriptor),
                    ));
                }
                if *generation != ftr.clustering_generation {
                    return Err(refuse(
                        "clustering_generation",
                        key,
                        format!(
                            "{} differs from {first}'s {generation}",
                            ftr.clustering_generation
                        ),
                    ));
                }
            }
        }

        // POSTINGS: a field with an entry for the empty probe term is indexed
        // (`input_indexed_fields`).
        if let Some(desc) = ftr.section(kind::POSTINGS) {
            let raw =
                read_section(bytes, desc, &cfg).map_err(|e| refuse("indexed_fields", key, e))?;
            let section =
                PostingsSection::parse(&raw).map_err(|e| refuse("indexed_fields", key, e))?;
            for entry in field_dir.entries() {
                if section
                    .probe(entry.column_id, &[])
                    .map_err(|e| refuse("indexed_fields", key, e))?
                    .is_some()
                {
                    self.indexed.insert(entry.name.clone());
                }
            }
        }

        let fields = key_index::key_index_fields(&ftr, |r: std::ops::Range<u64>| {
            let (s, e) = (usize::try_from(r.start), usize::try_from(r.end));
            match (s, e) {
                (Ok(s), Ok(e)) => bytes
                    .get(s..e)
                    .ok_or_else(|| LogSegError::Corrupted(format!("KEY_IDX range {r:?}"))),
                _ => Err(LogSegError::Corrupted(format!("KEY_IDX range {r:?}"))),
            }
        })
        .map_err(|e| refuse("key_index_fields", key, e))?;
        for (name, ty) in fields {
            match self.key_index.get(&name) {
                Some((first, at)) if *first != ty => {
                    return Err(refuse(
                        "key_index_fields",
                        key,
                        format!("{name} is {ty:?} here and {first:?} in {at}"),
                    ));
                }
                Some(_) => {}
                None => {
                    self.key_index.insert(name, (ty, key.to_string()));
                }
            }
        }

        for (name, ty) in declared {
            match self.declared.get(name) {
                Some((first, at)) if first != ty => {
                    return Err(refuse(
                        "declared_columns",
                        key,
                        format!("{name} is {ty:?} here and {first:?} in {at}"),
                    ));
                }
                Some(_) => {}
                None => {
                    self.declared.insert(name.clone(), (*ty, key.to_string()));
                }
            }
        }

        // BLOOM's covered list, mapped to string column names
        // (`read_bloom_scope`). An object with no string column cannot tell
        // the scopes apart and adds nothing.
        let strings: Vec<&ravel_logseg::field_dir::FieldEntry> = field_dir
            .entries()
            .iter()
            .filter(|e| matches!(e.ty, FieldType::Str))
            .collect();
        if !strings.is_empty() {
            let desc = ftr
                .section(kind::BLOOM)
                .ok_or_else(|| refuse("bloom_scope", key, "no BLOOM section"))?;
            let raw = read_section(bytes, desc, &cfg).map_err(|e| refuse("bloom_scope", key, e))?;
            let parsed = RlogBloomSection::parse(&raw, field_dir)
                .map_err(|e| refuse("bloom_scope", key, e))?;
            let names: Vec<String> = strings.iter().map(|e| e.name.clone()).collect();
            let uncovered: Vec<String> = strings
                .iter()
                .filter(|e| !parsed.covers(e.column_id))
                .map(|e| e.name.clone())
                .collect();
            self.bloom.push((names, uncovered));
        }
        Ok(())
    }

    fn finish(self) -> InputSettings {
        let (sort_descriptor, clustering_generation) = self
            .clustering
            .map_or((None, 0), |(sort, generation, _)| (sort, generation));
        let bloom_scope = if self.bloom.iter().all(|(_, u)| u.is_empty()) {
            BloomScope::All
        } else if self.bloom.iter().all(|(names, u)| names == u) {
            BloomScope::Text
        } else {
            let declared: BTreeSet<String> = self
                .bloom
                .into_iter()
                .flat_map(|(_, u)| u.into_iter())
                .collect();
            BloomScope::Undeclared {
                declared: declared.into_iter().collect(),
            }
        };
        InputSettings {
            indexed_fields: self.indexed.into_iter().collect(),
            key_index_fields: self
                .key_index
                .into_iter()
                .map(|(n, (t, _))| (n, t))
                .collect(),
            declared: self
                .declared
                .into_iter()
                .map(|(n, (t, _))| (n, t))
                .collect(),
            sort_descriptor,
            clustering_generation,
            bloom_scope,
        }
    }
}

/// The order seeded inputs are cut in: the row's observed timestamp, which
/// ingest sets to the receive time when the client sends none, or the event
/// timestamp where the observed one is zero.
pub fn ingest_order_ts(r: &LogRecord) -> i64 {
    if r.observed_ts_ns != 0 {
        r.observed_ts_ns
    } else {
        r.ts_ns
    }
}

/// Each declared column's statistics over `records`, as a commit record
/// carries them: the record's own attribute of the declared type, else the
/// stream's, else null. Compaction reads only the names and types from an
/// input's record (`declared_columns_from_inputs`) and recomputes the values
/// over its output rows.
fn declared_stats(
    records: &[LogRecord],
    declared: &[(String, DeclaredStatType)],
) -> Result<Vec<DeclaredColumnStat>, String> {
    if declared.is_empty() {
        return Ok(Vec::new());
    }
    let mut streams: BTreeMap<LogStreamId, Vec<(String, AttrValue)>> = BTreeMap::new();
    for r in records {
        streams
            .entry(r.stream_id)
            .or_insert_with(|| stream_attr_pairs(&r.stream_attrs).unwrap_or_default());
    }
    // Booleans order false before true, as i64 0 before 1.
    let typed = |v: &AttrValue, ty: DeclaredStatType| match (v, ty) {
        (AttrValue::I64(x), DeclaredStatType::I64) => Some(*x),
        (AttrValue::Bool(b), DeclaredStatType::Bool) => Some(i64::from(*b)),
        _ => None,
    };
    let value = |x: i64, ty: DeclaredStatType| match ty {
        DeclaredStatType::I64 => DeclaredStatValue::I64(x),
        DeclaredStatType::Bool => DeclaredStatValue::Bool(x != 0),
    };
    let mut out = Vec::with_capacity(declared.len());
    for (name, ty) in declared {
        let (mut min, mut max, mut nulls) = (None::<i64>, None::<i64>, 0u64);
        for r in records {
            let own = r
                .attrs
                .iter()
                .find(|(k, _)| k == name)
                .and_then(|(_, v)| typed(v, *ty));
            let v = own.or_else(|| {
                streams.get(&r.stream_id).and_then(|pairs| {
                    pairs
                        .iter()
                        .find(|(k, v)| {
                            k == name && !matches!(v, AttrValue::List(_) | AttrValue::Map(_))
                        })
                        .and_then(|(_, v)| typed(v, *ty))
                })
            });
            match v {
                Some(v) => {
                    min = Some(min.map_or(v, |m| m.min(v)));
                    max = Some(max.map_or(v, |m| m.max(v)));
                }
                None => nulls += 1,
            }
        }
        let (min, max) = (min.map(|x| value(x, *ty)), max.map(|x| value(x, *ty)));
        out.push(
            DeclaredColumnStat::new(name.clone(), *ty, min, max, nulls)
                .map_err(|e| format!("declared column {name}: {e}"))?,
        );
    }
    Ok(out)
}

fn decode_rows(
    key: &str,
    bytes: &[u8],
    selection: &ColumnSelection,
) -> Result<Vec<LogRecord>, String> {
    let cfg = RlogConfig::default();
    let reader = RlogReader::new(bytes, &cfg).map_err(|e| format!("{key}: open: {e}"))?;
    let mut scan = reader
        .scan_blocks(&Predicate::And(Vec::new()), &[], selection)
        .map_err(|e| format!("{key}: scan: {e}"))?;
    let mut out = Vec::new();
    while let Some(rows) = scan
        .next_block(bytes)
        .map_err(|e| format!("{key}: decode: {e}"))?
    {
        out.extend(rows);
    }
    Ok(out)
}

/// One output's rows written as L0 inputs into a fresh store, in two passes
/// over the output's served objects: [`Self::scan_object`] reads each
/// object's settings and its rows' ingest-time keys, [`Self::plan`] cuts that
/// order into inputs of [`S1cGeometry::seed_input_rows`] rows, and
/// [`Self::add_object`] routes each row, the objects in the same order, to
/// its input. [`Self::finish`] writes the inputs.
pub struct S1cSeed {
    tenant: TenantHash,
    output: OutputKey,
    input_rows: usize,
    spill_rows: usize,
    store: MemoryStore,
    settings_reader: SettingsReader,
    /// `(ingest_order_ts, ordinal)` of every row, in scan order; the ordinal
    /// breaks ties so the cut is exact.
    keys: Vec<(i64, u64)>,
    scanned: Vec<String>,
    ts_fallback_rows: u64,
    out_of_hour_rows: u64,
    plan: Option<SeedPlan>,
    routed: usize,
    ordinal: u64,
    pending: Vec<Vec<LogRecord>>,
    pending_rows: usize,
    spilled: Vec<Vec<Bytes>>,
    spills: u64,
    rows: u64,
    source_objects: u64,
    source_bytes: u64,
    next_seq: u64,
    input_object_sizes: Vec<u64>,
    input_records: Vec<u64>,
}

struct SeedPlan {
    /// The first key of every input after the first.
    cuts: Vec<(i64, u64)>,
    rows: u64,
    settings: InputSettings,
}

/// What [`S1cSeed::finish`] seeded.
pub struct SeededOutput {
    pub tenant: TenantHash,
    pub output: OutputKey,
    pub store: MemoryStore,
    pub rows: u64,
    pub inputs: u64,
    /// The most rows any input holds.
    pub input_rows_max: u64,
    /// Rows ordered by their event timestamp, their observed one being zero.
    pub ts_fallback_rows: u64,
    /// Rows whose [`ingest_order_ts`] falls outside the output's ingest hour:
    /// their observed time is not the time ingest received them.
    pub out_of_hour_rows: u64,
    /// Times the seeder encoded open inputs aside to bound its memory.
    pub spills: u64,
    pub settings: InputSettings,
    pub source_objects: u64,
    pub source_bytes: u64,
    /// Each written input's object size and rows, as its commit record
    /// carries them: what admission prices the unit by.
    pub input_object_sizes: Vec<u64>,
    pub input_records: Vec<u64>,
}

impl S1cSeed {
    pub fn new(tenant: TenantHash, output: OutputKey, geometry: &S1cGeometry) -> Self {
        S1cSeed {
            tenant,
            output,
            input_rows: geometry.seed_input_rows.max(1),
            spill_rows: geometry.seed_spill_rows.max(1),
            store: MemoryStore::new(),
            settings_reader: SettingsReader::default(),
            keys: Vec::new(),
            scanned: Vec::new(),
            ts_fallback_rows: 0,
            out_of_hour_rows: 0,
            plan: None,
            routed: 0,
            ordinal: 0,
            pending: Vec::new(),
            pending_rows: 0,
            spilled: Vec::new(),
            spills: 0,
            rows: 0,
            source_objects: 0,
            source_bytes: 0,
            next_seq: 1,
            input_object_sizes: Vec::new(),
            input_records: Vec::new(),
        }
    }

    /// Pass 1 over one served object: what compaction would learn from it,
    /// with `declared` the declared columns its record carries, and the
    /// ingest-time key of each of its rows.
    pub fn scan_object(
        &mut self,
        key: &str,
        bytes: &[u8],
        declared: &[(String, DeclaredStatType)],
    ) -> Result<(), S1cError> {
        if self.plan.is_some() {
            return Err("scan_object after plan".into());
        }
        self.settings_reader.add(key, bytes, declared)?;
        let selection = ColumnSelection::fixed_only().with_observed_ts();
        let start = i64::from(self.output.ingest_hour_bucket) * NS_PER_HOUR;
        let hour = start..start + NS_PER_HOUR;
        for r in decode_rows(key, bytes, &selection)? {
            if r.observed_ts_ns == 0 {
                self.ts_fallback_rows += 1;
            }
            let ts = ingest_order_ts(&r);
            if !hour.contains(&ts) {
                self.out_of_hour_rows += 1;
            }
            let ordinal = self.keys.len() as u64;
            self.keys.push((ts, ordinal));
        }
        self.scanned.push(key.to_string());
        Ok(())
    }

    /// Cuts the scanned rows' ingest-time order into inputs and settles the
    /// input settings.
    pub fn plan(&mut self) -> Result<(), S1cError> {
        if self.plan.is_some() {
            return Err("plan twice".into());
        }
        let mut keys = std::mem::take(&mut self.keys);
        keys.sort_unstable();
        let n = keys.len();
        let inputs = n.div_ceil(self.input_rows);
        let cuts: Vec<(i64, u64)> = (1..inputs)
            .filter_map(|j| keys.get(j * self.input_rows).copied())
            .collect();
        drop(keys);
        self.pending = vec![Vec::new(); inputs];
        self.spilled = vec![Vec::new(); inputs];
        let settings = std::mem::take(&mut self.settings_reader).finish();
        self.plan = Some(SeedPlan {
            cuts,
            rows: n as u64,
            settings,
        });
        Ok(())
    }

    /// Pass 2 over one served object, in [`Self::scan_object`]'s order: each
    /// row goes to the input its ingest-time key falls in.
    pub async fn add_object(&mut self, key: &str, bytes: &[u8]) -> Result<(), S1cError> {
        let Some(plan) = self.plan.as_ref() else {
            return Err("add_object before plan".into());
        };
        if self.scanned.get(self.routed).map(String::as_str) != Some(key) {
            return Err(format!(
                "add_object {key}: objects must be added in the order they were scanned"
            )
            .into());
        }
        for r in decode_rows(key, bytes, &ColumnSelection::all())? {
            let k = (ingest_order_ts(&r), self.ordinal);
            self.ordinal += 1;
            let input = plan.cuts.partition_point(|c| *c <= k);
            let slot = self
                .pending
                .get_mut(input)
                .ok_or_else(|| format!("{key}: row past the planned inputs"))?;
            slot.push(r);
            self.pending_rows += 1;
            self.rows += 1;
        }
        self.routed += 1;
        self.source_objects += 1;
        self.source_bytes += bytes.len() as u64;
        if self.pending_rows > self.spill_rows {
            self.spill()?;
        }
        Ok(())
    }

    /// Encodes the largest open inputs aside until at most half the spill
    /// threshold of rows is held decoded.
    fn spill(&mut self) -> Result<(), String> {
        let mut order: Vec<usize> = (0..self.pending.len()).collect();
        order.sort_by_key(|i| std::cmp::Reverse(self.pending[*i].len()));
        for i in order {
            if self.pending_rows <= self.spill_rows / 2 {
                break;
            }
            let records = std::mem::take(&mut self.pending[i]);
            if records.is_empty() {
                continue;
            }
            self.pending_rows -= records.len();
            let mut w = RlogWriter::new(
                RlogConfig::default(),
                ObjectIdentity {
                    tenant_hash: self.tenant.0,
                    shard: self.output.shard,
                    writer_id: [0x5c; 16],
                    writer_epoch: 1,
                    writer_seq: self.spills + 1,
                },
            );
            for r in records {
                w.push(r).map_err(|e| format!("spill: push: {e}"))?;
            }
            let bytes = w.finish().map_err(|e| format!("spill: finish: {e}"))?;
            self.spilled[i].push(Bytes::from(bytes));
            self.spills += 1;
        }
        Ok(())
    }

    /// Writes every input, in ingest-time order.
    pub async fn finish(mut self) -> Result<SeededOutput, S1cError> {
        let Some(plan) = self.plan.take() else {
            return Err("finish before plan".into());
        };
        if self.routed != self.scanned.len() || self.ordinal != plan.rows {
            return Err(format!(
                "seed of shard {} hour {}: {} objects and {} rows scanned, {} and {} routed",
                self.output.shard,
                self.output.ingest_hour_bucket,
                self.scanned.len(),
                plan.rows,
                self.routed,
                self.ordinal
            )
            .into());
        }
        let mut input_rows_max = 0u64;
        let pending = std::mem::take(&mut self.pending);
        let spilled = std::mem::take(&mut self.spilled);
        for (i, (rows, chunks)) in pending.into_iter().zip(spilled).enumerate() {
            let mut records = Vec::new();
            for (n, chunk) in chunks.iter().enumerate() {
                records.extend(decode_rows(
                    &format!("spill {i}.{n}"),
                    chunk,
                    &ColumnSelection::all(),
                )?);
            }
            records.extend(rows);
            if records.is_empty() {
                continue;
            }
            input_rows_max = input_rows_max.max(records.len() as u64);
            self.write_input(records, &plan.settings).await?;
        }
        Ok(SeededOutput {
            tenant: self.tenant,
            output: self.output,
            store: self.store,
            rows: self.rows,
            inputs: self.next_seq - 1,
            input_rows_max,
            ts_fallback_rows: self.ts_fallback_rows,
            out_of_hour_rows: self.out_of_hour_rows,
            spills: self.spills,
            settings: plan.settings,
            source_objects: self.source_objects,
            source_bytes: self.source_bytes,
            input_object_sizes: self.input_object_sizes,
            input_records: self.input_records,
        })
    }

    async fn write_input(
        &mut self,
        records: Vec<LogRecord>,
        settings: &InputSettings,
    ) -> Result<(), S1cError> {
        let seq = self.next_seq;
        self.next_seq += 1;
        let writer_id =
            Uuid::from_u128(0x5263_0000_0000_0000_0000_0000_0000_0000 | u128::from(seq));
        let OutputKey {
            shard,
            ingest_hour_bucket: hour,
        } = self.output;
        let identity = ObjectIdentity {
            tenant_hash: self.tenant.0,
            shard,
            writer_id: writer_id.into_bytes(),
            writer_epoch: 1,
            writer_seq: seq,
        };
        let mut min_ts = i64::MAX;
        let mut max_ts = i64::MIN;
        let mut streams = std::collections::BTreeSet::new();
        for r in &records {
            min_ts = min_ts.min(r.ts_ns);
            max_ts = max_ts.max(r.ts_ns);
            streams.insert(r.stream_id);
        }
        let rows = records.len() as u64;
        let stats = declared_stats(&records, &settings.declared)
            .map_err(|e| refuse("declared_columns", &format!("seed input {seq}"), e))?;
        let mut w = RlogWriter::new(RlogConfig::default(), identity)
            .with_indexed_fields(settings.indexed_fields.clone())
            .with_key_index_fields(settings.key_index_fields.clone())
            .with_sort_descriptor(
                settings.sort_descriptor.clone(),
                settings.clustering_generation,
            )
            .with_bloom_scope(settings.bloom_scope.clone());
        for r in records {
            w.push(r)
                .map_err(|e| refuse("input_writer", &format!("seed input {seq}"), e))?;
        }
        let bytes = w
            .finish()
            .map_err(|e| refuse("input_writer", &format!("seed input {seq}"), e))?;
        let version = u32::from(
            ravel_logseg::footer::trailer_version(&bytes)
                .map_err(|e| format!("seed input {seq}: trailer: {e}"))?,
        );
        let content_hash = *blake3::hash(&bytes).as_bytes();
        let ingest_ns = i64::from(hour) * NS_PER_HOUR + i64::try_from(seq).unwrap_or(0) * 1_000;
        let mut rec = record::build(NewCommitRecord {
            tenant_hash: self.tenant,
            signal: Signal::Logs,
            shard,
            writer_id,
            writer_epoch: 1,
            writer_seq: seq,
            object_size: bytes.len() as u64,
            content_hash,
            sample_count: rows,
            series_count: streams.len() as u64,
            min_event_ts_ns: min_ts,
            max_event_ts_ns: max_ts,
            min_ingest_ts_ns: ingest_ns,
            max_ingest_ts_ns: ingest_ns,
            segment_format_version: version,
            created_unix_ns: ingest_ns,
            ingest_hour_bucket: hour,
        })
        .map_err(|e| format!("seed input {seq}: commit record: {e}"))?;
        self.input_object_sizes.push(rec.object_size);
        self.input_records.push(rec.sample_count);
        ravel_commit::declared_stats::stamp_commit_record(&mut rec, &stats);
        let data_key = keys::data_key(
            &self.tenant,
            Signal::Logs,
            shard,
            writer_id,
            1,
            seq,
            &content_hash,
        )
        .map_err(|e| format!("seed input {seq}: data key: {e}"))?;
        self.store
            .put(
                &data_key,
                Bytes::from(bytes),
                PutOptions::create_if_absent(),
            )
            .await
            .map_err(|e| format!("put {data_key}: {e}"))?;
        let commit_key =
            keys::commit_key_for_record(&rec).map_err(|e| format!("commit key: {e}"))?;
        self.store
            .put(
                &commit_key,
                record::encode(&rec),
                PutOptions::create_if_absent(),
            )
            .await
            .map_err(|e| format!("put {commit_key}: {e}"))?;
        Ok(())
    }
}

/// One served object of an output: its key and the declared columns its
/// record carries.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct S1cSource {
    pub key: String,
    pub declared: Vec<(String, DeclaredStatType)>,
}

/// Seeds one output from `objects` already in memory, both passes.
pub async fn seed_output(
    tenant: TenantHash,
    output: OutputKey,
    geometry: &S1cGeometry,
    objects: &[(S1cSource, Bytes)],
) -> Result<SeededOutput, S1cError> {
    let mut seed = S1cSeed::new(tenant, output, geometry);
    for (src, bytes) in objects {
        seed.scan_object(&src.key, bytes, &src.declared)?;
    }
    seed.plan()?;
    for (src, bytes) in objects {
        seed.add_object(&src.key, bytes).await?;
    }
    seed.finish().await
}

/// What the builder came to for one output, from its [`CountIndexResult`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum S1cResult {
    Indexed,
    /// The builder abandoned the output's index; it counts as not indexed.
    Abandoned {
        cause: String,
    },
    NotBuilt {
        reason: String,
    },
}

impl S1cResult {
    pub fn label(&self) -> String {
        match self {
            S1cResult::Indexed => "indexed".to_string(),
            S1cResult::Abandoned { cause } => format!("abandoned({cause})"),
            S1cResult::NotBuilt { reason } => format!("not_built({reason})"),
        }
    }

    /// The outcome an index-on run reported.
    fn of(result: &CountIndexResult) -> Self {
        match result {
            CountIndexResult::NotBuilt { reason } => S1cResult::NotBuilt {
                reason: (*reason).to_string(),
            },
            CountIndexResult::Built(built) => match &built.abandoned {
                Some(cause) => S1cResult::Abandoned {
                    cause: format!("{cause:?}"),
                },
                None => S1cResult::Indexed,
            },
        }
    }
}

/// One coverage token in one output.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct S1cTerm {
    pub token: String,
    /// Rows holding the token in the output, from the census.
    pub rows: u64,
    /// The output's index holds the token.
    pub indexed: bool,
    /// The index's `rows_total` for the token; 0 when not indexed.
    pub rows_indexed: u64,
}

/// One compaction output's S1c run.
#[derive(Clone, Debug, Serialize)]
pub struct S1cOutput {
    pub output: OutputKey,
    pub source_objects: u64,
    /// Bytes of the served objects the output was seeded from: its part of
    /// the cell's live bytes.
    pub live_bytes: u64,
    pub inputs: u64,
    pub input_rows_max: u64,
    /// Rows the seed ordered by event time ([`SeededOutput::ts_fallback_rows`]).
    pub ts_fallback_rows: u64,
    /// Rows the seed ordered outside the output's ingest hour
    /// ([`SeededOutput::out_of_hour_rows`]).
    pub out_of_hour_rows: u64,
    /// The seeded inputs' settings ([`InputSettings::stamp`]).
    pub input_settings: String,
    /// Rows and blocks of the published parts, from the census.
    pub rows: u64,
    pub blocks: u64,
    /// Each published part's block count, in part order.
    pub part_blocks: Vec<u32>,
    pub parts: u64,
    /// How each published part closed ([`PartClose`]), counted over the
    /// published parts only; level-1 scratch runs are not parts.
    pub memory_closed_parts: u64,
    pub probe_closed_parts: u64,
    pub end_closed_parts: u64,
    /// Exact-encode probes the merge ran, whether or not one closed a part.
    pub probes_run: u64,
    /// The merge tracker's memory-target closes, reported, not gated: on the
    /// two-level route it also counts level-1 scratch runs closing at their
    /// run target.
    pub tracker_memory_target_flushes: u64,
    /// The ranges the output's parts were cut into: the two-level merge's
    /// count, or, when larger, the runs of consecutive part indexes.
    pub ranges: u64,
    pub route: S1cRoute,
    /// What the scatter route ran; `None` on another route.
    pub scatter: Option<S1cScatter>,
    /// Why the scatter route refused the unit, which then ran two-level;
    /// `None` when the route was off, was not reached, or built the unit.
    pub scatter_refused: Option<String>,
    /// Runs of the output, index on or off, that took another route than
    /// [`Self::route`], the first index-on run's. The route sizes its range
    /// workers with the builder budget taken out only when it builds an
    /// index, so an index-on run can be refused where its index-off pair is
    /// not, and their CPU difference is then not the builder's.
    pub off_route_runs: u64,
    /// Each index-on and index-off run's scatter range workers, in repeat
    /// order; 0 for a run on another route.
    pub range_workers_on: Vec<u64>,
    pub range_workers_off: Vec<u64>,
    /// The range worker count the index-off runs were given: the count the
    /// first index-on run started. `None` when that run took another route,
    /// or when `--level2-workers` or a `--range-workers` count pins every run.
    pub range_workers_off_pin: Option<usize>,
    /// Each index-on and index-off run's scatter encode tasks per range
    /// worker, in repeat order; 0 for a run on another route.
    pub encode_tasks_on: Vec<u64>,
    pub encode_tasks_off: Vec<u64>,
    /// Zero for a single-level merge and on the scatter route.
    pub level1_groups: u64,
    /// The level-2 workers, or the scatter route's range workers, the
    /// compactor ran, each with its own builder; 1 for a single-level merge.
    pub builders: u64,
    /// The first index-on run's result, which the output's index figures are
    /// read from.
    pub result: S1cResult,
    /// Each later index-on run's result, in repeat order.
    pub repeat_results: Vec<S1cResult>,
    /// The abandoned builder's `total_blocks`, kept for the report only.
    pub abandoned_total_blocks: Option<u64>,
    pub indexed_terms: u64,
    pub passing_terms: u64,
    pub share_bytes: u64,
    pub evictions: u64,
    pub room_refusals: u64,
    pub filter_refusals: u64,
    pub tracked_peak_bytes: u64,
    pub merge_peak_bytes: u64,
    /// Indexed terms whose counts differ from the census's, plus 1 when the
    /// index's block count differs from the census's, summed over every
    /// index-on run.
    pub mismatches: u64,
    /// The part of [`Self::mismatches`] found in index-on runs after the
    /// first.
    pub repeat_mismatches: u64,
    /// Index-on runs whose index was compared with the census: all of them
    /// but those abandoned or not built.
    pub exactness_runs: u64,
    /// The encoded `.cidx` bytes; 0 when not indexed.
    pub index_bytes: u64,
    /// The largest staging any published part takes, restaged from its rows.
    pub peak_staged_bytes: u64,
    /// Parts whose restaging the share refused; their peak is a lower bound.
    pub staged_capped_parts: u64,
    /// The share each part was restaged into ([`restage_share`]).
    pub restage_share_bytes: u64,
    pub terms: Vec<S1cTerm>,
    /// Process CPU of each repeat's index-on run (its compaction and its
    /// index encode) and index-off compaction.
    pub cpu_on_s: Vec<f64>,
    pub cpu_off_s: Vec<f64>,
    /// Each `cpu_on_s` split: the compaction's part and the index encode's,
    /// the latter 0 for a repeat whose index was abandoned or not built.
    pub compaction_cpu_on_s: Vec<f64>,
    pub encode_cpu_s: Vec<f64>,
    /// Each index-on run's builders, in repeat order.
    pub builder_runs: Vec<S1cBuilderRun>,
    /// Each index-on run's CPU split, in repeat order; empty in a build
    /// without `stage-timing`.
    pub index_on_cpu: Vec<S1cIndexOnCpu>,
    /// The admission grant the output ran on (default-server geometry).
    pub grant: Option<S1cGrant>,
    /// [`S1cGeometry::scatter_route`]: the line then prints the scatter
    /// fields.
    pub scatter_route: bool,
    #[serde(skip)]
    pub index: Option<CountIndexOutput>,
    #[serde(skip)]
    pub census_passing: Vec<TermDigest>,
}

impl S1cOutput {
    pub fn indexed(&self) -> bool {
        self.result == S1cResult::Indexed
    }

    /// Every index-on run's result, in repeat order.
    fn on_results(&self) -> impl Iterator<Item = &S1cResult> {
        std::iter::once(&self.result).chain(&self.repeat_results)
    }

    /// The index-on runs that abandoned their index.
    pub fn abandoned_runs(&self) -> u64 {
        self.on_results()
            .filter(|r| matches!(r, S1cResult::Abandoned { .. }))
            .count() as u64
    }

    /// The index-on runs whose builder reported NotBuilt.
    pub fn not_built_runs(&self) -> u64 {
        self.on_results()
            .filter(|r| matches!(r, S1cResult::NotBuilt { .. }))
            .count() as u64
    }

    /// Recomputes [`Self::mismatches`]: [`Self::index`] against the census,
    /// plus [`Self::repeat_mismatches`].
    pub fn recheck(&mut self) -> Result<(), String> {
        let first = match &self.index {
            Some(out) => exactness_mismatches(out, &self.census_passing, self.blocks)?,
            None => 0,
        };
        self.mismatches = first + self.repeat_mismatches;
        Ok(())
    }

    /// `s1c_output ...`: the per-output table row.
    pub fn line(&self) -> String {
        format!(
            "s1c_output shard={} hour={} source_objects={} inputs={} input_rows_max={} \
             ts_fallback_rows={} out_of_hour_rows={} rows={} blocks={} parts={} \
             memory_closed_parts={} probe_closed_parts={} end_closed_parts={} probes_run={} \
             tracker_memory_target_flushes={} ranges={} route={} level1_groups={} \
             builders={} result={} abandoned_runs={} not_built_runs={} indexed_terms={} \
             passing_terms={} share_bytes={} \
             evicted_terms={} room_refusals={} filter_refusals={} tracked_peak_bytes={} \
             merge_peak_bytes={} mismatches={} index_bytes={} peak_staged_bytes={} \
             staged_capped_parts={} restage_share_bytes={}{}{}",
            self.output.shard,
            self.output.ingest_hour_bucket,
            self.source_objects,
            self.inputs,
            self.input_rows_max,
            self.ts_fallback_rows,
            self.out_of_hour_rows,
            self.rows,
            self.blocks,
            self.parts,
            self.memory_closed_parts,
            self.probe_closed_parts,
            self.end_closed_parts,
            self.probes_run,
            self.tracker_memory_target_flushes,
            self.ranges,
            self.route.name(),
            self.level1_groups,
            self.builders,
            self.result.label(),
            self.abandoned_runs(),
            self.not_built_runs(),
            self.indexed_terms,
            self.passing_terms,
            self.share_bytes,
            self.evictions,
            self.room_refusals,
            self.filter_refusals,
            self.tracked_peak_bytes,
            self.merge_peak_bytes,
            self.mismatches,
            self.index_bytes,
            self.peak_staged_bytes,
            self.staged_capped_parts,
            self.restage_share_bytes,
            self.grant
                .as_ref()
                .map_or_else(String::new, |g| format!(" {}", g.stamp())),
            self.scatter_stamp(),
        )
    }

    /// The scatter fields of [`Self::line`], with a leading space; empty with
    /// the route off. `range_workers` and `worker_budget_share_derived` are
    /// `none` on an output another route built; the per-run counts are in
    /// repeat order, 0 for a run on another route.
    fn scatter_stamp(&self) -> String {
        if !self.scatter_route {
            return String::new();
        }
        let shares: Vec<String> = self
            .scatter
            .iter()
            .flat_map(|s| s.worker_budget_share_derived.iter().map(u64::to_string))
            .collect();
        let counts = |runs: &[u64]| {
            let v: Vec<String> = runs.iter().map(u64::to_string).collect();
            if v.is_empty() {
                "none".to_string()
            } else {
                v.join(",")
            }
        };
        format!(
            " range_workers={} worker_budget_share_derived={} scatter_refused={} \
             off_route_runs={} index_on_range_workers={} index_off_range_workers={} \
             index_off_range_workers_pin={} index_on_encode_tasks={} \
             index_off_encode_tasks={} exactness_runs={} live_bytes={}",
            self.scatter
                .as_ref()
                .map_or_else(|| "none".to_string(), |s| s.range_workers.to_string()),
            if shares.is_empty() {
                "none".to_string()
            } else {
                shares.join(",")
            },
            self.scatter_refused.as_deref().unwrap_or("none"),
            self.off_route_runs,
            counts(&self.range_workers_on),
            counts(&self.range_workers_off),
            self.range_workers_off_pin
                .map_or_else(|| "none".to_string(), |w| w.to_string()),
            counts(&self.encode_tasks_on),
            counts(&self.encode_tasks_off),
            self.exactness_runs,
            self.live_bytes,
        )
    }

    /// Repeats whose index-on and index-off runs both took the scatter route
    /// on different range worker counts.
    pub fn range_worker_mismatches(&self) -> u64 {
        self.range_workers_on
            .iter()
            .zip(&self.range_workers_off)
            .filter(|(on, off)| **on > 0 && **off > 0 && on != off)
            .count() as u64
    }

    /// Every run took [`Self::route`], and no repeat's pair ran on different
    /// range worker counts.
    pub fn cpu_paired(&self) -> bool {
        self.off_route_runs == 0 && self.range_worker_mismatches() == 0
    }

    /// `s1c_builder_run ...`: one line per index-on run.
    pub fn builder_run_lines(&self) -> Vec<String> {
        self.builder_runs
            .iter()
            .map(|r| {
                let shares: Vec<String> =
                    r.builder_share_bytes.iter().map(u64::to_string).collect();
                format!(
                    "s1c_builder_run shard={} hour={} run={} route={} workers={} \
                     encode_tasks={} core_share={} builders_started={} share_too_small={} \
                     index_abandoned={} \
                     builder_share_bytes={} result={}",
                    self.output.shard,
                    self.output.ingest_hour_bucket,
                    r.run,
                    r.route.name(),
                    r.workers,
                    r.encode_tasks,
                    r.core_share,
                    r.builders_started,
                    r.share_too_small,
                    u64::from(r.abandoned()),
                    shares.join(","),
                    r.result.label(),
                )
            })
            .collect()
    }

    /// `s1c_index_on_cpu ...`: one line per index-on run, or one saying the
    /// split was not measured in a build without `stage-timing`.
    pub fn index_on_cpu_lines(&self) -> Vec<String> {
        let at = format!(
            "s1c_index_on_cpu shard={} hour={}",
            self.output.shard, self.output.ingest_hour_bucket
        );
        if self.index_on_cpu.is_empty() {
            return vec![format!(
                "{at} split=not_measured (built without ravel-bench's stage-timing feature)"
            )];
        }
        self.index_on_cpu
            .iter()
            .map(|c| {
                format!(
                    "{at} run={} rows={} probe_closed_parts={} read_back_cpu_ns={} \
                     tokenize_cpu_ns={} other_cpu_ns={} index_on_cpu_ns={}",
                    c.run,
                    self.rows,
                    c.probe_closed_parts,
                    c.read_back_cpu_ns,
                    c.tokenize_cpu_ns,
                    c.other_cpu_ns,
                    c.index_on_cpu_ns,
                )
            })
            .collect()
    }

    /// `s1c_input_settings ...`: what the output's seeded inputs carried.
    pub fn settings_line(&self) -> String {
        format!(
            "s1c_input_settings shard={} hour={} {}",
            self.output.shard, self.output.ingest_hour_bucket, self.input_settings
        )
    }
}

/// Indexed terms of `out` whose block count, `rows_total` or any per-block
/// count differs from the unbounded census's `passing` terms (term order),
/// or that the census does not hold as passing; plus 1 when `out`'s block
/// count is not the census's `census_blocks`.
pub fn exactness_mismatches(
    out: &CountIndexOutput,
    passing: &[TermDigest],
    census_blocks: u64,
) -> Result<u64, String> {
    let mut n = u64::from(out.total_blocks != census_blocks);
    for t in &out.terms {
        let counts: Vec<(u64, u64)> = t.counts.iter().collect::<Result<_, _>>().map_err(|e| {
            format!(
                "index counts of {:?}: {e}",
                String::from_utf8_lossy(&t.term)
            )
        })?;
        let rows: u64 = counts.iter().map(|c| c.1).sum();
        let same = passing
            .binary_search_by(|d| d.term.as_ref().cmp(t.term.as_slice()))
            .ok()
            .and_then(|i| passing.get(i))
            .is_some_and(|d| {
                d.df == t.df
                    && counts.len() as u64 == t.df
                    && rows == t.rows_total
                    && counts_digest(&counts) == d.digest
            });
        if !same {
            n += 1;
        }
    }
    Ok(n)
}

/// A fresh store holding `template`'s objects; the bytes are shared.
async fn copy_of(template: &MemoryStore) -> Result<MemoryStore, String> {
    let store = MemoryStore::new();
    for meta in list_all(template, "")
        .await
        .map_err(|e| format!("list: {e}"))?
    {
        let got = template
            .get(&meta.key, GetRange::Full)
            .await
            .map_err(|e| format!("get {}: {e}", meta.key))?;
        store
            .put(&meta.key, got.data, PutOptions::default())
            .await
            .map_err(|e| format!("put {}: {e}", meta.key))?;
    }
    Ok(store)
}

fn process_cpu_s() -> f64 {
    let ts = rustix::time::clock_gettime(rustix::time::ClockId::ProcessCPUTime);
    ts.tv_sec as f64 + ts.tv_nsec as f64 / 1e9
}

/// The `encode_tasks` of each event the scatter route logs when it has built a
/// unit. The route reports the count nowhere else: neither the ledger nor the
/// tracker holds it.
#[derive(Clone, Default)]
struct EncodeTasksLog(Arc<Mutex<Vec<u64>>>);

const ENCODE_TASKS_FIELD: &str = "encode_tasks";

impl EncodeTasksLog {
    /// A subscriber that records into this log and enables no other event.
    fn subscriber(&self) -> impl tracing::Subscriber + Send + Sync + use<> {
        let only = FilterFn::new(|m| m.fields().field(ENCODE_TASKS_FIELD).is_some())
            .with_max_level_hint(LevelFilter::INFO);
        tracing_subscriber::registry().with(only).with(self.clone())
    }

    fn take(&self) -> Vec<u64> {
        std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for EncodeTasksLog {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        struct Tasks(Option<u64>);
        impl tracing::field::Visit for Tasks {
            fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
                if field.name() == ENCODE_TASKS_FIELD {
                    self.0 = Some(value);
                }
            }
            fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
        }
        let mut tasks = Tasks(None);
        event.record(&mut tasks);
        if let Some(n) = tasks.0 {
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(n);
        }
    }
}

struct Compacted {
    store: MemoryStore,
    /// The compaction's process CPU plus, index on, the index encode's.
    cpu_s: f64,
    compaction_cpu_s: f64,
    encode_cpu_s: f64,
    /// The encoded index's length; `None` when none was built.
    index_bytes: Option<u64>,
    results: Vec<CountIndexResult>,
    tracker: MergeMemoryTracker,
    ledger: RequestLedger,
    /// The scatter route's encode tasks per range worker, 0 on another route.
    encode_tasks: u64,
    /// [`S1cGeometry::run_core_share`] of the run's configuration.
    core_share: u64,
    /// The read-backs' CPU, all zero on an index-off run.
    #[cfg(feature = "stage-timing")]
    read_back: ravel_maintain::ReadBackCpu,
}

impl Compacted {
    fn route(&self) -> S1cRoute {
        S1cRoute::of_run(&self.ledger.report())
    }

    /// The range workers the scatter route started, 0 on another route. The
    /// route records no worker count on the ledger; the tracker keeps one
    /// peak per range worker.
    fn range_workers(&self) -> u64 {
        match self.route() {
            S1cRoute::Scatter => (self.tracker.level2_worker_peak_bytes().len() as u64).max(1),
            S1cRoute::Single | S1cRoute::TwoLevel => 0,
        }
    }

    /// The workers the run gave a count-index builder each: the route's range
    /// workers, a two-level merge's level-2 workers, or 1.
    fn builders(&self) -> u64 {
        match self.route() {
            S1cRoute::Scatter => self.range_workers(),
            S1cRoute::Single | S1cRoute::TwoLevel => self.ledger.report().level2_workers,
        }
        .max(1)
    }

    /// The run's CPU split. Refused when a built index's probe-closed parts
    /// are not the stored-target closes the merge counted.
    #[cfg(feature = "stage-timing")]
    fn index_on_cpu(&self, run: u64) -> Result<S1cIndexOnCpu, String> {
        let closes = self.tracker.stored_target_flushes();
        let built = matches!(self.result()?, CountIndexResult::Built(_));
        if built && self.read_back.probe_closed_parts != closes {
            return Err(format!(
                "the count-index build saw {} probe-closed parts, the merge counted {closes}",
                self.read_back.probe_closed_parts
            ));
        }
        S1cIndexOnCpu::split(
            run,
            self.cpu_s,
            self.read_back.probe_closed_parts,
            self.read_back.read_back_ns,
            self.read_back.tokenize_ns,
        )
    }

    /// The one count-index result an index-on run reports.
    fn result(&self) -> Result<&CountIndexResult, String> {
        match self.results.as_slice() {
            [result] => Ok(result),
            other => Err(format!(
                "{} count index results for one output, expected 1",
                other.len()
            )),
        }
    }
}

/// One compaction of `seeded` at `geometry`, index on or off. `range_workers`
/// sets `CompactorConfig::level2_workers`, the knob the scatter route takes
/// its range worker count from, and nothing else.
async fn compact_once(
    seeded: &SeededOutput,
    geometry: &S1cGeometry,
    build: bool,
    range_workers: Option<usize>,
) -> Result<Compacted, String> {
    let store = copy_of(&seeded.store).await?;
    let report = CountIndexReport::new();
    let tracker = MergeMemoryTracker::new();
    let ledger = RequestLedger::new();
    let mut config = geometry.config(build, &report, &tracker, &ledger);
    if range_workers.is_some() {
        config.level2_workers = range_workers;
    }
    let core_share = S1cGeometry::run_core_share(&config) as u64;
    if let Some(grant) = &geometry.grant
        && grant.core_share as u64 != core_share
    {
        return Err(format!(
            "the run's core share is {core_share}, its grant's {}",
            grant.core_share
        ));
    }
    let hour = seeded.output.ingest_hour_bucket;
    let clock = FixedClock::new((i64::from(hour) + 3) * NS_PER_HOUR);
    let bucket = Bucket::new(seeded.tenant, Signal::Logs, seeded.output.shard, hour);
    let logged = EncodeTasksLog::default();
    let subscriber = logged.subscriber();
    let t0 = process_cpu_s();
    let outcome = compact_bucket(&store, &clock, &config, &bucket)
        .with_subscriber(subscriber)
        .await
        .map_err(|e| format!("compact shard {} hour {hour}: {e}", seeded.output.shard))?;
    let compaction_cpu_s = process_cpu_s() - t0;
    let mut cpu_s = compaction_cpu_s;
    if !matches!(outcome, CompactionOutcome::Compacted { .. }) {
        return Err(format!(
            "compact shard {} hour {hour}: {outcome:?}",
            seeded.output.shard
        ));
    }
    let encode_tasks = match (S1cRoute::of_run(&ledger.report()), logged.take().as_slice()) {
        (S1cRoute::Scatter, [n]) => *n,
        (S1cRoute::Scatter, other) => {
            return Err(format!(
                "compact shard {} hour {hour}: the scatter route logged {} encode task counts, \
                 expected 1",
                seeded.output.shard,
                other.len()
            ));
        }
        (S1cRoute::Single | S1cRoute::TwoLevel, _) => 0,
    };
    let results = report.take_outputs();
    #[cfg(feature = "stage-timing")]
    let read_back = report.read_back_cpu();
    // Production encodes the index object it publishes, so the index-on run
    // pays for the encode. What the encode is given (the record's binding and
    // the parts' hashes and block counts) production already holds; it is
    // gathered here outside the clock.
    let (mut encode_cpu_s, mut index_bytes) = (0.0, None);
    if let [CountIndexResult::Built(built)] = results.as_slice()
        && built.abandoned.is_none()
    {
        let (rec, covered) = covered_objects(&store, seeded).await?;
        let t1 = process_cpu_s();
        let len = encode_index(&rec, &covered, built, geometry)?;
        encode_cpu_s = process_cpu_s() - t1;
        cpu_s += encode_cpu_s;
        index_bytes = Some(len);
    }
    Ok(Compacted {
        store,
        cpu_s,
        compaction_cpu_s,
        encode_cpu_s,
        index_bytes,
        results,
        tracker,
        ledger,
        encode_tasks,
        core_share,
        #[cfg(feature = "stage-timing")]
        read_back,
    })
}

async fn compaction_record(
    store: &MemoryStore,
    seeded: &SeededOutput,
) -> Result<CompactionRecord, String> {
    let prefix = keys::commit_shard_hour_prefix(
        &seeded.tenant,
        Signal::Logs,
        seeded.output.shard,
        seeded.output.ingest_hour_bucket,
    )
    .map_err(|e| format!("prefix: {e}"))?;
    let mut found = Vec::new();
    for meta in list_all(store, &prefix)
        .await
        .map_err(|e| format!("list {prefix}: {e}"))?
    {
        if matches!(
            keys::partition_bucket_entry(&meta.key),
            Ok(keys::BucketEntry::CompactionRecord(_))
        ) {
            found.push(meta.key);
        }
    }
    let [key] = found.as_slice() else {
        return Err(format!(
            "{} compaction records under {prefix}, expected 1",
            found.len()
        ));
    };
    let got = store
        .get(key, GetRange::Full)
        .await
        .map_err(|e| format!("get {key}: {e}"))?;
    record::decode_compaction(&got.data).map_err(|e| format!("decode {key}: {e}"))
}

/// The compaction record and, in part order, each published part's content
/// hash and block count: what the index object covers.
async fn covered_objects(
    store: &MemoryStore,
    seeded: &SeededOutput,
) -> Result<(CompactionRecord, Vec<CoveredObject>), String> {
    let rec = compaction_record(store, seeded).await?;
    let mut parts: Vec<_> = rec.parts.iter().collect();
    parts.sort_by_key(|p| p.part_index);
    let mut covered = Vec::with_capacity(parts.len());
    for p in parts {
        let key = keys::reconstruct_l1_part_key(&rec, p).map_err(|e| format!("part key: {e}"))?;
        let got = store
            .get(&key, GetRange::Full)
            .await
            .map_err(|e| format!("get {key}: {e}"))?;
        let ftr = footer::open(&got.data).map_err(|e| format!("{key}: footer: {e}"))?;
        covered.push(CoveredObject {
            content_hash: *blake3::hash(&got.data).as_bytes(),
            block_count: u32::try_from(ftr.block_count)
                .map_err(|_| format!("{key}: block count past u32"))?,
        });
    }
    Ok((rec, covered))
}

/// The share a published part is restaged into: the builder share of the
/// worker that wrote it. Each of an output's `builders` level-2 or scatter
/// range workers (1 for a single-level merge) gets `budget_bytes / builders`, as
/// `ravel_maintain`'s count-index start divides the merge's budget; raised to
/// the builder's minimum, under which production builds nothing.
pub fn restage_share(budget_bytes: u64, builders: u64) -> u64 {
    (budget_bytes / builders.max(1)).max(ravel_codec::count_index::MIN_SHARE_BYTES)
}

/// The largest staging one part takes: its rows staged into a builder of
/// `share` bytes, the staged part's heap bytes read at each block's end.
/// `true` beside it when the share refused the staging before the part
/// ended, so the figure is a lower bound.
fn restage_part(key: &str, bytes: &[u8], share: u64) -> Result<(u64, bool), String> {
    let mut b = CountIndexBuilder::new(share, CODEC_TOKENIZER_ID)
        .map_err(|e| format!("{key}: restage builder: {e}"))?;
    let mut staged = b.stage_part();
    let mut peak = 0u64;
    let mut capped = false;
    let mut tokens: Vec<Vec<u8>> = Vec::new();
    super::scan_object(key, bytes, &RlogConfig::default(), |_, view| {
        if capped {
            return Ok(());
        }
        let mut step = b.stage_begin_block(&mut staged);
        for i in 0..view.surviving_count() {
            if step.is_err() {
                break;
            }
            tokens.clear();
            if let Some(body) = view.body(i) {
                for_each_token_bytes(body, |t| tokens.push(t.to_vec()));
            }
            step = b.stage_row(&mut staged, tokens.iter());
            peak = peak.max(staged.heap_bytes());
        }
        if step.is_ok() {
            step = b.stage_end_block(&mut staged);
        }
        peak = peak.max(staged.heap_bytes());
        if step.is_err() || b.is_abandoned() {
            capped = true;
        }
        Ok(())
    })?;
    let _ = b.discard_staged(staged);
    Ok((peak, capped))
}

/// One output's S1c: `repeat` pairs of compactions of `seeded`, index on and
/// off, alternating which runs first. Every index-on run's index is compared
/// with the census of the parts it published, and the mismatches are summed;
/// every index-on run's result is kept ([`S1cOutput::repeat_results`]). The
/// output's other index figures are the first index-on run's. When that run
/// took the scatter route without a worker count set by flag, each index-off run is given
/// the range worker count that run started: left alone, the route sizes an
/// index-off run without the builder budget taken out, on more workers where
/// memory bounds them. A pinned index-off run still divides the whole
/// ceiling, so each of its workers' share is larger and its encode tasks can
/// differ ([`S1cOutput::encode_tasks_off`]). `tokens` are the coverage tokens
/// ([`s1c_tokens`]).
pub async fn run_output(
    seeded: &SeededOutput,
    geometry: &S1cGeometry,
    tokens: &[String],
    repeat: usize,
) -> Result<S1cOutput, String> {
    run_output_with(seeded, geometry, tokens, repeat, |_, _| {}).await
}

/// [`run_output`], with `inspect` given each finished index-on run and its
/// pass before anything reads it.
async fn run_output_with(
    seeded: &SeededOutput,
    geometry: &S1cGeometry,
    tokens: &[String],
    repeat: usize,
    mut inspect: impl FnMut(usize, &mut Compacted),
) -> Result<S1cOutput, String> {
    if repeat == 0 {
        return Err("--repeat must be at least 1".into());
    }
    let geometry = &geometry.for_output(seeded)?;
    let mut cpu_on_s = Vec::with_capacity(repeat);
    let mut cpu_off_s = Vec::with_capacity(repeat);
    let mut compaction_cpu_on_s = Vec::with_capacity(repeat);
    let mut encode_cpu_s = Vec::with_capacity(repeat);
    let mut analysed: Option<S1cOutput> = None;
    let mut first_parts: Vec<CoveredObject> = Vec::new();
    let mut exactness_runs = 0u64;
    let mut range_workers_on = Vec::with_capacity(repeat);
    let mut range_workers_off = Vec::with_capacity(repeat);
    let mut encode_tasks_on = Vec::with_capacity(repeat);
    let mut encode_tasks_off = Vec::with_capacity(repeat);
    let mut off_pin: Option<usize> = None;
    let mut routes = Vec::with_capacity(2 * repeat);
    let mut builder_runs = Vec::with_capacity(repeat);
    #[cfg_attr(not(feature = "stage-timing"), allow(unused_mut))]
    let mut index_on_cpu: Vec<S1cIndexOnCpu> = Vec::new();
    for pass in 0..repeat {
        let order = if pass % 2 == 0 {
            [true, false]
        } else {
            [false, true]
        };
        for build in order {
            // The first pass runs index-on first, so the pin is known before
            // any index-off run.
            let pin = if build { None } else { off_pin };
            let mut run = compact_once(seeded, geometry, build, pin).await?;
            if build {
                inspect(pass, &mut run);
            }
            routes.push(run.route());
            if build {
                cpu_on_s.push(run.cpu_s);
                compaction_cpu_on_s.push(run.compaction_cpu_s);
                encode_cpu_s.push(run.encode_cpu_s);
                range_workers_on.push(run.range_workers());
                encode_tasks_on.push(run.encode_tasks);
                let nth = pass as u64 + 1;
                builder_runs.push(S1cBuilderRun::of(
                    nth,
                    run.route(),
                    run.builders(),
                    (run.encode_tasks, run.core_share),
                    geometry.budget_bytes,
                    run.result()?,
                )?);
                #[cfg(feature = "stage-timing")]
                index_on_cpu.push(run.index_on_cpu(nth)?);
                // Checked at once, so its store is dropped before the next
                // compaction copies the inputs again.
                if let Some(first) = analysed.as_mut() {
                    first.repeat_results.push(S1cResult::of(run.result()?));
                    if let Some(n) = later_run_mismatches(&run, seeded, &first_parts, first).await?
                    {
                        first.repeat_mismatches += n;
                        exactness_runs += 1;
                    }
                } else {
                    (_, first_parts) = covered_objects(&run.store, seeded).await?;
                    if run.route() == S1cRoute::Scatter && geometry.pinned_workers().is_none() {
                        off_pin = Some(
                            usize::try_from(run.range_workers())
                                .map_err(|_| "range workers past usize")?,
                        );
                    }
                    let out = analyse(run, seeded, geometry, tokens).await?;
                    exactness_runs += u64::from(out.index.is_some());
                    analysed = Some(out);
                }
            } else {
                if !run.results.is_empty() {
                    return Err("the index-off compaction reported a count index".into());
                }
                cpu_off_s.push(run.cpu_s);
                range_workers_off.push(run.range_workers());
                encode_tasks_off.push(run.encode_tasks);
            }
        }
    }
    let mut out = analysed.ok_or("no index-on compaction ran")?;
    out.cpu_on_s = cpu_on_s;
    out.cpu_off_s = cpu_off_s;
    out.compaction_cpu_on_s = compaction_cpu_on_s;
    out.encode_cpu_s = encode_cpu_s;
    out.off_route_runs = routes.iter().filter(|r| **r != out.route).count() as u64;
    out.range_workers_on = range_workers_on;
    out.range_workers_off = range_workers_off;
    out.range_workers_off_pin = off_pin;
    out.encode_tasks_on = encode_tasks_on;
    out.encode_tasks_off = encode_tasks_off;
    out.exactness_runs = exactness_runs;
    out.builder_runs = builder_runs;
    out.index_on_cpu = index_on_cpu;
    out.recheck()?;
    Ok(out)
}

/// [`exactness_mismatches`] of an index-on run after the output's `first`,
/// against the census of the parts it published: the first run's when those
/// parts are the first run's `first_parts`, byte for byte, else a census of
/// them. `None` when the run's index was abandoned or not built.
async fn later_run_mismatches(
    run: &Compacted,
    seeded: &SeededOutput,
    first_parts: &[CoveredObject],
    first: &S1cOutput,
) -> Result<Option<u64>, String> {
    let index = match run.result()? {
        CountIndexResult::Built(built) if built.abandoned.is_none() => built,
        _ => return Ok(None),
    };
    let (rec, parts) = covered_objects(&run.store, seeded).await?;
    if parts == first_parts {
        return exactness_mismatches(index, &first.census_passing, first.blocks).map(Some);
    }
    let mut builder = CensusBuilder::new(CensusConfig {
        indexing: true,
        count_index: true,
        ..CensusConfig::default()
    });
    let mut in_order: Vec<_> = rec.parts.iter().collect();
    in_order.sort_by_key(|p| p.part_index);
    for p in in_order {
        let key = keys::reconstruct_l1_part_key(&rec, p).map_err(|e| format!("part key: {e}"))?;
        let got = run
            .store
            .get(&key, GetRange::Full)
            .await
            .map_err(|e| format!("get {key}: {e}"))?;
        super::census_object(&mut builder, &key, &got.data, &RlogConfig::default())?;
    }
    let census = builder.finish()?;
    exactness_mismatches(index, &census.count_index.passing, census.blocks).map(Some)
}

/// Runs of consecutive part indexes in `sorted`: each range numbers its parts
/// from the start of its own window, so a gap starts a new range. Ranges whose
/// windows abut read as one, so this is a lower bound.
pub fn part_index_runs(sorted: &[u32]) -> u64 {
    let mut runs = 0u64;
    let mut prev: Option<u32> = None;
    for &i in sorted {
        if prev.is_none_or(|p| p.checked_add(1) != Some(i)) {
            runs += 1;
        }
        prev = Some(i);
    }
    runs
}

/// How one published part closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PartClose {
    /// Its decoded-heap estimate reached the memory target.
    MemoryTarget,
    /// A stored-target probe's encode reached the stored target.
    StoredProbe,
    /// The end of its range or of the merge's input.
    End,
}

/// How a published part of `object_bytes` holding `records` closed, read
/// back from the part. The merge adds each record's `estimate_record` to the
/// part's estimate and closes the part on the record that brings it to
/// `memory_target`, before any probe, so a part whose records sum to the
/// target or more closed on it. Otherwise a part of `stored_target` bytes or
/// more closed on a probe, whose encode is the published object; any other
/// part closed at the end of its range or input. A part that reached the
/// stored target at its range's end with no probe run reads as probe-closed;
/// [`PartCloses::check`] refuses that against the merge's own counters.
pub fn part_close(
    records: &[LogRecord],
    object_bytes: u64,
    memory_target: u64,
    stored_target: u64,
) -> PartClose {
    let estimate = records
        .iter()
        .map(estimate_record)
        .fold(0u64, u64::saturating_add);
    if estimate >= memory_target {
        PartClose::MemoryTarget
    } else if object_bytes >= stored_target {
        PartClose::StoredProbe
    } else {
        PartClose::End
    }
}

/// [`PartClose`] counted over one output's published parts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PartCloses {
    pub memory: u64,
    pub probe: u64,
    pub end: u64,
}

impl PartCloses {
    pub fn add(&mut self, close: PartClose) {
        match close {
            PartClose::MemoryTarget => self.memory += 1,
            PartClose::StoredProbe => self.probe += 1,
            PartClose::End => self.end += 1,
        }
    }

    /// The counts against the merge's own: every probe close is a published
    /// part's, so the probe count is the tracker's; every memory close on the
    /// single-level and scatter routes is too, while a two-level merge's
    /// tracker also counts its level-1 runs, so there the published count is
    /// at most the tracker's.
    pub fn check(&self, tracker: &MergeMemoryTracker, two_level: bool) -> Result<(), String> {
        let (memory, probe) = (
            tracker.memory_target_flushes(),
            tracker.stored_target_flushes(),
        );
        let memory_ok = if two_level {
            self.memory <= memory
        } else {
            self.memory == memory
        };
        if probe != self.probe || !memory_ok {
            return Err(format!(
                "the published parts read back {} memory-closed and {} probe-closed, the merge \
                 counted {memory} memory-target and {probe} stored-target closes ({})",
                self.memory,
                self.probe,
                if two_level {
                    "two-level, level-1 runs included"
                } else {
                    "single-level or scatter"
                }
            ));
        }
        Ok(())
    }
}

/// The figures of one index-on compaction `run` against the census of the
/// parts it published; the CPU vectors are left empty.
async fn analyse(
    run: Compacted,
    seeded: &SeededOutput,
    geometry: &S1cGeometry,
    tokens: &[String],
) -> Result<S1cOutput, String> {
    let rec = compaction_record(&run.store, seeded).await?;

    // The census of the published parts, in part order: the order OBJECTS
    // lists them and the builders number their blocks in.
    let mut parts: Vec<_> = rec.parts.iter().collect();
    parts.sort_by_key(|p| p.part_index);
    let mut census_builder = CensusBuilder::new(CensusConfig {
        indexing: true,
        count_index: true,
        query_terms: tokens.to_vec(),
        ..CensusConfig::default()
    });
    let cfg = RlogConfig::default();
    let report = run.ledger.report();
    let route = S1cRoute::of_run(&report);
    let builders = run.builders();
    let share = restage_share(geometry.budget_bytes, builders);
    let (mut peak_staged, mut capped) = (0u64, 0u64);
    let mut closes = PartCloses::default();
    for p in &parts {
        let key = keys::reconstruct_l1_part_key(&rec, p).map_err(|e| format!("part key: {e}"))?;
        let got = run
            .store
            .get(&key, GetRange::Full)
            .await
            .map_err(|e| format!("get {key}: {e}"))?;
        super::census_object(&mut census_builder, &key, &got.data, &cfg)?;
        let (peak, cap) = restage_part(&key, &got.data, share)?;
        peak_staged = peak_staged.max(peak);
        capped += u64::from(cap);
        let records = decode_rows(&key, &got.data, &ColumnSelection::all())?;
        closes.add(part_close(
            &records,
            got.data.len() as u64,
            geometry.memory_target_bytes,
            geometry.stored_target_bytes,
        ));
    }
    closes.check(&run.tracker, route == S1cRoute::TwoLevel)?;
    let census = census_builder.finish()?;
    if census.rows != seeded.rows {
        return Err(format!(
            "shard {} hour {}: the parts hold {} rows, the seeded inputs {}",
            seeded.output.shard, seeded.output.ingest_hour_bucket, census.rows, seeded.rows
        ));
    }
    let part_blocks: Vec<u32> = census.objects.iter().map(|o| o.blocks).collect();
    let indexes: Vec<u32> = parts.iter().map(|p| p.part_index).collect();

    let result = run.result()?;
    let mut out = S1cOutput {
        output: seeded.output,
        source_objects: seeded.source_objects,
        live_bytes: seeded.source_bytes,
        inputs: seeded.inputs,
        input_rows_max: seeded.input_rows_max,
        ts_fallback_rows: seeded.ts_fallback_rows,
        out_of_hour_rows: seeded.out_of_hour_rows,
        input_settings: seeded.settings.stamp(),
        rows: census.rows,
        blocks: census.blocks,
        part_blocks,
        parts: parts.len() as u64,
        memory_closed_parts: closes.memory,
        probe_closed_parts: closes.probe,
        end_closed_parts: closes.end,
        probes_run: run.tracker.probes_run(),
        tracker_memory_target_flushes: run.tracker.memory_target_flushes(),
        ranges: report.level2_ranges.max(part_index_runs(&indexes)),
        route,
        scatter: (route == S1cRoute::Scatter).then(|| S1cScatter {
            range_workers: builders,
            worker_budget_share_derived: Vec::new(),
        }),
        scatter_refused: report.fallback_reason.map(str::to_string),
        off_route_runs: 0,
        range_workers_on: Vec::new(),
        range_workers_off: Vec::new(),
        range_workers_off_pin: None,
        encode_tasks_on: Vec::new(),
        encode_tasks_off: Vec::new(),
        level1_groups: report.level1_groups,
        builders,
        result: S1cResult::of(result),
        repeat_results: Vec::new(),
        abandoned_total_blocks: None,
        indexed_terms: 0,
        passing_terms: 0,
        share_bytes: 0,
        evictions: 0,
        room_refusals: 0,
        filter_refusals: 0,
        tracked_peak_bytes: 0,
        merge_peak_bytes: 0,
        mismatches: 0,
        repeat_mismatches: 0,
        exactness_runs: 0,
        index_bytes: 0,
        peak_staged_bytes: peak_staged,
        staged_capped_parts: capped,
        restage_share_bytes: share,
        terms: Vec::new(),
        cpu_on_s: Vec::new(),
        cpu_off_s: Vec::new(),
        compaction_cpu_on_s: Vec::new(),
        encode_cpu_s: Vec::new(),
        builder_runs: Vec::new(),
        index_on_cpu: Vec::new(),
        grant: geometry.grant.clone(),
        scatter_route: geometry.scatter_route,
        index: None,
        census_passing: census.count_index.passing.clone(),
    };
    match result {
        CountIndexResult::NotBuilt { .. } => {}
        CountIndexResult::Built(built) => {
            let s = &built.stats;
            out.passing_terms = s.passing_terms;
            out.share_bytes = s.share_bytes;
            out.evictions = s.evictions;
            out.room_refusals = s.room_refusals;
            out.filter_refusals = s.filter_refusals;
            out.tracked_peak_bytes = s.peak_accounted_bytes;
            out.merge_peak_bytes = s.merge_peak_bytes;
            // An abandoned output whose workers could not be ended reports no
            // share.
            if let Some(scatter) = out.scatter.as_mut()
                && s.share_bytes > 0
            {
                scatter.worker_budget_share_derived = derived_worker_budget_shares(
                    s.share_bytes,
                    scatter.range_workers,
                    geometry.budget_bytes,
                )?;
            }
            match &built.abandoned {
                Some(_) => out.abandoned_total_blocks = Some(built.total_blocks),
                None => {
                    out.indexed_terms = built.terms.len() as u64;
                    out.index_bytes = run
                        .index_bytes
                        .ok_or("an indexed output's index was not encoded")?;
                    out.index = Some(built.clone());
                }
            }
        }
    }
    out.recheck()?;
    out.terms = coverage(tokens, &census.count_index.terms, out.index.as_ref());
    Ok(out)
}

/// The length of `built` encoded as the `.cidx` object of `rec`.
fn encode_index(
    rec: &CompactionRecord,
    objects: &[CoveredObject],
    built: &CountIndexOutput,
    geometry: &S1cGeometry,
) -> Result<u64, String> {
    let tenant_hash: [u8; 16] = rec
        .tenant_hash
        .as_slice()
        .try_into()
        .map_err(|_| "record tenant hash is not 16 bytes")?;
    let input_set_hash: [u8; 32] = rec
        .input_set_hash
        .as_slice()
        .try_into()
        .map_err(|_| "record input set hash is not 32 bytes")?;
    let binding = CountIndexBinding {
        tenant_hash,
        signal: u32::try_from(rec.signal).map_err(|_| "record signal is negative")?,
        shard: rec.shard,
        ingest_hour: rec.ingest_hour_bucket,
        input_set_hash,
    };
    let meta = CountIndexMeta {
        builder_budget_bytes: geometry.budget_bytes,
        builder_id: BUILDER_ID.to_string(),
    };
    encode_count_index(&binding, objects, built, &meta)
        .map(|e| e.bytes.len() as u64)
        .map_err(|e| format!("encode the index: {e}"))
}

/// Each token's rows in the output (from the census's term figures) and
/// whether `index`, an index that was not abandoned, holds it.
fn coverage(
    tokens: &[String],
    census_terms: &[super::count_index::CiTermFigures],
    index: Option<&CountIndexOutput>,
) -> Vec<S1cTerm> {
    tokens
        .iter()
        .map(|tok| {
            let rows = census_terms
                .iter()
                .find(|t| t.token == *tok)
                .map_or(0, |t| t.rows_total);
            let hit = index.and_then(|out| {
                out.terms
                    .binary_search_by(|t| t.term.as_slice().cmp(tok.as_bytes()))
                    .ok()
                    .and_then(|i| out.terms.get(i))
            });
            S1cTerm {
                token: tok.clone(),
                rows,
                indexed: hit.is_some(),
                rows_indexed: hit.map_or(0, |t| t.rows_total),
            }
        })
        .collect()
}

/// One cell's outputs and the live bytes their objects hold.
#[derive(Clone, Debug, Serialize)]
pub struct S1cCell {
    pub geometry: S1cGeometry,
    pub live_bytes: u64,
    pub outputs: Vec<S1cOutput>,
}

impl S1cCell {
    /// Each repeat's CPU summed over every output, whatever its route:
    /// `(on, off)`.
    pub fn cpu_per_repeat(&self) -> (Vec<f64>, Vec<f64>) {
        cpu_sums(&self.outputs.iter().collect::<Vec<_>>())
    }

    /// The outputs `route` built whose CPU pairs compare one route on one
    /// range worker count ([`S1cOutput::cpu_paired`]): the ones the route's
    /// CPU figure is taken over.
    pub fn cpu_outputs(&self, route: S1cRoute) -> Vec<&S1cOutput> {
        self.outputs
            .iter()
            .filter(|o| o.route == route && o.cpu_paired())
            .collect()
    }

    /// The level-2 worker counts the outputs ran, each once, ascending.
    pub fn builder_counts(&self) -> Vec<u64> {
        let mut v: Vec<u64> = self.outputs.iter().map(|o| o.builders).collect();
        v.sort_unstable();
        v.dedup();
        v
    }

    /// How the published parts that did not end a range or input closed:
    /// `memory_target` when none closed on a probe, `probe` when none closed
    /// on the memory target, `mixed` when both occur, `end_only` when every
    /// part ended its range or input.
    pub fn part_closing(&self) -> &'static str {
        let probe: u64 = self.outputs.iter().map(|o| o.probe_closed_parts).sum();
        let memory: u64 = self.outputs.iter().map(|o| o.memory_closed_parts).sum();
        match (memory, probe) {
            (0, 0) => "end_only",
            (_, 0) => "memory_target",
            (0, _) => "probe",
            _ => "mixed",
        }
    }

    /// `shard/hour=route` of every output `expect` does not admit.
    pub fn route_mismatches(&self, expect: ExpectRoute) -> Vec<String> {
        self.outputs
            .iter()
            .filter(|o| !expect.admits(o.route))
            .map(|o| {
                format!(
                    "{}/{}={}",
                    o.output.shard,
                    o.output.ingest_hour_bucket,
                    o.route.name()
                )
            })
            .collect()
    }

    /// The outputs `route` built and the rows they hold.
    pub fn route_totals(&self, route: S1cRoute) -> (u64, u64) {
        self.outputs
            .iter()
            .filter(|o| o.route == route)
            .fold((0, 0), |(n, rows), o| (n + 1, rows + o.rows))
    }

    /// `s1c_builders ...`: the range worker pin with the unloaded core share
    /// it was resolved against, and the builders of every index-on run
    /// summed. `abandoned_outputs` counts the outputs any index-on run
    /// abandoned the index of.
    pub fn builders_line(&self) -> String {
        let runs = || self.outputs.iter().flat_map(|o| &o.builder_runs);
        let (pin, source, share) = match self.geometry.range_worker_pin() {
            Ok(Some(p)) => (
                p.workers.to_string(),
                p.source,
                p.unloaded_core_share.to_string(),
            ),
            Ok(None) => ("none".to_string(), "none", "none".to_string()),
            // A geometry changed after its pin was accepted.
            Err(_) => ("refused".to_string(), "refused", "none".to_string()),
        };
        format!(
            "s1c_builders range_workers_pin={pin} range_workers_source={source} \
             unloaded_core_share={share} index_on_runs={} \
             workers={} builders_started={} share_too_small={} abandoned_outputs={}",
            runs().count(),
            runs().map(|r| r.workers).sum::<u64>(),
            runs().map(|r| r.builders_started).sum::<u64>(),
            runs().map(|r| r.share_too_small).sum::<u64>(),
            self.outputs
                .iter()
                .filter(|o| o.abandoned_runs() > 0)
                .count(),
        )
    }

    /// Every output's `s1c_builder_run` lines, the [`Self::builders_line`],
    /// then every output's `s1c_index_on_cpu` lines, as the census prints them.
    pub fn builder_lines(&self) -> Vec<String> {
        let mut lines: Vec<String> = self
            .outputs
            .iter()
            .flat_map(S1cOutput::builder_run_lines)
            .collect();
        lines.push(self.builders_line());
        lines.extend(self.outputs.iter().flat_map(S1cOutput::index_on_cpu_lines));
        lines
    }

    /// `shard/hour=runs` of every output with [`S1cOutput::off_route_runs`],
    /// with the scatter route on; empty with it off.
    pub fn mixed_route_pairs(&self) -> Vec<String> {
        self.outputs
            .iter()
            .filter(|o| self.geometry.scatter_route && o.off_route_runs > 0)
            .map(|o| {
                format!(
                    "{}/{}={}",
                    o.output.shard, o.output.ingest_hour_bucket, o.off_route_runs
                )
            })
            .collect()
    }

    /// `shard/hour=repeats` of every output with
    /// [`S1cOutput::range_worker_mismatches`].
    pub fn mixed_worker_pairs(&self) -> Vec<String> {
        self.outputs
            .iter()
            .filter(|o| o.range_worker_mismatches() > 0)
            .map(|o| {
                format!(
                    "{}/{}={}",
                    o.output.shard,
                    o.output.ingest_hour_bucket,
                    o.range_worker_mismatches()
                )
            })
            .collect()
    }

    /// `shard/hour=reason` of every output whose builder reported
    /// `CountIndexResult::NotBuilt` in any index-on run, with the first such
    /// run's reason.
    pub fn not_built(&self) -> Vec<String> {
        self.outputs
            .iter()
            .filter_map(|o| {
                o.on_results().find_map(|r| match r {
                    S1cResult::NotBuilt { reason } => Some(format!(
                        "{}/{}={reason}",
                        o.output.shard, o.output.ingest_hour_bucket
                    )),
                    _ => None,
                })
            })
            .collect()
    }

    /// `shard/hour=out_of_hour:fallback/rows` of every output where either
    /// count is over [`S1C_ORDER_MAX_PER_MILLE`] per thousand of its rows.
    pub fn order_offenders(&self) -> Vec<String> {
        self.outputs
            .iter()
            .filter(|o| {
                !order_within(o.out_of_hour_rows, o.rows)
                    || !order_within(o.ts_fallback_rows, o.rows)
            })
            .map(|o| {
                format!(
                    "{}/{}={}:{}/{}",
                    o.output.shard,
                    o.output.ingest_hour_bucket,
                    o.out_of_hour_rows,
                    o.ts_fallback_rows,
                    o.rows
                )
            })
            .collect()
    }

    /// `s1c_stamp ...`: the geometry, worker counts, routes and part-closing
    /// path; with the scatter route on, also the outputs it built.
    pub fn stamp_line(&self, repeat: usize, expect_route: ExpectRoute) -> String {
        let g = &self.geometry;
        let builders: Vec<String> = self.builder_counts().iter().map(u64::to_string).collect();
        let (single, _) = self.route_totals(S1cRoute::Single);
        let (two_level, _) = self.route_totals(S1cRoute::TwoLevel);
        format!(
            "s1c_stamp geometry={} budget_bytes={} memory_target_bytes={} \
             memory_target_source={} stored_target_bytes={} scatter_route={} \
             min_compaction_inputs={S1C_MIN_COMPACTION_INPUTS} \
             unit_concurrency={} level2_workers={} w2_source={} builders_per_output={} \
             single_outputs={single} two_level_outputs={two_level} expect_route={} part_closing={} \
             parts={} ranges={} memory_closed_parts={} probe_closed_parts={} \
             end_closed_parts={} probes_run={} \
             seed_input_cut=time seed_order=observed_ts_else_ts seed_input_rows={} \
             seed_spill_rows={} input_settings=copied_from_served_objects \
             config_overrides={} repeat={repeat} \
             cpu_clock=process_cpu_index_on_compaction_and_index_encode_minus_index_off_compaction \
             peak_staged=restaged_published_parts{}{}",
            g.name(),
            g.budget_bytes,
            g.memory_target_bytes,
            g.memory_target_source,
            g.stored_target_bytes,
            match (g.scatter_route, g.parts.kind()) {
                (true, _) => "on",
                (false, S1cPartsKind::DefaultServer) => "off_divergent_from_server",
                (false, S1cPartsKind::Cli | S1cPartsKind::Server) => "off",
            },
            if g.parts.kind() == S1cPartsKind::DefaultServer {
                self.distinct_grant(|gr| gr.unit_concurrency.to_string())
            } else {
                "1".to_string()
            },
            g.pinned_workers()
                .map_or_else(|| "derived".to_string(), |w| w.to_string()),
            g.w2_source(),
            if builders.is_empty() {
                "none".to_string()
            } else {
                builders.join(",")
            },
            expect_route.name(),
            self.part_closing(),
            self.outputs.iter().map(|o| o.parts).sum::<u64>(),
            self.outputs.iter().map(|o| o.ranges).sum::<u64>(),
            self.outputs
                .iter()
                .map(|o| o.memory_closed_parts)
                .sum::<u64>(),
            self.outputs
                .iter()
                .map(|o| o.probe_closed_parts)
                .sum::<u64>(),
            self.outputs.iter().map(|o| o.end_closed_parts).sum::<u64>(),
            self.outputs.iter().map(|o| o.probes_run).sum::<u64>(),
            g.seed_input_rows,
            g.seed_spill_rows,
            g.overrides.stamp(),
            g.parts
                .default_server()
                .map_or_else(String::new, |d| format!(
                    " {} grant_reason={} grant_plan_cores={} grant_usable_cores={} \
                 grant_unit_concurrency={} grant_ceiling_bytes={} grant_core_share={} \
                 grant_forced={}",
                    d.stamp(),
                    self.distinct_grant(|gr| gr.reason.to_string()),
                    self.distinct_grant(|gr| gr.plan_cores.to_string()),
                    self.distinct_grant(|gr| gr.usable_cores.to_string()),
                    self.distinct_grant(|gr| gr.unit_concurrency.to_string()),
                    self.distinct_grant(|gr| gr.ceiling_bytes.to_string()),
                    self.distinct_grant(|gr| gr.core_share.to_string()),
                    self.distinct_grant(|gr| gr.forced.to_string()),
                )),
            if g.scatter_route {
                format!(
                    " count_index_scatter_build=on scatter_outputs={} \
                     scatter_lifetime_check=not_run index_off_range_workers_source={}",
                    self.route_totals(S1cRoute::Scatter).0,
                    if matches!(g.range_workers, Some(RangeWorkers::Count(_))) {
                        "range_workers_flag"
                    } else if g.level2_workers.is_some() {
                        "level2_workers_flag"
                    } else {
                        "index_on_run"
                    },
                )
            } else {
                String::new()
            },
        )
    }

    /// One grant field over the outputs: its distinct values in output order,
    /// joined by commas; `none` when no output ran on a grant.
    fn distinct_grant(&self, field: impl Fn(&S1cGrant) -> String) -> String {
        let mut seen: Vec<String> = Vec::new();
        for v in self
            .outputs
            .iter()
            .filter_map(|o| o.grant.as_ref())
            .map(field)
        {
            if !seen.contains(&v) {
                seen.push(v);
            }
        }
        if seen.is_empty() {
            "none".to_string()
        } else {
            seen.join(",")
        }
    }

    /// How each output's parts closed, in output order.
    pub fn part_closings(&self) -> Vec<S1cPartClosing> {
        self.outputs
            .iter()
            .map(|o| S1cPartClosing {
                output: format!("{}/{}", o.output.shard, o.output.ingest_hour_bucket),
                parts: o.parts,
                memory_closed_parts: o.memory_closed_parts,
                probe_closed_parts: o.probe_closed_parts,
                end_closed_parts: o.end_closed_parts,
                probes_run: o.probes_run,
                ranges: o.ranges,
            })
            .collect()
    }
}

/// How one output's published parts closed ([`PartClose`]).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct S1cPartClosing {
    /// `shard/hour`.
    pub output: String,
    pub parts: u64,
    pub memory_closed_parts: u64,
    pub probe_closed_parts: u64,
    pub end_closed_parts: u64,
    /// Reported, not gated: a probe that does not close a part changes no
    /// published part.
    pub probes_run: u64,
    /// [`S1cOutput::ranges`], reported, not gated.
    pub ranges: u64,
}

impl S1cPartClosing {
    /// True when no published part of the output closed on a probe.
    pub fn default_server_shaped(&self) -> bool {
        self.probe_closed_parts == 0
    }

    /// `shard/hour=parts:P,memory:M,probe:Q,end:E,probes:R,ranges:N`.
    pub fn label(&self) -> String {
        format!(
            "{}=parts:{},memory:{},probe:{},end:{},probes:{},ranges:{}",
            self.output,
            self.parts,
            self.memory_closed_parts,
            self.probe_closed_parts,
            self.end_closed_parts,
            self.probes_run,
            self.ranges
        )
    }
}

/// Each repeat's CPU summed over `outputs`: `(on, off)`.
fn cpu_sums(outputs: &[&S1cOutput]) -> (Vec<f64>, Vec<f64>) {
    let n = outputs
        .iter()
        .map(|o| o.cpu_on_s.len().min(o.cpu_off_s.len()))
        .min()
        .unwrap_or(0);
    let sum = |pick: fn(&S1cOutput) -> &Vec<f64>| -> Vec<f64> {
        (0..n)
            .map(|r| outputs.iter().map(|o| pick(o)[r]).sum())
            .collect()
    };
    (sum(|o| &o.cpu_on_s), sum(|o| &o.cpu_off_s))
}

/// The build CPU in µs per row: the median over repeats of each repeat's
/// index-on CPU minus its index-off CPU, over `rows`.
pub fn build_cpu_us_per_row(on_s: &[f64], off_s: &[f64], rows: u64) -> Option<f64> {
    if on_s.len() != off_s.len() || rows == 0 {
        return None;
    }
    let diffs: Vec<f64> = on_s.iter().zip(off_s).map(|(a, b)| a - b).collect();
    crate::t13::median(&diffs).map(|d| d * 1e6 / rows as f64)
}

/// The outputs and rows by the route that built them, which a cell with the
/// scatter route on reports after the others, before [`s1c_route_figures`].
/// `s1c_two_level_outputs` is one of every cell's.
const S1C_ROUTE_FIGURES: [&str; 5] = [
    "s1c_scatter_outputs",
    "s1c_single_outputs",
    "s1c_scatter_rows",
    "s1c_two_level_rows",
    "s1c_single_rows",
];

/// The routes and the name each one's figures carry.
const S1C_ROUTE_STEMS: [(S1cRoute, &str); 3] = [
    (S1cRoute::Scatter, "s1c_scatter"),
    (S1cRoute::TwoLevel, "s1c_two_level"),
    (S1cRoute::Single, "s1c_single"),
];

/// Outputs left out of their route's CPU figure ([`S1cOutput::cpu_paired`]).
const S1C_CPU_EXCLUDED: &str = "s1c_cpu_excluded_outputs";

/// The index share and build CPU of each route's outputs, with the scatter
/// route on: `<route>_ci_share` is the route's index bytes over the live
/// bytes of its outputs, and `<route>_build_cpu_us_per_row` is
/// [`build_cpu_us_per_row`] over the rows of [`S1cCell::cpu_outputs`]. Each
/// has no value when the count before it, `<route>_live_bytes` or
/// `<route>_cpu_outputs`, is 0 ([`s1c_route_empty`]).
fn s1c_route_figures(cell: &S1cCell) -> Vec<(String, Option<f64>)> {
    let mut v = Vec::new();
    for (route, stem) in S1C_ROUTE_STEMS {
        let on_route = || cell.outputs.iter().filter(|o| o.route == route);
        let live: u64 = on_route().map(|o| o.live_bytes).sum();
        let index: u64 = on_route().map(|o| o.index_bytes).sum();
        let timed = cell.cpu_outputs(route);
        let (on, off) = cpu_sums(&timed);
        let rows = timed.iter().map(|o| o.rows).sum();
        v.push((format!("{stem}_index_bytes"), Some(index as f64)));
        v.push((format!("{stem}_live_bytes"), Some(live as f64)));
        v.push((
            format!("{stem}_ci_share"),
            (live > 0).then(|| index as f64 / live as f64),
        ));
        v.push((format!("{stem}_cpu_outputs"), Some(timed.len() as f64)));
        v.push((
            format!("{stem}_build_cpu_us_per_row"),
            build_cpu_us_per_row(&on, &off, rows),
        ));
    }
    let excluded = cell.outputs.iter().filter(|o| !o.cpu_paired()).count();
    v.push((S1C_CPU_EXCLUDED.to_string(), Some(excluded as f64)));
    v
}

/// The names of [`s1c_route_figures`], in order.
fn s1c_route_figure_names() -> Vec<String> {
    let mut v = Vec::new();
    for (_, stem) in S1C_ROUTE_STEMS {
        for f in [
            "index_bytes",
            "live_bytes",
            "ci_share",
            "cpu_outputs",
            "build_cpu_us_per_row",
        ] {
            v.push(format!("{stem}_{f}"));
        }
    }
    v.push(S1C_CPU_EXCLUDED.to_string());
    v
}

/// True when `name` is a route's index share or build CPU and `figures` hold
/// the count it is taken over once, at 0: the figure then has no value and is
/// not missing.
fn s1c_route_empty(figures: &[Figure], name: &str) -> bool {
    S1C_ROUTE_STEMS.iter().any(|(_, stem)| {
        let over = match name.strip_prefix(stem) {
            Some("_ci_share") => format!("{stem}_live_bytes"),
            Some("_build_cpu_us_per_row") => format!("{stem}_cpu_outputs"),
            _ => return false,
        };
        let mut hits = figures.iter().filter(|f| f.name == over);
        matches!((hits.next(), hits.next()), (Some(f), None) if f.value == Some(0.0))
    })
}

/// `f`'s [`super::figure_line`]; a route figure with nothing to take it over
/// ([`s1c_route_empty`]) reads `none`, not `missing`.
pub fn s1c_figure_line(figures: &[Figure], f: &Figure) -> String {
    if f.value.is_none() && s1c_route_empty(figures, &f.name) {
        format!("figure {} none", f.name)
    } else {
        super::figure_line(f)
    }
}

/// The figure names a cell reports, in order, for coverage `tokens` and the
/// registered totals `expect_rows`; with `scatter_route`, the outputs, rows,
/// index share and build CPU by route too.
pub fn s1c_figure_names(
    tokens: &[String],
    expect_rows: &[ExpectRows],
    scatter_route: bool,
) -> Vec<String> {
    let mut v: Vec<String> = [
        "s1c_outputs",
        "s1c_outputs_indexed",
        "s1c_two_level_outputs",
        "s1c_rows",
        "s1c_blocks",
        "s1c_live_bytes",
        "s1c_index_bytes",
        "s1c_exactness_mismatches",
        "s1c_order_out_of_hour_rows",
        "s1c_order_fallback_rows",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    v.extend(
        expect_rows
            .iter()
            .map(|e| format!("s1c_expect_rows.{}", e.token)),
    );
    for t in tokens {
        v.push(format!("s1c_{t}_outputs_indexed"));
        v.push(format!("s1c_{t}_rows_indexed"));
        v.push(format!("s1c_{t}_rows_scanned"));
    }
    v.extend(
        [
            "s1c_ci_share",
            "s1c_tracked_peak_max",
            "s1c_merge_peak_max",
            "s1c_build_cpu_us_per_row",
            "s1c_evicted_terms",
            "s1c_room_refusals",
            "s1c_filter_refusals",
            "s1c_abandoned_outputs",
            "s1c_not_built_outputs",
            "s1c_unindexed_blocks",
            "s1c_peak_staged_bytes",
        ]
        .iter()
        .map(|s| s.to_string()),
    );
    if scatter_route {
        v.extend(S1C_ROUTE_FIGURES.iter().map(|s| s.to_string()));
        v.extend(s1c_route_figure_names());
    }
    v
}

/// The cell's figures in [`s1c_figure_names`] order.
pub fn s1c_figures(cell: &S1cCell, tokens: &[String], expect_rows: &[ExpectRows]) -> Vec<Figure> {
    let outs = &cell.outputs;
    let sum = |f: fn(&S1cOutput) -> u64| -> u64 { outs.iter().map(f).sum() };
    let max = |f: fn(&S1cOutput) -> u64| -> u64 { outs.iter().map(f).max().unwrap_or(0) };
    let mut figs = Vec::new();
    let mut put = |name: String, value: Option<f64>| {
        let noisy = name.ends_with("_build_cpu_us_per_row")
            && value.is_some_and(|v| !(v.is_finite() && v >= 0.0));
        figs.push(Figure { name, value, noisy });
    };
    let rows = sum(|o| o.rows);
    let index_bytes = sum(|o| o.index_bytes);
    put("s1c_outputs".into(), Some(outs.len() as f64));
    put(
        "s1c_outputs_indexed".into(),
        Some(outs.iter().filter(|o| o.indexed()).count() as f64),
    );
    put(
        "s1c_two_level_outputs".into(),
        Some(
            outs.iter()
                .filter(|o| o.route == S1cRoute::TwoLevel)
                .count() as f64,
        ),
    );
    put("s1c_rows".into(), Some(rows as f64));
    put("s1c_blocks".into(), Some(sum(|o| o.blocks) as f64));
    put("s1c_live_bytes".into(), Some(cell.live_bytes as f64));
    put("s1c_index_bytes".into(), Some(index_bytes as f64));
    put(
        "s1c_exactness_mismatches".into(),
        Some(sum(|o| o.mismatches) as f64),
    );
    put(
        "s1c_order_out_of_hour_rows".into(),
        Some(sum(|o| o.out_of_hour_rows) as f64),
    );
    put(
        "s1c_order_fallback_rows".into(),
        Some(sum(|o| o.ts_fallback_rows) as f64),
    );
    let term_rows = |tok: &str| -> (u64, u64, u64) {
        let (mut outputs, mut indexed, mut scanned) = (0u64, 0u64, 0u64);
        for o in outs {
            for t in o.terms.iter().filter(|t| t.token == tok) {
                // Only an output whose index stands covers a token; an
                // abandoned or not-built one scans.
                if o.indexed() && t.indexed {
                    outputs += 1;
                    indexed += t.rows_indexed;
                } else {
                    scanned += t.rows;
                }
            }
        }
        (outputs, indexed, scanned)
    };
    for e in expect_rows {
        let (_, indexed, scanned) = term_rows(&e.token);
        put(
            format!("s1c_expect_rows.{}", e.token),
            Some((indexed + scanned) as f64),
        );
    }
    for t in tokens {
        let (outputs, indexed, scanned) = term_rows(t);
        put(format!("s1c_{t}_outputs_indexed"), Some(outputs as f64));
        put(format!("s1c_{t}_rows_indexed"), Some(indexed as f64));
        put(format!("s1c_{t}_rows_scanned"), Some(scanned as f64));
    }
    put(
        "s1c_ci_share".into(),
        (cell.live_bytes > 0).then(|| index_bytes as f64 / cell.live_bytes as f64),
    );
    put(
        "s1c_tracked_peak_max".into(),
        Some(max(|o| o.tracked_peak_bytes) as f64),
    );
    put(
        "s1c_merge_peak_max".into(),
        Some(max(|o| o.merge_peak_bytes) as f64),
    );
    let (on, off) = cell.cpu_per_repeat();
    put(
        "s1c_build_cpu_us_per_row".into(),
        build_cpu_us_per_row(&on, &off, rows),
    );
    put(
        "s1c_evicted_terms".into(),
        Some(sum(|o| o.evictions) as f64),
    );
    put(
        "s1c_room_refusals".into(),
        Some(sum(|o| o.room_refusals) as f64),
    );
    put(
        "s1c_filter_refusals".into(),
        Some(sum(|o| o.filter_refusals) as f64),
    );
    put(
        "s1c_abandoned_outputs".into(),
        Some(outs.iter().filter(|o| o.abandoned_runs() > 0).count() as f64),
    );
    put(
        "s1c_not_built_outputs".into(),
        Some(outs.iter().filter(|o| o.not_built_runs() > 0).count() as f64),
    );
    // The census's blocks, never an abandoned builder's `total_blocks`.
    put(
        "s1c_unindexed_blocks".into(),
        Some(
            outs.iter()
                .filter(|o| !o.indexed())
                .map(|o| o.blocks)
                .sum::<u64>() as f64,
        ),
    );
    put(
        "s1c_peak_staged_bytes".into(),
        Some(max(|o| o.peak_staged_bytes) as f64),
    );
    if cell.geometry.scatter_route {
        let (scatter, scatter_rows) = cell.route_totals(S1cRoute::Scatter);
        let (_, two_level_rows) = cell.route_totals(S1cRoute::TwoLevel);
        let (single, single_rows) = cell.route_totals(S1cRoute::Single);
        let values = [scatter, single, scatter_rows, two_level_rows, single_rows];
        for (name, v) in S1C_ROUTE_FIGURES.iter().zip(values) {
            put(name.to_string(), Some(v as f64));
        }
        for (name, v) in s1c_route_figures(cell) {
            put(name, v);
        }
    }
    figs
}

/// True when every name of [`s1c_figure_names`] appears exactly once with a
/// value, or without one where [`s1c_route_empty`] says there is none, and
/// nothing else appears.
pub fn s1c_complete(
    figures: &[Figure],
    tokens: &[String],
    expect_rows: &[ExpectRows],
    scatter_route: bool,
) -> bool {
    let names = s1c_figure_names(tokens, expect_rows, scatter_route);
    figures.len() == names.len()
        && names.iter().all(|name| {
            let mut hits = figures.iter().filter(|f| f.name == *name);
            matches!((hits.next(), hits.next()), (Some(f), None)
                if f.value.is_some() || s1c_route_empty(figures, name))
        })
}

/// The S1c bands, one line each; the part-closing band only on the
/// default-server geometry, the one row it gates, and the scatter bands only
/// with the scatter route on.
pub fn s1c_band_lines(budget_bytes: u64, parts: S1cPartsKind, scatter_route: bool) -> Vec<String> {
    let (ci_share, build_cpu) = decided_figures(scatter_route);
    let mut v = vec![
        "s1c_band s1c_exactness_mismatches GO 0 STOP any".to_string(),
        "s1c_band s1c_expect_rows GO equal STOP any difference".to_string(),
        "s1c_band s1c_<token>_outputs_indexed GO >= --expect-indexed, fewer is between, no STOP"
            .to_string(),
        format!("s1c_band {ci_share} GO <= {S1C_GO_SHARE} STOP > {S1C_STOP_SHARE}"),
        format!("s1c_band s1c_tracked_peak_max GO <= {budget_bytes} STOP > {budget_bytes}"),
        format!(
            "s1c_band {build_cpu} GO <= {S1C_GO_CPU_US_PER_ROW} STOP > \
             {S1C_STOP_CPU_US_PER_ROW}, decided only at --repeat >= {S1C_CPU_MIN_REPEAT}{}",
            if scatter_route {
                " and with every run of each output on that output's route and each pair on one \
                 range worker count (an output off either is out of the figure and counted in \
                 s1c_cpu_excluded_outputs); an index-off run holds no builder budget back, so \
                 each of its workers' share of the ceiling is larger than its index-on run's, \
                 and its encode tasks can differ (index_on_encode_tasks and \
                 index_off_encode_tasks on each s1c_output line)"
            } else {
                ""
            }
        ),
        "s1c_band s1c_abandoned_outputs GO 0 STOP any with --server-parts or \
         --default-server-parts, else any is between; an output abandoned in any index-on run \
         counts"
            .to_string(),
        "s1c_band s1c_not_built_outputs GO 0, any is between, no STOP; an output not built in \
         any index-on run counts"
            .to_string(),
        if scatter_route {
            "s1c_band route GO every output on --expect-route single, two-level or scatter, any \
             other is between, no STOP; --expect-route any (the default) is not gated and the \
             outputs and rows are reported by route"
                .to_string()
        } else {
            "s1c_band route GO every output on --expect-route single or two-level, any other is \
             between, --expect-route any (the default) is between, no STOP"
                .to_string()
        },
        "s1c_band w2 GO with --level2-workers or on --default-server-parts (W2 derived on \
         the server grant, or --range-workers), between otherwise (W2 derived on the census \
         host), no STOP"
            .to_string(),
        format!(
            "s1c_band order s1c_order_out_of_hour_rows s1c_order_fallback_rows GO each <= \
             {S1C_ORDER_MAX_PER_MILLE} per mille of every output's rows, above is between, no STOP"
        ),
        if scatter_route {
            "s1c_band cell GO with --cell S1 and --expect-rows, between otherwise, no STOP"
                .to_string()
        } else {
            "s1c_band cell GO with --cell, between without it, no STOP".to_string()
        },
        "s1c_band s1c_evicted_terms s1c_filter_refusals s1c_peak_staged_bytes reported, no band"
            .to_string(),
    ];
    if parts == S1cPartsKind::DefaultServer {
        v.push(
            "s1c_band part_closing GO probe_closed_parts 0 on every output (each published \
             part closed on the memory target or at the end of its range or input), STOP \
             otherwise or with no output"
                .to_string(),
        );
    }
    if scatter_route {
        v.push(
            "s1c_band s1c_scatter_outputs GO >= 1, 0 is between (no output took the scatter \
             route), no STOP"
                .to_string(),
        );
        v.push(
            "s1c_band s1c_single_outputs s1c_two_level_outputs s1c_scatter_rows \
             s1c_two_level_rows s1c_single_rows reported, no band"
                .to_string(),
        );
        v.push(
            "s1c_band s1c_ci_share s1c_build_cpu_us_per_row (pooled over every route) and each \
             route's index_bytes live_bytes cpu_outputs, with the two-level and single ci_share \
             and build_cpu_us_per_row, reported, no band"
                .to_string(),
        );
    }
    v
}

fn decision_name(d: Decision) -> &'static str {
    match d {
        Decision::Go => "GO",
        Decision::Experimental => "EXPERIMENTAL",
        Decision::Stop => "STOP",
    }
}

fn shown(v: f64) -> String {
    if v.fract() == 0.0 && v.abs() < 1e15 {
        format!("{}", v as i64)
    } else {
        format!("{v:.6}")
    }
}

/// What a cell is decided against, beside its figures.
#[derive(Clone, Debug)]
pub struct S1cGates<'a> {
    pub expect_rows: &'a [ExpectRows],
    pub expect_indexed: &'a [ExpectIndexed],
    pub budget_bytes: u64,
    /// The cell's part geometry: an abandoned output is STOP on both server
    /// geometries, and the default-server one gates [`Self::part_closings`].
    pub parts: S1cPartsKind,
    /// [`S1cCell::part_closings`]; read only on the default-server geometry.
    pub part_closings: Vec<S1cPartClosing>,
    /// `--repeat`: the CPU row decides only at [`S1C_CPU_MIN_REPEAT`] or more.
    pub repeat: usize,
    /// `--cell`; `None` when the expectations came from the other flags.
    pub cell: Option<S1cCellName>,
    pub expect_route: ExpectRoute,
    /// [`S1cCell::route_mismatches`] for `expect_route`.
    pub route_mismatches: Vec<String>,
    /// `--level2-workers`: `None` when each two-level output's `W2` was
    /// derived, on the server grant on the default-server geometry and on
    /// the census host on the others.
    pub level2_workers: Option<usize>,
    /// [`S1cGeometry::range_worker_pin`]: the `w2` row then names the pin, not
    /// a production `W2`.
    pub range_workers: Option<RangeWorkersPin>,
    /// [`S1cCell::order_offenders`].
    pub order_offenders: Vec<String>,
    /// [`S1cCell::not_built`].
    pub not_built: Vec<String>,
    /// [`S1cGeometry::scatter_route`]: the cell gates `s1c_scatter_outputs`,
    /// and its route row only with a route expected.
    pub scatter_route: bool,
    /// [`S1cCell::mixed_route_pairs`].
    pub mixed_route_pairs: Vec<String>,
    /// [`S1cCell::mixed_worker_pairs`].
    pub mixed_worker_pairs: Vec<String>,
}

/// The figures the `ci_share` and `cpu` rows decide on. With the scatter
/// route on, the scatter outputs' own: outputs on another route would
/// otherwise dilute the scatter builder's share and CPU, and the pooled
/// figures are reported only.
fn decided_figures(scatter_route: bool) -> (&'static str, &'static str) {
    if scatter_route {
        ("s1c_scatter_ci_share", "s1c_scatter_build_cpu_us_per_row")
    } else {
        ("s1c_ci_share", "s1c_build_cpu_us_per_row")
    }
}

/// One `ci_decide s1c.<row>` line per gated row, then the cell's decision:
/// GO only when every gated row is GO, STOP when any is STOP, EXPERIMENTAL
/// otherwise; `None` when a gated figure is missing. A noisy CPU figure, or
/// one taken over fewer than [`S1C_CPU_MIN_REPEAT`] repeats, is neither GO
/// nor STOP. A cell without a pinned `W2`, without a checked route
/// (`--expect-route any`), with an output whose input order is in doubt
/// ([`S1cCell::order_offenders`]), or with an output whose builder reported
/// NotBuilt in any index-on run ([`S1cCell::not_built`]) is EXPERIMENTAL at
/// best. With the scatter route on the routes are what the cell measures, so
/// `--expect-route any` prints no route row, the `ci_share` and `cpu` rows
/// decide on the scatter outputs alone ([`decided_figures`]), and the cell is
/// EXPERIMENTAL at best when no output took the route, when an output's
/// index-on and index-off runs took different routes
/// ([`S1cCell::mixed_route_pairs`]) or ran different range worker counts
/// ([`S1cCell::mixed_worker_pairs`]), and, for S1, without the operator's
/// `--expect-rows`.
pub fn s1c_decide(figures: &[Figure], gates: &S1cGates<'_>) -> (Vec<String>, Option<Decision>) {
    let mut lines = Vec::new();
    let mut decisions: Vec<Option<Decision>> = Vec::new();
    let mut row = |row: &str, name: &str, bands: &str, decide: &dyn Fn(f64) -> Decision| {
        let mut hits = figures.iter().filter(|f| f.name == name);
        match (hits.next(), hits.next()) {
            (Some(f), None) if f.noisy => {
                lines.push(format!(
                    "ci_decide s1c.{row} EXPERIMENTAL {name} is noisy ({bands})"
                ));
                decisions.push(Some(Decision::Experimental));
            }
            (Some(Figure { value: Some(v), .. }), None) => {
                let d = decide(*v);
                lines.push(format!(
                    "ci_decide s1c.{row} {} {name}={} ({bands})",
                    decision_name(d),
                    shown(*v)
                ));
                decisions.push(Some(d));
            }
            (Some(_), None) if s1c_route_empty(figures, name) => {
                lines.push(format!(
                    "ci_decide s1c.{row} EXPERIMENTAL {name}=none (no output to take it over; \
                     {bands})"
                ));
                decisions.push(Some(Decision::Experimental));
            }
            _ => {
                lines.push(format!(
                    "ci_decide s1c.{row} missing: {name} absent or repeated"
                ));
                decisions.push(None);
            }
        }
    };
    row(
        "exactness",
        "s1c_exactness_mismatches",
        "GO 0, STOP any",
        &|v| {
            if v == 0.0 {
                Decision::Go
            } else {
                Decision::Stop
            }
        },
    );
    for e in gates.expect_rows {
        let expected = e.rows as f64;
        row(
            &format!("expect_rows.{}", e.token),
            &format!("s1c_expect_rows.{}", e.token),
            &format!("GO = {}, STOP any difference", e.rows),
            &move |v| {
                if v == expected {
                    Decision::Go
                } else {
                    Decision::Stop
                }
            },
        );
    }
    for e in gates.expect_indexed {
        let want = e.outputs as f64;
        row(
            &format!("outputs_indexed.{}", e.token),
            &format!("s1c_{}_outputs_indexed", e.token),
            &format!("GO >= {}, fewer is between, no STOP", e.outputs),
            &move |v| {
                if v >= want {
                    Decision::Go
                } else {
                    Decision::Experimental
                }
            },
        );
    }
    let (ci_share, build_cpu) = decided_figures(gates.scatter_route);
    row(
        "ci_share",
        ci_share,
        &format!("GO <= {S1C_GO_SHARE}, STOP > {S1C_STOP_SHARE}"),
        &|v| decide_band(v, S1C_GO_SHARE, S1C_STOP_SHARE),
    );
    let budget = gates.budget_bytes as f64;
    row(
        "tracked_peak",
        "s1c_tracked_peak_max",
        &format!("GO <= {0}, STOP > {0}", gates.budget_bytes),
        &move |v| decide_band(v, budget, budget),
    );
    let mut unpaired = Vec::new();
    if !gates.mixed_route_pairs.is_empty() {
        unpaired.push(format!(
            "runs off their output's route in {}",
            gates.mixed_route_pairs.join(",")
        ));
    }
    if !gates.mixed_worker_pairs.is_empty() {
        unpaired.push(format!(
            "index-on and index-off runs on different range worker counts in {}",
            gates.mixed_worker_pairs.join(",")
        ));
    }
    let decided = gates.repeat >= S1C_CPU_MIN_REPEAT && unpaired.is_empty();
    let cpu_bands = if decided {
        format!("GO <= {S1C_GO_CPU_US_PER_ROW}, STOP > {S1C_STOP_CPU_US_PER_ROW}")
    } else if !unpaired.is_empty() {
        format!(
            "reported, not decided: {}; GO <= {S1C_GO_CPU_US_PER_ROW}, STOP > \
             {S1C_STOP_CPU_US_PER_ROW}",
            unpaired.join(", ")
        )
    } else {
        format!(
            "repeat {} < {S1C_CPU_MIN_REPEAT}: reported, not decided; GO <= \
             {S1C_GO_CPU_US_PER_ROW}, STOP > {S1C_STOP_CPU_US_PER_ROW}",
            gates.repeat
        )
    };
    row("cpu", build_cpu, &cpu_bands, &move |v| {
        if decided {
            decide_band(v, S1C_GO_CPU_US_PER_ROW, S1C_STOP_CPU_US_PER_ROW)
        } else {
            Decision::Experimental
        }
    });
    let abandoned_is_stop = gates.parts.abandoned_is_stop();
    row(
        "abandoned",
        "s1c_abandoned_outputs",
        if abandoned_is_stop {
            "GO 0, STOP any (server parts)"
        } else {
            "GO 0, any is between (CLI parts)"
        },
        &move |v| {
            if v == 0.0 {
                Decision::Go
            } else if abandoned_is_stop {
                Decision::Stop
            } else {
                Decision::Experimental
            }
        },
    );
    if gates.scatter_route {
        row(
            "scatter_outputs",
            "s1c_scatter_outputs",
            "GO >= 1, 0 is between: no output took the scatter route, no STOP",
            &|v| {
                if v >= 1.0 {
                    Decision::Go
                } else {
                    Decision::Experimental
                }
            },
        );
    }
    if gates.parts == S1cPartsKind::DefaultServer {
        let (line, d) = part_closing_row(&gates.part_closings);
        lines.push(line);
        decisions.push(Some(d));
    }
    let mut hits = figures.iter().filter(|f| f.name == "s1c_not_built_outputs");
    match (hits.next(), hits.next()) {
        (Some(Figure { value: Some(v), .. }), None) => {
            let d = if *v == 0.0 && gates.not_built.is_empty() {
                Decision::Go
            } else {
                Decision::Experimental
            };
            let listed = if gates.not_built.is_empty() {
                String::new()
            } else {
                format!("; not built: {}", gates.not_built.join(","))
            };
            lines.push(format!(
                "ci_decide s1c.not_built {} s1c_not_built_outputs={} (GO 0, any is \
                 between{listed})",
                decision_name(d),
                shown(*v),
            ));
            decisions.push(Some(d));
        }
        _ => {
            lines.push(
                "ci_decide s1c.not_built missing: s1c_not_built_outputs absent or repeated"
                    .to_string(),
            );
            decisions.push(None);
        }
    }
    let order: Vec<Option<f64>> = ["s1c_order_out_of_hour_rows", "s1c_order_fallback_rows"]
        .iter()
        .map(|name| {
            let mut hits = figures.iter().filter(|f| f.name == *name);
            match (hits.next(), hits.next()) {
                (Some(Figure { value: Some(v), .. }), None) => Some(*v),
                _ => None,
            }
        })
        .collect();
    let order_bands = format!(
        "GO each <= {S1C_ORDER_MAX_PER_MILLE} per mille of every output's rows, above is \
         between, no STOP"
    );
    match order.as_slice() {
        [Some(out_of_hour), Some(fallback)] => {
            let n = gates.order_offenders.len();
            let d = if n == 0 {
                Decision::Go
            } else {
                Decision::Experimental
            };
            let listed = if n == 0 {
                String::new()
            } else {
                format!(
                    "; inputs cut by event time, not ingest order, in: {}",
                    gates.order_offenders.join(",")
                )
            };
            lines.push(format!(
                "ci_decide s1c.order {} s1c_order_out_of_hour_rows={} \
                 s1c_order_fallback_rows={} ({order_bands}{listed})",
                decision_name(d),
                shown(*out_of_hour),
                shown(*fallback),
            ));
            decisions.push(Some(d));
        }
        _ => {
            lines.push(
                "ci_decide s1c.order missing: s1c_order_out_of_hour_rows or \
                 s1c_order_fallback_rows absent or repeated"
                    .to_string(),
            );
            decisions.push(None);
        }
    }
    match (gates.range_workers, gates.level2_workers) {
        (Some(pin), _) => {
            lines.push(format!(
                "ci_decide s1c.w2 GO range_workers={} w2_source={} (no production W2 was given: \
                 a two-level output's W2 is the --range-workers count, or with max the \
                 compactor's derivation on the unloaded core share {})",
                pin.workers, pin.source, pin.unloaded_core_share
            ));
            decisions.push(Some(Decision::Go));
        }
        (None, Some(w)) => {
            lines.push(format!(
                "ci_decide s1c.w2 GO level2_workers={w} w2_source=flag"
            ));
            decisions.push(Some(Decision::Go));
        }
        (None, None) if gates.parts == S1cPartsKind::DefaultServer => {
            lines.push(
                "ci_decide s1c.w2 GO w2_source=derived_from_server_grant (each two-level \
                 output's W2 derived by the compactor on its server grant's ceiling and core \
                 share)"
                    .to_string(),
            );
            decisions.push(Some(Decision::Go));
        }
        (None, None) => {
            lines.push(
                "ci_decide s1c.w2 EXPERIMENTAL w2_source=derived_on_census_host \
                 (--level2-workers not given: a two-level output's W2 is not the production \
                 value)"
                    .to_string(),
            );
            decisions.push(Some(Decision::Experimental));
        }
    }
    if gates.expect_route == ExpectRoute::Any && gates.scatter_route {
        // Reported by route, not gated.
    } else if gates.expect_route == ExpectRoute::Any {
        lines.push(
            "ci_decide s1c.route EXPERIMENTAL expect_route=any (--expect-route single or \
             two-level not given: the route was not checked)"
                .to_string(),
        );
        decisions.push(Some(Decision::Experimental));
    } else {
        let n = gates.route_mismatches.len();
        let d = if n == 0 {
            Decision::Go
        } else {
            Decision::Experimental
        };
        let listed = if n == 0 {
            String::new()
        } else {
            format!("; outputs off it: {}", gates.route_mismatches.join(","))
        };
        lines.push(format!(
            "ci_decide s1c.route {} s1c_route_mismatches={n} (expected {}, any other is \
             between{listed})",
            decision_name(d),
            gates.expect_route.name()
        ));
        decisions.push(Some(d));
    }
    match gates.cell {
        Some(S1cCellName::S1) if gates.expect_rows.is_empty() => {
            lines.push(
                "ci_decide s1c.cell EXPERIMENTAL cell=S1 (no --expect-rows: the operator's \
                 registered totals were not given)"
                    .to_string(),
            );
            decisions.push(Some(Decision::Experimental));
        }
        Some(S1cCellName::S1) => {
            lines.push(
                "ci_decide s1c.cell GO cell=S1 (the operator's registered --expect-rows \
                 totals applied)"
                    .to_string(),
            );
            decisions.push(Some(Decision::Go));
        }
        Some(c) => {
            lines.push(format!(
                "ci_decide s1c.cell GO cell={c:?} (the ADR's registered expectations applied)"
            ));
            decisions.push(Some(Decision::Go));
        }
        None => {
            lines.push(
                "ci_decide s1c.cell EXPERIMENTAL cell=none (no --cell: the ADR's registered \
                 expectations were not applied)"
                    .to_string(),
            );
            decisions.push(Some(Decision::Experimental));
        }
    }
    let cell = if decisions.iter().any(Option::is_none) {
        None
    } else if decisions.contains(&Some(Decision::Stop)) {
        Some(Decision::Stop)
    } else if decisions.iter().all(|d| *d == Some(Decision::Go)) {
        Some(Decision::Go)
    } else {
        Some(Decision::Experimental)
    };
    lines.push(match cell {
        Some(d) => format!("s1c_decide {}", decision_name(d)),
        None => "s1c_decide missing: a gated figure is absent or repeated".to_string(),
    });
    (lines, cell)
}

/// The default-server geometry's `ci_decide s1c.part_closing` line: GO when
/// at least one output ran and no published part of any output closed on a
/// stored-target probe; STOP otherwise. The line lists how each output's
/// published parts closed, and the probes run and ranges, which it does not
/// gate.
pub fn part_closing_row(closings: &[S1cPartClosing]) -> (String, Decision) {
    let sum = |f: fn(&S1cPartClosing) -> u64| closings.iter().map(f).sum::<u64>();
    let parts = sum(|c| c.parts);
    let memory = sum(|c| c.memory_closed_parts);
    let probe = sum(|c| c.probe_closed_parts);
    let end = sum(|c| c.end_closed_parts);
    let probes = sum(|c| c.probes_run);
    let outputs = closings.len() as u64;
    let d = if !closings.is_empty() && closings.iter().all(S1cPartClosing::default_server_shaped) {
        Decision::Go
    } else {
        Decision::Stop
    };
    let listed: Vec<String> = closings.iter().map(S1cPartClosing::label).collect();
    let line = format!(
        "ci_decide s1c.part_closing {} probe_closed_parts={probe} memory_closed_parts={memory} \
         end_closed_parts={end} parts={parts} outputs={outputs} probes_run={probes} (GO \
         probe_closed_parts 0 on every output, STOP otherwise or with no output; by output: {})",
        decision_name(d),
        if listed.is_empty() {
            "none".to_string()
        } else {
            listed.join(",")
        }
    );
    (line, d)
}

/// Runs S1c over `outputs`, each `(output, its served objects)`, fetching
/// each object with `get` one at a time, twice (once per seeding pass); one
/// output's stores are dropped before the next output starts. Prints one
/// progress line per output on stderr; the `s1c_output` lines are the
/// caller's to print.
pub async fn run_cell<F, Fut>(
    tenant: TenantHash,
    outputs: &[(OutputKey, Vec<S1cSource>)],
    live_bytes: u64,
    geometry: &S1cGeometry,
    tokens: &[String],
    repeat: usize,
    mut get: F,
) -> Result<S1cCell, S1cError>
where
    F: FnMut(String) -> Fut,
    Fut: std::future::Future<Output = Result<Bytes, String>>,
{
    let mut done = Vec::with_capacity(outputs.len());
    for (n, (key, objects)) in outputs.iter().enumerate() {
        let mut seed = S1cSeed::new(tenant, *key, geometry);
        for src in objects {
            let data = get(src.key.clone()).await?;
            seed.scan_object(&src.key, &data, &src.declared)?;
        }
        seed.plan()?;
        for src in objects {
            let data = get(src.key.clone()).await?;
            seed.add_object(&src.key, &data).await?;
        }
        let seeded = seed.finish().await?;
        let out = run_output(&seeded, geometry, tokens, repeat).await?;
        eprintln!(
            "s1c_progress output={}/{} shard={} hour={} route={}",
            n + 1,
            outputs.len(),
            key.shard,
            key.ingest_hour_bucket,
            out.route.name()
        );
        done.push(out);
    }
    Ok(S1cCell {
        geometry: geometry.clone(),
        live_bytes,
        outputs: done,
    })
}

/// A store's objects by key, for [`run_cell`] over a store.
pub fn store_getter(
    store: Arc<dyn ObjectStoreBackend>,
) -> impl FnMut(
    String,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Bytes, String>> + Send>> {
    move |key: String| {
        let store = Arc::clone(&store);
        Box::pin(async move {
            store
                .get(&key, GetRange::Full)
                .await
                .map(|g| g.data)
                .map_err(|e| format!("get {key}: {e}"))
        })
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use ravel_codec::count_index::AbandonCause;

    use super::*;

    fn gates(repeat: usize) -> S1cGates<'static> {
        S1cGates {
            expect_rows: &[],
            expect_indexed: &[],
            budget_bytes: 160 << 20,
            parts: S1cPartsKind::Server,
            part_closings: Vec::new(),
            repeat,
            cell: Some(S1cCellName::C2),
            expect_route: ExpectRoute::Single,
            route_mismatches: Vec::new(),
            level2_workers: Some(4),
            range_workers: None,
            order_offenders: Vec::new(),
            not_built: Vec::new(),
            scatter_route: false,
            mixed_route_pairs: Vec::new(),
            mixed_worker_pairs: Vec::new(),
        }
    }

    fn zero_figures(cpu: f64, noisy: bool) -> Vec<Figure> {
        s1c_figure_names(&[], &[], false)
            .iter()
            .map(|n| {
                let is_cpu = n == "s1c_build_cpu_us_per_row";
                Figure {
                    name: n.clone(),
                    value: Some(if is_cpu { cpu } else { 0.0 }),
                    noisy: is_cpu && noisy,
                }
            })
            .collect()
    }

    /// The CPU figure is the median of each repeat's index-on minus index-off
    /// CPU, per row: without the subtraction it would read 3.0 µs/row here.
    #[test]
    fn build_cpu_subtracts_the_index_off_compaction() {
        let on = [3.0, 3.2, 2.9];
        let off = [2.0, 2.1, 2.0];
        let v = build_cpu_us_per_row(&on, &off, 1_000_000).unwrap();
        assert!((v - 1.0).abs() < 1e-9, "{v}");
        assert_eq!(build_cpu_us_per_row(&on, &off[..2], 1_000_000), None);
        assert_eq!(build_cpu_us_per_row(&on, &off, 0), None);
    }

    /// A negative CPU figure is noisy: its row and the cell are between,
    /// neither GO nor STOP.
    #[test]
    fn a_noisy_cpu_row_is_between() {
        let figs = zero_figures(-0.5, true);
        let (lines, d) = s1c_decide(&figs, &gates(5));
        assert_eq!(d, Some(Decision::Experimental), "{lines:#?}");
        assert!(lines.iter().any(|l| {
            l.starts_with("ci_decide s1c.cpu EXPERIMENTAL s1c_build_cpu_us_per_row is noisy")
        }));
    }

    /// Under 5 repeats the CPU row reports its value but decides neither GO
    /// nor STOP, whatever the value; at 5 it decides.
    #[test]
    fn the_cpu_row_decides_only_at_five_repeats() {
        for (cpu, at_five) in [(1.0, Decision::Go), (9.0, Decision::Stop)] {
            let figs = zero_figures(cpu, false);
            let (lines, d) = s1c_decide(&figs, &gates(4));
            assert_eq!(d, Some(Decision::Experimental), "{lines:#?}");
            assert!(
                lines.iter().any(|l| l.starts_with(&format!(
                    "ci_decide s1c.cpu EXPERIMENTAL s1c_build_cpu_us_per_row={} (repeat 4 < 5",
                    shown(cpu)
                ))),
                "{lines:#?}"
            );
            let (lines, d) = s1c_decide(&figs, &gates(5));
            assert_eq!(d, Some(at_five), "{lines:#?}");
        }
    }

    /// Without --cell the cell row is between, so no run decides GO without
    /// the ADR's expectations.
    #[test]
    fn no_cell_cannot_go() {
        let figs = zero_figures(1.0, false);
        let mut g = gates(5);
        assert_eq!(s1c_decide(&figs, &g).1, Some(Decision::Go));
        g.cell = None;
        let (lines, d) = s1c_decide(&figs, &g);
        assert_eq!(d, Some(Decision::Experimental), "{lines:#?}");
        assert!(
            lines.contains(
                &"ci_decide s1c.cell EXPERIMENTAL cell=none (no --cell: the ADR's registered \
              expectations were not applied)"
                    .to_string()
            )
        );
    }

    /// Without --level2-workers the w2 row is between, so a cell whose
    /// two-level outputs ran with a W2 derived on the census host cannot go;
    /// pinned, the same figures go.
    #[test]
    fn no_pinned_w2_cannot_go() {
        let figs = zero_figures(1.0, false);
        let mut g = gates(5);
        let (lines, d) = s1c_decide(&figs, &g);
        assert_eq!(d, Some(Decision::Go), "{lines:#?}");
        assert!(
            lines.contains(&"ci_decide s1c.w2 GO level2_workers=4 w2_source=flag".to_string()),
            "{lines:#?}"
        );
        g.level2_workers = None;
        let (lines, d) = s1c_decide(&figs, &g);
        assert_eq!(d, Some(Decision::Experimental), "{lines:#?}");
        assert!(
            lines.contains(
                &"ci_decide s1c.w2 EXPERIMENTAL w2_source=derived_on_census_host \
                  (--level2-workers not given: a two-level output's W2 is not the production \
                  value)"
                    .to_string()
            ),
            "{lines:#?}"
        );
    }

    /// A cell where every output reported NotBuilt indexed nothing, so the
    /// not_built row is between and lists each output with its reason, and
    /// the cell cannot go however clean every other row reads.
    #[test]
    fn all_not_built_cannot_go() {
        let mut a = out_with(1, 0, 1);
        a.result = S1cResult::NotBuilt {
            reason: "share_too_small".into(),
        };
        let mut b = out_with(1, 0, 1);
        b.output.ingest_hour_bucket = 2;
        b.result = S1cResult::NotBuilt {
            reason: "signal_not_logs".into(),
        };
        let cell = S1cCell {
            geometry: S1cGeometry::production(false, None, PathBuf::from("/nonexistent"), None),
            live_bytes: 1,
            outputs: vec![a, b],
        };
        let not_built =
            crate::token_census::figure(&s1c_figures(&cell, &[], &[]), "s1c_not_built_outputs");
        assert_eq!(not_built, Some(2.0));
        let mut figs = zero_figures(1.0, false);
        let mut g = gates(5);
        let (lines, d) = s1c_decide(&figs, &g);
        assert_eq!(d, Some(Decision::Go), "{lines:#?}");
        assert!(
            lines.contains(
                &"ci_decide s1c.not_built GO s1c_not_built_outputs=0 (GO 0, any is between)"
                    .to_string()
            ),
            "{lines:#?}"
        );
        for f in &mut figs {
            if f.name == "s1c_not_built_outputs" {
                f.value = not_built;
            }
        }
        g.not_built = cell.not_built();
        let (lines, d) = s1c_decide(&figs, &g);
        assert_eq!(d, Some(Decision::Experimental), "{lines:#?}");
        assert!(
            lines.contains(
                &"ci_decide s1c.not_built EXPERIMENTAL s1c_not_built_outputs=2 (GO 0, any is \
                  between; not built: 0/1=share_too_small,0/2=signal_not_logs)"
                    .to_string()
            ),
            "{lines:#?}"
        );
    }

    /// --expect-route any checks no route: the route row is between, so the
    /// cell cannot go; single or two-level with every output on it goes.
    #[test]
    fn route_any_cannot_go() {
        let figs = zero_figures(1.0, false);
        let mut g = gates(5);
        for expect in [ExpectRoute::Single, ExpectRoute::TwoLevel] {
            g.expect_route = expect;
            assert_eq!(s1c_decide(&figs, &g).1, Some(Decision::Go), "{expect:?}");
        }
        g.expect_route = ExpectRoute::Any;
        let (lines, d) = s1c_decide(&figs, &g);
        assert_eq!(d, Some(Decision::Experimental), "{lines:#?}");
        assert!(
            lines.contains(
                &"ci_decide s1c.route EXPERIMENTAL expect_route=any (--expect-route single or \
                  two-level not given: the route was not checked)"
                    .to_string()
            ),
            "{lines:#?}"
        );
    }

    /// The order band is per output: one row in a thousand goes, two do not,
    /// whatever the other outputs hold; an offender makes the cell between,
    /// never STOP.
    #[test]
    fn order_band_is_one_per_mille_of_each_output() {
        assert!(order_within(0, 0));
        assert!(order_within(1, 1_000));
        assert!(!order_within(2, 1_000));
        assert!(!order_within(1, 999));
        let mut a = out_with(1, 0, 1);
        a.rows = 1_000;
        a.out_of_hour_rows = 1;
        let mut b = out_with(1, 0, 1);
        b.rows = 1_000;
        b.ts_fallback_rows = 1;
        let mut cell = S1cCell {
            geometry: S1cGeometry::production(false, None, PathBuf::from("/nonexistent"), None),
            live_bytes: 1,
            outputs: vec![a, b],
        };
        assert!(cell.order_offenders().is_empty());
        cell.outputs[1].ts_fallback_rows = 2;
        assert_eq!(cell.order_offenders(), vec!["0/1=0:2/1000".to_string()]);
        let mut figs = zero_figures(1.0, false);
        for f in &mut figs {
            if f.name == "s1c_order_fallback_rows" {
                f.value = Some(3.0);
            }
        }
        let mut g = gates(5);
        g.order_offenders = cell.order_offenders();
        let (lines, d) = s1c_decide(&figs, &g);
        assert_eq!(d, Some(Decision::Experimental), "{lines:#?}");
        assert!(
            lines.contains(
                &"ci_decide s1c.order EXPERIMENTAL s1c_order_out_of_hour_rows=0 \
                  s1c_order_fallback_rows=3 (GO each <= 1 per mille of every output's rows, \
                  above is between, no STOP; inputs cut by event time, not ingest order, in: \
                  0/1=0:2/1000)"
                    .to_string()
            ),
            "{lines:#?}"
        );
    }

    /// An output off --expect-route makes the cell between, never STOP, and
    /// the line lists it.
    #[test]
    fn a_route_mismatch_is_between_and_listed() {
        let figs = zero_figures(1.0, false);
        let mut g = gates(5);
        g.expect_route = ExpectRoute::TwoLevel;
        g.route_mismatches = vec!["0/495000=single".to_string()];
        let (lines, d) = s1c_decide(&figs, &g);
        assert_eq!(d, Some(Decision::Experimental), "{lines:#?}");
        assert!(lines.contains(
            &"ci_decide s1c.route EXPERIMENTAL s1c_route_mismatches=1 (expected two-level, any \
              other is between; outputs off it: 0/495000=single)"
                .to_string()
        ));
        g.route_mismatches.clear();
        assert_eq!(s1c_decide(&figs, &g).1, Some(Decision::Go));
    }

    /// --cell presets the registered totals, indexed outputs and part
    /// geometry of each cell.
    #[test]
    fn cell_presets_carry_the_adr_rows() {
        let a = parse_cell("a").unwrap();
        assert_eq!(
            a.expect_rows,
            vec![
                ExpectRows {
                    token: "error".into(),
                    rows: 93_638_388
                },
                ExpectRows {
                    token: "payment".into(),
                    rows: 2_066_686
                },
            ]
        );
        assert_eq!(
            a.expect_indexed,
            vec![ExpectIndexed {
                token: "error".into(),
                outputs: 5
            }]
        );
        assert_eq!(a.parts, S1cPartsKind::Cli);
        let a2 = parse_cell("A2").unwrap();
        assert_eq!(a2.expect_rows, a.expect_rows);
        assert_eq!(a2.expect_indexed[0].outputs, 8);
        assert_eq!(a2.parts, S1cPartsKind::Server);
        let a3 = parse_cell("a3").unwrap();
        assert_eq!(a3.cell, S1cCellName::A3);
        assert_eq!(a3.expect_rows, a2.expect_rows);
        assert_eq!(a3.expect_indexed, a2.expect_indexed);
        assert_eq!(a3.parts, S1cPartsKind::DefaultServer);
        for (name, parts) in [
            ("C1", S1cPartsKind::Cli),
            ("C2", S1cPartsKind::Server),
            ("C3", S1cPartsKind::DefaultServer),
            ("D1", S1cPartsKind::Cli),
            ("D2", S1cPartsKind::Server),
            ("D3", S1cPartsKind::DefaultServer),
        ] {
            let p = parse_cell(name).unwrap();
            assert_eq!(p.parts, parts, "{name}");
            assert!(p.expect_rows.is_empty() && p.expect_indexed.is_empty());
        }
        for name in ["A", "A2", "A3", "C1", "C2", "C3", "D1", "D2", "D3"] {
            assert!(!parse_cell(name).unwrap().scatter_route, "{name}");
        }
        let s1 = parse_cell("s1").unwrap();
        assert_eq!(s1.cell, S1cCellName::S1);
        assert_eq!(s1.parts, S1cPartsKind::DefaultServer);
        assert!(s1.scatter_route);
        assert!(s1.expect_rows.is_empty() && s1.expect_indexed.is_empty());
        assert!(parse_cell("B").is_err());
    }

    fn out_with(parts: u64, memory: u64, probe: u64) -> S1cOutput {
        S1cOutput {
            output: OutputKey {
                shard: 0,
                ingest_hour_bucket: 1,
            },
            source_objects: 0,
            live_bytes: 0,
            inputs: 0,
            input_rows_max: 0,
            ts_fallback_rows: 0,
            out_of_hour_rows: 0,
            input_settings: String::new(),
            rows: 0,
            blocks: 0,
            part_blocks: Vec::new(),
            parts,
            memory_closed_parts: memory,
            probe_closed_parts: probe,
            end_closed_parts: parts - memory - probe,
            probes_run: probe,
            tracker_memory_target_flushes: memory,
            ranges: 1,
            route: S1cRoute::Single,
            scatter: None,
            scatter_refused: None,
            off_route_runs: 0,
            range_workers_on: Vec::new(),
            range_workers_off: Vec::new(),
            range_workers_off_pin: None,
            encode_tasks_on: Vec::new(),
            encode_tasks_off: Vec::new(),
            level1_groups: 0,
            builders: 1,
            result: S1cResult::Indexed,
            repeat_results: Vec::new(),
            abandoned_total_blocks: None,
            indexed_terms: 0,
            passing_terms: 0,
            share_bytes: 0,
            evictions: 0,
            room_refusals: 0,
            filter_refusals: 0,
            tracked_peak_bytes: 0,
            merge_peak_bytes: 0,
            mismatches: 0,
            repeat_mismatches: 0,
            exactness_runs: 0,
            index_bytes: 0,
            peak_staged_bytes: 0,
            staged_capped_parts: 0,
            restage_share_bytes: 0,
            terms: Vec::new(),
            cpu_on_s: Vec::new(),
            cpu_off_s: Vec::new(),
            compaction_cpu_on_s: Vec::new(),
            encode_cpu_s: Vec::new(),
            builder_runs: Vec::new(),
            index_on_cpu: Vec::new(),
            grant: None,
            scatter_route: false,
            index: None,
            census_passing: Vec::new(),
        }
    }

    /// The cell's part closing names which targets closed its published
    /// parts, end-of-range parts aside.
    #[test]
    fn part_closing_names_the_targets_that_closed_parts() {
        let cell = |outputs| S1cCell {
            geometry: S1cGeometry::production(false, Some(32 << 30), std::env::temp_dir(), None),
            live_bytes: 0,
            outputs,
        };
        assert_eq!(cell(vec![out_with(7, 0, 4)]).part_closing(), "probe");
        assert_eq!(cell(vec![out_with(8, 1, 4)]).part_closing(), "mixed");
        assert_eq!(
            cell(vec![out_with(7, 4, 0)]).part_closing(),
            "memory_target"
        );
        assert_eq!(cell(vec![out_with(3, 0, 0)]).part_closing(), "end_only");
        assert_eq!(part_index_runs(&[0, 1, 2, 10, 11, 20]), 3);
        assert_eq!(part_index_runs(&[]), 0);
    }

    /// The part-closing row is GO only when no published part of any output
    /// closed on a probe, whatever the memory and end counts, the probes run
    /// or the ranges; one probe-closed part, or no output at all, is STOP.
    #[test]
    fn part_closing_row_stops_only_on_a_probe_closed_part() {
        let c = |parts, memory, probe, end, probes, ranges| S1cPartClosing {
            output: "0/1".to_string(),
            parts,
            memory_closed_parts: memory,
            probe_closed_parts: probe,
            end_closed_parts: end,
            probes_run: probes,
            ranges,
        };
        let (line, d) = part_closing_row(&[c(4, 3, 0, 1, 0, 1), c(7, 3, 0, 4, 2, 3)]);
        assert_eq!(d, Decision::Go, "{line}");
        assert!(
            line.starts_with(
                "ci_decide s1c.part_closing GO probe_closed_parts=0 memory_closed_parts=6 \
                 end_closed_parts=5 parts=11 outputs=2 probes_run=2 "
            ),
            "{line}"
        );
        assert!(
            line.ends_with(
                "by output: 0/1=parts:4,memory:3,probe:0,end:1,probes:0,ranges:1,\
                 0/1=parts:7,memory:3,probe:0,end:4,probes:2,ranges:3)"
            ),
            "{line}"
        );
        let bad = c(4, 2, 1, 1, 1, 1);
        let (line, d) = part_closing_row(&[c(4, 3, 0, 1, 0, 1), bad]);
        assert_eq!(d, Decision::Stop, "{line}");
        let (line, d) = part_closing_row(&[]);
        assert_eq!(d, Decision::Stop, "{line}");
        assert!(line.ends_with("by output: none)"), "{line}");
    }

    /// A part closes on the memory target when its records' estimates sum
    /// to it, else on a probe at the stored target's bytes, else at its
    /// range's end; the counts must agree with the merge's own.
    #[test]
    fn part_close_reads_the_target_from_the_part() {
        let r = LogRecord {
            stream_id: LogStreamId([0; 16]),
            stream_attrs: Vec::new(),
            ts_ns: 0,
            observed_ts_ns: 0,
            severity_num: 9,
            severity_text: String::new(),
            body: "x".repeat(100),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: Vec::new(),
        };
        let one = estimate_record(&r);
        let recs = vec![r.clone(), r];
        assert_eq!(part_close(&recs, 10, 2 * one, 5), PartClose::MemoryTarget);
        assert_eq!(
            part_close(&recs, 10, 2 * one + 1, 10),
            PartClose::StoredProbe
        );
        assert_eq!(part_close(&recs, 9, 2 * one + 1, 10), PartClose::End);
        let tracker = MergeMemoryTracker::new();
        tracker.note_memory_target_flush();
        tracker.note_memory_target_flush();
        let closes = PartCloses {
            memory: 1,
            probe: 0,
            end: 1,
        };
        assert!(closes.check(&tracker, true).is_ok());
        let e = closes.check(&tracker, false).unwrap_err();
        assert!(e.contains("single-level"), "{e}");
        tracker.note_stored_target_flush();
        assert!(closes.check(&tracker, true).is_err());
    }

    /// A seeded single-level output of 2,000 rows, and a geometry that cuts it
    /// into small parts.
    async fn small_output(name: &str) -> (SeededOutput, S1cGeometry) {
        const HOUR: u32 = 495_000;
        let resource = vec![("service.name".to_string(), AttrValue::Str("svc".into()))];
        let base = i64::from(HOUR) * NS_PER_HOUR;
        let tenant = TenantHash([7; 16]);
        let mut w = RlogWriter::new(
            RlogConfig::default(),
            ObjectIdentity {
                tenant_hash: tenant.0,
                shard: 0,
                writer_id: [0x51; 16],
                writer_epoch: 1,
                writer_seq: 1,
            },
        );
        for n in 0..2_000i64 {
            w.push(LogRecord {
                stream_id: ravel_types::logstream::log_stream_id(&resource, "s1c", "1", &[]),
                stream_attrs: ravel_logseg::stream_attrs_bytes(&resource, "s1c", "1", &[]),
                ts_ns: base + n * 1_000,
                observed_ts_ns: base + n * 1_000,
                severity_num: 9,
                severity_text: String::new(),
                body: format!("request r{n}"),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: Vec::new(),
            })
            .expect("push");
        }
        let dir =
            std::env::temp_dir().join(format!("ravel-s1c-unit-{}-{name}", std::process::id()));
        let mut g = S1cGeometry::production(false, Some(32 << 30), dir, Some(1));
        g.memory_target_bytes = 16 << 10;
        g.stored_target_bytes = g.memory_target_bytes;
        let key = OutputKey {
            shard: 0,
            ingest_hour_bucket: HOUR,
        };
        let src = S1cSource {
            key: "source".into(),
            declared: Vec::new(),
        };
        let bytes = Bytes::from(w.finish().expect("finish"));
        let seeded = seed_output(tenant, key, &g, &[(src, bytes)])
            .await
            .expect("seed");
        (seeded, g)
    }

    /// Every index-on run's index is compared with the census: a count wrong
    /// in the third run alone is a mismatch of the output and stops the
    /// exactness row, and a run without an index is not counted as checked.
    #[tokio::test]
    async fn exactness_is_checked_on_every_index_on_run() {
        let (seeded, g) = small_output("exact").await;
        let clean = run_output(&seeded, &g, &[], 3).await.expect("run");
        assert_eq!((clean.mismatches, clean.exactness_runs), (0, 3));
        assert!(clean.indexed_terms > 0, "{}", clean.line());

        let bad = run_output_with(&seeded, &g, &[], 3, |pass, run| {
            if pass == 2
                && let [CountIndexResult::Built(built)] = run.results.as_mut_slice()
            {
                built.terms[0].rows_total += 1;
            }
        })
        .await
        .expect("run");
        assert_eq!((bad.mismatches, bad.exactness_runs), (1, 3));
        let cell = S1cCell {
            geometry: g.clone(),
            live_bytes: seeded.source_bytes,
            outputs: vec![bad],
        };
        let (lines, d) = s1c_decide(&s1c_figures(&cell, &[], &[]), &gates(5));
        assert_eq!(d, Some(Decision::Stop), "{lines:#?}");
        assert!(
            lines[0].starts_with("ci_decide s1c.exactness STOP s1c_exactness_mismatches=1 "),
            "{lines:#?}"
        );

        let missing = run_output_with(&seeded, &g, &[], 2, |pass, run| {
            if pass == 1 {
                run.results = vec![CountIndexResult::NotBuilt { reason: "test" }];
            }
        })
        .await
        .expect("run");
        assert_eq!((missing.mismatches, missing.exactness_runs), (0, 1));
    }

    /// An output of 32,000 rows over 32 interleaved streams that the scatter
    /// route builds, and cell S1's geometry at `budget_bytes`: the
    /// default-server geometry of an 8-core, 32 GiB host with its part targets
    /// lowered, under a 16 MiB resident ceiling. `None` on a host without the
    /// three cores its grant plans.
    async fn scatter_output(name: &str, budget_bytes: u64) -> Option<(SeededOutput, S1cGeometry)> {
        const HOUR: u32 = 495_000;
        const STREAMS: u64 = 32;
        if census_cores() < 3 {
            eprintln!("skipped: the scatter geometry needs 3 cores");
            return None;
        }
        let tenant = TenantHash([7; 16]);
        let mut w = RlogWriter::new(
            RlogConfig::default(),
            ObjectIdentity {
                tenant_hash: tenant.0,
                shard: 0,
                writer_id: [0x51; 16],
                writer_epoch: 1,
                writer_seq: 1,
            },
        );
        let base = i64::from(HOUR) * NS_PER_HOUR;
        for n in (0..STREAMS).flat_map(|s| (0..1_000).map(move |k| k * STREAMS + s)) {
            let resource = vec![(
                "service.name".to_string(),
                AttrValue::Str(format!("svc{}", n % STREAMS)),
            )];
            let word = if n.is_multiple_of(3) { " error" } else { "" };
            // Hex of a hash per row, so the parts keep their stored bytes.
            let noise: String = (0..3u64)
                .map(|k| {
                    blake3::hash(&(n * 3 + k).to_le_bytes())
                        .to_hex()
                        .to_string()
                })
                .collect();
            w.push(LogRecord {
                stream_id: ravel_types::logstream::log_stream_id(&resource, "s1c", "1", &[]),
                stream_attrs: ravel_logseg::stream_attrs_bytes(&resource, "s1c", "1", &[]),
                ts_ns: base + n as i64 * 1_000,
                observed_ts_ns: base + n as i64 * 1_000,
                severity_num: 9,
                severity_text: String::new(),
                body: format!("request code{}{word}", n % 5),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: vec![("noise".to_string(), AttrValue::Str(noise))],
            })
            .expect("push");
        }
        let host = ServerHost {
            cores: 8,
            mem_total_bytes: Some(33_658_269_696),
            mem_available_bytes: Some(32_392_822_784),
            own_rss_bytes: Some(20_791_296),
            cgroup_limit_bytes: None,
            flags: Vec::new(),
        };
        let dir =
            std::env::temp_dir().join(format!("ravel-s1c-unit-{}-{name}", std::process::id()));
        let mut g = S1cGeometry::default_server(host, dir, None)
            .and_then(S1cGeometry::with_scatter_route)
            .expect("geometry");
        g.budget_bytes = budget_bytes;
        g.memory_target_bytes = 512 << 10;
        g.stored_target_bytes = g.memory_target_bytes;
        g.seed_input_rows = 1_000;
        g.overrides = S1cOverrides {
            merge_resident_ceiling_bytes: Some(16 << 20),
            geometry_floor_decoded_rows: Some(0),
            rlog_range_records: Some(4_000),
            level1_workers: Some(1),
            rlog_run_memory_target_bytes: Some(1 << 20),
        };
        let key = OutputKey {
            shard: 0,
            ingest_hour_bucket: HOUR,
        };
        let src = S1cSource {
            key: "source".into(),
            declared: Vec::new(),
        };
        let bytes = Bytes::from(w.finish().expect("finish"));
        let mut seeded = seed_output(tenant, key, &g, &[(src, bytes)])
            .await
            .expect("seed");
        // Priced as a full-hour unit, so its grant is a lone unit's.
        seeded.input_records = vec![1_000_000; 117];
        seeded.input_object_sizes = vec![60_000_000; 117];
        Some((seeded, g))
    }

    /// Cell S1 of `out` alone, its CPU pairs pinned equal, decided as
    /// `--cell S1 --repeat 5 --expect-rows error=10667` would.
    fn decide_s1(
        g: &S1cGeometry,
        seeded: &SeededOutput,
        mut out: S1cOutput,
    ) -> (Vec<String>, Option<Decision>) {
        out.cpu_on_s = vec![1.0; out.cpu_on_s.len()];
        out.cpu_off_s = out.cpu_on_s.clone();
        let cell = S1cCell {
            geometry: g.clone(),
            live_bytes: seeded.source_bytes,
            outputs: vec![out],
        };
        let expects = [ExpectRows {
            token: "error".into(),
            rows: 10_667,
        }];
        let figs = s1c_figures(&cell, &["error".to_string()], &expects);
        s1c_decide(
            &figs,
            &S1cGates {
                expect_rows: &expects,
                budget_bytes: g.budget_bytes,
                parts: S1cPartsKind::DefaultServer,
                part_closings: cell.part_closings(),
                cell: Some(S1cCellName::S1),
                expect_route: ExpectRoute::Any,
                level2_workers: None,
                order_offenders: cell.order_offenders(),
                not_built: cell.not_built(),
                scatter_route: true,
                mixed_route_pairs: cell.mixed_route_pairs(),
                mixed_worker_pairs: cell.mixed_worker_pairs(),
                ..gates(5)
            },
        )
    }

    /// The `ci_decide` lines that are not GO.
    fn not_go(lines: &[String]) -> Vec<&str> {
        lines
            .iter()
            .map(String::as_str)
            .filter(|l| l.starts_with("ci_decide ") && l.split_whitespace().nth(2) != Some("GO"))
            .collect()
    }

    /// The abandoned row reads every index-on run: an output whose first run
    /// builds its index and whose two later runs abandon theirs counts once,
    /// and stops a cell S1 that is GO when no run abandons.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_later_abandoned_run_stops_the_s1_cell() {
        let Some((seeded, g)) = scatter_output("later-abandoned", 6 << 20).await else {
            return;
        };
        let toks = ["error".to_string()];
        let clean = run_output(&seeded, &g, &toks, 1).await.expect("run");
        assert_eq!(clean.route, S1cRoute::Scatter, "{}", clean.line());
        let (lines, d) = decide_s1(&g, &seeded, clean);
        assert_eq!(d, Some(Decision::Go), "{lines:#?}");

        let out = run_output_with(&seeded, &g, &toks, 3, |pass, run| {
            if pass > 0
                && let [CountIndexResult::Built(built)] = run.results.as_mut_slice()
            {
                built.abandoned = Some(AbandonCause::StagingOverflow);
            }
        })
        .await
        .expect("run");
        let _ = std::fs::remove_dir_all(&g.scratch_dir);
        let line = out.line();
        let (lines, d) = decide_s1(&g, &seeded, out);
        assert_eq!(d, Some(Decision::Stop), "{lines:#?}");
        assert_eq!(
            not_go(&lines),
            [
                "ci_decide s1c.abandoned STOP s1c_abandoned_outputs=1 (GO 0, STOP any (server \
                 parts))"
            ]
        );
        assert!(
            line.contains(" result=indexed abandoned_runs=2 not_built_runs=0 "),
            "{line}"
        );
    }

    /// The not_built row reads every index-on run: an output whose first run
    /// builds its index and whose later runs build none counts once, is listed
    /// with its reason, and keeps cell S1 from going.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_later_not_built_run_keeps_the_s1_cell_from_going() {
        let Some((seeded, g)) = scatter_output("later-not-built", 6 << 20).await else {
            return;
        };
        let toks = ["error".to_string()];
        let out = run_output_with(&seeded, &g, &toks, 3, |pass, run| {
            if pass > 0 {
                run.results = vec![CountIndexResult::NotBuilt { reason: "test" }];
            }
        })
        .await
        .expect("run");
        let _ = std::fs::remove_dir_all(&g.scratch_dir);
        let line = out.line();
        let (lines, d) = decide_s1(&g, &seeded, out);
        assert_eq!(d, Some(Decision::Experimental), "{lines:#?}");
        assert_eq!(
            not_go(&lines),
            [
                "ci_decide s1c.not_built EXPERIMENTAL s1c_not_built_outputs=1 (GO 0, any is \
                 between; not built: 0/495000=test)"
            ]
        );
        assert!(
            line.contains(" result=indexed abandoned_runs=0 not_built_runs=2 "),
            "{line}"
        );
    }

    /// The index-off runs take the range worker count the first index-on run
    /// started, not the one the route's sizing gives. At this budget the
    /// sizing gives an index-on run two workers; each index-on run is made to
    /// read three, and the index-off runs then run three, so no pair is lost.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_index_off_pin_is_the_count_the_index_on_run_started() {
        // Two workers' equal shares of the budget also divide by three.
        let Some((seeded, g)) = scatter_output("observed-pin", (13 << 20) + 2).await else {
            return;
        };
        let mut started = Vec::new();
        let out = run_output_with(&seeded, &g, &[], 2, |_, run| {
            started.push(run.range_workers());
            run.tracker
                .absorb_level2_workers(&[MergeMemoryTracker::new()]);
        })
        .await
        .expect("run");
        let _ = std::fs::remove_dir_all(&g.scratch_dir);
        let line = out.line();
        assert_eq!(started, [2, 2], "{line}");
        assert_eq!(out.range_workers_on, [3, 3], "{line}");
        assert_eq!(out.range_workers_off_pin, Some(3), "{line}");
        assert_eq!(out.range_workers_off, [3, 3], "{line}");
        assert!(out.cpu_paired(), "{line}");
    }

    /// A later run whose parts are not the first run's is compared with a
    /// census of its own parts; one with the same parts, with the first's.
    #[tokio::test]
    async fn a_later_run_with_other_parts_gets_its_own_census() {
        let (seeded, g) = small_output("other-parts").await;
        let mut first = run_output(&seeded, &g, &[], 1).await.expect("run");
        let run = compact_once(&seeded, &g, true, None).await.expect("run");
        let (_, parts) = covered_objects(&run.store, &seeded).await.expect("parts");
        assert!(parts.len() > 1);
        // The first run's census emptied: only a census of its own parts
        // still finds the run exact.
        first.census_passing.clear();
        let own = later_run_mismatches(&run, &seeded, &[], &first).await;
        assert_eq!(own, Ok(Some(0)));
        let reused = later_run_mismatches(&run, &seeded, &parts, &first).await;
        assert_eq!(reused, Ok(Some(first.indexed_terms)));
    }

    /// A builder run whose builders report another summed share than its
    /// worker count gives is refused: the count is then not the number that
    /// started.
    #[test]
    fn a_builder_run_is_refused_when_the_builders_disagree() {
        let built = |share_bytes| {
            let mut out = CountIndexBuilder::new(1 << 20, CODEC_TOKENIZER_ID)
                .expect("builder")
                .finish(0, 1 << 20)
                .expect("finish");
            out.stats.share_bytes = share_bytes;
            CountIndexResult::Built(out)
        };
        let of = |workers, r: &CountIndexResult| {
            S1cBuilderRun::of(1, S1cRoute::Scatter, workers, (7, 8), 1_007, r)
        };
        let three = of(3, &built(1_005)).expect("three equal shares");
        assert_eq!(three.builder_share_bytes, [335, 335, 335]);
        assert_eq!((three.builders_started, three.share_too_small), (3, 0));
        let e = of(8, &built(1_005)).unwrap_err();
        assert!(e.contains("summed share of 1005"), "{e}");
        let scatter = CountIndexResult::NotBuilt { reason: "scatter" };
        let none = of(8, &scatter).expect("not built");
        assert_eq!((none.builders_started, none.share_too_small), (0, 0));
    }

    /// The three parts sum to the total, and parts past it are refused.
    #[test]
    fn index_on_cpu_parts_sum_to_the_total() {
        let c = S1cIndexOnCpu::split(1, 1e-6, 2, 300, 200).expect("split");
        assert_eq!((c.read_back_cpu_ns, c.tokenize_cpu_ns), (300, 200));
        assert_eq!((c.other_cpu_ns, c.index_on_cpu_ns), (500, 1_000));
        let e = S1cIndexOnCpu::split(1, 1e-6, 2, 900, 200).unwrap_err();
        assert!(e.contains("pass the index-on run's 1000 ns"), "{e}");
    }

    #[test]
    fn range_workers_parse_a_count_or_max() {
        assert_eq!(parse_range_workers("8"), Ok(RangeWorkers::Count(8)));
        assert_eq!(parse_range_workers("max"), Ok(RangeWorkers::Max));
        assert!(parse_range_workers("0").is_err());
        assert!(parse_range_workers("all").is_err());
    }

    #[test]
    fn expect_indexed_parses_token_and_count() {
        assert_eq!(
            parse_expect_indexed("Error=5").unwrap(),
            ExpectIndexed {
                token: "error".into(),
                outputs: 5
            }
        );
        let e = parse_expect_indexed("two words=1").unwrap_err();
        assert!(e.contains("--expect-indexed"), "{e}");
    }

    #[test]
    fn tokens_are_named_once_in_order() {
        let rows = vec![ExpectRows {
            token: "payment".into(),
            rows: 1,
        }];
        let idx = vec![ExpectIndexed {
            token: "error".into(),
            outputs: 1,
        }];
        let terms = vec!["ERROR".to_string(), "two words".to_string()];
        assert_eq!(s1c_tokens(&terms, &rows, &idx), ["error", "payment"]);
    }

    #[test]
    fn the_server_parts_geometry_closes_on_the_probe_cap() {
        let dir = std::env::temp_dir();
        let server = S1cGeometry::production(true, Some(32 << 30), dir.clone(), None);
        assert_eq!(server.stored_target_bytes, SERVER_PART_BYTES);
        assert_eq!(
            server.budget_bytes,
            DEFAULT_COUNT_INDEX_BUILDER_BUDGET_BYTES
        );
        let cli = S1cGeometry::production(false, Some(32 << 30), dir, Some(3));
        assert_eq!(cli.stored_target_bytes, cli.memory_target_bytes);
        assert_eq!(cli.memory_target_source, "derived");
        let cfg = server.config(
            true,
            &CountIndexReport::new(),
            &MergeMemoryTracker::new(),
            &RequestLedger::new(),
        );
        assert!(cfg.count_index_build && !cfg.rlog_scatter_route);
        assert_eq!(cfg.rlog_stored_target_bytes(), SERVER_PART_BYTES);
        assert_eq!(cfg.level2_workers, None);
        assert_eq!(server.w2_source(), "derived_on_census_host");
        assert!(server.w2_warning().is_some());
        let cfg = cli.config(
            true,
            &CountIndexReport::new(),
            &MergeMemoryTracker::new(),
            &RequestLedger::new(),
        );
        assert_eq!(cfg.level2_workers, Some(3));
        assert_eq!(cli.w2_source(), "flag");
        assert_eq!(cli.w2_warning(), None);
    }
}
