//! Where the CPU of one RLOG L0 -> L1 compaction goes (issue #3819).
//!
//! Builds one sealed logs bucket (one shard, one ingest hour) of synthetic L0
//! objects shaped like the logs benchmark on a `MemoryStore`, runs
//! `ravel_maintain::compact_bucket` over it once with the defaults
//! `ravel-cli compact-bucket` resolves, and reports:
//!
//! - the shape actually built, read back from the written objects;
//! - records, L0 and L1 bytes, L1 part count, the merge read mode;
//! - wall and process CPU of the compaction call, records/s per core;
//! - a phase timeline from store-operation timestamps and the compactor's own
//!   tracing events, and the request ledger per phase;
//! - under the `profiling` feature with `RAVEL_BENCH_PROFILE_SVG` set, a
//!   flamegraph of the call, the top leaf (exclusive) and inclusive frames,
//!   and the profile samples attributed to phases by stack markers.
//!
//! `--page-choice-ab` re-encodes every L1 part from its decoded records with
//! the compactor's writer settings, once per `PageChoice`, because
//! `CompactorConfig` does not expose the page choice.
//!
//! `--scratch-dir` with `--merge-resident-ceiling-bytes` drives a modest
//! bucket through the two-level merge (ADR-3853, issue #4141), and
//! `--level1-workers`, `--level2-workers`, `--run-block-records` and
//! `--range-records` set the `CompactorConfig` fields `ravel-cli`'s flags
//! set. A two-level run reports level-1 and level-2 wall, process CPU and CPU
//! per record, split at the compactor's own tracing events.
//!
//! `--scatter` adds the one-pass scatter route (ADR-3853 S2, issue #4976)
//! and `--scatter-scratch-need-percent` sets its scratch need. Every run
//! reports which route built the bucket from the request ledger
//! (`two_level`, `scatter` or `single_level`), the route's counters and stage
//! split, and an output identity (the sorted L1 segment keys and blake3
//! hashes of the segments and the compaction record) for a text diff
//! between runs. With `--scatter` the run exits non-zero unless the route
//! built every record; without it, a scratch directory and a resident
//! ceiling must have produced level-1 groups.
//!
//! `--scatter-min-unit-rows N` (issue #5201) sets
//! `CompactorConfig::rlog_scatter_min_unit_rows`, which also sends the route
//! units the single-level merge would build. Such a run must report a
//! resident or fetch-per-pass read mode with `scatter_widened` true, and the
//! realism band is not applied to it. `--count-index-build` builds the count
//! index on every route and reports it under `count_index`. Every run reports
//! the process peak resident set (`peak_rss_bytes`, VmHWM, null off Linux),
//! which includes the generated inputs and the in-memory store.
//!
//! `--m2-verdict` compacts nothing: it reads the saved stdout documents of
//! earlier runs (`--m2-single`, `--m2-scatter`, paired in the order given),
//! prints the `m2` verdict object for `--m2-fixture` against the bands
//! pre-registered on issue 5201, and exits non-zero unless the verdict is HIT
//! or REPORT_ONLY_OK. `--m2-reference` names the cluster fixture's verdict
//! document, which cluster-index and cluster4x are compared against. A
//! cluster HIT on `r` with a CPU, scratch, peak RSS or block GET figure
//! outside its band is HIT_PENDING_SURPRISE. The binary judges one fixture
//! at a time; the rule that an overall HIT needs no fixture at
//! HIT_PENDING_SURPRISE is applied by whoever reads the verdicts.
//!
//! `--scatter-group-memory-bytes`, `--scatter-spill-workers` and
//! `--scatter-encode-tasks` set the route's spill group share, spill workers
//! and part encode tasks; its range workers follow `--level2-workers`.
//! `--fields N` builds the bucket with only the first N attribute field
//! specs. A scatter run reports the spill's shape from the spill event:
//! rows and pieces per fragment, and per row the decode-ceiling estimate
//! the groups are priced by, the decoded and gathered heap, the fragment
//! heap and the scratch bytes. The spill event on `main` carries only the
//! scratch bytes of those, so every other `spill_shape` figure prints null
//! (the route's built event still reports the group memory). Under
//! `profiling` it lists the top 12 leaf
//! frames of each scatter stage.
//!
//! `--shape cluster` (issue #3853) gives each stream one field set, drawn by
//! the cluster rule of the logs ingest CPU bench: its host's 3 fields plus
//! 22 to 32 drawn fields, of which 10 % (rounded half up) per-record enum
//! fields, as many
//! per-record high-cardinality fields, and the rest constant for the stream
//! over the whole bucket; bodies run 100 to 200 bytes.
//! `--drop-constant-fields` builds the same records without the constant
//! fields. Every run reports fields per record, the constant-cell share and
//! rows per stream per object under `workload`, and CPU us per input row.
//!
//! `--l0-dir DIR` (issue #3853, M0) reads the bucket's L0 objects from the
//! `.rseg` files of a directory instead of generating them, keeping their
//! bytes; with `--drop-constant-fields` it re-encodes them without the cells
//! constant over their whole stream, and `--l0-reencode` re-encodes them
//! unchanged as the control. `--census` prints the run-space census of the
//! inputs ([`ravel_bench::run_census`]) and exits without compacting.
//! `--l1-part-memory-target-bytes`, `--run-memory-target-bytes` and
//! `--geometry-floor-decoded-rows` let a small bucket reach the scatter
//! route.
//!
//! Measurement only: it changes no library behaviour. One JSON document goes
//! to stdout, a human table to stderr.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use bytes::Bytes;
use clap::Parser;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use ravel_bench::run_census;
use ravel_commit::keys;
use ravel_commit::record::{self, NewCommitRecord};
use ravel_logseg::writer::EncodeSections;
use ravel_logseg::{
    AttrValue, LogRecord, ObjectIdentity, PageChoice, Predicate, RlogConfig, RlogReader,
    RlogWriter, stream_attrs_bytes,
};
use ravel_maintain::rlog_copy_census::{
    self, CensusParams, Classification, CopyCensus, PhaseCost, ReadCost, Reason, StreamOrder, Tally,
};
use ravel_maintain::{
    Bucket, CompactionOutcome, CompactorConfig, CountIndexReport, CountIndexResult, FixedClock,
    MergeMemoryTracker, PhaseRequests, RequestLedger, ResolvedL1PartMemoryTarget, RunRequestReport,
    compact_bucket, detect_host_memory_total_bytes, host_memory_budget_bytes,
    merge_memory_budget_bytes, validate_rlog_level2_settings,
    validate_rlog_run_block_target_records, validate_rlog_zstd_level,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, Pin, PinnedRead, PutOptions, PutOutcome, StoreError,
};
use ravel_types::logstream::log_stream_id;
use ravel_types::{Signal, TenantId};
use serde_json::{Value, json};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::util::SubscriberInitExt;
use uuid::Uuid;

#[cfg(all(feature = "compaction-jemalloc", not(target_env = "msvc")))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const TENANT: &str = "rlog-compaction-profile";
const SHARD: u32 = 0;
const HOUR: u32 = 495_000;
const NS_PER_MS: i64 = 1_000_000;
const NS_PER_HOUR: i64 = 3_600_000_000_000;
/// Clock padding past the hour end: far beyond the default flush lifetime,
/// skew allowance and fold margin, so the bucket reads as sealed.
const SEAL_PADDING_NS: i64 = 3 * NS_PER_HOUR;
const OBJECT_SPAN_NS: i64 = 700 * NS_PER_MS;
/// The scatter route's scratch need, in percent of its inputs' stored bytes,
/// when --scatter-scratch-need-percent is not given: the two-level merge's
/// 130, the compactor's default before ADR-3853's scatter default amendment.
const SCATTER_SCRATCH_NEED_PERCENT: u32 = 130;

/// The attribute fields every record may carry, in name order.
const FIELDS: [&str; 57] = [
    "app_version",
    "autoscaler",
    "backup_policy",
    "build_id",
    "bytes_sent",
    "cache_backend",
    "cache_status",
    "component",
    "compression",
    "content_type",
    "cost_center",
    "cpu_request",
    "criticality",
    "db_pool",
    "duration_ms",
    "env",
    "feature_set",
    "image_digest",
    "ingress_class",
    "instance_type",
    "ip",
    "kafka_topic",
    "managed_by",
    "memory_request",
    "method",
    "namespace",
    "on_call",
    "os_image",
    "part_of",
    "path",
    "priority_class",
    "protocol",
    "qos_class",
    "queue_backend",
    "referer",
    "release_channel",
    "replicas",
    "request_id",
    "retries",
    "runtime",
    "sampled",
    "sdk_version",
    "security_profile",
    "service_account",
    "service_mesh",
    "sla_tier",
    "span_id",
    "status",
    "storage_class",
    "team",
    "tenant_mode",
    "tier",
    "tls_version",
    "user_agent",
    "user_id",
    "vcs_branch",
    "zone",
];

const BODY_WORDS: [&str; 48] = [
    "request",
    "completed",
    "failed",
    "retrying",
    "connection",
    "upstream",
    "timeout",
    "handler",
    "cache",
    "miss",
    "hit",
    "user",
    "session",
    "token",
    "refresh",
    "query",
    "rows",
    "returned",
    "scheduled",
    "job",
    "worker",
    "queue",
    "message",
    "published",
    "consumed",
    "offset",
    "partition",
    "lease",
    "acquired",
    "released",
    "pool",
    "exhausted",
    "healthcheck",
    "ok",
    "degraded",
    "backend",
    "selected",
    "route",
    "matched",
    "payload",
    "validated",
    "rejected",
    "quota",
    "exceeded",
    "config",
    "reloaded",
    "shard",
    "flushed",
];

const METHODS: [&str; 6] = ["GET", "POST", "PUT", "DELETE", "PATCH", "HEAD"];
const STATUSES: [i64; 12] = [200, 200, 200, 200, 201, 204, 301, 304, 400, 404, 500, 503];

#[derive(Parser, Debug)]
#[command(about = "Profile one RLOG L0 -> L1 compaction (issue #3819)")]
struct Args {
    /// L0 objects in the bucket.
    #[arg(long, default_value_t = 230)]
    inputs: usize,
    /// Distinct streams in the bucket.
    #[arg(long, default_value_t = 2_477)]
    streams: usize,
    /// Fewest streams one object carries.
    #[arg(long, default_value_t = 2_200)]
    min_streams_per_object: usize,
    /// Most streams one object carries (capped at --streams).
    #[arg(long, default_value_t = 2_480)]
    max_streams_per_object: usize,
    /// Median records per object (log-normal around it, clamped).
    #[arg(long, default_value_t = 10_900)]
    median_records: usize,
    #[arg(long, default_value_t = 5_000)]
    min_records: usize,
    #[arg(long, default_value_t = 29_000)]
    max_records: usize,
    /// Log-normal sigma of records per object.
    #[arg(long, default_value_t = 0.35)]
    records_sigma: f64,
    /// RNG seed; the same seed builds the same bucket.
    #[arg(long, default_value_t = 3_819)]
    seed: u64,
    /// RLOG zstd level for the L1 parts; unset keeps the compactor default.
    #[arg(long)]
    zstd_level: Option<i32>,
    /// After the compaction, re-encode every L1 part with PageChoice
    /// Exhaustive and Estimated and report both.
    #[arg(long)]
    page_choice_ab: bool,
    /// Scratch directory for the two-level merge's runs (ADR-3853); sets
    /// `CompactorConfig::scratch_dir` as `ravel-cli --scratch-dir` does.
    /// Without it every bucket merges single-level.
    #[arg(long)]
    scratch_dir: Option<PathBuf>,
    /// Replaces `CompactorConfig::merge_resident_ceiling_bytes`, the seam
    /// `ravel-cli`'s tests use to route a small bucket through the two-level
    /// merge: a ceiling below the bucket's resident need plans a cursor merge.
    #[arg(long)]
    merge_resident_ceiling_bytes: Option<u64>,
    /// `CompactorConfig::level1_workers` (`ravel-cli --level1-workers`).
    /// Needs --scratch-dir.
    #[arg(long)]
    level1_workers: Option<usize>,
    /// `CompactorConfig::level2_workers` (`ravel-cli --level2-workers`).
    /// Needs --scratch-dir.
    #[arg(long)]
    level2_workers: Option<usize>,
    /// `CompactorConfig::rlog_run_block_target_records`
    /// (`ravel-cli --run-block-records`). Needs --scratch-dir.
    #[arg(long)]
    run_block_records: Option<usize>,
    /// `CompactorConfig::rlog_range_records` (`ravel-cli --range-records`).
    #[arg(long)]
    range_records: Option<u64>,
    /// Before compacting, run the copy census (issue #4902) over the bucket's
    /// inputs and report it under `copy_census`.
    #[arg(long)]
    copy_census: bool,
    /// The copy census's minimum rows for a copyable block (rule f).
    #[arg(long, default_value_t = 1_024)]
    census_min_rows: u32,
    /// Sets `CompactorConfig::rlog_scatter_route`: a unit bound for the
    /// two-level merge, and with --scatter-min-unit-rows some single-level
    /// units, first tries the one-pass scatter route (ADR-3853 S2). Off
    /// unless given, whatever the compactor's default. Needs --scratch-dir.
    /// The run exits non-zero unless the route built every record of the
    /// bucket.
    #[arg(long)]
    scatter: bool,
    /// Sets `CompactorConfig::rlog_scatter_scratch_need_percent`, the scatter
    /// route's scratch need in percent of its inputs' stored bytes. Unless
    /// given, 130, the two-level merge's figure, whatever the compactor's
    /// default. Needs --scatter.
    #[arg(long)]
    scatter_scratch_need_percent: Option<u32>,
    /// Sets `CompactorConfig::rlog_scatter_group_memory_bytes`, the spill's
    /// group share. Unless given, the route derives it. Needs --scatter.
    #[arg(long)]
    scatter_group_memory_bytes: Option<u64>,
    /// Sets `CompactorConfig::rlog_scatter_spill_workers`, run as given even
    /// above the unit's core share. Unless given, one per core of the unit's
    /// share, fewer when that many do not fit the resident ceiling. Needs
    /// --scatter. The route's range workers follow --level2-workers.
    #[arg(long)]
    scatter_spill_workers: Option<usize>,
    /// Sets `CompactorConfig::rlog_scatter_encode_tasks`, part encode tasks
    /// per range worker. Unless given, the route derives them. Needs
    /// --scatter.
    #[arg(long)]
    scatter_encode_tasks: Option<usize>,
    /// Build the bucket with only the first N of its 57 attribute field
    /// specs; unset keeps all of them. Each object keeps its record count
    /// and its streams.
    #[arg(long)]
    fields: Option<usize>,
    /// Record attribute model. `profile`: the 57 field specs, each null in
    /// 40 to 70 % of records. `cluster`: each stream draws its field set
    /// once by the logs ingest CPU bench's cluster rule; stream-constant
    /// fields hold one value per stream for the whole bucket.
    #[arg(long, value_enum, default_value_t = Shape::Profile)]
    shape: Shape,
    /// With `--shape cluster`: build the same records with every
    /// stream-constant field omitted.
    #[arg(long)]
    drop_constant_fields: bool,
    /// MIN,MAX: the run exits non-zero unless the bucket's records per
    /// (object, stream) pair fall inside the band.
    #[arg(long, value_delimiter = ',', value_name = "MIN,MAX")]
    expect_rows_per_stream_per_object: Option<Vec<f64>>,
    /// Read the bucket's L0 objects from the `.rseg` files of DIR instead of
    /// generating them: RLOG level-0 objects of one tenant and shard, in
    /// writer sequence order. Other files are skipped and named in the
    /// document. The objects keep their bytes unless --drop-constant-fields
    /// or --l0-reencode re-encodes them. The generator flags are ignored.
    #[arg(long, value_name = "DIR")]
    l0_dir: Option<PathBuf>,
    /// With --l0-dir: re-encode every object with this build's RLOG writer
    /// and nothing dropped, the control arm for --drop-constant-fields.
    #[arg(long)]
    l0_reencode: bool,
    /// Print the run-space census (issue #3853, M0) of the input objects,
    /// as the run would compact them, and exit without compacting. The
    /// workload bands (--expect-rows-per-stream-per-object, and the cluster
    /// bands under --shape cluster) still apply.
    #[arg(long)]
    census: bool,
    /// Sets `CompactorConfig::rlog_l1_part_memory_target_bytes` and
    /// `rlog_max_l1_part_bytes` in place of the host-derived target, so a
    /// small bucket can reach the scatter route.
    #[arg(long)]
    l1_part_memory_target_bytes: Option<u64>,
    /// Sets `CompactorConfig::rlog_run_memory_target_bytes`.
    #[arg(long)]
    run_memory_target_bytes: Option<u64>,
    /// Sets `CompactorConfig::geometry_floor_decoded_rows`, the predicted
    /// decoded rows at or below which a cursor plan never takes the
    /// two-level merge.
    #[arg(long)]
    geometry_floor_decoded_rows: Option<u64>,
    /// Sets `CompactorConfig::rlog_scatter_min_unit_rows`: the fewest input
    /// records at which a unit the single-level merge would build tries the
    /// scatter route. Needs --scatter.
    #[arg(long)]
    scatter_min_unit_rows: Option<u64>,
    /// Sets `CompactorConfig::count_index_build` and
    /// `count_index_scatter_build` and reports the result. The run exits
    /// non-zero unless exactly one output reported one. This binary installs
    /// no compat policy, so the index is built but never published.
    #[arg(long)]
    count_index_build: bool,
    /// Judge saved run documents instead of compacting. Needs --m2-fixture.
    #[arg(long)]
    m2_verdict: bool,
    /// The fixture --m2-verdict judges.
    #[arg(long, value_enum)]
    m2_fixture: Option<M2Fixture>,
    /// A saved stdout document of a single-level run; repeat once per pair.
    #[arg(long, value_name = "FILE")]
    m2_single: Vec<PathBuf>,
    /// A saved stdout document of a scatter run; repeat once per pair.
    #[arg(long, value_name = "FILE")]
    m2_scatter: Vec<PathBuf>,
    /// The cluster fixture's saved verdict document, for cluster-index and
    /// cluster4x.
    #[arg(long, value_name = "FILE")]
    m2_reference: Option<PathBuf>,
}

#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    Profile,
    Cluster,
}

impl Args {
    /// Refuses the knob combinations `ravel-cli`'s `ScratchOptions::validate`
    /// refuses: a worker count or run block target without a scratch
    /// directory, and any of them or the range quantum at zero. Also refuses
    /// --scatter without a scratch directory, where the route can only
    /// refuse, and a scatter need percent without --scatter.
    fn validate_knobs(&self) -> Result<(), String> {
        if self.m2_verdict {
            let Some(fixture) = self.m2_fixture else {
                return Err("--m2-verdict needs --m2-fixture".to_string());
            };
            if self.m2_single.is_empty() || self.m2_scatter.is_empty() {
                return Err("--m2-verdict needs --m2-single and --m2-scatter".to_string());
            }
            if fixture.needs_reference() != self.m2_reference.is_some() {
                return Err(
                    "--m2-reference goes with --m2-fixture cluster-index or cluster4x, and only those"
                        .to_string(),
                );
            }
        } else if self.m2_fixture.is_some()
            || !self.m2_single.is_empty()
            || !self.m2_scatter.is_empty()
            || self.m2_reference.is_some()
        {
            return Err("the --m2- flags need --m2-verdict".to_string());
        }
        for (set, flag) in [
            (
                self.scatter_scratch_need_percent.is_some(),
                "--scatter-scratch-need-percent",
            ),
            (
                self.scatter_group_memory_bytes.is_some(),
                "--scatter-group-memory-bytes",
            ),
            (
                self.scatter_spill_workers.is_some(),
                "--scatter-spill-workers",
            ),
            (
                self.scatter_encode_tasks.is_some(),
                "--scatter-encode-tasks",
            ),
            (
                self.scatter_min_unit_rows.is_some(),
                "--scatter-min-unit-rows",
            ),
        ] {
            if set && !self.scatter {
                return Err(format!("{flag} needs --scatter"));
            }
        }
        for (value, flag) in [
            (
                self.scatter_scratch_need_percent.map(u64::from),
                "--scatter-scratch-need-percent",
            ),
            (
                self.scatter_group_memory_bytes,
                "--scatter-group-memory-bytes",
            ),
            (
                self.scatter_spill_workers.map(|n| n as u64),
                "--scatter-spill-workers",
            ),
            (
                self.scatter_encode_tasks.map(|n| n as u64),
                "--scatter-encode-tasks",
            ),
            (self.fields.map(|n| n as u64), "--fields"),
            (self.scatter_min_unit_rows, "--scatter-min-unit-rows"),
        ] {
            if value == Some(0) {
                return Err(format!("{flag} must be at least 1, got 0"));
            }
        }
        if self.shape == Shape::Cluster && self.fields.is_some() {
            return Err("--fields needs --shape profile".to_string());
        }
        if self.drop_constant_fields && self.shape != Shape::Cluster && self.l0_dir.is_none() {
            return Err("--drop-constant-fields needs --shape cluster or --l0-dir".to_string());
        }
        if self.l0_dir.is_some() {
            if self.shape != Shape::Profile || self.fields.is_some() {
                return Err("--l0-dir reads its objects; --shape and --fields do not apply".into());
            }
            if self.l0_reencode && self.drop_constant_fields {
                return Err("--drop-constant-fields already re-encodes; drop --l0-reencode".into());
            }
        } else if self.l0_reencode {
            return Err("--l0-reencode needs --l0-dir".to_string());
        }
        for (value, flag) in [
            (
                self.l1_part_memory_target_bytes,
                "--l1-part-memory-target-bytes",
            ),
            (self.run_memory_target_bytes, "--run-memory-target-bytes"),
        ] {
            if value == Some(0) {
                return Err(format!("{flag} must be at least 1, got 0"));
            }
        }
        if let Some(band) = &self.expect_rows_per_stream_per_object
            && !(band.len() == 2 && band[0] <= band[1])
        {
            return Err(format!(
                "--expect-rows-per-stream-per-object takes MIN,MAX with MIN <= MAX, got {band:?}"
            ));
        }
        if let Some(n) = self.fields
            && n > FIELDS.len()
        {
            return Err(format!(
                "--fields must be at most {}, got {n}",
                FIELDS.len()
            ));
        }
        if self.scratch_dir.is_none() {
            for (set, flag) in [
                (self.scatter, "--scatter"),
                (self.level1_workers.is_some(), "--level1-workers"),
                (self.level2_workers.is_some(), "--level2-workers"),
                (self.run_block_records.is_some(), "--run-block-records"),
            ] {
                if set {
                    return Err(format!("{flag} needs --scratch-dir"));
                }
            }
        }
        if self.level1_workers == Some(0) {
            return Err("--level1-workers must be at least 1, got 0".to_string());
        }
        if let Some(records) = self.run_block_records {
            validate_rlog_run_block_target_records(records).map_err(|e| e.to_string())?;
        }
        validate_rlog_level2_settings(
            self.level2_workers,
            self.range_records
                .unwrap_or(ravel_maintain::rlog::LEVEL2_RANGE_RECORDS),
        )
        .map_err(|e| e.to_string())
    }
}

// ---------------------------------------------------------------------------
// Synthetic bucket.

enum FieldKind {
    Vocab(Vec<String>),
    RequestId,
    SpanId,
    UserId,
    Ip,
    ImageDigest,
    BuildId,
    BytesSent,
    DurationMs,
    Replicas,
    Retries,
    Status,
}

struct FieldSpec {
    name: &'static str,
    null_p: f64,
    kind: FieldKind,
}

fn token(rng: &mut StdRng, len: usize) -> String {
    const ALPHA: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    (0..len)
        .map(|_| ALPHA[rng.random_range(0..ALPHA.len())] as char)
        .collect()
}

fn hex(rng: &mut StdRng, len: usize) -> String {
    const HEX: &[u8] = b"0123456789abcdef";
    (0..len)
        .map(|_| HEX[rng.random_range(0..HEX.len())] as char)
        .collect()
}

fn normal(rng: &mut StdRng) -> f64 {
    let u1 = 1.0 - rng.random::<f64>();
    let u2 = rng.random::<f64>();
    (-2.0 * u1.ln()).sqrt() * (std::f64::consts::TAU * u2).cos()
}

fn field_specs(seed: u64) -> Vec<FieldSpec> {
    let mut rng = StdRng::seed_from_u64(seed ^ 0xF1E1_D5F1_E1D5);
    FIELDS
        .iter()
        .map(|&name| {
            let null_p = rng.random_range(0.40..=0.70);
            let kind = match name {
                "request_id" => FieldKind::RequestId,
                "span_id" => FieldKind::SpanId,
                "user_id" => FieldKind::UserId,
                "ip" => FieldKind::Ip,
                "image_digest" => FieldKind::ImageDigest,
                "build_id" => FieldKind::BuildId,
                "bytes_sent" => FieldKind::BytesSent,
                "duration_ms" => FieldKind::DurationMs,
                "replicas" => FieldKind::Replicas,
                "retries" => FieldKind::Retries,
                "status" => FieldKind::Status,
                _ => {
                    // Vocabulary size log-uniform over [10, 1000].
                    let size = (10f64 * 100f64.powf(rng.random::<f64>())).round() as usize;
                    let len = rng.random_range(3..=24);
                    let vocab = (0..size)
                        .map(|i| format!("{name}-{}-{i}", token(&mut rng, len)))
                        .collect();
                    FieldKind::Vocab(vocab)
                }
            };
            FieldSpec { name, null_p, kind }
        })
        .collect()
}

fn field_value(kind: &FieldKind, rng: &mut StdRng) -> AttrValue {
    match kind {
        FieldKind::Vocab(vocab) => {
            // Skewed toward the head of the vocabulary.
            let u = rng.random::<f64>();
            let i = ((u * u) * vocab.len() as f64) as usize;
            AttrValue::Str(vocab[i.min(vocab.len() - 1)].clone())
        }
        FieldKind::RequestId => AttrValue::Str(hex(rng, 32)),
        FieldKind::SpanId => AttrValue::Str(hex(rng, 16)),
        FieldKind::UserId => AttrValue::Str(format!("user-{}", rng.random_range(0..2_000_000))),
        FieldKind::Ip => AttrValue::Str(format!(
            "10.{}.{}.{}",
            rng.random_range(0..256),
            rng.random_range(0..256),
            rng.random_range(1..255)
        )),
        FieldKind::ImageDigest => AttrValue::Str(format!("sha256:{}", hex(rng, 64))),
        FieldKind::BuildId => AttrValue::Str(hex(rng, 12)),
        FieldKind::BytesSent => AttrValue::I64((7.6 + 1.5 * normal(rng)).exp() as i64),
        FieldKind::DurationMs => AttrValue::I64((3.7 + 1.2 * normal(rng)).exp() as i64),
        FieldKind::Replicas => AttrValue::I64(rng.random_range(1..=12)),
        FieldKind::Retries => {
            let u = rng.random::<f64>();
            AttrValue::I64(if u < 0.85 { 0 } else { rng.random_range(1..=5) })
        }
        FieldKind::Status => AttrValue::I64(STATUSES[rng.random_range(0..STATUSES.len())]),
    }
}

/// Body length bounds in bytes, inclusive, of each shape.
const PROFILE_BODY_BYTES: (usize, usize) = (60, 200);
const CLUSTER_BODY_BYTES: (usize, usize) = (100, 200);

fn body(rng: &mut StdRng, (min, max): (usize, usize)) -> String {
    let target = rng.random_range(min..=max);
    let mut out = String::with_capacity(target + 40);
    let method = METHODS[rng.random_range(0..METHODS.len())];
    let _ = write!(
        out,
        "{method} /api/v{}/{}/{} ",
        rng.random_range(1..=3),
        BODY_WORDS[rng.random_range(0..BODY_WORDS.len())],
        rng.random_range(0..10_000)
    );
    while out.len() < target {
        match rng.random_range(0..4) {
            0 => {
                let _ = write!(
                    out,
                    "{}={} ",
                    BODY_WORDS[rng.random_range(0..BODY_WORDS.len())],
                    rng.random_range(0..100_000)
                );
            }
            1 => {
                let _ = write!(out, "id={} ", hex(rng, 8));
            }
            _ => {
                out.push_str(BODY_WORDS[rng.random_range(0..BODY_WORDS.len())]);
                out.push(' ');
            }
        }
    }
    out.truncate(target);
    out
}

// The cluster shape's field rule, copied from the cluster fleet in
// benches/common/logs_ingest_cpu.rs (a bench module this binary cannot
// import): host fields, the constant pool, the per-line enum and
// high-cardinality pools, the app field count and the per-line split.

const CLUSTER_ZONES: [&str; 10] = [
    "us-east1-b",
    "us-east1-c",
    "us-east1-d",
    "us-central1-a",
    "us-central1-b",
    "us-central1-f",
    "us-west1-a",
    "us-west1-b",
    "europe-west1-b",
    "europe-west1-c",
];
const CLUSTER_INSTANCE_TYPES: [&str; 6] = [
    "n2d-standard-8",
    "n2d-standard-16",
    "n2-standard-8",
    "e2-standard-4",
    "c2-standard-8",
    "n2d-highmem-8",
];
const CLUSTER_OS_IMAGES: [&str; 4] = [
    "cos-109-lts",
    "cos-105-lts",
    "cos-113-lts",
    "ubuntu-2204-lts",
];

/// Fields every host carries, one value picked per host.
const CLUSTER_HOST_FIELDS: [(&str, &[&str]); 3] = [
    ("zone", &CLUSTER_ZONES),
    ("instance_type", &CLUSTER_INSTANCE_TYPES),
    ("os_image", &CLUSTER_OS_IMAGES),
];

/// Fields that hold one value per stream; `replicas` is the numeric one.
const CLUSTER_CONSTANT_FIELDS: [&str; 48] = [
    "namespace",
    "team",
    "env",
    "tier",
    "component",
    "app_version",
    "runtime",
    "cpu_request",
    "memory_request",
    "cpu_limit",
    "memory_limit",
    "cluster",
    "region",
    "owner",
    "cost_center",
    "product",
    "release_channel",
    "deploy_strategy",
    "language",
    "framework",
    "build_id",
    "git_branch",
    "base_image",
    "log_format",
    "service_mesh",
    "ingress_class",
    "storage_class",
    "queue_name",
    "db_engine",
    "cache_backend",
    "feature_set",
    "oncall_rotation",
    "slo_tier",
    "compliance",
    "data_class",
    "partner",
    "locale",
    "timezone",
    "scheduler",
    "autoscaler",
    "network_policy",
    "secret_backend",
    "config_source",
    "tracing_backend",
    "metrics_backend",
    "alert_channel",
    "rollout_group",
    "replicas",
];
const CLUSTER_CONSTANT_INT_FIELD: &str = "replicas";

/// Fields that take one of a handful of values per record.
const CLUSTER_ENUM_FIELDS: [(&str, &[&str]); 6] = [
    ("http_method", &["GET", "POST", "PUT", "DELETE", "PATCH"]),
    ("status_class", &["2xx", "3xx", "4xx", "5xx"]),
    ("cache_result", &["hit", "miss", "stale"]),
    ("outcome", &["success", "failure", "retry", "timeout"]),
    ("protocol", &["http1", "http2", "grpc"]),
    ("auth_method", &["token", "mtls", "anonymous"]),
];

#[derive(Clone, Copy, Debug)]
enum HighKind {
    Hex32,
    Path,
    UserId,
    Millis,
    Bytes,
}

/// Fields that take a fresh high-cardinality value per record.
const CLUSTER_HIGH_FIELDS: [(&str, HighKind); 6] = [
    ("request_id", HighKind::Hex32),
    ("trace_id", HighKind::Hex32),
    ("path", HighKind::Path),
    ("user_id", HighKind::UserId),
    ("duration_ms", HighKind::Millis),
    ("response_bytes", HighKind::Bytes),
];

/// Fields each stream draws from the constant, enum and high pools,
/// inclusive; the host fields come on top.
const CLUSTER_APP_FIELDS: (usize, usize) = (22, 32);

/// Enum fields a stream with `n` drawn fields takes, and as many
/// high-cardinality fields: 10 percent each, rounded half up.
fn per_line_fields_of_each_kind(n: usize) -> usize {
    (n + 5) / 10
}

/// Distinct hosts the streams sit on.
const HOSTS: usize = 180;

fn host_of(stream: usize) -> usize {
    (stream * 7_919) % HOSTS
}

#[derive(Clone, Debug)]
enum ClusterField {
    /// One value for every record of the stream.
    Constant(&'static str, AttrValue),
    Enum(&'static str, &'static [&'static str]),
    High(&'static str, HighKind),
}

impl ClusterField {
    fn name(&self) -> &'static str {
        match self {
            ClusterField::Constant(n, _) | ClusterField::Enum(n, _) | ClusterField::High(n, _) => n,
        }
    }
}

/// `k` distinct indices below `n`, in draw order.
fn pick_distinct(rng: &mut StdRng, n: usize, k: usize) -> Vec<usize> {
    let mut idx: Vec<usize> = (0..n).collect();
    for i in 0..k {
        let j = rng.random_range(i..n);
        idx.swap(i, j);
    }
    idx.truncate(k);
    idx
}

/// Each stream's field set under `--shape cluster`, in name order, indexed
/// like [`streams`].
fn cluster_fields(seed: u64, count: usize) -> Vec<Vec<ClusterField>> {
    let mut rng = StdRng::seed_from_u64(seed ^ 0xC1A5_7E25_F1E1);
    // Each constant field's choices, shared by every stream: 2 to 10 values.
    let choices: Vec<Vec<AttrValue>> = CLUSTER_CONSTANT_FIELDS
        .iter()
        .map(|&name| {
            let n = rng.random_range(2..=10);
            (0..n)
                .map(|_| {
                    if name == CLUSTER_CONSTANT_INT_FIELD {
                        AttrValue::I64(rng.random_range(1..=12))
                    } else {
                        let len = rng.random_range(2..=16);
                        AttrValue::Str(token(&mut rng, len))
                    }
                })
                .collect()
        })
        .collect();
    let hosts: Vec<Vec<ClusterField>> = (0..HOSTS)
        .map(|_| {
            CLUSTER_HOST_FIELDS
                .iter()
                .map(|(name, values)| {
                    let v = values[rng.random_range(0..values.len())];
                    ClusterField::Constant(name, AttrValue::Str(v.to_string()))
                })
                .collect()
        })
        .collect();
    (0..count)
        .map(|s| {
            let n = rng.random_range(CLUSTER_APP_FIELDS.0..=CLUSTER_APP_FIELDS.1);
            let k = per_line_fields_of_each_kind(n);
            let mut fields = hosts[host_of(s)].clone();
            for f in pick_distinct(&mut rng, CLUSTER_CONSTANT_FIELDS.len(), n - 2 * k) {
                let options = &choices[f];
                let v = options[rng.random_range(0..options.len())].clone();
                fields.push(ClusterField::Constant(CLUSTER_CONSTANT_FIELDS[f], v));
            }
            for f in pick_distinct(&mut rng, CLUSTER_ENUM_FIELDS.len(), k) {
                let (name, values) = CLUSTER_ENUM_FIELDS[f];
                fields.push(ClusterField::Enum(name, values));
            }
            for f in pick_distinct(&mut rng, CLUSTER_HIGH_FIELDS.len(), k) {
                let (name, kind) = CLUSTER_HIGH_FIELDS[f];
                fields.push(ClusterField::High(name, kind));
            }
            fields.sort_by_key(ClusterField::name);
            fields
        })
        .collect()
}

fn high_value(kind: HighKind, rng: &mut StdRng) -> AttrValue {
    match kind {
        HighKind::Hex32 => AttrValue::Str(format!(
            "{:016x}{:016x}",
            rng.random::<u64>(),
            rng.random::<u64>()
        )),
        HighKind::Path => AttrValue::Str(format!(
            "/api/v{}/{}/{}",
            rng.random_range(1..=3),
            BODY_WORDS[rng.random_range(0..BODY_WORDS.len())],
            rng.random_range(0..100_000)
        )),
        HighKind::UserId => AttrValue::Str(format!("user-{:06}", rng.random_range(0..1_000_000))),
        HighKind::Millis => AttrValue::I64(rng.random_range(0..30_000)),
        HighKind::Bytes => AttrValue::I64(rng.random_range(0..2_000_000)),
    }
}

/// The record attribute model of a bucket.
enum Fields {
    Profile(Vec<FieldSpec>),
    /// Per stream, and whether the constant fields are omitted.
    Cluster(Vec<Vec<ClusterField>>, bool),
}

fn fields_of(args: &Args) -> Fields {
    match args.shape {
        Shape::Profile => {
            let mut specs = field_specs(args.seed);
            specs.truncate(args.fields.unwrap_or(FIELDS.len()));
            Fields::Profile(specs)
        }
        Shape::Cluster => Fields::Cluster(
            cluster_fields(args.seed, args.streams),
            args.drop_constant_fields,
        ),
    }
}

/// Attribute cells the generator wrote, counted over every record.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct CellTally {
    records: u64,
    /// Attribute cells written, stream-constant ones included.
    cells: u64,
    /// Written cells of a stream-constant field.
    constant_cells: u64,
    /// Cells of a stream-constant field left out by
    /// `--drop-constant-fields`.
    omitted_constant_cells: u64,
}

impl CellTally {
    fn add(&mut self, other: CellTally) {
        self.records += other.records;
        self.cells += other.cells;
        self.constant_cells += other.constant_cells;
        self.omitted_constant_cells += other.omitted_constant_cells;
    }
}

struct Stream {
    id: ravel_types::logstream::LogStreamId,
    blob: Vec<u8>,
}

fn streams(count: usize) -> Vec<Stream> {
    (0..count)
        .map(|s| {
            let app = format!("app-{:02}", s / 31);
            let host = format!("node-{:03}", host_of(s));
            let pod = format!("{app}-{:05x}-{:05x}", (s * 104_729) % 0xF_FFFF, s);
            let res = vec![
                ("app".to_string(), AttrValue::Str(app)),
                ("host".to_string(), AttrValue::Str(host)),
                ("pod".to_string(), AttrValue::Str(pod)),
            ];
            Stream {
                id: log_stream_id(&res, "", "", &[]),
                blob: stream_attrs_bytes(&res, "", "", &[]),
            }
        })
        .collect()
}

struct L0Object {
    seq: u64,
    bytes: Bytes,
    records: u64,
    streams: u64,
    min_ts: i64,
    max_ts: i64,
    cells: CellTally,
}

fn object_records(
    args: &Args,
    index: usize,
    fields: &Fields,
    all: &[Stream],
) -> (Vec<LogRecord>, CellTally) {
    let mut rng =
        StdRng::seed_from_u64(args.seed ^ (index as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15));
    let median = args.median_records as f64;
    let n = ((median.ln() + args.records_sigma * normal(&mut rng)).exp() as usize)
        .clamp(args.min_records, args.max_records);
    let max_k = args.max_streams_per_object.min(all.len());
    let min_k = args.min_streams_per_object.min(max_k);
    let k = rng.random_range(min_k..=max_k).min(n);
    let mut order: Vec<usize> = (0..all.len()).collect();
    for i in 0..k {
        let j = rng.random_range(i..order.len());
        order.swap(i, j);
    }
    let chosen = &order[..k];
    let mut per_stream = vec![1usize; k];
    for _ in k..n {
        per_stream[rng.random_range(0..k)] += 1;
    }
    let window_start = i64::from(HOUR) * NS_PER_HOUR + index as i64 * OBJECT_SPAN_NS;
    let mut records = Vec::with_capacity(n);
    let mut tally = CellTally::default();
    let body_bytes = match fields {
        Fields::Profile(_) => PROFILE_BODY_BYTES,
        Fields::Cluster(..) => CLUSTER_BODY_BYTES,
    };
    for (slot, &s) in chosen.iter().enumerate() {
        let stream = &all[s];
        for _ in 0..per_stream[slot] {
            let ts = window_start + rng.random_range(0..OBJECT_SPAN_NS);
            let sev = rng.random_range(0..100);
            let (severity_num, severity_text) = match sev {
                0..=14 => (5u8, "DEBUG"),
                15..=84 => (9, "INFO"),
                85..=95 => (13, "WARN"),
                _ => (17, "ERROR"),
            };
            let mut attrs = Vec::new();
            match fields {
                Fields::Profile(specs) => {
                    for spec in specs {
                        if rng.random::<f64>() >= spec.null_p {
                            attrs.push((spec.name.to_string(), field_value(&spec.kind, &mut rng)));
                        }
                    }
                }
                Fields::Cluster(per_stream_fields, drop_constant) => {
                    for field in &per_stream_fields[s] {
                        match field {
                            ClusterField::Constant(_, _) if *drop_constant => {
                                tally.omitted_constant_cells += 1;
                            }
                            ClusterField::Constant(name, v) => {
                                tally.constant_cells += 1;
                                attrs.push((name.to_string(), v.clone()));
                            }
                            ClusterField::Enum(name, values) => {
                                let v = values[rng.random_range(0..values.len())];
                                attrs.push((name.to_string(), AttrValue::Str(v.to_string())));
                            }
                            ClusterField::High(name, kind) => {
                                attrs.push((name.to_string(), high_value(*kind, &mut rng)));
                            }
                        }
                    }
                }
            }
            tally.records += 1;
            tally.cells += attrs.len() as u64;
            records.push(LogRecord {
                stream_id: stream.id,
                stream_attrs: stream.blob.clone(),
                ts_ns: ts,
                observed_ts_ns: ts + rng.random_range(0..50 * NS_PER_MS),
                severity_num,
                severity_text: severity_text.to_string(),
                body: body(&mut rng, body_bytes),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs,
            });
        }
    }
    records.sort_by_key(|r| (r.stream_id, r.ts_ns));
    (records, tally)
}

/// Builds L0 object `index` of the bucket on its own, so a caller (the shape
/// test) can inspect full-scale objects without building all of them.
fn build_object(
    args: &Args,
    index: usize,
    fields: &Fields,
    all: &[Stream],
    writer_id: Uuid,
    epoch: u64,
) -> L0Object {
    let (records, cells) = object_records(args, index, fields, all);
    let seq = index as u64 + 1;
    let identity = ObjectIdentity {
        tenant_hash: TenantId::new(TENANT).hash().0,
        shard: SHARD,
        writer_id: writer_id.into_bytes(),
        writer_epoch: epoch,
        writer_seq: seq,
    };
    let streams: HashSet<_> = records.iter().map(|r| r.stream_id).collect();
    let min_ts = records.iter().map(|r| r.ts_ns).min().unwrap_or(0);
    let max_ts = records.iter().map(|r| r.ts_ns).max().unwrap_or(0);
    let count = records.len() as u64;
    let mut w = RlogWriter::new(RlogConfig::default(), identity);
    for r in records {
        w.push(r).expect("push L0 record");
    }
    let bytes = Bytes::from(w.finish().expect("finish L0 object"));
    L0Object {
        seq,
        bytes,
        records: count,
        streams: streams.len() as u64,
        min_ts,
        max_ts,
        cells,
    }
}

fn build_objects(args: &Args, writer_id: Uuid, epoch: u64) -> Vec<L0Object> {
    let fields = fields_of(args);
    let all = streams(args.streams);
    let threads = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
        .min(args.inputs.max(1));
    let mut out: Vec<Option<L0Object>> = (0..args.inputs).map(|_| None).collect();
    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..threads)
            .map(|t| {
                let fields = &fields;
                let all = &all;
                scope.spawn(move || {
                    let mut built = Vec::new();
                    for index in (t..args.inputs).step_by(threads) {
                        built.push((
                            index,
                            build_object(args, index, fields, all, writer_id, epoch),
                        ));
                    }
                    built
                })
            })
            .collect();
        for h in handles {
            for (index, obj) in h.join().expect("generator thread") {
                out[index] = Some(obj);
            }
        }
    });
    out.into_iter()
        .map(|o| o.expect("every object built"))
        .collect()
}

/// The bucket read from `--l0-dir`: its objects in writer sequence order,
/// renumbered from 1 under the run's own writer, and a `l0_source` section
/// naming the files. Each object's cells are counted from its decoded rows;
/// its constant cells are the cells constant over their whole stream across
/// every object of the directory ([`run_census::drop_stream_constant_cells`]),
/// omitted and re-encoded with `--drop-constant-fields`.
fn load_l0_objects(args: &Args, dir: &std::path::Path) -> Result<(Vec<L0Object>, Value), String> {
    let (files, skipped) = run_census::load_l0_dir(dir).map_err(|e| e.to_string())?;
    let rows: Vec<Vec<LogRecord>> = files
        .iter()
        .map(run_census::decode_rows)
        .collect::<Result<_, _>>()
        .map_err(|e| e.to_string())?;
    let (dropped_rows, stream_constant) = run_census::drop_stream_constant_cells(&rows);
    let attr_cells = |o: &[LogRecord]| o.iter().map(|r| r.attrs.len() as u64).sum::<u64>();
    // The constant cells of each object are the ones the drop removed from it.
    let constant_per_object: Vec<u64> = rows
        .iter()
        .zip(&dropped_rows)
        .map(|(a, b)| attr_cells(a) - attr_cells(b))
        .collect();
    let reencode = args.drop_constant_fields || args.l0_reencode;
    let used = if args.drop_constant_fields {
        dropped_rows
    } else {
        rows
    };
    let mut objects = Vec::with_capacity(files.len());
    for (i, ((file, records), constant)) in
        files.iter().zip(used).zip(constant_per_object).enumerate()
    {
        let streams: HashSet<_> = records.iter().map(|r| r.stream_id).collect();
        let cells = attr_cells(&records);
        let bytes = if reencode {
            let f = &file.footer;
            let mut w = RlogWriter::new(
                RlogConfig::default(),
                ObjectIdentity {
                    tenant_hash: f.tenant_hash,
                    shard: f.shard,
                    writer_id: f.writer_id,
                    writer_epoch: f.writer_epoch,
                    writer_seq: f.writer_seq,
                },
            );
            for r in &records {
                w.push(r.clone())
                    .map_err(|e| format!("re-encode {}: {e}", file.path.display()))?;
            }
            Bytes::from(
                w.finish()
                    .map_err(|e| format!("re-encode {}: {e}", file.path.display()))?,
            )
        } else {
            Bytes::from(file.bytes.clone())
        };
        objects.push(L0Object {
            seq: i as u64 + 1,
            bytes,
            records: records.len() as u64,
            streams: streams.len() as u64,
            min_ts: records.iter().map(|r| r.ts_ns).min().unwrap_or(0),
            max_ts: records.iter().map(|r| r.ts_ns).max().unwrap_or(0),
            cells: CellTally {
                records: records.len() as u64,
                cells,
                constant_cells: if args.drop_constant_fields {
                    0
                } else {
                    constant
                },
                omitted_constant_cells: if args.drop_constant_fields {
                    constant
                } else {
                    0
                },
            },
        });
    }
    let source = json!({
        "dir": dir.display().to_string(),
        "files": files.iter().map(|f| f.path.file_name().map(|n| n.to_string_lossy().into_owned())).collect::<Vec<_>>(),
        "skipped": skipped.iter().map(|p| p.display().to_string()).collect::<Vec<_>>(),
        "stored_bytes": files.iter().map(|f| f.bytes.len() as u64).sum::<u64>(),
        "footer_records": files.iter().map(|f| f.footer.record_count).sum::<u64>(),
        "writer_seq_first": files.first().map(|f| f.footer.writer_seq),
        "writer_seq_last": files.last().map(|f| f.footer.writer_seq),
        "stream_constant_cells": stream_constant,
        "reencoded": reencode,
    });
    Ok((objects, source))
}

fn data_key_of(obj: &L0Object, writer_id: Uuid, epoch: u64) -> String {
    let th = TenantId::new(TENANT).hash();
    let content_hash: [u8; 32] = *blake3::hash(&obj.bytes).as_bytes();
    keys::data_key(
        &th,
        Signal::Logs,
        SHARD,
        writer_id,
        epoch,
        obj.seq,
        &content_hash,
    )
    .expect("data key")
}

async fn seed_objects(
    store: &dyn ObjectStoreBackend,
    objects: &[L0Object],
    writer_id: Uuid,
    epoch: u64,
) {
    let th = TenantId::new(TENANT).hash();
    for obj in objects {
        let content_hash: [u8; 32] = *blake3::hash(&obj.bytes).as_bytes();
        let data_key = data_key_of(obj, writer_id, epoch);
        store
            .put(&data_key, obj.bytes.clone(), PutOptions::default())
            .await
            .expect("put L0 object");
        let created = i64::from(HOUR) * NS_PER_HOUR + obj.seq as i64 * OBJECT_SPAN_NS;
        let rec = record::build(NewCommitRecord {
            tenant_hash: th,
            signal: Signal::Logs,
            shard: SHARD,
            writer_id,
            writer_epoch: epoch,
            writer_seq: obj.seq,
            object_size: obj.bytes.len() as u64,
            content_hash,
            sample_count: obj.records,
            series_count: obj.streams,
            min_event_ts_ns: obj.min_ts,
            max_event_ts_ns: obj.max_ts,
            min_ingest_ts_ns: created,
            max_ingest_ts_ns: created,
            segment_format_version: u32::from(ravel_logseg::footer::VERSION),
            created_unix_ns: created,
            ingest_hour_bucket: HOUR,
        })
        .expect("commit record");
        let commit_key = keys::commit_key_for_record(&rec).expect("commit key");
        store
            .put(&commit_key, record::encode(&rec), PutOptions::default())
            .await
            .expect("put commit record");
    }
}

// ---------------------------------------------------------------------------
// Shape read back from the written objects.

fn spread(values: &mut [u64]) -> Value {
    values.sort_unstable();
    if values.is_empty() {
        return json!(null);
    }
    let sum: u64 = values.iter().sum();
    json!({
        "min": values[0],
        "median": values[values.len() / 2],
        "max": values[values.len() - 1],
        "mean": sum as f64 / values.len() as f64,
        "sum": sum,
    })
}

fn verify_shape(objects: &[L0Object]) -> Value {
    let cfg = RlogConfig::default();
    let mut records = Vec::new();
    let mut streams = Vec::new();
    let mut blocks = Vec::new();
    let mut row_groups = Vec::new();
    let mut bytes = Vec::new();
    let mut span_ms = Vec::new();
    let mut per_stream = Vec::new();
    let mut union = BTreeSet::new();
    let mut contiguous = true;
    let mut prev_max: Option<i64> = None;
    for obj in objects {
        let dirs = RlogReader::<[u8]>::decode_directories(&obj.bytes[..], &cfg)
            .expect("decode directories");
        let reader = RlogReader::new(&obj.bytes[..], &cfg).expect("open L0");
        let l0 = &dirs.skip_index().l0;
        let recs: u64 = l0.iter().map(|e| u64::from(e.record_count)).sum();
        let min_ts = l0.iter().map(|e| e.min_ts).min().unwrap_or(0);
        let max_ts = l0.iter().map(|e| e.max_ts).max().unwrap_or(0);
        if let Some(p) = prev_max
            && min_ts < p
        {
            contiguous = false;
        }
        prev_max = Some(max_ts);
        let sd = dirs.stream_dir();
        for e in sd.entries() {
            union.insert(e.stream_id);
        }
        records.push(recs);
        streams.push(sd.len() as u64);
        blocks.push(l0.len() as u64);
        row_groups.push(reader.row_group_count() as u64);
        bytes.push(obj.bytes.len() as u64);
        span_ms.push(((max_ts - min_ts) / NS_PER_MS) as u64);
        per_stream.push((recs as f64 / sd.len().max(1) as f64 * 100.0).round() as u64);
    }

    // Field and body figures from the first object's decoded records.
    let sample = objects.first().map(|obj| {
        let reader = RlogReader::new(&obj.bytes[..], &cfg).expect("open L0");
        let (recs, _) = reader.scan(&Predicate::And(Vec::new())).expect("scan L0");
        let mut present: BTreeMap<String, (u64, HashSet<String>, &'static str)> = BTreeMap::new();
        let mut body_len = Vec::new();
        for r in &recs {
            body_len.push(r.body.len() as u64);
            for (k, v) in &r.attrs {
                let (kind, text) = match v {
                    AttrValue::Str(s) => ("str", s.clone()),
                    AttrValue::I64(i) => ("i64", i.to_string()),
                    other => ("other", format!("{other:?}")),
                };
                let e = present.entry(k.clone()).or_insert((0, HashSet::new(), kind));
                e.0 += 1;
                e.1.insert(text);
            }
        }
        let n = recs.len().max(1) as f64;
        let mut null_share: Vec<u64> = present
            .values()
            .map(|(c, _, _)| ((1.0 - *c as f64 / n) * 1000.0).round() as u64)
            .collect();
        let fields: Vec<Value> = present
            .iter()
            .map(|(k, (c, d, kind))| {
                json!({"field": k, "type": kind, "null_share": 1.0 - *c as f64 / n, "distinct": d.len()})
            })
            .collect();
        let str_fields = present.values().filter(|(_, _, k)| *k == "str").count();
        let int_fields = present.values().filter(|(_, _, k)| *k == "i64").count();
        json!({
            "object_index": 0,
            "records": recs.len(),
            "fields_present": present.len(),
            "string_fields": str_fields,
            "i64_fields": int_fields,
            "null_share_permille": spread(&mut null_share),
            "body_bytes": spread(&mut body_len),
            "fields": fields,
        })
    });

    json!({
        "objects": objects.len(),
        "distinct_streams_in_bucket": union.len(),
        "records_per_object": spread(&mut records),
        "streams_per_object": spread(&mut streams),
        "records_per_stream_per_object_x100": spread(&mut per_stream),
        "blocks_per_object": spread(&mut blocks),
        "row_groups_per_object": spread(&mut row_groups),
        "bytes_per_object": spread(&mut bytes),
        "ts_span_ms_per_object": spread(&mut span_ms),
        "objects_consecutive_in_time": contiguous,
        "first_object_fields": sample,
    })
}

/// The bucket's attribute workload: cells counted by the generator over
/// every record it wrote, and records per (object, stream) pair. Of the
/// generated shapes only the cluster shape has stream-constant fields, so
/// the profile shape's constant share is zero. With `--l0-dir` the cells are
/// counted from the decoded rows and the constant cells are the ones
/// constant over their whole stream ([`load_l0_objects`]).
fn workload(args: &Args, objects: &[L0Object]) -> Value {
    let mut t = CellTally::default();
    for o in objects {
        t.add(o.cells);
    }
    let ratio = |num: u64, den: u64| (den > 0).then(|| num as f64 / den as f64);
    let before = t.cells + t.omitted_constant_cells;
    let pairs: u64 = objects.iter().map(|o| o.streams).sum();
    let records: u64 = objects.iter().map(|o| o.records).sum();
    json!({
        "shape": match (args.l0_dir.is_some(), args.shape) {
            (true, _) => "l0_dir",
            (false, Shape::Profile) => "profile",
            (false, Shape::Cluster) => "cluster",
        },
        "constant_fields_dropped": args.drop_constant_fields,
        "drop_arm_empty": args.drop_constant_fields && t.omitted_constant_cells == 0,
        "records_counted": t.records,
        "cells": t.cells,
        "constant_cells": t.constant_cells,
        "omitted_constant_cells": t.omitted_constant_cells,
        "fields_per_record": ratio(t.cells, t.records),
        "constant_cell_share": ratio(t.constant_cells, t.cells),
        "fields_per_record_before_drop": ratio(before, t.records),
        "constant_cell_share_before_drop": ratio(t.constant_cells + t.omitted_constant_cells, before),
        "rows_per_stream_per_object": ratio(records, pairs),
    })
}

/// The workload figures every run reports, each exactly once.
const WORKLOAD_FIGURES: [&str; 5] = [
    "fields_per_record",
    "constant_cell_share",
    "fields_per_record_before_drop",
    "constant_cell_share_before_drop",
    "rows_per_stream_per_object",
];

/// What the cluster rule builds: 3 host fields plus 22 to 32 drawn, of which
/// 2 to 3 per-record enum and as many high-cardinality fields, so each
/// stream's constant share lies in 22/28 (0.786) to 23/27 (0.852).
const CLUSTER_FIELDS_PER_RECORD_BAND: (f64, f64) = (25.0, 35.0);
const CLUSTER_CONSTANT_SHARE_BAND: (f64, f64) = (0.78, 0.86);

/// Every `WORKLOAD_FIGURES` key present exactly once and a number; the
/// generator's record count equal to the run's `records_in`; the bands of
/// [`check_workload_bands`]. With `--drop-constant-fields`, no constant cell
/// written and, for a generated bucket, some omitted: `--l0-dir` objects with
/// no cell constant over its whole stream make an empty arm, which
/// `workload.drop_arm_empty` reports, not a failure.
fn check_workload(doc: &Value, args: &Args) -> Vec<String> {
    let mut failures = Vec::new();
    let w = &doc["workload"];
    let text = serde_json::to_string(w).unwrap_or_default();
    for key in WORKLOAD_FIGURES {
        let count = text.matches(&format!("\"{key}\":")).count();
        if count != 1 || w[key].as_f64().is_none() {
            failures.push(format!(
                "workload {key}: reported {count} times, value {}",
                w[key]
            ));
        }
    }
    if w["records_counted"].as_u64().is_none()
        || w["records_counted"].as_u64() != doc["run"]["records_in"].as_u64()
    {
        failures.push(format!(
            "workload records_counted {} != records_in {}",
            w["records_counted"], doc["run"]["records_in"]
        ));
    }
    failures.extend(check_workload_bands(w, args));
    let (constant, omitted) = (
        w["constant_cells"].as_u64(),
        w["omitted_constant_cells"].as_u64(),
    );
    let dropped_ok = if args.drop_constant_fields {
        constant == Some(0) && omitted.is_some_and(|n| n > 0 || args.l0_dir.is_some())
    } else {
        omitted == Some(0)
    };
    if !dropped_ok {
        failures.push(format!(
            "workload constant_cells {} omitted_constant_cells {} with --drop-constant-fields {}",
            w["constant_cells"], w["omitted_constant_cells"], args.drop_constant_fields
        ));
    }
    failures
}

/// The workload bands, on the `workload` section `w` of a run or census
/// document. Under `--shape cluster`, fields per record and the constant-cell
/// share (before the drop, with `--drop-constant-fields`) inside their bands.
/// With `--expect-rows-per-stream-per-object`, that figure inside the band.
fn check_workload_bands(w: &Value, args: &Args) -> Vec<String> {
    let mut failures = Vec::new();
    let mut band = |key: &str, (lo, hi): (f64, f64)| {
        if let Some(v) = w[key].as_f64()
            && !(lo..=hi).contains(&v)
        {
            failures.push(format!("workload {key} {v:.4}, band [{lo}, {hi}]"));
        }
    };
    if args.shape == Shape::Cluster {
        let (fields, share) = if args.drop_constant_fields {
            (
                "fields_per_record_before_drop",
                "constant_cell_share_before_drop",
            )
        } else {
            ("fields_per_record", "constant_cell_share")
        };
        band(fields, CLUSTER_FIELDS_PER_RECORD_BAND);
        band(share, CLUSTER_CONSTANT_SHARE_BAND);
    }
    if let Some(b) = &args.expect_rows_per_stream_per_object
        && let [lo, hi] = b[..]
    {
        band("rows_per_stream_per_object", (lo, hi));
    }
    failures
}

/// The workload checks a `--census` run applies, on its `workload` section:
/// the bands of [`check_workload_bands`], and with
/// `--expect-rows-per-stream-per-object` that figure present as a number.
fn check_census_workload(w: &Value, args: &Args) -> Vec<String> {
    let mut failures = Vec::new();
    if args.expect_rows_per_stream_per_object.is_some()
        && w["rows_per_stream_per_object"].as_f64().is_none()
    {
        failures.push(format!(
            "workload rows_per_stream_per_object {}, want a number for --expect-rows-per-stream-per-object",
            w["rows_per_stream_per_object"]
        ));
    }
    failures.extend(check_workload_bands(w, args));
    failures
}

/// The note a `--drop-constant-fields` run prints when it omitted nothing.
fn drop_arm_note(w: &Value) -> Option<&'static str> {
    (w["drop_arm_empty"] == true).then_some(
        "--drop-constant-fields omitted no cell: no cell of these objects is constant \
         over its whole stream, so this arm is empty",
    )
}

/// The shape of one written L0 object, read back from its bytes.
#[cfg(test)]
struct ObjectShape {
    records: u64,
    streams: usize,
    /// Every named field a record carries, with the value type it was seen
    /// with: the attribute fields plus `body`. A field seen with two types is
    /// recorded as "mixed".
    fields: BTreeMap<String, &'static str>,
    /// `(record_count, max_stream_ref - min_stream_ref + 1)` for each block,
    /// in block order.
    blocks: Vec<(u32, u32)>,
}

#[cfg(test)]
fn object_shape(bytes: &[u8]) -> ObjectShape {
    let cfg = RlogConfig::default();
    let dirs = RlogReader::<[u8]>::decode_directories(bytes, &cfg).expect("decode directories");
    let reader = RlogReader::new(bytes, &cfg).expect("open L0");
    let (recs, _) = reader.scan(&Predicate::And(Vec::new())).expect("scan L0");
    let mut fields: BTreeMap<String, &'static str> = BTreeMap::new();
    for r in &recs {
        fields.insert("body".to_string(), "str");
        for (k, v) in &r.attrs {
            let kind = match v {
                AttrValue::Str(_) => "str",
                AttrValue::I64(_) => "i64",
                _ => "other",
            };
            let slot = fields.entry(k.clone()).or_insert(kind);
            if *slot != kind {
                *slot = "mixed";
            }
        }
    }
    let l0 = &dirs.skip_index().l0;
    ObjectShape {
        records: recs.len() as u64,
        streams: dirs.stream_dir().len(),
        fields,
        blocks: l0
            .iter()
            .map(|e| (e.record_count, e.max_stream_ref - e.min_stream_ref + 1))
            .collect(),
    }
}

// ---------------------------------------------------------------------------
// Instrumentation: store-operation timing and captured tracing events.

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum OpKind {
    Get,
    Put,
    List,
    Head,
    Delete,
}

struct Op {
    kind: OpKind,
    key: String,
    start: Instant,
    end: Instant,
    bytes: u64,
}

struct TimingStore {
    inner: MemoryStore,
    armed: AtomicBool,
    ops: Mutex<Vec<Op>>,
}

impl TimingStore {
    fn new() -> Self {
        TimingStore {
            inner: MemoryStore::new(),
            armed: AtomicBool::new(false),
            ops: Mutex::new(Vec::new()),
        }
    }

    fn note(&self, kind: OpKind, key: &str, start: Instant, bytes: u64) {
        if self.armed.load(Ordering::Relaxed) {
            let end = Instant::now();
            self.ops.lock().expect("ops lock").push(Op {
                kind,
                key: key.to_string(),
                start,
                end,
                bytes,
            });
        }
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for TimingStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        let start = Instant::now();
        let len = data.len() as u64;
        let out = self.inner.put(key, data, opts).await;
        self.note(OpKind::Put, key, start, len);
        out
    }
    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        let start = Instant::now();
        let out = self.inner.get(key, range).await;
        let len = out.as_ref().map(|o| o.data.len() as u64).unwrap_or(0);
        self.note(OpKind::Get, key, start, len);
        out
    }
    async fn get_pinned(
        &self,
        key: &str,
        range: GetRange,
        pin: &Pin,
    ) -> Result<PinnedRead, StoreError> {
        let start = Instant::now();
        let out = self.inner.get_pinned(key, range, pin).await;
        let len = out
            .as_ref()
            .map(|o| o.outcome.data.len() as u64)
            .unwrap_or(0);
        self.note(OpKind::Get, key, start, len);
        out
    }
    async fn get_with_pin(&self, key: &str, range: GetRange) -> Result<PinnedRead, StoreError> {
        let start = Instant::now();
        let out = self.inner.get_with_pin(key, range).await;
        let len = out
            .as_ref()
            .map(|o| o.outcome.data.len() as u64)
            .unwrap_or(0);
        self.note(OpKind::Get, key, start, len);
        out
    }
    async fn pin_of(&self, key: &str) -> Result<(ObjectMeta, Pin), StoreError> {
        let start = Instant::now();
        let out = self.inner.pin_of(key).await;
        self.note(OpKind::Head, key, start, 0);
        out
    }
    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        let start = Instant::now();
        let out = self.inner.head(key).await;
        self.note(OpKind::Head, key, start, 0);
        out
    }
    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        let start = Instant::now();
        let out = self.inner.list(prefix, page).await;
        self.note(OpKind::List, prefix, start, 0);
        out
    }
    async fn list_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        page: Option<PageToken>,
    ) -> Result<ListPage, StoreError> {
        let start = Instant::now();
        let out = self.inner.list_after(prefix, start_after, page).await;
        self.note(OpKind::List, prefix, start, 0);
        out
    }
    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        let start = Instant::now();
        let out = self.inner.list_delimited(prefix).await;
        self.note(OpKind::List, prefix, start, 0);
        out
    }
    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        let start = Instant::now();
        let out = self.inner.delete(key).await;
        self.note(OpKind::Delete, key, start, 0);
        out
    }
    fn capabilities(&self) -> Capabilities {
        // multipart: false to match the refusing default `put_multipart` this
        // wrapper inherits, so every part PUT goes through `put` and is timed.
        Capabilities {
            multipart: false,
            ..self.inner.capabilities()
        }
    }
    fn observed_store_time_ns(&self) -> Option<i64> {
        self.inner.observed_store_time_ns()
    }
}

struct CapturedEvent {
    at: Instant,
    /// Process CPU when the event fired, so the windows between events have
    /// a CPU figure as well as a wall one.
    cpu_s: f64,
    level: tracing::Level,
    message: String,
    fields: BTreeMap<String, String>,
}

#[derive(Default)]
struct FieldVisitor {
    message: String,
    fields: BTreeMap<String, String>,
}

impl tracing::field::Visit for FieldVisitor {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "message" {
            self.message = value.to_string();
        } else {
            self.fields
                .insert(field.name().to_string(), value.to_string());
        }
    }
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        let text = format!("{value:?}");
        if field.name() == "message" {
            self.message = text;
        } else {
            self.fields.insert(field.name().to_string(), text);
        }
    }
}

#[derive(Clone)]
struct EventCapture {
    events: Arc<Mutex<Vec<CapturedEvent>>>,
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for EventCapture {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        let mut visitor = FieldVisitor::default();
        event.record(&mut visitor);
        let level = *event.metadata().level();
        if level <= tracing::Level::WARN {
            eprintln!("[{level}] {} {:?}", visitor.message, visitor.fields);
        }
        self.events
            .lock()
            .expect("events lock")
            .push(CapturedEvent {
                at: Instant::now(),
                cpu_s: process_cpu_s(),
                level,
                message: visitor.message,
                fields: visitor.fields,
            });
    }
}

// ---------------------------------------------------------------------------
// CPU clocks.

fn process_cpu_s() -> f64 {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::ProcessCPUTime);
    t.tv_sec as f64 + t.tv_nsec as f64 * 1e-9
}

fn thread_cpu_s() -> f64 {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
    t.tv_sec as f64 + t.tv_nsec as f64 * 1e-9
}

/// `(utime, stime)` in clock ticks from a `/proc/.../stat` line.
fn stat_ticks(text: &str) -> Option<(String, u64, u64)> {
    let open = text.find('(')?;
    let close = text.rfind(')')?;
    let comm = text.get(open + 1..close)?.to_string();
    let rest: Vec<&str> = text.get(close + 2..)?.split_whitespace().collect();
    // Fields after the comm start at field 3 (state); utime is 14, stime 15.
    let utime = rest.get(11)?.parse().ok()?;
    let stime = rest.get(12)?.parse().ok()?;
    Some((comm, utime, stime))
}

fn self_ticks() -> (u64, u64) {
    std::fs::read_to_string("/proc/self/stat")
        .ok()
        .and_then(|t| stat_ticks(&t))
        .map(|(_, u, s)| (u, s))
        .unwrap_or((0, 0))
}

fn thread_ticks() -> HashMap<String, (String, u64)> {
    let mut out = HashMap::new();
    if let Ok(dir) = std::fs::read_dir("/proc/self/task") {
        for entry in dir.flatten() {
            let tid = entry.file_name().to_string_lossy().to_string();
            if let Ok(text) = std::fs::read_to_string(entry.path().join("stat"))
                && let Some((comm, u, s)) = stat_ticks(&text)
            {
                out.insert(tid, (comm, u + s));
            }
        }
    }
    out
}

/// Linux USER_HZ, the unit of `/proc/*/stat` utime and stime.
const TICKS_PER_S: f64 = 100.0;

/// Seconds between two tick readings. A counter that reads lower the second
/// time (a thread id reused between samples) reports zero, not a wrapped u64.
fn ticks_elapsed_s(before: u64, after: u64) -> f64 {
    after.saturating_sub(before) as f64 / TICKS_PER_S
}

// ---------------------------------------------------------------------------
// Profile (profiling feature only).

#[cfg(feature = "profiling")]
mod prof {
    use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
    use std::path::PathBuf;

    use serde_json::{Value, json};

    pub const HZ: i32 = 997;
    pub const SAMPLE_LIBC_ENV: &str = "RLOG_COMPACTION_PROFILE_SAMPLE_LIBC";

    pub struct Sampler {
        guard: pprof::ProfilerGuard<'static>,
        path: PathBuf,
    }

    pub fn start() -> Option<Sampler> {
        let path = match std::env::var_os(ravel_bench::profiling::PROFILE_ENV) {
            Some(p) if !p.is_empty() => PathBuf::from(p),
            _ => return None,
        };
        #[cfg(target_arch = "x86_64")]
        {
            let exe = std::env::current_exe().expect("current exe");
            let count = ravel_bench::profiling::count_exe_fp_prologues(&exe).unwrap_or_else(|e| {
                eprintln!("profiling: {e}");
                std::process::exit(1);
            });
            if let Err(e) = ravel_bench::profiling::check_fp_prologue_count(count) {
                eprintln!("profiling: {e}");
                std::process::exit(1);
            }
        }
        // The prologue scan counts an x86-64 byte sequence; elsewhere it
        // cannot run, so the profile is taken unverified and says so.
        #[cfg(not(target_arch = "x86_64"))]
        eprintln!(
            "profiling: frame-pointer verification does not run on {}; continuing UNVERIFIED",
            std::env::consts::ARCH
        );
        // A sample whose interrupted PC sits in a blocklisted library is
        // dropped, not attributed, so the default blocklist hides CPU spent in
        // libc (memcpy, malloc). SAMPLE_LIBC_ENV=1 samples libc too, at the
        // signal-safety risk `ravel_bench::profiling` describes.
        let blocklist: &[&str] = if std::env::var(SAMPLE_LIBC_ENV).is_ok_and(|v| v == "1") {
            &["libgcc", "pthread", "vdso"]
        } else {
            &["libc", "libgcc", "pthread", "vdso"]
        };
        let guard = pprof::ProfilerGuardBuilder::default()
            .frequency(HZ)
            .blocklist(blocklist)
            .build()
            .expect("start sampler");
        eprintln!(
            "profiling: sampling at {HZ} Hz into {}, blocklist {blocklist:?}",
            path.display()
        );
        Some(Sampler { guard, path })
    }

    fn clean(name: &str) -> String {
        // Strip the `::h<16 hex>` symbol hash.
        if name.len() > 19 {
            let (head, tail) = name.split_at(name.len() - 19);
            if tail.starts_with("::h") && tail[3..].bytes().all(|b| b.is_ascii_hexdigit()) {
                return head.to_string();
            }
        }
        name.to_string()
    }

    const CATALOG: &[&str] = &[
        "rlog::load_input_catalog",
        "rlog::load_catalog_from_object",
        "rlog::load_catalogs_by_key",
        "rlog::read_bloom_scope",
        "rlog::declared_columns_from_inputs",
        "rlog::fetch_section",
    ];
    const PLAN: &[&str] = &[
        "rlog::plan_merge",
        "rlog::plan_streams::",
        "rlog::hot_split",
        "rlog::input_cursor_pricing",
        "rlog::block_decode_ceiling_bytes",
    ];
    const ENCODE: &[&str] = &[
        "rlog::PartBuilder",
        "rlog::build_writer",
        "rlog::encode_clone_job",
        "rlog::into_encoded",
        "RlogWriter",
        "ravel_logseg::writer::",
    ];
    const PUT: &[&str] = &["rlog::finalize_part", "put_part_with_ledger"];
    const DECODE: &[&str] = &[
        "rlog::decode_next_block",
        "ravel_logseg::ranged::",
        "ravel_logseg::reader::",
        "ravel_logseg::columnar_rows::",
        "ravel_logseg::columnar_batch::",
        "ravel_logseg::page::",
        "ravel_logseg::block::",
        "ravel_logseg::rlog_codec::",
        "ravel_codec::",
    ];
    const FETCH: &[&str] = &[
        "rlog::fetch_resident_groups",
        "rlog::fetch_input_range",
        "rlog::fetch_range",
        "rlog::fetch_block",
        "rlog::next_raw_block",
    ];
    const MERGE: &[&str] = &[
        "rlog::merge_catalogs",
        "rlog::run_stream_pass",
        "rlog::cursor_merge_one_stream",
        "rlog::merge_cursor_batch",
        "rlog::reservation_batches",
        "rlog::merge_stream_into_parts",
        "rlog::PartSink",
    ];

    pub const PHASES: [&str; 10] = [
        "catalog load",
        "plan",
        "zstd compression",
        "part encode (excl. zstd)",
        "part PUT",
        "block decode (incl. zstd decompress)",
        "row group fetch",
        "merge (k-way + reservation batching)",
        "compaction other (pre-merge, publish, runtime)",
        "outside compaction stack",
    ];

    fn any(names: &[String], pats: &[&str]) -> bool {
        names.iter().any(|n| pats.iter().any(|p| n.contains(p)))
    }

    /// Two-level merge levels by stack marker. Work a worker hands to another
    /// task or thread (a pipelined encode) carries no worker frame and lands
    /// in the third row.
    pub const LEVELS: [&str; 3] = [
        "level 1 (rlog::level1_worker on the stack)",
        "level 2 (rlog::level2_worker* on the stack)",
        "neither worker on the stack",
    ];

    fn level_of(names: &[String]) -> &'static str {
        if any(names, &["rlog::level1_worker"]) {
            LEVELS[0]
        } else if any(names, &["rlog::level2_worker"]) {
            LEVELS[1]
        } else {
            LEVELS[2]
        }
    }

    /// Scatter route stages (ADR-3853 S2) by stack marker; the first row
    /// that matches wins. Part encode runs on its own task, so it carries no
    /// build frame and is matched by the writer and zstd frames alone.
    pub const SCATTER_STAGES: [&str; 11] = [
        "spill: partition (scatter_spill::partition_group)",
        "spill: push (ExtentWriter::push_pieces)",
        "spill: read + decode + gather (other scatter_spill)",
        "build: part PUT",
        "build: part build + encode (writer, zstd)",
        "build: read back (load_window, ExtentReader)",
        "build: order (order_window)",
        "build: append (append_row_runs, batch take)",
        "build: cut and other (other scatter_build)",
        "route other (rlog::scatter)",
        "not on a scatter stack",
    ];

    fn scatter_stage_of(names: &[String]) -> &'static str {
        let spill = any(names, &["scatter_spill::"]);
        let build = any(names, &["scatter_build::"]);
        if spill && any(names, &["push_pieces", "ExtentWriter"]) {
            SCATTER_STAGES[1]
        } else if spill && any(names, &["partition_group"]) {
            SCATTER_STAGES[0]
        } else if spill {
            SCATTER_STAGES[2]
        } else if any(names, ENCODE) || (zstd(names, false) && !zstd(names, true)) {
            SCATTER_STAGES[4]
        } else if any(names, PUT) {
            SCATTER_STAGES[3]
        } else if build && any(names, &["load_window", "ExtentReader"]) {
            SCATTER_STAGES[5]
        } else if build && any(names, &["order_window", "WindowOrder"]) {
            SCATTER_STAGES[6]
        } else if build && any(names, &["append_row_runs", "ColumnarBatchBuilder"]) {
            SCATTER_STAGES[7]
        } else if build {
            SCATTER_STAGES[8]
        } else if any(names, &["rlog::scatter::"]) {
            SCATTER_STAGES[9]
        } else {
            SCATTER_STAGES[10]
        }
    }

    /// The spill stage's samples (the first three [`SCATTER_STAGES`]) split
    /// by what the work is; the first row that matches wins, so compression
    /// and the file write are taken before the encode that calls them, and
    /// the cell tier's builder before the run tier's builder that calls it.
    pub const SPILL_PARTS: [&str; 12] = [
        "compression (zstd, lz4)",
        "file write (ExtentWriter::flush, std::fs)",
        "payload encode: run tier (encode_run_tier)",
        "payload encode: cell tier (encode_payload)",
        "push: validate, key checks, crc, other",
        "partition: cell tier (ColumnarBatchBuilder)",
        "partition: run tier (set mapping, interning)",
        "partition: other (run index, sort)",
        "run detection and gather",
        "page decode (decompression, column decode)",
        "allocation and memcpy, not attributable",
        "spill other (fetch, plan, runtime)",
    ];

    fn spill_part_of(names: &[String]) -> &'static str {
        let leaf = names.first().map(String::as_str).unwrap_or_default();
        let push = any(names, &["push_pieces", "push_run_pieces", "ExtentWriter"]);
        let lz4 = any(names, &["lz4_flex::block::compress"]);
        if (zstd(names, false) && !zstd(names, true)) || lz4 {
            SPILL_PARTS[0]
        } else if any(
            names,
            &[
                "ExtentWriter::flush",
                "std::fs::",
                "<std::fs::File",
                "write_all",
            ],
        ) {
            SPILL_PARTS[1]
        } else if any(names, &["encode_run_tier"]) {
            SPILL_PARTS[2]
        } else if any(names, &["encode_payload"]) {
            SPILL_PARTS[3]
        } else if push {
            SPILL_PARTS[4]
        } else if any(names, &["partition_group"]) {
            if any(names, &["ColumnarBatchBuilder", "columnar_batch::"]) {
                SPILL_PARTS[5]
            } else if any(
                names,
                &["run_batch_builder::", "RunBatchBuilder", "RunAppendSource"],
            ) {
                SPILL_PARTS[6]
            } else {
                SPILL_PARTS[7]
            }
        } else if any(
            names,
            &[
                "gather_runs",
                "plan_runs",
                "run_constant",
                "ravel_logseg::gather::",
            ],
        ) {
            SPILL_PARTS[8]
        } else if zstd(names, true) || any(names, DECODE) {
            SPILL_PARTS[9]
        } else if [
            "malloc", "free", "realloc", "memcpy", "memmove", "memset", "__rust_", "alloc::",
        ]
        .iter()
        .any(|p| leaf.contains(p))
        {
            SPILL_PARTS[10]
        } else {
            SPILL_PARTS[11]
        }
    }

    fn zstd(names: &[String], decompress: bool) -> bool {
        names.iter().any(|n| {
            let l = n.to_ascii_lowercase();
            let is_zstd = l.contains("zstd") || l.contains("huf_") || l.contains("fse_");
            let is_de = l.contains("decompress") || l.contains("decode");
            is_zstd
                && (is_de == decompress)
                && (decompress
                    || l.contains("compress")
                    || l.contains("huf_")
                    || l.contains("fse_")
                    || l.contains("zstd_"))
        })
    }

    /// The phase one sample stack belongs to; the first rule that matches wins,
    /// so a nested phase (zstd inside encode, decompress inside catalog load)
    /// is taken before its enclosing one.
    fn classify(names: &[String]) -> &'static str {
        let in_compaction = any(names, &["ravel_maintain::"]);
        if !in_compaction {
            // The assembly Huffman decode loop breaks the frame-pointer chain,
            // so its samples carry no callers; zstd decompression in a
            // compaction is block (and catalog section) decode.
            if names.len() == 1 && zstd(names, true) {
                return PHASES[5];
            }
            return PHASES[9];
        }
        if any(names, CATALOG) {
            PHASES[0]
        } else if any(names, PLAN) {
            PHASES[1]
        } else if zstd(names, false) && !zstd(names, true) {
            PHASES[2]
        } else if any(names, ENCODE) {
            PHASES[3]
        } else if any(names, PUT) {
            PHASES[4]
        } else if zstd(names, true) || any(names, DECODE) {
            PHASES[5]
        } else if any(names, FETCH) {
            PHASES[6]
        } else if any(names, MERGE) {
            PHASES[7]
        } else {
            PHASES[8]
        }
    }

    fn leaf_addr(frames: &pprof::Frames) -> Option<usize> {
        frames
            .frames
            .first()
            .and_then(|f| f.first())
            .and_then(|s| s.addr)
            .map(|a| a as usize)
    }

    /// Names unsymbolized leaf addresses with `addr2line` over this binary.
    /// The unwinder leaves a leaf unnamed when it sits in a hand-written
    /// assembly routine linked into the binary (zstd's Huffman decode loop),
    /// whose local symbol it does not resolve.
    fn resolve_with_addr2line(addrs: &BTreeSet<usize>) -> HashMap<usize, String> {
        let mut out = HashMap::new();
        if addrs.is_empty() {
            return out;
        }
        let Ok(exe) = std::env::current_exe() else {
            return out;
        };
        let list: Vec<usize> = addrs.iter().copied().collect();
        let result = std::process::Command::new("addr2line")
            .arg("-f")
            .arg("-e")
            .arg(&exe)
            .args(list.iter().map(|a| format!("{a:#x}")))
            .output();
        let Ok(result) = result else {
            eprintln!("profiling: addr2line unavailable; unnamed leaves stay unknown");
            return out;
        };
        let text = String::from_utf8_lossy(&result.stdout);
        let lines: Vec<&str> = text.lines().collect();
        for (i, addr) in list.iter().enumerate() {
            let func = lines.get(i * 2).copied().unwrap_or("??");
            let place = lines.get(i * 2 + 1).copied().unwrap_or("??:0");
            let file = place.rsplit('/').next().unwrap_or(place);
            // Assembly carries line info but no function entry, so addr2line
            // names the nearest preceding C symbol; the source line is the
            // truthful name there.
            if file.contains(".S:") || file.contains(".s:") {
                out.insert(*addr, format!("asm {file} [addr2line]"));
            } else if func != "??" && !func.is_empty() {
                out.insert(*addr, format!("{func} [addr2line]"));
            }
        }
        out
    }

    /// Top inclusive frames under `max_pct`, folding a frame whose sample
    /// count equals the previous listed one into it: frames on one call chain
    /// with no other callees carry identical counts and say the same thing.
    fn distinct_chain_top(
        m: &HashMap<String, u64>,
        n: usize,
        max_pct: f64,
        total: u64,
    ) -> Vec<Value> {
        let pct = |c: u64| {
            if total == 0 {
                0.0
            } else {
                c as f64 * 100.0 / total as f64
            }
        };
        let mut v: Vec<(&String, u64)> = m
            .iter()
            .map(|(k, c)| (k, *c))
            .filter(|(_, c)| pct(*c) < max_pct)
            .collect();
        v.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
        let mut out: Vec<(String, u64, Vec<String>)> = Vec::new();
        for (name, c) in v {
            let last_count = out.last().map(|l| l.1);
            if last_count == Some(c) {
                if let Some(last) = out.last_mut() {
                    last.2.push(name.clone());
                }
            } else if out.len() == n {
                break;
            } else {
                out.push((name.clone(), c, Vec::new()));
            }
        }
        out.into_iter()
            .map(|(name, c, folded)| {
                json!({"function": name, "samples": c, "share_pct": pct(c), "folded_same_count": folded})
            })
            .collect()
    }

    pub fn finish(sampler: Sampler) -> Value {
        let report = match sampler.guard.report().build() {
            Ok(r) => r,
            Err(e) => {
                eprintln!("profiling: could not build report: {e}");
                return json!({"error": e.to_string()});
            }
        };
        let mut total: u64 = 0;
        let mut unattributed: u64 = 0;
        let mut leaf: HashMap<String, u64> = HashMap::new();
        let mut inclusive: HashMap<String, u64> = HashMap::new();
        let mut phases: BTreeMap<&'static str, u64> = BTreeMap::new();
        let mut threads: HashMap<String, u64> = HashMap::new();
        let mut zstd_decompress: u64 = 0;
        let mut unattributed_by: HashMap<String, u64> = HashMap::new();
        let mut resolved_leaf_samples: u64 = 0;
        let mut level_samples: BTreeMap<&'static str, u64> = BTreeMap::new();
        let mut level_leaf: HashMap<&'static str, HashMap<String, u64>> = HashMap::new();
        let mut scatter_samples: BTreeMap<&'static str, u64> = BTreeMap::new();
        let mut scatter_leaf: HashMap<&'static str, HashMap<String, u64>> = HashMap::new();
        let mut spill_parts: BTreeMap<&'static str, u64> = BTreeMap::new();
        let mut spill_leaf: HashMap<String, u64> = HashMap::new();
        let mut spill_part_frames: HashMap<&'static str, HashMap<String, u64>> = HashMap::new();
        let unnamed: BTreeSet<usize> = report
            .data
            .keys()
            .filter(|frames| {
                let leaf = frames
                    .frames
                    .first()
                    .and_then(|f| f.first())
                    .map(|s| s.name())
                    .unwrap_or_default();
                !ravel_bench::profiling::frame_is_attributed(&leaf)
            })
            .filter_map(leaf_addr)
            .collect();
        let resolved = resolve_with_addr2line(&unnamed);
        for (frames, count) in &report.data {
            let count = u64::try_from(*count).unwrap_or(0);
            total += count;
            // frames[0] is the innermost frame; within a frame, symbol 0 is the
            // innermost inlined function.
            let mut names: Vec<String> = frames
                .frames
                .iter()
                .flat_map(|f| f.iter().map(|s| clean(&s.name())))
                .collect();
            let mut leaf_name = names.first().cloned().unwrap_or_default();
            if !ravel_bench::profiling::frame_is_attributed(&leaf_name)
                && let Some(name) = leaf_addr(frames).and_then(|a| resolved.get(&a))
            {
                leaf_name = name.clone();
                if let Some(first) = names.first_mut() {
                    *first = name.clone();
                }
                resolved_leaf_samples += count;
            }
            if !ravel_bench::profiling::frame_is_attributed(&leaf_name) {
                unattributed += count;
                let key = format!(
                    "{} | depth {} | addr {:#x}",
                    frames.thread_name_or_id(),
                    names.len(),
                    leaf_addr(frames).unwrap_or(0)
                );
                *unattributed_by.entry(key).or_default() += count;
            }
            let level = level_of(&names);
            *level_samples.entry(level).or_default() += count;
            let stage = scatter_stage_of(&names);
            *scatter_samples.entry(stage).or_default() += count;
            if SCATTER_STAGES[..3].contains(&stage) {
                let part = spill_part_of(&names);
                *spill_parts.entry(part).or_default() += count;
                let frame = names
                    .iter()
                    .find(|n| n.contains("ravel_logseg::") || n.contains("ravel_maintain::"))
                    .cloned()
                    .unwrap_or_default();
                *spill_part_frames
                    .entry(part)
                    .or_default()
                    .entry(frame)
                    .or_default() += count;
                *spill_leaf.entry(leaf_name.clone()).or_default() += count;
            }
            *scatter_leaf
                .entry(stage)
                .or_default()
                .entry(leaf_name.clone())
                .or_default() += count;
            *level_leaf
                .entry(level)
                .or_default()
                .entry(leaf_name.clone())
                .or_default() += count;
            *leaf.entry(leaf_name).or_default() += count;
            let unique: HashSet<&String> = names.iter().collect();
            for n in unique {
                *inclusive.entry(n.clone()).or_default() += count;
            }
            *phases.entry(classify(&names)).or_default() += count;
            if classify(&names) == PHASES[5] && zstd(&names, true) {
                zstd_decompress += count;
            }
            *threads.entry(frames.thread_name_or_id()).or_default() += count;
        }
        // A failed attribution check still reports, so the unattributed
        // stacks can be read, but marks the profile and fails the run.
        let (share, attribution_error) =
            match ravel_bench::profiling::check_attribution(unattributed, total) {
                Ok(share) => (share, None),
                Err(msg) => {
                    eprintln!("profiling: {msg}");
                    let share = ravel_bench::profiling::unattributed_share(unattributed, total);
                    (share, Some(msg))
                }
            };
        match std::fs::File::create(&sampler.path) {
            Ok(file) => {
                if let Err(e) = report.flamegraph(file) {
                    eprintln!("profiling: could not write flamegraph: {e}");
                }
            }
            Err(e) => eprintln!(
                "profiling: could not create {}: {e}",
                sampler.path.display()
            ),
        }
        let pct = |c: u64| {
            if total == 0 {
                0.0
            } else {
                c as f64 * 100.0 / total as f64
            }
        };
        let top = |m: &HashMap<String, u64>, n: usize, max_pct: f64| -> Vec<Value> {
            let mut v: Vec<(&String, &u64)> =
                m.iter().filter(|(_, c)| pct(**c) < max_pct).collect();
            v.sort_by(|a, b| b.1.cmp(a.1).then(a.0.cmp(b.0)));
            v.into_iter()
                .take(n)
                .map(|(name, c)| json!({"function": name, "samples": c, "share_pct": pct(*c)}))
                .collect()
        };
        let phase_rows: Vec<Value> = PHASES
            .iter()
            .map(|p| {
                let c = phases.get(p).copied().unwrap_or(0);
                json!({"phase": p, "samples": c, "share_pct": pct(c), "cpu_s_est": c as f64 / f64::from(HZ)})
            })
            .collect();
        let level_rows: Vec<Value> = LEVELS
            .iter()
            .map(|l| {
                let c = level_samples.get(l).copied().unwrap_or(0);
                let mut leaves: Vec<(&String, u64)> = level_leaf
                    .get(l)
                    .map(|m| m.iter().map(|(k, v)| (k, *v)).collect())
                    .unwrap_or_default();
                leaves.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
                let top: Vec<Value> = leaves
                    .into_iter()
                    .take(15)
                    .map(|(name, n)| {
                        json!({
                            "function": name,
                            "samples": n,
                            "share_of_level_pct": if c == 0 { 0.0 } else { n as f64 * 100.0 / c as f64 },
                        })
                    })
                    .collect();
                json!({"level": l, "samples": c, "share_pct": pct(c), "cpu_s_est": c as f64 / f64::from(HZ), "leaf_exclusive_top15": top})
            })
            .collect();
        let scatter_rows: Vec<Value> = SCATTER_STAGES
            .iter()
            .map(|s| {
                let c = scatter_samples.get(s).copied().unwrap_or(0);
                let mut leaves: Vec<(&String, u64)> = scatter_leaf
                    .get(s)
                    .map(|m| m.iter().map(|(k, v)| (k, *v)).collect())
                    .unwrap_or_default();
                leaves.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
                let top: Vec<Value> = leaves
                    .into_iter()
                    .take(12)
                    .map(|(name, n)| {
                        json!({
                            "function": name,
                            "samples": n,
                            "share_of_stage_pct": if c == 0 { 0.0 } else { n as f64 * 100.0 / c as f64 },
                        })
                    })
                    .collect();
                json!({"stage": s, "samples": c, "share_pct": pct(c), "cpu_s_est": c as f64 / f64::from(HZ), "leaf_exclusive_top12": top})
            })
            .collect();
        let spill_samples: u64 = spill_parts.values().sum();
        let of_spill = |c: u64| {
            if spill_samples == 0 {
                0.0
            } else {
                c as f64 * 100.0 / spill_samples as f64
            }
        };
        let spill_part_rows: Vec<Value> = SPILL_PARTS
            .iter()
            .map(|p| {
                let c = spill_parts.get(p).copied().unwrap_or(0);
                let mut frames: Vec<(&String, u64)> = spill_part_frames
                    .get(p)
                    .map(|m| m.iter().map(|(k, v)| (k, *v)).collect())
                    .unwrap_or_default();
                frames.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
                let frames: Vec<Value> = frames
                    .into_iter()
                    .take(6)
                    .map(|(name, n)| json!({"function": name, "samples": n}))
                    .collect();
                json!({"part": p, "samples": c, "share_of_spill_pct": of_spill(c), "innermost_ravel_frames_top6": frames})
            })
            .collect();
        let mut spill_leaves: Vec<(&String, u64)> =
            spill_leaf.iter().map(|(k, v)| (k, *v)).collect();
        spill_leaves.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
        let spill_top: Vec<Value> = spill_leaves
            .into_iter()
            .take(15)
            .map(|(name, n)| json!({"function": name, "samples": n, "share_of_spill_pct": of_spill(n)}))
            .collect();
        let mut thread_rows: Vec<(String, u64)> = threads.into_iter().collect();
        thread_rows.sort_by_key(|r| std::cmp::Reverse(r.1));
        json!({
            "svg": sampler.path.display().to_string(),
            "frequency_hz": HZ,
            "libc_sampled": std::env::var(SAMPLE_LIBC_ENV).is_ok_and(|v| v == "1"),
            "samples": total,
            "cpu_s_est": total as f64 / f64::from(HZ),
            "unattributed_share_pct": share * 100.0,
            "attribution_error": attribution_error,
            "leaf_samples_named_by_addr2line": resolved_leaf_samples,
            "unattributed_by_thread_depth_caller": top(&unattributed_by, 10, f64::INFINITY),
            "leaf_exclusive_top15": top(&leaf, 15, f64::INFINITY),
            "inclusive_top10_below_95pct": top(&inclusive, 10, 95.0),
            "inclusive_top10_distinct_below_95pct": distinct_chain_top(&inclusive, 10, 95.0, total),
            "inclusive_top100": top(&inclusive, 100, f64::INFINITY),
            "phases": phase_rows,
            "levels": level_rows,
            "scatter_stages": scatter_rows,
            "spill_samples": spill_samples,
            "spill_parts": spill_part_rows,
            "spill_leaf_exclusive_top15": spill_top,
            "zstd_decompress_samples_in_block_decode": zstd_decompress,
            "samples_by_thread": thread_rows.iter().take(12).map(|(t, c)| json!({"thread": t, "samples": c, "share_pct": pct(*c)})).collect::<Vec<_>>(),
        })
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        fn stack(frames: &[&str]) -> Vec<String> {
            frames.iter().map(|f| f.to_string()).collect()
        }

        /// The plan's frames live under `rlog::plan_streams`. A directory
        /// read there has a ranged-reader frame on the stack and a pricing
        /// step runs off the unit's task; both are the plan phase.
        #[test]
        fn plan_streams_stacks_are_the_plan_phase() {
            let cases = [
                vec![
                    "<ravel_logseg::ranged::RangedReader>::stream_blocks",
                    "<ravel_maintain::rlog::plan_streams::InputStreams>::read",
                    "ravel_maintain::rlog::plan_streams::plan_merge",
                ],
                vec![
                    "ravel_maintain::rlog::plan_streams::price_runs",
                    "ravel_maintain::unit_cpu::run_step",
                ],
            ];
            for frames in cases {
                assert_eq!(classify(&stack(&frames)), PHASES[1], "{frames:?}");
            }
        }

        /// Each spill part on a stack shaped as the spill's: the innermost
        /// frame first. A nested part (lz4 inside the push, the cell tier's
        /// builder inside the run tier's) is taken before its caller.
        #[test]
        fn spill_parts_take_the_nested_part_first() {
            let spill = "ravel_maintain::rlog::scatter_spill::spill_inputs";
            let push = "<ravel_maintain::rlog_scratch_extent::ExtentWriter>::push_run_pieces";
            let partition = "ravel_maintain::rlog::scatter_spill::partition_group";
            let run_builder = "<ravel_logseg::run_batch_builder::RunBatchBuilder>::append_row_runs";
            let cases = [
                (
                    vec!["lz4_flex::block::compress::compress_internal", push, spill],
                    SPILL_PARTS[0],
                ),
                (
                    vec![
                        "ravel_maintain::rlog_scratch_extent::encode_run_tier",
                        push,
                        spill,
                    ],
                    SPILL_PARTS[2],
                ),
                (
                    vec![
                        "ravel_maintain::rlog_scratch_extent::encode_payload",
                        push,
                        spill,
                    ],
                    SPILL_PARTS[3],
                ),
                (vec!["<RunLogBatch>::validate", push, spill], SPILL_PARTS[4]),
                (
                    vec![
                        "<ravel_logseg::columnar_batch::ColumnarBatchBuilder>::append_row_runs",
                        run_builder,
                        partition,
                        spill,
                    ],
                    SPILL_PARTS[5],
                ),
                (
                    vec![
                        "ravel_logseg::run_batch_builder::content_hash",
                        run_builder,
                        partition,
                        spill,
                    ],
                    SPILL_PARTS[6],
                ),
                (vec![partition, spill], SPILL_PARTS[7]),
                (
                    vec![
                        "ravel_logseg::gather::run_constant",
                        "ravel_logseg::ranged::x",
                        spill,
                    ],
                    SPILL_PARTS[8],
                ),
                (vec!["ravel_logseg::page::read_page", spill], SPILL_PARTS[9]),
                (vec!["malloc", spill], SPILL_PARTS[10]),
                (vec![spill], SPILL_PARTS[11]),
            ];
            for (frames, want) in cases {
                assert_eq!(spill_part_of(&stack(&frames)), want, "{frames:?}");
            }
        }
    }
}

// ---------------------------------------------------------------------------
// The run.

fn compactor_config(args: &Args, ledger: RequestLedger) -> (CompactorConfig, Value) {
    // Mirrors ravel-cli's build_compactor_config for `compact-bucket` with one
    // concurrent merge and the scratch knobs `args` carries.
    let mut config = CompactorConfig {
        dry_run: false,
        merge_memory_tracker: Some(MergeMemoryTracker::new()),
        scratch_dir: args.scratch_dir.clone(),
        level1_workers: args.level1_workers,
        level2_workers: args.level2_workers,
        merge_resident_ceiling_bytes: args.merge_resident_ceiling_bytes,
        format_floor: Some(ravel_ingest::FormatFloorPolicy::default()),
        ..CompactorConfig::default()
    };
    if let Some(records) = args.run_block_records {
        config.rlog_run_block_target_records = records;
    }
    if let Some(records) = args.range_records {
        config.rlog_range_records = records;
    }
    config.rlog_scatter_route = args.scatter;
    config.rlog_scatter_scratch_need_percent = args
        .scatter_scratch_need_percent
        .unwrap_or(SCATTER_SCRATCH_NEED_PERCENT);
    config.rlog_scatter_group_memory_bytes = args.scatter_group_memory_bytes;
    config.rlog_scatter_spill_workers = args.scatter_spill_workers;
    config.rlog_scatter_encode_tasks = args.scatter_encode_tasks;
    config.rlog_scatter_min_unit_rows = args.scatter_min_unit_rows;
    if args.count_index_build {
        config.count_index_build = true;
        config.count_index_scatter_build = true;
        config.count_index_report = Some(CountIndexReport::new());
    }
    let host_total = detect_host_memory_total_bytes();
    let budget = host_total.map(|total| {
        merge_memory_budget_bytes(
            host_memory_budget_bytes(total),
            config.merge_cursor_budget_bytes,
        )
    });
    let target = ResolvedL1PartMemoryTarget::resolve(
        None,
        budget,
        1,
        ravel_maintain::config::DEFAULT_CLAIM_LEASE_DURATION,
    );
    target.apply_to(&mut config);
    if let Some(bytes) = args.l1_part_memory_target_bytes {
        config.rlog_l1_part_memory_target_bytes = Some(bytes);
        config.rlog_max_l1_part_bytes = Some(bytes);
    }
    if let Some(bytes) = args.run_memory_target_bytes {
        config.rlog_run_memory_target_bytes = bytes;
    }
    if let Some(rows) = args.geometry_floor_decoded_rows {
        config.geometry_floor_decoded_rows = rows;
    }
    if let Some(level) = args.zstd_level {
        config.rlog_zstd_level = validate_rlog_zstd_level(level).expect("valid zstd level");
    }
    config.request_ledger = Some(ledger);
    let resolved = json!({
        "host_memory_total_bytes": host_total,
        "merge_memory_budget_bytes": budget,
        "l1_part_memory_target_bytes": target.bytes,
        "l1_part_memory_target_source": format!("{:?}", target.source),
        "rlog_l1_part_memory_target_bytes": config.rlog_l1_part_memory_target_bytes,
        "max_l1_part_bytes": config.max_l1_part_bytes,
        "rlog_max_l1_part_bytes": config.rlog_max_l1_part_bytes,
        "rlog_zstd_level": config.rlog_zstd_level,
        "merge_cursor_budget_bytes": config.merge_cursor_budget_bytes,
        "merge_resident_ceiling_bytes": config.merge_resident_ceiling_bytes,
        "input_read_concurrency": config.input_read_concurrency,
        "scratch_dir": config.scratch_dir.as_ref().map(|p| p.display().to_string()),
        "level1_workers": config.level1_workers,
        "level2_workers": config.level2_workers,
        "rlog_run_block_target_records": config.rlog_run_block_target_records,
        "rlog_range_records": config.rlog_range_records,
        "rlog_run_memory_target_bytes": config.rlog_run_memory_target_bytes,
        "geometry_floor_decoded_rows": config.geometry_floor_decoded_rows,
        "unit_concurrency": config.unit_concurrency,
        "rlog_scatter_route": config.rlog_scatter_route,
        "rlog_scatter_scratch_need_percent": config.rlog_scatter_scratch_need_percent,
        "rlog_scatter_group_memory_bytes": config.rlog_scatter_group_memory_bytes,
        "rlog_scatter_spill_workers": config.rlog_scatter_spill_workers,
        "rlog_scatter_encode_tasks": config.rlog_scatter_encode_tasks,
        "rlog_scatter_min_unit_rows": config.rlog_scatter_min_unit_rows,
        "count_index_build": config.count_index_build,
        "count_index_scatter_build": config.count_index_scatter_build,
        "attribute_fields": args.fields.unwrap_or(FIELDS.len()),
        "rlog_stored_target_bytes": config.rlog_stored_target_bytes(),
        "rlog_memory_target_bytes": config.rlog_memory_target_bytes(),
        "page_choice": "Exhaustive (RlogConfig::default(); CompactorConfig has no page_choice)",
    });
    (config, resolved)
}

fn phase_requests(p: &PhaseRequests) -> Value {
    json!({"requests": p.requests, "wire_bytes_received": p.wire_bytes_received, "wire_bytes_sent": p.wire_bytes_sent})
}

/// Total wall covered by the union of `[start, end)` intervals, in seconds.
fn union_s(mut spans: Vec<(f64, f64)>) -> f64 {
    spans.sort_by(|a, b| a.0.total_cmp(&b.0));
    let mut total = 0.0;
    let mut cur: Option<(f64, f64)> = None;
    for (s, e) in spans {
        match cur {
            Some((cs, ce)) if s <= ce => cur = Some((cs, ce.max(e))),
            Some((cs, ce)) => {
                total += ce - cs;
                cur = Some((s, e));
            }
            None => cur = Some((s, e)),
        }
    }
    if let Some((cs, ce)) = cur {
        total += ce - cs;
    }
    total
}

/// The event `two_level_merge` emits once level 1 has finished, the run
/// catalogs are loaded and level 2 is planned, before level 2 merges.
const TWO_LEVEL_EVENT: &str = "rlog two-level merge (ADR-3853)";

/// Wall seconds from the call start and process CPU seconds since it, at one
/// tracing event.
#[derive(Clone, Copy, Debug)]
struct Mark {
    wall_s: f64,
    cpu_s: f64,
}

/// The two-level merge's windows, split at the compactor's events: the input
/// catalog load and bucket plan (merge started to the first read-mode
/// event), level 1 (to the two-level event; it includes the run catalog load
/// and the level-2 plan), level 2 (to merge ended) and the publish after it.
/// Every record passes through both levels, so each level's CPU per record
/// divides by the input records. A missing event leaves its windows null.
fn two_level_report(
    started: Option<Mark>,
    plan: Option<Mark>,
    two_level: Option<Mark>,
    ended: Option<Mark>,
    end: Mark,
    records: u64,
) -> Value {
    let window = |a: Option<Mark>, b: Option<Mark>| match (a, b) {
        (Some(a), Some(b)) => Some((b.wall_s - a.wall_s, b.cpu_s - a.cpu_s)),
        _ => None,
    };
    let level1 = two_level.and(window(plan, two_level));
    let level2 = two_level.and(window(two_level, ended));
    let wall = |w: Option<(f64, f64)>| w.map(|w| w.0);
    let cpu = |w: Option<(f64, f64)>| w.map(|w| w.1);
    let per_record = |w: Option<(f64, f64)>| {
        w.filter(|_| records > 0)
            .map(|w| w.1 * 1e6 / records as f64)
    };
    let share = match (level1, level2) {
        (Some(a), Some(b)) if end.cpu_s > 0.0 => Some((a.1 + b.1) / end.cpu_s),
        _ => None,
    };
    json!({
        "plan_wall_s": wall(window(started, plan)),
        "plan_cpu_s": cpu(window(started, plan)),
        "level1_wall_s": wall(level1),
        "level1_cpu_s": cpu(level1),
        "level1_cpu_us_per_record": per_record(level1),
        "level2_wall_s": wall(level2),
        "level2_cpu_s": cpu(level2),
        "level2_cpu_us_per_record": per_record(level2),
        "publish_wall_s": wall(window(ended, Some(end))),
        "publish_cpu_s": cpu(window(ended, Some(end))),
        "levels_share_of_process_cpu": share,
    })
}

/// The event the scatter route's spill emits once every input is in scratch.
const SPILL_EVENT: &str = "scatter spill wrote the unit's rows to scratch";
/// The event the scatter route emits once it has built the unit.
const BUILT_EVENT: &str = "scatter route built the unit";
/// The event the scatter route emits when it refuses the unit.
const REFUSED_EVENT: &str = "scatter route refused the unit";

/// Which merge built the bucket, read from the run's request ledger and
/// two-level events, never from the flags: `scatter` when the route published
/// records, `two_level` when the two-level merge ran, `single_level`
/// otherwise.
fn route_of(report: &RunRequestReport, two_level_events: usize) -> &'static str {
    if report.scatter_rows > 0 {
        "scatter"
    } else if report.level1_groups > 0 || two_level_events > 0 {
        "two_level"
    } else {
        "single_level"
    }
}

/// The build's own timers from the route's built event, in nanoseconds of
/// wall summed over the tasks that ran them.
#[derive(Clone, Copy, Debug, Default)]
struct BuildTimers {
    read_ns: Option<u64>,
    order_ns: Option<u64>,
    append_ns: Option<u64>,
    cut_ns: Option<u64>,
    encode_ns: Option<u64>,
    /// The writer's encode sections in `EncodeSections::fields` order, each
    /// read from the event field `encode_sections_` plus its name.
    sections: [Option<u64>; 9],
}

impl BuildTimers {
    fn from_event(e: Option<&CapturedEvent>) -> Self {
        let get = |key: &str| {
            e.and_then(|e| e.fields.get(key))
                .and_then(|v| v.parse::<u64>().ok())
        };
        let names = EncodeSections::default().fields();
        let mut sections = [None; 9];
        for (slot, (name, _)) in sections.iter_mut().zip(names) {
            *slot = get(&format!("encode_sections_{name}"));
        }
        BuildTimers {
            read_ns: get("read_ns"),
            order_ns: get("order_ns"),
            append_ns: get("append_ns"),
            cut_ns: get("cut_ns"),
            encode_ns: get("encode_ns"),
            sections,
        }
    }

    /// [`Self::from_event`], with the sections nulled when `run.count_index`
    /// reports an index built and not abandoned: indexed parts add no
    /// sections to the event.
    fn for_report(e: Option<&CapturedEvent>, count_index: Option<&Value>) -> Self {
        let mut timers = Self::from_event(e);
        if count_index.is_some_and(count_index_built) {
            timers.sections = [None; 9];
        }
        timers
    }

    /// The nine sections' sum in nanoseconds, `None` when any is absent.
    fn sections_sum_ns(&self) -> Option<u64> {
        self.sections
            .iter()
            .try_fold(0u64, |sum, s| Some(sum.saturating_add((*s)?)))
    }

    /// Share of `encode_ns` the sections leave unattributed, in percent and
    /// signed: negative when they sum to more than `encode_ns`. `None` when
    /// `encode_ns` is absent or zero or any section is absent.
    fn unattributed_pct(&self) -> Option<f64> {
        let encode = self.encode_ns.filter(|e| *e > 0)?;
        let sum = self.sections_sum_ns()?;
        Some(100.0 * (i128::from(encode) - i128::from(sum)) as f64 / encode as f64)
    }
}

/// The key a section's per-record wall figure is reported under: the field
/// name without its trailing `_ns`.
fn section_key(field: &str) -> String {
    format!(
        "build_encode_{}_wall_us_per_record",
        field.strip_suffix("_ns").unwrap_or(field)
    )
}

const SECTIONS_SUM_KEY: &str = "build_encode_sections_sum_wall_us_per_record";
const UNATTRIBUTED_KEY: &str = "build_encode_unattributed_pct";

/// The scatter route's stages, split at its events: the spill (read-mode
/// event to the spill event: the route's checks and reservation, then
/// fetch, decode, gather, partition and push to scratch), the build (spill
/// event to the built event: the post-spill checks, the window plan, read
/// back, order, append, part build, encode and part PUT, and the scratch
/// release) and the publish after the merge. Process CPU per record for each
/// window; the build's own timers are wall, summed over its tasks, per
/// record. A missing event leaves its windows null.
fn scatter_stages(
    plan: Option<Mark>,
    spill: Option<Mark>,
    built: Option<Mark>,
    ended: Option<Mark>,
    end: Mark,
    timers: BuildTimers,
    records: u64,
) -> Value {
    let window = |a: Option<Mark>, b: Option<Mark>| match (a, b) {
        (Some(a), Some(b)) => Some((b.wall_s - a.wall_s, b.cpu_s - a.cpu_s)),
        _ => None,
    };
    let per_record_us = |s: f64| (records > 0).then(|| s * 1e6 / records as f64);
    let cpu_us = |w: Option<(f64, f64)>| w.and_then(|w| per_record_us(w.1));
    let wall = |w: Option<(f64, f64)>| w.map(|w| w.0);
    let ns_us = |ns: Option<u64>| ns.and_then(|ns| per_record_us(ns as f64 * 1e-9));
    let spill_w = built.and(window(plan, spill));
    let build_w = window(spill, built);
    let share = match (spill_w, build_w) {
        (Some(a), Some(b)) if end.cpu_s > 0.0 => Some((a.1 + b.1) / end.cpu_s),
        _ => None,
    };
    let unattributed = timers.unattributed_pct();
    let mut stages = json!({
        "cpu_us_per_record": per_record_us(end.cpu_s),
        "pre_route_cpu_us_per_record": cpu_us(window(Some(Mark { wall_s: 0.0, cpu_s: 0.0 }), plan)),
        "spill_wall_s": wall(spill_w),
        "spill_cpu_us_per_record": cpu_us(spill_w),
        "build_wall_s": wall(build_w),
        "build_cpu_us_per_record": cpu_us(build_w),
        "after_build_cpu_us_per_record": cpu_us(window(built, Some(end))),
        "merge_ended_to_end_wall_s": wall(window(ended, Some(end))),
        "route_share_of_process_cpu": share,
        "build_read_wall_us_per_record": ns_us(timers.read_ns),
        "build_order_wall_us_per_record": ns_us(timers.order_ns),
        "build_append_wall_us_per_record": ns_us(timers.append_ns),
        "build_cut_wall_us_per_record": ns_us(timers.cut_ns),
        "build_encode_wall_us_per_record": ns_us(timers.encode_ns),
    });
    for ((name, _), ns) in EncodeSections::default()
        .fields()
        .iter()
        .zip(timers.sections)
    {
        stages[section_key(name)] = json!(ns_us(ns));
    }
    stages[SECTIONS_SUM_KEY] = json!(unattributed.and(ns_us(timers.sections_sum_ns())));
    stages[UNATTRIBUTED_KEY] = json!(unattributed);
    stages
}

/// The published output's identity: the L1 segment keys sorted, a blake3
/// over every `(key, bytes)` of them in that order, and one over the
/// compaction record's key and bytes. Two runs that published the same
/// objects print the same lines.
fn output_identity(parts: &[(String, Bytes)], record_key: &str, record: &[u8]) -> Value {
    let mut sorted: Vec<&(String, Bytes)> = parts.iter().collect();
    sorted.sort_by(|a, b| a.0.cmp(&b.0));
    let mut segments = blake3::Hasher::new();
    for (key, data) in &sorted {
        segments.update(&(key.len() as u64).to_le_bytes());
        segments.update(key.as_bytes());
        segments.update(&(data.len() as u64).to_le_bytes());
        segments.update(data);
    }
    let mut rec = blake3::Hasher::new();
    rec.update(&(record_key.len() as u64).to_le_bytes());
    rec.update(record_key.as_bytes());
    rec.update(&(record.len() as u64).to_le_bytes());
    rec.update(record);
    json!({
        "l1_segment_keys": sorted.iter().map(|(k, _)| k.clone()).collect::<Vec<_>>(),
        "l1_segments_blake3": segments.finalize().to_hex().to_string(),
        "compaction_record_key": record_key,
        "compaction_record_blake3": rec.finalize().to_hex().to_string(),
    })
}

/// The process's peak resident set (VmHWM), `None` off Linux.
#[cfg(target_os = "linux")]
fn peak_rss_bytes() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let rest = status.lines().find_map(|l| l.strip_prefix("VmHWM:"))?;
    let kib: u64 = rest.split_whitespace().next()?.parse().ok()?;
    Some(kib * 1024)
}

#[cfg(not(target_os = "linux"))]
fn peak_rss_bytes() -> Option<u64> {
    None
}

/// Whether `run.count_index` reports an index that was built and not abandoned.
fn count_index_built(count_index: &Value) -> bool {
    count_index["result"] == "built" && count_index.get("abandoned").is_some_and(Value::is_null)
}

/// `run.count_index`: how many results the report holds, and the first one.
/// [`check_count_index`] refuses any count but one.
fn count_index_json(results: &[CountIndexResult]) -> Value {
    let mut out = json!({
        "outputs": results.len(),
        "result": null,
        "not_built_reason": null,
        "abandoned": null,
        "terms": null,
        "share_bytes": null,
    });
    match results.first() {
        Some(CountIndexResult::Built(built)) => {
            out["result"] = json!("built");
            out["abandoned"] = json!(built.abandoned.map(|c| c.reason()));
            out["terms"] = json!(built.terms.len());
            out["share_bytes"] = json!(built.stats.share_bytes);
        }
        Some(CountIndexResult::NotBuilt { reason }) => {
            out["result"] = json!("not_built");
            out["not_built_reason"] = json!(reason);
        }
        None => {}
    }
    out
}

struct Compacted {
    report: Value,
    parts: Vec<(ravel_proto::commit::v1::CompactionPart, Bytes)>,
    input_set_hash: Vec<u8>,
    identity: ObjectIdentity,
    zstd_level: i32,
    census: Value,
}

/// Runs the copy census over the seeded inputs in sequence order, the order
/// the compactor lists them in, and renders it with the inputs' BLOCKS section
/// lengths read from the objects' own footers.
async fn copy_census(
    args: &Args,
    store: &dyn ObjectStoreBackend,
    objects: &[L0Object],
    writer_id: Uuid,
) -> Value {
    let keys: Vec<String> = objects
        .iter()
        .map(|o| data_key_of(o, writer_id, 1))
        .collect();
    let params = CensusParams {
        min_block_rows: args.census_min_rows,
        what_if: true,
        ..CensusParams::default()
    };
    let t0 = Instant::now();
    let c = rlog_copy_census::census(store, &keys, &params)
        .await
        .expect("copy census");
    let wall_s = t0.elapsed().as_secs_f64();
    let blocks_bytes: u64 = objects
        .iter()
        .map(|o| {
            ravel_logseg::footer::open(&o.bytes)
                .expect("input footer")
                .section(ravel_logseg::footer::kind::BLOCKS)
                .expect("BLOCKS section")
                .len
        })
        .sum();
    census_json(&c, &params, wall_s, blocks_bytes)
}

fn tally_json(t: &Tally) -> Value {
    json!({"blocks": t.blocks, "rows": t.rows, "bytes": t.bytes})
}

fn cost_json(c: &PhaseCost) -> Value {
    json!({"requests": c.requests, "bytes": c.bytes})
}

fn reasons_json(c: &Classification) -> Value {
    Value::Object(
        Reason::ALL
            .iter()
            .map(|r| (r.label().to_string(), tally_json(&c.reason(*r))))
            .collect(),
    )
}

fn read_cost_json(r: &ReadCost) -> Value {
    json!({
        "blocks_median": r.blocks_median,
        "blocks_p99": r.blocks_p99,
        "bytes_median": r.bytes_median,
        "bytes_p99": r.bytes_p99,
    })
}

fn window_label(w: Option<i64>) -> String {
    match w {
        None => "as_written".to_string(),
        Some(ns) => format!("{}s", ns / 1_000_000_000),
    }
}

fn stream_order_json(o: &StreamOrder) -> Value {
    json!({
        "rows": o.rows,
        "out_of_order_rows": o.out_of_order_rows,
        "out_of_order_row_share": o.out_of_order_row_share(),
        "streams": o.streams,
        "streams_out_of_order": o.streams_out_of_order,
        "max_stream_out_of_order_rows": o.max_stream_out_of_order_rows,
        "max_displacement_inputs": o.max_displacement_inputs,
        "footer_out_of_order_input_count": o.footer_out_of_order_inputs.len(),
    })
}

fn census_json(c: &CopyCensus, params: &CensusParams, wall_s: f64, blocks_bytes: u64) -> Value {
    let cl = &c.classification;
    let stream_order = c
        .what_if
        .as_ref()
        .map(|w| stream_order_json(&w.stream_order));
    let what_if = c.what_if.as_ref().map(|w| {
        json!({
            "chunk_windows": w.chunk_windows.iter().map(|cw| json!({
                "window": window_label(cw.window_ns),
                "chunks": cw.chunks,
                "copyable_row_share_by_min_rows": Value::Object(
                    cw.copyable_rows
                        .iter()
                        .map(|(m, _)| (m.to_string(), json!(cw.share(*m))))
                        .collect(),
                ),
            })).collect::<Vec<_>>(),
            "relaxed_order": {
                "slices": w.relaxed.slices,
                "copyable_row_share": w.relaxed.classification.copyable_row_share(),
                "copyable_byte_share": w.relaxed.classification.copyable_byte_share(),
                "reasons": reasons_json(&w.relaxed.classification),
                "streams": w.relaxed.streams,
                "one_stream_read_today": read_cost_json(&w.relaxed.today),
                "one_stream_read_relaxed": read_cost_json(&w.relaxed.relaxed),
                "read_bytes_basis": "stored bytes; re-encoded blocks predicted at the bucket's mean stored bytes per row, kept blocks their own",
            },
        })
    });
    json!({
        "issue": 4902,
        "min_block_rows": params.min_block_rows,
        "output_block_records": params.output_block_records,
        "wall_s": wall_s,
        "inputs": c.inputs,
        "classified_blocks": cl.total.blocks,
        "classified_rows": cl.total.rows,
        "classified_bytes": cl.total.bytes,
        "inputs_blocks_section_bytes": blocks_bytes,
        "copyable": tally_json(&cl.copyable),
        "copyable_row_share": cl.copyable_row_share(),
        "copyable_byte_share": cl.copyable_byte_share(),
        "reasons": reasons_json(cl),
        "metadata_decided_blocks": c.metadata_decided_blocks,
        "exact_blocks": c.exact_blocks,
        "exact_decoded_blocks": c.exact_decoded_blocks,
        "output_dynamic_columns": c.output_dynamic_columns,
        "output_overflow_columns": c.output_overflow_columns,
        "inputs_at_column_cap": c.inputs_at_column_cap,
        "store_cost": {
            "catalog": cost_json(&c.catalog_cost),
            "exact": cost_json(&c.exact_cost),
            "what_if": cost_json(&c.what_if_cost),
        },
        "overlap_cross_check_mismatches": c.overlap_cross_check_mismatches,
        "what_if": what_if,
        "stream_order": stream_order,
    })
}

async fn run(
    args: &Args,
    objects: &[L0Object],
    events: Arc<Mutex<Vec<CapturedEvent>>>,
) -> Compacted {
    run_tuned(args, objects, events, |_| {}).await
}

/// [`run`] with `tune` applied to the compactor config `args` resolve to,
/// for a test that needs a setting no flag carries.
async fn run_tuned(
    args: &Args,
    objects: &[L0Object],
    events: Arc<Mutex<Vec<CapturedEvent>>>,
    tune: impl FnOnce(&mut CompactorConfig),
) -> Compacted {
    let store = Arc::new(TimingStore::new());
    let writer_id = Uuid::from_u128(u128::from(args.seed) << 64 | 0x3819);
    let seed_start = Instant::now();
    seed_objects(store.as_ref(), objects, writer_id, 1).await;
    let seed_s = seed_start.elapsed().as_secs_f64();
    // Before the store is armed, so its requests stay out of the timeline.
    let census = if args.copy_census {
        copy_census(args, store.as_ref(), objects, writer_id).await
    } else {
        Value::Null
    };

    let th = TenantId::new(TENANT).hash();
    let bucket = Bucket::new(th, Signal::Logs, SHARD, HOUR);
    let clock = FixedClock::new((i64::from(HOUR) + 1) * NS_PER_HOUR + SEAL_PADDING_NS);
    let ledger = RequestLedger::new();
    let (mut config, resolved) = compactor_config(args, ledger.clone());
    tune(&mut config);

    events.lock().expect("events lock").clear();
    store.armed.store(true, Ordering::Relaxed);
    #[cfg(feature = "profiling")]
    let sampler = prof::start();
    let threads0 = thread_ticks();
    let (u0, s0) = self_ticks();
    let cpu0 = process_cpu_s();
    let t0 = Instant::now();
    let outcome = compact_bucket(store.as_ref(), &clock, &config, &bucket)
        .await
        .expect("compact_bucket");
    let wall_s = t0.elapsed().as_secs_f64();
    let cpu_s = process_cpu_s() - cpu0;
    let (u1, s1) = self_ticks();
    let threads1 = thread_ticks();
    #[cfg(feature = "profiling")]
    let profile = sampler.map(prof::finish);
    #[cfg(not(feature = "profiling"))]
    let profile: Option<Value> = None;
    store.armed.store(false, Ordering::Relaxed);
    let peak_rss = peak_rss_bytes();
    let count_index = config
        .count_index_report
        .as_ref()
        .map(|r| count_index_json(&r.take_outputs()));

    let (parts_written, publish) = match outcome {
        CompactionOutcome::Compacted { parts, publish } => (parts, publish),
        other => panic!("compaction did not compact: {other:?}"),
    };

    // Output parts, read from the published compaction record.
    let listing = ravel_maintain::read::list_bucket(store.as_ref(), &bucket)
        .await
        .expect("list bucket");
    let rec_key = listing
        .compaction_record_keys
        .first()
        .expect("a compaction record exists")
        .clone();
    let got = store
        .get(&rec_key, GetRange::Full)
        .await
        .expect("get record");
    let crec = record::decode_compaction(got.data.as_ref()).expect("decode compaction record");
    let mut parts = Vec::new();
    let mut keyed = Vec::new();
    for p in &crec.parts {
        let key = keys::reconstruct_l1_part_key(&crec, p).expect("part key");
        let data = store
            .get(&key, GetRange::Full)
            .await
            .expect("get part")
            .data;
        keyed.push((key, data.clone()));
        parts.push((p.clone(), data));
    }
    let identity = output_identity(&keyed, &rec_key, got.data.as_ref());
    drop(keyed);
    let l0_bytes: u64 = objects.iter().map(|o| o.bytes.len() as u64).sum();
    let l0_records: u64 = objects.iter().map(|o| o.records).sum();
    let l1_bytes: u64 = crec.parts.iter().map(|p| p.object_size).sum();
    let l1_records: u64 = crec.parts.iter().map(|p| p.sample_count).sum();

    // Timeline, seconds from the call.
    let rel = |t: Instant| t.saturating_duration_since(t0).as_secs_f64();
    let evs = events.lock().expect("events lock");
    let find = |needle: &str| evs.iter().find(|e| e.message.contains(needle));
    let merge_started = find("compaction merge started").map(|e| rel(e.at));
    let mode_event = find("rlog merge read mode");
    let mode_at = mode_event.map(|e| rel(e.at));
    let merge_ended = find("compaction merge ended").map(|e| rel(e.at));
    let mode = mode_event.map(|e| e.fields.clone()).unwrap_or_default();
    let mark = |e: &CapturedEvent| Mark {
        wall_s: rel(e.at),
        cpu_s: e.cpu_s - cpu0,
    };
    let two_level_events: Vec<&CapturedEvent> = evs
        .iter()
        .filter(|e| e.message.contains(TWO_LEVEL_EVENT))
        .collect();
    let two_level = two_level_report(
        find("compaction merge started").map(mark),
        mode_event.map(mark),
        two_level_events.first().map(|e| mark(e)),
        find("compaction merge ended").map(mark),
        Mark { wall_s, cpu_s },
        l0_records,
    );
    let lr = ledger.report();
    let route = route_of(&lr, two_level_events.len());
    let spill_event = find(SPILL_EVENT);
    let built_event = find(BUILT_EVENT);
    let refused_event = find(REFUSED_EVENT);
    let field_u64 = |e: Option<&CapturedEvent>, key: &str| {
        e.and_then(|e| e.fields.get(key))
            .and_then(|v| v.parse::<u64>().ok())
    };
    let l0_stored: u64 = objects.iter().map(|o| o.bytes.len() as u64).sum();
    let spill_groups = field_u64(spill_event, "groups");
    let spill_rows = field_u64(spill_event, "rows").filter(|r| *r > 0);
    let per_row = |key: &str| {
        field_u64(spill_event, key)
            .zip(spill_rows)
            .map(|(v, rows)| v as f64 / rows as f64)
    };
    let spill_shape = json!({
        "group_memory_bytes": field_u64(spill_event, "group_memory_bytes"),
        "estimate_bytes": field_u64(spill_event, "estimate_bytes"),
        "group_estimate_max_bytes": field_u64(spill_event, "group_estimate_max_bytes"),
        "decoded_heap_bytes": field_u64(spill_event, "decoded_heap_bytes"),
        "gathered_heap_bytes": field_u64(spill_event, "gathered_heap_bytes"),
        "gathered_len_bytes": field_u64(spill_event, "gathered_len_bytes"),
        "peak_group_held_bytes": field_u64(spill_event, "peak_group_held_bytes"),
        "fragment_heap_bytes": field_u64(spill_event, "fragment_heap_bytes"),
        "fragment_len_bytes": field_u64(spill_event, "fragment_len_bytes"),
        "pieces_written": field_u64(spill_event, "pieces_written"),
        "fragment_rows_min": field_u64(spill_event, "fragment_rows_min"),
        "fragment_rows_median": field_u64(spill_event, "fragment_rows_median"),
        "fragment_rows_max": field_u64(spill_event, "fragment_rows_max"),
        "fragment_pieces_min": field_u64(spill_event, "fragment_pieces_min"),
        "fragment_pieces_median": field_u64(spill_event, "fragment_pieces_median"),
        "fragment_pieces_max": field_u64(spill_event, "fragment_pieces_max"),
        "estimate_per_row": per_row("estimate_bytes"),
        "decoded_heap_per_row": per_row("decoded_heap_bytes"),
        "gathered_heap_per_row": per_row("gathered_heap_bytes"),
        "gathered_len_per_row": per_row("gathered_len_bytes"),
        "fragment_heap_per_row": per_row("fragment_heap_bytes"),
        "fragment_len_per_row": per_row("fragment_len_bytes"),
        "scratch_per_row": per_row("scratch_bytes"),
    });
    let scatter = json!({
        "spill_shape": spill_shape,
        "scatter_rows": lr.scatter_rows,
        "fallback_rows": lr.fallback_rows,
        "fallback_reason": lr.fallback_reason,
        "spill_events": evs.iter().filter(|e| e.message.contains(SPILL_EVENT)).count(),
        "built_events": evs.iter().filter(|e| e.message.contains(BUILT_EVENT)).count(),
        "refused_events": evs.iter().filter(|e| e.message.contains(REFUSED_EVENT)).count(),
        "refusal_detail": refused_event.and_then(|e| e.fields.get("detail").cloned()),
        "refusal_rows_read": refused_event.and_then(|e| e.fields.get("rows_read").cloned()),
        "spill_groups": spill_groups,
        "inputs_per_group": spill_groups
            .filter(|g| *g > 0)
            .map(|g| objects.len() as f64 / g as f64),
        "spill_workers": field_u64(spill_event, "workers"),
        "spill_rows": field_u64(spill_event, "rows"),
        "spill_fragments": field_u64(spill_event, "fragments"),
        "spill_scratch_bytes": field_u64(spill_event, "scratch_bytes"),
        "spill_run_form_cells": field_u64(spill_event, "run_form_cells"),
        "spill_cell_form_cells": field_u64(spill_event, "cell_form_cells"),
        "spill_runs": field_u64(spill_event, "runs"),
        "spill_run_sets": field_u64(spill_event, "run_sets"),
        "spill_fragment_rows_mean": field_u64(spill_event, "fragments")
            .filter(|f| *f > 0)
            .zip(spill_rows)
            .map(|(f, rows)| rows as f64 / f as f64),
        "spill_peak_tracked_bytes": field_u64(spill_event, "peak_tracked_bytes"),
        "group_memory_bytes": field_u64(built_event, "group_memory_bytes"),
        "range_workers": field_u64(built_event, "range_workers"),
        "encode_tasks": field_u64(built_event, "encode_tasks"),
        "window_budget_bytes": field_u64(built_event, "window_budget_bytes"),
        "window_peak_held_bytes": field_u64(built_event, "peak_held_bytes"),
        "window_peak_tracked_bytes": field_u64(built_event, "peak_window_tracked_bytes"),
        "window_largest_fragment_bytes": field_u64(built_event, "largest_fragment_bytes"),
        "window_fragments_past_recorded": field_u64(built_event, "fragments_past_recorded"),
        "windows": field_u64(built_event, "windows"),
        "scratch_need_bytes": field_u64(built_event, "scratch_need_bytes"),
        "inputs_stored_bytes": l0_stored,
        "scratch_over_stored": field_u64(spill_event, "scratch_bytes")
            .map(|b| b as f64 / l0_stored.max(1) as f64),
        "stages": scatter_stages(
            mode_event.map(mark),
            spill_event.map(mark),
            built_event.map(mark),
            find("compaction merge ended").map(mark),
            Mark { wall_s, cpu_s },
            BuildTimers::for_report(built_event, count_index.as_ref()),
            l0_records,
        ),
    });
    let two_level = json!({
        "two_level_events": two_level_events.len(),
        "event_fields": two_level_events.first().map(|e| e.fields.clone()),
        "split": two_level,
        "ledger": {
            "level1_groups": lr.level1_groups,
            "level1_workers": lr.level1_workers,
            "level2_workers": lr.level2_workers,
            "level2_ranges": lr.level2_ranges,
            "encode_builders": lr.encode_builders,
            "scratch_write_bytes": lr.scratch_write_bytes,
            "scratch_read_bytes": lr.scratch_read_bytes,
        },
    });
    let warnings: Vec<String> = evs
        .iter()
        .filter(|e| e.level <= tracing::Level::WARN)
        .map(|e| format!("{} {:?}", e.message, e.fields))
        .collect();
    drop(evs);

    let ops = store.ops.lock().expect("ops lock");
    let record_prefix =
        keys::commit_shard_hour_prefix(&th, Signal::Logs, SHARD, HOUR).expect("prefix");
    let mode_t = mode_at.unwrap_or(0.0);
    let ms = merge_started.unwrap_or(0.0);
    let spans = |pred: &dyn Fn(&Op) -> bool| -> (f64, u64, u64, f64, f64) {
        let sel: Vec<&Op> = ops.iter().filter(|o| pred(o)).collect();
        let v: Vec<(f64, f64)> = sel.iter().map(|o| (rel(o.start), rel(o.end))).collect();
        let first = v.iter().map(|x| x.0).fold(f64::INFINITY, f64::min);
        let last = v.iter().map(|x| x.1).fold(0.0, f64::max);
        let bytes = sel.iter().map(|o| o.bytes).sum();
        (union_s(v), sel.len() as u64, bytes, first, last)
    };
    let span_json = |s: (f64, u64, u64, f64, f64)| {
        json!({"union_wall_s": s.0, "ops": s.1, "bytes": s.2,
               "first_start_s": if s.1 == 0 { Value::Null } else { json!(s.3) },
               "last_end_s": if s.1 == 0 { Value::Null } else { json!(s.4) }})
    };
    let pre_merge_ops = spans(&|o: &Op| rel(o.start) < ms);
    let catalog_gets =
        spans(&|o: &Op| o.kind == OpKind::Get && rel(o.start) >= ms && rel(o.start) < mode_t);
    let block_gets = spans(&|o: &Op| o.kind == OpKind::Get && rel(o.start) >= mode_t);
    let part_puts = spans(&|o: &Op| o.kind == OpKind::Put && !o.key.starts_with(&record_prefix));
    let record_puts = spans(&|o: &Op| o.kind == OpKind::Put && o.key.starts_with(&record_prefix));
    let other_ops =
        spans(&|o: &Op| rel(o.start) >= ms && !matches!(o.kind, OpKind::Get | OpKind::Put));
    let part_put_sum_s: f64 = ops
        .iter()
        .filter(|o| o.kind == OpKind::Put && !o.key.starts_with(&record_prefix))
        .map(|o| o.end.saturating_duration_since(o.start).as_secs_f64())
        .sum();
    drop(ops);
    let mut scatter = scatter;
    scatter["stages"]["part_put_wall_us_per_record"] =
        json!((l0_records > 0).then(|| part_put_sum_s * 1e6 / l0_records as f64));

    // The window from the read-mode decision to the last part PUT: fetch,
    // decode, merge, encode, zstd and PUT all run inside it.
    let merge_window = (
        mode_at,
        if part_puts.1 > 0 {
            Some(part_puts.4)
        } else {
            None
        },
    );
    let timeline = json!({
        "call_start_s": 0.0,
        "merge_started_event_s": merge_started,
        "read_mode_event_s": mode_at,
        "merge_ended_event_s": merge_ended,
        "call_end_s": wall_s,
        "pre_merge_s (call start to merge-started event: listing, record reads, admission)": merge_started,
        "catalog_load_plus_plan_s (merge-started to read-mode event)": match (merge_started, mode_at) { (Some(a), Some(b)) => json!(b - a), _ => Value::Null },
        "read_mode_to_last_part_put_s": match merge_window { (Some(a), Some(b)) => json!(b - a), _ => Value::Null },
        "last_part_put_to_call_end_s": if part_puts.1 > 0 { json!(wall_s - part_puts.4) } else { Value::Null },
        "store_ops": {
            "pre_merge": span_json(pre_merge_ops),
            "catalog_gets (between merge-started and read-mode)": span_json(catalog_gets),
            "row_group_gets (after read-mode)": span_json(block_gets),
            "part_puts": span_json(part_puts),
            "record_puts": span_json(record_puts),
            "other_ops_after_merge_started": span_json(other_ops),
        },
    });

    let ledger_json = json!({
        "list": phase_requests(&lr.list),
        "record_read": phase_requests(&lr.record_read),
        "catalog_read": phase_requests(&lr.catalog_read),
        "block_read": phase_requests(&lr.block_read),
        "part_put": phase_requests(&lr.part_put),
        "publish": phase_requests(&lr.publish),
        "coordinate": phase_requests(&lr.coordinate),
        "floor_read": phase_requests(&lr.floor_read),
    });

    let mut thread_rows: Vec<(String, String, f64)> = threads1
        .iter()
        .map(|(tid, (comm, t1))| {
            let before = threads0.get(tid).map(|(_, t)| *t).unwrap_or(0);
            (tid.clone(), comm.clone(), ticks_elapsed_s(before, *t1))
        })
        .filter(|r| r.2 > 0.0)
        .collect();
    thread_rows.sort_by(|a, b| b.2.total_cmp(&a.2));
    let busiest = thread_rows.first().map(|r| r.2).unwrap_or(0.0);

    let tracker = config.merge_memory_tracker.as_ref().expect("tracker");
    let peaks = tracker.phase_peaks();
    let mut report = json!({
        "issue": 3819,
        "build": {
            "profile": if cfg!(debug_assertions) { "debug" } else { "release" },
            "profiling_feature": cfg!(feature = "profiling"),
            "jemalloc": cfg!(all(feature = "compaction-jemalloc", not(target_env = "msvc"))),
        },
        "args": format!("{args:?}"),
        "seed_wall_s": seed_s,
        "config": resolved,
        "records_in": l0_records,
        "records_out": l1_records,
        "l0_objects": objects.len(),
        "l0_bytes": l0_bytes,
        "l1_bytes": l1_bytes,
        "l1_l0_ratio": l1_bytes as f64 / l0_bytes.max(1) as f64,
        "l1_parts": crec.parts.len(),
        "l1_parts_reported_by_outcome": parts_written,
        "publish_outcome": format!("{publish:?}"),
        "l1_part_bytes": crec.parts.iter().map(|p| p.object_size).collect::<Vec<_>>(),
        "merge_read_mode": mode.get("mode").cloned(),
        "read_mode_event_fields": mode,
        "pass_count": Value::Null,
        "pass_count_note": "not exposed: compact_bucket emits no per-pass event and the ledger has no per-pass counter",
        "memory_target_flushes": tracker.memory_target_flushes(),
        "stored_target_flushes": tracker.stored_target_flushes(),
        "probes_run": tracker.probes_run(),
        "peaks": {
            "total_bytes": tracker.peak_total_bytes(),
            "resident_bytes": tracker.peak_resident_bytes(),
            "writer_bytes": tracker.peak_writer_bytes(),
            "retained_part_bytes": tracker.peak_retained_part_bytes(),
            "catalog_directory_bytes": peaks.catalog_directory_decoded_bytes,
        },
        "wall_s": wall_s,
        "process_cpu_s": cpu_s,
        "cpu_us_per_input_row": cpu_s * 1e6 / l0_records.max(1) as f64,
        "user_s (proc ticks)": ticks_elapsed_s(u0, u1),
        "sys_s (proc ticks)": ticks_elapsed_s(s0, s1),
        "cores_busy (cpu/wall)": cpu_s / wall_s,
        "records_per_s_wall": l0_records as f64 / wall_s,
        "records_per_s_per_core (records / process cpu)": l0_records as f64 / cpu_s,
        "busiest_thread_cpu_s": busiest,
        "threads_cpu_s": thread_rows.iter().take(8).map(|r| json!({"tid": r.0, "comm": r.1, "cpu_s": r.2})).collect::<Vec<_>>(),
        "timeline": timeline,
        "route": route,
        "scatter": scatter,
        "output_identity": identity,
        "two_level": two_level,
        "request_ledger": ledger_json,
        "warnings": warnings,
        "profile": profile,
    });
    // Outside the macro, which is at its recursion limit.
    report["count_index"] = json!(count_index);
    report["peak_rss_bytes"] = json!(peak_rss);
    Compacted {
        report,
        parts,
        input_set_hash: crec.input_set_hash.clone(),
        identity: ObjectIdentity {
            tenant_hash: th.0,
            shard: SHARD,
            writer_id: config.compactor_writer_id.into_bytes(),
            writer_epoch: 0,
            writer_seq: 0,
        },
        zstd_level: config.rlog_zstd_level,
        census,
    }
}

/// Re-encodes every L1 part from its decoded records with the compactor's
/// writer settings and `choice`. Returns bytes, encode CPU and whether each
/// part reproduced the published bytes.
fn reencode(c: &Compacted, choice: PageChoice) -> Value {
    let read_cfg = RlogConfig::default();
    let mut bytes = 0u64;
    let mut cpu = 0.0;
    let mut wall = 0.0;
    let mut decode_cpu = 0.0;
    let mut identical = 0usize;
    for (part, data) in &c.parts {
        let d0 = thread_cpu_s();
        let reader = RlogReader::new(&data[..], &read_cfg).expect("open L1 part");
        let (records, _) = reader
            .scan(&Predicate::And(Vec::new()))
            .expect("scan L1 part");
        decode_cpu += thread_cpu_s() - d0;
        let cfg = RlogConfig {
            zstd_level: c.zstd_level,
            page_choice: choice,
            ..RlogConfig::default()
        };
        let w0 = Instant::now();
        let c0 = thread_cpu_s();
        let mut w = RlogWriter::new(cfg, c.identity);
        for r in records {
            w.push(r).expect("push L1 record");
        }
        let (out, _) = w
            .finish_compacted_with_stats(1, c.input_set_hash.clone(), part.part_index)
            .expect("re-encode L1 part");
        cpu += thread_cpu_s() - c0;
        wall += w0.elapsed().as_secs_f64();
        bytes += out.len() as u64;
        if blake3::hash(&out).as_bytes()[..] == part.content_hash[..] {
            identical += 1;
        }
    }
    json!({
        "page_choice": format!("{choice:?}"),
        "zstd_level": c.zstd_level,
        "parts": c.parts.len(),
        "bytes": bytes,
        "encode_thread_cpu_s": cpu,
        "encode_wall_s": wall,
        "decode_thread_cpu_s": decode_cpu,
        "parts_byte_identical_to_published": identical,
    })
}

fn host_info() -> Value {
    let uname = std::fs::read_to_string("/proc/sys/kernel/osrelease").unwrap_or_default();
    let mem_kb = std::fs::read_to_string("/proc/meminfo").ok().and_then(|t| {
        t.lines()
            .find(|l| l.starts_with("MemTotal:"))
            .and_then(|l| {
                l.split_whitespace()
                    .nth(1)
                    .and_then(|v| v.parse::<u64>().ok())
            })
    });
    json!({
        "arch": std::env::consts::ARCH,
        "kernel": uname.trim(),
        "available_parallelism": std::thread::available_parallelism().map(|n| n.get()).unwrap_or(0),
        "mem_total_kib": mem_kb,
    })
}

fn f(v: &Value) -> String {
    match v {
        Value::Number(n) => {
            let x = n.as_f64().unwrap_or(0.0);
            if x.fract() == 0.0 && x.abs() < 1e15 {
                format!("{}", x as i64)
            } else {
                format!("{x:.3}")
            }
        }
        Value::Null => "-".to_string(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn print_table(doc: &Value) {
    eprint!("{}", render_table(doc));
}

fn render_table(doc: &Value) -> String {
    let r = &doc["run"];
    let mut out = String::new();
    let _ = writeln!(out, "== rlog compaction profile (issue #3819) ==");
    let _ = writeln!(out, "host: {}", doc["host"]);
    let s = &doc["shape"];
    let _ = writeln!(
        out,
        "shape: objects {} streams {} records/object {} streams/object {} blocks/object {} row groups/object {}",
        f(&s["objects"]),
        f(&s["distinct_streams_in_bucket"]),
        s["records_per_object"],
        s["streams_per_object"],
        s["blocks_per_object"],
        s["row_groups_per_object"]
    );
    let w = &doc["workload"];
    let _ = writeln!(
        out,
        "workload: shape {} constant fields dropped {} | fields/record {} (before drop {}) | constant-cell share {} (before drop {}) | rows/stream/object {}",
        f(&w["shape"]),
        f(&w["constant_fields_dropped"]),
        f(&w["fields_per_record"]),
        f(&w["fields_per_record_before_drop"]),
        f(&w["constant_cell_share"]),
        f(&w["constant_cell_share_before_drop"]),
        f(&w["rows_per_stream_per_object"])
    );
    let _ = writeln!(
        out,
        "records {} | L0 bytes {} | L1 bytes {} | L1/L0 {} | L1 parts {} | mode {}",
        f(&r["records_in"]),
        f(&r["l0_bytes"]),
        f(&r["l1_bytes"]),
        f(&r["l1_l0_ratio"]),
        f(&r["l1_parts"]),
        f(&r["merge_read_mode"])
    );
    let _ = writeln!(
        out,
        "wall {} s | process CPU {} s ({} us/input row) | busiest thread {} s | records/s/core {}",
        f(&r["wall_s"]),
        f(&r["process_cpu_s"]),
        f(&r["cpu_us_per_input_row"]),
        f(&r["busiest_thread_cpu_s"]),
        f(&r["records_per_s_per_core (records / process cpu)"])
    );
    let _ = writeln!(
        out,
        "peak RSS {} bytes | count index {}",
        f(&r["peak_rss_bytes"]),
        r["count_index"]
    );
    let tl = &r["two_level"];
    let split = &tl["split"];
    let _ = writeln!(
        out,
        "route {} | level 1 wall {} s cpu {} s ({} us/record) | level 2 wall {} s cpu {} s ({} us/record) | levels share of CPU {}",
        f(&r["route"]),
        f(&split["level1_wall_s"]),
        f(&split["level1_cpu_s"]),
        f(&split["level1_cpu_us_per_record"]),
        f(&split["level2_wall_s"]),
        f(&split["level2_cpu_s"]),
        f(&split["level2_cpu_us_per_record"]),
        f(&split["levels_share_of_process_cpu"])
    );
    if let Some(fields) = tl["event_fields"].as_object() {
        let _ = writeln!(out, "two-level event: {}", Value::Object(fields.clone()));
    }
    let lg = &tl["ledger"];
    let sc = &r["scatter"];
    let st = &sc["stages"];
    let _ = writeln!(
        out,
        "route proof: scatter_rows {} fallback_rows {} fallback_reason {} | level-1 groups {} | spill groups {} inputs/group {} spill workers {} | range workers {} (two-level {}) encode tasks {} | scratch written {} (ledger {}) over stored input {} = {} | peak tracked {} (spill {})",
        f(&sc["scatter_rows"]),
        f(&sc["fallback_rows"]),
        f(&sc["fallback_reason"]),
        f(&lg["level1_groups"]),
        f(&sc["spill_groups"]),
        f(&sc["inputs_per_group"]),
        f(&sc["spill_workers"]),
        f(&sc["range_workers"]),
        f(&lg["level2_workers"]),
        f(&sc["encode_tasks"]),
        f(&sc["spill_scratch_bytes"]),
        f(&lg["scratch_write_bytes"]),
        f(&sc["inputs_stored_bytes"]),
        f(&sc["scratch_over_stored"]),
        f(&r["peaks"]["total_bytes"]),
        f(&sc["spill_peak_tracked_bytes"]),
    );
    if !sc["spill_fragments"].is_null() {
        let _ = writeln!(
            out,
            "spill tally: fragments {} rows/fragment mean {} | run-form cells {} cell-form cells {} runs {} sets {}",
            f(&sc["spill_fragments"]),
            f(&sc["spill_fragment_rows_mean"]),
            f(&sc["spill_run_form_cells"]),
            f(&sc["spill_cell_form_cells"]),
            f(&sc["spill_runs"]),
            f(&sc["spill_run_sets"]),
        );
    }
    if !sc["refusal_detail"].is_null() {
        let _ = writeln!(
            out,
            "scatter refusal: {} (rows read {})",
            f(&sc["refusal_detail"]),
            f(&sc["refusal_rows_read"])
        );
    }
    let sh = &sc["spill_shape"];
    if !sh["estimate_bytes"].is_null() {
        let _ = writeln!(
            out,
            "spill shape: attribute fields {} (read back {}) | group memory {} | fragments {} rows/fragment min {} median {} max {} | pieces/fragment min {} median {} max {} | per row: charge estimate {} decoded heap {} gathered heap {} gathered len {} fragment heap {} fragment len {} scratch {} | largest group estimate {} peak group held {}",
            f(&r["config"]["attribute_fields"]),
            f(&doc["shape"]["first_object_fields"]["fields_present"]),
            f(&sh["group_memory_bytes"]),
            f(&sc["spill_fragments"]),
            f(&sh["fragment_rows_min"]),
            f(&sh["fragment_rows_median"]),
            f(&sh["fragment_rows_max"]),
            f(&sh["fragment_pieces_min"]),
            f(&sh["fragment_pieces_median"]),
            f(&sh["fragment_pieces_max"]),
            f(&sh["estimate_per_row"]),
            f(&sh["decoded_heap_per_row"]),
            f(&sh["gathered_heap_per_row"]),
            f(&sh["gathered_len_per_row"]),
            f(&sh["fragment_heap_per_row"]),
            f(&sh["fragment_len_per_row"]),
            f(&sh["scratch_per_row"]),
            f(&sh["group_estimate_max_bytes"]),
            f(&sh["peak_group_held_bytes"]),
        );
    }
    let _ = writeln!(
        out,
        "scatter stages (us/record): process CPU {} | spill CPU {} (wall {} s) | build CPU {} (wall {} s) | after build CPU {} | build wall timers: read {} order {} append {} cut {} encode {} | part PUT wall {}",
        f(&st["cpu_us_per_record"]),
        f(&st["spill_cpu_us_per_record"]),
        f(&st["spill_wall_s"]),
        f(&st["build_cpu_us_per_record"]),
        f(&st["build_wall_s"]),
        f(&st["after_build_cpu_us_per_record"]),
        f(&st["build_read_wall_us_per_record"]),
        f(&st["build_order_wall_us_per_record"]),
        f(&st["build_append_wall_us_per_record"]),
        f(&st["build_cut_wall_us_per_record"]),
        f(&st["build_encode_wall_us_per_record"]),
        f(&st["part_put_wall_us_per_record"]),
    );
    let sections: Vec<String> = EncodeSections::default()
        .fields()
        .iter()
        .map(|(name, _)| format!("{name} {}", f(&st[section_key(name)])))
        .collect();
    let _ = writeln!(
        out,
        "scatter encode sections (wall us/record): {} | sum {} | unattributed {} %",
        sections.join(" "),
        f(&st[SECTIONS_SUM_KEY]),
        f(&st[UNATTRIBUTED_KEY]),
    );
    let id = &r["output_identity"];
    for key in id["l1_segment_keys"].as_array().into_iter().flatten() {
        let _ = writeln!(out, "identity: segment {}", f(key));
    }
    let _ = writeln!(
        out,
        "identity: segments blake3 {}",
        f(&id["l1_segments_blake3"])
    );
    let _ = writeln!(
        out,
        "identity: record {} blake3 {}",
        f(&id["compaction_record_key"]),
        f(&id["compaction_record_blake3"])
    );
    let t = &r["timeline"];
    let _ = writeln!(out, "timeline (s from call start):");
    for k in [
        "merge_started_event_s",
        "read_mode_event_s",
        "merge_ended_event_s",
        "call_end_s",
    ] {
        let _ = writeln!(out, "  {k:<28} {}", f(&t[k]));
    }
    if let Some(ops) = t["store_ops"].as_object() {
        for (k, v) in ops {
            let _ = writeln!(
                out,
                "  {k:<50} ops {:>6} union wall {} s",
                f(&v["ops"]),
                f(&v["union_wall_s"])
            );
        }
    }
    if let Some(p) = r["profile"].as_object() {
        let _ = writeln!(
            out,
            "profile: {} samples ({} s est.), unattributed {}%",
            f(&p["samples"]),
            f(&p["cpu_s_est"]),
            f(&p["unattributed_share_pct"])
        );
        let _ = writeln!(
            out,
            "phase (profile samples)                         share%   cpu s"
        );
        for row in p["phases"].as_array().into_iter().flatten() {
            let _ = writeln!(
                out,
                "  {:<46} {:>6} {:>7}",
                f(&row["phase"]),
                f(&row["share_pct"]),
                f(&row["cpu_s_est"])
            );
        }
        for row in p["levels"].as_array().into_iter().flatten() {
            let _ = writeln!(
                out,
                "  {:<46} {:>6} {:>7}",
                f(&row["level"]),
                f(&row["share_pct"]),
                f(&row["cpu_s_est"])
            );
        }
        if r["route"] == "scatter" {
            for row in p["scatter_stages"].as_array().into_iter().flatten() {
                let _ = writeln!(
                    out,
                    "  {:<46} {:>6} {:>7}",
                    f(&row["stage"]),
                    f(&row["share_pct"]),
                    f(&row["cpu_s_est"])
                );
            }
            for row in p["scatter_stages"].as_array().into_iter().flatten() {
                if row["samples"].as_u64().unwrap_or(0) == 0 {
                    continue;
                }
                let _ = writeln!(
                    out,
                    "top leaf functions of {} (exclusive, % of stage):",
                    f(&row["stage"])
                );
                for leaf in row["leaf_exclusive_top12"].as_array().into_iter().flatten() {
                    let _ = writeln!(
                        out,
                        "  {:>6}%  {}",
                        f(&leaf["share_of_stage_pct"]),
                        f(&leaf["function"])
                    );
                }
            }
            let _ = writeln!(
                out,
                "spill stage by part ({} samples, % of spill):",
                f(&p["spill_samples"])
            );
            for row in p["spill_parts"].as_array().into_iter().flatten() {
                let _ = writeln!(
                    out,
                    "  {:<46} {:>6} {:>7}",
                    f(&row["part"]),
                    f(&row["share_of_spill_pct"]),
                    f(&row["samples"])
                );
                for fr in row["innermost_ravel_frames_top6"]
                    .as_array()
                    .into_iter()
                    .flatten()
                {
                    let _ = writeln!(
                        out,
                        "      {:>7}  {}",
                        f(&fr["samples"]),
                        f(&fr["function"])
                    );
                }
            }
            let _ = writeln!(
                out,
                "spill stage top leaf functions (exclusive, % of spill):"
            );
            for leaf in p["spill_leaf_exclusive_top15"]
                .as_array()
                .into_iter()
                .flatten()
            {
                let _ = writeln!(
                    out,
                    "  {:>6}%  {:>6}  {}",
                    f(&leaf["share_of_spill_pct"]),
                    f(&leaf["samples"]),
                    f(&leaf["function"])
                );
            }
        }
        let _ = writeln!(out, "top leaf functions (exclusive):");
        for row in p["leaf_exclusive_top15"].as_array().into_iter().flatten() {
            let _ = writeln!(
                out,
                "  {:>6}%  {}",
                f(&row["share_pct"]),
                f(&row["function"])
            );
        }
        let _ = writeln!(
            out,
            "top functions (inclusive, frames under 95% of samples, equal-count chains folded):"
        );
        for row in p["inclusive_top10_distinct_below_95pct"]
            .as_array()
            .into_iter()
            .flatten()
        {
            let _ = writeln!(
                out,
                "  {:>6}%  {}",
                f(&row["share_pct"]),
                f(&row["function"])
            );
        }
    }
    for ab in doc["page_choice_ab"].as_array().into_iter().flatten() {
        let _ = writeln!(
            out,
            "re-encode {}: bytes {} encode cpu {} s identical parts {}",
            f(&ab["page_choice"]),
            f(&ab["bytes"]),
            f(&ab["encode_thread_cpu_s"]),
            f(&ab["parts_byte_identical_to_published"])
        );
    }
    print_census(&mut out, &doc["copy_census"]);
    out
}

fn pct(v: &Value) -> String {
    v.as_f64()
        .map_or_else(|| "-".to_string(), |x| format!("{:.2}%", x * 100.0))
}

fn print_census(out: &mut String, cc: &Value) {
    if cc.is_null() {
        return;
    }
    let _ = writeln!(
        out,
        "copy census (issue #4902, min rows {}): copyable rows {} bytes {} of {} rows {} bytes in {} blocks; exact-mode blocks {} ({} decoded), cross-check mismatches {}",
        f(&cc["min_block_rows"]),
        pct(&cc["copyable_row_share"]),
        pct(&cc["copyable_byte_share"]),
        f(&cc["classified_rows"]),
        f(&cc["classified_bytes"]),
        f(&cc["classified_blocks"]),
        f(&cc["exact_blocks"]),
        f(&cc["exact_decoded_blocks"]),
        f(&cc["overlap_cross_check_mismatches"]),
    );
    let _ = writeln!(
        out,
        "  {:<16} {:>8} {:>12} {:>14}",
        "class", "blocks", "rows", "bytes"
    );
    let row = |out: &mut String, name: &str, t: &Value| {
        let _ = writeln!(
            out,
            "  {:<16} {:>8} {:>12} {:>14}",
            name,
            f(&t["blocks"]),
            f(&t["rows"]),
            f(&t["bytes"])
        );
    };
    row(out, "copyable", &cc["copyable"]);
    for (name, t) in cc["reasons"].as_object().into_iter().flatten() {
        row(out, name, t);
    }
    for (phase, c) in cc["store_cost"].as_object().into_iter().flatten() {
        let _ = writeln!(
            out,
            "  store {phase}: {} requests {} bytes",
            f(&c["requests"]),
            f(&c["bytes"])
        );
    }
    let so = &cc["stream_order"];
    if !so.is_null() {
        let _ = writeln!(
            out,
            "  stream order: out-of-order rows {} ({}) of {}, streams {} of {}, max per stream {}, max displacement {} inputs, footer-flagged inputs {}",
            f(&so["out_of_order_rows"]),
            pct(&so["out_of_order_row_share"]),
            f(&so["rows"]),
            f(&so["streams_out_of_order"]),
            f(&so["streams"]),
            f(&so["max_stream_out_of_order_rows"]),
            f(&so["max_displacement_inputs"]),
            f(&so["footer_out_of_order_input_count"]),
        );
    }
    let w = &cc["what_if"];
    if w.is_null() {
        return;
    }
    let _ = writeln!(
        out,
        "  what-if per-stream chunks, copyable row share by min chunk rows:"
    );
    let _ = writeln!(
        out,
        "  {:<12} {:>8} {:>8} {:>8} {:>8} {:>8}",
        "window", "chunks", "64", "256", "1024", "4096"
    );
    for cw in w["chunk_windows"].as_array().into_iter().flatten() {
        let s = &cw["copyable_row_share_by_min_rows"];
        let _ = writeln!(
            out,
            "  {:<12} {:>8} {:>8} {:>8} {:>8} {:>8}",
            f(&cw["window"]),
            f(&cw["chunks"]),
            pct(&s["64"]),
            pct(&s["256"]),
            pct(&s["1024"]),
            pct(&s["4096"])
        );
    }
    let r = &w["relaxed_order"];
    let _ = writeln!(
        out,
        "  what-if relaxed order: {} slices, copyable rows {} bytes {}",
        f(&r["slices"]),
        pct(&r["copyable_row_share"]),
        pct(&r["copyable_byte_share"])
    );
    for (label, key) in [
        ("today", "one_stream_read_today"),
        ("relaxed", "one_stream_read_relaxed"),
    ] {
        let c = &r[key];
        let _ = writeln!(
            out,
            "  one-stream read {label:<8} blocks median {} p99 {}, bytes median {} p99 {}",
            f(&c["blocks_median"]),
            f(&c["blocks_p99"]),
            f(&c["bytes_median"]),
            f(&c["bytes_p99"])
        );
    }
}

/// The figures `--census` reports once per minimum run length, suffixed
/// `_at_m<m>`.
const CENSUS_PER_M_FIGURES: [&str; 8] = [
    "admitted_cells",
    "admitted_column_runs",
    "a",
    "mean_run_length",
    "a_times_saving",
    "predicted_cpu_ratio",
    "constant_sets_per_8192_rows_max",
    "constant_sets_per_8192_rows_mean",
];

/// The figures `--census` reports once for the input set.
const CENSUS_FIGURES: [&str; 13] = [
    "objects",
    "rows",
    "streams",
    "stream_object_pairs",
    "runs",
    "rows_per_stream_per_object_mean",
    "rows_per_stream_per_object_median",
    "rows_per_stream_per_object_p90",
    "attribute_fields_per_row_mean",
    "run_constant_cell_share",
    "stream_constant_cell_share",
    "window_rows",
    "windows",
];

/// The set-break figures `--census` reports once
/// ([`run_census::set_breaks`] at [`run_census::SET_BREAK_MIN_RUN`]).
const SET_BREAK_FIGURES: [&str; 7] = [
    "set_break_min_run",
    "set_break_streams",
    "set_break_runs",
    "set_break_boundaries",
    "set_break_set_changes",
    "set_break_changes",
    "set_break_flips",
];

/// Every census key: [`CENSUS_FIGURES`], then each of
/// [`CENSUS_PER_M_FIGURES`] at each of [`run_census::MIN_RUN_LENGTHS`], then
/// [`SET_BREAK_FIGURES`] and the sets per stream at each of
/// [`run_census::SET_BREAK_KS`], with the columns ranked by changes and by
/// breaks.
fn census_keys() -> Vec<String> {
    let mut keys: Vec<String> = CENSUS_FIGURES.iter().map(|k| k.to_string()).collect();
    for m in run_census::MIN_RUN_LENGTHS {
        keys.extend(CENSUS_PER_M_FIGURES.iter().map(|k| format!("{k}_at_m{m}")));
    }
    keys.extend(SET_BREAK_FIGURES.iter().map(|k| k.to_string()));
    for k in run_census::SET_BREAK_KS {
        keys.push(format!("sets_per_stream_at_k{k}"));
        keys.push(format!("sets_per_stream_by_breaks_at_k{k}"));
    }
    keys
}

/// The columns [`run_census_doc`] lists under `set_break_columns` (most
/// changes first) and `set_break_columns_by_breaks` (most changes plus
/// flips first).
const SET_BREAK_TOP_COLUMNS: usize = 10;

/// The run-space census of the objects as the run would compact them,
/// decoded from their bytes, with each figure under its own key.
fn run_census_doc(objects: &[L0Object]) -> Value {
    let rows: Vec<Vec<LogRecord>> = objects
        .iter()
        .map(|o| {
            let reader = RlogReader::new(&o.bytes[..], &RlogConfig::default()).expect("open L0");
            reader.scan(&Predicate::And(Vec::new())).expect("scan L0").0
        })
        .collect();
    let c = run_census::census(
        &rows,
        &run_census::MIN_RUN_LENGTHS,
        run_census::SET_WINDOW_ROWS,
    );
    let spread = c.rows_per_stream_per_object;
    let mut doc = json!({
        "objects": c.objects,
        "rows": c.rows,
        "streams": c.streams,
        "stream_object_pairs": c.stream_object_pairs,
        "runs": c.runs,
        "rows_per_stream_per_object_mean": spread.map(|s| s.mean),
        "rows_per_stream_per_object_median": spread.map(|s| s.median),
        "rows_per_stream_per_object_p90": spread.map(|s| s.p90),
        "cells": c.cells,
        "attribute_fields_per_row_mean": c.fields_per_row,
        "run_constant_cells": c.run_constant_cells,
        "run_constant_cell_share": c.run_constant_share,
        "stream_constant_cells": c.stream_constant_cells,
        "stream_constant_cell_share": c.stream_constant_share,
        "window_rows": c.window_rows,
        "windows": c.windows,
        "model": {
            "formula": "1 - ablation_saving x (a / ablation_constant_share) x (1 - 1 / L)",
            "ablation_saving": run_census::ABLATION_SAVING,
            "ablation_constant_share": run_census::ABLATION_CONSTANT_SHARE,
        },
    });
    for f in &c.by_min_run {
        let m = f.min_run;
        doc[format!("admitted_cells_at_m{m}")] = json!(f.admitted_cells);
        doc[format!("admitted_column_runs_at_m{m}")] = json!(f.admitted_column_runs);
        doc[format!("a_at_m{m}")] = json!(f.a);
        doc[format!("mean_run_length_at_m{m}")] = json!(f.mean_run_length);
        doc[format!("a_times_saving_at_m{m}")] = json!(f.a_times_saving);
        doc[format!("predicted_cpu_ratio_at_m{m}")] = json!(f.predicted_cpu_ratio);
        doc[format!("constant_sets_per_8192_rows_max_at_m{m}")] = json!(f.sets_per_window_max);
        doc[format!("constant_sets_per_8192_rows_mean_at_m{m}")] = json!(f.sets_per_window_mean);
    }
    let b = run_census::set_breaks(
        &rows,
        run_census::SET_BREAK_MIN_RUN,
        &run_census::SET_BREAK_KS,
    );
    doc["set_break_min_run"] = json!(b.min_run);
    doc["set_break_streams"] = json!(b.streams);
    doc["set_break_runs"] = json!(b.runs);
    doc["set_break_boundaries"] = json!(b.boundaries);
    doc["set_break_set_changes"] = json!(b.set_changes);
    doc["set_break_changes"] = json!(b.changes);
    doc["set_break_flips"] = json!(b.flips);
    doc["set_break_columns_changing"] = json!(b.columns.len());
    doc["set_break_columns_breaking"] = json!(b.columns_by_breaks.len());
    for (k, mean) in &b.sets_per_stream {
        doc[format!("sets_per_stream_at_k{k}")] = json!(mean);
    }
    for (k, mean) in &b.sets_per_stream_by_breaks {
        doc[format!("sets_per_stream_by_breaks_at_k{k}")] = json!(mean);
    }
    let top = |columns: &[run_census::ColumnBreaks]| {
        let (mut changes, mut breaks) = (0.0, 0.0);
        Value::Array(
            columns
                .iter()
                .take(SET_BREAK_TOP_COLUMNS)
                .map(|c| {
                    changes += c.share_of_changes;
                    breaks += c.share_of_breaks;
                    json!({
                        "name": c.name,
                        "type_tag": c.type_tag,
                        "occurrence": c.occurrence,
                        "changes": c.changes,
                        "share_of_boundaries": c.share_of_boundaries,
                        "share_of_changes": c.share_of_changes,
                        "cumulative_share_of_changes": changes,
                        "flips": c.flips,
                        "share_of_breaks": c.share_of_breaks,
                        "cumulative_share_of_breaks": breaks,
                    })
                })
                .collect(),
        )
    };
    doc["set_break_columns"] = top(&b.columns);
    doc["set_break_columns_by_breaks"] = top(&b.columns_by_breaks);
    doc
}

/// Every census key present exactly once in `census` as a number (a mean
/// run length may be null when its `m` admits nothing), and the census's
/// rows equal to the objects' record count, so no decoded row went missing.
fn check_census(census: &Value, records: u64) -> Vec<String> {
    let mut failures = Vec::new();
    let text = serde_json::to_string(census).unwrap_or_default();
    for key in census_keys() {
        let count = text.matches(&format!("\"{key}\":")).count();
        let v = &census[&key];
        let null_ok = key.starts_with("mean_run_length_at_m")
            && census[key.replace("mean_run_length", "admitted_column_runs")].as_u64() == Some(0);
        if count != 1 || !(v.is_number() || (v.is_null() && null_ok)) {
            failures.push(format!("census {key}: reported {count} times, value {v}"));
        }
    }
    if census["rows"].as_u64() != Some(records) {
        failures.push(format!(
            "census rows {} != the objects' records {records}",
            census["rows"]
        ));
    }
    failures
}

/// The `--census` document and its check failures: [`check_census`] on the
/// census and [`check_census_workload`] on the workload.
fn census_report(args: &Args, objects: &[L0Object], l0_source: Value) -> (Value, Vec<String>) {
    let records: u64 = objects.iter().map(|o| o.records).sum();
    let census = run_census_doc(objects);
    let workload = workload(args, objects);
    let mut failures = check_census(&census, records);
    failures.extend(check_census_workload(&workload, args));
    let doc = json!({
        "host": host_info(),
        "l0_source": l0_source,
        "workload": workload,
        "census": census,
        "checks": {"failures": failures},
    });
    (doc, failures)
}

fn print_census_table(c: &Value) {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "census: {} objects, {} rows, {} streams, {} (object, stream) pairs, {} runs",
        f(&c["objects"]),
        f(&c["rows"]),
        f(&c["streams"]),
        f(&c["stream_object_pairs"]),
        f(&c["runs"])
    );
    let _ = writeln!(
        out,
        "  rows per stream per object mean {} median {} p90 {}; fields per row {}",
        f(&c["rows_per_stream_per_object_mean"]),
        f(&c["rows_per_stream_per_object_median"]),
        f(&c["rows_per_stream_per_object_p90"]),
        f(&c["attribute_fields_per_row_mean"])
    );
    let _ = writeln!(
        out,
        "  constant-cell share: per run {}, per whole stream {}",
        f(&c["run_constant_cell_share"]),
        f(&c["stream_constant_cell_share"])
    );
    let _ = writeln!(
        out,
        "  m   a       L       a(1-1/L) ratio   sets/8192 max mean"
    );
    for m in run_census::MIN_RUN_LENGTHS {
        let g = |k: &str| f(&c[format!("{k}_at_m{m}")]);
        let _ = writeln!(
            out,
            "  {m:<3} {:<7} {:<7} {:<8} {:<7} {} {}",
            g("a"),
            g("mean_run_length"),
            g("a_times_saving"),
            g("predicted_cpu_ratio"),
            g("constant_sets_per_8192_rows_max"),
            g("constant_sets_per_8192_rows_mean")
        );
    }
    let _ = writeln!(
        out,
        "  set breaks at m {}: {} streams, {} admitted runs, {} boundaries, {} with a changed set; {} value changes in {} columns, {} flips; {} columns change or flip",
        f(&c["set_break_min_run"]),
        f(&c["set_break_streams"]),
        f(&c["set_break_runs"]),
        f(&c["set_break_boundaries"]),
        f(&c["set_break_set_changes"]),
        f(&c["set_break_changes"]),
        f(&c["set_break_columns_changing"]),
        f(&c["set_break_flips"]),
        f(&c["set_break_columns_breaking"])
    );
    for (title, list, key) in [
        (
            "by value changes",
            "set_break_columns",
            "sets_per_stream_at_k",
        ),
        (
            "by changes plus flips",
            "set_break_columns_by_breaks",
            "sets_per_stream_by_breaks_at_k",
        ),
    ] {
        let _ = writeln!(
            out,
            "  top columns {title}: column (type#occurrence), changes, of boundaries, of changes, cumulative, flips, of breaks, cumulative"
        );
        for col in c[list].as_array().into_iter().flatten() {
            let _ = writeln!(
                out,
                "    {:<40} {:<7} {:<7} {:<7} {:<7} {:<7} {:<7} {}",
                format!(
                    "{} ({}#{})",
                    f(&col["name"]),
                    f(&col["type_tag"]),
                    f(&col["occurrence"])
                ),
                f(&col["changes"]),
                f(&col["share_of_boundaries"]),
                f(&col["share_of_changes"]),
                f(&col["cumulative_share_of_changes"]),
                f(&col["flips"]),
                f(&col["share_of_breaks"]),
                f(&col["cumulative_share_of_breaks"])
            );
        }
        let sets: Vec<String> = run_census::SET_BREAK_KS
            .iter()
            .map(|k| format!("k={k} {}", f(&c[format!("{key}{k}")])))
            .collect();
        let _ = writeln!(
            out,
            "  distinct sets per stream, top k {title} left out: {}",
            sets.join(", ")
        );
    }
    eprint!("{out}");
}

fn main() {
    let args = Args::parse();
    if let Err(e) = args.validate_knobs() {
        eprintln!("rlog_compaction_profile: {e}");
        std::process::exit(2);
    }
    if args.m2_verdict {
        std::process::exit(m2_main(&args));
    }
    let events = Arc::new(Mutex::new(Vec::new()));
    tracing_subscriber::registry()
        .with(EventCapture {
            events: Arc::clone(&events),
        })
        .with(tracing_subscriber::filter::LevelFilter::INFO)
        .init();

    let writer_id = Uuid::from_u128(u128::from(args.seed) << 64 | 0x3819);
    let gen_start = Instant::now();
    let (objects, l0_source) = match &args.l0_dir {
        Some(dir) => match load_l0_objects(&args, dir) {
            Ok(loaded) => loaded,
            Err(e) => {
                eprintln!("rlog_compaction_profile: --l0-dir {}: {e}", dir.display());
                std::process::exit(2);
            }
        },
        None => (build_objects(&args, writer_id, 1), Value::Null),
    };
    let inputs = objects.len();
    let gen_s = gen_start.elapsed().as_secs_f64();
    if args.census {
        let (doc, failures) = census_report(&args, &objects, l0_source);
        if let Some(note) = drop_arm_note(&doc["workload"]) {
            eprintln!("rlog_compaction_profile: {note}");
        }
        print_census_table(&doc["census"]);
        println!("{}", serde_json::to_string_pretty(&doc).expect("json"));
        if !failures.is_empty() {
            for f in &failures {
                eprintln!("check failed: {f}");
            }
            std::process::exit(1);
        }
        return;
    }
    let shape = verify_shape(&objects);
    let workload = workload(&args, &objects);
    if let Some(note) = drop_arm_note(&workload) {
        eprintln!("rlog_compaction_profile: {note}");
    }

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    let compacted = rt.block_on(run(&args, &objects, events));
    drop(rt);
    drop(objects);

    let page_choice_ab = if args.page_choice_ab {
        // One thread per choice; each reports its own thread CPU clock.
        let (ex, es) = std::thread::scope(|scope| {
            let ex = scope.spawn(|| reencode(&compacted, PageChoice::Exhaustive));
            let es = scope.spawn(|| reencode(&compacted, PageChoice::Estimated));
            (
                ex.join().expect("exhaustive re-encode"),
                es.join().expect("estimated re-encode"),
            )
        });
        let l0 = compacted.report["l0_bytes"].as_u64().unwrap_or(1).max(1);
        let ratio = |v: &Value| v["bytes"].as_u64().unwrap_or(0) as f64 / l0 as f64;
        let (rex, res) = (ratio(&ex), ratio(&es));
        let mut ex = ex;
        let mut es = es;
        ex["l1_l0_ratio"] = json!(rex);
        es["l1_l0_ratio"] = json!(res);
        json!([ex, es])
    } else {
        Value::Null
    };

    let mut doc = json!({
        "host": host_info(),
        "generate_wall_s": gen_s,
        "l0_source": l0_source,
        "shape": shape,
        "workload": workload,
        "run": compacted.report,
        "page_choice_ab": page_choice_ab,
        "copy_census": compacted.census,
    });
    // Lets --m2-verdict hold that the runs of a fixture came from one binary.
    doc["run"]["build"]["binary_blake3"] = json!(binary_blake3());
    let profiled = cfg!(feature = "profiling")
        && std::env::var_os(ravel_bench::profiling::PROFILE_ENV).is_some_and(|p| !p.is_empty());
    let mut failures = check_figures(&doc, inputs, args.page_choice_ab, profiled);
    failures.extend(check_route(&doc, &args));
    failures.extend(check_scatter_stages(&doc, MAX_ENCODE_UNATTRIBUTED_PCT));
    failures.extend(check_two_level(&doc, &args));
    failures.extend(check_count_index(&doc, &args));
    failures.extend(check_workload(&doc, &args));
    failures.extend(check_copy_census(&doc, args.copy_census));
    let rate = doc["run"][RATE_KEY].as_f64().unwrap_or(f64::NAN);
    let (realism, realism_failure) = realism_verdict(&args, inputs, rate);
    failures.extend(realism_failure);
    if !doc["run"]["profile"]["attribution_error"].is_null() {
        failures.push("profile attribution error".to_string());
    }
    doc["checks"] = json!({
        "realism_band_records_per_s_per_core": [REALISM_BAND.0, REALISM_BAND.1],
        "realism": realism,
        "failures": failures,
    });
    print_table(&doc);
    println!("{}", serde_json::to_string_pretty(&doc).expect("json"));
    if !failures.is_empty() {
        for f in &failures {
            eprintln!("check failed: {f}");
        }
        std::process::exit(1);
    }
}

/// Records per second per core (records over process CPU) the default
/// 230-input bucket must compact at for the run to count as a profile of the
/// production compactor rather than of a broken or starved one.
const REALISM_BAND: (f64, f64) = (8_000.0, 70_000.0);
const REALISM_INPUTS: usize = 230;
const RATE_KEY: &str = "records_per_s_per_core (records / process cpu)";

fn check_realism(records_per_s_per_core: f64) -> Result<(), String> {
    let (lo, hi) = REALISM_BAND;
    if (lo..=hi).contains(&records_per_s_per_core) {
        Ok(())
    } else {
        Err(format!(
            "realism band missed: {records_per_s_per_core:.0} records/s per core, band [{lo:.0}, {hi:.0}]"
        ))
    }
}

/// `checks.realism`, and the failure it adds when the band applies and is
/// missed.
fn realism_verdict(args: &Args, inputs: usize, rate: f64) -> (String, Option<String>) {
    if args.scatter_min_unit_rows.is_some() {
        return (
            "not applied: the band was calibrated on the single-level route".to_string(),
            None,
        );
    }
    if inputs != REALISM_INPUTS || args.l0_dir.is_some() {
        return (
            format!(
                "not applied: the band is calibrated at --inputs {REALISM_INPUTS}, this run has {inputs}"
            ),
            None,
        );
    }
    match check_realism(rate) {
        Ok(()) => ("pass".to_string(), None),
        Err(e) => (e.clone(), Some(e)),
    }
}

fn binary_blake3() -> Option<String> {
    let bytes = std::fs::read(std::env::current_exe().ok()?).ok()?;
    Some(blake3::hash(&bytes).to_hex().to_string())
}

/// The figures every run reports under `run`, each exactly once.
const RUN_FIGURES: [&str; 11] = [
    "records_in",
    "records_out",
    "l0_bytes",
    "l1_bytes",
    "l1_l0_ratio",
    "l1_parts",
    "merge_read_mode",
    "wall_s",
    "process_cpu_s",
    "cpu_us_per_input_row",
    RATE_KEY,
];

/// Every figure the run is meant to report must be present exactly once and
/// non-null. Presence is counted on the serialized output, so a key emitted
/// at two places in `run` fails as surely as a missing one.
/// With `--copy-census`: `classified_rows` and `classified_bytes` each appear
/// exactly once, the rows equal `records_in` and the bytes equal the inputs'
/// BLOCKS section lengths read from their footers; the copyable and per-reason
/// tallies sum to them; and the all-rows overlap cross-check found no
/// disagreement.
fn check_copy_census(doc: &Value, enabled: bool) -> Vec<String> {
    let cc = &doc["copy_census"];
    if !enabled {
        return Vec::new();
    }
    if cc.is_null() {
        return vec!["copy census: --copy-census set but no copy_census reported".to_string()];
    }
    let mut failures = Vec::new();
    let text = serde_json::to_string(cc).unwrap_or_default();
    for key in ["classified_rows", "classified_bytes"] {
        let count = text.matches(&format!("\"{key}\":")).count();
        if count != 1 || cc[key].as_u64().is_none() {
            failures.push(format!(
                "copy census {key}: reported {count} times, value {}",
                cc[key]
            ));
        }
    }
    let pairs = [
        (
            "classified_rows",
            &cc["classified_rows"],
            &doc["run"]["records_in"],
        ),
        (
            "classified_bytes",
            &cc["classified_bytes"],
            &cc["inputs_blocks_section_bytes"],
        ),
    ];
    for (name, got, want) in pairs {
        if got.as_u64().is_none() || got.as_u64() != want.as_u64() {
            failures.push(format!("copy census {name} {got} != {want}"));
        }
    }
    for (field, total) in [("rows", "classified_rows"), ("bytes", "classified_bytes")] {
        let reasons: u64 = cc["reasons"]
            .as_object()
            .into_iter()
            .flat_map(|m| m.values())
            .filter_map(|t| t[field].as_u64())
            .sum();
        let sum = reasons + cc["copyable"][field].as_u64().unwrap_or(0);
        if Some(sum) != cc[total].as_u64() {
            failures.push(format!(
                "copy census {field}: copyable plus reasons {sum} != {total} {}",
                cc[total]
            ));
        }
    }
    if cc["overlap_cross_check_mismatches"].as_u64() != Some(0) {
        failures.push(format!(
            "copy census overlap cross-check mismatches {}",
            cc["overlap_cross_check_mismatches"]
        ));
    }
    failures
}

fn check_figures(doc: &Value, inputs: usize, page_choice_ab: bool, profiled: bool) -> Vec<String> {
    let mut failures = Vec::new();
    let run = &doc["run"];
    let text = serde_json::to_string(run).unwrap_or_default();
    for key in RUN_FIGURES {
        let quoted = serde_json::to_string(key).unwrap_or_default();
        let count = text.matches(&format!("{quoted}:")).count();
        if count != 1 || run[key].is_null() {
            failures.push(format!(
                "figure {key}: reported {count} times, value {}",
                run[key]
            ));
        }
    }
    if run["records_in"] != run["records_out"] {
        failures.push(format!(
            "records_in {} != records_out {}",
            run["records_in"], run["records_out"]
        ));
    }
    if run["l1_parts"] != run["l1_parts_reported_by_outcome"] {
        failures.push(format!(
            "l1_parts {} (compaction record) != l1_parts_reported_by_outcome {}",
            run["l1_parts"], run["l1_parts_reported_by_outcome"]
        ));
    }
    // A fresh store has no prior record, so anything but Published means the
    // run measured a converge or an abandon rather than a compaction.
    if run["publish_outcome"] != "Published" {
        failures.push(format!(
            "publish_outcome {}, want Published",
            run["publish_outcome"]
        ));
    }
    if doc["shape"]["objects"].as_u64() != Some(inputs as u64) {
        let source = match doc["l0_source"]["dir"].as_str() {
            Some(dir) => format!("the {inputs} objects read from --l0-dir {dir}"),
            None => format!("--inputs {inputs}"),
        };
        failures.push(format!(
            "shape.objects {} != {source}",
            doc["shape"]["objects"]
        ));
    }
    if page_choice_ab {
        let rows = doc["page_choice_ab"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let choices: Vec<&str> = rows
            .iter()
            .filter_map(|r| r["page_choice"].as_str())
            .collect();
        if choices != ["Exhaustive", "Estimated"] {
            failures.push(format!(
                "page_choice_ab rows {choices:?}, want Exhaustive then Estimated"
            ));
        }
        for r in rows {
            for key in ["bytes", "encode_thread_cpu_s", "l1_l0_ratio"] {
                if r[key].is_null() {
                    failures.push(format!("page_choice_ab {}: {key} absent", r["page_choice"]));
                }
            }
        }
    }
    if profiled {
        let p = &run["profile"];
        if p["samples"].as_u64().unwrap_or(0) == 0 {
            failures.push("profile: no samples".to_string());
        }
        for key in [
            "phases",
            "levels",
            "leaf_exclusive_top15",
            "inclusive_top10_distinct_below_95pct",
        ] {
            if p[key].as_array().is_none_or(Vec::is_empty) {
                failures.push(format!("profile: {key} absent or empty"));
            }
        }
    }
    failures
}

/// The figures a two-level run reports under `run.two_level.split`, each
/// exactly once.
const TWO_LEVEL_FIGURES: [&str; 7] = [
    "level1_wall_s",
    "level1_cpu_s",
    "level1_cpu_us_per_record",
    "level2_wall_s",
    "level2_cpu_s",
    "level2_cpu_us_per_record",
    "levels_share_of_process_cpu",
];

/// The share of the call's process CPU the two level windows must cover
/// together. The rest is the input catalog load, the bucket plan and the
/// publish; a share outside the band means a window was cut at the wrong
/// event.
const LEVELS_SHARE_BAND: (f64, f64) = (0.80, 1.0);

/// The largest share of `encode_ns` the nine encode sections may leave
/// unattributed. `encode_ns` times only the finish call, so what lies outside
/// the sections is that call's entry before the section clock starts (the
/// layout, the dynamic-column cap check, `cluster_order` and the routing in
/// `build`) and its return after the last lap (building the stats and
/// dropping the writer's batches); the same band `rlog_writer_path_ab` holds
/// its `MAX_UNATTRIBUTED_PCT` to for that window.
const MAX_ENCODE_UNATTRIBUTED_PCT: f64 = 5.0;

/// The scatter route's build timers: each is reported once, non-null, the
/// route built the unit in one built event, and the encode sections account
/// for `encode_ns` within `max_unattributed_pct`. With a count index built
/// and not abandoned the sections are nulled, and with one abandoned they
/// cover only the parts encoded without it: in both cases only the build
/// timers are required and the upper bound is not applied. Checks nothing on
/// another route.
fn check_scatter_stages(doc: &Value, max_unattributed_pct: f64) -> Vec<String> {
    let run = &doc["run"];
    if run["route"] != "scatter" {
        return Vec::new();
    }
    let mut failures = Vec::new();
    if run["scatter"]["built_events"].as_u64() != Some(1) {
        failures.push(format!(
            "scatter route: built_events {}, want exactly 1",
            run["scatter"]["built_events"]
        ));
    }
    let text = serde_json::to_string(run).unwrap_or_default();
    let mut keys: Vec<String> = [
        "build_read",
        "build_order",
        "build_append",
        "build_cut",
        "build_encode",
    ]
    .iter()
    .map(|k| format!("{k}_wall_us_per_record"))
    .collect();
    keys.extend(
        EncodeSections::default()
            .fields()
            .iter()
            .map(|(name, _)| section_key(name)),
    );
    keys.push(SECTIONS_SUM_KEY.to_string());
    keys.push(UNATTRIBUTED_KEY.to_string());
    // The route's build takes no encode stats from a part it indexes, so a
    // run that built an index, abandoned or not, has no complete split.
    let partial_split = run["count_index"]["result"] == "built";
    if partial_split {
        keys.truncate(5);
    }
    for key in &keys {
        let quoted = serde_json::to_string(key).unwrap_or_default();
        let count = text.matches(&format!("{quoted}:")).count();
        let value = &run["scatter"]["stages"][key.as_str()];
        if count != 1 || value.is_null() {
            failures.push(format!(
                "scatter stage {key}: reported {count} times, value {value}"
            ));
        }
    }
    if let Some(pct) = run["scatter"]["stages"][UNATTRIBUTED_KEY].as_f64() {
        if pct < 0.0 {
            failures.push(format!(
                "encode sections sum to more than encode_ns: unattributed {pct:.2} percent"
            ));
        } else if !partial_split && pct > max_unattributed_pct {
            failures.push(format!(
                "encode sections leave {pct:.2} percent of encode_ns unattributed, above {max_unattributed_pct}"
            ));
        }
    }
    failures
}

/// [`check_route`]'s failure for a scatter run the route did not wholly build.
fn route_failure(run: &Value) -> String {
    let sc = &run["scatter"];
    format!(
        "route {}: scatter_rows {} fallback_rows {} fallback_reason {} for {} records, want every record built by the scatter route",
        run["route"],
        sc["scatter_rows"],
        sc["fallback_rows"],
        sc["fallback_reason"],
        run["records_in"]
    )
}

/// The route the run report says built the bucket, against the flags. With
/// `--scatter`, the scatter route must have published every record of the
/// bucket (`scatter_rows` equal to `records_in`, `fallback_rows` zero) and the
/// resolved config must carry the route switch and the need percent given.
/// Without it, a scratch directory and a resident ceiling must have sent the
/// bucket through level 1 (`level1_groups` above zero). The figures are the
/// request ledger's, so a run whose route fell back fails whatever the flags
/// asked for. With `--scatter-min-unit-rows` the unit must also be one the
/// widening admitted: a resident or fetch-per-pass plan and the read mode
/// event's `scatter_widened` true.
fn check_route(doc: &Value, args: &Args) -> Vec<String> {
    let mut failures = Vec::new();
    let run = &doc["run"];
    let sc = &run["scatter"];
    if args.scatter {
        let records = run["records_in"].as_u64();
        let scatter_rows = sc["scatter_rows"].as_u64();
        let fallback_rows = sc["fallback_rows"].as_u64();
        if records.is_none() || scatter_rows != records || fallback_rows != Some(0) {
            failures.push(route_failure(run));
        }
        if run["config"]["rlog_scatter_route"] != true {
            failures.push(format!(
                "config rlog_scatter_route {}, want true",
                run["config"]["rlog_scatter_route"]
            ));
        }
        if let Some(want) = args.scatter_scratch_need_percent
            && run["config"]["rlog_scatter_scratch_need_percent"].as_u64() != Some(u64::from(want))
        {
            failures.push(format!(
                "config rlog_scatter_scratch_need_percent {}, want {want}",
                run["config"]["rlog_scatter_scratch_need_percent"]
            ));
        }
        if let Some(want) = args.scatter_min_unit_rows {
            if run["config"]["rlog_scatter_min_unit_rows"].as_u64() != Some(want) {
                failures.push(format!(
                    "config rlog_scatter_min_unit_rows {}, want {want}",
                    run["config"]["rlog_scatter_min_unit_rows"]
                ));
            }
            let mode = run["merge_read_mode"].as_str();
            if !matches!(mode, Some("resident" | "fetch-per-pass")) {
                failures.push(format!(
                    "merge_read_mode {}, want resident or fetch-per-pass with --scatter-min-unit-rows",
                    run["merge_read_mode"]
                ));
            }
            let widened = &run["read_mode_event_fields"]["scatter_widened"];
            if widened != "true" {
                failures.push(format!(
                    "read mode event scatter_widened {widened}, want true"
                ));
            }
        }
        // The route's own events, not the config, say which knobs it ran. A
        // run without a tracing capture has no events to check.
        let captured = sc["built_events"].as_u64().is_some_and(|n| n > 0);
        for (key, want) in [
            ("group_memory_bytes", args.scatter_group_memory_bytes),
            (
                "spill_workers",
                args.scatter_spill_workers.map(|n| n as u64),
            ),
            ("encode_tasks", args.scatter_encode_tasks.map(|n| n as u64)),
            ("range_workers", args.level2_workers.map(|n| n as u64)),
        ] {
            if let Some(want) = want
                && captured
                && sc[key].as_u64() != Some(want)
            {
                failures.push(format!("scatter {key} {}, want {want}", sc[key]));
            }
        }
    } else if args.scratch_dir.is_some() && args.merge_resident_ceiling_bytes.is_some() {
        let groups = run["two_level"]["ledger"]["level1_groups"].as_u64();
        if groups.is_none_or(|g| g == 0) {
            failures.push(format!(
                "route {}: level1_groups {}, want above zero",
                run["route"], run["two_level"]["ledger"]["level1_groups"]
            ));
        }
    }
    failures
}

/// With `--count-index-build`, exactly one output must have reported a count
/// index result.
fn check_count_index(doc: &Value, args: &Args) -> Vec<String> {
    let outputs = &doc["run"]["count_index"]["outputs"];
    if args.count_index_build && outputs.as_u64() != Some(1) {
        return vec![format!("count_index outputs {outputs}, want exactly 1")];
    }
    Vec::new()
}

/// With `--scratch-dir` set the run must have taken the two-level route
/// once, report every `TWO_LEVEL_FIGURES` key exactly once and positive, have
/// its levels cover `LEVELS_SHARE_BAND` of the process CPU, and carry every
/// knob it was given in the resolved config and, for the worker counts, in
/// the two-level event. Without a scratch directory, or with `--scatter`
/// (which [`check_route`] checks instead), nothing is checked.
fn check_two_level(doc: &Value, args: &Args) -> Vec<String> {
    let mut failures = Vec::new();
    if args.scratch_dir.is_none() || args.scatter {
        return failures;
    }
    let run = &doc["run"];
    let tl = &run["two_level"];
    if run["route"] != "two_level" || tl["two_level_events"] != 1 {
        failures.push(format!(
            "route {} with {} two-level events, want two_level with 1",
            run["route"], tl["two_level_events"]
        ));
    }
    let text = serde_json::to_string(run).unwrap_or_default();
    let split = &tl["split"];
    for key in TWO_LEVEL_FIGURES {
        let quoted = serde_json::to_string(key).unwrap_or_default();
        let count = text.matches(&format!("{quoted}:")).count();
        let value = split[key].as_f64();
        if count != 1 || value.is_none_or(|v| v.is_nan() || v <= 0.0) {
            failures.push(format!(
                "figure {key}: reported {count} times, value {}",
                split[key]
            ));
        }
    }
    if let Some(share) = split["levels_share_of_process_cpu"].as_f64() {
        let (lo, hi) = LEVELS_SHARE_BAND;
        if !(lo..=hi).contains(&share) {
            failures.push(format!(
                "levels cover {share:.3} of process CPU, band [{lo}, {hi}]"
            ));
        }
    }
    let config = &run["config"];
    let knobs = [
        ("level1_workers", args.level1_workers.map(|v| v as u64)),
        ("level2_workers", args.level2_workers.map(|v| v as u64)),
        (
            "rlog_run_block_target_records",
            args.run_block_records.map(|v| v as u64),
        ),
        ("rlog_range_records", args.range_records),
        (
            "merge_resident_ceiling_bytes",
            args.merge_resident_ceiling_bytes,
        ),
    ];
    for (field, want) in knobs {
        if let Some(want) = want
            && config[field].as_u64() != Some(want)
        {
            failures.push(format!("config {field} {}, want {want}", config[field]));
        }
    }
    for (field, want) in [
        ("level1_workers", args.level1_workers),
        ("level2_workers", args.level2_workers),
    ] {
        let got = tl["event_fields"][field]
            .as_str()
            .and_then(|v| v.parse().ok());
        if let Some(want) = want
            && got != Some(want)
        {
            failures.push(format!(
                "two-level event {field} {}, want {want}",
                tl["event_fields"][field]
            ));
        }
    }
    failures
}

// ---------------------------------------------------------------------------
// Measurement M2 of issue 5201: the verdict over saved run documents.

#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
enum M2Fixture {
    Cluster,
    ClusterIndex,
    Profile,
    Fields8,
    Cluster4x,
}

impl M2Fixture {
    fn name(self) -> &'static str {
        match self {
            M2Fixture::Cluster => "cluster",
            M2Fixture::ClusterIndex => "cluster-index",
            M2Fixture::Profile => "profile",
            M2Fixture::Fields8 => "fields8",
            M2Fixture::Cluster4x => "cluster4x",
        }
    }

    fn needs_reference(self) -> bool {
        matches!(self, M2Fixture::ClusterIndex | M2Fixture::Cluster4x)
    }

    fn pairs(self) -> usize {
        if self == M2Fixture::Cluster { 5 } else { 3 }
    }

    /// `workload.shape`, `config.attribute_fields` and `l0_objects` of the
    /// fixture's runs.
    fn bucket(self) -> (&'static str, u64, u64) {
        let all = FIELDS.len() as u64;
        match self {
            M2Fixture::Cluster | M2Fixture::ClusterIndex => ("cluster", all, 230),
            M2Fixture::Profile => ("profile", all, 230),
            M2Fixture::Fields8 => ("profile", 8, 230),
            M2Fixture::Cluster4x => ("cluster", all, 920),
        }
    }

    /// The figures the fixture's `m2` object reports, each exactly once.
    fn figures(self) -> Vec<&'static str> {
        let mut figures = M2_FIGURES.to_vec();
        match self {
            M2Fixture::ClusterIndex => figures.extend(M2_INDEX_FIGURES),
            M2Fixture::Cluster4x => figures.push("r_minus_cluster_r"),
            _ => {}
        }
        figures
    }
}

const M2_FIGURES: [&str; 10] = [
    "single_cpu_us_per_row_median",
    "scatter_cpu_us_per_row_median",
    "r",
    "single_cpu_spread",
    "scatter_cpu_spread",
    "scratch_over_stored_median",
    "peak_rss_delta_bytes",
    "block_get_ratio",
    "part_put_equal",
    "identity_equal",
];

const M2_INDEX_FIGURES: [&str; 5] = [
    "count_index_all_built",
    "single_count_index_terms",
    "scatter_count_index_terms",
    "single_index_added_cpu_us_per_row",
    "scatter_index_added_cpu_us_per_row",
];

/// Arm B's scratch need, the merge cursor budget both arms must resolve, and
/// the widest CPU spread an arm may show.
const M2_SCRATCH_NEED_PERCENT: u64 = 300;
const M2_CURSOR_BUDGET_BYTES: u64 = 21_474_836_480;
const M2_MAX_SPREAD: f64 = 0.10;

/// The bar on `r`, scatter CPU per row over single-level: HIT at or below the
/// first figure, MISS above the second, INCONCLUSIVE between.
fn m2_ratio_verdict(fixture: M2Fixture, r: f64) -> &'static str {
    let (hit, miss) = match fixture {
        M2Fixture::Fields8 => (1.00, Some(1.10)),
        M2Fixture::Profile => (0.90, None),
        _ => (0.70, Some(0.85)),
    };
    if r <= hit {
        "HIT"
    } else if miss.is_some_and(|miss| r > miss) {
        "MISS"
    } else {
        "INCONCLUSIVE"
    }
}

fn median(values: &[f64]) -> Option<f64> {
    let mut v = values.to_vec();
    v.sort_by(f64::total_cmp);
    let mid = v.len() / 2;
    match v.len() {
        0 => None,
        n if n % 2 == 1 => Some(v[mid]),
        _ => Some((v[mid - 1] + v[mid]) / 2.0),
    }
}

/// (max minus min) over median.
fn relative_spread(values: &[f64]) -> Option<f64> {
    let max = values.iter().copied().max_by(f64::total_cmp)?;
    let min = values.iter().copied().min_by(f64::total_cmp)?;
    median(values).filter(|m| *m > 0.0).map(|m| (max - min) / m)
}

/// The figure at `pointer` of every run, `None` when any run lacks it.
fn arm_figures(runs: &[&Value], pointer: &str) -> Option<Vec<f64>> {
    runs.iter()
        .map(|r| r.pointer(pointer).and_then(Value::as_f64))
        .collect()
}

fn arm_median(runs: &[&Value], pointer: &str) -> Option<f64> {
    median(&arm_figures(runs, pointer)?)
}

fn m2_figure(value: Value, predicted: Value, band: Option<(f64, f64)>, source: &str) -> Value {
    let in_band = band.map(|(lo, hi)| value.as_f64().is_some_and(|v| (lo..=hi).contains(&v)));
    json!({
        "value": value,
        "predicted": predicted,
        "band": band.map(|(lo, hi)| [json!(lo), if hi.is_finite() { json!(hi) } else { Value::Null }]),
        "source": source,
        "in_band": in_band,
    })
}

/// The figures as emitted, serialized one by one so that a name emitted twice
/// is in the text twice.
fn m2_figures_text(figures: &[(String, Value)]) -> String {
    let fields: Vec<String> = figures
        .iter()
        .map(|(key, figure)| format!("{}:{figure}", json!(key)))
        .collect();
    format!("{{{}}}", fields.join(","))
}

/// Every figure of `fixture` must be emitted exactly once with a non-null
/// value. A figure that is absent or null fails rather than reading as zero.
fn check_m2_figures(figures: &[(String, Value)], fixture: M2Fixture) -> Vec<String> {
    let text = m2_figures_text(figures);
    let mut failures = Vec::new();
    for key in fixture.figures() {
        let count = text.matches(&format!("\"{key}\":")).count();
        let value = figures
            .iter()
            .find(|(k, _)| k == key)
            .map_or(Value::Null, |(_, f)| f["value"].clone());
        if count != 1 || value.is_null() {
            failures.push(format!(
                "figure {key}: reported {count} times, value {value}"
            ));
        }
    }
    failures
}

/// The cluster fixture's figures whose band or bar turns a HIT on `r` into
/// HIT_PENDING_SURPRISE.
const M2_HELD_FIGURES: [&str; 5] = [
    "single_cpu_us_per_row_median",
    "scatter_cpu_us_per_row_median",
    "scratch_over_stored_median",
    "peak_rss_delta_bytes",
    "block_get_ratio",
];

/// Arm B was refused for scratch need at the pre-registered need percent.
fn refused_for_scratch(d: &Value) -> bool {
    d["run"]["scatter"]["fallback_reason"] == "scratch_need"
        && d["run"]["config"]["rlog_scatter_scratch_need_percent"] == M2_SCRATCH_NEED_PERCENT
}

/// Whether a run document's own checks failed nothing but the realism band and
/// `allowed`.
fn run_checks_passed(d: &Value, allowed: Option<&str>) -> bool {
    d["checks"]["failures"].as_array().is_some_and(|f| {
        f.iter().all(|x| {
            x.as_str()
                .is_some_and(|s| s.starts_with("realism band missed") || Some(s) == allowed)
        })
    })
}

/// A refused arm B run with nothing wrong beyond what the refusal itself
/// causes: the single-level route built every record, and no check of the run
/// failed other than the route check and the realism band.
fn clean_refusal(d: &Value) -> bool {
    let run = &d["run"];
    refused_for_scratch(d)
        && run["route"] == "single_level"
        && run["records_in"].is_u64()
        && run["scatter"]["scatter_rows"] == 0
        && run["scatter"]["fallback_rows"] == run["records_in"]
        && run["read_mode_event_fields"]["scatter_widened"] == "true"
        && run_checks_passed(d, Some(&route_failure(run)))
}

/// Parses a saved document, refusing one that names a key twice in one object:
/// `Value` would keep the last and drop the others silently.
fn m2_document(text: &str) -> Result<Value, String> {
    serde_json::from_str::<UniqueKeys>(text).map_err(|e| e.to_string())?;
    serde_json::from_str(text).map_err(|e| e.to_string())
}

/// Deserializes any JSON in which every object's keys are distinct.
struct UniqueKeys;

impl<'de> serde::Deserialize<'de> for UniqueKeys {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(UniqueKeys)
    }
}

impl<'de> serde::de::Visitor<'de> for UniqueKeys {
    type Value = UniqueKeys;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("JSON")
    }

    fn visit_bool<E>(self, _: bool) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_i64<E>(self, _: i64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_u64<E>(self, _: u64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_f64<E>(self, _: f64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_str<E>(self, _: &str) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_unit<E>(self) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self, A::Error> {
        while seq.next_element::<UniqueKeys>()?.is_some() {}
        Ok(self)
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Self, A::Error> {
        let mut seen = BTreeSet::new();
        while let Some(key) = map.next_key::<String>()? {
            if seen.contains(&key) {
                return Err(serde::de::Error::custom(format!(
                    "key {key:?} appears twice in one object"
                )));
            }
            seen.insert(key);
            map.next_value::<UniqueKeys>()?;
        }
        Ok(self)
    }
}

/// The `m2` document over the two arms' saved run documents, each with the
/// name it is reported under, paired in order.
fn m2_report(
    fixture: M2Fixture,
    single: &[(String, Value)],
    scatter: &[(String, Value)],
    reference: Option<&Value>,
) -> Value {
    let a: Vec<&Value> = single.iter().map(|(_, d)| &d["run"]).collect();
    let b: Vec<&Value> = scatter.iter().map(|(_, d)| &d["run"]).collect();
    let all: Vec<&Value> = a.iter().chain(&b).copied().collect();
    let docs: Vec<&(String, Value)> = single.iter().chain(scatter).collect();
    let mut preconditions = Vec::new();
    let mut hold = |name: &str, failing: Vec<String>| {
        preconditions.push(json!({"name": name, "ok": failing.is_empty(), "failing": failing}));
    };
    // The names of the documents `ok` refuses.
    let refused = |arm: &[(String, Value)], ok: &dyn Fn(&Value) -> bool| -> Vec<String> {
        arm.iter()
            .filter(|(_, d)| !ok(d))
            .map(|(name, _)| name.clone())
            .collect()
    };
    let every = |ok: &dyn Fn(&Value) -> bool| -> Vec<String> {
        let mut failing = refused(single, ok);
        failing.extend(refused(scatter, ok));
        failing
    };
    let say = |ok: bool, what: String| if ok { Vec::new() } else { vec![what] };

    hold(
        "pair_count",
        say(
            a.len() == fixture.pairs() && b.len() == fixture.pairs(),
            format!(
                "{} single and {} scatter runs, want {} of each",
                a.len(),
                b.len(),
                fixture.pairs()
            ),
        ),
    );
    hold(
        "build_profile_release",
        every(&|d| d["run"]["build"]["profile"] == "release"),
    );
    let first_binary = docs
        .first()
        .map(|(_, d)| d["run"]["build"]["binary_blake3"].clone())
        .unwrap_or_default();
    let mut other_binary =
        every(&|d| first_binary.is_string() && d["run"]["build"]["binary_blake3"] == first_binary);
    if reference.is_some_and(|r| r["m2"]["binary_blake3"] != first_binary) {
        other_binary.push("reference".to_string());
    }
    hold("one_binary", other_binary);
    // The realism band is a sanity band on the default bucket, not one of the
    // pre-registered preconditions, so missing it is reported as a surprise.
    hold(
        "runs_passed_their_checks",
        every(&|d| run_checks_passed(d, None)),
    );
    let (shape, fields, objects) = fixture.bucket();
    hold(
        "fixture_bucket",
        every(&|d| {
            d["workload"]["shape"] == shape
                && d["run"]["config"]["attribute_fields"] == fields
                && d["run"]["l0_objects"] == objects
                && d["run"]["count_index"].is_null() != (fixture == M2Fixture::ClusterIndex)
        }),
    );
    hold(
        "merge_resident_ceiling_null",
        every(&|d| {
            d["run"]["config"]
                .get("merge_resident_ceiling_bytes")
                .is_some_and(Value::is_null)
        }),
    );
    hold(
        "merge_cursor_budget",
        every(&|d| d["run"]["config"]["merge_cursor_budget_bytes"] == M2_CURSOR_BUDGET_BYTES),
    );
    for key in ["records_in", "l0_bytes"] {
        let first = a.first().map(|r| r[key].clone()).unwrap_or_default();
        hold(
            &format!("{key}_equal"),
            every(&|d| first.is_u64() && d["run"][key] == first),
        );
    }
    hold(
        "single_route",
        refused(single, &|d| d["run"]["route"] == "single_level"),
    );
    hold(
        "scatter_route",
        refused(scatter, &|d| {
            let run = &d["run"];
            run["route"] == "scatter"
                && run["records_in"].is_u64()
                && run["scatter"]["scatter_rows"] == run["records_in"]
                && run["scatter"]["fallback_rows"] == 0
                && run["read_mode_event_fields"]["scatter_widened"] == "true"
                && run["config"]["rlog_scatter_scratch_need_percent"] == M2_SCRATCH_NEED_PERCENT
        }),
    );
    let mode = a
        .first()
        .map(|r| r["merge_read_mode"].clone())
        .unwrap_or_default();
    hold(
        "merge_read_mode",
        every(&|d| {
            matches!(mode.as_str(), Some("resident" | "fetch-per-pass"))
                && d["run"]["merge_read_mode"] == mode
        }),
    );

    let cpu = "/cpu_us_per_input_row";
    let spread_of = |runs: &[&Value]| arm_figures(runs, cpu).and_then(|v| relative_spread(&v));
    let (spread_a, spread_b) = (spread_of(&a), spread_of(&b));
    for (name, got) in [("single_spread", spread_a), ("scatter_spread", spread_b)] {
        hold(
            name,
            say(
                got.is_some_and(|s| s <= M2_MAX_SPREAD),
                format!("spread {got:?}, at most {M2_MAX_SPREAD}"),
            ),
        );
    }

    let pairs: Vec<(&Value, &Value)> = a.iter().copied().zip(b.iter().copied()).collect();
    let mismatches: Vec<Value> = pairs
        .iter()
        .enumerate()
        .filter(|(_, (x, y))| {
            !x["output_identity"].is_object() || x["output_identity"] != y["output_identity"]
        })
        .map(|(i, (x, y))| json!({"pair": i + 1, "single": x["output_identity"], "scatter": y["output_identity"]}))
        .collect();
    let identity_equal = (!pairs.is_empty()).then_some(mismatches.is_empty());
    let puts = "/request_ledger/part_put/requests";
    let part_put_equal = pairs
        .iter()
        .map(|(x, y)| Some(x.pointer(puts)?.as_u64()? == y.pointer(puts)?.as_u64()?))
        .collect::<Option<Vec<bool>>>()
        .filter(|v| !v.is_empty())
        .map(|v| v.iter().all(|equal| *equal));

    let (cpu_a, cpu_b) = (arm_median(&a, cpu), arm_median(&b, cpu));
    let r = cpu_a
        .zip(cpu_b)
        .filter(|(a, _)| *a > 0.0)
        .map(|(a, b)| b / a);
    let rss = "/peak_rss_bytes";
    let rss_delta = arm_median(&b, rss)
        .zip(arm_median(&a, rss))
        .map(|(b, a)| b - a);
    let gets = "/request_ledger/block_read/requests";
    let get_ratio = arm_median(&b, gets)
        .zip(arm_median(&a, gets))
        .filter(|(_, a)| *a > 0.0)
        .map(|(b, a)| b / a);
    let cluster = fixture == M2Fixture::Cluster;
    let predicted_r = match fixture {
        M2Fixture::Cluster => json!(0.49),
        M2Fixture::Profile => json!(0.66),
        M2Fixture::Fields8 => json!(0.83),
        _ => Value::Null,
    };
    hold(
        "part_put_equal",
        say(
            part_put_equal == Some(true),
            format!("part_put_equal {}, want true", json!(part_put_equal)),
        ),
    );
    let cores = |d: &Value| d["host"]["available_parallelism"].as_u64();
    let first_cores = docs.first().and_then(|(_, d)| cores(d));
    let other_cores = every(&|d| first_cores.is_some() && cores(d) == first_cores);
    let rss_bar_reason = if !other_cores.is_empty() {
        Some("available_parallelism is absent or differs between documents".to_string())
    } else if first_cores != Some(16) {
        Some(format!(
            "available_parallelism is {}, the bar assumes 16",
            json!(first_cores)
        ))
    } else {
        None
    };
    hold("one_core_count", other_cores);
    let refused_runs = scatter
        .iter()
        .filter(|(_, d)| refused_for_scratch(d))
        .count();
    hold(
        "scratch_refusal_all_or_none",
        say(
            refused_runs == 0 || refused_runs == scatter.len(),
            format!(
                "{refused_runs} of {} scatter runs refused with scratch_need",
                scatter.len()
            ),
        ),
    );

    let mut figures: Vec<(String, Value)> = Vec::new();
    let mut put = |key: &str, figure: Value| {
        figures.push((key.to_string(), figure));
    };
    put(
        "single_cpu_us_per_row_median",
        m2_figure(
            json!(cpu_a),
            if cluster { json!(25.0) } else { Value::Null },
            cluster.then_some((20.0, 30.0)),
            "M1 measured 25.017; plus or minus 20 percent for box and commit",
        ),
    );
    put(
        "scatter_cpu_us_per_row_median",
        m2_figure(
            json!(cpu_b),
            if cluster { json!(12.4) } else { Value::Null },
            cluster.then_some((9.9, 14.9)),
            "M1 measured 12.358 at a 4 GiB ceiling",
        ),
    );
    put(
        "r",
        m2_figure(
            json!(r),
            predicted_r,
            None,
            "cluster M1 0.4921, profile M0 0.658, fields8 M0 0.830; bars in m2_ratio_verdict",
        ),
    );
    for (key, got) in [
        ("single_cpu_spread", spread_a),
        ("scatter_cpu_spread", spread_b),
    ] {
        put(
            key,
            m2_figure(
                json!(got),
                Value::Null,
                Some((0.0, M2_MAX_SPREAD)),
                "proposed in issue 5201, no earlier source",
            ),
        );
    }
    put(
        "scratch_over_stored_median",
        m2_figure(
            json!(arm_median(&b, "/scatter/scratch_over_stored")),
            if cluster { json!(1.64) } else { Value::Null },
            cluster.then_some((1.30, 2.20)),
            "M1 measured 1.64; upper end ADR-3853 real shard-hour scratch amendment",
        ),
    );
    // The RSS bar is derived for 16 cores; on another count it is report only.
    put(
        "peak_rss_delta_bytes",
        m2_figure(
            json!(rss_delta),
            Value::Null,
            rss_bar_reason
                .is_none()
                .then_some((f64::NEG_INFINITY, 4_294_967_296.0)),
            "16 spill workers times the 256 MiB group memory default; assumes 16 cores",
        ),
    );
    put(
        "block_get_ratio",
        m2_figure(
            json!(get_ratio),
            json!(1.00),
            Some((0.50, 1.10)),
            "commit 6f24b71b5 pinned equal counts; read-ahead may merge ranges, assumed",
        ),
    );
    for (key, got, source) in [
        ("part_put_equal", part_put_equal, "derived from identity"),
        (
            "identity_equal",
            identity_equal,
            "the route's output identity",
        ),
    ] {
        let mut figure = m2_figure(json!(got), json!(true), None, source);
        figure["in_band"] = json!(got == Some(true));
        put(key, figure);
    }

    let all_built = !all.is_empty() && all.iter().all(|run| count_index_built(&run["count_index"]));
    if fixture == M2Fixture::ClusterIndex {
        put(
            "count_index_all_built",
            m2_figure(
                json!(all_built),
                json!(true),
                None,
                "built and abandoned null on every run of both arms",
            ),
        );
        for (arm, runs, cpu_median) in [("single", &a, cpu_a), ("scatter", &b, cpu_b)] {
            put(
                &format!("{arm}_count_index_terms"),
                m2_figure(
                    json!(arm_median(runs, "/count_index/terms")),
                    Value::Null,
                    None,
                    "report only",
                ),
            );
            let base = reference.and_then(|r| {
                r["m2"]["figures"][format!("{arm}_cpu_us_per_row_median")]["value"].as_f64()
            });
            put(
                &format!("{arm}_index_added_cpu_us_per_row"),
                m2_figure(
                    json!(cpu_median.zip(base).map(|(with, base)| with - base)),
                    Value::Null,
                    None,
                    "report only, against the cluster fixture; reference bar 2.5 (ADR-5255 decision 11)",
                ),
            );
        }
    }
    if fixture == M2Fixture::Cluster4x {
        let base = reference.and_then(|r| r["m2"]["figures"]["r"]["value"].as_f64());
        put(
            "r_minus_cluster_r",
            m2_figure(
                json!(r.zip(base).map(|(r, base)| r - base)),
                Value::Null,
                Some((-0.10, 0.10)),
                "assumed: the cost is per row",
            ),
        );
    }

    let failures = check_m2_figures(&figures, fixture);
    let figures: serde_json::Map<String, Value> = figures.into_iter().collect();
    let out_of_band: Vec<Value> = figures
        .iter()
        .filter(|(_, f)| f["in_band"] == false)
        .map(|(k, f)| json!({"figure": k, "value": f["value"], "band": f["band"]}))
        .collect();
    let held = fixture == M2Fixture::Cluster
        && M2_HELD_FIGURES
            .iter()
            .any(|key| figures.get(*key).is_some_and(|f| f["in_band"] == false));
    let mut surprises: Vec<String> = figures
        .iter()
        .filter(|(_, f)| f["in_band"] == false)
        .map(|(k, f)| format!("{k} is {}, outside its band", f["value"]))
        .collect();
    for (name, d) in &docs {
        for failure in d["checks"]["failures"].as_array().into_iter().flatten() {
            surprises.push(format!("{name}: {}", failure.as_str().unwrap_or_default()));
        }
    }
    let per_run = |arm: &[(String, Value)]| -> Vec<Value> {
        arm.iter()
            .map(|(name, d)| {
                let run = &d["run"];
                json!({
                    "file": name,
                    "cpu_us_per_input_row": run["cpu_us_per_input_row"],
                    "route": run["route"],
                    "merge_read_mode": run["merge_read_mode"],
                    "records_in": run["records_in"],
                    "l0_bytes": run["l0_bytes"],
                    "peak_rss_bytes": run["peak_rss_bytes"],
                    "block_read_requests": run["request_ledger"]["block_read"]["requests"],
                    "part_put_requests": run["request_ledger"]["part_put"]["requests"],
                    "scratch_over_stored_of_run": run["scatter"]["scratch_over_stored"],
                    "fallback_reason": run["scatter"]["fallback_reason"],
                    "count_index": run["count_index"],
                })
            })
            .collect()
    };
    let preconditions_hold = preconditions.iter().all(|p| p["ok"] == true);
    // A refusal of every arm B run breaks the route and run checks and leaves
    // arm B no scratch figure; everything else must still hold.
    let refused = fixture == M2Fixture::Profile
        && !scatter.is_empty()
        && scatter.iter().all(|(_, d)| clean_refusal(d))
        && single.iter().all(|(_, d)| run_checks_passed(d, None))
        && preconditions.iter().all(|p| {
            p["ok"] == true
                || p["name"] == "scatter_route"
                || p["name"] == "runs_passed_their_checks"
        })
        && failures
            .iter()
            .all(|f| f.starts_with("figure scratch_over_stored_median: reported 1 times"));
    let mut m2 = json!({
        "fixture": fixture.name(),
        "binary_blake3": first_binary,
        "figures": Value::Object(figures),
        "preconditions": preconditions,
        "runs": {"single": per_run(single), "scatter": per_run(scatter)},
        "identity_mismatches": mismatches,
        "surprises": surprises,
        "out_of_band": out_of_band,
        "rss_bar_applied": rss_bar_reason.is_none(),
    });
    if let Some(reason) = rss_bar_reason {
        m2["rss_bar_reason"] = json!(reason);
    }
    let verdict = if identity_equal == Some(false) {
        "IDENTITY_MISMATCH"
    } else if refused {
        "REFUSED"
    } else if !preconditions_hold || !failures.is_empty() {
        "INVALID"
    } else {
        match fixture {
            M2Fixture::ClusterIndex => {
                if all_built {
                    "HIT"
                } else {
                    "NOT_HIT"
                }
            }
            M2Fixture::Cluster4x => "REPORT_ONLY_OK",
            _ => match r.map_or("INVALID", |r| m2_ratio_verdict(fixture, r)) {
                "HIT" if held => "HIT_PENDING_SURPRISE",
                verdict => verdict,
            },
        }
    };
    m2["failures"] = json!(failures);
    m2["verdict"] = json!(verdict);
    json!({"m2": m2})
}

fn m2_exit_code(verdict: &str) -> i32 {
    i32::from(!matches!(verdict, "HIT" | "REPORT_ONLY_OK"))
}

/// Exit 0 for HIT or REPORT_ONLY_OK, 1 for any other verdict, 2 when a
/// document cannot be read.
fn m2_main(args: &Args) -> i32 {
    let read = |path: &PathBuf| -> Result<(String, Value), String> {
        let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
        let doc = m2_document(&text).map_err(|e| format!("{}: {e}", path.display()))?;
        let name = path.file_name().map(|n| n.to_string_lossy().into_owned());
        Ok((name.unwrap_or_default(), doc))
    };
    let loaded = (|| {
        let single = args
            .m2_single
            .iter()
            .map(read)
            .collect::<Result<Vec<_>, _>>()?;
        let scatter = args
            .m2_scatter
            .iter()
            .map(read)
            .collect::<Result<Vec<_>, _>>()?;
        let reference = args.m2_reference.as_ref().map(read).transpose()?;
        Ok::<_, String>((single, scatter, reference))
    })();
    let (single, scatter, reference) = match loaded {
        Ok(loaded) => loaded,
        Err(e) => {
            eprintln!("rlog_compaction_profile: {e}");
            return 2;
        }
    };
    let Some(fixture) = args.m2_fixture else {
        eprintln!("rlog_compaction_profile: --m2-verdict needs --m2-fixture");
        return 2;
    };
    let reference = reference.map(|(_, doc)| doc);
    if reference
        .as_ref()
        .is_some_and(|r| r["m2"]["fixture"] != "cluster")
    {
        eprintln!("rlog_compaction_profile: --m2-reference is not a cluster verdict");
        return 2;
    }
    let doc = m2_report(fixture, &single, &scatter, reference.as_ref());
    println!("{}", serde_json::to_string_pretty(&doc).expect("json"));
    let verdict = doc["m2"]["verdict"].as_str().unwrap_or_default();
    eprintln!("m2 {}: {verdict}", fixture.name());
    m2_exit_code(verdict)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    /// The attribute fields that carry `i64` values; every other one is a
    /// string, and so is `body`.
    const I64_FIELDS: [&str; 5] = ["bytes_sent", "duration_ms", "replicas", "retries", "status"];

    /// Eight full-size objects, built one by one: the per-object shape does
    /// not depend on how many inputs the bucket has.
    #[test]
    fn synthetic_bucket_matches_the_hour_498274_shape() {
        let args = Args::parse_from(["rlog_compaction_profile", "--inputs", "8"]);
        let specs = fields_of(&args);
        let all = streams(args.streams);
        let block_target = RlogConfig::default().block_target_records;

        let mut want_fields: BTreeMap<String, &'static str> = FIELDS
            .iter()
            .map(|f| {
                let kind = if I64_FIELDS.contains(f) { "i64" } else { "str" };
                (f.to_string(), kind)
            })
            .collect();
        want_fields.insert("body".to_string(), "str");
        assert_eq!(want_fields.len(), 58, "57 attribute fields plus body");

        let mut full_blocks = 0usize;
        for index in 0..args.inputs {
            let obj = build_object(&args, index, &specs, &all, Uuid::nil(), 1);
            let shape = object_shape(&obj.bytes);
            assert!(
                (args.min_streams_per_object..=args.max_streams_per_object)
                    .contains(&shape.streams),
                "object {index}: {} streams, want {}..={}",
                shape.streams,
                args.min_streams_per_object,
                args.max_streams_per_object
            );
            assert_eq!(shape.streams as u64, obj.streams, "object {index}");
            assert_eq!(shape.records, obj.records, "object {index}");
            assert_eq!(shape.fields, want_fields, "object {index} field set");
            let block_records: u64 = shape.blocks.iter().map(|b| u64::from(b.0)).sum();
            assert_eq!(block_records, shape.records, "object {index}");
            // Only an object's last block may be short; every full block
            // carries at least 1,000 streams.
            let (last, full) = shape.blocks.split_last().expect("a block");
            assert!(last.0 as usize <= block_target, "object {index}");
            for (b, &(records, span)) in full.iter().enumerate() {
                assert_eq!(records as usize, block_target, "object {index} block {b}");
                assert!(
                    span >= 1_000,
                    "object {index} block {b}: spans {span} stream refs"
                );
                full_blocks += 1;
            }
            if last.0 as usize == block_target {
                assert!(last.1 >= 1_000, "object {index} last block: {}", last.1);
                full_blocks += 1;
            }
        }
        assert!(full_blocks >= args.inputs, "only {full_blocks} full blocks");
    }

    #[test]
    fn fields_keeps_the_first_n_attribute_fields_and_the_record_counts() {
        let all = Args::parse_from(["rlog_compaction_profile", "--inputs", "3"]);
        let narrow =
            Args::parse_from(["rlog_compaction_profile", "--inputs", "3", "--fields", "10"]);
        let wide = build_objects(&all, Uuid::nil(), 1);
        let objects = build_objects(&narrow, Uuid::nil(), 1);
        let mut want: BTreeSet<String> = FIELDS[..10].iter().map(|f| f.to_string()).collect();
        want.insert("body".to_string());
        for (index, (w, n)) in wide.iter().zip(&objects).enumerate() {
            assert_eq!(n.records, w.records, "object {index}");
            assert_eq!(n.streams, w.streams, "object {index}");
            let shape = object_shape(&n.bytes);
            let got: BTreeSet<String> = shape.fields.keys().cloned().collect();
            assert_eq!(got, want, "object {index} field set");
        }
    }

    /// A small cluster bucket: 200 streams, about 17 records per stream per
    /// object, so a per-record field shows more than one value per stream.
    fn cluster_args(extra: &[&str]) -> Args {
        let base = [
            "rlog_compaction_profile",
            "--shape",
            "cluster",
            "--inputs",
            "2",
            "--streams",
            "200",
            "--min-streams-per-object",
            "150",
            "--max-streams-per-object",
            "200",
            "--median-records",
            "3000",
            "--min-records",
            "2000",
            "--max-records",
            "4000",
        ];
        Args::parse_from(base.iter().chain(extra))
    }

    fn decoded(bytes: &[u8]) -> Vec<LogRecord> {
        let reader = RlogReader::new(bytes, &RlogConfig::default()).expect("open L0");
        let (mut recs, _) = reader.scan(&Predicate::And(Vec::new())).expect("scan L0");
        recs.sort_by(|a, b| (a.stream_id, a.ts_ns, &a.body).cmp(&(b.stream_id, b.ts_ns, &b.body)));
        recs
    }

    fn is_constant_field(name: &str) -> bool {
        CLUSTER_HOST_FIELDS.iter().any(|(n, _)| *n == name)
            || CLUSTER_CONSTANT_FIELDS.contains(&name)
    }

    #[test]
    fn cluster_shape_draws_one_field_set_per_stream_with_constant_values() {
        let args = cluster_args(&[]);
        let objects = build_objects(&args, Uuid::nil(), 1);
        // Per stream: its field names, and each constant field's values.
        let mut names: HashMap<_, BTreeSet<String>> = HashMap::new();
        let mut constants: HashMap<_, BTreeMap<String, HashSet<String>>> = HashMap::new();
        let mut per_record_values: HashMap<_, HashSet<String>> = HashMap::new();
        let (mut cells, mut constant_cells, mut records) = (0u64, 0u64, 0u64);
        for obj in &objects {
            let recs = decoded(&obj.bytes);
            assert_eq!(recs.len() as u64, obj.records);
            for r in &recs {
                records += 1;
                assert!(
                    (CLUSTER_BODY_BYTES.0..=CLUSTER_BODY_BYTES.1).contains(&r.body.len()),
                    "body {} bytes",
                    r.body.len()
                );
                let got: BTreeSet<String> = r.attrs.iter().map(|(k, _)| k.clone()).collect();
                assert_eq!(got.len(), r.attrs.len(), "a field twice in one record");
                let want = names.entry(r.stream_id).or_insert_with(|| got.clone());
                assert_eq!(&got, want, "stream {:?} changed its field set", r.stream_id);
                for (k, v) in &r.attrs {
                    cells += 1;
                    let text = format!("{v:?}");
                    if is_constant_field(k) {
                        constant_cells += 1;
                        constants
                            .entry(r.stream_id)
                            .or_default()
                            .entry(k.clone())
                            .or_default()
                            .insert(text);
                    } else {
                        per_record_values
                            .entry(r.stream_id)
                            .or_default()
                            .insert(format!("{k}={text}"));
                    }
                }
            }
        }
        for (stream, set) in &names {
            let constant = set.iter().filter(|n| is_constant_field(n)).count();
            let n = set.len() - 3;
            let k = per_line_fields_of_each_kind(n);
            assert!((25..=35).contains(&set.len()), "{stream:?}: {set:?}");
            assert_eq!(constant, 3 + n - 2 * k, "{stream:?}: {set:?}");
        }
        for (stream, fields) in &constants {
            for (field, values) in fields {
                assert_eq!(values.len(), 1, "{stream:?} {field}: {values:?}");
            }
        }
        // Per-record fields do vary within a stream.
        let varied = per_record_values
            .values()
            .filter(|v| v.len() > 2 * 3)
            .count();
        assert!(
            varied * 10 >= names.len() * 9,
            "{varied} of {}",
            names.len()
        );
        let mut tally = CellTally::default();
        for o in &objects {
            tally.add(o.cells);
        }
        assert_eq!(
            tally,
            CellTally {
                records,
                cells,
                constant_cells,
                omitted_constant_cells: 0
            }
        );
    }

    #[test]
    fn drop_constant_fields_keeps_the_records_and_omits_only_constant_fields() {
        let full = build_objects(&cluster_args(&[]), Uuid::nil(), 1);
        let dropped = build_objects(&cluster_args(&["--drop-constant-fields"]), Uuid::nil(), 1);
        assert_eq!(full.len(), dropped.len());
        for (index, (f, d)) in full.iter().zip(&dropped).enumerate() {
            assert_eq!(d.records, f.records, "object {index}");
            assert_eq!(d.streams, f.streams, "object {index}");
            assert_eq!(
                d.cells,
                CellTally {
                    records: f.cells.records,
                    cells: f.cells.cells - f.cells.constant_cells,
                    constant_cells: 0,
                    omitted_constant_cells: f.cells.constant_cells,
                },
                "object {index}"
            );
            let (fr, dr) = (decoded(&f.bytes), decoded(&d.bytes));
            assert_eq!(fr.len(), dr.len(), "object {index}");
            for (a, b) in fr.iter().zip(&dr) {
                assert_eq!(
                    (
                        a.stream_id,
                        a.ts_ns,
                        a.observed_ts_ns,
                        a.severity_num,
                        &a.body
                    ),
                    (
                        b.stream_id,
                        b.ts_ns,
                        b.observed_ts_ns,
                        b.severity_num,
                        &b.body
                    )
                );
                let kept: Vec<_> = a
                    .attrs
                    .iter()
                    .filter(|(k, _)| !is_constant_field(k))
                    .collect();
                let got: Vec<_> = b.attrs.iter().collect();
                assert_eq!(got, kept, "object {index}");
                assert!(kept.len() < a.attrs.len());
            }
        }
    }

    fn workload_doc(share: f64, fields: f64, rows: f64, constant: u64, omitted: u64) -> Value {
        json!({
            "workload": {
                "records_counted": 100,
                "constant_cells": constant,
                "omitted_constant_cells": omitted,
                "fields_per_record": fields,
                "constant_cell_share": share,
                "fields_per_record_before_drop": fields,
                "constant_cell_share_before_drop": share,
                "rows_per_stream_per_object": rows,
            },
            "run": {"records_in": 100},
        })
    }

    #[test]
    fn check_workload_holds_the_cluster_bands_and_the_rows_band() {
        let args = cluster_args(&["--expect-rows-per-stream-per-object", "6,9"]);
        assert_eq!(
            check_workload(&workload_doc(0.82, 30.0, 7.7, 2_460, 0), &args),
            Vec::<String>::new()
        );
        for (doc, want) in [
            (
                workload_doc(0.87, 30.0, 7.7, 2_610, 0),
                "workload constant_cell_share 0.8700, band [0.78, 0.86]",
            ),
            (
                workload_doc(0.77, 30.0, 7.7, 2_310, 0),
                "workload constant_cell_share 0.7700, band [0.78, 0.86]",
            ),
            (
                workload_doc(0.82, 24.0, 7.7, 1_968, 0),
                "workload fields_per_record 24.0000, band [25, 35]",
            ),
            (
                workload_doc(0.82, 30.0, 9.5, 2_460, 0),
                "workload rows_per_stream_per_object 9.5000, band [6, 9]",
            ),
            (
                workload_doc(0.82, 30.0, 7.7, 2_460, 5),
                "workload constant_cells 2460 omitted_constant_cells 5 with --drop-constant-fields false",
            ),
        ] {
            assert_eq!(check_workload(&doc, &args), vec![want.to_string()]);
        }
        let mut short = workload_doc(0.82, 30.0, 7.7, 2_460, 0);
        short["run"]["records_in"] = json!(101);
        assert_eq!(
            check_workload(&short, &args),
            vec!["workload records_counted 100 != records_in 101".to_string()]
        );
        let mut missing = workload_doc(0.82, 30.0, 7.7, 2_460, 0);
        missing["workload"]["constant_cell_share"] = Value::Null;
        assert_eq!(
            check_workload(&missing, &args),
            vec!["workload constant_cell_share: reported 1 times, value null".to_string()]
        );
        let mut twice = workload_doc(0.82, 30.0, 7.7, 2_460, 0);
        twice["workload"]["nested"] = json!({"fields_per_record": 30.0});
        assert_eq!(
            check_workload(&twice, &args),
            vec!["workload fields_per_record: reported 2 times, value 30.0".to_string()]
        );
        // With the drop, the bands apply to the before-drop figures and no
        // constant cell may be written.
        let drop = cluster_args(&["--drop-constant-fields"]);
        let mut dropped = workload_doc(0.82, 30.0, 7.7, 0, 2_460);
        dropped["workload"]["fields_per_record"] = json!(5.4);
        dropped["workload"]["constant_cell_share"] = json!(0.0);
        assert_eq!(check_workload(&dropped, &drop), Vec::<String>::new());
        assert_eq!(
            check_workload(&workload_doc(0.82, 30.0, 7.7, 2_460, 0), &drop),
            vec![
                "workload constant_cells 2460 omitted_constant_cells 0 with --drop-constant-fields true"
                    .to_string()
            ]
        );
    }

    /// `--census` exits before the run, so its document has no `run`; the
    /// rows band and the cluster bands still apply to its `workload`.
    #[test]
    fn census_applies_the_workload_bands() {
        let args = cluster_args(&["--expect-rows-per-stream-per-object", "6,9"]);
        let inside = workload_doc(0.82, 30.0, 7.7, 2_460, 0);
        assert_eq!(
            check_census_workload(&inside["workload"], &args),
            Vec::<String>::new()
        );
        let outside = workload_doc(0.82, 30.0, 9.5, 2_460, 0);
        assert_eq!(
            check_census_workload(&outside["workload"], &args),
            ["workload rows_per_stream_per_object 9.5000, band [6, 9]"]
        );
        let share = workload_doc(0.87, 30.0, 7.7, 2_610, 0);
        assert_eq!(
            check_census_workload(&share["workload"], &args),
            ["workload constant_cell_share 0.8700, band [0.78, 0.86]"]
        );
        let mut absent = workload_doc(0.82, 30.0, 7.7, 2_460, 0);
        absent["workload"]["rows_per_stream_per_object"] = Value::Null;
        assert_eq!(
            check_census_workload(&absent["workload"], &args),
            [
                "workload rows_per_stream_per_object null, want a number for \
                 --expect-rows-per-stream-per-object"
            ]
        );
        // Without the band flag an absent figure is not the census's to check.
        assert_eq!(
            check_census_workload(&absent["workload"], &cluster_args(&[])),
            Vec::<String>::new()
        );
    }

    /// `--l0-dir --drop-constant-fields` over objects with no stream-constant
    /// cell is an empty arm the run reports, not a failed check; a generated
    /// cluster bucket that omitted nothing still fails.
    #[test]
    fn an_l0_dir_drop_that_omits_nothing_is_an_empty_arm() {
        let l0_drop = parse(&["--l0-dir", "/l0", "--drop-constant-fields"]);
        let object = L0Object {
            seq: 1,
            bytes: Bytes::new(),
            records: 100,
            streams: 13,
            min_ts: 0,
            max_ts: 0,
            cells: CellTally {
                records: 100,
                cells: 3_000,
                constant_cells: 0,
                omitted_constant_cells: 0,
            },
        };
        let w = workload(&l0_drop, std::slice::from_ref(&object));
        assert_eq!(w["drop_arm_empty"], true);
        assert!(drop_arm_note(&w).is_some());
        let mut doc = json!({"workload": w, "run": {"records_in": 100}});
        assert_eq!(check_workload(&doc, &l0_drop), Vec::<String>::new());

        let mut some = object;
        some.cells.omitted_constant_cells = 5;
        doc["workload"] = workload(&l0_drop, std::slice::from_ref(&some));
        assert_eq!(doc["workload"]["drop_arm_empty"], false);
        assert_eq!(drop_arm_note(&doc["workload"]), None);
        assert_eq!(check_workload(&doc, &l0_drop), Vec::<String>::new());

        let generated = workload_doc(0.82, 30.0, 7.7, 0, 0);
        assert_eq!(
            check_workload(&generated, &cluster_args(&["--drop-constant-fields"])),
            ["workload constant_cells 0 omitted_constant_cells 0 with --drop-constant-fields true"]
        );
    }

    #[test]
    fn realism_band_refuses_outside_8k_to_70k() {
        assert!(check_realism(7_999.0).is_err());
        assert!(check_realism(70_001.0).is_err());
        assert!(check_realism(f64::NAN).is_err());
        for inside in [8_000.0, 30_000.0, 70_000.0] {
            assert_eq!(check_realism(inside), Ok(()), "{inside}");
        }
    }

    #[test]
    fn ticks_elapsed_s_saturates_when_the_counter_goes_backwards() {
        assert_eq!(ticks_elapsed_s(100, 350).to_bits(), 2.5f64.to_bits());
        assert_eq!(ticks_elapsed_s(350, 100).to_bits(), 0.0f64.to_bits());
        assert_eq!(ticks_elapsed_s(u64::MAX, 0).to_bits(), 0.0f64.to_bits());
    }

    const FIGURE_INPUTS: usize = 8;

    /// A document carrying every `RUN_FIGURES` key exactly once, with the
    /// cross-checked figures consistent.
    fn figures_doc() -> Value {
        let mut run = serde_json::Map::new();
        for (i, key) in RUN_FIGURES.iter().enumerate() {
            run.insert((*key).to_string(), json!(i + 1));
        }
        run.insert("records_out".to_string(), run["records_in"].clone());
        run.insert("l1_parts".to_string(), json!(3));
        run.insert("l1_parts_reported_by_outcome".to_string(), json!(3));
        run.insert(
            "publish_outcome".to_string(),
            json!(format!("{:?}", ravel_maintain::PublishOutcome::Published)),
        );
        run.insert("timeline".to_string(), json!({"seed_s": 0.5}));
        json!({
            "shape": {"objects": FIGURE_INPUTS},
            "run": Value::Object(run),
        })
    }

    #[test]
    fn check_figures_passes_when_every_run_figure_is_present_once() {
        let failures = check_figures(&figures_doc(), FIGURE_INPUTS, false, false);
        assert_eq!(failures, Vec::<String>::new());
    }

    #[test]
    fn check_figures_refuses_a_missing_or_duplicated_figure() {
        let mut doc = figures_doc();
        doc["run"]["l1_l0_ratio"] = Value::Null;
        doc["run"]["timeline"]["process_cpu_s"] = json!(9.0);
        let failures = check_figures(&doc, FIGURE_INPUTS, false, false);
        assert_eq!(failures.len(), 2, "{failures:?}");
        assert!(
            failures[0].starts_with("figure l1_l0_ratio: reported 1 times, value null"),
            "{failures:?}"
        );
        assert!(
            failures[1].starts_with("figure process_cpu_s: reported 2 times"),
            "{failures:?}"
        );

        let mut doc = figures_doc();
        let run = doc["run"].as_object_mut().expect("run object");
        run.remove("wall_s");
        let failures = check_figures(&doc, FIGURE_INPUTS, false, false);
        assert_eq!(
            failures,
            ["figure wall_s: reported 0 times, value null".to_string()]
        );
    }

    #[test]
    fn check_figures_names_where_the_input_count_came_from() {
        let mut doc = figures_doc();
        doc["shape"]["objects"] = json!(FIGURE_INPUTS + 1);
        assert_eq!(
            check_figures(&doc, FIGURE_INPUTS, false, false),
            [format!(
                "shape.objects {} != --inputs {FIGURE_INPUTS}",
                FIGURE_INPUTS + 1
            )]
        );
        doc["l0_source"] = json!({"dir": "/l0"});
        assert_eq!(
            check_figures(&doc, FIGURE_INPUTS, false, false),
            [format!(
                "shape.objects {} != the {FIGURE_INPUTS} objects read from --l0-dir /l0",
                FIGURE_INPUTS + 1
            )]
        );
    }

    #[test]
    fn check_figures_refuses_a_part_count_mismatch() {
        let mut doc = figures_doc();
        doc["run"]["l1_parts_reported_by_outcome"] = json!(4);
        let failures = check_figures(&doc, FIGURE_INPUTS, false, false);
        assert_eq!(
            failures,
            ["l1_parts 3 (compaction record) != l1_parts_reported_by_outcome 4".to_string()]
        );
    }

    #[test]
    fn check_figures_refuses_a_publish_other_than_published() {
        for publish in [
            ravel_maintain::PublishOutcome::Converged { parts_repaired: 0 },
            ravel_maintain::PublishOutcome::Abandoned,
        ] {
            let mut doc = figures_doc();
            let shown = format!("{publish:?}");
            doc["run"]["publish_outcome"] = json!(shown);
            let failures = check_figures(&doc, FIGURE_INPUTS, false, false);
            assert_eq!(
                failures,
                [format!("publish_outcome \"{shown}\", want Published")],
                "{shown}"
            );
        }
    }

    fn parse(extra: &[&str]) -> Args {
        Args::parse_from(["rlog_compaction_profile"].iter().chain(extra))
    }

    const ALL_KNOBS: [&str; 12] = [
        "--scratch-dir",
        ".gate-logs/scratch",
        "--merge-resident-ceiling-bytes",
        "4294967296",
        "--level1-workers",
        "3",
        "--level2-workers",
        "1",
        "--run-block-records",
        "8192",
        "--range-records",
        "1000000000",
    ];

    #[test]
    fn knobs_set_the_config_fields_the_cli_flags_set() {
        let args = parse(&ALL_KNOBS);
        assert_eq!(args.validate_knobs(), Ok(()));
        let (config, resolved) = compactor_config(&args, RequestLedger::new());
        assert_eq!(
            config.scratch_dir.as_deref(),
            Some(std::path::Path::new(".gate-logs/scratch"))
        );
        assert_eq!(config.merge_resident_ceiling_bytes, Some(4_294_967_296));
        assert_eq!(config.level1_workers, Some(3));
        assert_eq!(config.level2_workers, Some(1));
        assert_eq!(config.rlog_run_block_target_records, 8_192);
        assert_eq!(config.rlog_range_records, 1_000_000_000);
        assert_eq!(resolved["level1_workers"], 3);
        assert_eq!(resolved["level2_workers"], 1);
        assert_eq!(resolved["rlog_run_block_target_records"], 8_192);
        assert_eq!(resolved["rlog_range_records"], 1_000_000_000u64);
        assert_eq!(resolved["merge_resident_ceiling_bytes"], 4_294_967_296u64);
    }

    #[test]
    fn no_knob_keeps_the_compactor_defaults() {
        let args = parse(&[]);
        assert_eq!(args.validate_knobs(), Ok(()));
        let (config, _) = compactor_config(&args, RequestLedger::new());
        let default = CompactorConfig::default();
        assert_eq!(config.scratch_dir, None);
        assert_eq!(config.merge_resident_ceiling_bytes, None);
        assert_eq!(config.level1_workers, None);
        assert_eq!(config.level2_workers, None);
        assert_eq!(
            config.rlog_run_block_target_records,
            default.rlog_run_block_target_records
        );
        assert_eq!(config.rlog_range_records, default.rlog_range_records);
        assert_eq!(
            config.rlog_run_block_target_records,
            ravel_maintain::rlog::RUN_BLOCK_TARGET_RECORDS
        );
        assert_eq!(
            config.rlog_range_records,
            ravel_maintain::rlog::LEVEL2_RANGE_RECORDS
        );
    }

    #[test]
    fn validate_knobs_refuses_what_the_cli_refuses() {
        for (flags, want) in [
            (
                &["--level1-workers", "2"][..],
                "--level1-workers needs --scratch-dir",
            ),
            (
                &["--level2-workers", "2"][..],
                "--level2-workers needs --scratch-dir",
            ),
            (
                &["--run-block-records", "8192"][..],
                "--run-block-records needs --scratch-dir",
            ),
            (
                &["--scratch-dir", "s", "--level1-workers", "0"][..],
                "--level1-workers must be at least 1, got 0",
            ),
            (
                &["--scratch-dir", "s", "--level2-workers", "0"][..],
                "level2_workers must be at least 1, got 0",
            ),
            (
                &["--scratch-dir", "s", "--run-block-records", "0"][..],
                "rlog run block target records must be at least 1, got 0",
            ),
            (
                &["--range-records", "0"][..],
                "rlog_range_records must be at least 1, got 0",
            ),
            (&["--scatter"][..], "--scatter needs --scratch-dir"),
            (
                &[
                    "--scratch-dir",
                    "s",
                    "--scatter-scratch-need-percent",
                    "600",
                ][..],
                "--scatter-scratch-need-percent needs --scatter",
            ),
            (
                &["--scratch-dir", "s", "--scatter-group-memory-bytes", "1"][..],
                "--scatter-group-memory-bytes needs --scatter",
            ),
            (
                &["--scratch-dir", "s", "--scatter-spill-workers", "1"][..],
                "--scatter-spill-workers needs --scatter",
            ),
            (
                &["--scratch-dir", "s", "--scatter-encode-tasks", "1"][..],
                "--scatter-encode-tasks needs --scatter",
            ),
            (
                &[
                    "--scratch-dir",
                    "s",
                    "--scatter",
                    "--scatter-spill-workers",
                    "0",
                ][..],
                "--scatter-spill-workers must be at least 1, got 0",
            ),
            (
                &[
                    "--scratch-dir",
                    "s",
                    "--scatter",
                    "--scatter-scratch-need-percent",
                    "0",
                ][..],
                "--scatter-scratch-need-percent must be at least 1, got 0",
            ),
            (&["--fields", "0"][..], "--fields must be at least 1, got 0"),
            (
                &["--fields", "58"][..],
                "--fields must be at most 57, got 58",
            ),
            (
                &["--shape", "cluster", "--fields", "10"][..],
                "--fields needs --shape profile",
            ),
            (
                &["--drop-constant-fields"][..],
                "--drop-constant-fields needs --shape cluster or --l0-dir",
            ),
            (
                &["--expect-rows-per-stream-per-object", "9,6"][..],
                "--expect-rows-per-stream-per-object takes MIN,MAX with MIN <= MAX, got [9.0, 6.0]",
            ),
        ] {
            assert_eq!(
                parse(flags).validate_knobs(),
                Err(want.to_string()),
                "{flags:?}"
            );
        }
        // The range quantum applies to the single-level route too, so it
        // needs no scratch directory, as in ravel-cli.
        assert_eq!(parse(&["--range-records", "5"]).validate_knobs(), Ok(()));
    }

    #[test]
    fn scatter_flags_set_the_route_and_its_need() {
        let args = parse(&[
            "--scratch-dir",
            "s",
            "--scatter",
            "--scatter-scratch-need-percent",
            "600",
        ]);
        assert_eq!(args.validate_knobs(), Ok(()));
        let (config, resolved) = compactor_config(&args, RequestLedger::new());
        assert!(config.rlog_scatter_route);
        assert_eq!(config.rlog_scatter_scratch_need_percent, 600);
        assert_eq!(resolved["rlog_scatter_route"], true);
        assert_eq!(resolved["rlog_scatter_scratch_need_percent"], 600);

        let (config, resolved) = compactor_config(&parse(&[]), RequestLedger::new());
        assert!(!config.rlog_scatter_route);
        assert_eq!(config.rlog_scatter_scratch_need_percent, 130);
        assert_eq!(resolved["rlog_scatter_route"], false);
        assert_eq!(resolved["rlog_scatter_scratch_need_percent"], 130);
        assert_eq!(config.rlog_scatter_group_memory_bytes, None);
        assert_eq!(config.rlog_scatter_spill_workers, None);
        assert_eq!(config.rlog_scatter_encode_tasks, None);
        assert_eq!(resolved["attribute_fields"], 57);
    }

    /// The route and its need come from the flags, not from
    /// `CompactorConfig::default()`, whose route is on and whose need is 300:
    /// a run without --scatter takes the two-level or single-level merge.
    #[test]
    fn the_route_follows_its_flag_whatever_the_library_default() {
        let default = CompactorConfig::default();
        assert!(default.rlog_scatter_route);
        assert_ne!(default.rlog_scatter_scratch_need_percent, 130);

        for flags in [&[][..], &["--scratch-dir", "s"][..]] {
            let (config, resolved) = compactor_config(&parse(flags), RequestLedger::new());
            assert!(!config.rlog_scatter_route, "{flags:?}");
            assert_eq!(resolved["rlog_scatter_route"], false, "{flags:?}");
        }

        let (config, resolved) = compactor_config(
            &parse(&["--scratch-dir", "s", "--scatter"]),
            RequestLedger::new(),
        );
        assert!(config.rlog_scatter_route);
        assert_eq!(resolved["rlog_scatter_route"], true);
        assert_eq!(config.rlog_scatter_scratch_need_percent, 130);
        assert_eq!(resolved["rlog_scatter_scratch_need_percent"], 130);
    }

    #[test]
    fn scatter_knob_flags_set_the_config() {
        let args = parse(&[
            "--scratch-dir",
            "s",
            "--scatter",
            "--scatter-group-memory-bytes",
            "1073741824",
            "--scatter-spill-workers",
            "1",
            "--scatter-encode-tasks",
            "2",
            "--fields",
            "10",
        ]);
        assert_eq!(args.validate_knobs(), Ok(()));
        let (config, resolved) = compactor_config(&args, RequestLedger::new());
        assert_eq!(config.rlog_scatter_group_memory_bytes, Some(1 << 30));
        assert_eq!(config.rlog_scatter_spill_workers, Some(1));
        assert_eq!(config.rlog_scatter_encode_tasks, Some(2));
        assert_eq!(resolved["rlog_scatter_group_memory_bytes"], 1u64 << 30);
        assert_eq!(resolved["rlog_scatter_spill_workers"], 1);
        assert_eq!(resolved["rlog_scatter_encode_tasks"], 2);
        assert_eq!(resolved["attribute_fields"], 10);
    }

    fn scatter_doc() -> Value {
        json!({"run": {
            "route": "scatter",
            "records_in": 1_000,
            "config": {
                "rlog_scatter_route": true,
                "rlog_scatter_scratch_need_percent": 600,
            },
            "scatter": {"scatter_rows": 1_000, "fallback_rows": 0, "fallback_reason": null},
            "two_level": {"ledger": {"level1_groups": 0}},
        }})
    }

    fn scatter_args() -> Args {
        parse(&[
            "--scratch-dir",
            "s",
            "--merge-resident-ceiling-bytes",
            "4294967296",
            "--scatter",
            "--scatter-scratch-need-percent",
            "600",
        ])
    }

    #[test]
    fn check_route_passes_a_scatter_run_that_built_every_record() {
        assert_eq!(
            check_route(&scatter_doc(), &scatter_args()),
            Vec::<String>::new()
        );
    }

    #[test]
    fn check_route_refuses_a_scatter_run_that_ignored_a_knob() {
        let mut args = scatter_args();
        args.scatter_group_memory_bytes = Some(1 << 30);
        args.scatter_spill_workers = Some(1);
        args.scatter_encode_tasks = Some(1);
        args.level2_workers = Some(1);
        let mut doc = scatter_doc();
        for key in ["spill_workers", "encode_tasks", "range_workers"] {
            doc["run"]["scatter"][key] = json!(1);
        }
        doc["run"]["scatter"]["group_memory_bytes"] = json!(1u64 << 30);
        doc["run"]["scatter"]["built_events"] = json!(1);
        assert_eq!(check_route(&doc, &args), Vec::<String>::new());
        doc["run"]["scatter"]["group_memory_bytes"] = json!(268_435_456);
        doc["run"]["scatter"]["range_workers"] = json!(4);
        assert_eq!(
            check_route(&doc, &args),
            [
                "scatter group_memory_bytes 268435456, want 1073741824",
                "scatter range_workers 4, want 1",
            ]
        );
    }

    #[test]
    fn check_route_refuses_a_scatter_run_with_any_fallback_rows() {
        let mut doc = scatter_doc();
        doc["run"]["scatter"]["fallback_rows"] = json!(1);
        assert_eq!(
            check_route(&doc, &scatter_args()),
            [
                "route \"scatter\": scatter_rows 1000 fallback_rows 1 fallback_reason null for 1000 records, want every record built by the scatter route"
            ]
        );
    }

    #[test]
    fn check_route_refuses_a_scatter_run_that_fell_back() {
        let mut doc = scatter_doc();
        doc["run"]["route"] = json!("two_level");
        doc["run"]["scatter"] =
            json!({"scatter_rows": 0, "fallback_rows": 1_000, "fallback_reason": "scratch_need"});
        doc["run"]["two_level"]["ledger"]["level1_groups"] = json!(4);
        doc["run"]["config"]["rlog_scatter_scratch_need_percent"] = json!(130);
        assert_eq!(
            check_route(&doc, &scatter_args()),
            [
                "route \"two_level\": scatter_rows 0 fallback_rows 1000 fallback_reason \"scratch_need\" for 1000 records, want every record built by the scatter route",
                "config rlog_scatter_scratch_need_percent 130, want 600",
            ]
        );
        doc["run"]["config"]["rlog_scatter_route"] = json!(false);
        assert_eq!(
            check_route(&doc, &scatter_args())[1],
            "config rlog_scatter_route false, want true"
        );
    }

    #[test]
    fn check_route_wants_level1_groups_with_a_scratch_dir_and_a_ceiling() {
        let mut doc = two_level_doc();
        doc["run"]["two_level"]["ledger"] = json!({"level1_groups": 12});
        assert_eq!(check_route(&doc, &parse(&ALL_KNOBS)), Vec::<String>::new());
        doc["run"]["route"] = json!("single_level");
        doc["run"]["two_level"]["ledger"]["level1_groups"] = json!(0);
        assert_eq!(
            check_route(&doc, &parse(&ALL_KNOBS)),
            ["route \"single_level\": level1_groups 0, want above zero"]
        );
        // Without a ceiling the bucket may plan resident, so nothing is checked.
        assert_eq!(
            check_route(&doc, &parse(&["--scratch-dir", "s"])),
            Vec::<String>::new()
        );
    }

    #[test]
    fn route_of_reads_the_ledger_not_the_flags() {
        let mut report = RunRequestReport::default();
        assert_eq!(route_of(&report, 0), "single_level");
        assert_eq!(route_of(&report, 1), "two_level");
        report.level1_groups = 3;
        assert_eq!(route_of(&report, 0), "two_level");
        report.scatter_rows = 10;
        assert_eq!(route_of(&report, 0), "scatter");
    }

    /// A bucket small enough for a debug build that still plans cursor mode
    /// under a 64 MiB ceiling, with the part and run targets lowered to fit it.
    fn small_bucket(scratch: &std::path::Path, extra: &[&str]) -> Args {
        let dir = scratch.to_str().expect("utf-8 scratch path");
        let mut flags = vec![
            "--inputs",
            "6",
            "--median-records",
            "3000",
            "--min-records",
            "2000",
            "--max-records",
            "4000",
            "--streams",
            "300",
            "--min-streams-per-object",
            "250",
            "--max-streams-per-object",
            "300",
            "--scratch-dir",
            dir,
            "--merge-resident-ceiling-bytes",
            "67108864",
            "--level1-workers",
            "1",
            "--level2-workers",
            "1",
        ];
        flags.extend_from_slice(extra);
        let args = parse(&flags);
        assert_eq!(args.validate_knobs(), Ok(()));
        args
    }

    fn compact_small(args: &Args) -> Compacted {
        compact_small_with(args, Arc::new(Mutex::new(Vec::new())))
    }

    fn compact_small_with(args: &Args, events: Arc<Mutex<Vec<CapturedEvent>>>) -> Compacted {
        let writer_id = Uuid::from_u128(u128::from(args.seed) << 64 | 0x3819);
        let objects = build_objects(args, writer_id, 1);
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("tokio runtime");
        rt.block_on(run_tuned(args, &objects, events, |config| {
            config.geometry_floor_decoded_rows = 0;
            config.rlog_l1_part_memory_target_bytes = Some(4 << 20);
            config.rlog_max_l1_part_bytes = Some(4 << 20);
            config.rlog_run_memory_target_bytes = 1 << 20;
        }))
    }

    #[test]
    fn scatter_route_builds_what_the_two_level_merge_builds() {
        let scratch = tempfile::tempdir().expect("scratch dir");
        let two_level = compact_small(&small_bucket(scratch.path(), &[]));
        let r = &two_level.report;
        assert_eq!(r["route"], "two_level", "{}", r["two_level"]);
        assert!(r["two_level"]["ledger"]["level1_groups"].as_u64() > Some(0));

        let args = small_bucket(
            scratch.path(),
            &["--scatter", "--scatter-scratch-need-percent", "1000"],
        );
        let scatter = compact_small(&args);
        let s = &scatter.report;
        let records = s["records_in"].as_u64().expect("records_in");
        assert!(records > 0);
        assert_eq!(s["route"], "scatter", "{}", s["scatter"]);
        assert_eq!(s["scatter"]["scatter_rows"].as_u64(), Some(records));
        assert_eq!(s["scatter"]["fallback_rows"].as_u64(), Some(0));
        assert_eq!(s["output_identity"], r["output_identity"]);
        let doc = json!({"run": s});
        assert_eq!(check_route(&doc, &args), Vec::<String>::new());
    }

    fn section_names() -> Vec<&'static str> {
        EncodeSections::default()
            .fields()
            .iter()
            .map(|(name, _)| *name)
            .collect()
    }

    #[test]
    fn a_scatter_run_reports_each_encode_section_once() {
        let scratch = tempfile::tempdir().expect("scratch dir");
        let args = small_bucket(
            scratch.path(),
            &["--scatter", "--scatter-scratch-need-percent", "1000"],
        );
        let events = Arc::new(Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::registry()
            .with(EventCapture {
                events: Arc::clone(&events),
            })
            .with(tracing_subscriber::filter::LevelFilter::INFO);
        let guard = tracing::subscriber::set_default(subscriber);
        let compacted = compact_small_with(&args, events);
        drop(guard);

        let run = &compacted.report;
        assert_eq!(run["route"], "scatter", "{}", run["scatter"]);
        assert_eq!(run["scatter"]["built_events"].as_u64(), Some(1));
        let doc = json!({"run": run});
        let text = serde_json::to_string(run).expect("json");
        let stages = &run["scatter"]["stages"];
        let mut total = 0.0;
        for name in section_names() {
            let key = section_key(name);
            let quoted = serde_json::to_string(&key).expect("json");
            assert_eq!(text.matches(&format!("{quoted}:")).count(), 1, "{key}");
            total += stages[key.as_str()]
                .as_f64()
                .unwrap_or_else(|| panic!("{key} is not a number: {}", stages[key.as_str()]));
        }
        let sum = stages[SECTIONS_SUM_KEY].as_f64().expect("sum is a number");
        assert!(
            (total - sum).abs() <= 1e-9 * sum.abs().max(1.0),
            "{total} {sum}"
        );
        // hygiene-allow: wall-clock -- the sections and encode_ns are two windows of one monotonic clock, one inside the other
        assert!(sum > 0.0, "{sum}");
        let pct = stages[UNATTRIBUTED_KEY].as_f64().expect("pct is a number");
        // hygiene-allow: wall-clock -- the sections and encode_ns are two windows of one monotonic clock, one inside the other
        assert!(pct >= 0.0, "{pct}");
        // 50, not 5: a debug build on a loaded host can stall between the two clock reads.
        assert_eq!(check_scatter_stages(&doc, 50.0), Vec::<String>::new());

        let table = render_table(&doc);
        let line_start = "scatter encode sections (wall us/record):";
        assert_eq!(table.matches(line_start).count(), 1, "{table}");
        let line = table
            .lines()
            .find(|l| l.starts_with(line_start))
            .expect("section line");
        for name in section_names() {
            assert_eq!(line.matches(name).count(), 1, "{name} in {line}");
        }
    }

    fn complete_scatter_doc() -> Value {
        let mut stages = serde_json::Map::new();
        for key in [
            "build_read_wall_us_per_record",
            "build_order_wall_us_per_record",
            "build_append_wall_us_per_record",
            "build_cut_wall_us_per_record",
            "build_encode_wall_us_per_record",
        ] {
            stages.insert(key.to_string(), json!(1.5));
        }
        for name in section_names() {
            stages.insert(section_key(name), json!(1.0));
        }
        stages.insert(SECTIONS_SUM_KEY.to_string(), json!(9.0));
        stages.insert(UNATTRIBUTED_KEY.to_string(), json!(2.0));
        json!({"run": {
            "route": "scatter",
            "scatter": {"built_events": 1, "stages": Value::Object(stages)},
        }})
    }

    #[test]
    fn check_scatter_stages_passes_a_complete_scatter_doc() {
        assert_eq!(
            check_scatter_stages(&complete_scatter_doc(), 5.0),
            Vec::<String>::new()
        );
    }

    #[test]
    fn check_scatter_stages_refuses_a_missing_or_duplicated_section() {
        let key = section_key("bloom_ns");
        let mut doc = complete_scatter_doc();
        doc["run"]["scatter"]["stages"]
            .as_object_mut()
            .expect("stages")
            .remove(&key);
        let failures = check_scatter_stages(&doc, 5.0);
        assert_eq!(failures.len(), 1, "{failures:?}");
        assert!(
            failures[0].starts_with(&format!("scatter stage {key}: reported 0 times")),
            "{failures:?}"
        );

        let mut doc = complete_scatter_doc();
        doc["run"]["elsewhere"] = json!({ key.as_str(): 1.0 });
        let failures = check_scatter_stages(&doc, 5.0);
        assert_eq!(failures.len(), 1, "{failures:?}");
        assert!(
            failures[0].starts_with(&format!("scatter stage {key}: reported 2 times")),
            "{failures:?}"
        );
    }

    #[test]
    fn check_scatter_stages_names_a_missing_build_timer_key() {
        let key = "build_cut_wall_us_per_record";
        let mut doc = complete_scatter_doc();
        doc["run"]["scatter"]["stages"]
            .as_object_mut()
            .expect("stages")
            .remove(key);
        let failures = check_scatter_stages(&doc, 5.0);
        assert_eq!(failures.len(), 1, "{failures:?}");
        assert!(
            failures[0].starts_with(&format!("scatter stage {key}: reported 0 times")),
            "{failures:?}"
        );
    }

    #[test]
    fn check_scatter_stages_names_a_null_section_value() {
        let key = section_key("framing_ns");
        let mut doc = complete_scatter_doc();
        doc["run"]["scatter"]["stages"][key.as_str()] = Value::Null;
        let failures = check_scatter_stages(&doc, 5.0);
        assert_eq!(failures.len(), 1, "{failures:?}");
        assert!(
            failures[0].starts_with(&format!(
                "scatter stage {key}: reported 1 times, value null"
            )),
            "{failures:?}"
        );
    }

    #[test]
    fn check_scatter_stages_refuses_a_sum_outside_the_band() {
        let with = |pct: Value| {
            let mut doc = complete_scatter_doc();
            doc["run"]["scatter"]["stages"][UNATTRIBUTED_KEY] = pct;
            check_scatter_stages(&doc, 5.0)
        };
        assert_eq!(with(json!(5.0)), Vec::<String>::new());
        assert_eq!(with(json!(0.0)), Vec::<String>::new());
        let over = with(json!(5.1));
        assert_eq!(over.len(), 1, "{over:?}");
        assert!(over[0].contains("above 5"), "{over:?}");
        let negative = with(json!(-0.5));
        assert_eq!(negative.len(), 1, "{negative:?}");
        assert!(
            negative[0].contains("encode sections sum to more than encode_ns"),
            "{negative:?}"
        );
        let null = with(Value::Null);
        assert_eq!(null.len(), 1, "{null:?}");
        assert!(null[0].starts_with(&format!("scatter stage {UNATTRIBUTED_KEY}:")));
    }

    #[test]
    fn check_scatter_stages_refuses_a_scatter_run_without_one_built_event() {
        for n in [0, 2] {
            let mut doc = complete_scatter_doc();
            doc["run"]["scatter"]["built_events"] = json!(n);
            let failures = check_scatter_stages(&doc, 5.0);
            assert_eq!(failures.len(), 1, "{failures:?}");
            assert!(
                failures[0].contains(&format!("built_events {n}, want exactly 1")),
                "{failures:?}"
            );
        }
    }

    #[test]
    fn check_scatter_stages_checks_nothing_on_another_route() {
        let mut doc = complete_scatter_doc();
        doc["run"]["route"] = json!("two_level");
        for (_, v) in doc["run"]["scatter"]["stages"]
            .as_object_mut()
            .expect("stages")
        {
            *v = Value::Null;
        }
        doc["run"]["scatter"]["built_events"] = json!(0);
        assert_eq!(check_scatter_stages(&doc, 5.0), Vec::<String>::new());
    }

    #[test]
    fn build_timers_read_every_section_the_writer_names() {
        let mut fields = BTreeMap::new();
        for (i, name) in section_names().iter().enumerate() {
            fields.insert(format!("encode_sections_{name}"), (100 + i).to_string());
        }
        fields.insert("encode_ns".to_string(), "5000".to_string());
        let event = CapturedEvent {
            at: Instant::now(),
            cpu_s: 0.0,
            level: tracing::Level::INFO,
            message: BUILT_EVENT.to_string(),
            fields: fields.clone(),
        };
        let timers = BuildTimers::from_event(Some(&event));
        let want: Vec<Option<u64>> = (0..9).map(|i| Some(100 + i)).collect();
        assert_eq!(timers.sections.to_vec(), want);
        assert_eq!(timers.encode_ns, Some(5000));

        let missing = format!("encode_sections_{}", section_names()[3]);
        fields.remove(&missing);
        let event = CapturedEvent { fields, ..event };
        let timers = BuildTimers::from_event(Some(&event));
        let mut want = want;
        want[3] = None;
        assert_eq!(timers.sections.to_vec(), want);
        assert_eq!(timers.sections_sum_ns(), None);
    }

    #[test]
    fn check_route_fails_a_scatter_run_that_fell_back_to_two_level() {
        let scratch = tempfile::tempdir().expect("scratch dir");
        let args = small_bucket(
            scratch.path(),
            &["--scatter", "--scatter-scratch-need-percent", "1"],
        );
        let fell_back = compact_small(&args);
        let s = &fell_back.report;
        let records = s["records_in"].as_u64().expect("records_in");
        assert_eq!(s["route"], "two_level", "{}", s["scatter"]);
        assert_eq!(s["scatter"]["scatter_rows"].as_u64(), Some(0));
        assert_eq!(s["scatter"]["fallback_rows"].as_u64(), Some(records));
        assert!(s["scatter"]["fallback_reason"].is_string());
        let failures = check_route(&json!({"run": s}), &args);
        assert_eq!(failures.len(), 1, "{failures:?}");
        assert!(
            failures[0].starts_with("route \"two_level\": scatter_rows 0 fallback_rows"),
            "{failures:?}"
        );
    }

    fn mark(wall_s: f64, cpu_s: f64) -> Option<Mark> {
        Some(Mark { wall_s, cpu_s })
    }

    #[test]
    fn two_level_report_splits_at_the_events() {
        let split = two_level_report(
            mark(1.0, 1.0),
            mark(3.0, 5.0),
            mark(13.0, 45.0),
            mark(33.0, 95.0),
            Mark {
                wall_s: 34.0,
                cpu_s: 96.0,
            },
            1_000_000,
        );
        let want: [(&str, f64); 11] = [
            ("plan_wall_s", 2.0),
            ("plan_cpu_s", 4.0),
            ("level1_wall_s", 10.0),
            ("level1_cpu_s", 40.0),
            ("level1_cpu_us_per_record", 40.0),
            ("level2_wall_s", 20.0),
            ("level2_cpu_s", 50.0),
            ("level2_cpu_us_per_record", 50.0),
            ("publish_wall_s", 1.0),
            ("publish_cpu_s", 1.0),
            ("levels_share_of_process_cpu", 90.0 / 96.0),
        ];
        for (key, value) in want {
            assert_eq!(
                split[key].as_f64().map(f64::to_bits),
                Some(value.to_bits()),
                "{key}: {}",
                split[key]
            );
        }
    }

    #[test]
    fn two_level_report_leaves_the_levels_null_on_a_single_level_run() {
        let split = two_level_report(
            mark(1.0, 1.0),
            mark(3.0, 5.0),
            None,
            mark(33.0, 95.0),
            Mark {
                wall_s: 34.0,
                cpu_s: 96.0,
            },
            1_000_000,
        );
        for key in TWO_LEVEL_FIGURES {
            assert!(split[key].is_null(), "{key}: {}", split[key]);
        }
        assert_eq!(split["plan_cpu_s"], 4.0);
    }

    /// A two-level document consistent with `ALL_KNOBS`.
    fn two_level_doc() -> Value {
        let split = two_level_report(
            mark(1.0, 1.0),
            mark(3.0, 5.0),
            mark(13.0, 45.0),
            mark(33.0, 95.0),
            Mark {
                wall_s: 34.0,
                cpu_s: 96.0,
            },
            1_000_000,
        );
        json!({"run": {
            "route": "two_level",
            "config": {
                "level1_workers": 3,
                "level2_workers": 1,
                "rlog_run_block_target_records": 8_192,
                "rlog_range_records": 1_000_000_000u64,
                "merge_resident_ceiling_bytes": 4_294_967_296u64,
            },
            "two_level": {
                "two_level_events": 1,
                "event_fields": {"level1_workers": "3", "level2_workers": "1"},
                "split": split,
            },
        }})
    }

    #[test]
    fn check_two_level_passes_a_consistent_two_level_run() {
        assert_eq!(
            check_two_level(&two_level_doc(), &parse(&ALL_KNOBS)),
            Vec::<String>::new()
        );
    }

    #[test]
    fn check_two_level_checks_nothing_without_a_scratch_dir() {
        assert_eq!(
            check_two_level(&json!({}), &parse(&[])),
            Vec::<String>::new()
        );
    }

    #[test]
    fn check_two_level_refuses_a_single_level_route() {
        let mut doc = two_level_doc();
        doc["run"]["route"] = json!("single_level");
        doc["run"]["two_level"]["two_level_events"] = json!(0);
        doc["run"]["two_level"]["event_fields"] = Value::Null;
        doc["run"]["two_level"]["split"]["level2_cpu_s"] = Value::Null;
        let failures = check_two_level(&doc, &parse(&ALL_KNOBS));
        assert_eq!(
            failures,
            [
                "route \"single_level\" with 0 two-level events, want two_level with 1",
                "figure level2_cpu_s: reported 1 times, value null",
                "two-level event level1_workers null, want 3",
                "two-level event level2_workers null, want 1",
            ]
        );
    }

    #[test]
    fn check_two_level_refuses_a_duplicated_or_non_positive_figure() {
        let mut doc = two_level_doc();
        doc["run"]["timeline"] = json!({"level1_cpu_s": 40.0});
        doc["run"]["two_level"]["split"]["level2_wall_s"] = json!(0.0);
        let failures = check_two_level(&doc, &parse(&ALL_KNOBS));
        assert_eq!(
            failures,
            [
                "figure level1_cpu_s: reported 2 times, value 40.0",
                "figure level2_wall_s: reported 1 times, value 0.0",
            ]
        );
    }

    #[test]
    fn check_two_level_refuses_a_share_outside_the_band() {
        for share in [0.79, 1.01] {
            let mut doc = two_level_doc();
            doc["run"]["two_level"]["split"]["levels_share_of_process_cpu"] = json!(share);
            let (lo, hi) = LEVELS_SHARE_BAND;
            assert_eq!(
                check_two_level(&doc, &parse(&ALL_KNOBS)),
                [format!(
                    "levels cover {share:.3} of process CPU, band [{lo}, {hi}]"
                )]
            );
        }
        for share in [0.80, 1.0] {
            let mut doc = two_level_doc();
            doc["run"]["two_level"]["split"]["levels_share_of_process_cpu"] = json!(share);
            assert_eq!(
                check_two_level(&doc, &parse(&ALL_KNOBS)),
                Vec::<String>::new()
            );
        }
    }

    #[test]
    fn check_two_level_refuses_a_knob_the_run_did_not_carry() {
        let mut doc = two_level_doc();
        doc["run"]["config"]["rlog_run_block_target_records"] = json!(1_024);
        doc["run"]["two_level"]["event_fields"]["level2_workers"] = json!("2");
        assert_eq!(
            check_two_level(&doc, &parse(&ALL_KNOBS)),
            [
                "config rlog_run_block_target_records 1024, want 8192",
                "two-level event level2_workers \"2\", want 1",
            ]
        );
    }

    fn census_doc() -> Value {
        json!({
            "run": {"records_in": 100},
            "copy_census": {
                "classified_rows": 100,
                "classified_bytes": 900,
                "inputs_blocks_section_bytes": 900,
                "copyable": {"blocks": 1, "rows": 60, "bytes": 500},
                "reasons": {
                    "overlap": {"blocks": 1, "rows": 40, "bytes": 400},
                    "min_rows": {"blocks": 0, "rows": 0, "bytes": 0},
                },
                "overlap_cross_check_mismatches": 0,
            },
        })
    }

    #[test]
    fn check_copy_census_passes_exact_totals() {
        assert_eq!(check_copy_census(&census_doc(), true), Vec::<String>::new());
        assert_eq!(
            check_copy_census(&json!({"copy_census": null}), false),
            Vec::<String>::new()
        );
    }

    #[test]
    fn check_copy_census_refuses_totals_off_by_one() {
        let mut doc = census_doc();
        doc["copy_census"]["classified_rows"] = json!(101);
        assert_eq!(
            check_copy_census(&doc, true),
            [
                "copy census classified_rows 101 != 100",
                "copy census rows: copyable plus reasons 100 != classified_rows 101",
            ]
        );
        let mut doc = census_doc();
        doc["copy_census"]["inputs_blocks_section_bytes"] = json!(901);
        assert_eq!(
            check_copy_census(&doc, true),
            ["copy census classified_bytes 900 != 901"]
        );
        let mut doc = census_doc();
        doc["copy_census"]["overlap_cross_check_mismatches"] = json!(1);
        assert_eq!(
            check_copy_census(&doc, true),
            ["copy census overlap cross-check mismatches 1"]
        );
        assert_eq!(
            check_copy_census(&json!({"copy_census": null}), true),
            ["copy census: --copy-census set but no copy_census reported"]
        );
        let mut doc = census_doc();
        doc["copy_census"]
            .as_object_mut()
            .expect("object")
            .remove("classified_bytes");
        assert_eq!(
            check_copy_census(&doc, true)[0],
            "copy census classified_bytes: reported 0 times, value null"
        );
    }

    /// Writes `objects` as `.rseg` files, plus a manifest the loader skips.
    fn write_l0_dir(dir: &std::path::Path, objects: &[L0Object]) {
        for (i, o) in objects.iter().enumerate() {
            std::fs::write(dir.join(format!("{i:04}.rseg")), &o.bytes).expect("write object");
        }
        std::fs::write(dir.join("MANIFEST.txt"), b"manifest").expect("write manifest");
    }

    #[test]
    fn l0_dir_flags_are_validated() {
        let dir = ["--l0-dir", "/nonexistent"];
        assert_eq!(parse(&dir).validate_knobs(), Ok(()));
        let with = |extra: &[&str]| {
            let mut flags = dir.to_vec();
            flags.extend_from_slice(extra);
            parse(&flags).validate_knobs()
        };
        assert_eq!(with(&["--drop-constant-fields"]), Ok(()));
        assert_eq!(with(&["--l0-reencode"]), Ok(()));
        assert!(with(&["--shape", "cluster"]).is_err());
        assert!(with(&["--fields", "3"]).is_err());
        assert!(with(&["--l0-reencode", "--drop-constant-fields"]).is_err());
        assert!(parse(&["--l0-reencode"]).validate_knobs().is_err());
        assert!(parse(&["--drop-constant-fields"]).validate_knobs().is_err());
        assert!(
            parse(&["--l1-part-memory-target-bytes", "0"])
                .validate_knobs()
                .is_err()
        );
        assert!(
            parse(&["--run-memory-target-bytes", "0"])
                .validate_knobs()
                .is_err()
        );
        let args = parse(&[
            "--l1-part-memory-target-bytes",
            "16777216",
            "--run-memory-target-bytes",
            "1048576",
            "--geometry-floor-decoded-rows",
            "0",
        ]);
        let (config, _) = compactor_config(&args, RequestLedger::new());
        assert_eq!(
            (
                config.rlog_l1_part_memory_target_bytes,
                config.rlog_max_l1_part_bytes,
                config.rlog_run_memory_target_bytes,
                config.geometry_floor_decoded_rows,
            ),
            (Some(16_777_216), Some(16_777_216), 1_048_576, 0)
        );
    }

    /// A directory of generated cluster objects loads with its bytes kept,
    /// and with `--drop-constant-fields` re-encodes without any cell the
    /// generator made stream-constant, counting at least those as omitted.
    #[test]
    fn l0_dir_loads_the_objects_and_drops_stream_constant_cells() {
        let args = cluster_args(&[]);
        let writer_id = Uuid::from_u128(7);
        let generated = build_objects(&args, writer_id, 1);
        let dir = tempfile::tempdir().expect("tempdir");
        write_l0_dir(dir.path(), &generated);

        let (kept, source) = load_l0_objects(&parse(&[]), dir.path()).expect("load");
        assert_eq!(source["skipped"].as_array().map(Vec::len), Some(1));
        assert_eq!(source["reencoded"], false);
        assert_eq!(kept.len(), generated.len());
        let generator_constant: u64 = generated.iter().map(|o| o.cells.constant_cells).sum();
        let loaded_constant: u64 = kept.iter().map(|o| o.cells.constant_cells).sum();
        assert!(loaded_constant >= generator_constant && generator_constant > 0);
        for (k, g) in kept.iter().zip(&generated) {
            assert_eq!(k.bytes, g.bytes);
            assert_eq!(
                (k.records, k.streams, k.min_ts, k.max_ts),
                (g.records, g.streams, g.min_ts, g.max_ts)
            );
            assert_eq!(k.cells.cells, g.cells.cells);
        }

        let drop_args = parse(&["--drop-constant-fields"]);
        let (dropped, source) = load_l0_objects(&drop_args, dir.path()).expect("load");
        assert_eq!(source["reencoded"], true);
        let omitted: u64 = dropped.iter().map(|o| o.cells.omitted_constant_cells).sum();
        assert_eq!(omitted, loaded_constant);
        for (d, k) in dropped.iter().zip(&kept) {
            assert_eq!(d.records, k.records);
            assert_eq!(d.cells.constant_cells, 0);
            assert_eq!(
                d.cells.cells + d.cells.omitted_constant_cells,
                k.cells.cells
            );
            let rows = decoded(&d.bytes);
            assert_eq!(rows.len() as u64, d.records);
            assert!(
                rows.iter()
                    .all(|r| r.attrs.iter().all(|(n, _)| !is_constant_field(n)))
            );
        }
    }

    /// `--census` reports every figure once, and the check refuses a
    /// missing or duplicated figure and a row count off the objects'.
    #[test]
    fn census_reports_every_figure_once_and_checks_the_rows() {
        let args = cluster_args(&[]);
        let objects = build_objects(&args, Uuid::from_u128(7), 1);
        let records: u64 = objects.iter().map(|o| o.records).sum();
        let census = run_census_doc(&objects);
        assert_eq!(check_census(&census, records), Vec::<String>::new());
        assert_eq!(census_keys().len(), 13 + 8 * 4 + 7 + 2 * 6);
        assert_eq!(census["rows"].as_u64(), Some(records));

        let (doc, failures) = census_report(&args, &objects, Value::Null);
        assert_eq!(failures, Vec::<String>::new());
        assert_eq!(doc["checks"]["failures"], json!([]));
        let rows = doc["workload"]["rows_per_stream_per_object"]
            .as_f64()
            .expect("rows per stream per object");
        let banded = cluster_args(&["--expect-rows-per-stream-per-object", "1000,2000"]);
        let (doc, failures) = census_report(&banded, &objects, Value::Null);
        let want = [format!(
            "workload rows_per_stream_per_object {rows:.4}, band [1000, 2000]"
        )];
        assert_eq!(failures, want);
        assert_eq!(doc["checks"]["failures"], json!(want));

        assert_eq!(
            check_census(&census, records + 1),
            [format!(
                "census rows {records} != the objects' records {}",
                records + 1
            )]
        );
        let mut missing = census.clone();
        missing.as_object_mut().expect("object").remove("a_at_m4");
        assert_eq!(
            check_census(&missing, records),
            ["census a_at_m4: reported 0 times, value null"]
        );
        let mut doubled = census.clone();
        doubled["model"]["a_at_m4"] = json!(0.5);
        assert_eq!(
            check_census(&doubled, records)[0],
            format!(
                "census a_at_m4: reported 2 times, value {}",
                census["a_at_m4"]
            )
        );
    }

    /// A saved run document that satisfies every precondition of `fixture`.
    fn m2_run(fixture: M2Fixture, scatter: bool, cpu: f64) -> Value {
        let (shape, fields, objects) = fixture.bucket();
        let count_index = (fixture == M2Fixture::ClusterIndex)
            .then(|| json!({"outputs": 1, "result": "built", "abandoned": null, "terms": 40}));
        json!({
            "host": {"available_parallelism": 16},
            "workload": {"shape": shape},
            "checks": {"failures": []},
            "run": {
                "build": {"profile": "release", "binary_blake3": "abc"},
                "config": {
                    "attribute_fields": fields,
                    "merge_resident_ceiling_bytes": null,
                    "merge_cursor_budget_bytes": M2_CURSOR_BUDGET_BYTES,
                    "rlog_scatter_scratch_need_percent": if scatter { 300 } else { 130 },
                },
                "l0_objects": objects,
                "l0_bytes": 5_000,
                "records_in": 1_000,
                "route": if scatter { "scatter" } else { "single_level" },
                "merge_read_mode": "resident",
                "read_mode_event_fields": {"scatter_widened": scatter.to_string()},
                "scatter": {
                    "scatter_rows": if scatter { 1_000 } else { 0 },
                    "fallback_rows": 0,
                    "fallback_reason": null,
                    "scratch_over_stored": if scatter { json!(1.64) } else { Value::Null },
                },
                "cpu_us_per_input_row": cpu,
                "peak_rss_bytes": if scatter { 3_000_000_000u64 } else { 2_000_000_000 },
                "request_ledger": {
                    "block_read": {"requests": 230},
                    "part_put": {"requests": 2},
                },
                "output_identity": {"l1_segments_blake3": "s", "compaction_record_blake3": "c"},
                "count_index": count_index,
            },
        })
    }

    type Arm = Vec<(String, Value)>;

    fn m2_arms(fixture: M2Fixture, single_cpu: f64, scatter_cpu: f64) -> (Arm, Arm) {
        let arm = |name: &str, scatter: bool, cpu: f64| -> Arm {
            (1..=fixture.pairs())
                .map(|i| (format!("{name}-{i}"), m2_run(fixture, scatter, cpu)))
                .collect()
        };
        (arm("a", false, single_cpu), arm("b", true, scatter_cpu))
    }

    fn verdict_of(fixture: M2Fixture, single: &Arm, scatter: &Arm) -> Value {
        m2_report(fixture, single, scatter, None)["m2"].clone()
    }

    fn failed_preconditions(m2: &Value) -> Vec<&str> {
        m2["preconditions"]
            .as_array()
            .expect("preconditions")
            .iter()
            .filter(|p| p["ok"] != true)
            .filter_map(|p| p["name"].as_str())
            .collect()
    }

    #[test]
    fn m2_verdict_refuses_a_missing_or_duplicated_figure() {
        let fixture = M2Fixture::Cluster;
        let (single, scatter) = m2_arms(fixture, 25.0, 12.4);
        let m2 = verdict_of(fixture, &single, &scatter);
        assert_eq!(m2["verdict"], "HIT", "{m2}");
        let figures: Vec<(String, Value)> = m2["figures"]
            .as_object()
            .expect("figures")
            .clone()
            .into_iter()
            .collect();
        assert_eq!(check_m2_figures(&figures, fixture), Vec::<String>::new());

        // The spread's band starts at zero, so a missing figure read as zero
        // would pass it.
        let mut missing = figures.clone();
        missing.retain(|(k, _)| k != "single_cpu_spread");
        assert_eq!(
            check_m2_figures(&missing, fixture),
            ["figure single_cpu_spread: reported 0 times, value null"]
        );
        let mut null = figures.clone();
        for (key, figure) in &mut null {
            if key == "single_cpu_spread" {
                figure["value"] = Value::Null;
            }
        }
        assert_eq!(
            check_m2_figures(&null, fixture),
            ["figure single_cpu_spread: reported 1 times, value null"]
        );
        let mut twice = figures.clone();
        twice.push(("r".to_string(), json!({"value": 0.5})));
        let got = check_m2_figures(&twice, fixture);
        assert_eq!(got.len(), 1, "{got:?}");
        assert!(got[0].starts_with("figure r: reported 2 times"), "{got:?}");

        // A duplicate key in an input document, which `Value` would drop.
        let text = m2_run(fixture, false, 25.0).to_string();
        assert!(m2_document(&text).is_ok());
        let doubled = text.replacen(
            "\"cpu_us_per_input_row\":",
            "\"cpu_us_per_input_row\":1.0,\"cpu_us_per_input_row\":",
            1,
        );
        assert!(serde_json::from_str::<Value>(&doubled).is_ok());
        let error = m2_document(&doubled).expect_err("duplicate key");
        assert!(
            error.starts_with("key \"cpu_us_per_input_row\" appears twice in one object"),
            "{error}"
        );

        // Through `m2_main`: the same documents exit 0, and 2 once one of
        // them names a key twice.
        let dir = tempfile::tempdir().expect("tempdir");
        let mut flags = vec![
            "--m2-verdict".to_string(),
            "--m2-fixture".to_string(),
            "cluster".to_string(),
        ];
        for (flag, arm) in [("--m2-single", &single), ("--m2-scatter", &scatter)] {
            for (name, doc) in arm {
                let path = dir.path().join(name);
                std::fs::write(&path, doc.to_string()).expect("write run");
                flags.push(flag.to_string());
                flags.push(path.to_str().expect("utf-8 path").to_string());
            }
        }
        let flags: Vec<&str> = flags.iter().map(String::as_str).collect();
        assert_eq!(m2_main(&parse(&flags)), 0);
        std::fs::write(dir.path().join("a-1"), &doubled).expect("write run");
        assert_eq!(m2_main(&parse(&flags)), 2);

        // Through the whole report: an arm without a peak RSS has no delta.
        let mut single = single;
        single[2].1["run"]["peak_rss_bytes"] = Value::Null;
        let m2 = verdict_of(fixture, &single, &scatter);
        assert_eq!(m2["verdict"], "INVALID");
        assert_eq!(
            m2["failures"],
            json!(["figure peak_rss_delta_bytes: reported 1 times, value null"])
        );
    }

    #[test]
    fn m2_verdict_reads_the_bars_at_their_edges() {
        let cases = [
            (M2Fixture::Cluster, 0.70_f64, "HIT"),
            (M2Fixture::Cluster, 0.70_f64.next_up(), "INCONCLUSIVE"),
            (M2Fixture::Cluster, 0.85, "INCONCLUSIVE"),
            (M2Fixture::Cluster, 0.85_f64.next_up(), "MISS"),
            (M2Fixture::Fields8, 1.00, "HIT"),
            (M2Fixture::Fields8, 1.00_f64.next_up(), "INCONCLUSIVE"),
            (M2Fixture::Fields8, 1.10, "INCONCLUSIVE"),
            (M2Fixture::Fields8, 1.10_f64.next_up(), "MISS"),
            (M2Fixture::Profile, 0.90, "HIT"),
            (M2Fixture::Profile, 0.90_f64.next_up(), "INCONCLUSIVE"),
        ];
        for (fixture, r, want) in cases {
            assert_eq!(m2_ratio_verdict(fixture, r), want, "{fixture:?} {r}");
            // A single-level median of 1 makes r the scatter median's bits.
            // On the cluster fixture both medians are then out of band, which
            // holds a HIT and leaves the other verdicts standing.
            let (single, scatter) = m2_arms(fixture, 1.0, r);
            let m2 = verdict_of(fixture, &single, &scatter);
            let want = if fixture == M2Fixture::Cluster && want == "HIT" {
                "HIT_PENDING_SURPRISE"
            } else {
                want
            };
            assert_eq!(m2["verdict"], want, "{fixture:?} {r}: {m2}");
            let got = m2["figures"]["r"]["value"].as_f64().expect("r");
            assert_eq!(got.to_bits(), r.to_bits());
        }

        // Each cluster band, inclusive at both edges.
        type Set = fn(&mut Arm, &mut Arm, f64);
        fn nothing(_: &mut Arm, _: &mut Arm, _: f64) {}
        fn scratch(_: &mut Arm, b: &mut Arm, v: f64) {
            for (_, d) in b {
                d["run"]["scatter"]["scratch_over_stored"] = json!(v);
            }
        }
        // The single arm makes one request, so the ratio is the scatter count.
        fn gets(a: &mut Arm, b: &mut Arm, v: f64) {
            for (arm, v) in [(a, 1.0), (b, v)] {
                for (_, d) in arm {
                    d["run"]["request_ledger"]["block_read"]["requests"] = json!(v);
                }
            }
        }
        fn rss(_: &mut Arm, b: &mut Arm, delta: f64) {
            for (_, d) in b {
                d["run"]["peak_rss_bytes"] = json!(2_000_000_000u64 + delta as u64);
            }
        }
        // (single CPU, scatter CPU, setter, value, inside the band)
        let edges: [(f64, f64, Set, f64, bool); 18] = [
            (20.0, 12.4, nothing, 0.0, true),
            (20.0_f64.next_down(), 12.4, nothing, 0.0, false),
            (30.0, 12.4, nothing, 0.0, true),
            (30.0_f64.next_up(), 12.4, nothing, 0.0, false),
            (25.0, 9.9, nothing, 0.0, true),
            (25.0, 9.9_f64.next_down(), nothing, 0.0, false),
            (25.0, 14.9, nothing, 0.0, true),
            (25.0, 14.9_f64.next_up(), nothing, 0.0, false),
            (25.0, 12.4, scratch, 1.30, true),
            (25.0, 12.4, scratch, 1.30_f64.next_down(), false),
            (25.0, 12.4, scratch, 2.20, true),
            (25.0, 12.4, scratch, 2.20_f64.next_up(), false),
            (25.0, 12.4, gets, 0.50, true),
            (25.0, 12.4, gets, 0.50_f64.next_down(), false),
            (25.0, 12.4, gets, 1.10, true),
            (25.0, 12.4, gets, 1.10_f64.next_up(), false),
            (25.0, 12.4, rss, 4_294_967_296.0, true),
            (25.0, 12.4, rss, 4_294_967_297.0, false),
        ];
        let fixture = M2Fixture::Cluster;
        for (i, (cpu_a, cpu_b, set, value, inside)) in edges.into_iter().enumerate() {
            let (mut single, mut scatter) = m2_arms(fixture, cpu_a, cpu_b);
            set(&mut single, &mut scatter, value);
            let m2 = verdict_of(fixture, &single, &scatter);
            let want = if inside {
                "HIT"
            } else {
                "HIT_PENDING_SURPRISE"
            };
            assert_eq!(m2["verdict"], want, "edge {i}: {m2}");
            let out = m2["out_of_band"].as_array().expect("out_of_band");
            assert_eq!(out.len(), usize::from(!inside), "edge {i}: {out:?}");
        }

        // A spread of exactly 0.10 passes, the next one up does not.
        for (arm, median, lo, hi) in [(0, 20.0, 19.0, 21.0_f64), (1, 10.0, 9.5, 10.5_f64)] {
            for (hi, ok) in [(hi, true), (hi.next_up(), false)] {
                let mut arms = m2_arms(fixture, 20.0, 10.0);
                let runs = if arm == 0 { &mut arms.0 } else { &mut arms.1 };
                for (i, cpu) in [lo, median, median, median, hi].into_iter().enumerate() {
                    runs[i].1["run"]["cpu_us_per_input_row"] = json!(cpu);
                }
                let m2 = verdict_of(fixture, &arms.0, &arms.1);
                let want = if ok { "HIT" } else { "INVALID" };
                assert_eq!(m2["verdict"], want, "arm {arm} high {hi}: {m2}");
                if ok {
                    let key = ["single_cpu_spread", "scatter_cpu_spread"][arm];
                    let got = m2["figures"][key]["value"].as_f64().expect(key);
                    assert_eq!(got.to_bits(), 0.10_f64.to_bits());
                }
            }
        }
    }

    #[test]
    fn m2_verdict_holds_a_hit_with_a_band_miss() {
        let fixture = M2Fixture::Cluster;
        // r is 0.60 in every case.
        type Break = fn(&mut Arm);
        fn keep(_: &mut Arm) {}
        let cases: [(&str, f64, f64, Break); 5] = [
            ("single_cpu_us_per_row_median", 18.0, 10.8, keep),
            ("scatter_cpu_us_per_row_median", 25.0, 15.0, keep),
            ("scratch_over_stored_median", 22.0, 13.2, |b| {
                for (_, d) in b {
                    d["run"]["scatter"]["scratch_over_stored"] = json!(2.5);
                }
            }),
            ("peak_rss_delta_bytes", 22.0, 13.2, |b| {
                for (_, d) in b {
                    d["run"]["peak_rss_bytes"] = json!(8_000_000_000u64);
                }
            }),
            ("block_get_ratio", 22.0, 13.2, |b| {
                for (_, d) in b {
                    d["run"]["request_ledger"]["block_read"]["requests"] = json!(460);
                }
            }),
        ];
        for (key, cpu_a, cpu_b, break_it) in cases {
            let (single, mut scatter) = m2_arms(fixture, cpu_a, cpu_b);
            break_it(&mut scatter);
            let m2 = verdict_of(fixture, &single, &scatter);
            let r = m2["figures"]["r"]["value"].as_f64().expect("r");
            assert!((r - 0.60).abs() < 1e-12, "{key}: r {r}");
            assert_eq!(m2["verdict"], "HIT_PENDING_SURPRISE", "{key}: {m2}");
            assert_eq!(m2_exit_code("HIT_PENDING_SURPRISE"), 1);
            let figure = &m2["figures"][key];
            assert_eq!(
                m2["out_of_band"],
                json!([{"figure": key, "value": figure["value"], "band": figure["band"]}])
            );
        }

        // INCONCLUSIVE and MISS stand, with the figure still listed.
        for (cpu_b, want) in [(18.75, "INCONCLUSIVE"), (23.0, "MISS")] {
            let (single, scatter) = m2_arms(fixture, 25.0, cpu_b);
            let m2 = verdict_of(fixture, &single, &scatter);
            assert_eq!(m2["verdict"], want, "{m2}");
            assert_eq!(
                m2["out_of_band"][0]["figure"],
                "scatter_cpu_us_per_row_median"
            );
            assert_eq!(m2["out_of_band"][0]["band"], json!([9.9, 14.9]));
        }

        // Only the cluster fixture is held.
        let fixture = M2Fixture::Fields8;
        let (single, mut scatter) = m2_arms(fixture, 8.0, 8.0);
        for (_, d) in &mut scatter {
            d["run"]["request_ledger"]["block_read"]["requests"] = json!(460);
        }
        let m2 = verdict_of(fixture, &single, &scatter);
        assert_eq!(m2["verdict"], "HIT", "{m2}");
        assert_eq!(m2["out_of_band"][0]["figure"], "block_get_ratio");
    }

    #[test]
    fn m2_verdict_applies_the_rss_bar_only_on_16_cores() {
        let fixture = M2Fixture::Cluster;
        let (mut single, mut scatter) = m2_arms(fixture, 25.0, 12.4);
        let m2 = verdict_of(fixture, &single, &scatter);
        assert_eq!(m2["rss_bar_applied"], true);
        assert_eq!(m2.get("rss_bar_reason"), None);

        for (_, d) in single.iter_mut().chain(&mut scatter) {
            d["host"]["available_parallelism"] = json!(8);
        }
        for (_, d) in &mut scatter {
            d["run"]["peak_rss_bytes"] = json!(8_000_000_000u64);
        }
        let m2 = verdict_of(fixture, &single, &scatter);
        assert_eq!(m2["verdict"], "HIT", "{m2}");
        assert_eq!(m2["rss_bar_applied"], false);
        assert_eq!(
            m2["rss_bar_reason"],
            "available_parallelism is 8, the bar assumes 16"
        );
        assert_eq!(m2["figures"]["peak_rss_delta_bytes"]["band"], Value::Null);
    }

    /// A committed verdict document's per-run figures, laid over [`m2_run`].
    /// The document carries no per-run output identity, build profile, config,
    /// host, workload, object count or widening fields, so those come from the
    /// template and the replay does not check them. The scatter and fallback
    /// row counts are inferred from the fallback reason, and the run checks
    /// from the surprises list.
    fn replayed_arm(fixture: M2Fixture, committed: &Value, scatter: bool) -> Arm {
        let m2 = &committed["m2"];
        let surprises = m2["surprises"].as_array().expect("surprises");
        m2["runs"][if scatter { "scatter" } else { "single" }]
            .as_array()
            .expect("runs")
            .iter()
            .map(|kept| {
                let name = kept["file"].as_str().expect("file").to_string();
                let mut d = m2_run(fixture, scatter, 0.0);
                for key in [
                    "cpu_us_per_input_row",
                    "route",
                    "merge_read_mode",
                    "records_in",
                    "l0_bytes",
                    "peak_rss_bytes",
                    "count_index",
                ] {
                    d["run"][key] = kept[key].clone();
                }
                for key in ["block_read", "part_put"] {
                    d["run"]["request_ledger"][key]["requests"] =
                        kept[format!("{key}_requests")].clone();
                }
                d["run"]["build"]["binary_blake3"] = m2["binary_blake3"].clone();
                let sc = &mut d["run"]["scatter"];
                sc["scratch_over_stored"] = kept["scratch_over_stored_of_run"].clone();
                sc["fallback_reason"] = kept["fallback_reason"].clone();
                if kept["fallback_reason"] == "scratch_need" {
                    sc["scatter_rows"] = json!(0);
                    sc["fallback_rows"] = kept["records_in"].clone();
                } else if scatter {
                    sc["scatter_rows"] = kept["records_in"].clone();
                }
                let prefix = format!("{name}: ");
                let failures: Vec<&str> = surprises
                    .iter()
                    .filter_map(|s| s.as_str()?.strip_prefix(&prefix))
                    .collect();
                d["checks"]["failures"] = json!(failures);
                (name, d)
            })
            .collect()
    }

    #[test]
    fn m2_verdict_gives_every_committed_verdict_on_its_per_run_figures() {
        macro_rules! committed {
            ($name:literal) => {
                serde_json::from_str::<Value>(include_str!(concat!(
                    "../../fixtures/rlog_m2/run_2026-12-24/",
                    $name,
                    "-verdict.json"
                )))
                .expect($name)
            };
        }
        let cluster = committed!("cluster");
        for (fixture, document, want) in [
            (M2Fixture::Cluster, cluster.clone(), "INCONCLUSIVE"),
            (M2Fixture::ClusterIndex, committed!("cluster-index"), "HIT"),
            (M2Fixture::Profile, committed!("profile"), "REFUSED"),
            (M2Fixture::Fields8, committed!("fields8"), "INCONCLUSIVE"),
        ] {
            let single = replayed_arm(fixture, &document, false);
            let scatter = replayed_arm(fixture, &document, true);
            let reference = fixture.needs_reference().then_some(&cluster);
            let report = m2_report(fixture, &single, &scatter, reference);
            let (got, kept) = (&report["m2"], &document["m2"]);
            assert_eq!(kept["verdict"], want);
            assert_eq!(got["verdict"], want, "{fixture:?}: {got}");
            assert_eq!(got["failures"], kept["failures"], "{fixture:?}");
            for key in fixture.figures() {
                let (got, kept) = (
                    &got["figures"][key]["value"],
                    &kept["figures"][key]["value"],
                );
                match (got.as_f64(), kept.as_f64()) {
                    // Parsing a printed float can move its last bit.
                    (Some(got), Some(kept)) => assert!(
                        (got - kept).abs() <= kept.abs() * 1e-12,
                        "{fixture:?} {key}: {got} against {kept}"
                    ),
                    _ => assert_eq!(got, kept, "{fixture:?} {key}"),
                }
            }
            let kept_failed: Vec<&str> = failed_preconditions(kept);
            assert_eq!(failed_preconditions(got), kept_failed, "{fixture:?}");
        }
    }

    #[test]
    fn m2_verdict_refuses_an_identity_difference() {
        let fixture = M2Fixture::Cluster;
        let (single, mut scatter) = m2_arms(fixture, 25.0, 12.4);
        scatter[3].1["run"]["output_identity"]["l1_segments_blake3"] = json!("t");
        let m2 = verdict_of(fixture, &single, &scatter);
        assert_eq!(m2["verdict"], "IDENTITY_MISMATCH");
        assert_eq!(m2["figures"]["identity_equal"]["value"], false);
        assert_eq!(m2["identity_mismatches"].as_array().map(Vec::len), Some(1));
        assert_eq!(m2["identity_mismatches"][0]["pair"], 4);
        assert_eq!(
            m2["identity_mismatches"][0]["scatter"]["l1_segments_blake3"],
            "t"
        );
    }

    #[test]
    fn m2_verdict_refuses_each_broken_precondition() {
        let fixture = M2Fixture::Cluster;
        type Break = fn(&mut Arm, &mut Arm);
        let cases: [(&str, Break); 21] = [
            ("scatter_route", |_, b| {
                b[0].1["run"]["read_mode_event_fields"]["scatter_widened"] = json!("false")
            }),
            ("scatter_route", |_, b| {
                b[0].1["run"]["config"]["rlog_scatter_scratch_need_percent"] = json!(130)
            }),
            ("scatter_route", |_, b| {
                b[0].1["run"]["scatter"]["scatter_rows"] = json!(999)
            }),
            ("fixture_bucket", |a, _| {
                a[0].1["run"]["l0_objects"] = json!(231)
            }),
            ("merge_read_mode", |a, b| {
                for (_, d) in a.iter_mut().chain(b) {
                    d["run"]["merge_read_mode"] = json!("cursor");
                }
            }),
            ("part_put_equal", |_, b| {
                b[0].1["run"]["request_ledger"]["part_put"]["requests"] = json!(3)
            }),
            ("one_core_count", |_, b| {
                b[4].1["host"]["available_parallelism"] = json!(8)
            }),
            ("records_in_equal", |a, _| {
                a[1].1["run"]["records_in"] = json!(999)
            }),
            ("l0_bytes_equal", |a, _| {
                a[1].1["run"]["l0_bytes"] = json!(4_999)
            }),
            ("single_spread", |a, _| {
                a[0].1["run"]["cpu_us_per_input_row"] = json!(28.0)
            }),
            ("scatter_spread", |_, b| {
                b[0].1["run"]["cpu_us_per_input_row"] = json!(11.0)
            }),
            ("single_route", |a, _| {
                a[0].1["run"]["route"] = json!("two_level")
            }),
            ("scatter_route", |_, b| {
                b[0].1["run"]["route"] = json!("single_level")
            }),
            ("scatter_route", |_, b| {
                b[0].1["run"]["scatter"]["fallback_rows"] = json!(1)
            }),
            ("merge_resident_ceiling_null", |a, _| {
                a[0].1["run"]["config"]["merge_resident_ceiling_bytes"] = json!(1u64 << 32)
            }),
            ("merge_cursor_budget", |_, b| {
                b[0].1["run"]["config"]["merge_cursor_budget_bytes"] = json!(1u64 << 32)
            }),
            ("merge_read_mode", |_, b| {
                b[0].1["run"]["merge_read_mode"] = json!("fetch-per-pass")
            }),
            ("build_profile_release", |a, _| {
                a[0].1["run"]["build"]["profile"] = json!("debug")
            }),
            ("one_binary", |_, b| {
                b[0].1["run"]["build"]["binary_blake3"] = json!("abd")
            }),
            ("runs_passed_their_checks", |_, b| {
                b[0].1["checks"]["failures"] = json!(["records_in 1 != records_out 2"])
            }),
            ("pair_count", |a, b| {
                a.pop();
                b.pop();
            }),
        ];
        for (name, break_it) in cases {
            let (mut single, mut scatter) = m2_arms(fixture, 25.0, 12.4);
            break_it(&mut single, &mut scatter);
            let m2 = verdict_of(fixture, &single, &scatter);
            assert_eq!(m2["verdict"], "INVALID", "{name}: {m2}");
            assert_eq!(failed_preconditions(&m2), [name]);
        }
        // A missed realism band is a surprise, not a broken precondition.
        let (mut single, scatter) = m2_arms(fixture, 25.0, 12.4);
        single[0].1["checks"]["failures"] = json!(["realism band missed: 7 records/s"]);
        let m2 = verdict_of(fixture, &single, &scatter);
        assert_eq!(m2["verdict"], "HIT", "{m2}");
        assert_eq!(
            m2["surprises"],
            json!(["a-1: realism band missed: 7 records/s"])
        );
    }

    #[test]
    fn m2_verdict_judges_the_index_refusal_and_report_only_fixtures() {
        let fixture = M2Fixture::Cluster;
        let (single, scatter) = m2_arms(fixture, 25.0, 12.5);
        let cluster = m2_report(fixture, &single, &scatter, None);

        let fixture = M2Fixture::ClusterIndex;
        let (single, mut scatter) = m2_arms(fixture, 27.0, 15.0);
        let report = m2_report(fixture, &single, &scatter, Some(&cluster));
        let m2 = &report["m2"];
        assert_eq!(m2["verdict"], "HIT", "{m2}");
        for (key, want) in [
            ("single_index_added_cpu_us_per_row", 2.0_f64),
            ("scatter_index_added_cpu_us_per_row", 2.5),
        ] {
            let got = m2["figures"][key]["value"].as_f64().expect(key);
            assert_eq!(got.to_bits(), want.to_bits(), "{key}");
        }
        scatter[1].1["run"]["count_index"]["abandoned"] = json!("staging_overflow");
        let report = m2_report(fixture, &single, &scatter, Some(&cluster));
        assert_eq!(report["m2"]["verdict"], "NOT_HIT");

        let fixture = M2Fixture::Cluster4x;
        let (single, scatter) = m2_arms(fixture, 20.0, 10.0);
        let report = m2_report(fixture, &single, &scatter, Some(&cluster));
        assert_eq!(report["m2"]["verdict"], "REPORT_ONLY_OK", "{report}");
        assert_eq!(report["m2"]["figures"]["r_minus_cluster_r"]["value"], 0.0);
    }

    /// Turns an arm B document into the one a scratch-need refusal leaves.
    fn refuse(d: &mut Value) {
        let run = &mut d["run"];
        run["route"] = json!("single_level");
        run["scatter"] = json!({
            "scatter_rows": 0, "fallback_rows": 1_000, "fallback_reason": "scratch_need",
            "scratch_over_stored": null,
        });
        let failure = route_failure(run);
        d["checks"]["failures"] = json!([failure]);
    }

    #[test]
    fn m2_verdict_refused_needs_every_arm_b_run_and_every_other_precondition() {
        let fixture = M2Fixture::Profile;
        let (single, mut scatter) = m2_arms(fixture, 25.0, 12.0);
        refuse(&mut scatter[0].1);
        let m2 = verdict_of(fixture, &single, &scatter);
        assert_eq!(m2["verdict"], "INVALID", "{m2}");
        let all_or_none = m2["preconditions"]
            .as_array()
            .expect("preconditions")
            .iter()
            .find(|p| p["name"] == "scratch_refusal_all_or_none")
            .expect("precondition");
        assert_eq!(
            all_or_none["failing"],
            json!(["1 of 3 scatter runs refused with scratch_need"])
        );

        for (_, d) in &mut scatter {
            refuse(d);
        }
        let m2 = verdict_of(fixture, &single, &scatter);
        assert_eq!(m2["verdict"], "REFUSED", "{m2}");

        let mut debug = single.clone();
        debug[0].1["run"]["build"]["profile"] = json!("debug");
        assert_eq!(verdict_of(fixture, &debug, &scatter)["verdict"], "INVALID");

        // A refused run with a second fault is not excused by the refusal.
        let mut unwidened = scatter.clone();
        unwidened[1].1["run"]["read_mode_event_fields"]["scatter_widened"] = json!("false");
        assert_eq!(
            verdict_of(fixture, &single, &unwidened)["verdict"],
            "INVALID"
        );
        let mut failed_check = scatter.clone();
        failed_check[2].1["checks"]["failures"]
            .as_array_mut()
            .expect("failures")
            .push(json!("records_in 1 != records_out 2"));
        assert_eq!(
            verdict_of(fixture, &single, &failed_check)["verdict"],
            "INVALID"
        );
        let mut no_rss = scatter;
        no_rss[0].1["run"]["peak_rss_bytes"] = Value::Null;
        assert_eq!(verdict_of(fixture, &single, &no_rss)["verdict"], "INVALID");
    }

    #[test]
    fn encode_sections_are_nulled_only_for_a_built_and_kept_count_index() {
        let fields = section_names()
            .iter()
            .map(|name| (format!("encode_sections_{name}"), "7".to_string()))
            .collect();
        let event = CapturedEvent {
            at: Instant::now(),
            cpu_s: 0.0,
            level: tracing::Level::INFO,
            message: BUILT_EVENT.to_string(),
            fields,
        };
        let recorded = [Some(7); 9];
        for (count_index, want) in [
            (None, recorded),
            (
                Some(json!({"result": "built", "abandoned": null})),
                [None; 9],
            ),
            (
                Some(json!({"result": "built", "abandoned": "staging_overflow"})),
                recorded,
            ),
            (
                Some(json!({"result": "not_built", "abandoned": null})),
                recorded,
            ),
        ] {
            let timers = BuildTimers::for_report(Some(&event), count_index.as_ref());
            assert_eq!(timers.sections, want, "{count_index:?}");
        }

        // An abandoned index leaves a partial split, which the attribution
        // bound does not apply to; a run that built none has a whole one.
        let mut doc = complete_scatter_doc();
        doc["run"]["scatter"]["stages"][UNATTRIBUTED_KEY] = json!(40.0);
        doc["run"]["count_index"] = json!({"result": "built", "abandoned": "staging_overflow"});
        assert_eq!(check_scatter_stages(&doc, 5.0), Vec::<String>::new());
        doc["run"]["count_index"] = json!({"result": "not_built", "abandoned": null});
        assert_eq!(check_scatter_stages(&doc, 5.0).len(), 1);
    }

    #[test]
    fn validate_knobs_refuses_min_unit_rows_without_scatter_or_at_zero() {
        assert_eq!(
            parse(&["--scratch-dir", "s", "--scatter-min-unit-rows", "1"]).validate_knobs(),
            Err("--scatter-min-unit-rows needs --scatter".to_string())
        );
        let zero = [
            "--scratch-dir",
            "s",
            "--scatter",
            "--scatter-min-unit-rows",
            "0",
        ];
        assert_eq!(
            parse(&zero).validate_knobs(),
            Err("--scatter-min-unit-rows must be at least 1, got 0".to_string())
        );
        for name in [
            "cluster",
            "cluster-index",
            "profile",
            "fields8",
            "cluster4x",
        ] {
            let args = parse(&["--m2-verdict", "--m2-fixture", name]);
            assert_eq!(args.m2_fixture.map(M2Fixture::name), Some(name));
        }
        assert_eq!(
            parse(&["--m2-single", "a.json"]).validate_knobs(),
            Err("the --m2- flags need --m2-verdict".to_string())
        );
    }

    #[test]
    fn compactor_config_sets_the_widened_knob_and_the_count_index_switches() {
        let (config, resolved) = compactor_config(&parse(&[]), RequestLedger::new());
        assert_eq!(config.rlog_scatter_min_unit_rows, None);
        assert!(!config.count_index_build);
        assert!(!config.count_index_scatter_build);
        assert!(config.count_index_report.is_none());
        assert_eq!(resolved["rlog_scatter_min_unit_rows"], Value::Null);

        let args = parse(&[
            "--scratch-dir",
            "s",
            "--scatter",
            "--scatter-min-unit-rows",
            "7",
            "--count-index-build",
        ]);
        assert_eq!(args.validate_knobs(), Ok(()));
        let (config, resolved) = compactor_config(&args, RequestLedger::new());
        assert_eq!(config.rlog_scatter_min_unit_rows, Some(7));
        assert!(config.count_index_build);
        assert!(config.count_index_scatter_build);
        assert!(config.count_index_report.is_some());
        assert_eq!(resolved["rlog_scatter_min_unit_rows"], 7);
    }

    #[test]
    fn check_route_refuses_a_widened_run_under_a_cursor_plan() {
        let mut args = scatter_args();
        args.scatter_min_unit_rows = Some(1);
        let mut doc = scatter_doc();
        doc["run"]["config"]["rlog_scatter_min_unit_rows"] = json!(1);
        doc["run"]["merge_read_mode"] = json!("resident");
        doc["run"]["read_mode_event_fields"] = json!({"scatter_widened": "true"});
        assert_eq!(check_route(&doc, &args), Vec::<String>::new());
        doc["run"]["merge_read_mode"] = json!("cursor");
        doc["run"]["read_mode_event_fields"] = json!({"scatter_widened": "false"});
        assert_eq!(
            check_route(&doc, &args),
            [
                "merge_read_mode \"cursor\", want resident or fetch-per-pass with --scatter-min-unit-rows",
                "read mode event scatter_widened \"false\", want true",
            ]
        );
    }

    #[test]
    fn the_realism_band_is_not_applied_to_a_widened_run() {
        let widened = parse(&[
            "--scratch-dir",
            "s",
            "--scatter",
            "--scatter-min-unit-rows",
            "1",
        ]);
        assert_eq!(
            realism_verdict(&widened, REALISM_INPUTS, 80_000.0),
            (
                "not applied: the band was calibrated on the single-level route".to_string(),
                None
            )
        );
        let (_, failure) = realism_verdict(&parse(&[]), REALISM_INPUTS, 80_000.0);
        assert!(failure.is_some_and(|f| f.starts_with("realism band missed")));
    }

    #[test]
    fn check_count_index_wants_exactly_one_output() {
        let args = parse(&["--count-index-build"]);
        for (outputs, failures) in [(0, 1), (1, 0), (2, 1)] {
            let doc = json!({"run": {"count_index": {"outputs": outputs}}});
            assert_eq!(check_count_index(&doc, &args).len(), failures, "{outputs}");
            assert_eq!(check_count_index(&doc, &parse(&[])), Vec::<String>::new());
        }
        assert_eq!(check_count_index(&json!({"run": {}}), &args).len(), 1);
    }

    /// The small bucket of `small_bucket` at the default resident ceiling,
    /// which the single-level merge builds.
    fn resident_bucket(extra: &[&str]) -> Args {
        let mut flags = vec![
            "--inputs",
            "6",
            "--median-records",
            "3000",
            "--min-records",
            "2000",
            "--max-records",
            "4000",
            "--streams",
            "300",
            "--min-streams-per-object",
            "250",
            "--max-streams-per-object",
            "300",
        ];
        flags.extend_from_slice(extra);
        let args = parse(&flags);
        assert_eq!(args.validate_knobs(), Ok(()));
        args
    }

    fn compact_logged(args: &Args) -> Value {
        let events = Arc::new(Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::registry()
            .with(EventCapture {
                events: Arc::clone(&events),
            })
            .with(tracing_subscriber::filter::LevelFilter::INFO);
        let guard = tracing::subscriber::set_default(subscriber);
        let compacted = compact_small_with(args, events);
        drop(guard);
        compacted.report
    }

    #[test]
    fn widened_run_builds_a_small_bucket_on_the_scatter_route() {
        let scratch = tempfile::tempdir().expect("scratch dir");
        let dir = scratch.path().to_str().expect("utf-8 scratch path");
        let single = compact_logged(&resident_bucket(&[]));
        assert_eq!(single["route"], "single_level", "{}", single["two_level"]);
        assert_eq!(single["count_index"], Value::Null);
        assert_eq!(single["config"]["rlog_scatter_min_unit_rows"], Value::Null);

        let args = resident_bucket(&[
            "--scratch-dir",
            dir,
            "--scatter",
            "--scatter-min-unit-rows",
            "1",
            "--scatter-scratch-need-percent",
            "1000",
            "--count-index-build",
        ]);
        let run = compact_logged(&args);
        assert_eq!(run["route"], "scatter", "{}", run["scatter"]);
        assert_eq!(run["merge_read_mode"], "resident");
        assert_eq!(run["config"]["rlog_scatter_min_unit_rows"], 1);
        assert_eq!(run["output_identity"], single["output_identity"]);
        assert_eq!(run["count_index"]["outputs"], 1, "{}", run["count_index"]);
        assert_eq!(run["count_index"]["result"], "built");
        assert_eq!(run["count_index"]["abandoned"], Value::Null);
        if cfg!(target_os = "linux") {
            // The generated bucket alone is past a MiB, so a figure left in
            // KiB would fall below this.
            let rss = run["peak_rss_bytes"].as_u64().expect("peak_rss_bytes");
            assert!(
                rss > run["l0_bytes"].as_u64().expect("l0_bytes") + (8 << 20),
                "{rss}"
            );
        }
        let doc = json!({"run": run});
        assert_eq!(check_route(&doc, &args), Vec::<String>::new());
        assert_eq!(check_count_index(&doc, &args), Vec::<String>::new());
        assert_eq!(check_scatter_stages(&doc, 50.0), Vec::<String>::new());
        let stages = &doc["run"]["scatter"]["stages"];
        assert_eq!(stages[UNATTRIBUTED_KEY], Value::Null);
        assert_eq!(stages[section_key(section_names()[0])], Value::Null);
    }
}
