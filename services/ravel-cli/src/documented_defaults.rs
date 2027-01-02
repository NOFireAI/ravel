//! The `ravel-cli` defaults its clap definition does not state (ADR-5696
//! decisions 1 and 2): how every argument with no clap default behaves when it
//! is omitted, and the named constants a guide states that are not a flag
//! default. [`crate::cli_reference`] renders the flag page's Default column and
//! `docs/reference/ravel-cli-defaults.tsv` from these lists.
//!
//! An argument is listed under its subcommand path (the global flags under the
//! empty path) and its name as the page prints it: the same flag name under two
//! subcommands can have two defaults.

use std::sync::LazyLock;

use clap::ValueEnum;
use ravel_catalog::CatalogConfig;
use ravel_cli::maintain::SignalArg;
use ravel_maintain::CompactorConfig;
use ravel_server::cli_reference::{DefaultValue, DocumentedDefault, FlagDefault};

/// The default of one argument of one subcommand.
pub struct ArgDefault {
    /// The subcommand path, joined by spaces.
    pub path: &'static str,
    /// `--flag`, or `<NAME>` for a positional.
    pub arg: &'static str,
    pub default: FlagDefault,
}

/// An argument the command resolves to `$value` when it is omitted. The value
/// is read from the expression the source names; the `from` form names the
/// source of a value that needs an adapter.
macro_rules! resolved {
    ($path:literal, $arg:literal, $kind:ident, $value:expr) => {
        resolved!($path, $arg, $kind, $value, from $value)
    };
    ($path:literal, $arg:literal, $kind:ident, $value:expr, from $source:expr) => {
        ArgDefault {
            path: $path,
            arg: $arg,
            default: FlagDefault::Resolved {
                value: DefaultValue::$kind($value),
                source: stringify!($source).to_string(),
            },
        }
    };
}

/// A `const:NAME` default, with the same two forms as [`resolved`].
macro_rules! constant {
    ($name:literal, $kind:ident, $value:expr) => {
        constant!($name, $kind, $value, from $value)
    };
    ($name:literal, $kind:ident, $value:expr, from $source:expr) => {
        DocumentedDefault::Constant {
            name: $name,
            value: DefaultValue::$kind($value),
            source: stringify!($source).to_string(),
        }
    };
}

/// Arguments whose default comes from the host, from another flag or from a
/// record the command reads. Each one's help states the rule.
const DERIVED: &[(&str, &[&str])] = &[
    ("", &["--azure-endpoint", "--s3-endpoint"]),
    ("body-path suggest", &["--end", "--start"]),
    (
        "catalog fold",
        &["--field", "--key-index-repair-hold-bytes"],
    ),
    ("compat verify", &["--family"]),
    ("cost ledger", &["--mode"]),
    ("erase submit", &["--request-id"]),
    ("erase verify", &["--shards"]),
    ("export", &["--parquet-bloom-columns"]),
    ("gc-config set", &["--head-cache-ttl"]),
    (
        "load",
        &[
            "--ack-margin",
            "--decode-workers",
            "--load-memory-bytes",
            "--pipeline-depth",
            "--read-cursors",
            "--target-bytes",
        ],
    ),
    ("maintain backlog", &["--now-ns"]),
    (
        "maintain compact-bucket",
        &[
            "--l1-part-memory-target-bytes",
            "--level1-workers",
            "--level2-workers",
            "--max-l1-part-bytes",
        ],
    ),
    (
        "maintain compact-tenant",
        &[
            "--l1-part-memory-target-bytes",
            "--level1-workers",
            "--level2-workers",
            "--max-l1-part-bytes",
            "--merge-cursor-budget-bytes",
            "--shards",
            "--to-hour",
        ],
    ),
    ("maintain copy-census", &["--now-ns"]),
    ("maintain migrate", &["--family", "--target-version"]),
    ("store probe-create", &["--pairs", "--prefix"]),
    #[cfg(feature = "sql-explain")]
    (
        "sql explain",
        &[
            "--end",
            "--sql-aggregate-partitions",
            "--sql-max-query-bytes",
            "--start",
        ],
    ),
    (
        "typed-attr-column set",
        &["--index-trace-id", "--key-index"],
    ),
];

/// Optional arguments with no default.
const UNSET: &[(&str, &[&str])] = &[
    (
        "",
        &[
            "--azure-account",
            "--azure-container",
            "--gcs-bucket",
            "--parquet-profiles",
            "--s3-access-key",
            "--s3-bucket",
            "--s3-credentials-file",
            "--s3-secret-key",
            "--s3-session-token",
            "--tenant-hash-key-file",
        ],
    ),
    ("agents destroy", &["--incarnation"]),
    ("agents effects", &["--key", "--kind", "<AGENT>"]),
    ("agents events", &["--key", "--kind", "<AGENT>"]),
    ("agents inspect", &["--key", "--kind", "<AGENT>"]),
    ("agents list", &["--cursor"]),
    ("agents reconcile", &["--attach-result"]),
    ("body-path declare", &["--key", "--path-json"]),
    (
        "catalog fold",
        &[
            "--refold-from-hour",
            "--refold-to-hour",
            "--retention-default",
            "--tenant-kms-config",
        ],
    ),
    (
        "cluster status",
        &["--fragment-key-file", "--maintain-key-file", "--tenant"],
    ),
    ("compat activate", &["--alert-rule-tenant"]),
    ("compat certify", &["--budget-records"]),
    (
        "cost ledger",
        &[
            "--bill",
            "--bill-band-tier1",
            "--bill-band-tier2",
            "--bill-bucket",
            "--bill-contributor",
            "--bill-from",
            "--bill-to",
            "--inventory",
        ],
    ),
    ("erase status", &["--request-id"]),
    (
        "erase submit",
        &["--ipcrypt-config", "--matcher", "--plaintext-matcher"],
    ),
    ("hold clear", &["--scope", "--shard", "--signal"]),
    ("hold set", &["--scope", "--shard", "--signal"]),
    ("inspect cidx", &["--expect-blake3", "--term", "--top"]),
    (
        "load",
        &[
            "--chunk-order",
            "--ingest-hour-start",
            "--ingest-hour-stride",
            "--ipcrypt-config",
        ],
    ),
    ("maintain backlog", &["--cache-file"]),
    (
        "maintain compact-bucket",
        &[
            "--scratch-dir",
            "--scratch-max-bytes",
            "--tenant-kms-config",
        ],
    ),
    (
        "maintain compact-tenant",
        &[
            "--scratch-dir",
            "--scratch-max-bytes",
            "--tenant-kms-config",
        ],
    ),
    ("maintain migrate", &["--tenant-kms-config"]),
    ("parquet ls", &["--table"]),
    ("parquet repair", &["--delete-version", "--table"]),
    ("rlog footprint", &["--tenant", "<OBJECTS>"]),
    #[cfg(feature = "sql-explain")]
    ("sql explain", &["--max-rows"]),
    ("store inventory", &["--store-cost-profile"]),
    ("tenancy show", &["--tenant-hash-key-file"]),
    ("typed-attr-column set", &["--from-mapping", "<KEY:TYPE>"]),
];

/// The `--signal` spelling of `signal`.
fn signal_name(signal: SignalArg) -> String {
    signal
        .to_possible_value()
        .map(|value| value.get_name().to_string())
        .unwrap_or_default()
}

fn resolved_args() -> Vec<ArgDefault> {
    vec![
        resolved!(
            "",
            "--gcs-endpoint",
            text,
            ravel_object_store::gcs::GCS_BASE_URL
        ),
        resolved!(
            "",
            "--s3-instance-metadata-endpoint",
            text,
            ravel_object_store::s3::DEFAULT_IMDS_ENDPOINT
        ),
        resolved!("", "--s3-region", text, ravel_cli::store::DEFAULT_S3_REGION),
        resolved!(
            "",
            "--store",
            text,
            ravel_cli::store::DEFAULT_STORE_KIND.flag_value(),
            from ravel_cli::store::DEFAULT_STORE_KIND
        ),
        resolved!(
            "agents events",
            "--cursor",
            count,
            ravel_cli::agents::FIRST_EVENT_CURSOR
        ),
        resolved!(
            "body-path suggest",
            "--max-ingest-lag",
            duration_ns,
            CatalogConfig::default().max_ingest_lag_ns,
            from ravel_catalog::CatalogConfig::default().max_ingest_lag_ns
        ),
        resolved!(
            "catalog fold",
            "--max-flush-lifetime",
            duration_ns,
            CatalogConfig::default().max_flush_lifetime_ns,
            from ravel_catalog::CatalogConfig::default().max_flush_lifetime_ns
        ),
        resolved!(
            "catalog fold",
            "--snapshot-part-max-entries",
            count,
            CatalogConfig::default().snapshot_part_max_entries,
            from ravel_catalog::CatalogConfig::default().snapshot_part_max_entries
        ),
        resolved!(
            "export",
            "--max-ingest-lag",
            duration_ns,
            CatalogConfig::default().max_ingest_lag_ns,
            from ravel_catalog::CatalogConfig::default().max_ingest_lag_ns
        ),
        resolved!(
            "gc-config set",
            "--clock-skew-allowance",
            duration_ns,
            ravel_maintain::config::DEFAULT_CLOCK_SKEW_ALLOWANCE_NS
        ),
        resolved!(
            "load",
            "--max-flush-delay",
            duration,
            ravel_cli::load::DEFAULT_MAX_FLUSH_DELAY
        ),
        resolved!(
            "maintain backlog",
            "--from-hour",
            count,
            ravel_cli::backlog::DEFAULT_FROM_HOUR
        ),
        resolved!(
            "maintain backlog",
            "--signal",
            text,
            signal_name(ravel_cli::backlog::DEFAULT_SIGNAL),
            from ravel_cli::backlog::DEFAULT_SIGNAL
        ),
        resolved!(
            "maintain backlog",
            "--to-hour",
            count,
            ravel_cli::backlog::DEFAULT_TO_HOUR
        ),
        resolved!(
            "maintain compact-bucket",
            "--compaction-zstd-level",
            count,
            CompactorConfig::default().rlog_zstd_level,
            from ravel_maintain::CompactorConfig::default().rlog_zstd_level
        ),
        resolved!(
            "maintain compact-bucket",
            "--max-flush-lifetime",
            duration_ns,
            CompactorConfig::default().max_flush_lifetime_ns,
            from ravel_maintain::CompactorConfig::default().max_flush_lifetime_ns
        ),
        resolved!(
            "maintain compact-bucket",
            "--range-records",
            count,
            CompactorConfig::default().rlog_range_records,
            from ravel_maintain::CompactorConfig::default().rlog_range_records
        ),
        resolved!(
            "maintain compact-bucket",
            "--run-block-records",
            count,
            CompactorConfig::default().rlog_run_block_target_records,
            from ravel_maintain::CompactorConfig::default().rlog_run_block_target_records
        ),
        resolved!(
            "maintain compact-tenant",
            "--compaction-zstd-level",
            count,
            CompactorConfig::default().rlog_zstd_level,
            from ravel_maintain::CompactorConfig::default().rlog_zstd_level
        ),
        resolved!(
            "maintain compact-tenant",
            "--from-hour",
            count,
            ravel_cli::maintain::COMPACT_TENANT_DEFAULT_FROM_HOUR
        ),
        resolved!(
            "maintain compact-tenant",
            "--input-read-concurrency",
            count,
            CompactorConfig::default().input_read_concurrency,
            from ravel_maintain::CompactorConfig::default().input_read_concurrency
        ),
        resolved!(
            "maintain compact-tenant",
            "--max-flush-lifetime",
            duration_ns,
            CompactorConfig::default().max_flush_lifetime_ns,
            from ravel_maintain::CompactorConfig::default().max_flush_lifetime_ns
        ),
        resolved!(
            "maintain compact-tenant",
            "--range-records",
            count,
            CompactorConfig::default().rlog_range_records,
            from ravel_maintain::CompactorConfig::default().rlog_range_records
        ),
        resolved!(
            "maintain compact-tenant",
            "--run-block-records",
            count,
            CompactorConfig::default().rlog_run_block_target_records,
            from ravel_maintain::CompactorConfig::default().rlog_run_block_target_records
        ),
        resolved!(
            "provision adopt",
            "--signal",
            text,
            ravel_cli::provision::DEFAULT_ADOPT_SIGNALS
                .map(signal_name)
                .join(", "),
            from ravel_cli::provision::DEFAULT_ADOPT_SIGNALS
        ),
        #[cfg(feature = "sql-explain")]
        resolved!(
            "sql explain",
            "--max-ingest-lag",
            duration_ns,
            CatalogConfig::default().max_ingest_lag_ns,
            from ravel_catalog::CatalogConfig::default().max_ingest_lag_ns
        ),
        #[cfg(feature = "sql-explain")]
        resolved!(
            "sql explain",
            "--sql-partitions",
            count,
            ravel_sql::SqlConfig::default().engine.sql_partition_count()
        ),
    ]
}

/// The constants of the catalog, the loader, the fold, the compactor and the
/// sweep that a guide states. Most have no flag; `compact.max_l1_part_bytes` and
/// `compact.merge_cursor_budget` are the values two derived flags fall back to.
fn named_constants() -> Vec<DocumentedDefault> {
    vec![
        constant!(
            "catalog.max_ingest_lag",
            duration_ns,
            ravel_catalog::DEFAULT_MAX_INGEST_LAG_NS
        ),
        constant!(
            "compact.claim_lease",
            duration,
            ravel_maintain::config::DEFAULT_CLAIM_LEASE_DURATION
        ),
        constant!(
            "compact.l1_part_memory_budget_divisor",
            count,
            ravel_maintain::config::L1_PART_MEMORY_TARGET_BUDGET_DIVISOR
        ),
        constant!(
            "compact.l1_part_memory_target_ceiling",
            bytes,
            ravel_maintain::config::MAX_DERIVED_L1_PART_MEMORY_TARGET_BYTES
        ),
        constant!(
            "compact.l1_part_memory_target_floor",
            bytes,
            ravel_maintain::config::MIN_DERIVED_L1_PART_MEMORY_TARGET_BYTES
        ),
        constant!(
            "compact.max_cursor_decode_amplification",
            count,
            ravel_maintain::rlog::MAX_CURSOR_DECODE_AMPLIFICATION
        ),
        constant!(
            "compact.max_l1_part_bytes",
            bytes,
            ravel_maintain::config::DEFAULT_MAX_L1_PART_BYTES
        ),
        constant!(
            "compact.memory_reserve",
            bytes,
            ravel_maintain::config::MEMORY_OVERHEAD_RESERVE_BYTES
        ),
        constant!(
            "compact.memory_reserve_floor",
            bytes,
            ravel_maintain::config::NON_BUDGET_BASELINE_BYTES
        ),
        constant!(
            "compact.merge_cursor_budget",
            bytes,
            ravel_maintain::config::DEFAULT_MERGE_CURSOR_BUDGET_BYTES
        ),
        constant!(
            "compact.part_put_attempts",
            count,
            ravel_maintain::build::PART_PUT_MAX_ATTEMPTS
        ),
        constant!(
            "fold.reconcile_window_hours",
            count,
            ravel_catalog::DEFAULT_FOLD_RECONCILE_WINDOW_HOURS
        ),
        constant!(
            "fold.refold_max_hours",
            count,
            ravel_cli::catalog::refold_hours_cap()
        ),
        constant!(
            "fold.safety_margin",
            duration_ns,
            ravel_catalog::DEFAULT_FOLD_SAFETY_MARGIN_NS
        ),
        constant!(
            "gc.orphan_breaker_max_ratio",
            RatioPpm,
            (ravel_maintain::config::DEFAULT_ORPHAN_BREAKER_MAX_RATIO * 1e6).round() as i128,
            from ravel_maintain::config::DEFAULT_ORPHAN_BREAKER_MAX_RATIO
        ),
        constant!(
            "gc.orphan_breaker_min_count",
            count,
            ravel_maintain::config::DEFAULT_ORPHAN_BREAKER_MIN_COUNT
        ),
        constant!(
            "gc.quarantine_horizon",
            duration_ns,
            ravel_maintain::config::DEFAULT_QUARANTINE_HORIZON_NS
        ),
        constant!(
            "load.ack_deadline_floor",
            duration,
            ravel_cli::load::WRITE_ACK_DEADLINE_FLOOR
        ),
        constant!(
            "load.ack_margin_base",
            duration,
            ravel_cli::load::WRITE_ACK_DEADLINE_MARGIN
        ),
        constant!(
            "load.encode_bytes_per_second",
            bytes,
            ravel_cli::load::ENCODE_BYTES_PER_SECOND
        ),
        constant!(
            "load.max_attributes_per_record",
            count,
            ravel_cli::load::LOADER_MAX_ATTRIBUTES_PER_RECORD
        ),
        constant!(
            "load.max_derived_pipeline_depth",
            count,
            ravel_cli::load::MAX_DERIVED_PIPELINE_DEPTH
        ),
        constant!(
            "load.max_dynamic_columns",
            count,
            ravel_logseg::RlogConfig::default().max_dynamic_columns
        ),
        constant!(
            "load.max_target_bytes",
            bytes,
            ravel_cli::load::MAX_TARGET_BYTES
        ),
        constant!(
            "load.max_queued_flushes",
            count,
            ravel_ingest::IngestConfig::default().max_queued_flushes
        ),
        constant!(
            "load.memory_baseline",
            bytes,
            ravel_cli::load::LOAD_MEMORY_BASELINE_BYTES
        ),
        constant!(
            "load.memory_fallback",
            bytes,
            ravel_cli::load::LOAD_MEMORY_FALLBACK_BYTES
        ),
        constant!(
            "load.memory_per_flush",
            bytes,
            ravel_cli::load::LOAD_MEMORY_PER_FLUSH_BYTES
        ),
        constant!(
            "load.memory_per_read_cursor",
            bytes,
            ravel_cli::load::LOAD_MEMORY_PER_READ_CURSOR_BYTES
        ),
        constant!(
            "load.min_ingest_hour",
            count,
            ravel_ingest::MIN_PLAUSIBLE_INGEST_CLOCK_NS.div_euclid(ravel_maintain::config::NS_PER_HOUR),
            from ravel_ingest::MIN_PLAUSIBLE_INGEST_CLOCK_NS
        ),
        constant!(
            "load.near_cap_ratio",
            RatioPpm,
            i128::from(ravel_cli::load::NEAR_CAP_PERCENT) * 10_000,
            from ravel_cli::load::NEAR_CAP_PERCENT
        ),
        constant!(
            "load.object_rows",
            count,
            ravel_cli::load::DEFAULT_OBJECT_ROWS
        ),
        constant!(
            "load.put_attempts",
            count,
            ravel_cli::load::LOAD_PUT_RETRY_MAX_ATTEMPTS + 1
        ),
        constant!(
            "load.settle_timeout",
            duration,
            ravel_cli::load::SETTLE_TIMEOUT
        ),
        constant!(
            "load.stall_flush_period",
            duration,
            ravel_cli::load::LOAD_STALL_FLUSH_PERIOD
        ),
    ]
}

static ARG_DEFAULTS: LazyLock<Vec<ArgDefault>> = LazyLock::new(|| {
    let mut list = resolved_args();
    for (groups, default) in [(DERIVED, FlagDefault::Derived), (UNSET, FlagDefault::Unset)] {
        for (path, args) in groups {
            list.extend(args.iter().map(|arg| ArgDefault {
                path,
                arg,
                default: default.clone(),
            }));
        }
    }
    list
});

static CONSTANTS: LazyLock<Vec<DocumentedDefault>> = LazyLock::new(named_constants);

/// Every argument that has no clap default, is no switch and is not required.
/// One missing here has a blank Default cell and fails
/// `documented_defaults_lists_each_argument_clap_leaves_open_once`.
pub fn arg_defaults() -> &'static [ArgDefault] {
    &ARG_DEFAULTS
}

/// The `const:` rows of the manifest.
pub fn constants() -> &'static [DocumentedDefault] {
    &CONSTANTS
}
