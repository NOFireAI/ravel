//! ravel-cli: inspect segments, decode commit records, list catalog entries.

use std::time::Duration;

use clap::{Parser, Subcommand};
use ravel_cli::maintain::SignalArg;
use ravel_cli::{
    catalog, hold, idem, maintain, now_ns, parse_max_flush_lifetime_ns, parse_retention_default_ns,
    rlog_footprint, store, tenancy, tenant_token,
};
use ravel_logseg::block::NumStat;
use ravel_logseg::field_dir::{FieldDir, FieldOrigin};
use ravel_logseg::footer::{self, COMP_NONE, COMP_ZSTD, SortBucketWidth, SortKeyType, kind};
use ravel_logseg::key_index;
use ravel_logseg::page_dir::PageDir;
use ravel_logseg::record::FieldType;
use ravel_logseg::rlog_bloom::RlogBloomSection;
use ravel_logseg::skip_index::SkipIndex;
use ravel_logseg::stream_dir::StreamDir;
use ravel_logseg::{RlogConfig, read_section};
use ravel_proto::segment::v1::Footer;
use ravel_types::{Signal, TenantId, TimeRange};

// The coverage runtime shim the instrumentation flags in the Antithesis
// workload image need at link time (antithesis/ingest-durability/ravel/Dockerfile).
#[cfg(feature = "antithesis")]
use antithesis_instrumentation as _;

// jemalloc is compiled into this binary so the allocator is part of the
// binary's identity rather than an environment accident (#972); library crates
// must never do this (their test binaries install their own global allocator).
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

// Decode caps for the whole-read RLOG sections, matching `RlogReader`'s own
// limits (crates/ravel-logseg/src/reader.rs). The inspector reads STREAM_DIR,
// FIELD_DIR, and SKIP_IDX; a decode past these caps is `Corrupted`.
const RLOG_MAX_STREAMS: u64 = 1 << 24;
const RLOG_MAX_FIELDS: u64 = 1 << 20;
const RLOG_MAX_BLOCKS: u64 = 1 << 24;

const NS_PER_HOUR: i64 = 3_600_000_000_000;

// Frozen wire values from proto/ravel/segment.proto's `SectionKind` enum.
const SECTION_KIND_LABEL_DICT: u32 = 1;
// Retired with RSEG v1 (ADR-0027); kept only to name a stray kind-2 section.
const SECTION_KIND_SERIES_TABLE: u32 = 2;
const SECTION_KIND_TS_PAGES: u32 = 3;
const SECTION_KIND_VAL_PAGES: u32 = 4;
const SECTION_KIND_SERIES_IDS: u32 = 5;
const SECTION_KIND_SERIES_META: u32 = 6;
const SECTION_KIND_HIST_PAGES: u32 = 7;
// v5 sparse-catalog kinds (docs/segment-format.md).
const SECTION_KIND_SERIES_IDX: u32 = 8;
const SECTION_KIND_SERIES_META_CHUNKS: u32 = 9;
// v6 addition (ADR-0047): optional per-object exemplar records.
const SECTION_KIND_EXEMPLARS: u32 = 10;

#[derive(Debug, Parser)]
#[command(name = "ravel-cli", about = "Ravel dev inspection CLI")]
struct Cli {
    #[command(flatten)]
    store: store::StoreArgs,

    #[command(flatten)]
    tenancy: TenancyArgs,

    /// Path to the external credential profile file (ADR-2040 decision D1),
    /// the JSON list of named profiles `tenant parquet-grant add` resolves
    /// `--profile` against. ravel-server reads the same file, from its own
    /// `--parquet-profiles` flag, to read Parquet tables' files. A top-level
    /// flag, given before the subcommand, like the tenant-hash flags.
    #[arg(long, value_name = "PATH", env = "RAVEL_PARQUET_PROFILES")]
    parquet_profiles: Option<std::path::PathBuf>,

    #[command(subcommand)]
    command: Command,
}

/// Global tenant-hash scheme selection (ADR-0050 section 3). Every
/// subcommand that computes a `t/<tenant_hash>/` prefix resolves the bucket's
/// scheme from `sys/tenancy` before running (see `resolve_and_install_scheme`);
/// these flags supply the deployment key, or the unkeyed opt-out, that
/// resolution needs, mirroring the server's own startup flags. A keyed bucket
/// run with neither flag refuses rather than hashing under the wrong (v1)
/// derivation. `tenancy show` needs neither and takes its own key flag: it
/// reads the marker directly to discover the scheme in the first place.
///
/// These are top-level flags, given before the subcommand
/// (`ravel-cli --tenant-hash-key-file k hold set ...`); they are intentionally
/// not `global` so they cannot collide with `tenancy show`'s own key flag.
#[derive(Debug, Parser)]
struct TenancyArgs {
    /// Path to the bucket's 32-byte deployment key (64 hex characters or 32 raw
    /// bytes), needed to address a v2-keyed bucket's tenant prefixes.
    /// `cluster status` also verifies gateway process records with it.
    #[arg(long, value_name = "PATH")]
    tenant_hash_key_file: Option<std::path::PathBuf>,

    /// Assert the bucket is v1-unkeyed. An unkeyed or absent marker resolves to
    /// v1 without this, but it makes the expectation explicit; mutually
    /// exclusive with --tenant-hash-key-file.
    #[arg(long)]
    tenant_hash_unkeyed: bool,
}

/// The store and tenancy flags this invocation ran with, as the words a
/// printed follow-up command puts before its subcommand. The deployment key
/// is named by its file path, never by its bytes; credentials follow
/// [`store::StoreArgs::echo_flags`].
fn top_level_flags(
    store: &store::StoreArgs,
    tenancy: &TenancyArgs,
    env_is_set: &dyn Fn(&str) -> bool,
) -> Vec<String> {
    let mut words = store.echo_flags(env_is_set);
    if let Some(path) = &tenancy.tenant_hash_key_file {
        words.push("--tenant-hash-key-file".to_string());
        words.push(path.display().to_string());
    }
    if tenancy.tenant_hash_unkeyed {
        words.push("--tenant-hash-unkeyed".to_string());
    }
    words
}

/// Whether a subcommand computes a `t/<tenant_hash>/` prefix and therefore
/// needs the bucket's scheme resolved and installed first. The
/// inspection commands that take an explicit object key or a local file, and
/// `tenancy show` (which reads the marker directly), do not.
fn command_hashes_tenant(command: &Command) -> bool {
    match command {
        Command::Catalog { .. }
        | Command::Maintain { .. }
        | Command::Hold { .. }
        | Command::Erase { .. }
        | Command::Provision { .. }
        // The tenant config record lives at `t/<tenant_hash>/config`, so
        // typed-attr-column hashes a tenant (unlike gc-config, whose object is
        // at the bucket root).
        | Command::TypedAttrColumn { .. }
        | Command::ClusteringKey { .. }
        | Command::BloomScope { .. }
        | Command::BodyPath { .. }
        | Command::Load { .. }
        // `encrypt`/`decrypt` derive the tenant's key from its hash, and
        // `set-policy`'s fingerprint keys each `[tenants.<id>]` table by it.
        | Command::Ipcrypt { .. }
        // `export` resolves the catalog under `t/<tenant_hash>/logs/...` from
        // its `--tenant`, exactly as `catalog list` does.
        | Command::Export { .. }
        // Every Parquet-table object is under `t/<tenant_hash>/pq/`
        // (ADR-2040 decision D1), so every `parquet` subcommand hashes a
        // tenant.
        | Command::Parquet { .. } => true,
        // `sql explain` resolves the tenant's catalog from its `--tenant`.
        #[cfg(feature = "sql-explain")]
        Command::Sql { .. } => true,
        // `commit reconstruct` computes a `t/<tenant_hash>/` prefix from its
        // `--tenant`, so it needs the bucket's scheme resolved first; the
        // other `commit` variants take an explicit key/path and do not.
        Command::Commit { command } => matches!(command, CommitCommand::Reconstruct { .. }),
        // `rlog footprint --tenant` resolves the tenant's catalog; given
        // object keys or paths instead, it hashes nothing.
        Command::Rlog { command } => matches!(
            command,
            RlogCommand::Footprint {
                tenant: Some(_),
                ..
            }
        ),
        Command::Segment { .. }
        | Command::Rspan { .. }
        | Command::Store { .. }
        // Reads local files only.
        | Command::Cost { .. }
        | Command::Idem { .. }
        // `inspect cstat` and `inspect kidx` take an explicit object key, exactly like
        // `segment inspect`/`rlog inspect`: no tenant to hash.
        | Command::Inspect { .. }
        // `tenancy show` decodes the marker itself and takes no `--tenant`;
        // `tenancy resolve` (issue #1180) resolves the scheme itself inline
        // (mirroring `show`), rather than going through this shared gate, so
        // its dispatch arm stays self-contained and directly testable.
        | Command::Tenancy { .. }
        // sys/gc is a bucket-root object, not under any tenant prefix, so
        // gc-config never hashes a tenant. sys/auth (ADR-0072 decision 4) is
        // the same shape: deployment-wide, at the bucket root, never under a
        // tenant prefix, so `tenant token` never hashes a tenant either.
        | Command::GcConfig { .. }
        // sys/compat is a bucket-root object (ADR-4233 decision 3). The compat
        // commands discover existing tenant hashes by strict listing of `t/`
        // inside the library; they never hash a `--tenant` into a prefix, so
        // no scheme need be installed. Keying is their own MAC concern, carried
        // by the deployment key as `CompatKeys`, not a tenant-hash derivation.
        | Command::Compat { .. }
        // `cache reclaim-legacy` operates on a local directory, not object
        // storage: no tenant prefix, no store built.
        | Command::Cache { .. } => false,
        // The registries and the claims are bucket-root objects; only
        // `--tenant` names a `t/<tenant_hash>/` prefix, which `run_cluster`
        // hashes itself.
        Command::Cluster { command } => match command {
            ClusterCommand::Status { tenant, .. } => tenant.is_some(),
        },
        // `tenant token` reads and writes bucket-root `sys/auth`;
        // `tenant parquet-grant` reads and writes the grants record at
        // `t/<tenant_hash>/pq/grants`, so only the second half hashes.
        Command::Tenant { command } => match command {
            TenantCommand::Token { .. } => false,
            TenantCommand::ParquetGrant { .. } => true,
        },
        // The agents reads open HEAD and its objects under
        // `t/<tenant_hash>/ag/` from their `--tenant`. `dev` and `scaffold`
        // address no tenant prefix themselves (dev's `store qualify` child
        // runs its own gate), and `reconcile` and `destroy` leave the
        // hashing to the server they call.
        Command::Agents { command } => match command {
            AgentsCommand::List { .. }
            | AgentsCommand::Inspect { .. }
            | AgentsCommand::Operation { .. }
            | AgentsCommand::Events { .. }
            | AgentsCommand::Effects { .. } => true,
            AgentsCommand::Dev { .. }
            | AgentsCommand::Scaffold { .. }
            | AgentsCommand::Reconcile { .. }
            | AgentsCommand::Destroy { .. } => false,
        },
    }
}

/// Whether `command` writes to the object store (issue #1184). Used ahead of
/// dispatch to require the bucket's `sys/tenancy` marker (or an explicit
/// `--tenant-hash-key-file` / `--tenant-hash-unkeyed`) before the first write,
/// rather than the lenient absent-marker default [`tenancy::resolve_scheme`]
/// gives read-only commands: a fresh bucket defaults to keyed on the server,
/// so a write there under the silent v1-unkeyed fallback lands under a prefix
/// nothing addresses once the bucket is eventually bootstrapped keyed.
///
/// Exhaustive match, no catch-all: adding a `Command` variant must fail to
/// compile here until someone classifies it, so the gate fails closed on
/// future commands instead of silently treating them as reads (this is the
/// hole issue #1184's original `_ => false` left open). Mirrors
/// `command_hashes_tenant` above: every group names why it is a write or not.
fn command_is_write(command: &Command) -> bool {
    match command {
        Command::Load { .. } => true,
        // `export` reads a resolved snapshot's objects and writes only to the
        // local `--parquet` path; it publishes nothing to object storage.
        Command::Export { .. } => false,
        // `sql explain` admits read-only statements only and prints to
        // stdout.
        #[cfg(feature = "sql-explain")]
        Command::Sql { .. } => false,
        // Both `provision` shapes write a durable record (or, for `adopt`, a
        // control record and audit entry via `reshard`); neither has a
        // read-only variant.
        Command::Provision { .. } => true,
        Command::TypedAttrColumn { command } => {
            matches!(command, TypedAttrColumnCommand::Set { .. })
        }
        // `set` and `clear` swap the tenant's config record; `show` reads it.
        Command::ClusteringKey { command } => matches!(
            command,
            ClusteringKeyCommand::Set { .. } | ClusteringKeyCommand::Clear { .. }
        ),
        Command::BloomScope { command } => matches!(command, BloomScopeCommand::Set { .. }),
        Command::BodyPath { command } => matches!(
            command,
            BodyPathCommand::Declare { .. } | BodyPathCommand::Remove { .. }
        ),
        Command::Hold { command } => {
            matches!(command, HoldCommand::Set { .. } | HoldCommand::Clear { .. })
        }
        Command::Erase { command } => matches!(command, EraseCommand::Submit { .. }),
        // `set-policy` creates or replaces `sys/ipcrypt/policy`; `encrypt`
        // and `decrypt` only print.
        Command::Ipcrypt { command } => matches!(command, IpcryptCommand::SetPolicy { .. }),
        // sys/gc is a bucket-root object (see `command_hashes_tenant`), but
        // `gc-config set` still clears this same write gate: see
        // `gc_config_set_refuses_on_marker_less_bucket` and the final report
        // for the tension this raises with deliverable 3 of issue #1184's
        // follow-up (closing the `command_is_write` catch-all).
        Command::GcConfig { command } => matches!(command, GcConfigCommand::Set { .. }),
        Command::Commit { command } => match command {
            // Decode-only shapes never write, only read an existing record.
            CommitCommand::Decode { .. }
            | CommitCommand::DecodeCompaction { .. }
            | CommitCommand::DecodeTombstone { .. } => false,
            // Writes CreateIfAbsent-only commit records under
            // `t/<tenant_hash>/<signal>/<shard>/...`, computed from
            // `--tenant` (see `command_hashes_tenant`).
            CommitCommand::Reconstruct { .. } => true,
        },
        Command::Catalog { command } => match command {
            // `list`/`inspect`/`verify` only read the catalog and commit
            // records; they never publish a snapshot.
            CatalogCommand::List { .. }
            | CatalogCommand::Inspect { .. }
            | CatalogCommand::Verify { .. } => false,
            // Publishes a new snapshot HEAD and part objects under
            // `t/<tenant_hash>/<signal>/...`.
            CatalogCommand::Fold { .. } => true,
        },
        Command::Maintain { command } => match command {
            // Writes L1 segment objects and a compaction record under
            // `t/<tenant_hash>/<signal>/<shard>/...`, plus the bucket's claim
            // under `sys/maintain/claims/` (unless `--no-claim`), EXCEPT
            // under `--dry-run`, which takes no claim and
            // only reports the plan it would run. Gating a dry run would
            // stop an operator inspecting that plan on a marker-less bucket,
            // which is the one case where they most need to look before acting.
            MaintainCommand::CompactBucket { dry_run, .. }
            | MaintainCommand::CompactTenant { dry_run, .. } => !dry_run,
            // Deletes orphaned/superseded/unreferenced segment objects under
            // `t/<tenant_hash>/<signal>/<shard>/...`; `--dry-run` only lists
            // what it would delete.
            MaintainCommand::Sweep { dry_run, .. } => !dry_run,
            // Rewrites objects to the target format version and raises the
            // recorded format floor under `t/<tenant_hash>/...`; `--dry-run`
            // only runs the read-only re-audit.
            MaintainCommand::Migrate { dry_run, .. } => !dry_run,
            // Read-only inspection/reporting: `status` reports maintenance
            // state, `audit-versions` audits live format versions, and
            // `verify-custody` re-verifies the content-addressed chain; none
            // writes or deletes.
            MaintainCommand::Status { .. }
            | MaintainCommand::Backlog { .. }
            | MaintainCommand::CopyCensus { .. }
            | MaintainCommand::AuditVersions { .. }
            | MaintainCommand::VerifyCustody { .. } => false,
        },
        // `store qualify` writes `sys/qualification`, a bucket-root object,
        // never under `t/<tenant_hash>/`; gating it would also break the
        // documented bootstrap order (it runs before the first server start,
        // which is what writes `sys/tenancy` in the first place).
        Command::Store { .. } | Command::Cost { .. } => false,
        Command::Tenant { command } => match command {
            TenantCommand::Token { command } => match command {
                // `list` only reads `sys/auth`.
                TenantTokenCommand::List { .. } => false,
                // `upsert`/`revoke` write `sys/auth`, a bucket-root object,
                // never under `t/<tenant_hash>/`.
                TenantTokenCommand::Upsert { .. } | TenantTokenCommand::Revoke { .. } => false,
            },
            // `add`/`remove` replace the grants record at
            // `t/<tenant_hash>/pq/grants` under CAS, and `add` also writes a
            // probe object to the bucket root; `ls` only reads the record.
            TenantCommand::ParquetGrant { command } => match command {
                TenantParquetGrantCommand::Add { .. }
                | TenantParquetGrantCommand::Remove { .. } => true,
                TenantParquetGrantCommand::Ls { .. } => false,
            },
        },
        Command::Parquet { command } => match command {
            // Reads manifest versions only.
            ParquetCommand::Ls { .. } => false,
            // Deletes superseded manifest versions under
            // `t/<tenant_hash>/pq/t/`.
            ParquetCommand::Sweep { .. } => true,
            // Deletes flagged manifest version keys, or with `--stray` the
            // keys under no valid table name, with `--delete`, or one named
            // version with `--delete-version`; otherwise only lists.
            ParquetCommand::Repair {
                delete,
                delete_version,
                ..
            } => *delete || delete_version.is_some(),
        },
        // Pure inspection commands that take an explicit key/path or decode a
        // marker directly (`tenancy show`/`resolve` resolve the scheme
        // inline rather than through this gate, per `command_hashes_tenant`),
        // plus `cache reclaim-legacy`, which never touches object storage.
        // compat writes `sys/compat`, a bucket-root object never under
        // `t/<tenant_hash>/` (ADR-4233 decision 3), like `store qualify`
        // above: its write gate is its own deployment-key MAC, not the
        // tenant-hash scheme. init/activate raise the library's typed
        // `Unkeyed` refusal on an unkeyed store, and compat init is itself a
        // bootstrap-order step, so routing it through the tenancy write gate
        // (which needs a `sys/tenancy` marker) would be wrong. verify/status
        // only read.
        Command::Compat { .. } => false,
        // Lists and reads the registries, the claims and shard counts.
        Command::Cluster { command } => match command {
            ClusterCommand::Status { .. } => false,
        },
        Command::Segment { .. }
        | Command::Rlog { .. }
        | Command::Rspan { .. }
        | Command::Idem { .. }
        | Command::Tenancy { .. }
        | Command::Cache { .. }
        // `inspect cstat` and `inspect kidx` only read the named object.
        | Command::Inspect { .. } => false,
        // The agents reads only read. `reconcile` and `destroy` write
        // through the server, which owns the bucket's write gate; `scaffold`
        // writes local files.
        // `dev` writes nothing to the bucket itself: `store qualify` runs in
        // a child process, and the server it starts owns its own writes.
        Command::Agents { command } => match command {
            AgentsCommand::List { .. }
            | AgentsCommand::Inspect { .. }
            | AgentsCommand::Operation { .. }
            | AgentsCommand::Events { .. }
            | AgentsCommand::Effects { .. }
            | AgentsCommand::Reconcile { .. }
            | AgentsCommand::Destroy { .. }
            | AgentsCommand::Scaffold { .. }
            | AgentsCommand::Dev { .. } => false,
        },
    }
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Inspect an RSEG segment (trailer, footer, sections, series count).
    Segment {
        #[command(subcommand)]
        command: SegmentCommand,
    },
    /// Inspect an RLOG log segment (footer, sections, skip index, directories).
    Rlog {
        #[command(subcommand)]
        command: RlogCommand,
    },
    /// Inspect an RSPAN span segment (footer, sections, skip index).
    Rspan {
        #[command(subcommand)]
        command: RspanCommand,
    },
    /// Fetch and decode a commit record.
    Commit {
        #[command(subcommand)]
        command: CommitCommand,
    },
    /// List commit records via the catalog.
    Catalog {
        #[command(subcommand)]
        command: CatalogCommand,
    },
    /// Inspect a standalone object by key or local path, outside the
    /// segment/rlog/rspan/commit/catalog families above.
    Inspect {
        #[command(subcommand)]
        command: InspectCommand,
    },
    /// Run and inspect maintenance: compaction, sweep, retention, version audit.
    Maintain {
        #[command(subcommand)]
        command: MaintainCommand,
    },
    /// Operate the retained-data compatibility contract `sys/compat`
    /// (ADR-4233): adopt a store at the baseline, activate a version, certify a
    /// reader retirement, and report the contract state. Every subcommand
    /// signs and verifies `sys/compat` under the global `--tenant-hash-key-file`
    /// deployment key. Exit codes: 0 done, 1 an error (a store fault, an
    /// exhausted CAS retry, a malformed value), 2 a usage error from argument
    /// parsing, 3 contradicted, 4 resumable but unfinished, 5 refused by a
    /// precondition.
    Compat {
        #[command(subcommand)]
        command: CompatCommand,
    },
    /// See which servers form a deployment, from the bucket alone.
    Cluster {
        #[command(subcommand)]
        command: ClusterCommand,
    },
    /// Object store backend qualification (ADR-0050 section 6).
    Store {
        #[command(subcommand)]
        command: StoreCommand,
    },
    /// What the object store costs, from files saved earlier (ADR-5559).
    Cost {
        #[command(subcommand)]
        command: ravel_cli::cost_ledger::CostCommand,
    },
    /// Place, clear, and list legal holds (ADR-0048 decision 2):
    /// the only production mechanism to set a hold.
    Hold {
        #[command(subcommand)]
        command: HoldCommand,
    },
    /// Submit and inspect selective (GDPR/CCPA subject) erasure requests
    /// (ADR-0064 decision 1). Runs under the Admin credential, the
    /// same operator-only posture as `hold`.
    Erase {
        #[command(subcommand)]
        command: EraseCommand,
    },
    /// IPCrypt pseudonymization (ADR-2993): encrypt or decrypt addresses
    /// under a tenant's key, and set the bucket's `sys/ipcrypt/policy`
    /// marker. Every subcommand reads the deployment key from the global
    /// `--tenant-hash-key-file`.
    Ipcrypt {
        #[command(subcommand)]
        command: IpcryptCommand,
    },
    /// Inspect an idempotency marker object (ADR-0051 section 5).
    Idem {
        #[command(subcommand)]
        command: IdemCommand,
    },
    /// Ravel Agents (ADR-3331 decision 11): read agent state straight from
    /// the bucket, settle an effect through the server, start a development
    /// server, and scaffold a TypeScript starter project. Timer commands are
    /// not in this release.
    Agents {
        #[command(subcommand)]
        command: AgentsCommand,
    },
    /// Inspect the bucket's tenant-hash scheme marker (ADR-0050 section 3).
    Tenancy {
        #[command(subcommand)]
        command: TenancyCommand,
    },
    /// Manage the durable shard_count provisioning record (ADR-0050 section 5).
    Provision {
        #[command(subcommand)]
        command: ProvisionCommand,
    },
    /// Show or set the durable deployment-wide GC configuration `sys/gc`
    /// (ADR-0050 section 4).
    GcConfig {
        #[command(subcommand)]
        command: GcConfigCommand,
    },
    /// Show or set a tenant's durable typed attribute columns for the
    /// `logs` SQL table (ADR-0090 decision 1), in
    /// `TenantConfig.typed_attr_columns` at `t/<tenant_hash>/config`. A
    /// query-serving process picks a change up within its typed-attribute-column
    /// staleness horizon; no restart is needed.
    TypedAttrColumn {
        #[command(subcommand)]
        command: TypedAttrColumnCommand,
    },
    /// Show, set or clear a tenant's clustering key (ADR-2135 decision 1),
    /// field 13 of its config record at `t/<tenant_hash>/config`.
    ClusteringKey {
        #[command(subcommand)]
        command: ClusteringKeyCommand,
    },
    /// Show or set a tenant's bloom scope (ADR-2135), field 14 of its config
    /// record at `t/<tenant_hash>/config`.
    BloomScope {
        #[command(subcommand)]
        command: BloomScopeCommand,
    },
    /// Suggest, declare, list or remove a tenant's log body paths (ADR-5699): fields
    /// inside a JSON log body, each with a type and a SQL column name, in field
    /// 16 of the tenant's config record at `t/<tenant_hash>/config`. The ingest
    /// log flush copies them into typed columns of the objects it writes once
    /// `rlog` is active at version 6. Objects already stored get the columns
    /// from `maintain migrate --body-paths`. Each path is a column of the `logs`
    /// table under its SQL name; for an object without the column a query reads
    /// the body text.
    BodyPath {
        #[command(subcommand)]
        command: BodyPathCommand,
    },
    /// Per-tenant operator records: the deployment-wide bearer-token map
    /// `sys/auth` (ADR-0072 decision 4) and the Parquet location grants
    /// record (ADR-2040 decision D1).
    Tenant {
        #[command(subcommand)]
        command: TenantCommand,
    },
    /// Inspect, sweep and repair a tenant's Parquet table manifests (ADR-2040).
    Parquet {
        #[command(subcommand)]
        command: ParquetCommand,
    },
    /// Operate on a node's local read-cache directory (ADR-0046). A local
    /// filesystem tool: it takes no `--store` and never touches object storage.
    Cache {
        #[command(subcommand)]
        command: CacheCommand,
    },
    /// Bulk-import a Parquet file into the signal named by `--signal`
    /// (ADR-0089, widened to every signal by ADR-1751).
    ///
    /// Writes directly to that signal's ingest router in-process. NOTE: the
    /// per-tenant AdmissionController (active-stream cap, stream-creation rate,
    /// byte rate) that guards the HTTP ingest path is BYPASSED by construction
    /// on this path. The future-skew and length caps are enforced identically
    /// to OTLP, at the named signal's own OTLP limits; the past-event-time lag
    /// check is deliberately NOT enforced, so
    /// historical timestamps are admitted (they bucket by load time, so query
    /// with a window that reaches now). A per-record attribute cap of 1024
    /// applies, relaxed from the OTLP cap of the signal it stands in for: 64
    /// attributes per metric data point, 128 per log record, 128 per span. A
    /// metric's name and label names are rewritten exactly as OTLP rewrites
    /// them (the Prometheus character set, then the `[metrics] unit` suffix
    /// and `_total` for `kind = "counter"`), so a loaded metric lands on the
    /// same series as the same metric sent over OTLP. A loaded span is stored
    /// as the same record the same span sent over OTLP produces: the same
    /// attribute coercion, the same resource-over-span merge, the same status
    /// mapping (anything outside `0..=2` is unset), an empty or null parent
    /// cell is a root span, an attribute value over the cap drops that
    /// attribute and keeps the span (the load summary prints how many values
    /// were dropped that way), and a null attribute cell is an attribute the
    /// row does not carry, as an OTLP `KeyValue` with no value is. The
    /// complete list of what still differs
    /// for the same input: a null `start_ts`, `end_ts` or `name` cell is
    /// refused (OTLP has no null for any of them); a negative timestamp is
    /// refused (OTLP's are unsigned); a non-empty parent id of the wrong width
    /// is refused rather than dropped; and the attribute keys and the two
    /// attribute-count caps are checked against the `--mapping` before the
    /// load rather than per span, so an empty, over-long, reserved or
    /// duplicated key refuses the load where OTLP would drop or admit that one
    /// attribute, and so does a mapping declaring more than 1024
    /// `[[spans.attribute]]` columns (the loader per-record cap, standing in
    /// for OTLP's per-span cap of 128) or more than 128
    /// `[[spans.resource_attribute]]` columns (OTLP's own
    /// `max_resource_attributes`). A row that fails a
    /// kept check is
    /// rejected fail-fast: the run stops at the first bad row and exits
    /// nonzero. `--skip-rows` (issue #1713) drops that many leading rows by
    /// file-absolute position; a failed run prints the figures a resume would
    /// use. Resuming a failed load that way is sound only when it ran with
    /// `--read-cursors 1 --pipeline-depth 1`, and there is no deduplication
    /// behind it either way: see docs/guides/ingest.md for the procedure.
    /// Retention is measured from load time, not the records' event times.
    Load {
        /// Path to the source Parquet file.
        #[arg(long, value_name = "FILE")]
        parquet: std::path::PathBuf,
        /// Target tenant id (hashed under the bucket's pinned scheme).
        #[arg(long)]
        tenant: String,
        /// Path to the `--mapping` TOML (source columns to record fields).
        #[arg(long, value_name = "TOML")]
        mapping: std::path::PathBuf,
        /// Which signal to load into (ADR-1751 decision 1). The loader
        /// provisions or validates that signal, constructs its router, and
        /// writes in `WriteMode::Strict`; every ADR-0089 admission decision
        /// (past lag relaxed, future skew kept, length caps at that signal's
        /// OTLP limits, the loader attribute cap, the admission controller
        /// bypassed by construction) applies per signal. The `--mapping` file
        /// must carry exactly one signal section and it must match this flag;
        /// a mapping written before ADR-1751, whose logs keys sit at the top
        /// level, is still read as the `[logs]` section. A `[spans]` mapping
        /// names the span's ids, name, start and end timestamps with their
        /// units, optional status code and message, its resource and span
        /// attribute columns, and an optional `attrs_map_column` whose entries
        /// join the span's attributes; span events and span links are not
        /// mappable in this version and a mapping naming them is refused.
        /// Defaults to `logs`.
        #[arg(long, value_enum, default_value_t = ravel_cli::maintain::SignalArg::Logs)]
        signal: ravel_cli::maintain::SignalArg,
        /// Configured shard count. Validated against (or, for a fresh signal,
        /// written to) the durable provisioning record, exactly as the server
        /// does at first touch; the router resolves the active generation from
        /// that record. Defaults to the server's default of 4.
        #[arg(long, default_value_t = 4)]
        shards: u32,
        /// Rows the loader decodes and builds into one batch, and writes as one
        /// Strict write. It is the unit of decode, build and write. What the
        /// loader holds in built batches is bounded by `--load-memory-bytes`,
        /// but memory outside that budget still scales with this value: the
        /// read cursors' decode holds about one batch of rows in total, and
        /// each flush's working set scales with the per-shard slice. The
        /// budget's estimated floor for those was measured at 500,000-row
        /// batches (issue #2613). With `--target-bytes` unset it does not set
        /// the object size, which is `DEFAULT_OBJECT_ROWS` (250,000) rows per
        /// shard object, but it does set the derived `--pipeline-depth`
        /// (`ceil(250,000 x --shards / --batch-rows)` plus a quarter). With
        /// `--target-bytes 1` each batch flushes as its own object per
        /// involved shard, so there this sets the object size. Must be at
        /// least 1; 0 is rejected. Defaults to `DEFAULT_BATCH_ROWS` (10000).
        #[arg(long, default_value_t = ravel_cli::load::DEFAULT_BATCH_ROWS)]
        batch_rows: usize,
        /// Number of leading rows, by file-absolute position, to drop before
        /// mapping (issue #1713). Exact at any cursor count, and reported as
        /// `rows_skipped`. Resuming a FAILED load with `rows_skipped +
        /// rows_written` is sound only when that run used `--read-cursors 1
        /// --pipeline-depth 1`; at any other settings the rows that landed are
        /// not a prefix of the file and the offset both duplicates and drops
        /// rows. There is no idempotency marker, so nothing checks the value.
        /// See docs/guides/ingest.md. Defaults to 0 (no skip).
        #[arg(long, default_value_t = 0)]
        skip_rows: u64,
        /// Number of stride read cursors over the Parquet file's row groups
        /// (issue #560). One decode thread reads the cursors in turn, not in
        /// parallel; what they buy is spread, not read concurrency. A file
        /// sorted by a resource-attribute column (e.g. ClickBench's
        /// `hits.parquet`, sorted by `CounterID`) puts one
        /// value's rows in one contiguous run, so a single sequential reader
        /// fills each `--batch-rows` batch with just that one value: one
        /// `shard_for_log` hash, one shard, no spread across `--shards`. K
        /// cursors each read a disjoint, near-even, far-apart partition of the
        /// file's row groups, and each batch is assembled from a contiguous
        /// run out of every live cursor, so one batch's rows span K different
        /// regions of the file instead of one. Omitted, K is
        /// `min(--shards, row-group count)`, at least 1; an explicit value
        /// is clamped to `[1, row-group count]`. `1` is exactly today's
        /// sequential read. `0` is rejected. Each cursor decodes Arrow
        /// batches of `ceil(--batch-rows / K)` rows, so the decoded Arrow
        /// rows held by cursors no longer scale with K (issue #2613); each
        /// cursor still keeps its own reader and page-decode state.
        #[arg(long, value_name = "K")]
        read_cursors: Option<usize>,
        /// Number of Strict writes allowed in flight at once. Each batch's
        /// write is one S3 PUT round trip per involved shard; at depth `1` the
        /// loader submits one write and waits for its ack before building or
        /// submitting the next, so that round-trip latency is serial. Raising
        /// the depth lets up to this many writes overlap. Unset, the depth is
        /// derived once the first batch is decoded (issue #2753): the rows
        /// bound `ceil(250,000 x --shards / --batch-rows)`, plus a quarter of
        /// it, rounded up, while the depth flush below runs (issue #3119),
        /// lowered to the memory bound
        /// `--load-memory-bytes` divided by the estimated object bytes of one
        /// batch when that is smaller, never below 1, and capped at 1,024. With
        /// a target above 1, derived or given, the loader also flushes every
        /// shard once the oldest batch pending on any shard is this many
        /// submitted batches old (a size flush restarts only its own shard's
        /// window); `--target-bytes 1` turns that depth flush off,
        /// and with it the quarter, so the derived depth is the plain rows
        /// bound. The durable-token list a failed load reports
        /// is exactly what landed at any depth. `0` is rejected.
        ///
        /// At the defaults (4 shards, 10,000-row batches) the rows bound is
        /// 100, enough batches in flight for every shard to fill one
        /// 250,000-row object, and the derived depth is 125: the margin lets
        /// a shard that drew fewer than its share of a window's rows reach the
        /// target before the depth flush closes it. The summary, the stderr
        /// geometry line printed before the first write, and the JSON load
        /// report name the depth and which bound decided it (`rows`,
        /// `memory`, `cap` or `flag`). The load report counts the depth
        /// flush's flushes under `depth`.
        /// `4` (`MEASURED_PIPELINE_DEPTH`) is the depth measured at 2.94x on
        /// the 100M-row ClickBench corpus at one object per batch (ADR-0807),
        /// and `1` is one batch at a time.
        ///
        /// The cost is memory: each in-flight write keeps its built
        /// batch resident until its ack, so the window adds up to this many
        /// built batches to the working set. That is an upper bound, not the
        /// typical cost: the single decode task is usually the bottleneck and
        /// the window seldom fills, and on the 100M-row ClickBench corpus
        /// depth 4 against depth 1 was 11-17% of peak RSS at 500,000- and
        /// 1,000,000-row batches (issue #2613; docs/internal/loader-memory-2613.md
        /// attributes the peak by allocation site). On a logs load those
        /// batches are charged to `--load-memory-bytes`, so the depth cannot
        /// take them past it: the decoder waits instead. The reported
        /// durable-token list is unaffected by the depth. It is always exactly
        /// the batches strictly before the failing one, in submission order,
        /// followed by whatever a batch submitted after the failing one had
        /// committed: on a failure the loader resolves every outstanding write
        /// before returning rather than abandoning it, so the report equals what
        /// landed at any depth, and a resume from it does not re-ingest rows
        /// that already committed.
        ///
        /// With a flush target above `1` the depth also bounds object size:
        /// each Strict write waits for the flush of its own batch inside the
        /// window, so one object merges at most this many batches' slices. An
        /// explicit depth below the batches one object needs on a shard gives
        /// objects of about `depth x --batch-rows / --shards` rows. On
        /// ClickBench at
        /// `--batch-rows 100000 --target-bytes 1650000000 --max-flush-delay
        /// 30s` (issue #2627, before the depth flush existed), depth 16
        /// loaded in 1,990 s, 24 in 1,139 s and 32 in 858 s, with
        /// `--load-memory-bytes` raised alongside to 5,000,000,000,
        /// 5,500,000,000 and 6,500,000,000 and peak loader RSS 4.34, 5.77
        /// and 6.42 GB.
        #[arg(long)]
        pipeline_depth: Option<usize>,
        /// Number of flushes one shard may have in flight at once (issue #807).
        /// This bounds the shard actor's own flush pipeline, PER SHARD: at `1`
        /// a shard actor must wait for the previous object's PUT and
        /// commit-record publish before it starts the next one, so a second
        /// flush on the same shard queues behind the first even when
        /// `--pipeline-depth` has already handed both batches to the router.
        /// The resulting ceiling on genuinely concurrent flushes is roughly
        /// `--shards` x this value, capped additionally by `--pipeline-depth`
        /// (the loader never keeps more than that many writes outstanding, so a
        /// value above `--pipeline-depth` cannot be reached). Defaults to
        /// `DEFAULT_MAX_INFLIGHT_FLUSHES` (4, `MEASURED_PIPELINE_DEPTH`), the
        /// depth ADR-0807 measured at one object per batch. Setting it below
        /// the pipeline depth makes each shard's excess flushes queue on this
        /// semaphore, and they still have to clear it inside the Strict ack
        /// deadline (`--max-flush-delay` plus its margin, `--ack-margin` when
        /// given). On this bulk path it costs no extra memory: the resident
        /// flush working set is whatever the outstanding batches carry and
        /// `--pipeline-depth` already caps that, so this knob only decides
        /// whether those objects are encoded and PUT concurrently or one at a
        /// time. A Strict write's acknowledgement is unchanged by the setting:
        /// each flush answers its own waiters only after its own data object
        /// and its own commit record have landed. `1`
        /// restores one-flush-per-shard behavior. `0` is rejected: it is a
        /// semaphore no flush can ever acquire, which would deadlock the shard.
        #[arg(long, default_value_t = ravel_cli::load::DEFAULT_MAX_INFLIGHT_FLUSHES)]
        max_inflight_flushes: u32,
        /// Number of decoded batches allowed to sit queued between the Parquet
        /// decode/build stage and the shard writers (issue #680). A bounded
        /// channel decouples the two: the reader decodes batch N+1 (with
        /// `--read-cursors > 1`, drawing its rows from each cursor's row-group
        /// region in turn) while the encoders write batch N, so decode and encode
        /// overlap instead of running in lockstep. The reader blocks when the
        /// channel is full, so the queue holds at most this many built batches;
        /// the extra memory is roughly this count times one batch's built size,
        /// on top of `--pipeline-depth`'s in-flight-write working set, and both
        /// are charged to `--load-memory-bytes`. Defaults to 2. Must be at
        /// least 1; 0 is rejected.
        #[arg(long, default_value_t = ravel_cli::load::DEFAULT_DECODE_QUEUE_BATCHES)]
        decode_queue_batches: usize,
        /// Number of threads that build decoded batches on a logs load (issue
        /// #4210). One decode thread still reads the `--read-cursors` cursors
        /// and deals every batch's rows in the same order as before; the
        /// batches' builds (mapping the rows into columnar batches) run on
        /// this many workers, and the built batches are handed to the shard
        /// writers in the order they were dealt, so the batch sequence is the
        /// same at any value. The objects written are the same at any value
        /// only when no flush depends on timing: with a per-batch
        /// `--target-bytes`, or with an explicit `--pipeline-depth`, a
        /// `--load-memory-bytes` the load never fills, and no shard buffer
        /// older than `--max-flush-delay`. Otherwise object boundaries depend
        /// on timing, whatever this value: a decoder waiting on a full budget
        /// lets the stall flusher, which samples the budget on wall-clock
        /// time, flush the shard buffers early, so two runs at the same value
        /// can write different objects; and a budget derived from host memory
        /// shrinks as workers raise the memory floor, which can change the
        /// memory-derived pipeline depth. `1` builds on the decode thread
        /// itself, the pipeline before this flag. Unset, it is one worker per
        /// four available cores (`available_parallelism / 4`), at least 1,
        /// a starting point derived from the measured CPU share of a load
        /// (batch build 17.7%, flush encode 70.5%); with the budget derived
        /// from host memory, the default is then lowered until the floor
        /// leaves the budget room for one batch, estimated from the Parquet
        /// footer's uncompressed bytes per row. An explicit value is not
        /// lowered. At most this many batches are dealt and not yet handed on
        /// at once, each charged to `--load-memory-bytes` before its build
        /// starts, and fewer when that budget holds fewer estimated batches;
        /// the first batch builds alone. Each such batch keeps its cursors'
        /// decoded Arrow alive until it is handed on, so the memory floor
        /// counts `--read-cursors` buffers per worker. Metrics and spans loads
        /// ignore it and warn. `0` is rejected on every signal.
        #[arg(long, value_name = "W")]
        decode_workers: Option<usize>,
        /// The object-size setting: the estimated UNCOMPRESSED content a
        /// shard's buffer accumulates before it flushes as one object (issue
        /// #801). Unset, the target is derived once the first batch is
        /// decoded (issue #2753): `DEFAULT_OBJECT_ROWS` (250,000) times that
        /// batch's estimated bytes per row, so the size trigger fires at
        /// about 250,000 rows on every signal, and the depth flush closes
        /// every shard once the oldest batch pending on any shard is
        /// `--pipeline-depth` batches old, which closes a shard whose rows
        /// came out narrower than the first batch's. An explicit value is used
        /// as given; above 1 the depth flush runs for it too. Stored objects
        /// come out much smaller than the target.
        /// `0` is rejected.
        ///
        /// To get objects of a given number of rows, set the target to that
        /// number times the estimated bytes per row the load prints, and for
        /// more than about 312,500 rows raise `--pipeline-depth` too, because
        /// the derived depth does not follow an explicit target. On the
        /// ClickBench corpus the estimate is 2,177 bytes, and 980,000,000 with
        /// 4 shards, 100,000-row batches and a depth of 56 gave objects of
        /// about 450,000 rows. A logs target tuned on a release before 0.39.0
        /// has to be set again (issue #5835): the buffer was then charged more
        /// than three times as much per row, so the same value now writes
        /// larger objects. The summary, the stderr geometry line and the JSON
        /// load report print the derived target and the bytes per row it came
        /// from. Rows wider than the first batch's reach the target sooner, so
        /// only they move the size trigger.
        ///
        /// `--target-bytes 1 --batch-rows N` restores the layout every load
        /// had before issue #2753, when `1` was the default: every batch
        /// flushes as its own object the moment it is written, one object per
        /// involved shard per batch, so `--batch-rows` sets its size. Any
        /// value above `1` lets a shard merge several batches' slices into one
        /// buffer until the target is reached, but each Strict write waits
        /// for the flush of its own batch, so a buffer merges at most
        /// `--pipeline-depth` batches' slices.
        ///
        /// Measured on ClickBench before release 0.39.0 (issue #2627), so with
        /// targets in the old charge, `--batch-rows 100000 --target-bytes
        /// 1850000000 --max-flush-delay 30s --pipeline-depth 32
        /// --load-memory-bytes 6500000000` stored objects of 25.1 MB (mean) and
        /// loaded in 896 s at a 7.03 GB peak loader RSS on a 16-vCPU 128 GB
        /// host. A 1,650,000,000 target at the then-default 2s delay closed 798
        /// of its 916 objects on age (10.2 MB median).
        ///
        /// The logs estimate sums body, severity text, stream attributes,
        /// attribute names and values, and fixed per-row fields over the rows
        /// the buffer holds; metrics and spans use their routers' own
        /// estimates. The check runs once per write, after a batch's
        /// per-shard slice has merged, so at an even split a target at or
        /// below one slice's estimate (`--batch-rows / --shards` rows) is
        /// exceeded by the first write into an empty buffer and reproduces
        /// the `1` layout; a shard whose slice falls under that estimate can
        /// still accumulate across batches. A load whose target turned out to
        /// lay the objects out exactly as `1` would have says so on stderr and
        /// in the load report.
        ///
        /// On a logs load buffered batches stay charged to
        /// `--load-memory-bytes` until their flush finishes. When two checks
        /// 250 ms apart both find the decoder waiting for room in that budget
        /// and the bytes charged not lower than at the first, the loader
        /// flushes every shard buffer early rather than wait for the target
        /// or the age trigger, so a target the budget cannot hold yields
        /// smaller objects, never a stalled load.
        ///
        /// The trade is ack timing, not durability. A Strict write's ack is
        /// still sent only after its records' object and commit record are
        /// published, so an ack always means durable. But above `1` the flush
        /// that answers a batch's ack may be triggered by a LATER batch, so
        /// that ack waits for one: the size trigger, the depth flush, the
        /// wall-clock age trigger (`--max-flush-delay`, 60s by default) or, at
        /// the end of the input, the loader's own force-flush. `0` is
        /// rejected.
        ///
        /// A target above 360,000,000,000 (`MAX_TARGET_BYTES`) is refused
        /// whether or not `--ack-margin` is given: the bound is one hour of
        /// encode at 100,000,000 bytes per second, the allowance the ack
        /// deadline adds when `--ack-margin` is unset. A target derived with
        /// the flag unset is clamped to the same bound.
        #[arg(long, value_name = "BYTES")]
        target_bytes: Option<usize>,
        /// How long a shard buffer may age before the router flushes it,
        /// regardless of `--target-bytes` (issue #801). A humantime duration
        /// (`2s`, `10m`, `1h5m`). Unset, it is `DEFAULT_MAX_FLUSH_DELAY` (60s)
        /// on every signal (issue #2753), long enough that the size trigger
        /// and the depth flush, not the age trigger, close a bulk load's
        /// objects.
        ///
        /// This is the THIRD binding constraint on object size, beside
        /// `--target-bytes` and one batch's per-shard slice footprint. A shard
        /// flushes on the first of: its buffer reaches `--target-bytes`, its
        /// oldest buffered point ages past this delay, the depth flush (with
        /// a target above 1), or the final drain at load close. A buffer that
        /// fills slower than one target's worth per delay ages out (or closes
        /// on the depth flush) before it reaches the target, so the size
        /// trigger never fires no matter how large the target is: at the
        /// router's own 2s delay the v4 load's ~11,871-row objects were about
        /// 2s of one shard's ingest rate.
        ///
        /// The trade is ack latency, not durability. At the end of the input
        /// the loader force-flushes every shard buffer (the load report's
        /// flush mix counts those under `manual`) before waiting on the last
        /// batches' acks, so a tail buffer left under `--target-bytes` is
        /// published there and never waits out this delay. Mid-load, a buffer
        /// that misses `--target-bytes` waits for the depth flush, another
        /// batch's flush, or up to this delay for the age trigger, and every
        /// write's ack deadline is raised to this delay plus its margin
        /// (`--ack-margin` when given) so that wait completes instead of
        /// failing the load. An ack still means durable whenever it arrives.
        ///
        /// `0s` is accepted and means the age trigger fires on the next flush
        /// tick for any non-empty buffer on this path, where every write is
        /// Strict and so leaves a waiter on the buffer it merged into (a
        /// buffer with no waiter is judged idle and ages on the router's
        /// slower idle timer instead).
        #[arg(long, value_name = "DURATION", value_parser = ravel_cli::parse_max_flush_delay)]
        max_flush_delay: Option<Duration>,
        /// Seconds a Strict write's ack may take past `--max-flush-delay`
        /// before the load fails with `timed out waiting for shard ack`
        /// (issue #3273). The ack deadline is the larger of 60 s and
        /// `--max-flush-delay` plus this margin. Unset, the margin is 60 s
        /// plus the flush target divided by 100,000,000 bytes per second
        /// (`ENCODE_BYTES_PER_SECOND`), the time a flush released by the age
        /// trigger may spend encoding a target-sized object before its PUT
        /// starts. At the 60 s default delay a 1,850,000,000 target
        /// adds 18.5 s, a 138.5 s deadline; only `--target-bytes 1` adds
        /// nothing. Given,
        /// it replaces that whole margin. The stderr geometry line prints the
        /// deadline the load runs with. `0` is rejected.
        #[arg(long, value_name = "SECONDS", value_parser = ravel_cli::load::parse_ack_margin)]
        ack_margin: Option<Duration>,
        /// The zstd level of every page and section the loader's RLOG objects
        /// compress with zstd. Compaction re-encodes the objects it merges at
        /// compaction's own level, so this sets only the load's own objects.
        ///
        /// A page or section is stored compressed only when that is smaller
        /// than storing it raw. Whether a string chunk stores its values on
        /// one row-group dictionary or on per-block pages is chosen by stored
        /// size under either `--page-choice`, and under `exhaustive` so is
        /// each page's encoding, so the level can change which form a chunk
        /// or a page keeps. Accepts
        /// zstd's range, -131072 to 22, and refuses a level outside it. A
        /// metrics or spans load ignores this flag and warns when it is set
        /// to anything but 3.
        #[arg(
            long,
            value_name = "LEVEL",
            default_value = "3",
            allow_hyphen_values = true,
            value_parser = ravel_cli::parse_zstd_level
        )]
        zstd_level: ravel_ingest::RlogZstdLevel,
        /// Blocks per row group in each RLOG object a logs load writes, a row
        /// group being that many consecutive blocks of up to 8,192 records
        /// each; default 32. Raise it with a large `--target-bytes` to write
        /// each object as one row group, so a narrow projection reads one
        /// chunk per column instead of one per row group and column.
        ///
        /// 0 is refused. A metrics or spans load ignores this flag. A group
        /// larger than 32 blocks raises the raw bytes a compaction merge holds
        /// per input object, one row group each; the compactor itself writes
        /// 32-block groups.
        #[arg(
            long,
            value_name = "N",
            default_value = "32",
            value_parser = ravel_cli::parse_group_target_blocks
        )]
        group_target_blocks: ravel_ingest::RlogGroupTargetBlocks,
        /// Attribute columns, comma-separated, whose chunks each RLOG object
        /// a logs load writes places first and adjacent in every row group, in
        /// this order, so a query projecting them together reads one chunk run;
        /// default none. The other columns follow in name order.
        ///
        /// A name the data never carries is skipped, and so is one carried only
        /// as a string or bytes resource attribute that is not an indexed
        /// field. Before it reads a row, a logs load warns about each name no
        /// mapped attribute carries and each name the mapping carries only as
        /// a string or bytes resource attribute. An empty, padded or repeated
        /// name is refused before anything is read. A metrics or spans load
        /// warns and ignores it.
        #[arg(
            long,
            value_name = "NAME,NAME,...",
            value_parser = ravel_cli::parse_chunk_order
        )]
        chunk_order: Option<ravel_ingest::RlogChunkOrder>,
        /// How the RLOG writer of every flush a logs load runs picks each
        /// page's encoding. `exhaustive`, the default, seals every candidate
        /// encoding and keeps the one with the fewest stored bytes.
        /// `estimated` seals one candidate, picked from the page's
        /// statistics: the load is faster and stores slightly more bytes,
        /// about 2 to 3% on the ClickBench corpus, and queries over long
        /// URL-like string columns may read slower (issue #4388). Both write
        /// encodings the format defines, and readers decode either the same
        /// way.
        ///
        /// The summary's `page choice` line and the report JSON's
        /// `page_choice` field name the choice the load wrote with. A metrics
        /// or spans load ignores this flag and warns when it is set to
        /// anything but exhaustive.
        #[arg(long, value_enum, value_name = "CHOICE", default_value_t)]
        page_choice: ravel_cli::load::LoadPageChoice,
        /// Withhold the declared-column stamp's sum and zero count (fields 6
        /// to 8, ADR-4628) from the commit records this logs load writes. The
        /// min, max and null count are still written. On an unfolded catalog,
        /// SUM, AVG and a `<> 0` count where 0 lies inside a segment's min
        /// and max then scan those segments; on a folded one the `.cstat`
        /// statistics can still answer them.
        ///
        /// Set it when the commit records sit under an Object Lock: a sum
        /// written to a locked record stays until that record's retain-until
        /// (ADR-4628 question 6b). It changes only the records this load
        /// writes: a later compaction of these segments by a process that
        /// does not withhold recomputes the fields from the rows.
        ///
        /// The summary's `stamp aggregates` line and the report JSON's
        /// `declared_stat_aggregates` field say which the load wrote. A
        /// metrics or spans load writes no stamp, ignores this flag and warns
        /// when it is set.
        #[arg(long = "no-declared-stat-aggregates", action = clap::ArgAction::SetFalse)]
        emit_declared_stat_aggregates: bool,
        /// The bytes of built batches a logs load may hold at once (issue
        /// #2626). Unset, it is derived from host (or cgroup) memory less an
        /// estimated memory floor. Every batch is charged before it is built,
        /// at an estimate from the previous batch's bytes per row (zero for the
        /// first batch), and corrected to its measured in-memory size once
        /// built, so the first batch and any batch wider than its estimate are
        /// built partly uncharged. A batch stays charged through the decode
        /// queue, the write window, the shard buffers and its flush; when the
        /// budget is full the decoder waits for room. With this flag set, a
        /// batch larger than the whole budget fails the load: the first one is
        /// refused at start, before anything is written, naming the budget and
        /// the batch; a later one once the writes in flight have resolved.
        ///
        /// The floor under a derived value covers what batches do not account
        /// for: 128 MiB of process baseline, 32 MiB per read cursor and 72 MiB
        /// per concurrent flush (`--shards` x `--max-inflight-flushes`), from
        /// the issue #2613 profiles. When host memory cannot be read, a 4 GiB
        /// fallback is used and a warning says so. A derived budget smaller
        /// than one batch does not fail the load: it admits one batch at a time
        /// and a warning names the budget, its source and the floor. The
        /// summary prints the budget, its source, the floor, the peak bytes
        /// charged (above the budget only when one batch alone is larger) and
        /// how often the decoder waited.
        ///
        /// On every signal the budget also bounds the derived
        /// `--pipeline-depth` (issue #2753): the depth is at most the budget
        /// divided by one batch's estimated bytes (`--batch-rows` x the first
        /// batch's estimated bytes per row), and never below 1. A metrics or
        /// spans load charges nothing to the budget while it runs; there it
        /// only bounds that depth, with the floor taken at one read cursor.
        /// `0` is rejected.
        #[arg(long, value_name = "BYTES")]
        load_memory_bytes: Option<u64>,
        /// Fold the loaded tenant's logs catalog once the load succeeds
        /// (ADR-2677 decision 1), so the next query resolves the loaded hours
        /// from the snapshot instead of listing them. UNSAFE under a live
        /// writer: the loader asserts that it is the tenant's only writer and
        /// seals through the latest ingest hour it wrote. Later folds keep those
        /// hours open to late commits only until the seal margin passes each
        /// one, so a commit another writer publishes into a sealed hour after
        /// that, or with no fold running before then, stays invisible to
        /// queries without a commit token until the HEAD is rebuilt. Logs
        /// only: a metrics or spans load with this flag is refused before any
        /// row is read or written.
        ///
        /// Before it reads any row, the load is refused when the logs catalog
        /// HEAD has already sealed the current ingest hour (for example by an
        /// earlier `--fold-after-load` in the same hour): wait for the next
        /// hour, or rebuild the HEAD as the troubleshooting guide's "Rebuild
        /// the snapshot" describes. The fold seals without moving the clock,
        /// and its time is part of the summary's elapsed. A failed fold fails
        /// the load, though every loaded object is already durable and
        /// `catalog fold --signal logs --writers-stopped` seals them once the
        /// cause is fixed. After the fold, the load reads back the snapshot of
        /// the HEAD it left and checks that every commit it wrote is in it, as
        /// a level-0 entry or replaced by a compaction or rewrite whose parts
        /// the snapshot holds. A commit missing from it (for example because
        /// another fold sealed its hour while the load was writing and the
        /// seal margin passed that hour before the load's own fold), or a HEAD
        /// or part that cannot be read for the check, also fails the load,
        /// naming the hours and up to ten of the missing commits, or saying
        /// the check could not be made. The check's time is part of the
        /// fold's. A load that wrote nothing runs no fold and no check.
        #[arg(long)]
        fold_after_load: bool,
        /// IPCrypt policy TOML (ADR-2993), the same file the server takes as
        /// `--ipcrypt-config`. Each ruled address is encrypted before series
        /// identity, the length caps and encoding: metric labels are matched
        /// by their sanitized name, log and span attributes by their raw key.
        /// A policy with rules needs `--tenant-hash-key-file`. Every load,
        /// with or without this flag, first compares the policy's fingerprint
        /// with the bucket's `sys/ipcrypt/policy` marker and refuses on a
        /// mismatch or when the marker cannot be read; with no marker, a
        /// policy with rules creates it.
        #[arg(long, value_name = "TOML")]
        ipcrypt_config: Option<std::path::PathBuf>,
        /// Hour-ranged measurement lane (ADR-3692 decision 8): write batch i
        /// (counting batches that carry a row) into ingest hour
        /// `--ingest-hour-start` + i x HOURS instead of the current hour. The
        /// hours are synthetic: the router's and shard actors' clock readings
        /// during batch i (the flush-open stamp that sets each object's
        /// `ingest_hour_bucket` and `created_unix_ns`, the age trigger) come
        /// from a clock shifted into that hour, while the decode admission
        /// (future-skew) check and tenant provisioning read the real time.
        /// Retention, fold sealing and readers treat the hours as real ingest
        /// hours; the load report marks them synthetic. Needs
        /// `--ingest-hour-start`; logs and spans only. Forces
        /// `--pipeline-depth 1`, `--read-cursors 1` and `--target-bytes 1`
        /// (refusing another value), so each batch flushes once per shard
        /// (pinned at the tested batch sizes), fully acked before the clock
        /// moves on, and the hours are non-decreasing. Before anything is
        /// written, refused (exit 2) when the start is below unix hour 438288
        /// (2020-01-01) or not strictly before the current hour, when start +
        /// batches x HOURS is not below the current hour (batches counted
        /// from the Parquet footer), when the signal's catalog HEAD exists,
        /// or when its commit prefix holds any record: use a fresh tenant.
        /// Before each batch the load fails (exit 1), writing nothing of that
        /// batch, when the catalog HEAD has appeared (no fold or maintain may
        /// run against the tenant during the load), or when the batch's
        /// latest event time is not before its hour's end plus the catalog's
        /// default max_ingest_lag (2h). A failed strided load cannot be
        /// resumed: drop and recreate the tenant. Not combinable with
        /// `--fold-after-load`; fold with `catalog fold --writers-stopped`.
        #[arg(long, value_name = "HOURS", requires = "ingest_hour_start",
              conflicts_with = "fold_after_load",
              value_parser = clap::value_parser!(u32).range(1..))]
        ingest_hour_stride: Option<u32>,
        /// The unix hour (unix seconds / 3600) batch 0 of an
        /// `--ingest-hour-stride` load is written into. Must be strictly
        /// before the current hour and at least 438288 (2020-01-01, the
        /// write path's plausible-clock floor). Needs `--ingest-hour-stride`.
        #[arg(long, value_name = "UNIX_HOUR", requires = "ingest_hour_stride")]
        ingest_hour_start: Option<u32>,
    },
    /// Bulk-export a tenant's stored logs, metrics or spans to a Parquet file (ADR-1751).
    ///
    /// The inverse of `load`: it resolves the catalog once, reads the
    /// objects that snapshot names, and writes the columns the same
    /// `--mapping` TOML describes, sorted by event time, so `load --parquet
    /// <out> --mapping <same file>` reads the file back. This is a store read,
    /// not a query: no SQL is planned and no `ravel-server` is contacted, but
    /// the objects themselves are read from object storage as usual, and the
    /// visibility rules are the query path's own, so retention tombstones,
    /// compacted-away objects, and pending selective-erasure requests exclude
    /// the same records they exclude from a query.
    ///
    /// `--start`/`--end` are a half-open event-time window `[start, end)`: a
    /// record at exactly `--end` is not exported. The whole window is held in
    /// memory before the first row is written, so export a wide range in
    /// several narrower windows.
    ///
    /// `--signal logs`, `--signal metrics` and `--signal spans` are supported.
    /// A metrics mapping the export cannot invert, such as `[metrics.histogram]`,
    /// is refused rather than written as a file that loads onto other series.
    /// A spans export writes the mapped fields, and, when the mapping sets
    /// `attrs_map_column`, the other stored attributes except the reserved
    /// ones into it, as many as the load's per-span attribute cap reads back.
    /// It refuses by name a span whose mapped fields a load would not read
    /// back as stored; a span losing what the file cannot carry is counted as
    /// `spans_with_unwritten_data`.
    Export {
        /// Signal to export: `logs`, `metrics` or `spans`. No default: a
        /// command that chooses for you which data it touches is a silent
        /// wrong answer on a tenant that holds more than one signal.
        #[arg(long, value_enum)]
        signal: SignalArg,
        /// Source tenant id (hashed under the bucket's pinned scheme).
        #[arg(long)]
        tenant: String,
        /// Inclusive start of the event-time window, RFC 3339 with `Z` or a
        /// numeric offset, which is converted to UTC
        /// (`2024-01-01T00:00:00Z`, `2024-01-01T02:00:00+02:00`).
        #[arg(long, value_name = "RFC3339", value_parser = ravel_cli::parse_rfc3339_ns)]
        start: i64,
        /// Exclusive end of the event-time window, RFC 3339 with `Z` or a
        /// numeric offset, which is converted to UTC. Must be after
        /// `--start`.
        #[arg(long, value_name = "RFC3339", value_parser = ravel_cli::parse_rfc3339_ns)]
        end: i64,
        /// Path of the Parquet file to write. Replaced only once the export
        /// finishes: the rows go to a temporary file beside it which is
        /// renamed over it at the end, so a failed export leaves an existing
        /// file untouched. The rename replaces a symlink itself rather than
        /// the file it points to, and does not keep the old file's mode,
        /// owner or ACLs. A directory, any other non-regular file, and any
        /// path under `/dev` are refused before the export reads anything.
        #[arg(long, value_name = "FILE")]
        parquet: std::path::PathBuf,
        /// Path to the `--mapping` TOML naming the output columns. The same
        /// file a `load` of this data used produces a file that load reads
        /// back, or, for metrics, refuses by name a series no file under it
        /// re-loads as the same one. For spans, every mapped field round-trips,
        /// a span whose mapped fields would not is refused by name,
        /// `attrs_map_column` carries the unreserved attributes the mapping
        /// does not name up to the load's per-span attribute cap, and a span
        /// losing what the file cannot carry is counted as
        /// `spans_with_unwritten_data`. A logs mapping with a `map_key` entry
        /// is refused.
        #[arg(long, value_name = "TOML")]
        mapping: std::path::PathBuf,
        /// Configured shard count, used to resolve the catalog. The tenant's
        /// durable provisioning record supplies the real per-hour shard
        /// generations on top of it. Defaults to the server's default of 4.
        #[arg(long, default_value_t = 4)]
        shards: u32,
        /// The deployment's `ravel-server --max-ingest-lag` (humantime
        /// duration, e.g. `6h`). The catalog lists ingest-hour buckets from
        /// `--start` minus this value forward, which is what reaches the
        /// bucket of a record whose event time falls in a later ingest hour
        /// than the bucket it was written into. Defaults to the server's own
        /// 2h default; pass the server's value when the deployment differs,
        /// or the export resolves a different window than a query over the
        /// same range. Zero is refused, as the server refuses it.
        #[arg(long, value_name = "DURATION", value_parser = ravel_cli::parse_max_ingest_lag_ns)]
        max_ingest_lag: Option<i64>,
        /// Comma-separated output columns to write a Parquet bloom filter
        /// on (1% false-positive target), replacing the default list.
        /// Omitted, the list is, for spans, the mapping's trace id, span id and
        /// (when set) parent span id columns; for logs, its trace id and span
        /// id columns when the mapping sets them; for metrics, none. The single
        /// value `none` writes no filter. A name that is not an output column
        /// of this export is refused before the export reads anything.
        #[arg(long, value_name = "COLUMNS", value_delimiter = ',')]
        parquet_bloom_columns: Option<Vec<String>>,
    },
    /// Run SQL diagnostics outside the HTTP endpoint (built only with
    /// `--features sql-explain`).
    #[cfg(feature = "sql-explain")]
    Sql {
        #[command(subcommand)]
        command: SqlCommand,
    },
}

#[cfg(feature = "sql-explain")]
#[derive(Debug, Subcommand)]
enum SqlCommand {
    /// Print a statement's physical plan; with `--analyze`, run it and print
    /// the executed plan with every operator's metrics and the row count.
    ///
    /// The statement is a plain read-only query, checked by the same gate the
    /// HTTP endpoint applies; do not prefix it with EXPLAIN, which that gate
    /// refuses. No query-audit record is written for this command, so it
    /// refuses to run unless `--unaudited` is passed.
    Explain {
        /// Tenant id (hashed under the bucket's pinned scheme).
        #[arg(long)]
        tenant: String,
        /// The statement to explain, e.g. `SELECT count(*) FROM logs`.
        sql: String,
        /// Run the statement and print the executed plan with per-operator
        /// metrics (`output_rows`, `elapsed_compute`, ...) and the row count.
        #[arg(long)]
        analyze: bool,
        /// Required. Acknowledges that this command writes no query-audit
        /// record: the statement reads tenant data with no audit trail of
        /// who ran it.
        #[arg(long)]
        unaudited: bool,
        /// Inclusive start of the event-time window, RFC 3339. Unset, it is
        /// one hour before `--end`.
        #[arg(long, value_name = "RFC3339", value_parser = ravel_cli::parse_rfc3339_ns)]
        start: Option<i64>,
        /// End of the event-time window, RFC 3339. Unset, it is now.
        #[arg(long, value_name = "RFC3339", value_parser = ravel_cli::parse_rfc3339_ns)]
        end: Option<i64>,
        /// Configured shard count, used to resolve the catalog, as for
        /// `export`. Defaults to the server's default of 4.
        #[arg(long, default_value_t = 4)]
        shards: u32,
        /// The deployment's `ravel-server --max-ingest-lag`, as for `export`.
        #[arg(long, value_name = "DURATION", value_parser = ravel_cli::parse_max_ingest_lag_ns)]
        max_ingest_lag: Option<i64>,
        /// Wall deadline for the resolve, plan and (with `--analyze`) the run
        /// (humantime, e.g. `30s`).
        #[arg(long, value_name = "DURATION", default_value = "30s", value_parser = humantime::parse_duration)]
        deadline: std::time::Duration,
        /// With `--analyze`, stop the run after this many rows plus one.
        #[arg(long)]
        max_rows: Option<usize>,
        /// The SQL engine's partition count. Defaults to the engine's own
        /// default; the server's `--sql-partition-count` may differ, and the
        /// plan shape depends on it. Zero is refused, as the server refuses
        /// it.
        #[arg(long)]
        sql_partitions: Option<usize>,
        /// The partition count of an exact-typed aggregate statement over
        /// `logs`, as the server's `--sql-aggregate-partition-count` sets it
        /// for its HTTP SQL endpoint. Pass the server's resolved value, which
        /// its `sql_aggregate_partition_count` startup line gives, to plan such
        /// a statement at the same count. Unset, every statement plans at the
        /// `--sql-partitions` count. Zero is refused.
        #[arg(long)]
        sql_aggregate_partitions: Option<usize>,
        /// Per-query SQL memory limit in bytes. Unset, the server's
        /// calculation on this host, and at least 256 MiB.
        #[arg(long, value_name = "BYTES")]
        sql_max_query_bytes: Option<usize>,
    },
}

#[derive(Debug, Subcommand)]
enum CacheCommand {
    /// Reclaim pre-namespacing local disk-cache files (issue #826).
    ///
    /// `DiskCache` used to write entry files at `<cache-dir>/<shard>/<file>`;
    /// since the per-instance namespace layout (issue #671) it writes under
    /// `<cache-dir>/<namespace>/<shard>/<file>`. Files left at the old
    /// rootless layout are inert: never seeded, never evicted, counted in no
    /// budget, so a directory warmed before that upgrade keeps up to the old
    /// budget on disk forever. Nothing deletes them implicitly; this is the
    /// deliberate operator step that does.
    ///
    /// Safe to run while a node is live: no live code path reads or writes the
    /// legacy `<cache-dir>/<shard>` layout, so deleting it races nothing.
    ///
    /// Dry run by default: it prints the legacy files it would delete and their
    /// total bytes, and deletes nothing. Pass `--apply` to delete them.
    ///
    /// Downgrade story: a binary rolled back to the pre-namespacing layout
    /// reads `<cache-dir>/<shard>` again and finds whatever reclaim left. After
    /// `--apply` it finds nothing there and starts with an empty disk cache,
    /// which is a cold start (the next reads refetch from object storage), not
    /// data loss: the cache is disposable by construction.
    ReclaimLegacy {
        /// The node's configured read-cache directory (the server's
        /// `--read-cache-dir`).
        #[arg(long, value_name = "DIR")]
        cache_dir: std::path::PathBuf,
        /// Delete the legacy files. Without this, the command only lists them.
        #[arg(long)]
        apply: bool,
    },
}

#[derive(Debug, Subcommand)]
enum TenantCommand {
    /// Manage bearer tokens in `sys/auth`.
    Token {
        #[command(subcommand)]
        command: TenantTokenCommand,
    },
    /// Manage the tenant's Parquet location grants (ADR-2040 decision D1):
    /// the external locations this tenant may define Parquet tables over.
    ParquetGrant {
        #[command(subcommand)]
        command: TenantParquetGrantCommand,
    },
}

#[derive(Debug, Subcommand)]
enum TenantParquetGrantCommand {
    /// Grant one location to one credential profile, after qualifying the
    /// store behind it.
    ///
    /// Refuses a location whose scheme does not address the profile's store
    /// kind; a prefix holding no object, which leaves nothing to probe;
    /// a store that serves a read carrying an ETag it never issued, which
    /// cannot pin a Parquet file; and a bucket that is Ravel's own reached
    /// under another name, or whose answer about that is inconclusive.
    Add {
        /// The tenant to grant the location to.
        #[arg(long)]
        tenant: String,
        /// The location URL: `s3://bucket/prefix`, `gs://...` or `az://...`.
        /// A trailing `/` names a set of objects.
        #[arg(long)]
        location: String,
        /// The credential profile name, resolved in the file named by the
        /// top-level `--parquet-profiles`.
        #[arg(long)]
        profile: String,
    },
    /// Revoke the grant that is exactly this location. A location merely
    /// admitted by a wider grant is not removed: name the grant itself.
    Remove {
        /// The tenant to revoke the grant from.
        #[arg(long)]
        tenant: String,
        /// The granted location URL, exactly as it was granted.
        #[arg(long)]
        location: String,
    },
    /// Print every field of every grant this tenant holds.
    Ls {
        /// The tenant whose grants to print.
        #[arg(long)]
        tenant: String,
    },
}

#[derive(Debug, Subcommand)]
enum ParquetCommand {
    /// Print every manifest field of each table's newest version. With
    /// `--table`, print every retained version of that one table at or below
    /// the version bound instead.
    Ls {
        /// The tenant whose Parquet tables to print.
        #[arg(long)]
        tenant: String,
        /// Restrict the output to one table, and print every version of it
        /// at or below the version bound that has not been swept.
        #[arg(long)]
        table: Option<String>,
    },
    /// Delete manifest versions superseded for longer than `--grace`.
    ///
    /// Deletes nothing outside `t/<tenant_hash>/pq/t/`: the Parquet files a
    /// table names live in the tenant's own bucket and a sweep never touches
    /// them. A grace below the deployment's stored `max_query_duration`
    /// (`sys/gc`) is refused. That floor protects a writer's resolve-to-put
    /// window: a writer finishes its put within half of the floor after its
    /// resolve, so while it is in flight no sweep can free the version key
    /// its create-if-absent put targets. A query needs no protection here,
    /// since it reads a table's manifest once, when it resolves.
    Sweep {
        /// The tenant whose superseded manifest versions to delete.
        #[arg(long)]
        tenant: String,
        /// How long a superseded version is kept, as a humantime duration
        /// (`1h`, `90m`). Must be at least the deployment's stored
        /// `max_query_duration`.
        #[arg(long)]
        grace: String,
    },
    /// The repair for a forged manifest version: list one table's manifest
    /// version keys and flag those above the version bound and those naming
    /// no version; with `--delete`, delete the flagged ones, skipping and
    /// naming any Ravel cannot delete; with `--delete-version N`, delete
    /// exactly version N.
    ///
    /// No DDL statement writes a version above the bound (2^32) or a `.pqm`
    /// key under a table's `v/` prefix whose slot is not a version number, so
    /// one there was put directly in the bucket, for example with a stolen
    /// Query credential. Readers and
    /// the sweep already skip it when the store lists it; `--delete` removes
    /// it. A key the S3 adapter would send a delete of to a different key
    /// (one holding a character its path encoding escapes, such as `~`) is
    /// listed escaped with the key a request reaches and marked undeletable.
    /// `--delete` deletes every other flagged key, sends no delete for an
    /// undeletable one, prints it as skipped, and then fails naming the keys
    /// left in place. A delete that fails part way
    /// prints the keys deleted before it, then the store error, and fails.
    /// A key holding a control character, an empty segment or a `.` or `..`
    /// segment is no exception: the store lists it as unaddressable, and it
    /// is marked undeletable and skipped the same way; delete such a key by
    /// its exact name with the Maintain credential through an S3 tool. A
    /// forged version at
    /// or below the bound is not flagged: as the newest it serves as the
    /// table, and exactly at the bound it blocks every later DDL. Remove one
    /// with `--delete-version` once the DDL audit log shows no statement wrote
    /// it. Prints each key, when the store wrote it, and its `created_by` and
    /// `statement` (reported unreadable when the credential may not read
    /// manifests), and marks the flagged ones. Without `--delete` or
    /// `--delete-version` nothing is deleted. Run it under the Maintain
    /// credential, the only role that may delete manifest versions.
    ///
    /// With `--stray` instead of `--table`, list every `.pqm` key under the
    /// tenant's `t/<tenant_hash>/pq/t/` whose segment before `/v/` is not a
    /// valid table name (upper case, reserved, or a path such as `a/b`), which
    /// the Query grant also admits and the tenant-wide listings skip; with
    /// `--delete`, delete those, print them, then list again and fail naming
    /// any still there. A key the S3 adapter would send a delete of to a
    /// different key (one holding a character its path encoding escapes, such
    /// as `~` or `%`) is listed escaped with the key a request reaches, marked
    /// undeletable, and skipped. Both listings name every such key. A key
    /// under a name reserved after tables could be created (such as `l0`) is
    /// marked as possibly a table created before the reservation and skipped
    /// unless `--include-reserved-names` is passed. A key holding a control
    /// character, an empty segment or a `.` or `..` segment is listed as
    /// unaddressable and marked undeletable the same way; delete that exact
    /// key with the Maintain credential through an S3 tool.
    Repair {
        /// The tenant that owns the table.
        #[arg(long)]
        tenant: String,
        /// The table whose manifest versions to list.
        #[arg(long, required_unless_present = "stray", conflicts_with = "stray")]
        table: Option<String>,
        /// List the tenant's keys under no valid table name instead of one
        /// table's versions.
        #[arg(long)]
        stray: bool,
        /// Delete every flagged key, or with `--stray` every listed key not
        /// marked as skipped. Without it or `--delete-version` the command
        /// only lists.
        #[arg(long, conflicts_with = "delete_version")]
        delete: bool,
        /// Delete exactly this version's key, from 1 to the version bound,
        /// and nothing else. For a version judged forged from the DDL audit
        /// log; zero and versions above the bound are refused.
        #[arg(long, value_name = "N", conflicts_with = "stray")]
        delete_version: Option<u64>,
        /// With `--stray --delete`, also delete keys under a name reserved
        /// after tables could be created, which may be manifests of a table
        /// created before the reservation.
        #[arg(
            long,
            requires = "stray",
            requires = "delete",
            conflicts_with = "table"
        )]
        include_reserved_names: bool,
    },
}

#[derive(Debug, Subcommand)]
enum TenantTokenCommand {
    /// Map a bearer token to a tenant, hashing it under the deployment key.
    /// The plaintext is hashed and dropped, never persisted.
    Upsert {
        /// Path to the bucket's 32-byte deployment key (64 hex characters or
        /// 32 raw bytes); the same key used for `--tenant-hash-key-file`.
        #[arg(long, value_name = "PATH")]
        deployment_key_file: std::path::PathBuf,
        /// The bearer token, in the clear. Prefer a shell mechanism that
        /// avoids process-list/history exposure (e.g. `--token "$(cat f)"`).
        #[arg(long)]
        token: String,
        /// The tenant this token authenticates as.
        #[arg(long)]
        tenant: String,
        /// Which writer owns this entry's lifecycle, stamped onto it
        /// (ADR-0072 decision 4 amendment). The operator's
        /// reconcile loop only ever removes or replaces entries tagged
        /// "operator"; anything else (the "cli" default, or a caller's own
        /// tag) is never touched by an operator reconcile.
        #[arg(long, default_value = "cli")]
        managed_by: String,
    },
    /// Remove every token mapped to a tenant. Needs no plaintext token:
    /// entries carry the tenant id in the clear, so this is correct even when
    /// the caller has never seen the tenant's tokens.
    Revoke {
        /// Path to the bucket's 32-byte deployment key (64 hex characters or
        /// 32 raw bytes); the same key used for `--tenant-hash-key-file`.
        #[arg(long, value_name = "PATH")]
        deployment_key_file: std::path::PathBuf,
        /// The tenant to revoke every token for.
        #[arg(long)]
        tenant: String,
    },
    /// List every entry's tenant id and a short token fingerprint. Never
    /// prints a raw token hash or plaintext.
    List {
        /// Path to the bucket's 32-byte deployment key (64 hex characters or
        /// 32 raw bytes); the same key used for `--tenant-hash-key-file`.
        #[arg(long, value_name = "PATH")]
        deployment_key_file: std::path::PathBuf,
    },
}

#[derive(Debug, Subcommand)]
enum ClusteringKeyCommand {
    /// Print the tenant's clustering key: never set, absent at a generation,
    /// or set, with its columns and their declared types, bucket width and
    /// generation. A stored key the record's validation refuses is an error.
    Show {
        /// The tenant whose clustering key to print.
        #[arg(long)]
        tenant: String,
    },
    /// Set the tenant's clustering key at the stored clustering generation
    /// plus one, writing a version-3 config record. Every column must be a
    /// typed attribute column the tenant's config record itself declares, at
    /// most four, each named once; a refused key writes nothing. Log objects
    /// flushed after an ingest process reads the new record sort by
    /// (stream, time bucket, key columns, timestamp). Objects already written
    /// keep their order and their filters until compaction rewrites them: L1
    /// compaction and the erasure rewrite take the sort descriptor and bloom
    /// coverage of the input with the highest generation, re-sort every part
    /// by that descriptor, and compress at the compaction zstd level (3 by
    /// default).
    Set {
        /// The tenant whose clustering key to set.
        #[arg(long)]
        tenant: String,
        /// A key column, in key order; repeat or list several.
        #[arg(long = "column", value_name = "NAME", required = true, num_args = 1..)]
        columns: Vec<String>,
        /// The time bucket width that leads the key.
        #[arg(long, value_enum)]
        bucket_width: ravel_cli::storage_layout::BucketWidthArg,
        #[command(flatten)]
        rollout: ReadersRolledOutArg,
    },
    /// Clear the tenant's clustering key at the stored clustering generation
    /// plus one, keeping the generation in a version-3 config record. Refused,
    /// writing nothing, when the tenant has no key to clear.
    Clear {
        /// The tenant whose clustering key to clear.
        #[arg(long)]
        tenant: String,
        #[command(flatten)]
        rollout: ReadersRolledOutArg,
    },
}

#[derive(Debug, Subcommand)]
enum BloomScopeCommand {
    /// Print the tenant's bloom scope: all (the default, and what a record
    /// without the field reads as), undeclared, or text.
    Show {
        /// The tenant whose bloom scope to print.
        #[arg(long)]
        tenant: String,
    },
    /// Set the tenant's bloom scope, writing a version-3 config record. A
    /// change increments the clustering generation and leaves the clustering
    /// key as it is; the scope already stored writes nothing.
    Set {
        /// The tenant whose bloom scope to set.
        #[arg(long)]
        tenant: String,
        /// Which string columns get bloom filters.
        #[arg(long, value_enum)]
        scope: ravel_cli::storage_layout::BloomScopeArg,
        #[command(flatten)]
        rollout: ReadersRolledOutArg,
    },
}

#[derive(Debug, Subcommand)]
enum BodyPathCommand {
    /// Add one body path to the tenant's declaration, writing a version-5 config
    /// record. A declaration the rules refuse writes nothing. A tenant declares
    /// at most 64 paths, each of at most 32 keys and with one type.
    Declare {
        /// The tenant to declare the body path for.
        #[arg(long)]
        tenant: String,
        #[command(flatten)]
        path: ravel_cli::body_path::PathArg,
        /// The declared type: str, i64 or bool.
        #[arg(long = "type", value_name = "TYPE")]
        ty: String,
        /// The SQL column name. It may not be a fixed logs column, a typed
        /// attribute column the tenant's record declares, or start with
        /// `__ravel_`.
        #[arg(long)]
        name: String,
        /// Assert that every process reading this bucket's tenant config runs
        /// a release that reads record version 5. Without it the command
        /// refuses and writes nothing; a process that does not read version 5
        /// refuses the record, and that tenant's ingest and lifecycle fail
        /// closed.
        #[arg(long)]
        readers_rolled_out: bool,
    },
    /// Print the tenant's declared body paths: SQL name, type and path.
    List {
        /// The tenant whose body paths to print.
        #[arg(long)]
        tenant: String,
    },
    /// Remove one body path by its SQL column name. Needs no opt-in: without
    /// its last body path the record returns to the version its other fields
    /// need.
    Remove {
        /// The tenant to remove the body path from.
        #[arg(long)]
        tenant: String,
        /// The SQL column name of the body path.
        #[arg(long)]
        name: String,
    },
    /// Read a bounded sample of the tenant's stored logs and print the JSON body
    /// paths in the most records: for each path the records that have it, their
    /// share of the sample and the types seen, then a `declare` command for the
    /// first path that can be declared. Writes nothing to the bucket.
    ///
    /// The output shows key names of log bodies, which can be personal data. It
    /// shows no value.
    ///
    /// The objects are the ones a query over the window reads, so a compacted
    /// away or expired object and a record under a pending erasure do not count.
    /// The sample is spread over the time that the objects of the window cover, and
    /// is the same for the same bucket and flags. Give both `--start` and `--end`
    /// to repeat a run.
    ///
    /// `--max-objects` bounds how many log objects are read and not their size,
    /// and a compacted object can be hundreds of MB. `--max-records` bounds the
    /// bodies that are scanned: a chosen object is read at least for every block
    /// that the window overlaps, also when few of its records are sampled. The
    /// output has the bytes and requests that the log objects took.
    ///
    /// At most 10,000 distinct paths (16 MiB of keys) are held. When a run
    /// reaches that, some paths first seen later are left out and the output says
    /// so; the counts of the paths it prints are complete.
    Suggest {
        /// The tenant whose logs to sample.
        #[arg(long)]
        tenant: String,
        /// Inclusive start of the event-time window, RFC 3339. Unset, it is
        /// 24 hours before `--end`.
        #[arg(long, value_name = "RFC3339", value_parser = ravel_cli::parse_rfc3339_ns)]
        start: Option<i64>,
        /// Exclusive end of the event-time window, RFC 3339. Unset, it is now.
        #[arg(long, value_name = "RFC3339", value_parser = ravel_cli::parse_rfc3339_ns)]
        end: Option<i64>,
        /// The most log objects to read: the nearest ones to evenly spaced
        /// instants of the time that the objects of the window cover. It does not
        /// bound their size.
        #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(u64).range(1..))]
        max_objects: u64,
        /// The most records to sample, split evenly over the objects read. It
        /// bounds the bodies that are scanned, not the bytes that are read.
        #[arg(long, default_value_t = 10_000, value_parser = clap::value_parser!(u64).range(1..))]
        max_records: u64,
        /// The most paths to print.
        #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(u64).range(1..))]
        top: u64,
        /// Print the report as one JSON document.
        #[arg(long)]
        json: bool,
        /// Configured shard count, used to resolve the catalog, as for
        /// `export`. Defaults to the server's default of 4.
        #[arg(long, default_value_t = 4)]
        shards: u32,
        /// The deployment's `ravel-server --max-ingest-lag`, as for `export`.
        #[arg(long, value_name = "DURATION", value_parser = ravel_cli::parse_max_ingest_lag_ns)]
        max_ingest_lag: Option<i64>,
    },
}

/// The key-index column list `typed-attr-column set` writes: `None` keeps the
/// stored list, `Some(vec![])` turns it off.
fn key_index_columns(key_index: Vec<String>, no_key_index: bool) -> Option<Vec<String>> {
    if no_key_index {
        Some(Vec::new())
    } else if key_index.is_empty() {
        None
    } else {
        Some(key_index)
    }
}

/// The storage-layout write opt-in every clustering-key and bloom-scope write
/// requires (ADR-0066 R1); without it the command exits 2 before any store
/// request.
#[derive(Debug, clap::Args)]
struct ReadersRolledOutArg {
    /// Assert that every process reading this bucket's tenant config runs a
    /// release that reads record version 3; a process that does not refuses
    /// the record, and that tenant's ingest and lifecycle fail closed.
    #[arg(long, required = true)]
    readers_rolled_out: bool,
}

impl ReadersRolledOutArg {
    fn write(&self) -> ravel_catalog::StorageLayoutWrite {
        if self.readers_rolled_out {
            ravel_catalog::StorageLayoutWrite::ReadersRolledOut
        } else {
            ravel_catalog::StorageLayoutWrite::Disabled
        }
    }
}

#[derive(Debug, Subcommand)]
enum TypedAttrColumnCommand {
    /// Print the tenant's durable declaration, or report that it is unset (in
    /// which case the deployment default, from ravel-server's
    /// `--typed-attr-column` flags, applies).
    Show {
        /// The tenant whose declaration to print.
        tenant: String,
    },
    /// Replace the tenant's declaration wholesale, validating it first and
    /// swapping the record with `CasVersion` so a concurrent write is a
    /// reported conflict rather than a silent overwrite. Not additive and with
    /// no per-key remove: pass the full intended list. Passing no declaration
    /// writes an explicit empty one, which means "this tenant declares nothing"
    /// and is distinct from having no override at all.
    Set {
        /// The tenant whose declaration to replace.
        tenant: String,
        /// The declaration, as `KEY:TYPE` specs in schema-append order, where
        /// TYPE is one of str/i64/bool/bytes (case-insensitive). A key may
        /// contain `:`; the type is split off the right. Mutually exclusive
        /// with `--from-mapping`.
        #[arg(value_name = "KEY:TYPE", conflicts_with = "from_mapping")]
        columns: Vec<String>,
        /// Derive the declaration from a `load --mapping` TOML instead of
        /// positional `KEY:TYPE` specs: every `[[attribute]]` and
        /// `[[resource_attribute]]` entry becomes a typed attribute column of the
        /// same-named type. `f64`-typed entries are skipped with a per-key
        /// warning on stderr (no typed attribute column can be `f64`); the rest
        /// are written through the same CAS whole-list replace. Mutually
        /// exclusive with positional `KEY:TYPE` specs.
        #[arg(long, value_name = "TOML")]
        from_mapping: Option<std::path::PathBuf>,
        /// Declared columns the logs flush indexes by exact key into each
        /// RLOG's KEY_IDX section, replacing the stored list: repeat the flag
        /// or separate keys with commas. Each must be declared str, i64 or
        /// bytes; bool is refused. Omitted, the stored list is kept.
        #[arg(long = "key-index", value_name = "KEY", value_delimiter = ',')]
        key_index: Vec<String>,
        /// Turn the column key index off. Needs no opt-in.
        #[arg(long, conflicts_with = "key_index")]
        no_key_index: bool,
        /// Whether the logs flush also indexes `trace_id` by exact key.
        /// Omitted, the stored setting is kept.
        #[arg(long, value_name = "BOOL")]
        index_trace_id: Option<bool>,
        /// Assert that every process reading this bucket's tenant config runs
        /// a release that reads record version 4. Required to turn
        /// `--key-index` or `--index-trace-id` on; a process that does not
        /// read version 4 refuses the record, and that tenant's ingest and
        /// lifecycle fail closed. Turning both off needs no opt-in.
        #[arg(long)]
        readers_rolled_out: bool,
    },
}

#[derive(Debug, Subcommand)]
enum GcConfigCommand {
    /// Print the durable `sys/gc` values (format version, protection horizon,
    /// grace, max query duration, max flush lifetime, HEAD cache TTL), or
    /// report that the bucket is not yet bootstrapped.
    Show {},
    /// Write a full new `sys/gc`, enforcing `protection_horizon >=
    /// max_query_duration + grace + clock_skew_allowance` and
    /// `protection_horizon >= max_compaction_lifetime + 4 *
    /// clock_skew_allowance` (this build's compiled 1h compaction lifetime) at
    /// write time and swapping the durable object with `CasVersion`. All
    /// durations are humantime strings (e.g. `25h5m`).
    Set {
        /// Horizon between a deletion anchor and physical deletion (e.g.
        /// `25h5m`).
        #[arg(long, value_name = "DURATION")]
        protection_horizon: String,
        /// Shared grace period for the GC age gates (e.g. `24h`).
        #[arg(long, value_name = "DURATION")]
        grace: String,
        /// Longest a single query may run (e.g. `1h`).
        #[arg(long, value_name = "DURATION")]
        max_query_duration: String,
        /// Longest a flush may stay open (e.g. `1h`). Refused below the
        /// ingest pipeline's own default `max_flush_lifetime` (currently
        /// `1h`): a lower value here lets GC seal a bucket before an
        /// in-flight flush's writer interlock expires.
        #[arg(long, value_name = "DURATION")]
        max_flush_lifetime: String,
        /// Cross-host clock-skew allowance the horizon must cover (e.g. `5m`).
        /// The constraint input that closes S1-02; must match the sweepers'
        /// `clock_skew_allowance`. Not stored in `sys/gc`. Defaults to 5m when
        /// omitted.
        #[arg(long, value_name = "DURATION")]
        clock_skew_allowance: Option<String>,
        /// HEAD cache TTL every query-mode server process is held to (e.g.
        /// `30s`). Writes `sys/gc` format version 2 recording it (ADR-1133):
        /// run it only once every `ravel-server` process in every mode
        /// (gateway, query, maintain, all) and every `ravel-cli` binary that
        /// reads `sys/gc` runs a build that reads version 2, since an older
        /// build then refuses the object. The flip is one-way. Omitted, the
        /// stored format version is kept, and a stored version 2 keeps its
        /// recorded TTL.
        #[arg(long, value_name = "DURATION")]
        head_cache_ttl: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
enum ProvisionCommand {
    /// Adopt pre-ADR data into a `shard_count` provisioning record, ahead of a
    /// server touching the tenant (ADR-0050 section 5). Runs the same adoption
    /// path the server runs at ingest/maintenance: writes the record only when
    /// every observed shard index is below `--shards`, and refuses (writing
    /// nothing) when a higher shard index proves the value would hide data.
    Adopt {
        /// Tenant id (hashed under the bucket's pinned scheme).
        #[arg(long)]
        tenant: String,
        /// The configured shard_count to adopt at (the server's `--shards`).
        #[arg(long)]
        shards: u32,
        /// Restrict to one signal; omit to adopt metrics, logs, and spans.
        #[arg(long, value_enum)]
        signal: Option<SignalArg>,
    },
    /// Reshard a (tenant, signal) online (ADR-0052): append a new shard
    /// generation to its provisioning record under CasVersion and write a
    /// control-plane audit record. Existing data is never moved or re-keyed;
    /// only future data (from the activation hour onward) routes with the new
    /// count. The activation is placed `--lead-hours` in the future, which must
    /// be at least ceil(C) + 1 = 2 hours so every live writer observes the new
    /// generation before it activates or fail-stops on record staleness.
    Reshard {
        /// Tenant id (hashed under the bucket's pinned scheme).
        #[arg(long)]
        tenant: String,
        /// The signal to reshard.
        #[arg(long, value_enum)]
        signal: SignalArg,
        /// The new shard_count for the appended generation (1..=10000).
        #[arg(long)]
        shard_count: u32,
        /// Hours ahead of now to activate the new generation. Must be >= 2
        /// (ceil(C) + 1 with the default 60s refresh interval C). Defaults to 2.
        #[arg(long, default_value_t = 2)]
        lead_hours: u32,
    },
}

#[derive(Debug, Subcommand)]
enum HoldCommand {
    /// Place a legal hold, writing an immutable ADR-0040 audit record. Either
    /// `--scope` alone, or `--signal` together with `--shard` (the sugar,
    /// which writes all three `shard_hold_scopes` prefixes).
    Set {
        #[arg(long)]
        tenant: String,
        #[arg(long)]
        scope: Option<String>,
        #[arg(long, value_enum)]
        signal: Option<SignalArg>,
        #[arg(long)]
        shard: Option<u32>,
        #[arg(long, default_value = "")]
        reason: String,
    },
    /// Release a legal hold, writing an immutable ADR-0040 audit record. Same
    /// `--scope` or `--signal`/`--shard` sugar as `hold set`.
    Clear {
        #[arg(long)]
        tenant: String,
        #[arg(long)]
        scope: Option<String>,
        #[arg(long, value_enum)]
        signal: Option<SignalArg>,
        #[arg(long)]
        shard: Option<u32>,
    },
    /// List a tenant's currently active legal holds.
    List {
        #[arg(long)]
        tenant: String,
    },
}

#[derive(Debug, Subcommand)]
enum EraseCommand {
    /// Submit an immutable erasure request: a conjunction of exact-match
    /// label/attribute matchers plus an optional event-time window, and an
    /// optional free-text reason. Written `.dreq` with CreateIfAbsent; prints
    /// the assigned request_id. A request id is generated unless `--request-id`
    /// is given (supply it to retry a prior submit idempotently).
    Submit {
        #[arg(long)]
        tenant: String,
        #[arg(long, value_enum)]
        signal: SignalArg,
        /// Exact-match predicate matcher `key=value`, repeatable; the request
        /// matches a record only when every matcher holds (logical AND). At
        /// least one `--matcher` or `--plaintext-matcher` is required.
        #[arg(
            long = "matcher",
            value_name = "KEY=VALUE",
            required_unless_present = "plaintext_matchers"
        )]
        matchers: Vec<String>,
        /// Matcher `key=value` for data written before the key's IPCrypt
        /// rule, repeatable: the value is submitted exactly as written, with
        /// no encryption and no epoch fan-out, and the erasure log stores it
        /// in the clear (a warning naming the keys goes to stderr). The key
        /// must have a rule in `--ipcrypt-config` for `--signal` (metric keys
        /// by their sanitized form), and the command is refused when an
        /// ordinary `--matcher` would be encrypted, since no record holds
        /// both a raw value and a ciphertext.
        #[arg(long = "plaintext-matcher", value_name = "KEY=VALUE")]
        plaintext_matchers: Vec<String>,
        /// Optional inclusive event-time window start (unix ns). Both bounds
        /// zero (the default) means no event-time restriction.
        #[arg(long, default_value_t = 0)]
        window_start_ns: i64,
        /// Optional exclusive event-time window end (unix ns).
        #[arg(long, default_value_t = 0)]
        window_end_ns: i64,
        /// Optional free-text operator reason.
        #[arg(long, default_value = "")]
        reason: String,
        /// Reuse an explicit request id (UUID), to retry a prior submit
        /// idempotently under CreateIfAbsent. Omitted, a random one is
        /// generated. When the IPCrypt policy fans the submit out to several
        /// requests, this is the base id each request's id is derived from.
        #[arg(long)]
        request_id: Option<String>,
        /// IPCrypt policy TOML (ADR-2993), the file ingest ran with. A
        /// matcher whose key has a rule for `--signal` (metric keys matched
        /// by their sanitized form) carries the ciphertext instead of the
        /// address, one request per rule epoch (the current one and each
        /// retired one); several encrypted matchers submit one request per
        /// combination of epochs, at most 16. The matcher key is submitted as
        /// written. Every submit, with or without this flag, first compares
        /// the policy's fingerprint with the bucket's `sys/ipcrypt/policy`
        /// marker and refuses on a mismatch or when the marker cannot be
        /// read.
        #[arg(long, value_name = "TOML")]
        ipcrypt_config: Option<std::path::PathBuf>,
    },
    /// Report an erasure request's state: pending (a `.dreq`, no `.done`),
    /// completed (a `.done`, with per-bucket dropped counts and any deferral
    /// cause), or unknown. Omit `--request-id` to list every request for the
    /// (tenant, signal).
    ///
    /// After the request lines, in both forms, one legal-hold notice prints
    /// when an active hold keeps catalog objects of the tenant and signal that
    /// the current catalog HEAD does not name, giving their count.
    Status {
        #[arg(long)]
        tenant: String,
        #[arg(long, value_enum)]
        signal: SignalArg,
        #[arg(long)]
        request_id: Option<String>,
    },
    /// Report what the catalog HEAD and the served set establish today for
    /// one erasure request, reading object storage only (ADR-5060 decision
    /// 5.4). Three checks, each with its own verdict: the request (its
    /// `.dreq` and `.done`); the served set (no served
    /// object is one the request's rewrites superseded, and every served
    /// object is a rewrite output that applied the request, ingested after
    /// the request, or outside its event window); and HEAD (no snapshot entry
    /// names an object the request's rewrites superseded). Anything with no
    /// evidence either way is unknown, with the reason; it is never reported
    /// verified.
    ///
    /// A rewrite applied the request when its record's drops name the request
    /// id; the record holds no matchers. An object was ingested after the
    /// request when its writer-pinned ingest hour opened after the
    /// acknowledgement plus the compactor's default clock-skew allowance.
    ///
    /// The request's rewrites are found only in the buckets the completion
    /// names. A completion an older server wrote may name none; then the HEAD
    /// check, and the served-set check when it serves any object, carry an
    /// unknown finding and the run is never verified. A named bucket that
    /// could not be listed, whose listed rewrite records could not be read,
    /// do not decode or include none that applied the request, or whose gone
    /// records cannot be placed at the old end of the applying rewrites'
    /// chains, leaves what was superseded
    /// there unknown: the HEAD check carries an unknown finding for it
    /// whether HEAD exists or not, and the served-set check one when it
    /// serves an object there. A HEAD entry or served object in such a
    /// bucket, or in a bucket the completion does not name, is cleared only
    /// when its hour opened after the request or its event range lies outside
    /// the request's window. A record the superseded-input sweep deleted at
    /// the old end of an applying rewrite's chain, the normal state after the
    /// protection horizon, still verifies: that bucket gets no finding of its
    /// own, and a HEAD entry or served object there also clears when its
    /// chain reaches a rewrite that applied the request. A read that fails
    /// other than not-found is not taken for such a deletion. The report
    /// gives the number of buckets the completion names.
    ///
    /// Verified means the served set and HEAD agree with the completion. It
    /// does not mean the bucket is clean: superseded inputs stay until the
    /// superseded-input sweep deletes them (longer under a legal hold), and
    /// noncurrent object versions remain. Backups and copied or restored
    /// buckets are outside it, and HEAD's postings and other index or
    /// statistics objects are not checked.
    ///
    /// Exit codes: 0 verified; 3 unknown (no check failed, at least one has
    /// no evidence); 4 failed (an object the completion's rewrites
    /// superseded is still served or named by HEAD); 5 pending (a `.dreq`
    /// and no `.done`; the other checks do not run); 6 could-not-read (a
    /// store read failed and no check failed); 2 for an argument error; 1 for
    /// any other error before a check runs, such as an invalid request id.
    Verify {
        #[arg(long)]
        tenant: String,
        #[arg(long, value_enum)]
        signal: SignalArg,
        #[arg(long)]
        request_id: String,
        /// The tenant's shard count for the served-set resolve. Omitted, it is
        /// the provisioning record's current ceiling; when both are present
        /// they must agree. A count below a shard HEAD or the completion
        /// names makes the served-set check unknown.
        #[arg(long)]
        shards: Option<u32>,
        /// Print the report as one JSON document with the same fields.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
enum IpcryptCommand {
    /// Encrypt addresses under a tenant's key for one variant and epoch,
    /// printing one result per line. A value that is not an address prints
    /// unchanged, with a note on stderr.
    Encrypt {
        #[arg(long)]
        tenant: String,
        #[arg(long, value_enum)]
        variant: ravel_cli::ipcrypt::VariantArg,
        #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..))]
        epoch: u32,
        /// The addresses, bare or in their `ip:port` forms.
        #[arg(required = true)]
        values: Vec<String>,
    },
    /// Decrypt ciphertext renderings back to addresses under a tenant's key
    /// for one variant and epoch, printing one result per line. A value that
    /// is not an address rendering prints unchanged, with a note on stderr.
    Decrypt {
        #[arg(long)]
        tenant: String,
        #[arg(long, value_enum)]
        variant: ravel_cli::ipcrypt::VariantArg,
        #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..))]
        epoch: u32,
        #[arg(required = true)]
        values: Vec<String>,
    },
    /// Make the bucket's `sys/ipcrypt/policy` marker carry this policy's
    /// fingerprint: replace it with a CAS on the version just read, or create
    /// it when absent. A marker replaced between the read and the write
    /// fails the CAS and nothing is written. Restart every ingesting process
    /// with the new file afterwards.
    SetPolicy {
        #[arg(long, value_name = "TOML")]
        ipcrypt_config: std::path::PathBuf,
    },
}

#[derive(Debug, Subcommand)]
enum IdemCommand {
    /// Fetch and decode an idempotency marker by its exact object key
    /// (`t/<tenant_hash>/<signal>/idem/<keyhash32>.<ingest_hour>.idm`).
    Inspect {
        /// Object store key of the marker.
        key: String,
    },
}

/// Names one agent: the id `agents list` prints, or `--kind` and `--key`.
#[derive(Debug, clap::Args)]
struct AgentArg {
    /// The agent id (32 hex characters), as `agents list` prints it.
    #[arg(conflicts_with_all = ["kind", "key"], required_unless_present_all = ["kind", "key"])]
    agent: Option<String>,
    /// The agent's kind; with `--key`, instead of the id.
    #[arg(long, requires = "key")]
    kind: Option<String>,
    /// The agent's key; with `--kind`, instead of the id.
    #[arg(long, requires = "kind")]
    key: Option<String>,
}

impl AgentArg {
    fn selector(self) -> anyhow::Result<ravel_cli::agents::AgentSelector> {
        Ok(ravel_cli::agents::AgentSelector::from_flags(
            self.agent, self.kind, self.key,
        )?)
    }
}

#[derive(Debug, Subcommand)]
enum AgentsCommand {
    /// Start a development server on the compose RustFS store: bring RustFS
    /// up when the bucket does not answer, wait for the `createbucket`
    /// service, run `store qualify`, then start `ravel-server --agents` on
    /// loopback with a fresh token holding the agents, agents_worker and
    /// agents_admin capabilities for tenant `dev`, and print it. Refuses the
    /// memory store, an omitted `--store` included, before starting anything.
    Dev {
        /// The compose file that defines the `rustfs` and `createbucket`
        /// services.
        #[arg(long, value_name = "FILE", default_value = ravel_cli::agents::DEV_COMPOSE_FILE)]
        compose_file: std::path::PathBuf,
        /// The `ravel-server` binary to start; it must be built with the
        /// `agents` feature.
        #[arg(
            long,
            value_name = "PATH",
            env = "RAVEL_SERVER_BIN",
            default_value = "ravel-server"
        )]
        server_bin: std::path::PathBuf,
        /// HTTP listener for the server; refused unless loopback.
        #[arg(long, value_name = "ADDR", default_value = "127.0.0.1:4318")]
        listen: std::net::SocketAddr,
        /// OTLP gRPC listener for the server; refused unless loopback.
        #[arg(long, value_name = "ADDR", default_value = "127.0.0.1:4317")]
        listen_grpc: std::net::SocketAddr,
        /// Print the ready line as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Write a TypeScript starter project into DIR by running the SDK's
    /// generator with node: one agent, a local tool fixture, generated client
    /// types and tests that need no API key. Refuses a DIR that exists and is
    /// not empty before running anything.
    Scaffold {
        /// Directory to create or fill; passed to the generator as given.
        dir: std::path::PathBuf,
        /// The generator script to run.
        #[arg(
            long,
            value_name = "FILE",
            env = "RAVEL_SCAFFOLD_BIN",
            default_value = ravel_cli::agents::SCAFFOLD_BIN
        )]
        scaffold_bin: std::path::PathBuf,
        /// The node binary that runs the generator (node 22).
        #[arg(long, value_name = "PATH", env = "RAVEL_NODE", default_value = "node")]
        node: std::path::PathBuf,
        /// Print the directory and the generator's output as JSON.
        #[arg(long)]
        json: bool,
    },
    /// List the tenant's agents from the bucket's agent directory, one
    /// bounded page at a time.
    List {
        /// Tenant id (hashed under the bucket's pinned scheme).
        #[arg(long)]
        tenant: String,
        /// Most agents to print; above 1000 is refused.
        #[arg(long, default_value_t = ravel_cli::agents::LIST_LIMIT_DEFAULT)]
        limit: usize,
        /// The `next_cursor` a previous page printed.
        #[arg(long)]
        cursor: Option<String>,
        /// Print the page as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Print an agent's HEAD from the bucket: state version, state, active
    /// turn, mailbox depth and timers. Needs no server.
    Inspect {
        /// Tenant id (hashed under the bucket's pinned scheme).
        #[arg(long)]
        tenant: String,
        #[command(flatten)]
        agent: AgentArg,
        /// Print the `state` route's body plus the HEAD fields as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Print an operation's status from its agent's HEAD in the bucket.
    Operation {
        /// Tenant id (hashed under the bucket's pinned scheme).
        #[arg(long)]
        tenant: String,
        /// The operation handle `send` or `call` returned.
        handle: String,
        /// Print the `operation` route's body as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Print one page of an agent's events from the bucket, after a cursor.
    Events {
        /// Tenant id (hashed under the bucket's pinned scheme).
        #[arg(long)]
        tenant: String,
        #[command(flatten)]
        agent: AgentArg,
        /// The `next_cursor` a previous page printed; omitted reads from the
        /// first event.
        #[arg(long)]
        cursor: Option<String>,
        /// Most events to print; above 1000 is refused.
        #[arg(long, default_value_t = 100)]
        limit: u32,
        /// Print the `events` route's body as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Print every effect an agent's HEAD journals, from the bucket.
    Effects {
        /// Tenant id (hashed under the bucket's pinned scheme).
        #[arg(long)]
        tenant: String,
        #[command(flatten)]
        agent: AgentArg,
        /// Print the `effects` route's body as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Settle an effect in doubt through the server: attach the result the
    /// operator confirmed, or authorize one more attempt. Needs a token
    /// with the agents_admin capability.
    Reconcile {
        /// The effect handle, as `agents effects` or `agents operation`
        /// prints it.
        effect: String,
        /// The attempt the decision is about.
        #[arg(long)]
        attempt: u32,
        /// The confirmed result, as JSON.
        #[arg(
            long,
            value_name = "JSON",
            conflicts_with = "authorize_attempt",
            required_unless_present = "authorize_attempt"
        )]
        attach_result: Option<String>,
        /// Authorize the next attempt instead.
        #[arg(long)]
        authorize_attempt: bool,
        /// The server's HTTP root.
        #[arg(long, default_value = "http://127.0.0.1:4318")]
        url: String,
        /// Bearer token with agents_admin.
        #[arg(long, env = "RAVEL_AGENTS_TOKEN", hide_env_values = true)]
        token: String,
        /// Print the `reconcile` route's body as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Destroy an agent through the server: tombstone its current
    /// incarnation and print what the tombstone abandoned. Needs a token
    /// with the agents_admin capability.
    Destroy {
        /// The agent's kind.
        #[arg(long)]
        kind: String,
        /// The agent's key.
        #[arg(long)]
        key: String,
        /// Destroy only if this is the current incarnation; otherwise the
        /// server answers agent_gone and nothing is destroyed. Omitted, the
        /// current incarnation is destroyed.
        #[arg(long)]
        incarnation: Option<u64>,
        /// The server's HTTP root.
        #[arg(long, default_value = "http://127.0.0.1:4318")]
        url: String,
        /// Bearer token with agents_admin.
        #[arg(long, env = "RAVEL_AGENTS_TOKEN", hide_env_values = true)]
        token: String,
        /// Print the `destroy` route's body as JSON.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
enum TenancyCommand {
    /// Print the bucket's `sys/tenancy` marker: its scheme and, for a keyed
    /// bucket, the key fingerprint. With `--tenant-hash-key-file`, also
    /// derives that key's fingerprint and reports whether it matches the
    /// marker (the same wrong-key check the server makes at startup, offline).
    Show {
        /// Optional 32-byte deployment key file (64 hex chars or 32 raw
        /// bytes) to verify against the marker's fingerprint.
        #[arg(long, value_name = "PATH")]
        tenant_hash_key_file: Option<std::path::PathBuf>,
    },
    /// Hash a tenant id under the bucket's resolved scheme and print its
    /// object-store prefix (`t/<hash>/`) on stdout and nothing else (issue
    /// #1180): the one entry point for turning a tenant id into the prefix a
    /// bytes-summed total, a lifecycle rule, or an erasure check needs,
    /// instead of scraping it off a failure message. Exits nonzero when the
    /// bucket's marker is `v2-keyed` and the global `--tenant-hash-key-file`
    /// was not given: that flag supplies the key the derivation needs. The
    /// global `--tenant-hash-unkeyed` is not an alternative way to satisfy a
    /// keyed marker: it selects the `v1-unkeyed` derivation, and is itself
    /// rejected against a keyed bucket.
    Resolve {
        /// Tenant id to resolve (hashed under the bucket's pinned scheme).
        tenant: String,
    },
}

#[derive(Debug, Subcommand)]
enum StoreCommand {
    /// Run the conformance suite against the configured backend and, on a
    /// pass, record the outcome at `sys/qualification`.
    Qualify {
        /// List page size to build the store with and declare to the
        /// conformance suite's listing probes. Defaults to the production S3
        /// page size, so a default run proves a real continuation-token
        /// boundary is crossed; must match the store this command builds, so
        /// the cross-page probe judges a real pagination boundary rather than
        /// a mismatched, meaningless one. The upper bound is the number of
        /// objects a run would write: each listing probe puts the page size
        /// plus two scratch objects into the bucket, so a page size beyond a
        /// million is a typo that would fill a bucket, not a page size any
        /// backend serves.
        #[arg(
            long,
            default_value_t = ravel_object_store::s3::LIST_PAGE_SIZE,
            value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..=1_000_000)
        )]
        list_page_size: usize,
    },
    /// Read the bucket's protection configuration and check it against the
    /// deployment's expectations: one line per condition, then a summary. Exits
    /// 0 only when every expected condition passes, 1 when any fails, and 2
    /// when any could not be verified or the bucket's control plane could not
    /// be reached. A usage error (a missing or malformed flag) also exits 2,
    /// before anything is read, and so does a report that could not be written
    /// to stdout (a closed pipe excepted). `object-retention` is not checked
    /// by this command: it is printed as not checked and does not affect the
    /// exit code. Read-only. Under `--store gcs` or `--store azure` it refuses
    /// and exits 2 without a request: GCS bucket protection and Azure
    /// container protection are not checked.
    VerifyProtection {
        /// The noncurrent-version expiration, in days, the lifecycle rule
        /// covering `t/` must carry (`E_v`).
        #[arg(long, value_name = "DAYS")]
        expected_noncurrent_days: u32,
        /// Expect replication: `delete-marker-replication` must pass. Without
        /// it the condition is printed and does not affect the exit code.
        #[arg(long)]
        expect_replication: bool,
    },
    /// Report the bytes and object counts at rest by state, key class, age
    /// and storage class. Read-only: the report is made from listing requests,
    /// and with `--with-deletion-state` from GETs of records too; on a large
    /// bucket those cost money. Building the store sends no request on S3 and
    /// GCS; on Azure it sends Get Account Information, as for any command that
    /// uses the store. States: `current`, `noncurrent`, `held`, `delayed` and
    /// `incomplete_upload`; one the command did not find out is printed as not
    /// available with the reason, and is `null` in JSON. `held` and `delayed`
    /// need `--with-deletion-state`, and `current` then leaves their objects
    /// out. `total` is the bytes and objects of every state row that has a
    /// figure, and of the objects whose state the flag left not known;
    /// `total.complete` in JSON, and `total complete` in the text form, say
    /// whether `noncurrent` or `incomplete_upload` is left out of it. Age is
    /// the time since the
    /// last-modified time, or since the start of an upload, in the bands
    /// [0, 1), [1, 7), [7, 30), [30, 90) and 90 or more days; a time in the
    /// future counts in the first band, and an entry with no time in a row of
    /// its own. Exits non-zero when the rows of a breakdown do not add up to
    /// the total, or when `--with-deletion-state` could not read a record that
    /// decides the state of an object, after printing the report.
    Inventory(ravel_cli::store_inventory::InventoryArgs),
    /// Measure how a second create of an object name fares while the first is
    /// open. Writes to the bucket and costs money: give it an empty bucket of
    /// its own. It refuses to start when the bucket holds a key under `t/` or
    /// `sys/`. Before the first upload it prints, to stderr, the bucket, the
    /// prefix, the arm, the rate and the most it may send. It deletes the
    /// single uploads that were stored as it goes, unless `--keep-objects` is
    /// given, and leaves the objects of the pairs, counted or not, and of the
    /// creates that were dropped or got no 2xx. Ctrl-C ends the run with the
    /// report of what there is. S3 and GCS only. Exit codes: 0, the counts
    /// decide; 1, they do not, which includes shares of the pairs that select
    /// no row, also when a 409 on GCS selects one, shares that are still open
    /// when the run ends, a 412 whose name could not be read, every run of the
    /// forced arm, a run with fewer pairs than were asked for or fewer than
    /// 100, and one that was interrupted; 3, the store broke the contract (two
    /// 2xx for one name, or a 412 with no object), which ends the run at once.
    /// In the late arm 0 means that `--late-count` dropped creates were
    /// followed for the whole 70 minutes, with no failed read that leaves a
    /// landing after 60 s open. An error ends the command with 1 too, with
    /// `Error:` on stderr and no report, and a usage error with 2.
    ProbeCreate(ravel_cli::store_probe::ProbeCreateArgs),
}

#[derive(Debug, Subcommand)]
enum SegmentCommand {
    Inspect {
        /// Local file path or object store key.
        path: String,
    },
}

#[derive(Debug, Subcommand)]
enum InspectCommand {
    /// Decode a column-statistics (`.cstat`) object's envelope and header
    /// (ADR-0850/ADR-0942/ADR-1413), and report whether its declared
    /// `body_uncompressed_len` exceeds the decode ceiling, without ever
    /// decompressing the body.
    Cstat {
        /// Local file path or object store key.
        key: String,
    },
    /// Verify per-part key-index leaves (`.kidx`, ADR-2707 decision 4):
    /// decode every bucket frame and print every header field (the entry
    /// kind among them), the bucket-size distribution and, with
    /// `--entries`, every entry or, for a posting leaf, every posting. Several
    /// keys must be the slices of one (part, field): same identity, same
    /// uncovered entries, tiling the key space. A leaf or set that fails any
    /// check exits non-zero with the typed error and prints no report.
    Kidx {
        /// Local file paths or object store keys.
        #[arg(required = true)]
        keys: Vec<String>,
        /// Also print every entry: its bucket, key8, entry ordinal and
        /// block list; for a posting leaf, its bucket, key8 and values.
        #[arg(long)]
        entries: bool,
    },
    /// Read a count-index object (`.cidx`, ADR-5255) through the ranged
    /// reader path: one tail read, then the range the parse asks for. Prints
    /// the container version, kind and grammar version, the binding header,
    /// the OBJECTS list, META, the term count and every ranged read issued.
    /// For a store key, the key is rebuilt from the header's tenant,
    /// signal, shard, hour and input_set_hash and compared with the key
    /// given, segment by segment; with `--verify` the blake3 segment too,
    /// against the blake3 of the bytes read. A mismatch exits 3 naming the
    /// segment. A local file has no key: its binding is not checked against
    /// one, and the report says so. Exit codes: 0 done; 1 an I/O, store or
    /// other error; 2 a usage error; 3 corrupt (a crc32c or grammar check
    /// failed, or the header's binding differs from the key; typed reason
    /// printed); 4 incompatible (a container version, kind, grammar version,
    /// binding kind, column, token class or tokenizer this build does not
    /// read); 5 the whole object's blake3 differs from `--expect-blake3`.
    /// With `--json`, a failure with no report prints `{"error",
    /// "exit_code"}` instead.
    Cidx {
        /// Local file path or object store key.
        key: String,
        /// Fold this word with the tokenizer, as `has_word` folds its
        /// argument (lowercased, cut to 64 bytes), look the folded term up,
        /// and print its df, rows_total and per-block row counts, or "no
        /// entry for" the folded term. A word that folds to no token or to
        /// more than one is a usage error.
        #[arg(long, value_name = "WORD")]
        term: Option<String>,
        /// Print the N terms with the highest df, ties by term bytes, with
        /// df and rows_total. Reads the whole DICT section.
        #[arg(long, value_name = "N", value_parser = clap::value_parser!(u64).range(1..))]
        top: Option<u64>,
        /// Read the rest of the object, report every section crc32c and run
        /// every whole-object check (each DICT block and payload).
        #[arg(long)]
        verify: bool,
        /// With `--verify`, the whole object's expected blake3 (64 hex
        /// digits), as a reference carries it.
        #[arg(long, value_name = "HEX", requires = "verify", value_parser = ravel_cli::cidx::parse_blake3)]
        expect_blake3: Option<[u8; 32]>,
        /// Print the report as one JSON object.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
enum RlogCommand {
    Inspect {
        /// Local file path or object store key.
        path: String,
    },
    /// Attribute every stored byte of RLOG objects to section, column and
    /// encoding. Reads each object's trailer, footer, FIELD_DIR and PAGE_DIR
    /// by range, never its page bodies.
    Footprint {
        /// Measure every logs data object the catalog resolves for this
        /// tenant over all time (live L0 flush and L1 compacted segments).
        #[arg(long, conflicts_with = "objects", required_unless_present = "objects")]
        tenant: Option<String>,
        /// Shard count for the `--tenant` catalog resolve.
        #[arg(long, default_value_t = 4, requires = "tenant")]
        shards: u32,
        /// Print the report as one JSON document.
        #[arg(long)]
        json: bool,
        /// Local file paths or object store keys to measure.
        objects: Vec<String>,
    },
}

#[derive(Debug, Subcommand)]
enum RspanCommand {
    Inspect {
        /// Local file path or object store key.
        path: String,
    },
}

#[derive(Debug, Subcommand)]
enum CommitCommand {
    Decode {
        /// Local file path or object store key.
        key: String,
    },
    /// Decode and print a CompactionRecord (proto).
    DecodeCompaction {
        /// Local file path or object store key.
        key: String,
    },
    /// Decode and print a RetentionTombstone (proto).
    DecodeTombstone {
        /// Local file path or object store key.
        key: String,
    },
    /// Reconstruct lost L0 commit records for one shard from the record-less
    /// data objects' own footers (ADR-0058 decision 2). Scoped to
    /// a single (tenant, signal, shard) to bound blast radius. Writes
    /// CreateIfAbsent only, never overwrites or deletes an existing record;
    /// exits nonzero if any candidate failed.
    Reconstruct {
        #[arg(long)]
        tenant: String,
        #[arg(long, value_enum)]
        signal: SignalArg,
        #[arg(long)]
        shard: u32,
    },
}

/// The two-level RLOG merge's scratch flags (ADR-3853), taken by
/// `maintain compact-bucket` and `maintain compact-tenant`.
#[derive(Debug, Clone, Default, clap::Args)]
struct ScratchArgs {
    /// The local directory the two-level RLOG merge (ADR-3853) writes its
    /// level-1 runs under. It is a cache: each unit's runs go in their own
    /// subdirectory, wiped when the unit ends, and nothing durable is read
    /// from it. The first two-level merge locks `ravel-scratch.lock` in it for
    /// the life of the process and removes the unit subdirectories a dead
    /// process left; other files there are kept and count against
    /// --scratch-max-bytes. Each process needs its own directory: one another
    /// process holds is refused as ScratchLocked. Size it at about 1.3 times
    /// the input bytes of the largest bucket it merges: a unit is admitted
    /// only when that much is free, and is otherwise refused as
    /// ScratchHeadroom. compact-tenant merges --bucket-concurrency buckets
    /// through the one directory at once, so size it there at about 1.3 times
    /// the summed input bytes of that many of the largest buckets. Omitted, a bucket whose cursor merge would decode more
    /// than 16 rows per input record is refused as GeometryUnsupported.
    #[arg(long, value_name = "PATH")]
    scratch_dir: Option<std::path::PathBuf>,
    /// A cap on the bytes --scratch-dir may hold, for a directory on a volume
    /// larger than its share. A two-level unit is admitted against the smaller
    /// of the volume's free bytes and this cap less the bytes already under
    /// the directory. A running unit whose next run write would take the
    /// directory past the cap stops before that write and is refused as
    /// ScratchHeadroom. Omitted, the volume's free bytes alone decide. Zero,
    /// or a value without --scratch-dir, is refused before any store call.
    #[arg(long, value_name = "BYTES")]
    scratch_max_bytes: Option<u64>,
    /// The level-1 worker count of a two-level RLOG merge (ADR-3853 D4): how
    /// many level-1 groups of one bucket merge at once, each under its share
    /// of the unit's memory ceiling. Omitted, it is derived per bucket, jointly
    /// with --level2-workers, from the bucket's share of the usable cores
    /// (ADR-3853 D5 amendment). compact-bucket's share is all usable cores;
    /// compact-tenant's is the usable cores divided by --bucket-concurrency,
    /// at least 1. Zero, or a value without --scratch-dir,
    /// is refused before any store call.
    #[arg(long = "level1-workers", value_name = "N")]
    level1_workers: Option<usize>,
    /// The level-2 worker count of a two-level RLOG merge (ADR-3853 D5): how
    /// many of one bucket's level-2 ranges merge at once, each under its share
    /// of the unit's memory ceiling. Omitted, it is derived jointly with the
    /// level-1 count from the same core share. Never more workers run than
    /// the bucket has ranges, and a count whose level-2 read side does not fit
    /// the ceiling is refused. Zero, or a value without --scratch-dir, is
    /// refused before any store call.
    #[arg(long = "level2-workers", value_name = "N")]
    level2_workers: Option<usize>,
    /// The records per block a level-1 run is written at (ADR-3853 D2), 1,024
    /// by default. It changes the runs' blocks, and so what level 2 reads and
    /// holds per run. Zero, or a value without --scratch-dir, is
    /// refused before any store call.
    #[arg(long = "run-block-records", value_name = "N")]
    run_block_records: Option<usize>,
    /// Part-split setting for tests and benchmarks: the record quantum the
    /// published RLOG parts are cut into ranges at (ADR-3853 D5), 2,500,000
    /// by default. It changes where parts are cut and which part indexes they
    /// take, on the single-level and two-level routes alike. Zero is refused
    /// before any store call.
    #[arg(long = "range-records", value_name = "N", hide = true)]
    range_records: Option<u64>,
}

impl ScratchArgs {
    /// The validated options, refused with a typed error before any store
    /// call.
    fn options(&self) -> Result<maintain::ScratchOptions, maintain::CompactorKnobError> {
        let options = maintain::ScratchOptions {
            scratch_dir: self.scratch_dir.clone(),
            scratch_max_bytes: self.scratch_max_bytes,
            level1_workers: self.level1_workers,
            level2_workers: self.level2_workers,
            run_block_records: self.run_block_records,
            range_records: self.range_records,
            merge_resident_ceiling_bytes: None,
            merge_cursor_budget_bytes: None,
            geometry_floor_decoded_rows: None,
            declared_stat_aggregates: maintain::DeclaredStatAggregates::default(),
        };
        options.validate()?;
        Ok(options)
    }
}

#[derive(Debug, Subcommand)]
enum CompatCommand {
    /// Adopt the store at the baseline (ADR-4233 decision 1): run the census
    /// over every tenant and signal and, only on a clean result, create
    /// `sys/compat`. Refuses an unkeyed store, any object outside the baseline
    /// read set, and a store whose `sys/compat` already differs.
    Init {
        /// The baseline release the store is adopted at; v0.34.0, the
        /// baseline release, by default.
        #[arg(long, default_value_t = 0)]
        baseline_major: u32,
        #[arg(long, default_value_t = 34)]
        baseline_minor: u32,
        /// `P`, the longest a publish may run, recorded in `sys/compat` and
        /// only ever raised later (ADR-4233 decision 7). A humantime duration.
        #[arg(long, value_parser = ravel_cli::parse_max_flush_lifetime_ns, default_value = "1h")]
        max_publish_lifetime: i64,
        /// Emit the report as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Activate a family's next write version (ADR-4233 decision 3), CASing the
    /// active version and the store-wide epoch up and fencing every provisioned
    /// bucket. The irreversible step is the first activation of a version some
    /// deployed binary cannot read, not the binary install.
    ///
    /// REFUSES unless both attestations are given; each is recorded in the
    /// family entry's `activated_by`.
    ///
    /// --pre-baseline-processes-terminated: ADR-4233 decision 4 rests the
    /// guarantee for pre-baseline (v0.33.x) processes on terminating every one
    /// before the first activation above the baseline. RESIDUAL even with the
    /// flag: a pre-baseline maintain process that outlives the rollout still
    /// deletes alert history and audit objects by age with no version hold,
    /// and no fence and no late-write pass detects that deletion, so
    /// terminating every pre-baseline process is the only control over it.
    ///
    /// --writer-roles-can-read-compat: every writer role can read `sys/compat`,
    /// an IAM grant that must hold at every activation. RESIDUAL: the CLI
    /// cannot check the grant, and a writer role not granted read on
    /// `sys/compat` keeps writing the baseline version to unprovisioned paths
    /// and to buckets it first touches after the activation.
    Activate {
        /// The family to activate: rseg, rlog, rspan, a catalog family, a
        /// record family, didx, or rollup. Do not activate catalog-head at 3
        /// or rollup at 1 on this build: nothing in it uses them, and neither
        /// can be undone.
        #[arg(long)]
        family: String,
        /// The version to activate, exactly one above the current active one.
        #[arg(long)]
        version: u32,
        /// Attest that every pre-baseline (v0.33.x) process is terminated
        /// (ADR-4233 decision 4). Required; recorded in `activated_by`.
        #[arg(long)]
        pre_baseline_processes_terminated: bool,
        /// Attest that every writer role can read `sys/compat`, an IAM grant
        /// that must hold at every activation. Required; recorded in
        /// `activated_by`. Residual: a role not granted it keeps writing the
        /// baseline version to unprovisioned paths and to buckets it first
        /// touches after the activation.
        #[arg(long)]
        writer_roles_can_read_compat: bool,
        /// The operator identity recorded in `activated_by`.
        #[arg(long, default_value = "operator")]
        activated_by: String,
        /// A tenant hash named by the alert rules file whose lease is parked on
        /// an rlog activation even before it holds an alert key. Repeatable.
        #[arg(long = "alert-rule-tenant")]
        alert_rule_tenant: Vec<String>,
        /// The deployment's clock skew allowance. A humantime duration.
        #[arg(long, value_parser = ravel_cli::parse_max_flush_lifetime_ns, default_value = "1m")]
        clock_skew_allowance: i64,
        /// Emit the report as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Certify a class-A family's reader retirement (ADR-4233 decision 7):
    /// after the time gate and a strict census with trailer checks, write the
    /// certificate a reader-retiring release accepts. Refuses before the time
    /// precondition, reports a contradiction or a held member, and resumes a
    /// budget-stopped run from its cursor.
    Certify {
        /// A class-A family: rseg, rlog or rspan.
        #[arg(long)]
        family: String,
        /// The version to certify; every member must be at or above it.
        #[arg(long)]
        version: u32,
        /// Cap the (tenant, signal, shard) units one run covers; the run
        /// resumes from its cursor. Unset is no cap.
        #[arg(long)]
        budget_records: Option<usize>,
        /// `max_flush_lifetime` for the G_pre bound, a humantime duration.
        #[arg(long, value_parser = ravel_cli::parse_max_flush_lifetime_ns, default_value = "1h")]
        max_flush_lifetime: i64,
        /// The store request timeout `T_req`, a humantime duration.
        #[arg(long, value_parser = ravel_cli::parse_max_flush_lifetime_ns, default_value = "30s")]
        t_req: i64,
        /// The deployment's clock skew allowance, a humantime duration.
        #[arg(long, value_parser = ravel_cli::parse_max_flush_lifetime_ns, default_value = "1m")]
        clock_skew_allowance: i64,
        /// Emit the report as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Run the late-write pass and report the contract state (ADR-4233
    /// decision 7): for each class-A family with a certificate, GET the records
    /// landed since the watermark and set `contradicted` on a late write, then
    /// print every family's active version, epoch, fence-complete time,
    /// certificate, contradicted flag and watermark.
    Verify {
        /// Limit the late-write pass to one class-A family; any other family
        /// is refused. Unset, it runs for every class-A family that carries a
        /// certificate.
        #[arg(long)]
        family: Option<String>,
        /// The deployment's clock skew allowance, a humantime duration.
        #[arg(long, value_parser = ravel_cli::parse_max_flush_lifetime_ns, default_value = "1m")]
        clock_skew_allowance: i64,
        /// Emit the report as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Print the contract state from `sys/compat` without running a pass: every
    /// family's active version, epoch, fence-complete time, certificate,
    /// contradicted flag and watermark.
    Status {
        /// Emit the report as JSON.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
enum ClusterCommand {
    /// Report the maintain and query workers, the gateway processes, who owns
    /// which unit, and the compaction claims, read from the bucket with no
    /// server running.
    ///
    /// Issues LIST and GET requests only. Refuses to run without `--store`.
    /// Liveness is judged against this host's clock.
    ///
    /// Gateway process records are verified with the deployment key of the
    /// top-level `--tenant-hash-key-file`, given before the subcommand. Without
    /// it those records are shown as unverified.
    ///
    /// Exit codes: 0 when every section that was attempted was read, 3 when
    /// the report was printed and at least one section is `unavailable` with
    /// `store_error` or `ownership` lists `unread_signals`, 1 for any other
    /// error, 2 for a usage error.
    Status {
        /// Emit the report as JSON, in the shape of the server's `GET
        /// /api/v1/admin/cluster`.
        #[arg(long)]
        json: bool,
        /// Also report which worker owns each metrics, logs and spans shard of
        /// this tenant, and name the tenant's claims. Without it `ownership`
        /// is `unavailable` with `needs_tenant`.
        #[arg(long)]
        tenant: Option<String>,
        /// Name `--tenant`'s claims on this many ingest hours, counting back
        /// from the current one. A claim on an older hour is shown as
        /// `unidentified`.
        #[arg(long, value_name = "N", default_value_t = ravel_cli::cluster::DEFAULT_CLAIM_HOURS)]
        claim_hours: u32,
        /// The servers' `--maintain-key-file`, to verify maintain worker
        /// records with. Without it those records are shown as unverified.
        #[arg(long, value_name = "PATH")]
        maintain_key_file: Option<std::path::PathBuf>,
        /// The servers' `--fragment-key-file`, to verify query worker records
        /// with. Without it those records are shown as unverified.
        #[arg(long, value_name = "PATH")]
        fragment_key_file: Option<std::path::PathBuf>,
        /// The most LIST pages of the claims prefix to read. The report says
        /// so when it stopped there.
        #[arg(
            long,
            value_name = "N",
            default_value_t = ravel_cli::cluster::DEFAULT_MAX_CLAIM_PAGES
        )]
        max_claim_pages: usize,
        /// The most claims to read, one GET each. The report counts the
        /// recent claims it left unread.
        #[arg(
            long,
            value_name = "N",
            default_value_t = ravel_cli::cluster::DEFAULT_MAX_CLAIM_GETS
        )]
        max_claim_gets: usize,
    },
}

#[derive(Debug, Subcommand)]
enum MaintainCommand {
    /// Run one compaction pass over a single sealed bucket. A bucket with at
    /// least 64 MiB of input is first claimed (ADR-1029); if another process
    /// holds its claim, it is reported as ClaimSkipped with the holder and not
    /// merged.
    CompactBucket {
        #[arg(long)]
        tenant: String,
        #[arg(long, value_enum)]
        signal: SignalArg,
        #[arg(long)]
        shard: u32,
        #[arg(long)]
        hour: u32,
        /// Compute the plan and report it, but write no L1 segments or record.
        /// Takes no compaction claim.
        #[arg(long)]
        dry_run: bool,
        /// Take no compaction claim, for repair work when a claim is in the
        /// way. Safe between two compactions, because the compaction record's
        /// create-if-absent still decides which output is published, though
        /// the merge may duplicate one another maintainer is running. Against
        /// an erasure rewrite of the same bucket only the pre-publish re-list
        /// then fences the publish, which leaves a short window between the
        /// re-list and the record PUT.
        #[arg(long)]
        no_claim: bool,
        /// Whether a plan leaves out the commit records the store stamped at
        /// or after the bucket's late-commit cutoff (its hour's end plus the
        /// seal margin, ADR-4561), and waits for the store's clock to pass
        /// that cutoff plus 60 s. `on`, the default, makes every plan of a
        /// bucket name the same inputs. `off` plans from every listed commit
        /// record once the bucket seals: for a bucket whose commit records were
        /// all written after it sealed, such as one `commit reconstruct`
        /// rebuilt, which `on` leaves uncompacted. `on` refuses a
        /// `--max-flush-lifetime` other than the default: the cutoff is derived
        /// from it, and every maintainer of a store must use the same one.
        #[arg(long, value_enum, default_value_t = maintain::LateCommitFenceArg::On)]
        late_commit_fence: maintain::LateCommitFenceArg,
        /// Override the compactor's `max_flush_lifetime` (humantime duration,
        /// e.g. `30m`, `0s`; the same grammar and unit as ravel-server's
        /// `--gc-max-flush-lifetime`). A bucket seals only at its hour's end
        /// plus this plus the clock-skew allowance, so lowering it seals
        /// buckets sooner. UNSAFE below the ingest path's real flush lifetime:
        /// a bucket a writer is still flushing into can then be sealed and
        /// compacted, and that writer's later-published object is missed by the
        /// compaction. The default is the safe 1h; use this only for a tenant
        /// known quiescent, such as one whose bulk load has finished. A value
        /// other than 1h needs `--late-commit-fence off`.
        #[arg(long, value_name = "DURATION",
              value_parser = parse_max_flush_lifetime_ns)]
        max_flush_lifetime: Option<i64>,
        /// The decoded record-heap size at which a merge closes an in-progress
        /// L1 segment (a split target, not a peak-memory bound: a span merge
        /// can overshoot it by a whole trace). Applies to log and span merges.
        /// Refused at 0. Unset, the log target is derived from the host's
        /// memory (MemTotal capped by a cgroup memory limit) less an overhead
        /// reserve (2 GiB from 8 GiB of memory up, below it a quarter of that memory
        /// but at least 256 MiB) and the 20 GiB merge cursor budget, divided by 8,
        /// capped at the part size the claim lease supports (1500 MiB at the
        /// default 300 s lease) and at 8 GiB, with a 256 MiB floor applied
        /// last; 256 MiB when the host memory cannot be read. A derived value
        /// also becomes the log stored-size cap unless --max-l1-part-bytes is
        /// given, so log parts close on this target. The span target, unset, is
        /// 256 MiB. Part boundaries depend on it, so two runs over one bucket
        /// cut the same parts only at the same value.
        #[arg(long, value_name = "BYTES")]
        l1_part_memory_target_bytes: Option<u64>,
        /// Bound the encoded/on-object bytes a log or metrics merge writes
        /// before it closes an L1 segment (the stored-size target). A log
        /// segment closes on whichever of this and the log memory target is
        /// reached first; a metrics segment closes on this, and also before
        /// a series would take it over the flagged provenance samples or runs
        /// the reader decodes in one part, and never reads the memory target;
        /// span merges do not read this. Refused at 0.
        /// Setting it sets the log and metrics caps together. Unset, the
        /// metrics cap is 256 MiB and the log cap follows the derived log
        /// memory target; an explicit --l1-part-memory-target-bytes above
        /// 256 MiB leaves the log cap at 256 MiB, so the log merge then runs
        /// exact-encode probes and can close a part on stored size.
        #[arg(long, value_name = "BYTES")]
        max_l1_part_bytes: Option<u64>,
        /// The zstd level an RLOG compaction writes its L1 segments at. Higher
        /// levels store smaller segments for more compaction CPU; reads decode
        /// any level the same way. Refused outside 1..=22. Default 3 (the
        /// compactor default).
        #[arg(long, value_name = "LEVEL")]
        compaction_zstd_level: Option<i32>,
        /// Withhold the declared-column stamp's sum and zero count (fields 6
        /// to 8, ADR-4628 decision 8) from the logs compaction parts this run
        /// writes. The min, max and null count are still written. On an
        /// unfolded catalog, SUM, AVG and a `<> 0` count where 0 lies inside
        /// a part's min and max then scan those parts; on a folded one the
        /// `.cstat` statistics can still answer them.
        /// A setting of this run, not persisted: a later compaction of the
        /// same rows by a process that does not withhold writes the fields
        /// again, so every process that writes stamps must set it. Fields
        /// already written stay, and a record under an Object Lock keeps them
        /// until its retain-until (ADR-4628 question 6b). A logs run's report
        /// has a `declared_stat_aggregates:` line saying which it wrote; a
        /// metrics or spans run writes no stamp and warns on stderr that it
        /// ignores the flag.
        #[arg(long = "no-declared-stat-aggregates", action = clap::ArgAction::SetFalse)]
        emit_declared_stat_aggregates: bool,
        #[command(flatten)]
        scratch: ScratchArgs,
        #[command(flatten)]
        tenant_kms: store::TenantKmsArgs,
    },
    /// Compact every sealed bucket of a whole tenant signal: walk each shard's
    /// ingest hours and run the same per-bucket compaction `compact-bucket`
    /// runs, so an operator no longer has to guess the hour numbers or write a
    /// per-(shard, hour) shell loop. Each bucket with at least 64 MiB of input
    /// is claimed before its merge (ADR-1029); a bucket another process holds
    /// the claim on is reported as ClaimSkipped with the holder, counted in
    /// claim_skipped, and not merged.
    CompactTenant {
        #[arg(long)]
        tenant: String,
        #[arg(long, value_enum)]
        signal: SignalArg,
        /// Shard count to walk (shards `0..N`). Omitted, it is read from the
        /// tenant's durable shard-count provisioning record; given together
        /// with a record, the two must agree. With neither flag nor record the
        /// command errors, naming the tenant.
        #[arg(long)]
        shards: Option<u32>,
        /// First ingest-hour bucket to consider, inclusive. Omitted, it is 0,
        /// so each shard's walk starts at its oldest present hour.
        #[arg(long)]
        from_hour: Option<u32>,
        /// Last ingest-hour bucket to consider, inclusive. Omitted, it is the
        /// current hour.
        #[arg(long)]
        to_hour: Option<u32>,
        /// Compute each bucket's plan and report it, but write no L1 segments or
        /// records. Takes no compaction claims.
        #[arg(long)]
        dry_run: bool,
        /// Take no compaction claims, for repair work when a claim is in the
        /// way. Safe between two compactions, because each compaction record's
        /// create-if-absent still decides which output is published, though a
        /// merge may duplicate one another maintainer is running. Against an
        /// erasure rewrite of the same bucket only the pre-publish re-list then
        /// fences each publish, which leaves a short window between the
        /// re-list and the record PUT.
        #[arg(long)]
        no_claim: bool,
        /// Whether a plan leaves out the commit records the store stamped at
        /// or after the bucket's late-commit cutoff (its hour's end plus the
        /// seal margin, ADR-4561), and waits for the store's clock to pass
        /// that cutoff plus 60 s. `on`, the default, makes every plan of a
        /// bucket name the same inputs. `off` plans from every listed commit
        /// record once the bucket seals: for a bucket whose commit records were
        /// all written after it sealed, such as one `commit reconstruct`
        /// rebuilt, which `on` leaves uncompacted. `on` refuses a
        /// `--max-flush-lifetime` other than the default: the cutoff is derived
        /// from it, and every maintainer of a store must use the same one.
        #[arg(long, value_enum, default_value_t = maintain::LateCommitFenceArg::On)]
        late_commit_fence: maintain::LateCommitFenceArg,
        /// Override the compactor's `max_flush_lifetime` (humantime duration,
        /// e.g. `30m`, `0s`; the same grammar and unit as ravel-server's
        /// `--gc-max-flush-lifetime`). A bucket seals only at its hour's end
        /// plus this plus the clock-skew allowance, so lowering it seals
        /// buckets sooner. UNSAFE below the ingest path's real flush lifetime:
        /// a bucket a writer is still flushing into can then be sealed and
        /// compacted, and that writer's later-published object is missed by the
        /// compaction. The default is the safe 1h; use this only for a tenant
        /// known quiescent, such as one whose bulk load has finished. A value
        /// other than 1h needs `--late-commit-fence off`.
        #[arg(long, value_name = "DURATION",
              value_parser = parse_max_flush_lifetime_ns)]
        max_flush_lifetime: Option<i64>,
        /// The decoded record-heap size at which a merge closes an in-progress
        /// L1 segment (a split target, not a peak-memory bound: a merge can
        /// overshoot it, e.g. by a whole trace on the RSPAN path, so size the
        /// host for path-specific overshoot). Lower it for smaller segments on a
        /// small host; raise it for fewer, larger segments. Applies to log and
        /// span merges. Refused at 0. Unset, the log target is derived from the
        /// host's memory (MemTotal capped by a cgroup memory limit) less an
        /// overhead reserve (2 GiB from 8 GiB of memory up, below it a quarter
        /// of that memory but at least 256 MiB) and the 20 GiB merge cursor budget (shared
        /// by the concurrent buckets), divided by 8 and by --bucket-concurrency,
        /// capped at the part size the claim lease supports (1500 MiB at the
        /// default 300 s lease) and at 8 GiB, with a 256 MiB floor applied
        /// last; 256 MiB when the host memory cannot be read. A derived value
        /// also becomes the log stored-size cap unless --max-l1-part-bytes is
        /// given. The span target, unset, is 256 MiB. The report prints each
        /// value, where it came from and which term bound it.
        #[arg(long, value_name = "BYTES")]
        l1_part_memory_target_bytes: Option<u64>,
        /// Bound the encoded/on-object bytes a log or metrics merge writes
        /// before it closes an L1 segment (the stored-size target). A log
        /// segment closes on whichever of this and the log memory target is
        /// reached first; a metrics segment closes on this, and also before
        /// a series would take it over the flagged provenance samples or runs
        /// the reader decodes in one part, and never reads the memory target;
        /// span merges do not read this. Refused at 0.
        /// Setting it sets the log and metrics caps together. Unset, the
        /// metrics cap is 256 MiB and the log cap follows the derived log
        /// memory target; an explicit --l1-part-memory-target-bytes above
        /// 256 MiB leaves the log cap at 256 MiB, so the log merge then runs
        /// exact-encode probes and can close a part on stored size.
        #[arg(long, value_name = "BYTES")]
        max_l1_part_bytes: Option<u64>,
        /// Number of per-input reads a compaction keeps in flight at once (the
        /// commit-record GET and catalog load per input). Raise it to hide store
        /// round-trip latency on a many-input bucket; it never changes output
        /// bytes. Default 32 (the compactor default); values below 1 act as 1.
        #[arg(long, value_name = "N")]
        input_read_concurrency: Option<usize>,
        /// Number of buckets to compact CONCURRENTLY. Buckets are independent by
        /// construction (disjoint per-(shard, hour) input sets, separate
        /// content-addressed segments, separate CAS-published records), so the walk
        /// is embarrassingly parallel: N > 1 runs up to N buckets' compactions
        /// at once. Default 1, which is today's fully sequential behavior
        /// byte-for-byte (report line order included). Refused at 0.
        ///
        /// MEMORY: each bucket's merge carries its OWN tracker (ADR-0979), and
        /// by default each is given a per-bucket SHARE of the merge cursor
        /// budget so the whole N-bucket run still fits one box; with
        /// --merge-cursor-budget-bytes each bucket gets that value instead and
        /// N buckets may hold N times it. ADR-0979's default merge cursor
        /// budget is DEFAULT_MERGE_CURSOR_BUDGET_BYTES = 20 GiB, sized against a
        /// single 30 GB reference box; without --merge-cursor-budget-bytes,
        /// compact-tenant sets each bucket's budget to 20 GiB / N (integer
        /// division, floor). So each concurrent bucket may hold up to ~20 GiB / N
        /// of cursor budget plus its in-progress writer split target
        /// (--l1-part-memory-target-bytes, for a log merge by default the
        /// host's memory less the overhead reserve (2 GiB from 8 GiB of memory
        /// up, below it a quarter of that memory but at least 256 MiB) and less the 20 GiB cursor
        /// budget, / 8 / N, within [256 MiB, 8 GiB]): on a 30 GiB host at N=1 one bucket may hold
        /// ~20 GiB + 1 GiB; at N=4 each of the four holds up to ~5 GiB +
        /// 256 MiB, so the aggregate stays ~20 GiB of cursor budget plus
        /// ~1 GiB of writer targets. Dividing the budget is
        /// what keeps N times the envelope inside one box instead of needing N
        /// boxes. A bucket whose merge no longer fits its 20 GiB / N share fails
        /// closed with the typed MergeCursorBudgetExceeded naming the figure to
        /// raise (a deliberate, visible refusal, not an out-of-memory kill), so
        /// on a small box prefer a lower N over hoping a large merge fits a thin
        /// share. Size N against the box's RAM, not its core count.
        ///
        /// This flag governs how many buckets run at once; --input-read-
        /// concurrency governs the read fan-out WITHIN one bucket. They compose:
        /// total in-flight reads can reach N times --input-read-concurrency.
        #[arg(long, value_name = "N", default_value_t = 1)]
        bucket_concurrency: usize,
        /// The merge cursor budget of EACH bucket, in bytes. It is never
        /// divided by --bucket-concurrency, and it is also the bucket's RLOG
        /// resident ceiling, so N concurrent buckets may hold N times it. The
        /// log part target derivation deducts N times it from the host's
        /// memory, so a large value makes log parts smaller. Unset, each
        /// bucket gets the 20 GiB default divided by N (7158278826 bytes at
        /// N=3; on one measured run, five of eight buckets of a one billion
        /// row tenant needed more). Refused at 0, and, when the host memory
        /// can be read, when N times it exceeds the host's memory less the
        /// overhead reserve. The report's merge_cursor_budget_bytes line
        /// prints the value each bucket runs with.
        #[arg(long, value_name = "BYTES")]
        merge_cursor_budget_bytes: Option<u64>,
        /// The zstd level an RLOG compaction writes its L1 segments at. Higher
        /// levels store smaller segments for more compaction CPU; reads decode
        /// any level the same way. Refused outside 1..=22. Default 3 (the
        /// compactor default).
        #[arg(long, value_name = "LEVEL")]
        compaction_zstd_level: Option<i32>,
        /// Withhold the declared-column stamp's sum and zero count (fields 6
        /// to 8, ADR-4628 decision 8) from the logs compaction parts this run
        /// writes. The min, max and null count are still written. On an
        /// unfolded catalog, SUM, AVG and a `<> 0` count where 0 lies inside
        /// a part's min and max then scan those parts; on a folded one the
        /// `.cstat` statistics can still answer them.
        /// A setting of this run, not persisted: a later compaction of the
        /// same rows by a process that does not withhold writes the fields
        /// again, so every process that writes stamps must set it. Fields
        /// already written stay, and a record under an Object Lock keeps them
        /// until its retain-until (ADR-4628 question 6b). A logs run's report
        /// has a `declared_stat_aggregates:` line saying which it wrote; a
        /// metrics or spans run writes no stamp and warns on stderr that it
        /// ignores the flag.
        #[arg(long = "no-declared-stat-aggregates", action = clap::ArgAction::SetFalse)]
        emit_declared_stat_aggregates: bool,
        #[command(flatten)]
        scratch: ScratchArgs,
        #[command(flatten)]
        tenant_kms: store::TenantKmsArgs,
    },
    /// Run one sweep pass (orphan GC, superseded, unreferenced segments) over a shard.
    Sweep {
        #[arg(long)]
        tenant: String,
        #[arg(long, value_enum)]
        signal: SignalArg,
        #[arg(long)]
        shard: u32,
        /// Compute the eligible set and report it, but delete nothing.
        #[arg(long)]
        dry_run: bool,
        /// Force exactly one overridden pass through a tripped mass-orphan
        /// circuit breaker (ADR-0048 decision 4). The breaker never
        /// auto-resumes; this is the only way to clear it, and only for this
        /// one invocation.
        #[arg(long)]
        override_orphan_breaker: bool,
    },
    /// Report a bucket's maintenance state (read-only; no --dry-run needed).
    Status {
        #[arg(long)]
        tenant: String,
        #[arg(long, value_enum)]
        signal: SignalArg,
        #[arg(long)]
        shard: u32,
        #[arg(long)]
        hour: u32,
    },
    /// Report row-level L0 compaction backlog per (shard, hour) from the
    /// commit and compaction records (read-only: LIST and GET only). An hour
    /// is sealed once a compactor may plan it: past its late-commit cutoff
    /// plus the 60 s settle allowance (ADR-4561).
    Backlog {
        #[arg(long)]
        tenant: String,
        /// The signal to report. Defaults to logs; an empty report names the
        /// signal it looked at.
        #[arg(long, value_enum)]
        signal: Option<SignalArg>,
        /// First ingest hour to report, inclusive. With neither hour flag,
        /// every hour that has an L0 commit record is reported.
        #[arg(long)]
        from_hour: Option<u32>,
        /// Last ingest hour to report, inclusive.
        #[arg(long)]
        to_hour: Option<u32>,
        /// The clock the report is evaluated at, in unix nanoseconds. Unset,
        /// it is the host's wall clock.
        #[arg(long)]
        now_ns: Option<i64>,
        /// A local JSON file mapping each record key to the counts read from
        /// it. Records are immutable, so a repeat run GETs only records not
        /// in the file; keys no longer listed are dropped from it.
        #[arg(long, value_name = "PATH")]
        cache_file: Option<std::path::PathBuf>,
        /// Record GETs kept in flight at once.
        #[arg(long, default_value_t = ravel_cli::backlog::DEFAULT_GET_CONCURRENCY)]
        get_concurrency: usize,
        /// Emit the report as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Run the RLOG copy census over one sealed, not yet compacted logs
    /// bucket (read-only: LIST and GET only). The inputs are the on-time
    /// commit records' data objects, in the compactor's canonical order.
    /// Refuses an unsealed hour, one with no on-time commit record, and one
    /// whose listing holds a tombstone, a compaction record or a rewrite
    /// record.
    CopyCensus {
        #[arg(long)]
        tenant: String,
        /// Only `logs` has RLOG buckets; any other signal is refused.
        #[arg(long, value_enum)]
        signal: SignalArg,
        /// The bucket's shard.
        #[arg(long)]
        shard: u32,
        /// The bucket's ingest hour, in hours since the unix epoch.
        #[arg(long)]
        hour: u32,
        /// A block with fewer rows is not copyable (rule f).
        #[arg(long, value_name = "N", default_value_t = 1024)]
        min_block_rows: u32,
        /// Also read every input's BLOCKS section and report the what-if
        /// tables and `stream_order`; without it both are null.
        #[arg(long)]
        what_if: bool,
        /// The clock the seal check uses, in unix nanoseconds. Unset, it is
        /// the host's wall clock.
        #[arg(long)]
        now_ns: Option<i64>,
        /// Emit the report as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Audit live on-object format versions for a tenant (metrics, logs and spans), and
    /// classify each recorded format floor; exits nonzero on a contradicted one.
    AuditVersions {
        #[arg(long)]
        tenant: String,
        #[arg(long, default_value_t = 4)]
        shards: u32,
    },
    /// Migrate a (tenant, signal, format family) up to a target format version,
    /// then raise its recorded format floor once a fresh re-audit confirms
    /// nothing below the target survives. Resumable and bounded: re-run to
    /// resume from the durable cursor after a budget stop.
    /// The re-audit already excludes a bucket's pre-rewrite commit records
    /// once that bucket has been rewritten (they are dead, sweepable
    /// leftovers, not stragglers), so a clean run converges and
    /// raises the floor in one invocation with no interleaved `sweep` needed.
    /// A refused raise ("FOUND STRAGGLERS") therefore means genuine
    /// below-target live data (e.g. still-unsealed or newly landed); re-run
    /// migrate once it has settled.
    Migrate {
        #[arg(long)]
        tenant: String,
        #[arg(long, value_enum)]
        signal: SignalArg,
        #[arg(long, default_value_t = 4)]
        shards: u32,
        /// Target format version to raise the floor to. Unset, it is the
        /// version this command writes for the signal.
        #[arg(long)]
        target_version: Option<u32>,
        /// Lowercase format-family identifier the floor is keyed by. Unset, it
        /// is the signal's canonical family (metrics=rseg, logs=rlog,
        /// spans=rspan).
        #[arg(long)]
        family: Option<String>,
        /// Maximum L0 records to migrate this invocation before persisting the
        /// cursor and returning (0 = unlimited; drain the whole walk).
        #[arg(long, default_value_t = 0)]
        budget_records: u64,
        /// Take no bucket claims, for repair work when a claim is in the way.
        /// Each migration publishes a compaction record; against an erasure
        /// rewrite of the same bucket only the pre-publish re-list then fences
        /// that publish, which leaves a short window between the re-list and
        /// the record PUT.
        #[arg(long)]
        no_claim: bool,
        /// Whether a plan leaves out the commit records the store stamped at
        /// or after the bucket's late-commit cutoff (its hour's end plus the
        /// seal margin, ADR-4561), and waits for the store's clock to pass
        /// that cutoff plus 60 s. `on`, the default, makes every plan of a
        /// bucket name the same inputs. `off` plans from every listed commit
        /// record once the bucket seals: for a bucket whose commit records were
        /// all written after it sealed, such as one `commit reconstruct`
        /// rebuilt, which `on` leaves uncompacted.
        #[arg(long, value_enum, default_value_t = maintain::LateCommitFenceArg::On)]
        late_commit_fence: maintain::LateCommitFenceArg,
        /// Report what is below the target now, from a read-only re-audit, and
        /// write nothing: no migration, no re-encode, no claim, no cursor and
        /// no floor.
        #[arg(long)]
        dry_run: bool,
        /// Re-encode a bucket whose one compaction record holds parts below
        /// the target: write the parts again at the current version and a
        /// version 2 compaction record that supersedes the old one. Every
        /// reader and maintainer in the fleet must already run a build that
        /// reads version 2 compaction records, and the release before the
        /// running one must read them too, so a one-release rollback stays
        /// safe: once one is written there is no rollback past a build that
        /// reads them. Sweep does nothing to the superseded record until the
        /// version 2 record is older than the protection horizon and no HEAD
        /// still names the superseded record's parts; the first sweep pass
        /// after that writes its unnamed-since marker, a pass at least the
        /// pinned-query window later deletes the record and its parts, and the
        /// format floor rises on the first migrate run after that. Off by
        /// default: such a bucket is then reported as reencode_blocked.
        #[arg(long)]
        reencode_compaction_parts: bool,
        /// Build and publish the logs count index of each output
        /// `--reencode-compaction-parts` re-encodes (ADR-5255 decision 8).
        /// Off by default: a re-encoded output then has no index and counts
        /// over it are scanned. Needs `--reencode-compaction-parts` and the
        /// global `--tenant-hash-key-file`, and is refused without either.
        /// The run reads `sys/compat` and builds only when `didx` is active
        /// at 1 and `compaction-record` is active at 3; otherwise it prints
        /// `count index build off: <reason>` and re-encodes without an index.
        /// A `sys/compat` it cannot read refuses the run before it migrates
        /// anything: a transient error is retried, with no attempt started more
        /// than 15 s after the first; any other is not. Where it builds, the
        /// re-encodes run under the store's compat policy, so the run is
        /// refused, with exit 5, unless the target
        /// version is the family's active write version, `--dry-run` included.
        /// A refusal at a bucket of the walk prints the report so far, then a
        /// `compat_refused:` line, and exits 5. A bucket the walk migrates from L0
        /// gets no index from this switch. The report has one
        /// `reencoded_logs_output:` line per re-encoded output, saying whether
        /// its index was published or why not. The builder takes up to
        /// 160 MiB on top of the merge's memory. A metrics or spans run warns
        /// on stderr that it ignores the switch.
        #[arg(
            long,
            num_args = 0..=1,
            require_equals = true,
            default_value_t = false,
            default_missing_value = "true",
            action = clap::ArgAction::Set,
        )]
        count_index_build: bool,
        /// Give stored log objects a typed column for each body path the
        /// tenant declares (`body-path declare`, ADR-5699 decision 7), instead
        /// of raising a format version. The run reads the declaration once,
        /// walks every logs bucket, reads the footer of each object the bucket
        /// serves, and rewrites a bucket when one of them lacks a declared
        /// path under its declared type. Logs only. Needs the global
        /// `--tenant-hash-key-file`, and is refused with exit 5, before it
        /// lists anything, unless `sys/compat` has `rlog` active at 6. Not
        /// with `--target-version`, `--family` or `--count-index-build`. A
        /// tenant that declares no path exits 0 with nothing done. A bucket
        /// whose objects are already compacted is rewritten only with
        /// `--reencode-compaction-parts`, which this flag does not turn on.
        /// A bucket it leaves is a `skipped:` line with its reason; the run
        /// exits 1 when one was left for an object this build cannot read or
        /// rewrite. `--budget-records` counts the L0 records of the buckets it
        /// rewrote. It keeps no cursor and raises no floor: after a budget
        /// stop the next run starts from the first bucket and passes the
        /// finished ones at the price of their footer reads. `--dry-run`
        /// reports each bucket the run would rewrite and writes nothing.
        #[arg(long)]
        body_paths: bool,
        /// Withhold the declared-column stamp's sum and zero count (fields 6
        /// to 8, ADR-4628 decision 8) from the logs parts this run writes, a
        /// migration's or a re-encode's. The min, max and null count are still
        /// written. On an unfolded catalog, SUM, AVG and a `<> 0` count where
        /// 0 lies inside a part's min and max then scan those parts; on a
        /// folded one the `.cstat` statistics can still answer them.
        /// A setting of this run, not persisted: a later compaction of the
        /// same rows by a process that does not withhold writes the fields
        /// again, so every process that writes stamps must set it. Fields
        /// already written stay, and a record under an Object Lock keeps them
        /// until its retain-until (ADR-4628 question 6b). A logs run's report
        /// has a `declared_stat_aggregates:` line saying which it writes; a
        /// metrics or spans run writes no stamp and warns on stderr that it
        /// ignores the flag.
        #[arg(long = "no-declared-stat-aggregates", action = clap::ArgAction::SetFalse)]
        emit_declared_stat_aggregates: bool,
        #[command(flatten)]
        tenant_kms: store::TenantKmsArgs,
    },
    /// Re-verify the content-addressed chain for a tenant at rest (both
    /// signals): every live data object's content still hashes to the hash16
    /// its key embeds, and every compaction record's referenced inputs still
    /// match. Read-only; no --dry-run (it never writes or deletes).
    VerifyCustody {
        #[arg(long)]
        tenant: String,
        #[arg(long, default_value_t = 4)]
        shards: u32,
        /// Also list noncurrent (prior) versions under the tenant's keys and
        /// report "deleted but recoverable as prior version" as a distinct
        /// anomaly class (ADR-0064 §7, S4-12). The ObjectStoreBackend contract
        /// exposes no versioned listing, so against a real backend this reports
        /// an honest gap rather than an anomaly.
        #[arg(long)]
        versioning_aware: bool,
    },
}

#[derive(Debug, Subcommand)]
enum CatalogCommand {
    List {
        #[arg(long)]
        tenant: String,
        /// How many hours back from now to list commit records for.
        #[arg(long, default_value_t = 1)]
        hours: i64,
        #[arg(long, default_value_t = 4)]
        shards: u32,
        /// Print the resolved metrics segments as JSON lines, one JSON
        /// document per line and per segment (key, level as "L0" or "L1",
        /// shard, ingest hour bucket, object size and event bounds), instead
        /// of the text lines; the store header goes to stderr.
        #[arg(long)]
        json: bool,
    },
    /// One-shot catalog fold for one (tenant, signal).
    ///
    /// A tenant's snapshot is per signal: a logs or spans tenant is never
    /// folded unless `--signal` names it. Folding metrics on a logs-only
    /// tenant seals nothing and publishes an empty metrics HEAD, leaving
    /// every logs query to list and read every commit record.
    Fold {
        #[arg(long)]
        tenant: String,
        #[arg(long, default_value_t = 4)]
        shards: u32,
        /// Which signal's snapshot to fold. Defaults to metrics, so an
        /// existing invocation keeps its meaning.
        #[arg(long, value_enum, default_value = "metrics")]
        signal: SignalArg,
        /// Override the fold's `max_flush_lifetime` (humantime duration, e.g.
        /// `30m`, `0s`; the same grammar and unit as the `maintain
        /// compact-bucket` / `compact-tenant` flag and ravel-server's
        /// `--gc-max-flush-lifetime`). An hour seals only at its end plus this
        /// plus the clock-skew allowance plus the fold safety margin, so a
        /// freshly finished load waits over an hour before its last hours can
        /// be folded; lowering this seals them sooner. The flag asserts that no
        /// writer is still flushing, not that this host's clock is exact: the
        /// clock-skew allowance and the fold safety margin keep their defaults.
        /// UNSAFE under a live writer: later folds keep an hour this fold
        /// sealed early open to late commits only until their own seal margin
        /// passes it, so a commit record published into it after that, or
        /// with no such fold running before then, is not picked up by a later
        /// fold, whose reconcile window re-lists hours below the watermark but
        /// skips a bucket holding only level-0 commit records. The default is
        /// the safe 1h; use this only for a tenant known quiescent, such as one
        /// whose bulk load has finished and whose writer process has exited.
        #[arg(long, value_name = "DURATION",
              value_parser = parse_max_flush_lifetime_ns)]
        max_flush_lifetime: Option<i64>,
        /// The deployment-default retention window for this fold (humantime
        /// duration, e.g. `30d`, `720h`; the same grammar as ravel-server's
        /// `--retention-default`), used when the tenant's durable config record
        /// carries no `retention_ns` of its own, which wins when set. With a
        /// window, the fold's frontier reconcile also lists the snapshot-named
        /// hours at or approaching the retention frontier (now minus the window,
        /// plus the protection horizon), so it observes retention tombstones in
        /// hours outside its fixed reconcile window and drops their entries from
        /// HEAD. Unset, a tenant with no `retention_ns` gets no frontier
        /// reconcile. Must be greater than zero.
        #[arg(long, value_name = "DURATION", conflicts_with = "rebuild_key_index",
              value_parser = parse_retention_default_ns)]
        retention_default: Option<i64>,
        /// Override the most entries one snapshot part this fold writes may
        /// hold (default 250,000, `ravel_catalog::DEFAULT_SNAPSHOT_PART_MAX_ENTRIES`),
        /// for this invocation only. Parts still split at hour boundaries, so a
        /// small cap gives hour-ranged parts. At least 1. The report names the
        /// value used.
        #[arg(long, value_name = "N", conflicts_with = "rebuild_key_index",
              value_parser = clap::value_parser!(u64).range(1..))]
        snapshot_part_max_entries: Option<u64>,
        /// With `--refold-to-hour`, the first of the ingest hours this fold
        /// re-lists: an inclusive range of ingest-hour buckets (hours since
        /// the Unix epoch, as `maintain compact-tenant --from-hour` takes).
        /// Use it after a compaction or rewrite in an hour outside the fold's
        /// reconcile window when no process runs the scheduled fold: until a
        /// fold re-lists that hour, HEAD keeps naming the superseded inputs
        /// and the superseded-input sweep keeps them. A range of more than 168
        /// hours, the per-fold cap of the re-fold pass, is refused before the
        /// store is read: split it into runs of at most 168 hours. A reversed
        /// range, or one ending after the current hour, is refused the same
        /// way. The report adds five lines after `refold_hours_reconciled`,
        /// and `--json` the same five keys. `refold_hours_asked`: the hours in
        /// the range. `refold_hours_relisted`: the requested hours this fold
        /// re-listed; on a first fold or a rebuild, every one at or below
        /// `watermark_hour`; on a fold that advances the watermark, those its
        /// re-fold pass re-listed plus every one from 26 hours below the
        /// previous watermark through the new one, which that fold lists
        /// anyway, even an hour no snapshot entry names; on any other fold,
        /// those its re-fold pass re-listed. `refold_hours_not_named`: on a
        /// fold that advances the watermark, the requested hours below that
        /// window its re-fold pass did not re-list because no snapshot entry
        /// names them, so there is nothing to re-list; when
        /// `frontier_hours_reconciled` is above 0 it also counts requested
        /// hours the retention frontier pass listed, which are re-listed
        /// already. `refold_hours_unsealed`: the requested hours above
        /// `watermark_hour`, which the seal margin has not passed.
        /// `refold_hours_not_advanced`: on a fold that does not advance the
        /// watermark, every requested hour at or below `watermark_hour` its
        /// re-fold pass did not re-list: the hours an earlier
        /// `--writers-stopped` fold holds open, which that pass leaves out,
        /// and the hours no snapshot entry names, which such a fold cannot
        /// tell apart from held ones. Such a fold runs that pass over every
        /// other requested hour, loading the whole snapshot to do so, and
        /// writes a HEAD at the same watermark only when that changes the
        /// snapshot. A requested sealed hour no entry names therefore exits 3
        /// on such a fold. A later run whose fold advances the watermark
        /// counts that hour in `refold_hours_relisted` when it is at most 26
        /// hours below the previous watermark and in `refold_hours_not_named`
        /// otherwise, and neither exits 3. When
        /// `refold_hours_unsealed` or
        /// `refold_hours_not_advanced` is above 0 the command prints the
        /// report and exits 3: the fold itself succeeded and HEAD is
        /// published, and the same command run again later re-lists those
        /// hours (unsealed ones once the seal margin passes them; not-advanced
        /// ones once its fold can advance the watermark, normally within the
        /// hour, and after a `--writers-stopped` fold once the seal margin
        /// passes the watermark that fold raised). When every requested hour
        /// is re-listed or not named it exits 0.
        #[arg(
            long,
            value_name = "HOUR",
            requires = "refold_to_hour",
            conflicts_with = "rebuild_key_index"
        )]
        refold_from_hour: Option<u32>,
        /// With `--refold-from-hour`, the last ingest hour this fold re-lists,
        /// inclusive; a range of more than 168 hours is refused. See
        /// `--refold-from-hour` for the five report lines, exit 3 and exit 0.
        #[arg(
            long,
            value_name = "HOUR",
            requires = "refold_from_hour",
            conflicts_with = "rebuild_key_index"
        )]
        refold_to_hour: Option<u32>,
        /// Seal through the hour this fold runs in, as well as every hour the
        /// seal margin seals. Asserts that no writer will publish into the
        /// current hour or any earlier one, so a load that has finished can
        /// be folded completely now instead of once the margin has passed its
        /// last hour. The fold's clock is not moved; the report's
        /// `seal_through_hour` names the hour applied. Combines with
        /// `--max-flush-lifetime`. UNSAFE under a live writer: later folds keep
        /// each sealed hour open to late commits only until the seal margin
        /// passes it, so a commit record published into a sealed bucket after
        /// that, or with no fold running before then, is not picked up by a
        /// later fold, whose reconcile window re-lists hours below the
        /// watermark but skips a bucket holding only level-0 commit records,
        /// and stays invisible to queries that carry no commit token until
        /// the HEAD is rebuilt. Use this only for a tenant known
        /// quiescent, such as one whose bulk load has finished and whose
        /// writer process has exited.
        #[arg(long)]
        writers_stopped: bool,
        /// Build per-part key-index leaves (ADR-2707 decision 4) in this
        /// fold. This is the default (issue #3927), so the flag changes
        /// nothing and is kept so existing command lines still run; it cannot
        /// be combined with `--no-key-index-leaves`. With the build on, the
        /// fold seals a part at every UTC day boundary (ADR-3939 decision 1),
        /// and the spans `trace_id` lookup reads the leaves where they exist
        /// (tier 2); every part the fold re-encodes has each new entry's
        /// KEY_IDX section read by ranged GET, up to three GETs per entry,
        /// and a re-encoded part, such as the tail on every fold that
        /// advances the watermark, carries instead the entries covered by the
        /// leaves of the previous parts it overlaps, by one GET per leaf slice
        /// its build fetches, and reads again each entry those leaves left
        /// uncovered. Applies to `--signal spans`, to a logs tenant that
        /// declares a key-index column or turns on trace-id indexing, and to
        /// `--signal metrics` unless `--no-metrics-label-index` is passed;
        /// metrics with it ignores it.
        #[arg(long = "key-index-leaves", conflicts_with = "key_index_leaves")]
        key_index_leaves_on: bool,
        /// Turn off the key-index leaf build in this fold. The resolved
        /// switch: on unless this flag is passed. A switch-off fold over a
        /// HEAD whose parts already carry leaf refs re-partitions the tenant's
        /// history by entry count, drops the refs of every part it
        /// re-encodes, reports `key_index_switch_off_over_leaves` and logs a
        /// warning; the next switch-on fold rebuilds every day's leaves
        /// (ADR-3939 decision 4). Every process that folds a tenant (the
        /// ravel-server maintain tier, any on-demand fold, this command) must
        /// therefore agree on the switch.
        #[arg(long = "no-key-index-leaves", action = clap::ArgAction::SetFalse)]
        key_index_leaves: bool,
        /// The most (entry, key8) pairs, read and
        /// carried from previous parts' leaves, one pass of a part's leaf
        /// build holds (ADR-3692 decision 5). On `--signal metrics`, unless
        /// `--no-metrics-label-index` is passed, the fold also holds up to N more: the LABEL_DICT pairs of objects its
        /// name postings fetched whole, only for parts it builds a leaf for,
        /// each part's released once its leaf is built; an object over that
        /// allowance is read by range instead. Each field the build
        /// indexes gets a share, max(1, N / fields). A field over its share
        /// is built in passes over disjoint key8 ranges, each pass holding the
        /// whole key8s that fit, re-reading the sections it needs and closing
        /// its leaf slices before the next; one key8 is never split, so one
        /// over the share is held whole. A pass holds at most max(share,
        /// largest key8 run) + 1 pairs per field, pinned by the catalog test
        /// every_pass_holds_at_most_its_share_open_slice_included; about 88 B
        /// a one-block pair is an upper-bound estimate. The leaves equal a
        /// build from scratch at the same budget. At least 1. Refused with
        /// `--no-key-index-leaves`, which turns off the build it bounds. With
        /// `--rebuild-key-index` it is the repair's budget, which builds in
        /// the same passes.
        #[arg(long, value_name = "N",
              conflicts_with = "key_index_leaves",
              default_value_t = ravel_catalog::DEFAULT_KEY_INDEX_BUILD_MAX_PAIRS,
              value_parser = clap::value_parser!(u64).range(1..))]
        key_index_build_max_pairs: u64,
        /// Turn off the metrics `label_value` leaf. By default, with
        /// `--signal metrics`, a fold (unless `--no-key-index-leaves` is
        /// passed) or `--rebuild-key-index` builds that leaf (ADR-3694 decision
        /// 2 and its Stage 1 acceptance amendment): every label name and
        /// value in each object's LABEL_DICT, keyed
        /// by key8_str at block 0, so a probe names the objects holding a
        /// string. Each entry read by range costs a footer suffix GET (a
        /// second footer GET when the footer is larger than the 8 KiB suffix)
        /// and one LABEL_DICT range GET, in every pass of a fold's or a
        /// rebuild's build. A fold reads none for an entry whose object its
        /// name postings fetched whole and it holds within the
        /// `--key-index-build-max-pairs` allowance, and none for an entry a
        /// re-encoded part carries from the leaves of an overlapping previous
        /// part, which costs one GET per previous leaf slice a build fetches,
        /// each held until the build's passes move past it; an entry those
        /// leaves left uncovered is read by range. A part whose leaves would
        /// pass 1% of its objects' bytes gets no leaf
        /// (`metrics_label_index_parts_over_cap`).
        /// While any metrics erasure request is pending, no metrics leaf is
        /// built (`metrics_label_index_parts_erasure_gated`). A fold with
        /// `--no-key-index-leaves` builds no leaf, and this flag changes
        /// nothing there. With it a metrics rebuild is refused.
        #[arg(long)]
        no_metrics_label_index: bool,
        /// Turn on the metrics series index (ADR-4146 decision 2). With
        /// `--signal metrics`, a fold with the key-index leaf build and the
        /// `label_value` leaf on also builds three fields for every part it
        /// re-encodes: `series_label`, `series_class` and `class_objects`,
        /// from each object's SERIES_IDS and stored label sets, at leaf
        /// format version 3. An object the fold's name postings fetched
        /// whole is read from those bytes, an entry a previous part's series
        /// leaves cover is carried from them, and any other entry costs a
        /// footer suffix GET (a second footer GET when the footer is larger
        /// than the 8 KiB suffix) and one GET of its catalog sections. A part
        /// whose three fields would pass `--metrics-series-index-max-ratio-ppm`
        /// of its objects' bytes (10,000 ppm, 1%, by default) gets none of
        /// them (`metrics_series_index_parts_over_cap`). While any metrics
        /// erasure request is pending, no series leaf is built. With
        /// `--rebuild-key-index` it attaches the three fields to every part
        /// that lacks them (`series_index_parts_over_cap`). Off by default.
        /// Refused with `--no-metrics-label-index`. Refused before the fold
        /// or rebuild starts on a store that holds `sys/compat`, since no
        /// active version there admits leaf format version 3 (issue #4545).
        #[arg(long, conflicts_with = "no_metrics_label_index")]
        metrics_series_index: bool,
        /// The byte cap on the three series fields of one part together, in
        /// parts per million of the summed bytes of the part's objects: a
        /// part whose three fields would pass it gets none of them. Default
        /// 10,000 (1%); from 1 to 1,000,000 (a cap equal to the part's
        /// objects' bytes). Applies to the fold and to `--rebuild-key-index`.
        /// Refused without `--metrics-series-index`, whose build it caps. A
        /// later fold or rebuild at a lower cap leaves a part's series fields
        /// as they are until a fold re-encodes that part, which applies its
        /// own cap.
        #[arg(long, value_name = "PPM", requires = "metrics_series_index",
              default_value_t = ravel_catalog::CatalogConfig::default()
                  .metrics_series_index_max_ratio_ppm,
              value_parser = clap::value_parser!(u32).range(1..=1_000_000))]
        metrics_series_index_max_ratio_ppm: u32,
        /// Instead of folding, attach key-index leaves to the parts already in
        /// HEAD that lack a ref for a declared field (ADR-2707 decision 4,
        /// "Lifecycle"; docs/catalog-and-mvcc.md "Rollout"). Each such part is
        /// read once and each of its entries costs the fold's ranged KEY_IDX
        /// reads (two GETs, three when the footer is larger than the 8 KiB
        /// suffix) in every pass of the part's build: one pass unless a
        /// field's pairs pass its share of `--key-index-build-max-pairs`,
        /// as in a fold's build. An entry whose section the repair keeps
        /// (`--key-index-repair-hold-bytes`) is read in the first pass
        /// only. No part is re-encoded and no part, `.csnap`
        /// or `.cstat` is written. Publishes HEAD once per batch (`--batch-entries`), so an
        /// interrupted run keeps every earlier batch and a rerun skips the
        /// parts they indexed; a part with an entry whose ranged GET failed
        /// gains no ref and is read again by a rerun (`parts_deferred`).
        /// Refuses `--key-index-leaves` and `--no-key-index-leaves`: the
        /// rebuild builds leaves whatever the fold switch, holds no claim and seals
        /// no hour, so `--writers-stopped` changes nothing here. Applies to
        /// `--signal spans`, to a logs tenant that declares a key-index
        /// field (a logs tenant that declares none is refused), and to
        /// `--signal metrics` (refused with `--no-metrics-label-index`),
        /// where the ranged reads are of LABEL_DICT instead of KEY_IDX.
        #[arg(long, conflicts_with_all = ["key_index_leaves_on", "key_index_leaves",
                                          "max_flush_lifetime"])]
        rebuild_key_index: bool,
        /// With `--rebuild-key-index`, rebuild only this field. Refused unless
        /// the tenant declares it (`trace_id` for spans; a logs tenant's
        /// key-index columns, and `trace_id` when trace-id indexing is on).
        /// Unset, every declared field is rebuilt.
        #[arg(long, value_name = "NAME", requires = "rebuild_key_index")]
        field: Option<String>,
        /// With `--rebuild-key-index`, the entry total one HEAD publish
        /// covers: a batch is the longest run of the remaining unindexed parts
        /// whose entries stay at or below this, and at least one part, so a
        /// part larger than it is a batch of its own. At least 1.
        #[arg(long, value_name = "N", requires = "rebuild_key_index",
              default_value_t = ravel_catalog::DEFAULT_KEY_INDEX_REBUILD_BATCH_ENTRIES,
              value_parser = clap::value_parser!(u64).range(1..))]
        batch_entries: u64,
        /// With `--rebuild-key-index`, the most KEY_IDX section bytes the
        /// repair keeps for one part across that part's passes, so a kept
        /// entry costs its footer and section GETs once instead of once per
        /// pass. Entries are kept in part order until the next one would
        /// pass this; the rest are read in every pass. (Each kept section is
        /// also charged to the catalog's memory budget, which this command
        /// leaves unlimited, so the cap alone bounds what is kept.) A part's
        /// sections are released when
        /// its build ends. 0 keeps none. Unset, it is 2,000,000,000 less 88 B for
        /// each pair of `--key-index-build-max-pairs` (1,296,000,000 at the
        /// default 8,000,000; 0 from 22,727,273), so the kept sections and
        /// the pairs at the 88 B upper-bound estimate fit 2 GB together.
        /// Metrics LABEL_DICT sections are never kept. The report gives the
        /// cap, the entries kept and the peak bytes kept.
        #[arg(long, value_name = "BYTES", requires = "rebuild_key_index")]
        key_index_repair_hold_bytes: Option<u64>,
        /// Print the full `FoldReport` (with `--rebuild-key-index`, the
        /// `KeyIndexRebuildReport`) as JSON instead of the human-readable
        /// text report. Either form carries every counter on the report.
        #[arg(long)]
        json: bool,
        #[command(flatten)]
        tenant_kms: store::TenantKmsArgs,
    },
    /// Decode and print HEAD and every referenced snapshot part for one
    /// (tenant, signal).
    Inspect {
        #[arg(long)]
        tenant: String,
        /// Which signal's HEAD to decode. Defaults to metrics.
        #[arg(long, value_enum, default_value = "metrics")]
        signal: SignalArg,
        /// Print HEAD and every part ref as one JSON document, from HEAD
        /// alone: no part object is fetched.
        #[arg(long)]
        json: bool,
        /// Under each part's `stamps:` census line, print every decoded entry's
        /// identity (level, shard, ingest hour, writer id, epoch and sequence)
        /// and the data object key derived from it (`key=`, or
        /// `key=UNDERIVABLE(<reason>)` when the identity cannot form one),
        /// followed by its declared-column stamp lines: each wire entry with
        /// its min, max, null count, sum, wide sum and zero count, then
        /// `stamp: entries=<n> kept=<k>`, where kept counts the entries a
        /// reader keeps after validation. Not with `--json`, which reads HEAD
        /// alone.
        #[arg(long, conflicts_with = "json")]
        entries: bool,
    },
    /// Re-list sealed commit records for one (tenant, signal) and diff against
    /// that signal's snapshot; exits nonzero if the snapshot mismatches sealed
    /// history. A missing snapshot is reported (nothing folded yet) and exits
    /// zero.
    Verify {
        #[arg(long)]
        tenant: String,
        /// Which signal's snapshot to verify. Defaults to metrics.
        #[arg(long, value_enum, default_value = "metrics")]
        signal: SignalArg,
    },
}

/// The log filter when `RUST_LOG` is unset: warnings from every crate, plus
/// `ravel_maintain`'s info lines (the RLOG merge's read mode, among others),
/// which are the operator's view into a compaction run.
const DEFAULT_LOG_FILTER: &str = "warn,ravel_maintain=info";

/// Install the process's tracing subscriber. It writes to stderr only: stdout
/// carries the reports and JSON documents callers parse. `RUST_LOG`, when set,
/// replaces [`DEFAULT_LOG_FILTER`] entirely.
fn init_tracing() {
    use std::io::IsTerminal as _;
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(DEFAULT_LOG_FILTER));
    // A second subscriber cannot be installed; the first one stays in force.
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .try_init();
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Registers the Antithesis assertion catalog, refuses an unknown
    // RAVEL_ANTITHESIS_MUTANT, and reads RAVEL_ANTITHESIS_FAULTS to set the
    // fault rates, refusing a bad value; reads nothing and does nothing without
    // the off-by-default `antithesis`, `antithesis-mutants` and `capture`
    // features.
    ravel_invariant::init()?;
    init_tracing();
    run(parse_cli(std::env::args_os()).unwrap_or_else(|err| err.exit())).await
}

/// Parse `argv` into a [`Cli`] and record which store flags were given rather
/// than defaulted, which `--store gcs` needs to refuse a given `--s3-*` flag
/// (ADR-3456 decision 6) and the Azure refusals need for theirs (ADR-4158
/// decision 7).
fn parse_cli<I, T>(argv: I) -> Result<Cli, clap::Error>
where
    I: IntoIterator<Item = T>,
    T: Into<std::ffi::OsString> + Clone,
{
    let matches = <Cli as clap::CommandFactory>::command().try_get_matches_from(argv)?;
    let mut cli = <Cli as clap::FromArgMatches>::from_arg_matches(&matches)?;
    cli.store.record_flag_sources(&matches);
    Ok(cli)
}

/// The two-level merge scratch flags of the commands that take them.
fn command_scratch(command: &Command) -> Option<&ScratchArgs> {
    match command {
        Command::Maintain {
            command:
                MaintainCommand::CompactBucket { scratch, .. }
                | MaintainCommand::CompactTenant { scratch, .. },
        } => Some(scratch),
        _ => None,
    }
}

/// The `--tenant-kms-config` flags of the commands that take one.
fn command_tenant_kms(command: &Command) -> Option<&store::TenantKmsArgs> {
    match command {
        Command::Maintain {
            command:
                MaintainCommand::CompactBucket { tenant_kms, .. }
                | MaintainCommand::CompactTenant { tenant_kms, .. }
                | MaintainCommand::Migrate { tenant_kms, .. },
        }
        | Command::Catalog {
            command: CatalogCommand::Fold { tenant_kms, .. },
        } => Some(tenant_kms),
        _ => None,
    }
}

/// Install `scheme` process-wide. A second install of the scheme already in
/// force (a test driving [`run`] more than once) is accepted; a different one
/// is refused.
fn install_tenant_hash_scheme(scheme: ravel_types::TenantHashScheme) -> anyhow::Result<()> {
    match ravel_types::install_tenant_hash_scheme(scheme) {
        Ok(()) => Ok(()),
        Err(rejected) => {
            let probe = TenantId::new("ravel-cli-scheme-probe");
            if rejected.hash(&probe) == probe.hash() {
                Ok(())
            } else {
                anyhow::bail!("tenant-hash scheme was already installed")
            }
        }
    }
}

/// The exit code `catalog fold` maps a typed outcome to: 3 for
/// [`catalog::RefoldHoursLeft`], `None` for an error that exits 1.
fn catalog_fold_exit_code(err: &anyhow::Error) -> Option<i32> {
    err.downcast_ref::<catalog::RefoldHoursLeft>()
        .map(|_| catalog::REFOLD_HOURS_LEFT_EXIT)
}

async fn run(cli: Cli) -> anyhow::Result<()> {
    run_logged(cli, &mut std::io::stderr()).await
}

/// `ravel-cli ipcrypt encrypt|decrypt`, with the deployment key the global
/// tenant-hash flags name.
fn run_ipcrypt_transform(
    tenancy: &TenancyArgs,
    tenant: &str,
    variant: ravel_cli::ipcrypt::VariantArg,
    epoch: u32,
    direction: ravel_cli::ipcrypt::Direction,
    values: &[String],
) -> anyhow::Result<()> {
    let key = ravel_cli::ipcrypt::deployment_key_from_flags(
        tenancy.tenant_hash_key_file.as_deref(),
        tenancy.tenant_hash_unkeyed,
    )?;
    ravel_cli::ipcrypt::run_transform(
        key.as_ref(),
        tenant,
        variant,
        epoch,
        direction,
        values,
        &mut std::io::stdout(),
        &mut std::io::stderr(),
    )
}

/// `ravel-cli agents`. The reads run after `run_logged` installed the
/// bucket's tenant-hash scheme.
async fn run_agents(
    command: AgentsCommand,
    store_args: &store::StoreArgs,
    tenancy: &TenancyArgs,
) -> anyhow::Result<()> {
    use ravel_cli::agents;
    let stdout = &mut std::io::stdout();
    let reader = |tenant: &str| {
        let hash = TenantId::new(tenant).hash();
        Ok::<_, anyhow::Error>((
            agents::reader(store::build_store(store_args)?.control(), hash),
            hash,
        ))
    };
    match command {
        AgentsCommand::Dev {
            compose_file,
            server_bin,
            listen,
            listen_grpc,
            json,
        } => {
            let options = agents::DevOptions {
                store: store_args.selection(),
                listen_http: listen,
                listen_grpc,
            };
            agents::check_dev(&options)?;
            let tenancy_flags = match &tenancy.tenant_hash_key_file {
                Some(file) => vec![
                    "--tenant-hash-key-file".to_string(),
                    file.display().to_string(),
                ],
                None => vec!["--tenant-hash-unkeyed".to_string()],
            };
            let store_env = [
                ("RAVEL_S3_ACCESS_KEY", &store_args.s3_access_key),
                ("RAVEL_S3_SECRET_KEY", &store_args.s3_secret_key),
                ("RAVEL_S3_SESSION_TOKEN", &store_args.s3_session_token),
            ]
            .into_iter()
            .filter_map(|(name, value)| value.clone().map(|v| (name.to_string(), v)))
            .collect();
            let mut host = agents::ProcessDevHost {
                compose_file,
                server_bin,
                listen_http: listen,
                listen_grpc,
                store_flags: store_args.echo_flags(&|_| true),
                tenancy_flags,
                store_env,
                probe: store::build_store(store_args)?.control(),
                child: None,
                token_dir: None,
            };
            let token = uuid::Uuid::new_v4().simple().to_string();
            agents::run_dev(&options, &mut host, &token, stdout, json).await
        }
        AgentsCommand::Scaffold {
            dir,
            scaffold_bin,
            node,
            json,
        } => {
            let output = agents::scaffold(&node, &scaffold_bin, &dir)?;
            let out = agents::ScaffoldOutput {
                dir: dir.display().to_string(),
                output,
            };
            agents::emit(stdout, json, &out, |out| out.output.clone())
        }
        AgentsCommand::List {
            tenant,
            limit,
            cursor,
            json,
        } => {
            agents::check_list_limit(limit)?;
            let (reader, hash) = reader(&tenant)?;
            let page = agents::list(&reader, &hash, cursor.as_deref(), limit).await?;
            agents::emit(stdout, json, &page, agents::render_list)
        }
        AgentsCommand::Inspect {
            tenant,
            agent,
            json,
        } => {
            let agent = agent.selector()?.resolve()?;
            let (reader, _) = reader(&tenant)?;
            let out = agents::inspect(&reader, agent).await?;
            agents::emit(stdout, json, &out, agents::render_inspect)
        }
        AgentsCommand::Operation {
            tenant,
            handle,
            json,
        } => {
            let (reader, _) = reader(&tenant)?;
            let out = agents::operation(&reader, &handle).await?;
            agents::emit(stdout, json, &out, agents::render_operation)
        }
        AgentsCommand::Events {
            tenant,
            agent,
            cursor,
            limit,
            json,
        } => {
            let agent = agent.selector()?.resolve()?;
            let (reader, _) = reader(&tenant)?;
            let out = agents::events(&reader, agent, cursor.as_deref(), limit).await?;
            agents::emit(stdout, json, &out, agents::render_events)
        }
        AgentsCommand::Effects {
            tenant,
            agent,
            json,
        } => {
            let agent = agent.selector()?.resolve()?;
            let (reader, _) = reader(&tenant)?;
            let out = agents::effects(&reader, agent).await?;
            agents::emit(stdout, json, &out, agents::render_effects)
        }
        AgentsCommand::Reconcile {
            effect,
            attempt,
            attach_result,
            authorize_attempt,
            url,
            token,
            json,
        } => {
            let choice =
                agents::ReconcileChoice::parse(attach_result.as_deref(), authorize_attempt)?;
            let client = ravel_agents_client::AgentsClient::new(&url, token)?;
            let out = agents::emit_refusal(
                stdout,
                json,
                agents::reconcile(&client, &effect, attempt, choice).await,
            )?;
            agents::emit(stdout, json, &out, agents::render_reconcile)
        }
        AgentsCommand::Destroy {
            kind,
            key,
            incarnation,
            url,
            token,
            json,
        } => {
            let client = ravel_agents_client::AgentsClient::new(&url, token)?;
            let out = agents::emit_refusal(
                stdout,
                json,
                agents::destroy(&client, &kind, &key, incarnation).await,
            )?;
            agents::emit(stdout, json, &out, agents::render_destroy)
        }
    }
}

/// `ravel-cli cluster`. Hashes `--tenant` itself, under the scheme it reads,
/// and installs none process-wide. Returns the exit code of a printed report.
async fn run_cluster(
    command: ClusterCommand,
    store_args: &store::StoreArgs,
    tenancy: &TenancyArgs,
) -> anyhow::Result<i32> {
    use ravel_cli::cluster;
    let ClusterCommand::Status {
        json,
        tenant,
        claim_hours,
        maintain_key_file,
        fragment_key_file,
        max_claim_pages,
        max_claim_gets,
    } = command;
    let store = store::build_store(store_args)?.control();
    let configured = tenancy::configured_scheme_from_flags(
        tenancy.tenant_hash_key_file.as_deref(),
        tenancy.tenant_hash_unkeyed,
    )?;
    let gateway_key = cluster::gateway_key(&configured);
    let tenant = match tenant {
        Some(tenant) => Some(cluster::hash_tenant(store.as_ref(), configured, &tenant).await?),
        None => None,
    };
    let options = cluster::StatusOptions {
        tenant,
        claim_hours,
        claim_caps: ravel_fleet::claim::ClaimListCaps {
            max_list_pages: max_claim_pages,
            max_gets: max_claim_gets,
        },
        maintain_keys: cluster::load_maintain_keys(maintain_key_file.as_deref())?,
        query_keys: cluster::load_query_keys(fragment_key_file.as_deref())?,
        gateway_key,
        ..cluster::StatusOptions::default()
    };
    let clock = ravel_maintain::FixedClock::new(now_ns()?);
    let report = cluster::cluster_status(store.as_ref(), &clock, &options).await;
    ravel_cli::agents::emit(&mut std::io::stdout(), json, &report.status, |_| {
        cluster::render(&report)
    })?;
    Ok(cluster::exit_code(&report.status))
}

/// [`run`], writing the `--tenant-kms-config` routing line to `log` rather
/// than stderr.
async fn run_logged(cli: Cli, log: &mut (dyn std::io::Write + Send)) -> anyhow::Result<()> {
    // Refused before the store is built, so a refused run sends no request.
    if let Some(tenant_kms) = command_tenant_kms(&cli.command) {
        store::refuse_tenant_kms_under_gcs_or_azure(&cli.store, tenant_kms)?;
    }
    if let Some(scratch) = command_scratch(&cli.command) {
        scratch.options()?;
    }
    if let Command::Maintain {
        command:
            MaintainCommand::CompactTenant {
                merge_cursor_budget_bytes,
                bucket_concurrency,
                ..
            },
    } = &cli.command
    {
        maintain::check_merge_cursor_budget(
            *merge_cursor_budget_bytes,
            *bucket_concurrency,
            ravel_maintain::detect_host_memory_total_bytes(),
        )?;
    }
    if matches!(
        cli.command,
        Command::Store {
            command: StoreCommand::VerifyProtection { .. }
        }
    ) {
        let refusal = match cli.store.store_kind() {
            store::StoreKind::Gcs => Some(store::GCS_VERIFY_PROTECTION_REFUSAL),
            store::StoreKind::Azure => Some(store::AZURE_VERIFY_PROTECTION_REFUSAL),
            store::StoreKind::Memory | store::StoreKind::S3 => None,
        };
        if let Some(refusal) = refusal {
            eprintln!("error: {refusal}");
            std::process::exit(store::VERIFY_PROTECTION_UNKNOWN);
        }
    }
    // Refused before the store is built: an unaudited query must not cost a
    // single request unless the operator acknowledged it.
    #[cfg(feature = "sql-explain")]
    if let Command::Sql {
        command: SqlCommand::Explain { unaudited, .. },
    } = &cli.command
    {
        ravel_cli::sql_explain::require_unaudited(*unaudited)?;
    }
    // Refused before the tenant-hash scheme below is read from the store.
    if let Command::Cluster { .. } = &cli.command {
        ravel_cli::cluster::require_chosen_store(cli.store.selection())?;
    }
    // Before running any subcommand that computes a tenant hash, resolve the
    // bucket's real tenant-hash scheme from `sys/tenancy` and install it
    // process-wide. Without this a hashing command would silently use the
    // v1-unkeyed default, so on a v2-keyed bucket it would address the wrong
    // `t/` prefix (a legal hold written where the server's sweeper never
    // looks, for example). A keyed bucket with no key configured refuses here
    // rather than proceeding under the wrong derivation. `cluster` resolves the
    // scheme itself, because most of its report needs no tenant hash and is
    // printed when `sys/tenancy` cannot be read.
    if matches!(cli.command, Command::Cluster { .. }) {
        // Nothing to install: `run_cluster` hashes under the scheme it reads.
    } else if command_hashes_tenant(&cli.command) {
        let store = store::build_store(&cli.store)?.control();
        let configured = tenancy::configured_scheme_from_flags(
            cli.tenancy.tenant_hash_key_file.as_deref(),
            cli.tenancy.tenant_hash_unkeyed,
        )?;
        let scheme = if command_is_write(&cli.command) {
            tenancy::resolve_scheme_for_write(store.as_ref(), configured).await?
        } else {
            tenancy::resolve_scheme(store.as_ref(), configured).await?
        };
        install_tenant_hash_scheme(scheme)?;
    } else if command_is_write(&cli.command) {
        // A writing command that does not hash a tenant (`gc-config set`:
        // `sys/gc` is a bucket-root object) still writes into the same
        // bucket the server must accept at startup, so it clears the same
        // fail-closed gate even though it needs no `TenantHashScheme`
        // installed (issue #1184).
        let store = store::build_store(&cli.store)?.control();
        let configured = tenancy::configured_scheme_from_flags(
            cli.tenancy.tenant_hash_key_file.as_deref(),
            cli.tenancy.tenant_hash_unkeyed,
        )?;
        tenancy::resolve_scheme_for_write(store.as_ref(), configured).await?;
    }

    match cli.command {
        Command::Segment {
            command: SegmentCommand::Inspect { path },
        } => {
            let bytes = store::read_bytes(&cli.store, &path).await?;
            segment_inspect(&bytes)
        }
        Command::Rlog {
            command: RlogCommand::Inspect { path },
        } => {
            let bytes = store::read_bytes(&cli.store, &path).await?;
            rlog_inspect(&bytes)
        }
        Command::Rlog {
            command:
                RlogCommand::Footprint {
                    tenant,
                    shards,
                    json,
                    objects,
                },
        } => {
            let store = store::build_store(&cli.store)?.harness();
            let report = match tenant {
                Some(tenant) => {
                    let keys = rlog_footprint::tenant_object_keys(
                        std::sync::Arc::clone(&store),
                        cli.store.selection(),
                        &tenant,
                        shards,
                        now_ns()?,
                    )
                    .await?;
                    rlog_footprint::footprint_keys(store.as_ref(), &keys).await?
                }
                None => rlog_footprint::footprint_targets(store.as_ref(), &objects).await?,
            };
            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                print!("{}", rlog_footprint::render_text(&report));
            }
            Ok(())
        }
        Command::Rspan {
            command: RspanCommand::Inspect { path },
        } => {
            let bytes = store::read_bytes(&cli.store, &path).await?;
            rspan_inspect(&bytes)
        }
        Command::Commit {
            command: CommitCommand::Decode { key },
        } => {
            let bytes = store::read_bytes(&cli.store, &key).await?;
            commit_decode(&bytes)
        }
        Command::Commit {
            command: CommitCommand::DecodeCompaction { key },
        } => {
            let bytes = store::read_bytes(&cli.store, &key).await?;
            maintain::decode_compaction_record(&bytes)
        }
        Command::Commit {
            command: CommitCommand::DecodeTombstone { key },
        } => {
            let bytes = store::read_bytes(&cli.store, &key).await?;
            maintain::decode_retention_tombstone(&bytes)
        }
        Command::Commit {
            command:
                CommitCommand::Reconstruct {
                    tenant,
                    signal,
                    shard,
                },
        } => {
            ravel_cli::reconstruct::reconstruct(
                store::build_store(&cli.store)?.maintenance(),
                cli.store.selection(),
                &tenant,
                signal,
                shard,
            )
            .await
        }
        Command::Catalog {
            command:
                CatalogCommand::List {
                    tenant,
                    hours,
                    shards,
                    json,
                },
        } => catalog_list(&cli.store, &tenant, hours, shards, json).await,
        Command::Catalog {
            command:
                CatalogCommand::Fold {
                    tenant,
                    shards,
                    signal,
                    rebuild_key_index: true,
                    field,
                    batch_entries,
                    key_index_build_max_pairs,
                    key_index_repair_hold_bytes,
                    no_metrics_label_index,
                    metrics_series_index,
                    metrics_series_index_max_ratio_ppm,
                    json,
                    tenant_kms,
                    ..
                },
        } => {
            refuse_series_index_before_tenant_kms(&cli.store, &tenant_kms, metrics_series_index)
                .await?;
            catalog::rebuild_key_index_with_series_index_cap(
                store::build_tenant_data_store(
                    &cli.store,
                    &tenant_kms,
                    &tenant,
                    false,
                    now_ns()?,
                    log,
                )
                .await?
                .fold(),
                cli.store.selection(),
                &tenant,
                shards,
                signal,
                field,
                batch_entries,
                key_index_build_max_pairs,
                key_index_repair_hold_bytes,
                !no_metrics_label_index,
                metrics_series_index,
                metrics_series_index_max_ratio_ppm,
                json,
            )
            .await
            .map(|_report| ())
        }
        Command::Catalog {
            command:
                CatalogCommand::Fold {
                    tenant,
                    shards,
                    signal,
                    max_flush_lifetime,
                    writers_stopped,
                    key_index_leaves,
                    key_index_build_max_pairs,
                    no_metrics_label_index,
                    metrics_series_index,
                    metrics_series_index_max_ratio_ppm,
                    snapshot_part_max_entries,
                    retention_default,
                    refold_from_hour,
                    refold_to_hour,
                    json,
                    tenant_kms,
                    ..
                },
        } => {
            let refold_hours = refold_from_hour
                .zip(refold_to_hour)
                .map(|(from_hour, to_hour)| catalog::RefoldHours { from_hour, to_hour });
            // Refused before any store is built or read.
            if let Some(hours) = refold_hours {
                hours.request(now_ns()?)?;
            }
            refuse_series_index_before_tenant_kms(&cli.store, &tenant_kms, metrics_series_index)
                .await?;
            let result = catalog::fold_with_series_index_cap(
                store::build_tenant_data_store(
                    &cli.store,
                    &tenant_kms,
                    &tenant,
                    false,
                    now_ns()?,
                    log,
                )
                .await?
                .fold(),
                cli.store.selection(),
                &tenant,
                shards,
                signal,
                max_flush_lifetime,
                writers_stopped,
                key_index_leaves,
                key_index_build_max_pairs,
                !no_metrics_label_index,
                metrics_series_index,
                metrics_series_index_max_ratio_ppm,
                snapshot_part_max_entries
                    .map(usize::try_from)
                    .transpose()
                    .map_err(|_| {
                        anyhow::anyhow!("--snapshot-part-max-entries does not fit usize")
                    })?,
                retention_default,
                refold_hours,
                now_ns()?,
                json,
            )
            .await
            .map(|_report| ());
            if let Err(err) = &result
                && let Some(code) = catalog_fold_exit_code(err)
            {
                eprintln!("error: {err}");
                std::process::exit(code);
            }
            result
        }
        Command::Inspect {
            command: InspectCommand::Cstat { key },
        } => {
            let bytes = store::read_bytes(&cli.store, &key).await?;
            catalog::inspect_cstat(&bytes)
        }
        Command::Inspect {
            command: InspectCommand::Kidx { keys, entries },
        } => {
            let mut leaves = Vec::with_capacity(keys.len());
            for key in keys {
                let bytes = store::read_bytes(&cli.store, &key).await?;
                leaves.push((key, bytes));
            }
            catalog::inspect_kidx(&leaves, entries)
        }
        Command::Inspect {
            command:
                InspectCommand::Cidx {
                    key,
                    term,
                    top,
                    verify,
                    expect_blake3,
                    json,
                },
        } => {
            let source = ravel_cli::cidx::CidxSource::resolve(&cli.store, &key)?;
            let opts = ravel_cli::cidx::CidxInspectOptions {
                term,
                top: top.map(|n| usize::try_from(n).unwrap_or(usize::MAX)),
                verify,
                expect_blake3,
            };
            match ravel_cli::cidx::inspect_cidx(&source, &opts).await {
                Ok(report) => {
                    if json {
                        println!("{}", serde_json::to_string_pretty(&report)?);
                    } else {
                        print!("{}", ravel_cli::cidx::render_text(&report));
                    }
                    let code = ravel_cli::cidx::exit_code_for(&report);
                    if code != 0 {
                        if let Some(err) = report.verify.as_ref().and_then(|v| v.error.as_ref()) {
                            eprintln!("error: {err}");
                        } else {
                            eprintln!("error: blake3 differs from --expect-blake3");
                        }
                        std::process::exit(code);
                    }
                    Ok(())
                }
                Err(err) => {
                    eprintln!("error: {err}");
                    if json {
                        println!(
                            "{}",
                            serde_json::json!({
                                "error": err.to_string(),
                                "exit_code": err.exit_code(),
                            })
                        );
                    }
                    std::process::exit(err.exit_code());
                }
            }
        }
        Command::Catalog {
            command:
                CatalogCommand::Inspect {
                    tenant,
                    signal,
                    json,
                    entries,
                },
        } => {
            catalog::inspect(
                store::build_store(&cli.store)?.harness(),
                cli.store.selection(),
                &tenant,
                signal,
                json,
                entries,
            )
            .await
        }
        Command::Catalog {
            command: CatalogCommand::Verify { tenant, signal },
        } => {
            catalog::verify(
                store::build_store(&cli.store)?.harness(),
                cli.store.selection(),
                &tenant,
                signal,
            )
            .await
        }
        Command::Maintain {
            command:
                MaintainCommand::CompactBucket {
                    tenant,
                    signal,
                    shard,
                    hour,
                    dry_run,
                    no_claim,
                    late_commit_fence,
                    max_flush_lifetime,
                    l1_part_memory_target_bytes,
                    max_l1_part_bytes,
                    compaction_zstd_level,
                    emit_declared_stat_aggregates,
                    scratch,
                    tenant_kms,
                },
        } => {
            maintain::check_fence_flush_lifetime(late_commit_fence, max_flush_lifetime)?;
            let scratch = maintain::ScratchOptions {
                declared_stat_aggregates: maintain::DeclaredStatAggregates::from_emit(
                    emit_declared_stat_aggregates,
                ),
                ..scratch.options()?
            };
            maintain::compact_with_part_split_targets(
                store::build_tenant_data_store(
                    &cli.store,
                    &tenant_kms,
                    &tenant,
                    dry_run,
                    now_ns()?,
                    log,
                )
                .await?
                .maintenance(),
                cli.store.selection(),
                &tenant,
                signal,
                shard,
                hour,
                dry_run,
                max_flush_lifetime,
                l1_part_memory_target_bytes,
                max_l1_part_bytes,
                compaction_zstd_level,
                &maintain::ClaimOptions::for_invocation(no_claim)
                    .with_late_commit_fence(late_commit_fence.mode()),
                &scratch,
            )
            .await
        }
        Command::Maintain {
            command:
                MaintainCommand::CompactTenant {
                    tenant,
                    signal,
                    shards,
                    from_hour,
                    to_hour,
                    dry_run,
                    no_claim,
                    late_commit_fence,
                    max_flush_lifetime,
                    l1_part_memory_target_bytes,
                    max_l1_part_bytes,
                    input_read_concurrency,
                    bucket_concurrency,
                    merge_cursor_budget_bytes,
                    compaction_zstd_level,
                    emit_declared_stat_aggregates,
                    scratch,
                    tenant_kms,
                },
        } => {
            maintain::check_fence_flush_lifetime(late_commit_fence, max_flush_lifetime)?;
            let scratch = maintain::ScratchOptions {
                declared_stat_aggregates: maintain::DeclaredStatAggregates::from_emit(
                    emit_declared_stat_aggregates,
                ),
                merge_cursor_budget_bytes,
                ..scratch.options()?
            };
            maintain::compact_tenant(
                store::build_tenant_data_store(
                    &cli.store,
                    &tenant_kms,
                    &tenant,
                    dry_run,
                    now_ns()?,
                    log,
                )
                .await?
                .maintenance(),
                cli.store.selection(),
                &tenant,
                signal,
                shards,
                from_hour,
                to_hour,
                dry_run,
                max_flush_lifetime,
                l1_part_memory_target_bytes,
                max_l1_part_bytes,
                input_read_concurrency,
                bucket_concurrency,
                compaction_zstd_level,
                now_ns()?,
                &maintain::ClaimOptions::for_invocation(no_claim)
                    .with_late_commit_fence(late_commit_fence.mode()),
                &scratch,
            )
            .await
            .map(|_| ())
        }
        Command::Maintain {
            command:
                MaintainCommand::Sweep {
                    tenant,
                    signal,
                    shard,
                    dry_run,
                    override_orphan_breaker,
                },
        } => {
            maintain::sweep(
                store::build_store(&cli.store)?.maintenance(),
                cli.store.selection(),
                &tenant,
                signal,
                shard,
                dry_run,
                override_orphan_breaker,
            )
            .await
        }
        Command::Maintain {
            command:
                MaintainCommand::Status {
                    tenant,
                    signal,
                    shard,
                    hour,
                },
        } => {
            maintain::status(
                store::build_store(&cli.store)?.harness(),
                cli.store.selection(),
                &tenant,
                signal,
                shard,
                hour,
            )
            .await
        }
        Command::Maintain {
            command:
                MaintainCommand::Backlog {
                    tenant,
                    signal,
                    from_hour,
                    to_hour,
                    now_ns,
                    cache_file,
                    get_concurrency,
                    json,
                },
        } => {
            let now_ns = match now_ns {
                Some(now_ns) => now_ns,
                None => ravel_cli::now_ns()?,
            };
            let opts = ravel_cli::backlog::BacklogOptions {
                tenant,
                signal: signal.unwrap_or(ravel_cli::backlog::DEFAULT_SIGNAL),
                signal_defaulted: signal.is_none(),
                from_hour,
                to_hour,
                now_ns,
                cache_file,
                get_concurrency,
            };
            let backend = store::build_store(&cli.store)?.harness();
            store::require_tenant_data_present(
                cli.store.selection(),
                backend.as_ref(),
                "maintain backlog",
                &opts.tenant,
                &TenantId::new(&opts.tenant).hash(),
            )
            .await?;
            let report = ravel_cli::backlog::backlog(backend, &opts).await?;
            ravel_cli::backlog::print_report(&report, json)
        }
        Command::Maintain {
            command:
                MaintainCommand::CopyCensus {
                    tenant,
                    signal,
                    shard,
                    hour,
                    min_block_rows,
                    what_if,
                    now_ns,
                    json,
                },
        } => {
            let now_ns = match now_ns {
                Some(now_ns) => now_ns,
                None => ravel_cli::now_ns()?,
            };
            let opts = ravel_cli::copy_census::CopyCensusOptions {
                tenant,
                signal,
                shard,
                hour,
                min_block_rows,
                what_if,
                now_ns,
            };
            let backend = store::build_store(&cli.store)?.harness();
            store::require_tenant_data_present(
                cli.store.selection(),
                backend.as_ref(),
                "maintain copy-census",
                &opts.tenant,
                &TenantId::new(&opts.tenant).hash(),
            )
            .await?;
            let report = ravel_cli::copy_census::copy_census(backend, &opts).await?;
            ravel_cli::copy_census::print_report(&report, json)
        }
        Command::Maintain {
            command: MaintainCommand::AuditVersions { tenant, shards },
        } => {
            maintain::audit_versions(
                store::build_store(&cli.store)?.harness(),
                cli.store.selection(),
                &tenant,
                shards,
            )
            .await
        }
        Command::Maintain {
            command:
                MaintainCommand::VerifyCustody {
                    tenant,
                    shards,
                    versioning_aware,
                },
        } => {
            maintain::verify_custody(
                store::build_store(&cli.store)?.harness(),
                cli.store.selection(),
                &tenant,
                shards,
                versioning_aware,
            )
            .await
        }
        Command::Maintain {
            command:
                MaintainCommand::Migrate {
                    tenant,
                    signal,
                    shards,
                    target_version,
                    family,
                    budget_records,
                    no_claim,
                    late_commit_fence,
                    dry_run,
                    reencode_compaction_parts,
                    count_index_build,
                    body_paths,
                    emit_declared_stat_aggregates,
                    tenant_kms,
                },
        } => {
            let body_paths = ravel_cli::migrate_body_paths::BodyPathsSwitch::from_args(
                body_paths,
                cli.tenancy.tenant_hash_key_file.as_deref(),
            )?;
            let count_index_build = ravel_cli::reencode_index::switch_keys(
                count_index_build,
                reencode_compaction_parts,
                cli.tenancy.tenant_hash_key_file.as_deref(),
            )?
            .map(ravel_cli::reencode_index::CountIndexSwitch::new);
            let result = maintain::migrate(
                store::build_tenant_data_store(
                    &cli.store,
                    &tenant_kms,
                    &tenant,
                    dry_run,
                    now_ns()?,
                    log,
                )
                .await?
                .maintenance(),
                cli.store.selection(),
                &tenant,
                signal,
                shards,
                target_version,
                family,
                budget_records,
                maintain::MigrateSwitches {
                    dry_run,
                    reencode_compaction_parts,
                    declared_stat_aggregates: maintain::DeclaredStatAggregates::from_emit(
                        emit_declared_stat_aggregates,
                    ),
                    count_index_build,
                    body_paths,
                },
                &maintain::ClaimOptions::for_invocation(no_claim)
                    .with_late_commit_fence(late_commit_fence.mode()),
            )
            .await;
            if let Err(err) = &result
                && err.is::<maintain::MigrateCompatRefused>()
            {
                eprintln!("Error: {err}");
                std::process::exit(ravel_cli::compat::EXIT_REFUSED);
            }
            result
        }
        Command::Compat { command } => {
            use ravel_cli::compat;
            let keys = compat::load_compat_keys(cli.tenancy.tenant_hash_key_file.as_deref())?;
            let store = store::build_store(&cli.store)?.control();
            let now = now_ns()?;
            let (outcome, json) = match command {
                CompatCommand::Init {
                    baseline_major,
                    baseline_minor,
                    max_publish_lifetime,
                    json,
                } => {
                    let config = ravel_maintain::InitConfig {
                        baseline_release_major: baseline_major,
                        baseline_release_minor: baseline_minor,
                        max_publish_lifetime_ns: max_publish_lifetime,
                    };
                    (compat::init(store, keys, now, config).await?, json)
                }
                CompatCommand::Activate {
                    family,
                    version,
                    pre_baseline_processes_terminated,
                    writer_roles_can_read_compat,
                    activated_by,
                    alert_rule_tenant,
                    clock_skew_allowance,
                    json,
                } => {
                    let alert_rule_tenants = alert_rule_tenant
                        .iter()
                        .map(|hex| {
                            ravel_types::TenantHash::from_hex(hex).map_err(|e| {
                                anyhow::anyhow!("invalid --alert-rule-tenant {hex:?}: {e}")
                            })
                        })
                        .collect::<anyhow::Result<Vec<_>>>()?;
                    let args = compat::ActivateArgs {
                        family,
                        version,
                        pre_baseline_processes_terminated,
                        writer_roles_can_read_compat,
                        activated_by,
                        alert_rule_tenants,
                        clock_skew_allowance_ns: clock_skew_allowance,
                    };
                    (
                        compat::activate(
                            store,
                            keys,
                            now,
                            ravel_maintain::WritableVersions::current(),
                            args,
                        )
                        .await?,
                        json,
                    )
                }
                CompatCommand::Certify {
                    family,
                    version,
                    budget_records,
                    max_flush_lifetime,
                    t_req,
                    clock_skew_allowance,
                    json,
                } => {
                    let args = compat::CertifyArgs {
                        family,
                        version,
                        budget_records,
                        max_flush_lifetime_ns: max_flush_lifetime,
                        t_req_ns: t_req,
                        clock_skew_allowance_ns: clock_skew_allowance,
                    };
                    (compat::certify(store, keys, now, args).await?, json)
                }
                CompatCommand::Verify {
                    family,
                    clock_skew_allowance,
                    json,
                } => (
                    compat::verify(store, keys, now, family, clock_skew_allowance).await?,
                    json,
                ),
                CompatCommand::Status { json } => (compat::status(store, keys).await?, json),
            };
            outcome.emit(json);
            if outcome.exit_code != compat::EXIT_OK {
                std::process::exit(outcome.exit_code);
            }
            Ok(())
        }
        Command::Cluster { command } => {
            let code = run_cluster(command, &cli.store, &cli.tenancy).await?;
            if code != 0 {
                std::process::exit(code);
            }
            Ok(())
        }
        Command::Store {
            command: StoreCommand::Qualify { list_page_size },
        } => {
            let run_id = uuid::Uuid::new_v4();
            ravel_cli::qualify::qualify_built(
                store::build_store_handle(&cli.store, Some(list_page_size))?,
                cli.store.backend_identity(),
                &run_id.to_string(),
                list_page_size,
            )
            .await
        }
        Command::Store {
            command:
                StoreCommand::VerifyProtection {
                    expected_noncurrent_days,
                    expect_replication,
                },
        } => {
            let expectations = store::ProtectionExpectations {
                expected_noncurrent_days,
                expect_replication,
            };
            let outcome = match store::build_store_handle(&cli.store, None) {
                Ok(built) => store::verify_protection(&built, expectations).await,
                Err(err) => store::verify_protection_unreachable(&err, expectations),
            };
            if let Err(err) =
                store::write_verify_protection(&mut std::io::stdout().lock(), &outcome)
            {
                eprintln!("error: could not write the verify-protection report: {err}");
                std::process::exit(store::VERIFY_PROTECTION_UNKNOWN);
            }
            if outcome.exit_code != store::VERIFY_PROTECTION_PASS {
                std::process::exit(outcome.exit_code);
            }
            Ok(())
        }
        Command::Store {
            command: StoreCommand::Inventory(args),
        } => {
            ravel_cli::store_inventory::run(
                store::build_store(&cli.store)?.harness(),
                cli.store.selection(),
                &args,
                ravel_cli::now_ns()?,
                &mut std::io::stdout(),
            )
            .await
        }
        Command::Store {
            command: StoreCommand::ProbeCreate(args),
        } => {
            let stop = async {
                if tokio::signal::ctrl_c().await.is_err() {
                    // No handler: Ctrl-C ends the process as it would without.
                    std::future::pending::<()>().await;
                }
            };
            let code = ravel_cli::store_probe::run(
                &cli.store,
                &args,
                stop,
                &mut std::io::stderr(),
                &mut std::io::stdout(),
            )
            .await?;
            if code != ravel_cli::store_probe::EXIT_DECIDED {
                std::process::exit(code);
            }
            Ok(())
        }
        Command::Cost { command } => ravel_cli::cost_ledger::run(&command, &mut std::io::stdout()),
        Command::Hold {
            command:
                HoldCommand::Set {
                    tenant,
                    scope,
                    signal,
                    shard,
                    reason,
                },
        } => {
            hold::set(
                store::build_store(&cli.store)?.control(),
                &tenant,
                scope,
                signal,
                shard,
                &reason,
            )
            .await
        }
        Command::Hold {
            command:
                HoldCommand::Clear {
                    tenant,
                    scope,
                    signal,
                    shard,
                },
        } => {
            hold::clear(
                store::build_store(&cli.store)?.control(),
                &tenant,
                scope,
                signal,
                shard,
            )
            .await
        }
        Command::Hold {
            command: HoldCommand::List { tenant },
        } => hold::list(store::build_store(&cli.store)?.control(), &tenant).await,
        Command::Erase {
            command:
                EraseCommand::Submit {
                    tenant,
                    signal,
                    matchers,
                    plaintext_matchers,
                    window_start_ns,
                    window_end_ns,
                    reason,
                    request_id,
                    ipcrypt_config,
                },
        } => {
            let matchers = matchers
                .iter()
                .map(|m| ravel_cli::erase::parse_matcher(m))
                .collect::<anyhow::Result<Vec<_>>>()?;
            let plaintext = plaintext_matchers
                .iter()
                .map(|m| ravel_cli::erase::parse_matcher(m))
                .collect::<anyhow::Result<Vec<_>>>()?;
            let request_id = match request_id {
                Some(s) => uuid::Uuid::parse_str(&s)
                    .map_err(|_| anyhow::anyhow!("--request-id {s:?} is not a valid UUID"))?,
                None => uuid::Uuid::new_v4(),
            };
            let ipcrypt = ravel_cli::ipcrypt::IpcryptPolicy::from_flags(
                ipcrypt_config.as_deref(),
                cli.tenancy.tenant_hash_key_file.as_deref(),
                cli.tenancy.tenant_hash_unkeyed,
            )?;
            ravel_cli::erase::submit_with_ipcrypt(
                store::build_store(&cli.store)?.control(),
                &ipcrypt,
                &tenant,
                signal,
                matchers,
                plaintext,
                window_start_ns,
                window_end_ns,
                reason,
                request_id,
                now_ns()?,
                &top_level_flags(&cli.store, &cli.tenancy, &|var| {
                    std::env::var_os(var).is_some()
                }),
                &mut std::io::stdout(),
                &mut std::io::stderr(),
            )
            .await
            .map(|_| ())
        }
        Command::Ipcrypt { command } => match command {
            IpcryptCommand::Encrypt {
                tenant,
                variant,
                epoch,
                values,
            } => run_ipcrypt_transform(
                &cli.tenancy,
                &tenant,
                variant,
                epoch,
                ravel_cli::ipcrypt::Direction::Encrypt,
                &values,
            ),
            IpcryptCommand::Decrypt {
                tenant,
                variant,
                epoch,
                values,
            } => run_ipcrypt_transform(
                &cli.tenancy,
                &tenant,
                variant,
                epoch,
                ravel_cli::ipcrypt::Direction::Decrypt,
                &values,
            ),
            IpcryptCommand::SetPolicy { ipcrypt_config } => {
                let policy = ravel_cli::ipcrypt::IpcryptPolicy::from_flags(
                    Some(ipcrypt_config.as_path()),
                    cli.tenancy.tenant_hash_key_file.as_deref(),
                    cli.tenancy.tenant_hash_unkeyed,
                )?;
                ravel_cli::ipcrypt::set_policy(
                    store::build_store(&cli.store)?.control().as_ref(),
                    &policy,
                    &mut std::io::stdout(),
                )
                .await
                .map(|_| ())
            }
        },
        Command::Erase {
            command:
                EraseCommand::Status {
                    tenant,
                    signal,
                    request_id,
                },
        } => {
            let request_id = match request_id {
                Some(s) => Some(
                    uuid::Uuid::parse_str(&s)
                        .map_err(|_| anyhow::anyhow!("--request-id {s:?} is not a valid UUID"))?,
                ),
                None => None,
            };
            ravel_cli::erase::status(
                store::build_store(&cli.store)?.control(),
                &tenant,
                signal,
                request_id,
            )
            .await
        }
        Command::Erase {
            command:
                EraseCommand::Verify {
                    tenant,
                    signal,
                    request_id,
                    shards,
                    json,
                },
        } => {
            let request_id = uuid::Uuid::parse_str(&request_id)
                .map_err(|_| anyhow::anyhow!("--request-id {request_id:?} is not a valid UUID"))?;
            let report = ravel_cli::erase::verify(
                store::build_store(&cli.store)?.harness(),
                &tenant,
                signal,
                request_id,
                shards,
                now_ns()?,
            )
            .await;
            ravel_cli::erase::write_verify_report(&mut std::io::stdout().lock(), &report, json)?;
            if report.exit_code != ravel_cli::erase::VERIFY_EXIT_VERIFIED {
                std::process::exit(report.exit_code);
            }
            Ok(())
        }
        Command::Agents { command } => run_agents(command, &cli.store, &cli.tenancy).await,
        Command::Idem {
            command: IdemCommand::Inspect { key },
        } => {
            let report = idem::inspect(store::build_store(&cli.store)?.control(), &key).await?;
            println!("{report}");
            Ok(())
        }
        Command::Tenancy {
            command: TenancyCommand::Show {
                tenant_hash_key_file,
            },
        } => {
            let report = tenancy::show(
                store::build_store(&cli.store)?.control(),
                tenant_hash_key_file.as_deref(),
            )
            .await?;
            print!("{report}");
            Ok(())
        }
        Command::Tenancy {
            command: TenancyCommand::Resolve { tenant },
        } => {
            let configured = tenancy::configured_scheme_from_flags(
                cli.tenancy.tenant_hash_key_file.as_deref(),
                cli.tenancy.tenant_hash_unkeyed,
            )?;
            let scheme = tenancy::resolve_scheme(
                store::build_store(&cli.store)?.control().as_ref(),
                configured,
            )
            .await?;
            println!("{}", tenancy::resolve(&scheme, &tenant));
            Ok(())
        }
        Command::Provision {
            command:
                ProvisionCommand::Adopt {
                    tenant,
                    shards,
                    signal,
                },
        } => {
            ravel_cli::provision::adopt(
                store::build_store(&cli.store)?.control(),
                &tenant,
                shards,
                signal,
                now_ns()?,
            )
            .await
        }
        Command::Provision {
            command:
                ProvisionCommand::Reshard {
                    tenant,
                    signal,
                    shard_count,
                    lead_hours,
                },
        } => {
            ravel_cli::provision::reshard(
                store::build_store(&cli.store)?.control(),
                &tenant,
                signal,
                shard_count,
                lead_hours,
                now_ns()?,
            )
            .await
        }
        Command::TypedAttrColumn {
            command: TypedAttrColumnCommand::Show { tenant },
        } => {
            ravel_cli::typed_attr_column::show(store::build_store(&cli.store)?.control(), &tenant)
                .await
        }
        Command::ClusteringKey {
            command: ClusteringKeyCommand::Show { tenant },
        } => {
            ravel_cli::storage_layout::clustering_key_show(
                store::build_store(&cli.store)?.control(),
                &tenant,
            )
            .await
        }
        Command::ClusteringKey {
            command:
                ClusteringKeyCommand::Set {
                    tenant,
                    columns,
                    bucket_width,
                    rollout,
                },
        } => {
            ravel_cli::storage_layout::clustering_key_set(
                store::build_store(&cli.store)?.control(),
                &tenant,
                columns,
                bucket_width,
                rollout.write(),
                now_ns()?,
            )
            .await
        }
        Command::ClusteringKey {
            command: ClusteringKeyCommand::Clear { tenant, rollout },
        } => {
            ravel_cli::storage_layout::clustering_key_clear(
                store::build_store(&cli.store)?.control(),
                &tenant,
                rollout.write(),
                now_ns()?,
            )
            .await
        }
        Command::BloomScope {
            command: BloomScopeCommand::Show { tenant },
        } => {
            ravel_cli::storage_layout::bloom_scope_show(
                store::build_store(&cli.store)?.control(),
                &tenant,
            )
            .await
        }
        Command::BloomScope {
            command:
                BloomScopeCommand::Set {
                    tenant,
                    scope,
                    rollout,
                },
        } => {
            ravel_cli::storage_layout::bloom_scope_set(
                store::build_store(&cli.store)?.control(),
                &tenant,
                scope,
                rollout.write(),
                now_ns()?,
            )
            .await
        }
        Command::BodyPath { command } => {
            let stores = store::build_store(&cli.store)?;
            let store = stores.control();
            let out = &mut std::io::stdout();
            match command {
                BodyPathCommand::Suggest {
                    tenant,
                    start,
                    end,
                    max_objects,
                    max_records,
                    top,
                    json,
                    shards,
                    max_ingest_lag,
                } => {
                    ravel_cli::body_path_suggest::suggest_to(
                        stores.harness(),
                        cli.store.selection(),
                        &ravel_cli::body_path_suggest::SuggestOptions {
                            tenant,
                            start_ns: start,
                            end_ns: end,
                            max_objects,
                            max_records,
                            top,
                            json,
                            shards,
                            max_ingest_lag_ns: max_ingest_lag,
                        },
                        &top_level_flags(&cli.store, &cli.tenancy, &|var| {
                            std::env::var_os(var).is_some()
                        }),
                        now_ns()?,
                        out,
                    )
                    .await
                }
                BodyPathCommand::Declare {
                    tenant,
                    path,
                    ty,
                    name,
                    readers_rolled_out,
                } => {
                    let declared = ravel_catalog::DeclaredBodyPath {
                        path: path.keys()?,
                        ty: ravel_cli::body_path::parse_type(&ty)?,
                        name,
                    };
                    let write = if readers_rolled_out {
                        ravel_catalog::StorageLayoutWrite::ReadersRolledOut
                    } else {
                        ravel_catalog::StorageLayoutWrite::Disabled
                    };
                    ravel_cli::body_path::declare_to(
                        store,
                        &tenant,
                        declared,
                        write,
                        now_ns()?,
                        out,
                    )
                    .await
                }
                BodyPathCommand::List { tenant } => {
                    ravel_cli::body_path::list_to(store, &tenant, out).await
                }
                BodyPathCommand::Remove { tenant, name } => {
                    ravel_cli::body_path::remove_to(store, &tenant, &name, now_ns()?, out).await
                }
            }
        }
        Command::TypedAttrColumn {
            command:
                TypedAttrColumnCommand::Set {
                    tenant,
                    columns,
                    from_mapping,
                    key_index,
                    no_key_index,
                    index_trace_id,
                    readers_rolled_out,
                },
        } => {
            let key_index = ravel_cli::typed_attr_column::KeyIndexSpec {
                columns: key_index_columns(key_index, no_key_index),
                index_trace_id,
                write: if readers_rolled_out {
                    ravel_catalog::StorageLayoutWrite::ReadersRolledOut
                } else {
                    ravel_catalog::StorageLayoutWrite::Disabled
                },
            };
            match from_mapping {
                Some(mapping_path) => {
                    ravel_cli::typed_attr_column::set_from_mapping(
                        store::build_store(&cli.store)?.control(),
                        &tenant,
                        &mapping_path,
                        &key_index,
                        now_ns()?,
                    )
                    .await
                }
                None => {
                    ravel_cli::typed_attr_column::set(
                        store::build_store(&cli.store)?.control(),
                        &tenant,
                        &columns,
                        &key_index,
                        now_ns()?,
                    )
                    .await
                }
            }
        }
        Command::GcConfig {
            command: GcConfigCommand::Show {},
        } => ravel_cli::gc_config::show(store::build_store(&cli.store)?.control()).await,
        Command::GcConfig {
            command:
                GcConfigCommand::Set {
                    protection_horizon,
                    grace,
                    max_query_duration,
                    max_flush_lifetime,
                    clock_skew_allowance,
                    head_cache_ttl,
                },
        } => {
            ravel_cli::gc_config::set(
                store::build_store(&cli.store)?.control(),
                &protection_horizon,
                &grace,
                &max_query_duration,
                &max_flush_lifetime,
                clock_skew_allowance.as_deref(),
                head_cache_ttl.as_deref(),
                now_ns()?,
            )
            .await
        }
        Command::Tenant {
            command:
                TenantCommand::Token {
                    command:
                        TenantTokenCommand::Upsert {
                            deployment_key_file,
                            token,
                            tenant,
                            managed_by,
                        },
                },
        } => {
            tenant_token::upsert(
                store::build_store(&cli.store)?.control(),
                &deployment_key_file,
                token.as_bytes(),
                &tenant,
                &managed_by,
                now_ns()?,
            )
            .await
        }
        Command::Tenant {
            command:
                TenantCommand::Token {
                    command:
                        TenantTokenCommand::Revoke {
                            deployment_key_file,
                            tenant,
                        },
                },
        } => {
            tenant_token::revoke(
                store::build_store(&cli.store)?.control(),
                &deployment_key_file,
                &tenant,
                now_ns()?,
            )
            .await
        }
        Command::Tenant {
            command:
                TenantCommand::Token {
                    command:
                        TenantTokenCommand::List {
                            deployment_key_file,
                        },
                },
        } => {
            let report = tenant_token::list(
                store::build_store(&cli.store)?.control(),
                &deployment_key_file,
            )
            .await?;
            print!("{report}");
            Ok(())
        }
        Command::Tenant {
            command:
                TenantCommand::ParquetGrant {
                    command:
                        TenantParquetGrantCommand::Add {
                            tenant,
                            location,
                            profile,
                        },
                },
        } => {
            ravel_cli::parquet_grant::add(
                store::build_store(&cli.store)?.control(),
                cli.parquet_profiles.as_deref(),
                &tenant,
                &location,
                &profile,
                "ravel-cli",
                now_ns()?,
            )
            .await
        }
        Command::Tenant {
            command:
                TenantCommand::ParquetGrant {
                    command: TenantParquetGrantCommand::Remove { tenant, location },
                },
        } => {
            ravel_cli::parquet_grant::remove(
                store::build_store(&cli.store)?.control(),
                &tenant,
                &location,
            )
            .await
        }
        Command::Tenant {
            command:
                TenantCommand::ParquetGrant {
                    command: TenantParquetGrantCommand::Ls { tenant },
                },
        } => ravel_cli::parquet_grant::ls(store::build_store(&cli.store)?.control(), &tenant).await,
        Command::Parquet {
            command: ParquetCommand::Ls { tenant, table },
        } => {
            ravel_cli::parquet::ls(
                store::build_store(&cli.store)?.harness(),
                &tenant,
                table.as_deref(),
            )
            .await
        }
        Command::Parquet {
            command: ParquetCommand::Sweep { tenant, grace },
        } => {
            ravel_cli::parquet::sweep(
                store::build_store(&cli.store)?.maintenance(),
                &tenant,
                &grace,
                now_ns()?,
            )
            .await
        }
        Command::Parquet {
            command:
                ParquetCommand::Repair {
                    tenant,
                    table,
                    stray,
                    delete,
                    delete_version,
                    include_reserved_names,
                },
        } => {
            use ravel_cli::parquet::RepairAction;
            let store = store::build_store(&cli.store)?.maintenance();
            // clap makes `--stray` and `--table` exclusive and requires one.
            match table.filter(|_| !stray) {
                None => {
                    ravel_cli::parquet::repair_stray(store, &tenant, delete, include_reserved_names)
                        .await
                }
                Some(table) => {
                    let action = match (delete, delete_version) {
                        (_, Some(version)) => RepairAction::DeleteVersion(version),
                        (true, None) => RepairAction::DeleteFlagged,
                        (false, None) => RepairAction::List,
                    };
                    ravel_cli::parquet::repair(store, &tenant, &table, action).await
                }
            }
        }
        Command::Cache {
            command: CacheCommand::ReclaimLegacy { cache_dir, apply },
        } => cache_reclaim_legacy(&cache_dir, apply),
        Command::Load {
            parquet,
            tenant,
            mapping,
            signal,
            shards,
            batch_rows,
            skip_rows,
            read_cursors,
            pipeline_depth,
            max_inflight_flushes,
            decode_queue_batches,
            decode_workers,
            target_bytes,
            max_flush_delay,
            ack_margin,
            zstd_level,
            group_target_blocks,
            chunk_order,
            page_choice,
            emit_declared_stat_aggregates,
            load_memory_bytes,
            fold_after_load,
            ipcrypt_config,
            ingest_hour_stride,
            ingest_hour_start,
        } => {
            let ingest_hour_stride =
                ingest_hour_stride
                    .zip(ingest_hour_start)
                    .map(
                        |(stride_hours, start_hour)| ravel_cli::load::IngestHourStride {
                            stride_hours,
                            start_hour,
                        },
                    );
            let ipcrypt = ravel_cli::ipcrypt::IpcryptPolicy::from_flags(
                ipcrypt_config.as_deref(),
                cli.tenancy.tenant_hash_key_file.as_deref(),
                cli.tenancy.tenant_hash_unkeyed,
            )?;
            let profile = ravel_cli::cli_profiling::ProfileSession::from_env("ravel-cli-load");
            let result = ravel_cli::load::run(
                store::build_store(&cli.store)?.ingest(),
                &parquet,
                &tenant,
                &mapping,
                signal,
                shards,
                batch_rows,
                skip_rows,
                read_cursors,
                pipeline_depth,
                max_inflight_flushes,
                decode_queue_batches,
                decode_workers,
                target_bytes,
                max_flush_delay,
                ack_margin,
                zstd_level,
                group_target_blocks,
                chunk_order.unwrap_or_default(),
                page_choice,
                ravel_cli::load::DeclaredStatAggregates::from_emit(emit_declared_stat_aggregates),
                load_memory_bytes,
                fold_after_load,
                &ipcrypt,
                ingest_hour_stride,
                now_ns()?,
            )
            .await;
            profile.finish();
            if let Err(err) = &result
                && err
                    .downcast_ref::<ravel_cli::load::IngestHourStrideRefused>()
                    .is_some()
            {
                eprintln!("error: {err}");
                std::process::exit(ravel_cli::load::INGEST_HOUR_STRIDE_REFUSED_EXIT);
            }
            result
        }
        Command::Export {
            signal,
            tenant,
            start,
            end,
            parquet,
            mapping,
            shards,
            max_ingest_lag,
            parquet_bloom_columns,
        } => {
            let bloom = ravel_cli::export::BloomColumns::from_flag(parquet_bloom_columns)?;
            ravel_cli::export::run(
                store::build_store(&cli.store)?.harness(),
                cli.store.selection(),
                &tenant,
                signal,
                start,
                end,
                &mapping,
                &parquet,
                shards,
                max_ingest_lag,
                now_ns()?,
                &bloom,
            )
            .await
        }
        #[cfg(feature = "sql-explain")]
        Command::Sql {
            command:
                SqlCommand::Explain {
                    tenant,
                    sql,
                    analyze,
                    unaudited,
                    start,
                    end,
                    shards,
                    max_ingest_lag,
                    deadline,
                    max_rows,
                    sql_partitions,
                    sql_aggregate_partitions,
                    sql_max_query_bytes,
                },
        } => {
            let opts = ravel_cli::sql_explain::ExplainOptions {
                tenant,
                sql,
                analyze,
                unaudited,
                start_ns: start,
                end_ns: end,
                shards,
                max_ingest_lag_ns: max_ingest_lag,
                deadline,
                max_rows,
                sql_partitions,
                sql_aggregate_partitions,
                sql_max_query_bytes,
            };
            ravel_cli::sql_explain::run(
                store::build_store(&cli.store)?.query(),
                cli.store.selection(),
                &opts,
                now_ns()?,
                &mut std::io::stdout(),
            )
            .await
        }
    }
}

/// Human-readable name for a known section kind, for the `sections:`
/// listing. Falls back to "UNKNOWN" for any kind not in the frozen set above,
/// matching how readers must skip unknown kinds rather than reject them.
fn section_kind_name(kind: u32) -> &'static str {
    match kind {
        SECTION_KIND_LABEL_DICT => "LABEL_DICT",
        SECTION_KIND_SERIES_TABLE => "SERIES_TABLE",
        SECTION_KIND_TS_PAGES => "TS_PAGES",
        SECTION_KIND_VAL_PAGES => "VAL_PAGES",
        SECTION_KIND_SERIES_IDS => "SERIES_IDS",
        SECTION_KIND_SERIES_META => "SERIES_META",
        SECTION_KIND_HIST_PAGES => "HIST_PAGES",
        SECTION_KIND_SERIES_IDX => "SERIES_IDX",
        SECTION_KIND_SERIES_META_CHUNKS => "SERIES_META_CHUNKS",
        SECTION_KIND_EXEMPLARS => "EXEMPLARS",
        _ => "UNKNOWN",
    }
}

/// Human-readable name for a `ravel_segment::ResetHint`, matching
/// Prometheus's four reset-hint states.
fn reset_hint_name(hint: ravel_segment::ResetHint) -> &'static str {
    match hint {
        ravel_segment::ResetHint::Unknown => "UNKNOWN",
        ravel_segment::ResetHint::Yes => "YES",
        ravel_segment::ResetHint::No => "NO",
        ravel_segment::ResetHint::Gauge => "GAUGE",
    }
}

fn format_spans(spans: &[ravel_segment::HistogramSpan]) -> String {
    spans
        .iter()
        .map(|s| format!("({}, {})", s.offset, s.length))
        .collect::<Vec<_>>()
        .join(",")
}

fn format_f64_list(values: &[f64]) -> String {
    values
        .iter()
        .map(f64::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

fn format_u64_list(values: &[u64]) -> String {
    values
        .iter()
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

/// Absolute `[start, start+len)` slice of `bytes`, for the ranges
/// `plan_ranges_v3` computes (already section-bounds-checked; this only
/// guards the final slice against the object's own total size).
fn absolute_range(bytes: &[u8], range: (u64, u64)) -> anyhow::Result<&[u8]> {
    let start = usize::try_from(range.0)?;
    let end = start
        .checked_add(usize::try_from(range.1)?)
        .ok_or_else(|| anyhow::anyhow!("byte range overflows"))?;
    bytes
        .get(start..end)
        .ok_or_else(|| anyhow::anyhow!("byte range is out of bounds"))
}

/// Prints one decoded histogram record:
/// scale, zero bucket, count, sum, reset_hint, then per-side spans and
/// bucket counts. A histogram series can hold more than one sample
/// (`sample_count` in its SERIES_META row), so this is called once per
/// decoded `HistogramSample`, indexed within its series.
fn print_histogram_sample(index: usize, sample: &ravel_segment::HistogramSample) {
    let value = &sample.value;
    let custom_values = match &value.custom_values {
        Some(bounds) => format!(" custom_values=[{}]", format_f64_list(bounds)),
        None => String::new(),
    };
    let sum = value
        .sum
        .map(|s| s.to_string())
        .unwrap_or_else(|| "none".to_string());
    println!(
        "    hist[{index}]: ts_ns={} scale={} zero_threshold={} sum={} reset_hint={}{}",
        sample.ts_ns,
        value.scale,
        value.zero_threshold,
        sum,
        reset_hint_name(value.reset_hint),
        custom_values
    );
    match &value.counts {
        ravel_segment::HistogramCounts::Int {
            zero_count,
            count,
            positive,
            negative,
        } => {
            println!("      count_kind=INT zero_count={zero_count} count={count}");
            println!(
                "      positive: spans=[{}] counts=[{}]",
                format_spans(&value.positive_spans),
                format_u64_list(positive)
            );
            println!(
                "      negative: spans=[{}] counts=[{}]",
                format_spans(&value.negative_spans),
                format_u64_list(negative)
            );
        }
        ravel_segment::HistogramCounts::Float {
            zero_count,
            count,
            positive,
            negative,
        } => {
            println!("      count_kind=FLOAT zero_count={zero_count} count={count}");
            println!(
                "      positive: spans=[{}] counts=[{}]",
                format_spans(&value.positive_spans),
                format_f64_list(positive)
            );
            println!(
                "      negative: spans=[{}] counts=[{}]",
                format_spans(&value.negative_spans),
                format_f64_list(negative)
            );
        }
    }
}

fn segment_inspect(bytes: &[u8]) -> anyhow::Result<()> {
    let limits = ravel_segment::ReaderLimits::default();
    let location = ravel_segment::open_from_full(bytes, limits)
        .map_err(|err| anyhow::anyhow!("failed to parse segment: {err}"))?;
    let footer = &location.footer;

    println!("total_size: {}", location.total_size);
    println!("trailer_offset: {}", location.trailer_offset);
    println!("version: {}", location.version);
    println!("footer_offset: {}", location.footer_offset);
    println!("tenant_hash: {}", hex::encode(&footer.tenant_hash));
    println!("shard: {}", footer.shard);
    println!("writer_id: {}", footer.writer_id);
    println!("writer_epoch: {}", footer.writer_epoch);
    println!("writer_seq: {}", footer.writer_seq);
    println!("min_event_ts_ns: {}", footer.min_event_ts_ns);
    println!("max_event_ts_ns: {}", footer.max_event_ts_ns);
    println!("min_ingest_ts_ns: {}", footer.min_ingest_ts_ns);
    println!("max_ingest_ts_ns: {}", footer.max_ingest_ts_ns);
    println!("sample_count: {}", footer.sample_count);
    println!("series_count (footer): {}", footer.series_count);
    println!("base_created_unix_ns: {}", footer.base_created_unix_ns);
    println!("level: {}", footer.level);
    println!("input_set_hash: {}", hex::encode(&footer.input_set_hash));
    println!("part_index: {}", footer.part_index);
    println!("sections:");
    for section in &footer.sections {
        println!(
            "  kind={} name={} offset={} len={} uncompressed_len={} comp={:?}",
            section.kind,
            section_kind_name(section.kind),
            section.offset,
            section.len,
            section.uncompressed_len,
            section.comp
        );
    }

    segment_inspect_catalog(bytes, &location, limits)
}

/// Catalog decode and print (docs/segment-format.md), for every version in the
/// reader window. The run-major catalog is decoded over the whole object
/// (folding the chunked SERIES_META, or the whole SERIES_META below the
/// sparse threshold), and each series prints its per-run provenance and page
/// ranges. `schema_count` is derived from the decoded label sets (distinct
/// name-only tuples, first-appearance order), the same "(derived)" caveat the
/// pre-v5 inspector carried. Histogram runs decode their HIST/TS pages and
/// print every record's full field detail. EXEMPLARS (ADR-0047) is optional
/// and printed last, since it is object-wide rather than per series.
fn segment_inspect_catalog(
    bytes: &[u8],
    location: &ravel_segment::FooterLocation,
    limits: ravel_segment::ReaderLimits,
) -> anyhow::Result<()> {
    let footer = &location.footer;
    let entries = ravel_segment::decode_catalog_v5(footer, location.version, bytes, limits)
        .map_err(|err| anyhow::anyhow!("failed to decode series catalog: {err}"))?;

    let mut schemas: Vec<Vec<String>> = Vec::new();
    for entry in &entries {
        let names: Vec<String> = entry.entry.labels.iter().map(|l| l.name.clone()).collect();
        if !schemas.contains(&names) {
            schemas.push(names);
        }
    }
    println!("schema_count (derived): {}", schemas.len());
    for (i, schema) in schemas.iter().enumerate() {
        println!("  schema[{i}]: {}", schema.join(","));
    }

    println!("series_count (decoded): {}", entries.len());

    let selected: Vec<&ravel_segment::SeriesEntryV4> = entries.iter().collect();
    let ranges = ravel_segment::plan_ranges_v4(footer, &selected)
        .map_err(|err| anyhow::anyhow!("failed to plan page ranges: {err}"))?;

    println!("series:");
    for entry in &entries {
        let labels_str = entry
            .entry
            .labels
            .iter()
            .map(|l| format!("{}={}", l.name, l.value))
            .collect::<Vec<_>>()
            .join(",");
        println!(
            "  series_id={} labels={} sample_count={} min_ts_ns={} max_ts_ns={} \
             value_kind={} run_count={}",
            hex::encode(entry.entry.series_id.0),
            labels_str,
            entry.entry.sample_count,
            entry.entry.min_ts_ns,
            entry.entry.max_ts_ns,
            entry.entry.value_kind.wire_name(),
            entry.runs.len(),
        );
        for (run_index, run) in entry.runs.iter().enumerate() {
            let range = ranges
                .iter()
                .find(|p| p.series_id == entry.entry.series_id && p.run_index == run_index)
                .ok_or_else(|| anyhow::anyhow!("no planned range for run {run_index}"))?;
            match entry.entry.value_kind {
                ravel_segment::ValueKind::Scalar | ravel_segment::ValueKind::DeltaScalar => {
                    println!(
                        "    run[{run_index}] created_unix_ns={} writer_epoch={} \
                         writer_seq={} sample_count={} ts_range=[{}, {}) val_range=[{}, {})",
                        run.created_unix_ns,
                        run.writer_epoch,
                        run.writer_seq,
                        run.sample_count,
                        range.ts_range.0,
                        range.ts_range.0.saturating_add(range.ts_range.1),
                        range.val_range.0,
                        range.val_range.0.saturating_add(range.val_range.1),
                    );
                }
                ravel_segment::ValueKind::Histogram | ravel_segment::ValueKind::DeltaHistogram => {
                    println!(
                        "    run[{run_index}] created_unix_ns={} writer_epoch={} \
                         writer_seq={} sample_count={} ts_range=[{}, {}) hist_range=[{}, {})",
                        run.created_unix_ns,
                        run.writer_epoch,
                        run.writer_seq,
                        run.sample_count,
                        range.ts_range.0,
                        range.ts_range.0.saturating_add(range.ts_range.1),
                        range.hist_range.0,
                        range.hist_range.0.saturating_add(range.hist_range.1),
                    );
                    let ts_bytes = absolute_range(bytes, range.ts_range)?;
                    let hist_bytes = absolute_range(bytes, range.hist_range)?;
                    let samples = ravel_segment::decode_run_histogram_pages(
                        &entry.entry.series_id,
                        run,
                        ts_bytes,
                        hist_bytes,
                        limits,
                    )
                    .map_err(|err| anyhow::anyhow!("failed to decode histogram pages: {err}"))?;
                    for (i, sample) in samples.iter().enumerate() {
                        print_histogram_sample(i, sample);
                    }
                }
            }
        }
    }

    print_exemplars(bytes, footer, limits)?;

    Ok(())
}

/// EXEMPLARS is optional (ADR-0047): absent means no exemplars were attached
/// to this object, not an empty section, so `decode_exemplars_section`
/// returns an empty list either way and there is nothing else to
/// distinguish here.
fn print_exemplars(
    bytes: &[u8],
    footer: &Footer,
    limits: ravel_segment::ReaderLimits,
) -> anyhow::Result<()> {
    let Some(exemplars_section) = footer
        .sections
        .iter()
        .find(|s| s.kind == SECTION_KIND_EXEMPLARS)
    else {
        println!("exemplar_count: 0");
        return Ok(());
    };
    let label_dict_section = footer
        .sections
        .iter()
        .find(|s| s.kind == SECTION_KIND_LABEL_DICT)
        .ok_or_else(|| anyhow::anyhow!("EXEMPLARS present without LABEL_DICT"))?;
    let label_dict_bytes =
        absolute_range(bytes, (label_dict_section.offset, label_dict_section.len))?;
    let exemplars_bytes = absolute_range(bytes, (exemplars_section.offset, exemplars_section.len))?;
    let exemplars =
        ravel_segment::decode_exemplars_section(footer, label_dict_bytes, exemplars_bytes, limits)
            .map_err(|err| anyhow::anyhow!("failed to decode exemplars: {err}"))?;

    println!("exemplar_count: {}", exemplars.len());
    for (i, ex) in exemplars.iter().enumerate() {
        let attrs = ex
            .attrs
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join(",");
        println!(
            "  exemplar[{i}]: series_index={} ts_ns={} value={} trace_id={} span_id={} attrs={}",
            ex.series_index,
            ex.ts_ns,
            ex.value,
            hex::encode(ex.trace_id),
            hex::encode(ex.span_id),
            attrs
        );
    }
    Ok(())
}

/// Human-readable name for a known RLOG section kind (docs/log-segment-format.md).
fn rlog_section_kind_name(kind: u32) -> &'static str {
    match kind {
        kind::STREAM_DIR => "STREAM_DIR",
        kind::FIELD_DIR => "FIELD_DIR",
        kind::BLOCKS => "BLOCKS",
        kind::SKIP_IDX => "SKIP_IDX",
        kind::BLOOM => "BLOOM",
        kind::POSTINGS => "POSTINGS",
        kind::PAGE_DIR => "PAGE_DIR",
        kind::KEY_IDX => "KEY_IDX",
        _ => "UNKNOWN",
    }
}

/// Human-readable name for a section `comp` tag (0=none, 2=zstd).
fn rlog_comp_name(comp: u8) -> &'static str {
    match comp {
        COMP_NONE => "none",
        COMP_ZSTD => "zstd",
        _ => "unknown",
    }
}

/// Human-readable name for a field/stat [`FieldType`] (docs/log-segment-format.md
/// FIELD_DIR type byte: 1=str 2=i64 3=f64 4=bool 5=bytes).
fn rlog_field_type_name(ty: FieldType) -> &'static str {
    match ty {
        FieldType::Str => "str",
        FieldType::I64 => "i64",
        FieldType::F64 => "f64",
        FieldType::Bool => "bool",
        FieldType::Bytes => "bytes",
    }
}

/// Prints the numeric stats attached to a skip-index entry, one per line.
///
/// Under RLOG v3 (ADR-0095) `min_bits`/`max_bits` bound the value each row
/// *resolves* for the column's attribute name -- the row's resource and scope
/// layers overridden by its own attributes -- and `null_count` counts every row
/// whose resolved value for that name is of another type, or which resolves it
/// to nothing. So a stat's bounds can legitimately exclude a value that is
/// sitting in the same column's value page, can cover a value that is in no
/// value page at all (a name the rows resolve off their stream), and can appear
/// on a block that has no page for the column whatsoever. `null_count` can
/// likewise exceed the FIELD_DIR `null_count` printed below, which still counts
/// raw column presence.
fn rlog_print_stats(stats: &[NumStat]) {
    for st in stats {
        println!(
            "    stat column_id={} type={} min_bits={} max_bits={} null_count={} has_nan={} \
             resolved_min={} resolved_max={}",
            st.column_id,
            rlog_field_type_name(st.ty),
            st.min_bits,
            st.max_bits,
            st.null_count,
            st.has_nan,
            rlog_stat_value(st.ty, st.min_bits),
            rlog_stat_value(st.ty, st.max_bits),
        );
    }
}

/// Decodes a NumStat `min_bits`/`max_bits` bit pattern to its typed value for
/// display. Under RLOG v3 (ADR-0095) this is the resolved merged-view bound an
/// operator reasons about when a range prune keeps or drops a block, so the
/// inspector prints it decoded next to the raw bits rather than leaving an
/// operator to reinterpret an `i64`-as-`u64` or an `f64::to_bits` pattern by
/// hand. A NumStat only ever carries a numeric type; the string arms are
/// defensive and never reached.
fn rlog_stat_value(ty: FieldType, bits: u64) -> String {
    match ty {
        FieldType::I64 => (bits as i64).to_string(),
        FieldType::F64 => f64::from_bits(bits).to_string(),
        FieldType::Bool => (bits != 0).to_string(),
        FieldType::Str | FieldType::Bytes => format!("{bits}"),
    }
}

/// Inspects a whole RLOG object (docs/log-segment-format.md): footer identity
/// and summary, the sort descriptor and clustering generation (ADR-2135), the
/// section table, the level-0 skip index (one line per block plus its numeric
/// column stats), the stream directory, the field directory, the body paths a
/// version 6 object lists, the columns BLOOM covers, the PAGE_DIR row groups and per-group extents (#3275), and,
/// when the object carries one, the crc-verified KEY_IDX
/// summary. Every decode is the reader's own path, so a corrupt SKIP_IDX or a
/// section crc mismatch surfaces as a typed error with a non-zero exit, never a
/// panic. BLOOM also goes through `read_section`, so its whole-section crc is
/// verified and a damaged BLOOM is refused here, where a scan never consults
/// that crc and at worst prunes less: an inspector reports damage that a query
/// is allowed to survive.
fn rlog_inspect(bytes: &[u8]) -> anyhow::Result<()> {
    let footer = footer::open(bytes)
        .map_err(|err| anyhow::anyhow!("failed to parse rlog segment: {err}"))?;

    println!("total_size: {}", bytes.len());
    let version = footer::trailer_version(bytes)
        .map_err(|err| anyhow::anyhow!("failed to parse rlog segment: {err}"))?;
    println!("version: {version}");
    println!("signal: {}", footer::SIGNAL_LOGS);
    println!("tenant_hash: {}", hex::encode(footer.tenant_hash));
    println!("shard: {}", footer.shard);
    println!("writer_id: {}", hex::encode(footer.writer_id));
    println!("writer_epoch: {}", footer.writer_epoch);
    println!("writer_seq: {}", footer.writer_seq);
    println!("min_ts_ns: {}", footer.min_ts_ns);
    println!("max_ts_ns: {}", footer.max_ts_ns);
    println!("min_observed_ts_ns: {}", footer.min_observed_ts_ns);
    println!("max_observed_ts_ns: {}", footer.max_observed_ts_ns);
    println!("record_count: {}", footer.record_count);
    println!("block_count: {}", footer.block_count);
    println!("stream_count: {}", footer.stream_count);
    println!("level: {}", footer.level);
    println!("input_set_hash: {}", hex::encode(&footer.input_set_hash));
    println!("part_index: {}", footer.part_index);
    match &footer.sort_descriptor {
        None => println!("sort_descriptor: none"),
        Some(descriptor) => {
            println!(
                "sort_descriptor: bucket_width={} key_columns={}",
                rlog_sort_bucket_width_name(descriptor.bucket_width),
                descriptor.key_columns.len()
            );
            for (i, key) in descriptor.key_columns.iter().enumerate() {
                println!(
                    "  key[{i}] name={} type={}",
                    key.name,
                    rlog_sort_key_type_name(key.ty)
                );
            }
        }
    }
    println!("clustering_generation: {}", footer.clustering_generation);
    println!("sections:");
    for section in &footer.sections {
        // prefix_len is meaningful on the KEY_IDX entry only.
        let prefix_len = if section.kind == kind::KEY_IDX {
            format!(" prefix_len={}", section.prefix_len)
        } else {
            String::new()
        };
        println!(
            "  kind={} name={} offset={} len={} comp={} uncompressed_len={}{prefix_len}",
            section.kind,
            rlog_section_kind_name(section.kind),
            section.offset,
            section.len,
            rlog_comp_name(section.comp),
            section.uncomp_len,
        );
    }

    // Whole-read sections are reconstructed through ravel-logseg's own
    // `read_section` (the reader's crc-verify-and-decompress path), so the
    // inspector applies the exact `Corrupted` discipline the reader does. The
    // default config's per-section cap matches the open-time validation cap.
    let cfg = RlogConfig::default();
    let section = |k: u32| {
        footer
            .section(k)
            .ok_or_else(|| anyhow::anyhow!("missing section kind {k}"))
    };

    // Skip index, level 0: the block framing and per-block stats.
    let skip_raw = read_section(bytes, section(kind::SKIP_IDX)?, &cfg)
        .map_err(|err| anyhow::anyhow!("failed to read skip index section: {err}"))?;
    let skip = SkipIndex::decode(&skip_raw, RLOG_MAX_BLOCKS)
        .map_err(|err| anyhow::anyhow!("failed to decode skip index: {err}"))?;
    println!("skip_index level 0 ({} block(s)):", skip.l0.len());
    for (i, entry) in skip.l0.iter().enumerate() {
        println!(
            "  block[{i}] offset={} len={} crc32c={:08x} record_count={} \
             ts_range=[{}, {}] stream_ref_range=[{}, {}]",
            entry.block_offset,
            entry.block_len,
            entry.block_crc32c,
            entry.record_count,
            entry.min_ts,
            entry.max_ts,
            entry.min_stream_ref,
            entry.max_stream_ref,
        );
        rlog_print_stats(&entry.stats);
    }

    // Stream directory: stream_id -> ordinal stream_ref and block range.
    let stream_raw = read_section(bytes, section(kind::STREAM_DIR)?, &cfg)
        .map_err(|err| anyhow::anyhow!("failed to read stream directory section: {err}"))?;
    let stream_dir = StreamDir::decode(&stream_raw, RLOG_MAX_STREAMS)
        .map_err(|err| anyhow::anyhow!("failed to decode stream directory: {err}"))?;
    println!("stream_dir ({} entry(ies)):", stream_dir.len());
    for (stream_ref, entry) in stream_dir.entries().iter().enumerate() {
        println!(
            "  stream_ref={} stream_id={} blob_len={} blocks=[{}, {}]",
            stream_ref,
            hex::encode(entry.stream_id.0),
            entry.blob.len(),
            entry.first_blk,
            entry.last_blk,
        );
    }

    // Field directory: dynamic columns, attributes then body paths. Version 5
    // has attributes only and no origin to print.
    let field_raw = read_section(bytes, section(kind::FIELD_DIR)?, &cfg)
        .map_err(|err| anyhow::anyhow!("failed to read field directory section: {err}"))?;
    let field_dir = FieldDir::decode_for(&footer, &field_raw, RLOG_MAX_FIELDS)
        .map_err(|err| anyhow::anyhow!("failed to decode field directory: {err}"))?;
    println!("field_dir ({} entry(ies)):", field_dir.len());
    let has_origins = footer.version >= footer::VERSION_6;
    for entry in field_dir.all_entries() {
        let named = match entry.origin {
            FieldOrigin::Attribute if has_origins => {
                format!("origin=attribute name={}", entry.name)
            }
            FieldOrigin::Attribute => format!("name={}", entry.name),
            FieldOrigin::BodyPath => format!(
                "origin=body_path path={}",
                rlog_footprint::body_path_text(&entry.name)
            ),
        };
        println!(
            "  column_id={} {named} type={} present_blocks={} null_count={}",
            entry.column_id,
            rlog_field_type_name(entry.ty),
            entry.present_blocks,
            entry.null_count,
        );
    }

    // BODY_PATHS: what the object extracted from every record's body.
    if has_origins {
        println!("body_paths ({} path(s)):", footer.body_paths.len());
        for b in &footer.body_paths {
            println!(
                "  path={} type={}",
                serde_json::to_string(&b.path)?,
                rlog_field_type_name(b.ty.field_type())
            );
        }
    }

    // BLOOM coverage: the columns the filters cover, named through FIELD_DIR.
    let bloom_raw = read_section(bytes, section(kind::BLOOM)?, &cfg)
        .map_err(|err| anyhow::anyhow!("failed to read bloom section: {err}"))?;
    let bloom = RlogBloomSection::parse(&bloom_raw, &field_dir)
        .map_err(|err| anyhow::anyhow!("failed to decode bloom section: {err}"))?;
    println!("bloom_coverage ({} column(s)):", bloom.covered().len());
    for &column_id in bloom.covered() {
        let (name, column_kind) = rlog_footprint::column_name(column_id, &field_dir);
        println!("  column_id={column_id} name={name} kind={column_kind}");
    }

    // Page directory: row-group count, per-group extents and chunk counts (#3275).
    let page_raw = read_section(bytes, section(kind::PAGE_DIR)?, &cfg)
        .map_err(|err| anyhow::anyhow!("failed to read page directory section: {err}"))?;
    let page_dir = PageDir::decode(&page_raw)
        .map_err(|err| anyhow::anyhow!("failed to decode page directory: {err}"))?;
    let blocks_desc = section(kind::BLOCKS)?;
    page_dir
        .validate_extents(blocks_desc.len)
        .map_err(|err| anyhow::anyhow!("failed to validate page directory: {err}"))?;
    let page_dir_blocks = page_dir.block_count();
    if page_dir_blocks != skip.l0.len() as u64 {
        anyhow::bail!(
            "page directory covers {page_dir_blocks} blocks but skip index has {}",
            skip.l0.len()
        );
    }
    if page_dir_blocks != footer.block_count {
        anyhow::bail!(
            "page directory covers {page_dir_blocks} blocks but footer counts {}",
            footer.block_count
        );
    }
    page_dir
        .validate_dict_columns(&field_dir)
        .map_err(|err| anyhow::anyhow!("failed to validate page directory: {err}"))?;
    let max_group_blocks = page_dir
        .groups
        .iter()
        .map(|g| g.block_count)
        .max()
        .unwrap_or(0);
    println!("page_dir ({} row_group(s)):", page_dir.groups.len());
    for (i, group) in page_dir.groups.iter().enumerate() {
        println!(
            "  row_group[{i}] first_block={} block_count={} chunks={}",
            group.first_block,
            group.block_count,
            group.chunks.len(),
        );
    }
    println!(
        "  row_groups {}, blocks {}, group_target_blocks implied >= {}",
        page_dir.groups.len(),
        page_dir_blocks,
        max_group_blocks,
    );

    // KEY_IDX is optional: an object written without declared key-index fields
    // has no section and prints no summary.
    if let Some(desc) = key_index::key_index_section(&footer) {
        let raw = usize::try_from(desc.offset)
            .ok()
            .zip(usize::try_from(desc.len).ok())
            .and_then(|(start, len)| bytes.get(start..start.checked_add(len)?))
            .ok_or_else(|| anyhow::anyhow!("KEY_IDX section range is past the object"))?;
        let inspection = key_index::summarize(&footer, raw)
            .map_err(|err| anyhow::anyhow!("failed to verify KEY_IDX section: {err}"))?
            .ok_or_else(|| anyhow::anyhow!("KEY_IDX section vanished from the footer"))?;
        print_key_idx_summary(&inspection.summary);
        for finding in &inspection.findings {
            println!(
                "key_idx finding: field={} bucket={} names block {}, object has {} blocks",
                finding.field, finding.bucket, finding.ordinal, footer.block_count
            );
        }
        if !inspection.findings.is_empty() {
            anyhow::bail!(
                "KEY_IDX section names {} block ordinal(s) at or past the object's block count",
                inspection.findings.len()
            );
        }
    }

    Ok(())
}

fn rlog_sort_bucket_width_name(width: SortBucketWidth) -> &'static str {
    match width {
        SortBucketWidth::OneHour => "1h",
        SortBucketWidth::SixHours => "6h",
        SortBucketWidth::OneDay => "1d",
    }
}

fn rlog_sort_key_type_name(ty: SortKeyType) -> &'static str {
    match ty {
        SortKeyType::Str => "str",
        SortKeyType::I64 => "i64",
        SortKeyType::Bool => "bool",
        SortKeyType::Bytes => "bytes",
    }
}

/// Readable flag names for an RSPAN v2 block `status_mask`
/// (docs/span-segment-format.md "SKIP_IDX"). The bit values come from
/// `ravel_rspan::skip_index`'s `STATUS_BIT_*` constants rather than being
/// respelled here, so this rendering cannot drift from the stored flag
/// definitions; the names mirror the `StatusCode` variants those bits
/// summarize (Unset/Ok/Error). A set bit the table does not name is printed
/// as `bit<n>` (its zero-based position), never dropped: an inspector that
/// silently hid an unrecognized bit would make "not understood"
/// indistinguishable from "not set", which is worse than showing a number.
/// An all-zero mask on a non-empty block would be a writer bug, so it renders
/// as `none` rather than an empty string.
fn rspan_status_mask_names(mask: u8) -> String {
    use ravel_rspan::skip_index::{STATUS_BIT_ERROR, STATUS_BIT_OK, STATUS_BIT_UNSET};

    if mask == 0 {
        return "none".to_string();
    }
    let mut names = Vec::new();
    let mut named = 0u8;
    for (bit, name) in [
        (STATUS_BIT_UNSET, "unset"),
        (STATUS_BIT_OK, "ok"),
        (STATUS_BIT_ERROR, "error"),
    ] {
        if mask & bit != 0 {
            names.push(name.to_string());
            named |= bit;
        }
    }
    // Whatever bits remain are ones the flag table does not name; surface each
    // by position instead of dropping it.
    let mut unknown = mask & !named;
    while unknown != 0 {
        let bit = unknown.trailing_zeros();
        names.push(format!("bit{bit}"));
        unknown &= unknown - 1;
    }
    names.join("|")
}

/// Human-readable name for a known RSPAN section kind
/// (docs/span-segment-format.md).
fn rspan_section_kind_name(kind: u32) -> &'static str {
    match kind {
        ravel_rspan::footer::kind::BLOCKS => "BLOCKS",
        ravel_rspan::footer::kind::SKIP_IDX => "SKIP_IDX",
        ravel_rspan::footer::kind::BLOOM => "BLOOM",
        ravel_rspan::footer::kind::KEY_IDX => "KEY_IDX",
        _ => "UNKNOWN",
    }
}

/// Prints a verified KEY_IDX summary (ADR-2707; RSPAN v5 and RLOG v5 share the
/// encoding): the section header, then per field its entry count and the
/// spread of entries over its buckets. The median is the middle of the sorted
/// per-bucket counts (the upper one of the two middles for an even bucket
/// count).
fn print_key_idx_summary(summary: &ravel_logseg::key_index::KeyIdxSummary) {
    println!(
        "key_idx: version={} bucket_bits={} prefix_len={} fields={}",
        summary.version,
        summary.bucket_bits,
        summary.prefix_len,
        summary.fields.len()
    );
    for field in &summary.fields {
        let mut counts = field.bucket_entry_counts.clone();
        counts.sort_unstable();
        let min = counts.first().copied().unwrap_or(0);
        let median = counts.get(counts.len() / 2).copied().unwrap_or(0);
        let max = counts.last().copied().unwrap_or(0);
        let empty = counts.iter().filter(|&&c| c == 0).count();
        println!(
            "  field name={} key_type={:?} entries={} buckets={} \
             entries_per_bucket=[min={min} median={median} max={max}] empty_buckets={empty}",
            field.name,
            field.key_type,
            field.entry_count,
            counts.len(),
        );
    }
}

/// Human-readable name for an RSPAN [`StatusCode`] (docs/span-segment-format.md
/// `status_code` column: 0=unset 1=ok 2=error). The names mirror the
/// `StatusCode` variants so the per-record listing cannot drift from the stored
/// status byte definitions.
fn rspan_status_code_name(code: ravel_rspan::StatusCode) -> &'static str {
    match code {
        ravel_rspan::StatusCode::Unset => "unset",
        ravel_rspan::StatusCode::Ok => "ok",
        ravel_rspan::StatusCode::Error => "error",
    }
}

/// Human-readable name for an RSPAN section `comp` tag (0=none, 2=zstd).
fn rspan_comp_name(comp: u8) -> &'static str {
    match comp {
        ravel_rspan::footer::COMP_NONE => "none",
        ravel_rspan::footer::COMP_ZSTD => "zstd",
        _ => "unknown",
    }
}

/// Inspects a whole RSPAN object (docs/span-segment-format.md): footer identity
/// and summary, the section table (with the KEY_IDX entry's `prefix_len`), the
/// interval-aware skip index (one line per block), the BLOOM section's coverage
/// (the block count it spans, not its bits), the verified KEY_IDX summary (v5,
/// ADR-2707), and one line per decoded span record carrying the `service_name`
/// column value alongside the other span columns. Every decode is the reader's
/// own path, so a corrupt SKIP_IDX, BLOOM, KEY_IDX, or block surfaces as a
/// typed error with a non-zero exit, never a panic.
fn rspan_inspect(bytes: &[u8]) -> anyhow::Result<()> {
    let footer = ravel_rspan::open(bytes)
        .map_err(|err| anyhow::anyhow!("failed to parse rspan segment: {err}"))?;

    println!("total_size: {}", bytes.len());
    println!("version: {}", ravel_rspan::footer::VERSION);
    println!("signal: {}", ravel_rspan::footer::SIGNAL_SPANS);
    println!("tenant_hash: {}", hex::encode(footer.tenant_hash));
    println!("shard: {}", footer.shard);
    println!("writer_id: {}", hex::encode(footer.writer_id));
    println!("writer_epoch: {}", footer.writer_epoch);
    println!("writer_seq: {}", footer.writer_seq);
    println!("min_start_ts_ns: {}", footer.min_start_ts_ns);
    println!("max_end_ts_ns: {}", footer.max_end_ts_ns);
    println!("record_count: {}", footer.record_count);
    println!("block_count: {}", footer.block_count);
    println!("min_trace_id: {}", hex::encode(footer.min_trace_id));
    println!("max_trace_id: {}", hex::encode(footer.max_trace_id));
    println!("level: {}", footer.level);
    println!("input_set_hash: {}", hex::encode(&footer.input_set_hash));
    println!("part_index: {}", footer.part_index);
    println!("sections:");
    for section in &footer.sections {
        // prefix_len is meaningful on the KEY_IDX entry only.
        let prefix_len = if section.kind == ravel_rspan::footer::kind::KEY_IDX {
            format!(" prefix_len={}", section.prefix_len)
        } else {
            String::new()
        };
        println!(
            "  kind={} name={} offset={} len={} comp={} uncompressed_len={}{prefix_len}",
            section.kind,
            rspan_section_kind_name(section.kind),
            section.offset,
            section.len,
            rspan_comp_name(section.comp),
            section.uncomp_len,
        );
    }

    // The skip index is reconstructed through ravel-rspan's own `read_section`
    // (the reader's crc-verify-and-decompress path), so the inspector applies the
    // exact `Corrupted` discipline the reader does.
    let skip_desc = footer
        .section(ravel_rspan::footer::kind::SKIP_IDX)
        .ok_or_else(|| anyhow::anyhow!("missing SKIP_IDX section"))?;
    let skip_raw = ravel_rspan::read_section(
        bytes,
        skip_desc,
        ravel_rspan::footer::DEFAULT_MAX_SECTION_UNCOMP,
    )
    .map_err(|err| anyhow::anyhow!("failed to read skip index section: {err}"))?;
    let skip =
        ravel_rspan::skip_index::SkipIndex::decode(&skip_raw, ravel_rspan::reader::MAX_BLOCKS)
            .map_err(|err| anyhow::anyhow!("failed to decode skip index: {err}"))?;
    println!("skip_index ({} block(s)):", skip.blocks.len());
    for (i, entry) in skip.blocks.iter().enumerate() {
        println!(
            "  block[{i}] offset={} len={} crc32c={:08x} record_count={} \
             trace_id_range=[{}, {}] start_ts_min={} end_ts_max={} \
             duration_ns=[{}, {}] status_mask={:03b} ({})",
            entry.block_offset,
            entry.block_len,
            entry.block_crc32c,
            entry.record_count,
            hex::encode(entry.min_trace_id),
            hex::encode(entry.max_trace_id),
            entry.min_start_ts,
            entry.max_end_ts,
            entry.min_duration_ns,
            entry.max_duration_ns,
            entry.status_mask,
            rspan_status_mask_names(entry.status_mask),
        );
    }

    // BLOOM section and service_name column (v3, ADR-0054). Both are present
    // only from v3 on, so gate on the BLOOM section descriptor: an older object
    // without it still inspects its footer, sections, and skip index above.
    // Decoding goes through `RspanReader`, the reader's own crc-verify path, so
    // a corrupt BLOOM or block is a typed error with a non-zero exit here, the
    // same discipline the skip index decode above applies.
    if footer.section(ravel_rspan::footer::kind::BLOOM).is_some() {
        let reader = ravel_rspan::RspanReader::new(bytes, &ravel_rspan::RspanConfig::default())
            .map_err(|err| anyhow::anyhow!("failed to open rspan reader: {err}"))?;
        // The bloom carries one entry per block (the reader verifies this count
        // against the skip index at open time). Report that coverage, not the
        // bloom bits themselves.
        let bloom = reader
            .bloom()
            .map_err(|err| anyhow::anyhow!("failed to parse bloom section: {err}"))?;
        println!("bloom ({} block(s))", bloom.len());

        // KEY_IDX (v5): every bucket frame is verified, so a corrupt frame is
        // a non-zero exit here even though a probe would read only one.
        let key_idx = reader
            .key_idx_summary()
            .map_err(|err| anyhow::anyhow!("failed to verify KEY_IDX section: {err}"))?;
        print_key_idx_summary(&key_idx.summary);
        for finding in &key_idx.findings {
            println!(
                "key_idx finding: field={} bucket={} names block {}, object has {} blocks",
                finding.field,
                finding.bucket,
                finding.ordinal,
                skip.blocks.len()
            );
        }
        if !key_idx.findings.is_empty() {
            anyhow::bail!(
                "KEY_IDX section names {} block ordinal(s) at or past the object's block count",
                key_idx.findings.len()
            );
        }

        // One line per span, in the object's stored (trace_id, start_ts) order.
        // `service_name` is the column lifted out of the attribute map (v3,
        // ADR-0054); print it as its own column. The remaining attributes come
        // from the v4 per-key columns and the `attrs_raw` overflow, reassembled
        // by the reader; list them with `service.name` and the events blob
        // filtered out (events are printed structurally below). Span events
        // (v4, ADR-0045 decision 3) are decoded from the reconstructed
        // `_events_raw` value back into their nested fields.
        let (records, _stats) = reader
            .scan(&ravel_rspan::SpanQuery::ts_range(i64::MIN, i64::MAX))
            .map_err(|err| anyhow::anyhow!("failed to scan span records: {err}"))?;
        println!("records ({}):", records.len());
        for (i, rec) in records.iter().enumerate() {
            let service = ravel_rspan::record::service_name_of(&rec.attrs).unwrap_or("");
            let events = rec
                .attrs
                .iter()
                .find(|(k, _)| k == ravel_rspan::record::EVENTS_RAW_KEY)
                .and_then(|(_, v)| ravel_rspan::record::parse_events(v))
                .unwrap_or_default();
            let attrs = rec
                .attrs
                .iter()
                .filter(|(k, _)| {
                    k != ravel_rspan::record::SERVICE_NAME_KEY
                        && k != ravel_rspan::record::EVENTS_RAW_KEY
                })
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>()
                .join(",");
            println!(
                "  record[{i}] trace_id={} span_id={} parent_span_id={} name={} \
                 start_ts_ns={} end_ts_ns={} status={} status_message={} \
                 service_name={} attrs={} events={}",
                hex::encode(rec.trace_id),
                hex::encode(rec.span_id),
                rec.parent_span_id.map(hex::encode).unwrap_or_default(),
                rec.name,
                rec.start_ts_ns,
                rec.end_ts_ns,
                rspan_status_code_name(rec.status_code),
                rec.status_message.as_deref().unwrap_or(""),
                service,
                attrs,
                events.len(),
            );
            for (j, ev) in events.iter().enumerate() {
                println!(
                    "    event[{j}] ts_ns={} name={} attrs_blob={}",
                    ev.ts_ns,
                    ev.name,
                    hex::encode(&ev.attrs_blob),
                );
            }
        }
    }

    Ok(())
}

fn commit_decode(bytes: &[u8]) -> anyhow::Result<()> {
    let record = ravel_commit::record::decode(bytes)
        .map_err(|err| anyhow::anyhow!("failed to decode commit record: {err}"))?;
    for line in commit_decode_lines(&record) {
        println!("{line}");
    }
    Ok(())
}

/// The lines [`commit_decode`] prints for a decoded record: its scalar fields,
/// then its declared-column stamp (field 20).
fn commit_decode_lines(record: &ravel_proto::commit::v1::CommitRecord) -> Vec<String> {
    let mut lines = vec![
        format!("format_version: {}", record.format_version),
        format!("tenant_hash: {}", hex::encode(&record.tenant_hash)),
        format!("signal: {}", record.signal),
        format!("shard: {}", record.shard),
        format!("writer_id: {}", record.writer_id),
        format!("writer_epoch: {}", record.writer_epoch),
        format!("writer_seq: {}", record.writer_seq),
        format!("object_key: {}", record.object_key),
        format!("object_size: {}", record.object_size),
        format!("content_hash: {}", hex::encode(&record.content_hash)),
        format!("sample_count: {}", record.sample_count),
        format!("series_count: {}", record.series_count),
        format!("min_event_ts_ns: {}", record.min_event_ts_ns),
        format!("max_event_ts_ns: {}", record.max_event_ts_ns),
        format!("min_ingest_ts_ns: {}", record.min_ingest_ts_ns),
        format!("max_ingest_ts_ns: {}", record.max_ingest_ts_ns),
        format!("segment_format_version: {}", record.segment_format_version),
        format!("created_unix_ns: {}", record.created_unix_ns),
        format!("ingest_hour_bucket: {}", record.ingest_hour_bucket),
    ];
    let kept = ravel_commit::declared_stats::read_commit_record(record)
        .covered()
        .len();
    lines.extend(catalog::declared_stamp_lines(
        &record.declared_column_stats,
        kept,
        "",
    ));
    lines
}

/// One `catalog list --json` line. The level is its plain name, never the
/// `Debug` form, which for an L1 part carries the input-set hash and part
/// index; deploy/metricsbench/run.sh's object-spans capture reads these keys.
fn catalog_list_json_line(seg: &ravel_catalog::SegmentRef) -> serde_json::Value {
    let level = match seg.level {
        ravel_catalog::SegmentLevel::L0 => "L0",
        ravel_catalog::SegmentLevel::L1 { .. } => "L1",
    };
    serde_json::json!({
        "key": seg.data_object_key,
        "level": level,
        "shard": seg.shard,
        "ingest_hour_bucket": seg.ingest_hour_bucket,
        "object_size": seg.object_size,
        "min_event_ts_ns": seg.min_event_ts_ns,
        "max_event_ts_ns": seg.max_event_ts_ns,
    })
}

/// `catalog fold --metrics-series-index` with `--tenant-kms-config`: building
/// the tenant's store can write its key-epoch record, so the `sys/compat`
/// refusal is checked on the plain store first. Without that file the store
/// build writes nothing and the fold or rebuild runs the same check itself.
async fn refuse_series_index_before_tenant_kms(
    store_args: &store::StoreArgs,
    tenant_kms: &store::TenantKmsArgs,
    metrics_series_index: bool,
) -> anyhow::Result<()> {
    if metrics_series_index && tenant_kms.tenant_kms_config.is_some() {
        catalog::refuse_series_index_on_compat_store(
            store::build_store(store_args)?.control().as_ref(),
            true,
        )
        .await?;
    }
    Ok(())
}

async fn catalog_list(
    store_args: &store::StoreArgs,
    tenant: &str,
    hours: i64,
    shard_count: u32,
    json: bool,
) -> anyhow::Result<()> {
    let store = store::build_store(store_args)?.harness();
    let selection = store_args.selection();
    let tenant_hash = TenantId::new(tenant).hash();
    if json {
        eprintln!("{}", selection.header());
    } else {
        selection.print_header();
    }
    store::require_tenant_data_present(
        selection,
        store.as_ref(),
        "catalog list",
        tenant,
        &tenant_hash,
    )
    .await?;
    let catalog_config = ravel_catalog::CatalogConfig {
        shard_count,
        ..ravel_catalog::CatalogConfig::default()
    };
    // Enforcing, matching the server's query path (`ravel_server::query`): an
    // enforcing resolve reads the tenant's real shard-generation history and
    // scans the per-hour generation-aware shard set, instead of short-circuiting
    // to the single implicit generation 0 and under-scanning `0..--shards` after
    // a reshard-increase (ADR-0052 section 4, Finding 3).
    let catalog = ravel_catalog::Catalog::new(store, catalog_config)
        .map_err(|err| anyhow::anyhow!("failed to build catalog: {err}"))?
        .with_provisioning_enforcement();

    let now = now_ns()?;
    let range = TimeRange {
        start_ns: now.saturating_sub(hours.saturating_mul(NS_PER_HOUR)),
        end_ns: now,
    };
    let snapshot = catalog
        .resolve(&tenant_hash, Signal::Metrics, range, &[], now)
        .await
        .map_err(|err| anyhow::anyhow!("failed to resolve catalog: {err}"))?;

    if json {
        for seg in &snapshot.segments {
            println!("{}", catalog_list_json_line(seg));
        }
        return Ok(());
    }
    for seg in &snapshot.segments {
        println!(
            "{} shard={} samples={} series={} min_event_ts_ns={} max_event_ts_ns={} created_unix_ns={}",
            seg.data_object_key,
            seg.shard,
            seg.sample_count,
            seg.series_count,
            seg.min_event_ts_ns,
            seg.max_event_ts_ns,
            seg.created_unix_ns
        );
    }
    println!("{} segment(s)", snapshot.segments.len());
    Ok(())
}

/// Reclaim pre-namespacing local disk-cache files under `cache_dir` (issue
/// #826). Dry run by default; `apply` deletes. Prints the report in the CLI's
/// existing `key: value` plus indented-list style, then the exit status is the
/// `Result`: an unlistable directory or a failed delete is a nonzero exit.
fn cache_reclaim_legacy(cache_dir: &std::path::Path, apply: bool) -> anyhow::Result<()> {
    let report = ravel_cache::reclaim_legacy(cache_dir, apply).map_err(|err| {
        anyhow::anyhow!(
            "reclaiming legacy cache files under {}: {err}",
            cache_dir.display()
        )
    })?;
    let verb = if report.applied {
        "deleted"
    } else {
        "would delete"
    };
    println!("cache_dir: {}", cache_dir.display());
    println!("apply: {}", report.applied);
    println!("legacy files ({verb}): {}", report.files);
    println!("legacy bytes ({verb}): {}", report.bytes);
    for path in &report.paths {
        println!("  {}", path.display());
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use clap::Parser;

    use super::rspan_status_mask_names;
    use super::{
        BloomScopeCommand, BodyPathCommand, CatalogCommand, Cli, ClusteringKeyCommand, Command,
        TypedAttrColumnCommand, commit_decode_lines, key_index_columns, tenancy,
    };
    use ravel_rspan::skip_index::{STATUS_BIT_ERROR, STATUS_BIT_OK, STATUS_BIT_UNSET};

    /// The `typed-attr-column set` key-index flags as `set` receives them:
    /// repeated and comma-separated `--key-index` values collect in order,
    /// `--no-key-index` is the empty list, no flag keeps the stored list, and
    /// a positional `KEY:TYPE` after `--key-index KEY` stays a declaration.
    #[test]
    fn typed_attr_column_set_parses_the_key_index_flags() {
        let parse = |extra: &[&str]| {
            let cli = Cli::try_parse_from(
                ["ravel", "typed-attr-column", "set", "t", "a:str"]
                    .iter()
                    .chain(extra),
            )
            .expect("parses");
            let Command::TypedAttrColumn {
                command:
                    TypedAttrColumnCommand::Set {
                        columns,
                        key_index,
                        no_key_index,
                        index_trace_id,
                        readers_rolled_out,
                        ..
                    },
            } = cli.command
            else {
                panic!("expected typed-attr-column set");
            };
            (
                columns,
                key_index_columns(key_index, no_key_index),
                index_trace_id,
                readers_rolled_out,
            )
        };
        let declared = vec!["a:str".to_string()];

        assert_eq!(parse(&[]), (declared.clone(), None, None, false));
        assert_eq!(
            parse(&[
                "--key-index",
                "a,b",
                "--key-index",
                "c",
                "--index-trace-id",
                "true",
                "--readers-rolled-out",
            ]),
            (
                declared.clone(),
                Some(vec!["a".to_string(), "b".to_string(), "c".to_string()]),
                Some(true),
                true
            )
        );
        assert_eq!(
            parse(&["--no-key-index", "--index-trace-id", "false"]),
            (declared.clone(), Some(Vec::new()), Some(false), false)
        );
        assert_eq!(
            parse(&["--key-index", "a", "b:i64"]),
            (
                vec!["a:str".to_string(), "b:i64".to_string()],
                Some(vec!["a".to_string()]),
                None,
                false
            )
        );

        for bad in [
            &["--key-index", "a", "--no-key-index"][..],
            &["--index-trace-id", "maybe"][..],
            &["--index-trace-id"][..],
        ] {
            assert!(
                Cli::try_parse_from(["ravel", "typed-attr-column", "set", "t"].iter().chain(bad))
                    .is_err(),
                "{bad:?} must not parse"
            );
        }
    }

    /// `body-path declare` takes the path as repeated `--key` flags or as a JSON
    /// array, never both and never neither, and a dot splits nothing.
    #[test]
    fn body_path_declare_takes_separate_keys_or_a_json_array() {
        let parse = |path: &[&str]| {
            let args = ["ravel", "body-path", "declare", "--tenant", "t"]
                .iter()
                .chain(&["--type", "i64", "--name", "n"])
                .chain(path);
            Cli::try_parse_from(args).map(|cli| match cli.command {
                Command::BodyPath {
                    command:
                        BodyPathCommand::Declare {
                            path,
                            readers_rolled_out: false,
                            ..
                        },
                } => path.keys(),
                other => panic!("expected body-path declare, got {other:?}"),
            })
        };
        for (args, keys) in [
            (&["--key", "user", "--key", "id"][..], &["user", "id"][..]),
            (&["--key", "user.id"], &["user.id"]),
            (&["--key", "-x", "--key", "a,b"], &["-x", "a,b"]),
            (
                &["--path-json", r#"["user.id","\"q\""]"#],
                &["user.id", "\"q\""],
            ),
        ] {
            assert_eq!(
                parse(args).expect("parses").expect("a path"),
                keys,
                "{args:?}"
            );
        }
        for json in ["user.id", r#""user""#, r#"["a",1]"#, r#"{"a":"b"}"#] {
            assert!(
                parse(&["--path-json", json]).expect("parses").is_err(),
                "{json}"
            );
        }
        for bad in [&[][..], &["--key", "a", "--path-json", r#"["a"]"#]] {
            assert!(parse(bad).is_err(), "{bad:?} must not parse");
        }
    }

    /// This unit test binary is built from this binary root, so it links the
    /// `#[global_allocator]` above; an integration test in `tests/` links the
    /// library instead and would not. Read jemalloc's own allocated-bytes stat
    /// and prove it accounts for a fresh large allocation: under glibc malloc
    /// that allocation never touches jemalloc's arenas, so its counter does not
    /// move and this assertion fails. That flip is what makes this a real
    /// runtime check of the installed allocator, not a `cfg` echo.
    #[cfg(not(target_env = "msvc"))]
    #[test]
    fn binary_runs_under_jemalloc() {
        use tikv_jemalloc_ctl::{epoch, stats};

        epoch::advance().expect("jemalloc epoch mallctl must succeed under jemalloc");
        let before = stats::allocated::read().expect("jemalloc stats.allocated read must succeed");

        let big: Vec<u8> = vec![7u8; 64 * 1024 * 1024];
        std::hint::black_box(big.as_ptr());

        epoch::advance().expect("jemalloc epoch mallctl must succeed under jemalloc");
        let after = stats::allocated::read().expect("jemalloc stats.allocated read must succeed");

        assert!(
            after > before,
            "jemalloc allocated bytes did not grow ({before} -> {after}) across a 64 MiB \
             allocation: the process is not running under the jemalloc global allocator"
        );
        std::hint::black_box(big);
    }

    /// Every subcommand path, space-joined, whose own arguments include
    /// `--tenant-kms-config`.
    fn paths_taking_tenant_kms_config(
        command: &clap::Command,
        prefix: &str,
        out: &mut Vec<String>,
    ) {
        for sub in command.get_subcommands() {
            let path = if prefix.is_empty() {
                sub.get_name().to_string()
            } else {
                format!("{prefix} {}", sub.get_name())
            };
            if sub
                .get_arguments()
                .any(|arg| arg.get_long() == Some("tenant-kms-config"))
            {
                out.push(path.clone());
            }
            paths_taking_tenant_kms_config(sub, &path, out);
        }
    }

    /// Issue #2363: `--tenant-kms-config` is taken by exactly the commands
    /// that write tenant data under the Maintain credential, and by nothing
    /// else. Every Admin command that writes a control record (`hold set`,
    /// `erase submit`, `commit reconstruct`, `provision`, `tenant
    /// parquet-grant`, `typed-attr-column set`, `clustering-key`, `bloom-scope`,
    /// `body-path`)
    /// has no way to receive it, so its writes stay under the bucket's default
    /// encryption, as ADR-0055's Decrypt-only Admin role requires.
    ///
    /// Non-vacuity: drop the `tenant_kms` field from `MaintainCommand::Migrate`
    /// and the set loses `maintain migrate`; flatten `TenantKmsArgs` into
    /// `HoldCommand::Set` and it gains `hold set`. Either fails the equality.
    #[test]
    fn only_maintain_credential_data_writers_take_tenant_kms_config() {
        use clap::CommandFactory;
        let mut got = Vec::new();
        paths_taking_tenant_kms_config(&Cli::command(), "", &mut got);
        got.sort();
        assert_eq!(
            got,
            [
                "catalog fold",
                "maintain compact-bucket",
                "maintain compact-tenant",
                "maintain migrate",
            ]
        );
    }

    /// `load --signal` defaults to logs and accepts all three signal names
    /// (ADR-1751 decision 1). The default is what keeps every pre-ADR-1751
    /// invocation, which names no signal at all, loading into logs.
    ///
    /// Non-vacuity (prove-the-test): the pre-change tree had no `signal`
    /// field on `Command::Load`, and `--signal metrics` exited 2 with
    /// "unexpected argument '--signal' found"; this test's second block fails
    /// to parse against it.
    #[test]
    fn load_signal_flag_defaults_to_logs_and_accepts_every_signal() {
        let base = [
            "ravel",
            "load",
            "--parquet",
            "hits.parquet",
            "--tenant",
            "acme",
            "--mapping",
            "hits.toml",
        ];

        let Command::Load { signal, .. } = Cli::try_parse_from(base)
            .expect("a load with no --signal parses")
            .command
        else {
            panic!("expected the load subcommand");
        };
        assert_eq!(
            signal,
            ravel_cli::maintain::SignalArg::Logs,
            "an omitted --signal keeps the pre-ADR-1751 behaviour: load into logs"
        );

        for (name, want) in [
            ("metrics", ravel_cli::maintain::SignalArg::Metrics),
            ("logs", ravel_cli::maintain::SignalArg::Logs),
            ("spans", ravel_cli::maintain::SignalArg::Spans),
        ] {
            let Command::Load { signal, .. } =
                Cli::try_parse_from(base.iter().copied().chain(["--signal", name]))
                    .unwrap_or_else(|e| panic!("--signal {name} parses: {e}"))
                    .command
            else {
                panic!("expected the load subcommand");
            };
            assert_eq!(signal, want, "--signal {name} reaches the field");
        }
    }

    /// `clustering-key set --bucket-width` and `bloom-scope set --scope` take
    /// the spellings the guide documents, each reaching its own variant, and
    /// refuse clap's derived spelling of a variant name.
    #[test]
    fn storage_layout_value_names_parse_to_their_variants() {
        use ravel_cli::storage_layout::{BloomScopeArg, BucketWidthArg};
        let key_set = |width: &str| {
            Cli::try_parse_from([
                "ravel",
                "clustering-key",
                "set",
                "--tenant",
                "t",
                "--column",
                "k",
                "--bucket-width",
                width,
                "--readers-rolled-out",
            ])
            .map(|cli| match cli.command {
                Command::ClusteringKey {
                    command: ClusteringKeyCommand::Set { bucket_width, .. },
                } => bucket_width,
                _ => panic!("expected clustering-key set"),
            })
        };
        for (name, want) in [
            ("1h", BucketWidthArg::OneHour),
            ("6h", BucketWidthArg::SixHours),
            ("1d", BucketWidthArg::OneDay),
        ] {
            let got = key_set(name).unwrap_or_else(|e| panic!("--bucket-width {name}: {e}"));
            assert_eq!(got, want, "--bucket-width {name}");
        }
        assert!(key_set("six-hours").is_err());

        let scope_set = |scope: &str| {
            Cli::try_parse_from([
                "ravel",
                "bloom-scope",
                "set",
                "--tenant",
                "t",
                "--scope",
                scope,
                "--readers-rolled-out",
            ])
            .map(|cli| match cli.command {
                Command::BloomScope {
                    command: BloomScopeCommand::Set { scope, .. },
                } => scope,
                _ => panic!("expected bloom-scope set"),
            })
        };
        for (name, want) in [
            ("all", BloomScopeArg::All),
            ("undeclared", BloomScopeArg::Undeclared),
            ("text", BloomScopeArg::Text),
        ] {
            let got = scope_set(name).unwrap_or_else(|e| panic!("--scope {name}: {e}"));
            assert_eq!(got, want, "--scope {name}");
        }
        assert!(scope_set("none").is_err());
    }

    /// `catalog fold` builds key-index leaves by default (issue #3927,
    /// ADR-3939 decision 4): the resolved switch is on with no flag and with
    /// `--key-index-leaves`, off with `--no-key-index-leaves`, and the two
    /// together are refused.
    #[test]
    fn catalog_fold_key_index_leaves_is_on_by_default_with_an_opt_out() {
        let try_parse = |extra: &[&str]| {
            let argv = ["ravel", "catalog", "fold", "--tenant", "acme"]
                .iter()
                .chain(extra)
                .copied()
                .collect::<Vec<_>>();
            Cli::try_parse_from(argv).map(|cli| match cli.command {
                Command::Catalog {
                    command:
                        super::CatalogCommand::Fold {
                            key_index_leaves, ..
                        },
                } => key_index_leaves,
                _ => panic!("expected the catalog fold subcommand"),
            })
        };
        assert!(
            try_parse(&[]).expect("a plain fold parses"),
            "the leaf build is on by default"
        );
        assert!(
            try_parse(&["--key-index-leaves"]).expect("the switch still parses"),
            "--key-index-leaves states the default"
        );
        assert!(
            !try_parse(&["--no-key-index-leaves"]).expect("the opt-out parses"),
            "--no-key-index-leaves turns the build off"
        );
        let err = try_parse(&["--key-index-leaves", "--no-key-index-leaves"])
            .expect_err("the switch and its opt-out together must be refused");
        assert_eq!(err.kind(), clap::error::ErrorKind::ArgumentConflict);
        let message = err.to_string();
        assert!(
            message.contains("--key-index-leaves") && message.contains("--no-key-index-leaves"),
            "the refusal must name both flags, got: {message}"
        );
    }

    /// `catalog fold --key-index-build-max-pairs` (ADR-3692 decision 5)
    /// defaults to 8,000,000, refuses 0 at parse time, is accepted with no
    /// leaf flag (the build is on by default), beside `--key-index-leaves`
    /// and beside `--rebuild-key-index` (issue #4297), and is refused with
    /// `--no-key-index-leaves`, which turns off the build it bounds.
    #[test]
    fn catalog_fold_key_index_build_max_pairs_flag() {
        let try_parse = |extra: &[&str]| {
            let argv = ["ravel", "catalog", "fold", "--tenant", "acme"]
                .iter()
                .chain(extra)
                .copied()
                .collect::<Vec<_>>();
            Cli::try_parse_from(argv).map(|cli| match cli.command {
                Command::Catalog {
                    command:
                        super::CatalogCommand::Fold {
                            key_index_build_max_pairs,
                            ..
                        },
                } => key_index_build_max_pairs,
                _ => panic!("expected the catalog fold subcommand"),
            })
        };
        assert_eq!(
            try_parse(&[]).expect("a plain fold parses"),
            8_000_000,
            "the default budget is 8,000,000 pairs"
        );
        assert_eq!(
            try_parse(&["--key-index-build-max-pairs", "1000"])
                .expect("a budget with the default leaf build parses"),
            1000
        );
        assert_eq!(
            try_parse(&["--key-index-leaves", "--key-index-build-max-pairs", "1000"])
                .expect("a budget beside the leaf build parses"),
            1000
        );
        assert_eq!(
            try_parse(&["--rebuild-key-index", "--key-index-build-max-pairs", "1000"])
                .expect("a budget beside the repair parses"),
            1000
        );
        assert!(
            try_parse(&["--key-index-build-max-pairs", "0"]).is_err(),
            "a budget of 0 is refused"
        );
        let err = try_parse(&[
            "--no-key-index-leaves",
            "--key-index-build-max-pairs",
            "1000",
        ])
        .expect_err("the budget is refused without the build");
        assert_eq!(err.kind(), clap::error::ErrorKind::ArgumentConflict);
    }

    /// `catalog fold --retention-default` is unset by default, parses a
    /// humantime duration into nanoseconds, and is refused at 0, on a value
    /// that does not parse, and past i64 nanoseconds, each with a message
    /// naming the flag.
    #[test]
    fn catalog_fold_retention_default_flag() {
        let try_parse = |extra: &[&str]| {
            let argv = ["ravel", "catalog", "fold", "--tenant", "acme"]
                .iter()
                .chain(extra)
                .copied()
                .collect::<Vec<_>>();
            Cli::try_parse_from(argv).map(|cli| match cli.command {
                Command::Catalog {
                    command:
                        super::CatalogCommand::Fold {
                            retention_default, ..
                        },
                } => retention_default,
                _ => panic!("expected the catalog fold subcommand"),
            })
        };
        assert_eq!(try_parse(&[]).expect("a plain fold parses"), None);
        assert_eq!(
            try_parse(&["--retention-default", "30d"]).expect("30d parses"),
            Some(30 * 24 * 3_600 * 1_000_000_000)
        );
        assert_eq!(
            try_parse(&["--retention-default", "720h"]).expect("720h parses"),
            Some(720 * 3_600 * 1_000_000_000)
        );
        for (value, expected) in [
            ("0s", "--retention-default '0s' must be greater than zero"),
            ("0", "--retention-default '0' must be greater than zero"),
            ("soon", "invalid --retention-default 'soon'"),
            ("300years", "--retention-default '300years' is too large"),
        ] {
            let err = try_parse(&["--retention-default", value])
                .expect_err("the value is refused")
                .to_string();
            assert!(
                err.contains(expected),
                "{value}: expected {expected:?} in {err:?}"
            );
        }
        assert!(
            try_parse(&["--rebuild-key-index", "--retention-default", "30d"]).is_err(),
            "a rebuild folds nothing, so the window is refused beside it"
        );
    }

    /// `catalog fold --no-metrics-label-index` (the ADR-3694 Stage 1
    /// acceptance amendment) is not passed by default, so the metrics label
    /// index is on, and the opt-out parses alone, beside `--key-index-leaves`,
    /// beside `--no-key-index-leaves` and beside `--rebuild-key-index`
    /// (`tests/catalog_fold_metrics_label_index.rs` runs each).
    #[test]
    fn catalog_fold_metrics_label_index_flag() {
        let parse = |extra: &[&str]| {
            let argv = ["ravel", "catalog", "fold", "--tenant", "acme"]
                .iter()
                .chain(extra)
                .copied()
                .collect::<Vec<_>>();
            match Cli::try_parse_from(argv).expect("parses").command {
                Command::Catalog {
                    command:
                        super::CatalogCommand::Fold {
                            no_metrics_label_index,
                            ..
                        },
                } => no_metrics_label_index,
                _ => panic!("expected the catalog fold subcommand"),
            }
        };
        assert!(!parse(&[]), "the metrics leaf is on by default");
        assert!(!parse(&["--key-index-leaves"]));
        assert!(!parse(&["--no-key-index-leaves"]));
        assert!(parse(&[
            "--no-key-index-leaves",
            "--no-metrics-label-index"
        ]));
        assert!(!parse(&["--rebuild-key-index"]));
        assert!(parse(&["--no-metrics-label-index"]));
        assert!(parse(&["--key-index-leaves", "--no-metrics-label-index"]));
        assert!(parse(&["--rebuild-key-index", "--no-metrics-label-index"]));
    }

    /// `catalog fold --metrics-series-index` (ADR-4146 decision 2) is off
    /// unless passed, parses beside `--key-index-leaves` and
    /// `--rebuild-key-index`, and is refused beside `--no-metrics-label-index`,
    /// without which it would change nothing.
    #[test]
    fn catalog_fold_metrics_series_index_flag() {
        let try_parse = |extra: &[&str]| {
            let argv = ["ravel", "catalog", "fold", "--tenant", "acme"]
                .iter()
                .chain(extra)
                .copied()
                .collect::<Vec<_>>();
            Cli::try_parse_from(argv).map(|cli| match cli.command {
                Command::Catalog {
                    command:
                        super::CatalogCommand::Fold {
                            metrics_series_index,
                            ..
                        },
                } => metrics_series_index,
                _ => panic!("expected the catalog fold subcommand"),
            })
        };
        assert!(!try_parse(&[]).expect("parses"), "off by default");
        assert!(try_parse(&["--metrics-series-index"]).expect("parses"));
        assert!(try_parse(&["--key-index-leaves", "--metrics-series-index"]).expect("parses"));
        assert!(try_parse(&["--rebuild-key-index", "--metrics-series-index"]).expect("parses"));
        assert!(
            try_parse(&["--metrics-series-index", "--no-metrics-label-index"]).is_err(),
            "the series index needs the label index"
        );
    }

    /// `catalog fold --metrics-series-index-max-ratio-ppm` (issue #4146)
    /// defaults to the catalog's 10,000 ppm, parses beside
    /// `--metrics-series-index` on a fold and on `--rebuild-key-index`, is
    /// refused without `--metrics-series-index`, whose build it caps, and
    /// accepts 1 to 1,000,000 inclusive.
    #[test]
    fn catalog_fold_metrics_series_index_max_ratio_ppm_flag() {
        let try_parse = |extra: &[&str]| {
            let argv = ["ravel", "catalog", "fold", "--tenant", "acme"]
                .iter()
                .chain(extra)
                .copied()
                .collect::<Vec<_>>();
            Cli::try_parse_from(argv).map(|cli| match cli.command {
                Command::Catalog {
                    command:
                        super::CatalogCommand::Fold {
                            metrics_series_index_max_ratio_ppm,
                            ..
                        },
                } => metrics_series_index_max_ratio_ppm,
                _ => panic!("expected the catalog fold subcommand"),
            })
        };
        let default = try_parse(&[]).expect("a plain fold parses");
        assert_eq!(default, 10_000, "the default cap is 10,000 ppm");
        assert_eq!(
            default,
            ravel_catalog::CatalogConfig::default().metrics_series_index_max_ratio_ppm,
            "the flag's default is the catalog's"
        );
        assert_eq!(
            try_parse(&["--metrics-series-index"]).expect("the switch alone parses"),
            10_000
        );
        assert_eq!(
            try_parse(&[
                "--metrics-series-index",
                "--metrics-series-index-max-ratio-ppm",
                "50000"
            ])
            .expect("the cap beside the switch parses"),
            50_000
        );
        assert_eq!(
            try_parse(&[
                "--rebuild-key-index",
                "--metrics-series-index",
                "--metrics-series-index-max-ratio-ppm",
                "50000"
            ])
            .expect("the cap beside the repair and the switch parses"),
            50_000
        );
        for extra in [&[][..], &["--rebuild-key-index"][..]] {
            let mut args = extra.to_vec();
            args.extend(["--metrics-series-index-max-ratio-ppm", "50000"]);
            let err = try_parse(&args).expect_err("the cap is refused without the switch");
            let message = err.to_string();
            assert!(
                message.contains("--metrics-series-index-max-ratio-ppm")
                    && message
                        .replace("--metrics-series-index-max-ratio-ppm", "")
                        .contains("--metrics-series-index"),
                "{extra:?}: the refusal must name both flags, got: {message}"
            );
        }
        for value in ["0", "1000001"] {
            let err = try_parse(&[
                "--metrics-series-index",
                "--metrics-series-index-max-ratio-ppm",
                value,
            ])
            .expect_err("a cap outside 1..=1,000,000 is refused");
            assert!(
                err.to_string()
                    .contains("--metrics-series-index-max-ratio-ppm"),
                "{value}: the refusal must name the flag, got: {err}"
            );
        }
        for (value, expected) in [("1", 1), ("1000000", 1_000_000)] {
            assert_eq!(
                try_parse(&[
                    "--metrics-series-index",
                    "--metrics-series-index-max-ratio-ppm",
                    value,
                ])
                .expect("a cap at a bound parses"),
                expected
            );
        }
    }

    /// `catalog fold --rebuild-key-index` (ADR-2707 decision 4): `--field`
    /// and `--batch-entries` are refused without it, it is refused beside
    /// `--key-index-leaves`, `--no-key-index-leaves` and
    /// `--max-flush-lifetime`, and it accepts
    /// `--writers-stopped`. `--batch-entries` defaults to 250,000 and refuses
    /// 0 at parse time.
    #[test]
    fn catalog_fold_rebuild_key_index_flags() {
        let try_parse = |extra: &[&str]| {
            let argv = ["ravel", "catalog", "fold", "--tenant", "acme"]
                .iter()
                .chain(extra)
                .copied()
                .collect::<Vec<_>>();
            Cli::try_parse_from(argv)
        };
        let parse = |extra: &[&str]| {
            let Command::Catalog {
                command:
                    super::CatalogCommand::Fold {
                        rebuild_key_index,
                        field,
                        batch_entries,
                        writers_stopped,
                        ..
                    },
            } = try_parse(extra)
                .expect("a catalog fold invocation parses")
                .command
            else {
                panic!("expected the catalog fold subcommand");
            };
            (rebuild_key_index, field, batch_entries, writers_stopped)
        };
        assert_eq!(parse(&[]), (false, None, 250_000, false));
        assert_eq!(
            parse(&[
                "--rebuild-key-index",
                "--field",
                "user_id",
                "--batch-entries",
                "7",
                "--writers-stopped",
            ]),
            (true, Some("user_id".to_string()), 7, true)
        );
        for (extra, kind) in [
            (
                &["--field", "user_id"][..],
                clap::error::ErrorKind::MissingRequiredArgument,
            ),
            (
                &["--batch-entries", "7"],
                clap::error::ErrorKind::MissingRequiredArgument,
            ),
            (
                &["--rebuild-key-index", "--key-index-leaves"],
                clap::error::ErrorKind::ArgumentConflict,
            ),
            (
                &["--rebuild-key-index", "--no-key-index-leaves"],
                clap::error::ErrorKind::ArgumentConflict,
            ),
            (
                &["--rebuild-key-index", "--max-flush-lifetime", "0s"],
                clap::error::ErrorKind::ArgumentConflict,
            ),
            (
                &["--rebuild-key-index", "--batch-entries", "0"],
                clap::error::ErrorKind::ValueValidation,
            ),
        ] {
            let err = match try_parse(extra) {
                Ok(_) => panic!("{extra:?} must be refused"),
                Err(err) => err,
            };
            assert_eq!(err.kind(), kind, "{extra:?}: {err}");
        }
    }

    /// Issue #1920: `--refold-from-hour` and `--refold-to-hour` require each
    /// other and conflict with `--rebuild-key-index`.
    #[test]
    fn catalog_fold_refold_hours_flags() {
        let try_parse = |extra: &[&str]| {
            let argv = ["ravel", "catalog", "fold", "--tenant", "acme"]
                .iter()
                .chain(extra)
                .copied()
                .collect::<Vec<_>>();
            Cli::try_parse_from(argv)
        };
        let parse = |extra: &[&str]| {
            let Command::Catalog {
                command:
                    super::CatalogCommand::Fold {
                        refold_from_hour,
                        refold_to_hour,
                        ..
                    },
            } = try_parse(extra)
                .expect("a catalog fold invocation parses")
                .command
            else {
                panic!("expected the catalog fold subcommand");
            };
            (refold_from_hour, refold_to_hour)
        };
        assert_eq!(parse(&[]), (None, None));
        assert_eq!(
            parse(&["--refold-from-hour", "5", "--refold-to-hour", "7"]),
            (Some(5), Some(7))
        );
        for (extra, kind) in [
            (
                &["--refold-from-hour", "5"][..],
                clap::error::ErrorKind::MissingRequiredArgument,
            ),
            (
                &["--refold-to-hour", "5"],
                clap::error::ErrorKind::MissingRequiredArgument,
            ),
            (
                &[
                    "--refold-from-hour",
                    "5",
                    "--refold-to-hour",
                    "5",
                    "--rebuild-key-index",
                ],
                clap::error::ErrorKind::ArgumentConflict,
            ),
            (
                &["--refold-from-hour", "5", "--rebuild-key-index"],
                clap::error::ErrorKind::ArgumentConflict,
            ),
            (
                &["--refold-to-hour", "5", "--rebuild-key-index"],
                clap::error::ErrorKind::ArgumentConflict,
            ),
        ] {
            let err = match try_parse(extra) {
                Ok(_) => panic!("{extra:?} must be refused"),
                Err(err) => err,
            };
            assert_eq!(err.kind(), kind, "{extra:?}: {err}");
        }
    }

    /// `catalog fold` exits 3 on `RefoldHoursLeft` and leaves every other
    /// error to the default exit 1.
    #[tokio::test]
    async fn catalog_fold_exit_code_maps_refold_hours_left_to_3() {
        let report = ravel_catalog::Catalog::new(
            std::sync::Arc::new(ravel_object_store::memory::MemoryStore::new()),
            ravel_catalog::CatalogConfig::default(),
        )
        .expect("catalog")
        .fold(
            &ravel_types::TenantId::new("cli-refold-exit").hash(),
            ravel_types::Signal::Metrics,
            uuid::Uuid::new_v4(),
            0,
            &[],
            None,
        )
        .await
        .expect("fold");
        let left = anyhow::Error::new(ravel_cli::catalog::RefoldHoursLeft {
            tenant: "cli-refold-exit".to_string(),
            signal: ravel_types::Signal::Metrics,
            figures: ravel_cli::catalog::RefoldFigures {
                asked: 1,
                relisted: 0,
                not_named: 0,
                unsealed: 1,
                not_advanced: 0,
            },
            report,
        });
        assert_eq!(super::catalog_fold_exit_code(&left), Some(3));
        assert_eq!(ravel_cli::catalog::REFOLD_HOURS_LEFT_EXIT, 3);
        assert_eq!(
            super::catalog_fold_exit_code(&anyhow::anyhow!("fold failed: store outage")),
            None
        );
        assert_ne!(
            ravel_cli::catalog::REFOLD_HOURS_LEFT_EXIT,
            ravel_cli::load::INGEST_HOUR_STRIDE_REFUSED_EXIT
        );
    }

    /// The help `--help` prints for `--refold-from-hour` and
    /// `--refold-to-hour` names the range cap `RefoldHours::request`
    /// enforces, and the reconcile window it says counts as re-listed.
    #[test]
    fn catalog_fold_refold_help_names_the_cap() {
        let cmd = <Cli as clap::CommandFactory>::command();
        let fold = cmd
            .find_subcommand("catalog")
            .and_then(|catalog| catalog.find_subcommand("fold"))
            .expect("catalog fold");
        let help = |id: &str| {
            let arg = fold
                .get_arguments()
                .find(|arg| arg.get_id() == id)
                .unwrap_or_else(|| panic!("{id} is a catalog fold flag"));
            arg.get_long_help()
                .or(arg.get_help())
                .unwrap_or_else(|| panic!("{id} has help"))
                .to_string()
        };
        let cap = ravel_cli::catalog::refold_hours_cap();
        let from = help("refold_from_hour");
        for phrase in [
            format!("A range of more than {cap} hours"),
            format!("split it into runs of at most {cap} hours"),
        ] {
            assert!(from.contains(&phrase), "{phrase:?} missing:\n{from}");
        }
        let window = ravel_catalog::CatalogConfig::default().fold_reconcile_window_hours;
        assert!(
            from.contains(&format!("every one from {window} hours below the")),
            "{from}"
        );
        let to = help("refold_to_hour");
        assert!(
            to.contains(&format!("a range of more than {cap} hours is refused")),
            "{to}"
        );
    }

    /// Issue #4376: `--key-index-repair-hold-bytes` is unset by default (the
    /// catalog derives the cap from the pair budget), takes any byte count
    /// with `--rebuild-key-index`, 0 included, and is refused without it.
    #[test]
    fn catalog_fold_key_index_repair_hold_bytes_flag() {
        let try_parse = |extra: &[&str]| {
            let argv = ["ravel", "catalog", "fold", "--tenant", "acme"]
                .iter()
                .chain(extra)
                .copied()
                .collect::<Vec<_>>();
            Cli::try_parse_from(argv)
        };
        let hold = |extra: &[&str]| {
            let Command::Catalog {
                command:
                    super::CatalogCommand::Fold {
                        key_index_repair_hold_bytes,
                        ..
                    },
            } = try_parse(extra)
                .expect("a catalog fold invocation parses")
                .command
            else {
                panic!("expected the catalog fold subcommand");
            };
            key_index_repair_hold_bytes
        };
        assert_eq!(hold(&["--rebuild-key-index"]), None);
        assert_eq!(
            hold(&["--rebuild-key-index", "--key-index-repair-hold-bytes", "0"]),
            Some(0)
        );
        assert_eq!(
            hold(&[
                "--rebuild-key-index",
                "--key-index-repair-hold-bytes",
                "592000000"
            ]),
            Some(592_000_000)
        );
        let err = match try_parse(&["--key-index-repair-hold-bytes", "0"]) {
            Ok(_) => panic!("the hold flag must be refused without --rebuild-key-index"),
            Err(err) => err,
        };
        assert_eq!(
            err.kind(),
            clap::error::ErrorKind::MissingRequiredArgument,
            "{err}"
        );
    }

    /// The shipped write-concurrency and object-size defaults, read where an
    /// operator meets them: `ravel load` with none of the window or target
    /// flags given (issues #800, #2753). `--pipeline-depth` and
    /// `--target-bytes` must reach the loader unset, so it derives both from
    /// the first batch; a `default_value_t` on either would pin the layout the
    /// derived default replaced.
    #[test]
    fn load_write_window_flags_default_to_the_documented_constants() {
        let cli = Cli::try_parse_from([
            "ravel",
            "load",
            "--parquet",
            "hits.parquet",
            "--tenant",
            "acme",
            "--mapping",
            "hits.toml",
        ])
        .expect("a load invocation with no window flags parses");

        let Command::Load {
            pipeline_depth,
            target_bytes,
            max_inflight_flushes,
            ..
        } = cli.command
        else {
            panic!("expected the load subcommand");
        };

        assert_eq!(
            pipeline_depth, None,
            "--pipeline-depth must reach the loader unset so it is derived"
        );
        assert_eq!(
            target_bytes, None,
            "--target-bytes must reach the loader unset so it is derived"
        );
        assert_eq!(
            max_inflight_flushes,
            ravel_cli::load::DEFAULT_MAX_INFLIGHT_FLUSHES,
            "--max-inflight-flushes must default to DEFAULT_MAX_INFLIGHT_FLUSHES"
        );
    }

    /// `--max-flush-delay` is absent by default (so the loader resolves it to
    /// `DEFAULT_MAX_FLUSH_DELAY` on every signal) and, when given, parses humantime into
    /// the `Option<Duration>` the load handler threads on (issue #801).
    #[test]
    fn max_flush_delay_flag_is_optional_and_parses_humantime() {
        let base = [
            "ravel",
            "load",
            "--parquet",
            "hits.parquet",
            "--tenant",
            "acme",
            "--mapping",
            "hits.toml",
        ];

        let Command::Load {
            max_flush_delay, ..
        } = Cli::try_parse_from(base)
            .expect("a load with no --max-flush-delay parses")
            .command
        else {
            panic!("expected the load subcommand");
        };
        assert_eq!(
            max_flush_delay, None,
            "an omitted --max-flush-delay reaches the loader unset"
        );

        let Command::Load {
            max_flush_delay, ..
        } = Cli::try_parse_from(base.iter().copied().chain(["--max-flush-delay", "10m"]))
            .expect("a load with --max-flush-delay 10m parses")
            .command
        else {
            panic!("expected the load subcommand");
        };
        assert_eq!(
            max_flush_delay,
            Some(std::time::Duration::from_secs(600)),
            "--max-flush-delay 10m reaches the field as 600s"
        );
    }

    /// `--ack-margin` is absent by default, parses whole seconds, and is
    /// refused at parse time at `0` with a message naming the flag.
    #[test]
    fn ack_margin_flag_parses_seconds_and_refuses_zero() {
        let base = [
            "ravel",
            "load",
            "--parquet",
            "hits.parquet",
            "--tenant",
            "acme",
            "--mapping",
            "hits.toml",
        ];

        let Command::Load { ack_margin, .. } = Cli::try_parse_from(base)
            .expect("a load with no --ack-margin parses")
            .command
        else {
            panic!("expected the load subcommand");
        };
        assert_eq!(ack_margin, None);

        let Command::Load { ack_margin, .. } =
            Cli::try_parse_from(base.iter().copied().chain(["--ack-margin", "90"]))
                .expect("a load with --ack-margin 90 parses")
                .command
        else {
            panic!("expected the load subcommand");
        };
        assert_eq!(ack_margin, Some(std::time::Duration::from_secs(90)));

        let err = Cli::try_parse_from(base.iter().copied().chain(["--ack-margin", "0"]))
            .expect_err("--ack-margin 0 is refused at parse");
        let text = err.to_string();
        assert!(
            text.contains("--ack-margin must be at least 1 second"),
            "{text}"
        );
    }

    /// `--zstd-level` defaults to 3, carries a negative level, and is refused
    /// at parse time outside zstd's range with the typed error's message.
    #[test]
    fn zstd_level_flag_defaults_to_3_and_refuses_out_of_range() {
        let base = [
            "ravel",
            "load",
            "--parquet",
            "hits.parquet",
            "--tenant",
            "acme",
            "--mapping",
            "hits.toml",
        ];
        let level_of = |extra: &[&str]| match Cli::try_parse_from(
            base.iter().copied().chain(extra.iter().copied()),
        )
        .map(|cli| cli.command)
        {
            Ok(Command::Load { zstd_level, .. }) => Ok(zstd_level.get()),
            Ok(_) => panic!("expected the load subcommand"),
            Err(e) => Err(e.to_string()),
        };
        assert_eq!(level_of(&[]), Ok(3));
        assert_eq!(level_of(&["--zstd-level", "19"]), Ok(19));
        assert_eq!(level_of(&["--zstd-level", "-5"]), Ok(-5));
        assert_eq!(level_of(&["--zstd-level", "22"]), Ok(22));
        for bad in ["23", "-131073"] {
            let err = level_of(&["--zstd-level", bad]).expect_err("out of range");
            assert!(
                err.contains(&format!(
                    "RLOG zstd level {bad} is outside zstd's accepted range -131072..=22"
                )),
                "{err}"
            );
        }
    }

    /// `--group-target-blocks` defaults to 32, the writer's own row-group
    /// size, and 0 is refused at parse time with a message naming the flag.
    #[test]
    fn group_target_blocks_flag_defaults_to_32_and_refuses_zero() {
        let base = [
            "ravel",
            "load",
            "--parquet",
            "hits.parquet",
            "--tenant",
            "acme",
            "--mapping",
            "hits.toml",
        ];
        let blocks_of = |extra: &[&str]| match Cli::try_parse_from(
            base.iter().copied().chain(extra.iter().copied()),
        )
        .map(|cli| cli.command)
        {
            Ok(Command::Load {
                group_target_blocks,
                ..
            }) => Ok(group_target_blocks.get()),
            Ok(_) => panic!("expected the load subcommand"),
            Err(e) => Err(e.to_string()),
        };
        assert_eq!(blocks_of(&[]), Ok(32));
        assert_eq!(
            blocks_of(&[]),
            Ok(ravel_logseg::RlogConfig::default().group_target_blocks),
            "the default is the writer's"
        );
        assert_eq!(blocks_of(&["--group-target-blocks", "1"]), Ok(1));
        assert_eq!(blocks_of(&["--group-target-blocks", "512"]), Ok(512));
        let err = blocks_of(&["--group-target-blocks", "0"]).expect_err("0 is refused");
        assert!(
            err.contains(
                "invalid --group-target-blocks: RLOG row-group size must be at least 1 block"
            ),
            "{err}"
        );
        let err = blocks_of(&["--group-target-blocks", "x"]).expect_err("not a number");
        assert!(err.contains("invalid --group-target-blocks 'x'"), "{err}");
    }

    /// `--chunk-order` defaults to no order, the writer's own default, keeps
    /// the given order rather than sorting it, and refuses a repeated or empty
    /// name at parse time with a message naming the flag and the name.
    #[test]
    fn chunk_order_flag_defaults_to_empty_and_refuses_a_repeated_name() {
        let base = [
            "ravel",
            "load",
            "--parquet",
            "hits.parquet",
            "--tenant",
            "acme",
            "--mapping",
            "hits.toml",
        ];
        let order_of = |extra: &[&str]| match Cli::try_parse_from(
            base.iter().copied().chain(extra.iter().copied()),
        )
        .map(|cli| cli.command)
        {
            Ok(Command::Load { chunk_order, .. }) => {
                Ok(chunk_order.unwrap_or_default().get().to_vec())
            }
            Ok(_) => panic!("expected the load subcommand"),
            Err(e) => Err(e.to_string()),
        };
        assert_eq!(order_of(&[]), Ok(Vec::new()));
        assert_eq!(
            order_of(&[]),
            Ok(ravel_logseg::RlogConfig::default().chunk_order.to_vec()),
            "the default is the writer's"
        );
        assert_eq!(
            order_of(&["--chunk-order", "UserID,SearchPhrase"]),
            Ok(vec!["UserID", "SearchPhrase"])
        );
        let err = order_of(&["--chunk-order", "UserID,SearchPhrase,UserID"])
            .expect_err("a repeated name is refused");
        assert!(
            err.contains("invalid --chunk-order: RLOG chunk order names \"UserID\" more than once"),
            "{err}"
        );
        let err = order_of(&["--chunk-order", "UserID,,SearchPhrase"])
            .expect_err("an empty name is refused");
        assert!(
            err.contains("invalid --chunk-order: RLOG chunk order name 1 is empty"),
            "{err}"
        );
        for padded in [" a", "a "] {
            let err = order_of(&["--chunk-order", padded])
                .expect_err("a whitespace-padded name is refused");
            assert!(
                err.contains(&format!(
                    "invalid --chunk-order: RLOG chunk order name {padded:?} has leading or \
                     trailing whitespace"
                )),
                "{err}"
            );
        }
    }

    /// `commit decode` prints every scalar line it printed before, in order,
    /// then the record's field 20 stamp: the wire entries (a both-sums entry
    /// included) and `kept` from `read_commit_record`, compared whole.
    #[test]
    fn commit_decode_prints_the_scalar_lines_then_the_stamp() {
        use ravel_proto::commit::v1::declared_column_stat_value::Kind;
        use ravel_proto::commit::v1::{
            CommitRecord, DeclaredColumnMinMax, DeclaredColumnStatValue,
        };
        let i64v = |v| {
            Some(DeclaredColumnStatValue {
                kind: Some(Kind::I64(v)),
            })
        };
        let wide = 10 * (1i128 << 62);
        let record = CommitRecord {
            format_version: 1,
            tenant_hash: vec![0xAB; 16],
            signal: 3,
            shard: 2,
            writer_id: "w".to_string(),
            writer_epoch: 4,
            writer_seq: 5,
            object_key: "t/k/l/l0/x.rlog".to_string(),
            object_size: 6,
            content_hash: vec![0xCD; 2],
            sample_count: 10,
            series_count: 7,
            min_event_ts_ns: 8,
            max_event_ts_ns: 9,
            min_ingest_ts_ns: 11,
            max_ingest_ts_ns: 12,
            segment_format_version: 13,
            created_unix_ns: 14,
            ingest_hour_bucket: 15,
            declared_column_stats: vec![
                DeclaredColumnMinMax {
                    name: "AdvEngineID".to_string(),
                    declared_type: 2,
                    min: i64v(0),
                    max: i64v(3),
                    null_count: 0,
                    sum: Some(12),
                    sum_wide: Vec::new(),
                    zero_count: Some(4),
                },
                DeclaredColumnMinMax {
                    name: "UserID".to_string(),
                    declared_type: 2,
                    min: i64v(1 << 62),
                    max: i64v(1 << 62),
                    null_count: 0,
                    sum: None,
                    sum_wide: wide.to_le_bytes().to_vec(),
                    zero_count: None,
                },
                DeclaredColumnMinMax {
                    name: "Both".to_string(),
                    declared_type: 2,
                    min: i64v(1 << 62),
                    max: i64v(1 << 62),
                    null_count: 0,
                    sum: Some(1),
                    sum_wide: wide.to_le_bytes().to_vec(),
                    zero_count: None,
                },
            ],
        };
        let want: Vec<String> = [
            "format_version: 1",
            "tenant_hash: abababababababababababababababab",
            "signal: 3",
            "shard: 2",
            "writer_id: w",
            "writer_epoch: 4",
            "writer_seq: 5",
            "object_key: t/k/l/l0/x.rlog",
            "object_size: 6",
            "content_hash: cdcd",
            "sample_count: 10",
            "series_count: 7",
            "min_event_ts_ns: 8",
            "max_event_ts_ns: 9",
            "min_ingest_ts_ns: 11",
            "max_ingest_ts_ns: 12",
            "segment_format_version: 13",
            "created_unix_ns: 14",
            "ingest_hour_bucket: 15",
            "stamp[0]: name=\"AdvEngineID\" declared_type=2 (I64) min=0 max=3 null_count=0 \
             sum=12 sum_wide=ABSENT zero_count=4",
            "stamp[1]: name=\"UserID\" declared_type=2 (I64) min=4611686018427387904 \
             max=4611686018427387904 null_count=0 sum=ABSENT sum_wide=46116860184273879040 \
             zero_count=ABSENT",
            "stamp[2]: name=\"Both\" declared_type=2 (I64) min=4611686018427387904 \
             max=4611686018427387904 null_count=0 sum=1 sum_wide=46116860184273879040 \
             zero_count=ABSENT",
            "stamp: entries=3 kept=2",
        ]
        .iter()
        .map(|l| l.to_string())
        .collect();
        assert_eq!(commit_decode_lines(&record), want);
    }

    /// `load` carries `--no-declared-stat-aggregates` as the emit switch:
    /// absent means emit, the flag withholds, and it takes no value.
    #[test]
    fn load_carries_the_declared_stat_aggregates_opt_out() {
        let parse = |extra: &[&str]| {
            Cli::try_parse_from(
                [
                    "ravel",
                    "load",
                    "--parquet",
                    "x.parquet",
                    "--tenant",
                    "acme",
                    "--mapping",
                    "m.toml",
                ]
                .iter()
                .copied()
                .chain(extra.iter().copied()),
            )
            .map(|cli| match cli.command {
                Command::Load {
                    emit_declared_stat_aggregates,
                    ..
                } => emit_declared_stat_aggregates,
                _ => panic!("expected the load subcommand"),
            })
        };
        assert!(parse(&[]).expect("no flag"), "absent means emit");
        assert!(!parse(&["--no-declared-stat-aggregates"]).expect("the opt-out"));
        let err = parse(&["--no-declared-stat-aggregates=true"]).expect_err("takes no value");
        assert_eq!(err.kind(), clap::error::ErrorKind::TooManyValues, "{err}");
    }

    /// `maintain compact-bucket`, `compact-tenant` and `migrate` each carry
    /// `--no-declared-stat-aggregates` as the emit switch: absent means emit,
    /// the flag withholds, and it takes no value.
    #[test]
    fn maintain_producers_carry_the_declared_stat_aggregates_opt_out() {
        let commands: [&[&str]; 3] = [
            &[
                "compact-bucket",
                "--tenant",
                "acme",
                "--signal",
                "logs",
                "--shard",
                "0",
                "--hour",
                "100",
            ],
            &["compact-tenant", "--tenant", "acme", "--signal", "logs"],
            &["migrate", "--tenant", "acme", "--signal", "logs"],
        ];
        for command in commands {
            let parse = |extra: &[&str]| {
                Cli::try_parse_from(
                    ["ravel", "maintain"]
                        .iter()
                        .chain(command.iter())
                        .chain(extra.iter())
                        .copied(),
                )
                .map(|cli| match cli.command {
                    Command::Maintain {
                        command:
                            super::MaintainCommand::CompactBucket {
                                emit_declared_stat_aggregates,
                                ..
                            }
                            | super::MaintainCommand::CompactTenant {
                                emit_declared_stat_aggregates,
                                ..
                            }
                            | super::MaintainCommand::Migrate {
                                emit_declared_stat_aggregates,
                                ..
                            },
                    } => emit_declared_stat_aggregates,
                    _ => panic!("expected a maintain producer"),
                })
            };
            let name = command[0];
            assert!(parse(&[]).expect("no flag"), "{name}: absent means emit");
            assert!(
                !parse(&["--no-declared-stat-aggregates"]).expect("the opt-out"),
                "{name}: the flag withholds"
            );
            let err = parse(&["--no-declared-stat-aggregates=true"]).expect_err("takes no value");
            assert_eq!(
                err.kind(),
                clap::error::ErrorKind::TooManyValues,
                "{name}: {err}"
            );
        }
    }

    /// `catalog inspect --entries` parses, and with `--json` clap refuses it:
    /// the JSON form reads HEAD alone and has no entries to list.
    #[test]
    fn catalog_inspect_entries_conflicts_with_json() {
        let parse = |extra: &[&str]| {
            Cli::try_parse_from(
                ["ravel", "catalog", "inspect", "--tenant", "acme"]
                    .iter()
                    .copied()
                    .chain(extra.iter().copied()),
            )
            .map(|cli| match cli.command {
                Command::Catalog {
                    command: CatalogCommand::Inspect { entries, json, .. },
                } => (entries, json),
                _ => panic!("expected catalog inspect"),
            })
        };
        assert_eq!(parse(&[]).expect("plain"), (false, false));
        assert_eq!(parse(&["--entries"]).expect("entries"), (true, false));
        let err = parse(&["--entries", "--json"]).expect_err("a conflict");
        assert_eq!(
            err.kind(),
            clap::error::ErrorKind::ArgumentConflict,
            "{err}"
        );
    }

    /// Issue #4409: `load` with no `--page-choice` writes the pages an
    /// explicit `--page-choice exhaustive` load writes, byte for byte, on a
    /// file where the estimated load's pages differ. The value clap resolves
    /// with no flag is handed to `ravel_cli::load::run`, the function `main`
    /// dispatches `load` to; an unknown value is refused at parse time.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn load_without_page_choice_writes_the_exhaustive_loads_pages() {
        use std::sync::Arc;

        use arrow::array::{ArrayRef, Int64Array, StringArray};
        use ravel_cli::load::LoadPageChoice;
        use ravel_logseg::footer::{self, kind};
        use ravel_object_store::memory::MemoryStore;
        use ravel_object_store::{GetRange, ObjectStoreBackend, list_all};

        let rows = 20_000usize;
        let now_ns: i64 = 1_790_000_000_000_000_000;
        let dir = tempfile::tempdir().expect("tempdir");
        let parquet = dir.path().join("logs.parquet");
        let mapping = dir.path().join("mapping.toml");
        std::fs::write(
            &mapping,
            "ts_column = \"ts\"\nts_unit = \"nanos\"\n\n\
             [[resource_attribute]]\nkey = \"service.name\"\ncolumn = \"svc\"\ntype = \"str\"\n\n\
             [[attribute]]\nkey = \"user\"\ncolumn = \"user\"\ntype = \"str\"\n",
        )
        .expect("write mapping");
        let words = ["alpha-bravo-charlie-delta", "echo-foxtrot-golf-hotel-india"];
        let batch = arrow::record_batch::RecordBatch::try_from_iter(vec![
            (
                "ts",
                Arc::new(Int64Array::from_iter_values(
                    (0..rows).map(|i| now_ns - 60_000_000_000 + i as i64 * 1_000),
                )) as ArrayRef,
            ),
            (
                "svc",
                Arc::new(StringArray::from(vec!["api"; rows])) as ArrayRef,
            ),
            (
                "user",
                Arc::new(StringArray::from_iter_values(
                    (0..rows).map(|i| words[i % 2]),
                )) as ArrayRef,
            ),
        ])
        .expect("batch");
        let file = std::fs::File::create(&parquet).expect("create parquet");
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).expect("arrow writer");
        writer.write(&batch).expect("write batch");
        writer.close().expect("close writer");

        let parquet_arg = parquet.to_str().expect("utf8 path");
        let mapping_arg = mapping.to_str().expect("utf8 path");
        let base = [
            "ravel",
            "load",
            "--parquet",
            parquet_arg,
            "--tenant",
            "acme",
            "--mapping",
            mapping_arg,
        ];
        let choice_of = |extra: &[&str]| match Cli::try_parse_from(
            base.iter().copied().chain(extra.iter().copied()),
        )
        .map(|cli| cli.command)
        {
            Ok(Command::Load { page_choice, .. }) => Ok(page_choice),
            Ok(_) => panic!("expected the load subcommand"),
            Err(e) => Err(e.to_string()),
        };
        assert_eq!(
            choice_of(&["--page-choice", "estimated"]),
            Ok(LoadPageChoice::Estimated)
        );
        let err = choice_of(&["--page-choice", "fastest"]).expect_err("an unknown choice");
        assert!(err.contains("invalid value 'fastest'"), "{err}");

        // Each written object's PAGE_DIR and BLOCKS bytes: everything but the
        // footer, which carries the writer identity each load draws afresh.
        let (parquet, mapping) = (&parquet, &mapping);
        let pages_of = |choice: LoadPageChoice| async move {
            let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
            ravel_cli::load::run(
                Arc::clone(&store),
                parquet,
                "acme",
                mapping,
                ravel_cli::maintain::SignalArg::Logs,
                1,
                rows,
                0,
                None,
                Some(1),
                1,
                ravel_cli::load::DEFAULT_DECODE_QUEUE_BATCHES,
                None,
                Some(ravel_cli::load::PER_BATCH_TARGET_BYTES),
                None,
                None,
                ravel_ingest::RlogZstdLevel::DEFAULT,
                ravel_ingest::RlogGroupTargetBlocks::DEFAULT,
                ravel_ingest::RlogChunkOrder::DEFAULT,
                choice,
                ravel_cli::load::DeclaredStatAggregates::default(),
                None,
                false,
                &ravel_cli::ipcrypt::IpcryptPolicy::empty(),
                None,
                now_ns,
            )
            .await
            .expect("load succeeds");
            let mut out = Vec::new();
            for meta in list_all(store.as_ref(), "").await.expect("list") {
                let data = store
                    .get(&meta.key, GetRange::Full)
                    .await
                    .expect("get")
                    .data;
                let Ok(f) = footer::open(&data) else { continue };
                let range = |k| {
                    let s = f.section(k).expect("section");
                    data[s.offset as usize..(s.offset + s.len) as usize].to_vec()
                };
                out.push((range(kind::PAGE_DIR), range(kind::BLOCKS)));
            }
            assert!(!out.is_empty(), "the load wrote an object");
            out
        };

        let no_flag = choice_of(&[]).expect("parses");
        let default_pages = pages_of(no_flag).await;
        let estimated = pages_of(LoadPageChoice::Estimated).await;
        let exhaustive = pages_of(LoadPageChoice::Exhaustive).await;
        assert_ne!(
            estimated, exhaustive,
            "the file must make the two choices write different pages"
        );
        assert!(
            default_pages == exhaustive,
            "with no --page-choice the load writes {no_flag:?} pages, not the exhaustive load's"
        );
    }

    /// Issue #1184's classification: `load`, `typed-attr-column set`,
    /// `clustering-key set`/`clear`, `bloom-scope set`, `body-path
    /// declare`/`remove`, `hold set`/`clear`,
    /// `erase submit`, `provision adopt`/`reshard`, `gc-config
    /// set`, `commit reconstruct`, `catalog fold`, and the mutating `maintain`
    /// subcommands write; their `show`/`list`/`status`/`decode`/`inspect`
    /// siblings do not, and neither do the bucket-root writers `store
    /// qualify` and `tenant token upsert`/`revoke` (see `command_is_write`'s
    /// comments for why the latter two are deliberately left ungated).
    ///
    /// `maintain migrate --dry-run` runs only the read-only re-audit, so it is
    /// a read even with `--reencode-compaction-parts`: replacing
    /// `MaintainCommand::Migrate { dry_run, .. } => !dry_run,` in
    /// `command_is_write` with `=> true` fails the dry-run migrate case.
    #[test]
    fn command_is_write_classifies_the_named_shapes() {
        let cases: &[(&[&str], bool)] = &[
            (
                &[
                    "ravel",
                    "load",
                    "--parquet",
                    "h.parquet",
                    "--tenant",
                    "t",
                    "--mapping",
                    "m.toml",
                ],
                true,
            ),
            (&["ravel", "typed-attr-column", "set", "t", "k:str"], true),
            (&["ravel", "typed-attr-column", "show", "t"], false),
            (
                &[
                    "ravel",
                    "clustering-key",
                    "set",
                    "--tenant",
                    "t",
                    "--column",
                    "k",
                    "--bucket-width",
                    "6h",
                    "--readers-rolled-out",
                ],
                true,
            ),
            (
                &[
                    "ravel",
                    "clustering-key",
                    "clear",
                    "--tenant",
                    "t",
                    "--readers-rolled-out",
                ],
                true,
            ),
            (&["ravel", "clustering-key", "show", "--tenant", "t"], false),
            (
                &[
                    "ravel",
                    "bloom-scope",
                    "set",
                    "--tenant",
                    "t",
                    "--scope",
                    "text",
                    "--readers-rolled-out",
                ],
                true,
            ),
            (&["ravel", "bloom-scope", "show", "--tenant", "t"], false),
            (
                &[
                    "ravel",
                    "body-path",
                    "declare",
                    "--tenant",
                    "t",
                    "--key",
                    "k",
                    "--type",
                    "str",
                    "--name",
                    "k",
                ],
                true,
            ),
            (
                &[
                    "ravel",
                    "body-path",
                    "remove",
                    "--tenant",
                    "t",
                    "--name",
                    "k",
                ],
                true,
            ),
            (&["ravel", "body-path", "list", "--tenant", "t"], false),
            (&["ravel", "body-path", "suggest", "--tenant", "t"], false),
            (
                &["ravel", "hold", "set", "--tenant", "t", "--scope", "t/x/"],
                true,
            ),
            (
                &["ravel", "hold", "clear", "--tenant", "t", "--scope", "t/x/"],
                true,
            ),
            (&["ravel", "hold", "list", "--tenant", "t"], false),
            (&["ravel", "compat", "init"], false),
            (&["ravel", "compat", "status"], false),
            (
                &[
                    "ravel",
                    "erase",
                    "submit",
                    "--tenant",
                    "t",
                    "--signal",
                    "logs",
                    "--matcher",
                    "k=v",
                ],
                true,
            ),
            (
                &[
                    "ravel", "erase", "status", "--tenant", "t", "--signal", "logs",
                ],
                false,
            ),
            (
                &[
                    "ravel",
                    "ipcrypt",
                    "set-policy",
                    "--ipcrypt-config",
                    "p.toml",
                ],
                true,
            ),
            (
                &[
                    "ravel",
                    "ipcrypt",
                    "encrypt",
                    "--tenant",
                    "t",
                    "--variant",
                    "deterministic",
                    "192.0.2.1",
                ],
                false,
            ),
            (
                &[
                    "ravel",
                    "ipcrypt",
                    "decrypt",
                    "--tenant",
                    "t",
                    "--variant",
                    "prefix",
                    "--epoch",
                    "2",
                    "192.0.2.1",
                ],
                false,
            ),
            (
                &[
                    "ravel",
                    "provision",
                    "adopt",
                    "--tenant",
                    "t",
                    "--shards",
                    "4",
                ],
                true,
            ),
            (
                &[
                    "ravel",
                    "provision",
                    "reshard",
                    "--tenant",
                    "t",
                    "--signal",
                    "logs",
                    "--shard-count",
                    "8",
                ],
                true,
            ),
            (
                &[
                    "ravel",
                    "gc-config",
                    "set",
                    "--protection-horizon",
                    "25h",
                    "--grace",
                    "24h",
                    "--max-query-duration",
                    "1h",
                    "--max-flush-lifetime",
                    "1h",
                ],
                true,
            ),
            (&["ravel", "gc-config", "show"], false),
            (&["ravel", "tenancy", "show"], false),
            (&["ravel", "tenancy", "resolve", "t"], false),
            (
                &[
                    "ravel",
                    "commit",
                    "reconstruct",
                    "--tenant",
                    "t",
                    "--signal",
                    "logs",
                    "--shard",
                    "0",
                ],
                true,
            ),
            (&["ravel", "commit", "decode", "some-key"], false),
            (&["ravel", "catalog", "fold", "--tenant", "t"], true),
            (&["ravel", "catalog", "list", "--tenant", "t"], false),
            (
                &[
                    "ravel", "maintain", "sweep", "--tenant", "t", "--signal", "logs", "--shard",
                    "0",
                ],
                true,
            ),
            // `--dry-run` reports the plan and mutates nothing, so it is a read
            // even on the commands whose non-dry form writes. Gating it would
            // stop an operator inspecting the plan on a marker-less bucket.
            (
                &[
                    "ravel",
                    "maintain",
                    "sweep",
                    "--tenant",
                    "t",
                    "--signal",
                    "logs",
                    "--shard",
                    "0",
                    "--dry-run",
                ],
                false,
            ),
            (
                &[
                    "ravel",
                    "maintain",
                    "compact-tenant",
                    "--tenant",
                    "t",
                    "--signal",
                    "logs",
                    "--dry-run",
                ],
                false,
            ),
            (
                &[
                    "ravel",
                    "maintain",
                    "migrate",
                    "--tenant",
                    "t",
                    "--signal",
                    "logs",
                    "--reencode-compaction-parts",
                ],
                true,
            ),
            (
                &[
                    "ravel",
                    "maintain",
                    "migrate",
                    "--tenant",
                    "t",
                    "--signal",
                    "logs",
                    "--reencode-compaction-parts",
                    "--dry-run",
                ],
                false,
            ),
            (
                &[
                    "ravel", "maintain", "status", "--tenant", "t", "--signal", "logs", "--shard",
                    "0", "--hour", "0",
                ],
                false,
            ),
            (&["ravel", "store", "qualify"], false),
            (
                &[
                    "ravel",
                    "tenant",
                    "token",
                    "upsert",
                    "--deployment-key-file",
                    "k",
                    "--token",
                    "tok",
                    "--tenant",
                    "t",
                ],
                false,
            ),
            (
                &[
                    "ravel",
                    "tenant",
                    "token",
                    "list",
                    "--deployment-key-file",
                    "k",
                ],
                false,
            ),
            (
                &[
                    "ravel", "parquet", "sweep", "--tenant", "t", "--grace", "1h",
                ],
                true,
            ),
            (&["ravel", "parquet", "ls", "--tenant", "t"], false),
            (
                &[
                    "ravel", "parquet", "repair", "--tenant", "t", "--table", "hits",
                ],
                false,
            ),
            (
                &[
                    "ravel", "parquet", "repair", "--tenant", "t", "--table", "hits", "--delete",
                ],
                true,
            ),
            (
                &["ravel", "parquet", "repair", "--tenant", "t", "--stray"],
                false,
            ),
            (
                &[
                    "ravel", "parquet", "repair", "--tenant", "t", "--stray", "--delete",
                ],
                true,
            ),
            (
                &[
                    "ravel",
                    "parquet",
                    "repair",
                    "--tenant",
                    "t",
                    "--stray",
                    "--delete",
                    "--include-reserved-names",
                ],
                true,
            ),
            (
                &[
                    "ravel",
                    "parquet",
                    "repair",
                    "--tenant",
                    "t",
                    "--table",
                    "hits",
                    "--delete-version",
                    "5",
                ],
                true,
            ),
            (
                &[
                    "ravel",
                    "tenant",
                    "parquet-grant",
                    "add",
                    "--tenant",
                    "t",
                    "--location",
                    "s3://lake/data/",
                    "--profile",
                    "lake",
                ],
                true,
            ),
            (
                &[
                    "ravel",
                    "tenant",
                    "parquet-grant",
                    "remove",
                    "--tenant",
                    "t",
                    "--location",
                    "s3://lake/data/",
                ],
                true,
            ),
            (
                &["ravel", "tenant", "parquet-grant", "ls", "--tenant", "t"],
                false,
            ),
            (&["ravel", "agents", "list", "--tenant", "t"], false),
            (
                &[
                    "ravel",
                    "agents",
                    "reconcile",
                    "e",
                    "--attempt",
                    "1",
                    "--authorize-attempt",
                    "--token",
                    "x",
                ],
                false,
            ),
            (&["ravel", "agents", "dev"], false),
            (&["ravel", "agents", "scaffold", "d"], false),
            (&["ravel", "cluster", "status"], false),
            (&["ravel", "cluster", "status", "--tenant", "t"], false),
        ];
        for (args, expect_write) in cases {
            let cli =
                Cli::try_parse_from(*args).unwrap_or_else(|e| panic!("{args:?} must parse: {e}"));
            assert_eq!(
                super::command_is_write(&cli.command),
                *expect_write,
                "{args:?} classified as write={}, expected {}",
                super::command_is_write(&cli.command),
                expect_write
            );
        }
    }

    /// Every `agents` subcommand, classified on both gates: the five reads
    /// hash their `--tenant` and write nothing; `dev`, `scaffold` and
    /// `reconcile` neither hash a tenant nor write to the bucket themselves.
    /// Flipping any arm of either `Command::Agents` match fails its row.
    #[test]
    fn agents_subcommands_are_classified_on_both_gates() {
        let cases: &[(&[&str], bool, bool)] = &[
            (&["ravel", "agents", "list", "--tenant", "t"], true, false),
            (
                &[
                    "ravel", "agents", "inspect", "--tenant", "t", "--kind", "k", "--key", "a",
                ],
                true,
                false,
            ),
            (
                &["ravel", "agents", "operation", "--tenant", "t", "op_x"],
                true,
                false,
            ),
            (
                &[
                    "ravel",
                    "agents",
                    "events",
                    "--tenant",
                    "t",
                    "00112233445566778899aabbccddeeff",
                ],
                true,
                false,
            ),
            (
                &[
                    "ravel", "agents", "effects", "--tenant", "t", "--kind", "k", "--key", "a",
                ],
                true,
                false,
            ),
            (
                &[
                    "ravel",
                    "agents",
                    "reconcile",
                    "e",
                    "--attempt",
                    "1",
                    "--attach-result",
                    "{}",
                    "--token",
                    "x",
                ],
                false,
                false,
            ),
            (&["ravel", "agents", "dev"], false, false),
            (&["ravel", "agents", "scaffold", "d"], false, false),
        ];
        for (args, hashes, writes) in cases {
            let cli =
                Cli::try_parse_from(*args).unwrap_or_else(|e| panic!("{args:?} must parse: {e}"));
            assert_eq!(
                super::command_hashes_tenant(&cli.command),
                *hashes,
                "{args:?}"
            );
            assert_eq!(super::command_is_write(&cli.command), *writes, "{args:?}");
        }
    }

    /// `cluster status` writes nothing, and hashes a tenant exactly when it is
    /// given one.
    #[test]
    fn cluster_status_is_a_read_that_hashes_only_a_given_tenant() {
        for (tail, hashes) in [(&[][..], false), (&["--tenant", "t"][..], true)] {
            let args: Vec<&str> = ["ravel", "cluster", "status"]
                .iter()
                .chain(tail)
                .copied()
                .collect();
            let cli = Cli::try_parse_from(&args).expect("cluster status parses");
            assert_eq!(super::command_hashes_tenant(&cli.command), hashes);
            assert!(!super::command_is_write(&cli.command));
            assert!(super::command_scratch(&cli.command).is_none());
            assert!(super::command_tenant_kms(&cli.command).is_none());
        }
    }

    /// `parquet repair` takes exactly one of `--table` and `--stray`, and
    /// `--delete-version` only with `--table`.
    #[test]
    fn parquet_repair_takes_a_table_or_stray_and_never_both() {
        let base = ["ravel", "parquet", "repair", "--tenant", "t"];
        for tail in [
            &[][..],
            &["--delete"][..],
            &["--stray", "--table", "hits"][..],
            &["--stray", "--delete-version", "5"][..],
            &["--stray", "--include-reserved-names"][..],
            &["--table", "hits", "--delete", "--include-reserved-names"][..],
        ] {
            let args: Vec<&str> = base.iter().chain(tail).copied().collect();
            assert!(Cli::try_parse_from(&args).is_err(), "{args:?} parsed");
        }
        for (tail, include) in [
            (&["--stray", "--delete"][..], false),
            (
                &["--stray", "--delete", "--include-reserved-names"][..],
                true,
            ),
        ] {
            let args: Vec<&str> = base.iter().chain(tail).copied().collect();
            let cli = Cli::try_parse_from(&args).expect("parse");
            assert!(
                matches!(
                    cli.command,
                    Command::Parquet {
                        command: super::ParquetCommand::Repair {
                            table: None,
                            stray: true,
                            delete: true,
                            delete_version: None,
                            include_reserved_names,
                            ..
                        }
                    } if include_reserved_names == include
                ),
                "{args:?}"
            );
        }
    }

    /// Issue #1184, end to end against the exact gate `main` runs before
    /// dispatch: `hold set` (a writing shape that hashes a tenant) against a
    /// fresh, marker-less bucket with no scheme flag refuses with the
    /// server's own `FreshBucketNeedsKey` wording, and the store holds zero
    /// objects both before and after the attempt -- proving the refusal
    /// happens before any write, not just that an error was raised.
    ///
    /// Non-vacuity: before this fix, `command_is_write` did not exist and
    /// every tenant-hashing command (write or not) called plain
    /// `resolve_scheme`, whose `Unspecified` arm returns
    /// `Ok(TenantHashScheme::V1Unkeyed)`. Reverting the `if
    /// super::command_is_write(&cli.command) { resolve_scheme_for_write }
    /// else { resolve_scheme }` branch below to always call `resolve_scheme`
    /// turns this test's `expect_err` into a panic on `Ok`.
    #[tokio::test]
    async fn hold_set_refuses_and_writes_nothing_on_marker_less_bucket() {
        use ravel_object_store::ObjectStoreBackend;
        use ravel_object_store::memory::MemoryStore;

        let cli = Cli::try_parse_from([
            "ravel", "hold", "set", "--tenant", "acme", "--scope", "t/x/",
        ])
        .expect("hold set parses");
        let store: std::sync::Arc<dyn ObjectStoreBackend> = std::sync::Arc::new(MemoryStore::new());

        let objects_before = store
            .list("", None)
            .await
            .expect("list succeeds on an empty store")
            .objects
            .len();
        assert_eq!(objects_before, 0);

        let configured = tenancy::configured_scheme_from_flags(None, false)
            .expect("no scheme flags is a valid configuration");
        let gate = if super::command_is_write(&cli.command) {
            tenancy::resolve_scheme_for_write(store.as_ref(), configured).await
        } else {
            tenancy::resolve_scheme(store.as_ref(), configured).await
        };
        let err = gate.expect_err("hold set on a fresh bucket with no scheme flag must refuse");
        assert!(
            err.to_string().contains(
                "this is a fresh bucket and the tenant hash is keyed by default, but no \
                 --tenant-hash-key-file was configured"
            ),
            "err: {err}"
        );

        let objects_after = store
            .list("", None)
            .await
            .expect("list still succeeds")
            .objects
            .len();
        assert_eq!(
            objects_after, 0,
            "the refused hold set must not have written any object"
        );
    }

    /// The read-only sibling in the same command group, `hold list`, keeps
    /// working against the same marker-less bucket with no scheme flag
    /// (issue #1184's explicit requirement): `command_is_write` is false for
    /// it, so it takes the lenient `resolve_scheme` path and gets the
    /// v1-unkeyed default rather than a refusal.
    #[tokio::test]
    async fn hold_list_still_succeeds_on_marker_less_bucket() {
        use ravel_object_store::ObjectStoreBackend;
        use ravel_object_store::memory::MemoryStore;

        let cli = Cli::try_parse_from(["ravel", "hold", "list", "--tenant", "acme"])
            .expect("hold list parses");
        assert!(!super::command_is_write(&cli.command));

        let store: std::sync::Arc<dyn ObjectStoreBackend> = std::sync::Arc::new(MemoryStore::new());
        let configured = tenancy::configured_scheme_from_flags(None, false)
            .expect("no scheme flags is a valid configuration");
        tenancy::resolve_scheme(store.as_ref(), configured)
            .await
            .expect("a read-only command must keep working on a fresh, marker-less bucket");
    }

    /// `erase submit` takes `--plaintext-matcher` in place of `--matcher`,
    /// and needs at least one of the two.
    #[test]
    fn erase_submit_needs_a_matcher_or_a_plaintext_matcher() {
        let base = [
            "ravel", "erase", "submit", "--tenant", "t", "--signal", "logs",
        ];
        let parsed = Cli::try_parse_from(base.iter().chain(&[
            "--plaintext-matcher",
            "client.ip=192.0.2.1",
            "--plaintext-matcher",
            "host.ip=192.0.2.2",
        ]))
        .expect("plaintext matchers alone parse");
        let Command::Erase {
            command:
                crate::EraseCommand::Submit {
                    matchers,
                    plaintext_matchers,
                    ..
                },
        } = parsed.command
        else {
            panic!("expected erase submit");
        };
        assert!(matchers.is_empty());
        assert_eq!(
            plaintext_matchers,
            vec!["client.ip=192.0.2.1", "host.ip=192.0.2.2"]
        );
        assert!(
            Cli::try_parse_from(base).is_err(),
            "a submit with no matcher of either kind must not parse"
        );
    }

    /// Splits one printed command line into words the way a shell does for
    /// the quoting `erase submit` emits: whitespace outside single quotes,
    /// and `'\''` for a quote inside a quoted word.
    fn shell_split(line: &str) -> Vec<String> {
        let mut words = Vec::new();
        let mut word = String::new();
        let mut in_word = false;
        let mut chars = line.chars();
        while let Some(c) = chars.next() {
            match c {
                '\'' => {
                    in_word = true;
                    for q in chars.by_ref() {
                        if q == '\'' {
                            break;
                        }
                        word.push(q);
                    }
                }
                '\\' => {
                    in_word = true;
                    word.extend(chars.next());
                }
                c if c.is_whitespace() => {
                    if in_word {
                        words.push(std::mem::take(&mut word));
                        in_word = false;
                    }
                }
                c => {
                    in_word = true;
                    word.push(c);
                }
            }
        }
        if in_word {
            words.push(word);
        }
        words
    }

    /// Each `erase status` command a fan-out prints carries the store and
    /// tenancy flags the submit ran with, before `erase`, so pasted as
    /// printed it parses to an `erase status` against the same store with
    /// the same deployment key file.
    #[tokio::test]
    async fn erase_submit_prints_status_commands_with_the_submit_flags() {
        use ravel_object_store::ObjectStoreBackend;
        use ravel_object_store::memory::MemoryStore;
        use std::sync::Arc;

        let submit = Cli::try_parse_from([
            "ravel-cli",
            "--store",
            "s3",
            "--s3-endpoint",
            "http://127.0.0.1:9000",
            "--s3-bucket",
            "ravel data",
            "--s3-region",
            "eu-west-1",
            "--s3-credentials-file",
            "/run/ravel/creds.json",
            "--tenant-hash-key-file",
            "/etc/ravel/deploy key.hex",
            "erase",
            "submit",
            "--tenant",
            "acme corp",
            "--signal",
            "logs",
            "--matcher",
            "client.ip=198.51.100.7",
        ])
        .expect("submit parses");
        let Command::Erase {
            command:
                crate::EraseCommand::Submit {
                    tenant,
                    signal,
                    matchers,
                    ..
                },
        } = &submit.command
        else {
            panic!("expected erase submit");
        };
        let matchers = matchers
            .iter()
            .map(|m| ravel_cli::erase::parse_matcher(m))
            .collect::<anyhow::Result<Vec<_>>>()
            .expect("matchers parse");

        let file = ravel_ipcrypt::policy::parse_policy_file(
            "[[defaults.rules]]\nkey = \"client.ip\"\nvariant = \"deterministic\"\nepoch = 2\n\
             retired_epochs = [1]\n",
            ravel_cli::ipcrypt::sanitize_rule_key,
        )
        .expect("policy parses");
        let policy =
            ravel_cli::ipcrypt::IpcryptPolicy::new(file, Some(&[0x5a; 32])).expect("policy loads");
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        ravel_ipcrypt::marker::check_marker(store.as_ref(), policy.fingerprint())
            .await
            .expect("seed marker");
        let mut out = Vec::new();
        let report = ravel_cli::erase::submit_with_ipcrypt(
            store,
            &policy,
            tenant,
            *signal,
            matchers,
            Vec::new(),
            0,
            0,
            String::new(),
            uuid::Uuid::from_u128(1),
            1_700_000_000_000_000_000,
            &super::top_level_flags(&submit.store, &submit.tenancy, &|_| false),
            &mut out,
            &mut Vec::new(),
        )
        .await
        .expect("submit");
        assert_eq!(report.requests.len(), 2, "one request per epoch");

        let out = String::from_utf8(out).expect("utf-8");
        let lines: Vec<&str> = out
            .lines()
            .map(str::trim_start)
            .filter(|line| line.starts_with("ravel-cli "))
            .collect();
        assert_eq!(lines.len(), 2, "{out}");
        for ((plan, _), line) in report.requests.iter().zip(&lines) {
            assert!(
                line.contains("--tenant-hash-key-file '/etc/ravel/deploy key.hex' erase status"),
                "{line}"
            );
            let status = Cli::try_parse_from(shell_split(line))
                .unwrap_or_else(|err| panic!("{line} does not parse: {err}"));
            let Command::Erase {
                command:
                    crate::EraseCommand::Status {
                        tenant: status_tenant,
                        signal: status_signal,
                        request_id,
                    },
            } = &status.command
            else {
                panic!("{line} is not erase status");
            };
            assert_eq!(status_tenant, tenant);
            assert_eq!(status_signal, signal);
            assert_eq!(
                request_id.as_deref(),
                Some(plan.request_id.to_string().as_str())
            );
            assert_eq!(status.store.store, Some(ravel_cli::store::StoreKind::S3));
            assert_eq!(status.store.s3_endpoint, submit.store.s3_endpoint);
            assert_eq!(status.store.s3_bucket, submit.store.s3_bucket);
            assert_eq!(status.store.s3_region, submit.store.s3_region);
            assert_eq!(
                status.store.s3_credentials_file,
                submit.store.s3_credentials_file
            );
            assert_eq!(
                status.tenancy.tenant_hash_key_file,
                submit.tenancy.tenant_hash_key_file
            );
            assert_eq!(
                status.tenancy.tenant_hash_unkeyed,
                submit.tenancy.tenant_hash_unkeyed
            );
        }
    }

    /// Inline S3 credentials are never echoed. One given as a flag, its
    /// environment variable unset, leaves a placeholder where the flags go;
    /// one the environment supplies needs nothing.
    #[test]
    fn top_level_flags_never_echo_credentials() {
        let cli = Cli::try_parse_from([
            "ravel-cli",
            "--store",
            "s3",
            "--s3-bucket",
            "b",
            "--s3-access-key",
            "AKIDEXAMPLE",
            "--s3-secret-key",
            "wJalrXUtnFEMI",
            "--s3-session-token",
            "FwoGZXIvYXdzE",
            "--tenant-hash-unkeyed",
            "erase",
            "status",
            "--tenant",
            "t",
            "--signal",
            "logs",
        ])
        .expect("parses");
        let from_flags = super::top_level_flags(&cli.store, &cli.tenancy, &|_| false);
        assert_eq!(
            from_flags,
            [
                "--store",
                "s3",
                "--s3-bucket",
                "b",
                "<your S3 credential flags>",
                "--tenant-hash-unkeyed"
            ]
        );
        let from_env = super::top_level_flags(&cli.store, &cli.tenancy, &|_| true);
        assert_eq!(
            from_env,
            ["--store", "s3", "--s3-bucket", "b", "--tenant-hash-unkeyed"]
        );
    }

    /// Every `ipcrypt` subcommand hashes a tenant: `encrypt`/`decrypt`
    /// derive the key from the tenant hash, and `set-policy`'s fingerprint
    /// keys each tenant table by it, so each needs the scheme installed.
    #[test]
    fn ipcrypt_subcommands_hash_a_tenant() {
        for args in [
            &[
                "ravel",
                "ipcrypt",
                "encrypt",
                "--tenant",
                "t",
                "--variant",
                "prefix",
                "192.0.2.1",
            ][..],
            &[
                "ravel",
                "ipcrypt",
                "decrypt",
                "--tenant",
                "t",
                "--variant",
                "deterministic",
                "192.0.2.1",
            ][..],
            &[
                "ravel",
                "ipcrypt",
                "set-policy",
                "--ipcrypt-config",
                "p.toml",
            ][..],
        ] {
            let cli = Cli::try_parse_from(args).expect("ipcrypt subcommand parses");
            assert!(super::command_hashes_tenant(&cli.command), "{args:?}");
        }
        assert!(
            Cli::try_parse_from([
                "ravel",
                "ipcrypt",
                "encrypt",
                "--tenant",
                "t",
                "--variant",
                "prefix",
                "--epoch",
                "0",
                "192.0.2.1",
            ])
            .is_err(),
            "epoch 0 is refused, as the policy file refuses it"
        );
    }

    /// `gc-config set` writes `sys/gc`, a bucket-root object with no tenant
    /// prefix, so it never reaches the tenant-hashing gate above; it still
    /// must clear the write gate on its own (the `else if
    /// command_is_write(&cli.command)` arm in `main`), since the invariant
    /// is "does the server accept this bucket", not "does this command hash
    /// a tenant".
    #[tokio::test]
    async fn gc_config_set_refuses_on_marker_less_bucket() {
        use ravel_object_store::ObjectStoreBackend;
        use ravel_object_store::memory::MemoryStore;

        let cli = Cli::try_parse_from([
            "ravel",
            "gc-config",
            "set",
            "--protection-horizon",
            "25h",
            "--grace",
            "24h",
            "--max-query-duration",
            "1h",
            "--max-flush-lifetime",
            "1h",
        ])
        .expect("gc-config set parses");
        assert!(!super::command_hashes_tenant(&cli.command));
        assert!(super::command_is_write(&cli.command));

        let store: std::sync::Arc<dyn ObjectStoreBackend> = std::sync::Arc::new(MemoryStore::new());
        let configured = tenancy::configured_scheme_from_flags(None, false)
            .expect("no scheme flags is a valid configuration");
        let err = tenancy::resolve_scheme_for_write(store.as_ref(), configured)
            .await
            .expect_err("gc-config set on a fresh bucket with no scheme flag must refuse");
        assert!(
            err.to_string().contains(
                "this is a fresh bucket and the tenant hash is keyed by default, but no \
                 --tenant-hash-key-file was configured"
            ),
            "err: {err}"
        );

        let objects_after = store
            .list("", None)
            .await
            .expect("list succeeds")
            .objects
            .len();
        assert_eq!(
            objects_after, 0,
            "the refused gc-config set must not have written sys/gc"
        );
    }

    use ravel_cli::maintain::{self, CompactorKnobError};

    const GIB: u64 = 1024 * 1024 * 1024;
    const MIB: u64 = 1024 * 1024;
    /// The compactor's default claim lease (300 s), what the CLI derives
    /// against when no claim-lease override is given.
    const DEFAULT_LEASE: std::time::Duration = ravel_maintain::config::DEFAULT_CLAIM_LEASE_DURATION;

    /// Destructure a parsed `maintain compact-tenant` invocation into the three
    /// new memory knobs plus dry-run/flush overrides, panicking on any other
    /// subcommand. Keeps each reachability test to the assertion it is about.
    #[allow(clippy::type_complexity)]
    fn compact_tenant_knobs(
        cli: Cli,
    ) -> (bool, Option<i64>, Option<u64>, Option<u64>, Option<usize>) {
        let Command::Maintain {
            command:
                super::MaintainCommand::CompactTenant {
                    dry_run,
                    max_flush_lifetime,
                    l1_part_memory_target_bytes,
                    max_l1_part_bytes,
                    input_read_concurrency,
                    ..
                },
        } = cli.command
        else {
            panic!("expected the maintain compact-tenant subcommand");
        };
        (
            dry_run,
            max_flush_lifetime,
            l1_part_memory_target_bytes,
            max_l1_part_bytes,
            input_read_concurrency,
        )
    }

    /// Each new memory knob, given on a real `compact-tenant` argument vector,
    /// arrives verbatim in the built `CompactorConfig`, and a fresh
    /// `MergeMemoryTracker` is installed (so the per-phase peak-memory event
    /// `rewrite_and_publish` emits fires for each bucket).
    ///
    /// Distinct values (12345 / 67890 / 7) so a crossed-wire mapping cannot pass.
    ///
    /// Non-vacuity (prove-the-test), each flip named:
    /// - Drop `l1_part_memory_target_bytes` from the `build_compactor_config`
    ///   call (pass `None`): the 12345 assertion fails against the 256 MiB
    ///   default.
    /// - Same for `max_l1_part_bytes` (67890) and `input_read_concurrency` (7).
    /// - Revert `merge_memory_tracker` to `None` in `build_compactor_config`:
    ///   the `is_some()` assertion fails.
    #[test]
    fn compact_tenant_memory_knobs_reach_the_built_config() {
        let cli = Cli::try_parse_from([
            "ravel",
            "maintain",
            "compact-tenant",
            "--tenant",
            "acme",
            "--signal",
            "logs",
            "--l1-part-memory-target-bytes",
            "12345",
            "--max-l1-part-bytes",
            "67890",
            "--input-read-concurrency",
            "7",
        ])
        .expect("a compact-tenant invocation with the memory knobs parses");

        let (dry_run, max_flush, mem_target, max_bytes, concurrency) = compact_tenant_knobs(cli);

        // A 30 GiB host at bucket concurrency 2 would derive 2013265920; the
        // flag must win over that verbatim, unclamped.
        let (config, resolved) = maintain::build_compactor_config(
            dry_run,
            max_flush,
            mem_target,
            max_bytes,
            concurrency,
            None,
            Some(30 * GIB),
            2,
            DEFAULT_LEASE,
            &maintain::ScratchOptions::default(),
        )
        .expect("nonzero knobs build a config");

        assert_eq!(
            config.l1_part_memory_target_bytes, 12345,
            "--l1-part-memory-target-bytes must arrive in the config"
        );
        assert_eq!(
            config.rlog_memory_target_bytes(),
            12345,
            "and reach the RLOG merge too"
        );
        assert_eq!(
            format!("rlog_l1_part_memory_target_bytes: {resolved}"),
            "rlog_l1_part_memory_target_bytes: 12345 (set by flag)",
            "the report line names the flag as the source"
        );
        assert_eq!(
            config.max_l1_part_bytes, 67890,
            "--max-l1-part-bytes must arrive in the config"
        );
        assert_eq!(
            config.rlog_max_l1_part_bytes,
            Some(67890),
            "and reach the RLOG merge's stored-size cap too"
        );
        assert_eq!(config.rlog_stored_target_bytes(), 67890);
        assert_eq!(
            config.input_read_concurrency, 7,
            "--input-read-concurrency must arrive in the config"
        );
        assert!(
            config.merge_memory_tracker.is_some(),
            "a fresh MergeMemoryTracker must be installed so the phase-split event fires"
        );
    }

    /// `--merge-cursor-budget-bytes` parses on `compact-tenant` into its field
    /// and is refused on `compact-bucket`, which runs one bucket and has no
    /// per-bucket split to override.
    ///
    /// Shown failing: with the field's `#[arg(long, ...)]` changed to
    /// `#[arg(skip)]`, the `compact-tenant` parse is refused.
    #[test]
    fn merge_cursor_budget_flag_is_compact_tenant_only() {
        let cli = Cli::try_parse_from([
            "ravel",
            "maintain",
            "compact-tenant",
            "--tenant",
            "acme",
            "--signal",
            "logs",
            "--merge-cursor-budget-bytes",
            "8700000000",
        ])
        .expect("compact-tenant takes --merge-cursor-budget-bytes");
        let Command::Maintain {
            command:
                super::MaintainCommand::CompactTenant {
                    merge_cursor_budget_bytes,
                    ..
                },
        } = cli.command
        else {
            panic!("expected the maintain compact-tenant subcommand");
        };
        assert_eq!(merge_cursor_budget_bytes, Some(8_700_000_000));

        let err = Cli::try_parse_from([
            "ravel",
            "maintain",
            "compact-bucket",
            "--tenant",
            "acme",
            "--signal",
            "logs",
            "--shard",
            "0",
            "--hour",
            "100",
            "--merge-cursor-budget-bytes",
            "8700000000",
        ])
        .expect_err("compact-bucket has no --merge-cursor-budget-bytes");
        assert_eq!(err.kind(), clap::error::ErrorKind::UnknownArgument, "{err}");
    }

    /// Without `--l1-part-memory-target-bytes` the memory split target is
    /// derived from the host memory less the overhead reserve (2 GiB from
    /// 8 GiB of memory up, the band the 32 GiB host below is in) and the
    /// 20 GiB merge cursor budget, over `--bucket-concurrency`, capped by the
    /// claim lease (issue #2351). The worked figure is a 32 GiB host at one
    /// merge: `32 - 2 - 20 = 10 GiB`, `/ 8 = 1.25 GiB` (1342177280), where the
    /// 1.46 GiB lease cap does not bind. Each figure is pinned in the config and
    /// in the report line, including the term that bound it.
    ///
    /// Non-vacuity (prove-the-test), each flip named:
    /// - Drop the cursor deduction (`merge_memory_budget_bytes` returning its
    ///   first argument): the 32 GiB row reads 1572864000 (a 30 GiB budget is
    ///   lease-bound), and the 30 GiB row at 2 merges reads 1572864000 as well
    ///   (28 GiB / 8 / 2 is 1.75 GiB, also lease-bound) instead of 939524096.
    /// - Drop the reserve deduction: the 32 GiB row reads 1500 MiB / 1.5 GiB
    ///   (12 GiB / 8) instead of 1.25 GiB.
    /// - Drop the clamp from `derive_l1_part_memory_target`: the 24 GiB row
    ///   reads 268435456 either way, the 128 GiB row 14227079168 (its 106 GiB
    ///   budget / 8) at the long lease instead of the 8 GiB ceiling.
    /// - Ignore `concurrent_merges` there (or pass 1 from
    ///   `build_compactor_config`): the 30 GiB row at 2 merges reads 1 GiB.
    /// - Drop the lease term: the 52 GiB default-lease row reads 4026531840.
    /// - Keep the 256 MiB struct default instead of resolving: every derived
    ///   row reads 268435456.
    #[test]
    fn compact_tenant_memory_target_defaults_to_the_derived_value() {
        let cli = Cli::try_parse_from([
            "ravel",
            "maintain",
            "compact-tenant",
            "--tenant",
            "acme",
            "--signal",
            "logs",
            "--bucket-concurrency",
            "2",
        ])
        .expect("a compact-tenant invocation without the memory knob parses");
        let Command::Maintain {
            command:
                super::MaintainCommand::CompactTenant {
                    l1_part_memory_target_bytes,
                    bucket_concurrency,
                    ..
                },
        } = cli.command
        else {
            panic!("expected the maintain compact-tenant subcommand");
        };
        assert_eq!(l1_part_memory_target_bytes, None);
        assert_eq!(bucket_concurrency, 2);

        let lease_1200s = std::time::Duration::from_secs(1200);
        let lease_1h = std::time::Duration::from_secs(3600);
        for (host, merges, lease, want_bytes, want_line) in [
            // The worked figure: 32 - 2 - 20 = 10 GiB, / 8 = 1.25 GiB.
            (
                Some(32 * GIB),
                1,
                DEFAULT_LEASE,
                1_342_177_280,
                "rlog_l1_part_memory_target_bytes: 1342177280 (resolved from a memory budget of \
                 10737418240 over 1 concurrent merge; bound by the memory share, budget / 8 / \
                 merges)",
            ),
            // 30 - 2 - 20 = 8 GiB over 2 merges, / 8 = 512 MiB each.
            (
                Some(30 * GIB),
                bucket_concurrency,
                DEFAULT_LEASE,
                536_870_912,
                "rlog_l1_part_memory_target_bytes: 536870912 (resolved from a memory budget of \
                 8589934592 over 2 concurrent merges; bound by the memory share, budget / 8 / \
                 merges)",
            ),
            // 24 - 2 - 20 = 2 GiB, / 8 = 256 MiB: the share equals the floor.
            (
                Some(24 * GIB),
                1,
                DEFAULT_LEASE,
                268_435_456,
                "rlog_l1_part_memory_target_bytes: 268435456 (resolved from a memory budget of \
                 2147483648 over 1 concurrent merge; bound by the memory share, budget / 8 / \
                 merges)",
            ),
            // The deductions leave nothing: the budget floors at zero, then the
            // target at 256 MiB.
            (
                Some(20 * GIB),
                1,
                DEFAULT_LEASE,
                268_435_456,
                "rlog_l1_part_memory_target_bytes: 268435456 (resolved from a memory budget of \
                 0 over 1 concurrent merge; bound by the 268435456-byte floor)",
            ),
            // 52 - 2 - 20 = 30 GiB: the share is 3.75 GiB but the 300 s lease
            // supports 1500 MiB.
            (
                Some(52 * GIB),
                1,
                DEFAULT_LEASE,
                1_572_864_000,
                "rlog_l1_part_memory_target_bytes: 1572864000 (resolved from a memory budget of \
                 32212254720 over 1 concurrent merge; bound by the claim lease, 300 s allows a \
                 part of at most 1572864000 bytes)",
            ),
            // The same host with the lease raised to 1200 s: the share binds.
            (
                Some(52 * GIB),
                1,
                lease_1200s,
                4_026_531_840,
                "rlog_l1_part_memory_target_bytes: 4026531840 (resolved from a memory budget of \
                 32212254720 over 1 concurrent merge; bound by the memory share, budget / 8 / \
                 merges)",
            ),
            // 128 - 2 - 20 = 106 GiB: a one-hour lease and a 13.25 GiB share
            // both pass the 8 GiB ceiling.
            (
                Some(128 * GIB),
                1,
                lease_1h,
                8_589_934_592,
                "rlog_l1_part_memory_target_bytes: 8589934592 (resolved from a memory budget of \
                 113816633344 over 1 concurrent merge; bound by the 8589934592-byte ceiling)",
            ),
            (
                None,
                bucket_concurrency,
                DEFAULT_LEASE,
                268_435_456,
                "rlog_l1_part_memory_target_bytes: 268435456 (fallback: the memory budget is \
                 unknown)",
            ),
        ] {
            let (config, resolved) = maintain::build_compactor_config(
                false,
                None,
                l1_part_memory_target_bytes,
                None,
                None,
                None,
                host,
                merges,
                lease,
                &maintain::ScratchOptions::default(),
            )
            .expect("no knobs build a config");
            assert_eq!(
                config.rlog_memory_target_bytes(),
                want_bytes,
                "host {host:?}"
            );
            assert_eq!(
                config.rlog_stored_target_bytes(),
                want_bytes,
                "the RLOG stored-size cap follows the derived target, host {host:?}"
            );
            assert_eq!(
                config.max_l1_part_bytes,
                256 * MIB,
                "the shared cap RSEG reads is untouched, host {host:?}"
            );
            assert_eq!(
                config.l1_part_memory_target_bytes, 268_435_456,
                "the RSPAN merge keeps 256 MiB without the flag, host {host:?}"
            );
            assert_eq!(
                format!("rlog_l1_part_memory_target_bytes: {resolved}"),
                want_line
            );
            assert_eq!(
                maintain::l1_part_memory_target_fallback_note(&resolved).is_some(),
                host.is_none(),
                "the stderr note is printed for the fallback only"
            );
        }
    }

    /// Of the `maintain` commands only `migrate` takes `--count-index-build`:
    /// `compact-bucket` and `compact-tenant` refuse it as an unknown argument,
    /// since they install no compat policy and their compactions would
    /// publish every record without an index (reason `no_policy`). The same
    /// argument vectors parse without the flag, so the refusal is the flag's.
    #[test]
    fn count_index_build_flag_is_refused_on_both_compact_commands() {
        let bucket = [
            "ravel",
            "maintain",
            "compact-bucket",
            "--tenant",
            "acme",
            "--signal",
            "logs",
            "--shard",
            "0",
            "--hour",
            "100",
        ];
        let tenant = [
            "ravel",
            "maintain",
            "compact-tenant",
            "--tenant",
            "acme",
            "--signal",
            "logs",
        ];
        for base in [&bucket[..], &tenant[..]] {
            Cli::try_parse_from(base).expect("parses without the flag");
            let mut argv = base.to_vec();
            argv.push("--count-index-build");
            let err = Cli::try_parse_from(argv).expect_err("--count-index-build is refused");
            assert_eq!(
                err.kind(),
                clap::error::ErrorKind::UnknownArgument,
                "{base:?}: {err}"
            );
        }
    }

    /// The compactor config of `compact-bucket` and `compact-tenant` leaves the
    /// count-index writer off.
    #[test]
    fn cli_compactor_config_keeps_count_index_build_off() {
        let (config, _) = maintain::build_compactor_config(
            false,
            None,
            None,
            None,
            None,
            None,
            Some(32 * GIB),
            1,
            DEFAULT_LEASE,
            &maintain::ScratchOptions::default(),
        )
        .expect("builds");
        assert!(!config.count_index_build);
    }

    /// `--no-claim` on `compact-bucket`, and its absence, reach the
    /// `ClaimOptions` the command runs with (issue #1034).
    ///
    /// The flag is the operator's only way to turn advisory claiming off for a
    /// repair run, and nothing else in the suite parses a real argument vector
    /// for it: a wired-up `ClaimOptions` construction over an unwired flag is
    /// the failure this catches.
    ///
    /// Non-vacuity (prove-the-test): unwire the flag by changing
    /// `MaintainCommand::CompactBucket::no_claim`'s `#[arg(long)]` to
    /// `#[arg(skip)]`, and clap no longer accepts it: the `try_parse_from`
    /// carrying `--no-claim` fails with "unexpected argument '--no-claim'
    /// found".
    #[test]
    fn compact_bucket_no_claim_flag_reaches_the_claim_options() {
        let base = [
            "ravel",
            "maintain",
            "compact-bucket",
            "--tenant",
            "acme",
            "--signal",
            "logs",
            "--shard",
            "0",
            "--hour",
            "100",
        ];

        for (argv_tail, want) in [(Vec::new(), false), (vec!["--no-claim"], true)] {
            let cli = Cli::try_parse_from(base.iter().copied().chain(argv_tail.iter().copied()))
                .unwrap_or_else(|e| panic!("compact-bucket {argv_tail:?} parses: {e}"));
            let Command::Maintain {
                command: super::MaintainCommand::CompactBucket { no_claim, .. },
            } = cli.command
            else {
                panic!("expected the maintain compact-bucket subcommand");
            };
            assert_eq!(no_claim, want, "--no-claim {argv_tail:?} reaches the field");
            assert_eq!(
                maintain::ClaimOptions::for_invocation(no_claim).no_claim,
                want,
                "and the ClaimOptions the command is dispatched with",
            );
        }
    }

    /// `--l1-part-memory-target-bytes` and `--max-l1-part-bytes` parse on
    /// `compact-bucket` into their own fields, and are `None` when absent
    /// (issue #2351). The binary-level test in `tests/compact_tenant.rs` pins
    /// that the dispatch passes them on.
    ///
    /// Distinguishing: without the fields on `CompactBucket` (or with
    /// `#[arg(skip)]`), clap rejects the argument vector; with the two long
    /// names swapped, the values arrive crossed (12345 and 67890 differ).
    #[test]
    fn compact_bucket_part_split_flags_parse_into_their_fields() {
        let base = [
            "ravel",
            "maintain",
            "compact-bucket",
            "--tenant",
            "acme",
            "--signal",
            "logs",
            "--shard",
            "0",
            "--hour",
            "100",
        ];
        for (argv_tail, want_memory, want_stored) in [
            (Vec::new(), None, None),
            (
                vec![
                    "--l1-part-memory-target-bytes",
                    "12345",
                    "--max-l1-part-bytes",
                    "67890",
                ],
                Some(12345),
                Some(67890),
            ),
        ] {
            let cli = Cli::try_parse_from(base.iter().copied().chain(argv_tail.iter().copied()))
                .unwrap_or_else(|e| panic!("compact-bucket {argv_tail:?} parses: {e}"));
            let Command::Maintain {
                command:
                    super::MaintainCommand::CompactBucket {
                        l1_part_memory_target_bytes,
                        max_l1_part_bytes,
                        ..
                    },
            } = cli.command
            else {
                panic!("expected the maintain compact-bucket subcommand");
            };
            assert_eq!(l1_part_memory_target_bytes, want_memory, "{argv_tail:?}");
            assert_eq!(max_l1_part_bytes, want_stored, "{argv_tail:?}");
        }
    }

    /// `--no-claim` on `compact-tenant`, and its absence, reach the
    /// `ClaimOptions` the walk runs with (issue #1034). The `compact-bucket`
    /// pin above says why; the flag is declared separately on each subcommand,
    /// so one pin does not cover the other.
    ///
    /// Non-vacuity (prove-the-test): unwire the flag by changing
    /// `MaintainCommand::CompactTenant::no_claim`'s `#[arg(long)]` to
    /// `#[arg(skip)]`, and the `try_parse_from` carrying `--no-claim` fails
    /// with "unexpected argument '--no-claim' found".
    #[test]
    fn compact_tenant_no_claim_flag_reaches_the_claim_options() {
        let base = [
            "ravel",
            "maintain",
            "compact-tenant",
            "--tenant",
            "acme",
            "--signal",
            "logs",
        ];

        for (argv_tail, want) in [(Vec::new(), false), (vec!["--no-claim"], true)] {
            let cli = Cli::try_parse_from(base.iter().copied().chain(argv_tail.iter().copied()))
                .unwrap_or_else(|e| panic!("compact-tenant {argv_tail:?} parses: {e}"));
            let Command::Maintain {
                command: super::MaintainCommand::CompactTenant { no_claim, .. },
            } = cli.command
            else {
                panic!("expected the maintain compact-tenant subcommand");
            };
            assert_eq!(no_claim, want, "--no-claim {argv_tail:?} reaches the field");
            assert_eq!(
                maintain::ClaimOptions::for_invocation(no_claim).no_claim,
                want,
                "and the ClaimOptions the walk is dispatched with",
            );
        }
    }

    /// `--no-claim` on `migrate`, and its absence, reach the `ClaimOptions`
    /// the walk runs with (issue #2199). The flag is declared separately on
    /// each subcommand, so the `compact-bucket` pin above does not cover it.
    ///
    /// Non-vacuity (prove-the-test): unwire the flag by changing
    /// `MaintainCommand::Migrate::no_claim`'s `#[arg(long)]` to
    /// `#[arg(skip)]`, and the `try_parse_from` carrying `--no-claim` fails
    /// with "unexpected argument '--no-claim' found".
    #[test]
    fn migrate_no_claim_flag_reaches_the_claim_options() {
        let base = [
            "ravel", "maintain", "migrate", "--tenant", "acme", "--signal", "logs",
        ];

        for (argv_tail, want) in [(Vec::new(), false), (vec!["--no-claim"], true)] {
            let cli = Cli::try_parse_from(base.iter().copied().chain(argv_tail.iter().copied()))
                .unwrap_or_else(|e| panic!("migrate {argv_tail:?} parses: {e}"));
            let Command::Maintain {
                command: super::MaintainCommand::Migrate { no_claim, .. },
            } = cli.command
            else {
                panic!("expected the maintain migrate subcommand");
            };
            assert_eq!(no_claim, want, "--no-claim {argv_tail:?} reaches the field");
            assert_eq!(
                maintain::ClaimOptions::for_invocation(no_claim).no_claim,
                want,
                "and the ClaimOptions the walk is dispatched with",
            );
        }
    }

    /// `--dry-run` and `--reencode-compaction-parts` on `migrate` are off by
    /// default and each reaches its own field of the switches the walk runs
    /// with.
    ///
    /// Non-vacuity: change `MaintainCommand::Migrate::reencode_compaction_parts`'s
    /// `#[arg(long)]` to `#[arg(skip)]` and the `try_parse_from` carrying
    /// `--reencode-compaction-parts` fails with "unexpected argument".
    #[test]
    fn migrate_dry_run_and_reencode_flags_reach_the_switches() {
        let base = [
            "ravel", "maintain", "migrate", "--tenant", "acme", "--signal", "logs",
        ];
        for (argv_tail, want_dry, want_reencode) in [
            (Vec::new(), false, false),
            (vec!["--dry-run"], true, false),
            (vec!["--reencode-compaction-parts"], false, true),
            (vec!["--dry-run", "--reencode-compaction-parts"], true, true),
        ] {
            let cli = Cli::try_parse_from(base.iter().copied().chain(argv_tail.iter().copied()))
                .unwrap_or_else(|e| panic!("migrate {argv_tail:?} parses: {e}"));
            let Command::Maintain {
                command:
                    super::MaintainCommand::Migrate {
                        dry_run,
                        reencode_compaction_parts,
                        ..
                    },
            } = cli.command
            else {
                panic!("expected the maintain migrate subcommand");
            };
            assert_eq!(
                (dry_run, reencode_compaction_parts),
                (want_dry, want_reencode),
                "{argv_tail:?}"
            );
        }
    }

    /// `migrate --count-index-build` is off by default, and takes no value,
    /// `=true` or `=false`; a value after a space is not taken as its own.
    #[test]
    fn migrate_count_index_build_flag_forms() {
        let base = [
            "ravel", "maintain", "migrate", "--tenant", "acme", "--signal", "logs",
        ];
        for (tail, want) in [
            (None, false),
            (Some("--count-index-build"), true),
            (Some("--count-index-build=true"), true),
            (Some("--count-index-build=false"), false),
        ] {
            let cli = Cli::try_parse_from(base.iter().copied().chain(tail)).expect("parses");
            let Command::Maintain {
                command:
                    super::MaintainCommand::Migrate {
                        count_index_build, ..
                    },
            } = cli.command
            else {
                panic!("expected the maintain migrate subcommand");
            };
            assert_eq!(count_index_build, want, "{tail:?}");
        }
        Cli::try_parse_from(base.iter().copied().chain(["--count-index-build", "false"]))
            .expect_err("a value needs `=`");
    }

    /// `--body-paths` is off by default and does not turn the re-encode on.
    #[test]
    fn migrate_body_paths_flag_leaves_the_reencode_off() {
        for (tail, want) in [
            (&[][..], (false, false)),
            (&["--body-paths"][..], (true, false)),
            (
                &["--body-paths", "--reencode-compaction-parts"][..],
                (true, true),
            ),
        ] {
            let base = [
                "ravel", "maintain", "migrate", "--tenant", "acme", "--signal", "logs",
            ];
            let cli = Cli::try_parse_from(base.iter().chain(tail)).expect("parses");
            let Command::Maintain {
                command:
                    super::MaintainCommand::Migrate {
                        body_paths,
                        reencode_compaction_parts,
                        ..
                    },
            } = cli.command
            else {
                panic!("expected the maintain migrate subcommand");
            };
            assert_eq!((body_paths, reencode_compaction_parts), want, "{tail:?}");
        }
    }

    /// A zero part-split byte target is refused with its typed error, per each
    /// field's own doc (the byte budget a part is closed at; zero closes a part
    /// before anything accumulates).
    ///
    /// Non-vacuity (prove-the-test), each flip named:
    /// - Remove the `== Some(0)` guard for `l1_part_memory_target_bytes` in
    ///   `build_compactor_config`: this `ZeroL1PartMemoryTarget` assertion fails
    ///   (it builds `Ok`), with or without a known host memory to derive from.
    /// - Remove the matching guard for `max_l1_part_bytes`: the
    ///   `ZeroMaxL1PartBytes` assertion fails.
    #[test]
    fn compact_tenant_zero_byte_targets_are_refused() {
        for host in [None, Some(30 * GIB)] {
            assert_eq!(
                maintain::build_compactor_config(
                    false,
                    None,
                    Some(0),
                    None,
                    None,
                    None,
                    host,
                    1,
                    DEFAULT_LEASE,
                    &maintain::ScratchOptions::default(),
                )
                .expect_err("--l1-part-memory-target-bytes 0 must be refused"),
                CompactorKnobError::ZeroL1PartMemoryTarget,
            );
        }
        assert_eq!(
            maintain::build_compactor_config(
                false,
                None,
                None,
                Some(0),
                None,
                None,
                None,
                1,
                DEFAULT_LEASE,
                &maintain::ScratchOptions::default(),
            )
            .expect_err("--max-l1-part-bytes 0 must be refused"),
            CompactorKnobError::ZeroMaxL1PartBytes,
        );
    }

    /// `--compaction-zstd-level` on both `compact-bucket` and `compact-tenant`
    /// arrives in the built `CompactorConfig::rlog_zstd_level`, its absence
    /// leaves the compactor default (3), and a level outside 1..=22 is refused
    /// with the typed error before any store access.
    ///
    /// Non-vacuity (prove-the-test), each flip named:
    /// - Pass `None` for `rlog_zstd_level` in `compact_to`'s
    ///   `build_compactor_config` call: unreachable from this parse test, so
    ///   the per-subcommand field match below is what pins the flag; changing
    ///   either subcommand's `#[arg(long, value_name = "LEVEL")]` to
    ///   `#[arg(skip)]` fails its `try_parse_from` with "unexpected argument".
    /// - Drop the `if let Some(level) = rlog_zstd_level` block from
    ///   `build_compactor_config`: the `== 4` assertion reads the default 3.
    /// - Drop the `validate_rlog_zstd_level` call there: the 0 and 23 refusals
    ///   build `Ok`.
    #[test]
    fn compaction_zstd_level_flag_reaches_the_built_config() {
        let bucket = Cli::try_parse_from([
            "ravel",
            "maintain",
            "compact-bucket",
            "--tenant",
            "acme",
            "--signal",
            "logs",
            "--shard",
            "0",
            "--hour",
            "100",
            "--compaction-zstd-level",
            "4",
        ])
        .expect("compact-bucket with --compaction-zstd-level parses");
        let Command::Maintain {
            command:
                super::MaintainCommand::CompactBucket {
                    compaction_zstd_level,
                    ..
                },
        } = bucket.command
        else {
            panic!("expected the maintain compact-bucket subcommand");
        };
        assert_eq!(compaction_zstd_level, Some(4));
        let tenant = Cli::try_parse_from([
            "ravel",
            "maintain",
            "compact-tenant",
            "--tenant",
            "acme",
            "--signal",
            "logs",
            "--compaction-zstd-level",
            "4",
        ])
        .expect("compact-tenant with --compaction-zstd-level parses");
        let Command::Maintain {
            command:
                super::MaintainCommand::CompactTenant {
                    compaction_zstd_level: tenant_level,
                    ..
                },
        } = tenant.command
        else {
            panic!("expected the maintain compact-tenant subcommand");
        };
        assert_eq!(tenant_level, Some(4));

        let (config, _) = maintain::build_compactor_config(
            false,
            None,
            None,
            None,
            None,
            compaction_zstd_level,
            None,
            1,
            DEFAULT_LEASE,
            &maintain::ScratchOptions::default(),
        )
        .expect("level 4 builds a config");
        assert_eq!(
            config.rlog_zstd_level, 4,
            "the flag must arrive in the config"
        );
        let (default, _) = maintain::build_compactor_config(
            false,
            None,
            None,
            None,
            None,
            None,
            None,
            1,
            DEFAULT_LEASE,
            &maintain::ScratchOptions::default(),
        )
        .expect("no flag builds a config");
        assert_eq!(
            default.rlog_zstd_level, 3,
            "no flag keeps the compactor default"
        );
        for level in [0, 23] {
            assert_eq!(
                maintain::build_compactor_config(
                    false,
                    None,
                    None,
                    None,
                    None,
                    Some(level),
                    None,
                    1,
                    DEFAULT_LEASE,
                    &maintain::ScratchOptions::default(),
                )
                .expect_err("an out-of-range level must be refused"),
                CompactorKnobError::InvalidRlogZstdLevel(ravel_maintain::RlogZstdLevelError {
                    level
                }),
            );
        }
    }

    /// `--input-read-concurrency 0` is NOT refused: its config-field doc states
    /// "Values below 1 are treated as 1," so the CLI passes zero through rather
    /// than enforcing more than the doc states (the merge itself clamps with
    /// `.max(1)`). This pins that deliberate asymmetry with the byte targets.
    ///
    /// Non-vacuity (prove-the-test): add an `input_read_concurrency == 0` guard
    /// to `build_compactor_config` returning an error, and this `Ok` assertion
    /// fails.
    #[test]
    fn compact_tenant_zero_input_read_concurrency_is_allowed() {
        let (config, _) = maintain::build_compactor_config(
            false,
            None,
            None,
            None,
            Some(0),
            None,
            None,
            1,
            DEFAULT_LEASE,
            &maintain::ScratchOptions::default(),
        )
        .expect("zero input-read-concurrency is tolerated, not refused");
        assert_eq!(
            config.input_read_concurrency, 0,
            "zero passes through unchanged; the merge clamps below-1 to 1 itself"
        );
    }

    /// `cache reclaim-legacy` parses its `--cache-dir` and defaults `--apply`
    /// to false (dry run), flipping to true when the flag is given (issue
    /// #826).
    ///
    /// Non-vacuity (prove-the-test): add `default_value_t = true` to the
    /// `apply` arg, and the no-`--apply` assertion (`apply == false`) fails.
    #[test]
    fn cache_reclaim_legacy_parses_cache_dir_and_apply() {
        use super::CacheCommand;

        let Command::Cache {
            command: CacheCommand::ReclaimLegacy { cache_dir, apply },
        } = Cli::try_parse_from([
            "ravel",
            "cache",
            "reclaim-legacy",
            "--cache-dir",
            "/var/cache/rv",
        ])
        .expect("a reclaim-legacy invocation parses")
        .command
        else {
            panic!("expected the cache reclaim-legacy subcommand");
        };
        assert_eq!(cache_dir, std::path::PathBuf::from("/var/cache/rv"));
        assert!(!apply, "--apply defaults to false (dry run)");

        let Command::Cache {
            command: CacheCommand::ReclaimLegacy { apply, .. },
        } = Cli::try_parse_from([
            "ravel",
            "cache",
            "reclaim-legacy",
            "--cache-dir",
            "/var/cache/rv",
            "--apply",
        ])
        .expect("a reclaim-legacy --apply invocation parses")
        .command
        else {
            panic!("expected the cache reclaim-legacy subcommand");
        };
        assert!(apply, "--apply flips to true when given");
    }

    /// `store qualify --list-page-size` takes an operator-supplied count that
    /// the conformance suite turns into writes: it puts `page_size + 2`
    /// objects per listing probe into the bucket. Both ends of the range are
    /// refused at parse time, before the store is built or a single scratch
    /// object is written.
    #[test]
    fn list_page_size_is_range_checked() {
        use super::StoreCommand;

        let Command::Store {
            command: StoreCommand::Qualify { list_page_size },
        } = Cli::try_parse_from(["ravel", "store", "qualify"])
            .expect("a bare qualify invocation parses")
            .command
        else {
            panic!("expected the store qualify subcommand");
        };
        assert_eq!(
            list_page_size,
            ravel_object_store::s3::LIST_PAGE_SIZE,
            "the default is the production S3 page size"
        );

        for out_of_range in ["0", "1000001"] {
            let err = Cli::try_parse_from([
                "ravel",
                "store",
                "qualify",
                "--list-page-size",
                out_of_range,
            ])
            .expect_err("a page size outside 1..=1_000_000 must be refused");
            assert!(
                err.to_string().contains("1..=1000000"),
                "the refusal must name the accepted range, got: {err}"
            );
        }

        let Command::Store {
            command: StoreCommand::Qualify { list_page_size },
        } = Cli::try_parse_from(["ravel", "store", "qualify", "--list-page-size", "1000000"])
            .expect("the upper bound itself parses")
            .command
        else {
            panic!("expected the store qualify subcommand");
        };
        assert_eq!(list_page_size, 1_000_000);
    }

    #[test]
    fn status_mask_names_known_bits() {
        assert_eq!(rspan_status_mask_names(0), "none");
        assert_eq!(rspan_status_mask_names(STATUS_BIT_UNSET), "unset");
        assert_eq!(
            rspan_status_mask_names(STATUS_BIT_UNSET | STATUS_BIT_OK),
            "unset|ok"
        );
        assert_eq!(
            rspan_status_mask_names(STATUS_BIT_OK | STATUS_BIT_ERROR),
            "ok|error"
        );
    }

    /// A bit the flag table does not name must still print, by position, so an
    /// operator can tell "not understood" from "not set". The RSPAN reader
    /// rejects a reserved bit before an object ever reaches the inspector
    /// (docs/span-segment-format.md "SKIP_IDX"), so this defensive rendering is
    /// exercised directly rather than through a crafted object.
    #[test]
    fn status_mask_names_unknown_bit_prints_position() {
        // Bit 5 is reserved and unnamed; bit 5 alone must render as `bit5`.
        let out = rspan_status_mask_names(0b0010_0000);
        assert_eq!(out, "bit5");

        // A known bit mixed with an unnamed one keeps the name and appends the
        // unknown bit's position; neither is dropped.
        let out = rspan_status_mask_names(STATUS_BIT_ERROR | 0b0000_1000);
        assert_eq!(out, "error|bit3");
        assert!(out.contains("bit3"), "unnamed bit position must appear");
    }

    /// One `catalog list --json` line for an L1 part: a single line that
    /// parses as one JSON object, carrying every key the object-spans capture
    /// in deploy/metricsbench/run.sh reads (its `SPANS_SEGMENT_FIELDS`), with
    /// the level as the plain string "L1", not the `Debug` form; an L0 ref
    /// prints "L0".
    #[test]
    fn catalog_list_json_line_carries_the_spans_fields_and_a_plain_l1_level() {
        const SPANS_SEGMENT_FIELDS: [&str; 5] = [
            "level",
            "object_size",
            "ingest_hour_bucket",
            "min_event_ts_ns",
            "max_event_ts_ns",
        ];
        let seg = ravel_catalog::SegmentRef {
            data_object_key: "t/h1/m/l1/part-0003.rseg".to_string(),
            object_size: 4096,
            min_event_ts_ns: 1_000,
            max_event_ts_ns: 7_201_000,
            ingest_hour_bucket: 490_001,
            sample_count: 10,
            series_count: 2,
            shard: 3,
            content_hash: [7; 32],
            writer_id: uuid::Uuid::nil(),
            writer_epoch: 0,
            writer_seq: 0,
            created_unix_ns: 5,
            level: ravel_catalog::SegmentLevel::L1 {
                input_set_hash: [9; 32],
                part_index: 3,
            },
            segment_format_version: 4,
            declared_column_stats: ravel_catalog::DeclaredColumnStats::default(),
        };
        let line = super::catalog_list_json_line(&seg).to_string();
        assert!(!line.contains('\n'), "one line per segment: {line}");
        let parsed: serde_json::Value = serde_json::from_str(&line).expect("one JSON document");
        let obj = parsed.as_object().expect("a JSON object");
        for field in SPANS_SEGMENT_FIELDS {
            assert!(obj.contains_key(field), "missing {field} in {line}");
        }
        assert_eq!(parsed["level"], "L1", "{line}");
        assert_eq!(parsed["object_size"], 4096);
        assert_eq!(parsed["ingest_hour_bucket"], 490_001);
        assert_eq!(parsed["min_event_ts_ns"], 1_000);
        assert_eq!(parsed["max_event_ts_ns"], 7_201_000);
        assert_eq!(parsed["key"], "t/h1/m/l1/part-0003.rseg");
        assert_eq!(parsed["shard"], 3);

        let l0 = ravel_catalog::SegmentRef {
            level: ravel_catalog::SegmentLevel::L0,
            ..seg
        };
        assert_eq!(super::catalog_list_json_line(&l0)["level"], "L0");
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod compat_cli_tests {
    use ravel_cli::compat::{EXIT_CONTRADICTED, EXIT_OK, EXIT_PENDING, EXIT_REFUSED};

    use super::{Command, CompatCommand, parse_cli};

    const ACTIVATE: [&str; 7] = [
        "ravel-cli",
        "compat",
        "activate",
        "--family",
        "rseg",
        "--version",
        "8",
    ];

    fn activate_flags(extra: &[&str]) -> (bool, bool) {
        let cli = parse_cli(ACTIVATE.iter().chain(extra)).expect("parses");
        let Command::Compat {
            command:
                CompatCommand::Activate {
                    pre_baseline_processes_terminated,
                    writer_roles_can_read_compat,
                    ..
                },
        } = cli.command
        else {
            panic!("expected compat activate");
        };
        (
            pre_baseline_processes_terminated,
            writer_roles_can_read_compat,
        )
    }

    /// Each attestation is its own flag: one does not set the other.
    #[test]
    fn activate_takes_each_attestation_from_its_own_flag() {
        assert_eq!(activate_flags(&[]), (false, false));
        assert_eq!(
            activate_flags(&["--pre-baseline-processes-terminated"]),
            (true, false)
        );
        assert_eq!(
            activate_flags(&["--writer-roles-can-read-compat"]),
            (false, true)
        );
        assert_eq!(
            activate_flags(&[
                "--pre-baseline-processes-terminated",
                "--writer-roles-can-read-compat"
            ]),
            (true, true)
        );
    }

    /// A mistyped flag exits with clap's usage code, which no compat outcome
    /// uses, and the outcome codes keep their numbers.
    #[test]
    fn a_usage_error_exit_code_is_not_a_compat_outcome() {
        let Err(err) = parse_cli(ACTIVATE.iter().chain(&["--no-such-flag"])) else {
            panic!("a mistyped flag parsed");
        };
        assert_eq!(err.exit_code(), 2);
        assert_eq!(
            [EXIT_OK, EXIT_CONTRADICTED, EXIT_PENDING, EXIT_REFUSED],
            [0, 3, 4, 5]
        );
        assert!(
            ![EXIT_OK, EXIT_CONTRADICTED, EXIT_PENDING, EXIT_REFUSED, 1].contains(&err.exit_code()),
            "clap's usage exit {} collides with a compat exit code",
            err.exit_code()
        );
    }
}

#[cfg(test)]
mod cli_reference;
#[cfg(test)]
#[allow(clippy::expect_used)]
mod cli_reference_tests;
#[cfg(test)]
mod documented_defaults;

#[cfg(test)]
#[allow(clippy::expect_used, dead_code)]
#[path = "fake_s3.rs"]
mod fake_s3;

#[cfg(test)]
#[allow(clippy::expect_used)]
mod store_task_tests;

/// `--tenant-kms-config` driven through [`run`], the function `main` calls,
/// for each command that takes it, against a key-epoch record ravel-server's
/// startup already wrote with the file's key: a real run's data writes under
/// the tenant's prefix carry the tenant key and no key epoch is written, and
/// a dry run logs the routing line and writes nothing under that prefix.
/// These pin each call site's `dry_run` argument, which the library tests of
/// `build_tenant_data_store` cannot see.
#[cfg(test)]
#[allow(clippy::expect_used)]
mod tenant_kms_dispatch_tests {
    use std::io::Write;

    use clap::Parser;
    use ravel_object_store::ObjectStoreBackend;
    use ravel_types::{Signal, TenantId};

    use super::fake_s3::seed::{self, NS_PER_HOUR};
    use super::fake_s3::{Echo, FakeS3, SeenPut, spawn};
    use super::{Cli, run_logged, store};

    const TENANT: &str = "acme";
    const TENANT_KEY: &str = "arn:aws:kms:us-east-1:111122223333:key/acme-key";
    const HOUR: u32 = 100;

    fn kms_file() -> tempfile::NamedTempFile {
        let mut file = tempfile::NamedTempFile::new().expect("temp file");
        write!(file, "[tenants]\n{TENANT} = \"{TENANT_KEY}\"\n").expect("write kms file");
        file
    }

    fn store_flags(endpoint: &str) -> Vec<String> {
        [
            "ravel-cli",
            "--store",
            "s3",
            "--s3-bucket",
            "ravel-test",
            "--s3-endpoint",
            endpoint,
            "--s3-access-key",
            "test",
            "--s3-secret-key",
            "test",
            "--tenant-hash-unkeyed",
        ]
        .map(str::to_string)
        .to_vec()
    }

    fn plain_store(endpoint: &str) -> std::sync::Arc<dyn ObjectStoreBackend> {
        let flags = store_flags(endpoint);
        let without_tenancy = &flags[..flags.len() - 1];
        let args = store::StoreArgs::try_parse_from(without_tenancy).expect("store flags parse");
        store::build_store(&args).expect("plain store").harness()
    }

    /// Parse `command` after the global store flags, with the KMS file, and
    /// run it exactly as `main` does, returning what it logged in place of
    /// stderr.
    async fn run_command_logged(
        endpoint: &str,
        file: &tempfile::NamedTempFile,
        command: &[&str],
    ) -> (anyhow::Result<()>, String) {
        let mut argv = store_flags(endpoint);
        argv.extend(command.iter().map(|arg| arg.to_string()));
        argv.push("--tenant-kms-config".to_string());
        argv.push(file.path().display().to_string());
        let mut log = Vec::new();
        let result = run_logged(Cli::try_parse_from(argv).expect("command parses"), &mut log).await;
        (result, String::from_utf8(log).expect("utf-8 log"))
    }

    async fn run_command(
        endpoint: &str,
        file: &tempfile::NamedTempFile,
        command: &[&str],
    ) -> anyhow::Result<()> {
        run_command_logged(endpoint, file, command).await.0
    }

    fn routing_line() -> String {
        format!("tenant-kms: tenant \"{TENANT}\" writes are encrypted under {TENANT_KEY}\n")
    }

    /// The key-epoch record as ravel-server's startup leaves it for the
    /// file's key.
    async fn seed_server_epochs(endpoint: &str) {
        seed::key_epochs(plain_store(endpoint).as_ref(), TENANT, TENANT_KEY).await;
    }

    fn tenant_prefix() -> String {
        format!("t/{}/", TenantId::new(TENANT).hash().to_hex())
    }

    fn tenant_puts_since(fake: &FakeS3, start: usize) -> Vec<SeenPut> {
        let prefix = tenant_prefix();
        fake.puts()
            .into_iter()
            .skip(start)
            .filter(|put| put.key.starts_with(&prefix))
            .collect()
    }

    /// The command wrote no key epoch, and every write under the tenant's
    /// prefix carried the tenant key. Returns those routed keys.
    fn assert_routed(data: &[SeenPut]) -> Vec<String> {
        let enc = format!("{}enc", tenant_prefix());
        assert_eq!(
            data.iter().filter(|put| put.key == enc).count(),
            0,
            "ravel-cli writes no key epoch"
        );
        let unrouted: Vec<(&str, Option<&str>)> = data
            .iter()
            .filter(|put| put.sse_kms_key_id.as_deref() != Some(TENANT_KEY))
            .map(|put| (put.key.as_str(), put.sse_kms_key_id.as_deref()))
            .collect();
        assert!(
            unrouted.is_empty(),
            "every data write must carry {TENANT_KEY}; these did not: {unrouted:?}"
        );
        assert!(!data.is_empty(), "the command wrote tenant data");
        data.iter().map(|put| put.key.clone()).collect()
    }

    fn assert_nothing_written(fake: &FakeS3, start: usize) {
        assert_eq!(
            tenant_puts_since(fake, start),
            Vec::new(),
            "nothing is written under the tenant's prefix, not even enc"
        );
    }

    async fn seeded_logs(endpoint: &str) {
        seed_server_epochs(endpoint).await;
        seed::two_l0_logs(plain_store(endpoint).as_ref(), TENANT, 0, HOUR).await;
    }

    // The fake endpoint stamps every object in 2020, after `HOUR` sealed, so
    // the late-commit fence would leave both L0 records out of every plan.
    const COMPACT_BUCKET: [&str; 12] = [
        "maintain",
        "compact-bucket",
        "--late-commit-fence",
        "off",
        "--tenant",
        TENANT,
        "--signal",
        "logs",
        "--shard",
        "0",
        "--hour",
        "100",
    ];
    const COMPACT_TENANT: [&str; 14] = [
        "maintain",
        "compact-tenant",
        "--late-commit-fence",
        "off",
        "--tenant",
        TENANT,
        "--signal",
        "logs",
        "--shards",
        "1",
        "--from-hour",
        "100",
        "--to-hour",
        "100",
    ];
    const MIGRATE: [&str; 8] = [
        "maintain", "migrate", "--tenant", TENANT, "--signal", "logs", "--shards", "1",
    ];

    fn assert_no_store_request(fake: &FakeS3) {
        assert_eq!(fake.puts(), Vec::new(), "no PUT");
        assert_eq!(fake.gets(), Vec::<String>::new(), "no GET");
        assert_eq!(fake.heads(), Vec::<String>::new(), "no HEAD");
        assert_eq!(fake.lists().len(), 0, "no LIST");
        assert_eq!(fake.deletes(), Vec::<String>::new(), "no DELETE");
        assert_eq!(
            fake.control_plane(),
            Vec::<String>::new(),
            "no control plane"
        );
    }

    /// A refused `--merge-cursor-budget-bytes` makes no store request, not
    /// even the tenancy read or, with `--tenant-kms-config`, the key-epoch
    /// bootstrap that run before the compactor config is built.
    ///
    /// Non-vacuity: delete the `check_merge_cursor_budget` call in
    /// `run_logged` and the first case reaches the key-epoch bootstrap, whose
    /// refusal replaces the budget error, so the message assertion fails.
    #[tokio::test]
    async fn refused_merge_cursor_budget_makes_no_store_request() {
        let (endpoint, fake) = spawn(Echo::Stored, &[]).await;
        let file = kms_file();
        let mut cases = vec![(
            "0",
            "--merge-cursor-budget-bytes must be greater than 0".to_string(),
        )];
        let host_known = ravel_maintain::detect_host_memory_total_bytes().is_some();
        if host_known {
            cases.push((
                "18446744073709551615",
                "--merge-cursor-budget-bytes 18446744073709551615 at 1 concurrent buckets needs"
                    .to_string(),
            ));
        }
        for (value, expected) in cases {
            let mut command = COMPACT_TENANT.to_vec();
            command.extend(["--merge-cursor-budget-bytes", value]);
            let (result, _log) = run_command_logged(&endpoint, &file, &command).await;
            let err = result.expect_err("the budget is refused");
            assert!(
                err.to_string().starts_with(&expected),
                "value {value}: {err}"
            );
            assert_no_store_request(&fake);
        }
        if !host_known {
            // No readable host memory: the host check is skipped, so the
            // oversized value passes it and the run reaches a later refusal.
            let mut command = COMPACT_TENANT.to_vec();
            command.extend(["--merge-cursor-budget-bytes", "18446744073709551615"]);
            let (result, _log) = run_command_logged(&endpoint, &file, &command).await;
            let err = result.expect_err("a later refusal");
            assert!(
                !err.to_string()
                    .starts_with("--merge-cursor-budget-bytes 18446744073709551615"),
                "{err}"
            );
        }
    }

    /// Non-vacuity: pass `true` for `dry_run` at the compact-bucket call site
    /// in `run_logged` and the routed-write assertion fails: every L1 part
    /// unrouted.
    #[tokio::test]
    async fn compact_bucket_real_run_routes_through_the_tenant_key() {
        let (endpoint, fake) = spawn(Echo::Stored, &[]).await;
        seeded_logs(&endpoint).await;
        let start = fake.puts().len();
        run_command(&endpoint, &kms_file(), &COMPACT_BUCKET)
            .await
            .expect("compact-bucket runs");
        let routed = assert_routed(&tenant_puts_since(&fake, start));
        assert!(routed.iter().any(|key| key.contains("/l1/")), "{routed:?}");
    }

    /// Non-vacuity: pass `false` for `dry_run` at the compact-bucket call site
    /// and the routed store is built, so the compaction writes its L1 parts.
    #[tokio::test]
    async fn compact_bucket_dry_run_writes_nothing() {
        let (endpoint, fake) = spawn(Echo::Stored, &[]).await;
        seeded_logs(&endpoint).await;
        let start = fake.puts().len();
        let mut command = COMPACT_BUCKET.to_vec();
        command.push("--dry-run");
        let (result, log) = run_command_logged(&endpoint, &kms_file(), &command).await;
        result.expect("compact-bucket dry run");
        assert_eq!(
            log,
            routing_line(),
            "a dry run logs the real run's routing line"
        );
        assert_nothing_written(&fake, start);
    }

    /// A dry run refuses a differing recorded key with the real run's message.
    ///
    /// Non-vacuity: drop the `check_tenant_kms_records` call from the dry-run
    /// branch of `build_tenant_data_store` and the dry run succeeds.
    #[tokio::test]
    async fn compact_bucket_dry_run_refuses_a_differing_recorded_key() {
        let (endpoint, fake) = spawn(Echo::Stored, &[]).await;
        let plain = plain_store(&endpoint);
        seed::key_epochs(plain.as_ref(), TENANT, RECORDED_KEY).await;
        seed::two_l0_logs(plain.as_ref(), TENANT, 0, HOUR).await;
        let start = fake.puts().len();
        let mut command = COMPACT_BUCKET.to_vec();
        command.push("--dry-run");
        let err = run_command(&endpoint, &kms_file(), &command)
            .await
            .expect_err("a differing recorded key refuses the dry run");
        assert_eq!(err.to_string(), differing_key_refusal());
        assert_nothing_written(&fake, start);
    }

    #[tokio::test]
    async fn compact_tenant_real_run_routes_through_the_tenant_key() {
        let (endpoint, fake) = spawn(Echo::Stored, &[]).await;
        seeded_logs(&endpoint).await;
        let start = fake.puts().len();
        run_command(&endpoint, &kms_file(), &COMPACT_TENANT)
            .await
            .expect("compact-tenant runs");
        let routed = assert_routed(&tenant_puts_since(&fake, start));
        assert!(routed.iter().any(|key| key.contains("/l1/")), "{routed:?}");
    }

    #[tokio::test]
    async fn compact_tenant_dry_run_writes_nothing() {
        let (endpoint, fake) = spawn(Echo::Stored, &[]).await;
        seeded_logs(&endpoint).await;
        let start = fake.puts().len();
        let mut command = COMPACT_TENANT.to_vec();
        command.push("--dry-run");
        let (result, log) = run_command_logged(&endpoint, &kms_file(), &command).await;
        result.expect("compact-tenant dry run");
        assert_eq!(log, routing_line());
        assert_nothing_written(&fake, start);
    }

    async fn provisioned_logs(endpoint: &str) {
        let plain = plain_store(endpoint);
        ravel_catalog::validate_or_adopt(
            plain.as_ref(),
            &TenantId::new(TENANT).hash(),
            Signal::Logs,
            1,
            0,
            ravel_catalog::AbsentPolicy::CreateFromConfig,
        )
        .await
        .expect("provision");
        seed::key_epochs(plain.as_ref(), TENANT, TENANT_KEY).await;
        seed::two_l0_logs(plain.as_ref(), TENANT, 0, HOUR).await;
    }

    /// A walk with nothing below the target still raises the floor, which
    /// rewrites the provisioning record: a routed data write.
    #[tokio::test]
    async fn migrate_real_run_routes_through_the_tenant_key() {
        let (endpoint, fake) = spawn(Echo::Stored, &[]).await;
        provisioned_logs(&endpoint).await;
        let start = fake.puts().len();
        run_command(&endpoint, &kms_file(), &MIGRATE)
            .await
            .expect("migrate runs");
        let routed = assert_routed(&tenant_puts_since(&fake, start));
        assert!(
            routed.iter().any(|key| key.ends_with("/prov")),
            "{routed:?}"
        );
    }

    #[tokio::test]
    async fn migrate_dry_run_writes_nothing() {
        let (endpoint, fake) = spawn(Echo::Stored, &[]).await;
        provisioned_logs(&endpoint).await;
        let start = fake.puts().len();
        let mut command = MIGRATE.to_vec();
        command.push("--dry-run");
        let (result, log) = run_command_logged(&endpoint, &kms_file(), &command).await;
        result.expect("migrate dry run");
        assert_eq!(log, routing_line());
        assert_nothing_written(&fake, start);
    }

    /// `catalog fold` has no dry run; its call site passes `false`.
    #[tokio::test]
    async fn catalog_fold_routes_through_the_tenant_key() {
        let (endpoint, fake) = spawn(Echo::Stored, &[]).await;
        let now = ravel_cli::now_ns().expect("wall clock");
        seed::metrics_l0(
            plain_store(&endpoint).as_ref(),
            TENANT,
            0,
            1,
            now - 3 * NS_PER_HOUR,
        )
        .await;
        seed_server_epochs(&endpoint).await;
        let start = fake.puts().len();
        run_command(
            &endpoint,
            &kms_file(),
            &[
                "catalog", "fold", "--tenant", TENANT, "--shards", "1", "--signal", "metrics",
            ],
        )
        .await
        .expect("fold runs");
        let routed = assert_routed(&tenant_puts_since(&fake, start));
        let head = format!("{}catalog/m/HEAD", tenant_prefix());
        assert!(routed.contains(&head), "{routed:?}");
    }

    const RECORDED_KEY: &str = "arn:aws:kms:us-east-1:111122223333:key/acme-old-key";

    fn differing_key_refusal() -> String {
        format!(
            "failed to configure per-tenant SSE-KMS routing (--tenant-kms-config): tenant \
             \"{TENANT}\" has key \"{RECORDED_KEY}\" recorded as its current key epoch at \
             t/{}/enc, but --tenant-kms-config names \"{TENANT_KEY}\": a key change is recorded \
             by ravel-server at startup, never by this command. Refusing before any write; \
             start ravel-server with the new key first, or run this command with the file the \
             servers run with",
            TenantId::new(TENANT).hash().to_hex()
        )
    }

    /// The refusal reaches the operator as the command's error, before the
    /// command writes anything under the tenant's prefix.
    #[tokio::test]
    async fn a_differing_recorded_key_refuses_the_command() {
        let (endpoint, fake) = spawn(Echo::Stored, &[]).await;
        let plain = plain_store(&endpoint);
        seed::key_epochs(plain.as_ref(), TENANT, RECORDED_KEY).await;
        seed::two_l0_logs(plain.as_ref(), TENANT, 0, HOUR).await;
        let start = fake.puts().len();

        let err = run_command(&endpoint, &kms_file(), &COMPACT_BUCKET)
            .await
            .expect_err("a differing recorded key refuses");
        assert_eq!(err.to_string(), differing_key_refusal());
        assert_nothing_written(&fake, start);
    }

    /// A tenant with no key-epoch record refuses the command: ravel-cli
    /// records no key, so the operator starts ravel-server with the file
    /// first. Nothing is written under the tenant's prefix, enc included.
    ///
    /// Non-vacuity: make `epoch_action` return `Ok(EpochAction::Bootstrap)`
    /// for an absent record under `KeyChangePolicy::Refuse` and the command
    /// runs, writing epochs 0 and 1 and its L1 parts.
    #[tokio::test]
    async fn an_absent_key_epoch_record_refuses_the_command() {
        let (endpoint, fake) = spawn(Echo::Stored, &[]).await;
        seed::two_l0_logs(plain_store(&endpoint).as_ref(), TENANT, 0, HOUR).await;
        let start = fake.puts().len();

        let err = run_command(&endpoint, &kms_file(), &COMPACT_BUCKET)
            .await
            .expect_err("an absent record refuses");
        assert_eq!(
            err.to_string(),
            format!(
                "failed to configure per-tenant SSE-KMS routing (--tenant-kms-config): tenant \
                 \"{TENANT}\" has no key-epoch record at t/{}/enc, but --tenant-kms-config \
                 names \"{TENANT_KEY}\" for it: a tenant's key epochs are recorded by \
                 ravel-server at startup, never by this command. Refusing before any write; \
                 start ravel-server with this --tenant-kms-config file first, then rerun this \
                 command",
                TenantId::new(TENANT).hash().to_hex()
            )
        );
        assert_nothing_written(&fake, start);
    }
}

/// `parquet repair --stray` driven through [`run`], the function `main`
/// calls, so the dispatch's handling of `--include-reserved-names` is what
/// is pinned, not only the parsed flag.
#[cfg(test)]
#[allow(clippy::expect_used)]
mod parquet_repair_dispatch_tests {
    use bytes::Bytes;
    use clap::Parser;
    use ravel_object_store::{ObjectStoreBackend, PutOptions};
    use ravel_types::TenantId;

    use super::fake_s3::{Echo, spawn};
    use super::{Cli, run_logged, store};

    const TENANT: &str = "acme";

    fn argv(endpoint: &str, command: &[&str]) -> Vec<String> {
        [
            "ravel-cli",
            "--store",
            "s3",
            "--s3-bucket",
            "ravel-test",
            "--s3-endpoint",
            endpoint,
            "--s3-access-key",
            "test",
            "--s3-secret-key",
            "test",
            "--tenant-hash-unkeyed",
        ]
        .iter()
        .chain(command)
        .map(|arg| arg.to_string())
        .collect()
    }

    /// A well-formed manifest key of `acme` under `l0`, a name reserved
    /// after tables could be created, written straight to the bucket.
    async fn reserved_key(endpoint: &str) -> String {
        let key = format!(
            "t/{}/pq/t/l0/v/00000000000000000001.pqm",
            TenantId::new(TENANT).hash().to_hex()
        );
        let args = store::StoreArgs::try_parse_from(&argv(endpoint, &[])[..11])
            .expect("store flags parse");
        store::build_store(&args)
            .expect("store")
            .harness()
            .put(&key, Bytes::from_static(b"x"), PutOptions::default())
            .await
            .expect("put");
        key
    }

    async fn run_repair(endpoint: &str, tail: &[&str]) -> anyhow::Result<()> {
        let mut command = vec![
            "parquet", "repair", "--tenant", TENANT, "--stray", "--delete",
        ];
        command.extend(tail);
        let cli = Cli::try_parse_from(argv(endpoint, &command)).expect("command parses");
        run_logged(cli, &mut Vec::new()).await
    }

    /// Without `--include-reserved-names` the reserved-name key is skipped
    /// and the run fails naming it; with it, the dispatch hands `true` to the
    /// repair and the key is deleted.
    ///
    /// Non-vacuity: pass `false` for `include_reserved_names` at the
    /// `repair_stray` call in `run_logged` and the second run sends no
    /// delete and fails naming the key.
    #[tokio::test]
    async fn include_reserved_names_reaches_the_stray_repair() {
        let (endpoint, fake) = spawn(Echo::Stored, &[]).await;
        let key = reserved_key(&endpoint).await;

        let err = run_repair(&endpoint, &[])
            .await
            .expect_err("the reserved-name key is skipped");
        assert_eq!(
            err.to_string(),
            format!("1 key(s) under no valid table name still listed after --delete: {key:?}")
        );
        assert_eq!(fake.deletes(), Vec::<String>::new());
        assert!(fake.has_object(&key));

        run_repair(&endpoint, &["--include-reserved-names"])
            .await
            .expect("the reserved-name key is deleted");
        assert_eq!(fake.deletes(), vec![key.clone()]);
        assert!(!fake.has_object(&key));
    }
}

/// `catalog fold --rebuild-key-index` driven through [`run_logged`], the
/// dispatch `main` runs, so the handling of `--key-index-build-max-pairs` is
/// what is pinned, not only the parsed flag and the catalog function.
#[cfg(test)]
#[allow(clippy::expect_used)]
mod rebuild_key_index_dispatch_tests {
    use bytes::Bytes;
    use clap::Parser;
    use ravel_commit::keys;
    use ravel_commit::publish::{self, RetryPolicy};
    use ravel_commit::record::{self, NewCommitRecord};
    use ravel_rspan::{ObjectIdentity, RspanConfig, RspanWriter, SpanRecord, StatusCode};
    use ravel_types::{Signal, TenantId};
    use uuid::Uuid;

    use super::fake_s3::seed::NS_PER_HOUR;
    use super::fake_s3::{Echo, FakeS3, spawn};
    use super::{Cli, run_logged, store};

    const TENANT: &str = "acme";
    const TRACES: u8 = 3;

    fn argv(endpoint: &str, command: &[&str]) -> Vec<String> {
        [
            "ravel-cli",
            "--store",
            "s3",
            "--s3-bucket",
            "ravel-test",
            "--s3-endpoint",
            endpoint,
            "--s3-access-key",
            "test",
            "--s3-secret-key",
            "test",
            "--tenant-hash-unkeyed",
        ]
        .iter()
        .chain(command)
        .map(|arg| arg.to_string())
        .collect()
    }

    async fn run_command(endpoint: &str, command: &[&str]) {
        let cli = Cli::try_parse_from(argv(endpoint, command)).expect("command parses");
        run_logged(cli, &mut Vec::new())
            .await
            .expect("command runs");
    }

    /// One sealed spans part holding one RSPAN object with `TRACES` distinct
    /// trace ids, folded with the leaf build off.
    async fn folded_without_leaves() -> (String, std::sync::Arc<FakeS3>) {
        let (endpoint, fake) = spawn(Echo::Stored, &[]).await;
        let args = store::StoreArgs::try_parse_from(&argv(&endpoint, &[])[..11])
            .expect("store flags parse");
        let plain = store::build_store(&args).expect("store").harness();
        let tenant_hash = TenantId::new(TENANT).hash();
        let writer_id = Uuid::from_u128(1);
        let mut writer = RspanWriter::new(
            RspanConfig::default(),
            ObjectIdentity {
                tenant_hash: tenant_hash.0,
                shard: 0,
                writer_id: *writer_id.as_bytes(),
                writer_epoch: 1,
                writer_seq: 1,
            },
        );
        let base_ts = ravel_cli::now_ns().expect("wall clock") - 3 * NS_PER_HOUR;
        for i in 0..TRACES {
            writer.push(SpanRecord {
                trace_id: [i + 1; 16],
                span_id: [i + 1; 8],
                parent_span_id: None,
                name: "op".to_string(),
                start_ts_ns: base_ts + i64::from(i),
                end_ts_ns: base_ts + i64::from(i) + 10,
                status_code: StatusCode::Unset,
                status_message: None,
                attrs: Vec::new(),
            });
        }
        let bytes = Bytes::from(writer.finish().expect("finish"));
        let commit = record::build(NewCommitRecord {
            tenant_hash,
            signal: Signal::Spans,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq: 1,
            object_size: bytes.len() as u64,
            content_hash: *blake3::hash(&bytes).as_bytes(),
            sample_count: u64::from(TRACES),
            series_count: 1,
            min_event_ts_ns: base_ts,
            max_event_ts_ns: base_ts + 100,
            min_ingest_ts_ns: base_ts,
            max_ingest_ts_ns: base_ts + 100,
            segment_format_version: 1,
            created_unix_ns: base_ts,
            ingest_hour_bucket: u32::try_from(base_ts.div_euclid(NS_PER_HOUR)).expect("fits u32"),
        })
        .expect("valid record");
        let data_key = keys::reconstruct_data_key(&commit).expect("data key");
        publish::put_data_object(plain.as_ref(), &data_key, bytes)
            .await
            .expect("put data object");
        publish::publish(plain.as_ref(), &commit, &RetryPolicy::default())
            .await
            .expect("publish");
        run_command(
            &endpoint,
            &[
                "catalog",
                "fold",
                "--tenant",
                TENANT,
                "--shards",
                "1",
                "--signal",
                "spans",
                "--no-key-index-leaves",
            ],
        )
        .await;
        assert_eq!(kidx_puts(&fake), 0, "folded with leaves off");
        (endpoint, fake)
    }

    fn kidx_puts(fake: &FakeS3) -> usize {
        fake.puts()
            .iter()
            .filter(|put| put.key.ends_with(".kidx"))
            .count()
    }

    /// Leaf PUTs of a rebuild run with `budget` passed as
    /// `--key-index-build-max-pairs`.
    async fn rebuild_leaf_puts(budget: &str) -> usize {
        let (endpoint, fake) = folded_without_leaves().await;
        run_command(
            &endpoint,
            &[
                "catalog",
                "fold",
                "--tenant",
                TENANT,
                "--shards",
                "1",
                "--signal",
                "spans",
                "--rebuild-key-index",
                "--key-index-build-max-pairs",
                budget,
            ],
        )
        .await;
        kidx_puts(&fake)
    }

    /// At a budget of one pair each pass holds one of the part's three trace
    /// ids, so the rebuild PUTs three leaves; at the default it PUTs one.
    ///
    /// Non-vacuity: swap `batch_entries` and `key_index_build_max_pairs` at
    /// the `rebuild_key_index_at_budget` call in `run_logged` and the budget
    /// of 1 becomes the batch size, the pair budget the 250,000 default
    /// batch size, and the run PUTs one leaf.
    /// Data object GETs of a rebuild run at a budget of one pair with `extra`
    /// flags.
    async fn rebuild_data_gets(extra: &[&str]) -> usize {
        let (endpoint, fake) = folded_without_leaves().await;
        let before = fake.gets().len();
        let mut command = vec![
            "catalog",
            "fold",
            "--tenant",
            TENANT,
            "--shards",
            "1",
            "--signal",
            "spans",
            "--rebuild-key-index",
            "--key-index-build-max-pairs",
            "1",
        ];
        command.extend_from_slice(extra);
        run_command(&endpoint, &command).await;
        fake.gets()[before..]
            .iter()
            .filter(|key| key.contains("/l0/"))
            .count()
    }

    /// Issue #4376: `--key-index-repair-hold-bytes` reaches the repair. At a
    /// budget of one pair the part's one object takes three passes: with the
    /// flag at 0 each pass GETs its footer and section (6), and by default
    /// the section is kept after the first pass (2).
    ///
    /// Non-vacuity: pass `None` instead of `key_index_repair_hold_bytes` at
    /// the `rebuild_key_index_at_budget` call in `run_logged` and the run with
    /// the flag at 0 issues 2.
    #[tokio::test]
    async fn the_hold_flag_reaches_the_rebuild_dispatch() {
        assert_eq!(
            rebuild_data_gets(&["--key-index-repair-hold-bytes", "0"]).await,
            6
        );
        assert_eq!(rebuild_data_gets(&[]).await, 2);
    }

    #[tokio::test]
    async fn the_pair_budget_reaches_the_rebuild_dispatch() {
        assert_eq!(rebuild_leaf_puts("1").await, usize::from(TRACES));
        assert_eq!(
            rebuild_leaf_puts(&ravel_catalog::DEFAULT_KEY_INDEX_BUILD_MAX_PAIRS.to_string()).await,
            1
        );
    }

    /// A fake S3 holding four sealed metrics objects, each with 180
    /// 20-sample series over 19 label values: the part's three series
    /// fields pass the default 1% cap and stay under a cap of 1,000,000 ppm,
    /// while its `label_value` leaf stays under its own cap.
    async fn wide_metrics_store() -> (String, std::sync::Arc<FakeS3>) {
        use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
        use ravel_types::{Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId};

        let (endpoint, fake) = spawn(Echo::Stored, &[]).await;
        let args = store::StoreArgs::try_parse_from(&argv(&endpoint, &[])[..11])
            .expect("store flags parse");
        let plain = store::build_store(&args).expect("store").harness();
        let tenant_hash = TenantId::new(TENANT).hash();
        let created = ravel_cli::now_ns().expect("wall clock") - 3 * NS_PER_HOUR;
        for writer_seq in 1..=4u64 {
            let mut series = Vec::new();
            let mut ordinal: u128 = 0;
            let mut x = writer_seq.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
            for region in ["east", "west", "north"] {
                for zone in ["a", "b", "c", "d", "e", "f"] {
                    for rack in 0..10 {
                        ordinal += 1;
                        let label = |name: &str, value: String| Label {
                            name: name.to_string(),
                            value,
                        };
                        series.push(SeriesInput {
                            series_id: SeriesId((ordinal << 64 | ordinal).to_be_bytes()),
                            labels: LabelSet::new(vec![
                                label(METRIC_NAME_LABEL, "up".to_string()),
                                label("region", region.to_string()),
                                label("zone", zone.to_string()),
                                label("rack", rack.to_string()),
                            ])
                            .expect("valid labels"),
                            samples: (0..20i64)
                                .map(|i| {
                                    x ^= x << 13;
                                    x ^= x >> 7;
                                    x ^= x << 17;
                                    Sample {
                                        ts_ns: created - (20 - i) * 1_000_000,
                                        value: f64::from_bits(x >> 12 | 0x3ff0_0000_0000_0000),
                                    }
                                })
                                .collect(),
                        });
                    }
                }
            }
            let writer_id = Uuid::from_u128(u128::from(writer_seq));
            let written = SegmentWriter::write(
                series,
                SegmentIdentity {
                    tenant_hash: tenant_hash.0,
                    shard: 0,
                    writer_id: writer_id.to_string(),
                    writer_epoch: 1,
                    writer_seq,
                },
                IngestBounds {
                    min_ingest_ts_ns: created - 1_000,
                    max_ingest_ts_ns: created,
                },
            )
            .expect("write RSEG");
            let commit = record::build(NewCommitRecord {
                tenant_hash,
                signal: Signal::Metrics,
                shard: 0,
                writer_id,
                writer_epoch: 1,
                writer_seq,
                object_size: written.bytes.len() as u64,
                content_hash: written.summary.blake3,
                sample_count: written.summary.sample_count,
                series_count: written.summary.series_count,
                min_event_ts_ns: written.summary.min_event_ts_ns,
                max_event_ts_ns: written.summary.max_event_ts_ns,
                min_ingest_ts_ns: created - 1_000,
                max_ingest_ts_ns: created,
                segment_format_version: 1,
                created_unix_ns: created,
                ingest_hour_bucket: u32::try_from(created.div_euclid(NS_PER_HOUR))
                    .expect("fits u32"),
            })
            .expect("valid record");
            let data_key = keys::reconstruct_data_key(&commit).expect("data key");
            publish::put_data_object(plain.as_ref(), &data_key, written.bytes)
                .await
                .expect("put data object");
            publish::publish(plain.as_ref(), &commit, &RetryPolicy::default())
                .await
                .expect("publish");
        }
        (endpoint, fake)
    }

    /// Leaf PUTs of a metrics fold with `--metrics-series-index` and `extra`;
    /// with `rebuild`, of a `--rebuild-key-index --metrics-series-index` run
    /// with `extra` after a fold with the leaf build off.
    async fn metrics_series_leaf_puts(rebuild: bool, extra: &[&str]) -> usize {
        let (endpoint, fake) = wide_metrics_store().await;
        let base = [
            "catalog", "fold", "--tenant", TENANT, "--shards", "1", "--signal", "metrics",
        ];
        if rebuild {
            let mut command = base.to_vec();
            command.push("--no-key-index-leaves");
            run_command(&endpoint, &command).await;
            assert_eq!(kidx_puts(&fake), 0, "folded with leaves off");
        }
        let mut command = base.to_vec();
        if rebuild {
            command.push("--rebuild-key-index");
        }
        command.push("--metrics-series-index");
        command.extend_from_slice(extra);
        run_command(&endpoint, &command).await;
        kidx_puts(&fake)
    }

    /// Issue #4146: `--metrics-series-index-max-ratio-ppm` reaches the fold
    /// and the rebuild dispatch. At the default cap the part's series fields
    /// are over it and only the `label_value` leaf is PUT; at 1,000,000 ppm
    /// the three series leaves are PUT beside it.
    #[tokio::test]
    async fn the_series_index_cap_reaches_the_fold_and_rebuild_dispatch() {
        for rebuild in [false, true] {
            assert_eq!(metrics_series_leaf_puts(rebuild, &[]).await, 1, "{rebuild}");
            assert_eq!(
                metrics_series_leaf_puts(
                    rebuild,
                    &["--metrics-series-index-max-ratio-ppm", "1000000"]
                )
                .await,
                4,
                "{rebuild}"
            );
        }
    }
}
