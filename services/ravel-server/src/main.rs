//! ravel-server: gateway + ingest + query in one binary for development
//! (`--mode all|gateway|query`). Crate boundaries keep the split honest.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use ravel_maintain::RetentionConfig;
use ravel_object_store::{ForTask, StoreTask};
use ravel_server::alert_sink::DEFAULT_SINK_TIMEOUT;
use ravel_server::alerting::{DEFAULT_QUERY_DEADLINE, load_rules_file};
use ravel_server::{AlertEvalConfig, Cli, MaintenanceTaskConfig, Mode, ServerConfig};
use tracing_subscriber::EnvFilter;

// jemalloc is compiled into this binary so the allocator is part of the
// binary's identity rather than an environment accident (#972); library crates
// must never do this (their test binaries install their own global allocator).
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

// Links the Antithesis coverage runtime shim into the binary; the
// instrumentation itself comes from the build flags in
// antithesis/ingest-durability/ravel/Dockerfile.
#[cfg(feature = "antithesis")]
use antithesis_instrumentation as _;

/// Wall-clock unix nanoseconds for stamping the `sys/tenancy` marker's
/// informational `created_unix_ns` at bootstrap. This is the binary entry
/// point, not library logic, so a direct clock read here does not violate the
/// injected-time rule the library crates follow.
fn now_unix_ns() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Registers the assertion catalog with Antithesis, so an assertion that is
    // never reached still reports, refuses an unknown RAVEL_ANTITHESIS_MUTANT,
    // and reads RAVEL_ANTITHESIS_FAULTS to set the fault rates, refusing a bad
    // value. Reads nothing and does nothing without the off-by-default
    // `antithesis`, `antithesis-mutants` and `capture` features.
    ravel_invariant::init()?;

    // Not `Cli::parse()`: this also refuses the fold flags in the modes that
    // never schedule a fold (ADR-1693), which needs the `ArgMatches` to tell a
    // passed `--fold-interval-secs` from its generated default. `exit` gives a
    // refusal the same shape as clap's own, and keeps `--help` on stdout.
    let cli = Cli::parse_validated_from(std::env::args_os()).unwrap_or_else(|err| err.exit());

    // Trace subscriber (ADR-0060): RUST_LOG when set, else `info`. Lines go
    // to stdout through a bounded queue, so a stalled reader of stdout cannot
    // block a thread that logs (ADR-3853 F2). With --otlp-trace-endpoint set
    // the same subscriber gains an OTLP/gRPC export layer sharing that one
    // filter (ADR-0060 decision 2).
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let (trace_guard, log_queue) =
        ravel_server::diagnostic_log::init(filter, cli.otlp_export_config())
            .context("failed to start the diagnostic log writer thread")?;

    // Every return from `serve` reaches the drain, so a startup refusal's last
    // lines are written too. An invalid flag value is refused inside `serve`.
    let shutdown_timeout = cli
        .parse_shutdown_timeout()
        .unwrap_or(ravel_server::DEFAULT_SHUTDOWN_TIMEOUT);
    let mut shutdown_started = None;
    let result = serve(cli, &mut shutdown_started).await;
    let deadline = ravel_server::diagnostic_log::drain_deadline(
        shutdown_started,
        Instant::now(),
        shutdown_timeout,
    );
    ravel_server::diagnostic_log::finish(trace_guard, log_queue, deadline).await;
    result
}

/// Everything between installing the subscriber and flushing it. Sets
/// `shutdown_started` when a graceful shutdown begins.
async fn serve(mut cli: Cli, shutdown_started: &mut Option<Instant>) -> anyhow::Result<()> {
    // Issue #4325: the startup store reads below retry a transient store
    // error until --startup-store-deadline, measured on this clock from here,
    // the top of the process.
    let startup_retry = ravel_server::startup_retry::StartupRetry::new(
        Arc::new(ravel_server::startup_retry::TokioStartupClock::starting_now()),
        cli.startup_checks.startup_store_deadline,
        rand::random(),
    );

    // Cross-flag startup invariants (ADR-0050 section 1): the dev-header
    // loopback rule plus every --mtls-listener misconfiguration. Every case
    // refuses startup outright; see `Cli::validate`.
    cli.validate()?;

    ravel_server::warn_dev_insecure_tenant_header(cli.tenancy.dev_insecure_tenant_header);

    // ADR-3565 bucket spill item 1: the soft open-file limit, raised to the
    // hard limit before anything reads it.
    #[cfg(feature = "sql")]
    let nofile = ravel_server::nofile::raise_nofile_soft_limit();
    #[cfg(feature = "sql")]
    nofile.emit();

    // Host-derived performance defaults (ADR-0088 as amended by issue #1141).
    // The host is read exactly once, here, and the six settings are resolved
    // from it once; every consumer below takes the resolved value, so no later
    // code re-reads the host and nothing can enforce a number the startup log
    // did not name. An explicit flag wins over every derived value, unchanged
    // in meaning.
    let host = ravel_server::config::HostProfile::detect();
    let performance = cli
        .resolve_performance(&host)
        .context("failed to resolve the host-derived performance defaults")?;
    performance.emit(&host);
    cli.emit_cache_admission();
    configure_allocator();
    // ADR-2633 task 2, amended for issue #2806: the memory gate's floors on
    // host available memory, from the same host profile the budget resolved
    // from. Refuses a purge floor not above the close floor, and a close
    // floor at or above host memory.
    let memory_gate = cli
        .resolve_memory_gate(&performance, &host)
        .context("failed to resolve the memory gate")?;
    memory_gate.emit();
    // ADR-1702 decision 3: the read and write CPU gates' permits, derived from
    // the same host profile unless a flag sets them, with the write gate's
    // inline floor (issue #2818).
    let cpu_gate_permits = cli.resolve_cpu_gate_permits(&host);
    tracing::info!(
        read_permits = cpu_gate_permits.read,
        write_permits = cpu_gate_permits.write,
        write_inline_floor_bytes = cpu_gate_permits.write_inline_floor_bytes,
        "CPU gate permits resolved"
    );

    // ADR-3718: the flush-backlog head hold. A zero max wait turns it off.
    let ingest_hold = cli.resolve_ingest_hold();
    tracing::info!(
        queued_flushes_override = ?ingest_hold.queued_flushes,
        max_wait_ms = ingest_hold.max_wait.as_millis() as u64,
        "ingest head hold (ADR-3718) resolved"
    );

    // OTAP (ADR-0011) is opt-in even in a build with the `otap` feature: the
    // feature links the arrow decode stack, `--otap` decides whether this
    // process registers the ArrowMetricsService (ServerConfig::otap, read by
    // `start`). `cli.otap_ingest.otap` only exists in an `otap`-featured build; a build
    // without the feature never registers the service regardless.
    #[cfg(feature = "otap")]
    let otap = cli.otap_ingest.otap;
    #[cfg(not(feature = "otap"))]
    let otap = false;
    #[cfg(feature = "otap")]
    let otap_max_decoded_batch_bytes = cli.otap_ingest.otap_max_decoded_batch_bytes;
    #[cfg(not(feature = "otap"))]
    let otap_max_decoded_batch_bytes = ravel_server::config::DEFAULT_OTAP_MAX_DECODED_BATCH_BYTES;

    // Every object-store call this process makes is counted by the decorator
    // `build_store` wraps the backend in, and the same handle is
    // served at `GET /metrics` and attached to the query fetchers below. Built
    // here, before any tenant is hashed, because the tenancy scheme is resolved
    // from `sys/tenancy` on this store and must be installed before the first
    // `TenantId::hash()` (which `merge_fold_tenants` below performs).
    // `store` is the foreground handle; the startup gates below (qualification,
    // bucket protection, tenancy pinning, provisioning validation, GC bootstrap,
    // tenant-KMS configuration) all run once before any listener binds and use
    // it. `store_background` is the maintenance-class handle threaded into
    // `start` alongside it. In the default passthrough construction the two are
    // the same `Arc`, so this is a no-op split until `--store-scheduling` is set
    // (ADR-0070).
    let ravel_server::store::BuiltStore {
        foreground: store,
        background: store_background,
        metrics: store_metrics,
        cache,
        kms: tenant_kms,
        s3: store_s3,
        classed: _classed,
    } = ravel_server::store::build_store(&cli, performance.cache_max_bytes)
        .await
        .context("failed to build object store backend")?;

    // What `main` itself asks of the store is housekeeping (ADR-5559
    // decision 1). `start` tags its own handles.
    let control = store.for_task(StoreTask::Control);

    // Inputs of the startup store checks below, parsed first so a flag error
    // refuses before any of those checks runs. None of these hash a tenant:
    // the tenant-hash scheme is installed inside the checks.
    let tenancy_config = cli.resolve_tenancy_config()?;
    let tenant_kms_config = cli.parse_tenant_kms_config()?;
    // Parsed once: the fold tenants, the federation mapping check, shard-count
    // validation and the resolver all read this one result, so a token file
    // rotated during startup cannot make the resolver serve a tenant the
    // other checks never saw.
    let tenant_principals = cli.parse_tenant_principals()?;
    let tenant_tokens = ravel_server::config::tenant_map(&tenant_principals);
    // Fold and maintenance derive their tenant set from storage each cycle
    // (ADR-0048 decision 3), not from these flags. This is now
    // only an optional restriction: the union of the statically mapped bearer
    // tenants and whatever `--maintain-tenant` names. Empty (the default, and
    // the common case for a deployment authenticating tenants through OIDC or
    // mTLS, which has no `--tenant-token` entries) means no restriction is
    // configured, so every tenant storage discovers data for is maintained --
    // not, as an empty discovered set could be misread, that nothing is.
    let maintain_tenants = cli.parse_maintain_tenants()?;

    // The startup store checks, in this order, all before any listener binds
    // (`run_startup_store_checks`). Each read except the bucket-protection
    // gate retries a transient store error until --startup-store-deadline,
    // each retry (not the first attempt) bounded by the time left or
    // `MIN_STARTUP_ATTEMPT`, whichever is longer, and refuses at once on any
    // other error (issue #4325).
    //
    // 1. Store-backend qualification (ADR-0050 section 6, EC7). On any
    //    production store kind, refuse to start unless a `sys/qualification`
    //    record written by `ravel-cli store qualify` is present and at least
    //    this binary's suite-version floor. Read-only, in every mode;
    //    `StoreKind::Memory` (the semantics oracle) is exempt. Unlike the
    //    tenancy marker and GC config, an absent record is NOT a
    //    bootstrap-and-continue case: a fresh production deployment must run
    //    `store qualify` first, by design (see `qualification` and the
    //    operations guide).
    // 2. Bucket protection (ADR-0072 decision 3, ADR-1727 decision 5), off by
    //    default: see docs/object-store-contract.md's "Required bucket
    //    configuration" section. `--require-bucket-protection` unset leaves
    //    this a no-op that sends no request. When set, on `--store s3` it
    //    reads the bucket's protection report through the concrete base
    //    `S3Store` (three read-only GETs) and refuses to start on a fatal
    //    failed condition; an unknown condition, which is every condition on
    //    a backend other than S3, logs one warning and raises
    //    `ravel_bucket_protection_unknown` instead of blocking. `--store gcs`
    //    and `--store azure` never reach this with the flag set: argument
    //    parsing refuses it there (ADR-3456 decision D6, ADR-4158 decision
    //    D7).
    // 3. Retired-reader gate (ADR-4233 decision 7). Before tenancy pinning,
    //    which writes `sys/tenancy` on a fresh store: a release that retired
    //    a reader tells a fresh store from an unadopted one by that marker's
    //    absence. Read-only, and sends no request while this build retires
    //    no reader. A transient store error on its reads retries; every
    //    refusal it decides refuses at once.
    // 4. Tenant-hash scheme pinning (ADR-0050 section 3). Resolve the
    //    bucket's scheme from `sys/tenancy` (writing the marker for a fresh or
    //    pre-ADR bucket) and install it process-wide. A configured scheme or
    //    key that disagrees with an existing marker refuses, so a wrong key is
    //    a failed deploy rather than a silent parallel namespace.
    // 5. Per-tenant SSE-KMS routing (ADR-0062 decision 1, ADR-0072 decision
    //    2), after the scheme install because registering a tenant's key
    //    needs `TenantId::hash()`. `tenant_kms` is `None` unless
    //    `--tenant-kms-config` was set (and `Cli::validate` already refused
    //    that combined with `--store memory`), so this is a no-op on every
    //    deployment that has not opted in.
    // 6. Durable shard_count validation for statically-known tenants
    //    (ADR-0050 section 5, EC5). The static set is exactly `fold_tenants`,
    //    the union of `--tenant-token` and `--maintain-tenant`, hashed under
    //    the pinned scheme. An unreadable provisioning record, or pre-ADR data
    //    the configured `--shards` would hide, refuses; a recorded shard_count
    //    that merely differs from `--shards` is tolerated (ADR-0082). A
    //    brand-new tenant with no prior writes and no record passes through
    //    cleanly, so a fresh, operator-managed cluster with configured tenants
    //    and zero data starts normally. `query` mode never adopts and lists
    //    committed data only (`static_absent_policy`): it validates a present
    //    record and, for an absent one, still refuses when `--shards` would
    //    hide committed data. Every other mode adopts pre-ADR data. An
    //    OIDC/mTLS deployment with no static tenants validates nothing here
    //    and checks each tenant at first touch.
    // 7. Durable GC configuration (ADR-0050 section 4, EC4). Bootstrap
    //    `sys/gc` from this process's maintain defaults on a fresh bucket, or
    //    read the durable object on a bootstrapped one; this mode is validated
    //    against it below. A fresh, never-bootstrapped bucket never fails
    //    startup here, and a concurrent bootstrap loser re-reads the winner's
    //    object rather than refusing. A credential the store refuses fails
    //    naming the fix that fits this mode and the refused request.
    let ravel_server::startup_retry::StartupStoreState {
        retired_reader_gate: _,
        tenancy: resolved_tenancy,
        static_tenants: fold_tenants,
        gc,
    } = ravel_server::startup_retry::run_startup_store_checks(
        &startup_retry,
        ravel_server::startup_retry::StartupStoreInputs {
            store: &control,
            store_kind: cli.store,
            backend_identity: cli.backend_identity().as_deref(),
            require_bucket_protection: cli.startup_checks.require_bucket_protection,
            store_s3: store_s3.as_deref(),
            tenancy: tenancy_config,
            retired_readers: ravel_server::compat_gate::RETIRED_READERS,
            tenant_kms: tenant_kms.as_deref().map(|kms| (kms, &tenant_kms_config)),
            shard_count: cli.shards,
            mode: cli.mode,
        },
        || ravel_server::config::merge_fold_tenants(tenant_tokens.values(), &maintain_tenants),
        now_unix_ns,
    )
    .await?;
    // Retained for the recovery-manifest writer (ADR-0050 section 3): `Some`
    // only on a keyed bucket. `start` builds the writer from it and wires it
    // into every ingest path.
    let deployment_key = resolved_tenancy.deployment_key;

    // The IPCrypt policy (ADR-2993 decision 1). Parsed and checked against
    // the deployment key here, after the scheme install, because its
    // fingerprint keys each `[tenants.<name>]` table by tenant hash. `start`
    // compares that fingerprint with the bucket's marker before serving.
    let ipcrypt_policy = std::sync::Arc::new(
        ravel_server::ipcrypt::IpcryptPolicy::new(
            cli.parse_ipcrypt_config()?,
            deployment_key.as_deref(),
        )
        .context("failed to load --ipcrypt-config")?,
    );

    // ADR-0062 decision 2e: how a query-audit record carries `query.text`.
    // Resolved here, beside the deployment key its token key can be derived
    // from. Under `redacted` with no key available, this refuses to start
    // only in the modes that install the query-audit pipeline (`all` and
    // `query`; `Mode::installs_query_audit_pipeline`) with `--audit-mode`
    // `required` or `best-effort`: a process that will actually write audit
    // records and cannot tokenize them must not start, but `gateway`,
    // `maintain`, and any process under `--audit-mode off` (the default)
    // write none and so read no key.
    let audit_text = cli
        .resolve_audit_text_policy(deployment_key.as_deref())
        .context("failed to resolve --audit-text")?;

    let parquet_profiles = cli.parse_parquet_profiles()?;
    if let Some(profiles) = &parquet_profiles {
        let names: Vec<&str> = profiles
            .profiles
            .iter()
            .map(|profile| profile.name.as_str())
            .collect();
        tracing::info!(profiles = ?names, "Parquet table credential profiles loaded");
    }
    // Real authn (ADR-0042 decision 6): the OIDC and mTLS resolvers join the
    // FallbackResolver chain alongside the static bearer resolver when their
    // flags are set. Validation of dependent-flag misuse happens in
    // `parse_auth_resolvers`, fail-fast at startup.
    let auth = cli.parse_auth_resolvers()?;
    // The JWKS fetch is the entire root of trust for JWT verification: an
    // on-path attacker who can substitute the JWKS response controls which
    // keys every OIDC request is verified against. Refuse a non-loopback
    // plaintext URL outright, mirroring the loopback guard already applied to
    // `--dev-insecure-tenant-header` above, rather than silently trusting it.
    if let Some(oidc) = &auth.oidc
        && oidc.jwks_url.starts_with("http://")
    {
        let jwks_host = oidc
            .jwks_url
            .strip_prefix("http://")
            .and_then(|rest| rest.split(['/', ':']).next())
            .unwrap_or("");
        let is_loopback = jwks_host == "localhost"
            || jwks_host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback());
        anyhow::ensure!(
            is_loopback,
            "--oidc-jwks-url '{}' uses plaintext http:// to a non-loopback host: the JWKS \
             response is the entire trust root for JWT verification, and fetching it in \
             plaintext lets an on-path attacker substitute their own keys and forge tokens for \
             any tenant. Use https://, or point at a loopback address for local development \
             only.",
            oidc.jwks_url
        );
    }
    ravel_server::warn_mtls_trusted_header(auth.mtls_header.as_deref());

    // Federation TLS is on by default (ADR-0071 amendment), so a remote with
    // `tls` off is a deliberate operator choice; log it by name once here,
    // where the resolved remote-cluster config first exists. Parsed before
    // `build_auth_resolver_with_principals` consumes `tenant_principals` and `auth`, so the
    // tenant-mapping check can read every resolver input.
    let remote_clusters = cli
        .parse_remote_clusters()
        .context("failed to resolve --remote-cluster settings")?;
    // Alert rules are static per-tenant config loaded once at startup
    // (ADR-0043 decision 2), and every validation the rules can fail happens
    // here rather than once per evaluation tick. Alerting stays off unless a
    // rules file was named and it holds at least one rule.
    //
    // Parsed here, above the tenant-mapping check below, because that check
    // needs its tenant set: `alerting::spawn` starts one evaluator
    // per tenant in this document against the same engine federation is
    // installed on, so a tenant named only here still federates and is a local
    // tenant for that check's purposes. The two real constraints on where this
    // sits: after `install_tenant_hash_scheme`, so `TenantId::hash()` inside
    // resolves under the scheme the request path uses, and before
    // `ensure_federation_tenant_mapping` and any listener bind.
    let alert_rules = match cli.alerting.alert_rules_file.as_deref() {
        Some(path) => load_rules_file(path)?,
        None => HashMap::new(),
    };
    let alert_rule_tenants: Vec<ravel_types::TenantHash> = alert_rules.keys().copied().collect();
    // A remote cluster's credential belongs to one local tenant. Refuse a spec
    // that names none on a coordinator that runs queries for more than one
    // (durable sys/auth tokens on a keyed bucket count as more than one),
    // before any listener binds, rather than silently fanning every tenant's
    // queries out under the same credential.
    ravel_server::ensure_federation_tenant_mapping(
        &remote_clusters,
        &tenant_tokens,
        &alert_rule_tenants,
        cli.tenancy.dev_insecure_tenant_header,
        ravel_server::durable_auth_enabled(cli.mode, deployment_key.is_some()),
        &auth,
    )?;
    ravel_server::warn_plaintext_federation(&remote_clusters);

    // ADR-2708 D5c: count catalog entries outside this build's reader window
    // for every statically known tenant, before any listener binds, so
    // `--format-window-check refuse` stops startup here. Off by default.
    if ravel_server::format_window::should_run(cli.startup_checks.format_window_check) {
        let format_window_tenants =
            ravel_server::format_window::tenants_to_check(&fold_tenants, &alert_rule_tenants);
        let format_window_report = ravel_server::format_window::check(
            control.as_ref(),
            &format_window_tenants,
            cli.startup_checks.format_window_check_timeout,
        )
        .await;
        ravel_server::format_window::enforce(
            cli.startup_checks.format_window_check,
            &format_window_report,
        )?;
    } else {
        tracing::debug!("format-window check off (--format-window-check off)");
    }

    let resolver_bundle = ravel_server::tenant::build_auth_resolver_with_principals(
        tenant_principals,
        cli.tenancy.dev_insecure_tenant_header,
        auth,
        ravel_server::tenant::OidcCapabilityClaims {
            ddl: cli.auth.oidc_ddl_claim.clone(),
            ipcrypt: cli.auth.oidc_ipcrypt_claim.clone(),
            agents: cli.auth.oidc_agents_claim.clone(),
            agents_worker: cli.auth.oidc_agents_worker_claim.clone(),
            agents_admin: cli.auth.oidc_agents_admin_claim.clone(),
            subject: cli.auth.oidc_subject_claim.clone(),
        },
    )?;
    // Retention windows are validated at startup against the ADR-0019 floor
    // (with the ingest lag resolved below, see resolve_ingest_lag); a window
    // below the floor fails startup here rather than being silently clamped.
    // The GC knobs (ADR-0050 section 4, EC4) resolved from the `--gc-*` flags,
    // each defaulting to its compiled-in value when unset (byte-identical to a
    // process that predates the flags). This is the single resolution point:
    // the SAME values feed the `sys/gc` validation below AND the real compactor
    // and query engine `start` builds, so a flag that satisfies validation is
    // the flag that is actually enforced. Without these flags there was no way
    // to bring maintain/query into line after a `ravel-cli gc-config set`, so
    // any set to non-default values permanently bricked those modes; these are
    // the documented remediation (docs/guides/operations.md).
    let gc_runtime = cli
        .resolve_gc_runtime(performance.query_deadline)
        .context("failed to parse the --gc-* GC-config flags")?;
    // Before the compactor config, whose part memory target gives up the
    // count-index builders' budget only when the build stays on.
    ravel_server::count_index_build::gate(
        &mut cli,
        control.as_ref(),
        deployment_key.as_deref(),
        &startup_retry,
    )
    .await;
    let mut compactor = cli.resolve_compactor_config(&gc_runtime, &performance)?;
    // Held until `serve` returns, and by the maintenance loop, which recovers it
    // before each pass: the default scratch directory's owner lock is what
    // keeps another process's startup sweep from removing it. A process that
    // does not run the maintenance loop resolves no directory, so this
    // creates and sweeps nothing there.
    let default_scratch = ravel_server::maintain_scratch::establish_startup_scratch(
        &cli,
        &mut compactor,
        &std::env::temp_dir(),
        &ravel_server::maintain_scratch::ScratchHost::system(),
    )?;
    let claim_lease_duration = compactor.claim_lease_duration;
    // ADR-1029 decision 3: a lease shorter than twice the time to encode and
    // PUT the largest L1 part at a conservative rate can expire, and be
    // stolen, before a run still encoding its largest part reaches its own
    // next renewal checkpoint. The largest part is the larger of the shared
    // stored-size cap and the RLOG cap that follows the derived memory target.
    // Logged, not refused: a deployment with deliberately small parts and a
    // short lease is a valid shape.
    if compactor.claim_lease_below_warn_threshold() {
        tracing::warn!(
            claim_lease_secs = claim_lease_duration.as_secs(),
            largest_stored_target_bytes = compactor.largest_stored_target_bytes(),
            "maintenance: --maintain-claim-lease is below ADR-1029 decision 3's startup \
             threshold (2x the estimated encode+PUT time for the largest L1 part); a claim \
             can expire while its run is still encoding its largest part, raise the lease if \
             ravel_maintain_claims_lost_total climbs"
        );
    }
    // Resolved here so the retention floor below is validated against the
    // catalog window the flag sets; see `ravel_server::resolve_ingest_lag`.
    let max_ingest_lag = cli
        .parse_max_ingest_lag()
        .context("failed to parse --max-ingest-lag")?;
    let ingest_lag =
        ravel_server::resolve_ingest_lag(max_ingest_lag).context("invalid --max-ingest-lag")?;
    let catalog_max_ingest_lag_ns = ingest_lag.catalog_window_ns;
    let retention_policy = cli
        .parse_retention_policy()
        .context("failed to parse retention flags")?;
    let retention =
        RetentionConfig::from_policy(retention_policy, &compactor, catalog_max_ingest_lag_ns)
            .map_err(|e| anyhow::anyhow!("invalid retention configuration: {e}"))?;

    // Validate this mode against the `sys/gc` the startup store checks read
    // (ADR-0050 section 4, EC4). Only a present object this mode really
    // violates refuses here. The Flight SQL ceiling is sourced and validated
    // in `ravel_server::start` (it is `flight-sql`-feature-gated).
    if cli.runs_maintenance() {
        ravel_server::gc_config::validate_maintain(&gc, &compactor).map_err(|e| {
            anyhow::anyhow!("maintain GC-config validation failed against sys/gc: {e}")
        })?;
    }
    if matches!(cli.mode, Mode::All | Mode::Query) {
        ravel_server::gc_config::validate_query(&gc, gc_runtime.query_deadline).map_err(|e| {
            anyhow::anyhow!("query GC-config validation failed against sys/gc: {e}")
        })?;
        // `build_catalog` overrides no HEAD cache TTL, so the base config's
        // value is the one the query catalog runs on.
        ravel_server::gc_config::validate_query_head_cache_ttl(
            &gc,
            &ravel_server::query::server_catalog_config_base(),
        )
        .map_err(|e| anyhow::anyhow!("query GC-config validation failed against sys/gc: {e}"))?;
    }

    let alert_sinks = cli
        .parse_alert_sinks()
        .context("failed to parse alert sink flags")?;
    // Admission limits (ADR-0051 section 3): --limits-file is parsed and
    // validated at startup regardless of mode, so an unparseable file, an
    // unknown key, or a nonsensical limit fails startup rather than silently
    // keeping the shipped defaults. `ravel_server::start` builds one
    // `AdmissionController` from this and threads it into every ingest path.
    let limits = cli
        .parse_limits_file()
        .context("failed to parse --limits-file")?;
    tracing::info!(
        tenant_overrides = limits.tenants.len(),
        max_active_series = ?limits.defaults.max_active_series,
        max_active_streams = ?limits.defaults.max_active_streams,
        max_bytes_scanned = ?limits.query_defaults.max_bytes_scanned,
        "admission limits resolved from {}",
        cli.limits.limits_file
            .as_deref()
            .map_or_else(|| "shipped defaults".to_string(), |p| p.display().to_string())
    );
    // ADR-0061 decision 1: per-tenant query bytes-scanned overrides are parsed
    // and validated from the same file, but the process-wide `QueryEngine`
    // holds a single `EngineConfig` and is not tenant-parameterized, so it
    // enforces the resolved default budget for every tenant. Warn (not silently
    // ignore, per this repo's "looks configured, is actually inert" rule) when
    // a tenant's override differs from the default it will actually run under,
    // naming each affected tenant. Enforcing a per-tenant query byte budget
    // needs a tenant-aware `EngineConfig` lookup inside `ravel-query`, out of
    // scope for the server-side config wiring.
    let ineffective_query_overrides: Vec<&str> = limits
        .query_tenants
        .iter()
        .filter(|(_, q)| q.max_bytes_scanned != limits.query_defaults.max_bytes_scanned)
        .map(|(tenant, _)| tenant.as_str())
        .collect();
    if !ineffective_query_overrides.is_empty() {
        tracing::warn!(
            tenants = ?ineffective_query_overrides,
            default_budget = ?limits.query_defaults.max_bytes_scanned,
            "per-tenant [tenants.<id>] max_bytes_scanned overrides are parsed but not yet \
             enforced per tenant: the query engine applies one process-wide budget (the \
             [defaults] value) to every tenant. These tenants will run under the default \
             budget, not their override. Set the intended budget in [defaults] until \
             tenant-aware query budgets land."
        );
    }
    // Per-tenant POSTINGS indexed-field configuration (ADR-0049 decision 3). An empty or duplicate field name fails startup here rather
    // than silently indexing the wrong set. `ravel_server::start` hands this to
    // the log ingest router, the one production call site that reads it.
    let indexed_fields = ravel_server::postings_config::IndexedFieldConfig::from_policy(
        cli.parse_indexed_field_policy()?,
    )
    .context("failed to parse --indexed-field / --indexed-field-tenant")?;
    tracing::info!(
        default_fields = ?indexed_fields.default_fields(),
        "POSTINGS indexed-field defaults resolved"
    );
    // Per-tenant declared typed attribute columns for the logs SQL table
    // (ADR-0090 decision 1). Validated here by the gate for new operator input
    // (ravel_catalog::validate_typed_attr_columns), so an empty key, a
    // duplicate, a conflicting type, a collision with a fixed logs column, or a
    // key starting with the reserved `__ravel_` prefix fails startup rather
    // than silently declaring a schema the operator did not ask for.
    // `ravel_server::start` wraps this in the cache-aside overlay that
    // resolves each query's declaration.
    let typed_attr_columns = ravel_server::typed_attr_config::TypedAttrColumnConfig::from_policy(
        cli.parse_typed_attr_column_policy()?,
    )
    .context("failed to parse --typed-attr-column / --typed-attr-column-tenant")?;
    if !alert_rules.is_empty() && alert_sinks.is_empty() {
        tracing::info!(
            "alert rules are configured but no sink is: transitions will be written as durable \
             Signal::Alerts records and nothing will be notified"
        );
    }
    // the alert evaluator only spawns in the modes that build a query
    // engine (Mode::All and Mode::Query; see `ravel_server::start`), because a
    // rule is a query. In any other mode a rules file is still parsed and
    // validated above, but no evaluator ever runs it, so the whole alerting
    // feature silently does nothing. Warn loudly, naming the mode. This is
    // warn! rather than the info! above because that path only means "no
    // notification channel" (records are still written), whereas this means the
    // rules are never evaluated at all.
    if rules_ignored_by_mode(cli.mode, !alert_rules.is_empty()) {
        tracing::warn!(
            mode = ?cli.mode,
            rule_count = alert_rules.values().map(Vec::len).sum::<usize>(),
            "alert rules are configured but --mode {:?} does not run the alert evaluator (only \
             --mode all and --mode query do): these rules will not be evaluated and no alert will \
             ever fire. Run this process in --mode all or --mode query to evaluate them.",
            cli.mode
        );
    }

    // `cli.validate()` above refused startup unless --mtls-listener and
    // --mtls-enabled are set together, and `build_auth_resolver_with_principals` fills
    // `mtls_resolver` from that same --mtls-enabled flag, so this zip is
    // Some exactly when both were configured, and never partially.
    let mtls_listener = cli
        .auth
        .mtls_listener
        .zip(resolver_bundle.mtls_resolver)
        .map(|(addr, resolver)| ravel_server::MtlsListenerConfig { addr, resolver });

    let flush_cadence = cli
        .resolve_flush_cadence()
        .context("failed to resolve flush-cadence flags")?;
    let flush_concurrency = cli.resolve_flush_concurrency();

    // The per-query S3 request budget (ADR-1306 decisions 3 and 5), resolved
    // with the seal margin of the catalog this process folds and resolves
    // with, so the span the budget covers is the span this catalog's fold
    // really leaves unsealed. Logged with that span in seconds: an explicit
    // --max-s3-requests is used verbatim, and this is the only place that
    // tells the operator which span their value is measured against.
    let seal_margin = ravel_server::query::server_seal_margin();
    let max_s3_requests = cli
        .resolve_max_s3_requests_with(seal_margin)
        .context("failed to resolve --max-s3-requests")?;
    ravel_server::log_resolved_request_budget(
        max_s3_requests,
        seal_margin,
        cli.limits.max_s3_requests.is_some(),
    );

    let config = ServerConfig {
        mode: cli.mode,
        listen_http: cli.listeners.listen_http,
        listen_grpc: cli.listeners.listen_grpc,
        shard_count: cli.shards,
        max_inflight_flushes: flush_concurrency.max_inflight_flushes,
        max_inflight_flushes_per_tenant: cli.ingest_flush.max_inflight_flushes_per_tenant,
        flush_object_backstop_multiple: cli.ingest_flush.flush_object_backstop_multiple,
        max_queued_flushes: flush_concurrency.max_queued_flushes,
        adaptive_flush_delay: cli.ingest_flush.adaptive_flush_delay,
        max_flush_delay: flush_cadence.max_flush_delay,
        max_flush_delay_idle: flush_cadence.max_flush_delay_idle,
        min_flush_bytes: flush_cadence.min_flush_bytes,
        // Not part of the ADR-0076 cadence trio `resolve_flush_cadence`
        // reconciles: the floor moves on its own. `cli.validate()` already
        // refused a floor at or above the resolved `min_flush_bytes`, before
        // the store was built.
        idle_flush_byte_floor: cli
            .resolve_idle_flush_byte_floor()
            .context("failed to resolve --idle-flush-byte-floor")?,
        emit_declared_stat_aggregates: cli.emit_declared_stat_aggregates,
        tenant_resolver: resolver_bundle.resolver,
        mtls_listener,
        fold_tenants,
        fold: cli.fold_task_config(),
        maintain: MaintenanceTaskConfig {
            enabled: cli.runs_maintenance(),
            interval: Duration::from_secs(cli.maintain_interval_secs),
            shard_count: cli.shards,
            compactor,
            retention,
            default_scratch: default_scratch.clone(),
            unit_concurrency: cli.maintain_unit_concurrency,
            stalled_after_intervals: cli.maintain_stalled_after_intervals,
            heartbeat_interval: ravel_maintain::worker_set::DEFAULT_HEARTBEAT_INTERVAL,
            worker_record_keys: cli.parse_maintain_record_keys()?,
            advertised_address: cli.parse_advertise_address()?,
            compat: ravel_server::compat_maintain::CompatMaintainConfig {
                background_migrate: cli
                    .background_migrate
                    .then_some(ravel_server::compat_maintain::BACKGROUND_MIGRATE_BUDGET),
                ..Default::default()
            },
            clock: Default::default(),
        },
        alerting: AlertEvalConfig {
            enabled: !alert_rules.is_empty(),
            interval: Duration::from_secs(cli.alerting.alert_eval_interval_secs),
            rules: Arc::new(alert_rules),
            sinks: Arc::new(alert_sinks),
            query_deadline: DEFAULT_QUERY_DEADLINE,
            sink_timeout: DEFAULT_SINK_TIMEOUT,
            sql_lookback: cli.parse_alert_sql_lookback()?,
        },
        oidc_refresh: resolver_bundle.oidc_refresh,
        otap,
        otap_max_decoded_batch_bytes,
        limits,
        metrics_tenant_labels: cli.limits.metrics_tenant_labels,
        deployment_key,
        gc,
        query_deadline: gc_runtime.query_deadline,
        store_probe_interval: cli
            .parse_store_probe_interval()
            .context("failed to parse --store-probe-interval")?,
        admission_reconcile_interval: cli
            .parse_admission_reconcile_interval()
            .context("failed to parse --admission-reconcile-interval")?,
        query_concurrency_limit: cli
            .parse_query_concurrency_limit()
            .context("failed to parse --max-concurrent-queries")?,
        max_s3_requests,
        query_budgets: {
            #[cfg_attr(not(feature = "sql"), allow(unused_mut))]
            let mut budgets = cli
                .query_budgets(&performance)
                .context("failed to resolve the query budgets and logs fetch policy")?;
            #[cfg(feature = "sql")]
            {
                budgets.sql_spill.nofile_soft = nofile.soft_or_max();
            }
            budgets
        },
        scrub_period: cli
            .parse_scrub_period()
            .context("failed to parse --scrub-period")?,
        indexed_fields,
        typed_attr_columns,
        parquet_profiles,
        disable_cache: cli.cache.disable_cache,
        cache_max_bytes: performance.cache_max_bytes,
        catalog_cache_max_bytes: performance.catalog_cache_max_bytes,
        process_memory_budget_bytes: performance.memory_remainder_bytes,
        process_memory_budget_is_fallback: performance.sources.memory_budget_bytes
            == ravel_server::config::PERF_SOURCE_FALLBACK,
        cache_dir: cli.cache.cache_dir.clone(),
        catalog_resolve_concurrency: Some(performance.catalog_resolve_concurrency),
        cpu_gate_permits,
        ingest_hold,
        ingest_concurrency_limit: cli
            .parse_ingest_concurrency_limit()
            .context("failed to parse --max-inflight-ingest-requests")?,
        max_pending_strict_acks: ravel_server::config::check_max_pending_strict_acks(
            cli.ingest_flush.max_pending_strict_acks,
        )?,
        ingest_buffer_budget_limit: cli
            .parse_ingest_buffer_budget()
            .context("failed to parse --max-ingest-buffer-bytes")?,
        idle_tenant_state_ttl: cli
            .parse_idle_tenant_state_ttl()
            .context("failed to parse --idle-tenant-state-ttl")?,
        distrib: cli
            .parse_distrib_settings()
            .context("failed to resolve --distributed-query settings")?,
        remote_clusters,
        audit_pipeline: cli
            .resolve_audit_pipeline_config()
            .context("failed to resolve --audit-mode/--audit-max-batch/--audit-max-age")?,
        audit_text,
        shutdown_timeout: cli
            .parse_shutdown_timeout()
            .context("failed to parse --shutdown-timeout")?,
        drain_settle_interval: ravel_server::DEFAULT_DRAIN_SETTLE_INTERVAL,
        max_ingest_lag,
        strict_flush_policy: cli.ingest_flush.strict_flush_policy,
        default_ingest_mode: cli.process_ingest_mode(),
    };

    // The runtime heartbeat (ADR-1702 decision 9) exists in every mode, so
    // `/metrics` renders its age whether or not --listen-health is set. It is
    // stamped when constructed and its task ticks on this (the main) runtime.
    // The --listen-health listener (decision 8) reads the same heartbeat and
    // binds before `start` so the kubelet can probe liveness during a long
    // startup; its `/readyz` stays 503 until the readiness handle is attached
    // below.
    let heartbeat =
        ravel_server::health_listener::Heartbeat::new(Arc::new(ravel_ingest::SystemClock));
    let heartbeat_task = heartbeat.spawn();
    let health_listener = match cli.listeners.listen_health {
        Some(addr) => {
            let listener =
                ravel_server::health_listener::HealthListener::bind(addr, heartbeat.clone())?;
            tracing::info!(health = %listener.local_addr(), "health listener bound");
            Some(listener)
        }
        None => None,
    };

    // The SIGTERM and SIGINT handlers are installed after the startup store
    // checks and before `start`. A signal during the startup store checks
    // still takes its default action (or is discarded when the server is
    // PID 1, issue #4438). A signal during `start`, or between readiness and
    // the await below, is held by the installed handler until `start` returns,
    // then drained (an `Err` from `start` ends `main` with that error instead).
    // Only the ipcrypt startup marker read inside `start` is bounded by
    // `startup_retry`; its other store calls are bounded only by the store
    // client's own timeouts, so against a stalling store the hold can outlast
    // an orchestrator's grace period and end in SIGKILL.
    let mut shutdown_listener = ShutdownListener::install();

    let running = ravel_server::start_with_heartbeat_and_ipcrypt(
        config,
        store,
        store_background,
        store_metrics,
        cache,
        heartbeat,
        ipcrypt_policy,
        cli.logs_direct_decode(),
        cli.listeners.admin_listener,
        startup_retry,
    )
    .await?;
    ravel_server::memory_gate::start_sampler(&memory_gate, running.process_memory_budget())
        .context("failed to start the memory gate sampler thread")?;
    tracing::info!(http = %running.http_addr, grpc = ?running.grpc_addr, "ravel-server listening");
    if let Some(listener) = &health_listener {
        listener.attach_readiness(running.readiness());
    }

    // Test seam (issue #4493): hold the process in the window between
    // readiness reporting 200 and the shutdown await, so a test can deliver a
    // signal inside that window and prove the handler installed before `start`
    // buffers it. The block is compiled only with debug assertions, which the
    // release profile leaves off.
    #[cfg(debug_assertions)]
    if let Some(ms) = std::env::var("RAVEL_SHUTDOWN_WINDOW_TEST_SLEEP_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
    {
        tracing::info!(
            sleep_ms = ms,
            "test seam: holding the shutdown window open after readiness"
        );
        tokio::time::sleep(Duration::from_millis(ms)).await;
    }

    shutdown_listener.recv().await;
    ravel_invariant::inv_reachable!(
        "server: a shutdown signal started a graceful drain",
        serde_json::json!({})
    );
    tracing::info!("shutdown signal received, draining");
    // A drain that overran `--shutdown-timeout`, a listener error, or a failed
    // query-audit drain each return `Err`: log it at error level and propagate
    // so the process exits non-zero, rather than falling through to the
    // "shutdown complete" line and a clean exit it did not earn.
    *shutdown_started = Some(Instant::now());
    if let Err(err) = running.shutdown().await {
        ravel_invariant::inv_reachable!(
            "server: a graceful drain did not complete cleanly",
            serde_json::json!({ "error": err.to_string() })
        );
        tracing::error!(error = %err, "graceful shutdown did not complete cleanly");
        return Err(err);
    }
    heartbeat_task.abort();
    // Stopped after the drain so its `/readyz` reports 503 throughout it.
    if let Some(listener) = health_listener {
        tokio::task::spawn_blocking(move || listener.shutdown())
            .await
            .context("health listener shutdown task failed")??;
    }
    tracing::info!("shutdown complete");
    Ok(())
}

/// Enables jemalloc's background purge thread unless `_RJEM_MALLOC_CONF`
/// sets it, and stamps the read-back state beside the memory defaults
/// (issue #2633). Runs before any listener binds.
fn configure_allocator() -> ravel_server::mem_stats::BackgroundThread {
    let malloc_conf = std::env::var(ravel_server::mem_stats::MALLOC_CONF_ENV).ok();
    let state = ravel_server::mem_stats::configure_background_thread(malloc_conf.as_deref());
    state.emit();
    state
}

/// Whether a loaded rules file will never be evaluated because the process mode
/// does not run the alert evaluator. The evaluator spawns only in the
/// modes that build a query engine ([`Mode::All`] and [`Mode::Query`]; see
/// `ravel_server::start`). Factored out of `main` so the gate that drives the
/// startup warning is unit-testable without standing up a whole process.
fn rules_ignored_by_mode(mode: Mode, has_rules: bool) -> bool {
    has_rules && !matches!(mode, Mode::All | Mode::Query)
}

/// A shutdown-signal listener. On unix its OS handlers are installed when it is
/// built, not when it is first awaited, so a SIGTERM or SIGINT arriving
/// between the build and the drain await is delivered on that await (tokio
/// buffers one pending signal per stream) rather than taking the signal's
/// default action (issue #4493). On other targets [`recv`](Self::recv)
/// awaits `tokio::signal::ctrl_c` on its first poll.
struct ShutdownListener {
    /// `None` when the SIGTERM handler failed to install; that branch then never
    /// resolves [`recv`](Self::recv).
    #[cfg(unix)]
    sigterm: Option<tokio::signal::unix::Signal>,
    /// `None` when the SIGINT handler failed to install; that branch then
    /// resolves [`recv`](Self::recv) at once and the drain starts.
    #[cfg(unix)]
    sigint: Option<tokio::signal::unix::Signal>,
}

impl ShutdownListener {
    /// Install the handlers. On unix these are SIGTERM and SIGINT (SIGINT is
    /// the signal `tokio::signal::ctrl_c` listens for). A handler that fails
    /// to install is kept as `None`.
    fn install() -> Self {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            ShutdownListener {
                sigterm: signal(SignalKind::terminate()).ok(),
                sigint: signal(SignalKind::interrupt()).ok(),
            }
        }
        #[cfg(not(unix))]
        {
            ShutdownListener {}
        }
    }

    /// Resolve when either signal fires. A failed SIGTERM install never
    /// resolves; a failed SIGINT install resolves at once.
    async fn recv(&mut self) {
        #[cfg(unix)]
        {
            let sigterm = &mut self.sigterm;
            let sigint = &mut self.sigint;
            let terminate = async {
                match sigterm {
                    Some(sig) => {
                        sig.recv().await;
                    }
                    None => std::future::pending::<()>().await,
                }
            };
            let interrupt = async {
                if let Some(sig) = sigint {
                    sig.recv().await;
                }
            };
            tokio::select! {
                _ = terminate => {},
                _ = interrupt => {},
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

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

        let _jemalloc = JEMALLOC_STATE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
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

    /// Serialises the tests that read or change process-global jemalloc
    /// state, which `cargo test` otherwise runs on concurrent threads.
    #[cfg(not(target_env = "msvc"))]
    static JEMALLOC_STATE: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// Every initialised arena's `(dirty_decay_ms, muzzy_decay_ms)`, by index.
    #[cfg(not(target_env = "msvc"))]
    fn arena_decays() -> Vec<(u32, isize, isize)> {
        use tikv_jemalloc_ctl::{Access, AsName, arenas};

        let narenas = arenas::narenas::read().expect("arenas.narenas read must succeed");
        (0..narenas)
            .filter_map(|index| {
                let dirty = format!("arena.{index}.dirty_decay_ms\0");
                let muzzy = format!("arena.{index}.muzzy_decay_ms\0");
                let dirty: isize = dirty.as_str().name().read().ok()?;
                let muzzy: isize = muzzy.as_str().name().read().ok()?;
                Some((index, dirty, muzzy))
            })
            .collect()
    }

    /// Writes each arena's `(dirty_decay_ms, muzzy_decay_ms)`.
    #[cfg(not(target_env = "msvc"))]
    fn set_arena_decays(decays: &[(u32, isize, isize)]) {
        use tikv_jemalloc_ctl::{Access, AsName};

        for (index, dirty, muzzy) in decays {
            for (kind, value) in [("dirty", dirty), ("muzzy", muzzy)] {
                let key = format!("arena.{index}.{kind}_decay_ms\0");
                key.as_str()
                    .name()
                    .write(*value)
                    .expect("decay write must succeed on an initialised arena");
            }
        }
    }

    /// ADR-2633 section 2: the forced purge returns freed pages to the
    /// operating system and leaves every arena's decay settings as it found
    /// them. Allocated in 1 MiB pieces, below jemalloc's 8 MiB oversize
    /// threshold, so the freed pages sit in ordinary arenas instead of the
    /// huge arena, which purges on free by itself. Dirty decay is pinned to
    /// -1 so no freed page leaves before the purge, and muzzy decay to a
    /// nonzero value so the muzzy set-and-restore runs.
    #[cfg(not(target_env = "msvc"))]
    #[test]
    fn memory_gate_purge_returns_freed_pages_and_restores_decay() {
        const MIB: usize = 1 << 20;
        const FREED_MIB: usize = 256;

        let _jemalloc = JEMALLOC_STATE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let original = arena_decays();
        assert!(!original.is_empty(), "arena 0 is always initialised");
        let pinned: Vec<_> = original
            .iter()
            .map(|(index, _, _)| (*index, -1, 7_000))
            .collect();
        set_arena_decays(&pinned);
        let before_purge_decays = arena_decays();
        assert!(
            before_purge_decays
                .iter()
                .all(|(_, dirty, muzzy)| (*dirty, *muzzy) == (-1, 7_000))
        );

        let pieces: Vec<Vec<u8>> = (0..FREED_MIB).map(|_| vec![7u8; MIB]).collect();
        std::hint::black_box(&pieces);
        drop(pieces);

        let before = ravel_server::mem_stats::read_resident().expect("resident read");
        let started = std::time::Instant::now();
        let report = ravel_server::mem_stats::purge_arenas();
        let elapsed = started.elapsed();
        let after = ravel_server::mem_stats::read_resident().expect("resident read");
        let after_purge_decays = arena_decays();
        set_arena_decays(&original);
        eprintln!("memory gate purge: {elapsed:?}, resident {before} -> {after}, {report:?}");

        assert!(report.arenas_purged >= 1, "{report:?}");
        assert_eq!(report.restore_failures, 0, "{report:?}");
        let fell = before.saturating_sub(after);
        assert!(
            fell >= 200 * MIB as u64,
            "resident fell by {fell} bytes ({before} -> {after}) across the purge of {FREED_MIB} \
             MiB of freed pages; at least 200 MiB must return"
        );
        for (index, dirty, muzzy) in &before_purge_decays {
            let restored = after_purge_decays
                .iter()
                .find(|(i, _, _)| i == index)
                .expect("an initialised arena stays initialised");
            assert_eq!(
                (restored.1, restored.2),
                (*dirty, *muzzy),
                "arena {index}'s (dirty_decay_ms, muzzy_decay_ms) after the purge"
            );
        }
    }

    /// A `tracing` writer appending every emitted byte to a shared buffer.
    #[cfg(all(not(target_env = "msvc"), target_os = "linux"))]
    #[derive(Clone)]
    struct CapturedLog(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    #[cfg(all(not(target_env = "msvc"), target_os = "linux"))]
    impl std::io::Write for CapturedLog {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .expect("log buffer lock")
                .extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Issue #2633: the startup step this binary's `main` runs leaves
    /// jemalloc's background purge thread enabled in the process that links
    /// jemalloc as its global allocator, and the startup stamp names the
    /// read-back state. Linux-only: macOS jemalloc has no background-thread
    /// support (#2966), and there `configure_allocator` stamps
    /// `"unavailable"` instead.
    #[cfg(all(not(target_env = "msvc"), target_os = "linux"))]
    #[test]
    fn startup_enables_and_stamps_the_allocator_background_thread() {
        use tikv_jemalloc_ctl::background_thread;

        let _jemalloc = JEMALLOC_STATE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        assert!(
            std::env::var_os(ravel_server::mem_stats::MALLOC_CONF_ENV).is_none(),
            "this test asserts the default path; unset _RJEM_MALLOC_CONF to run it"
        );
        let buffer = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let writer = CapturedLog(buffer.clone());
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_max_level(tracing::Level::INFO)
            .with_ansi(false)
            .finish();
        let state = tracing::subscriber::with_default(subscriber, configure_allocator);

        assert!(
            background_thread::read().expect("background_thread read must succeed"),
            "the startup step must leave jemalloc's background thread enabled"
        );
        assert!(state.enabled);
        assert_eq!(state.source, "server");
        let logged = String::from_utf8(buffer.lock().expect("log buffer lock").clone())
            .expect("log bytes are utf-8");
        assert_eq!(
            logged.matches("allocator_background_thread=true").count(),
            1,
            "the startup stamp must name the read-back state once, got: {logged:?}"
        );
        assert!(logged.contains("source=\"server\""), "got: {logged:?}");
    }

    /// `main` runs the allocator step exactly once, before any listener
    /// binds: it sits beside the performance stamps, which precede `start`.
    #[test]
    fn main_runs_the_allocator_step_once_before_start() {
        const SRC: &str = include_str!("main.rs");
        let call = concat!("\n    configure_", "allocator();\n");
        assert_eq!(SRC.matches(call).count(), 1);
        let call_at = SRC.find(call).expect("call present");
        let start_at = SRC
            .find(concat!(
                "ravel_server::",
                "start_with_heartbeat_and_ipcrypt("
            ))
            .expect("main starts the server");
        assert!(
            call_at < start_at,
            "the allocator step must run before start"
        );
    }

    /// Issue #4493: `main` installs the shutdown-signal handler after the
    /// startup store checks return and before it starts the server, so a
    /// SIGTERM delivered the instant `/readyz` turns 200 is buffered and
    /// drained rather than killing the process; and it awaits the listener
    /// where the drain begins, after `start`. Asserted over the source, like
    /// the tests above: `main` cannot be called from a test. Needles built with
    /// `concat!` so this test's own source cannot match itself.
    #[test]
    fn main_installs_the_shutdown_listener_after_startup_checks_and_before_start() {
        const SRC: &str = include_str!("main.rs");
        let main_src = &SRC[..SRC.find("\n#[cfg(test)]").expect("test module present")];
        let install = concat!("ShutdownListener::", "install()");
        assert_eq!(main_src.matches(install).count(), 1);
        let install_at = main_src.find(install).expect("install present");
        let checks_at = main_src
            .find(concat!("startup_retry::run_startup_", "store_checks("))
            .expect("main runs the startup store checks");
        let start_at = main_src
            .find(concat!(
                "ravel_server::",
                "start_with_heartbeat_and_ipcrypt("
            ))
            .expect("main starts the server");
        assert!(
            checks_at < install_at && install_at < start_at,
            "the shutdown listener is installed after the startup store checks and before start"
        );
        let recv_at = main_src
            .find(concat!("shutdown_listener.", "recv().await"))
            .expect("main awaits the shutdown listener");
        assert!(start_at < recv_at, "the drain await runs after start");
    }

    /// Issue #4325: `main` makes its startup store checks through the one
    /// function `startup_store_retry_e2e` drives, and calls none of the
    /// checks directly, so no site can lose its retry in `main` alone.
    /// Needles built with `concat!` so this test's own source cannot match
    /// itself.
    #[test]
    fn main_runs_its_startup_store_checks_through_one_function() {
        const SRC: &str = include_str!("main.rs");
        let main_src = &SRC[..SRC.find("\n#[cfg(test)]").expect("test module present")];
        let combined = concat!("startup_retry::run_startup_", "store_checks(");
        assert_eq!(main_src.matches(combined).count(), 1);
        let start_at = main_src
            .find(concat!(
                "ravel_server::",
                "start_with_heartbeat_and_ipcrypt("
            ))
            .expect("main starts the server");
        assert!(main_src.find(combined).expect("call present") < start_at);
        // The checks and `start` both get the one policy built from
        // --startup-store-deadline, not a policy with retry off.
        assert_eq!(
            main_src
                .matches(concat!("StartupRetry::", "disabled"))
                .count(),
            0
        );
        let policy = concat!(
            "let startup_retry = ravel_server::startup_retry::StartupRetry::",
            "new(\n        Arc::new(ravel_server::startup_retry::TokioStartupClock::",
            "starting_now()),\n        cli.startup_checks.startup_store_",
            "deadline,\n"
        );
        assert_eq!(main_src.matches(policy).count(), 1);
        assert_eq!(main_src.matches("let startup_retry").count(), 1);
        assert_eq!(
            main_src
                .matches(format!("{combined}\n        &startup_retry,\n").as_str())
                .count(),
            1
        );
        let start_args = &main_src[start_at..];
        let start_args = &start_args[..start_args.find("\n    )").expect("start call closes")];
        assert!(
            start_args.ends_with(concat!("\n        startup_", "retry,")),
            "{start_args}"
        );
        for direct in [
            concat!("qualification::", "enforce("),
            concat!("startup_retry::enforce_", "qualification("),
            concat!("bucket_protection::enforce_", "at_startup_on("),
            concat!("tenancy::resolve_", "and_pin("),
            concat!("startup_retry::resolve_", "tenancy("),
            concat!("install_tenant_", "hash_scheme("),
            concat!("tenant_kms::configure_", "tenant_kms("),
            concat!("startup_retry::configure_", "tenant_kms("),
            concat!("provisioning::validate_", "static_provisioning("),
            concat!("startup_retry::validate_", "static_provisioning("),
            concat!("gc_config::", "bootstrap("),
            concat!("gc_config::bootstrap_", "at_startup("),
            concat!("compat_gate::", "enforce("),
            concat!("startup_retry::enforce_", "retired_reader_gate("),
        ] {
            assert_eq!(main_src.matches(direct).count(), 0, "{direct}");
        }
    }

    /// `main` stamps the memory gate once before any listener binds, and
    /// starts its sampler once, on the running server's own budget.
    #[test]
    fn main_stamps_the_memory_gate_before_start_and_samples_after() {
        const SRC: &str = include_str!("main.rs");
        let stamp = concat!("\n    memory_gate", ".emit();\n");
        let sampler = concat!(
            "ravel_server::memory_gate::start_",
            "sampler(&memory_gate, running.process_memory_budget())"
        );
        assert_eq!(SRC.matches(stamp).count(), 1);
        assert_eq!(SRC.matches(sampler).count(), 1);
        let start_at = SRC
            .find(concat!(
                "ravel_server::",
                "start_with_heartbeat_and_ipcrypt("
            ))
            .expect("main starts the server");
        assert!(SRC.find(stamp).expect("stamp present") < start_at);
        assert!(SRC.find(sampler).expect("sampler start present") > start_at);
    }

    /// ADR-1733 decision 2 reachability: the one production `ServerConfig`
    /// (the literal above, which `start` hands to `query::build_catalog`) must
    /// take the catalog resolve ceiling from the RESOLVED performance
    /// defaults, not from the raw flag. The two differ exactly where it
    /// matters: unset, the raw flag is `None`, which leaves
    /// `CatalogConfig`'s compiled-in per-prefix constant as the process
    /// ceiling and is the behaviour this ADR replaces.
    ///
    /// Asserted over this file's own source. The value is assembled inside
    /// `main`'s single 90-line struct literal, which cannot be called from a
    /// test, and the field's type (`Option<usize>`) accepts the reverted
    /// spelling just as well, so no type or runtime check can tell the two
    /// apart. What the claim is about is which expression that field is
    /// assigned, and that is exact. The needles are assembled with `concat!`
    /// so this test's own source cannot match itself.
    #[test]
    fn server_config_takes_the_resolved_catalog_resolve_ceiling() {
        const SRC: &str = include_str!("main.rs");
        let resolved = concat!(
            "catalog_resolve_concurrency: ",
            "Some(performance.catalog_resolve_concurrency),"
        );
        let raw_flag = concat!(
            "catalog_resolve_concurrency: ",
            "cli.catalog_resolve_concurrency"
        );
        assert_eq!(
            SRC.matches(resolved).count(),
            1,
            "the ServerConfig literal must assign the resolved ceiling exactly once"
        );
        assert_eq!(
            SRC.matches(raw_flag).count(),
            0,
            "the raw --catalog-resolve-concurrency flag must not reach ServerConfig: unset it \
             is None, which leaves the catalog's own per-prefix constant as the process ceiling"
        );
    }

    /// ADR-3130 decision 1: the maintain-worker record keys reach `ServerConfig`
    /// from `--maintain-key-file` and nowhere else. `maintain_worker_registry_auth_e2e`
    /// runs `parse_maintain_record_keys` into `start`; this pins that `main`'s
    /// literal is the same call, since the field's type accepts `None` or any
    /// other key source equally. Needles built with `concat!` so this test's
    /// own source cannot match itself.
    #[test]
    fn server_config_takes_the_maintain_record_keys_from_the_maintain_key_file() {
        const SRC: &str = include_str!("main.rs");
        let assigned = concat!("worker_record_", "keys: cli.parse_maintain_record_keys()?,");
        assert_eq!(SRC.matches(assigned).count(), 1);
        assert_eq!(SRC.matches(concat!("worker_record_", "keys:")).count(), 1);
    }

    /// The maintenance loop runs wherever `Cli::runs_maintenance` says
    /// (`maintain`, and `all` unless `--disable-maintenance`), and so does the
    /// maintain `sys/gc` validation beside it:
    /// `main`'s `enabled` is that call, and no maintain-only gate on the mode
    /// is left in `main`. `runs_maintenance_follows_the_mode_and_the_disable_flag`
    /// pins the predicate; this pins that `main` reads it. Needles built with
    /// `concat!` so this test's own source cannot match itself.
    ///
    /// Distinguishing: `enabled: matches!(cli.mode, Mode::Maintain)` reads 0
    /// for the first count and 1 for the last.
    #[test]
    fn mode_all_enables_the_maintenance_task_through_runs_maintenance() {
        const SRC: &str = include_str!("main.rs");
        let main_src = &SRC[..SRC.find("\n#[cfg(test)]").expect("test module present")];
        assert_eq!(
            main_src
                .matches(concat!("enabled: cli.", "runs_maintenance(),"))
                .count(),
            1
        );
        assert_eq!(
            main_src
                .matches(concat!("if cli.", "runs_maintenance()"))
                .count(),
            1,
            "the maintain sys/gc validation"
        );
        assert_eq!(
            main_src
                .matches(concat!("matches!(cli.mode, ", "Mode::Maintain)"))
                .count(),
            0
        );
    }

    /// ADR-4233 decision 7: the retired-reader gate runs on this build's
    /// retired set, in every mode, once per start, before tenancy pinning
    /// writes `sys/tenancy` on a fresh store (after it, a fresh store would
    /// read as one with `sys/tenancy` and no `sys/compat`) and before the
    /// server starts. `main` hands `RETIRED_READERS` to the one
    /// `run_startup_store_checks` call, which runs the gate once, after the
    /// bucket-protection gate and before `resolve_tenancy`. Asserted over the
    /// source, like the tests above: `main` cannot be called from a test.
    /// Needles built with `concat!` so this test's own source cannot match
    /// itself.
    #[test]
    fn the_retired_reader_gate_runs_before_the_tenancy_marker_is_written() {
        const SRC: &str = include_str!("main.rs");
        let main_src = &SRC[..SRC.find("\n#[cfg(test)]").expect("test module present")];
        let retired = concat!(
            "retired_readers: ravel_server::compat_gate::",
            "RETIRED_READERS,"
        );
        assert_eq!(main_src.matches(retired).count(), 1);
        assert_eq!(
            main_src
                .matches(concat!("compat_gate::", "RETIRED_READERS"))
                .count(),
            1
        );
        let call = main_src
            .find(concat!("startup_retry::run_startup_", "store_checks("))
            .expect("main runs the startup store checks");
        let call_end = call
            + main_src[call..]
                .find("\n    .await?;")
                .expect("the call is awaited");
        let at = main_src.find(retired).expect("checked above");
        assert!(
            call < at && at < call_end,
            "the retired set is a check input"
        );
        let start = main_src
            .find(concat!(
                "ravel_server::",
                "start_with_heartbeat_and_ipcrypt("
            ))
            .expect("main starts the server");
        assert!(call_end < start);

        const CHECKS: &str = include_str!("startup_retry.rs");
        let body = &CHECKS[CHECKS
            .find(concat!("pub async fn run_startup_", "store_checks("))
            .expect("the checks function")..];
        let body = &body[..body.find("\n}\n").expect("function closes")];
        let gate = concat!("enforce_retired_", "reader_gate(");
        assert_eq!(body.matches(gate).count(), 1);
        let gate_at = body.find(gate).expect("checked above");
        assert!(body[gate_at..].contains(concat!("inputs.retired_", "readers,")));
        let protection = body
            .find(concat!("bucket_protection::enforce_", "at_startup_on("))
            .expect("the bucket-protection gate");
        let tenancy = body
            .find(concat!("resolve_", "tenancy(retry"))
            .expect("tenancy pinning");
        let install = body
            .find(concat!("install_tenant_", "hash_scheme("))
            .expect("the scheme install");
        assert!(protection < gate_at && gate_at < tenancy && tenancy < install);
        // The gate's one call outside its own definition is that one.
        let non_test = &CHECKS[..CHECKS.find("\n#[cfg(test)]").expect("test module")];
        assert_eq!(non_test.matches(gate).count(), 2, "definition and one call");
        assert_eq!(
            non_test
                .matches(concat!("compat_gate::", "enforce("))
                .count(),
            1
        );
    }

    /// `--no-declared-stat-aggregates` reaches `ServerConfig`, which `start`
    /// forwards to the logs pipeline's `IngestConfig`, from the parsed flag
    /// and nowhere else; and the maintain tasks' compactor is the one
    /// `resolve_compactor_config` built, which carries the same flag (startup
    /// changes only its scratch fields, through
    /// `establish_startup_scratch`). The field's type accepts a literal
    /// `true` just as well, so this is asserted over the source, as above. Whitespace is stripped so the
    /// needles survive rustfmt's line breaks.
    #[test]
    fn server_config_takes_the_declared_stat_aggregates_flag() {
        let src: String = include_str!("main.rs")
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        let main_src = &src[..src.find("#[cfg(test)]").expect("test module present")];
        let assigned = concat!(
            "emit_declared_stat_aggregates:",
            "cli.emit_declared_stat_aggregates,"
        );
        assert_eq!(main_src.matches(assigned).count(), 1);
        assert_eq!(
            main_src
                .matches(concat!("emit_declared_", "stat_aggregates:"))
                .count(),
            1
        );
        let resolved = concat!(
            "letmutcompactor=cli.resolve_",
            "compactor_config(&gc_runtime,&performance)?;"
        );
        assert_eq!(main_src.matches(resolved).count(), 1);
        assert_eq!(
            main_src
                .matches(concat!("compactor", ",retention,"))
                .count(),
            1
        );
    }

    /// `--background-migrate` reaches the maintenance config as the background
    /// migrate budget, and nothing else sets that field. Whitespace is
    /// stripped so the needle survives rustfmt's line breaks.
    #[test]
    fn the_background_migrate_flag_reaches_the_compat_maintenance_config() {
        let src: String = include_str!("main.rs")
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        let assigned = concat!(
            "background_",
            "migrate:cli.background_migrate",
            ".then_some(ravel_server::compat_maintain::BACKGROUND_MIGRATE_BUDGET),"
        );
        assert_eq!(src.matches(assigned).count(), 1);
        assert_eq!(src.matches(concat!("background_", "migrate:")).count(), 1);
    }

    /// the modes that build a query engine (and therefore spawn the alert
    /// evaluator) must not warn; the modes that do not, must warn when rules are
    /// present. With no rules there is nothing to warn about in any mode.
    #[test]
    fn only_non_evaluating_modes_warn_about_loaded_rules() {
        // Modes that run the evaluator: never warn, rules or not.
        assert!(!rules_ignored_by_mode(Mode::All, true));
        assert!(!rules_ignored_by_mode(Mode::Query, true));
        assert!(!rules_ignored_by_mode(Mode::All, false));
        assert!(!rules_ignored_by_mode(Mode::Query, false));

        // Modes that do not run the evaluator: warn only when rules are loaded.
        assert!(rules_ignored_by_mode(Mode::Gateway, true));
        assert!(rules_ignored_by_mode(Mode::Maintain, true));
        assert!(!rules_ignored_by_mode(Mode::Gateway, false));
        assert!(!rules_ignored_by_mode(Mode::Maintain, false));
    }
}
