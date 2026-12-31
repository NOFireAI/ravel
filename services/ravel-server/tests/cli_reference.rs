//! Drift check for `docs/reference/ravel-server-flags.md` (ADR-1040 decision
//! 4). The generated table is rendered from `Cli`'s clap definition and
//! compared to the committed file; `RAVEL_UPDATE_CLI_REFERENCE=1` rewrites the
//! file instead of asserting. The defaults manifest,
//! `docs/reference/ravel-server-defaults.tsv` (ADR-5696 decisions 1 and 2),
//! is compared and rewritten the same way.
#![allow(clippy::expect_used)]

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use clap::{Arg, Command, CommandFactory, Parser};
use ravel_server::Cli;
use ravel_server::cli_reference::{
    DefaultValue, DocumentedDefault, FlagDefault, flag_row, user_args,
};
use ravel_server::config::HostProfile;
use ravel_server::documented_defaults::documented_defaults;

/// `docs/reference/ravel-server-flags.md`, resolved from this crate's manifest
/// directory rather than the process working directory (which differs between
/// a crate-scoped `cargo test` and one run from the workspace root).
fn reference_doc() -> PathBuf {
    reference_dir().join("ravel-server-flags.md")
}

fn reference_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("docs")
        .join("reference")
}

/// The listed flags whose default `pick` accepts.
fn listed(pick: impl Fn(&FlagDefault) -> bool) -> Vec<&'static str> {
    documented_defaults()
        .iter()
        .filter_map(|entry| match entry {
            DocumentedDefault::Flag { long, default } if pick(default) => Some(*long),
            _ => None,
        })
        .collect()
}

/// Whether clap leaves the flag's default to `documented_defaults`.
fn needs_a_listing(arg: &Arg) -> bool {
    arg.get_action().takes_values() && arg.get_default_values().is_empty() && !arg.is_required_set()
}

// The `otap` feature adds flags the committed page and manifest leave out.
#[cfg(not(feature = "otap"))]
mod committed_files {
    use std::env;
    use std::sync::LazyLock;

    use ravel_server::cli_reference::{
        BEGIN_MARKER, END_MARKER, constant_manifest_rows, count_data_rows, flag_manifest_rows,
        render_flags_block, render_flags_block_with_defaults, render_manifest, splice,
    };

    use super::*;

    /// Environment variable that switches the check into a rewrite, shared by both
    /// crates' generators.
    const UPDATE_ENV: &str = "RAVEL_UPDATE_CLI_REFERENCE";

    /// The exact command a failing run prints so the fix is copy-pasteable.
    const REGEN: &str =
        "RAVEL_UPDATE_CLI_REFERENCE=1 cargo test -p ravel-server --test cli_reference";

    /// `docs/reference/ravel-server-defaults.tsv`, resolved the same way.
    fn defaults_manifest() -> PathBuf {
        reference_dir().join("ravel-server-defaults.tsv")
    }

    fn read(path: &Path) -> String {
        std::fs::read_to_string(path).unwrap_or_else(|e| panic!("reading {}: {e}", path.display()))
    }

    /// The flag page and the manifest as this build renders them.
    fn rendered() -> (String, String) {
        let cmd = Cli::command();
        let documented = documented_defaults();
        let path = reference_doc();
        let page = splice(
            &read(&path),
            &render_flags_block_with_defaults(&cmd, documented),
        )
        .unwrap_or_else(|| panic!("{} is missing the generated markers", path.display()));
        let mut rows = flag_manifest_rows("server:", &cmd, documented);
        rows.extend(constant_manifest_rows(documented));
        (page, render_manifest(rows))
    }

    /// The committed page and manifest. Under [`UPDATE_ENV`] they are rewritten
    /// first, so a test that reads them never sees the stale files.
    static COMMITTED: LazyLock<(String, String)> = LazyLock::new(|| {
        let (page_path, manifest_path) = (reference_doc(), defaults_manifest());
        if env::var(UPDATE_ENV).as_deref() == Ok("1") {
            let (page, manifest) = rendered();
            for (path, text) in [(&page_path, page), (&manifest_path, manifest)] {
                if std::fs::read_to_string(path).ok().as_ref() != Some(&text) {
                    std::fs::write(path, &text)
                        .unwrap_or_else(|e| panic!("writing {}: {e}", path.display()));
                    eprintln!("rewrote {}", path.display());
                }
            }
        }
        (read(&page_path), read(&manifest_path))
    });

    /// The flag name and Default cell of every data row of the page.
    fn default_cells(page: &str) -> Vec<(String, String)> {
        page.lines()
            .filter(|line| line.starts_with("| `"))
            .map(|line| {
                let cells: Vec<String> = line
                    .replace("\\|", "\u{0}")
                    .split('|')
                    .map(|cell| cell.trim().to_string())
                    .collect();
                (cells[1].trim_matches('`').to_string(), cells[3].clone())
            })
            .collect()
    }

    /// The generated table has exactly one row per argument clap reports, counted
    /// from the command definition rather than from the rendered text, so a
    /// generator that emitted a single row of the ninety-odd would fail here.
    #[test]
    fn table_has_one_row_per_argument() {
        let cmd = Cli::command();
        let expected = user_args(&cmd).count();
        let block = render_flags_block(&cmd);
        let rows = count_data_rows(&block);
        assert!(
            expected > 50,
            "only {expected} arguments found on the ravel-server command, so the \
             definition did not load"
        );
        assert_eq!(
            rows, expected,
            "the generated ravel-server table has {rows} rows but the command \
             defines {expected} arguments"
        );
    }

    /// The committed reference and manifest match what the current command
    /// definition and constants render. Adding or changing a flag, or a constant
    /// `documented_defaults` names, without regenerating fails here.
    #[test]
    fn cli_reference_is_current() {
        let (committed_page, committed_manifest) = &*COMMITTED;
        let (page, manifest) = rendered();
        assert_eq!(
            &manifest, committed_manifest,
            "docs/reference/ravel-server-defaults.tsv is stale. Regenerate it with:\n  {REGEN}"
        );
        assert_eq!(
            &page, committed_page,
            "docs/reference/ravel-server-flags.md is stale. Regenerate it with:\n  \
             {REGEN}\nMarkers: {BEGIN_MARKER} .. {END_MARKER}"
        );
    }

    /// No row of the committed page has a blank Default cell, and the page has as
    /// many resolved, derived and none cells as `documented_defaults` lists.
    #[test]
    fn no_default_cell_is_blank() {
        let (page, _) = &*COMMITTED;
        let cells = default_cells(page);
        let rows = cells.len();
        let blank: Vec<&str> = cells
            .iter()
            .filter(|(_, cell)| cell.is_empty())
            .map(|(flag, _)| flag.as_str())
            .collect();
        let count =
            |pick: &dyn Fn(&str) -> bool| cells.iter().filter(|(_, cell)| pick(cell)).count();
        let resolved = count(&|cell| cell.ends_with(" (resolved at startup)"));
        let derived = count(&|cell| cell == "derived");
        let none = count(&|cell| cell == "none");
        println!(
            "ravel-server flags: {rows} rows, {} blank, {resolved} resolved, {derived} derived, \
             {none} none",
            blank.len()
        );
        assert_eq!(rows, count_data_rows(page));
        assert_eq!(rows, user_args(&Cli::command()).count());
        assert!(blank.is_empty(), "blank Default cells: {blank:?}");
        let is_resolved = |default: &FlagDefault| matches!(default, FlagDefault::Resolved { .. });
        assert_eq!(resolved, listed(is_resolved).len());
        assert_eq!(derived, listed(|d| *d == FlagDefault::Derived).len());
        assert_eq!(none, listed(|d| *d == FlagDefault::Unset).len());
    }

    /// The committed manifest has four columns, one row per key in key order, and
    /// a row for exactly the flags whose cell states a value.
    #[test]
    fn the_manifest_holds_each_key_once() {
        let (page, manifest) = &*COMMITTED;
        let mut lines = manifest.lines();
        assert_eq!(lines.next(), Some("key\tvalue\tunit\tsource"));
        let mut keys = Vec::new();
        for line in lines {
            let columns: Vec<&str> = line.split('\t').collect();
            assert_eq!(columns.len(), 4, "{line:?}");
            assert!(columns.iter().all(|column| !column.is_empty()), "{line:?}");
            if columns[2] != "text" {
                assert!(columns[1].parse::<i128>().is_ok(), "{line:?}");
            }
            keys.push(columns[0]);
        }
        assert!(
            keys.windows(2).all(|pair| pair[0] < pair[1]),
            "a key is repeated or out of order: {keys:?}"
        );
        let flags: BTreeSet<String> = keys
            .iter()
            .filter_map(|key| key.strip_prefix("server:"))
            .map(str::to_string)
            .collect();
        let stated: BTreeSet<String> = default_cells(page)
            .into_iter()
            .filter(|(_, cell)| cell.starts_with('`'))
            .map(|(flag, _)| flag)
            .collect();
        assert_eq!(flags, stated);
    }
}

/// The environment-variable column is populated for a flag known to carry one
/// and empty for a flag known not to, so a generator that dropped the column
/// would fail rather than silently render blanks everywhere.
#[test]
fn environment_column_reflects_the_definition() {
    let cmd = Cli::command();

    let with_env = user_args(&cmd)
        .find(|arg| arg.get_long() == Some("s3-bucket"))
        .expect("--s3-bucket exists");
    assert_eq!(
        flag_row(with_env).env,
        "RAVEL_S3_BUCKET",
        "--s3-bucket must report its environment variable"
    );

    let without_env = user_args(&cmd)
        .find(|arg| arg.get_long() == Some("shards"))
        .expect("--shards exists");
    assert!(
        flag_row(without_env).env.is_empty(),
        "--shards has no environment variable and must render an empty cell"
    );
}

/// `documented_defaults` lists exactly the flags clap states no default for,
/// each once. An unlisted flag fails here by name, so nothing renders as
/// `none` because nobody classified it; so does an entry for a flag that is
/// gone, has a clap default, is a switch or is required.
#[test]
fn documented_defaults_lists_each_flag_clap_leaves_open_once() {
    let cmd = Cli::command();
    let open: BTreeSet<&str> = user_args(&cmd)
        .filter(|arg| needs_a_listing(arg))
        .map(|arg| arg.get_long().expect("every ravel-server flag has a name"))
        .collect();
    let entries = listed(|_| true);
    let names: BTreeSet<&str> = entries.iter().copied().collect();
    let unlisted: Vec<_> = open.difference(&names).collect();
    assert!(
        unlisted.is_empty(),
        "no clap default and not in documented_defaults(): {unlisted:?}. List each as \
         resolved, derived or none (services/ravel-server/src/documented_defaults.rs)"
    );
    let stray: Vec<_> = names.difference(&open).collect();
    assert!(
        stray.is_empty(),
        "documented_defaults() lists flags that do not exist, have a clap default, are \
         switches or are required: {stray:?}"
    );
    assert_eq!(entries.len(), names.len(), "a flag is listed twice");
}

/// The `const:` names listed more than once, and those whose source is blank.
fn constant_faults(documented: &[DocumentedDefault]) -> Vec<String> {
    let mut seen = BTreeSet::new();
    let mut faults = Vec::new();
    for entry in documented {
        let DocumentedDefault::Constant { name, source, .. } = entry else {
            continue;
        };
        if !seen.insert(*name) {
            faults.push(format!("const:{name}: listed twice"));
        }
        if source.trim().is_empty() {
            faults.push(format!("const:{name}: no source"));
        }
    }
    faults
}

/// Every `const:` key is listed once and names its source. The faulty lists
/// show that each rule refuses.
#[test]
fn each_constant_is_listed_once_with_a_source() {
    let documented = documented_defaults();
    assert_eq!(constant_faults(documented), Vec::<String>::new());

    let entry = |name, source: &str| DocumentedDefault::Constant {
        name,
        value: DefaultValue::count(1),
        source: source.to_string(),
    };
    let mut names = documented.iter().filter_map(|entry| match entry {
        DocumentedDefault::Constant { name, .. } => Some(*name),
        DocumentedDefault::Flag { .. } => None,
    });
    let listed = names.next().expect("a constant is listed");
    for (added, fault) in [
        (
            entry(listed, "a::B"),
            format!("const:{listed}: listed twice"),
        ),
        (
            entry("test.no_source", " "),
            "const:test.no_source: no source".to_string(),
        ),
    ] {
        let mut faulty = documented.to_vec();
        faulty.push(added);
        assert_eq!(constant_faults(&faulty), [fault]);
    }
}

/// `none` flags whose help uses one of the words [`states_a_default`] looks
/// for about something other than a default of their own.
const NONE_EXCEPTIONS: &[(&str, &str)] = &[
    (
        "cache-dir",
        "names the derived size of the RAM tiers, not a directory",
    ),
    (
        "sql-ticket-key-file",
        "says each MAC key is derived from the file's keys",
    ),
];

/// The whole help text of a flag, lower case, on one line.
fn full_help(arg: &Arg) -> String {
    let short = arg.get_help().map(|help| help.to_string());
    let long = arg.get_long_help().map(|help| help.to_string());
    [short, long]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(" ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

fn states_a_default(help: &str) -> bool {
    ["defaults to", "default is", "derived"]
        .iter()
        .any(|words| help.contains(words))
}

/// What is wrong with a list of `(flag, reason)` exceptions: an empty reason, a
/// flag that is not `none`, or a help the exception has nothing to excuse in.
fn exception_faults(cmd: &Command, exceptions: &[(&str, &str)]) -> Vec<String> {
    let none = listed(|default| *default == FlagDefault::Unset);
    let mut faults = Vec::new();
    for (long, reason) in exceptions {
        if reason.trim().is_empty() {
            faults.push(format!("--{long}: no reason"));
        }
        if !none.contains(long) {
            faults.push(format!("--{long}: not classified none"));
        }
        let derived = user_args(cmd)
            .any(|arg| arg.get_long() == Some(*long) && full_help(arg).contains("derived"));
        if !derived {
            faults.push(format!("--{long}: its help does not say derived"));
        }
    }
    faults
}

/// Every exception gives a reason, names a `none` flag, and has a help that
/// says "derived". The faulty lists show that each rule refuses.
#[test]
fn each_none_exception_has_a_reason_and_something_to_excuse() {
    let cmd = Cli::command();
    assert_eq!(
        exception_faults(&cmd, NONE_EXCEPTIONS),
        Vec::<String>::new()
    );
    for (entry, fault) in [
        (("cache-dir", " "), "--cache-dir: no reason"),
        (
            ("fetch-concurrency", "r"),
            "--fetch-concurrency: not classified none",
        ),
        (
            ("listen-health", "r"),
            "--listen-health: its help does not say derived",
        ),
    ] {
        assert_eq!(exception_faults(&cmd, &[entry]), [fault]);
    }
}

/// A `none` flag's help states no default, or the flag is an exception.
#[test]
fn a_none_flag_states_no_default_in_its_help() {
    let cmd = Cli::command();
    let none = listed(|default| *default == FlagDefault::Unset);
    let stating: Vec<&str> = user_args(&cmd)
        .filter(|arg| states_a_default(&full_help(arg)))
        .filter_map(|arg| arg.get_long())
        .filter(|long| none.contains(long))
        .collect();
    let excepted: Vec<&str> = NONE_EXCEPTIONS.iter().map(|(long, _)| *long).collect();
    let unexplained: Vec<_> = stating.iter().filter(|f| !excepted.contains(f)).collect();
    assert!(
        unexplained.is_empty(),
        "the Default cell is none but the help states a default: {unexplained:?}"
    );
}

/// How a `derived` flag's help opens the clause about the omitted case.
const OMITTED_CASE: [&str; 3] = ["unset, ", "omitted, ", "default when unset"];

/// Whether a clause of `help` opens with one of [`OMITTED_CASE`]. The same
/// words inside a clause can be about another flag.
fn states_the_omitted_case(help: &str) -> bool {
    help.to_lowercase().split(['.', ';']).any(|clause| {
        OMITTED_CASE
            .iter()
            .any(|opening| clause.trim_start().starts_with(opening))
    })
}

#[test]
fn a_default_of_another_flag_is_not_the_omitted_case() {
    for help in [
        "Bytes to hold. 32 at the default 4 shards",
        "Bytes to hold; sized from --shards when that flag is unset, and capped",
        "Bytes to hold. The default of --shards is 4",
    ] {
        assert!(!states_the_omitted_case(help), "{help}");
    }
    for help in [
        "Bytes to hold. Unset, 2% of memory",
        "Bytes to hold; omitted, 2% of memory",
        "Bytes to hold (ADR-0088). Default when unset: derived",
    ] {
        assert!(states_the_omitted_case(help), "{help}");
    }
}

/// The page shows the first paragraph of a flag's help, so that is where a
/// `derived` flag says what happens when it is omitted.
#[test]
fn a_derived_flag_states_its_rule_on_the_page() {
    let cmd = Cli::command();
    let derived = listed(|default| *default == FlagDefault::Derived);
    let silent: Vec<&str> = user_args(&cmd)
        .filter(|arg| !states_the_omitted_case(&flag_row(arg).help))
        .filter_map(|arg| arg.get_long())
        .filter(|long| derived.contains(long))
        .collect();
    assert!(silent.is_empty(), "derived flags with no rule: {silent:?}");
}

/// Binary and decimal byte units render apart, and each reads back as the
/// bytes it was rendered from.
#[test]
fn binary_and_decimal_sizes_render_apart() {
    let arg = Arg::new("size").long("size");
    for (bytes, text) in [
        (1_i128 << 30, "1 GiB"),
        (1_000_000_000, "1 GB"),
        (20 << 30, "20 GiB"),
        (256 << 10, "256 KiB"),
        (90_000_000, "90 MB"),
        (1_500, "1500 B"),
    ] {
        let value = DefaultValue::bytes(bytes);
        assert_eq!(value.human(), text);
        assert_eq!(value.manifest_value(), bytes.to_string());
        if bytes != 1_500 {
            assert_eq!(DefaultValue::of_clap_default(&arg, text), value);
        }
    }
}

/// The listed value of a resolved flag is the one startup returns when the flag
/// is omitted, for the flags in the table below. Those are the flags resolved
/// by the `Cli::parse_*` methods called here, `resolve_flush_cadence`,
/// `resolve_gc_runtime`, `resolve_performance`, `resolve_store_cost_profile`
/// and `s3_region_or_default`. The other resolved flags are not covered.
#[test]
fn resolved_values_are_what_startup_resolves() {
    let cli = Cli::try_parse_from(["ravel-server"]).expect("server defaults parse");
    let duration = |value: anyhow::Result<Duration>| {
        DefaultValue::duration(value.expect("the omitted flag resolves"))
    };
    let ns =
        |value: anyhow::Result<i64>| DefaultValue::duration_ns(value.expect("the flag resolves"));
    let cadence = cli.resolve_flush_cadence().expect("default cadence");
    let gc = cli
        .resolve_gc_runtime(ravel_server::config::DERIVED_QUERY_DEADLINE)
        .expect("default gc config");
    // `resolve_performance` with no known memory: nothing here depends on it.
    let performance = cli
        .resolve_performance(&HostProfile {
            cores: 4,
            mem_total_bytes: None,
            mem_total_raw_bytes: None,
            cgroup_memory_limit_bytes: None,
            cgroup_memory_limit_path: None,
            cgroup_memory_limit_scope: None,
            cgroup_headroom_bytes: None,
            mem_available_bytes: None,
            own_rss_bytes: None,
        })
        .expect("default performance settings");
    let resolved = [
        (
            "admission-reconcile-interval",
            duration(cli.parse_admission_reconcile_interval()),
        ),
        ("alert-retention", ns(cli.parse_alert_retention())),
        ("audit-retention", ns(cli.parse_audit_retention())),
        ("gc-grace", DefaultValue::duration_ns(gc.grace_ns)),
        (
            "gc-max-flush-lifetime",
            DefaultValue::duration_ns(gc.max_flush_lifetime_ns),
        ),
        (
            "gc-max-query-duration",
            DefaultValue::duration(performance.query_deadline),
        ),
        (
            "gc-protection-horizon",
            DefaultValue::duration_ns(gc.protection_horizon_ns),
        ),
        (
            "idle-tenant-state-ttl",
            duration(cli.parse_idle_tenant_state_ttl()),
        ),
        (
            "maintain-claim-lease",
            duration(cli.parse_maintain_claim_lease()),
        ),
        (
            "maintain-claim-min-input-bytes",
            DefaultValue::bytes(
                cli.parse_maintain_claim_min_input_bytes()
                    .expect("default size"),
            ),
        ),
        (
            "maintain-compaction-zstd-level",
            DefaultValue::count(
                cli.parse_maintain_compaction_zstd_level()
                    .expect("default level"),
            ),
        ),
        (
            "maintain-interior-reverify",
            ns(cli.parse_maintain_interior_reverify()),
        ),
        (
            "max-flush-delay",
            DefaultValue::duration(cadence.max_flush_delay),
        ),
        (
            "max-flush-delay-idle",
            DefaultValue::duration(cadence.max_flush_delay_idle),
        ),
        (
            "min-flush-bytes",
            DefaultValue::bytes(cadence.min_flush_bytes),
        ),
        ("max-ingest-lag", duration(cli.parse_max_ingest_lag())),
        ("max-samples", DefaultValue::count(performance.max_samples)),
        (
            "max-segments",
            DefaultValue::count(performance.max_segments),
        ),
        ("max-series", DefaultValue::count(performance.max_series)),
        (
            "remote-cluster-soft-timeout",
            duration(cli.parse_remote_cluster_soft_timeout()),
        ),
        ("s3-region", DefaultValue::text(cli.s3_region_or_default())),
        ("scrub-period", duration(cli.parse_scrub_period())),
        ("shutdown-timeout", duration(cli.parse_shutdown_timeout())),
        (
            "store-cost-profile",
            DefaultValue::text(
                cli.resolve_store_cost_profile()
                    .expect("the reference profile")
                    .name,
            ),
        ),
        (
            "store-probe-interval",
            duration(cli.parse_store_probe_interval()),
        ),
    ];
    for (flag, startup) in resolved {
        let value = documented_defaults().iter().find_map(|entry| match entry {
            DocumentedDefault::Flag {
                long,
                default: FlagDefault::Resolved { value, .. },
            } if *long == flag => Some(value),
            _ => None,
        });
        assert_eq!(value, Some(&startup), "--{flag}");
    }
}

/// `--admin-listener` is in the rendered `--help` and in the committed
/// reference, and both say what an operator must know before binding it.
#[test]
fn admin_listener_is_documented_with_its_missing_credential() {
    let help = Cli::command().render_long_help().to_string();
    let help = help
        .split("--admin-listener <ADDR>")
        .nth(1)
        .expect("--help lists --admin-listener")
        .split("\n      --")
        .next()
        .expect("the flag's own help");
    let doc = std::fs::read_to_string(reference_doc()).expect("read the reference");
    let row = doc
        .lines()
        .find(|line| line.starts_with("| `--admin-listener"))
        .expect("the reference has a row for --admin-listener");
    for text in [help, row] {
        let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
        for said in [
            "/api/v1/admin/cluster",
            "takes no credential",
            "process ids, fragment endpoints and tenant hashes",
            "the release and `--advertise-address` that processes report",
            "bind it to loopback or to an address only operators reach",
        ] {
            assert!(text.contains(said), "{said:?} is missing from: {text}");
        }
    }
}
