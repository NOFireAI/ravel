//! Drift check for `docs/reference/ravel-cli-flags.md` (ADR-1040 decision 4)
//! and `docs/reference/ravel-cli-defaults.tsv` (ADR-5696 decisions 1 and 2).
//! Both are rendered from `Cli`'s clap definition and
//! [`crate::documented_defaults`] and compared to the committed files;
//! `RAVEL_UPDATE_CLI_REFERENCE=1` rewrites the files instead of asserting.
//!
//! The committed files document the default build, which has no `sql`
//! subcommand, so the comparison is compiled out of a `sql-explain` build. The
//! other tests read what this build renders and run in every build.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use clap::{Arg, Command, CommandFactory, Parser};
use ravel_cli::maintain::{self, SignalArg};
use ravel_cli::store::{StoreArgs, StoreSelection};
use ravel_server::cli_reference::{
    DefaultValue, DocumentedDefault, FlagDefault, count_data_rows, flag_row, user_args,
};

use super::Cli;
use crate::cli_reference::{
    command_tree, listed_default, render_defaults_manifest, render_page_block,
};
use crate::documented_defaults::{arg_defaults, constants};

/// `path --flag`, as the messages below name an argument.
fn name(path: &str, arg: &str) -> String {
    format!("{path} {arg}").trim_start().to_string()
}

/// Every argument of the tree with its subcommand path.
fn all_args(root: &Command) -> Vec<(String, &Arg)> {
    command_tree(root)
        .into_iter()
        .flat_map(|(path, cmd)| user_args(cmd).map(move |arg| (path.clone(), arg)))
        .collect()
}

/// Whether clap leaves the argument's default to `documented_defaults`.
fn needs_a_listing(arg: &Arg) -> bool {
    arg.get_action().takes_values() && arg.get_default_values().is_empty() && !arg.is_required_set()
}

/// The names of the listed arguments whose default `pick` accepts.
fn listed(pick: impl Fn(&FlagDefault) -> bool) -> Vec<String> {
    arg_defaults()
        .iter()
        .filter(|entry| pick(&entry.default))
        .map(|entry| name(entry.path, entry.arg))
        .collect()
}

/// The path, argument and Default cell of every data row of a page block.
fn default_cells(block: &str) -> Vec<(String, String, String)> {
    let mut path = String::new();
    let mut cells = Vec::new();
    for line in block.lines() {
        if line == "## Global flags" {
            path.clear();
        } else if line.starts_with("##") {
            path = line.trim_start_matches('#').trim().to_string();
        } else if line.starts_with("| `") {
            let row: Vec<String> = line
                .replace("\\|", "\u{0}")
                .split('|')
                .map(|cell| cell.trim().to_string())
                .collect();
            cells.push((
                path.clone(),
                row[1].trim_matches('`').to_string(),
                row[3].clone(),
            ));
        }
    }
    cells
}

/// The arguments whose Default cell is blank, by name.
fn blank_cells(root: &Command) -> Vec<String> {
    default_cells(&render_page_block(root))
        .iter()
        .filter(|(_, _, cell)| cell.is_empty())
        .map(|(path, arg, _)| name(path, arg))
        .collect()
}

#[cfg(not(feature = "sql-explain"))]
mod committed_files {
    use std::env;
    use std::path::{Path, PathBuf};

    use ravel_server::cli_reference::{BEGIN_MARKER, END_MARKER, splice};

    use super::*;

    const UPDATE_ENV: &str = "RAVEL_UPDATE_CLI_REFERENCE";
    const REGEN: &str = "RAVEL_UPDATE_CLI_REFERENCE=1 cargo test -p ravel-cli";

    /// `docs/reference/<name>`, resolved from this crate's manifest directory
    /// so the path does not depend on the working directory.
    fn reference(name: &str) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../docs/reference")
            .join(name)
    }

    /// Writes `text` to `path` under [`UPDATE_ENV`], and otherwise asserts that
    /// the file holds it.
    fn check(path: &Path, committed: &str, text: &str) {
        if env::var(UPDATE_ENV).as_deref() == Ok("1") {
            if committed != text {
                std::fs::write(path, text)
                    .unwrap_or_else(|e| panic!("writing {}: {e}", path.display()));
                eprintln!("rewrote {}", path.display());
            }
            return;
        }
        assert_eq!(
            text,
            committed,
            "{} is stale. Regenerate it with:\n  {REGEN}",
            path.display()
        );
    }

    /// The committed page matches what the current command tree renders.
    #[test]
    fn cli_reference_is_current() {
        let path = reference("ravel-cli-flags.md");
        let doc = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("reading {}: {e}", path.display()));
        let page = splice(&doc, &render_page_block(&Cli::command())).unwrap_or_else(|| {
            panic!(
                "{} is missing the generated markers {BEGIN_MARKER} .. {END_MARKER}",
                path.display()
            )
        });
        check(&path, &doc, &page);
    }

    /// The committed manifest matches the command tree and the constants. A
    /// missing file reads as empty, so the first update can create it.
    #[test]
    fn defaults_manifest_is_current() {
        let path = reference("ravel-cli-defaults.tsv");
        let committed = std::fs::read_to_string(&path).unwrap_or_default();
        check(
            &path,
            &committed,
            &render_defaults_manifest(&Cli::command()),
        );
    }
}

/// Every argument clap reports across the tree becomes exactly one rendered
/// row, so a generator that walked only the top level (or emitted one row)
/// would fail here.
#[test]
fn tree_has_one_row_per_argument() {
    let cmd = Cli::command();
    let expected = all_args(&cmd).len();
    let rows = count_data_rows(&render_page_block(&cmd));
    assert!(
        expected > 50,
        "only {expected} arguments found across the ravel-cli tree, so the \
         definition did not load"
    );
    assert_eq!(
        rows, expected,
        "the generated ravel-cli tables have {rows} rows but the command \
         tree defines {expected} arguments"
    );
}

/// The block is the shared tree renderer's, apart from the Default column: the
/// same headings, and the same rows in the same order.
#[test]
fn the_page_differs_from_the_shared_tree_renderer_only_in_the_default_column() {
    let cmd = Cli::command();
    let without_defaults = |block: &str| -> Vec<String> {
        block
            .lines()
            .map(|line| {
                if !line.starts_with("| `") {
                    return line.to_string();
                }
                let line = line.replace("\\|", "\u{0}");
                let mut cells: Vec<&str> = line.split('|').collect();
                cells.remove(3);
                cells.join("|")
            })
            .collect()
    };
    assert_eq!(
        without_defaults(&render_page_block(&cmd)),
        without_defaults(&ravel_server::cli_reference::render_command_tree_block(
            &cmd
        ))
    );
}

/// No Default cell is blank, and the page has as many cells of each class as
/// the clap tree and `documented_defaults` give.
#[test]
fn no_default_cell_is_blank() {
    let cmd = Cli::command();
    let cells = default_cells(&render_page_block(&cmd));
    let count = |pick: &dyn Fn(&str) -> bool| cells.iter().filter(|(_, _, c)| pick(c)).count();
    let rows = cells.len();
    let blank = blank_cells(&cmd);
    let resolved = count(&|cell| cell.ends_with(" (resolved at startup)"));
    let derived = count(&|cell| cell == "derived");
    let none = count(&|cell| cell == "none");
    let required = count(&|cell| cell == "required");
    println!(
        "ravel-cli flags: {rows} rows, {} blank, {resolved} resolved, {derived} derived, \
         {none} none, {required} required",
        blank.len()
    );
    let args = all_args(&cmd);
    let in_tree = |pick: &dyn Fn(&Arg) -> bool| args.iter().filter(|(_, arg)| pick(arg)).count();
    assert!(blank.is_empty(), "blank Default cells: {blank:?}");
    assert_eq!(rows, args.len());
    assert_eq!(
        resolved,
        listed(|d| matches!(d, FlagDefault::Resolved { .. })).len()
    );
    assert_eq!(derived, listed(|d| *d == FlagDefault::Derived).len());
    assert_eq!(none, listed(|d| *d == FlagDefault::Unset).len());
    assert_eq!(
        required,
        in_tree(&|arg| arg.get_action().takes_values()
            && arg.get_default_values().is_empty()
            && arg.is_required_set())
    );
    assert_eq!(
        count(&|cell| cell == "off"),
        in_tree(&|arg| !arg.get_action().takes_values())
    );
}

/// `documented_defaults` lists exactly the arguments clap states no default
/// for, each once: an entry for an argument that is gone, has a clap default,
/// is a switch or is required fails here by name, and so does an argument
/// nobody classified.
#[test]
fn documented_defaults_lists_each_argument_clap_leaves_open_once() {
    let cmd = Cli::command();
    let open: BTreeSet<String> = all_args(&cmd)
        .iter()
        .filter(|(_, arg)| needs_a_listing(arg))
        .map(|(path, arg)| name(path, &flag_row(arg).flag))
        .collect();
    let entries = listed(|_| true);
    let names: BTreeSet<String> = entries.iter().cloned().collect();
    let unlisted: Vec<_> = open.difference(&names).collect();
    assert!(
        unlisted.is_empty(),
        "no clap default and not in arg_defaults(): {unlisted:?}. List each as resolved, \
         derived or none (services/ravel-cli/src/documented_defaults.rs)"
    );
    let stray: Vec<_> = names.difference(&open).collect();
    assert!(
        stray.is_empty(),
        "arg_defaults() lists arguments that do not exist, have a clap default, are switches \
         or are required: {stray:?}"
    );
    assert_eq!(entries.len(), names.len(), "an argument is listed twice");
}

/// An argument nobody listed has a blank cell and is named with its
/// subcommand, also when another subcommand lists the same flag name.
#[test]
fn an_unlisted_argument_is_named_with_its_subcommand() {
    let cmd = Cli::command().mut_subcommand("agents", |agents| {
        agents.mut_subcommand("list", |list| {
            list.arg(Arg::new("request_id").long("request-id"))
                .arg(Arg::new("unheard_of").long("unheard-of"))
                .arg(Arg::new("agent").value_name("AGENT"))
        })
    });
    let listed_elsewhere = listed(|_| true);
    for other in ["erase status --request-id", "agents inspect <AGENT>"] {
        assert!(listed_elsewhere.iter().any(|listed| listed == other));
    }
    let mut blank = blank_cells(&cmd);
    blank.sort();
    assert_eq!(
        blank,
        [
            "agents list --request-id",
            "agents list --unheard-of",
            "agents list <AGENT>",
        ]
    );
}

/// Two subcommands with one flag name each show their own default.
#[test]
fn a_flag_name_shared_by_two_subcommands_has_two_defaults() {
    let cells: BTreeMap<String, String> = default_cells(&render_page_block(&Cli::command()))
        .into_iter()
        .map(|(path, arg, cell)| (name(&path, &arg), cell))
        .collect();
    for (arg, cell) in [
        ("agents events --cursor", "`0` (resolved at startup)"),
        ("agents list --cursor", "none"),
        ("erase status --request-id", "none"),
        ("erase submit --request-id", "derived"),
        ("erase verify --request-id", "required"),
        ("hold set --signal", "none"),
        ("maintain backlog --signal", "`logs` (resolved at startup)"),
        (
            "provision adopt --signal",
            "`metrics, logs, spans` (resolved at startup)",
        ),
    ] {
        assert_eq!(cells.get(arg).map(String::as_str), Some(cell), "{arg}");
    }
}

/// The manifest has four columns, one row per key in key order, a row for
/// exactly the arguments whose cell states a value, and one per constant.
#[test]
fn the_manifest_holds_each_key_once() {
    let cmd = Cli::command();
    let manifest = render_defaults_manifest(&cmd);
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
        keys.push(columns[0].to_string());
    }
    assert!(
        keys.windows(2).all(|pair| pair[0] < pair[1]),
        "a key is repeated or out of order: {keys:?}"
    );
    let stated = default_cells(&render_page_block(&cmd))
        .into_iter()
        .filter(|(_, _, cell)| cell.starts_with('`'))
        .map(|(path, arg, _)| format!("cli:{path}:{arg}"));
    let named = constants().iter().filter_map(|entry| match entry {
        DocumentedDefault::Constant { name, .. } => Some(format!("const:{name}")),
        DocumentedDefault::Flag { .. } => None,
    });
    assert_eq!(
        keys.into_iter().collect::<BTreeSet<_>>(),
        stated.chain(named).collect::<BTreeSet<_>>()
    );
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
    let documented = constants();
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

/// `none` arguments whose help uses one of the words [`states_a_default`]
/// looks for about something other than a default of their own.
const NONE_EXCEPTIONS: &[(&str, &str)] = &[];

/// The whole help text of an argument, lower case, on one line.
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

/// The full help of every `none` argument, by name.
fn none_helps(root: &Command) -> BTreeMap<String, String> {
    all_args(root)
        .iter()
        .filter(|(path, arg)| listed_default(path, arg) == Some(&FlagDefault::Unset))
        .map(|(path, arg)| (name(path, &flag_row(arg).flag), full_help(arg)))
        .collect()
}

/// What is wrong with a list of `(argument, reason)` exceptions: an empty
/// reason, an argument that is not `none`, or a help the exception has nothing
/// to excuse in.
fn exception_faults(root: &Command, exceptions: &[(&str, &str)]) -> Vec<String> {
    let helps = none_helps(root);
    let mut faults = Vec::new();
    for (arg, reason) in exceptions {
        if reason.trim().is_empty() {
            faults.push(format!("{arg}: no reason"));
        }
        match helps.get(*arg) {
            None => faults.push(format!("{arg}: not classified none")),
            Some(help) if !help.contains("derived") => {
                faults.push(format!("{arg}: its help does not say derived"));
            }
            Some(_) => {}
        }
    }
    faults
}

/// Every exception gives a reason, names a `none` argument, and has a help
/// that says "derived". The faulty lists show that each rule refuses.
#[test]
fn each_none_exception_has_a_reason_and_something_to_excuse() {
    let cmd = Cli::command();
    assert_eq!(
        exception_faults(&cmd, NONE_EXCEPTIONS),
        Vec::<String>::new()
    );
    let cmd = with_cursor_help("Derived from the page before");
    for (entry, faults) in [
        (("agents list --cursor", "r"), &[][..]),
        (
            ("agents list --cursor", " "),
            &["agents list --cursor: no reason"],
        ),
        (
            ("agents events --cursor", "r"),
            &["agents events --cursor: not classified none"],
        ),
        (
            ("agents list --no-such-flag", "r"),
            &["agents list --no-such-flag: not classified none"],
        ),
        (
            ("hold set --scope", "r"),
            &["hold set --scope: its help does not say derived"],
        ),
    ] {
        assert_eq!(exception_faults(&cmd, &[entry]), faults);
    }
}

/// The command tree with another help for `agents list --cursor`, a `none`
/// argument.
fn with_cursor_help(help: &'static str) -> Command {
    Cli::command().mut_subcommand("agents", |agents| {
        agents.mut_subcommand("list", |list| {
            list.mut_arg("cursor", |arg| arg.help(help).long_help(help))
        })
    })
}

/// The `none` arguments whose help states a default and that no exception
/// covers.
fn unexplained(root: &Command, exceptions: &[(&str, &str)]) -> Vec<String> {
    none_helps(root)
        .into_iter()
        .filter(|(_, help)| states_a_default(help))
        .map(|(arg, _)| arg)
        .filter(|arg| !exceptions.iter().any(|(excepted, _)| excepted == arg))
        .collect()
}

/// A `none` argument's help states no default, or the argument is an
/// exception.
#[test]
fn a_none_argument_states_no_default_in_its_help() {
    let stating = unexplained(&Cli::command(), NONE_EXCEPTIONS);
    assert!(
        stating.is_empty(),
        "the Default cell is none but the help states a default: {stating:?}"
    );
    for help in ["Defaults to 3", "The default is 3", "Derived from the page"] {
        let cmd = with_cursor_help(help);
        assert_eq!(unexplained(&cmd, &[]), ["agents list --cursor"], "{help}");
        let exceptions = [("agents list --cursor", "r")];
        assert_eq!(unexplained(&cmd, &exceptions), Vec::<String>::new());
    }
}

/// How a `derived` argument's help opens the clause about the omitted case.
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

/// The page shows the first paragraph of an argument's help, so that is where a
/// `derived` argument says what happens when it is omitted.
#[test]
fn a_derived_argument_states_its_rule_on_the_page() {
    let cmd = Cli::command();
    let silent: Vec<String> = all_args(&cmd)
        .iter()
        .filter(|(path, arg)| listed_default(path, arg) == Some(&FlagDefault::Derived))
        .map(|(path, arg)| (path, flag_row(arg)))
        .filter(|(_, row)| !states_the_omitted_case(&row.help))
        .map(|(path, row)| name(path, &row.flag))
        .collect();
    assert!(
        silent.is_empty(),
        "derived arguments with no rule: {silent:?}"
    );
}

/// The listed value of a resolved argument is the one the command uses when it
/// is omitted, for the resolvers a test can call: `StoreArgs::store_kind` and
/// `maintain::build_compactor_config`. `store.rs` covers `--s3-region`, and
/// `an_omitted_from_hour_starts_at_the_listed_hour` covers `compact-tenant
/// --from-hour`. The other resolved arguments are not covered.
#[test]
fn resolved_values_are_what_the_command_resolves() {
    #[derive(Parser)]
    struct Store {
        #[command(flatten)]
        args: StoreArgs,
    }
    let store = Store::try_parse_from(["ravel-cli"]).expect("the store defaults parse");
    let (compactor, _) = maintain::build_compactor_config(
        true,
        None,
        None,
        None,
        None,
        None,
        None,
        1,
        Duration::from_secs(300),
        &maintain::ScratchOptions::default(),
    )
    .expect("the compactor defaults build");
    let mut resolved = vec![(
        "",
        "--store",
        DefaultValue::text(store.args.store_kind().flag_value()),
    )];
    for path in ["maintain compact-bucket", "maintain compact-tenant"] {
        resolved.extend([
            (
                path,
                "--compaction-zstd-level",
                DefaultValue::count(compactor.rlog_zstd_level),
            ),
            (
                path,
                "--max-flush-lifetime",
                DefaultValue::duration_ns(compactor.max_flush_lifetime_ns),
            ),
            (
                path,
                "--range-records",
                DefaultValue::count(compactor.rlog_range_records),
            ),
            (
                path,
                "--run-block-records",
                DefaultValue::count(compactor.rlog_run_block_target_records),
            ),
        ]);
    }
    resolved.push((
        "maintain compact-tenant",
        "--input-read-concurrency",
        DefaultValue::count(compactor.input_read_concurrency),
    ));
    for (path, arg, value) in resolved {
        assert_eq!(listed_value(path, arg), Some(&value), "{path} {arg}");
    }
}

/// The value listed for a resolved argument.
fn listed_value(path: &str, arg: &str) -> Option<&'static DefaultValue> {
    arg_defaults()
        .iter()
        .filter(|entry| entry.path == path && entry.arg == arg)
        .find_map(|entry| match &entry.default {
            FlagDefault::Resolved { value, .. } => Some(value),
            FlagDefault::Derived | FlagDefault::Unset => None,
        })
}

/// `compact-tenant` with no `--from-hour` prints the hour range it walks.
#[tokio::test]
async fn an_omitted_from_hour_starts_at_the_listed_hour() {
    let mut out = Vec::new();
    maintain::compact_tenant_to(
        &mut out,
        std::sync::Arc::new(ravel_object_store::memory::MemoryStore::new()),
        StoreSelection::explicit(ravel_cli::store::StoreKind::Memory),
        "acme",
        SignalArg::Logs,
        Some(1),
        None,
        None,
        true,
        None,
        None,
        None,
        None,
        1,
        None,
        None,
        500_000 * super::NS_PER_HOUR,
        &maintain::ClaimOptions::for_invocation(true),
        &maintain::ScratchOptions::default(),
    )
    .await
    .expect("an empty tenant compacts nothing");
    let out = String::from_utf8(out).expect("the report is text");
    let listed = listed_value("maintain compact-tenant", "--from-hour").expect("listed resolved");
    let range = format!("hour_range: [{}, 500000]", listed.manifest_value());
    assert!(out.contains(&range), "{range} is not in: {out}");
}
