//! Render `docs/reference/ravel-cli-flags.md` and
//! `docs/reference/ravel-cli-defaults.tsv` with the defaults
//! [`crate::documented_defaults`] lists.
//!
//! The table format is `ravel_server::cli_reference`'s. This module walks the
//! subcommand tree, gives each subcommand the entries of its own path, and
//! fills in the two cells the shared renderer leaves blank: an optional
//! positional's, and that of a clap default which is the empty string.

use std::fmt::Write as _;

use clap::{Arg, Command};
use ravel_server::cli_reference::{
    DefaultCell, DefaultValue, DocumentedDefault, FlagDefault, ManifestRow, constant_manifest_rows,
    default_cell, flag_manifest_rows, flag_row, render_flags_block_with_defaults, render_manifest,
    user_args,
};

use crate::documented_defaults::{arg_defaults, constants};

/// The root command and every subcommand, each with its path joined by spaces
/// (the root's is empty), in the order the page lists them. clap's generated
/// `help` is left out.
pub fn command_tree(root: &Command) -> Vec<(String, &Command)> {
    fn walk<'a>(cmd: &'a Command, path: &str, out: &mut Vec<(String, &'a Command)>) {
        out.push((path.to_string(), cmd));
        for sub in cmd.get_subcommands().filter(|sub| sub.get_name() != "help") {
            walk(sub, format!("{path} {}", sub.get_name()).trim_start(), out);
        }
    }
    let mut out = Vec::new();
    walk(root, "", &mut out);
    out
}

/// The listed default of `arg` under the subcommand at `path`.
pub fn listed_default(path: &str, arg: &Arg) -> Option<&'static FlagDefault> {
    let name = flag_row(arg).flag;
    arg_defaults()
        .iter()
        .find(|entry| entry.path == path && entry.arg == name)
        .map(|entry| &entry.default)
}

/// The entries of one subcommand, as the shared renderer takes them.
fn documented(path: &str) -> Vec<DocumentedDefault> {
    arg_defaults()
        .iter()
        .filter(|entry| entry.path == path)
        .filter_map(|entry| {
            Some(DocumentedDefault::Flag {
                long: entry.arg.strip_prefix("--")?,
                default: entry.default.clone(),
            })
        })
        .collect()
}

/// How the page and the manifest spell a clap default that is the empty string.
const EMPTY_STRING: &str = "\"\"";

/// The table of one subcommand.
fn render_table(path: &str, cmd: &Command) -> String {
    let documented = documented(path);
    let mut table = render_flags_block_with_defaults(cmd, &documented);
    for arg in user_args(cmd) {
        let cell = match default_cell(arg, &documented) {
            Some(DefaultCell::Clap(text)) if text.is_empty() => format!("`{EMPTY_STRING}`"),
            Some(_) => continue,
            None => match listed_default(path, arg) {
                Some(FlagDefault::Resolved { value, .. }) => {
                    format!("`{}` (resolved at startup)", value.human())
                }
                Some(FlagDefault::Derived) => "derived".to_string(),
                Some(FlagDefault::Unset) => "none".to_string(),
                None => continue,
            },
        };
        let row = flag_row(arg);
        let env = match row.env.as_str() {
            "" => String::new(),
            env => format!("`{env}`"),
        };
        let start = format!("| `{}` | {env} |", row.flag);
        table = table.replace(&format!("{start}  |"), &format!("{start} {cell} |"));
    }
    table
}

/// The generated block of the page: the global flags, then one heading and one
/// table per subcommand.
pub fn render_page_block(root: &Command) -> String {
    let mut out = String::new();
    for (path, cmd) in command_tree(root) {
        if path.is_empty() {
            out.push_str("## Global flags\n\n");
        } else {
            let level = "#".repeat((path.split(' ').count() + 1).min(6));
            let _ = writeln!(out, "{level} {path}\n");
            let about = cmd.get_about().map(ToString::to_string).unwrap_or_default();
            if let Some(first) = about.lines().next().filter(|line| !line.is_empty()) {
                let _ = writeln!(out, "{first}\n");
            }
        }
        if user_args(cmd).next().is_none() {
            out.push_str("_No flags._\n\n");
        } else {
            out.push_str(&render_table(&path, cmd));
            out.push('\n');
        }
    }
    out
}

/// The manifest: a `cli:<path>:<argument>` row for each argument whose cell
/// states a value, and a `const:` row for each named constant.
pub fn render_defaults_manifest(root: &Command) -> String {
    let mut rows = constant_manifest_rows(constants());
    for (path, cmd) in command_tree(root) {
        let prefix = format!("cli:{path}:");
        rows.extend(flag_manifest_rows(&prefix, cmd, &documented(&path)));
        rows.extend(
            user_args(cmd)
                .filter(|arg| arg.get_long().is_none())
                .filter_map(|arg| match listed_default(&path, arg)? {
                    FlagDefault::Resolved { value, source } => Some(ManifestRow {
                        key: format!("{prefix}{}", flag_row(arg).flag),
                        value: value.clone(),
                        source: source.clone(),
                    }),
                    FlagDefault::Derived | FlagDefault::Unset => None,
                }),
        );
    }
    for row in &mut rows {
        if row.value.manifest_value().is_empty() {
            row.value = DefaultValue::text(EMPTY_STRING);
        }
    }
    render_manifest(rows)
}
