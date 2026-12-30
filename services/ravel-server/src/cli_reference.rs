//! Render the command-line reference tables for `ravel-server` and
//! `ravel-cli` from their `clap::Command` definitions (ADR-1040 decision 4).
//!
//! This module is the single source of the table format shared by both
//! crates' `cli_reference_is_current` tests: `ravel-server` renders its one
//! flat table with [`render_flags_block`], and `ravel-cli` walks its
//! subcommand tree with [`render_command_tree_block`]. Both use [`splice`] to
//! replace only the content between the generated markers, leaving each page's
//! hand-written preamble untouched.
//!
//! The tables are rendered from the command definition, never from a built
//! binary's `--help`: help output wraps to terminal width, which would make
//! the comparison non-deterministic.

use std::fmt::Write as _;
use std::time::Duration;

use clap::{Arg, ArgAction, Command};

/// Opening marker for the generated block. The generator rewrites everything
/// between this and [`END_MARKER`]; the preamble above stays hand-written.
pub const BEGIN_MARKER: &str = "<!-- BEGIN GENERATED FLAGS -->";
/// Closing marker for the generated block.
pub const END_MARKER: &str = "<!-- END GENERATED FLAGS -->";

/// One rendered row of a flag table.
pub struct FlagRow {
    /// The flag column: `--long` for an option, `<VALUE>` for a positional.
    pub flag: String,
    /// The `RAVEL_*` environment variable, empty when the flag has none.
    pub env: String,
    /// The default value clap reports, empty when there is none.
    pub default: String,
    /// The first line of the flag's help text.
    pub help: String,
}

/// Whether an argument is one the binary defines, as opposed to clap's
/// auto-generated `--help`/`--version`, which are not part of the reference.
/// Decided by the argument's action, not its id: a subcommand argument whose
/// id is `version` (`compat activate --version`) is the binary's own.
fn is_user_arg(arg: &Arg) -> bool {
    !matches!(
        arg.get_action(),
        ArgAction::Help | ArgAction::HelpShort | ArgAction::HelpLong | ArgAction::Version
    )
}

/// The user-defined arguments of a single command, excluding clap's
/// auto-generated `help`/`version`. Both the renderer and the tests count
/// through this, so a row count derived from it is the argument count from the
/// command definition rather than a re-count of rendered text.
pub fn user_args(cmd: &Command) -> impl Iterator<Item = &Arg> {
    cmd.get_arguments().filter(|arg| is_user_arg(arg))
}

/// The flag column for one argument.
fn flag_name(arg: &Arg) -> String {
    if let Some(long) = arg.get_long() {
        format!("--{long}")
    } else {
        let name = arg
            .get_value_names()
            .and_then(|names| names.first())
            .map(|name| name.to_string())
            .unwrap_or_else(|| arg.get_id().as_str().to_uppercase());
        format!("<{name}>")
    }
}

/// The first line of a possibly multi-line string.
fn first_line(text: &str) -> &str {
    text.lines().next().unwrap_or("")
}

/// Escape a table cell so a `|` or newline in help text cannot split the row.
fn escape_cell(cell: &str) -> String {
    cell.replace('\\', "\\\\")
        .replace('\n', " ")
        .replace('|', "\\|")
}

/// Build the row for one argument from its clap accessors.
pub fn flag_row(arg: &Arg) -> FlagRow {
    let env = arg
        .get_env()
        .map(|env| env.to_string_lossy().into_owned())
        .unwrap_or_default();
    let default = arg
        .get_default_values()
        .iter()
        .map(|value| value.to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join(", ");
    let help = arg
        .get_help()
        .map(|help| help.to_string())
        .unwrap_or_default();
    FlagRow {
        flag: flag_name(arg),
        env,
        default,
        help: first_line(&help).to_string(),
    }
}

/// A monospace cell, or an empty cell when the value is empty. A value that
/// itself contains a backtick is fenced with a run of backticks one longer than
/// the longest run inside it and padded with spaces (CommonMark), so the inner
/// backtick cannot terminate the code span and split the table cell.
fn code_cell(value: &str) -> String {
    if value.is_empty() {
        return String::new();
    }
    let escaped = escape_cell(value);
    if escaped.contains('`') {
        let longest = escaped.split(|c| c != '`').map(str::len).max().unwrap_or(0);
        let fence = "`".repeat(longest + 1);
        format!("{fence} {escaped} {fence}")
    } else {
        format!("`{escaped}`")
    }
}

/// Render a set of arguments as one markdown table sorted by flag name. Every
/// data row's flag cell opens with a backtick, which the tests rely on to
/// count rows unambiguously against the header and separator lines.
fn render_table(args: &[&Arg]) -> String {
    let mut rows: Vec<FlagRow> = args.iter().map(|arg| flag_row(arg)).collect();
    rows.sort_by(|a, b| a.flag.cmp(&b.flag));

    let mut out = String::new();
    out.push_str("| Flag | Environment variable | Default | Help |\n");
    out.push_str("| --- | --- | --- | --- |\n");
    for row in &rows {
        let _ = writeln!(
            out,
            "| {} | {} | {} | {} |",
            code_cell(&row.flag),
            code_cell(&row.env),
            code_cell(&row.default),
            escape_cell(&row.help),
        );
    }
    out
}

/// Render `ravel-server`'s single flat table: one row per argument, sorted by
/// flag name. The returned block ends with a newline and is meant to sit
/// between [`BEGIN_MARKER`] and [`END_MARKER`].
pub fn render_flags_block(cmd: &Command) -> String {
    let args: Vec<&Arg> = user_args(cmd).collect();
    render_table(&args)
}

/// Render `ravel-cli`'s subcommand-structured reference: a table for the global
/// flags, then one heading and table per subcommand, walking the tree rather
/// than naming the subcommands. The returned block ends with a newline.
pub fn render_command_tree_block(cmd: &Command) -> String {
    let mut out = String::new();

    out.push_str("## Global flags\n\n");
    let global: Vec<&Arg> = user_args(cmd).collect();
    push_command_table(&mut out, &global);

    walk_subcommands(cmd, &[], &mut out);
    out
}

/// Append a command's table, or a placeholder line when it has no flags, so a
/// subcommand that only groups further subcommands still appears.
fn push_command_table(out: &mut String, args: &[&Arg]) {
    if args.is_empty() {
        out.push_str("_No flags._\n\n");
    } else {
        out.push_str(&render_table(args));
        out.push('\n');
    }
}

/// Depth-first walk of the subcommand tree, emitting one heading and table per
/// subcommand. `path` is the chain of subcommand names above `cmd`.
fn walk_subcommands(cmd: &Command, path: &[String], out: &mut String) {
    for sub in cmd.get_subcommands() {
        // clap's generated `help` subcommand is not part of the reference.
        if sub.get_name() == "help" {
            continue;
        }
        let mut sub_path = path.to_vec();
        sub_path.push(sub.get_name().to_string());

        let level = "#".repeat((sub_path.len() + 1).min(6));
        let _ = writeln!(out, "{level} {}\n", sub_path.join(" "));
        if let Some(about) = sub.get_about() {
            let about = about.to_string();
            let first = first_line(&about);
            if !first.is_empty() {
                let _ = writeln!(out, "{first}\n");
            }
        }

        let args: Vec<&Arg> = user_args(sub).collect();
        push_command_table(out, &args);

        walk_subcommands(sub, &sub_path, out);
    }
}

/// Replace the content between [`BEGIN_MARKER`] and [`END_MARKER`] in `doc`
/// with `block`, leaving the hand-written preamble and everything after the
/// end marker untouched. Returns `None` when either marker is absent.
pub fn splice(doc: &str, block: &str) -> Option<String> {
    let begin = doc.find(BEGIN_MARKER)?;
    let after_begin = begin + BEGIN_MARKER.len();
    let end = doc[after_begin..].find(END_MARKER)? + after_begin;

    let mut out = String::with_capacity(doc.len() + block.len());
    out.push_str(&doc[..after_begin]);
    out.push('\n');
    out.push_str(block);
    out.push_str(&doc[end..]);
    Some(out)
}

/// Count the data rows across every table in a rendered block. A data row is
/// the only line whose flag cell opens with a backtick, so this never counts a
/// header or separator line.
pub fn count_data_rows(block: &str) -> usize {
    block.lines().filter(|line| line.starts_with("| `")).count()
}

/// A default in one base unit per kind, so two defaults of a kind compare as
/// integers (ADR-5696 decision 1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DefaultValue {
    /// A duration, in nanoseconds.
    DurationNs(i128),
    /// A size, in bytes.
    Bytes(i128),
    /// A plain count.
    Count(i128),
    /// A ratio, in parts per million.
    RatioPpm(i128),
    /// A default that is not a number: an address, an enum word, a path.
    Text(String),
}

/// Binary byte units, largest first.
const BINARY_SIZES: [(&str, i128); 4] = [
    ("TiB", 1 << 40),
    ("GiB", 1 << 30),
    ("MiB", 1 << 20),
    ("KiB", 1 << 10),
];

/// Decimal byte units, largest first.
const DECIMAL_SIZES: [(&str, i128); 4] = [
    ("TB", 1_000_000_000_000),
    ("GB", 1_000_000_000),
    ("MB", 1_000_000),
    ("kB", 1_000),
];

const NS_PER_MS: i128 = 1_000_000;
const NS_PER_SEC: i128 = 1_000 * NS_PER_MS;
const NS_PER_HOUR: i128 = 3_600 * NS_PER_SEC;
const NS_PER_DAY: i128 = 24 * NS_PER_HOUR;
const PPM_PER_ONE: i128 = 1_000_000;

fn widen<T: TryInto<i128>>(value: T) -> i128 {
    value.try_into().unwrap_or(i128::MAX)
}

impl DefaultValue {
    pub fn duration(value: Duration) -> Self {
        DefaultValue::DurationNs(widen(value.as_nanos()))
    }

    pub fn duration_ns<T: TryInto<i128>>(value: T) -> Self {
        DefaultValue::DurationNs(widen(value))
    }

    pub fn bytes<T: TryInto<i128>>(value: T) -> Self {
        DefaultValue::Bytes(widen(value))
    }

    pub fn count<T: TryInto<i128>>(value: T) -> Self {
        DefaultValue::Count(widen(value))
    }

    pub fn text(value: impl Into<String>) -> Self {
        DefaultValue::Text(value.into())
    }

    /// The `unit` column of the manifest.
    pub fn unit(&self) -> &'static str {
        match self {
            DefaultValue::DurationNs(_) => "ns",
            DefaultValue::Bytes(_) => "bytes",
            DefaultValue::Count(_) => "count",
            DefaultValue::RatioPpm(_) => "ppm",
            DefaultValue::Text(_) => "text",
        }
    }

    /// The `value` column of the manifest: the base-unit integer, or the text.
    pub fn manifest_value(&self) -> String {
        match self {
            DefaultValue::DurationNs(n)
            | DefaultValue::Bytes(n)
            | DefaultValue::Count(n)
            | DefaultValue::RatioPpm(n) => n.to_string(),
            DefaultValue::Text(text) => text.clone(),
        }
    }

    /// The value as a person reads it. A size takes the largest binary unit it
    /// is a whole number of, then the largest such decimal unit, then bytes.
    pub fn human(&self) -> String {
        match self {
            DefaultValue::DurationNs(ns) => human_duration(*ns),
            DefaultValue::Bytes(bytes) => human_size(*bytes),
            DefaultValue::Count(n) => n.to_string(),
            DefaultValue::RatioPpm(ppm) => format!("{ppm} ppm"),
            DefaultValue::Text(text) => text.clone(),
        }
    }

    /// The value of a clap default, given its text. A bare integer carries no
    /// unit of its own, so the flag's value name (its long name in capitals
    /// unless one is set) supplies it: `--fold-interval-secs 300` is 300
    /// seconds and `BYTES` is a size.
    pub fn of_clap_default(arg: &Arg, text: &str) -> Self {
        if let Ok(n) = text.parse::<i128>() {
            return match value_name_scale(arg) {
                Some(Scale::DurationNs(ns)) => DefaultValue::DurationNs(n.saturating_mul(ns)),
                Some(Scale::Bytes) => DefaultValue::Bytes(n),
                Some(Scale::Ppm) => DefaultValue::RatioPpm(n),
                None => DefaultValue::Count(n),
            };
        }
        if let Some(ppm) = parse_decimal_ppm(text) {
            return DefaultValue::RatioPpm(ppm);
        }
        if let Some(bytes) = parse_size(text) {
            return DefaultValue::Bytes(bytes);
        }
        match humantime::parse_duration(text) {
            Ok(duration) => DefaultValue::duration(duration),
            Err(_) => DefaultValue::text(text),
        }
    }
}

/// The unit a flag's value name gives its bare integers.
enum Scale {
    DurationNs(i128),
    Bytes,
    Ppm,
}

fn value_name_scale(arg: &Arg) -> Option<Scale> {
    let name = arg
        .get_value_names()
        .and_then(|names| names.first())
        .map(|name| name.to_string())
        .unwrap_or_else(|| arg.get_id().as_str().to_string());
    name.split(['_', '-'])
        .find_map(|word| match word.to_ascii_uppercase().as_str() {
            "SECS" | "SECONDS" => Some(Scale::DurationNs(NS_PER_SEC)),
            "MS" => Some(Scale::DurationNs(NS_PER_MS)),
            "BYTES" => Some(Scale::Bytes),
            "PPM" => Some(Scale::Ppm),
            _ => None,
        })
}

/// A decimal fraction (`0.375`) in parts per million, or `None` when the text
/// is not one or needs more than six decimal places.
fn parse_decimal_ppm(text: &str) -> Option<i128> {
    let (whole, fraction) = text.split_once('.')?;
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    if !digits(whole) || !digits(fraction) || fraction.len() > 6 {
        return None;
    }
    let whole: i128 = whole.parse().ok()?;
    let fraction: i128 = format!("{fraction:0<6}").parse().ok()?;
    whole.checked_mul(PPM_PER_ONE)?.checked_add(fraction)
}

/// A whole number with a byte unit (`64MiB`, `5 GB`).
fn parse_size(text: &str) -> Option<i128> {
    BINARY_SIZES
        .iter()
        .chain(&DECIMAL_SIZES)
        .find_map(|(unit, scale)| {
            let number = text.strip_suffix(unit)?.trim_end();
            number.parse::<i128>().ok()?.checked_mul(*scale)
        })
}

fn human_size(bytes: i128) -> String {
    BINARY_SIZES
        .iter()
        .chain(&DECIMAL_SIZES)
        .find(|(_, scale)| bytes != 0 && bytes % scale == 0)
        .map(|(unit, scale)| format!("{} {unit}", bytes / scale))
        .unwrap_or_else(|| format!("{bytes} B"))
}

fn human_duration(ns: i128) -> String {
    if ns <= 0 {
        return format!("{ns}ns");
    }
    if ns > NS_PER_DAY && ns % NS_PER_DAY == 0 {
        return format!("{}d", ns / NS_PER_DAY);
    }
    let mut rest = ns;
    let mut parts = Vec::new();
    for (unit, scale) in [
        ("h", NS_PER_HOUR),
        ("m", 60 * NS_PER_SEC),
        ("s", NS_PER_SEC),
        ("ms", NS_PER_MS),
        ("us", 1_000),
        ("ns", 1),
    ] {
        if rest >= scale {
            parts.push(format!("{}{unit}", rest / scale));
            rest %= scale;
        }
    }
    parts.join(" ")
}

/// How a flag with no clap default behaves when it is omitted. A switch and a
/// required flag have no entry: the clap definition decides those.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FlagDefault {
    /// Startup resolves the omitted flag to this value, read from `source`.
    Resolved {
        value: DefaultValue,
        /// The Rust path the value is read from.
        source: String,
    },
    /// Computed at run time from the host or from other flags. The flag's help
    /// states the rule.
    Derived,
    /// Omitting the flag leaves the setting unset.
    Unset,
}

/// One entry of a binary's `documented_defaults()` list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DocumentedDefault {
    /// The default of a flag that has none in clap.
    Flag {
        /// The flag's long name, without the dashes.
        long: &'static str,
        default: FlagDefault,
    },
    /// A default a document states that is not a flag default. Its manifest
    /// key is `const:NAME`.
    Constant {
        name: &'static str,
        value: DefaultValue,
        /// The Rust path the value is read from.
        source: String,
    },
}

/// What the Default cell of a flag table says about one argument.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DefaultCell {
    /// The default clap reports, as its text.
    Clap(String),
    /// A flag that takes no value and is off unless given.
    Switch,
    /// A flag that must be given.
    Required,
    /// The value startup resolves an omitted flag to, and its source.
    Resolved { value: DefaultValue, source: String },
    /// Computed at run time; the help states the rule.
    Derived,
    /// No default.
    Unset,
}

impl DefaultCell {
    fn render(&self) -> String {
        match self {
            DefaultCell::Clap(text) => code_cell(text),
            DefaultCell::Switch => "off".to_string(),
            DefaultCell::Required => "required".to_string(),
            DefaultCell::Resolved { value, .. } => {
                format!("{} (resolved at startup)", code_cell(&value.human()))
            }
            DefaultCell::Derived => "derived".to_string(),
            DefaultCell::Unset => "none".to_string(),
        }
    }
}

/// The Default cell of `arg`, or `None` when clap does not decide it and
/// `documented` does not list the flag. There is no fallback word: an unlisted
/// flag renders blank, which the reference tests refuse.
pub fn default_cell(arg: &Arg, documented: &[DocumentedDefault]) -> Option<DefaultCell> {
    if !arg.get_action().takes_values() {
        return Some(DefaultCell::Switch);
    }
    if !arg.get_default_values().is_empty() {
        return Some(DefaultCell::Clap(flag_row(arg).default));
    }
    if arg.is_required_set() {
        return Some(DefaultCell::Required);
    }
    let long = arg.get_long()?;
    documented.iter().find_map(|entry| match entry {
        DocumentedDefault::Flag {
            long: listed,
            default,
        } if *listed == long => Some(match default {
            FlagDefault::Resolved { value, source } => DefaultCell::Resolved {
                value: value.clone(),
                source: source.clone(),
            },
            FlagDefault::Derived => DefaultCell::Derived,
            FlagDefault::Unset => DefaultCell::Unset,
        }),
        _ => None,
    })
}

/// [`render_flags_block`] with the Default cell taken from [`default_cell`], so
/// no cell is blank when `documented` lists every flag it has to.
pub fn render_flags_block_with_defaults(cmd: &Command, documented: &[DocumentedDefault]) -> String {
    let mut args: Vec<&Arg> = user_args(cmd).collect();
    args.sort_by_key(|arg| flag_name(arg));

    let mut out = String::new();
    out.push_str("| Flag | Environment variable | Default | Help |\n");
    out.push_str("| --- | --- | --- | --- |\n");
    for arg in args {
        let row = flag_row(arg);
        let default = default_cell(arg, documented)
            .map(|cell| cell.render())
            .unwrap_or_default();
        let _ = writeln!(
            out,
            "| {} | {} | {default} | {} |",
            code_cell(&row.flag),
            code_cell(&row.env),
            escape_cell(&row.help),
        );
    }
    out
}

/// One row of a defaults manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestRow {
    /// `server:--flag`, `cli:<subcommand>:--flag` or `const:NAME`.
    pub key: String,
    pub value: DefaultValue,
    /// The Rust path of the constant, or `clap` for a literal clap default.
    pub source: String,
}

/// The manifest rows of one command's flags, keyed `<key_prefix>--flag`
/// (`server:` for `ravel-server`). Only a flag whose cell states a value has a
/// row.
pub fn flag_manifest_rows(
    key_prefix: &str,
    cmd: &Command,
    documented: &[DocumentedDefault],
) -> Vec<ManifestRow> {
    user_args(cmd)
        .filter_map(|arg| {
            let (value, source) = match default_cell(arg, documented)? {
                DefaultCell::Clap(text) => (
                    DefaultValue::of_clap_default(arg, &text),
                    "clap".to_string(),
                ),
                DefaultCell::Resolved { value, source } => (value, source),
                DefaultCell::Switch
                | DefaultCell::Required
                | DefaultCell::Derived
                | DefaultCell::Unset => return None,
            };
            Some(ManifestRow {
                key: format!("{key_prefix}{}", flag_name(arg)),
                value,
                source,
            })
        })
        .collect()
}

/// The manifest rows of the `const:NAME` entries.
pub fn constant_manifest_rows(documented: &[DocumentedDefault]) -> Vec<ManifestRow> {
    documented
        .iter()
        .filter_map(|entry| match entry {
            DocumentedDefault::Constant {
                name,
                value,
                source,
            } => Some(ManifestRow {
                key: format!("const:{name}"),
                value: value.clone(),
                source: source.clone(),
            }),
            DocumentedDefault::Flag { .. } => None,
        })
        .collect()
}

/// Render a defaults manifest: a header line, then one tab-separated line per
/// row, sorted by key.
pub fn render_manifest(mut rows: Vec<ManifestRow>) -> String {
    rows.sort_by(|a, b| a.key.cmp(&b.key));
    let mut out = String::from("key\tvalue\tunit\tsource\n");
    for row in &rows {
        let _ = writeln!(
            out,
            "{}\t{}\t{}\t{}",
            row.key,
            row.value.manifest_value(),
            row.value.unit(),
            row.source
        );
    }
    out
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used)]

    use super::*;

    /// A bare integer takes its unit from the value name; text with its own
    /// unit keeps it; anything else stays text.
    #[test]
    fn clap_defaults_normalise_to_one_base_unit_per_kind() {
        let named = |name: &'static str| Arg::new("x").long("x").value_name(name);
        for (name, text, value, unit) in [
            ("FOLD_INTERVAL_SECS", "300", "300000000000", "ns"),
            ("SECONDS", "60", "60000000000", "ns"),
            ("MS", "100", "100000000", "ns"),
            ("BYTES", "1048576", "1048576", "bytes"),
            ("PPM", "10000", "10000", "ppm"),
            ("N", "64", "64", "count"),
            ("FRACTION", "0.375", "375000", "ppm"),
            ("FRACTION", "0.1234567", "0.1234567", "text"),
            ("SIZE", "2GiB", "2147483648", "bytes"),
            ("SIZE", "2 GB", "2000000000", "bytes"),
            ("DURATION", "1m 30s", "90000000000", "ns"),
            ("ADDR", "127.0.0.1:4318", "127.0.0.1:4318", "text"),
            ("MODE", "all", "all", "text"),
        ] {
            let parsed = DefaultValue::of_clap_default(&named(name), text);
            assert_eq!(
                (parsed.manifest_value().as_str(), parsed.unit()),
                (value, unit),
                "{name} {text}"
            );
        }
    }

    #[test]
    fn durations_render_in_whole_units() {
        for (secs, text) in [
            (90 * 86_400, "90d"),
            (86_400, "24h"),
            (25 * 3_600 + 300, "25h 5m"),
            (300, "5m"),
        ] {
            let value = DefaultValue::duration(Duration::from_secs(secs));
            assert_eq!(value.human(), text);
        }
        let short = DefaultValue::duration(Duration::from_millis(25));
        assert_eq!(short.human(), "25ms");
    }

    /// `required` and `off` follow from the clap definition, a flag that is
    /// neither and is not listed gets no cell, and only a stated value gets a
    /// manifest row.
    #[test]
    fn cells_and_manifest_rows_follow_the_definition_and_the_list() {
        let cmd = Command::new("tool")
            .arg(Arg::new("must").long("must").required(true))
            .arg(Arg::new("on").long("on").action(ArgAction::SetTrue))
            .arg(Arg::new("size").long("size").default_value("7"))
            .arg(Arg::new("listed").long("listed"))
            .arg(Arg::new("unlisted").long("unlisted"));
        let documented = [DocumentedDefault::Flag {
            long: "listed",
            default: FlagDefault::Unset,
        }];
        let cell = |long: &str| {
            let arg = user_args(&cmd)
                .find(|arg| arg.get_long() == Some(long))
                .expect("the flag is defined");
            default_cell(arg, &documented).map(|cell| cell.render())
        };
        assert_eq!(cell("must").as_deref(), Some("required"));
        assert_eq!(cell("on").as_deref(), Some("off"));
        assert_eq!(cell("size").as_deref(), Some("`7`"));
        assert_eq!(cell("listed").as_deref(), Some("none"));
        assert_eq!(cell("unlisted"), None);
        assert_eq!(
            render_manifest(flag_manifest_rows("t:", &cmd, &documented)),
            "key\tvalue\tunit\tsource\nt:--size\t7\tcount\tclap\n"
        );
    }

    /// A subcommand argument whose id is `version` is a row of the reference,
    /// while clap's own `--help` and `--version` are not. An id filter drops
    /// the subcommand's `--version`; a filter that keeps every argument lists
    /// clap's.
    #[test]
    fn a_subcommand_version_flag_is_a_row_and_clap_flags_are_not() {
        let mut cmd = Command::new("tool").version("1.0").subcommand(
            Command::new("activate").arg(
                Arg::new("version")
                    .long("version")
                    .action(ArgAction::Set)
                    .help("The version to activate"),
            ),
        );
        cmd.build();

        let root_ids: Vec<&str> = cmd
            .get_arguments()
            .map(|arg| arg.get_id().as_str())
            .collect();
        assert!(
            root_ids.contains(&"help") && root_ids.contains(&"version"),
            "clap generated its own flags: {root_ids:?}"
        );
        assert_eq!(user_args(&cmd).count(), 0);

        let activate = cmd
            .find_subcommand("activate")
            .expect("activate subcommand");
        let rows: Vec<String> = user_args(activate).map(flag_name).collect();
        assert_eq!(rows, vec!["--version".to_string()]);

        let block = render_command_tree_block(&cmd);
        assert!(
            block.contains("| `--version` |  |  | The version to activate |"),
            "{block}"
        );
        assert_eq!(count_data_rows(&block), 1, "{block}");
    }

    /// A value containing a backtick must render as one intact code-span cell:
    /// the fence widens past the inner backtick (double backticks with padding
    /// spaces) so the span cannot terminate early, while a `|` in the same value
    /// stays escaped so it cannot split the table row. Against the unchanged
    /// single-backtick renderer the `assert_eq!` below fails, because
    /// `code_cell` emitted `` `a`b\|c` `` and the inner backtick closed the span.
    #[test]
    fn code_cell_survives_a_backtick_and_a_pipe() {
        assert_eq!(code_cell("a`b|c"), "`` a`b\\|c ``");
    }
}
