//! `deploy/prometheus/ravel.rules.yaml` ships alert rules an operator loads
//! verbatim, and `deploy/grafana/dashboards-standalone/ravel.json` ships the
//! dashboard the same operator imports. Every Ravel metric name in either must name a
//! series Ravel really renders, or the rule matches nothing and the condition
//! it covers pages nobody, and the panel draws an empty graph that reads as a
//! quiet subsystem, both with no error at scrape time.
//!
//! The assertion is against a RENDERED `/metrics` body, obtained the way
//! `metrics_endpoint.rs` obtains one (an in-process server on `MemoryStore`,
//! scraped over HTTP), not against the string literals in
//! `services/ravel-server/src/metrics.rs`: a name that is declared in the
//! source but that nothing renders would pass a source scan and still leave
//! the shipped rule dead.
//!
//! Both tests here read the rule file through [`parse_rule_file`], which
//! builds its groups and rules as a structure and refuses any line it cannot
//! account for, rather than matching strings in the raw text. A corruption
//! that leaves the `- alert:` lines intact holds a string count at 44 while
//! Prometheus refuses the whole file and every alert in it goes dead, so the
//! count has to come off a parse to mean anything.
//!
//! The parse covers STRUCTURE: it refuses a line it cannot account for and a
//! key it does not know, but it reads a plain scalar as text. Two further
//! checks hold the values inside those scalars to the same standard
//! Prometheus applies on load: [`validate_duration`] checks every `for:`
//! value against Prometheus's duration grammar (one or more
//! `<number><unit>` pairs in descending unit order, no spaces, no
//! fractional numbers), and every `expr:` is parsed with Ravel's own PromQL
//! parser (`ravel_promql::complexity_guard::parse_guarded`). `for: 10
//! minutes` and an unbalanced bracket inside an `expr` block scalar each
//! parse as structure and are each caught by one of those two checks, the
//! same way Prometheus itself refuses them on load.
//!
//! `docs/guides/observability.md` reprints 17 of these rules in fenced `yaml`
//! blocks, to explain them in place. Those blocks are parsed the same way and
//! compared field by field against the shipped file, which is what keeps a
//! rename from updating one copy and leaving the other handing readers a dead
//! rule.
//!
//! The dashboard is read by parsing its JSON and walking every object that
//! carries a `targets` array, then extracting metric names from each target's
//! PromQL with [`target_metric_names`]. A panel target is an expression, not
//! a bare name, so the scan runs over that expression with its strings and
//! its template variables blanked out. Everything below the extraction (the
//! `ravel_*` token scanner, the rendered bodies, the `# TYPE` reading) is the
//! same code the rule file goes through: two extractors is how two shipped
//! files drift apart.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use ravel_object_store::StoreMetrics;
use ravel_object_store::memory::MemoryStore;
use ravel_promql::complexity_guard::parse_guarded;
use ravel_server::{FoldTaskConfig, Mode, ServerConfig};
use ravel_types::TenantId;

const TOKEN: &str = "testtoken";

/// The maintain-worker record keys `--mode maintain` requires (ADR-3130),
/// under a fixed test key; `None` in every other mode.
fn maintain_record_keys(mode: Mode) -> Option<ravel_maintain::worker_set::MaintainRecordKeys> {
    matches!(mode, Mode::Maintain).then(|| {
        ravel_maintain::worker_set::MaintainRecordKeys::from_file_keys(&[[0x5C; 32]])
            .expect("one maintain key")
    })
}

/// The shipped rule file, relative to this crate's manifest directory.
const RULES_FILE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../deploy/prometheus/ravel.rules.yaml"
);

/// The guide that reprints part of the shipped file in fenced `yaml` blocks.
const GUIDE_FILE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../docs/guides/observability.md"
);

/// Distinct `ravel_*` metric names the shipped rules reference, over every
/// parsed `expr` and every parsed annotation value.
///
/// Annotations count because one name reaches the set through them alone
/// (`ravel_declared_stats_drops_observed_total`, named by the annotation that
/// tells the responder where to look): a scan of the expressions by
/// themselves would drop it, and a rename of it would then go unnoticed.
///
/// A literal, not a figure derived from the same scan the assertions run over:
/// an extractor that silently matches nothing (a broken pattern, a path that
/// no longer resolves) would otherwise leave every assertion below passing
/// vacuously over an empty set. Adding a rule that names a new metric fails
/// here until this number is updated.
const EXPECTED_METRIC_NAMES: usize = 49;

/// Groups and alert rules in the shipped file, counted off the parsed
/// structure. Pinned for the same reason as the name count: a file that lost
/// a group, or a group that lost a rule, must fail rather than shrink the
/// scan. `deploy/README.md` states both figures.
const EXPECTED_GROUPS: usize = 10;
const EXPECTED_ALERTS: usize = 44;

/// Rules transcribed from a troubleshooting-table row that states no
/// duration, so they carry no `for:` and say so in an `as_documented`
/// annotation. `deploy/README.md` states this figure too.
const EXPECTED_ALERTS_WITHOUT_FOR: usize = 21;

/// Alerts whose `for:` value is checked against Prometheus's duration
/// grammar: every alert that carries one at all. Pinned for the same reason
/// as the other counts here: an extractor that silently walks past every
/// `for:` value (a field rename, a filter that matches nothing) would
/// otherwise leave the grammar check iterating an empty set and passing
/// while checking nothing.
const EXPECTED_FOR_VALUES_VALIDATED: usize = EXPECTED_ALERTS - EXPECTED_ALERTS_WITHOUT_FOR;

/// Alert expressions parsed with Ravel's own PromQL parser: every alert in
/// the file, none excluded. See `shipped_rule_for_and_expr_values_are_valid`
/// for what would have to change here if Ravel's parser ever refused a
/// construct Prometheus accepts.
const EXPECTED_EXPRS_PARSED: usize = EXPECTED_ALERTS;

/// The shipped Grafana dashboard over Ravel's own families.
///
/// `deploy/grafana/dashboards/ravel-overview.json` is deliberately not read
/// here: that one belongs to the quickstart and graphs the bundled
/// collector's host CPU, which is not a Ravel family at all.
const DASHBOARD_FILE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../deploy/grafana/dashboards-standalone/ravel.json"
);

/// The dashboard's shape, counted off the parsed JSON, and its distinct
/// `ravel_*` metric names.
///
/// Pinned as literals for the same reason [`EXPECTED_METRIC_NAMES`] is: a
/// walk that finds no panel (a renamed key, a path that stopped resolving, a
/// nesting shape the walk does not descend into) would otherwise leave the
/// per-name assertion below iterating an empty set and passing while checking
/// nothing. `deploy/README.md` states the row and name figures.
const EXPECTED_DASHBOARD_ROWS: usize = 6;
const EXPECTED_DASHBOARD_PANELS: usize = 39;
const EXPECTED_DASHBOARD_TARGETS: usize = 128;
const EXPECTED_DASHBOARD_METRIC_NAMES: usize = 131;

/// Families the dashboard graphs that no shipped rule alerts on.
///
/// Expected, and the reason the dashboard is not just a picture of the rule
/// file: most of what an operator reads during an incident (cache hit ratios,
/// planner estimates against actuals, store bytes by operation) is context no
/// threshold should page on. The complement is asserted in the other
/// direction: every name the rule file alerts on is graphed somewhere here,
/// so a page always has a panel to land on.
const EXPECTED_DASHBOARD_ONLY_NAMES: usize = 82;

/// Fenced `yaml` blocks in the guide, and the alert rules they hold between
/// them. Pinned so that an extractor that matches no block, or a block that
/// stops holding rules, fails here rather than leaving the per-alert
/// comparison below iterating an empty set.
const EXPECTED_GUIDE_BLOCKS: usize = 8;
const EXPECTED_GUIDE_ALERTS: usize = 17;

/// The sentence that introduces the guide's Markdown table of the maintain
/// worker alerts, and that table's header row. The table is found by these
/// two, not by line number.
const GUIDE_TABLE_INTRO: &str = "shipped rules read the worker figures";
const GUIDE_TABLE_HEADER: &str = "| Alert | Condition | Severity | Runbook |";

/// Rows of that table, each compared with the shipped rule of its name.
/// Pinned so that a table that stops parsing, or loses a row, fails rather
/// than leaving the comparison iterating an empty set.
const EXPECTED_GUIDE_TABLE_ALERTS: usize = 5;

/// Where the guide lives relative to the repository root, which is what a
/// rule's `runbook` annotation is relative to. A link in the guide is
/// relative to this directory.
const GUIDE_DIR: &str = "docs/guides/";

/// One tenant, one trivially valid PromQL rule. Enough for `alerting::spawn`
/// to build an evaluator, which is what puts the whole `ravel_alert_*` family
/// on the exposition: a process that configured no alerting omits the family
/// by design, so a default test server cannot prove those names render.
const ALERT_RULES_JSON: &str = r#"{
  "rules": [
    {
      "tenant": "acme",
      "rule_id": "shipped-rules-probe",
      "promql": "up",
      "condition": { "type": "threshold", "op": "gt", "value": 0.9 }
    }
  ]
}"#;

// ---------------------------------------------------------------------------
// A reader for the block-mapping subset a Prometheus rule file is written in.
// ---------------------------------------------------------------------------

/// A parsed node. The subset has no flow collections, no anchors, no tags and
/// no multi-document streams, so these three cases cover it.
#[derive(Debug)]
enum Value {
    Scalar(String),
    Mapping(Vec<(String, Value)>),
    Sequence(Vec<Value>),
}

/// One `- alert:` rule, with the fields the shipped file and the guide both
/// write.
#[derive(Debug)]
struct AlertRule {
    name: String,
    expr: String,
    /// The `for:` duration, absent on a rule transcribed from a source that
    /// states none.
    fires_after: Option<String>,
    labels: BTreeMap<String, String>,
    annotations: BTreeMap<String, String>,
}

#[derive(Debug)]
struct RuleGroup {
    name: String,
    rules: Vec<AlertRule>,
}

fn indent_of(line: &str) -> usize {
    line.len() - line.trim_start_matches(' ').len()
}

/// Splits `alert: RavelFoo` into its key and the text after the colon.
///
/// Returns `None` for anything that is not a mapping key, which is what turns
/// a spliced line into a parse failure rather than into text the reader walks
/// past.
fn split_key(content: &str) -> Option<(String, String)> {
    let colon = content.find(':')?;
    let key = &content[..colon];
    if key.is_empty()
        || !key
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
    {
        return None;
    }
    let after = &content[colon + 1..];
    if !after.is_empty() && !after.starts_with(' ') {
        return None;
    }
    Some((key.to_string(), after.trim().to_string()))
}

/// The value of a plain (unquoted, single-line) scalar.
///
/// A `#` preceded by a space opens a comment, which is why the `runbook:`
/// values keep their `#section` anchors: nothing there has a space before the
/// `#`.
fn plain_scalar(text: &str) -> Result<String, String> {
    let value = match text.find(" #") {
        Some(cut) => text[..cut].trim_end(),
        None => text,
    };
    let first = value
        .chars()
        .next()
        .ok_or_else(|| "a key was given an empty value".to_string())?;
    if matches!(first, '[' | '{' | '&' | '*' | '!' | '%' | '@' | '`') {
        return Err(format!(
            "{value:?} opens a YAML construct this reader does not accept"
        ));
    }
    if first == '"' || first == '\'' {
        if value.len() < 2 || !value.ends_with(first) {
            return Err(format!("{value:?} opens a quote that is never closed"));
        }
        return Ok(value[1..value.len() - 1].to_string());
    }
    Ok(value.to_string())
}

struct Reader {
    lines: Vec<String>,
    at: usize,
}

impl Reader {
    fn new(text: &str) -> Self {
        Reader {
            lines: text.lines().map(str::to_string).collect(),
            at: 0,
        }
    }

    fn line_no(&self) -> usize {
        self.at + 1
    }

    fn skip_ignorable(&mut self) {
        while let Some(line) = self.lines.get(self.at) {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                self.at += 1;
            } else {
                break;
            }
        }
    }

    /// Indentation and content of the next significant line, left in place.
    fn peek(&mut self) -> Option<(usize, String)> {
        self.skip_ignorable();
        let line = self.lines.get(self.at)?;
        let indent = indent_of(line);
        Some((indent, line[indent..].trim_end().to_string()))
    }

    /// Reads the mapping whose keys sit at `indent`, stopping at the first
    /// significant line that is shallower or is a sequence item.
    fn parse_mapping(&mut self, indent: usize) -> Result<Vec<(String, Value)>, String> {
        let mut entries: Vec<(String, Value)> = Vec::new();
        while let Some((line_indent, content)) = self.peek() {
            if line_indent < indent {
                break;
            }
            if line_indent > indent {
                return Err(format!(
                    "line {}: indented {line_indent} where a key at column {indent} was expected",
                    self.line_no()
                ));
            }
            if content.starts_with("- ") {
                break;
            }
            let key_line = self.line_no();
            let (key, after) = split_key(&content).ok_or_else(|| {
                format!("line {key_line}: this is not a mapping key: {content:?}")
            })?;
            if entries.iter().any(|(seen, _)| *seen == key) {
                return Err(format!("line {key_line}: duplicate key {key:?}"));
            }
            self.at += 1;
            let value = self.parse_value(indent, &after, key_line)?;
            entries.push((key, value));
        }
        Ok(entries)
    }

    /// Reads the sequence whose `- ` markers sit at `indent`. Every item in
    /// this subset is a mapping.
    fn parse_sequence(&mut self, indent: usize) -> Result<Vec<Value>, String> {
        let mut items = Vec::new();
        while let Some((line_indent, content)) = self.peek() {
            if line_indent < indent {
                break;
            }
            if line_indent > indent {
                return Err(format!(
                    "line {}: indented {line_indent} where a sequence item at column {indent} \
                     was expected",
                    self.line_no()
                ));
            }
            if !content.starts_with("- ") {
                return Err(format!(
                    "line {}: this is not a sequence item: {content:?}",
                    self.line_no()
                ));
            }
            self.lines[self.at].replace_range(indent..indent + 2, "  ");
            items.push(Value::Mapping(self.parse_mapping(indent + 2)?));
        }
        Ok(items)
    }

    fn parse_value(
        &mut self,
        key_indent: usize,
        after: &str,
        key_line: usize,
    ) -> Result<Value, String> {
        if after.is_empty() {
            let child = self
                .peek()
                .filter(|(child_indent, _)| *child_indent > key_indent);
            let Some((child_indent, content)) = child else {
                return Err(format!("line {key_line}: this key opens nothing below it"));
            };
            return if content.starts_with("- ") {
                Ok(Value::Sequence(self.parse_sequence(child_indent)?))
            } else {
                Ok(Value::Mapping(self.parse_mapping(child_indent)?))
            };
        }
        if matches!(after, "|" | "|-" | ">" | ">-") {
            return Ok(Value::Scalar(self.parse_block_scalar(key_indent, after)?));
        }
        Ok(Value::Scalar(
            plain_scalar(after).map_err(|e| format!("line {key_line}: {e}"))?,
        ))
    }

    /// Reads the block scalar a `|`, `|-`, `>` or `>-` header opened: every
    /// following line indented past the key, dedented by the least of their
    /// indents.
    ///
    /// A literal block joins those lines with newlines. A folded one joins
    /// them with spaces, and refuses a blank or a more-indented line, since
    /// those fold by rules this reader does not implement and must not be
    /// guessed at.
    fn parse_block_scalar(&mut self, key_indent: usize, style: &str) -> Result<String, String> {
        let opened_at = self.line_no();
        let mut raw: Vec<String> = Vec::new();
        while let Some(line) = self.lines.get(self.at) {
            if line.trim().is_empty() {
                raw.push(String::new());
                self.at += 1;
                continue;
            }
            if indent_of(line) <= key_indent {
                break;
            }
            raw.push(line.trim_end().to_string());
            self.at += 1;
        }
        while raw.last().is_some_and(String::is_empty) {
            raw.pop();
            self.at -= 1;
        }
        if raw.is_empty() {
            return Err(format!(
                "line {opened_at}: this block scalar has no content"
            ));
        }
        let base = raw
            .iter()
            .filter(|line| !line.is_empty())
            .map(|line| indent_of(line))
            .min()
            .unwrap_or(0);
        let body: Vec<String> = raw
            .iter()
            .map(|line| {
                if line.is_empty() {
                    String::new()
                } else {
                    line[base..].to_string()
                }
            })
            .collect();
        if style.starts_with('>') {
            if body
                .iter()
                .any(|line| line.is_empty() || indent_of(line) > 0)
            {
                return Err(format!(
                    "line {opened_at}: this folded block scalar has a blank or a more-indented \
                     line, which this reader does not fold"
                ));
            }
            return Ok(body.join(" "));
        }
        Ok(body.join("\n"))
    }
}

fn scalar(value: &Value, key: &str) -> Result<String, String> {
    match value {
        Value::Scalar(text) => Ok(text.clone()),
        _ => Err(format!("`{key}` must hold a scalar")),
    }
}

fn scalar_map(value: &Value, key: &str) -> Result<BTreeMap<String, String>, String> {
    let Value::Mapping(entries) = value else {
        return Err(format!("`{key}` must hold a mapping"));
    };
    entries
        .iter()
        .map(|(name, held)| Ok((name.clone(), scalar(held, name)?)))
        .collect()
}

fn build_rule(fields: &[(String, Value)]) -> Result<AlertRule, String> {
    let mut name = None;
    let mut expr = None;
    let mut fires_after = None;
    let mut labels = BTreeMap::new();
    let mut annotations = BTreeMap::new();
    for (key, value) in fields {
        match key.as_str() {
            "alert" => name = Some(scalar(value, "alert")?),
            "expr" => expr = Some(scalar(value, "expr")?),
            "for" => fires_after = Some(scalar(value, "for")?),
            "labels" => labels = scalar_map(value, "labels")?,
            "annotations" => annotations = scalar_map(value, "annotations")?,
            other => return Err(format!("unexpected key {other:?} in an alert rule")),
        }
    }
    Ok(AlertRule {
        name: name.ok_or_else(|| "a rule carries no `alert` key".to_string())?,
        expr: expr.ok_or_else(|| "a rule carries no `expr` key".to_string())?,
        fires_after,
        labels,
        annotations,
    })
}

/// Parses a Prometheus rule file, or one fenced block holding the same shape,
/// into its groups and rules.
///
/// Every non-blank, non-comment line has to be a mapping key, a sequence item
/// or a line of a block scalar some key opened, at an indentation its parent
/// allows, and every key has to be one this shape defines. A line that is
/// none of those is an error rather than text the reader steps over.
///
/// This is not a general YAML implementation and does not claim to accept
/// exactly what Prometheus accepts: it takes the subset these two files are
/// written in and refuses the rest, which is the direction that makes a
/// corrupt file fail rather than pass.
fn parse_rule_file(text: &str) -> Result<Vec<RuleGroup>, String> {
    if text.contains('\t') {
        return Err("a tab appears in the text; YAML forbids tabs in indentation".to_string());
    }
    let mut reader = Reader::new(text);
    let root = reader.parse_mapping(0)?;
    if let Some((_, content)) = reader.peek() {
        return Err(format!(
            "line {}: content past the end of the document: {content:?}",
            reader.line_no()
        ));
    }
    let top: Vec<&str> = root.iter().map(|(key, _)| key.as_str()).collect();
    if top != ["groups"] {
        return Err(format!(
            "the top level must be a single `groups` key, found {top:?}"
        ));
    }
    let Value::Sequence(groups) = &root[0].1 else {
        return Err("`groups` must hold a sequence".to_string());
    };

    let mut out = Vec::new();
    for group in groups {
        let Value::Mapping(fields) = group else {
            return Err("every entry of `groups` must be a mapping".to_string());
        };
        let mut name = None;
        let mut rules = None;
        for (key, value) in fields {
            match key.as_str() {
                "name" => name = Some(scalar(value, "name")?),
                "rules" => {
                    let Value::Sequence(items) = value else {
                        return Err("`rules` must hold a sequence".to_string());
                    };
                    let mut parsed = Vec::new();
                    for item in items {
                        let Value::Mapping(rule_fields) = item else {
                            return Err("every entry of `rules` must be a mapping".to_string());
                        };
                        parsed.push(build_rule(rule_fields)?);
                    }
                    rules = Some(parsed);
                }
                other => return Err(format!("unexpected key {other:?} in a rule group")),
            }
        }
        out.push(RuleGroup {
            name: name.ok_or_else(|| "a group carries no `name` key".to_string())?,
            rules: rules.ok_or_else(|| "a group carries no `rules` key".to_string())?,
        });
    }
    Ok(out)
}

/// Prometheus's `for:`/range duration grammar: one or more `<number><unit>`
/// pairs, written with no separating whitespace, in strictly descending
/// unit order, and with no fractional numbers. Units, largest to smallest:
/// `y`, `w`, `d`, `h`, `m`, `s`, `ms`.
///
/// This accepts a strict subset of what Prometheus accepts when it loads a
/// rule file: Prometheus also takes a bare unitless `0`, which this refuses,
/// so it can reject a file Prometheus would load but never pass one
/// Prometheus would refuse. It says nothing about whether the duration is a
/// reasonable value.
fn validate_duration(text: &str) -> Result<(), String> {
    const UNITS: [&str; 7] = ["y", "w", "d", "h", "m", "s", "ms"];
    if text.is_empty() {
        return Err("a duration must not be empty".to_string());
    }
    let bytes = text.as_bytes();
    let mut pos = 0usize;
    let mut last_rank: Option<usize> = None;
    while pos < bytes.len() {
        let digits_start = pos;
        while pos < bytes.len() && bytes[pos].is_ascii_digit() {
            pos += 1;
        }
        if pos == digits_start {
            return Err(format!(
                "{text:?}: expected a number at byte {pos}, found {:?}",
                &text[pos..]
            ));
        }
        let unit_start = pos;
        while pos < bytes.len() && bytes[pos].is_ascii_alphabetic() {
            pos += 1;
        }
        let unit = &text[unit_start..pos];
        if unit.is_empty() {
            return Err(format!(
                "{text:?}: no unit follows the number starting at byte {digits_start}"
            ));
        }
        let rank = UNITS
            .iter()
            .position(|candidate| *candidate == unit)
            .ok_or_else(|| format!("{text:?}: {unit:?} is not one of {UNITS:?}"))?;
        if last_rank.is_some_and(|last| rank <= last) {
            return Err(format!(
                "{text:?}: unit {unit:?} is out of order, or repeats a unit already used; \
                 units must appear largest to smallest and at most once each"
            ));
        }
        last_rank = Some(rank);
    }
    Ok(())
}

/// The body of every ```` ```yaml ```` fenced block in a Markdown document.
fn fenced_yaml_blocks(markdown: &str) -> Vec<String> {
    let mut blocks = Vec::new();
    let mut current: Option<Vec<&str>> = None;
    for line in markdown.lines() {
        match current {
            None => {
                if line.trim_end() == "```yaml" {
                    current = Some(Vec::new());
                }
            }
            Some(ref mut body) => {
                if line.trim_end() == "```" {
                    blocks.push(body.join("\n"));
                    current = None;
                } else {
                    body.push(line);
                }
            }
        }
    }
    blocks
}

/// One row of the guide's Markdown alert table.
#[derive(Debug, PartialEq, Eq)]
struct GuideTableRow {
    name: String,
    /// The first code span of the Condition cell.
    expr: String,
    /// The duration the Condition cell states as ``for `<duration>` `` right
    /// after the expression, absent when it states none.
    fires_after: Option<String>,
    severity: String,
    /// The target of the Runbook cell's link, as written.
    runbook_link: String,
}

/// Splits one Markdown table row into its trimmed cells. A `|` inside a code
/// span belongs to the cell.
fn table_cells(line: &str) -> Result<Vec<String>, String> {
    let inner = line
        .trim()
        .strip_prefix('|')
        .and_then(|rest| rest.strip_suffix('|'))
        .ok_or_else(|| format!("{line:?} is not a table row: it must start and end with `|`"))?;
    let mut cells = Vec::new();
    let mut cell = String::new();
    let mut in_code = false;
    for ch in inner.chars() {
        match ch {
            '`' => {
                in_code = !in_code;
                cell.push(ch);
            }
            '|' if !in_code => cells.push(std::mem::take(&mut cell).trim().to_string()),
            _ => cell.push(ch),
        }
    }
    if in_code {
        return Err(format!("{line:?} has an unclosed code span"));
    }
    cells.push(cell.trim().to_string());
    Ok(cells)
}

/// `text` must open with a code span: returns the span's content and what
/// follows the closing backtick.
fn leading_code_span(text: &str) -> Option<(&str, &str)> {
    text.strip_prefix('`')?.split_once('`')
}

/// Parses one row of the alert table. The Condition cell has to read
/// `` `<expr>`: <prose> `` or `` `<expr>` for `<duration>`: <prose> ``; any
/// other wording after the expression is refused, so a duration stated in a
/// form this does not read cannot pass as "no duration".
fn parse_guide_table_row(line: &str) -> Result<GuideTableRow, String> {
    let cells = table_cells(line)?;
    let [alert, condition, severity, runbook] = cells.as_slice() else {
        return Err(format!("{line:?} has {} cells, expected 4", cells.len()));
    };

    let name = match leading_code_span(alert) {
        Some((name, "")) if !name.is_empty() => name,
        _ => return Err(format!("Alert cell {alert:?} is not one code span")),
    };

    let (expr, after_expr) = leading_code_span(condition)
        .ok_or_else(|| format!("Condition cell {condition:?} does not open with a code span"))?;
    let (fires_after, after_duration) = match after_expr.strip_prefix(" for ") {
        Some(rest) => {
            let (duration, rest) = leading_code_span(rest).ok_or_else(|| {
                format!("Condition cell {condition:?}: `for` is not followed by a code span")
            })?;
            (Some(duration.to_string()), rest)
        }
        None => (None, after_expr),
    };
    if !after_duration.starts_with(':') {
        return Err(format!(
            "Condition cell {condition:?}: expected `:` after the expression and its optional \
             ``for `<duration>` ``, found {after_duration:?}"
        ));
    }

    let runbook_link = runbook
        .strip_prefix('[')
        .and_then(|rest| rest.split_once("]("))
        .and_then(|(_, rest)| rest.strip_suffix(')'))
        .filter(|target| !target.is_empty())
        .ok_or_else(|| format!("Runbook cell {runbook:?} is not one Markdown link"))?;

    Ok(GuideTableRow {
        name: name.to_string(),
        expr: expr.to_string(),
        fires_after,
        severity: severity.clone(),
        runbook_link: runbook_link.to_string(),
    })
}

/// The rows of the Markdown table that follows the paragraph holding `intro`:
/// the first `header` line after it and before the next heading, its
/// delimiter row, then every row up to the first line that is not one.
fn guide_table_rows(markdown: &str, intro: &str, header: &str) -> Result<Vec<String>, String> {
    let mut lines = markdown.lines();
    if !lines.by_ref().any(|line| line.contains(intro)) {
        return Err(format!("no line holds {intro:?}"));
    }
    loop {
        let line = lines
            .next()
            .ok_or_else(|| format!("no table header {header:?} follows {intro:?}"))?;
        if line.trim_end() == header {
            break;
        }
        if line.starts_with('#') {
            return Err(format!(
                "heading {line:?} comes before a table header {header:?} after {intro:?}"
            ));
        }
    }
    let delimiter = lines.next().unwrap_or_default();
    if !delimiter.starts_with("|-") {
        return Err(format!(
            "expected a delimiter row under the header, found {delimiter:?}"
        ));
    }
    Ok(lines
        .take_while(|line| line.starts_with('|'))
        .map(str::to_string)
        .collect())
}

/// An expression with every run of whitespace, and the block scalar's
/// trailing newline, reduced to single spaces.
fn normalise_whitespace(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn shipped_rule_groups() -> Vec<RuleGroup> {
    let text = std::fs::read_to_string(RULES_FILE)
        .unwrap_or_else(|e| panic!("shipped rule file {RULES_FILE} must be readable: {e}"));
    let groups = parse_rule_file(&text)
        .unwrap_or_else(|e| panic!("shipped rule file {RULES_FILE} must parse: {e}"));
    assert_eq!(
        groups.len(),
        EXPECTED_GROUPS,
        "shipped rule file must carry exactly {EXPECTED_GROUPS} groups, found {}: {:?}",
        groups.len(),
        groups.iter().map(|group| &group.name).collect::<Vec<_>>()
    );
    groups
}

/// Every `ravel_<segment>[_<segment>...]` token in `text`.
///
/// Hand-rolled rather than a regex so this test adds no dependency. A trailing
/// underscore is trimmed, so a family prefix written in prose (`ravel_scrub_`)
/// does not enter the set as a metric name, and a match that continues an
/// identifier is skipped.
fn metric_names(text: &str) -> BTreeSet<String> {
    const PREFIX: &str = "ravel_";
    let bytes = text.as_bytes();
    let mut out = BTreeSet::new();
    let mut cursor = 0usize;
    while let Some(offset) = text[cursor..].find(PREFIX) {
        let start = cursor + offset;
        let mut end = start + PREFIX.len();
        while end < bytes.len()
            && (bytes[end].is_ascii_lowercase()
                || bytes[end].is_ascii_digit()
                || bytes[end] == b'_')
        {
            end += 1;
        }
        let continues_identifier =
            start > 0 && (bytes[start - 1].is_ascii_alphanumeric() || bytes[start - 1] == b'_');
        let name = text[start..end].trim_end_matches('_');
        if !continues_identifier && name.len() > PREFIX.len() {
            out.insert(name.to_string());
        }
        cursor = end;
    }
    out
}

/// The families a rendered exposition really exposes, read off its `# TYPE`
/// lines, each mapped to the type that line declares.
///
/// Not [`metric_names`] over the whole body: a family's HELP text names other
/// families (`ravel_admission_admitted_bytes_total`'s names
/// `ravel_ingest_wire_bytes_total`), so a substring scan would accept a rule
/// whose metric only ever appears inside someone else's help string.
///
/// The type is carried because a histogram's `# TYPE` line names the base
/// family alone while its samples are `_bucket`, `_sum` and `_count`; see
/// [`is_rendered`].
fn exposed_families(body: &str) -> BTreeMap<String, String> {
    body.lines()
        .filter_map(|line| line.strip_prefix("# TYPE "))
        .filter_map(|rest| {
            let mut fields = rest.split_whitespace();
            Some((fields.next()?.to_string(), fields.next()?.to_string()))
        })
        .collect()
}

/// Whether `name` selects a series the exposition really carries.
///
/// A histogram or summary declares one `# TYPE` line for the base family and
/// renders `<family>_bucket`, `<family>_sum` and `<family>_count` samples
/// under it, so a `histogram_quantile` over `..._bucket` names a real series
/// that no `# TYPE` line spells. The suffix is only accepted when the base
/// family is really one of those two types: `ravel_store_bytes_total_count`
/// stays a miss.
fn is_rendered(name: &str, rendered: &BTreeMap<String, String>) -> bool {
    if rendered.contains_key(name) {
        return true;
    }
    ["_bucket", "_sum", "_count"].iter().any(|suffix| {
        name.strip_suffix(suffix)
            .and_then(|base| rendered.get(base))
            .is_some_and(|kind| kind == "histogram" || kind == "summary")
    })
}

// ---------------------------------------------------------------------------
// Reading metric names out of the shipped Grafana dashboard.
// ---------------------------------------------------------------------------

/// Blanks every quoted string in a PromQL expression, keeping its length.
///
/// A panel target is an EXPRESSION, not a bare metric name, and a label value
/// is arbitrary text: `{job="ravel_server"}` names no metric, but a scan of
/// the raw expression would put `ravel_server` in the set and then assert it
/// against `/metrics`, where it fails for a dashboard that is perfectly
/// correct. Blanking rather than deleting matters because deletion can
/// splice two neighbouring identifiers into one: `ravel_a"x"ravel_b` would
/// read as the single token `ravel_aravel_b` if the quoted text vanished
/// instead of leaving a space in its place.
///
/// PromQL's three string forms are handled: `"..."` and `'...'` with
/// backslash escapes, and raw backtick strings, which have none.
fn blank_strings(expr: &str) -> String {
    let mut out = String::with_capacity(expr.len());
    let mut chars = expr.chars();
    while let Some(c) = chars.next() {
        if c != '"' && c != '\'' && c != '`' {
            out.push(c);
            continue;
        }
        out.push(' ');
        let escapes = c != '`';
        while let Some(inner) = chars.next() {
            out.push(' ');
            if escapes && inner == '\\' {
                if chars.next().is_some() {
                    out.push(' ');
                }
                continue;
            }
            if inner == c {
                break;
            }
        }
    }
    out
}

/// Blanks every Grafana template variable (`$name`, `${name}`), keeping the
/// expression's length.
///
/// `$__rate_interval` is on nearly every target here, and `${ds}` selects the
/// datasource. None of them can name a metric family, so removing them before
/// the scan is what stops a variable that happened to be called `$ravel_x`
/// from entering the set: the `$` is not an identifier character, so the
/// scanner would otherwise read the name straight through it.
fn blank_template_variables(expr: &str) -> String {
    let bytes = expr.as_bytes();
    let mut out = String::with_capacity(expr.len());
    let mut at = 0usize;
    while at < bytes.len() {
        if bytes[at] != b'$' {
            out.push(expr[at..].chars().next().expect("char boundary"));
            at += expr[at..].chars().next().expect("char boundary").len_utf8();
            continue;
        }
        let mut end = at + 1;
        let braced = end < bytes.len() && bytes[end] == b'{';
        if braced {
            end += 1;
        }
        while end < bytes.len() && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_') {
            end += 1;
        }
        if braced && end < bytes.len() && bytes[end] == b'}' {
            end += 1;
        }
        out.push_str(&" ".repeat(end - at));
        at = end;
    }
    out
}

/// The Ravel metric names one panel target's PromQL expression selects.
///
/// Strings and template variables are blanked first, then [`metric_names`]
/// runs over what is left, so the only tokens that can enter the set are
/// identifiers in the expression itself. PromQL function names cannot reach
/// it either: every one of them (`rate`, `sum`, `histogram_quantile`,
/// `clamp_min`, `time`) fails the `ravel_` prefix.
///
/// A colon in what is left is refused rather than scanned. Outside a string,
/// a colon can only open a recording rule name (`job:ravel_x:rate5m`), whose
/// left and right segments would each be read as a metric and whose real
/// name never appears on a `/metrics` body at all because Prometheus, not
/// Ravel, computes it, or a subquery range (`rate(ravel_x[1h:5m])`). This
/// dashboard uses neither; adding one means deciding what this test should
/// hold it to, not silently widening the scan.
fn target_metric_names(expr: &str) -> BTreeSet<String> {
    let scannable = blank_template_variables(&blank_strings(expr));
    assert!(
        !scannable.contains(':'),
        "dashboard target {expr:?} holds a colon outside a string, which can only open a \
         recording rule name or a subquery range; no shipped panel uses either"
    );
    metric_names(&scannable)
}

/// What one walk of the dashboard found.
struct Dashboard {
    rows: usize,
    /// Objects carrying a `targets` array, wherever they sit.
    panels: usize,
    targets: usize,
    names: BTreeSet<String>,
}

/// Collects every object in the dashboard JSON that carries a `targets`
/// array, at any depth.
///
/// Grafana stores panels in two shapes and this dashboard emits both: an
/// uncollapsed row is a marker panel in the top-level `panels` array with its
/// content following it as siblings, while a collapsed row (the `Alerting`
/// row here) holds its content nested in its own `panels` array. A walk that
/// only read the top level would silently drop the whole collapsed row, which
/// is the failure the pinned counts exist to catch. Recursing over every
/// value covers both shapes and any third one a future Grafana export uses.
fn collect_target_holders<'a>(node: &'a serde_json::Value, out: &mut Vec<&'a serde_json::Value>) {
    match node {
        serde_json::Value::Object(fields) => {
            if fields
                .get("targets")
                .is_some_and(serde_json::Value::is_array)
            {
                out.push(node);
            }
            for value in fields.values() {
                collect_target_holders(value, out);
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                collect_target_holders(item, out);
            }
        }
        _ => {}
    }
}

/// Parses the shipped dashboard and reads every metric name its panel targets
/// select.
///
/// The three shapes the walk can meet, and what each does:
///
/// * A panel with no `targets` key at all (every row marker here, and any
///   text panel a later edit adds) queries nothing, so it contributes no name
///   and is not counted in [`EXPECTED_DASHBOARD_PANELS`]. An EMPTY `targets`
///   array is a different thing and is refused: that is a graph panel that
///   draws nothing, not a panel that was never meant to query.
/// * A target with no `expr` key, or one holding only whitespace, is refused.
///   Grafana saves such a target when a query was started and abandoned; it
///   draws nothing, and accepting it would let a panel quietly stop covering
///   what its title says it covers.
/// * A template variable inside an expression is blanked before the scan (see
///   [`blank_template_variables`]). A `templating.list` entry of type `query`
///   is refused outright: its own query is PromQL that this walk does not
///   read, so allowing one would put a metric reference in the dashboard that
///   nothing here holds to the rendered body.
fn shipped_dashboard() -> Dashboard {
    let text = std::fs::read_to_string(DASHBOARD_FILE)
        .unwrap_or_else(|e| panic!("shipped dashboard {DASHBOARD_FILE} must be readable: {e}"));
    let dashboard: serde_json::Value = serde_json::from_str(&text)
        .unwrap_or_else(|e| panic!("shipped dashboard {DASHBOARD_FILE} must be valid JSON: {e}"));

    for variable in dashboard["templating"]["list"]
        .as_array()
        .unwrap_or_else(|| panic!("{DASHBOARD_FILE} must carry a templating.list array"))
    {
        let kind = variable["type"].as_str().unwrap_or_else(|| {
            panic!("every templating entry of {DASHBOARD_FILE} must declare a type")
        });
        assert_ne!(
            kind, "query",
            "templating variable {:?} is a query variable, whose own PromQL this test does not \
             read; a metric named only there would never be held to a rendered body",
            variable["name"]
        );
    }

    let mut holders = Vec::new();
    collect_target_holders(&dashboard, &mut holders);

    let mut targets = 0usize;
    let mut names = BTreeSet::new();
    for panel in &holders {
        let title = panel["title"].as_str().unwrap_or("<untitled>");
        let panel_targets = panel["targets"].as_array().expect("checked above");
        assert!(
            !panel_targets.is_empty(),
            "panel {title:?} of {DASHBOARD_FILE} carries an empty `targets` array, so it draws \
             nothing; a panel that is not meant to query carries no `targets` key"
        );
        for target in panel_targets {
            targets += 1;
            let expr = target["expr"].as_str().unwrap_or_else(|| {
                panic!("a target of panel {title:?} of {DASHBOARD_FILE} carries no `expr` string")
            });
            assert!(
                !expr.trim().is_empty(),
                "a target of panel {title:?} of {DASHBOARD_FILE} carries an empty `expr`, so it \
                 draws nothing"
            );
            names.extend(target_metric_names(expr));
        }
    }

    let rows = dashboard["panels"]
        .as_array()
        .unwrap_or_else(|| panic!("{DASHBOARD_FILE} must carry a panels array"))
        .iter()
        .filter(|panel| panel["type"] == "row")
        .count();

    Dashboard {
        rows,
        panels: holders.len(),
        targets,
        names,
    }
}

/// Mirrors `metrics_endpoint.rs`'s helper, with the three knobs this test
/// needs: the fold task (the stamp-coverage families), a deployment key (the
/// durable auth family) and an alert rule set (the alerting family). The query
/// audit is always enabled, for the `ravel_audit_*` families.
async fn start_test_server(
    mode: Mode,
    fold_enabled: bool,
    deployment_key: bool,
    alert_rules: bool,
) -> ravel_server::Running {
    let mut tokens = HashMap::new();
    tokens.insert(TOKEN.to_string(), TenantId::new("acme"));
    let tenant_resolver = ravel_server::tenant::build_resolver(tokens, false);
    let store = Arc::new(MemoryStore::new());
    let alerting = if alert_rules {
        ravel_server::AlertEvalConfig {
            enabled: true,
            rules: Arc::new(
                ravel_server::alerting::parse_rules(ALERT_RULES_JSON).expect("rules parse"),
            ),
            ..ravel_server::AlertEvalConfig::default()
        }
    } else {
        ravel_server::AlertEvalConfig::default()
    };
    let config = ServerConfig {
        emit_declared_stat_aggregates: true,
        strict_flush_policy: ravel_server::config::StrictFlushPolicy::Aged,
        default_ingest_mode: ravel_server::config::DefaultIngestMode::Buffered,
        audit_pipeline: Some(ravel_maintain::AuditPipelineConfig {
            audit_mode: ravel_maintain::AuditMode::Required,
            ..Default::default()
        }),
        audit_text: Default::default(),
        query_budgets: Default::default(),
        max_inflight_flushes: 1,
        max_inflight_flushes_per_tenant: None,
        flush_object_backstop_multiple: 4,
        max_queued_flushes: 8,
        adaptive_flush_delay: false,
        max_flush_delay: std::time::Duration::from_secs(2),
        max_flush_delay_idle: std::time::Duration::from_secs(40),
        min_flush_bytes: 256 * 1024,
        idle_flush_byte_floor: 0,
        mode,
        listen_http: "127.0.0.1:0".parse().expect("valid loopback addr"),
        listen_grpc: "127.0.0.1:0".parse().expect("valid loopback addr"),
        shard_count: 1,
        tenant_resolver,
        mtls_listener: None,
        fold_tenants: Vec::new(),
        fold: FoldTaskConfig {
            enabled: fold_enabled,
            ..FoldTaskConfig::default()
        },
        maintain: ravel_server::MaintenanceTaskConfig {
            worker_record_keys: maintain_record_keys(mode),
            ..ravel_server::MaintenanceTaskConfig::default()
        },
        alerting,
        oidc_refresh: None,
        otap: false,
        otap_max_decoded_batch_bytes: ravel_server::config::DEFAULT_OTAP_MAX_DECODED_BATCH_BYTES,
        metrics_tenant_labels: false,
        limits: ravel_server::LimitsConfig::default(),
        max_ingest_lag: ravel_server::DEFAULT_MAX_INGEST_LAG,
        deployment_key: deployment_key.then(|| Box::new([7u8; 32])),
        gc: ravel_maintain::GcConfigValues::maintain_defaults(),
        query_deadline: ravel_query::EngineConfig::default().deadline,
        store_probe_interval: ravel_server::store_probe::DEFAULT_STORE_PROBE_INTERVAL,
        admission_reconcile_interval: ravel_ingest::DEFAULT_ADMISSION_RECONCILE_INTERVAL,
        query_concurrency_limit: ravel_query::QueryConcurrencyLimit::Unlimited,
        max_s3_requests: ravel_query::EngineConfig::default().max_s3_requests,
        scrub_period: std::time::Duration::from_secs(7 * 86_400),
        indexed_fields: Default::default(),
        typed_attr_columns: Default::default(),
        parquet_profiles: None,
        disable_cache: false,
        cache_max_bytes: 256 * 1024 * 1024,
        catalog_cache_max_bytes: 256 * 1024 * 1024,
        process_memory_budget_bytes: u64::MAX,
        process_memory_budget_is_fallback: false,
        cache_dir: None,
        catalog_resolve_concurrency: None,
        cpu_gate_permits: Default::default(),
        ingest_hold: Default::default(),
        max_pending_strict_acks: 8_192,
        ingest_buffer_budget_limit: ravel_server::IngestByteBudgetLimit::Unlimited,
        idle_tenant_state_ttl: std::time::Duration::from_secs(3600),
        distrib: None,
        remote_clusters: Vec::new(),
        shutdown_timeout: ravel_server::DEFAULT_SHUTDOWN_TIMEOUT,
        drain_settle_interval: std::time::Duration::ZERO,
        ingest_concurrency_limit: ravel_server::ingest_concurrency::IngestConcurrencyLimit::Bounded(
            1024,
        ),
    };
    ravel_server::start(
        config,
        store.clone(),
        store.clone(),
        Arc::new(StoreMetrics::default()),
        None,
    )
    .await
    .expect("server starts")
}

async fn scrape(running: &ravel_server::Running) -> String {
    let base = format!("http://{}", running.http_addr);
    reqwest::Client::new()
        .get(format!("{base}/metrics"))
        .send()
        .await
        .expect("metrics request completes")
        .text()
        .await
        .expect("metrics body is text")
}

/// The union of the `/metrics` bodies of the two process shapes it takes to
/// render every family a shipped rule names.
///
/// No single process renders them all, and that is by design rather than an
/// accident of this test: the maintenance and scrub families exist only on a
/// `--mode maintain` process, while the ingest, fold stamp-coverage, durable
/// auth and alerting families exist only where those subsystems were built.
async fn rendered_bodies() -> String {
    let all = start_test_server(Mode::All, true, true, true).await;
    let mut body = scrape(&all).await;
    all.shutdown().await.expect("graceful shutdown");

    let maintain = start_test_server(Mode::Maintain, false, false, false).await;
    body.push_str(&scrape(&maintain).await);
    maintain.shutdown().await.expect("graceful shutdown");

    body
}

#[tokio::test]
async fn every_metric_named_by_a_shipped_rule_is_rendered() {
    let groups = shipped_rule_groups();
    let alerts: Vec<&AlertRule> = groups.iter().flat_map(|group| group.rules.iter()).collect();
    assert_eq!(
        alerts.len(),
        EXPECTED_ALERTS,
        "shipped rule file must carry exactly {EXPECTED_ALERTS} alert rules"
    );

    let undated: Vec<&str> = alerts
        .iter()
        .filter(|alert| alert.fires_after.is_none())
        .map(|alert| alert.name.as_str())
        .collect();
    assert_eq!(
        undated.len(),
        EXPECTED_ALERTS_WITHOUT_FOR,
        "exactly {EXPECTED_ALERTS_WITHOUT_FOR} rules come from a source that states no duration \
         and so carry no `for:`, found {undated:?}"
    );
    for alert in &alerts {
        let name = alert.name.as_str();
        assert!(
            alert.annotations.contains_key("runbook"),
            "alert {name:?} carries no `runbook` annotation naming the section to read"
        );
        assert!(
            alert.fires_after.is_some() || alert.annotations.contains_key("as_documented"),
            "alert {name:?} carries no `for:` and no `as_documented` annotation saying why"
        );
    }

    let mut names = BTreeSet::new();
    for alert in &alerts {
        names.extend(metric_names(&alert.expr));
        for text in alert.annotations.values() {
            names.extend(metric_names(text));
        }
    }
    assert_eq!(
        names.len(),
        EXPECTED_METRIC_NAMES,
        "shipped rule file must name exactly {EXPECTED_METRIC_NAMES} distinct Ravel metrics, \
         found {}: {names:?}",
        names.len()
    );

    let body = rendered_bodies().await;
    let rendered = exposed_families(&body);
    assert!(
        rendered.len() > EXPECTED_METRIC_NAMES,
        "the rendered bodies must expose more metrics than the rule file names; \
         found only {}",
        rendered.len()
    );

    let missing: Vec<&String> = names
        .iter()
        .filter(|n| !is_rendered(n, &rendered))
        .collect();
    assert!(
        missing.is_empty(),
        "shipped rules name metrics no /metrics body renders: {missing:?}"
    );
}

/// The guide's fenced blocks are what a reader copies off the page. Where the
/// guide and the shipped file both carry a rule, the condition has to be the
/// same one, or the page hands out a rule that fires differently from the one
/// the operator was told to load.
#[test]
fn the_guide_and_the_shipped_rule_file_agree() {
    let groups = shipped_rule_groups();
    let shipped: BTreeMap<&str, &AlertRule> = groups
        .iter()
        .flat_map(|group| group.rules.iter())
        .map(|rule| (rule.name.as_str(), rule))
        .collect();
    assert_eq!(
        shipped.len(),
        EXPECTED_ALERTS,
        "shipped rule file must carry exactly {EXPECTED_ALERTS} distinctly named alert rules"
    );

    let guide = std::fs::read_to_string(GUIDE_FILE)
        .unwrap_or_else(|e| panic!("guide {GUIDE_FILE} must be readable: {e}"));
    let blocks = fenced_yaml_blocks(&guide);
    assert_eq!(
        blocks.len(),
        EXPECTED_GUIDE_BLOCKS,
        "guide must hold exactly {EXPECTED_GUIDE_BLOCKS} fenced yaml blocks, found {}",
        blocks.len()
    );

    let mut guide_rules: Vec<AlertRule> = Vec::new();
    for (index, block) in blocks.iter().enumerate() {
        let parsed = parse_rule_file(block).unwrap_or_else(|e| {
            panic!(
                "fenced yaml block {} of {GUIDE_FILE} must parse: {e}",
                index + 1
            )
        });
        guide_rules.extend(parsed.into_iter().flat_map(|group| group.rules));
    }
    assert_eq!(
        guide_rules.len(),
        EXPECTED_GUIDE_ALERTS,
        "guide's fenced blocks must hold exactly {EXPECTED_GUIDE_ALERTS} alert rules, found {}",
        guide_rules.len()
    );

    for rule in &guide_rules {
        let name = rule.name.as_str();
        let Some(shipped_rule) = shipped.get(name) else {
            panic!(
                "the guide prints alert {name:?}, which the shipped rule file does not carry; \
                 a rule a reader can copy off the page must be one the shipped file ships"
            );
        };
        assert_eq!(
            shipped_rule.expr, rule.expr,
            "alert {name:?}: the guide's expression is not the shipped one"
        );
        assert_eq!(
            shipped_rule.fires_after, rule.fires_after,
            "alert {name:?}: the guide's `for:` duration is not the shipped one"
        );
        let shipped_severity = shipped_rule.labels.get("severity");
        assert_eq!(
            shipped_severity,
            rule.labels.get("severity"),
            "alert {name:?}: the guide's severity label is not the shipped one"
        );
        assert!(
            shipped_severity.is_some(),
            "alert {name:?} carries no severity label"
        );
    }
}

/// The guide's Markdown table of the maintain worker alerts states, for each
/// row, the shipped rule's expression, `for:` duration, severity and runbook
/// anchor. The fenced-block comparison above does not read a table.
#[test]
fn the_guide_alert_table_and_the_shipped_rule_file_agree() {
    let groups = shipped_rule_groups();
    let shipped: BTreeMap<&str, &AlertRule> = groups
        .iter()
        .flat_map(|group| group.rules.iter())
        .map(|rule| (rule.name.as_str(), rule))
        .collect();

    let guide = std::fs::read_to_string(GUIDE_FILE)
        .unwrap_or_else(|e| panic!("guide {GUIDE_FILE} must be readable: {e}"));
    let lines = guide_table_rows(&guide, GUIDE_TABLE_INTRO, GUIDE_TABLE_HEADER)
        .unwrap_or_else(|e| panic!("guide {GUIDE_FILE}: {e}"));
    assert_eq!(
        lines.len(),
        EXPECTED_GUIDE_TABLE_ALERTS,
        "the guide's alert table must hold exactly {EXPECTED_GUIDE_TABLE_ALERTS} rows, found {}",
        lines.len()
    );

    let mut seen = BTreeSet::new();
    for line in &lines {
        let row = parse_guide_table_row(line)
            .unwrap_or_else(|e| panic!("guide {GUIDE_FILE}: alert table row must parse: {e}"));
        let name = row.name.as_str();
        assert!(
            seen.insert(row.name.clone()),
            "alert {name:?} has two rows in the guide's table"
        );
        let Some(rule) = shipped.get(name) else {
            panic!(
                "the guide's table lists alert {name:?}, which the shipped rule file does not carry"
            );
        };
        assert_eq!(
            normalise_whitespace(&rule.expr),
            normalise_whitespace(&row.expr),
            "alert {name:?}: the table's expression is not the shipped one"
        );
        assert_eq!(
            rule.fires_after, row.fires_after,
            "alert {name:?}: the duration the table states is not the shipped `for:`"
        );
        assert_eq!(
            rule.labels.get("severity"),
            Some(&row.severity),
            "alert {name:?}: the table's severity is not the shipped label"
        );
        let runbook = rule
            .annotations
            .get("runbook")
            .unwrap_or_else(|| panic!("alert {name:?} carries no runbook annotation"));
        assert!(
            runbook.contains('#') && row.runbook_link.contains('#'),
            "alert {name:?}: the runbook annotation {runbook:?} and the table's link {:?} must \
             both name an anchor",
            row.runbook_link
        );
        assert_eq!(
            *runbook,
            format!("{GUIDE_DIR}{}", row.runbook_link),
            "alert {name:?}: the table's runbook link is not the section the rule names"
        );
    }
}

/// The row parser reads both Condition shapes and refuses the ones that would
/// let a mismatch through unread.
#[test]
fn the_guide_table_row_parser_reads_both_shapes_and_refuses_the_rest() {
    assert_eq!(
        parse_guide_table_row(
            "| `A` | `x_total == 0` for `5m`: prose, `code`. | warning | [T](a/b.md#c) |"
        ),
        Ok(GuideTableRow {
            name: "A".to_string(),
            expr: "x_total == 0".to_string(),
            fires_after: Some("5m".to_string()),
            severity: "warning".to_string(),
            runbook_link: "a/b.md#c".to_string(),
        })
    );
    assert_eq!(
        parse_guide_table_row(
            "| `B` | `max(x) or on() (y | z)`: prose. | critical | [T](b.md#d) |"
        ),
        Ok(GuideTableRow {
            name: "B".to_string(),
            expr: "max(x) or on() (y | z)".to_string(),
            fires_after: None,
            severity: "critical".to_string(),
            runbook_link: "b.md#d".to_string(),
        })
    );

    for refused in [
        // A duration in prose must not read as "no duration".
        "| `A` | `x == 0` for five minutes: prose. | warning | [T](b.md#d) |",
        "| `A` | `x == 0` held for `5m`: prose. | warning | [T](b.md#d) |",
        "| `A` | the expression `x == 0`: prose. | warning | [T](b.md#d) |",
        "| `A` | `x == 0`: prose. | warning | b.md#d |",
        "| `A` | `x == 0`: prose. | warning |",
        "| A | `x == 0`: prose. | warning | [T](b.md#d) |",
        "`A` | `x == 0`: prose. | warning | [T](b.md#d)",
    ] {
        assert!(
            parse_guide_table_row(refused).is_err(),
            "{refused:?} must be refused"
        );
    }
}

/// The table finder takes the first matching header after the introduction
/// and stops at the first line that is not a row. A missing introduction, a
/// heading before the header and a missing delimiter row are errors.
#[test]
fn the_guide_table_finder_reads_the_table_under_its_introduction() {
    let header = "| Alert | Condition |";
    let doc = "\
| Alert | Condition |
|---|---|
| `Earlier` | not this table |

Two rules read the figures.

| Alert | Condition |
|---|---|
| `One` | a |
| `Two` | b |

| `Three` | not a row of it |
";
    assert_eq!(
        guide_table_rows(doc, "rules read the figures", header),
        Ok(vec![
            "| `One` | a |".to_string(),
            "| `Two` | b |".to_string()
        ])
    );
    assert!(guide_table_rows(doc, "no such sentence", header).is_err());
    assert!(
        guide_table_rows(
            "intro\n\n## Next\n\n| Alert | Condition |\n|---|---|\n",
            "intro",
            header
        )
        .is_err()
    );
    assert!(
        guide_table_rows(
            "intro\n\n| Alert | Condition |\n| `One` | a |\n",
            "intro",
            header
        )
        .is_err()
    );
}

/// The acknowledged-loss alert reads the row counter, by signal and cause, and
/// none of the abandoned-flush counters (ADR-5479 decision 5): those miss
/// `gate_fault`, `format_floor`, `compat_refused` and `merge_refused`, and
/// count flushes of strict writes too.
#[test]
fn the_acknowledged_loss_rule_reads_the_row_counter_alone() {
    let groups = shipped_rule_groups();
    let rules: Vec<&AlertRule> = groups
        .iter()
        .flat_map(|group| group.rules.iter())
        .filter(|rule| rule.name == "RavelIngestAcknowledgedRowsDropped")
        .collect();
    assert_eq!(rules.len(), 1);
    let rule = rules[0];
    assert_eq!(
        metric_names(&rule.expr),
        BTreeSet::from(["ravel_ingest_acknowledged_rows_lost_total".to_string()])
    );
    assert_eq!(
        rule.expr.trim(),
        "sum by (signal, cause) (increase(ravel_ingest_acknowledged_rows_lost_total[10m])) > 0"
    );
    assert!(rule.annotations["summary"].contains("{{ $labels.cause }}"));
    assert_eq!(
        rule.annotations["runbook"],
        "docs/guides/operations/troubleshooting.md#acknowledged-rows-dropped-without-a-crash"
    );
}

/// `store_probe::spawn` stamps `ravel_store_probe_last_run_timestamp_seconds`
/// before the loop's first sleep, so one bare staleness comparison covers both
/// an ageing timestamp and a `0` reading (the "What `0` means" section of
/// docs/guides/observability.md states what a `0` reading means). Pinning the
/// exact expression, rather than only asserting the metric name appears, is
/// what catches a future edit that reintroduces the `> 0` guard term (which
/// would reopen the hole: a probe that died before its first cycle would then
/// never fire any rule) or that adds a second rule on the zero reading (whose
/// window can only be derived from the DEFAULT interval, so it pages on every
/// rollout of a fleet running a longer `--store-probe-interval`).
#[test]
fn store_probe_stalled_rule_is_one_unguarded_staleness_comparison() {
    let groups = shipped_rule_groups();
    let probe_rules: Vec<_> = groups
        .iter()
        .flat_map(|group| group.rules.iter())
        .filter(|rule| {
            rule.expr
                .contains("ravel_store_probe_last_run_timestamp_seconds")
        })
        .collect();
    let names: Vec<&str> = probe_rules.iter().map(|rule| rule.name.as_str()).collect();
    assert_eq!(
        names,
        vec!["RavelStoreProbeStalled"],
        "exactly one shipped rule may read the liveness gauge; a companion \
         zero-reading rule is what the spawn stamp removed the need for"
    );

    const EXPECTED_EXPR: &str = "time() - ravel_store_probe_last_run_timestamp_seconds > 132";
    assert_eq!(
        probe_rules[0].expr, EXPECTED_EXPR,
        "RavelStoreProbeStalled must be the bare staleness comparison: this \
         expression already fires on a 0 reading, so a `> 0` guard term would \
         exclude coverage instead of buying any"
    );
}

/// The maintain loop memoizes an `AllInputsLate` bucket, so after the first
/// pass it counts the bucket once per `--maintain-interior-reverify`, on the
/// next pass after the interval, which starts at most one default
/// `--maintain-interval-secs` plus 10% jitter after the pass before it ends.
/// The rule's window covers that gap with margin, and its `for:` is no longer
/// than one default pass interval.
#[test]
fn all_inputs_late_rule_window_spans_the_reverify_cadence() {
    use clap::Parser;

    let groups = shipped_rule_groups();
    let rules: Vec<_> = groups
        .iter()
        .flat_map(|group| group.rules.iter())
        .filter(|rule| rule.name == "RavelMaintainAllInputsLateBuckets")
        .collect();
    assert_eq!(
        rules.len(),
        1,
        "exactly one RavelMaintainAllInputsLateBuckets"
    );
    assert_eq!(
        rules[0].expr,
        "increase(ravel_maintain_all_inputs_late_buckets_total[6h15m]) > 0"
    );
    assert_eq!(rules[0].fires_after.as_deref(), Some("5m"));

    const WINDOW_SECS: i64 = 6 * 3600 + 15 * 60;
    const FOR_SECS: u64 = 5 * 60;
    let cli = ravel_server::Cli::try_parse_from(["ravel-server"]).expect("default flags parse");
    let interval_secs = cli.maintain_interval_secs;
    let jittered_secs = i64::try_from(interval_secs + interval_secs / 10).expect("interval");
    let reverify_secs = ravel_maintain::config::DEFAULT_INTERIOR_REVERIFY_NS / 1_000_000_000;
    assert_eq!(
        (reverify_secs, interval_secs),
        (6 * 3600, 300),
        "the defaults"
    );
    assert!(
        WINDOW_SECS > reverify_secs + jittered_secs,
        "the window must hold the next count after a re-verify interval"
    );
    assert!(FOR_SECS <= interval_secs, "for: within one pass");
}

/// A maintenance pass adds one to the refusal counter for each tenant, signal
/// and shard whose `cidx/` LIST the store refuses, so the rule compares the
/// increase with zero and carries no `for:`: one refused pass fires it. Its
/// window is more than five times the longest pause between two passes at the
/// default `--maintain-interval-secs` (the interval plus 10% jitter), so a
/// role that stays wrong keeps it firing. The retention upgrade drill reads
/// the rule by this name.
#[test]
fn the_count_index_refusal_rule_fires_on_any_increase_of_the_counter() {
    use clap::Parser;

    const COUNTER: &str = "ravel_maintain_count_index_list_refused_total";
    const MIN_PAUSES_IN_WINDOW: u64 = 5;

    let groups = shipped_rule_groups();
    let rules: Vec<&AlertRule> = groups
        .iter()
        .flat_map(|group| group.rules.iter())
        .filter(|rule| rule.name == "RavelMaintainCountIndexListRefused")
        .collect();
    assert_eq!(
        rules.len(),
        1,
        "exactly one RavelMaintainCountIndexListRefused"
    );
    let rule = rules[0];
    assert_eq!(
        metric_names(&rule.expr),
        BTreeSet::from([COUNTER.to_string()]),
        "the rule reads the refusal counter and no other metric"
    );

    let (increase, threshold) = rule
        .expr
        .trim()
        .split_once(" > ")
        .expect("the expression is a `>` comparison");
    assert_eq!(threshold, "0", "one refused pass must fire the rule");
    let inner = increase
        .strip_prefix("sum by (signal, site) (")
        .and_then(|rest| rest.strip_suffix(')'))
        .unwrap_or_else(|| panic!("{increase:?} must keep the signal and site labels"));
    let window = inner
        .strip_prefix(&format!("increase({COUNTER}["))
        .and_then(|rest| rest.strip_suffix("])"))
        .unwrap_or_else(|| panic!("{inner:?} must be an increase of the counter over a window"));
    let window_secs = 60
        * window
            .strip_suffix('m')
            .and_then(|minutes| minutes.parse::<u64>().ok())
            .unwrap_or_else(|| panic!("the window {window:?} must be in whole minutes"));

    let interval_secs = ravel_server::Cli::try_parse_from(["ravel-server"])
        .expect("default flags parse")
        .maintain_interval_secs;
    let longest_pause_secs = interval_secs + interval_secs / 10;
    assert!(
        window_secs > MIN_PAUSES_IN_WINDOW * longest_pause_secs,
        "the {window_secs} s window must be more than {MIN_PAUSES_IN_WINDOW} times the \
         {longest_pause_secs} s pause between two passes"
    );

    assert_eq!(rule.fires_after, None, "one refused pass must fire");
    assert_eq!(
        rule.labels.get("severity").map(String::as_str),
        Some("warning")
    );
    let summary = &rule.annotations["summary"];
    assert!(summary.contains("{{ $labels.signal }}"));
    assert!(summary.contains("{{ $labels.site }}"));
    let description = &rule.annotations["description"];
    for named in [
        "s3:ListBucket",
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject",
        "t/*/l/cidx/*",
        "deploy/iam/README.md",
    ] {
        assert!(description.contains(named), "the description names {named}");
    }
}

/// The shipped dashboard is held to the same standard as the shipped rule
/// file: a panel whose target selects a family Ravel does not render draws a
/// flat empty graph, and an operator reading it during an incident concludes
/// the subsystem is idle rather than that the panel is broken.
///
/// The assertion is against the RENDERED exposition, not against the string
/// literals in `services/ravel-server/src/metrics.rs`: a family declared in
/// the source that nothing ever writes a sample for, or one behind an
/// off-by-default feature, passes a source scan and still leaves the panel
/// empty.
#[tokio::test]
async fn every_metric_named_by_the_dashboard_is_rendered() {
    let dashboard = shipped_dashboard();
    assert_eq!(
        dashboard.rows, EXPECTED_DASHBOARD_ROWS,
        "the dashboard must carry exactly {EXPECTED_DASHBOARD_ROWS} rows, found {}",
        dashboard.rows
    );
    assert_eq!(
        dashboard.panels, EXPECTED_DASHBOARD_PANELS,
        "the dashboard must carry exactly {EXPECTED_DASHBOARD_PANELS} querying panels, found {}",
        dashboard.panels
    );
    assert_eq!(
        dashboard.targets, EXPECTED_DASHBOARD_TARGETS,
        "the dashboard must carry exactly {EXPECTED_DASHBOARD_TARGETS} panel targets, found {}",
        dashboard.targets
    );
    assert_eq!(
        dashboard.names.len(),
        EXPECTED_DASHBOARD_METRIC_NAMES,
        "the dashboard must name exactly {EXPECTED_DASHBOARD_METRIC_NAMES} distinct Ravel \
         metrics, found {}: {:?}",
        dashboard.names.len(),
        dashboard.names
    );

    let body = rendered_bodies().await;
    let rendered = exposed_families(&body);
    let missing: Vec<&String> = dashboard
        .names
        .iter()
        .filter(|name| !is_rendered(name, &rendered))
        .collect();
    assert!(
        missing.is_empty(),
        "the dashboard graphs metrics no /metrics body renders: {missing:?}"
    );
}

/// What the dashboard covers beyond the rule file, and what it must not
/// leave uncovered.
///
/// Every metric a shipped rule alerts on has to be graphed here, so a page
/// has a panel to land on. The converse is not required and is not true: most
/// of the dashboard is context no threshold should page on.
#[test]
fn the_dashboard_graphs_every_metric_a_shipped_rule_alerts_on() {
    let groups = shipped_rule_groups();
    let mut alerted = BTreeSet::new();
    for alert in groups.iter().flat_map(|group| group.rules.iter()) {
        alerted.extend(metric_names(&alert.expr));
        for text in alert.annotations.values() {
            alerted.extend(metric_names(text));
        }
    }
    assert_eq!(
        alerted.len(),
        EXPECTED_METRIC_NAMES,
        "shipped rule file must name exactly {EXPECTED_METRIC_NAMES} distinct Ravel metrics"
    );

    let dashboard = shipped_dashboard();
    let ungraphed: Vec<&String> = alerted
        .iter()
        .filter(|name| !dashboard.names.contains(*name))
        .collect();
    assert!(
        ungraphed.is_empty(),
        "these metrics carry a shipped alert and no dashboard panel: {ungraphed:?}"
    );

    let dashboard_only = dashboard.names.difference(&alerted).count();
    assert_eq!(
        dashboard_only, EXPECTED_DASHBOARD_ONLY_NAMES,
        "the dashboard must graph exactly {EXPECTED_DASHBOARD_ONLY_NAMES} metrics no shipped rule \
         alerts on, found {dashboard_only}"
    );
}

/// The extractor reads metric names out of an EXPRESSION, and the two things
/// in a PromQL expression that look like identifiers and are not are a label
/// value and a template variable.
///
/// Pinned here rather than left to the dashboard, which today contains no
/// label value holding the `ravel_` substring: the guard is what keeps a
/// later `{job="ravel_server"}` filter from putting a name that is not a
/// metric into the set and failing a dashboard that is correct.
#[test]
fn the_extractor_reads_selectors_and_not_label_values_or_variables() {
    let names = target_metric_names(
        "sum by (op) (rate(ravel_store_calls_total{job=\"ravel_server\", pod=~\"$ravel_pod\"}\
         [$__rate_interval])) / clamp_min(ravel_store_ok_total, 1)",
    );
    assert_eq!(
        names,
        BTreeSet::from([
            "ravel_store_calls_total".to_string(),
            "ravel_store_ok_total".to_string(),
        ]),
        "only the two selectors are metric names; the job label value and the pod variable are not"
    );
}

/// The operator dashboard must not sit in the directory the quickstart
/// auto-provisions.
///
/// See `deploy/README.md`'s "Grafana dashboard" section for why: the
/// compose mount, the `type: file` provider, the `hostmetrics`-only
/// collector, and the blank-dashboard consequence. The placement is pinned
/// here too rather than left to that README sentence alone, since a rename
/// or move would otherwise pass silently.
#[test]
fn the_operator_dashboard_is_not_auto_provisioned_into_the_quickstart() {
    let provisioned = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../deploy/grafana/dashboards"
    );
    // Path::starts_with is COMPONENT-wise; str::starts_with is not, and
    // "dashboards-standalone" has "dashboards" as a string prefix, so the str
    // form would fire on the current, correct placement -- a file that has
    // never moved -- rather than on the move into the provisioned directory
    // this test exists to catch.
    assert!(
        !std::path::Path::new(DASHBOARD_FILE).starts_with(provisioned),
        "the operator dashboard {DASHBOARD_FILE} sits under {provisioned}; see \
         deploy/README.md's \"Grafana dashboard\" section for why that auto-provisions a blank \
         dashboard into the quickstart. Keep it outside that directory, or give the quickstart a \
         scrape path for ravel-server's /metrics first"
    );
    assert!(
        std::path::Path::new(DASHBOARD_FILE).exists(),
        "the operator dashboard must still exist at {DASHBOARD_FILE}; this test \
         is about WHERE it lives, and a missing file would pass the check above \
         while shipping no dashboard at all"
    );
}

/// [`is_rendered`]'s suffix acceptance is narrowed to histogram and summary
/// bases; a counter whose own name happens to end in `_count` must not slip
/// through the same way.
#[test]
fn is_rendered_accepts_a_suffix_only_on_a_histogram_or_summary_base() {
    let rendered = BTreeMap::from([
        (
            "ravel_store_latency_seconds".to_string(),
            "histogram".to_string(),
        ),
        (
            "ravel_query_duration_seconds".to_string(),
            "summary".to_string(),
        ),
        ("ravel_store_bytes_total".to_string(), "counter".to_string()),
    ]);

    assert!(
        is_rendered("ravel_store_latency_seconds_bucket", &rendered),
        "a histogram base must accept its _bucket suffix"
    );
    assert!(
        is_rendered("ravel_store_latency_seconds_sum", &rendered),
        "a histogram base must accept its _sum suffix"
    );
    assert!(
        is_rendered("ravel_query_duration_seconds_count", &rendered),
        "a summary base must accept its _count suffix"
    );
    assert!(
        !is_rendered("ravel_store_bytes_total_count", &rendered),
        "a counter base must not accept a _count suffix it never declared: \
         ravel_store_bytes_total is a counter, not a histogram or summary"
    );
}

#[test]
fn duration_grammar_accepts_known_good_examples() {
    for text in ["5m", "1h30m", "90s", "0s"] {
        assert!(
            validate_duration(text).is_ok(),
            "{text:?} is a valid Prometheus duration and must be accepted"
        );
    }
}

#[test]
fn duration_grammar_refuses_the_issues_examples() {
    for text in ["10 minutes", "5 m", "1.5h", "m", "30s5m"] {
        assert!(
            validate_duration(text).is_err(),
            "{text:?} is not a valid Prometheus duration and must be refused"
        );
    }
}

/// Every shipped `for:` value against Prometheus's duration grammar, and
/// every shipped `expr:` against Ravel's own PromQL parser.
///
/// Structure alone (`shipped_rule_groups`, via [`parse_rule_file`]) accepts
/// `for: 10 minutes` and an `expr` with an unbalanced bracket, because it
/// reads both as plain scalar text; see
/// `a_prose_for_duration_parses_as_structure_but_is_refused_by_the_grammar_check`
/// and
/// `an_unbalanced_bracket_in_expr_parses_as_structure_but_is_refused_by_the_parser`
/// for that contrast demonstrated directly. This test is the one that runs
/// both checks over the file Prometheus actually loads.
///
/// No shipped expression is excluded: every one of Ravel's own PromQL
/// constructs used here (aggregation, rate/increase, absent, comparisons,
/// `and`/`or`, label matchers) is accepted by
/// `ravel_promql::complexity_guard::parse_guarded`. If a future rule adds an
/// expression the parser refuses, that failure must be reported rather than
/// worked around, and the excluded expression named here with a reason
/// rather than silently dropped from [`EXPECTED_EXPRS_PARSED`].
#[test]
fn shipped_rule_for_and_expr_values_are_valid() {
    let groups = shipped_rule_groups();
    let alerts: Vec<&AlertRule> = groups.iter().flat_map(|group| group.rules.iter()).collect();

    let mut for_checked = 0usize;
    for alert in &alerts {
        if let Some(duration) = &alert.fires_after {
            validate_duration(duration).unwrap_or_else(|e| {
                panic!(
                    "alert {:?}: `for: {duration}` is not a valid Prometheus duration: {e}",
                    alert.name
                )
            });
            for_checked += 1;
        }
    }
    assert_eq!(
        for_checked, EXPECTED_FOR_VALUES_VALIDATED,
        "expected to validate exactly {EXPECTED_FOR_VALUES_VALIDATED} `for:` values, checked {for_checked}"
    );

    let mut expr_checked = 0usize;
    for alert in &alerts {
        parse_guarded(&alert.expr).unwrap_or_else(|e| {
            panic!(
                "alert {:?}: `expr` does not parse as PromQL: {e}",
                alert.name
            )
        });
        expr_checked += 1;
    }
    assert_eq!(
        expr_checked, EXPECTED_EXPRS_PARSED,
        "expected to parse exactly {EXPECTED_EXPRS_PARSED} `expr` values, parsed {expr_checked}"
    );
}

/// A minimal rule file, shaped exactly like the shipped one, used only to
/// demonstrate the two negative cases below without touching the shipped
/// file itself.
const FIXTURE_RULE_FILE: &str = "\
groups:
  - name: fixture-group
    rules:
      - alert: FixtureAlert
        expr: |
          up == 1
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: fixture alert
          runbook: docs/fixture.md#none
";

/// The failure issue #1928 names for `for:`: a prose duration parses as
/// structure (the reader has no idea what `minutes` means; it just reads a
/// plain scalar) and is refused only by Prometheus itself on load. The new
/// grammar check closes that gap.
#[test]
fn a_prose_for_duration_parses_as_structure_but_is_refused_by_the_grammar_check() {
    let corrupted = FIXTURE_RULE_FILE.replace("for: 5m", "for: 10 minutes");
    let groups = parse_rule_file(&corrupted).expect(
        "the structural parser accepts a plain-scalar `for:` value regardless of its \
         content; issue #1928 is about the value, not the structure",
    );
    let duration = groups[0].rules[0]
        .fires_after
        .as_deref()
        .expect("fixture rule carries a for:");
    assert_eq!(duration, "10 minutes");
    assert!(
        validate_duration(duration).is_err(),
        "`for: 10 minutes` must be refused: Prometheus's grammar has no unit named \
         `minutes` and no space between the number and the unit"
    );
}

/// The failure issue #1928 names for `expr:`: an unbalanced bracket inside a
/// block scalar parses as structure (the reader treats the whole block as
/// opaque text) and is refused only by Prometheus's PromQL parser on load.
/// The new parse check closes that gap.
#[test]
fn an_unbalanced_bracket_in_expr_parses_as_structure_but_is_refused_by_the_parser() {
    let corrupted = FIXTURE_RULE_FILE.replace("up == 1", "sum(up == 1");
    let groups = parse_rule_file(&corrupted).expect(
        "the structural parser reads `expr:` as an opaque block-scalar string; it does \
         not look inside for balanced brackets",
    );
    let expr = &groups[0].rules[0].expr;
    assert_eq!(expr, "sum(up == 1");
    assert!(
        parse_guarded(expr).is_err(),
        "an expr with an unbalanced bracket must be refused by the PromQL parser"
    );
}
