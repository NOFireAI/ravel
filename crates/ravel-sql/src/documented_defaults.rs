//! The defaults of this crate the documents state, generated into
//! `docs/reference/ravel-sql-defaults.tsv` (ADR-5696, optional crate
//! amendment).
//!
//! `scripts/check_docs.py` (rule PIN) compares the figures in the documents
//! with that file. The format is the one `ravel-server` writes for its own
//! flags. No row may depend on a cargo feature: every build renders the same
//! file.
#![allow(clippy::expect_used)]

use std::fmt::Write as _;

use crate::{SqlConfig, complexity_guard};

/// Set to `1` to rewrite the manifest instead of comparing it.
const UPDATE_ENV: &str = "RAVEL_UPDATE_CLI_REFERENCE";

const MANIFEST_PATH: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../docs/reference/ravel-sql-defaults.tsv"
);

struct Row {
    key: &'static str,
    value: usize,
    source: &'static str,
}

/// A row whose source is the expression its value is computed from.
macro_rules! row {
    ($key:literal, $value:expr) => {
        Row {
            key: $key,
            value: stated($value),
            source: concat!("ravel_sql::", stringify!($value)),
        }
    };
}

/// The figure of a default that may be an `Option`. `None` turns the setting
/// off, and then no document can state a number for it.
fn stated(value: impl Into<Option<usize>>) -> usize {
    value
        .into()
        .expect("a default a document states as a number is on")
}

fn documented_defaults() -> Vec<Row> {
    vec![
        row!(
            "const:sql.bounded_groups_max_limit",
            SqlConfig::default().bounded_groups_max_limit
        ),
        row!(
            "const:sql.bounded_top_keys_max_limit",
            SqlConfig::default().bounded_top_keys_max_limit
        ),
        row!(
            "const:sql.late_materialization_extra_columns",
            SqlConfig::default().late_materialization_extra_columns
        ),
        row!(
            "const:sql.max_statement_complexity",
            complexity_guard::MAX_STATEMENT_COMPLEXITY
        ),
        row!(
            "const:sql.partition_topk_max_limit",
            SqlConfig::default().partition_topk_max_limit
        ),
    ]
}

/// The manifest: a header line, then one tab-separated line per row, sorted by
/// key. Every row is a count.
fn render_manifest(mut rows: Vec<Row>) -> String {
    rows.sort_by_key(|row| row.key);
    let mut out = String::from("key\tvalue\tunit\tsource\n");
    for Row { key, value, source } in &rows {
        writeln!(out, "{key}\t{value}\tcount\t{source}").expect("a String takes every write");
    }
    out
}

#[test]
fn defaults_manifest_is_current() {
    let rendered = render_manifest(documented_defaults());
    if std::env::var(UPDATE_ENV).as_deref() == Ok("1") {
        std::fs::write(MANIFEST_PATH, &rendered)
            .unwrap_or_else(|e| panic!("writing {MANIFEST_PATH}: {e}"));
    }
    let committed = std::fs::read_to_string(MANIFEST_PATH)
        .unwrap_or_else(|e| panic!("reading {MANIFEST_PATH}: {e}"));
    assert_eq!(
        committed, rendered,
        "docs/reference/ravel-sql-defaults.tsv is stale; regenerate with: \
         {UPDATE_ENV}=1 cargo test -p ravel-sql defaults_manifest_is_current"
    );
}
