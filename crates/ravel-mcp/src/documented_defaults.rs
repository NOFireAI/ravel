//! The constants of this crate the documents state, generated into
//! `docs/reference/ravel-mcp-defaults.tsv` (ADR-5696, optional crate
//! amendment).
//!
//! `scripts/check_docs.py` (rule PIN) compares the figures in the documents
//! with that file. The format is the one `ravel-server` writes for its own
//! flags. No row may depend on a cargo feature: every build renders the same
//! file.
#![allow(clippy::expect_used)]

use std::fmt::Write as _;

use crate::{budget, cursor, envelope, tools};

/// Set to `1` to rewrite the manifest instead of comparing it.
const UPDATE_ENV: &str = "RAVEL_UPDATE_CLI_REFERENCE";

const MANIFEST_PATH: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../docs/reference/ravel-mcp-defaults.tsv"
);

struct Row {
    key: &'static str,
    value: String,
    unit: &'static str,
    source: &'static str,
}

/// A row whose source is the expression its value is computed from.
macro_rules! row {
    ($key:literal, $value:expr, $unit:literal) => {
        Row {
            key: $key,
            value: $value.to_string(),
            unit: $unit,
            source: concat!("ravel_mcp::", stringify!($value)),
        }
    };
}

fn documented_defaults() -> Vec<Row> {
    vec![
        row!(
            "const:mcp.describe_data.families_per_page",
            tools::describe_data::FAMILIES_PER_PAGE,
            "count"
        ),
        row!(
            "const:mcp.find_labels.resolution_segments",
            tools::find_labels::LABEL_RESOLUTION_SEGMENTS,
            "count"
        ),
        row!(
            "const:mcp.max_cursor_bytes",
            envelope::CURSOR_BOUND,
            "bytes"
        ),
        row!(
            "const:mcp.max_response_bytes",
            budget::DEFAULT_MAX_RESPONSE_BYTES,
            "bytes"
        ),
        row!(
            "const:mcp.max_response_bytes_ceiling",
            budget::McpBudgetConfig::default().max_response_bytes_ceiling,
            "bytes"
        ),
        row!(
            "const:mcp.max_response_bytes_floor",
            budget::MAX_RESPONSE_BYTES_FLOOR,
            "bytes"
        ),
        row!("const:mcp.max_rows", budget::DEFAULT_MAX_ROWS, "count"),
        row!(
            "const:mcp.max_token_bytes",
            cursor::MAX_TOKEN_BYTES,
            "bytes"
        ),
    ]
}

/// The manifest: a header line, then one tab-separated line per row, sorted by
/// key.
fn render_manifest(mut rows: Vec<Row>) -> String {
    rows.sort_by_key(|row| row.key);
    let mut out = String::from("key\tvalue\tunit\tsource\n");
    for Row {
        key,
        value,
        unit,
        source,
    } in &rows
    {
        writeln!(out, "{key}\t{value}\t{unit}\t{source}").expect("a String takes every write");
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
        "docs/reference/ravel-mcp-defaults.tsv is stale; regenerate with: \
         {UPDATE_ENV}=1 cargo test -p ravel-mcp defaults_manifest_is_current"
    );
}
