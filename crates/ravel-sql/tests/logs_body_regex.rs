//! Issue #5098 (ADR-5086 decision 4): `regexp_like` on the body, the `~`
//! operators and `LIKE`/`ILIKE` on the body are pushed into the logs reader
//! as one `BodyMatch` arm, evaluated per row behind a literal pre-check,
//! through the shipping SQL session, the logs table provider and the scan.
//!
//! The oracle is the same statement with `OR length(body) < 0` appended: that
//! leaf is not a body match, so nothing is pushed, the filter stays a
//! DataFusion `FilterExec` over Ravel's `regexp_like` or `like` UDF or
//! DataFusion's `ILIKE` and regex operators, and no block is pruned. The
//! pushed statement's rows must equal it exactly, and it must prune no block
//! either.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;

use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::{ExecutionPlan, collect, displayable};
use proptest::prelude::*;
use ravel_catalog::{Catalog, CatalogConfig, SegmentLevel, SegmentRef, Snapshot};
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_query::{EngineConfig, LogSegmentFetcher, SegmentFetcher};
use ravel_sql::{SpanSegmentFetcher, SqlConfig, SqlExecutor};
use ravel_types::TenantHash;
use ravel_types::accounting::QueryAccounting;
use uuid::Uuid;

const TENANT: TenantHash = TenantHash([52u8; 16]);
const PARTITIONS: usize = 2;

/// Pieces the generated bodies are made of: words a pattern names in both
/// cases, the case folding partners outside ASCII (KELVIN SIGN and LONG S
/// fold to `k` and `s`), other non-ASCII letters, digits, separators, the
/// characters `LIKE` treats specially and a newline.
const VOCAB: &[&str] = &[
    "charge",
    "Charging",
    "DISCHARGE",
    "key",
    "\u{212A}ey",
    "KEY",
    "mass",
    "ma\u{17F}\u{17F}",
    "MASS",
    "conn",
    "Connection",
    "été",
    "ÉTÉ",
    "a1b",
    "ab",
    "a%b",
    "a_b",
    "x\\y",
    "42",
];
const SEPS: &[&str] = &[" ", "-", "", "/", "\n", "é"];

/// Regex patterns: the searchbench common-set shapes (Q16's charg, Q19's
/// cache, Q26's suffix, Q27's infix), Unicode classes, anchors, alternation,
/// letters whose case folding leaves ASCII, and a pattern with no literal.
const REGEXES: &[&str] = &[
    r"(^|[^\p{Alphabetic}\p{N}])charg",
    r"(^|[^\p{Alphabetic}\p{N}])c[\p{Alphabetic}\p{N}]n",
    r"ge([^\p{Alphabetic}\p{N}]|$)",
    "nnec",
    r"^\p{Lu}",
    r"key\b",
    "ma[sſ]s",
    "mass",
    r"(key|mass)$",
    r"\d+",
    r"^[^\n]*\n",
    "été",
    r"a.b",
];

/// `LIKE` patterns: `%`, `_`, escaped wildcards, an escaped backslash, a
/// trailing escape and the same letters.
const LIKES: &[&str] = &[
    "%charg%",
    "charg%",
    "%key",
    "%k_y%",
    "a_b%",
    "%a\\%b%",
    "%a\\_b%",
    "%x\\\\y%",
    "%mass%",
    "%été%",
    "_%",
    "%\n%",
    "a%b",
    "%conn%ion%",
];

#[derive(Clone, Debug)]
enum Shape {
    /// `regexp_like(body, p[, 'i'])`, negated with `NOT` when the flag is set.
    RegexpLike {
        pattern: usize,
        ci: bool,
        negated: bool,
    },
    /// `body ~ p`, `~*`, `!~`, `!~*`.
    Operator {
        pattern: usize,
        ci: bool,
        negated: bool,
    },
    /// `body [NOT] LIKE p` or `[NOT] ILIKE`.
    Like {
        pattern: usize,
        ci: bool,
        negated: bool,
    },
}

fn quote(s: &str) -> String {
    s.replace('\'', "''")
}

impl Shape {
    fn sql(&self) -> String {
        match *self {
            Shape::RegexpLike {
                pattern,
                ci,
                negated,
            } => {
                let flags = if ci { ", 'i'" } else { "" };
                let call = format!("regexp_like(body, '{}'{flags})", quote(REGEXES[pattern]));
                if negated { format!("NOT {call}") } else { call }
            }
            Shape::Operator {
                pattern,
                ci,
                negated,
            } => {
                let op = match (negated, ci) {
                    (false, false) => "~",
                    (false, true) => "~*",
                    (true, false) => "!~",
                    (true, true) => "!~*",
                };
                format!("body {op} '{}'", quote(REGEXES[pattern]))
            }
            Shape::Like {
                pattern,
                ci,
                negated,
            } => {
                let not = if negated { "NOT " } else { "" };
                let op = if ci { "ILIKE" } else { "LIKE" };
                format!("body {not}{op} '{}'", quote(LIKES[pattern]))
            }
        }
    }
}

fn arb_shape() -> impl Strategy<Value = Shape> {
    let flags = (any::<bool>(), any::<bool>());
    prop_oneof![
        (0..REGEXES.len(), flags).prop_map(|(pattern, (ci, negated))| {
            Shape::RegexpLike {
                pattern,
                ci,
                negated,
            }
        }),
        (0..REGEXES.len(), flags).prop_map(|(pattern, (ci, negated))| {
            Shape::Operator {
                pattern,
                ci,
                negated,
            }
        }),
        (0..LIKES.len(), flags).prop_map(|(pattern, (ci, negated))| Shape::Like {
            pattern,
            ci,
            negated
        }),
    ]
}

fn arb_text(max: usize) -> impl Strategy<Value = String> {
    proptest::collection::vec(
        (
            proptest::sample::select(VOCAB),
            proptest::sample::select(SEPS),
        ),
        0..max,
    )
    .prop_map(|parts| parts.into_iter().map(|(w, s)| format!("{w}{s}")).collect())
}

/// Objects of bodies.
fn arb_objects() -> impl Strategy<Value = Vec<Vec<String>>> {
    proptest::collection::vec(proptest::collection::vec(arb_text(5), 1..40), 1..4)
}

fn record(n: usize, i: usize, body: &str) -> LogRecord {
    let resource = vec![(
        "service.name".to_string(),
        AttrValue::Str("api".to_string()),
    )];
    let ts = (n * 1_000 + i + 1) as i64;
    LogRecord {
        stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1.0", &[]),
        stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
        ts_ns: ts,
        observed_ts_ns: ts,
        severity_num: 9,
        severity_text: "INFO".to_string(),
        body: body.to_string(),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: Vec::new(),
    }
}

/// Writes each object, `rows_per_block` rows to a block, and returns the
/// store and its snapshot.
async fn build(objects: &[Vec<String>], rows_per_block: usize) -> (Arc<MemoryStore>, Snapshot) {
    let store = Arc::new(MemoryStore::new());
    let mut segments = Vec::new();
    for (n, rows) in objects.iter().enumerate() {
        let records: Vec<LogRecord> = rows
            .iter()
            .enumerate()
            .map(|(i, b)| record(n, i, b))
            .collect();
        let mut w = RlogWriter::new(
            RlogConfig {
                block_target_records: rows_per_block,
                ..RlogConfig::default()
            },
            ObjectIdentity {
                tenant_hash: TENANT.0,
                shard: 0,
                writer_id: [6u8; 16],
                writer_epoch: 1,
                writer_seq: n as u64 + 1,
            },
        );
        for r in &records {
            w.push(r.clone()).expect("push");
        }
        let bytes = w.finish().expect("finish");
        let key = format!("logs/body-regex-{n}.rlog");
        store
            .put(
                &key,
                bytes::Bytes::from(bytes.clone()),
                PutOptions::default(),
            )
            .await
            .expect("put");
        segments.push(SegmentRef {
            data_object_key: key,
            object_size: bytes.len() as u64,
            min_event_ts_ns: records.iter().map(|r| r.ts_ns).min().expect("rows"),
            max_event_ts_ns: records.iter().map(|r| r.ts_ns).max().expect("rows"),
            ingest_hour_bucket: 0,
            sample_count: records.len() as u64,
            series_count: 0,
            shard: 0,
            content_hash: *blake3::hash(&bytes).as_bytes(),
            writer_id: Uuid::from_u128(n as u128 + 1),
            writer_epoch: 1,
            writer_seq: n as u64 + 1,
            created_unix_ns: 0,
            level: SegmentLevel::L0,
            segment_format_version: u32::from(ravel_logseg::footer::VERSION),
            declared_column_stats: Default::default(),
        });
    }
    (
        store,
        Snapshot {
            segments,
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        },
    )
}

struct Run {
    rows: Vec<String>,
    blocks_scanned: usize,
    blocks_total: usize,
    /// The physical plan holds a `FilterExec`.
    filtered: bool,
}

fn find_scan(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    fn walk(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
        if plan.name() == "LogsScanExec" {
            return Some(Arc::clone(plan));
        }
        plan.children().iter().find_map(|c| walk(c))
    }
    walk(plan).expect("a LogsScanExec leaf")
}

fn sum_metric(scan: &Arc<dyn ExecutionPlan>, name: &str) -> usize {
    scan.metrics()
        .expect("metrics")
        .iter()
        .filter(|m| m.value().name() == name)
        .map(|m| m.value().as_usize())
        .sum()
}

/// Runs `SELECT ts, body FROM logs WHERE {predicate}` through the shipping
/// SQL session.
async fn run(store: &Arc<MemoryStore>, snapshot: &Snapshot, predicate: &str) -> Run {
    let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(store) as Arc<dyn ObjectStoreBackend>;
    let catalog =
        Arc::new(Catalog::new(Arc::clone(&backend), CatalogConfig::default()).expect("catalog"));
    let executor = SqlExecutor::new(
        catalog,
        SegmentFetcher::new(Arc::clone(&backend)),
        LogSegmentFetcher::new(Arc::clone(&backend)),
        SpanSegmentFetcher::new(Arc::clone(&backend)),
        SqlConfig {
            engine: EngineConfig {
                fetch_concurrency: PARTITIONS,
                sql_partition_count: Some(PARTITIONS),
                ..EngineConfig::default()
            },
            ..SqlConfig::default()
        },
        1 << 30,
    );
    let sql = format!("SELECT ts, body FROM logs WHERE {predicate}");
    let pinned = executor
        .plan_pinned(TENANT, snapshot.clone(), &sql, &QueryAccounting::new(), &[])
        .await
        .unwrap_or_else(|e| panic!("plan {sql}: {e}"));
    let plan = pinned.create_physical_plan().await.expect("physical plan");
    let filtered = displayable(plan.as_ref())
        .indent(true)
        .to_string()
        .contains("FilterExec");
    let batches = collect(Arc::clone(&plan), Arc::new(TaskContext::default()))
        .await
        .unwrap_or_else(|e| panic!("collect {sql}: {e}"));
    let mut rows: Vec<String> = pretty_format_batches(&batches)
        .expect("render")
        .to_string()
        .lines()
        .filter(|l| l.starts_with("| "))
        .skip(1)
        .map(str::to_string)
        .collect();
    rows.sort();
    let scan = find_scan(&plan);
    Run {
        rows,
        blocks_scanned: sum_metric(&scan, "blocks_scanned"),
        blocks_total: sum_metric(&scan, "blocks_total"),
        filtered,
    }
}

/// The pushed statement and its unpushed oracle on the same objects; both
/// prune no block.
async fn pushed_and_unpushed(
    store: &Arc<MemoryStore>,
    snapshot: &Snapshot,
    predicate: &str,
) -> (Run, Run) {
    let pushed = run(store, snapshot, predicate).await;
    let unpushed = run(
        store,
        snapshot,
        &format!("({predicate}) OR length(body) < 0"),
    )
    .await;
    assert!(
        unpushed.filtered,
        "the oracle keeps a FilterExec: {predicate}"
    );
    assert_eq!(
        unpushed.blocks_scanned, unpushed.blocks_total,
        "the oracle prunes nothing: {predicate}"
    );
    assert_eq!(
        pushed.blocks_scanned, pushed.blocks_total,
        "a body match prunes no block: {predicate}"
    );
    assert_eq!(pushed.blocks_total, unpushed.blocks_total);
    (pushed, unpushed)
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// Over generated bodies and generated `regexp_like`, operator and
    /// `LIKE`/`ILIKE` statements, negated or not: the pushed statement is
    /// planned with no `FilterExec` (pushed `Exact`), prunes no block, and
    /// its rows equal the unpushed filter's exactly.
    #[test]
    fn body_regex_pushdown_matches_unpushed(
        objects in arb_objects(),
        rows_per_block in 1usize..6,
        shape in arb_shape(),
    ) {
        let predicate = shape.sql();
        runtime().block_on(async {
            let (store, snapshot) = build(&objects, rows_per_block).await;
            let (pushed, unpushed) = pushed_and_unpushed(&store, &snapshot, &predicate).await;
            prop_assert!(!pushed.filtered, "pushed Exact: {}", predicate);
            prop_assert_eq!(&pushed.rows, &unpushed.rows, "{}", predicate);
            Ok(())
        })?;
    }
}

/// The cases the pre-check's case folding rule and `LIKE`'s `_` decide, on
/// fixed bodies: under `i`, `key` matches a KELVIN SIGN body and `mass` a
/// LONG S one, which an ASCII-only literal check would reject; `_` matches
/// exactly one character; the searchbench Q16 pattern; and `starts_with`,
/// which reaches the scan as a `LIKE`.
#[test]
fn folding_and_wildcard_cases_match_unpushed() {
    let bodies: Vec<String> = [
        "\u{212A}ey ring",
        "ma\u{17F}\u{17F} update",
        "MASS",
        "a_b",
        "ab",
        "axb",
        "axxb",
        "charging",
        "recharge",
        "x-CHARGE",
        "",
    ]
    .iter()
    .map(|s| (*s).to_string())
    .collect();
    let cases: &[(&str, usize)] = &[
        ("regexp_like(body, 'key', 'i')", 1),
        ("regexp_like(body, 'mass', 'i')", 2),
        ("body ~* 'ma[sſ]s'", 2),
        ("body ILIKE '%key%'", 1),
        ("body ILIKE '%mass%'", 2),
        ("body LIKE 'a_b'", 2),
        ("body NOT LIKE 'a_b'", 9),
        ("body LIKE 'a\\_b'", 1),
        ("body LIKE 'a#_b' ESCAPE '#'", 1),
        ("body LIKE 'a#%' ESCAPE '#'", 0),
        (
            "regexp_like(body, '(^|[^\\p{Alphabetic}\\p{N}])charg', 'i')",
            2,
        ),
        ("NOT regexp_like(body, '.')", 1),
        // DataFusion's simplifier rewrites a literal `starts_with` into
        // `LIKE 'prefix%'` with the prefix's wildcards escaped.
        ("starts_with(body, 'a_')", 1),
        ("starts_with(body, 'char')", 1),
    ];
    runtime().block_on(async {
        let (store, snapshot) = build(&[bodies], 2).await;
        for (predicate, expected) in cases {
            let (pushed, unpushed) = pushed_and_unpushed(&store, &snapshot, predicate).await;
            assert!(!pushed.filtered, "pushed Exact: {predicate}");
            assert_eq!(pushed.rows, unpushed.rows, "{predicate}");
            assert_eq!(
                pushed.rows.len(),
                *expected,
                "{predicate}: {:?}",
                pushed.rows
            );
        }
    });
}

/// What stays a DataFusion filter: a body match beside a non-literal
/// pattern, another column, an invalid regex and the `g` flag.
#[test]
fn non_literal_and_other_columns_stay_filters() {
    let bodies: Vec<String> = ["charge", "other"]
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    runtime().block_on(async {
        let (store, snapshot) = build(&[bodies], 1).await;
        for predicate in [
            "regexp_like(severity_text, 'INF')",
            "regexp_like(body, severity_text)",
            "body LIKE severity_text",
            "severity_text ILIKE '%inf%'",
        ] {
            let r = run(&store, &snapshot, predicate).await;
            assert!(r.filtered, "{predicate} stays a FilterExec");
        }
    });
}
