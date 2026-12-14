//! Issue #5097 (ADR-5086 decision 3): an AND/OR/NOT tree of `has_word` on one
//! column is pushed into the logs reader as one `HasWordTree` arm, through
//! the shipping SQL session, the logs table provider and the scan.
//!
//! The oracle is the same statement with `OR length(body) < 0` appended: that
//! leaf is not a `has_word` call, so the rewrite declines the whole tree, the
//! filter stays a DataFusion `FilterExec` over the `has_word` UDF, and no
//! block is pruned. The pushed statement's rows must equal it exactly.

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

const TENANT: TenantHash = TenantHash([51u8; 16]);
const PARTITIONS: usize = 2;

/// Tokens the generated values are made of.
const VOCAB: &[&str] = &[
    "error",
    "failed",
    "charge",
    "cache",
    "connection",
    "timeout",
    "ERROR",
    "other",
];
const SEPS: &[&str] = &[" ", ", ", "/", " - "];

/// Words a tree's leaves draw from: single tokens, a case variant, two
/// phrases that occur as consecutive tokens in either order, an absent word,
/// and a word with no tokens.
const WORDS: &[&str] = &[
    "error",
    "failed",
    "charge",
    "cache",
    "Connection Timeout",
    "timeout connection",
    "absent",
    " - ",
];

#[derive(Clone, Debug)]
enum Tree {
    Leaf(usize),
    And(Vec<Tree>),
    Or(Vec<Tree>),
    Not(Box<Tree>),
}

impl Tree {
    fn sql(&self, column: &str, words: &[&str]) -> String {
        match self {
            Tree::Leaf(i) => format!("has_word({column}, '{}')", words[*i % words.len()]),
            Tree::And(c) => join(c, " AND ", column, words),
            Tree::Or(c) => join(c, " OR ", column, words),
            Tree::Not(c) => format!("NOT ({})", c.sql(column, words)),
        }
    }

    fn has_not(&self) -> bool {
        match self {
            Tree::Leaf(_) => false,
            Tree::And(c) | Tree::Or(c) => c.iter().any(Tree::has_not),
            Tree::Not(_) => true,
        }
    }
}

fn join(children: &[Tree], op: &str, column: &str, words: &[&str]) -> String {
    let parts: Vec<String> = children.iter().map(|c| c.sql(column, words)).collect();
    format!("({})", parts.join(op))
}

/// Trees up to depth 4 whose leaves index the case's word pool.
fn arb_tree() -> impl Strategy<Value = Tree> {
    (0usize..6)
        .prop_map(Tree::Leaf)
        .prop_recursive(4, 24, 3, |inner| {
            prop_oneof![
                proptest::collection::vec(inner.clone(), 2..4).prop_map(Tree::And),
                proptest::collection::vec(inner.clone(), 2..4).prop_map(Tree::Or),
                inner.prop_map(|t| Tree::Not(Box::new(t))),
            ]
        })
}

/// 1 to 6 distinct words from [`WORDS`].
fn arb_words() -> impl Strategy<Value = Vec<&'static str>> {
    proptest::sample::subsequence(WORDS, 1..=6).prop_shuffle()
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

/// Objects of `(body, severity_text)` rows.
fn arb_objects() -> impl Strategy<Value = Vec<Vec<(String, String)>>> {
    proptest::collection::vec(
        proptest::collection::vec((arb_text(6), arb_text(2)), 1..40),
        1..4,
    )
}

fn record(n: usize, i: usize, body: &str, severity_text: &str) -> LogRecord {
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
        severity_text: severity_text.to_string(),
        body: body.to_string(),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: Vec::new(),
    }
}

/// Writes each object, `rows_per_block` rows to a block, and returns the
/// store and its snapshot.
async fn build(
    objects: &[Vec<(String, String)>],
    rows_per_block: usize,
) -> (Arc<MemoryStore>, Snapshot) {
    let store = Arc::new(MemoryStore::new());
    let mut segments = Vec::new();
    for (n, rows) in objects.iter().enumerate() {
        let records: Vec<LogRecord> = rows
            .iter()
            .enumerate()
            .map(|(i, (b, s))| record(n, i, b, s))
            .collect();
        let mut w = RlogWriter::new(
            RlogConfig {
                block_target_records: rows_per_block,
                ..RlogConfig::default()
            },
            ObjectIdentity {
                tenant_hash: TENANT.0,
                shard: 0,
                writer_id: [5u8; 16],
                writer_epoch: 1,
                writer_seq: n as u64 + 1,
            },
        );
        for r in &records {
            w.push(r.clone()).expect("push");
        }
        let bytes = w.finish().expect("finish");
        let key = format!("logs/has-word-tree-{n}.rlog");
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

/// Runs `SELECT ts, body, severity_text FROM logs WHERE {predicate}` through
/// the shipping SQL session.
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
    let sql = format!("SELECT ts, body, severity_text FROM logs WHERE {predicate}");
    let pinned = executor
        .plan_pinned(TENANT, snapshot.clone(), &sql, &QueryAccounting::new(), &[])
        .await
        .expect("plan");
    let plan = pinned.create_physical_plan().await.expect("physical plan");
    let filtered = displayable(plan.as_ref())
        .indent(true)
        .to_string()
        .contains("FilterExec");
    let batches = collect(Arc::clone(&plan), Arc::new(TaskContext::default()))
        .await
        .expect("collect");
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

/// The pushed statement and its unpushed oracle on the same objects.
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
    (pushed, unpushed)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// Over generated trees (depth up to 4, AND/OR/NOT, 1 to 6 distinct
    /// words including phrases and a token-less word) on `body` or
    /// `severity_text`, and generated values: the pushed statement is
    /// planned with no `FilterExec` (the tree is pushed `Exact`), and its
    /// rows equal the unpushed `has_word` UDF filter's exactly. A tree whose
    /// root is NOT over a subtree with no NOT prunes no block (DataFusion may
    /// push the NOT to the leaves; every leaf is then negated, and unknown to
    /// the bloom).
    #[test]
    fn has_word_tree_pushdown_matches_unpushed(
        objects in arb_objects(),
        rows_per_block in 1usize..6,
        words in arb_words(),
        tree in arb_tree(),
        on_severity in any::<bool>(),
    ) {
        let column = if on_severity { "severity_text" } else { "body" };
        let predicate = tree.sql(column, &words);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (store, snapshot) = build(&objects, rows_per_block).await;
            let (pushed, unpushed) = pushed_and_unpushed(&store, &snapshot, &predicate).await;
            prop_assert!(!pushed.filtered, "pushed Exact: {}", predicate);
            prop_assert_eq!(&pushed.rows, &unpushed.rows, "{}", predicate);
            prop_assert_eq!(pushed.blocks_total, unpushed.blocks_total);
            if let Tree::Not(inner) = &tree
                && !inner.has_not()
            {
                prop_assert_eq!(
                    pushed.blocks_scanned, pushed.blocks_total,
                    "a NOT at the root prunes no block: {}", predicate
                );
            }
            Ok(())
        })?;
    }
}

/// The bloom-separable half of `has_word_tree_pushdown_matches_unpushed`: one
/// row to a block, and each block's body holds one fixed set of words, so
/// the bloom can prove a NOT-free tree false on most blocks.
///
/// - Q09's shape, `(error AND failed) OR (charge AND cache)`, scans fewer
///   blocks than the total and at least the 24 blocks holding a pair, and
///   its rows equal the unpushed filter's. An OR pruned when one child is
///   provably false would drop the pair blocks.
/// - The same tree under a NOT at the root prunes no block, and its rows
///   equal the unpushed filter's.
/// - `(error AND failed) OR NOT (error OR failed OR other)` keeps every
///   block (an OR with an unknown child), so the row match alone rejects the
///   blocks holding `error` alone or `failed` alone: an AND read as an OR at
///   depth 2 would return them.
#[test]
fn has_word_tree_pushdown_matches_unpushed_on_a_separable_fixture() {
    const BODIES: &[&str] = &[
        "error failed",
        "error",
        "failed",
        "charge cache",
        "charge",
        "cache",
        "other",
        "other words",
    ];
    let objects: Vec<Vec<(String, String)>> = (0..3)
        .map(|n| {
            (0..32)
                .map(|i| {
                    (
                        format!("{} {n}x{i}", BODIES[i % BODIES.len()]),
                        "INFO".to_string(),
                    )
                })
                .collect()
        })
        .collect();
    let q09 = "(has_word(body, 'error') AND has_word(body, 'failed')) \
               OR (has_word(body, 'charge') AND has_word(body, 'cache'))";
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let (store, snapshot) = build(&objects, 1).await;

        let (pushed, unpushed) = pushed_and_unpushed(&store, &snapshot, q09).await;
        assert!(!pushed.filtered);
        assert_eq!(pushed.blocks_total, 96);
        assert_eq!(pushed.rows.len(), 24, "{:?}", pushed.rows);
        assert_eq!(pushed.rows, unpushed.rows);
        assert!(
            pushed.blocks_scanned >= 24 && pushed.blocks_scanned < pushed.blocks_total,
            "scanned {} of {}",
            pushed.blocks_scanned,
            pushed.blocks_total
        );

        let negated = format!("NOT ({q09})");
        let (pushed, unpushed) = pushed_and_unpushed(&store, &snapshot, &negated).await;
        assert!(!pushed.filtered);
        assert_eq!(pushed.rows.len(), 72);
        assert_eq!(pushed.rows, unpushed.rows);
        assert_eq!(
            pushed.blocks_scanned, pushed.blocks_total,
            "a NOT at the root prunes no block"
        );

        // A NOT beside the pairs keeps every block, so the row match alone
        // decides the `error` and `failed` rows.
        let beside = "(has_word(body, 'error') AND has_word(body, 'failed')) \
                      OR NOT (has_word(body, 'error') OR has_word(body, 'failed') \
                      OR has_word(body, 'other'))";
        let (pushed, unpushed) = pushed_and_unpushed(&store, &snapshot, beside).await;
        assert!(!pushed.filtered);
        assert_eq!(pushed.rows.len(), 48, "{:?}", pushed.rows);
        assert_eq!(pushed.rows, unpushed.rows);
        assert_eq!(pushed.blocks_scanned, pushed.blocks_total);
    });
}
