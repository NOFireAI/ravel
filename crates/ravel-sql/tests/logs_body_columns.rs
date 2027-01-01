//! Declared log body paths as typed SQL columns (ADR-5699 decisions 3, 6 and
//! 8, issue #5763): the same answer from every stored object, whether its
//! writer extracted the path into a column or not.
//!
//! Objects are written by the real `RlogWriter` in the three forms a table can
//! hold: RLOG 5, RLOG 6 listing no path, and RLOG 6 listing the path. Every
//! record also carries an attribute of the body column's SQL name with another
//! value, at record, resource and scope level, and the segments carry stamps
//! and `.cstat` entries for it, so an answer taken from the attribute shows.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use datafusion::arrow::array::{Array, RecordBatch};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::physical_plan::{ExecutionPlan, collect, displayable};
use datafusion::prelude::SessionContext;
use proptest::prelude::*;
use ravel_cache::{Cache, CacheLimits};
use ravel_catalog::{
    Catalog, CatalogConfig, DeclaredColumnStats, LoadedColumnStats, SegmentLevel, SegmentRef,
    Snapshot,
};
use ravel_commit::declared_stats::encode as encode_stamp;
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_logseg::field_dir::{FieldDir, FieldOrigin};
use ravel_logseg::footer::{self, VERSION, VERSION_6, WriteVersion, kind};
use ravel_logseg::key_index::KeyType;
use ravel_logseg::page_dir::PageDir;
use ravel_logseg::record::{COL_BODY, COL_STREAM_REF, COL_TS};
use ravel_logseg::{
    AttrValue, BodyPathColumn, BodyPathType, BodyPathValue, LogRecord, ObjectIdentity, RlogConfig,
    RlogWriter, body_path_value, read_section, stream_attrs_bytes,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_proto::catalog::v1::{ColumnStat, ColumnStatsSegment, ColumnValue, column_value::Kind};
use ravel_query::{
    BlockRangeFetcher, CacheFetchError, EngineConfig, LogSegmentFetcher, PhaseAccounting,
    SegmentFetcher,
};
use ravel_sql::esql::{self, EsqlError, EsqlRequest, PrepareContext};
use ravel_sql::{
    BodyPathFallbackStats, DeclaredColumn, DeclaredType, KeyIndexDeclaration, LiveAccounting,
    LogsTableProvider, SessionTable, SpanSegmentFetcher, SpillDecision, SqlConfig, SqlError,
    SqlExecutor, SqlRequest, SqlStats, StaticDeclaredColumns, TenantMemoryAccountant,
    ValidationError, build_session,
};
use ravel_types::accounting::QueryAccounting;
use ravel_types::declared_stats::{DeclaredColumnStat, DeclaredStatType, DeclaredStatValue};
use ravel_types::logstream::log_stream_id;
use ravel_types::{Signal, TenantHash, TenantId, TimeRange};
use uuid::Uuid;

fn tenant() -> TenantId {
    TenantId::new("body-columns-5763".to_string())
}

// --- objects ---------------------------------------------------------------

/// How an object was written.
#[derive(Clone, Debug)]
enum Form {
    /// RLOG 5.
    V5,
    /// RLOG 6 listing these `(path, type)` pairs.
    V6(Vec<(Vec<String>, BodyPathType)>),
    /// Either version with the indexes it asks for.
    Indexed {
        six: bool,
        /// The listed paths, none at RLOG 5.
        columns: Vec<BodyPathColumn>,
        /// Attributes in POSTINGS.
        postings: Vec<String>,
        /// Attributes in KEY_IDX.
        key_index: Vec<(String, KeyType)>,
    },
}

#[derive(Clone, Debug)]
struct Object {
    name: String,
    form: Form,
    records: Vec<LogRecord>,
    cfg: RlogConfig,
}

fn path(keys: &[&str]) -> Vec<String> {
    keys.iter().map(|k| k.to_string()).collect()
}

/// The pairs of [`declared`].
fn pairs() -> Vec<(Vec<String>, BodyPathType)> {
    vec![
        (path(&["n"]), BodyPathType::I64),
        (path(&["s"]), BodyPathType::Str),
        (path(&["o", "b"]), BodyPathType::Bool),
    ]
}

/// Three body columns. `num` and its path `n` differ on purpose, and both
/// `num` and `s` are attribute names too.
fn declared() -> Vec<DeclaredColumn> {
    vec![
        DeclaredColumn::from_body_path("num", path(&["n"]), BodyPathType::I64),
        DeclaredColumn::from_body_path("s", path(&["s"]), BodyPathType::Str),
        DeclaredColumn::from_body_path("flag", path(&["o", "b"]), BodyPathType::Bool),
    ]
}

/// The value of attribute `num` at record level, far from every body value.
fn attr_num(ts: i64) -> i64 {
    1_000_000 + ts
}

/// A record whose attributes `num`, `s` and `flag` hold values other than the
/// body's, at record, resource and scope level.
fn rec(ts: i64, body: &str) -> LogRecord {
    let resource = vec![
        (
            "service.name".to_string(),
            AttrValue::Str("api".to_string()),
        ),
        ("num".to_string(), AttrValue::I64(-777)),
        ("s".to_string(), AttrValue::Str("from resource".to_string())),
    ];
    let scope = vec![("num".to_string(), AttrValue::I64(-888))];
    LogRecord {
        stream_id: log_stream_id(&resource, "scope", "1.0", &scope),
        stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &scope),
        ts_ns: ts,
        observed_ts_ns: ts,
        severity_num: 9,
        severity_text: "INFO".to_string(),
        body: body.to_string(),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: vec![
            ("num".to_string(), AttrValue::I64(attr_num(ts))),
            (
                "s".to_string(),
                AttrValue::Str("from attribute".to_string()),
            ),
            ("flag".to_string(), AttrValue::Bool(ts % 2 == 0)),
            ("dur".to_string(), AttrValue::I64(ts % 3)),
        ],
    }
}

fn object(name: &str, form: Form, rows: &[(i64, &str)]) -> Object {
    Object {
        name: name.to_string(),
        form,
        records: rows.iter().map(|&(ts, body)| rec(ts, body)).collect(),
        cfg: RlogConfig::default(),
    }
}

fn encode(object: &Object, seq: u64) -> (Vec<u8>, u16) {
    let writer = RlogWriter::new(
        object.cfg,
        ObjectIdentity {
            tenant_hash: tenant().hash().0,
            shard: 0,
            writer_id: [3u8; 16],
            writer_epoch: 1,
            writer_seq: seq,
        },
    );
    let v6 = |writer: RlogWriter, columns: Vec<BodyPathColumn>| {
        let writer = writer
            .with_write_version(WriteVersion::new(VERSION_6).expect("v6 in window"))
            .with_body_paths(columns);
        (writer, VERSION_6)
    };
    let (mut writer, version) = match &object.form {
        Form::V5 => (writer, VERSION),
        Form::V6(listed) => v6(
            writer,
            listed
                .iter()
                .map(|(path, ty)| BodyPathColumn {
                    path: path.clone(),
                    ty: *ty,
                    postings: false,
                    key_index: false,
                })
                .collect(),
        ),
        Form::Indexed {
            six,
            columns,
            postings,
            key_index,
        } => {
            let writer = writer
                .with_indexed_fields(postings.clone())
                .with_key_index_fields(key_index.clone());
            if *six {
                v6(writer, columns.clone())
            } else {
                assert!(columns.is_empty(), "RLOG 5 lists no path");
                (writer, VERSION)
            }
        }
    };
    for r in &object.records {
        writer.push(r.clone()).expect("push");
    }
    let bytes = writer.finish().expect("finish");
    let opened = footer::open(&bytes).expect("footer");
    assert_eq!(opened.version, version, "the fixture's format version");
    (bytes, version)
}

/// The exact stamp of the attribute `num` over `records`.
fn num_stamp(records: &[LogRecord]) -> DeclaredColumnStat {
    let values: Vec<i64> = records.iter().map(|r| attr_num(r.ts_ns)).collect();
    DeclaredColumnStat::new(
        "num",
        DeclaredStatType::I64,
        values.iter().min().map(|v| DeclaredStatValue::I64(*v)),
        values.iter().max().map(|v| DeclaredStatValue::I64(*v)),
        0,
    )
    .expect("valid stamp")
}

/// The exact stamp of the attribute `flag` over `records`.
fn flag_stamp(records: &[LogRecord]) -> DeclaredColumnStat {
    let values: Vec<bool> = records.iter().map(|r| r.ts_ns % 2 == 0).collect();
    DeclaredColumnStat::new(
        "flag",
        DeclaredStatType::Bool,
        values.iter().min().map(|v| DeclaredStatValue::Bool(*v)),
        values.iter().max().map(|v| DeclaredStatValue::Bool(*v)),
        0,
    )
    .expect("valid stamp")
}

// --- one table over a pinned snapshot --------------------------------------

struct Table {
    store: Arc<dyn ObjectStoreBackend>,
    segments: Vec<SegmentRef>,
    /// `.cstat` entries for the attribute `num`.
    cstat: Arc<LoadedColumnStats>,
    /// The scan's partition count, the engine's own choice when `None`.
    partitions: Option<usize>,
}

fn span(records: &[LogRecord]) -> (i64, i64) {
    let ts = || records.iter().map(|r| r.ts_ns);
    (ts().min().expect("nonempty"), ts().max().expect("nonempty"))
}

async fn table(objects: &[Object]) -> Table {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let mut segments = Vec::new();
    let mut entries = HashMap::new();
    for (i, object) in objects.iter().enumerate() {
        let seq = i as u64 + 1;
        let (bytes, version) = encode(object, seq);
        let (min, max) = span(&object.records);
        let mut stats = ravel_proto::commit::v1::CommitRecord {
            sample_count: object.records.len() as u64,
            ..Default::default()
        };
        stats.declared_column_stats = vec![
            encode_stamp(&num_stamp(&object.records)),
            encode_stamp(&flag_stamp(&object.records)),
        ];
        let seg = SegmentRef {
            data_object_key: object.name.clone(),
            object_size: bytes.len() as u64,
            min_event_ts_ns: min,
            max_event_ts_ns: max,
            ingest_hour_bucket: 0,
            sample_count: object.records.len() as u64,
            series_count: 0,
            shard: 0,
            content_hash: *blake3::hash(&bytes).as_bytes(),
            writer_id: Uuid::from_u128(1),
            writer_epoch: 1,
            writer_seq: seq,
            created_unix_ns: 0,
            level: SegmentLevel::L0,
            segment_format_version: u32::from(version),
            declared_column_stats: DeclaredColumnStats::from_validated(
                &ravel_commit::declared_stats::read_commit_record(&stats),
            ),
        };
        store
            .put(
                &object.name,
                bytes::Bytes::from(bytes),
                PutOptions::default(),
            )
            .await
            .expect("put");
        let i64_value = |v: i64| ColumnValue {
            kind: Some(Kind::I64(v)),
        };
        entries.insert(
            (0, 0, *seg.writer_id.as_bytes(), 1, seq),
            ColumnStatsSegment {
                ingest_hour_bucket: 0,
                shard: 0,
                writer_id: seg.writer_id.as_bytes().to_vec(),
                writer_epoch: 1,
                writer_seq: seq,
                columns: vec![ColumnStat {
                    name: "num".to_string(),
                    declared_type: 2, // ravel.sys.v1.TypedAttrColumnType::I64
                    non_null_count: object.records.len() as u64,
                    null_count: 0,
                    min: Some(i64_value(attr_num(min))),
                    max: Some(i64_value(attr_num(max))),
                    dictionary_present: false,
                    dictionary: Vec::new(),
                    sum: None,
                }],
            },
        );
        segments.push(seg);
    }
    Table {
        store,
        segments,
        cstat: Arc::new(LoadedColumnStats::from_maps(entries, HashMap::new())),
        partitions: None,
    }
}

/// A result row, each cell as text and a null as `None`.
type Row = Vec<Option<String>>;

fn rows_of(batches: &[RecordBatch]) -> Vec<Row> {
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|c| {
                        c.logical_nulls()
                            .is_none_or(|nulls| nulls.is_valid(row))
                            .then(|| array_value_to_string(c, row).expect("cell"))
                    })
                    .collect(),
            );
        }
    }
    rows
}

/// `rows` written as text, `-` for a null.
fn expect(rows: &[&[&str]]) -> Vec<Row> {
    rows.iter()
        .map(|row| {
            row.iter()
                .map(|c| (*c != "-").then(|| c.to_string()))
                .collect()
        })
        .collect()
}

struct Ran {
    rows: Vec<Row>,
    plan: Arc<dyn ExecutionPlan>,
}

impl Ran {
    fn sum(&self, name: &str) -> usize {
        fn walk(plan: &Arc<dyn ExecutionPlan>, name: &str) -> usize {
            plan.metrics()
                .and_then(|m| m.sum_by_name(name))
                .map_or(0, |v| v.as_usize())
                + plan
                    .children()
                    .into_iter()
                    .map(|c| walk(c, name))
                    .sum::<usize>()
        }
        walk(&self.plan, name)
    }

    /// How many partitions of the scan counted `name` above 0.
    fn partitions_of(&self, name: &str) -> usize {
        fn walk(plan: &Arc<dyn ExecutionPlan>, name: &str, out: &mut BTreeSet<Option<usize>>) {
            for m in plan.metrics().iter().flat_map(|set| set.iter()) {
                if m.value().name() == name && m.value().as_usize() > 0 {
                    out.insert(m.partition());
                }
            }
            for child in plan.children() {
                walk(child, name, out);
            }
        }
        let mut out = BTreeSet::new();
        walk(&self.plan, name, &mut out);
        out.len()
    }

    /// `(objects, rows, body bytes)` read from body text.
    fn fallback(&self) -> (usize, usize, usize) {
        (
            self.sum("body_path_fallback_objects"),
            self.sum("body_path_fallback_rows"),
            self.sum("body_path_fallback_body_bytes"),
        )
    }

    fn text(&self) -> String {
        displayable(self.plan.as_ref()).indent(false).to_string()
    }
}

impl Table {
    /// With a read cache and no whole-object bound when the partition count is
    /// pinned: a scan splits the row groups of an object over its partitions
    /// only under both, and probes KEY_IDX only above the bound.
    fn fetcher(&self) -> LogSegmentFetcher {
        let fetcher = LogSegmentFetcher::new(Arc::clone(&self.store));
        match self.partitions {
            None => fetcher,
            Some(_) => {
                let limits = CacheLimits::new(1 << 26, 1 << 20, 1 << 26);
                let cache: Cache<CacheFetchError> = Cache::new(limits);
                fetcher
                    .with_cache(Arc::new(cache))
                    .with_block_range_threshold(0)
            }
        }
    }

    fn session(&self, declared: Vec<DeclaredColumn>) -> SessionContext {
        // Every name, so an equality that could probe KEY_IDX does.
        let key_index = KeyIndexDeclaration {
            columns: declared.iter().map(|d| d.name().to_string()).collect(),
            trace_id: false,
        };
        let provider = LogsTableProvider::new(
            Snapshot {
                segments: self.segments.clone(),
                segments_pruned: 0,
                pending_erasure: Vec::new(),
            },
            tenant().hash(),
            self.fetcher(),
            PhaseAccounting::new(),
        )
        .with_declared_columns(declared)
        .with_key_index(key_index)
        .with_column_stats(Some(Arc::clone(&self.cstat)));
        let config = SqlConfig {
            // Narrow statements qualify for a late row fetch too.
            late_materialization_extra_columns: Some(1),
            engine: EngineConfig {
                sql_partition_count: self.partitions,
                ..EngineConfig::default()
            },
            ..SqlConfig::default()
        };
        let (pool, _breach) =
            config.query_pool(TenantMemoryAccountant::new(1 << 30), QueryAccounting::new());
        build_session(
            &config,
            pool,
            SessionTable::Logs(Arc::new(provider)),
            false,
            SpillDecision::Disabled,
            &ravel_sql::SessionPrincipal::without_capabilities(TenantHash([0u8; 16])),
        )
        .expect("session")
    }

    async fn run_with(&self, declared: Vec<DeclaredColumn>, sql: &str) -> Ran {
        let ctx = self.session(declared);
        let plan = ctx
            .sql(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .create_physical_plan()
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        let batches = collect(Arc::clone(&plan), ctx.task_ctx())
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        Ran {
            rows: rows_of(&batches),
            plan,
        }
    }

    async fn run(&self, sql: &str) -> Ran {
        self.run_with(declared(), sql).await
    }
}

// --- the fixed corpus -------------------------------------------------------

const A: &[(i64, &str)] = &[
    (1, r#"{"n":5,"s":"a","o":{"b":true}}"#),
    (2, r#"{"n":7,"s":"b"}"#),
    (3, "plain text"),
    (4, r#"{"n":"x","s":1,"o":true}"#),
];
const B: &[(i64, &str)] = &[
    (11, r#"{"n":1,"s":"c","o":{"b":false}}"#),
    (12, r#"{"s":"a"}"#),
    (13, r#"{"n":9007199254740993}"#),
];
const C: &[(i64, &str)] = &[
    (21, r#"{"n":-3,"s":"b","o":{"b":true}}"#),
    (22, r#"{"n":7,"o":{"b":"true"}}"#),
    (23, ""),
    (24, r#"{"n":2.5,"s":"z"}"#),
];

/// The corpus with its three objects written in `forms`.
fn corpus(forms: [Form; 3]) -> Vec<Object> {
    let [a, b, c] = forms;
    vec![
        object("logs/a.rlog", a, A),
        object("logs/b.rlog", b, B),
        object("logs/c.rlog", c, C),
    ]
}

/// RLOG 5, RLOG 6 listing no path, and RLOG 6 listing every declared path.
fn mixed() -> Vec<Object> {
    corpus([Form::V5, Form::V6(Vec::new()), Form::V6(pairs())])
}

/// The corpus in each single form, and mixed.
fn every_form() -> Vec<(&'static str, Vec<Object>)> {
    let none = || Form::V6(Vec::new());
    let all = || Form::V6(pairs());
    vec![
        ("RLOG 5", corpus([Form::V5, Form::V5, Form::V5])),
        ("RLOG 6, no path", corpus([none(), none(), none()])),
        ("RLOG 6, listed", corpus([all(), all(), all()])),
        ("mixed", mixed()),
    ]
}

/// The body bytes of the corpus objects `a` and `b`, which the mixed table
/// reads from text.
const A_BYTES: usize = 30 + 15 + 10 + 24;
const B_BYTES: usize = 31 + 9 + 22;

/// A body column whose SQL name is an attribute's name reads the body in every
/// clause and every object form, and the attribute's stamps and `.cstat`
/// entries answer nothing about it.
#[tokio::test]
async fn a_body_column_named_like_an_attribute_reads_the_body() {
    let cases: &[(&str, &[&[&str]])] = &[
        (
            "SELECT ts, num, s, flag FROM logs WHERE ts < to_timestamp_nanos(12) ORDER BY ts",
            &[
                &["1970-01-01T00:00:00.000000001", "5", "a", "true"],
                &["1970-01-01T00:00:00.000000002", "7", "b", "-"],
                &["1970-01-01T00:00:00.000000003", "-", "-", "-"],
                &["1970-01-01T00:00:00.000000004", "-", "-", "-"],
                &["1970-01-01T00:00:00.000000011", "1", "c", "false"],
            ],
        ),
        (
            "SELECT num FROM logs ORDER BY ts",
            &[
                &["5"],
                &["7"],
                &["-"],
                &["-"],
                &["1"],
                &["-"],
                &["9007199254740993"],
                &["-3"],
                &["7"],
                &["-"],
                &["-"],
            ],
        ),
        (
            "SELECT body FROM logs WHERE num = 7 ORDER BY ts",
            &[&[A[1].1], &[C[1].1]],
        ),
        // Values of the attribute, which no body holds.
        ("SELECT body FROM logs WHERE num = 1000002", &[]),
        ("SELECT body FROM logs WHERE num = -777", &[]),
        ("SELECT body FROM logs WHERE s = 'from attribute'", &[]),
        (
            "SELECT body FROM logs WHERE s = 'b' ORDER BY ts",
            &[&[A[1].1], &[C[0].1]],
        ),
        ("SELECT body FROM logs WHERE s LIKE '%z%'", &[&[C[3].1]]),
        (
            "SELECT count(*) FROM logs WHERE num IN (5, 1, 4)",
            &[&["2"]],
        ),
        ("SELECT count(*) FROM logs WHERE num <> 7", &[&["4"]]),
        ("SELECT count(*) FROM logs WHERE num > 5", &[&["3"]]),
        ("SELECT count(*) FROM logs WHERE num IS NULL", &[&["5"]]),
        ("SELECT count(*) FROM logs WHERE flag", &[&["2"]]),
        ("SELECT min(num) FROM logs", &[&["-3"]]),
        ("SELECT max(num) FROM logs", &[&["9007199254740993"]]),
        (
            "SELECT min(num), max(num), count(num), sum(num), count(*) FROM logs",
            &[&["-3", "9007199254740993", "6", "9007199254741010", "11"]],
        ),
        ("SELECT count(num) FROM logs", &[&["6"]]),
        ("SELECT sum(num) FROM logs", &[&["9007199254741010"]]),
        ("SELECT count(DISTINCT num) FROM logs", &[&["5"]]),
        (
            "SELECT min(s), max(s), count(s) FROM logs",
            &[&["a", "z", "6"]],
        ),
        (
            "SELECT min(flag), max(flag), count(flag) FROM logs",
            &[&["false", "true", "3"]],
        ),
        (
            "SELECT num, count(*) FROM logs GROUP BY num ORDER BY num NULLS LAST",
            &[
                &["-3", "1"],
                &["1", "1"],
                &["5", "1"],
                &["7", "2"],
                &["9007199254740993", "1"],
                &["-", "5"],
            ],
        ),
        (
            "SELECT s, count(*) FROM logs GROUP BY s ORDER BY s NULLS LAST",
            &[
                &["a", "2"],
                &["b", "2"],
                &["c", "1"],
                &["z", "1"],
                &["-", "5"],
            ],
        ),
        (
            "SELECT num, body FROM logs ORDER BY num DESC NULLS LAST, ts LIMIT 3",
            &[
                &["9007199254740993", B[2].1],
                &["7", A[1].1],
                &["7", C[1].1],
            ],
        ),
        (
            "SELECT num, severity_text, body FROM logs ORDER BY ts DESC LIMIT 4",
            &[
                &["-", "INFO", C[3].1],
                &["-", "INFO", ""],
                &["7", "INFO", C[1].1],
                &["-3", "INFO", C[0].1],
            ],
        ),
    ];
    for (form, objects) in every_form() {
        let table = table(&objects).await;
        for (sql, want) in cases {
            let ran = table.run(sql).await;
            assert_eq!(ran.rows, expect(want), "{form}: {sql}\n{}", ran.text());
        }
    }
}

/// `attrs['k']` and the `attrs` map hold attributes only, whatever body column
/// has the name `k`.
#[tokio::test]
async fn attrs_lookup_does_not_return_a_body_column() {
    for (form, mut objects) in every_form() {
        // A record of its own that has no attribute of the name at all.
        for object in &mut objects {
            let last = object.records.last_mut().expect("a record");
            let resource = vec![(
                "service.name".to_string(),
                AttrValue::Str("bare".to_string()),
            )];
            last.stream_id = log_stream_id(&resource, "scope", "1.0", &[]);
            last.stream_attrs = stream_attrs_bytes(&resource, "scope", "1.0", &[]);
            last.attrs = Vec::new();
        }
        let table = table(&objects).await;
        let ran = table
            .run("SELECT attrs['num'], attrs['s'], num FROM logs ORDER BY ts")
            .await;
        let a = |ts: i64, num: &str| {
            vec![
                Some(attr_num(ts).to_string()),
                Some("from attribute".to_string()),
                (num != "-").then(|| num.to_string()),
            ]
        };
        let bare = |num: &str| vec![None, None, (num != "-").then(|| num.to_string())];
        let want = vec![
            a(1, "5"),
            a(2, "7"),
            a(3, "-"),
            bare("-"),
            a(11, "1"),
            a(12, "-"),
            bare("9007199254740993"),
            a(21, "-3"),
            a(22, "7"),
            a(23, "-"),
            bare("-"),
        ];
        assert_eq!(ran.rows, want, "{form}\n{}", ran.text());
        // The keys are read as columns of their own, not through the map.
        assert_eq!(ran.sum("rowpath_batches"), 0, "{form}\n{}", ran.text());
        assert!(ran.sum("columnar_batches") > 0, "{form}\n{}", ran.text());

        let ran = table
            .run("SELECT count(*) FROM logs WHERE attrs['num'] = '5'")
            .await;
        assert_eq!(ran.rows, expect(&[&["0"]]), "{form}: a body value");
        let ran = table
            .run("SELECT body FROM logs WHERE attrs['num'] = '1000002'")
            .await;
        assert_eq!(ran.rows, expect(&[&[A[1].1]]), "{form}: an attribute value");

        // The whole map, and `SELECT *`, which also takes the row path.
        let ran = table
            .run("SELECT * FROM logs WHERE num = 9007199254740993")
            .await;
        let want = vec![vec![
            Some("1970-01-01T00:00:00.000000013".to_string()),
            Some("1970-01-01T00:00:00.000000013".to_string()),
            Some("9".to_string()),
            Some("INFO".to_string()),
            Some(B[2].1.to_string()),
            None,
            None,
            Some("0".to_string()),
            Some("{service.name: bare}".to_string()),
            Some("9007199254740993".to_string()),
            None,
            None,
        ]];
        assert_eq!(ran.rows, want, "{form}: SELECT *\n{}", ran.text());
        assert!(ran.sum("rowpath_batches") > 0, "{form}: the row path ran");
        assert_eq!(ran.sum("columnar_batches"), 0, "{form}");
    }
}

/// A predicate on a body column drops no object before its footer is read, and
/// a conjunct on another column still does. Nothing answers from metadata, and
/// no row ref is fetched later. Each has the attribute's own statement as its
/// control.
#[tokio::test]
async fn a_body_column_skips_no_object_and_is_read_by_the_scan() {
    let objects = mixed();
    let table = table(&objects).await;
    let attribute = || vec![DeclaredColumn::new("num", DeclaredType::I64)];

    // 1000002 is object `a`'s attribute value, in the range of its stamp only.
    let sql = "SELECT body FROM logs WHERE num = 1000002";
    let ran = table.run(sql).await;
    assert_eq!(ran.sum("segments_opened"), 3, "{}", ran.text());
    assert!(ran.text().contains("content=0, prune=1"), "{}", ran.text());
    assert!(
        ran.text().contains(r#", body_path_prune=[["n"] i64]"#),
        "{}",
        ran.text()
    );
    assert!(ran.text().contains("FilterExec: num"), "{}", ran.text());
    let control = table.run_with(attribute(), sql).await;
    assert_eq!(control.rows, expect(&[&[A[1].1]]));
    assert_eq!(control.sum("segments_opened"), 1, "{}", control.text());

    let ran = table
        .run("SELECT num FROM logs WHERE num = 7 AND ts > to_timestamp_nanos(20)")
        .await;
    assert_eq!(ran.rows, expect(&[&["7"]]));
    assert_eq!(ran.sum("segments_opened"), 1, "{}", ran.text());
    assert_eq!(ran.fallback(), (0, 0, 0), "only the listing object is read");

    for sql in [
        "SELECT min(num), max(num) FROM logs",
        "SELECT count(num) FROM logs",
    ] {
        let ran = table.run(sql).await;
        assert!(ran.text().contains("LogsScanExec"), "{sql}\n{}", ran.text());
        let control = table.run_with(attribute(), sql).await;
        assert!(
            !control.text().contains("LogsScanExec"),
            "{sql}: the attribute's stamps answer\n{}",
            control.text()
        );
    }

    let sql = "SELECT ts, severity_text, body, num FROM logs ORDER BY ts DESC LIMIT 2";
    let ran = table.run(sql).await;
    assert!(
        !ran.text().contains("LogsRowFetchExec"),
        "{sql}\n{}",
        ran.text()
    );
    let control = table.run_with(attribute(), sql).await;
    assert!(
        control.text().contains("LogsRowFetchExec"),
        "{sql}: the attribute's rows are fetched late\n{}",
        control.text()
    );
    // Filtered on a body column and not projecting it.
    let sql = "SELECT ts, severity_text, body FROM logs WHERE num = 7 ORDER BY ts DESC LIMIT 1";
    let ran = table.run(sql).await;
    assert_eq!(ran.rows.len(), 1);
    assert_eq!(ran.rows[0][2].as_deref(), Some(C[1].1));
    assert!(
        !ran.text().contains("LogsRowFetchExec"),
        "{sql}\n{}",
        ran.text()
    );
}

/// An object listing the path at another type does not hold the declared
/// column, so its values come from the body.
#[tokio::test]
async fn a_path_listed_with_another_type_takes_the_fallback() {
    let listed = vec![
        (path(&["n"]), BodyPathType::Str),
        (path(&["s"]), BodyPathType::Str),
    ];
    let table = table(&[object("logs/a.rlog", Form::V6(listed), A)]).await;
    let num = || {
        vec![DeclaredColumn::from_body_path(
            "num",
            path(&["n"]),
            BodyPathType::I64,
        )]
    };
    let ran = table
        .run_with(num(), "SELECT num FROM logs ORDER BY ts")
        .await;
    assert_eq!(ran.rows, expect(&[&["5"], &["7"], &["-"], &["-"]]));
    assert_eq!(ran.fallback(), (1, 4, A_BYTES));

    let as_str = vec![DeclaredColumn::from_body_path(
        "num",
        path(&["n"]),
        BodyPathType::Str,
    )];
    let ran = table
        .run_with(as_str, "SELECT num FROM logs ORDER BY ts")
        .await;
    assert_eq!(ran.rows, expect(&[&["-"], &["-"], &["-"], &["x"]]));
    assert_eq!(ran.fallback(), (0, 0, 0));
}

/// A listed path no row of a block has: the block has no page for it, its rows
/// are null, and nothing is read from body text.
#[tokio::test]
async fn a_listed_path_without_a_page_reads_null_and_is_not_a_fallback() {
    let mut o = object(
        "logs/a.rlog",
        Form::V6(pairs()),
        &[
            (1, r#"{"n":1}"#),
            (2, r#"{"n":2}"#),
            (3, r#"{"x":1}"#),
            (4, "text"),
            (5, r#"{"n":5}"#),
        ],
    );
    o.cfg = RlogConfig {
        block_target_records: 2,
        group_target_blocks: 1,
        ..RlogConfig::default()
    };
    assert_eq!(
        chunk_columns(&encode(&o, 1).0)
            .iter()
            .map(|group| group.contains("n"))
            .collect::<Vec<_>>(),
        [true, false, true],
        "the middle block has no page of the column"
    );
    let table = table(&[o]).await;
    for sql in [
        "SELECT num FROM logs ORDER BY ts",
        "SELECT num FROM (SELECT num, ts, attrs FROM logs ORDER BY ts)",
    ] {
        let ran = table.run(sql).await;
        assert_eq!(
            ran.rows,
            expect(&[&["1"], &["2"], &["-"], &["-"], &["5"]]),
            "{sql}"
        );
        assert_eq!(ran.fallback(), (0, 0, 0), "{sql}");
    }
}

/// Several body columns are read in one scan of each body, two columns may
/// have one `(path, type)`, and `body` may be projected beside them.
#[tokio::test]
async fn several_body_columns_read_each_body_once() {
    let table = table(&mixed()).await;
    let mut twice = declared();
    twice.push(DeclaredColumn::from_body_path(
        "num2",
        path(&["n"]),
        BodyPathType::I64,
    ));
    let read = (2, A.len() + B.len(), A_BYTES + B_BYTES);

    let ran = table
        .run_with(
            twice.clone(),
            "SELECT num, num2, s FROM logs WHERE ts < to_timestamp_nanos(3) OR \
             ts > to_timestamp_nanos(12) ORDER BY ts",
        )
        .await;
    assert_eq!(
        ran.rows,
        expect(&[
            &["5", "5", "a"],
            &["7", "7", "b"],
            &["9007199254740993", "9007199254740993", "-"],
            &["-3", "-3", "b"],
            &["7", "7", "-"],
            &["-", "-", "-"],
            &["-", "-", "z"],
        ])
    );
    assert_eq!(ran.fallback(), read);

    let ran = table
        .run_with(
            twice,
            "SELECT num2, body, flag FROM logs ORDER BY ts LIMIT 2",
        )
        .await;
    assert_eq!(
        ran.rows,
        expect(&[&["5", A[0].1, "true"], &["7", A[1].1, "-"]])
    );
}

/// A declared list giving the table two columns of one name makes no table.
#[tokio::test]
async fn a_duplicate_sql_name_is_a_typed_error() {
    let body = |name: &str| DeclaredColumn::from_body_path(name, path(&["x"]), BodyPathType::I64);
    let cases = [
        (
            vec![DeclaredColumn::new("x", DeclaredType::I64), body("x")],
            "x",
        ),
        (vec![body("x"), body("x")], "x"),
        (vec![body("severity_text")], "severity_text"),
    ];
    for (declared, name) in cases {
        let want = ValidationError::DuplicateLogsColumn {
            name: name.to_string(),
        };
        assert_eq!(
            ravel_sql::checked_logs_schema(&declared).map(|_| ()),
            Err(want.clone())
        );
        let fx = publish_all(&mixed(), declared.clone()).await;
        for sql in ["SELECT ts FROM logs", "SELECT count(*) FROM logs"] {
            match fx.executor.execute(tenant().hash(), &request(sql)).await {
                Err(SqlError::Validation(got)) => assert_eq!(got, want, "{sql}"),
                other => panic!("{sql}: {other:?}"),
            }
        }
        let prepared = esql::prepare(
            "FROM logs | KEEP body",
            &ravel_esql::Limits::default(),
            &PrepareContext {
                declared,
                now_ns: 100,
                start: None,
                end: None,
            },
        );
        let refused = esql::execute(
            &fx.executor,
            tenant().hash(),
            &prepared.expect("the statement names neither column"),
            &esql_request(),
            &LiveAccounting::new(),
        )
        .await;
        match refused {
            Err(EsqlError::Execution(SqlError::Validation(got))) => assert_eq!(got, want),
            Err(other) => panic!("ES|QL: {other:?}"),
            Ok(_) => panic!("ES|QL ran over a table of two columns of one name"),
        }
    }
    let differ = vec![DeclaredColumn::new("y", DeclaredType::I64), body("x")];
    assert!(ravel_sql::checked_logs_schema(&differ).is_ok());
}

// --- published objects and the executor -------------------------------------

struct Published {
    store: Arc<dyn ObjectStoreBackend>,
    executor: SqlExecutor,
    catalog: Arc<Catalog>,
    /// Data object keys, in `objects`' order.
    keys: Vec<String>,
}

/// `objects` published with their stamps, and an executor declaring
/// `declared`.
async fn publish_all(objects: &[Object], declared: Vec<DeclaredColumn>) -> Published {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let mut data_keys = Vec::new();
    for (i, object) in objects.iter().enumerate() {
        let seq = i as u64 + 1;
        let (bytes, version) = encode(object, seq);
        let (min, max) = span(&object.records);
        let mut rec = record::build(NewCommitRecord {
            tenant_hash: tenant().hash(),
            signal: Signal::Logs,
            shard: 0,
            writer_id: Uuid::from_u128(5_763),
            writer_epoch: 1,
            writer_seq: seq,
            object_size: bytes.len() as u64,
            content_hash: *blake3::hash(&bytes).as_bytes(),
            sample_count: object.records.len() as u64,
            series_count: 1,
            min_event_ts_ns: min,
            max_event_ts_ns: max,
            min_ingest_ts_ns: min,
            max_ingest_ts_ns: max,
            segment_format_version: u32::from(version),
            created_unix_ns: max,
            ingest_hour_bucket: 0,
        })
        .expect("commit record");
        rec.declared_column_stats = vec![encode_stamp(&num_stamp(&object.records))];
        let key = keys::reconstruct_data_key(&rec).expect("data key");
        store
            .put(&key, bytes::Bytes::from(bytes), PutOptions::default())
            .await
            .expect("put");
        publish::publish(store.as_ref(), &rec, &RetryPolicy::default())
            .await
            .expect("publish");
        data_keys.push(key);
    }
    over(store, data_keys, declared, SqlConfig::default())
}

/// An executor with a catalog of its own over what `store` holds.
fn over(
    store: Arc<dyn ObjectStoreBackend>,
    keys: Vec<String>,
    declared: Vec<DeclaredColumn>,
    config: SqlConfig,
) -> Published {
    let catalog =
        Arc::new(Catalog::new(Arc::clone(&store), CatalogConfig::default()).expect("catalog"));
    let executor = SqlExecutor::new(
        Arc::clone(&catalog),
        SegmentFetcher::new(Arc::clone(&store)),
        LogSegmentFetcher::new(Arc::clone(&store)),
        SpanSegmentFetcher::new(Arc::clone(&store)),
        config,
        1 << 30,
    )
    .with_declared_column_source(Arc::new(StaticDeclaredColumns::new(declared)));
    Published {
        store,
        executor,
        catalog,
        keys,
    }
}

fn request(sql: &str) -> SqlRequest {
    SqlRequest {
        sql: sql.to_string(),
        window: TimeRange {
            start_ns: 0,
            end_ns: 1_000_000,
        },
        window_defaulted: false,
        min_tokens: Vec::new(),
        now_ns: 1_000_000,
        deadline: Duration::from_secs(30),
        row_window: false,
        max_rows: None,
        budgets: None,
    }
}

fn esql_request() -> EsqlRequest {
    EsqlRequest {
        min_tokens: Vec::new(),
        deadline: Duration::from_secs(30),
        budgets: None,
        max_rows: None,
    }
}

impl Published {
    async fn run(&self, sql: &str) -> (Vec<Row>, SqlStats) {
        let outcome = self
            .executor
            .execute(tenant().hash(), &request(sql))
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        (rows_of(outcome.output.batches()), outcome.stats)
    }

    /// The analysed plan's `LogsScanExec` line.
    async fn analysed_scan(&self, sql: &str, declared: &[DeclaredColumn]) -> String {
        let snapshot = self
            .catalog
            .resolve(
                &tenant().hash(),
                Signal::Logs,
                request(sql).window,
                &[],
                1_000_000,
            )
            .await
            .expect("resolve");
        let run = self
            .executor
            .plan_pinned(
                tenant().hash(),
                snapshot,
                sql,
                &QueryAccounting::new(),
                declared,
            )
            .await
            .expect("plan")
            .execute_analyzed()
            .await
            .expect("run");
        scan_line(&run.plan_with_metrics)
    }
}

fn scan_line(plan: &str) -> String {
    plan.lines()
        .find(|l| l.contains("LogsScanExec"))
        .unwrap_or_else(|| panic!("no logs scan:\n{plan}"))
        .trim()
        .to_string()
}

/// The statement's own figures: the objects, rows and body text bytes read
/// through the fallback, exact for the mixed table and zero when every object
/// lists the path.
#[tokio::test]
async fn fallback_rows_and_bytes_are_reported() {
    assert_eq!(A_BYTES, A.iter().map(|(_, b)| b.len()).sum::<usize>());
    assert_eq!(B_BYTES, B.iter().map(|(_, b)| b.len()).sum::<usize>());

    let fx = publish_all(&mixed(), declared()).await;
    // 79 body bytes in the 4 rows of `a`, 62 in the 3 of `b`.
    let mixed_figures = BodyPathFallbackStats {
        objects: 2,
        rows: 7,
        body_bytes: 141,
    };
    for sql in [
        "SELECT num FROM logs",
        "SELECT num, s, flag FROM logs",
        "SELECT num, body FROM logs",
        "SELECT num, attrs FROM logs",
        "SELECT count(*) FROM logs WHERE num = 7",
    ] {
        let (_, stats) = fx.run(sql).await;
        assert_eq!(stats.body_path_fallback, mixed_figures, "{sql}");
        let json = ravel_sql::stats_json::pruning_json(&stats);
        assert_eq!(json["bodyPathFallbackObjects"], 2, "{sql}");
        assert_eq!(json["bodyPathFallbackRows"], 7, "{sql}");
        assert_eq!(json["bodyPathFallbackBodyBytes"], 141, "{sql}");
    }
    for sql in ["SELECT body FROM logs", "SELECT count(*) FROM logs"] {
        let (_, stats) = fx.run(sql).await;
        assert_eq!(
            stats.body_path_fallback,
            BodyPathFallbackStats::default(),
            "{sql}"
        );
    }

    let all = || Form::V6(pairs());
    let listed = publish_all(&corpus([all(), all(), all()]), declared()).await;
    for sql in [
        "SELECT num, s, flag FROM logs",
        "SELECT num, body FROM logs",
    ] {
        let (rows, stats) = listed.run(sql).await;
        assert_eq!(rows.len(), 11, "{sql}");
        assert_eq!(
            stats.body_path_fallback,
            BodyPathFallbackStats::default(),
            "{sql}"
        );
    }
}

/// A filter on a declared attribute that the scan evaluates itself, beside a
/// body column read from text. The columnar path builds the column before it
/// filters, so its figures hold the rows the filter drops; the row path filters
/// first, so its figures do not. The rows are the same.
#[tokio::test]
async fn an_attribute_row_filter_beside_a_fallback_column_has_exact_figures() {
    let mut objects = mixed();
    for r in objects.iter_mut().flat_map(|o| &mut o.records) {
        if r.ts_ns == 2 {
            r.attrs[1].1 = AttrValue::Str("dropped".to_string());
        }
    }
    let declared = vec![
        DeclaredColumn::from_body_path("num", path(&["n"]), BodyPathType::I64),
        DeclaredColumn::new("s", DeclaredType::Str),
        DeclaredColumn::new("dur", DeclaredType::I64),
    ];
    let table = table(&objects).await;
    let every = (2, 7, A_BYTES + B_BYTES);
    for (filter, rows, row_path) in [
        (
            "s <> 'dropped'",
            &[
                "5",
                "-",
                "-",
                "1",
                "-",
                "9007199254740993",
                "-3",
                "7",
                "-",
                "-",
            ][..],
            (2, 6, A_BYTES + B_BYTES - A[1].1.len()),
        ),
        // `dur` is `ts % 3`: rows 1 and 4 of `a`, and 13 of `b`.
        (
            "dur = 1",
            &["5", "-", "9007199254740993", "7"],
            (2, 3, A[0].1.len() + A[3].1.len() + B[2].1.len()),
        ),
    ] {
        let want: Vec<Option<String>> = rows
            .iter()
            .map(|v| (*v != "-").then(|| v.to_string()))
            .collect();
        for (projection, path, figures) in [
            ("num", "columnar_batches", every),
            ("num, attrs", "rowpath_batches", row_path),
        ] {
            let sql = format!("SELECT {projection} FROM logs WHERE {filter} ORDER BY ts");
            let ran = table.run_with(declared.clone(), &sql).await;
            let got: Vec<_> = ran.rows.iter().map(|r| r[0].clone()).collect();
            assert_eq!(got, want, "{sql}\n{}", ran.text());
            assert!(
                ran.text().contains("row_filters=["),
                "{sql}\n{}",
                ran.text()
            );
            let other = ["columnar_batches", "rowpath_batches"]
                .into_iter()
                .find(|p| *p != path)
                .expect("the other path");
            assert!(ran.sum(path) > 0, "{sql}: {path}");
            assert_eq!(ran.sum(other), 0, "{sql}: {other}");
            assert_eq!(ran.fallback(), figures, "{sql}");
        }
    }
}

/// An object several partitions read from body text is one fallback object,
/// and its rows are counted once each.
#[tokio::test]
async fn a_fallback_object_split_over_partitions_counts_once() {
    const ROWS: i64 = 64;
    let make = |name: &str, form: Form, base: i64| Object {
        name: name.to_string(),
        form,
        records: (0..ROWS).map(|i| rec(base + i, r#"{"n":1}"#)).collect(),
        cfg: RlogConfig {
            block_target_records: 4,
            group_target_blocks: 1,
            ..RlogConfig::default()
        },
    };
    let mut table = table(&[
        make("logs/a.rlog", Form::V5, 0),
        make("logs/b.rlog", Form::V6(Vec::new()), 1_000),
        make("logs/c.rlog", Form::V6(pairs()), 2_000),
    ])
    .await;
    for partitions in [1, 4] {
        table.partitions = Some(partitions);
        let ctx = table.session(declared());
        let plan = ctx
            .sql("SELECT num FROM logs")
            .await
            .expect("sql")
            .create_physical_plan()
            .await
            .expect("plan");
        assert_eq!(plan.properties().partitioning.partition_count(), partitions);
        // One batch of each partition in turn: a partition polled alone takes
        // the units of all.
        let mut streams: Vec<_> = (0..partitions)
            .map(|p| plan.execute(p, ctx.task_ctx()).expect("execute"))
            .collect();
        let mut batches = Vec::new();
        while !streams.is_empty() {
            let mut open = Vec::new();
            for mut stream in streams {
                if let Some(batch) = futures::StreamExt::next(&mut stream).await {
                    batches.push(batch.expect("batch"));
                    open.push(stream);
                }
            }
            streams = open;
        }
        let ran = Ran {
            rows: rows_of(&batches),
            plan,
        };
        assert_eq!(ran.rows, vec![vec![Some("1".to_string())]; 192]);
        assert_eq!(
            ran.partitions_of("body_path_fallback_rows"),
            partitions,
            "{}",
            ran.text()
        );
        assert_eq!(ran.fallback(), (2, 128, 128 * 7), "{partitions}");
    }
}

/// The analysed plan names the first ten fallback objects in key order and
/// counts the others; a plan that has not run names none.
#[tokio::test]
async fn analysed_plan_names_objects_on_the_fallback_route() {
    let bodies = [r#"{"n":1}"#, r#"{"n":2}"#];
    let mut objects: Vec<Object> = (0..12)
        .map(|i| {
            let ts = i * 10 + 1;
            object(
                &format!("o{i}"),
                if i % 2 == 0 {
                    Form::V5
                } else {
                    Form::V6(Vec::new())
                },
                &[(ts, bodies[0]), (ts + 1, bodies[1])],
            )
        })
        .collect();
    objects.push(object("listed", Form::V6(pairs()), &[(901, bodies[0])]));
    let fx = publish_all(&objects, declared()).await;
    let mut fallback: Vec<String> = fx.keys[..12].to_vec();
    fallback.sort();
    let named = fallback[..10].join(", ");

    let sql = "SELECT sum(num) FROM logs";
    let line = fx.analysed_scan(sql, &declared()).await;
    assert!(
        line.contains(&format!("body_path_fallback=[{named}] and 2 more")),
        "{line}"
    );
    assert!(!line.contains(&fx.keys[12]), "{line}");
    assert!(line.contains("body_path_fallback_objects=12"), "{line}");
    assert!(line.contains("body_path_fallback_rows=24"), "{line}");
    assert!(line.contains("body_path_fallback_body_bytes=168"), "{line}");

    let report = fx
        .executor
        .explain(tenant().hash(), &request(sql))
        .await
        .expect("explain");
    let text = format!("{report:?}");
    assert!(text.contains("LogsScanExec"), "{text}");
    assert!(!text.contains("body_path_fallback"), "{text}");

    let few = publish_all(&objects[11..], declared()).await;
    let line = few.analysed_scan(sql, &declared()).await;
    assert!(
        line.contains(&format!("body_path_fallback=[{}]", few.keys[0])),
        "{line}"
    );
    assert!(!line.contains(" more"), "{line}");

    let none = publish_all(&objects[12..], declared()).await;
    let line = none.analysed_scan(sql, &declared()).await;
    assert!(!line.contains("body_path_fallback="), "{line}");
}

/// ES|QL binds the same declared list, so it filters and projects a body
/// column by its SQL name.
#[tokio::test]
async fn esql_filters_and_projects_a_body_column() {
    for (form, objects) in every_form() {
        let fx = publish_all(&objects, declared()).await;
        let prepared = esql::prepare(
            "FROM logs | WHERE num == 7 OR s == \"c\" | SORT num | KEEP num, s, flag, body",
            &ravel_esql::Limits::default(),
            &PrepareContext {
                declared: declared(),
                now_ns: 1_000_000,
                start: Some(0),
                end: Some(1_000_000),
            },
        )
        .expect("prepares");
        let outcome = esql::execute(
            &fx.executor,
            tenant().hash(),
            &prepared,
            &esql_request(),
            &LiveAccounting::new(),
        )
        .await
        .expect("runs");
        let mut rows = rows_of(outcome.output().batches());
        rows[1..].sort_by_key(|r| r[1].is_none());
        assert_eq!(
            rows,
            expect(&[
                &["1", "c", "false", B[0].1],
                &["7", "b", "-", A[1].1],
                &["7", "-", "-", C[1].1],
            ]),
            "{form}"
        );
    }
}

// --- what is fetched ---------------------------------------------------------

/// A pass-through store that records every data GET by key and byte range.
struct RecordingStore {
    inner: MemoryStore,
    gets: Mutex<Vec<(String, u64, u64)>>,
}

#[async_trait]
impl ObjectStoreBackend for RecordingStore {
    async fn put(
        &self,
        key: &str,
        data: bytes::Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }
    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        let got = self.inner.get(key, range).await?;
        let (start, end) = match range {
            GetRange::Full => (0, got.total_size),
            GetRange::Range(s, e) => (s, e),
            GetRange::Suffix(_) => (got.total_size - got.data.len() as u64, got.total_size),
        };
        self.gets
            .lock()
            .expect("gets")
            .push((key.to_string(), start, end));
        Ok(got)
    }
    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.inner.head(key).await
    }
    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.inner.list(prefix, page).await
    }
    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.inner.list_delimited(prefix).await
    }
    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            multipart: false,
            ..self.inner.capabilities()
        }
    }
}

/// Every BLOCKS column chunk of `object` as `(group, column, start, end)`, a
/// body-path column named by its encoded path and a fixed one in angle
/// brackets.
fn chunks(object: &[u8]) -> Vec<(usize, String, u64, u64)> {
    let cfg = RlogConfig::default();
    let f = footer::open(object).expect("footer");
    let section = |k: u32| *f.sections.iter().find(|s| s.kind == k).expect("section");
    let field_dir = FieldDir::decode(
        &read_section(object, &section(kind::FIELD_DIR), &cfg).expect("FIELD_DIR"),
        u64::MAX,
        f.version,
    )
    .expect("FIELD_DIR");
    let page_dir =
        PageDir::decode(&read_section(object, &section(kind::PAGE_DIR), &cfg).expect("PAGE_DIR"))
            .expect("PAGE_DIR");
    let blocks = section(kind::BLOCKS).offset;
    let mut out = Vec::new();
    for (g, group) in page_dir.groups.iter().enumerate() {
        for chunk in &group.chunks {
            let (offset, len) = chunk.extent().expect("extent");
            let name = match (chunk.column_id, field_dir.by_column_id(chunk.column_id)) {
                (COL_TS, _) => "<ts>".to_string(),
                (COL_STREAM_REF, _) => "<stream_ref>".to_string(),
                (COL_BODY, _) => "<body>".to_string(),
                (_, Some(e)) if e.origin == FieldOrigin::BodyPath => e.name.clone(),
                (_, Some(e)) => format!("attribute {}", e.name),
                (id, None) => format!("<fixed {id}>"),
            };
            out.push((g, name, blocks + offset, blocks + offset + len));
        }
    }
    out
}

/// The body-path columns with a page in each block group of `object`, by path
/// key.
fn chunk_columns(object: &[u8]) -> Vec<BTreeSet<String>> {
    let mut groups: BTreeMap<usize, BTreeSet<String>> = BTreeMap::new();
    for (group, name, _, _) in chunks(object) {
        let columns = groups.entry(group).or_default();
        if let Some(keys) = ravel_logseg::body_path::decode_body_path(&name)
            .ok()
            .filter(|_| !name.starts_with('<') && !name.starts_with("attribute "))
        {
            columns.insert(keys.join("."));
        }
    }
    groups.into_values().collect()
}

/// Printable filler a page codec cannot fold (splitmix64).
fn filler(seed: u64, len: usize) -> String {
    let mut state = seed;
    (0..len)
        .map(|_| {
            state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = (state ^ (state >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            char::from(b'a' + ((z ^ (z >> 31)) % 26) as u8)
        })
        .collect()
}

/// Two objects of the same rows, large enough for ranged reads, one listing
/// the path. A statement that reads the body column fetches the extracted
/// column and no body from the one, and the body from the other.
#[tokio::test]
async fn body_is_not_fetched_for_an_object_that_lists_the_path() {
    // One block group: the reader merges the runs of a larger object to keep
    // within its GETs per segment, and a merged run holds unselected columns.
    const ROWS: usize = 400;
    let make = |name: &str, form: Form, base: i64| Object {
        name: name.to_string(),
        form,
        records: (0..ROWS)
            .map(|i| {
                rec(
                    base + i as i64,
                    &format!(r#"{{"n":{i},"pad":"{}"}}"#, filler(i as u64, 200)),
                )
            })
            .collect(),
        cfg: RlogConfig {
            block_target_records: 100,
            group_target_blocks: 4,
            ..RlogConfig::default()
        },
    };
    let num = vec![DeclaredColumn::from_body_path(
        "num",
        path(&["n"]),
        BodyPathType::I64,
    )];
    let listed = Form::V6(vec![(path(&["n"]), BodyPathType::I64)]);
    let store = Arc::new(RecordingStore {
        inner: MemoryStore::new(),
        gets: Mutex::new(Vec::new()),
    });
    let mut segments = Vec::new();
    let mut objects = BTreeMap::new();
    for (i, o) in [
        make("logs/listed.rlog", listed, 0),
        make("logs/unlisted.rlog", Form::V6(Vec::new()), 10_000),
    ]
    .iter()
    .enumerate()
    {
        let seg = table(std::slice::from_ref(o)).await.segments.remove(0);
        let (bytes, _) = encode(o, 1);
        store
            .put(
                &o.name,
                bytes::Bytes::from(bytes.clone()),
                PutOptions::default(),
            )
            .await
            .expect("put");
        objects.insert(o.name.clone(), bytes);
        segments.push(SegmentRef {
            writer_seq: i as u64 + 1,
            ..seg
        });
    }
    let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&store) as Arc<dyn ObjectStoreBackend>;
    let threshold = segments.iter().map(|s| s.object_size).min().expect("two") / 2;
    let fetcher = LogSegmentFetcher::new(Arc::clone(&backend))
        .with_block_range(
            BlockRangeFetcher::new(Arc::clone(&backend))
                .with_suffix_len(1_024)
                .with_coalesce_gap(0),
        )
        .with_block_range_threshold(threshold);
    let executor = SqlExecutor::new(
        Arc::new(Catalog::new(Arc::clone(&backend), CatalogConfig::default()).expect("catalog")),
        SegmentFetcher::new(Arc::clone(&backend)),
        fetcher,
        SpanSegmentFetcher::new(Arc::clone(&backend)),
        SqlConfig {
            engine: EngineConfig {
                fetch_concurrency: 1,
                sql_partition_count: Some(1),
                ..EngineConfig::default()
            },
            ..SqlConfig::default()
        },
        1 << 30,
    );
    store.gets.lock().expect("gets").clear();

    let mut stream = executor
        .plan_pinned(
            tenant().hash(),
            Snapshot {
                segments,
                segments_pruned: 0,
                pending_erasure: Vec::new(),
            },
            "SELECT sum(num) FROM logs",
            &QueryAccounting::new(),
            &num,
        )
        .await
        .expect("plan")
        .execute()
        .await
        .expect("execute");
    let mut batches = Vec::new();
    while let Some(batch) = futures::StreamExt::next(&mut stream).await {
        batches.push(batch.expect("batch"));
    }
    // Twice 0 + 1 + ... + 399.
    assert_eq!(rows_of(&batches), expect(&[&["159600"]]));

    let gets = store.gets.lock().expect("gets").clone();
    // Without each object's first GET, the footer probe over its last bytes.
    let fetched = |key: &str| -> BTreeMap<String, u64> {
        let mut columns: BTreeMap<String, u64> = BTreeMap::new();
        for (_, name, start, end) in chunks(&objects[key]) {
            for (_, from, to) in gets.iter().filter(|(k, _, _)| k == key).skip(1) {
                let bytes = end.min(*to).saturating_sub(start.max(*from));
                if bytes > 0 {
                    *columns.entry(name.clone()).or_default() += bytes;
                }
            }
        }
        columns
    };
    let whole = |key: &str, column: &str| -> u64 {
        chunks(&objects[key])
            .iter()
            .filter(|(_, name, _, _)| name == column)
            .map(|(_, _, start, end)| end - start)
            .sum()
    };
    let n = ravel_logseg::body_path::encode_body_path(&["n"]);
    let listed = fetched("logs/listed.rlog");
    assert_eq!(
        listed.keys().cloned().collect::<BTreeSet<_>>(),
        BTreeSet::from(["<stream_ref>".to_string(), "<ts>".to_string(), n.clone()]),
        "{gets:?}"
    );
    assert_eq!(listed[&n], whole("logs/listed.rlog", &n));
    assert!(whole("logs/listed.rlog", "<body>") > 40_000, "a real body");
    let unlisted = fetched("logs/unlisted.rlog");
    assert_eq!(
        unlisted["<body>"],
        whole("logs/unlisted.rlog", "<body>"),
        "{gets:?}"
    );
}

// --- the property ------------------------------------------------------------

/// Pruning on a body column's predicate.
#[path = "logs_body_columns/prune.rs"]
mod prune;

const KEYS: &[&str] = &["n", "s", "o", "b"];

/// Scalar JSON tokens, several at each edge of a declared type.
const SCALARS: &[&str] = &[
    "0",
    "-0",
    "7",
    "-7",
    "1.0",
    "2.5",
    "1e3",
    "1E-2",
    "-1.5e+300",
    "1e400",
    "9007199254740992",
    "9007199254740993",
    "-9007199254740993",
    "9223372036854775807",
    "9223372036854775808",
    "-9223372036854775808",
    "-9223372036854775809",
    "123456789012345678901234567890",
    "true",
    "false",
    "null",
    r#""""#,
    r#""7""#,
    r#""true""#,
    r#""a b""#,
    r#""q\"\\\n""#,
    r#""\u00e9\ud83d\ude00""#,
    r#""é""#,
];

/// Bodies that are no JSON object.
const OTHER_BODIES: &[&str] = &[
    "",
    "   ",
    "plain text",
    "[1,2]",
    r#""n""#,
    "7",
    "{",
    r#"{"n":1"#,
    r#"{"n":1} x"#,
    r#"{"n":1,}"#,
    r#"{"n":01}"#,
    r#"{n:1}"#,
    r#"{"n":"\ud800"}"#,
];

fn arb_json(depth: u32) -> BoxedStrategy<String> {
    let scalar = prop::sample::select(SCALARS).prop_map(str::to_string);
    if depth == 0 {
        return scalar.boxed();
    }
    prop_oneof![
        5 => scalar,
        2 => arb_object(depth - 1),
        1 => prop::collection::vec(arb_json(depth - 1), 0..3)
            .prop_map(|v| format!("[{}]", v.join(","))),
    ]
    .boxed()
}

/// An object over [`KEYS`], which repeat.
fn arb_object(depth: u32) -> BoxedStrategy<String> {
    prop::collection::vec((prop::sample::select(KEYS), arb_json(depth)), 0..5)
        .prop_map(|members| {
            let members: Vec<String> = members
                .into_iter()
                .map(|(k, v)| format!(r#""{k}":{v}"#))
                .collect();
            format!("{{{}}}", members.join(","))
        })
        .boxed()
}

fn arb_body() -> impl Strategy<Value = String> {
    prop_oneof![
        6 => arb_object(2),
        1 => prop::sample::select(OTHER_BODIES).prop_map(str::to_string),
        1 => arb_object(1).prop_map(|o| format!(" \n{o}\t")),
    ]
}

/// The property's columns: every type at a top-level and a nested path.
fn property_columns() -> Vec<(&'static str, Vec<String>, BodyPathType)> {
    use BodyPathType::{Bool, I64, Str};
    vec![
        ("n_i", path(&["n"]), I64),
        ("n_s", path(&["n"]), Str),
        ("n_b", path(&["n"]), Bool),
        ("o_n_i", path(&["o", "n"]), I64),
        ("o_s_s", path(&["o", "s"]), Str),
        ("o_b_b", path(&["o", "b"]), Bool),
    ]
}

/// What [`rows_of`] renders for the value the extraction rules give `body`.
fn oracle(body: &str, path: &[String], ty: BodyPathType) -> Option<String> {
    Some(match body_path_value(body, path, ty)? {
        BodyPathValue::Str(s) => s.into_owned(),
        BodyPathValue::I64(v) => v.to_string(),
        BodyPathValue::Bool(v) => v.to_string(),
    })
}

fn block_on<F: std::future::Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(f)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    /// The same rows read from the extracted columns, from RLOG 5 and RLOG 6
    /// bodies, and from a table mixing the three, answer every statement the
    /// same, and as the extraction rules say.
    #[test]
    fn column_route_and_fallback_route_return_identical_rows(
        bodies in prop::collection::vec(arb_body(), 3..14),
        forms in prop::collection::vec(0..4usize, 3),
        small_blocks in any::<bool>(),
    ) {
        let columns = property_columns();
        let all: Vec<_> = columns.iter().map(|(_, p, t)| (p.clone(), *t)).collect();
        let form = |pick: usize| match pick {
            0 => Form::V5,
            1 => Form::V6(Vec::new()),
            2 => Form::V6(all.clone()),
            _ => Form::V6(all[..3].to_vec()),
        };
        let declared: Vec<DeclaredColumn> = columns
            .iter()
            .map(|(name, p, t)| DeclaredColumn::from_body_path(*name, p.clone(), *t))
            .collect();
        let build = |picks: [usize; 3]| -> Vec<Object> {
            let third = bodies.len().div_ceil(3);
            bodies
                .chunks(third)
                .zip(picks)
                .enumerate()
                .map(|(o, (chunk, pick))| Object {
                    name: format!("logs/{o}.rlog"),
                    form: form(pick),
                    records: chunk
                        .iter()
                        .enumerate()
                        .map(|(i, body)| rec((o * third + i) as i64 + 1, body))
                        .collect(),
                    cfg: RlogConfig {
                        block_target_records: if small_blocks { 2 } else { 100 },
                        ..RlogConfig::default()
                    },
                })
                .collect()
        };
        let want: Vec<Row> = bodies
            .iter()
            .map(|b| columns.iter().map(|(_, p, t)| oracle(b, p, *t)).collect())
            .collect();
        let statements = [
            "SELECT min(n_i), max(n_i), count(n_i), count(o_s_s), count(DISTINCT n_s) FROM logs",
            "SELECT body FROM logs WHERE n_i = 7 OR o_b_b ORDER BY ts",
            "SELECT n_s, count(*) FROM logs GROUP BY n_s ORDER BY n_s",
            "SELECT o_n_i, body FROM logs ORDER BY o_n_i DESC NULLS LAST, ts LIMIT 3",
            "SELECT n_i, o_s_s, attrs FROM logs WHERE dur = 1 ORDER BY ts",
        ];
        let mut with_dur = declared.clone();
        with_dur.push(DeclaredColumn::new("dur", DeclaredType::I64));
        let picked = [forms[0], forms[1], forms[2]];
        let failed = block_on(async {
            let mut reference: Vec<Vec<Row>> = Vec::new();
            for picks in [[2, 2, 2], [0, 0, 0], [1, 1, 1], [0, 1, 2], picked] {
                let table = table(&build(picks)).await;
                let ran = table
                    .run_with(
                        declared.clone(),
                        "SELECT n_i, n_s, n_b, o_n_i, o_s_s, o_b_b FROM logs ORDER BY ts",
                    )
                    .await;
                if ran.rows != want {
                    return Err(format!("{picks:?}: {:?}\nwant {want:?}", ran.rows));
                }
                if picks == [2, 2, 2] && ran.fallback() != (0, 0, 0) {
                    return Err(format!("the column route read bodies: {:?}", ran.fallback()));
                }
                let mut answers = Vec::new();
                for sql in statements {
                    answers.push(table.run_with(with_dur.clone(), sql).await.rows);
                }
                if reference.is_empty() {
                    reference = answers;
                } else if reference != answers {
                    return Err(format!("{picks:?}: {answers:?}\ncolumn route {reference:?}"));
                }
            }
            Ok(())
        });
        prop_assert!(failed.is_ok(), "{}", failed.unwrap_err());
    }
}
