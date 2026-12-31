//! A log flush copies the tenant's declared body paths into typed columns of
//! the RLOG 6 object it writes (ADR-5699 decisions 2 to 5, issue #5761).
//! Every test drives `LogIngestRouter` through real flushes and reads the
//! stored object back; the tenant's declarations are a raw config record, so
//! a list the setter would refuse can be stored too.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use common::TestClock;
use prost::Message;
use ravel_catalog::compat::{CompatClock, FAMILY_RLOG, FAMILY_RSEG, FAMILY_RSPAN, create_compat};
use ravel_catalog::{
    AbsentPolicy, CompatKeys, CompatView, body_column_name, config_key, validate_or_adopt,
};
use ravel_commit::rng::SeededRng;
use ravel_commit::{keys, record};
use ravel_ingest::{
    FormatFamily, IndexedFieldsOverlay, IngestByteBudget, IngestByteBudgetLimit,
    IngestCompatPolicy, IngestConfig, LogIndexedFields, LogIngestRouter, NoIndexedFields,
    PendingAckBudget, WriteMode,
};
use ravel_logseg::body_path::encode_body_path;
use ravel_logseg::field_dir::FieldDir;
use ravel_logseg::footer::{BodyPath, kind, open};
use ravel_logseg::postings::{PostingsSection, term_key};
use ravel_logseg::record::ColumnValue;
use ravel_logseg::{
    BodyPathType, ColumnSelection, ColumnarLogBatch, DynColumn, FieldType, LogRecord, Predicate,
    RlogConfig, RlogReader, read_section, stream_attrs_bytes,
};
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault, Sequence, SequenceStep,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions};
use ravel_otlp::logs_normalize::NormalizedLogRecord;
use ravel_proto::commit::v1::CommitRecord;
use ravel_proto::sys::v1::{
    BodyPathColumn, CompatFamily, CompatRecord, IndexedFieldConfig, TenantConfigRecord,
    TenantLifecycleState, TypedAttrColumn, TypedAttrColumnConfig, TypedAttrColumnType,
};
use ravel_types::logstream::{AttrValue, log_stream_id};
use ravel_types::{CommitToken, Signal, TenantHash, TenantId};

const BASE_NS: i64 = 1_700_000_000_000_000_000;
/// The overlay's refresh horizon, after which a flush reads the config again.
const HORIZON_NS: i64 = 60_000_000_000;

const STR: TypedAttrColumnType = TypedAttrColumnType::Str;
const I64: TypedAttrColumnType = TypedAttrColumnType::I64;
const BOOL: TypedAttrColumnType = TypedAttrColumnType::Bool;

fn tenant() -> TenantId {
    TenantId::new("body-paths")
}

fn tenant_hash() -> TenantHash {
    tenant().hash()
}

struct FixedCompatClock;

impl CompatClock for FixedCompatClock {
    fn now_unix_ns(&self) -> i64 {
        BASE_NS
    }
}

/// Provisions the tenant in `store` and activates `rlog` at `active`.
async fn activate_rlog(
    store: &Arc<dyn ObjectStoreBackend>,
    active: u32,
) -> Arc<IngestCompatPolicy> {
    validate_or_adopt(
        store.as_ref(),
        &tenant_hash(),
        Signal::Logs,
        1,
        BASE_NS,
        AbsentPolicy::CreateFromConfig,
    )
    .await
    .expect("provision");
    let family = |name: &str, version| CompatFamily {
        family: name.to_string(),
        active_write_version: version,
        ..Default::default()
    };
    let keys = CompatKeys::from_file_keys(&[[3; 32]]).expect("one key");
    create_compat(
        store.as_ref(),
        &keys,
        CompatRecord {
            compat_epoch: 1,
            families: vec![
                family(FAMILY_RSEG, FormatFamily::Rseg.writable_version()),
                family(FAMILY_RLOG, active),
                family(FAMILY_RSPAN, FormatFamily::Rspan.writable_version()),
            ],
            ..Default::default()
        },
    )
    .await
    .expect("create sys/compat");
    let clock = Arc::new(FixedCompatClock);
    let view = CompatView::new(store.clone(), keys, clock.clone());
    view.refresh().await.expect("read sys/compat");
    Arc::new(IngestCompatPolicy::new(view, clock))
}

/// A deployment whose base indexed-field list is this one for every tenant.
struct BaseFields(Vec<String>);

impl LogIndexedFields for BaseFields {
    fn fields_for(&self, _tenant: &TenantHash) -> Vec<String> {
        self.0.clone()
    }
}

/// One router over one store. The seeded writer identity makes the objects two
/// rigs write for the same records comparable byte for byte.
struct Rig {
    store: Arc<dyn ObjectStoreBackend>,
    router: LogIngestRouter,
    clock: Arc<TestClock>,
    budget: Arc<IngestByteBudget>,
}

struct Setup {
    active: u32,
    base: Arc<dyn LogIndexedFields>,
    budget: IngestByteBudgetLimit,
}

impl Default for Setup {
    fn default() -> Self {
        Setup {
            active: 6,
            base: Arc::new(NoIndexedFields),
            budget: IngestByteBudgetLimit::Unlimited,
        }
    }
}

impl Setup {
    async fn over(self, store: Arc<dyn ObjectStoreBackend>) -> Rig {
        let policy = activate_rlog(&store, self.active).await;
        let clock = TestClock::new(BASE_NS);
        let budget = IngestByteBudget::shared(self.budget);
        let config = IngestConfig {
            shard_count: 1,
            target_bytes: 1,
            max_flush_delay: Duration::from_secs(3600),
            flush_tick: Duration::from_millis(20),
            ..IngestConfig::default()
        };
        let router = LogIngestRouter::with_rng(
            config,
            Arc::clone(&store),
            clock.clone(),
            Arc::new(IndexedFieldsOverlay::new(self.base)),
            Arc::new(SeededRng::new(5761)),
            Arc::new(PendingAckBudget::new(0)),
        )
        .with_budget(Arc::clone(&budget))
        .with_compat_policy(Some(policy))
        .expect("no publish bound");
        Rig {
            store,
            router,
            clock,
            budget,
        }
    }

    async fn rig(self) -> Rig {
        self.over(Arc::new(MemoryStore::new())).await
    }
}

/// One stored object with its commit record.
struct Stored {
    object: Vec<u8>,
    commit: CommitRecord,
}

impl Rig {
    async fn put_config(&self, config: &TenantConfigRecord) {
        self.store
            .put(
                &config_key(&tenant_hash()),
                config.encode_to_vec().into(),
                PutOptions::default(),
            )
            .await
            .expect("put config record");
    }

    /// One strict write of `records`, which is one flush, and what it stored.
    async fn flush(&self, records: Vec<NormalizedLogRecord>) -> Stored {
        let receipt = self
            .router
            .write(tenant(), records, WriteMode::Strict, Duration::from_secs(5))
            .await
            .expect("strict write flushes");
        assert_eq!(receipt.tokens.len(), 1, "one object for one flush");
        self.stored(&receipt.tokens[0]).await
    }

    async fn stored(&self, token: &CommitToken) -> Stored {
        let key =
            keys::commit_key_for_token(&tenant_hash(), Signal::Logs, token).expect("commit key");
        let get = async |key: &str| {
            self.store
                .get(key, GetRange::Full)
                .await
                .expect("stored")
                .data
        };
        let commit = record::decode(&get(&key).await).expect("decode commit record");
        Stored {
            object: get(&commit.object_key).await.to_vec(),
            commit,
        }
    }

    fn parse_failures(&self) -> u64 {
        self.router
            .metrics_snapshot()
            .body_json_parse_failures_total
    }
}

fn path(keys: &[&str]) -> Vec<String> {
    keys.iter().map(|k| k.to_string()).collect()
}

/// A config record of the version that carries body paths, declaring `paths`.
fn declaring(paths: Vec<(Vec<String>, TypedAttrColumnType)>) -> TenantConfigRecord {
    TenantConfigRecord {
        format_version: 5,
        tenant_hash: tenant_hash().0.to_vec(),
        lifecycle_state: TenantLifecycleState::Active as i32,
        body_path_columns: paths
            .into_iter()
            .enumerate()
            .map(|(i, (path, ty))| BodyPathColumn {
                path,
                r#type: ty as i32,
                name: format!("c{i}"),
            })
            .collect(),
        created_unix_ns: 1,
        updated_unix_ns: 1,
        ..Default::default()
    }
}

/// `["user","id"]` as i64, `["user","name"]` as str, `["ok"]` as bool.
fn three_paths() -> TenantConfigRecord {
    declaring(vec![
        (path(&["user", "id"]), I64),
        (path(&["user", "name"]), STR),
        (path(&["ok"]), BOOL),
    ])
}

fn indexing(mut config: TenantConfigRecord, fields: &[&str]) -> TenantConfigRecord {
    config.indexed_fields = Some(IndexedFieldConfig {
        fields: path(fields),
    });
    config
}

fn rec(i: usize, body: &str, attrs: &[(&str, AttrValue)]) -> NormalizedLogRecord {
    let res = vec![("service.name".to_string(), AttrValue::Str("api".into()))];
    NormalizedLogRecord {
        stream_id: log_stream_id(&res, "scope", "", &[]),
        stream_attrs: stream_attrs_bytes(&res, "scope", "", &[]).into(),
        ts_ns: 1_000 + i as i64,
        observed_ts_ns: 1_000,
        severity_num: 9,
        severity_text: "INFO".to_string(),
        body: body.to_string(),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: attrs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect(),
    }
}

fn recs(bodies: &[&str]) -> Vec<NormalizedLogRecord> {
    bodies
        .iter()
        .enumerate()
        .map(|(i, b)| rec(i, b, &[]))
        .collect()
}

/// Seven bodies, two of which start like an object and are not one.
const BODIES: [&str; 7] = [
    r#"{"ok":true,"user":{"id":7,"name":"ada"}}"#,
    r#"{ "user": {"name": "caf\u00e9", "id": -3} }"#,
    "plain text",
    r#"{"user":{"id":1"#,
    r#"{"user":{"id":"7"},"ok":0}"#,
    r#"{"user":{"id":2}} trailing"#,
    r#"{"other":1}"#,
];

fn listed(object: &[u8]) -> Vec<BodyPath> {
    open(object).expect("footer").body_paths
}

fn field_dir(object: &[u8]) -> FieldDir {
    let ftr = open(object).expect("footer");
    let raw = read_section(
        object,
        ftr.section(kind::FIELD_DIR).expect("FIELD_DIR"),
        &RlogConfig::default(),
    )
    .expect("read FIELD_DIR");
    FieldDir::decode_for(&ftr, &raw, 1_000).expect("decode FIELD_DIR")
}

/// Every row's value at body path `keys`, in timestamp order.
fn values(object: &[u8], keys: &[&str], ty: BodyPathType) -> Vec<Option<ColumnValue>> {
    let cfg = RlogConfig::default();
    let reader = RlogReader::new(object, &cfg).expect("reader");
    let columns = ColumnSelection::fixed_only().with_body_path(path(keys), ty);
    let mut scan = reader
        .scan_blocks(&Predicate::And(vec![]), &[], &columns)
        .expect("scan");
    let mut out = BTreeMap::new();
    while let Some(view) = scan.next_block_columnar(object).expect("block") {
        let id = view
            .resolve_body_path(keys, ty)
            .expect("a column for the path")
            .column_id;
        for i in 0..view.surviving_count() {
            let value = match ty {
                BodyPathType::Str => view.bytes_at(id, i).map(|v| ColumnValue::Str(v.to_vec())),
                BodyPathType::I64 => view.i64_at(id, i).map(ColumnValue::I64),
                BodyPathType::Bool => view.bool_at(id, i).map(ColumnValue::Bool),
            };
            out.insert(view.ts(i).expect("ts"), value);
        }
    }
    out.into_values().collect()
}

fn rows(object: &[u8]) -> Vec<LogRecord> {
    let cfg = RlogConfig::default();
    let reader = RlogReader::new(object, &cfg).expect("reader");
    let mut rows = reader.scan(&Predicate::And(vec![])).expect("scan").0;
    rows.sort_by_key(|r| r.ts_ns);
    rows
}

fn bodies_of(object: &[u8]) -> Vec<String> {
    rows(object).into_iter().map(|r| r.body).collect()
}

fn s(v: &str) -> Option<ColumnValue> {
    Some(ColumnValue::Str(v.as_bytes().to_vec()))
}

fn i(v: i64) -> Option<ColumnValue> {
    Some(ColumnValue::I64(v))
}

fn b(v: bool) -> Option<ColumnValue> {
    Some(ColumnValue::Bool(v))
}

/// The blocks POSTINGS lists for `value` in column `column_id`, or `None` when
/// the column has no posting list or the object no POSTINGS.
fn posting(object: &[u8], column_id: u32, value: &str) -> Option<Vec<u32>> {
    let ftr = open(object).expect("footer");
    let section = ftr.section(kind::POSTINGS)?;
    let raw = read_section(object, section, &RlogConfig::default()).expect("read POSTINGS");
    let postings = PostingsSection::parse(&raw).expect("parse POSTINGS");
    postings
        .probe(
            column_id,
            &term_key(&ColumnValue::Str(value.as_bytes().to_vec())),
        )
        .expect("probe")
}

fn assert_three_columns(object: &[u8]) {
    let entry = |keys: &[&str], ty| BodyPath {
        path: path(keys),
        ty,
    };
    assert_eq!(
        listed(object),
        vec![
            entry(&["user", "id"], BodyPathType::I64),
            entry(&["user", "name"], BodyPathType::Str),
            entry(&["ok"], BodyPathType::Bool),
        ]
    );
    assert_eq!(
        values(object, &["user", "id"], BodyPathType::I64),
        vec![i(7), i(-3), None, None, None, None, None]
    );
    assert_eq!(
        values(object, &["user", "name"], BodyPathType::Str),
        vec![s("ada"), s("caf\u{e9}"), None, None, None, None, None]
    );
    assert_eq!(
        values(object, &["ok"], BodyPathType::Bool),
        vec![b(true), None, None, None, None, None, None]
    );
    assert_eq!(bodies_of(object), BODIES);
}

/// The same records buffered as rows and as one columnar batch give the same
/// object bytes, with every row's value or null and the body as received, and
/// each flush counts the two malformed bodies.
#[tokio::test]
async fn row_and_columnar_flushes_write_the_same_columns_and_bytes() {
    let by_rows = Setup::default().rig().await;
    by_rows.put_config(&three_paths()).await;
    let row_object = by_rows.flush(recs(&BODIES)).await;
    assert_three_columns(&row_object.object);
    assert_eq!(by_rows.parse_failures(), 2);

    let by_columns = Setup::default().rig().await;
    by_columns.put_config(&three_paths()).await;
    let batch = ColumnarLogBatch::try_from_rows(&recs(&BODIES)).expect("batch");
    let receipt = by_columns
        .router
        .write_columnar(tenant(), batch, WriteMode::Strict, Duration::from_secs(5))
        .await
        .expect("columnar write flushes");
    let column_object = by_columns.stored(&receipt.tokens[0]).await;
    assert_eq!(by_columns.parse_failures(), 2);
    assert_eq!(row_object.object, column_object.object);
}

/// Records of two streams that arrive in descending time order are stored in
/// another order, and each keeps the value of its own body.
#[tokio::test]
async fn a_reordered_flush_keeps_each_value_with_its_record() {
    let records: Vec<NormalizedLogRecord> = (0..24)
        .map(|n: usize| {
            let service = ["api", "db"][n % 2];
            let res = vec![("service.name".to_string(), AttrValue::Str(service.into()))];
            let body = match n % 5 {
                0 => format!(r#"{{"other":{n}}}"#),
                _ => format!(r#"{{"user":{{"id":{n},"name":"u{n}"}}}}"#),
            };
            NormalizedLogRecord {
                stream_id: log_stream_id(&res, "scope", "", &[]),
                stream_attrs: stream_attrs_bytes(&res, "scope", "", &[]).into(),
                ..rec(24 - n, &body, &[])
            }
        })
        .collect();
    // `values` and `bodies_of` answer in ascending time order: 23 down to 0.
    let present = |n: &usize| !n.is_multiple_of(5);
    let ids: Vec<_> = (0..24)
        .rev()
        .map(|n| present(&n).then_some(ColumnValue::I64(n as i64)))
        .collect();
    let names: Vec<_> = (0..24)
        .rev()
        .map(|n| present(&n).then(|| ColumnValue::Str(format!("u{n}").into_bytes())))
        .collect();
    let bodies: Vec<String> = records.iter().rev().map(|r| r.body.clone()).collect();

    for columnar in [false, true] {
        let rig = Setup::default().rig().await;
        rig.put_config(&three_paths()).await;
        let object = if columnar {
            let batch = ColumnarLogBatch::try_from_rows(&records).expect("batch");
            let receipt = rig
                .router
                .write_columnar(tenant(), batch, WriteMode::Strict, Duration::from_secs(5))
                .await
                .expect("columnar write flushes");
            rig.stored(&receipt.tokens[0]).await.object
        } else {
            rig.flush(records.clone()).await.object
        };
        assert_eq!(values(&object, &["user", "id"], BodyPathType::I64), ids);
        assert_eq!(values(&object, &["user", "name"], BodyPathType::Str), names);
        assert_eq!(bodies_of(&object), bodies);
    }
}

/// With `rlog` active at 5 a declaration changes no byte of the object and no
/// body is counted, and with 6 active a tenant that declares nothing writes the
/// object of a tenant with no config record: an empty BODY_PATHS, no body
/// parsed.
#[tokio::test]
async fn no_extraction_below_version_6_or_without_a_declaration() {
    let nothing_declared = declaring(Vec::new());
    for (active, config) in [(5, three_paths()), (6, nothing_declared)] {
        let plain = Setup {
            active,
            ..Setup::default()
        }
        .rig()
        .await;
        let want = plain.flush(recs(&BODIES)).await;

        let configured = Setup {
            active,
            ..Setup::default()
        }
        .rig()
        .await;
        configured.put_config(&config).await;
        let got = configured.flush(recs(&BODIES)).await;

        assert_eq!(got.commit.segment_format_version, active);
        assert_eq!(listed(&got.object), Vec::new());
        assert!(field_dir(&got.object).is_empty());
        assert_eq!(got.object, want.object, "rlog {active}");
        assert_eq!(configured.parse_failures(), 0, "rlog {active}");
    }
}

/// A declaration made after the tenant's config was cached takes effect at the
/// first flush past the refresh horizon and not before, and every flush of the
/// test together reads the config record twice: one GET supplies the body
/// paths with the rest of the record.
#[tokio::test]
async fn a_later_declaration_takes_effect_past_the_horizon_through_one_get() {
    let plan = FaultPlan::empty().with_sequence(
        Sequence::new(Op::Get)
            .with_key_contains(config_key(&tenant_hash()))
            .with_steps(vec![SequenceStep::Passthrough; 10]),
    );
    let fault = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    let rig = Setup::default().over(fault.clone()).await;
    rig.put_config(&declaring(Vec::new())).await;

    assert_eq!(listed(&rig.flush(recs(&BODIES)).await.object), Vec::new());
    assert_eq!(fault.sequence_progress(0), 1, "the first flush reads");

    rig.put_config(&three_paths()).await;
    rig.clock.set_ns(BASE_NS + HORIZON_NS);
    assert_eq!(listed(&rig.flush(recs(&BODIES)).await.object), Vec::new());
    assert_eq!(fault.sequence_progress(0), 1, "the entry is still fresh");
    assert_eq!(rig.parse_failures(), 0);

    rig.clock.set_ns(BASE_NS + HORIZON_NS + 1);
    assert_three_columns(&rig.flush(recs(&BODIES)).await.object);
    assert_eq!(fault.sequence_progress(0), 2, "one GET per refresh");
    assert_eq!(rig.parse_failures(), 2);
}

/// A config read that fails serves the paths of the last one that succeeded.
#[tokio::test]
async fn a_failed_config_read_serves_the_last_known_paths() {
    let plan = FaultPlan::empty().with_sequence(
        Sequence::new(Op::Get)
            .with_key_contains(config_key(&tenant_hash()))
            .then_passthrough()
            .then_fault(ScriptedFault::Transient("config read".into())),
    );
    let fault = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    let rig = Setup::default().over(fault.clone()).await;
    rig.put_config(&three_paths()).await;
    assert_three_columns(&rig.flush(recs(&BODIES)).await.object);

    rig.clock.set_ns(BASE_NS + HORIZON_NS + 1);
    assert_three_columns(&rig.flush(recs(&BODIES)).await.object);
    assert_eq!(fault.fault_count(Op::Get, FaultKind::Transient), 1);
    assert_eq!(
        rig.router.metrics_snapshot().indexed_fields_stale_fallbacks,
        1
    );
}

/// Before any config read succeeded there is no known path: the flush still
/// writes, and extracts nothing.
#[tokio::test]
async fn a_first_config_read_that_fails_extracts_nothing() {
    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::Get, ScriptedFault::Transient("config read".into()))
            .with_key_contains(config_key(&tenant_hash()))
            .with_occurrence(Occurrence::Always),
    );
    let fault = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    let rig = Setup::default().over(fault.clone()).await;
    rig.put_config(&three_paths()).await;
    assert_eq!(listed(&rig.flush(recs(&BODIES)).await.object), Vec::new());
    assert_eq!(fault.fault_count(Op::Get, FaultKind::Transient), 1);
    assert_eq!(rig.parse_failures(), 0);
}

/// A stored list `TenantConfig::body_paths` refuses extracts nothing, and the
/// indexed fields and typed columns of the same record still apply: the
/// attribute gets its posting list, the typed column its stamp.
#[tokio::test]
async fn a_refused_list_extracts_nothing_and_leaves_the_rest_of_the_record() {
    let bytes_path = (path(&["raw"]), TypedAttrColumnType::Bytes);
    let refused = [
        vec![(path(&["user", "id"]), I64), bytes_path],
        // One path under two types: the declaration rule the accessor also
        // holds a stored list to, so no config gives one flush both.
        vec![(path(&["user", "id"]), I64), (path(&["user", "id"]), STR)],
        vec![(path(&["user", "id"]), I64), (path(&["user", ""]), STR)],
        vec![(path(&["user", "id"]), I64), (Vec::new(), STR)],
        vec![(path(&["user", "id"]), I64), (path(&["user", "id"]), I64)],
    ];
    for paths in refused {
        let rig = Setup::default().rig().await;
        let mut config = indexing(declaring(paths.clone()), &["region"]);
        config.typed_attr_columns = Some(TypedAttrColumnConfig {
            columns: vec![TypedAttrColumn {
                key: "code".to_string(),
                r#type: I64 as i32,
                key_index: false,
            }],
        });
        rig.put_config(&config).await;
        let attrs = [
            ("region", AttrValue::Str("west".into())),
            ("code", AttrValue::I64(500)),
        ];
        let stored = rig
            .flush(vec![rec(0, BODIES[0], &attrs), rec(1, BODIES[3], &attrs)])
            .await;

        assert_eq!(listed(&stored.object), Vec::new(), "{paths:?}");
        assert_eq!(rig.parse_failures(), 0, "{paths:?}");
        let dir = field_dir(&stored.object);
        let region = dir.column("region", FieldType::Str).expect("region");
        assert_eq!(
            posting(&stored.object, region.column_id, "west"),
            Some(vec![0]),
            "{paths:?}"
        );
        let stamps = ravel_commit::declared_stats::read_commit_record(&stored.commit);
        let names: Vec<&str> = stamps.covered().iter().map(|s| s.name()).collect();
        assert_eq!(names, ["code"], "{paths:?}");
        assert_eq!(
            rig.router.metrics_snapshot().indexed_fields_stale_fallbacks,
            0,
            "the record resolved, it is no failed read"
        );
    }
}

/// A stored list over the count limit extracts its first 64 paths, one of them
/// under a name over the length limit, and the flush succeeds.
#[tokio::test]
async fn an_oversize_stored_list_flushes_with_its_first_64_paths() {
    let long = "k".repeat(300);
    let deep = vec!["d".to_string(); 200];
    for count in [65, 70] {
        let mut paths: Vec<(Vec<String>, TypedAttrColumnType)> =
            (0..count).map(|n| (vec![format!("p{n}")], I64)).collect();
        paths[1] = (vec![long.clone()], STR);
        paths[2] = (deep.clone(), STR);
        let rig = Setup::default().rig().await;
        rig.put_config(&declaring(paths.clone())).await;
        let body = format!(r#"{{"p0":0,"{long}":"v","p63":63,"p64":64,"p69":69}}"#);
        let object = rig.flush(recs(&[&body, "{"])).await.object;

        let want: Vec<Vec<String>> = paths[..64].iter().map(|(p, _)| p.clone()).collect();
        let got: Vec<Vec<String>> = listed(&object).into_iter().map(|p| p.path).collect();
        assert_eq!(got, want, "{count} declared");
        assert_eq!(values(&object, &["p0"], BodyPathType::I64), [i(0), None]);
        assert_eq!(values(&object, &["p63"], BodyPathType::I64), [i(63), None]);
        assert_eq!(values(&object, &[&long], BodyPathType::Str), [s("v"), None]);
        assert_eq!(bodies_of(&object), [body.as_str(), "{"]);
        assert_eq!(rig.parse_failures(), 1);
    }
}

/// A `str` path the resolved indexed-field list names by its reserved name gets
/// a posting list, whether the list is the tenant's own or the deployment's.
/// One it does not name, and an i64 path it does, get none. An attribute stored
/// under the same reserved name is indexed by that entry too, as it was before,
/// in its own column over its own values.
#[tokio::test]
async fn a_listed_str_path_gets_postings_and_an_attribute_of_that_name_keeps_its_own() {
    let name = body_column_name(&["user", "name"]).expect("reserved name");
    let id = body_column_name(&["user", "id"]).expect("reserved name");
    let config = declaring(vec![
        (path(&["user", "id"]), I64),
        (path(&["user", "name"]), STR),
        (path(&["city"]), STR),
    ]);
    let own = (Vec::new(), indexing(config.clone(), &[&name, &id]));
    let base = (vec![name.clone(), id.clone()], config);
    for (deployment, config) in [own, base] {
        let rig = Setup {
            base: Arc::new(BaseFields(deployment)),
            ..Setup::default()
        }
        .rig()
        .await;
        rig.put_config(&config).await;
        let attr = |v: &str| [(name.clone(), AttrValue::Str(v.to_string()))];
        let row = |n: usize, body: &str, v: &str| {
            let [(k, v)] = attr(v);
            rec(n, body, &[(k.as_str(), v)])
        };
        let object = rig
            .flush(vec![
                row(0, r#"{"user":{"id":7,"name":"ada"},"city":"oslo"}"#, "x"),
                row(1, r#"{"user":{"name":"bob"}}"#, "y"),
            ])
            .await
            .object;

        let dir = field_dir(&object);
        let column = |keys: &[&str], ty| {
            dir.body_path_column(&path(keys), ty)
                .expect("column")
                .column_id
        };
        let body_name = column(&["user", "name"], BodyPathType::Str);
        let attribute = dir.column(&name, FieldType::Str).expect("attribute");
        assert_ne!(body_name, attribute.column_id);
        assert_eq!(posting(&object, body_name, "ada"), Some(vec![0]));
        assert_eq!(posting(&object, body_name, "x"), Some(vec![]));
        assert_eq!(posting(&object, attribute.column_id, "x"), Some(vec![0]));
        assert_eq!(posting(&object, attribute.column_id, "ada"), Some(vec![]));
        let city = column(&["city"], BodyPathType::Str);
        assert_eq!(posting(&object, city, "oslo"), None, "not listed");
        let user_id = column(&["user", "id"], BodyPathType::I64);
        assert_eq!(posting(&object, user_id, "7"), None, "not a str path");

        assert_eq!(
            values(&object, &["user", "name"], BodyPathType::Str),
            [s("ada"), s("bob")]
        );
        let attrs: Vec<Vec<(String, AttrValue)>> =
            rows(&object).into_iter().map(|r| r.attrs).collect();
        assert_eq!(attrs, [attr("x").to_vec(), attr("y").to_vec()]);
    }
}

/// Paths that share a prefix, one of them the other's prefix, each get their
/// own column. A path redeclared under another type is extracted under the type
/// in force at each flush, so the tenant holds it under both.
#[tokio::test]
async fn paths_with_a_shared_prefix_and_a_retyped_path_are_extracted() {
    let rig = Setup::default().rig().await;
    rig.put_config(&declaring(vec![
        (path(&["user", "id"]), I64),
        (path(&["user", "name"]), STR),
        (path(&["user"]), STR),
        (path(&["user", "id", "raw"]), STR),
    ]))
    .await;
    let bodies = [
        r#"{"user":{"id":7,"name":"ada"}}"#,
        r#"{"user":"root"}"#,
        r#"{"user":{"id":"seven"}}"#,
        r#"{"user":{"id":{"raw":"z"}}}"#,
    ];
    let first = rig.flush(recs(&bodies)).await.object;
    assert_eq!(
        values(&first, &["user", "id"], BodyPathType::I64),
        [i(7), None, None, None]
    );
    assert_eq!(
        values(&first, &["user", "name"], BodyPathType::Str),
        [s("ada"), None, None, None]
    );
    assert_eq!(
        values(&first, &["user"], BodyPathType::Str),
        [None, s("root"), None, None]
    );
    assert_eq!(
        values(&first, &["user", "id", "raw"], BodyPathType::Str),
        [None, None, None, s("z")]
    );

    rig.put_config(&declaring(vec![(path(&["user", "id"]), STR)]))
        .await;
    rig.clock.set_ns(BASE_NS + HORIZON_NS + 1);
    let second = rig.flush(recs(&bodies)).await.object;
    assert_eq!(
        listed(&second),
        [BodyPath {
            path: path(&["user", "id"]),
            ty: BodyPathType::Str
        }]
    );
    assert_eq!(
        values(&second, &["user", "id"], BodyPathType::Str),
        [None, None, s("seven"), None]
    );
}

/// A data PUT that fails once and a commit PUT whose reply is lost are both
/// retried. The flush stores one object with one set of columns and counts its
/// three malformed bodies once.
#[tokio::test]
async fn a_retried_flush_stores_one_object_and_counts_its_bodies_once() {
    let plan = FaultPlan::empty()
        .with_sequence(
            Sequence::new(Op::Put)
                .with_key_contains("/l0/")
                .then_fault(ScriptedFault::Transient("data put".into())),
        )
        .with_sequence(
            Sequence::new(Op::Put)
                .with_key_contains("/c/")
                .then_fault(ScriptedFault::DuplicateDelivery),
        );
    let fault = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    let rig = Setup::default().over(fault.clone()).await;
    rig.put_config(&three_paths()).await;
    let ticker = {
        let clock = rig.clock.clone();
        tokio::spawn(async move {
            loop {
                clock.advance_ns(10_000_000);
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
    };
    let mut bodies = BODIES.to_vec();
    bodies.push("{");
    let object = rig.flush(recs(&bodies)).await.object;
    ticker.abort();

    assert_eq!(fault.fault_count(Op::Put, FaultKind::Transient), 1);
    assert_eq!(fault.fault_count(Op::Put, FaultKind::DuplicateDelivery), 1);
    assert_eq!(rig.router.metrics_snapshot().put_retries, 2);
    let data_objects = ravel_object_store::list_all(rig.store.as_ref(), "t/")
        .await
        .expect("list")
        .into_iter()
        .filter(|meta| meta.key.contains("/l0/"))
        .count();
    assert_eq!(data_objects, 1);
    assert_eq!(listed(&object).len(), 3);
    assert_eq!(field_dir(&object).body_path_entries().len(), 3);
    assert_eq!(
        values(&object, &["user", "id"], BodyPathType::I64)[..2],
        [i(7), i(-3)]
    );
    assert_eq!(rig.parse_failures(), 3);
}

/// The most the cells of `three_paths` hold over one batch of `rows` rows whose
/// bodies are `body_bytes` long together: per path the column struct, its name
/// and a bitmap of a bit per row, 8 bytes per row for the i64, 4 per row and
/// one more for the str offsets, 1 per row for the bool, and the bodies' bytes
/// for the string values.
fn three_path_cells(rows: usize, body_bytes: usize) -> u64 {
    let names = encode_body_path(&["user", "id"]).len()
        + encode_body_path(&["user", "name"]).len()
        + encode_body_path(&["ok"]).len();
    (3 * (size_of::<DynColumn>() + rows.div_ceil(8))
        + names
        + 8 * rows
        + 4 * (rows + 1)
        + rows
        + body_bytes) as u64
}

/// While a flush encodes, the cells of the declared paths are charged on the
/// byte budget that holds the payload's attribute cells, over its ceiling if it
/// has to be, and refunded with the encode. Nothing is charged with `rlog`
/// active at 5.
#[tokio::test]
async fn body_cells_are_charged_on_the_payloads_budget_and_never_refuse_the_flush() {
    let payload = {
        let rig = Setup::default().rig().await;
        rig.flush(recs(&BODIES)).await;
        rig.budget.peak_bytes()
    };
    assert!(payload > 0);
    let body_bytes = BODIES.iter().map(|b| b.len()).sum();
    let cells = three_path_cells(BODIES.len(), body_bytes);
    for (active, cells) in [(6, cells), (5, 0)] {
        // The ceiling is the payload's own charge, so the cells cannot fit.
        let rig = Setup {
            active,
            budget: IngestByteBudgetLimit::Bounded(payload),
            ..Setup::default()
        }
        .rig()
        .await;
        rig.put_config(&three_paths()).await;
        let object = rig.flush(recs(&BODIES)).await.object;
        assert_eq!(listed(&object).len(), if active == 6 { 3 } else { 0 });
        assert_eq!(rig.budget.peak_bytes(), payload + cells, "rlog {active}");
        assert_eq!(rig.budget.shed_total(), 0);
        rig.router.shutdown().await;
        assert_eq!(rig.budget.in_flight_bytes(), 0, "refunded");
    }
}

/// The body column holds the bytes it holds for the same records written without
/// the declaration.
#[tokio::test]
async fn the_body_column_is_unchanged_by_a_declaration() {
    let with = Setup::default().rig().await;
    with.put_config(&three_paths()).await;
    let with = with.flush(recs(&BODIES)).await.object;
    let without = Setup::default().rig().await;
    let without = without.flush(recs(&BODIES)).await.object;
    assert_ne!(with, without);
    let body = |object: &[u8]| -> Vec<Vec<u8>> {
        let cfg = RlogConfig::default();
        let reader = RlogReader::new(object, &cfg).expect("reader");
        let mut scan = reader
            .scan_blocks(
                &Predicate::And(vec![]),
                &[],
                &ColumnSelection::fixed_only().with_body(),
            )
            .expect("scan");
        let mut out = Vec::new();
        while let Some(view) = scan.next_block_columnar(object).expect("block") {
            for i in 0..view.surviving_count() {
                out.push(view.body(i).expect("body").to_vec());
            }
        }
        out
    };
    assert_eq!(body(&with), body(&without));
    assert_eq!(body(&with), BODIES.map(|b| b.as_bytes().to_vec()));
}
