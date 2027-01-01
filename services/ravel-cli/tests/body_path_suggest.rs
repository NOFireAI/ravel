//! `ravel-cli body-path suggest` (ADR-5699, issue #5764): the figures of the
//! report, the sample they come from, and that no run writes to the bucket.
//! The limit on distinct paths and the SQL names are also pinned in the unit
//! tests of `src/body_path_suggest.rs`.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::process::{Command, Output};
use std::sync::Arc;

use bytes::Bytes;
use ravel_catalog::{DeclaredBodyPath, DeclaredColumnType, StorageLayoutWrite};
use ravel_cli::body_path_suggest::{MAX_DISTINCT_PATHS, SuggestOptions, suggest_to};
use ravel_cli::maintain::{ClaimOptions, ScratchOptions, SignalArg, compact_tenant};
use ravel_cli::store::{StoreKind, StoreSelection};
use ravel_commit::keys;
use ravel_commit::record::{self, NewCommitRecord};
use ravel_logseg::{
    AttrValue, BodyPathColumn, BodyPathType, LogRecord, LogStreamId, ObjectIdentity, RlogConfig,
    RlogWriter, WriteVersion,
};
use ravel_object_store::gcs::fake::FakeGcs;
use ravel_object_store::instrument::StoreOp;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{InstrumentedStore, ObjectMeta, ObjectStoreBackend, PutOptions, list_all};
use ravel_proto::commit::v1::RetentionTombstone;
use ravel_types::{Signal, TenantHash, TenantId};
use serde_json::{Value, json};
use uuid::Uuid;

const NS_PER_HOUR: i64 = 3_600_000_000_000;
const MEMORY: StoreSelection = StoreSelection::explicit(StoreKind::Memory);
const TENANT: &str = "acme";
const BUCKET: &str = "b";
/// The first ingest hour a fixture uses, and the hour its events are in.
const HOUR: u32 = 100;
/// The command's clock reading.
const NOW: i64 = 200 * NS_PER_HOUR;

fn tenant() -> TenantHash {
    TenantId::new(TENANT).hash()
}

fn hour_ns(hour: u32) -> i64 {
    i64::from(hour) * NS_PER_HOUR
}

/// One log object: `bodies` a nanosecond apart from the start of `hour` on.
#[derive(Clone)]
struct Object<'a> {
    hour: u32,
    seq: u64,
    bodies: Vec<&'a str>,
    /// Records of one block.
    block: usize,
    /// `Some` is an RLOG 6 object with these columns, `None` an RLOG 5 one.
    columns: Option<Vec<BodyPathColumn>>,
    /// The event time of the first record, in place of the start of `hour`.
    late: Option<i64>,
}

impl<'a> Object<'a> {
    fn new(hour: u32, seq: u64, bodies: &[&'a str]) -> Self {
        Object {
            hour,
            seq,
            bodies: bodies.to_vec(),
            block: RlogConfig::default().block_target_records,
            columns: None,
            late: None,
        }
    }

    async fn put(self, store: &dyn ObjectStoreBackend, tenant: TenantHash) {
        let writer_id = Uuid::from_u128(u128::from(self.seq));
        let base = hour_ns(self.hour);
        let mut writer = RlogWriter::new(
            RlogConfig {
                block_target_records: self.block,
                ..RlogConfig::default()
            },
            ObjectIdentity {
                tenant_hash: tenant.0,
                shard: 0,
                writer_id: writer_id.into_bytes(),
                writer_epoch: 1,
                writer_seq: self.seq,
            },
        );
        let version = match self.columns {
            Some(columns) => {
                writer = writer
                    .with_write_version(WriteVersion::new(6).expect("writable"))
                    .with_body_paths(columns);
                6
            }
            None => 5,
        };
        let count = self.bodies.len() as u64;
        for (i, body) in self.bodies.iter().enumerate() {
            let ts_ns = self.late.filter(|_| i == 0).unwrap_or(base + i as i64);
            writer
                .push(LogRecord {
                    stream_id: LogStreamId([1; 16]),
                    stream_attrs: ravel_logseg::stream_attrs_bytes(
                        &[("service.name".into(), AttrValue::Str("svc".into()))],
                        "scope",
                        "1",
                        &[],
                    ),
                    ts_ns,
                    observed_ts_ns: ts_ns,
                    severity_num: 9,
                    severity_text: "INFO".into(),
                    body: (*body).to_string(),
                    trace_id: None,
                    span_id: None,
                    flags: 0,
                    attrs: vec![("row".into(), AttrValue::Str(format!("r{i}")))],
                })
                .expect("push");
        }
        let bytes = Bytes::from(writer.finish().expect("finish"));
        let content_hash = *blake3::hash(&bytes).as_bytes();
        let data_key = keys::data_key(
            &tenant,
            Signal::Logs,
            0,
            writer_id,
            1,
            self.seq,
            &content_hash,
        )
        .expect("data key");
        let rec = record::build(NewCommitRecord {
            tenant_hash: tenant,
            signal: Signal::Logs,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq: self.seq,
            object_size: bytes.len() as u64,
            content_hash,
            sample_count: count,
            series_count: 1,
            min_event_ts_ns: self.late.unwrap_or(base),
            max_event_ts_ns: base + count as i64 - 1,
            min_ingest_ts_ns: base,
            max_ingest_ts_ns: base,
            segment_format_version: version,
            created_unix_ns: base,
            ingest_hour_bucket: self.hour,
        })
        .expect("commit record");
        for (key, bytes) in [
            (data_key, bytes),
            (
                keys::commit_key_for_record(&rec).expect("commit key"),
                record::encode(&rec),
            ),
        ] {
            store
                .put(&key, bytes, PutOptions::default())
                .await
                .expect("put");
        }
    }
}

async fn provision(store: &dyn ObjectStoreBackend, tenant: TenantHash, signal: Signal) {
    ravel_catalog::validate_or_adopt(
        store,
        &tenant,
        signal,
        1,
        0,
        ravel_catalog::AbsentPolicy::CreateFromConfig,
    )
    .await
    .expect("provision");
}

/// A store with `objects` of [`TENANT`].
async fn seeded(objects: Vec<Object<'_>>) -> Arc<MemoryStore> {
    seeded_for(TENANT, objects).await
}

/// A store with `objects` of `name`, whose clock reads inside each object's hour
/// while that object is stored, as the late-commit fence of a compaction needs.
async fn seeded_for(name: &str, objects: Vec<Object<'_>>) -> Arc<MemoryStore> {
    let tenant = TenantId::new(name).hash();
    let store = Arc::new(MemoryStore::new());
    provision(store.as_ref(), tenant, Signal::Logs).await;
    for object in objects {
        store.set_clock_ms(u64::from(object.hour) * 3_600_000);
        object.put(store.as_ref(), tenant).await;
    }
    store.set_clock_ms(u64::try_from(NOW / 1_000_000).expect("positive"));
    store
}

/// The stored log objects as they were flushed.
async fn log_objects(store: &dyn ObjectStoreBackend) -> Vec<ObjectMeta> {
    let l0 = format!("t/{}/{}/l0/", tenant().to_hex(), Signal::Logs.key_prefix());
    list_all(store, &l0).await.expect("list")
}

/// The defaults of the command over the hours a fixture can use.
fn options() -> SuggestOptions {
    SuggestOptions {
        tenant: TENANT.to_string(),
        start_ns: Some(hour_ns(HOUR)),
        end_ns: Some(hour_ns(HOUR + 50)),
        max_objects: 20,
        max_records: 10_000,
        top: 20,
        json: true,
        shards: 1,
        max_ingest_lag_ns: None,
    }
}

async fn text_of(store: Arc<dyn ObjectStoreBackend>, opts: &SuggestOptions) -> String {
    let mut out = Vec::new();
    suggest_to(store, MEMORY, opts, &[], NOW, &mut out)
        .await
        .expect("suggest");
    String::from_utf8(out).expect("utf-8")
}

/// The `--json` output, parsed back.
async fn json_of(store: Arc<dyn ObjectStoreBackend>, opts: &SuggestOptions) -> Value {
    let json = SuggestOptions {
        json: true,
        ..opts.clone()
    };
    serde_json::from_str(&text_of(store, &json).await).expect("one JSON document")
}

/// `[path, records]` of every path printed, in order.
fn records_by_path(report: &Value) -> Value {
    let paths = report["paths"].as_array().expect("paths");
    Value::Array(
        paths
            .iter()
            .map(|p| json!([p["path"], p["records"]]))
            .collect(),
    )
}

fn user_id_column() -> BodyPathColumn {
    BodyPathColumn {
        path: vec!["user".to_string(), "id".to_string()],
        ty: BodyPathType::I64,
        postings: false,
        key_index: false,
    }
}

/// Two objects, one RLOG 5 and one RLOG 6, whose eight records have every rule
/// of a path and a type in them: a fraction that is a whole number, an
/// exponent, a number outside `i64`, a null, an array as a value and as a body,
/// a body that is not JSON, and a key that is there twice.
fn two_objects() -> Vec<Object<'static>> {
    vec![
        Object::new(
            HOUR,
            1,
            &[
                r#"{"user":{"id":7},"level":"info","ok":true}"#,
                r#"{"user":{"id":"x"},"level":"warn","ok":null}"#,
                "plain text",
                r#"{"user":{"id":1.0},"tags":[{"a":1}],"level":"info"}"#,
            ],
        ),
        Object {
            columns: Some(vec![user_id_column()]),
            ..Object::new(
                HOUR + 1,
                2,
                &[
                    r#"{"user":{"id":8},"level":"info","level":5}"#,
                    r#"{"user":{"id":9},"n":1e3}"#,
                    r#"{"n":9223372036854775808}"#,
                    "[1]",
                ],
            )
        },
    ]
}

/// Exact figures in both outputs, over a store that counts every operation and
/// lists the same objects after the runs as before.
#[tokio::test]
async fn suggest_reports_paths_types_and_shares_and_writes_nothing() {
    let memory = seeded(two_objects()).await;
    let before = list_all(memory.as_ref(), "").await.expect("list");
    let counted = Arc::new(InstrumentedStore::new(Arc::clone(&memory)));
    let metrics = counted.metrics();

    // The two objects, each read whole in one request.
    let l0 = log_objects(memory.as_ref()).await;
    let object_bytes: u64 = l0.iter().map(|meta| meta.size).sum();
    assert_eq!(l0.len(), 2);

    let report = json_of(counted.clone(), &options()).await;
    let requires = "every process that reads this bucket runs a release that reads tenant config record version 5";
    let command = r#"ravel-cli body-path declare --tenant=acme --path-json '["user","id"]' --type i64 --name body_user_id --readers-rolled-out"#;
    let path = |path: Value, types: [u64; 4], suggested: Value, misses: Value| {
        let records: u64 = types.iter().sum();
        json!({
            "path": path,
            "records": records,
            "share": records as f64 / 8.0,
            "str": types[0], "i64": types[1], "bool": types[2], "other": types[3],
            "suggested_type": suggested,
            "null_as_suggested": misses,
            "declared_as": [],
            "refused": null,
        })
    };
    assert_eq!(
        report,
        json!({
            "tenant": "acme",
            "start": "1970-01-05T04:00:00Z",
            "end": "1970-01-07T06:00:00Z",
            "objects_in_window": 2,
            "objects_read": 2,
            "object_requests": 2,
            "object_bytes_read": object_bytes,
            "records_read": 8,
            "json_object_records": 6,
            "stopped_by_max_objects": false,
            "stopped_by_max_records": false,
            "distinct_paths": 5,
            "path_limit_reached": false,
            "records_past_path_limit": 0,
            "paths": [
                path(json!(["user", "id"]), [1, 3, 0, 1], json!("i64"), json!(2)),
                path(json!(["level"]), [4, 0, 0, 0], json!("str"), json!(0)),
                path(json!(["n"]), [0, 0, 0, 2], Value::Null, Value::Null),
                path(json!(["ok"]), [0, 0, 1, 1], json!("bool"), json!(1)),
                path(json!(["tags"]), [0, 0, 0, 1], Value::Null, Value::Null),
            ],
            "declare_command": command,
            "declare_command_requires": requires,
        })
    );

    let text = SuggestOptions {
        json: false,
        ..options()
    };
    let text = text_of(counted, &text).await;
    let expected = [
        "tenant acme, logs from 1970-01-05T04:00:00Z to 1970-01-07T06:00:00Z",
        "sampled: 8 record(s) from 2 of 2 log object(s) in the window",
        &format!(
            "read: {object_bytes} byte(s) in 2 request(s) from those objects, without the catalog and config reads"
        ),
        "no limit stopped the sample",
        "records whose body is a JSON object: 6",
        "distinct paths: 5",
        "the 5 path(s) in the most sampled records (key names come from the log bodies and can be personal data):",
        r#"  ["user","id"] records=5 share=62.5% str=1 i64=3 bool=0 other=1 type=i64 null=2"#,
        r#"  ["level"] records=4 share=50.0% str=4 i64=0 bool=0 other=0 type=str null=0"#,
        r#"  ["n"] records=2 share=25.0% str=0 i64=0 bool=0 other=2 type=none"#,
        r#"  ["ok"] records=2 share=25.0% str=0 i64=0 bool=1 other=1 type=bool null=1"#,
        r#"  ["tags"] records=1 share=12.5% str=0 i64=0 bool=0 other=1 type=none"#,
        "type is the most frequent declarable type, null the records with a value of another type, which read NULL in a column of it. other is a number with a fraction or an exponent or outside i64, null, or an array",
        &format!("to declare the first path that can be, once {requires}:"),
        &format!("  {command}"),
    ];
    assert_eq!(text.lines().collect::<Vec<_>>(), expected);

    let calls = metrics.snapshot();
    assert!(
        calls.op(StoreOp::Get).calls > 0,
        "the runs went to the store"
    );
    assert_eq!(calls.op(StoreOp::Put).calls, 0);
    assert_eq!(calls.op(StoreOp::Delete).calls, 0);
    let after = list_all(memory.as_ref(), "").await.expect("list");
    assert_eq!(after, before);
}

/// `--max-objects` takes the objects nearest to even instants of the window, not
/// its first ones, of two equally near the earlier, and a second run takes the
/// same.
#[tokio::test]
async fn the_object_limit_spreads_the_sample_over_the_window() {
    let bodies: Vec<String> = (0..6).map(|i| format!(r#"{{"h{i}":1}}"#)).collect();
    // Stored out of order: the order is the events' and not the keys'.
    let objects = [3, 0, 5, 1, 4, 2]
        .map(|i: u32| Object::new(HOUR + i, 10 - u64::from(i), &[&bodies[i as usize]]));
    let store = seeded(objects.into()).await;
    let opts = SuggestOptions {
        max_objects: 3,
        ..options()
    };
    let report = json_of(store.clone(), &opts).await;
    assert_eq!(
        records_by_path(&report),
        json!([[["h1"], 1], [["h2"], 1], [["h4"], 1]])
    );
    assert_eq!(report["objects_in_window"], 6);
    assert_eq!(report["objects_read"], 3);
    assert_eq!(report["stopped_by_max_objects"], true);
    assert_eq!(report["stopped_by_max_records"], false);
    assert_eq!(json_of(store.clone(), &opts).await, report);

    let opts = SuggestOptions {
        max_objects: 6,
        ..options()
    };
    let report = json_of(store, &opts).await;
    assert_eq!(report["objects_read"], 6);
    assert_eq!(report["stopped_by_max_objects"], false);
}

/// A day as maintenance leaves it: one object for each old hour that has logs,
/// and for the last hour one for each flush. The sample has every old hour. Each
/// object of the last hour can also have one late record of an earlier hour, which
/// stretches its event-time range and does not make it an object of that hour.
///
/// FLIP (`suggest`): `chosen` as `spread` over the positions of `segments`, or as
/// its last `take` objects. FLIP (`suggest`): `time` from `min_event_ts_ns`.
#[tokio::test]
async fn old_hours_with_one_object_each_are_all_in_the_sample() {
    const OLD_HOURS: [u32; 6] = [0, 3, 7, 11, 15, 19];
    let old = OLD_HOURS.map(|hour| format!(r#"{{"old{hour:02}":1}}"#));
    let mut objects: Vec<Object<'_>> = OLD_HOURS
        .iter()
        .zip(&old)
        .map(|(hour, body)| Object::new(HOUR + hour, u64::from(*hour) + 1, &[body]))
        .collect();
    for late in [false, true] {
        objects.truncate(OLD_HOURS.len());
        objects.extend((0..200).map(|flush| Object {
            late: late.then(|| hour_ns(HOUR + (flush % 23) as u32)),
            ..Object::new(HOUR + 23, 1_000 + flush, &[r#"{"new":1}"#, r#"{"new":1}"#])
        }));
        let store = seeded(objects.clone()).await;
        let opts = SuggestOptions {
            end_ns: Some(hour_ns(HOUR + 24)),
            ..options()
        };
        let report = json_of(store, &opts).await;
        assert_eq!(report["objects_in_window"], 206);
        assert_eq!(report["objects_read"], 20);
        let mut expected = vec![json!([["new"], 28])];
        expected.extend(OLD_HOURS.map(|hour| json!([[format!("old{hour:02}")], 1])));
        assert_eq!(records_by_path(&report), Value::Array(expected), "{late}");
    }
}

/// `--max-records` is split evenly over the objects, whatever their sizes, and
/// what the small one has no records for goes to the large one. Inside each they
/// are taken at even distances: over its blocks, and in a block.
///
/// FLIP (`suggest`): `quota = left`, which gives the first object all of it.
#[tokio::test]
async fn the_record_limit_spreads_the_sample_over_the_objects() {
    let small: Vec<String> = (0..10).map(|i| format!(r#"{{"a{i}":1}}"#)).collect();
    let large: Vec<String> = (0..30).map(|i| format!(r#"{{"b{i:02}":1}}"#)).collect();
    let refs = |bodies: &'static [String]| bodies.iter().map(String::as_str).collect::<Vec<_>>();
    let (small, large): (&'static [String], &'static [String]) = (small.leak(), large.leak());
    let store = seeded(vec![
        Object {
            block: 10,
            ..Object::new(HOUR, 1, &refs(large))
        },
        Object::new(HOUR + 1, 2, &refs(small)),
    ])
    .await;
    let keys = |report: &Value| -> Vec<String> {
        let paths = report["paths"].as_array().expect("paths");
        paths
            .iter()
            .map(|p| p["path"][0].as_str().expect("key").to_string())
            .collect()
    };
    for (max_records, objects, expected) in [
        (
            8,
            2,
            vec!["a1", "a3", "a6", "a8", "b02", "b07", "b15", "b25"],
        ),
        // Fewer records than the large object has blocks.
        (2, 2, vec!["a5", "b15"]),
        // Fewer records than objects: the sample is of fewer objects.
        (1, 1, vec!["b15"]),
    ] {
        let opts = SuggestOptions {
            max_records,
            ..options()
        };
        let report = json_of(store.clone(), &opts).await;
        assert_eq!(keys(&report), expected, "{max_records}");
        assert_eq!(report["records_read"], expected.len());
        assert_eq!(report["objects_read"], objects);
        assert_eq!(report["stopped_by_max_records"], true);
        assert_eq!(report["stopped_by_max_objects"], false);
    }
    // 12 each, of which the small object has 10.
    for (max_records, of_large, stopped) in [(24, 14, true), (40, 30, false)] {
        let opts = SuggestOptions {
            max_records,
            top: 100,
            ..options()
        };
        let report = json_of(store.clone(), &opts).await;
        let keys = keys(&report);
        let count = |object: char| keys.iter().filter(|key| key.starts_with(object)).count();
        assert_eq!((count('a'), count('b')), (10, of_large), "{max_records}");
        assert_eq!(report["records_read"], max_records);
        assert_eq!(report["stopped_by_max_records"], stopped);
    }
}

/// The limit on records saves no read: one record of an object costs the same
/// bytes and requests as all of them. The limit on objects does.
#[tokio::test]
async fn only_the_object_limit_bounds_what_is_read() {
    let bodies = [r#"{"a":1}"#; 50];
    let store = seeded(vec![
        Object {
            block: 10,
            ..Object::new(HOUR, 1, &bodies)
        },
        Object {
            block: 10,
            ..Object::new(HOUR + 1, 2, &bodies)
        },
    ])
    .await;
    let sizes: Vec<u64> = log_objects(store.as_ref())
        .await
        .iter()
        .map(|meta| meta.size)
        .collect();
    let mut read = Vec::new();
    for (max_objects, max_records, records) in [(1, 1, 1), (1, 100, 50), (2, 2, 2), (2, 100, 100)] {
        let opts = SuggestOptions {
            max_objects,
            max_records,
            ..options()
        };
        let report = json_of(store.clone(), &opts).await;
        assert_eq!(report["records_read"], records);
        assert_eq!(report["object_requests"], max_objects);
        read.push(report["object_bytes_read"].as_u64().expect("bytes"));
    }
    let both = sizes.iter().sum();
    assert!(sizes.contains(&read[0]), "{read:?} of {sizes:?}");
    assert_eq!(read, [read[0], read[0], both, both]);
}

/// The window is `[start, end)` in event time, for the objects and for the
/// records of an object that it cuts.
#[tokio::test]
async fn only_records_of_the_window_count() {
    let store = seeded(vec![
        Object::new(HOUR, 1, &[r#"{"early":1}"#]),
        Object::new(
            HOUR + 1,
            2,
            &[r#"{"r0":1}"#, r#"{"r1":1}"#, r#"{"r2":1}"#, r#"{"r3":1}"#],
        ),
        Object::new(HOUR + 2, 3, &[r#"{"late":1}"#]),
    ])
    .await;
    let opts = SuggestOptions {
        start_ns: Some(hour_ns(HOUR + 1) + 1),
        end_ns: Some(hour_ns(HOUR + 1) + 3),
        ..options()
    };
    let report = json_of(store.clone(), &opts).await;
    assert_eq!(records_by_path(&report), json!([[["r1"], 1], [["r2"], 1]]));
    assert_eq!(report["objects_in_window"], 1);
    assert_eq!(report["records_read"], 2);
    assert_eq!(report["stopped_by_max_records"], false);

    // Without flags: the 24 hours before the clock reading.
    let opts = SuggestOptions {
        start_ns: None,
        end_ns: None,
        ..options()
    };
    let now = hour_ns(HOUR + 25);
    let mut out = Vec::new();
    suggest_to(store, MEMORY, &opts, &[], now, &mut out)
        .await
        .expect("suggest");
    let report: Value = serde_json::from_slice(&out).expect("JSON");
    assert_eq!(report["start"], "1970-01-05T05:00:00Z");
    assert_eq!(report["end"], "1970-01-06T05:00:00Z");
    assert_eq!(report["objects_in_window"], 2, "the first is an hour older");
}

/// A tenant with no logs, and a window without any, are reports and not
/// errors.
#[tokio::test]
async fn a_window_with_no_logs_says_so() {
    let no_logs = Arc::new(MemoryStore::new());
    provision(no_logs.as_ref(), tenant(), Signal::Metrics).await;
    let store = seeded(two_objects()).await;
    let later = SuggestOptions {
        start_ns: Some(hour_ns(HOUR + 10)),
        ..options()
    };
    for (store, opts) in [(no_logs, options()), (store, later)] {
        let report = json_of(store.clone(), &opts).await;
        assert_eq!(report["objects_in_window"], 0);
        assert_eq!(report["records_read"], 0);
        assert_eq!(report["paths"], json!([]));
        assert_eq!(report["declare_command"], Value::Null);
        let text = text_of(
            store,
            &SuggestOptions {
                json: false,
                ..opts
            },
        )
        .await;
        assert_eq!(text.lines().nth(1), Some("no logs in the window"), "{text}");
        assert_eq!(text.lines().count(), 2, "{text}");
    }
}

/// Bodies with no path are sampled records all the same: text, and JSON nested
/// one level past what the scanner reads.
#[tokio::test]
async fn bodies_without_a_path_are_in_the_sample() {
    let nested = |levels: usize| format!("{}1{}", r#"{"a":"#.repeat(levels), "}".repeat(levels));
    let (deepest, too_deep) = (nested(128), nested(129));
    let store = seeded(vec![Object::new(HOUR, 1, &["text", "", &too_deep])]).await;
    let report = json_of(store.clone(), &options()).await;
    assert_eq!(report["records_read"], 3);
    assert_eq!(report["json_object_records"], 0);
    assert_eq!(report["distinct_paths"], 0);
    assert_eq!(report["paths"], json!([]));
    let text = SuggestOptions {
        json: false,
        ..options()
    };
    let text = text_of(store, &text).await;
    assert_eq!(text.lines().last(), Some("distinct paths: 0"), "{text}");

    let store = seeded(vec![Object::new(HOUR, 1, &[&deepest])]).await;
    let report = json_of(store, &options()).await;
    assert_eq!(report["json_object_records"], 1);
    assert_eq!(report["distinct_paths"], 1);
    assert_eq!(
        report["paths"][0]["refused"],
        "it has 128 keys, over the limit of 32"
    );
}

/// Past the limit on distinct paths a path seen first is left out, the output
/// says so, and the counts of a held path go on.
#[tokio::test]
async fn the_path_limit_is_stated_and_leaves_exact_counts() {
    let wide: Vec<String> = (0..MAX_DISTINCT_PATHS + 50)
        .map(|i| format!(r#""k{i:05}":1"#))
        .collect();
    let wide = format!("{{{}}}", wide.join(","));
    let store = seeded(vec![Object::new(
        HOUR,
        1,
        &[
            r#"{"kept":1}"#,
            &wide,
            r#"{"kept":"s","k00000":2,"k10049":1}"#,
            r#"{"kept":1}"#,
        ],
    )])
    .await;
    let opts = SuggestOptions {
        top: 2,
        ..options()
    };
    let report = json_of(store.clone(), &opts).await;
    assert_eq!(report["distinct_paths"], MAX_DISTINCT_PATHS);
    assert_eq!(report["path_limit_reached"], true);
    assert_eq!(report["records_past_path_limit"], 2);
    assert_eq!(
        records_by_path(&report),
        json!([[["kept"], 3], [["k00000"], 2]])
    );
    let text = text_of(
        store,
        &SuggestOptions {
            json: false,
            ..opts
        },
    )
    .await;
    assert!(
        text.contains(
            "distinct paths: 10000 held, and the limit on paths or on key bytes is reached. Some \
             paths first seen after that are left out: 2 sampled record(s) have one, and no path \
             that is missing is in more."
        ),
        "{text}"
    );
}

/// A declared path is marked and not suggested, a path over the limits of a
/// declaration is marked with the limit, and the command is for the first
/// other path even when `--top` cuts it off.
#[tokio::test]
async fn declared_and_refused_paths_are_marked() {
    let long = "k".repeat(300);
    let deep = format!("{}1{}", r#"{"d":"#.repeat(32), "}".repeat(32));
    let body = |tail: &str| format!(r#"{{"user":{{"id":1}},"":1,"{long}":1,"deep":{deep}{tail}}}"#);
    let (first, second) = (body(""), body(r#","last":true"#));
    let store = seeded(vec![Object::new(HOUR, 1, &[&first, &second])]).await;
    ravel_cli::body_path::declare_to(
        store.clone(),
        TENANT,
        DeclaredBodyPath {
            path: vec!["user".to_string(), "id".to_string()],
            ty: DeclaredColumnType::Str,
            name: "user_id".to_string(),
        },
        StorageLayoutWrite::ReadersRolledOut,
        1,
        &mut Vec::new(),
    )
    .await
    .expect("declare");

    let report = json_of(store.clone(), &options()).await;
    let marks: Vec<Value> = report["paths"]
        .as_array()
        .expect("paths")
        .iter()
        .map(|p| json!([p["path"][0], p["declared_as"], p["refused"]]))
        .collect();
    assert_eq!(
        marks,
        [
            json!(["", [], "it has an empty key"]),
            json!(["deep", [], "it has 33 keys, over the limit of 32"]),
            json!([long, [], marks[2][2]]),
            json!(["user", ["user_id:str"], null]),
            json!(["last", [], null]),
        ]
    );
    let reason = marks[2][2].as_str().expect("a reason");
    assert!(reason.contains("over the limit of"), "{reason}");

    let opts = SuggestOptions {
        top: 4,
        json: false,
        ..options()
    };
    let text = text_of(store, &opts).await;
    for line in [
        r#"  [""] records=2 share=100.0% str=0 i64=2 bool=0 other=0 type=i64 null=0 [cannot be declared: it has an empty key]"#,
        r#"  ["user","id"] records=2 share=100.0% str=0 i64=2 bool=0 other=0 type=i64 null=0 [declared as user_id:str]"#,
        r#"  ravel-cli body-path declare --tenant=acme --path-json '["last"]' --type bool --name body_last --readers-rolled-out"#,
    ] {
        assert!(text.lines().any(|l| l == line), "{line}\n{text}");
    }
    assert!(!text.contains(r#"  ["last"] records"#), "{text}");
}

/// A record that a pending erasure covers is not in the sample.
#[tokio::test]
async fn a_pending_erasure_leaves_its_records_out() {
    let store = seeded(vec![Object::new(
        HOUR,
        1,
        &[r#"{"a":1}"#, r#"{"secret":1}"#, r#"{"a":2}"#],
    )])
    .await;
    let report = json_of(store.clone(), &options()).await;
    assert_eq!(report["records_read"], 3, "before the request");
    ravel_cli::erase::submit(
        store.clone(),
        TENANT,
        SignalArg::Logs,
        vec![("row".to_string(), "r1".to_string())],
        0,
        0,
        "test".to_string(),
        Uuid::from_u128(1),
        NOW,
    )
    .await
    .expect("the request is stored");
    let report = json_of(store, &options()).await;
    assert_eq!(report["records_read"], 2);
    assert_eq!(records_by_path(&report), json!([[["a"], 2]]));
    assert_eq!(report["paths"][0]["share"], 1.0);
}

/// An object that cannot be read is an error that names it and shows nothing of
/// what is in it.
#[tokio::test]
async fn an_unreadable_object_is_an_error_without_its_content() {
    let body = r#"{"key_name":"body_value"}"#;
    let store = seeded(vec![Object::new(HOUR, 1, &[body])]).await;
    let key = log_objects(store.as_ref()).await[0].key.clone();
    let object = store
        .get(&key, ravel_object_store::GetRange::Full)
        .await
        .expect("get");
    let mut damaged = object.data.to_vec();
    let middle = damaged.len() / 2;
    damaged[..middle].iter_mut().for_each(|byte| *byte ^= 0xff);
    store
        .put(&key, damaged.into(), PutOptions::default())
        .await
        .expect("put");
    let mut out = Vec::new();
    let err = suggest_to(store, MEMORY, &options(), &[], NOW, &mut out)
        .await
        .expect_err("a damaged object");
    let err = format!("{err:?}");
    assert!(
        err.contains(&format!("failed to read log segment {key}")),
        "{err}"
    );
    assert!(
        !err.contains("body_value") && !err.contains("key_name"),
        "{err}"
    );
    assert!(out.is_empty());
}

/// A log object that is gone when it is read, as after a compaction and its
/// cleanup in between, is an error that says what to do.
#[tokio::test]
async fn an_object_removed_after_the_listing_asks_for_another_run() {
    let store = seeded(two_objects()).await;
    let key = log_objects(store.as_ref()).await[0].key.clone();
    store.delete(&key).await.expect("delete");
    let mut out = Vec::new();
    let err = suggest_to(store, MEMORY, &options(), &[], NOW, &mut out)
        .await
        .expect_err("a missing object");
    assert_eq!(
        err.to_string(),
        format!(
            "failed to read log segment {key}: the object is not in the store. A compaction or \
             retention can have removed it after this command listed it: run the command again"
        )
    );
    assert!(out.is_empty());
}

/// Objects that a compaction replaced, and objects of an hour that retention
/// expired, are in the store and not in the sample.
#[tokio::test]
async fn replaced_and_expired_objects_do_not_count() {
    let store = seeded(vec![
        Object::new(HOUR, 1, &[r#"{"a":1}"#]),
        Object::new(HOUR, 2, &[r#"{"a":1}"#, r#"{"b":1}"#]),
        Object::new(HOUR + 1, 3, &[r#"{"expired":1}"#]),
    ])
    .await;
    let report = json_of(store.clone(), &options()).await;
    assert_eq!(report["objects_in_window"], 3, "before");

    let tombstone = RetentionTombstone {
        format_version: 1,
        tenant_hash: tenant().0.to_vec(),
        signal: ravel_commit::signal::to_proto(Signal::Logs) as i32,
        shard: 0,
        ingest_hour_bucket: HOUR + 1,
        retired_at_ns: 0,
        retention_window_ns: 0,
        record_count_observed: 0,
    };
    store
        .put(
            &keys::retention_tombstone_key_for(&tombstone).expect("key"),
            record::encode_tombstone(&tombstone),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("put the tombstone");
    let compaction = compact_tenant(
        store.clone(),
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(1),
        None,
        None,
        false,
        Some(0),
        None,
        None,
        None,
        1,
        None,
        NOW,
        &ClaimOptions::fresh(),
        &ScratchOptions::default(),
    )
    .await
    .expect("compaction");
    assert_eq!(compaction.compacted, 1);

    let l0 = log_objects(store.as_ref()).await;
    assert_eq!(l0.len(), 3, "every replaced and expired object is stored");
    let report = json_of(store, &options()).await;
    assert_eq!(report["objects_in_window"], 1);
    assert_eq!(report["records_read"], 3);
    assert_eq!(records_by_path(&report), json!([[["a"], 2], [["b"], 1]]));
}

/// `declare` stores a name that ES|QL reads as something else, and says so.
#[tokio::test]
async fn declare_notes_a_name_that_esql_reserves() {
    for (name, noted) in [("message", true), ("@timestamp", true), ("messages", false)] {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let mut out = Vec::new();
        ravel_cli::body_path::declare_to(
            store.clone(),
            TENANT,
            DeclaredBodyPath {
                path: vec!["msg".to_string()],
                ty: DeclaredColumnType::Str,
                name: name.to_string(),
            },
            StorageLayoutWrite::ReadersRolledOut,
            1,
            &mut out,
        )
        .await
        .expect("declare");
        let out = String::from_utf8(out).expect("utf-8");
        assert_eq!(out.contains("ES|QL"), noted, "{name}: {out}");
        let stored = ravel_catalog::read_config_values(store.as_ref(), &tenant())
            .await
            .expect("read")
            .expect("present");
        assert_eq!(stored.body_paths().expect("valid")[0].name, name);
    }
}

/// The store flags of a run over `fake`, as the printed command repeats them.
fn store_flags(fake: &FakeGcs) -> Vec<String> {
    [
        "--store",
        "gcs",
        "--gcs-bucket",
        BUCKET,
        "--gcs-endpoint",
        fake.endpoint(),
        "--tenant-hash-unkeyed",
    ]
    .map(str::to_string)
    .into()
}

/// Runs `command` without a store variable of the caller's environment.
async fn output(mut command: Command) -> Output {
    for (var, _) in std::env::vars() {
        if var.starts_with("RAVEL_") {
            command.env_remove(var);
        }
    }
    command.env("RAVEL_GCS_TEST_SKIP_SIGNATURE", "1");
    tokio::task::spawn_blocking(move || command.output().expect("runs"))
        .await
        .expect("join")
}

fn stdout_of(output: Output) -> String {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).expect("utf-8")
}

/// The binary over a bucket, for a tenant whose name starts with a dash. The
/// path's two keys have a dot, both quotes, a newline, a non-ASCII letter and the
/// characters that hide or reorder text. Each output has it on one line, a shell
/// runs the printed command as it is, and the next run marks the path.
///
/// FLIP (`declare_command_for`): `--tenant {}`, which clap reads as a flag.
#[tokio::test(flavor = "multi_thread")]
async fn a_shell_runs_the_printed_command() {
    const DASHED: &str = "-acme corp";
    let fake = FakeGcs::start(BUCKET).await.expect("fake GCS");
    let key = format!("it's \"é\"\n{HIDDEN}");
    let body = json!({"a.b": {&key: "VALUE"}}).to_string();
    let path = json!(["a.b", key]);
    let memory = seeded_for(DASHED, vec![Object::new(HOUR, 1, &[&body])]).await;
    for meta in list_all(memory.as_ref(), "").await.expect("list") {
        let object = memory
            .get(&meta.key, ravel_object_store::GetRange::Full)
            .await
            .expect("get");
        fake.insert_object(&meta.key, object.data);
    }
    let tenant = format!("--tenant={DASHED}");
    let run = |args: &[&str]| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_ravel-cli"));
        command
            .args(store_flags(&fake))
            .arg("body-path")
            .args(args)
            .arg(&tenant);
        command
    };
    let window = [
        "suggest",
        "--start",
        "1970-01-05T04:00:00Z",
        "--end",
        "1970-01-05T05:00:00Z",
    ];
    let as_json = [&window[..], &["--json"]].concat();
    let report = stdout_of(output(run(&as_json)).await);
    assert!(!report.contains(is_hidden), "{report:?}");
    assert!(!report.contains("VALUE"), "{report}");
    let report: Value = serde_json::from_str(&report).expect("one JSON document");
    assert_eq!(report["paths"][0]["path"], path);

    let text = stdout_of(output(run(&window)).await);
    assert!(!text.contains(is_hidden), "{text:?}");
    let shown = format!(r#"["a.b","it's \"é\"\n{HIDDEN_SHOWN}"]"#);
    assert!(text.contains(&format!("\n  {shown} records=1 ")), "{text}");
    assert!(!text.contains("VALUE"), "{text}");
    let command = text.lines().last().expect("a command").trim();
    assert_eq!(report["declare_command"], command);
    assert!(
        command.contains(" body-path declare --tenant='-acme corp' "),
        "{command}"
    );
    assert!(command.ends_with("--type str --name body_a_b_it_s --readers-rolled-out"));

    let binary = std::path::Path::new(env!("CARGO_BIN_EXE_ravel-cli"));
    let mut shell = Command::new("/bin/sh");
    shell
        .args(["-c", command])
        .env("PATH", binary.parent().expect("a directory"));
    let declared = stdout_of(output(shell).await);
    let line = format!("  body_a_b_it_s:str {shown}");
    assert!(declared.lines().any(|l| l == line), "{declared}");
    let listed = stdout_of(output(run(&["list"])).await);
    assert!(listed.lines().any(|l| l == line), "{listed}");

    let report = stdout_of(output(run(&as_json)).await);
    let report: Value = serde_json::from_str(&report).expect("one JSON document");
    assert_eq!(
        report["paths"][0]["declared_as"],
        json!(["body_a_b_it_s:str"])
    );
    assert_eq!(report["declare_command"], Value::Null);
    assert_eq!(report["declare_command_requires"], Value::Null);
}

/// Characters that move the cursor, have no width or reorder text, and how every
/// output of the `body-path` group shows them.
const HIDDEN: &str = "\u{1b}\u{7f}\u{9b}\u{61c}\u{200b}\u{200c}\u{200d}\u{200e}\u{200f}\u{2028}\
                      \u{202a}\u{202e}\u{2066}\u{2069}\u{feff}";
const HIDDEN_SHOWN: &str =
    r"\u001b\u007f\u009b\u061c\u200b\u200c\u200d\u200e\u200f\u2028\u202a\u202e\u2066\u2069\ufeff";

fn is_hidden(c: char) -> bool {
    HIDDEN.contains(c)
}

/// A column name that a stored record has is shown with the escapes of a key, a
/// quote and a backslash too: by `declare`, `list`, `suggest` and `remove`.
#[tokio::test]
async fn a_stored_name_is_shown_with_its_hidden_characters_escaped() {
    let store = seeded(vec![Object::new(HOUR, 1, &[r#"{"a":1}"#])]).await;
    let name = format!("user\n\"\\{HIDDEN}");
    let shown = format!(r#"user\n\"\\{HIDDEN_SHOWN}"#);
    let mut out = Vec::new();
    ravel_cli::body_path::declare_to(
        store.clone(),
        TENANT,
        DeclaredBodyPath {
            path: vec!["a".to_string()],
            ty: DeclaredColumnType::I64,
            name: name.clone(),
        },
        StorageLayoutWrite::ReadersRolledOut,
        1,
        &mut out,
    )
    .await
    .expect("declare");
    ravel_cli::body_path::list_to(store.clone(), TENANT, &mut out)
        .await
        .expect("list");
    let text = SuggestOptions {
        json: false,
        ..options()
    };
    for opts in [text, options()] {
        out.extend(text_of(store.clone(), &opts).await.into_bytes());
    }
    ravel_cli::body_path::remove_to(store, TENANT, &name, 2, &mut out)
        .await
        .expect("remove");
    let out = String::from_utf8(out).expect("utf-8");
    assert!(!out.contains(is_hidden), "{out:?}");
    let line = format!(r#"  {shown}:i64 ["a"]"#);
    assert_eq!(out.lines().filter(|l| *l == line).count(), 2, "{out}");
    for part in [
        format!("[declared as {shown}:i64]"),
        format!(r#""{shown}:i64""#),
        format!("removed body path column {shown} from"),
    ] {
        assert!(out.contains(&part), "{part}\n{out}");
    }
}
