//! Stored alerts, exemplars, spans and logs for the tests of
//! `ravel_correlate_signals`, and readers of its answer. Included with
//! `#[path]` by `mcp_e2e.rs`, `mcp_audit.rs` and
//! `mcp_adversarial_isolation.rs`.

#![allow(dead_code, clippy::expect_used)]

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use ravel_alerting::AlertState;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_types::{Signal, TenantHash, TenantId};
use serde_json::{Value, json};

pub const SECOND_NS: i64 = 1_000_000_000;
pub const MINUTE_NS: i64 = 60 * SECOND_NS;
pub const HOUR_NS: i64 = 60 * MINUTE_NS;

pub const LATENCY_RULE: &str = "HighLatency";
pub const TRACE_NEW: [u8; 16] = [0x7e; 16];
pub const TRACE_OLD: [u8; 16] = [0x0d; 16];
pub const TRACE_OTHER: [u8; 16] = [0xcd; 16];

/// The series labels of the alerts and exemplars of service `checkout`.
pub const CHECKOUT: [(&str, &str); 2] = [("service.name", "checkout"), ("route", "/pay")];

/// Two rules of tenant `acme`: one PromQL rule that adds a `severity` label to
/// its series' labels, and one SQL rule, whose alert carries only the rule's
/// own labels.
pub const CORRELATE_RULES: &str = r#"{
  "rules": [
    {
      "tenant": "acme",
      "rule_id": "HighLatency",
      "promql": "latency_seconds > 1",
      "condition": {"type": "threshold", "op": "gt", "value": 1},
      "labels": {"severity": "page"}
    },
    {
      "tenant": "acme",
      "rule_id": "ErrorLogs",
      "sql": "SELECT body FROM logs WHERE severity_num >= 17",
      "condition": {"type": "non_empty_result"},
      "labels": {"severity": "page", "service": "checkout"}
    }
  ]
}"#;

pub type Rules = HashMap<TenantHash, Vec<ravel_alerting::Rule>>;

pub fn rules(json: &str) -> Arc<Rules> {
    Arc::new(ravel_server::alerting::parse_rules(json).expect("the rules parse"))
}

/// The start of the current hour, waiting out the hour's last seconds so a
/// test's calls all resolve inside one hour and list the same buckets.
pub async fn this_hour_ns() -> i64 {
    loop {
        let since_epoch = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("the clock is past the epoch");
        let now_ns = i64::try_from(since_epoch.as_nanos()).expect("the epoch fits an i64");
        let into = now_ns.rem_euclid(HOUR_NS);
        if into < HOUR_NS - 40 * SECOND_NS {
            return now_ns - into;
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
}

struct ObjectSpec {
    signal: Signal,
    shard: u32,
    writer_seq: u64,
    rows: u64,
    min_ts_ns: i64,
    max_ts_ns: i64,
    format_version: u32,
}

/// `(trace_id, span number, start_ts_ns, duration_ns, error)`. Span 1 is the
/// root; the others are its children.
pub type Span = ([u8; 16], u8, i64, i64, bool);

/// `(ts_ns, body, trace_id)`.
pub type Log<'a> = (i64, &'a str, Option<[u8; 16]>);

fn writer() -> uuid::Uuid {
    uuid::Uuid::from_u128(5_697)
}

/// Writes one tenant's data objects and their commit records, each in the
/// ingest hour of its earliest row.
pub struct Seeder<'a> {
    store: &'a dyn ObjectStoreBackend,
    tenant: TenantId,
    rules: Arc<Rules>,
    next_seq: AtomicU64,
}

impl<'a> Seeder<'a> {
    pub fn new(store: &'a dyn ObjectStoreBackend, tenant: &str, rules: Arc<Rules>) -> Seeder<'a> {
        Seeder {
            store,
            tenant: TenantId::new(tenant),
            rules,
            next_seq: AtomicU64::new(1),
        }
    }

    /// Number this seeder's objects from `writer_seq`, so that a second seeder
    /// of one tenant writes none of the first one's keys.
    pub fn starting_at(self, writer_seq: u64) -> Seeder<'a> {
        self.next_seq.store(writer_seq, Ordering::Relaxed);
        self
    }

    fn seq(&self) -> u64 {
        self.next_seq.fetch_add(1, Ordering::Relaxed)
    }

    /// Put one data object and its commit record, and return the data key.
    async fn put(&self, spec: ObjectSpec, bytes: bytes::Bytes) -> String {
        use ravel_commit::publish::RetryPolicy;
        use ravel_commit::record::NewCommitRecord;
        use ravel_commit::{keys, publish, record};

        let rec = record::build(NewCommitRecord {
            tenant_hash: self.tenant.hash(),
            signal: spec.signal,
            shard: spec.shard,
            writer_id: writer(),
            writer_epoch: 1,
            writer_seq: spec.writer_seq,
            object_size: bytes.len() as u64,
            content_hash: *blake3::hash(&bytes).as_bytes(),
            sample_count: spec.rows,
            series_count: 1,
            min_event_ts_ns: spec.min_ts_ns,
            max_event_ts_ns: spec.max_ts_ns,
            min_ingest_ts_ns: spec.min_ts_ns,
            max_ingest_ts_ns: spec.max_ts_ns,
            segment_format_version: spec.format_version,
            created_unix_ns: spec.min_ts_ns,
            ingest_hour_bucket: u32::try_from(spec.min_ts_ns / HOUR_NS).expect("an hour bucket"),
        })
        .expect("valid commit record");
        let key = keys::reconstruct_data_key(&rec).expect("data key");
        self.store
            .put(&key, bytes, PutOptions::default())
            .await
            .expect("put data object");
        publish::publish(self.store, &rec, &RetryPolicy::default())
            .await
            .expect("publish");
        key
    }

    /// Write one transition record per `(ts_ns, state)` of the alert `rule_id`
    /// raises for a series carrying `series_labels`, and return its id. The
    /// labels are merged the way the evaluator merges them.
    pub async fn alert(
        &self,
        rule_id: &str,
        series_labels: &[(&str, &str)],
        transitions: &[(i64, AlertState)],
    ) -> String {
        let rule = self.rules[&self.tenant.hash()]
            .iter()
            .find(|rule| rule.rule_id == rule_id)
            .expect("the rule is in the file");
        let mut labels = rule.labels.clone();
        labels.extend(
            series_labels
                .iter()
                .map(|(name, value)| ((*name).to_string(), (*value).to_string())),
        );
        let instance = ravel_alerting::AlertInstance::new(rule_id, labels);
        for (ts_ns, state) in transitions {
            let writer_seq = self.seq();
            let record = ravel_alerting::build_instance_transition_record(
                rule, &instance, *state, 0, *ts_ns,
            );
            let bytes = ravel_alerting::encode_record_object(
                &record,
                ravel_logseg::RlogConfig::default(),
                self.identity(ravel_server::alerting::ALERT_SHARD, writer_seq),
            )
            .expect("encode the transition");
            let spec = ObjectSpec {
                signal: Signal::Alerts,
                shard: ravel_server::alerting::ALERT_SHARD,
                writer_seq,
                rows: 1,
                min_ts_ns: *ts_ns,
                max_ts_ns: *ts_ns,
                format_version: u32::from(ravel_ingest::LOG_SEGMENT_FORMAT_VERSION),
            };
            self.put(spec, bytes::Bytes::from(bytes)).await;
        }
        hex_id(instance.alert_id.0)
    }

    fn identity(&self, shard: u32, writer_seq: u64) -> ravel_logseg::ObjectIdentity {
        ravel_logseg::ObjectIdentity {
            tenant_hash: self.tenant.hash().0,
            shard,
            writer_id: writer().into_bytes(),
            writer_epoch: 1,
            writer_seq,
        }
    }

    /// One metrics object: a `latency_seconds` series carrying `series_labels`
    /// with one sample and one exemplar per `(ts_ns, trace_id)`.
    /// Returns its key.
    pub async fn exemplars(
        &self,
        series_labels: &[(&str, &str)],
        exemplars: &[(i64, [u8; 16])],
    ) -> String {
        use ravel_segment::{
            ExemplarInput, IngestBounds, SegmentIdentity, SegmentWriter, SeriesInputV3,
            SeriesValues, ValueKind,
        };
        use ravel_types::{Label, LabelSet, Sample, SeriesId};

        let labels = std::iter::once(&("__name__", "latency_seconds"))
            .chain(series_labels)
            .map(|(name, value)| Label {
                name: (*name).to_string(),
                value: (*value).to_string(),
            })
            .collect();
        let labels = LabelSet::new(labels).expect("valid labels");
        let series_id = SeriesId::compute(&self.tenant, "latency_seconds", &labels).expect("id");
        let mut samples: Vec<Sample> = exemplars
            .iter()
            .map(|&(ts_ns, _)| Sample { ts_ns, value: 2.0 })
            .collect();
        samples.sort_by_key(|sample| sample.ts_ns);
        let (min_ts_ns, max_ts_ns) = (samples[0].ts_ns, samples[samples.len() - 1].ts_ns);
        let writer_seq = self.seq();
        let written = SegmentWriter::write_histograms_with_exemplars(
            vec![SeriesInputV3 {
                series_id,
                labels,
                value_kind: ValueKind::Scalar,
                values: SeriesValues::Scalar(samples),
            }],
            SegmentIdentity {
                tenant_hash: self.tenant.hash().0,
                shard: 0,
                writer_id: writer().to_string(),
                writer_epoch: 1,
                writer_seq,
            },
            IngestBounds {
                min_ingest_ts_ns: min_ts_ns,
                max_ingest_ts_ns: max_ts_ns,
            },
            exemplars
                .iter()
                .map(|&(ts_ns, trace_id)| ExemplarInput {
                    series_id,
                    ts_ns,
                    value: 2.0,
                    trace_id,
                    span_id: [0x01; 8],
                    attrs: Vec::new(),
                })
                .collect(),
        )
        .expect("write the segment");
        let spec = ObjectSpec {
            signal: Signal::Metrics,
            shard: 0,
            writer_seq,
            rows: written.summary.sample_count,
            min_ts_ns,
            max_ts_ns,
            format_version: 6,
        };
        self.put(spec, written.bytes).await
    }

    /// One RSPAN object of `service`, its spans named `<prefix>-<number>`.
    pub async fn spans(&self, service: &str, prefix: &str, spans: &[Span]) {
        let writer_seq = self.seq();
        let mut writer = ravel_rspan::RspanWriter::new(
            ravel_rspan::RspanConfig::default(),
            ravel_rspan::ObjectIdentity {
                tenant_hash: self.tenant.hash().0,
                shard: 0,
                writer_id: writer().into_bytes(),
                writer_epoch: 1,
                writer_seq,
            },
        );
        for &(trace_id, number, start_ts_ns, duration_ns, error) in spans {
            writer.push(ravel_rspan::SpanRecord {
                trace_id,
                span_id: [number; 8],
                parent_span_id: (number > 1).then_some([1; 8]),
                name: format!("{prefix}-{number}"),
                start_ts_ns,
                end_ts_ns: start_ts_ns + duration_ns,
                status_code: if error {
                    ravel_rspan::StatusCode::Error
                } else {
                    ravel_rspan::StatusCode::Ok
                },
                status_message: None,
                attrs: vec![("service.name".to_string(), service.to_string())],
            });
        }
        let bytes = writer.finish().expect("finish the rspan object");
        let spec = ObjectSpec {
            signal: Signal::Spans,
            shard: 0,
            writer_seq,
            rows: spans.len() as u64,
            min_ts_ns: spans.iter().map(|span| span.2).min().expect("a span"),
            max_ts_ns: spans
                .iter()
                .map(|span| span.2 + span.3)
                .max()
                .expect("a span"),
            format_version: u32::from(ravel_ingest::SPAN_SEGMENT_FORMAT_VERSION),
        };
        self.put(spec, bytes::Bytes::from(bytes)).await;
    }

    /// One RLOG object of `service`, with the `trace_id` key index ingest
    /// writes for a tenant that has `index_trace_id` on. Returns its key.
    pub async fn logs(&self, service: &str, logs: &[Log<'_>]) -> String {
        use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};

        let resource = vec![(
            "service.name".to_string(),
            AttrValue::Str(service.to_string()),
        )];
        let writer_seq = self.seq();
        let mut writer = RlogWriter::new(RlogConfig::default(), self.identity(0, writer_seq))
            .with_key_index_fields(vec![(
                "trace_id".to_string(),
                ravel_logseg::key_index::KeyType::Id16,
            )]);
        for &(ts_ns, body, trace_id) in logs {
            writer
                .push(LogRecord {
                    stream_id: ravel_types::logstream::log_stream_id(
                        &resource,
                        "scope",
                        "1.0",
                        &[],
                    ),
                    stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
                    ts_ns,
                    observed_ts_ns: ts_ns,
                    severity_num: 9,
                    severity_text: "INFO".into(),
                    body: body.into(),
                    trace_id,
                    span_id: None,
                    flags: 0,
                    attrs: Vec::new(),
                })
                .expect("push a log record");
        }
        let bytes = writer.finish().expect("finish the rlog object");
        let spec = ObjectSpec {
            signal: Signal::Logs,
            shard: 0,
            writer_seq,
            rows: logs.len() as u64,
            min_ts_ns: logs.iter().map(|log| log.0).min().expect("a log"),
            max_ts_ns: logs.iter().map(|log| log.0).max().expect("a log"),
            format_version: u32::from(ravel_ingest::LOG_SEGMENT_FORMAT_VERSION),
        };
        self.put(spec, bytes::Bytes::from(bytes)).await
    }

    pub async fn turn_on_index_trace_id(&self) {
        let mut config =
            ravel_catalog::TenantConfig::new(ravel_catalog::TenantLifecycleState::Active);
        config
            .set_index_trace_id(true, ravel_catalog::StorageLayoutWrite::ReadersRolledOut)
            .expect("the writer opted in");
        ravel_catalog::set_tenant_config(self.store, &self.tenant.hash(), &config, 1)
            .await
            .expect("tenant config written");
    }
}

/// Folds `tenant`'s `signal` at `now_ns` into one part, with key-index leaves,
/// and asserts that the fold holds `objects` objects.
pub async fn fold(
    store: Arc<dyn ObjectStoreBackend>,
    tenant: &str,
    signal: Signal,
    now_ns: i64,
    objects: u64,
) {
    let catalog = ravel_catalog::Catalog::new(
        store,
        ravel_catalog::CatalogConfig {
            build_key_index_leaves: true,
            ..ravel_catalog::CatalogConfig::default()
        },
    )
    .expect("catalog");
    let report = catalog
        .fold(
            &TenantId::new(tenant).hash(),
            signal,
            writer(),
            now_ns,
            &[],
            None,
        )
        .await
        .expect("fold");
    assert_eq!(report.entry_count, objects, "{report:?}");
}

/// Forwards to a store and keeps the keys its GETs named.
pub struct RecordingStore {
    inner: Arc<dyn ObjectStoreBackend>,
    read: Mutex<HashSet<String>>,
}

impl RecordingStore {
    pub fn over(inner: Arc<dyn ObjectStoreBackend>) -> Arc<RecordingStore> {
        Arc::new(RecordingStore {
            inner,
            read: Mutex::new(HashSet::new()),
        })
    }

    /// The indices of the `keys` read so far, in order.
    pub fn read_of(&self, keys: &[String]) -> Vec<usize> {
        let read = self.read.lock().expect("read log");
        (0..keys.len())
            .filter(|&index| read.contains(&keys[index]))
            .collect()
    }
}

#[async_trait::async_trait]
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
        self.read.lock().expect("read log").insert(key.to_string());
        self.inner.get(key, range).await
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
        self.inner.capabilities()
    }
}

/// The `value` cells of the rows of `phase` and `kind`.
pub fn correlated<'a>(answer: &'a Value, phase: &str, kind: &str) -> Vec<&'a Value> {
    answer["data"]["rows"]
        .as_array()
        .expect("rows")
        .iter()
        .filter(|row| row[0] == phase && row[1] == kind)
        .map(|row| &row[2])
        .collect()
}

pub fn phase<'a>(answer: &'a Value, name: &str) -> &'a Value {
    let rows = correlated(answer, name, "phase");
    assert_eq!(rows.len(), 1, "one {name} phase row in {answer}");
    rows[0]
}

pub fn phase_says(answer: &Value, name: &str, says: &str) {
    let reasons = phase(answer, name)["reasons"].to_string();
    assert!(reasons.contains(says), "{name}: {says:?} not in {reasons}");
}

/// The store requests of the four phases, in order.
pub fn phase_requests(answer: &Value) -> [u64; 4] {
    ["resolve", "exemplars", "traces", "logs"].map(|name| {
        phase(answer, name)["store_requests"]
            .as_u64()
            .expect("a count")
    })
}

pub fn log_bodies(answer: &Value) -> Vec<&str> {
    correlated(answer, "logs", "log")
        .iter()
        .map(|log| log["body"].as_str().expect("a body"))
        .collect()
}

pub fn span_names(answer: &Value) -> Vec<&str> {
    correlated(answer, "traces", "span")
        .iter()
        .map(|span| span["name"].as_str().expect("a name"))
        .collect()
}

pub fn hex_id(id: [u8; 16]) -> String {
    id.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub fn range_ns(start_ns: i64, end_ns: i64) -> Value {
    json!({"start_ns": start_ns.to_string(), "end_ns": end_ns.to_string()})
}
