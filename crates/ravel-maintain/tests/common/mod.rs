//! Shared test fixtures for the compactor's integration tests.
//!
//! Seeds a `MemoryStore` (or a `FaultStore` wrapping one) with L0 RSEG v6
//! objects and their commit records, exactly as a post-#179 ingest tier
//! would, then reads compaction output back down to samples for equivalence
//! checks.
//!
//! Bootstrapping note: sample encoding goes through the production
//! raw-samples adapter (`SegmentWriter::write`, #179), and the framed
//! pages are then sliced into single-run v5 inputs so each seeded
//! object carries this fixture's explicit per-run provenance.
#![allow(clippy::expect_used, clippy::unwrap_used, dead_code)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use bytes::Bytes;
use ravel_catalog::compat::{
    COMPAT_FORMAT_VERSION, CompatClock, CompatKeys, CompatView, FAMILY_COMPACTION_RECORD,
    FAMILY_RLOG, FAMILY_RSEG, activate_family, create_compat,
};
use ravel_catalog::{AbsentPolicy, validate_or_adopt};
use ravel_commit::keys;
use ravel_commit::record::{self, NewCommitRecord};
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_segment::{
    CompactionMetaV4, ReaderLimits, RunInputV4, RunValuePageV4, SegmentIdentity, SegmentWriter,
    SeriesEntryV4, SeriesInput, SeriesInputV4, VERSION_V7, ValueKind, decode_catalog_v5,
    decode_run_pages_soa, open_from_full, plan_ranges_v4,
};
use ravel_types::{Label, LabelSet, Sample, SeriesId, Signal, TenantHash, TenantId};
use uuid::Uuid;

use ravel_maintain::{Bucket, CompactorConfig, MaintainCompatPolicy};
use ravel_proto::sys::v1 as sysproto;

/// Now, on the clock of a store [`activate_rseg`] set up.
const COMPAT_NOW_NS: i64 = 1_800_000_000_000_000_000;

#[derive(Debug)]
struct StillClock(AtomicI64);

impl CompatClock for StillClock {
    fn now_unix_ns(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

fn compat_keys() -> CompatKeys {
    CompatKeys::from_file_keys(&[[7; 32]]).expect("one key")
}

/// Create `sys/compat` at RSEG 7 and compaction record 1, provision the
/// tenant's metrics shards, then activate RSEG one step at a time up to
/// `rseg` and the compaction record at 2 (the re-encode writes no other).
pub async fn activate_rseg(store: &dyn ObjectStoreBackend, rseg: u16) {
    activate_versions(store, Signal::Metrics, FAMILY_RSEG, VERSION_V7, rseg).await;
}

/// [`activate_rseg`] for the tenant's logs shards and RLOG, from version 5.
pub async fn activate_rlog(store: &dyn ObjectStoreBackend, rlog: u16) {
    let baseline = ravel_logseg::WriteVersion::CURRENT.number();
    activate_versions(store, Signal::Logs, FAMILY_RLOG, baseline, rlog).await;
}

/// Activate RLOG `version` in a `sys/compat` [`activate_rlog`] made.
pub async fn activate_rlog_to(store: &dyn ObjectStoreBackend, version: u32) {
    activate_family(
        store,
        &compat_keys(),
        FAMILY_RLOG,
        version,
        "test",
        COMPAT_NOW_NS,
    )
    .await
    .expect("activate");
}

async fn activate_versions(
    store: &dyn ObjectStoreBackend,
    signal: Signal,
    segment_family: &str,
    baseline: u16,
    active: u16,
) {
    let family = |name: &str, version: u32| sysproto::CompatFamily {
        family: name.to_string(),
        active_write_version: version,
        ..Default::default()
    };
    create_compat(
        store,
        &compat_keys(),
        sysproto::CompatRecord {
            format_version: COMPAT_FORMAT_VERSION,
            baseline_release_major: 0,
            baseline_release_minor: 34,
            families: vec![
                family(segment_family, u32::from(baseline)),
                family(FAMILY_COMPACTION_RECORD, 1),
            ],
            max_publish_lifetime_ns: NS_PER_HOUR,
            ..Default::default()
        },
    )
    .await
    .expect("create sys/compat");
    validate_or_adopt(
        store,
        &tenant_hash(),
        signal,
        SHARD + 1,
        1,
        AbsentPolicy::CreateFromConfig,
    )
    .await
    .expect("provision");
    let mut steps: Vec<(&str, u32)> = (baseline + 1..=active)
        .map(|v| (segment_family, u32::from(v)))
        .collect();
    steps.push((FAMILY_COMPACTION_RECORD, 2));
    for (name, version) in steps {
        activate_family(store, &compat_keys(), name, version, "test", COMPAT_NOW_NS)
            .await
            .expect("activate");
    }
}

/// A config whose write versions come from the `sys/compat` in `store`, read
/// through a real [`CompatView`] with this build's own family table.
pub async fn compat_config(store: Arc<dyn ObjectStoreBackend>) -> CompactorConfig {
    let clock = Arc::new(StillClock(AtomicI64::new(COMPAT_NOW_NS)));
    let view = CompatView::new(store, compat_keys(), clock.clone());
    view.refresh().await.expect("refresh the view");
    CompactorConfig {
        compat_policy: Some(MaintainCompatPolicy::new(view, clock)),
        reencode_writer_enabled: true,
        ..CompactorConfig::default()
    }
}

const LABEL_DICT: u32 = 1;
const TS_PAGES: u32 = 3;
const VAL_PAGES: u32 = 4;
const SERIES_IDS: u32 = 5;
const SERIES_META: u32 = 6;

pub const NS_PER_HOUR: i64 = 3_600_000_000_000;
pub const TENANT: &str = "acme";
pub const SHARD: u32 = 7;
pub const HOUR: u32 = 495_000;

pub fn tenant_hash() -> TenantHash {
    TenantId::new(TENANT).hash()
}

pub fn bucket() -> Bucket {
    bucket_at(HOUR)
}

pub fn bucket_at(hour: u32) -> Bucket {
    Bucket::new(tenant_hash(), Signal::Metrics, SHARD, hour)
}

/// A time comfortably past the seal margin for [`HOUR`] with default config
/// (bucket end + 1h flush + 5m skew), so `is_sealed` is true.
pub fn sealed_now_ns() -> i64 {
    (i64::from(HOUR) + 1) * NS_PER_HOUR + 2 * NS_PER_HOUR
}

pub fn labels(pairs: &[(&str, &str)]) -> LabelSet {
    LabelSet::new(
        pairs
            .iter()
            .map(|(n, v)| Label {
                name: (*n).to_string(),
                value: (*v).to_string(),
            })
            .collect(),
    )
    .expect("valid labels")
}

pub fn series_id(name: &str, pairs: &[(&str, &str)]) -> SeriesId {
    SeriesId::compute(&TenantId::new(TENANT), name, &labels(pairs)).expect("series id")
}

/// One raw series: id, its labels (including `__name__`), and samples.
pub type RawSeries = (SeriesId, LabelSet, Vec<Sample>);

pub fn raw_series(name: &str, pairs: &[(&str, &str)], samples: &[(i64, f64)]) -> RawSeries {
    let mut lp: Vec<(&str, &str)> = vec![("__name__", name)];
    lp.extend_from_slice(pairs);
    let ls = labels(&lp);
    let id = SeriesId::compute(&TenantId::new(TENANT), name, &ls).expect("id");
    let samples = samples
        .iter()
        .map(|(ts, v)| Sample {
            ts_ns: *ts,
            value: *v,
        })
        .collect();
    (id, ls, samples)
}

/// One L0 flush's identity and payload.
pub struct InputSpec {
    pub writer_id: Uuid,
    pub epoch: u64,
    pub seq: u64,
    pub hour: u32,
    pub created_unix_ns: i64,
    pub series: Vec<RawSeries>,
}

impl InputSpec {
    pub fn new(writer_id: Uuid, epoch: u64, seq: u64, series: Vec<RawSeries>) -> Self {
        Self::new_at(HOUR, writer_id, epoch, seq, series)
    }

    pub fn new_at(
        hour: u32,
        writer_id: Uuid,
        epoch: u64,
        seq: u64,
        series: Vec<RawSeries>,
    ) -> Self {
        // created within the bucket hour so the commit record validates
        // (ingest_hour_bucket <= created's hour).
        let created_unix_ns = i64::from(hour) * NS_PER_HOUR + (seq as i64) * 1_000_000;
        InputSpec {
            writer_id,
            epoch,
            seq,
            hour,
            created_unix_ns,
            series,
        }
    }
}

/// Encode a raw batch into a single-run RSEG v5 L0 object (bootstrap note
/// above). Every run's provenance is set to `provenance`, matching the commit
/// record; the compactor overrides run provenance from the commit record
/// anyway.
pub fn build_v5_l0(
    raw: &[RawSeries],
    hour: u32,
    provenance: (i64, u64, u64),
) -> ravel_segment::WrittenSegment {
    build_v5_l0_on(raw, SHARD, hour, provenance)
}

/// [`build_v5_l0`] for `shard` instead of [`SHARD`].
pub fn build_v5_l0_on(
    raw: &[RawSeries],
    shard: u32,
    hour: u32,
    provenance: (i64, u64, u64),
) -> ravel_segment::WrittenSegment {
    let identity = SegmentIdentity {
        tenant_hash: tenant_hash().0,
        shard,
        writer_id: Uuid::nil().to_string(),
        writer_epoch: provenance.1,
        writer_seq: provenance.2,
    };
    let bounds = ravel_segment::IngestBounds {
        min_ingest_ts_ns: provenance.0,
        max_ingest_ts_ns: provenance.0,
    };
    // Bootstrap: encode through the production raw adapter (one run per
    // series, v5), then slice the framed pages so this fixture keeps
    // explicit control of per-run provenance.
    let raw_series: Vec<SeriesInput> = raw
        .iter()
        .map(|(id, ls, samples)| SeriesInput {
            series_id: *id,
            labels: ls.clone(),
            samples: samples.clone(),
        })
        .collect();
    let l0 = SegmentWriter::write(
        raw_series,
        SegmentIdentity {
            tenant_hash: tenant_hash().0,
            shard,
            writer_id: Uuid::nil().to_string(),
            writer_epoch: provenance.1,
            writer_seq: provenance.2,
        },
        ravel_segment::IngestBounds {
            min_ingest_ts_ns: provenance.0,
            max_ingest_ts_ns: provenance.0,
        },
    )
    .expect("write bootstrap segment");
    let obj = l0.bytes.as_ref();
    let limits = ReaderLimits::default();
    let loc = open_from_full(obj, limits).expect("open segment");
    let footer = &loc.footer;
    let entries = decode_catalog_v5(footer, loc.version, obj, limits).expect("decode catalog");
    let ts_sec = footer.sections.iter().find(|s| s.kind == TS_PAGES).unwrap();
    let val_sec = footer
        .sections
        .iter()
        .find(|s| s.kind == VAL_PAGES)
        .unwrap();
    let inputs: Vec<SeriesInputV4> = entries
        .iter()
        .map(|e| {
            // The raw adapter frames exactly one run per series.
            let run = &e.runs[0];
            let (o, l) = run.ts_page;
            let a = (ts_sec.offset + o) as usize;
            let ts_page = obj[a..a + l as usize].to_vec();
            let (o, l) = run.val_page;
            let a = (val_sec.offset + o) as usize;
            let val_page = obj[a..a + l as usize].to_vec();
            SeriesInputV4 {
                series_id: e.entry.series_id,
                labels: e.entry.labels.clone(),
                value_kind: ravel_segment::ValueKind::Scalar,
                runs: vec![RunInputV4 {
                    created_unix_ns: provenance.0,
                    writer_epoch: provenance.1,
                    writer_seq: provenance.2,
                    min_ts_ns: run.min_ts_ns,
                    max_ts_ns: run.max_ts_ns,
                    sample_count: run.sample_count,
                    ts_page,
                    value_page: RunValuePageV4::Scalar(val_page),
                }],
            }
        })
        .collect();
    let meta = CompactionMetaV4 {
        ingest_hour_bucket: hour,
        input_set_hash: [0u8; 32],
        part_index: 0,
        level: 0,
    };
    SegmentWriter::write_v5(inputs, identity, bounds, meta).expect("write v5 l0")
}

/// Seed one L0 input (data object + commit record) into `store`. Returns the
/// commit key.
pub async fn seed_input(store: &dyn ObjectStoreBackend, spec: &InputSpec) -> String {
    seed_input_on(store, SHARD, spec).await
}

/// [`seed_input`] on `shard` instead of [`SHARD`].
pub async fn seed_input_on(store: &dyn ObjectStoreBackend, shard: u32, spec: &InputSpec) -> String {
    let th = tenant_hash();
    let written = build_v5_l0_on(
        &spec.series,
        shard,
        spec.hour,
        (spec.created_unix_ns, spec.epoch, spec.seq),
    );
    let content_hash = written.summary.blake3;
    let data_key = keys::data_key(
        &th,
        Signal::Metrics,
        shard,
        spec.writer_id,
        spec.epoch,
        spec.seq,
        &content_hash,
    )
    .expect("data key");
    store
        .put(&data_key, written.bytes.clone(), PutOptions::default())
        .await
        .expect("put data object");

    let rec = record::build(NewCommitRecord {
        tenant_hash: th,
        signal: Signal::Metrics,
        shard,
        writer_id: spec.writer_id,
        writer_epoch: spec.epoch,
        writer_seq: spec.seq,
        object_size: written.bytes.len() as u64,
        content_hash,
        sample_count: written.summary.sample_count,
        series_count: written.summary.series_count,
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        min_ingest_ts_ns: spec.created_unix_ns,
        max_ingest_ts_ns: spec.created_unix_ns,
        segment_format_version: u32::from(VERSION_V7),
        created_unix_ns: spec.created_unix_ns,
        ingest_hour_bucket: spec.hour,
    })
    .expect("build commit record");
    let commit_key = keys::commit_key_for_record(&rec).expect("commit key");
    store
        .put(&commit_key, record::encode(&rec), PutOptions::default())
        .await
        .expect("put commit record");
    commit_key
}

/// Decode every scalar sample of every series in an RSEG v6 object, keyed by
/// series id, samples concatenated across runs in catalog order.
pub fn read_scalar_samples(obj: &[u8]) -> BTreeMap<[u8; 16], Vec<(i64, u64)>> {
    let limits = ReaderLimits::default();
    let loc = open_from_full(obj, limits).expect("open segment");
    let footer = &loc.footer;
    let entries = decode_catalog_v5(footer, loc.version, obj, limits).expect("decode catalog");
    let refs: Vec<&SeriesEntryV4> = entries.iter().collect();
    let planned = plan_ranges_v4(footer, &refs).expect("plan ranges");

    let mut out: BTreeMap<[u8; 16], Vec<(i64, u64)>> = BTreeMap::new();
    let mut scratch = Vec::new();
    let mut idx = 0usize;
    for entry in &entries {
        assert_eq!(entry.entry.value_kind, ValueKind::Scalar);
        let samples = out.entry(entry.entry.series_id.0).or_default();
        for run in &entry.runs {
            let pr = &planned[idx];
            idx += 1;
            let ts = slice(obj, pr.ts_range);
            let val = slice(obj, pr.val_range);
            let mut timestamps = Vec::new();
            let mut values = Vec::new();
            decode_run_pages_soa(
                &entry.entry.series_id,
                run,
                ts,
                val,
                limits,
                &mut scratch,
                &mut timestamps,
                &mut values,
            )
            .expect("decode run pages");
            for (t, v) in timestamps.iter().zip(values.iter()) {
                // Bit pattern so -0.0 and NaN payloads are significant.
                samples.push((*t, v.to_bits()));
            }
        }
    }
    out
}

/// The union of every input spec's samples, keyed by series id, sorted by
/// timestamp (the compaction-invariant view: query dedup happens downstream).
pub fn expected_samples(specs: &[InputSpec]) -> BTreeMap<[u8; 16], Vec<(i64, u64)>> {
    let mut out: BTreeMap<[u8; 16], Vec<(i64, u64)>> = BTreeMap::new();
    for spec in specs {
        for (id, _ls, samples) in &spec.series {
            let e = out.entry(id.0).or_default();
            for s in samples {
                e.push((s.ts_ns, s.value.to_bits()));
            }
        }
    }
    for v in out.values_mut() {
        v.sort();
    }
    out
}

fn section_bytes<'a>(bytes: &'a [u8], footer: &ravel_segment::Footer, kind: u32) -> &'a [u8] {
    let s = footer
        .sections
        .iter()
        .find(|s| s.kind == kind)
        .expect("section present");
    &bytes[s.offset as usize..(s.offset + s.len) as usize]
}

fn slice(bytes: &[u8], range: (u64, u64)) -> &[u8] {
    &bytes[range.0 as usize..(range.0 + range.1) as usize]
}

// --- RLOG (logs) fixtures --------------------------------------------------
//
// The sweeper is signal-generic, so its crash-matrix suite runs once over an
// RSEG (metrics) fixture and once over an RLOG (logs) fixture. These helpers
// seed real, compactable L0 `.rlog` objects exactly as the ingest log shard
// would, so `compact_bucket` produces a genuine compaction record and L1
// parts for the logs bucket (mirroring `rlog.rs`'s own test seeding).

/// The logs bucket for the shared `SHARD`/`HOUR` (Signal::Logs).
pub fn logs_bucket() -> Bucket {
    Bucket::new(tenant_hash(), Signal::Logs, SHARD, HOUR)
}

/// Synthetic log stream `n`: its id and canonical resource+scope blob, the id
/// being the true hash of the blob (real stream identity, never a placeholder).
pub fn log_stream_ident(n: u32) -> (ravel_types::logstream::LogStreamId, Vec<u8>) {
    use ravel_types::logstream::{AttrValue, log_stream_id};
    let res = vec![(
        "service.name".to_string(),
        AttrValue::Str(format!("svc{n}")),
    )];
    let id = log_stream_id(&res, "scope", "1", &[]);
    let blob = ravel_logseg::stream_attrs_bytes(&res, "scope", "1", &[]);
    (id, blob)
}

pub fn log_record(stream_n: u32, ts: i64, body: &str) -> ravel_logseg::LogRecord {
    let (stream_id, stream_attrs) = log_stream_ident(stream_n);
    ravel_logseg::LogRecord {
        stream_id,
        stream_attrs,
        ts_ns: ts,
        observed_ts_ns: ts,
        severity_num: 9,
        severity_text: "INFO".into(),
        body: body.into(),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: Vec::new(),
    }
}

/// Seed one L0 `.rlog` input (data object + commit record) for the logs
/// bucket, exactly as the ingest log shard would. Returns the commit key.
pub async fn seed_rlog_input(
    store: &dyn ObjectStoreBackend,
    writer_id: Uuid,
    epoch: u64,
    seq: u64,
    records: &[ravel_logseg::LogRecord],
) -> String {
    seed_rlog_input_with(store, writer_id, epoch, seq, records, false).await
}

/// [`seed_rlog_input`], but the writer stores a `stream_attrs` blob the reader
/// cannot decode instead of refusing it: the shape of an L0 object written
/// before the writer validated its blobs (issue #2548).
pub async fn seed_rlog_input_unchecked(
    store: &dyn ObjectStoreBackend,
    writer_id: Uuid,
    epoch: u64,
    seq: u64,
    records: &[ravel_logseg::LogRecord],
) -> String {
    seed_rlog_input_with(store, writer_id, epoch, seq, records, true).await
}

async fn seed_rlog_input_with(
    store: &dyn ObjectStoreBackend,
    writer_id: Uuid,
    epoch: u64,
    seq: u64,
    records: &[ravel_logseg::LogRecord],
    unchecked_stream_attrs: bool,
) -> String {
    seed_rlog_input_at_hour(
        store,
        writer_id,
        epoch,
        seq,
        HOUR,
        records,
        unchecked_stream_attrs,
        u32::from(ravel_logseg::footer::VERSION),
    )
    .await
}

/// [`seed_rlog_input`] or [`seed_rlog_input_unchecked`] into ingest hour
/// `hour` of the logs shard instead of [`HOUR`], with a commit record claiming
/// `segment_format_version` (a migration test claims one below the target the
/// bytes already meet). Returns the commit key.
#[allow(clippy::too_many_arguments)]
pub async fn seed_rlog_input_at_hour(
    store: &dyn ObjectStoreBackend,
    writer_id: Uuid,
    epoch: u64,
    seq: u64,
    hour: u32,
    records: &[ravel_logseg::LogRecord],
    unchecked_stream_attrs: bool,
    segment_format_version: u32,
) -> String {
    seed_rlog_input_from(
        store,
        writer_id,
        epoch,
        seq,
        hour,
        records,
        segment_format_version,
        |w| {
            if unchecked_stream_attrs {
                w.with_unchecked_stream_attrs()
            } else {
                w
            }
        },
    )
    .await
}

/// [`seed_rlog_input_at_hour`] with the object's writer passed through
/// `configure` before it takes the records.
#[allow(clippy::too_many_arguments)]
pub async fn seed_rlog_input_from(
    store: &dyn ObjectStoreBackend,
    writer_id: Uuid,
    epoch: u64,
    seq: u64,
    hour: u32,
    records: &[ravel_logseg::LogRecord],
    segment_format_version: u32,
    configure: impl FnOnce(ravel_logseg::RlogWriter) -> ravel_logseg::RlogWriter,
) -> String {
    use ravel_logseg::writer::ObjectIdentity;
    use ravel_logseg::{RlogConfig, RlogWriter};
    let th = tenant_hash();
    let identity = ObjectIdentity {
        tenant_hash: th.0,
        shard: SHARD,
        writer_id: writer_id.into_bytes(),
        writer_epoch: epoch,
        writer_seq: seq,
    };
    let mut w = configure(RlogWriter::new(RlogConfig::default(), identity));
    for r in records {
        w.push(r.clone()).expect("push log record");
    }
    let bytes = Bytes::from(w.finish().expect("finish rlog L0"));
    let content_hash: [u8; 32] = *blake3::hash(&bytes).as_bytes();
    let data_key = keys::data_key(
        &th,
        Signal::Logs,
        SHARD,
        writer_id,
        epoch,
        seq,
        &content_hash,
    )
    .expect("data key");
    store
        .put(&data_key, bytes.clone(), PutOptions::default())
        .await
        .expect("put rlog data");

    let mut min_ts = i64::MAX;
    let mut max_ts = i64::MIN;
    let mut streams = std::collections::BTreeSet::new();
    for r in records {
        min_ts = min_ts.min(r.ts_ns);
        max_ts = max_ts.max(r.ts_ns);
        streams.insert(r.stream_id);
    }
    let created = i64::from(hour) * NS_PER_HOUR + (seq as i64) * 1_000_000;
    let rec = record::build(NewCommitRecord {
        tenant_hash: th,
        signal: Signal::Logs,
        shard: SHARD,
        writer_id,
        writer_epoch: epoch,
        writer_seq: seq,
        object_size: bytes.len() as u64,
        content_hash,
        sample_count: records.len() as u64,
        series_count: streams.len() as u64,
        min_event_ts_ns: min_ts,
        max_event_ts_ns: max_ts,
        min_ingest_ts_ns: created,
        max_ingest_ts_ns: created,
        // `seed_rlog_input_with` passes the RLOG version the object above was
        // actually written at, read from the format crate's single-sourced
        // constant. A literal there goes stale on every trailer bump (v2 -> v3,
        // ADR-0095) and makes the seeded input claim a version its bytes are
        // not.
        segment_format_version,
        created_unix_ns: created,
        ingest_hour_bucket: hour,
    })
    .expect("build logs commit record");
    let commit_key = keys::commit_key_for_record(&rec).expect("commit key");
    store
        .put(&commit_key, record::encode(&rec), PutOptions::default())
        .await
        .expect("put logs commit record");
    commit_key
}

/// Seed two compactable L0 `.rlog` inputs into the logs bucket, the RLOG
/// analogue of [`seed`]/[`two_inputs`] for metrics. Returns the logs bucket.
pub async fn seed_rlog_two_inputs(store: &dyn ObjectStoreBackend) -> Bucket {
    seed_rlog_input(
        store,
        Uuid::from_u128(1),
        10,
        1,
        &[log_record(0, 10, "alpha"), log_record(1, 20, "bravo")],
    )
    .await;
    seed_rlog_input(
        store,
        Uuid::from_u128(2),
        10,
        2,
        &[log_record(0, 15, "charlie"), log_record(2, 5, "delta")],
    )
    .await;
    logs_bucket()
}

/// Seed `inputs` L0 `.rlog` inputs of one shape into ingest hour `hour`, each
/// one record on each of the same 200 streams, so every catalog load decodes
/// the same directories. Returns the bucket.
pub async fn seed_rlog_like_inputs(
    store: &dyn ObjectStoreBackend,
    hour: u32,
    inputs: u64,
) -> Bucket {
    for i in 0..inputs {
        let records: Vec<_> = (0..200u32)
            .map(|s| log_record(s, 1_000 + i as i64, "line"))
            .collect();
        seed_rlog_input_at_hour(
            store,
            Uuid::from_u128(1 + u128::from(i)),
            10,
            i + 1,
            hour,
            &records,
            false,
            u32::from(ravel_logseg::footer::VERSION),
        )
        .await;
    }
    Bucket::new(tenant_hash(), Signal::Logs, SHARD, hour)
}

/// A per-input floor for the decode time of a [`seed_rlog_like_inputs`]
/// bucket's catalog loads, in nanoseconds: half the fastest of five timed
/// loads of each input, taken from outside the load with no ledger installed.
/// On a `MemoryStore` a load is decode plus copying its byte ranges out of
/// memory, the inputs share one shape, and half leaves room for that copying.
pub async fn rlog_catalog_decode_floor_ns(store: &dyn ObjectStoreBackend, bucket: &Bucket) -> u64 {
    use ravel_maintain::{CompactorConfig, RlogCodec, SegmentCodec, read};
    let config = CompactorConfig::default();
    let listing = read::list_bucket(store, bucket).await.expect("list");
    let inputs = read::load_inputs(store, bucket, &listing.commit_keys, 1)
        .await
        .expect("inputs");
    let mut fastest = u64::MAX;
    for _ in 0..5 {
        for input in &inputs {
            let started = std::time::Instant::now();
            let catalog = RlogCodec::load_input_catalog(store, &config, input)
                .await
                .expect("load catalog");
            fastest = fastest.min(started.elapsed().as_nanos() as u64);
            drop(catalog);
        }
    }
    (fastest / 2).max(1)
}

// --- RSPAN (spans) fixtures ------------------------------------------------
//
// The sweeper is signal-generic, so its crash-matrix suite runs once over an
// RSEG (metrics) fixture, once over an RLOG (logs) fixture, and once over an
// RSPAN (spans) fixture. These helpers seed real, compactable L0 `.rspan`
// objects exactly as a span ingest shard would, so `compact_bucket` produces a
// genuine compaction record and L1 parts for the spans bucket (mirroring
// `rspan_codec.rs`'s own test seeding).

/// The spans bucket for the shared `SHARD`/`HOUR` (Signal::Spans).
pub fn spans_bucket() -> Bucket {
    Bucket::new(tenant_hash(), Signal::Spans, SHARD, HOUR)
}

/// A synthetic span for trace `t`, span `s`, over `[start, end]`.
pub fn span_record(t: u8, s: u8, start: i64, end: i64) -> ravel_rspan::SpanRecord {
    ravel_rspan::SpanRecord {
        trace_id: [t; 16],
        span_id: [s; 8],
        parent_span_id: if s == 0 { None } else { Some([s - 1; 8]) },
        name: format!("op-{s}"),
        start_ts_ns: start,
        end_ts_ns: end,
        status_code: ravel_rspan::StatusCode::Ok,
        status_message: Some(format!("msg-{s}")),
        attrs: vec![("svc".into(), format!("s{t}"))],
    }
}

/// A synthetic span carrying an explicit `service.name` attribute and a chosen
/// span `name`, so the writer's v3 `service_name` column and the block bloom
/// over name/service tokens are populated (ADR-0054). Unlike
/// [`span_record`] (which uses a plain "svc" attr key) this drives the v3
/// lifted-column path.
pub fn span_record_with_service(
    t: u8,
    s: u8,
    start: i64,
    end: i64,
    name: &str,
    service: &str,
) -> ravel_rspan::SpanRecord {
    ravel_rspan::SpanRecord {
        trace_id: [t; 16],
        span_id: [s; 8],
        parent_span_id: None,
        name: name.to_string(),
        start_ts_ns: start,
        end_ts_ns: end,
        status_code: ravel_rspan::StatusCode::Ok,
        status_message: None,
        attrs: vec![("service.name".to_string(), service.to_string())],
    }
}

/// Whether any block of an RSPAN part survives the bloom prune for a
/// `field_id = literal` equality predicate (v3 BLOOM, ADR-0054): true means the
/// bloom does not prove the literal absent, false means it proves it absent
/// across the whole part. A bloom is false-positive-only, so a `false` here is
/// a proof of absence. Used to assert a compacted part's rebuilt bloom answers
/// membership for the merged inputs' service/span-name tokens.
pub fn rspan_bloom_survives(part: &[u8], field_id: u32, literal: &str) -> bool {
    use ravel_rspan::{BloomPredicate, RspanConfig, RspanReader};
    let cfg = RspanConfig::default();
    let reader = RspanReader::new(part, &cfg).expect("open rspan part");
    let bloom = reader.bloom().expect("bloom parses");
    let preds = [BloomPredicate { field_id, literal }];
    !reader
        .skip_index()
        .candidate_blocks_with_bloom(None, i64::MIN, i64::MAX, None, None, &bloom, &preds)
        .expect("bloom prune")
        .is_empty()
}

/// The decoded `service.name` value of an RSPAN span record, if present. Reads
/// it out of the attrs map the reader re-inserts the v3 `service_name` column
/// into on decode (so a wrong column value surfaces here).
pub fn span_service_name(r: &ravel_rspan::SpanRecord) -> Option<&str> {
    r.attrs
        .iter()
        .find(|(k, _)| k == "service.name")
        .map(|(_, v)| v.as_str())
}

/// Seed one L0 `.rspan` input (data object + commit record) for the spans
/// bucket, exactly as a span ingest shard would. Returns the commit key.
pub async fn seed_rspan_input(
    store: &dyn ObjectStoreBackend,
    writer_id: Uuid,
    epoch: u64,
    seq: u64,
    records: &[ravel_rspan::SpanRecord],
) -> String {
    use ravel_rspan::writer::ObjectIdentity;
    use ravel_rspan::{RspanConfig, RspanWriter};
    let th = tenant_hash();
    let identity = ObjectIdentity {
        tenant_hash: th.0,
        shard: SHARD,
        writer_id: writer_id.into_bytes(),
        writer_epoch: epoch,
        writer_seq: seq,
    };
    let mut w = RspanWriter::new(RspanConfig::default(), identity);
    for r in records {
        w.push(r.clone());
    }
    let bytes = Bytes::from(w.finish().expect("finish rspan L0"));
    let content_hash: [u8; 32] = *blake3::hash(&bytes).as_bytes();
    let data_key = keys::data_key(
        &th,
        Signal::Spans,
        SHARD,
        writer_id,
        epoch,
        seq,
        &content_hash,
    )
    .expect("data key");
    store
        .put(&data_key, bytes.clone(), PutOptions::default())
        .await
        .expect("put rspan data");

    let mut min_start = i64::MAX;
    let mut max_end = i64::MIN;
    let mut traces = std::collections::BTreeSet::new();
    for r in records {
        min_start = min_start.min(r.start_ts_ns);
        max_end = max_end.max(r.end_ts_ns);
        traces.insert(r.trace_id);
    }
    let created = i64::from(HOUR) * NS_PER_HOUR + (seq as i64) * 1_000_000;
    let rec = record::build(NewCommitRecord {
        tenant_hash: th,
        signal: Signal::Spans,
        shard: SHARD,
        writer_id,
        writer_epoch: epoch,
        writer_seq: seq,
        object_size: bytes.len() as u64,
        content_hash,
        sample_count: records.len() as u64,
        series_count: traces.len() as u64,
        min_event_ts_ns: min_start,
        max_event_ts_ns: max_end,
        min_ingest_ts_ns: created,
        max_ingest_ts_ns: created,
        // RSPAN trailer version 1 (ADR-0041).
        segment_format_version: 1,
        created_unix_ns: created,
        ingest_hour_bucket: HOUR,
    })
    .expect("build spans commit record");
    let commit_key = keys::commit_key_for_record(&rec).expect("commit key");
    store
        .put(&commit_key, record::encode(&rec), PutOptions::default())
        .await
        .expect("put spans commit record");
    commit_key
}

/// Seed two compactable L0 `.rspan` inputs into the spans bucket, the RSPAN
/// analogue of [`seed_rlog_two_inputs`]. Returns the spans bucket.
pub async fn seed_rspan_two_inputs(store: &dyn ObjectStoreBackend) -> Bucket {
    seed_rspan_input(
        store,
        Uuid::from_u128(1),
        10,
        1,
        &[span_record(0, 0, 10, 20), span_record(1, 0, 5, 9)],
    )
    .await;
    seed_rspan_input(
        store,
        Uuid::from_u128(2),
        10,
        2,
        &[span_record(0, 1, 15, 18), span_record(2, 0, 1, 2)],
    )
    .await;
    spans_bucket()
}

/// Convenience: full-object GET as `Bytes`.
pub async fn get_full(store: &dyn ObjectStoreBackend, key: &str) -> Bytes {
    use ravel_object_store::GetRange;
    store
        .get(key, GetRange::Full)
        .await
        .expect("get object")
        .data
}

/// Find and decode the single compaction record in a bucket, verifying its
/// key reconstructs (ADR-0010 §7). Panics if there is not exactly one.
pub async fn fetch_compaction_record(
    store: &dyn ObjectStoreBackend,
    bucket: &Bucket,
) -> ravel_proto::commit::v1::CompactionRecord {
    use prost::Message;
    use ravel_object_store::list_all;
    let prefix = keys::commit_shard_hour_prefix(
        &bucket.tenant_hash,
        bucket.signal,
        bucket.shard,
        bucket.ingest_hour_bucket,
    )
    .unwrap();
    let metas = list_all(store, &prefix).await.expect("list bucket");
    let mut record_keys: Vec<String> = metas
        .into_iter()
        .map(|m| m.key)
        .filter(|k| {
            matches!(
                keys::partition_bucket_entry(k),
                Ok(keys::BucketEntry::CompactionRecord(_))
            )
        })
        .collect();
    record_keys.sort();
    assert_eq!(
        record_keys.len(),
        1,
        "expected exactly one compaction record"
    );
    let bytes = get_full(store, &record_keys[0]).await;
    let record =
        ravel_proto::commit::v1::CompactionRecord::decode(bytes.as_ref()).expect("decode record");
    keys::verify_compaction_record_key(&record, &record_keys[0]).expect("record key verifies");
    record
}

/// Read every part of a compaction record back down to per-series samples,
/// merged across parts.
/// Total number of runs each series holds across every L1 part of `record`,
/// decoded through the real catalog reader. Under run-merged L1 compaction
/// (ADR-0092 decision 1) every series must resolve to exactly one run.
pub async fn record_run_counts(
    store: &dyn ObjectStoreBackend,
    record: &ravel_proto::commit::v1::CompactionRecord,
) -> BTreeMap<[u8; 16], usize> {
    let limits = ReaderLimits::default();
    let mut out: BTreeMap<[u8; 16], usize> = BTreeMap::new();
    for part in &record.parts {
        let key = keys::reconstruct_l1_part_key(record, part).expect("part key");
        let bytes = get_full(store, &key).await;
        let loc = open_from_full(&bytes, limits).expect("open part");
        let entries = decode_catalog_v5(&loc.footer, loc.version, &bytes, limits)
            .expect("decode part catalog");
        for entry in &entries {
            *out.entry(entry.entry.series_id.0).or_default() += entry.runs.len();
        }
    }
    out
}

pub async fn read_record_samples(
    store: &dyn ObjectStoreBackend,
    record: &ravel_proto::commit::v1::CompactionRecord,
) -> BTreeMap<[u8; 16], Vec<(i64, u64)>> {
    let mut out: BTreeMap<[u8; 16], Vec<(i64, u64)>> = BTreeMap::new();
    for part in &record.parts {
        let key = keys::reconstruct_l1_part_key(record, part).expect("part key");
        let bytes = get_full(store, &key).await;
        for (id, samples) in read_scalar_samples(&bytes) {
            out.entry(id).or_default().extend(samples);
        }
    }
    for v in out.values_mut() {
        v.sort();
    }
    out
}

/// A section kind no `section_kind` constant names.
pub const UNKNOWN_KIND: u32 = 0xFEED_0001;

/// `obj` with one extra section of [`UNKNOWN_KIND`] spliced in past the last
/// real one and the footer and trailer crcs re-sealed: a well-formed object a
/// newer writer could have produced.
pub fn with_unknown_section(obj: &[u8]) -> Vec<u8> {
    use prost::Message;
    let payload = b"opaque future-section bytes";
    let loc = open_from_full(obj, ReaderLimits::default()).expect("open original");
    let mut footer = loc.footer.clone();
    let mut out = obj[..loc.footer_offset as usize].to_vec();
    out.extend_from_slice(payload);
    footer.sections.push(ravel_proto::segment::v1::Section {
        kind: UNKNOWN_KIND,
        offset: loc.footer_offset,
        len: payload.len() as u64,
        crc32c: crc32c::crc32c(payload),
        comp: 0,
        uncompressed_len: payload.len() as u64,
    });
    let footer_bytes = footer.encode_to_vec();
    let footer_len = footer_bytes.len() as u32;
    out.extend_from_slice(&footer_bytes);
    let trailer = &obj[loc.trailer_offset as usize..];
    let (version, tail) = (&trailer[8..10], &trailer[10..16]);
    let mut crc = crc32c::crc32c(&footer_bytes);
    crc = crc32c::crc32c_append(crc, &footer_len.to_le_bytes());
    crc = crc32c::crc32c_append(crc, version);
    crc = crc32c::crc32c_append(crc, tail);
    out.extend_from_slice(&footer_len.to_le_bytes());
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(version);
    out.extend_from_slice(tail);
    out
}

/// The offset of the footer in an object whose trailer is `trailer_len` bytes
/// and starts with the footer's little-endian `u32` length.
fn footer_offset(obj: &[u8], trailer_len: usize) -> usize {
    let at = obj.len() - trailer_len;
    let footer_len = u32::from_le_bytes(obj[at..at + 4].try_into().expect("4 bytes"));
    at - footer_len as usize
}

const UNKNOWN_PAYLOAD: &[u8] = b"opaque future-section bytes";

/// [`with_unknown_section`] for an `.rlog` object, re-sealed at its own
/// trailer version.
pub fn rlog_with_unknown_section(obj: &[u8]) -> Vec<u8> {
    use ravel_logseg::footer;
    let mut ftr = footer::open(obj).expect("open rlog");
    let version = footer::trailer_version(obj).expect("rlog trailer version");
    let at = footer_offset(obj, footer::TRAILER_LEN);
    let mut out = obj[..at].to_vec();
    out.extend_from_slice(UNKNOWN_PAYLOAD);
    ftr.sections.push(footer::SectionDesc {
        kind: UNKNOWN_KIND,
        offset: at as u64,
        len: UNKNOWN_PAYLOAD.len() as u64,
        crc32c: crc32c::crc32c(UNKNOWN_PAYLOAD),
        comp: footer::COMP_NONE,
        uncomp_len: UNKNOWN_PAYLOAD.len() as u64,
        prefix_len: 0,
    });
    footer::write_footer_and_trailer_versioned(&mut out, &ftr, version);
    out
}

/// [`with_unknown_section`] for an `.rspan` object, re-sealed at its own
/// trailer version.
pub fn rspan_with_unknown_section(obj: &[u8]) -> Vec<u8> {
    use ravel_rspan::footer;
    let mut ftr = footer::open(obj).expect("open rspan");
    let trailer = &obj[obj.len() - footer::TRAILER_LEN..];
    let version = footer::WriteVersion::new(u16::from_le_bytes([trailer[8], trailer[9]]))
        .expect("rspan trailer version in the window");
    let at = footer_offset(obj, footer::TRAILER_LEN);
    let mut out = obj[..at].to_vec();
    out.extend_from_slice(UNKNOWN_PAYLOAD);
    ftr.sections.push(footer::SectionDesc {
        kind: UNKNOWN_KIND,
        offset: at as u64,
        len: UNKNOWN_PAYLOAD.len() as u64,
        crc32c: crc32c::crc32c(UNKNOWN_PAYLOAD),
        comp: footer::COMP_NONE,
        uncomp_len: UNKNOWN_PAYLOAD.len() as u64,
        prefix_len: 0,
    });
    footer::write_footer_and_trailer_versioned(&mut out, &ftr, version);
    out
}

/// Replace the L0 object the commit record at `commit_key` names with
/// `splice` of it, PUT at its own content-addressed key, and repoint the
/// record at it. Returns the new data key.
pub async fn splice_input(
    store: &dyn ObjectStoreBackend,
    commit_key: &str,
    splice: fn(&[u8]) -> Vec<u8>,
) -> String {
    let mut rec = record::decode(&get_full(store, commit_key).await).expect("decode record");
    let signal = ravel_commit::signal::from_proto(rec.signal).expect("signal");
    let writer_id = Uuid::parse_str(&rec.writer_id).expect("writer id");
    let key_for = |hash: &[u8; 32]| {
        keys::data_key(
            &tenant_hash(),
            signal,
            rec.shard,
            writer_id,
            rec.writer_epoch,
            rec.writer_seq,
            hash,
        )
        .expect("data key")
    };
    let old: [u8; 32] = rec.content_hash.as_slice().try_into().expect("32 bytes");
    let bytes = splice(&get_full(store, &key_for(&old)).await);
    let hash = *blake3::hash(&bytes).as_bytes();
    let data_key = key_for(&hash);
    rec.content_hash = hash.to_vec();
    rec.object_size = bytes.len() as u64;
    store
        .put(&data_key, Bytes::from(bytes), PutOptions::default())
        .await
        .expect("put spliced object");
    store
        .put(commit_key, record::encode(&rec), PutOptions::default())
        .await
        .expect("repoint the commit record");
    data_key
}

/// A store that counts every PUT, HEAD, GET and DELETE per key and every LIST
/// per prefix (a delimited LIST included), the faulted ones included, before
/// passing it to `inner`. A `FaultStore` counts faults fired, not requests, so
/// a test that pins how often one key was read or written wraps it in this.
pub struct CountingStore<S> {
    pub inner: S,
    puts: std::sync::Mutex<BTreeMap<String, u64>>,
    heads: std::sync::Mutex<BTreeMap<String, u64>>,
    gets: std::sync::Mutex<BTreeMap<String, u64>>,
    lists: std::sync::Mutex<BTreeMap<String, u64>>,
    deletes: std::sync::Mutex<BTreeMap<String, u64>>,
    /// Called with each PUT's key once `inner` has answered it.
    after_put: Option<PutHook>,
}

/// A [`CountingStore`] callback, given each PUT's key.
type PutHook = Box<dyn Fn(&str) + Send + Sync>;

impl<S> CountingStore<S> {
    pub fn new(inner: S) -> Self {
        CountingStore {
            inner,
            puts: std::sync::Mutex::new(BTreeMap::new()),
            heads: std::sync::Mutex::new(BTreeMap::new()),
            gets: std::sync::Mutex::new(BTreeMap::new()),
            lists: std::sync::Mutex::new(BTreeMap::new()),
            deletes: std::sync::Mutex::new(BTreeMap::new()),
            after_put: None,
        }
    }

    /// Call `hook` with each PUT's key once `inner` has answered it.
    pub fn with_after_put(mut self, hook: impl Fn(&str) + Send + Sync + 'static) -> Self {
        self.after_put = Some(Box::new(hook));
        self
    }

    /// PUTs issued to `key`.
    pub fn puts(&self, key: &str) -> u64 {
        self.puts.lock().unwrap().get(key).copied().unwrap_or(0)
    }

    /// HEADs issued to `key`.
    pub fn heads(&self, key: &str) -> u64 {
        self.heads.lock().unwrap().get(key).copied().unwrap_or(0)
    }

    /// GETs issued to `key`.
    pub fn gets(&self, key: &str) -> u64 {
        self.gets.lock().unwrap().get(key).copied().unwrap_or(0)
    }

    /// Every key read at least once whose key contains `fragment`, with its
    /// GET count.
    pub fn gets_matching(&self, fragment: &str) -> BTreeMap<String, u64> {
        Self::matching(&self.gets, fragment)
    }

    /// Every prefix listed at least once that contains `fragment`, with its
    /// LIST count.
    pub fn lists_matching(&self, fragment: &str) -> BTreeMap<String, u64> {
        Self::matching(&self.lists, fragment)
    }

    /// Every key deleted at least once whose key contains `fragment`, with its
    /// DELETE count.
    pub fn deletes_matching(&self, fragment: &str) -> BTreeMap<String, u64> {
        Self::matching(&self.deletes, fragment)
    }

    /// The sum of the counts in `counts`.
    pub fn total(counts: &BTreeMap<String, u64>) -> u64 {
        counts.values().sum()
    }

    fn matching(
        map: &std::sync::Mutex<BTreeMap<String, u64>>,
        fragment: &str,
    ) -> BTreeMap<String, u64> {
        map.lock()
            .unwrap()
            .iter()
            .filter(|(k, _)| k.contains(fragment))
            .map(|(k, n)| (k.clone(), *n))
            .collect()
    }

    fn bump(map: &std::sync::Mutex<BTreeMap<String, u64>>, key: &str) {
        *map.lock().unwrap().entry(key.to_string()).or_insert(0) += 1;
    }

    /// Every key PUT at least once whose key contains `fragment`, with its
    /// PUT count.
    pub fn puts_matching(&self, fragment: &str) -> BTreeMap<String, u64> {
        self.puts
            .lock()
            .unwrap()
            .iter()
            .filter(|(k, _)| k.contains(fragment))
            .map(|(k, n)| (k.clone(), *n))
            .collect()
    }
}

#[async_trait::async_trait]
impl<S: ObjectStoreBackend> ObjectStoreBackend for CountingStore<S> {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<ravel_object_store::PutOutcome, ravel_object_store::StoreError> {
        *self
            .puts
            .lock()
            .unwrap()
            .entry(key.to_string())
            .or_insert(0) += 1;
        let outcome = self.inner.put(key, data, opts).await;
        if let Some(hook) = &self.after_put {
            hook(key);
        }
        outcome
    }
    async fn get(
        &self,
        key: &str,
        range: ravel_object_store::GetRange,
    ) -> Result<ravel_object_store::GetOutcome, ravel_object_store::StoreError> {
        Self::bump(&self.gets, key);
        self.inner.get(key, range).await
    }
    async fn head(
        &self,
        key: &str,
    ) -> Result<ravel_object_store::ObjectMeta, ravel_object_store::StoreError> {
        *self
            .heads
            .lock()
            .unwrap()
            .entry(key.to_string())
            .or_insert(0) += 1;
        self.inner.head(key).await
    }
    async fn list(
        &self,
        prefix: &str,
        page: Option<ravel_object_store::PageToken>,
    ) -> Result<ravel_object_store::ListPage, ravel_object_store::StoreError> {
        Self::bump(&self.lists, prefix);
        self.inner.list(prefix, page).await
    }
    async fn list_delimited(
        &self,
        prefix: &str,
    ) -> Result<ravel_object_store::DelimitedList, ravel_object_store::StoreError> {
        Self::bump(&self.lists, prefix);
        self.inner.list_delimited(prefix).await
    }
    async fn delete(&self, key: &str) -> Result<(), ravel_object_store::StoreError> {
        Self::bump(&self.deletes, key);
        self.inner.delete(key).await
    }
    fn capabilities(&self) -> ravel_object_store::Capabilities {
        self.inner.capabilities()
    }
}

/// One GET of an L0 data object or an input commit record a
/// [`ScheduledStore`] answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DataGet {
    pub key: String,
    /// GETs of the same kind in flight as this one was issued, this one
    /// included.
    pub in_flight: usize,
    pub issued: tokio::time::Instant,
    pub done: tokio::time::Instant,
}

/// How long a [`ScheduledStore`] holds the GET of a key.
pub type GetSchedule = Box<dyn Fn(&str) -> std::time::Duration + Send + Sync>;

/// A store that holds every GET for as long as its schedule says, on tokio's
/// clock, and records the GETs of L0 data objects and those of input commit
/// records. Every other call goes straight to `inner`.
pub struct ScheduledStore<S> {
    pub inner: S,
    schedule: GetSchedule,
    data: GetLog,
    records: GetLog,
    /// GETs held for longer than zero, to the end of their hold.
    delays: std::sync::atomic::AtomicU64,
}

/// The GETs of one kind a [`ScheduledStore`] answered.
#[derive(Default)]
struct GetLog {
    in_flight: std::sync::atomic::AtomicUsize,
    gets: std::sync::Mutex<Vec<DataGet>>,
}

impl<S> ScheduledStore<S> {
    pub fn new(inner: S, schedule: GetSchedule) -> Self {
        ScheduledStore {
            inner,
            schedule,
            data: GetLog::default(),
            records: GetLog::default(),
            delays: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// The L0 data GETs answered so far, in the order they finished.
    pub fn data_gets(&self) -> Vec<DataGet> {
        self.data.gets.lock().expect("data gets").clone()
    }

    /// The commit record GETs answered so far, in the order they finished.
    pub fn record_gets(&self) -> Vec<DataGet> {
        self.records.gets.lock().expect("record gets").clone()
    }

    /// How many GETs waited out a hold longer than zero.
    pub fn delays(&self) -> u64 {
        self.delays.load(std::sync::atomic::Ordering::Relaxed)
    }
}

#[async_trait::async_trait]
impl<S: ObjectStoreBackend> ObjectStoreBackend for ScheduledStore<S> {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<ravel_object_store::PutOutcome, ravel_object_store::StoreError> {
        self.inner.put(key, data, opts).await
    }
    async fn get(
        &self,
        key: &str,
        range: ravel_object_store::GetRange,
    ) -> Result<ravel_object_store::GetOutcome, ravel_object_store::StoreError> {
        use std::sync::atomic::Ordering;
        let log = if key.contains("/l0/") {
            Some(&self.data)
        } else if matches!(
            keys::partition_bucket_entry(key),
            Ok(keys::BucketEntry::CommitRecord(_))
        ) {
            Some(&self.records)
        } else {
            None
        };
        let issued = tokio::time::Instant::now();
        let in_flight = log.map_or(0, |l| l.in_flight.fetch_add(1, Ordering::Relaxed) + 1);
        let hold = (self.schedule)(key);
        tokio::time::sleep(hold).await;
        if !hold.is_zero() {
            self.delays.fetch_add(1, Ordering::Relaxed);
        }
        let got = self.inner.get(key, range).await;
        if let Some(log) = log {
            log.in_flight.fetch_sub(1, Ordering::Relaxed);
            log.gets.lock().expect("gets").push(DataGet {
                key: key.to_string(),
                in_flight,
                issued,
                done: tokio::time::Instant::now(),
            });
        }
        got
    }
    async fn head(
        &self,
        key: &str,
    ) -> Result<ravel_object_store::ObjectMeta, ravel_object_store::StoreError> {
        self.inner.head(key).await
    }
    async fn list(
        &self,
        prefix: &str,
        page: Option<ravel_object_store::PageToken>,
    ) -> Result<ravel_object_store::ListPage, ravel_object_store::StoreError> {
        self.inner.list(prefix, page).await
    }
    async fn list_delimited(
        &self,
        prefix: &str,
    ) -> Result<ravel_object_store::DelimitedList, ravel_object_store::StoreError> {
        self.inner.list_delimited(prefix).await
    }
    async fn delete(&self, key: &str) -> Result<(), ravel_object_store::StoreError> {
        self.inner.delete(key).await
    }
    fn capabilities(&self) -> ravel_object_store::Capabilities {
        self.inner.capabilities()
    }
}
