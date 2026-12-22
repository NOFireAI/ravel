//! The direct OTLP logs walker (`ravel_otlp::logs_direct`) against today's
//! path on the same bytes: prost decode, the label projection, normalize, and
//! `ColumnarLogBatch::try_from_rows` per shard (ADR-0109 decision 7's fourth
//! leg, ADR-5213 task T4).
//!
//! - Every byte of a few seed requests is replaced by every other value,
//!   deleted, and cut after: the walker either bails or produces exactly what
//!   today's path stores for the mutated bytes, and never panics. The same
//!   sweep runs over two chunks cut inside a string, and over one-byte
//!   chunks for the small seed, where a bail must also match the contiguous
//!   walk's.
//! - Every split of a seed into two and three chunks walks as the contiguous
//!   seed does.
//! - Every bail reason has a request that triggers it.
//! - A repeated body and a repeated `AnyValue` oneof member bail, against
//!   prost's merge and overwrite of them.
//! - A projected label total at its limit walks; one byte over bails.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value as V;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, EntityRef, InstrumentationScope, KeyValue,
};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;
use ravel_ipcrypt::rules::TenantRules;
use ravel_logseg::ColumnarLogBatch;
use ravel_logseg::record::canonical_value_bytes;
use ravel_otlp::logs_direct::{
    BailReason, RequestBytes, WalkConfig, WalkOutcome, Walked, walk_logs,
};
use ravel_otlp::{
    LogIngestLimits, LogRejection, NormalizedLogRecord, normalize_logs_projected,
    project_log_resolved_label_bytes,
};
use ravel_types::logstream::{AttrValue, LogStreamId};
use ravel_types::shard_for_log;

const INGEST: i64 = 1_765_000_000_000_000_000;
const SECOND: u64 = 1_000_000_000;
const SHARDS: u32 = 3;

fn config<'c>(limits: &'c LogIngestLimits, rules: &'c TenantRules) -> WalkConfig<'c> {
    WalkConfig {
        limits,
        rules,
        ingest_ts_ns: INGEST,
        shard_count: SHARDS,
        max_columns: 64,
    }
}

/// What today's path does with some bytes.
enum RowPath {
    /// Prost refused them.
    ProstRefuses(String),
    /// Normalize rejected a record or attribute, or converted a body.
    NormalizeChanges(String),
    /// Every record stored: the records in request order and the projection.
    Stores {
        records: Vec<NormalizedLogRecord>,
        projected: usize,
    },
}

fn row_path(bytes: &[u8], cfg: &WalkConfig<'_>) -> RowPath {
    let req = match ExportLogsServiceRequest::decode(bytes) {
        Ok(req) => req,
        Err(e) => return RowPath::ProstRefuses(e.to_string()),
    };
    let projected = project_log_resolved_label_bytes(&req, cfg.limits, cfg.rules);
    let out = normalize_logs_projected(req, cfg.limits, cfg.rules, cfg.ingest_ts_ns, projected);
    if !out.rejected.is_empty() || out.body_conversions != 0 {
        return RowPath::NormalizeChanges(format!(
            "rejected {:?}, {} body conversions",
            out.rejected, out.body_conversions
        ));
    }
    RowPath::Stores {
        records: out.records,
        projected: projected.get(),
    }
}

/// `got == want`, residual values compared by their canonical bytes so a NaN
/// residual compares equal to itself.
fn assert_same_batch(got: &ColumnarLogBatch, want: &ColumnarLogBatch, what: &str) {
    let canonical = |b: &ColumnarLogBatch| -> Vec<Vec<(String, Vec<u8>)>> {
        b.residual_attrs
            .iter()
            .map(|row| {
                row.iter()
                    .map(|(k, v)| (k.clone(), canonical_value_bytes(v)))
                    .collect()
            })
            .collect()
    };
    assert_eq!(canonical(got), canonical(want), "{what}: residual_attrs");
    let (mut got, mut want) = (got.clone(), want.clone());
    got.residual_attrs.clear();
    want.residual_attrs.clear();
    assert_eq!(got, want, "{what}");
}

/// Asserts `walked` is what today's path stores for `bytes`: the row path
/// stores every record unchanged, the projection, record count and candidate
/// streams agree, and per shard the piece equals `try_from_rows` of that
/// shard's rows stably sorted by stream id.
fn assert_matches_row_path(walked: &Walked, bytes: &[u8], cfg: &WalkConfig<'_>, what: &str) {
    let (records, projected) = match row_path(bytes, cfg) {
        RowPath::Stores { records, projected } => (records, projected),
        RowPath::ProstRefuses(why) => panic!("{what}: walked bytes prost refuses: {why}"),
        RowPath::NormalizeChanges(why) => {
            panic!("{what}: walked a request normalize changes: {why}")
        }
    };
    assert_eq!(walked.projected.get(), projected, "{what}: projection");
    assert_eq!(walked.records, records.len(), "{what}: record count");
    let want: Vec<LogStreamId> = records.iter().map(|r| r.stream_id).collect();
    let got: Vec<LogStreamId> = walked.candidate_streams().collect();
    assert_eq!(got, want, "{what}: candidate streams");
    let mut ordered = records;
    ordered.sort_by_key(|r| r.stream_id);
    let mut by_shard: BTreeMap<u32, Vec<NormalizedLogRecord>> = BTreeMap::new();
    for r in ordered {
        by_shard
            .entry(shard_for_log(&r.stream_id, cfg.shard_count))
            .or_default()
            .push(r);
    }
    let shards: Vec<u32> = walked.pieces.iter().map(|(shard, _)| *shard).collect();
    assert_eq!(
        shards,
        by_shard.keys().copied().collect::<Vec<_>>(),
        "{what}: shards"
    );
    for ((shard, piece), rows) in walked.pieces.iter().zip(by_shard.values()) {
        let want = ColumnarLogBatch::try_from_rows(rows).expect("try_from_rows");
        assert_same_batch(piece, &want, &format!("{what}: shard {shard}"));
        piece.validate().expect("validate accepts the piece");
    }
}

/// How a test hands bytes to the walker.
#[derive(Clone, Copy, Debug)]
enum Split {
    Contiguous,
    /// Two chunks cut at this offset, or at the end of shorter bytes.
    At(usize),
    /// One byte per chunk.
    Bytes,
}

fn walk_split(bytes: &[u8], split: Split, cfg: &WalkConfig<'_>) -> WalkOutcome {
    match split {
        Split::Contiguous => walk_logs(RequestBytes::Contiguous(bytes), cfg),
        Split::At(at) => {
            let (head, tail) = bytes.split_at(at.min(bytes.len()));
            walk_logs(RequestBytes::Chunks(&[head, tail]), cfg)
        }
        Split::Bytes => {
            let ones: Vec<&[u8]> = bytes.chunks(1).collect();
            walk_logs(RequestBytes::Chunks(&ones), cfg)
        }
    }
}

/// Walks `bytes`; a walked request must be what today's path stores.
/// Returns the bail reason, if any.
fn differential(bytes: &[u8], cfg: &WalkConfig<'_>, what: &str) -> Option<BailReason> {
    differential_split(bytes, Split::Contiguous, cfg, what)
}

/// [`differential`] with the bytes handed over as `split` says.
fn differential_split(
    bytes: &[u8],
    split: Split,
    cfg: &WalkConfig<'_>,
    what: &str,
) -> Option<BailReason> {
    match walk_split(bytes, split, cfg) {
        WalkOutcome::Walked(walked) => {
            assert_matches_row_path(&walked, bytes, cfg, what);
            None
        }
        WalkOutcome::Bail(reason) => Some(reason),
    }
}

fn string(key: &str, value: &str) -> KeyValue {
    kv(key, V::StringValue(value.to_owned()))
}

fn kv(key: &str, value: V) -> KeyValue {
    KeyValue {
        key: key.to_owned(),
        value: Some(AnyValue { value: Some(value) }),
        ..Default::default()
    }
}

fn body(text: &str) -> Option<AnyValue> {
    Some(AnyValue {
        value: Some(V::StringValue(text.to_owned())),
    })
}

fn record(text: &str) -> LogRecord {
    LogRecord {
        time_unix_nano: INGEST as u64 - SECOND,
        body: body(text),
        ..Default::default()
    }
}

fn request(scope_logs: Vec<ScopeLogs>) -> ExportLogsServiceRequest {
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(Resource {
                attributes: vec![string("service.name", "svc")],
                ..Default::default()
            }),
            scope_logs,
            schema_url: String::new(),
        }],
    }
}

fn records(log_records: Vec<LogRecord>) -> ExportLogsServiceRequest {
    request(vec![ScopeLogs {
        scope: None,
        log_records,
        schema_url: String::new(),
    }])
}

/// Two resources and three scopes, every field the walker reads, every
/// scalar value kind, a repeated attribute name, a repeated stream,
/// non-ASCII and empty strings.
fn seed_full() -> Vec<u8> {
    let full = LogRecord {
        time_unix_nano: INGEST as u64 - 2 * SECOND,
        observed_time_unix_nano: INGEST as u64 - SECOND,
        severity_number: 17,
        severity_text: "ERROR".to_owned(),
        body: body("é 日 \u{1F600}"),
        attributes: vec![
            string("k", "v"),
            kv("n", V::IntValue(-3)),
            kv("f", V::DoubleValue(f64::NAN)),
            kv("b", V::BoolValue(true)),
            kv("x", V::BytesValue(vec![0, 0xff])),
            string("k", ""),
        ],
        dropped_attributes_count: 1,
        flags: 1,
        trace_id: vec![7; 16],
        span_id: vec![9; 8],
        event_name: "ev".to_owned(),
    };
    let scope = InstrumentationScope {
        name: "lib".to_owned(),
        version: "1".to_owned(),
        attributes: vec![kv("s", V::IntValue(1))],
        dropped_attributes_count: 0,
    };
    ExportLogsServiceRequest {
        resource_logs: vec![
            ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![string("service.name", "a"), kv("pid", V::IntValue(42))],
                    dropped_attributes_count: 0,
                    entity_refs: Vec::new(),
                }),
                scope_logs: vec![
                    ScopeLogs {
                        scope: Some(scope.clone()),
                        log_records: vec![full, record("")],
                        schema_url: "u".to_owned(),
                    },
                    ScopeLogs {
                        scope: None,
                        log_records: vec![LogRecord {
                            body: Some(AnyValue { value: None }),
                            ..Default::default()
                        }],
                        schema_url: String::new(),
                    },
                ],
                schema_url: "s".to_owned(),
            },
            ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![string("service.name", "a"), kv("pid", V::IntValue(42))],
                    ..Default::default()
                }),
                scope_logs: vec![ScopeLogs {
                    scope: Some(scope),
                    log_records: vec![record("again")],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            },
        ],
    }
    .encode_to_vec()
}

/// `seed_merge`'s `ResourceLogs.schema_url`.
fn merge_resource_url() -> Vec<u8> {
    Resource {
        attributes: vec![string("k", "v")],
        ..Default::default()
    }
    .encode_to_vec()
}

/// A request whose schema URLs are valid UTF-8 that is also an encoded
/// `Resource` and an encoded `InstrumentationScope`. Turning the
/// `ResourceLogs.schema_url` key byte (`0x1a`) into the `resource` key
/// (`0x0a`) makes a second `resource` field, which prost merges into the
/// first: the merged resource gains an attribute. The same holds for
/// `ScopeLogs.schema_url` and `scope`.
fn seed_merge() -> Vec<u8> {
    let resource_url = merge_resource_url();
    let scope_url = InstrumentationScope {
        version: "9".to_owned(),
        ..Default::default()
    }
    .encode_to_vec();
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(Resource {
                attributes: vec![string("service.name", "a")],
                ..Default::default()
            }),
            scope_logs: vec![ScopeLogs {
                scope: Some(InstrumentationScope {
                    name: "s".to_owned(),
                    ..Default::default()
                }),
                log_records: vec![record("m")],
                schema_url: String::from_utf8(scope_url).expect("ASCII"),
            }],
            schema_url: String::from_utf8(resource_url).expect("ASCII"),
        }],
    }
    .encode_to_vec()
}

/// One small record with an attribute and ids.
fn seed_small() -> Vec<u8> {
    records(vec![LogRecord {
        time_unix_nano: INGEST as u64 - SECOND,
        severity_number: 9,
        body: body("hi"),
        attributes: vec![string("a", "b")],
        trace_id: vec![1; 16],
        ..Default::default()
    }])
    .encode_to_vec()
}

fn seeds() -> [(&'static str, Vec<u8>); 3] {
    [
        ("full", seed_full()),
        ("merge", seed_merge()),
        ("small", seed_small()),
    ]
}

/// Tallies of one mutation sweep.
#[derive(Default, Debug)]
struct Sweep {
    walked: usize,
    bailed: usize,
}

impl Sweep {
    /// Walks `bytes` as `split` says: a walk must be what today's path
    /// stores, and a chunked walk must bail exactly when, and with the
    /// reason, the contiguous walk does.
    fn run(&mut self, bytes: &[u8], split: Split, cfg: &WalkConfig<'_>, what: &str) {
        let got = differential_split(bytes, split, cfg, what);
        if !matches!(split, Split::Contiguous) {
            let want = differential(bytes, cfg, what);
            assert_eq!(got, want, "{what}: {split:?} against contiguous");
        }
        match got {
            None => self.walked += 1,
            Some(_) => self.bailed += 1,
        }
    }
}

/// Replaces every byte of `seed` with every other value, deletes it, and
/// cuts the seed after it, walking each result as `split` says.
fn sweep(name: &str, seed: &[u8], split: Split, cfg: &WalkConfig<'_>) {
    assert_eq!(
        differential_split(seed, split, cfg, name),
        None,
        "seed {name} walks"
    );
    let mut sweep = Sweep::default();
    let mut mutated = seed.to_vec();
    for i in 0..seed.len() {
        for byte in 0..=u8::MAX {
            if byte == seed[i] {
                continue;
            }
            mutated[i] = byte;
            sweep.run(
                &mutated,
                split,
                cfg,
                &format!("{name} {split:?}: byte {i} set to {byte:#04x}"),
            );
        }
        mutated[i] = seed[i];
        let mut deleted = seed.to_vec();
        deleted.remove(i);
        sweep.run(
            &deleted,
            split,
            cfg,
            &format!("{name} {split:?}: byte {i} deleted"),
        );
        sweep.run(
            &seed[..i],
            split,
            cfg,
            &format!("{name} {split:?}: cut after {i} bytes"),
        );
    }
    let total = seed.len() * 257;
    assert_eq!(sweep.walked + sweep.bailed, total, "{name}: {sweep:?}");
    assert!(sweep.walked > 0 && sweep.bailed > 0, "{name}: {sweep:?}");
}

#[test]
fn mutation_at_every_offset_bails_or_matches_the_row_path() {
    let limits = LogIngestLimits::default();
    let rules = TenantRules::none();
    let cfg = config(&limits, &rules);
    for (name, seed) in seeds() {
        sweep(name, &seed, Split::Contiguous, &cfg);
    }
}

/// The offset halfway into the one occurrence of `needle` in `seed`.
fn inside(seed: &[u8], needle: &[u8]) -> usize {
    let at: Vec<usize> = seed
        .windows(needle.len())
        .enumerate()
        .filter(|(_, w)| *w == needle)
        .map(|(i, _)| i)
        .collect();
    assert_eq!(at.len(), 1, "{needle:?} occurs once");
    at[0] + needle.len() / 2
}

/// The contiguous sweep's mutations, walked as two chunks cut inside a
/// string (inside the body's 4-byte character, inside a schema URL, between
/// the two bytes of a body), and as one-byte chunks for the small seed.
#[test]
fn mutation_of_chunked_input_bails_or_matches_the_row_path() {
    let limits = LogIngestLimits::default();
    let rules = TenantRules::none();
    let cfg = config(&limits, &rules);
    for (name, seed) in seeds() {
        let cut = match name {
            "full" => inside(&seed, "\u{1F600}".as_bytes()),
            "merge" => inside(&seed, &merge_resource_url()),
            _ => inside(&seed, b"hi"),
        };
        sweep(name, &seed, Split::At(cut), &cfg);
    }
    sweep("small", &seed_small(), Split::Bytes, &cfg);
}

/// The two outcomes are the same: equal pieces, projection, record count and
/// streams, or the same bail reason.
fn assert_same_outcome(got: &WalkOutcome, want: &WalkOutcome, what: &str) {
    match (got, want) {
        (WalkOutcome::Walked(got), WalkOutcome::Walked(want)) => {
            assert_eq!(got.projected, want.projected, "{what}: projection");
            assert_eq!(got.records, want.records, "{what}: records");
            assert_eq!(got.streams, want.streams, "{what}: streams");
            assert_eq!(got.pieces.len(), want.pieces.len(), "{what}: pieces");
            for ((gs, g), (ws, w)) in got.pieces.iter().zip(&want.pieces) {
                assert_eq!(gs, ws, "{what}: shard");
                assert_same_batch(g, w, what);
            }
        }
        (WalkOutcome::Bail(got), WalkOutcome::Bail(want)) => {
            assert_eq!(got, want, "{what}: bail reason")
        }
        (got, want) => panic!("{what}: {got:?} against {want:?}"),
    }
}

#[test]
fn every_two_and_three_chunk_split_walks_as_the_contiguous_body() {
    let limits = LogIngestLimits::default();
    let rules = TenantRules::none();
    let cfg = config(&limits, &rules);
    let mut cases: Vec<(String, Vec<u8>)> = seeds()
        .into_iter()
        .map(|(name, seed)| (name.to_owned(), seed))
        .collect();
    // Malformed bodies too: a bail must not depend on where the chunks split.
    let small = seed_small();
    for cut in 0..small.len() {
        cases.push((format!("small cut after {cut}"), small[..cut].to_vec()));
    }
    let mut walked = 0usize;
    for (name, bytes) in &cases {
        let want = walk_logs(RequestBytes::Contiguous(bytes), &cfg);
        if matches!(want, WalkOutcome::Walked(_)) {
            walked += 1;
        }
        for i in 0..=bytes.len() {
            let two = [&bytes[..i], &bytes[i..]];
            let got = walk_logs(RequestBytes::Chunks(&two), &cfg);
            assert_same_outcome(&got, &want, &format!("{name}: split at {i}"));
            for j in i..=bytes.len() {
                let three = [&bytes[..i], &bytes[i..j], &bytes[j..]];
                let got = walk_logs(RequestBytes::Chunks(&three), &cfg);
                assert_same_outcome(&got, &want, &format!("{name}: split at {i} and {j}"));
            }
        }
    }
    assert_eq!(walked, 4, "the three seeds and the empty request walk");
}

/// What today's path does with a bail case's bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Row {
    /// Prost refuses the bytes, so its 400 stays the answer.
    ProstRefuses,
    /// Normalize rejects a record or attribute.
    NormalizeChanges,
    /// Today's path stores the request: the walker's bail only costs CPU.
    Stores,
    /// Normalize stores a value it converted (a non-string body, an
    /// out-of-range severity, an id it drops), or the case has no row path.
    NotChecked,
}

struct Case {
    reason: BailReason,
    bytes: Vec<u8>,
    limits: LogIngestLimits,
    ipcrypt: bool,
    shard_count: u32,
    max_columns: usize,
    row: Row,
}

fn case(reason: BailReason, row: Row, req: ExportLogsServiceRequest) -> Case {
    raw(reason, row, req.encode_to_vec())
}

fn raw(reason: BailReason, row: Row, bytes: Vec<u8>) -> Case {
    Case {
        reason,
        bytes,
        limits: LogIngestLimits::default(),
        ipcrypt: false,
        shard_count: SHARDS,
        max_columns: 64,
        row,
    }
}

fn limited(
    reason: BailReason,
    req: ExportLogsServiceRequest,
    limit: impl FnOnce(&mut LogIngestLimits),
) -> Case {
    let mut c = case(reason, Row::NormalizeChanges, req);
    limit(&mut c.limits);
    c
}

fn varint(mut v: u64) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let byte = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            out.push(byte);
            return out;
        }
        out.push(byte | 0x80);
    }
}

/// One length-delimited field.
fn len_field(tag: u64, payload: &[u8]) -> Vec<u8> {
    let mut out = varint(tag << 3 | 2);
    out.extend(varint(payload.len() as u64));
    out.extend_from_slice(payload);
    out
}

/// A request of one resource and one scope around a raw `LogRecord`.
fn around_record(record: &[u8]) -> Vec<u8> {
    len_field(1, &len_field(2, &len_field(2, record)))
}

fn rules_on(key: &str) -> TenantRules {
    let sanitize = |k: &str| ravel_otlp::normalize::sanitize_label_name(k.to_string());
    let policy = ravel_ipcrypt::policy::parse_policy_file(
        &format!("[defaults]\nrules = [{{ key = \"{key}\", variant = \"deterministic\" }}]\n"),
        sanitize,
    )
    .expect("policy parses");
    TenantRules::resolve(
        &policy,
        "acme",
        &ravel_types::TenantHash([9u8; 16]),
        &[7u8; 32],
        sanitize,
    )
    .expect("rules resolve")
}

fn bail_cases() -> Vec<Case> {
    use BailReason as B;
    let valid = seed_small();
    let mut group = valid.clone();
    // An unknown field 9 sent as an empty group, which prost skips.
    group.extend([9 << 3 | 3, 9 << 3 | 4]);
    let mut duplicate = record("d").encode_to_vec();
    // A second time_unix_nano (field 1, fixed64).
    duplicate.push(1 << 3 | 1);
    duplicate.extend((INGEST as u64 - SECOND).to_le_bytes());
    let scope_logs = ScopeLogs {
        log_records: vec![record("u")],
        ..Default::default()
    }
    .encode_to_vec();
    let mut bad_url = len_field(2, &scope_logs);
    bad_url.extend(len_field(3, &[0xff]));
    let mut bad_varint = vec![1 << 3 | 2];
    bad_varint.extend([0xff; 9]);
    bad_varint.push(0x02);

    let mut cases = vec![
        raw(
            B::Truncated,
            Row::ProstRefuses,
            valid[..valid.len() - 1].to_vec(),
        ),
        raw(B::BadVarint, Row::ProstRefuses, bad_varint),
        // Field 1 with wire type 7.
        raw(B::BadKey, Row::ProstRefuses, vec![1 << 3 | 7]),
        raw(B::Group, Row::Stores, group),
        // resource_logs sent as a varint.
        raw(B::WireType, Row::ProstRefuses, vec![1 << 3, 1]),
        raw(B::DuplicateField, Row::Stores, around_record(&duplicate)),
        raw(B::InvalidUtf8, Row::ProstRefuses, len_field(1, &bad_url)),
        case(
            B::EntityRefs,
            Row::Stores,
            ExportLogsServiceRequest {
                resource_logs: vec![ResourceLogs {
                    resource: Some(Resource {
                        entity_refs: vec![EntityRef {
                            r#type: "service".to_owned(),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }),
                    scope_logs: vec![ScopeLogs {
                        log_records: vec![record("e")],
                        ..Default::default()
                    }],
                    schema_url: String::new(),
                }],
            },
        ),
        limited(
            B::TooManyRecords,
            records(vec![record("1"), record("2")]),
            |l| l.max_records_per_request = 1,
        ),
        limited(B::ResolvedLabelBytes, records(vec![record("p")]), |l| {
            l.max_resolved_label_bytes_per_request = 10
        }),
        limited(
            B::TooManyResourceAttributes,
            records(vec![record("r")]),
            |l| l.max_resource_attributes = 0,
        ),
        limited(
            B::TooManyScopeAttributes,
            request(vec![ScopeLogs {
                scope: Some(InstrumentationScope {
                    attributes: vec![string("s", "t")],
                    ..Default::default()
                }),
                log_records: vec![record("s")],
                schema_url: String::new(),
            }]),
            |l| l.max_scope_attributes = 0,
        ),
        limited(
            B::TooManyAttributes,
            records(vec![LogRecord {
                attributes: vec![string("a", "b")],
                ..record("t")
            }]),
            |l| l.max_attributes_per_record = 0,
        ),
        limited(
            B::AttributeKeyTooLong,
            records(vec![LogRecord {
                attributes: vec![string("ab", "c")],
                ..record("k")
            }]),
            |l| l.max_attribute_key_len = 1,
        ),
        limited(
            B::AttributeValueTooLong,
            records(vec![LogRecord {
                attributes: vec![kv("n", V::IntValue(1))],
                ..record("v")
            }]),
            |l| l.max_attribute_value_len = 4,
        ),
        case(
            B::MissingValue,
            Row::NormalizeChanges,
            records(vec![LogRecord {
                attributes: vec![KeyValue {
                    key: "m".to_owned(),
                    ..Default::default()
                }],
                ..record("m")
            }]),
        ),
        case(
            B::StrindexValue,
            Row::NormalizeChanges,
            records(vec![LogRecord {
                attributes: vec![kv("i", V::StringValueStrindex(1))],
                ..record("i")
            }]),
        ),
        limited(B::BodyTooLong, records(vec![record("ab")]), |l| {
            l.max_body_len = 1
        }),
        case(
            B::NonStringBody,
            Row::NotChecked,
            records(vec![LogRecord {
                body: Some(AnyValue {
                    value: Some(V::IntValue(1)),
                }),
                ..record("")
            }]),
        ),
        case(
            B::FutureSkew,
            Row::NormalizeChanges,
            records(vec![LogRecord {
                time_unix_nano: INGEST as u64 + 11 * 60 * SECOND,
                ..record("f")
            }]),
        ),
        case(
            B::TooOld,
            Row::NormalizeChanges,
            records(vec![LogRecord {
                time_unix_nano: INGEST as u64 - 3 * 3600 * SECOND,
                ..record("o")
            }]),
        ),
        case(
            B::Severity,
            Row::NotChecked,
            records(vec![LogRecord {
                severity_number: 300,
                ..record("s")
            }]),
        ),
        case(
            B::IdLength,
            Row::NotChecked,
            records(vec![LogRecord {
                trace_id: vec![1, 2, 3],
                ..record("t")
            }]),
        ),
        case(
            B::EmptyGroup,
            Row::Stores,
            request(vec![
                ScopeLogs {
                    log_records: vec![record("g")],
                    ..Default::default()
                },
                ScopeLogs::default(),
            ]),
        ),
        case(
            B::StructuredValue,
            Row::Stores,
            records(vec![LogRecord {
                attributes: vec![kv(
                    "list",
                    V::ArrayValue(ArrayValue {
                        values: vec![AnyValue {
                            value: Some(V::IntValue(1)),
                        }],
                    }),
                )],
                ..record("l")
            }]),
        ),
    ];
    let mut ipcrypt = case(B::IpcryptRules, Row::Stores, records(vec![record("c")]));
    ipcrypt.ipcrypt = true;
    cases.push(ipcrypt);
    let mut cap = case(
        B::ColumnCap,
        Row::Stores,
        records(vec![LogRecord {
            attributes: vec![string("a", "1"), string("b", "2")],
            ..record("c")
        }]),
    );
    cap.max_columns = 1;
    cases.push(cap);
    let mut no_shards = case(B::NoShards, Row::NotChecked, records(vec![record("z")]));
    no_shards.shard_count = 0;
    cases.push(no_shards);
    cases
}

#[test]
fn each_bail_reason_has_a_trigger() {
    let none = TenantRules::none();
    let rules = rules_on("client.ip");
    let mut triggered = BTreeSet::new();
    for c in bail_cases() {
        let cfg = WalkConfig {
            limits: &c.limits,
            rules: if c.ipcrypt { &rules } else { &none },
            ingest_ts_ns: INGEST,
            shard_count: c.shard_count,
            max_columns: c.max_columns,
        };
        let what = c.reason.as_str();
        match walk_logs(RequestBytes::Contiguous(&c.bytes), &cfg) {
            WalkOutcome::Bail(got) => assert_eq!(got, c.reason, "{what}"),
            WalkOutcome::Walked(_) => panic!("{what}: walked"),
        }
        let row = match row_path(&c.bytes, &cfg) {
            RowPath::ProstRefuses(_) => Row::ProstRefuses,
            RowPath::NormalizeChanges(_) => Row::NormalizeChanges,
            RowPath::Stores { .. } => Row::Stores,
        };
        if c.row != Row::NotChecked {
            assert_eq!(row, c.row, "{what}: today's path");
        }
        assert!(triggered.insert(c.reason.as_str()), "{what} twice");
    }
    // Unit tests in src/logs_direct.rs trigger these three: no request
    // reaches them through the public entry.
    let internal = [
        BailReason::StreamCollision,
        BailReason::TooLarge,
        BailReason::AppenderRefused,
    ];
    let want: BTreeSet<&str> = BailReason::ALL
        .iter()
        .filter(|r| !internal.contains(r))
        .map(|r| r.as_str())
        .collect();
    assert_eq!(triggered, want);
}

/// The one record prost decodes from a request built by `around_record`.
fn decoded_record(bytes: &[u8]) -> LogRecord {
    let mut req = ExportLogsServiceRequest::decode(bytes).expect("prost decodes the request");
    req.resource_logs
        .remove(0)
        .scope_logs
        .remove(0)
        .log_records
        .remove(0)
}

/// A singular field sent twice, where prost overwrites or merges, bails with
/// `DuplicateField`; each case also pins what prost makes of it, so a walker
/// that read the field once would have to match that instead.
#[test]
fn duplicate_fields_bail_where_prost_merges_or_overwrites() {
    let limits = LogIngestLimits::default();
    let rules = TenantRules::none();
    let cfg = config(&limits, &rules);
    let base = LogRecord {
        time_unix_nano: INGEST as u64 - SECOND,
        ..Default::default()
    }
    .encode_to_vec();
    let any = |v: V| AnyValue { value: Some(v) }.encode_to_vec();
    let with = |fields: &[Vec<u8>]| -> Vec<u8> {
        let mut record = base.clone();
        for f in fields {
            record.extend_from_slice(f);
        }
        around_record(&record)
    };
    // An AnyValue holding string_value "a", then int_value 7.
    let mut two_members = len_field(1, b"a");
    two_members.extend(varint(3 << 3));
    two_members.extend(varint(7));
    let mut kv_two_members = len_field(1, b"k");
    kv_two_members.extend(len_field(2, &two_members));

    let walk = |bytes: &[u8], what: &str| match walk_logs(RequestBytes::Contiguous(bytes), &cfg) {
        WalkOutcome::Bail(reason) => assert_eq!(reason, BailReason::DuplicateField, "{what}"),
        WalkOutcome::Walked(_) => panic!("{what}: walked"),
    };

    // Two bodies: prost merges the second AnyValue into the first, so a set
    // member replaces the first body ...
    let bytes = with(&[
        len_field(5, &any(V::StringValue("a".to_owned()))),
        len_field(5, &any(V::StringValue("b".to_owned()))),
    ]);
    walk(&bytes, "two string bodies");
    assert_eq!(
        decoded_record(&bytes).body,
        Some(AnyValue {
            value: Some(V::StringValue("b".to_owned()))
        }),
        "prost keeps the second body"
    );
    match row_path(&bytes, &cfg) {
        RowPath::Stores { records, .. } => assert_eq!(records[0].body, "b"),
        _ => panic!("two string bodies: today's path does not store"),
    }

    // ... and an empty one leaves the first in place.
    let bytes = with(&[
        len_field(5, &any(V::StringValue("a".to_owned()))),
        len_field(5, &[]),
    ]);
    walk(&bytes, "a string body then an empty body");
    assert_eq!(
        decoded_record(&bytes).body,
        Some(AnyValue {
            value: Some(V::StringValue("a".to_owned()))
        }),
        "prost keeps the first body"
    );
    match row_path(&bytes, &cfg) {
        RowPath::Stores { records, .. } => assert_eq!(records[0].body, "a"),
        _ => panic!("string then empty body: today's path does not store"),
    }

    // Two members of the AnyValue oneof: prost keeps the last, so the body
    // is an integer, which normalize stores as its decimal text.
    let bytes = with(&[len_field(5, &two_members)]);
    walk(&bytes, "a body with string_value then int_value");
    assert_eq!(
        decoded_record(&bytes).body,
        Some(AnyValue {
            value: Some(V::IntValue(7))
        }),
        "prost keeps the last oneof member"
    );
    match row_path(&bytes, &cfg) {
        RowPath::Stores { records, .. } => assert_eq!(records[0].body, "7"),
        _ => panic!("body oneof: today's path does not store"),
    }

    // The same in an attribute value: prost keeps the integer, which
    // normalize stores.
    let bytes = with(&[len_field(6, &kv_two_members)]);
    walk(&bytes, "an attribute with string_value then int_value");
    assert_eq!(
        decoded_record(&bytes).attributes,
        vec![kv("k", V::IntValue(7))],
        "prost keeps the last oneof member"
    );
    match row_path(&bytes, &cfg) {
        RowPath::Stores { records, .. } => {
            assert_eq!(records[0].attrs, vec![("k".to_owned(), AttrValue::I64(7))])
        }
        _ => panic!("attribute oneof: today's path does not store"),
    }
}

/// A projected label total exactly at `max_resolved_label_bytes_per_request`
/// is accepted on both paths, and one byte over it is refused on both.
#[test]
fn projected_label_total_at_the_limit_walks_and_one_byte_over_refuses() {
    let rules = TenantRules::none();
    let bytes = seed_full();
    let req = ExportLogsServiceRequest::decode(bytes.as_slice()).expect("prost decodes the seed");
    let total = project_log_resolved_label_bytes(&req, &LogIngestLimits::default(), &rules).get();

    let at = LogIngestLimits {
        max_resolved_label_bytes_per_request: total,
        ..LogIngestLimits::default()
    };
    let cfg = config(&at, &rules);
    for split in [Split::Contiguous, Split::Bytes] {
        assert_eq!(
            differential_split(&bytes, split, &cfg, "at the limit"),
            None,
            "{split:?}: the walker refuses a total at the limit"
        );
    }

    let over = LogIngestLimits {
        max_resolved_label_bytes_per_request: total - 1,
        ..LogIngestLimits::default()
    };
    let cfg = config(&over, &rules);
    for split in [Split::Contiguous, Split::Bytes] {
        assert_eq!(
            differential_split(&bytes, split, &cfg, "one byte over"),
            Some(BailReason::ResolvedLabelBytes),
            "{split:?}"
        );
    }
    let projected = project_log_resolved_label_bytes(&req, &over, &rules);
    assert_eq!(projected.get(), total);
    let out = normalize_logs_projected(req, &over, &rules, INGEST, projected);
    assert!(out.records.is_empty(), "today's path stores nothing");
    assert!(
        matches!(
            out.rejected.as_slice(),
            [LogRejection::ResolvedLabelBytesExceeded { .. }]
        ),
        "today's path refuses: {:?}",
        out.rejected
    );
}
