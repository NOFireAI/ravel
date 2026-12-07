//! Issue #4958: the OTLP body decode paths. An identity body is decoded from
//! its contiguous slice and a gzip body through its inflate chunks; these
//! tests pin that both produce the same message or the same error, and that
//! the gzip chunking and its charge are what they were.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, InstrumentationScope, KeyValue, KeyValueList,
};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;
use ravel_ingest::{AdmissionLimits, IngestByteBudgetLimit};
use ravel_object_store::memory::MemoryStore;

use super::*;
use crate::otlp_http::tests::{TENANT, gzip, gzip_headers, state_with_store_and_budget};

/// A deterministic xorshift generator, so every fixture is the same bytes on
/// every run without a seeded-RNG dependency.
pub(super) struct Rng(u64);

impl Rng {
    pub(super) fn new(seed: u64) -> Self {
        Self(seed | 1)
    }

    pub(super) fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    pub(super) fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
}

/// A string of `len` bytes, ASCII with one multi-byte character when long
/// enough, so a UTF-8 check runs over a character that a chunk boundary can
/// split.
fn text(rng: &mut Rng, len: usize) -> String {
    let mut out = String::with_capacity(len);
    while out.len() + 2 <= len && out.len() < 3 {
        out.push('é');
    }
    while out.len() < len {
        out.push(char::from(b'a' + rng.below(26) as u8));
    }
    out
}

/// A string length drawn so that empty, one-byte, two-byte and three-byte
/// length varints all occur.
fn text_len(rng: &mut Rng) -> usize {
    match rng.below(16) {
        0 => 0,
        1 => 200 + rng.below(300) as usize,
        2 if rng.below(8) == 0 => 16_400 + rng.below(100) as usize,
        _ => 1 + rng.below(40) as usize,
    }
}

/// An attribute value, nested up to `depth` levels of arrays and key-value
/// lists, with integers chosen to need every varint width up to ten bytes.
fn any_value(rng: &mut Rng, depth: u32) -> AnyValue {
    let pick = if depth == 0 {
        rng.below(5)
    } else {
        rng.below(7)
    };
    let value = match pick {
        0 => {
            let len = text_len(rng);
            Value::StringValue(text(rng, len))
        }
        1 => Value::BoolValue(rng.below(2) == 1),
        2 => Value::IntValue(match rng.below(4) {
            0 => i64::MIN,
            1 => -1,
            2 => i64::MAX,
            _ => (rng.next() >> rng.below(64)) as i64,
        }),
        3 => Value::DoubleValue(f64::from_bits(rng.next() & !(0x7ff_u64 << 52))),
        4 => Value::BytesValue((0..rng.below(24)).map(|_| rng.next() as u8).collect()),
        5 => Value::ArrayValue(ArrayValue {
            values: (0..rng.below(4))
                .map(|_| any_value(rng, depth - 1))
                .collect(),
        }),
        _ => Value::KvlistValue(KeyValueList {
            values: (0..rng.below(4))
                .map(|_| key_value(rng, depth - 1))
                .collect(),
        }),
    };
    AnyValue { value: Some(value) }
}

fn key_value(rng: &mut Rng, depth: u32) -> KeyValue {
    let key_len = 1 + rng.below(30) as usize;
    KeyValue {
        key: text(rng, key_len),
        value: Some(any_value(rng, depth)),
        ..Default::default()
    }
}

/// Shape of a generated logs request.
#[derive(Debug, Clone, Copy)]
pub(super) struct LogsShape {
    pub(super) resources: usize,
    pub(super) scopes: usize,
    pub(super) records: usize,
    pub(super) attributes: usize,
}

/// A logs request of `shape`, deterministic in `seed`: several resources and
/// scopes, attributes with long, empty and multi-byte strings, nested values
/// and integers of every varint width.
pub(super) fn logs_request(seed: u64, shape: LogsShape) -> ExportLogsServiceRequest {
    let mut rng = Rng::new(seed);
    let resource_logs = (0..shape.resources)
        .map(|_| ResourceLogs {
            resource: Some(Resource {
                attributes: (0..3).map(|_| key_value(&mut rng, 0)).collect(),
                ..Default::default()
            }),
            scope_logs: (0..shape.scopes)
                .map(|_| ScopeLogs {
                    scope: Some(InstrumentationScope {
                        name: text(&mut rng, 12),
                        version: String::new(),
                        attributes: vec![key_value(&mut rng, 1)],
                        dropped_attributes_count: rng.below(3) as u32,
                    }),
                    log_records: (0..shape.records)
                        .map(|_| log_record(&mut rng, shape.attributes))
                        .collect(),
                    schema_url: String::new(),
                })
                .collect(),
            schema_url: "https://opentelemetry.io/schemas/1.21.0".to_string(),
        })
        .collect();
    ExportLogsServiceRequest { resource_logs }
}

fn log_record(rng: &mut Rng, attributes: usize) -> LogRecord {
    let body_len = text_len(rng);
    LogRecord {
        time_unix_nano: 1_765_000_000_000_000_000 + rng.below(1_000_000_000),
        observed_time_unix_nano: rng.next(),
        severity_number: rng.below(25) as i32,
        severity_text: ["INFO", "WARN", "", "ERROR"][rng.below(4) as usize].to_string(),
        body: Some(AnyValue {
            value: Some(Value::StringValue(text(rng, body_len))),
        }),
        attributes: (0..attributes).map(|_| key_value(rng, 2)).collect(),
        dropped_attributes_count: u32::MAX >> rng.below(32),
        flags: rng.below(2) as u32,
        trace_id: (0..16).map(|_| rng.next() as u8).collect(),
        span_id: (0..8).map(|_| rng.next() as u8).collect(),
        event_name: String::new(),
    }
}

/// The gzip fixture the chunk pin uses: a fixed logs request, deflated once.
fn pinned_gzip_fixture() -> (Vec<u8>, Vec<u8>) {
    let shape = LogsShape {
        resources: 2,
        scopes: 2,
        records: 60,
        attributes: 12,
    };
    let encoded = logs_request(4958, shape).encode_to_vec();
    let compressed = gzip(&encoded);
    (encoded, compressed)
}

/// Inflate chunk lengths of [`pinned_gzip_fixture`], captured on the code
/// before the contiguous identity decode existed.
const PINNED_CHUNK_LENS: [usize; 7] = [47852, 48944, 48266, 48682, 47714, 48663, 20948];

/// The inflate keeps its chunking and its charge: for a fixed compressed body
/// the retained chunk lengths, and the charge taken for each chunk, are byte
/// for byte what they were before the contiguous identity decode existed, and
/// the body handed to decode keeps them as separate chunks rather than one
/// concatenated buffer.
#[tokio::test]
async fn the_gzip_chunk_lengths_and_charge_are_pinned() {
    let (encoded, compressed) = pinned_gzip_fixture();
    assert_eq!(
        (encoded.len(), compressed.len()),
        (311_069, 211_049),
        "the fixture itself is unchanged"
    );
    assert_eq!(PINNED_CHUNK_LENS.iter().sum::<usize>(), encoded.len());

    let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(256 * 1024 * 1024));
    let (chunks, charges) =
        decompress_gzip_capped_charged(&compressed, MAX_DECOMPRESSED_OTLP_BODY_BYTES, &budget)
            .expect("the fixture inflates");
    let lens: Vec<usize> = chunks.iter().map(Bytes::len).collect();
    let charged: Vec<u64> = charges.iter().map(IngestByteCharge::bytes).collect();
    assert_eq!(lens, PINNED_CHUNK_LENS);
    assert_eq!(charged, PINNED_CHUNK_LENS.map(|len| len as u64));
    drop(charges);
    assert_eq!(budget.in_flight_bytes(), 0);

    let state = state_with_store_and_budget(
        Arc::new(MemoryStore::new()),
        AdmissionLimits::default(),
        budget.clone(),
    );
    let (body, charges) = admit_and_decode_body(
        &state,
        &gzip_headers(),
        &TenantId::new(TENANT),
        Signal::Logs,
        Bytes::from(compressed),
    )
    .await
    .expect("the fixture is admitted");
    let charged: Vec<u64> = charges.iter().map(IngestByteCharge::bytes).collect();
    assert_eq!(
        body.chunk_lens(),
        PINNED_CHUNK_LENS,
        "the body reaches decode as the inflate chunks, not concatenated"
    );
    assert_eq!(charged, PINNED_CHUNK_LENS.map(|len| len as u64));
    assert_eq!(budget.in_flight_bytes(), encoded.len() as u64);

    let decoded: ExportLogsServiceRequest = body.decode().expect("the fixture decodes");
    drop(charges);
    assert_eq!(decoded.encode_to_vec(), encoded);
    assert_eq!(budget.in_flight_bytes(), 0);
}
