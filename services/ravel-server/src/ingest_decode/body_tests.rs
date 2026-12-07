//! Issue #4958: the OTLP body decode paths. An identity body is decoded from
//! its contiguous slice and a gzip body through its inflate chunks; these
//! tests pin that both produce the same message or the same error, and that
//! the gzip chunking and its charge are what they were.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::time::Instant;

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, InstrumentationScope, KeyValue, KeyValueList,
};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::metric::Data;
use opentelemetry_proto::tonic::metrics::v1::number_data_point;
use opentelemetry_proto::tonic::metrics::v1::{
    Gauge, Histogram, HistogramDataPoint, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
    Sum,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::span::{Event, Link};
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span, Status};
use proptest::prelude::*;
use prost::Message;
use ravel_ingest::{AdmissionLimits, IngestByteBudgetLimit};
use ravel_object_store::memory::MemoryStore;

use super::*;
use crate::otlp_http::tests::{TENANT, gzip, gzip_headers, state_with_store_and_budget};

/// A deterministic xorshift generator, so every fixture is the same bytes on
/// every run without a seeded-RNG dependency.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed | 1)
    }

    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn below(&mut self, n: u64) -> u64 {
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
struct LogsShape {
    resources: usize,
    scopes: usize,
    records: usize,
    attributes: usize,
}

/// A logs request of `shape`, deterministic in `seed`: several resources and
/// scopes, attributes with long, empty and multi-byte strings, nested values
/// and integers of every varint width.
fn logs_request(seed: u64, shape: LogsShape) -> ExportLogsServiceRequest {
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

fn metrics_request(seed: u64, metrics: usize) -> ExportMetricsServiceRequest {
    let mut rng = Rng::new(seed);
    let metrics = (0..metrics)
        .map(|index| {
            let points = 1 + rng.below(4) as usize;
            let data = match index % 3 {
                0 => Data::Gauge(Gauge {
                    data_points: (0..points).map(|_| number_point(&mut rng)).collect(),
                }),
                1 => Data::Sum(Sum {
                    data_points: (0..points).map(|_| number_point(&mut rng)).collect(),
                    aggregation_temporality: 2,
                    is_monotonic: true,
                }),
                _ => Data::Histogram(Histogram {
                    data_points: (0..points)
                        .map(|_| HistogramDataPoint {
                            attributes: (0..rng.below(6)).map(|_| key_value(&mut rng, 1)).collect(),
                            time_unix_nano: rng.next(),
                            count: rng.next(),
                            sum: Some(-0.0),
                            bucket_counts: (0..rng.below(8)).map(|_| rng.next()).collect(),
                            explicit_bounds: (0..rng.below(7)).map(|i| i as f64 * 2.5).collect(),
                            ..Default::default()
                        })
                        .collect(),
                    aggregation_temporality: 1,
                }),
            };
            let name_len = 1 + rng.below(60) as usize;
            Metric {
                name: text(&mut rng, name_len),
                description: String::new(),
                unit: "ms".to_string(),
                data: Some(data),
                ..Default::default()
            }
        })
        .collect();
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: Some(Resource {
                attributes: (0..4).map(|_| key_value(&mut rng, 0)).collect(),
                ..Default::default()
            }),
            scope_metrics: vec![ScopeMetrics {
                metrics,
                ..Default::default()
            }],
            schema_url: String::new(),
        }],
    }
}

fn number_point(rng: &mut Rng) -> NumberDataPoint {
    NumberDataPoint {
        attributes: (0..rng.below(8)).map(|_| key_value(rng, 1)).collect(),
        start_time_unix_nano: rng.next(),
        time_unix_nano: rng.next(),
        value: Some(if rng.below(2) == 0 {
            number_data_point::Value::AsInt(i64::MIN + rng.below(3) as i64)
        } else {
            number_data_point::Value::AsDouble(f64::from_bits(rng.next() & !(0x7ff_u64 << 52)))
        }),
        ..Default::default()
    }
}

fn traces_request(seed: u64, spans: usize) -> ExportTraceServiceRequest {
    let mut rng = Rng::new(seed);
    let spans = (0..spans)
        .map(|_| {
            let name_len = text_len(&mut rng);
            Span {
                trace_id: (0..16).map(|_| rng.next() as u8).collect(),
                span_id: (0..8).map(|_| rng.next() as u8).collect(),
                parent_span_id: (0..rng.below(2) * 8).map(|_| rng.next() as u8).collect(),
                name: text(&mut rng, name_len),
                kind: rng.below(6) as i32,
                start_time_unix_nano: rng.next(),
                end_time_unix_nano: rng.next(),
                attributes: (0..rng.below(12)).map(|_| key_value(&mut rng, 2)).collect(),
                events: (0..rng.below(3))
                    .map(|_| Event {
                        time_unix_nano: rng.next(),
                        name: text(&mut rng, 9),
                        attributes: vec![key_value(&mut rng, 1)],
                        dropped_attributes_count: 0,
                    })
                    .collect(),
                links: (0..rng.below(2))
                    .map(|_| Link {
                        trace_id: vec![9; 16],
                        span_id: vec![4; 8],
                        flags: u32::MAX,
                        ..Default::default()
                    })
                    .collect(),
                status: Some(Status {
                    message: String::new(),
                    code: 2,
                }),
                ..Default::default()
            }
        })
        .collect();
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: None,
            scope_spans: vec![ScopeSpans {
                spans,
                ..Default::default()
            }],
            schema_url: String::new(),
        }],
    }
}

/// `ChunkedBody` as it was before the contiguous identity decode: the oracle
/// for "the same error as today" and the old path of the cost probe.
struct LegacyChunkedBody {
    chunks: Vec<Bytes>,
    cursor: usize,
    remaining: usize,
}

impl LegacyChunkedBody {
    fn new(chunks: Vec<Bytes>) -> Self {
        let remaining = chunks.iter().map(Bytes::len).sum();
        Self {
            chunks,
            cursor: 0,
            remaining,
        }
    }
}

impl Buf for LegacyChunkedBody {
    fn remaining(&self) -> usize {
        self.remaining
    }

    fn chunk(&self) -> &[u8] {
        self.chunks
            .get(self.cursor)
            .map_or(&[][..], |chunk| chunk.as_ref())
    }

    fn advance(&mut self, cnt: usize) {
        let mut left = cnt.min(self.remaining);
        while left > 0 {
            let Some(current) = self.chunks.get_mut(self.cursor) else {
                break;
            };
            let taken = left.min(current.len());
            current.advance(taken);
            left -= taken;
            self.remaining -= taken;
            if current.is_empty() {
                self.cursor += 1;
            }
        }
    }
}

/// `body` cut at each of `cuts` (sorted, clamped, duplicates kept, so empty
/// chunks occur too).
fn pieces(body: &[u8], cuts: &[usize]) -> Vec<Bytes> {
    let mut cuts: Vec<usize> = cuts.iter().map(|cut| (*cut).min(body.len())).collect();
    cuts.sort_unstable();
    let mut out = Vec::with_capacity(cuts.len() + 1);
    let mut start = 0;
    for cut in cuts {
        out.push(Bytes::copy_from_slice(&body[start..cut]));
        start = cut;
    }
    out.push(Bytes::copy_from_slice(&body[start..]));
    out
}

/// A decode result in a comparable form: the message, or the error text the
/// handler would put in its 400 body.
fn outcome<M: Message>(result: Result<M, prost::DecodeError>) -> Result<M, String> {
    result.map_err(|err| err.to_string())
}

/// Walks the chunked body cut at `cuts` twice, once with advances of one to
/// seven bytes (which end inside chunks, at their ends and past them) and
/// once a whole chunk at a time (which always ends at a chunk's end), and
/// asserts after every advance that `chunk` is a non-empty run of the bytes
/// at the walk's position and `remaining` counts the rest. A `Buf` that broke
/// this would send prost's copy loops round an empty chunk forever, so this
/// runs before any decode and fails instead.
fn assert_walks_as_slice(body: &[u8], cuts: &[usize]) {
    for whole_chunks in [false, true] {
        let mut buf = ChunkedBody::new(pieces(body, cuts));
        let mut position = 0;
        for step in (1..=7).cycle() {
            assert_eq!(buf.remaining(), body.len() - position, "cuts {cuts:?}");
            let chunk = buf.chunk();
            if position == body.len() {
                assert!(chunk.is_empty(), "cuts {cuts:?}");
                break;
            }
            assert!(
                !chunk.is_empty() && body[position..].starts_with(chunk),
                "cuts {cuts:?}: chunk at {position} is not the body's next bytes"
            );
            let step = if whole_chunks {
                chunk.len()
            } else {
                step.min(body.len() - position)
            };
            buf.advance(step);
            position += step;
        }
    }
}

/// Decodes `body` from its contiguous slice and through the chunked body cut
/// at `cuts`, asserts the two agree (message and re-encoding, or error
/// text), and returns the contiguous result.
fn assert_paths_agree<M>(body: &[u8], cuts: &[usize]) -> Result<M, String>
where
    M: Message + Default + PartialEq,
{
    assert_walks_as_slice(body, cuts);
    let contiguous = outcome(OtlpBody::Contiguous(Bytes::copy_from_slice(body)).decode::<M>());
    let chunked = outcome(OtlpBody::Chunked(ChunkedBody::new(pieces(body, cuts))).decode::<M>());
    let agree = match (&contiguous, &chunked) {
        (Ok(left), Ok(right)) => left == right && left.encode_to_vec() == right.encode_to_vec(),
        (Err(left), Err(right)) => left == right,
        _ => false,
    };
    // A summary rather than the messages' Debug form, which for a large
    // request is slow enough to stall proptest's shrinking.
    assert!(
        agree,
        "cuts {cuts:?}: contiguous {} against chunked {}",
        summary(&contiguous),
        summary(&chunked)
    );
    contiguous
}

fn summary<M: Message>(outcome: &Result<M, String>) -> String {
    match outcome {
        Ok(message) => format!("Ok({} bytes)", message.encoded_len()),
        Err(err) => format!("Err({err})"),
    }
}

/// The contiguous decode equals the chunked one with the body split into two
/// chunks at every byte offset, and with a few random multi-chunk splits.
fn assert_every_split_agrees<M>(encoded: &[u8], seed: u64)
where
    M: Message + Default + PartialEq,
{
    let expected = assert_paths_agree::<M>(encoded, &[]).expect("the fixture decodes");
    assert_eq!(expected.encode_to_vec(), encoded, "the fixture round-trips");
    for cut in 0..=encoded.len() {
        assert_paths_agree::<M>(encoded, &[cut]).expect("a split body decodes");
    }
    let mut rng = Rng::new(seed);
    for _ in 0..16 {
        let cuts: Vec<usize> = (0..1 + rng.below(12))
            .map(|_| rng.below(encoded.len() as u64 + 1) as usize)
            .collect();
        let decoded = assert_paths_agree::<M>(encoded, &cuts).expect("a split body decodes");
        assert!(decoded == expected, "cuts {cuts:?}");
    }
}

#[test]
fn logs_decode_the_same_from_the_slice_and_from_every_split() {
    let shape = LogsShape {
        resources: 3,
        scopes: 2,
        records: 3,
        attributes: 6,
    };
    let encoded = logs_request(17, shape).encode_to_vec();
    assert!(
        (2_000..40_000).contains(&encoded.len()),
        "fixture size {}",
        encoded.len()
    );
    assert_every_split_agrees::<ExportLogsServiceRequest>(&encoded, 1);
}

#[test]
fn metrics_decode_the_same_from_the_slice_and_from_every_split() {
    let encoded = metrics_request(23, 12).encode_to_vec();
    assert!(
        (1_000..40_000).contains(&encoded.len()),
        "fixture size {}",
        encoded.len()
    );
    assert_every_split_agrees::<ExportMetricsServiceRequest>(&encoded, 2);
}

#[test]
fn traces_decode_the_same_from_the_slice_and_from_every_split() {
    let encoded = traces_request(29, 10).encode_to_vec();
    assert!(
        (1_000..40_000).contains(&encoded.len()),
        "fixture size {}",
        encoded.len()
    );
    assert_every_split_agrees::<ExportTraceServiceRequest>(&encoded, 3);
}

/// Truncated at every byte offset, a one-resource request fails on the
/// contiguous path, on the chunked path (split at a second offset too), and
/// on the chunked body as it was before this change, all with the same error
/// text, so the handler's 400 body is unchanged. A one-resource request is one
/// top-level field, so no prefix ends on a field boundary.
#[test]
fn a_truncated_body_fails_with_the_same_error_on_every_path() {
    let shape = LogsShape {
        resources: 1,
        scopes: 2,
        records: 2,
        attributes: 4,
    };
    let encoded = logs_request(31, shape).encode_to_vec();
    assert!(encoded.len() < 20_000, "fixture size {}", encoded.len());
    for cut in 1..encoded.len() {
        let prefix = &encoded[..cut];
        let contiguous = assert_paths_agree::<ExportLogsServiceRequest>(prefix, &[cut / 2])
            .expect_err("a truncated body is an error");
        let legacy = outcome(ExportLogsServiceRequest::decode(LegacyChunkedBody::new(
            vec![Bytes::copy_from_slice(prefix)],
        )))
        .expect_err("a truncated body is an error before this change too");
        assert_eq!(contiguous, legacy, "cut {cut}");
    }
}

/// The offset of `needle` in `haystack`.
fn find(haystack: &[u8], needle: &[u8]) -> usize {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
        .expect("needle present")
}

/// A string (with its two-byte length prefix and a two-byte character) and
/// a ten-byte varint, each cut in the middle by a chunk boundary, decode as
/// they do from the slice.
#[test]
fn a_value_cut_by_a_chunk_boundary_decodes() {
    let marker = format!("é{}", "s".repeat(298));
    let request = ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records: vec![LogRecord {
                    body: Some(AnyValue {
                        value: Some(Value::StringValue(marker.clone())),
                    }),
                    attributes: vec![KeyValue {
                        key: "k".to_string(),
                        value: Some(AnyValue {
                            value: Some(Value::IntValue(i64::MIN)),
                        }),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let encoded = request.encode_to_vec();
    let string_at = find(&encoded, marker.as_bytes());
    // AnyValue.int_value is field 3, varint: tag 0x18, then i64::MIN as ten
    // bytes.
    let varint_at = 1 + find(
        &encoded,
        &[
            0x18, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01,
        ],
    );
    let cuts = [
        // Inside the string's two-byte length prefix.
        string_at - 1,
        // Between the two bytes of 'é'.
        string_at + 1,
        // Mid-string.
        string_at + 150,
        // Mid-varint.
        varint_at + 5,
    ];
    for cut in cuts {
        let decoded = assert_paths_agree::<ExportLogsServiceRequest>(&encoded, &[cut])
            .expect("a split body decodes");
        assert_eq!(decoded, request, "cut {cut}");
    }
    let decoded = assert_paths_agree::<ExportLogsServiceRequest>(&encoded, &cuts)
        .expect("a body split four ways decodes");
    assert_eq!(decoded, request);
}

proptest! {
    /// A generated request decodes to the same message from its slice as
    /// through the chunked body at arbitrary splits.
    #[test]
    fn generated_requests_decode_the_same_on_both_paths(
        seed in any::<u64>(),
        resources in 1usize..3,
        scopes in 1usize..3,
        records in 1usize..5,
        attributes in 0usize..10,
        cuts in prop::collection::vec(any::<prop::sample::Index>(), 0..8),
    ) {
        let shape = LogsShape { resources, scopes, records, attributes };
        let encoded = logs_request(seed, shape).encode_to_vec();
        let cuts: Vec<usize> = cuts.iter().map(|cut| cut.index(encoded.len() + 1)).collect();
        let decoded = assert_paths_agree::<ExportLogsServiceRequest>(&encoded, &cuts);
        prop_assert!(decoded.map(|request| request.encode_to_vec()) == Ok(encoded));
    }

    /// Arbitrary bytes, which are mostly malformed, give the same message or
    /// the same error text on both paths.
    #[test]
    fn arbitrary_bytes_decode_the_same_on_both_paths(
        body in prop::collection::vec(any::<u8>(), 0..256),
        cuts in prop::collection::vec(any::<prop::sample::Index>(), 0..6),
    ) {
        let cuts: Vec<usize> = cuts.iter().map(|cut| cut.index(body.len() + 1)).collect();
        let _ = assert_paths_agree::<ExportLogsServiceRequest>(&body, &cuts);
        let _ = assert_paths_agree::<ExportTraceServiceRequest>(&body, &cuts);
        let _ = assert_paths_agree::<ExportMetricsServiceRequest>(&body, &cuts);
    }
}

/// A log record shaped like a structured application log line: a body of a
/// hundred-odd bytes and `attributes` flat attributes, mostly short strings.
fn probe_record(rng: &mut Rng, attributes: usize) -> LogRecord {
    let body_len = 80 + rng.below(120) as usize;
    LogRecord {
        time_unix_nano: 1_765_000_000_000_000_000 + rng.below(1_000_000_000),
        observed_time_unix_nano: 1_765_000_000_000_000_000 + rng.below(1_000_000_000),
        severity_number: 9,
        severity_text: "INFO".to_string(),
        body: Some(AnyValue {
            value: Some(Value::StringValue(text(rng, body_len))),
        }),
        attributes: (0..attributes)
            .map(|index| {
                let key_len = 6 + rng.below(18) as usize;
                let value = if index % 5 == 4 {
                    Value::IntValue(rng.below(100_000) as i64)
                } else {
                    let len = 3 + rng.below(30) as usize;
                    Value::StringValue(text(rng, len))
                };
                KeyValue {
                    key: text(rng, key_len),
                    value: Some(AnyValue { value: Some(value) }),
                    ..Default::default()
                }
            })
            .collect(),
        trace_id: (0..16).map(|_| rng.next() as u8).collect(),
        span_id: (0..8).map(|_| rng.next() as u8).collect(),
        ..Default::default()
    }
}

/// Cost probe for issue #4958, run by hand with an optimised build:
///
/// ```sh
/// cargo test --release -p ravel-server --lib -- --ignored --nocapture identity_decode_cost_probe
/// ```
///
/// Optimise ravel-server itself, not only prost: the decode loops are
/// instantiated in this crate for each `Buf` type, so a per-package
/// opt-level override that leaves ravel-server unoptimised times debug code.
///
/// Decodes one 2,000-record logs request with 38 attributes per record on
/// the old and new identity paths (one-chunk `ChunkedBody` against the slice)
/// and the old and new chunked paths (64 KiB chunks), interleaved, and prints
/// nanoseconds per record with the load average beside each repetition. CPU
/// timings are reported, not asserted (ADR-3492); the figures asserted are
/// the record count each decode produced and the number of rows printed.
#[test]
#[ignore = "cost probe, run by hand with an optimised build"]
fn identity_decode_cost_probe() {
    const RECORDS: usize = 2_000;
    const ATTRIBUTES: usize = 38;
    const REPETITIONS: usize = 7;
    const DECODES_PER_RUN: usize = 20;
    let mut rng = Rng::new(3853);
    let request = ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records: (0..RECORDS)
                    .map(|_| probe_record(&mut rng, ATTRIBUTES))
                    .collect(),
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let encoded = Bytes::from(request.encode_to_vec());
    let chunks: Vec<Bytes> = encoded
        .chunks(INFLATE_CHUNK_BYTES)
        .map(Bytes::copy_from_slice)
        .collect();
    eprintln!(
        "body {} bytes, {} records, {} attributes per record, {} chunks of 64 KiB",
        encoded.len(),
        RECORDS,
        ATTRIBUTES,
        chunks.len()
    );

    let records_of = |request: ExportLogsServiceRequest| -> usize {
        request
            .resource_logs
            .iter()
            .flat_map(|resource| &resource.scope_logs)
            .map(|scope| scope.log_records.len())
            .sum()
    };
    let paths: [(&str, &dyn Fn() -> ExportLogsServiceRequest); 4] = [
        ("identity old (one-chunk ChunkedBody)", &|| {
            ExportLogsServiceRequest::decode(LegacyChunkedBody::new(vec![encoded.clone()]))
                .expect("decodes")
        }),
        ("identity new (contiguous slice)", &|| {
            OtlpBody::Contiguous(encoded.clone())
                .decode()
                .expect("decodes")
        }),
        ("chunked old (64 KiB chunks)", &|| {
            ExportLogsServiceRequest::decode(LegacyChunkedBody::new(chunks.clone()))
                .expect("decodes")
        }),
        ("chunked new (64 KiB chunks)", &|| {
            OtlpBody::Chunked(ChunkedBody::new(chunks.clone()))
                .decode()
                .expect("decodes")
        }),
    ];
    for (_, decode) in &paths {
        assert_eq!(records_of(decode()), RECORDS);
    }
    let mut rows = 0;
    for repetition in 0..REPETITIONS {
        for (name, decode) in &paths {
            let load = std::fs::read_to_string("/proc/loadavg").unwrap_or_default();
            let load = load.split_whitespace().next().unwrap_or("?").to_string();
            let started = Instant::now();
            for _ in 0..DECODES_PER_RUN {
                let decoded = std::hint::black_box(decode());
                assert_eq!(records_of(decoded), RECORDS);
            }
            let ns = started.elapsed().as_nanos() / (DECODES_PER_RUN * RECORDS) as u128;
            eprintln!("rep {repetition} | {name:<38} | {ns:>6} ns/record | load {load}");
            rows += 1;
        }
    }
    assert_eq!(rows, REPETITIONS * paths.len());
}
