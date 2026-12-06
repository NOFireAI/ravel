//! The bloom staging fixture (issue #4943), shared by `bloom_staging.rs` and
//! `bloom_staging_probe.rs`. It is shaped like the RLOG writer benchmark's
//! (`rlog_writer_path_ab --fixture`, issue #3853): forty streams, rows of one
//! stream adjacent in a block, attribute values repeated within a stream, and
//! bodies drawn from a sixteen-word vocabulary. It uses only writer API that
//! predates the front caches, so the probe builds against either tree.
#![allow(dead_code)]

use ravel_logseg::{
    AttrValue, ColumnarLogBatch, LogRecord, LogStreamId, ObjectIdentity, RlogConfig, RlogWriter,
    stream_attrs_bytes,
};
use ravel_types::logstream::log_stream_id;

pub const WORDS: [&str; 16] = [
    "request",
    "completed",
    "failed",
    "retrying",
    "upstream",
    "timeout",
    "cache",
    "miss",
    "user",
    "session",
    "query",
    "rows",
    "worker",
    "queue",
    "lease",
    "flushed",
];
pub const METHODS: [&str; 4] = ["GET", "POST", "PUT", "DELETE"];
pub const STREAMS: usize = 40;
/// Four full blocks at the default `block_target_records` of 8192.
pub const RECORDS: usize = 4 * 8192;

/// SplitMix64: the fixture needs a fixed sequence, not a good generator.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn chance(&mut self, p: f64) -> bool {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64 <= p
    }
}

/// The benchmark fixture's record shape: `method` from four values,
/// `request_id` (70%) a unique 16-hex-digit id, `status` an integer, `user`
/// (50%) from 300 values, `latency` (30%) a float, severity `INFO`, and a
/// body of 4 to 11 vocabulary words.
pub fn fixture_records(records: usize) -> Vec<LogRecord> {
    let mut rng = Rng(0x3853);
    let streams: Vec<(LogStreamId, Vec<u8>)> = (0..STREAMS)
        .map(|s| {
            let res = vec![
                (
                    "app".to_string(),
                    AttrValue::Str(format!("app-{:02}", s / 8)),
                ),
                ("pod".to_string(), AttrValue::Str(format!("pod-{s:03}"))),
            ];
            (
                log_stream_id(&res, "", "", &[]),
                stream_attrs_bytes(&res, "", "", &[]),
            )
        })
        .collect();
    let start = 495_000i64 * 3_600_000_000_000;
    let mut out: Vec<LogRecord> = (0..records)
        .map(|_| {
            let (id, blob) = &streams[rng.below(STREAMS)];
            let ts = start + rng.below(700_000_000) as i64;
            let mut attrs = vec![(
                "method".to_string(),
                AttrValue::Str(METHODS[rng.below(METHODS.len())].to_string()),
            )];
            if rng.chance(0.7) {
                attrs.push((
                    "request_id".to_string(),
                    AttrValue::Str(format!("{:016x}", rng.next())),
                ));
            }
            attrs.push((
                "status".to_string(),
                AttrValue::I64([200, 200, 201, 404, 500][rng.below(5)]),
            ));
            if rng.chance(0.5) {
                attrs.push((
                    "user".to_string(),
                    AttrValue::Str(format!("user-{}", rng.below(300))),
                ));
            }
            if rng.chance(0.3) {
                attrs.push((
                    "latency".to_string(),
                    AttrValue::F64(rng.below(100_000) as f64 / 1000.0),
                ));
            }
            let body = (0..4 + rng.below(8))
                .map(|_| WORDS[rng.below(WORDS.len())])
                .collect::<Vec<_>>()
                .join(" ");
            LogRecord {
                stream_id: *id,
                stream_attrs: blob.clone(),
                ts_ns: ts,
                observed_ts_ns: ts + 1_000,
                severity_num: 9,
                severity_text: "INFO".to_string(),
                body,
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs,
            }
        })
        .collect();
    out.sort_by_key(|r| (r.stream_id, r.ts_ns));
    out
}

pub fn identity() -> ObjectIdentity {
    ObjectIdentity {
        tenant_hash: [0x49; 16],
        shard: 0,
        writer_id: [0x43; 16],
        writer_epoch: 1,
        writer_seq: 1,
    }
}

pub fn writer(token_blooms: bool) -> RlogWriter {
    let w = RlogWriter::new(RlogConfig::default(), identity());
    if token_blooms {
        w
    } else {
        w.without_token_blooms()
    }
}

pub fn write_rows(records: Vec<LogRecord>, token_blooms: bool) -> Vec<u8> {
    let mut w = writer(token_blooms);
    for r in records {
        w.push(r).expect("push");
    }
    w.finish().expect("finish")
}

pub fn write_columnar(batch: ColumnarLogBatch, token_blooms: bool) -> Vec<u8> {
    let mut w = writer(token_blooms);
    w.push_columnar(batch).expect("push_columnar");
    w.finish().expect("finish")
}
