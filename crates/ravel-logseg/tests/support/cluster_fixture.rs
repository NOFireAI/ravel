//! Records shaped like the logs ingest bench's cluster request shape
//! (benchmarks/logs-ingest-cpu/README.md, issue #4980): a fleet of 125 hosts
//! and 40 apps, a stream per (host, app) pair, and one shard's quarter of the
//! 5,000 streams in one object. Each record carries its host's 3 string
//! fields, its app's constant fields (short strings and the `replicas`
//! integer), then per-line fields: enum strings from 3 to 5 values and
//! high-cardinality strings and integers with a fresh value per line. Bodies
//! are 100 to 200 bytes of vocabulary words. Every string attribute arrives
//! without a dictionary, as the ingest router hands batches to the writer.
#![allow(dead_code)]

use std::collections::HashSet;

use ravel_logseg::{
    AttrValue, ColumnarLogBatch, LogRecord, LogStreamId, ObjectIdentity, RlogConfig, RlogWriter,
    stream_attrs_bytes,
};
use ravel_types::logstream::log_stream_id;

pub const HOSTS: usize = 125;
pub const APPS: usize = 40;
/// One shard's share of the fleet's streams.
pub const SHARDS: usize = 4;
/// Two full blocks at the default `block_target_records` of 8192.
pub const RECORDS: usize = 2 * 8192;

const CONSTANT_FIELDS: usize = 48;
const CONSTANT_INT_FIELD: usize = 47;
const ENUM_FIELDS: [(&str, &[&str]); 6] = [
    ("http_method", &["GET", "POST", "PUT", "DELETE", "PATCH"]),
    ("status_class", &["2xx", "3xx", "4xx", "5xx"]),
    ("cache_result", &["hit", "miss", "stale"]),
    ("outcome", &["success", "failure", "retry", "timeout"]),
    ("protocol", &["http1", "http2", "grpc"]),
    ("auth_method", &["token", "mtls", "anonymous"]),
];
const HIGH_FIELDS: [&str; 6] = [
    "request_id",
    "trace_id",
    "path",
    "user_id",
    "duration_ms",
    "response_bytes",
];
const LEVELS: [(&str, u8, u64); 4] = [
    ("debug", 5, 10),
    ("info", 9, 80),
    ("warning", 13, 7),
    ("error", 17, 3),
];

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
}

fn short_value(rng: &mut Rng) -> String {
    const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    let len = 2 + rng.below(15);
    (0..len)
        .map(|_| ALPHABET[rng.below(ALPHABET.len())] as char)
        .collect()
}

/// `k` distinct indices below `n`, in draw order.
fn pick_distinct(rng: &mut Rng, n: usize, k: usize) -> Vec<usize> {
    let mut idx: Vec<usize> = (0..n).collect();
    for i in 0..k {
        let j = i + rng.below(n - i);
        idx.swap(i, j);
    }
    idx.truncate(k);
    idx
}

fn vocabulary(rng: &mut Rng) -> Vec<String> {
    const SYLLABLES: [&str; 24] = [
        "ka", "lo", "mi", "ne", "su", "ta", "ri", "po", "de", "ga", "vu", "xe", "bo", "chi", "fa",
        "ju", "ho", "qui", "ze", "wy", "na", "te", "so", "le",
    ];
    let mut seen = HashSet::new();
    let mut words = Vec::new();
    while words.len() < 3_000 {
        let mut w = String::new();
        for _ in 0..1 + rng.below(4) {
            w.push_str(SYLLABLES[rng.below(SYLLABLES.len())]);
        }
        w.truncate(10);
        if w.len() >= 2 && seen.insert(w.clone()) {
            words.push(w);
        }
    }
    words
}

fn body(rng: &mut Rng, vocab: &[String]) -> String {
    let target = 111 + rng.below(90);
    let mut out = String::new();
    loop {
        let w = &vocab[rng.below(vocab.len())];
        let sep = usize::from(!out.is_empty());
        if out.len() + sep + w.len() > target {
            return out;
        }
        if sep == 1 {
            out.push(' ');
        }
        out.push_str(w);
    }
}

#[derive(Clone, Copy)]
enum LineField {
    Enum(usize),
    High(usize),
}

struct App {
    name: String,
    constants: Vec<(String, AttrValue)>,
    per_line: Vec<LineField>,
}

/// `records` cluster-shape records of one shard's streams, sorted as the
/// writer sorts them.
pub fn cluster_records(records: usize) -> Vec<LogRecord> {
    let mut rng = Rng(0x4980);
    let vocab = vocabulary(&mut rng);
    let hosts: Vec<(String, Vec<(String, AttrValue)>)> = (0..HOSTS)
        .map(|h| {
            let fields = ["zone", "instance_type", "os_image"]
                .iter()
                .zip([10, 6, 4])
                .map(|(k, n)| {
                    (
                        k.to_string(),
                        AttrValue::Str(format!("{k}-{}", rng.below(n))),
                    )
                })
                .collect();
            (format!("host{h:03}"), fields)
        })
        .collect();
    let choices: Vec<Vec<AttrValue>> = (0..CONSTANT_FIELDS)
        .map(|f| {
            (0..2 + rng.below(9))
                .map(|_| {
                    if f == CONSTANT_INT_FIELD {
                        AttrValue::I64(1 + rng.below(12) as i64)
                    } else {
                        AttrValue::Str(short_value(&mut rng))
                    }
                })
                .collect()
        })
        .collect();
    let apps: Vec<App> = (0..APPS)
        .map(|a| {
            let n = 22 + rng.below(11);
            let k = (n + 5) / 10;
            let constants = pick_distinct(&mut rng, CONSTANT_FIELDS, n - 2 * k)
                .into_iter()
                .map(|f| {
                    let v = choices[f][rng.below(choices[f].len())].clone();
                    (format!("const_{f:02}"), v)
                })
                .collect();
            let mut per_line: Vec<LineField> = pick_distinct(&mut rng, ENUM_FIELDS.len(), k)
                .into_iter()
                .map(LineField::Enum)
                .collect();
            per_line.extend(
                pick_distinct(&mut rng, HIGH_FIELDS.len(), k)
                    .into_iter()
                    .map(LineField::High),
            );
            App {
                name: format!("app{a:02}"),
                constants,
                per_line,
            }
        })
        .collect();
    let streams: Vec<(usize, usize, LogStreamId, Vec<u8>)> = (0..HOSTS * APPS)
        .filter(|slot| slot % SHARDS == 0)
        .map(|slot| {
            let (h, a) = (slot / APPS, slot % APPS);
            let res = vec![
                ("host.name".to_string(), AttrValue::Str(hosts[h].0.clone())),
                (
                    "service.name".to_string(),
                    AttrValue::Str(apps[a].name.clone()),
                ),
            ];
            (
                h,
                a,
                log_stream_id(&res, "", "", &[]),
                stream_attrs_bytes(&res, "", "", &[]),
            )
        })
        .collect();
    let weights: u64 = LEVELS.iter().map(|l| l.2).sum();
    let start = 495_000i64 * 3_600_000_000_000;
    let mut out: Vec<LogRecord> = (0..records)
        .map(|i| {
            let (h, a, id, blob) = &streams[rng.below(streams.len())];
            let app = &apps[*a];
            let mut pick = rng.next() % weights;
            let mut level = LEVELS[0];
            for l in LEVELS {
                if pick < l.2 {
                    level = l;
                    break;
                }
                pick -= l.2;
            }
            let mut attrs = hosts[*h].1.clone();
            attrs.extend(app.constants.iter().cloned());
            for f in &app.per_line {
                let v = match *f {
                    LineField::Enum(e) => {
                        let values = ENUM_FIELDS[e].1;
                        AttrValue::Str(values[rng.below(values.len())].to_string())
                    }
                    LineField::High(0 | 1) => {
                        AttrValue::Str(format!("{:016x}{:016x}", rng.next(), rng.next()))
                    }
                    LineField::High(2) => AttrValue::Str(format!(
                        "/api/v{}/{}/{}",
                        1 + rng.below(3),
                        vocab[rng.below(vocab.len())],
                        rng.below(100_000)
                    )),
                    LineField::High(3) => {
                        AttrValue::Str(format!("user-{:06}", rng.below(1_000_000)))
                    }
                    LineField::High(4) => AttrValue::I64(rng.below(30_000) as i64),
                    LineField::High(_) => AttrValue::I64(rng.below(2_000_000) as i64),
                };
                let name = match *f {
                    LineField::Enum(e) => ENUM_FIELDS[e].0,
                    LineField::High(x) => HIGH_FIELDS[x],
                };
                attrs.push((name.to_string(), v));
            }
            let ts = start + i as i64 * 1_000_000;
            LogRecord {
                stream_id: *id,
                stream_attrs: blob.clone(),
                ts_ns: ts,
                observed_ts_ns: ts,
                severity_num: level.1,
                severity_text: level.0.to_string(),
                body: body(&mut rng, &vocab),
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
        writer_id: [0x80; 16],
        writer_epoch: 1,
        writer_seq: 1,
    }
}

pub fn write_rows(records: Vec<LogRecord>) -> Vec<u8> {
    let mut w = RlogWriter::new(RlogConfig::default(), identity());
    for r in records {
        w.push(r).expect("push");
    }
    w.finish().expect("finish")
}

pub fn write_columnar(batch: ColumnarLogBatch) -> Vec<u8> {
    let mut w = RlogWriter::new(RlogConfig::default(), identity());
    w.push_columnar(batch).expect("push_columnar");
    w.finish().expect("finish")
}
