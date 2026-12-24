//! Two synthetic blocks of the logs ingest CPU bench's cluster shape
//! (benchmarks/logs-ingest-cpu/README.md), as the text values the columnar
//! writer stages for them. Shared by the bloom staging benches
//! (benches/common/bloom_staging.rs) and the tokenizer's unit tests
//! (src/tokenizer/ascii_tests.rs).

use std::collections::HashMap;

/// The writer's exact-value cap (`EXACT_BLOOM_MAX` in ravel-logseg).
pub const EXACT_MAX: usize = 64;
const COL_SEVERITY_TEXT: u32 = 4;
const COL_BODY: u32 = 5;
const FIRST_DYNAMIC_COL: u32 = 10;
const L0_ROWS: usize = 5_600;
const L1_ROWS: usize = 8_192;

/// One block's staging calls, in the columnar writer's order.
pub struct Block {
    pub rows: usize,
    bodies: Vec<String>,
    severities: Vec<&'static str>,
    /// Per string column, in column id order: its cells in staging order.
    columns: Vec<(u32, Vec<String>)>,
}

impl Block {
    /// Calls `f` with the column id and value of each staging call, in order.
    pub fn for_each_text<'a>(&'a self, mut f: impl FnMut(u32, &'a [u8])) {
        for (body, sev) in self.bodies.iter().zip(&self.severities) {
            f(COL_BODY, body.as_bytes());
            f(COL_SEVERITY_TEXT, sev.as_bytes());
        }
        for (cid, cells) in &self.columns {
            let mut prev: Option<&str> = None;
            for cell in cells {
                if prev != Some(cell.as_str()) {
                    f(*cid, cell.as_bytes());
                    prev = Some(cell.as_str());
                }
            }
        }
    }
}

/// The L0 block, 5,600 rows over one shard's 1,250 streams, and the L1 block,
/// 8,192 rows of two streams of the same fleet.
pub fn l0_and_l1() -> (Block, Block) {
    let mut fleet = Fleet::new(0x4980);
    let shard = shard_streams();
    let l0 = fleet.block(&shard, L0_ROWS);
    let two = [shard[17], shard[911]];
    let l1 = fleet.block(&two, L1_ROWS);
    (l0, l1)
}

// ---- The cluster fixture (crates/ravel-logseg/tests/support/cluster_fixture.rs).

const HOSTS: usize = 125;
const APPS: usize = 40;
const SHARDS: usize = 4;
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
const LEVELS: [(&str, u64); 4] = [("debug", 10), ("info", 80), ("warning", 7), ("error", 3)];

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
    let mut seen = std::collections::HashSet::new();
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

/// A string field value, or `None` for an integer (not bloomed).
type Field = (String, Option<String>);

/// One row: body, severity text, per-line fields.
type Row = (String, &'static str, Vec<Field>);

struct App {
    constants: Vec<Field>,
    per_line: Vec<LineField>,
}

struct Fleet {
    rng: Rng,
    vocab: Vec<String>,
    hosts: Vec<Vec<Field>>,
    apps: Vec<App>,
}

impl Fleet {
    fn new(seed: u64) -> Self {
        let mut rng = Rng(seed);
        let vocab = vocabulary(&mut rng);
        let hosts = (0..HOSTS)
            .map(|_| {
                ["zone", "instance_type", "os_image"]
                    .iter()
                    .zip([10, 6, 4])
                    .map(|(k, n)| (k.to_string(), Some(format!("{k}-{}", rng.below(n)))))
                    .collect()
            })
            .collect();
        let choices: Vec<Vec<Option<String>>> = (0..CONSTANT_FIELDS)
            .map(|f| {
                (0..2 + rng.below(9))
                    .map(|_| {
                        if f == CONSTANT_INT_FIELD {
                            rng.below(12);
                            None
                        } else {
                            Some(short_value(&mut rng))
                        }
                    })
                    .collect()
            })
            .collect();
        let apps = (0..APPS)
            .map(|_| {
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
                    constants,
                    per_line,
                }
            })
            .collect();
        Fleet {
            rng,
            vocab,
            hosts,
            apps,
        }
    }

    /// One row of stream `(h, a)`: body, severity, per-line fields.
    fn row(&mut self, a: usize) -> Row {
        let weights: u64 = LEVELS.iter().map(|l| l.1).sum();
        let mut pick = self.rng.next() % weights;
        let mut level = LEVELS[0].0;
        for l in LEVELS {
            if pick < l.1 {
                level = l.0;
                break;
            }
            pick -= l.1;
        }
        let rng = &mut self.rng;
        let vocab = &self.vocab;
        let fields = self.apps[a]
            .per_line
            .iter()
            .map(|f| match *f {
                LineField::Enum(e) => {
                    let values = ENUM_FIELDS[e].1;
                    (
                        ENUM_FIELDS[e].0.to_string(),
                        Some(values[rng.below(values.len())].to_string()),
                    )
                }
                LineField::High(x @ (0 | 1)) => (
                    HIGH_FIELDS[x].to_string(),
                    Some(format!("{:016x}{:016x}", rng.next(), rng.next())),
                ),
                LineField::High(2) => (
                    HIGH_FIELDS[2].to_string(),
                    Some(format!(
                        "/api/v{}/{}/{}",
                        1 + rng.below(3),
                        vocab[rng.below(vocab.len())],
                        rng.below(100_000)
                    )),
                ),
                LineField::High(3) => (
                    HIGH_FIELDS[3].to_string(),
                    Some(format!("user-{:06}", rng.below(1_000_000))),
                ),
                LineField::High(x) => {
                    rng.below(30_000);
                    (HIGH_FIELDS[x].to_string(), None)
                }
            })
            .collect();
        let b = body(&mut self.rng, &self.vocab);
        (b, level, fields)
    }

    /// One block of `rows` rows drawn uniformly over `streams` (host, app)
    /// pairs, sorted by stream as the writer sorts a block.
    fn block(&mut self, streams: &[(usize, usize)], rows: usize) -> Block {
        let mut drawn: Vec<(usize, usize, Row)> = (0..rows)
            .map(|i| {
                let s = self.rng.below(streams.len());
                let r = self.row(streams[s].1);
                (s, i, r)
            })
            .collect();
        drawn.sort_by_key(|(s, i, _)| (*s, *i));
        let mut names: Vec<String> = Vec::new();
        for h in &self.hosts {
            names.extend(h.iter().map(|f| f.0.clone()));
        }
        for a in &self.apps {
            names.extend(a.constants.iter().map(|f| f.0.clone()));
        }
        names.extend(ENUM_FIELDS.iter().map(|e| e.0.to_string()));
        names.extend(HIGH_FIELDS.iter().map(|h| h.to_string()));
        names.sort();
        names.dedup();
        let cid: HashMap<String, u32> = names
            .iter()
            .enumerate()
            .map(|(i, n)| (n.clone(), FIRST_DYNAMIC_COL + i as u32))
            .collect();
        let mut plain: HashMap<u32, Vec<String>> = HashMap::new();
        let mut runs: HashMap<u32, Vec<String>> = HashMap::new();
        let mut bodies = Vec::with_capacity(rows);
        let mut severities = Vec::with_capacity(rows);
        let mut prev_stream = usize::MAX;
        for (s, _, (b, sev, fields)) in drawn {
            bodies.push(b);
            severities.push(sev);
            for (name, v) in fields {
                if let Some(v) = v {
                    plain.entry(cid[&name]).or_default().push(v);
                }
            }
            if s != prev_stream {
                prev_stream = s;
                let (h, a) = streams[s];
                for (name, v) in self.hosts[h].iter().chain(&self.apps[a].constants) {
                    if let Some(v) = v {
                        runs.entry(cid[name]).or_default().push(v.clone());
                    }
                }
            }
        }
        let mut columns: Vec<(u32, Vec<String>)> = Vec::new();
        let mut ids: Vec<u32> = plain.keys().chain(runs.keys()).copied().collect();
        ids.sort_unstable();
        ids.dedup();
        for id in ids {
            let mut cells = plain.remove(&id).unwrap_or_default();
            cells.extend(runs.remove(&id).unwrap_or_default());
            columns.push((id, cells));
        }
        Block {
            rows,
            bodies,
            severities,
            columns,
        }
    }
}

fn shard_streams() -> Vec<(usize, usize)> {
    (0..HOSTS * APPS)
        .filter(|slot| slot % SHARDS == 0)
        .map(|slot| (slot / APPS, slot % APPS))
        .collect()
}
