//! The bloom staging comparison shared by the `bloom_staging` and
//! `bloom_staging_cpu` benches (issue #3853): the builder as it was before
//! one-lookup staging (a private copy, `old` below) against the crate's
//! `BloomBuilder`, interleaved, over two block shapes:
//!
//! - L0: one block of 5,600 rows of the logs ingest CPU bench's cluster shape
//!   (benchmarks/logs-ingest-cpu/README.md), drawn over one shard's 1,250
//!   streams and sorted by stream, staged as the columnar writer stages a
//!   block: every row's body and severity text, then each string column's
//!   cells in block row order with a repeat of the previous cell skipped, a
//!   stream's constant fields once per block.
//! - L1: one block of 8,192 rows of two streams of the same fleet, staged
//!   the same way.
//!
//! Per shape and implementation it prints keys inserted, front-cache hits,
//! probes, novel keys, thread CPU per build, nanoseconds per novel key and
//! microseconds per row, and with a counting allocator the allocations,
//! bytes allocated and peak bytes held per build.

use std::alloc::System;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use ravel_codec::bloom::BloomBuilder;
use ravel_codec::tokenizer::for_each_token_bytes;
use stats_alloc::{Region, Stats, StatsAlloc};

/// The counting allocator, when the bench target installs one.
pub type Counter = Option<&'static StatsAlloc<System>>;

/// The writer's exact-value cap (`EXACT_BLOOM_MAX` in ravel-logseg).
const EXACT_MAX: usize = 64;
const COL_SEVERITY_TEXT: u32 = 4;
const COL_BODY: u32 = 5;
const FIRST_DYNAMIC_COL: u32 = 10;
const SEED: u64 = 0x3853;
const ROUNDS: usize = 10;
/// Builds of one shape by one implementation per round.
const REPS: usize = 20;
const L0_ROWS: usize = 5_600;
const L1_ROWS: usize = 8_192;

/// The builder before one-lookup staging, copied from
/// crates/ravel-codec/src/bloom.rs at the dispatch commit: a SipHash
/// `HashSet<Box<[u8]>>` probed with `contains` then `insert`, and a second
/// `HashSet` of hash triples built in `finish` to size the filter.
mod old {
    use std::collections::HashSet;

    use ravel_codec::tokenizer::for_each_token;

    const K: u8 = 7;
    const BLOCK_BITS: u64 = 512;
    const BITS_PER_ELEM: f64 = 9.585;
    const RECENT_MAX: usize = 64;
    const RECENT_KEY_BITS: u32 = 9;
    const RECENT_VALUE_BITS: u32 = 8;
    const EMPTY_SLOT: u8 = u8::MAX;

    #[derive(Clone, Copy)]
    struct RecentSlot {
        column_id: u32,
        len: u8,
        staged: bool,
        bytes: [u8; RECENT_MAX],
    }

    impl RecentSlot {
        const EMPTY: RecentSlot = RecentSlot {
            column_id: 0,
            len: EMPTY_SLOT,
            staged: false,
            bytes: [0; RECENT_MAX],
        };

        fn holds(&self, column_id: u32, bytes: &[u8]) -> bool {
            usize::from(self.len) == bytes.len()
                && self.column_id == column_id
                && self.bytes[..bytes.len()] == *bytes
        }

        fn set(&mut self, column_id: u32, bytes: &[u8], staged: bool) {
            self.column_id = column_id;
            self.len = bytes.len() as u8;
            self.staged = staged;
            self.bytes[..bytes.len()].copy_from_slice(bytes);
        }
    }

    fn recent_index(column_id: u32, bytes: &[u8], bits: u32) -> usize {
        const M: u64 = 0x9E37_79B9_7F4A_7C15;
        let n = bytes.len();
        let mut head = [0u8; 8];
        let mut tail = [0u8; 8];
        if n >= 8 {
            head.copy_from_slice(&bytes[..8]);
            tail.copy_from_slice(&bytes[n - 8..]);
        } else {
            head[..n].copy_from_slice(bytes);
        }
        let mut h = ((u64::from(column_id) << 32) | n as u64).wrapping_mul(M);
        h = (h ^ u64::from_le_bytes(head)).wrapping_mul(M);
        h = (h ^ u64::from_le_bytes(tail)).wrapping_mul(M);
        (h >> (64 - bits)) as usize
    }

    struct KeyHash {
        block: u64,
        g1: u64,
        g2: u64,
    }

    fn key_hash(seed: u64, column_id: u32, token: &[u8]) -> KeyHash {
        let mut hasher = blake3::Hasher::new();
        hasher.update(&seed.to_le_bytes());
        hasher.update(&column_id.to_le_bytes());
        hasher.update(token);
        let digest = hasher.finalize();
        let bytes = digest.as_bytes();
        let le = |range: std::ops::Range<usize>| {
            let mut a = [0u8; 8];
            a.copy_from_slice(&bytes[range]);
            u64::from_le_bytes(a)
        };
        KeyHash {
            block: le(0..8),
            g1: le(8..16),
            g2: le(16..24) | 1,
        }
    }

    fn probe_bits(h: &KeyHash, k: u8, block_count: u64) -> impl Iterator<Item = u64> {
        let base = (h.block % block_count) * BLOCK_BITS;
        let g1 = h.g1;
        let g2 = h.g2;
        (0..u64::from(k)).map(move |i| base + (g1.wrapping_add(i.wrapping_mul(g2)) % BLOCK_BITS))
    }

    fn set_bit(bits: &mut [u8], bit: u64) {
        bits[(bit / 8) as usize] |= 1u8 << ((bit % 8) as u32);
    }

    fn put_uvarint(out: &mut Vec<u8>, mut v: u64) {
        while v >= 0x80 {
            out.push((v as u8) | 0x80);
            v >>= 7;
        }
        out.push(v as u8);
    }

    #[derive(Clone, Copy, Default)]
    pub struct Counts {
        pub keys: u64,
        pub keys_cached: u64,
        pub probes: u64,
        pub staged: u64,
    }

    pub struct OldBuilder {
        seed: u64,
        staged: HashSet<Box<[u8]>>,
        scratch: Vec<u8>,
        recent_keys: Vec<RecentSlot>,
        recent_values: Vec<RecentSlot>,
        pub counts: Counts,
    }

    impl OldBuilder {
        pub fn new(seed: u64) -> Self {
            OldBuilder {
                seed,
                staged: HashSet::default(),
                scratch: Vec::new(),
                recent_keys: Vec::new(),
                recent_values: Vec::new(),
                counts: Counts::default(),
            }
        }

        pub fn insert(&mut self, column_id: u32, token: &[u8]) {
            self.counts.keys += 1;
            if token.len() > RECENT_MAX {
                self.stage(column_id, token);
                return;
            }
            if self.recent_keys.is_empty() {
                self.recent_keys = vec![RecentSlot::EMPTY; 1 << RECENT_KEY_BITS];
            }
            let slot = recent_index(column_id, token, RECENT_KEY_BITS);
            if self.recent_keys[slot].holds(column_id, token) {
                self.counts.keys_cached += 1;
                return;
            }
            self.stage(column_id, token);
            self.recent_keys[slot].set(column_id, token, true);
        }

        fn stage(&mut self, column_id: u32, token: &[u8]) {
            self.scratch.clear();
            self.scratch.extend_from_slice(&column_id.to_le_bytes());
            self.scratch.extend_from_slice(token);
            self.counts.probes += 1;
            if !self.staged.contains(self.scratch.as_slice()) {
                self.counts.staged += 1;
                self.staged.insert(self.scratch.as_slice().into());
            }
        }

        pub fn insert_text(&mut self, column_id: u32, value: &[u8], exact_max: usize) {
            let exact = value.len() <= exact_max;
            let slot = if value.len() <= RECENT_MAX {
                if self.recent_values.is_empty() {
                    self.recent_values = vec![RecentSlot::EMPTY; 1 << RECENT_VALUE_BITS];
                }
                let i = recent_index(column_id, value, RECENT_VALUE_BITS);
                let cached = &self.recent_values[i];
                if cached.holds(column_id, value) {
                    if cached.staged || !exact {
                        return;
                    }
                    self.insert(column_id, value);
                    self.recent_values[i].staged = true;
                    return;
                }
                Some(i)
            } else {
                None
            };
            if let Ok(s) = std::str::from_utf8(value) {
                for_each_token(s, |tok| self.insert(column_id, tok));
            }
            if exact {
                self.insert(column_id, value);
            }
            if let Some(i) = slot {
                self.recent_values[i].set(column_id, value, exact);
            }
        }

        pub fn finish_exact(mut self) -> Vec<u8> {
            drop(std::mem::take(&mut self.recent_keys));
            drop(std::mem::take(&mut self.recent_values));
            let mut triples: HashSet<(u64, u64, u64)> = HashSet::with_capacity(self.staged.len());
            for key in self.staged.drain() {
                let mut col = [0u8; 4];
                col.copy_from_slice(&key[..4]);
                let column_id = u32::from_le_bytes(col);
                let h = key_hash(self.seed, column_id, &key[4..]);
                triples.insert((h.block, h.g1, h.g2));
            }
            let n = triples.len() as f64;
            let target = (n * BITS_PER_ELEM).ceil() as u64;
            let m_bits = target.max(BLOCK_BITS).div_ceil(BLOCK_BITS) * BLOCK_BITS;
            let block_count = m_bits / BLOCK_BITS;
            let mut bits = vec![0u8; (m_bits / 8) as usize];
            for (block, g1, g2) in &triples {
                let h = KeyHash {
                    block: *block,
                    g1: *g1,
                    g2: *g2,
                };
                for bit in probe_bits(&h, K, block_count) {
                    set_bit(&mut bits, bit);
                }
            }
            let mut out = Vec::new();
            put_uvarint(&mut out, m_bits);
            out.push(K);
            out.extend_from_slice(&self.seed.to_le_bytes());
            out.extend_from_slice(&bits);
            out
        }
    }
}

/// The two builders behind one staging surface.
trait Stage {
    fn insert(&mut self, column_id: u32, token: &[u8]);
    fn insert_text(&mut self, column_id: u32, value: &[u8], exact_max: usize);
}

impl Stage for BloomBuilder {
    fn insert(&mut self, column_id: u32, token: &[u8]) {
        BloomBuilder::insert(self, column_id, token);
    }
    fn insert_text(&mut self, column_id: u32, value: &[u8], exact_max: usize) {
        BloomBuilder::insert_text(self, column_id, value, exact_max);
    }
}

impl Stage for old::OldBuilder {
    fn insert(&mut self, column_id: u32, token: &[u8]) {
        old::OldBuilder::insert(self, column_id, token);
    }
    fn insert_text(&mut self, column_id: u32, value: &[u8], exact_max: usize) {
        old::OldBuilder::insert_text(self, column_id, value, exact_max);
    }
}

/// The writer's `insert_text` helper: a short value through the builder's
/// value cache, a longer one straight to its tokens.
fn writer_insert_text(b: &mut impl Stage, column_id: u32, bytes: &[u8]) {
    if bytes.len() <= EXACT_MAX {
        b.insert_text(column_id, bytes, EXACT_MAX);
    } else {
        for_each_token_bytes(bytes, |tok| b.insert(column_id, tok));
    }
}

/// One block's staging calls, in the columnar writer's order.
struct Block {
    rows: usize,
    bodies: Vec<String>,
    severities: Vec<&'static str>,
    /// Per string column, in column id order: its cells in staging order.
    columns: Vec<(u32, Vec<String>)>,
}

fn stage_block(b: &mut impl Stage, block: &Block) {
    for (body, sev) in block.bodies.iter().zip(&block.severities) {
        writer_insert_text(b, COL_BODY, body.as_bytes());
        writer_insert_text(b, COL_SEVERITY_TEXT, sev.as_bytes());
    }
    for (cid, cells) in &block.columns {
        let mut prev: Option<&str> = None;
        for cell in cells {
            if prev != Some(cell.as_str()) {
                writer_insert_text(b, *cid, cell.as_bytes());
                prev = Some(cell.as_str());
            }
        }
    }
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

// ---- Measurement.

fn thread_cpu_ns() -> u64 {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}

/// Bytes held: stats_alloc already counts a realloc's growth in
/// `bytes_allocated` (and its shrink in `bytes_deallocated`), so
/// `bytes_reallocated` is not added again.
fn net_bytes(s: &Stats) -> i64 {
    s.bytes_allocated as i64 - s.bytes_deallocated as i64
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Counts {
    keys: u64,
    keys_cached: u64,
    probes: u64,
    novel: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Imp {
    Old,
    New,
}

impl Imp {
    fn name(self) -> &'static str {
        match self {
            Imp::Old => "old",
            Imp::New => "new",
        }
    }
}

/// One build: the filter bytes and the staging counts.
fn build(imp: Imp, block: &Block) -> (Vec<u8>, Counts) {
    match imp {
        Imp::Old => {
            let mut b = old::OldBuilder::new(SEED);
            stage_block(&mut b, block);
            let c = b.counts;
            (
                b.finish_exact(),
                Counts {
                    keys: c.keys,
                    keys_cached: c.keys_cached,
                    probes: c.probes,
                    novel: c.staged,
                },
            )
        }
        Imp::New => {
            let mut b = BloomBuilder::new(SEED);
            stage_block(&mut b, block);
            let c = b.staging_counts();
            (
                b.finish_exact(),
                Counts {
                    keys: c.keys,
                    keys_cached: c.keys_cached,
                    probes: c.probes,
                    novel: c.staged,
                },
            )
        }
    }
}

struct Timed {
    cpu_ns: u64,
    allocations: u64,
    bytes_allocated: u64,
}

/// `REPS` builds, timed as one span of thread CPU, with their allocations
/// when a counter is installed.
fn timed(imp: Imp, block: &Block, want: &[u8], counter: Counter) -> Timed {
    let region = counter.map(Region::new);
    let t0 = thread_cpu_ns();
    for _ in 0..REPS {
        let (bytes, _) = build(imp, block);
        if bytes != want {
            eprintln!(
                "FAIL: {} filter bytes differ from the old builder's",
                imp.name()
            );
            std::process::exit(1);
        }
    }
    let cpu_ns = thread_cpu_ns() - t0;
    let s = region.map(|r| r.change()).unwrap_or(Stats {
        allocations: 0,
        deallocations: 0,
        reallocations: 0,
        bytes_allocated: 0,
        bytes_deallocated: 0,
        bytes_reallocated: 0,
    });
    Timed {
        cpu_ns,
        allocations: (s.allocations + s.reallocations) as u64,
        bytes_allocated: s.bytes_allocated as u64,
    }
}

/// The most bytes held at once by one build, from its first staging call to
/// the returned filter: sampled after every staging call on this thread and,
/// for `finish`, by a second thread polling the allocator's counters.
fn peak_bytes(imp: Imp, block: &Block, global: &'static StatsAlloc<System>) -> i64 {
    let base = net_bytes(&global.stats());
    let peak = Arc::new(AtomicU64::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let poller = {
        let (peak, stop) = (Arc::clone(&peak), Arc::clone(&stop));
        std::thread::spawn(move || {
            let mut max = 0i64;
            while !stop.load(Ordering::Relaxed) {
                max = max.max(net_bytes(&global.stats()) - base);
            }
            peak.fetch_max(max.max(0) as u64, Ordering::Relaxed);
        })
    };
    // Let the poller's own start-up allocations settle before the build.
    std::thread::sleep(std::time::Duration::from_millis(20));
    let base = net_bytes(&global.stats());
    struct Sampled<'a, B> {
        inner: &'a mut B,
        global: &'static StatsAlloc<System>,
        base: i64,
        max: i64,
    }
    impl<B: Stage> Stage for Sampled<'_, B> {
        fn insert(&mut self, column_id: u32, token: &[u8]) {
            self.inner.insert(column_id, token);
            self.max = self.max.max(net_bytes(&self.global.stats()) - self.base);
        }
        fn insert_text(&mut self, column_id: u32, value: &[u8], exact_max: usize) {
            self.inner.insert_text(column_id, value, exact_max);
            self.max = self.max.max(net_bytes(&self.global.stats()) - self.base);
        }
    }
    let (staging_max, out) = match imp {
        Imp::Old => {
            let mut b = old::OldBuilder::new(SEED);
            let mut s = Sampled {
                inner: &mut b,
                global,
                base,
                max: 0,
            };
            stage_block(&mut s, block);
            let m = s.max;
            (m, b.finish_exact())
        }
        Imp::New => {
            let mut b = BloomBuilder::new(SEED);
            let mut s = Sampled {
                inner: &mut b,
                global,
                base,
                max: 0,
            };
            stage_block(&mut s, block);
            let m = s.max;
            (m, b.finish_exact())
        }
    };
    stop.store(true, Ordering::Relaxed);
    poller.join().expect("poller");
    drop(out);
    staging_max.max(peak.load(Ordering::Relaxed) as i64)
}

fn median(v: &mut [f64]) -> f64 {
    v.sort_by(f64::total_cmp);
    let n = v.len();
    if n % 2 == 1 {
        v[n / 2]
    } else {
        (v[n / 2 - 1] + v[n / 2]) / 2.0
    }
}

struct ShapeReport {
    name: &'static str,
    rows: usize,
    counts: Counts,
    old_ns: Vec<f64>,
    new_ns: Vec<f64>,
    old_allocs: (u64, u64),
    new_allocs: (u64, u64),
    old_peak: i64,
    new_peak: i64,
}

/// Runs the comparison and prints the report; true when a check failed.
///
/// With a `counter`, it also counts allocations and samples the peak bytes
/// each build holds, and applies the peak kill band; its CPU figures then
/// include the counter's own cost on every allocation. Without one, it
/// applies the CPU kill band.
pub fn run(counter: Counter, allocator: &str) -> bool {
    let mut failed = false;
    let mut fleet = Fleet::new(0x4980);
    let shard = shard_streams();
    let l0 = fleet.block(&shard, L0_ROWS);
    let two = [shard[17], shard[911]];
    let l1 = fleet.block(&two, L1_ROWS);
    let shapes: [(&'static str, &Block); 2] = [("L0", &l0), ("L1", &l1)];

    let mut reports: Vec<ShapeReport> = Vec::new();
    for (name, block) in shapes {
        let (want, old_counts) = build(Imp::Old, block);
        let (got, new_counts) = build(Imp::New, block);
        if got != want {
            eprintln!("FAIL: {name}: filter bytes differ");
            failed = true;
        }
        if old_counts != new_counts {
            eprintln!("FAIL: {name}: staging counts differ: old {old_counts:?} new {new_counts:?}");
            failed = true;
        }
        reports.push(ShapeReport {
            name,
            rows: block.rows,
            counts: new_counts,
            old_ns: Vec::new(),
            new_ns: Vec::new(),
            old_allocs: (0, 0),
            new_allocs: (0, 0),
            old_peak: 0,
            new_peak: 0,
        });
    }
    // Warm up both paths once per shape.
    for (_, block) in shapes {
        let (want, _) = build(Imp::Old, block);
        timed(Imp::Old, block, &want, counter);
        timed(Imp::New, block, &want, counter);
    }
    for round in 0..ROUNDS {
        for (i, (_, block)) in shapes.iter().enumerate() {
            let (want, _) = build(Imp::Old, block);
            let order = if round % 2 == 0 {
                [Imp::Old, Imp::New]
            } else {
                [Imp::New, Imp::Old]
            };
            for imp in order {
                let t = timed(imp, block, &want, counter);
                let per_build = t.cpu_ns as f64 / REPS as f64;
                let allocs = (t.allocations / REPS as u64, t.bytes_allocated / REPS as u64);
                let r = &mut reports[i];
                match imp {
                    Imp::Old => {
                        r.old_ns.push(per_build);
                        r.old_allocs = allocs;
                    }
                    Imp::New => {
                        r.new_ns.push(per_build);
                        r.new_allocs = allocs;
                    }
                }
            }
        }
    }
    if let Some(global) = counter {
        for (i, (_, block)) in shapes.iter().enumerate() {
            reports[i].old_peak = peak_bytes(Imp::Old, block, global);
            reports[i].new_peak = peak_bytes(Imp::New, block, global);
        }
    }

    let mut saved_per_row_sum = 0.0;
    println!(
        "allocator: {allocator}; rounds {ROUNDS}, builds per round per implementation {REPS}, \
         old and new interleaved"
    );
    for r in &mut reports {
        let c = r.counts;
        let rows = r.rows as f64;
        let novel = c.novel as f64;
        let old_med = median(&mut r.old_ns.clone());
        let new_med = median(&mut r.new_ns.clone());
        let mut saved: Vec<f64> = r.old_ns.iter().zip(&r.new_ns).map(|(o, n)| o - n).collect();
        let saved_med = median(&mut saved);
        let (smin, smax) = (saved[0], saved[saved.len() - 1]);
        saved_per_row_sum += saved_med / rows / 1_000.0;
        println!("== {} block: {} rows", r.name, r.rows);
        println!(
            "keys {} ({:.2}/row), front-cache hits {} ({:.2}/row), probes {} ({:.2}/row), \
             novel keys {} ({:.3}/row)",
            c.keys,
            c.keys as f64 / rows,
            c.keys_cached,
            c.keys_cached as f64 / rows,
            c.probes,
            c.probes as f64 / rows,
            c.novel,
            novel / rows
        );
        for (imp, med, allocs, peak, ns) in [
            ("old", old_med, r.old_allocs, r.old_peak, &r.old_ns),
            ("new", new_med, r.new_allocs, r.new_peak, &r.new_ns),
        ] {
            let mut sorted = ns.clone();
            sorted.sort_by(f64::total_cmp);
            print!(
                "{imp}: thread CPU per build median {:.1} us (rounds {:.1}..{:.1}), \
                 {:.1} ns per novel key, {:.3} us per row",
                med / 1_000.0,
                sorted[0] / 1_000.0,
                sorted[sorted.len() - 1] / 1_000.0,
                med / novel,
                med / rows / 1_000.0,
            );
            if counter.is_some() {
                print!(
                    "; allocations per build {} ({} bytes); peak bytes held {}",
                    allocs.0, allocs.1, peak
                );
            }
            println!();
        }
        print!(
            "saved: median {:.1} ns per novel key (rounds {:.1}..{:.1}), {:.3} us per row",
            saved_med / novel,
            smin / novel,
            smax / novel,
            saved_med / rows / 1_000.0,
        );
        if counter.is_some() {
            print!(
                "; peak bytes {:+.1}%",
                (r.new_peak - r.old_peak) as f64 * 100.0 / r.old_peak as f64
            );
            if r.old_peak <= 0 || r.new_peak <= 0 {
                eprintln!("FAIL: {} peak bytes not measured", r.name);
                failed = true;
            }
            if r.new_peak as f64 > r.old_peak as f64 * 1.05 {
                eprintln!("KILL: {} peak bytes up more than 5%", r.name);
                failed = true;
            }
        }
        println!();
        // The fixture's density band: the registered prediction assumed
        // about 4.8 novel keys per line.
        let density = novel / rows;
        if !(1.0..=12.0).contains(&density) {
            eprintln!(
                "FAIL: {} novel keys per row {density:.3} outside 1..12",
                r.name
            );
            failed = true;
        }
    }
    println!("saved per L0 line plus per L1 row: {saved_per_row_sum:.3} us (kill below 0.5)");
    if counter.is_none() && saved_per_row_sum < 0.5 {
        eprintln!("KILL: combined saving below 0.5 us");
        failed = true;
    }
    failed
}
