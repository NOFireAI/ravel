//! Stage 0 of issue #5198: what a byte pre-check could save of a `has_word`
//! scan.
//!
//! This module builds RLOG objects whose bodies fall in three classes (hit,
//! byte-only, absent), runs the block scan with and without a `HasWord`
//! predicate, builds the candidate pre-check, and turns the per-row figures
//! into a verdict. The timing loops live in `src/bin/has_word_stage0.rs`; the
//! fixture, the scan passes, the pre-check and the verdict live here so tests
//! cover them without timing anything.

use std::fmt::Write as _;

use ravel_logseg::BodyMatch;
use ravel_logseg::reader::{BodyKernelBench, PhraseMatcher};
use ravel_logseg::tokenizer::tokens;
use ravel_logseg::{
    AttrValue, ColumnSelection, FieldSel, LogRecord, ObjectIdentity, Predicate, RlogConfig,
    RlogReader, RlogWriter, stream_attrs_bytes,
};
use ravel_types::logstream::log_stream_id;

/// Rows per block.
pub const BLOCK_ROWS: usize = 8_192;
/// Distinct bodies in the dictionary layout.
pub const DICT_BODIES: usize = 2_000;
/// `reference_ns_per_row` must lie within this factor of `scan - decode`.
pub const REFERENCE_BAND: f64 = 2.0;
/// Fewest repetitions a run accepts.
pub const MIN_REPS: usize = 3;

/// How the body column is laid out in the object.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Layout {
    /// Every row draws a fresh body.
    Plain,
    /// Rows draw from [`DICT_BODIES`] distinct bodies.
    Dict,
}

impl Layout {
    /// The flag spelling.
    pub fn name(self) -> &'static str {
        match self {
            Layout::Plain => "plain",
            Layout::Dict => "dict",
        }
    }
}

/// One fixture.
#[derive(Clone, Debug)]
pub struct Config {
    pub rows: usize,
    /// Mean body length target in bytes.
    pub body_bytes: usize,
    /// Share of rows holding neither the word's bytes nor its token.
    pub absent_share: f64,
    /// Share of rows holding the word as a whole token.
    pub hit_share: f64,
    pub word: String,
    pub layout: Layout,
    pub seed: u64,
}

/// Exact counts of a built fixture.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fixture {
    pub rows: usize,
    /// Rows holding the word as a whole token.
    pub hit_rows: usize,
    /// Rows holding the word's bytes inside a longer token (not hits).
    pub byte_rows: usize,
    /// Rows holding neither the word's bytes nor its token.
    pub absent_rows: usize,
    /// Rows holding a byte at or above 0x80.
    pub non_ascii_rows: usize,
}

/// What a row's body holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowClass {
    Hit,
    Byte,
    Absent,
}

pub(crate) struct Rng(pub(crate) u64);

impl Rng {
    pub(crate) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub(crate) fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
}

const FILLER: &[&str] = &[
    "cache",
    "client",
    "config",
    "commit",
    "call",
    "count",
    "check",
    "cluster",
    "create",
    "closed",
    "cancel",
    "code",
    "cert",
    "chunk",
    "cursor",
    "cron",
    "copy",
    "cold",
    "request",
    "user",
    "id=42",
    "GET",
    "POST",
    "/api/v1/items",
    "200",
    "500",
    "ms",
    "took",
    "the",
    "for",
    "WARN",
    "INFO",
    "status",
    "path",
    "retry",
    "upstream",
    "timeout",
    "ok",
    "done",
    "queue",
    "worker",
    "shard",
    "key=",
    "value",
    "-",
    "|",
    "at",
    "Service",
    "Handler",
    "pool",
    "session",
    "started",
    "stopped",
    "latency",
    "bytes",
    "read",
    "write",
    "flush",
    "batch",
    "tenant",
    "node-7",
    "lease",
];

impl Config {
    fn class_counts(&self) -> Result<(usize, usize, usize), String> {
        if !(self.absent_share.is_finite() && (0.0..=1.0).contains(&self.absent_share)) {
            return Err(format!(
                "--absent-share {} must be finite and within 0 to 1",
                self.absent_share
            ));
        }
        if !(self.hit_share.is_finite() && (0.0..=1.0).contains(&self.hit_share)) {
            return Err(format!(
                "--hit-share {} must be finite and within 0 to 1",
                self.hit_share
            ));
        }
        let absent = (self.absent_share * self.rows as f64).floor() as usize;
        let hit = (self.hit_share * self.rows as f64).floor() as usize;
        let byte = self
            .rows
            .checked_sub(absent + hit)
            .ok_or_else(|| "--absent-share plus --hit-share exceeds 1".to_string())?;
        for (name, n) in [("absent", absent), ("byte-only", byte), ("hit", hit)] {
            if n == 0 {
                return Err(format!(
                    "--absent-share {} and --hit-share {} leave the {name} class with 0 of {} \
rows; every class needs at least one row",
                    self.absent_share, self.hit_share, self.rows
                ));
            }
        }
        Ok((hit, byte, absent))
    }

    /// Every flag of the fixture, each refusal naming its flag.
    pub fn validate(&self) -> Result<(), String> {
        if self.rows == 0 {
            return Err("--rows must be positive".into());
        }
        if self.body_bytes < 8 {
            return Err("--body-bytes must be at least 8".into());
        }
        let first = self.word.chars().next();
        let last = self.word.chars().next_back();
        if tokens(&self.word).is_empty()
            || !first.is_some_and(|c| c.is_ascii_alphanumeric())
            || !last.is_some_and(|c| c.is_ascii_alphanumeric())
        {
            return Err(format!(
                "--word {:?} must start and end with an ASCII letter or digit",
                self.word
            ));
        }
        self.class_counts()?;
        self.filler().map(|_| ())
    }

    /// Filler words holding none of the query's bytes in any letter case.
    fn filler(&self) -> Result<Vec<&'static str>, String> {
        let mut banned: Vec<String> = vec![self.word.to_lowercase()];
        banned.extend(
            tokens(&self.word)
                .into_iter()
                .map(|t| String::from_utf8_lossy(&t).into_owned()),
        );
        let pool: Vec<&'static str> = FILLER
            .iter()
            .copied()
            .filter(|f| {
                let lower = f.to_lowercase();
                !banned.iter().any(|b| lower.contains(b.as_str()))
            })
            .collect();
        if pool.len() < 8 {
            return Err(format!(
                "--word {:?} leaves {} usable filler words, need 8",
                self.word,
                pool.len()
            ));
        }
        Ok(pool)
    }
}

fn mixed_case(rng: &mut Rng, word: &str) -> String {
    word.chars()
        .map(|c| {
            if rng.below(2) == 0 {
                c.to_ascii_uppercase()
            } else {
                c.to_ascii_lowercase()
            }
        })
        .collect()
}

fn body(rng: &mut Rng, cfg: &Config, filler: &[&str], class: RowClass) -> String {
    let len = cfg.body_bytes * 3 / 4 + rng.below(cfg.body_bytes / 2 + 1);
    let mut words: Vec<String> = Vec::new();
    let mut total = 0;
    while total < len || words.is_empty() {
        let w = filler[rng.below(filler.len())];
        total += w.len() + 1;
        words.push(w.to_owned());
    }
    let at = rng.below(words.len());
    match class {
        RowClass::Absent => {}
        RowClass::Hit => words[at] = mixed_case(rng, &cfg.word),
        RowClass::Byte => {
            let letter = (b'a' + rng.below(26) as u8) as char;
            let w = mixed_case(rng, &cfg.word);
            words[at] = if rng.below(2) == 0 {
                format!("{w}{letter}")
            } else {
                format!("{letter}{w}")
            };
        }
    }
    words.join(" ")
}

/// Row classes with exact counts, in a seeded shuffle.
fn class_sequence(rng: &mut Rng, hit: usize, byte: usize, absent: usize) -> Vec<RowClass> {
    let mut seq = Vec::with_capacity(hit + byte + absent);
    seq.extend(std::iter::repeat_n(RowClass::Hit, hit));
    seq.extend(std::iter::repeat_n(RowClass::Byte, byte));
    seq.extend(std::iter::repeat_n(RowClass::Absent, absent));
    for i in (1..seq.len()).rev() {
        seq.swap(i, rng.below(i + 1));
    }
    seq
}

/// The bodies of a fixture, one per row, its exact counts and each row's
/// class. The same config always gives the same bodies.
pub fn build_classified(cfg: &Config) -> Result<(Vec<String>, Vec<RowClass>, Fixture), String> {
    cfg.validate()?;
    let filler = cfg.filler()?;
    let (hit, byte, absent) = cfg.class_counts()?;
    let mut rng = Rng(cfg.seed);
    let seq = class_sequence(&mut rng, hit, byte, absent);
    let bodies: Vec<String> = match cfg.layout {
        Layout::Plain => seq
            .iter()
            .map(|&c| body(&mut rng, cfg, &filler, c))
            .collect(),
        Layout::Dict => {
            // Pools hold the same class shares as the rows; a class that has
            // rows gets at least one body.
            let size = |n: usize| {
                if n == 0 {
                    0
                } else {
                    (n * DICT_BODIES / cfg.rows).max(1)
                }
            };
            let mut pool = |c: RowClass, n: usize| -> Vec<String> {
                (0..size(n))
                    .map(|_| body(&mut rng, cfg, &filler, c))
                    .collect()
            };
            let hit_pool = pool(RowClass::Hit, hit);
            let byte_pool = pool(RowClass::Byte, byte);
            let absent_pool = pool(RowClass::Absent, absent);
            seq.iter()
                .map(|&c| {
                    let p = match c {
                        RowClass::Hit => &hit_pool,
                        RowClass::Byte => &byte_pool,
                        RowClass::Absent => &absent_pool,
                    };
                    p[rng.below(p.len())].clone()
                })
                .collect()
        }
    };
    let non_ascii_rows = bodies.iter().filter(|b| !b.is_ascii()).count();
    Ok((
        bodies,
        seq,
        Fixture {
            rows: cfg.rows,
            hit_rows: hit,
            byte_rows: byte,
            absent_rows: absent,
            non_ascii_rows,
        },
    ))
}

/// Absent shares of the sweep.
pub const SWEEP_ABSENT: [f64; 3] = [0.50, 0.80, 0.95];
/// Body sizes of the sweep.
pub const SWEEP_BODY_BYTES: [usize; 3] = [40, 120, 300];

/// The nine cases of `--sweep`, absent share outer and body size inner. Each
/// keeps the ratio of `base.hit_share` to `1 - base.absent_share`, so its hit
/// share is `(1 - absent) * ratio`. Every case is validated here, so a case
/// with an empty class is refused before anything is timed.
pub fn sweep_cases(base: &Config) -> Result<Vec<Config>, String> {
    let rest = 1.0 - base.absent_share;
    if !rest.is_finite() || rest <= 0.0 {
        return Err(format!(
            "--sweep needs --absent-share below 1, got {}",
            base.absent_share
        ));
    }
    let ratio = base.hit_share / rest;
    let ratio = if ratio > 1.0 { 1.0 } else { ratio };
    let mut cases = Vec::new();
    for absent in SWEEP_ABSENT {
        for body_bytes in SWEEP_BODY_BYTES {
            let case = Config {
                absent_share: absent,
                hit_share: (1.0 - absent) * ratio,
                body_bytes,
                ..base.clone()
            };
            case.validate()
                .map_err(|e| format!("--sweep case absent {absent} body {body_bytes}: {e}"))?;
            cases.push(case);
        }
    }
    Ok(cases)
}

/// The bodies of a fixture, one per row, and its exact counts.
pub fn build_bodies(cfg: &Config) -> Result<(Vec<String>, Fixture), String> {
    build_classified(cfg).map(|(bodies, _, fx)| (bodies, fx))
}

/// The mean body length in bytes; `None` for no bodies.
pub fn mean_body_bytes(bodies: &[String]) -> Option<f64> {
    (!bodies.is_empty())
        .then(|| bodies.iter().map(String::len).sum::<usize>() as f64 / bodies.len() as f64)
}

/// A run of body cells as one byte string with each cell's end offset.
#[derive(Clone, Debug, Default)]
pub struct PrecheckBlock {
    bytes: Vec<u8>,
    ends: Vec<usize>,
}

impl PrecheckBlock {
    pub fn from_cells<'a>(cells: impl IntoIterator<Item = &'a [u8]>) -> Self {
        let mut b = Self::default();
        for c in cells {
            b.bytes.extend_from_slice(c);
            b.ends.push(b.bytes.len());
        }
        b
    }

    pub fn rows(&self) -> usize {
        self.ends.len()
    }
}

/// `bodies` as pre-check blocks of [`BLOCK_ROWS`] cells.
pub fn precheck_blocks(bodies: &[String]) -> Vec<PrecheckBlock> {
    bodies
        .chunks(BLOCK_ROWS)
        .map(|c| PrecheckBlock::from_cells(c.iter().map(|b| b.as_bytes())))
        .collect()
}

/// Where one body cell lies: a block of [`precheck_blocks`] and a byte range
/// of that block's contiguous bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CellRange {
    block: usize,
    start: usize,
    end: usize,
}

/// The cells of each row class, each list in row order. Built outside any
/// timed region, so a timed loop over one class holds no class test.
#[derive(Clone, Debug, Default)]
pub struct ClassCells {
    pub all: Vec<CellRange>,
    pub absent: Vec<CellRange>,
    pub byte: Vec<CellRange>,
    pub hit: Vec<CellRange>,
}

/// Lists the cells of `blocks` by the class the builder gave each row.
/// `classes` is in the row order `blocks` was built from.
pub fn class_cells(blocks: &[PrecheckBlock], classes: &[RowClass]) -> ClassCells {
    let mut out = ClassCells::default();
    for (block, (b, chunk)) in blocks.iter().zip(classes.chunks(BLOCK_ROWS)).enumerate() {
        let mut start = 0;
        for (&end, class) in b.ends.iter().zip(chunk) {
            let r = CellRange { block, start, end };
            start = end;
            out.all.push(r);
            match class {
                RowClass::Absent => out.absent.push(r),
                RowClass::Byte => out.byte.push(r),
                RowClass::Hit => out.hit.push(r),
            }
        }
    }
    out
}

/// `PhraseMatcher::matches` hits over the listed cells, which are slices of
/// the blocks' contiguous bytes. A range outside its block counts as no match.
pub fn count_matches(
    matcher: &PhraseMatcher,
    blocks: &[PrecheckBlock],
    cells: &[CellRange],
) -> usize {
    let mut n = 0usize;
    for r in cells {
        if let Some(c) = blocks
            .get(r.block)
            .and_then(|b| b.bytes.get(r.start..r.end))
        {
            n += usize::from(matcher.matches(c));
        }
    }
    n
}

/// Matches among the absent, byte-only and hit cells, in that order.
pub fn class_match_counts(
    matcher: &PhraseMatcher,
    blocks: &[PrecheckBlock],
    c: &ClassCells,
) -> [usize; 3] {
    [
        count_matches(matcher, blocks, &c.absent),
        count_matches(matcher, blocks, &c.byte),
        count_matches(matcher, blocks, &c.hit),
    ]
}

/// The share-weighted mix of the three class figures, in ns per row:
/// `(absent_rows * absent + byte_rows * byte + hit_rows * hit) / rows`.
/// `None` when a figure is missing or not finite, or for no rows.
pub fn reference_mix_ns(
    fx: &Fixture,
    absent: Option<f64>,
    byte: Option<f64>,
    hit: Option<f64>,
) -> Option<f64> {
    let mix =
        (fx.absent_rows as f64 * absent? + fx.byte_rows as f64 * byte? + fx.hit_rows as f64 * hit?)
            / fx.rows as f64;
    mix.is_finite().then_some(mix)
}

/// Whether `reference` and `mix` differ by at most `max_gap` of `reference`.
pub fn mix_gap_ok(reference: f64, mix: f64, max_gap: f64) -> bool {
    (reference - mix).abs() <= max_gap * reference
}

/// The candidate reader pre-check: per block, an ASCII-lowercased copy of the
/// block's bytes is searched for the lowercased word, and one bit is set per
/// row holding a match that lies wholly inside its cell.
pub struct Precheck {
    finder: memchr::memmem::Finder<'static>,
    needle_len: usize,
    scratch: Vec<u8>,
    bits: Vec<u64>,
}

impl Precheck {
    pub fn new(word: &str) -> Self {
        let needle = word.to_ascii_lowercase().into_bytes();
        Self {
            needle_len: needle.len(),
            finder: memchr::memmem::Finder::new(&needle).into_owned(),
            scratch: Vec::new(),
            bits: Vec::new(),
        }
    }

    /// Runs the pre-check over `block` and returns the number of bits set.
    pub fn run(&mut self, block: &PrecheckBlock) -> usize {
        self.scratch.clear();
        self.scratch
            .extend(block.bytes.iter().map(u8::to_ascii_lowercase));
        self.bits.clear();
        self.bits.resize(block.rows().div_ceil(64), 0);
        let mut row = 0usize;
        let mut pos = 0usize;
        while let Some(rel) = self.finder.find(&self.scratch[pos..]) {
            let start = pos + rel;
            while row < block.ends.len() && block.ends[row] <= start {
                row += 1;
            }
            let Some(&end) = block.ends.get(row) else {
                break;
            };
            if start + self.needle_len <= end {
                self.bits[row / 64] |= 1u64 << (row % 64);
                pos = end;
            } else {
                pos = start + 1;
            }
        }
        self.bits.iter().map(|w| w.count_ones() as usize).sum()
    }

    /// Whether the last [`Self::run`] set the bit of `row`.
    pub fn bit(&self, row: usize) -> bool {
        self.bits
            .get(row / 64)
            .is_some_and(|w| w >> (row % 64) & 1 == 1)
    }
}

/// The RLOG object holding `bodies`, one record each, in blocks of
/// [`BLOCK_ROWS`] rows.
pub fn build_object(bodies: &[String]) -> Result<Vec<u8>, String> {
    let cfg = rlog_config();
    let identity = ObjectIdentity {
        tenant_hash: [7u8; 16],
        shard: 1,
        writer_id: [9u8; 16],
        writer_epoch: 1,
        writer_seq: 1,
    };
    let resource = vec![("service.name".to_string(), AttrValue::Str("svc".into()))];
    let stream_id = log_stream_id(&resource, "scope", "1", &[]);
    let stream_attrs = stream_attrs_bytes(&resource, "scope", "1", &[]);
    let mut w = RlogWriter::new(cfg, identity);
    for (i, b) in bodies.iter().enumerate() {
        w.push(LogRecord {
            stream_id,
            stream_attrs: stream_attrs.clone(),
            ts_ns: i as i64,
            observed_ts_ns: i as i64,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: b.clone(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: Vec::new(),
        })
        .map_err(|e| format!("push: {e}"))?;
    }
    w.finish().map_err(|e| format!("finish: {e}"))
}

/// Whether the first block's body page of `object` is a dictionary page
/// (`true`) or a plain page. The writer picks a dictionary when distinct
/// bodies are at most half of the present bodies, so the first block stands
/// for the object only when the bodies are drawn alike across blocks, as the
/// builder draws them.
pub fn body_page_is_dict(object: &[u8]) -> Result<bool, String> {
    let m = BodyMatch::regex("x", Some("i"), false).map_err(|e| format!("matcher: {e}"))?;
    let k =
        BodyKernelBench::new(object, &rlog_config(), m).map_err(|e| format!("first block: {e}"))?;
    Ok(k.dict_entries().is_some())
}

/// The config the object is written and read with.
pub fn rlog_config() -> RlogConfig {
    RlogConfig {
        block_target_records: BLOCK_ROWS,
        ..RlogConfig::default()
    }
}

/// What one pass over every block saw.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Pass {
    /// Rows the scan returned.
    pub returned: u64,
    /// `ScanStats::rows_predicate_evaluated` after the last block.
    pub evaluated: u64,
}

/// One full block scan of `object` with the body column selected: with
/// `word` a `HasWord` on body, without it an empty `And`.
pub fn scan_pass(
    reader: &RlogReader<'_>,
    object: &[u8],
    word: Option<&str>,
) -> Result<Pass, String> {
    let pred = match word {
        Some(w) => Predicate::HasWord {
            field: FieldSel::Body,
            word: w.to_string(),
        },
        None => Predicate::And(Vec::new()),
    };
    let columns = ColumnSelection::fixed_only().with_body();
    let mut scan = reader
        .scan_blocks(&pred, &[], &columns)
        .map_err(|e| format!("scan_blocks: {e}"))?;
    let mut returned = 0u64;
    while let Some(view) = scan
        .next_block_columnar(object)
        .map_err(|e| format!("next_block_columnar: {e}"))?
    {
        returned += view.surviving_count() as u64;
        std::hint::black_box(view.body(0));
    }
    Ok(Pass {
        returned,
        evaluated: scan.stats().rows_predicate_evaluated,
    })
}

/// The figures of one case. `None` is a figure that was not measured. Times
/// are nanoseconds per row, each the median over the repetitions.
#[derive(Clone, Copy, Debug, Default)]
pub struct Figures {
    pub decode_ns: Option<f64>,
    pub scan_ns: Option<f64>,
    /// `PhraseMatcher::matches` over every body cell.
    pub reference_ns: Option<f64>,
    pub reference_absent_ns: Option<f64>,
    pub reference_byte_ns: Option<f64>,
    pub reference_hit_ns: Option<f64>,
    /// [`reference_mix_ns`] of the three class figures.
    pub reference_mix_ns: Option<f64>,
    pub precheck_ns: Option<f64>,
    /// The largest max over min of any timed figure's repetitions.
    pub spread_max: Option<f64>,
    pub mean_body_bytes: Option<f64>,
    /// Absent rows over rows, as built.
    pub absent_fraction: Option<f64>,
}

/// A case's outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Pass,
    Miss,
    Close,
    WrongFixture,
    NoVerdict,
}

impl Verdict {
    pub fn name(self) -> &'static str {
        match self {
            Verdict::Pass => "PASS",
            Verdict::Miss => "MISS",
            Verdict::Close => "CLOSE",
            Verdict::WrongFixture => "WRONG-FIXTURE",
            Verdict::NoVerdict => "NO-VERDICT",
        }
    }

    /// Exit code of a run holding only this verdict.
    pub fn exit_code(self) -> i32 {
        match self {
            Verdict::Pass => 0,
            Verdict::Miss => 1,
            Verdict::Close => 3,
            Verdict::WrongFixture => 4,
            Verdict::NoVerdict => 5,
        }
    }
}

/// The bars a verdict applies.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Bars {
    pub min_share: f64,
    pub max_share: f64,
    pub min_saving: f64,
    pub max_spread: f64,
    pub max_mix_gap: f64,
}

impl Bars {
    /// Every value finite, the three shares and `max_mix_gap` within 0 to 1,
    /// `min_share` not above `max_share`, `max_spread` at least 1.
    pub fn new(
        min_share: f64,
        max_share: f64,
        min_saving: f64,
        max_spread: f64,
        max_mix_gap: f64,
    ) -> Result<Self, String> {
        let share = |name: &str, v: f64| {
            if v.is_finite() && (0.0..=1.0).contains(&v) {
                Ok(())
            } else {
                Err(format!("{name} {v} must be finite and within 0 to 1"))
            }
        };
        share("--min-share", min_share)?;
        share("--max-share", max_share)?;
        share("--min-saving", min_saving)?;
        share("--max-mix-gap", max_mix_gap)?;
        if min_share > max_share {
            return Err(format!(
                "--min-share {min_share} is above --max-share {max_share}"
            ));
        }
        if !(max_spread.is_finite() && max_spread >= 1.0) {
            return Err(format!(
                "--max-spread {max_spread} must be finite and at least 1"
            ));
        }
        Ok(Self {
            min_share,
            max_share,
            min_saving,
            max_spread,
            max_mix_gap,
        })
    }
}

/// Repetitions: at least [`MIN_REPS`].
pub fn validate_reps(reps: usize) -> Result<usize, String> {
    if reps < MIN_REPS {
        Err(format!("--reps {reps} is below {MIN_REPS}"))
    } else {
        Ok(reps)
    }
}

/// What the fixture checks found. All true is a fixture as configured.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Checks {
    /// Decode and scan row counts and the evaluated count are as configured.
    pub scan_counts_ok: bool,
    /// The fixture holds no byte at or above 0x80.
    pub ascii_ok: bool,
    /// Matches per class are zero, zero and every hit row.
    pub class_counts_ok: bool,
    /// The pre-check set one bit per hit row and per byte-only row.
    pub precheck_bits_ok: bool,
    /// The body pages are plain for layout plain, dictionary for dict.
    pub page_shape_ok: bool,
    /// Every figure appears once on the line and is finite.
    pub figures_once: bool,
}

impl Checks {
    pub fn all_ok() -> Self {
        Self {
            scan_counts_ok: true,
            ascii_ok: true,
            class_counts_ok: true,
            precheck_bits_ok: true,
            page_shape_ok: true,
            figures_once: true,
        }
    }

    pub fn fixture_ok(&self) -> bool {
        self.scan_counts_ok
            && self.ascii_ok
            && self.class_counts_ok
            && self.precheck_bits_ok
            && self.page_shape_ok
    }
}

/// `(scan - decode) / scan`, when both figures are present and finite.
///
/// This is the share of the scan that the whole word predicate adds: the
/// selection vector, the matcher's ASCII pass and lowercasing, tokenizing,
/// the match step, and the bloom section read and probe. It is an upper bound
/// on the tokenizer's share and says nothing about what a pre-check would
/// remove. It is biased slightly low as a predicate figure: the decode loop
/// checks `stream_ref` and `ts` for every row and the scan loop only for
/// surviving rows, so scan minus decode understates the predicate.
pub fn predicate_share(f: &Figures) -> Option<f64> {
    let (d, s) = (f.decode_ns?, f.scan_ns?);
    let share = (s - d) / s;
    (d.is_finite() && s.is_finite() && share.is_finite()).then_some(share)
}

/// The share of the scan a pre-check would save, in ns per row over scan:
/// `(a * (reference_absent - precheck) - (1 - a) * precheck) / scan`, where
/// `a` is absent rows over rows. An absent row skips the matcher and pays
/// the pre-check; every other row pays the pre-check and still matches.
pub fn estimated_saving_share(
    absent_fraction: f64,
    reference_absent_ns: f64,
    precheck_ns: f64,
    scan_ns: f64,
) -> f64 {
    let a = absent_fraction;
    (a * (reference_absent_ns - precheck_ns) - (1.0 - a) * precheck_ns) / scan_ns
}

/// [`estimated_saving_share`] of a case's figures, when all four are present
/// and the result is finite.
pub fn saving_of(f: &Figures) -> Option<f64> {
    let v = estimated_saving_share(
        f.absent_fraction?,
        f.reference_absent_ns?,
        f.precheck_ns?,
        f.scan_ns?,
    );
    v.is_finite().then_some(v)
}

/// The verdict of one case.
///
/// WRONG-FIXTURE: a count, a per-class match count, the pre-check bit count
/// or the page shape is not as configured. MISS: a figure is missing,
/// duplicated, not finite or not positive; or `spread_max` is above
/// `max_spread`. For layout plain, MISS also: scan is not above decode;
/// `reference_ns` is outside half to twice of `scan - decode`;
/// `reference_ns` and `reference_mix_ns` differ by more than `max_mix_gap` of
/// `reference_ns`; or `predicate_share` is above `max_share`. CLOSE (plain
/// only): `predicate_share` is below `min_share` or `estimated_saving_share`
/// is below `min_saving`. Otherwise PASS for plain. A `reference_absent` not
/// above `reference_hit`, or a pre-check above half of `reference_absent`, is
/// not a MISS: it is a plain finding that the pre-check does not pay, so
/// [`verdict_notes`] prints it and the saving against `min_saving` decides.
///
/// Layout dict never returns CLOSE or PASS. The reader matches once per
/// distinct dictionary entry, so a per-row reference cannot agree with the
/// scan and a low `predicate_share` closes nothing: with no WRONG-FIXTURE or
/// MISS finding above, a dict case is NO-VERDICT. The saving is withheld for
/// dict, so it is not a figure dict needs.
pub fn verdict(f: &Figures, checks: &Checks, bars: &Bars, layout: Layout) -> Verdict {
    if !checks.fixture_ok() {
        return Verdict::WrongFixture;
    }
    let plain = layout == Layout::Plain;
    let good = |v: Option<f64>| v.filter(|x| x.is_finite() && *x > 0.0);
    let (
        Some(decode),
        Some(scan),
        Some(reference),
        Some(_),
        Some(_),
        Some(_),
        Some(mix),
        Some(_),
        Some(spread),
        Some(_),
    ) = (
        good(f.decode_ns),
        good(f.scan_ns),
        good(f.reference_ns),
        good(f.reference_absent_ns),
        good(f.reference_byte_ns),
        good(f.reference_hit_ns),
        good(f.reference_mix_ns),
        good(f.precheck_ns),
        good(f.spread_max),
        good(f.mean_body_bytes),
    )
    else {
        return Verdict::Miss;
    };
    let Some(share) = predicate_share(f) else {
        return Verdict::Miss;
    };
    let saving = saving_of(f);
    if !checks.figures_once || (plain && saving.is_none()) || spread > bars.max_spread {
        return Verdict::Miss;
    }
    let Some(saving) = saving.filter(|_| plain) else {
        return Verdict::NoVerdict;
    };
    let kernel = scan - decode;
    if share <= 0.0
        || reference < kernel / REFERENCE_BAND
        || reference > kernel * REFERENCE_BAND
        || !mix_gap_ok(reference, mix, bars.max_mix_gap)
        || share > bars.max_share
    {
        return Verdict::Miss;
    }
    if share < bars.min_share || saving < bars.min_saving {
        Verdict::Close
    } else {
        Verdict::Pass
    }
}

/// Notes for a plain case whose figures say the pre-check does not pay:
/// `note=absent_not_above_hit` when `reference_absent` is not above
/// `reference_hit`, `note=precheck_above_half_absent` when the pre-check is
/// above half of `reference_absent`. They do not change the verdict. Empty
/// for dict, which does not judge them, and when a figure is missing.
pub fn verdict_notes(f: &Figures, layout: Layout) -> Vec<&'static str> {
    let mut notes = Vec::new();
    if layout != Layout::Plain {
        return notes;
    }
    let (Some(absent), Some(hit), Some(precheck)) =
        (f.reference_absent_ns, f.reference_hit_ns, f.precheck_ns)
    else {
        return notes;
    };
    if absent <= hit {
        notes.push("note=absent_not_above_hit");
    }
    if precheck > absent / 2.0 {
        notes.push("note=precheck_above_half_absent");
    }
    notes
}

/// The exit code of a run over several verdicts. With mixed cases the first
/// present of WRONG-FIXTURE (4), MISS (1), CLOSE (3), NO-VERDICT (5) wins,
/// else 0. An empty run is 1.
///
/// Exit codes of the binary, one meaning each: 0 every case PASS; 1 MISS, the
/// run is not a result (see [`verdict`] for the rules); 2 not a release
/// build, or a bad flag, including a config in which the absent, byte-only or
/// hit class rounds to zero rows; 3 CLOSE, the issue closes without the reader
/// change (a pre-check that does not pay is CLOSE, not MISS); 4 WRONG-FIXTURE;
/// 5 NO-VERDICT (layout dict, with no WRONG-FIXTURE or MISS).
pub fn run_exit_code(verdicts: &[Verdict]) -> i32 {
    if verdicts.is_empty() {
        return 1;
    }
    for v in [
        Verdict::WrongFixture,
        Verdict::Miss,
        Verdict::Close,
        Verdict::NoVerdict,
    ] {
        if verdicts.contains(&v) {
            return v.exit_code();
        }
    }
    Verdict::Pass.exit_code()
}

/// The middle value of `samples`, the mean of the two middle ones for an even
/// count. `None` for no samples or a non-finite sample.
pub fn median(samples: &[f64]) -> Option<f64> {
    if samples.is_empty() || samples.iter().any(|x| !x.is_finite()) {
        return None;
    }
    let mut v = samples.to_vec();
    v.sort_by(f64::total_cmp);
    let n = v.len();
    Some(if n % 2 == 1 {
        v[n / 2]
    } else {
        (v[n / 2 - 1] + v[n / 2]) / 2.0
    })
}

/// The largest max over min across the repetitions of every timed figure.
/// `None` when a figure has no sample or a sample is not positive and finite.
pub fn spread_max(loops: &[Vec<f64>]) -> Option<f64> {
    let mut worst: Option<f64> = None;
    for samples in loops {
        let min = samples.iter().copied().min_by(f64::total_cmp)?;
        let max = samples.iter().copied().max_by(f64::total_cmp)?;
        if !(min.is_finite() && max.is_finite() && min > 0.0) {
            return None;
        }
        worst = Some(worst.map_or(max / min, |w| w.max(max / min)));
    }
    worst
}

/// The order of `n` loops in repetition `rep`: the base order rotated by one
/// position per repetition.
pub fn rotated_order(n: usize, rep: usize) -> Vec<usize> {
    (0..n).map(|i| (i + rep) % n).collect()
}

fn figure(v: Option<f64>) -> String {
    v.map_or_else(|| "none".to_string(), |x| format!("{x:.3}"))
}

/// The keys of the figures that appear exactly once on a case line, in print
/// order.
pub const FIGURE_KEYS: [&str; 12] = [
    "mean_body_bytes",
    "decode_ns_per_row",
    "scan_ns_per_row",
    "reference_ns_per_row",
    "reference_absent_ns_per_row",
    "reference_byte_ns_per_row",
    "reference_hit_ns_per_row",
    "reference_mix_ns_per_row",
    "precheck_ns_per_row",
    "predicate_share",
    "estimated_saving_share",
    "spread_max",
];

/// The value printed for `estimated_saving_share` in layout dict.
pub const SAVING_SKIPPED: &str = "skipped";

/// The figures of a case on one line, without a verdict. Each figure appears
/// once.
pub fn format_figures(cfg: &Config, fx: &Fixture, f: &Figures) -> String {
    let mut s = String::new();
    let _ = write!(
        s,
        "layout={} absent_share={} body_bytes={} rows={} hit_rows={} byte_rows={} \
absent_rows={} mean_body_bytes={} decode_ns_per_row={} scan_ns_per_row={} \
reference_ns_per_row={} reference_absent_ns_per_row={} reference_byte_ns_per_row={} \
reference_hit_ns_per_row={} reference_mix_ns_per_row={} precheck_ns_per_row={} \
predicate_share={} estimated_saving_share={} spread_max={}",
        cfg.layout.name(),
        cfg.absent_share,
        cfg.body_bytes,
        fx.rows,
        fx.hit_rows,
        fx.byte_rows,
        fx.absent_rows,
        figure(f.mean_body_bytes),
        figure(f.decode_ns),
        figure(f.scan_ns),
        figure(f.reference_ns),
        figure(f.reference_absent_ns),
        figure(f.reference_byte_ns),
        figure(f.reference_hit_ns),
        figure(f.reference_mix_ns),
        figure(f.precheck_ns),
        figure(predicate_share(f)),
        match cfg.layout {
            Layout::Plain => figure(saving_of(f)),
            Layout::Dict => SAVING_SKIPPED.to_string(),
        },
        figure(f.spread_max),
    );
    s
}

/// Whether every key of [`FIGURE_KEYS`] appears exactly once on `line` with a
/// finite value. On a `layout=dict` line `estimated_saving_share` must read
/// [`SAVING_SKIPPED`] instead, and on no other line may it.
pub fn figures_present_once(line: &str) -> bool {
    let dict = line.split(' ').any(|t| t == "layout=dict");
    FIGURE_KEYS.iter().all(|key| {
        let needle = format!("{key}=");
        let mut hits = line
            .match_indices(&needle)
            .filter(|(i, _)| *i == 0 || line.as_bytes()[*i - 1] == b' ');
        let (Some((i, _)), None) = (hits.next(), hits.next()) else {
            return false;
        };
        let value = line[i + needle.len()..].split(' ').next();
        if *key == "estimated_saving_share" && dict {
            return value == Some(SAVING_SKIPPED);
        }
        value
            .and_then(|v| v.parse::<f64>().ok())
            .is_some_and(f64::is_finite)
    })
}

/// The printed line of a case: the figures, a note for each failed fixture
/// check, the `notes` of [`verdict_notes`], then the verdict.
pub fn format_line(figures: &str, checks: &Checks, notes: &[&str], v: Verdict) -> String {
    let mut s = figures.to_string();
    for (ok, name) in [
        (checks.scan_counts_ok, "scan_counts"),
        (checks.ascii_ok, "non_ascii"),
        (checks.class_counts_ok, "class_counts"),
        (checks.precheck_bits_ok, "precheck_bits"),
        (checks.page_shape_ok, "page_shape"),
    ] {
        if !ok {
            let _ = write!(s, " fixture=WRONG({name})");
        }
    }
    for note in notes {
        let _ = write!(s, " {note}");
    }
    if v == Verdict::NoVerdict {
        s.push_str(
            " reference_band=skipped saving_bar=skipped reason=dict_reader_matches_once_per_entry",
        );
    }
    let _ = write!(s, " {}", v.name());
    s
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use ravel_logseg::reader::PhraseMatcher;

    fn cfg(rows: usize, absent: f64, hit: f64, layout: Layout) -> Config {
        Config {
            rows,
            body_bytes: 83,
            absent_share: absent,
            hit_share: hit,
            word: "error".into(),
            layout,
            seed: 5198,
        }
    }

    /// Rows holding the word's tokens as a contiguous run, by the tokenizer.
    fn naive_hit(body: &str, word: &str) -> bool {
        let q = tokens(word);
        let t = tokens(body);
        t.windows(q.len()).any(|w| w == q.as_slice())
    }

    fn naive_bytes(body: &str, word: &str) -> bool {
        body.to_lowercase().contains(&word.to_lowercase())
    }

    #[test]
    fn fixture_counts_match_the_configured_shares() {
        let configs = [
            cfg(20_000, 0.756, 0.2411, Layout::Plain),
            cfg(20_001, 0.5, 0.45, Layout::Plain),
            cfg(30_000, 0.95, 0.049, Layout::Dict),
        ];
        for c in configs {
            let (bodies, fx) = build_bodies(&c).expect("builds");
            assert_eq!(bodies.len(), c.rows);
            let hit = bodies.iter().filter(|b| naive_hit(b, &c.word)).count();
            let byte = bodies
                .iter()
                .filter(|b| naive_bytes(b, &c.word) && !naive_hit(b, &c.word))
                .count();
            let absent = bodies.iter().filter(|b| !naive_bytes(b, &c.word)).count();
            assert_eq!(fx.rows, c.rows);
            assert_eq!(fx.hit_rows, hit, "hit rows, {c:?}");
            assert_eq!(fx.byte_rows, byte, "byte-only rows, {c:?}");
            assert_eq!(fx.non_ascii_rows, 0);
            assert_eq!(hit, (c.hit_share * c.rows as f64).floor() as usize);
            assert_eq!(absent, (c.absent_share * c.rows as f64).floor() as usize);
            assert_eq!(hit + byte + absent, c.rows);
            // Hits are written in mixed case.
            let upper = |b: &&String| {
                b.split(' ')
                    .any(|w| w != c.word && w.eq_ignore_ascii_case(&c.word))
            };
            let lower = |b: &&String| b.split(' ').any(|w| w == c.word);
            assert!(bodies.iter().filter(upper).count() > 0, "no upper-case hit");
            assert!(bodies.iter().filter(lower).count() > 0, "no lower-case hit");
        }
    }

    #[test]
    fn scan_returns_exactly_the_hit_rows() {
        for layout in [Layout::Plain, Layout::Dict] {
            let c = cfg(20_000, 0.756, 0.2411, layout);
            let (bodies, fx) = build_bodies(&c).expect("builds");
            let object = build_object(&bodies).expect("object");
            let reader = RlogReader::new(&object, &rlog_config()).expect("open");
            let decode = scan_pass(&reader, &object, None).expect("decode");
            assert_eq!(decode.returned, c.rows as u64, "{layout:?} decode rows");
            let scan = scan_pass(&reader, &object, Some(&c.word)).expect("scan");
            assert_eq!(scan.returned, fx.hit_rows as u64, "{layout:?} hit rows");
            assert_eq!(scan.evaluated, c.rows as u64, "{layout:?} evaluated");
            let m = PhraseMatcher::new(&c.word);
            let reference = bodies.iter().filter(|b| m.matches(b.as_bytes())).count();
            assert_eq!(reference, fx.hit_rows, "{layout:?} reference rows");
        }
    }

    #[test]
    fn same_seed_same_bodies() {
        for layout in [Layout::Plain, Layout::Dict] {
            let c = cfg(5_000, 0.8, 0.1, layout);
            let a = build_bodies(&c).expect("a");
            let b = build_bodies(&c).expect("b");
            assert_eq!(a, b);
            let other = Config { seed: 1, ..c };
            assert_ne!(a.0, build_bodies(&other).expect("c").0);
        }
    }

    #[test]
    fn dict_layout_draws_from_the_pool() {
        let c = cfg(20_000, 0.756, 0.2411, Layout::Dict);
        let (bodies, _) = build_bodies(&c).expect("builds");
        let mut distinct = bodies.clone();
        distinct.sort();
        distinct.dedup();
        assert!(distinct.len() <= DICT_BODIES, "{} distinct", distinct.len());
        assert!(distinct.len() >= DICT_BODIES * 9 / 10);
    }

    #[test]
    fn filler_never_holds_the_word_in_any_case() {
        let c = cfg(10, 1.0, 0.0, Layout::Plain);
        for f in c.filler().expect("pool") {
            assert!(!f.to_lowercase().contains("error"), "{f}");
        }
        let cache = Config {
            word: "CACHE".into(),
            ..c
        };
        let pool = cache.filler().expect("pool");
        assert!(!pool.iter().any(|f| f.to_lowercase().contains("cache")));
        assert!(pool.len() < FILLER.len());
    }

    #[test]
    fn an_empty_class_is_refused_naming_the_flags() {
        // rows 1000: absent 700, hit 300, byte-only 0.
        let e = build_bodies(&cfg(1_000, 0.7, 0.3, Layout::Plain)).expect_err("empty byte class");
        assert!(
            e.contains("--absent-share") && e.contains("--hit-share"),
            "{e}"
        );
        assert!(e.contains("byte-only"), "{e}");
        // All absent: byte-only and hit are empty; byte-only is checked first.
        let e = cfg(1_000, 1.0, 0.0, Layout::Plain)
            .validate()
            .expect_err("all absent");
        assert!(e.contains("leave the byte-only class with 0"), "{e}");
        // A share that rounds down to zero rows is empty too: 0.0009 of 1000.
        let e = cfg(1_000, 0.0009, 0.5, Layout::Plain)
            .validate()
            .expect_err("absent rounds to 0");
        assert!(e.contains("absent class"), "{e}");
        // One row in each class is accepted: 1000 rows, 1 / 1 / 998.
        assert!(cfg(1_000, 0.998, 0.001, Layout::Plain).validate().is_ok());
    }

    #[test]
    fn sweep_cases_keep_the_hit_ratio_and_refuse_empty_classes() {
        // Ratio 0.1 / (1 - 0.8) = 0.5 of the non-absent share is hit.
        let cases = sweep_cases(&cfg(1_000_000, 0.8, 0.1, Layout::Plain)).expect("cases");
        assert_eq!(cases.len(), 9);
        let pairs: Vec<(f64, usize)> = cases
            .iter()
            .map(|c| (c.absent_share, c.body_bytes))
            .collect();
        let mut want = Vec::new();
        for a in [0.50, 0.80, 0.95] {
            for b in [40, 120, 300] {
                want.push((a, b));
            }
        }
        assert_eq!(pairs, want);
        for c in &cases {
            let hit = (1.0 - c.absent_share) * 0.5;
            assert!((c.hit_share - hit).abs() < 1e-12, "{c:?}");
            assert!(c.hit_share.is_finite());
        }
        // All-absent flags: no NaN ratio, a refusal.
        let e = sweep_cases(&cfg(1_000_000, 1.0, 0.0, Layout::Plain)).expect_err("absent 1");
        assert!(e.contains("--absent-share"), "{e}");
        // Hit share equal to the whole rest: ratio 1, byte-only class empty in
        // every case.
        let e = sweep_cases(&cfg(1_000_000, 0.5, 0.5, Layout::Plain)).expect_err("no byte");
        assert!(e.contains("--sweep case") && e.contains("byte-only"), "{e}");
    }

    #[test]
    fn shares_over_one_are_refused() {
        assert!(build_bodies(&cfg(100, 0.8, 0.3, Layout::Plain)).is_err());
        assert!(build_bodies(&cfg(100, f64::NAN, 0.1, Layout::Plain)).is_err());
    }

    fn good() -> Figures {
        Figures {
            decode_ns: Some(10.0),
            scan_ns: Some(40.0),
            reference_ns: Some(30.0),
            reference_absent_ns: Some(40.0),
            reference_byte_ns: Some(20.0),
            reference_hit_ns: Some(20.0),
            reference_mix_ns: Some(30.0),
            precheck_ns: Some(10.0),
            spread_max: Some(1.1),
            mean_body_bytes: Some(83.0),
            absent_fraction: Some(0.75),
        }
    }

    fn bars() -> Bars {
        Bars::new(0.30, 0.95, 0.15, 1.25, 0.05).expect("bars")
    }

    fn judge(f: &Figures) -> Verdict {
        verdict(f, &Checks::all_ok(), &bars(), Layout::Plain)
    }

    #[test]
    fn saving_formula_has_exact_values() {
        // (0.75 * (40 - 10) - 0.25 * 10) / 40 = 20 / 40.
        let s = estimated_saving_share(0.75, 40.0, 10.0, 40.0);
        assert_eq!(s.to_bits(), 0.5f64.to_bits());
        assert_eq!(saving_of(&good()).map(f64::to_bits), Some(0.5f64.to_bits()));
        // (0.5 * (10 - 12) - 0.5 * 12) / 100 = -7 / 100: a pre-check dearer
        // than the matcher saves a negative share.
        let n = estimated_saving_share(0.5, 10.0, 12.0, 100.0);
        assert_eq!(n.to_bits(), (-0.07f64).to_bits());
        // No absent rows: the pre-check is pure cost.
        let z = estimated_saving_share(0.0, 99.0, 10.0, 100.0);
        assert_eq!(z.to_bits(), (-0.1f64).to_bits());
    }

    #[test]
    fn verdict_pass() {
        let v = judge(&good());
        assert_eq!(v, Verdict::Pass);
        assert_eq!(v.exit_code(), 0);
    }

    #[test]
    fn verdict_miss_cases() {
        let cases: Vec<(&str, Figures, Checks)> = vec![
            (
                "missing figure",
                Figures {
                    precheck_ns: None,
                    ..good()
                },
                Checks::all_ok(),
            ),
            (
                "not finite",
                Figures {
                    scan_ns: Some(f64::NAN),
                    ..good()
                },
                Checks::all_ok(),
            ),
            (
                "not positive",
                Figures {
                    reference_byte_ns: Some(0.0),
                    ..good()
                },
                Checks::all_ok(),
            ),
            (
                "duplicated figure",
                good(),
                Checks {
                    figures_once: false,
                    ..Checks::all_ok()
                },
            ),
            (
                // kernel 30: 14.9 is below half, 60.1 above twice.
                "reference below half",
                Figures {
                    reference_ns: Some(14.9),
                    reference_mix_ns: Some(14.9),
                    ..good()
                },
                Checks::all_ok(),
            ),
            (
                "reference above twice",
                Figures {
                    reference_ns: Some(60.1),
                    reference_mix_ns: Some(60.1),
                    ..good()
                },
                Checks::all_ok(),
            ),
            (
                // share (40 - 1) / 40 = 0.975; reference 39 is inside the band.
                "share above max",
                Figures {
                    decode_ns: Some(1.0),
                    reference_ns: Some(39.0),
                    reference_mix_ns: Some(39.0),
                    ..good()
                },
                Checks::all_ok(),
            ),
            (
                "spread above max",
                Figures {
                    spread_max: Some(1.26),
                    ..good()
                },
                Checks::all_ok(),
            ),
        ];
        for (name, f, c) in cases {
            let v = verdict(&f, &c, &bars(), Layout::Plain);
            assert_eq!(v, Verdict::Miss, "{name}");
            assert_eq!(v.exit_code(), 1, "{name}");
        }
        // The edges pass: reference at half and twice, precheck at half of
        // absent, spread at the bar.
        for f in [
            Figures {
                reference_ns: Some(15.0),
                reference_mix_ns: Some(15.0),
                ..good()
            },
            Figures {
                reference_ns: Some(60.0),
                reference_mix_ns: Some(60.0),
                ..good()
            },
            Figures {
                precheck_ns: Some(20.0),
                ..good()
            },
            Figures {
                spread_max: Some(1.25),
                ..good()
            },
        ] {
            assert_eq!(judge(&f), Verdict::Pass, "{f:?}");
        }
    }

    #[test]
    fn expensive_precheck_below_the_saving_bar_is_close_with_a_note() {
        // Pre-check 30 over absent 40: saving (0.75 * 10 - 0.25 * 30) / 40 = 0.
        let f = Figures {
            precheck_ns: Some(30.0),
            ..good()
        };
        assert_eq!(saving_of(&f).map(f64::to_bits), Some(0.0f64.to_bits()));
        let v = judge(&f);
        assert_eq!(v, Verdict::Close);
        assert_eq!(v.exit_code(), 3);
        assert_eq!(
            verdict_notes(&f, Layout::Plain),
            vec!["note=precheck_above_half_absent"]
        );
    }

    #[test]
    fn expensive_precheck_above_the_saving_bar_is_pass_with_a_note() {
        // Pre-check 20.1 is above half of absent 40; the saving is
        // (0.75 * 19.9 - 0.25 * 20.1) / 40 = 0.2475, above the 0.15 bar.
        let f = Figures {
            precheck_ns: Some(20.1),
            ..good()
        };
        let saving = saving_of(&f).expect("saving");
        assert!((saving - 0.2475).abs() < 1e-12, "{saving}");
        let v = judge(&f);
        assert_eq!(v, Verdict::Pass);
        assert_eq!(v.exit_code(), 0);
        let notes = verdict_notes(&f, Layout::Plain);
        assert_eq!(notes, vec!["note=precheck_above_half_absent"]);
        let line = format_line("x=1", &Checks::all_ok(), &notes, v);
        assert_eq!(line, "x=1 note=precheck_above_half_absent PASS");
    }

    #[test]
    fn absent_not_above_hit_is_a_note_not_a_miss() {
        for hit in [40.0, 45.0] {
            let f = Figures {
                reference_hit_ns: Some(hit),
                ..good()
            };
            assert_eq!(judge(&f), Verdict::Pass, "hit {hit}");
            assert_eq!(
                verdict_notes(&f, Layout::Plain),
                vec!["note=absent_not_above_hit"]
            );
        }
        // The good figures and the dict layout carry no note; the edge at
        // half of absent is not above half.
        assert!(verdict_notes(&good(), Layout::Plain).is_empty());
        let edge = Figures {
            precheck_ns: Some(20.0),
            ..good()
        };
        assert!(verdict_notes(&edge, Layout::Plain).is_empty());
        let both = Figures {
            reference_hit_ns: Some(40.0),
            precheck_ns: Some(21.0),
            ..good()
        };
        assert_eq!(verdict_notes(&both, Layout::Plain).len(), 2);
        assert!(verdict_notes(&both, Layout::Dict).is_empty());
    }

    #[test]
    fn verdict_close_cases() {
        // share (40 - 35) / 40 = 0.125 < 0.30; reference 5 matches kernel 5.
        let low_share = Figures {
            decode_ns: Some(35.0),
            reference_ns: Some(5.0),
            reference_mix_ns: Some(5.0),
            ..good()
        };
        // saving (0.75 * 12 - 0.25 * 12) / 40 = 0.15 < 0.2.
        let low_saving = Figures {
            reference_absent_ns: Some(24.0),
            precheck_ns: Some(12.0),
            ..good()
        };
        let strict = Bars::new(0.30, 0.95, 0.2, 1.25, 0.05).expect("bars");
        for f in [low_share, low_saving] {
            let v = verdict(&f, &Checks::all_ok(), &strict, Layout::Plain);
            assert_eq!(v, Verdict::Close, "{f:?}");
            assert_eq!(v.exit_code(), 3);
        }
        // Saving exactly at the bar passes.
        let at = Bars::new(0.30, 0.95, 0.15, 1.25, 0.05).expect("bars");
        assert_eq!(
            verdict(&low_saving, &Checks::all_ok(), &at, Layout::Plain),
            Verdict::Pass
        );
    }

    #[test]
    fn verdict_wrong_fixture_for_each_check() {
        for c in [
            Checks {
                scan_counts_ok: false,
                ..Checks::all_ok()
            },
            Checks {
                ascii_ok: false,
                ..Checks::all_ok()
            },
            Checks {
                class_counts_ok: false,
                ..Checks::all_ok()
            },
            Checks {
                precheck_bits_ok: false,
                ..Checks::all_ok()
            },
            Checks {
                page_shape_ok: false,
                ..Checks::all_ok()
            },
        ] {
            // A missing figure would be a MISS; the fixture wins.
            let f = Figures {
                scan_ns: None,
                ..good()
            };
            let v = verdict(&f, &c, &bars(), Layout::Plain);
            assert_eq!(v, Verdict::WrongFixture, "{c:?}");
            assert_eq!(v.exit_code(), 4);
        }
    }

    fn dict_verdict(f: &Figures, c: &Checks, b: &Bars) -> Verdict {
        verdict(f, c, b, Layout::Dict)
    }

    #[test]
    fn verdict_dict_is_capped_at_no_verdict() {
        let strict = Bars::new(0.30, 0.95, 0.2, 1.25, 0.05).expect("bars");
        // Share (40 - 35) / 40 = 0.125 is below 0.30: CLOSE on plain.
        let low_share = Figures {
            decode_ns: Some(35.0),
            reference_ns: Some(5.0),
            reference_mix_ns: Some(5.0),
            ..good()
        };
        assert_eq!(
            verdict(&low_share, &Checks::all_ok(), &strict, Layout::Plain),
            Verdict::Close
        );
        let v = dict_verdict(&low_share, &Checks::all_ok(), &strict);
        assert_eq!(v, Verdict::NoVerdict);
        assert_eq!(v.exit_code(), 5);
        // Reference 5 is outside the band of kernel 30 and the saving is
        // 0.15 below the 0.2 bar; neither is judged for dict, both are for
        // plain.
        let f = Figures {
            reference_ns: Some(5.0),
            reference_mix_ns: Some(5.0),
            reference_absent_ns: Some(24.0),
            precheck_ns: Some(12.0),
            ..good()
        };
        assert_eq!(
            dict_verdict(&f, &Checks::all_ok(), &strict),
            Verdict::NoVerdict
        );
        assert_eq!(
            verdict(&f, &Checks::all_ok(), &strict, Layout::Plain),
            Verdict::Miss
        );
        // The good figures are PASS on plain and NO-VERDICT on dict.
        assert_eq!(
            dict_verdict(&good(), &Checks::all_ok(), &bars()),
            Verdict::NoVerdict
        );
    }

    #[test]
    fn verdict_dict_wrong_fixture_and_miss_still_apply() {
        let wrong = Checks {
            class_counts_ok: false,
            ..Checks::all_ok()
        };
        let low_share = Figures {
            decode_ns: Some(35.0),
            ..good()
        };
        assert_eq!(
            dict_verdict(&low_share, &wrong, &bars()),
            Verdict::WrongFixture
        );
        let nan = Figures {
            scan_ns: Some(f64::NAN),
            ..good()
        };
        let missing = Figures {
            precheck_ns: None,
            ..good()
        };
        let no_mix = Figures {
            reference_mix_ns: None,
            ..good()
        };
        let spread = Figures {
            spread_max: Some(1.26),
            ..good()
        };
        for (name, f) in [
            ("non-finite", nan),
            ("missing", missing),
            ("no mix", no_mix),
            ("spread", spread),
        ] {
            assert_eq!(
                dict_verdict(&f, &Checks::all_ok(), &bars()),
                Verdict::Miss,
                "{name}"
            );
        }
        let dup = Checks {
            figures_once: false,
            ..Checks::all_ok()
        };
        assert_eq!(dict_verdict(&good(), &dup, &bars()), Verdict::Miss);
    }

    #[test]
    fn mix_has_exact_values() {
        let fx = Fixture {
            rows: 100,
            hit_rows: 10,
            byte_rows: 10,
            absent_rows: 80,
            non_ascii_rows: 0,
        };
        // (80 * 40 + 10 * 20 + 10 * 30) / 100 = 3700 / 100.
        let m = reference_mix_ns(&fx, Some(40.0), Some(20.0), Some(30.0));
        assert_eq!(m.map(f64::to_bits), Some(37.0f64.to_bits()));
        assert_eq!(reference_mix_ns(&fx, None, Some(1.0), Some(1.0)), None);
        assert_eq!(
            reference_mix_ns(&fx, Some(f64::NAN), Some(1.0), Some(1.0)),
            None
        );
    }

    #[test]
    fn mix_gap_check_flips_at_the_bar() {
        // Reference 100: a mix of 105 is exactly 5 percent away.
        assert!(mix_gap_ok(100.0, 105.0, 0.05));
        assert!(mix_gap_ok(100.0, 95.0, 0.05));
        assert!(!mix_gap_ok(100.0, 105.01, 0.05));
        assert!(!mix_gap_ok(100.0, 94.99, 0.05));
        let at = Figures {
            reference_ns: Some(30.0),
            reference_mix_ns: Some(31.5),
            ..good()
        };
        let over = Figures {
            reference_mix_ns: Some(31.6),
            ..at
        };
        let under = Figures {
            reference_mix_ns: Some(28.4),
            ..at
        };
        assert_eq!(judge(&at), Verdict::Pass);
        assert_eq!(judge(&over), Verdict::Miss);
        assert_eq!(judge(&under), Verdict::Miss);
        // The bar is the flag's: a wider bar passes the same figures.
        let wide = Bars::new(0.30, 0.95, 0.15, 1.25, 0.10).expect("bars");
        assert_eq!(
            verdict(&over, &Checks::all_ok(), &wide, Layout::Plain),
            Verdict::Pass
        );
    }

    #[test]
    fn run_exit_code_priority_is_4_1_3_5_0() {
        use Verdict::*;
        assert_eq!(run_exit_code(&[]), 1);
        assert_eq!(run_exit_code(&[Pass, Pass]), 0);
        assert_eq!(run_exit_code(&[Pass, NoVerdict]), 5);
        assert_eq!(run_exit_code(&[NoVerdict, Close, Pass]), 3);
        assert_eq!(run_exit_code(&[Close, Miss, NoVerdict]), 1);
        assert_eq!(run_exit_code(&[Miss, WrongFixture, Close]), 4);
        assert_eq!(run_exit_code(&[WrongFixture]), 4);
        assert_eq!(run_exit_code(&[Close]), 3);
        assert_eq!(run_exit_code(&[Miss]), 1);
    }

    #[test]
    fn bars_refuse_bad_values() {
        let ok = (0.30, 0.95, 0.15, 1.25, 0.05);
        assert!(Bars::new(ok.0, ok.1, ok.2, ok.3, ok.4).is_ok());
        assert!(Bars::new(0.0, 1.0, 0.0, 1.0, 0.0).is_ok());
        let nan = f64::NAN;
        let inf = f64::INFINITY;
        for (a, b, c, d, e) in [
            (nan, ok.1, ok.2, ok.3, ok.4),
            (ok.0, nan, ok.2, ok.3, ok.4),
            (ok.0, ok.1, nan, ok.3, ok.4),
            (ok.0, ok.1, ok.2, nan, ok.4),
            (ok.0, ok.1, ok.2, ok.3, nan),
            (-0.1, ok.1, ok.2, ok.3, ok.4),
            (ok.0, 1.1, ok.2, ok.3, ok.4),
            (ok.0, inf, ok.2, ok.3, ok.4),
            (ok.0, ok.1, 1.5, ok.3, ok.4),
            (ok.0, ok.1, -0.5, ok.3, ok.4),
            (0.9, 0.5, ok.2, ok.3, ok.4),
            (ok.0, ok.1, ok.2, 0.99, ok.4),
            (ok.0, ok.1, ok.2, inf, ok.4),
            (ok.0, ok.1, ok.2, ok.3, 1.1),
            (ok.0, ok.1, ok.2, ok.3, -0.01),
            (ok.0, ok.1, ok.2, ok.3, inf),
        ] {
            assert!(Bars::new(a, b, c, d, e).is_err(), "{a} {b} {c} {d} {e}");
        }
    }

    #[test]
    fn reps_below_three_are_refused() {
        assert!(validate_reps(2).is_err());
        assert!(validate_reps(0).is_err());
        assert_eq!(validate_reps(3), Ok(3));
        assert_eq!(validate_reps(5), Ok(5));
    }

    #[test]
    fn median_spread_and_rotation() {
        assert_eq!(median(&[3.0, 1.0, 2.0]), Some(2.0));
        assert_eq!(median(&[4.0, 1.0, 2.0, 3.0]), Some(2.5));
        assert_eq!(median(&[]), None);
        assert_eq!(median(&[1.0, f64::NAN, 2.0]), None);
        // max over min per loop: 4/2 = 2 and 3/1.5 = 2; the larger wins.
        let loops = vec![vec![2.0, 4.0, 3.0], vec![1.5, 3.0, 2.0]];
        assert_eq!(spread_max(&loops), Some(2.0));
        let loops = vec![vec![2.0, 3.0, 2.5], vec![1.0, 5.0, 2.0]];
        assert_eq!(spread_max(&loops), Some(5.0));
        assert_eq!(spread_max(&[vec![0.0, 1.0]]), None);
        assert_eq!(spread_max(&[vec![]]), None);
        assert_eq!(rotated_order(3, 0), vec![0, 1, 2]);
        assert_eq!(rotated_order(3, 1), vec![1, 2, 0]);
        assert_eq!(rotated_order(3, 4), vec![1, 2, 0]);
        assert_eq!(rotated_order(7, 6), vec![6, 0, 1, 2, 3, 4, 5]);
    }

    #[test]
    fn class_counts_and_precheck_bits_are_exact_on_a_small_fixture() {
        let c = cfg(20_000, 0.756, 0.2411, Layout::Plain);
        let (bodies, classes, fx) = build_classified(&c).expect("builds");
        let blocks = precheck_blocks(&bodies);
        let cells = class_cells(&blocks, &classes);
        assert_eq!(cells.all.len(), 20_000);
        assert_eq!(cells.absent.len(), fx.absent_rows);
        assert_eq!(cells.byte.len(), fx.byte_rows);
        assert_eq!(cells.hit.len(), fx.hit_rows);
        assert_eq!(fx.absent_rows, 15_120);
        assert_eq!(fx.hit_rows, 4_822);
        assert_eq!(fx.byte_rows, 58);
        let m = PhraseMatcher::new(&c.word);
        assert_eq!(class_match_counts(&m, &blocks, &cells), [0, 0, fx.hit_rows]);
        assert_eq!(count_matches(&m, &blocks, &cells.all), fx.hit_rows);
        let mut pre = Precheck::new(&c.word);
        let mut bits = 0;
        for (b, chunk) in blocks.iter().zip(classes.chunks(BLOCK_ROWS)) {
            bits += pre.run(b);
            for (row, class) in chunk.iter().enumerate() {
                assert_eq!(pre.bit(row), *class != RowClass::Absent, "row {row}");
            }
        }
        assert_eq!(bits, fx.hit_rows + fx.byte_rows);
        let mean = mean_body_bytes(&bodies).expect("mean");
        let total: usize = bodies.iter().map(String::len).sum();
        assert_eq!(mean.to_bits(), (total as f64 / 20_000.0).to_bits());
    }

    #[test]
    fn a_class_list_holds_exactly_its_rows_in_order() {
        // Two blocks: 8,192 rows and 1,808.
        let c = cfg(10_000, 0.5, 0.3, Layout::Plain);
        let (bodies, classes, fx) = build_classified(&c).expect("builds");
        let blocks = precheck_blocks(&bodies);
        assert_eq!(blocks.len(), 2);
        let cells = class_cells(&blocks, &classes);
        assert_eq!(
            (cells.absent.len(), cells.byte.len(), cells.hit.len()),
            (5_000, 2_000, 3_000)
        );
        assert_eq!(fx.absent_rows + fx.byte_rows + fx.hit_rows, cells.all.len());
        // Each list walks its class's rows in the order written, and each
        // range is the row's own body.
        for (list, want) in [
            (&cells.absent, RowClass::Absent),
            (&cells.byte, RowClass::Byte),
            (&cells.hit, RowClass::Hit),
        ] {
            let rows: Vec<usize> = (0..classes.len()).filter(|&i| classes[i] == want).collect();
            assert_eq!(list.len(), rows.len(), "{want:?}");
            for (r, &row) in list.iter().zip(&rows) {
                let got = &blocks[r.block].bytes[r.start..r.end];
                assert_eq!(got, bodies[row].as_bytes(), "{want:?} row {row}");
            }
        }
        // Matching a class list counts that class's matches only: the
        // matcher accepts exactly the hit rows.
        let m = PhraseMatcher::new(&c.word);
        assert_eq!(count_matches(&m, &blocks, &cells.hit), 3_000);
        assert_eq!(count_matches(&m, &blocks, &cells.absent), 0);
        assert_eq!(count_matches(&m, &blocks, &cells.byte), 0);
        assert_eq!(count_matches(&m, &blocks, &cells.all), 3_000);
    }

    fn cells(v: &[&str]) -> PrecheckBlock {
        PrecheckBlock::from_cells(v.iter().map(|c| c.as_bytes()))
    }

    #[test]
    fn precheck_sets_no_bit_for_a_match_across_a_cell_boundary() {
        // "err" ends one cell and "or" begins the next: the concatenation
        // holds "error" but neither cell does.
        let mut pre = Precheck::new("error");
        let split = cells(&["xxerr", "orzz"]);
        assert_eq!(pre.run(&split), 0);
        assert!(!pre.bit(0));
        assert!(!pre.bit(1));
        // The same bytes in one cell set the bit.
        let whole = cells(&["xxerror", "zz"]);
        assert_eq!(pre.run(&whole), 1);
        assert!(pre.bit(0));
        assert!(!pre.bit(1));
    }

    #[test]
    fn precheck_finds_a_match_overlapping_a_boundary_match() {
        // "xab" + "aba" concatenates to "xababa": the match at 1 spans the
        // cells, the overlapping match at 3 lies wholly inside cell 1.
        let mut pre = Precheck::new("aba");
        assert_eq!(pre.run(&cells(&["xab", "aba"])), 1);
        assert!(!pre.bit(0));
        assert!(pre.bit(1));
    }

    #[test]
    fn precheck_is_ascii_case_insensitive_and_handles_empty_cells() {
        let mut pre = Precheck::new("Error");
        let block = cells(&["an ERROR here", "", "none", "eRrOr", ""]);
        assert_eq!(pre.run(&block), 2);
        assert!(pre.bit(0));
        assert!(!pre.bit(1));
        assert!(!pre.bit(2));
        assert!(pre.bit(3));
        assert!(!pre.bit(4));
        assert!(!pre.bit(5));
    }

    #[test]
    fn page_shape_follows_the_layout() {
        for (layout, dict) in [(Layout::Plain, false), (Layout::Dict, true)] {
            let c = cfg(20_000, 0.756, 0.2411, layout);
            let (bodies, _) = build_bodies(&c).expect("builds");
            let object = build_object(&bodies).expect("object");
            assert_eq!(body_page_is_dict(&object), Ok(dict), "{layout:?}");
        }
    }

    #[test]
    fn line_holds_each_figure_once() {
        let c = cfg(100, 0.8, 0.1, Layout::Plain);
        let fx = Fixture {
            rows: 100,
            hit_rows: 10,
            byte_rows: 10,
            absent_rows: 80,
            non_ascii_rows: 0,
        };
        let figures = format_figures(&c, &fx, &good());
        assert!(figures_present_once(&figures), "{figures}");
        let line = format_line(&figures, &Checks::all_ok(), &[], Verdict::Pass);
        for key in [
            "rows=100 ",
            "hit_rows=10 ",
            "byte_rows=10 ",
            "absent_rows=80 ",
            "mean_body_bytes=83.000 ",
            "decode_ns_per_row=10.000 ",
            "scan_ns_per_row=40.000 ",
            "reference_ns_per_row=30.000 ",
            "reference_absent_ns_per_row=40.000 ",
            "reference_byte_ns_per_row=20.000 ",
            "reference_hit_ns_per_row=20.000 ",
            "reference_mix_ns_per_row=30.000 ",
            "precheck_ns_per_row=10.000 ",
            "predicate_share=0.750 ",
            "estimated_saving_share=0.500 ",
        ] {
            assert_eq!(line.matches(key).count(), 1, "{key} in {line}");
        }
        assert_eq!(line.matches("spread_max=1.100").count(), 1);
        assert!(line.ends_with(" PASS"));
        assert!(!line.contains('\n'));
        assert!(!line.contains("tokenize_share"));
        // A duplicated, missing or non-finite figure is not present once.
        assert!(!figures_present_once(&format!(
            "{figures} spread_max=1.100"
        )));
        assert!(!figures_present_once(
            &figures.replace(" spread_max=", " other=")
        ));
        let none = Figures {
            precheck_ns: None,
            ..good()
        };
        assert!(!figures_present_once(&format_figures(&c, &fx, &none)));
        assert!(!figures_present_once(
            &figures.replace("scan_ns_per_row=40.000", "scan_ns_per_row=NaN")
        ));
        // A figure whose key ends another key's name is not counted for it.
        assert!(!figures_present_once(
            &figures.replace(" reference_ns_per_row=", " x_reference_ns_per_row=")
        ));
    }

    #[test]
    fn dict_line_skips_the_saving_exactly_once() {
        let c = cfg(100, 0.8, 0.1, Layout::Dict);
        let fx = Fixture {
            rows: 100,
            hit_rows: 10,
            byte_rows: 10,
            absent_rows: 80,
            non_ascii_rows: 0,
        };
        // good() has a saving of 0.5 on plain; dict prints none.
        let figures = format_figures(&c, &fx, &good());
        assert!(figures_present_once(&figures), "{figures}");
        let line = format_line(&figures, &Checks::all_ok(), &[], Verdict::NoVerdict);
        assert_eq!(line.matches("estimated_saving_share=").count(), 1, "{line}");
        assert_eq!(line.matches("estimated_saving_share=skipped ").count(), 1);
        assert!(!line.contains("estimated_saving_share=0"));
        assert_eq!(line.matches("reference_mix_ns_per_row=30.000 ").count(), 1);
        // A number in the skipped slot, or a missing key, is not present once.
        let numeric = figures.replace(
            "estimated_saving_share=skipped",
            "estimated_saving_share=0.5",
        );
        assert!(!figures_present_once(&numeric));
        // The skip is for dict only.
        let plain = figures.replace("layout=dict", "layout=plain");
        assert!(!figures_present_once(&plain));
        // Other keys are still checked on a dict line.
        assert!(!figures_present_once(
            &figures.replace("scan_ns_per_row=40.000", "scan_ns_per_row=skipped")
        ));
    }

    #[test]
    fn line_notes_wrong_fixture_and_no_verdict() {
        let figures = "x=1";
        let c = Checks {
            page_shape_ok: false,
            ..Checks::all_ok()
        };
        let line = format_line(figures, &c, &[], Verdict::WrongFixture);
        assert_eq!(line, "x=1 fixture=WRONG(page_shape) WRONG-FIXTURE");
        // An ASCII failure names itself, not the scan counts.
        let ascii = Checks {
            ascii_ok: false,
            ..Checks::all_ok()
        };
        let line = format_line(figures, &ascii, &[], Verdict::WrongFixture);
        assert_eq!(line, "x=1 fixture=WRONG(non_ascii) WRONG-FIXTURE");
        let line = format_line(figures, &Checks::all_ok(), &[], Verdict::NoVerdict);
        assert!(line.contains("reference_band=skipped saving_bar=skipped reason="));
        assert!(line.ends_with(" NO-VERDICT"));
    }
}
