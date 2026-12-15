//! Stage 0 of issue #5198: what share of a `has_word` scan is the word kernel.
//!
//! This module builds RLOG objects whose bodies fall in three classes (hit,
//! byte-only, absent), runs the block scan with and without a `HasWord`
//! predicate, and turns the three per-row figures (decode, scan, reference)
//! into a verdict. The timing loops live in `src/bin/has_word_stage0.rs`; the
//! fixture, the scan passes and the verdict live here so tests cover them
//! without timing anything.

use std::fmt::Write as _;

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
    /// Rows holding a byte at or above 0x80.
    pub non_ascii_rows: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Class {
    Hit,
    Byte,
    Absent,
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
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
            return Err(format!("absent share {} outside 0..=1", self.absent_share));
        }
        if !(self.hit_share.is_finite() && (0.0..=1.0).contains(&self.hit_share)) {
            return Err(format!("hit share {} outside 0..=1", self.hit_share));
        }
        let absent = (self.absent_share * self.rows as f64).floor() as usize;
        let hit = (self.hit_share * self.rows as f64).floor() as usize;
        let byte = self
            .rows
            .checked_sub(absent + hit)
            .ok_or_else(|| "absent share plus hit share exceeds 1".to_string())?;
        Ok((hit, byte, absent))
    }

    fn validate(&self) -> Result<(), String> {
        if self.rows == 0 {
            return Err("rows must be positive".into());
        }
        if self.body_bytes < 8 {
            return Err("body bytes must be at least 8".into());
        }
        let first = self.word.chars().next();
        let last = self.word.chars().next_back();
        if tokens(&self.word).is_empty()
            || !first.is_some_and(|c| c.is_ascii_alphanumeric())
            || !last.is_some_and(|c| c.is_ascii_alphanumeric())
        {
            return Err(format!(
                "word {:?} must start and end with an ASCII letter or digit",
                self.word
            ));
        }
        self.class_counts().map(|_| ())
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
                "word {:?} leaves {} usable filler words, need 8",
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

fn body(rng: &mut Rng, cfg: &Config, filler: &[&str], class: Class) -> String {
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
        Class::Absent => {}
        Class::Hit => words[at] = mixed_case(rng, &cfg.word),
        Class::Byte => {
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
fn class_sequence(rng: &mut Rng, hit: usize, byte: usize, absent: usize) -> Vec<Class> {
    let mut seq = Vec::with_capacity(hit + byte + absent);
    seq.extend(std::iter::repeat_n(Class::Hit, hit));
    seq.extend(std::iter::repeat_n(Class::Byte, byte));
    seq.extend(std::iter::repeat_n(Class::Absent, absent));
    for i in (1..seq.len()).rev() {
        seq.swap(i, rng.below(i + 1));
    }
    seq
}

/// The bodies of a fixture, one per row, and its exact counts. The same
/// config always gives the same bodies.
pub fn build_bodies(cfg: &Config) -> Result<(Vec<String>, Fixture), String> {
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
            let mut pool = |c: Class, n: usize| -> Vec<String> {
                (0..size(n))
                    .map(|_| body(&mut rng, cfg, &filler, c))
                    .collect()
            };
            let hit_pool = pool(Class::Hit, hit);
            let byte_pool = pool(Class::Byte, byte);
            let absent_pool = pool(Class::Absent, absent);
            seq.iter()
                .map(|&c| {
                    let p = match c {
                        Class::Hit => &hit_pool,
                        Class::Byte => &byte_pool,
                        Class::Absent => &absent_pool,
                    };
                    p[rng.below(p.len())].clone()
                })
                .collect()
        }
    };
    let non_ascii_rows = bodies.iter().filter(|b| !b.is_ascii()).count();
    Ok((
        bodies,
        Fixture {
            rows: cfg.rows,
            hit_rows: hit,
            byte_rows: byte,
            non_ascii_rows,
        },
    ))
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

/// The three per-row figures of one case, in nanoseconds. `None` is a figure
/// that was not measured.
#[derive(Clone, Copy, Debug, Default)]
pub struct Figures {
    pub decode_ns: Option<f64>,
    pub scan_ns: Option<f64>,
    pub reference_ns: Option<f64>,
}

/// A case's outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Pass,
    Miss,
    Close,
}

impl Verdict {
    pub fn name(self) -> &'static str {
        match self {
            Verdict::Pass => "PASS",
            Verdict::Miss => "MISS",
            Verdict::Close => "CLOSE",
        }
    }

    /// Exit code of a run holding only this verdict.
    pub fn exit_code(self) -> i32 {
        match self {
            Verdict::Pass => 0,
            Verdict::Miss => 1,
            Verdict::Close => 3,
        }
    }
}

/// `(scan - decode) / scan`, when both figures are present and finite.
pub fn tokenize_share(f: &Figures) -> Option<f64> {
    let (d, s) = (f.decode_ns?, f.scan_ns?);
    let share = (s - d) / s;
    (d.is_finite() && s.is_finite() && share.is_finite()).then_some(share)
}

/// The verdict of one case. `fixture_ok` is false when a fixture count or the
/// scan's row counts differ from what was configured.
///
/// MISS: a figure is missing, not finite or not positive, the fixture is
/// wrong, scan is not above decode, the share is above `max_share`, or the
/// reference figure is outside half to twice of `scan - decode`. CLOSE: the
/// share is below `min_share`. Otherwise PASS.
pub fn verdict(f: &Figures, fixture_ok: bool, min_share: f64, max_share: f64) -> Verdict {
    let good = |v: Option<f64>| v.filter(|x| x.is_finite() && *x > 0.0);
    let (Some(_), Some(scan), Some(reference)) =
        (good(f.decode_ns), good(f.scan_ns), good(f.reference_ns))
    else {
        return Verdict::Miss;
    };
    let Some(share) = tokenize_share(f) else {
        return Verdict::Miss;
    };
    let Some(decode) = f.decode_ns else {
        return Verdict::Miss;
    };
    let kernel = scan - decode;
    if !fixture_ok || share <= 0.0 || share > max_share {
        return Verdict::Miss;
    }
    if reference < kernel / REFERENCE_BAND || reference > kernel * REFERENCE_BAND {
        return Verdict::Miss;
    }
    if share < min_share {
        return Verdict::Close;
    }
    Verdict::Pass
}

/// The exit code of a run over several verdicts: 1 when any is a MISS, else 3
/// when any is a CLOSE, else 0. An empty run is 1.
pub fn run_exit_code(verdicts: &[Verdict]) -> i32 {
    if verdicts.is_empty() || verdicts.contains(&Verdict::Miss) {
        1
    } else if verdicts.contains(&Verdict::Close) {
        3
    } else {
        0
    }
}

fn figure(v: Option<f64>) -> String {
    v.map_or_else(|| "none".to_string(), |x| format!("{x:.3}"))
}

/// The one output line of a case. Each figure appears once.
pub fn format_line(
    cfg: &Config,
    fx: &Fixture,
    f: &Figures,
    v: Verdict,
    fixture_ok: bool,
) -> String {
    let mut s = String::new();
    let _ = write!(
        s,
        "layout={} absent_share={} body_bytes={} rows={} hit_rows={} byte_rows={} \
decode_ns_per_row={} scan_ns_per_row={} reference_ns_per_row={} tokenize_share={}",
        cfg.layout.name(),
        cfg.absent_share,
        cfg.body_bytes,
        fx.rows,
        fx.hit_rows,
        fx.byte_rows,
        figure(f.decode_ns),
        figure(f.scan_ns),
        figure(f.reference_ns),
        figure(tokenize_share(f)),
    );
    if !fixture_ok {
        s.push_str(" fixture=WRONG");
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
    fn shares_over_one_are_refused() {
        assert!(build_bodies(&cfg(100, 0.8, 0.3, Layout::Plain)).is_err());
        assert!(build_bodies(&cfg(100, f64::NAN, 0.1, Layout::Plain)).is_err());
    }

    fn figs(d: f64, s: f64, r: f64) -> Figures {
        Figures {
            decode_ns: Some(d),
            scan_ns: Some(s),
            reference_ns: Some(r),
        }
    }

    #[test]
    fn verdict_passes_inside_the_band() {
        // share (10 - 5) / 10 = 0.5; kernel 5, reference 5.
        let v = verdict(&figs(5.0, 10.0, 5.0), true, 0.3, 0.95);
        assert_eq!(v, Verdict::Pass);
        assert_eq!(v.exit_code(), 0);
    }

    #[test]
    fn verdict_is_close_below_the_bar() {
        // share (10 - 8) / 10 = 0.2 < 0.3.
        let v = verdict(&figs(8.0, 10.0, 2.0), true, 0.3, 0.95);
        assert_eq!(v, Verdict::Close);
        assert_eq!(v.exit_code(), 3);
        assert_eq!(run_exit_code(&[Verdict::Pass, v]), 3);
        assert_eq!(run_exit_code(&[Verdict::Miss, v]), 1);
    }

    #[test]
    fn verdict_is_miss_when_a_figure_is_absent() {
        for f in [
            Figures {
                decode_ns: None,
                ..figs(5.0, 10.0, 5.0)
            },
            Figures {
                scan_ns: None,
                ..figs(5.0, 10.0, 5.0)
            },
            // Reference 1.0 would sit inside the band of kernel 1.0, so only
            // the missing figure makes this a MISS.
            Figures {
                reference_ns: None,
                ..figs(9.0, 10.0, 1.0)
            },
            figs(5.0, f64::NAN, 5.0),
            figs(f64::INFINITY, 10.0, 5.0),
            figs(5.0, 10.0, 0.0),
            figs(5.0, 10.0, -1.0),
        ] {
            let v = verdict(&f, true, 0.3, 0.95);
            assert_eq!(v, Verdict::Miss, "{f:?}");
            assert_eq!(v.exit_code(), 1);
        }
    }

    #[test]
    fn verdict_is_miss_on_fixture_share_and_reference_disagreement() {
        assert_eq!(
            verdict(&figs(5.0, 10.0, 5.0), false, 0.3, 0.95),
            Verdict::Miss
        );
        // share 0.99 > 0.95.
        assert_eq!(
            verdict(&figs(0.1, 10.0, 9.9), true, 0.3, 0.95),
            Verdict::Miss
        );
        // scan not above decode.
        assert_eq!(
            verdict(&figs(10.0, 10.0, 5.0), true, 0.3, 0.95),
            Verdict::Miss
        );
        // kernel 5: reference 2.4 is below half, 10.1 above twice.
        assert_eq!(
            verdict(&figs(5.0, 10.0, 2.4), true, 0.3, 0.95),
            Verdict::Miss
        );
        assert_eq!(
            verdict(&figs(5.0, 10.0, 10.1), true, 0.3, 0.95),
            Verdict::Miss
        );
        assert_eq!(
            verdict(&figs(5.0, 10.0, 2.5), true, 0.3, 0.95),
            Verdict::Pass
        );
        assert_eq!(
            verdict(&figs(5.0, 10.0, 10.0), true, 0.3, 0.95),
            Verdict::Pass
        );
        // A CLOSE share with a disagreeing reference is a MISS, not a CLOSE.
        assert_eq!(
            verdict(&figs(8.0, 10.0, 9.0), true, 0.3, 0.95),
            Verdict::Miss
        );
    }

    #[test]
    fn line_holds_each_figure_once() {
        let c = cfg(100, 0.8, 0.1, Layout::Plain);
        let fx = Fixture {
            rows: 100,
            hit_rows: 10,
            byte_rows: 10,
            non_ascii_rows: 0,
        };
        let f = figs(5.0, 10.0, 5.0);
        let line = format_line(&c, &fx, &f, Verdict::Pass, true);
        for key in [
            "rows=100 ",
            "hit_rows=10 ",
            "byte_rows=10 ",
            "decode_ns_per_row=5.000 ",
            "scan_ns_per_row=10.000 ",
            "reference_ns_per_row=5.000 ",
            "tokenize_share=0.500 ",
        ] {
            assert_eq!(line.matches(key).count(), 1, "{key} in {line}");
        }
        assert!(line.ends_with(" PASS"));
        assert!(!line.contains('\n'));
    }
}
