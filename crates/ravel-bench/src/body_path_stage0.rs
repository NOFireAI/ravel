//! Stage 0 of epic #5699 (issue #5722): what it costs to read a field inside
//! a JSON log body with a regular expression, against reading the same field
//! from a typed attribute column.
//!
//! This module builds one set of records in two layouts, runs four statements
//! on each, and turns the figures into a verdict against the bands
//! pre-registered on issue #5699. The timing loops live in
//! `src/bin/body_path_stage0.rs`; the fixture, the statements, the report text
//! and the verdict live here so tests cover them without timing anything.
//!
//! # Layouts
//!
//! Both hold the same records with the same body text: canonical JSON of a map
//! with twelve keys, keys sorted by bytes and no spaces, as `ravel-otlp`
//! stores a map body. Layout A also carries `user.id` (string), `status`
//! (integer) and `ok` (boolean) as record attributes, so FIELD_DIR names a
//! typed column for each. Layout B carries no attributes.
//!
//! # Reader entry points
//!
//! Every statement opens the object with [`RlogReader::new`] outside the timed
//! region, then runs [`RlogReader::scan_blocks`] and drains
//! `BlockScan::next_block_columnar`:
//!
//! - statements 1 to 3 on A: [`Predicate::Equals`] on [`FieldSel::Attr`] as
//!   the scan's content predicate, with only that attribute selected;
//! - statements 1 to 3 on B: [`Predicate::BodyMatch`] holding a
//!   [`BodyMatch::regex`], the arm the SQL path pushes for `body ~ 'pattern'`,
//!   with the body selected;
//! - statement 4 on A: no predicate, the `status` column selected, its cells
//!   read through `ColumnarBlockView::i64_cursor` and counted per value;
//! - statement 4 on B: no predicate, the body selected, and one
//!   [`BodyMatch::matches_cell`] per known status value until one matches: a
//!   `CASE` over `body ~ 'pattern'` arms in one scan. The arms are tried in
//!   the order of [`STATUS_VALUES`], most frequent first.
//!
//! The SQL path pushes an equality on a declared attribute column as a block
//! prune and applies the row test itself after the same column decode, so
//! statements 1 to 3 on A time the reader's own row test in its place.
//!
//! Statement 1 on A differs from the SQL path in one more way. `Equals` on a
//! string attribute passed as the content predicate turns on bloom pruning,
//! so the reader decodes only the blocks the bloom filter keeps. The SQL
//! path sends a declared string equality through the prune channel, which
//! feeds POSTINGS and does not read the bloom filter, and this fixture has
//! no POSTINGS. Through SQL every block of layout A would be decoded, so
//! statement 1's A figure is lower, and its ratio higher, than the SQL path
//! would give on this fixture. The report's `s1_blocks_read_a` shows how
//! many blocks the bench decoded.
//!
//! # Limits
//!
//! The object is in memory: no request and no wire byte is timed. No Arrow
//! batch is built and no SQL is planned. The writer runs with its defaults:
//! bloom filters on every string column, no POSTINGS and no KEY_IDX field.
//! Rows are in one stream and field values are shuffled over the rows, so
//! block statistics prune nothing by locality.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use ravel_logseg::{
    AttrValue, BodyMatch, ColumnSelection, FieldSel, FieldType, LogRecord, ObjectIdentity,
    Predicate, RlogConfig, RlogReader, RlogWriter, stream_attrs_bytes,
};
use ravel_types::logstream::log_stream_id;

use crate::has_word_stage0::Rng;

/// Distinct `user.id` values.
pub const USER_IDS: usize = 10_000;
/// The `status` values, most frequent first.
pub const STATUS_VALUES: [i64; 5] = [200, 404, 201, 500, 503];
/// Percent of rows holding each of [`STATUS_VALUES`].
const STATUS_PERCENT: [usize; 5] = [70, 10, 10, 5, 5];
/// Percent of rows whose `ok` is true.
const OK_PERCENT: usize = 90;
/// The `user.id` statement 1 looks for: a prefix of `user-420` to `user-429`
/// and of `user-4200` to `user-4299`.
pub const TARGET_USER: &str = "user-42";
/// The `status` statement 2 looks for.
pub const TARGET_STATUS: i64 = 500;
/// The `spread_max` above which a run is no result; `has_word_stage0`'s
/// `--max-spread` default.
pub const MAX_SPREAD: f64 = 1.25;

/// The attribute names of layout A.
pub const ATTR_USER_ID: &str = "user.id";
pub const ATTR_STATUS: &str = "status";
pub const ATTR_OK: &str = "ok";

/// Which layout an object holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Layout {
    /// The body and the three typed attribute columns.
    A,
    /// The body only.
    B,
}

/// One generated record: its body and the three fields as the generator chose
/// them, not as read back from the text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    pub body: String,
    pub user_id: String,
    pub status: i64,
    pub ok: bool,
}

/// The rows a statement must match, and per `status` value for statement 4.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Answer {
    pub matched: u64,
    pub groups: BTreeMap<i64, u64>,
}

fn pick<'a>(rng: &mut Rng, from: &[&'a str]) -> &'a str {
    from[rng.below(from.len())]
}

fn body_text(rng: &mut Rng, user_id: &str, status: i64, ok: bool) -> String {
    let bytes = 100 + rng.below(90_000);
    let duration = 1 + rng.below(3_000);
    let host = 1 + rng.below(64);
    let method = pick(rng, &["GET", "POST", "PUT", "DELETE"]);
    let msg = pick(
        rng,
        &[
            "request finished after upstream reply",
            "request served from the edge cache",
            "request retried once and completed",
            "client closed the connection early",
        ],
    );
    let path = pick(rng, &["orders", "carts", "invoices", "sessions"]);
    let item = rng.below(100_000);
    let region = pick(rng, &["eu-west-1", "us-east-1", "ap-south-1"]);
    let request = (u128::from(rng.next()) << 64) | u128::from(rng.next());
    let upstream = STATUS_VALUES[rng.below(STATUS_VALUES.len())];
    let plan = pick(rng, &["free", "pro", "team"]);
    format!(
        "{{\"bytes\":{bytes},\"duration_ms\":{duration},\
\"host\":\"api-{host}.prod.internal\",\"method\":\"{method}\",\"msg\":\"{msg}\",\"ok\":{ok},\
\"path\":\"/api/v1/{path}/{item}\",\"region\":\"{region}\",\"request_id\":\"{request:032x}\",\
\"status\":{status},\"upstream_status\":{upstream},\
\"user\":{{\"id\":\"{user_id}\",\"plan\":\"{plan}\"}}}}"
    )
}

/// `rows` records from `seed`. The same arguments give the same records. Every
/// `user.id` occurs `rows / USER_IDS` times or once more, in shuffled order, so
/// `rows` must be at least [`USER_IDS`].
pub fn build_rows(rows: usize, seed: u64) -> Result<Vec<Row>, String> {
    if rows < USER_IDS {
        return Err(format!(
            "--rows {rows} is below {USER_IDS}, the distinct user.id values"
        ));
    }
    let mut rng = Rng(seed);
    let mut users: Vec<usize> = (0..rows).map(|i| i % USER_IDS).collect();
    for i in (1..users.len()).rev() {
        users.swap(i, rng.below(i + 1));
    }
    Ok(users
        .into_iter()
        .map(|u| {
            let user_id = format!("user-{u}");
            let mut draw = rng.below(100);
            let mut status = STATUS_VALUES[0];
            for (value, percent) in STATUS_VALUES.into_iter().zip(STATUS_PERCENT) {
                if draw < percent {
                    status = value;
                    break;
                }
                draw -= percent;
            }
            let ok = rng.below(100) < OK_PERCENT;
            Row {
                body: body_text(&mut rng, &user_id, status, ok),
                user_id,
                status,
                ok,
            }
        })
        .collect())
}

/// One of the four statements.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Statement {
    /// `user.id` equals [`TARGET_USER`].
    UserId,
    /// `status` equals [`TARGET_STATUS`].
    Status,
    /// `ok` is true.
    Ok,
    /// Rows per `status` value.
    CountByStatus,
}

/// The statements in the order the report numbers them, from 1.
pub const STATEMENTS: [Statement; 4] = [
    Statement::UserId,
    Statement::Status,
    Statement::Ok,
    Statement::CountByStatus,
];

impl Statement {
    pub fn name(self) -> &'static str {
        match self {
            Statement::UserId => "user_id_eq",
            Statement::Status => "status_eq",
            Statement::Ok => "ok_true",
            Statement::CountByStatus => "count_by_status",
        }
    }

    /// The answer from the generator's own fields.
    pub fn expected(self, rows: &[Row]) -> Answer {
        let count = |f: &dyn Fn(&Row) -> bool| Answer {
            matched: rows.iter().filter(|r| f(r)).count() as u64,
            groups: BTreeMap::new(),
        };
        match self {
            Statement::UserId => count(&|r| r.user_id == TARGET_USER),
            Statement::Status => count(&|r| r.status == TARGET_STATUS),
            Statement::Ok => count(&|r| r.ok),
            Statement::CountByStatus => {
                let mut groups = BTreeMap::new();
                for r in rows {
                    *groups.entry(r.status).or_insert(0) += 1;
                }
                Answer {
                    matched: rows.len() as u64,
                    groups,
                }
            }
        }
    }
}

/// The pattern for `user.id` equal to `id`. The closing quote keeps `user-42`
/// from matching `user-420`. `id` must hold no regex metacharacter.
pub fn user_id_pattern(id: &str) -> String {
    format!(r#""user":\{{"id":"{id}""#)
}

/// The pattern for `status` equal to `value`. The opening quote keeps
/// `upstream_status` out and the closing class keeps longer numbers out.
pub fn status_pattern(value: i64) -> String {
    format!(r#""status":{value}[,}}]"#)
}

/// The pattern for `ok` being true.
pub const OK_PATTERN: &str = r#""ok":true"#;

/// The RLOG object holding `rows` in `layout`.
pub fn build_object(rows: &[Row], layout: Layout) -> Result<Vec<u8>, String> {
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
    let mut w = RlogWriter::new(RlogConfig::default(), identity);
    for (i, r) in rows.iter().enumerate() {
        let attrs = match layout {
            Layout::A => vec![
                (ATTR_OK.to_string(), AttrValue::Bool(r.ok)),
                (ATTR_STATUS.to_string(), AttrValue::I64(r.status)),
                (ATTR_USER_ID.to_string(), AttrValue::Str(r.user_id.clone())),
            ],
            Layout::B => Vec::new(),
        };
        w.push(LogRecord {
            stream_id,
            stream_attrs: stream_attrs.clone(),
            ts_ns: i as i64,
            observed_ts_ns: i as i64,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: r.body.clone(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs,
        })
        .map_err(|e| format!("push: {e}"))?;
    }
    w.finish().map_err(|e| format!("finish: {e}"))
}

/// Opens `object` with the config [`build_object`] wrote it with.
pub fn open(object: &[u8]) -> Result<RlogReader<'_>, String> {
    RlogReader::new(object, &RlogConfig::default()).map_err(|e| format!("open: {e}"))
}

/// The name and type of each FIELD_DIR column that holds a value.
pub fn attribute_columns(reader: &RlogReader<'_>) -> Vec<(String, FieldType)> {
    reader
        .directories()
        .field_dir()
        .entries()
        .iter()
        .filter(|e| e.present_blocks > 0)
        .map(|e| (e.name.clone(), e.ty))
        .collect()
}

/// What one pass of a statement over an object returned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pass {
    pub answer: Answer,
    /// `ScanStats::blocks_scanned`: blocks the scan decoded.
    pub blocks_read: u32,
    /// `ScanStats::blocks_total`.
    pub blocks_total: u32,
}

enum Count {
    /// The rows the predicate kept.
    Rows,
    /// Rows per value of the `status` column.
    StatusColumn,
    /// Rows per value whose pattern is the first to match the body.
    StatusBody(Vec<(i64, BodyMatch)>),
}

/// A statement prepared for one layout, with its patterns compiled.
pub struct Plan {
    pred: Predicate,
    columns: ColumnSelection,
    count: Count,
}

fn regex(pattern: &str) -> Result<BodyMatch, String> {
    BodyMatch::regex(pattern, None, false).map_err(|e| format!("pattern {pattern}: {e}"))
}

impl Plan {
    pub fn new(statement: Statement, layout: Layout) -> Result<Self, String> {
        let attr = |name: &str, value: AttrValue| Plan {
            pred: Predicate::Equals {
                field: FieldSel::Attr(name.to_string()),
                value,
            },
            columns: ColumnSelection::fixed_only().with_attr(name),
            count: Count::Rows,
        };
        match (layout, statement) {
            (Layout::A, Statement::UserId) => {
                Ok(attr(ATTR_USER_ID, AttrValue::Str(TARGET_USER.into())))
            }
            (Layout::A, Statement::Status) => Ok(attr(ATTR_STATUS, AttrValue::I64(TARGET_STATUS))),
            (Layout::A, Statement::Ok) => Ok(attr(ATTR_OK, AttrValue::Bool(true))),
            (Layout::A, Statement::CountByStatus) => Ok(Plan {
                pred: Predicate::And(Vec::new()),
                columns: ColumnSelection::fixed_only().with_attr(ATTR_STATUS),
                count: Count::StatusColumn,
            }),
            (Layout::B, Statement::UserId) => Self::body(&user_id_pattern(TARGET_USER)),
            (Layout::B, Statement::Status) => Self::body(&status_pattern(TARGET_STATUS)),
            (Layout::B, Statement::Ok) => Self::body(OK_PATTERN),
            (Layout::B, Statement::CountByStatus) => {
                let arms = STATUS_VALUES
                    .into_iter()
                    .map(|v| Ok((v, regex(&status_pattern(v))?)))
                    .collect::<Result<_, String>>()?;
                Ok(Plan {
                    pred: Predicate::And(Vec::new()),
                    columns: ColumnSelection::fixed_only().with_body(),
                    count: Count::StatusBody(arms),
                })
            }
        }
    }

    /// The scan counting the rows whose body `pattern` matches.
    pub fn body(pattern: &str) -> Result<Self, String> {
        Ok(Plan {
            pred: Predicate::BodyMatch(regex(pattern)?),
            columns: ColumnSelection::fixed_only().with_body(),
            count: Count::Rows,
        })
    }

    /// One full pass over `object`, which `reader` has open.
    pub fn run(&self, reader: &RlogReader<'_>, object: &[u8]) -> Result<Pass, String> {
        let mut scan = reader
            .scan_blocks(&self.pred, &[], &self.columns)
            .map_err(|e| format!("scan_blocks: {e}"))?;
        let mut answer = Answer::default();
        // One slot per value seen, so the row loop does no map lookup.
        let mut groups: Vec<(i64, u64)> = Vec::new();
        let mut add = |value: i64| match groups.iter_mut().find(|(v, _)| *v == value) {
            Some((_, n)) => *n += 1,
            None => groups.push((value, 1)),
        };
        while let Some(view) = scan
            .next_block_columnar(object)
            .map_err(|e| format!("next_block_columnar: {e}"))?
        {
            let rows = view.surviving_count();
            match &self.count {
                Count::Rows => answer.matched += rows as u64,
                Count::StatusColumn => {
                    let col = view
                        .resolve_attr(ATTR_STATUS, FieldType::I64)
                        .ok_or("no status column")?;
                    let cells = view.i64_cursor(col.column_id);
                    for value in (0..rows).filter_map(|i| cells.at(i)) {
                        answer.matched += 1;
                        add(value);
                    }
                }
                Count::StatusBody(arms) => {
                    let cells = view.body_cursor();
                    for i in 0..rows {
                        let cell = cells.at(i).unwrap_or_default();
                        for (value, m) in arms {
                            if m.matches_cell(cell).map_err(|e| format!("match: {e}"))? {
                                answer.matched += 1;
                                add(*value);
                                break;
                            }
                        }
                    }
                }
            }
        }
        answer.groups = groups.into_iter().collect();
        let stats = scan.stats();
        Ok(Pass {
            answer,
            blocks_read: stats.blocks_scanned,
            blocks_total: stats.blocks_total,
        })
    }
}

/// Parses each body into a `serde_json::Value`, reads the string at `user`
/// then `id`, and counts the bodies where it is [`TARGET_USER`].
pub fn parse_pass(rows: &[Row]) -> Result<u64, String> {
    let mut n = 0;
    for r in rows {
        let v: serde_json::Value =
            serde_json::from_str(&r.body).map_err(|e| format!("body is not JSON: {e}"))?;
        let id = v.get("user").and_then(|u| u.get("id"));
        n += u64::from(id.and_then(|id| id.as_str()) == Some(TARGET_USER));
    }
    Ok(n)
}

/// The mean body length in bytes; `None` for no rows.
pub fn mean_body_bytes(rows: &[Row]) -> Option<f64> {
    (!rows.is_empty())
        .then(|| rows.iter().map(|r| r.body.len()).sum::<usize>() as f64 / rows.len() as f64)
}

/// The figures of one statement. Times are the median over the repetitions, in
/// nanoseconds per row of the object, not per matching row.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct StatementFigures {
    /// The generator's count.
    pub rows_expected: Option<u64>,
    pub rows_a: Option<u64>,
    pub rows_b: Option<u64>,
    pub blocks_a: Option<u32>,
    pub blocks_b: Option<u32>,
    pub a_ns: Option<f64>,
    pub b_ns: Option<f64>,
}

impl StatementFigures {
    /// B time over A time.
    pub fn ratio(&self) -> Option<f64> {
        Some(self.b_ns? / self.a_ns?).filter(|r| r.is_finite())
    }
}

/// Every figure of a run. `None` is a figure that was not measured.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Figures {
    pub statements: [StatementFigures; 4],
    pub parse_ns: Option<f64>,
    pub bytes_a: Option<u64>,
    pub bytes_b: Option<u64>,
    pub blocks_total: Option<u32>,
    pub mean_body_bytes: Option<f64>,
    /// The largest max over min of any timed loop's repetitions.
    pub spread_max: Option<f64>,
}

impl Figures {
    /// Object bytes of A over B.
    pub fn size_ratio(&self) -> Option<f64> {
        Some(self.bytes_a? as f64 / self.bytes_b? as f64).filter(|r| r.is_finite())
    }
}

/// Where a figure lies against its pre-registered band.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Band {
    InBand,
    /// Outside the prediction and in no stop or miss band.
    OutsideExpected,
    /// A statement ratio under 2.
    BelowStop,
    Miss,
    NotMeasured,
}

impl Band {
    pub fn name(self) -> &'static str {
        match self {
            Band::InBand => "IN-BAND",
            Band::OutsideExpected => "OUTSIDE-EXPECTED",
            Band::BelowStop => "BELOW-STOP",
            Band::Miss => "MISS",
            Band::NotMeasured => "NOT-MEASURED",
        }
    }
}

/// A ratio under this is BELOW-STOP.
pub const STOP_RATIO: f64 = 2.0;
/// The expected B over A time per statement, inclusive.
pub const RATIO_BANDS: [(f64, f64); 4] = [
    (20.0, f64::INFINITY),
    (5.0, 50.0),
    (5.0, 50.0),
    (10.0, f64::INFINITY),
];
/// The expected cost of a parse plus one path read, in ns per row, inclusive.
pub const PARSE_BAND: (f64, f64) = (300.0, 1_500.0);
/// A parse above this is a MISS.
pub const PARSE_MISS: f64 = 5_000.0;
/// The expected object bytes of A over B, inclusive.
pub const SIZE_BAND: (f64, f64) = (1.02, 1.15);
/// A size ratio above this is a MISS.
pub const SIZE_MISS: f64 = 1.30;

fn within(v: f64, band: (f64, f64)) -> Band {
    if (band.0..=band.1).contains(&v) {
        Band::InBand
    } else {
        Band::OutsideExpected
    }
}

/// The band of statement `index` (from 0) at B over A time `ratio`.
pub fn ratio_band(index: usize, ratio: Option<f64>) -> Band {
    match (ratio, RATIO_BANDS.get(index)) {
        (Some(r), Some(_)) if r < STOP_RATIO => Band::BelowStop,
        (Some(r), Some(&band)) => within(r, band),
        _ => Band::NotMeasured,
    }
}

fn capped(v: Option<f64>, band: (f64, f64), miss: f64) -> Band {
    match v {
        None => Band::NotMeasured,
        Some(v) if v > miss => Band::Miss,
        Some(v) => within(v, band),
    }
}

pub fn parse_band(ns: Option<f64>) -> Band {
    capped(ns, PARSE_BAND, PARSE_MISS)
}

pub fn size_band(ratio: Option<f64>) -> Band {
    capped(ratio, SIZE_BAND, SIZE_MISS)
}

/// A run's outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// Every figure was measured and none is in a stop or miss band. A figure
    /// may still be OUTSIDE-EXPECTED.
    Pass,
    /// The parse cost or the size ratio is in its miss band.
    Miss,
    /// All four ratios are under [`STOP_RATIO`].
    StopEpic,
    /// A matched count differs from the generator's, or a layout does not hold
    /// the columns it should. Nothing was timed.
    WrongFixture,
    /// One to three ratios are under [`STOP_RATIO`].
    BelowStop,
    /// A figure is missing, repeated or not finite, or the spread is too high.
    NoResult,
}

impl Verdict {
    pub fn name(self) -> &'static str {
        match self {
            Verdict::Pass => "PASS",
            Verdict::Miss => "MISS",
            Verdict::StopEpic => "STOP-EPIC",
            Verdict::WrongFixture => "WRONG-FIXTURE",
            Verdict::BelowStop => "BELOW-STOP",
            Verdict::NoResult => "NO-RESULT",
        }
    }

    /// The binary's exit code; 2 is a debug build or a bad flag.
    pub fn exit_code(self) -> i32 {
        match self {
            Verdict::Pass => 0,
            Verdict::Miss => 1,
            Verdict::StopEpic => 3,
            Verdict::WrongFixture => 4,
            Verdict::BelowStop => 5,
            Verdict::NoResult => 6,
        }
    }
}

/// The verdict, the first that applies of WRONG-FIXTURE, NO-RESULT, STOP-EPIC,
/// MISS, BELOW-STOP and PASS. `figures_once` is [`figures_present_once`] of
/// the printed figures.
pub fn verdict(f: &Figures, fixture_ok: bool, figures_once: bool) -> Verdict {
    if !fixture_ok {
        return Verdict::WrongFixture;
    }
    let ratios: Vec<f64> = f.statements.iter().filter_map(|s| s.ratio()).collect();
    let spread_ok = f.spread_max.is_some_and(|s| s <= MAX_SPREAD);
    let (parse, size) = (parse_band(f.parse_ns), size_band(f.size_ratio()));
    if !figures_once
        || !spread_ok
        || ratios.len() != f.statements.len()
        || parse == Band::NotMeasured
        || size == Band::NotMeasured
    {
        return Verdict::NoResult;
    }
    let below = ratios.iter().filter(|r| **r < STOP_RATIO).count();
    if below == ratios.len() {
        Verdict::StopEpic
    } else if parse == Band::Miss || size == Band::Miss {
        Verdict::Miss
    } else if below > 0 {
        Verdict::BelowStop
    } else {
        Verdict::Pass
    }
}

const STATEMENT_KEYS: [&str; 8] = [
    "rows_expected",
    "rows_a",
    "rows_b",
    "blocks_read_a",
    "blocks_read_b",
    "a_ns_per_row",
    "b_ns_per_row",
    "b_over_a",
];

const RUN_KEYS: [&str; 7] = [
    "mean_body_bytes",
    "blocks_total",
    "parse_ns_per_row",
    "object_bytes_a",
    "object_bytes_b",
    "bytes_a_over_b",
    "spread_max",
];

/// The key of every figure a report must hold exactly once. A statement's keys
/// carry its number: `s1_a_ns_per_row`.
pub fn figure_keys() -> Vec<String> {
    (1..=STATEMENTS.len())
        .flat_map(|n| STATEMENT_KEYS.iter().map(move |k| format!("s{n}_{k}")))
        .chain(RUN_KEYS.iter().map(|k| k.to_string()))
        .collect()
}

fn int<T: Into<u64>>(v: Option<T>) -> String {
    v.map_or_else(|| "none".to_string(), |x| x.into().to_string())
}

fn float(v: Option<f64>) -> String {
    v.map_or_else(|| "none".to_string(), |x| format!("{x:.3}"))
}

/// The figures of a run, one line per statement and one each for the fixture,
/// the parse cost, the object bytes and the spread. No verdict.
pub fn format_figures(f: &Figures) -> String {
    let mut out = format!(
        "fixture mean_body_bytes={} blocks_total={}\n",
        float(f.mean_body_bytes),
        int(f.blocks_total)
    );
    for (i, (statement, s)) in STATEMENTS.iter().zip(&f.statements).enumerate() {
        let values = [
            int(s.rows_expected),
            int(s.rows_a),
            int(s.rows_b),
            int(s.blocks_a),
            int(s.blocks_b),
            float(s.a_ns),
            float(s.b_ns),
            float(s.ratio()),
        ];
        let _ = write!(out, "statement={} name={}", i + 1, statement.name());
        for (key, value) in STATEMENT_KEYS.iter().zip(values) {
            let _ = write!(out, " s{}_{key}={value}", i + 1);
        }
        let _ = writeln!(out, " {}", ratio_band(i, s.ratio()).name());
    }
    let _ = writeln!(
        out,
        "json_parse parse_ns_per_row={} {}",
        float(f.parse_ns),
        parse_band(f.parse_ns).name()
    );
    let _ = writeln!(
        out,
        "object_bytes object_bytes_a={} object_bytes_b={} bytes_a_over_b={} {}",
        int(f.bytes_a),
        int(f.bytes_b),
        float(f.size_ratio()),
        size_band(f.size_ratio()).name()
    );
    let _ = writeln!(
        out,
        "spread spread_max={} max_spread={MAX_SPREAD}",
        float(f.spread_max)
    );
    out
}

/// Whether every key of [`figure_keys`] appears exactly once in `text`, with a
/// finite value.
pub fn figures_present_once(text: &str) -> bool {
    figure_keys().iter().all(|key| {
        let mut values = text
            .split_ascii_whitespace()
            .filter_map(|token| token.split_once('='))
            .filter(|(k, _)| k == key)
            .map(|(_, v)| v);
        let (Some(value), None) = (values.next(), values.next()) else {
            return false;
        };
        value.parse::<f64>().is_ok_and(f64::is_finite)
    })
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    const ROWS: usize = 20_000;
    const SEED: u64 = 5722;

    fn rows() -> Vec<Row> {
        build_rows(ROWS, SEED).expect("rows")
    }

    #[test]
    fn matched_rows_equal_generator_counts_on_both_layouts() {
        let rows = rows();
        for layout in [Layout::A, Layout::B] {
            let object = build_object(&rows, layout).expect("object");
            let reader = open(&object).expect("open");
            for statement in STATEMENTS {
                let pass = Plan::new(statement, layout)
                    .expect("plan")
                    .run(&reader, &object)
                    .expect("pass");
                assert_eq!(
                    pass.answer,
                    statement.expected(&rows),
                    "{layout:?} {statement:?}"
                );
                assert_eq!(pass.blocks_total, 3, "20,000 rows in blocks of 8,192");
            }
        }
        // The counts themselves, so both sides cannot drift to zero together.
        assert_eq!(Statement::UserId.expected(&rows).matched, 2);
        let by_status = Statement::CountByStatus.expected(&rows);
        assert_eq!(by_status.groups.len(), STATUS_VALUES.len());
        assert_eq!(by_status.matched, ROWS as u64);
        assert_eq!(
            Statement::Status.expected(&rows).matched,
            by_status.groups[&TARGET_STATUS]
        );
        assert_eq!(parse_pass(&rows).expect("parse"), 2);
    }

    /// The fixture holds rows a careless pattern counts by mistake.
    #[test]
    fn loose_patterns_count_rows_the_generator_did_not() {
        let rows = rows();
        let object = build_object(&rows, Layout::B).expect("object");
        let reader = open(&object).expect("open");
        for (pattern, statement) in [
            (format!("status\":{TARGET_STATUS}"), Statement::Status),
            (TARGET_STATUS.to_string(), Statement::Status),
            (format!("\"id\":\"{TARGET_USER}"), Statement::UserId),
        ] {
            let got = Plan::body(&pattern)
                .expect("plan")
                .run(&reader, &object)
                .expect("pass");
            assert!(
                got.answer.matched > statement.expected(&rows).matched,
                "{pattern} matched {}",
                got.answer.matched
            );
        }
    }

    #[test]
    fn layout_a_has_the_three_typed_columns_and_layout_b_none() {
        let rows = rows();
        let a = build_object(&rows, Layout::A).expect("object");
        assert_eq!(
            attribute_columns(&open(&a).expect("open")),
            [
                (ATTR_OK.to_string(), FieldType::Bool),
                (ATTR_STATUS.to_string(), FieldType::I64),
                (ATTR_USER_ID.to_string(), FieldType::Str),
            ]
        );
        let b = build_object(&rows, Layout::B).expect("object");
        let reader = open(&b).expect("open");
        assert!(reader.directories().field_dir().is_empty());
    }

    #[test]
    fn rows_are_deterministic_and_shaped_as_configured() {
        let rows = rows();
        assert!(rows == build_rows(ROWS, SEED).expect("rows"), "same seed");
        assert!(
            rows != build_rows(ROWS, SEED + 1).expect("rows"),
            "new seed"
        );
        assert!(build_rows(USER_IDS - 1, SEED).is_err());
        let ids: std::collections::BTreeSet<&str> =
            rows.iter().map(|r| r.user_id.as_str()).collect();
        assert_eq!(ids.len(), USER_IDS);
        let mean = mean_body_bytes(&rows).expect("mean");
        assert!((270.0..=330.0).contains(&mean), "mean body bytes {mean}");
        for r in &rows {
            let v: serde_json::Value = serde_json::from_str(&r.body).expect("json");
            assert_eq!(v.as_object().expect("map").len(), 12);
            assert_eq!(v["user"]["id"], r.user_id.as_str());
            assert_eq!(v["status"], r.status);
            assert_eq!(v["ok"], r.ok);
        }
    }

    /// The body text is what OTLP ingest stores for the same map, whatever
    /// order the sender gives the keys in.
    #[test]
    fn bodies_are_the_canonical_text_ingest_stores() {
        use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
        use opentelemetry_proto::tonic::common::v1::any_value::Value as V;
        use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, KeyValueList};
        use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};

        fn any(v: &serde_json::Value) -> AnyValue {
            let value = match v {
                serde_json::Value::Bool(b) => V::BoolValue(*b),
                serde_json::Value::Number(n) => V::IntValue(n.as_i64().expect("i64")),
                serde_json::Value::String(s) => V::StringValue(s.clone()),
                serde_json::Value::Object(m) => {
                    let mut keys: Vec<&String> = m.keys().collect();
                    keys.sort_by(|a, b| b.cmp(a));
                    V::KvlistValue(KeyValueList {
                        values: keys
                            .into_iter()
                            .map(|k| KeyValue {
                                key: k.clone(),
                                value: Some(any(&m[k])),
                                ..Default::default()
                            })
                            .collect(),
                    })
                }
                other => panic!("unexpected {other}"),
            };
            AnyValue { value: Some(value) }
        }

        let rows = rows();
        let log_records = rows[..100]
            .iter()
            .map(|r| LogRecord {
                time_unix_nano: 1_000,
                body: Some(any(&serde_json::from_str(&r.body).expect("json"))),
                ..Default::default()
            })
            .collect();
        let out = ravel_otlp::logs_normalize::normalize_logs(
            ExportLogsServiceRequest {
                resource_logs: vec![ResourceLogs {
                    scope_logs: vec![ScopeLogs {
                        log_records,
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
            },
            &ravel_otlp::LogIngestLimits::default(),
            &ravel_ipcrypt::rules::TenantRules::none(),
            1_000,
        );
        let stored: Vec<&str> = out.records.iter().map(|r| r.body.as_str()).collect();
        let built: Vec<&str> = rows[..100].iter().map(|r| r.body.as_str()).collect();
        assert_eq!(stored, built);
    }

    /// Figures with every band met, at the four given ratios.
    fn figures(ratios: [f64; 4]) -> Figures {
        Figures {
            statements: ratios.map(|r| StatementFigures {
                rows_expected: Some(1),
                rows_a: Some(1),
                rows_b: Some(1),
                blocks_a: Some(1),
                blocks_b: Some(1),
                a_ns: Some(10.0),
                b_ns: Some(10.0 * r),
            }),
            parse_ns: Some(800.0),
            bytes_a: Some(110),
            bytes_b: Some(100),
            blocks_total: Some(1),
            mean_body_bytes: Some(300.0),
            spread_max: Some(1.1),
        }
    }

    fn judge(f: &Figures) -> Verdict {
        verdict(f, true, figures_present_once(&format_figures(f)))
    }

    #[test]
    fn stop_epic_needs_all_four_ratios_under_two() {
        assert_eq!(judge(&figures([1.9; 4])), Verdict::StopEpic);
        for i in 0..4 {
            let mut ratios = [1.9; 4];
            ratios[i] = 2.0;
            assert_eq!(judge(&figures(ratios)), Verdict::BelowStop, "{ratios:?}");
        }
        assert_eq!(judge(&figures([30.0; 4])), Verdict::Pass);
    }

    #[test]
    fn a_missing_or_repeated_figure_fails() {
        let f = figures([30.0; 4]);
        let text = format_figures(&f);
        assert!(figures_present_once(&text));
        for key in figure_keys() {
            let token = text
                .split_ascii_whitespace()
                .find(|t| t.split_once('=').is_some_and(|(k, _)| k == key))
                .expect("every key is printed");
            let missing = text.replace(token, "");
            assert!(!figures_present_once(&missing), "{key} missing");
            let repeated = format!("{text}{token}\n");
            assert!(!figures_present_once(&repeated), "{key} repeated");
        }
        assert_eq!(verdict(&f, true, false), Verdict::NoResult);
        assert_ne!(Verdict::NoResult.exit_code(), 0);

        let mut unmeasured = f;
        unmeasured.statements[2].blocks_b = None;
        assert_eq!(judge(&unmeasured), Verdict::NoResult);
    }

    #[test]
    fn bands_follow_the_preregistration() {
        use Band::*;
        for (i, ratio, want) in [
            (0, 1.99, BelowStop),
            (0, 19.9, OutsideExpected),
            (0, 20.0, InBand),
            (1, 2.0, OutsideExpected),
            (1, 5.0, InBand),
            (2, 50.0, InBand),
            (2, 50.1, OutsideExpected),
            (3, 9.9, OutsideExpected),
            (3, 10.0, InBand),
        ] {
            assert_eq!(ratio_band(i, Some(ratio)), want, "statement {i} at {ratio}");
        }
        for (ns, want) in [
            (299.0, OutsideExpected),
            (300.0, InBand),
            (1_500.0, InBand),
            (5_000.0, OutsideExpected),
            (5_001.0, Miss),
        ] {
            assert_eq!(parse_band(Some(ns)), want, "{ns} ns");
        }
        for (ratio, want) in [
            (1.01, OutsideExpected),
            (1.02, InBand),
            (1.15, InBand),
            (1.30, OutsideExpected),
            (1.31, Miss),
        ] {
            assert_eq!(size_band(Some(ratio)), want, "size {ratio}");
        }
    }

    #[test]
    fn misses_spread_and_a_wrong_fixture_fail_the_run() {
        let ok = figures([30.0; 4]);
        let slow_parse = Figures {
            parse_ns: Some(5_001.0),
            ..ok
        };
        assert_eq!(judge(&slow_parse), Verdict::Miss);
        let noisy = Figures {
            spread_max: Some(MAX_SPREAD + 0.01),
            ..ok
        };
        assert_eq!(judge(&noisy), Verdict::NoResult);
        assert_eq!(verdict(&ok, false, true), Verdict::WrongFixture);
        let outside = figures([3.0; 4]);
        assert_eq!(judge(&outside), Verdict::Pass);
        for v in [
            Verdict::Miss,
            Verdict::StopEpic,
            Verdict::WrongFixture,
            Verdict::BelowStop,
            Verdict::NoResult,
        ] {
            assert_ne!(v.exit_code(), 0, "{v:?}");
        }
        assert_eq!(Verdict::Pass.exit_code(), 0);
    }
}
