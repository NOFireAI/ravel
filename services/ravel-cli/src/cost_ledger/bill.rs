//! The billing export of `cost ledger --bill`: the arguments, and what the
//! ledger takes from the files.
//!
//! A delivery is an AWS Data Export (CUR 2.0, hourly, resource ids included) as
//! CSV, plain or gzip, and holds the whole account. [`Export::read`] keeps the
//! Amazon S3 usage of one bucket in a window of whole hours and counts every row
//! it leaves out. A file it cannot take whole is a [`BillError`]. No count and no
//! cost is a float.

mod decimal;

use std::collections::BTreeMap;
use std::fmt;
use std::io::{BufRead, BufReader, Read};
use std::path::PathBuf;
use std::str::FromStr;
use std::time::{Duration, UNIX_EPOCH};

use anyhow::Context;

pub use decimal::Decimal;
use decimal::DecimalError;

use super::report::Overflow;

const HOUR_NS: i64 = 3_600_000_000_000;

/// The largest delivery file the command reads, after decompression. The help
/// of `--bill` states it.
const MAX_BILL_BYTES: u64 = 256 << 20;

const GZIP_MAGIC: [u8; 2] = [0x1f, 0x8b];

/// The arguments that join a bill.
#[derive(Debug, Clone, Default, clap::Args)]
pub struct BillArgs {
    /// A file of a billing export that holds the bucket: an AWS Data Export
    /// (CUR 2.0, hourly, resource ids included) as CSV, plain or gzip, of at
    /// most 256 MiB after decompression. Repeat it for each file of one
    /// delivery. The report then gives, per request tier, what was billed minus
    /// what the scrapes counted.
    #[arg(
        long,
        value_name = "FILE",
        requires_all = ["bill_bucket", "bill_from", "bill_to", "bill_band_tier1", "bill_band_tier2"]
    )]
    pub bill: Vec<PathBuf>,
    /// The bucket to join, as `line_item_resource_id` spells it. Needs `--bill`.
    #[arg(long, value_name = "NAME", requires = "bill")]
    pub bill_bucket: Option<String>,
    /// The first hour of the bill to join, a whole UTC hour in RFC 3339 form.
    /// Needs `--bill`.
    #[arg(long, value_name = "TIME", requires = "bill", value_parser = parse_hour)]
    pub bill_from: Option<i64>,
    /// The end of the window: the first hour that is not joined, a whole UTC
    /// hour in RFC 3339 form. Needs `--bill`. When both scrapes carry a time,
    /// both must lie in the window.
    #[arg(long, value_name = "TIME", requires = "bill", value_parser = parse_hour)]
    pub bill_to: Option<i64>,
    /// The band of the unexplained residual of tier 1 (PUT, COPY, POST and LIST
    /// requests), in requests: two signed whole numbers, both inclusive. Needs
    /// `--bill`. Outside it the command exits non-zero, after printing the
    /// report.
    #[arg(
        long,
        value_name = "LO..HI",
        requires = "bill",
        allow_hyphen_values = true
    )]
    pub bill_band_tier1: Option<Band>,
    /// The same band for tier 2 (GET and HEAD requests). Needs `--bill`.
    #[arg(
        long,
        value_name = "LO..HI",
        requires = "bill",
        allow_hyphen_values = true
    )]
    pub bill_band_tier2: Option<Band>,
    /// A part of a residual that you can explain: `tier1` or `tier2`, a signed
    /// whole number of requests and a text that says what they are. It is
    /// subtracted from the residual and printed. Repeatable. Needs `--bill`.
    #[arg(long, value_name = "TIER:COUNT:TEXT", requires = "bill")]
    pub bill_contributor: Vec<Contributor>,
}

/// A request tier of the bill.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Tier {
    One,
    Two,
}

impl Tier {
    pub const ALL: [Tier; 2] = [Tier::One, Tier::Two];

    pub fn name(self) -> &'static str {
        match self {
            Tier::One => "tier1",
            Tier::Two => "tier2",
        }
    }

    /// The tier that a usage type bills in. Every region but us-east-1 puts a
    /// prefix before it: `EUC1-Requests-Tier1`.
    fn of_usage_type(usage_type: &str) -> Option<Tier> {
        Tier::ALL.into_iter().find(|tier| {
            let bare = match tier {
                Tier::One => "Requests-Tier1",
                Tier::Two => "Requests-Tier2",
            };
            usage_type
                .strip_suffix(bare)
                .is_some_and(|region| region.is_empty() || region.ends_with('-'))
        })
    }
}

/// Whether a usage type bills tier 1 or tier 2 requests on objects of a storage
/// class that it names: `EUC1-Requests-SIA-Tier1`, `Requests-GIR-Tier2`.
pub fn is_tier_of_a_storage_class(usage_type: &str) -> bool {
    let bare = usage_type
        .strip_suffix("-Tier1")
        .or_else(|| usage_type.strip_suffix("-Tier2"));
    let Some((rest, class)) = bare.and_then(|bare| bare.rsplit_once('-')) else {
        return false;
    };
    !class.is_empty() && (rest == "Requests" || rest.ends_with("-Requests"))
}

/// A band in requests, both ends inclusive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Band {
    pub from: i64,
    pub to: i64,
}

impl Band {
    pub fn holds(self, requests: i64) -> bool {
        (self.from..=self.to).contains(&requests)
    }
}

impl fmt::Display for Band {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}..{}", self.from, self.to)
    }
}

impl FromStr for Band {
    type Err = String;

    fn from_str(text: &str) -> Result<Band, String> {
        let (from, to) = text
            .split_once("..")
            .ok_or("a band is LO..HI, such as -5..20")?;
        let end = |text: &str| {
            text.parse::<i64>()
                .map_err(|_| format!("{text:?} is not a whole number of requests"))
        };
        let band = Band {
            from: end(from)?,
            to: end(to)?,
        };
        if band.from > band.to {
            return Err(format!("{} is above {}", band.from, band.to));
        }
        Ok(band)
    }
}

/// A part of a residual that the caller names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Contributor {
    pub tier: Tier,
    pub requests: i64,
    pub text: String,
}

impl FromStr for Contributor {
    type Err = String;

    fn from_str(argument: &str) -> Result<Contributor, String> {
        let mut parts = argument.splitn(3, ':');
        let (Some(tier), Some(count), Some(text)) = (parts.next(), parts.next(), parts.next())
        else {
            return Err("a contributor is TIER:COUNT:TEXT".to_string());
        };
        let tier = Tier::ALL
            .into_iter()
            .find(|known| known.name() == tier)
            .ok_or_else(|| format!("{tier:?} is neither tier1 nor tier2"))?;
        let requests = count
            .parse()
            .map_err(|_| format!("{count:?} is not a whole number of requests"))?;
        if text.trim().is_empty() {
            return Err("the text is empty".to_string());
        }
        Ok(Contributor {
            tier,
            requests,
            text: text.to_string(),
        })
    }
}

/// A whole UTC hour, in nanoseconds since the Unix epoch.
fn parse_hour(text: &str) -> Result<i64, String> {
    let ns = crate::parse_rfc3339_ns(text)?;
    if ns % HOUR_NS != 0 {
        return Err(format!("{text} is not on a whole UTC hour"));
    }
    Ok(ns)
}

/// `ns` in RFC 3339 form, to the second.
pub fn rfc3339(ns: i64) -> String {
    let since = Duration::from_nanos(ns.unsigned_abs());
    humantime::format_rfc3339_seconds(UNIX_EPOCH + since).to_string()
}

/// The hours of a bill that are joined, in nanoseconds since the Unix epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Window {
    /// Inclusive.
    pub from: i64,
    /// Exclusive.
    pub to: i64,
}

impl Window {
    pub fn new(from: i64, to: i64) -> Result<Window, BillError> {
        if from >= to {
            return Err(BillError::EmptyWindow {
                from: rfc3339(from),
                to: rfc3339(to),
            });
        }
        Ok(Window { from, to })
    }

    fn holds(self, ns: i64) -> bool {
        (self.from..self.to).contains(&ns)
    }

    /// Refuse a window that does not hold both scrapes. `false` when one of
    /// them carries no time, and nothing was checked.
    pub fn check_scrapes(
        self,
        before_ms: Option<i64>,
        after_ms: Option<i64>,
    ) -> Result<bool, BillError> {
        let (Some(before), Some(after)) = (before_ms, after_ms) else {
            return Ok(false);
        };
        for (side, ms) in [("--before", before), ("--after", after)] {
            if !ms.checked_mul(1_000_000).is_some_and(|ns| self.holds(ns)) {
                return Err(BillError::ScrapeOutside {
                    side,
                    ms,
                    from: rfc3339(self.from),
                    to: rfc3339(self.to),
                });
            }
        }
        Ok(true)
    }
}

/// Why a billing export is not joined.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BillError {
    #[error("--bill-from {from} is not before --bill-to {to}, so the window is empty")]
    EmptyWindow { from: String, to: String },
    #[error(
        "{side} was scraped at Unix ms {ms}, outside the window of --bill-from {from} and \
         --bill-to {to}"
    )]
    ScrapeOutside {
        side: &'static str,
        ms: i64,
        from: String,
        to: String,
    },
    #[error(
        "the file is larger than {} MiB after decompression, the most a --bill file may have",
        .limit >> 20
    )]
    TooLarge { limit: u64 },
    #[error("the file has the rows of {first}, which would be counted twice")]
    SameRows { first: String },
    #[error("the export has no column {0}")]
    MissingColumn(&'static str),
    #[error("the export has the column {0} twice")]
    RepeatedColumn(&'static str),
    #[error("line {line}: {column} is {value:?}: {problem}")]
    Value {
        line: u64,
        column: &'static str,
        value: String,
        problem: String,
    },
    #[error(
        "line {line}: a request row from {from} to {to} does not lie in one hour, so the export is \
         not hourly"
    )]
    NotHourly { line: u64, from: String, to: String },
    #[error(
        "no Amazon S3 row of the export has the bucket {0:?} in line_item_resource_id, in any hour"
    )]
    NoSuchBucket(String),
    #[error(
        "the files hold no Amazon S3 request row of tier 1 or 2, of any bucket, so nothing says \
         which hours they cover"
    )]
    NoRequestRow,
    #[error(
        "the earliest Amazon S3 request row of tier 1 or 2 in the files, of any bucket, starts at \
         {earliest} and --bill-from is {from}, so a file of an earlier period may be missing"
    )]
    StartsLate { earliest: String, from: String },
    #[error(
        "the latest Amazon S3 request row of tier 1 or 2 in the files, of any bucket, ends at \
         {latest} and --bill-to is {to}, so the delivery may not hold the window yet"
    )]
    NotDelivered { latest: String, to: String },
}

/// The columns the join reads, found by the names of the header row.
struct Columns {
    line_item_type: usize,
    start: usize,
    end: usize,
    product: usize,
    usage_type: usize,
    operation: usize,
    resource: usize,
    amount: usize,
    cost: usize,
    currency: usize,
    unit: usize,
}

const LINE_ITEM_TYPE: &str = "line_item_line_item_type";
const START: &str = "line_item_usage_start_date";
const END: &str = "line_item_usage_end_date";
const PRODUCT: &str = "line_item_product_code";
const USAGE_TYPE: &str = "line_item_usage_type";
const OPERATION: &str = "line_item_operation";
const RESOURCE: &str = "line_item_resource_id";
const AMOUNT: &str = "line_item_usage_amount";
const COST: &str = "line_item_unblended_cost";
const CURRENCY: &str = "line_item_currency_code";
const UNIT: &str = "pricing_unit";

/// The product code of the rows that the ledger reads.
const AMAZON_S3: &str = "AmazonS3";

impl Columns {
    fn find(header: &csv::StringRecord) -> Result<Columns, BillError> {
        let at = |name: &'static str| {
            let mut found = header
                .iter()
                .enumerate()
                .filter(|(_, column)| *column == name)
                .map(|(at, _)| at);
            let first = found.next().ok_or(BillError::MissingColumn(name))?;
            match found.next() {
                Some(_) => Err(BillError::RepeatedColumn(name)),
                None => Ok(first),
            }
        };
        Ok(Columns {
            line_item_type: at(LINE_ITEM_TYPE)?,
            start: at(START)?,
            end: at(END)?,
            product: at(PRODUCT)?,
            usage_type: at(USAGE_TYPE)?,
            operation: at(OPERATION)?,
            resource: at(RESOURCE)?,
            amount: at(AMOUNT)?,
            cost: at(COST)?,
            currency: at(CURRENCY)?,
            unit: at(UNIT)?,
        })
    }
}

/// One row, with the line it starts on.
struct Row<'a> {
    line: u64,
    record: &'a csv::StringRecord,
}

impl Row<'_> {
    fn text(&self, column: usize) -> &str {
        self.record.get(column).unwrap_or_default()
    }

    fn refused(&self, name: &'static str, column: usize, problem: impl fmt::Display) -> BillError {
        BillError::Value {
            line: self.line,
            column: name,
            value: self.text(column).to_string(),
            problem: problem.to_string(),
        }
    }

    fn time(&self, name: &'static str, column: usize) -> Result<i64, BillError> {
        crate::parse_rfc3339_ns(self.text(column))
            .map_err(|problem| self.refused(name, column, problem))
    }

    /// The start and the end of the usage.
    fn times(&self, columns: &Columns) -> Result<(i64, i64), BillError> {
        Ok((
            self.time(START, columns.start)?,
            self.time(END, columns.end)?,
        ))
    }

    fn number<T>(
        &self,
        name: &'static str,
        column: usize,
        parse: fn(&str) -> Result<T, DecimalError>,
    ) -> Result<T, BillError> {
        parse(self.text(column)).map_err(|problem| self.refused(name, column, problem))
    }
}

/// The billed requests of one operation in one tier.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Requests {
    pub requests: u64,
    pub cost: Decimal,
}

/// Usage in a unit that the ledger does not count.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Usage {
    pub amount: Decimal,
    pub cost: Decimal,
}

/// What names a line of [`Usage`]. The unit is in it so that no sum is of two
/// units.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct UsageKey {
    pub usage_type: String,
    pub operation: String,
    pub unit: String,
}

/// How many rows of the files are where. Every row is in one of the counts.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RowCounts {
    /// Rows of another product than Amazon S3, whatever their resource id. The
    /// other counts are of Amazon S3 rows.
    pub other_products: u64,
    pub kept: u64,
    pub other_buckets: u64,
    /// Rows with an empty resource id, such as an account's credits.
    pub no_bucket: u64,
    pub outside_window: u64,
    /// Rows of the bucket that are not `Usage`, by line item type.
    pub other_types: BTreeMap<String, u64>,
}

impl RowCounts {
    fn all(&self) -> u64 {
        self.other_products
            + self.kept
            + self.other_buckets
            + self.no_bucket
            + self.outside_window
            + self.other_types.values().sum::<u64>()
    }
}

/// The usage of one bucket in one window, from every file of a delivery.
#[derive(Debug, Default)]
pub struct Export {
    /// The files with how many rows each has.
    pub files: Vec<(String, u64)>,
    /// From the earliest start to the latest end of the Amazon S3 request rows
    /// of tier 1 or 2, of any bucket or none. `None` without such a row.
    pub request_hours: Option<Window>,
    pub rows: RowCounts,
    pub requests: BTreeMap<(Tier, String), Requests>,
    pub usage: BTreeMap<UsageKey, Usage>,
}

impl Export {
    /// The export, and its [`Export::request_hours`], which hold both ends of
    /// `window`.
    pub fn read(
        files: &[PathBuf],
        bucket: &str,
        window: Window,
    ) -> anyhow::Result<(Export, Window)> {
        let mut export = Export::default();
        let mut contents = BTreeMap::new();
        for path in files {
            let name = path.display().to_string();
            let refused = || format!("cannot use --bill {name}");
            let bytes = std::fs::File::open(path)
                .map_err(anyhow::Error::from)
                .and_then(|file| read_delivery(file, MAX_BILL_BYTES))
                .with_context(refused)?;
            let rows = export
                .add_file(&bytes, bucket, window)
                .with_context(refused)?;
            if rows > 0
                && let Some(first) = contents.insert(*blake3::hash(&bytes).as_bytes(), name.clone())
            {
                return Err(BillError::SameRows { first }).with_context(refused);
            }
            export.files.push((name, rows));
        }
        let rows = &export.rows;
        if rows.kept == 0 && rows.outside_window == 0 && rows.other_types.is_empty() {
            return Err(BillError::NoSuchBucket(bucket.to_string()).into());
        }
        let hours = export.request_hours.ok_or(BillError::NoRequestRow)?;
        if window.from < hours.from {
            return Err(BillError::StartsLate {
                earliest: rfc3339(hours.from),
                from: rfc3339(window.from),
            }
            .into());
        }
        if hours.to < window.to {
            return Err(BillError::NotDelivered {
                latest: rfc3339(hours.to),
                to: rfc3339(window.to),
            }
            .into());
        }
        Ok((export, hours))
    }

    /// Add the rows of one file, and return how many it has.
    fn add_file(&mut self, bytes: &[u8], bucket: &str, window: Window) -> anyhow::Result<u64> {
        let before = self.rows.all();
        let mut reader = csv::Reader::from_reader(bytes);
        let columns = Columns::find(reader.headers()?)?;
        let mut record = csv::StringRecord::new();
        while reader.read_record(&mut record)? {
            let row = Row {
                line: record.position().map_or(0, csv::Position::line),
                record: &record,
            };
            self.add_row(&row, &columns, bucket, window)?;
        }
        Ok(self.rows.all() - before)
    }

    fn add_row(
        &mut self,
        row: &Row<'_>,
        columns: &Columns,
        bucket: &str,
        window: Window,
    ) -> anyhow::Result<()> {
        if row.text(columns.product) != AMAZON_S3 {
            self.rows.other_products += 1;
            return Ok(());
        }
        let line_item_type = row.text(columns.line_item_type);
        let usage_type = row.text(columns.usage_type);
        let tier = Tier::of_usage_type(usage_type);
        if line_item_type == "Usage" && tier.is_some() {
            let (from, to) = row.times(columns)?;
            let hours = self.request_hours.get_or_insert(Window { from, to });
            hours.from = hours.from.min(from);
            hours.to = hours.to.max(to);
        }
        match row.text(columns.resource) {
            "" => {
                self.rows.no_bucket += 1;
                return Ok(());
            }
            resource if resource != bucket => {
                self.rows.other_buckets += 1;
                return Ok(());
            }
            _ => {}
        }
        if line_item_type != "Usage" {
            let rows = &mut self.rows.other_types;
            *rows.entry(line_item_type.to_string()).or_default() += 1;
            return Ok(());
        }
        let (start, end) = row.times(columns)?;
        let unit = row.text(columns.unit);
        // Before the window is asked: a request row of a whole day would be
        // outside a window that lies in the day, and its requests would be lost.
        if (tier.is_some() || unit == "Requests")
            && (end <= start || end - start.div_euclid(HOUR_NS) * HOUR_NS > HOUR_NS)
        {
            return Err(BillError::NotHourly {
                line: row.line,
                from: rfc3339(start),
                to: rfc3339(end),
            }
            .into());
        }
        if !window.holds(start) {
            self.rows.outside_window += 1;
            return Ok(());
        }
        self.rows.kept += 1;
        if row.text(columns.currency) != "USD" {
            let problem = "the ledger is in USD";
            return Err(row.refused(CURRENCY, columns.currency, problem).into());
        }
        let cost = row.number(COST, columns.cost, Decimal::parse)?;
        let operation = row.text(columns.operation).to_string();
        let Some(tier) = tier else {
            let key = UsageKey {
                usage_type: usage_type.to_string(),
                operation,
                unit: unit.to_string(),
            };
            let amount = row.number(AMOUNT, columns.amount, Decimal::parse)?;
            let sum = self.usage.entry(key).or_default();
            sum.amount = plus(sum.amount, amount, "the sum of a billed amount")?;
            sum.cost = plus(sum.cost, cost, "the sum of a billed cost")?;
            return Ok(());
        };
        if unit != "Requests" {
            let problem = "a request tier is counted in Requests";
            return Err(row.refused(UNIT, columns.unit, problem).into());
        }
        let requests = row.number(AMOUNT, columns.amount, Decimal::parse_count)?;
        let sum = self.requests.entry((tier, operation)).or_default();
        sum.requests = sum
            .requests
            .checked_add(requests)
            .ok_or(Overflow("the sum of the billed requests"))?;
        sum.cost = plus(sum.cost, cost, "the sum of a billed cost")?;
        Ok(())
    }
}

pub fn plus(sum: Decimal, more: Decimal, what: &'static str) -> Result<Decimal, Overflow> {
    sum.plus(more).ok_or(Overflow(what))
}

/// Everything in `file`, decompressed when it starts as gzip does, up to
/// `limit` bytes.
fn read_delivery(file: impl Read, limit: u64) -> anyhow::Result<Vec<u8>> {
    let mut file = BufReader::new(file);
    let gzip = file.fill_buf()?.starts_with(&GZIP_MAGIC);
    let mut bytes = Vec::new();
    // One byte more than the bound, to tell a file at it from one above it.
    if gzip {
        flate2::bufread::MultiGzDecoder::new(file)
            .take(limit + 1)
            .read_to_end(&mut bytes)
            .context("the gzip data is damaged or cut off")?;
    } else {
        file.take(limit + 1).read_to_end(&mut bytes)?;
    }
    if bytes.len() as u64 > limit {
        return Err(BillError::TooLarge { limit }.into());
    }
    Ok(bytes)
}

/// The arguments with every one that `--bill` needs. `None` without `--bill`.
pub struct BillInput<'a> {
    pub files: &'a [PathBuf],
    pub bucket: &'a str,
    pub window: Window,
    /// In the order of [`Tier::ALL`].
    pub bands: [Band; 2],
    pub contributors: &'a [Contributor],
}

impl BillArgs {
    pub fn input(&self) -> anyhow::Result<Option<BillInput<'_>>> {
        if self.bill.is_empty() {
            return Ok(None);
        }
        let (Some(bucket), Some(from), Some(to), Some(tier1), Some(tier2)) = (
            self.bill_bucket.as_deref(),
            self.bill_from,
            self.bill_to,
            self.bill_band_tier1,
            self.bill_band_tier2,
        ) else {
            anyhow::bail!("--bill needs a bucket, a window and a band for each tier");
        };
        Ok(Some(BillInput {
            files: &self.bill,
            bucket,
            window: Window::new(from, to)?,
            bands: [tier1, tier2],
            contributors: &self.bill_contributor,
        }))
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests;
