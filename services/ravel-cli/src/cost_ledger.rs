//! `ravel-cli cost ledger`: what the store requests between two scrapes of
//! `/metrics` cost, by task, with three unit costs (ADR-5559 decision 7).
//!
//! The command reads files only. It refuses an input it cannot take whole: a
//! family it needs that is missing, a series that repeats, a counter that fell,
//! a file above [`MAX_SCRAPE_BYTES`] and a figure that does not fit 64 bits each
//! end it with an error and no report. A count that a store does not make is
//! reported as not counted, and a cost that needs one as not known.
//!
//! With `--bill` it also joins a billing export of the bucket ([`bill`],
//! [`join`]). A tier whose unexplained residual is outside its band ends the
//! command with an error too, but after the report.

mod bill;
mod join;
mod markdown;
mod reading;
mod report;
mod scrape;

use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use anyhow::Context;

pub use bill::BillArgs;
use bill::Export;
use reading::{Reading, ReadingError, Side};
use report::{Bill, BillToJoin, Inputs, Inventory, InventoryInput, ScrapeInput};
use scrape::Scrape;

#[derive(Debug, clap::Subcommand)]
pub enum CostCommand {
    /// Price the store requests between two scrapes of one ravel-server
    /// process, by task and operation, and give dollars per billion rows, per
    /// 1,000 queries and per retained GiB-month. Reads files only: it opens no
    /// store and sends no request. Exits non-zero, with no report, when a
    /// family it needs is missing, a series repeats, a counter is lower in the
    /// second scrape, a figure does not fit 64 bits, or a scrape file is larger
    /// than 64 MiB. The request cost is an upper bound: a request that the
    /// provider did not bill is priced too. With `--bill` the report also joins
    /// a billing export of the bucket. A bill that cannot be joined ends the
    /// command with no report, and an unexplained residual outside its band ends
    /// it with a non-zero exit code after the report.
    Ledger(LedgerArgs),
}

/// Arguments of `cost ledger`.
#[derive(Debug, Clone, clap::Args)]
pub struct LedgerArgs {
    /// The first scrape: the body of `GET /metrics`, saved to a file of at most
    /// 64 MiB.
    #[arg(long, value_name = "FILE")]
    pub before: PathBuf,
    /// The second scrape, of the same process, in a file of at most 64 MiB.
    #[arg(long, value_name = "FILE")]
    pub after: PathBuf,
    /// The output of `store inventory --json`. Without it the report has no
    /// storage figure.
    #[arg(long, value_name = "FILE")]
    pub inventory: Option<PathBuf>,
    /// TOML store cost profile, the file `ravel-server --store-cost-profile`
    /// reads. It prices the requests and, with a
    /// `storage_nanodollars_per_gib_month` table, the stored bytes.
    #[arg(long, value_name = "FILE")]
    pub store_cost_profile: PathBuf,
    /// The process mode to report, as the `mode` label of the scrape spells it.
    /// Omitted, it is the one mode the scrapes hold; a scrape that holds more
    /// than one is refused.
    #[arg(long, value_name = "MODE")]
    pub mode: Option<String>,
    /// Print the report as one JSON object instead of Markdown.
    #[arg(long)]
    pub json: bool,
    #[command(flatten)]
    pub bill: BillArgs,
}

/// The largest scrape file the command reads. The help of `--before` and
/// `--after` states it.
const MAX_SCRAPE_BYTES: u64 = 64 << 20;

fn scrape(side: Side, path: &Path) -> anyhow::Result<Scrape> {
    let mut bytes = Vec::new();
    // One byte more than the bound, to tell a file at it from one above it.
    std::fs::File::open(path)
        .and_then(|file| file.take(MAX_SCRAPE_BYTES + 1).read_to_end(&mut bytes))
        .with_context(|| format!("failed to read {side} {}", path.display()))?;
    if bytes.len() as u64 > MAX_SCRAPE_BYTES {
        let limit = MAX_SCRAPE_BYTES;
        return Err(ReadingError::TooLarge { side, limit })
            .with_context(|| format!("cannot use {}", path.display()));
    }
    Scrape::parse(&bytes)
        .map_err(|error| ReadingError::Scrape { side, error })
        .with_context(|| format!("cannot use {}", path.display()))
}

pub fn run(command: &CostCommand, out: &mut dyn Write) -> anyhow::Result<()> {
    let CostCommand::Ledger(args) = command;
    let before = scrape(Side::Before, &args.before)?;
    let after = scrape(Side::After, &args.after)?;
    let reading = Reading::new(before, after, args.mode.as_deref())?;
    let bill_input = args.bill.input()?;
    let bill = bill_input
        .as_ref()
        .map(|input| {
            let window = input.window;
            let checked_against_scrapes =
                window.check_scrapes(reading.before_ms, reading.after_ms)?;
            let (export, request_hours) = Export::read(input.files, input.bucket, window)?;
            anyhow::Ok(BillToJoin {
                input,
                export,
                request_hours,
                checked_against_scrapes,
            })
        })
        .transpose()?;
    let prices = crate::store_inventory::load_prices(&args.store_cost_profile)?;
    let inventory = args
        .inventory
        .as_deref()
        .map(|path| {
            let json = std::fs::read(path)
                .with_context(|| format!("failed to read --inventory {}", path.display()))?;
            let inventory = Inventory::parse(&json)
                .with_context(|| format!("cannot use --inventory {}", path.display()))?;
            anyhow::Ok((path, inventory))
        })
        .transpose()?;

    let file = |path: &Path| path.display().to_string();
    let inputs = Inputs {
        before: ScrapeInput {
            file: file(&args.before),
            scraped_at_unix_ms: reading.before_ms,
        },
        after: ScrapeInput {
            file: file(&args.after),
            scraped_at_unix_ms: reading.after_ms,
        },
        interval_ms: reading
            .before_ms
            .zip(reading.after_ms)
            .map(|(before, after)| after.abs_diff(before)),
        mode: reading.mode.clone(),
        inventory: inventory.as_ref().map(|(path, inventory)| InventoryInput {
            file: file(path),
            store: inventory.store.clone(),
            prefix: inventory.prefix.clone(),
            taken_at_unix_ms: inventory.now_unix_ms,
            not_checked: report::INVENTORY_NOT_CHECKED,
        }),
        store_cost_profile: file(&args.store_cost_profile),
    };
    let inventory = inventory.as_ref().map(|(_, inventory)| inventory);
    let report = report::compute(&reading, inputs, &prices, inventory, bill)?;
    if args.json {
        serde_json::to_writer_pretty(&mut *out, &report)?;
        writeln!(out)?;
    } else {
        let profile = prices.to_toml_string()?;
        out.write_all(markdown::render(&report, &profile)?.as_bytes())?;
    }
    out.flush()?;
    if let Bill::Joined(bill) = &report.bill {
        bill.check_bands()?;
    }
    Ok(())
}
