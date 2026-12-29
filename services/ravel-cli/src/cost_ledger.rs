//! `ravel-cli cost ledger`: what the store requests between two scrapes of
//! `/metrics` cost, by task, with three unit costs (ADR-5559 decision 7).
//!
//! The command reads files only. It refuses an input it cannot take whole: a
//! family it needs that is missing, a series that repeats, a counter that fell
//! and a figure that does not fit 64 bits each end it with an error and no
//! report. A count that a store does not make is reported as not counted.

mod markdown;
mod reading;
mod report;
mod scrape;

use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::Context;

use reading::{Reading, ReadingError, Side};
use report::{Inputs, Inventory, InventoryInput, ScrapeInput};
use scrape::Scrape;

#[derive(Debug, clap::Subcommand)]
pub enum CostCommand {
    /// Price the store requests between two scrapes of one ravel-server
    /// process, by task and operation, and give dollars per billion rows, per
    /// 1,000 queries and per retained GiB-month. Reads files only: it opens no
    /// store and sends no request. Exits non-zero, with no report, when a
    /// family it needs is missing, a series repeats, a counter is lower in the
    /// second scrape, or a figure does not fit 64 bits.
    Ledger(LedgerArgs),
}

/// Arguments of `cost ledger`.
#[derive(Debug, Clone, clap::Args)]
pub struct LedgerArgs {
    /// The first scrape: the body of `GET /metrics`, saved to a file.
    #[arg(long, value_name = "FILE")]
    pub before: PathBuf,
    /// The second scrape, of the same process.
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
    /// Needed when a file holds the samples of more than one mode.
    #[arg(long, value_name = "MODE")]
    pub mode: Option<String>,
    /// Print the report as one JSON object instead of Markdown.
    #[arg(long)]
    pub json: bool,
}

fn read(flag: &str, path: &Path) -> anyhow::Result<Vec<u8>> {
    std::fs::read(path).with_context(|| format!("failed to read {flag} {}", path.display()))
}

fn scrape(side: Side, path: &Path) -> anyhow::Result<Scrape> {
    let bytes = read(&side.to_string(), path)?;
    Scrape::parse(&bytes)
        .map_err(|error| ReadingError::Scrape { side, error })
        .with_context(|| format!("cannot use {}", path.display()))
}

pub fn run(command: &CostCommand, out: &mut dyn Write) -> anyhow::Result<()> {
    let CostCommand::Ledger(args) = command;
    let before = scrape(Side::Before, &args.before)?;
    let after = scrape(Side::After, &args.after)?;
    let reading = Reading::new(before, after, args.mode.as_deref())?;
    let prices = crate::store_inventory::load_prices(&args.store_cost_profile)?;
    let inventory = args
        .inventory
        .as_deref()
        .map(|path| {
            let inventory = Inventory::parse(&read("--inventory", path)?)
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
        }),
        store_cost_profile: file(&args.store_cost_profile),
    };
    let inventory = inventory.as_ref().map(|(_, inventory)| inventory);
    let report = report::compute(&reading, inputs, &prices, inventory)?;
    if args.json {
        serde_json::to_writer_pretty(&mut *out, &report)?;
        writeln!(out)?;
    } else {
        let profile = prices.to_toml_string()?;
        out.write_all(markdown::render(&report, &profile)?.as_bytes())?;
    }
    out.flush()?;
    Ok(())
}
