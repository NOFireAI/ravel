//! The Markdown form of the report.

use std::collections::BTreeMap;
use std::fmt::{Display, Write};

use super::join::{JoinedBill, TierJoin};
use super::report::{Bill, Figures, Report, TaskGroup, UnitCost};
use crate::store_inventory::dollars;

const NOT_COUNTED: &str = "not counted";
const NOT_PRICED: &str = "not priced";
/// A cost that the report gives a reason for not having.
const NOT_KNOWN: &str = "not known";

fn count_or(count: Option<u64>, absent: &str) -> String {
    count.map_or(absent.to_string(), |n| n.to_string())
}

fn dollars_or(cost: Option<u64>, absent: &str) -> String {
    cost.map_or(absent.to_string(), dollars)
}

/// `a 1, b 2`, or a dash.
fn split<K: Display>(counts: &BTreeMap<K, u64>) -> String {
    if counts.is_empty() {
        return "-".to_string();
    }
    let parts: Vec<String> = counts.iter().map(|(k, n)| format!("{k} {n}")).collect();
    parts.join(", ")
}

/// Text from an input file, safe in a table cell.
fn cell(text: &str) -> String {
    text.replace('\\', "\\\\")
        .replace('|', "\\|")
        .replace(['\n', '\r'], " ")
}

fn task_names(group: &TaskGroup) -> String {
    let names: Vec<&str> = group.tasks.iter().map(|task| task.task).collect();
    names.join(", ")
}

fn unit(cost: &UnitCost) -> String {
    match (cost.nanodollars, &cost.reason) {
        (Some(cost), _) => dollars(cost),
        (None, Some(reason)) => format!("no figure: {reason}"),
        (None, None) => "no figure".to_string(),
    }
}

fn request_row(out: &mut String, task: &str, op: &str, f: &Figures) -> std::fmt::Result {
    let no_byte_cost = match f.reason {
        Some(_) => NOT_KNOWN,
        None => NOT_PRICED,
    };
    writeln!(
        out,
        "| {task} | {op} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |",
        f.calls,
        count_or(f.cancelled, NOT_COUNTED),
        f.attempts,
        split(&f.attempts_by_kind),
        count_or(f.retries, NOT_COUNTED),
        split(&f.failed_calls_by_class),
        f.bytes,
        count_or(f.wire_bytes_sent, NOT_COUNTED),
        count_or(f.wire_bytes_received, NOT_COUNTED),
        dollars_or(f.request_nanodollars, NOT_KNOWN),
        dollars_or(f.byte_nanodollars, no_byte_cost),
        dollars_or(f.nanodollars, NOT_KNOWN),
    )
}

fn task_lines(out: &mut String, group: &TaskGroup) -> std::fmt::Result {
    for task in &group.tasks {
        writeln!(
            out,
            "- {}: {}, attempts {}",
            task.task,
            dollars_or(task.nanodollars, NOT_KNOWN),
            task.attempts
        )?;
    }
    write!(out, "- total: {}", dollars_or(group.nanodollars, NOT_KNOWN))?;
    match group.reason {
        Some(reason) => writeln!(out, ": {reason}"),
        None => writeln!(out),
    }
}

/// `profile` is the priced profile as the TOML document it can be read from.
pub fn render(report: &Report, profile: &str) -> Result<String, std::fmt::Error> {
    let mut text = String::new();
    let out = &mut text;
    writeln!(out, "# Cost ledger\n\n## Inputs\n")?;
    let inputs = &report.inputs;
    for (name, scrape) in [("before", &inputs.before), ("after", &inputs.after)] {
        let time = scrape
            .scraped_at_unix_ms
            .map_or("the scrape carries no time".to_string(), |ms| {
                format!("scraped at Unix ms {ms}")
            });
        writeln!(out, "- {name}: `{}`, {time}", scrape.file)?;
    }
    match inputs.interval_ms {
        Some(ms) => writeln!(out, "- interval: {ms} ms")?,
        None => writeln!(out, "- interval: not known, a scrape carries no time")?,
    }
    writeln!(out, "- mode: `{}`", inputs.mode)?;
    match &inputs.inventory {
        Some(i) => writeln!(
            out,
            "- inventory: `{}`, store `{}`, prefix {:?}, taken at Unix ms {}. {}",
            i.file, i.store, i.prefix, i.taken_at_unix_ms, i.not_checked
        )?,
        None => writeln!(out, "- inventory: none")?,
    }
    writeln!(out, "- store cost profile: `{}`", inputs.store_cost_profile)?;

    writeln!(
        out,
        "\n## Price profile\n\n```toml\n{}\n```\n",
        profile.trim_end()
    )?;
    writeln!(
        out,
        "{}\n\n{}",
        report.pricing.rule, report.pricing.rounding
    )?;

    let requests = &report.requests;
    writeln!(
        out,
        "\n## Store requests by task and operation\n\n\
         | Task | Operation | Calls | Cancelled calls | Attempts | Attempts by kind | Retries \
         | Failed calls by class | Bytes | Wire bytes sent | Wire bytes received | Request cost \
         | Byte cost | Cost |\n\
         |---|---|---|---|---|---|---|---|---|---|---|---|---|---|"
    )?;
    for row in &requests.rows {
        request_row(out, row.task, row.op, &row.figures)?;
    }
    request_row(out, "all", "all", &requests.total)?;
    writeln!(
        out,
        "\n{} more pairs of task and operation have no figure other than zero.",
        requests.zero_rows
    )?;
    if let Some(reason) = requests.total.reason {
        writeln!(
            out,
            "\nThe costs marked `{NOT_KNOWN}` have no figure: {reason}."
        )?;
    }
    for family in &requests.not_counted {
        writeln!(
            out,
            "\nNot counted for at least one pair, which is not zero: `{family}`."
        )?;
    }
    if let Some(probes) = &requests.idempotency_probe_gets {
        writeln!(
            out,
            "\nIdempotency probe GETs, in the `ingest` `get` row too: {}.",
            split(probes)
        )?;
    }
    writeln!(
        out,
        "\nBucket-protection control plane, in no row and no total: {} requests, {} at the \
         GET-class price.",
        requests.control_plane.requests,
        dollars(requests.control_plane.nanodollars)
    )?;

    writeln!(out, "\n## Ingest data PUTs by flush trigger\n")?;
    match &report.ingest_data_puts {
        None => writeln!(out, "A {} process runs no ingest.", inputs.mode)?,
        Some(puts) => {
            writeln!(
                out,
                "| Trigger | Signal | Data objects put | Body bytes |\n|---|---|---|---|"
            )?;
            for row in &puts.rows {
                writeln!(
                    out,
                    "| {} | {} | {} | {} |",
                    row.trigger, row.signal, row.data_puts, row.body_bytes
                )?;
            }
            writeln!(
                out,
                "| all | all | {} | {} |\n\n{} more pairs of trigger and signal are zero.",
                puts.data_puts, puts.body_bytes, puts.zero_rows
            )?;
        }
    }

    let units = &report.unit_costs;
    let rows = &units.per_billion_rows;
    writeln!(out, "\n## Unit costs\n")?;
    write!(
        out,
        "- Per billion rows: {}. Tasks: {}, {}. Rows admitted into shard buffers: {}",
        unit(&rows.cost),
        task_names(&rows.of),
        dollars_or(rows.of.nanodollars, NOT_KNOWN),
        count_or(rows.rows_admitted, NOT_COUNTED),
    )?;
    match &rows.rows_admitted_by_signal {
        Some(by_signal) => writeln!(out, " ({}). {}", split(by_signal), rows.basis)?,
        None => writeln!(out, ".")?,
    }
    let queries = &units.per_thousand_queries;
    writeln!(
        out,
        "- Per 1,000 queries: {}. Tasks: {}, {}. Queries: {} ({}). {} The figure is over all \
         workload classes: store cost is not split by class.",
        unit(&queries.cost),
        task_names(&queries.of),
        dollars_or(queries.of.nanodollars, NOT_KNOWN),
        queries.queries,
        split(&queries.queries_by_workload_class),
        queries.basis,
    )?;
    let retained = &units.per_gib_month;
    let mark = match retained.complete {
        Some(false) => " (incomplete, see storage at rest)",
        _ => "",
    };
    writeln!(
        out,
        "- Per retained GiB-month: {}{mark}. No task: the storage table below.",
        unit(&retained.cost)
    )?;
    writeln!(out, "\nBackground cost, in no unit cost:\n")?;
    task_lines(out, &report.background)?;
    writeln!(out, "\nApart, in no unit cost and not background:\n")?;
    task_lines(out, &report.apart)?;

    writeln!(out, "\n## Storage at rest\n")?;
    match &report.storage {
        None => writeln!(
            out,
            "No inventory was given, so there is no storage figure."
        )?,
        Some(storage) => {
            writeln!(
                out,
                "| Storage class | Objects | Bytes | Cost per month |\n|---|---|---|---|"
            )?;
            for row in &storage.rows {
                writeln!(
                    out,
                    "| {} | {} | {} | {} |",
                    row.storage_class
                        .as_deref()
                        .map_or("not reported".to_string(), cell),
                    row.objects,
                    row.bytes,
                    dollars_or(row.nanodollars_per_month, NOT_PRICED)
                )?;
            }
            writeln!(
                out,
                "| all | {} | {} | {} |\n",
                storage.objects,
                storage.bytes,
                dollars_or(storage.nanodollars_per_month, NOT_PRICED)
            )?;
            if storage.complete {
                writeln!(out, "Complete: yes.")?;
            } else {
                writeln!(out, "Complete: no: {}.", storage.incomplete.join("; "))?;
            }
        }
    }

    writeln!(out, "\n## Not measured\n")?;
    for line in &report.not_measured {
        writeln!(out, "- {}: {}.", line.item, line.reason)?;
    }
    writeln!(out, "\n## Bill\n")?;
    match &report.bill {
        Bill::NotJoined { line, .. } => writeln!(out, "{line}")?,
        Bill::Joined(bill) => joined_bill(out, bill)?,
    }
    Ok(text)
}

/// Nanodollars of either sign as dollars.
fn signed_dollars(nanodollars: i64) -> String {
    let sign = if nanodollars < 0 { "-" } else { "" };
    format!("{sign}{}", dollars(nanodollars.unsigned_abs()))
}

fn joined_bill(out: &mut String, bill: &JoinedBill) -> std::fmt::Result {
    for file in &bill.files {
        writeln!(out, "- file: `{}`, {} rows", file.file, file.rows)?;
    }
    writeln!(out, "- bucket: `{}`", bill.bucket)?;
    let window = &bill.window;
    writeln!(
        out,
        "- window: from {} to {}, the end not included. {}",
        window.from, window.to, window.check
    )?;
    writeln!(
        out,
        "- the Amazon S3 request rows of tier 1 or 2 in the files, of any bucket: the earliest \
         starts at {}, the latest ends at {}",
        bill.earliest_usage_start, bill.latest_usage_end
    )?;
    let rows = &bill.rows;
    writeln!(
        out,
        "- rows used: {}. Rows left out: {} of products other than Amazon S3, {} of other buckets, \
         {} of no bucket, {} of the bucket outside the window, and of the bucket with another \
         line item type: {}",
        rows.kept,
        rows.other_products,
        rows.other_buckets,
        rows.no_bucket,
        rows.outside_window,
        cell(&split(&rows.other_line_item_types)),
    )?;
    for tier in &bill.tiers {
        bill_tier(out, tier)?;
    }
    writeln!(
        out,
        "\nAttempts in no tier, the deletes and multipart aborts, for which AWS bills no row: {}.",
        bill.attempts_in_no_tier
    )?;
    writeln!(out, "\n{}", bill.rounding)?;

    writeln!(
        out,
        "\n### Billed and not joined\n\n{}\n",
        bill.not_joined.reason
    )?;
    if bill.not_joined.rows.is_empty() {
        writeln!(out, "No row.")?;
    } else {
        writeln!(
            out,
            "| Usage type | Operation | Amount | Unit | Billed cost |\n|---|---|---|---|---|"
        )?;
    }
    for row in &bill.not_joined.rows {
        writeln!(
            out,
            "| {} | {} | {} | {} | {} |",
            cell(&row.usage_type),
            cell(&row.operation),
            row.amount,
            cell(&row.pricing_unit),
            signed_dollars(row.billed_nanodollars)
        )?;
    }
    // One line for a usage type, which has a row for each operation and unit.
    let reasons: BTreeMap<&str, &str> = bill
        .not_joined
        .rows
        .iter()
        .filter_map(|row| Some((row.usage_type.as_str(), row.reason?)))
        .collect();
    if !reasons.is_empty() {
        writeln!(out)?;
    }
    for (usage_type, reason) in reasons {
        writeln!(out, "- {}: {reason}", cell(usage_type))?;
    }
    writeln!(out, "\n### How to read the residuals\n")?;
    for statement in bill.statements {
        writeln!(out, "- {statement}")?;
    }
    Ok(())
}

fn bill_tier(out: &mut String, tier: &TierJoin) -> std::fmt::Result {
    writeln!(
        out,
        "\n### Requests of {}\n\n\
         | Operation | Billed requests | Counted attempts | Billed minus counted | Billed cost |\n\
         |---|---|---|---|---|",
        tier.tier
    )?;
    for row in &tier.operations {
        writeln!(
            out,
            "| {} | {} | {} | {} | {} |",
            row.operation,
            row.billed_requests,
            row.counted_attempts,
            row.difference_requests,
            signed_dollars(row.billed_nanodollars)
        )?;
    }
    for row in &tier.named_by_bill.operations {
        writeln!(
            out,
            "| {} | {} | no attempt maps to it | named by the bill | {} |",
            cell(&row.operation),
            row.requests,
            signed_dollars(row.billed_nanodollars)
        )?;
    }
    writeln!(
        out,
        "| all | {} | {} | {} | {} |\n",
        tier.billed_requests,
        tier.counted_attempts,
        tier.residual_requests,
        signed_dollars(tier.billed_nanodollars)
    )?;
    writeln!(
        out,
        "- residual, billed minus counted: {} requests",
        tier.residual_requests
    )?;
    writeln!(
        out,
        "- named by the bill: {} requests, {}",
        tier.named_by_bill.requests,
        signed_dollars(tier.named_by_bill.billed_nanodollars)
    )?;
    writeln!(
        out,
        "- named by the caller: {} requests",
        tier.named_by_caller.requests
    )?;
    for contributor in &tier.named_by_caller.contributors {
        let text = contributor.text.replace(['\n', '\r'], " ");
        writeln!(out, "  - {}: {text}", contributor.requests)?;
    }
    let band = &tier.band;
    writeln!(
        out,
        "- unexplained, the residual minus what is named: {} requests, {} the band {}..{}",
        tier.unexplained_requests,
        if band.inside { "inside" } else { "outside" },
        band.from,
        band.to
    )?;
    writeln!(
        out,
        "- billed {}, the counted attempts at the prices of the profile {}, difference {}",
        signed_dollars(tier.billed_nanodollars),
        dollars(tier.priced_nanodollars),
        signed_dollars(tier.difference_nanodollars)
    )
}
