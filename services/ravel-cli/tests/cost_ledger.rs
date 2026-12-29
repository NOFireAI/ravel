//! `ravel-cli cost ledger`, run as the binary on the files of
//! `tests/fixtures/cost_ledger` and on edited copies of them.

#![allow(clippy::expect_used)]

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use serde_json::{Value, json};

const GIB: u64 = 1 << 30;
const NOT_COUNTED: [(&str, &str); 4] = [
    ("ravel_store_cancelled_total", "cancelled"),
    ("ravel_store_retries_total", "retries"),
    ("ravel_store_wire_bytes_sent_total", "wire_bytes_sent"),
    (
        "ravel_store_wire_bytes_received_total",
        "wire_bytes_received",
    ),
];

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/cost_ledger")
}

fn fixture(name: &str) -> String {
    std::fs::read_to_string(fixtures().join(name)).expect("a fixture file")
}

/// Run the binary in `dir`, so that the report names the files as given.
fn ledger(dir: &Path, extra: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_ravel-cli"))
        .current_dir(dir)
        .args(["cost", "ledger", "--before", "before.prom"])
        .args(["--after", "after.prom"])
        .args(["--store-cost-profile", "profile.toml"])
        .args(extra)
        .output()
        .expect("run ravel-cli")
}

fn stdout(output: &Output) -> String {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout.clone()).expect("UTF-8 output")
}

/// The four input files, to be edited before a run.
struct Case {
    before: String,
    after: String,
    inventory: Option<String>,
    profile: String,
}

impl Case {
    fn new() -> Case {
        Case {
            before: fixture("before.prom"),
            after: fixture("after.prom"),
            inventory: Some(fixture("inventory.json")),
            profile: fixture("profile.toml"),
        }
    }

    fn run(&self, extra: &[&str]) -> Output {
        let dir = tempfile::tempdir().expect("temp dir");
        let write = |name: &str, text: &str| {
            std::fs::write(dir.path().join(name), text).expect("write an input");
        };
        write("before.prom", &self.before);
        write("after.prom", &self.after);
        write("profile.toml", &self.profile);
        let mut args = extra.to_vec();
        if let Some(inventory) = &self.inventory {
            write("inventory.json", inventory);
            args.extend(["--inventory", "inventory.json"]);
        }
        ledger(dir.path(), &args)
    }

    fn json(&self) -> Value {
        serde_json::from_str(&stdout(&self.run(&["--json"]))).expect("a JSON report")
    }

    fn markdown(&self) -> String {
        stdout(&self.run(&[]))
    }

    /// The message of a refused run, which prints no report.
    fn refusal(&self, extra: &[&str]) -> String {
        let output = self.run(extra);
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert!(output.stdout.is_empty(), "a refused run prints no report");
        String::from_utf8(output.stderr).expect("UTF-8 message")
    }
}

/// `text` without the lines of `family`, its HELP and TYPE lines included.
fn without(text: &str, family: &str) -> String {
    text.lines()
        .filter(|line| {
            let name = line
                .strip_prefix("# HELP ")
                .or_else(|| line.strip_prefix("# TYPE "))
                .unwrap_or(line);
            name.split([' ', '{']).next() != Some(family)
        })
        .map(|line| format!("{line}\n"))
        .collect()
}

/// `text` with the value of the one series `series` replaced.
fn with_value(text: &str, series: &str, value: &str) -> String {
    let mut found = 0;
    let text = text
        .lines()
        .map(|line| match line.strip_prefix(series) {
            Some(rest) if rest.starts_with(' ') => {
                found += 1;
                format!("{series} {value}\n")
            }
            _ => format!("{line}\n"),
        })
        .collect();
    assert_eq!(found, 1, "{series}");
    text
}

/// `after` with every series of `family` at its value in `before`.
fn unmoved(before: &str, after: &str, family: &str) -> String {
    let mut text = without(after, family);
    let lines = before.lines().filter(|line| line.contains(family));
    text.extend(lines.map(|line| format!("{line}\n")));
    text
}

fn golden() -> Value {
    serde_json::from_str(&fixture("report.json")).expect("the pinned report")
}

/// The binary prints the two pinned reports byte for byte. Their figures are
/// computed by hand in
/// [`the_dollar_figures_of_the_fixture_are_the_ones_computed_by_hand`].
#[test]
fn the_binary_prints_both_forms_of_the_fixture_report() {
    let inventory = ["--inventory", "inventory.json"];
    let markdown = stdout(&ledger(&fixtures(), &inventory));
    let json = stdout(&ledger(
        &fixtures(),
        &[&inventory[..], &["--json"]].concat(),
    ));
    if std::env::var_os("RAVEL_UPDATE_COST_LEDGER").is_some() {
        std::fs::write(fixtures().join("report.md"), &markdown).expect("write report.md");
        std::fs::write(fixtures().join("report.json"), &json).expect("write report.json");
    }
    assert_eq!(markdown, fixture("report.md"));
    assert_eq!(json, fixture("report.json"));
}

/// Every cost of the fixture. The prices, in nanodollars: a PUT or LIST
/// attempt 5000, a GET or HEAD attempt 400, a DELETE attempt 100, a GiB read
/// 10,000,000. Byte costs are rounded down.
#[test]
fn the_dollar_figures_of_the_fixture_are_the_ones_computed_by_hand() {
    let report = golden();
    let read = |bytes: u64| bytes * 10_000_000 / GIB;
    // Task, operation, request cost, byte cost.
    let rows = [
        // 1010 whole + 2 create + 10 part + 2 complete, and 1 abort at the
        // DELETE price: 1024 * 5000 + 1 * 100.
        ("ingest", "put", 5_120_100, None),
        // 50 * 400; 1024 bytes: 1024 * 10^7 / 2^30 = 9.5.
        ("ingest", "get", 20_000, Some(9)),
        // 4 * 5000.
        ("compaction", "put", 20_000, None),
        // (5 whole + 60 range) * 400; 3 GiB * 10^7.
        ("compaction", "get", 26_000, Some(30_000_000)),
        // 7 attempts * 5000, for 6 calls.
        ("maintenance", "list", 35_000, None),
        // 30 * 100.
        ("maintenance", "delete", 3_000, None),
        // 3 * 5000.
        ("fold", "put", 15_000, None),
        // 10 * 5000.
        ("resolve", "list", 50_000, None),
        // 8 * 400; 8192 bytes: 76.3.
        ("plan", "get", 3_200, Some(76)),
        // 16 * 400; 65536 bytes: 610.4.
        ("probe", "get", 6_400, Some(610)),
        // (20 whole + 180 range) * 400; 1 GiB * 10^7.
        ("scan", "get", 80_000, Some(10_000_000)),
        // 1 * 400, no byte.
        ("harness", "get", 400, Some(0)),
        // 5 * 400.
        ("control", "head", 2_000, None),
        // 2 * 5000.
        ("control", "list_delimited", 10_000, None),
    ];
    let mut costs = Vec::new();
    for row in report["requests"]["rows"].as_array().expect("rows") {
        costs.push(json!([
            row["task"],
            row["op"],
            row["request_nanodollars"],
            row["byte_nanodollars"],
            row["nanodollars"]
        ]));
    }
    let expected: Vec<Value> = rows
        .iter()
        .map(|(task, op, requests, bytes): &(_, _, u64, Option<u64>)| {
            json!([task, op, requests, bytes, requests + bytes.unwrap_or(0)])
        })
        .collect();
    assert_eq!(costs, expected);
    assert_eq!((read(1024), read(8192), read(65536)), (9, 76, 610));

    let sum = |tasks: &[&str]| -> u64 {
        rows.iter()
            .filter(|(task, ..)| tasks.contains(task))
            .map(|(_, _, requests, bytes)| requests + bytes.unwrap_or(0))
            .sum()
    };
    // 5,120,100 + 20,009.
    let ingest = 5_140_109;
    // 50,000 + 3,276 + 7,010 + 10,080,000.
    let query = 10_140_286;
    // 30,046,000 + 38,000 + 15,000 + 12,000.
    let background = 30_111_000;
    assert_eq!(sum(&["ingest"]), ingest);
    assert_eq!(sum(&["resolve", "plan", "probe", "scan"]), query);
    assert_eq!(
        sum(&["compaction", "maintenance", "fold", "control"]),
        background
    );
    let total = &report["requests"]["total"];
    assert_eq!(total["nanodollars"], ingest + query + background + 400);
    assert_eq!(report["background"]["nanodollars"], background);
    assert_eq!(report["apart"]["nanodollars"], 400);
    // 3 GETs * 400, in no total.
    assert_eq!(report["requests"]["control_plane"]["nanodollars"], 1_200);

    let units = &report["unit_costs"];
    // Rows: 400,000 + 250,000 + 50,000.
    // 5,140,109 * 10^9 / 700,000 = 7,343,012,857.1.
    assert_eq!(units["per_billion_rows"]["of"]["nanodollars"], ingest);
    assert_eq!(units["per_billion_rows"]["rows"], 700_000);
    assert_eq!(units["per_billion_rows"]["nanodollars"], 7_343_012_857_u64);
    // Queries: 15 of a new tenant + 25 + 10 background.
    // 10,140,286 * 1000 / 50.
    assert_eq!(units["per_thousand_queries"]["of"]["nanodollars"], query);
    assert_eq!(units["per_thousand_queries"]["queries"], 50);
    assert_eq!(units["per_thousand_queries"]["nanodollars"], 202_805_720);
    // 10 GiB * 23,000,000 and 3 GiB * 12,500,000, over 13 GiB: 20,576,923.1.
    let storage = &report["storage"];
    assert_eq!(storage["rows"][0]["nanodollars_per_month"], 230_000_000);
    assert_eq!(storage["rows"][1]["nanodollars_per_month"], 37_500_000);
    assert_eq!(storage["nanodollars_per_month"], 267_500_000);
    assert_eq!(units["per_gib_month"]["nanodollars"], 20_576_923);
}

/// The global store flags do not matter: `--store s3` with no bucket would end
/// a command that opens its store.
#[test]
fn the_command_opens_no_store() {
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_ravel-cli"))
            .current_dir(fixtures())
            .env_remove("RAVEL_S3_BUCKET")
            .args(["--store", "s3"])
            .args(args)
            .output()
            .expect("run ravel-cli")
    };
    assert!(!run(&["store", "inventory"]).status.success());
    let ledger = run(&[
        "cost",
        "ledger",
        "--before=before.prom",
        "--after=after.prom",
        "--store-cost-profile=profile.toml",
        "--inventory=inventory.json",
    ]);
    assert_eq!(stdout(&ledger), fixture("report.md"));
}

#[test]
fn a_needed_family_missing_from_either_scrape_is_named() {
    let mut families: Vec<String> = [
        "ravel_store_calls_total",
        "ravel_store_attempts_total",
        "ravel_store_errors_total",
        "ravel_store_bytes_total",
        "ravel_store_control_plane_requests_total",
        "ravel_ingest_buffered_items_total",
        "ravel_ingest_idempotency_probe_gets_total",
        "ravel_query_queries_total",
    ]
    .map(str::to_string)
    .to_vec();
    for trigger in [
        "by_size",
        "by_age",
        "by_age_adaptive",
        "by_age_floor",
        "by_arrival",
        "manual",
    ] {
        families.push(format!("ravel_ingest_data_puts_{trigger}_total"));
        families.push(format!("ravel_ingest_data_put_bytes_{trigger}_total"));
    }
    assert_eq!(families.len(), 20);
    for family in &families {
        let whole = Case::new();
        let before = Case {
            before: without(&whole.before, family),
            ..Case::new()
        };
        let after = Case {
            after: without(&whole.after, family),
            ..Case::new()
        };
        for (side, case) in [("--before", before), ("--after", after)] {
            let message = case.refusal(&[]);
            let expected = format!("{side}: the family {family} is missing");
            assert!(message.contains(&expected), "{message}");
        }
    }
}

#[test]
fn a_series_missing_from_a_family_is_named() {
    let series = "ravel_store_attempts_total{mode=\"all\",op=\"get\",task=\"scan\",kind=\"range\"}";
    let mut case = Case::new();
    case.after = case
        .after
        .lines()
        .filter(|line| !line.starts_with(series))
        .map(|line| format!("{line}\n"))
        .collect();
    let message = case.refusal(&["--json"]);
    assert!(
        message.contains(
            "--after: the series ravel_store_attempts_total{kind=\"range\",mode=\"all\",\
             op=\"get\",task=\"scan\"} is missing"
        ),
        "{message}"
    );
}

/// The query family starts a series at the first query of a tenant and class,
/// and keeps it while the process runs.
#[test]
fn a_query_series_that_went_away_is_named() {
    let mut case = Case::new();
    case.after = case
        .after
        .lines()
        .filter(|line| !line.contains("workload_class=\"background\""))
        .map(|line| format!("{line}\n"))
        .collect();
    let message = case.refusal(&[]);
    assert!(
        message.contains(
            "--after: the series ravel_query_queries_total{mode=\"all\",tenant_hash=\"other\",\
             workload_class=\"background\"} is missing"
        ),
        "{message}"
    );
}

#[test]
fn a_series_that_repeats_is_named() {
    let series = "ravel_store_calls_total{mode=\"all\",op=\"put\",task=\"ingest\"}";
    let mut case = Case::new();
    case.before.push_str(&format!("{series} 1\n"));
    let message = case.refusal(&[]);
    assert!(message.contains("--before: line 1277: "), "{message}");
    assert!(
        message.contains(&format!("{series} is already on line 3")),
        "{message}"
    );
}

#[test]
fn a_counter_that_fell_is_named_with_its_labels() {
    let labels = "{mode=\"all\",op=\"get\",task=\"scan\"}";
    // One needed family, and one that may be absent.
    for family in ["ravel_store_bytes_total", "ravel_store_retries_total"] {
        let mut case = Case::new();
        case.after = with_value(&case.after, &format!("{family}{labels}"), "0");
        let message = case.refusal(&[]);
        assert!(
            message.contains(&format!("the counter {family}{labels} fell from ")),
            "{message}"
        );
    }
    let mut swapped = Case::new();
    std::mem::swap(&mut swapped.before, &mut swapped.after);
    assert!(swapped.refusal(&[]).contains("or the files are swapped"));
}

#[test]
fn a_cut_or_corrupt_scrape_is_refused() {
    let mut cut = Case::new();
    cut.after.truncate(cut.after.len() - 2);
    assert!(
        cut.refusal(&[])
            .contains("--after: the last line has no line feed")
    );
    let series = "ravel_store_calls_total{mode=\"all\",op=\"put\",task=\"ingest\"}";
    for (value, problem) in [
        ("12x", "line 3: a sample has no valid value"),
        (
            "1.5",
            "has the value 1.5: not a whole number of zero or more",
        ),
        ("18446744073709551616", "larger than 2^64 - 1"),
    ] {
        let mut case = Case::new();
        case.after = with_value(&case.after, series, value);
        let message = case.refusal(&[]);
        assert!(message.contains(problem), "{message}");
    }
    let mut unknown = Case::new();
    unknown.after = unknown.after.replace("task=\"fold\"", "task=\"folding\"");
    let message = unknown.refusal(&[]);
    assert!(
        message.contains("\"folding\" is no task it can place"),
        "{message}"
    );
}

/// Each count that a store may not make, absent from one scrape or both: the
/// report says so, and is otherwise the pinned one.
#[test]
fn a_count_the_store_does_not_make_is_not_counted_and_changes_nothing_else() {
    for (family, field) in NOT_COUNTED {
        let mut expected = golden();
        for row in expected["requests"]["rows"].as_array_mut().expect("rows") {
            row[field] = Value::Null;
        }
        expected["requests"]["total"][field] = Value::Null;
        expected["requests"]["not_counted"] = json!([family]);
        let mut case = Case::new();
        case.after = without(&case.after, family);
        assert_eq!(case.json(), expected, "{family} absent from --after");
        case.before = without(&case.before, family);
        assert_eq!(case.json(), expected, "{family} absent from both");
    }
}

#[test]
fn all_four_absent_counts_read_not_counted_in_markdown() {
    let mut case = Case::new();
    for (family, _) in NOT_COUNTED {
        case.before = without(&case.before, family);
        case.after = without(&case.after, family);
    }
    // Cells of the request table, the task in cell 1.
    let mut expected = String::new();
    for line in fixture("report.md").lines() {
        let mut cells: Vec<&str> = line.split('|').collect();
        if cells.len() == 16 && !line.starts_with("| Task") && !line.starts_with("|---") {
            for column in [4, 7, 10, 11] {
                cells[column] = " not counted ";
            }
        }
        expected.push_str(&cells.join("|"));
        expected.push('\n');
        if line.starts_with("52 more pairs") {
            for (family, _) in NOT_COUNTED {
                expected.push_str(&format!(
                    "\nNot counted for at least one pair, which is not zero: `{family}`.\n"
                ));
            }
        }
    }
    assert_eq!(expected.matches("| not counted |").count(), 15 * 3);
    assert_eq!(case.markdown(), expected);
}

#[test]
fn without_an_inventory_there_is_no_storage_figure() {
    let mut case = Case::new();
    case.inventory = None;
    let mut expected = golden();
    expected["inputs"]["inventory"] = Value::Null;
    expected["storage"] = Value::Null;
    expected["unit_costs"]["per_gib_month"] = json!({
        "nanodollars": null,
        "reason": "no inventory was given",
        "complete": null,
    });
    assert_eq!(case.json(), expected);
    let markdown = case.markdown();
    for line in [
        "- inventory: none",
        "- Per retained GiB-month: no figure: no inventory was given. No task: the storage \
         table below.",
        "No inventory was given, so there is no storage figure.",
    ] {
        assert!(markdown.lines().any(|l| l == line), "{line}\n{markdown}");
    }
}

#[test]
fn an_incomplete_inventory_marks_the_figure_and_names_the_rows_left_out() {
    let mut case = Case::new();
    case.inventory = Some(
        fixture("inventory.json")
            .replace("\"complete\": true", "\"complete\": false")
            .replace(
                "\"left_out\": []",
                "\"left_out\": [\"noncurrent\", \"incomplete_upload\"]",
            ),
    );
    let mut expected = golden();
    expected["storage"]["complete"] = json!(false);
    expected["storage"]["left_out"] = json!(["noncurrent", "incomplete_upload"]);
    expected["storage"]["incomplete"] =
        json!(["the inventory leaves out the rows noncurrent, incomplete_upload"]);
    expected["unit_costs"]["per_gib_month"]["complete"] = json!(false);
    assert_eq!(case.json(), expected);
    let markdown = case.markdown();
    for line in [
        "- Per retained GiB-month: $0.020576923 (incomplete, see storage at rest). No task: the \
         storage table below.",
        "Complete: no: the inventory leaves out the rows noncurrent, incomplete_upload.",
    ] {
        assert!(markdown.lines().any(|l| l == line), "{line}\n{markdown}");
    }
}

/// An inventory of a prefix, with a class that the profile does not price and
/// one that no listing named.
#[test]
fn unpriced_bytes_and_a_prefix_make_the_storage_figure_incomplete() {
    let mut case = Case::new();
    case.inventory = Some(
        fixture("inventory.json")
            .replace("\"prefix\": \"\"", "\"prefix\": \"t/\"")
            .replace("\"STANDARD_IA\"", "null"),
    );
    let report = case.json();
    let storage = &report["storage"];
    assert_eq!(storage["priced_bytes"], 10 * GIB);
    assert_eq!(storage["unpriced_bytes"], 3 * GIB);
    assert_eq!(storage["rows"][1]["nanodollars_per_month"], Value::Null);
    assert_eq!(
        storage["incomplete"],
        json!([
            "the inventory covers only the keys under \"t/\"",
            "3221225472 bytes have no storage price and are not in the cost",
        ])
    );
    // The priced bytes alone: the STANDARD price.
    let unit = &report["unit_costs"]["per_gib_month"];
    assert_eq!(unit["nanodollars"], 23_000_000);
    assert_eq!(unit["complete"], false);
    assert!(
        case.markdown()
            .contains("| not reported | 4 | 3221225472 | not priced |")
    );

    case.profile = case
        .profile
        .split("\n[storage")
        .next()
        .expect("text")
        .to_string();
    let unit = &case.json()["unit_costs"]["per_gib_month"];
    assert_eq!(unit["nanodollars"], Value::Null);
    assert_eq!(
        unit["reason"],
        "the inventory holds no byte that the profile prices"
    );
}

#[test]
fn an_inventory_that_contradicts_itself_is_refused() {
    let whole = fixture("inventory.json");
    for (from, to, problem) in [
        (
            "\"report_version\": 1",
            "\"report_version\": 2",
            "report_version 2",
        ),
        (
            "\"complete\": true",
            "\"complete\": false",
            "total.complete is false",
        ),
        ("\"objects\": 120", "\"objects\": 119", "123 objects"),
        ("\"STANDARD_IA\"", "\"STANDARD\"", "twice"),
        ("\"left_out\": []", "\"left\": []", "not the JSON report"),
    ] {
        let mut case = Case::new();
        assert!(whole.contains(from), "{from}");
        case.inventory = Some(whole.replace(from, to));
        let message = case.refusal(&[]);
        assert!(message.contains("--inventory inventory.json"), "{message}");
        assert!(message.contains(problem), "{message}");
    }
}

#[test]
fn no_rows_and_no_queries_give_a_reason_and_no_figure() {
    let mut case = Case::new();
    for family in [
        "ravel_ingest_buffered_items_total",
        "ravel_query_queries_total",
    ] {
        case.after = unmoved(&case.before, &case.after, family);
    }
    let units = &case.json()["unit_costs"];
    let rows = &units["per_billion_rows"];
    assert_eq!(rows["nanodollars"], Value::Null);
    assert_eq!(rows["reason"], "no row was admitted between the scrapes");
    assert_eq!(rows["rows"], 0);
    let queries = &units["per_thousand_queries"];
    assert_eq!(queries["nanodollars"], Value::Null);
    assert_eq!(queries["reason"], "no query completed between the scrapes");
    let markdown = case.markdown();
    assert!(markdown.contains(
        "- Per billion rows: no figure: no row was admitted between the scrapes. Tasks: ingest, \
         $0.005140109."
    ));
    assert!(markdown.contains(
        "- Per 1,000 queries: no figure: no query completed between the scrapes. Tasks: resolve, \
         plan, probe, scan, $0.010140286."
    ));
}

/// The server renders the header of the query family and no sample of it
/// before the first query.
#[test]
fn a_query_family_with_no_series_yet_is_zero_queries() {
    let mut case = Case::new();
    for text in [&mut case.before, &mut case.after] {
        *text = without(text, "ravel_query_queries_total");
        text.push_str("# TYPE ravel_query_queries_total counter\n");
    }
    let queries = &case.json()["unit_costs"]["per_thousand_queries"];
    assert_eq!(queries["queries"], 0);
    assert_eq!(queries["queries_by_workload_class"], json!({}));
    assert_eq!(queries["reason"], "no query completed between the scrapes");
}

/// The same process as the server renders it in query mode: another mode
/// label and no ingest family.
fn as_query_mode(text: &str) -> String {
    text.lines()
        .filter(|line| !line.contains("ravel_ingest_"))
        .map(|line| format!("{}\n", line.replace("mode=\"all\"", "mode=\"query\"")))
        .collect()
}

#[test]
fn a_scrape_with_two_modes_needs_a_mode() {
    let mut case = Case::new();
    case.before += &as_query_mode(&case.before);
    case.after += &as_query_mode(&case.after);
    let message = case.refusal(&[]);
    assert!(
        message.contains("--before: the scrape holds the modes all, query; pick one with --mode"),
        "{message}"
    );
    let json = |mode| -> Value {
        serde_json::from_str(&stdout(&case.run(&["--json", "--mode", mode]))).expect("JSON")
    };
    assert_eq!(json("all"), golden());

    let query = json("query");
    assert_eq!(query["inputs"]["mode"], "query");
    assert_eq!(query["requests"]["total"], golden()["requests"]["total"]);
    assert_eq!(query["requests"]["idempotency_probe_gets"], Value::Null);
    assert_eq!(query["ingest_data_puts"], Value::Null);
    let rows = &query["unit_costs"]["per_billion_rows"];
    assert_eq!(rows["rows"], Value::Null);
    assert_eq!(rows["nanodollars"], Value::Null);
    assert_eq!(
        rows["reason"],
        "a query process runs no ingest and counts no row"
    );

    let message = case.refusal(&["--mode", "gateway"]);
    assert!(
        message.contains("no sample has mode \"gateway\"; the scrape holds all, query"),
        "{message}"
    );
}

#[test]
fn scrapes_of_two_modes_or_two_builds_are_refused() {
    let mut modes = Case::new();
    modes.after = as_query_mode(&modes.after);
    let message = modes.refusal(&[]);
    assert!(
        message.contains("--before is a scrape of mode \"all\" and --after of mode \"query\""),
        "{message}"
    );
    let mut builds = Case::new();
    builds
        .before
        .push_str("ravel_build_info{version=\"1\"} 1\n");
    builds.after.push_str("ravel_build_info{version=\"1\"} 1\n");
    assert_eq!(builds.json(), golden());
    builds.after = builds.after.replace("version=\"1\"", "version=\"2\"");
    let message = builds.refusal(&[]);
    assert!(
        message.contains(
            "--before has ravel_build_info{version=\"1\"}, --after has \
             ravel_build_info{version=\"2\"}"
        ),
        "{message}"
    );
}

#[test]
fn a_label_value_with_a_quote_a_comma_and_a_brace_is_read() {
    let mut case = Case::new();
    case.after.push_str(
        "ravel_query_queries_total{workload_class=\"a\\\"b,c}d{\",tenant_hash=\"other\",\
         mode=\"all\"} 6\n",
    );
    let queries = &case.json()["unit_costs"]["per_thousand_queries"];
    assert_eq!(
        queries["queries_by_workload_class"],
        json!({"a\"b,c}d{": 6, "background": 10, "interactive": 40})
    );
    assert_eq!(queries["queries"], 56);
}

#[test]
fn a_figure_that_does_not_fit_64_bits_ends_the_command() {
    let max = u64::MAX.to_string();
    for (series, what) in [
        (
            // Priced: 2^64 attempts at 5000 nanodollars.
            "ravel_store_attempts_total{mode=\"all\",op=\"put\",task=\"fold\",kind=\"whole\"}",
            "the request cost of a task",
        ),
        (
            // Not priced: the row fits, and its sum with the others does not.
            "ravel_store_bytes_total{mode=\"all\",op=\"put\",task=\"fold\"}",
            "the sum of the bytes",
        ),
    ] {
        let mut case = Case::new();
        case.after = with_value(&case.after, series, &max);
        let message = case.refusal(&[]);
        assert!(
            message.contains(&format!("{what} does not fit 64 bits")),
            "{message}"
        );
    }
}

/// A unit cost is only a quotient of figures that the report has anyway, so
/// one that does not fit is left out, with the reason.
#[test]
fn a_unit_cost_that_does_not_fit_64_bits_is_no_figure() {
    let mut case = Case::new();
    let rows = "ravel_ingest_buffered_items_total";
    case.after = unmoved(&case.before, &case.after, rows);
    let logs = format!("{rows}{{mode=\"all\",signal=\"logs\"}}");
    case.before = with_value(&case.before, &logs, "0");
    case.after = with_value(&case.after, &logs, "1");
    case.after = with_value(
        &case.after,
        "ravel_store_attempts_total{mode=\"all\",op=\"put\",task=\"ingest\",kind=\"whole\"}",
        "4000000000",
    );
    let report = case.json();
    let unit = &report["unit_costs"]["per_billion_rows"];
    assert_eq!(unit["rows"], 1);
    assert_eq!(unit["nanodollars"], Value::Null);
    assert_eq!(unit["reason"], "the figure does not fit 64 bits");
}

/// A live scrape can show a retry before the attempt it belongs to.
#[test]
fn more_retries_than_attempts_is_no_error() {
    let mut case = Case::new();
    case.after = with_value(
        &case.after,
        "ravel_store_retries_total{mode=\"all\",op=\"delete\",task=\"maintenance\"}",
        "5000",
    );
    let report = case.json();
    let row = report["requests"]["rows"]
        .as_array()
        .expect("rows")
        .iter()
        .find(|row| row["op"] == "delete")
        .expect("the delete row");
    assert_eq!(row["attempts"], 30);
    assert!(row["retries"].as_u64() > Some(30), "{row}");
}

#[test]
fn scrape_times_give_the_interval_when_both_scrapes_carry_them() {
    let stamped = |text: &str, ms: i64| -> String {
        text.lines()
            .map(|line| match line.starts_with('#') {
                true => format!("{line}\n"),
                false => format!("{line} {ms}\n"),
            })
            .collect()
    };
    let mut case = Case::new();
    case.before = stamped(&case.before, 1_798_500_000_000);
    case.after = stamped(&case.after, 1_798_500_060_000);
    let mut expected = golden();
    expected["inputs"]["before"]["scraped_at_unix_ms"] = json!(1_798_500_000_000_i64);
    expected["inputs"]["after"]["scraped_at_unix_ms"] = json!(1_798_500_060_000_i64);
    expected["inputs"]["interval_ms"] = json!(60_000);
    assert_eq!(case.json(), expected);
    let markdown = case.markdown();
    assert!(markdown.contains("- before: `before.prom`, scraped at Unix ms 1798500000000\n"));
    assert!(markdown.contains("- interval: 60000 ms\n"));

    case.after = stamped(&fixture("after.prom"), 1_798_499_999_999);
    let message = case.refusal(&[]);
    assert!(
        message.contains("--after was scraped before --before"),
        "{message}"
    );
}

/// With no transfer and no retrieval price, a byte is not priced, which is not
/// a cost of zero.
#[test]
fn bytes_without_a_price_are_not_priced() {
    let mut case = Case::new();
    case.profile = case.profile.replace(
        "retrieval_nanodollars_per_gib = 10000000",
        "retrieval_nanodollars_per_gib = 0",
    );
    let total = &case.json()["requests"]["total"];
    assert_eq!(total["byte_nanodollars"], Value::Null);
    assert_eq!(total["request_nanodollars"], 5_391_100);
    assert_eq!(total["nanodollars"], 5_391_100);
    // The two prices are added: 1 GiB of the scan at 3 nanodollars each.
    case.profile = case
        .profile
        .replace("_nanodollars_per_gib = 0", "_nanodollars_per_gib = 3");
    let report = case.json();
    let rows = report["requests"]["rows"].as_array().expect("rows");
    let scan = rows.iter().find(|row| row["task"] == "scan").expect("scan");
    assert_eq!(scan["byte_nanodollars"], 6);
}

/// The guide names every field of the report, and its example is cut from the
/// pinned one.
#[test]
fn the_guide_has_every_field_and_the_figures_of_the_fixture() {
    let guide = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/guides/inspecting-data.md");
    let guide = std::fs::read_to_string(guide).expect("the guide");
    let section = guide
        .split("\n## `cost ledger`\n")
        .nth(1)
        .expect("the section");
    // The example has headings of its own, so the end is the next command's.
    let section = section
        .split("\n## `sql explain`\n")
        .next()
        .expect("the section");

    fn fields(value: &Value, into: &mut std::collections::BTreeSet<String>) {
        match value {
            Value::Object(map) => {
                for (name, value) in map {
                    into.insert(name.clone());
                    // The keys below these are label values and prices.
                    let data = ["_by_", "_per_gib_month", "probe_gets", "profile"];
                    if name == "per_gib_month" || !data.iter().any(|part| name.contains(part)) {
                        fields(value, into);
                    }
                }
            }
            Value::Array(all) => all.iter().for_each(|value| fields(value, into)),
            _ => {}
        }
    }
    let mut names = std::collections::BTreeSet::new();
    fields(&golden(), &mut names);
    assert!(names.contains("queries_by_workload_class") && names.contains("complete"));
    for name in names {
        assert!(
            section.contains(&format!("`{name}`")),
            "{name} is not documented"
        );
    }

    let example = section.split("```markdown\n").nth(1).expect("an example");
    let example = example.split("```").next().expect("an example");
    let report = fixture("report.md");
    let mut compared = 0;
    for line in example.lines().filter(|l| !l.is_empty() && *l != "...") {
        assert!(
            report.lines().any(|l| l == line),
            "not in the report: {line}"
        );
        compared += 1;
    }
    assert!(
        compared > 20,
        "{compared} lines of the example were compared"
    );
}
