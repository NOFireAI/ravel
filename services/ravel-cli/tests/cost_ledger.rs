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
/// 10,000,000. Every printed cost is rounded down once, from its exact value.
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
    // A sum is rounded down after it is made. The byte costs of the four small
    // gets are 74,752 bytes * 10^7 / 2^30 = 696.2 together, and 695 as the sum
    // of the rounded rows.
    let total = &report["requests"]["total"];
    assert_eq!(1024 + 8192 + 65536, 74_752);
    assert_eq!(read(74_752), 696);
    assert_eq!(total["request_nanodollars"], 5_391_100);
    assert_eq!(total["byte_nanodollars"], 40_000_000 + 696);
    assert_eq!(total["nanodollars"], 5_391_100 + 40_000_000 + 696);
    assert_eq!(ingest + query + background + 400, 45_391_795);
    assert_eq!(report["background"]["nanodollars"], background);
    assert_eq!(report["apart"]["nanodollars"], 400);
    // 3 GETs * 400, in no total.
    assert_eq!(report["requests"]["control_plane"]["nanodollars"], 1_200);

    let units = &report["unit_costs"];
    // floor((requests + bytes * 10^7 / 2^30) * unit / count), cut once.
    let unit = |requests: u64, bytes: u64, unit: u128, count: u128| {
        let gib = u128::from(GIB);
        let cost = u128::from(requests) * gib + u128::from(bytes) * 10_000_000;
        cost * unit / (gib * count)
    };
    // Rows: 400,000 + 250,000 + 50,000.
    // (5,140,100 + 1024 * 10^7 / 2^30) * 10^9 / 700,000 = 7,343,013,623.9.
    assert_eq!(unit(5_140_100, 1024, 1_000_000_000, 700_000), 7_343_013_623);
    assert_eq!(units["per_billion_rows"]["of"]["nanodollars"], ingest);
    assert_eq!(units["per_billion_rows"]["rows_admitted"], 700_000);
    assert_eq!(units["per_billion_rows"]["nanodollars"], 7_343_013_623_u64);
    // Queries: 15 of a new tenant + 25 + 10 background.
    // (139,600 + (8192 + 65536 + 2^30) * 10^7 / 2^30) * 1000 / 50.
    let bytes = 8192 + 65536 + GIB;
    assert_eq!(unit(139_600, bytes, 1_000, 50), 202_805_732);
    assert_eq!(units["per_thousand_queries"]["of"]["nanodollars"], query);
    assert_eq!(units["per_thousand_queries"]["queries"], 50);
    assert_eq!(units["per_thousand_queries"]["nanodollars"], 202_805_732);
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

/// Each count that a store may not make, absent from both scrapes: the report
/// says so, and is otherwise the pinned one.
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
        case.before = without(&case.before, family);
        assert_eq!(case.json(), expected, "{family}");
    }
}

/// One series of a family that a store may not count, in one scrape alone.
#[test]
fn a_series_of_an_optional_family_in_one_scrape_only_is_named() {
    let without_series = |text: &str, series: &str| -> String {
        text.lines()
            .filter(|line| !line.starts_with(series))
            .map(|line| format!("{line}\n"))
            .collect()
    };
    for (family, _) in NOT_COUNTED {
        let series = format!("{family}{{mode=\"all\",op=\"get\",task=\"scan\"}}");
        let whole = Case::new();
        let before = Case {
            before: without_series(&whole.before, &series),
            ..Case::new()
        };
        let after = Case {
            after: without_series(&whole.after, &series),
            ..Case::new()
        };
        for (side, case) in [("--before", before), ("--after", after)] {
            let message = case.refusal(&["--json"]);
            let expected =
                format!("{side}: the series {series} is missing, and the other scrape has it");
            assert!(message.contains(&expected), "{message}");
        }
    }
}

const NO_ATTEMPTS: &str =
    "calls in this figure have no counted attempt, so their cost is not known";

/// A store that counts calls and no attempts, for the one row `probe` `get`:
/// that row, every sum with it and the query unit cost have no dollar figure.
/// Every other figure is the pinned one.
#[test]
fn calls_without_attempts_have_no_cost_in_either_form() {
    let mut case = Case::new();
    let series =
        "ravel_store_attempts_total{mode=\"all\",op=\"get\",task=\"probe\",kind=\"range\"}";
    case.before = with_value(&case.before, series, "0");
    case.after = with_value(&case.after, series, "0");

    let mut expected = golden();
    let no_cost = |figure: &mut Value| {
        for name in ["request_nanodollars", "byte_nanodollars", "nanodollars"] {
            if let Some(cost) = figure.get_mut(name) {
                *cost = Value::Null;
            }
        }
        figure["reason"] = json!(NO_ATTEMPTS);
    };
    let rows = expected["requests"]["rows"].as_array_mut().expect("rows");
    let row = rows
        .iter_mut()
        .find(|row| row["task"] == "probe")
        .expect("the probe row");
    row["attempts"] = json!(0);
    row["attempts_by_kind"] = json!({});
    no_cost(row);
    let total = &mut expected["requests"]["total"];
    total["attempts"] = json!(1426 - 16);
    total["attempts_by_kind"]["range"] = json!(256 - 16);
    no_cost(total);
    let queries = &mut expected["unit_costs"]["per_thousand_queries"];
    no_cost(queries);
    no_cost(&mut queries["of"]);
    queries["of"]["tasks"][2]["attempts"] = json!(0);
    no_cost(&mut queries["of"]["tasks"][2]);
    assert_eq!(case.json(), expected);

    let markdown = case.markdown();
    for line in [
        "| probe | get | 16 | 0 | 0 | - | 0 | - | 65536 | 0 | 65536 | not known | not known | \
         not known |"
            .to_string(),
        format!("The costs marked `not known` have no figure: {NO_ATTEMPTS}."),
    ] {
        assert!(markdown.lines().any(|l| l == line), "{line}\n{markdown}");
    }
    let total = markdown
        .lines()
        .find(|l| l.starts_with("| all | all | 1255"));
    let total = total.expect("the total row");
    assert!(
        total.ends_with("| not known | not known | not known |"),
        "{total}"
    );
    assert!(
        markdown.contains(&format!(
            "- Per 1,000 queries: no figure: {NO_ATTEMPTS}. Tasks: resolve, plan, probe, scan, \
             not known. Queries: 50 "
        )),
        "{markdown}"
    );
    assert!(markdown.contains("- Per billion rows: $7.343013623. "));
}

/// The background list says why it has no total.
#[test]
fn background_calls_without_attempts_have_no_total() {
    let mut case = Case::new();
    let series = "ravel_store_attempts_total{mode=\"all\",op=\"put\",task=\"fold\",kind=\"whole\"}";
    case.before = with_value(&case.before, series, "0");
    case.after = with_value(&case.after, series, "0");
    let background = &case.json()["background"];
    assert_eq!(background["nanodollars"], Value::Null);
    assert_eq!(background["reason"], NO_ATTEMPTS);
    assert_eq!(background["tasks"][0]["nanodollars"], 30_046_000);
    assert_eq!(background["tasks"][2]["nanodollars"], Value::Null);
    let markdown = case.markdown();
    assert!(
        markdown.contains(&format!(
            "- fold: not known, attempts 0\n- control: $0.000012000, attempts 7\n\
             - total: not known: {NO_ATTEMPTS}\n"
        )),
        "{markdown}"
    );
}

/// What each figure is over, and which way that moves it, in both forms.
#[test]
fn both_forms_say_what_the_figures_are_over() {
    let (json, markdown) = (golden(), fixture("report.md"));
    let units = &json["unit_costs"];
    let not_billed = json["not_measured"]
        .as_array()
        .expect("lines")
        .iter()
        .find(|line| line["item"] == "attempts the provider did not bill (5xx and unanswered)")
        .expect("the line on attempts not billed");
    for (field, text) in [
        (
            &units["per_thousand_queries"]["basis"],
            "The queries are those that completed and reported accounting. The cost includes the \
             requests of queries that failed, timed out or were cancelled, so the figure can read \
             high. A Flight SQL statement counts once when it is planned and once for each result \
             stream, also one that failed, so with Flight SQL the figure can read low. The \
             queries of alert rules are in the cost and not in the divisor.",
        ),
        (
            &units["per_billion_rows"]["basis"],
            "The rows are those that the shard buffers took, not committed rows. A row whose \
             flush later failed is counted, so the figure can read low. A row still buffered at \
             the second scrape is counted while its PUTs are not yet issued, so the figure can \
             read low. A row buffered before the first scrape and flushed after it is not counted \
             while its PUTs are, so the figure can read high.",
        ),
        (
            &json["pricing"]["rule"],
            "The request cost of a row is its attempts times the profile's price for the class \
             they bill in. Attempts and not calls: a retry is a request too. The request cost is \
             an upper bound: an attempt is counted before it is sent, so one that got a 5xx or no \
             answer is priced, and AWS does not bill a request that it answers with a 5xx, 503 \
             Slow Down included. It bills most 4xx. The bound is loosest under throttling. A \
             multipart abort is priced as a delete. The byte cost of a get is its payload bytes \
             times the profile's transfer and retrieval prices; other operations have none.",
        ),
        (
            &json["pricing"]["rounding"],
            "Costs are summed and divided exactly. Each printed cost is rounded down once, from \
             its exact value, to a whole nanodollar, so a printed sum can be higher than the sum \
             of the printed rows.",
        ),
        (
            &json["inputs"]["inventory"]["not_checked"],
            "The command cannot check that the inventory and the scrapes are of the same bucket \
             and the same time.",
        ),
        (
            &not_billed["reason"],
            "they are priced, because attempts are counted before they are sent, not by their answer",
        ),
    ] {
        assert_eq!(field, text);
        assert_eq!(markdown.matches(text).count(), 1, "{text}");
    }
}

/// The bound that the help states: a file at it is read, and refused for what
/// is in it, and a file one byte above it is refused for its size.
#[test]
fn a_scrape_file_above_64_mib_is_refused() {
    let dir = tempfile::tempdir().expect("temp dir");
    for name in ["before.prom", "after.prom", "profile.toml"] {
        std::fs::copy(fixtures().join(name), dir.path().join(name)).expect("copy an input");
    }
    let sized = |name: &str, bytes: u64| {
        let file = std::fs::File::create(dir.path().join(name)).expect("create");
        file.set_len(bytes).expect("a sparse file");
        let output = ledger(dir.path(), &[]);
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert!(output.stdout.is_empty());
        String::from_utf8(output.stderr).expect("UTF-8 message")
    };
    let limit = 64 << 20;
    let message = sized("after.prom", limit);
    assert!(
        message.contains("--after: the last line has no"),
        "{message}"
    );
    let too_large = "the file is larger than 64 MiB, the most a scrape may have";
    let message = sized("after.prom", limit + 1);
    assert!(
        message.contains(&format!("--after: {too_large}")),
        "{message}"
    );
    let message = sized("before.prom", limit + 1);
    assert!(
        message.contains(&format!("--before: {too_large}")),
        "{message}"
    );

    let help = ledger(dir.path(), &["--help"]);
    assert_eq!(stdout(&help).matches("64 MiB").count(), 3);
}

/// A scrape that was saved with CRLF line ends gives the pinned report.
#[test]
fn crlf_line_ends_change_no_figure() {
    let mut case = Case::new();
    case.before = case.before.replace('\n', "\r\n");
    case.after = case.after.replace('\n', "\r\n");
    assert_eq!(case.json(), golden());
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

/// Version 2 is `store inventory --with-deletion-state`. It moves objects
/// between the state rows, and the total the ledger prices is the same.
#[test]
fn an_inventory_with_the_deletion_state_gives_the_same_ledger() {
    let mut case = Case::new();
    let plain = case.json();
    let whole = fixture("inventory.json");
    case.inventory = Some(whole.replace("\"report_version\": 1", "\"report_version\": 2"));
    assert_ne!(case.inventory, Some(whole));
    assert_eq!(case.json(), plain);
}

#[test]
fn an_inventory_that_contradicts_itself_is_refused() {
    let whole = fixture("inventory.json");
    for (from, to, problem) in [
        (
            "\"report_version\": 1",
            "\"report_version\": 3",
            "report_version 3",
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
    assert_eq!(rows["rows_admitted"], 0);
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
    assert_eq!(rows["rows_admitted"], Value::Null);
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
    assert_eq!(unit["rows_admitted"], 1);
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

// The bill. The window is the first three hours of 2026-12-28. The Amazon S3
// request rows of the fixture delivery begin an hour before it and end at 01:00
// of the next day. A request row of another product ends two hours later.

const FROM: &str = "2026-12-28T00:00:00Z";
const TO: &str = "2026-12-28T03:00:00Z";
const OTHER_PRODUCT: &str = ",AmazonCloudFront,EUC1-Requests-Tier2,";
const CONTRIBUTOR: &str = "tier2:2:store qualify, run from the operator's shell";

fn bill_args<'a>(tier1: &'a str, tier2: &'a str) -> Vec<&'a str> {
    vec![
        "--bill",
        "bill.csv",
        "--bill-bucket",
        "ravel-cost-fixture",
        "--bill-from",
        FROM,
        "--bill-to",
        TO,
        "--bill-band-tier1",
        tier1,
        "--bill-band-tier2",
        tier2,
    ]
}

/// The arguments of the pinned reports.
fn pinned_bill_args() -> Vec<&'static str> {
    let mut args = bill_args("-10..0", "0..5");
    args.extend(["--bill-contributor", CONTRIBUTOR]);
    args.extend(["--inventory", "inventory.json"]);
    args
}

/// The arguments with the value of `name` replaced.
fn with_arg<'a>(mut args: Vec<&'a str>, name: &str, value: &'a str) -> Vec<&'a str> {
    let at = args.iter().position(|arg| *arg == name);
    args[at.expect("the argument") + 1] = value;
    args
}

/// Run on the fixture scrapes with `bill` as the file `bill.csv`.
fn ledger_with_bill(bill: &[u8], args: &[&str]) -> Output {
    let dir = tempfile::tempdir().expect("temp dir");
    for name in [
        "before.prom",
        "after.prom",
        "profile.toml",
        "inventory.json",
    ] {
        std::fs::copy(fixtures().join(name), dir.path().join(name)).expect("copy an input");
    }
    std::fs::write(dir.path().join("bill.csv"), bill).expect("write the bill");
    ledger(dir.path(), args)
}

/// The message of a refused bill, which prints no report.
fn bill_refusal(bill: &str, args: &[&str]) -> String {
    let output = ledger_with_bill(bill.as_bytes(), args);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "a refused run prints no report");
    String::from_utf8(output.stderr).expect("UTF-8 message")
}

/// The message of arguments that clap refuses.
fn usage_error(args: &[&str]) -> String {
    let output = ledger(&fixtures(), args);
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    assert!(output.stdout.is_empty());
    String::from_utf8(output.stderr).expect("UTF-8 message")
}

fn bill_golden() -> Value {
    serde_json::from_str(&fixture("bill-report.json")).expect("the pinned report")
}

/// The figures of the pinned reports are computed by hand in
/// [`the_bill_figures_of_the_fixture_are_the_ones_computed_by_hand`].
#[test]
fn the_binary_prints_both_forms_of_the_bill_report() {
    let args = pinned_bill_args();
    let markdown = stdout(&ledger(&fixtures(), &args));
    let json = stdout(&ledger(&fixtures(), &[&args[..], &["--json"]].concat()));
    if std::env::var_os("RAVEL_UPDATE_COST_LEDGER").is_some() {
        std::fs::write(fixtures().join("bill-report.md"), &markdown).expect("write");
        std::fs::write(fixtures().join("bill-report.json"), &json).expect("write");
    }
    assert_eq!(markdown, fixture("bill-report.md"));
    assert_eq!(json, fixture("bill-report.json"));

    // Nothing but the bill and the version differs from a report without one.
    let (mut with, without) = (bill_golden(), golden());
    assert_eq!(with["report_version"], 2);
    with["report_version"] = json!(1);
    with["bill"] = without["bill"].clone();
    assert_eq!(with, without);
    let head = |text: &str| text.split("\n## Bill\n").next().map(str::to_string);
    assert_eq!(head(&markdown), head(&fixture("report.md")));
    assert!(!markdown.contains("no bill joined"));
}

/// Every figure of both tiers. A billed tier 1 request costs 5400 nanodollars
/// and a tier 2 request 430; the profile prices them at 5000 and 400.
#[test]
fn the_bill_figures_of_the_fixture_are_the_ones_computed_by_hand() {
    let output = ledger(
        &fixtures(),
        &[&pinned_bill_args()[..], &["--json"]].concat(),
    );
    let report: Value = serde_json::from_slice(&output.stdout).expect("a JSON report");
    let bill = &report["bill"];
    let operation = |name: &str, billed: i64, counted: i64, price: i64| {
        json!({
            "operation": name,
            "billed_requests": billed,
            "counted_attempts": counted,
            "difference_requests": billed - counted,
            "billed_nanodollars": billed * price,
        })
    };
    let named = |name: &str, requests: i64, price: i64| {
        json!({
            "operation": name,
            "requests": requests,
            "billed_nanodollars": requests * price,
        })
    };

    // Hours 0, 1 and 2. PutObject: 400 + 309 + 300 billed; 1010 ingest + 4
    // compaction + 3 fold counted. ListBucket: 8 + 8 + 7 billed; 7 maintenance
    // + 10 resolve + 2 control (delimited) counted. CompleteMultipartUpload has
    // attempts and no row.
    let tier1 = &bill["tiers"][0];
    assert_eq!(tier1["tier"], "tier1");
    assert_eq!(
        tier1["operations"],
        json!([
            operation("PutObject", 1009, 1017, 5400),
            operation("InitiateMultipartUpload", 2, 2, 5400),
            operation("UploadPart", 10, 10, 5400),
            operation("CompleteMultipartUpload", 0, 2, 5400),
            operation("ListBucket", 23, 19, 5400),
        ])
    );
    assert_eq!(
        tier1["named_by_bill"],
        json!({
            "requests": 4,
            "billed_nanodollars": 4 * 5400,
            "operations": [named("ListMultipartUploads", 4, 5400)],
        })
    );
    assert_eq!(
        tier1["named_by_caller"],
        json!({"requests": 0, "contributors": []})
    );
    // 1009 + 2 + 10 + 0 + 23 + 4.
    assert_eq!(tier1["billed_requests"], 1048);
    // 1017 + 2 + 10 + 2 + 19.
    assert_eq!(tier1["counted_attempts"], 1050);
    // 1048 - 1050.
    assert_eq!(tier1["residual_requests"], -2);
    // -2 - 4 - 0.
    assert_eq!(tier1["unexplained_requests"], -6);
    assert_eq!(tier1["band"], json!({"from": -10, "to": 0, "inside": true}));
    // 1048 * 5400, 1050 * 5000, and their difference.
    assert_eq!(tier1["billed_nanodollars"], 5_659_200);
    assert_eq!(tier1["priced_nanodollars"], 5_250_000);
    assert_eq!(tier1["difference_nanodollars"], 409_200);

    // GetObject: 140 + 103 + 100 billed; 50 ingest + 65 compaction + 8 plan +
    // 16 probe + 200 scan + 1 harness counted. HeadObject: 7 billed, 5 of
    // control counted.
    let tier2 = &bill["tiers"][1];
    assert_eq!(tier2["tier"], "tier2");
    assert_eq!(
        tier2["operations"],
        json!([
            operation("GetObject", 343, 340, 430),
            operation("HeadObject", 7, 5, 430),
        ])
    );
    // ReadLocation: 8 + 8.
    assert_eq!(
        tier2["named_by_bill"],
        json!({
            "requests": 24,
            "billed_nanodollars": 24 * 430,
            "operations": [
                named("ReadBucketPolicy", 8, 430),
                named("ReadLocation", 16, 430),
            ],
        })
    );
    assert_eq!(
        tier2["named_by_caller"],
        json!({
            "requests": 2,
            "contributors": [
                {"text": "store qualify, run from the operator's shell", "requests": 2},
            ],
        })
    );
    // 343 + 7 + 24.
    assert_eq!(tier2["billed_requests"], 374);
    // 340 + 5.
    assert_eq!(tier2["counted_attempts"], 345);
    // 374 - 345.
    assert_eq!(tier2["residual_requests"], 29);
    // 29 - 24 - 2.
    assert_eq!(tier2["unexplained_requests"], 3);
    assert_eq!(tier2["band"], json!({"from": 0, "to": 5, "inside": true}));
    // 374 * 430, 345 * 400, and their difference.
    assert_eq!(tier2["billed_nanodollars"], 160_820);
    assert_eq!(tier2["priced_nanodollars"], 138_000);
    assert_eq!(tier2["difference_nanodollars"], 22_820);

    // 30 deletes and 1 abort; with both tiers these are all the attempts.
    assert_eq!(bill["attempts_in_no_tier"], 31);
    assert_eq!(1050 + 345 + 31, 1426);
    assert_eq!(report["requests"]["total"]["attempts"], 1426);

    // 6 + 10 + 5 rows of the three hours, and 31 rows in the file. One of the two
    // rows of another product has the bucket as its resource id, in the window.
    assert_eq!(
        bill["rows"],
        json!({
            "kept": 21,
            "other_products": 2,
            "other_buckets": 3,
            "no_bucket": 1,
            "outside_window": 2,
            "other_line_item_types": {"Credit": 1, "Tax": 1},
        })
    );
    assert_eq!(bill["files"], json!([{"file": "bill.csv", "rows": 31}]));
    assert_eq!(bill["earliest_usage_start"], "2026-12-27T23:00:00Z");
    assert_eq!(bill["latest_usage_end"], "2026-12-29T01:00:00Z");
    // 2 * 20.9 is 41.8 nanodollars, cut once. 322,191.78 of storage.
    let not_joined = |usage_type: &str, operation: &str, amount: &str, unit: &str, cost: i64| {
        json!({
            "usage_type": usage_type,
            "operation": operation,
            "amount": amount,
            "pricing_unit": unit,
            "billed_nanodollars": cost,
            "reason": null,
        })
    };
    // 6 * 1000 nanodollars. The requests are in no tier: the sums above do not
    // have them.
    let mut infrequent = not_joined(
        "EUC1-Requests-SIA-Tier2",
        "GetObject",
        "6",
        "Requests",
        6000,
    );
    infrequent["reason"] = json!(
        "The server does not know the storage class of an object, so its attempts on objects of \
         this class are counted in tier 1 or tier 2."
    );
    assert_eq!(
        bill["not_joined"]["rows"],
        json!([
            not_joined("EUC1-DataTransfer-In-Bytes", "PutObject", "0.915", "GB", 0),
            not_joined(
                "EUC1-DataTransfer-Out-Bytes",
                "GetObject",
                "0.00000046",
                "GB",
                41
            ),
            infrequent,
            not_joined(
                "EUC1-TimedStorage-ByteHrs",
                "StandardStorage",
                "0.0131506849",
                "GB-Mo",
                322_191
            ),
        ])
    );
}

#[test]
fn a_gzip_copy_of_the_bill_gives_the_same_report() {
    use std::io::Write;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder
        .write_all(fixture("bill.csv").as_bytes())
        .expect("compress");
    let gzip = encoder.finish().expect("compress");
    let output = ledger_with_bill(&gzip, &pinned_bill_args());
    assert_eq!(stdout(&output), fixture("bill-report.md"));
}

/// Two files of one delivery add up, and their columns may differ in order.
#[test]
fn a_delivery_in_two_files_gives_the_same_tiers() {
    let whole = fixture("bill.csv");
    let lines: Vec<&str> = whole.lines().collect();
    let (header, rows) = lines.split_first().expect("a header");
    let (first, second) = rows.split_at(12);
    let first = [&[*header], first].concat().join("\n");
    // The first column goes to the end.
    let second: String = [&[*header], second]
        .concat()
        .iter()
        .map(|line| {
            let (column, rest) = line.split_once(',').expect("columns");
            format!("{rest},{column}\n")
        })
        .collect();
    let dir = tempfile::tempdir().expect("temp dir");
    for name in [
        "before.prom",
        "after.prom",
        "profile.toml",
        "inventory.json",
    ] {
        std::fs::copy(fixtures().join(name), dir.path().join(name)).expect("copy an input");
    }
    std::fs::write(dir.path().join("bill.csv"), first).expect("write");
    std::fs::write(dir.path().join("second.csv"), second).expect("write");
    let mut args = pinned_bill_args();
    args.extend(["--bill", "second.csv", "--json"]);
    let report: Value = serde_json::from_str(&stdout(&ledger(dir.path(), &args))).expect("JSON");
    let mut expected = bill_golden();
    expected["bill"]["files"] = json!([
        {"file": "bill.csv", "rows": 12},
        {"file": "second.csv", "rows": 19},
    ]);
    assert_eq!(report, expected);

    let args = [&pinned_bill_args()[..], &["--bill", "./bill.csv"]].concat();
    let message = bill_refusal(&whole, &args);
    assert!(
        message.contains("the file has the rows of bill.csv, which would be counted twice"),
        "{message}"
    );
}

/// The unexplained residuals without a contributor are -6 and 5.
#[test]
fn a_residual_outside_its_band_fails_after_the_report() {
    let bill = fixture("bill.csv");
    let run = |tier1: &str, tier2: &str, extra: &[&str]| {
        let args = [&bill_args(tier1, tier2)[..], extra].concat();
        ledger_with_bill(bill.as_bytes(), &args)
    };
    let inside = run("-6..-6", "5..5", &[]);
    assert!(stdout(&inside).contains("-6 requests, inside the band -6..-6\n"));

    for (tier1, tier2, tier, figure, band, explained) in [
        ("-5..0", "5..5", "tier1", "-6", "-5..0", "tier1:-1:one 503"),
        ("-9..-7", "5..5", "tier1", "-6", "-9..-7", "tier1:1:one"),
        ("-6..-6", "6..9", "tier2", "5", "6..9", "tier2:-1:one 503"),
        ("-6..-6", "-3..4", "tier2", "5", "-3..4", "tier2:1:one"),
    ] {
        let output = run(tier1, tier2, &[]);
        assert_eq!(output.status.code(), Some(1), "{tier} {band}");
        let message = String::from_utf8_lossy(&output.stderr);
        let expected = format!(
            "the unexplained residual of {tier} is {figure} requests, outside its band {band}"
        );
        assert!(message.contains(&expected), "{message}");
        assert_eq!(message.matches("unexplained residual").count(), 1);
        let report = String::from_utf8(output.stdout).expect("UTF-8 output");
        assert!(report.starts_with("# Cost ledger\n"));
        assert!(
            report.contains(&format!("{figure} requests, outside the band {band}\n")),
            "{report}"
        );
        // The last section is there, so the report is whole.
        assert!(report.contains("\n### How to read the residuals\n"));
        assert!(report.ends_with("is not final.\n"));

        let output = run(tier1, tier2, &["--json"]);
        assert_eq!(output.status.code(), Some(1));
        let report: Value = serde_json::from_slice(&output.stdout).expect("a whole JSON report");
        let at = usize::from(tier == "tier2");
        assert_eq!(report["bill"]["tiers"][at]["band"]["inside"], false);
        assert_eq!(report["bill"]["tiers"][1 - at]["band"]["inside"], true);

        stdout(&run(tier1, tier2, &["--bill-contributor", explained]));
    }

    let both = run("0..0", "0..0", &[]);
    let message = String::from_utf8_lossy(&both.stderr);
    assert!(
        message.contains("outside its band 0..0; the unexplained residual of tier2 is 5"),
        "{message}"
    );
}

#[test]
fn a_bill_argument_without_bill_and_a_bill_without_its_arguments_are_refused() {
    for (name, value) in [
        ("--bill-bucket", "b"),
        ("--bill-from", FROM),
        ("--bill-to", TO),
        ("--bill-band-tier1", "0..0"),
        ("--bill-band-tier2", "0..0"),
        ("--bill-contributor", "tier1:1:text"),
    ] {
        let message = usage_error(&[name, value]);
        assert!(
            message.contains("required arguments were not provided:\n")
                && message.contains("\n  --bill <FILE>\n"),
            "{name}: {message}"
        );
    }
    let whole = bill_args("0..0", "0..0");
    for at in (2..whole.len()).step_by(2) {
        let mut args = whole.clone();
        args.drain(at..at + 2);
        let message = usage_error(&args);
        assert!(
            message.contains(&format!("were not provided:\n  {} <", whole[at])),
            "{message}"
        );
    }
}

#[test]
fn a_bill_argument_that_cannot_be_read_is_refused() {
    for (name, value, problem) in [
        (
            "--bill-from",
            "2026-12-28T00:30:00Z",
            "2026-12-28T00:30:00Z is not on a whole UTC hour",
        ),
        (
            "--bill-to",
            "2026-12-28T03:00:00.001Z",
            "is not on a whole UTC hour",
        ),
        // On the hour where it was written, and not in UTC.
        (
            "--bill-to",
            "2026-12-28T03:00:00+05:30",
            "is not on a whole UTC hour",
        ),
        ("--bill-from", "2026-12-28", "invalid RFC 3339 timestamp"),
        ("--bill-band-tier1", "3..2", "3 is above 2"),
        ("--bill-band-tier2", "-1..-2", "-1 is above -2"),
        ("--bill-band-tier1", "5", "a band is LO..HI"),
        (
            "--bill-band-tier1",
            "0..1.5",
            "\"1.5\" is not a whole number of requests",
        ),
    ] {
        let message = usage_error(&with_arg(bill_args("0..0", "0..0"), name, value));
        assert!(message.contains(problem), "{message}");
    }
    for (value, problem) in [
        ("tier1:5", "a contributor is TIER:COUNT:TEXT"),
        ("tier3:5:text", "\"tier3\" is neither tier1 nor tier2"),
        (
            "tier1:5.0:text",
            "\"5.0\" is not a whole number of requests",
        ),
        ("tier1:5: ", "the text is empty"),
    ] {
        let args = [
            &bill_args("0..0", "0..0")[..],
            &["--bill-contributor", value],
        ]
        .concat();
        let message = usage_error(&args);
        assert!(message.contains(problem), "{message}");
    }
}

#[test]
fn a_bill_that_cannot_be_joined_is_refused() {
    let whole = fixture("bill.csv");
    let args = || bill_args("-10..0", "0..5");
    let refused = |bill: &str, args: &[&str], problem: &str| {
        let message = bill_refusal(bill, args);
        assert!(message.contains(problem), "{problem}\n{message}");
    };
    // The Amazon S3 request rows end at 01:00 of 2026-12-29.
    let to = |time| with_arg(args(), "--bill-to", time);
    stdout(&ledger_with_bill(
        whole.as_bytes(),
        &with_arg(to("2026-12-29T01:00:00Z"), "--bill-band-tier2", "0..16"),
    ));
    refused(
        &whole,
        &to("2026-12-29T02:00:00Z"),
        "the latest Amazon S3 request row of tier 1 or 2 in the files, of any bucket, ends at \
         2026-12-29T01:00:00Z and --bill-to is 2026-12-29T02:00:00Z, so the delivery may not hold the window yet",
    );
    for time in [FROM, "2026-12-27T23:00:00Z"] {
        refused(
            &whole,
            &to(time),
            &format!("--bill-from 2026-12-28T00:00:00Z is not before --bill-to {time}"),
        );
    }
    refused(
        &whole,
        &with_arg(args(), "--bill-bucket", "ravel-cost-fixtures"),
        "no Amazon S3 row of the export has the bucket \"ravel-cost-fixtures\"",
    );

    // Line 3 is the first row of the window: 400.0 PutObject for 0.00216.
    for (from, to, problem) in [
        (
            ",400.0,",
            ",12.5,",
            "line 3: line_item_usage_amount is \"12.5\": a count of requests is a whole number",
        ),
        (",400.0,", ",-1.0,", "a count of requests is not negative"),
        (
            ",400.0,",
            ",18446744073709551616.0,",
            "the count does not fit 64 bits",
        ),
        (
            ",0.00216,",
            ",2.16E-19,",
            "line 3: line_item_unblended_cost is \"2.16E-19\": finer than 10^-18",
        ),
        (
            ",0.00216,",
            ",1E30,",
            "out of the range that the ledger adds up",
        ),
        (",0.00216,", ",free,", "\"free\": not a decimal number"),
        (
            ",0.00216,USD,",
            ",0.00216,EUR,",
            "line 3: line_item_currency_code is \"EUR\": the ledger is in USD",
        ),
    ] {
        assert_eq!(whole.matches(from).count(), 1, "{from}");
        refused(&whole.replace(from, to), &args(), problem);
    }
    let daily = whole.replacen(
        "2026-12-28T01:00:00.000Z,AmazonS3",
        "2026-12-29T00:00:00.000Z,AmazonS3",
        1,
    );
    refused(&daily, &args(), "does not lie in one hour");

    for column in [
        "line_item_line_item_type",
        "line_item_usage_start_date",
        "line_item_usage_end_date",
        "line_item_product_code",
        "line_item_usage_type",
        "line_item_operation",
        "line_item_resource_id",
        "line_item_usage_amount",
        "line_item_unblended_cost",
        "line_item_currency_code",
        "pricing_unit",
    ] {
        refused(
            &whole.replacen(column, "another", 1),
            &args(),
            &format!("the export has no column {column}"),
        );
    }
    refused(
        &whole,
        &with_arg(args(), "--bill", "absent.csv"),
        "cannot use --bill absent.csv",
    );
}

/// The last row of the fixture as a tax: the request rows then end at 04:00, a
/// storage row ends at 00:00 of the next day and the tax at 01:00 of it.
#[test]
fn only_a_request_row_says_that_the_window_is_delivered() {
    let whole = fixture("bill.csv");
    let (rows, last) = whole.trim_end().rsplit_once('\n').expect("rows");
    assert!(last.contains(",Usage,2026-12-29T00:00:00.000Z,2026-12-29T01:00:00.000Z,"));
    assert!(last.contains(",Requests-Tier2,"));
    let bill = format!("{rows}\n{}\n", last.replace(",Usage,", ",Tax,"));
    let to = |time| with_arg(bill_args("-10..0", "0..16"), "--bill-to", time);
    let message = bill_refusal(&bill, &to("2026-12-28T07:00:00Z"));
    assert!(
        message.contains(
            "the latest Amazon S3 request row of tier 1 or 2 in the files, of any bucket, ends at \
             2026-12-28T04:00:00Z and --bill-to is 2026-12-28T07:00:00Z, so the delivery may not hold the window yet"
        ),
        "{message}"
    );
    stdout(&ledger_with_bill(
        bill.as_bytes(),
        &to("2026-12-28T04:00:00Z"),
    ));

    let bill: String = whole
        .lines()
        .filter(|line| {
            !line.contains(",Usage,")
                || !line.contains("Requests-Tier")
                || line.contains(OTHER_PRODUCT)
        })
        .map(|line| format!("{line}\n"))
        .collect();
    assert_eq!(bill.lines().count(), 11, "the header and 10 rows\n{bill}");
    assert_eq!(bill.matches(OTHER_PRODUCT).count(), 2);
    let message = bill_refusal(&bill, &bill_args("-10..0", "0..5"));
    assert!(
        message.contains("the files hold no Amazon S3 request row of tier 1 or 2, of any bucket"),
        "{message}"
    );
}

/// The Amazon S3 request rows of the fixture end at 01:00 of 2026-12-29 and start
/// at 23:00 of 2026-12-27. A request row of another product beyond either end
/// does not move it.
#[test]
fn a_request_row_of_another_product_does_not_deliver_the_window() {
    let bill = fixture("bill.csv");
    let later = "2026-12-29T02:00:00.000Z,2026-12-29T03:00:00.000Z,AmazonCloudFront,\
                 EUC1-Requests-Tier2,";
    assert_eq!(bill.matches(later).count(), 1);
    let args = |name, time| with_arg(bill_args("-1000..1000", "-1000..1000"), name, time);
    let message = bill_refusal(&bill, &args("--bill-to", "2026-12-29T03:00:00Z"));
    assert!(
        message.contains("of any bucket, ends at 2026-12-29T01:00:00Z and --bill-to is"),
        "{message}"
    );
    let earlier = later
        .replace("2026-12-29T02:", "2026-12-27T20:")
        .replace("2026-12-29T03:", "2026-12-27T21:");
    let bill = bill.replace(later, &earlier);
    let message = bill_refusal(&bill, &args("--bill-from", "2026-12-27T20:00:00Z"));
    assert!(
        message.contains("of any bucket, starts at 2026-12-27T23:00:00Z and --bill-from is"),
        "{message}"
    );
}

/// A row of another product with the bucket as its resource id does not say that
/// the export holds the bucket.
#[test]
fn a_bucket_that_only_another_product_names_is_refused() {
    let bill = fixture("bill.csv").replace(
        ",AmazonCloudFront,EUC1-Requests-Tier2,GetObject,ravel-cost-fixture,",
        ",AmazonCloudFront,EUC1-Requests-Tier2,GetObject,only-elsewhere,",
    );
    assert_eq!(bill.matches(",only-elsewhere,").count(), 1);
    let args = with_arg(
        bill_args("-2000..2000", "-2000..2000"),
        "--bill-bucket",
        "only-elsewhere",
    );
    let message = bill_refusal(&bill, &args);
    assert!(
        message.contains("no Amazon S3 row of the export has the bucket \"only-elsewhere\""),
        "{message}"
    );
}

/// The first Amazon S3 request row of the fixture starts at 23:00 of 2026-12-27.
#[test]
fn a_window_does_not_start_before_the_first_request_row() {
    let bill = fixture("bill.csv");
    // 50 more PutObject than in the window of the pinned reports: -6 + 50.
    let from = |time| with_arg(bill_args("44..44", "5..5"), "--bill-from", time);
    stdout(&ledger_with_bill(
        bill.as_bytes(),
        &from("2026-12-27T23:00:00Z"),
    ));
    let message = bill_refusal(&bill, &from("2026-12-27T22:00:00Z"));
    assert!(
        message.contains(
            "the earliest Amazon S3 request row of tier 1 or 2 in the files, of any bucket, starts at \
             2026-12-27T23:00:00Z and --bill-from is 2026-12-27T22:00:00Z, so a file of an earlier period may be missing"
        ),
        "{message}"
    );
}

/// An empty rate, a cost, an amount and a currency of another bucket and the
/// times of a credit and of another product are not read, so the report is the
/// pinned one.
#[test]
fn a_value_that_the_join_does_not_use_cannot_refuse_the_bill() {
    let mut bill = fixture("bill.csv");
    for (from, to, rows) in [
        (",400.0,0.0000054,", ",400.0,,", 1),
        (",140.0,0.00000043,", ",140.0,odd,", 1),
        (",0.241065,USD,", ",free,,", 1),
        (",other-bucket,144.0,", ",other-bucket,,", 2),
        (
            ",Credit,2026-12-28T01:00:00.000Z,2026-12-28T02:00:00.000Z,",
            ",Credit,,,",
            2,
        ),
        (
            ",2026-12-29T02:00:00.000Z,2026-12-29T03:00:00.000Z,AmazonCloudFront,",
            ",,,AmazonCloudFront,",
            1,
        ),
    ] {
        assert_eq!(bill.matches(from).count(), rows, "{from}");
        bill = bill.replace(from, to);
    }
    let output = ledger_with_bill(bill.as_bytes(), &pinned_bill_args());
    assert_eq!(stdout(&output), fixture("bill-report.md"));
}

/// The bound that the help states. The unit tests have a file at a bound, and
/// a gzip one above it.
#[test]
fn a_bill_file_above_256_mib_is_refused() {
    let dir = tempfile::tempdir().expect("temp dir");
    for name in ["before.prom", "after.prom", "profile.toml"] {
        std::fs::copy(fixtures().join(name), dir.path().join(name)).expect("copy an input");
    }
    let file = std::fs::File::create(dir.path().join("bill.csv")).expect("create");
    file.set_len((256 << 20) + 1).expect("a sparse file");
    let output = ledger(dir.path(), &bill_args("0..0", "0..0"));
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty());
    let message = String::from_utf8(output.stderr).expect("UTF-8 message");
    assert!(
        message.contains("the file is larger than 256 MiB after decompression"),
        "{message}"
    );
}

/// An attempt that the table of billed operations has no row for is refused
/// with a bill, and priced without one.
#[test]
fn attempts_that_map_to_no_billed_operation_are_refused() {
    let mut case = Case::new();
    case.after.push_str(
        "ravel_store_attempts_total{mode=\"all\",op=\"head\",task=\"scan\",kind=\"range\"} 3\n",
    );
    stdout(&case.run(&[]));
    let bill = fixtures().join("bill.csv");
    let args = with_arg(
        bill_args("-10..0", "0..5"),
        "--bill",
        bill.to_str().expect("a UTF-8 path"),
    );
    let message = case.refusal(&args);
    assert!(
        message.contains("the scrapes count 3 attempts of op \"head\" and kind \"range\""),
        "{message}"
    );
}

#[test]
fn a_window_is_checked_against_scrapes_that_carry_a_time() {
    let stamped = |text: &str, ms: i64| -> String {
        text.lines()
            .map(|line| match line.starts_with('#') {
                true => format!("{line}\n"),
                false => format!("{line} {ms}\n"),
            })
            .collect()
    };
    // 00:00 of 2026-12-28.
    let from = 1_798_416_000_000;
    let hour = 3_600_000;
    let bill = fixtures().join("bill.csv");
    let args = with_arg(
        bill_args("-10..0", "0..5"),
        "--bill",
        bill.to_str().expect("a UTF-8 path"),
    );
    let run = |before: i64, after: Option<i64>| {
        let mut case = Case::new();
        case.before = stamped(&case.before, before);
        if let Some(after) = after {
            case.after = stamped(&case.after, after);
        }
        case
    };
    let checked = stdout(&run(from, Some(from + 3 * hour - 1)).run(&args));
    assert!(checked.contains("Both scrapes were taken in the window.\n"));
    let unchecked = stdout(&run(from - 1, None).run(&args));
    assert!(unchecked.contains(
        "The window was not checked against the scrapes, because a scrape carries no time.\n"
    ));
    for (case, side) in [
        (run(from - 1, Some(from)), "--before"),
        (run(from, Some(from + 3 * hour)), "--after"),
    ] {
        let message = case.refusal(&args);
        assert!(
            message.contains(&format!("{side} was scraped at Unix ms ")),
            "{message}"
        );
        assert!(
            message.contains(
                "outside the window of --bill-from 2026-12-28T00:00:00Z and --bill-to \
                 2026-12-28T03:00:00Z"
            ),
            "{message}"
        );
    }
}

/// Text of a bill or of the caller does not break the Markdown.
#[test]
fn text_from_outside_stays_in_its_cell() {
    let bill = fixture("bill.csv").replace("ListMultipartUploads", "\"a|b\nc\"");
    let mut args = bill_args("-10..0", "0..5");
    args.extend(["--bill-contributor", "tier1:0:one\n## two: three"]);
    let report = stdout(&ledger_with_bill(bill.as_bytes(), &args));
    assert!(report.contains("| a\\|b c | 4 | no attempt maps to it | named by the bill |"));
    assert!(report.contains("\n  - 0: one ## two: three\n"));
}

#[test]
fn the_help_and_the_reference_have_every_bill_argument() {
    let help = stdout(&ledger(&fixtures(), &["--help"]));
    let reference =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/reference/ravel-cli-flags.md");
    let reference = std::fs::read_to_string(reference).expect("the reference");
    for argument in [
        "--bill <FILE>",
        "--bill-bucket <NAME>",
        "--bill-from <TIME>",
        "--bill-to <TIME>",
        "--bill-band-tier1 <LO..HI>",
        "--bill-band-tier2 <LO..HI>",
        "--bill-contributor <TIER:COUNT:TEXT>",
    ] {
        assert_eq!(help.matches(argument).count(), 1, "{argument}\n{help}");
        let name = argument.split(' ').next().expect("a name");
        assert_eq!(
            reference.matches(&format!("\n| `{name}` |")).count(),
            1,
            "{name}"
        );
    }
    assert!(help.contains("256 MiB after decompression"));
}

/// As for the report without a bill: every field of the `bill` object is in the
/// guide, and the example of the guide is cut from the pinned report.
#[test]
fn the_guide_has_every_field_and_statement_of_the_bill() {
    let guide = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/guides/inspecting-data.md");
    let guide = std::fs::read_to_string(guide).expect("the guide");
    let section = guide
        .split("\n### Joining a bill\n")
        .nth(1)
        .expect("the section");
    let section = section
        .split("\n### Fields of the JSON form\n")
        .next()
        .expect("the section");
    let table = guide
        .split("\n### Fields of the JSON form\n")
        .nth(1)
        .and_then(|rest| rest.split("\n## ").next())
        .expect("the table of fields");

    fn fields(value: &Value, into: &mut std::collections::BTreeSet<String>) {
        match value {
            Value::Object(map) => {
                for (name, value) in map {
                    into.insert(name.clone());
                    // The keys below it are of the bill.
                    if name != "other_line_item_types" {
                        fields(value, into);
                    }
                }
            }
            Value::Array(all) => all.iter().for_each(|value| fields(value, into)),
            _ => {}
        }
    }
    let golden = bill_golden();
    let mut names = std::collections::BTreeSet::new();
    fields(&golden["bill"], &mut names);
    assert!(names.contains("unexplained_requests") && names.contains("contributors"));
    for name in names {
        assert!(
            table.contains(&format!("`{name}`")),
            "{name} is not documented"
        );
    }

    let one_line = section.split_whitespace().collect::<Vec<_>>().join(" ");
    let statements = golden["bill"]["statements"].as_array().expect("statements");
    assert_eq!(statements.len(), 5);
    for statement in statements {
        let statement = statement.as_str().expect("a sentence");
        assert!(one_line.contains(statement), "{statement}");
    }

    let example = section.split("```markdown\n").nth(1).expect("an example");
    let example = example.split("```").next().expect("an example");
    let report = fixture("bill-report.md");
    // One iterator for the whole example, so its lines are found in order.
    let mut rest = report.lines();
    let mut compared = 0;
    for line in example.lines().filter(|l| !l.is_empty() && *l != "...") {
        assert!(
            rest.any(|l| l == line),
            "not in the report, or not after the line before it: {line}"
        );
        compared += 1;
    }
    assert!(compared > 15, "{compared} lines were compared");
}
