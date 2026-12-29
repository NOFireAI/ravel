use std::io::Write;

use super::*;

const HEADER: &str = "line_item_line_item_type,line_item_usage_start_date,\
     line_item_usage_end_date,line_item_product_code,line_item_usage_type,line_item_operation,\
     line_item_resource_id,line_item_usage_amount,line_item_unblended_cost,line_item_currency_code,pricing_unit\n";

fn hour(text: &str) -> i64 {
    parse_hour(text).expect("a whole hour")
}

fn window() -> Window {
    Window::new(hour("2026-12-28T00:00:00Z"), hour("2026-12-28T03:00:00Z")).expect("a window")
}

/// One Amazon S3 usage row of the bucket `b`, in the first hour of [`window`].
fn row(usage_type: &str, operation: &str, amount: &str, unit: &str) -> String {
    format!(
        "Usage,2026-12-28T00:00:00.000Z,2026-12-28T01:00:00.000Z,AmazonS3,{usage_type},\
         {operation},b,{amount},1E-9,USD,{unit}\n"
    )
}

fn read(rows: &str) -> anyhow::Result<Export> {
    let mut export = Export::default();
    export.add_file(format!("{HEADER}{rows}").as_bytes(), "b", window())?;
    Ok(export)
}

fn refusal(rows: &str) -> BillError {
    read(rows)
        .expect_err("a refused row")
        .downcast()
        .expect("a BillError")
}

#[test]
fn a_tier_is_read_with_and_without_a_region() {
    for (usage_type, tier) in [
        ("Requests-Tier1", Some(Tier::One)),
        ("EUC1-Requests-Tier1", Some(Tier::One)),
        ("Requests-Tier2", Some(Tier::Two)),
        ("USE2-Requests-Tier2", Some(Tier::Two)),
        ("EUC1-Requests-Tier3", None),
        ("EUC1-Requests-Tier10", None),
        ("EUC1-Requests-SIA-Tier1", None),
        ("OtherRequests-Tier1", None),
        ("EUC1-TimedStorage-ByteHrs", None),
    ] {
        assert_eq!(Tier::of_usage_type(usage_type), tier, "{usage_type}");
    }
}

#[test]
fn a_tier_of_a_storage_class_is_told_from_other_usage() {
    for (usage_type, named) in [
        ("EUC1-Requests-SIA-Tier1", true),
        ("Requests-GIR-Tier2", true),
        ("Requests-Tier1", false),
        ("EUC1-Requests-Tier2", false),
        ("EUC1-Requests-SIA-Tier3", false),
        ("Requests--Tier1", false),
        ("OtherRequests-SIA-Tier1", false),
        ("EUC1-TimedStorage-SIA-ByteHrs", false),
    ] {
        assert_eq!(
            is_tier_of_a_storage_class(usage_type),
            named,
            "{usage_type}"
        );
    }
}

/// The hours are those of the Amazon S3 usage in tier 1 and 2, whatever the
/// bucket.
#[test]
fn the_request_hours_are_of_every_bucket_and_of_none() {
    let at = |row: String, from: &str, to: &str| {
        row.replace("2026-12-28T01:", to)
            .replace("2026-12-28T00:", from)
    };
    let request = || row("Requests-Tier1", "PutObject", "1.0", "Requests");
    let class = row("Requests-SIA-Tier1", "PutObject", "1.0", "Requests");
    let rows = [
        at(class.clone(), "2026-12-26T00:", "2026-12-26T01:"),
        at(request(), "2026-12-27T05:", "2026-12-27T06:").replace(",b,", ",c,"),
        request(),
        at(request(), "2026-12-28T07:", "2026-12-28T08:").replace(",b,", ",,"),
        at(class, "2026-12-28T09:", "2026-12-28T10:"),
    ];
    let hours = Window {
        from: hour("2026-12-27T05:00:00Z"),
        to: hour("2026-12-28T08:00:00Z"),
    };
    for rows in [rows.concat(), rows.iter().rev().cloned().collect()] {
        assert_eq!(read(&rows).expect("an export").request_hours, Some(hours));
    }
    assert_eq!(read("").expect("an export").request_hours, None);
}

/// Rows of another product are counted under their own name and are in no other
/// figure, whatever their type, their resource id and their hour.
#[test]
fn a_row_of_another_product_is_only_counted() {
    let rows = [
        row("Requests-Tier1", "PutObject", "1.0", "Requests"),
        row("Requests-Tier2", "GetObject", "1.0", "Requests"),
        row("Bytes", "GetObject", "0.1", "GB"),
        row("Requests-Tier1", "PutObject", "1.0", "Requests").replace("Usage,", "Credit,"),
        row("Requests-Tier2", "GetObject", "1.0", "Requests").replace(",b,", ",c,"),
        row("Requests-Tier2", "GetObject", "1.0", "Requests").replace(",b,", ",,"),
        row("Requests-Tier2", "GetObject", "1.0", "Requests")
            .replace("2026-12-28T0", "2026-12-29T0"),
    ]
    .concat();
    for product in ["AmazonCloudFront", "AmazonS3x", ""] {
        let export = read(&rows.replace(",AmazonS3,", &format!(",{product},"))).expect("an export");
        let counts = RowCounts {
            other_products: 7,
            ..RowCounts::default()
        };
        assert_eq!(export.rows, counts, "{product:?}");
        assert_eq!(export.request_hours, None, "{product:?}");
        assert!(export.requests.is_empty(), "{product:?}");
        assert!(export.usage.is_empty(), "{product:?}");
    }
}

/// A request tier other than 1 and 2 is usage that is listed, in its own unit.
#[test]
fn rows_add_up_by_operation_and_other_usage_by_its_unit() {
    let rows = [
        row("Requests-Tier1", "PutObject", "2.0", "Requests"),
        row("EUC1-Requests-Tier1", "PutObject", "3.0", "Requests"),
        row("Requests-Tier3", "PutObject", "5.0", "Requests"),
        row("Bytes", "GetObject", "0.1", "GB"),
        row("Bytes", "GetObject", "0.2", "GB"),
        row("Bytes", "GetObject", "7.0", "TB"),
    ];
    let export = read(&rows.concat()).expect("an export");
    assert_eq!(export.rows.kept, 6);
    assert_eq!(export.requests.len(), 1);
    let put = export.requests[&(Tier::One, "PutObject".to_string())];
    assert_eq!(put.requests, 5);
    assert_eq!(put.cost.nanodollars(), Some(2));
    let usage: Vec<(&str, &str, String)> = export
        .usage
        .iter()
        .map(|(key, usage)| {
            (
                key.usage_type.as_str(),
                key.unit.as_str(),
                usage.amount.to_string(),
            )
        })
        .collect();
    assert_eq!(
        usage,
        [
            ("Bytes", "GB", "0.3".to_string()),
            ("Bytes", "TB", "7".to_string()),
            ("Requests-Tier3", "Requests", "5".to_string()),
        ]
    );
}

/// A delete is not expected in a bill, and not refused in one.
#[test]
fn a_billed_delete_is_a_request_like_another() {
    let rows = row("Requests-Tier1", "DeleteObject", "2.0", "Requests");
    let export = read(&rows).expect("an export");
    assert_eq!(
        export.requests[&(Tier::One, "DeleteObject".to_string())].requests,
        2
    );
}

#[test]
fn sums_that_do_not_fit_are_refused() {
    let most = row(
        "Requests-Tier1",
        "PutObject",
        "18446744073709551615",
        "Requests",
    );
    let one = row("Requests-Tier1", "PutObject", "1.0", "Requests");
    let error = read(&format!("{most}{one}")).expect_err("a sum above 64 bits");
    assert_eq!(
        error.to_string(),
        "the sum of the billed requests does not fit 64 bits, so there is no ledger"
    );
}

/// A request row of a day is refused wherever the window lies, so that a daily
/// export does not read as zero requests. So is one that crosses an hour.
#[test]
fn a_request_row_that_does_not_lie_in_one_hour_is_refused() {
    let hourly = row("Requests-Tier1", "PutObject", "1.0", "Requests");
    let start = "2026-12-28T00:00:00.000Z";
    let end = "2026-12-28T01:00:00.000Z";
    for (from, to) in [
        ("2026-12-27T00:00:00.000Z", "2026-12-28T00:00:00.000Z"),
        ("2026-12-28T00:00:00.000Z", "2026-12-28T02:00:00.000Z"),
        ("2026-12-28T00:30:00.000Z", "2026-12-28T01:30:00.000Z"),
        ("2026-12-28T01:00:00.000Z", "2026-12-28T01:00:00.000Z"),
    ] {
        let rows = hourly.replace(end, "END").replace(start, from);
        let error = refusal(&rows.replace("END", to));
        assert!(
            matches!(error, BillError::NotHourly { line: 2, .. }),
            "{error}"
        );
    }
    let storage = row("TimedStorage-ByteHrs", "StandardStorage", "1.0", "GB-Mo");
    let day = storage.replace(end, "2026-12-29T00:00:00.000Z");
    assert_eq!(read(&day).expect("an export").rows.kept, 1);
}

#[test]
fn a_tier_in_another_unit_is_refused() {
    let error = refusal(&row("Requests-Tier1", "PutObject", "1.0", "Thousands"));
    assert_eq!(
        error.to_string(),
        "line 2: pricing_unit is \"Thousands\": a request tier is counted in Requests"
    );
}

/// The currency, the cost and the count of a row that is left out are not
/// looked at.
#[test]
fn only_a_row_that_is_kept_must_be_in_dollars() {
    let kept = row("Requests-Tier1", "PutObject", "1.0", "Requests").replace("USD", "EUR");
    assert_eq!(
        refusal(&kept).to_string(),
        "line 2: line_item_currency_code is \"EUR\": the ledger is in USD"
    );
    let outside = kept
        .replace("2026-12-28T00:", "2026-12-28T03:")
        .replace("2026-12-28T01:", "2026-12-28T04:");
    assert_eq!(read(&outside).expect("an export").rows.outside_window, 1);
    let other = kept.replace(",b,", ",c,");
    assert_eq!(read(&other).expect("an export").rows.other_buckets, 1);
}

#[test]
fn a_column_that_is_there_twice_is_refused() {
    let header = HEADER.replace("\n", ",pricing_unit\n");
    let error = Export::default()
        .add_file(header.as_bytes(), "b", window())
        .expect_err("two columns of one name");
    assert_eq!(
        error.to_string(),
        "the export has the column pricing_unit twice"
    );
}

/// The bound holds for what comes out of the decompressor.
#[test]
fn a_file_above_the_bound_is_refused_plain_and_gzip() {
    let gzip = |bytes: &[u8]| {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(bytes).expect("compress");
        encoder.finish().expect("compress")
    };
    let limit = 4 << 20;
    let at = vec![b'x'; 4 << 20];
    let above = vec![b'x'; (4 << 20) + 1];
    assert!(gzip(&above).len() < above.len() / 100);
    for (at, above) in [(at.clone(), above.clone()), (gzip(&at), gzip(&above))] {
        let read = read_delivery(at.as_slice(), limit).expect("a file at the bound");
        assert_eq!(read.len(), 4 << 20);
        let error = read_delivery(above.as_slice(), limit).expect_err("a file above it");
        assert_eq!(
            error.to_string(),
            "the file is larger than 4 MiB after decompression, the most a --bill file may have"
        );
    }
    let mut cut = gzip(&at);
    cut.truncate(cut.len() / 2);
    let error = read_delivery(cut.as_slice(), limit).expect_err("a cut file");
    assert_eq!(error.to_string(), "the gzip data is damaged or cut off");
}

/// Two gzip members after one another are one file.
#[test]
fn every_member_of_a_gzip_file_is_read() {
    let mut bytes = Vec::new();
    for part in ["ab", "cd"] {
        let mut encoder = flate2::write::GzEncoder::new(&mut bytes, flate2::Compression::default());
        encoder.write_all(part.as_bytes()).expect("compress");
        encoder.finish().expect("compress");
    }
    assert_eq!(
        read_delivery(bytes.as_slice(), 100).expect("both members"),
        b"abcd"
    );
}

#[test]
fn a_window_holds_its_first_moment_and_not_its_last() {
    let from_ms = window().from / 1_000_000;
    let to_ms = window().to / 1_000_000;
    let check = |before, after| window().check_scrapes(before, after);
    assert_eq!(check(Some(from_ms), Some(to_ms - 1)), Ok(true));
    assert_eq!(check(None, Some(to_ms)), Ok(false));
    assert_eq!(check(Some(from_ms - 1), None), Ok(false));
    assert!(check(Some(from_ms - 1), Some(from_ms)).is_err());
    assert!(check(Some(from_ms), Some(to_ms)).is_err());
    assert!(check(Some(from_ms), Some(i64::MAX)).is_err());
}
