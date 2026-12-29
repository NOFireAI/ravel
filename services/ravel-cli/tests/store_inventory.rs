//! `ravel-cli store inventory`, run as the binary against a fake S3 endpoint:
//! what an operator, or a tool that reads the JSON, gets.

#![allow(clippy::expect_used)]

#[allow(clippy::expect_used, dead_code)]
#[path = "../src/fake_s3.rs"]
mod fake_s3;

use std::process::{Command, Output};
use std::sync::Arc;

use axum::http::StatusCode;
use bytes::Bytes;
use fake_s3::FakeS3;
use ravel_commit::{keys, record, signal};
use ravel_maintain::{GcConfigValues, bootstrap_gc_config, write_hold_set};
use ravel_object_store::s3::{S3AuthMode, S3Config, S3Store};
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_proto::commit::v1::RetentionTombstone;
use ravel_types::{Signal, TenantHash};
use serde_json::{Value, json};
use uuid::Uuid;

const TENANT: &str = "abababababababababababababababab";
const DENIED: &str = "<Error><Code>AccessDenied</Code></Error>";

fn l0_key() -> String {
    format!(
        "t/{TENANT}/m/l0/0007/00000000-0000-4000-8000-000000000001.1.00000000000000000002.\
         0123456789abcdef.rseg"
    )
}

fn l1_key() -> String {
    format!("t/{TENANT}/m/l1/0007/20260102T03/0123456789abcdef.0000.fedcba9876543210.rseg")
}

fn head_key() -> String {
    format!("t/{TENANT}/catalog/m/HEAD")
}

fn version(key: &str, id: &str, latest: bool, size: u64, rest: &str) -> String {
    format!(
        "<Version><Key>{key}</Key><VersionId>{id}</VersionId><IsLatest>{latest}</IsLatest>\
         <Size>{size}</Size>{rest}</Version>"
    )
}

fn page(root: &str, inner: &str, markers: Option<&str>) -> String {
    format!(
        "<{root}>{inner}<IsTruncated>{}</IsTruncated>{}</{root}>",
        markers.is_some(),
        markers.unwrap_or("")
    )
}

fn upload(key: &str, id: &str) -> String {
    format!(
        "<Upload><Key>{key}</Key><UploadId>{id}</UploadId>\
         <StorageClass>STANDARD_IA</StorageClass>\
         <Initiated>2020-10-21T07:28:00.000Z</Initiated></Upload>"
    )
}

fn parts(sizes: &[u64], next: Option<&str>) -> String {
    let parts: String = sizes
        .iter()
        .enumerate()
        .map(|(n, size)| {
            format!(
                "<Part><PartNumber>{}</PartNumber><Size>{size}</Size></Part>",
                n + 1
            )
        })
        .collect();
    page("ListPartsResult", &parts, next)
}

/// Script one full listing: a current and a noncurrent version of one L0
/// object and a delete marker, the noncurrent version and the marker repeated at
/// the page boundary, a catalog HEAD with neither time nor storage class, a
/// second version of the marker, an upload with 13 bytes in two pages of parts,
/// and one that ends before its parts are listed.
fn script_versioned_bucket(fake: &FakeS3) {
    let modified = "<LastModified>2020-10-21T07:28:00.000Z</LastModified>";
    let old = version(
        &l0_key(),
        "v1",
        false,
        40,
        &format!("{modified}<StorageClass>GLACIER</StorageClass>"),
    );
    let new = version(
        &l0_key(),
        "v2",
        true,
        100,
        &format!("{modified}<StorageClass>STANDARD</StorageClass>"),
    );
    let head = version(&head_key(), "v3", true, 7, "");
    let marker = |id: &str, latest: bool| {
        format!(
            "<DeleteMarker><Key>gone</Key><VersionId>{id}</VersionId>\
             <IsLatest>{latest}</IsLatest></DeleteMarker>"
        )
    };
    let (repeated, older) = (marker("d2", true), marker("d1", false));
    let markers = format!(
        "<NextKeyMarker>{}</NextKeyMarker><NextVersionIdMarker>v1</NextVersionIdMarker>",
        l0_key()
    );
    let ok = StatusCode::OK;
    fake.script_listing(
        "versions",
        ok,
        &page(
            "ListVersionsResult",
            &format!("{head}{new}{old}{repeated}"),
            Some(&markers),
        ),
    );
    fake.script_listing(
        "versions",
        ok,
        &page(
            "ListVersionsResult",
            &format!("{old}{repeated}{older}"),
            None,
        ),
    );
    fake.script_listing(
        "uploads",
        ok,
        &page(
            "ListMultipartUploadsResult",
            &format!("{}{}", upload(&l1_key(), "u1"), upload(&l1_key(), "u2")),
            None,
        ),
    );
    let next = "<NextPartNumberMarker>1</NextPartNumberMarker>";
    fake.script_listing("uploadId", ok, &parts(&[10], Some(next)));
    fake.script_listing("uploadId", ok, &parts(&[3], None));
    fake.script_listing(
        "uploadId",
        StatusCode::NOT_FOUND,
        "<Error><Code>NoSuchUpload</Code></Error>",
    );
}

async fn inventory(endpoint: &str, tail: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ravel-cli"));
    command
        .args(["--store", "s3", "--s3-bucket", "ravel-test"])
        .args(["--s3-endpoint", endpoint])
        .args(["--s3-access-key", "test", "--s3-secret-key", "test"])
        .args(["store", "inventory"])
        .args(tail);
    tokio::task::spawn_blocking(move || command.output().expect("run ravel-cli"))
        .await
        .expect("join")
}

fn stdout(output: &Output) -> String {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout.clone()).expect("utf-8")
}

fn assert_nothing_read_or_written(fake: &FakeS3) {
    assert_eq!((fake.gets().len(), fake.heads().len()), (0, 0));
    assert_eq!((fake.puts().len(), fake.deletes().len()), (0, 0));
    assert_eq!(fake.control_plane().len(), 0);
}

/// STANDARD at 2^30 nanodollars per GiB-month: one nanodollar per byte.
fn profile_file() -> tempfile::NamedTempFile {
    let file = tempfile::NamedTempFile::new().expect("profile file");
    std::fs::write(
        file.path(),
        "name = \"mine\"\nput_class_nanodollars = 1\nget_class_nanodollars = 1\n\
         transfer_nanodollars_per_gib = 0\nretrieval_nanodollars_per_gib = 0\n\
         [storage_nanodollars_per_gib_month]\nSTANDARD = 1073741824\n",
    )
    .expect("write profile");
    file
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_versioned_bucket_is_reported_exactly_as_json_and_as_text() {
    let (endpoint, fake) = fake_s3::spawn(fake_s3::Echo::Stored, &[]).await;
    let file = profile_file();
    let path = file.path().to_str().expect("utf-8 path");

    script_versioned_bucket(&fake);
    let out = inventory(&endpoint, &["--json", "--store-cost-profile", path]).await;
    let report: Value = serde_json::from_str(&stdout(&out)).expect("one JSON object");
    assert_eq!(report["store"], "s3");
    assert_eq!(
        report["total"],
        json!({"objects": 4, "bytes": 160, "complete": true, "left_out": []})
    );
    let states = report["states"].as_array().expect("states");
    let state = |at: usize| {
        let row = &states[at];
        (
            row["state"].as_str().expect("state"),
            row["objects"].as_u64(),
            row["bytes"].as_u64(),
        )
    };
    assert_eq!(state(0), ("current", Some(2), Some(107)));
    assert_eq!(state(1), ("noncurrent", Some(1), Some(40)));
    assert_eq!(state(2), ("held", None, None));
    assert_eq!(state(3), ("delayed", None, None));
    assert_eq!(state(4), ("incomplete_upload", Some(1), Some(13)));
    let rows = |table: &str, name: &str| -> Vec<(Value, u64, u64)> {
        report[table]
            .as_array()
            .expect("table")
            .iter()
            .filter(|row| row["objects"] != 0)
            .map(|row| {
                let count = |field: &str| row[field].as_u64().expect("count");
                (row[name].clone(), count("objects"), count("bytes"))
            })
            .collect()
    };
    assert_eq!(
        rows("key_classes", "key_class"),
        [
            (json!("data_l0"), 2, 140),
            (json!("data_l1"), 1, 13),
            (json!("catalog"), 1, 7),
        ]
    );
    assert_eq!(
        rows("age_bands", "age_band"),
        [(json!("90d_and_over"), 3, 153), (json!("unknown"), 1, 7)]
    );
    assert_eq!(
        report["storage_classes"],
        json!([
            {"storage_class": null, "objects": 1, "bytes": 7, "nanodollars_per_month": null},
            {"storage_class": "GLACIER", "objects": 1, "bytes": 40,
             "nanodollars_per_month": null},
            {"storage_class": "STANDARD", "objects": 1, "bytes": 100,
             "nanodollars_per_month": 100},
            {"storage_class": "STANDARD_IA", "objects": 1, "bytes": 13,
             "nanodollars_per_month": null},
        ])
    );
    assert_eq!(
        report["pricing"],
        json!({"profile": "mine", "nanodollars_per_month": 100, "priced_bytes": 100,
               "unpriced_bytes": 60})
    );
    assert_eq!(report["delete_markers"], 2, "the repeated marker once");
    assert_eq!(
        report["requests"],
        json!({"list_calls": 6, "object_pages": 0, "version_pages": 2, "upload_pages": 1,
               "upload_part_pages": 2})
    );

    script_versioned_bucket(&fake);
    let text = stdout(&inventory(&endpoint, &["--store-cost-profile", path]).await);
    let lines: Vec<String> = text
        .lines()
        .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
        .collect();
    for line in [
        "store: s3",
        "total: 4 objects, 160 bytes",
        "total complete: yes",
        "current 2 107",
        "noncurrent 1 40",
        "incomplete_upload 1 13",
        "data_l0 2 140",
        "90d_and_over 3 153",
        "not reported 1 7 not priced",
        "STANDARD 1 100 $0.000000100",
        "storage cost: $0.000000100 per month for 100 bytes under profile \"mine\"; 60 bytes not \
         priced; total complete: yes",
        "delete markers: 2",
        "LIST calls: 6 (pages: 0 object, 2 version, 1 upload, 2 upload part)",
    ] {
        assert!(lines.iter().any(|l| l == line), "no {line:?} in:\n{text}");
    }
    assert!(text.contains("held                 not available: "));
    assert!(text.contains("delayed              not available: "));

    assert_eq!(
        fake.lists().len(),
        0,
        "the version listing has every object"
    );
    assert_nothing_read_or_written(&fake);
}

/// Without the permission to list versions, or to list the parts of an upload,
/// those rows are not available and the current objects are still counted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_listing_makes_its_row_unavailable_and_not_zero() {
    let (endpoint, fake) = fake_s3::spawn(fake_s3::Echo::Stored, &[]).await;
    seed(&endpoint, &l0_key()).await;
    fake.puts.lock().expect("puts lock").clear();
    fake.script_listing("versions", StatusCode::FORBIDDEN, DENIED);
    let listed = page(
        "ListMultipartUploadsResult",
        &format!("{}{}", upload(&l1_key(), "u1"), upload(&l1_key(), "u2")),
        None,
    );
    fake.script_listing("uploads", StatusCode::OK, &listed);
    fake.script_listing("uploadId", StatusCode::OK, &parts(&[10], None));
    fake.script_listing("uploadId", StatusCode::FORBIDDEN, DENIED);

    let out = inventory(&endpoint, &["--json"]).await;
    let report: Value = serde_json::from_str(&stdout(&out)).expect("one JSON object");
    assert_eq!(
        report["total"],
        json!({"objects": 1, "bytes": 5, "complete": false,
               "left_out": ["noncurrent", "incomplete_upload"]})
    );
    for (at, what) in [
        (1, "object versions"),
        (4, "the parts of multipart uploads"),
    ] {
        let row = &report["states"][at];
        assert_eq!(
            (&row["objects"], &row["bytes"]),
            (&Value::Null, &Value::Null)
        );
        let reason = row["reason"].as_str().expect("reason");
        let start = format!("the credential may not list {what}: ");
        assert!(reason.starts_with(&start), "{reason}");
    }
    assert_eq!(report["delete_markers"], Value::Null);
    assert_eq!(fake.lists().len(), 1);
    assert_nothing_read_or_written(&fake);
}

/// One refused listing leaves its row out of the total, and both forms name
/// that row and no other. The profile prices STANDARD and nothing else, and the
/// storage-cost line gives the reason that is true of the listed bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_total_names_the_row_a_refused_listing_leaves_out() {
    let (endpoint, fake) = fake_s3::spawn(fake_s3::Echo::Stored, &[]).await;
    seed(&endpoint, &l0_key()).await;
    let file = profile_file();
    let path = file.path().to_str().expect("utf-8 path");
    let (ok, denied) = (StatusCode::OK, StatusCode::FORBIDDEN);
    let versions = page(
        "ListVersionsResult",
        &format!(
            "{}{}",
            version(&l0_key(), "v2", true, 100, ""),
            version(&l0_key(), "v1", false, 40, "")
        ),
        None,
    );
    let uploads = page("ListMultipartUploadsResult", &upload(&l1_key(), "u1"), None);
    let no_uploads = page("ListMultipartUploadsResult", "", None);
    let no_versions = page("ListVersionsResult", "", None);
    let glacier = |size: u64| {
        let class = "<StorageClass>GLACIER</StorageClass>";
        let version = version(&l0_key(), "v1", true, size, class);
        page("ListVersionsResult", &version, None)
    };
    let (archived, empty_object) = (glacier(40), glacier(0));
    let cases = [
        // The plain listing gives the class of its 5-byte object, so a role
        // that may not list versions gets a price. The 13-byte upload is
        // STANDARD_IA.
        (
            (denied, DENIED),
            (ok, uploads.as_str()),
            (2, 18),
            Some("noncurrent"),
            "$0.000000005 per month for 5 bytes under profile \"mine\"; 13 bytes not priced",
        ),
        (
            (denied, DENIED),
            (ok, no_uploads.as_str()),
            (1, 5),
            Some("noncurrent"),
            "$0.000000005 per month for 5 bytes under profile \"mine\"; 0 bytes not priced",
        ),
        // Both kinds of unpriced bytes: two versions listed with no
        // StorageClass element, and the STANDARD_IA upload.
        (
            (ok, versions.as_str()),
            (ok, uploads.as_str()),
            (3, 153),
            None,
            "not priced: no storage class was reported for 140 bytes, and profile \"mine\" has \
             no storage price for 13 bytes of a reported storage class",
        ),
        // No byte has a class, so the profile is not at fault.
        (
            (ok, versions.as_str()),
            (denied, DENIED),
            (2, 140),
            Some("incomplete_upload"),
            "not priced: no storage class was reported for 140 bytes",
        ),
        // Every byte is reported as GLACIER: here the profile lacks the price.
        (
            (ok, archived.as_str()),
            (ok, no_uploads.as_str()),
            (1, 40),
            None,
            "not priced: profile \"mine\" has no storage price for 40 bytes of a reported storage \
             class",
        ),
        // Rows that count nothing are figures: the total leaves nothing out.
        // With no bytes there is neither a missing class nor a missing price.
        (
            (ok, no_versions.as_str()),
            (ok, no_uploads.as_str()),
            (0, 0),
            None,
            "not priced: no bytes were listed",
        ),
        // An empty GLACIER object makes a storage class row, but the reason is
        // decided from bytes and the row has none.
        (
            (ok, empty_object.as_str()),
            (ok, no_uploads.as_str()),
            (1, 0),
            None,
            "not priced: no bytes were listed",
        ),
    ];
    for (versions, uploads, (objects, bytes), left_out, with_profile) in cases {
        let script = || {
            fake.script_listing("versions", versions.0, versions.1);
            fake.script_listing("uploads", uploads.0, uploads.1);
            if uploads.1.contains("<Upload>") {
                fake.script_listing("uploadId", ok, &parts(&[13], None));
            }
        };
        script();
        let out = stdout(&inventory(&endpoint, &["--json"]).await);
        let report: Value = serde_json::from_str(&out).expect("one JSON object");
        let names: Vec<&str> = left_out.into_iter().collect();
        assert_eq!(
            report["total"],
            json!({"objects": objects, "bytes": bytes, "complete": names.is_empty(),
                   "left_out": names})
        );

        let complete = match left_out {
            Some(state) => format!("total complete: no, leaves out {state}"),
            None => "total complete: yes".to_string(),
        };
        for (args, cost) in [
            (&[][..], "not priced: no --store-cost-profile was given"),
            (&["--store-cost-profile", path][..], with_profile),
        ] {
            script();
            let text = stdout(&inventory(&endpoint, args).await);
            let lines: Vec<&str> = text.lines().collect();
            assert_eq!(
                lines[2..4],
                [
                    &format!("total: {objects} objects, {bytes} bytes"),
                    &complete
                ],
                "{text}"
            );
            let cost = format!("storage cost: {cost}; {complete}");
            assert!(lines.contains(&cost.as_str()), "no {cost:?} in:\n{text}");
        }
    }
}

/// Once a page of versions is counted no other listing can stand in for the
/// rest, so the command fails and prints no report.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_version_listing_that_breaks_off_fails_the_command() {
    let (endpoint, fake) = fake_s3::spawn(fake_s3::Echo::Stored, &[]).await;
    let markers = "<NextKeyMarker>k</NextKeyMarker><NextVersionIdMarker>v</NextVersionIdMarker>";
    let first = page(
        "ListVersionsResult",
        &version("k", "v", true, 1, ""),
        Some(markers),
    );
    for (status, body, message) in [
        (StatusCode::FORBIDDEN, DENIED, "listing object versions"),
        // The same markers again: the listing makes no progress.
        (StatusCode::OK, first.as_str(), "listing object versions"),
    ] {
        fake.script_listing("versions", StatusCode::OK, &first);
        fake.script_listing("versions", status, body);
        let out = inventory(&endpoint, &["--json"]).await;
        assert!(!out.status.success());
        assert!(out.stdout.is_empty());
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains(message), "{stderr}");
    }
    assert_eq!(fake.lists().len(), 0);
}

/// The flag through the binary, in both output forms, against a bucket that
/// holds an object for each row. A corrupt tombstone then leaves its bucket not
/// known: the report still prints, and the exit code and message say so.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_flag_fills_the_held_and_delayed_rows_in_both_forms() {
    let (endpoint, fake) = fake_s3::spawn(fake_s3::Echo::Stored, &[]).await;
    let store = client(&endpoint);
    let tenant = TenantHash::from_hex(TENANT).expect("tenant");
    let now_ns = wall_clock_ns();
    bootstrap_gc_config(&*store, GcConfigValues::maintain_defaults(), now_ns)
        .await
        .expect("sys/gc");
    // Bucket 100 was retired in 1970 and bucket 200 just now. Each holds its
    // tombstone and a part.
    let (past_key, past_body) = tombstone(&tenant, 100, 1);
    let (inside_key, inside_body) = tombstone(&tenant, 200, now_ns);
    let part = |hour: u32| part_key(&tenant, hour);
    let (past_bytes, inside_bytes) = (past_body.len() + 32, inside_body.len() + 5);
    for (key, body) in [
        (past_key.as_str(), past_body),
        (&part(100), Bytes::from_static(&[0; 32])),
        (inside_key.as_str(), inside_body),
        (&part(200), Bytes::from_static(b"12345")),
        (&l0_key(), Bytes::from_static(b"1234567")),
        (&head_key(), Bytes::from_static(b"123")),
    ] {
        store
            .put(key, body, PutOptions::default())
            .await
            .expect("seed");
    }
    write_hold_set(&*store, &tenant, Uuid::from_u128(1), 1, &l0_key(), "case 1")
        .await
        .expect("hold");
    fake.puts.lock().expect("puts lock").clear();
    fake.gets.lock().expect("gets lock").clear();

    let out = inventory(&endpoint, &["--with-deletion-state", "--json"]).await;
    let report: Value = serde_json::from_str(&stdout(&out)).expect("one JSON object");
    let detail = &report["deletion_state"];
    let figure = |row: &Value| (row["objects"].as_u64(), row["bytes"].as_u64());
    let counted = |objects: u64, bytes: usize| (Some(objects), Some(bytes as u64));
    assert_eq!(report["report_version"], 2);
    assert_eq!(figure(&report["states"][2]), counted(1, 7), "held");
    assert_eq!(
        figure(&report["states"][3]),
        counted(4, past_bytes + inside_bytes),
        "delayed"
    );
    assert_eq!(
        figure(&detail["delayed_inside_horizon"]),
        counted(2, inside_bytes)
    );
    assert_eq!(
        figure(&detail["delayed_past_horizon"]),
        counted(2, past_bytes)
    );
    // sys/gc, the hold's commit record and audit object, two tombstones, and
    // the trailer of the part past the horizon.
    let gets = fake.gets();
    assert_eq!(report["requests"]["get_calls"], 6);
    assert_eq!(gets.len(), 6, "{gets:?}");
    assert_the_role_may_read(&gets);
    // sys/gc, the catalog HEAD and the two objects of the hold.
    assert_eq!(report["states"][0]["objects"], 4);
    assert_eq!(report["total"]["objects"], 9);

    let text = stdout(&inventory(&endpoint, &["--with-deletion-state"]).await);
    let lines: Vec<String> = text
        .lines()
        .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
        .collect();
    for line in [
        "held 1 7".to_string(),
        format!("delayed 4 {}", past_bytes + inside_bytes),
        format!("delayed, inside 2 {inside_bytes}"),
        format!("delayed, past 2 {past_bytes}"),
        "not known 0 0".to_string(),
        format!("GET calls: 6 ({} bytes)", report["requests"]["get_bytes"]),
    ] {
        assert!(lines.contains(&line), "no {line:?} in:\n{text}");
    }
    assert_eq!((fake.puts().len(), fake.deletes().len()), (0, 0));

    let garbage = Bytes::from_static(b"\xff\xff");
    store
        .put(&inside_key, garbage, PutOptions::default())
        .await
        .expect("corrupt");
    let out = inventory(&endpoint, &["--with-deletion-state", "--json"]).await;
    assert_eq!(out.status.code(), Some(1));
    let report: Value = serde_json::from_slice(&out.stdout).expect("the report is printed");
    let not_known = &report["deletion_state"]["not_known"];
    assert_eq!(figure(not_known), counted(2, 7));
    assert_eq!(not_known["records"][0]["record"], inside_key);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains(&inside_key), "{stderr}");
}

/// The role that ships for the plain command, `inventory.json` alone, refuses
/// every GET. With the flag the report then says for each record that decides an
/// object that the read was refused, counts its objects as not known, and the
/// command exits 1. Without the flag it sends no GET and exits 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn under_the_listing_role_the_flag_reports_refused_reads_as_not_known() {
    let (endpoint, fake) = fake_s3::spawn(fake_s3::Echo::Stored, &[]).await;
    let store = client(&endpoint);
    bootstrap_gc_config(&*store, GcConfigValues::maintain_defaults(), 1)
        .await
        .expect("sys/gc");
    // One tenant has a legal hold on its only data object, the other a
    // tombstoned bucket and an object that no record names.
    let holding = TenantHash::from_hex(TENANT).expect("tenant");
    write_hold_set(&*store, &holding, Uuid::from_u128(1), 1, &l0_key(), "c")
        .await
        .expect("hold");
    let retired = TenantHash([0xcd; 16]);
    let (tombstone_key, body) = tombstone(&retired, 100, 1);
    let undecided_bytes = body.len() as u64 + 5;
    let unnamed = l0_key().replace(TENANT, &retired.to_hex());
    for (key, body) in [
        (l0_key(), Bytes::from_static(b"1234567")),
        (tombstone_key.clone(), body),
        (part_key(&retired, 100), Bytes::from_static(b"12345")),
        (unnamed, Bytes::from_static(b"123")),
    ] {
        store
            .put(&key, body, PutOptions::default())
            .await
            .expect("seed");
    }
    fake.puts.lock().expect("puts lock").clear();
    fake.gets.lock().expect("gets lock").clear();
    // Every key ends with the empty suffix.
    fake.refuse_gets_ending("");

    let plain = inventory(&endpoint, &["--json"]).await;
    let plain: Value = serde_json::from_str(&stdout(&plain)).expect("one JSON object");
    assert_eq!(plain["total"]["objects"], 7);
    assert_nothing_read_or_written(&fake);

    let out = inventory(&endpoint, &["--with-deletion-state", "--json"]).await;
    assert_eq!(out.status.code(), Some(1));
    let report: Value = serde_json::from_slice(&out.stdout).expect("the report is printed");
    let not_known = &report["deletion_state"]["not_known"];
    let records = not_known["records"].as_array().expect("records");
    // The hold's commit record leaves its tenant undecided: the record, its
    // audit object and the data object.
    let hold_shard = format!("t/{TENANT}/u/c/0000/");
    let hold_key = records[0]["record"].as_str().expect("record");
    assert!(hold_key.starts_with(&hold_shard), "{hold_key}");
    assert_eq!(records[0]["objects"], 3);
    assert_eq!(records[1]["record"], tombstone_key);
    assert_eq!(records[1]["objects"], 2);
    assert_eq!(records[1]["bytes"], undecided_bytes);
    assert_eq!(records.len(), 2);
    assert_eq!(not_known["objects"], 5);
    let stderr = String::from_utf8_lossy(&out.stderr);
    for record in records {
        let reason = record["reason"].as_str().expect("reason");
        let refused = "access denied: the credential may not read this object";
        assert!(reason.starts_with(refused), "{reason}");
        assert!(stderr.contains(record["record"].as_str().expect("record")));
    }
    // sys/gc and the object that no record names.
    let state = |at: usize| report["states"][at]["objects"].as_u64();
    assert_eq!((state(0), state(2), state(3)), (Some(2), Some(0), Some(0)));
    assert_eq!(report["total"]["objects"], 7);

    let out = inventory(&endpoint, &["--with-deletion-state"]).await;
    assert_eq!(out.status.code(), Some(1));
    let text = String::from_utf8(out.stdout).expect("utf-8");
    let line = format!(
        "not known: 2 objects, {undecided_bytes} bytes: {tombstone_key}: access denied: the \
         credential may not read this object"
    );
    assert!(text.contains(&line), "no {line:?} in:\n{text}");

    // sys/gc alone refused: what the tombstone names has no side.
    fake.refuse_gets_ending("sys/gc");
    let out = inventory(&endpoint, &["--with-deletion-state", "--json"]).await;
    assert_eq!(out.status.code(), Some(1));
    let report: Value = serde_json::from_slice(&out.stdout).expect("the report is printed");
    let records = &report["deletion_state"]["not_known"]["records"];
    assert_eq!(records[0]["record"], "sys/gc");
    assert_eq!(records[0]["objects"], 2);
    let reason = records[0]["reason"].as_str().expect("reason");
    assert!(
        reason.contains("refused on read: the credential may not read this object"),
        "{reason}"
    );
    assert_eq!((fake.puts().len(), fake.deletes().len()), (0, 0));
}

/// The two role files together grant a GET of every key in `gets`, and each
/// pattern of the second is used by at least one. The first grants none.
fn assert_the_role_may_read(gets: &[String]) {
    let statements = |text: &str| -> Vec<Value> {
        let policy: Value = serde_json::from_str(text).expect("JSON");
        policy["Statement"].as_array().expect("statements").clone()
    };
    let listing = statements(include_str!("../../../deploy/iam/inventory.json"));
    assert!(
        listing
            .iter()
            .all(|s| !s["Action"].to_string().contains("GetObject"))
    );
    let reading = statements(include_str!(
        "../../../deploy/iam/inventory-deletion-state.json"
    ));
    assert_eq!(reading.len(), 1);
    assert_eq!(reading[0]["Action"], "s3:GetObject");
    let resources = reading[0]["Resource"].as_array().expect("list");
    let mut unread: Vec<&String> = gets.iter().collect();
    for resource in resources {
        let pattern = resource.as_str().expect("text");
        let pattern = pattern
            .strip_prefix("arn:aws:s3:::my-ravel-bucket/")
            .expect("bucket");
        // Compared by segment, so a `*` spans less here than it does in IAM.
        let matches = |key: &str| {
            let mut key = key.split('/');
            pattern.split('/').all(|p| {
                key.next()
                    .is_some_and(|k| p == k || (p == "*" && !k.is_empty()))
            }) && (pattern.ends_with('*') || key.next().is_none())
        };
        let before = unread.len();
        unread.retain(|key| !matches(key));
        assert!(unread.len() < before, "{pattern} is not used by {gets:?}");
    }
    assert!(unread.is_empty(), "not granted: {unread:?}");
}

/// The binary reads the wall clock and has no flag for the time, so a record
/// that must be inside the horizon is dated now. That is not a race: the horizon
/// is 25 h 5 min, so the record leaves it only if the test runs that long, and a
/// clock that steps back keeps it inside. The other records are dated 1970.
fn wall_clock_ns() -> i64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("after 1970");
    i64::try_from(now.as_nanos()).expect("in range")
}

/// The key and body of the tombstone of one metrics bucket.
fn tombstone(tenant: &TenantHash, hour: u32, retired_at_ns: i64) -> (String, Bytes) {
    let record = RetentionTombstone {
        format_version: 1,
        tenant_hash: tenant.0.to_vec(),
        signal: signal::to_proto(Signal::Metrics) as i32,
        shard: 7,
        ingest_hour_bucket: hour,
        retired_at_ns,
        retention_window_ns: 1,
        record_count_observed: 1,
    };
    let key = keys::retention_tombstone_key_for(&record).expect("tombstone key");
    (key, record::encode_tombstone(&record).into())
}

fn part_key(tenant: &TenantHash, hour: u32) -> String {
    let hash = "0303030303030303";
    keys::l1_part_key(tenant, Signal::Metrics, 7, hour, hash, 0, hash).expect("part key")
}

async fn seed(endpoint: &str, key: &str) {
    client(endpoint)
        .put(key, "12345".into(), PutOptions::default())
        .await
        .expect("seed");
}

fn client(endpoint: &str) -> Arc<dyn ObjectStoreBackend> {
    Arc::new(
        S3Store::new(S3Config {
            bucket: "ravel-test".to_string(),
            region: "us-east-1".to_string(),
            endpoint: Some(endpoint.to_string()),
            access_key_id: "test".to_string(),
            secret_access_key: "test".to_string(),
            allow_http: true,
            force_path_style: true,
            auth: S3AuthMode::Static,
            session_token: None,
            credentials_file: None,
            instance_metadata_endpoint: None,
            kms_key_id: None,
        })
        .expect("store"),
    )
}
