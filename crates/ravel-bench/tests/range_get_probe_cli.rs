//! The range_get_probe binary: its report and exit code over the fixture, its
//! refusals, and its S3 path against an in-process endpoint that lists in
//! pages and answers one GET with a scripted status.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use serde_json::Value;

const FIGURES: [&str; 14] = [
    "requests_completed",
    "eligible_objects",
    "bytes_received",
    "wall_s",
    "wall_per_get_ms",
    "wall_per_gb_s",
    "latency_first_byte_ms_median",
    "latency_first_byte_ms_p90",
    "latency_first_byte_ms_p99",
    "latency_last_byte_ms_median",
    "latency_last_byte_ms_p90",
    "latency_last_byte_ms_p99",
    "completed_calls",
    "http_attempts",
];

fn out_path(name: &str) -> PathBuf {
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "range_get_probe_{name}_{}.json",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    path
}

fn probe(out: &PathBuf, args: &[&str], env: &[(&str, &str)]) -> (Output, String, String) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_range_get_probe"));
    for (key, _) in std::env::vars() {
        if key.starts_with("RAVEL_S3_") {
            cmd.env_remove(key);
        }
    }
    let output = cmd
        .args(args)
        .arg("--out")
        .arg(out)
        .envs(env.iter().copied())
        .output()
        .expect("run range_get_probe");
    let stdout = String::from_utf8(output.stdout.clone()).expect("utf-8 stdout");
    let stderr = String::from_utf8(output.stderr.clone()).expect("utf-8 stderr");
    (output, stdout, stderr)
}

#[test]
fn fixture_run_pins_each_cells_bytes_and_every_figure_once() {
    let out = out_path("fixture");
    let (output, stdout, stderr) = probe(
        &out,
        &["--fixture", "--requests", "40", "--rounds", "2"],
        &[],
    );
    assert_eq!(output.status.code(), Some(0), "{stdout}{stderr}");
    let text = std::fs::read_to_string(&out).expect("report");
    let json: Value = serde_json::from_str(&text).expect("json");
    let _ = std::fs::remove_file(&out);

    assert_eq!(
        json["prefixes"],
        serde_json::json!(["range-get-probe-fixture/"])
    );
    for (field, want) in [
        ("objects", 6u64),
        ("object_bytes", 8_096_384),
        ("unaddressable_keys", 0),
        ("permits", 32),
        ("requests", 40),
        ("round_count", 2),
        ("seed", 5355),
    ] {
        assert_eq!(json[field], want, "{field}");
        assert_eq!(text.matches(&format!("\"{field}\":")).count(), 1);
    }

    let cells = json["cells"].as_array().expect("cells");
    let names: Vec<&str> = cells.iter().map(|c| c["cell"].as_str().unwrap()).collect();
    assert_eq!(names, ["16384", "65536", "524288", "3400000", "whole"]);
    // Bytes of all rounds, round 1 and round 2; `whole` follows the seed.
    for (i, (eligible, bytes)) in [
        (5, [1_310_720u64, 655_360, 655_360]),
        (4, [5_242_880, 2_621_440, 2_621_440]),
        (3, [41_943_040, 20_971_520, 20_971_520]),
        (2, [272_000_000, 136_000_000, 136_000_000]),
        (6, WHOLE_BYTES),
    ]
    .into_iter()
    .enumerate()
    {
        let cell = &cells[i];
        let rounds = cell["rounds"].as_array().expect("rounds");
        assert_eq!(rounds.len(), 2);
        for (r, round) in rounds.iter().enumerate() {
            assert_eq!(round["round"], r + 1);
            assert_eq!(round["position"], if r == 0 { i + 1 } else { 5 - i });
        }
        for (scope, bytes, requests) in [
            (&cell["all_rounds"], bytes[0], 80),
            (&rounds[0], bytes[1], 40),
            (&rounds[1], bytes[2], 40),
        ] {
            assert_eq!(scope["requests_completed"], requests, "{}", names[i]);
            assert_eq!(scope["completed_calls"], requests);
            assert_eq!(scope["bytes_received"], bytes, "{}", names[i]);
            assert_eq!(scope["eligible_objects"], eligible);
            assert_eq!(scope["http_attempts"], 0);
            for figure in FIGURES {
                assert!(scope[figure].is_number(), "{figure} of {}", names[i]);
            }
        }
    }

    // Five cells, each over all rounds and in two rounds.
    let lines: Vec<&str> = stdout
        .lines()
        .filter(|l| l.starts_with("figure "))
        .collect();
    assert_eq!(lines.len(), 5 * 3 * FIGURES.len());
    for figure in FIGURES {
        // Parsed JSON hides a repeated key, so count them in the text.
        let key = format!("\"{figure}\":");
        assert_eq!(text.matches(&key).count(), 15, "{figure}");
        for cell in &names {
            for scope in ["all", "round1", "round2"] {
                let line = format!("figure {cell}.{scope}.{figure} ");
                let n = lines.iter().filter(|l| l.starts_with(&line)).count();
                assert_eq!(n, 1, "{line}");
            }
        }
    }
    assert!(stdout.starts_with("stamp git="), "{stdout}");
    assert!(
        stdout.contains(" permits=32 requests=40 rounds=2 seed=5355 "),
        "{stdout}"
    );
}

/// `whole` over the fixture at seed 5355: both rounds, round 1, round 2.
const WHOLE_BYTES: [u64; 3] = [113_715_760, 49_781_072, 63_934_688];

#[test]
fn a_refused_run_exits_1_and_writes_no_report() {
    let out = out_path("refused");
    for (args, want) in [
        (
            &["--fixture", "--sizes", "16384,4000001"][..],
            "cell 4000001 has no eligible object: the largest object is \
             range-get-probe-fixture/4000000 at 4000000 bytes",
        ),
        (&["--store", "s3"], "--prefix"),
        (&["--fixture", "--prefix", "t/"], "cannot be used with"),
        (&["--fixture", "--sizes", "16k"], "16k"),
        (&["--fixture", "--permits", "0"], "permits must be"),
    ] {
        let (output, stdout, stderr) = probe(&out, args, &[]);
        assert_eq!(output.status.code(), Some(1), "{args:?} {stdout}{stderr}");
        assert!(stderr.contains(want), "{args:?} {stderr}");
        assert!(!stdout.contains("figure "), "{stdout}");
        assert!(!out.exists(), "{args:?}");
    }
}

const OBJECT_BYTES: usize = 5_000;

struct FakeS3 {
    gets: AtomicUsize,
    /// Status of the fourth object GET.
    fourth: StatusCode,
}

/// Three objects of 5,000 bytes under `t/x/`, one a listing page, and ranged
/// or whole GETs of them.
async fn serve(State(state): State<Arc<FakeS3>>, uri: Uri, headers: HeaderMap) -> Response {
    let query = uri.query().unwrap_or_default();
    if query.contains("list-type=2") {
        let page = (0..3)
            .find(|p| query.contains(&format!("continuation-token=page{p}")))
            .unwrap_or(0);
        let next = if page < 2 {
            format!(
                "<IsTruncated>true</IsTruncated>\
                 <NextContinuationToken>page{}</NextContinuationToken>",
                page + 1
            )
        } else {
            "<IsTruncated>false</IsTruncated>".to_string()
        };
        return format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult>\
             <Name>data</Name><Prefix>t/x/</Prefix><KeyCount>1</KeyCount>{next}\
             <Contents><Key>t/x/{page}</Key><Size>{OBJECT_BYTES}</Size>\
             <LastModified>2015-10-21T07:28:00.000Z</LastModified>\
             <ETag>\"e{page}\"</ETag></Contents></ListBucketResult>"
        )
        .into_response();
    }
    if state.gets.fetch_add(1, Ordering::SeqCst) == 3 && state.fourth != StatusCode::OK {
        return state.fourth.into_response();
    }
    let common = [
        (header::ETAG, "\"e\"".to_string()),
        (
            header::LAST_MODIFIED,
            "Wed, 21 Oct 2015 07:28:00 GMT".to_string(),
        ),
    ];
    let range = headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("bytes="))
        .and_then(|v| v.split_once('-'));
    match range {
        None => (common, vec![1u8; OBJECT_BYTES]).into_response(),
        Some((start, last)) => {
            let (start, last): (usize, usize) = (start.parse().unwrap(), last.parse().unwrap());
            (
                StatusCode::PARTIAL_CONTENT,
                common,
                [(
                    header::CONTENT_RANGE,
                    format!("bytes {start}-{last}/{OBJECT_BYTES}"),
                )],
                vec![1u8; last - start + 1],
            )
                .into_response()
        }
    }
}

/// Run the binary against a [`FakeS3`]; the object GETs it received come back
/// with the run.
async fn probe_s3(out: PathBuf, fourth: StatusCode) -> (Output, String, String, usize) {
    let state = Arc::new(FakeS3 {
        gets: AtomicUsize::new(0),
        fourth,
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let endpoint = format!("http://{}", listener.local_addr().expect("address"));
    let app = Router::new().fallback(serve).with_state(Arc::clone(&state));
    let server = tokio::spawn(async move { axum::serve(listener, app).await });
    let (output, stdout, stderr) = tokio::task::spawn_blocking(move || {
        probe(
            &out,
            &[
                "--store",
                "s3",
                "--prefix",
                "t/x/",
                "--sizes",
                "1000,whole",
                "--requests",
                "10",
                "--permits",
                "2",
                "--rounds",
                "1",
            ],
            &[
                ("RAVEL_S3_BUCKET", "data"),
                ("RAVEL_S3_REGION", "us-east-1"),
                ("RAVEL_S3_ENDPOINT", &endpoint),
                ("RAVEL_S3_ACCESS_KEY_ID", "k"),
                ("RAVEL_S3_SECRET_ACCESS_KEY", "s"),
                ("RAVEL_S3_ALLOW_HTTP", "true"),
            ],
        )
    })
    .await
    .expect("probe");
    server.abort();
    (output, stdout, stderr, state.gets.load(Ordering::SeqCst))
}

/// The client repeats a GET answered 503 inside one call: 11 HTTP attempts
/// for 10 completed requests, and the run is good.
#[tokio::test(flavor = "multi_thread")]
async fn a_retried_s3_get_is_one_completed_request_and_two_attempts() {
    let out = out_path("s3_retry");
    let (output, stdout, stderr, gets) =
        probe_s3(out.clone(), StatusCode::SERVICE_UNAVAILABLE).await;
    assert_eq!(output.status.code(), Some(0), "{stdout}{stderr}");
    let json: Value = serde_json::from_slice(&std::fs::read(&out).expect("report")).expect("json");
    let _ = std::fs::remove_file(&out);
    assert_eq!(json["objects"], 3);
    assert_eq!(json["object_bytes"], 15_000);
    let all = |cell: usize, figure: &str| json["cells"][cell]["all_rounds"][figure].clone();
    for (cell, bytes, attempts) in [(0, 10_000, 11), (1, 50_000, 10)] {
        assert_eq!(all(cell, "requests_completed"), 10);
        assert_eq!(all(cell, "completed_calls"), 10);
        assert_eq!(all(cell, "http_attempts"), attempts);
        assert_eq!(all(cell, "bytes_received"), bytes);
        assert_eq!(all(cell, "eligible_objects"), 3);
    }
    assert_eq!(gets, 21);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_s3_get_exits_1_and_names_the_cell() {
    let out = out_path("s3_fail");
    let (output, stdout, stderr, _) = probe_s3(out.clone(), StatusCode::FORBIDDEN).await;
    assert_eq!(output.status.code(), Some(1), "{stdout}{stderr}");
    assert!(
        stderr.contains("error: cell 1000 round 1: GET t/x/"),
        "{stderr}"
    );
    assert!(!stdout.contains("figure "), "{stdout}");
    assert!(!out.exists());
}
