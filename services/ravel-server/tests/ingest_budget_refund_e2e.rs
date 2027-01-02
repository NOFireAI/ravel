//! `--ingest-budget-refund` reaches the logs router of a running server
//! (ADR-5567 decision 1): while the commit record PUT of one of four shards is
//! held, `ravel_ingest_buffer_bytes` keeps only that shard's bytes under
//! `piece` and the whole charge under `request`.
#![allow(clippy::expect_used)]

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::Parser;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValueKind;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;
use ravel_object_store::fault::{FaultPlan, FaultStore, GateHandle, Occurrence, Op};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, list_all};
use ravel_server::{Cli, Mode, ServerConfig};
use ravel_types::logstream::{AttrValue, log_stream_id};
use ravel_types::shard_for_log;

#[path = "support/delta_ingest.rs"]
mod support;

const GAUGE: &str = "ravel_ingest_buffer_bytes{mode=\"gateway\"}";
const PEAK: &str = "ravel_ingest_buffer_bytes_peak_1m{mode=\"gateway\"}";
const UNWRITTEN: &str =
    "ravel_ingest_acknowledged_rows_unwritten{mode=\"gateway\",signal=\"logs\"}";

const SHARDS: u32 = 4;
/// The shard whose commit record PUT stays held. Its one short row is fewer
/// bytes than the rows of the other three shards together.
const HELD_SHARD: u32 = 2;
const HELD_ROWS: u64 = 1;
const OTHER_ROWS: u64 = 3;
const ALL_ROWS: u64 = HELD_ROWS + (SHARDS as u64 - 1) * OTHER_ROWS;
/// Ends a wait that would otherwise hang the test.
const GIVE_UP: Duration = Duration::from_secs(30);

fn string(value: String) -> Option<AnyValue> {
    Some(AnyValue {
        value: Some(AnyValueKind::StringValue(value)),
    })
}

/// A `service.name` whose log stream routes to `shard`.
fn service_on(shard: u32) -> String {
    (0..10_000)
        .map(|i| format!("service-{i:04}"))
        .find(|name| {
            let resource = [("service.name".to_string(), AttrValue::Str(name.clone()))];
            shard_for_log(&log_stream_id(&resource, "", "", &[]), SHARDS) == shard
        })
        .expect("a service on every shard")
}

/// One export with rows on all four shards.
fn logs_body() -> Vec<u8> {
    let now_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos() as u64;
    let resource_logs = (0..SHARDS)
        .map(|shard| {
            let (rows, body_bytes) = if shard == HELD_SHARD {
                (HELD_ROWS, 100)
            } else {
                (OTHER_ROWS, 1_000)
            };
            ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![KeyValue {
                        key: "service.name".to_string(),
                        value: string(service_on(shard)),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                scope_logs: vec![ScopeLogs {
                    log_records: (0..rows)
                        .map(|row| LogRecord {
                            time_unix_nano: now_ns + row,
                            body: string("x".repeat(body_bytes)),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                }],
                ..Default::default()
            }
        })
        .collect();
    ExportLogsServiceRequest { resource_logs }.encode_to_vec()
}

/// The value of one `/metrics` sample, by its name and labels.
async fn sample(base: &str, series: &str) -> u64 {
    let page = reqwest::get(format!("{base}/metrics"))
        .await
        .expect("metrics request completes")
        .text()
        .await
        .expect("metrics body is text");
    page.lines()
        .find_map(|line| line.strip_prefix(series)?.strip_prefix(' '))
        .unwrap_or_else(|| panic!("no sample {series}"))
        .parse()
        .expect("a whole number")
}

/// Returns once `rows` acknowledged log rows are in no commit record. A flush
/// counts its rows as written and returns their bytes with no await between,
/// and this test's runtime has one thread, so the bytes are back as well.
async fn until_unwritten(base: &str, rows: u64) {
    tokio::time::timeout(GIVE_UP, async {
        while sample(base, UNWRITTEN).await != rows {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the unwritten rows never reached {rows}"));
}

/// Releases the held commit record PUTs whose shard `pick` accepts, and returns
/// how many there were.
fn release(commits: &GateHandle, pick: impl Fn(u32) -> bool) -> usize {
    let on_picked_shard = |key: &str| {
        (0..SHARDS).any(|shard| pick(shard) && key.contains(&format!("/l/c/{shard:04}/")))
    };
    commits
        .held_details()
        .into_iter()
        .filter(|(id, _, key)| on_picked_shard(key) && commits.release(*id))
        .count()
}

/// The gauge at three points of one export's life.
#[derive(Debug)]
struct Readings {
    /// All rows buffered and every shard's commit record PUT held, so no flush
    /// has ended: the level before the flush.
    before: u64,
    /// Three shards published, one PUT held.
    held: u64,
    /// All four shards published.
    after: u64,
}

async fn readings(rule: &str) -> Readings {
    let faults = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    let commits = faults.hold(Op::Put, Some("/l/c/".to_string()), Occurrence::Always);
    let store: Arc<dyn ObjectStoreBackend> = faults.clone();
    let config = ServerConfig {
        shard_count: SHARDS,
        ingest_hold: Cli::try_parse_from(["ravel-server", "--ingest-budget-refund", rule])
            .expect("the flag parses")
            .resolve_ingest_hold(),
        ..support::config(Mode::Gateway)
    };
    let running = support::start(&store, config).await;
    let base = format!("http://{}", running.http_addr);

    let response = reqwest::Client::new()
        .post(format!("{base}/v1/logs"))
        .header("authorization", format!("Bearer {}", support::TOKEN))
        .header("content-type", "application/x-protobuf")
        .header("x-ravel-ingest-mode", "buffered")
        .body(logs_body())
        .send()
        .await
        .expect("export completes");
    assert_eq!(response.status().as_u16(), 200);

    tokio::time::timeout(GIVE_UP, commits.wait_until_held(SHARDS as usize))
        .await
        .expect("every shard reaches its commit record PUT");
    assert_eq!(sample(&base, UNWRITTEN).await, ALL_ROWS);
    let before = sample(&base, GAUGE).await;

    assert_eq!(release(&commits, |shard| shard != HELD_SHARD), 3);
    until_unwritten(&base, HELD_ROWS).await;
    let published = list_all(faults.inner(), "t/").await.expect("list");
    let published = published.iter().filter(|o| o.key.contains("/l/c/")).count();
    assert_eq!(published, 3, "commit records in the store");
    let held = sample(&base, GAUGE).await;
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(sample(&base, GAUGE).await, held, "while the PUT is held");
    }
    assert_eq!(commits.held_count(), 1);

    assert_eq!(release(&commits, |shard| shard == HELD_SHARD), 1);
    until_unwritten(&base, 0).await;
    let after = sample(&base, GAUGE).await;
    assert_eq!(
        sample(&base, PEAK).await,
        before,
        "the peak keeps the export's charge after the buffer has drained"
    );
    support::stop(running).await;
    Readings {
        before,
        held,
        after,
    }
}

#[tokio::test]
async fn piece_rule_returns_the_bytes_of_stored_shards() {
    let piece = readings("piece").await;
    assert!(piece.held > 0, "{piece:?}");
    assert!(piece.held <= piece.before / 2, "{piece:?}");
    assert_eq!(piece.after, 0, "{piece:?}");

    let request = readings("request").await;
    assert!(request.before > 0, "{request:?}");
    assert_eq!(request.held, request.before, "{request:?}");
    assert_eq!(request.after, 0, "{request:?}");
}
