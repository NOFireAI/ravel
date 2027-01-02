//! `--max-inflight-flushes-logs` reaches the logs router of a running server
//! and no other (ADR-5567 decision 2): `/metrics` shows each router's permits,
//! and with every commit record PUT held one shard runs exactly that many
//! flushes at once.
#![allow(clippy::expect_used)]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::AnyValue;
use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValueKind;
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use prost::Message;
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::fault::{FaultPlan, FaultStore, GateHandle, Occurrence, Op};
use ravel_object_store::memory::MemoryStore;
use ravel_server::{Cli, Mode, ServerConfig};
use ravel_types::TenantId;

#[path = "support/delta_ingest.rs"]
mod support;

/// Ends a wait that would otherwise hang the test.
const GIVE_UP: Duration = Duration::from_secs(30);

fn metrics_body() -> Vec<u8> {
    let gauge = support::gauge("g", &[(support::base_s(), 1.0)]);
    support::request(vec![gauge]).encode_to_vec()
}

fn logs_body() -> Vec<u8> {
    let record = LogRecord {
        time_unix_nano: support::base_s() as u64 * 1_000_000_000,
        body: Some(AnyValue {
            value: Some(AnyValueKind::StringValue("line".to_string())),
        }),
        ..Default::default()
    };
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records: vec![record],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

/// A server with one shard, and what one signal's writes do on it.
#[derive(Clone)]
struct Signal<'a> {
    base: &'a str,
    name: &'static str,
    body: Vec<u8>,
    /// The held commit record PUTs of every signal.
    commits: &'a GateHandle,
    /// The key part of this signal's commit records.
    commit_key: &'static str,
}

impl Signal<'_> {
    async fn sample(&self, name: &str, shard: &str) -> u64 {
        let series = format!(
            "{name}{{mode=\"gateway\",signal=\"{}\"{shard}}} ",
            self.name
        );
        let page = reqwest::get(format!("{}/metrics", self.base))
            .await
            .expect("metrics request completes")
            .text()
            .await
            .expect("metrics body is text");
        page.lines()
            .find_map(|line| line.strip_prefix(&series))
            .unwrap_or_else(|| panic!("no sample {series}"))
            .parse()
            .expect("a whole number")
    }

    async fn until(&self, name: &str, shard: &str, reached: impl Fn(u64) -> bool) {
        tokio::time::timeout(GIVE_UP, async {
            while !reached(self.sample(name, shard).await) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{} {name} never got there", self.name));
    }

    async fn write(&self, tenant: &str) {
        let response = reqwest::Client::new()
            .post(format!("{}/v1/{}", self.base, self.name))
            .header("authorization", format!("Bearer {tenant}"))
            .header("content-type", "application/x-protobuf")
            .header("x-ravel-ingest-mode", "buffered")
            .body(self.body.clone())
            .send()
            .await
            .expect("export completes");
        assert_eq!(response.status().as_u16(), 200, "{} {tenant}", self.name);
    }

    /// The flushes of this signal that run: each holds its permit until its
    /// commit record is stored.
    fn running(&self) -> usize {
        let held = self.commits.held_details();
        let of_signal = held
            .iter()
            .filter(|(_, _, key)| key.contains(self.commit_key));
        of_signal.count()
    }

    async fn until_running(&self, flushes: usize) {
        tokio::time::timeout(GIVE_UP, async {
            while self.running() < flushes {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            let running = self.running();
            panic!("{}: {running} flushes run, not {flushes}", self.name)
        });
        assert_eq!(self.running(), flushes, "{}", self.name);
    }

    /// Fills the shard: one tenant up to `permits - 1` flushes, its share, a
    /// second takes the last permit, and a third tenant's flush has to wait.
    async fn stops_at(&self, permits: usize) {
        assert_eq!(
            self.sample("ravel_ingest_flush_permits", "").await,
            permits as u64
        );
        for flushes in 1..permits {
            self.write("first").await;
            self.until_running(flushes).await;
        }
        self.write("first").await;
        self.until("ravel_ingest_flush_trigger_deferred_total", "", |n| n > 0)
            .await;
        assert_eq!(self.running(), permits - 1, "{}", self.name);

        self.write("second").await;
        self.until_running(permits).await;
        self.write("third").await;
        let open = permits as u64 + 1;
        self.until("ravel_ingest_shard_open_flushes", ",shard=\"0\"", |n| {
            n == open
        })
        .await;
        for _ in 0..10 {
            tokio::time::sleep(Duration::from_millis(10)).await;
            assert_eq!(self.running(), permits, "{}", self.name);
        }
    }
}

#[tokio::test]
async fn logs_shards_run_their_own_permit_count() {
    // The hold is off: a metrics shard at its limit would have it refuse the
    // logs writes.
    let cli = Cli::try_parse_from([
        "ravel-server",
        "--max-inflight-flushes-logs=16",
        "--ingest-hold-max-wait=0",
    ])
    .expect("the flags parse");
    let pair = cli.resolve_flush_concurrency().metrics_and_spans;
    let tenants: HashMap<String, TenantId> = ["first", "second", "third"]
        .into_iter()
        .map(|tenant| (tenant.to_string(), TenantId::new(tenant)))
        .collect();
    let config = ServerConfig {
        max_inflight_flushes: pair.max_inflight_flushes,
        max_queued_flushes: pair.max_queued_flushes,
        ingest_hold: cli.resolve_ingest_hold(),
        tenant_resolver: ravel_server::tenant::build_resolver(tenants, false),
        ..support::config(Mode::Gateway)
    };

    let faults = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    let commits = faults.hold(Op::Put, Some("/c/".to_string()), Occurrence::Always);
    let store: Arc<dyn ObjectStoreBackend> = faults.clone();
    let running = support::start(&store, config).await;
    let base = format!("http://{}", running.http_addr);
    let logs = Signal {
        base: &base,
        name: "logs",
        body: logs_body(),
        commits: &commits,
        commit_key: "/l/c/",
    };
    let metrics = Signal {
        base: &base,
        name: "metrics",
        body: metrics_body(),
        commits: &commits,
        commit_key: "/m/c/",
    };
    let spans = Signal {
        name: "spans",
        commit_key: "/s/c/",
        ..metrics.clone()
    };

    assert_eq!(spans.sample("ravel_ingest_flush_permits", "").await, 8);
    metrics.stops_at(8).await;
    logs.stops_at(16).await;

    let mut stopping = std::pin::pin!(support::stop(running));
    loop {
        tokio::select! {
            () = &mut stopping => break,
            () = tokio::time::sleep(Duration::from_millis(10)) => {
                for (id, _, _) in commits.held_details() {
                    commits.release(id);
                }
            }
        }
    }
}
