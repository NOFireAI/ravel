//! ADR-5200 T2 precondition: a columnar log buffer's budget charge
//! (`est_columnar_bytes`, the lengths of the buffers its batches own) against
//! the bytes the allocator holds for that buffer.
//!
//! The buffer is built the way the shard actor holds it on the server's
//! direct OTLP log path: pieces of `PIECE_ROWS` rows (one shard's share of a
//! 2,000-line request on 4 shards), appended cell by cell with
//! `ColumnarCellAppender` as the walker does, each handed to `submit_pieces`
//! on a one-shard `LogIngestRouter` that never flushes, with the coalescer
//! running as in production. Records are modelled on the `logs_ingest_cpu`
//! bench's cluster shape (125 hosts by 40 apps, 22 to 32 record attributes,
//! a 100 to 200 byte body), with the generator of `log_shard`'s
//! `columnar_flush_under_the_inline_floor_encode_probe`.
//!
//! Held bytes are jemalloc's per-thread allocated minus deallocated counters
//! across building and buffering the pieces. jemalloc counts each allocation
//! at its size class, so the figure is what the allocator holds, capacity
//! slack and size-class rounding included. The runtime is current-thread, so
//! the shard actor's merges and coalesces run on the measuring thread. The
//! charge is the shared budget's `in_flight_bytes` once every row is
//! buffered.
//!
//! Ignored: run it with
//! `cargo test -p ravel-ingest --test columnar_charge_resident -- --ignored --nocapture`.
//! It fails when charge over held bytes leaves the band pre-registered on
//! ADR-5200's resident-bytes row, 0.8 to 1.3, at any size.

#![allow(clippy::expect_used)]

use std::sync::Arc;
use std::time::Duration;

use ravel_ingest::{
    IngestByteBudget, IngestByteBudgetLimit, IngestConfig, LogIngestRouter, PendingAckBudget,
    PieceMergesSnapshot, WriteMode,
};
use ravel_logseg::{CellValue, ColumnarCellAppender, ColumnarLogBatch, RecordFields};
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::memory::MemoryStore;
use ravel_types::TenantId;
use ravel_types::logstream::{AttrValue, LogStreamId, log_stream_id_from_preimage};

mod common;
use common::TestClock;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const BASE_NS: i64 = 1_700_000_000_000_000_000;
const PIECE_ROWS: usize = 500;
/// The writer's default `max_dynamic_columns`, the cap the server walks with.
const PIECE_COLUMN_CAP: usize = 1_000;
/// ADR-5200, Expected figures, T1 row "columnar charge over
/// allocator-resident bytes of the buffered batches".
const BAND: (f64, f64) = (0.8, 1.3);

const CONSTANTS: [&str; 48] = [
    "namespace",
    "team",
    "env",
    "tier",
    "component",
    "app_version",
    "runtime",
    "cpu_request",
    "memory_request",
    "cpu_limit",
    "memory_limit",
    "cluster",
    "region",
    "owner",
    "cost_center",
    "product",
    "release_channel",
    "deploy_strategy",
    "language",
    "framework",
    "build_id",
    "git_branch",
    "base_image",
    "log_format",
    "service_mesh",
    "ingress_class",
    "storage_class",
    "queue_name",
    "db_engine",
    "cache_backend",
    "feature_set",
    "oncall_rotation",
    "slo_tier",
    "compliance",
    "data_class",
    "partner",
    "locale",
    "timezone",
    "scheduler",
    "autoscaler",
    "network_policy",
    "secret_backend",
    "config_source",
    "tracing_backend",
    "metrics_backend",
    "alert_channel",
    "rollout_group",
    "replicas",
];
const ENUMS: [(&str, &[&str]); 6] = [
    ("http_method", &["GET", "POST", "PUT", "DELETE", "PATCH"]),
    ("status_class", &["2xx", "3xx", "4xx", "5xx"]),
    ("cache_result", &["hit", "miss", "stale"]),
    ("outcome", &["success", "failure", "retry", "timeout"]),
    ("protocol", &["http1", "http2", "grpc"]),
    ("auth_method", &["token", "mtls", "anonymous"]),
];
const HIGH: [&str; 6] = [
    "request_id",
    "trace_id",
    "path",
    "user_id",
    "duration_ms",
    "response_bytes",
];

/// A splitmix64 stream, seeded.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    }

    fn short(&mut self) -> String {
        let len = 2 + self.below(15);
        (0..len)
            .map(|_| b"abcdefghijklmnopqrstuvwxyz0123456789"[self.below(36) as usize] as char)
            .collect()
    }
}

type Fields = Vec<(String, AttrValue)>;

/// The cluster shape's fixed tables: per host its stream and three host
/// fields, per app its constant fields and the enum and high-cardinality
/// fields it carries.
struct Cluster {
    hosts: Vec<(String, Fields)>,
    apps: Vec<(String, Fields, Vec<usize>, Vec<usize>)>,
    streams: Vec<(LogStreamId, Vec<u8>)>,
}

impl Cluster {
    fn new(rng: &mut Rng) -> Self {
        let hosts: Vec<(String, Fields)> = (0..125)
            .map(|h| {
                let fields = ["zone", "instance_type", "os_image"]
                    .iter()
                    .map(|k| ((*k).to_string(), AttrValue::Str(rng.short())))
                    .collect();
                (format!("node{h:03}"), fields)
            })
            .collect();
        let apps = (0..40)
            .map(|a| {
                let n = 22 + rng.below(11) as usize;
                let k = (n + 5) / 10;
                let mut idx: Vec<usize> = (0..CONSTANTS.len()).collect();
                for i in 0..n - 2 * k {
                    idx.swap(i, i + rng.below((CONSTANTS.len() - i) as u64) as usize);
                }
                let constants = idx[..n - 2 * k]
                    .iter()
                    .map(|&f| {
                        let v = if CONSTANTS[f] == "replicas" {
                            AttrValue::I64(1 + rng.below(12) as i64)
                        } else {
                            AttrValue::Str(rng.short())
                        };
                        (CONSTANTS[f].to_string(), v)
                    })
                    .collect();
                let enums = (0..k).map(|i| (a + i) % ENUMS.len()).collect();
                let high = (0..k).map(|i| (a * 7 + i) % HIGH.len()).collect();
                (format!("app{a:02}"), constants, enums, high)
            })
            .collect::<Vec<_>>();
        let streams = (0..125 * 40)
            .map(|slot| {
                let res = vec![
                    (
                        "host.name".to_string(),
                        AttrValue::Str(hosts[slot / 40].0.clone()),
                    ),
                    (
                        "service.name".to_string(),
                        AttrValue::Str(apps[slot % 40].0.clone()),
                    ),
                ];
                let blob = ravel_logseg::stream_attrs_bytes(&res, "", "", &[]);
                (log_stream_id_from_preimage(&blob), blob)
            })
            .collect();
        Cluster {
            hosts,
            apps,
            streams,
        }
    }

    /// One `PIECE_ROWS`-row piece starting at row `first`, its rows in stream
    /// order as the walker emits them.
    fn piece(&self, rng: &mut Rng, first: usize) -> ColumnarLogBatch {
        let mut slots: Vec<(usize, usize)> = (0..PIECE_ROWS)
            .map(|i| (rng.below(125 * 40) as usize, first + i))
            .collect();
        slots.sort_unstable();
        let mut app = ColumnarCellAppender::new(PIECE_COLUMN_CAP);
        for (slot, row) in slots {
            let (host_fields, (_, constants, enums, high)) =
                (&self.hosts[slot / 40].1, &self.apps[slot % 40]);
            let (id, blob) = &self.streams[slot];
            app.start_stream(*id, blob).expect("stream");
            app.begin_record().expect("record");
            for (k, v) in host_fields.iter().chain(constants) {
                app.attr(k, CellValue::from(v)).expect("attr");
            }
            for &e in enums {
                let (key, values) = ENUMS[e];
                let v = values[rng.below(values.len() as u64) as usize];
                app.attr(key, CellValue::Str(v)).expect("enum attr");
            }
            for &h in high {
                let v = match HIGH[h] {
                    "request_id" | "trace_id" => AttrValue::Str(format!(
                        "{:016x}{:016x}",
                        rng.below(u64::MAX),
                        rng.below(u64::MAX)
                    )),
                    "path" => AttrValue::Str(format!(
                        "/api/v{}/{}/{}",
                        1 + rng.below(3),
                        rng.short(),
                        rng.below(100_000)
                    )),
                    "user_id" => AttrValue::Str(format!("user-{:06}", rng.below(1_000_000))),
                    "duration_ms" => AttrValue::I64(rng.below(30_000) as i64),
                    _ => AttrValue::I64(rng.below(2_000_000) as i64),
                };
                app.attr(HIGH[h], CellValue::from(&v)).expect("high attr");
            }
            let body_len = 100 + rng.below(101) as usize;
            let mut body = String::with_capacity(body_len);
            while body.len() < body_len {
                if !body.is_empty() {
                    body.push(' ');
                }
                body.push_str(&rng.short());
            }
            body.truncate(body_len);
            let ts = BASE_NS + row as i64;
            app.end_record(&RecordFields {
                ts_ns: ts,
                observed_ts_ns: ts,
                severity_num: 9,
                flags: 0,
                severity_text: "INFO",
                body: &body,
                trace_id: None,
                span_id: None,
            })
            .expect("end record");
        }
        app.finish().expect("piece")
    }
}

/// Bytes this thread holds in jemalloc: allocated minus deallocated, each
/// counted at its size class.
fn thread_net_bytes() -> i64 {
    use tikv_jemalloc_ctl::thread;
    let allocated = thread::allocatedp::read().expect("thread.allocatedp").get();
    let deallocated = thread::deallocatedp::read()
        .expect("thread.deallocatedp")
        .get();
    allocated as i64 - deallocated as i64
}

/// Never flushes on size, the memory backstop, age or arrival.
fn one_buffer() -> IngestConfig {
    IngestConfig {
        shard_count: 1,
        target_bytes: usize::MAX,
        max_flush_delay: Duration::from_secs(3600),
        max_flush_delay_idle: Duration::from_secs(3600),
        flush_tick: Duration::from_secs(3600),
        ..IngestConfig::default()
    }
}

/// `rows` rows buffered as pieces; returns the charge, the held bytes and the
/// coalescer's counters.
fn measure(rows: usize) -> (u64, i64, PieceMergesSnapshot) {
    let mut rng = Rng(0x5200);
    let cluster = Cluster::new(&mut rng);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited);
        let router = LogIngestRouter::new(
            one_buffer(),
            store,
            TestClock::new(BASE_NS),
            Arc::new(PendingAckBudget::new(0)),
        )
        .with_budget(Arc::clone(&budget));
        let tenant = TenantId::new("cluster");
        let count = router.peek_shard_count(tenant.hash()).unwrap_or(1);
        assert_eq!(count, 1, "one shard");
        tokio::task::yield_now().await;
        let before = thread_net_bytes();
        for first in (0..rows).step_by(PIECE_ROWS) {
            let piece = cluster.piece(&mut rng, first);
            router
                .submit_pieces(
                    tenant.clone(),
                    count,
                    vec![(0, piece)],
                    WriteMode::Buffered,
                    Duration::from_secs(5),
                    None,
                )
                .await
                .expect("submitted")
                .acks()
                .await
                .expect("buffered");
        }
        // A buffered submit returns once its piece is enqueued; the shard
        // actor merges it on this thread when the test yields.
        for _ in 0..1_000_000 {
            if router.metrics_snapshot().buffered_records_total == rows as u64 {
                break;
            }
            tokio::task::yield_now().await;
        }
        let snapshot = router.metrics_snapshot();
        assert_eq!(snapshot.buffered_records_total, rows as u64);
        assert_eq!(snapshot.flushes_by_size + snapshot.flushes_by_age, 0);
        let held = thread_net_bytes() - before;
        let charge = budget.in_flight_bytes();
        let merges = snapshot.piece_merges;
        router.shutdown().await;
        (charge, held, merges)
    })
}

#[test]
#[ignore = "allocator measurement for ADR-5200 T2; run with --ignored --nocapture"]
fn columnar_charge_over_allocator_held_bytes() {
    let mut misses = Vec::new();
    for rows in [10_000, 40_000, 80_000] {
        let (charge, held, merges) = measure(rows);
        let ratio = charge as f64 / held as f64;
        println!(
            "rows {rows}: charge {charge} bytes, held {held} bytes, charge/held {ratio:.3}, \
             {:.1} charged and {:.1} held per row, coalescer {merges:?}",
            charge as f64 / rows as f64,
            held as f64 / rows as f64,
        );
        if !(BAND.0..=BAND.1).contains(&ratio) {
            misses.push((rows, ratio));
        }
    }
    assert!(
        misses.is_empty(),
        "charge/held outside {BAND:?}: {misses:?}"
    );
}
