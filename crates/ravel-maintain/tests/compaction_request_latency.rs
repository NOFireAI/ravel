//! Request latency in the compaction ledger (issue #3853): per phase, how
//! many requests were timed, the sum of their call-site durations and the
//! longest one.
//!
//! Every test runs on tokio's paused clock over a [`FixedDelayStore`], which
//! holds each PUT, GET, HEAD and LIST for exactly [`DELAY`] before handing it
//! to an [`InstrumentedStore`]. The wrapper is the ORACLE for how many
//! requests a run issued, and the delay makes the expected latency exact: a
//! phase that issued `n` requests reads a sum of `n * DELAY` and a maximum of
//! `DELAY`, with no band.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use common::*;
use ravel_cpu_gate::{CpuGateConfig, InstantClock, ReadGate, ReadSite};
use ravel_ingest::{FormatFloorMetrics, FormatFloorPolicy};
use ravel_maintain::claim_guard::ClaimSleeper;
use ravel_maintain::read_gate::MaintainReadGate;
use ravel_maintain::{
    Bucket, ClaimParticipant, ClaimedCompaction, Clock, CompactionOutcome, CompactorConfig,
    Coordination, FixedClock, PhaseLatency, PublishOutcome, RequestLedger, RequestPhase,
    compact_bucket, compact_bucket_claimed,
};
use ravel_object_store::instrument::{InstrumentedStore, StoreMetricsSnapshot};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use uuid::Uuid;

/// How long the store holds every request, on the paused clock.
const DELAY: Duration = Duration::from_millis(7);
const DELAY_NS: u64 = 7_000_000;

/// A store that answers every PUT, GET, HEAD and LIST exactly [`DELAY`] after
/// it was issued, then counts it in the instrumented oracle.
struct FixedDelayStore {
    inner: InstrumentedStore<MemoryStore>,
}

#[async_trait::async_trait]
impl ObjectStoreBackend for FixedDelayStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        tokio::time::sleep(DELAY).await;
        self.inner.put(key, data, opts).await
    }
    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        tokio::time::sleep(DELAY).await;
        self.inner.get(key, range).await
    }
    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        tokio::time::sleep(DELAY).await;
        self.inner.head(key).await
    }
    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        tokio::time::sleep(DELAY).await;
        self.inner.list(prefix, page).await
    }
    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.inner.list_delimited(prefix).await
    }
    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }
}

/// A [`ClaimSleeper`] that returns immediately.
struct NoWait;

impl ClaimSleeper for NoWait {
    fn sleep(&self, _duration: Duration) -> futures::future::BoxFuture<'static, ()> {
        Box::pin(std::future::ready(()))
    }
}

/// Every store call the oracle saw between two snapshots: GET + PUT + HEAD +
/// LIST.
fn oracle_requests(before: &StoreMetricsSnapshot, after: &StoreMetricsSnapshot) -> u64 {
    (after.get.calls - before.get.calls)
        + (after.put.calls - before.put.calls)
        + (after.head.calls - before.head.calls)
        + (after.list_calls() - before.list_calls())
}

/// The latency a phase that issued `requests` requests must read: all of
/// them timed, `DELAY` each.
fn delayed(requests: u64) -> PhaseLatency {
    PhaseLatency {
        timed_requests: requests,
        latency_ns_sum: requests * DELAY_NS,
        latency_ns_max: if requests == 0 { 0 } else { DELAY_NS },
    }
}

/// Assert every phase's latency is exactly what its request count implies,
/// and that the phases add up to the oracle's count of the run.
fn assert_latency_matches(
    ledger: &RequestLedger,
    before: &StoreMetricsSnapshot,
    after: &StoreMetricsSnapshot,
    what: &str,
) {
    let requests = ledger.report();
    let latency = ledger.latency_report();
    let mut timed = 0u64;
    let mut sum = 0u64;
    for phase in RequestPhase::ALL {
        assert_eq!(
            latency.phase(phase),
            delayed(requests.phase(phase).requests),
            "{what}: {} timed every request at {DELAY_NS} ns",
            phase.name()
        );
        timed += latency.phase(phase).timed_requests;
        sum += latency.phase(phase).latency_ns_sum;
    }
    let oracle = oracle_requests(before, after);
    assert_eq!(
        timed, oracle,
        "{what}: timed requests equal the oracle's count"
    );
    assert_eq!(
        sum,
        oracle * DELAY_NS,
        "{what}: summed latency is the oracle's count times the delay"
    );
}

/// A claimed RLOG compaction with a format-floor policy installed issues
/// requests in every phase but `count_index` (no index is built), and each
/// phase's latency is exact: every request timed, a sum of `requests * 7 ms`
/// and a maximum of 7 ms.
///
/// The request counts are the headline fixture's
/// (`compaction_request_ledger.rs`): `list` 2, `record_read` 2,
/// `catalog_read` 2, `block_read` 2, `part_put` 1, `publish` 1 (plus the
/// record re-read when invariants evaluate). The claim adds `coordinate` 2,
/// the acquisition `CreateIfAbsent` and the completion CAS, and the policy
/// adds `floor_read` 1, the provisioning-record GET, which finds no record.
#[tokio::test(start_paused = true)]
async fn each_phase_times_every_request_at_the_stores_delay() {
    let store = FixedDelayStore {
        inner: InstrumentedStore::new(MemoryStore::new()),
    };
    let bucket = seed_rlog_two_inputs(&store.inner).await;
    let metrics = store.inner.metrics();
    let before = metrics.snapshot();

    let ledger = RequestLedger::new();
    let clock = FixedClock::new(sealed_now_ns());
    let config = CompactorConfig {
        coordination: Coordination::On,
        claim_participant: Some(
            ClaimParticipant::new(
                Uuid::from_u128(1),
                Arc::new(clock.clone()) as Arc<dyn Clock>,
            )
            .with_sleeper(Arc::new(NoWait)),
        ),
        format_floor: Some(FormatFloorPolicy::new(
            false,
            Arc::new(FormatFloorMetrics::default()),
        )),
        request_ledger: Some(ledger.clone()),
        ..CompactorConfig::default()
    };
    let outcome = compact_bucket_claimed(&store, &clock, &config, &bucket)
        .await
        .expect("compact");
    assert!(
        matches!(
            outcome,
            ClaimedCompaction::Ran(CompactionOutcome::Compacted {
                parts: 1,
                publish: PublishOutcome::Published,
            })
        ),
        "{outcome:?}"
    );
    let after = metrics.snapshot();

    let record_rereads = u64::from(ravel_invariant::EVALUATES);
    let requests = ledger.report();
    let counts: Vec<u64> = RequestPhase::ALL
        .iter()
        .map(|p| requests.phase(*p).requests)
        .collect();
    assert_eq!(
        counts,
        vec![2, 2, 2, 2, 1, 1 + record_rereads, 2, 1, 0],
        "list, record_read, catalog_read, block_read, part_put, publish, coordinate, floor_read, \
         count_index"
    );
    let latency = ledger.latency_report();
    assert_eq!(latency.list, delayed(2));
    assert_eq!(latency.record_read, delayed(2));
    assert_eq!(latency.catalog_read, delayed(2));
    assert_eq!(latency.block_read, delayed(2));
    assert_eq!(latency.part_put, delayed(1));
    assert_eq!(latency.publish, delayed(1 + record_rereads));
    assert_eq!(latency.coordinate, delayed(2));
    assert_eq!(latency.floor_read, delayed(1));
    assert_eq!(
        latency.record_read,
        PhaseLatency {
            timed_requests: 2,
            latency_ns_sum: 14_000_000,
            latency_ns_max: 7_000_000,
        },
        "two commit-record GETs of 7 ms each"
    );
    assert_latency_matches(&ledger, &before, &after, "logs");
}

/// The RLOG, RSEG and RSPAN merges time their requests the same way, with
/// their decode and encode jobs inline and with every one of them on tokio's
/// blocking pool through a read gate: every phase reads all of its requests
/// timed at the store's delay, and the phases add up to the oracle's count.
/// The paused clock does not move while a blocking job runs, so the equality
/// stays exact across `spawn_blocking`.
#[tokio::test(start_paused = true)]
async fn every_merge_times_every_request_inline_and_through_the_read_gate() {
    for (signal, gated) in [
        ("logs", false),
        ("logs", true),
        ("metrics", false),
        ("metrics", true),
        ("spans", false),
        ("spans", true),
    ] {
        let what = format!("{signal} gated={gated}");
        let store = FixedDelayStore {
            inner: InstrumentedStore::new(MemoryStore::new()),
        };
        let bucket: Bucket = if signal == "logs" {
            seed_rlog_two_inputs(&store.inner).await
        } else if signal == "metrics" {
            for (writer, seq, ts, value) in [(1u128, 1u64, 10i64, 1.0f64), (2, 2, 20, 2.0)] {
                seed_input(
                    &store.inner,
                    &InputSpec::new(
                        Uuid::from_u128(writer),
                        10,
                        seq,
                        vec![raw_series("m", &[], &[(ts, value)])],
                    ),
                )
                .await;
            }
            common::bucket()
        } else {
            seed_rspan_two_inputs(&store.inner).await
        };
        let metrics = store.inner.metrics();
        let before = metrics.snapshot();

        let ledger = RequestLedger::new();
        let clock = FixedClock::new(sealed_now_ns());
        // A floor of zero bytes sends every job to the blocking pool.
        let gate = Arc::new(ReadGate::new(
            CpuGateConfig {
                inline_floor_bytes: 0,
                ..CpuGateConfig::with_permits(2)
            },
            Arc::new(InstantClock::new()),
        ));
        let config = CompactorConfig {
            request_ledger: Some(ledger.clone()),
            read_gate: if gated {
                MaintainReadGate::new(Arc::clone(&gate))
            } else {
                MaintainReadGate::default()
            },
            ..CompactorConfig::default()
        };
        let outcome = compact_bucket(&store, &clock, &config, &bucket)
            .await
            .expect("compact");
        assert!(
            matches!(outcome, CompactionOutcome::Compacted { .. }),
            "{what} must compact, got {outcome:?}"
        );
        let after = metrics.snapshot();

        let blocking_jobs: u64 = gate
            .snapshot()
            .sites
            .iter()
            .filter(|site| site.site == ReadSite::Compaction)
            .map(|site| site.jobs)
            .sum();
        assert_eq!(
            blocking_jobs > 0,
            gated,
            "{what}: {blocking_jobs} jobs ran on the blocking pool"
        );
        let requests = ledger.report();
        assert_eq!(requests.record_read.requests, 2, "{what}: two inputs");
        assert!(requests.catalog_read.requests > 0, "{what}");
        assert!(requests.block_read.requests > 0, "{what}");
        assert!(requests.part_put.requests > 0, "{what}");
        assert_latency_matches(&ledger, &before, &after, &what);
    }
}
