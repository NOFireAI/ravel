//! Request latency in the compaction ledger (issue #3853): per phase, how
//! many requests were timed, the sum of their call-site durations and the
//! longest one.
//!
//! Every test runs over a [`FixedDelayStore`], which holds each PUT, GET, HEAD
//! and LIST for [`DELAY`] before handing it to an [`InstrumentedStore`]. The
//! wrapper is the ORACLE for how many requests a run issued. All tests but one
//! run on tokio's paused clock, where the delay makes the expected latency
//! exact: a phase that issued `n` requests reads a sum of `n * DELAY` and a
//! maximum of `DELAY`, with no band. Decode time does not move that clock, so
//! the test that needs it to be non-zero runs on the real one.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use common::*;
use ravel_cpu_gate::{CpuGateConfig, InstantClock, ReadGate, ReadSite};
use ravel_ingest::{FormatFloorMetrics, FormatFloorPolicy};
use ravel_maintain::claim_guard::ClaimSleeper;
use ravel_maintain::read_gate::MaintainReadGate;
use ravel_maintain::{
    Bucket, ClaimParticipant, ClaimedCompaction, Clock, CompactionOutcome, CompactorConfig,
    Coordination, FixedClock, MigrateOutcome, PhaseLatency, PrespillWalls, PublishOutcome,
    RequestLedger, RequestPhase, RunLatencyReport, compact_bucket, compact_bucket_claimed,
    migrate_bucket_format,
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
    /// Delays served.
    delays: AtomicU64,
}

impl FixedDelayStore {
    fn new(store: MemoryStore) -> Self {
        FixedDelayStore {
            inner: InstrumentedStore::new(store),
            delays: AtomicU64::new(0),
        }
    }

    async fn delay(&self) {
        tokio::time::sleep(DELAY).await;
        self.delays.fetch_add(1, Ordering::Relaxed);
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for FixedDelayStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.delay().await;
        self.inner.put(key, data, opts).await
    }
    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.delay().await;
        self.inner.get(key, range).await
    }
    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.delay().await;
        self.inner.head(key).await
    }
    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.delay().await;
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
    let store = FixedDelayStore::new(MemoryStore::new());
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
    assert_eq!(latency.catalog_load_wall_ns, DELAY_NS);
    assert_eq!(
        latency.prespill,
        PrespillWalls {
            listing_wall_ns: DELAY_NS,
            record_reads_wall_ns: DELAY_NS,
            admit_and_claim_wall_ns: 2 * DELAY_NS,
            wall_ns: 5 * DELAY_NS,
            ..PrespillWalls::default()
        },
        "the claim's acquisition and the floor read are one after the other"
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
        let store = FixedDelayStore::new(MemoryStore::new());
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

/// Compact a logs bucket of `inputs` like-shaped inputs, `concurrency`
/// catalog loads in flight, and return the run's ledger.
async fn compact_logs(
    store: &FixedDelayStore,
    bucket: &Bucket,
    concurrency: usize,
    rlog_footer_probe_bytes: u64,
) -> RequestLedger {
    let ledger = RequestLedger::new();
    let config = CompactorConfig {
        request_ledger: Some(ledger.clone()),
        input_read_concurrency: concurrency,
        rlog_footer_probe_bytes,
        ..CompactorConfig::default()
    };
    let outcome = compact_bucket(store, &FixedClock::new(sealed_now_ns()), &config, bucket)
        .await
        .expect("compact");
    assert!(
        matches!(outcome, CompactionOutcome::Compacted { .. }),
        "{outcome:?}"
    );
    ledger
}

/// The store's delay is in the catalog load's wall and in the `catalog_read`
/// latency sum, and none of it is in the decode sum. Four inputs are read
/// through a 16-byte footer probe, so each load awaits six GETs (the probe, the
/// footer and four directory sections) and a decode timer left running across
/// any of them reads at least one delay. On the paused clock the figures are
/// exact: one load in flight waits 24 delays end to end and four wait 6, while
/// the latency sum is 24 either way.
///
/// Fails against a decode timer that wraps the whole load, awaits included.
#[tokio::test(start_paused = true)]
async fn the_stores_delay_is_in_the_catalog_load_wall_and_not_in_the_decode_sum() {
    for (concurrency, waits) in [(1usize, 24u64), (4, 6)] {
        let what = format!("concurrency {concurrency}");
        let store = FixedDelayStore::new(MemoryStore::new());
        let bucket = seed_rlog_like_inputs(&store.inner, HOUR, 4).await;
        let metrics = store.inner.metrics();
        let before = metrics.snapshot();

        let ledger = compact_logs(&store, &bucket, concurrency, 16).await;

        assert_latency_matches(&ledger, &before, &metrics.snapshot(), &what);
        let latency = ledger.latency_report();
        assert_eq!(latency.catalog_read, delayed(24), "{what}");
        assert_eq!(latency.catalog_load_wall_ns, waits * DELAY_NS, "{what}");
        assert_eq!(latency.catalog_decode_ns_sum, 0, "{what}");
    }
}

/// The pre-spill intervals of `latency` added up, the catalog load among them.
fn prespill_sum(latency: &RunLatencyReport) -> u64 {
    let PrespillWalls {
        listing_wall_ns,
        gates_wall_ns,
        record_reads_wall_ns,
        admit_and_claim_wall_ns,
        validate_and_hash_wall_ns,
        input_set_checkpoint_wall_ns,
        unwritable_check_wall_ns,
        field_union_wall_ns,
        stream_union_wall_ns,
        declared_schema_wall_ns,
        bloom_scope_wall_ns,
        plan_row_groups_wall_ns,
        plan_streams_wall_ns,
        wall_ns: _,
    } = latency.prespill;
    [
        listing_wall_ns,
        gates_wall_ns,
        record_reads_wall_ns,
        admit_and_claim_wall_ns,
        validate_and_hash_wall_ns,
        input_set_checkpoint_wall_ns,
        latency.catalog_load_wall_ns,
        unwritable_check_wall_ns,
        field_union_wall_ns,
        stream_union_wall_ns,
        declared_schema_wall_ns,
        bloom_scope_wall_ns,
        plan_row_groups_wall_ns,
        plan_streams_wall_ns,
    ]
    .iter()
    .sum()
}

/// On the paused clock a logs unit's listing, record-read and catalog-load
/// intervals are the delays their requests add at the configured concurrency,
/// every interval that awaits no request is 0, and they add up to the stretch.
/// The bucket's four commit records list in three pages of two, the last one
/// empty; the pre-publish re-list is three more, outside the stretch. Each load
/// awaits six GETs.
///
/// Fails against a stretch whose intervals all start at its start (the record
/// reads then hold the listing too), one that drops an interval, and a
/// record-read wall read off `record_read`'s latency sum, which is four delays
/// at every concurrency.
#[tokio::test(start_paused = true)]
async fn the_prespill_intervals_are_the_delays_their_requests_add() {
    for (concurrency, record_waits, load_waits) in [(1usize, 4u64, 24u64), (2, 2, 12), (4, 1, 6)] {
        let what = format!("concurrency {concurrency}");
        let store = FixedDelayStore::new(MemoryStore::with_page_size(2));
        let bucket = seed_rlog_like_inputs(&store.inner, HOUR, 4).await;
        let metrics = store.inner.metrics();
        let before = metrics.snapshot();

        let ledger = compact_logs(&store, &bucket, concurrency, 16).await;

        let after = metrics.snapshot();
        assert_latency_matches(&ledger, &before, &after, &what);
        assert_eq!(
            store.delays.load(Ordering::Relaxed),
            oracle_requests(&before, &after),
            "{what}: every request was delayed"
        );
        let latency = ledger.latency_report();
        assert_eq!(latency.list, delayed(6), "{what}");
        assert_eq!(latency.record_read, delayed(4), "{what}");
        assert_eq!(
            latency.catalog_load_wall_ns,
            load_waits * DELAY_NS,
            "{what}"
        );
        assert_eq!(
            latency.prespill,
            PrespillWalls {
                listing_wall_ns: 3 * DELAY_NS,
                record_reads_wall_ns: record_waits * DELAY_NS,
                wall_ns: (3 + record_waits + load_waits) * DELAY_NS,
                ..PrespillWalls::default()
            },
            "{what}"
        );
        assert_eq!(prespill_sum(&latency), latency.prespill.wall_ns, "{what}");
    }
}

/// The other routes and signals tile their stretch the same way, one request
/// in flight at a time: metrics and spans compactions, and a logs format
/// migration, which reads its two commit records before and after its claim
/// step and holds both walls in the one interval.
///
/// Fails against a migration that ends the record reads only once: the second
/// read is then in another interval.
#[tokio::test(start_paused = true)]
async fn the_other_routes_tile_their_prespill_stretch() {
    for route in ["metrics", "spans", "logs migration"] {
        let store = FixedDelayStore::new(MemoryStore::new());
        let bucket = match route {
            "metrics" => {
                for seq in [1u64, 2] {
                    seed_input(
                        &store.inner,
                        &InputSpec::new(
                            Uuid::from_u128(u128::from(seq)),
                            10,
                            seq,
                            vec![raw_series("m", &[], &[(seq as i64, 1.0)])],
                        ),
                    )
                    .await;
                }
                common::bucket()
            }
            "spans" => seed_rspan_two_inputs(&store.inner).await,
            _ => seed_rlog_two_inputs(&store.inner).await,
        };
        let ledger = RequestLedger::new();
        let config = CompactorConfig {
            request_ledger: Some(ledger.clone()),
            input_read_concurrency: 1,
            ..CompactorConfig::default()
        };
        let clock = FixedClock::new(sealed_now_ns());
        let record_waits = if route == "logs migration" {
            let outcome = migrate_bucket_format(&store, &clock, &config, &bucket, u32::MAX)
                .await
                .expect("migrate");
            assert!(
                matches!(outcome, MigrateOutcome::Rewritten { .. }),
                "{outcome:?}"
            );
            4
        } else {
            let outcome = compact_bucket(&store, &clock, &config, &bucket)
                .await
                .expect("compact");
            assert!(
                matches!(outcome, CompactionOutcome::Compacted { .. }),
                "{route}: {outcome:?}"
            );
            2
        };
        let latency = ledger.latency_report();
        assert!(store.delays.load(Ordering::Relaxed) > 0, "{route}");
        assert_eq!(latency.record_read, delayed(record_waits), "{route}");
        let load_waits = latency.catalog_read.timed_requests;
        assert!(load_waits >= 2, "{route}: a GET per input at least");
        assert_eq!(
            latency.catalog_load_wall_ns,
            load_waits * DELAY_NS,
            "{route}"
        );
        assert_eq!(
            latency.prespill,
            PrespillWalls {
                listing_wall_ns: DELAY_NS,
                record_reads_wall_ns: record_waits * DELAY_NS,
                wall_ns: (1 + record_waits + load_waits) * DELAY_NS,
                ..PrespillWalls::default()
            },
            "{route}"
        );
        assert_eq!(prespill_sum(&latency), latency.prespill.wall_ns, "{route}");
    }
}

/// On the real clock, with every load in flight at once, the decode sum still
/// covers every input and still leaves the delay out. No decode can start
/// before the first GET returns, one delay into the wall, and the loads decode
/// on one task, so the sum plus one delay fits in the wall. The latency sum
/// holds a delay per GET and does not.
///
/// Fails against a decode sum computed as the wall minus the GET latency,
/// which reads 0 because the latency of concurrent GETs sums past the wall,
/// and against a timer that wraps the whole load, awaits included, which reads
/// more than the wall.
#[tokio::test]
async fn concurrent_loads_report_every_inputs_decode_and_none_of_the_delay() {
    const INPUTS: u64 = 8;
    let store = FixedDelayStore::new(MemoryStore::new());
    let bucket = seed_rlog_like_inputs(&store.inner, HOUR, INPUTS).await;
    let floor = rlog_catalog_decode_floor_ns(&store.inner, &bucket).await;
    let metrics = store.inner.metrics();
    let before = metrics.snapshot();

    let ledger = compact_logs(
        &store,
        &bucket,
        INPUTS as usize,
        CompactorConfig::default().rlog_footer_probe_bytes,
    )
    .await;

    let issued = oracle_requests(&before, &metrics.snapshot());
    assert_eq!(ledger.report().total_requests(), issued);
    let latency = ledger.latency_report();
    assert_eq!(latency.catalog_read.timed_requests, INPUTS, "one GET each");
    assert!(latency.catalog_read.latency_ns_sum >= INPUTS * DELAY_NS);
    let (wall, decode) = (latency.catalog_load_wall_ns, latency.catalog_decode_ns_sum);
    assert!(
        decode >= INPUTS * floor,
        "{decode} ns decoded over {INPUTS} inputs, floor {floor} ns each"
    );
    assert!(
        decode + DELAY_NS <= wall,
        "{decode} ns decoded in a {wall} ns load that waited at least {DELAY_NS} ns"
    );
}
