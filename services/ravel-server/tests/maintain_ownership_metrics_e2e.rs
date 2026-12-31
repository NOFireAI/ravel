//! End-to-end reachability test for ADR-0065's ownership and merge-memory
//! metrics. This is the designated proof that the
//! gauges are actually wired and reachable through the real `/metrics`
//! surface, not merely unit-tested against `MaintenanceOwnershipMetrics`
//! directly: it spins up TWO real `Mode::Maintain`
//! `ravel_server::start_with_admin_listener` roles (each with its own real spawned maintenance supervisor and
//! `WorkerSet`) sharing one store partition, waits for them to converge on
//! `ravel_maintain_workers_live == 2` via their own real heartbeat/liveness
//! protocol, and asserts the ownership split and the new metric families all
//! surface correctly on the real `GET /metrics` endpoint of each.
//!
//! Every test that starts a server moves one [`SteppedClock`], which the
//! servers, their store and tokio's timers share. A heartbeat or a maintenance
//! pass runs when a step makes it due, and the test reads `/metrics` once the
//! cluster status route shows that it has finished, so counts are exact.

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/stepped_clock.rs"]
mod stepped_clock;
#[path = "support/maintain_mode_all.rs"]
mod support;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use ravel_commit::keys;
use ravel_commit::publish::{self, RetryPolicy};
use ravel_commit::record::{self, NewCommitRecord};
use ravel_maintain::worker_set::{MaintainRecordKeys, owner, unit_key};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
use ravel_server::{Mode, ServerConfig};
use ravel_types::{Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId, Signal, TenantId};
use uuid::Uuid;

use stepped_clock::{
    HEARTBEAT, SteppedClock, WINDOW_BEATS, pass_current, process_id, registry_current, start, step,
    stop,
};
use support::{publish_segment, registered, sample_value, scrape};

const NS_PER_HOUR: i64 = 3_600_000_000_000;

/// Shards this test partitions across the two workers. Each shard carries
/// `MAINTAINED_SIGNALS.len()` (Metrics, Logs, Spans) units, so the total unit
/// count the two workers must jointly own is `SHARD_COUNT * 3`.
const SHARD_COUNT: u32 = 8;

const PENDING_LINE: &str =
    "ravel_maintain_l0_records_pending{mode=\"maintain\",signal=\"metrics\"}";
const FULL_SWEEP_LINE: &str = "ravel_maintain_full_sweep_passes_total{mode=\"maintain\"}";

/// Build a `Mode::Maintain` config on `clock`. Two servers built from this
/// helper against the same store constitute the two workers under test: both
/// hold one maintain key (ADR-3130), so each admits the other's signed
/// heartbeat.
fn maintain_config(clock: &SteppedClock, tenant: &TenantId) -> ServerConfig {
    let keys = MaintainRecordKeys::from_file_keys(&[[0x3C; 32]]).expect("one maintain key");
    let mut config = clock.drive(support::config(Mode::Maintain, tenant, true, Some(keys)));
    config.shard_count = SHARD_COUNT;
    config.maintain.shard_count = SHARD_COUNT;
    config.fold = ravel_server::FoldTaskConfig::default();
    config
}

/// ADR-0065's overall acceptance criterion: two real
/// `Mode::Maintain` roles, wired exactly as production spawns them, sharing
/// one store partition, converge their `ravel_maintain_workers_live` gauge to
/// 2 and jointly own every `(signal, shard)` unit with no double-pay, all
/// observed through the real `/metrics` HTTP surface. One then stops, and past
/// the liveness window the other owns every unit.
///
/// The first pass comes after the second heartbeat: with a pass every 400 s to
/// 440 s, a step to 300 s makes only the heartbeats due and a step to 500 s
/// only the passes. The first pass of each worker therefore runs over the live
/// set its second heartbeat read.
#[tokio::test]
async fn two_maintain_workers_reach_and_report_full_ownership_on_real_metrics() {
    const PASS_EVERY: Duration = Duration::from_secs(400);
    const TO_THE_PASS: Duration = Duration::from_secs(200);
    let workers_live = "ravel_maintain_workers_live{mode=\"maintain\"}";
    let units_owned = "ravel_maintain_units_owned{mode=\"maintain\"}";

    let tenant = TenantId::new("ownership-e2e");
    let store = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&store);
    publish_segment(store.as_ref(), &tenant).await;
    let config = || {
        let mut config = maintain_config(&clock, &tenant);
        config.maintain.interval = PASS_EVERY;
        config
    };
    let a = start(config(), &store).await;
    let b = start(config(), &store).await;
    let workers = [&a, &b];

    // Both records are written once both have read the registry, so each
    // admits the other at the next heartbeat.
    registry_current(&clock, &workers).await;
    clock.advance(&store, HEARTBEAT).await;
    registry_current(&clock, &workers).await;
    for worker in workers {
        let body = scrape(worker).await;
        assert_eq!(sample_value(&body, workers_live), Some(2));
        assert_eq!(sample_value(&body, FULL_SWEEP_LINE), Some(0), "no pass yet");
    }

    clock.advance(&store, TO_THE_PASS).await;
    pass_current(&clock, &workers).await;
    let bodies = [scrape(&a).await, scrape(&b).await];
    let ids = [process_id(&a).await, process_id(&b).await];
    assert_eq!(registered(&store).await, BTreeSet::from(ids));

    // Full sweeps are not per owned unit: the owner of a pair's shard 0 runs
    // the sweep of every shard of the pair (ADR-1693, the 2026-10-07 sweep
    // ownership amendment), so a worker that owns shard 0 of no signal runs
    // none. The expected figures follow from the two process ids.
    let expected_total = u64::from(SHARD_COUNT) * 3;
    let (mut owned_total, mut sweeps_total) = (0, 0);
    for (body, id) in bodies.iter().zip(ids) {
        let (mut owned, mut sweeps) = (0, 0);
        for signal in [Signal::Metrics, Signal::Logs, Signal::Spans] {
            for shard in 0..SHARD_COUNT {
                if owner(&unit_key(&tenant.hash(), signal, shard), &ids) == Some(id) {
                    owned += 1;
                    if shard == 0 {
                        sweeps += u64::from(SHARD_COUNT);
                    }
                }
            }
        }
        assert_eq!(sample_value(body, units_owned), Some(owned), "worker {id}");
        assert!(owned > 0, "worker {id} owns some unit");
        assert_eq!(
            sample_value(body, FULL_SWEEP_LINE),
            Some(sweeps),
            "worker {id}"
        );
        owned_total += owned;
        sweeps_total += sweeps;
    }
    assert_eq!(
        (owned_total, sweeps_total),
        (expected_total, expected_total),
        "the two workers own and sweep every (signal, shard) unit exactly once, no double-pay \
         (ADR-0065 decision 2)"
    );

    for (name, body) in [("a", &bodies[0]), ("b", &bodies[1])] {
        assert!(
            body.contains("ravel_maintain_units_stalled{mode=\"maintain\"}"),
            "ravel_maintain_units_stalled must be reachable on worker {name}'s /metrics"
        );
        assert!(
            body.contains("ravel_maintain_memo_warm_start_units_total{mode=\"maintain\"}"),
            "ravel_maintain_memo_warm_start_units_total must be reachable on worker {name}'s \
             /metrics"
        );
        assert!(
            body.contains("ravel_maintain_full_sweep_passes_total{mode=\"maintain\"}"),
            "ravel_maintain_full_sweep_passes_total must be reachable on worker {name}'s /metrics"
        );
        assert!(
            sample_value(
                body,
                "ravel_maintain_compactions_in_flight{mode=\"maintain\"}"
            )
            .is_some(),
            "ravel_maintain_compactions_in_flight must be reachable on worker {name}'s /metrics \
             (issue #2666)"
        );
        assert!(
            body.contains(
                "ravel_maintain_rlog_merge_peak_bytes{mode=\"maintain\",kind=\"transient\"}"
            ) && body
                .contains("ravel_maintain_rlog_merge_peak_bytes{mode=\"maintain\",kind=\"total\"}"),
            "ravel_maintain_rlog_merge_peak_bytes must be reachable on worker {name}'s /metrics, \
             for both the transient and total kinds (ADR-0065 decision 4)"
        );
    }

    // a's last heartbeat was TO_THE_PASS ago.
    stop(a).await;
    clock.advance(&store, HEARTBEAT - TO_THE_PASS).await;
    for age in 1..=WINDOW_BEATS + 1 {
        if age > 1 {
            clock.advance(&store, HEARTBEAT).await;
        }
        registry_current(&clock, &[&b]).await;
        assert_eq!(
            sample_value(&scrape(&b).await, workers_live),
            Some(if age <= WINDOW_BEATS { 2 } else { 1 }),
            "a's record is {age} heartbeats old"
        );
    }
    // The first pass seen here can have started earlier, over the live set with
    // a in it. The second starts after it, so over b alone.
    for _ in 0..2 {
        clock.advance(&store, PASS_EVERY + HEARTBEAT).await;
        pass_current(&clock, &[&b]).await;
    }
    assert_eq!(
        sample_value(&scrape(&b).await, units_owned),
        Some(expected_total),
        "b owns every unit once a is out of the live set"
    );
    stop(b).await;
}

/// Seed an unnamed-since marker (ADR-1133) for every compaction record in
/// `bucket`, as a deleting sweep would have written it at `observed_unix_ns`.
/// A running server reads the window terms from `sys/gc` and its clock,
/// so a test that needs the first tick to reclaim a chain starts it with an
/// already-aged marker.
async fn seed_aged_unnamed_markers(
    store: &dyn ObjectStoreBackend,
    bucket: &ravel_maintain::Bucket,
    observed_unix_ns: i64,
) -> usize {
    let prefix = keys::commit_shard_hour_prefix(
        &bucket.tenant_hash,
        bucket.signal,
        bucket.shard,
        bucket.ingest_hour_bucket,
    )
    .expect("bucket prefix");
    let mut seeded = 0;
    for meta in ravel_object_store::list_all(store, &prefix)
        .await
        .expect("list bucket")
    {
        if keys::parse_compaction_record_key(&meta.key).is_err() {
            continue;
        }
        let got = store
            .get(&meta.key, ravel_object_store::GetRange::Full)
            .await
            .expect("get record");
        let compaction = record::decode_compaction(got.data.as_ref()).expect("decode record");
        let marker = ravel_maintain::UnnamedMarker {
            observed_unix_ns,
            anchor: ravel_maintain::MarkerAnchor {
                kind: ravel_maintain::MarkerKind::Superseded,
                key: meta.key.clone(),
                anchor_unix_ns: compaction.created_unix_ns,
                version: got.version.0.clone(),
            },
            head_version: String::new(),
        };
        store
            .put(
                &keys::record_unnamed_marker_key(&meta.key).expect("marker key"),
                marker.encode().into(),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("seed marker");
        seeded += 1;
    }
    seeded
}

/// Build a single-worker `Mode::Maintain` config on `clock`, with `shard_count`
/// shards and `compactor` in place of
/// `CompactorConfig::default()`. Used by the L0-pending/deleted-objects
/// acceptance tests below, which need a non-default `CompactorConfig` and have
/// no ownership-split concern that would need a second worker.
fn single_worker_maintain_config(
    clock: &SteppedClock,
    tenant: &TenantId,
    shard_count: u32,
    compactor: ravel_maintain::CompactorConfig,
) -> ServerConfig {
    let mut config = maintain_config(clock, tenant);
    config.shard_count = shard_count;
    config.maintain.shard_count = shard_count;
    config.maintain.compactor = compactor;
    config
}

/// Publish one real RSEG L0 segment plus its commit record into `(tenant,
/// Metrics, shard)`, for the historical ingest-hour bucket `hour` (an actual
/// past unix hour, not `publish_segment`'s far-future placeholder), so the
/// compactor's real seal and zone checks treat it as ready to evaluate rather
/// than skipping it as unsealed. `writer_seq` distinguishes multiple segments
/// published into the same bucket.
async fn publish_l0_segment(
    store: &MemoryStore,
    tenant: &TenantId,
    shard: u32,
    hour: u32,
    writer_seq: u64,
) -> u64 {
    publish_l0_segment_with_samples(store, tenant, shard, hour, writer_seq, 1).await
}

/// [`publish_l0_segment`] with `sample_count` samples, one nanosecond apart and
/// each with its own value, so two segments can carry distinct recorded sizes.
async fn publish_l0_segment_with_samples(
    store: &MemoryStore,
    tenant: &TenantId,
    shard: u32,
    hour: u32,
    writer_seq: u64,
    sample_count: i64,
) -> u64 {
    let tenant_hash = tenant.hash();
    let writer_id = Uuid::from_u128(7);
    let created_unix_ns = i64::from(hour) * NS_PER_HOUR + 1_000_000_000;
    let labels = LabelSet::new(vec![Label {
        name: METRIC_NAME_LABEL.to_string(),
        value: "cpu".to_string(),
    }])
    .expect("valid labels");
    let series_id = SeriesId::compute(tenant, "cpu", &labels).expect("series id");
    let series = vec![SeriesInput {
        series_id,
        labels,
        samples: (0..sample_count)
            .map(|offset| Sample {
                ts_ns: created_unix_ns + offset,
                value: writer_seq as f64 + offset as f64,
            })
            .collect(),
    }];
    let identity = SegmentIdentity {
        tenant_hash: tenant_hash.0,
        shard,
        writer_id: writer_id.to_string(),
        writer_epoch: 1,
        writer_seq,
    };
    let min_ingest_ts_ns = created_unix_ns - 1_000;
    let max_ingest_ts_ns = created_unix_ns;
    let bounds = IngestBounds {
        min_ingest_ts_ns,
        max_ingest_ts_ns,
    };
    let written = SegmentWriter::write(series, identity, bounds).expect("write segment");
    let rec = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Metrics,
        shard,
        writer_id,
        writer_epoch: 1,
        writer_seq,
        object_size: written.bytes.len() as u64,
        content_hash: written.summary.blake3,
        sample_count: written.summary.sample_count,
        series_count: written.summary.series_count,
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        min_ingest_ts_ns,
        max_ingest_ts_ns,
        segment_format_version: 1,
        created_unix_ns,
        ingest_hour_bucket: hour,
    })
    .expect("valid record");
    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    store
        .put(&data_key, written.bytes, PutOptions::default())
        .await
        .expect("put data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish commit record");
    rec.object_size
}

/// Issue #1729 acceptance test: the L0-pending gauge and the deleted-objects
/// counter are actually fed from the compaction scan and `SweepReport`, with
/// exact magnitudes, not merely present or nonzero.
///
/// Two historical (already-sealed) buckets on one shard:
/// - Bucket A gets exactly one L0 segment at the start (below
///   `DEFAULT_MIN_COMPACTION_INPUTS` = 2), so the first tick's scan reports it
///   `BelowMinInputs { count: 1 }` and `ravel_maintain_l0_records_pending`
///   reads exactly 1. A second segment is then published into the same
///   bucket, crossing the threshold; the next tick compacts it, and the
///   gauge must drop back to exactly 0 -- a drop of exactly the 1 L0 record
///   that had been sitting pending.
/// - Bucket B is compacted directly through `ravel_maintain::compact_bucket`
///   BEFORE the server starts, using a `FixedClock` set to shortly after that
///   bucket's own historical hour: the resulting compaction record's
///   `created_unix_ns` is old enough, relative to the clock the running
///   server's sweep uses, that rule 2's protection horizon
///   (`DEFAULT_PROTECTION_HORIZON_NS`, about 25h) has already elapsed by the
///   time the server's first tick runs. That tick's sweep therefore deletes
///   bucket B's two now-superseded L0 commit records and their two data
///   objects immediately, without the test stepping over the horizon, and
///   `ravel_maintain_objects_deleted_total` must read exactly 2 for both the
///   `superseded_records_deleted` and `superseded_data_deleted` kinds, and
///   exactly 0 for the other two kinds (nothing orphaned or unreferenced in
///   this scenario).
///
/// Bucket A's own fresh compaction (mid-test) is deliberately never swept
/// within this test's window: its compaction record's `created_unix_ns` is
/// the time the tick ran at, so rule 2's horizon has not elapsed. The
/// final assertion checks the deleted-objects counters are UNCHANGED after
/// that compaction, which would catch an implementation that (wrongly)
/// raised them on compaction rather than on an actual sweep-confirmed
/// delete.
///
/// `interior_reverify_ns` is set to 0 in this test's `CompactorConfig`: the
/// default 6-hour re-verify cadence would let the memo mark bucket A
/// terminal after the first tick and skip re-listing it, missing the second
/// segment for 6 hours. Zero disables that skip entirely
/// (`MaintainMemo::is_fresh_terminal` is never fresh at a non-positive
/// interval) and also makes `full_sweep_due` true on every tick, so the
/// unscoped sweep (which is what reaches bucket B, outside this tick's
/// head/tail zone) runs every time rather than only on a cold memo.
#[tokio::test]
async fn one_tick_drops_pending_by_compacted_count_and_raises_deleted_by_swept_count() {
    let tenant = TenantId::new("l0-pending-deleted-e2e");
    let store = Arc::new(MemoryStore::new());

    let clock = SteppedClock::new(&store);
    let current_hour = (clock.now_ns() / NS_PER_HOUR) as u32;
    let bucket_a_hour = current_hour - 35;
    let bucket_b_hour = current_hour - 40;

    // Bucket A: one L0 segment, below the default min_compaction_inputs (2).
    publish_l0_segment(store.as_ref(), &tenant, 0, bucket_a_hour, 1).await;

    // Bucket B: two L0 segments, then compacted offline with a historical
    // clock so its compaction record is already outside the protection
    // horizon relative to the clock the running server will use.
    publish_l0_segment(store.as_ref(), &tenant, 0, bucket_b_hour, 101).await;
    publish_l0_segment(store.as_ref(), &tenant, 0, bucket_b_hour, 102).await;

    let compactor = ravel_maintain::CompactorConfig {
        interior_reverify_ns: 0,
        ..ravel_maintain::CompactorConfig::default()
    };
    let bucket_b = ravel_maintain::Bucket::new(tenant.hash(), Signal::Metrics, 0, bucket_b_hour);
    let pre_compact_clock = ravel_maintain::FixedClock::new(
        bucket_b.end_ns() + compactor.seal_margin_ns() + 60_000_000_000,
    );
    let pre_compact_outcome = ravel_maintain::compact_bucket(
        store.as_ref(),
        &pre_compact_clock,
        &ravel_maintain::CompactorConfig::default(),
        &bucket_b,
    )
    .await
    .expect("pre-compact bucket B");
    assert!(
        matches!(
            pre_compact_outcome,
            ravel_maintain::CompactionOutcome::Compacted { .. }
        ),
        "bucket B must actually compact its two L0 inputs before the server ever starts: {pre_compact_outcome:?}"
    );
    assert_eq!(
        seed_aged_unnamed_markers(
            store.as_ref(),
            &bucket_b,
            ravel_maintain::Clock::now_ns(&pre_compact_clock),
        )
        .await,
        1,
        "bucket B's one compaction record gets an aged marker"
    );

    let server = start(
        single_worker_maintain_config(&clock, &tenant, 1, compactor),
        &store,
    )
    .await;

    const RECORDS_DELETED_LINE: &str = "ravel_maintain_objects_deleted_total{mode=\"maintain\",kind=\"superseded_records_deleted\"}";
    const DATA_DELETED_LINE: &str =
        "ravel_maintain_objects_deleted_total{mode=\"maintain\",kind=\"superseded_data_deleted\"}";
    const QUARANTINE_LINE: &str =
        "ravel_maintain_objects_deleted_total{mode=\"maintain\",kind=\"quarantine_reaped\"}";
    const UNREFERENCED_PARTS_LINE: &str = "ravel_maintain_objects_deleted_total{mode=\"maintain\",kind=\"unreferenced_parts_deleted\"}";

    // The first tick: bucket A pending at exactly 1 (BelowMinInputs{count: 1})
    // and bucket B's two superseded L0 records and two data objects swept, with
    // the other two kinds untouched.
    registry_current(&clock, &[&server]).await;
    step(&clock, &store, &[&server]).await;
    let baseline = scrape(&server).await;
    assert_eq!(sample_value(&baseline, PENDING_LINE), Some(1), "bucket A");
    assert_eq!(
        sample_value(&baseline, RECORDS_DELETED_LINE),
        Some(2),
        "bucket B's superseded records"
    );
    assert_eq!(
        sample_value(&baseline, DATA_DELETED_LINE),
        Some(2),
        "bucket B's superseded data objects"
    );
    assert_eq!(
        sample_value(&baseline, QUARANTINE_LINE),
        Some(0),
        "no orphan quarantine reaping occurs in this scenario"
    );
    assert_eq!(
        sample_value(&baseline, UNREFERENCED_PARTS_LINE),
        Some(0),
        "no unreferenced parts exist in this scenario"
    );

    // Cross bucket A's threshold: a second segment brings it to exactly
    // min_compaction_inputs (2).
    publish_l0_segment(store.as_ref(), &tenant, 0, bucket_a_hour, 2).await;

    step(&clock, &store, &[&server]).await;
    let compacted = scrape(&server).await;
    assert_eq!(
        sample_value(&compacted, PENDING_LINE),
        Some(0),
        "the next tick compacts bucket A once it reaches min_compaction_inputs, dropping \
         l0_records_pending from 1 to exactly 0"
    );

    // Bucket A's own compaction just happened at the clock's time, so its two
    // now-superseded L0 records are still well inside the protection horizon:
    // the deleted-objects counters must be exactly unchanged.
    assert_eq!(sample_value(&compacted, RECORDS_DELETED_LINE), Some(2));
    assert_eq!(sample_value(&compacted, DATA_DELETED_LINE), Some(2));
    assert_eq!(sample_value(&compacted, QUARANTINE_LINE), Some(0));
    assert_eq!(sample_value(&compacted, UNREFERENCED_PARTS_LINE), Some(0));

    stop(server).await;
}

/// One pending bucket of the fixture below: `(tenant, shard, hours before the
/// current hour, L0 records published into it)`.
struct PendingBucket {
    tenant: &'static str,
    shard: u32,
    hours_ago: u32,
    records: u64,
}

/// Four buckets, four different record counts, two shards, two tenants. Every
/// count stays below `MIN_COMPACTION_INPUTS` below, so no bucket ever compacts
/// and the population is constant for the whole test.
const PENDING_FIXTURE: [PendingBucket; 4] = [
    PendingBucket {
        tenant: "l0-sum-e2e-a",
        shard: 0,
        hours_ago: 35,
        records: 1,
    },
    PendingBucket {
        tenant: "l0-sum-e2e-a",
        shard: 0,
        hours_ago: 36,
        records: 2,
    },
    PendingBucket {
        tenant: "l0-sum-e2e-a",
        shard: 1,
        hours_ago: 37,
        records: 3,
    },
    PendingBucket {
        tenant: "l0-sum-e2e-b",
        shard: 1,
        hours_ago: 38,
        records: 4,
    },
];

/// `min_compaction_inputs` for the fixture above: high enough that a bucket can
/// hold 1, 2, 3 or 4 L0 records and still report `BelowMinInputs { count }`
/// with that exact count. At the default of 2 every pending bucket holds
/// exactly one record, so a per-bucket sum, "the last bucket wins" and a
/// hardcoded 1 are indistinguishable.
const MIN_COMPACTION_INPUTS: usize = 5;

/// Issue #1729 acceptance test for the gauge's AGGREGATION, which the
/// exact-magnitude test above cannot reach with its single one-record bucket.
///
/// The fixture is four buckets holding 1, 2, 3 and 4 L0 records, spread over
/// two shards of two tenants, so `ravel_maintain_l0_records_pending{signal=
/// "metrics"}` must read exactly 10 (1+2+3+4) on this process: the gauge is a
/// per-process total over every owned `(tenant, shard)`, not one unit's last
/// value. Each of the three wrong answers this fixture was built to separate
/// reads differently: "the last unit written wins" reads 1, 2, 3 or 4 depending
/// on which unit the tick visited last, a per-tenant total reads 6 or 4, and a
/// hardcoded 1 reads 1.
///
/// `interior_reverify_ns` is left at its DEFAULT (6 h), unlike the test above
/// which disables it. That is the point of this test: after the first tick the
/// memo marks every one of these below-threshold interior buckets terminal, and
/// each later tick skips it without evaluating it. The gauge must still read
/// exactly 10 on those ticks, so the hold loop below re-reads it after each of
/// five more ticks and requires the exact total every time. A sum built only
/// from buckets a tick actually evaluated reads 0 there, which is the sawtooth
/// an operator would see for 71 of every 72 ticks at the production defaults.
///
/// `ravel_maintain_full_sweep_passes_total` is read alongside as the proof that
/// the hold window really is on the memo cadence rather than still cold: it
/// counts one pass per owned unit on the cold first tick and then nothing until
/// `interior_reverify_ns` elapses, so a frozen counter across the window means
/// the memo's skip path is what those ticks took.
#[tokio::test]
async fn l0_pending_gauge_sums_every_owned_bucket_including_memo_skipped_ones() {
    let tenant_a = TenantId::new(PENDING_FIXTURE[0].tenant);
    let store = Arc::new(MemoryStore::new());

    // The fixture's whole point is that it spans more than one shard and more
    // than one tenant, so a per-unit or per-tenant gauge reads short of the
    // total. Pin that shape here: a later edit that collapses it to one shard
    // or one tenant fails at this line rather than silently weakening every
    // assertion below.
    let mut tenants: Vec<&str> = PENDING_FIXTURE.iter().map(|b| b.tenant).collect();
    tenants.sort_unstable();
    tenants.dedup();
    let mut shards: Vec<u32> = PENDING_FIXTURE.iter().map(|b| b.shard).collect();
    shards.sort_unstable();
    shards.dedup();
    assert_eq!(tenants.len(), 2, "the fixture must span two tenants");
    assert_eq!(shards.len(), 2, "the fixture must span two shards");

    let clock = SteppedClock::new(&store);
    let current_hour = (clock.now_ns() / NS_PER_HOUR) as u32;

    // `writer_seq` is unique across the whole fixture, not just within a
    // bucket: the L0 data key is built from (tenant, signal, shard, writer id,
    // epoch, seq, content hash) with no ingest hour in it, so a repeated seq
    // would rest on the segment bodies differing to stay distinct.
    let mut writer_seq = 0u64;
    let mut expected_total = 0u64;
    for bucket in &PENDING_FIXTURE {
        let tenant = TenantId::new(bucket.tenant);
        for _ in 0..bucket.records {
            writer_seq += 1;
            publish_l0_segment(
                store.as_ref(),
                &tenant,
                bucket.shard,
                current_hour - bucket.hours_ago,
                writer_seq,
            )
            .await;
        }
        expected_total += bucket.records;
    }
    assert_eq!(
        expected_total, 10,
        "the fixture's four buckets hold 1+2+3+4 L0 records"
    );

    let compactor = ravel_maintain::CompactorConfig {
        min_compaction_inputs: MIN_COMPACTION_INPUTS,
        ..ravel_maintain::CompactorConfig::default()
    };
    let mut config = single_worker_maintain_config(&clock, &tenant_a, 2, compactor);
    // `fold_tenants` is what the server hands maintenance as the fallback
    // allow-list for tenants carrying no config record, and both of the
    // fixture's tenants are that kind. With only tenant A on the list the second
    // tenant is never maintained and the gauge reads 6 rather than 10.
    config.fold_tenants = tenants
        .iter()
        .map(|name| TenantId::new(*name).hash())
        .collect();
    let server = start(config, &store).await;

    registry_current(&clock, &[&server]).await;
    step(&clock, &store, &[&server]).await;
    let first = scrape(&server).await;
    assert_eq!(
        sample_value(&first, PENDING_LINE),
        Some(expected_total),
        "one maintenance cycle must publish the whole owned population, 1+2+3+4 = 10 L0 records \
         across two shards of two tenants, as a single \
         ravel_maintain_l0_records_pending{{signal=\"metrics\"}} sample"
    );
    assert_eq!(
        sample_value(&first, FULL_SWEEP_LINE),
        Some(12),
        "the cold tick sweeps two shards of three signals of two tenants"
    );

    // Hold across more ticks. Every one skips all four buckets through the
    // memo (`interior_reverify_ns` is the default 6 h here), and the published
    // total must be the same 10.
    for tick in 2..=6 {
        step(&clock, &store, &[&server]).await;
        let body = scrape(&server).await;
        assert_eq!(
            sample_value(&body, PENDING_LINE),
            Some(expected_total),
            "a memo-skipped below-threshold bucket must keep contributing its last known L0 \
             record count, so the gauge stays at the full population of 10 instead of \
             sawtoothing toward 0 between re-verifies (tick {tick})"
        );
        assert_eq!(
            sample_value(&body, FULL_SWEEP_LINE),
            Some(12),
            "tick {tick} must sit on the memo cadence: no unit may have taken another full sweep \
             pass, which is what proves it skipped the fixture's buckets instead of re-evaluating \
             them"
        );
    }

    stop(server).await;
}

/// Render the real `/metrics` exposition for a `Mode::Maintain` process whose
/// only populated family is the maintenance-safety one, from `safety` as the
/// handler snapshots it on every scrape.
fn render_safety_exposition(safety: &ravel_server::maintain::MaintenanceSafetyMetrics) -> String {
    use ravel_server::metrics::{
        AdmissionCountersSnapshot, CatalogCountersSnapshot, IngestBufferBudgetSnapshot,
        MaintenanceSafetySnapshot, MemoryBudgetSnapshot,
    };
    let snapshot = MaintenanceSafetySnapshot::from_metrics(safety, 0);
    ravel_server::metrics::render(
        Mode::Maintain,
        &ravel_server::metrics::StoreFamilySnapshot::default(),
        &[],
        &CatalogCountersSnapshot::default(),
        None,
        Some(&snapshot),
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        &AdmissionCountersSnapshot::default(),
        &[],
        0,
        IngestBufferBudgetSnapshot::default(),
        ravel_server::metrics::PendingStrictAckSnapshot::default(),
        None,
        None,
        &[],
        None,
        ravel_server::mem_stats::AllocatorStats::Other { name: "test" },
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        MemoryBudgetSnapshot::default(),
        false,
    )
}

/// The clock the fixture below starts from: half past hour 500_000, so every
/// bucket hour it names is a whole number of hours before it.
const TICK_1_NS: i64 = 500_000 * NS_PER_HOUR + NS_PER_HOUR / 2;
/// The second tick's clock: 48 h later, past rule 2's protection horizon
/// (about 25 h), rule 3's part age gate (25 h) and the tombstone's own
/// protection horizon, and still inside the quarantine horizon's reach of the
/// seeded quarantine object's timestamp (see below).
const TICK_2_NS: i64 = TICK_1_NS + 48 * NS_PER_HOUR;
/// The retention window the fixture tenant carries: 30 days.
const RETENTION_WINDOW_NS: i64 = 30 * 24 * NS_PER_HOUR;
/// L0 depth of the bucket that compacts on tick 2.
const COMPACTING_DEPTH: u64 = 3;
/// L0 depth of the bucket that stays below threshold on both ticks.
const RESIDENT_DEPTH: u64 = 1;
/// Bytes of the unreferenced L1 part rule 3 deletes on tick 2.
const UNREFERENCED_PART_LEN: usize = 1_000;
/// Bytes of the quarantined object the reaper deletes on tick 2.
const QUARANTINED_LEN: usize = 234;

/// Issue #1729 acceptance test for all four throughput and backlog families,
/// driven by two deterministic ticks of [`ravel_server::maintain::run_tick_with_clock`]
/// under a [`ravel_maintain::FixedClock`] and read back from the real
/// exposition. No wall-clock wait: each tick runs to completion before its
/// assertions, and the clock only moves between ticks.
///
/// Fixture on one tenant, `Metrics` shard 0:
/// - bucket A, 35 h before tick 1: `COMPACTING_DEPTH` (3) L0 records;
/// - bucket C, 36 h before tick 1: `RESIDENT_DEPTH` (1) L0 record;
/// - bucket B, 40 h before tick 1: two L0 records compacted offline one hour
///   before tick 1, plus one unreferenced L1 part of `UNREFERENCED_PART_LEN`
///   bytes seeded after that compaction;
/// - bucket R, 31 days before tick 1: one L0 record, past the tenant's 30-day
///   retention window;
/// - one quarantined object of `QUARANTINED_LEN` bytes, quarantined one hour
///   short of the quarantine horizon at tick 1.
///
/// Tick 1 runs at `min_compaction_inputs = 4`, so A (3) and C (1) are both
/// pending: the gauge reads exactly 4. Nothing is old enough to sweep yet, so
/// every deleted and reclaimed figure reads 0. R is tombstoned, still present,
/// and its one event is 1 s into its hour, so it expires at `hour h + 1 s +
/// 30 d` and the lag reads exactly 24.5 h less 1 s = 88199 s, where the hour's
/// nominal deadline would read 23.5 h (issue #2073).
///
/// Tick 2 runs 48 h later at `min_compaction_inputs = 2`. A compacts its three
/// records; C stays below threshold. The pending gauge must drop by exactly
/// the compacted count, 4 to 1. B's compaction record is now past the
/// protection horizon, so rule 2 deletes exactly its two input records and
/// their two data objects; the part and the quarantined object are past their
/// own gates, so rule 3 and the reaper delete exactly one each. The reclaimed
/// bytes counter must rise by exactly `UNREFERENCED_PART_LEN + QUARANTINED_LEN`
/// plus the two B inputs' recorded `object_size`: the listed sizes of the two
/// size-listed deletions and the commit records' sizes of the superseded data
/// (issue #2073), and nothing else. R's
/// tombstone is past its horizon, the bucket is physically swept, and no
/// expired bucket is left present, so the lag gauge falls to 0.
///
/// Raising `min_compaction_inputs` between ticks is the one way to compact a
/// bucket's whole pending depth in a single tick without publishing a new
/// record into it, which would make the drop differ from the compacted count.
#[tokio::test]
async fn one_clocked_tick_moves_every_backlog_and_throughput_figure_by_the_exact_fixture_count() {
    use ravel_maintain::{
        CompactorConfig, FixedClock, MaintainMemo, RetentionConfig, RetentionPolicy, WorkerSet,
    };
    use ravel_server::maintain::{MaintenanceOwnershipMetrics, MaintenanceSafetyMetrics};

    let tenant = TenantId::new("throughput-e2e");
    let tenant_hash = tenant.hash();
    let store = Arc::new(MemoryStore::new());
    // Every seeded object's last-modified time is tick 1, so rule 3's age gate
    // on the unreferenced part is shut on tick 1 and open on tick 2.
    store.set_clock_ms((TICK_1_NS / 1_000_000) as u64);

    let tick_1_hour = (TICK_1_NS / NS_PER_HOUR) as u32;
    let hour_a = tick_1_hour - 35;
    let hour_c = tick_1_hour - 36;
    let hour_b = tick_1_hour - 40;
    let hour_r = tick_1_hour - 31 * 24;

    let mut writer_seq = 0u64;
    let mut bucket_b_input_sizes = Vec::new();
    for (hour, depth) in [
        (hour_a, COMPACTING_DEPTH),
        (hour_c, RESIDENT_DEPTH),
        (hour_b, 2),
        (hour_r, 1),
    ] {
        for index in 0..depth {
            writer_seq += 1;
            // Bucket B's inputs carry one and 64 samples, so their recorded
            // sizes differ and one size charged for both cannot pass.
            let samples = if hour == hour_b && index == 1 { 64 } else { 1 };
            let size = publish_l0_segment_with_samples(
                store.as_ref(),
                &tenant,
                0,
                hour,
                writer_seq,
                samples,
            )
            .await;
            if hour == hour_b {
                bucket_b_input_sizes.push(size);
            }
        }
    }
    assert_ne!(
        bucket_b_input_sizes[0], bucket_b_input_sizes[1],
        "bucket B's inputs have distinct recorded sizes"
    );
    let bucket_b_input_bytes: u64 = bucket_b_input_sizes.iter().sum();

    let bucket_b = ravel_maintain::Bucket::new(tenant_hash, Signal::Metrics, 0, hour_b);
    let offline = ravel_maintain::compact_bucket(
        store.as_ref(),
        &FixedClock::new(TICK_1_NS - NS_PER_HOUR),
        &CompactorConfig::default(),
        &bucket_b,
    )
    .await
    .expect("pre-compact bucket B");
    assert!(
        matches!(offline, ravel_maintain::CompactionOutcome::Compacted { .. }),
        "bucket B must compact its two L0 inputs before tick 1: {offline:?}"
    );

    let part_key = keys::l1_part_key(
        &tenant_hash,
        Signal::Metrics,
        0,
        hour_b,
        "00000000000000ff",
        7,
        "00000000000000ee",
    )
    .expect("part key");
    store
        .put(
            &part_key,
            vec![0u8; UNREFERENCED_PART_LEN].into(),
            PutOptions::default(),
        )
        .await
        .expect("put unreferenced part");

    let quarantined_original = keys::data_key(
        &tenant_hash,
        Signal::Metrics,
        0,
        Uuid::from_u128(99),
        1,
        1,
        &[9u8; 32],
    )
    .expect("data key");
    let quarantined_at_ns =
        TICK_1_NS - ravel_maintain::config::DEFAULT_QUARANTINE_HORIZON_NS + NS_PER_HOUR;
    store
        .put(
            &format!("quarantine/{quarantined_original}/q{quarantined_at_ns:020}"),
            vec![0u8; QUARANTINED_LEN].into(),
            PutOptions::default(),
        )
        .await
        .expect("put quarantined object");

    // The pinned-query window (ADR-1133) zeroed, so tick 2 reclaims bucket B
    // and sweeps bucket R in the tick that first finds them unnamed.
    let tick_config = |min_compaction_inputs: usize| CompactorConfig {
        min_compaction_inputs,
        interior_reverify_ns: 0,
        max_query_duration_ns: 0,
        head_cache_ttl_ns: 0,
        clock_skew_allowance_ns: 0,
        ..CompactorConfig::default()
    };
    let retention = RetentionConfig::from_policy(
        RetentionPolicy {
            default: None,
            tenants: vec![(tenant.as_str().to_string(), RETENTION_WINDOW_NS)],
        },
        &CompactorConfig::default(),
        ravel_maintain::config::DEFAULT_MAX_INGEST_LAG_NS,
    )
    .expect("valid retention config");

    let mut memo = MaintainMemo::new(0);
    let safety = MaintenanceSafetyMetrics::default();
    let ownership = MaintenanceOwnershipMetrics::new(3);
    let worker = WorkerSet::with_defaults(0);
    let live_set = worker.solo_live_set();

    const LAG_LINE: &str =
        "ravel_maintain_retention_lag_seconds{mode=\"maintain\",signal=\"metrics\"}";
    const BYTES_LINE: &str =
        "ravel_maintain_bytes_reclaimed_total{mode=\"maintain\",signal=\"metrics\"}";
    const DELETED_KINDS: [&str; 4] = [
        "superseded_records_deleted",
        "superseded_data_deleted",
        "unreferenced_parts_deleted",
        "quarantine_reaped",
    ];
    let deleted = |body: &str, kind: &str| {
        sample_value(
            body,
            &format!("ravel_maintain_objects_deleted_total{{mode=\"maintain\",kind=\"{kind}\"}}"),
        )
    };

    // Tick 1.
    safety.begin_scan_cycle();
    let report_1 = ravel_server::maintain::run_tick_with_clock(
        &FixedClock::new(TICK_1_NS),
        store.as_ref(),
        &tenant_hash,
        &tick_config(4),
        &retention,
        1,
        &mut memo,
        &safety,
        &ownership,
        &worker,
        &live_set,
    )
    .await;
    safety.publish_scan_cycle();
    assert_eq!(
        report_1.retired, 1,
        "tick 1 tombstones bucket R: {report_1:?}"
    );
    assert_eq!(
        report_1.compacted, 0,
        "nothing reaches threshold 4: {report_1:?}"
    );

    let body_1 = render_safety_exposition(&safety);
    let pending_1 = sample_value(&body_1, PENDING_LINE).expect("pending sample");
    assert_eq!(
        pending_1,
        COMPACTING_DEPTH + RESIDENT_DEPTH,
        "tick 1: buckets A and C are both below threshold 4"
    );
    for kind in DELETED_KINDS {
        assert_eq!(
            deleted(&body_1, kind),
            Some(0),
            "tick 1: nothing is old enough to delete ({kind})"
        );
    }
    assert_eq!(
        sample_value(&body_1, BYTES_LINE),
        Some(0),
        "tick 1: nothing reclaimed"
    );
    // R's one event is 1 s into its hour, so it expires 3599 s before the
    // hour's nominal deadline would put it.
    let expiry_r = i64::from(hour_r) * NS_PER_HOUR + 1_000_000_000 + RETENTION_WINDOW_NS;
    assert_eq!(TICK_1_NS - expiry_r, 88_199_000_000_000);
    assert_eq!(
        sample_value(&body_1, LAG_LINE),
        Some(88_199),
        "tick 1: bucket R is tombstoned and still present, 24.5 h less 1 s past its expiry"
    );

    // Tick 2.
    safety.begin_scan_cycle();
    let report_2 = ravel_server::maintain::run_tick_with_clock(
        &FixedClock::new(TICK_2_NS),
        store.as_ref(),
        &tenant_hash,
        &tick_config(2),
        &retention,
        1,
        &mut memo,
        &safety,
        &ownership,
        &worker,
        &live_set,
    )
    .await;
    safety.publish_scan_cycle();
    assert_eq!(
        report_2.compacted, 1,
        "tick 2 compacts bucket A: {report_2:?}"
    );

    let body_2 = render_safety_exposition(&safety);
    let pending_2 = sample_value(&body_2, PENDING_LINE).expect("pending sample");
    assert_eq!(
        pending_1.checked_sub(pending_2),
        Some(COMPACTING_DEPTH),
        "tick 2: the pending gauge drops by exactly bucket A's compacted depth"
    );
    assert_eq!(
        pending_2, RESIDENT_DEPTH,
        "bucket C is still pending at threshold 2"
    );
    for (kind, expected) in [
        ("superseded_records_deleted", 2),
        ("superseded_data_deleted", 2),
        ("unreferenced_parts_deleted", 1),
        ("quarantine_reaped", 1),
    ] {
        assert_eq!(
            deleted(&body_2, kind).and_then(|now| now.checked_sub(deleted(&body_1, kind)?)),
            Some(expected),
            "tick 2: the deleted counter for {kind} rises by exactly the swept count"
        );
    }
    assert_eq!(
        sample_value(&body_2, BYTES_LINE)
            .and_then(|now| now.checked_sub(sample_value(&body_1, BYTES_LINE)?)),
        Some((UNREFERENCED_PART_LEN + QUARANTINED_LEN) as u64 + bucket_b_input_bytes),
        "tick 2: reclaimed bytes rise by exactly the listed sizes of the deleted part and the \
         reaped quarantine object, plus the recorded sizes of bucket B's two superseded inputs"
    );
    assert_eq!(
        sample_value(&body_2, LAG_LINE),
        Some(0),
        "tick 2: bucket R is swept, so no expired bucket is left present"
    );
}
