//! Two `--mode all` processes without `--maintain-key-file` on one bucket
//! (issue #3853). Each signs its maintain-worker record under its own
//! ephemeral key, rejects the other's record, sees a live set of itself alone
//! and so owns, and walks, every unit. Both reach the same sealed bucket.
//!
//! What keeps that correct is the compaction record's `CreateIfAbsent` PUT:
//! its key is derived from the bucket and the hash of its input set, so two
//! runs over one sealed bucket race for one key and exactly one PUT lands. The
//! bucket claim (ADR-1029) is keyed by the bucket alone, not by the process or
//! the maintain key, so with claims on (the default) it still keeps the second
//! process from building; with claims off both build and the loser converges.
//!
//! Its own binary because it counts log lines through a process-global
//! subscriber.
//!
//! Both servers run on one runtime thread: a gate that holds the record PUT
//! fixes the order of the race, not the scheduler. They share one
//! [`SteppedClock`] with their store and tokio's timers, so the first pass of
//! each starts when the test moves it.

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/stepped_clock.rs"]
mod stepped_clock;
#[path = "support/maintain_mode_all.rs"]
mod support;

use std::sync::{Arc, Mutex};

use ravel_commit::keys;
use ravel_commit::publish::{self, RetryPolicy};
use ravel_commit::record::{self, NewCommitRecord};
use ravel_object_store::fault::{FaultPlan, FaultStore, GateHandle, Occurrence, Op};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, list_all};
use ravel_proto::commit::v1::CompactionRecord;
use ravel_segment::{IngestBounds, ReaderLimits, SegmentIdentity, SegmentWriter, SeriesInput};
use ravel_server::{Mode, Running};
use ravel_types::{Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId, Signal, TenantId};
use uuid::Uuid;

use stepped_clock::{
    HEARTBEAT, MAX_POLLS, POLL_PAUSE, SteppedClock, WINDOW_BEATS, pass_current, registry_current,
    release, start, step, stop, wait_held, wait_until,
};
use support::{config, sample_value, scrape};

const NS_PER_HOUR: i64 = 3_600_000_000_000;
/// Samples in each of the bucket's two L0 segments.
const SAMPLES: i64 = 1_000;

#[derive(Clone)]
struct CapturedLog(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for CapturedLog {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .expect("log buffer lock")
            .extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl CapturedLog {
    fn count(&self, needle: &str) -> usize {
        String::from_utf8_lossy(&self.0.lock().expect("log buffer lock"))
            .matches(needle)
            .count()
    }
}

/// One L0 segment of the `race` series in `(tenant, Metrics, shard 0, hour)`.
async fn publish_l0(store: &dyn ObjectStoreBackend, tenant: &TenantId, hour: u32, seq: u64) {
    let tenant_hash = tenant.hash();
    let writer_id = Uuid::from_u128(9);
    let created_unix_ns = i64::from(hour) * NS_PER_HOUR + 1_000_000_000;
    let labels = LabelSet::new(vec![Label {
        name: METRIC_NAME_LABEL.to_string(),
        value: "race".to_string(),
    }])
    .expect("valid labels");
    let series_id = SeriesId::compute(tenant, "race", &labels).expect("series id");
    let samples = (0..SAMPLES)
        .map(|i| Sample {
            ts_ns: created_unix_ns + i * 2 + seq as i64,
            value: i as f64,
        })
        .collect();
    let (min_ingest_ts_ns, max_ingest_ts_ns) = (created_unix_ns - 1_000, created_unix_ns);
    let written = SegmentWriter::write(
        vec![SeriesInput {
            series_id,
            labels,
            samples,
        }],
        SegmentIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: seq,
        },
        IngestBounds {
            min_ingest_ts_ns,
            max_ingest_ts_ns,
        },
    )
    .expect("write segment");
    let rec = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Metrics,
        shard: 0,
        writer_id,
        writer_epoch: 1,
        writer_seq: seq,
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
}

/// A fresh store holding one sealed two-input bucket, its record PUTs gated by
/// `occurrence`. Returns the store, its clock, the gate and the bucket prefix.
async fn sealed_bucket(
    tenant: &TenantId,
    occurrence: Occurrence,
) -> (
    Arc<FaultStore<MemoryStore>>,
    SteppedClock,
    GateHandle,
    String,
) {
    let memory = MemoryStore::new();
    let clock = SteppedClock::new(&memory);
    let hour = (clock.now_ns() / NS_PER_HOUR) as u32 - 5;
    publish_l0(&memory, tenant, hour, 1).await;
    publish_l0(&memory, tenant, hour, 2).await;
    let prefix = keys::commit_shard_hour_prefix(&tenant.hash(), Signal::Metrics, 0, hour)
        .expect("bucket prefix");
    let store = Arc::new(FaultStore::new(memory, FaultPlan::default()));
    // Only the compaction record (`l1.<hash16>.cmt`); its parts live under
    // `l1/`, not `l1.`.
    let gate = store.hold(Op::Put, Some(format!("{prefix}l1.")), occurrence);
    (store, clock, gate, prefix)
}

/// Two `--mode all` processes with the loop on and no key file, as `main`
/// builds them, with `--maintain-claims` set by `claims`, moved one heartbeat
/// on: both have read the registry with both records in it, and the first pass
/// of each is due.
async fn start_two(
    tenant: &TenantId,
    store: &Arc<FaultStore<MemoryStore>>,
    clock: &SteppedClock,
    claims: ravel_maintain::config::Coordination,
) -> (Running, Running) {
    let config = || {
        let mut config = clock.drive(config(Mode::All, tenant, true, None));
        config.maintain.compactor.coordination = claims;
        config
    };
    let a = start(config(), store).await;
    let b = start(config(), store).await;
    registry_current(clock, &[&a, &b]).await;
    clock.advance(store.inner(), HEARTBEAT).await;
    registry_current(clock, &[&a, &b]).await;
    (a, b)
}

/// The bucket's compaction record keys, read past the gate.
async fn compaction_records(store: &dyn ObjectStoreBackend, prefix: &str) -> Vec<String> {
    list_all(store, prefix)
        .await
        .expect("list bucket")
        .into_iter()
        .filter(|meta| {
            matches!(
                keys::partition_bucket_entry(&meta.key),
                Ok(keys::BucketEntry::CompactionRecord(_))
            )
        })
        .map(|meta| meta.key)
        .collect()
}

/// The one published compaction record's parts, read back: every part present,
/// its bytes hashing to the record's `content_hash`, and the samples its
/// footers carry summed. Panics unless exactly one record is in the bucket.
async fn published_samples(store: &dyn ObjectStoreBackend, prefix: &str) -> u64 {
    let records = compaction_records(store, prefix).await;
    assert_eq!(
        records.len(),
        1,
        "one winning compaction record: {records:?}"
    );
    let got = store
        .get(&records[0], GetRange::Full)
        .await
        .expect("get record");
    let record: CompactionRecord =
        record::decode_compaction(&got.data).expect("the record decodes");
    let mut samples = 0;
    for part in &record.parts {
        let key = keys::reconstruct_l1_part_key(&record, part).expect("part key");
        let bytes = store
            .get(&key, GetRange::Full)
            .await
            .expect("every part the record names is present")
            .data;
        assert_eq!(
            blake3::hash(&bytes).as_bytes().as_slice(),
            part.content_hash.as_slice(),
            "{key}: the part holds the bytes the record names"
        );
        let footer = ravel_segment::open_from_full(&bytes, ReaderLimits::default())
            .expect("the part opens")
            .footer;
        assert_eq!(footer.sample_count, part.sample_count, "{key}");
        samples += footer.sample_count;
    }
    samples
}

/// `(live workers, records refused as bad_mac)` on `running`'s `/metrics`.
async fn live_and_refused(running: &Running) -> (u64, u64) {
    let body = scrape(running).await;
    let read = |line| sample_value(&body, line).unwrap_or_else(|| panic!("{line}: {body}"));
    (
        read("ravel_maintain_workers_live{mode=\"all\"}"),
        read("ravel_maintain_worker_record_rejects_total{mode=\"all\",reason=\"bad_mac\"}"),
    )
}

/// Over `steps` heartbeats, each process sees a live set of itself alone: one
/// live worker, and the other's record refused once in every registry read.
async fn assert_each_sees_itself_alone(
    clock: &SteppedClock,
    store: &MemoryStore,
    procs: [&Running; 2],
    steps: u32,
) {
    let mut refused = Vec::new();
    for running in procs {
        let (live, before) = live_and_refused(running).await;
        assert_eq!(live, 1, "each counts itself alone");
        assert!(before >= 1, "each refuses the other's record");
        refused.push(before);
    }
    for _ in 0..steps {
        step(clock, store, &procs).await;
        for (running, refused) in procs.into_iter().zip(&mut refused) {
            *refused += 1;
            assert_eq!(live_and_refused(running).await, (1, *refused));
        }
    }
}

/// The figures that would report a lost or doubled row on either process.
async fn assert_no_data_loss_signal(running: &Running) {
    let body = scrape(running).await;
    for line in [
        "ravel_maintain_conservation_aborts_total{mode=\"all\",signal=\"metrics\"}",
        "ravel_maintain_loop_panics_total{mode=\"all\"}",
    ] {
        assert_eq!(sample_value(&body, line), Some(0), "{line}: {body}");
    }
}

/// The sum of `ravel_maintain_claims_skipped_total` for metrics over `procs`.
async fn claims_skipped(procs: [&Running; 2]) -> u64 {
    let mut total = 0;
    for running in procs {
        total += sample_value(
            &scrape(running).await,
            "ravel_maintain_claims_skipped_total{mode=\"all\",signal=\"metrics\"}",
        )
        .unwrap_or(0);
    }
    total
}

/// Two default-mode processes on ephemeral keys both compact one sealed
/// bucket.
///
/// Claims off: the record PUT is held until both processes have built the
/// bucket and issued it. Both PUTs name the same key, one lands and the other
/// converges on it: one record, its parts present and whole, the inputs'
/// 2,000 samples in them, and no conservation abort or panic on either side.
///
/// Claims on, the default: the first record PUT is held, so the winner holds
/// the bucket's claim while the other process reaches the bucket and skips it
/// (`ravel_maintain_claims_skipped_total`); after release, still one record.
/// One process then stops, and the other refuses its record for as long as the
/// liveness window has it read.
///
/// Distinguishing: with the record PUT in `ravel_maintain::publish` issued
/// with `PutOptions::default()` instead of `create_if_absent()`, both PUTs land,
/// the second overwriting the first, no process converges, and the test fails
/// for the missing "converged on prior compaction record" line.
#[tokio::test]
async fn two_default_mode_processes_on_ephemeral_keys_publish_one_compaction() {
    let log = CapturedLog(Arc::new(Mutex::new(Vec::new())));
    let writer = log.clone();
    tracing::subscriber::set_global_default(
        tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_max_level(tracing::Level::INFO)
            .with_ansi(false)
            .finish(),
    )
    .expect("install the capturing subscriber");

    // Claims off: both build, and the record PUT decides.
    let tenant = TenantId::new("mode-all-two-processes-race");
    let (store, clock, gate, prefix) = sealed_bucket(&tenant, Occurrence::Always).await;
    let off = ravel_maintain::config::Coordination::Off;
    let (a, b) = start_two(&tenant, &store, &clock, off).await;

    wait_until("both processes issue the bucket's record PUT", || {
        gate.held_count() == 2
    })
    .await;
    let held = gate.held_details();
    assert_eq!(held.len(), 2, "{held:?}");
    assert_eq!(held[0].2, held[1].2, "both PUTs name one record key");
    assert!(compaction_records(store.as_ref(), &prefix).await.is_empty());
    for (id, ..) in held {
        assert!(gate.release(id), "the held PUT is released");
    }

    pass_current(&clock, &[&a, &b]).await;
    assert_eq!(
        log.count("converged on prior compaction record"),
        1,
        "the loser converges on the winner's record"
    );
    assert_eq!(log.count("compaction record published"), 1, "one PUT lands");
    assert_eq!(
        published_samples(store.as_ref(), &prefix).await,
        2 * SAMPLES as u64,
        "the record's parts hold every input sample"
    );
    assert_eq!(registered_ids(&store).await, 2, "two registry records");
    // Later passes find the bucket compacted; nothing alarms or panics.
    assert_each_sees_itself_alone(&clock, store.inner(), [&a, &b], 3).await;
    assert_eq!(compaction_records(store.as_ref(), &prefix).await.len(), 1);
    assert_eq!(log.count("compaction record published"), 1);
    assert_eq!(log.count("converged on prior compaction record"), 1);
    for running in [&a, &b] {
        assert_no_data_loss_signal(running).await;
    }
    stop(a).await;
    stop(b).await;

    // Claims on: the claim keeps the second process from building.
    let tenant = TenantId::new("mode-all-two-processes-claimed");
    let (store, clock, gate, prefix) = sealed_bucket(&tenant, Occurrence::Nth(1)).await;
    let on = ravel_maintain::config::Coordination::On;
    let (a, b) = start_two(&tenant, &store, &clock, on).await;
    wait_held(&gate, "one process issues the bucket's record PUT").await;
    let mut skipped = 0;
    for _ in 0..MAX_POLLS {
        skipped = claims_skipped([&a, &b]).await;
        if skipped > 0 {
            break;
        }
        tokio::time::sleep(POLL_PAUSE).await;
    }
    assert_eq!(skipped, 1, "the other process skips the claimed bucket");
    assert_eq!(gate.held_count(), 1, "only the claim holder built");
    assert!(
        compaction_records(store.as_ref(), &prefix).await.is_empty(),
        "no second record PUT went past the held one"
    );
    release(&gate);
    pass_current(&clock, &[&a, &b]).await;
    assert_eq!(
        compaction_records(store.as_ref(), &prefix).await.len(),
        1,
        "the claim holder publishes"
    );
    assert_each_sees_itself_alone(&clock, store.inner(), [&a, &b], 3).await;
    assert_eq!(
        published_samples(store.as_ref(), &prefix).await,
        2 * SAMPLES as u64
    );
    assert_eq!(
        log.count("compaction record published"),
        2,
        "one PUT lands in each half"
    );
    assert_eq!(log.count("converged on prior compaction record"), 1);
    for running in [&a, &b] {
        assert_no_data_loss_signal(running).await;
    }

    stop(a).await;
    let (_, mut refused) = live_and_refused(&b).await;
    for age in 1..=WINDOW_BEATS + 1 {
        step(&clock, store.inner(), &[&b]).await;
        if age <= WINDOW_BEATS {
            refused += 1;
        }
        assert_eq!(
            live_and_refused(&b).await,
            (1, refused),
            "the stopped process's record is {age} heartbeats old"
        );
    }
    stop(b).await;
}

async fn registered_ids(store: &Arc<FaultStore<MemoryStore>>) -> usize {
    list_all(store.as_ref(), support::WORKERS_PREFIX)
        .await
        .expect("list registry")
        .len()
}
