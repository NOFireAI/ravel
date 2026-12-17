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

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/maintain_mode_all.rs"]
mod support;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use ravel_commit::keys;
use ravel_commit::publish::{self, RetryPolicy};
use ravel_commit::record::{self, NewCommitRecord};
use ravel_object_store::fault::{FaultPlan, FaultStore, GateHandle, Occurrence, Op};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, list_all};
use ravel_proto::commit::v1::CompactionRecord;
use ravel_segment::{IngestBounds, ReaderLimits, SegmentIdentity, SegmentWriter, SeriesInput};
use ravel_server::Mode;
use ravel_types::{Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId, Signal, TenantId};
use uuid::Uuid;

use support::{config, now_ns, sample_value, scrape, wait_for_sample};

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
/// `occurrence`. Returns the store, the gate and the bucket prefix.
async fn sealed_bucket(
    tenant: &TenantId,
    occurrence: Occurrence,
) -> (Arc<FaultStore<Arc<MemoryStore>>>, GateHandle, String) {
    let memory = Arc::new(MemoryStore::new());
    // The store stamps `last_modified` from its own clock, which a claim's
    // expiry is judged on; left at zero, every claim reads as long expired.
    let ticking = Arc::clone(&memory);
    tokio::spawn(async move {
        loop {
            ticking.set_clock_ms((now_ns() / 1_000_000) as u64);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });
    let hour = (now_ns() / NS_PER_HOUR) as u32 - 5;
    publish_l0(memory.as_ref(), tenant, hour, 1).await;
    publish_l0(memory.as_ref(), tenant, hour, 2).await;
    let prefix = keys::commit_shard_hour_prefix(&tenant.hash(), Signal::Metrics, 0, hour)
        .expect("bucket prefix");
    let store = Arc::new(FaultStore::new(memory, FaultPlan::default()));
    // Only the compaction record (`l1.<hash16>.cmt`); its parts live under
    // `l1/`, not `l1.`.
    let gate = store.hold(Op::Put, Some(format!("{prefix}l1.")), occurrence);
    (store, gate, prefix)
}

/// A `--mode all` process with the loop on and no key file, as `main` builds
/// it, with `--maintain-claims` set by `claims`.
async fn start_all(
    tenant: &TenantId,
    store: &Arc<FaultStore<Arc<MemoryStore>>>,
    claims: ravel_maintain::config::Coordination,
) -> ravel_server::Running {
    let mut cfg = config(Mode::All, tenant, true, None);
    cfg.maintain.compactor.coordination = claims;
    let backend: Arc<dyn ObjectStoreBackend> = store.clone();
    ravel_server::start(
        cfg,
        backend.clone(),
        backend,
        Arc::new(ravel_object_store::StoreMetrics::default()),
        None,
    )
    .await
    .expect("an all process without a key file starts")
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

/// Both processes each see a live set of themselves alone: one live worker,
/// and the other's record rejected under `bad_mac`.
async fn assert_each_sees_itself_alone(a: &ravel_server::Running, b: &ravel_server::Running) {
    for running in [a, b] {
        let (rejected, body) = wait_for_sample(
            running,
            "ravel_maintain_worker_record_rejects_total{mode=\"all\",reason=\"bad_mac\"}",
            1,
        )
        .await;
        assert!(rejected, "each rejects the other's record: {body}");
        assert_eq!(
            sample_value(&body, "ravel_maintain_workers_live{mode=\"all\"}"),
            Some(1),
            "each counts itself alone: {body}"
        );
    }
}

/// The figures that would report a lost or doubled row on either process.
async fn assert_no_data_loss_signal(running: &ravel_server::Running) {
    let body = scrape(running).await;
    for line in [
        "ravel_maintain_conservation_aborts_total{mode=\"all\",signal=\"metrics\"}",
        "ravel_maintain_loop_panics_total{mode=\"all\"}",
    ] {
        assert_eq!(sample_value(&body, line), Some(0), "{line}: {body}");
    }
}

/// The sum of `ravel_maintain_claims_skipped_total` for metrics over `procs`.
async fn claims_skipped(procs: [&ravel_server::Running; 2]) -> u64 {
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
///
/// Distinguishing: with the record PUT in `ravel_maintain::publish` issued
/// with `PutOptions::default()` instead of `create_if_absent()`, both PUTs land,
/// the second overwriting the first, no process converges, and the test fails
/// waiting for the "converged on prior compaction record" line.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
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
    let (store, gate, prefix) = sealed_bucket(&tenant, Occurrence::Always).await;
    let off = ravel_maintain::config::Coordination::Off;
    let a = start_all(&tenant, &store, off).await;
    let b = start_all(&tenant, &store, off).await;

    tokio::time::timeout(Duration::from_secs(60), gate.wait_until_held(2))
        .await
        .expect("both processes build the bucket and issue its record PUT");
    let held = gate.held_details();
    assert_eq!(held.len(), 2, "{held:?}");
    assert_eq!(held[0].2, held[1].2, "both PUTs name one record key");
    assert!(compaction_records(store.as_ref(), &prefix).await.is_empty());
    for (id, ..) in held {
        gate.release(id);
    }

    let mut converged = false;
    for _ in 0..200 {
        if log.count("converged on prior compaction record") >= 1 {
            converged = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(converged, "the loser converges on the winner's record");
    assert_eq!(log.count("compaction record published"), 1, "one PUT lands");
    assert_eq!(
        published_samples(store.as_ref(), &prefix).await,
        2 * SAMPLES as u64,
        "the record's parts hold every input sample"
    );
    assert_each_sees_itself_alone(&a, &b).await;
    assert_eq!(registered_ids(&store).await, 2, "two registry records");
    // Later passes find the bucket compacted; nothing alarms or panics.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(compaction_records(store.as_ref(), &prefix).await.len(), 1);
    assert_eq!(log.count("compaction record published"), 1);
    assert_eq!(log.count("converged on prior compaction record"), 1);
    for running in [&a, &b] {
        assert_no_data_loss_signal(running).await;
    }
    a.shutdown().await.expect("clean shutdown");
    b.shutdown().await.expect("clean shutdown");

    // Claims on: the claim keeps the second process from building.
    let tenant = TenantId::new("mode-all-two-processes-claimed");
    let (store, gate, prefix) = sealed_bucket(&tenant, Occurrence::Nth(1)).await;
    let on = ravel_maintain::config::Coordination::On;
    let a = start_all(&tenant, &store, on).await;
    let b = start_all(&tenant, &store, on).await;
    tokio::time::timeout(Duration::from_secs(60), gate.wait_until_held(1))
        .await
        .expect("one process builds the bucket and issues its record PUT");
    let mut skipped = false;
    for _ in 0..200 {
        if claims_skipped([&a, &b]).await >= 1 {
            skipped = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(skipped, "the other process skips the claimed bucket");
    assert_eq!(gate.held_count(), 1, "only the claim holder built");
    assert!(
        compaction_records(store.as_ref(), &prefix).await.is_empty(),
        "no second record PUT went past the held one"
    );
    for (id, ..) in gate.held_details() {
        gate.release(id);
    }
    let mut published = false;
    for _ in 0..200 {
        if !compaction_records(store.as_ref(), &prefix).await.is_empty() {
            published = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(published, "the claim holder publishes");
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        published_samples(store.as_ref(), &prefix).await,
        2 * SAMPLES as u64
    );
    assert_each_sees_itself_alone(&a, &b).await;
    for running in [&a, &b] {
        assert_no_data_loss_signal(running).await;
    }
    a.shutdown().await.expect("clean shutdown");
    b.shutdown().await.expect("clean shutdown");
}

async fn registered_ids(store: &Arc<FaultStore<Arc<MemoryStore>>>) -> usize {
    list_all(store.as_ref(), support::WORKERS_PREFIX)
        .await
        .expect("list registry")
        .len()
}
