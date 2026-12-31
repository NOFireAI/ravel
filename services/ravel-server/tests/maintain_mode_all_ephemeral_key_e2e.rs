//! `--mode all` without `--maintain-key-file` (issue #3853): `start` generates
//! one maintain key for the life of the process, keeps it in memory, logs
//! [`ravel_server::EPHEMERAL_MAINTAIN_KEY_WARNING`] once, and runs the
//! maintenance loop under it. Its own binary because it installs a
//! process-global log subscriber to count that warning.
//!
//! The server, its store and tokio's timers share one [`SteppedClock`], which
//! stands still until the test moves it.

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/stepped_clock.rs"]
mod stepped_clock;
#[path = "support/maintain_mode_all.rs"]
mod support;

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use clap::Parser;
use prost::Message;
use ravel_fleet::record_auth::RecordReject;
use ravel_maintain::worker_set::{MaintainMembership, MaintainRecordKeys, heartbeat_key};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend};
use ravel_server::{Cli, Mode};
use ravel_types::TenantId;
use uuid::Uuid;

use stepped_clock::{SteppedClock, WINDOW_BEATS, process_id, registry_current, start, step, stop};
use support::{SHARD_COUNT, config, publish_segment, registered, sample_value, scrape};

const WORKERS_LIVE: &str = "ravel_maintain_workers_live{mode=\"all\"}";
const FULL_SWEEPS: &str = "ravel_maintain_full_sweep_passes_total{mode=\"all\"}";
const BAD_MAC: &str = "ravel_maintain_worker_record_rejects_total{mode=\"all\",reason=\"bad_mac\"}";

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

/// The `heartbeat_unix_ns` of the record of process `id`.
async fn heartbeat_stamp(store: &MemoryStore, id: &Uuid) -> i64 {
    let got = store
        .get(&heartbeat_key(id), GetRange::Full)
        .await
        .expect("get record");
    let record = ravel_proto::sys::v1::WorkerHeartbeat::decode(got.data.as_ref()).expect("decodes");
    assert!(!record.mac.is_empty(), "the record is signed");
    record.heartbeat_unix_ns
}

/// Fails against `enabled: matches!(cli.mode, Mode::Maintain)` (no record, no
/// family, no warning) and against a key generated per maintenance pass or
/// heartbeat rather than once per process (the warning counts once per
/// generation, so it reads 5 or more across the passes and heartbeats this
/// test steps through). A sibling holding some other key does not admit the
/// record, so the process signed under a key no file supplied. The process
/// refuses the sibling's record in turn, once in every registry read of the
/// liveness window, and past the window no longer reads it.
#[tokio::test]
async fn mode_all_without_a_key_file_maintains_under_one_ephemeral_key() {
    let buffer = Arc::new(Mutex::new(Vec::new()));
    let writer = CapturedLog(buffer.clone());
    tracing::subscriber::set_global_default(
        tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .finish(),
    )
    .expect("install the capturing subscriber");

    // What `main` hands `start` for a bare `--mode all`.
    let cli = Cli::try_parse_from(["ravel-server", "--mode", "all"]).expect("flags parse");
    cli.validate().expect("all without a key file validates");
    assert!(cli.runs_maintenance());
    let keys = cli.parse_maintain_record_keys().expect("no key file");
    assert!(keys.is_none());

    let tenant = TenantId::new("mode-all-ephemeral-key");
    let store = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&store);
    publish_segment(store.as_ref(), &tenant).await;
    let sibling = clock.worker();
    let other = MaintainMembership::new(
        MaintainRecordKeys::from_file_keys(&[[0x6B; 32]]).expect("one key"),
    );
    sibling
        .write_heartbeat(store.as_ref(), &other, clock.now_ns())
        .await
        .expect("the sibling registers");

    let running = start(
        clock.drive(config(Mode::All, &tenant, cli.runs_maintenance(), keys)),
        &store,
    )
    .await;
    registry_current(&clock, &[&running]).await;
    let id = process_id(&running).await;

    for beat in 0..=WINDOW_BEATS + 2 {
        if beat > 0 {
            step(&clock, &store, &[&running]).await;
        }
        assert_eq!(
            heartbeat_stamp(store.as_ref(), &id).await,
            clock.now_ns(),
            "the process heartbeats at beat {beat}"
        );
        let body = scrape(&running).await;
        assert_eq!(
            sample_value(&body, WORKERS_LIVE),
            Some(1),
            "the process counts itself alone at beat {beat}"
        );
        assert_eq!(
            sample_value(&body, BAD_MAC),
            Some(u64::from(beat.min(WINDOW_BEATS)) + 1),
            "one refusal in every read up to the window, at beat {beat}"
        );
        assert_eq!(
            sample_value(&body, FULL_SWEEPS),
            Some(if beat == 0 {
                0
            } else {
                3 * u64::from(SHARD_COUNT)
            }),
            "the first pass sweeps every shard of the three signals, at beat {beat}"
        );
    }
    assert_eq!(
        registered(store.as_ref()).await,
        BTreeSet::from([id, sibling.process_id()])
    );

    let read = sibling
        .live_set(store.as_ref(), &other, clock.now_ns())
        .await
        .expect("live set reads");
    assert_eq!(read, vec![sibling.process_id()], "no file key verifies it");
    assert_eq!(
        other.record_rejects().get(RecordReject::BadMac),
        1,
        "the record was read and refused"
    );

    stop(running).await;

    let logged = String::from_utf8(buffer.lock().expect("log buffer lock").clone())
        .expect("log bytes are utf-8");
    assert_eq!(
        logged
            .matches(ravel_server::EPHEMERAL_MAINTAIN_KEY_WARNING)
            .count(),
        1,
        "the ephemeral-key warning is logged once per process, got: {logged}"
    );
}
