//! `--mode all` without `--maintain-key-file` (issue #3853): `start` generates
//! one maintain key for the life of the process, keeps it in memory, logs
//! [`ravel_server::EPHEMERAL_MAINTAIN_KEY_WARNING`] once, and runs the
//! maintenance loop under it. Its own binary because it installs a
//! process-global log subscriber to count that warning.

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/maintain_mode_all.rs"]
mod support;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use clap::Parser;
use prost::Message;
use ravel_maintain::worker_set::{MaintainMembership, MaintainRecordKeys, WorkerSet};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend};
use ravel_server::{Cli, Mode};
use ravel_types::TenantId;

use support::{
    WORKERS_PREFIX, config, now_ns, publish_segment, registered, start, wait_for_sample,
};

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

/// The `heartbeat_unix_ns` of the one registry record.
async fn heartbeat_stamp(store: &MemoryStore) -> i64 {
    let ids = registered(store).await;
    let id = ids.iter().next().expect("one registry record");
    let got = store
        .get(&format!("{WORKERS_PREFIX}{id}"), GetRange::Full)
        .await
        .expect("get record");
    let record = ravel_proto::sys::v1::WorkerHeartbeat::decode(got.data.as_ref()).expect("decodes");
    assert!(!record.mac.is_empty(), "the record is signed");
    record.heartbeat_unix_ns
}

/// Fails against `enabled: matches!(cli.mode, Mode::Maintain)` (no record, no
/// family, no warning) and against a key generated per maintenance pass or
/// heartbeat rather than once per process (the warning counts once per
/// generation, so it reads 3 or more across the passes and heartbeats this
/// test waits out). A sibling holding some other key does not admit the
/// record, so the process signed under a key no file supplied.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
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
    publish_segment(store.as_ref(), &tenant).await;
    let running = start(
        config(Mode::All, &tenant, cli.runs_maintenance(), keys),
        &store,
    )
    .await
    .expect("an all process without a key file starts");

    let (live, body) =
        wait_for_sample(&running, "ravel_maintain_workers_live{mode=\"all\"}", 1).await;
    assert!(
        live,
        "the all process renders its maintenance ownership: {body}"
    );
    let (swept, body) = wait_for_sample(
        &running,
        "ravel_maintain_full_sweep_passes_total{mode=\"all\"}",
        1,
    )
    .await;
    assert!(swept, "the all process runs a maintenance pass: {body}");

    // Several heartbeats and 1 s maintenance passes go by.
    let first = heartbeat_stamp(store.as_ref()).await;
    tokio::time::sleep(Duration::from_secs(4)).await;
    let later = heartbeat_stamp(store.as_ref()).await;
    assert!(
        later > first,
        "the process kept heartbeating: {first} then {later}"
    );
    assert_eq!(registered(store.as_ref()).await.len(), 1);

    let reader = WorkerSet::with_defaults(now_ns());
    let other = MaintainMembership::new(
        MaintainRecordKeys::from_file_keys(&[[0x6B; 32]]).expect("one key"),
    );
    let read = reader
        .live_set(store.as_ref(), &other, now_ns())
        .await
        .expect("live set reads");
    assert_eq!(read, vec![reader.process_id()], "no file key verifies it");

    running.shutdown().await.expect("clean shutdown");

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
