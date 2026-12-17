//! `--mode all` runs the maintenance loop by default (issue #3853): a real
//! [`ravel_server::start`] in `Mode::All` with the task enabled heartbeats into
//! the maintain-worker registry, signs that record under a configured
//! `--maintain-key-file`, and renders the maintenance families on `/metrics`.
//! With the task off (`--disable-maintenance`), and in `Mode::Gateway` and
//! `Mode::Query` whatever the task's flag says, nothing is registered and no
//! maintenance family renders. `Mode::Maintain` without keys still refuses to
//! start.
//!
//! The ephemeral-key path lives in its own binary
//! (`maintain_mode_all_ephemeral_key_e2e`), because it counts log lines through
//! a process-global subscriber.

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/maintain_mode_all.rs"]
mod support;

use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use ravel_maintain::worker_set::{MaintainMembership, MaintainRecordKeys, WorkerSet};
use ravel_object_store::memory::MemoryStore;
use ravel_server::{Cli, Mode};
use ravel_types::TenantId;

use support::{config, now_ns, publish_segment, registered, scrape, start, wait_for_sample};

/// The keys exactly as `main` reads them for `--mode all --maintain-key-file`:
/// through `Cli`, validated, then parsed.
fn keys_from_cli(path: &str) -> MaintainRecordKeys {
    let cli = Cli::try_parse_from(["ravel-server", "--mode", "all", "--maintain-key-file", path])
        .expect("flags parse");
    cli.validate().expect("all with a key file validates");
    assert!(cli.runs_maintenance(), "--mode all maintains by default");
    cli.parse_maintain_record_keys()
        .expect("key file parses")
        .expect("the flag is set")
}

/// Fails against `enabled: matches!(cli.mode, Mode::Maintain)` through the
/// server's own gate: were `start` to build the maintenance membership only in
/// `Mode::Maintain`, this all process would register nothing, render no
/// `ravel_maintain_workers_live`, and the sibling reader would see itself
/// alone. A process signing under any other key than the configured file's
/// fails the sibling read the same way (`bad_mac`, not admitted).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mode_all_runs_the_maintenance_task_under_a_configured_key() {
    let tenant = TenantId::new("mode-all-configured-key");
    let store = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), &tenant).await;

    let key_file = tempfile::NamedTempFile::new().expect("temp key file");
    std::fs::write(key_file.path(), format!("{}\n", "6b".repeat(32))).expect("write key");
    let key_path = key_file.path().to_str().expect("utf8");

    let running = start(
        config(Mode::All, &tenant, true, Some(keys_from_cli(key_path))),
        &store,
    )
    .await
    .expect("an all process with a key file starts");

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

    let real = registered(store.as_ref()).await;
    assert_eq!(
        real.len(),
        1,
        "one registry record, the all process's: {real:?}"
    );

    // A sibling holding the same file admits the all process's record.
    let reader = WorkerSet::with_defaults(now_ns());
    let membership = MaintainMembership::new(keys_from_cli(key_path));
    let read = reader
        .live_set(store.as_ref(), &membership, now_ns())
        .await
        .expect("live set reads");
    let mut expected: Vec<_> = real.iter().copied().collect();
    expected.push(reader.process_id());
    expected.sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    assert_eq!(read, expected, "the configured key signed the record");

    running.shutdown().await.expect("clean shutdown");
}

/// `--disable-maintenance` reaches `start` as `enabled: false`: the all process
/// ingests and serves but registers nothing and renders no maintenance family.
/// Fails if `start` gated the membership on the mode alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mode_all_with_maintenance_disabled_runs_no_maintenance_task() {
    let tenant = TenantId::new("mode-all-disabled");
    let store = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), &tenant).await;

    let cli = Cli::try_parse_from(["ravel-server", "--mode", "all", "--disable-maintenance"])
        .expect("flags parse");
    assert!(!cli.runs_maintenance());

    let running = start(
        config(Mode::All, &tenant, cli.runs_maintenance(), None),
        &store,
    )
    .await
    .expect("an all process with the loop off starts without a key");
    assert_no_maintenance(&running, &store).await;
    running.shutdown().await.expect("clean shutdown");
}

/// The ingest-only and query-only modes never run the loop, even handed an
/// enabled task and a key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ingest_and_query_modes_run_no_maintenance_task() {
    for mode in [Mode::Gateway, Mode::Query] {
        let tenant = TenantId::new("mode-gateway-query");
        let store = Arc::new(MemoryStore::new());
        publish_segment(store.as_ref(), &tenant).await;
        let keys = MaintainRecordKeys::from_file_keys(&[[0x6B; 32]]).expect("one key");
        let running = start(config(mode, &tenant, true, Some(keys)), &store)
            .await
            .unwrap_or_else(|e| panic!("{mode:?} starts: {e:#}"));
        assert_no_maintenance(&running, &store).await;
        running.shutdown().await.expect("clean shutdown");
    }
}

/// `--mode maintain` keeps requiring the key: `start` refuses it without one
/// rather than generating a key as `--mode all` does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mode_maintain_without_a_key_is_still_refused_at_startup() {
    let tenant = TenantId::new("mode-maintain-no-key");
    let store = Arc::new(MemoryStore::new());
    let err = start(config(Mode::Maintain, &tenant, true, None), &store)
        .await
        .err()
        .expect("a maintain process without keys must refuse to start");
    assert!(
        format!("{err:#}").contains("--mode maintain needs maintain-worker record keys"),
        "{err:#}"
    );
    assert!(registered(store.as_ref()).await.is_empty());
}

/// Three heartbeat intervals and maintenance intervals pass with no registry
/// record and no maintenance family on `/metrics`.
async fn assert_no_maintenance(running: &ravel_server::Running, store: &Arc<MemoryStore>) {
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(
        registered(store.as_ref()).await.is_empty(),
        "no maintain-worker record"
    );
    let body = scrape(running).await;
    for family in [
        "ravel_maintain_workers_live",
        "ravel_maintain_full_sweep_passes_total",
    ] {
        assert!(!body.contains(family), "{family} renders: {body}");
    }
}
