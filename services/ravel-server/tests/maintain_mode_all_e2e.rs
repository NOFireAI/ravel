//! `--mode all` runs the maintenance loop by default (issue #3853): a real
//! [`ravel_server::start_with_admin_listener`] in `Mode::All` with the task enabled heartbeats into
//! the maintain-worker registry, signs that record under a configured
//! `--maintain-key-file`, and renders the maintenance families on `/metrics`.
//! With the task off (`--disable-maintenance`), and in `Mode::Gateway` and
//! `Mode::Query` whatever the task's flag says, nothing is registered and no
//! maintenance family renders. `Mode::Maintain` without keys still refuses to
//! start.
//!
//! The tests that wait for ticks and passes move one [`SteppedClock`], which
//! the server, its store and tokio's timers share.
//!
//! The ephemeral-key path lives in its own binary
//! (`maintain_mode_all_ephemeral_key_e2e`), because it counts log lines through
//! a process-global subscriber.

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/stepped_clock.rs"]
mod stepped_clock;
#[path = "support/maintain_mode_all.rs"]
mod support;

use std::collections::BTreeSet;
use std::sync::Arc;

use clap::Parser;
use ravel_maintain::worker_set::{MaintainMembership, MaintainRecordKeys};
use ravel_object_store::memory::MemoryStore;
use ravel_server::{Cli, Mode, Running, ServerConfig};
use ravel_types::TenantId;

use stepped_clock::{SteppedClock, WINDOW_BEATS, process_id, registry_current, start, step, stop};
use support::{SHARD_COUNT, config, publish_segment, registered, sample_value, scrape};

const WORKERS_LIVE: &str = "ravel_maintain_workers_live{mode=\"all\"}";
const FULL_SWEEPS: &str = "ravel_maintain_full_sweep_passes_total{mode=\"all\"}";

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

async fn workers_live(running: &Running) -> Option<u64> {
    sample_value(&scrape(running).await, WORKERS_LIVE)
}

/// Fails against `enabled: matches!(cli.mode, Mode::Maintain)` through the
/// server's own gate: were `start` to build the maintenance membership only in
/// `Mode::Maintain`, this all process would register nothing, render no
/// `ravel_maintain_workers_live`, and the sibling reader would see itself
/// alone. A process signing under any other key than the configured file's
/// fails the sibling read the same way (`bad_mac`, not admitted).
///
/// The sibling then registers once and falls silent: the all process admits
/// it for the liveness window, and deletes its record past twice the window.
#[tokio::test]
async fn mode_all_runs_the_maintenance_task_under_a_configured_key() {
    let tenant = TenantId::new("mode-all-configured-key");
    let store = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&store);
    publish_segment(store.as_ref(), &tenant).await;

    let key_file = tempfile::NamedTempFile::new().expect("temp key file");
    std::fs::write(key_file.path(), format!("{}\n", "6b".repeat(32))).expect("write key");
    let key_path = key_file.path().to_str().expect("utf8");

    let running = start(
        clock.drive(config(
            Mode::All,
            &tenant,
            true,
            Some(keys_from_cli(key_path)),
        )),
        &store,
    )
    .await;
    registry_current(&clock, &[&running]).await;
    assert_eq!(
        workers_live(&running).await,
        Some(1),
        "the all process renders its maintenance ownership"
    );
    step(&clock, &store, &[&running]).await;
    assert_eq!(
        sample_value(&scrape(&running).await, FULL_SWEEPS),
        Some(3 * u64::from(SHARD_COUNT)),
        "the first maintenance pass sweeps every shard of the three signals"
    );

    let id = process_id(&running).await;
    assert_eq!(
        registered(store.as_ref()).await,
        BTreeSet::from([id]),
        "one registry record, the all process's"
    );

    // A sibling holding the same file admits the all process's record.
    let sibling = clock.worker();
    let membership = MaintainMembership::new(keys_from_cli(key_path));
    let read = sibling
        .live_set(store.as_ref(), &membership, clock.now_ns())
        .await
        .expect("live set reads");
    let mut expected = vec![id, sibling.process_id()];
    expected.sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    assert_eq!(read, expected, "the configured key signed the record");

    sibling
        .write_heartbeat(store.as_ref(), &membership, clock.now_ns())
        .await
        .expect("the sibling registers");
    let both = BTreeSet::from([id, sibling.process_id()]);
    for age in 1..=2 * WINDOW_BEATS {
        step(&clock, &store, &[&running]).await;
        let live = if age <= WINDOW_BEATS { 2 } else { 1 };
        assert_eq!(
            workers_live(&running).await,
            Some(live),
            "the sibling's record is {age} heartbeats old"
        );
        assert_eq!(registered(store.as_ref()).await, both, "{age} heartbeats");
    }
    step(&clock, &store, &[&running]).await;
    assert_eq!(
        registered(store.as_ref()).await,
        BTreeSet::from([id]),
        "the sibling's record is reaped"
    );

    stop(running).await;
}

/// `--disable-maintenance` reaches `start` as `enabled: false`: the all process
/// ingests and serves but registers nothing and renders no maintenance family.
/// Fails if `start` gated the membership on the mode alone.
#[tokio::test]
async fn mode_all_with_maintenance_disabled_runs_no_maintenance_task() {
    let tenant = TenantId::new("mode-all-disabled");
    let cli = Cli::try_parse_from(["ravel-server", "--mode", "all", "--disable-maintenance"])
        .expect("flags parse");
    assert!(!cli.runs_maintenance());
    assert_no_maintenance(
        &tenant,
        config(Mode::All, &tenant, cli.runs_maintenance(), None),
    )
    .await;
}

/// The ingest-only and query-only modes never run the loop, even handed an
/// enabled task and a key.
#[tokio::test]
async fn ingest_and_query_modes_run_no_maintenance_task() {
    for mode in [Mode::Gateway, Mode::Query] {
        let tenant = TenantId::new("mode-gateway-query");
        let keys = MaintainRecordKeys::from_file_keys(&[[0x6B; 32]]).expect("one key");
        assert_no_maintenance(&tenant, config(mode, &tenant, true, Some(keys))).await;
    }
}

/// `--mode maintain` keeps requiring the key: `start` refuses it without one
/// rather than generating a key as `--mode all` does. It needs no stepped
/// clock: no loop starts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mode_maintain_without_a_key_is_still_refused_at_startup() {
    let tenant = TenantId::new("mode-maintain-no-key");
    let store = Arc::new(MemoryStore::new());
    let err = support::start(config(Mode::Maintain, &tenant, true, None), &store)
        .await
        .err()
        .expect("a maintain process without keys must refuse to start");
    assert!(
        format!("{err:#}").contains("--mode maintain needs maintain-worker record keys"),
        "{err:#}"
    );
    assert!(registered(store.as_ref()).await.is_empty());
}

/// A server started from `config` registers nothing and renders no maintenance
/// family while three heartbeat intervals and maintenance intervals pass. A
/// maintaining server beside it, on the same clock and store, shows that they
/// passed: it is the one that registers and renders.
async fn assert_no_maintenance(tenant: &TenantId, config: ServerConfig) {
    let mode = config.mode;
    let store = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&store);
    publish_segment(store.as_ref(), tenant).await;
    let running = support::start(clock.drive(config), &store)
        .await
        .unwrap_or_else(|e| panic!("{mode:?} starts: {e:#}"));
    let keys = MaintainRecordKeys::from_file_keys(&[[0x6B; 32]]).expect("one key");
    let maintaining = start(
        clock.drive(support::config(Mode::Maintain, tenant, true, Some(keys))),
        &store,
    )
    .await;
    registry_current(&clock, &[&maintaining]).await;
    for _ in 0..3 {
        step(&clock, &store, &[&maintaining]).await;
    }

    assert_eq!(
        registered(store.as_ref()).await,
        BTreeSet::from([process_id(&maintaining).await]),
        "no maintain-worker record of the {mode:?} process"
    );
    let body = scrape(&running).await;
    let maintaining_body = scrape(&maintaining).await;
    for family in [
        "ravel_maintain_workers_live",
        "ravel_maintain_full_sweep_passes_total",
    ] {
        assert!(!body.contains(family), "{family} renders: {body}");
        assert!(maintaining_body.contains(family), "{family} is not renamed");
    }
    stop(running).await;
    stop(maintaining).await;
}
