//! Whether this process builds the logs count index (ADR-5255 decisions 6, 7
//! and 12): `--count-index-build` is on by default, and [`gate`] turns it off
//! where no index could be published, so such a server pays neither the
//! builders' CPU nor the memory deduction.
//!
//! The answer is fixed at startup, because the part memory target is derived
//! from it: a family activated later takes effect at the next restart.

use ravel_catalog::compat::CompatKeys;
use ravel_maintain::count_index_publishable;
use ravel_object_store::ObjectStoreBackend;

use crate::config::Cli;
use crate::startup_retry::{StartupRetry, read_compat_record};

/// Why no count index this process built could be published.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CountIndexBuildOff {
    #[error("this process does not run the maintenance loop")]
    NoMaintenanceLoop,
    #[error("no compat policy: no deployment key (--tenant-hash-key-file) to read sys/compat with")]
    NoDeploymentKey,
    #[error("sys/compat could not be read: {0}")]
    CompatUnreadable(String),
    /// What `sys/compat` says, by the check `ravel-cli maintain migrate
    /// --count-index-build` makes too.
    #[error(transparent)]
    NotPublishable(#[from] ravel_maintain::CountIndexBuildOff),
}

/// Turns `cli.maintenance.count_index_build` off when nothing built could be
/// published, logging one line that names why: at WARN when `sys/compat`
/// could not be read, since the build may then be off on a store that can
/// publish, and at INFO for every other reason. Reads `sys/compat` once,
/// retried under what is left of the startup deadline, and only where the
/// switch is on and the maintenance loop runs. Called before
/// [`Cli::resolve_compactor_config`], which reads the switch for the builders
/// and for the memory deduction alike.
pub async fn gate(
    cli: &mut Cli,
    store: &dyn ObjectStoreBackend,
    deployment_key: Option<&[u8; 32]>,
    retry: &StartupRetry,
) {
    if !cli.maintenance.count_index_build {
        return;
    }
    let publishable = if cli.runs_maintenance() {
        read_publishable(store, deployment_key, retry).await
    } else {
        Err(CountIndexBuildOff::NoMaintenanceLoop)
    };
    if let Err(reason) = publishable {
        if matches!(reason, CountIndexBuildOff::CompatUnreadable(_)) {
            tracing::warn!("count index build off: {reason}");
        } else {
            tracing::info!("count index build off: {reason}");
        }
        cli.maintenance.count_index_build = false;
    }
}

async fn read_publishable(
    store: &dyn ObjectStoreBackend,
    deployment_key: Option<&[u8; 32]>,
    retry: &StartupRetry,
) -> Result<(), CountIndexBuildOff> {
    let key = deployment_key.ok_or(CountIndexBuildOff::NoDeploymentKey)?;
    let unreadable =
        |err: &dyn std::fmt::Display| CountIndexBuildOff::CompatUnreadable(err.to_string());
    let keys = CompatKeys::from_file_keys(&[*key]).map_err(|err| unreadable(&err))?;
    let record = read_compat_record(retry, store, &keys)
        .await
        .map_err(|err| unreadable(&err))?;
    // An erasure rewrite's index also needs `rewrite-record` at 2, which this
    // does not check: activation refuses `didx` 1 without it
    // (`activation_prerequisites` in ravel-catalog's compat.rs).
    Ok(count_index_publishable(record.as_ref())?)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use clap::Parser;
    use ravel_catalog::compat::{
        COMPAT_FORMAT_VERSION, COMPAT_KEY, FAMILY_COMPACTION_RECORD, FAMILY_DIDX, create_compat,
    };
    use ravel_object_store::fault::{FaultKind, FaultPlan, FaultStore, Op};
    use ravel_object_store::memory::MemoryStore;
    use ravel_proto::sys::v1::{CompatFamily, CompatRecord};

    use super::*;
    use crate::startup_retry::test_support::{
        DEADLINE, ManualClock, always_permanent, always_transient, retry_on, transient_then_ok,
    };

    const KEY: [u8; 32] = [0x5d; 32];

    fn record(families: &[(&str, u32)]) -> CompatRecord {
        CompatRecord {
            format_version: COMPAT_FORMAT_VERSION,
            compat_epoch: 1,
            families: families
                .iter()
                .map(|(family, version)| CompatFamily {
                    family: (*family).to_string(),
                    active_write_version: *version,
                    activated_epoch: 1,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    /// A store holding a record an index can be published under, whose GETs
    /// of `sys/compat` follow `plan`.
    async fn publishable_store(plan: FaultPlan) -> FaultStore<MemoryStore> {
        let store = FaultStore::new(MemoryStore::new(), plan);
        create_compat(
            store.inner(),
            &CompatKeys::from_file_keys(&[KEY]).expect("key"),
            record(&[(FAMILY_COMPACTION_RECORD, 3), (FAMILY_DIDX, 1)]),
        )
        .await
        .expect("create sys/compat");
        store
    }

    /// The switch after the gate, for a server started with `args`.
    async fn gated(args: &[&str], store: &FaultStore<MemoryStore>) -> bool {
        let mut cli =
            Cli::try_parse_from(std::iter::once(&"ravel-server").chain(args)).expect("flags parse");
        let retry = retry_on(Arc::new(ManualClock::default()));
        gate(&mut cli, store, Some(&KEY), &retry).await;
        cli.maintenance.count_index_build
    }

    /// Over every record shape the gate distinguishes, the server's answer is
    /// ravel-maintain's own, reason included.
    #[tokio::test]
    async fn the_gate_answers_with_ravel_maintains_check() {
        let keys = CompatKeys::from_file_keys(&[KEY]).expect("key");
        let mut answers = std::collections::BTreeSet::new();
        for families in [
            None,
            Some(&[][..]),
            Some(&[(FAMILY_DIDX, 1)][..]),
            Some(&[(FAMILY_DIDX, 1), (FAMILY_COMPACTION_RECORD, 2)][..]),
            Some(&[(FAMILY_DIDX, 2), (FAMILY_COMPACTION_RECORD, 3)][..]),
            Some(&[(FAMILY_DIDX, 1), (FAMILY_COMPACTION_RECORD, 4)][..]),
            Some(&[(FAMILY_DIDX, 1), (FAMILY_COMPACTION_RECORD, 3)][..]),
        ] {
            let store = MemoryStore::new();
            let stored = match families {
                Some(families) => Some(
                    create_compat(&store, &keys, record(families))
                        .await
                        .expect("create sys/compat")
                        .0,
                ),
                None => None,
            };
            let retry = retry_on(Arc::new(ManualClock::default()));
            let ours = read_publishable(&store, Some(&KEY), &retry).await;
            let shared = ravel_maintain::count_index_publishable(stored.as_ref());
            answers.insert(format!("{shared:?}"));
            assert_eq!(
                ours,
                shared.map_err(CountIndexBuildOff::NotPublishable),
                "{families:?}"
            );
        }
        assert_eq!(
            answers.len(),
            7,
            "each shape has its own answer: {answers:?}"
        );
    }

    /// A blip on the read is retried and the build stays on. A store that
    /// stays down past the startup deadline turns the build off and does not
    /// refuse startup.
    #[tokio::test]
    async fn a_failed_compat_read_is_retried_then_turns_the_build_off() {
        let store = publishable_store(transient_then_ok(Op::Get, COMPAT_KEY, 2)).await;
        assert!(gated(&[], &store).await);
        assert_eq!(store.fault_count(Op::Get, FaultKind::Transient), 2);

        let store = publishable_store(always_transient(Op::Get, COMPAT_KEY)).await;
        assert!(!gated(&[], &store).await);
        assert!(store.fault_count(Op::Get, FaultKind::Transient) > 1);
    }

    /// The level and message of every event on this thread.
    #[derive(Clone, Default)]
    struct Events(Arc<parking_lot::Mutex<Vec<(tracing::Level, String)>>>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Events {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            struct Message(String);
            impl tracing::field::Visit for Message {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    if field.name() == "message" {
                        self.0 = format!("{value:?}");
                    }
                }
            }
            let mut message = Message(String::new());
            event.record(&mut message);
            self.0.lock().push((*event.metadata().level(), message.0));
        }
    }

    /// Runs the gate for a server started with no flags over `store`, with
    /// `elapsed` of the startup deadline used up, and returns the level and
    /// text of its `count index build off` lines.
    async fn off_lines(
        store: &FaultStore<MemoryStore>,
        elapsed: Duration,
    ) -> Vec<(tracing::Level, String)> {
        use tracing_subscriber::layer::SubscriberExt as _;

        // With one live dispatcher, tracing caches a callsite's interest from
        // the first thread to reach it, so a sibling test with no subscriber
        // could disable these lines. A second one, kept for the process,
        // makes the interest per dispatcher.
        static KEEP_TWO_DISPATCHERS: std::sync::OnceLock<tracing::Dispatch> =
            std::sync::OnceLock::new();
        KEEP_TWO_DISPATCHERS
            .get_or_init(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));
        let events = Events::default();
        let _guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(events.clone()));
        let clock = Arc::new(ManualClock::default());
        clock.advance(elapsed);
        let mut cli = Cli::try_parse_from(["ravel-server"]).expect("flags parse");
        gate(&mut cli, store, Some(&KEY), &retry_on(clock)).await;
        let lines: Vec<_> = events
            .0
            .lock()
            .iter()
            .filter(|(_, message)| message.starts_with("count index build off: "))
            .cloned()
            .collect();
        assert_eq!(cli.maintenance.count_index_build, lines.is_empty());
        lines
    }

    /// One transient failure after the startup deadline has passed gets no
    /// retry and turns the build off, and an error that is not transient gets
    /// none with the whole deadline left. Both are logged at WARN; a
    /// configuration reason is logged at INFO.
    #[tokio::test]
    async fn an_unretried_compat_read_failure_is_a_warning() {
        let one_blip = || transient_then_ok(Op::Get, COMPAT_KEY, 1);
        let in_time = publishable_store(one_blip()).await;
        assert_eq!(off_lines(&in_time, Duration::ZERO).await, []);

        let late = publishable_store(one_blip()).await;
        let permanent = publishable_store(always_permanent(Op::Get, COMPAT_KEY)).await;
        for (store, elapsed, kind) in [
            (&late, DEADLINE, FaultKind::Transient),
            (&permanent, Duration::ZERO, FaultKind::Permanent),
        ] {
            let lines = off_lines(store, elapsed).await;
            assert_eq!(lines.len(), 1, "{lines:?}");
            assert_eq!(lines[0].0, tracing::Level::WARN, "{lines:?}");
            assert!(
                lines[0]
                    .1
                    .starts_with("count index build off: sys/compat could not be read: "),
                "{lines:?}"
            );
            assert_eq!(store.fault_count(Op::Get, kind), 1, "no retry");
        }

        let absent = FaultStore::new(MemoryStore::new(), FaultPlan::empty());
        assert_eq!(
            off_lines(&absent, Duration::ZERO).await,
            [(
                tracing::Level::INFO,
                "count index build off: no compat policy: sys/compat is absent".to_string()
            )]
        );
    }

    /// `sys/compat` is not read where the answer cannot depend on it: with
    /// the switch off, and in a process with no maintenance loop.
    #[tokio::test]
    async fn sys_compat_is_read_only_for_a_maintenance_loop_with_the_switch_on() {
        for args in [
            &["--count-index-build=false"][..],
            &["--mode", "gateway"][..],
            &["--mode", "query"][..],
            &["--disable-maintenance"][..],
        ] {
            let store = publishable_store(always_transient(Op::Get, COMPAT_KEY)).await;
            assert!(!gated(args, &store).await, "{args:?}");
            assert_eq!(
                store.fault_count(Op::Get, FaultKind::Transient),
                0,
                "{args:?}"
            );
        }
    }
}
