//! `maintain migrate --count-index-build`: the count index of a re-encoded
//! logs output (ADR-5255 decision 8, issue #5396).
//!
//! The switch acts on the force 2 re-encodes of
//! `--reencode-compaction-parts` alone. It reads `sys/compat` through the
//! [`CompatView`] ravel-server builds its own policy on, installs a
//! [`MaintainCompatPolicy`] over it on the re-encodes' compactor config, and
//! turns [`CompactorConfig::count_index_build`] on there. The walk's L0
//! migrations keep the config they run with without the switch: no policy and
//! no index.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use ravel_catalog::compat::{
    CompatClock, CompatError, CompatKeys, CompatView, DEFAULT_COMPAT_REFRESH_INTERVAL,
};
use ravel_ingest::Clock as _;
use ravel_maintain::{
    CompactorConfig, CountIndexBuildOff, CountIndexPublication, MaintainCompatPolicy,
    ReencodedCountIndex, ReencodedLogsOutput, count_index_publishable,
};
use ravel_object_store::{ObjectStoreBackend, StoreError};

/// Why `maintain migrate --count-index-build` is refused before it touches the
/// store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CountIndexSwitchError {
    #[error(
        "--count-index-build needs --reencode-compaction-parts: it builds the count index of the \
         logs outputs that flag re-encodes, and of nothing else"
    )]
    WithoutReencode,
    #[error(
        "--count-index-build needs --tenant-hash-key-file: an index is published only under the \
         store's sys/compat, which is MAC-signed under the deployment key, so an unkeyed store \
         carries no compat record that activates the index"
    )]
    Unkeyed,
}

/// The keys `--count-index-build` reads `sys/compat` with, from the global
/// `--tenant-hash-key-file`, or `None` with the switch off, which reads no
/// file. Refuses the switch without `--reencode-compaction-parts` and without
/// a key file.
pub fn switch_keys(
    count_index_build: bool,
    reencode_compaction_parts: bool,
    key_file: Option<&Path>,
) -> anyhow::Result<Option<CompatKeys>> {
    if !count_index_build {
        return Ok(None);
    }
    if !reencode_compaction_parts {
        return Err(CountIndexSwitchError::WithoutReencode.into());
    }
    match crate::compat::load_compat_keys(key_file)? {
        Some(keys) => Ok(Some(keys)),
        None => Err(CountIndexSwitchError::Unkeyed.into()),
    }
}

/// `sys/compat` could not be read, so a run given `--count-index-build` is
/// refused before its walk: a re-encode without the index would not be done
/// again until the next version bump.
#[derive(Debug, thiserror::Error)]
#[error(
    "--count-index-build: sys/compat could not be read (attempts: {attempts}), so nothing was \
     migrated: {cause}. Fix the cause and run again; without the switch the run re-encodes \
     without an index"
)]
pub struct CompatReadRefused {
    pub attempts: u32,
    /// The error of the last attempt that ended.
    pub cause: CompatError,
}

/// A first read of `sys/compat` that failed for good.
#[derive(Debug)]
pub(crate) struct FailedRead {
    pub(crate) attempts: u32,
    /// The error of the last attempt that ended.
    pub(crate) cause: CompatError,
}

impl From<FailedRead> for CompatReadRefused {
    fn from(FailedRead { attempts, cause }: FailedRead) -> Self {
        CompatReadRefused { attempts, cause }
    }
}

/// How long after the first read of `sys/compat` starts another one may start;
/// ravel-server's `--startup-store-deadline` default.
const READ_DEADLINE: Duration = Duration::from_secs(15);
/// The least time a retry of the read gets before it is cut off.
const MIN_RETRY: Duration = Duration::from_secs(5);
/// The wait before the first retry; it doubles up to [`MAX_BACKOFF`].
const INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(2);

/// Whether a failed read of `sys/compat` is tried again: on the store errors
/// ravel-server's startup reads retry (its `store_error_retry_cause`), a
/// transient one or a refusal of the request's clock.
fn read_is_retried(err: &CompatError) -> bool {
    matches!(err, CompatError::Store { source, .. }
        if source.is_retryable() || matches!(source, StoreError::ClockSkewed(_)))
}

/// The run's first read of `sys/compat`, retried until [`READ_DEADLINE`]. Only
/// a retry is cut off; the store's own timeouts end the first attempt.
pub(crate) async fn first_read(view: &CompatView) -> Result<(), FailedRead> {
    let started = tokio::time::Instant::now();
    let mut attempts = 1;
    let mut backoff = INITIAL_BACKOFF;
    let mut read = view.refresh().await;
    loop {
        let cause = match read {
            Ok(_) => return Ok(()),
            Err(err) => err,
        };
        if !read_is_retried(&cause) || started.elapsed() + backoff >= READ_DEADLINE {
            return Err(FailedRead { attempts, cause });
        }
        tracing::warn!(
            attempt = attempts,
            error = %cause,
            "sys/compat read failed; retrying"
        );
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
        attempts += 1;
        let bound = READ_DEADLINE
            .saturating_sub(started.elapsed())
            .max(MIN_RETRY);
        read = match tokio::time::timeout(bound, view.refresh()).await {
            Ok(read) => read,
            Err(_) => return Err(FailedRead { attempts, cause }),
        };
    }
}

/// `--count-index-build`, given: the keys `sys/compat` is read with and the
/// clock its reads are aged against.
#[derive(Clone)]
pub struct CountIndexSwitch {
    keys: CompatKeys,
    clock: Arc<dyn CompatClock>,
}

impl CountIndexSwitch {
    /// The switch on the wall clock.
    pub fn new(keys: CompatKeys) -> Self {
        Self::with_clock(keys, Arc::new(LiveCompatClock))
    }

    pub fn with_clock(keys: CompatKeys, clock: Arc<dyn CompatClock>) -> Self {
        CountIndexSwitch { keys, clock }
    }
}

impl std::fmt::Debug for CountIndexSwitch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CountIndexSwitch")
            .field("keys", &self.keys)
            .finish_non_exhaustive()
    }
}

/// The moving wall clock the view stamps its reads with and the policy ages
/// them against.
#[derive(Debug, Clone, Copy)]
pub(crate) struct LiveCompatClock;

impl CompatClock for LiveCompatClock {
    fn now_unix_ns(&self) -> i64 {
        ravel_ingest::SystemClock.now_ns()
    }
}

/// The switch as resolved against the store's `sys/compat`.
pub(crate) enum ReencodeIndex {
    /// The re-encodes build and publish under this policy.
    On(MaintainCompatPolicy),
    /// Nothing built could be published, so the re-encodes run as they do
    /// without the switch.
    Off(CountIndexBuildOff),
}

impl ReencodeIndex {
    /// Read `sys/compat` and decide. A read that fails for good is refused
    /// rather than taken as a reason to run without the build.
    pub(crate) async fn resolve(
        store: Arc<dyn ObjectStoreBackend>,
        switch: &CountIndexSwitch,
    ) -> Result<Self, CompatReadRefused> {
        let view = CompatView::new(store, switch.keys.clone(), Arc::clone(&switch.clock));
        first_read(&view).await?;
        Ok(match count_index_publishable(view.last_record().as_ref()) {
            Ok(()) => ReencodeIndex::On(MaintainCompatPolicy::new(view, Arc::clone(&switch.clock))),
            Err(off) => ReencodeIndex::Off(off),
        })
    }

    /// The report line saying whether the re-encodes build. The reason is
    /// worded as ravel-server's startup line words it.
    pub(crate) fn line(&self) -> String {
        match self {
            ReencodeIndex::On(_) => "count_index_build: on".to_string(),
            ReencodeIndex::Off(off) => format!("count index build off: {off}"),
        }
    }

    /// The config the re-encodes run under instead of `config`, or `None` to
    /// run them under `config` itself.
    pub(crate) fn reencode_config(&self, config: &CompactorConfig) -> Option<CompactorConfig> {
        match self {
            ReencodeIndex::On(policy) => Some(CompactorConfig {
                compat_policy: Some(policy.clone()),
                count_index_build: true,
                ..config.clone()
            }),
            ReencodeIndex::Off(_) => None,
        }
    }

    /// Keep the policy's view fresh until the returned guard drops, or `None`
    /// with no policy to refresh.
    pub(crate) fn refresh(&self) -> Option<ViewRefresh> {
        match self {
            ReencodeIndex::On(policy) => Some(ViewRefresh::spawn(
                policy.view().clone(),
                DEFAULT_COMPAT_REFRESH_INTERVAL,
            )),
            ReencodeIndex::Off(_) => None,
        }
    }

    /// One `reencoded_logs_output:` line per re-encoded logs output, under
    /// their count.
    pub(crate) fn report(&self, outputs: &[ReencodedLogsOutput]) -> String {
        let mut out = format!("reencoded_logs_outputs: {}\n", outputs.len());
        for output in outputs {
            out.push_str(&format!(
                "reencoded_logs_output: shard={} hour={} {}\n",
                output.shard,
                output.ingest_hour,
                self.outcome(&output.count_index)
            ));
        }
        out
    }

    fn outcome(&self, index: &ReencodedCountIndex) -> String {
        let not_published = |reason: &str| format!("count_index=not_published reason={reason}");
        match index {
            ReencodedCountIndex::BuildOff => not_published(match self {
                ReencodeIndex::Off(off) => off.reason(),
                ReencodeIndex::On(_) => "build_off",
            }),
            ReencodedCountIndex::NotBuilt { reason } => not_published(reason),
            ReencodedCountIndex::Resolved(publication) => match publication {
                CountIndexPublication::Published { key, size, .. } => {
                    format!("count_index=published key={key:?} bytes={size}")
                }
                CountIndexPublication::NotConfirmed { key, size, reason } => {
                    format!("count_index=not_confirmed reason={reason} key={key:?} bytes={size}")
                }
                CountIndexPublication::NotPublished { reason } => not_published(reason),
                CountIndexPublication::LostRace { winner, .. } => {
                    let winner = match winner {
                        Some((key, present)) => {
                            format!("winner_key={key:?} winner_present={present}")
                        }
                        None => "winner_key=none".to_string(),
                    };
                    format!("{} {winner}", not_published("lost_race"))
                }
            },
        }
    }
}

/// The task that re-reads `sys/compat` while a run writes under a policy: a
/// view 10 minutes old refuses every PUT. Aborted on drop.
pub(crate) struct ViewRefresh(tokio::task::JoinHandle<()>);

impl ViewRefresh {
    pub(crate) fn spawn(view: CompatView, interval: Duration) -> Self {
        ViewRefresh(tokio::spawn(async move {
            loop {
                tokio::time::sleep(interval).await;
                if let Err(err) = view.refresh().await {
                    tracing::warn!(
                        error = %err,
                        "sys/compat refresh failed; keeping the last successful read"
                    );
                }
            }
        }))
    }
}

impl Drop for ViewRefresh {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::sync::atomic::{AtomicI64, Ordering};

    use ravel_catalog::compat::{
        COMPAT_FORMAT_VERSION, COMPAT_KEY, FAMILY_COMPACTION_RECORD, FAMILY_DIDX,
    };
    use ravel_object_store::fault::{
        FaultKind, FaultPlan, FaultStore, Op, Rule, ScriptedFault, Sequence,
    };
    use ravel_object_store::memory::MemoryStore;
    use ravel_proto::sys::v1::{CompatFamily, CompatRecord};

    use super::*;

    /// A clock that moves only when a test sets it.
    #[derive(Default)]
    struct SetClock(AtomicI64);

    impl CompatClock for SetClock {
        fn now_unix_ns(&self) -> i64 {
            self.0.load(Ordering::SeqCst)
        }
    }

    fn keys() -> CompatKeys {
        CompatKeys::from_file_keys(&[[7; 32]]).expect("key")
    }

    /// A store whose `sys/compat` lets an index be published, under `plan`.
    async fn publishable(plan: FaultPlan) -> Arc<FaultStore<MemoryStore>> {
        let family = |family: &str, active_write_version| CompatFamily {
            family: family.to_string(),
            active_write_version,
            activated_epoch: 1,
            ..Default::default()
        };
        let store = Arc::new(FaultStore::new(MemoryStore::new(), plan));
        ravel_catalog::compat::create_compat(
            store.inner(),
            &keys(),
            CompatRecord {
                format_version: COMPAT_FORMAT_VERSION,
                compat_epoch: 1,
                families: vec![family(FAMILY_COMPACTION_RECORD, 3), family(FAMILY_DIDX, 1)],
                ..Default::default()
            },
        )
        .await
        .expect("create sys/compat");
        store
    }

    fn blip() -> ScriptedFault {
        ScriptedFault::Transient("blip".into())
    }

    /// The GETs of `sys/compat`, in order: whether each passes or blips, and
    /// every later one passes.
    fn reads(passes: &[bool]) -> FaultPlan {
        let reads = Sequence::new(Op::Get).with_key_contains(COMPAT_KEY);
        FaultPlan::empty().with_sequence(passes.iter().fold(reads, |reads, pass| {
            if *pass {
                reads.then_passthrough()
            } else {
                reads.then_fault(blip())
            }
        }))
    }

    /// Every GET of `sys/compat` fails with `fault`.
    fn failing(fault: ScriptedFault) -> FaultPlan {
        FaultPlan::empty().with_rule(Rule::new(Op::Get, fault).with_key_contains(COMPAT_KEY))
    }

    /// One refresh interval, and the moment the refresh it ends takes.
    async fn tick() {
        tokio::time::sleep(DEFAULT_COMPAT_REFRESH_INTERVAL + Duration::from_secs(1)).await;
    }

    /// While the guard lives the policy's view re-reads `sys/compat` once per
    /// refresh interval, and stops when it drops. A refresh that fails keeps
    /// the last good read and its age, and the next one is tried.
    #[tokio::test(start_paused = true)]
    async fn the_view_is_refreshed_until_the_guard_drops() {
        let store = publishable(reads(&[true, true, false])).await;
        let clock = Arc::new(SetClock::default());
        let index = ReencodeIndex::resolve(
            store.clone(),
            &CountIndexSwitch::with_clock(keys(), clock.clone()),
        )
        .await
        .expect("read");
        let ReencodeIndex::On(policy) = &index else {
            panic!("{}", index.line());
        };
        let read_at = || policy.view().last_read_unix_ns().expect("read");
        let failed = || store.fault_count(Op::Get, FaultKind::Transient);
        assert_eq!(read_at(), 0);

        let guard = index.refresh().expect("a policy to refresh");
        clock.0.store(1, Ordering::SeqCst);
        tick().await;
        assert_eq!(
            (read_at(), failed()),
            (1, 0),
            "refreshed after one interval"
        );

        clock.0.store(2, Ordering::SeqCst);
        tick().await;
        assert_eq!((read_at(), failed()), (1, 1), "the last good read is kept");
        assert_eq!(
            count_index_publishable(policy.view().last_record().as_ref()),
            Ok(())
        );

        clock.0.store(3, Ordering::SeqCst);
        tick().await;
        assert_eq!(
            (read_at(), failed()),
            (3, 1),
            "a failure does not end the task"
        );

        drop(guard);
        clock.0.store(4, Ordering::SeqCst);
        tick().await;
        assert_eq!(read_at(), 3, "the task ends with the guard");
    }

    /// A transient failure of the first read is retried and the build stays on.
    /// One that lasts is refused once the deadline leaves no room for another
    /// attempt, and an error that is not transient on the attempt it ended.
    ///
    /// Shown failing when `read_is_retried` accepts every error: the permanent
    /// one is then read more than once.
    #[tokio::test(start_paused = true)]
    async fn the_first_read_retries_only_what_a_retry_can_clear() {
        let switch = CountIndexSwitch::with_clock(keys(), Arc::new(SetClock::default()));
        let store = publishable(reads(&[false, false])).await;
        let index = ReencodeIndex::resolve(store.clone(), &switch)
            .await
            .expect("the third read succeeds");
        assert_eq!(index.line(), "count_index_build: on");
        assert_eq!(store.fault_count(Op::Get, FaultKind::Transient), 2);

        let refused = |store| {
            let switch = switch.clone();
            async move {
                let started = tokio::time::Instant::now();
                let refused = ReencodeIndex::resolve(store, &switch)
                    .await
                    .err()
                    .expect("refused");
                (refused, started.elapsed())
            }
        };
        let store = publishable(failing(blip())).await;
        let (err, took) = refused(store.clone()).await;
        // Waits of 0.1, 0.2, 0.4, 0.8 and 1.6 s, then 2 s each: the sixth of
        // those would end past 15 s.
        assert_eq!((err.attempts, took), (11, Duration::from_millis(13_100)));
        assert_eq!(store.fault_count(Op::Get, FaultKind::Transient), 11);
        assert!(err.to_string().contains("blip"), "{err}");

        let store = publishable(failing(ScriptedFault::Permanent("denied".into()))).await;
        let (err, took) = refused(store.clone()).await;
        assert_eq!((err.attempts, took), (1, Duration::ZERO));
        assert_eq!(store.fault_count(Op::Get, FaultKind::Permanent), 1);
        assert!(err.to_string().contains("denied"), "{err}");
    }

    /// The errors retried are the ones ravel-server's startup read of
    /// `sys/compat` retries.
    #[test]
    fn the_read_is_retried_on_ravel_servers_causes() {
        let store = |source| CompatError::Store {
            key: COMPAT_KEY.to_string(),
            source,
        };
        let text = || "x".to_string();
        let mut retried = Vec::new();
        for err in [
            store(StoreError::Transient(text())),
            store(StoreError::Timeout),
            store(StoreError::Throttled { retry_after_ms: 1 }),
            store(StoreError::ClockSkewed(text())),
            store(StoreError::AccessDenied(text())),
            store(StoreError::Permanent(text())),
            CompatError::BadMac { key: text() },
            CompatError::CasConflict { key: text() },
        ] {
            let ours = read_is_retried(&err);
            let servers = ravel_server::startup_retry::chain_retry_cause(&err).is_some();
            assert_eq!(ours, servers, "{err}");
            retried.push(ours);
        }
        assert_eq!(
            retried,
            [true, true, true, true, false, false, false, false]
        );
    }

    /// Each outcome's words on the report line, the ones no store fixture
    /// reaches included.
    #[test]
    fn each_index_outcome_has_its_report_line() {
        let off = ReencodeIndex::Off(CountIndexBuildOff::CompactionRecordBelow { active: 2 });
        let output = |count_index| ReencodedLogsOutput {
            shard: 1,
            ingest_hour: 7,
            count_index,
        };
        let resolved = |publication| output(ReencodedCountIndex::Resolved(publication));
        let key = || "k.cidx".to_string();
        let printed = off.report(&[
            output(ReencodedCountIndex::BuildOff),
            output(ReencodedCountIndex::NotBuilt {
                reason: ravel_maintain::NOT_BUILT_TOKENIZER,
            }),
            resolved(CountIndexPublication::Published {
                key: key(),
                size: 9,
                reput: false,
            }),
            resolved(CountIndexPublication::NotConfirmed {
                key: key(),
                size: 9,
                reason: ravel_maintain::NOT_CONFIRMED_HEAD_FAILED,
            }),
            resolved(CountIndexPublication::NotPublished {
                reason: ravel_maintain::NOT_PUBLISHED_PUT_FAILED,
            }),
            resolved(CountIndexPublication::LostRace {
                own_key: Some(key()),
                winner: Some((key(), true)),
            }),
            resolved(CountIndexPublication::LostRace {
                own_key: Some(key()),
                winner: None,
            }),
        ]);
        let want = [
            "not_published reason=record_ceiling",
            "not_published reason=tokenizer",
            "published key=\"k.cidx\" bytes=9",
            "not_confirmed reason=head_failed key=\"k.cidx\" bytes=9",
            "not_published reason=put_failed",
            "not_published reason=lost_race winner_key=\"k.cidx\" winner_present=true",
            "not_published reason=lost_race winner_key=none",
        ]
        .map(|tail| format!("reencoded_logs_output: shard=1 hour=7 count_index={tail}\n"))
        .concat();
        assert_eq!(printed, format!("reencoded_logs_outputs: 7\n{want}"));
    }
}
