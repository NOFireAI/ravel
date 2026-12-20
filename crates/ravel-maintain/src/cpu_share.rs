//! The maintenance CPU share (issue #3853): how many of the usable cores a
//! process's compaction units may use together.
//!
//! A process that also ingests installs a [`CpuSharePolicy`] on its
//! [`crate::compact::UnitPacing`]. Each unit resolves it once, when it is
//! planned, into a [`UnitCpuPlan`] that it keeps for its whole run: the
//! share's cores while ingest is active, or the whole machine once ingest has
//! been idle for the policy's idle period. A process with no policy (`ravel-
//! server --mode maintain`, the CLI) plans every unit on the whole machine.
//!
//! A plan below the whole machine bounds two things: the cores each unit's
//! derivations divide ([`crate::config::CompactorConfig::unit_core_share`]),
//! and the number of units admitted at once, which is at most the share's
//! cores, since a unit needs at least one of them.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use crate::clock::Clock;

/// The default share of the usable cores a process that also ingests gives
/// its compaction units: three eighths, rounded up to whole cores, so 3 of 8.
/// On 8 vCPU nodes ingesting 120,000 log lines/s, a share of 3 cores
/// compacted each full hour in 2,977 to 3,044 s where a share of 2 took 3,587
/// to 3,668 s (issue #3853 comment 7691181615); no other node size was
/// measured.
pub const DEFAULT_MAINTAIN_CPU_SHARE: f64 = 0.375;

/// The smallest share accepted.
pub const MIN_MAINTAIN_CPU_SHARE: f64 = 0.1;

/// The default ingest idle period after which units planned later may use the
/// whole machine.
pub const DEFAULT_INGEST_IDLE: Duration = Duration::from_secs(60);

/// The time of the last ingest request a process saw. The ingest admission
/// layer calls [`Self::note_request`] for every ingest request, admitted or
/// shed; [`Self::idle_ns`] is the time since then. A new tracker counts its
/// own construction as the last request, so a process that has never
/// ingested is idle only once the idle period has passed since it started.
pub struct IngestActivity {
    clock: Arc<dyn Clock>,
    last_ns: AtomicI64,
}

impl std::fmt::Debug for IngestActivity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IngestActivity")
            .field("last_ns", &self.last_ns.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl IngestActivity {
    /// A tracker reading `clock`, with its last request at the clock's now.
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        let now = clock.now_ns();
        IngestActivity {
            clock,
            last_ns: AtomicI64::new(now),
        }
    }

    /// Record one ingest request at the clock's now. A clock that steps back
    /// never moves the last request earlier.
    pub fn note_request(&self) {
        self.last_ns
            .fetch_max(self.clock.now_ns(), Ordering::Relaxed);
    }

    /// Nanoseconds since the last ingest request, at least 0.
    pub fn idle_ns(&self) -> i64 {
        self.clock
            .now_ns()
            .saturating_sub(self.last_ns.load(Ordering::Relaxed))
            .max(0)
    }
}

/// Why a unit was planned on the cores it was.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CpuShareReason {
    /// Ingest was active: the policy's share of the usable cores.
    Share,
    /// Ingest had been idle for the policy's idle period: the whole machine.
    IdleWidening,
    /// No policy is installed, as in `--mode maintain`: the whole machine.
    MaintainMode,
    /// Ingest was active, a lone unit's estimate fits the admission limit at
    /// no grant on the share's cores, and the unit cannot take the scatter
    /// route: the least cores above the share at which it fits, or the whole
    /// machine when it fits at none.
    DeadlineWidening,
    /// Ingest was active, a lone unit's estimate fits the admission limit at
    /// no grant on the share's cores, and the route is available to it
    /// (switched on and configured, with no route refusal, no `share_route`
    /// lifetime abandon and no lifetime abandon of a route-priced attempt
    /// recorded for its bucket): the share's cores, alone, whether or not a
    /// count above the share would fit. Its estimate at `k = 1` is the route
    /// model's where the route's sizing accepts the unit. The
    /// merge calls the route there when the unit's geometry sends it to the
    /// two-level merge, and the route's own checks decide whether the route
    /// builds it.
    ShareRoute,
}

impl CpuShareReason {
    /// The label log lines carry.
    pub fn label(self) -> &'static str {
        match self {
            CpuShareReason::Share => "share",
            CpuShareReason::IdleWidening => "idle_widening",
            CpuShareReason::MaintainMode => "maintain_mode",
            CpuShareReason::DeadlineWidening => "deadline_widening",
            CpuShareReason::ShareRoute => "share_route",
        }
    }
}

/// The cores one unit was planned on, fixed for its whole run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnitCpuPlan {
    /// The usable cores of the host when the unit was planned.
    pub usable_cores: usize,
    /// The cores the process's units may use together, at most
    /// `usable_cores` and at least 1.
    pub cores: usize,
    pub reason: CpuShareReason,
}

impl UnitCpuPlan {
    /// The whole machine, for `reason`.
    pub fn whole(usable_cores: usize, reason: CpuShareReason) -> Self {
        let usable_cores = usable_cores.max(1);
        UnitCpuPlan {
            usable_cores,
            cores: usable_cores,
            reason,
        }
    }

    /// This plan widened to `cores` for a unit's deadline, within 1 and the
    /// usable cores.
    pub fn deadline_widened(&self, cores: usize) -> Self {
        UnitCpuPlan {
            usable_cores: self.usable_cores,
            cores: cores.clamp(1, self.usable_cores.max(1)),
            reason: CpuShareReason::DeadlineWidening,
        }
    }

    /// This plan, on its own cores, for a unit held on the share for the
    /// scatter route.
    pub fn share_route(&self) -> Self {
        UnitCpuPlan {
            reason: CpuShareReason::ShareRoute,
            ..*self
        }
    }

    /// Whether the plan holds units below the whole machine. A share of 1.0
    /// is not limited, so it derives exactly what no share derives.
    pub fn limited(&self) -> bool {
        self.cores < self.usable_cores
    }

    /// The cores a derivation on `cores` usable cores may divide: the plan's
    /// cores when it is limited, else `cores` unchanged.
    pub fn bound_cores(&self, cores: usize) -> usize {
        if self.limited() {
            self.cores.min(cores).max(1)
        } else {
            cores
        }
    }

    /// The units that may run at once under `configured`: at most the plan's
    /// cores when it is limited, else `configured` unchanged.
    pub fn bound_units(&self, configured: usize) -> usize {
        let configured = configured.max(1);
        if self.limited() {
            configured.min(self.cores)
        } else {
            configured
        }
    }
}

/// The share policy of a process that also ingests.
#[derive(Debug, Clone)]
pub struct CpuSharePolicy {
    fraction: f64,
    idle_after_ns: i64,
    activity: Arc<IngestActivity>,
}

impl CpuSharePolicy {
    /// `fraction` of the usable cores while ingest is active, the whole
    /// machine once `activity` has been idle for `idle_after`. `fraction` is
    /// clamped to [`MIN_MAINTAIN_CPU_SHARE`]..=1.0, and a `NaN` reads as 1.0;
    /// the server refuses both at startup before they reach here.
    pub fn new(fraction: f64, idle_after: Duration, activity: Arc<IngestActivity>) -> Self {
        let fraction = if fraction.is_nan() {
            1.0
        } else {
            fraction.clamp(MIN_MAINTAIN_CPU_SHARE, 1.0)
        };
        CpuSharePolicy {
            fraction,
            idle_after_ns: i64::try_from(idle_after.as_nanos()).unwrap_or(i64::MAX),
            activity,
        }
    }

    /// The share's fraction of the usable cores.
    pub fn fraction(&self) -> f64 {
        self.fraction
    }

    /// The ingest activity tracker the policy reads.
    pub fn activity(&self) -> &Arc<IngestActivity> {
        &self.activity
    }

    /// The plan for a unit planned now on `usable_cores`.
    pub fn plan(&self, usable_cores: usize) -> UnitCpuPlan {
        if self.activity.idle_ns() >= self.idle_after_ns {
            return UnitCpuPlan::whole(usable_cores, CpuShareReason::IdleWidening);
        }
        let usable_cores = usable_cores.max(1);
        UnitCpuPlan {
            usable_cores,
            cores: share_cores(self.fraction, usable_cores),
            reason: CpuShareReason::Share,
        }
    }
}

/// `fraction` of `usable_cores`, rounded up to whole cores, within 1 and
/// `usable_cores`. The product is taken a hair low before rounding up, so a
/// fraction like 0.3 of 10 gives 3, not 4 from its binary representation.
pub fn share_cores(fraction: f64, usable_cores: usize) -> usize {
    let usable_cores = usable_cores.max(1);
    let product = usable_cores as f64 * fraction - 1e-9;
    let cores = if product.is_finite() && product > 0.0 {
        product.ceil() as usize
    } else {
        1
    };
    cores.clamp(1, usable_cores)
}

/// The plan for a unit planned now under `policy`, or on the whole machine
/// with no policy.
pub fn plan_unit_cpu(policy: Option<&CpuSharePolicy>, usable_cores: usize) -> UnitCpuPlan {
    match policy {
        Some(policy) => policy.plan(usable_cores),
        None => UnitCpuPlan::whole(usable_cores, CpuShareReason::MaintainMode),
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use crate::clock::FixedClock;

    fn policy(fraction: f64, clock: &FixedClock) -> CpuSharePolicy {
        CpuSharePolicy::new(
            fraction,
            DEFAULT_INGEST_IDLE,
            Arc::new(IngestActivity::new(Arc::new(clock.clone()))),
        )
    }

    #[test]
    fn share_cores_rounds_a_quarter_up() {
        assert_eq!(share_cores(0.25, 8), 2);
        assert_eq!(share_cores(0.25, 5), 2);
        assert_eq!(share_cores(0.25, 16), 4);
        assert_eq!(share_cores(0.25, 4), 1);
        assert_eq!(share_cores(0.25, 2), 1);
        assert_eq!(share_cores(0.25, 1), 1);
        assert_eq!(share_cores(0.3, 10), 3);
        assert_eq!(share_cores(0.1, 4), 1);
        assert_eq!(share_cores(1.0, 8), 8);
    }

    /// Three eighths rounds up to whole cores: 3 of 8, and on the other
    /// sizes 1 of 1, 1 of 2, 2 of 4, 2 of 5 and 6 of 16.
    #[test]
    fn share_cores_rounds_three_eighths_up() {
        for (usable, want) in [(1, 1), (2, 1), (4, 2), (5, 2), (8, 3), (16, 6)] {
            assert_eq!(share_cores(0.375, usable), want, "0.375 of {usable} cores");
        }
    }

    /// The default share is exactly 0.375.
    #[test]
    fn the_default_share_is_three_eighths() {
        assert_eq!(
            DEFAULT_MAINTAIN_CPU_SHARE.to_bits(),
            0.375_f64.to_bits(),
            "the default share is 0.375"
        );
    }

    /// The default share gives 3 of 8 cores, and 1 of 1, 1 of 2, 2 of 4, 2
    /// of 5 and 6 of 16.
    #[test]
    fn the_default_share_gives_three_of_eight_cores() {
        for (usable, want) in [(1, 1), (2, 1), (4, 2), (5, 2), (8, 3), (16, 6)] {
            assert_eq!(
                share_cores(DEFAULT_MAINTAIN_CPU_SHARE, usable),
                want,
                "the default share of {usable} cores"
            );
        }
    }

    #[test]
    fn a_whole_share_is_not_limited() {
        let clock = FixedClock::new(0);
        let plan = policy(1.0, &clock).plan(8);
        assert_eq!(plan.reason, CpuShareReason::Share);
        assert!(!plan.limited());
        assert_eq!(plan.bound_cores(8), 8);
        assert_eq!(plan.bound_units(4), 4);
        // On fewer cores than units, the configured count is kept as before.
        assert_eq!(policy(1.0, &clock).plan(2).bound_units(4), 4);
    }

    #[test]
    fn config_fraction_out_of_range_is_clamped() {
        let clock = FixedClock::new(0);
        assert_eq!(policy(0.01, &clock).fraction(), MIN_MAINTAIN_CPU_SHARE);
        assert_eq!(policy(3.0, &clock).fraction(), 1.0);
        assert_eq!(policy(f64::NAN, &clock).fraction(), 1.0);
    }

    /// Idle is the time since the last ingest request on the policy's clock:
    /// the share holds until the idle period has passed, a request resets it,
    /// and a plan made before the period keeps the share it was made with.
    #[test]
    fn idle_widening_applies_only_to_plans_made_after_the_idle_period() {
        let clock = FixedClock::new(1_000);
        let share = policy(0.25, &clock);
        let before = share.plan(8);
        assert_eq!((before.cores, before.reason), (2, CpuShareReason::Share));

        clock.set(1_000 + DEFAULT_INGEST_IDLE.as_nanos() as i64 - 1);
        assert_eq!(share.plan(8).reason, CpuShareReason::Share);

        clock.set(1_000 + DEFAULT_INGEST_IDLE.as_nanos() as i64);
        let after = share.plan(8);
        assert_eq!(
            (after.cores, after.reason),
            (8, CpuShareReason::IdleWidening)
        );
        assert!(!after.limited());
        // The earlier plan is a value: it keeps its share.
        assert_eq!((before.cores, before.bound_cores(8)), (2, 2));

        share.activity().note_request();
        let again = share.plan(8);
        assert_eq!((again.cores, again.reason), (2, CpuShareReason::Share));
    }

    #[test]
    fn no_policy_plans_the_whole_machine_as_maintain_mode() {
        let plan = plan_unit_cpu(None, 8);
        assert_eq!((plan.cores, plan.reason), (8, CpuShareReason::MaintainMode));
        assert_eq!(plan.bound_units(4), 4);
    }
}
