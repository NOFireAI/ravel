//! The stored ratio of a log buffer's last completed flush (ADR-5200
//! decision 2): the flush's object estimate (`flush_est_bytes` at flush open)
//! over the byte length of the data object it stored. A log shard actor keeps
//! one per tenant and scales the size target of that tenant's next buffer by
//! it, when the buffer holds no strict waiter.
//!
//! The ratio is fixed point in units of `1 / RATIO_ONE`, rounded down, and
//! never below one. It has no upper clamp. The scaled target is `target_bytes`
//! times the ratio, rounded down and saturating at `usize::MAX`. All of it is
//! integer arithmetic over `u128`, so nothing overflows and no float is
//! compared.
//!
//! The state is the actor's memory only. A tenant's entry is removed on a
//! flush tick once the tenant has no buffer and no flush in flight on the
//! shard and its last flush completed at least `max_flush_delay_idle` before,
//! so the map holds only tenants that flushed recently, and a tenant that
//! comes back after that starts again at one, as it does after a restart.

use std::collections::HashMap;

use ravel_types::TenantHash;

/// One, in the ratio's fixed-point units.
pub(crate) const RATIO_ONE: u64 = 1 << 16;

/// `object_estimate / stored` in units of `1 / RATIO_ONE`, rounded down and
/// raised to [`RATIO_ONE`]. `None` for an empty stored object, which no
/// completed flush writes.
pub(crate) fn ratio_of(object_estimate: u64, stored: u64) -> Option<u64> {
    if stored == 0 {
        return None;
    }
    let ratio = (u128::from(object_estimate) * u128::from(RATIO_ONE)) / u128::from(stored);
    Some(u64::try_from(ratio).unwrap_or(u64::MAX).max(RATIO_ONE))
}

/// `target_bytes` times `ratio` (in units of `1 / RATIO_ONE`), rounded down,
/// saturating at `usize::MAX`.
pub(crate) fn scaled_target(target_bytes: usize, ratio: u64) -> usize {
    let scaled = (target_bytes as u128 * u128::from(ratio)) / u128::from(RATIO_ONE);
    usize::try_from(scaled).unwrap_or(usize::MAX)
}

#[derive(Debug, Clone, Copy)]
struct Recorded {
    ratio: u64,
    recorded_ns: i64,
}

/// Each tenant's ratio on one log shard actor.
#[derive(Debug, Default)]
pub(crate) struct FlushRatios {
    by_tenant: HashMap<TenantHash, Recorded>,
}

impl FlushRatios {
    /// The ratio in effect for `tenant`: its last completed flush's, or
    /// [`RATIO_ONE`] when none is held.
    pub(crate) fn get(&self, tenant: TenantHash) -> u64 {
        self.by_tenant.get(&tenant).map_or(RATIO_ONE, |r| r.ratio)
    }

    /// Records a completed flush of `tenant` and returns the ratio now in
    /// effect, or `None` (leaving the state as it was) for an empty object.
    pub(crate) fn record(
        &mut self,
        tenant: TenantHash,
        object_estimate: u64,
        stored: u64,
        now_ns: i64,
    ) -> Option<u64> {
        let ratio = ratio_of(object_estimate, stored)?;
        self.by_tenant.insert(
            tenant,
            Recorded {
                ratio,
                recorded_ns: now_ns,
            },
        );
        Some(ratio)
    }

    /// Removes every tenant `active` says has no buffer and no flush in
    /// flight whose ratio was recorded at least `retain_ns` before `now_ns`.
    pub(crate) fn prune(
        &mut self,
        now_ns: i64,
        retain_ns: i64,
        active: impl Fn(TenantHash) -> bool,
    ) {
        self.by_tenant.retain(|tenant, r| {
            active(*tenant) || now_ns.saturating_sub(r.recorded_ns) < retain_ns
        });
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.by_tenant.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ratio_is_estimate_over_stored_rounded_down_and_never_below_one() {
        assert_eq!(ratio_of(8, 1), Some(8 * RATIO_ONE));
        // 10 / 3 = 3.333..., rounded down at 1/65536.
        assert_eq!(ratio_of(10, 3), Some(218_453));
        assert_eq!(ratio_of(3, 10), Some(RATIO_ONE));
        assert_eq!(ratio_of(5, 5), Some(RATIO_ONE));
        assert_eq!(ratio_of(5, 0), None);
        assert_eq!(
            ratio_of(u64::MAX, 1),
            Some(u64::MAX),
            "saturates rather than wrapping"
        );
    }

    #[test]
    fn scaled_target_rounds_down_and_saturates() {
        assert_eq!(scaled_target(8 << 20, RATIO_ONE), 8 << 20);
        assert_eq!(scaled_target(1_000, 218_453), 3_333);
        assert_eq!(scaled_target(usize::MAX, 2 * RATIO_ONE), usize::MAX);
        assert_eq!(scaled_target(usize::MAX, u64::MAX), usize::MAX);
    }

    #[test]
    fn prune_keeps_active_and_recent_tenants_only() {
        let (a, b, c) = (
            TenantHash([1; 16]),
            TenantHash([2; 16]),
            TenantHash([3; 16]),
        );
        let mut ratios = FlushRatios::default();
        ratios.record(a, 40, 10, 0);
        ratios.record(b, 40, 10, 0);
        ratios.record(c, 40, 10, 50);
        ratios.prune(100, 60, |t| t == a);
        assert_eq!(ratios.get(a), 4 * RATIO_ONE, "a buffer or flush keeps it");
        assert_eq!(
            ratios.get(b),
            RATIO_ONE,
            "idle past the window: back to one"
        );
        assert_eq!(ratios.get(c), 4 * RATIO_ONE, "recorded inside the window");
        assert_eq!(ratios.len(), 2);
    }
}
