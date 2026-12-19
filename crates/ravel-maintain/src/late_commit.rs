//! The late-commit fence (ADR-4561): maintenance plans a bucket only from the
//! commit records the store stamped before the bucket's cutoff, and leaves
//! every later one where it is, served and kept.
//!
//! A sealed bucket stops gaining commit PUTs from writers, but a PUT a writer
//! issued before its bound can land after it. A plan that took such a record
//! and a plan that did not would name different input sets for one bucket,
//! which is how a compaction record and an erasure rewrite record end up
//! covering it only in part. Classifying by the store's stamp against a fixed
//! cutoff gives every plan of a bucket, at any time, the same L0 set, provided
//! every maintainer of the store derives the cutoff from the same seal margin.

use std::cell::Cell;
use std::collections::HashMap;
use std::future::Future;
use std::sync::{LazyLock, Mutex, MutexGuard, PoisonError};

use ravel_object_store::ObjectStoreBackend;
use ravel_types::Signal;

use crate::bucket::Bucket;
use crate::config::{CompactorConfig, LATE_COMMIT_SETTLE_NS, LateCommitFence};
use crate::read::BucketListing;

#[derive(Default)]
struct Counts {
    late_commit_records: HashMap<Signal, u64>,
    store_clock_unobserved: HashMap<Signal, u64>,
    all_inputs_late_buckets: HashMap<Signal, u64>,
}

static COUNTS: LazyLock<Mutex<Counts>> = LazyLock::new(|| Mutex::new(Counts::default()));

fn counts() -> MutexGuard<'static, Counts> {
    COUNTS.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Late commit records of `signal` that a plan in this process left out since
/// it started (ADR-4561 R8), counted once per plan that left each one out.
pub fn late_commit_records_total(signal: Signal) -> u64 {
    counts()
        .late_commit_records
        .get(&signal)
        .copied()
        .unwrap_or(0)
}

/// Plans of `signal` buckets in this process that found no store-clock
/// observation and so planned on this process's clock alone (ADR-4561 R3).
pub fn store_clock_unobserved_total(signal: Signal) -> u64 {
    counts()
        .store_clock_unobserved
        .get(&signal)
        .copied()
        .unwrap_or(0)
}

/// Buckets of `signal` that a maintenance pass in this process found
/// [`crate::CompactionOutcome::AllInputsLate`] since it started (ADR-5060
/// decision 5.1), counted each time a pass plans one. The maintain memo
/// re-plans such an interior bucket only at its re-verify interval.
pub fn all_inputs_late_buckets_total(signal: Signal) -> u64 {
    counts()
        .all_inputs_late_buckets
        .get(&signal)
        .copied()
        .unwrap_or(0)
}

tokio::task_local! {
    static COMPACTION_PLAN_ALL_LATE: Cell<bool>;
}

/// Run `fut`, one bucket's maintenance, and also return whether its
/// compaction plan found every listed commit record late, read from the
/// listing the plan fenced. `false` when no compaction plan fenced a listing.
pub(crate) async fn observe_compaction_all_late<F: Future>(fut: F) -> (F::Output, bool) {
    let flag = Cell::new(false);
    COMPACTION_PLAN_ALL_LATE
        .scope(flag, async {
            let output = fut.await;
            (output, COMPACTION_PLAN_ALL_LATE.with(Cell::get))
        })
        .await
}

/// Count one bucket a scan pass planned and found
/// [`crate::CompactionOutcome::AllInputsLate`].
pub(crate) fn count_all_inputs_late(signal: Signal) {
    *counts().all_inputs_late_buckets.entry(signal).or_insert(0) += 1;
}

/// Whether a pass may LIST `bucket` to plan from it at `now_ns`, by its own
/// clock alone. With the fence off this is [`Bucket::is_sealed`].
pub(crate) fn may_list_to_plan(bucket: &Bucket, now_ns: i64, config: &CompactorConfig) -> bool {
    match config.late_commit_fence {
        LateCommitFence::Off => bucket.is_sealed(now_ns, config),
        LateCommitFence::Enforce => bucket.is_plannable(now_ns, None, config),
    }
}

/// The instant from which a pass may LIST `bucket` to plan from it, by its own
/// clock alone: [`may_list_to_plan`] holds for a `now_ns` at or after it and
/// for none before. With the fence off that is the seal instant, the end of
/// the ingest hour plus [`CompactorConfig::seal_margin_ns`]. Under
/// [`LateCommitFence::Enforce`] it is [`Bucket::late_commit_cutoff_ns`], the
/// seal instant truncated down to a whole second, plus
/// [`LATE_COMMIT_SETTLE_NS`]; a pass can still find the bucket not sealed
/// after it, while the store's clock is behind ([`fence_planning_listing`]).
pub fn plannable_from_ns(bucket: &Bucket, config: &CompactorConfig) -> i64 {
    match config.late_commit_fence {
        LateCommitFence::Off => bucket.end_ns().saturating_add(config.seal_margin_ns()),
        LateCommitFence::Enforce => bucket
            .late_commit_cutoff_ns(config)
            .saturating_add(LATE_COMMIT_SETTLE_NS),
    }
}

/// Whether the erasure completion gate may judge `bucket` at `now_ns`
/// ([`crate::bucket_erasure_completion`]). Under [`LateCommitFence::Enforce`]
/// this is the test a raw-L0 erasure rewrite plans under,
/// [`Bucket::is_plannable`] with the store's observed clock, so completion
/// never judges a bucket before the first rewrite of it could plan: an on-time
/// record stamped just before the cutoff may not be visible to a LIST until
/// then. With the fence off it is [`Bucket::is_sealed`].
pub fn may_judge_completion(
    store: &dyn ObjectStoreBackend,
    bucket: &Bucket,
    now_ns: i64,
    config: &CompactorConfig,
) -> bool {
    match config.late_commit_fence {
        LateCommitFence::Off => bucket.is_sealed(now_ns, config),
        LateCommitFence::Enforce => {
            bucket.is_plannable(now_ns, store.observed_store_time_ns(), config)
        }
    }
}

/// The `pass` name the compaction pass gives [`fence_planning_listing`].
pub(crate) const COMPACTION_PASS: &str = "compaction";

/// Apply the fence to `listing`, the LIST a pass will plan from, taken at
/// `now_ns` by the pass's clock. Returns `false` when the store's clock, read
/// now that the LIST has returned, is not yet past the cutoff plus the settle
/// allowance: the pass then reports the bucket not sealed (R3). Otherwise
/// classifies the listing (R2) and reports every late record left out of the
/// plan (R8). With the fence off the listing is left unclassified and this
/// returns `true`.
pub(crate) fn fence_planning_listing(
    store: &dyn ObjectStoreBackend,
    bucket: &Bucket,
    now_ns: i64,
    config: &CompactorConfig,
    listing: &mut BucketListing,
    pass: &'static str,
) -> bool {
    if config.late_commit_fence == LateCommitFence::Off {
        return true;
    }
    let observed = store.observed_store_time_ns();
    if observed.is_none() {
        *counts()
            .store_clock_unobserved
            .entry(bucket.signal)
            .or_insert(0) += 1;
    }
    if !bucket.is_plannable(now_ns, observed, config) {
        tracing::debug!(
            signal = ?bucket.signal,
            shard = bucket.shard,
            ingest_hour_bucket = bucket.ingest_hour_bucket,
            pass,
            observed_store_ns = observed,
            "store clock not yet past the bucket's late-commit cutoff; not planning (ADR-4561)"
        );
        return false;
    }
    let cutoff_ns = bucket.late_commit_cutoff_ns(config);
    listing.classify_late(cutoff_ns);
    // Only the compaction pass plans against min_compaction_inputs, so only its
    // all-late warn is gated on it.
    let all_late_warn_minimum = if pass == COMPACTION_PASS {
        let all_late = all_late(listing);
        // Outside an observing scope there is no one to tell.
        let _ = COMPACTION_PLAN_ALL_LATE.try_with(|flag| flag.set(all_late));
        Some(config.min_compaction_inputs)
    } else {
        None
    };
    report_left_out(bucket, listing, all_late_warn_minimum, pass);
    true
}

/// Classify `relisted`, a re-list of a bucket planned from `planned`, under
/// the cutoff `planned` was classified under, so the pre-publish comparison
/// sees the same split (ADR-4561 R5).
pub(crate) fn classify_like(planned: &BucketListing, relisted: &mut BucketListing) {
    if let Some(cutoff_ns) = planned.late_commit_cutoff_ns {
        relisted.classify_late(cutoff_ns);
    }
}

fn all_late(listing: &BucketListing) -> bool {
    !listing.late_commit_keys.is_empty()
        && listing.late_commit_keys.len() == listing.commit_keys.len()
}

fn report_left_out(
    bucket: &Bucket,
    listing: &BucketListing,
    all_late_warn_minimum: Option<usize>,
    pass: &'static str,
) {
    let late = &listing.late_commit_keys;
    ravel_invariant::inv_sometimes!(
        !late.is_empty(),
        "maintain: a plan left a late commit record out",
        std::collections::BTreeMap::from([
            ("pass", pass.to_string()),
            ("late_commit_records", late.len().to_string()),
        ])
    );
    if late.is_empty() {
        return;
    }
    *counts()
        .late_commit_records
        .entry(bucket.signal)
        .or_insert(0) += late.len() as u64;
    for key in late {
        tracing::debug!(
            signal = ?bucket.signal,
            shard = bucket.shard,
            ingest_hour_bucket = bucket.ingest_hour_bucket,
            pass,
            commit_key = key.as_str(),
            cutoff_ns = listing.late_commit_cutoff_ns,
            "commit record stamped at or after its bucket's late-commit cutoff; left out of \
             this plan and still served (ADR-4561)"
        );
    }
    let listed = listing.commit_keys.len();
    if all_late(listing) {
        // Too few to compact on time either: the bucket is below the minimum,
        // not stranded by the fence, and the debug lines above cover it.
        if all_late_warn_minimum.is_some_and(|minimum| late.len() < minimum) {
            return;
        }
        tracing::warn!(
            tenant_hash = %bucket.tenant_hash.to_hex(),
            signal = ?bucket.signal,
            shard = bucket.shard,
            ingest_hour_bucket = bucket.ingest_hour_bucket,
            pass,
            late_commit_records = late.len(),
            cutoff_ns = listing.late_commit_cutoff_ns,
            "every commit record of the bucket is stamped at or after its late-commit cutoff; \
             the bucket does not compact while the fence is on, and its records are still \
             served (ADR-4561, ADR-5060 decision 5.1)"
        );
    } else {
        tracing::warn!(
            tenant_hash = %bucket.tenant_hash.to_hex(),
            signal = ?bucket.signal,
            shard = bucket.shard,
            ingest_hour_bucket = bucket.ingest_hour_bucket,
            pass,
            late_commit_records = late.len(),
            commit_records = listed,
            cutoff_ns = listing.late_commit_cutoff_ns,
            "commit records stamped at or after their bucket's late-commit cutoff; left out \
             of this plan and still served (ADR-4561)"
        );
    }
}

/// The publish-side check (ADR-4561, test 10): a record built from `planned`
/// names none of its late commit records. `inputs` are the commit keys the
/// record names.
pub(crate) fn assert_names_no_late_record(
    planned: &BucketListing,
    inputs: &[&str],
    record: &'static str,
) {
    // Without the invariant features the assertion below compiles to nothing.
    let _ = (planned, inputs, record);
    ravel_invariant::inv_always!(
        first_late(planned, inputs).is_none(),
        "maintain: a published record names no late commit record",
        std::collections::BTreeMap::from([
            ("record", record.to_string()),
            (
                "late_commit_key",
                first_late(planned, inputs).unwrap_or_default().to_string()
            ),
        ])
    );
}

// Called only from inside the invariant macros, which may compile to nothing.
#[allow(dead_code)]
fn first_late<'a>(planned: &BucketListing, inputs: &[&'a str]) -> Option<&'a str> {
    inputs.iter().copied().find(|key| {
        planned
            .late_commit_keys
            .binary_search_by(|late| late.as_str().cmp(key))
            .is_ok()
    })
}

#[cfg(test)]
mod tests {
    use ravel_types::TenantId;

    use super::*;

    const NS_PER_HOUR: i64 = 3_600_000_000_000;
    const HOUR: u32 = 495_000;

    /// `plannable_from_ns` is the boundary of `may_list_to_plan` under both
    /// fence modes, at the exact figure each rule gives: one nanosecond before
    /// it a pass may not plan the bucket, and at it the pass may. The skew
    /// allowance carries a quarter second, so the enforced cutoff's
    /// truncation to a whole second shows.
    #[test]
    fn plannable_from_is_the_first_instant_a_pass_may_plan() {
        let bucket = Bucket::new(TenantId::new("backlog").hash(), Signal::Logs, 3, HOUR);
        let hour_end_ns = (i64::from(HOUR) + 1) * NS_PER_HOUR;
        for (fence, past_hour_end_ns) in [
            // 300 s flush lifetime + 30.25 s skew.
            (LateCommitFence::Off, 330_250_000_000),
            // The same sum truncated to 330 s, plus the 60 s settle.
            (LateCommitFence::Enforce, 390_000_000_000),
        ] {
            let config = CompactorConfig {
                max_flush_lifetime_ns: 300_000_000_000,
                clock_skew_allowance_ns: 30_250_000_000,
                late_commit_fence: fence,
                ..CompactorConfig::default()
            };
            let from = plannable_from_ns(&bucket, &config);
            assert_eq!(from, hour_end_ns + past_hour_end_ns, "{fence:?}");
            assert!(!may_list_to_plan(&bucket, from - 1, &config), "{fence:?}");
            assert!(may_list_to_plan(&bucket, from, &config), "{fence:?}");
        }
    }
}
