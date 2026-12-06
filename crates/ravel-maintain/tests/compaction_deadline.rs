//! Issue #4927: a compaction run checks `max_compaction_lifetime` after its
//! plan, between a two-level merge's levels and before each final part PUT,
//! not only at publish; and the RLOG admission rule defers a unit whose
//! predicted wall time beside the running units passes the limit, instead of
//! refusing it.
//!
//! Every deadline fixture arms a `FaultStore` rule that fails any final part
//! PUT (`/l1/` keys) for good, so a run that reached a PUT the check should
//! have stopped returns an error and the rule's counter is non-zero.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::sync::Arc;

use common::*;
use ravel_maintain::compact::{
    CompactionAdmission, CompactionDeadlineReason, CompactionDeferredReason, DeadlineClock,
    compaction_deadline_abandoned_total, compaction_deferred_total,
    render_compaction_pacing_metrics,
};
use ravel_maintain::config::DEFAULT_MAX_COMPACTION_LIFETIME_NS;
use ravel_maintain::scan::{
    DEFAULT_MEMO_REVERIFY_INTERVAL_NS, MaintainMemo, scan_and_maintain_with_memo,
};
use ravel_maintain::{
    Bucket, Clock, CompactionOutcome, CompactorConfig, FixedClock, MaintainReport, NoLeases,
    PublishOutcome, RequestLedger, RetentionConfig,
};
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_types::Signal;
use uuid::Uuid;

/// A store whose every final part PUT fails for good.
fn part_puts_fail() -> FaultStore<MemoryStore> {
    FaultStore::new(
        MemoryStore::new(),
        FaultPlan::empty().with_rule(
            Rule::new(
                Op::Put,
                ScriptedFault::Permanent("a part PUT the deadline should have stopped".into()),
            )
            .with_key_contains("/l1/")
            .with_occurrence(Occurrence::Always),
        ),
    )
}

/// A run clock that reads `start_ns` once, then past the lifetime: the first
/// read is the run's start, every later one (the check after the plan is the
/// next) is over the deadline.
struct PastAfterFirstRead {
    start_ns: i64,
    reads: std::sync::atomic::AtomicU64,
}

impl Clock for PastAfterFirstRead {
    fn now_ns(&self) -> i64 {
        if self
            .reads
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            == 0
        {
            self.start_ns
        } else {
            self.start_ns + DEFAULT_MAX_COMPACTION_LIFETIME_NS + 1
        }
    }
}

/// A deadline clock that jumps past the lifetime once `crossed` holds for
/// the run's ledger report.
struct JumpWhen {
    ledger: RequestLedger,
    crossed: fn(&ravel_maintain::request_ledger::RunRequestReport) -> bool,
}

impl Clock for JumpWhen {
    fn now_ns(&self) -> i64 {
        if (self.crossed)(&self.ledger.report()) {
            DEFAULT_MAX_COMPACTION_LIFETIME_NS + 1
        } else {
            0
        }
    }
}

async fn seed_sixty_rlog_inputs(store: &dyn ObjectStoreBackend) -> Bucket {
    for i in 0..60u32 {
        let records: Vec<_> = (0..40u32)
            .map(|s| log_record(s, i64::from(i) * 1_000 + i64::from(s), &format!("r{i}-{s}")))
            .collect();
        seed_rlog_input(
            store,
            Uuid::from_u128(u128::from(i) + 1),
            10,
            u64::from(i) + 1,
            &records,
        )
        .await;
    }
    logs_bucket()
}

/// A scratch directory for this file's test `name`, absent on return.
fn fresh_scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "ravel-maintain-deadline-{}-{name}",
        std::process::id()
    ));
    match std::fs::remove_dir_all(&dir) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => panic!("clear {}: {e}", dir.display()),
    }
    dir
}

fn two_level(ceiling: u64, run_target: u64, scratch: &std::path::Path) -> CompactorConfig {
    CompactorConfig {
        rlog_l1_part_memory_target_bytes: Some(4096),
        merge_resident_ceiling_bytes: Some(ceiling),
        rlog_run_memory_target_bytes: run_target,
        scratch_dir: Some(scratch.to_path_buf()),
        level1_workers: Some(4),
        geometry_floor_decoded_rows: 0,
        ..CompactorConfig::default()
    }
}

/// `P`, the per-input resident price of the sixty inputs, read off a
/// two-level run refused by constraint (a).
async fn sixty_inputs_per_input_bytes(scratch: &std::path::Path) -> u64 {
    let probe = MemoryStore::new();
    let b = seed_sixty_rlog_inputs(&probe).await;
    let config = CompactorConfig {
        level1_workers: Some(1),
        ..two_level(1 << 20, (1 << 20) - 1, scratch)
    };
    let refused = ravel_maintain::compact_bucket(
        &probe,
        &FixedClock::new(sealed_now_ns()),
        &config,
        &b,
    )
    .await
    .expect("a refusal is an outcome");
    match refused {
        CompactionOutcome::TwoLevelUnsupported {
            check:
                ravel_maintain::error::TwoLevelCheck::GroupSize {
                    per_input_bytes, ..
                },
            ..
        } => per_input_bytes,
        other => panic!("expected a group-size refusal, got {other:?}"),
    }
}

/// The one sample line of `family{reason="<reason>"}` in `text`, parsed.
fn scraped(text: &str, family: &str, reason: &str) -> u64 {
    let prefix = format!("{family}{{reason=\"{reason}\"}} ");
    let lines: Vec<&str> = text.lines().filter(|l| l.starts_with(&prefix)).collect();
    assert_eq!(lines.len(), 1, "exactly one {prefix} line in:\n{text}");
    lines[0][prefix.len()..].parse().expect("a counter value")
}

/// The run clock passes the lifetime right after the plan. The run stops
/// there: no part PUT is attempted (the failing rule never fires and the
/// ledger counts none), nothing is published, the reason is `plan`, and the
/// rendered metric family carries it with its HELP text.
///
/// Non-vacuity: with the check after the plan removed (only the publish
/// check left), the merge reaches its first part PUT, the rule fails it, and
/// the run returns that error instead of an abandoned outcome.
#[tokio::test]
async fn crossing_after_the_plan_puts_no_part() {
    let store = part_puts_fail();
    let b = seed_rlog_two_inputs(&store).await;
    let ledger = RequestLedger::new();
    let config = CompactorConfig {
        request_ledger: Some(ledger.clone()),
        ..CompactorConfig::default()
    };
    let clock = PastAfterFirstRead {
        start_ns: sealed_now_ns(),
        reads: Default::default(),
    };
    let before = compaction_deadline_abandoned_total(CompactionDeadlineReason::Plan);

    let outcome = ravel_maintain::compact_bucket(&store, &clock, &config, &b)
        .await
        .expect("an abandoned run is an outcome");

    assert_eq!(
        outcome,
        CompactionOutcome::Compacted {
            parts: 0,
            publish: PublishOutcome::Abandoned
        }
    );
    assert_eq!(store.fault_count(Op::Put, FaultKind::Permanent), 0);
    let report = ledger.report();
    assert_eq!(report.part_put.requests, 0, "{report:?}");
    assert_eq!(report.publish.requests, 0, "{report:?}");
    let after = compaction_deadline_abandoned_total(CompactionDeadlineReason::Plan);
    assert_eq!(after - before, 1);

    let text = render_compaction_pacing_metrics();
    assert!(text.contains("# HELP ravel_maintain_compaction_deadline_abandoned_total "));
    assert!(text.contains("# TYPE ravel_maintain_compaction_deadline_abandoned_total counter"));
    assert!(text.contains("# HELP ravel_maintain_compaction_deferred_total "));
    assert!(text.contains("# TYPE ravel_maintain_compaction_deferred_total counter"));
    let plan = scraped(
        &text,
        "ravel_maintain_compaction_deadline_abandoned_total",
        "plan",
    );
    assert!(plan >= after, "scraped {plan}, counted {after}");
    for reason in CompactionDeadlineReason::ALL {
        scraped(
            &text,
            "ravel_maintain_compaction_deadline_abandoned_total",
            reason.name(),
        );
    }
    for reason in CompactionDeferredReason::ALL {
        scraped(
            &text,
            "ravel_maintain_compaction_deferred_total",
            reason.name(),
        );
    }
}

/// A two-level merge whose deadline clock passes the lifetime once level 1
/// has written a run part. Level 1 finishes its groups and the run stops
/// before level 2: no level-2 pass, no final part PUT, no publish, reason
/// `between_levels`.
///
/// Non-vacuity: without the check between the levels, level 2 runs
/// (`level2_passes` > 0) and the run stops at its first part PUT with reason
/// `part_put`; with only the publish check, that PUT fails through the rule.
#[tokio::test]
async fn crossing_between_the_levels_runs_no_level2() {
    let dir = fresh_scratch("between-levels");
    let per_input = sixty_inputs_per_input_bytes(&dir).await;
    let store = part_puts_fail();
    let b = seed_sixty_rlog_inputs(&store).await;
    let ledger = RequestLedger::new();
    let config = CompactorConfig {
        request_ledger: Some(ledger.clone()),
        deadline_clock: Some(DeadlineClock(Arc::new(JumpWhen {
            ledger: ledger.clone(),
            crossed: |r| r.scratch_write_bytes > 0,
        }))),
        rlog_run_block_target_records: 40,
        level1_workers: None,
        ..two_level(8192 + 12 * per_input + per_input / 2, 8192, &dir)
    };
    let before = compaction_deadline_abandoned_total(CompactionDeadlineReason::BetweenLevels);

    let outcome =
        ravel_maintain::compact_bucket(&store, &FixedClock::new(sealed_now_ns()), &config, &b)
            .await
            .expect("an abandoned run is an outcome");

    assert_eq!(
        outcome,
        CompactionOutcome::Compacted {
            parts: 0,
            publish: PublishOutcome::Abandoned
        }
    );
    let report = ledger.report();
    assert!(report.scratch_write_bytes > 0, "level 1 ran: {report:?}");
    assert_eq!(report.level1_groups, 5, "{report:?}");
    assert_eq!(report.level2_passes, 0, "{report:?}");
    assert_eq!(report.part_put.requests, 0, "{report:?}");
    assert_eq!(report.publish.requests, 0, "{report:?}");
    assert_eq!(store.fault_count(Op::Put, FaultKind::Permanent), 0);
    assert_eq!(
        compaction_deadline_abandoned_total(CompactionDeadlineReason::BetweenLevels) - before,
        1
    );
}

/// A single-level merge of many small parts whose deadline clock passes the
/// lifetime once its first part PUT returned: the next part is not PUT, and
/// the reason is `part_put`. The failing-PUT rule is off here, since one
/// PUT is expected.
///
/// Non-vacuity: without the check before each part PUT, every part is PUT
/// and the run is abandoned only at publish, with reason `publish`.
#[tokio::test]
async fn crossing_before_a_part_put_stops_the_next_part() {
    let store = MemoryStore::new();
    let b = seed_sixty_rlog_inputs(&store).await;
    let ledger = RequestLedger::new();
    let config = CompactorConfig {
        request_ledger: Some(ledger.clone()),
        rlog_l1_part_memory_target_bytes: Some(4096),
        geometry_floor_decoded_rows: 0,
        deadline_clock: Some(DeadlineClock(Arc::new(JumpWhen {
            ledger: ledger.clone(),
            crossed: |r| r.part_put.requests > 0,
        }))),
        ..CompactorConfig::default()
    };
    let before = compaction_deadline_abandoned_total(CompactionDeadlineReason::PartPut);

    let outcome =
        ravel_maintain::compact_bucket(&store, &FixedClock::new(sealed_now_ns()), &config, &b)
            .await
            .expect("an abandoned run is an outcome");

    assert_eq!(
        outcome,
        CompactionOutcome::Compacted {
            parts: 0,
            publish: PublishOutcome::Abandoned
        }
    );
    let report = ledger.report();
    assert_eq!(report.part_put.requests, 1, "{report:?}");
    assert_eq!(report.publish.requests, 0, "{report:?}");
    assert_eq!(
        compaction_deadline_abandoned_total(CompactionDeadlineReason::PartPut) - before,
        1
    );
}

/// The four logs buckets of the admission fixtures: two inputs of ten
/// records each, so 20 rows apiece.
const ADMISSION_HOURS: [u32; 4] = [HOUR - 3, HOUR - 2, HOUR - 1, HOUR];

async fn seed_admission_buckets(store: &dyn ObjectStoreBackend) {
    for (h, hour) in ADMISSION_HOURS.into_iter().enumerate() {
        for i in 0..2u32 {
            let records: Vec<_> = (0..10u32)
                .map(|s| log_record(s, i64::from(i) * 1_000 + i64::from(s), &format!("r{i}-{s}")))
                .collect();
            let n = u64::try_from(h).unwrap() * 2 + u64::from(i) + 1;
            seed_rlog_input_at_hour(
                store,
                Uuid::from_u128(u128::from(n)),
                10,
                n,
                hour,
                &records,
                false,
                u32::from(ravel_logseg::footer::VERSION),
            )
            .await;
        }
    }
}

async fn tick(
    memo: &mut MaintainMemo,
    store: &dyn ObjectStoreBackend,
    config: &CompactorConfig,
) -> MaintainReport {
    scan_and_maintain_with_memo(
        memo,
        store,
        &FixedClock::new(sealed_now_ns()),
        config,
        &RetentionConfig::default(),
        &NoLeases,
        tenant_hash(),
        Signal::Logs,
        SHARD,
    )
    .await
    .expect("the tick succeeds")
}

/// Runs the admission fixture: unit A compacts the first hour and is held
/// at its first part PUT while one maintenance tick reaches all four hours,
/// then A is released and a second tick runs. Returns both tick reports.
async fn admission_fixture(admission: CompactionAdmission) -> (MaintainReport, MaintainReport) {
    let store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    seed_admission_buckets(&*store).await;
    let gate = store.hold(Op::Put, Some("/l1/".to_string()), Occurrence::Nth(1));
    let admission = Arc::new(admission);
    let config = CompactorConfig {
        compaction_admission: Some(Arc::clone(&admission)),
        ..CompactorConfig::default()
    };

    let unit_a = {
        let store = Arc::clone(&store);
        let config = config.clone();
        tokio::spawn(async move {
            let b = Bucket::new(tenant_hash(), Signal::Logs, SHARD, ADMISSION_HOURS[0]);
            ravel_maintain::compact_bucket(
                &*store,
                &FixedClock::new(sealed_now_ns()),
                &config,
                &b,
            )
            .await
        })
    };
    gate.wait_until_held(1).await;
    assert_eq!(admission.running_units(), 1, "unit A holds its admission");

    let mut memo = MaintainMemo::new(DEFAULT_MEMO_REVERIFY_INTERVAL_NS);
    let first = tick(&mut memo, &*store, &config).await;

    for id in gate.held() {
        gate.release(id);
    }
    let a = unit_a.await.expect("unit A joined").expect("unit A ran");
    assert!(
        matches!(a, CompactionOutcome::Compacted { .. } | CompactionOutcome::AlreadyCompacted),
        "{a:?}"
    );
    assert_eq!(admission.running_units(), 0, "every admission released");

    let second = tick(&mut memo, &*store, &config).await;
    for hour in ADMISSION_HOURS {
        let b = Bucket::new(tenant_hash(), Signal::Logs, SHARD, hour);
        let record = fetch_compaction_record(&*store, &b).await;
        assert_eq!(record.inputs.len(), 2, "hour {hour}");
        assert!(!record.parts.is_empty(), "hour {hour}");
    }
    (first, second)
}

/// Four units over 8 cores and four shares, with a limit of 700 us. Each unit
/// is 20 rows: alone on one share (2 cores) it is predicted at 20 * 64.1 us
/// / 2 = 641 us and starts; beside a second unit the running one is predicted
/// at 20 * 82 us / 2 = 820 us, over the limit. So while A runs, the tick
/// starts none of the other units: all four hours it reaches (A's own hour
/// included) are deferred under `running_over_limit` and count as not
/// sealed. Once A ends, the next tick starts and publishes the three left,
/// and A's hour is already compacted.
///
/// Non-vacuity: refusing instead of deferring (a refusal outcome on the
/// deferral line) makes the memo hold the three hours as refused, so the
/// second tick compacts none of them and their records are missing; starting
/// every unit makes the first tick compact three hours.
#[tokio::test]
async fn units_over_the_limit_are_deferred_and_run_later() {
    let before = compaction_deferred_total(CompactionDeferredReason::RunningOverLimit);
    let admission = CompactionAdmission::new(8, 4, 1_000_000, 700);
    assert_eq!(admission.limit_ns(), 700_000);

    let (first, second) = admission_fixture(admission).await;

    assert_eq!(first.compacted, 0, "{first:?}");
    assert_eq!(first.not_sealed, 4, "{first:?}");
    assert_eq!(
        compaction_deferred_total(CompactionDeferredReason::RunningOverLimit) - before,
        4
    );
    assert_eq!(second.compacted, 3, "{second:?}");
    assert_eq!(second.already_done, 1, "{second:?}");
    assert_eq!(second.not_sealed, 0, "{second:?}");
}

/// The same four units under the default limit (0.6 of the 1 h lifetime):
/// every unit fits beside A, so the first tick starts and publishes all four
/// hours while A is held, exactly as with no admission rule.
#[tokio::test]
async fn units_that_fit_all_start() {
    let admission = CompactionAdmission::new(
        8,
        4,
        DEFAULT_MAX_COMPACTION_LIFETIME_NS,
        ravel_maintain::compact::DEFAULT_ADMISSION_SAFETY_PERMILLE,
    );
    assert_eq!(admission.limit_ns(), 2_160_000_000_000);

    let (first, second) = admission_fixture(admission).await;

    assert_eq!(first.compacted, 4, "{first:?}");
    assert_eq!(first.not_sealed, 0, "{first:?}");
    assert_eq!(second.compacted, 0, "{second:?}");
    assert_eq!(second.already_done, 4, "{second:?}");
}
