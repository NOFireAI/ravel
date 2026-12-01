//! `ravel-cli catalog fold --refold-from-hour/--refold-to-hour` (issue
//! #1920): the fold re-lists the named ingest hours even outside its
//! reconcile window, reports `refold_hours_asked`, `refold_hours_relisted`,
//! `refold_hours_not_named`, `refold_hours_unsealed` and
//! `refold_hours_not_advanced`, and fails with `RefoldHoursLeft` (exit 3) only
//! when an unsealed or not-advanced hour is left for a later run.
//!
//! Driven in-process through `catalog::fold_with_refold_hours`, the entry the
//! binary's fold arm calls, against a `MemoryStore` at a fixed injected `now`,
//! for the reason `tests/catalog_fold_max_flush_lifetime.rs` gives. One test
//! runs the binary for the exit code.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;

use bytes::Bytes;
use ravel_catalog::FoldReport;
use ravel_cli::catalog::{self, RefoldFigures, RefoldHours, RefoldHoursLeft};
use ravel_cli::maintain::SignalArg;
use ravel_cli::store::{StoreKind, StoreSelection};
use ravel_commit::keys;
use ravel_commit::publish::{self, RetryPolicy};
use ravel_commit::record::{self, NewCommitRecord};
use ravel_object_store::fault::{FaultKind, FaultPlan, FaultStore, Op, Rule, ScriptedFault};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_proto::commit::v1::RetentionTombstone;
use ravel_types::{Signal, TenantId};
use uuid::Uuid;

const NS_PER_HOUR: i64 = 3_600_000_000_000;
const NS_PER_MINUTE: i64 = 60_000_000_000;

const MEMORY: StoreSelection = StoreSelection::explicit(StoreKind::Memory);

const SHARD_COUNT: u32 = 1;
const OLD_HOUR: u32 = 5;
const RECENT_HOUR: u32 = 200;

/// The message a not-advanced hour adds, with its action.
const NOT_ADVANCED_ACTION: &str = "this fold did not advance the watermark, and the report \
     does not show those hours re-listed; run the same command again once its fold can \
     advance the watermark: normally within the hour, when the next hour seals, and after a \
     --writers-stopped fold, once the seal margin passes the watermark that fold raised.";

/// A clock reading that seals `hour` under the default seal margin
/// (max_flush_lifetime 1h + clock skew 5m + fold safety 15m = 80m past the
/// hour's end), with ten minutes to spare.
fn now_sealing(hour: u32) -> i64 {
    (i64::from(hour) + 1) * NS_PER_HOUR + 90 * NS_PER_MINUTE
}

async fn publish_segment(store: &MemoryStore, tenant: &str, seq: u64, hour: u32) {
    let created_ns = i64::from(hour) * NS_PER_HOUR + NS_PER_MINUTE;
    let payload = format!("seg-{seq}").into_bytes();
    let content_hash = *blake3::hash(&payload).as_bytes();
    let commit = record::build(NewCommitRecord {
        tenant_hash: TenantId::new(tenant).hash(),
        signal: Signal::Metrics,
        shard: 0,
        writer_id: Uuid::new_v4(),
        writer_epoch: 1,
        writer_seq: seq,
        object_size: payload.len() as u64,
        content_hash,
        sample_count: 1,
        series_count: 1,
        min_event_ts_ns: created_ns - 1_000,
        max_event_ts_ns: created_ns,
        min_ingest_ts_ns: created_ns - 1_000,
        max_ingest_ts_ns: created_ns,
        segment_format_version: 1,
        created_unix_ns: created_ns,
        ingest_hour_bucket: hour,
    })
    .expect("valid record");
    let data_key = keys::reconstruct_data_key(&commit).expect("data key");
    publish::put_data_object(store, &data_key, Bytes::from(payload))
        .await
        .expect("put data object");
    publish::publish(store, &commit, &RetryPolicy::default())
        .await
        .expect("publish");
}

async fn publish_tombstone(store: &MemoryStore, tenant: &str, hour: u32) {
    let tombstone = RetentionTombstone {
        format_version: 1,
        tenant_hash: TenantId::new(tenant).hash().0.to_vec(),
        signal: ravel_commit::signal::to_proto(Signal::Metrics) as i32,
        shard: 0,
        ingest_hour_bucket: hour,
        retired_at_ns: 0,
        retention_window_ns: 0,
        record_count_observed: 0,
    };
    let key = keys::retention_tombstone_key_for(&tombstone).expect("tombstone key");
    store
        .put(
            &key,
            record::encode_tombstone(&tombstone),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("put tombstone");
}

/// The options a test varies; everything else is the command's default.
#[derive(Default, Clone, Copy)]
struct Opts {
    refold: Option<(u32, u32)>,
    writers_stopped: bool,
    retention_default_ns: Option<i64>,
}

async fn run_fold(
    store: Arc<dyn ObjectStoreBackend>,
    tenant: &str,
    opts: Opts,
    now: i64,
) -> anyhow::Result<(FoldReport, String)> {
    catalog::fold_with_refold_hours(
        store,
        MEMORY,
        tenant,
        SHARD_COUNT,
        SignalArg::Metrics,
        None,
        opts.writers_stopped,
        false,
        ravel_catalog::DEFAULT_KEY_INDEX_BUILD_MAX_PAIRS,
        false,
        false,
        None,
        opts.retention_default_ns,
        opts.refold
            .map(|(from_hour, to_hour)| RefoldHours { from_hour, to_hour }),
        now,
        true,
    )
    .await
}

/// A fold that is expected to publish: either `Ok`, or `RefoldHoursLeft`.
enum Outcome {
    Ok {
        report: FoldReport,
        figures: Option<RefoldFigures>,
    },
    Left {
        report: FoldReport,
        figures: RefoldFigures,
        message: String,
        tenant: String,
        signal: Signal,
    },
}

impl Outcome {
    fn report(&self) -> &FoldReport {
        match self {
            Outcome::Ok { report, .. } | Outcome::Left { report, .. } => report,
        }
    }

    /// `(asked, relisted, not_named, unsealed, not_advanced)`, after
    /// asserting the last four sum to `asked`.
    fn figures(&self) -> (u64, u64, u64, u64, u64) {
        let f = match self {
            Outcome::Ok { figures, .. } => figures.expect("the range was given"),
            Outcome::Left { figures, .. } => *figures,
        };
        assert_eq!(
            f.relisted + f.not_named + f.unsealed + f.not_advanced,
            f.asked,
            "every requested hour has exactly one cause: {f:?}"
        );
        (f.asked, f.relisted, f.not_named, f.unsealed, f.not_advanced)
    }

    fn expect_ok(&self) {
        if let Outcome::Left { message, .. } = self {
            panic!("expected Ok, got RefoldHoursLeft: {message}");
        }
    }

    fn expect_left(&self) -> &str {
        match self {
            Outcome::Left { message, .. } => message,
            Outcome::Ok { report, .. } => panic!("expected RefoldHoursLeft, got Ok: {report:?}"),
        }
    }
}

/// Reads the five figures off the printed JSON on success (the real surface),
/// and off the downcast `RefoldHoursLeft` on the error path.
async fn fold(store: &Arc<MemoryStore>, tenant: &str, opts: Opts, now: i64) -> Outcome {
    match run_fold(
        Arc::clone(store) as Arc<dyn ObjectStoreBackend>,
        tenant,
        opts,
        now,
    )
    .await
    {
        Ok((report, printed)) => {
            let value: serde_json::Value =
                serde_json::from_str(&printed).expect("--json prints one document");
            let figure = |key: &str| value.get(key).map(|v| v.as_u64().expect("a count"));
            let figures = match (
                figure("refold_hours_asked"),
                figure("refold_hours_relisted"),
                figure("refold_hours_not_named"),
                figure("refold_hours_unsealed"),
                figure("refold_hours_not_advanced"),
            ) {
                (
                    Some(asked),
                    Some(relisted),
                    Some(not_named),
                    Some(unsealed),
                    Some(not_advanced),
                ) => Some(RefoldFigures {
                    asked,
                    relisted,
                    not_named,
                    unsealed,
                    not_advanced,
                }),
                (None, None, None, None, None) => None,
                other => panic!("the five keys appear together or not at all: {other:?}"),
            };
            Outcome::Ok { report, figures }
        }
        Err(err) => {
            let left = err
                .downcast_ref::<RefoldHoursLeft>()
                .unwrap_or_else(|| panic!("expected RefoldHoursLeft, got: {err:#}"));
            Outcome::Left {
                report: left.report.clone(),
                figures: left.figures,
                message: err.to_string(),
                tenant: left.tenant.clone(),
                signal: left.signal,
            }
        }
    }
}

fn refold(from: u32, to: u32) -> Opts {
    Opts {
        refold: Some((from, to)),
        ..Opts::default()
    }
}

/// Hours 5 and 200 folded at a watermark of 200, then a segment at 201: the
/// next fold at `now_sealing(201)` advances to 201, and hour 5 sits about 170
/// hours below its reconcile window (lo = 200 - 26 = 174).
async fn store_folded_through_200_with_201_pending(tenant: &str) -> Arc<MemoryStore> {
    let store = Arc::new(MemoryStore::new());
    publish_segment(&store, tenant, 1, OLD_HOUR).await;
    publish_segment(&store, tenant, 2, RECENT_HOUR).await;
    let first = fold(&store, tenant, Opts::default(), now_sealing(RECENT_HOUR)).await;
    first.expect_ok();
    assert_eq!(first.report().watermark_hour, Some(RECENT_HOUR));
    assert_eq!(first.report().entry_count, 2);
    publish_segment(&store, tenant, 3, RECENT_HOUR + 1).await;
    store
}

#[tokio::test]
async fn an_hour_outside_the_window_is_relisted() {
    let tenant = "cli-refold-out-of-window";
    let store = store_folded_through_200_with_201_pending(tenant).await;
    let out = fold(&store, tenant, refold(5, 5), now_sealing(201)).await;
    out.expect_ok();
    let report = out.report();
    assert_eq!(report.previous_watermark_hour, Some(200));
    assert_eq!(report.watermark_hour, Some(201));
    assert_eq!(out.figures(), (1, 1, 0, 0, 0));
    assert_eq!(report.refold_hours_reconciled, 1);
}

/// A second fold at the same clock does not advance the watermark and still
/// re-lists hour 5: the fold runs its targeted pass whenever the request
/// names hours. Hour 5 is clean, so the fold writes nothing. A requested
/// sealed hour no entry names is not advanced on such a fold, and the
/// command fails for it. A run once the next hour seals advances the
/// watermark and re-lists hour 5 again.
#[tokio::test]
async fn a_fold_that_does_not_advance_relists_the_hour_and_leaves_an_unnamed_one() {
    let tenant = "cli-refold-no-advance";
    let store = store_folded_through_200_with_201_pending(tenant).await;
    fold(&store, tenant, refold(5, 5), now_sealing(201))
        .await
        .expect_ok();

    let out = fold(&store, tenant, refold(5, 5), now_sealing(201)).await;
    out.expect_ok();
    let report = out.report();
    assert!(report.no_op, "hour 5 is clean: {report:?}");
    assert_eq!(report.previous_watermark_hour, Some(201));
    assert_eq!(report.watermark_hour, Some(201));
    assert_eq!(out.figures(), (1, 1, 0, 0, 0));
    assert_eq!(report.refold_hours_reconciled, 1);

    // No entry names hour 6. A fold that does not advance cannot tell it
    // from a held-open hour, so it is not advanced.
    let out = fold(&store, tenant, refold(5, 6), now_sealing(201)).await;
    let message = out.expect_left().to_string();
    let report = out.report();
    assert!(report.no_op, "{report:?}");
    assert_eq!(out.figures(), (2, 1, 0, 0, 1));
    assert_eq!(report.refold_hours_reconciled, 1);
    assert!(
        message.contains(&format!(
            "refold_hours_not_advanced 1: {NOT_ADVANCED_ACTION}"
        )),
        "{message}"
    );
    assert!(
        message.contains(
            "1 of the 2 requested hours are not re-listed yet (refold_hours_relisted 1). The \
             fold itself succeeded and its HEAD is published."
        ),
        "{message}"
    );
    for absent in ["refold_hours_unsealed", "refold_hours_not_named"] {
        assert!(!message.contains(absent), "{absent} is 0: {message}");
    }
    let Outcome::Left {
        tenant: t, signal, ..
    } = &out
    else {
        unreachable!("expect_left passed");
    };
    assert_eq!((t.as_str(), *signal), (tenant, Signal::Metrics));
    assert!(
        message.contains(&format!("tenant {tenant} signal metrics")),
        "{message}"
    );

    let out = fold(&store, tenant, refold(5, 5), now_sealing(202)).await;
    out.expect_ok();
    assert_eq!(out.report().previous_watermark_hour, Some(201));
    assert_eq!(out.report().watermark_hour, Some(202));
    assert_eq!(out.figures(), (1, 1, 0, 0, 0));
    assert_eq!(out.report().refold_hours_reconciled, 1);
}

#[tokio::test]
async fn an_unnamed_hour_needs_nothing_and_window_hours_count_as_relisted() {
    let tenant = "cli-refold-window-unnamed";
    let store = store_folded_through_200_with_201_pending(tenant).await;

    // Only hour 5 of 4..=6 has a snapshot entry.
    let out = fold(&store, tenant, refold(4, 6), now_sealing(201)).await;
    out.expect_ok();
    assert_eq!(out.figures(), (3, 1, 2, 0, 0));
    assert_eq!(out.report().refold_hours_reconciled, 1);
    assert_eq!(out.report().frontier_hours_reconciled, 0);

    // 199 and 200 sit inside the window (lo = 201 - 26 = 175): the fold lists
    // them anyway, 199 with no segment in it, so the targeted pass re-lists
    // neither.
    publish_segment(&store, tenant, 4, 202).await;
    let out = fold(&store, tenant, refold(199, 200), now_sealing(202)).await;
    out.expect_ok();
    assert_eq!(out.report().previous_watermark_hour, Some(201));
    assert_eq!(out.figures(), (2, 2, 0, 0, 0));
    assert_eq!(out.report().refold_hours_reconciled, 0);
}

/// 40..=202 on the fold that advances from 200 to 201 at 202:30: 40..=173
/// are below the window (lo = 200 - 26 = 174) and unnamed, 174..=201 are in
/// it, and 202 is the current hour. The unsealed hour fails the command; the
/// message names both causes.
#[tokio::test]
async fn an_unsealed_hour_fails_and_the_message_names_each_cause() {
    let tenant = "cli-refold-unsealed";
    let store = store_folded_through_200_with_201_pending(tenant).await;
    let out = fold(&store, tenant, refold(40, 202), now_sealing(201)).await;
    let message = out.expect_left().to_string();
    assert_eq!(out.report().watermark_hour, Some(201));
    assert_eq!(out.figures(), (163, 28, 134, 1, 0));
    assert_eq!(out.report().refold_hours_reconciled, 0);
    for expected in [
        "1 of the 163 requested hours are not re-listed yet (refold_hours_relisted 28).",
        " refold_hours_unsealed 1: those hours are above watermark_hour 201, so the seal \
         margin has not passed them; run the same command again once the seal margin passes \
         them.",
        " refold_hours_not_named 134: no snapshot entry names those hours, or the retention \
         frontier pass listed them; they need nothing.",
    ] {
        assert!(message.contains(expected), "{expected:?}:\n{message}");
    }
    assert!(!message.contains("refold_hours_not_advanced"), "{message}");
}

/// Exactly the cap re-lists every requested hour in one fold.
#[tokio::test]
async fn a_range_of_exactly_the_cap_is_relisted_in_one_fold() {
    let tenant = "cli-refold-cap";
    let cap = catalog::refold_hours_cap();
    let store = Arc::new(MemoryStore::new());
    for hour in 1..=cap {
        publish_segment(&store, tenant, u64::from(hour), hour).await;
    }
    publish_segment(&store, tenant, 1_000, 400).await;
    fold(&store, tenant, Opts::default(), now_sealing(400))
        .await
        .expect_ok();
    publish_segment(&store, tenant, 1_001, 401).await;

    let out = fold(&store, tenant, refold(1, cap), now_sealing(401)).await;
    out.expect_ok();
    let cap = u64::from(cap);
    assert_eq!(out.figures(), (cap, cap, 0, 0, 0));
    assert_eq!(out.report().refold_hours_reconciled as u64, cap);
}

#[tokio::test]
async fn a_first_fold_counts_every_sealed_requested_hour() {
    let tenant = "cli-refold-first-fold";
    let store = Arc::new(MemoryStore::new());
    publish_segment(&store, tenant, 1, OLD_HOUR).await;
    publish_segment(&store, tenant, 2, RECENT_HOUR).await;
    let out = fold(&store, tenant, refold(5, 5), now_sealing(RECENT_HOUR)).await;
    out.expect_ok();
    assert_eq!(out.report().previous_watermark_hour, None);
    assert_eq!(out.figures(), (1, 1, 0, 0, 0));
    assert_eq!(out.report().refold_hours_reconciled, 0);
}

/// The retention frontier pass lists hour 5 and the targeted pass skips it,
/// so the hour counts as not named: re-listed already, nothing to do.
#[tokio::test]
async fn an_hour_the_frontier_pass_listed_counts_as_not_named() {
    let tenant = "cli-refold-frontier";
    let store = Arc::new(MemoryStore::new());
    publish_segment(&store, tenant, 1, OLD_HOUR).await;
    publish_segment(&store, tenant, 2, RECENT_HOUR).await;
    fold(&store, tenant, Opts::default(), now_sealing(RECENT_HOUR))
        .await
        .expect_ok();
    publish_tombstone(&store, tenant, OLD_HOUR).await;

    let opts = Opts {
        refold: Some((5, 5)),
        retention_default_ns: Some(200 * NS_PER_HOUR),
        ..Opts::default()
    };
    let out = fold(&store, tenant, opts, now_sealing(RECENT_HOUR + 2)).await;
    out.expect_ok();
    assert_eq!(out.report().frontier_hours_reconciled, 1);
    assert_eq!(out.figures(), (1, 0, 1, 0, 0));
    assert_eq!(out.report().refold_hours_reconciled, 0);
}

/// A `--writers-stopped` fold at 202:10 raises the watermark to 202 while the
/// margin seals only 199, so hours 200 through 202 are held open. A later fold
/// at the same clock does not advance; it re-lists the held hours and runs the
/// targeted pass for the requested hours outside them. Once the margin seals
/// 202 no hour is held open, and a fold that does not advance runs the
/// targeted pass for every requested hour. Only a fold after the margin
/// passes 202 advances the watermark.
#[tokio::test]
async fn a_fold_that_holds_hours_open_counts_them_as_not_advanced() {
    let tenant = "cli-refold-held-open";
    let store = Arc::new(MemoryStore::new());
    publish_segment(&store, tenant, 1, OLD_HOUR).await;
    publish_segment(&store, tenant, 2, 190).await;
    publish_segment(&store, tenant, 3, RECENT_HOUR).await;
    let now = 202 * NS_PER_HOUR + 10 * NS_PER_MINUTE;
    let sealed = fold(
        &store,
        tenant,
        Opts {
            writers_stopped: true,
            ..Opts::default()
        },
        now,
    )
    .await;
    sealed.expect_ok();
    assert_eq!(sealed.report().watermark_hour, Some(202));

    // Hour 200 is inside the held range: listed, but the report cannot show it.
    let out = fold(&store, tenant, refold(200, 200), now).await;
    let message = out.expect_left().to_string();
    assert_eq!(out.report().previous_watermark_hour, Some(202));
    assert_eq!(out.report().watermark_hour, Some(202));
    assert_eq!(out.figures(), (1, 0, 0, 0, 1));
    assert_eq!(out.report().refold_hours_reconciled, 0);
    assert!(
        message.contains(&format!(
            "refold_hours_not_advanced 1: {NOT_ADVANCED_ACTION}"
        )),
        "{message}"
    );

    // Hour 5 is outside it, so the targeted pass re-lists it.
    let out = fold(&store, tenant, refold(5, 5), now).await;
    out.expect_ok();
    assert_eq!(out.report().watermark_hour, Some(202));
    assert_eq!(out.figures(), (1, 1, 0, 0, 0));
    assert_eq!(out.report().refold_hours_reconciled, 1);

    // Of 30..=197, only hour 190 is named, and it sits below the held floor
    // (200), so the targeted pass re-lists it; the rest are not advanced.
    let out = fold(&store, tenant, refold(30, 197), now).await;
    let message = out.expect_left().to_string();
    assert_eq!(out.figures(), (168, 1, 0, 0, 167));
    assert_eq!(out.report().refold_hours_reconciled, 1);
    assert!(
        message.contains("refold_hours_not_advanced 167: "),
        "{message}"
    );

    // An hour later the margin seals only 202, the raised watermark: still no
    // advance, but no hour is held open either, so the targeted pass
    // re-lists 200. The hour is clean and the fold writes nothing.
    let out = fold(&store, tenant, refold(200, 200), now_sealing(202)).await;
    out.expect_ok();
    assert!(out.report().no_op, "{:?}", out.report());
    assert_eq!(out.report().previous_watermark_hour, Some(202));
    assert_eq!(out.report().watermark_hour, Some(202));
    assert_eq!(out.figures(), (1, 1, 0, 0, 0));
    assert_eq!(out.report().refold_hours_reconciled, 1);

    // Once the margin passes 202 the fold advances and lists 200 in its window.
    let out = fold(&store, tenant, refold(200, 200), now_sealing(203)).await;
    out.expect_ok();
    assert_eq!(out.report().previous_watermark_hour, Some(202));
    assert_eq!(out.report().watermark_hour, Some(203));
    assert_eq!(out.figures(), (1, 1, 0, 0, 0));
}

#[tokio::test]
async fn a_bad_range_is_refused_before_any_store_read() {
    let mut plan = FaultPlan::empty();
    for op in [Op::Put, Op::Get, Op::Head, Op::List, Op::Delete] {
        plan = plan.with_rule(Rule::new(
            op,
            ScriptedFault::Transient("every operation fails".to_string()),
        ));
    }
    let store = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    let tenant = "cli-refold-refusals";
    let now = now_sealing(RECENT_HOUR);
    let now_hour = u32::try_from(now / NS_PER_HOUR).expect("fits");
    let cap = catalog::refold_hours_cap();
    let faults = |store: &FaultStore<MemoryStore>| -> u64 {
        [Op::Put, Op::Get, Op::Head, Op::List, Op::Delete]
            .into_iter()
            .map(|op| store.fault_count(op, FaultKind::Transient))
            .sum()
    };

    for (range, expected) in [
        (
            (6, 5),
            "--refold-from-hour 6 is later than --refold-to-hour 5".to_string(),
        ),
        (
            (now_hour, now_hour + 1),
            "is later than the current ingest hour".to_string(),
        ),
        (
            (1, cap + 1),
            format!(
                "names {} hours, more than the {cap} one fold re-lists; split the range into \
                 runs of at most {cap} hours",
                cap + 1
            ),
        ),
        (
            (1, cap + 2),
            format!(
                "names {} hours, more than the {cap} one fold re-lists",
                cap + 2
            ),
        ),
    ] {
        let err = run_fold(
            Arc::clone(&store) as Arc<dyn ObjectStoreBackend>,
            tenant,
            Opts {
                refold: Some(range),
                ..Opts::default()
            },
            now,
        )
        .await
        .expect_err("refused");
        assert_eq!(
            faults(&store),
            0,
            "{range:?}: refused before any store op: {err:#}"
        );
        assert!(err.to_string().contains(&expected), "{range:?}: {err:#}");
        assert!(err.downcast_ref::<RefoldHoursLeft>().is_none());
    }

    // The same store with a valid range does reach it, so the zero above is a
    // real absence of reads.
    let err = run_fold(
        Arc::clone(&store) as Arc<dyn ObjectStoreBackend>,
        tenant,
        refold(now_hour + 1 - cap, now_hour),
        now,
    )
    .await
    .expect_err("every op fails");
    assert!(err.downcast_ref::<RefoldHoursLeft>().is_none(), "{err:#}");
    assert!(faults(&store) > 0);
}

/// The binary exits 3 when an hour is left: the current hour is not sealed,
/// so a fold over an empty explicit memory store re-lists none of it. The
/// report is printed first.
#[test]
fn the_binary_exits_3_on_an_unsealed_hour() {
    let now_hour = ravel_cli::now_ns().expect("clock") / NS_PER_HOUR;
    let hour = now_hour.to_string();
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_ravel-cli"))
        .args([
            "--store",
            "memory",
            "--tenant-hash-unkeyed",
            "catalog",
            "fold",
            "--tenant",
            "acme",
            "--shards",
            "1",
            "--refold-from-hour",
            &hour,
            "--refold-to-hour",
            &hour,
        ])
        .output()
        .expect("run ravel-cli");
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(
        out.status.code(),
        Some(catalog::REFOLD_HOURS_LEFT_EXIT),
        "stdout:\n{stdout}\nstderr:\n{stderr}"
    );
    assert_eq!(catalog::REFOLD_HOURS_LEFT_EXIT, 3);
    for line in [
        "refold_hours_asked: 1\n",
        "refold_hours_relisted: 0\n",
        "refold_hours_not_named: 0\n",
        "refold_hours_unsealed: 1\n",
        "refold_hours_not_advanced: 0\n",
    ] {
        assert_eq!(
            stdout.matches(line).count(),
            1,
            "{line:?} exactly once:\n{stdout}"
        );
    }
    assert!(
        stderr.contains("error: catalog fold of tenant acme signal metrics"),
        "{stderr}"
    );
    assert!(
        stderr.contains("refold_hours_unsealed 1: those hours are above watermark_hour"),
        "{stderr}"
    );
    assert!(
        stderr.contains(
            "so the seal margin has not passed them; run the same command again once the seal \
             margin passes them."
        ),
        "{stderr}"
    );
}
