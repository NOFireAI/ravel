//! `ravel-cli catalog fold --refold-from-hour/--refold-to-hour` (issue
//! #1920): the fold re-lists the named ingest hours even outside its
//! reconcile window, reports `refold_hours_asked`, `refold_hours_relisted`
//! and `refold_hours_left`, and fails with `RefoldHoursLeft` (exit 3) when it
//! re-listed fewer hours than asked.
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

    /// `(asked, relisted, left)`.
    fn figures(&self) -> (u64, u64, u64) {
        let figures = match self {
            Outcome::Ok { figures, .. } => figures.expect("the range was given"),
            Outcome::Left { figures, .. } => *figures,
        };
        (figures.asked, figures.relisted, figures.left)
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

/// Reads the three figures off the printed JSON on success (the real surface),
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
                figure("refold_hours_left"),
            ) {
                (Some(asked), Some(relisted), Some(left)) => Some(RefoldFigures {
                    asked,
                    relisted,
                    left,
                }),
                (None, None, None) => None,
                other => panic!("the three keys appear together or not at all: {other:?}"),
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
/// next fold at `now_sealing(201)` advances to 201, and hour 5 sits about 195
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
    assert_eq!(out.figures(), (1, 1, 0));
    assert_eq!(report.refold_hours_reconciled, 1);
}

#[tokio::test]
async fn a_fold_that_does_not_advance_relists_none_and_fails() {
    let tenant = "cli-refold-no-advance";
    let store = store_folded_through_200_with_201_pending(tenant).await;
    fold(&store, tenant, refold(5, 5), now_sealing(201))
        .await
        .expect_ok();

    let out = fold(&store, tenant, refold(5, 5), now_sealing(201)).await;
    let message = out.expect_left().to_string();
    let report = out.report();
    assert!(report.no_op, "{report:?}");
    assert_eq!(out.figures(), (1, 0, 1));
    assert_eq!(report.refold_hours_reconciled, 0);
    assert!(
        message.contains("did not advance the watermark, so it re-listed no requested hour"),
        "{message}"
    );
    assert!(
        message.contains("The next fold that advances the watermark (about one an hour)"),
        "{message}"
    );
    assert!(
        message.contains("The fold itself succeeded and its HEAD is published"),
        "{message}"
    );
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
    assert!(
        message.contains("refold_hours_asked 1, refold_hours_relisted 0, refold_hours_left 1"),
        "{message}"
    );
}

#[tokio::test]
async fn an_unnamed_hour_is_left_and_window_hours_count_as_relisted() {
    let tenant = "cli-refold-window-unnamed";
    let store = store_folded_through_200_with_201_pending(tenant).await;

    // Only hour 5 of 4..=6 has a snapshot entry.
    let out = fold(&store, tenant, refold(4, 6), now_sealing(201)).await;
    let message = out.expect_left().to_string();
    assert_eq!(out.figures(), (3, 1, 2));
    assert_eq!(out.report().refold_hours_reconciled, 1);
    assert!(message.contains("no snapshot entry names it"), "{message}");

    // 199 and 200 sit inside the window (lo = 201 - 26 = 175): the fold lists
    // them anyway, so the targeted pass re-lists neither.
    publish_segment(&store, tenant, 4, 202).await;
    let out = fold(&store, tenant, refold(199, 200), now_sealing(202)).await;
    out.expect_ok();
    assert_eq!(out.report().previous_watermark_hour, Some(201));
    assert_eq!(out.figures(), (2, 2, 0));
    assert_eq!(out.report().refold_hours_reconciled, 0);
}

#[tokio::test]
async fn a_request_past_the_per_fold_cap_leaves_the_rest() {
    let tenant = "cli-refold-cap";
    let store = Arc::new(MemoryStore::new());
    for hour in 1..=170u32 {
        publish_segment(&store, tenant, u64::from(hour), hour).await;
    }
    publish_segment(&store, tenant, 1_000, 400).await;
    fold(&store, tenant, Opts::default(), now_sealing(400))
        .await
        .expect_ok();
    publish_segment(&store, tenant, 1_001, 401).await;

    let cap = ravel_catalog::DEFAULT_FRONTIER_RECONCILE_MAX_HOURS;
    assert_eq!(cap, 168);
    let out = fold(&store, tenant, refold(1, 170), now_sealing(401)).await;
    let message = out.expect_left().to_string();
    assert_eq!(out.figures(), (170, u64::from(cap), 170 - u64::from(cap)));
    assert_eq!(out.report().refold_hours_reconciled, cap as usize);
    assert!(
        message.contains(&format!("past the per-fold cap of {cap} hours")),
        "{message}"
    );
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
    assert_eq!(out.figures(), (1, 1, 0));
    assert_eq!(out.report().refold_hours_reconciled, 0);
}

/// The retention frontier pass lists hour 5 and the targeted pass skips it,
/// so the hour is re-listed but counted as left: the report does not say
/// which hours the frontier pass listed.
#[tokio::test]
async fn an_hour_the_frontier_pass_listed_counts_as_left() {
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
    let message = out.expect_left().to_string();
    assert_eq!(out.report().frontier_hours_reconciled, 1);
    assert_eq!(out.figures(), (1, 0, 1));
    assert_eq!(out.report().refold_hours_reconciled, 0);
    assert!(
        message.contains("the retention frontier pass listed it"),
        "{message}"
    );
}

/// A `--writers-stopped` fold at 202:10 raises the watermark to 202 while the
/// margin seals only 199, so hours 200 through 202 are held open. A later fold
/// at the same clock does not advance; it re-lists the held hours and runs the
/// targeted pass for the requested hours outside them.
#[tokio::test]
async fn a_held_open_hour_counts_as_left_on_a_fold_that_does_not_advance() {
    let tenant = "cli-refold-held-open";
    let store = Arc::new(MemoryStore::new());
    publish_segment(&store, tenant, 1, OLD_HOUR).await;
    publish_segment(&store, tenant, 2, RECENT_HOUR).await;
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

    // Hour 200 is inside the held range: listed, but counted as left.
    let out = fold(&store, tenant, refold(200, 200), now).await;
    let message = out.expect_left().to_string();
    assert_eq!(out.report().previous_watermark_hour, Some(202));
    assert_eq!(out.report().watermark_hour, Some(202));
    assert_eq!(out.figures(), (1, 0, 1));
    assert_eq!(out.report().refold_hours_reconciled, 0);
    assert!(
        message.contains("did not advance the watermark, so it re-listed no requested hour"),
        "{message}"
    );

    // Hour 5 is outside it, so the targeted pass re-lists it.
    let out = fold(&store, tenant, refold(5, 5), now).await;
    out.expect_ok();
    assert_eq!(out.report().watermark_hour, Some(202));
    assert_eq!(out.figures(), (1, 1, 0));
    assert_eq!(out.report().refold_hours_reconciled, 1);

    // Both: 5 is re-listed, 200 is held and every other hour is unnamed.
    let out = fold(&store, tenant, refold(5, 200), now).await;
    let message = out.expect_left().to_string();
    assert_eq!(out.figures(), (196, 1, 195));
    assert_eq!(out.report().refold_hours_reconciled, 1);
    assert!(
        message.contains("outside the range an earlier --writers-stopped fold holds open"),
        "{message}"
    );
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
    let faults = |store: &FaultStore<MemoryStore>| -> u64 {
        [Op::Put, Op::Get, Op::Head, Op::List, Op::Delete]
            .into_iter()
            .map(|op| store.fault_count(op, FaultKind::Transient))
            .sum()
    };

    for (range, expected) in [
        (
            (6, 5),
            "--refold-from-hour 6 is later than --refold-to-hour 5",
        ),
        ((5, now_hour + 1), "is later than the current ingest hour"),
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
        assert!(err.to_string().contains(expected), "{range:?}: {err:#}");
        assert!(err.downcast_ref::<RefoldHoursLeft>().is_none());
        assert_eq!(faults(&store), 0, "{range:?}: refused before any store op");
    }

    // The same store with a valid range does reach it, so the zero above is a
    // real absence of reads.
    let err = run_fold(
        Arc::clone(&store) as Arc<dyn ObjectStoreBackend>,
        tenant,
        refold(5, now_hour),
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
fn the_binary_exits_3_when_an_hour_is_left() {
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
        "refold_hours_left: 1\n",
    ] {
        assert!(stdout.contains(line), "{line:?} missing:\n{stdout}");
    }
    assert!(
        stderr.contains("error: catalog fold of tenant acme signal metrics"),
        "{stderr}"
    );
    assert!(stderr.contains("it is not yet sealed"), "{stderr}");
}
