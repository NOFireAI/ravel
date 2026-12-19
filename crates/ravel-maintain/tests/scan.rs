//! Sealed-bucket scan and advisory CAS cursor. Covers multi-hour
//! walking, cursor advancement, stopping at the first unsealed hour, and the
//! cursor's re-scan-avoidance on a second pass.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::*;
use ravel_commit::keys;
use ravel_fleet::claim::ClaimConfig;
use ravel_logseg::LogSegError;
use ravel_maintain::claim_guard::{Acquire, ClaimGuard, ClaimSleeper};
use ravel_maintain::config::DEFAULT_MAX_INGEST_LAG_NS;
use ravel_maintain::scan::{
    DEFAULT_MEMO_REVERIFY_INTERVAL_NS, DEFAULT_MEMO_SNAPSHOT_STALENESS_NS, MaintainMemo,
    ScanReport, TerminalState, Zone, classify_zone, scan_and_maintain_with_memo,
};
use ravel_maintain::worker_set::MaintainRecordKeys;
use ravel_maintain::{
    Bucket, ClaimParticipant, Clock, CompactionOutcome, CompactionRefusedReason, CompactorConfig,
    Coordination, FixedClock, MaintainError, MemoSnapshotLimits, NoLeases, PublishOutcome,
    RetentionConfig, RetentionPolicy, VerifiedSnapshot, buckets_held_out_of_window_total,
    compact_bucket, compaction_refused_total, scan_and_compact,
};
use ravel_object_store::instrument::{InstrumentedStore, StoreMetricsSnapshot};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend};
use ravel_rspan::SpanSegError;
use ravel_segment::SegmentError;
use ravel_types::Signal;
use uuid::Uuid;

/// `memo`'s snapshot at `snapshot_unix_ns`, MAC'd and verified as one
/// process's under one test key, as a successor's reseed read returns it.
fn verified_snapshot(memo: &MaintainMemo, snapshot_unix_ns: i64) -> VerifiedSnapshot {
    let keys = MaintainRecordKeys::from_file_keys(&[[0x4D; 32]]).expect("one key");
    let process_id = Uuid::from_u128(0x5eed);
    VerifiedSnapshot::verify(
        process_id,
        memo.encode_snapshot(snapshot_unix_ns, &process_id, &keys),
        &keys,
    )
    .expect("an honest snapshot verifies")
}

fn two_at(hour: u32, base: u128) -> Vec<InputSpec> {
    vec![
        InputSpec::new_at(
            hour,
            Uuid::from_u128(base),
            1,
            1,
            vec![raw_series("m", &[("k", "a")], &[(1_000, 1.0)])],
        ),
        InputSpec::new_at(
            hour,
            Uuid::from_u128(base + 1),
            1,
            2,
            vec![raw_series("m", &[("k", "a")], &[(2_000, 2.0)])],
        ),
    ]
}

#[tokio::test]
async fn scan_compacts_all_sealed_hours_and_advances_cursor() {
    let store = MemoryStore::new();
    for s in two_at(HOUR, 10).into_iter().chain(two_at(HOUR + 1, 20)) {
        seed_input(&store, &s).await;
    }
    let clock = FixedClock::new((i64::from(HOUR + 1) + 1) * NS_PER_HOUR + 2 * NS_PER_HOUR);

    let report = scan_and_compact(
        &store,
        &clock,
        &CompactorConfig::default(),
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("scan");
    assert_eq!(report.compacted, 2);
    assert_eq!(report.cursor_advanced_to, Some(HOUR + 1));

    // Both buckets now carry a compaction record.
    let record_a = fetch_compaction_record(&store, &bucket_at(HOUR)).await;
    let record_b = fetch_compaction_record(&store, &bucket_at(HOUR + 1)).await;
    assert_eq!(record_a.inputs.len(), 2);
    assert_eq!(record_b.inputs.len(), 2);

    // The advisory cursor object exists.
    let cursor_key = keys::maint_cursor_key(&tenant_hash(), Signal::Metrics, SHARD).unwrap();
    assert!(store.get(&cursor_key, GetRange::Full).await.is_ok());

    // Second pass: cursor skips both done hours; nothing new compacted.
    let report2 = scan_and_compact(
        &store,
        &clock,
        &CompactorConfig::default(),
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("scan 2");
    assert_eq!(report2.compacted, 0);
    assert_eq!(report2.already_done, 0, "cursor skips already-done hours");
}

#[tokio::test]
async fn scan_stops_at_first_unsealed_hour() {
    let store = MemoryStore::new();
    // HOUR is sealed; a far-future hour is not.
    let future = HOUR + 5;
    for s in two_at(HOUR, 10).into_iter().chain(two_at(future, 20)) {
        seed_input(&store, &s).await;
    }
    // now seals HOUR but not `future`.
    let clock = FixedClock::new((i64::from(HOUR) + 1) * NS_PER_HOUR + 2 * NS_PER_HOUR);

    let report = scan_and_compact(
        &store,
        &clock,
        &CompactorConfig::default(),
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("scan");
    assert_eq!(report.compacted, 1);
    assert_eq!(report.not_sealed, 1);
    assert_eq!(report.cursor_advanced_to, Some(HOUR));
    // The unsealed future bucket is untouched.
    assert_eq!(
        ravel_maintain::compact_bucket(
            &store,
            &clock,
            &CompactorConfig::default(),
            &bucket_at(future)
        )
        .await
        .expect("check"),
        ravel_maintain::CompactionOutcome::NotSealed
    );
}

/// ADR-4233 decision 4, H9: a scan cursor under another build's tag is left in
/// place. Its body would decode as "done through HOUR + 1" under this build's
/// layout, yet the pass compacts both hours from the beginning and writes no
/// cursor over it.
#[tokio::test]
async fn unknown_scan_cursor_tag_is_left_in_place() {
    let store = MemoryStore::new();
    for s in two_at(HOUR, 10).into_iter().chain(two_at(HOUR + 1, 20)) {
        seed_input(&store, &s).await;
    }
    let cursor_key = keys::maint_cursor_key(&tenant_hash(), Signal::Metrics, SHARD).unwrap();
    let mut payload = vec![0x7F];
    payload.extend_from_slice(&(HOUR + 1).to_le_bytes());
    let foreign = bytes::Bytes::from(payload);
    store
        .put(
            &cursor_key,
            foreign.clone(),
            ravel_object_store::PutOptions::default(),
        )
        .await
        .expect("put foreign cursor");
    let clock = FixedClock::new((i64::from(HOUR + 1) + 1) * NS_PER_HOUR + 2 * NS_PER_HOUR);

    let report = scan_and_compact(
        &store,
        &clock,
        &CompactorConfig::default(),
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("scan");

    assert_eq!(report.compacted, 2, "the pass started from the beginning");
    assert_eq!(report.cursor_advanced_to, None, "no cursor was written");
    let stored = store
        .get(&cursor_key, GetRange::Full)
        .await
        .expect("cursor still present")
        .data;
    assert_eq!(stored, foreign, "the stored cursor is unchanged");
}

// --- Terminal-bucket memo -------------------------------------
//
// The maintain loop re-lists and re-reads every retained bucket on every tick.
// A per-worker `MaintainMemo` records buckets already known terminal so
// steady-state ticks skip re-listing them, with a periodic full re-verify that
// catches staleness by design. These tests count store calls through an
// `InstrumentedStore` to prove the reduction, prove a fresh (restarted) memo
// re-evaluates everything, and prove the re-verify interval re-lists a memoized
// bucket and catches a since-appeared retention expiry.

const DAY_NS: i64 = 24 * NS_PER_HOUR;

/// Two sealed, compactable L0 inputs for `hour`, their samples placed inside the
/// ingest hour so the bucket's `max_event_ts` is ~the hour start (so retention
/// math against a multi-day window is intuitive).
fn compactable_at(hour: u32, base: u128) -> Vec<InputSpec> {
    let t = i64::from(hour) * NS_PER_HOUR;
    vec![
        InputSpec::new_at(
            hour,
            Uuid::from_u128(base),
            1,
            1,
            vec![raw_series("m", &[("k", "a")], &[(t + 1_000_000, 1.0)])],
        ),
        InputSpec::new_at(
            hour,
            Uuid::from_u128(base + 1),
            1,
            2,
            vec![raw_series("m", &[("k", "a")], &[(t + 2_000_000, 2.0)])],
        ),
    ]
}

/// A retention config with one default window applied to every tenant.
fn retention_window(window_ns: i64) -> RetentionConfig {
    RetentionConfig::from_policy(
        RetentionPolicy {
            default: Some(window_ns),
            tenants: Vec::new(),
        },
        &CompactorConfig::default(),
        DEFAULT_MAX_INGEST_LAG_NS,
    )
    .expect("retention config within floor")
}

fn list_delta(before: &StoreMetricsSnapshot, after: &StoreMetricsSnapshot) -> u64 {
    after.list.calls - before.list.calls
}

fn list_delimited_delta(before: &StoreMetricsSnapshot, after: &StoreMetricsSnapshot) -> u64 {
    after.list_delimited.calls - before.list_delimited.calls
}

fn get_delta(before: &StoreMetricsSnapshot, after: &StoreMetricsSnapshot) -> u64 {
    after.get.calls - before.get.calls
}

async fn has_tombstone(store: &dyn ObjectStoreBackend, bucket: &Bucket) -> bool {
    let key = keys::retention_tombstone_key(
        &bucket.tenant_hash,
        bucket.signal,
        bucket.shard,
        bucket.ingest_hour_bucket,
    )
    .expect("tombstone key");
    store.head(&key).await.is_ok()
}

/// After the memo warms up, a steady-state tick over an all-terminal population
/// skips every bucket and issues strictly fewer LIST and GET calls than the cold
/// tick that populated the memo. The cold tick pays 2 LISTs + 3 GETs per bucket
/// (retention's and compaction's `list_bucket`, plus the two commit records and
/// one compaction record retention reads to evaluate expiry); the warm tick pays
/// only the single shard-level `list_delimited`.
#[tokio::test]
async fn warm_memo_skips_terminal_buckets_with_fewer_list_and_get_calls() {
    const N: u32 = 5;
    let store = InstrumentedStore::new(MemoryStore::new());
    for h in 0..N {
        for s in compactable_at(HOUR + h, 100 + u128::from(h) * 10) {
            seed_input(&store, &s).await;
        }
    }
    let now = (i64::from(HOUR + N) + 3) * NS_PER_HOUR;
    let clock = FixedClock::new(now);
    let config = CompactorConfig::default();
    // 30-day window: a few-hour-old bucket is retained (not expired), so every
    // cold tick's retention pass actually lists and GETs the bucket's records.
    let retention = retention_window(30 * DAY_NS);
    let mut memo = MaintainMemo::new(DEFAULT_MEMO_REVERIFY_INTERVAL_NS);

    // Tick 1: compacts all N buckets. A just-compacted bucket is not memoized
    // until it reaches the stable AlreadyCompacted state.
    let r1 = scan_and_maintain_with_memo(
        &mut memo,
        &store,
        &clock,
        &config,
        &retention,
        &NoLeases,
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("tick 1");
    assert_eq!(r1.compacted, N as usize);
    assert_eq!(r1.skipped_terminal, 0);
    assert_eq!(memo.len(), 0, "a just-compacted bucket is not yet memoized");

    // Tick 2 (cold): every bucket is now AlreadyCompacted + retained, so it is
    // terminal and gets memoized. This tick still does the full per-bucket work.
    let before_cold = store.metrics().snapshot();
    let r2 = scan_and_maintain_with_memo(
        &mut memo,
        &store,
        &clock,
        &config,
        &retention,
        &NoLeases,
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("tick 2");
    let after_cold = store.metrics().snapshot();
    assert_eq!(r2.already_done, N as usize);
    assert_eq!(r2.skipped_terminal, 0);
    assert_eq!(memo.len(), N as usize);
    for h in 0..N {
        assert_eq!(
            memo.terminal_state(tenant_hash(), Signal::Metrics, SHARD, HOUR + h),
            Some(TerminalState::Compacted),
        );
    }
    let cold_list = list_delta(&before_cold, &after_cold);
    let cold_get = get_delta(&before_cold, &after_cold);
    assert_eq!(list_delimited_delta(&before_cold, &after_cold), 1);
    assert_eq!(
        cold_list,
        2 * u64::from(N),
        "2 list_bucket LISTs per bucket"
    );
    assert_eq!(
        cold_get,
        3 * u64::from(N) + 1,
        "2 commit + 1 compaction GET per bucket, plus one config GET per pass"
    );

    // Tick 3 (warm): every bucket is skipped straight from the memo.
    let before_warm = store.metrics().snapshot();
    let r3 = scan_and_maintain_with_memo(
        &mut memo,
        &store,
        &clock,
        &config,
        &retention,
        &NoLeases,
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("tick 3");
    let after_warm = store.metrics().snapshot();
    assert_eq!(r3.skipped_terminal, N as usize);
    assert_eq!(r3.already_done, 0);
    // The warm steady-state tick issues only the single shard-level
    // list_delimited and the one per-pass config GET (durable retention
    // window, resolved once per pass for zone classification and the
    // retention decision): no per-bucket List, no per-bucket GET.
    assert_eq!(list_delimited_delta(&before_warm, &after_warm), 1);
    assert_eq!(
        list_delta(&before_warm, &after_warm),
        0,
        "no per-bucket LISTs"
    );
    assert_eq!(
        get_delta(&before_warm, &after_warm),
        1,
        "one config GET per pass, no per-bucket GETs"
    );
    assert!(0 < cold_list && 0 < cold_get, "cold tick did real work");
}

/// A worker restart drops the in-memory memo. The fresh memo's first tick must
/// skip nothing and redo the full per-bucket evaluation (identical to the
/// pre-memo behavior), even though a carried-over warm memo would have skipped
/// every bucket.
#[tokio::test]
async fn fresh_memo_after_restart_re_evaluates_and_skips_nothing() {
    const N: u32 = 3;
    let store = InstrumentedStore::new(MemoryStore::new());
    for h in 0..N {
        for s in compactable_at(HOUR + h, 200 + u128::from(h) * 10) {
            seed_input(&store, &s).await;
        }
    }
    let now = (i64::from(HOUR + N) + 3) * NS_PER_HOUR;
    let clock = FixedClock::new(now);
    let config = CompactorConfig::default();
    let retention = retention_window(30 * DAY_NS);

    // Warm a memo: compact, then reach the stable terminal state.
    let mut warm = MaintainMemo::new(DEFAULT_MEMO_REVERIFY_INTERVAL_NS);
    for _ in 0..2 {
        scan_and_maintain_with_memo(
            &mut warm,
            &store,
            &clock,
            &config,
            &retention,
            &NoLeases,
            tenant_hash(),
            Signal::Metrics,
            SHARD,
        )
        .await
        .expect("warm-up tick");
    }
    assert_eq!(warm.len(), N as usize);
    let r_warm = scan_and_maintain_with_memo(
        &mut warm,
        &store,
        &clock,
        &config,
        &retention,
        &NoLeases,
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("warm tick");
    assert_eq!(
        r_warm.skipped_terminal, N as usize,
        "the warm memo would skip every bucket"
    );

    // Restart: a fresh, cold memo. Its first tick skips nothing and redoes the
    // full per-bucket work (2 LISTs + 3 GETs per bucket), plus one config GET
    // for the whole pass: the tenant's retention window is resolved once per
    // pass (durable record over CLI, ADR-0078), not once per bucket.
    let mut fresh = MaintainMemo::new(DEFAULT_MEMO_REVERIFY_INTERVAL_NS);
    let before = store.metrics().snapshot();
    let r_fresh = scan_and_maintain_with_memo(
        &mut fresh,
        &store,
        &clock,
        &config,
        &retention,
        &NoLeases,
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("restart tick");
    let after = store.metrics().snapshot();
    assert_eq!(
        r_fresh.skipped_terminal, 0,
        "a cold memo skips nothing on the first tick"
    );
    assert_eq!(
        r_fresh.already_done, N as usize,
        "every bucket re-evaluated"
    );
    assert_eq!(list_delta(&before, &after), 2 * u64::from(N));
    // 3 GETs per bucket, plus one config GET resolving the retention window once
    // for the pass.
    assert_eq!(get_delta(&before, &after), 3 * u64::from(N) + 1);
    assert_eq!(fresh.len(), N as usize, "the fresh memo re-learned the set");
}

/// The periodic full re-verify re-lists a bucket the memo marked terminal. A
/// bucket memoized as compacted-and-not-expired is skipped while its entry is
/// fresh, but once the entry ages past the re-verify interval it is re-evaluated
/// against the store, catching a retention expiry that appeared in the meantime
/// (the memo could not have known) and tombstoning the bucket. This is what
/// keeps the memo from trusting a stale terminal verdict forever.
#[tokio::test]
async fn periodic_reverify_relists_terminal_bucket_and_catches_expiry() {
    let hour = HOUR;
    let store = InstrumentedStore::new(MemoryStore::new());
    for s in compactable_at(hour, 300) {
        seed_input(&store, &s).await;
    }
    let config = CompactorConfig::default();
    let window = 30 * DAY_NS;
    let retention = retention_window(window);
    let reverify = NS_PER_HOUR;
    let mut memo = MaintainMemo::new(reverify);

    let hour_start = i64::from(hour) * NS_PER_HOUR;
    // Sealed, bucket ~3h old, far from expiry under a 30-day window.
    let sealed = hour_start + 3 * NS_PER_HOUR;

    // Compact, then memoize the terminal (compacted, not-expired) bucket.
    scan_and_maintain_with_memo(
        &mut memo,
        &store,
        &FixedClock::new(sealed),
        &config,
        &retention,
        &NoLeases,
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("compact");
    let memoize_at = sealed + 1_000_000;
    scan_and_maintain_with_memo(
        &mut memo,
        &store,
        &FixedClock::new(memoize_at),
        &config,
        &retention,
        &NoLeases,
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("memoize");
    assert_eq!(
        memo.terminal_state(tenant_hash(), Signal::Metrics, SHARD, hour),
        Some(TerminalState::Compacted),
    );

    // Within the re-verify interval: the fresh entry is skipped, no per-bucket
    // LIST, no tombstone.
    let fresh_at = memoize_at + reverify / 2;
    let before_fresh = store.metrics().snapshot();
    let r_fresh = scan_and_maintain_with_memo(
        &mut memo,
        &store,
        &FixedClock::new(fresh_at),
        &config,
        &retention,
        &NoLeases,
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("fresh skip");
    let after_fresh = store.metrics().snapshot();
    assert_eq!(r_fresh.skipped_terminal, 1);
    assert_eq!(
        list_delta(&before_fresh, &after_fresh),
        0,
        "a fresh entry issues no per-bucket LIST"
    );
    assert!(
        !has_tombstone(&store, &bucket_at(hour)).await,
        "not tombstoned while skipped"
    );

    // Past both the re-verify interval and the retention window: the stale entry
    // forces a full re-evaluation that re-lists the bucket and catches its
    // now-elapsed expiry, tombstoning it.
    let reverify_at = hour_start + window + NS_PER_HOUR;
    let before_rev = store.metrics().snapshot();
    let r_rev = scan_and_maintain_with_memo(
        &mut memo,
        &store,
        &FixedClock::new(reverify_at),
        &config,
        &retention,
        &NoLeases,
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("reverify");
    let after_rev = store.metrics().snapshot();
    assert_eq!(
        r_rev.skipped_terminal, 0,
        "a stale entry forces a full re-evaluation"
    );
    assert_eq!(
        r_rev.retired, 1,
        "the re-verify catches the now-expired bucket"
    );
    assert!(
        list_delta(&before_rev, &after_rev) >= 1,
        "the terminal bucket was re-listed"
    );
    assert!(
        has_tombstone(&store, &bucket_at(hour)).await,
        "the re-verify tombstoned the expired bucket"
    );
    assert_eq!(
        memo.terminal_state(tenant_hash(), Signal::Metrics, SHARD, hour),
        None,
        "the no-longer-terminal bucket was forgotten"
    );
}

// --- Durable memo snapshot: warm start and handoff (ADR-0065 decision 3) ---
//
// A worker persists its terminal-bucket memo to a durable snapshot and, on
// startup or after ownership handoff, seeds a fresh in-memory memo from it. The
// seeded worker must then skip the buckets the snapshot marks terminal without
// re-listing or re-reading them -- the durable analogue of the in-memory warm
// tick above. These tests seed from *serialized-then-deserialized* snapshot
// bytes (not a carried-over in-memory memo), proving the durability path.

/// Warm the given memo over `n` sealed compactable buckets from `HOUR` and
/// return the reached-terminal memo (two ticks: compact, then stabilize to
/// AlreadyCompacted so the buckets are memoized terminal).
async fn warm_terminal_memo(
    store: &dyn ObjectStoreBackend,
    clock: &FixedClock,
    config: &CompactorConfig,
    retention: &RetentionConfig,
    n: u32,
) -> MaintainMemo {
    let mut memo = MaintainMemo::new(DEFAULT_MEMO_REVERIFY_INTERVAL_NS);
    for _ in 0..2 {
        scan_and_maintain_with_memo(
            &mut memo,
            store,
            clock,
            config,
            retention,
            &NoLeases,
            tenant_hash(),
            Signal::Metrics,
            SHARD,
        )
        .await
        .expect("warm-up tick");
    }
    assert_eq!(memo.len(), n as usize, "the warm memo learned every bucket");
    memo
}

/// The named acceptance test (ADR-0065 decision 3): a worker seeded from a fresh
/// durable memo snapshot skips re-scanning the buckets its memo already marks
/// terminal, issuing no per-bucket LIST and no GET -- only the single shard-level
/// `list_delimited`. This is the durable warm start: the seed comes from encoded
/// snapshot bytes, exactly as a restarted process reads them back from storage,
/// not from a memo kept alive in memory.
#[tokio::test]
async fn warm_start_skips_terminal_buckets_without_reads() {
    const N: u32 = 6;
    let store = InstrumentedStore::new(MemoryStore::new());
    for h in 0..N {
        for s in compactable_at(HOUR + h, 400 + u128::from(h) * 10) {
            seed_input(&store, &s).await;
        }
    }
    let now = (i64::from(HOUR + N) + 3) * NS_PER_HOUR;
    let clock = FixedClock::new(now);
    let config = CompactorConfig::default();
    let retention = retention_window(30 * DAY_NS);

    // A first worker warms its memo and persists a durable snapshot.
    let warm = warm_terminal_memo(&store, &clock, &config, &retention, N).await;
    let snapshot_bytes = verified_snapshot(&warm, now);

    // A second worker starts cold and warm-starts purely from the snapshot
    // bytes (the durability path: no in-memory memo carried over).
    let mut seeded = MaintainMemo::new(DEFAULT_MEMO_REVERIFY_INTERVAL_NS);
    let stats = seeded
        .seed_from_snapshot(
            &snapshot_bytes,
            MemoSnapshotLimits::DEFAULT,
            now,
            DEFAULT_MEMO_SNAPSHOT_STALENESS_NS,
            |_, _, _| true,
        )
        .expect("seed from durable snapshot");
    assert!(!stats.stale, "a fresh snapshot is trusted");
    assert_eq!(
        stats.seeded_buckets, N as usize,
        "every terminal bucket seeded"
    );
    assert_eq!(seeded.len(), N as usize);
    for h in 0..N {
        assert_eq!(
            seeded.terminal_state(tenant_hash(), Signal::Metrics, SHARD, HOUR + h),
            Some(TerminalState::Compacted),
            "the seeded memo carries the exact terminal verdict"
        );
    }

    // The seeded worker's first tick skips every bucket straight from the
    // seed: no redundant per-bucket LIST or GET, only the shard listing and
    // the one per-pass config GET (durable retention window).
    let before = store.metrics().snapshot();
    let report = scan_and_maintain_with_memo(
        &mut seeded,
        &store,
        &clock,
        &config,
        &retention,
        &NoLeases,
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("warm-started tick");
    let after = store.metrics().snapshot();

    assert_eq!(
        report.skipped_terminal, N as usize,
        "the warm-started worker skips every seeded terminal bucket"
    );
    assert_eq!(report.already_done, 0, "no per-bucket work redone");
    assert_eq!(
        list_delimited_delta(&before, &after),
        1,
        "only the single shard-level list_delimited"
    );
    assert_eq!(
        list_delta(&before, &after),
        0,
        "no per-bucket LISTs after a durable warm start"
    );
    assert_eq!(
        get_delta(&before, &after),
        1,
        "only the per-pass config GET after a durable warm start"
    );
}

/// A stale durable snapshot (older than the staleness bound) is ignored: the
/// seeded worker gets nothing and cold-starts, re-evaluating every bucket. This
/// is the durable analogue of the periodic re-verify: a snapshot too old to hold
/// any still-fresh entry is never trusted.
#[tokio::test]
async fn stale_memo_snapshot_is_ignored_and_forces_cold_start() {
    const N: u32 = 3;
    let store = InstrumentedStore::new(MemoryStore::new());
    for h in 0..N {
        for s in compactable_at(HOUR + h, 500 + u128::from(h) * 10) {
            seed_input(&store, &s).await;
        }
    }
    let warm_now = (i64::from(HOUR + N) + 3) * NS_PER_HOUR;
    let config = CompactorConfig::default();
    let retention = retention_window(30 * DAY_NS);
    let warm = warm_terminal_memo(&store, &FixedClock::new(warm_now), &config, &retention, N).await;
    let snapshot_bytes = verified_snapshot(&warm, warm_now);

    // Read the snapshot one nanosecond past the staleness bound: ignored.
    let read_now = warm_now + DEFAULT_MEMO_SNAPSHOT_STALENESS_NS + 1;
    let mut seeded = MaintainMemo::new(DEFAULT_MEMO_REVERIFY_INTERVAL_NS);
    let stats = seeded
        .seed_from_snapshot(
            &snapshot_bytes,
            MemoSnapshotLimits::DEFAULT,
            read_now,
            DEFAULT_MEMO_SNAPSHOT_STALENESS_NS,
            |_, _, _| true,
        )
        .expect("decode");
    assert!(stats.stale, "a snapshot past the bound is not trusted");
    assert!(seeded.is_empty(), "nothing seeded from a stale snapshot");

    // The cold worker's tick re-evaluates every bucket (does real per-bucket
    // work), skipping nothing.
    let before = store.metrics().snapshot();
    let report = scan_and_maintain_with_memo(
        &mut seeded,
        &store,
        &FixedClock::new(read_now),
        &config,
        &retention,
        &NoLeases,
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("cold tick");
    let after = store.metrics().snapshot();
    assert_eq!(report.skipped_terminal, 0, "a stale snapshot skips nothing");
    assert!(
        get_delta(&before, &after) > 0,
        "the cold worker did real per-bucket reads"
    );
}

/// Ownership handoff (ADR-0065 decision 3): a unit moves from worker A to worker
/// B. B seeds from A's durable snapshot -- filtered to the units B now owns --
/// and skips A's terminal buckets rather than cold-starting them. Modeled by
/// seeding B's fresh memo from A's snapshot bytes with an ownership predicate
/// that accepts the handed-over unit, then proving the skip.
#[tokio::test]
async fn ownership_handoff_seeds_successor_from_predecessor_snapshot() {
    const N: u32 = 4;
    let store = InstrumentedStore::new(MemoryStore::new());
    for h in 0..N {
        for s in compactable_at(HOUR + h, 600 + u128::from(h) * 10) {
            seed_input(&store, &s).await;
        }
    }
    let now = (i64::from(HOUR + N) + 3) * NS_PER_HOUR;
    let config = CompactorConfig::default();
    let retention = retention_window(30 * DAY_NS);

    // Worker A owned (tenant, Metrics, SHARD), warmed its memo, and left a
    // durable snapshot before dropping out of the live set.
    let warm_a = warm_terminal_memo(&store, &FixedClock::new(now), &config, &retention, N).await;
    let a_snapshot = verified_snapshot(&warm_a, now);

    // Worker B newly owns the unit after the handoff. It starts cold and seeds
    // from A's snapshot, keeping only units it now owns (here, the moved unit).
    let mut memo_b = MaintainMemo::new(DEFAULT_MEMO_REVERIFY_INTERVAL_NS);
    let stats = memo_b
        .seed_from_snapshot(
            &a_snapshot,
            MemoSnapshotLimits::DEFAULT,
            now,
            DEFAULT_MEMO_SNAPSHOT_STALENESS_NS,
            |_, signal, shard| signal == Signal::Metrics && shard == SHARD,
        )
        .expect("B seeds from A's snapshot");
    assert_eq!(stats.seeded_units, 1, "B seeds the one unit it took over");
    assert_eq!(stats.seeded_buckets, N as usize);

    // B's first tick over the handed-over unit skips every bucket from the
    // seed: the handoff did not go cold.
    let before = store.metrics().snapshot();
    let report = scan_and_maintain_with_memo(
        &mut memo_b,
        &store,
        &FixedClock::new(now),
        &config,
        &retention,
        &NoLeases,
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("B's first tick");
    let after = store.metrics().snapshot();
    assert_eq!(
        report.skipped_terminal, N as usize,
        "B skips A's terminal buckets after the handoff (not a cold rescan)"
    );
    assert_eq!(
        get_delta(&before, &after),
        1,
        "only the per-pass config GET on handoff warm start"
    );
    assert_eq!(
        list_delta(&before, &after),
        0,
        "no per-bucket LISTs on handoff warm start"
    );
}

// --- Zone-scheduled maintenance (ADR-0065 decision 3) ----------
//
// The unit scan splits a unit's ingest hours into head/tail (evaluated every
// tick, exactly as before this split existed) and interior (memo-gated,
// re-verified only on `CompactorConfig::interior_reverify_ns`, default 6h, or
// immediately on the hour's own zone transition into `Tail` at its computed
// retention expiry). These tests pin the differentiator from the flat,
// pre-split re-verify interval (`DEFAULT_MEMO_REVERIFY_INTERVAL_NS`, 1h): an
// interior bucket memoized terminal must survive well past that 1h bound
// without being re-listed, skipping only while the interior zone's own 6h
// cadence has not yet elapsed.

/// The named acceptance test (ADR-0065 decision 3): an interior
/// hour memoized terminal is NOT re-listed on a tick 3h later, even though
/// that is past the old flat 1h re-verify interval -- only the interior
/// zone's own 6h cadence governs it now. Proven by an exact LIST-count
/// assertion (`list_delta == 0`), not just the report's `skipped_terminal`
/// count.
#[tokio::test]
async fn interior_zone_scheduled_not_rescanned() {
    let store = InstrumentedStore::new(MemoryStore::new());
    for s in compactable_at(HOUR, 700) {
        seed_input(&store, &s).await;
    }
    let config = CompactorConfig::default();
    let retention = retention_window(30 * DAY_NS);
    let mut memo = MaintainMemo::new(config.interior_reverify_ns);

    let t1 = sealed_now_ns(); // hour_start + 3h: sealed, still Head.
    scan_and_maintain_with_memo(
        &mut memo,
        &store,
        &FixedClock::new(t1),
        &config,
        &retention,
        &NoLeases,
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("compact");
    let t2 = t1 + 1_000_000;
    scan_and_maintain_with_memo(
        &mut memo,
        &store,
        &FixedClock::new(t2),
        &config,
        &retention,
        &NoLeases,
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("memoize");
    assert_eq!(
        memo.terminal_state(tenant_hash(), Signal::Metrics, SHARD, HOUR),
        Some(TerminalState::Compacted),
    );

    // t3 is 3h past t2: past the old flat 1h re-verify interval, but well
    // inside the interior zone's 6h cadence. The hour has also left Head by
    // now (it's been ~6h since the hour started).
    let t3 = t2 + 3 * NS_PER_HOUR;
    assert_eq!(
        classify_zone(HOUR, t3, &config, retention.window_for(&tenant_hash())),
        Zone::Interior,
        "3h past sealing, 30 days from expiry: neither head nor tail"
    );
    let before = store.metrics().snapshot();
    let report = scan_and_maintain_with_memo(
        &mut memo,
        &store,
        &FixedClock::new(t3),
        &config,
        &retention,
        &NoLeases,
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("interior tick");
    let after = store.metrics().snapshot();
    assert_eq!(report.skipped_terminal, 1, "the interior hour is skipped");
    assert_eq!(
        list_delta(&before, &after),
        0,
        "an interior hour within its 6h cadence issues no per-bucket LIST"
    );
    assert!(
        report.head_tail_hours.is_empty(),
        "the hour is Interior, not Head or Tail"
    );
}

/// Interior -> Tail zone transition forces re-evaluation before the interior
/// cadence would have: even though the memoized entry is still well within
/// `interior_reverify_ns` of its last verification, the bucket's own
/// retention expiry moves it into the tail window, and tail hours bypass the
/// memo unconditionally (ADR-0065 decision 3). This is what catches an
/// expiry the interior cadence alone would have deferred.
#[tokio::test]
async fn interior_zone_expiry_transition_forces_reevaluation() {
    let store = InstrumentedStore::new(MemoryStore::new());
    for s in compactable_at(HOUR, 710) {
        seed_input(&store, &s).await;
    }
    let config = CompactorConfig::default();
    let window = 5 * NS_PER_HOUR; // above the default retention floor (~4h05m)
    let retention = retention_window(window);
    let mut memo = MaintainMemo::new(config.interior_reverify_ns);
    let hour_start = i64::from(HOUR) * NS_PER_HOUR;

    // now1: sealed, past Head (>~3h05m old), well before expiry (hour_start +
    // 5h).
    let now1 = hour_start + 4 * NS_PER_HOUR;
    scan_and_maintain_with_memo(
        &mut memo,
        &store,
        &FixedClock::new(now1),
        &config,
        &retention,
        &NoLeases,
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("compact");
    let now2 = now1 + 1_000_000;
    scan_and_maintain_with_memo(
        &mut memo,
        &store,
        &FixedClock::new(now2),
        &config,
        &retention,
        &NoLeases,
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("memoize");
    assert_eq!(
        classify_zone(HOUR, now2, &config, retention.window_for(&tenant_hash())),
        Zone::Interior,
    );
    assert_eq!(
        memo.terminal_state(tenant_hash(), Signal::Metrics, SHARD, HOUR),
        Some(TerminalState::Compacted),
    );

    // now3: ~2h after now2 -- well inside the 6h interior cadence, so a
    // cadence-only check would still call this entry fresh -- but past the
    // bucket's computed expiry (hour_start + window), so the zone is now
    // Tail.
    let now3 = hour_start + window + NS_PER_HOUR;
    assert!(
        now3 - now2 < config.interior_reverify_ns,
        "well inside the interior cadence"
    );
    assert_eq!(
        classify_zone(HOUR, now3, &config, retention.window_for(&tenant_hash())),
        Zone::Tail,
        "past the computed expiry, within the protection horizon"
    );
    let before = store.metrics().snapshot();
    let report = scan_and_maintain_with_memo(
        &mut memo,
        &store,
        &FixedClock::new(now3),
        &config,
        &retention,
        &NoLeases,
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("tail tick");
    let after = store.metrics().snapshot();
    assert_eq!(
        report.retired, 1,
        "the tail-zone re-evaluation catches the now-expired bucket"
    );
    assert!(
        list_delta(&before, &after) >= 1,
        "the tail zone bypasses the memo and re-lists the bucket"
    );
    assert_eq!(
        report.head_tail_hours,
        vec![HOUR],
        "the hour is classified Tail this tick"
    );
    assert_eq!(
        memo.terminal_state(tenant_hash(), Signal::Metrics, SHARD, HOUR),
        None,
        "a tombstoned-pending bucket is not memoized terminal"
    );
    assert!(has_tombstone(&store, &bucket_at(HOUR)).await);
}

/// `MaintainMemo::invalidate` (ADR-0065 decision 3) marks an
/// interior hour due for re-evaluation on the next tick regardless of the
/// interior cadence, and the invalidation survives a memo snapshot save/load
/// round trip: because it works by forgetting the entry (there is nothing to
/// encode), a snapshot taken after `invalidate()` carries no terminal verdict
/// for that hour, so a fresh memo seeded from it treats the hour as due, not
/// as freshly terminal. `invalidate()` has no production caller yet in this
/// crate: the erasure rewrite path is what wires the erasure-rewrite work orders to
/// call it.
#[tokio::test]
async fn invalidate_forces_reevaluation_and_survives_snapshot_round_trip() {
    let store = InstrumentedStore::new(MemoryStore::new());
    for s in compactable_at(HOUR, 720) {
        seed_input(&store, &s).await;
    }
    let config = CompactorConfig::default();
    let retention = retention_window(30 * DAY_NS);
    let mut memo = MaintainMemo::new(config.interior_reverify_ns);

    let t1 = sealed_now_ns();
    scan_and_maintain_with_memo(
        &mut memo,
        &store,
        &FixedClock::new(t1),
        &config,
        &retention,
        &NoLeases,
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("compact");
    let t2 = t1 + 1_000_000;
    scan_and_maintain_with_memo(
        &mut memo,
        &store,
        &FixedClock::new(t2),
        &config,
        &retention,
        &NoLeases,
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("memoize");
    let t3 = t2 + 3 * NS_PER_HOUR;
    assert_eq!(
        classify_zone(HOUR, t3, &config, retention.window_for(&tenant_hash())),
        Zone::Interior,
    );
    assert_eq!(
        memo.terminal_state(tenant_hash(), Signal::Metrics, SHARD, HOUR),
        Some(TerminalState::Compacted),
    );

    // Invalidate at t3, still well inside the 6h interior cadence -- a
    // cadence-only check would skip this hour.
    memo.invalidate(tenant_hash(), Signal::Metrics, SHARD, &[HOUR]);
    assert_eq!(
        memo.terminal_state(tenant_hash(), Signal::Metrics, SHARD, HOUR),
        None,
        "invalidate forgets the memoized verdict"
    );

    // The very next tick re-evaluates the hour: no skip, a real LIST.
    let before = store.metrics().snapshot();
    let report = scan_and_maintain_with_memo(
        &mut memo,
        &store,
        &FixedClock::new(t3),
        &config,
        &retention,
        &NoLeases,
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("post-invalidate tick");
    let after = store.metrics().snapshot();
    assert_eq!(
        report.skipped_terminal, 0,
        "the invalidated hour is not skipped"
    );
    assert!(
        list_delta(&before, &after) >= 1,
        "the invalidated hour is re-listed"
    );

    // Snapshot round trip: invalidate again on a freshly re-memoized entry,
    // then encode and seed a fresh memo from the snapshot bytes. The
    // invalidated hour must come back due, not freshly terminal.
    let t4 = t3 + 1_000_000;
    scan_and_maintain_with_memo(
        &mut memo,
        &store,
        &FixedClock::new(t4),
        &config,
        &retention,
        &NoLeases,
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("re-memoize");
    assert_eq!(
        memo.terminal_state(tenant_hash(), Signal::Metrics, SHARD, HOUR),
        Some(TerminalState::Compacted),
    );
    memo.invalidate(tenant_hash(), Signal::Metrics, SHARD, &[HOUR]);
    let snapshot_bytes = verified_snapshot(&memo, t4);
    let mut seeded = MaintainMemo::new(config.interior_reverify_ns);
    let stats = seeded
        .seed_from_snapshot(
            &snapshot_bytes,
            MemoSnapshotLimits::DEFAULT,
            t4,
            DEFAULT_MEMO_SNAPSHOT_STALENESS_NS,
            |_, _, _| true,
        )
        .expect("seed from post-invalidate snapshot");
    assert_eq!(
        stats.seeded_buckets, 0,
        "the invalidated hour carries no terminal verdict to seed"
    );
    assert_eq!(
        seeded.terminal_state(tenant_hash(), Signal::Metrics, SHARD, HOUR),
        None,
        "the invalidated hour stays due after a snapshot save/load round trip"
    );

    // The warm-started worker's first tick re-evaluates the hour rather than
    // skipping it straight from the seed.
    let before2 = store.metrics().snapshot();
    let report2 = scan_and_maintain_with_memo(
        &mut seeded,
        &store,
        &FixedClock::new(t4),
        &config,
        &retention,
        &NoLeases,
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("warm-started tick after invalidate");
    let after2 = store.metrics().snapshot();
    assert_eq!(report2.skipped_terminal, 0);
    assert!(list_delta(&before2, &after2) >= 1);
}

/// Serializes the tests that assert on the process-wide held-bucket counter,
/// so each one's before/after delta covers only its own scans.
static HELD_COUNTER_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// The segment format a held-bucket test seeds.
#[derive(Clone, Copy, Debug)]
enum Format {
    Rseg,
    Rlog,
    Rspan,
}

impl Format {
    fn signal(self) -> Signal {
        match self {
            Format::Rseg => Signal::Metrics,
            Format::Rlog => Signal::Logs,
            Format::Rspan => Signal::Spans,
        }
    }

    /// The version this build's writer emits with no policy, which it stamps
    /// on the commit record.
    fn current_version(self) -> u16 {
        match self {
            Format::Rseg => ravel_segment::SegmentVersion::CURRENT.number(),
            Format::Rlog => ravel_logseg::footer::WriteVersion::CURRENT.number(),
            Format::Rspan => ravel_rspan::footer::WriteVersion::CURRENT.number(),
        }
    }

    /// The version after this build's reader window, which a newer writer
    /// stamps on both the object's trailer and its commit record. One above
    /// [`Self::current_version`] without `format-drill`, two above with it.
    fn next_version(self) -> u16 {
        match self {
            Format::Rseg => ravel_segment::SUPPORTED_VERSIONS.newest() + 1,
            Format::Rlog => ravel_logseg::footer::SUPPORTED_VERSIONS.newest() + 1,
            Format::Rspan => ravel_rspan::footer::SUPPORTED_VERSIONS.newest() + 1,
        }
    }

    /// Whether `err` is this format's reader refusing trailer version `v`.
    fn is_version_refusal(self, err: &MaintainError, v: u16) -> bool {
        match (self, err) {
            (Format::Rseg, MaintainError::Segment(SegmentError::UnsupportedVersion(got)))
            | (Format::Rlog, MaintainError::LogSeg(LogSegError::UnsupportedVersion(got)))
            | (Format::Rspan, MaintainError::SpanSeg(SpanSegError::UnsupportedVersion(got))) => {
                *got == v
            }
            _ => false,
        }
    }
}

/// How [`seed_l0`] changes an input before storing it. Every variant but
/// `CorruptVersionByte` hashes the commit record over the bytes as stored
/// before any later damage, as a writer does.
#[derive(Clone, Copy)]
enum Alteration {
    /// Trailer version and commit record both stamped
    /// [`Format::next_version`]: an intact object a newer build wrote.
    OutOfWindow,
    /// Trailer version stamped [`Format::next_version`] under a commit record
    /// this build wrote, which carries the current version and the hash of the
    /// bytes as built: a flipped version byte in this build's own object.
    CorruptVersionByte,
    /// Trailer magic smashed after hashing, so only the decoder can tell the
    /// object is unreadable.
    CorruptMagic,
    /// [`Alteration::OutOfWindow`], with a byte at the front of the object
    /// flipped after hashing: a newer object that no longer matches its hash.
    OutOfWindowCorruptBody,
    /// Commit record stamped [`Format::next_version`] over an object this
    /// build reads.
    NewerRecordOnly,
}

/// One L0 object as its writer built it, with the figures its commit record
/// carries.
struct BuiltL0 {
    bytes: Vec<u8>,
    count: u64,
    series: u64,
    min_ts: i64,
    max_ts: i64,
}

fn build_l0(format: Format, hour: u32, writer_id: Uuid, seq: u64, created: i64) -> BuiltL0 {
    let ts = 1_000 + seq as i64;
    match format {
        Format::Rseg => {
            let series = [raw_series("m", &[("k", "a")], &[(ts, seq as f64)])];
            let written = build_v5_l0(&series, hour, (created, 1, seq));
            BuiltL0 {
                bytes: written.bytes.to_vec(),
                count: written.summary.sample_count,
                series: written.summary.series_count,
                min_ts: written.summary.min_event_ts_ns,
                max_ts: written.summary.max_event_ts_ns,
            }
        }
        Format::Rlog => {
            let mut writer = ravel_logseg::RlogWriter::new(
                ravel_logseg::RlogConfig::default(),
                ravel_logseg::writer::ObjectIdentity {
                    tenant_hash: tenant_hash().0,
                    shard: SHARD,
                    writer_id: writer_id.into_bytes(),
                    writer_epoch: 1,
                    writer_seq: seq,
                },
            );
            writer
                .push(log_record(0, ts, "body"))
                .expect("push log record");
            BuiltL0 {
                bytes: writer.finish().expect("finish rlog L0"),
                count: 1,
                series: 1,
                min_ts: ts,
                max_ts: ts,
            }
        }
        Format::Rspan => {
            let mut writer = ravel_rspan::RspanWriter::new(
                ravel_rspan::RspanConfig::default(),
                ravel_rspan::writer::ObjectIdentity {
                    tenant_hash: tenant_hash().0,
                    shard: SHARD,
                    writer_id: writer_id.into_bytes(),
                    writer_epoch: 1,
                    writer_seq: seq,
                },
            );
            writer.push(span_record(seq as u8, 0, ts, ts + 10));
            BuiltL0 {
                bytes: writer.finish().expect("finish rspan L0"),
                count: 1,
                series: 1,
                min_ts: ts,
                max_ts: ts + 10,
            }
        }
    }
}

/// Seed one L0 input of `format` at `hour` (data object and commit record),
/// with its bytes and record altered as `alteration` says.
async fn seed_l0(
    store: &dyn ObjectStoreBackend,
    format: Format,
    hour: u32,
    writer_n: u128,
    seq: u64,
    alteration: Option<Alteration>,
) {
    use ravel_commit::record::{self, NewCommitRecord};
    use ravel_object_store::PutOptions;

    let th = tenant_hash();
    let writer_id = Uuid::from_u128(writer_n);
    let created = i64::from(hour) * NS_PER_HOUR + (seq as i64) * 1_000_000;
    let built = build_l0(format, hour, writer_id, seq, created);
    let mut bytes = built.bytes.clone();
    // Every trailer is 16 bytes, its `version: u16` after footer_len and
    // footer_crc32c.
    let version_at = bytes.len() - 16 + 8;
    let stamp = |bytes: &mut Vec<u8>| {
        bytes[version_at..version_at + 2].copy_from_slice(&format.next_version().to_le_bytes());
    };
    let mut record_version = format.current_version();
    let mut damage_after_hash: Option<usize> = None;
    match alteration {
        None => {}
        Some(Alteration::OutOfWindow) => {
            stamp(&mut bytes);
            record_version = format.next_version();
        }
        Some(Alteration::CorruptVersionByte) => stamp(&mut bytes),
        Some(Alteration::CorruptMagic) => damage_after_hash = Some(bytes.len() - 1),
        Some(Alteration::OutOfWindowCorruptBody) => {
            stamp(&mut bytes);
            record_version = format.next_version();
            damage_after_hash = Some(0);
        }
        Some(Alteration::NewerRecordOnly) => record_version = format.next_version(),
    }
    let content_hash = match alteration {
        Some(Alteration::CorruptVersionByte) => *blake3::hash(&built.bytes).as_bytes(),
        _ => *blake3::hash(&bytes).as_bytes(),
    };
    if let Some(at) = damage_after_hash {
        bytes[at] ^= 0xFF;
    }
    let data_key = keys::data_key(
        &th,
        format.signal(),
        SHARD,
        writer_id,
        1,
        seq,
        &content_hash,
    )
    .expect("data key");
    let object_size = bytes.len() as u64;
    store
        .put(&data_key, bytes.into(), PutOptions::default())
        .await
        .expect("put data object");
    let rec = record::build(NewCommitRecord {
        tenant_hash: th,
        signal: format.signal(),
        shard: SHARD,
        writer_id,
        writer_epoch: 1,
        writer_seq: seq,
        object_size,
        content_hash,
        sample_count: built.count,
        series_count: built.series,
        min_event_ts_ns: built.min_ts,
        max_event_ts_ns: built.max_ts,
        min_ingest_ts_ns: created,
        max_ingest_ts_ns: created,
        segment_format_version: u32::from(record_version),
        created_unix_ns: created,
        ingest_hour_bucket: hour,
    })
    .expect("build commit record");
    let commit_key = keys::commit_key_for_record(&rec).expect("commit key");
    store
        .put(&commit_key, record::encode(&rec), PutOptions::default())
        .await
        .expect("put commit record");
}

/// Seed two intact L0 inputs of `format` at `hour`.
async fn seed_two(store: &dyn ObjectStoreBackend, format: Format, hour: u32, base: u128) {
    seed_l0(store, format, hour, base, 1, None).await;
    seed_l0(store, format, hour, base + 1, 2, None).await;
}

/// Seed two L0 inputs of `format` at `hour`, the second altered as
/// `alteration` says.
async fn seed_with_one_altered(
    store: &dyn ObjectStoreBackend,
    format: Format,
    hour: u32,
    base: u128,
    alteration: Alteration,
) {
    seed_l0(store, format, hour, base, 1, None).await;
    seed_l0(store, format, hour, base + 1, 2, Some(alteration)).await;
}

async fn compaction_record_count(
    store: &dyn ObjectStoreBackend,
    format: Format,
    hour: u32,
) -> usize {
    let bucket = Bucket::new(tenant_hash(), format.signal(), SHARD, hour);
    let prefix = keys::commit_shard_hour_prefix(
        &bucket.tenant_hash,
        bucket.signal,
        bucket.shard,
        bucket.ingest_hour_bucket,
    )
    .expect("prefix");
    ravel_object_store::list_all(store, &prefix)
        .await
        .expect("list bucket")
        .into_iter()
        .filter(|meta| {
            matches!(
                keys::partition_bucket_entry(&meta.key),
                Ok(keys::BucketEntry::CompactionRecord(_))
            )
        })
        .count()
}

/// A clock past the seal margin of `hour`.
fn sealed_through(hour: u32) -> FixedClock {
    FixedClock::new((i64::from(hour) + 1) * NS_PER_HOUR + 2 * NS_PER_HOUR)
}

async fn scan(
    store: &dyn ObjectStoreBackend,
    format: Format,
    clock: &FixedClock,
) -> ravel_maintain::Result<ScanReport> {
    scan_and_compact(
        store,
        clock,
        &CompactorConfig::default(),
        tenant_hash(),
        format.signal(),
        SHARD,
    )
    .await
}

/// An input a newer build wrote, stamped with its newer version on both its
/// trailer and its commit record as that build's writer stamps them, holds
/// its own bucket; the hours before and after it compact, and the cursor
/// stops before the held hour.
async fn an_out_of_window_input_is_held_and_later_hours_still_compact(format: Format) {
    let _counter = HELD_COUNTER_LOCK.lock().await;
    let store = MemoryStore::new();
    seed_two(&store, format, HOUR - 1, 10).await;
    seed_with_one_altered(&store, format, HOUR, 20, Alteration::OutOfWindow).await;
    seed_two(&store, format, HOUR + 1, 30).await;

    let before = buckets_held_out_of_window_total();
    let report = scan(&store, format, &sealed_through(HOUR + 1))
        .await
        .unwrap_or_else(|err| panic!("{format:?}: a held bucket does not fail the scan: {err}"));

    assert_eq!(
        report,
        ScanReport {
            compacted: 2,
            already_done: 0,
            not_sealed: 0,
            held_out_of_window: 1,
            held_unknown_section: 0,
            geometry_unsupported: 0,
            held_reader_bound: 0,
            cursor_advanced_to: Some(HOUR - 1),
        },
        "{format:?}: both readable hours compact and the cursor stops before the held hour"
    );
    assert_eq!(buckets_held_out_of_window_total() - before, 1, "{format:?}");
    assert_eq!(compaction_record_count(&store, format, HOUR - 1).await, 1);
    assert_eq!(compaction_record_count(&store, format, HOUR).await, 0);
    assert_eq!(compaction_record_count(&store, format, HOUR + 1).await, 1);
}

#[tokio::test]
async fn an_out_of_window_rseg_input_is_held_and_later_hours_still_compact() {
    an_out_of_window_input_is_held_and_later_hours_still_compact(Format::Rseg).await;
}

#[tokio::test]
async fn an_out_of_window_rlog_input_is_held_and_later_hours_still_compact() {
    an_out_of_window_input_is_held_and_later_hours_still_compact(Format::Rlog).await;
}

#[tokio::test]
async fn an_out_of_window_rspan_input_is_held_and_later_hours_still_compact() {
    an_out_of_window_input_is_held_and_later_hours_still_compact(Format::Rspan).await;
}

#[tokio::test]
async fn a_held_bucket_is_retried_on_the_next_pass() {
    let _counter = HELD_COUNTER_LOCK.lock().await;
    let store = MemoryStore::new();
    let format = Format::Rseg;
    seed_with_one_altered(&store, format, HOUR, 20, Alteration::OutOfWindow).await;
    seed_two(&store, format, HOUR + 1, 30).await;
    let clock = sealed_through(HOUR + 1);

    let before = buckets_held_out_of_window_total();
    let first = scan(&store, format, &clock).await.expect("first pass");
    let second = scan(&store, format, &clock).await.expect("second pass");

    assert_eq!(
        first,
        ScanReport {
            compacted: 1,
            already_done: 0,
            not_sealed: 0,
            held_out_of_window: 1,
            held_unknown_section: 0,
            geometry_unsupported: 0,
            held_reader_bound: 0,
            cursor_advanced_to: None,
        }
    );
    assert_eq!(
        second,
        ScanReport {
            compacted: 0,
            already_done: 1,
            not_sealed: 0,
            held_out_of_window: 1,
            held_unknown_section: 0,
            geometry_unsupported: 0,
            held_reader_bound: 0,
            cursor_advanced_to: None,
        },
        "the cursor did not pass the held hour, so the second pass revisits it"
    );
    assert_eq!(
        buckets_held_out_of_window_total() - before,
        2,
        "the held bucket is counted once per pass"
    );
    assert_eq!(compaction_record_count(&store, format, HOUR).await, 0);
}

/// A [`ClaimSleeper`] that returns at once, so no acquisition waits on a timer.
struct NoWait;

impl ClaimSleeper for NoWait {
    fn sleep(&self, _duration: Duration) -> futures::future::BoxFuture<'static, ()> {
        Box::pin(std::future::ready(()))
    }
}

fn claim_participant(process: u128, clock: &FixedClock) -> ClaimParticipant {
    ClaimParticipant::new(
        Uuid::from_u128(process),
        Arc::new(clock.clone()) as Arc<dyn Clock>,
    )
    .with_sleeper(Arc::new(NoWait))
}

/// Process 1 takes the compaction claim on `hour`'s metrics bucket and keeps
/// it, as an attempt that has not published yet does.
async fn hold_claim(store: &dyn ObjectStoreBackend, clock: &FixedClock, hour: u32) {
    let holder = ClaimGuard::new(
        &bucket_at(hour),
        &claim_participant(1, clock),
        ClaimConfig {
            lease_duration: BACKLOG_LEASE,
            ..ClaimConfig::default()
        },
        None,
    );
    assert!(matches!(
        holder.acquire(store).await.expect("holder acquires"),
        Acquire::Acquired
    ));
}

const BACKLOG_LEASE: Duration = Duration::from_secs(600);

/// The default seal margin: 1 h of flush lifetime plus 5 min of skew.
const SEAL_MARGIN_NS: i64 = 65 * 60 * 1_000_000_000;
const SEVEN_MINUTES_NS: i64 = 7 * 60 * 1_000_000_000;

/// The clock of the backlog fixture: 7 min after `HOUR + 3` became plannable,
/// so `HOUR + 4` is not sealed.
fn backlog_clock() -> FixedClock {
    FixedClock::new((i64::from(HOUR) + 4) * NS_PER_HOUR + SEAL_MARGIN_NS + SEVEN_MINUTES_NS)
}

/// Six metrics hours, one per classification: `HOUR - 1` already compacted;
/// `HOUR`, `HOUR + 2` and `HOUR + 3` plannable, uncompacted and claimed by
/// another attempt; `HOUR + 1` held for an input outside the reader window;
/// `HOUR + 4` not sealed.
async fn seed_backlog_fixture(store: &MemoryStore, clock: &FixedClock) {
    store.set_clock_ms((clock.now_ns() / 1_000_000) as u64);
    for (hour, base) in [(HOUR - 1, 10), (HOUR, 20), (HOUR + 2, 40), (HOUR + 3, 50)] {
        seed_two(store, Format::Rseg, hour, base).await;
    }
    seed_with_one_altered(store, Format::Rseg, HOUR + 1, 30, Alteration::OutOfWindow).await;
    seed_two(store, Format::Rseg, HOUR + 4, 60).await;
    publish_unclaimed(store, clock, HOUR - 1).await;
    for hour in [HOUR, HOUR + 2, HOUR + 3] {
        hold_claim(store, clock, hour).await;
    }
}

/// Compact `hour` through the entry point that takes no claim, and require
/// that it published.
async fn publish_unclaimed(store: &dyn ObjectStoreBackend, clock: &FixedClock, hour: u32) {
    let outcome = compact_bucket(store, clock, &CompactorConfig::default(), &bucket_at(hour))
        .await
        .expect("compact");
    assert!(
        matches!(
            outcome,
            CompactionOutcome::Compacted {
                publish: PublishOutcome::Published,
                ..
            }
        ),
        "{outcome:?}"
    );
}

/// One maintain pass over the metrics shard as process 2, which claims.
async fn backlog_pass(
    store: &dyn ObjectStoreBackend,
    clock: &FixedClock,
    memo: &mut MaintainMemo,
) -> ravel_maintain::scan::MaintainReport {
    let config = CompactorConfig {
        coordination: Coordination::On,
        claim_lease_duration: BACKLOG_LEASE,
        claim_participant: Some(claim_participant(2, clock)),
        ..CompactorConfig::default()
    };
    scan_and_maintain_with_memo(
        memo,
        store,
        clock,
        &config,
        &RetentionConfig::default(),
        &NoLeases,
        tenant_hash(),
        Signal::Metrics,
        SHARD,
    )
    .await
    .expect("maintain pass")
}

/// Issue #3853: the backlog is the buckets a pass left waiting for
/// compaction, exactly. Of the fixture's six hours the three claimed ones
/// count; the compacted, the held and the unsealed one do not.
#[tokio::test]
async fn a_pass_counts_exactly_the_buckets_it_left_waiting() {
    let _counter = HELD_COUNTER_LOCK.lock().await;
    let store = MemoryStore::new();
    let clock = backlog_clock();
    seed_backlog_fixture(&store, &clock).await;

    let report = backlog_pass(&store, &clock, &mut MaintainMemo::with_default_interval()).await;

    assert_eq!(
        (
            report.already_done,
            report.claim_skipped,
            report.held_out_of_window,
            report.not_sealed,
            report.compacted,
        ),
        (1, 3, 1, 1, 0),
        "the fixture's six hours, one classification each"
    );
    assert_eq!(report.compaction_backlog_buckets, 3);
}

/// The oldest waiting bucket's age runs from the instant it became plannable,
/// the end of its ingest hour plus the seal margin: `HOUR` became plannable
/// 3 h before `HOUR + 3` did, and the clock is 7 min past that.
#[tokio::test]
async fn the_oldest_backlog_age_runs_from_the_plannable_instant() {
    let _counter = HELD_COUNTER_LOCK.lock().await;
    let store = MemoryStore::new();
    let clock = backlog_clock();
    seed_backlog_fixture(&store, &clock).await;

    let report = backlog_pass(&store, &clock, &mut MaintainMemo::with_default_interval()).await;

    assert_eq!(
        report.compaction_backlog_oldest_age_ns,
        3 * NS_PER_HOUR + SEVEN_MINUTES_NS
    );
    // The pass hands out the instant itself too, which is what lets a reader
    // age the bucket on its own clock after the pass ended.
    assert_eq!(
        report.compaction_backlog_oldest_plannable_from_ns,
        Some(clock.now_ns() - (3 * NS_PER_HOUR + SEVEN_MINUTES_NS))
    );
}

/// After the oldest waiting bucket is published, a pass that reads it reports
/// one bucket fewer and the next-oldest age, 1 h 7 min for `HOUR + 2`. A pass
/// on the memo that holds the bucket's claim hold does not read it, and
/// still counts it.
#[tokio::test]
async fn publishing_the_oldest_bucket_moves_the_backlog_to_the_next_oldest() {
    let _counter = HELD_COUNTER_LOCK.lock().await;
    let store = MemoryStore::new();
    let clock = backlog_clock();
    seed_backlog_fixture(&store, &clock).await;
    let mut held = MaintainMemo::with_default_interval();
    let first = backlog_pass(&store, &clock, &mut held).await;
    assert_eq!(first.compaction_backlog_buckets, 3);

    publish_unclaimed(&store, &clock, HOUR).await;

    let reading = backlog_pass(&store, &clock, &mut MaintainMemo::with_default_interval()).await;
    assert_eq!(reading.already_done, 2, "the published bucket is read");
    assert_eq!(
        (
            reading.compaction_backlog_buckets,
            reading.compaction_backlog_oldest_age_ns
        ),
        (2, NS_PER_HOUR + SEVEN_MINUTES_NS)
    );

    let holding = backlog_pass(&store, &clock, &mut held).await;
    assert_eq!(
        (
            holding.compaction_backlog_buckets,
            holding.compaction_backlog_oldest_age_ns
        ),
        (3, 3 * NS_PER_HOUR + SEVEN_MINUTES_NS),
        "a bucket on a claim hold is not read"
    );
}

/// A pass that leaves nothing waiting reports an empty backlog and age 0: one
/// over a compacted, a held and an unsealed hour, and one that publishes the
/// only plannable hour itself.
#[tokio::test]
async fn a_pass_that_leaves_nothing_waiting_reports_no_backlog() {
    let _counter = HELD_COUNTER_LOCK.lock().await;
    let store = MemoryStore::new();
    let clock = backlog_clock();
    seed_two(&store, Format::Rseg, HOUR - 1, 10).await;
    seed_with_one_altered(&store, Format::Rseg, HOUR + 1, 30, Alteration::OutOfWindow).await;
    seed_two(&store, Format::Rseg, HOUR + 4, 60).await;
    publish_unclaimed(&store, &clock, HOUR - 1).await;

    let idle = backlog_pass(&store, &clock, &mut MaintainMemo::with_default_interval()).await;
    assert_eq!(
        (idle.already_done, idle.held_out_of_window, idle.not_sealed),
        (1, 1, 1)
    );
    assert_eq!(
        (
            idle.compaction_backlog_buckets,
            idle.compaction_backlog_oldest_age_ns,
            idle.compaction_backlog_oldest_plannable_from_ns
        ),
        (0, 0, None)
    );

    seed_two(&store, Format::Rseg, HOUR + 2, 40).await;
    let publishing = backlog_pass(&store, &clock, &mut MaintainMemo::with_default_interval()).await;
    assert_eq!(publishing.compacted, 1);
    assert_eq!(
        compaction_record_count(&store, Format::Rseg, HOUR + 2).await,
        1
    );
    assert_eq!(
        (
            publishing.compaction_backlog_buckets,
            publishing.compaction_backlog_oldest_age_ns
        ),
        (0, 0)
    );
}

/// Seed one intact input and one altered as `alteration` says at [`HOUR`],
/// scan, and return the error the scan fails with, after checking nothing
/// was held or published.
async fn scan_error_with_one_altered(format: Format, alteration: Alteration) -> MaintainError {
    let _counter = HELD_COUNTER_LOCK.lock().await;
    let store = MemoryStore::new();
    seed_with_one_altered(&store, format, HOUR, 20, alteration).await;

    let before = buckets_held_out_of_window_total();
    let err = scan(&store, format, &sealed_through(HOUR))
        .await
        .expect_err("the scan fails");

    assert_eq!(
        buckets_held_out_of_window_total() - before,
        0,
        "{format:?}: nothing held: {err:?}"
    );
    assert_eq!(compaction_record_count(&store, format, HOUR).await, 0);
    err
}

#[tokio::test]
async fn a_corrupt_input_still_fails_the_scan() {
    let err = scan_error_with_one_altered(Format::Rseg, Alteration::CorruptMagic).await;
    assert!(
        matches!(err, MaintainError::Segment(ref e) if !matches!(e, SegmentError::UnsupportedVersion(_))),
        "the decoder's own error, not a version refusal: {err:?}"
    );
}

/// A flipped version byte in an object this build wrote reads, to the
/// reader, the same as an object a newer build wrote; the content hash fails,
/// so it is corruption and the scan fails with the reader's own refusal.
#[tokio::test]
async fn a_corrupt_version_byte_is_not_held() {
    for format in [Format::Rseg, Format::Rlog, Format::Rspan] {
        let err = scan_error_with_one_altered(format, Alteration::CorruptVersionByte).await;
        assert!(
            format.is_version_refusal(&err, format.next_version()),
            "{format:?}: the reader's own error, unwrapped: {err:?}"
        );
    }
}

/// A metrics input stamped with a newer version on its commit record, whose
/// object a byte flip has left unmatched to its content hash, is refused by
/// the newer-than-writable pre-check and the hash check confirms it is not
/// intact, so the scan fails with the pre-check's refusal.
#[tokio::test]
async fn a_newer_metrics_input_that_fails_its_hash_is_not_held() {
    let err = scan_error_with_one_altered(Format::Rseg, Alteration::OutOfWindowCorruptBody).await;
    assert!(
        matches!(err, MaintainError::NewerThanWritable { .. }),
        "the newer-than-writable refusal: {err:?}"
    );
}

/// A metrics commit record stamped newer than this build writes, over an
/// object whose trailer this build reads, is not an out-of-window object:
/// the pre-check's refusal stands.
#[tokio::test]
async fn a_newer_metrics_record_over_a_readable_object_is_not_held() {
    let err = scan_error_with_one_altered(Format::Rseg, Alteration::NewerRecordOnly).await;
    assert!(
        matches!(err, MaintainError::NewerThanWritable { .. }),
        "the newer-than-writable refusal: {err:?}"
    );
}

/// ADR-3853 D0 on the maintain tick. Two RLOG inputs of 20 streams, one
/// record each, are one block each carrying every stream, so a cursor plan
/// predicts 20 streams x 2 inputs x 20 rows = 800 decoded rows for 40
/// records, over the limit of 16 x 40 = 640. The first tick refuses the
/// bucket and the memo holds the refusal; the next tick on that memo does not
/// plan the merge again. The refusal is never written to the durable
/// snapshot, so a memo seeded from it refuses the bucket afresh.
#[tokio::test]
async fn a_geometry_refusal_is_memoized_in_memory_and_never_persisted() {
    let store = InstrumentedStore::new(MemoryStore::new());
    let hour_start = i64::from(HOUR) * NS_PER_HOUR;
    for input in 0..2u64 {
        let ts = hour_start + 1_000 + input as i64;
        let records: Vec<_> = (0..20)
            .map(|s| common::log_record(s, ts, &format!("in{input} s{s}")))
            .collect();
        seed_rlog_input(
            &store,
            Uuid::from_u128(700 + u128::from(input)),
            1,
            input + 1,
            &records,
        )
        .await;
    }
    let clock = sealed_through(HOUR);
    // 800 predicted decoded rows sit under the D0 floor, which is off here.
    let config = CompactorConfig {
        merge_resident_ceiling_bytes: Some(0),
        geometry_floor_decoded_rows: 0,
        ..CompactorConfig::default()
    };
    let retention = retention_window(30 * DAY_NS);
    async fn logs_tick(
        memo: &mut MaintainMemo,
        store: &dyn ObjectStoreBackend,
        clock: &FixedClock,
        config: &CompactorConfig,
        retention: &RetentionConfig,
    ) -> ScanResult {
        scan_and_maintain_with_memo(
            memo,
            store,
            clock,
            config,
            retention,
            &NoLeases,
            tenant_hash(),
            Signal::Logs,
            SHARD,
        )
        .await
    }
    type ScanResult = ravel_maintain::Result<ravel_maintain::MaintainReport>;
    let refused = || compaction_refused_total(CompactionRefusedReason::Geometry);

    let mut warm = MaintainMemo::new(DEFAULT_MEMO_REVERIFY_INTERVAL_NS);
    let before = refused();
    let first = logs_tick(&mut warm, &store, &clock, &config, &retention)
        .await
        .expect("first tick");
    assert_eq!(first.geometry_unsupported, 1, "{first:?}");
    assert_eq!(first.compacted, 0, "{first:?}");
    assert_eq!(refused() - before, 1, "one refusal, one count");
    assert_eq!(
        warm.terminal_state(tenant_hash(), Signal::Logs, SHARD, HOUR),
        Some(TerminalState::GeometryUnsupported)
    );

    let before = refused();
    let second = logs_tick(&mut warm, &store, &clock, &config, &retention)
        .await
        .expect("second tick");
    assert_eq!(second.geometry_unsupported, 0, "{second:?}");
    assert_eq!(second.compacted, 0, "{second:?}");
    assert_eq!(
        refused(),
        before,
        "the memo kept the merge from being planned"
    );
    assert_eq!(
        warm.terminal_state(tenant_hash(), Signal::Logs, SHARD, HOUR),
        Some(TerminalState::GeometryUnsupported),
        "the refusal is still held"
    );
    assert_eq!(compaction_record_count(&store, Format::Rlog, HOUR).await, 0);

    assert_eq!(
        warm.snapshot_entry_count(),
        0,
        "the snapshot skips the refusal"
    );
    let now = clock.now_ns();
    let mut seeded = MaintainMemo::new(DEFAULT_MEMO_REVERIFY_INTERVAL_NS);
    let stats = seeded
        .seed_from_snapshot(
            &verified_snapshot(&warm, now),
            MemoSnapshotLimits::DEFAULT,
            now,
            DEFAULT_MEMO_SNAPSHOT_STALENESS_NS,
            |_, _, _| true,
        )
        .expect("seed");
    assert_eq!(stats.seeded_buckets, 0, "{stats:?}");
    assert_eq!(
        seeded.terminal_state(tenant_hash(), Signal::Logs, SHARD, HOUR),
        None
    );
    let before = refused();
    let reseeded = logs_tick(&mut seeded, &store, &clock, &config, &retention)
        .await
        .expect("seeded tick");
    assert_eq!(reseeded.geometry_unsupported, 1, "{reseeded:?}");
    assert_eq!(refused() - before, 1);
}
