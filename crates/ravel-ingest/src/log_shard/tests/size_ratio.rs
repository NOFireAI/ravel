//! ADR-5200 decisions 2 and 3 on the log shard actor: a buffer with no
//! strict waiter is cut at `target_bytes` times its tenant's stored ratio, a
//! buffer holding a strict waiter at `target_bytes`, and the object backstop
//! scales with the size target the buffer was compared against.
//!
//! Every record has the same shape, so each adds the same object estimate
//! (`rec_object_bytes`) and the same memory charge (`rec_charge`), and the
//! row at which a line is crossed is exact. The injected clock never moves
//! unless a test advances it, so no buffer is cut by age.

use std::ops::Range;

use super::*;
use crate::log_flush_ratio::{RATIO_ONE, ratio_of, scaled_target};

/// Rows of the first object: `target_bytes` is this many records' estimate.
const FIRST_ROWS: usize = 2_000;

/// Two splitmix64 draws for row `i`, so a body does not compress to nothing.
fn row_noise(i: usize) -> (u64, u64) {
    let mix = |mut z: u64| {
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    };
    let seed = (i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    (mix(seed), mix(seed ^ 0x5200))
}

fn ratio_record(i: usize) -> NormalizedLogRecord {
    let (a, b) = row_noise(i);
    let mut r = norm_record(
        &[("service.name", "api")],
        "scope",
        1_000 + i as i64,
        &format!("request {a:016x}{b:016x} served"),
    );
    r.attrs = vec![
        ("status".into(), AttrValue::Str("ok".into())),
        ("region".into(), AttrValue::Str("eu-west-1".into())),
    ];
    r
}

/// The object estimate every `ratio_record` adds.
fn rec_object_bytes() -> usize {
    est_record_object_bytes(&ratio_record(0))
}

/// The memory charge every `ratio_record` adds.
fn rec_charge() -> usize {
    est_record_bytes(&ratio_record(0))
}

fn ratio_config() -> IngestConfig {
    IngestConfig {
        shard_count: 1,
        target_bytes: FIRST_ROWS * rec_object_bytes(),
        max_flush_delay: Duration::from_secs(3600),
        max_flush_delay_idle: Duration::from_secs(3600),
        flush_tick: Duration::from_millis(10),
        put_retry_base_delay: Duration::from_millis(1),
        put_retry_max_delay: Duration::from_millis(5),
        ..IngestConfig::default()
    }
}

/// Buffered writes of `rows`, `per_write` records per write.
async fn buffer_rows(h: &Harness, tenant: &TenantId, rows: Range<usize>, per_write: usize) {
    let rows: Vec<usize> = rows.collect();
    for chunk in rows.chunks(per_write.max(1)) {
        h.tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            records: chunk
                .iter()
                .map(|&i| ratio_record(i))
                .collect::<Vec<_>>()
                .into(),
            ack: None,
            charge: None,
        })
        .await
        .expect("send buffered write");
    }
}

/// A strict write of row `i`; the receiver answers once its flush commits.
async fn strict_row(
    h: &Harness,
    tenant: &TenantId,
    i: usize,
) -> oneshot::Receiver<Result<CommitToken, LogWriteError>> {
    let (ack_tx, ack_rx) = oneshot::channel();
    h.tx.send(LogShardMsg::Write {
        arrival: false,
        tenant: tenant.clone(),
        records: vec![ratio_record(i)].into(),
        ack: Some(ack_tx),
        charge: None,
    })
    .await
    .expect("send strict write");
    ack_rx
}

async fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

/// Lets the actor drain its mailbox without a flush completing.
async fn settle() {
    for _ in 0..200 {
        tokio::task::yield_now().await;
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
}

/// Completed flushes whose stored ratio the actor has recorded.
fn ratios_recorded(h: &Harness) -> u64 {
    h.metrics.snapshot().flush_size_ratio.count()
}

/// `tenant`'s committed flushes as (rows, stored object bytes), in
/// `writer_seq` order.
async fn committed(store: &dyn ObjectStoreBackend, tenant: &TenantId) -> Vec<(u64, u64)> {
    let mut flushes = Vec::new();
    for meta in list_all(store, "t/").await.expect("list") {
        if !meta.key.contains("/c/") {
            continue;
        }
        let bytes = store
            .get(&meta.key, GetRange::Full)
            .await
            .expect("get commit record")
            .data;
        let rec = record::decode(&bytes).expect("decode commit record");
        if rec.tenant_hash.as_slice() != tenant.hash().0.as_slice() {
            continue;
        }
        flushes.push((rec.writer_seq, rec.sample_count, rec.object_size));
    }
    flushes.sort_unstable();
    flushes
        .into_iter()
        .map(|(_, rows, size)| (rows, size))
        .collect()
}

/// Buffers `FIRST_ROWS` rows for `tenant`, waits for the flush they cut to
/// be recorded, checks it holds them all, and returns the ratio it recorded.
async fn first_flush(h: &Harness, tenant: &TenantId) -> u64 {
    let recorded = ratios_recorded(h);
    buffer_rows(h, tenant, 0..FIRST_ROWS, 1).await;
    wait_for("the first flush's ratio", || {
        ratios_recorded(h) == recorded + 1
    })
    .await;
    let flushes = committed(h.store.as_ref(), tenant).await;
    assert_eq!(flushes.len(), 1);
    assert_eq!(
        flushes[0].0, FIRST_ROWS as u64,
        "the first object is cut at target_bytes of estimate"
    );
    let ratio = ratio_of((FIRST_ROWS * rec_object_bytes()) as u64, flushes[0].1).expect("stored");
    assert!(
        ratio > 2 * RATIO_ONE,
        "the fixture must compress by more than 2: ratio {:.3}",
        ratio as f64 / RATIO_ONE as f64
    );
    ratio
}

/// The rows at which a buffer with no waiter crosses the scaled target.
fn scaled_rows(ratio: u64) -> usize {
    scaled_target(ratio_config().target_bytes, ratio).div_ceil(rec_object_bytes())
}

/// The first buffered object is cut at `target_bytes` of estimate and the
/// second at `target_bytes` times the ratio the first recorded, both on the
/// object estimate line.
#[tokio::test]
async fn a_buffered_second_object_is_cut_at_target_bytes_times_the_stored_ratio() {
    let h = Harness::spawn(ratio_config());
    let tenant = TenantId::new("acme");
    let ratio = first_flush(&h, &tenant).await;
    let second = scaled_rows(ratio);
    println!(
        "record estimate {} bytes, target {} bytes, first object {FIRST_ROWS} rows, ratio {:.4}, \
         second object {second} rows",
        rec_object_bytes(),
        ratio_config().target_bytes,
        ratio as f64 / RATIO_ONE as f64
    );

    // One row short of the scaled target: nothing is cut.
    buffer_rows(&h, &tenant, FIRST_ROWS..FIRST_ROWS + second - 1, 1).await;
    settle().await;
    assert_eq!(h.metrics.snapshot().flushes_by_size, 1);
    buffer_rows(&h, &tenant, FIRST_ROWS + second - 1..FIRST_ROWS + second, 1).await;
    wait_for("the second flush's ratio", || ratios_recorded(&h) == 2).await;

    let flushes = committed(h.store.as_ref(), &tenant).await;
    assert_eq!(flushes.len(), 2);
    assert_eq!(
        flushes[1].0, second as u64,
        "the second object is cut at target_bytes times the stored ratio"
    );
    let snap = h.metrics.snapshot();
    assert_eq!(snap.flushes_by_size, 2);
    assert_eq!(snap.flushes_by_size_object_estimate, 2);
    assert_eq!(snap.flushes_by_size_memory_backstop, 0);
    let ratio2 = ratio_of((second * rec_object_bytes()) as u64, flushes[1].1).expect("stored");
    assert_eq!(
        snap.flush_size_ratio.sum,
        ratio + ratio2,
        "the histogram observes each ratio recorded"
    );
    h.shutdown().await;
}

/// A strict write followed by buffered writes into its buffer, and buffered
/// writes followed by a strict write, are both cut at `target_bytes` while
/// the tenant's ratio is above 2.
#[tokio::test]
async fn a_buffer_holding_a_strict_waiter_is_cut_at_target_bytes_whatever_the_ratio() {
    let h = Harness::spawn(ratio_config());
    let tenant = TenantId::new("acme");
    let ratio = first_flush(&h, &tenant).await;
    assert!(scaled_rows(ratio) > FIRST_ROWS);

    // The strict waiter arrives first; the buffered rows after it land in a
    // buffer that holds it.
    let ack = strict_row(&h, &tenant, FIRST_ROWS).await;
    buffer_rows(&h, &tenant, FIRST_ROWS + 1..2 * FIRST_ROWS, 1).await;
    tokio::time::timeout(Duration::from_secs(30), ack)
        .await
        .expect("the waiter's buffer is cut at target_bytes")
        .expect("ack")
        .expect("committed");

    // Buffered rows first, under the scaled target; the strict write that
    // lands on them brings the buffer to target_bytes.
    wait_for("the second flush's ratio", || ratios_recorded(&h) == 2).await;
    buffer_rows(&h, &tenant, 2 * FIRST_ROWS..3 * FIRST_ROWS - 1, 1).await;
    let ack = strict_row(&h, &tenant, 3 * FIRST_ROWS - 1).await;
    tokio::time::timeout(Duration::from_secs(30), ack)
        .await
        .expect("a strict write landing on buffered rows is cut at target_bytes")
        .expect("ack")
        .expect("committed");

    let flushes = committed(h.store.as_ref(), &tenant).await;
    let rows: Vec<u64> = flushes.iter().map(|f| f.0).collect();
    assert_eq!(rows, vec![FIRST_ROWS as u64; 3]);
    h.shutdown().await;
}

/// With the tenant at its one-flush share, a buffer with no waiter is not
/// exempt from the share at four times `target_bytes` (nor where its size
/// trigger first fires), and is exempt at four times its scaled target.
#[tokio::test]
async fn the_object_backstop_exempts_a_no_waiter_buffer_at_four_times_its_scaled_target() {
    let config = IngestConfig {
        max_inflight_flushes: 1,
        max_queued_flushes: 8,
        ..ratio_config()
    };
    assert_eq!(config.flush_share_per_tenant(), 1);
    assert_eq!(config.flush_object_backstop_multiple, 4);
    let fault = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    let store: Arc<dyn ObjectStoreBackend> = fault.clone();
    let h = Harness::spawn_with_store(config, store);
    let tenant = TenantId::new("acme");
    let ratio = first_flush(&h, &tenant).await;
    let scaled = scaled_rows(ratio);
    let backstop_rows =
        (4 * scaled_target(config.target_bytes, ratio)).div_ceil(rec_object_bytes());

    // The second flush fills the tenant's share and parks on its data PUT.
    let gate = fault.hold(Op::Put, Some("/l0/".to_string()), Occurrence::Always);
    let mut next = FIRST_ROWS;
    buffer_rows(&h, &tenant, next..next + scaled, 1).await;
    next += scaled;
    gate.wait_until_held(1).await;
    assert_eq!(h.metrics.snapshot().flushes_by_size, 2);

    // The third buffer's size trigger fires and is deferred, and stays
    // deferred past four times target_bytes.
    let past_unscaled = (4 * FIRST_ROWS).max(scaled);
    buffer_rows(&h, &tenant, next..next + past_unscaled, 500).await;
    settle().await;
    let snap = h.metrics.snapshot();
    assert_eq!(
        snap.flushes_by_size,
        2,
        "not exempt at {past_unscaled} rows, past 4 x target_bytes ({} rows)",
        4 * FIRST_ROWS
    );

    // One row short of four times the scaled target: still deferred.
    buffer_rows(
        &h,
        &tenant,
        next + past_unscaled..next + backstop_rows - 1,
        500,
    )
    .await;
    settle().await;
    assert_eq!(h.metrics.snapshot().flushes_by_size, 2);

    // The row that reaches it opens the exempt flush.
    buffer_rows(
        &h,
        &tenant,
        next + backstop_rows - 1..next + backstop_rows,
        1,
    )
    .await;
    wait_for("the exempt flush to open", || {
        h.metrics.snapshot().flushes_by_size == 3
    })
    .await;
    assert_eq!(h.metrics.snapshot().flushes_by_size_object_estimate, 3);

    let held = gate.held();
    gate.release(held[0]);
    gate.wait_until_held(1).await;
    for id in gate.held() {
        gate.release(id);
    }
    wait_for("the exempt flush's ratio", || ratios_recorded(&h) == 3).await;
    let rows: Vec<u64> = committed(h.store.as_ref(), &tenant)
        .await
        .iter()
        .map(|f| f.0)
        .collect();
    assert_eq!(
        rows,
        vec![FIRST_ROWS as u64, scaled as u64, backstop_rows as u64]
    );
    h.shutdown().await;
}

/// The ratio is forgotten once the tenant has had no buffer and no flush in
/// flight for `max_flush_delay_idle` after its last flush, and the next
/// buffer is cut at `target_bytes` again.
#[tokio::test]
async fn the_ratio_starts_at_one_again_after_the_tenants_state_is_dropped() {
    let config = IngestConfig {
        max_flush_delay_idle: Duration::from_secs(60),
        ..ratio_config()
    };
    let h = Harness::spawn(config);
    let tenant = TenantId::new("acme");
    first_flush(&h, &tenant).await;

    // Another tenant's one row ages out on the idle clock: its age flush is
    // opened by the same tick that prunes, after the prune.
    let other = TenantId::new("globex");
    h.buffer_one(&other, "x").await;
    settle().await;
    h.clock.advance_ns(61_000_000_000);
    wait_for("the idle tick", || h.metrics.snapshot().flushes_by_age == 1).await;

    buffer_rows(&h, &tenant, FIRST_ROWS..2 * FIRST_ROWS, 1).await;
    wait_for("the next flush", || ratios_recorded(&h) == 3).await;
    let rows: Vec<u64> = committed(h.store.as_ref(), &tenant)
        .await
        .iter()
        .map(|f| f.0)
        .collect();
    assert_eq!(rows, vec![FIRST_ROWS as u64; 2]);
    h.shutdown().await;
}

/// A flush whose data PUT fails records nothing: the next buffer is still
/// cut at the ratio the last completed flush recorded.
#[tokio::test]
async fn a_failed_flush_leaves_the_ratio_unchanged() {
    // Retry backoff sleeps on the injected clock, which does not move here.
    let config = IngestConfig {
        put_retry_max_attempts: 1,
        put_retry_base_delay: Duration::ZERO,
        put_retry_max_delay: Duration::ZERO,
        ..ratio_config()
    };
    // The second flush's data PUT and its one retry, the 2nd and 3rd data
    // PUT calls, fail.
    let plan = FaultPlan::empty().with_sequence(
        Sequence::new(Op::Put)
            .with_key_contains("/l0/")
            .then_passthrough()
            .then_fault(ScriptedFault::Transient("data down".into()))
            .then_fault(ScriptedFault::Transient("data down".into())),
    );
    let fault = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    let store: Arc<dyn ObjectStoreBackend> = fault.clone();
    let h = Harness::spawn_with_store(config, store);
    let tenant = TenantId::new("acme");
    let ratio = first_flush(&h, &tenant).await;
    let scaled = scaled_rows(ratio);

    buffer_rows(&h, &tenant, FIRST_ROWS..FIRST_ROWS + scaled, 1).await;
    wait_for("the failed flush", || {
        h.metrics.snapshot().abandoned_retry_exhausted == 1
    })
    .await;
    assert_eq!(fault.fault_count(Op::Put, FaultKind::Transient), 2);
    assert_eq!(ratios_recorded(&h), 1, "a failed flush records no ratio");

    let from = FIRST_ROWS + scaled;
    buffer_rows(&h, &tenant, from..from + scaled, 1).await;
    wait_for("the third flush's ratio", || ratios_recorded(&h) == 2).await;
    let rows: Vec<u64> = committed(h.store.as_ref(), &tenant)
        .await
        .iter()
        .map(|f| f.0)
        .collect();
    assert_eq!(rows, vec![FIRST_ROWS as u64, scaled as u64]);
    h.shutdown().await;
}

/// A one-row object stores more bytes than its estimate: the ratio it
/// records is one, and the next one-row buffer is cut at `target_bytes`.
#[tokio::test]
async fn a_flush_storing_more_than_its_estimate_leaves_the_ratio_at_one() {
    let config = IngestConfig {
        target_bytes: rec_object_bytes(),
        ..ratio_config()
    };
    let h = Harness::spawn(config);
    let tenant = TenantId::new("acme");
    buffer_rows(&h, &tenant, 0..1, 1).await;
    wait_for("the first flush's ratio", || ratios_recorded(&h) == 1).await;
    let first = committed(h.store.as_ref(), &tenant).await;
    assert!(
        first[0].1 > rec_object_bytes() as u64,
        "stored {} bytes against an estimate of {}",
        first[0].1,
        rec_object_bytes()
    );
    let snap = h.metrics.snapshot().flush_size_ratio;
    assert_eq!(snap.sum, RATIO_ONE);
    assert_eq!(snap.buckets[0], 1, "observed in the le=1 bucket");

    buffer_rows(&h, &tenant, 1..2, 1).await;
    wait_for("the second flush's ratio", || ratios_recorded(&h) == 2).await;
    let rows: Vec<u64> = committed(h.store.as_ref(), &tenant)
        .await
        .iter()
        .map(|f| f.0)
        .collect();
    assert_eq!(rows, vec![1, 1]);
    h.shutdown().await;
}

/// A buffer with no waiter whose scaled target is past the memory backstop
/// is cut by the backstop, at the row whose charge reaches it, and the split
/// counter counts it there.
#[tokio::test]
async fn the_memory_backstop_cuts_a_no_waiter_buffer_whose_scaled_target_is_out_of_reach() {
    let config = ratio_config();
    let backstop = 2 * FIRST_ROWS * rec_charge();
    assert!(
        backstop > config.target_bytes,
        "the backstop is above the target"
    );
    let ceiling = BufferBudgetCeiling::unlimited();
    ceiling.set(IngestByteBudgetLimit::Bounded(8 * backstop as u64));
    let h = Harness::spawn_under_ceiling(
        config,
        Arc::new(MemoryStore::new()),
        TestClock::new(BASE_NS),
        Uuid::new_v4(),
        Arc::new(ravel_commit::rng::SystemRng),
        ceiling,
        |_| {},
    );
    assert_eq!(
        crate::config::buffer_memory_backstop_bytes(
            &config,
            IngestByteBudgetLimit::Bounded(8 * backstop as u64)
        ),
        backstop
    );
    let tenant = TenantId::new("acme");
    let ratio = first_flush(&h, &tenant).await;
    let scaled = scaled_rows(ratio);
    let cut = backstop.div_ceil(rec_charge());
    assert!(cut < scaled, "the backstop ({cut} rows) is reached first");

    buffer_rows(&h, &tenant, FIRST_ROWS..FIRST_ROWS + cut, 1).await;
    wait_for("the backstop flush's ratio", || ratios_recorded(&h) == 2).await;
    let rows: Vec<u64> = committed(h.store.as_ref(), &tenant)
        .await
        .iter()
        .map(|f| f.0)
        .collect();
    assert_eq!(rows, vec![FIRST_ROWS as u64, cut as u64]);
    let snap = h.metrics.snapshot();
    assert_eq!(snap.flushes_by_size, 2);
    assert_eq!(snap.flushes_by_size_object_estimate, 1);
    assert_eq!(snap.flushes_by_size_memory_backstop, 1);
    h.shutdown().await;
}

/// ADR-5200, the decision 2 fallback: the scaled-buffer cap. These tests use
/// a record that compresses about nine times and carries five attributes,
/// so its memory charge (a pair header per attribute) is well above its
/// object estimate and the row at which each line is crossed is exact.
mod scaled_cap {
    use super::*;

    /// Rows of the first object in these tests.
    const CAP_FIRST_ROWS: usize = 2_000;

    /// Shard count of the tenant, which the cap divides the ceiling's quarter by.
    const SHARDS: u32 = 4;

    fn cap_record(i: usize) -> NormalizedLogRecord {
        let (a, b) = row_noise(i);
        let mut r = norm_record(
            &[("service.name", "api")],
            "scope",
            1_000 + i as i64,
            &format!(
                "GET /api/v1/items/{:04} status=200 took={:02}ms trace={:016x}{:012x}",
                i % 500,
                i % 40,
                a,
                b & 0xffff_ffff_ffff
            ),
        );
        r.attrs = vec![
            ("http.method".into(), AttrValue::Str("GET".into())),
            ("http.status".into(), AttrValue::Str("200".into())),
            ("region".into(), AttrValue::Str("eu-west-1".into())),
            ("pod".into(), AttrValue::Str(format!("api-{}", i % 8))),
            ("zone".into(), AttrValue::Str("b".into())),
        ];
        r
    }

    fn cap_object() -> usize {
        est_record_object_bytes(&cap_record(0))
    }

    fn cap_charge() -> usize {
        est_record_bytes(&cap_record(0))
    }

    fn cap_config() -> IngestConfig {
        IngestConfig {
            shard_count: SHARDS,
            target_bytes: CAP_FIRST_ROWS * cap_object(),
            ..ratio_config()
        }
    }

    /// The ceiling whose share for one buffer, `ceiling / (4 * SHARDS)`, is
    /// exactly `cap`.
    fn ceiling_for(cap: usize) -> u64 {
        4 * u64::from(SHARDS) * cap as u64
    }

    /// A cap past the first object's charge: a ratio-one buffer reaches
    /// `target_bytes` of estimate long before it, and a scaled buffer
    /// reaches it long before its scaled target. Not a whole number of rows.
    fn cap_past_first() -> usize {
        3 * CAP_FIRST_ROWS * cap_charge() + cap_charge() / 2
    }

    /// A cap under the first object's charge and above `target_bytes`: a
    /// buffer subject to it is cut before its estimate reaches `target_bytes`.
    fn cap_under_first() -> usize {
        let cap = CAP_FIRST_ROWS * cap_charge() * 3 / 4 + cap_charge() / 2;
        assert!(
            cap > cap_config().target_bytes,
            "charge {} per row against an estimate of {}",
            cap_charge(),
            cap_object()
        );
        assert!(cap < CAP_FIRST_ROWS * cap_charge());
        cap
    }

    fn spawn_capped(
        config: IngestConfig,
        store: Arc<dyn ObjectStoreBackend>,
        cap: usize,
    ) -> Harness {
        let ceiling = BufferBudgetCeiling::unlimited();
        ceiling.set(IngestByteBudgetLimit::Bounded(ceiling_for(cap)));
        assert_eq!(
            crate::config::scaled_buffer_cap_bytes(&config, ceiling.get(), SHARDS),
            Some(cap),
            "the configured cap"
        );
        assert_eq!(
            crate::config::buffer_memory_backstop_bytes(&config, ceiling.get()),
            2 * cap,
            "the backstop is an eighth of the ceiling, twice the cap"
        );
        Harness::spawn_under_ceiling(
            config,
            store,
            TestClock::new(BASE_NS),
            Uuid::new_v4(),
            Arc::new(ravel_commit::rng::SystemRng),
            ceiling,
            |_| {},
        )
    }

    async fn buffer_cap_rows(h: &Harness, tenant: &TenantId, rows: Range<usize>, per_write: usize) {
        let rows: Vec<usize> = rows.collect();
        for chunk in rows.chunks(per_write.max(1)) {
            h.tx.send(LogShardMsg::Write {
                arrival: false,
                tenant: tenant.clone(),
                records: chunk
                    .iter()
                    .map(|&i| cap_record(i))
                    .collect::<Vec<_>>()
                    .into(),
                ack: None,
                charge: None,
            })
            .await
            .expect("send buffered write");
        }
    }

    async fn rows_of(h: &Harness, tenant: &TenantId) -> Vec<u64> {
        committed(h.store.as_ref(), tenant)
            .await
            .iter()
            .map(|f| f.0)
            .collect()
    }

    fn assert_size_split_sums(h: &Harness) {
        let snap = h.metrics.snapshot();
        assert_eq!(
            snap.flushes_by_size_object_estimate
                + snap.flushes_by_size_memory_backstop
                + snap.flushes_by_size_scaled_buffer_cap,
            snap.flushes_by_size,
            "the three lines sum to the size flush count"
        );
    }

    /// The first buffer of `tenant`, `CAP_FIRST_ROWS` rows with no waiter, is
    /// cut at `target_bytes` of estimate; returns the ratio it recorded,
    /// checked to be about nine.
    async fn first_cap_flush(h: &Harness, tenant: &TenantId) -> u64 {
        buffer_cap_rows(h, tenant, 0..CAP_FIRST_ROWS - 1, 1).await;
        settle().await;
        assert_eq!(
            h.metrics.snapshot().flushes_by_size,
            0,
            "a ratio-one buffer is not cut under target_bytes"
        );
        buffer_cap_rows(h, tenant, CAP_FIRST_ROWS - 1..CAP_FIRST_ROWS, 1).await;
        wait_for("the first flush's ratio", || ratios_recorded(h) == 1).await;
        let flushes = committed(h.store.as_ref(), tenant).await;
        assert_eq!(flushes.len(), 1);
        assert_eq!(flushes[0].0, CAP_FIRST_ROWS as u64);
        let ratio = ratio_of((CAP_FIRST_ROWS * cap_object()) as u64, flushes[0].1).expect("stored");
        println!(
            "record estimate {} bytes, charge {} bytes, ratio {:.4}",
            cap_object(),
            cap_charge(),
            ratio as f64 / RATIO_ONE as f64
        );
        assert!(
            (7 * RATIO_ONE..12 * RATIO_ONE).contains(&ratio),
            "the fixture's ratio is about nine: {:.3}",
            ratio as f64 / RATIO_ONE as f64
        );
        let snap = h.metrics.snapshot();
        assert_eq!(snap.flushes_by_size_object_estimate, 1);
        assert_eq!(snap.flushes_by_size_scaled_buffer_cap, 0);
        ratio
    }

    /// End to end on the actor, with an injected clock that never moves:
    /// after a first flush records a ratio of about nine, the next buffer
    /// with no waiter is cut by the cap at the row whose charge reaches it,
    /// short of its scaled target and of the memory backstop, and the cap
    /// counter counts it.
    #[tokio::test]
    async fn a_scaled_buffer_is_cut_by_the_cap_at_the_row_whose_charge_reaches_it() {
        let cap = cap_past_first();
        let h = spawn_capped(cap_config(), Arc::new(MemoryStore::new()), cap);
        let tenant = TenantId::new("acme");
        let ratio = first_cap_flush(&h, &tenant).await;
        let cut = cap.div_ceil(cap_charge());
        assert_eq!(cut, 3 * CAP_FIRST_ROWS + 1);
        let scaled = scaled_target(cap_config().target_bytes, ratio).div_ceil(cap_object());
        let backstop_rows = (2 * cap).div_ceil(cap_charge());
        assert!(cut < scaled && cut < backstop_rows);

        let from = CAP_FIRST_ROWS;
        buffer_cap_rows(&h, &tenant, from..from + cut - 1, 1).await;
        settle().await;
        assert_eq!(h.metrics.snapshot().flushes_by_size, 1);
        buffer_cap_rows(&h, &tenant, from + cut - 1..from + cut, 1).await;
        wait_for("the capped flush's ratio", || ratios_recorded(&h) == 2).await;

        assert_eq!(
            rows_of(&h, &tenant).await,
            vec![CAP_FIRST_ROWS as u64, cut as u64]
        );
        let snap = h.metrics.snapshot();
        assert_eq!(snap.flushes_by_size, 2);
        assert_eq!(snap.flushes_by_size_object_estimate, 1);
        assert_eq!(snap.flushes_by_size_memory_backstop, 0);
        assert_eq!(snap.flushes_by_size_scaled_buffer_cap, 1);
        assert_size_split_sums(&h);
        h.shutdown().await;
    }

    /// A buffer whose tenant's ratio is one (its first) is not subject to
    /// the cap: with the cap under the first object's charge, it is still cut
    /// at `target_bytes` of estimate.
    #[tokio::test]
    async fn a_ratio_one_buffer_is_not_subject_to_the_cap() {
        let cap = cap_under_first();
        let h = spawn_capped(cap_config(), Arc::new(MemoryStore::new()), cap);
        let tenant = TenantId::new("acme");
        first_cap_flush(&h, &tenant).await;
        assert_size_split_sums(&h);
        h.shutdown().await;
    }

    /// A buffer holding a strict waiter is not subject to the cap, whether
    /// the waiter arrived first or last; a buffer with no waiter on the same
    /// actor, at the same ratio, is cut by it.
    #[tokio::test]
    async fn a_buffer_holding_a_strict_waiter_is_not_subject_to_the_cap() {
        let cap = cap_under_first();
        let h = spawn_capped(cap_config(), Arc::new(MemoryStore::new()), cap);
        let tenant = TenantId::new("acme");
        first_cap_flush(&h, &tenant).await;
        let cut = cap.div_ceil(cap_charge());
        assert!(cut < CAP_FIRST_ROWS);

        // The waiter first, then buffered rows past the cap's row.
        let mut next = CAP_FIRST_ROWS;
        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            records: vec![cap_record(next)].into(),
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send strict write");
        buffer_cap_rows(&h, &tenant, next + 1..next + CAP_FIRST_ROWS, 1).await;
        next += CAP_FIRST_ROWS;
        tokio::time::timeout(Duration::from_secs(30), ack_rx)
            .await
            .expect("the waiter's buffer is cut at target_bytes")
            .expect("ack")
            .expect("committed");
        wait_for("the strict flush's ratio", || ratios_recorded(&h) == 2).await;

        // Buffered rows under the cap, then a strict write that lands on them
        // and is joined by more buffered rows up to target_bytes.
        buffer_cap_rows(&h, &tenant, next..next + cut - 1, 1).await;
        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(LogShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            records: vec![cap_record(next + cut - 1)].into(),
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send strict write");
        buffer_cap_rows(&h, &tenant, next + cut..next + CAP_FIRST_ROWS, 1).await;
        next += CAP_FIRST_ROWS;
        tokio::time::timeout(Duration::from_secs(30), ack_rx)
            .await
            .expect("the waiter's buffer is cut at target_bytes")
            .expect("ack")
            .expect("committed");
        wait_for("the second strict flush's ratio", || {
            ratios_recorded(&h) == 3
        })
        .await;

        // The same actor cuts a buffer with no waiter at the cap.
        buffer_cap_rows(&h, &tenant, next..next + cut, 1).await;
        wait_for("the capped flush's ratio", || ratios_recorded(&h) == 4).await;
        assert_eq!(
            rows_of(&h, &tenant).await,
            vec![
                CAP_FIRST_ROWS as u64,
                CAP_FIRST_ROWS as u64,
                CAP_FIRST_ROWS as u64,
                cut as u64
            ]
        );
        let snap = h.metrics.snapshot();
        assert_eq!(snap.flushes_by_size_object_estimate, 3);
        assert_eq!(snap.flushes_by_size_scaled_buffer_cap, 1);
        assert_size_split_sums(&h);
        h.shutdown().await;
    }

    /// With an unlimited ceiling there is no share to take: a scaled buffer
    /// runs past the row the cap would have cut at.
    #[tokio::test]
    async fn the_cap_does_not_apply_under_an_unlimited_ceiling() {
        let h = Harness::spawn(cap_config());
        let tenant = TenantId::new("acme");
        let ratio = first_cap_flush(&h, &tenant).await;
        let cut = cap_past_first().div_ceil(cap_charge());
        let scaled = scaled_target(cap_config().target_bytes, ratio).div_ceil(cap_object());
        assert!(cut + 1 < scaled);
        buffer_cap_rows(&h, &tenant, CAP_FIRST_ROWS..CAP_FIRST_ROWS + cut + 1, 1).await;
        settle().await;
        let snap = h.metrics.snapshot();
        assert_eq!(snap.flushes_by_size, 1, "no cut at the cap's row");
        assert_eq!(snap.flushes_by_size_scaled_buffer_cap, 0);
        h.shutdown().await;
    }

    /// With the tenant at its one-flush share, a buffer that crosses the cap
    /// is exempt from the share deferral and the queued-flush cap, as a
    /// memory-backstop crossing is; one row short of it, nothing is opened.
    #[tokio::test]
    async fn a_cap_crossing_is_exempt_from_the_tenant_share() {
        let config = IngestConfig {
            max_inflight_flushes: 1,
            max_queued_flushes: 8,
            ..cap_config()
        };
        assert_eq!(config.flush_share_per_tenant(), 1);
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        let store: Arc<dyn ObjectStoreBackend> = fault.clone();
        let cap = cap_past_first();
        let h = spawn_capped(config, store, cap);
        let tenant = TenantId::new("acme");
        first_cap_flush(&h, &tenant).await;
        let cut = cap.div_ceil(cap_charge());

        // The second buffer is cut by the cap and parks on its data PUT,
        // holding the tenant's share.
        let gate = fault.hold(Op::Put, Some("/l0/".to_string()), Occurrence::Always);
        let mut next = CAP_FIRST_ROWS;
        buffer_cap_rows(&h, &tenant, next..next + cut, 1).await;
        next += cut;
        tokio::time::timeout(Duration::from_secs(30), gate.wait_until_held(1))
            .await
            .expect("the capped flush parks on its data PUT");
        assert_eq!(h.metrics.snapshot().flushes_by_size_scaled_buffer_cap, 1);

        // One row short of the cap: no line is crossed and nothing opens.
        buffer_cap_rows(&h, &tenant, next..next + cut - 1, 1).await;
        settle().await;
        assert_eq!(h.metrics.snapshot().flushes_by_size, 2);
        // The row that reaches it opens a flush past the share.
        buffer_cap_rows(&h, &tenant, next + cut - 1..next + cut, 1).await;
        wait_for("the exempt flush to open", || {
            h.metrics.snapshot().flushes_by_size == 3
        })
        .await;
        let snap = h.metrics.snapshot();
        assert_eq!(snap.flushes_by_size_scaled_buffer_cap, 2);
        assert_eq!(snap.flush_trigger_deferred_total, 0, "never deferred");

        let held = gate.held();
        gate.release(held[0]);
        tokio::time::timeout(Duration::from_secs(30), gate.wait_until_held(1))
            .await
            .expect("the exempt flush reaches its data PUT");
        for id in gate.held() {
            gate.release(id);
        }
        wait_for("the exempt flush's ratio", || ratios_recorded(&h) == 3).await;
        assert_eq!(
            rows_of(&h, &tenant).await,
            vec![CAP_FIRST_ROWS as u64, cut as u64, cut as u64]
        );
        assert_size_split_sums(&h);
        h.shutdown().await;
    }
}
