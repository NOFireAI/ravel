//! The compaction side of the count-index builder: what a worker charges to
//! its share, how a commit order it cannot place abandons the output, and
//! when no worker starts.

use ravel_codec::count_index::MIN_SHARE_BYTES;

use super::*;

/// Every byte the index holds for `worker` and its live `stagings`, counted
/// from the allocations themselves: the builder's own (`accounted_bytes`),
/// each staging's staged counts and row buffers, a value memo per encode in
/// flight, and the worker's part of the merge scratch it will spend.
fn held(worker: &CountIndexWorker, stagings: &[StagingSlot], workers: usize) -> u64 {
    let accounted = lock(&worker.state).builder.accounted_bytes();
    let staged: u64 = stagings
        .iter()
        .map(|slot| {
            let s = lock(slot);
            s.staged.as_ref().map_or(0, StagedPart::heap_bytes) + s.row_bytes() + VALUE_MEMO_BYTES
        })
        .sum();
    let scratch = merge_scratch_bytes(workers).div_ceil(workers as u64);
    accounted + staged + scratch
}

/// The builder's own figure for what it holds: accounted plus reserved.
fn used(worker: &CountIndexWorker) -> u64 {
    let state = lock(&worker.state);
    state.builder.accounted_bytes() + state.builder.reserved_bytes()
}

/// One row of `tokens` into `slot`.
fn row(slot: &StagingSlot, tokens: &[Vec<u8>]) {
    let mut s = lock(slot);
    s.begin_row();
    for t in tokens {
        s.token(t);
    }
}

/// ADR-5255 decision 7, "Memory budget": a builder driven to its full share,
/// with three encodes in flight (three stagings and three value memos), long
/// rows growing the row buffers, and its merge scratch reserved, holds at
/// most its share after every call; the builder's figure is exactly the bytes
/// counted from the allocations, so nothing the index adds goes uncharged.
/// The merge that ends the output stays within the share too.
#[test]
fn a_full_share_holds_staging_memo_and_merge_scratch() {
    let share: u64 = 4 << 20;
    let worker = CountIndexWorker::new(share, 1).expect("worker");
    let mut stagings: Vec<StagingSlot> = (0..3).map(|_| worker.stage().expect("staging")).collect();
    let (mut most, mut at_most) = (0u64, (0u64, 0u64, 0u64));
    let mut part = 0u32;
    let mut check = |stagings: &[StagingSlot]| {
        let h = held(&worker, stagings, 1);
        assert_eq!(used(&worker), h, "the builder's figure is what is held");
        assert!(h <= share, "{h} B held of a {share} B share");
        if h > most {
            most = h;
            let rows: u64 = stagings.iter().map(|s| lock(s).row_bytes()).sum();
            at_most = (
                lock(&worker.state).builder.accounted_bytes(),
                stagings
                    .iter()
                    .map(|s| lock(s).staged.as_ref().map_or(0, StagedPart::heap_bytes))
                    .sum(),
                rows,
            );
        }
    };
    check(&stagings);
    for blk in 0..400u32 {
        for (k, slot) in stagings.iter().enumerate() {
            lock(slot).begin_block();
            for r in 0..8u32 {
                // One long token grows the row buffers; the rest are fresh
                // terms that fill the table once committed.
                let mut tokens =
                    vec![format!("{:x>1$}", r, 64 + 32 * (blk as usize % 9)).into_bytes()];
                tokens.extend((0..12u32).map(|i| format!("w{k}b{blk}r{r}i{i}").into_bytes()));
                tokens.push(b"common".to_vec());
                row(slot, &tokens);
                check(&stagings);
            }
            lock(slot).end_block();
            check(&stagings);
        }
        // Every fourth block the oldest encode closes its part and a new one
        // starts.
        if blk % 4 == 3 {
            let slot = stagings.remove(0);
            worker.commit(slot, part);
            part += 1;
            stagings.push(worker.stage().expect("staging"));
            check(&stagings);
        }
    }
    assert!(
        !lock(&worker.state).builder.is_abandoned(),
        "the share holds the run without abandoning"
    );
    // Between calls the table sits between its low-water mark and the share;
    // it reaches the share inside the commits that fill it, which the
    // builder's own peak records below.
    assert!(
        most * 100 >= share * 75,
        "driven to {most} B of a {share} B share"
    );
    eprintln!(
        "share {share} B: most held between calls {most} B = accounted {} + staged {} + row buffers {} + memo {} + merge scratch {}",
        at_most.0,
        at_most.1,
        at_most.2,
        3 * VALUE_MEMO_BYTES,
        merge_scratch_bytes(1)
    );
    for slot in stagings {
        // The encodes end before their parts commit.
        worker.commit(slot, part);
        part += 1;
    }
    let published: Vec<u32> = (0..part).collect();
    let out = merge_output(vec![worker.finish()], &published);
    assert_eq!(out.abandoned, None);
    assert!(!out.terms.is_empty());
    assert!(out.stats.evictions > 0, "the table filled");
    let peak = out.stats.peak_accounted_bytes;
    eprintln!(
        "builder peak {peak} B, merge peak {} B",
        out.stats.merge_peak_bytes
    );
    assert!(
        peak <= share && peak * 100 >= share * 99,
        "the builder peaked at {peak} B of {share} B"
    );
    assert!(
        out.stats.merge_peak_bytes <= share,
        "the merge held {} B of a {share} B share",
        out.stats.merge_peak_bytes
    );
}

/// A builder whose staged counts can no longer fit abandons the index; up to
/// that point and after it, what it holds stays within its share, and the
/// output merges as abandoned instead of failing.
#[test]
fn a_share_that_overflows_abandons_within_the_share() {
    let share: u64 = 2 << 20;
    let worker = CountIndexWorker::new(share, 1).expect("worker");
    let slot = worker.stage().expect("staging");
    lock(&slot).begin_block();
    let mut n = 0u32;
    while !lock(&worker.state).builder.is_abandoned() {
        let tokens: Vec<Vec<u8>> = (0..16)
            .map(|i| format!("{n:0>40}{i}").into_bytes())
            .collect();
        row(&slot, &tokens);
        let h = held(&worker, std::slice::from_ref(&slot), 1);
        assert!(h <= share, "{h} B held of a {share} B share");
        n += 1;
        assert!(n < 1_000_000, "never abandoned");
    }
    lock(&slot).end_block();
    assert!(
        worker.stage().is_none(),
        "an abandoned worker stages nothing"
    );
    worker.commit(slot, 0);
    let out = merge_output(vec![worker.finish()], &[0]);
    assert_eq!(out.abandoned, Some(AbandonCause::StagingOverflow));
    assert!(out.terms.is_empty());
    assert_eq!(out.total_blocks, 1);
}

/// One block of `term` in each of `rows` rows, staged and committed as
/// `part`.
fn commit_part(worker: &CountIndexWorker, part: u32, term: &str, rows: u32) {
    let slot = worker.stage().expect("staging");
    {
        let mut s = lock(&slot);
        s.begin_block();
        for _ in 0..rows {
            s.begin_row();
            s.token(term.as_bytes());
        }
        s.end_block();
    }
    worker.commit(slot, part);
}

fn term_counts(out: &CountIndexOutput, term: &str) -> Vec<u64> {
    let t = out
        .terms
        .iter()
        .find(|t| t.term == term.as_bytes())
        .expect("term selected");
    (0..out.total_blocks)
        .map(|b| t.count_at(b).expect("count"))
        .collect()
}

/// `merge_output` places a worker's blocks by the order it committed its
/// parts, so a worker that commits part 1 before part 0 abandons the output
/// (`CommitOrder`) rather than count part 1's rows in part 0's block. In
/// order, the same commits count each term in its own part's block.
#[test]
fn an_out_of_order_commit_abandons_the_output() {
    let in_order = CountIndexWorker::new(1 << 20, 1).expect("worker");
    commit_part(&in_order, 0, "zero", 3);
    commit_part(&in_order, 1, "one", 5);
    let out = merge_output(vec![in_order.finish()], &[0, 1]);
    assert_eq!(out.abandoned, None);
    assert_eq!(term_counts(&out, "zero"), [3, 0]);
    assert_eq!(term_counts(&out, "one"), [0, 5]);

    let forced = CountIndexWorker::new(1 << 20, 1).expect("worker");
    commit_part(&forced, 1, "one", 5);
    commit_part(&forced, 0, "zero", 3);
    let out = merge_output(vec![forced.finish()], &[0, 1]);
    assert_eq!(out.abandoned, Some(AbandonCause::CommitOrder), "{out:?}");
    assert!(out.terms.is_empty());
    assert_eq!(out.total_blocks, 2);
}

/// Across workers: one worker's parts interrupted by another's cannot be
/// placed either (`CommitOrder`), and committed parts that are not the
/// published ones abandon the output (`CommitMismatch`).
#[test]
fn unplaceable_worker_parts_abandon_the_output() {
    let a = CountIndexWorker::new(1 << 20, 2).expect("worker");
    let b = CountIndexWorker::new(1 << 20, 2).expect("worker");
    commit_part(&a, 0, "x", 1);
    commit_part(&b, 1, "x", 1);
    commit_part(&a, 2, "x", 1);
    let out = merge_output(vec![a.finish(), b.finish()], &[0, 1, 2]);
    assert_eq!(out.abandoned, Some(AbandonCause::CommitOrder));

    let a = CountIndexWorker::new(1 << 20, 1).expect("worker");
    commit_part(&a, 0, "x", 1);
    commit_part(&a, 1, "x", 1);
    let out = merge_output(vec![a.finish()], &[0, 1, 2]);
    assert_eq!(out.abandoned, Some(AbandonCause::CommitMismatch));
    assert_eq!(out.total_blocks, 2);
}

/// A staging still held by its encode at commit abandons the output
/// (`BuilderError`) instead of failing the compaction.
#[test]
fn a_staging_still_held_at_commit_abandons_the_output() {
    let worker = CountIndexWorker::new(1 << 20, 1).expect("worker");
    let slot = worker.stage().expect("staging");
    let held_by_encode = Arc::clone(&slot);
    worker.commit(slot, 0);
    drop(held_by_encode);
    let out = merge_output(vec![worker.finish()], &[0]);
    assert_eq!(out.abandoned, Some(AbandonCause::BuilderError));
}

/// A share under the builder's minimum, or one that cannot hold its part of
/// the merge scratch, starts no worker: the output is `NotBuilt` with
/// `share_too_small`.
#[test]
fn a_share_too_small_starts_no_worker() {
    let small = |budget, count| match workers(budget, count) {
        Ok(_) => None,
        Err(reason) => Some(reason),
    };
    assert_eq!(
        small(MIN_SHARE_BYTES - 1, 1),
        Some(NOT_BUILT_SHARE_TOO_SMALL)
    );
    assert_eq!(
        small(2 * MIN_SHARE_BYTES - 2, 2),
        Some(NOT_BUILT_SHARE_TOO_SMALL)
    );
    // At the minimum the share takes the builder but not the scratch.
    assert!(merge_scratch_bytes(1) > MIN_SHARE_BYTES);
    assert_eq!(small(MIN_SHARE_BYTES, 1), Some(NOT_BUILT_SHARE_TOO_SMALL));
    assert_eq!(small(4 << 20, 4), None);
    let (started, result) = start(IndexPlan::Build, 2 * MIN_SHARE_BYTES - 2, 2);
    assert!(started.is_empty());
    assert_eq!(
        result,
        Some(CountIndexResult::NotBuilt {
            reason: NOT_BUILT_SHARE_TOO_SMALL
        })
    );
}

/// Decision 1: only a logs output builds; with the build off nothing is
/// planned.
#[test]
fn only_logs_outputs_build() {
    let on = CompactorConfig {
        count_index_build: true,
        ..CompactorConfig::default()
    };
    assert_eq!(plan_for(&on, Signal::Logs), IndexPlan::Build);
    for signal in [
        Signal::Audit,
        Signal::Alerts,
        Signal::Metrics,
        Signal::Spans,
        Signal::Profiles,
    ] {
        assert_eq!(
            plan_for(&on, signal),
            IndexPlan::NotBuilt(NOT_BUILT_SIGNAL),
            "{signal:?}"
        );
    }
    assert_eq!(
        plan_for(&CompactorConfig::default(), Signal::Logs),
        IndexPlan::Off
    );
}
