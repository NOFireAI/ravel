//! The compaction side of the count-index builder: what a worker charges to
//! its share, how a commit order it cannot place abandons the output, and
//! when no worker starts.

use ravel_codec::count_index::MIN_SHARE_BYTES;
use ravel_logseg::{
    AttrValue, ColumnarLogBatch, LogRecord, ObjectIdentity, RlogWriter, VarBytes,
    records_rebuilt_on_this_thread, stream_attrs_bytes,
};
use ravel_types::logstream::log_stream_id;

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

/// The blocks `slot` has staged.
fn staged_blocks(slot: &StagingSlot) -> u64 {
    lock(slot).staged.as_ref().map_or(0, StagedPart::blocks)
}

/// An RLOG part of one stream holding `blocks` blocks of `rows` rows each,
/// as SKIP_IDX level 0 of its bytes lists them.
fn object_of(blocks: u64, rows: usize) -> Vec<u8> {
    let mut w = part_writer(rows, true);
    for i in 0..blocks as usize * rows {
        w.push(record(0, i as i64, "error code")).expect("push");
    }
    let (object, _) = w
        .finish_compacted_with_stats(1, HASH.to_vec(), 0)
        .expect("encode");
    let skip = put_skip_index(&object).expect("SKIP_IDX");
    let listed: Vec<u32> = skip.l0.iter().map(|e| e.record_count).collect();
    assert_eq!(
        listed,
        vec![rows as u32; blocks as usize],
        "the part's blocks"
    );
    object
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
            let object = object_of(staged_blocks(&slot), 8);
            worker.commit(slot, part, &object);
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
        // The encodes end before their parts commit. An encode that staged no
        // block closes no part: its staging is dropped.
        if staged_blocks(&slot) == 0 {
            continue;
        }
        let object = object_of(staged_blocks(&slot), 8);
        worker.commit(slot, part, &object);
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
    // The builder has abandoned, so the commit checks no bytes.
    worker.commit(slot, 0, &[]);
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
    worker.commit(slot, part, &object_of(1, rows as usize));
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
    worker.commit(slot, 0, &[]);
    drop(held_by_encode);
    let out = merge_output(vec![worker.finish()], &[0]);
    assert_eq!(out.abandoned, Some(AbandonCause::BuilderError));
}

/// The block check reads the committed part's bytes: a staging that matches
/// SKIP_IDX level 0 of them commits, and the same staging against bytes of
/// another geometry, or against bytes whose SKIP_IDX does not decode,
/// abandons the output with `BlockGeometry`.
#[test]
fn the_block_check_reads_the_committed_bytes() {
    let stage = |worker: &CountIndexWorker| {
        let slot = worker.stage().expect("staging");
        {
            let mut s = lock(&slot);
            s.begin_block();
            for _ in 0..3 {
                s.begin_row();
                s.token(b"error");
            }
            s.end_block();
        }
        slot
    };
    let matching = CountIndexWorker::new(1 << 20, 1).expect("worker");
    matching.commit(stage(&matching), 0, &object_of(1, 3));
    let out = merge_output(vec![matching.finish()], &[0]);
    assert_eq!(out.abandoned, None);
    assert_eq!(term_counts(&out, "error"), [3]);

    for (what, object) in [
        ("two blocks of three rows", object_of(2, 3)),
        ("one block of two rows", object_of(1, 2)),
        ("bytes that do not decode", b"not an rlog part".to_vec()),
    ] {
        let worker = CountIndexWorker::new(1 << 20, 1).expect("worker");
        worker.commit(stage(&worker), 0, &object);
        let out = merge_output(vec![worker.finish()], &[0]);
        assert_eq!(out.abandoned, Some(AbandonCause::BlockGeometry), "{what}");
        assert!(out.terms.is_empty(), "{what}");
    }
}

/// A share under the builder's minimum, or one that cannot hold its part of
/// the merge scratch, starts no worker: the output is `NotBuilt` with
/// `share_too_small`.
#[test]
fn a_share_too_small_starts_no_worker() {
    let small = |budget, count| workers(budget, count).err();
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
    let (started, result) = start(IndexPlan::Build, 2 * MIN_SHARE_BYTES - 2, 2, None);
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
    assert_eq!(plan_for(&on, Signal::Logs, || true), IndexPlan::Build);
    for signal in [
        Signal::Audit,
        Signal::Alerts,
        Signal::Metrics,
        Signal::Spans,
        Signal::Profiles,
    ] {
        assert_eq!(
            plan_for(&on, signal, || true),
            IndexPlan::NotBuilt(NOT_BUILT_SIGNAL),
            "{signal:?}"
        );
    }
    assert_eq!(
        plan_for(&CompactorConfig::default(), Signal::Logs, || true),
        IndexPlan::Off
    );
}

const HASH: [u8; 32] = [9; 32];

fn record(stream: u32, ts: i64, body: &str) -> LogRecord {
    let res = vec![(
        "service.name".to_string(),
        AttrValue::Str(format!("svc{stream}")),
    )];
    LogRecord {
        stream_id: log_stream_id(&res, "scope", "1", &[]),
        stream_attrs: stream_attrs_bytes(&res, "scope", "1", &[]),
        ts_ns: ts,
        observed_ts_ns: ts,
        severity_num: 9,
        severity_text: "INFO".into(),
        body: body.into(),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: Vec::new(),
    }
}

/// A part writer cutting blocks of `block_records` rows, two blocks per row
/// group, with token blooms on or off.
fn part_writer(block_records: usize, blooms: bool) -> RlogWriter {
    let cfg = RlogConfig {
        block_target_records: block_records,
        group_target_blocks: 2,
        ..RlogConfig::default()
    };
    let w = RlogWriter::new(
        cfg,
        ObjectIdentity {
            tenant_hash: [7; 16],
            shard: 0,
            writer_id: [1; 16],
            writer_epoch: 1,
            writer_seq: 1,
        },
    );
    if blooms { w } else { w.without_token_blooms() }
}

/// Bodies of every shape the tokenizer treats apart: empty, punctuation only,
/// multi-byte Unicode (with `İ`, whose lowercase grows), words past the
/// 64-byte cap in one- and two-byte characters, repeats within a row, and a
/// value repeated across rows, which the bloom's value cache replays.
fn edge_body(i: usize) -> String {
    match i % 9 {
        0 => String::new(),
        1 => "Grüße aus İstanbul, 東京 und Ελλάδα; naïve café".into(),
        2 => format!("{} tail", "x".repeat(300)),
        3 => format!("{}ü{} end", "é".repeat(40), "ß".repeat(40)),
        4 | 5 => "error error ERROR disk full".into(),
        6 => format!("req {} ok zzvalid", i % 4),
        7 => "   ...   ".into(),
        _ => format!("user{} logged in from 10.0.{}.{}", i % 5, i % 3, i % 7),
    }
}

/// 120 rows of one stream: the first block's 7 bodies all empty, then
/// [`edge_body`]s.
fn edge_records() -> Vec<LogRecord> {
    (0..120usize)
        .map(|i| {
            let body = if i < 7 { String::new() } else { edge_body(i) };
            record(0, i as i64, &body)
        })
        .collect()
}

/// [`edge_records`] as a columnar batch whose every ninth body, from the
/// eighth, is not UTF-8 (an invalid byte, then a truncated two-byte
/// character), each holding the word `zzinvalid`.
fn edge_batch() -> ColumnarLogBatch {
    let records = edge_records();
    let mut batch = ColumnarLogBatch::from_records(&records);
    let mut body = VarBytes::new();
    for (i, r) in records.iter().enumerate() {
        match i % 9 {
            8 if i % 2 == 0 => body.push(b"\xffzzinvalid word"),
            8 => body.push(b"zzinvalid word \xc3"),
            _ => body.push(r.body.as_bytes()),
        }
    }
    batch.body = body;
    batch
}

/// Stages the part `make` encodes twice into two builders, as a part closed
/// by its own encode is (the writer's sink) and as a probe-closed part is
/// (the probe's bytes, read back), and asserts both stage the same rows and
/// tokens in every block and select the same counts. Returns what the writer
/// handed its sink.
fn assert_read_back_is_the_writer(make: &dyn Fn() -> RlogWriter, what: &str) -> RecordedCounts {
    let mut written = RecordedCounts::default();
    let (closed, _) = make()
        .finish_compacted_with_token_sink(1, HASH.to_vec(), 0, &mut written)
        .expect("encode with the sink");
    let (probe, _) = make()
        .finish_compacted_with_stats(1, HASH.to_vec(), 0)
        .expect("probe encode");
    assert!(closed == probe, "{what}: the sink changes no byte");
    let rebuilt = records_rebuilt_on_this_thread();
    let read = read_back_recorded(&probe).expect("read back");
    assert_eq!(
        records_rebuilt_on_this_thread(),
        rebuilt,
        "{what}: the read-back rebuilds no record"
    );
    assert_eq!(read, written, "{what}: per block, rows and tokens");

    let by_writer = CountIndexWorker::new(1 << 20, 1).expect("worker");
    let slot = by_writer.stage().expect("staging");
    let (staged_bytes, _) = make()
        .finish_compacted_with_token_sink(1, HASH.to_vec(), 0, &mut *lock(&slot))
        .expect("encode into the staging");
    by_writer.commit(slot, 0, &staged_bytes);
    let by_read = CountIndexWorker::new(1 << 20, 1).expect("worker");
    let slot = by_read.stage_read_back().expect("staging");
    let outcome = stage_object(&slot, &probe).expect("read back");
    by_read.commit(slot, 0, &probe);
    assert_eq!(outcome.blocks_decoded, written.blocks.len() as u64);
    assert!(!outcome.refused);
    let a = merge_output(vec![by_writer.finish()], &[0]);
    let b = merge_output(vec![by_read.finish()], &[0]);
    assert_eq!(b.abandoned, None, "{what}");
    assert_eq!(a.abandoned, None, "{what}");
    assert_eq!(a.total_blocks, written.blocks.len() as u64, "{what}");
    assert_eq!(
        (&a.terms, a.total_blocks),
        (&b.terms, b.total_blocks),
        "{what}"
    );
    assert!(!a.terms.is_empty(), "{what}");
    written
}

/// The body cells of `object`'s first block, as the read-back's reader
/// exit hands them over.
fn first_block_bodies(object: &[u8]) -> Vec<Option<Vec<u8>>> {
    let reader = RlogReader::new(object, &RlogConfig::default()).expect("open");
    let mut scan = reader
        .scan_blocks(
            &Predicate::And(Vec::new()),
            &[],
            &ColumnSelection::fixed_only().with_body(),
        )
        .expect("scan");
    let view = scan
        .next_block_columnar(object)
        .expect("decode")
        .expect("a block");
    (0..view.surviving_count())
        .map(|i| view.body(i).map(<[u8]>::to_vec))
        .collect()
}

fn count(counts: &RecordedCounts, term: &[u8]) -> u64 {
    counts
        .blocks
        .iter()
        .map(|(_, b)| b.get(term).copied().unwrap_or(0))
        .sum()
}

/// Decision 7 as amended, the read-back: on a part whose bodies are empty
/// (a whole block of them, stored as present empty cells, which is also how
/// the writer stores a missing body), punctuation only, multi-byte Unicode,
/// longer than a token, repeated, or not UTF-8, the counts read back
/// from the probe's bytes are what the writer's own sink staged while
/// encoding the same rows, block by block, row by row and term by term, with
/// token blooms on and off, on the row path and on the columnar path, and the
/// builders fed each way select the same counts. A body that is not UTF-8
/// stages a row with no token, as the writer's byte path does.
#[test]
fn read_back_stages_what_the_writer_sink_stages() {
    for blooms in [true, false] {
        let rows = || {
            let mut w = part_writer(7, blooms);
            for r in edge_records() {
                w.push(r).expect("push");
            }
            w
        };
        let what = format!("rows, blooms {blooms}");
        let written = assert_read_back_is_the_writer(&rows, &what);
        assert!(
            written.blocks.len() >= 10,
            "{what}: {} blocks",
            written.blocks.len()
        );
        assert_eq!(
            written.blocks.iter().map(|b| b.0).sum::<u64>(),
            120,
            "{what}: every row staged"
        );
        assert!(written.blocks[0].1.is_empty(), "{what}: the empty block");
        assert_eq!(written.blocks[0].0, 7, "{what}");
        let (object, _) = rows()
            .finish_compacted_with_stats(1, HASH.to_vec(), 0)
            .expect("encode");
        assert_eq!(
            first_block_bodies(&object),
            vec![Some(Vec::new()); 7],
            "{what}: an empty body is a present, empty cell"
        );
        for term in ["grüße", "istanbul", "東京", "ελλάδα", "naïve"] {
            assert!(count(&written, term.as_bytes()) > 0, "{what}: {term}");
        }
        assert!(count(&written, "x".repeat(64).as_bytes()) > 0, "{what}");
        assert_eq!(
            count(&written, b"error"),
            count(&written, b"disk"),
            "{what}: a repeat counts once per row"
        );

        let columnar = || {
            let mut w = part_writer(7, blooms);
            w.push_columnar(edge_batch()).expect("push batch");
            w
        };
        let what = format!("columnar, blooms {blooms}");
        let written = assert_read_back_is_the_writer(&columnar, &what);
        assert_eq!(
            written.blocks.iter().map(|b| b.0).sum::<u64>(),
            120,
            "{what}"
        );
        assert_eq!(count(&written, b"zzinvalid"), 0, "{what}: no token");
        assert!(count(&written, b"zzvalid") > 0, "{what}");
    }
}

/// A body of `bytes` bytes of distinct, poorly compressing words.
fn word_soup(seed: u64, bytes: usize) -> String {
    let mut z = seed;
    let mut out = String::with_capacity(bytes + 16);
    while out.len() < bytes {
        z = z.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut x = z;
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        out.push_str(&format!("{:x} ", x ^ (x >> 31)));
    }
    out
}

/// A worker's builder reserves nothing beyond its part of the merge scratch.
fn assert_nothing_charged(worker: &CountIndexWorker) {
    assert_eq!(
        lock(&worker.state).builder.external_bytes(),
        merge_scratch_bytes(1),
        "only the merge scratch stays reserved"
    );
}

/// Decision 7 as amended, "Memory": each read-back block's upper bound is
/// reserved before the block is decoded. On a part whose blocks of small
/// bodies fit the share and whose later block of one 4 MiB body cannot, the
/// read-back stages the small blocks, decodes nothing of the large one,
/// rebuilds no record, and abandons the index with `StagingOverflow`; once
/// the part commits, the builder holds no reservation but its merge scratch.
#[test]
fn a_read_back_block_that_cannot_fit_is_refused_before_it_is_decoded() {
    let mut w = part_writer(7, true);
    for i in 0..21i64 {
        let body = if i < 20 {
            format!("small row {i} error")
        } else {
            word_soup(5268, 4 << 20)
        };
        w.push(record(0, i, &body)).expect("push");
    }
    let (object, _) = w
        .finish_compacted_with_stats(1, HASH.to_vec(), 0)
        .expect("encode");
    let share: u64 = 4 << 20;
    let worker = CountIndexWorker::new(share, 1).expect("worker");
    let slot = worker.stage_read_back().expect("staging");
    let room = share - used(&worker);
    let dirs = RlogReader::new(&object, &RlogConfig::default())
        .expect("open")
        .directories();
    let blocks = dirs.skip_index().l0.len();
    let mut peak_rows = 0;
    let bounds: Vec<u64> = (0..blocks)
        .map(|b| {
            peak_rows = peak_rows.max(read_back_block_rows(&dirs, b).expect("rows"));
            read_back_block_bound(&dirs, b, peak_rows).expect("bound")
        })
        .collect();
    let fits = bounds.iter().take_while(|b| **b * 4 < room).count();
    assert!(fits >= 2, "{bounds:?} against {room} B of room");
    assert_eq!(fits + 1, blocks, "only the last block is large: {bounds:?}");
    assert!(bounds[fits] > room, "{bounds:?} against {room} B of room");

    let rebuilt = records_rebuilt_on_this_thread();
    let outcome = stage_object(&slot, &object).expect("read back");
    assert_eq!(records_rebuilt_on_this_thread(), rebuilt);
    assert!(outcome.refused, "{outcome:?}");
    assert_eq!(
        outcome.blocks_decoded, fits as u64,
        "the refused block is not decoded"
    );
    assert!(outcome.peak_reserved <= bounds.iter().take(fits).max().copied().unwrap_or(0));
    assert!(lock(&worker.state).builder.is_abandoned());
    worker.commit(slot, 0, &object);
    assert_nothing_charged(&worker);
    let out = merge_output(vec![worker.finish()], &[0]);
    assert_eq!(out.abandoned, Some(AbandonCause::StagingOverflow));
    assert!(out.terms.is_empty());
}

/// Decision 7 as amended, "Memory": a dictionary page is priced per page byte
/// and per entry, with its entries capped at the decoders' `MAX_DICT_ENTRIES`.
/// A part whose body column carries a row group dictionary page of more than
/// 2 MiB, eight distinct bodies of 272 KiB of a few words each in each of two
/// row groups, is read back and indexed within one of four level-2 workers'
/// shares of the default budget, where 40 bytes per page byte would not fit
/// the share's room.
#[test]
fn a_large_row_group_dictionary_reads_back_within_a_level2_share() {
    const BODY_BYTES: usize = 272 << 10;
    let bodies: Vec<String> = (0..8)
        .map(|v| {
            let marker = if v % 2 == 0 { "zzlarge" } else { "zzother" };
            let mut body = format!("{marker} body{v}");
            let mut k = 0usize;
            while body.len() < BODY_BYTES {
                body.push_str(&format!(" w{}", k % 61));
                k += 1;
            }
            body
        })
        .collect();
    let mut w = part_writer(16, true);
    for i in 0..64usize {
        w.push(record(0, i as i64, &bodies[i % bodies.len()]))
            .expect("push");
    }
    let (object, _) = w
        .finish_compacted_with_stats(1, HASH.to_vec(), 0)
        .expect("encode");
    let dirs = RlogReader::new(&object, &RlogConfig::default())
        .expect("open")
        .directories();
    let blocks = dirs.skip_index().l0.len();
    assert_eq!(blocks, 4);
    let page_dir = dirs.page_dir();
    let dict_len = |b: usize| {
        page_dir
            .block_dict_pages(b as u32)
            .expect("dict pages")
            .iter()
            .find(|p| p.desc.column_id == COL_BODY)
            .map(|p| p.desc.uncomp_len)
    };
    let dict = dict_len(0).expect("a body row group dictionary");
    assert!(dict >= 2 << 20, "the dictionary page holds {dict} B");
    assert!(
        dict_page_entries(dict) == MAX_DICT_ENTRIES,
        "the entry term is capped"
    );

    let mut level2 =
        workers(crate::DEFAULT_COUNT_INDEX_BUILDER_BUDGET_BYTES, 4).expect("four workers");
    let worker = level2.remove(0);
    let room = crate::DEFAULT_COUNT_INDEX_BUILDER_BUDGET_BYTES / 4 - used(&worker);
    let mut peak_rows = 0;
    let bounds: Vec<u64> = (0..blocks)
        .map(|b| {
            assert_eq!(dict_len(b), Some(dict), "block {b} shares the dictionary");
            peak_rows = peak_rows.max(read_back_block_rows(&dirs, b).expect("rows"));
            read_back_block_bound(&dirs, b, peak_rows).expect("bound")
        })
        .collect();
    assert!(
        dict * 40 > room,
        "40 B per page byte, {} B, would not fit {room} B of room",
        dict * 40
    );
    let bound = bounds.iter().max().copied().unwrap_or(0);
    eprintln!("dictionary page {dict} B: bound {bound} B of {room} B of room");

    let slot = worker.stage_read_back().expect("staging");
    let outcome = stage_object(&slot, &object).expect("read back");
    assert!(
        !outcome.refused,
        "{outcome:?}: {bounds:?} against {room} B of room"
    );
    assert_eq!(outcome.blocks_decoded, blocks as u64);
    assert_eq!(outcome.peak_reserved, bound);
    worker.commit(slot, 0, &object);
    assert!(!lock(&worker.state).builder.is_abandoned());
    let mut done = vec![worker.finish()];
    done.extend(level2.into_iter().map(CountIndexWorker::finish));
    let out = merge_output(done, &[0]);
    assert_eq!(out.abandoned, None);
    assert_eq!(out.total_blocks, blocks as u64);
    assert_eq!(term_counts(&out, "zzlarge"), vec![8; blocks]);
}

/// A charge that holds anything and records every reservation and release.
#[derive(Default)]
struct Ledger {
    held: u64,
    /// What was held as each block was decoded: `(block, held, bound)`.
    at_decode: Vec<(usize, u64, u64)>,
    releases: Vec<u64>,
}

impl BlockCharge for Ledger {
    fn reserve(&mut self, bytes: u64) -> bool {
        self.held += bytes;
        true
    }

    fn release(&mut self, bytes: u64) {
        self.held -= bytes;
        self.releases.push(bytes);
    }

    fn decoding(&mut self, block: usize, bound: u64) {
        self.at_decode.push((block, self.held, bound));
    }
}

/// Decision 7 as amended, "Memory": the cursor keeps its surviving-rows list's
/// capacity across blocks, so after a block of 64 rows, a block of 8 keeps
/// the survivor term at 64 rows reserved, both while it is decoded and once
/// its rows are staged, until the read-back releases everything.
#[test]
fn a_small_block_after_a_large_one_keeps_the_survivor_peak_reserved() {
    let mut w = part_writer(64, true);
    for i in 0..72i64 {
        w.push(record(0, i, &format!("row {i} error")))
            .expect("push");
    }
    let (object, _) = w
        .finish_compacted_with_stats(1, HASH.to_vec(), 0)
        .expect("encode");
    let dirs = RlogReader::new(&object, &RlogConfig::default())
        .expect("open")
        .directories();
    let rows: Vec<u64> = (0..2)
        .map(|b| read_back_block_rows(&dirs, b).expect("rows"))
        .collect();
    assert_eq!(rows, vec![64, 8]);
    assert_eq!(dirs.skip_index().l0.len(), 2);
    let own = |b: usize| read_back_block_bound(&dirs, b, rows[b]).expect("bound");
    let small = own(1) + (64 - 8) * READ_BACK_SURVIVOR_BYTES;
    assert!(small < own(0), "the small block's bound is the smaller");

    let mut ledger = Ledger::default();
    let mut tally = RecordedCounts::default();
    let outcome = read_back_into(
        &object,
        &mut tally,
        &mut ledger,
        &mut ReadBackClock::start(),
    )
    .expect("read back");
    assert_eq!(outcome.blocks_decoded, 2);
    assert_eq!(
        ledger.at_decode,
        vec![(0, own(0), own(0)), (1, own(0), small)],
        "the small block's bound carries the large block's survivor term"
    );
    assert_eq!(
        ledger.releases,
        vec![own(0) - small, small],
        "after the small block is staged, the survivor peak stays reserved"
    );
    assert_eq!(ledger.held, 0);
    assert_eq!(outcome.peak_reserved, own(0));
}

/// A part whose bytes fail to decode on read-back leaves its staging empty:
/// the error is returned, the commit abandons the index (`BuilderError`) and
/// no reservation outlives it.
#[test]
fn a_read_back_decode_error_abandons_the_index() {
    let mut w = part_writer(7, true);
    for r in edge_records() {
        w.push(r).expect("push");
    }
    let (object, _) = w
        .finish_compacted_with_stats(1, HASH.to_vec(), 0)
        .expect("encode");
    let bad = corrupted_copy(&object);
    assert_eq!(bad.len(), object.len());
    assert_eq!(bad.iter().zip(&object).filter(|(a, b)| a != b).count(), 1);
    let worker = CountIndexWorker::new(1 << 20, 1).expect("worker");
    let slot = worker.stage_read_back().expect("staging");
    let err = stage_object(&slot, &bad).expect_err("a corrupt page");
    assert!(err.to_string().contains("crc"), "{err}");
    worker.commit(slot, 0, &object);
    assert_nothing_charged(&worker);
    let out = merge_output(vec![worker.finish()], &[0]);
    assert_eq!(out.abandoned, Some(AbandonCause::BuilderError));
    assert!(out.terms.is_empty());
}
