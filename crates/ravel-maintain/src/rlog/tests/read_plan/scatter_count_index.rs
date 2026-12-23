//! The count-index builder on the scatter route
//! (docs/adrs/5255-persistent-count-index.md decision 7, writer-scope and
//! S3-setup amendments, #5340): with
//! [`CompactorConfig::count_index_scatter_build`] on, one builder per range
//! worker stages what the route's encodes write, the workers merge as a
//! two-level merge's do, and the result is reported and published as every
//! other route's is. With it off the route starts no builder.

use ravel_catalog::compat::{FAMILY_COMPACTION_RECORD, FAMILY_DIDX};
use ravel_codec::bloom::VALUE_MEMO_BYTES;
use ravel_codec::count_index::{
    AbandonCause, CountIndexOutput, MIN_SHARE_BYTES, merge_scratch_bytes,
};
use ravel_object_store::fault::{FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule};

use super::count_index::{
    abandon_warning, assert_counts_follow_the_scan, blocks_per_part, built, scanned_counts,
};
use super::count_index_publish::{
    OrderStore, assert_index_reads_back, cidx_keys, compat, didx_active, is_cidx_key,
    is_record_key, listed_blocks,
};
use super::*;
use crate::compat_policy::test_support::family;
use crate::rlog::count_index::{
    GeometryFault, NOT_BUILT_SCATTER, NOT_BUILT_SHARE_TOO_SMALL, put_skip_index,
};
use crate::{
    CountIndexPublication, CountIndexReport, CountIndexResult, MaintainCompatPolicy,
    NOT_PUBLISHED_DIDX_INACTIVE, NOT_PUBLISHED_NO_POLICY, NOT_PUBLISHED_PUT_FAILED,
    NOT_PUBLISHED_RECORD_CEILING,
};

/// The records per published block, so a part holds several.
const BLOCK: usize = 16;

/// One unit's builder budget: room for up to three builders, each with its
/// part of the merge scratch, on top of what the fixture's counts take. It is one
/// byte past a multiple of 2 and of 3, so a share is rounded down.
const BUDGET: u64 = (4 << 20) + 1;

/// The bytes of each record's `pad` attribute. The two-level ceilings are
/// cut against an input's decoded cost, and this raises it until the ceiling
/// holds [`BUDGET`] beside three range workers of [`PART`].
const PAD: usize = 8 << 10;

/// The route's scratch need, as a percentage of the inputs' stored bytes.
const NEED_PERCENT: u64 = 400;

/// The published part memory target: about 125 records.
const PART: u64 = 1 << 20;

/// 60 inputs of 40 streams, one record per stream, as [`two_level_inputs`],
/// with bodies that repeat a word (`error`, in every row), name the input
/// (`in<i>`, in every stream), one of 5 codes, and the stream (`s<n>`, in
/// that stream's rows alone, so in too few blocks to be selected). The rows
/// of the first range's streams also hold [`HEAD`] and those of the last
/// range's hold [`TAIL`]; every other selected term depends on the input
/// alone, so it counts the same in every range. Each record carries a `pad`
/// attribute of its own, which compresses to almost nothing.
fn inputs() -> Vec<L0Input> {
    let marks = range_marks();
    let mark = |s: u32| marks.get(&s).cloned().unwrap_or_default();
    let records = (0..60u32)
        .map(|i| {
            (0..40u32)
                .map(|s| {
                    record(
                        s,
                        1_000 + i64::from(i % 3),
                        &format!("error error in{i} s{s} code{}{}", i % 5, mark(s)),
                        vec![(
                            "pad".to_string(),
                            AttrValue::Str(format!("{i}.{s}.{}", "x".repeat(PAD))),
                        )],
                    )
                })
                .collect()
        })
        .collect();
    blocked(records, 40)
}

/// The body suffix of each stream in the first and the last range. The route
/// cuts its ranges over the streams in id order, [`RANGE_STREAMS`] of them
/// per range, so a stream's range is its id's rank and not its number.
fn range_marks() -> BTreeMap<u32, String> {
    let mut by_id: Vec<u32> = (0..40).collect();
    by_id.sort_by_key(|s| stream_ident(*s).0);
    let first = by_id.iter().take(RANGE_STREAMS);
    let last = by_id.iter().rev().take(RANGE_STREAMS);
    first
        .map(|s| (*s, format!(" {HEAD}")))
        .chain(last.map(|s| (*s, format!(" {TAIL}"))))
        .collect()
}

/// The fixture's config with the index build and the scatter route on,
/// `workers` range workers and `budget` for the builders, reporting into the
/// returned report. `scatter_build` is the switch under test.
async fn config(
    workers: usize,
    budget: u64,
    scatter_build: bool,
    name: &str,
) -> (CompactorConfig, CountIndexReport) {
    let store = MemoryStore::new();
    let keys = seed_inputs(&store, &inputs()).await;
    let per_input = level1_per_input(&store, &keys).await;
    let report = CountIndexReport::new();
    let base = range_worker_config(
        per_input,
        workers,
        fresh_scratch(&format!("scatter-count-index-{name}")),
    );
    let config = CompactorConfig {
        rlog_scatter_route: true,
        count_index_build: true,
        count_index_scatter_build: scatter_build,
        count_index_builder_budget_bytes: budget,
        count_index_report: Some(report.clone()),
        rlog_l1_part_memory_target_bytes: Some(PART),
        ..base
    };
    (config, report)
}

/// Compacts the fixture under `config` on 4 cores with blocks of [`BLOCK`]
/// records, which must publish.
async fn compact_on(store: &dyn ObjectStoreBackend, config: &CompactorConfig) -> Run {
    USABLE_CORES_OVERRIDE.with(|c| c.set(Some(4)));
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(Some(BLOCK)));
    SCRATCH_NEED_PERCENT.with(|p| p.set(Some(NEED_PERCENT)));
    let (outcome, run) = compact_logged(store, config).await;
    SCRATCH_NEED_PERCENT.with(|p| p.set(None));
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(None));
    USABLE_CORES_OVERRIDE.with(|c| c.set(None));
    assert!(
        matches!(
            outcome,
            Ok(CompactionOutcome::Compacted {
                publish: crate::PublishOutcome::Published,
                ..
            })
        ),
        "{outcome:?}\n{}",
        run.log
    );
    run
}

/// [`compact_on`] a freshly seeded store.
async fn compact(config: &CompactorConfig) -> (Run, MemoryStore) {
    let store = MemoryStore::new();
    seed_inputs(&store, &inputs()).await;
    let run = compact_on(&store, config).await;
    (run, store)
}

/// [`compact`], which the scatter route must have built whole with `workers`
/// range workers; also the route's own log line.
async fn compact_scatter(config: &CompactorConfig, workers: u64) -> (Run, MemoryStore, String) {
    let (run, store) = compact(config).await;
    let line = assert_scatter(&run, workers);
    (run, store, line)
}

fn assert_scatter(run: &Run, workers: u64) -> String {
    let r = &run.report;
    assert_eq!(
        (r.scatter_rows, r.fallback_rows, r.level1_groups),
        (2_400, 0, 0),
        "{r:?}\n{}",
        run.log
    );
    let line = run.line("scatter route built the unit");
    assert_eq!(log_field(&line, "range_workers"), workers, "{line}");
    line
}

/// The terms CI(1/16, 4,096) selects over the fixture's [`BLOCKS`] blocks:
/// `error`, the 5 codes, the 60 inputs' names, [`HEAD`] and [`TAIL`].
fn selected_terms() -> BTreeSet<Vec<u8>> {
    (0..60)
        .map(|i| format!("in{i}"))
        .chain((0..5).map(|c| format!("code{c}")))
        .chain(["error", HEAD, TAIL].map(str::to_string))
        .map(String::into_bytes)
        .collect()
}

/// The fixture's published parts: 4 ranges of 600 records in 5 parts each.
const PARTS: usize = 20;

/// The blocks of each part of a range, the same in all 4 ranges, so the block
/// layout alone does not tell one range from another: [`HEAD`] and [`TAIL`]
/// do. Then the blocks of one range and of the output.
const RANGE_BLOCKS: [u64; 5] = [8, 8, 8, 8, 7];
const ONE_RANGE: u64 = 39;
const BLOCKS: u64 = 156;

/// The streams of each range: 600 records at 60 per stream.
const RANGE_STREAMS: usize = 10;

/// The records of each range.
const RANGE_RECORDS: u64 = 600;

/// A term in every row of the first range and in no other row.
const HEAD: &str = "head";

/// A term in every row of the last range and in no other row.
const TAIL: &str = "tail";

/// The distinct body terms of the fixture: the 68 selected and the 40
/// streams' names.
const DISTINCT: usize = 108;

/// [`HEAD`] is selected with its counts in the first range's blocks alone and
/// [`TAIL`] in the last range's alone: in each of those blocks every row, as
/// the scan's count of `error` (in every row) gives them, and 0 in every
/// other block. The scan is held to the same figures, so it and not only the
/// index shows that no other range holds the term.
fn assert_range_terms_sit_in_their_ranges(
    out: &CountIndexOutput,
    scanned: &[BTreeMap<Vec<u8>, u64>],
) {
    for (name, range) in [(HEAD, 0..ONE_RANGE), (TAIL, BLOCKS - ONE_RANGE..BLOCKS)] {
        let term = out
            .terms
            .iter()
            .find(|t| t.term == name.as_bytes())
            .unwrap_or_else(|| panic!("{name} is not selected"));
        assert_eq!((term.df, term.rows_total), (ONE_RANGE, RANGE_RECORDS));
        for (b, block) in (0u64..).zip(scanned) {
            let want = if range.contains(&b) {
                block[b"error".as_slice()]
            } else {
                0
            };
            let scan = block.get(name.as_bytes()).copied().unwrap_or(0);
            assert_eq!(scan, want, "{name} in the scan of block {b}");
            assert_eq!(term.count_at(b).expect("count"), want, "{name} block {b}");
        }
    }
}

/// Decision 7, "Counts follow the bytes that are PUT", on the scatter route
/// with two range workers of two ranges each, with three, whose shares of the
/// ranges differ, and with one:
///
/// - Every selected term's count in every block equals a scan of the
///   published parts, and the selected set is the CI rule's over the merged
///   counts ([`assert_counts_follow_the_scan`]): the 68 terms of
///   [`selected_terms`] of [`DISTINCT`].
/// - Each worker's blocks sit at its first part's place in OBJECTS
///   ([`assert_range_terms_sit_in_their_ranges`]): the first worker alone
///   holds [`HEAD`] and the last alone [`TAIL`], so exchanging any two of the
///   workers moves one of them. The other selected terms count the same in
///   every range and pin no worker's place.
/// - With two or three workers, a term only one worker saw is selected with
///   the others counting zero (the same helper). No worker evicted or refused
///   a term (the three zeros in the stats), so a worker whose blocks lack
///   [`HEAD`] never saw it.
/// - The rule is not applied per worker (the same helper, and `selected`
///   against [`selected_terms`]): [`HEAD`] is in none of the later workers'
///   blocks and is selected, and each stream's name is in over a sixteenth of
///   one range's blocks, all that the first of three workers holds, but in
///   under a sixteenth of the output's (the `df` bounds), and is not selected.
/// - `error`, twice in every body, counts each of the 2,400 rows once (its
///   `rows_total`).
/// - Every part's staged blocks were checked against the bytes it was PUT
///   with (`geometry_checks`), and the parts are those the route publishes
///   with the switch off (`output_of`).
#[tokio::test]
async fn scatter_builder_counts_follow_put_bytes() {
    let (off, _) = config(2, BUDGET, false, "counts-off").await;
    let (_, off_store, _) = compact_scatter(&off, 2).await;
    for workers in [2usize, 3, 1] {
        let (config, report) = config(workers, BUDGET, true, &format!("counts-{workers}")).await;
        let (_, store, _) = compact_scatter(&config, workers as u64).await;
        assert_eq!(
            blocks_per_part(&store).await,
            RANGE_BLOCKS.repeat(PARTS / RANGE_BLOCKS.len()),
            "{workers} workers"
        );
        let scanned = scanned_counts(&store).await;
        let distinct: BTreeSet<&Vec<u8>> = scanned.iter().flat_map(|b| b.keys()).collect();
        assert_eq!(distinct.len(), DISTINCT, "{workers} workers");

        let out = built(&report);
        assert_eq!(out.abandoned, None, "{workers} workers: {:?}", out.stats);
        assert_range_terms_sit_in_their_ranges(&out, &scanned);
        assert_counts_follow_the_scan(&out, &scanned);
        let s = &out.stats;
        assert_eq!(
            (s.evictions, s.room_refusals, s.filter_refusals),
            (0, 0, 0),
            "{workers} workers: {s:?}"
        );
        for stream in 0..40 {
            let name = format!("s{stream}").into_bytes();
            let df = scanned.iter().filter(|b| b.contains_key(&name)).count() as u64;
            assert!(df * 16 > ONE_RANGE && df * 16 < BLOCKS, "s{stream}: {df}");
        }
        assert_eq!(out.total_blocks, BLOCKS, "{workers} workers");
        let selected: BTreeSet<Vec<u8>> = out.terms.iter().map(|t| t.term.clone()).collect();
        assert_eq!(selected, selected_terms(), "{workers} workers");
        let error = out
            .terms
            .iter()
            .find(|t| t.term == b"error")
            .expect("error is selected");
        assert_eq!((error.df, error.rows_total), (BLOCKS, 2_400));

        // One staging, one encode and one passed block check per part.
        assert_eq!(report.count_index_stagings(), PARTS as u64);
        assert_eq!(report.count_index_published_encodes(), PARTS as u64);
        let checks = report.geometry_checks();
        assert_eq!(checks.len(), PARTS, "{checks:?}");
        assert!(checks.iter().all(|c| c.staged == c.put), "{checks:?}");
        assert_eq!(report.count_index_abandoned(), 0);

        assert!(
            output_of(&store).await == output_of(&off_store).await,
            "{workers} workers: the parts do not move"
        );
    }
}

/// The fixture's config with the scatter builders on, 2 range workers and
/// `budget` for them, under `policy`.
async fn publishing(
    budget: u64,
    policy: Option<MaintainCompatPolicy>,
    name: &str,
) -> (CompactorConfig, CountIndexReport) {
    let (base, report) = config(2, budget, true, name).await;
    let config = CompactorConfig {
        compat_policy: policy,
        ..base
    };
    (config, report)
}

/// The output on `store` was published without an index: its record is
/// version 1 with no field 12, and no `cidx/` object is stored.
async fn assert_no_index(store: &dyn ObjectStoreBackend, case: &str) {
    let (record, _) = read_output(store).await;
    assert_eq!(record.format_version, 1, "{case}");
    assert_eq!(record.count_index, None, "{case}");
    assert_eq!(cidx_keys(store).await, Vec::<String>::new(), "{case}");
}

/// Decision 7: with `didx` active at 1 and `compaction-record` at 3, a unit
/// the scatter route builds publishes its index as the other routes do. The
/// run PUTs its 20 parts, one `cidx/` object and the record, the index before
/// the record, which is version 3 and names it. OBJECTS lists each part with
/// the blocks SKIP_IDX level 0 of its bytes holds, and every term's counts are
/// those of an unbounded census of the published parts
/// ([`assert_index_reads_back`]). The two-level merge of the
/// same unit publishes the same record, so the same index bytes under the
/// same key.
///
/// Rules out a route that hands over its index without the committed parts'
/// block counts (`objects_mismatch`: no index lists them), and one that leaves the
/// index in the report alone.
#[tokio::test]
async fn scatter_builder_publishes_its_index() {
    let (scatter, report) = publishing(BUDGET, Some(didx_active().await), "publishes").await;
    let store = OrderStore::new(MemoryStore::new());
    seed_inputs(&store, &inputs()).await;
    let seeded = store.puts().len();
    let run = compact_on(&store, &scatter).await;
    assert_scatter(&run, 2);

    let (record, parts) = read_output(&store).await;
    let skip_blocks: Vec<u64> = parts
        .iter()
        .map(|p| put_skip_index(p).expect("SKIP_IDX").l0.len() as u64)
        .collect();
    assert_eq!(
        skip_blocks,
        RANGE_BLOCKS.repeat(PARTS / RANGE_BLOCKS.len()),
        "the blocks the parts hold"
    );
    assert_eq!(
        listed_blocks(&store, &record).await,
        skip_blocks,
        "OBJECTS lists the blocks of SKIP_IDX level 0"
    );
    assert_eq!(record.format_version, 3);
    let out = built(&report);
    let key = assert_index_reads_back(&store, &record, &out).await;
    assert_eq!(out.terms.len(), selected_terms().len());
    assert_eq!(cidx_keys(&store).await, vec![key.clone()]);

    let puts = store.puts().split_off(seeded);
    assert_eq!(
        puts.len(),
        PARTS + 2,
        "the parts, the index, the record: {puts:?}"
    );
    assert_eq!(puts[PARTS], key, "{puts:?}");
    assert!(is_record_key(&puts[PARTS + 1]), "{puts:?}");
    let size = record.count_index.as_ref().expect("field 12").size;
    assert_eq!(
        report.take_publications(),
        vec![CountIndexPublication::Published {
            key,
            size,
            reput: false,
        }]
    );
    assert_eq!(run.report.count_index.requests, 1);
    assert_eq!(run.report.count_index.wire_bytes_sent, size);

    let two_level = CompactorConfig {
        rlog_scatter_route: false,
        ..scatter
    };
    let store = MemoryStore::new();
    seed_inputs(&store, &inputs()).await;
    let run = compact_on(&store, &two_level).await;
    assert!(run.report.level1_groups > 0, "{:?}", run.report);
    assert_eq!(read_output(&store).await.0, record);
}

/// The gates of the other routes hold on the scatter route: with `didx` not
/// activated, with `compaction-record` active below 3, and with no policy
/// installed, the output is published without its index, for that reason, and
/// its parts are those of the run that publishes one. The index was built
/// each time, so it is the gate that keeps it back.
///
/// Rules out a scatter output named in the record without asking the gate.
#[tokio::test]
async fn scatter_builder_gates_publish_without_index() {
    let (on, _) = publishing(BUDGET, Some(didx_active().await), "gate-on").await;
    let (_, on_store, _) = compact_scatter(&on, 2).await;
    let expected = output_of(&on_store).await;

    let inactive = compat(vec![family(FAMILY_COMPACTION_RECORD, 3)]).await;
    let low = compat(vec![
        family(FAMILY_COMPACTION_RECORD, 2),
        family(FAMILY_DIDX, 1),
    ])
    .await;
    for (policy, reason) in [
        (Some(inactive), NOT_PUBLISHED_DIDX_INACTIVE),
        (Some(low), NOT_PUBLISHED_RECORD_CEILING),
        (None, NOT_PUBLISHED_NO_POLICY),
    ] {
        let (config, report) = publishing(BUDGET, policy, &format!("gate-{reason}")).await;
        let (_, store, _) = compact_scatter(&config, 2).await;
        assert_no_index(&store, reason).await;
        assert_eq!(built(&report).abandoned, None, "{reason}");
        assert_eq!(
            report.take_publications(),
            vec![CountIndexPublication::NotPublished { reason }]
        );
        assert!(output_of(&store).await == expected, "{reason}");
    }
}

/// With `didx` active, a scatter index its builders abandoned (a share that
/// cannot hold a part's staged counts, and a staged block that is not the
/// part's) publishes none, under its abandon cause, and one that never
/// started (a share under the builder's minimum) has nothing to publish. The
/// compaction publishes its parts each time.
#[tokio::test]
async fn scatter_builder_abandoned_index_is_not_published() {
    let policy = didx_active().await;
    let (on, _) = publishing(BUDGET, Some(policy.clone()), "abandoned-on").await;
    let (_, on_store, _) = compact_scatter(&on, 2).await;
    let expected = output_of(&on_store).await;

    for (budget, fault, cause) in [
        (2 * overflowing_share(), None, AbandonCause::StagingOverflow),
        (
            BUDGET,
            Some(GeometryFault::JoinFirstTwo),
            AbandonCause::BlockGeometry,
        ),
    ] {
        let reason = cause.reason();
        let (config, report) = publishing(budget, Some(policy.clone()), reason).await;
        report.fault_geometry([fault]);
        let (_, store, _) = compact_scatter(&config, 2).await;
        assert_no_index(&store, reason).await;
        assert_eq!(built(&report).abandoned, Some(cause));
        assert_eq!(
            report.take_publications(),
            vec![CountIndexPublication::NotPublished { reason }]
        );
        assert_eq!(report.count_index_abandoned(), 1, "{reason}");
        assert!(output_of(&store).await == expected, "{reason}");
    }

    let (tiny, report) = publishing(2 * MIN_SHARE_BYTES - 2, Some(policy), "not-started").await;
    let (_, store, _) = compact_scatter(&tiny, 2).await;
    assert_no_index(&store, NOT_BUILT_SHARE_TOO_SMALL).await;
    assert_eq!(
        report.take_outputs(),
        vec![CountIndexResult::NotBuilt {
            reason: NOT_BUILT_SHARE_TOO_SMALL
        }]
    );
    assert_eq!(report.take_publications(), Vec::new());
    assert!(output_of(&store).await == expected);
}

/// A transient failure of a scatter output's `.cidx` PUT publishes the
/// record without field 12 and reports `put_failed`, after one attempt; the
/// compaction completes.
#[tokio::test]
async fn scatter_builder_index_put_failure_publishes_without_index() {
    let (config, report) = publishing(BUDGET, Some(didx_active().await), "put-fails").await;
    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::Put, ScriptedFault::Transient("cidx put".into()))
            .with_key_contains("/cidx/")
            .with_occurrence(Occurrence::Nth(1)),
    );
    let faulted = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    let store = OrderStore::new(Arc::clone(&faulted));
    seed_inputs(&store, &inputs()).await;
    let run = compact_on(&store, &config).await;
    assert_scatter(&run, 2);

    assert_eq!(faulted.fault_count(Op::Put, FaultKind::Transient), 1);
    let puts = store.puts();
    assert_eq!(
        puts.iter().filter(|k| is_cidx_key(k)).count(),
        1,
        "{puts:?}"
    );
    assert_no_index(&store, NOT_PUBLISHED_PUT_FAILED).await;
    assert_eq!(read_output(&store).await.0.parts.len(), PARTS);
    assert_eq!(built(&report).abandoned, None);
    assert_eq!(
        report.take_publications(),
        vec![CountIndexPublication::NotPublished {
            reason: NOT_PUBLISHED_PUT_FAILED
        }]
    );
}

/// S3-setup amendment: the range workers' builders share one
/// `count_index_builder_budget_bytes`. Their shares sum to the budget less
/// the rounding, the builders' accounted peaks and the merge's stay inside
/// it, and the route takes the budget out of the unit's ceiling before it
/// sizes a range worker: a worker's share is `(U - budget) / W`, its tracked
/// peak stays in that, and with the switch off it is `U / W`.
///
/// Rules out builders that each get the whole budget (the share sum) and a
/// sizing that leaves the budget out (the worker's share).
#[tokio::test]
async fn scatter_builder_memory_within_budget() {
    for workers in [1u64, 2, 3] {
        let (on, report) =
            config(workers as usize, BUDGET, true, &format!("memory-{workers}")).await;
        let ceiling = on.merge_resident_ceiling();
        let (run, _, line) = compact_scatter(&on, workers).await;
        let out = built(&report);
        assert_eq!(out.abandoned, None);
        let stats = out.stats;
        assert_eq!(stats.share_bytes, BUDGET / workers * workers, "{stats:?}");
        assert!(stats.peak_accounted_bytes > 0, "{stats:?}");
        assert!(stats.peak_accounted_bytes <= BUDGET, "{stats:?}");
        assert!(stats.merge_peak_bytes <= BUDGET, "{stats:?}");

        let share = (ceiling - BUDGET) / workers;
        assert_eq!(log_field(&line, "worker_share_bytes"), share, "{line}");
        let peaks = run.tracker.level2_worker_peak_bytes();
        assert_eq!(peaks.len() as u64, workers);
        assert!(
            peaks.iter().all(|p| *p > 0 && *p <= share),
            "range worker peaks {peaks:?} over the share {share}"
        );

        let off = CompactorConfig {
            count_index_scatter_build: false,
            ..on
        };
        let (_, _, line) = compact_scatter(&off, workers).await;
        assert_eq!(
            log_field(&line, "worker_share_bytes"),
            ceiling / workers,
            "{line}"
        );
    }
}

/// A unit whose ceiling holds its range workers but not the builder budget
/// beside them is refused by the route as `worker_memory`, with the budget in
/// the need it names, and the route builds it with the switch off.
#[tokio::test]
async fn scatter_builder_budget_past_the_ceiling_refuses_the_route() {
    let (base, _) = config(2, BUDGET, true, "ceiling").await;
    let ceiling = base.merge_resident_ceiling();
    let need = 2 * (PART * 8).div_ceil(3);
    let on = CompactorConfig {
        count_index_builder_budget_bytes: ceiling - need + 1,
        ..base
    };
    let (run, _) = compact(&on).await;
    let r = &run.report;
    assert_eq!(
        (r.scatter_rows, r.fallback_rows, r.fallback_reason),
        (0, 2_400, Some("worker_memory")),
        "{r:?}"
    );
    let line = run.line("scatter route refused the unit");
    assert!(
        line.contains(&format!(
            "2 build workers need {} bytes, over the unit's ceiling of {ceiling}",
            ceiling + 1
        )),
        "{line}"
    );
    let off = CompactorConfig {
        count_index_scatter_build: false,
        ..on
    };
    compact_scatter(&off, 2).await;
}

/// With the switch off and `count_index_build` on, the route builds as it
/// does with the index build off altogether: the output is `NotBuilt` with
/// reason `scatter`, no staging is opened, the plan's sizes are the same,
/// and the parts, their keys and the record are the bytes of that run and
/// the parts those of the two-level merge.
#[tokio::test]
async fn scatter_builder_off_is_unchanged() {
    let (off, report) = config(2, BUDGET, false, "off").await;
    let (_, store, line) = compact_scatter(&off, 2).await;
    assert_eq!(
        report.take_outputs(),
        vec![CountIndexResult::NotBuilt {
            reason: NOT_BUILT_SCATTER
        }]
    );
    assert_eq!(report.take_publications(), Vec::new());
    assert_eq!(report.count_index_stagings(), 0);
    assert_eq!(report.count_index_published_encodes(), 0);
    assert_eq!(report.count_index_abandoned(), 0);

    // The scatter switch is read only with the index build on.
    let no_index = CompactorConfig {
        count_index_build: false,
        count_index_scatter_build: true,
        ..off.clone()
    };
    let (_, plain_store, plain_line) = compact_scatter(&no_index, 2).await;
    assert!(report.take_outputs().is_empty());
    for field in [
        "worker_share_bytes",
        "window_budget_bytes",
        "encode_tasks",
        "windows",
    ] {
        assert_eq!(
            log_field(&line, field),
            log_field(&plain_line, field),
            "{field}"
        );
    }
    let (record, _) = read_output(&store).await;
    assert_eq!(record, read_output(&plain_store).await.0);
    let published_off = published(&store).await;
    assert_eq!(published_off.0.len(), PARTS);
    assert!(published_off == published(&plain_store).await);

    let two_level = CompactorConfig {
        rlog_scatter_route: false,
        ..no_index
    };
    let (run, oracle) = compact(&two_level).await;
    assert!(run.report.level1_groups > 0, "{:?}", run.report);
    assert!(published_off == published(&oracle).await);
}

/// The share of each of two range workers that holds its filter, its part of
/// the merge scratch and one encode's value memo, but not one part's staged
/// counts.
fn overflowing_share() -> u64 {
    (merge_scratch_bytes(2).div_ceil(2) + VALUE_MEMO_BYTES) * 5 / 4 + 4 * 1024
}

/// Decision 7, "When a share fills", on the scatter route: a share that
/// holds its filter, its part of the merge scratch and one encode's value
/// memo, but not one part's staged counts, abandons the output's index with
/// `staging_overflow`, and a share under the builder's minimum starts none
/// and reports `share_too_small`. Either way the route publishes the parts it
/// publishes with the switch off, and only the first counts as abandoned.
#[tokio::test]
async fn scatter_builder_share_too_small_abandons_the_index_not_the_compaction() {
    let (off, _) = config(2, BUDGET, false, "share-off").await;
    let (_, off_store, _) = compact_scatter(&off, 2).await;
    let expected = output_of(&off_store).await;

    let share = overflowing_share();
    let (overflow, report) = config(2, 2 * share, true, "share-overflow").await;
    let (run, store, _) = compact_scatter(&overflow, 2).await;
    let out = built(&report);
    assert_eq!(out.abandoned, Some(AbandonCause::StagingOverflow));
    assert!(out.terms.is_empty());
    assert_eq!(out.stats.share_bytes, 2 * share);
    assert_eq!(report.count_index_abandoned(), 1);
    let line = abandon_warning(&run.log);
    assert!(line.contains("reason=staging_overflow"), "{line}");
    assert!(output_of(&store).await == expected);

    let (tiny, report) = config(2, 2 * MIN_SHARE_BYTES - 2, true, "share-tiny").await;
    let (_, store, _) = compact_scatter(&tiny, 2).await;
    assert_eq!(
        report.take_outputs(),
        vec![CountIndexResult::NotBuilt {
            reason: NOT_BUILT_SHARE_TOO_SMALL
        }]
    );
    assert_eq!(report.count_index_abandoned(), 0);
    assert!(output_of(&store).await == expected);
}

/// Writer-scope amendment, the writer's block check, on the scatter route:
/// the first staging opened holds its part's first two blocks as one, so its
/// blocks are not the ones SKIP_IDX level 0 of the PUT bytes lists. The
/// index is abandoned with `block_geometry` and the parts are published as
/// with the switch off.
#[tokio::test]
async fn scatter_builder_block_check_abandons_the_index() {
    let (off, _) = config(2, BUDGET, false, "geometry-off").await;
    let (_, off_store, _) = compact_scatter(&off, 2).await;
    let (on, report) = config(2, BUDGET, true, "geometry").await;
    report.fault_geometry([Some(GeometryFault::JoinFirstTwo)]);
    let (run, store, _) = compact_scatter(&on, 2).await;
    let out = built(&report);
    assert_eq!(out.abandoned, Some(AbandonCause::BlockGeometry));
    assert!(out.terms.is_empty());
    assert_eq!(report.count_index_abandoned(), 1);
    let checks = report.geometry_checks();
    let failed: Vec<_> = checks.iter().filter(|c| c.staged != c.put).collect();
    let [failed] = failed.as_slice() else {
        panic!("one failed check: {checks:?}");
    };
    assert_eq!(failed.staged.len() + 1, failed.put.len(), "{failed:?}");
    let line = abandon_warning(&run.log);
    assert!(line.contains("reason=block_geometry"), "{line}");
    assert!(output_of(&store).await == output_of(&off_store).await);
}

/// The fixture on 2 range workers under a ceiling its plan is resident at, so
/// the single-level merge builds it, with `rlog_scatter_min_unit_rows` at
/// `min_rows` (ADR-3853, widened route measurement amendment).
async fn widened_config(
    scatter_build: bool,
    min_rows: Option<u64>,
    name: &str,
) -> (CompactorConfig, CountIndexReport) {
    let (config, report) = config(2, BUDGET, scatter_build, name).await;
    let config = CompactorConfig {
        merge_resident_ceiling_bytes: Some(1 << 30),
        rlog_scatter_min_unit_rows: min_rows,
        compat_policy: Some(didx_active().await),
        ..config
    };
    (config, report)
}

/// A unit the route is widened to reports its count index as every route
/// unit does. With [`CompactorConfig::count_index_scatter_build`] on, one
/// index, not abandoned, with the blocks, terms and counts of the index the
/// single-level merge builds for the unit, published and named by the record.
/// With it off, `NotBuilt` with reason `scatter`, and a record naming no
/// index, where the single-level merge publishes one. Either way the parts are
/// the single-level merge's, and so is every field of the record but the
/// index reference and the version that follows it.
#[tokio::test]
async fn widened_unit_reports_its_count_index() {
    for scatter_build in [true, false] {
        let (none, none_report) = widened_config(
            scatter_build,
            None,
            &format!("widened-none-{scatter_build}"),
        )
        .await;
        let (run, none_store) = compact(&none).await;
        let r = &run.report;
        assert_eq!(
            (r.scatter_rows, r.fallback_rows, r.level1_groups),
            (0, 0, 0),
            "{r:?}"
        );
        assert!(
            run.mode_line().contains(" mode=\"resident\" "),
            "{}",
            run.mode_line()
        );
        let single_level = built(&none_report);
        assert_eq!(single_level.abandoned, None, "{:?}", single_level.stats);
        assert_eq!(single_level.total_blocks, BLOCKS);
        let (none_record, _) = read_output(&none_store).await;
        assert_index_reads_back(&none_store, &none_record, &single_level).await;

        let (on, report) =
            widened_config(scatter_build, Some(1), &format!("widened-{scatter_build}")).await;
        let (run, store, _) = compact_scatter(&on, 2).await;
        assert!(
            run.mode_line().contains(" scatter_widened=true"),
            "{}",
            run.mode_line()
        );
        let (record, _) = read_output(&store).await;
        if scatter_build {
            let out = built(&report);
            assert_eq!(out.abandoned, None, "{:?}", out.stats);
            assert_eq!(out.total_blocks, single_level.total_blocks);
            assert!(out.terms == single_level.terms, "the terms and counts");
            // The route's 2 workers split the budget, and META stamps the sum
            // of the shares, so the two objects' bytes are not compared.
            assert_eq!(
                (out.stats.share_bytes, single_level.stats.share_bytes),
                (BUDGET / 2 * 2, BUDGET)
            );
            assert_eq!(record.format_version, none_record.format_version);
            assert_index_reads_back(&store, &record, &out).await;
        } else {
            assert_eq!(
                report.take_outputs(),
                vec![CountIndexResult::NotBuilt {
                    reason: NOT_BUILT_SCATTER
                }]
            );
            assert_no_index(&store, "scatter build off").await;
        }
        let without_index = |r: &CompactionRecord| CompactionRecord {
            format_version: 1,
            count_index: None,
            ..r.clone()
        };
        assert_eq!(none_record.format_version, 3);
        assert_eq!(without_index(&record), without_index(&none_record));
        assert!(published(&store).await == published(&none_store).await);
    }
}

/// The bytes of the one `cidx/` object on `store`, under its key.
async fn index_object(store: &dyn ObjectStoreBackend) -> (String, Bytes) {
    let found = cidx_keys(store).await;
    let [key] = found.as_slice() else {
        panic!("one index: {found:?}");
    };
    let got = store.get(key, GetRange::Full).await.expect("get");
    (key.clone(), got.data)
}

/// A widened unit the route refuses after its spill, with both index switches
/// on: the route starts no builder and reports nothing, so the run reports the
/// single-level merge's index alone, built and not abandoned. The store then
/// holds the record and the index object of a run with the knob `None`.
#[tokio::test]
async fn widened_refusal_reports_one_built_index() {
    let (none, none_report) = widened_config(true, None, "widened-refused-none").await;
    let (_, none_store) = compact(&none).await;
    let single_level = built(&none_report);

    let (on, report) = widened_config(true, Some(1), "widened-refused").await;
    scatter::ROUTE_TUNING.with(|t| {
        t.set(scatter::RouteTuning {
            column_pair_cap: Some(0),
            ..scatter::RouteTuning::default()
        });
    });
    let (run, store) = compact(&on).await;
    scatter::ROUTE_TUNING.with(|t| t.set(scatter::RouteTuning::default()));
    let r = &run.report;
    assert_eq!(
        (
            r.scatter_rows,
            r.fallback_rows,
            r.fallback_reason,
            r.level1_groups
        ),
        (0, 2_400, Some("column_pairs"), 0),
        "{r:?}\n{}",
        run.log
    );
    let line = run.line("scatter route refused the unit");
    assert_eq!(log_field(&line, "rows_read"), 2_400, "{line}");

    let outputs = report.take_outputs();
    let [CountIndexResult::Built(out)] = outputs.as_slice() else {
        panic!("one built index: {outputs:?}");
    };
    assert_eq!(out.abandoned, None, "{:?}", out.stats);
    assert_eq!(report.count_index_abandoned(), 0);
    assert_eq!(out.stats, single_level.stats);
    assert!(out.terms == single_level.terms, "the terms and counts");
    assert_eq!(
        read_output(&store).await.0,
        read_output(&none_store).await.0
    );
    assert!(published(&store).await == published(&none_store).await);
    assert!(
        index_object(&store).await == index_object(&none_store).await,
        "the index object"
    );
}
