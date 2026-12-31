//! The plan pass's decoded-set estimate: computed in the segment's read task,
//! over the blocks a partition reads, and memoised only when those are all the
//! object's blocks.

use ravel_logseg::RlogReader;
use ravel_logseg::footer::{self, SectionDesc, kind};
use ravel_logseg::key_index::{KeyType, key8_i64};
use ravel_logseg::page_dir::PageDir;
use ravel_query::KeyEquals;

use super::*;

/// The estimate of all 12 blocks of one [`object`] over every column.
const WHOLE: u64 = 4226;
/// The estimate of its blocks 0 to 4.
const FIRST_FIVE: u64 = 1760;

/// A context like [`ctx`] for `query`.
fn ctx_for(fetcher: &LogSegmentFetcher, query: LogQuery) -> Arc<PartitionCtx> {
    let mut ctx = Arc::into_inner(ctx(fetcher.clone())).expect("one handle");
    ctx.query = query;
    Arc::new(ctx)
}

/// `ts` in `0..=max_ts` with the `Contains` arm of [`ctx`].
fn contains_up_to(max_ts: i64) -> LogQuery {
    LogQuery::new(0, max_ts).with_content(Predicate::Contains {
        key: "k".into(),
        needle: "row".into(),
        negated: false,
    })
}

/// Runs the plan pass and returns the `(estimate, served)` it recorded, which
/// is also the verdict it handed to the scan.
async fn recorded(ctx: &Arc<PartitionCtx>, segments: &[SegmentRef]) -> (Option<u64>, bool) {
    let counts = pass_future(Pass::Plan, ctx, segments, 2)
        .await
        .expect("plan pass");
    let s = ctx.phase_accounting.decoded_cache().snapshot();
    let recorded = (s.deferred_set_estimate_bytes, s.deferred_served);
    let verdict = counts.deferred_verdict();
    assert_eq!(
        recorded,
        (
            verdict.map(|v| v.estimate_bytes),
            verdict.is_some_and(|v| v.serve)
        )
    );
    recorded
}

fn cache_of(fetcher: &LogSegmentFetcher) -> Arc<DecodedColumnCache> {
    Arc::clone(fetcher.decoded_cache().expect("cache"))
}

fn memoised(cache: &DecodedColumnCache, seg: &SegmentRef) -> Option<u64> {
    cache.memoised_estimate(TENANT.0, seg.content_hash, &ColumnSelection::all())
}

fn estimate_of(obj: &[u8], blocks: &[usize]) -> u64 {
    RlogReader::new(obj, &RlogConfig::default())
        .expect("reader")
        .directories()
        .decoded_set_estimate(&ColumnSelection::all(), blocks)
        .expect("estimate")
}

/// [`fixture`]'s fetcher over one stored `obj`.
async fn one_object(obj: Vec<u8>) -> (Vec<SegmentRef>, LogSegmentFetcher) {
    let (store, _, fetcher) = fixture(0, Hook::None).await;
    let segments = vec![seg_ref(0, obj.len())];
    store
        .put(&key(0), Bytes::from(obj), PutOptions::default())
        .await
        .expect("put");
    (segments, fetcher)
}

/// Whole-object figures: the first and the second run record the same exact
/// estimate and verdict, at a cap the scan fits and at one it does not, and
/// the second run reads the memo, since a run over seeded entries records
/// their sum.
#[tokio::test]
async fn a_second_plan_pass_takes_whole_object_estimates_from_the_memo() {
    for (cap, served) in [(1 << 30, true), (2 * WHOLE, false)] {
        let (_store, segments, fetcher) = fixture(2, Hook::None).await;
        let fetcher = fetcher.with_decoded_cache(Arc::new(DecodedColumnCache::new(cap, None)));
        let cache = cache_of(&fetcher);
        for run in ["first", "second"] {
            assert_eq!(
                recorded(&ctx(fetcher.clone()), &segments).await,
                (Some(2 * WHOLE), served),
                "cap {cap}, {run} run"
            );
            assert_eq!(
                [
                    memoised(&cache, &segments[0]),
                    memoised(&cache, &segments[1])
                ],
                [Some(WHOLE); 2],
                "cap {cap}, {run} run"
            );
        }

        for (seg, seeded) in segments.iter().zip([3, 40]) {
            cache.memoise_estimate(TENANT.0, seg.content_hash, &ColumnSelection::all(), seeded);
        }
        assert_eq!(
            recorded(&ctx(fetcher), &segments).await,
            (Some(43), true),
            "cap {cap}, seeded run"
        );
        assert_eq!(cache.memoised_estimates(), 2);
    }
}

/// Runs `query`, which keeps some blocks of the one segment, and holds it to
/// `kept_estimate`: with an empty memo, which stays empty, and with a
/// whole-object figure in the memo, which it neither uses nor replaces.
async fn a_partial_scan_ignores_the_memo(
    segments: &[SegmentRef],
    fetcher: &LogSegmentFetcher,
    query: &LogQuery,
    kept_estimate: u64,
) {
    let cache = cache_of(fetcher);
    let run = || async { recorded(&ctx_for(fetcher, query.clone()), segments).await };
    assert_eq!(run().await, (Some(kept_estimate), true));
    assert_eq!(
        cache.memoised_estimates(),
        0,
        "a partial figure is not kept"
    );

    cache.memoise_estimate(
        TENANT.0,
        segments[0].content_hash,
        &ColumnSelection::all(),
        7,
    );
    assert_eq!(run().await, (Some(kept_estimate), true));
    assert_eq!(memoised(&cache, &segments[0]), Some(7));
    assert_eq!(cache.memoised_estimates(), 1);
}

/// The window keeps blocks 0 to 4 of 12 by the skip index. They start at 0
/// and are contiguous, so only the object's block count tells them from a
/// whole object.
#[tokio::test]
async fn a_skip_index_subset_is_estimated_without_the_memo() {
    let obj = object(1);
    assert_eq!(estimate_of(&obj, &[0, 1, 2, 3, 4]), FIRST_FIVE);
    let (segments, fetcher) = one_object(obj).await;
    a_partial_scan_ignores_the_memo(&segments, &fetcher, &contains_up_to(4), FIRST_FIVE).await;
}

/// Every block survives the skip index and KEY_IDX names block 3 alone.
#[tokio::test]
async fn a_key_idx_subset_is_estimated_without_the_memo() {
    let obj = keyed_object();
    let kept = estimate_of(&obj, &[3]);
    let all: Vec<usize> = (0..BLOCKS).collect();
    assert_ne!(kept, estimate_of(&obj, &all));
    let (segments, fetcher) = one_object(obj).await;
    let query =
        contains_up_to(100).with_key_equals(KeyEquals::new("uid", KeyType::I64, key8_i64(3)));

    let probe = ctx_for(&fetcher, query.clone());
    let counts = pass_future(Pass::Plan, &probe, &segments, 2)
        .await
        .expect("plan pass");
    let planned = counts.planned(0).expect("planned");
    assert_eq!(*planned.indices, all, "the skip index keeps every block");
    assert_eq!(planned.groups, [[3]], "KEY_IDX keeps one");

    a_partial_scan_ignores_the_memo(&segments, &fetcher, &query, kept).await;
}

/// A segment whose span meets the window and none of whose blocks do adds
/// nothing and is not memoised.
#[tokio::test]
async fn a_segment_with_no_surviving_block_adds_nothing() {
    let obj = object(1);
    let (mut segments, fetcher) = one_object(obj).await;
    segments[0].max_event_ts_ns = 1_000;
    let mut query = contains_up_to(900);
    query.ts_min_ns = 500;
    let ctx = ctx_for(&fetcher, query);
    assert_eq!(recorded(&ctx, &segments).await, (Some(0), true));
    assert_eq!(cache_of(&fetcher).memoised_estimates(), 0);
}

#[tokio::test]
async fn a_scan_without_a_contains_arm_leaves_the_memo_empty() {
    let (_store, segments, fetcher) = fixture(2, Hook::None).await;
    let ctx = ctx_for(&fetcher, LogQuery::new(0, 100));
    assert_eq!(recorded(&ctx, &segments).await, (None, false));
    assert_eq!(cache_of(&fetcher).memoised_estimates(), 0);
}

/// Both segments' estimates are memoised while the pass is polled once and
/// not again: its consumer loop has seen no result, so the read tasks
/// computed them.
#[tokio::test]
async fn the_estimate_is_computed_in_the_read_task() {
    let (_store, segments, fetcher) = fixture(2, Hook::None).await;
    let cache = cache_of(&fetcher);
    let ctx = ctx(fetcher);
    let mut run = pass_future(Pass::Plan, &ctx, &segments, 2);
    assert!(futures::poll!(&mut run).is_pending());
    settle().await;
    assert_eq!(cache.memoised_estimates(), 2);
    drop(run);
}

/// An object whose directories decode and whose estimate does not: PAGE_DIR
/// names a column FIELD_DIR does not have.
#[tokio::test]
async fn a_corrupt_estimate_keeps_its_variant_and_key() {
    for pass in [Pass::Plan, Pass::Verdict] {
        let (segments, fetcher) = one_object(object_with_an_unknown_column()).await;
        let cache = cache_of(&fetcher);
        let Err(err) = pass_future(pass, &ctx(fetcher), &segments, 2).await else {
            panic!("{pass:?}: the corrupt estimate must fail the pass");
        };
        match log_fetch_error(&err) {
            LogFetchError::Corrupt {
                key: failed,
                source: LogSegError::Corrupted(why),
            } => assert_eq!(
                (failed.as_str(), why.as_str()),
                (&*key(0), "unknown column id 60000"),
                "{pass:?}"
            ),
            other => panic!("{pass:?}: expected corruption, got {other:?}"),
        }
        assert_eq!(cache.memoised_estimates(), 0, "{pass:?}");
    }
}

/// One-record blocks whose `uid` attribute is their timestamp, with `uid` in
/// KEY_IDX.
fn keyed_object() -> Vec<u8> {
    let cfg = RlogConfig {
        block_target_records: 1,
        group_target_blocks: 4,
        ..RlogConfig::default()
    };
    let identity = ObjectIdentity {
        tenant_hash: TENANT.0,
        shard: 0,
        writer_id: [2u8; 16],
        writer_epoch: 1,
        writer_seq: 1,
    };
    let resource = vec![("service.name".to_string(), AttrValue::Str("svc".into()))];
    let mut writer =
        RlogWriter::new(cfg, identity).with_key_index_fields(vec![("uid".into(), KeyType::I64)]);
    for ts in 0..BLOCKS as i64 {
        writer
            .push(ravel_logseg::LogRecord {
                stream_id: log_stream_id(&resource, "scope", "1.0", &[]),
                stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
                ts_ns: ts,
                observed_ts_ns: ts,
                severity_num: 9,
                severity_text: "INFO".into(),
                body: format!("row {ts} {}", "payload ".repeat(32)),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: vec![("uid".into(), AttrValue::I64(ts))],
            })
            .expect("push");
    }
    writer.finish().expect("finish")
}

/// [`object`] with the last column chunk of each row group renamed to column
/// 60000: a new PAGE_DIR goes after the last section and the footer names it.
fn object_with_an_unknown_column() -> Vec<u8> {
    let obj = object(1);
    let mut footer = footer::open(&obj).expect("footer");
    let at = footer
        .sections
        .iter()
        .position(|s| s.kind == kind::PAGE_DIR)
        .expect("PAGE_DIR");
    let raw = ravel_logseg::read_section(&obj, &footer.sections[at], &RlogConfig::default())
        .expect("section");
    let mut dir = PageDir::decode(&raw).expect("PAGE_DIR");
    for group in &mut dir.groups {
        group.chunks.last_mut().expect("a chunk").column_id = 60_000;
    }
    let bytes = dir.encode();
    let end = footer
        .sections
        .iter()
        .map(|s| s.offset + s.len)
        .max()
        .expect("sections");
    let mut out = obj[..end as usize].to_vec();
    footer.sections[at] = SectionDesc {
        offset: end,
        len: bytes.len() as u64,
        crc32c: crc32c::crc32c(&bytes),
        comp: footer::COMP_NONE,
        uncomp_len: bytes.len() as u64,
        ..footer.sections[at]
    };
    out.extend_from_slice(&bytes);
    footer::write_footer_and_trailer(&mut out, &footer);
    out
}
