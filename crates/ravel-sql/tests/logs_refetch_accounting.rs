//! Issue #5093 through the SQL logs scan: the statement re-fetch figures a
//! `LogsScanExec` reports with the phase handles the provider wires, with no
//! read cache, so every re-read is a GET.
//!
//! Each entry's re-fetch figures are charged to the entry whose handle counted
//! the GET, so they are a part of that entry's own GET figures: on every entry
//! the re-fetch bytes and GETs are at most its GET bytes and GETs.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;

use datafusion::catalog::TableProvider;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, col, lit};
use datafusion::physical_plan::collect;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion::scalar::ScalarValue;
use ravel_catalog::{SegmentLevel, SegmentRef, Snapshot};
use ravel_logseg::footer::{self, kind};
use ravel_logseg::page_dir::PageDir;
use ravel_logseg::record::COL_TS;
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{
    AttrValue, LogRecord, RlogConfig, RlogWriter, read_section, stream_attrs_bytes,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions};
use ravel_query::{
    BlockRangeFetcher, LogSegmentFetcher, PhaseAccounting, PhaseAccountingSnapshot, QueryPhase,
    RefetchCause,
};
use ravel_sql::{LOG_COL_BODY, LogsTableProvider};
use ravel_types::TenantHash;
use ravel_types::accounting::AccountedOp;
use uuid::Uuid;

const TENANT: [u8; 16] = [7u8; 16];
const BLOCKS: usize = 12;

fn record(blk: usize) -> LogRecord {
    let resource = vec![(
        "service.name".to_string(),
        AttrValue::Str("svc".to_string()),
    )];
    let ts = blk as i64;
    LogRecord {
        stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1.0", &[]),
        stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
        ts_ns: ts,
        observed_ts_ns: ts,
        severity_num: 9,
        severity_text: "INFO".into(),
        body: format!("body {blk} ").repeat(64),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: Vec::new(),
    }
}

/// One object of [`BLOCKS`] one-record blocks, ts `0..BLOCKS`, in a fresh
/// store.
async fn fixture() -> (Arc<dyn ObjectStoreBackend>, Snapshot) {
    let store = Arc::new(MemoryStore::new());
    let cfg = RlogConfig {
        block_target_records: 1,
        group_target_blocks: 4,
        ..RlogConfig::default()
    };
    let identity = ObjectIdentity {
        tenant_hash: TENANT,
        shard: 0,
        writer_id: [2u8; 16],
        writer_epoch: 1,
        writer_seq: 1,
    };
    let mut writer = RlogWriter::new(cfg, identity);
    for blk in 0..BLOCKS {
        writer.push(record(blk)).expect("push");
    }
    let bytes = writer.finish().expect("finish");
    let key = "logs/refetch_seg0.rlog".to_string();
    store
        .put(
            &key,
            bytes::Bytes::from(bytes.clone()),
            PutOptions::default(),
        )
        .await
        .expect("put");
    let seg = SegmentRef {
        data_object_key: key,
        object_size: bytes.len() as u64,
        min_event_ts_ns: 0,
        max_event_ts_ns: BLOCKS as i64 - 1,
        ingest_hour_bucket: 0,
        sample_count: BLOCKS as u64,
        series_count: 0,
        shard: 0,
        content_hash: *blake3::hash(&bytes).as_bytes(),
        writer_id: Uuid::from_u128(1),
        writer_epoch: 1,
        writer_seq: 1,
        created_unix_ns: 0,
        level: SegmentLevel::L0,
        segment_format_version: u32::from(ravel_logseg::footer::VERSION),
        declared_column_stats: Default::default(),
    };
    let snapshot = Snapshot {
        segments: vec![seg],
        segments_pruned: 0,
        pending_erasure: Vec::new(),
    };
    (store, snapshot)
}

/// The stored bytes of the `ts` pages of the fixture object's blocks
/// `from..BLOCKS`, plus the `ts` dictionary page of every row group holding
/// one of them, from its PAGE_DIR: what a fetch omitting `ts` in each of
/// those blocks, and reading no other block, leaves unread. A chunk's
/// dictionary page is fetched ahead of its first `ts` page, so it goes when
/// none is fetched.
async fn ts_page_bytes(
    store: &Arc<dyn ObjectStoreBackend>,
    snapshot: &Snapshot,
    from: usize,
) -> u64 {
    let key = &snapshot.segments[0].data_object_key;
    let object = store.get(key, GetRange::Full).await.expect("get").data;
    let f = footer::open(&object).expect("footer");
    let section = f.section(kind::PAGE_DIR).expect("PAGE_DIR");
    let page_dir =
        PageDir::decode(&read_section(&object, section, &RlogConfig::default()).expect("read"))
            .expect("decode PAGE_DIR");
    let pages: u64 = (from..BLOCKS)
        .map(|b| {
            page_dir
                .block_pages(b as u32)
                .expect("block pages")
                .iter()
                .filter(|p| p.desc.column_id == COL_TS)
                .map(|p| p.desc.len)
                .sum::<u64>()
        })
        .sum();
    let dicts: u64 = page_dir
        .groups
        .iter()
        .filter(|g| (g.first_block + g.block_count) as usize > from)
        .filter_map(|g| g.chunks.iter().find(|c| c.column_id == COL_TS))
        .filter_map(|c| c.dict_page())
        .map(|d| d.len)
        .sum();
    pages + dicts
}

/// No read cache, every object ranged, and a plan bound of zero, so a scan
/// that leaves the whole-segment fast path plans the object before opening
/// it.
fn fetcher(store: Arc<dyn ObjectStoreBackend>) -> LogSegmentFetcher {
    let block_range = BlockRangeFetcher::new(Arc::clone(&store))
        .with_suffix_len(512)
        .with_coalesce_gap(0)
        .with_whole_object_threshold(0)
        .with_projection_break_even_bytes(Some(0));
    LogSegmentFetcher::new(store)
        .with_block_range(block_range)
        .with_block_range_threshold(0)
}

fn provider(
    store: &Arc<dyn ObjectStoreBackend>,
    snapshot: &Snapshot,
    phase: &PhaseAccounting,
) -> LogsTableProvider {
    LogsTableProvider::new(
        snapshot.clone(),
        TenantHash(TENANT),
        fetcher(Arc::clone(store)),
        phase.clone(),
    )
}

/// Every entry's re-fetch figures sit inside its own GET figures.
fn assert_refetch_within_gets(snap: &PhaseAccountingSnapshot) {
    for phase in QueryPhase::ALL {
        let gets = snap.phase(phase);
        assert!(
            snap.refetch.phase_bytes(phase) <= gets.s3_bytes(AccountedOp::Get),
            "{} refetch bytes {} above its GET bytes {}",
            phase.name(),
            snap.refetch.phase_bytes(phase),
            gets.s3_bytes(AccountedOp::Get)
        );
        assert!(
            snap.refetch.phase_gets(phase) <= gets.s3_requests(AccountedOp::Get),
            "{} refetch GETs {} above its GETs {}",
            phase.name(),
            snap.refetch.phase_gets(phase),
            gets.s3_requests(AccountedOp::Get)
        );
    }
}

/// `(GETs, wire bytes, re-fetch GETs, re-fetch bytes)` of each entry, in
/// [`QueryPhase::ALL`] order.
fn per_entry(snap: &PhaseAccountingSnapshot) -> Vec<(u64, u64, u64, u64)> {
    QueryPhase::ALL
        .iter()
        .map(|p| {
            let a = snap.phase(*p);
            (
                a.s3_requests(AccountedOp::Get),
                a.s3_bytes(AccountedOp::Get),
                snap.refetch.phase_gets(*p),
                snap.refetch.phase_bytes(*p),
            )
        })
        .collect()
}

fn causes(snap: &PhaseAccountingSnapshot) -> [u64; 3] {
    RefetchCause::ALL.map(|c| snap.refetch.cause_bytes(c))
}

/// A `ts >= 3` scan leaves the fast path (the object is not contained in the
/// window), so the partition plans the object and then opens it. The plan
/// pass's GETs are counted on the plan handle and the open's on the scan
/// handle, and the open, with no read cache, reads again bytes the plan read:
/// those re-fetches are the scan entry's, `otherPhase`. The open's suffix
/// probe and directory reads carry the probe wire-byte label, and none of
/// their re-fetch lands on the probe entry, whose handle counted no GET. The
/// figures are this fixture's exact ones: the plan's six GETs re-read 248
/// bytes of its own once (`samePartition`), and all five of the open's GETs
/// re-read the plan's bytes, every byte the open reads. The scan projects
/// `body` alone, so it reads `ts` on demand: the window holds blocks 3 to 11
/// whole, and the open reads none of their `ts` pages: 3,745 bytes against
/// 3,757 for a scan reading `ts`. The 12 bytes are those 9 bytes of `ts`
/// pages ([`ts_page_bytes`]) and 3 bytes of holes the L0 four-run bridge
/// covered in the `ts` reading fetch and no longer needs to.
///
/// Fails against charging each GET by its read label (the probe entry reports
/// re-fetches with zero GETs, and the scan entry's figures drop).
#[tokio::test]
async fn a_planned_open_refetches_the_plans_bytes_on_the_scan_entry() {
    let (store, snapshot) = fixture().await;
    let phase = PhaseAccounting::new();
    let provider = provider(&store, &snapshot, &phase);
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let filters: Vec<Expr> =
        vec![col("ts").gt_eq(lit(ScalarValue::TimestampNanosecond(Some(3), None)))];
    let plan = TableProvider::scan(
        &provider,
        &ctx.state(),
        Some(&vec![LOG_COL_BODY]),
        &filters,
        None,
    )
    .await
    .expect("scan");
    let batches = collect(plan, Arc::new(TaskContext::default()))
        .await
        .expect("collect");
    assert_eq!(
        batches.iter().map(|b| b.num_rows()).sum::<usize>(),
        BLOCKS - 3
    );

    let scan_bytes = 3_745;
    assert_eq!(ts_page_bytes(&store, &snapshot, 3).await, 9);
    let snap = phase.snapshot();
    assert_refetch_within_gets(&snap);
    // resolve, plan, probe, scan, keyIndex, fetch.
    assert_eq!(
        per_entry(&snap),
        vec![
            (0, 0, 0, 0),
            (6, 4_267, 1, 248),
            (0, 0, 0, 0),
            (5, scan_bytes, 5, scan_bytes),
            (0, 0, 0, 0),
            (0, 0, 0, 0),
        ]
    );
    assert_eq!(causes(&snap), [scan_bytes, 0, 248]);
    assert_eq!(snap.refetch.unattributed_gets, 0);
}

/// Two scans of one statement over the same object (`UNION ALL` of two
/// tables over one snapshot), one partition each, on the whole-segment fast
/// path. Each scan's open issues the same three GETs, two of which re-read
/// bytes its own first GET read: 994 bytes, `samePartition`, on the first
/// scan. The second scan's partition 0 re-reads every byte the first scan's
/// partition 0 read, and those are `otherPartition`, not `samePartition`:
/// partition 0 of another scan is another partition.
///
/// Fails against keying the partition by its index alone (the second scan's
/// re-fetches are reported `samePartition`).
#[tokio::test]
async fn partition_zero_of_two_scans_is_two_partitions() {
    let (store, snapshot) = fixture().await;
    let phase = PhaseAccounting::new();
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    ctx.register_table("a", Arc::new(provider(&store, &snapshot, &phase)))
        .expect("register a");
    ctx.register_table("b", Arc::new(provider(&store, &snapshot, &phase)))
        .expect("register b");
    let batches = ctx
        .sql("SELECT body FROM a UNION ALL SELECT body FROM b")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("collect");
    assert_eq!(
        batches.iter().map(|b| b.num_rows()).sum::<usize>(),
        2 * BLOCKS
    );

    let snap = phase.snapshot();
    assert_refetch_within_gets(&snap);
    let scan = snap.phase(QueryPhase::Scan);
    let one_scan_bytes = scan.s3_bytes(AccountedOp::Get) / 2;
    assert_eq!(scan.s3_requests(AccountedOp::Get), 6);
    assert_eq!(one_scan_bytes, 7_346);
    assert_eq!(snap.refetch.phase_gets(QueryPhase::Scan), 2 + 3);
    assert_eq!(
        snap.refetch.phase_bytes(QueryPhase::Scan),
        994 + one_scan_bytes
    );
    assert_eq!(causes(&snap), [0, one_scan_bytes, 994]);
    assert_eq!(snap.refetch.unattributed_gets, 0);
}
