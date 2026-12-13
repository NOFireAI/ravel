//! Integration tests for issue #693 part 3 deliverable 2: a [`footer::LogFooter`]
//! read once by the plan phase ([`LogSegmentFetcher::plan_segment`]'s fast path)
//! is carried into each per-partition subset open so the open reuses it and skips
//! its own etag-establishing suffix probe.
//!
//! Two properties:
//!
//! 1. Footer carried -> the subset open issues NO suffix probe (the plan's is the
//!    only one); footer omitted -> it probes again. Measured on an un-cached
//!    fetcher so the probe is a real store GET either way (a cache would coalesce
//!    the second probe onto the first and hide the difference the way a
//!    non-evicting fixture always does; the point here is the request the fetcher
//!    ISSUES, not what a cache absorbs).
//! 2. The footer-carried open still pins the etag on its first live section/block
//!    GET, so an object replaced mid-sequence surfaces the typed
//!    [`LogFetchError::EtagChanged`] rather than assembling bytes from two object
//!    states -- fail-closed, never mixed rows.
//!
//! ADR-5009 decision 1 adds a third: a `has_word`-only plan
//! ([`LogSegmentFetcher::plan_segment_keyed`]) reads no BLOCKS byte and
//! carries its footer, directories and tail bytes
//! ([`ravel_query::CarriedPlanSections`]), and a subset open handed all three
//! reads nothing outside BLOCKS. Before, that statement's plan read the object
//! through the fallback and carried no footer.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use ravel_catalog::{SegmentLevel, SegmentRef};
use ravel_logseg::footer::{self, kind};
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{
    AttrValue, ColumnSelection, FieldSel, LogRecord, Predicate, RlogConfig, RlogWriter,
    stream_attrs_bytes,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, Etag, GetOutcome, GetRange, ListPage, ObjectMeta,
    ObjectStoreBackend, PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_query::{
    BlockRangeFetcher, KeyEquals, LogQuery, LogSegmentFetcher, ProbePhase, StreamAttrEquals,
};
use ravel_types::TenantHash;
use ravel_types::accounting::QueryAccounting;
use uuid::Uuid;

const TENANT: TenantHash = TenantHash([7u8; 16]);
const CONTENT_HASH: [u8; 32] = [9u8; 32];
const KEY: &str = "logs/seg.rlog";
/// Records, one block each, so the object carries this many blocks.
const N: usize = 6;

fn identity() -> ObjectIdentity {
    ObjectIdentity {
        tenant_hash: [7u8; 16],
        shard: 0,
        writer_id: [2u8; 16],
        writer_epoch: 1,
        writer_seq: 1,
    }
}

fn record(ts: i64) -> LogRecord {
    let resource = vec![(
        "service.name".to_string(),
        AttrValue::Str("svc".to_string()),
    )];
    LogRecord {
        stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1.0", &[]),
        stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
        ts_ns: ts,
        observed_ts_ns: ts,
        severity_num: 9,
        severity_text: "INFO".into(),
        body: format!("request {ts} ok"),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: Vec::new(),
    }
}

fn build_object() -> Vec<u8> {
    let mut w = RlogWriter::new(one_record_cfg(), identity());
    for ts in 0..N as i64 {
        w.push(record(ts)).expect("push");
    }
    w.finish().expect("finish")
}

fn one_record_cfg() -> RlogConfig {
    RlogConfig {
        block_target_records: 1,
        ..RlogConfig::default()
    }
}

/// A second key in the same tenant, for the carry-pairing test below.
const OTHER_KEY: &str = "logs/other.rlog";

/// The same `N` records as [`build_object`], written as ONE block instead of
/// `N`. Same tenant and same schema, so its bytes and [`build_object`]'s decode
/// under each other's `SegmentRef`; the block shape is what tells the two apart,
/// so reading the wrong one shows up as a row count rather than an error.
fn build_other_object() -> Vec<u8> {
    let cfg = RlogConfig {
        block_target_records: N,
        ..RlogConfig::default()
    };
    let mut w = RlogWriter::new(cfg, identity());
    for ts in 0..N as i64 {
        w.push(record(ts)).expect("push");
    }
    w.finish().expect("finish")
}

/// [`seg_ref`] for [`build_other_object`]: same tenant and window, different key.
fn other_seg_ref(size: u64) -> SegmentRef {
    SegmentRef {
        data_object_key: OTHER_KEY.to_string(),
        ..seg_ref(size)
    }
}

fn seg_ref(size: u64) -> SegmentRef {
    SegmentRef {
        data_object_key: KEY.to_string(),
        object_size: size,
        min_event_ts_ns: 0,
        max_event_ts_ns: (N - 1) as i64,
        ingest_hour_bucket: 0,
        sample_count: N as u64,
        series_count: 0,
        shard: 0,
        content_hash: CONTENT_HASH,
        writer_id: Uuid::from_u128(1),
        writer_epoch: 1,
        writer_seq: 1,
        created_unix_ns: 0,
        level: SegmentLevel::L0,
        segment_format_version: u32::from(ravel_logseg::footer::VERSION),
        declared_column_stats: Default::default(),
    }
}

/// Bytes after the BLOCKS section (SKIP_IDX/BLOOM/POSTINGS then footer/trailer):
/// a probe suffix of exactly this length covers the whole tail (footer parses
/// with no range chase) yet reaches no block byte, so the block reads are real
/// byte-range GETs.
fn tail_len(bytes: &[u8]) -> u64 {
    let f = footer::open(bytes).expect("footer");
    let b = f.section(kind::BLOCKS).expect("BLOCKS");
    bytes.len() as u64 - (b.offset + b.len)
}

/// Absolute end of the BLOCKS section: block GETs start below this, every tail
/// section (SKIP_IDX/BLOOM/POSTINGS) at or above it.
fn blocks_end(bytes: &[u8]) -> u64 {
    let f = footer::open(bytes).expect("footer");
    let b = f.section(kind::BLOCKS).expect("BLOCKS");
    b.offset + b.len
}

/// An un-cached fetcher forced onto the ranged path (threshold 0), with the probe
/// sized to the tail and the coverage crossover disabled, so a footer-carried
/// open genuinely range-fetches SKIP_IDX and the blocks rather than reading the
/// whole object.
fn ranged_fetcher(store: Arc<dyn ObjectStoreBackend>, tail: u64) -> LogSegmentFetcher {
    LogSegmentFetcher::new(Arc::clone(&store))
        .with_block_range(
            BlockRangeFetcher::new(store)
                .with_suffix_len(tail)
                .with_whole_object_threshold(0)
                .with_coverage_threshold(2.0)
                .with_coalesce_gap(0),
        )
        .with_block_range_threshold(0)
}

// ---- shape-counting store ------------------------------------------------

struct SuffixCountingStore {
    inner: Arc<MemoryStore>,
    suffix: AtomicU64,
}

impl SuffixCountingStore {
    fn new(inner: Arc<MemoryStore>) -> Arc<Self> {
        Arc::new(SuffixCountingStore {
            inner,
            suffix: AtomicU64::new(0),
        })
    }
    fn suffix_gets(&self) -> u64 {
        self.suffix.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl ObjectStoreBackend for SuffixCountingStore {
    async fn put(
        &self,
        key: &str,
        data: bytes::Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }
    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        if matches!(range, GetRange::Suffix(_)) {
            self.suffix.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.get(key, range).await
    }
    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.inner.head(key).await
    }
    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.inner.list(prefix, page).await
    }
    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.inner.list_delimited(prefix).await
    }
    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            multipart: false,
            ..self.inner.capabilities()
        }
    }
}

/// Swaps the etag of any `Range` GET that starts BELOW `blocks_end` (the front
/// directory sections and the candidate blocks), so the footer-carried open's
/// first live GET (SKIP_IDX, at or above `blocks_end`) pins one etag and a later
/// front-section/block GET reports a different one -- the mid-sequence
/// replacement the pin must catch.
struct EtagSwapStore {
    inner: Arc<MemoryStore>,
    blocks_end: u64,
}

#[async_trait]
impl ObjectStoreBackend for EtagSwapStore {
    async fn put(
        &self,
        key: &str,
        data: bytes::Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }
    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        let mut got = self.inner.get(key, range).await?;
        if let GetRange::Range(start, _) = range
            && start < self.blocks_end
        {
            got.etag = Etag("swapped-mid-sequence".to_string());
        }
        Ok(got)
    }
    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.inner.head(key).await
    }
    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.inner.list(prefix, page).await
    }
    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.inner.list_delimited(prefix).await
    }
    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            multipart: false,
            ..self.inner.capabilities()
        }
    }
}

async fn store_with_object(bytes: Vec<u8>) -> Arc<MemoryStore> {
    let store = Arc::new(MemoryStore::new());
    store
        .put(KEY, bytes::Bytes::from(bytes), PutOptions::default())
        .await
        .expect("put");
    store
}

/// Plan the segment (one suffix probe), then a footer-carried subset open issues
/// NONE, so the whole statement pays exactly one suffix probe -- the plan's.
/// Omitting the footer probes again, for two. Rows are identical either way.
#[tokio::test]
async fn footer_carried_subset_open_skips_the_probe() {
    let bytes = build_object();
    let total = bytes.len() as u64;
    let tail = tail_len(&bytes);
    let seg = seg_ref(total);
    let query = LogQuery::new(i64::MIN, i64::MAX);
    let indices: Vec<usize> = (0..N).collect();

    // Footer carried: plan probe (1) + subset open (0) = 1 total.
    let counting = SuffixCountingStore::new(store_with_object(bytes.clone()).await);
    let store: Arc<dyn ObjectStoreBackend> = Arc::clone(&counting) as Arc<dyn ObjectStoreBackend>;
    let fetcher = ranged_fetcher(store, tail);
    let acc = QueryAccounting::new();
    let (survivors, _dirs, _stats, footer, _whole_object) = fetcher
        .plan_segment(&seg, TENANT, &query, &acc)
        .await
        .expect("plan")
        .expect("relevant");
    assert_eq!(survivors.len(), N, "every block survives the full window");
    let footer = footer.expect("the fast plan path carries a footer");
    assert_eq!(
        counting.suffix_gets(),
        1,
        "the plan phase issues exactly one suffix probe"
    );
    let mut scan = fetcher
        .scan_accounted_with_tenant_subset(
            &seg,
            TENANT,
            &query,
            &ColumnSelection::all(),
            &indices,
            Some(&footer),
            None,
            ProbePhase::Scan,
            &acc,
        )
        .await
        .expect("subset scan")
        .expect("relevant");
    let mut rows_with_footer = 0usize;
    while let Some(block) = scan.next_block().expect("decode") {
        rows_with_footer += block.len();
    }
    assert_eq!(
        counting.suffix_gets(),
        1,
        "a footer-carried open issues no suffix probe of its own: total stays 1"
    );

    // Footer omitted (the red control): the open probes again, for two total.
    let counting2 = SuffixCountingStore::new(store_with_object(bytes).await);
    let store2: Arc<dyn ObjectStoreBackend> = Arc::clone(&counting2) as Arc<dyn ObjectStoreBackend>;
    let fetcher2 = ranged_fetcher(store2, tail);
    let acc2 = QueryAccounting::new();
    let _ = fetcher2
        .plan_segment(&seg, TENANT, &query, &acc2)
        .await
        .expect("plan")
        .expect("relevant");
    let mut scan2 = fetcher2
        .scan_accounted_with_tenant_subset(
            &seg,
            TENANT,
            &query,
            &ColumnSelection::all(),
            &indices,
            None,
            None,
            ProbePhase::Scan,
            &acc2,
        )
        .await
        .expect("subset scan")
        .expect("relevant");
    let mut rows_no_footer = 0usize;
    while let Some(block) = scan2.next_block().expect("decode") {
        rows_no_footer += block.len();
    }
    assert_eq!(
        counting2.suffix_gets(),
        2,
        "omitting the footer makes the open re-probe: plan probe + open probe"
    );
    assert_eq!(
        rows_with_footer, rows_no_footer,
        "carrying the footer changes the read shape, never the rows"
    );
    assert_eq!(rows_with_footer, N, "all blocks decoded");
}

/// A footer-carried open still fails closed on a mid-sequence object
/// replacement: its first live GET pins the etag, and a later GET reporting a
/// different one surfaces [`LogFetchError::EtagChanged`] rather than mixing
/// bytes from two object states.
#[tokio::test]
async fn footer_carried_open_still_catches_an_etag_change() {
    let bytes = build_object();
    let total = bytes.len() as u64;
    let tail = tail_len(&bytes);
    let end = blocks_end(&bytes);
    let seg = seg_ref(total);
    let query = LogQuery::new(i64::MIN, i64::MAX);
    let indices: Vec<usize> = (0..N).collect();

    // Plan on a clean store to obtain the footer.
    let base = store_with_object(bytes).await;
    let plan_fetcher = ranged_fetcher(Arc::clone(&base) as Arc<dyn ObjectStoreBackend>, tail);
    let acc = QueryAccounting::new();
    let (_survivors, _dirs, _stats, footer, _whole_object) = plan_fetcher
        .plan_segment(&seg, TENANT, &query, &acc)
        .await
        .expect("plan")
        .expect("relevant");
    let footer = footer.expect("the fast plan path carries a footer");

    // Now the scan runs against a store that swaps the etag on the front-section
    // and block GETs, simulating a replacement after the SKIP_IDX GET pinned the
    // etag.
    let swap = Arc::new(EtagSwapStore {
        inner: base,
        blocks_end: end,
    });
    let store: Arc<dyn ObjectStoreBackend> = swap;
    let fetcher = ranged_fetcher(store, tail);
    let result = fetcher
        .scan_accounted_with_tenant_subset(
            &seg,
            TENANT,
            &query,
            &ColumnSelection::all(),
            &indices,
            Some(&footer),
            None,
            ProbePhase::Scan,
            &QueryAccounting::new(),
        )
        .await;
    let err = result.err().map(|e| e.to_string());
    assert!(
        matches!(&err, Some(m) if m.contains("etag changed")),
        "a footer-carried open must catch a mid-sequence etag change, got {err:?}"
    );
}

/// A [`CarriedWholeObject`] is bound to the object and tenant its plan read
/// fetched, and a read that supplies it for anything else is refused before the
/// bytes are decoded (issue #835 review).
///
/// The carry branch answers from the carried bytes without consulting the
/// supplied `SegmentRef` at all, so without the guard this is not an error at
/// all: both fixtures are valid RLOG objects in one tenant, so the wrong bytes
/// decode happily and the scan returns the wrong object's rows. That is what
/// the row-count assertion pins. The two objects hold the same `N` records in
/// different block shapes -- `N` blocks of one row against one block of `N` --
/// so selecting block 0 of the intended object yields `N` rows and block 0 of
/// the carried one yields exactly 1.
#[tokio::test]
async fn a_carried_whole_object_is_refused_for_another_segment_or_tenant() {
    let carried_bytes = build_object();
    let target_bytes = build_other_object();
    let carried_seg = seg_ref(carried_bytes.len() as u64);
    let target_seg = other_seg_ref(target_bytes.len() as u64);
    let query = LogQuery::new(i64::MIN, i64::MAX);

    let store = Arc::new(MemoryStore::new());
    for (key, bytes) in [
        (KEY, carried_bytes.clone()),
        (OTHER_KEY, target_bytes.clone()),
    ] {
        store
            .put(key, bytes::Bytes::from(bytes), PutOptions::default())
            .await
            .expect("put");
    }
    let fetcher = LogSegmentFetcher::new(Arc::clone(&store) as Arc<dyn ObjectStoreBackend>);
    let acc = QueryAccounting::new();

    // The carry under test, produced by a real plan read of `carried_seg`.
    let (_survivors, _dirs, _stats, _footer, carry) = fetcher
        .plan_segment(&carried_seg, TENANT, &query, &acc)
        .await
        .expect("plan")
        .expect("relevant");
    let carry = carry.expect(
        "a below-threshold plan read carries its whole object; without one this test is vacuous",
    );

    // Wrong segment, right tenant. Both objects decode, so the guard is the only
    // thing standing between this call and the wrong object's rows.
    let refused = fetcher
        .scan_accounted_with_tenant_subset(
            &target_seg,
            TENANT,
            &query,
            &ColumnSelection::all(),
            &[0],
            None,
            Some(carry.clone()),
            ProbePhase::Scan,
            &acc,
        )
        .await;
    let err = match refused {
        Err(e) => e,
        Ok(ok) => {
            let mut leaked = 0usize;
            let mut s = ok.expect("relevant");
            while let Some(b) = s.next_block().expect("decode") {
                leaked += b.len();
            }
            panic!(
                "a carry from {KEY} was decoded for a read of {OTHER_KEY} and returned \
                 {leaked} row(s) of the wrong object instead of being refused"
            );
        }
    };
    assert!(
        matches!(
            &err,
            ravel_query::LogFetchError::CarryMismatch { key, carried_key, .. }
                if key == OTHER_KEY && carried_key == KEY
        ),
        "expected CarryMismatch naming both objects, got {err:?}"
    );

    // Right segment, wrong tenant. The key matches, so only the tenant check
    // can refuse this one.
    let other_tenant = TenantHash([8u8; 16]);
    let refused = fetcher
        .scan_accounted_with_tenant_subset(
            &carried_seg,
            other_tenant,
            &query,
            &ColumnSelection::all(),
            &[0],
            None,
            Some(carry.clone()),
            ProbePhase::Scan,
            &acc,
        )
        .await;
    let Err(err) = refused else {
        panic!("a carry fetched for another tenant must be refused, not decoded");
    };
    assert!(
        matches!(
            &err,
            ravel_query::LogFetchError::CarryMismatch { tenant, carried_tenant, .. }
                if *tenant == other_tenant && *carried_tenant == TENANT
        ),
        "expected CarryMismatch naming both tenants, got {err:?}"
    );

    // The matching pairing still works, and the guard costs it nothing.
    let mut scan = fetcher
        .scan_accounted_with_tenant_subset(
            &carried_seg,
            TENANT,
            &query,
            &ColumnSelection::all(),
            &[0],
            None,
            Some(carry),
            ProbePhase::Scan,
            &acc,
        )
        .await
        .expect("the carry's own segment and tenant are accepted")
        .expect("relevant");
    let mut carried_rows = 0usize;
    while let Some(block) = scan.next_block().expect("decode") {
        carried_rows += block.len();
    }
    assert_eq!(
        carried_rows, 1,
        "block 0 of the carried object holds exactly one row"
    );

    // The row count the refused call would have returned had it decoded the
    // carried bytes, against what its own object actually holds. They differ,
    // so a dropped guard returns wrong rows rather than an error.
    let mut target_scan = fetcher
        .scan_accounted_with_tenant_subset(
            &target_seg,
            TENANT,
            &query,
            &ColumnSelection::all(),
            &[0],
            None,
            None,
            ProbePhase::Scan,
            &acc,
        )
        .await
        .expect("target scan")
        .expect("relevant");
    let mut target_rows = 0usize;
    while let Some(block) = target_scan.next_block().expect("decode") {
        target_rows += block.len();
    }
    assert_eq!(
        target_rows, N,
        "block 0 of the intended object holds all N rows"
    );
    assert_ne!(
        carried_rows, target_rows,
        "the fixtures must disagree on row count, or the guard's absence would be invisible"
    );
}

/// Records every GET as `(start, end)`, a suffix resolved to its absolute
/// range.
struct RangeRecordingStore {
    inner: Arc<MemoryStore>,
    gets: Mutex<Vec<(u64, u64)>>,
}

impl RangeRecordingStore {
    fn take(&self) -> Vec<(u64, u64)> {
        std::mem::take(&mut *self.gets.lock().expect("gets"))
    }
}

#[async_trait]
impl ObjectStoreBackend for RangeRecordingStore {
    async fn put(
        &self,
        key: &str,
        data: bytes::Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }
    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        let got = self.inner.get(key, range).await?;
        let len = got.data.len() as u64;
        let extent = match range {
            GetRange::Full => (0, got.total_size),
            GetRange::Range(s, e) => (s, e),
            GetRange::Suffix(_) => (got.total_size - len, got.total_size),
        };
        self.gets.lock().expect("gets").push(extent);
        Ok(got)
    }
    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.inner.head(key).await
    }
    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.inner.list(prefix, page).await
    }
    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.inner.list_delimited(prefix).await
    }
    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            multipart: false,
            ..self.inner.capabilities()
        }
    }
}

/// ADR-5009 decision 1: a `has_word`-only plan of an object above the
/// whole-object bound reads only the tail (the probe holds SKIP_IDX, PAGE_DIR,
/// BLOOM and the footer here), names the reader's own survivors, and carries
/// its footer, directories and tail bytes. A subset open handed all three
/// reads only BLOCKS; handed the footer and directories without the tail
/// bytes, it reads the tail again (the footer and trailer, and BLOOM).
#[tokio::test]
async fn has_word_plan_carries_its_tail_into_the_scan() {
    let bytes = build_object();
    let total = bytes.len() as u64;
    let tail = tail_len(&bytes);
    let end = blocks_end(&bytes);
    let seg = seg_ref(total);
    // `request 3 ok` is block 3's body alone.
    let query = LogQuery::new(i64::MIN, i64::MAX).with_content(Predicate::HasWord {
        field: FieldSel::Body,
        word: "3".to_string(),
    });
    assert!(query.plan_has_word_only());

    let recording = Arc::new(RangeRecordingStore {
        inner: store_with_object(bytes).await,
        gets: Mutex::new(Vec::new()),
    });
    let store: Arc<dyn ObjectStoreBackend> = Arc::clone(&recording) as Arc<dyn ObjectStoreBackend>;
    let fetcher = ranged_fetcher(store, tail);
    assert!(fetcher.plans_from_blooms(&seg, &query));
    let acc = QueryAccounting::new();

    let keyed = fetcher
        .plan_segment_keyed(&seg, TENANT, &query, &acc, &acc)
        .await
        .expect("plan");
    let plan_gets = recording.take();
    assert_eq!(
        plan_gets,
        vec![(total - tail, total)],
        "the plan reads the tail probe and nothing else"
    );
    let (survivors, dirs, stats, footer, whole) = keyed.plan.expect("relevant");
    let footer = footer.expect("the plan carries its footer");
    assert!(
        whole.is_none(),
        "no whole object is read, so none is carried"
    );
    assert_eq!(keyed.key_blocks, None);
    let sections = fetcher
        .reserve_carried_sections(keyed.sections.expect("the plan offers its tail bytes"))
        .expect("an unlimited budget keeps them");
    assert_eq!(sections.byte_len(), tail, "the carried tail is the probe");
    assert_eq!(survivors, vec![3], "bloom leaves the one matching block");
    assert_eq!(
        (stats.blocks_total, stats.blocks_after_bloom),
        (N as u32, 1)
    );

    // The reference: the whole-object route on the same object names the same
    // survivors.
    let (reference, ..) = fetcher
        .plan_segment(&seg, TENANT, &query, &acc)
        .await
        .expect("plan")
        .expect("relevant");
    assert_eq!(survivors, reference);
    recording.take();

    let mut rows = Vec::new();
    for carried in [Some(&sections), None] {
        let mut scan = fetcher
            .scan_accounted_with_tenant_subset_carried(
                &seg,
                TENANT,
                &query,
                &ColumnSelection::all(),
                &survivors,
                &survivors,
                Some(&footer),
                carried,
                None,
                Some(&dirs),
                &acc,
            )
            .await
            .expect("subset scan")
            .expect("relevant");
        let mut n = 0usize;
        while let Some(block) = scan.next_block().expect("decode") {
            n += block.len();
        }
        rows.push(n);
        let gets = recording.take();
        let outside: Vec<_> = gets.iter().filter(|(s, _)| *s >= end).collect();
        if carried.is_some() {
            assert!(!gets.is_empty(), "the scan reads the surviving block");
            assert!(
                outside.is_empty(),
                "with the carried tail the scan reads only BLOCKS: {gets:?}"
            );
        } else {
            assert_eq!(
                outside.len(),
                2,
                "without it the scan reads the footer and trailer and BLOOM: {gets:?}"
            );
        }
    }
    assert_eq!(rows, vec![1, 1], "one matching row either way");
}

/// ADR-5009 decision 3: an OR of `has_word` on the body, pushed as one
/// `AnyHasWord`, takes the same bloom-guided plan as `HasWord`. The plan reads
/// the tail probe alone, places BLOOM, and keeps exactly the blocks holding
/// one of the words.
#[tokio::test]
async fn any_has_word_plan_reads_only_the_tail() {
    let bytes = build_object();
    let total = bytes.len() as u64;
    let tail = tail_len(&bytes);
    let seg = seg_ref(total);
    // `request 2 ok` and `request 4 ok` are blocks 2 and 4's bodies alone.
    let query = LogQuery::new(i64::MIN, i64::MAX).with_content(Predicate::AnyHasWord {
        field: FieldSel::Body,
        words: vec!["2".to_string(), "4".to_string(), "absent".to_string()],
    });
    assert!(query.plan_has_word_only());

    let recording = Arc::new(RangeRecordingStore {
        inner: store_with_object(bytes).await,
        gets: Mutex::new(Vec::new()),
    });
    let store: Arc<dyn ObjectStoreBackend> = Arc::clone(&recording) as Arc<dyn ObjectStoreBackend>;
    let fetcher = ranged_fetcher(store, tail);
    assert!(fetcher.plans_from_blooms(&seg, &query));
    let acc = QueryAccounting::new();
    let keyed = fetcher
        .plan_segment_keyed(&seg, TENANT, &query, &acc, &acc)
        .await
        .expect("plan");
    assert_eq!(
        recording.take(),
        vec![(total - tail, total)],
        "the plan reads the tail probe and nothing else"
    );
    let (survivors, _dirs, stats, _footer, whole) = keyed.plan.expect("relevant");
    assert!(whole.is_none(), "no whole object is read");
    assert_eq!(
        survivors,
        vec![2, 4],
        "bloom keeps the blocks holding a word"
    );
    assert_eq!(
        (stats.blocks_total, stats.blocks_after_bloom),
        (N as u32, 2)
    );

    // An `AnyHasWord` on an attribute is not `has_word`-only.
    let attr = LogQuery::new(i64::MIN, i64::MAX).with_content(Predicate::AnyHasWord {
        field: FieldSel::Attr("k".to_string()),
        words: vec!["2".to_string()],
    });
    assert!(!attr.plan_has_word_only());
}

/// ADR-5009 decision 1, 2026-12-13 amendment: a `has_word` arm with a KEY_IDX
/// arm on an object with no KEY_IDX section (a probe that prunes nothing)
/// plans from the tail alone, unrestricted, and offers its tail bytes, where
/// it used to read the object whole.
#[tokio::test]
async fn has_word_with_an_unpruning_key_arm_plans_from_the_tail() {
    let bytes = build_object();
    let total = bytes.len() as u64;
    let tail = tail_len(&bytes);
    let seg = seg_ref(total);
    let recording = Arc::new(RangeRecordingStore {
        inner: store_with_object(bytes).await,
        gets: Mutex::new(Vec::new()),
    });
    let store: Arc<dyn ObjectStoreBackend> = Arc::clone(&recording) as Arc<dyn ObjectStoreBackend>;
    let fetcher = ranged_fetcher(store, tail);
    let query = LogQuery::new(i64::MIN, i64::MAX)
        .with_content(Predicate::HasWord {
            field: FieldSel::Body,
            word: "3".to_string(),
        })
        .with_key_equals(KeyEquals::new(
            "trace_id",
            ravel_codec::key_idx::KeyType::Id16,
            [7u8; 8],
        ));
    assert!(query.plan_from_tail_sections());
    assert!(fetcher.plans_from_blooms(&seg, &query));
    let acc = QueryAccounting::new();
    let keyed = fetcher
        .plan_segment_keyed(&seg, TENANT, &query, &acc, &acc)
        .await
        .expect("plan");
    assert_eq!(
        recording.take(),
        vec![(total - tail, total)],
        "the plan reads the tail probe and nothing else"
    );
    assert_eq!(keyed.key_blocks, None, "the probe restricts nothing");
    assert!(keyed.sections.is_some(), "the plan offers its tail bytes");
    let (survivors, _dirs, _stats, footer, whole) = keyed.plan.expect("relevant");
    assert!(footer.is_some() && whole.is_none());
    assert_eq!(survivors, vec![3]);
}

/// ADR-5009 decision 1, 2026-12-13 amendment: a `has_word` arm with a
/// stream-attribute equality plans from the tail alone, as `has_word` alone
/// does. The SQL logs scan pushes no stream-attribute arm, so this is the
/// fetcher's own surface. The plan names the whole-object route's survivors:
/// block 3 when the stream matches, none when no stream does.
#[tokio::test]
async fn has_word_with_a_stream_attribute_plans_from_the_tail() {
    let bytes = build_object();
    let total = bytes.len() as u64;
    let tail = tail_len(&bytes);
    let seg = seg_ref(total);
    let recording = Arc::new(RangeRecordingStore {
        inner: store_with_object(bytes).await,
        gets: Mutex::new(Vec::new()),
    });
    let store: Arc<dyn ObjectStoreBackend> = Arc::clone(&recording) as Arc<dyn ObjectStoreBackend>;
    let fetcher = ranged_fetcher(store, tail);
    let acc = QueryAccounting::new();
    for (service, expected) in [("svc", vec![3usize]), ("other", vec![])] {
        let query = LogQuery::new(i64::MIN, i64::MAX)
            .with_content(Predicate::HasWord {
                field: FieldSel::Body,
                word: "3".to_string(),
            })
            .with_stream_attr(StreamAttrEquals::new(
                "service.name",
                AttrValue::Str(service.to_string()),
            ));
        assert!(!query.plan_has_word_only(), "{service}");
        assert!(query.plan_from_tail_sections(), "{service}");
        assert!(fetcher.plans_from_blooms(&seg, &query), "{service}");
        let keyed = fetcher
            .plan_segment_keyed(&seg, TENANT, &query, &acc, &acc)
            .await
            .expect("plan");
        assert_eq!(
            recording.take(),
            vec![(total - tail, total)],
            "{service}: the plan reads the tail probe and nothing else"
        );
        let (survivors, _dirs, _stats, footer, whole) = keyed.plan.expect("relevant");
        assert!(footer.is_some() && whole.is_none(), "{service}");
        assert_eq!(survivors, expected, "{service}");
        let (reference, ..) = fetcher
            .plan_segment(&seg, TENANT, &query, &acc)
            .await
            .expect("plan")
            .expect("relevant");
        recording.take();
        assert_eq!(survivors, reference, "{service}: the whole-object route's");
    }
}

/// [`ravel_query::CarriedPlanSections`] is bound to the object and tenant its
/// plan read fetched: a subset open handed them for another object or tenant
/// is refused before it places a byte.
#[tokio::test]
async fn carried_plan_sections_are_refused_for_another_segment_or_tenant() {
    let carried_bytes = build_object();
    let target_bytes = build_other_object();
    let tail = tail_len(&carried_bytes);
    let carried_seg = seg_ref(carried_bytes.len() as u64);
    let target_seg = other_seg_ref(target_bytes.len() as u64);
    let query = LogQuery::new(i64::MIN, i64::MAX).with_content(Predicate::HasWord {
        field: FieldSel::Body,
        word: "3".to_string(),
    });
    let store = Arc::new(MemoryStore::new());
    for (key, bytes) in [(KEY, carried_bytes), (OTHER_KEY, target_bytes)] {
        store
            .put(key, bytes::Bytes::from(bytes), PutOptions::default())
            .await
            .expect("put");
    }
    let fetcher = ranged_fetcher(Arc::clone(&store) as Arc<dyn ObjectStoreBackend>, tail);
    let acc = QueryAccounting::new();
    let keyed = fetcher
        .plan_segment_keyed(&carried_seg, TENANT, &query, &acc, &acc)
        .await
        .expect("plan");
    let sections = fetcher
        .reserve_carried_sections(keyed.sections.expect("the plan offers its tail bytes"))
        .expect("an unlimited budget keeps them");
    let (survivors, dirs, _, footer, _) = keyed.plan.expect("relevant");
    let footer = footer.expect("footer");

    for (seg, tenant) in [(&target_seg, TENANT), (&carried_seg, TenantHash([8u8; 16]))] {
        let refused = fetcher
            .scan_accounted_with_tenant_subset_carried(
                seg,
                tenant,
                &query,
                &ColumnSelection::all(),
                &survivors,
                &survivors,
                Some(&footer),
                Some(&sections),
                None,
                Some(&dirs),
                &acc,
            )
            .await;
        assert!(
            matches!(
                &refused,
                Err(ravel_query::LogFetchError::CarryMismatch { carried_key, carried_tenant, .. })
                    if carried_key == KEY && *carried_tenant == TENANT
            ),
            "{}: expected CarryMismatch, got {:?}",
            seg.data_object_key,
            refused.as_ref().err()
        );
    }
}

/// The `has_word(body, '3')` plan of [`build_object`] through `fetcher`, its
/// offered tail bytes reserved: the survivors, directories, footer and carry.
async fn planned_has_word_3(
    fetcher: &LogSegmentFetcher,
    seg: &SegmentRef,
    query: &LogQuery,
) -> (
    Vec<usize>,
    Arc<ravel_logseg::SegmentDirectories>,
    footer::LogFooter,
    ravel_query::PlanSections,
) {
    let acc = QueryAccounting::new();
    let keyed = fetcher
        .plan_segment_keyed(seg, TENANT, query, &acc, &acc)
        .await
        .expect("plan");
    let offered = keyed.sections.expect("the plan offers its tail bytes");
    let (survivors, dirs, _, footer, _) = keyed.plan.expect("relevant");
    (survivors, dirs, footer.expect("footer"), offered)
}

fn has_word_3() -> LogQuery {
    LogQuery::new(i64::MIN, i64::MAX).with_content(Predicate::HasWord {
        field: FieldSel::Body,
        word: "3".to_string(),
    })
}

/// Two subset opens of one segment that both place the carried tail charge
/// the fetch memory budget for it once. The plan read reserves nothing for
/// its tail; reserving the carry takes exactly its length; while both opens
/// live the budget holds that length once plus the BLOCKS bytes each open
/// read, and each open charges the tail to `bytes_reused`. The carry's
/// reservation outlives the opens and is released with the carry.
///
/// Fails against an open that reserves the carried regions again (the
/// budget holds the tail three times while both opens live) and against an
/// open that does not charge them as reused (`bytes_reused` is 0).
#[tokio::test]
async fn subset_opens_share_the_carried_sections_reservation() {
    let bytes = build_object();
    let total = bytes.len() as u64;
    let tail = tail_len(&bytes);
    let end = blocks_end(&bytes);
    let seg = seg_ref(total);
    let query = has_word_3();
    let recording = Arc::new(RangeRecordingStore {
        inner: store_with_object(bytes).await,
        gets: Mutex::new(Vec::new()),
    });
    let store: Arc<dyn ObjectStoreBackend> = Arc::clone(&recording) as Arc<dyn ObjectStoreBackend>;
    let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
    let fetcher = ranged_fetcher(store, tail).with_memory_budget(Arc::clone(&budget));

    let (survivors, dirs, footer, offered) = planned_has_word_3(&fetcher, &seg, &query).await;
    assert_eq!(
        budget.reserved(),
        0,
        "the plan read reserves nothing for its tail"
    );
    let sections = fetcher
        .reserve_carried_sections(offered)
        .expect("an unlimited budget keeps them");
    assert_eq!(
        budget.reserved(),
        tail,
        "the carry reserves its length once"
    );
    recording.take();

    let all = ColumnSelection::all();
    let open = |acc| {
        fetcher.scan_accounted_with_tenant_subset_carried(
            &seg,
            TENANT,
            &query,
            &all,
            &survivors,
            &survivors,
            Some(&footer),
            Some(&sections),
            None,
            Some(&dirs),
            acc,
        )
    };
    let (acc_a, acc_b) = (QueryAccounting::new(), QueryAccounting::new());
    let (a, b) = tokio::join!(open(&acc_a), open(&acc_b));
    let mut a = a.expect("open a").expect("relevant");
    let mut b = b.expect("open b").expect("relevant");
    let gets = recording.take();
    assert!(
        !gets.is_empty() && gets.iter().all(|(_, e)| *e <= end),
        "both opens read BLOCKS and nothing else: {gets:?}"
    );
    let read: u64 = gets.iter().map(|(s, e)| e - s).sum();
    assert_eq!(
        budget.reserved(),
        tail + read,
        "the tail once, plus the BLOCKS bytes each open read"
    );
    for acc in [&acc_a, &acc_b] {
        assert_eq!(
            acc.snapshot().bytes_reused,
            tail,
            "each open reuses the tail"
        );
    }
    let mut rows = 0;
    for scan in [&mut a, &mut b] {
        while let Some(block) = scan.next_block().expect("decode") {
            rows += block.len();
        }
    }
    assert_eq!(rows, 2, "one matching row per open");
    drop((a, b));
    assert_eq!(budget.reserved(), tail, "the carry outlives the opens");
    drop(sections);
    assert_eq!(budget.reserved(), 0, "and is released with the carry");
}

/// A probe that holds the footer but not BLOOM (the probe starts where BLOOM
/// ends): the plan reads BLOOM by its own GET, and `carry_plan_sections`
/// offers it as a second region beside the probe. A scan carrying both reads
/// nothing outside BLOCKS and finds the one matching row.
///
/// Fails against carrying the probe's extents alone (the offer is the probe's
/// length, and the scan reads BLOOM again).
#[tokio::test]
async fn a_bloom_outside_the_probe_is_carried_as_its_own_region() {
    let bytes = build_object();
    let total = bytes.len() as u64;
    let end = blocks_end(&bytes);
    let f = footer::open(&bytes).expect("footer");
    let bloom = *f.section(kind::BLOOM).expect("BLOOM");
    let suffix = total - (bloom.offset + bloom.len);
    assert!(bloom.offset >= end, "BLOOM sits in the tail");
    let seg = seg_ref(total);
    let query = has_word_3();
    let recording = Arc::new(RangeRecordingStore {
        inner: store_with_object(bytes).await,
        gets: Mutex::new(Vec::new()),
    });
    let store: Arc<dyn ObjectStoreBackend> = Arc::clone(&recording) as Arc<dyn ObjectStoreBackend>;
    let fetcher = ranged_fetcher(store, suffix);

    let (survivors, dirs, footer, offered) = planned_has_word_3(&fetcher, &seg, &query).await;
    let plan_gets = recording.take();
    assert!(
        plan_gets.contains(&(total - suffix, total))
            && plan_gets.contains(&(bloom.offset, bloom.offset + bloom.len)),
        "the plan reads the probe and BLOOM: {plan_gets:?}"
    );
    assert_eq!(
        (offered.region_count(), offered.byte_len()),
        (2, suffix + bloom.len),
        "the probe and BLOOM, as two regions"
    );
    let sections = fetcher
        .reserve_carried_sections(offered)
        .expect("an unlimited budget keeps them");
    let acc = QueryAccounting::new();
    let mut scan = fetcher
        .scan_accounted_with_tenant_subset_carried(
            &seg,
            TENANT,
            &query,
            &ColumnSelection::all(),
            &survivors,
            &survivors,
            Some(&footer),
            Some(&sections),
            None,
            Some(&dirs),
            &acc,
        )
        .await
        .expect("subset scan")
        .expect("relevant");
    let mut rows = 0;
    while let Some(block) = scan.next_block().expect("decode") {
        rows += block.len();
    }
    assert_eq!(rows, 1);
    let gets = recording.take();
    assert!(
        !gets.is_empty() && gets.iter().all(|(_, e)| *e <= end),
        "the scan reads only BLOCKS: {gets:?}"
    );
}

/// With a read cache wired, the version-4 read of a footer-carried open asks
/// the cache for the probe extent unless the read already holds it. A carried
/// tail holds it, so the scan makes no cache lookup for it: no cache hit,
/// and only BLOCKS GETs. The same scan with the footer and directories but
/// no carried tail (a refused or capped carry) places the probe from the
/// cache the plan filled: one cache hit of the probe's length, and the same
/// BLOCKS GETs. Each variant runs on its own cache, so neither warms the
/// other's blocks; the plan reads the probe alone in both.
///
/// Fails against dropping the `!asm.covers` guard in `fetch_object_v4` (the
/// carried variant also takes the cache hit) and against not placing the
/// carry (the carried variant's lookup shows up the same way).
#[tokio::test]
async fn a_carried_tail_skips_the_cached_probe_placement() {
    let bytes = build_object();
    let total = bytes.len() as u64;
    let tail = tail_len(&bytes);
    let end = blocks_end(&bytes);
    let seg = seg_ref(total);
    let query = has_word_3();
    let mut block_gets = Vec::new();
    for carried in [true, false] {
        let recording = Arc::new(RangeRecordingStore {
            inner: store_with_object(bytes.clone()).await,
            gets: Mutex::new(Vec::new()),
        });
        let store: Arc<dyn ObjectStoreBackend> =
            Arc::clone(&recording) as Arc<dyn ObjectStoreBackend>;
        let cache: Arc<ravel_cache::Cache<ravel_query::CacheFetchError>> = Arc::new(
            ravel_cache::Cache::new(ravel_cache::CacheLimits::new(64 << 20, 4096, 64 << 20)),
        );
        let fetcher = ranged_fetcher(store, tail).with_cache(cache);
        let (survivors, dirs, footer, offered) = planned_has_word_3(&fetcher, &seg, &query).await;
        assert_eq!(
            recording.take(),
            vec![(total - tail, total)],
            "carried {carried}: the plan reads the probe alone"
        );
        let sections = carried.then(|| {
            fetcher
                .reserve_carried_sections(offered)
                .expect("an unlimited budget keeps them")
        });
        let acc = QueryAccounting::new();
        let mut scan = fetcher
            .scan_accounted_with_tenant_subset_carried(
                &seg,
                TENANT,
                &query,
                &ColumnSelection::all(),
                &survivors,
                &survivors,
                Some(&footer),
                sections.as_ref(),
                None,
                Some(&dirs),
                &acc,
            )
            .await
            .expect("subset scan")
            .expect("relevant");
        let mut rows = 0;
        while let Some(block) = scan.next_block().expect("decode") {
            rows += block.len();
        }
        assert_eq!(rows, 1, "carried {carried}");
        let gets = recording.take();
        assert!(
            !gets.is_empty() && gets.iter().all(|(_, e)| *e <= end),
            "carried {carried}: the scan GETs only BLOCKS: {gets:?}"
        );
        let snap = acc.snapshot();
        let expected = if carried { (0, 0, tail) } else { (1, tail, 0) };
        assert_eq!(
            (snap.cache_hits, snap.cache_bytes, snap.bytes_reused),
            expected,
            "carried {carried}: (cache hits, cache bytes, reused bytes)"
        );
        block_gets.push(gets);
    }
    assert_eq!(
        block_gets[0], block_gets[1],
        "the same BLOCKS GETs either way"
    );
}

/// Hands out every GET's bytes in an allocation of their own and keeps the
/// summed length of the allocations still alive, so a test reads how many
/// fetched bytes something it holds keeps resident. Records every GET as
/// `(start, end)` too.
struct LiveBytesStore {
    inner: Arc<MemoryStore>,
    live: Arc<AtomicU64>,
    gets: Mutex<Vec<(u64, u64)>>,
}

/// One GET's allocation: adds its length to the store's live figure while it
/// exists.
struct Tracked {
    buf: Vec<u8>,
    live: Arc<AtomicU64>,
}

impl AsRef<[u8]> for Tracked {
    fn as_ref(&self) -> &[u8] {
        &self.buf
    }
}

impl Drop for Tracked {
    fn drop(&mut self) {
        self.live.fetch_sub(self.buf.len() as u64, Ordering::SeqCst);
    }
}

#[async_trait]
impl ObjectStoreBackend for LiveBytesStore {
    async fn put(
        &self,
        key: &str,
        data: bytes::Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }
    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        let mut got = self.inner.get(key, range).await?;
        let len = got.data.len() as u64;
        let extent = match range {
            GetRange::Full => (0, got.total_size),
            GetRange::Range(s, e) => (s, e),
            GetRange::Suffix(_) => (got.total_size - len, got.total_size),
        };
        self.gets.lock().expect("gets").push(extent);
        self.live.fetch_add(len, Ordering::SeqCst);
        got.data = bytes::Bytes::from_owner(Tracked {
            buf: got.data.to_vec(),
            live: Arc::clone(&self.live),
        });
        Ok(got)
    }
    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.inner.head(key).await
    }
    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.inner.list(prefix, page).await
    }
    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.inner.list_delimited(prefix).await
    }
    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            multipart: false,
            ..self.inner.capabilities()
        }
    }
}

/// A probe that holds the footer and trailer and no section misses SKIP_IDX,
/// PAGE_DIR and BLOOM, which sit side by side, so the plan reads all three in
/// one coalesced GET. The carry offers the probe and BLOOM, and once
/// everything else the plan returned is dropped the only GET allocation it
/// keeps alive is the probe's: the run BLOOM was cut from is freed, so the
/// bytes it retains, the probe and BLOOM's own buffer, are exactly the bytes
/// it reserves.
///
/// Fails against carrying BLOOM as a slice of that run (the carry keeps the
/// whole run's SKIP_IDX and PAGE_DIR bytes alive on top of what it reserves).
#[tokio::test]
async fn a_bloom_cut_from_a_coalesced_tail_run_retains_only_its_reserved_bytes() {
    let bytes = build_object();
    let total = bytes.len() as u64;
    let f = footer::open(&bytes).expect("footer");
    let section = |k: u32| *f.section(k).unwrap_or_else(|| panic!("section {k}"));
    let (skip, page, bloom) = (
        section(kind::SKIP_IDX),
        section(kind::PAGE_DIR),
        section(kind::BLOOM),
    );
    let sections_end = f
        .sections
        .iter()
        .map(|s| s.offset + s.len)
        .max()
        .expect("sections");
    let suffix = total - sections_end;
    let run_start = skip.offset.min(page.offset).min(bloom.offset);
    let run_end = [skip, page, bloom]
        .iter()
        .map(|s| s.offset + s.len)
        .max()
        .expect("three sections");
    assert_eq!(
        run_end - run_start,
        skip.len + page.len + bloom.len,
        "SKIP_IDX, PAGE_DIR and BLOOM are contiguous"
    );
    let seg = seg_ref(total);
    let query = has_word_3();
    let live = Arc::new(AtomicU64::new(0));
    let store = Arc::new(LiveBytesStore {
        inner: store_with_object(bytes).await,
        live: Arc::clone(&live),
        gets: Mutex::new(Vec::new()),
    });
    let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
    let fetcher = ranged_fetcher(Arc::clone(&store) as Arc<dyn ObjectStoreBackend>, suffix)
        .with_memory_budget(Arc::clone(&budget));

    let (survivors, dirs, footer, offered) = planned_has_word_3(&fetcher, &seg, &query).await;
    let gets = std::mem::take(&mut *store.gets.lock().expect("gets"));
    assert!(
        gets.contains(&(total - suffix, total)) && gets.contains(&(run_start, run_end)),
        "the probe, then SKIP_IDX, PAGE_DIR and BLOOM in one GET: {gets:?}"
    );
    assert!(
        !gets
            .iter()
            .any(|&(s, e)| (s, e) == (bloom.offset, bloom.offset + bloom.len)),
        "BLOOM is not read on its own: {gets:?}"
    );
    assert_eq!(
        (offered.region_count(), offered.byte_len()),
        (2, suffix + bloom.len),
        "the probe and BLOOM, as two regions"
    );
    drop((survivors, dirs, footer));
    let sections = fetcher
        .reserve_carried_sections(offered)
        .expect("an unlimited budget keeps them");
    assert_eq!(budget.reserved(), suffix + bloom.len);
    // Of the GET allocations only the probe's stays alive: the coalesced run
    // is freed, so BLOOM sits in a buffer of its own length.
    let fetched_alive = live.load(Ordering::SeqCst);
    assert_eq!(
        fetched_alive,
        suffix,
        "the carry keeps the probe's allocation and not the {}-byte run",
        run_end - run_start
    );
    assert_eq!(
        fetched_alive + bloom.len,
        budget.reserved(),
        "the carry keeps alive exactly the bytes it reserves"
    );
    drop(sections);
    assert_eq!(budget.reserved(), 0);
    assert_eq!(live.load(Ordering::SeqCst), 0, "and releases them");
}
