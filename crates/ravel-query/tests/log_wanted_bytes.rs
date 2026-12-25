//! The fetch side of the wanted-bytes rule (ADR-2677, wanted-bytes amendment):
//! what `LogSegmentFetcher` measures of its own GETs, what a request costs,
//! and the open that probes an object and reads only the wanted pages.
//!
//! Page extents are worked out from the written object's own page directory,
//! and every read is checked against the GETs the store served.

#![allow(clippy::expect_used)]

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use ravel_cache::{Cache, CacheLimits};
use ravel_catalog::{SegmentLevel, SegmentRef};
use ravel_logseg::footer::{self, kind};
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{
    AttrValue, ColumnSelection, FieldSel, LogRecord, Predicate, RlogConfig, RlogReader, RlogWriter,
    SegmentDirectories, stream_attrs_bytes,
};
use ravel_object_store::get_latency::mark_first_byte;
use ravel_object_store::instrument::MonotonicClock;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, InstrumentedStore, ListPage, ObjectMeta,
    ObjectStoreBackend, PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_query::{
    BlockRangeFetcher, DEFAULT_LOG_COALESCE_GAP, LogQuery, LogSegmentFetcher, MeasuredGets,
    ReadBound, RequestCost, WantedBytes, WantedOpen, WantedReads,
};
use ravel_types::TenantHash;
use ravel_types::accounting::{AccountedOp, QueryAccounting};
use ravel_types::cost_profile::StoreCostProfile;
use uuid::Uuid;

const TENANT: TenantHash = TenantHash([7u8; 16]);
const KEY: &str = "t/logs/wanted.rlog";
const BLOCKS: usize = 8;
const ROWS_PER_BLOCK: usize = 32;
/// The one block the query's window selects.
const WANTED_BLOCK: usize = 5;
/// The seed request cost of [`fetcher`].
const SEED_COST: u64 = 6_300_000;

/// The least gap a ranged open bridges.
const GAP_FLOOR: u64 = DEFAULT_LOG_COALESCE_GAP;

const FIRST_BYTE_NS: u64 = 40_000;
const NS_PER_BYTE: u64 = 2;

#[derive(Default)]
struct ManualClock(AtomicU64);

impl MonotonicClock for ManualClock {
    fn now_nanos(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

/// Logs every GET's `[start, end)`. Each spends [`FIRST_BYTE_NS`], reports its
/// first byte as the S3 adapter does, and spends [`NS_PER_BYTE`] per byte.
struct TimedStore {
    inner: MemoryStore,
    clock: Arc<ManualClock>,
    gets: Mutex<Vec<(u64, u64)>>,
}

#[async_trait]
impl ObjectStoreBackend for TimedStore {
    async fn put(&self, k: &str, d: Bytes, o: PutOptions) -> Result<PutOutcome, StoreError> {
        self.inner.put(k, d, o).await
    }
    async fn get(&self, k: &str, r: GetRange) -> Result<GetOutcome, StoreError> {
        let got = self.inner.get(k, r).await?;
        self.clock.0.fetch_add(FIRST_BYTE_NS, Ordering::SeqCst);
        mark_first_byte();
        let len = got.data.len() as u64;
        self.clock.0.fetch_add(len * NS_PER_BYTE, Ordering::SeqCst);
        let start = match r {
            GetRange::Full => 0,
            GetRange::Range(start, _) => start,
            GetRange::Suffix(_) => got.total_size - len,
        };
        self.gets.lock().expect("gets").push((start, start + len));
        Ok(got)
    }
    async fn head(&self, k: &str) -> Result<ObjectMeta, StoreError> {
        self.inner.head(k).await
    }
    async fn list(&self, p: &str, t: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.inner.list(p, t).await
    }
    async fn list_delimited(&self, p: &str) -> Result<DelimitedList, StoreError> {
        self.inner.list_delimited(p).await
    }
    async fn delete(&self, k: &str) -> Result<(), StoreError> {
        self.inner.delete(k).await
    }
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }
}

/// Pseudo-random letters and digits, so compression keeps the pages apart.
fn filler(seed: u64, chars: usize) -> String {
    const ALPHABET: &[u8; 36] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    let mut state = seed;
    (0..chars)
        .map(|_| {
            state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z ^= z >> 27;
            ALPHABET[(z % 36) as usize] as char
        })
        .collect()
}

fn records() -> Vec<LogRecord> {
    let resource = vec![("service.name".to_string(), AttrValue::Str("api".into()))];
    (0..BLOCKS * ROWS_PER_BLOCK)
        .map(|r| LogRecord {
            stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1.0", &[]),
            stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
            ts_ns: r as i64,
            observed_ts_ns: r as i64,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: filler(r as u64 * 2, 800),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: vec![
                (
                    "blob".to_string(),
                    AttrValue::Str(filler(r as u64 * 2 + 1, 120)),
                ),
                (
                    "code".to_string(),
                    AttrValue::Str(format!("c{}", r / ROWS_PER_BLOCK)),
                ),
            ],
        })
        .collect()
}

struct Fixture {
    store: Arc<TimedStore>,
    bytes: Vec<u8>,
    seg: SegmentRef,
    /// The absolute extents of the wanted block's `ts`, stream and body pages.
    pages: Vec<(u64, u64)>,
}

fn columns() -> ColumnSelection {
    ColumnSelection::fixed_only().with_body()
}

/// The rows of [`WANTED_BLOCK`], by time.
fn query() -> LogQuery {
    let first = WANTED_BLOCK * ROWS_PER_BLOCK;
    LogQuery::new(first as i64, (first + ROWS_PER_BLOCK - 1) as i64)
}

impl Fixture {
    async fn new() -> Self {
        let cfg = RlogConfig {
            block_target_records: ROWS_PER_BLOCK,
            ..RlogConfig::default()
        };
        let mut writer = RlogWriter::new(
            cfg,
            ObjectIdentity {
                tenant_hash: TENANT.0,
                shard: 0,
                writer_id: [2u8; 16],
                writer_epoch: 1,
                writer_seq: 1,
            },
        )
        .with_indexed_fields(vec!["code".to_string()]);
        for record in records() {
            writer.push(record).expect("push");
        }
        let bytes = writer.finish().expect("finish");

        let blocks = *footer::open(&bytes)
            .expect("footer")
            .section(kind::BLOCKS)
            .expect("BLOCKS");
        let dirs = RlogReader::new(&bytes, &cfg).expect("reader").directories();
        assert_eq!(dirs.page_dir().groups.len(), 1, "one group of every block");
        let selected: HashSet<u32> = columns()
            .resolve(dirs.field_dir())
            .expect("a narrow selection");
        let mut pages: Vec<(u64, u64)> = dirs
            .page_dir()
            .projected_page_ranges(0, &[WANTED_BLOCK as u32], Some(&selected))
            .expect("pages")
            .into_iter()
            .map(|(offset, len)| (blocks.offset + offset, blocks.offset + offset + len))
            .collect();
        pages.sort_unstable();

        let store = Arc::new(TimedStore {
            inner: MemoryStore::new(),
            clock: Arc::default(),
            gets: Mutex::default(),
        });
        store
            .put(KEY, Bytes::from(bytes.clone()), PutOptions::default())
            .await
            .expect("put");
        let seg = SegmentRef {
            data_object_key: KEY.to_string(),
            object_size: bytes.len() as u64,
            min_event_ts_ns: 0,
            max_event_ts_ns: (BLOCKS * ROWS_PER_BLOCK - 1) as i64,
            ingest_hour_bucket: 0,
            sample_count: (BLOCKS * ROWS_PER_BLOCK) as u64,
            series_count: 0,
            shard: 0,
            content_hash: *blake3::hash(&bytes).as_bytes(),
            writer_id: Uuid::from_u128(1),
            writer_epoch: 1,
            writer_seq: 1,
            created_unix_ns: 0,
            level: SegmentLevel::L0,
            segment_format_version: u32::from(footer::VERSION),
            declared_column_stats: Default::default(),
        };
        Fixture {
            store,
            bytes,
            seg,
            pages,
        }
    }

    /// The wanted pages with two joined when the gap between them is at most
    /// `gap`.
    fn runs(&self, gap: u64) -> Vec<(u64, u64)> {
        let mut runs: Vec<(u64, u64)> = Vec::new();
        for &(start, end) in &self.pages {
            match runs.last_mut() {
                Some(last) if start - last.1 <= gap => last.1 = end,
                _ => runs.push((start, end)),
            }
        }
        runs
    }

    fn dirs(&self) -> SegmentDirectories {
        RlogReader::new(&self.bytes, &RlogConfig::default())
            .expect("reader")
            .directories()
    }

    /// Where BLOCKS ends, so a probe from here holds every tail section.
    fn tail_len(&self) -> u64 {
        let footer = footer::open(&self.bytes).expect("footer");
        let blocks = footer.section(kind::BLOCKS).expect("BLOCKS");
        self.seg.object_size - (blocks.offset + blocks.len)
    }

    /// The footer and trailer alone, so a probe of this length holds no other
    /// section.
    fn footer_len(&self) -> u64 {
        let trailer = &self.bytes[self.bytes.len() - footer::TRAILER_LEN..];
        let len = u32::from_le_bytes([trailer[0], trailer[1], trailer[2], trailer[3]]);
        u64::from(len) + footer::TRAILER_LEN as u64
    }

    /// A fetcher over `store` with a suffix probe of `probe` bytes, reading
    /// this fixture's clock.
    fn fetcher(&self, store: Arc<dyn ObjectStoreBackend>, probe: u64) -> LogSegmentFetcher {
        LogSegmentFetcher::new(Arc::clone(&store))
            .with_block_range_threshold(0)
            .with_block_range(
                BlockRangeFetcher::new(store)
                    .with_suffix_len(probe)
                    .with_whole_object_threshold(0),
            )
            .with_request_cost_bytes(SEED_COST)
            .with_get_clock(Arc::clone(&self.store.clock) as Arc<dyn MonotonicClock>)
    }

    fn take_gets(&self) -> Vec<(u64, u64)> {
        std::mem::take(&mut *self.store.gets.lock().expect("gets"))
    }

    /// One ranged open, with the totals `admit` was asked for and the GETs
    /// served.
    async fn open(
        &self,
        fetcher: &LogSegmentFetcher,
        admit: impl Fn(ReadBound) -> bool + Send + Sync,
    ) -> (WantedOpen, Vec<ReadBound>, Vec<(u64, u64)>) {
        self.take_gets();
        let asked = Mutex::new(Vec::new());
        let accounting = QueryAccounting::new();
        let open = fetcher
            .scan_wanted_ranges(
                &self.seg,
                TENANT,
                &query(),
                &columns(),
                &|reads| {
                    asked.lock().expect("asked").push(reads);
                    admit(reads)
                },
                &accounting,
            )
            .await
            .expect("open")
            .expect("in the window");
        let gets = self.take_gets();
        let snapshot = accounting.snapshot();
        assert_eq!(snapshot.s3_requests(AccountedOp::Get), gets.len() as u64);
        assert_eq!(snapshot.s3_bytes(AccountedOp::Get), bytes_of(&gets));
        (open, asked.into_inner().expect("asked"), gets)
    }
}

/// What `gets` took of a request and a byte budget.
fn reads_of(gets: &[(u64, u64)]) -> ReadBound {
    ReadBound {
        requests: gets.len() as u64,
        bytes: bytes_of(gets),
    }
}

fn bytes_of(extents: &[(u64, u64)]) -> u64 {
    extents.iter().map(|(start, end)| end - start).sum()
}

fn timestamps(mut open: WantedOpen) -> Vec<i64> {
    let mut out = Vec::new();
    while let Some(rows) = open.scan.next_block().expect("decode") {
        out.extend(rows.iter().map(|r| r.ts_ns));
    }
    out
}

fn wanted_timestamps() -> Vec<i64> {
    let first = WANTED_BLOCK * ROWS_PER_BLOCK;
    (first..first + ROWS_PER_BLOCK).map(|r| r as i64).collect()
}

/// The pages of the wanted block are read with the gaps up to one request's
/// cost bridged, and what the open reports is what the store served. A request
/// cost below 64 KiB bridges 64 KiB all the same, which joins the small pages
/// and keeps the body apart; at the seed cost the block is one range.
#[tokio::test]
async fn a_ranged_open_bridges_gaps_up_to_the_request_cost() {
    let fixture = Fixture::new().await;
    let probe = fixture.tail_len();
    let size = fixture.seg.object_size;
    assert_eq!(GAP_FLOOR, 64 << 10);
    assert_eq!(fixture.runs(0).len(), 3, "ts, stream and body pages apart");
    assert_eq!(fixture.runs(GAP_FLOOR).len(), 2);
    assert_eq!(fixture.runs(SEED_COST).len(), 1);
    for cost in [0, SEED_COST] {
        let fetcher = fixture
            .fetcher(Arc::clone(&fixture.store) as _, probe)
            .with_request_cost_bytes(cost);
        let runs = fixture.runs(cost.max(GAP_FLOOR));
        let (open, asked, gets) = fixture.open(&fetcher, |_| true).await;
        let mut want = vec![(size - probe, size)];
        want.extend(&runs);
        let mut served = gets.clone();
        served[1..].sort_unstable();
        assert_eq!(served, want, "cost {cost}");
        assert_eq!(asked, [reads_of(&want)], "cost {cost}");
        assert!(open.ranged);
        assert_eq!(
            open.reads,
            WantedReads {
                probe_gets: 1,
                probe_bytes: probe,
                range_gets: runs.len() as u64,
                range_bytes: bytes_of(&runs),
                bridged_bytes: bytes_of(&runs) - bytes_of(&fixture.pages),
            },
            "cost {cost}"
        );
        assert_eq!(
            open.wanted,
            Some(WantedBytes {
                object_bytes: size,
                wanted_bytes: bytes_of(&runs),
                ranges: runs.len() as u64,
                section_gets: 0,
                section_bytes: 0,
            }),
            "cost {cost}"
        );
        assert_eq!(timestamps(open), wanted_timestamps(), "cost {cost}");
    }
}

/// The whole read measures the same wanted bytes with its one GET.
#[tokio::test]
async fn a_whole_read_measures_what_the_ranged_one_reads() {
    let fixture = Fixture::new().await;
    let fetcher = fixture.fetcher(Arc::clone(&fixture.store) as _, fixture.tail_len());
    let (ranged, _, _) = fixture.open(&fetcher, |_| true).await;
    let (_, wanted) = fetcher
        .scan_whole_measuring_wanted(
            &fixture.seg,
            TENANT,
            &query(),
            &columns(),
            &QueryAccounting::new(),
        )
        .await
        .expect("open")
        .expect("in the window");
    assert_eq!(wanted, ranged.wanted);
    assert_eq!(fixture.take_gets(), [(0, fixture.seg.object_size)]);
}

/// Before the first GET after the probe, and again before the chunk ranges,
/// the open asks for its total; a refusal at either point reads the object
/// whole, once.
#[tokio::test]
async fn a_refused_open_reads_the_object_whole() {
    let fixture = Fixture::new().await;
    let (size, probe) = (fixture.seg.object_size, fixture.footer_len());
    let fetcher = fixture.fetcher(Arc::clone(&fixture.store) as _, probe);

    let (open, asked, gets) = fixture.open(&fetcher, |_| true).await;
    let ranges = fixture.runs(SEED_COST);
    let sections = gets.len() - 1 - ranges.len();
    assert!(sections > 0, "the probe holds the footer alone");
    assert_eq!(asked.len(), 2);
    let before_ranges = reads_of(&gets[..1 + sections]);
    assert!(asked[0].covers(before_ranges), "the probe and the sections");
    assert_eq!(asked[1], reads_of(&gets), "the open's exact total");
    let total = asked[1];
    assert!(open.ranged);
    assert_eq!(open.reads.probe_gets, 1 + sections as u64);

    let (open, asked, gets) = fixture.open(&fetcher, |_| false).await;
    assert_eq!(asked.len(), 1);
    assert_eq!(gets, [(size - probe, size), (0, size)]);
    assert!(!open.ranged);
    assert_eq!((open.reads.probe_gets, open.reads.range_gets), (1, 0));
    assert_eq!(timestamps(open), wanted_timestamps());

    let calls = AtomicU64::new(0);
    let (open, asked, gets) = fixture
        .open(&fetcher, |_| calls.fetch_add(1, Ordering::SeqCst) == 0)
        .await;
    assert_eq!(asked.last(), Some(&total));
    assert_eq!(gets.len(), 2 + sections, "probe, sections, whole read");
    assert_eq!(gets.last(), Some(&(0, size)));
    assert!(!open.ranged);
    assert_eq!(open.reads.range_gets, 0);
    assert_eq!(timestamps(open), wanted_timestamps());
}

/// The timer adds up each GET's time to first byte and time after it, and
/// the request cost follows it: 40 us at 500 MB/s is 20,000 bytes.
#[tokio::test]
async fn the_request_cost_follows_the_measured_gets() {
    let fixture = Fixture::new().await;
    let plain = fixture.fetcher(Arc::clone(&fixture.store) as _, fixture.tail_len());
    let timings = plain.new_get_timings();
    let fetcher = plain.with_get_timings(Arc::clone(&timings));
    let seed = RequestCost {
        time_bytes: SEED_COST,
        price_bytes: None,
    };
    assert_eq!(timings.measured(), MeasuredGets::default());
    assert_eq!(timings.measured().first_byte_micros(), None);
    assert_eq!(timings.measured().bytes_per_second(), None);
    assert_eq!(fetcher.request_cost(), seed);

    let (_, _, gets) = fixture.open(&fetcher, |_| true).await;
    assert_eq!(gets.len(), 2);
    let measured = timings.measured();
    assert_eq!(
        measured,
        MeasuredGets {
            gets: 2,
            first_byte_ns: 2 * FIRST_BYTE_NS,
            body_bytes: bytes_of(&gets),
            body_ns: bytes_of(&gets) * NS_PER_BYTE,
        }
    );
    assert_eq!(measured.first_byte_micros(), Some(40));
    assert_eq!(measured.bytes_per_second(), Some(500_000_000));
    assert_eq!(
        fetcher.request_cost(),
        RequestCost {
            time_bytes: 20_000,
            ..seed
        }
    );
}

/// A first byte reported beneath a decorator that times it too, as every store
/// the server builds has, is measured as it is without the decorator.
#[tokio::test]
async fn a_first_byte_reported_beneath_a_timing_decorator_is_measured() {
    let fixture = Fixture::new().await;
    let instrumented = InstrumentedStore::with_clock(
        Arc::clone(&fixture.store) as Arc<dyn ObjectStoreBackend>,
        Arc::clone(&fixture.store.clock) as Arc<dyn MonotonicClock>,
    );
    let plain = fixture.fetcher(Arc::new(instrumented), fixture.tail_len());
    let timings = plain.new_get_timings();
    let fetcher = plain.with_get_timings(Arc::clone(&timings));
    let (_, _, gets) = fixture.open(&fetcher, |_| true).await;
    assert_eq!(gets.len(), 2);
    assert_eq!(
        timings.measured(),
        MeasuredGets {
            gets: 2,
            first_byte_ns: 2 * FIRST_BYTE_NS,
            body_bytes: bytes_of(&gets),
            body_ns: bytes_of(&gets) * NS_PER_BYTE,
        }
    );
    assert_eq!(fetcher.request_cost().time_bytes, 20_000);
}

/// The profile's timings seed the time, and its request price is a cost only
/// where bytes are billed: 400 nanodollars a request at one nanodollar a byte
/// is 400 bytes.
#[tokio::test]
async fn a_cost_profile_seeds_the_time_and_prices_billed_bytes() {
    let fixture = Fixture::new().await;
    let cost = |profile: &StoreCostProfile| {
        fixture
            .fetcher(Arc::clone(&fixture.store) as _, 1)
            .with_request_cost_bytes(1)
            .with_wanted_request_cost(Some(RequestCost::of_profile(profile, 1)))
            .request_cost()
    };
    let reference = StoreCostProfile::reference();
    assert_eq!(
        cost(&reference),
        RequestCost {
            time_bytes: 6_300_000,
            price_bytes: None,
        }
    );
    let billed = StoreCostProfile {
        transfer_nanodollars_per_gib: 1 << 30,
        ..reference
    };
    assert_eq!(
        cost(&billed),
        RequestCost {
            time_bytes: 6_300_000,
            price_bytes: Some(400),
        }
    );
}

/// A subset read is bounded by ten GETs beside the chunks and one per page
/// run or per piece of a whole read, whichever is more, and by five times the
/// object's bytes.
#[tokio::test]
async fn a_subset_read_is_bounded_by_its_page_runs() {
    let fixture = Fixture::new().await;
    let dirs = fixture.dirs();
    let fetcher = fixture.fetcher(Arc::clone(&fixture.store) as _, fixture.tail_len());
    let bound = |fetcher: &LogSegmentFetcher, blocks: &[usize]| {
        fetcher.subset_read_bound(&fixture.seg, &columns(), blocks, &dirs)
    };
    let of = |requests| {
        Some(ReadBound {
            requests,
            bytes: 5 * fixture.seg.object_size,
        })
    };
    let runs = fixture.runs(0).len() as u64;
    assert_eq!(bound(&fetcher, &[WANTED_BLOCK]), of(10 + runs));
    assert_eq!(bound(&fetcher, &[BLOCKS]), None, "no such block");

    let pieces = fixture
        .fetcher(Arc::clone(&fixture.store) as _, fixture.tail_len())
        .with_max_fetch_run_bytes(1_000)
        .expect("a nonzero bound");
    let whole = fixture.seg.object_size.div_ceil(1_000);
    assert!(whole > runs);
    assert_eq!(bound(&pieces, &[WANTED_BLOCK]), of(10 + whole));
}

/// A planned open of one block, through every probe length, with and without
/// the plan's footer and directories, a read cache, and a request cost that
/// makes it read the object whole, stays within its bound. A probe of the
/// trailer alone with nothing carried and no gap bridged takes the most
/// requests: six GETs beside the page runs.
#[tokio::test]
async fn a_real_subset_open_stays_within_its_bound() {
    let fixture = Fixture::new().await;
    let dirs = Arc::new(fixture.dirs());
    let footer = footer::open(&fixture.bytes).expect("footer");
    let word = filler((WANTED_BLOCK * ROWS_PER_BLOCK) as u64 * 2, 800);
    let query = query()
        .with_content(Predicate::HasWord {
            field: FieldSel::Body,
            word,
        })
        .with_prune(Predicate::Equals {
            field: FieldSel::Attr("code".to_string()),
            value: AttrValue::Str(format!("c{WANTED_BLOCK}")),
        });
    let runs = fixture.runs(0).len() as u64;
    let mut most = (0, String::new());
    let trailer = footer::TRAILER_LEN as u64;
    for probe in [trailer, fixture.footer_len(), fixture.tail_len()] {
        for (carry_footer, carry_dirs) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            for cached in [false, true] {
                for (cost, gap) in [(0, 0), (SEED_COST, SEED_COST)] {
                    let case = format!("{probe} {carry_footer} {carry_dirs} {cached} {cost}");
                    let store = Arc::clone(&fixture.store) as Arc<dyn ObjectStoreBackend>;
                    let mut fetcher = LogSegmentFetcher::new(Arc::clone(&store))
                        .with_block_range_threshold(0)
                        .with_block_range(
                            BlockRangeFetcher::new(store)
                                .with_suffix_len(probe)
                                .with_whole_object_threshold(0)
                                .with_request_cost_bytes(cost)
                                .with_coalesce_gap(gap),
                        );
                    if cached {
                        let bytes = 64 << 20;
                        let limits = CacheLimits::new(bytes, 4096, bytes);
                        fetcher = fetcher.with_cache(Arc::new(Cache::new(limits)));
                    }
                    let bound = fetcher
                        .subset_read_bound(&fixture.seg, &columns(), &[WANTED_BLOCK], &dirs)
                        .expect("a bound");
                    fixture.take_gets();
                    let mut scan = fetcher
                        .scan_accounted_with_tenant_subset_raw(
                            &fixture.seg,
                            TENANT,
                            &query,
                            &columns(),
                            &[WANTED_BLOCK],
                            &[WANTED_BLOCK],
                            carry_footer.then_some(&footer),
                            None,
                            carry_dirs.then_some(&dirs),
                            &QueryAccounting::new(),
                        )
                        .await
                        .expect("open")
                        .expect("in the window");
                    let first = scan.next_block().expect("decode").expect("the block");
                    assert_eq!(first.len(), 1, "{case}: the row the word names");
                    let gets = fixture.take_gets();
                    assert!(!gets.is_empty(), "{case}");
                    assert!(bound.covers(reads_of(&gets)), "{case}: {gets:?} {bound:?}");
                    let extents = fixture.runs(0);
                    let chunks = gets.iter().filter(|get| extents.contains(get)).count();
                    assert!(gets.len() - chunks <= 10, "{case}: {gets:?}");
                    if gets.len() > most.0 {
                        most = (gets.len(), case);
                    }
                }
            }
        }
    }
    assert_eq!(
        most,
        (6 + runs as usize, format!("{trailer} false false false 0"))
    );
}
