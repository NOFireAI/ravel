//! The wanted-bytes rule of ADR-2677 (wanted-bytes amendment, issue #5466):
//! an unplanned segment is probed and range-read once the scan's own segments
//! show that it wants few enough of their bytes.
//!
//! Every statement goes through `SqlExecutor` over objects in a `MemoryStore`,
//! and every figure is checked against the GETs the store itself served, whose
//! extents are worked out from the written objects' own page directories.
//!
//! # The fixture
//!
//! An object is sixteen 64-row blocks in four row groups. Its rows carry a
//! random body, which the statements read, and a random `blob` attribute,
//! which they do not. The blocks an [`Object`] names hold the word `needle`;
//! every row holds the word `row`. The fetcher runs at the reference
//! profile's figures: a 6.3 MB request cost and an 18.9 MB break-even, so
//! every object is under the plan bound, and every object is above the
//! 16 KiB block-range threshold it is given. The rule is off by default, so
//! the fetcher turns it on unless [`Setup::rule_left_off`].
//!
//! # Time
//!
//! [`TimedStore`] advances one manual clock by [`FIRST_BYTE_NS`] before a
//! GET's first byte and by [`NS_PER_BYTE`] for each byte after it, so one
//! request costs exactly [`GAP`] bytes of one connection. One partition takes
//! the segments one at a time, in snapshot order.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use datafusion::arrow::util::pretty::pretty_format_batches;
use ravel_cache::{Cache, CacheLimits};
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_logseg::footer::{self, kind};
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{
    AttrValue, ColumnSelection, LogRecord, RlogConfig, RlogReader, RlogWriter, stream_attrs_bytes,
};
use ravel_object_store::get_latency::mark_first_byte;
use ravel_object_store::instrument::MonotonicClock;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_query::{
    ByteLimit, CacheFetchError, EngineConfig, LogSegmentFetcher, LogsFetchPolicy, MeasuredGets,
    QueryPhase, RequestCost, RequestLimit, SegmentFetcher, WantedReads, resolve_logs_fetch,
};
use ravel_sql::stats_json::{phase_costs_json, pruning_json};
use ravel_sql::{
    DeclaredColumn, DeclaredType, SpanSegmentFetcher, SqlConfig, SqlError, SqlExecutor, SqlOutcome,
    SqlRequest, StaticDeclaredColumns, WantedBytesStats,
};
use ravel_types::accounting::AccountedOp;
use ravel_types::cost_profile::StoreCostProfile;
use ravel_types::{Signal, TenantId, TimeRange};
use uuid::Uuid;

const BLOCKS: usize = 16;
const BLOCKS_PER_GROUP: usize = 4;
const ROWS_PER_BLOCK: usize = 64;
/// The segments the rule's estimate needs before it decides one.
const ESTIMATE: usize = 8;

/// The reference profile's request cost, and three of them.
const REQUEST_COST: u64 = 6_300_000;
const BREAK_EVEN: u64 = 18_900_000;
const THRESHOLD: u64 = 16 << 10;
/// The suffix probe's length: it holds every tail section of an object.
const PROBE: u64 = 24 << 10;

const FIRST_BYTE_NS: u64 = 131_072;
const NS_PER_BYTE: u64 = 2;
/// What one request costs one connection, in bytes: 65,536, the least gap a
/// ranged read bridges.
const GAP: u64 = FIRST_BYTE_NS / NS_PER_BYTE;

const COUNT_NEEDLE: &str = "SELECT count(*) FROM logs WHERE has_word(body, 'needle')";
const COUNT_ROW: &str = "SELECT count(*) FROM logs WHERE has_word(body, 'row')";

/// One object of the fixture.
#[derive(Clone)]
struct Object {
    needles: Vec<usize>,
    body_chars: usize,
    blob_chars: usize,
    /// The blocks whose rows carry a `tags` attribute, which the writer's one
    /// dynamic column leaves to `attrs_raw`.
    spill: Vec<usize>,
    /// The rows alternate between two services, and carry a `code` attribute
    /// beside `blob`: `hit-<block>` in the needle blocks, `miss` elsewhere.
    coded: bool,
}

/// An object whose needle is in `blocks`, most of its bytes in `blob`.
fn needles_in(blocks: &[usize]) -> Object {
    Object {
        needles: blocks.to_vec(),
        body_chars: 60,
        blob_chars: 180,
        spill: Vec::new(),
        coded: false,
    }
}

/// An object whose every block holds the needle, nine tenths of its BLOCKS
/// bytes in the body.
fn wanted_whole() -> Object {
    Object {
        needles: (0..BLOCKS).collect(),
        body_chars: 230,
        blob_chars: 24,
        spill: Vec::new(),
        coded: false,
    }
}

fn tenant() -> TenantId {
    TenantId::new("logs-wanted-bytes".to_string())
}

/// `chars` pseudo-random lower-case letters and digits (splitmix64), so
/// compression cannot fold them away. The seeds [`records`] passes leave no
/// block BLOOM with a false positive for `needle` among the first twelve
/// objects of [`needles_in`], so the blocks that survive are the named ones.
fn filler(seed: u64, chars: usize) -> String {
    const ALPHABET: &[u8; 36] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    let mut state = seed;
    (0..chars)
        .map(|_| {
            state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^= z >> 31;
            ALPHABET[(z % 36) as usize] as char
        })
        .collect()
}

fn records(seq: usize, object: &Object) -> Vec<LogRecord> {
    (0..BLOCKS * ROWS_PER_BLOCK)
        .map(|r| {
            let service = if object.coded && r % 2 == 1 {
                "web"
            } else {
                "api"
            };
            let resource = vec![(
                "service.name".to_string(),
                AttrValue::Str(service.to_string()),
            )];
            let block = r / ROWS_PER_BLOCK;
            let ts = (seq * BLOCKS * ROWS_PER_BLOCK + r + 1) as i64;
            let needle = object.needles.contains(&block);
            let seed = (0xA5 << 56) | ((seq as u64) << 40) | ((r as u64) << 1);
            let word = if needle { "needle" } else { "idle" };
            let mut attrs = vec![(
                "blob".to_string(),
                AttrValue::Str(filler(seed | 1, object.blob_chars)),
            )];
            if object.coded {
                let code = if needle {
                    format!("hit-{block}")
                } else {
                    "miss".into()
                };
                attrs.push(("code".to_string(), AttrValue::Str(code)));
            }
            if object.spill.contains(&block) {
                attrs.push(("tags".to_string(), AttrValue::Str(format!("t{seq}-{r}"))));
            }
            LogRecord {
                stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1.0", &[]),
                stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
                ts_ns: ts,
                observed_ts_ns: ts,
                // One row of each of the first two objects outranks the rest.
                severity_num: match (seq, needle && r % ROWS_PER_BLOCK == 0) {
                    (0, true) => 20,
                    (1, true) => 19,
                    _ => 9,
                },
                severity_text: "INFO".into(),
                body: format!("row {word} {}", filler(seed, object.body_chars)),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs,
            }
        })
        .collect()
}

/// One published object: its key, size, and the pages a statement reads.
struct Written {
    key: String,
    size: u64,
    /// The absolute extents of the `ts`, stream and body pages of each block.
    pages: Vec<Vec<(u64, u64)>>,
}

impl Written {
    fn whole(&self) -> Get {
        Get {
            key: self.key.clone(),
            start: 0,
            end: self.size,
        }
    }

    fn probe(&self) -> Get {
        Get {
            key: self.key.clone(),
            start: self.size - PROBE,
            end: self.size,
        }
    }

    /// The body, `ts` and stream pages of `blocks`, with two extents joined
    /// when the gap between them is at most `gap`, and the bytes joined.
    fn ranges(&self, blocks: &[usize], gap: u64) -> (Vec<Get>, u64) {
        let mut pages: Vec<(u64, u64)> = blocks
            .iter()
            .flat_map(|&b| self.pages[b].iter().copied())
            .collect();
        pages.sort_unstable();
        let mut runs: Vec<(u64, u64)> = Vec::new();
        let mut bridged = 0;
        for (start, end) in pages {
            match runs.last_mut() {
                Some(last) if start - last.1 <= gap => {
                    bridged += start - last.1;
                    last.1 = end;
                }
                _ => runs.push((start, end)),
            }
        }
        let gets = runs.into_iter().map(|(start, end)| Get {
            key: self.key.clone(),
            start,
            end,
        });
        (gets.collect(), bridged)
    }

    /// The GETs of this object range-read for `blocks`.
    fn ranged(&self, blocks: &[usize]) -> Vec<Get> {
        let mut gets = vec![self.probe()];
        gets.extend(self.ranges(blocks, GAP).0);
        gets
    }
}

async fn publish_objects(store: &dyn ObjectStoreBackend, objects: &[Object]) -> Vec<Written> {
    let writer_id = Uuid::from_u128(5_466);
    let mut written = Vec::with_capacity(objects.len());
    for (seq, object) in objects.iter().enumerate() {
        let cfg = RlogConfig {
            block_target_records: ROWS_PER_BLOCK,
            group_target_blocks: BLOCKS_PER_GROUP,
            max_dynamic_columns: if object.coded { 2 } else { 1 },
            ..RlogConfig::default()
        };
        let recs = records(seq, object);
        let identity = ObjectIdentity {
            tenant_hash: tenant().hash().0,
            shard: 0,
            writer_id: *writer_id.as_bytes(),
            writer_epoch: 1,
            writer_seq: seq as u64 + 1,
        };
        let mut writer =
            RlogWriter::new(cfg, identity).with_indexed_fields(vec!["code".to_string()]);
        for r in &recs {
            writer.push(r.clone()).expect("push");
        }
        let bytes = writer.finish().expect("finish");
        let size = bytes.len() as u64;

        let blocks = *footer::open(&bytes)
            .expect("footer")
            .section(kind::BLOCKS)
            .expect("BLOCKS");
        assert!(blocks.offset + blocks.len <= size, "BLOCKS inside");
        let dirs = RlogReader::new(&bytes, &cfg).expect("reader").directories();
        assert_eq!(dirs.page_dir().groups.len(), BLOCKS / BLOCKS_PER_GROUP);
        let columns: HashSet<u32> = ColumnSelection::fixed_only()
            .with_body()
            .resolve(dirs.field_dir())
            .expect("a narrow selection");
        let pages = (0..BLOCKS)
            .map(|b| {
                dirs.page_dir()
                    .projected_page_ranges(
                        b / BLOCKS_PER_GROUP,
                        &[(b % BLOCKS_PER_GROUP) as u32],
                        Some(&columns),
                    )
                    .expect("pages")
                    .into_iter()
                    .map(|(offset, len)| (blocks.offset + offset, blocks.offset + offset + len))
                    .collect()
            })
            .collect();

        let (min, max) = (recs[0].ts_ns, recs[recs.len() - 1].ts_ns);
        let rec = record::build(NewCommitRecord {
            tenant_hash: tenant().hash(),
            signal: Signal::Logs,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq: seq as u64 + 1,
            object_size: size,
            content_hash: *blake3::hash(&bytes).as_bytes(),
            sample_count: recs.len() as u64,
            series_count: 1,
            min_event_ts_ns: min,
            max_event_ts_ns: max,
            min_ingest_ts_ns: min,
            max_ingest_ts_ns: max,
            segment_format_version: u32::from(footer::VERSION),
            created_unix_ns: 10,
            ingest_hour_bucket: 0,
        })
        .expect("commit record");
        let key = keys::reconstruct_data_key(&rec).expect("data key");
        store
            .put(&key, bytes::Bytes::from(bytes), PutOptions::default())
            .await
            .expect("put object");
        publish::publish(store, &rec, &RetryPolicy::default())
            .await
            .expect("publish");
        written.push(Written { key, size, pages });
    }
    written
}

#[derive(Default)]
struct ManualClock(AtomicU64);

impl MonotonicClock for ManualClock {
    fn now_nanos(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

/// One served GET: the absolute `[start, end)` it returned.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Get {
    key: String,
    start: u64,
    end: u64,
}

fn bytes_of(gets: &[Get]) -> u64 {
    gets.iter().map(|g| g.end - g.start).sum()
}

/// Logs every GET and spends the file header's time on it. The first byte is
/// reported only when `reports_first_byte`, as the S3 adapter does.
struct TimedStore {
    inner: MemoryStore,
    clock: Arc<ManualClock>,
    first_byte_ns: u64,
    reports_first_byte: bool,
    gets: Mutex<Vec<Get>>,
}

#[async_trait]
impl ObjectStoreBackend for TimedStore {
    async fn put(&self, k: &str, d: bytes::Bytes, o: PutOptions) -> Result<PutOutcome, StoreError> {
        self.inner.put(k, d, o).await
    }
    async fn get(&self, k: &str, r: GetRange) -> Result<GetOutcome, StoreError> {
        let got = self.inner.get(k, r).await?;
        self.clock.0.fetch_add(self.first_byte_ns, Ordering::SeqCst);
        if self.reports_first_byte {
            mark_first_byte();
        }
        let len = got.data.len() as u64;
        self.clock.0.fetch_add(len * NS_PER_BYTE, Ordering::SeqCst);
        let start = match r {
            GetRange::Full => 0,
            GetRange::Range(start, _) => start,
            GetRange::Suffix(_) => got.total_size - len,
        };
        self.gets.lock().expect("gets").push(Get {
            key: k.to_string(),
            start,
            end: start + len,
        });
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
        Capabilities {
            multipart: false,
            ..self.inner.capabilities()
        }
    }
}

struct Fixture {
    store: Arc<TimedStore>,
    written: Vec<Written>,
}

/// How one statement is run, besides its text.
#[derive(Clone, Default)]
struct Setup {
    max_requests: Option<u64>,
    max_bytes: Option<u64>,
    cache: Option<Arc<Cache<CacheFetchError>>>,
    /// The fetch policy the fetcher is resolved for, and an explicit
    /// `--logs-request-cost-bytes`; `None` is `cost-based` at the reference
    /// profile.
    policy: Option<(LogsFetchPolicy, Option<u64>)>,
    /// The cost profile the rule prices a request from.
    profile: Option<StoreCostProfile>,
    /// Leaves the fetcher's wanted-bytes switch at its default.
    rule_left_off: bool,
}

fn read_cache() -> Arc<Cache<CacheFetchError>> {
    let bytes = 64 << 20;
    Arc::new(Cache::new(CacheLimits::new(bytes, 4096, bytes)))
}

struct Run {
    rows: String,
    outcome: SqlOutcome,
    /// The GETs of data objects, in the order the store served them.
    gets: Vec<Get>,
}

impl Run {
    fn requests(&self) -> u64 {
        self.outcome.accounting.total_s3_requests()
    }

    fn bytes(&self) -> u64 {
        self.outcome.accounting.total_s3_bytes()
    }

    /// The GETs of `object`.
    fn gets_of(&self, object: &Written) -> Vec<Get> {
        let of_object = self.gets.iter().filter(|g| g.key == object.key);
        of_object.cloned().collect()
    }

    fn decided(&self) -> (u64, u64, u64) {
        let wanted = &self.outcome.stats.wanted_bytes;
        (
            wanted.segments_ranged,
            wanted.segments_whole,
            wanted.probes_declined,
        )
    }

    fn scan_gets(&self) -> (u64, u64) {
        let scan = self.outcome.phase_accounting.phase(QueryPhase::Scan);
        (
            scan.s3_requests(AccountedOp::Get),
            scan.s3_bytes(AccountedOp::Get),
        )
    }
}

impl Fixture {
    async fn new(objects: &[Object]) -> Self {
        Self::timed(objects, Some(FIRST_BYTE_NS)).await
    }

    /// Over a store that takes `first_byte_ns` to its first byte and reports
    /// it, or that never reports one.
    async fn timed(objects: &[Object], first_byte_ns: Option<u64>) -> Self {
        let store = Arc::new(TimedStore {
            inner: MemoryStore::new(),
            clock: Arc::default(),
            first_byte_ns: first_byte_ns.unwrap_or(FIRST_BYTE_NS),
            reports_first_byte: first_byte_ns.is_some(),
            gets: Mutex::default(),
        });
        let written = publish_objects(store.as_ref(), objects).await;
        for object in &written {
            assert!(object.size > THRESHOLD && object.size < BREAK_EVEN);
        }
        Fixture { store, written }
    }

    /// The GETs of a scan that reads every object whole, as every scan of
    /// this fixture did before the rule.
    fn all_whole(&self) -> Vec<Get> {
        self.written.iter().map(Written::whole).collect()
    }

    fn fetcher(&self, setup: &Setup) -> LogSegmentFetcher {
        let store = Arc::clone(&self.store) as Arc<dyn ObjectStoreBackend>;
        let (policy, explicit) = setup.policy.unwrap_or((LogsFetchPolicy::CostBased, None));
        let resolved = resolve_logs_fetch(
            policy,
            &StoreCostProfile::reference(),
            explicit,
            0,
            THRESHOLD,
            None,
        );
        let mut fetcher = LogSegmentFetcher::new(store)
            .with_block_range_threshold(resolved.block_range_threshold)
            .with_request_cost_bytes(resolved.request_cost_bytes)
            .with_projection_break_even_bytes(resolved.projection_break_even_bytes)
            .with_suffix_len(PROBE)
            .with_get_clock(Arc::clone(&self.store.clock) as Arc<dyn MonotonicClock>);
        if !setup.rule_left_off {
            fetcher = fetcher.with_wanted_bytes_reads(true);
        }
        if let Some(profile) = &setup.profile {
            let cost = RequestCost::of_profile(profile, REQUEST_COST);
            fetcher = fetcher.with_wanted_request_cost(Some(cost));
        }
        if let Some(cache) = &setup.cache {
            fetcher = fetcher.with_cache(Arc::clone(cache));
        }
        fetcher
    }

    async fn try_run(&self, sql: &str, setup: &Setup) -> Result<Run, SqlError> {
        let store = Arc::clone(&self.store) as Arc<dyn ObjectStoreBackend>;
        let catalog =
            Arc::new(Catalog::new(Arc::clone(&store), CatalogConfig::default()).expect("catalog"));
        let executor = SqlExecutor::new(
            catalog,
            SegmentFetcher::new(Arc::clone(&store)),
            self.fetcher(setup),
            SpanSegmentFetcher::new(Arc::clone(&store)),
            SqlConfig {
                engine: EngineConfig {
                    fetch_concurrency: 1,
                    sql_partition_count: Some(1),
                    max_s3_requests: match setup.max_requests {
                        Some(max) => RequestLimit::Bounded(max),
                        None => RequestLimit::Unlimited,
                    },
                    max_bytes_scanned: match setup.max_bytes {
                        Some(max) => ByteLimit::Bounded(max),
                        None => ByteLimit::Unlimited,
                    },
                    ..EngineConfig::default()
                },
                late_materialization_extra_columns: Some(1),
                ..SqlConfig::default()
            },
            1 << 30,
        )
        .with_declared_column_source(Arc::new(StaticDeclaredColumns::new(vec![
            DeclaredColumn::new("tags", DeclaredType::Str),
            DeclaredColumn::new("code", DeclaredType::Str),
            DeclaredColumn::new("service.name", DeclaredType::Str),
        ])));
        self.store.gets.lock().expect("gets").clear();
        let outcome = executor
            .execute(
                tenant().hash(),
                &SqlRequest {
                    sql: sql.to_string(),
                    window: TimeRange {
                        start_ns: 0,
                        end_ns: i64::MAX,
                    },
                    window_defaulted: false,
                    min_tokens: Vec::new(),
                    now_ns: 1_000_000,
                    deadline: Duration::from_secs(30),
                    row_window: false,
                    max_rows: None,
                    budgets: None,
                },
            )
            .await?;
        let data: HashSet<&str> = self.written.iter().map(|w| w.key.as_str()).collect();
        let gets = std::mem::take(&mut *self.store.gets.lock().expect("gets"))
            .into_iter()
            .filter(|g| data.contains(g.key.as_str()))
            .collect();
        Ok(Run {
            rows: pretty_format_batches(outcome.output.batches())
                .expect("format")
                .to_string(),
            outcome,
            gets,
        })
    }

    async fn run(&self, sql: &str, setup: &Setup) -> Run {
        self.try_run(sql, setup).await.expect("statement executes")
    }

    /// The requests `sql` takes when every object is read whole: what `run`
    /// issued outside its data objects, and one GET per object.
    fn whole_requests(&self, run: &Run) -> u64 {
        run.requests() - run.gets.len() as u64 + self.written.len() as u64
    }
}

/// The wanted and object bytes of the last [`ESTIMATE`] of `objects`, each
/// wanting the blocks its needle is in.
fn estimate(written: &[Written], objects: &[Object]) -> (u64, u64) {
    let last = written.len() - ESTIMATE;
    written[last..]
        .iter()
        .zip(&objects[last..])
        .fold((0, 0), |(wanted, size), (w, o)| {
            (
                wanted + bytes_of(&w.ranges(&o.needles, GAP).0),
                size + w.size,
            )
        })
}

/// A selective scan: the first [`ESTIMATE`] objects are read whole, and each
/// later one through one probe and the pages of its one surviving block, whose
/// `ts`, stream and body pages lie within one [`GAP`] of each other. Every
/// figure of the stats is the store's own.
#[tokio::test]
async fn a_selective_scan_range_reads_the_segments_after_the_estimate() {
    let objects = vec![needles_in(&[5]); 12];
    let fixture = Fixture::new(&objects).await;
    let run = fixture.run(COUNT_NEEDLE, &Setup::default()).await;

    let mut expected: Vec<Get> = fixture.written[..ESTIMATE]
        .iter()
        .map(Written::whole)
        .collect();
    let (mut range_bytes, mut bridged) = (0, 0);
    for object in &fixture.written[ESTIMATE..] {
        let (ranges, joined) = object.ranges(&[5], GAP);
        assert_eq!(ranges.len(), 1, "one range");
        range_bytes += bytes_of(&ranges);
        bridged += joined;
        expected.extend(object.ranged(&[5]));
    }
    assert_eq!(run.gets, expected);
    assert_eq!(run.scan_gets(), (16, bytes_of(&expected)));
    assert_eq!(run.decided(), (4, 0, 0));

    let (wanted_bytes, object_bytes) = estimate(&fixture.written, &objects);
    let stats = WantedBytesStats {
        segments_ranged: 4,
        segments_whole: 0,
        probes_declined: 0,
        estimate_wanted_bytes: wanted_bytes,
        estimate_object_bytes: object_bytes,
        measured: MeasuredGets {
            gets: 16,
            first_byte_ns: 16 * FIRST_BYTE_NS,
            body_bytes: bytes_of(&expected),
            body_ns: NS_PER_BYTE * bytes_of(&expected),
        },
    };
    assert_eq!(run.outcome.stats.wanted_bytes, stats);
    assert_eq!(
        run.outcome.phase_accounting.scan_wire.wanted,
        WantedReads {
            probe_gets: 4,
            probe_bytes: 4 * PROBE,
            range_gets: 4,
            range_bytes,
            bridged_bytes: bridged,
        }
    );

    let pruning = pruning_json(&run.outcome.stats);
    assert_eq!(pruning["wantedBytesSegments"]["ranged"], 4);
    assert_eq!(pruning["wantedBytesSegments"]["whole"], 0);
    assert_eq!(pruning["probesDeclined"], 0);
    assert_eq!(
        pruning["wantedFraction"],
        wanted_bytes as f64 / object_bytes as f64
    );
    assert_eq!(pruning["measuredFirstByteMicros"], 131);
    assert_eq!(pruning["measuredThroughputBytesPerSecond"], 500_000_000u64);
    let phases = phase_costs_json(&run.outcome.phase_accounting);
    let scan = phases
        .iter()
        .find(|p| p["phase"] == "scan")
        .expect("scan entry");
    assert_eq!(scan["wantedProbeGetRequests"], 4);
    assert_eq!(scan["wantedProbeWireBytes"], 4 * PROBE);
    assert_eq!(scan["wantedRangeGetRequests"], 4);
    assert_eq!(scan["wantedRangeWireBytes"], range_bytes);
    assert_eq!(scan["wantedBridgedWireBytes"], bridged);

    let whole = Fixture::timed(&objects, None).await;
    let whole_run = whole.run(COUNT_NEEDLE, &Setup::default()).await;
    assert_eq!(whole_run.gets, whole.all_whole());
    assert_eq!(run.rows, whole_run.rows);
}

/// With the switch at its default the same selective scan reads every segment
/// whole: one GET per object, the objects' own bytes, and nothing reported by
/// the rule. The request total is the one the statement took before the rule
/// existed, and a budget of exactly that many holds it.
#[tokio::test]
async fn with_the_switch_off_a_selective_scan_reads_every_segment_whole() {
    let fixture = Fixture::new(&vec![needles_in(&[5]); 12]).await;
    let off = Setup {
        rule_left_off: true,
        ..Setup::default()
    };
    let run = fixture.run(COUNT_NEEDLE, &off).await;
    assert_eq!(run.gets, fixture.all_whole());
    assert_eq!(run.scan_gets(), (12, BYTES_BEFORE_THE_RULE));
    assert_eq!(run.requests(), REQUESTS_BEFORE_THE_RULE);
    let stats = &run.outcome.stats;
    assert_eq!(stats.unplanned_segments_opened, 12);
    assert_eq!(stats.wanted_bytes, WantedBytesStats::default());
    assert_eq!(
        run.outcome.phase_accounting.scan_wire.wanted,
        WantedReads::default()
    );

    let bounded = Setup {
        max_requests: Some(REQUESTS_BEFORE_THE_RULE),
        ..off
    };
    let bounded = fixture.run(COUNT_NEEDLE, &bounded).await;
    assert_eq!(bounded.gets, run.gets);

    let on = fixture.run(COUNT_NEEDLE, &Setup::default()).await;
    assert_eq!(on.decided(), (4, 0, 0));
    assert_eq!(on.requests(), REQUESTS_BEFORE_THE_RULE + 4);
    assert_eq!(on.rows, run.rows);
}

/// Every request [`COUNT_NEEDLE`] takes over twelve objects, catalog reads
/// included, at `e87b6bcd9`, the commit before the rule.
const REQUESTS_BEFORE_THE_RULE: u64 = 27;
/// The bytes of its twelve object GETs there.
const BYTES_BEFORE_THE_RULE: u64 = 2_029_862;

/// Without a measured first byte the rule prices a request at the fetcher's
/// own 6.3 MB, above any of these objects, so it decides each later segment
/// and keeps it whole.
#[tokio::test]
async fn an_unmeasured_store_keeps_the_seed_request_cost() {
    let objects = vec![needles_in(&[5]); 12];
    let fixture = Fixture::timed(&objects, None).await;
    let run = fixture.run(COUNT_NEEDLE, &Setup::default()).await;
    assert_eq!(run.gets, fixture.all_whole());
    assert_eq!(run.decided(), (0, 4, 0));
    let measured = run.outcome.stats.wanted_bytes.measured;
    assert_eq!(measured, MeasuredGets::default());
    let pruning = pruning_json(&run.outcome.stats);
    assert!(pruning["measuredFirstByteMicros"].is_null());
    assert!(pruning["measuredThroughputBytesPerSecond"].is_null());
}

/// Eight segments fill the estimate and decide nothing: a scan of exactly
/// that many reads each whole.
#[tokio::test]
async fn the_estimate_needs_eight_segments() {
    let fixture = Fixture::new(&vec![needles_in(&[5]); ESTIMATE]).await;
    let run = fixture.run(COUNT_NEEDLE, &Setup::default()).await;
    assert_eq!(run.gets, fixture.all_whole());
    assert_eq!(run.decided(), (0, 0, 0));
}

/// A scan that wants every body: one GET per object and the objects' own
/// bytes, as before the rule. It leaves out one row group's `blob` chunk
/// between each two ranges, which takes less time to read than one request's
/// first byte.
///
/// FLIP: dividing that time by the fetcher's eight concurrent GETs makes each
/// chunk worth a range, and objects eight to eleven are range-read.
#[tokio::test]
async fn a_full_body_scan_reads_every_segment_whole() {
    let object = Object {
        blob_chars: 512,
        ..wanted_whole()
    };
    let fixture = Fixture::timed(&vec![object; 12], Some(8 * FIRST_BYTE_NS)).await;
    for written in &fixture.written {
        let every: Vec<usize> = (0..BLOCKS).collect();
        assert_eq!(written.ranges(&every, 8 * GAP).0.len(), 1);
        let ranges = written.ranges(&every, GAP).0;
        assert_eq!(ranges.len(), BLOCKS / BLOCKS_PER_GROUP);
        let read = PROBE + bytes_of(&ranges);
        assert!(read + ranges.len() as u64 * GAP < written.size);
    }
    let run = fixture.run(COUNT_ROW, &Setup::default()).await;
    assert_eq!(run.gets, fixture.all_whole());
    assert_eq!(run.scan_gets(), (12, bytes_of(&fixture.all_whole())));
    assert_eq!(run.decided(), (0, 4, 0));
    assert_eq!(
        run.outcome.phase_accounting.scan_wire.wanted,
        WantedReads::default()
    );
    let rows = 12 * BLOCKS * ROWS_PER_BLOCK;
    assert!(run.rows.contains(&rows.to_string()), "{}", run.rows);
}

/// The estimate covers the last eight segments only, so a scan whose later
/// segments are wanted whole goes back to whole reads, and one whose segments
/// turn selective again goes back to ranges.
#[tokio::test]
async fn the_decision_follows_the_wanted_fraction_both_ways() {
    let mut objects = vec![needles_in(&[5]); 10];
    objects.extend(vec![wanted_whole(); 12]);
    objects.extend(vec![needles_in(&[5]); 12]);
    let fixture = Fixture::new(&objects).await;
    let run = fixture.run(COUNT_NEEDLE, &Setup::default()).await;

    let mut whole = Vec::new();
    for (n, object) in fixture.written.iter().enumerate() {
        let gets: Vec<&Get> = run.gets.iter().filter(|g| g.key == object.key).collect();
        if gets.len() == 1 && *gets[0] == object.whole() {
            whole.push(n);
        } else {
            assert_eq!(*gets[0], object.probe(), "object {n}");
        }
    }
    let first_eight: Vec<usize> = (0..ESTIMATE).collect();
    assert_eq!(whole[..ESTIMATE], first_eight);
    let later = whole[ESTIMATE..].to_vec();
    let back = *later.first().expect("goes back to whole reads");
    let again = later.last().expect("nonempty") + 1;
    assert_eq!(later, (back..again).collect::<Vec<_>>(), "one stretch");
    assert_eq!((back, again), WHOLE_STRETCH);
    assert_eq!(
        run.decided(),
        (
            (objects.len() - ESTIMATE - later.len()) as u64,
            later.len() as u64,
            0
        )
    );
}

/// The objects [`the_decision_follows_the_wanted_fraction_both_ways`] reads
/// whole after the estimate. The wanted ones are 10 to 21; object 14 is the
/// first whose last eight hold four of them, and 26 the last.
const WHOLE_STRETCH: (usize, usize) = (14, 27);

/// A budget with room for `margin` requests beyond the whole reads. While a
/// probe is weighed every segment still to be read holds its whole read and
/// one reopen for its rows, and this one a probe and a range besides, so the
/// last segment needs three spare and each one before it one more. A ranged
/// segment then takes one.
#[tokio::test]
async fn a_probe_is_admitted_only_out_of_the_spare_budget() {
    let fixture = Fixture::new(&vec![needles_in(&[5]); 12]).await;
    let free = fixture.run(COUNT_NEEDLE, &Setup::default()).await;
    let whole = fixture.whole_requests(&free);
    assert_eq!(free.requests(), whole + 4);

    for (margin, ranged, declined) in [
        (0, 0, 4),
        (2, 0, 4),
        (3, 1, 3),
        (4, 2, 2),
        (5, 3, 1),
        (6, 4, 0),
    ] {
        let setup = Setup {
            max_requests: Some(whole + margin),
            ..Setup::default()
        };
        let run = fixture.run(COUNT_NEEDLE, &setup).await;
        assert_eq!(run.decided(), (ranged, 4 - ranged, declined), "{margin}");
        assert_eq!(run.requests(), whole + ranged, "{margin}");
        assert_eq!(run.rows, free.rows, "{margin}");
        if margin == 0 {
            assert_eq!(run.gets, fixture.all_whole());
        }
    }
}

/// The last object's needle is in two blocks further apart than one request
/// is worth, so its directory shows two ranges where the estimate expected
/// one. With room the scan reserves the second and reads both; with room for
/// the probe alone it reads the segment whole after it.
#[tokio::test]
async fn a_range_the_estimate_did_not_expect_is_reserved_after_the_probe() {
    let mut objects = vec![needles_in(&[5]); ESTIMATE];
    objects.push(needles_in(&[1, 14]));
    let fixture = Fixture::new(&objects).await;
    let last = &fixture.written[ESTIMATE];
    let two = last.ranged(&[1, 14]);
    assert_eq!(two.len(), 3, "a probe and two ranges");

    let free = fixture.run(COUNT_NEEDLE, &Setup::default()).await;
    assert_eq!(free.gets[ESTIMATE..], two);
    let whole = fixture.whole_requests(&free);
    for (margin, gets, decided) in [
        (4, two.clone(), (1, 0, 0)),
        (3, vec![last.probe(), last.whole()], (0, 1, 0)),
        (2, vec![last.whole()], (0, 1, 1)),
    ] {
        let setup = Setup {
            max_requests: Some(whole + margin),
            ..Setup::default()
        };
        let run = fixture.run(COUNT_NEEDLE, &setup).await;
        assert_eq!(run.gets[ESTIMATE..], gets, "{margin}");
        assert_eq!(run.decided(), decided, "{margin}");
        assert_eq!(run.rows, free.rows, "{margin}");
    }
}

/// A late-materialized TopK owes the scan's budget one whole read per row it
/// keeps. At exactly the whole-read plan's requests no probe is admitted and
/// the statement succeeds; each request beyond admits what it does without a
/// fetch phase.
#[tokio::test]
async fn a_late_materialized_topk_keeps_its_fetch_in_the_budget() {
    let sql = "SELECT * FROM logs WHERE has_word(body, 'needle') \
               ORDER BY severity_num DESC LIMIT 2";
    let fixture = Fixture::new(&vec![needles_in(&[5]); 12]).await;
    let free = fixture.run(sql, &Setup::default()).await;
    let fetch = free.outcome.phase_accounting.phase(QueryPhase::Fetch);
    assert_eq!(fetch.s3_requests(AccountedOp::Get), 2, "both winners");
    assert_eq!(free.decided(), (4, 0, 0));
    let whole = free.requests() - 4;

    for (margin, ranged) in [(0, 0), (2, 0), (3, 1), (6, 4)] {
        let setup = Setup {
            max_requests: Some(whole + margin),
            ..Setup::default()
        };
        let run = fixture.run(sql, &setup).await;
        assert_eq!(run.decided(), (ranged, 4 - ranged, 4 - ranged), "{margin}");
        assert_eq!(run.requests(), whole + ranged, "{margin}");
        assert_eq!(run.rows, free.rows, "{margin}");
    }
}

/// A plan with a second scan has no figure for what follows either of them,
/// so under a bounded budget neither issues a probe, however large the budget.
#[tokio::test]
async fn two_scans_in_one_statement_decline_every_probe() {
    let sql = "SELECT count(*) FROM logs a JOIN logs b ON a.ts = b.ts \
               WHERE has_word(a.body, 'needle') AND has_word(b.body, 'needle')";
    let fixture = Fixture::new(&vec![needles_in(&[5]); 12]).await;
    let setup = Setup {
        max_requests: Some(1_000_000),
        ..Setup::default()
    };
    let run = fixture.run(sql, &setup).await;
    assert_eq!(run.decided(), (0, 8, 8));
    assert_eq!(run.gets.len(), 24);
    let free = fixture.run(sql, &Setup::default()).await;
    assert_eq!(free.decided(), (8, 0, 0));
    assert_eq!(run.rows, free.rows);
}

/// A confirmed `ts` TopK with a read cache is on ADR-5173's threshold route:
/// the rule does not cover it, so no GET of an object is a probe and the
/// bound alone decides which objects are opened.
#[tokio::test]
async fn the_threshold_route_issues_no_probe() {
    let fixture = Fixture::new(&vec![needles_in(&[5]); 12]).await;
    let setup = Setup {
        cache: Some(read_cache()),
        ..Setup::default()
    };
    let sql = "SELECT ts, body FROM logs WHERE has_word(body, 'needle') ORDER BY ts DESC LIMIT 5";
    let run = fixture.run(sql, &setup).await;
    assert_eq!(run.gets, vec![fixture.written[11].whole()]);
    let stats = &run.outcome.stats;
    assert_eq!(stats.segments_skipped_by_threshold, 11);
    assert_eq!(stats.wanted_bytes, WantedBytesStats::default());
}

/// With a read cache and no TopK the rule covers the scan. A repeat on the
/// same cache finds the first eight objects whole there and the other four in
/// ranges, and issues no GET, though with nothing measured one request costs
/// it 6.3 MB. A statement that wants an object the cache holds whole takes it
/// from there.
#[tokio::test]
async fn a_read_cache_serves_both_routes() {
    let fixture = Fixture::new(&vec![needles_in(&[5]); 12]).await;
    let setup = Setup {
        cache: Some(read_cache()),
        ..Setup::default()
    };
    let run = fixture.run(COUNT_NEEDLE, &setup).await;
    let uncached = fixture.run(COUNT_NEEDLE, &Setup::default()).await;
    assert_eq!(run.gets, uncached.gets);
    assert_eq!(run.decided(), (4, 0, 0));
    assert_eq!(run.rows, uncached.rows);

    let repeat = fixture.run(COUNT_NEEDLE, &setup).await;
    assert_eq!(repeat.gets, vec![]);
    assert_eq!(repeat.decided(), (4, 0, 0));
    assert_eq!(repeat.rows, uncached.rows);

    let all_cached = Setup {
        cache: Some(read_cache()),
        policy: Some((LogsFetchPolicy::RequestMinimal, None)),
        ..Setup::default()
    };
    let filled = fixture.run(COUNT_NEEDLE, &all_cached).await;
    assert_eq!(filled.gets, fixture.all_whole());
    let served = fixture
        .run(
            COUNT_NEEDLE,
            &Setup {
                policy: None,
                ..all_cached
            },
        )
        .await;
    assert_eq!(served.gets, vec![]);
    assert_eq!(served.decided(), (0, 4, 0));
}

/// No policy without a derived break-even takes the rule. The GETs pinned
/// here are the ones each policy issues with the rule removed.
#[tokio::test]
async fn policies_without_a_break_even_are_unchanged() {
    let fixture = Fixture::new(&vec![needles_in(&[5]); 12]).await;
    for (policy, explicit, gets, bytes) in [
        (LogsFetchPolicy::ByteMinimal, None, 46, 399_622),
        (LogsFetchPolicy::LatencyFirst, None, 46, 399_622),
        (LogsFetchPolicy::CostBased, Some(REQUEST_COST), 46, 399_622),
        (
            LogsFetchPolicy::RequestMinimal,
            None,
            12,
            bytes_of(&fixture.all_whole()),
        ),
    ] {
        let setup = Setup {
            policy: Some((policy, explicit)),
            ..Setup::default()
        };
        assert_eq!(
            fixture.fetcher(&setup).projection_break_even_bytes(),
            None,
            "{policy:?}"
        );
        let run = fixture.run(COUNT_NEEDLE, &setup).await;
        assert_eq!(
            run.outcome.stats.wanted_bytes,
            WantedBytesStats::default(),
            "{policy:?}"
        );
        assert_eq!(
            (run.gets.len(), bytes_of(&run.gets)),
            (gets, bytes),
            "{policy:?}"
        );
    }
}

/// A range-read segment whose rows need `attrs_raw` is reopened whole for the
/// row path, and the scan's later segments are read whole.
#[tokio::test]
async fn a_reopened_segment_retires_the_rule() {
    let sql = "SELECT ts, tags FROM logs WHERE has_word(body, 'needle') ORDER BY ts, tags";
    let mut objects = vec![needles_in(&[5]); 12];
    objects[ESTIMATE].spill = vec![5];
    let fixture = Fixture::new(&objects).await;
    let free = fixture.run(sql, &Setup::default()).await;
    let spilled = &fixture.written[ESTIMATE];
    let of_spilled: Vec<&Get> = free.gets.iter().filter(|g| g.key == spilled.key).collect();
    assert_eq!(of_spilled.len(), 3, "{of_spilled:?}");
    assert_eq!(
        (of_spilled[0], of_spilled[2]),
        (&spilled.probe(), &spilled.whole())
    );
    assert_eq!(free.decided(), (1, 3, 0));
    assert_eq!(free.gets.len(), 12 + 2);
    assert!(free.rows.contains("t8-320"), "{}", free.rows);

    // The least budget that admits this segment's probe, which covers its
    // reopen and that of each segment after it.
    let whole = fixture.whole_requests(&free);
    let setup = Setup {
        max_requests: Some(whole + 6),
        ..Setup::default()
    };
    let run = fixture.run(sql, &setup).await;
    assert_eq!((run.decided(), run.requests()), ((1, 3, 0), whole + 2));
    assert_eq!(run.rows, free.rows);
}

/// The statement whose rows need `attrs_raw`, so a block with a `tags` cell
/// is reopened for the row path.
const TAGS: &str = "SELECT ts, tags FROM logs WHERE has_word(body, 'needle') ORDER BY ts, tags";

const OFF: Setup = Setup {
    max_requests: None,
    max_bytes: None,
    cache: None,
    policy: None,
    profile: None,
    rule_left_off: true,
};

/// Three later segments are reopened for their rows. At exactly the requests
/// the statement takes with the rule off, it admits no probe and succeeds; at
/// every budget above that it succeeds too, with the same rows.
///
/// FLIP: a reservation of one whole read per segment admits the probe of
/// object 8 at the exact budget, and the statement ends in
/// `RequestBudgetExceeded` at object 11.
#[tokio::test]
async fn a_budget_that_holds_the_whole_plan_holds_its_reopens() {
    let mut objects = vec![needles_in(&[5]); 12];
    for object in &mut objects[ESTIMATE + 1..] {
        object.spill = vec![5];
    }
    let fixture = Fixture::new(&objects).await;
    let off = fixture.run(TAGS, &OFF).await;
    assert_eq!(off.gets.len(), 12 + 3, "one reopen of each spilled segment");

    let mut ranged = Vec::new();
    for margin in 0..=8 {
        let setup = Setup {
            max_requests: Some(off.requests() + margin),
            ..Setup::default()
        };
        let run = fixture.try_run(TAGS, &setup).await;
        let run = run.unwrap_or_else(|err| panic!("{margin} spare: {err}"));
        assert_eq!(run.rows, off.rows, "{margin}");
        if margin == 0 {
            assert_eq!((run.decided(), &run.gets), ((0, 4, 4), &off.gets));
        }
        ranged.push(run.decided().0);
    }
    assert_eq!(ranged, RANGED_BY_MARGIN);
}

/// The segments [`a_budget_that_holds_the_whole_plan_holds_its_reopens`]
/// range-reads at each budget. Object 9 needs, beside the nine requests before
/// it, four for itself and two for each segment after it: 17, two more than
/// the 15 the rule-off run takes. Object 8 needs 18. The reopen of object 9
/// retires the rule, so no budget range-reads a third.
const RANGED_BY_MARGIN: [u64; 9] = [0, 0, 1, 2, 2, 2, 2, 2, 2];

/// One segment whose blocks 1, 9 and 14 are reopened for their rows, with a
/// clean block between each two. It is range-read at the requests the rule-off
/// run takes: the budget has room for two reopens beside the probe and its
/// range, so after the second the segment stays on the row path, which reads
/// blocks 12 and 14 from the bytes it holds. Without a budget it is reopened
/// three times.
///
/// FLIP: returning to the columnar path after every reopen issues the third
/// and ends in `RequestBudgetExceeded`.
#[tokio::test]
async fn a_segment_reopened_again_and_again_stays_within_the_budget() {
    let mut objects = vec![needles_in(&[5]); ESTIMATE];
    objects.push(Object {
        spill: vec![1, 9, 14],
        ..needles_in(&[1, 5, 9, 12, 14])
    });
    let fixture = Fixture::new(&objects).await;
    let last = &fixture.written[ESTIMATE];
    let whole = |times: usize| vec![last.whole(); times];

    let off = fixture.run(TAGS, &OFF).await;
    assert_eq!(off.gets_of(last), whole(1 + 3));
    let free = fixture.run(TAGS, &Setup::default()).await;
    let gets = free.gets_of(last);
    let (opened, reopens) = gets.split_at(2);
    assert_eq!(opened[0], last.probe());
    assert!(opened[1] != last.whole(), "a range");
    assert_eq!(reopens, whole(3));
    assert_eq!(free.rows, off.rows);

    let exact = Setup {
        max_requests: Some(off.requests()),
        ..Setup::default()
    };
    let run = fixture.run(TAGS, &exact).await;
    assert_eq!(run.gets_of(last), gets[..4]);
    assert_eq!(run.requests(), off.requests());
    assert_eq!(run.rows, off.rows);
}

/// The last object's directory shows two ranges where the estimate expected
/// one, so its open falls back to a whole read when the request budget has no
/// room for the second. At exactly the rule-off run's bytes the probe is not
/// issued; with room for the bytes of everything it promises, it is.
///
/// FLIP: a reservation in requests alone issues the probe, and at three spare
/// requests the statement ends in `TooManyBytesScanned`, one probe over.
#[tokio::test]
async fn a_probe_is_admitted_only_out_of_the_spare_bytes() {
    let mut objects = vec![needles_in(&[5]); ESTIMATE];
    objects.push(needles_in(&[1, 14]));
    let fixture = Fixture::new(&objects).await;
    let last = &fixture.written[ESTIMATE];
    let off = fixture.run(COUNT_NEEDLE, &OFF).await;
    let run = |requests: u64, bytes: u64| {
        let setup = Setup {
            max_requests: Some(off.requests() + requests),
            max_bytes: Some(off.bytes() + bytes),
            ..Setup::default()
        };
        let fixture = &fixture;
        async move { fixture.try_run(COUNT_NEEDLE, &setup).await }
    };
    for requests in 0..=5 {
        let run = run(requests, 0).await;
        let run = run.unwrap_or_else(|err| panic!("{requests} spare: {err}"));
        assert_eq!((run.bytes(), run.decided()), (off.bytes(), (0, 1, 1)));
        assert_eq!(run.rows, off.rows);
    }

    // Beside its whole read: the reopen's, the probe and both ranges.
    let ranges = bytes_of(&last.ranges(&[1, 14], GAP).0);
    let spare = last.size + PROBE + ranges;
    let admitted = run(5, spare).await.expect("statement executes");
    assert_eq!(admitted.gets_of(last), last.ranged(&[1, 14]));
    let refused = run(5, spare - 1).await.expect("statement executes");
    assert_eq!(refused.gets_of(last), [last.probe(), last.whole()]);
    assert_eq!((&admitted.rows, &refused.rows), (&off.rows, &off.rows));
}

/// A range-read segment is counted as a ranged open and one read whole as a
/// whole-object open, each once, whether the rule never probed it or gave up
/// after the probe; a reopen for rows counts neither.
///
/// FLIP: counting every unplanned segment as a whole-object open before the
/// rule decides it reports twelve and none.
#[tokio::test]
async fn an_open_is_counted_by_how_it_was_read() {
    let shapes = |run: &Run| {
        let opens = &run.outcome.accounting;
        (opens.logs_ranged_opens, opens.logs_whole_object_opens)
    };
    let mut objects = vec![needles_in(&[5]); 12];
    objects[11].spill = vec![5];
    let fixture = Fixture::new(&objects).await;
    let on = fixture.run(TAGS, &Setup::default()).await;
    assert_eq!(on.gets_of(&fixture.written[11]).len(), 3, "reopened");
    assert_eq!((shapes(&on), on.decided()), ((4, 8), (4, 0, 0)));
    assert_eq!(shapes(&fixture.run(TAGS, &OFF).await), (0, 12));

    let mut objects = vec![needles_in(&[5]); ESTIMATE];
    objects.push(needles_in(&[1, 14]));
    let fixture = Fixture::new(&objects).await;
    let off = fixture.run(COUNT_NEEDLE, &OFF).await;
    let probed_only = Setup {
        max_requests: Some(off.requests() + 3),
        ..Setup::default()
    };
    let run = fixture.run(COUNT_NEEDLE, &probed_only).await;
    assert_eq!(run.gets_of(&fixture.written[ESTIMATE]).len(), 2);
    assert_eq!(shapes(&run), (0, 9));
}

/// The rows of a projection of `ts`, the body, a record attribute and a
/// stream attribute are the rule-off run's, cell for cell, under a word, an
/// attribute equality and a substring predicate. The last prunes no block, so
/// its ranges are every row group's columns with `blob` left out.
///
/// FLIP: a ranged read that leaves out a projected chunk fails its decode, and
/// one of the wrong block's chunks returns other rows.
#[tokio::test]
async fn range_read_rows_are_the_whole_reads_rows() {
    let object = Object {
        blob_chars: 700,
        coded: true,
        ..needles_in(&[5, 6])
    };
    let fixture = Fixture::new(&vec![object; 12]).await;
    for (predicate, blocks) in [
        ("has_word(body, 'needle')", 2),
        ("code = 'hit-6'", 1),
        ("code LIKE '%it-5%' AND has_word(body, 'row')", 1),
    ] {
        let sql = format!(
            "SELECT ts, body, code, \"service.name\" FROM logs WHERE {predicate} ORDER BY ts"
        );
        let off = fixture.run(&sql, &OFF).await;
        let on = fixture.run(&sql, &Setup::default()).await;
        assert_eq!(on.decided(), (4, 0, 0), "{predicate}");
        assert_eq!(off.gets, fixture.all_whole(), "{predicate}");
        assert!(on.bytes() < off.bytes(), "{predicate}");
        assert_eq!(on.rows, off.rows, "{predicate}");
        let rows: usize = on
            .outcome
            .output
            .batches()
            .iter()
            .map(|b| b.num_rows())
            .sum();
        assert_eq!(rows, 12 * blocks * ROWS_PER_BLOCK, "{predicate}");
        for service in ["| api ", "| web "] {
            assert_eq!(on.rows.matches(service).count(), rows / 2, "{predicate}");
        }
    }
}

/// Where bytes are billed a request must also be worth its price in bytes. At
/// a transfer price that makes one 400-nanodollar request worth a megabyte,
/// more than any of these objects, every segment is read whole; at one that
/// makes it worth a kilobyte, and where bytes are free, the time alone
/// decides and the later four are range-read.
///
/// FLIP: a rule that is given no price range-reads four under all three.
#[tokio::test]
async fn a_billed_byte_price_changes_the_decision() {
    let fixture = Fixture::new(&vec![needles_in(&[5]); 12]).await;
    for (nanodollars_per_gib, price_bytes, decided) in [
        (0, None, (4, 0, 0)),
        (400 << 20, Some(1 << 10), (4, 0, 0)),
        (400 << 10, Some(1 << 20), (0, 4, 0)),
    ] {
        let setup = Setup {
            profile: Some(StoreCostProfile {
                transfer_nanodollars_per_gib: nanodollars_per_gib,
                ..StoreCostProfile::reference()
            }),
            ..Setup::default()
        };
        let cost = fixture.fetcher(&setup).request_cost();
        assert_eq!(cost.price_bytes, price_bytes);
        let run = fixture.run(COUNT_NEEDLE, &setup).await;
        assert_eq!(run.decided(), decided, "{nanodollars_per_gib}");
    }
}
