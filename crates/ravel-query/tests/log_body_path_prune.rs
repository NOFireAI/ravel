//! What a prune arm on a declared log body path changes in the bytes the block
//! fetcher reads (ADR-5699, issue #5763): the pages of the blocks the arm
//! keeps, from an object that lists the path and type, and the pages of every
//! block from one that does not.
//!
//! Page extents are worked out from the written object's own page directory,
//! and every read is checked against the GETs the store served.

#![allow(clippy::expect_used)]

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use ravel_catalog::{SegmentLevel, SegmentRef};
use ravel_logseg::body_path::{BODY_COLUMN_PREFIX, encode_body_path};
use ravel_logseg::footer::{self, LogFooter, VERSION_6, WriteVersion, kind};
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{
    AttrValue, BodyPathColumn, BodyPathType, ColumnSelection, FieldSel, FieldType, LogRecord,
    Predicate, RlogConfig, RlogReader, RlogWriter, SegmentDirectories, stream_attrs_bytes,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_query::{BlockRangeFetcher, LogQuery, LogSegmentFetcher};
use ravel_types::TenantHash;
use ravel_types::accounting::{AccountedOp, QueryAccounting};
use uuid::Uuid;

const TENANT: TenantHash = TenantHash([7u8; 16]);
const KEY: &str = "t/logs/body-path.rlog";
const BLOCKS: u32 = 8;
const ROWS_PER_BLOCK: u32 = 32;

type Extents = Vec<(u64, u64)>;

/// Logs the `[start, end)` of every GET.
struct RecordingStore {
    inner: MemoryStore,
    gets: Mutex<Extents>,
}

#[async_trait]
impl ObjectStoreBackend for RecordingStore {
    async fn put(&self, k: &str, d: Bytes, o: PutOptions) -> Result<PutOutcome, StoreError> {
        self.inner.put(k, d, o).await
    }
    async fn get(&self, k: &str, r: GetRange) -> Result<GetOutcome, StoreError> {
        let got = self.inner.get(k, r).await?;
        let len = got.data.len() as u64;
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

/// Pseudo-random letters, so compression keeps the body pages large.
fn filler(seed: u64, chars: usize) -> String {
    let mut state = seed;
    (0..chars)
        .map(|_| {
            state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z ^= z >> 27;
            char::from(b'a' + (z % 26) as u8)
        })
        .collect()
}

fn path(key: &str) -> Vec<String> {
    vec![key.to_string()]
}

/// Row `i` has `n` = `i` and `code` naming its block. Attributes of the SQL
/// name, the FIELD_DIR name and the reserved name of both paths hold one value
/// no predicate here keeps.
fn records() -> Vec<LogRecord> {
    let resource = vec![("service.name".to_string(), AttrValue::Str("api".into()))];
    let mut attrs = Vec::new();
    for (key, value) in [
        ("n", AttrValue::I64(-5)),
        ("code", AttrValue::Str("other".into())),
    ] {
        let encoded = encode_body_path(&[key]);
        attrs.push((key.to_string(), value.clone()));
        attrs.push((format!("{BODY_COLUMN_PREFIX}{encoded}"), value.clone()));
        attrs.push((encoded, value));
    }
    (0..BLOCKS * ROWS_PER_BLOCK)
        .map(|i| LogRecord {
            stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1.0", &[]),
            stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
            ts_ns: i64::from(i),
            observed_ts_ns: i64::from(i),
            severity_num: 9,
            severity_text: "INFO".into(),
            body: format!(
                r#"{{"n":{i},"code":"c{}","pad":"{}"}}"#,
                i / ROWS_PER_BLOCK,
                filler(u64::from(i), 400)
            ),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: attrs.clone(),
        })
        .collect()
}

struct Fixture {
    store: Arc<RecordingStore>,
    bytes: Vec<u8>,
    seg: SegmentRef,
    /// Whether the object lists `n` as `i64` and `code` as `str`.
    lists: bool,
}

impl Fixture {
    async fn new(lists: bool) -> Self {
        let cfg = RlogConfig {
            block_target_records: ROWS_PER_BLOCK as usize,
            ..RlogConfig::default()
        };
        let identity = ObjectIdentity {
            tenant_hash: TENANT.0,
            shard: 0,
            writer_id: [2u8; 16],
            writer_epoch: 1,
            writer_seq: 1,
        };
        let column = |key: &str, ty| BodyPathColumn {
            path: path(key),
            ty,
            postings: true,
            key_index: false,
        };
        let columns = if lists {
            vec![
                column("n", BodyPathType::I64),
                column("code", BodyPathType::Str),
            ]
        } else {
            Vec::new()
        };
        let code = encode_body_path(&["code"]);
        let mut writer = RlogWriter::new(cfg, identity)
            .with_write_version(WriteVersion::new(VERSION_6).expect("in the window"))
            .with_body_paths(columns)
            .with_indexed_fields(vec![
                "code".to_string(),
                format!("{BODY_COLUMN_PREFIX}{code}"),
                code,
            ]);
        for record in records() {
            writer.push(record).expect("push");
        }
        let bytes = writer.finish().expect("finish");
        let store = Arc::new(RecordingStore {
            inner: MemoryStore::new(),
            gets: Mutex::default(),
        });
        store
            .put(KEY, Bytes::from(bytes.clone()), PutOptions::default())
            .await
            .expect("put");
        let rows = BLOCKS * ROWS_PER_BLOCK;
        let seg = SegmentRef {
            data_object_key: KEY.to_string(),
            object_size: bytes.len() as u64,
            min_event_ts_ns: 0,
            max_event_ts_ns: i64::from(rows) - 1,
            ingest_hour_bucket: 0,
            sample_count: u64::from(rows),
            series_count: 0,
            shard: 0,
            content_hash: *blake3::hash(&bytes).as_bytes(),
            writer_id: Uuid::from_u128(1),
            writer_epoch: 1,
            writer_seq: 1,
            created_unix_ns: 0,
            level: SegmentLevel::L0,
            segment_format_version: u32::from(VERSION_6),
            declared_column_stats: Default::default(),
        };
        Fixture {
            store,
            bytes,
            seg,
            lists,
        }
    }

    /// The path's column where the object has one, the body where it does not.
    fn columns(&self) -> ColumnSelection {
        let columns = ColumnSelection::fixed_only().with_body_path(path("n"), BodyPathType::I64);
        if self.lists {
            columns
        } else {
            columns.with_body()
        }
    }

    /// Where BLOCKS ends, so a probe from here to the end holds every other
    /// section.
    fn tail(&self) -> (u64, u64) {
        let footer = footer::open(&self.bytes).expect("footer");
        let blocks = footer.section(kind::BLOCKS).expect("BLOCKS");
        (blocks.offset + blocks.len, self.seg.object_size)
    }

    /// The pages of [`Self::columns`] in `blocks`, adjacent ones joined.
    fn pages(&self, blocks: &[u32]) -> Extents {
        let base = footer::open(&self.bytes)
            .expect("footer")
            .section(kind::BLOCKS)
            .expect("BLOCKS")
            .offset;
        let dirs = RlogReader::new(&self.bytes, &RlogConfig::default())
            .expect("reader")
            .directories();
        assert_eq!(dirs.page_dir().groups.len(), 1, "one group of every block");
        let selected: HashSet<u32> = self
            .columns()
            .resolve(dirs.field_dir())
            .expect("a narrow selection");
        let mut pages: Extents = dirs
            .page_dir()
            .projected_page_ranges(0, blocks, Some(&selected))
            .expect("pages")
            .into_iter()
            .map(|(offset, len)| (base + offset, base + offset + len))
            .collect();
        pages.sort_unstable();
        let mut runs: Extents = Vec::new();
        for (start, end) in pages {
            match runs.last_mut() {
                Some(last) if last.1 == start => last.1 = end,
                _ => runs.push((start, end)),
            }
        }
        runs
    }

    fn fetcher(&self) -> LogSegmentFetcher {
        let store = Arc::clone(&self.store) as Arc<dyn ObjectStoreBackend>;
        let (start, end) = self.tail();
        LogSegmentFetcher::new(Arc::clone(&store))
            .with_block_range(
                BlockRangeFetcher::new(store)
                    .with_suffix_len(end - start)
                    // No crossover to a whole read, however much is kept.
                    .with_coverage_threshold(2.0)
                    .with_coalesce_gap(0),
            )
            .with_block_range_threshold(0)
    }

    /// The GETs since the last call, in object order.
    fn take_gets(&self) -> Extents {
        let mut gets = std::mem::take(&mut *self.store.gets.lock().expect("gets"));
        gets.sort_unstable();
        gets
    }

    /// The rows of a scan with `prune`, as timestamps, and its GETs without the
    /// tail probe.
    async fn scan(&self, prune: &[Predicate]) -> (Vec<i64>, Extents) {
        let accounting = QueryAccounting::new();
        self.take_gets();
        let mut scan = self
            .fetcher()
            .scan_accounted_with_tenant(
                &self.seg,
                TENANT,
                &query(prune),
                &self.columns(),
                &accounting,
            )
            .await
            .expect("scan")
            .expect("in the window");
        let mut gets = self.take_gets();
        assert_eq!(
            accounting.snapshot().s3_bytes(AccountedOp::Get),
            bytes_of(&gets)
        );
        assert_eq!(gets.pop(), Some(self.tail()), "the probe");
        let mut rows = Vec::new();
        while let Some(block) = scan.next_block().expect("decode") {
            rows.extend(block.iter().map(|r| r.ts_ns));
        }
        assert_eq!(self.take_gets(), [], "the decode reads no more");
        (rows, gets)
    }

    /// The blocks a plan keeps for `prune`, the same from the directories and
    /// tail sections alone as from the open of the blocks.
    async fn plan(&self, prune: &[Predicate]) -> Vec<usize> {
        let tail = self.tail_plan(prune).await.0;
        let opened = self
            .fetcher()
            .plan_segment(&self.seg, TENANT, &query(prune), &QueryAccounting::new())
            .await
            .expect("plan")
            .expect("in the window");
        assert_eq!(tail, opened.0, "{prune:?}");
        tail
    }

    /// The plan a SQL scan makes, which reads no block.
    async fn tail_plan(
        &self,
        prune: &[Predicate],
    ) -> (Vec<usize>, Arc<SegmentDirectories>, LogFooter) {
        self.take_gets();
        let accounting = QueryAccounting::new();
        let planned = self
            .fetcher()
            .plan_segment_keyed(&self.seg, TENANT, &query(prune), &accounting, &accounting)
            .await
            .expect("plan");
        let (survivors, dirs, _, footer, whole) = planned.plan.expect("in the window");
        assert!(whole.is_none(), "{prune:?}: a whole read");
        let (tail, _) = self.tail();
        assert!(
            self.take_gets().iter().all(|(start, _)| *start >= tail),
            "{prune:?}: a block was read"
        );
        (survivors, dirs, footer.expect("the plan's footer"))
    }
}

fn bytes_of(extents: &[(u64, u64)]) -> u64 {
    extents.iter().map(|(start, end)| end - start).sum()
}

fn query(prune: &[Predicate]) -> LogQuery {
    prune
        .iter()
        .cloned()
        .fold(LogQuery::new(0, i64::MAX), LogQuery::with_prune)
}

fn n_between(min: i64, max: i64) -> Predicate {
    Predicate::NumRange {
        field: FieldSel::BodyPath(path("n")),
        ty: FieldType::I64,
        min: Some(min as u64),
        max: Some(max as u64),
    }
}

fn code_is(code: &str) -> Predicate {
    Predicate::Equals {
        field: FieldSel::BodyPath(path("code")),
        value: AttrValue::Str(code.to_string()),
    }
}

/// The rows of `blocks`, by timestamp.
fn rows_of(blocks: &[u32]) -> Vec<i64> {
    blocks
        .iter()
        .flat_map(|b| b * ROWS_PER_BLOCK..(b + 1) * ROWS_PER_BLOCK)
        .map(i64::from)
        .collect()
}

/// A numeric arm on a listed path fetches the pages of the blocks it keeps and
/// decodes those blocks. On an object that does not list the path it fetches
/// and decodes what no arm does.
#[tokio::test]
async fn a_numeric_body_path_arm_fetches_the_kept_blocks_of_a_listing_object_only() {
    let every: Vec<u32> = (0..BLOCKS).collect();
    // Row 170 is in block 5, rows 90 to 100 in blocks 2 and 3.
    let cases = [
        (n_between(170, 170), vec![5]),
        (n_between(90, 100), vec![2, 3]),
        (n_between(1_000, 2_000), vec![]),
    ];
    let listed = Fixture::new(true).await;
    let unlisted = Fixture::new(false).await;
    let (rows, all) = listed.scan(&[]).await;
    assert_eq!(rows, rows_of(&every));
    assert_eq!(all, listed.pages(&every));
    let (rows, all_bodies) = unlisted.scan(&[]).await;
    assert_eq!(rows, rows_of(&every));
    assert_eq!(all_bodies, unlisted.pages(&every));
    assert!(bytes_of(&all_bodies) > 50_000, "real bodies");

    for (arm, kept) in cases {
        let arm = std::slice::from_ref(&arm);
        let (rows, gets) = listed.scan(arm).await;
        assert_eq!(rows, rows_of(&kept), "{arm:?}");
        assert_eq!(gets, listed.pages(&kept), "{arm:?}");
        assert!(bytes_of(&gets) < bytes_of(&all), "{arm:?}");

        let (rows, gets) = unlisted.scan(arm).await;
        assert_eq!(rows, rows_of(&every), "{arm:?}");
        assert_eq!(gets, all_bodies, "{arm:?}");
    }
}

/// The plan, which names the blocks a striped scan then fetches, resolves
/// numeric and POSTINGS arms of a listed path, and keeps every block of an
/// object that does not list it or lists it at another type.
#[tokio::test]
async fn a_plan_resolves_body_path_arms_against_the_pair_the_object_lists() {
    let every: Vec<usize> = (0..BLOCKS as usize).collect();
    let n_as_str = Predicate::Equals {
        field: FieldSel::BodyPath(path("n")),
        value: AttrValue::Str("170".to_string()),
    };
    let code_as_i64 = Predicate::NumRange {
        field: FieldSel::BodyPath(path("code")),
        ty: FieldType::I64,
        min: Some(170),
        max: Some(170),
    };
    let listed = Fixture::new(true).await;
    let unlisted = Fixture::new(false).await;
    for (prune, kept) in [
        (vec![n_between(170, 170)], vec![5]),
        (vec![code_is("c5")], vec![5]),
        (vec![code_is("absent")], vec![]),
        (vec![code_is("c5"), n_between(0, 10)], vec![]),
        (vec![code_is("c0"), n_between(0, 10)], vec![0]),
        (vec![n_as_str], every.clone()),
        (vec![code_as_i64], every.clone()),
    ] {
        assert_eq!(listed.plan(&prune).await, kept, "{prune:?}");
        assert_eq!(unlisted.plan(&prune).await, every, "{prune:?}");
    }
}

/// The blocks a plan kept by POSTINGS are the only ones whose pages the subset
/// scan over them fetches.
#[tokio::test]
async fn a_postings_body_path_arm_fetches_the_one_block_it_keeps() {
    let fixture = Fixture::new(true).await;
    let prune = [code_is("c5")];
    let (survivors, dirs, footer) = fixture.tail_plan(&prune).await;
    assert_eq!(survivors, [5]);
    let mut scan = fixture
        .fetcher()
        .scan_accounted_with_tenant_subset_raw(
            &fixture.seg,
            TENANT,
            &query(&prune),
            &fixture.columns(),
            &survivors,
            &survivors,
            Some(&footer),
            None,
            Some(&dirs),
            &QueryAccounting::new(),
        )
        .await
        .expect("scan")
        .expect("in the window");
    let mut rows = Vec::new();
    while let Some(block) = scan.next_block().expect("decode") {
        rows.extend(block.iter().map(|r| r.ts_ns));
    }
    assert_eq!(rows, rows_of(&[5]));
    let (tail, _) = fixture.tail();
    let gets: Extents = fixture
        .take_gets()
        .into_iter()
        .filter(|(start, _)| *start < tail)
        .collect();
    assert_eq!(gets, fixture.pages(&[5]));
}
