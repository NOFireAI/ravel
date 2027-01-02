//! Which objects a fold reads for its name postings, and that what it
//! publishes is what a build over the same entries from nothing publishes.

use std::ops::Range;

use proptest::prelude::*;
use ravel_segment::{CompactionMetaV4, RunInputV7, SeriesInputV7, SeriesValues, ValueKind};

use super::merged_postings::drop_postings;
use super::*;
use crate::fold::postings_build::POSTINGS_WHOLE_OBJECT_MAX_BYTES;

/// Yields a held GET waits through: enough for every GET the fold has started
/// to be in flight beside it.
const HOLD_YIELDS: usize = 64;

/// How a [`TraceStore`] delays data object GETs. By `yield_now` alone.
#[derive(Clone, Copy, PartialEq)]
enum Gate {
    Open,
    /// Each GET waits [`HOLD_YIELDS`].
    HoldEach,
    /// The n-th GET the store sees waits longest, so of the GETs in flight
    /// together the latest started finishes first.
    LastFirst,
}

#[derive(Default)]
struct Trace {
    gets: Vec<(String, GetRange, u64)>,
    finished: Vec<String>,
    in_flight: usize,
    peak: usize,
    started: usize,
}

/// Records every data object GET (key, range, bytes returned), the order they
/// finish in, and the most in flight at once.
struct TraceStore {
    inner: Arc<MemoryStore>,
    gate: Gate,
    trace: parking_lot::Mutex<Trace>,
}

impl TraceStore {
    fn over(inner: &Arc<MemoryStore>, gate: Gate) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::clone(inner),
            gate,
            trace: parking_lot::Mutex::default(),
        })
    }

    /// The trace since the last call.
    fn take(&self) -> Trace {
        std::mem::take(&mut *self.trace.lock())
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for TraceStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<ravel_object_store::PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }

    async fn get(
        &self,
        key: &str,
        range: GetRange,
    ) -> Result<ravel_object_store::GetOutcome, StoreError> {
        if !key.ends_with(".rseg") {
            return self.inner.get(key, range).await;
        }
        let nth = {
            let mut trace = self.trace.lock();
            trace.started += 1;
            trace.in_flight += 1;
            trace.peak = trace.peak.max(trace.in_flight);
            trace.started
        };
        let yields = match self.gate {
            Gate::Open => 0,
            Gate::HoldEach => HOLD_YIELDS,
            Gate::LastFirst => HOLD_YIELDS * (64 - nth.min(63)),
        };
        for _ in 0..yields {
            tokio::task::yield_now().await;
        }
        let got = self.inner.get(key, range).await;
        let mut trace = self.trace.lock();
        trace.in_flight -= 1;
        let bytes = got.as_ref().map_or(0, |got| got.data.len() as u64);
        trace.gets.push((key.to_string(), range, bytes));
        trace.finished.push(key.to_string());
        got
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.inner.head(key).await
    }

    async fn list(
        &self,
        prefix: &str,
        page: Option<ravel_object_store::PageToken>,
    ) -> Result<ravel_object_store::ListPage, StoreError> {
        self.inner.list(prefix, page).await
    }

    async fn list_delimited(
        &self,
        prefix: &str,
    ) -> Result<ravel_object_store::DelimitedList, StoreError> {
        self.inner.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }

    fn capabilities(&self) -> ravel_object_store::Capabilities {
        self.inner.capabilities()
    }
}

/// A time inside ingest hour `hour`.
fn at(hour: u32) -> i64 {
    i64::from(hour) * NS_PER_HOUR + NS_PER_HOUR / 2
}

async fn l0(store: &MemoryStore, shard: u32, seq: u64, hour: u32, names: &[&str]) -> CommitRecord {
    let writer = Uuid::from_u128(u128::from(seq) + 1);
    publish_real_segment(store, shard, writer, seq, hour, at(hour), names).await
}

fn l0_key(record: &CommitRecord) -> String {
    keys::reconstruct_data_key(record).expect("data key")
}

/// Writes the merged object of `(shard, hour)` and `input_set_hash` holding
/// one series of `samples` pseudo-random samples per name, and returns its
/// part and key.
async fn merged_part(
    store: &MemoryStore,
    (shard, hour): (u32, u32),
    input_set_hash: &[u8],
    names: &[&str],
    samples: usize,
) -> (CompactionPart, String) {
    let tenant_id = TenantId::new("postings-carry");
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let series = names
        .iter()
        .map(|name| {
            let labels = LabelSet::new(vec![Label {
                name: METRIC_NAME_LABEL.to_string(),
                value: (*name).to_string(),
            }])
            .expect("labels");
            let series_id = SeriesId::compute(&tenant_id, name, &labels).expect("series id");
            let points = (0..samples)
                .map(|i| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    Sample {
                        ts_ns: at(hour) + i as i64,
                        value: (state >> 11) as f64,
                    }
                })
                .collect();
            let values = SeriesValues::Scalar(points);
            let run = ravel_segment::encode_run_v4(&series_id, at(hour), 1, 1, &values);
            SeriesInputV7 {
                series_id,
                labels,
                value_kind: ValueKind::Scalar,
                runs: vec![RunInputV7 {
                    run: run.expect("run"),
                    provenance: None,
                }],
            }
        })
        .collect();
    let meta = CompactionMetaV4 {
        ingest_hour_bucket: hour,
        input_set_hash: input_set_hash.try_into().expect("32 bytes"),
        part_index: 0,
        level: 1,
    };
    let identity = SegmentIdentity {
        tenant_hash: tenant().0,
        shard,
        writer_id: Uuid::from_u128(0xC0).to_string(),
        writer_epoch: 0,
        writer_seq: 0,
    };
    let bounds = IngestBounds {
        min_ingest_ts_ns: at(hour),
        max_ingest_ts_ns: at(hour),
    };
    let written = SegmentWriter::write_v7_with_provenance(series, identity, bounds, meta, vec![])
        .expect("write");
    let part = CompactionPart {
        part_index: 0,
        first_series_id: vec![0u8; 16],
        last_series_id: vec![0xffu8; 16],
        content_hash: written.summary.blake3.to_vec(),
        object_size: written.bytes.len() as u64,
        sample_count: written.summary.sample_count,
        series_count: written.summary.series_count,
        run_count: names.len() as u64,
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        segment_format_version: u32::from(ravel_segment::VERSION_V7),
        declared_column_stats: Vec::new(),
    };
    let key = keys::l1_part_key(
        &tenant(),
        Signal::Metrics,
        shard,
        hour,
        &hex::encode(&input_set_hash[..8]),
        0,
        &hex::encode(&part.content_hash[..8]),
    )
    .expect("key");
    publish::put_data_object(store, &key, written.bytes)
        .await
        .expect("put");
    (part, key)
}

/// A late compaction of `inputs` into one object of `samples` samples a name.
/// Returns the object's key.
async fn compact_sized(
    store: &MemoryStore,
    inputs: &[&CommitRecord],
    names: &[&str],
    samples: usize,
) -> String {
    let (shard, hour) = (inputs[0].shard, inputs[0].ingest_hour_bucket);
    let mut record = publish_compaction(store, shard, hour, inputs, at(hour) + 1).await;
    let (part, key) =
        merged_part(store, (shard, hour), &record.input_set_hash, names, samples).await;
    record.parts = vec![part];
    let record_key = keys::compaction_record_key_for(&record).expect("record key");
    let bytes = Bytes::from(record.encode_to_vec());
    store
        .put(&record_key, bytes, PutOptions::default())
        .await
        .expect("put record");
    key
}

async fn compact(store: &MemoryStore, inputs: &[&CommitRecord], names: &[&str]) -> String {
    compact_sized(store, inputs, names, 1).await
}

/// An erasure rewrite of `inputs`. Returns its output's key.
async fn rewrite(store: &MemoryStore, inputs: &[&CommitRecord], names: &[&str]) -> String {
    let (shard, hour) = (inputs[0].shard, inputs[0].ingest_hour_bucket);
    let mut record = publish_rewrite(store, shard, hour, inputs, at(hour) + 2).await;
    let (part, key) = merged_part(store, (shard, hour), &record.input_set_hash, names, 1).await;
    record.parts = vec![part];
    let record_key = keys::rewrite_record_key_for(&record).expect("record key");
    store
        .put(
            &record_key,
            erasure::encode_rewrite(&record),
            PutOptions::default(),
        )
        .await
        .expect("put record");
    key
}

/// The `.npost` HEAD names.
async fn npost(store: &MemoryStore) -> Bytes {
    let head = read_head(store).await;
    let key = head.postings.expect("a postings ref").key;
    let got = store.get(&key, GetRange::Full).await.expect("postings");
    got.data
}

/// A copy of `store` without its catalog, so a fold over it starts from
/// nothing.
async fn without_catalog(store: &MemoryStore) -> Arc<MemoryStore> {
    let copy = Arc::new(MemoryStore::new());
    for meta in list_all(store, "t/").await.expect("list") {
        if !meta.key.contains("/catalog/") {
            let got = store.get(&meta.key, GetRange::Full).await.expect("get");
            copy.put(&meta.key, got.data, PutOptions::default())
                .await
                .expect("put");
        }
    }
    copy
}

/// The `.npost` of one fold through `hour` from nothing over the records and
/// objects of `store`.
async fn npost_from_nothing(store: &MemoryStore, config: &CatalogConfig, hour: u32) -> Bytes {
    let copy = without_catalog(store).await;
    let catalog = Catalog::new(copy.clone(), *config).expect("catalog");
    let report = fold_through(&catalog, Signal::Metrics, hour).await;
    assert!(report.rebuilt || report.previous_watermark_hour.is_none());
    npost(&copy).await
}

/// The names of the postings HEAD names, each with the keys of the objects at
/// its ordinals.
async fn names_of(store: &MemoryStore) -> BTreeMap<String, Vec<String>> {
    let head = read_head(store).await;
    let entries = collect_head_entries(store, &head).await;
    let parts: Vec<[u8; 32]> = head
        .parts
        .iter()
        .map(|part| part.blake3.as_slice().try_into().expect("32 bytes"))
        .collect();
    let limits = snapshot_format::PostingsLimits::default();
    snapshot_format::decode_postings(&npost(store).await, &limits, &parts)
        .expect("decode")
        .names
        .into_iter()
        .map(|posting| {
            let held = posting.ordinals.iter();
            let keys = held.map(|&o| entry_object_key(&entries[o as usize]));
            (posting.name, keys.collect())
        })
        .collect()
}

fn whole_gets(trace: &Trace) -> Vec<String> {
    let mut keys: Vec<String> = trace
        .gets
        .iter()
        .map(|(key, range, _)| {
            assert_eq!(*range, GetRange::Full, "{key}");
            key.clone()
        })
        .collect();
    keys.sort_unstable();
    keys
}

fn sorted(mut keys: Vec<String>) -> Vec<String> {
    keys.sort_unstable();
    keys
}

/// Hours 1 to 10 of two shards, two objects each, folded through hour 10 into
/// parts of at most nine entries. Every object holds a name of its own, one
/// shared with others, and `up`.
struct Folded {
    inner: Arc<MemoryStore>,
    store: Arc<TraceStore>,
    catalog: Catalog,
    config: CatalogConfig,
    records: Vec<CommitRecord>,
}

impl Folded {
    async fn forty_entries() -> Self {
        let inner = Arc::new(MemoryStore::new());
        let mut records = Vec::new();
        for hour in 1..=10u32 {
            for shard in 0..2u32 {
                for _ in 0..2 {
                    let seq = records.len() as u64 + 1;
                    let (own, shared) = (format!("own_{seq}"), format!("shared_{}", seq % 7));
                    let names = [own.as_str(), shared.as_str(), "up"];
                    records.push(l0(&inner, shard, seq, hour, &names).await);
                }
            }
        }
        let store = TraceStore::over(&inner, Gate::Open);
        let config = CatalogConfig {
            snapshot_part_max_entries: 9,
            ..config(2)
        };
        let catalog = Catalog::new(store.clone(), config).expect("catalog");
        let report = fold_through(&catalog, Signal::Metrics, 10).await;
        assert!(report.postings_built, "{report:?}");
        assert_eq!(report.entry_count, 40, "{report:?}");
        assert!(report.parts_total >= 4, "{report:?}");
        assert_eq!(store.take().gets.len(), 40);
        Self {
            inner,
            store,
            catalog,
            config,
            records,
        }
    }

    /// The two records of `(shard, hour)`.
    fn of(&self, shard: u32, hour: u32) -> [&CommitRecord; 2] {
        let mut found = self
            .records
            .iter()
            .filter(|r| r.shard == shard && r.ingest_hour_bucket == hour);
        [found.next().expect("first"), found.next().expect("second")]
    }

    /// Folds the next hour, which holds nothing, and checks that the postings
    /// read exactly `expected` and equal a build from nothing.
    async fn refold_reads(&self, expected: Vec<String>, entry_count: u64) {
        let report = fold_through(&self.catalog, Signal::Metrics, 11).await;
        assert!(report.postings_built && !report.rebuilt, "{report:?}");
        assert_eq!(report.entry_count, entry_count, "{report:?}");
        assert_eq!(whole_gets(&self.store.take()), sorted(expected));
        assert_eq!(
            npost(&self.inner).await,
            npost_from_nothing(&self.inner, &self.config, 11).await
        );
    }
}

#[tokio::test]
async fn a_late_compaction_reads_only_its_merged_objects() {
    let folded = Folded::forty_entries().await;
    let a = compact(&folded.inner, &folded.of(0, 4), &["own_13", "merged", "up"]).await;
    let b = compact(&folded.inner, &folded.of(1, 4), &["own_15", "up"]).await;
    folded.refold_reads(vec![a, b], 38).await;
}

#[tokio::test]
async fn a_retention_tombstone_reads_no_object() {
    let folded = Folded::forty_entries().await;
    publish_tombstone(&folded.inner, 0, 3).await;
    folded.refold_reads(vec![], 38).await;
    let names = names_of(&folded.inner).await;
    assert!(!names.contains_key("own_9"), "{names:?}");
    assert!(names.contains_key("own_11"), "{names:?}");
}

#[tokio::test]
async fn an_erasure_rewrite_reads_only_its_output() {
    let folded = Folded::forty_entries().await;
    let output = rewrite(&folded.inner, &folded.of(1, 2), &["up"]).await;
    folded.refold_reads(vec![output], 39).await;
}

#[tokio::test]
async fn two_changed_hours_in_one_fold_read_only_their_new_objects() {
    let folded = Folded::forty_entries().await;
    let merged = compact(&folded.inner, &folded.of(0, 9), &["merged", "up"]).await;
    let output = rewrite(&folded.inner, &folded.of(0, 2), &["rewritten"]).await;
    publish_tombstone(&folded.inner, 1, 5).await;
    folded.refold_reads(vec![merged, output], 36).await;
}

/// The label index wants the objects of the parts it builds a leaf for. Of
/// those the postings read only the new one, whole, and the kept entries'
/// leaves are carried.
#[tokio::test]
async fn a_reconcile_with_the_label_index_on_reads_the_new_object_whole() {
    let inner = Arc::new(MemoryStore::new());
    let big = (POSTINGS_WHOLE_OBJECT_MAX_BYTES / 8) as usize + 4096;
    l0(&inner, 0, 1, KIDX_HOUR, &["cpu"]).await;
    let first = l0(&inner, 0, 2, KIDX_HOUR, &["disk"]).await;
    let store = TraceStore::over(&inner, Gate::Open);
    let cfg = CatalogConfig {
        metrics_label_index_max_ratio_ppm: 1_000_000,
        ..metrics_kidx_config()
    };
    let catalog = Catalog::new(store.clone(), cfg).expect("catalog");
    fold_through(&catalog, Signal::Metrics, KIDX_HOUR).await;
    store.take();

    let merged = compact_sized(&inner, &[&first], &["disk"], big).await;
    let report = fold_through(&catalog, Signal::Metrics, KIDX_HOUR + 1).await;
    assert!(report.postings_built && !report.rebuilt, "{report:?}");
    assert_eq!(report.key_index_entries_carried, 1, "{report:?}");
    assert_eq!(whole_gets(&store.take()), vec![merged]);
}

/// Hour 5 held one entry between two others, and the rewrite's output takes
/// its ordinal.
#[tokio::test]
async fn an_entry_at_a_removed_entrys_ordinal_has_only_its_own_names() {
    let store = Arc::new(MemoryStore::new());
    let before = l0(&store, 0, 1, 4, &["before"]).await;
    let removed = l0(&store, 0, 2, 5, &["removed", "both"]).await;
    let after = l0(&store, 0, 3, 6, &["after"]).await;
    let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
    fold_through(&catalog, Signal::Metrics, 10).await;
    assert!(names_of(&store).await.contains_key("removed"));

    let output = rewrite(&store, &[&removed], &["both", "added"]).await;
    fold_through(&catalog, Signal::Metrics, 11).await;
    let expected = [
        ("added", &output),
        ("after", &l0_key(&after)),
        ("before", &l0_key(&before)),
        ("both", &output),
    ]
    .map(|(name, key)| (name.to_string(), vec![key.clone()]));
    assert_eq!(names_of(&store).await, BTreeMap::from(expected));
}

/// Five entries become one, so each later entry moves four ordinals down.
#[tokio::test]
async fn an_entry_moved_by_several_ordinals_keeps_its_names() {
    let store = Arc::new(MemoryStore::new());
    let mut early = Vec::new();
    for seq in 1..=5 {
        early.push(l0(&store, 0, seq, 4, &[format!("early_{seq}").as_str()]).await);
    }
    let late_1 = l0(&store, 0, 6, 7, &["late_1", "late"]).await;
    let late_2 = l0(&store, 0, 7, 8, &["late_2", "late"]).await;
    let traced = TraceStore::over(&store, Gate::Open);
    let catalog = Catalog::new(traced.clone(), config(1)).expect("catalog");
    fold_through(&catalog, Signal::Metrics, 10).await;
    traced.take();

    let inputs: Vec<&CommitRecord> = early.iter().collect();
    let merged = compact(&store, &inputs, &["early"]).await;
    fold_through(&catalog, Signal::Metrics, 11).await;
    assert_eq!(whole_gets(&traced.take()), vec![merged.clone()]);
    let (late_1, late_2) = (l0_key(&late_1), l0_key(&late_2));
    let expected = [
        ("early", vec![merged]),
        ("late", vec![late_1.clone(), late_2.clone()]),
        ("late_1", vec![late_1]),
        ("late_2", vec![late_2]),
    ]
    .map(|(name, keys)| (name.to_string(), keys));
    assert_eq!(names_of(&store).await, BTreeMap::from(expected));
}

/// The range from the first byte of LABEL_DICT to the last of SERIES_META.
async fn catalog_range(store: &MemoryStore, key: &str) -> Range<u64> {
    let object = store.get(key, GetRange::Full).await.expect("object").data;
    let location = ravel_segment::open_from_full(&object, ReaderLimits::default()).expect("footer");
    let bounds = location
        .footer
        .sections
        .iter()
        .filter(|section| [1, 5, 6].contains(&section.kind))
        .map(|section| (section.offset, section.offset + section.len));
    let (starts, ends): (Vec<u64>, Vec<u64>) = bounds.unzip();
    assert_eq!(starts.len(), 3, "a whole-section catalog");
    *starts.iter().min().expect("start")..*ends.iter().max().expect("end")
}

/// What the first fold after an upgrade does on a tenant whose merged objects
/// kept it without postings: each object is read once, the large ones a footer
/// and the catalog sections, and the next fold reads none of them.
#[tokio::test]
async fn missing_postings_are_read_back_once_by_ranges_above_the_threshold() {
    let inner = Arc::new(MemoryStore::new());
    let big = (POSTINGS_WHOLE_OBJECT_MAX_BYTES / 8) as usize + 4096;
    let (mut large, mut small) = (Vec::new(), Vec::new());
    for hour in 1..=3u32 {
        let a = l0(&inner, 0, u64::from(hour) * 2, hour, &["a"]).await;
        let b = l0(&inner, 0, u64::from(hour) * 2 + 1, hour, &["b"]).await;
        let name = format!("big_{hour}");
        large.push(compact_sized(&inner, &[&a], &[&name, "up"], big).await);
        small.push(l0_key(&b));
    }
    let cfg = config(1);
    let catalog = Catalog::new(inner.clone(), cfg).expect("catalog");
    fold_through(&catalog, Signal::Metrics, 10).await;
    drop_postings(&inner).await;

    let store = TraceStore::over(&inner, Gate::Open);
    let catalog = Catalog::new(store.clone(), cfg).expect("catalog");
    let report = fold_through(&catalog, Signal::Metrics, 11).await;
    assert!(report.postings_built && !report.rebuilt, "{report:?}");
    let mut expected = Vec::new();
    for key in &large {
        let size = inner.head(key).await.expect("head").size;
        assert!(size > POSTINGS_WHOLE_OBJECT_MAX_BYTES, "{size}");
        let range = catalog_range(&inner, key).await;
        let len = range.end - range.start;
        let suffix = KEY_INDEX_FOOTER_SUFFIX_LEN;
        assert!(suffix + len < size / 50, "{len} of {size}");
        expected.push((key.clone(), GetRange::Suffix(suffix), suffix));
        expected.push((key.clone(), GetRange::Range(range.start, range.end), len));
    }
    for key in &small {
        let size = inner.head(key).await.expect("head").size;
        expected.push((key.clone(), GetRange::Full, size));
    }
    let by_key = |gets: &mut Vec<(String, GetRange, u64)>| gets.sort_by(|a, b| a.0.cmp(&b.0));
    let mut gets = store.take().gets;
    by_key(&mut gets);
    by_key(&mut expected);
    assert_eq!(gets, expected);
    assert_eq!(
        npost(&inner).await,
        npost_from_nothing(&inner, &cfg, 11).await
    );

    let report = fold_through(&catalog, Signal::Metrics, 12).await;
    assert!(report.postings_built && !report.no_op, "{report:?}");
    assert_eq!(store.take().gets, vec![]);
}

/// A sparse object, whose series sit in SERIES_IDX and SERIES_META_CHUNKS,
/// gives the same names by range as whole.
#[tokio::test]
async fn a_sparse_object_gives_its_names_by_range() {
    let inner = Arc::new(MemoryStore::new());
    let names: Vec<String> = (0..ravel_segment::V5_SPARSE_THRESHOLD)
        .map(|i| format!("metric_{i:05}"))
        .collect();
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let record = l0(&inner, 0, 1, 5, &["a"]).await;
    let key = compact_sized(&inner, &[&record], &refs, 1).await;
    let size = inner.head(&key).await.expect("head").size;
    let store = TraceStore::over(&inner, Gate::Open);
    let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
    let mut entries = {
        fold_through(&catalog, Signal::Metrics, 10).await;
        collect_head_entries(inner.as_ref(), &read_head(inner.as_ref()).await).await
    };
    assert_eq!(names_of(&inner).await.len(), names.len());
    store.take();
    // Small on disk, so the entry claims a size that is read by range.
    assert!(size < POSTINGS_WHOLE_OBJECT_MAX_BYTES, "{size}");
    entries[0].object_size = POSTINGS_WHOLE_OBJECT_MAX_BYTES + 1;
    let built = build(&catalog, &entries, None).await.expect("postings");
    let got: Vec<String> = built.into_iter().map(|posting| posting.name).collect();
    assert_eq!(got, names);
    let ranges = store.take().gets;
    assert!(ranges.iter().all(|(_, range, _)| *range != GetRange::Full));
    assert_eq!(ranges.len(), 2, "{ranges:?}");
}

/// [`Catalog::build_postings`] over all of `entries`.
async fn build(
    catalog: &Catalog,
    entries: &[SnapshotEntry],
    held: Option<&mut HeldLabelDicts>,
) -> Option<Vec<NamePostings>> {
    let mut counters = RequestCounters::default();
    let carried = CarriedNames::none(entries);
    catalog
        .build_postings(
            &tenant(),
            Signal::Metrics,
            entries,
            carried,
            held,
            &mut counters,
        )
        .await
}

fn with_concurrency(concurrency: usize) -> CatalogConfig {
    CatalogConfig {
        fold_bucket_concurrency: concurrency,
        ..config(1)
    }
}

/// Twenty objects in hour 5, in entry order.
async fn twenty_objects(store: &MemoryStore) -> Vec<CommitRecord> {
    let mut records = Vec::new();
    for seq in 1..=20 {
        records.push(l0(store, 0, seq, 5, &[format!("own_{seq}").as_str(), "up"]).await);
    }
    records
}

#[tokio::test]
async fn as_many_objects_are_read_at_once_as_the_fold_concurrency() {
    for concurrency in [1, 3, 8] {
        let inner = Arc::new(MemoryStore::new());
        twenty_objects(&inner).await;
        let store = TraceStore::over(&inner, Gate::HoldEach);
        let catalog = Catalog::new(store.clone(), with_concurrency(concurrency)).expect("catalog");
        let report = fold_through(&catalog, Signal::Metrics, 10).await;
        assert!(report.postings_built, "{report:?}");
        let trace = store.take();
        assert_eq!(trace.gets.len(), 20);
        assert_eq!(trace.peak, concurrency);
    }
}

/// Folds `inner`'s objects at `concurrency`, each read finishing before the
/// ones started ahead of it, and returns the finish order, whether postings
/// were built, and the postings warnings.
async fn fold_last_first(
    inner: &Arc<MemoryStore>,
    concurrency: usize,
) -> (Vec<String>, bool, Vec<String>) {
    let store = TraceStore::over(inner, Gate::LastFirst);
    let catalog = Catalog::new(store.clone(), with_concurrency(concurrency)).expect("catalog");
    let capture = LevelCapture::default();
    let subscriber = tracing_subscriber::registry().with(capture.clone());
    let report = {
        let _guard = tracing::subscriber::set_default(subscriber);
        fold_through(&catalog, Signal::Metrics, 10).await
    };
    let lines = capture.lines().into_iter().map(|(_, line)| line);
    let warnings = lines.filter(|line| line.contains("postings")).collect();
    (store.take().finished, report.postings_built, warnings)
}

#[tokio::test]
async fn the_postings_do_not_depend_on_the_order_reads_finish_in() {
    let mut built = Vec::new();
    for concurrency in [1, 8] {
        let inner = Arc::new(MemoryStore::new());
        let records = twenty_objects(&inner).await;
        let in_order: Vec<String> = records.iter().map(l0_key).collect();
        let (finished, postings, warnings) = fold_last_first(&inner, concurrency).await;
        assert_eq!(finished == in_order, concurrency == 1, "{finished:?}");
        assert!(postings, "{warnings:?}");
        built.push(npost(&inner).await);
    }
    assert_eq!(built[0], built[1]);
}

/// Objects 9 and 11 fail for different reasons, and at a concurrency of 8 the
/// read of 11 finishes first.
#[tokio::test]
async fn the_first_failing_entry_is_logged_at_any_concurrency() {
    let mut logged = Vec::new();
    for concurrency in [1, 8] {
        let inner = Arc::new(MemoryStore::new());
        let records = twenty_objects(&inner).await;
        let corrupt = l0_key(&records[8]);
        let object = inner.get(&corrupt, GetRange::Full).await.expect("object");
        let mut bytes = object.data.to_vec();
        let (offset, _) = label_dict_range(&bytes);
        bytes[offset as usize] ^= 0xff;
        inner
            .put(&corrupt, Bytes::from(bytes), PutOptions::default())
            .await
            .expect("put");
        inner.delete(&l0_key(&records[10])).await.expect("delete");

        let (finished, built, warnings) = fold_last_first(&inner, concurrency).await;
        let place = |key: &str| finished.iter().position(|done| done == key);
        if concurrency == 8 {
            assert!(place(&l0_key(&records[10])) < place(&corrupt));
        }
        assert!(!built);
        logged.push(warnings);
    }
    assert_eq!(logged[0].len(), 1, "{logged:?}");
    assert!(logged[0][0].contains("crc"), "{logged:?}");
    assert_eq!(logged[0], logged[1]);
}

/// Six objects whose decode charges 2048 bytes each, under a budget that holds
/// one such charge and not two. The reads ahead take what is left, so the
/// first decode is refused until they are dropped.
#[tokio::test]
async fn a_budget_for_one_decoded_catalog_builds_the_postings() {
    const SAMPLES: usize = 64;
    let inner = Arc::new(MemoryStore::new());
    let mut entries = Vec::new();
    for hour in 1..=6 {
        let name = format!("m_{hour}");
        entries.push(publish_l1_with_provenance(&inner, 0, hour, at(hour), &name, SAMPLES).await);
    }
    let limit = 2048 + entries[1].object_size / 2;
    assert!(limit < 2 * 2048 && limit >= entries[1].object_size);
    let budget = Arc::new(ravel_memory::MemoryBudget::new(limit));
    let store = TraceStore::over(&inner, Gate::HoldEach);
    let catalog = Catalog::new(store.clone(), with_concurrency(8))
        .expect("catalog")
        .with_memory_budget(Arc::clone(&budget));
    let built = build(&catalog, &entries, None).await.expect("postings");
    let expected: Vec<NamePostings> = (0..6u64)
        .map(|ordinal| NamePostings {
            name: format!("m_{}", ordinal + 1),
            ordinals: vec![ordinal],
        })
        .collect();
    assert_eq!(built, expected);
    assert_eq!(budget.accounted_refusals(), 1, "the one refused decode");
    assert_eq!(budget.reserved(), 0);
}

/// Entries that claim 20 MiB each: three fit in the 64 MiB of reads in flight,
/// a fourth does not.
#[tokio::test]
async fn the_bytes_read_ahead_are_bounded() {
    let inner = Arc::new(MemoryStore::new());
    twenty_objects(&inner).await;
    let catalog = Catalog::new(inner.clone(), with_concurrency(8)).expect("catalog");
    fold_through(&catalog, Signal::Metrics, 10).await;
    let mut entries = collect_head_entries(inner.as_ref(), &read_head(inner.as_ref()).await).await;
    let expected = build(&catalog, &entries, None).await.expect("postings");
    for entry in &mut entries {
        entry.object_size = 20 << 20;
    }
    let store = TraceStore::over(&inner, Gate::HoldEach);
    let catalog = Catalog::new(store.clone(), with_concurrency(8)).expect("catalog");
    // Wanted by the leaf build, so read whole.
    let wanted = std::iter::once(0..entries.len()).collect();
    let mut held = HeldLabelDicts::new(wanted, u64::MAX);
    let built = build(&catalog, &entries, Some(&mut held)).await;
    assert_eq!(built.expect("postings"), expected);
    let trace = store.take();
    assert_eq!(trace.gets.len(), 20);
    assert_eq!(trace.peak, 3);
}

/// HEAD's postings are bound to other parts, so their ordinals count another
/// list: nothing in them is kept, and every entry is read.
#[tokio::test]
async fn a_reconcile_over_postings_of_other_parts_reads_every_entry() {
    let folded = Folded::forty_entries().await;
    let mut head = read_head(folded.inner.as_ref()).await;
    let hashes = vec![[7u8; 32]; head.parts.len()];
    let wrong = NamePostings {
        name: "wrong".to_string(),
        ordinals: vec![0],
    };
    let signal = signal::to_proto(Signal::Metrics) as u32;
    let bytes = snapshot_format::encode_postings(tenant().0, signal, &hashes, 40, &[wrong]);
    repoint_head_at_postings(&folded.inner, &mut head, bytes.expect("encode")).await;
    let merged = compact(&folded.inner, &folded.of(0, 4), &["merged"]).await;
    let catalog = Catalog::new(folded.store.clone(), folded.config).expect("catalog");
    let folded = Folded { catalog, ..folded };
    let gone = folded.of(0, 4).map(l0_key);
    let mut expected: Vec<String> = folded.records.iter().map(l0_key).collect();
    expected.retain(|key| !gone.contains(key));
    expected.push(merged);
    folded.refold_reads(expected, 39).await;
}

/// A reconciled fold reads the previous postings, so it refuses an object a
/// newer build wrote before it writes anything.
#[tokio::test]
async fn newer_postings_fail_a_reconciled_fold() {
    let (store, catalog, now, key) = npost_version_case(2).await;
    publish_tombstone(&store, 0, 10).await;
    let before = list_all(store.as_ref(), "t/").await.expect("list").len();
    let refused = catalog
        .fold(&tenant(), Signal::Metrics, Uuid::new_v4(), now, &[], None)
        .await
        .expect_err("refused");
    assert!(refused.to_string().contains(&key), "{refused}");
    let after = list_all(store.as_ref(), "t/").await.expect("list").len();
    assert_eq!(before, after);
}

/// An object above the threshold that another writer's flush wrote is refused
/// at its footer, before its sections are asked for.
#[tokio::test]
async fn a_ranged_read_refuses_an_object_of_another_identity() {
    let inner = Arc::new(MemoryStore::new());
    let written = l0(&inner, 0, 1, 5, &["cpu"]).await;
    let object = inner.get(&l0_key(&written), GetRange::Full).await;
    let mut claimed = written.clone();
    claimed.writer_seq = 99;
    claimed.object_size = POSTINGS_WHOLE_OBJECT_MAX_BYTES + 1;
    claimed.object_key = keys::data_key(
        &tenant(),
        Signal::Metrics,
        0,
        Uuid::from_u128(2),
        1,
        99,
        &blake3::hash(&object.as_ref().expect("object").data).into(),
    )
    .expect("key");
    inner
        .put(
            &claimed.object_key,
            object.expect("object").data,
            PutOptions::default(),
        )
        .await
        .expect("put");
    let mut coverage = declared_stats::StampCoverage::default();
    let entry = build_snapshot_entry("record", &claimed, &mut coverage).expect("entry");
    let store = TraceStore::over(&inner, Gate::Open);
    let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
    assert_eq!(build(&catalog, &[entry], None).await, None);
    let gets = store.take().gets;
    assert_eq!(gets.len(), 1, "{gets:?}");
    assert_eq!(gets[0].1, GetRange::Suffix(KEY_INDEX_FOOTER_SUFFIX_LEN));
}

/// A commit record listed under a newly sealed hour can name an older hour of
/// its own, and then sorts before entries the previous postings cover without
/// any reconcile. Those entries keep their own names.
#[tokio::test]
async fn a_new_entry_that_sorts_before_covered_ones_does_not_take_their_names() {
    let inner = Arc::new(MemoryStore::new());
    l0(&inner, 0, 1, 10, &["covered"]).await;
    let store = TraceStore::over(&inner, Gate::Open);
    let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
    fold_through(&catalog, Signal::Metrics, 10).await;
    store.take();

    let aside = MemoryStore::new();
    let drifted = l0(&aside, 0, 2, 5, &["drifted"]).await;
    let data = aside.get(&l0_key(&drifted), GetRange::Full).await;
    let data = data.expect("object").data;
    inner
        .put(&l0_key(&drifted), data, PutOptions::default())
        .await
        .expect("put object");
    let writer = Uuid::from_u128(3);
    let listed = keys::commit_key(&tenant(), Signal::Metrics, 0, 11, writer, 1, 2).expect("key");
    inner
        .put(&listed, record::encode(&drifted), PutOptions::default())
        .await
        .expect("put record");

    let report = fold_through(&catalog, Signal::Metrics, 11).await;
    assert!(report.postings_built && !report.rebuilt, "{report:?}");
    assert_eq!(whole_gets(&store.take()), vec![l0_key(&drifted)]);
    let names = names_of(&inner).await;
    assert_eq!(names["drifted"], vec![l0_key(&drifted)]);
    assert_eq!(names.len(), 2, "{names:?}");
    assert_ne!(names["covered"], names["drifted"]);
}

/// One change published before a fold.
#[derive(Debug, Clone)]
enum Change {
    /// Objects, one per element, in the hour the next fold seals.
    Seal(Vec<(u32, u8)>),
    Compact {
        bucket: prop::sample::Index,
        take: usize,
        name: u8,
    },
    Rewrite {
        bucket: prop::sample::Index,
        take: usize,
        name: u8,
    },
    Tombstone {
        bucket: prop::sample::Index,
    },
}

fn changes() -> impl Strategy<Value = Vec<Vec<Change>>> {
    let index = any::<prop::sample::Index>;
    let change = prop_oneof![
        3 => prop::collection::vec((0..2u32, 0..6u8), 0..4).prop_map(Change::Seal),
        2 => (index(), 1..4usize, 0..9u8)
            .prop_map(|(bucket, take, name)| Change::Compact { bucket, take, name }),
        1 => (index(), 1..4usize, 0..9u8)
            .prop_map(|(bucket, take, name)| Change::Rewrite { bucket, take, name }),
        1 => index().prop_map(|bucket| Change::Tombstone { bucket }),
    ];
    prop::collection::vec(prop::collection::vec(change, 0..4), 1..7)
}

/// Publishes each group of changes and folds after it. Every fold reads
/// exactly the objects its entry list gained, and its postings are those of a
/// build from nothing.
async fn folds_equal_a_build_from_nothing(groups: Vec<Vec<Change>>, max_entries: usize) {
    let inner = Arc::new(MemoryStore::new());
    let store = TraceStore::over(&inner, Gate::Open);
    let config = CatalogConfig {
        snapshot_part_max_entries: max_entries,
        ..config(2)
    };
    let catalog = Catalog::new(store.clone(), config).expect("catalog");
    let mut seq = 1u64;
    // Per (hour, shard): the level-0 records no change superseded yet.
    let mut open: BTreeMap<(u32, u32), Vec<CommitRecord>> = BTreeMap::new();
    let mut sealed: Vec<(u32, u32)> = Vec::new();
    let mut listed: BTreeSet<String> = BTreeSet::new();
    let first = l0(&inner, 0, seq, 1, &["first"]).await;
    open.insert((1, 0), vec![first]);
    for (group, hour) in std::iter::once(Vec::new()).chain(groups).zip(1u32..) {
        for change in group {
            let (bucket, take, name, merge) = match change {
                Change::Seal(objects) => {
                    for (shard, name) in objects {
                        seq += 1;
                        let (own, shared) = (format!("own_{seq}"), format!("shared_{name}"));
                        let record = l0(&inner, shard, seq, hour, &[&own, &shared]).await;
                        open.entry((hour, shard)).or_default().push(record);
                    }
                    continue;
                }
                Change::Tombstone { bucket } => {
                    if !sealed.is_empty() {
                        let (hour, shard) = sealed.remove(bucket.index(sealed.len()));
                        publish_tombstone(&inner, shard, hour).await;
                    }
                    continue;
                }
                Change::Compact { bucket, take, name } => (bucket, take, name, true),
                Change::Rewrite { bucket, take, name } => (bucket, take, name, false),
            };
            if sealed.is_empty() {
                continue;
            }
            let bucket = sealed[bucket.index(sealed.len())];
            let records = open.entry(bucket).or_default();
            let inputs: Vec<CommitRecord> = records.drain(..take.min(records.len())).collect();
            if inputs.is_empty() {
                continue;
            }
            let inputs: Vec<&CommitRecord> = inputs.iter().collect();
            let name = format!("shared_{name}");
            if merge {
                compact(&inner, &inputs, &[&name]).await;
            } else {
                rewrite(&inner, &inputs, &[&name]).await;
            }
        }
        let report = fold_through(&catalog, Signal::Metrics, hour).await;
        assert!(report.postings_built, "{report:?}");
        sealed.extend(open.keys().filter(|(h, _)| *h == hour).copied());

        let now = head_object_keys(inner.as_ref()).await;
        let gained: Vec<String> = now.difference(&listed).cloned().collect();
        assert_eq!(whole_gets(&store.take()), gained, "hour {hour}");
        listed = now;
        assert_eq!(
            npost(&inner).await,
            npost_from_nothing(&inner, &config, hour).await,
            "hour {hour}"
        );
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn every_fold_publishes_the_postings_of_a_build_from_nothing(
        groups in changes(),
        max_entries in 1..8usize,
    ) {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime")
            .block_on(folds_equal_a_build_from_nothing(groups, max_entries));
    }
}
