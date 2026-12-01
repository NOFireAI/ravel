//! ADR-4747 task W6: a fold that does not advance the watermark and holds no
//! hour open runs the targeted re-fold pass when its request names hours, and
//! publishes one HEAD at the same watermark only when that pass changed an
//! entry. An empty request keeps the early return that loads nothing.

use super::*;

/// Records every PUT key and counts LISTs of either kind over a
/// [`GetLoggingStore`], so a cost test reads each figure off the store, not
/// only off the report.
struct OpLog<S> {
    inner: S,
    put_keys: parking_lot::Mutex<Vec<String>>,
    lists: std::sync::atomic::AtomicU64,
}

#[async_trait::async_trait]
impl<S: ObjectStoreBackend> ObjectStoreBackend for OpLog<S> {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<ravel_object_store::PutOutcome, StoreError> {
        self.put_keys.lock().push(key.to_string());
        self.inner.put(key, data, opts).await
    }

    async fn get(
        &self,
        key: &str,
        range: GetRange,
    ) -> Result<ravel_object_store::GetOutcome, StoreError> {
        self.inner.get(key, range).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.inner.head(key).await
    }

    async fn list(
        &self,
        prefix: &str,
        page: Option<ravel_object_store::PageToken>,
    ) -> Result<ravel_object_store::ListPage, StoreError> {
        self.lists
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.list(prefix, page).await
    }

    async fn list_delimited(
        &self,
        prefix: &str,
    ) -> Result<ravel_object_store::DelimitedList, StoreError> {
        self.lists
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }

    fn capabilities(&self) -> ravel_object_store::Capabilities {
        self.inner.capabilities()
    }
}

type Logged = GetLoggingStore<Arc<MemoryStore>>;

/// A memory store under a GET-key log under a PUT-key and LIST log.
struct Rig {
    inner: Arc<MemoryStore>,
    logged: Arc<Logged>,
    store: Arc<OpLog<Arc<Logged>>>,
}

/// The store-side operations of one fold.
#[derive(Debug)]
struct Ops {
    lists: u64,
    put_keys: Vec<String>,
    get_keys: Vec<String>,
}

impl Ops {
    fn head_puts(&self, signal: Signal) -> usize {
        let head = head_object_key(&tenant(), signal);
        self.put_keys.iter().filter(|key| **key == head).count()
    }
}

impl Rig {
    fn new() -> Self {
        let inner = Arc::new(MemoryStore::new());
        let logged = Arc::new(GetLoggingStore::new(inner.clone()));
        let store = Arc::new(OpLog {
            inner: logged.clone(),
            put_keys: parking_lot::Mutex::new(Vec::new()),
            lists: std::sync::atomic::AtomicU64::new(0),
        });
        Rig {
            inner,
            logged,
            store,
        }
    }

    fn catalog(&self, config: CatalogConfig) -> Catalog {
        Catalog::new(self.store.clone(), config).expect("catalog")
    }

    /// Clears every log, so the next [`Rig::ops`] holds one fold's work.
    fn mark(&self) {
        self.logged.take_get_keys();
        self.store.put_keys.lock().clear();
        self.store
            .lists
            .store(0, std::sync::atomic::Ordering::Relaxed);
    }

    fn ops(&self) -> Ops {
        Ops {
            lists: self
                .store
                .lists
                .swap(0, std::sync::atomic::Ordering::Relaxed),
            put_keys: std::mem::take(&mut *self.store.put_keys.lock()),
            get_keys: self.logged.take_get_keys(),
        }
    }

    async fn head_bytes(&self, signal: Signal) -> Bytes {
        self.inner
            .get(&head_object_key(&tenant(), signal), GetRange::Full)
            .await
            .expect("head present")
            .data
    }

    async fn part_keys(&self, signal: Signal) -> Vec<String> {
        read_signal_head(self.inner.as_ref(), signal)
            .await
            .parts
            .iter()
            .map(|part| part.key.clone())
            .collect()
    }
}

async fn fold_requesting(
    catalog: &Catalog,
    folder_id: Uuid,
    now_ns: i64,
    request: &RefoldRequest,
) -> FoldReport {
    catalog
        .fold_with_refold_request(
            &tenant(),
            Signal::Metrics,
            folder_id,
            now_ns,
            &[],
            None,
            request,
        )
        .await
        .expect("fold")
}

/// The watermark every metrics fixture below seals through.
const W: u32 = 40;

/// A clock after the fold that sealed `W` and before `W + 1` seals: a fold
/// there does not advance the watermark and, past `W`'s natural seal, holds
/// no hour open.
fn quiet_now() -> i64 {
    now_at_seal(W + 1) - 1
}

fn data_key(record: &CommitRecord) -> String {
    keys::reconstruct_data_key(record).expect("data key")
}

fn compaction_output(record: &CompactionRecord) -> String {
    keys::reconstruct_l1_part_key(record, &record.parts[0]).expect("l1 part key")
}

/// A second fold at the first fold's clock with an empty request reads HEAD
/// and the tenant config and nothing else: no LIST, no snapshot part, no
/// PUT, HEAD's bytes unchanged. A change that loaded the snapshot for every
/// Valid HEAD reads the one part as well.
#[tokio::test]
async fn the_empty_request_path_adds_no_request() {
    let rig = Rig::new();
    let catalog = rig.catalog(config(1));
    publish_segment(&rig.inner, 0, Uuid::new_v4(), 1, 5, 6 * NS_PER_HOUR).await;
    publish_segment(&rig.inner, 0, Uuid::new_v4(), 1, W, 41 * NS_PER_HOUR).await;
    let first = fold_requesting(
        &catalog,
        Uuid::new_v4(),
        now_at_seal(W),
        &RefoldRequest::new(),
    )
    .await;
    assert_eq!(first.watermark_hour, Some(W), "{first:?}");
    assert_eq!(first.parts_total, 1, "{first:?}");
    let head_before = rig.head_bytes(Signal::Metrics).await;

    rig.mark();
    let second = fold_requesting(
        &catalog,
        Uuid::new_v4(),
        now_at_seal(W),
        &RefoldRequest::new(),
    )
    .await;
    let ops = rig.ops();

    assert!(second.no_op, "{second:?}");
    assert_eq!(second.watermark_hour, Some(W), "{second:?}");
    assert_eq!(second.refold_hours_reconciled, 0, "{second:?}");
    assert_eq!(ops.lists, 0, "{ops:?}");
    assert_eq!(ops.put_keys.len(), 0, "{ops:?}");
    let expected_gets: BTreeSet<String> = [
        head_object_key(&tenant(), Signal::Metrics),
        crate::tenant_config::config_key(&tenant()),
    ]
    .into_iter()
    .collect();
    assert_eq!(ops.get_keys.len(), 2, "{ops:?}");
    assert_eq!(
        ops.get_keys.iter().cloned().collect::<BTreeSet<_>>(),
        expected_gets,
        "{ops:?}"
    );
    assert_eq!(second.get_requests, 2, "{second:?}");
    assert_eq!(second.list_requests, 0, "{second:?}");
    assert_eq!(second.put_requests, 0, "{second:?}");
    assert_eq!(rig.head_bytes(Signal::Metrics).await, head_before);
}

/// Test B's fixture at `shards` shards, folded through `W`, then given its
/// late records: hours 5 and 8, outside the 27-hour reconcile window
/// `[W - 26, W]`, gain a compaction and a rewrite, hour 30 inside it gains a
/// compaction, and hour 10 stays clean. Hour 8's records sit on the last
/// shard. Returns the catalog, the keys HEAD names once all four hours are
/// refolded, and the keys a refold reads past HEAD, the tenant config and
/// the snapshot parts: the three late records, then hour 5's compaction
/// output, the first object the metrics postings build fetches. The fixture
/// writes no output object, so that fetch fails and the build stops there.
async fn four_requested_hours(rig: &Rig, shards: u32) -> (Catalog, BTreeSet<String>, Vec<String>) {
    let catalog = rig.catalog(config(shards));
    let last = shards - 1;
    let seg5 = publish_segment(&rig.inner, 0, Uuid::new_v4(), 1, 5, 6 * NS_PER_HOUR).await;
    let seg8 = publish_segment(&rig.inner, last, Uuid::new_v4(), 1, 8, 9 * NS_PER_HOUR).await;
    let seg10 = publish_segment(&rig.inner, 0, Uuid::new_v4(), 1, 10, 11 * NS_PER_HOUR).await;
    let seg30 = publish_segment(&rig.inner, 0, Uuid::new_v4(), 1, 30, 31 * NS_PER_HOUR).await;
    let seg_w = publish_segment(&rig.inner, 0, Uuid::new_v4(), 1, W, 41 * NS_PER_HOUR).await;
    let first = fold_requesting(
        &catalog,
        Uuid::new_v4(),
        now_at_seal(W),
        &RefoldRequest::new(),
    )
    .await;
    assert_eq!(first.watermark_hour, Some(W), "{first:?}");
    assert_eq!(first.entry_count, 5, "{first:?}");

    let c5 = publish_compaction(&rig.inner, 0, 5, &[&seg5], 6 * NS_PER_HOUR).await;
    let r8 = publish_rewrite(&rig.inner, last, 8, &[&seg8], 9 * NS_PER_HOUR).await;
    let c30 = publish_compaction(&rig.inner, 0, 30, &[&seg30], 31 * NS_PER_HOUR).await;
    let refolded = [
        compaction_output(&c5),
        keys::reconstruct_rewrite_part_key(&r8, &r8.parts[0]).expect("rewrite part key"),
        data_key(&seg10),
        compaction_output(&c30),
        data_key(&seg_w),
    ]
    .into_iter()
    .collect();
    let reads = vec![
        keys::compaction_record_key_for(&c5).expect("compaction key"),
        keys::rewrite_record_key_for(&r8).expect("rewrite key"),
        keys::compaction_record_key_for(&c30).expect("compaction key"),
        compaction_output(&c5),
    ];
    (catalog, refolded, reads)
}

async fn relists_the_requested_hours_at(shards: u32) {
    let rig = Rig::new();
    let (catalog, refolded, reads) = four_requested_hours(&rig, shards).await;
    let window = catalog.config().fold_reconcile_window_hours;
    assert_eq!(window, 26, "hour 30 is inside [W - 26, W], 5, 8, 10 below");
    assert_eq!(catalog.margin_watermark_hour(quiet_now()), Some(W));
    let part_keys = rig.part_keys(Signal::Metrics).await;
    rig.mark();

    let folder_id = Uuid::new_v4();
    let report = fold_requesting(
        &catalog,
        folder_id,
        quiet_now(),
        &RefoldRequest::from_hours([5, 8, 10, 30]),
    )
    .await;
    let ops = rig.ops();

    assert!(!report.no_op, "three requested hours changed: {report:?}");
    assert!(!report.rebuilt, "{report:?}");
    assert_eq!(report.watermark_hour, Some(W), "{report:?}");
    assert_eq!(report.previous_watermark_hour, Some(W), "{report:?}");
    assert_eq!(report.refold_hours_reconciled, 4, "{report:?}");
    assert_eq!(report.frontier_hours_reconciled, 0, "{report:?}");
    // One LIST per shard of each requested hour, and no fixed window or
    // frontier band.
    assert_eq!(ops.lists, u64::from(4 * shards), "{ops:?}");
    assert_eq!(report.list_requests, ops.lists, "{report:?}");
    assert_eq!(ops.head_puts(Signal::Metrics), 1, "{ops:?}");
    assert_eq!(report.put_requests, ops.put_keys.len() as u64, "{ops:?}");
    assert_eq!(
        part_get_counts(&part_keys, &ops.get_keys),
        vec![1; part_keys.len()],
        "{ops:?}"
    );
    // The report counts HEAD and the tenant config, each previous part
    // once, then each dirty hour's late record and its one level-0 input:
    // hour 10 lists only a level-0 record and reads nothing. Plus the
    // folded-HEAD property's re-read where it is evaluated.
    let rereads = head_rereads(folder_id, &report);
    assert_eq!(
        report.get_requests,
        2 + part_keys.len() as u64 + 3 * 2 + rereads,
        "{report:?}"
    );
    // The store sees no GET of a level-0 input, which the catalog's record
    // cache holds from the first fold, and sees the postings fetch, which
    // the report counts only when it succeeds.
    let head_key = head_object_key(&tenant(), Signal::Metrics);
    let mut expected_gets: Vec<String> = [
        head_key.clone(),
        crate::tenant_config::config_key(&tenant()),
    ]
    .into_iter()
    .chain(part_keys.iter().cloned())
    .chain(reads)
    .chain((0..rereads).map(|_| head_key.clone()))
    .collect();
    expected_gets.sort();
    let mut get_keys = ops.get_keys.clone();
    get_keys.sort();
    assert_eq!(get_keys, expected_gets, "{ops:?}");

    let head = read_signal_head(rig.inner.as_ref(), Signal::Metrics).await;
    assert_eq!(head.watermark_hour, W);
    assert_eq!(head.created_unix_ns, quiet_now());
    assert_eq!(head.folder_id, folder_id.as_bytes().to_vec());
    assert_eq!(
        head_object_keys(rig.inner.as_ref()).await,
        refolded,
        "HEAD names each late record's output and no superseded input"
    );
}

/// A fold that does not advance the watermark re-lists every requested hour
/// the snapshot names, inside the reconcile window or not, and publishes the
/// result in one HEAD at the same watermark.
#[tokio::test]
async fn a_fold_that_does_not_advance_relists_the_requested_hours() {
    relists_the_requested_hours_at(1).await;
    relists_the_requested_hours_at(2).await;
}

/// Requested hours the snapshot already holds exactly are re-listed and
/// counted, and the fold writes nothing. The server's dequeue reads that
/// count on a no-op.
#[tokio::test]
async fn clean_requested_hours_write_nothing() {
    let rig = Rig::new();
    let catalog = rig.catalog(config(1));
    publish_segment(&rig.inner, 0, Uuid::new_v4(), 1, 5, 6 * NS_PER_HOUR).await;
    publish_segment(&rig.inner, 0, Uuid::new_v4(), 1, 10, 11 * NS_PER_HOUR).await;
    publish_segment(&rig.inner, 0, Uuid::new_v4(), 1, W, 41 * NS_PER_HOUR).await;
    fold_requesting(
        &catalog,
        Uuid::new_v4(),
        now_at_seal(W),
        &RefoldRequest::new(),
    )
    .await;
    let head_before = rig.head_bytes(Signal::Metrics).await;
    let part_keys = rig.part_keys(Signal::Metrics).await;
    rig.mark();

    let folder_id = Uuid::new_v4();
    let report = fold_requesting(
        &catalog,
        folder_id,
        quiet_now(),
        &RefoldRequest::from_hours([5, 10]),
    )
    .await;
    let ops = rig.ops();

    assert!(report.no_op, "{report:?}");
    assert_eq!(report.watermark_hour, Some(W), "{report:?}");
    assert_eq!(report.refold_hours_reconciled, 2, "{report:?}");
    assert_eq!(ops.lists, 2, "{ops:?}");
    assert_eq!(ops.put_keys.len(), 0, "{ops:?}");
    assert_eq!(report.put_requests, 0, "{report:?}");
    assert_eq!(
        part_get_counts(&part_keys, &ops.get_keys),
        vec![1; part_keys.len()],
        "{ops:?}"
    );
    assert_eq!(head_rereads(folder_id, &report), 0);
    assert_eq!(
        report.get_requests,
        2 + part_keys.len() as u64,
        "{report:?}"
    );
    assert_eq!(report.get_requests, ops.get_keys.len() as u64, "{ops:?}");
    assert_eq!(rig.head_bytes(Signal::Metrics).await, head_before);
}

/// The per-fold cap holds on this path: of four dirty requested hours a fold
/// capped at two re-lists the two oldest, and a second such fold given the
/// other two re-lists those.
#[tokio::test]
async fn the_cap_holds_without_advance() {
    let rig = Rig::new();
    let catalog = rig.catalog(CatalogConfig {
        frontier_reconcile_max_hours: 2,
        ..config(1)
    });
    let mut inputs = Vec::new();
    for hour in [5u32, 6, 7, 8] {
        let created = i64::from(hour + 1) * NS_PER_HOUR;
        inputs.push(publish_segment(&rig.inner, 0, Uuid::new_v4(), 1, hour, created).await);
    }
    let seg_w = publish_segment(&rig.inner, 0, Uuid::new_v4(), 1, W, 41 * NS_PER_HOUR).await;
    fold_requesting(
        &catalog,
        Uuid::new_v4(),
        now_at_seal(W),
        &RefoldRequest::new(),
    )
    .await;
    let mut outputs = Vec::new();
    for (hour, input) in [5u32, 6, 7, 8].into_iter().zip(&inputs) {
        let created = i64::from(hour + 1) * NS_PER_HOUR;
        let compaction = publish_compaction(&rig.inner, 0, hour, &[input], created).await;
        outputs.push(compaction_output(&compaction));
    }

    rig.mark();
    let capped = fold_requesting(
        &catalog,
        Uuid::new_v4(),
        quiet_now(),
        &RefoldRequest::from_hours([5, 6, 7, 8]),
    )
    .await;
    let ops = rig.ops();
    assert!(!capped.no_op, "{capped:?}");
    assert_eq!(capped.refold_hours_reconciled, 2, "{capped:?}");
    assert_eq!(ops.lists, 2, "{ops:?}");
    assert_eq!(ops.head_puts(Signal::Metrics), 1, "{ops:?}");
    let expected: BTreeSet<String> = [
        outputs[0].clone(),
        outputs[1].clone(),
        data_key(&inputs[2]),
        data_key(&inputs[3]),
        data_key(&seg_w),
    ]
    .into_iter()
    .collect();
    assert_eq!(head_object_keys(rig.inner.as_ref()).await, expected);

    rig.mark();
    let remainder = fold_requesting(
        &catalog,
        Uuid::new_v4(),
        quiet_now(),
        &RefoldRequest::from_hours([7, 8]),
    )
    .await;
    let ops = rig.ops();
    assert!(!remainder.no_op, "{remainder:?}");
    assert_eq!(remainder.refold_hours_reconciled, 2, "{remainder:?}");
    assert_eq!(ops.lists, 2, "{ops:?}");
    assert_eq!(ops.head_puts(Signal::Metrics), 1, "{ops:?}");
    let expected: BTreeSet<String> = outputs.iter().cloned().chain([data_key(&seg_w)]).collect();
    assert_eq!(head_object_keys(rig.inner.as_ref()).await, expected);
}

/// A requested hour no snapshot entry names, sealed or above the watermark,
/// is dropped before any LIST. The snapshot is still loaded to learn that.
#[tokio::test]
async fn unnamed_and_unsealed_hours_list_nothing() {
    let rig = Rig::new();
    let catalog = rig.catalog(config(1));
    publish_segment(&rig.inner, 0, Uuid::new_v4(), 1, 5, 6 * NS_PER_HOUR).await;
    publish_segment(&rig.inner, 0, Uuid::new_v4(), 1, W, 41 * NS_PER_HOUR).await;
    fold_requesting(
        &catalog,
        Uuid::new_v4(),
        now_at_seal(W),
        &RefoldRequest::new(),
    )
    .await;
    let head_before = rig.head_bytes(Signal::Metrics).await;
    let part_keys = rig.part_keys(Signal::Metrics).await;
    rig.mark();

    let report = fold_requesting(
        &catalog,
        Uuid::new_v4(),
        quiet_now(),
        &RefoldRequest::from_hours([12, W + 1]),
    )
    .await;
    let ops = rig.ops();
    assert!(report.no_op, "{report:?}");
    assert_eq!(report.refold_hours_reconciled, 0, "{report:?}");
    assert_eq!(ops.lists, 0, "{ops:?}");
    assert_eq!(ops.put_keys.len(), 0, "{ops:?}");
    assert_eq!(
        part_get_counts(&part_keys, &ops.get_keys),
        vec![1; part_keys.len()],
        "{ops:?}"
    );
    assert_eq!(
        report.get_requests,
        2 + part_keys.len() as u64,
        "{report:?}"
    );
    assert_eq!(rig.head_bytes(Signal::Metrics).await, head_before);
}

/// Test F's hours: entries A (every row `user_id` 4242) and B (10, 20) in an
/// hour of day d, C (30, 40) two days later, so day d is a sealed part of its
/// own and its hour lies outside the reconcile window of C's hour.
const OLD_HOUR: u32 = DAY_D + 21;
const LATE_HOUR: u32 = DAY_D + 64;
const ERASED: i64 = 4242;

/// Publishes test F's fixture on `store`, folds it through `LATE_HOUR` with
/// a catalog of its own, and erases A with a rewrite record into
/// `OLD_HOUR`. Returns that catalog, A, and the part covering `OLD_HOUR`
/// before the erasure.
async fn erased_day_fixture(store: &Arc<MemoryStore>) -> (Catalog, CommitRecord, DayPart) {
    declare_user_id_key_index(store.as_ref()).await;
    let (a, _) =
        publish_user_id_logs(store.as_ref(), 1, OLD_HOUR, &[ERASED, ERASED], 2, 0, true).await;
    publish_user_id_logs(store.as_ref(), 2, OLD_HOUR, &[10, 20], 2, 0, true).await;
    publish_user_id_logs(store.as_ref(), 3, LATE_HOUR, &[30, 40], 2, 0, true).await;
    let catalog = Catalog::new(store.clone(), kidx_config()).expect("catalog");
    fold_through(&catalog, Signal::Logs, LATE_HOUR).await;
    let head = read_signal_head(store.as_ref(), Signal::Logs).await;
    assert_eq!(head.parts.len(), 2, "day d and the day of LATE_HOUR");
    let before = day_part(store.as_ref()).await;
    assert_eq!(before.leaves.len(), 1, "day d has a user_id leaf");
    publish_logs_erasure(store.as_ref(), OLD_HOUR, &[&a]).await;
    (catalog, a, before)
}

/// The part of HEAD covering `OLD_HOUR`: its key and bytes, its `.cstat` key
/// and bytes, and each `.kidx` leaf's field, key and bytes.
#[derive(Debug, PartialEq, Eq)]
struct DayPart {
    part: (String, Bytes),
    cstat: (String, Bytes),
    leaves: Vec<(String, String, Bytes)>,
}

async fn day_part(store: &MemoryStore) -> DayPart {
    let head = read_signal_head(store, Signal::Logs).await;
    let part = head
        .parts
        .iter()
        .find(|part| part.min_hour <= OLD_HOUR && OLD_HOUR <= part.watermark_hour)
        .expect("a part covers OLD_HOUR");
    let bytes = |key: String| async move {
        let got = store.get(&key, GetRange::Full).await.expect("stored");
        (key, got.data)
    };
    let cstat = part.column_stats.as_ref().expect(".cstat present");
    let mut leaves = Vec::new();
    for leaf in &part.key_index {
        let (key, data) = bytes(leaf.key.clone()).await;
        leaves.push((leaf.field.clone(), key, data));
    }
    DayPart {
        part: bytes(part.key.clone()).await,
        cstat: bytes(cstat.key.clone()).await,
        leaves,
    }
}

async fn refold_old_hour(catalog: &Catalog, now_ns: i64) -> FoldReport {
    catalog
        .fold_with_refold_request(
            &tenant(),
            Signal::Logs,
            Uuid::new_v4(),
            now_ns,
            &[],
            None,
            &RefoldRequest::from_hours([OLD_HOUR]),
        )
        .await
        .expect("fold")
}

/// The part a non-advancing refold re-encodes for a rewritten hour of an
/// older day is the part every other route writes: same `.csnap`, `.cstat`
/// and `.kidx` keys and bytes as an advancing refold of that hour, a rebuild
/// with HEAD deleted, and the same non-advancing fold by a catalog that did
/// not fold the fixture. None of its leaf pairs is erased A's.
#[tokio::test]
async fn the_leaves_are_the_same_on_every_route() {
    let quiet = now_at_seal(LATE_HOUR + 1) - 1;

    // The route under test: the catalog that folded the fixture refolds
    // without advancing.
    let store = Arc::new(MemoryStore::new());
    let (catalog, a, before) = erased_day_fixture(&store).await;
    let report = refold_old_hour(&catalog, quiet).await;
    assert!(!report.no_op, "{report:?}");
    assert_eq!(report.refold_hours_reconciled, 1, "{report:?}");
    assert_eq!(report.watermark_hour, Some(LATE_HOUR), "{report:?}");
    // B's two pairs are carried from the previous leaf, and no section is
    // read.
    assert_eq!(report.key_index_entries_carried, 1, "{report:?}");
    assert_eq!(report.key_index_sections_read, 0, "{report:?}");
    assert_eq!(
        report.key_index_field_pairs.get(USER_ID),
        Some(&2),
        "{report:?}"
    );
    let refolded = day_part(store.as_ref()).await;
    assert_ne!(refolded.part, before.part, "the day's part was re-encoded");
    assert_eq!(refolded.leaves.len(), 1, "{refolded:?}");

    // No pair of the re-encoded leaf names A, and B's two keys remain.
    let entries = collect_head_entries(
        store.as_ref(),
        &read_signal_head(store.as_ref(), Signal::Logs).await,
    )
    .await;
    assert!(entries.iter().all(|e| e.content_hash != a.content_hash));
    let summary =
        verify_key_index_leaf(&refolded.leaves[0].2, &KeyIndexLeafLimits::default()).expect("leaf");
    let keys8: BTreeSet<[u8; 8]> = summary.entries.iter().map(|e| e.key8).collect();
    assert_eq!(keys8, BTreeSet::from([key8_i64(10), key8_i64(20)]));

    // (i) An advancing refold of the same hour.
    let advancing = Arc::new(MemoryStore::new());
    let (catalog, _, _) = erased_day_fixture(&advancing).await;
    let report = refold_old_hour(&catalog, now_at_seal(LATE_HOUR + 1)).await;
    assert_eq!(report.watermark_hour, Some(LATE_HOUR + 1), "{report:?}");
    assert_eq!(report.refold_hours_reconciled, 1, "{report:?}");
    assert_eq!(day_part(advancing.as_ref()).await, refolded, "advancing");

    // (ii) A rebuild with HEAD deleted.
    let rebuilt = Arc::new(MemoryStore::new());
    erased_day_fixture(&rebuilt).await;
    rebuilt
        .delete(&head_object_key(&tenant(), Signal::Logs))
        .await
        .expect("delete HEAD");
    let catalog = Catalog::new(rebuilt.clone(), kidx_config()).expect("catalog");
    let report = refold_old_hour(&catalog, quiet).await;
    assert!(report.rebuilt, "{report:?}");
    assert_eq!(day_part(rebuilt.as_ref()).await, refolded, "rebuild");

    // (iii) The same non-advancing fold by a catalog that did not fold the
    // fixture.
    let fresh = Arc::new(MemoryStore::new());
    erased_day_fixture(&fresh).await;
    let catalog = Catalog::new(fresh.clone(), kidx_config()).expect("catalog");
    let report = refold_old_hour(&catalog, quiet).await;
    assert!(!report.no_op, "{report:?}");
    assert_eq!(report.watermark_hour, Some(LATE_HOUR), "{report:?}");
    assert_eq!(report.refold_hours_reconciled, 1, "{report:?}");
    assert_eq!(day_part(fresh.as_ref()).await, refolded, "fresh catalog");
}
