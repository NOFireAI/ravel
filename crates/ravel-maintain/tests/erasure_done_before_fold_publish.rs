//! Reproduction for #4747: an erasure `.done` written while a catalog fold
//! that listed the rewritten hour before the rewrite record existed is still
//! in flight. That fold then publishes a HEAD naming the superseded inputs.
//!
//! The fold and the erasure steps share one `MemoryStore` through two
//! [`HoldHeadPut`] wrappers that log every request in one ordered log. The
//! fold's wrapper holds its HEAD PUT until the erasure side has run the
//! rewrite, the completion check and the `.done` write. Both run in one task
//! under `tokio::join!`, with a fixed clock and fixed `now_ns` values only.
//!
//! The server's `.done` writer is crate-private
//! (services/ravel-server/src/maintain.rs), so [`erasure_pass`] writes `.done`
//! the way `erasure_tick` in tests/erasure_catalog_completion.rs does, which
//! mirrors that writer. These tests show that `bucket_erasure_completion`
//! returns clear and that a pass mirroring the server's writes `.done`; they
//! do not run the server path.
//!
//! What is shown, at the default `CatalogConfig`:
//! - With HEAD present and the rewritten hour above its watermark (the CAS
//!   path), and with HEAD absent (the CreateIfAbsent path), completion
//!   returns clear and the mirrored pass writes `.done` before the held fold
//!   publishes.
//! - The published HEAD names both pre-rewrite inputs of that hour, and
//!   completion called again blocks on it while the `.done` stays.
//! - The next fold that advances the watermark replaces them with the
//!   rewrite's parts, and completion is clear again.
//! - The control: the same fold published before the rewrite makes
//!   completion block, and no `.done` is written.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use common::*;
use ravel_commit::erasure;
use ravel_commit::keys::{self, BucketEntry};
use ravel_maintain::{
    BucketErasureCompletion, CompactorConfig, ErasureRewriteOutcome, FixedClock, MaintainMemo,
    NoLeases, PendingErasureRequest, bucket_erasure_completion, erasure_rewrite_bucket,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, MultipartUpload, ObjectMeta,
    ObjectStoreBackend, PageToken, Pin, PinnedRead, PutOptions, PutOutcome, StoreError, list_all,
};
use ravel_proto::commit::v1::{ErasurePredicateMatcher, ErasureRequest};
use ravel_types::Signal;
use tokio::sync::Notify;
use uuid::Uuid;

const SIGNAL: Signal = Signal::Metrics;
const REQUEST_ID: u128 = 0x4747;

// --- The store wrapper -------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Actor {
    Fold,
    Erasure,
}

/// One request as the store answered it.
#[derive(Clone, Debug)]
struct Event {
    actor: Actor,
    op: &'static str,
    key: String,
    outcome: &'static str,
}

type Log = Arc<Mutex<Vec<Event>>>;

/// The fold's HEAD PUT hold: `reached` is signalled when the PUT arrives, and
/// the PUT is forwarded only once `release` is signalled. Only the first HEAD
/// PUT is held.
struct Hold {
    reached: Notify,
    release: Notify,
    used: AtomicBool,
}

impl Hold {
    fn new() -> Arc<Self> {
        Arc::new(Hold {
            reached: Notify::new(),
            release: Notify::new(),
            used: AtomicBool::new(false),
        })
    }
}

/// A backend over one shared `MemoryStore` that logs every request with its
/// actor label and, when it carries a [`Hold`], holds the first PUT of the
/// HEAD key.
struct HoldHeadPut {
    inner: Arc<MemoryStore>,
    actor: Actor,
    log: Log,
    head_key: String,
    hold: Option<Arc<Hold>>,
}

impl HoldHeadPut {
    fn new(inner: Arc<MemoryStore>, actor: Actor, log: Log, hold: Option<Arc<Hold>>) -> Self {
        HoldHeadPut {
            inner,
            actor,
            log,
            head_key: head_key(),
            hold,
        }
    }

    fn record<T>(&self, op: &'static str, key: &str, result: &Result<T, StoreError>) {
        let outcome = match result {
            Ok(_) => "ok",
            Err(StoreError::NotFound) => "not_found",
            Err(StoreError::PreconditionFailed) => "precondition_failed",
            Err(StoreError::AlreadyExists) => "already_exists",
            Err(_) => "error",
        };
        self.log.lock().unwrap().push(Event {
            actor: self.actor,
            op,
            key: key.to_string(),
            outcome,
        });
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for HoldHeadPut {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        if key == self.head_key
            && let Some(hold) = &self.hold
            && !hold.used.swap(true, Ordering::SeqCst)
        {
            hold.reached.notify_one();
            hold.release.notified().await;
        }
        let result = self.inner.put(key, data, opts).await;
        self.record("put", key, &result);
        result
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        let result = self.inner.get(key, range).await;
        self.record("get", key, &result);
        result
    }

    async fn get_pinned(
        &self,
        key: &str,
        range: GetRange,
        pin: &Pin,
    ) -> Result<PinnedRead, StoreError> {
        let result = self.inner.get_pinned(key, range, pin).await;
        self.record("get", key, &result);
        result
    }

    async fn get_with_pin(&self, key: &str, range: GetRange) -> Result<PinnedRead, StoreError> {
        let result = self.inner.get_with_pin(key, range).await;
        self.record("get", key, &result);
        result
    }

    async fn pin_of(&self, key: &str) -> Result<(ObjectMeta, Pin), StoreError> {
        let result = self.inner.pin_of(key).await;
        self.record("head", key, &result);
        result
    }

    async fn put_multipart<'a>(
        &'a self,
        key: &str,
    ) -> Result<Box<dyn MultipartUpload + 'a>, StoreError> {
        let result = self.inner.put_multipart(key).await;
        self.record("put_multipart", key, &result);
        result
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        let result = self.inner.head(key).await;
        self.record("head", key, &result);
        result
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        let result = self.inner.list(prefix, page).await;
        self.record("list", prefix, &result);
        result
    }

    async fn list_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        page: Option<PageToken>,
    ) -> Result<ListPage, StoreError> {
        let result = self.inner.list_after(prefix, start_after, page).await;
        self.record("list", prefix, &result);
        result
    }

    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        let result = self.inner.list_delimited(prefix).await;
        self.record("list_delimited", prefix, &result);
        result
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        let result = self.inner.delete(key).await;
        self.record("delete", key, &result);
        result
    }

    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }

    fn observed_store_time_ns(&self) -> Option<i64> {
        self.inner.observed_store_time_ns()
    }
}

/// The indexes of the events of `actor` doing `op` on `key`.
fn positions(log: &[Event], actor: Actor, op: &str, key: &str) -> Vec<usize> {
    log.iter()
        .enumerate()
        .filter(|(_, e)| e.actor == actor && e.op == op && e.key == key)
        .map(|(i, _)| i)
        .collect()
}

/// The index of the only event of `actor` doing `op` on `key`.
fn only_position(log: &[Event], actor: Actor, op: &str, key: &str) -> usize {
    let found = positions(log, actor, op, key);
    assert_eq!(
        found.len(),
        1,
        "exactly one {actor:?} {op} of {key} in the log, found {found:?}"
    );
    found[0]
}

// --- Fixtures (copied from tests/erasure_catalog_completion.rs) --------------

/// The pinned-query window zeroed, as in tests/erasure_catalog_completion.rs.
fn cfg() -> CompactorConfig {
    CompactorConfig {
        max_query_duration_ns: 0,
        head_cache_ttl_ns: 0,
        clock_skew_allowance_ns: 0,
        ..CompactorConfig::default()
    }
}

fn head_key() -> String {
    format!(
        "t/{}/catalog/{}/HEAD",
        tenant_hash().to_hex(),
        SIGNAL.key_prefix()
    )
}

fn request_id() -> Uuid {
    Uuid::from_u128(REQUEST_ID)
}

/// One windowless request erasing `__name__ = victim`.
fn pending_request() -> PendingErasureRequest {
    let id = request_id();
    PendingErasureRequest {
        request_key: keys::erasure_request_key(&tenant_hash(), SIGNAL, id).expect("dreq key"),
        request: ErasureRequest {
            format_version: 1,
            tenant_hash: tenant_hash().0.to_vec(),
            signal: ravel_commit::signal::to_proto(SIGNAL) as i32,
            request_id: id.to_string(),
            created_unix_ns: 0,
            predicate: vec![ErasurePredicateMatcher {
                key: "__name__".to_string(),
                value: "victim".to_string(),
            }],
            window_start_ns: 0,
            window_end_ns: 0,
            reason: String::new(),
        },
    }
}

/// One metrics L0 input in `hour` on `shard` carrying a `keep` and a `victim`
/// series, from writer `writer`. Returns its commit key.
async fn seed_metrics_input(
    store: &dyn ObjectStoreBackend,
    shard: u32,
    hour: u32,
    writer: u128,
    seq: u64,
) -> String {
    let ns = i64::from(hour) * NS_PER_HOUR;
    seed_input_on(
        store,
        shard,
        &InputSpec::new_at(
            hour,
            Uuid::from_u128(writer),
            1,
            seq,
            vec![
                raw_series("keep", &[("k", "a")], &[(ns + 1_000, 1.0)]),
                raw_series("victim", &[("k", "b")], &[(ns + 2_000 + seq as i64, 5.0)]),
            ],
        ),
    )
    .await
}

fn catalog_over(store: Arc<dyn ObjectStoreBackend>) -> ravel_catalog::Catalog {
    let config = ravel_catalog::CatalogConfig {
        shard_count: SHARD + 1,
        ..Default::default()
    };
    ravel_catalog::Catalog::new(store, config).expect("catalog")
}

/// Fold a HEAD at `now_ns` straight over `store`, with no hold.
async fn fold_head(
    store: &Arc<MemoryStore>,
    now_ns: i64,
    folder: u128,
) -> ravel_catalog::FoldReport {
    let dyn_store: Arc<dyn ObjectStoreBackend> = store.clone();
    catalog_over(dyn_store)
        .fold(
            &tenant_hash(),
            SIGNAL,
            Uuid::from_u128(folder),
            now_ns,
            &[],
            None,
        )
        .await
        .expect("fold publishes a HEAD")
}

async fn read_head(store: &dyn ObjectStoreBackend) -> ravel_proto::catalog::v1::SnapshotHead {
    let got = get_full(store, &head_key()).await;
    ravel_catalog::decode_head(got.as_ref()).expect("HEAD decodes")
}

/// Every data-object key the current HEAD names for `(shard, hour)`,
/// reconstructed from the snapshot entries.
async fn head_named_data_keys(
    store: &dyn ObjectStoreBackend,
    shard: u32,
    hour: u32,
) -> BTreeSet<String> {
    let head = read_head(store).await;
    let limits = ravel_catalog::PartLimits {
        max_snapshot_part_bytes: ravel_catalog::DEFAULT_MAX_SNAPSHOT_PART_BYTES,
    };
    let mut out = BTreeSet::new();
    for part_ref in &head.parts {
        let bytes = get_full(store, &part_ref.key).await;
        let part = ravel_catalog::decode_part(bytes.as_ref(), &limits).expect("part decodes");
        for entry in &part.entries {
            if entry.ingest_hour_bucket != hour || entry.shard != shard {
                continue;
            }
            let content_hash: [u8; 32] = entry.content_hash.as_slice().try_into().unwrap();
            let key = if entry.level == 0 {
                let writer_id: [u8; 16] = entry.writer_id.as_slice().try_into().unwrap();
                keys::data_key(
                    &tenant_hash(),
                    SIGNAL,
                    entry.shard,
                    Uuid::from_bytes(writer_id),
                    entry.writer_epoch,
                    entry.writer_seq,
                    &content_hash,
                )
                .unwrap()
            } else {
                let input_set_hash: [u8; 32] = entry.writer_id.as_slice().try_into().unwrap();
                keys::l1_part_key(
                    &tenant_hash(),
                    SIGNAL,
                    entry.shard,
                    entry.ingest_hour_bucket,
                    &hex::encode(&input_set_hash[..8]),
                    u32::try_from(entry.writer_epoch).unwrap(),
                    &hex::encode(&content_hash[..8]),
                )
                .unwrap()
            };
            out.insert(key);
        }
    }
    out
}

/// The data-object key each commit record in `commit_keys` names.
async fn data_keys_of(store: &dyn ObjectStoreBackend, commit_keys: &[String]) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for key in commit_keys {
        let rec = ravel_commit::record::decode(&get_full(store, key).await).expect("commit record");
        out.insert(keys::reconstruct_data_key(&rec).expect("data key"));
    }
    out
}

/// The rewrite record keys in `(SHARD, HOUR)`, sorted.
async fn rewrite_record_keys(store: &dyn ObjectStoreBackend) -> Vec<String> {
    let mut out: Vec<String> = list_all(store, &hour_prefix())
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.key)
        .filter(|k| {
            matches!(
                keys::partition_bucket_entry(k),
                Ok(BucketEntry::RewriteRecord(_))
            )
        })
        .collect();
    out.sort();
    out
}

/// The L1 part keys the rewrite record at `key` names.
async fn rewrite_part_keys(store: &dyn ObjectStoreBackend, key: &str) -> BTreeSet<String> {
    let record = erasure::decode_rewrite(&get_full(store, key).await).expect("rewrite record");
    record
        .parts
        .iter()
        .map(|part| keys::reconstruct_rewrite_part_key(&record, part).expect("part key"))
        .collect()
}

async fn put_dreq(store: &dyn ObjectStoreBackend, pending: &PendingErasureRequest) {
    store
        .put(
            &pending.request_key,
            erasure::encode_request(&pending.request),
            PutOptions::default(),
        )
        .await
        .expect("put .dreq");
}

/// The commit prefix of `(SHARD, HOUR)`: the fold and the rewrite both LIST it.
fn hour_prefix() -> String {
    keys::commit_shard_hour_prefix(&tenant_hash(), SIGNAL, SHARD, HOUR).expect("hour prefix")
}

fn done_key() -> String {
    keys::erasure_completion_key(&tenant_hash(), SIGNAL, request_id()).expect("done key")
}

/// The `.done` keys under the request's `del/` prefix.
async fn done_keys(store: &dyn ObjectStoreBackend, pending: &PendingErasureRequest) -> Vec<String> {
    let (dir, _) = pending.request_key.rsplit_once('/').expect("del/ prefix");
    list_all(store, &format!("{dir}/"))
        .await
        .expect("list del/")
        .into_iter()
        .map(|m| m.key)
        .filter(|k| k.ends_with(".done"))
        .collect()
}

fn ids(id: Uuid) -> HashSet<String> {
    HashSet::from([id.to_string()])
}

async fn complete(
    store: &dyn ObjectStoreBackend,
    clock: &FixedClock,
    pending: &PendingErasureRequest,
) -> BucketErasureCompletion {
    bucket_erasure_completion(
        store,
        clock,
        &cfg(),
        &NoLeases,
        &bucket(),
        std::slice::from_ref(pending),
    )
    .await
    .expect("completion")
}

/// One erasure pass over the bucket `(SHARD, HOUR)` at `now_ns` in the shape
/// of `erasure_tick` in tests/erasure_catalog_completion.rs, which mirrors the
/// server's writer: rewrite the bucket, run completion, then write the `.done`
/// CreateIfAbsent only when nothing blocked the request and nothing deferred.
/// Returns the completion and whether a `.done` was written.
async fn erasure_pass(
    store: &dyn ObjectStoreBackend,
    now_ns: i64,
    pending: &PendingErasureRequest,
) -> (BucketErasureCompletion, bool) {
    let clock = FixedClock::new(now_ns);
    let mut memo = MaintainMemo::with_default_interval();
    let outcome = erasure_rewrite_bucket(
        store,
        &clock,
        &cfg(),
        &NoLeases,
        &bucket(),
        std::slice::from_ref(pending),
        &mut memo,
    )
    .await
    .expect("rewrite");
    assert!(
        matches!(
            outcome,
            ErasureRewriteOutcome::Rewritten {
                publish: ravel_maintain::PublishOutcome::Published,
                ..
            }
        ),
        "the rewrite must publish a record, got {outcome:?}"
    );
    let completion = complete(store, &clock, pending).await;
    if completion.unresolved || completion.blocked.contains(&pending.request.request_id) {
        return (completion, false);
    }
    let record = ravel_proto::commit::v1::ErasureCompletion {
        format_version: erasure::FORMAT_VERSION,
        tenant_hash: pending.request.tenant_hash.clone(),
        signal: pending.request.signal,
        request_id: pending.request.request_id.clone(),
        predicate_hash: vec![0x11; 32],
        bucket_drops: vec![],
        requested_unix_ns: pending.request.created_unix_ns,
        completed_unix_ns: now_ns.max(pending.request.created_unix_ns),
        deferral_cause: 0,
    };
    let key = keys::erasure_completion_key_for(&record).expect("done key");
    let written = match store
        .put(
            &key,
            erasure::encode_completion(&record),
            PutOptions::create_if_absent(),
        )
        .await
    {
        Ok(_) => true,
        Err(StoreError::AlreadyExists) => false,
        Err(err) => panic!("put .done: {err}"),
    };
    (completion, written)
}

/// The seeded state: one input in `HOUR - 1`, two in `HOUR`, both carrying the
/// victim series, and the request's `.dreq`.
struct Seeded {
    mem: Arc<MemoryStore>,
    pending: PendingErasureRequest,
    /// The data keys of the two `HOUR` inputs.
    input_data_keys: BTreeSet<String>,
}

async fn seed() -> Seeded {
    let mem = Arc::new(MemoryStore::new());
    seed_metrics_input(mem.as_ref(), SHARD, HOUR - 1, 0xA0, 1).await;
    let first = seed_metrics_input(mem.as_ref(), SHARD, HOUR, 0xA1, 1).await;
    let second = seed_metrics_input(mem.as_ref(), SHARD, HOUR, 0xA2, 2).await;
    let input_data_keys = data_keys_of(mem.as_ref(), &[first, second]).await;
    assert_eq!(input_data_keys.len(), 2);
    let pending = pending_request();
    put_dreq(mem.as_ref(), &pending).await;
    Seeded {
        mem,
        pending,
        input_data_keys,
    }
}

/// The fold at `sealed_now_ns() - 1h`: watermark `HOUR - 1`, so `HOUR` is
/// above it and the HEAD names nothing in `HOUR`.
async fn earlier_fold(mem: &Arc<MemoryStore>) {
    let report = fold_head(mem, sealed_now_ns() - NS_PER_HOUR, 1).await;
    assert!(!report.no_op, "{report:?}");
    assert_eq!(report.watermark_hour, Some(HOUR - 1), "{report:?}");
    assert!(
        head_named_data_keys(mem.as_ref(), SHARD, HOUR)
            .await
            .is_empty(),
        "HEAD names nothing in HOUR before the held fold"
    );
}

// --- T1 and T2 ---------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
enum HeadAtStart {
    /// A fold at `sealed_now_ns() - 1h` published HEAD with watermark
    /// `HOUR - 1`: the held fold CASes against that version.
    Present,
    /// No fold ran: the held fold creates HEAD with CreateIfAbsent.
    Absent,
}

async fn done_before_held_fold_publishes(start: HeadAtStart) {
    let now = sealed_now_ns();
    let Seeded {
        mem,
        pending,
        input_data_keys,
    } = seed().await;
    if start == HeadAtStart::Present {
        earlier_fold(&mem).await;
    }

    let log: Log = Arc::default();
    let hold = Hold::new();
    let fold_store: Arc<dyn ObjectStoreBackend> = Arc::new(HoldHeadPut::new(
        mem.clone(),
        Actor::Fold,
        log.clone(),
        Some(hold.clone()),
    ));
    let erasure_store = HoldHeadPut::new(mem.clone(), Actor::Erasure, log.clone(), None);
    let catalog = catalog_over(fold_store);
    let tenant = tenant_hash();
    let fold = catalog.fold(&tenant, SIGNAL, Uuid::from_u128(2), now, &[], None);
    let erasure = async {
        hold.reached.notified().await;
        let out = erasure_pass(&erasure_store, now, &pending).await;
        hold.release.notify_one();
        out
    };
    let (folded, (completion, written)) = tokio::join!(fold, erasure);

    // 3. Exactly one `.done`, written by the mirrored pass.
    assert!(written, "the mirrored pass wrote the .done");
    assert_eq!(
        done_keys(mem.as_ref(), &pending).await,
        vec![done_key()],
        "exactly one .done under the request's del/ prefix"
    );

    // 4. The released fold published a HEAD naming both pre-rewrite inputs.
    let report = folded.expect("the released fold returns Ok");
    assert!(!report.no_op, "{report:?}");
    assert_eq!(report.watermark_hour, Some(HOUR), "{report:?}");
    let record_keys = rewrite_record_keys(mem.as_ref()).await;
    assert_eq!(record_keys.len(), 1, "one rewrite record: {record_keys:?}");
    let part_keys = rewrite_part_keys(mem.as_ref(), &record_keys[0]).await;
    assert!(!part_keys.is_empty());
    let named = head_named_data_keys(mem.as_ref(), SHARD, HOUR).await;
    assert_eq!(
        named, input_data_keys,
        "HEAD names exactly the two pre-rewrite inputs of HOUR"
    );
    assert!(
        named.is_disjoint(&part_keys),
        "HEAD names no rewrite part key"
    );

    // 2. Completion was clear when the .done was written.
    assert_eq!(completion, BucketErasureCompletion::default());

    // 1. The order of the five events.
    let log = log.lock().unwrap().clone();
    let head = head_key();
    let fold_list = only_position(&log, Actor::Fold, "list", &hour_prefix());
    let rewrite_put = only_position(&log, Actor::Erasure, "put", &record_keys[0]);
    let head_gets = positions(&log, Actor::Erasure, "get", &head);
    let last_head_get = *head_gets.last().expect("the erasure side read HEAD");
    let done_put = only_position(&log, Actor::Erasure, "put", &done_key());
    let fold_head_put = only_position(&log, Actor::Fold, "put", &head);
    assert!(
        fold_list < rewrite_put
            && rewrite_put < last_head_get
            && last_head_get < done_put
            && done_put < fold_head_put,
        "fold LIST {fold_list} < rewrite PUT {rewrite_put} < erasure HEAD GET \
         {last_head_get} < .done PUT {done_put} < fold HEAD PUT {fold_head_put}"
    );
    let (want_start, want_put) = match start {
        HeadAtStart::Present => ("ok", "ok"),
        HeadAtStart::Absent => ("not_found", "ok"),
    };
    assert_eq!(
        log[last_head_get].outcome, want_start,
        "completion's HEAD GET"
    );
    assert_eq!(log[fold_head_put].outcome, want_put, "the fold's HEAD PUT");
    let fold_head_gets = positions(&log, Actor::Fold, "get", &head);
    assert_eq!(
        log[fold_head_gets[0]].outcome, want_start,
        "the fold's first HEAD GET"
    );
    assert!(fold_head_gets[0] < fold_list);
    assert_eq!(
        positions(&log, Actor::Fold, "list", &hour_prefix()).len(),
        1,
        "the fold listed HOUR once, before the rewrite"
    );

    // 5. Completion called again blocks on the published HEAD; the .done stays.
    let clock = FixedClock::new(now);
    let again = complete(mem.as_ref(), &clock, &pending).await;
    assert_eq!(again.blocked, ids(request_id()));
    assert_eq!(again.blocked_by_head, ids(request_id()));
    assert_eq!(again.refold_hours, BTreeSet::from([HOUR]));
    assert!(!again.unresolved);
    assert_eq!(done_keys(mem.as_ref(), &pending).await, vec![done_key()]);

    // 6. A fold at the same now_ns is a no-op and leaves HEAD's bytes.
    let head_bytes = get_full(mem.as_ref(), &head).await;
    let same = fold_head(&mem, now, 3).await;
    assert!(same.no_op, "{same:?}");
    assert_eq!(get_full(mem.as_ref(), &head).await, head_bytes);

    // 7. The next fold that advances the watermark names the rewrite's parts.
    let next = fold_head(&mem, now + NS_PER_HOUR, 4).await;
    assert!(!next.no_op, "{next:?}");
    assert_eq!(next.watermark_hour, Some(HOUR + 1), "{next:?}");
    let named = head_named_data_keys(mem.as_ref(), SHARD, HOUR).await;
    assert_eq!(named, part_keys, "HEAD names exactly the rewrite parts");
    assert!(named.is_disjoint(&input_data_keys));
    assert_eq!(
        complete(mem.as_ref(), &clock, &pending).await,
        BucketErasureCompletion::default(),
        "completion is clear once HEAD names the rewrite parts"
    );
}

/// HEAD present with `HOUR` above its watermark: the held fold lists `HOUR`
/// before the rewrite record exists and CASes against the HEAD version it read
/// at its start. Completion reads that same HEAD, which names nothing in
/// `HOUR`, and returns clear; the mirrored pass writes `.done`; the fold then
/// publishes a HEAD naming both pre-rewrite inputs.
///
/// Rules out: a completion check that sees the in-flight fold (assertion 2
/// would fail), and a fold that re-lists the hour after the record exists
/// (assertion 4 would fail).
#[tokio::test]
async fn done_can_precede_an_in_flight_fold_naming_the_input() {
    done_before_held_fold_publishes(HeadAtStart::Present).await;
}

/// The tenant's first fold: HEAD absent at the fold's start, so the fold
/// rebuilds from the listing and publishes CreateIfAbsent. Completion's HEAD
/// GET answers NotFound, which it treats as naming nothing, and returns clear.
#[tokio::test]
async fn done_can_precede_an_in_flight_first_fold_naming_the_input() {
    done_before_held_fold_publishes(HeadAtStart::Absent).await;
}

// --- T3 ----------------------------------------------------------------------

/// The control: the same fold at `sealed_now_ns()` completes before the
/// rewrite, so HEAD already names both inputs when completion reads it.
/// Completion blocks the request by HEAD with `refold_hours = {HOUR}`, and no
/// `.done` is written. The check blocks here and not in T1: the gap is in the
/// order of the steps, not in the check.
#[tokio::test]
async fn a_folded_hour_blocks_done_while_head_names_the_input() {
    let now = sealed_now_ns();
    let Seeded {
        mem,
        pending,
        input_data_keys,
    } = seed().await;
    earlier_fold(&mem).await;
    let report = fold_head(&mem, now, 2).await;
    assert_eq!(report.watermark_hour, Some(HOUR), "{report:?}");
    assert_eq!(
        head_named_data_keys(mem.as_ref(), SHARD, HOUR).await,
        input_data_keys
    );

    let (completion, written) = erasure_pass(mem.as_ref(), now, &pending).await;
    assert_eq!(completion.blocked, ids(request_id()));
    assert_eq!(completion.blocked_by_head, ids(request_id()));
    assert_eq!(completion.refold_hours, BTreeSet::from([HOUR]));
    assert!(!completion.unresolved);
    assert!(!written);
    assert!(done_keys(mem.as_ref(), &pending).await.is_empty());
}
