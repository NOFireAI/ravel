//! The first-sight condition on erasure completion (#4747, ADR-4747
//! decision (a)): a `.done` waits for a HEAD version read after the request's
//! rewrite records were listed, so a catalog fold that listed the rewritten
//! hour before the rewrite record existed, and is still about to publish,
//! cannot be overtaken.
//!
//! The folds and the erasure steps share one `MemoryStore` through
//! [`HoldHeadPut`] wrappers that log every request in one ordered log. A
//! fold's wrapper can hold its first HEAD PUT until the erasure side has run
//! its passes. Both run in one task under `tokio::join!`, with fixed clocks
//! and fixed `now_ns` values only.
//!
//! The server's `.done` writer is crate-private
//! (services/ravel-server/src/maintain.rs), so [`Rig::pass`] writes `.done`
//! the way `erasure_tick` in tests/erasure_catalog_completion.rs does, in the
//! order the first-sight condition requires: rewrite every bucket, gather
//! every bucket ([`gather_erasure_completion`]), judge every bucket through one
//! fresh [`SnapshotReachability`] ([`judge_erasure_completion`]) with one
//! [`ErasureFirstSights`] kept across passes, then write `.done`
//! CreateIfAbsent for each request no bucket blocked, only when nothing
//! deferred. These tests do not run the server path.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::collections::{BTreeSet, HashSet};
use std::ops::Range;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use common::*;
use ravel_commit::erasure;
use ravel_commit::keys::{self, BucketEntry};
use ravel_maintain::erasure_rewrite::{
    ErasureFirstSights, FirstSight, GatheredErasureCompletion, gather_erasure_completion,
    judge_erasure_completion,
};
use ravel_maintain::{
    Bucket, BucketErasureCompletion, CompactorConfig, ErasureRewriteOutcome, FixedClock,
    LeaseCheck, MaintainMemo, NoLeases, PendingErasureRequest, SnapshotReachability,
    erasure_rewrite_bucket,
};
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, MultipartUpload, ObjectMeta,
    ObjectStoreBackend, PageToken, Pin, PinnedRead, PutMode, PutOptions, PutOutcome, StoreError,
    Version, list_all,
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

/// A fold's HEAD PUT hold: `reached` is signalled when the PUT arrives, and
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

/// A backend over one shared store that logs every request with its actor
/// label and, when it carries a [`Hold`], holds the first PUT of the HEAD key.
struct HoldHeadPut {
    inner: Arc<dyn ObjectStoreBackend>,
    actor: Actor,
    log: Log,
    head_key: String,
    hold: Option<Arc<Hold>>,
}

impl HoldHeadPut {
    fn new(
        inner: Arc<dyn ObjectStoreBackend>,
        actor: Actor,
        log: Log,
        hold: Option<Arc<Hold>>,
    ) -> Self {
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

// --- Fixtures ----------------------------------------------------------------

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

/// A request erasing `__name__ = victim`, over every event time when
/// `window` is `None`, else over `[start, end)`.
fn request_with(id: Uuid, window: Option<(i64, i64)>) -> PendingErasureRequest {
    let (window_start_ns, window_end_ns) = window.unwrap_or((0, 0));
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
            window_start_ns,
            window_end_ns,
            reason: String::new(),
        },
    }
}

/// One windowless request erasing `__name__ = victim`.
fn pending_request() -> PendingErasureRequest {
    request_with(request_id(), None)
}

/// One metrics L0 input in `hour` on `shard` carrying a `keep` series and,
/// when `victim`, a `victim` series, from writer `writer`. Returns its commit
/// key.
async fn seed_input(
    store: &dyn ObjectStoreBackend,
    shard: u32,
    hour: u32,
    writer: u128,
    seq: u64,
    victim: bool,
) -> String {
    let ns = i64::from(hour) * NS_PER_HOUR;
    let mut series = vec![raw_series("keep", &[("k", "a")], &[(ns + 1_000, 1.0)])];
    if victim {
        series.push(raw_series(
            "victim",
            &[("k", "b")],
            &[(ns + 2_000 + seq as i64, 5.0)],
        ));
    }
    seed_input_on(
        store,
        shard,
        &InputSpec::new_at(hour, Uuid::from_u128(writer), 1, seq, series),
    )
    .await
}

/// A victim-carrying input, as the reproduction seeded them.
async fn seed_metrics_input(
    store: &dyn ObjectStoreBackend,
    shard: u32,
    hour: u32,
    writer: u128,
    seq: u64,
) -> String {
    seed_input(store, shard, hour, writer, seq, true).await
}

fn catalog_over(store: Arc<dyn ObjectStoreBackend>) -> ravel_catalog::Catalog {
    let config = ravel_catalog::CatalogConfig {
        shard_count: SHARD + 1,
        ..Default::default()
    };
    ravel_catalog::Catalog::new(store, config).expect("catalog")
}

async fn read_head(store: &dyn ObjectStoreBackend) -> ravel_proto::catalog::v1::SnapshotHead {
    let got = get_full(store, &head_key()).await;
    ravel_catalog::decode_head(got.as_ref()).expect("HEAD decodes")
    rollups: None,
}

/// The store version of the current HEAD.
async fn head_version(store: &dyn ObjectStoreBackend) -> Version {
    store
        .get(&head_key(), GetRange::Full)
        .await
        .expect("HEAD present")
        .version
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

/// The rewrite record keys in bucket `b`, sorted.
async fn rewrite_record_keys_in(store: &dyn ObjectStoreBackend, b: &Bucket) -> Vec<String> {
    let mut out: Vec<String> = list_all(store, &prefix_of(b))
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

/// The rewrite record keys in `(SHARD, HOUR)`, sorted.
async fn rewrite_record_keys(store: &dyn ObjectStoreBackend) -> Vec<String> {
    rewrite_record_keys_in(store, &bucket()).await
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

/// The commit prefix of `b`: the fold and the rewrite both LIST it.
fn prefix_of(b: &Bucket) -> String {
    keys::commit_shard_hour_prefix(&tenant_hash(), SIGNAL, b.shard, b.ingest_hour_bucket)
        .expect("hour prefix")
}

/// The commit prefix of `(SHARD, HOUR)`.
fn hour_prefix() -> String {
    prefix_of(&bucket())
}

fn done_key_of(id: Uuid) -> String {
    keys::erasure_completion_key(&tenant_hash(), SIGNAL, id).expect("done key")
}

fn done_key() -> String {
    done_key_of(request_id())
}

/// The `.done` keys under the tenant and signal's `del/` prefix.
async fn done_keys(store: &dyn ObjectStoreBackend) -> Vec<String> {
    list_all(store, &keys::del_prefix(&tenant_hash(), SIGNAL))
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

fn id_set(list: &[Uuid]) -> BTreeSet<String> {
    list.iter().map(Uuid::to_string).collect()
}

// --- The rig and its pass ----------------------------------------------------

/// The shared store, the one ordered log, and the erasure side's logging
/// handle.
struct Rig {
    /// What the folds and the erasure side read and write through: a
    /// `MemoryStore`, or a wrapper over one.
    base: Arc<dyn ObjectStoreBackend>,
    log: Log,
    erasure: Arc<HoldHeadPut>,
}

/// What one [`Rig::pass`] did.
#[derive(Debug)]
struct PassOut {
    /// Each judged bucket's completion, in judge order.
    judged: Vec<BucketErasureCompletion>,
    /// The request ids whose `.done` this pass wrote.
    done: BTreeSet<String>,
    deferred: bool,
    /// The log indexes of the whole pass, and of its judge steps.
    span: Range<usize>,
    judges: Range<usize>,
}

impl PassOut {
    fn held(&self) -> HashSet<String> {
        self.judged
            .iter()
            .flat_map(|c| c.held_for_newer_head.iter().cloned())
            .collect()
    }

    fn held_hours(&self) -> BTreeSet<u32> {
        self.judged
            .iter()
            .flat_map(|c| c.held_for_newer_head_hours.iter().copied())
            .collect()
    }

    fn blocked_by_head(&self) -> HashSet<String> {
        self.judged
            .iter()
            .flat_map(|c| c.blocked_by_head.iter().cloned())
            .collect()
    }

    fn refold_hours(&self) -> BTreeSet<u32> {
        self.judged
            .iter()
            .flat_map(|c| c.refold_hours.iter().copied())
            .collect()
    }
}

impl Rig {
    fn over(base: Arc<dyn ObjectStoreBackend>) -> Self {
        let log: Log = Arc::default();
        let erasure = Arc::new(HoldHeadPut::new(
            base.clone(),
            Actor::Erasure,
            log.clone(),
            None,
        ));
        Rig { base, log, erasure }
    }

    fn new() -> Self {
        let mem = Arc::new(MemoryStore::new());
        Rig::over(mem)
    }

    fn log(&self) -> Vec<Event> {
        self.log.lock().unwrap().clone()
    }

    fn mark(&self) -> usize {
        self.log.lock().unwrap().len()
    }

    /// A catalog whose requests are logged as the fold's, holding its first
    /// HEAD PUT on `hold`.
    fn catalog(&self, hold: Option<Arc<Hold>>) -> ravel_catalog::Catalog {
        catalog_over(Arc::new(HoldHeadPut::new(
            self.base.clone(),
            Actor::Fold,
            self.log.clone(),
            hold,
        )))
    }

    /// One fold at `now_ns` with no hold.
    async fn fold(&self, now_ns: i64, folder: u128) -> ravel_catalog::FoldReport {
        self.catalog(None)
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

    /// One fold at `now_ns` with a targeted re-fold of `hours`, no hold.
    async fn refold(&self, now_ns: i64, folder: u128, hours: &[u32]) -> ravel_catalog::FoldReport {
        self.catalog(None)
            .fold_with_refold_request(
                &tenant_hash(),
                SIGNAL,
                Uuid::from_u128(folder),
                now_ns,
                &[],
                None,
                &ravel_catalog::RefoldRequest::from_hours(hours.iter().copied()),
            )
            .await
            .expect("refold publishes a HEAD")
    }

    /// The erasure side's HEAD GETs in `span`.
    fn head_gets(&self, span: &Range<usize>) -> usize {
        self.log()[span.clone()]
            .iter()
            .filter(|e| e.actor == Actor::Erasure && e.op == "get" && e.key == head_key())
            .count()
    }

    /// The erasure side's requests of `op` in `span` whose key contains
    /// `fragment`.
    fn requests(&self, span: &Range<usize>, op: &str, fragment: &str) -> usize {
        self.log()[span.clone()]
            .iter()
            .filter(|e| e.actor == Actor::Erasure && e.op == op && e.key.contains(fragment))
            .count()
    }

    /// One erasure pass at `now_ns` with the gather and judge steps through
    /// `self.erasure`. See [`Rig::pass_with`].
    async fn pass(
        &self,
        sights: &mut ErasureFirstSights,
        now_ns: i64,
        rewrite: &[Bucket],
        judge: &[Bucket],
    ) -> PassOut {
        self.pass_with(self.erasure.as_ref(), sights, now_ns, rewrite, judge)
            .await
    }

    /// One erasure pass at `now_ns`: list the pending requests, rewrite each
    /// bucket of `rewrite` (published, already applied or nothing to apply;
    /// a bucket of `judge` left out of `rewrite` is a deferral), gather every
    /// bucket of `judge` through `check`, judge every gathered bucket through
    /// one fresh cache and `sights`, then write a `.done` CreateIfAbsent for
    /// each request no bucket blocked, only when nothing deferred. A gather
    /// or judge `Err` is a deferral.
    async fn pass_with(
        &self,
        check: &dyn ObjectStoreBackend,
        sights: &mut ErasureFirstSights,
        now_ns: i64,
        rewrite: &[Bucket],
        judge: &[Bucket],
    ) -> PassOut {
        let mut reach = SnapshotReachability::new();
        self.pass_through(check, &mut reach, sights, now_ns, rewrite, judge)
            .await
    }

    /// [`Rig::pass_with`] judging through the caller's cache `reach` instead
    /// of a fresh one.
    async fn pass_through(
        &self,
        check: &dyn ObjectStoreBackend,
        reach: &mut SnapshotReachability,
        sights: &mut ErasureFirstSights,
        now_ns: i64,
        rewrite: &[Bucket],
        judge: &[Bucket],
    ) -> PassOut {
        self.pass_through_hold(check, reach, sights, &NoLeases, now_ns, rewrite, judge)
            .await
    }

    /// [`Rig::pass`] with `hold` passed to every gather as its legal-hold
    /// check.
    async fn pass_under_hold(
        &self,
        sights: &mut ErasureFirstSights,
        hold: &dyn LeaseCheck,
        now_ns: i64,
        rewrite: &[Bucket],
        judge: &[Bucket],
    ) -> PassOut {
        let mut reach = SnapshotReachability::new();
        self.pass_through_hold(
            self.erasure.as_ref(),
            &mut reach,
            sights,
            hold,
            now_ns,
            rewrite,
            judge,
        )
        .await
    }

    /// [`Rig::pass_through`] with `hold` passed to every gather.
    #[allow(clippy::too_many_arguments)]
    async fn pass_through_hold(
        &self,
        check: &dyn ObjectStoreBackend,
        reach: &mut SnapshotReachability,
        sights: &mut ErasureFirstSights,
        hold: &dyn LeaseCheck,
        now_ns: i64,
        rewrite: &[Bucket],
        judge: &[Bucket],
    ) -> PassOut {
        let start = self.mark();
        let store: &dyn ObjectStoreBackend = self.erasure.as_ref();
        let clock = FixedClock::new(now_ns);
        let mut memo = MaintainMemo::with_default_interval();
        let pending = ravel_maintain::pending_erasure_requests(store, &tenant_hash(), SIGNAL)
            .await
            .expect("list pending requests");
        let mut deferred = judge.iter().any(|b| !rewrite.contains(b));
        for b in rewrite {
            let outcome =
                erasure_rewrite_bucket(store, &clock, &cfg(), &NoLeases, b, &pending, &mut memo)
                    .await
                    .expect("rewrite");
            match outcome {
                ErasureRewriteOutcome::Rewritten {
                    publish: ravel_maintain::PublishOutcome::Published,
                    ..
                }
                | ErasureRewriteOutcome::AlreadyApplied
                | ErasureRewriteOutcome::NoApplicableRequests => {}
                other => panic!("the rewrite of {b:?} must publish or be applied, got {other:?}"),
            }
        }
        let mut gathered: Vec<GatheredErasureCompletion> = Vec::new();
        for b in judge {
            match gather_erasure_completion(sights, check, &clock, &cfg(), hold, b, &pending).await
            {
                Ok(g) => gathered.push(g),
                Err(_) => deferred = true,
            }
        }
        let judge_start = self.mark();
        let mut judged = Vec::new();
        let mut blocked = HashSet::new();
        for g in &gathered {
            match judge_erasure_completion(reach, sights, check, g).await {
                Ok(c) => {
                    deferred |= c.unresolved;
                    blocked.extend(c.blocked.iter().cloned());
                    judged.push(c);
                }
                Err(_) => deferred = true,
            }
        }
        let judge_end = self.mark();
        let mut done = BTreeSet::new();
        if !deferred {
            for entry in &pending {
                if blocked.contains(&entry.request.request_id) {
                    continue;
                }
                let record = ravel_proto::commit::v1::ErasureCompletion {
                    format_version: erasure::FORMAT_VERSION,
                    tenant_hash: entry.request.tenant_hash.clone(),
                    signal: entry.request.signal,
                    request_id: entry.request.request_id.clone(),
                    predicate_hash: vec![0x11; 32],
                    bucket_drops: vec![],
                    requested_unix_ns: entry.request.created_unix_ns,
                    completed_unix_ns: now_ns.max(entry.request.created_unix_ns),
                    deferral_cause: 0,
                };
                let key = keys::erasure_completion_key_for(&record).expect("done key");
                match store
                    .put(
                        &key,
                        erasure::encode_completion(&record),
                        PutOptions::create_if_absent(),
                    )
                    .await
                {
                    Ok(_) => {
                        done.insert(entry.request.request_id.clone());
                    }
                    Err(StoreError::AlreadyExists) => {}
                    Err(err) => panic!("put .done: {err}"),
                }
            }
        }
        PassOut {
            judged,
            done,
            deferred,
            span: start..self.mark(),
            judges: judge_start..judge_end,
        }
    }
}

/// The seeded state: one input in `HOUR - 1`, two in `HOUR`, all carrying the
/// victim series, and the request's `.dreq`.
struct Seeded {
    rig: Rig,
    /// The data keys of the two `HOUR` inputs.
    input_data_keys: BTreeSet<String>,
}

async fn seed_over(rig: Rig) -> Seeded {
    let store = rig.base.as_ref();
    seed_metrics_input(store, SHARD, HOUR - 1, 0xA0, 1).await;
    let first = seed_metrics_input(store, SHARD, HOUR, 0xA1, 1).await;
    let second = seed_metrics_input(store, SHARD, HOUR, 0xA2, 2).await;
    let input_data_keys = data_keys_of(store, &[first, second]).await;
    assert_eq!(input_data_keys.len(), 2);
    put_dreq(store, &pending_request()).await;
    Seeded {
        rig,
        input_data_keys,
    }
}

async fn seed() -> Seeded {
    seed_over(Rig::new()).await
}

/// The fold at `sealed_now_ns() - 1h`: watermark `HOUR - 1`, so `HOUR` is
/// above it and the HEAD names nothing in `HOUR`.
async fn earlier_fold(rig: &Rig) {
    let report = rig.fold(sealed_now_ns() - NS_PER_HOUR, 1).await;
    assert!(!report.no_op, "{report:?}");
    assert_eq!(report.watermark_hour, Some(HOUR - 1), "{report:?}");
    assert!(
        head_named_data_keys(rig.base.as_ref(), SHARD, HOUR)
            .await
            .is_empty(),
        "HEAD names nothing in HOUR before the held fold"
    );
}

/// The one rewrite record of `(SHARD, HOUR)` and the part keys it names.
async fn the_rewrite(store: &dyn ObjectStoreBackend) -> (String, BTreeSet<String>) {
    let record_keys = rewrite_record_keys(store).await;
    assert_eq!(record_keys.len(), 1, "one rewrite record: {record_keys:?}");
    let parts = rewrite_part_keys(store, &record_keys[0]).await;
    assert!(!parts.is_empty());
    (record_keys[0].clone(), parts)
}

/// The index of the HEAD PUT of the fold whose events lie in `span`.
fn fold_head_put_in(log: &[Event], span: &Range<usize>) -> usize {
    let found: Vec<usize> = positions(log, Actor::Fold, "put", &head_key())
        .into_iter()
        .filter(|i| span.contains(i))
        .collect();
    assert_eq!(found.len(), 1, "exactly one fold HEAD PUT in {span:?}");
    found[0]
}

// --- The control -------------------------------------------------------------

/// The fold at `sealed_now_ns()` completes before the rewrite, so HEAD already
/// names both inputs when the judge reads it. The judge blocks the request by
/// HEAD with `refold_hours = {HOUR}`, holds nothing for a newer head, and no
/// `.done` is written.
#[tokio::test]
async fn a_folded_hour_blocks_done_while_head_names_the_input() {
    let now = sealed_now_ns();
    let Seeded {
        rig,
        input_data_keys,
    } = seed().await;
    earlier_fold(&rig).await;
    let report = rig.fold(now, 2).await;
    assert_eq!(report.watermark_hour, Some(HOUR), "{report:?}");
    assert_eq!(
        head_named_data_keys(rig.base.as_ref(), SHARD, HOUR).await,
        input_data_keys
    );

    let mut sights = ErasureFirstSights::default();
    let pass = rig.pass(&mut sights, now, &[bucket()], &[bucket()]).await;
    assert_eq!(pass.judged.len(), 1);
    let completion = &pass.judged[0];
    assert_eq!(completion.blocked, ids(request_id()));
    assert_eq!(completion.blocked_by_head, ids(request_id()));
    assert_eq!(completion.refold_hours, BTreeSet::from([HOUR]));
    assert!(completion.held_for_newer_head.is_empty());
    assert!(completion.held_for_newer_head_hours.is_empty());
    assert!(!completion.unresolved);
    assert!(pass.done.is_empty());
    assert!(done_keys(rig.base.as_ref()).await.is_empty());
}

// --- Row 1 -------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum HeadAtStart {
    /// A fold at `sealed_now_ns() - 1h` published HEAD with watermark
    /// `HOUR - 1`: the held fold CASes against that version.
    Present,
    /// No fold ran: the held fold creates HEAD with CreateIfAbsent.
    Absent,
}

/// Row 1 over `seeded`: a fold lists `HOUR` and is held at its HEAD PUT; the
/// rewrite publishes; passes 1 and 2 hold the request for a newer head and
/// write no `.done`; the released fold names both inputs; pass 3 blocks by
/// HEAD; a fold one hour later names the rewrite's part; pass 4 writes the one
/// `.done`; one more fold names neither input.
async fn done_waits_for_a_newer_head(seeded: Seeded, start: HeadAtStart) {
    let now = sealed_now_ns();
    let Seeded {
        rig,
        input_data_keys,
    } = seeded;
    if start == HeadAtStart::Present {
        earlier_fold(&rig).await;
    }
    let v1 = match start {
        HeadAtStart::Present => FirstSight::Version(head_version(rig.base.as_ref()).await),
        HeadAtStart::Absent => FirstSight::Absent,
    };
    let mut sights = ErasureFirstSights::default();
    let hold = Hold::new();
    let catalog = rig.catalog(Some(hold.clone()));
    let tenant = tenant_hash();
    let fold = catalog.fold(&tenant, SIGNAL, Uuid::from_u128(2), now, &[], None);
    let erasure = async {
        hold.reached.notified().await;
        let p1 = rig.pass(&mut sights, now, &[bucket()], &[bucket()]).await;
        let p2 = rig.pass(&mut sights, now, &[bucket()], &[bucket()]).await;
        hold.release.notify_one();
        (p1, p2)
    };
    let (folded, (p1, p2)) = tokio::join!(fold, erasure);
    let (record_key, part_keys) = the_rewrite(rig.base.as_ref()).await;

    for (n, pass) in [(1, &p1), (2, &p2)] {
        assert!(pass.done.is_empty(), "pass {n} writes no .done: {pass:?}");
        assert!(!pass.deferred, "pass {n}");
        assert_eq!(pass.held(), ids(request_id()), "pass {n} holds the request");
        assert_eq!(pass.held_hours(), BTreeSet::from([HOUR]), "pass {n}");
        assert!(pass.blocked_by_head().is_empty(), "pass {n}");
        assert!(pass.refold_hours().is_empty(), "pass {n}");
        assert_eq!(
            rig.head_gets(&pass.span),
            1,
            "pass {n}: one erasure HEAD GET"
        );
    }
    assert_eq!(sights.len(), 1);
    assert_eq!(
        sights.get(&record_key),
        Some(&v1),
        "the first sight is HEAD at the start"
    );

    // The first sight (the cache's HEAD GET of pass 1) follows the erasure
    // LIST of the hour that follows the rewrite record PUT.
    let log = rig.log();
    let record_put = only_position(&log, Actor::Erasure, "put", &record_key);
    let list_after = positions(&log, Actor::Erasure, "list", &hour_prefix())
        .into_iter()
        .find(|i| *i > record_put)
        .expect("an erasure LIST of HOUR after the rewrite record PUT");
    let first_sight = positions(&log, Actor::Erasure, "get", &head_key())
        .into_iter()
        .find(|i| p1.span.contains(i))
        .expect("pass 1 reads HEAD");
    assert!(
        record_put < list_after && list_after < first_sight,
        "rewrite PUT {record_put} < erasure LIST {list_after} < first-sight GET {first_sight}"
    );
    let fold_list = only_position(&log, Actor::Fold, "list", &hour_prefix());
    assert!(
        fold_list < record_put,
        "the held fold listed HOUR before the rewrite"
    );

    // The released fold names exactly the two inputs.
    let report = folded.expect("the released fold returns Ok");
    assert!(!report.no_op, "{report:?}");
    assert_eq!(report.watermark_hour, Some(HOUR), "{report:?}");
    assert_eq!(
        head_named_data_keys(rig.base.as_ref(), SHARD, HOUR).await,
        input_data_keys,
        "HEAD names exactly the two pre-rewrite inputs of HOUR"
    );

    let p3 = rig.pass(&mut sights, now, &[bucket()], &[bucket()]).await;
    assert_eq!(p3.blocked_by_head(), ids(request_id()));
    assert_eq!(p3.refold_hours(), BTreeSet::from([HOUR]));
    assert!(p3.held().is_empty());
    assert!(p3.done.is_empty());

    let before_fold = rig.mark();
    let next = rig.fold(now + NS_PER_HOUR, 4).await;
    assert_eq!(next.watermark_hour, Some(HOUR + 1), "{next:?}");
    let fold_span = before_fold..rig.mark();
    assert_eq!(
        head_named_data_keys(rig.base.as_ref(), SHARD, HOUR).await,
        part_keys,
        "HEAD names exactly the rewrite's parts"
    );

    let p4 = rig.pass(&mut sights, now, &[bucket()], &[bucket()]).await;
    assert_eq!(p4.done, id_set(&[request_id()]), "pass 4 writes the .done");
    assert_eq!(done_keys(rig.base.as_ref()).await, vec![done_key()]);
    let log = rig.log();
    let fold_put = fold_head_put_in(&log, &fold_span);
    let done_put = only_position(&log, Actor::Erasure, "put", &done_key());
    assert!(
        fold_put < done_put,
        "HEAD PUT {fold_put} < .done PUT {done_put}"
    );

    let last = rig.fold(now + 2 * NS_PER_HOUR, 5).await;
    assert!(!last.no_op, "{last:?}");
    let named = head_named_data_keys(rig.base.as_ref(), SHARD, HOUR).await;
    assert!(
        named.is_disjoint(&input_data_keys),
        "HEAD names neither input"
    );
}

/// Row 1, HEAD present: the held fold read HEAD v1 and listed `HOUR` before
/// the rewrite record existed. The judge's first sight of the record is v1,
/// and no pass reading v1 completes the request.
///
/// Rules out: the old check (`.done` at pass 1, before the fold publishes a
/// HEAD naming both inputs).
#[tokio::test]
async fn done_waits_for_a_head_newer_than_the_rewrite() {
    done_waits_for_a_newer_head(seed().await, HeadAtStart::Present).await;
}

/// Row 1, HEAD absent: the held fold is the tenant's first. An absent HEAD is
/// a first sight and never a completing read.
///
/// Rules out: the old check, and a rule that lets an absent HEAD pass (`.done`
/// at pass 1 or 2).
#[tokio::test]
async fn done_waits_for_a_head_newer_than_the_rewrite_on_a_first_fold() {
    done_waits_for_a_newer_head(seed().await, HeadAtStart::Absent).await;
}

// --- Row 11 ------------------------------------------------------------------

const OTHER_SHARD: u32 = 3;

/// The six buckets of row 11: `HOUR - 2 ..= HOUR` on `SHARD` and
/// `OTHER_SHARD`.
fn six_buckets() -> Vec<Bucket> {
    let mut out = Vec::new();
    for hour in HOUR - 2..=HOUR {
        for shard in [SHARD, OTHER_SHARD] {
            out.push(Bucket::new(tenant_hash(), SIGNAL, shard, hour));
        }
    }
    out
}

/// Row 11 through pass 1: HEAD at watermark `HOUR - 3` names nothing in the
/// six buckets; each bucket holds one victim input and is rewritten by pass
/// 1, whose six judges share one cache.
async fn six_buckets_after_pass_one() -> (Rig, ErasureFirstSights, Version) {
    let now = sealed_now_ns();
    let rig = Rig::new();
    let store = rig.base.as_ref();
    seed_input(store, SHARD, HOUR - 3, 0xB0, 1, false).await;
    for (writer, b) in (0xB1..).zip(six_buckets()) {
        seed_input(store, b.shard, b.ingest_hour_bucket, writer, 1, true).await;
    }
    put_dreq(store, &pending_request()).await;
    let report = rig.fold(now - 3 * NS_PER_HOUR, 1).await;
    assert_eq!(report.watermark_hour, Some(HOUR - 3), "{report:?}");
    let v1 = head_version(store).await;

    let mut sights = ErasureFirstSights::default();
    let buckets = six_buckets();
    let p1 = rig.pass(&mut sights, now, &buckets, &buckets).await;
    assert_eq!(p1.judged.len(), 6);
    assert_eq!(rig.head_gets(&p1.span), 1, "one HEAD GET for six buckets");
    assert_eq!(
        rig.head_gets(&p1.judges),
        1,
        "the cache's GET, no fresh read"
    );
    assert_eq!(sights.len(), 6);
    for b in &buckets {
        let records = rewrite_record_keys_in(store, b).await;
        assert_eq!(records.len(), 1, "{b:?}");
        assert_eq!(
            sights.get(&records[0]),
            Some(&FirstSight::Version(v1.clone())),
            "{b:?}"
        );
    }
    assert_eq!(p1.held(), ids(request_id()));
    assert!(p1.blocked_by_head().is_empty());
    assert!(p1.done.is_empty());
    assert_eq!(
        rig.requests(&p1.judges, "list", ""),
        0,
        "the judges LIST nothing"
    );
    assert_eq!(
        rig.requests(&p1.judges, "put", ""),
        0,
        "the judges PUT nothing"
    );
    assert_eq!(
        rig.requests(&p1.judges, "delete", ""),
        0,
        "the judges DELETE nothing"
    );
    (rig, sights, v1)
}

/// Row 11: a pass that gathers every bucket and then judges every bucket
/// through one cache reads HEAD once, however many first sights it takes.
/// The next pass after HEAD moves completes with one HEAD GET; with HEAD
/// unchanged it does not.
///
/// Rules out: a first-sight read per bucket or per judge (7 HEAD GETs in
/// pass 1), and a permit on an equal version (`.done` in pass 2b).
#[tokio::test]
async fn a_pass_reads_head_once_for_every_bucket() {
    let now = sealed_now_ns();
    let buckets = six_buckets();

    // 2a: a fold moves HEAD to another version naming only rewrite parts.
    let (rig, mut sights, v1) = six_buckets_after_pass_one().await;
    let report = rig.fold(now, 2).await;
    assert_eq!(report.watermark_hour, Some(HOUR), "{report:?}");
    assert_ne!(head_version(rig.base.as_ref()).await, v1);
    for b in &buckets {
        let records = rewrite_record_keys_in(rig.base.as_ref(), b).await;
        let parts = rewrite_part_keys(rig.base.as_ref(), &records[0]).await;
        assert_eq!(
            head_named_data_keys(rig.base.as_ref(), b.shard, b.ingest_hour_bucket).await,
            parts,
            "{b:?}"
        );
    }
    let p2 = rig.pass(&mut sights, now, &buckets, &buckets).await;
    assert_eq!(rig.head_gets(&p2.span), 1);
    assert_eq!(p2.done, id_set(&[request_id()]));

    // 2b: HEAD unchanged.
    let (rig, mut sights, v1) = six_buckets_after_pass_one().await;
    let p2 = rig.pass(&mut sights, now, &buckets, &buckets).await;
    assert_eq!(head_version(rig.base.as_ref()).await, v1);
    assert_eq!(rig.head_gets(&p2.span), 1);
    assert!(p2.done.is_empty(), "{p2:?}");
    assert_eq!(p2.held(), ids(request_id()));
}

// --- Row 4 -------------------------------------------------------------------

/// Row 4, the misordered caller: one cache serves the whole of pass 1, and
/// its HEAD read (v1, taken while judging `HOUR - 1`) predates the gather of
/// `HOUR`. A fold then publishes v2, and fold S reads v2, lists `HOUR` and is
/// held before `HOUR`'s rewrite. The judge of `HOUR` does not take the stale
/// v1 as the first sight: it reads HEAD once more, after the gather's LIST,
/// and records v2. The next ordered pass reads v2 again and holds the request
/// while S is still held.
///
/// Rules out: the stale cache read reused as `HOUR`'s first sight (v1: pass
/// 2 reads v2, which differs, and writes `.done` while S is held), and a
/// permit from the stale cache after the fresh read (no hold on the first or
/// second judge of `HOUR`).
#[tokio::test]
async fn a_misordered_judge_takes_a_fresh_first_sight() {
    let now = sealed_now_ns();
    let Seeded {
        rig,
        input_data_keys,
    } = seed().await;
    let h1 = bucket_at(HOUR - 1);
    let h2 = bucket();
    earlier_fold(&rig).await;
    let v1 = head_version(rig.base.as_ref()).await;
    let mut sights = ErasureFirstSights::default();
    let s_started = Notify::new();
    let hold = Hold::new();
    let catalog = rig.catalog(Some(hold.clone()));
    let tenant = tenant_hash();
    let fold_s = async {
        s_started.notified().await;
        catalog
            .fold(&tenant, SIGNAL, Uuid::from_u128(3), now, &[], None)
            .await
    };
    let erasure = async {
        let store: &dyn ObjectStoreBackend = rig.erasure.as_ref();
        let clock = FixedClock::new(now);
        let mut memo = MaintainMemo::with_default_interval();
        let pending = vec![pending_request()];
        let start = rig.mark();
        let mut reach = SnapshotReachability::new();

        // H1: rewrite, gather, judge. The cache reads v1, which names H1's
        // input.
        erasure_rewrite_bucket(store, &clock, &cfg(), &NoLeases, &h1, &pending, &mut memo)
            .await
            .expect("rewrite H1");
        let g1 =
            gather_erasure_completion(&mut sights, store, &clock, &cfg(), &NoLeases, &h1, &pending)
                .await
                .expect("gather H1");
        let c1 = judge_erasure_completion(&mut reach, &mut sights, store, &g1)
            .await
            .expect("judge H1");
        assert_eq!(c1.blocked_by_head, ids(request_id()), "{c1:?}");
        let h1_record = rewrite_record_keys_in(rig.base.as_ref(), &h1).await;
        assert_eq!(h1_record.len(), 1);
        assert_eq!(
            sights.get(&h1_record[0]),
            Some(&FirstSight::Version(v1.clone()))
        );
        assert_eq!(rig.head_gets(&(start..rig.mark())), 1);

        // A fold publishes v2 (a re-fold of H1 at the same watermark), and
        // fold S reads v2, lists H2 and is held.
        let refolded = rig.refold(now - NS_PER_HOUR, 2, &[HOUR - 1]).await;
        assert!(!refolded.no_op, "{refolded:?}");
        assert_eq!(refolded.watermark_hour, Some(HOUR - 1), "{refolded:?}");
        let v2 = head_version(rig.base.as_ref()).await;
        assert_ne!(v2, v1);
        s_started.notify_one();
        hold.reached.notified().await;

        // H2: rewrite, then gather and judge through the same cache.
        erasure_rewrite_bucket(store, &clock, &cfg(), &NoLeases, &h2, &pending, &mut memo)
            .await
            .expect("rewrite H2");
        let g2 =
            gather_erasure_completion(&mut sights, store, &clock, &cfg(), &NoLeases, &h2, &pending)
                .await
                .expect("gather H2");
        let before_judge = rig.mark();
        let c2 = judge_erasure_completion(&mut reach, &mut sights, store, &g2)
            .await
            .expect("judge H2");
        assert_eq!(c2.held_for_newer_head, ids(request_id()), "{c2:?}");
        assert_eq!(c2.held_for_newer_head_hours, BTreeSet::from([HOUR]));
        assert!(c2.blocked_by_head.is_empty(), "{c2:?}");
        let h2_record = rewrite_record_keys_in(rig.base.as_ref(), &h2).await;
        assert_eq!(h2_record.len(), 1);
        assert_eq!(
            sights.get(&h2_record[0]),
            Some(&FirstSight::Version(v2.clone())),
            "H2's first sight is the fresh read"
        );
        let log = rig.log();
        let fresh = positions(&log, Actor::Erasure, "get", &head_key())
            .into_iter()
            .filter(|i| *i >= before_judge)
            .collect::<Vec<_>>();
        assert_eq!(fresh.len(), 1, "one fresh HEAD read in H2's judge");
        let gather_list = positions(&log, Actor::Erasure, "list", &prefix_of(&h2))
            .into_iter()
            .rfind(|i| *i < before_judge)
            .expect("H2's gather LIST");
        assert!(
            gather_list < fresh[0],
            "LIST {gather_list} < GET {}",
            fresh[0]
        );
        assert_eq!(
            rig.head_gets(&(start..rig.mark())),
            2,
            "pass 1: two HEAD GETs"
        );

        // Judging H2 again with the same cache, state and gathered bucket.
        let again_start = rig.mark();
        let again = judge_erasure_completion(&mut reach, &mut sights, store, &g2)
            .await
            .expect("judge H2 again");
        assert_eq!(again.held_for_newer_head, ids(request_id()), "{again:?}");
        assert_eq!(rig.head_gets(&(again_start..rig.mark())), 0);

        // A bucket with no rewrite record costs no catalog request.
        let empty = bucket_at(HOUR + 1);
        let empty_start = rig.mark();
        let g3 = gather_erasure_completion(
            &mut sights,
            store,
            &clock,
            &cfg(),
            &NoLeases,
            &empty,
            &pending,
        )
        .await
        .expect("gather an empty bucket");
        let c3 = judge_erasure_completion(&mut reach, &mut sights, store, &g3)
            .await
            .expect("judge an empty bucket");
        assert_eq!(c3, BucketErasureCompletion::default());
        assert!(g3.heads().is_empty());
        let empty_span = empty_start..rig.mark();
        assert_eq!(rig.requests(&empty_span, "get", "/catalog/"), 0);
        assert_eq!(rig.requests(&empty_span, "list", "/catalog/"), 0);

        // Pass 2, ordered, with S still held.
        let p2 = rig.pass(&mut sights, now, &[h1, h2], &[h1, h2]).await;
        assert_eq!(rig.head_gets(&p2.span), 1, "pass 2: one HEAD GET");
        assert_eq!(head_version(rig.base.as_ref()).await, v2);
        assert!(p2.done.is_empty(), "{p2:?}");
        assert_eq!(p2.held(), ids(request_id()));
        assert!(done_keys(rig.base.as_ref()).await.is_empty());
        hold.release.notify_one();
    };
    let (folded, ()) = tokio::join!(fold_s, erasure);
    let report = folded.expect("fold S publishes");
    assert_eq!(report.watermark_hour, Some(HOUR), "{report:?}");
    assert_eq!(
        head_named_data_keys(rig.base.as_ref(), SHARD, HOUR).await,
        input_data_keys,
        "fold S names H2's inputs"
    );
}

// --- Row 5 -------------------------------------------------------------------

/// Row 5, variant 1: folds A and B read v1, list `HOUR` and are held; the
/// rewrite publishes; pass 1 holds the request. A publishes a HEAD naming
/// both inputs, which pass 2 blocks on. B's HEAD PUT is then refused once and
/// B ends a no-op.
///
/// Rules out: a changed version taken as clear without reading entries
/// (`.done` at pass 2).
#[tokio::test]
async fn two_folders_the_loser_lists_again() {
    loser_is_a_no_op(seed().await).await;
}

/// Row 5, variant 1, over `seeded`. B folds one minute after A.
async fn loser_is_a_no_op(seeded: Seeded) {
    let now = sealed_now_ns();
    let Seeded {
        rig,
        input_data_keys,
    } = seeded;
    earlier_fold(&rig).await;
    let mut sights = ErasureFirstSights::default();
    let (hold_a, hold_b) = (Hold::new(), Hold::new());
    let (cat_a, cat_b) = (
        rig.catalog(Some(hold_a.clone())),
        rig.catalog(Some(hold_b.clone())),
    );
    let a_done = Notify::new();
    let tenant = tenant_hash();
    let fold_a = async {
        let r = cat_a
            .fold(&tenant, SIGNAL, Uuid::from_u128(2), now, &[], None)
            .await;
        a_done.notify_one();
        r
    };
    let fold_b = cat_b.fold(
        &tenant,
        SIGNAL,
        Uuid::from_u128(3),
        now + NS_PER_MINUTE,
        &[],
        None,
    );
    let erasure = async {
        hold_a.reached.notified().await;
        hold_b.reached.notified().await;
        let p1 = rig.pass(&mut sights, now, &[bucket()], &[bucket()]).await;
        assert!(p1.done.is_empty(), "{p1:?}");
        assert_eq!(p1.held(), ids(request_id()));
        hold_a.release.notify_one();
        a_done.notified().await;
        assert_eq!(
            head_named_data_keys(rig.base.as_ref(), SHARD, HOUR).await,
            input_data_keys,
            "A's HEAD names both inputs"
        );
        let p2 = rig.pass(&mut sights, now, &[bucket()], &[bucket()]).await;
        assert!(p2.done.is_empty(), "{p2:?}");
        assert_eq!(p2.blocked_by_head(), ids(request_id()));
        let head_bytes = get_full(rig.base.as_ref(), &head_key()).await;
        let before_b = rig.mark();
        hold_b.release.notify_one();
        (head_bytes, before_b)
    };
    let (a, b, (head_bytes, before_b)) = tokio::join!(fold_a, fold_b, erasure);
    assert!(!a.expect("A publishes").no_op);
    let b = b.expect("B returns Ok");
    assert!(b.no_op, "B is a no-op: {b:?}");
    let log = rig.log();
    let refused: Vec<usize> = positions(&log, Actor::Fold, "put", &head_key())
        .into_iter()
        .filter(|i| log[*i].outcome == "precondition_failed")
        .collect();
    assert_eq!(refused.len(), 1, "exactly one refused HEAD PUT");
    assert!(refused[0] >= before_b);
    assert_eq!(get_full(rig.base.as_ref(), &head_key()).await, head_bytes);
    assert!(done_keys(rig.base.as_ref()).await.is_empty());
}

/// Row 5, variant 2: v1 has watermark `HOUR - 2`; fold A seals only
/// `HOUR - 1`, fold B seals `HOUR`; both read v1 and are held. A's HEAD is a
/// version other than the first sight and names nothing in `HOUR`, so pass 2
/// writes the one `.done`. B's HEAD PUT is refused once; B reads HEAD and
/// lists `HOUR` again, after the rewrite record, and names the rewrite's part.
///
/// Rules out: waiting for a HEAD that covers the hour (no `.done` at pass 2).
#[tokio::test]
async fn two_folders_the_loser_lists_again_after_a_lower_seal() {
    loser_lists_again(seed().await).await;
}

/// Row 5, variant 2, over `seeded`.
async fn loser_lists_again(seeded: Seeded) {
    let now = sealed_now_ns();
    let Seeded {
        rig,
        input_data_keys,
    } = seeded;
    seed_input(rig.base.as_ref(), SHARD, HOUR - 2, 0xA3, 1, false).await;
    let v1_report = rig.fold(now - 2 * NS_PER_HOUR, 1).await;
    assert_eq!(v1_report.watermark_hour, Some(HOUR - 2), "{v1_report:?}");
    let mut sights = ErasureFirstSights::default();
    let (hold_a, hold_b) = (Hold::new(), Hold::new());
    let (cat_a, cat_b) = (
        rig.catalog(Some(hold_a.clone())),
        rig.catalog(Some(hold_b.clone())),
    );
    let a_done = Notify::new();
    let tenant = tenant_hash();
    let fold_a = async {
        let r = cat_a
            .fold(
                &tenant,
                SIGNAL,
                Uuid::from_u128(2),
                now - NS_PER_HOUR,
                &[],
                None,
            )
            .await;
        a_done.notify_one();
        r
    };
    let fold_b = cat_b.fold(&tenant, SIGNAL, Uuid::from_u128(3), now, &[], None);
    let erasure = async {
        hold_a.reached.notified().await;
        hold_b.reached.notified().await;
        let p1 = rig.pass(&mut sights, now, &[bucket()], &[bucket()]).await;
        assert!(p1.done.is_empty(), "{p1:?}");
        assert_eq!(p1.held(), ids(request_id()));
        hold_a.release.notify_one();
        a_done.notified().await;
        let p2 = rig.pass(&mut sights, now, &[bucket()], &[bucket()]).await;
        assert_eq!(p2.done, id_set(&[request_id()]), "pass 2 writes the .done");
        let before_b = rig.mark();
        hold_b.release.notify_one();
        before_b
    };
    let (a, b, before_b) = tokio::join!(fold_a, fold_b, erasure);
    let a = a.expect("A publishes");
    assert_eq!(a.watermark_hour, Some(HOUR - 1), "{a:?}");
    let b = b.expect("B publishes");
    assert_eq!(b.watermark_hour, Some(HOUR), "{b:?}");
    let (record_key, part_keys) = the_rewrite(rig.base.as_ref()).await;
    let log = rig.log();
    let refused: Vec<usize> = positions(&log, Actor::Fold, "put", &head_key())
        .into_iter()
        .filter(|i| log[*i].outcome == "precondition_failed")
        .collect();
    assert_eq!(refused.len(), 1, "exactly one refused HEAD PUT");
    assert!(refused[0] >= before_b);
    let record_put = only_position(&log, Actor::Erasure, "put", &record_key);
    let b_get = positions(&log, Actor::Fold, "get", &head_key())
        .into_iter()
        .find(|i| *i > refused[0])
        .expect("B reads HEAD again");
    let b_list = positions(&log, Actor::Fold, "list", &hour_prefix())
        .into_iter()
        .find(|i| *i > b_get)
        .expect("B lists HOUR again");
    assert!(record_put < b_get && b_get < b_list);
    let named = head_named_data_keys(rig.base.as_ref(), SHARD, HOUR).await;
    assert_eq!(
        named, part_keys,
        "B's HEAD names exactly the rewrite's part"
    );
    assert!(named.is_disjoint(&input_data_keys));
    // Every HEAD PUT after the .done: B's, naming no input.
    let done_put = only_position(&log, Actor::Erasure, "put", &done_key());
    let later: Vec<usize> = positions(&log, Actor::Fold, "put", &head_key())
        .into_iter()
        .filter(|i| *i > done_put && log[*i].outcome == "ok")
        .collect();
    assert_eq!(later.len(), 1, "one HEAD written after the .done");
}

// --- Row 6 -------------------------------------------------------------------

/// Row 6: the first sights are lost with the process. As row 1 through pass
/// 1, then a new [`ErasureFirstSights`] takes its own first sight, holds while
/// the fold is held, and completes after the refold.
///
/// Rules out: a missing first sight read as different (`.done` at the new
/// state's pass 1).
#[tokio::test]
async fn first_sight_is_lost_with_the_process_and_taken_again() {
    let now = sealed_now_ns();
    let Seeded {
        rig,
        input_data_keys,
    } = seed().await;
    earlier_fold(&rig).await;
    let mut old = ErasureFirstSights::default();
    let mut new = ErasureFirstSights::default();
    let hold = Hold::new();
    let catalog = rig.catalog(Some(hold.clone()));
    let tenant = tenant_hash();
    let fold = catalog.fold(&tenant, SIGNAL, Uuid::from_u128(2), now, &[], None);
    let erasure = async {
        hold.reached.notified().await;
        let p1 = rig.pass(&mut old, now, &[bucket()], &[bucket()]).await;
        assert!(p1.done.is_empty(), "{p1:?}");
        assert_eq!(old.len(), 1);
        assert!(new.is_empty());
        for n in 1..=2 {
            let p = rig.pass(&mut new, now, &[bucket()], &[bucket()]).await;
            assert!(p.done.is_empty(), "new state's pass {n}: {p:?}");
            assert_eq!(p.held(), ids(request_id()), "new state's pass {n}");
        }
        hold.release.notify_one();
    };
    let (folded, ()) = tokio::join!(fold, erasure);
    folded.expect("the held fold publishes");
    assert_eq!(
        head_named_data_keys(rig.base.as_ref(), SHARD, HOUR).await,
        input_data_keys
    );
    let p3 = rig.pass(&mut new, now, &[bucket()], &[bucket()]).await;
    assert!(p3.done.is_empty());
    assert_eq!(p3.blocked_by_head(), ids(request_id()));
    rig.fold(now + NS_PER_HOUR, 4).await;
    let p4 = rig.pass(&mut new, now, &[bucket()], &[bucket()]).await;
    assert_eq!(p4.done, id_set(&[request_id()]));
    assert_eq!(done_keys(rig.base.as_ref()).await, vec![done_key()]);
}

/// Row 6, the second half: HEAD already names only the rewrite's part and no
/// fold is in flight, but the old state took its first sight at an earlier
/// HEAD version. A new state takes its own first sight from the current HEAD,
/// writes no `.done` on two passes, and writes the one `.done` after the next
/// HEAD PUT.
///
/// Rules out: a missing first sight read as different, and first sights kept
/// where a new process reads them back (a static: the new state would see the
/// old first sight, and the current HEAD differs from it).
#[tokio::test]
async fn first_sight_is_taken_again_when_head_names_only_the_part() {
    let now = sealed_now_ns();
    let Seeded {
        rig,
        input_data_keys,
    } = seed().await;
    earlier_fold(&rig).await;
    let v_a = head_version(rig.base.as_ref()).await;
    let mut old = ErasureFirstSights::default();
    let p = rig.pass(&mut old, now, &[bucket()], &[bucket()]).await;
    assert!(p.done.is_empty());
    let (record_key, part_keys) = the_rewrite(rig.base.as_ref()).await;
    assert_eq!(old.get(&record_key), Some(&FirstSight::Version(v_a)));
    rig.fold(now, 2).await;
    let named = head_named_data_keys(rig.base.as_ref(), SHARD, HOUR).await;
    assert_eq!(named, part_keys);
    assert!(named.is_disjoint(&input_data_keys));
    let v_b = head_version(rig.base.as_ref()).await;

    let mut new = ErasureFirstSights::default();
    for n in 1..=2 {
        let p = rig.pass(&mut new, now, &[bucket()], &[bucket()]).await;
        assert!(p.done.is_empty(), "new state's pass {n}: {p:?}");
        assert_eq!(p.held(), ids(request_id()), "new state's pass {n}");
    }
    assert_eq!(new.get(&record_key), Some(&FirstSight::Version(v_b)));
    rig.fold(now + NS_PER_HOUR, 3).await;
    let p = rig.pass(&mut new, now, &[bucket()], &[bucket()]).await;
    assert_eq!(p.done, id_set(&[request_id()]));
}

// --- Row 7 -------------------------------------------------------------------

/// Row 7: pass 1 takes v1, which names both inputs; a refold publishes v2
/// naming the part; pass 2 defers on a LIST failure in the gather; pass 3
/// completes on v2 against the first sight pass 1 took.
///
/// Rules out: a first sight replaced on every call, and one dropped on `Err`
/// (either leaves pass 3 without a first sight older than its read).
#[tokio::test]
async fn a_first_sight_is_never_refreshed() {
    let now = sealed_now_ns();
    let Seeded {
        rig,
        input_data_keys,
    } = seed().await;
    earlier_fold(&rig).await;
    rig.fold(now, 2).await;
    assert_eq!(
        head_named_data_keys(rig.base.as_ref(), SHARD, HOUR).await,
        input_data_keys
    );
    let v1 = head_version(rig.base.as_ref()).await;
    let mut sights = ErasureFirstSights::default();
    let p1 = rig.pass(&mut sights, now, &[bucket()], &[bucket()]).await;
    assert_eq!(p1.blocked_by_head(), ids(request_id()));
    assert!(p1.done.is_empty());
    let (record_key, part_keys) = the_rewrite(rig.base.as_ref()).await;
    assert_eq!(
        sights.get(&record_key),
        Some(&FirstSight::Version(v1.clone()))
    );

    rig.fold(now + NS_PER_HOUR, 3).await;
    assert_eq!(
        head_named_data_keys(rig.base.as_ref(), SHARD, HOUR).await,
        part_keys
    );
    assert_ne!(head_version(rig.base.as_ref()).await, v1);

    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::List, ScriptedFault::Timeout)
            .with_key_contains(hour_prefix())
            .with_occurrence(Occurrence::Nth(1)),
    );
    let faulted = FaultStore::new(rig.erasure.clone(), plan);
    let p2 = rig
        .pass_with(&faulted, &mut sights, now, &[bucket()], &[bucket()])
        .await;
    assert_eq!(faulted.fault_count(Op::List, FaultKind::Timeout), 1);
    assert!(p2.deferred);
    assert!(p2.judged.is_empty());
    assert!(p2.done.is_empty());
    assert_eq!(sights.get(&record_key), Some(&FirstSight::Version(v1)));

    let p3 = rig.pass(&mut sights, now, &[bucket()], &[bucket()]).await;
    assert_eq!(p3.done, id_set(&[request_id()]));
}

// --- Row 8 -------------------------------------------------------------------

const R1: u128 = 0x81;
const R2: u128 = 0x82;
const R3: u128 = 0x83;

/// A request over the event times of `hour` only.
fn request_over(id: u128, hour: u32) -> PendingErasureRequest {
    let start = i64::from(hour) * NS_PER_HOUR;
    request_with(Uuid::from_u128(id), Some((start, start + NS_PER_HOUR)))
}

/// Row 8's state: victim inputs in H1 = `HOUR` and H2 = `HOUR + 1`, a keep
/// input in `HOUR - 1`, HEAD v1 at watermark `HOUR - 1`, and R1 over H1 and
/// R3 over H2 acknowledged.
async fn seed_two_requests() -> Rig {
    let rig = Rig::new();
    let store = rig.base.as_ref();
    seed_input(store, SHARD, HOUR - 1, 0xC0, 1, false).await;
    seed_input(store, SHARD, HOUR, 0xC1, 1, true).await;
    seed_input(store, SHARD, HOUR + 1, 0xC2, 1, true).await;
    put_dreq(store, &request_over(R1, HOUR)).await;
    put_dreq(store, &request_over(R3, HOUR + 1)).await;
    let report = rig.fold(sealed_now_ns() - NS_PER_HOUR, 1).await;
    assert_eq!(report.watermark_hour, Some(HOUR - 1), "{report:?}");
    rig
}

/// Row 8: R1's rewrite of H1 and R3's of H2 get first sight v1. A fold
/// publishes v2; R2 over H1 is acknowledged and pass 2 rewrites H1 again. The
/// new record heads H1's chain with no first sight, so R1 and R2 wait, while
/// R3 completes on v2 against its own first sight. The refold of H1 publishes
/// v3, and pass 3 completes R1 and R2.
///
/// Rules out: one version per tenant and signal reset by any new record (R3
/// would not complete at pass 2).
#[tokio::test]
async fn a_second_rewrite_restarts_its_own_chain_only() {
    let now = sealed_now_ns();
    let (h1, h2) = (bucket_at(HOUR), bucket_at(HOUR + 1));
    let rig = seed_two_requests().await;
    let v1 = head_version(rig.base.as_ref()).await;
    let mut sights = ErasureFirstSights::default();
    let p1 = rig.pass(&mut sights, now, &[h1, h2], &[h1, h2]).await;
    assert!(p1.done.is_empty(), "{p1:?}");
    assert_eq!(
        p1.held(),
        HashSet::from([
            Uuid::from_u128(R1).to_string(),
            Uuid::from_u128(R3).to_string()
        ])
    );
    let first_h1 = rewrite_record_keys_in(rig.base.as_ref(), &h1).await;
    let first_h2 = rewrite_record_keys_in(rig.base.as_ref(), &h2).await;
    assert_eq!((first_h1.len(), first_h2.len()), (1, 1));
    assert_eq!(
        sights.get(&first_h1[0]),
        Some(&FirstSight::Version(v1.clone()))
    );
    assert_eq!(
        sights.get(&first_h2[0]),
        Some(&FirstSight::Version(v1.clone()))
    );

    let report = rig.fold(now, 2).await;
    assert_eq!(report.watermark_hour, Some(HOUR), "{report:?}");
    put_dreq(rig.base.as_ref(), &request_over(R2, HOUR)).await;
    let p2 = rig.pass(&mut sights, now, &[h1, h2], &[h1, h2]).await;
    let h1_records = rewrite_record_keys_in(rig.base.as_ref(), &h1).await;
    assert_eq!(h1_records.len(), 2, "pass 2 rewrote H1 again");
    let second = h1_records
        .iter()
        .find(|k| **k != first_h1[0])
        .expect("the new record")
        .clone();
    assert_eq!(p2.done, id_set(&[Uuid::from_u128(R3)]), "only R3 completes");
    assert_eq!(
        sights.get(&first_h1[0]),
        None,
        "the old head's entry is dropped"
    );
    assert_eq!(
        sights.get(&second),
        Some(&FirstSight::Version(head_version(rig.base.as_ref()).await))
    );

    let report = rig.fold(now + NS_PER_HOUR, 3).await;
    assert_eq!(report.watermark_hour, Some(HOUR + 1), "{report:?}");
    let p3 = rig.pass(&mut sights, now, &[h1, h2], &[h1, h2]).await;
    assert_eq!(p3.done, id_set(&[Uuid::from_u128(R1), Uuid::from_u128(R2)]));
}

/// Row 8, variant: H1 stays above the watermark through pass 2, and a fold
/// that listed H1 between the two rewrites is held. The new record has no
/// first sight, so R1 waits with R2 even though its own first rewrite had
/// one; R3 completes. The released fold then names the first rewrite's
/// parts, which the second rewrite superseded.
///
/// Rules out: an entry keyed by request id, or by chain, kept when a new
/// record heads the chain (R1 would complete at pass 2).
#[tokio::test]
async fn a_second_rewrite_restarts_its_own_chain_only_above_the_watermark() {
    let now = sealed_now_ns();
    let (h1, h2) = (bucket_at(HOUR), bucket_at(HOUR + 1));
    let rig = seed_two_requests().await;
    let v1 = head_version(rig.base.as_ref()).await;
    let mut sights = ErasureFirstSights::default();
    let p1 = rig.pass(&mut sights, now, &[h1, h2], &[h1, h2]).await;
    assert!(p1.done.is_empty(), "{p1:?}");
    let first_h1 = rewrite_record_keys_in(rig.base.as_ref(), &h1).await;
    assert_eq!(first_h1.len(), 1);
    let first_parts = rewrite_part_keys(rig.base.as_ref(), &first_h1[0]).await;

    // v2: a compaction of HOUR - 1 and a re-fold of that hour at the same
    // watermark, so H1 stays above it.
    seed_input(rig.base.as_ref(), SHARD, HOUR - 1, 0xC3, 1, false).await;
    let compacted = ravel_maintain::compact_bucket(
        rig.base.as_ref(),
        &FixedClock::new(now),
        &cfg(),
        &bucket_at(HOUR - 1),
    )
    .await
    .expect("compact HOUR - 1");
    assert!(
        matches!(
            compacted,
            ravel_maintain::CompactionOutcome::Compacted { .. }
        ),
        "{compacted:?}"
    );
    let report = rig.refold(now - NS_PER_HOUR, 2, &[HOUR - 1]).await;
    assert!(!report.no_op, "{report:?}");
    assert_eq!(report.watermark_hour, Some(HOUR - 1), "{report:?}");
    let v2 = head_version(rig.base.as_ref()).await;
    assert_ne!(v2, v1);

    let hold = Hold::new();
    let catalog = rig.catalog(Some(hold.clone()));
    let tenant = tenant_hash();
    let fold = catalog.fold(&tenant, SIGNAL, Uuid::from_u128(3), now, &[], None);
    let erasure = async {
        hold.reached.notified().await;
        put_dreq(rig.base.as_ref(), &request_over(R2, HOUR)).await;
        let p2 = rig.pass(&mut sights, now, &[h1, h2], &[h1, h2]).await;
        hold.release.notify_one();
        p2
    };
    let (folded, p2) = tokio::join!(fold, erasure);
    assert!(
        !p2.done.contains(&Uuid::from_u128(R1).to_string()),
        "no .done for R1 at pass 2: {p2:?}"
    );
    assert_eq!(p2.done, id_set(&[Uuid::from_u128(R3)]));
    assert_eq!(
        p2.held(),
        HashSet::from([
            Uuid::from_u128(R1).to_string(),
            Uuid::from_u128(R2).to_string()
        ])
    );
    let report = folded.expect("the held fold publishes");
    assert_eq!(report.watermark_hour, Some(HOUR), "{report:?}");
    assert_eq!(
        head_named_data_keys(rig.base.as_ref(), SHARD, HOUR).await,
        first_parts,
        "the held fold names the first rewrite's parts"
    );
}

// --- Row 9 -------------------------------------------------------------------

/// Overwrite HEAD with bytes that do not decode.
async fn corrupt_head(store: &dyn ObjectStoreBackend) {
    store
        .put(
            &head_key(),
            Bytes::from_static(b"not a snapshot head"),
            PutOptions::default(),
        )
        .await
        .expect("put corrupt HEAD");
}

/// Row 9: HEAD is corrupt; a rebuilding fold lists every hour before the
/// rewrite and is held. Pass 1 blocks on the unreadable HEAD and takes no
/// first sight. The released rebuild names both inputs; pass 2 takes its
/// first sight from that HEAD and blocks on its entries; the refold
/// publishes; pass 3 completes.
///
/// Rules out: an unreadable HEAD read as absent or recorded as a first sight
/// (the state is not empty after pass 1).
#[tokio::test]
async fn an_unreadable_head_gives_no_first_sight() {
    let now = sealed_now_ns();
    let Seeded {
        rig,
        input_data_keys,
    } = seed().await;
    corrupt_head(rig.base.as_ref()).await;
    let mut sights = ErasureFirstSights::default();
    let hold = Hold::new();
    let catalog = rig.catalog(Some(hold.clone()));
    let tenant = tenant_hash();
    let fold = catalog.fold(&tenant, SIGNAL, Uuid::from_u128(2), now, &[], None);
    let erasure = async {
        hold.reached.notified().await;
        let p1 = rig.pass(&mut sights, now, &[bucket()], &[bucket()]).await;
        hold.release.notify_one();
        p1
    };
    let (folded, p1) = tokio::join!(fold, erasure);
    assert_eq!(p1.blocked_by_head(), ids(request_id()));
    assert!(p1.refold_hours().is_empty());
    assert!(p1.held().is_empty());
    assert!(p1.done.is_empty());
    assert!(sights.is_empty(), "an unreadable HEAD is no first sight");
    let report = folded.expect("the rebuild publishes");
    assert!(report.rebuilt, "{report:?}");
    assert_eq!(
        head_named_data_keys(rig.base.as_ref(), SHARD, HOUR).await,
        input_data_keys
    );
    let v2 = head_version(rig.base.as_ref()).await;

    let p2 = rig.pass(&mut sights, now, &[bucket()], &[bucket()]).await;
    assert_eq!(p2.blocked_by_head(), ids(request_id()));
    assert_eq!(p2.refold_hours(), BTreeSet::from([HOUR]));
    assert!(p2.done.is_empty());
    let (record_key, _) = the_rewrite(rig.base.as_ref()).await;
    assert_eq!(sights.get(&record_key), Some(&FirstSight::Version(v2)));

    rig.fold(now + NS_PER_HOUR, 3).await;
    let p3 = rig.pass(&mut sights, now, &[bucket()], &[bucket()]).await;
    assert_eq!(p3.done, id_set(&[request_id()]));
}

/// Row 9, the rebuild lists after the rewrite: pass 1 reads the corrupt HEAD
/// and takes no first sight; the rebuild names only the rewrite's part; the
/// pass that first reads that HEAD takes its first sight and writes no
/// `.done`; the pass after the next HEAD PUT writes it.
///
/// Rules out: a readable HEAD after an unreadable one counted as newer, and
/// an unreadable HEAD read as absent (either writes `.done` on the pass that
/// first reads the rebuilt HEAD).
#[tokio::test]
async fn an_unreadable_head_gives_no_first_sight_when_the_rebuild_follows_the_rewrite() {
    let now = sealed_now_ns();
    let Seeded {
        rig,
        input_data_keys,
    } = seed().await;
    corrupt_head(rig.base.as_ref()).await;
    let mut sights = ErasureFirstSights::default();
    let p1 = rig.pass(&mut sights, now, &[bucket()], &[bucket()]).await;
    assert_eq!(p1.blocked_by_head(), ids(request_id()));
    assert!(p1.done.is_empty());
    let report = rig.fold(now, 2).await;
    assert!(report.rebuilt, "{report:?}");
    let (record_key, part_keys) = the_rewrite(rig.base.as_ref()).await;
    let named = head_named_data_keys(rig.base.as_ref(), SHARD, HOUR).await;
    assert_eq!(named, part_keys);
    assert!(named.is_disjoint(&input_data_keys));
    let p2 = rig.pass(&mut sights, now, &[bucket()], &[bucket()]).await;
    assert!(p2.done.is_empty(), "{p2:?}");
    assert_eq!(p2.held(), ids(request_id()));
    assert_eq!(
        sights.get(&record_key),
        Some(&FirstSight::Version(head_version(rig.base.as_ref()).await))
    );
    rig.fold(now + NS_PER_HOUR, 3).await;
    let p3 = rig.pass(&mut sights, now, &[bucket()], &[bucket()]).await;
    assert_eq!(p3.done, id_set(&[request_id()]));
}

// --- Row 2 -------------------------------------------------------------------

const NS_PER_MINUTE: i64 = 60_000_000_000;

/// A victim input in `(SHARD, HOUR)` stamped `created_unix_ns`. Returns its
/// commit key.
async fn seed_victim_stamped(
    store: &dyn ObjectStoreBackend,
    writer: u128,
    created_unix_ns: i64,
) -> String {
    let ns = i64::from(HOUR) * NS_PER_HOUR;
    let mut spec = InputSpec::new_at(
        HOUR,
        Uuid::from_u128(writer),
        1,
        1,
        vec![
            raw_series("keep", &[("k", "a")], &[(ns + 1_000, 1.0)]),
            raw_series("victim", &[("k", "b")], &[(ns + 2_001, 5.0)]),
        ],
    );
    spec.created_unix_ns = created_unix_ns;
    seed_input_on(store, SHARD, &spec).await
}

/// Row 2: HEAD v0 is sealed through `HOUR` by `fold_with_seal_through` and
/// holds no entry for `SHARD` there. An on-time commit lands in
/// `(SHARD, HOUR)`; a fold's held-open pass lists it and is held. Once the
/// erasure may plan the bucket, the rewrite supersedes the commit. HEAD's
/// watermark is at or above `HOUR` and it names nothing in the bucket, yet
/// passes 1 and 2 write no `.done`: the released fold names the commit's
/// object. Then as row 1: blocked by HEAD, a fold one hour later, the one
/// `.done`, and a HEAD naming neither.
///
/// Rules out: waiting only for a HEAD that covers the hour, and a rule applied
/// only above the watermark or to an absent HEAD (either writes `.done` at
/// pass 1).
#[tokio::test]
async fn a_head_that_covers_the_hour_is_not_newer_than_the_rewrite() {
    covered_hour_waits(Rig::new()).await;
}

/// Row 2 over `rig`.
async fn covered_hour_waits(rig: Rig) {
    let now = sealed_now_ns();
    let store = rig.base.as_ref();
    seed_input(store, OTHER_SHARD, HOUR, 0xD0, 1, false).await;
    put_dreq(store, &pending_request()).await;
    let in_hour = i64::from(HOUR) * NS_PER_HOUR;
    let sealed = rig
        .catalog(None)
        .fold_with_seal_through(
            &tenant_hash(),
            SIGNAL,
            Uuid::from_u128(1),
            in_hour + 30 * NS_PER_MINUTE,
            &[],
            None,
            &ravel_catalog::RefoldRequest::new(),
            Some(HOUR),
        )
        .await
        .expect("seal-through fold");
    assert_eq!(sealed.watermark_hour, Some(HOUR), "{sealed:?}");
    assert!(head_named_data_keys(store, SHARD, HOUR).await.is_empty());
    let v0 = head_version(store).await;

    let commit = seed_victim_stamped(store, 0xD1, in_hour + 40 * NS_PER_MINUTE).await;
    let commit_data = data_keys_of(store, &[commit]).await;

    let mut sights = ErasureFirstSights::default();
    let hold = Hold::new();
    let catalog = rig.catalog(Some(hold.clone()));
    let tenant = tenant_hash();
    let fold = catalog.fold(
        &tenant,
        SIGNAL,
        Uuid::from_u128(2),
        in_hour + 50 * NS_PER_MINUTE,
        &[],
        None,
    );
    let erasure = async {
        hold.reached.notified().await;
        let p1 = rig.pass(&mut sights, now, &[bucket()], &[bucket()]).await;
        let p2 = rig.pass(&mut sights, now, &[bucket()], &[bucket()]).await;
        let head = read_head(rig.base.as_ref()).await;
        assert!(head.watermark_hour >= HOUR);
        assert_eq!(head_version(rig.base.as_ref()).await, v0);
        assert!(
            head_named_data_keys(rig.base.as_ref(), SHARD, HOUR)
                .await
                .is_empty()
        );
        hold.release.notify_one();
        (p1, p2)
    };
    let (folded, (p1, p2)) = tokio::join!(fold, erasure);
    for (n, pass) in [(1, &p1), (2, &p2)] {
        assert!(pass.done.is_empty(), "pass {n} writes no .done: {pass:?}");
        assert_eq!(pass.held(), ids(request_id()), "pass {n}");
        assert_eq!(pass.held_hours(), BTreeSet::from([HOUR]), "pass {n}");
    }
    let (record_key, part_keys) = the_rewrite(rig.base.as_ref()).await;
    assert_eq!(sights.get(&record_key), Some(&FirstSight::Version(v0)));
    let log = rig.log();
    let fold_list = only_position(&log, Actor::Fold, "list", &hour_prefix());
    let record_put = only_position(&log, Actor::Erasure, "put", &record_key);
    assert!(
        fold_list < record_put,
        "the held fold listed the commit before the rewrite"
    );
    let report = folded.expect("the held fold publishes");
    assert_eq!(report.watermark_hour, Some(HOUR), "{report:?}");
    assert_eq!(
        head_named_data_keys(rig.base.as_ref(), SHARD, HOUR).await,
        commit_data,
        "HEAD names exactly the commit's object"
    );

    let p3 = rig.pass(&mut sights, now, &[bucket()], &[bucket()]).await;
    assert_eq!(p3.blocked_by_head(), ids(request_id()));
    assert_eq!(p3.refold_hours(), BTreeSet::from([HOUR]));
    assert!(p3.done.is_empty());
    let before_fold = rig.mark();
    let next = rig.fold(now + NS_PER_HOUR, 4).await;
    assert_eq!(next.watermark_hour, Some(HOUR + 1), "{next:?}");
    let fold_span = before_fold..rig.mark();
    assert_eq!(
        head_named_data_keys(rig.base.as_ref(), SHARD, HOUR).await,
        part_keys
    );
    let p4 = rig.pass(&mut sights, now, &[bucket()], &[bucket()]).await;
    assert_eq!(p4.done, id_set(&[request_id()]));
    let log = rig.log();
    let fold_put = fold_head_put_in(&log, &fold_span);
    let done_put = only_position(&log, Actor::Erasure, "put", &done_key());
    assert!(fold_put < done_put);
    rig.fold(now + 2 * NS_PER_HOUR, 5).await;
    assert!(
        head_named_data_keys(rig.base.as_ref(), SHARD, HOUR)
            .await
            .is_disjoint(&commit_data)
    );
}

// --- Row 3 -------------------------------------------------------------------

/// Row 3, offsets from `C`, the late-commit cutoff of `(SHARD, HOUR)` under the
/// default maintain config. Pass 0 at C - 3 min rewrites `HOUR - 1` and reads
/// HEAD v0. Fold G, whose clock runs 20 minutes ahead, folds at C + 18 min:
/// its v1 covers `HOUR`, holds nothing for `SHARD` there, and carries
/// `created_unix_ns` C + 18 min. A commit stamped C - 1 min lands in
/// `(SHARD, HOUR)`. Fold S at C + 2 min reads v1, lists `HOUR` and is held.
/// The rewrite at C + 3 min supersedes the commit; passes 1 and 2 write no
/// `.done`, and the released S names the commit's object.
///
/// Rules out: accepting a HEAD whose `created_unix_ns` exceeds the rewrite
/// record's plus the skew allowance (C + 18 min against C + 3 + 5 min), and
/// one first-sight version per tenant and signal taken before the record was
/// listed (v0, from pass 0). Either writes `.done` at pass 1.
#[tokio::test]
async fn a_later_created_time_from_another_clock_is_not_newer() {
    let cutoff = bucket().late_commit_cutoff_ns(&CompactorConfig::default());
    let at = |minutes: i64| cutoff + minutes * NS_PER_MINUTE;
    let rig = Rig::new();
    let store = rig.base.as_ref();
    let h0 = bucket_at(HOUR - 1);
    seed_input(store, SHARD, HOUR - 1, 0xE0, 1, true).await;
    seed_input(store, OTHER_SHARD, HOUR, 0xE1, 1, false).await;
    put_dreq(store, &pending_request()).await;
    earlier_fold(&rig).await;
    let v0 = head_version(store).await;

    let mut sights = ErasureFirstSights::default();
    let p0 = rig
        .pass(&mut sights, at(-3), &[h0, bucket()], &[h0, bucket()])
        .await;
    assert!(p0.done.is_empty(), "{p0:?}");
    assert_eq!(rig.head_gets(&p0.span), 1, "pass 0 reads HEAD");
    let h0_record = rewrite_record_keys_in(store, &h0).await;
    assert_eq!(h0_record.len(), 1);
    assert_eq!(
        sights.get(&h0_record[0]),
        Some(&FirstSight::Version(v0.clone()))
    );

    let g = rig.fold(at(18), 2).await;
    assert_eq!(g.watermark_hour, Some(HOUR), "{g:?}");
    let v1 = head_version(store).await;
    assert_eq!(read_head(store).await.created_unix_ns, at(18));
    assert!(head_named_data_keys(store, SHARD, HOUR).await.is_empty());

    let commit = seed_victim_stamped(store, 0xE2, at(-1)).await;
    let commit_data = data_keys_of(store, &[commit]).await;

    let hold = Hold::new();
    let catalog = rig.catalog(Some(hold.clone()));
    let tenant = tenant_hash();
    let fold_s = catalog.fold(&tenant, SIGNAL, Uuid::from_u128(3), at(2), &[], None);
    let erasure = async {
        hold.reached.notified().await;
        let p1 = rig
            .pass(&mut sights, at(3), &[h0, bucket()], &[h0, bucket()])
            .await;
        let p2 = rig
            .pass(&mut sights, at(3), &[h0, bucket()], &[h0, bucket()])
            .await;
        hold.release.notify_one();
        (p1, p2)
    };
    let (folded, (p1, p2)) = tokio::join!(fold_s, erasure);
    for (n, pass) in [(1, &p1), (2, &p2)] {
        assert!(pass.done.is_empty(), "pass {n} writes no .done: {pass:?}");
        assert_eq!(pass.held(), ids(request_id()), "pass {n}");
    }
    let (record_key, _) = the_rewrite(store).await;
    let record =
        erasure::decode_rewrite(&get_full(store, &record_key).await).expect("rewrite record");
    assert_eq!(record.created_unix_ns, at(3));
    assert_eq!(sights.get(&record_key), Some(&FirstSight::Version(v1)));
    let report = folded.expect("fold S publishes");
    assert_eq!(report.watermark_hour, Some(HOUR), "{report:?}");
    assert_eq!(
        head_named_data_keys(store, SHARD, HOUR).await,
        commit_data,
        "HEAD names exactly the commit's object"
    );
}

// --- Row 10 ------------------------------------------------------------------

/// The content version of HEAD bytes, as an S3 or RustFS ETag derives it.
fn content_version(data: &[u8]) -> Version {
    Version(format!("cv-{}", blake3::hash(data).to_hex()))
}

/// A store over a `MemoryStore` whose HEAD version is derived from the HEAD's
/// bytes, as the S3 and RustFS backends derive it from the content ETag. A
/// CAS on HEAD succeeds only while the stored bytes have the conditioned
/// content version. Every HEAD PUT attempt is recorded with the content
/// version of its bytes and whether it was applied.
struct ContentVersioned {
    inner: Arc<MemoryStore>,
    head_key: String,
    attempts: Mutex<Vec<(Version, bool)>>,
}

impl ContentVersioned {
    fn new(inner: Arc<MemoryStore>) -> Self {
        ContentVersioned {
            inner,
            head_key: head_key(),
            attempts: Mutex::new(Vec::new()),
        }
    }

    async fn put_head(&self, data: Bytes, opts: PutOptions) -> Result<PutOutcome, StoreError> {
        let version = content_version(&data);
        let mode = match opts.mode {
            PutMode::CasVersion(expected) => {
                match self.inner.get(&self.head_key, GetRange::Full).await {
                    Ok(current) if content_version(&current.data) == expected => {
                        PutMode::CasVersion(current.version)
                    }
                    Ok(_) | Err(StoreError::NotFound) => {
                        self.attempts.lock().unwrap().push((version, false));
                        return Err(StoreError::PreconditionFailed);
                    }
                    Err(err) => return Err(err),
                }
            }
            other => other,
        };
        let result = self
            .inner
            .put(&self.head_key, data, PutOptions { mode, ..opts })
            .await;
        self.attempts
            .lock()
            .unwrap()
            .push((version.clone(), result.is_ok()));
        result.map(|outcome| PutOutcome {
            etag: outcome.etag,
            version,
        })
    }

    /// Every HEAD PUT attempt is distinct by content version: the number of
    /// distinct versions equals the number of attempts. Returns the attempts
    /// applied.
    fn assert_distinct_versions(&self) -> usize {
        let attempts = self.attempts.lock().unwrap().clone();
        let distinct: HashSet<&str> = attempts.iter().map(|(v, _)| v.0.as_str()).collect();
        assert_eq!(
            distinct.len(),
            attempts.len(),
            "distinct HEAD versions equal HEAD PUT attempts: {attempts:?}"
        );
        attempts.iter().filter(|(_, ok)| *ok).count()
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for ContentVersioned {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        if key == self.head_key {
            return self.put_head(data, opts).await;
        }
        self.inner.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        let mut got = self.inner.get(key, range).await?;
        if key == self.head_key {
            got.version = content_version(&got.data);
        }
        Ok(got)
    }

    async fn get_pinned(
        &self,
        key: &str,
        range: GetRange,
        pin: &Pin,
    ) -> Result<PinnedRead, StoreError> {
        self.inner.get_pinned(key, range, pin).await
    }

    async fn get_with_pin(&self, key: &str, range: GetRange) -> Result<PinnedRead, StoreError> {
        self.inner.get_with_pin(key, range).await
    }

    async fn pin_of(&self, key: &str) -> Result<(ObjectMeta, Pin), StoreError> {
        self.inner.pin_of(key).await
    }

    async fn put_multipart<'a>(
        &'a self,
        key: &str,
    ) -> Result<Box<dyn MultipartUpload + 'a>, StoreError> {
        self.inner.put_multipart(key).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        let mut meta = self.inner.head(key).await?;
        if key == self.head_key {
            let got = self.inner.get(key, GetRange::Full).await?;
            meta.version = content_version(&got.data);
        }
        Ok(meta)
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.inner.list(prefix, page).await
    }

    async fn list_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        page: Option<PageToken>,
    ) -> Result<ListPage, StoreError> {
        self.inner.list_after(prefix, start_after, page).await
    }

    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.inner.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }

    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }

    fn observed_store_time_ns(&self) -> Option<i64> {
        self.inner.observed_store_time_ns()
    }
}

/// A rig whose folds and erasure steps read and write through a
/// [`ContentVersioned`] store.
fn content_rig() -> (Rig, Arc<ContentVersioned>) {
    let mem = Arc::new(MemoryStore::new());
    let content = Arc::new(ContentVersioned::new(mem.clone()));
    (Rig::over(content.clone()), content)
}

/// Row 10: rows 1, 2 and 5 again over a store that derives HEAD's version
/// from its bytes, each fold with its own `now_ns` and folder id. Every HEAD
/// PUT attempt has a version no other attempt has, so a HEAD version the
/// first sight recorded does not come back.
///
/// Rules out: a HEAD encoding without `created_unix_ns` or `folder_id`, and a
/// fixture giving two folds one `now_ns` and folder id (either gives row 5's
/// two folds the same bytes, and so the same version).
#[tokio::test]
async fn head_versions_do_not_repeat_on_a_content_versioned_store() {
    let (rig, content) = content_rig();
    done_waits_for_a_newer_head(seed_over(rig).await, HeadAtStart::Present).await;
    assert_eq!(content.assert_distinct_versions(), 4, "row 1, HEAD present");

    let (rig, content) = content_rig();
    done_waits_for_a_newer_head(seed_over(rig).await, HeadAtStart::Absent).await;
    assert_eq!(content.assert_distinct_versions(), 3, "row 1, HEAD absent");

    let (rig, content) = content_rig();
    covered_hour_waits(rig).await;
    assert_eq!(content.assert_distinct_versions(), 4, "row 2");

    let (rig, content) = content_rig();
    loser_is_a_no_op(seed_over(rig).await).await;
    assert_eq!(content.assert_distinct_versions(), 2, "row 5, variant 1");

    let (rig, content) = content_rig();
    loser_lists_again(seed_over(rig).await).await;
    assert_eq!(content.assert_distinct_versions(), 3, "row 5, variant 2");
}

// --- Rows 12 to 14 -----------------------------------------------------------

const Q1: u128 = 0x91;
const Q2: u128 = 0x92;

fn q(id: u128) -> HashSet<String> {
    ids(Uuid::from_u128(id))
}

/// Rows 12 to 14's seed: as [`seed`], with Q1 over `HOUR - 1` and Q2 over
/// `HOUR` in place of the windowless request.
async fn seed_hour_requests() -> Seeded {
    let rig = Rig::new();
    let store = rig.base.as_ref();
    seed_metrics_input(store, SHARD, HOUR - 1, 0xA0, 1).await;
    let first = seed_metrics_input(store, SHARD, HOUR, 0xA1, 1).await;
    let second = seed_metrics_input(store, SHARD, HOUR, 0xA2, 2).await;
    let input_data_keys = data_keys_of(store, &[first, second]).await;
    assert_eq!(input_data_keys.len(), 2);
    put_dreq(store, &request_over(Q1, HOUR - 1)).await;
    put_dreq(store, &request_over(Q2, HOUR)).await;
    Seeded {
        rig,
        input_data_keys,
    }
}

/// What prefix P leaves for a row.
struct PrefixP {
    pending: Vec<PendingErasureRequest>,
    v1: Version,
    v2: Version,
    h1_record: String,
    h2_record: String,
}

/// Prefix P, on row 4's interleaving: HEAD v1 at watermark `HOUR - 1`; state
/// `x` rewrites and gathers H1 = `HOUR - 1` (then gathers `also_gather`, if
/// any) and judges H1 through cache `c`, which loads v1 with 1 HEAD GET and
/// blocks Q1 by HEAD; the refold of H1 publishes v2; fold S, started by
/// `s_started`, reads v2, lists `HOUR` and is held on `hold`; H2 = `HOUR` is
/// rewritten.
async fn prefix_p(
    rig: &Rig,
    x: &mut ErasureFirstSights,
    c: &mut SnapshotReachability,
    also_gather: Option<Bucket>,
    s_started: &Notify,
    hold: &Hold,
) -> PrefixP {
    let now = sealed_now_ns();
    let (h1, h2) = (bucket_at(HOUR - 1), bucket());
    earlier_fold(rig).await;
    let v1 = head_version(rig.base.as_ref()).await;
    let store: &dyn ObjectStoreBackend = rig.erasure.as_ref();
    let clock = FixedClock::new(now);
    let mut memo = MaintainMemo::with_default_interval();
    let pending = ravel_maintain::pending_erasure_requests(store, &tenant_hash(), SIGNAL)
        .await
        .expect("list pending requests");
    assert_eq!(pending.len(), 2);

    let start = rig.mark();
    erasure_rewrite_bucket(store, &clock, &cfg(), &NoLeases, &h1, &pending, &mut memo)
        .await
        .expect("rewrite H1");
    let g1 = gather_erasure_completion(x, store, &clock, &cfg(), &NoLeases, &h1, &pending)
        .await
        .expect("gather H1");
    if let Some(b) = also_gather {
        let g = gather_erasure_completion(x, store, &clock, &cfg(), &NoLeases, &b, &pending)
            .await
            .expect("gather the extra bucket");
        assert!(g.heads().is_empty());
    }
    let c1 = judge_erasure_completion(c, x, store, &g1)
        .await
        .expect("judge H1");
    assert_eq!(c1.blocked_by_head, q(Q1), "{c1:?}");
    assert!(c1.held_for_newer_head.is_empty(), "{c1:?}");
    assert_eq!(rig.head_gets(&(start..rig.mark())), 1);
    let h1_records = rewrite_record_keys_in(rig.base.as_ref(), &h1).await;
    assert_eq!(h1_records.len(), 1);
    assert_eq!(
        x.get(&h1_records[0]),
        Some(&FirstSight::Version(v1.clone()))
    );

    let refolded = rig.refold(now - NS_PER_HOUR, 2, &[HOUR - 1]).await;
    assert!(!refolded.no_op, "{refolded:?}");
    assert_eq!(refolded.watermark_hour, Some(HOUR - 1), "{refolded:?}");
    let v2 = head_version(rig.base.as_ref()).await;
    assert_ne!(v2, v1);
    s_started.notify_one();
    hold.reached.notified().await;

    erasure_rewrite_bucket(store, &clock, &cfg(), &NoLeases, &h2, &pending, &mut memo)
        .await
        .expect("rewrite H2");
    let h2_records = rewrite_record_keys_in(rig.base.as_ref(), &h2).await;
    assert_eq!(h2_records.len(), 1);
    PrefixP {
        pending,
        v1,
        v2,
        h1_record: h1_records[0].clone(),
        h2_record: h2_records[0].clone(),
    }
}

/// Fold S, released, publishes a HEAD naming exactly H2's two inputs: the
/// HEAD a `.done` for Q2 written while S was held would have run ahead of.
async fn fold_s_names_h2_inputs(
    rig: &Rig,
    folded: Result<ravel_catalog::FoldReport, ravel_catalog::CatalogError>,
    input_data_keys: &BTreeSet<String>,
) {
    let report = folded.expect("fold S publishes");
    assert_eq!(report.watermark_hour, Some(HOUR), "{report:?}");
    assert_eq!(
        &head_named_data_keys(rig.base.as_ref(), SHARD, HOUR).await,
        input_data_keys,
        "fold S names H2's inputs"
    );
}

/// Row 12, the reviewer's false clear: state A gathers H1 and the empty
/// bucket `HOUR + 1`, then loads cache C (v1) judging H1. State B gathers H2
/// and judges it through a fresh cache D: its first sight of H2's record is
/// v2. A pass with B through C reads C's v1, which A stamped above B's first
/// sight of H2, and still holds Q2 while S is held.
///
/// Rules out: a bare stamp with no owner, and an owner ignored at the permit
/// (C's stamp is above B's first sight of H2 and v1 differs from v2: Q2's
/// `.done` while S is held).
#[tokio::test]
async fn two_states_never_share_a_cache_read() {
    let now = sealed_now_ns();
    let Seeded {
        rig,
        input_data_keys,
    } = seed_hour_requests().await;
    let (h1, h2) = (bucket_at(HOUR - 1), bucket());
    let s_started = Notify::new();
    let hold = Hold::new();
    let catalog = rig.catalog(Some(hold.clone()));
    let tenant = tenant_hash();
    let fold_s = async {
        s_started.notified().await;
        catalog
            .fold(&tenant, SIGNAL, Uuid::from_u128(3), now, &[], None)
            .await
    };
    let erasure = async {
        let mut a = ErasureFirstSights::default();
        let mut c = SnapshotReachability::new();
        let p = prefix_p(
            &rig,
            &mut a,
            &mut c,
            Some(bucket_at(HOUR + 1)),
            &s_started,
            &hold,
        )
        .await;
        let store: &dyn ObjectStoreBackend = rig.erasure.as_ref();
        let clock = FixedClock::new(now);

        let mut b = ErasureFirstSights::default();
        let mut d = SnapshotReachability::new();
        let g2 =
            gather_erasure_completion(&mut b, store, &clock, &cfg(), &NoLeases, &h2, &p.pending)
                .await
                .expect("gather H2");
        let judge_start = rig.mark();
        let c2 = judge_erasure_completion(&mut d, &mut b, store, &g2)
            .await
            .expect("judge H2");
        assert_eq!(rig.head_gets(&(judge_start..rig.mark())), 1);
        assert_eq!(c2.held_for_newer_head, q(Q2), "{c2:?}");
        assert!(c2.blocked_by_head.is_empty(), "{c2:?}");
        assert_eq!(
            b.get(&p.h2_record),
            Some(&FirstSight::Version(p.v2.clone()))
        );
        assert_eq!(a.get(&p.h2_record), None);

        let pass = rig
            .pass_through(store, &mut c, &mut b, now, &[h1, h2], &[h1, h2])
            .await;
        assert_eq!(rig.head_gets(&pass.span), 1, "H1's fresh first sight");
        assert!(pass.done.is_empty(), "no .done while S is held: {pass:?}");
        assert_eq!(
            b.get(&p.h1_record),
            Some(&FirstSight::Version(p.v2.clone()))
        );
        assert_eq!(head_version(rig.base.as_ref()).await, p.v2);
        assert!(!pass.deferred, "{pass:?}");
        assert_eq!(pass.blocked_by_head(), q(Q1), "{pass:?}");
        assert_eq!(pass.held(), q(Q2), "{pass:?}");
        assert!(done_keys(rig.base.as_ref()).await.is_empty());
        hold.release.notify_one();
    };
    let (folded, ()) = tokio::join!(fold_s, erasure);
    fold_s_names_h2_inputs(&rig, folded, &input_data_keys).await;
}

/// Row 13: state A loads cache C (v1) judging H1. State T, the only one used
/// after, gathers H2 and judges it through C: C's read is A's, so T takes a
/// fresh first sight (v2), and judging again reads nothing. A pass with T
/// holds both requests while S is held.
///
/// Rules out: a bare stamp with no owner, and an owner ignored where the
/// cache read becomes a first sight (C's stamp is above T's gather stamp:
/// first sight v1 with no HEAD GET, then Q2's `.done` in the pass).
#[tokio::test]
async fn a_cache_stamped_by_another_state_is_not_a_first_sight() {
    let now = sealed_now_ns();
    let Seeded {
        rig,
        input_data_keys,
    } = seed_hour_requests().await;
    let (h1, h2) = (bucket_at(HOUR - 1), bucket());
    let s_started = Notify::new();
    let hold = Hold::new();
    let catalog = rig.catalog(Some(hold.clone()));
    let tenant = tenant_hash();
    let fold_s = async {
        s_started.notified().await;
        catalog
            .fold(&tenant, SIGNAL, Uuid::from_u128(3), now, &[], None)
            .await
    };
    let erasure = async {
        let mut a = ErasureFirstSights::default();
        let mut c = SnapshotReachability::new();
        let p = prefix_p(&rig, &mut a, &mut c, None, &s_started, &hold).await;
        let store: &dyn ObjectStoreBackend = rig.erasure.as_ref();
        let clock = FixedClock::new(now);

        let mut t = ErasureFirstSights::default();
        let g2 =
            gather_erasure_completion(&mut t, store, &clock, &cfg(), &NoLeases, &h2, &p.pending)
                .await
                .expect("gather H2");
        let judge_start = rig.mark();
        let c2 = judge_erasure_completion(&mut c, &mut t, store, &g2)
            .await
            .expect("judge H2");
        assert_eq!(rig.head_gets(&(judge_start..rig.mark())), 1, "a fresh read");
        assert_eq!(c2.held_for_newer_head, q(Q2), "{c2:?}");
        assert!(c2.blocked_by_head.is_empty(), "{c2:?}");
        assert_eq!(
            t.get(&p.h2_record),
            Some(&FirstSight::Version(p.v2.clone()))
        );

        let again_start = rig.mark();
        let again = judge_erasure_completion(&mut c, &mut t, store, &g2)
            .await
            .expect("judge H2 again");
        assert_eq!(rig.head_gets(&(again_start..rig.mark())), 0);
        assert_eq!(again.held_for_newer_head, q(Q2), "{again:?}");
        assert!(again.blocked_by_head.is_empty(), "{again:?}");

        let pass = rig.pass(&mut t, now, &[h1, h2], &[h1, h2]).await;
        assert_eq!(rig.head_gets(&pass.span), 1);
        assert!(pass.done.is_empty(), "no .done while S is held: {pass:?}");
        assert_eq!(head_version(rig.base.as_ref()).await, p.v2);
        assert_eq!(
            t.get(&p.h1_record),
            Some(&FirstSight::Version(p.v2.clone()))
        );
        assert_eq!(
            t.get(&p.h2_record),
            Some(&FirstSight::Version(p.v2.clone()))
        );
        assert!(!pass.deferred, "{pass:?}");
        assert!(pass.blocked_by_head().is_empty(), "{pass:?}");
        assert_eq!(
            pass.held(),
            q(Q1).union(&q(Q2)).cloned().collect::<HashSet<_>>(),
            "{pass:?}"
        );
        assert!(done_keys(rig.base.as_ref()).await.is_empty());
        hold.release.notify_one();
    };
    let (folded, ()) = tokio::join!(fold_s, erasure);
    fold_s_names_h2_inputs(&rig, folded, &input_data_keys).await;
}

/// Row 14: state B loads cache C (v1) judging H1. State A gathers H2; B
/// judges A's gathered H2 through C: the gather is A's, so B takes a fresh
/// first sight (v2). A pass with B completes Q1 (v2 is H1's refold after its
/// rewrite, and differs from B's first sight v1 of H1's record) and holds Q2
/// while S is held.
///
/// Rules out: a bare stamp with no owner, and the gather's owner ignored
/// (C's stamp is above A's gather stamp: first sight v1, then Q2's `.done`
/// in the pass).
#[tokio::test]
async fn a_bucket_gathered_by_another_state_is_not_first_sighted_from_the_cache() {
    let now = sealed_now_ns();
    let Seeded {
        rig,
        input_data_keys,
    } = seed_hour_requests().await;
    let (h1, h2) = (bucket_at(HOUR - 1), bucket());
    let s_started = Notify::new();
    let hold = Hold::new();
    let catalog = rig.catalog(Some(hold.clone()));
    let tenant = tenant_hash();
    let fold_s = async {
        s_started.notified().await;
        catalog
            .fold(&tenant, SIGNAL, Uuid::from_u128(3), now, &[], None)
            .await
    };
    let erasure = async {
        let mut b = ErasureFirstSights::default();
        let mut c = SnapshotReachability::new();
        let p = prefix_p(&rig, &mut b, &mut c, None, &s_started, &hold).await;
        let store: &dyn ObjectStoreBackend = rig.erasure.as_ref();
        let clock = FixedClock::new(now);

        let mut a = ErasureFirstSights::default();
        let g2 =
            gather_erasure_completion(&mut a, store, &clock, &cfg(), &NoLeases, &h2, &p.pending)
                .await
                .expect("gather H2");
        let judge_start = rig.mark();
        let c2 = judge_erasure_completion(&mut c, &mut b, store, &g2)
            .await
            .expect("judge H2");
        assert_eq!(rig.head_gets(&(judge_start..rig.mark())), 1, "a fresh read");
        assert_eq!(c2.held_for_newer_head, q(Q2), "{c2:?}");
        assert!(c2.blocked_by_head.is_empty(), "{c2:?}");
        assert_eq!(
            b.get(&p.h2_record),
            Some(&FirstSight::Version(p.v2.clone()))
        );
        assert!(a.is_empty());

        let pass = rig.pass(&mut b, now, &[h1, h2], &[h1, h2]).await;
        assert_eq!(rig.head_gets(&pass.span), 1);
        assert_eq!(
            pass.done,
            id_set(&[Uuid::from_u128(Q1)]),
            ".done for Q1 only while S is held: {pass:?}"
        );
        assert_eq!(head_version(rig.base.as_ref()).await, p.v2);
        assert_eq!(
            b.get(&p.h1_record),
            Some(&FirstSight::Version(p.v1.clone()))
        );
        assert!(!pass.deferred, "{pass:?}");
        assert!(pass.blocked_by_head().is_empty(), "{pass:?}");
        assert_eq!(pass.held(), q(Q2), "{pass:?}");
        assert_eq!(
            done_keys(rig.base.as_ref()).await,
            vec![done_key_of(Uuid::from_u128(Q1))]
        );
        hold.release.notify_one();
    };
    let (folded, ()) = tokio::join!(fold_s, erasure);
    fold_s_names_h2_inputs(&rig, folded, &input_data_keys).await;
}

// --- Row 15 ------------------------------------------------------------------

/// Row 15: after row 11's pass 1 and a fold to v2, pass 2 completes the
/// request and keeps the six first sights. HEAD then moves to v3, by a fold
/// one hour later over a non-victim input in `HOUR + 1`. With the request
/// done, no bucket has a head: a pass over the three `SHARD` buckets drops
/// exactly their entries and reads no HEAD, and a pass over the three
/// `OTHER_SHARD` buckets drops the rest.
///
/// Rules out: the drop after the early return (6 entries after pass 3), a
/// state cleared on any early return (0 after pass 3), and a drop on the
/// bucket prefix alone, which drops records still gathered (each judge
/// retakes the first sight at the read's stamp: no `.done` at pass 2).
#[tokio::test]
async fn a_bucket_that_stops_gating_releases_its_first_sights() {
    let now = sealed_now_ns();
    let buckets = six_buckets();
    let (shard_buckets, other_buckets): (Vec<Bucket>, Vec<Bucket>) =
        buckets.iter().partition(|b| b.shard == SHARD);
    assert_eq!((shard_buckets.len(), other_buckets.len()), (3, 3));
    let (rig, mut sights, v1) = six_buckets_after_pass_one().await;

    let report = rig.fold(now, 2).await;
    assert_eq!(report.watermark_hour, Some(HOUR), "{report:?}");
    let v2 = head_version(rig.base.as_ref()).await;
    assert_ne!(v2, v1);
    let p2 = rig.pass(&mut sights, now, &buckets, &buckets).await;
    assert_eq!(rig.head_gets(&p2.span), 1);
    assert_eq!(p2.done, id_set(&[request_id()]));
    assert_eq!(sights.len(), 6);
    for b in &buckets {
        let records = rewrite_record_keys_in(rig.base.as_ref(), b).await;
        assert_eq!(records.len(), 1, "{b:?}");
        assert_eq!(
            sights.get(&records[0]),
            Some(&FirstSight::Version(v1.clone())),
            "{b:?}"
        );
    }

    seed_input(rig.base.as_ref(), SHARD, HOUR + 1, 0xBF, 1, false).await;
    let report = rig.fold(now + NS_PER_HOUR, 3).await;
    assert!(!report.no_op, "{report:?}");
    assert_eq!(report.watermark_hour, Some(HOUR + 1), "{report:?}");
    let v3 = head_version(rig.base.as_ref()).await;
    assert_ne!(v3, v2);

    let p3 = rig
        .pass(&mut sights, now, &shard_buckets, &shard_buckets)
        .await;
    assert_eq!(rig.head_gets(&p3.span), 0);
    assert!(p3.done.is_empty(), "{p3:?}");
    assert_eq!(sights.len(), 3);
    for b in &shard_buckets {
        let records = rewrite_record_keys_in(rig.base.as_ref(), b).await;
        assert_eq!(records.len(), 1, "{b:?}");
        assert_eq!(sights.get(&records[0]), None, "{b:?}");
    }
    for b in &other_buckets {
        let records = rewrite_record_keys_in(rig.base.as_ref(), b).await;
        assert_eq!(
            sights.get(&records[0]),
            Some(&FirstSight::Version(v1.clone())),
            "{b:?}"
        );
    }

    let p4 = rig
        .pass(&mut sights, now, &other_buckets, &other_buckets)
        .await;
    assert_eq!(rig.head_gets(&p4.span), 0);
    assert!(p4.done.is_empty(), "{p4:?}");
    assert_eq!(sights.len(), 0);
}

// --- Row 16 ------------------------------------------------------------------

/// A legal hold on every key under one prefix.
struct HoldPrefix(String);

impl LeaseCheck for HoldPrefix {
    fn is_protected(&self, key: &str) -> bool {
        key.starts_with(&self.0)
    }
}

/// Row 16, row 7's shape with a legal hold as the deferral: pass 1 takes v1,
/// which names both inputs; a refold publishes v2 naming the part; pass 2
/// gathers the bucket under a legal hold on its commit prefix and leaves it
/// out of the rewrite: deferred, unresolved, 0 `.done`, 0 HEAD GETs, and the
/// one first sight still v1. The hold clears, and pass 3, with no HEAD write
/// since v2, writes exactly one `.done`.
///
/// Rules out: the judge dropping a held bucket's entries because its heads
/// are empty (0 entries after pass 2, and pass 3 takes v2 as the first sight
/// and writes 0 `.done`).
#[tokio::test]
async fn a_held_bucket_keeps_its_first_sights() {
    let now = sealed_now_ns();
    let Seeded {
        rig,
        input_data_keys,
    } = seed().await;
    earlier_fold(&rig).await;
    rig.fold(now, 2).await;
    assert_eq!(
        head_named_data_keys(rig.base.as_ref(), SHARD, HOUR).await,
        input_data_keys
    );
    let v1 = head_version(rig.base.as_ref()).await;
    let mut sights = ErasureFirstSights::default();
    let p1 = rig.pass(&mut sights, now, &[bucket()], &[bucket()]).await;
    assert_eq!(p1.blocked_by_head(), ids(request_id()));
    assert!(p1.done.is_empty());
    let (record_key, part_keys) = the_rewrite(rig.base.as_ref()).await;
    assert_eq!(sights.len(), 1);
    assert_eq!(
        sights.get(&record_key),
        Some(&FirstSight::Version(v1.clone()))
    );

    rig.fold(now + NS_PER_HOUR, 3).await;
    assert_eq!(
        head_named_data_keys(rig.base.as_ref(), SHARD, HOUR).await,
        part_keys
    );
    let v2 = head_version(rig.base.as_ref()).await;
    assert_ne!(v2, v1);

    let hold = HoldPrefix(hour_prefix());
    let p2 = rig
        .pass_under_hold(&mut sights, &hold, now, &[], &[bucket()])
        .await;
    assert!(p2.deferred, "{p2:?}");
    assert_eq!(p2.judged.len(), 1, "{p2:?}");
    assert!(p2.judged[0].unresolved, "{p2:?}");
    assert!(p2.done.is_empty(), "{p2:?}");
    assert_eq!(rig.head_gets(&p2.span), 0);
    assert_eq!(sights.len(), 1, "the held bucket keeps its first sight");
    assert_eq!(sights.get(&record_key), Some(&FirstSight::Version(v1)));

    let p3 = rig.pass(&mut sights, now, &[bucket()], &[bucket()]).await;
    assert_eq!(head_version(rig.base.as_ref()).await, v2, "no HEAD write");
    assert_eq!(p3.done, id_set(&[request_id()]));
    assert_eq!(done_keys(rig.base.as_ref()).await, vec![done_key()]);
}
