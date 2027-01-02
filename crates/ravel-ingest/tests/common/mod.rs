//! Shared test support: a deterministic injected clock, point/label/span
//! builders, a stalling store wrapper for backpressure tests, a split-brain
//! store double for shard-death tests, and a clock on tokio time with a store
//! double that faults PUTs inside a window of it. Not part of the crate's
//! public API; used only by integration tests under `tests/`.
#![allow(clippy::expect_used, dead_code)]

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::ops::Range;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_commit::keys;
use ravel_commit::publish::{self, RetryPolicy};
use ravel_commit::record::{self, NewCommitRecord};
use ravel_ingest::{Clock, SEGMENT_FORMAT_VERSION, shard_for_span};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_otlp::NormalizedPoint;
use ravel_otlp::traces_normalize::NormalizedSpan;
use ravel_query::{EngineConfig, QueryEngine};
use ravel_rspan::StatusCode;
use ravel_segment::{IngestBounds, ReaderLimits, SegmentIdentity, SegmentWriter, SeriesInput};
use ravel_types::{
    CommitToken, Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId, Signal, TenantHash, TenantId,
};
use tokio::sync::{Notify, watch};
use tokio::time::Instant;
use uuid::Uuid;

/// Clock whose reading is set explicitly by the test, so flush identity
/// (ingest_hour_bucket, created_unix_ns) is deterministic and can be advanced
/// mid-retry to exercise hour-boundary pinning.
///
/// `Clock::sleep` (the shard actor's flush tick) is driven off `wake_tx`:
/// every `set_ns`/`advance_ns` sends on the watch channel, waking any
/// sleeping actor to re-check its deadline. A `watch` (not a `Notify`) is
/// used so an advance that lands before the sleeper registers is never lost:
/// the version bump is durable and `changed()` observes it on the next poll.
pub struct TestClock {
    now_ns: AtomicI64,
    wake_tx: watch::Sender<()>,
}

impl TestClock {
    pub fn new(start_ns: i64) -> Arc<Self> {
        let (wake_tx, _rx) = watch::channel(());
        Arc::new(TestClock {
            now_ns: AtomicI64::new(start_ns),
            wake_tx,
        })
    }

    pub fn set_ns(&self, ns: i64) {
        self.now_ns.store(ns, Ordering::SeqCst);
        let _ = self.wake_tx.send(());
    }

    pub fn advance_ns(&self, delta_ns: i64) {
        self.now_ns.fetch_add(delta_ns, Ordering::SeqCst);
        let _ = self.wake_tx.send(());
    }

    pub fn now(&self) -> i64 {
        self.now_ns.load(Ordering::SeqCst)
    }
}

impl Clock for TestClock {
    fn now_ns(&self) -> i64 {
        self.now_ns.load(Ordering::SeqCst)
    }

    fn sleep(&self, dur: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        let deadline = self
            .now_ns()
            .saturating_add(i64::try_from(dur.as_nanos()).unwrap_or(i64::MAX));
        // Subscribe before the first deadline check: any advance after this
        // point bumps the watch version and is seen by `changed()`, and any
        // advance already reflected in `now_ns()` is caught by the check, so
        // the wakeup can be neither duplicated into a spin nor lost.
        let mut rx = self.wake_tx.subscribe();
        Box::pin(async move {
            loop {
                if self.now_ns() >= deadline {
                    return;
                }
                if rx.changed().await.is_err() {
                    // The clock (and its sender) is gone; nothing will advance
                    // time again, so let the sleeper proceed rather than hang.
                    return;
                }
            }
        })
    }
}

/// Clock that steps backwards on every reading once armed, modelling the one
/// pathological host clock the graceful drain's pass cap exists for (ADR-1307).
///
/// [`TestClock`] holds a value a test sets, so a drain that reads it repeatedly
/// sees the same reading: the first refusal re-anchors the monotonic floor to
/// it and the next pass proceeds. A clock that recedes on *every* reading never
/// lets a pass proceed, which is the only way `flush_all` reaches its pass cap
/// and leaves residue.
///
/// Frozen until armed (`recede_from`), so the setup writes that arm the floor
/// are as deterministic as they are on `TestClock`. Once armed, each
/// `now_ns()` returns the current reading and leaves the next one `step_ns`
/// lower. `freeze_at` disarms it again, so a test can show the residue
/// flushing once the clock stops misbehaving.
pub struct RecedingClock {
    now_ns: AtomicI64,
    /// Nanoseconds each reading drops below the one before it. Zero while
    /// frozen, which makes this a plain fixed clock.
    step_ns: AtomicI64,
    wake_tx: watch::Sender<()>,
}

impl RecedingClock {
    pub fn new(start_ns: i64) -> Arc<Self> {
        let (wake_tx, _rx) = watch::channel(());
        Arc::new(RecedingClock {
            now_ns: AtomicI64::new(start_ns),
            step_ns: AtomicI64::new(0),
            wake_tx,
        })
    }

    /// Reads `start_ns` next, then `step_ns` lower on every reading after it.
    pub fn recede_from(&self, start_ns: i64, step_ns: i64) {
        self.now_ns.store(start_ns, Ordering::SeqCst);
        self.step_ns.store(step_ns, Ordering::SeqCst);
        let _ = self.wake_tx.send(());
    }

    /// Stops the recession and holds every later reading at `ns`.
    pub fn freeze_at(&self, ns: i64) {
        self.step_ns.store(0, Ordering::SeqCst);
        self.now_ns.store(ns, Ordering::SeqCst);
        let _ = self.wake_tx.send(());
    }
}

impl Clock for RecedingClock {
    fn now_ns(&self) -> i64 {
        let step = self.step_ns.load(Ordering::SeqCst);
        if step == 0 {
            self.now_ns.load(Ordering::SeqCst)
        } else {
            // Returns the pre-subtraction value, so this reading is the one the
            // caller asked for and the *next* one is `step` lower.
            self.now_ns.fetch_sub(step, Ordering::SeqCst)
        }
    }

    fn sleep(&self, dur: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        // Same watch-driven wait as `TestClock::sleep`, and the same reason for
        // a watch rather than a `Notify`: an advance that lands before the
        // sleeper registers must not be lost. Sleeping observes the reading
        // without consuming a step, so the number of backwards steps a test
        // sees is decided by the flush path alone, not by how many times the
        // actor happened to re-arm its tick.
        let deadline = self
            .now_ns
            .load(Ordering::SeqCst)
            .saturating_add(i64::try_from(dur.as_nanos()).unwrap_or(i64::MAX));
        let mut rx = self.wake_tx.subscribe();
        Box::pin(async move {
            loop {
                if self.now_ns.load(Ordering::SeqCst) >= deadline {
                    return;
                }
                if rx.changed().await.is_err() {
                    return;
                }
            }
        })
    }
}

/// Wraps a `MemoryStore` and makes every `put` whose key contains
/// `key_contains` sleep for `delay` on the injected `Clock` before
/// delegating to the inner store. Models a backend call that is merely slow
/// -- it always eventually succeeds, never errors -- so a test can drive
/// the shard actor's `max_flush_lifetime` deadline past `delay` and assert
/// the flush is abandoned rather than published, without any
/// real wall-clock wait: the delay only ever elapses if the test itself
/// advances `clock` that far.
pub struct SlowStore {
    inner: MemoryStore,
    clock: Arc<dyn Clock>,
    delay: Duration,
    key_contains: String,
    hits: AtomicU64,
}

impl SlowStore {
    pub fn new(
        inner: MemoryStore,
        clock: Arc<dyn Clock>,
        key_contains: impl Into<String>,
        delay: Duration,
    ) -> Self {
        SlowStore {
            inner,
            clock,
            delay,
            key_contains: key_contains.into(),
            hits: AtomicU64::new(0),
        }
    }

    /// Number of `put` calls so far whose key matched `key_contains` (and so
    /// entered the artificial delay), regardless of whether the delay has
    /// finished yet.
    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl ObjectStoreBackend for SlowStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        if key.contains(self.key_contains.as_str()) {
            self.hits.fetch_add(1, Ordering::SeqCst);
            self.clock.sleep(self.delay).await;
        }
        self.inner.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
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
        // multipart: false to match the refusing default `put_multipart` this
        // double inherits.
        Capabilities {
            multipart: false,
            ..self.inner.capabilities()
        }
    }
}

/// Lands a different, structurally valid commit record at the exact key the
/// first flush targets and then reports `AlreadyExists`, the state `publish`
/// classifies as split brain. That drives the `SplitBrain` panic inside the
/// shard actor that owns the flush, killing that task.
///
/// `key_contains` is a SUBSTRING test over the key, not a signal selector. A
/// commit key is `t/<tenant_hash>/<signal>/c/<shard>/<hour>/...`, so `/c/`
/// matches EVERY signal's commits; `/s/c/` is the span-specific form. A
/// caller that wants one signal must pass the signal-qualified prefix. The
/// log router passes `/c/` only because it writes one signal in that test.
///
/// `signal` is stamped into the conflicting record only so that what lands
/// decodes as a record of the signal being written; it does not affect
/// classification. `publish` decides split brain purely on a `content_hash`
/// mismatch after the `AlreadyExists` GET
/// (`crates/ravel-commit/src/publish.rs`), and never reads the stored
/// record's signal, so `key_contains` alone decides what this double
/// poisons. The record is built for tenant `acme`, shard 0, which is what
/// every caller writes as.
///
/// The poison fires at most once: the first matching put lands the
/// conflicting record and errors, and every later put delegates to the inner
/// `MemoryStore` unchanged. No second put of the poisoned key follows in
/// practice: on `AlreadyExists` the publish loop goes to
/// `resolve_already_exists`, which GETs the key and compares, and re-puts
/// only for store errors that are retryable, which `AlreadyExists` is not.
///
/// Mirrors `shard_death_observable.rs`'s `SplitBrainNTimes`, which is the
/// same shape with a skip count; a change to how `publish` classifies split
/// brain has to be made in both until that one folds onto this.
///
/// Two other crates carry related code, and they carry different things.
/// `crates/ravel-failure-tests/tests/partial_multi_shard_commit.rs:95-113`
/// has a byte-identical `span_on_shard` and NO split-brain double.
/// `services/ravel-server/src/lib.rs` has an equivalent double (4128-4200,
/// parameterized the same way) and a `span_on_shard` (4256-4275) that is NOT
/// identical: it scans a u32 big-endian counter over the leading four bytes
/// where this one scans a u64 little-endian counter over eight, so for the
/// same `want_shard` it yields different trace ids. Do not copy a change to
/// this scan into that one without re-deriving it. Both crates are outside
/// ravel-ingest and this is a dev-only `tests/common`, so neither can reach
/// it without a shared dev-dependency crate. Tracked on #1867.
pub struct SplitBrainOnFirstCommit {
    inner: MemoryStore,
    poisoned: AtomicBool,
    key_contains: String,
    signal: Signal,
}

impl SplitBrainOnFirstCommit {
    pub fn new(key_contains: impl Into<String>, signal: Signal) -> Self {
        SplitBrainOnFirstCommit {
            inner: MemoryStore::new(),
            poisoned: AtomicBool::new(false),
            key_contains: key_contains.into(),
            signal,
        }
    }

    fn conflicting_record(&self) -> Bytes {
        let rec = record::build(NewCommitRecord {
            tenant_hash: tenant("acme").hash(),
            signal: self.signal,
            shard: 0,
            writer_id: Uuid::nil(),
            writer_epoch: 1,
            writer_seq: 0,
            object_size: 1,
            content_hash: [0xAA; 32],
            sample_count: 1,
            series_count: 1,
            min_event_ts_ns: 0,
            max_event_ts_ns: 0,
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
            segment_format_version: 1,
            created_unix_ns: 0,
            ingest_hour_bucket: 0,
        })
        .expect("valid conflicting record");
        record::encode(&rec)
    }
}

#[async_trait]
impl ObjectStoreBackend for SplitBrainOnFirstCommit {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        if key.contains(self.key_contains.as_str()) && !self.poisoned.swap(true, Ordering::SeqCst) {
            self.inner
                .put(key, self.conflicting_record(), PutOptions::default())
                .await?;
            return Err(StoreError::AlreadyExists);
        }
        self.inner.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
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
        // multipart: false to match the refusing default `put_multipart` this
        // double inherits.
        Capabilities {
            multipart: false,
            ..self.inner.capabilities()
        }
    }
}

/// A span whose `trace_id` routes to `want_shard`. `shard_for_span` hashes the
/// whole id, so scanning an incrementing counter in the leading bytes finds a
/// representative for every shard; the concrete id is an artifact of that
/// scan and no caller asserts on it.
pub fn span_on_shard(want_shard: u32, shard_count: u32, start_ns: i64) -> NormalizedSpan {
    for i in 0..100_000u64 {
        let mut trace_id = [0u8; 16];
        trace_id[..8].copy_from_slice(&i.to_le_bytes());
        if shard_for_span(&trace_id, shard_count) == want_shard {
            return NormalizedSpan {
                trace_id,
                span_id: [1u8; 8],
                parent_span_id: None,
                name: "handle".to_string(),
                start_ts_ns: start_ns,
                end_ts_ns: start_ns + 100,
                status_code: StatusCode::Unset,
                status_message: None,
                attrs: vec![("service.name".to_string(), "checkout".to_string())],
            };
        }
    }
    panic!("no trace routes to shard {want_shard} of {shard_count}");
}

pub fn tenant(id: &str) -> TenantId {
    TenantId::new(id)
}

pub fn build_labels(pairs: &[(&str, &str)]) -> LabelSet {
    let labels = pairs
        .iter()
        .map(|(name, value)| Label {
            name: (*name).to_string(),
            value: (*value).to_string(),
        })
        .collect();
    LabelSet::new(labels).expect("valid labels")
}

/// Builds one `NormalizedPoint` for `metric` with the given extra labels
/// (beyond `__name__`), timestamp, and value.
pub fn make_point(
    tenant: &TenantId,
    metric: &str,
    extra_labels: &[(&str, &str)],
    ts_ns: i64,
    value: f64,
) -> NormalizedPoint {
    let mut pairs = vec![(METRIC_NAME_LABEL, metric)];
    pairs.extend_from_slice(extra_labels);
    let labels = build_labels(&pairs);
    let series_id = SeriesId::compute(tenant, metric, &labels).expect("series id");
    NormalizedPoint {
        series_id,
        labels: Arc::new(labels),
        sample: Sample { ts_ns, value },
        is_monotonic_sum: false,
        temporality: ravel_otlp::Temporality::Cumulative,
    }
}

/// Builds one `SeriesInput` for hand-assembled RSEG segments (tests that
/// bypass `IngestRouter` to control commit identity, RSEG version, or exact
/// sample timestamps directly).
pub fn series_input(
    tenant_id: &TenantId,
    metric: &str,
    extra: &[(&str, &str)],
    samples: &[(i64, f64)],
) -> SeriesInput {
    let mut pairs = vec![(METRIC_NAME_LABEL, metric)];
    pairs.extend_from_slice(extra);
    let label_set = build_labels(&pairs);
    let series_id = SeriesId::compute(tenant_id, metric, &label_set).expect("series id");
    SeriesInput {
        series_id,
        labels: label_set,
        samples: samples
            .iter()
            .map(|(ts_ns, value)| Sample {
                ts_ns: *ts_ns,
                value: *value,
            })
            .collect(),
    }
}

/// Writes a real RSEG v5 segment (`SegmentWriter::write`, the raw-sample
/// adapter) and publishes its commit record directly, bypassing
/// `IngestRouter`. Used by tests that need to pin exact commit identity
/// (writer_seq, ingest_hour_bucket, created_unix_ns) that a single
/// `IngestRouter` cannot produce in one flush. ADR-0027: v5 is the only
/// version, so there is no version to choose.
#[allow(clippy::too_many_arguments)]
pub async fn publish_segment(
    store: &dyn ObjectStoreBackend,
    tenant_hash: TenantHash,
    shard: u32,
    writer_id: Uuid,
    writer_epoch: u64,
    writer_seq: u64,
    ingest_hour_bucket: u32,
    created_unix_ns: i64,
    series: Vec<SeriesInput>,
) -> (CommitToken, String) {
    let identity = SegmentIdentity {
        tenant_hash: tenant_hash.0,
        shard,
        writer_id: writer_id.to_string(),
        writer_epoch,
        writer_seq,
    };
    let bounds = IngestBounds {
        min_ingest_ts_ns: 0,
        max_ingest_ts_ns: 0,
    };
    let written = SegmentWriter::write(series, identity, bounds).expect("write v5 segment");

    let new_record = NewCommitRecord {
        tenant_hash,
        signal: Signal::Metrics,
        shard,
        writer_id,
        writer_epoch,
        writer_seq,
        object_size: written.bytes.len() as u64,
        content_hash: written.summary.blake3,
        sample_count: written.summary.sample_count,
        series_count: written.summary.series_count,
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        min_ingest_ts_ns: written.summary.min_event_ts_ns,
        max_ingest_ts_ns: written.summary.max_event_ts_ns,
        segment_format_version: u32::from(SEGMENT_FORMAT_VERSION),
        created_unix_ns,
        ingest_hour_bucket,
    };
    let rec = record::build(new_record).expect("valid commit record");
    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    publish::put_data_object(store, &data_key, written.bytes)
        .await
        .expect("put data object");
    let token = publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish");
    (token, data_key)
}

pub fn catalog(store: Arc<dyn ObjectStoreBackend>, shard_count: u32) -> Catalog {
    Catalog::new(
        store,
        CatalogConfig {
            shard_count,
            ..CatalogConfig::default()
        },
    )
    .expect("catalog config valid")
}

pub fn engine(store: Arc<dyn ObjectStoreBackend>, catalog: Catalog) -> QueryEngine {
    QueryEngine::new(Arc::new(catalog), store, EngineConfig::default())
}

/// Unwraps a range-query result this suite expects to be a plain range
/// matrix, panicking with the actual variant otherwise.
pub fn expect_matrix(value: ravel_promql::Value) -> ravel_promql::RangeMatrix {
    match value {
        ravel_promql::Value::Matrix(m) => m,
        other => panic!("expected range matrix, got {other:?}"),
    }
}

/// Fetches the commit record a token addresses, decodes it, then fetches
/// and opens the exact data object the record's own `object_key` names, and
/// returns `(commit record's segment_format_version, object's own trailer
/// version)`. Chains commit record -> `object_key` -> data object rather
/// than guessing the data key from a prefix listing, so the two returned
/// values are guaranteed to describe the very same object, not merely "the
/// only object present."
pub async fn commit_and_trailer_versions(
    store: &dyn ObjectStoreBackend,
    tenant_hash: &TenantHash,
    signal: Signal,
    token: &CommitToken,
) -> (u32, u16) {
    let commit_key = keys::commit_key_for_token(tenant_hash, signal, token).expect("commit key");
    let commit_bytes = store
        .get(&commit_key, GetRange::Full)
        .await
        .expect("get commit record")
        .data;
    let record = record::decode(&commit_bytes).expect("decode commit record");
    let data_bytes = store
        .get(&record.object_key, GetRange::Full)
        .await
        .expect("get data object")
        .data;
    let loc =
        ravel_segment::open_from_full(&data_bytes, ReaderLimits::default()).expect("open segment");
    (record.segment_format_version, loc.version)
}

/// Wraps a `MemoryStore` and stalls the `stall_on`-th `put` whose key
/// contains `key_contains` until `release()` is called. Used to
/// deterministically hold a shard actor mid-flush so backpressure on its
/// mpsc channel can be observed without racing on real time.
pub struct StallingStore {
    inner: MemoryStore,
    key_contains: String,
    stall_on: u64,
    hits: AtomicU64,
    gate: Notify,
    released: AtomicBool,
    stalled: Notify,
}

impl StallingStore {
    pub fn new(inner: MemoryStore, key_contains: impl Into<String>, stall_on: u64) -> Self {
        StallingStore {
            inner,
            key_contains: key_contains.into(),
            stall_on,
            hits: AtomicU64::new(0),
            gate: Notify::new(),
            released: AtomicBool::new(false),
            stalled: Notify::new(),
        }
    }

    pub fn release(&self) {
        self.released.store(true, Ordering::SeqCst);
        self.gate.notify_waiters();
    }

    /// Number of matching `put`s seen so far, i.e. how many times the fault
    /// site fired. Tests assert an exact value so a passing test proves the
    /// stall was actually hit (and hit the expected number of times), not that
    /// the store was merely constructed.
    pub fn stall_hits(&self) -> u64 {
        self.hits.load(Ordering::SeqCst)
    }

    /// Park until the `stall_on`-th matching `put` has entered the stall, so a
    /// test can act on "the actor is now held mid-flush" as a fact rather than
    /// sleeping for a while and hoping. Mirrors
    /// `FaultStore::wait_until_held`. Returns immediately if the stall has
    /// already been entered.
    pub async fn wait_until_stalled(&self) {
        loop {
            if self.hits.load(Ordering::SeqCst) >= self.stall_on {
                return;
            }
            let notified = self.stalled.notified();
            if self.hits.load(Ordering::SeqCst) >= self.stall_on {
                return;
            }
            notified.await;
        }
    }

    async fn wait_for_release(&self) {
        loop {
            if self.released.load(Ordering::SeqCst) {
                return;
            }
            let notified = self.gate.notified();
            if self.released.load(Ordering::SeqCst) {
                return;
            }
            notified.await;
        }
    }
}

#[async_trait]
impl ObjectStoreBackend for StallingStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        if key.contains(self.key_contains.as_str()) {
            let hit = self.hits.fetch_add(1, Ordering::SeqCst) + 1;
            if hit == self.stall_on {
                self.stalled.notify_waiters();
                self.wait_for_release().await;
            }
        }
        self.inner.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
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
        // multipart: false to match the refusing default `put_multipart` this
        // double inherits.
        Capabilities {
            multipart: false,
            ..self.inner.capabilities()
        }
    }
}

/// Clock on tokio time: `base_ns` plus the tokio time since it was built. On a
/// current-thread runtime with time paused, it moves only when every task is
/// idle, to the next timer.
pub struct TokioClock {
    base_ns: i64,
    built: Instant,
}

impl TokioClock {
    pub fn new(base_ns: i64) -> Arc<Self> {
        Arc::new(TokioClock {
            base_ns,
            built: Instant::now(),
        })
    }

    /// Time since the clock was built.
    pub fn elapsed(&self) -> Duration {
        self.built.elapsed()
    }

    /// The reading of this clock `since_built` after it was built.
    pub fn at(&self, since_built: Duration) -> i64 {
        self.base_ns + i64::try_from(since_built.as_nanos()).expect("fits i64")
    }
}

impl Clock for TokioClock {
    fn now_ns(&self) -> i64 {
        self.at(self.elapsed())
    }

    fn sleep(&self, dur: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(tokio::time::sleep(dur))
    }
}

/// The two PUTs of a flush.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum PutClass {
    Data,
    Commit,
}

/// One PUT call of a flush, as its object key names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FlushPut {
    pub class: PutClass,
    pub shard: u32,
    /// The flush's `writer_seq`, which each shard counts up from 0.
    pub flush: u64,
    /// The call's ordinal for its key: 1 is the flush's first call, 2 is
    /// ingest's first retry.
    pub call: u64,
}

/// What a selected PUT meets. A PUT that is stored after its hold then takes
/// the time of a PUT that was not held.
#[derive(Clone, Copy, Debug)]
pub enum Hold {
    ToWindowEndThenStore,
    ThenStore(Duration),
    /// A retryable error, with nothing stored.
    ThenTransient(Duration),
    /// [`StoreError::Timeout`], with nothing stored.
    ThenTimeout(Duration),
}

pub struct HoldRule {
    pub selects: fn(&FlushPut) -> bool,
    pub hold: Hold,
}

/// What a [`WindowFaultStore`] counted.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PutCounts {
    /// PUT calls a rule held.
    pub holds: u64,
    pub started: BTreeMap<PutClass, u64>,
    /// Calls that returned, with an error or without.
    pub finished: BTreeMap<PutClass, u64>,
    /// PUT calls that arrived inside the window.
    pub started_in_window: u64,
    /// The most calls open at once, by shard.
    pub most_open: BTreeMap<u32, u64>,
    /// The most flushes at once, over all shards, that had sent their first
    /// data PUT and had no commit record stored.
    pub most_uncommitted: u64,
    uncommitted: u64,
    open: BTreeMap<u32, u64>,
    calls_by_key: HashMap<String, u64>,
}

/// Wraps a `MemoryStore` and holds the flush PUTs its rules select. The first
/// rule that selects a call decides its outcome, once, when the call arrives:
/// a call that arrives inside `window` (start included, end not) is held, and
/// one that arrives outside is not, wherever the rest of it falls.
///
/// A PUT that is not held takes [`Self::DATA_PUT`] or [`Self::COMMIT_PUT`]. A
/// PUT of a key that is neither a data object nor a commit record, and every
/// other operation, goes straight to the inner store.
pub struct WindowFaultStore {
    inner: MemoryStore,
    clock: Arc<dyn Clock>,
    window: Range<i64>,
    rules: Vec<HoldRule>,
    counts: Mutex<PutCounts>,
    data_objects: Mutex<BTreeMap<(u32, u64), Bytes>>,
    stored_commits: Mutex<BTreeMap<String, i64>>,
}

/// Counts one call as open until it is dropped, so a cancelled call closes too.
struct OpenPut<'a> {
    counts: &'a Mutex<PutCounts>,
    shard: u32,
}

impl Drop for OpenPut<'_> {
    fn drop(&mut self) {
        if let Ok(mut counts) = self.counts.lock() {
            *counts.open.entry(self.shard).or_insert(1) -= 1;
        }
    }
}

impl WindowFaultStore {
    pub const DATA_PUT: Duration = Duration::from_millis(60);
    pub const COMMIT_PUT: Duration = Duration::from_millis(50);

    /// `window` is in readings of `clock`, in nanoseconds.
    pub fn new(
        inner: MemoryStore,
        clock: Arc<dyn Clock>,
        window: Range<i64>,
        rules: Vec<HoldRule>,
    ) -> Self {
        WindowFaultStore {
            inner,
            clock,
            window,
            rules,
            counts: Mutex::new(PutCounts::default()),
            data_objects: Mutex::new(BTreeMap::new()),
            stored_commits: Mutex::new(BTreeMap::new()),
        }
    }

    /// The object of each flush's data PUT, stored or not, by shard and
    /// `writer_seq`.
    pub fn data_objects(&self) -> BTreeMap<(u32, u64), Bytes> {
        self.data_objects.lock().expect("data objects").clone()
    }

    /// The reading of the clock at which each commit record was stored, by key.
    pub fn stored_commits(&self) -> BTreeMap<String, i64> {
        self.stored_commits.lock().expect("commits").clone()
    }

    pub fn inner(&self) -> &MemoryStore {
        &self.inner
    }

    pub fn counts(&self) -> PutCounts {
        self.counts.lock().expect("counts").clone()
    }

    /// The class, shard and `writer_seq` in a flush's object key; `None` for
    /// any other key.
    fn flush_of(key: &str) -> Option<(PutClass, u32, u64)> {
        if let Ok(data) = keys::parse_data_key(key) {
            return Some((PutClass::Data, data.shard, data.seq));
        }
        let commit = keys::parse_commit_key(key).ok()?;
        Some((PutClass::Commit, commit.shard, commit.seq))
    }

    /// Counts a call that arrives now and decides its hold.
    fn arrive(
        &self,
        key: &str,
        (class, shard, flush): (PutClass, u32, u64),
    ) -> (Option<Hold>, OpenPut<'_>) {
        let in_window = self.window.contains(&self.clock.now_ns());
        let mut counts = self.counts.lock().expect("counts");
        let calls = counts.calls_by_key.entry(key.to_string()).or_insert(0);
        *calls += 1;
        let put = FlushPut {
            class,
            shard,
            flush,
            call: *calls,
        };
        *counts.started.entry(class).or_insert(0) += 1;
        if class == PutClass::Data && put.call == 1 {
            counts.uncommitted += 1;
            counts.most_uncommitted = counts.most_uncommitted.max(counts.uncommitted);
        }
        let open = counts.open.entry(shard).or_insert(0);
        *open += 1;
        let open = *open;
        let most = counts.most_open.entry(shard).or_insert(0);
        *most = open.max(*most);
        let rule = self.rules.iter().find(|rule| (rule.selects)(&put));
        let hold = rule.filter(|_| in_window).map(|rule| rule.hold);
        counts.started_in_window += u64::from(in_window);
        counts.holds += u64::from(hold.is_some());
        let open = OpenPut {
            counts: &self.counts,
            shard,
        };
        (hold, open)
    }

    async fn answer(
        &self,
        hold: Option<Hold>,
        latency: Duration,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        match hold {
            None => {}
            Some(Hold::ToWindowEndThenStore) => {
                let left_ns = self.window.end.saturating_sub(self.clock.now_ns());
                let left = Duration::from_nanos(u64::try_from(left_ns).unwrap_or(0));
                self.clock.sleep(left).await;
            }
            Some(Hold::ThenStore(held)) => self.clock.sleep(held).await,
            Some(Hold::ThenTransient(held)) => {
                self.clock.sleep(held).await;
                return Err(StoreError::Transient("connection reset".into()));
            }
            Some(Hold::ThenTimeout(held)) => {
                self.clock.sleep(held).await;
                return Err(StoreError::Timeout);
            }
        }
        self.clock.sleep(latency).await;
        self.inner.put(key, data, opts).await
    }
}

#[async_trait]
impl ObjectStoreBackend for WindowFaultStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        let Some(flush) = Self::flush_of(key) else {
            return self.inner.put(key, data, opts).await;
        };
        let class = flush.0;
        let latency = match class {
            PutClass::Data => Self::DATA_PUT,
            PutClass::Commit => Self::COMMIT_PUT,
        };
        let (hold, _open) = self.arrive(key, flush);
        if class == PutClass::Data {
            let mut objects = self.data_objects.lock().expect("data objects");
            objects.insert((flush.1, flush.2), data.clone());
        }
        let answer = self.answer(hold, latency, key, data, opts).await;
        let mut counts = self.counts.lock().expect("counts");
        *counts.finished.entry(class).or_insert(0) += 1;
        if class == PutClass::Commit && answer.is_ok() {
            counts.uncommitted -= 1;
            let mut commits = self.stored_commits.lock().expect("commits");
            commits.insert(key.to_string(), self.clock.now_ns());
        }
        drop(counts);
        answer
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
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
        // This double implements no multipart upload.
        Capabilities {
            multipart: false,
            ..self.inner.capabilities()
        }
    }
}
