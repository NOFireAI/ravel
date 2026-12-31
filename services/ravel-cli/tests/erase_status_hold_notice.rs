//! `ravel-cli erase status` output, through `erase::status_to`, the function
//! `erase::status` (and so `main.rs`'s `erase status` arm) writes stdout with,
//! and the legal-hold notice of ADR-4747 decision (c).
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::{Arc, Mutex};

use bytes::Bytes;
use prost::Message;
use ravel_cli::erase::{self, held_unnamed_catalog_objects, hold_notice_line, status_to};
use ravel_cli::maintain::SignalArg;
use ravel_commit::{erasure, keys};
use ravel_maintain::{
    CompactorConfig, FixedClock, LegalHoldCheck, NoLeases, shard_hold_scopes,
    sweep_unreferenced_catalog_objects, write_hold_set,
};
use ravel_object_store::fault::{FaultKind, FaultPlan, FaultStore, Op, Rule, ScriptedFault};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, MultipartUpload, ObjectMeta,
    ObjectStoreBackend, PageToken, Pin, PinnedRead, PutOptions, PutOutcome, StoreError,
};
use ravel_proto::catalog::v1::{
    SnapshotColumnStatsPartRef, SnapshotHead, SnapshotKeyIndexLeafRef, SnapshotPartRef,
    SnapshotPostingsRef, SnapshotRollupRef,
};
use ravel_proto::commit::v1::{ErasureBucketDrop, ErasureCompletion};
use ravel_types::{SeriesId, Signal, TenantHash, TenantId};
use uuid::Uuid;

const TENANT: &str = "acme";

const PENDING_ID: Uuid = Uuid::from_u128(1);
const COMPLETED_ID: Uuid = Uuid::from_u128(2);
const UNKNOWN_ID: Uuid = Uuid::from_u128(3);
const SECOND_PENDING_ID: Uuid = Uuid::from_u128(4);

fn tenant_hash() -> TenantHash {
    TenantId::new(TENANT).hash()
}

fn tenant_prefix() -> String {
    format!("t/{}/", tenant_hash().to_hex())
}

fn catalog_prefix() -> String {
    format!("{}catalog/", tenant_prefix())
}

fn snap(name: &str) -> String {
    format!("{}m/snap/{name}", catalog_prefix())
}

fn idx(name: &str) -> String {
    format!("{}m/idx/{name}", catalog_prefix())
}

fn head_key() -> String {
    format!("{}m/HEAD", catalog_prefix())
}

/// The four keys the HEAD below names, one of each kind.
fn named_part() -> String {
    snap("00000010-live.csnap")
}
fn named_postings() -> String {
    idx("00000010-live.npost")
}
fn named_cstat() -> String {
    idx("00000010-live.cstat")
}
fn named_kidx() -> String {
    idx("00000010-live.kidx")
}

/// Five keys no HEAD names: one per catalog suffix and one with none.
fn planted() -> Vec<String> {
    vec![
        snap("00000005-old.csnap"),
        snap("stray"),
        idx("00000005-old.npost"),
        idx("00000005-old.cstat"),
        idx("00000005-old.kidx"),
    ]
}

fn named() -> Vec<String> {
    vec![named_part(), named_postings(), named_cstat(), named_kidx()]
}

fn head() -> SnapshotHead {
    let part_blake3 = vec![0xAA; 32];
    SnapshotHead {
        format_version: 1,
        tenant_hash: tenant_hash().0.to_vec(),
        signal: ravel_commit::signal::to_proto(Signal::Metrics) as u32,
        shard_count: 1,
        watermark_hour: 10,
        parts: vec![SnapshotPartRef {
            key: named_part(),
            blake3: part_blake3.clone(),
            watermark_hour: 10,
            column_stats: Some(SnapshotColumnStatsPartRef {
                key: named_cstat(),
                blake3: vec![0xBB; 32],
                part_blake3: vec![part_blake3.clone()],
                ..Default::default()
            }),
            key_index: vec![SnapshotKeyIndexLeafRef {
                key: named_kidx(),
                blake3: vec![0xCC; 32],
                part_blake3: part_blake3.clone(),
                ..Default::default()
            }],
            ..Default::default()
        }],
        folder_id: vec![0x01; 16],
        postings: Some(SnapshotPostingsRef {
            key: named_postings(),
            blake3: vec![0xDD; 32],
            part_blake3: vec![part_blake3],
            ..Default::default()
        }),
        ..Default::default()
    }
}

async fn put(store: &dyn ObjectStoreBackend, key: &str, data: Bytes) {
    store
        .put(key, data, PutOptions::create_if_absent())
        .await
        .expect("seed put");
}

async fn write_head(store: &dyn ObjectStoreBackend) {
    let bytes = ravel_catalog::encode_head(&head()).expect("encode HEAD");
    put(store, &head_key(), Bytes::from(bytes)).await;
}

async fn plant(store: &dyn ObjectStoreBackend, keys: &[String]) {
    for key in keys {
        put(store, key, Bytes::from_static(b"catalog object")).await;
    }
}

async fn hold(store: &dyn ObjectStoreBackend, scope: &str) {
    write_hold_set(
        store,
        &tenant_hash(),
        Uuid::new_v4(),
        1_000,
        scope,
        "litigation",
    )
    .await
    .expect("hold set");
}

/// `status_to`'s output and result, kept apart so a failing call's output
/// can still be read.
async fn run_status(
    store: &dyn ObjectStoreBackend,
    request_id: Option<Uuid>,
) -> (String, anyhow::Result<()>) {
    let mut out = Vec::new();
    let result = status_to(&mut out, store, TENANT, SignalArg::Metrics, request_id).await;
    (String::from_utf8(out).expect("utf-8 output"), result)
}

async fn status_output(
    store: &dyn ObjectStoreBackend,
    request_id: Option<Uuid>,
) -> anyhow::Result<String> {
    let (out, result) = run_status(store, request_id).await;
    result.map(|()| out)
}

/// A pending request (`.dreq` only) and a completed one (`.done` only).
async fn seed_requests(store: Arc<dyn ObjectStoreBackend>) {
    let tenant_hash = tenant_hash();
    erase::submit(
        store.clone(),
        TENANT,
        SignalArg::Metrics,
        vec![("user_id".to_string(), "u1".to_string())],
        10,
        20,
        "dsar-1".to_string(),
        PENDING_ID,
        5,
    )
    .await
    .expect("submit pending");
    let completion = ErasureCompletion {
        format_version: erasure::FORMAT_VERSION,
        tenant_hash: tenant_hash.0.to_vec(),
        signal: ravel_commit::signal::to_proto(Signal::Metrics) as i32,
        request_id: COMPLETED_ID.to_string(),
        predicate_hash: vec![0x11; 32],
        bucket_drops: vec![ErasureBucketDrop {
            signal: ravel_commit::signal::to_proto(Signal::Metrics) as i32,
            shard: 3,
            ingest_hour_bucket: 100,
            dropped_count: 7,
        }],
        requested_unix_ns: 1,
        completed_unix_ns: 2,
        deferral_cause: 0,
    };
    let done_key =
        keys::erasure_completion_key(&tenant_hash, Signal::Metrics, COMPLETED_ID).expect("key");
    store
        .put(
            &done_key,
            erasure::encode_completion(&completion),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("write .done");
}

async fn seed_second_pending(store: Arc<dyn ObjectStoreBackend>) {
    erase::submit(
        store,
        TENANT,
        SignalArg::Metrics,
        vec![("user_id".to_string(), "u4".to_string())],
        0,
        0,
        String::new(),
        SECOND_PENDING_ID,
        6,
    )
    .await
    .expect("submit second pending");
}

/// The two seeded requests, a HEAD naming one key of each kind, those four
/// keys, and (when `with_planted`) the five unnamed keys. No hold.
async fn seeded_store(page_size: usize, with_planted: bool) -> Arc<MemoryStore> {
    let memory = Arc::new(MemoryStore::with_page_size(page_size));
    let store: Arc<dyn ObjectStoreBackend> = memory.clone();
    seed_requests(store.clone()).await;
    write_head(store.as_ref()).await;
    plant(store.as_ref(), &named()).await;
    if with_planted {
        plant(store.as_ref(), &planted()).await;
    }
    memory
}

const PENDING_LINES: &str = "00000000-0000-0000-0000-000000000001: PENDING
  created_unix_ns: 5
  predicate: user_id=u1
  event-time window: [10, 20)
  reason: dsar-1
";

const COMPLETED_LINES: &str = "00000000-0000-0000-0000-000000000002: COMPLETED
  requested_unix_ns: 1
  completed_unix_ns: 2
  deferral cause: none (completed cleanly)
  per-bucket dropped counts (1 bucket(s), 7 record(s) total):
    signal=1 shard=3 ingest_hour_bucket=100 dropped_count=7
";

const UNKNOWN_LINES: &str =
    "00000000-0000-0000-0000-000000000003: UNKNOWN (no .dreq and no .done for this request id)\n";

const NOTICE_5: &str = "A legal hold keeps 5 unnamed catalog objects of this tenant and signal. \
                        They may hold statistics of erased rows.\n";

/// One store request, as the counting wrapper saw it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Req {
    Put,
    Get,
    Head,
    List,
    Delete,
}

/// Records every request with its key or prefix, then forwards it.
struct Counting {
    inner: Arc<dyn ObjectStoreBackend>,
    log: Mutex<Vec<(Req, String)>>,
}

impl Counting {
    fn new(inner: Arc<dyn ObjectStoreBackend>) -> Self {
        Counting {
            inner,
            log: Mutex::new(Vec::new()),
        }
    }

    fn record(&self, req: Req, key: &str) {
        self.log.lock().unwrap().push((req, key.to_string()));
    }

    fn take(&self) -> Vec<(Req, String)> {
        std::mem::take(&mut *self.log.lock().unwrap())
    }
}

fn count(log: &[(Req, String)], req: Req, matches: impl Fn(&str) -> bool) -> usize {
    log.iter()
        .filter(|(r, key)| *r == req && matches(key))
        .count()
}

#[async_trait::async_trait]
impl ObjectStoreBackend for Counting {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.record(Req::Put, key);
        self.inner.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.record(Req::Get, key);
        self.inner.get(key, range).await
    }

    async fn get_pinned(
        &self,
        key: &str,
        range: GetRange,
        pin: &Pin,
    ) -> Result<PinnedRead, StoreError> {
        self.record(Req::Get, key);
        self.inner.get_pinned(key, range, pin).await
    }

    async fn get_with_pin(&self, key: &str, range: GetRange) -> Result<PinnedRead, StoreError> {
        self.record(Req::Get, key);
        self.inner.get_with_pin(key, range).await
    }

    async fn pin_of(&self, key: &str) -> Result<(ObjectMeta, Pin), StoreError> {
        self.record(Req::Head, key);
        self.inner.pin_of(key).await
    }

    async fn put_multipart<'a>(
        &'a self,
        key: &str,
    ) -> Result<Box<dyn MultipartUpload + 'a>, StoreError> {
        self.record(Req::Put, key);
        self.inner.put_multipart(key).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.record(Req::Head, key);
        self.inner.head(key).await
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.record(Req::List, prefix);
        self.inner.list(prefix, page).await
    }

    async fn list_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        page: Option<PageToken>,
    ) -> Result<ListPage, StoreError> {
        self.record(Req::List, prefix);
        self.inner.list_after(prefix, start_after, page).await
    }

    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.record(Req::List, prefix);
        self.inner.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.record(Req::Delete, key);
        self.inner.delete(key).await
    }

    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }

    fn observed_store_time_ns(&self) -> Option<i64> {
        self.inner.observed_store_time_ns()
    }
}

fn under_catalog(key: &str) -> bool {
    key.starts_with(&catalog_prefix())
}

/// The request lines `erase status` printed before the legal-hold notice
/// existed, byte for byte, in both forms, with no hold anywhere.
#[tokio::test]
async fn request_lines_are_unchanged() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    assert_eq!(
        status_output(store.as_ref(), None).await.expect("status"),
        "no erasure requests for tenant acme signal Metrics\n"
    );

    seed_requests(store.clone()).await;
    assert_eq!(
        status_output(store.as_ref(), None).await.expect("status"),
        format!("{PENDING_LINES}{COMPLETED_LINES}")
    );
    assert_eq!(
        status_output(store.as_ref(), Some(PENDING_ID))
            .await
            .expect("status"),
        PENDING_LINES
    );
    assert_eq!(
        status_output(store.as_ref(), Some(COMPLETED_ID))
            .await
            .expect("status"),
        COMPLETED_LINES
    );
    assert_eq!(
        status_output(store.as_ref(), Some(UNKNOWN_ID))
            .await
            .expect("status"),
        UNKNOWN_LINES
    );
}

/// The notice wording ADR-4747 decision (c) fixes.
#[test]
fn the_notice_wording_is_the_decided_one() {
    assert_eq!(format!("{}\n", hold_notice_line(5)), NOTICE_5);
}

/// T1. A hold on the tenant's `catalog/` prefix and the five planted keys: the
/// notice with N = 5 follows the request lines exactly once, in the list form
/// with three requests and in the `--request-id` form (a known and an
/// unknown id), and the no-requests form too.
#[tokio::test]
async fn the_notice_counts_held_unnamed_objects_once() {
    let memory = seeded_store(1000, true).await;
    let store: Arc<dyn ObjectStoreBackend> = memory.clone();
    seed_second_pending(store.clone()).await;

    let list_lines = status_output(store.as_ref(), None)
        .await
        .expect("status before the hold");
    assert!(list_lines.starts_with(&format!("{PENDING_LINES}{COMPLETED_LINES}")));
    assert!(list_lines.contains("00000000-0000-0000-0000-000000000004: PENDING\n"));
    assert!(!list_lines.contains("legal hold keeps"));

    hold(store.as_ref(), &catalog_prefix()).await;

    let out = status_output(store.as_ref(), None).await.expect("status");
    assert_eq!(out, format!("{list_lines}{NOTICE_5}"));
    assert_eq!(out.matches("A legal hold keeps").count(), 1);

    let out = status_output(store.as_ref(), Some(PENDING_ID))
        .await
        .expect("status");
    assert_eq!(out, format!("{PENDING_LINES}{NOTICE_5}"));
    let out = status_output(store.as_ref(), Some(UNKNOWN_ID))
        .await
        .expect("status");
    assert_eq!(out, format!("{UNKNOWN_LINES}{NOTICE_5}"));

    // No erasure request at all: the no-requests line, then the notice.
    let bare: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    write_head(bare.as_ref()).await;
    plant(bare.as_ref(), &named()).await;
    plant(bare.as_ref(), &planted()).await;
    hold(bare.as_ref(), &catalog_prefix()).await;
    let out = status_output(bare.as_ref(), None).await.expect("status");
    assert_eq!(
        out,
        format!("no erasure requests for tenant acme signal Metrics\n{NOTICE_5}")
    );
}

/// T2. A hold on the whole tenant `t/<hex>/`. With only the four keys HEAD
/// names present, nothing is counted; with the five planted keys too, N = 5.
#[tokio::test]
async fn named_keys_are_never_counted() {
    let memory = seeded_store(1000, false).await;
    let store: Arc<dyn ObjectStoreBackend> = memory.clone();
    let before = status_output(store.as_ref(), None).await.expect("status");
    hold(store.as_ref(), &tenant_prefix()).await;

    assert_eq!(
        held_unnamed_catalog_objects(store.as_ref(), &tenant_hash(), Signal::Metrics)
            .await
            .expect("count"),
        0
    );
    assert_eq!(
        status_output(store.as_ref(), None).await.expect("status"),
        before
    );

    plant(store.as_ref(), &planted()).await;
    assert_eq!(
        held_unnamed_catalog_objects(store.as_ref(), &tenant_hash(), Signal::Metrics)
            .await
            .expect("count"),
        5
    );
    assert_eq!(
        status_output(store.as_ref(), None).await.expect("status"),
        format!("{before}{NOTICE_5}")
    );
}

/// A hold on a longer prefix inside `snap/` or `idx/` covers some unnamed
/// objects only, and N counts only those: 1 for the old `.csnap`, 3 for the
/// three old `idx/` objects, and 0 (no notice) for a hold that covers only the
/// part HEAD names. Each case starts from a fresh store, since holds add up.
#[tokio::test]
async fn a_partial_hold_counts_only_what_it_covers() {
    let cases: [(String, u64); 3] = [(snap("00000005"), 1), (idx(""), 3), (snap("00000010"), 0)];
    for (scope, expected) in cases {
        let memory = seeded_store(1000, true).await;
        let store: Arc<dyn ObjectStoreBackend> = memory.clone();
        hold(store.as_ref(), &scope).await;
        assert_eq!(
            held_unnamed_catalog_objects(store.as_ref(), &tenant_hash(), Signal::Metrics)
                .await
                .expect("count"),
            expected,
            "{scope}"
        );
        let notice = if expected == 0 {
            String::new()
        } else {
            format!("{}\n", hold_notice_line(expected))
        };
        assert_eq!(
            status_output(store.as_ref(), None).await.expect("status"),
            format!("{PENDING_LINES}{COMPLETED_LINES}{notice}"),
            "{scope}"
        );
    }
}

/// T3. No hold that reaches `t/<hex>/catalog/`: no notice and no request under
/// it, for no hold, a signal scope, the shard scopes, and a hold on another
/// signal's catalog prefix. With no hold, one list-form call costs exactly the
/// requests it cost before the notice (1 LIST of `del/`, 3 GETs under it) plus
/// the hold refresh (1 LIST under the audit signal, no GET).
#[tokio::test]
async fn no_covering_hold_no_notice() {
    let hex = tenant_hash().to_hex();
    let other_signal_catalog = format!("{}l/", catalog_prefix());
    let shard_scopes = shard_hold_scopes(&tenant_hash(), Signal::Metrics, 0)
        .expect("shard scopes")
        .to_vec();
    let cases: Vec<(&str, Vec<String>)> = vec![
        ("no hold", vec![]),
        ("signal scope", vec![format!("t/{hex}/m/")]),
        ("shard scopes", shard_scopes),
        ("another signal's catalog", vec![other_signal_catalog]),
    ];
    for (name, scopes) in cases {
        let memory = seeded_store(1000, true).await;
        let base: Arc<dyn ObjectStoreBackend> = memory.clone();
        let expected = status_output(base.as_ref(), None)
            .await
            .expect("status, no hold yet");
        for scope in &scopes {
            hold(base.as_ref(), scope).await;
        }
        let counting = Counting::new(base.clone());
        let out = status_output(&counting, None).await.expect("status");
        assert_eq!(out, expected, "{name}: no notice");
        assert_eq!(out, format!("{PENDING_LINES}{COMPLETED_LINES}"), "{name}");
        let log = counting.take();
        assert_eq!(
            log.iter().filter(|(_, key)| under_catalog(key)).count(),
            0,
            "{name}: requests under catalog/: {log:?}"
        );
        assert_eq!(
            held_unnamed_catalog_objects(&counting, &tenant_hash(), Signal::Metrics)
                .await
                .expect("count"),
            0,
            "{name}"
        );

        if scopes.is_empty() {
            let del = keys::del_prefix(&tenant_hash(), Signal::Metrics);
            let audit = format!("t/{hex}/{}/", Signal::Audit.key_prefix());
            assert_eq!(
                count(&log, Req::List, |k| k.starts_with(&del)),
                1,
                "{log:?}"
            );
            assert_eq!(count(&log, Req::Get, |k| k.starts_with(&del)), 3, "{log:?}");
            assert_eq!(
                count(&log, Req::List, |k| k.starts_with(&audit)),
                1,
                "{log:?}"
            );
            assert_eq!(
                count(&log, Req::Get, |k| k.starts_with(&audit)),
                0,
                "{log:?}"
            );
            assert_eq!(log.len(), 5, "the whole call: {log:?}");
        }
    }
}

/// T4. Every object older than the sweep's horizon: the dry-run catalog sweep
/// with no lease deletes D objects and N equals D; under the hold it deletes
/// none.
#[tokio::test]
async fn the_count_agrees_with_the_catalog_sweep() {
    let memory = seeded_store(1000, true).await;
    let store: Arc<dyn ObjectStoreBackend> = memory.clone();
    let config = CompactorConfig {
        dry_run: true,
        ..CompactorConfig::default()
    };
    // MemoryStore stamps every object at its clock, 0 ms, so any now past the
    // horizon makes every object older than it.
    let clock = FixedClock::new(config.protection_horizon_ns.saturating_mul(4));

    let swept = sweep_unreferenced_catalog_objects(
        store.as_ref(),
        &clock,
        &config,
        &NoLeases,
        &tenant_hash(),
        Signal::Metrics,
    )
    .await
    .expect("sweep");
    assert_eq!(swept.deleted, 5);

    hold(store.as_ref(), &catalog_prefix()).await;
    let held = held_unnamed_catalog_objects(store.as_ref(), &tenant_hash(), Signal::Metrics)
        .await
        .expect("count");
    assert_eq!(held, swept.deleted as u64);

    let holds = LegalHoldCheck::refresh(store.as_ref(), &tenant_hash())
        .await
        .expect("refresh");
    let under_hold = sweep_unreferenced_catalog_objects(
        store.as_ref(),
        &clock,
        &config,
        &holds,
        &tenant_hash(),
        Signal::Metrics,
    )
    .await
    .expect("sweep under the hold");
    assert_eq!(under_hold.deleted, 0);
    assert_eq!(under_hold.kept, 9);
}

fn assert_could_not_compute(out: &str, result: anyhow::Result<()>, cause: &str) {
    assert_eq!(out, format!("{PENDING_LINES}{COMPLETED_LINES}"));
    let err = format!("{:#}", result.expect_err("an error, never a silent zero"));
    assert!(
        err.starts_with(
            "the request states above are complete, but the legal-hold notice for tenant \
             acme signal Metrics could not be computed: "
        ),
        "{err}"
    );
    assert!(err.contains(cause), "{err}");
}

/// T5. A HEAD that does not decode (garbage, and a newer version), a LIST fault
/// on `snap/`, a HEAD GET fault, and a hold-refresh fault each give the
/// request lines, then an error, and no notice. Each fault fires exactly once. An absent HEAD under a covering hold gives no notice,
/// no error, and 1 HEAD GET.
#[tokio::test]
async fn could_not_compute_is_an_error() {
    // Garbage HEAD.
    let memory = Arc::new(MemoryStore::new());
    let store: Arc<dyn ObjectStoreBackend> = memory.clone();
    seed_requests(store.clone()).await;
    plant(store.as_ref(), &planted()).await;
    put(
        store.as_ref(),
        &head_key(),
        Bytes::from_static(b"\xff\xff\xff"),
    )
    .await;
    hold(store.as_ref(), &catalog_prefix()).await;
    let (out, result) = run_status(store.as_ref(), None).await;
    assert_could_not_compute(&out, result, "does not decode");

    // A HEAD from a newer build.
    let memory = Arc::new(MemoryStore::new());
    let store: Arc<dyn ObjectStoreBackend> = memory.clone();
    seed_requests(store.clone()).await;
    plant(store.as_ref(), &planted()).await;
    let mut newer = head();
    newer.format_version = 99;
    put(
        store.as_ref(),
        &head_key(),
        Bytes::from(newer.encode_to_vec()),
    )
    .await;
    hold(store.as_ref(), &catalog_prefix()).await;
    let (out, result) = run_status(store.as_ref(), None).await;
    assert_could_not_compute(&out, result, "does not decode");

    // A LIST fault on snap/.
    let memory = seeded_store(1000, true).await;
    hold(memory.as_ref(), &catalog_prefix()).await;
    let faulty = FaultStore::new(
        memory.clone(),
        FaultPlan::empty().with_rule(
            Rule::new(Op::List, ScriptedFault::Permanent("injected".into()))
                .with_key_contains("/catalog/m/snap/"),
        ),
    );
    let (out, result) = run_status(&faulty, None).await;
    assert_could_not_compute(&out, result, "failed to list");
    assert_eq!(faulty.fault_count(Op::List, FaultKind::Permanent), 1);

    // A HEAD GET failing with something other than not-found.
    let memory = seeded_store(1000, true).await;
    hold(memory.as_ref(), &catalog_prefix()).await;
    let faulty = FaultStore::new(
        memory.clone(),
        FaultPlan::empty().with_rule(
            Rule::new(Op::Get, ScriptedFault::Permanent("injected".into()))
                .with_key_contains(head_key()),
        ),
    );
    let (out, result) = run_status(&faulty, None).await;
    assert_could_not_compute(&out, result, "failed to read");
    assert_eq!(faulty.fault_count(Op::Get, FaultKind::Permanent), 1);

    // A hold-refresh fault: the LIST under the audit signal.
    let memory = seeded_store(1000, true).await;
    hold(memory.as_ref(), &catalog_prefix()).await;
    let audit = format!(
        "t/{}/{}/",
        tenant_hash().to_hex(),
        Signal::Audit.key_prefix()
    );
    let faulty = FaultStore::new(
        memory.clone(),
        FaultPlan::empty().with_rule(
            Rule::new(Op::List, ScriptedFault::Permanent("injected".into()))
                .with_key_contains(audit),
        ),
    );
    let (out, result) = run_status(&faulty, None).await;
    assert_could_not_compute(&out, result, "failed to refresh legal holds");
    assert_eq!(faulty.fault_count(Op::List, FaultKind::Permanent), 1);

    // An absent HEAD: the sweep keeps everything without a hold's help.
    let memory = Arc::new(MemoryStore::new());
    let store: Arc<dyn ObjectStoreBackend> = memory.clone();
    seed_requests(store.clone()).await;
    plant(store.as_ref(), &planted()).await;
    hold(store.as_ref(), &catalog_prefix()).await;
    let counting = Counting::new(store.clone());
    let out = status_output(&counting, None).await.expect("status");
    assert_eq!(out, format!("{PENDING_LINES}{COMPLETED_LINES}"));
    let log = counting.take();
    assert_eq!(count(&log, Req::Get, |k| k == head_key()), 1, "{log:?}");
}

/// The LIST calls a full listing of `prefix` takes on `store`.
async fn list_pages(store: &dyn ObjectStoreBackend, prefix: &str) -> usize {
    let mut pages = 0;
    let mut token = None;
    loop {
        let page = store.list(prefix, token).await.expect("list");
        pages += 1;
        match page.next {
            Some(next) => token = Some(next),
            None => return pages,
        }
    }
}

/// T6. With a covering hold and listing pages of 2: one HEAD GET, LIST calls
/// equal to the pages of `snap/` (3 keys, 2 pages) and `idx/` (6 keys, 4
/// pages: the oracle hands out a token after a full page, so the fourth is
/// empty), snap/ before idx/ before HEAD, no other GET under `catalog/`, and
/// no PUT or DELETE anywhere. The hold refresh adds 1 LIST and 2 GETs (the
/// hold's commit record and its audit object) under the audit signal.
#[tokio::test]
async fn the_notice_costs_one_head_read() {
    let memory = seeded_store(2, true).await;
    hold(memory.as_ref(), &catalog_prefix()).await;
    let snap_prefix = snap("");
    let idx_prefix = idx("");
    let snap_pages = list_pages(memory.as_ref(), &snap_prefix).await;
    let idx_pages = list_pages(memory.as_ref(), &idx_prefix).await;
    assert_eq!((snap_pages, idx_pages), (2, 4));

    let counting = Counting::new(memory.clone());
    let out = status_output(&counting, None).await.expect("status");
    assert_eq!(out, format!("{PENDING_LINES}{COMPLETED_LINES}{NOTICE_5}"));
    let log = counting.take();

    assert_eq!(count(&log, Req::Get, |k| k == head_key()), 1, "{log:?}");
    assert_eq!(count(&log, Req::Get, under_catalog), 1, "{log:?}");
    assert_eq!(count(&log, Req::Head, under_catalog), 0, "{log:?}");
    assert_eq!(
        count(&log, Req::List, |k| k == snap_prefix),
        snap_pages,
        "{log:?}"
    );
    assert_eq!(
        count(&log, Req::List, |k| k == idx_prefix),
        idx_pages,
        "{log:?}"
    );
    assert_eq!(
        count(&log, Req::List, under_catalog),
        snap_pages + idx_pages,
        "{log:?}"
    );
    assert_eq!(count(&log, Req::Put, |_| true), 0, "{log:?}");
    assert_eq!(count(&log, Req::Delete, |_| true), 0, "{log:?}");
    let audit = format!(
        "t/{}/{}/",
        tenant_hash().to_hex(),
        Signal::Audit.key_prefix()
    );
    assert_eq!(
        count(&log, Req::List, |k| k.starts_with(&audit)),
        1,
        "{log:?}"
    );
    assert_eq!(
        count(&log, Req::Get, |k| k.starts_with(&audit)),
        2,
        "{log:?}"
    );

    // The catalog reads come after every other read: snap/ pages, idx/ pages,
    // then HEAD.
    let catalog: Vec<(Req, String)> = log
        .iter()
        .filter(|(_, k)| under_catalog(k))
        .cloned()
        .collect();
    let mut expected = vec![(Req::List, snap_prefix.clone()); snap_pages];
    expected.extend(vec![(Req::List, idx_prefix.clone()); idx_pages]);
    expected.push((Req::Get, head_key()));
    assert_eq!(catalog, expected);
    let first_catalog = log
        .iter()
        .position(|(_, k)| under_catalog(k))
        .expect("catalog read");
    assert!(
        log[first_catalog..].iter().all(|(_, k)| under_catalog(k)),
        "{log:?}"
    );
}

/// A rollup manifest of two days over three parts (two on the first day), and
/// the keys of those parts.
fn rollup_manifest() -> (Bytes, Vec<String>) {
    let mut keys = Vec::new();
    let mut part = |day: u32, id: u8| {
        let key = ravel_catalog::rollup_part_object_key(&tenant_hash(), day, &[id; 32]);
        keys.push(key.clone());
        ravel_catalog::RollupPartRef {
            key,
            blake3: [id; 32],
            size: 500,
            first_series_id: SeriesId([id; 16]),
            last_series_id: SeriesId([id; 16]),
            dictionary_offset: 100,
            dictionary_len: 50,
            row_index_offset: 150,
            row_index_len: 40,
        }
    };
    let empty = ravel_catalog::rollup_coverage_digest(&[]).expect("ascending");
    let days = [
        (20_000, vec![part(20_000, 1), part(20_000, 2)]),
        (20_001, vec![part(20_001, 3)]),
    ]
    .into_iter()
    .map(|(day, parts)| ravel_catalog::RollupDay {
        day,
        coverage_digests: [empty; ravel_catalog::ROLLUP_HOURS_PER_DAY],
        min_ingest_hour: day * 24,
        max_ingest_hour: day * 24 + 23,
        parts,
    })
    .collect();
    let encoded = ravel_catalog::encode_rollup_manifest(&ravel_catalog::RollupManifest {
        tenant_hash: tenant_hash().0,
        days,
    })
    .expect("a valid manifest");
    (Bytes::from(encoded.bytes), keys)
}

fn rollup_manifest_key(bytes: &Bytes) -> String {
    ravel_catalog::rollup_manifest_object_key(&tenant_hash(), 10, blake3::hash(bytes).as_bytes())
}

/// The two seeded requests, [`head`] naming the manifest `named`, the four keys
/// HEAD names, the five planted ones, and a hold on the catalog prefix. The
/// manifest itself is not stored.
async fn store_naming_manifest(named: &Bytes) -> Arc<MemoryStore> {
    let memory = Arc::new(MemoryStore::new());
    let store: Arc<dyn ObjectStoreBackend> = memory.clone();
    seed_requests(store.clone()).await;
    let mut head = head();
    head.rollups = Some(SnapshotRollupRef {
        key: rollup_manifest_key(named),
        blake3: blake3::hash(named).as_bytes().to_vec(),
        size: named.len() as u64,
    });
    head.format_version = ravel_catalog::head_format_version_for(&head);
    let bytes = ravel_catalog::encode_head(&head).expect("encode HEAD");
    put(store.as_ref(), &head_key(), Bytes::from(bytes)).await;
    plant(store.as_ref(), &named_and_planted()).await;
    hold(store.as_ref(), &catalog_prefix()).await;
    memory
}

fn named_and_planted() -> Vec<String> {
    named().into_iter().chain(planted()).collect()
}

/// Under a hold on the catalog prefix, the manifest HEAD names and the three
/// parts it lists are named, so N stays 5; a `.rday` it does not list makes it
/// 6. The dry-run sweep would delete the same number without the hold. The
/// notice costs one GET of HEAD, then one of the manifest, and no GET of a
/// part.
///
/// FLIP: drop the manifest's parts from the named set and N is 9.
#[tokio::test]
async fn erase_status_counts_manifest_listed_parts_as_named() {
    let (manifest, parts) = rollup_manifest();
    let memory = store_naming_manifest(&manifest).await;
    let manifest_key = rollup_manifest_key(&manifest);
    put(memory.as_ref(), &manifest_key, manifest).await;
    plant(memory.as_ref(), &parts).await;
    let unlisted = ravel_catalog::rollup_part_object_key(&tenant_hash(), 20_000, &[9; 32]);
    plant(memory.as_ref(), &[unlisted]).await;

    let counting = Counting::new(memory.clone());
    let out = status_output(&counting, None).await.expect("status");
    assert_eq!(
        out,
        format!("{PENDING_LINES}{COMPLETED_LINES}{}\n", hold_notice_line(6))
    );
    let gets: Vec<(Req, String)> = counting
        .take()
        .into_iter()
        .filter(|(req, key)| *req != Req::List && under_catalog(key))
        .collect();
    assert_eq!(gets, vec![(Req::Get, head_key()), (Req::Get, manifest_key)]);

    let config = CompactorConfig {
        dry_run: true,
        ..CompactorConfig::default()
    };
    let swept = sweep_unreferenced_catalog_objects(
        memory.as_ref(),
        &FixedClock::new(config.protection_horizon_ns.saturating_mul(4)),
        &config,
        &NoLeases,
        &tenant_hash(),
        Signal::Metrics,
    )
    .await
    .expect("sweep");
    assert_eq!(swept.deleted, 6);
}

/// A named manifest that is not stored, is not the one HEAD names, does not
/// decode, or fails its GET gives the request lines, then the error, and no
/// notice.
#[tokio::test]
async fn erase_status_reports_an_unreadable_manifest_as_not_computable() {
    let (good, _) = rollup_manifest();
    let garbage = Bytes::from_static(b"not a rollup manifest");
    let mut newer = good.to_vec();
    newer[4] = 2;
    let newer = Bytes::from(newer);
    let mut other = good.to_vec();
    other[20] ^= 1;
    let cases = [
        (&good, None, "cannot be used (not_found)"),
        (
            &good,
            Some(Bytes::from(other)),
            "cannot be used (hash_mismatch)",
        ),
        (
            &garbage,
            Some(garbage.clone()),
            "cannot be used (undecodable)",
        ),
        (
            &newer,
            Some(newer.clone()),
            "cannot be used (newer_version)",
        ),
    ];
    for (named, stored, cause) in cases {
        let memory = store_naming_manifest(named).await;
        if let Some(stored) = stored {
            put(memory.as_ref(), &rollup_manifest_key(named), stored).await;
        }
        let (out, result) = run_status(memory.as_ref(), None).await;
        assert_could_not_compute(&out, result, cause);
    }

    let memory = store_naming_manifest(&good).await;
    put(memory.as_ref(), &rollup_manifest_key(&good), good.clone()).await;
    let faulty = FaultStore::new(
        memory.clone(),
        FaultPlan::empty().with_rule(
            Rule::new(Op::Get, ScriptedFault::Permanent("injected".into()))
                .with_key_contains(".rroot"),
        ),
    );
    let (out, result) = run_status(&faulty, None).await;
    assert_could_not_compute(&out, result, "cannot be used (get_failed)");
    assert_eq!(faulty.fault_count(Op::Get, FaultKind::Permanent), 1);
}
