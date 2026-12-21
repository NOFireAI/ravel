//! The erasure rewrite's count index (docs/adrs/5255-persistent-count-index.md
//! decisions 5 and 8 and the writer-scope amendment): with the build on,
//! `didx` active and the `rewrite-record` ceiling at 2, an erasure rewrite of
//! a compacted logs output builds the index over the rows it keeps, PUTs it
//! `CreateIfAbsent` before its record, and the record names it in field 12 at
//! version 2. A gate that says no publishes the record at version 1 without
//! it and the rewrite completes; the deadline is checked again after the
//! index PUT; the loser of a record race names and deletes nothing.
//!
//! The index is read back through the codec's own reader
//! (`ravel_codec::didx`), the one `ravel_query::count_index_read` is built
//! on: `ravel-query` depends on this crate, so its reader cannot be called
//! from here.

use std::sync::Mutex;

use ravel_catalog::compat::{FAMILY_COMPACTION_RECORD, FAMILY_DIDX, FAMILY_REWRITE_RECORD};
use ravel_codec::didx::{
    CONTAINER_VERSION_1, COUNT_INDEX_KIND, CountIndexBinding, TailRead, parse_tail,
};
use ravel_logseg::columns::ColumnSelection;
use ravel_logseg::tokenizer::for_each_token;
use ravel_proto::commit::v1::{ErasurePredicateMatcher, ErasureRequest, RewriteRecord};
use ravel_proto::sys::v1 as sysproto;

use super::count_index::{PROBE_CAP, PROBE_PART_BLOCK, built, probe_config, probe_inputs};
use super::*;
use crate::compat_policy::test_support::{ManualClock, T0, family, policy, write_compat};
use crate::erasure_rewrite::{
    ErasureAbandon, ErasureRewriteOutcome, PendingErasureRequest, erasure_rewrite_bucket,
};
use crate::scan::MaintainMemo;
use crate::sweep::NoLeases;
use crate::{
    CountIndexPublication, CountIndexReport, MaintainCompatPolicy, NOT_PUBLISHED_DEADLINE,
    NOT_PUBLISHED_DIDX_INACTIVE, NOT_PUBLISHED_RECORD_CEILING, PublishOutcome,
};

const HOUR_NS: i64 = 3_600_000_000_000;

/// Rows of the stored-cap fixture whose body holds `error`: every ordinary
/// record, 2 inputs of 4 streams of 900 ([`probe_inputs`]). The one large
/// record holds 4-character words only.
const ERROR_ROWS: u64 = 2 * 4 * 900;

/// Rows the erasure request removes: every record of one ordinary stream in
/// both inputs, each holding `error`.
const ERASED_ROWS: u64 = 2 * 900;

/// A store that keeps every PUT and DELETE it passed on, in order, can move
/// a clock right after the `nth` PUT of a `.cidx` key is answered, and can
/// hide keys from LIST, as a record that landed after a run's planning
/// listing is hidden from it.
struct EraseStore {
    inner: MemoryStore,
    puts: Mutex<Vec<String>>,
    deletes: Mutex<Vec<String>>,
    clock_after_cidx: Mutex<Option<(usize, FixedClock, i64)>>,
    hidden: Mutex<Vec<String>>,
}

impl EraseStore {
    fn new() -> Self {
        EraseStore {
            inner: MemoryStore::new(),
            puts: Mutex::new(Vec::new()),
            deletes: Mutex::new(Vec::new()),
            clock_after_cidx: Mutex::new(None),
            hidden: Mutex::new(Vec::new()),
        }
    }

    fn take_puts(&self) -> Vec<String> {
        std::mem::take(&mut *self.puts.lock().expect("lock"))
    }

    fn take_deletes(&self) -> Vec<String> {
        std::mem::take(&mut *self.deletes.lock().expect("lock"))
    }
}

fn is_cidx_key(key: &str) -> bool {
    key.contains("/cidx/")
}

fn is_rewrite_record_key(key: &str) -> bool {
    matches!(
        keys::partition_bucket_entry(key),
        Ok(keys::BucketEntry::RewriteRecord(_))
    )
}

#[async_trait]
impl ObjectStoreBackend for EraseStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> std::result::Result<PutOutcome, StoreError> {
        self.puts.lock().expect("lock").push(key.to_string());
        let put = self.inner.put(key, data, opts).await;
        if is_cidx_key(key) {
            let mut armed = self.clock_after_cidx.lock().expect("lock");
            if let Some((nth, clock, now_ns)) = armed.as_mut() {
                *nth -= 1;
                if *nth == 0 {
                    clock.set(*now_ns);
                    *armed = None;
                }
            }
        }
        put
    }

    async fn get(&self, key: &str, range: GetRange) -> std::result::Result<GetOutcome, StoreError> {
        self.inner.get(key, range).await
    }

    async fn head(&self, key: &str) -> std::result::Result<ObjectMeta, StoreError> {
        self.inner.head(key).await
    }

    async fn list(
        &self,
        prefix: &str,
        page: Option<PageToken>,
    ) -> std::result::Result<ListPage, StoreError> {
        let mut listed = self.inner.list(prefix, page).await?;
        let hidden = self.hidden.lock().expect("lock").clone();
        listed.objects.retain(|m| !hidden.contains(&m.key));
        Ok(listed)
    }

    async fn list_delimited(&self, prefix: &str) -> std::result::Result<DelimitedList, StoreError> {
        self.inner.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> std::result::Result<(), StoreError> {
        self.inner.delete(key).await?;
        self.deletes.lock().expect("lock").push(key.to_string());
        Ok(())
    }

    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }
}

/// A policy over a `sys/compat` holding `families`, read once at [`T0`].
async fn compat(families: Vec<sysproto::CompatFamily>) -> MaintainCompatPolicy {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    write_compat(store.as_ref(), families, HOUR_NS).await;
    policy(store, ManualClock::at(T0)).await
}

/// `compaction-record` at 3 and `didx` at 1, with `rewrite-record` at
/// `rewrite`.
async fn didx_active_rewrite_at(rewrite: u32) -> MaintainCompatPolicy {
    compat(vec![
        family(FAMILY_COMPACTION_RECORD, 3),
        family(FAMILY_DIDX, 1),
        family(FAMILY_REWRITE_RECORD, rewrite),
    ])
    .await
}

/// The stored-cap fixture's config with the build on, reporting into
/// `report`, under `policy`.
fn config(report: &CountIndexReport, policy: MaintainCompatPolicy) -> CompactorConfig {
    CompactorConfig {
        compat_policy: Some(policy),
        ..probe_config(Some(PROBE_CAP), true, report)
    }
}

/// The ordinary stream the request erases: the one with the highest id, so
/// not the stream that also holds the large record.
fn victim() -> u32 {
    (0..4u32)
        .max_by_key(|s| stream_ident(*s).0)
        .expect("streams")
}

fn pending() -> Vec<PendingErasureRequest> {
    vec![PendingErasureRequest {
        request_key: "unused-in-memory-only".to_string(),
        request: ErasureRequest {
            format_version: 1,
            tenant_hash: tenant_hash().0.to_vec(),
            signal: ravel_commit::signal::to_proto(Signal::Logs) as i32,
            request_id: Uuid::from_u128(0x5268).to_string(),
            created_unix_ns: 0,
            predicate: vec![ErasurePredicateMatcher {
                key: "service.name".to_string(),
                value: format!("svc{}", victim()),
            }],
            window_start_ns: 0,
            window_end_ns: 0,
            reason: String::new(),
        },
    }]
}

/// Seeds the stored-cap fixture and compacts it under `config`, returning
/// the store with its PUT log cleared.
async fn compacted(config: &CompactorConfig) -> EraseStore {
    let store = EraseStore::new();
    seed_inputs(&store, &probe_inputs()).await;
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(Some(PROBE_PART_BLOCK)));
    let (outcome, _) = compact_logged(&store, config).await;
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(None));
    let outcome = outcome.expect("compact");
    assert!(
        matches!(outcome, CompactionOutcome::Compacted { .. }),
        "{outcome:?}"
    );
    store.take_puts();
    store
}

/// One erasure rewrite pass of the fixture's bucket under `config` on
/// `clock`.
async fn erase(
    store: &dyn ObjectStoreBackend,
    clock: &FixedClock,
    config: &CompactorConfig,
) -> ErasureRewriteOutcome {
    let mut memo = MaintainMemo::with_default_interval();
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(Some(PROBE_PART_BLOCK)));
    let outcome = erasure_rewrite_bucket(
        store,
        clock,
        config,
        &NoLeases,
        &bucket(),
        &pending(),
        &mut memo,
    )
    .await;
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(None));
    outcome.expect("erasure rewrite")
}

/// The publish of a rewrite that completed.
fn published(outcome: &ErasureRewriteOutcome) -> &PublishOutcome {
    match outcome {
        ErasureRewriteOutcome::Rewritten {
            publish,
            abandoned: None,
            ..
        } => publish,
        other => panic!("the rewrite did not complete: {other:?}"),
    }
}

/// The bucket's one rewrite record, its key and its parts' bytes.
async fn rewrite_output(store: &dyn ObjectStoreBackend) -> (String, RewriteRecord, Vec<Bytes>) {
    let listing = crate::read::list_bucket(store, &bucket())
        .await
        .expect("list");
    let [key] = listing
        .rewrite_record_keys
        .try_into()
        .expect("one rewrite record");
    let bytes = store.get(&key, GetRange::Full).await.expect("record").data;
    let record = RewriteRecord::decode(bytes.as_ref()).expect("decode");
    let mut parts = Vec::new();
    for part in &record.parts {
        let part_key = keys::reconstruct_rewrite_part_key(&record, part).expect("part key");
        parts.push(
            store
                .get(&part_key, GetRange::Full)
                .await
                .expect("part")
                .data,
        );
    }
    (key, record, parts)
}

/// Every `.cidx` key in the store.
async fn cidx_keys(store: &dyn ObjectStoreBackend) -> Vec<String> {
    list_all(store, "")
        .await
        .expect("list")
        .into_iter()
        .map(|m| m.key)
        .filter(|k| is_cidx_key(k))
        .collect()
}

/// Per block of `parts`, in part order, each body token and the rows
/// holding it: what a scan of the rewritten output counts.
fn scan(parts: &[Bytes]) -> Vec<BTreeMap<Vec<u8>, u64>> {
    let mut out = Vec::new();
    for part in parts {
        let reader = RlogReader::new(part, &RlogConfig::default()).expect("open part");
        let mut blocks = reader
            .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
            .expect("scan");
        while let Some(rows) = blocks.next_block(&part[..]).expect("block") {
            let mut block: BTreeMap<Vec<u8>, u64> = BTreeMap::new();
            for r in rows {
                let mut distinct = BTreeSet::new();
                for_each_token(&r.body, |t| {
                    distinct.insert(t.to_vec());
                });
                for t in distinct {
                    *block.entry(t).or_default() += 1;
                }
            }
            out.push(block);
        }
    }
    out
}

/// Reads the index `record` names back through the codec's reader: field
/// 12's blake3 and size are the object's, the key is the one the sweeps
/// derive from the rewrite record, OBJECTS lists the rewrite's parts in
/// part order with the blocks their bytes hold, and every term's counts
/// equal a scan of those parts, block by block. Returns the key and the
/// rows the index counts for `error`.
async fn assert_rewrite_index_reads_back(
    store: &dyn ObjectStoreBackend,
    record: &RewriteRecord,
    parts: &[Bytes],
) -> (String, u64) {
    let index = record.count_index.as_ref().expect("field 12");
    assert_eq!(
        (index.kind, index.container_version),
        (u32::from(COUNT_INDEX_KIND), u32::from(CONTAINER_VERSION_1))
    );
    let key = crate::count_index_gc::rewrite_index(record)
        .expect("key")
        .expect("named")
        .key;
    assert!(
        key.starts_with(&format!("t/{}/l/cidx/", tenant_hash().to_hex())),
        "{key}"
    );
    let bytes = store
        .get(&key, GetRange::Full)
        .await
        .expect("the index is present")
        .data;
    assert_eq!(index.size, bytes.len() as u64);
    assert_eq!(index.blake3, blake3::hash(&bytes).as_bytes().to_vec());

    let binding = CountIndexBinding {
        tenant_hash: record.tenant_hash.as_slice().try_into().expect("tenant"),
        signal: u32::try_from(record.signal).expect("signal"),
        shard: record.shard,
        ingest_hour: record.ingest_hour_bucket,
        input_set_hash: record.input_set_hash.as_slice().try_into().expect("hash"),
    };
    let tail = match parse_tail(&bytes, bytes.len() as u64, &binding).expect("tail") {
        TailRead::Parsed(tail) => tail,
        TailRead::NeedMore(range) => panic!("the whole object is given: {range:?}"),
    };
    let scanned = scan(parts);
    let blocks: Vec<u64> = parts
        .iter()
        .map(|part| {
            let reader = RlogReader::new(part, &RlogConfig::default()).expect("open part");
            let scan = reader
                .scan_blocks(
                    &Predicate::And(Vec::new()),
                    &[],
                    &ColumnSelection::fixed_only(),
                )
                .expect("scan");
            u64::from(scan.stats().blocks_total)
        })
        .collect();
    assert_eq!(blocks.iter().sum::<u64>(), scanned.len() as u64);
    assert_eq!(
        tail.objects
            .iter()
            .map(|o| (o.content_hash.to_vec(), u64::from(o.block_count)))
            .collect::<Vec<_>>(),
        record
            .parts
            .iter()
            .map(|p| p.content_hash.clone())
            .zip(blocks)
            .collect::<Vec<_>>(),
        "OBJECTS is the rewrite record's parts in part order, with their blocks"
    );
    let entries = tail.verify_whole(&bytes).expect("whole object verifies");
    assert!(!entries.is_empty());
    let mut error_rows = None;
    for entry in &entries {
        let range = tail.payload_range(entry);
        let counts = tail
            .decode_payload(&bytes[range.start as usize..range.end as usize], entry)
            .expect("payload");
        let (mut df, mut rows) = (0u64, 0u64);
        for (b, block) in scanned.iter().enumerate() {
            let want = block.get(&entry.term).copied().unwrap_or(0);
            assert_eq!(
                counts.count_at(b as u64).expect("count"),
                want,
                "term {:?} block {b}",
                String::from_utf8_lossy(&entry.term)
            );
            df += u64::from(want > 0);
            rows += want;
        }
        assert_eq!((entry.df, entry.rows_total), (df, rows));
        if entry.term == b"error" {
            error_rows = Some(entry.rows_total);
        }
    }
    (key, error_rows.expect("the index counts `error`"))
}

/// Decision 8, "Erasure rewrite": a logs output compacted with an index, then
/// an erasure request removing every row of one stream, 1,800 rows that each
/// hold `error`. The rewrite record is version 2 and its field 12 names the
/// object at the rewrite's `cidx/` key with that object's blake3 and size,
/// PUT after the rewrite's parts and before its record. The index read back
/// counts `error` in 7,200 - 1,800 = 5,400 rows, equal to a scan of the
/// rewritten parts, and every other term follows the scan block by block.
/// The superseded output's index is then deleted by the supersession sweep
/// with that output's parts and record, and the rewrite's own stays.
///
/// Rules out an index built over the rewrite's inputs (it counts the erased
/// rows, 7,200, and its OBJECTS are not the rewrite's parts), a gate that
/// asks the `compaction-record` ceiling for a rewrite (the rewrite's run
/// carries none, so no index), and a writer that PUTs the record first.
#[tokio::test]
async fn erasure_rewrite_rebuilds_index() {
    let policy = didx_active_rewrite_at(2).await;
    let compaction_report = CountIndexReport::new();
    let store = compacted(&config(&compaction_report, policy.clone())).await;
    let (compaction, _) = read_output(&store).await;
    assert_eq!(compaction.format_version, 3);
    let compaction_record_key = keys::compaction_record_key_for(&compaction).expect("key");
    let compaction_index = crate::count_index_gc::compaction_index(&compaction)
        .expect("key")
        .expect("the compaction names its index")
        .key;
    let compaction_parts: Vec<String> = compaction
        .parts
        .iter()
        .map(|p| keys::reconstruct_l1_part_key(&compaction, p).expect("part key"))
        .collect();
    assert_eq!(built(&compaction_report).abandoned, None);

    let report = CountIndexReport::new();
    let clock = FixedClock::new(sealed_now_ns());
    let outcome = erase(&store, &clock, &config(&report, policy)).await;
    assert_eq!(published(&outcome), &PublishOutcome::Published);

    let (record_key, record, parts) = rewrite_output(&store).await;
    assert_eq!(record.format_version, 2);
    assert_eq!(record.superseded_record_key, compaction_record_key);
    assert_eq!(record.drops.len(), 1);
    assert_eq!(record.drops[0].dropped_count, ERASED_ROWS);
    let (key, error_rows) = assert_rewrite_index_reads_back(&store, &record, &parts).await;
    assert_eq!(error_rows, ERROR_ROWS - ERASED_ROWS);
    assert_eq!(error_rows, 5_400);
    let input_set_hash: [u8; 32] = record.input_set_hash.as_slice().try_into().expect("hash");
    assert_eq!(
        crate::count_index_gc::output_index_key(
            &bucket(),
            &input_set_hash,
            record.count_index.as_ref().expect("field 12")
        )
        .expect("key"),
        key,
        "the key the writer PUTs is the one the sweeps derive"
    );
    let mut both = vec![compaction_index.clone(), key.clone()];
    both.sort();
    assert_eq!(cidx_keys(&store).await, both);

    let puts = store.take_puts();
    let at = |k: &str| puts.iter().position(|p| p == k).expect("PUT");
    let part_keys: Vec<String> = record
        .parts
        .iter()
        .map(|p| keys::reconstruct_rewrite_part_key(&record, p).expect("part key"))
        .collect();
    for part in &part_keys {
        assert!(at(part) < at(&key), "parts before the index: {puts:?}");
    }
    assert!(at(&key) < at(&record_key), "index before record: {puts:?}");
    assert_eq!(
        puts.iter().filter(|p| is_cidx_key(p)).count(),
        1,
        "{puts:?}"
    );
    let size = record.count_index.as_ref().expect("field 12").size;
    assert_eq!(
        report.take_publications(),
        vec![CountIndexPublication::Published {
            key: key.clone(),
            size,
            reput: false,
        }]
    );
    assert_eq!(report.count_index_abandoned(), 0);

    // No HEAD names either output, as after the refold that drops the
    // superseded entries and their index reference. The pinned-query window
    // is zeroed, so the unnamed-since marker is written and clears in one
    // pass.
    store.take_deletes();
    let sweep = CompactorConfig {
        max_query_duration_ns: 0,
        head_cache_ttl_ns: 0,
        clock_skew_allowance_ns: 0,
        ..CompactorConfig::default()
    };
    let swept = crate::sweep::sweep_shard(
        &store,
        &FixedClock::new(sealed_now_ns() + sweep.protection_horizon_ns + NS_PER_HOUR),
        &sweep,
        &NoLeases,
        &tenant_hash(),
        Signal::Logs,
        SHARD,
    )
    .await
    .expect("sweep");
    let deletes = store.take_deletes();
    // The two L0 commit records and the compaction record; the two L0 data
    // objects, the compaction's parts and its index.
    assert_eq!(
        (
            swept.superseded_records_deleted,
            swept.superseded_data_deleted
        ),
        (3, 2 + compaction_parts.len() + 1),
        "{swept:?}"
    );
    assert_eq!(
        deletes
            .iter()
            .filter(|k| is_cidx_key(k))
            .cloned()
            .collect::<Vec<_>>(),
        vec![compaction_index],
        "the superseded output's index goes, the rewrite's stays"
    );
    for gone in compaction_parts.iter().chain([&compaction_record_key]) {
        assert!(deletes.contains(gone), "{gone} not deleted: {deletes:?}");
    }
    assert_eq!(cidx_keys(&store).await, vec![key]);
    for kept in part_keys.iter().chain([&record_key]) {
        assert!(store.head(kept).await.is_ok(), "{kept} deleted");
    }
}

/// Runs the rewrite of the compacted fixture under `policy` and asserts it
/// completed with a version 1 record carrying no field 12, wrote no index
/// object, and reported `reason` exactly once.
async fn assert_rewrite_without_index(policy: MaintainCompatPolicy, reason: &'static str) {
    let store = compacted(&config(&CountIndexReport::new(), policy.clone())).await;
    let before = cidx_keys(&store).await;
    let report = CountIndexReport::new();
    let clock = FixedClock::new(sealed_now_ns());
    let outcome = erase(&store, &clock, &config(&report, policy)).await;
    assert_eq!(published(&outcome), &PublishOutcome::Published, "{reason}");

    let (_, record, _) = rewrite_output(&store).await;
    assert_eq!(record.format_version, 1, "{reason}");
    assert_eq!(record.count_index, None, "{reason}");
    assert_eq!(record.drops[0].dropped_count, ERASED_ROWS, "{reason}");
    let puts = store.take_puts();
    assert_eq!(
        puts.iter().filter(|p| is_cidx_key(p)).count(),
        0,
        "{reason}: {puts:?}"
    );
    assert_eq!(cidx_keys(&store).await, before, "{reason}");
    assert_eq!(
        report.take_publications(),
        vec![CountIndexPublication::NotPublished { reason }]
    );
    assert_eq!(built(&report).abandoned, None, "{reason}");
}

/// `didx` absent from `sys/compat` answers its baseline 0: the rewrite builds
/// its index, publishes its record at version 1 without it, and completes.
/// No index object is written by either run.
#[tokio::test]
async fn rewrite_with_didx_inactive_publishes_v1_without_index() {
    let policy = compat(vec![
        family(FAMILY_COMPACTION_RECORD, 3),
        family(FAMILY_REWRITE_RECORD, 2),
    ])
    .await;
    assert_rewrite_without_index(policy, NOT_PUBLISHED_DIDX_INACTIVE).await;
}

/// `didx` active and `compaction-record` at 3, with `rewrite-record` at 1: a
/// rewrite record naming an index would be version 2, above the ceiling, so
/// the rewrite publishes version 1 without one and completes. The
/// compaction's own index, under the `compaction-record` ceiling of 3, is
/// the only index object in the store.
///
/// Rules out a writer that sets field 12 without the `rewrite-record` gate:
/// the record's ceiling check refuses version 2 and fails the rewrite. A gate
/// that asks the `compaction-record` ceiling instead is ruled out by
/// [`erasure_rewrite_rebuilds_index`]: the rewrite's run carries no such
/// ceiling, so that gate never lets an index through.
#[tokio::test]
async fn rewrite_ceiling_1_publishes_v1_without_index() {
    let policy = didx_active_rewrite_at(1).await;
    assert_rewrite_without_index(policy, NOT_PUBLISHED_RECORD_CEILING).await;
}

/// The clock passes the rewrite's deadline after its index PUT is answered
/// and before its record PUT: no rewrite record, the pass reports the
/// rewrite's deadline outcome, and the index already PUT is left in the
/// store for the unreferenced sweep, reported `deadline`.
///
/// Rules out a rewrite that checks the deadline only before the index step
/// (it would publish a record).
#[tokio::test]
async fn rewrite_deadline_passed_after_index_put_publishes_nothing() {
    let policy = didx_active_rewrite_at(2).await;
    let store = compacted(&config(&CountIndexReport::new(), policy.clone())).await;
    let start = sealed_now_ns();
    let clock = FixedClock::new(start);
    let report = CountIndexReport::new();
    let config = config(&report, policy);
    *store.clock_after_cidx.lock().expect("lock") = Some((
        1,
        clock.clone(),
        start + config.max_compaction_lifetime_ns + 1,
    ));
    let outcome = erase(&store, &clock, &config).await;
    let ErasureRewriteOutcome::Rewritten { parts, .. } = &outcome else {
        panic!("{outcome:?}");
    };
    assert!(*parts > 1, "{outcome:?}");
    assert_eq!(
        outcome,
        ErasureRewriteOutcome::Rewritten {
            parts: *parts,
            publish: PublishOutcome::Abandoned,
            abandoned: Some(ErasureAbandon::Deadline),
            claim: None,
        }
    );
    let listing = crate::read::list_bucket(&store, &bucket())
        .await
        .expect("list");
    assert_eq!(listing.rewrite_record_keys, Vec::<String>::new());
    let puts = store.take_puts();
    assert_eq!(
        puts.iter().filter(|p| is_cidx_key(p)).count(),
        1,
        "{puts:?}"
    );
    assert_eq!(
        puts.iter().filter(|p| is_rewrite_record_key(p)).count(),
        0,
        "{puts:?}"
    );
    assert_eq!(cidx_keys(&store).await.len(), 2);
    assert_eq!(
        report.take_publications(),
        vec![CountIndexPublication::NotPublished {
            reason: NOT_PUBLISHED_DEADLINE,
        }]
    );
}

/// Two rewrites of the same request with different builder budgets write two
/// index keys. The first record wins and names its index. The second plans
/// from a listing that does not hold the winner's record, PUTs its own
/// index, loses the record PUT, converges, finds the winner's index by HEAD,
/// and deletes nothing: the one rewrite record is the winner's, byte for
/// byte, and the loser's index is left for the unreferenced sweep.
///
/// Rules out a loser that deletes its own or the winner's index, and one
/// that reports no index of its own while it PUT one.
#[tokio::test]
async fn competing_rewrites_one_record() {
    let policy = didx_active_rewrite_at(2).await;
    let store = compacted(&config(&CountIndexReport::new(), policy.clone())).await;
    let clock = FixedClock::new(sealed_now_ns());

    let winner_report = CountIndexReport::new();
    let outcome = erase(&store, &clock, &config(&winner_report, policy.clone())).await;
    assert_eq!(published(&outcome), &PublishOutcome::Published);
    let (record_key, winner, parts) = rewrite_output(&store).await;
    assert_eq!(winner.format_version, 2);
    let (winner_key, _) = assert_rewrite_index_reads_back(&store, &winner, &parts).await;
    let winner_bytes = store
        .get(&record_key, GetRange::Full)
        .await
        .expect("record")
        .data;

    store.hidden.lock().expect("lock").push(record_key.clone());
    store.take_puts();
    store.take_deletes();
    let loser_report = CountIndexReport::new();
    let loser_config = CompactorConfig {
        count_index_builder_budget_bytes: CompactorConfig::default()
            .count_index_builder_budget_bytes
            / 2,
        ..config(&loser_report, policy)
    };
    let outcome = erase(&store, &clock, &loser_config).await;
    assert_eq!(
        published(&outcome),
        &PublishOutcome::Converged { parts_repaired: 0 }
    );
    store.hidden.lock().expect("lock").clear();

    let puts = store.take_puts();
    let loser_puts: Vec<&String> = puts.iter().filter(|p| is_cidx_key(p)).collect();
    let [loser_key] = loser_puts.try_into().expect("the loser PUT one index");
    assert_ne!(*loser_key, winner_key);
    assert!(puts.contains(&record_key), "the loser tried the record");
    assert_eq!(store.take_deletes(), Vec::<String>::new());

    let (key_now, record_now, _) = rewrite_output(&store).await;
    assert_eq!(key_now, record_key);
    assert_eq!(record_now, winner);
    assert_eq!(
        store
            .get(&record_key, GetRange::Full)
            .await
            .expect("record")
            .data,
        winner_bytes
    );
    assert_eq!(
        crate::count_index_gc::rewrite_index(&record_now)
            .expect("key")
            .expect("named")
            .key,
        winner_key
    );
    assert!(store.head(&winner_key).await.is_ok());
    assert!(store.head(loser_key).await.is_ok());
    assert_eq!(cidx_keys(&store).await.len(), 3);
    assert_eq!(
        loser_report.take_publications(),
        vec![CountIndexPublication::LostRace {
            own_key: Some(loser_key.clone()),
            winner: Some((winner_key, true)),
        }]
    );
}
