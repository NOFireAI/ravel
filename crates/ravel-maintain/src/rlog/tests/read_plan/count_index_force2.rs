//! The force-2 re-encode's count index (docs/adrs/5255-persistent-count-index.md
//! decisions 6 and 8 and the writer-scope amendment): with the build on,
//! `didx` active and `compaction-record` active at 3, a force-2 re-encode of
//! a logs output that is eligible for its own reason (parts below the current
//! RLOG version) builds the index over its re-encoded parts, PUTs it
//! `CreateIfAbsent` before its superseding record, and that record names it
//! in field 12 at version 3. A gate that says no publishes the superseding
//! record at version 2 without it and the re-encode completes; the deadline is
//! checked again after the index PUT.
//!
//! The index is read back through the codec's own reader
//! (`ravel_codec::didx`), the one `ravel_query::count_index_read` is built
//! on: `ravel-query` depends on this crate, so its reader cannot be called
//! from here.

use std::sync::Mutex;

use ravel_catalog::compat::{FAMILY_COMPACTION_RECORD, FAMILY_DIDX};
use ravel_codec::count_index::CountIndexOutput;
use ravel_codec::didx::{
    CONTAINER_VERSION_1, COUNT_INDEX_KIND, CountIndexBinding, TailRead, parse_tail,
};
use ravel_logseg::columns::ColumnSelection;
use ravel_logseg::tokenizer::for_each_token;
use ravel_proto::sys::v1 as sysproto;

use super::count_index::{
    PROBE_CAP, PROBE_PART_BLOCK, PROBE_PARTS, assert_counts_follow_the_scan, built, probe_config,
    probe_inputs,
};
use super::*;
use crate::compat_policy::test_support::{ManualClock, T0, family, policy, write_compat};
use crate::rewrite::{ReencodeOutcome, reencode_compaction_parts};
use crate::sweep::NoLeases;
use crate::{
    CountIndexPublication, CountIndexReport, MaintainCompatPolicy, NOT_PUBLISHED_DEADLINE,
    NOT_PUBLISHED_DIDX_INACTIVE, NOT_PUBLISHED_RECORD_CEILING, PublishOutcome,
};

const HOUR_NS: i64 = 3_600_000_000_000;

/// The block target the re-encode writes under. The compaction it
/// supersedes writes under [`PROBE_PART_BLOCK`], so the two outputs hold
/// their rows in different blocks and an index over the superseded output
/// does not describe the re-encoded one.
const REENCODE_PART_BLOCK: usize = 2 * PROBE_PART_BLOCK;

/// Blocks the superseded compaction's [`PROBE_PARTS`] parts hold under
/// [`PROBE_PART_BLOCK`].
const PREDECESSOR_BLOCKS: u64 = 228;

/// Parts and blocks the re-encode writes under [`REENCODE_PART_BLOCK`].
const REENCODED_PARTS: usize = 3;
const REENCODED_BLOCKS: u64 = 114;

/// Terms the re-encoded output's index selects: those in at least 1/16 of
/// its blocks.
const INDEXED_TERMS: usize = 12;

/// Rows of the stored-cap fixture whose body holds `error`: every ordinary
/// record, 2 inputs of 4 streams of 900 ([`probe_inputs`]).
const ERROR_ROWS: u64 = 2 * 4 * 900;

/// A store that keeps every PUT and DELETE it passed on, in order, and can
/// move a clock right after the `nth` PUT of a `.cidx` key is answered.
struct Force2Store {
    inner: MemoryStore,
    puts: Mutex<Vec<String>>,
    deletes: Mutex<Vec<String>>,
    clock_after_cidx: Mutex<Option<(usize, FixedClock, i64)>>,
}

impl Force2Store {
    fn new() -> Self {
        Force2Store {
            inner: MemoryStore::new(),
            puts: Mutex::new(Vec::new()),
            deletes: Mutex::new(Vec::new()),
            clock_after_cidx: Mutex::new(None),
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

fn is_compaction_record_key(key: &str) -> bool {
    matches!(
        keys::partition_bucket_entry(key),
        Ok(keys::BucketEntry::CompactionRecord(_))
    )
}

#[async_trait]
impl ObjectStoreBackend for Force2Store {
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
        self.inner.list(prefix, page).await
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

/// `compaction-record` at 3 and `didx` at 1.
async fn didx_active() -> MaintainCompatPolicy {
    compat(vec![
        family(FAMILY_COMPACTION_RECORD, 3),
        family(FAMILY_DIDX, 1),
    ])
    .await
}

/// `compaction-record` at 3 with `didx` absent, which answers its baseline 0.
async fn didx_inactive() -> MaintainCompatPolicy {
    compat(vec![family(FAMILY_COMPACTION_RECORD, 3)]).await
}

/// The stored-cap fixture's config with the build on and the force-2 writer
/// switch on, reporting into `report`, under `policy`.
fn config(report: &CountIndexReport, policy: MaintainCompatPolicy) -> CompactorConfig {
    CompactorConfig {
        compat_policy: Some(policy),
        reencode_writer_enabled: true,
        ..probe_config(Some(PROBE_CAP), true, report)
    }
}

/// The bucket's compaction records, each key with its decoded record.
async fn compaction_records(store: &dyn ObjectStoreBackend) -> Vec<(String, CompactionRecord)> {
    let listing = crate::read::list_bucket(store, &bucket())
        .await
        .expect("list");
    let mut out = Vec::new();
    for key in listing.compaction_record_keys {
        let bytes = store.get(&key, GetRange::Full).await.expect("record").data;
        out.push((
            key,
            CompactionRecord::decode(bytes.as_ref()).expect("decode"),
        ));
    }
    out
}

/// The L1 part keys `record` names, in record order.
fn part_keys(record: &CompactionRecord) -> Vec<String> {
    record
        .parts
        .iter()
        .map(|p| keys::reconstruct_l1_part_key(record, p).expect("part key"))
        .collect()
}

/// The bytes of every part `record` names, in record order.
async fn part_bytes(store: &dyn ObjectStoreBackend, record: &CompactionRecord) -> Vec<Bytes> {
    let mut out = Vec::new();
    for key in part_keys(record) {
        out.push(store.get(&key, GetRange::Full).await.expect("part").data);
    }
    out
}

/// Seeds the stored-cap fixture and compacts it under `config` with the
/// block target at [`PROBE_PART_BLOCK`], then stamps the record's parts one
/// RLOG version below the current one, which makes the output eligible for
/// force 2 for its own reason. Returns the store with its PUT and DELETE
/// logs cleared, and the record's key and record as compaction wrote them.
async fn eligible(config: &CompactorConfig) -> (Force2Store, String, CompactionRecord) {
    let store = Force2Store::new();
    seed_inputs(&store, &probe_inputs()).await;
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(Some(PROBE_PART_BLOCK)));
    let (outcome, _) = compact_logged(&store, config).await;
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(None));
    let outcome = outcome.expect("compact");
    assert!(
        matches!(outcome, CompactionOutcome::Compacted { .. }),
        "{outcome:?}"
    );
    let [(key, record)] = compaction_records(&store)
        .await
        .try_into()
        .expect("one compaction record");
    let mut stamped = record.clone();
    for part in &mut stamped.parts {
        part.segment_format_version = OUTPUT_FORMAT_VERSION - 1;
    }
    store
        .inner
        .put(
            &key,
            ravel_commit::record::encode_compaction(&stamped),
            PutOptions::default(),
        )
        .await
        .expect("stamp the record below target");
    store.take_puts();
    store.take_deletes();
    (store, key, record)
}

/// One force-2 re-encode of the fixture's bucket under `config` on `clock`,
/// with the block target at [`REENCODE_PART_BLOCK`].
async fn reencode(
    store: &dyn ObjectStoreBackend,
    clock: &FixedClock,
    config: &CompactorConfig,
) -> ReencodeOutcome {
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(Some(REENCODE_PART_BLOCK)));
    let outcome = reencode_compaction_parts(store, clock, config, &bucket()).await;
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(None));
    outcome.expect("force-2 re-encode")
}

/// The record that superseded `predecessor_key` after a published re-encode,
/// with its key.
async fn superseding(
    store: &dyn ObjectStoreBackend,
    outcome: &ReencodeOutcome,
    predecessor_key: &str,
) -> (String, CompactionRecord) {
    let ReencodeOutcome::Reencoded {
        superseded_record_key,
        parts,
        publish: PublishOutcome::Published,
    } = outcome
    else {
        panic!("the re-encode did not publish: {outcome:?}");
    };
    assert_eq!(superseded_record_key, predecessor_key);
    let records = compaction_records(store).await;
    assert_eq!(records.len(), 2, "the predecessor and its successor");
    let (key, record) = records
        .into_iter()
        .find(|(k, _)| k != predecessor_key)
        .expect("the superseding record");
    assert_eq!(record.superseded_record_key, predecessor_key);
    assert_eq!(record.parts.len(), *parts);
    (key, record)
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
/// holding it: what a scan of the re-encoded output counts.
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

/// The blocks each of `parts` holds, from its own SKIP_IDX.
fn blocks_of(parts: &[Bytes]) -> Vec<u64> {
    parts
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
        .collect()
}

/// Reads the index `record` names back through the codec's reader and
/// checks it against the record, its parts' bytes and `built`, the output
/// the builder reported: field 12's blake3 and size are the object's, the
/// key is the one the sweeps derive from the record, OBJECTS lists the
/// record's parts in part order with the blocks their bytes hold, the set of
/// indexed terms is exactly the set the builder selected, and every term's
/// per-block counts equal the builder's and a scan of the parts. Returns
/// the key and the number of indexed terms.
async fn assert_index_reads_back(
    store: &dyn ObjectStoreBackend,
    record: &CompactionRecord,
    parts: &[Bytes],
    built: &CountIndexOutput,
) -> (String, usize) {
    let index = record.count_index.as_ref().expect("field 12");
    assert_eq!(
        (index.kind, index.container_version),
        (u32::from(COUNT_INDEX_KIND), u32::from(CONTAINER_VERSION_1))
    );
    let key = crate::count_index_gc::compaction_index(record)
        .expect("key")
        .expect("named")
        .key;
    assert!(
        key.starts_with(&format!("t/{}/l/cidx/", tenant_hash().to_hex())),
        "{key}"
    );
    let input_set_hash: [u8; 32] = record.input_set_hash.as_slice().try_into().expect("hash");
    assert_eq!(
        crate::count_index_gc::output_index_key(&bucket(), &input_set_hash, index).expect("key"),
        key,
        "the key the writer PUTs is the one the sweeps derive"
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
        input_set_hash,
    };
    let tail = match parse_tail(&bytes, bytes.len() as u64, &binding).expect("tail") {
        TailRead::Parsed(tail) => tail,
        TailRead::NeedMore(range) => panic!("the whole object is given: {range:?}"),
    };
    let scanned = scan(parts);
    let blocks = blocks_of(parts);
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
        "OBJECTS is the superseding record's parts in part order, with their blocks"
    );
    let entries = tail.verify_whole(&bytes).expect("whole object verifies");
    let indexed: BTreeSet<&[u8]> = entries.iter().map(|e| e.term.as_slice()).collect();
    let selected: BTreeSet<&[u8]> = built.terms.iter().map(|t| t.term.as_slice()).collect();
    assert_eq!(indexed, selected, "the index holds the builder's term set");
    assert_eq!(entries.len(), built.terms.len());
    for (entry, term) in entries.iter().zip(&built.terms) {
        let range = tail.payload_range(entry);
        let counts = tail
            .decode_payload(&bytes[range.start as usize..range.end as usize], entry)
            .expect("payload");
        assert_eq!(entry.term, term.term);
        assert_eq!((entry.df, entry.rows_total), (term.df, term.rows_total));
        assert_eq!(counts, term.counts);
        for (b, block) in scanned.iter().enumerate() {
            assert_eq!(
                counts.count_at(b as u64).expect("count"),
                block.get(&entry.term).copied().unwrap_or(0),
                "term {:?} block {b}",
                String::from_utf8_lossy(&entry.term)
            );
        }
    }
    // The builder's counts equal the scan, and its term set is exactly the
    // terms in at least 1/16 of the re-encoded blocks.
    assert_counts_follow_the_scan(built, &scanned);
    (key, entries.len())
}

/// Decision 8, `force2_reencode_builds_index_when_it_runs`: a logs output
/// compacted with its index, then stamped below the current RLOG version so
/// force 2 re-encodes it for its own reason. With the writer on and `didx`
/// active, the superseding record is version 3 and its field 12 names the
/// object at the record's `cidx/` key with that object's blake3 and size, PUT
/// after the re-encoded parts and before the record. Every indexed term's
/// per-block counts equal a scan of the re-encoded parts, and the indexed
/// term set is the one the builder selected. The superseded output's index is
/// then deleted by the supersession sweep with that output's parts and
/// record, and the successor's stays.
///
/// Rules out a re-encode that passes `CountIndexChoice::Off` (version 2, no
/// field 12); an index built over the superseded inputs as the predecessor
/// laid them out (the re-encode writes 3 parts of 114 blocks under another
/// block target, the predecessor 5 of 228, so its objects do not pair with
/// the record's parts and the record is version 2); a superseding record
/// that names the superseded output's index (no object at the key its
/// record derives); and a gate that only reads a `compaction-record`
/// ceiling (the force-2 run checks the family as a written one, so that
/// gate never lets an index through).
#[tokio::test]
async fn force2_reencode_builds_index_when_it_runs() {
    let policy = didx_active().await;
    let compaction_report = CountIndexReport::new();
    let (store, predecessor_key, predecessor) =
        eligible(&config(&compaction_report, policy.clone())).await;
    assert_eq!(predecessor.format_version, 3);
    let predecessor_index = crate::count_index_gc::compaction_index(&predecessor)
        .expect("key")
        .expect("the compaction names its index")
        .key;
    let predecessor_parts = part_keys(&predecessor);
    let predecessor_blocks: u64 = blocks_of(&part_bytes(&store, &predecessor).await)
        .iter()
        .sum();
    assert_eq!(built(&compaction_report).abandoned, None);

    let report = CountIndexReport::new();
    let clock = FixedClock::new(sealed_now_ns());
    let outcome = reencode(&store, &clock, &config(&report, policy)).await;
    let (record_key, record) = superseding(&store, &outcome, &predecessor_key).await;
    assert_eq!(record.format_version, 3);
    assert_eq!(
        record.format_version,
        ravel_commit::record::COMPACTION_COUNT_INDEX_FORMAT_VERSION
    );
    let parts = part_bytes(&store, &record).await;
    let built = built(&report);
    assert_eq!(built.abandoned, None);
    let (key, terms) = assert_index_reads_back(&store, &record, &parts, &built).await;
    assert_eq!(terms, INDEXED_TERMS);
    assert_eq!(
        built
            .terms
            .iter()
            .find(|t| t.term == b"error")
            .map(|t| t.rows_total),
        Some(ERROR_ROWS),
        "the re-encode keeps every row"
    );
    assert_ne!(key, predecessor_index);
    let reencoded_blocks = blocks_of(&parts).iter().sum::<u64>();
    assert_eq!(
        (predecessor.parts.len(), predecessor_blocks),
        (PROBE_PARTS, PREDECESSOR_BLOCKS)
    );
    assert_eq!(
        (record.parts.len(), reencoded_blocks),
        (REENCODED_PARTS, REENCODED_BLOCKS),
        "the re-encode's blocks differ from the predecessor's"
    );
    assert_eq!(built.total_blocks, reencoded_blocks);
    let mut both = vec![predecessor_index.clone(), key.clone()];
    both.sort();
    assert_eq!(cidx_keys(&store).await, both);

    let puts = store.take_puts();
    let at = |k: &str| puts.iter().position(|p| p == k).expect("PUT");
    let new_parts = part_keys(&record);
    for part in &new_parts {
        assert!(at(part) < at(&key), "parts before the index: {puts:?}");
    }
    assert!(at(&key) < at(&record_key), "index before record: {puts:?}");
    assert_eq!(
        puts.iter().filter(|p| is_cidx_key(p)).count(),
        1,
        "{puts:?}"
    );
    assert_eq!(
        puts.iter().filter(|p| is_compaction_record_key(p)).count(),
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
    // The two L0 commit records and the superseded compaction record; the
    // two L0 data objects, the superseded record's parts and its index.
    assert_eq!(
        (
            swept.superseded_records_deleted,
            swept.superseded_data_deleted
        ),
        (3, 2 + predecessor_parts.len() + 1),
        "{swept:?}"
    );
    assert_eq!(
        deletes
            .iter()
            .filter(|k| is_cidx_key(k))
            .cloned()
            .collect::<Vec<_>>(),
        vec![predecessor_index],
        "the superseded output's index goes, the successor's stays"
    );
    for gone in predecessor_parts.iter().chain([&predecessor_key]) {
        assert!(deletes.contains(gone), "{gone} not deleted: {deletes:?}");
    }
    assert_eq!(cidx_keys(&store).await, vec![key]);
    for kept in new_parts.iter().chain([&record_key]) {
        assert!(store.head(kept).await.is_ok(), "{kept} deleted");
    }
}

/// `didx` absent from `sys/compat` answers its baseline 0: the re-encode
/// builds its index, publishes its superseding record at version 2 without
/// field 12, reports `didx_inactive` exactly once, and completes. No index
/// object is written by either run.
///
/// Rules out a superseding record stamped 3 without the gate: it would carry
/// field 12 and be version 3 here.
#[tokio::test]
async fn force2_with_didx_inactive_publishes_v2_without_index() {
    let policy = didx_inactive().await;
    let (store, predecessor_key, predecessor) =
        eligible(&config(&CountIndexReport::new(), policy.clone())).await;
    assert_eq!(predecessor.format_version, 1);
    assert_eq!(predecessor.count_index, None);

    let report = CountIndexReport::new();
    let clock = FixedClock::new(sealed_now_ns());
    let outcome = reencode(&store, &clock, &config(&report, policy)).await;
    let (_, record) = superseding(&store, &outcome, &predecessor_key).await;
    assert_eq!(
        record.format_version,
        ravel_commit::record::COMPACTION_SUPERSEDING_FORMAT_VERSION
    );
    assert_eq!(record.format_version, 2);
    assert_eq!(record.count_index, None);
    assert_eq!(record.parts.len(), REENCODED_PARTS);
    let puts = store.take_puts();
    assert_eq!(
        puts.iter().filter(|p| is_cidx_key(p)).count(),
        0,
        "{puts:?}"
    );
    assert_eq!(
        puts.iter().filter(|p| is_compaction_record_key(p)).count(),
        1,
        "{puts:?}"
    );
    assert_eq!(cidx_keys(&store).await, Vec::<String>::new());
    assert_eq!(
        report.take_publications(),
        vec![CountIndexPublication::NotPublished {
            reason: NOT_PUBLISHED_DIDX_INACTIVE,
        }]
    );
    assert_eq!(built(&report).abandoned, None);
}

/// `compaction-record` active at 2 with `didx` at 1: the force-2 run checks
/// `compaction-record` as a written family, so the gate bounds a record that
/// names an index by that family's active version, 2, below the 3 such a
/// record needs. The re-encode builds its index, publishes its superseding
/// record at version 2 without field 12, PUTs no index, reports
/// `record_ceiling` exactly once, and completes.
///
/// `compat activate` cannot reach this state: it refuses `didx` 1 until
/// `compaction-record` is active at 3 (ADR-5255 decision 6). The policy
/// reads it without refusing, so the gate is the only bound left.
///
/// Rules out a gate that falls back to version 3 when the run has no
/// `compaction-record` ceiling, and one that compares the family's version
/// with 2 rather than with the version the record would be stamped at: each
/// lets the index through and publishes a version 3 record here. The
/// predecessor is compacted with `didx` inactive, so compaction's own pass
/// through the same gate leaves it at version 1 under either wrong gate, and
/// only the re-encode's record tells them apart.
#[tokio::test]
async fn force2_with_compaction_record_2_publishes_v2_without_index() {
    let (store, predecessor_key, predecessor) =
        eligible(&config(&CountIndexReport::new(), didx_inactive().await)).await;
    let policy = compat(vec![
        family(FAMILY_COMPACTION_RECORD, 2),
        family(FAMILY_DIDX, 1),
    ])
    .await;
    assert_eq!(predecessor.format_version, 1);
    assert_eq!(predecessor.count_index, None);

    let report = CountIndexReport::new();
    let clock = FixedClock::new(sealed_now_ns());
    let outcome = reencode(&store, &clock, &config(&report, policy)).await;
    let (_, record) = superseding(&store, &outcome, &predecessor_key).await;
    assert_eq!(
        record.format_version,
        ravel_commit::record::COMPACTION_SUPERSEDING_FORMAT_VERSION
    );
    assert_eq!(record.format_version, 2);
    assert_eq!(record.count_index, None);
    assert_eq!(record.parts.len(), REENCODED_PARTS);
    let puts = store.take_puts();
    assert_eq!(
        puts.iter().filter(|p| is_cidx_key(p)).count(),
        0,
        "{puts:?}"
    );
    assert_eq!(
        puts.iter().filter(|p| is_compaction_record_key(p)).count(),
        1,
        "{puts:?}"
    );
    assert_eq!(cidx_keys(&store).await, Vec::<String>::new());
    assert_eq!(
        report.take_publications(),
        vec![CountIndexPublication::NotPublished {
            reason: NOT_PUBLISHED_RECORD_CEILING,
        }]
    );
    assert_eq!(built(&report).abandoned, None);
}

/// The clock passes the re-encode's deadline after its index PUT is answered
/// and before its record PUT: the re-encode reports an abandoned publish, no
/// superseding record exists, and the index already PUT is left in the store
/// for the unreferenced sweep, reported `deadline`.
///
/// Rules out a re-encode that checks the deadline only before the index step
/// (it would publish a record).
#[tokio::test]
async fn force2_deadline_passed_after_index_put_publishes_nothing() {
    let policy = didx_active().await;
    let (store, predecessor_key, _) =
        eligible(&config(&CountIndexReport::new(), policy.clone())).await;
    let start = sealed_now_ns();
    let clock = FixedClock::new(start);
    let report = CountIndexReport::new();
    let config = config(&report, policy);
    *store.clock_after_cidx.lock().expect("lock") = Some((
        1,
        clock.clone(),
        start + config.max_compaction_lifetime_ns + 1,
    ));
    let outcome = reencode(&store, &clock, &config).await;
    assert_eq!(
        outcome,
        ReencodeOutcome::Reencoded {
            superseded_record_key: predecessor_key.clone(),
            parts: REENCODED_PARTS,
            publish: PublishOutcome::Abandoned,
        }
    );
    let records = compaction_records(&store).await;
    assert_eq!(
        records.into_iter().map(|(k, _)| k).collect::<Vec<_>>(),
        vec![predecessor_key],
        "no superseding record"
    );
    let puts = store.take_puts();
    assert_eq!(
        puts.iter().filter(|p| is_cidx_key(p)).count(),
        1,
        "{puts:?}"
    );
    assert_eq!(
        puts.iter().filter(|p| is_compaction_record_key(p)).count(),
        0,
        "{puts:?}"
    );
    // The predecessor's index and the abandoned run's.
    assert_eq!(cidx_keys(&store).await.len(), 2);
    assert_eq!(
        report.take_publications(),
        vec![CountIndexPublication::NotPublished {
            reason: NOT_PUBLISHED_DEADLINE,
        }]
    );
}
