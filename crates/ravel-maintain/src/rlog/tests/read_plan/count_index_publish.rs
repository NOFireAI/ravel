//! Publication of the count index (docs/adrs/5255-persistent-count-index.md
//! decisions 5 to 7 and the writer-scope amendment): with the build on and
//! `didx` active, compaction PUTs the index `CreateIfAbsent` before its
//! record, which names it in field 12 at version 3; every gate that says no
//! publishes the record without it, at version 1, and the compaction
//! completes; a key that already exists is HEAD-checked after the record;
//! the loser of a record race leaves its own index to the unreferenced sweep;
//! an encode over the budget left abandons the index; and `maintain
//! migrate`'s republish goes through the same path.
//!
//! The index is read back through the codec's own reader
//! (`ravel_codec::didx`), the one `ravel_query::count_index_read` is built
//! on: `ravel-query` depends on this crate, so its reader cannot be called
//! from here.

use std::sync::Mutex;

use ravel_catalog::compat::{FAMILY_COMPACTION_RECORD, FAMILY_DIDX};
use ravel_codec::count_index::CountIndexOutput;
use ravel_codec::didx::{
    CONTAINER_VERSION_1, COUNT_INDEX_KIND, CountIndexBinding, TailRead, encode_working_bytes,
    parse_tail,
};
use ravel_object_store::fault::{FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule};
use ravel_proto::commit::v1::CommitRecord;
use ravel_proto::sys::v1 as sysproto;

use super::count_index::{
    PROBE_CAP, PROBE_PART_BLOCK, PROBE_PARTS, assert_counts_follow_the_scan, blocks_per_part,
    built, probe_config, probe_inputs, scanned_counts,
};
use super::*;
use crate::compat_policy::FamilyVersions;
use crate::compat_policy::test_support::{ManualClock, T0, family, policy, write_compat};
use crate::{
    CountIndexPublication, CountIndexReport, MaintainCompatPolicy, NOT_PUBLISHED_DIDX_INACTIVE,
    NOT_PUBLISHED_DIDX_REFUSED, NOT_PUBLISHED_NO_POLICY, NOT_PUBLISHED_PUT_FAILED,
    NOT_PUBLISHED_RECORD_CEILING, PublishOutcome,
};

const HOUR_NS: i64 = 3_600_000_000_000;

/// A store that keeps every PUT and DELETE it passed on, in order, and can
/// delete one key right after the first compaction record PUT is answered.
struct OrderStore<S> {
    inner: S,
    puts: Mutex<Vec<String>>,
    deletes: Mutex<Vec<String>>,
    delete_after_record: Mutex<Option<String>>,
}

impl<S> OrderStore<S> {
    fn new(inner: S) -> Self {
        OrderStore {
            inner,
            puts: Mutex::new(Vec::new()),
            deletes: Mutex::new(Vec::new()),
            delete_after_record: Mutex::new(None),
        }
    }

    fn puts(&self) -> Vec<String> {
        self.puts.lock().expect("lock").clone()
    }

    fn take_puts(&self) -> Vec<String> {
        std::mem::take(&mut *self.puts.lock().expect("lock"))
    }

    fn take_deletes(&self) -> Vec<String> {
        std::mem::take(&mut *self.deletes.lock().expect("lock"))
    }
}

fn is_record_key(key: &str) -> bool {
    matches!(
        keys::partition_bucket_entry(key),
        Ok(keys::BucketEntry::CompactionRecord(_))
    )
}

fn is_cidx_key(key: &str) -> bool {
    key.contains("/cidx/")
}

#[async_trait]
impl<S: ObjectStoreBackend> ObjectStoreBackend for OrderStore<S> {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> std::result::Result<PutOutcome, StoreError> {
        self.puts.lock().expect("lock").push(key.to_string());
        let put = self.inner.put(key, data, opts).await;
        if put.is_ok() && is_record_key(key) {
            let armed = self.delete_after_record.lock().expect("lock").take();
            if let Some(victim) = armed {
                self.inner.delete(&victim).await.expect("hook delete");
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

/// A policy over a `sys/compat` holding `families`, on its own store, read
/// once at [`T0`] and fresh for the whole test.
async fn compat(families: Vec<sysproto::CompatFamily>) -> MaintainCompatPolicy {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    write_compat(store.as_ref(), families, HOUR_NS).await;
    policy(store, ManualClock::at(T0)).await
}

/// `compaction-record` active at 3 and `didx` at 1: the state ADR-5255
/// decision 6's activation order ends in.
async fn didx_active() -> MaintainCompatPolicy {
    compat(vec![
        family(FAMILY_COMPACTION_RECORD, 3),
        family(FAMILY_DIDX, 1),
    ])
    .await
}

/// The stored-cap fixture's config with the build on, reporting into
/// `report`, under `policy`.
fn config(report: &CountIndexReport, policy: Option<MaintainCompatPolicy>) -> CompactorConfig {
    CompactorConfig {
        compat_policy: policy,
        ..probe_config(Some(PROBE_CAP), true, report)
    }
}

/// Compacts the seeded bucket on `store` under `config` at the fixture's part
/// block target.
async fn compact_on(
    store: &dyn ObjectStoreBackend,
    config: &CompactorConfig,
) -> (CompactionOutcome, Run) {
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(Some(PROBE_PART_BLOCK)));
    let (outcome, run) = compact_logged(store, config).await;
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(None));
    let outcome = outcome.expect("compact");
    assert!(
        matches!(outcome, CompactionOutcome::Compacted { .. }),
        "{outcome:?}"
    );
    (outcome, run)
}

async fn seeded() -> OrderStore<MemoryStore> {
    let store = OrderStore::new(MemoryStore::new());
    seed_inputs(&store, &probe_inputs()).await;
    store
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

fn binding_of(record: &CompactionRecord) -> CountIndexBinding {
    CountIndexBinding {
        tenant_hash: record.tenant_hash.as_slice().try_into().expect("tenant"),
        signal: u32::try_from(record.signal).expect("signal"),
        shard: record.shard,
        ingest_hour: record.ingest_hour_bucket,
        input_set_hash: record.input_set_hash.as_slice().try_into().expect("hash"),
    }
}

/// Reads the index `record` names back through the codec's reader and
/// checks it against the record, the published parts and `built`, the
/// output the builder reported: field 12's blake3 and size are the object's,
/// the key is the tenant-scoped one the sweeps derive, OBJECTS lists every
/// part's content hash with the blocks its bytes hold, and every term
/// decodes to the builder's counts, which equal a scan of the parts. Returns
/// the key.
async fn assert_index_reads_back(
    store: &dyn ObjectStoreBackend,
    record: &CompactionRecord,
    built: &CountIndexOutput,
) -> String {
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
    let bytes = store
        .get(&key, GetRange::Full)
        .await
        .expect("the index is present")
        .data;
    assert_eq!(index.size, bytes.len() as u64);
    assert_eq!(index.blake3, blake3::hash(&bytes).as_bytes().to_vec());

    let tail = match parse_tail(&bytes, bytes.len() as u64, &binding_of(record)).expect("tail") {
        TailRead::Parsed(tail) => tail,
        TailRead::NeedMore(range) => panic!("the whole object is given: {range:?}"),
    };
    let blocks = blocks_per_part(store).await;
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
        "OBJECTS is the record's parts in part order, with their blocks"
    );
    let entries = tail.verify_whole(&bytes).expect("whole object verifies");
    assert_eq!(entries.len(), built.terms.len());
    for (entry, term) in entries.iter().zip(&built.terms) {
        let range = tail.payload_range(entry);
        let counts = tail
            .decode_payload(&bytes[range.start as usize..range.end as usize], entry)
            .expect("payload");
        assert_eq!(entry.term, term.term);
        assert_eq!((entry.df, entry.rows_total), (term.df, term.rows_total));
        assert_eq!(counts, term.counts);
    }
    assert_counts_follow_the_scan(built, &scanned_counts(store).await);
    key
}

/// Decision 5 and 7: with the build on and `didx` active at 1, the record is
/// version 3, its field 12 names the object PUT at the tenant-scoped `cidx/`
/// key with that object's blake3 and size, the index is PUT before the record,
/// and the index read back gives every term's counts equal to a scan of the
/// parts. The run PUTs exactly the 5 parts, the index and the record.
///
/// Rules out a writer that PUTs the record first (the order assertion), one
/// that names an index whose bytes differ from the object (blake3 and size),
/// and one whose ordinals are off by a part (OBJECTS and the counts).
#[tokio::test]
async fn compaction_publishes_index_with_v3_record() {
    let store = seeded().await;
    store.take_puts();
    let report = CountIndexReport::new();
    let (_, run) = compact_on(&store, &config(&report, Some(didx_active().await))).await;

    let (record, _) = read_output(&store).await;
    assert_eq!(record.format_version, 3);
    assert_eq!(record.parts.len(), PROBE_PARTS);
    let out = built(&report);
    let key = assert_index_reads_back(&store, &record, &out).await;
    assert_eq!(cidx_keys(&store).await, vec![key.clone()]);

    let puts = store.puts();
    let record_key = keys::compaction_record_key_for(&record).expect("record key");
    let at = |k: &str| puts.iter().position(|p| p == k).expect("PUT");
    assert!(at(&key) < at(&record_key), "index before record: {puts:?}");
    assert_eq!(puts.len(), PROBE_PARTS + 2, "{puts:?}");
    assert_eq!(puts.iter().filter(|p| is_cidx_key(p)).count(), 1);
    assert_eq!(puts.iter().filter(|p| is_record_key(p)).count(), 1);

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
    let line = run.line("count index published");
    assert!(line.contains(&key), "{line}");
    eprintln!(
        "largest test output: index {size} B, encode needs {} B of the {} B budget",
        encode_working_bytes(size, out.total_blocks),
        CompactorConfig::default().count_index_builder_budget_bytes
    );
}

/// Compacts the fixture under `policy` with the build on and asserts the
/// output published without an index for `reason`: no `cidx/` object, a
/// version 1 record with no field 12, the same parts the build-off run
/// publishes, the reason on the report exactly once, and its log line.
async fn assert_published_without_index(
    policy: Option<MaintainCompatPolicy>,
    reason: &'static str,
) {
    let store = seeded().await;
    let report = CountIndexReport::new();
    let (_, run) = compact_on(&store, &config(&report, policy.clone())).await;
    let (record, _) = read_output(&store).await;
    assert_eq!(record.format_version, 1, "{reason}");
    assert_eq!(record.count_index, None, "{reason}");
    assert_eq!(cidx_keys(&store).await, Vec::<String>::new(), "{reason}");
    assert_eq!(
        report.take_publications(),
        vec![CountIndexPublication::NotPublished { reason }]
    );
    assert_eq!(report.count_index_abandoned(), 0, "{reason}");
    assert!(built(&report).abandoned.is_none(), "{reason}");
    let line = run.line("count index not published");
    assert!(line.contains(&format!("reason={reason}")), "{line}");

    let off_store = seeded().await;
    let off = CompactorConfig {
        count_index_build: false,
        ..config(&CountIndexReport::new(), policy)
    };
    compact_on(&off_store, &off).await;
    assert!(
        output_of(&off_store).await == output_of(&store).await,
        "{reason}: the parts the build-off run publishes"
    );
}

/// `didx` absent from `sys/compat` answers its baseline 0: no index.
#[tokio::test]
async fn didx_inactive_publishes_without_index() {
    let policy = compat(vec![family(FAMILY_COMPACTION_RECORD, 3)]).await;
    assert_published_without_index(Some(policy), NOT_PUBLISHED_DIDX_INACTIVE).await;
}

/// A `didx` write policy refusal (here, an active version this build does
/// not write) publishes without an index and does not fail the run.
///
/// Rules out a writer that asks `didx` as one of the run's families: the
/// run would be refused before any PUT.
#[tokio::test]
async fn didx_refused_publishes_without_index() {
    let policy = didx_active().await.with_family(
        FAMILY_DIDX,
        FamilyVersions {
            writable: vec![0],
            baseline: 0,
        },
    );
    assert_published_without_index(Some(policy), NOT_PUBLISHED_DIDX_REFUSED).await;
}

/// No policy installed: nothing activates `didx`.
#[tokio::test]
async fn no_policy_publishes_without_index() {
    assert_published_without_index(None, NOT_PUBLISHED_NO_POLICY).await;
}

/// `didx` active at 1 under a `compaction-record` ceiling of 2: a record
/// naming an index would be version 3, above the ceiling.
#[tokio::test]
async fn record_ceiling_below_3_publishes_without_index() {
    let policy = compat(vec![
        family(FAMILY_COMPACTION_RECORD, 2),
        family(FAMILY_DIDX, 1),
    ])
    .await;
    assert_published_without_index(Some(policy), NOT_PUBLISHED_RECORD_CEILING).await;
}

/// Writer-scope amendment: the index key already exists, so its PUT answers
/// `AlreadyExists`; the key is deleted between the record PUT and the HEAD
/// that follows it, as the unreferenced sweep could. The writer HEADs it,
/// finds it absent and PUTs it again, so the object the record names is
/// present at the end.
///
/// Rules out a writer that trusts the `AlreadyExists` answer (the object is
/// absent at the end).
#[tokio::test]
async fn existing_index_key_is_head_verified_after_record() {
    let first = seeded().await;
    let policy = didx_active().await;
    compact_on(
        &first,
        &config(&CountIndexReport::new(), Some(policy.clone())),
    )
    .await;
    let [key] = cidx_keys(&first).await.try_into().expect("one index");
    let object = first.get(&key, GetRange::Full).await.expect("index").data;

    let store = seeded().await;
    store
        .put(&key, object.clone(), PutOptions::default())
        .await
        .expect("an abandoned run's index");
    *store.delete_after_record.lock().expect("lock") = Some(key.clone());
    store.take_puts();
    let report = CountIndexReport::new();
    compact_on(&store, &config(&report, Some(policy))).await;

    let (record, _) = read_output(&store).await;
    assert_eq!(record.format_version, 3);
    let named = assert_index_reads_back(&store, &record, &built(&report)).await;
    assert_eq!(named, key);
    assert_eq!(
        store.get(&key, GetRange::Full).await.expect("present").data,
        object
    );
    let puts = store.puts();
    assert_eq!(puts.iter().filter(|p| **p == key).count(), 2, "{puts:?}");
    assert_eq!(
        report.take_publications(),
        vec![CountIndexPublication::Published {
            key,
            size: object.len() as u64,
            reput: true,
        }]
    );
}

/// The sweep configuration of `count_index_gc`'s tests: the pinned-query
/// window zeroed, so an unnamed-since marker is written and clears in one
/// pass.
fn sweep_config() -> CompactorConfig {
    CompactorConfig {
        max_query_duration_ns: 0,
        head_cache_ttl_ns: 0,
        clock_skew_allowance_ns: 0,
        ..CompactorConfig::default()
    }
}

/// Decision 7, "Crash and competition": two publishers of the same inputs
/// with different builder budgets write two index keys. The first record
/// wins and names its index; the loser converges, HEADs the winner's index
/// and finds it, and leaves its own unreferenced. The unreferenced sweep
/// (`crash_before_record_sweeps_orphan_index`'s) then deletes exactly the
/// loser's index, and the winner's stays.
///
/// Rules out a loser that deletes the winner's index (it is absent) and one
/// that leaves no index of its own to sweep while reporting it.
#[tokio::test]
async fn competing_compactions_one_record() {
    let store = seeded().await;
    let commit_keys = crate::read::list_bucket(&store, &bucket())
        .await
        .expect("list")
        .commit_keys;
    let policy = didx_active().await;
    let winner_report = CountIndexReport::new();
    compact_on(&store, &config(&winner_report, Some(policy.clone()))).await;
    let (winner, _) = read_output(&store).await;
    let winner_key = assert_index_reads_back(&store, &winner, &built(&winner_report)).await;

    let loser_report = CountIndexReport::new();
    let loser_config = CompactorConfig {
        count_index_builder_budget_bytes: CompactorConfig::default()
            .count_index_builder_budget_bytes
            / 2,
        ..config(&loser_report, Some(policy))
    };
    let clock = FixedClock::new(sealed_now_ns());
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(Some(PROBE_PART_BLOCK)));
    let outcome = crate::rewrite::rewrite_and_publish::<RlogCodec>(
        &store,
        &clock,
        &loser_config,
        &bucket(),
        &commit_keys,
        crate::publish::conserve_exact(),
        clock.now_ns(),
    )
    .await;
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(None));
    let outcome = outcome.expect("the loser converges");
    assert_eq!(
        outcome.publish,
        PublishOutcome::Converged { parts_repaired: 0 }
    );

    let (record, _) = read_output(&store).await;
    assert_eq!(record, winner, "one record, the winner's");
    let keys_now = cidx_keys(&store).await;
    assert_eq!(keys_now.len(), 2, "{keys_now:?}");
    let loser_key = keys_now
        .iter()
        .find(|k| **k != winner_key)
        .expect("the loser's index")
        .clone();
    assert_eq!(
        loser_report.take_publications(),
        vec![CountIndexPublication::LostRace {
            own_key: Some(loser_key.clone()),
            winner: Some((winner_key.clone(), true)),
        }]
    );

    store.take_deletes();
    let now = sweep_config().unreferenced_part_age_gate_ns() + 2 * NS_PER_HOUR;
    let deleted = crate::sweep::sweep_unreferenced_parts(
        &store,
        &FixedClock::new(now),
        &sweep_config(),
        &crate::sweep::NoLeases,
        &tenant_hash(),
        Signal::Logs,
        SHARD,
    )
    .await
    .expect("sweep");
    assert_eq!(deleted, 1);
    let deletes = store.take_deletes();
    assert_eq!(
        deletes
            .iter()
            .filter(|k| !k.contains("/maint/unn/"))
            .collect::<Vec<_>>(),
        vec![&loser_key]
    );
    assert_eq!(cidx_keys(&store).await, vec![winner_key]);
}

/// A transient failure of the `.cidx` PUT publishes the record without
/// field 12 and reports `put_failed`; the run completes.
#[tokio::test]
async fn index_put_failure_publishes_without_index() {
    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::Put, ScriptedFault::Transient("cidx put".into()))
            .with_key_contains("/cidx/")
            .with_occurrence(Occurrence::Nth(1)),
    );
    let store = OrderStore::new(FaultStore::new(MemoryStore::new(), plan));
    seed_inputs(&store, &probe_inputs()).await;
    let report = CountIndexReport::new();
    let (_, run) = compact_on(&store, &config(&report, Some(didx_active().await))).await;

    assert_eq!(store.inner.fault_count(Op::Put, FaultKind::Transient), 1);
    let (record, _) = read_output(&store).await;
    assert_eq!(record.format_version, 1);
    assert_eq!(record.count_index, None);
    assert_eq!(cidx_keys(&store).await, Vec::<String>::new());
    assert_eq!(
        store.puts().iter().filter(|p| is_cidx_key(p)).count(),
        1,
        "one attempt, not retried"
    );
    assert_eq!(
        report.take_publications(),
        vec![CountIndexPublication::NotPublished {
            reason: NOT_PUBLISHED_PUT_FAILED
        }]
    );
    let line = run.line("count index not published");
    assert!(line.contains("reason=put_failed"), "{line}");
}

/// Decision 7, "Memory budget": the encode is charged
/// `encode_working_bytes` of the index's exact size against the budget left.
/// With exactly that much left the index is published; with one byte less
/// it is abandoned as `encode_budget`, counted as abandoned, nothing is
/// encoded or PUT under `cidx/`, and the record is version 1.
#[tokio::test]
async fn encode_over_budget_abandons_index() {
    let policy = didx_active().await;
    let sizing = seeded().await;
    let report = CountIndexReport::new();
    compact_on(&sizing, &config(&report, Some(policy.clone()))).await;
    let (record, _) = read_output(&sizing).await;
    let size = record.count_index.as_ref().expect("field 12").size;
    let needed = encode_working_bytes(size, built(&report).total_blocks);
    report.take_publications();

    report.limit_encode_budget(needed);
    let fits = seeded().await;
    compact_on(&fits, &config(&report, Some(policy.clone()))).await;
    assert_eq!(read_output(&fits).await.0.format_version, 3);
    assert_eq!(cidx_keys(&fits).await.len(), 1);
    report.take_outputs();
    report.take_publications();

    report.limit_encode_budget(needed - 1);
    let over = seeded().await;
    let (_, run) = compact_on(&over, &config(&report, Some(policy))).await;
    let (record, _) = read_output(&over).await;
    assert_eq!(record.format_version, 1);
    assert_eq!(record.count_index, None);
    assert_eq!(cidx_keys(&over).await, Vec::<String>::new());
    assert_eq!(
        report.take_publications(),
        vec![CountIndexPublication::NotPublished {
            reason: "encode_budget"
        }]
    );
    assert_eq!(report.count_index_abandoned(), 1);
    let line = run.line("count index abandoned: its encode would pass the builder budget");
    assert!(line.contains(&format!("needed_bytes={needed}")), "{line}");
    assert!(
        line.contains(&format!("left_bytes={}", needed - 1)),
        "{line}"
    );
}

/// `maintain migrate`'s republish shares compaction's publish path: with the
/// build on and `didx` active, migrating inputs recorded one RLOG version
/// below the current one publishes a version 3 record naming an index whose
/// counts equal a scan of the parts.
#[tokio::test]
async fn migrate_republish_publishes_index() {
    let store = seeded().await;
    let current = u32::from(ravel_logseg::footer::WriteVersion::CURRENT.number());
    let commit_keys = crate::read::list_bucket(&store, &bucket())
        .await
        .expect("list")
        .commit_keys;
    for key in &commit_keys {
        let got = store.get(key, GetRange::Full).await.expect("record").data;
        let mut record = CommitRecord::decode(got.as_ref()).expect("decode");
        assert_eq!(record.segment_format_version, current);
        record.segment_format_version = current - 1;
        store
            .put(
                key,
                Bytes::from(record.encode_to_vec()),
                PutOptions::default(),
            )
            .await
            .expect("re-record below the current version");
    }
    let report = CountIndexReport::new();
    let clock = FixedClock::new(sealed_now_ns());
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(Some(PROBE_PART_BLOCK)));
    let outcome = crate::migrate_bucket_format(
        &store,
        &clock,
        &config(&report, Some(didx_active().await)),
        &bucket(),
        current,
    )
    .await;
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(None));
    assert!(
        matches!(
            outcome.expect("migrate"),
            crate::MigrateOutcome::Rewritten {
                publish: PublishOutcome::Published,
                ..
            }
        ),
        "migrate republished"
    );
    let (record, _) = read_output(&store).await;
    assert_eq!(record.format_version, 3);
    let key = assert_index_reads_back(&store, &record, &built(&report)).await;
    assert_eq!(cidx_keys(&store).await, vec![key.clone()]);
    assert_eq!(
        report.take_publications(),
        vec![CountIndexPublication::Published {
            key,
            size: record.count_index.as_ref().expect("field 12").size,
            reput: false,
        }]
    );
}
