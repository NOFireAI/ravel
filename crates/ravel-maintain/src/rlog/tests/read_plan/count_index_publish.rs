//! Publication of the count index (docs/adrs/5255-persistent-count-index.md
//! decisions 5 to 7 and the writer-scope amendment): with the build on and
//! `didx` active, compaction PUTs the index `CreateIfAbsent` before its
//! record, which names it in field 12 at version 3; every gate that says no
//! publishes the record without it, at version 1, and the compaction
//! completes; a key that already exists is HEAD-checked after the record,
//! and a failed HEAD or re-PUT is reported as not confirmed; the deadline is
//! checked again after the index step, whether its PUT succeeded, failed or
//! never ran; the loser of a record race leaves its own index to the
//! unreferenced sweep; a sizing pass or an encode over the budget left
//! abandons the index; the index's requests are counted under their own
//! ledger phase; and `maintain migrate`'s republish goes through the same
//! path.
//!
//! The index is read back through the codec's own reader
//! (`ravel_codec::didx`), the one `ravel_query::count_index_read` is built
//! on: `ravel-query` depends on this crate, so its reader cannot be called
//! from here.

use std::sync::Mutex;

use ravel_catalog::compat::{FAMILY_COMPACTION_RECORD, FAMILY_DIDX};
use ravel_codec::count_index::CountIndexOutput;
use ravel_codec::didx::{
    CONTAINER_VERSION_1, COUNT_INDEX_KIND, CountIndexBinding, CoveredObject, TailRead,
    encode_working_bytes, parse_tail,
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
    CountIndexPublication, CountIndexReport, MaintainCompatPolicy, NOT_CONFIRMED_HEAD_FAILED,
    NOT_CONFIRMED_REPUT_FAILED, NOT_PUBLISHED_DEADLINE, NOT_PUBLISHED_DIDX_INACTIVE,
    NOT_PUBLISHED_DIDX_REFUSED, NOT_PUBLISHED_NO_POLICY, NOT_PUBLISHED_PUT_FAILED,
    NOT_PUBLISHED_RECORD_CEILING, PhaseRequests, PublishOutcome,
};

const HOUR_NS: i64 = 3_600_000_000_000;

/// A store that keeps every PUT and DELETE it passed on, in order, can
/// delete one key right after the first compaction record PUT is answered,
/// and can move a clock right after a chosen PUT is answered.
pub(super) struct OrderStore<S> {
    inner: S,
    puts: Mutex<Vec<String>>,
    deletes: Mutex<Vec<String>>,
    delete_after_record: Mutex<Option<String>>,
    clock_after: Mutex<Option<ClockHook>>,
}

/// Sets `clock` to `now_ns` once the `nth` PUT (from 1) of a key `matches`
/// accepts has been answered.
struct ClockHook {
    matches: fn(&str) -> bool,
    nth: usize,
    clock: FixedClock,
    now_ns: i64,
}

impl<S> OrderStore<S> {
    pub(super) fn new(inner: S) -> Self {
        OrderStore {
            inner,
            puts: Mutex::new(Vec::new()),
            deletes: Mutex::new(Vec::new()),
            delete_after_record: Mutex::new(None),
            clock_after: Mutex::new(None),
        }
    }

    pub(super) fn puts(&self) -> Vec<String> {
        self.puts.lock().expect("lock").clone()
    }

    fn take_puts(&self) -> Vec<String> {
        std::mem::take(&mut *self.puts.lock().expect("lock"))
    }

    fn take_deletes(&self) -> Vec<String> {
        std::mem::take(&mut *self.deletes.lock().expect("lock"))
    }
}

pub(super) fn is_record_key(key: &str) -> bool {
    matches!(
        keys::partition_bucket_entry(key),
        Ok(keys::BucketEntry::CompactionRecord(_))
    )
}

pub(super) fn is_cidx_key(key: &str) -> bool {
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
        {
            let mut armed = self.clock_after.lock().expect("lock");
            if let Some(hook) = armed.as_mut()
                && (hook.matches)(key)
            {
                hook.nth -= 1;
                if hook.nth == 0 {
                    hook.clock.set(hook.now_ns);
                    *armed = None;
                }
            }
        }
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
pub(super) async fn compat(families: Vec<sysproto::CompatFamily>) -> MaintainCompatPolicy {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    write_compat(store.as_ref(), families, HOUR_NS).await;
    policy(store, ManualClock::at(T0)).await
}

/// `compaction-record` active at 3 and `didx` at 1: the state ADR-5255
/// decision 6's activation order ends in.
pub(super) async fn didx_active() -> MaintainCompatPolicy {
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
pub(super) async fn cidx_keys(store: &dyn ObjectStoreBackend) -> Vec<String> {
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

/// The block count of each object the index `record` names lists in OBJECTS,
/// in part order; empty when `record` names no index.
pub(super) async fn listed_blocks(
    store: &dyn ObjectStoreBackend,
    record: &CompactionRecord,
) -> Vec<u64> {
    let Some(target) = crate::count_index_gc::compaction_index(record).expect("key") else {
        return Vec::new();
    };
    let bytes = store
        .get(&target.key, GetRange::Full)
        .await
        .expect("the index is present")
        .data;
    match parse_tail(&bytes, bytes.len() as u64, &binding_of(record)).expect("tail") {
        TailRead::Parsed(tail) => tail
            .objects
            .iter()
            .map(|o| u64::from(o.block_count))
            .collect(),
        TailRead::NeedMore(range) => panic!("the whole object is given: {range:?}"),
    }
}

/// Reads the index `record` names back through the codec's reader and
/// checks it against the record, the published parts and `built`, the
/// output the builder reported: field 12's blake3 and size are the object's,
/// the key is the tenant-scoped one the sweeps derive, OBJECTS lists every
/// part's content hash with the blocks its bytes hold, and every term
/// decodes to the builder's counts, which equal a scan of the parts. Returns
/// the key.
pub(super) async fn assert_index_reads_back(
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
    assert_eq!(
        run.report.count_index,
        PhaseRequests {
            requests: 1,
            wire_bytes_received: 0,
            wire_bytes_sent: size,
        }
    );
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
/// `encode_working_bytes` of the index's exact size, plus the DICT blocks'
/// zstd context, against the builder budget less the bytes held beside it (the finished output and its OBJECTS
/// list). The budget the encode is charged to is set to exactly the held
/// bytes plus the bytes needed: the index is published. One byte less and it
/// is abandoned as `encode_budget`, counted as abandoned, nothing is PUT
/// under `cidx/`, and the record is version 1. The build keeps the default
/// budget in every run, so the three runs build the same output.
///
/// Rules out a check that compares the needed bytes with the whole budget:
/// with one byte less it would still find `held + needed - 1 >= needed` and
/// publish.
#[tokio::test]
async fn encode_over_budget_abandons_index() {
    let policy = didx_active().await;
    let sizing = seeded().await;
    let report = CountIndexReport::new();
    compact_on(&sizing, &config(&report, Some(policy.clone()))).await;
    let (held, needed) = report.encode_charge().expect("the encode was charged");
    let out = built(&report);
    assert!(
        held > (PROBE_PARTS * std::mem::size_of::<CoveredObject>()) as u64,
        "held is the output and its OBJECTS list: {held}"
    );
    let (record, _) = read_output(&sizing).await;
    let size = record.count_index.as_ref().expect("field 12").size;
    assert_eq!(
        needed,
        encode_working_bytes(size, out.total_blocks) + crate::publish::DICT_ZSTD_CONTEXT_BYTES
    );
    report.take_outputs();
    report.take_publications();

    report.override_encode_budget(held + needed);
    let fits = seeded().await;
    compact_on(&fits, &config(&report, Some(policy.clone()))).await;
    assert_eq!(report.encode_charge(), Some((held, needed)));
    assert_eq!(read_output(&fits).await.0.format_version, 3);
    assert_eq!(cidx_keys(&fits).await.len(), 1);
    assert!(matches!(
        report.take_publications().as_slice(),
        [CountIndexPublication::Published { reput: false, .. }]
    ));
    assert_eq!(report.count_index_abandoned(), 0);
    report.take_outputs();

    report.override_encode_budget(held + needed - 1);
    let over = seeded().await;
    let (_, run) = compact_on(&over, &config(&report, Some(policy))).await;
    assert_eq!(report.encode_charge(), Some((held, needed)));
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
    assert_eq!(run.report.count_index, PhaseRequests::default());
    let line = run.line("count index abandoned: its encode would pass the builder budget");
    assert!(line.contains(&format!("needed_bytes={needed}")), "{line}");
    assert!(line.contains(&format!("held_bytes={held}")), "{line}");
    assert!(
        line.contains(&format!("left_bytes={}", needed - 1)),
        "{line}"
    );
}

/// Re-records every input of the seeded bucket one RLOG version below the
/// current one, so `maintain migrate` rewrites it; returns the current
/// version.
async fn recorded_below_current(store: &dyn ObjectStoreBackend) -> u32 {
    let current = u32::from(ravel_logseg::footer::WriteVersion::CURRENT.number());
    let commit_keys = crate::read::list_bucket(store, &bucket())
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
    current
}

/// `maintain migrate`'s republish shares compaction's publish path: with the
/// build on and `didx` active, migrating inputs recorded one RLOG version
/// below the current one publishes a version 3 record naming an index whose
/// counts equal a scan of the parts.
#[tokio::test]
async fn migrate_republish_publishes_index() {
    let store = seeded().await;
    let current = recorded_below_current(&store).await;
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

fn is_part_key(key: &str) -> bool {
    !is_cidx_key(key) && !is_record_key(key)
}

/// Compacts the seeded bucket on `store` under `config`, with the clock
/// moved past `max_compaction_lifetime` once the `nth` PUT of a key `matches`
/// accepts has been answered.
async fn compact_past_deadline_after<S: ObjectStoreBackend>(
    store: &OrderStore<S>,
    config: &CompactorConfig,
    matches: fn(&str) -> bool,
    nth: usize,
) -> CompactionOutcome {
    let start = sealed_now_ns();
    let clock = FixedClock::new(start);
    *store.clock_after.lock().expect("lock") = Some(ClockHook {
        matches,
        nth,
        clock: clock.clone(),
        now_ns: start + config.max_compaction_lifetime_ns + 1,
    });
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(Some(PROBE_PART_BLOCK)));
    let outcome = compact_bucket(store, &clock, config, &bucket()).await;
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(None));
    assert!(store.clock_after.lock().expect("lock").is_none(), "fired");
    outcome.expect("compact")
}

/// Every key the store holds, by kind: compaction records, `.cidx` objects.
async fn records_and_indexes(store: &dyn ObjectStoreBackend) -> (usize, usize) {
    let all = list_all(store, "").await.expect("list");
    (
        all.iter().filter(|m| is_record_key(&m.key)).count(),
        all.iter().filter(|m| is_cidx_key(&m.key)).count(),
    )
}

/// The `max_compaction_lifetime` deadline is checked again after the index
/// is PUT and before the record PUT. A run whose clock passes the deadline
/// between the two publishes no record and has the outcome of a run that
/// passed it before the first check (after its last part PUT): the parts and
/// the index it PUT stay, for the unreferenced sweep, and the report says
/// `deadline`.
///
/// Rules out a deadline check left only before the index staging: that run
/// would publish a version 3 record.
#[tokio::test]
async fn deadline_passed_after_index_put_publishes_nothing() {
    let policy = didx_active().await;
    let before_report = CountIndexReport::new();
    let before_store = seeded().await;
    let before = compact_past_deadline_after(
        &before_store,
        &config(&before_report, Some(policy.clone())),
        is_part_key,
        PROBE_PARTS,
    )
    .await;
    assert_eq!(
        before,
        CompactionOutcome::Compacted {
            parts: PROBE_PARTS,
            publish: PublishOutcome::Abandoned,
        }
    );
    assert_eq!(records_and_indexes(&before_store).await, (0, 0));
    assert_eq!(before_report.take_publications(), Vec::new());

    let report = CountIndexReport::new();
    let store = seeded().await;
    store.take_puts();
    let outcome =
        compact_past_deadline_after(&store, &config(&report, Some(policy)), is_cidx_key, 1).await;
    assert_eq!(outcome, before);
    assert_eq!(records_and_indexes(&store).await, (0, 1));
    let puts = store.puts();
    assert_eq!(puts.len(), PROBE_PARTS + 1, "parts and the index: {puts:?}");
    assert_eq!(puts.iter().filter(|p| is_record_key(p)).count(), 0);
    assert_eq!(
        report.take_publications(),
        vec![CountIndexPublication::NotPublished {
            reason: NOT_PUBLISHED_DEADLINE
        }]
    );
}

/// The outcome of a run of the fixture whose clock passes the deadline after
/// its last part PUT, before the first deadline check.
async fn abandoned_before_the_first_check(policy: &MaintainCompatPolicy) -> CompactionOutcome {
    let report = CountIndexReport::new();
    let store = seeded().await;
    let outcome = compact_past_deadline_after(
        &store,
        &config(&report, Some(policy.clone())),
        is_part_key,
        PROBE_PARTS,
    )
    .await;
    assert_eq!(
        outcome,
        CompactionOutcome::Compacted {
            parts: PROBE_PARTS,
            publish: PublishOutcome::Abandoned,
        }
    );
    assert_eq!(records_and_indexes(&store).await, (0, 0));
    outcome
}

/// The deadline is checked again before the record PUT when the index PUT
/// failed, the path whose retries spend the most time: the `.cidx` PUT fails
/// and the clock passes the deadline during it. No record is published, the
/// outcome is that of a run past the deadline at the first check, nothing is
/// left under `cidx/`, and the report says `put_failed` only, not
/// `deadline`, as no index was PUT.
///
/// Rules out the recheck left inside the branch of a staged index: that run
/// publishes a version 1 record.
#[tokio::test]
async fn deadline_passed_after_failed_index_put_publishes_nothing() {
    let policy = didx_active().await;
    let before = abandoned_before_the_first_check(&policy).await;

    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::Put, ScriptedFault::Transient("cidx put".into()))
            .with_key_contains("/cidx/")
            .with_occurrence(Occurrence::Nth(1)),
    );
    let store = OrderStore::new(FaultStore::new(MemoryStore::new(), plan));
    seed_inputs(&store, &probe_inputs()).await;
    store.take_puts();
    let report = CountIndexReport::new();
    let outcome =
        compact_past_deadline_after(&store, &config(&report, Some(policy)), is_cidx_key, 1).await;
    assert_eq!(store.inner.fault_count(Op::Put, FaultKind::Transient), 1);
    assert_eq!(outcome, before);
    assert_eq!(records_and_indexes(&store).await, (0, 0));
    let puts = store.puts();
    assert_eq!(puts.len(), PROBE_PARTS + 1, "parts and the index: {puts:?}");
    assert_eq!(puts.iter().filter(|p| is_record_key(p)).count(), 0);
    assert_eq!(
        report.take_publications(),
        vec![CountIndexPublication::NotPublished {
            reason: NOT_PUBLISHED_PUT_FAILED
        }]
    );
}

/// The deadline is checked again before the record PUT when the encode was
/// refused as over the budget: the clock passes the deadline as the encode
/// is charged. No record is published, the outcome is that of a run past the
/// deadline at the first check, nothing is PUT under `cidx/`, and the report
/// says `encode_budget` only.
///
/// Rules out the recheck left inside the branch of a staged index: that run
/// publishes a version 1 record.
#[tokio::test]
async fn deadline_passed_after_refused_encode_publishes_nothing() {
    let policy = didx_active().await;
    let before = abandoned_before_the_first_check(&policy).await;

    let report = CountIndexReport::new();
    compact_on(&seeded().await, &config(&report, Some(policy.clone()))).await;
    let (held, needed) = report.encode_charge().expect("the encode was charged");
    report.take_outputs();
    report.take_publications();

    report.override_encode_budget(held + needed - 1);
    let start = sealed_now_ns();
    let clock = FixedClock::new(start);
    let config = config(&report, Some(policy));
    report.set_clock_at_encode_charge(clock.clone(), start + config.max_compaction_lifetime_ns + 1);
    let store = seeded().await;
    store.take_puts();
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(Some(PROBE_PART_BLOCK)));
    let outcome = compact_bucket(&store, &clock, &config, &bucket()).await;
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(None));
    assert_eq!(
        clock.now_ns(),
        start + config.max_compaction_lifetime_ns + 1
    );
    assert_eq!(outcome.expect("compact"), before);
    assert_eq!(records_and_indexes(&store).await, (0, 0));
    let puts = store.puts();
    assert_eq!(puts.len(), PROBE_PARTS, "the parts only: {puts:?}");
    assert_eq!(
        report.take_publications(),
        vec![CountIndexPublication::NotPublished {
            reason: "encode_budget"
        }]
    );
    assert_eq!(report.count_index_abandoned(), 1);
}

/// Decision 7, "Memory budget": the sizing pass is charged
/// `sizing_working_bytes` against the builder budget less the held bytes
/// before it runs. At exactly held plus that charge it runs and the encode
/// is charged; one byte less and the index is abandoned as `encode_budget`
/// with no sizing pass run and no encode charged, nothing under `cidx/`, a
/// version 1 record and its log line.
///
/// Rules out a sizing pass run before its charge is checked (one pass runs
/// at one byte less), no sizing charge (the encode is charged at one byte
/// less) and a sizing check against the whole budget (it passes at one byte
/// less).
#[tokio::test]
async fn sizing_pass_is_charged_before_it_runs() {
    let policy = didx_active().await;
    let report = CountIndexReport::new();
    compact_on(&seeded().await, &config(&report, Some(policy.clone()))).await;
    let (held, sizing) = report.sizing_charge().expect("the sizing pass was charged");
    let (encode_held, needed) = report.encode_charge().expect("the encode was charged");
    assert_eq!(encode_held, held);
    assert!(sizing <= needed, "{sizing} > {needed}");
    assert!(
        sizing > crate::publish::DICT_ZSTD_CONTEXT_BYTES,
        "the scratch and the tables are charged: {sizing}"
    );

    let fits = CountIndexReport::new();
    fits.override_encode_budget(held + sizing);
    compact_on(&seeded().await, &config(&fits, Some(policy.clone()))).await;
    assert_eq!(fits.sizing_charge(), Some((held, sizing)));
    assert_eq!(fits.sizing_passes(), 1);
    assert_eq!(fits.encode_charge(), Some((held, needed)));

    let over = CountIndexReport::new();
    over.override_encode_budget(held + sizing - 1);
    let store = seeded().await;
    let (_, run) = compact_on(&store, &config(&over, Some(policy))).await;
    assert_eq!(over.sizing_charge(), Some((held, sizing)));
    assert_eq!(over.sizing_passes(), 0);
    assert_eq!(over.encode_charge(), None);
    let (record, _) = read_output(&store).await;
    assert_eq!(record.format_version, 1);
    assert_eq!(cidx_keys(&store).await, Vec::<String>::new());
    assert_eq!(
        over.take_publications(),
        vec![CountIndexPublication::NotPublished {
            reason: "encode_budget"
        }]
    );
    assert_eq!(over.count_index_abandoned(), 1);
    let line = run.line("count index abandoned: sizing its encode would pass the builder budget");
    assert!(line.contains(&format!("sizing_bytes={sizing}")), "{line}");
    assert!(
        line.contains(&format!("left_bytes={}", sizing - 1)),
        "{line}"
    );
}

/// `maintain migrate`'s republish, a record with no predecessor published
/// through `publish_identities_with_conservation`, takes the same second deadline
/// check: past it after the index PUT, the migration publishes nothing and
/// leaves the index.
#[tokio::test]
async fn migrate_deadline_passed_after_index_put_publishes_nothing() {
    let store = seeded().await;
    let current = recorded_below_current(&store).await;
    let report = CountIndexReport::new();
    let config = config(&report, Some(didx_active().await));
    let start = sealed_now_ns();
    let clock = FixedClock::new(start);
    *store.clock_after.lock().expect("lock") = Some(ClockHook {
        matches: is_cidx_key,
        nth: 1,
        clock: clock.clone(),
        now_ns: start + config.max_compaction_lifetime_ns + 1,
    });
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(Some(PROBE_PART_BLOCK)));
    let outcome = crate::migrate_bucket_format(&store, &clock, &config, &bucket(), current).await;
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(None));
    assert!(store.clock_after.lock().expect("lock").is_none(), "fired");
    assert!(
        matches!(
            outcome.expect("migrate"),
            crate::MigrateOutcome::Rewritten {
                publish: PublishOutcome::Abandoned,
                ..
            }
        ),
        "migrate abandoned"
    );
    assert_eq!(records_and_indexes(&store).await, (0, 1));
    assert_eq!(
        report.take_publications(),
        vec![CountIndexPublication::NotPublished {
            reason: NOT_PUBLISHED_DEADLINE
        }]
    );
}

/// The index's PUT, its HEAD after the record and its re-PUT are charged to
/// [`crate::RequestPhase::CountIndex`], not to the part PUTs or the record's
/// publish phase, and the run's request and latency lines carry the phase.
/// The index key exists, so its PUT answers `AlreadyExists`, and the key is
/// deleted before the HEAD, so the re-PUT runs.
///
/// Rules out charging any of the three to `part_put` (5 requests there) or
/// to `publish` (the record PUT and its re-read only).
#[tokio::test]
async fn index_requests_are_charged_to_the_count_index_phase() {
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
    let report = CountIndexReport::new();
    let (_, run) = compact_on(&store, &config(&report, Some(policy))).await;

    let size = object.len() as u64;
    assert_eq!(
        report.take_publications(),
        vec![CountIndexPublication::Published {
            key: key.clone(),
            size,
            reput: true,
        }]
    );
    assert_eq!(
        run.report.count_index,
        PhaseRequests {
            requests: 3,
            wire_bytes_received: 0,
            wire_bytes_sent: 2 * size,
        }
    );
    assert_eq!(run.report.part_put.requests, PROBE_PARTS as u64);
    let (record, _) = read_output(&store).await;
    let record_key = keys::compaction_record_key_for(&record).expect("record key");
    let record_size = store.head(&record_key).await.expect("record").size;
    let rereads = u64::from(ravel_invariant::EVALUATES);
    assert_eq!(run.report.publish.requests, 1 + rereads);
    assert_eq!(run.report.publish.wire_bytes_sent, record_size);
    let requests = run.line("compaction store requests by phase");
    assert!(requests.contains("count_index_requests=3"), "{requests}");
    assert!(
        requests.contains(&format!("count_index_wire_bytes_sent={}", 2 * size)),
        "{requests}"
    );
    let latency = run.line("compaction store request latency by phase");
    assert!(
        latency.contains("count_index_timed_requests=3"),
        "{latency}"
    );
}

/// Decision 7, "Crash and competition", with the winner's index gone: the
/// loser HEADs the index the winner's record names, finds it absent and
/// reports it, names nothing (the record is the winner's, unchanged),
/// deletes nothing, and converges. Its own index stays for the sweep.
///
/// Rules out a loser that reports the winner's index present, one that
/// deletes or replaces anything to repair it, and one that fails the run.
#[tokio::test]
async fn loser_reports_the_winners_absent_index_and_converges() {
    let store = seeded().await;
    let commit_keys = crate::read::list_bucket(&store, &bucket())
        .await
        .expect("list")
        .commit_keys;
    let policy = didx_active().await;
    let winner_report = CountIndexReport::new();
    compact_on(&store, &config(&winner_report, Some(policy.clone()))).await;
    let (winner, _) = read_output(&store).await;
    let [winner_key] = cidx_keys(&store).await.try_into().expect("one index");
    store
        .delete(&winner_key)
        .await
        .expect("the winner's index goes");
    store.take_deletes();
    store.take_puts();

    let loser_report = CountIndexReport::new();
    let ledger = RequestLedger::new();
    let loser_config = CompactorConfig {
        count_index_builder_budget_bytes: CompactorConfig::default()
            .count_index_builder_budget_bytes
            / 2,
        request_ledger: Some(ledger.clone()),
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
    let [loser_key] = cidx_keys(&store).await.try_into().expect("the loser's");
    assert_ne!(loser_key, winner_key);
    assert_eq!(
        loser_report.take_publications(),
        vec![CountIndexPublication::LostRace {
            own_key: Some(loser_key.clone()),
            winner: Some((winner_key.clone(), false)),
        }]
    );
    assert_eq!(store.take_deletes(), Vec::<String>::new());
    let puts = store.take_puts();
    assert_eq!(
        puts.iter().filter(|p| is_cidx_key(p)).collect::<Vec<_>>(),
        vec![&loser_key],
        "the loser PUT only its own index"
    );
    assert_eq!(ledger.report().count_index.requests, 2, "its PUT, the HEAD");
}

/// A store of seeded inputs whose `.cidx` operations fault as `plan` says,
/// holding at `key` an abandoned run's index `object`, written past the
/// faults.
async fn faulted_with_index(
    plan: FaultPlan,
    key: &str,
    object: &Bytes,
) -> OrderStore<FaultStore<MemoryStore>> {
    let store = OrderStore::new(FaultStore::new(MemoryStore::new(), plan));
    seed_inputs(&store, &probe_inputs()).await;
    store
        .inner
        .inner()
        .put(key, object.clone(), PutOptions::default())
        .await
        .expect("an abandoned run's index");
    store
}

/// The key and bytes of the index a clean run publishes for the fixture.
async fn fixture_index(policy: &MaintainCompatPolicy) -> (String, Bytes) {
    let first = seeded().await;
    compact_on(
        &first,
        &config(&CountIndexReport::new(), Some(policy.clone())),
    )
    .await;
    let [key] = cidx_keys(&first).await.try_into().expect("one index");
    let object = first.get(&key, GetRange::Full).await.expect("index").data;
    (key, object)
}

/// Writer-scope amendment, report accuracy: the index PUT answers that the
/// key exists and the HEAD after the record fails. The record names the
/// index (version 3) and the run completes, and the report says
/// `NotConfirmed` with `head_failed`, never `Published`.
///
/// Rules out a report that marks a failed HEAD as published.
#[tokio::test]
async fn index_head_failure_after_record_reports_not_confirmed() {
    let policy = didx_active().await;
    let (key, object) = fixture_index(&policy).await;
    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::Head, ScriptedFault::Transient("cidx head".into()))
            .with_key_contains("/cidx/")
            .with_occurrence(Occurrence::Nth(1)),
    );
    let store = faulted_with_index(plan, &key, &object).await;
    let report = CountIndexReport::new();
    let (_, run) = compact_on(&store, &config(&report, Some(policy))).await;

    assert_eq!(store.inner.fault_count(Op::Head, FaultKind::Transient), 1);
    let (record, _) = read_output(&store).await;
    assert_eq!(record.format_version, 3);
    assert_eq!(
        crate::count_index_gc::compaction_index(&record)
            .expect("key")
            .expect("named")
            .key,
        key
    );
    assert_eq!(
        report.take_publications(),
        vec![CountIndexPublication::NotConfirmed {
            key: key.clone(),
            size: object.len() as u64,
            reason: NOT_CONFIRMED_HEAD_FAILED,
        }]
    );
    assert_eq!(
        store.puts().iter().filter(|p| **p == key).count(),
        1,
        "no re-PUT after a failed HEAD"
    );
    assert_eq!(run.report.count_index.requests, 2, "the PUT and the HEAD");
    let line = run.line("count index named by the compaction record and not confirmed present");
    assert!(line.contains("reason=head_failed"), "{line}");
    assert!(line.contains(&key), "{line}");
}

/// The index PUT answers that the key exists, the key is deleted before the
/// HEAD after the record, and the re-PUT fails. The record names the index
/// (version 3), the index is absent, the run completes, and the report says
/// `NotConfirmed` with `reput_failed`.
///
/// Rules out a report that counts an absent index as published.
#[tokio::test]
async fn index_reput_failure_after_record_reports_not_confirmed() {
    let policy = didx_active().await;
    let (key, object) = fixture_index(&policy).await;
    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::Put, ScriptedFault::Transient("cidx re-put".into()))
            .with_key_contains("/cidx/")
            .with_occurrence(Occurrence::Nth(2)),
    );
    let store = faulted_with_index(plan, &key, &object).await;
    *store.delete_after_record.lock().expect("lock") = Some(key.clone());
    let report = CountIndexReport::new();
    let (_, run) = compact_on(&store, &config(&report, Some(policy))).await;

    assert_eq!(store.inner.fault_count(Op::Put, FaultKind::Transient), 1);
    let (record, _) = read_output(&store).await;
    assert_eq!(record.format_version, 3);
    assert_eq!(cidx_keys(&store).await, Vec::<String>::new());
    assert_eq!(
        report.take_publications(),
        vec![CountIndexPublication::NotConfirmed {
            key: key.clone(),
            size: object.len() as u64,
            reason: NOT_CONFIRMED_REPUT_FAILED,
        }]
    );
    assert_eq!(store.puts().iter().filter(|p| **p == key).count(), 2);
    assert_eq!(run.report.count_index.requests, 3);
    let line = run.line("count index named by the compaction record and not confirmed present");
    assert!(line.contains("reason=reput_failed"), "{line}");
}

/// The re-PUT answers that the key exists again (another writer restored it
/// after the HEAD): the index is present, so the report says `Published`,
/// with `reput` false because this run's re-PUT wrote nothing.
#[tokio::test]
async fn index_reput_already_existing_is_published_without_reput() {
    let policy = didx_active().await;
    let (key, object) = fixture_index(&policy).await;
    let store = seeded().await;
    store
        .put(&key, object.clone(), PutOptions::default())
        .await
        .expect("an abandoned run's index");
    // Nothing deletes the key, and the HEAD is made to answer not-found, so
    // the re-PUT finds the key there.
    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::Head, ScriptedFault::NotFoundBlip)
            .with_key_contains("/cidx/")
            .with_occurrence(Occurrence::Nth(1)),
    );
    let faulted = OrderStore::new(FaultStore::new(store, plan));
    let report = CountIndexReport::new();
    let (_, run) = compact_on(&faulted, &config(&report, Some(policy))).await;

    assert_eq!(
        faulted.inner.fault_count(Op::Head, FaultKind::NotFoundBlip),
        1
    );
    assert_eq!(read_output(&faulted).await.0.format_version, 3);
    assert_eq!(
        report.take_publications(),
        vec![CountIndexPublication::Published {
            key,
            size: object.len() as u64,
            reput: false,
        }]
    );
    assert_eq!(run.report.count_index.requests, 3);
}

/// A part whose PUT answered that the key exists is found absent after the
/// record is published, so the run fails with `AlreadyExistsPartVanished` as
/// before; the index the record names, whose PUT also answered that the key
/// exists, is still HEAD-checked and re-PUT on that path.
///
/// Rules out a writer that returns the part error before checking the
/// index: the index would stay absent and nothing would be reported.
#[tokio::test]
async fn index_is_checked_when_a_part_fails_its_check() {
    let policy = didx_active().await;
    let first = seeded().await;
    compact_on(
        &first,
        &config(&CountIndexReport::new(), Some(policy.clone())),
    )
    .await;
    let [key] = cidx_keys(&first).await.try_into().expect("one index");
    let object = first.get(&key, GetRange::Full).await.expect("index").data;
    let (record, parts) = read_output(&first).await;
    let part_key = keys::reconstruct_l1_part_key(&record, &record.parts[0]).expect("part key");

    let store = seeded().await;
    store
        .put(&key, object.clone(), PutOptions::default())
        .await
        .expect("an abandoned run's index");
    store
        .put(&part_key, parts[0].clone(), PutOptions::default())
        .await
        .expect("an abandoned run's part");
    // One delete after the record: the part. The index is deleted through
    // the same hook by a second store wrapper below.
    *store.delete_after_record.lock().expect("lock") = Some(part_key.clone());
    let outer = OrderStore::new(store);
    *outer.delete_after_record.lock().expect("lock") = Some(key.clone());
    let report = CountIndexReport::new();
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(Some(PROBE_PART_BLOCK)));
    let (outcome, _) = compact_logged(&outer, &config(&report, Some(policy))).await;
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(None));

    match outcome {
        Err(crate::MaintainError::AlreadyExistsPartVanished { part_key: vanished }) => {
            assert_eq!(vanished, part_key)
        }
        other => panic!("expected AlreadyExistsPartVanished, got {other:?}"),
    }
    let records: Vec<String> = list_all(&outer, "")
        .await
        .expect("list")
        .into_iter()
        .map(|m| m.key)
        .filter(|k| is_record_key(k))
        .collect();
    let [record_key] = records.try_into().expect("one record");
    let published = CompactionRecord::decode(
        outer
            .get(&record_key, GetRange::Full)
            .await
            .expect("record")
            .data
            .as_ref(),
    )
    .expect("decode");
    assert_eq!(published.format_version, 3);
    assert_eq!(
        crate::count_index_gc::compaction_index(&published)
            .expect("key")
            .expect("named")
            .key,
        key
    );
    assert!(matches!(
        outer.head(&part_key).await,
        Err(StoreError::NotFound)
    ));
    assert_eq!(
        outer.get(&key, GetRange::Full).await.expect("re-PUT").data,
        object
    );
    assert_eq!(
        report.take_publications(),
        vec![CountIndexPublication::Published {
            key,
            size: object.len() as u64,
            reput: true,
        }]
    );
}
