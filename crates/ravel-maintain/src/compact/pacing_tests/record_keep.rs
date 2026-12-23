//! Issue #5446: a unit admission deferred after its record read leaves its
//! commit records in memory, and its next attempt takes them in place of
//! reading them again, when its own planning LIST yields the same keys.
//!
//! Every attempt here runs through `compact_bucket` over a store that holds
//! each GET for [`DELAY`] on tokio's paused clock.

use std::time::Duration;

use prost::Message;
use ravel_commit::keys::BucketEntry;
use ravel_object_store::fault::{FaultKind, Rule, ScriptedFault};
use ravel_object_store::{GetRange, list_all};
use ravel_proto::commit::v1::CompactionRecord;

use super::super::tests::Captured;
use super::*;
use crate::config::{ClaimParticipant, LateCommitFence};
use crate::kept_records::kept_bytes;
use crate::request_ledger::RunLatencyReport;

/// How long the store holds each GET.
const DELAY: Duration = Duration::from_millis(7);
const DELAY_NS: u64 = 7_000_000;

/// The inputs a fixture bucket starts with.
const INPUTS: u32 = 5;

/// Takes an admission slot and returns the ticket that holds it.
type TakeSlot = Box<dyn FnOnce() -> AdmissionTicket + Send>;

/// A store that holds every GET for [`DELAY`] and records its key.
struct DelayedStore {
    inner: FaultStore<MemoryStore>,
    gets: Mutex<Vec<String>>,
    /// Run once, at the next LIST.
    at_next_list: Mutex<Option<TakeSlot>>,
    /// What [`Self::at_next_list`] returned.
    slot_taken: Mutex<Option<AdmissionTicket>>,
}

impl DelayedStore {
    fn new(plan: FaultPlan) -> Self {
        DelayedStore {
            inner: FaultStore::new(MemoryStore::new(), plan),
            gets: Mutex::new(Vec::new()),
            at_next_list: Mutex::new(None),
            slot_taken: Mutex::new(None),
        }
    }

    /// The GETs of L0 commit record keys since the last call. A build that
    /// evaluates assertions reads the published compaction record back too,
    /// and that key is not one of these.
    fn take_record_gets(&self) -> usize {
        std::mem::take(&mut *self.gets.lock().expect("gets"))
            .iter()
            .filter(|key| {
                matches!(
                    keys::partition_bucket_entry(key),
                    Ok(BucketEntry::CommitRecord(_))
                )
            })
            .count()
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for DelayedStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> std::result::Result<ravel_object_store::PutOutcome, ravel_object_store::StoreError> {
        self.inner.put(key, data, opts).await
    }
    async fn get(
        &self,
        key: &str,
        range: GetRange,
    ) -> std::result::Result<ravel_object_store::GetOutcome, ravel_object_store::StoreError> {
        self.gets.lock().expect("gets").push(key.to_string());
        tokio::time::sleep(DELAY).await;
        self.inner.get(key, range).await
    }
    async fn head(
        &self,
        key: &str,
    ) -> std::result::Result<ravel_object_store::ObjectMeta, ravel_object_store::StoreError> {
        self.inner.head(key).await
    }
    async fn list(
        &self,
        prefix: &str,
        page: Option<ravel_object_store::PageToken>,
    ) -> std::result::Result<ravel_object_store::ListPage, ravel_object_store::StoreError> {
        let take_slot = self.at_next_list.lock().expect("hook").take();
        if let Some(take_slot) = take_slot {
            *self.slot_taken.lock().expect("ticket") = Some(take_slot());
        }
        self.inner.list(prefix, page).await
    }
    async fn list_delimited(
        &self,
        prefix: &str,
    ) -> std::result::Result<ravel_object_store::DelimitedList, ravel_object_store::StoreError>
    {
        self.inner.list_delimited(prefix).await
    }
    async fn delete(&self, key: &str) -> std::result::Result<(), ravel_object_store::StoreError> {
        self.inner.delete(key).await
    }
    fn capabilities(&self) -> ravel_object_store::Capabilities {
        self.inner.capabilities()
    }
}

/// What one attempt did and what it cost.
struct Attempt {
    outcome: Result<CompactionOutcome>,
    /// GETs of L0 commit record keys, counted on the store.
    record_gets: usize,
    report: RunRequestReport,
    latency: RunLatencyReport,
}

impl Attempt {
    fn deferred(&self) -> bool {
        matches!(&self.outcome, Ok(outcome) if *outcome == ABANDONED)
    }

    fn published(&self) -> bool {
        matches!(
            self.outcome,
            Ok(CompactionOutcome::Compacted {
                publish: PublishOutcome::Published,
                ..
            })
        )
    }

    /// The attempt read `records` commit records from the store and none from
    /// memory.
    #[track_caller]
    fn assert_read(&self, records: u32) {
        assert_eq!(self.record_gets, records as usize);
        assert_eq!(self.report.record_read.requests, u64::from(records));
        assert_eq!(self.latency.record_reads_reused, 0);
        assert_eq!(self.latency.prespill.record_reads_wall_ns, DELAY_NS);
    }

    /// The attempt took `records` commit records from memory and read none.
    #[track_caller]
    fn assert_reused(&self, records: u32) {
        assert_eq!(self.record_gets, 0);
        assert_eq!(self.report.record_read.requests, 0);
        assert_eq!(self.latency.record_read.timed_requests, 0);
        assert_eq!(self.latency.record_reads_in_flight_max, 0);
        assert_eq!(self.latency.record_reads_reused, u64::from(records));
        assert_eq!(self.latency.prespill.record_reads_wall_ns, 0);
    }
}

/// One process: a store, and one pacing with admission on at one unit.
struct Process {
    store: DelayedStore,
    clock: FixedClock,
    pacing: Arc<UnitPacing>,
    ledger: RequestLedger,
    config: CompactorConfig,
}

impl Process {
    fn new() -> Self {
        Self::with_faults(FaultPlan::empty())
    }

    fn with_faults(plan: FaultPlan) -> Self {
        let clock = FixedClock::new(sealed_now_ns());
        let pacing = Arc::new(
            UnitPacing::new(Arc::new(clock.clone()))
                .with_admission(DEFAULT_ADMISSION_SAFETY_FRACTION, Some(8)),
        );
        let ledger = RequestLedger::new();
        let config = CompactorConfig {
            request_ledger: Some(ledger.clone()),
            // Small enough that the fixture writes more than one part.
            rlog_l1_part_memory_target_bytes: Some(4096),
            ..one_slot_config(&pacing)
        };
        Process {
            store: DelayedStore::new(plan),
            clock,
            pacing,
            ledger,
            config,
        }
    }

    /// A process whose bucket at [`SHARD`] holds [`INPUTS`] inputs.
    async fn seeded() -> Self {
        let process = Self::new();
        process.seed_all().await;
        process
    }

    async fn seed_all(&self) {
        for input in 0..INPUTS {
            self.seed(SHARD, input).await;
        }
    }

    /// Seed input `input` of `shard`, stamped by the store's current clock.
    async fn seed(&self, shard: u32, input: u32) {
        let records: Vec<LogRecord> = (0..40u32)
            .map(|k| record(k % 4, 1_000 + i64::from(k), &format!("in{input} k{k}")))
            .collect();
        seed_input(&self.store, shard, input, &records, RlogConfig::default()).await;
    }

    /// Delete input `input`'s commit record from the bucket at [`SHARD`].
    async fn delete_record(&self, input: u32) {
        let listing = self.listing(SHARD).await;
        let writer = format!("/{}.", writer(input));
        let key: Vec<&String> = listing
            .commit_keys
            .iter()
            .filter(|k| k.contains(&writer))
            .collect();
        assert_eq!(key.len(), 1, "{:?}", listing.commit_keys);
        self.store.delete(key[0]).await.expect("delete record");
    }

    /// The bucket's listing, classified as a planning pass under this config
    /// classifies it.
    async fn listing(&self, shard: u32) -> BucketListing {
        let bucket = logs_bucket(shard);
        let mut listing = list_bucket_with_ledger(&self.store, &bucket, None)
            .await
            .expect("list");
        if self.config.late_commit_fence == LateCommitFence::Enforce {
            listing.classify_late(bucket.late_commit_cutoff_ns(&self.config));
        }
        listing
    }

    fn take_slot(&self) -> AdmissionTicket {
        take_the_slot(&self.pacing, &self.config)
    }

    async fn attempt(&self, shard: u32) -> Attempt {
        self.store.take_record_gets();
        let outcome =
            compact_bucket(&self.store, &self.clock, &self.config, &logs_bucket(shard)).await;
        Attempt {
            outcome,
            record_gets: self.store.take_record_gets(),
            report: self.ledger.report(),
            latency: self.ledger.latency_report(),
        }
    }

    /// One attempt of the bucket at [`SHARD`] while another unit holds the
    /// slot, deferred after it read `records` records.
    async fn defer_after_reading(&self, records: u32) {
        let ticket = self.take_slot();
        let first = self.attempt(SHARD).await;
        assert!(first.deferred(), "{:?}", first.outcome);
        first.assert_read(records);
        drop(ticket);
        assert_eq!(self.held().0, 1);
    }

    /// One attempt of the bucket at [`SHARD`] that loses the slot: it is free
    /// at the pre-read check and another unit takes it during the LIST, so
    /// the attempt is deferred with its records in hand. The slot is free
    /// again when this returns.
    async fn attempt_losing_the_slot(&self) -> Attempt {
        let (pacing, config) = (Arc::clone(&self.pacing), self.config.clone());
        *self.store.at_next_list.lock().expect("hook") =
            Some(Box::new(move || take_the_slot(&pacing, &config)));
        let attempt = self.attempt(SHARD).await;
        let ticket = self.store.slot_taken.lock().expect("ticket").take();
        assert!(ticket.is_some(), "the attempt listed the bucket");
        assert!(attempt.deferred(), "{:?}", attempt.outcome);
        attempt
    }

    fn admission(&self) -> &UnitAdmission {
        self.pacing.admission.as_ref().expect("admission")
    }

    /// The entries kept and the bytes they count.
    fn held(&self) -> (usize, usize) {
        lock_kept(&self.admission().kept).held()
    }

    fn held_shards(&self) -> Vec<u32> {
        lock_kept(&self.admission().kept)
            .buckets()
            .iter()
            .map(|b| b.shard)
            .collect()
    }

    /// The published compaction record of the bucket at [`SHARD`].
    async fn compaction_record(&self) -> CompactionRecord {
        let listing = self.listing(SHARD).await;
        assert_eq!(listing.compaction_record_keys.len(), 1);
        let got = self
            .store
            .inner
            .get(&listing.compaction_record_keys[0], GetRange::Full)
            .await
            .expect("get record");
        CompactionRecord::decode(got.data.as_ref()).expect("decode record")
    }

    /// The published record names exactly `inputs`.
    async fn assert_names(&self, inputs: &[u32]) {
        let record = self.compaction_record().await;
        let mut named: Vec<String> = record.inputs.iter().map(|i| i.writer_id.clone()).collect();
        named.sort();
        let mut expected: Vec<String> = inputs.iter().map(|i| writer(*i).to_string()).collect();
        expected.sort();
        assert_eq!(named, expected);
    }

    /// Every object but the inputs' data and commit records, by key.
    async fn outputs(&self) -> std::collections::BTreeMap<String, Bytes> {
        let mut out = std::collections::BTreeMap::new();
        for meta in list_all(&self.store.inner, "").await.expect("list all") {
            let commit = matches!(
                keys::partition_bucket_entry(&meta.key),
                Ok(BucketEntry::CommitRecord(_))
            );
            if !commit && !meta.key.contains("/l0/") {
                let got = self.store.inner.get(&meta.key, GetRange::Full).await;
                out.insert(meta.key, got.expect("get").data);
            }
        }
        out
    }
}

/// The writer [`seed_input`] gives input `input`.
fn writer(input: u32) -> Uuid {
    Uuid::from_u128(u128::from(input) + 1)
}

/// The planning keys and the records of `shard`, read directly, the records in
/// a buffer with no spare capacity, as an attempt holds them.
async fn load(process: &Process, shard: u32) -> (Vec<String>, Vec<read::InputRecord>) {
    let keys = process.listing(shard).await.planning_commit_keys();
    let mut records = read::load_inputs(&process.store.inner, &logs_bucket(shard), &keys, 1)
        .await
        .expect("load");
    records.shrink_to_fit();
    (keys, records)
}

/// The figure `kept_bytes` gives the records of `shard`, read directly.
async fn bytes_of(process: &Process, shard: u32) -> usize {
    let (keys, records) = load(process, shard).await;
    kept_bytes(&keys, &records)
}

/// `reusing` wrote the compaction record and the parts, byte for byte, that
/// `reading` wrote.
async fn assert_same_objects(reusing: &Process, reading: &Process) {
    let (reused, read) = (reusing.outputs().await, reading.outputs().await);
    let parts = read.keys().filter(|k| k.contains(PART_KEY)).count();
    assert!(parts > 1, "{:?}", read.keys());
    assert!(read.keys().any(|k| k.ends_with(".cmt")));
    assert_eq!(
        reused.keys().collect::<Vec<_>>(),
        read.keys().collect::<Vec<_>>()
    );
    for (key, bytes) in &read {
        assert!(reused[key] == bytes, "{key} differs");
    }
}

/// Capture what this thread logs at `level` and up until the guard drops.
fn capture(level: tracing::Level) -> (Captured, tracing::subscriber::DefaultGuard) {
    // With one dispatcher registered, a callsite's interest is cached from
    // whichever thread reaches it first; a second, process-wide one keeps
    // interest computed across every live dispatcher instead.
    static KEEP_TWO_DISPATCHERS: std::sync::OnceLock<tracing::Dispatch> =
        std::sync::OnceLock::new();
    KEEP_TWO_DISPATCHERS
        .get_or_init(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));
    let log = Captured::default();
    let sink = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || sink.clone())
        .with_ansi(false)
        .with_max_level(level)
        .finish();
    let guard = tracing::subscriber::set_default(subscriber);
    (log, guard)
}

/// The captured lines carrying `message`, taken out of the capture.
fn take_lines(log: &Captured, message: &str) -> Vec<String> {
    let bytes = std::mem::take(&mut *log.0.lock().expect("log lock"));
    String::from_utf8_lossy(&bytes)
        .lines()
        .filter(|l| l.contains(message))
        .map(str::to_string)
        .collect()
}

/// The first attempt reads all [`INPUTS`] records and is deferred; the second,
/// with the slot free, issues no commit record GET, reports every record as
/// reused, publishes, and ends the same pre-spill steps in the same order as
/// an attempt that reads.
///
/// Fails against a reuse that does not end the `RecordReads` step.
#[tokio::test(start_paused = true)]
async fn a_deferred_units_next_attempt_reads_no_commit_record() {
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    let process = Process::seeded().await;
    process.defer_after_reading(INPUTS).await;
    assert_eq!(process.held(), (1, bytes_of(&process, SHARD).await));

    let second = process.attempt(SHARD).await;
    assert!(second.published(), "{:?}", second.outcome);
    second.assert_reused(INPUTS);
    process.assert_names(&[0, 1, 2, 3, 4]).await;
    let reusing_steps = process.ledger.prespill_steps();

    let control = Process::seeded().await;
    let direct = control.attempt(SHARD).await;
    assert!(direct.published(), "{:?}", direct.outcome);
    direct.assert_read(INPUTS);
    assert_eq!(reusing_steps, control.ledger.prespill_steps());
    assert_eq!(
        reusing_steps[..4],
        [
            PrespillStep::Listing,
            PrespillStep::Gates,
            PrespillStep::RecordReads,
            PrespillStep::AdmitAndClaim,
        ]
    );
}

/// A run that reuses its records, after one deferral or after two, writes the
/// compaction record and the parts, byte for byte, that a run reading from the
/// store writes.
#[tokio::test(start_paused = true)]
async fn a_reusing_run_publishes_the_same_objects() {
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    let reading = Process::seeded().await;
    let direct = reading.attempt(SHARD).await;
    assert!(direct.published(), "{:?}", direct.outcome);
    direct.assert_read(INPUTS);

    for reused_before in [0, 1] {
        let reusing = Process::seeded().await;
        reusing.defer_after_reading(INPUTS).await;
        for _ in 0..reused_before {
            let deferred = reusing.attempt_losing_the_slot().await;
            deferred.assert_reused(INPUTS);
        }
        assert!(reusing.outputs().await.is_empty(), "a deferral writes none");
        let last = reusing.attempt(SHARD).await;
        assert!(last.published(), "{:?}", last.outcome);
        last.assert_reused(INPUTS);
        assert_same_objects(&reusing, &reading).await;
    }
}

/// A record that arrives between the two attempts: the second reads every
/// record, the new one included, and its published record names it.
///
/// Fails against a keep that reuses whatever the listing says.
#[tokio::test(start_paused = true)]
async fn a_listing_that_gained_a_record_does_not_reuse() {
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    let process = Process::seeded().await;
    process.defer_after_reading(INPUTS).await;
    process.seed(SHARD, INPUTS).await;

    let second = process.attempt(SHARD).await;
    assert!(second.published(), "{:?}", second.outcome);
    second.assert_read(INPUTS + 1);
    process.assert_names(&[0, 1, 2, 3, 4, 5]).await;
    assert_eq!(process.held(), (0, 0), "the stale entry is dropped");
}

/// A record deleted between the two attempts: the second reads the records
/// left and names only them.
#[tokio::test(start_paused = true)]
async fn a_listing_that_lost_a_record_does_not_reuse() {
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    let process = Process::seeded().await;
    process.defer_after_reading(INPUTS).await;
    process.delete_record(2).await;

    let second = process.attempt(SHARD).await;
    assert!(second.published(), "{:?}", second.outcome);
    second.assert_read(INPUTS - 1);
    process.assert_names(&[0, 1, 3, 4]).await;
    assert_eq!(process.held(), (0, 0));
}

/// One record deleted and another added between the two attempts: as many
/// planning keys, one of them another key.
///
/// Fails against a keep that compares the number of planning keys.
#[tokio::test(start_paused = true)]
async fn as_many_keys_with_one_changed_do_not_reuse() {
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    let process = Process::seeded().await;
    process.defer_after_reading(INPUTS).await;
    let before = process.listing(SHARD).await.planning_commit_keys();
    process.delete_record(2).await;
    process.seed(SHARD, INPUTS).await;
    let after = process.listing(SHARD).await.planning_commit_keys();
    assert_eq!(before.len(), after.len());
    assert_ne!(before, after);

    let second = process.attempt(SHARD).await;
    assert!(second.published(), "{:?}", second.outcome);
    second.assert_read(INPUTS);
    process.assert_names(&[0, 1, 3, 4, 5]).await;
    assert_eq!(process.held(), (0, 0));
}

/// With the late-commit fence on, the keys compared are the planning keys, not
/// every listed commit key:
///
/// - a late record that arrives between the attempts changes the listed keys
///   and not the planning keys, and the second attempt reuses;
/// - a record the first listing had on time and the second has late, or the
///   reverse, leaves the listed keys as they were and changes the planning
///   keys, and the second attempt reads the store.
///
/// Fails against a keep that compares the listing's `commit_keys`.
#[tokio::test(start_paused = true)]
async fn with_the_fence_on_the_planning_keys_decide() {
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    struct Case {
        name: &'static str,
        /// Whether input 4 starts out late.
        starts_late: bool,
        /// The input stored between the attempts, and whether it is late then.
        stored: (u32, bool),
        planned: (u32, u32),
        reuses: bool,
        named: &'static [u32],
    }
    for case in [
        Case {
            name: "a late record arrives",
            starts_late: false,
            stored: (5, true),
            planned: (5, 5),
            reuses: true,
            named: &[0, 1, 2, 3, 4],
        },
        Case {
            name: "an on-time record is late in the second listing",
            starts_late: false,
            stored: (4, true),
            planned: (5, 4),
            reuses: false,
            named: &[0, 1, 2, 3],
        },
        Case {
            name: "a late record is on time in the second listing",
            starts_late: true,
            stored: (4, false),
            planned: (4, 5),
            reuses: false,
            named: &[0, 1, 2, 3, 4],
        },
    ] {
        let name = case.name;
        let mut process = Process::new();
        process.config.late_commit_fence = LateCommitFence::Enforce;
        let cutoff_ms = logs_bucket(SHARD).late_commit_cutoff_ns(&process.config) / 1_000_000;
        let stamp = |late: bool| {
            let ms = if late {
                cutoff_ms + 1_000
            } else {
                cutoff_ms - 1_000
            };
            u64::try_from(ms).expect("positive instant")
        };
        let stamps = process.store.inner.inner();
        for input in 0..INPUTS {
            stamps.set_clock_ms(stamp(case.starts_late && input == 4));
            process.seed(SHARD, input).await;
        }
        let before = process.listing(SHARD).await;
        process.defer_after_reading(case.planned.0).await;

        let (input, late) = case.stored;
        if input < INPUTS {
            process.delete_record(input).await;
        }
        stamps.set_clock_ms(stamp(late));
        process.seed(SHARD, input).await;
        let after = process.listing(SHARD).await;

        let planned = (before.planning_commit_keys(), after.planning_commit_keys());
        assert_eq!(
            (planned.0.len(), planned.1.len()),
            (case.planned.0 as usize, case.planned.1 as usize),
            "{name}"
        );
        assert_eq!(planned.0 == planned.1, case.reuses, "{name}");
        assert_eq!(
            before.commit_keys != after.commit_keys,
            case.reuses,
            "{name}: the listed keys say the opposite"
        );

        let second = process.attempt(SHARD).await;
        assert!(second.published(), "{name}: {:?}", second.outcome);
        if case.reuses {
            second.assert_reused(case.planned.1);
        } else {
            second.assert_read(case.planned.1);
        }
        process.assert_names(case.named).await;
        assert_eq!(process.held(), (0, 0), "{name}");
    }
}

/// Five deferred units: the fifth evicts the first, whose next attempt then
/// reads the store, while the second's reuses.
///
/// Fails against a keep with no eviction.
#[tokio::test(start_paused = true)]
async fn a_fifth_deferred_unit_evicts_the_oldest() {
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    let process = Process::new();
    let ticket = process.take_slot();
    let mut sizes = Vec::new();
    for shard in 1..=5u32 {
        // Shard `s` has s + 1 inputs, so no two entries count the same.
        for input in 0..=shard {
            process.seed(shard, input).await;
        }
        let attempt = process.attempt(shard).await;
        assert!(attempt.deferred(), "{:?}", attempt.outcome);
        attempt.assert_read(shard + 1);
        sizes.push(bytes_of(&process, shard).await);
        let newest_four = &sizes[sizes.len().saturating_sub(4)..];
        assert_eq!(
            process.held(),
            (newest_four.len(), newest_four.iter().sum()),
            "shard {shard}"
        );
    }
    assert_eq!(process.held_shards(), [2, 3, 4, 5]);
    drop(ticket);

    let evicted = process.attempt(1).await;
    assert!(evicted.published(), "{:?}", evicted.outcome);
    evicted.assert_read(2);
    assert_eq!(process.held_shards(), [2, 3, 4, 5]);
    let kept = process.attempt(2).await;
    assert!(kept.published(), "{:?}", kept.outcome);
    kept.assert_reused(3);
    assert_eq!(process.held(), (3, sizes[2..].iter().sum()));
}

/// A second attempt admission lets past its pre-read check takes the records,
/// finds the slot taken by the time it asks for its grant, and is deferred
/// again: it keeps the records it reused, the same entry as before, and the
/// third attempt reads no commit record either. The attempt that runs leaves
/// nothing kept.
///
/// Fails against a keep only of what the attempt itself read.
#[tokio::test(start_paused = true)]
async fn a_unit_deferred_again_keeps_the_records_it_reused() {
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    let process = Process::seeded().await;
    process.defer_after_reading(INPUTS).await;
    let held = process.held();

    let second = process.attempt_losing_the_slot().await;
    second.assert_reused(INPUTS);
    assert_eq!(process.held(), held, "taken, and kept again");

    let third = process.attempt(SHARD).await;
    assert!(third.published(), "{:?}", third.outcome);
    third.assert_reused(INPUTS);
    process.assert_names(&[0, 1, 2, 3, 4]).await;
    assert_eq!(process.held(), (0, 0));
}

/// A reused set kept again is still refused when the listing gained or lost a
/// record before the third attempt, which reads every record and names exactly
/// the ones listed.
///
/// Fails against a second reuse that does not compare keys.
#[tokio::test(start_paused = true)]
async fn a_set_kept_again_is_refused_when_the_listing_changed() {
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    let gained: (bool, &[u32]) = (true, &[0, 1, 2, 3, 4, 5]);
    let lost: (bool, &[u32]) = (false, &[0, 1, 3, 4]);
    for (gains, named) in [gained, lost] {
        let process = Process::seeded().await;
        process.defer_after_reading(INPUTS).await;
        let second = process.attempt_losing_the_slot().await;
        second.assert_reused(INPUTS);
        assert_eq!(process.held().0, 1);

        if gains {
            process.seed(SHARD, INPUTS).await;
        } else {
            process.delete_record(2).await;
        }
        let third = process.attempt(SHARD).await;
        assert!(third.published(), "{:?}", third.outcome);
        third.assert_read(named.len() as u32);
        process.assert_names(named).await;
        assert_eq!(process.held(), (0, 0), "the stale entry is dropped");
    }
}

/// The second attempt lists one record more than the first, reads all six and
/// is deferred. Its records are kept under the keys it listed itself: a third
/// attempt that lists the same six reuses them, and one that lists the first
/// attempt's five again reads those five.
///
/// Fails against a keep under the keys of the first attempt's listing.
#[tokio::test(start_paused = true)]
async fn a_set_is_kept_under_the_keys_of_its_own_attempt() {
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    for back_to_five in [false, true] {
        let process = Process::seeded().await;
        process.defer_after_reading(INPUTS).await;
        process.seed(SHARD, INPUTS).await;
        let second = process.attempt_losing_the_slot().await;
        second.assert_read(INPUTS + 1);
        assert_eq!(process.held().0, 1);

        if back_to_five {
            process.delete_record(INPUTS).await;
        }
        let third = process.attempt(SHARD).await;
        assert!(third.published(), "{:?}", third.outcome);
        if back_to_five {
            third.assert_read(INPUTS);
            process.assert_names(&[0, 1, 2, 3, 4]).await;
        } else {
            third.assert_reused(INPUTS + 1);
            process.assert_names(&[0, 1, 2, 3, 4, 5]).await;
        }
    }
}

/// An entry counts at least the decoded struct of each record it holds, and
/// the two keys each record owns besides.
///
/// Fails against a size taken from the encoded length.
#[tokio::test(start_paused = true)]
async fn an_entry_counts_at_least_its_decoded_structs() {
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    let process = Process::seeded().await;
    process.defer_after_reading(INPUTS).await;
    let (_, records) = load(&process, SHARD).await;
    assert_eq!(records.len(), INPUTS as usize);
    let structs = records.len() * std::mem::size_of::<read::InputRecord>();
    let owned: usize = records
        .iter()
        .map(|r| r.commit_key.len() + r.record.object_key.len())
        .sum();
    let (_, bytes) = process.held();
    assert!(bytes >= structs + owned, "{bytes} < {structs} + {owned}");
}

/// The first attempt's read fails on one record: that attempt fails, keeps
/// nothing, and the next one reads every record and publishes.
///
/// Fails against a keep that holds what a failed read returned.
#[tokio::test(start_paused = true)]
async fn a_failed_record_read_keeps_nothing() {
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    let process = Process::with_faults(
        FaultPlan::empty().with_rule(
            Rule::new(Op::Get, ScriptedFault::Permanent("injected".to_string()))
                .with_key_contains(format!("/{}.", writer(2)))
                .with_occurrence(Occurrence::Nth(1)),
        ),
    );
    process.seed_all().await;
    let ticket = process.take_slot();
    let first = process.attempt(SHARD).await;
    let err = first.outcome.expect_err("one record GET fails");
    assert!(err.to_string().contains("injected"), "{err}");
    assert_eq!(
        process
            .store
            .inner
            .fault_count(Op::Get, FaultKind::Permanent),
        1
    );
    assert_eq!(process.held(), (0, 0));
    drop(ticket);

    let next = process.attempt(SHARD).await;
    assert!(next.published(), "{:?}", next.outcome);
    next.assert_read(INPUTS);
    process.assert_names(&[0, 1, 2, 3, 4]).await;
}

/// A deferral before the reads leaves the entry, so the attempt that runs
/// still reuses it.
#[tokio::test(start_paused = true)]
async fn a_deferral_before_reads_leaves_the_entry() {
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    let process = Process::seeded().await;
    process.defer_after_reading(INPUTS).await;
    let held = process.held();

    let ticket = process.take_slot();
    let second = process.attempt(SHARD).await;
    assert!(second.deferred(), "{:?}", second.outcome);
    assert_eq!(
        second.report.total_requests(),
        0,
        "deferred before its LIST"
    );
    assert_eq!(process.held(), held);
    drop(ticket);

    let third = process.attempt(SHARD).await;
    assert!(third.published(), "{:?}", third.outcome);
    third.assert_reused(INPUTS);
}

/// The pre-publish re-list still decides a reusing run: a record that arrives
/// after the claim, while the first part PUT is held, leaves the run with
/// nothing published.
#[tokio::test(start_paused = true)]
async fn a_record_set_that_changes_after_the_reuse_publishes_nothing() {
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    let mut process = Process::seeded().await;
    process.config.claim_participant = Some(ClaimParticipant::new(
        Uuid::from_u128(0xC1A1),
        Arc::new(process.clock.clone()),
    ));
    process.defer_after_reading(INPUTS).await;
    let gate = process
        .store
        .inner
        .hold(Op::Put, Some(PART_KEY.to_string()), Occurrence::Nth(1));

    process.store.take_record_gets();
    let bucket = logs_bucket(SHARD);
    let (ran, ()) = tokio::join!(
        compact_bucket_claimed(&process.store, &process.clock, &process.config, &bucket),
        async {
            gate.wait_until_held(1).await;
            assert!(
                process.ledger.report().coordinate.requests > 0,
                "the claim was taken before the part PUT"
            );
            process.seed(SHARD, INPUTS).await;
            for id in gate.held() {
                assert!(gate.release(id));
            }
        }
    );
    let ran = ran.expect("compact");
    assert!(
        matches!(
            ran.ran(),
            Some(CompactionOutcome::Compacted {
                parts: 0,
                publish: PublishOutcome::Abandoned,
            })
        ),
        "{ran:?}"
    );
    assert_eq!(process.store.take_record_gets(), 0, "the run reused");
    assert_eq!(
        process.ledger.latency_report().record_reads_reused,
        u64::from(INPUTS)
    );
    assert!(
        process
            .listing(SHARD)
            .await
            .compaction_record_keys
            .is_empty()
    );
}

/// An input this process skips is kept with the others: the entry counts every
/// record read, and the reusing attempt takes all of them and leaves the
/// skipped one out of its record again.
#[tokio::test(start_paused = true)]
async fn a_skipped_input_is_kept_and_skipped_again() {
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    let process = Process::new();
    // A shard no other test skips an input of.
    let shard = 77;
    for input in 0..INPUTS {
        process.seed(shard, input).await;
    }
    let bucket = logs_bucket(shard);
    let (keys, loaded) = load(&process, shard).await;
    let skipped = keys::reconstruct_data_key(&loaded[2].record).expect("data key");
    note_skipped_input(
        &bucket,
        &skipped,
        CompactionInputSkipReason::UnwritableStreamAttrs,
        "test",
    );

    let ticket = process.take_slot();
    let first = process.attempt(shard).await;
    assert!(first.deferred(), "{:?}", first.outcome);
    first.assert_read(INPUTS);
    assert_eq!(process.held(), (1, kept_bytes(&keys, &loaded)));
    let kept = lock_kept(&process.admission().kept)
        .take(&bucket, &keys)
        .expect("kept");
    let order = |records: &[read::InputRecord]| -> Vec<String> {
        records.iter().map(|r| r.commit_key.clone()).collect()
    };
    assert_eq!(order(&kept), order(&loaded), "kept as they were loaded");
    lock_kept(&process.admission().kept).keep(&bucket, keys, kept);
    drop(ticket);

    let second = process.attempt(shard).await;
    assert!(second.published(), "{:?}", second.outcome);
    second.assert_reused(INPUTS);
    let listing = process.listing(shard).await;
    let got = process
        .store
        .inner
        .get(&listing.compaction_record_keys[0], GetRange::Full)
        .await
        .expect("get record");
    let record = CompactionRecord::decode(got.data.as_ref()).expect("decode");
    let named: Vec<&str> = record.inputs.iter().map(|i| i.writer_id.as_str()).collect();
    let expected = [0, 1, 3, 4].map(|i| writer(i).to_string());
    assert_eq!(named, expected);
}

/// The warn line of a unit deferred with its records in hand says whether they
/// were read from the store or reused, and `kept_records` is how many it kept,
/// in both cases. The line of a deferral before the reads has no such field.
///
/// Fails against a line that says the records were read in every case.
#[tokio::test(start_paused = true)]
async fn the_deferral_line_says_where_the_records_came_from() {
    const AFTER_READS: &str = "compaction deferred a unit to a later tick: ";
    const BEFORE_READS: &str = "compaction deferred a unit to a later tick before reading it";
    const READ: &str = "its listing and commit records were read from the store, nothing claimed";
    const REUSED: &str = "its listing was read and its commit records reused from those kept at \
                          an earlier deferral, nothing claimed";
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    let process = Process::seeded().await;
    let (log, _guard) = capture(tracing::Level::WARN);

    let ticket = process.take_slot();
    process.attempt(SHARD).await;
    let lines = take_lines(&log, AFTER_READS);
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains(READ), "{}", lines[0]);
    assert!(!lines[0].contains("reused"), "{}", lines[0]);
    assert_eq!(log_value(&lines[0], "kept_records"), "5");
    assert_eq!(log_value(&lines[0], "inputs"), "5");

    process.attempt(SHARD).await;
    let lines = take_lines(&log, BEFORE_READS);
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(!lines[0].contains("kept_records"), "{}", lines[0]);
    drop(ticket);

    process.attempt_losing_the_slot().await.assert_reused(5);
    let lines = take_lines(&log, AFTER_READS);
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains(REUSED), "{}", lines[0]);
    assert!(!lines[0].contains("from the store"), "{}", lines[0]);
    assert_eq!(log_value(&lines[0], "kept_records"), "5");

    process.seed(SHARD, INPUTS).await;
    process.attempt_losing_the_slot().await.assert_read(6);
    let lines = take_lines(&log, AFTER_READS);
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains(READ), "{}", lines[0]);
    assert_eq!(log_value(&lines[0], "kept_records"), "6");
}
