//! Issue #5199 F1 (ADR-0063 section 3): the fold reads one bucket's L0 commit
//! records concurrently under `fold_bucket_concurrency` and merges them in
//! listing order, whatever order the GETs complete in.

use super::*;

/// The bucket every fixture here writes to.
const SHARD: u32 = 0;
const HOUR: u32 = 10;
/// L0 commit records in the fixture bucket.
const RECORDS: usize = 6;
/// Listing positions of the two records that share one embedded identity.
const FIRST_COLLIDING: usize = 1;
const SECOND_COLLIDING: usize = 4;
/// Yields a held GET waits through before it gives up and proceeds. Large
/// enough that a GET the fold has actually started completes well within it.
const YIELD_BUDGET: usize = 10_000;

fn bucket_prefix() -> String {
    keys::commit_shard_hour_prefix(&tenant(), Signal::Metrics, SHARD, HOUR).expect("bucket prefix")
}

/// The fixture's commit keys in listing order: writer ids 1..=RECORDS sort
/// ascending in their hyphenated form.
fn record_keys() -> Vec<String> {
    (0..RECORDS)
        .map(|i| {
            keys::commit_key(
                &tenant(),
                Signal::Metrics,
                SHARD,
                HOUR,
                Uuid::from_u128(i as u128 + 1),
                1,
                i as u64 + 1,
            )
            .expect("commit key")
        })
        .collect()
}

/// The record stored at listing position `i`. With `collide`, positions
/// [`FIRST_COLLIDING`] and [`SECOND_COLLIDING`] embed one shared writer
/// identity (writer 99, epoch 1, seq 99) with different content hashes and
/// object sizes; every other record embeds the identity its key names, with
/// `writer_seq` equal to its listing position plus one.
fn record_at(i: usize, collide: bool) -> CommitRecord {
    let created = now_at_seal(HOUR) - NS_PER_HOUR;
    let colliding = collide && (i == FIRST_COLLIDING || i == SECOND_COLLIDING);
    let payload = format!("record-{i}-{}", "x".repeat(i)).into_bytes();
    let (writer_id, writer_seq) = if colliding {
        (Uuid::from_u128(99), 99)
    } else {
        (Uuid::from_u128(i as u128 + 1), i as u64 + 1)
    };
    record::build(NewCommitRecord {
        tenant_hash: tenant(),
        signal: Signal::Metrics,
        shard: SHARD,
        writer_id,
        writer_epoch: 1,
        writer_seq,
        object_size: payload.len() as u64,
        content_hash: *blake3::hash(&payload).as_bytes(),
        sample_count: 1,
        series_count: 1,
        min_event_ts_ns: created - 1_000,
        max_event_ts_ns: created,
        min_ingest_ts_ns: created - 1_000,
        max_ingest_ts_ns: created,
        segment_format_version: 1,
        created_unix_ns: created,
        ingest_hour_bucket: HOUR,
    })
    .expect("valid record")
}

/// Writes the fixture's records at [`record_keys`] and returns them in
/// listing order.
async fn write_records(store: &dyn ObjectStoreBackend, collide: bool) -> Vec<CommitRecord> {
    let mut records = Vec::new();
    for (i, key) in record_keys().iter().enumerate() {
        let record = record_at(i, collide);
        store
            .put(key, record::encode(&record), PutOptions::create_if_absent())
            .await
            .expect("put record");
        records.push(record);
    }
    records
}

fn fold_config(concurrency: usize) -> CatalogConfig {
    CatalogConfig {
        fold_bucket_concurrency: concurrency,
        ..config(1)
    }
}

/// How a [`RecordGateStore`] delays the commit-record GETs of the fixture
/// bucket.
enum Gate {
    /// Hold the GET of this listing position until every other record GET
    /// has completed.
    HoldUntilOthersDone(usize),
    /// Hold each record GET until every later-listed record GET has
    /// completed, so the GETs complete in reverse listing order.
    Reverse,
    /// Hold every record GET for a fixed number of yields, so every GET the
    /// fold has started is still in flight when the next one starts.
    HoldEach(usize),
}

#[derive(Default)]
struct GateState {
    in_flight: usize,
    peak: usize,
    /// Record keys in the order their GETs completed, errors included.
    completed: Vec<String>,
    /// Held GETs that spent the whole [`YIELD_BUDGET`] without their
    /// condition becoming true.
    budget_exhausted: u64,
}

/// A store that delays the fixture bucket's commit-record GETs by
/// `yield_now` alone (no wall clock), records the order they complete in,
/// and tracks how many are in flight at once.
struct RecordGateStore<S> {
    inner: S,
    keys: Vec<String>,
    gate: Gate,
    state: parking_lot::Mutex<GateState>,
}

impl<S> RecordGateStore<S> {
    fn new(inner: S, gate: Gate) -> Self {
        RecordGateStore {
            inner,
            keys: record_keys(),
            gate,
            state: parking_lot::Mutex::new(GateState::default()),
        }
    }

    fn peak(&self) -> usize {
        self.state.lock().peak
    }

    fn completed(&self) -> Vec<String> {
        self.state.lock().completed.clone()
    }

    fn budget_exhausted(&self) -> u64 {
        self.state.lock().budget_exhausted
    }

    /// Whether the GET of listing position `position` may proceed now.
    fn released(&self, position: usize) -> bool {
        let state = self.state.lock();
        let done = |i: usize| state.completed.iter().any(|key| *key == self.keys[i]);
        match self.gate {
            Gate::HoldUntilOthersDone(held) if held == position => {
                (0..self.keys.len()).filter(|i| *i != held).all(done)
            }
            Gate::HoldUntilOthersDone(_) => true,
            Gate::Reverse => (position + 1..self.keys.len()).all(done),
            Gate::HoldEach(_) => false,
        }
    }
}

#[async_trait::async_trait]
impl<S: ObjectStoreBackend> ObjectStoreBackend for RecordGateStore<S> {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<ravel_object_store::PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }

    async fn get(
        &self,
        key: &str,
        range: GetRange,
    ) -> Result<ravel_object_store::GetOutcome, StoreError> {
        let Some(position) = self.keys.iter().position(|k| k == key) else {
            return self.inner.get(key, range).await;
        };
        {
            let mut state = self.state.lock();
            state.in_flight += 1;
            state.peak = state.peak.max(state.in_flight);
        }
        let budget = match self.gate {
            Gate::HoldEach(yields) => yields,
            _ => YIELD_BUDGET,
        };
        let mut yielded = 0;
        while !self.released(position) && yielded < budget {
            tokio::task::yield_now().await;
            yielded += 1;
        }
        if yielded == budget && !matches!(self.gate, Gate::HoldEach(_)) {
            self.state.lock().budget_exhausted += 1;
        }
        let result = self.inner.get(key, range).await;
        let mut state = self.state.lock();
        state.in_flight -= 1;
        state.completed.push(key.to_string());
        result
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.inner.head(key).await
    }

    async fn list(
        &self,
        prefix: &str,
        page: Option<ravel_object_store::PageToken>,
    ) -> Result<ravel_object_store::ListPage, StoreError> {
        self.inner.list(prefix, page).await
    }

    async fn list_delimited(
        &self,
        prefix: &str,
    ) -> Result<ravel_object_store::DelimitedList, StoreError> {
        self.inner.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }

    fn capabilities(&self) -> ravel_object_store::Capabilities {
        self.inner.capabilities()
    }
}

fn csnap_keys(objects: &[(String, Bytes)]) -> Vec<&str> {
    objects
        .iter()
        .map(|(key, _)| key.as_str())
        .filter(|key| key.ends_with(".csnap"))
        .collect()
}

/// Acceptance. Two records at different keys share one embedded identity,
/// so `fold_in_entry` keeps whichever is merged first. The gate holds the
/// first-listed one's GET until every other record GET has completed, so it
/// completes last: merging in completion order (`buffer_unordered`) keeps
/// the second-listed record and fails the content-hash assertion, and the
/// serial loop never has two GETs in flight and fails the peak assertion.
#[tokio::test]
async fn concurrent_record_reads_merge_in_listing_order_and_write_identical_objects() {
    let folder = Uuid::from_u128(5199);
    let now = now_at_seal(HOUR);

    let gated = Arc::new(RecordGateStore::new(
        MemoryStore::new(),
        Gate::HoldUntilOthersDone(FIRST_COLLIDING),
    ));
    let records = write_records(&gated.inner, true).await;
    let concurrent = Catalog::new(gated.clone(), fold_config(8))
        .expect("catalog")
        .fold(&tenant(), Signal::Metrics, folder, now, &[], None)
        .await
        .expect("concurrent fold");

    let serial_store = Arc::new(MemoryStore::new());
    write_records(serial_store.as_ref(), true).await;
    let serial = Catalog::new(serial_store.clone(), fold_config(1))
        .expect("catalog")
        .fold(&tenant(), Signal::Metrics, folder, now, &[], None)
        .await
        .expect("serial fold");

    let keys = record_keys();
    let peak = gated.peak();
    assert!((2..=8).contains(&peak), "peak record GETs in flight {peak}");
    assert_eq!(gated.budget_exhausted(), 0, "every held GET was released");
    assert_eq!(
        gated.completed().last(),
        Some(&keys[FIRST_COLLIDING]),
        "the first-listed colliding record's GET completed last"
    );

    for report in [&concurrent, &serial] {
        assert_eq!(report.commit_record_gets, RECORDS as u64, "{report:?}");
        assert_eq!(report.layout_drift_count, 1, "{report:?}");
        assert_eq!(report.entry_count, RECORDS as u64 - 1, "{report:?}");
    }

    let head = read_head(gated.as_ref()).await;
    let entries = collect_head_entries(gated.as_ref(), &head).await;
    let survivors: Vec<&SnapshotEntry> = entries.iter().filter(|e| e.writer_seq == 99).collect();
    assert_eq!(survivors.len(), 1);
    assert_eq!(
        survivors[0].content_hash, records[FIRST_COLLIDING].content_hash,
        "the first-listed record's content survives"
    );

    let concurrent_objects = object_contents(&gated.inner).await;
    let serial_objects = object_contents(serial_store.as_ref()).await;
    let head_key = head_object_key(&tenant(), Signal::Metrics);
    let head_of = |objects: &[(String, Bytes)]| {
        objects
            .iter()
            .find(|(key, _)| *key == head_key)
            .map(|(_, data)| data.clone())
            .expect("HEAD written")
    };
    assert_eq!(
        head_of(&concurrent_objects),
        head_of(&serial_objects),
        "HEAD bytes"
    );
    assert_eq!(csnap_keys(&concurrent_objects).len(), 1);
    assert_eq!(csnap_keys(&concurrent_objects), csnap_keys(&serial_objects));
    assert!(
        concurrent_objects == serial_objects,
        "every object, the .csnap part included, is byte-identical"
    );

    assert_ne!(
        records[FIRST_COLLIDING].content_hash,
        records[SECOND_COLLIDING].content_hash
    );
    assert_ne!(
        records[FIRST_COLLIDING].object_size,
        records[SECOND_COLLIDING].object_size
    );
}

/// The GETs complete in reverse listing order; the contribution still lists
/// the entries in listing order.
#[tokio::test]
async fn classify_bucket_contributes_in_listing_order_when_gets_complete_in_reverse() {
    let gated = Arc::new(RecordGateStore::new(MemoryStore::new(), Gate::Reverse));
    write_records(&gated.inner, false).await;
    let catalog = Catalog::new(gated.clone(), fold_config(8)).expect("catalog");
    let listing = list_all(gated.as_ref(), &bucket_prefix())
        .await
        .expect("list");
    assert_eq!(listing.len(), RECORDS);

    let mut counters = RequestCounters::default();
    let mut layout_drift_count = 0;
    let mut coverage = declared_stats::StampCoverage::default();
    let contribution = catalog
        .classify_bucket(
            &tenant(),
            Signal::Metrics,
            SHARD,
            HOUR,
            &listing,
            &QueryAccounting::new(),
            &mut counters,
            &mut layout_drift_count,
            &mut coverage,
            &mut crate::fold::CountIndexRefs::default(),
        )
        .await
        .expect("classify");

    let mut reversed = record_keys();
    reversed.reverse();
    assert_eq!(gated.completed(), reversed, "GETs completed in reverse");
    assert_eq!(gated.budget_exhausted(), 0);
    assert_eq!(
        contribution
            .iter()
            .map(|(entry, _)| entry.writer_seq)
            .collect::<Vec<_>>(),
        (1..=RECORDS as u64).collect::<Vec<_>>(),
        "entries in listing order"
    );
    assert_eq!(counters.commit_record_gets, RECORDS as u64);
    assert_eq!(counters.get_requests, RECORDS as u64);
}

/// Permanent faults on the third and fifth listed records, with the third
/// held until every other record GET has completed, so the fifth fails
/// first in time. The fold returns the third's error, as a serial read in
/// listing order would, and writes nothing.
#[tokio::test]
async fn first_listed_record_error_wins_and_no_object_is_written() {
    let keys = record_keys();
    let third = "third listed record unreadable";
    let fifth = "fifth listed record unreadable";
    let plan = FaultPlan::empty()
        .with_rule(
            Rule::new(Op::Get, ScriptedFault::Permanent(third.into()))
                .with_key_contains(keys[2].clone()),
        )
        .with_rule(
            Rule::new(Op::Get, ScriptedFault::Permanent(fifth.into()))
                .with_key_contains(keys[4].clone()),
        );
    let gated = Arc::new(RecordGateStore::new(
        FaultStore::new(MemoryStore::new(), plan),
        Gate::HoldUntilOthersDone(2),
    ));
    let memory = gated.inner.inner();
    write_records(memory, false).await;
    let folder = Uuid::from_u128(5199);
    let now = now_at_seal(HOUR);

    let before = object_contents(memory).await;
    let catalog = Catalog::new(gated.clone(), fold_config(8)).expect("catalog");
    let err = catalog
        .fold(&tenant(), Signal::Metrics, folder, now, &[], None)
        .await
        .expect_err("an unreadable record fails the fold");
    match &err {
        CatalogError::Store(StoreError::Permanent(got)) => assert_eq!(got, third),
        other => panic!("expected the third record's Permanent error, got {other:?}"),
    }
    assert_eq!(gated.budget_exhausted(), 0);
    let completed = gated.completed();
    let at = |key: &String| completed.iter().position(|c| c == key);
    assert!(
        at(&keys[4]).expect("fifth GET completed") < at(&keys[2]).expect("third GET completed"),
        "the fifth record's GET failed before the third's: {completed:?}"
    );
    assert_eq!(
        gated.inner.fault_count(Op::Get, FaultKind::Permanent),
        2,
        "both faulted GETs completed, so both faults fired"
    );
    let after = object_contents(memory).await;
    assert!(after == before, "the failed fold wrote an object");
    let in_flight = catalog.prefix_requests_in_flight(&bucket_prefix());
    assert!(
        matches!(in_flight, None | Some(0)),
        "bucket prefix permits still held: {in_flight:?}"
    );

    let retry_store: Arc<MemoryStore> = Arc::new(MemoryStore::new());
    for (key, data) in &before {
        retry_store
            .put(key, data.clone(), PutOptions::create_if_absent())
            .await
            .expect("copy object");
    }
    Catalog::new(retry_store.clone(), fold_config(8))
        .expect("catalog")
        .fold(&tenant(), Signal::Metrics, folder, now, &[], None)
        .await
        .expect("fold without faults");
    let reference = Arc::new(MemoryStore::new());
    write_records(reference.as_ref(), false).await;
    Catalog::new(reference.clone(), fold_config(1))
        .expect("catalog")
        .fold(&tenant(), Signal::Metrics, folder, now, &[], None)
        .await
        .expect("reference fold");
    let head_key = head_object_key(&tenant(), Signal::Metrics);
    let head = |store: Arc<MemoryStore>| {
        let head_key = head_key.clone();
        async move {
            store
                .get(&head_key, GetRange::Full)
                .await
                .expect("HEAD written")
                .data
        }
    };
    assert_eq!(head(retry_store).await, head(reference).await);
}

/// Every record GET is held for a fixed number of yields, so the fold keeps
/// as many in flight as the bound lets it.
#[tokio::test]
async fn record_reads_respect_fold_bucket_concurrency() {
    for (bound, want) in [(1, 1), (3, 3)] {
        let gated = Arc::new(RecordGateStore::new(MemoryStore::new(), Gate::HoldEach(64)));
        write_records(&gated.inner, false).await;
        let report = Catalog::new(gated.clone(), fold_config(bound))
            .expect("catalog")
            .fold(
                &tenant(),
                Signal::Metrics,
                Uuid::from_u128(5199),
                now_at_seal(HOUR),
                &[],
                None,
            )
            .await
            .expect("fold");
        assert_eq!(report.commit_record_gets, RECORDS as u64);
        assert_eq!(gated.completed().len(), RECORDS);
        assert_eq!(gated.peak(), want, "bound {bound}");
    }
}

/// `commit_record_gets` counts the compaction and rewrite record reads as
/// well as the L0 ones, and each is also one `get_requests`.
#[tokio::test]
async fn commit_record_gets_counts_compaction_and_rewrite_records() {
    let store = Arc::new(MemoryStore::new());
    let created = now_at_seal(HOUR) - NS_PER_HOUR;
    let mut segments = Vec::new();
    for seq in 1..=4 {
        segments.push(
            publish_segment(
                &store,
                SHARD,
                Uuid::from_u128(seq.into()),
                seq,
                HOUR,
                created,
            )
            .await,
        );
    }
    publish_compaction(&store, SHARD, HOUR, &[&segments[0], &segments[1]], created).await;
    publish_rewrite(&store, SHARD, HOUR, &[&segments[2]], created).await;
    let listing = list_all(store.as_ref(), &bucket_prefix())
        .await
        .expect("list");
    assert_eq!(
        listing.len(),
        6,
        "four L0, one compaction and one rewrite record"
    );

    let catalog = Catalog::new(store.clone(), fold_config(8)).expect("catalog");
    let mut counters = RequestCounters::default();
    let mut layout_drift_count = 0;
    let mut coverage = declared_stats::StampCoverage::default();
    catalog
        .classify_bucket(
            &tenant(),
            Signal::Metrics,
            SHARD,
            HOUR,
            &listing,
            &QueryAccounting::new(),
            &mut counters,
            &mut layout_drift_count,
            &mut coverage,
            &mut crate::fold::CountIndexRefs::default(),
        )
        .await
        .expect("classify");
    assert_eq!(counters.commit_record_gets, 6);
    assert_eq!(counters.get_requests, 6);
    assert_eq!(layout_drift_count, 0);
}

/// A store that logs the key of every GET when the call reaches it, before
/// forwarding it, so a GET that fails below it is logged too. The GET of
/// `held` waits by `yield_now` until a GET of every key in `until` has
/// reached the store, as a slow read lets later reads start.
struct GetLogStore<S> {
    inner: S,
    held: String,
    until: Vec<String>,
    gets: parking_lot::Mutex<Vec<String>>,
    budget_exhausted: parking_lot::Mutex<u64>,
}

impl<S> GetLogStore<S> {
    fn new(inner: S, held: String, until: Vec<String>) -> Self {
        GetLogStore {
            inner,
            held,
            until,
            gets: parking_lot::Mutex::new(Vec::new()),
            budget_exhausted: parking_lot::Mutex::new(0),
        }
    }

    fn gets(&self) -> Vec<String> {
        self.gets.lock().clone()
    }

    fn budget_exhausted(&self) -> u64 {
        *self.budget_exhausted.lock()
    }

    fn released(&self) -> bool {
        let gets = self.gets.lock();
        self.until.iter().all(|key| gets.contains(key))
    }
}

#[async_trait::async_trait]
impl<S: ObjectStoreBackend> ObjectStoreBackend for GetLogStore<S> {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<ravel_object_store::PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }

    async fn get(
        &self,
        key: &str,
        range: GetRange,
    ) -> Result<ravel_object_store::GetOutcome, StoreError> {
        self.gets.lock().push(key.to_string());
        if key == self.held {
            let mut yielded = 0;
            while !self.released() && yielded < YIELD_BUDGET {
                tokio::task::yield_now().await;
                yielded += 1;
            }
            if yielded == YIELD_BUDGET {
                *self.budget_exhausted.lock() += 1;
            }
        }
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
        self.inner.list(prefix, page).await
    }

    async fn list_delimited(
        &self,
        prefix: &str,
    ) -> Result<ravel_object_store::DelimitedList, StoreError> {
        self.inner.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }

    fn capabilities(&self) -> ravel_object_store::Capabilities {
        self.inner.capabilities()
    }
}

/// Whether `key` names a commit, compaction or rewrite record.
fn is_record_key(key: &str) -> bool {
    matches!(
        keys::partition_bucket_entry(key),
        Ok(BucketEntry::CommitRecord(_))
            | Ok(BucketEntry::CompactionRecord(_))
            | Ok(BucketEntry::RewriteRecord(_))
    )
}

/// L0 commit records in the tombstoned hour, more than [`SWALLOWED_BOUND`].
const SWALLOWED_RECORDS: u64 = 20;
/// The `fold_bucket_concurrency` of the fold whose classification fails.
const SWALLOWED_BOUND: usize = 4;
/// The 1-based listing position of the record whose GET fails.
const FAILING_POSITION: usize = 6;

/// A classification the fold swallows: hour 20 of sealed, leaf-bearing day d
/// lists a retention tombstone and a rewrite record, so the fold classifies
/// its records in `bucket_records_folded`, and a failure there re-encodes
/// the part instead of failing the fold. The GET of the sixth listed of 20
/// L0 records fails under a bound of 4, and is held until the next three
/// reads have reached the store. The fold still returns its report, and
/// `commit_record_gets` equals the record GETs the store saw, the failing
/// one and the three issued past it included. No read past those three
/// starts: the hour's L0 GETs are the failing record's position plus the
/// bound less one.
#[tokio::test]
async fn record_reads_issued_before_a_swallowed_error_are_counted() {
    let hour = DAY_D + 20;
    let seed = Arc::new(MemoryStore::new());
    declare_user_id_key_index(seed.as_ref()).await;
    let mut records = Vec::new();
    for seq in 1..=SWALLOWED_RECORDS {
        let (record, _) =
            publish_user_id_logs(seed.as_ref(), seq, hour, &[seq as i64], 2, 0, true).await;
        records.push(record);
    }
    publish_user_id_logs(
        seed.as_ref(),
        SWALLOWED_RECORDS + 1,
        DAY_D + 25,
        &[1_000],
        2,
        0,
        true,
    )
    .await;
    let first = Catalog::new(seed.clone(), kidx_config()).expect("catalog");
    fold_through(&first, Signal::Logs, DAY_D + 25).await;
    let head = read_signal_head(seed.as_ref(), Signal::Logs).await;
    assert!(!head.parts[0].key_index.is_empty(), "day d has leaves");

    let prefix =
        keys::commit_shard_hour_prefix(&tenant(), Signal::Logs, 0, hour).expect("bucket prefix");
    let l0: Vec<String> = list_all(seed.as_ref(), &prefix)
        .await
        .expect("list")
        .into_iter()
        .map(|meta| meta.key)
        .filter(|key| {
            matches!(
                keys::partition_bucket_entry(key),
                Ok(BucketEntry::CommitRecord(_))
            )
        })
        .collect();
    assert_eq!(l0.len() as u64, SWALLOWED_RECORDS);
    let failing = l0[FAILING_POSITION - 1].clone();

    publish_logs_tombstone(seed.as_ref(), hour).await;
    publish_logs_erasure(seed.as_ref(), hour, &[&records[0]]).await;
    publish_user_id_logs(
        seed.as_ref(),
        SWALLOWED_RECORDS + 2,
        DAY_D + 26,
        &[2_000],
        2,
        0,
        true,
    )
    .await;

    let plan = FaultPlan::empty().with_rule(
        Rule::new(
            Op::Get,
            ScriptedFault::Permanent("sixth listed record unreadable".into()),
        )
        .with_key_contains(failing.clone()),
    );
    let past_failing: Vec<String> =
        l0[FAILING_POSITION..FAILING_POSITION + SWALLOWED_BOUND - 1].to_vec();
    let store = Arc::new(GetLogStore::new(
        FaultStore::new(MemoryStore::new(), plan),
        failing.clone(),
        past_failing.clone(),
    ));
    for (key, data) in object_contents(seed.as_ref()).await {
        store
            .inner
            .inner()
            .put(&key, data, PutOptions::create_if_absent())
            .await
            .expect("copy object");
    }
    let catalog = Catalog::new(
        store.clone(),
        CatalogConfig {
            fold_bucket_concurrency: SWALLOWED_BOUND,
            ..kidx_config()
        },
    )
    .expect("catalog");
    let report = fold_through(&catalog, Signal::Logs, DAY_D + 26).await;

    assert_eq!(
        store.inner.fault_count(Op::Get, FaultKind::Permanent),
        1,
        "the sixth listed record's GET failed"
    );
    assert_eq!(
        store.budget_exhausted(),
        0,
        "the next {} reads started while the failing GET was held",
        SWALLOWED_BOUND - 1
    );
    let gets = store.gets();
    let observed = gets.iter().filter(|key| is_record_key(key)).count() as u64;
    assert_eq!(
        report.commit_record_gets, observed,
        "counted against observed record GETs: {report:?}"
    );
    let bucket_gets: Vec<&String> = gets.iter().filter(|key| l0.contains(key)).collect();
    assert_eq!(
        bucket_gets.len(),
        FAILING_POSITION + SWALLOWED_BOUND - 1,
        "hour 20 L0 GETs: the failing record's position plus the bound less one"
    );
    assert_eq!(
        bucket_gets,
        l0.iter().take(bucket_gets.len()).collect::<Vec<_>>(),
        "each GET is of the next listed record, once"
    );
    eprintln!(
        "observed record GETs {observed}, commit_record_gets {}, hour 20 L0 GETs {}",
        report.commit_record_gets,
        bucket_gets.len()
    );
}

/// The serial compaction and rewrite record reads count a GET that fails:
/// a failing compaction record read is the classifier's one record GET, and
/// so its one count, before it returns the error.
#[tokio::test]
async fn a_failing_compaction_record_read_is_counted() {
    let created = now_at_seal(HOUR) - NS_PER_HOUR;
    let plan = FaultPlan::empty().with_rule(
        Rule::new(
            Op::Get,
            ScriptedFault::Permanent("compaction record unreadable".into()),
        )
        .with_key_contains("/l1."),
    );
    let store = Arc::new(GetLogStore::new(
        FaultStore::new(MemoryStore::new(), plan),
        String::new(),
        Vec::new(),
    ));
    let memory = store.inner.inner();
    let mut segments = Vec::new();
    for seq in 1..=2 {
        segments.push(
            publish_segment(
                memory,
                SHARD,
                Uuid::from_u128(seq.into()),
                seq,
                HOUR,
                created,
            )
            .await,
        );
    }
    publish_compaction(memory, SHARD, HOUR, &[&segments[0], &segments[1]], created).await;
    let listing = list_all(memory, &bucket_prefix()).await.expect("list");
    assert_eq!(listing.len(), 3, "two L0 and one compaction record");

    let catalog = Catalog::new(store.clone(), fold_config(8)).expect("catalog");
    let mut counters = RequestCounters::default();
    let mut layout_drift_count = 0;
    let mut coverage = declared_stats::StampCoverage::default();
    let err = catalog
        .classify_bucket(
            &tenant(),
            Signal::Metrics,
            SHARD,
            HOUR,
            &listing,
            &QueryAccounting::new(),
            &mut counters,
            &mut layout_drift_count,
            &mut coverage,
            &mut crate::fold::CountIndexRefs::default(),
        )
        .await
        .expect_err("an unreadable compaction record fails the bucket");
    assert!(
        matches!(err, CatalogError::Store(StoreError::Permanent(_))),
        "{err:?}"
    );
    assert_eq!(store.inner.fault_count(Op::Get, FaultKind::Permanent), 1);
    let observed = store.gets().iter().filter(|key| is_record_key(key)).count() as u64;
    assert_eq!(observed, 1, "only the compaction record was read");
    assert_eq!(counters.commit_record_gets, observed);
    assert_eq!(counters.get_requests, observed);
}
