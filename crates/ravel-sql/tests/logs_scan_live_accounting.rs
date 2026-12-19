//! A logs scan charges the statement's accounting as its reads happen, at
//! more than one partition: a request when a GET is issued and its bytes
//! when the response arrives, whether or not the open that issued it has
//! returned.
//!
//! Above one partition each scan partition runs in a task
//! `CoalescePartitionsExec` spawns. Dropping the root stream aborts those
//! tasks, and the runtime drops an aborted task's future later, so a reader
//! that takes the statement total the instant the statement ends sees only
//! what was charged by then. The tests here park one partition's open at
//! one of its GETs and end the statement from the other partition, on the
//! current-thread runtime, where no aborted task is dropped before the
//! reader runs.
//!
//! The fixture is two RLOG objects published through a catalog, read by a
//! real `SqlExecutor` at two partitions. Two [`Route`]s open them: the
//! whole-segment fast path through the ranged protocol with a short suffix
//! probe, where an open is several GETs charged to the scan entry's own
//! handle, and the planned route with both objects left unplanned, where an
//! open is one whole-object GET charged to the scan entry through the
//! unplanned tally (ADR-5173 decision 6). The store is a `FaultStore` over a
//! `MemoryStore`, for the hold gates and the injected failure, under a
//! wrapper that records each GET when it is issued and the bytes of its
//! response when that arrives.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, GateHandle, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_query::{ByteLimit, LogSegmentFetcher, RequestBudgets, SegmentFetcher};
use ravel_sql::{
    LiveAccounting, ScanWireSplit, SpanSegmentFetcher, SqlConfig, SqlError, SqlExecutor, SqlOutcome,
};
use ravel_types::TenantId;
use ravel_types::accounting::{AccountedOp, QueryAccountingSnapshot};

use crate::util::{publish_logs, request, tenant_id};

/// The scan's partition count, and the fixture's object count: each
/// partition opens one object.
const PARTITIONS: usize = 2;
/// Records per object.
const RECORDS: i64 = 200;
/// The ranged route's suffix probe: shorter than an object's tail sections,
/// so an open's probe is followed by further GETs.
const SUFFIX_PROBE: u64 = 64;
/// How long a run leaves the parked GET held once the other partition's
/// open is released. A run that ends the statement from the other partition
/// never waits this long; one that does not is released, so it fails an
/// assertion and does not hang.
const UNPARK_AFTER: Duration = Duration::from_secs(5);

/// How a statement opens the two objects.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Route {
    /// The whole-segment fast path, each open by the ranged protocol: a
    /// suffix probe and then further GETs, charged to the scan entry's own
    /// handle.
    RangedFastPath,
    /// The planned route with both objects at or under the plan bound, so
    /// neither is planned and each open is one whole-object GET, charged to
    /// the scan entry through the unplanned tally.
    UnplannedUnits,
}

impl Route {
    /// The ranged route's statement carries a `LIMIT` no partition reaches,
    /// which pushes a fetch into the scan: a fast-path scan with a fetch
    /// keeps the static deal, one object per partition, with no prefetch.
    /// Without it the scan is a full drain (issue #5335), whose partition
    /// that opens first claims the other object as a prefetch while its own
    /// open is in flight, so no second partition would hold an open.
    fn sql(self) -> &'static str {
        match self {
            Route::RangedFastPath => "SELECT ts FROM logs LIMIT 1000",
            Route::UnplannedUnits => "SELECT ts FROM logs WHERE has_word(body, 'line')",
        }
    }

    fn fetcher(self, backend: Arc<dyn ObjectStoreBackend>) -> LogSegmentFetcher {
        let fetcher = LogSegmentFetcher::new(backend);
        match self {
            Route::RangedFastPath => fetcher
                .with_block_range_threshold(0)
                .with_suffix_len(SUFFIX_PROBE),
            Route::UnplannedUnits => fetcher,
        }
    }

    /// Which GET of the parked object is held: the second on the ranged
    /// route, so the open is between two GETs with one response in, and the
    /// only one of an unplanned open, issued and unanswered.
    fn parked_at(self) -> u64 {
        match self {
            Route::RangedFastPath => 2,
            Route::UnplannedUnits => 1,
        }
    }
}

/// One GET as the store saw it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct SeenGet {
    key: String,
    /// The bytes of the response, once it arrived. `None` for a GET still
    /// held and for one that failed.
    arrived: Option<u64>,
}

/// Records every GET when it is issued and its response's bytes when that
/// arrives.
struct SeenStore {
    inner: Arc<FaultStore<MemoryStore>>,
    gets: Mutex<Vec<SeenGet>>,
}

impl SeenStore {
    fn seen(&self) -> Vec<SeenGet> {
        self.gets.lock().unwrap().clone()
    }
}

#[async_trait]
impl ObjectStoreBackend for SeenStore {
    async fn put(
        &self,
        key: &str,
        data: bytes::Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }
    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        let index = {
            let mut gets = self.gets.lock().unwrap();
            gets.push(SeenGet {
                key: key.to_string(),
                arrived: None,
            });
            gets.len() - 1
        };
        let got = self.inner.get(key, range).await?;
        self.gets.lock().unwrap()[index].arrived = Some(got.data.len() as u64);
        Ok(got)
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
        self.inner.capabilities()
    }
}

/// `(GET calls, response bytes arrived)` over `gets`.
fn totals<'a>(gets: impl IntoIterator<Item = &'a SeenGet>) -> (u64, u64) {
    gets.into_iter().fold((0, 0), |(calls, bytes), get| {
        (calls + 1, bytes + get.arrived.unwrap_or(0))
    })
}

/// `(GET calls, GET bytes)` of a statement total.
fn get_totals(snapshot: &QueryAccountingSnapshot) -> (u64, u64) {
    (
        snapshot.s3_requests(AccountedOp::Get),
        snapshot.s3_bytes(AccountedOp::Get),
    )
}

struct Scan {
    route: Route,
    tenant: TenantId,
    store: Arc<SeenStore>,
    fault: Arc<FaultStore<MemoryStore>>,
    executor: SqlExecutor,
    /// The object whose first GET is held until the other object's open is
    /// parked, and then released.
    released: String,
    /// The object whose open is parked at [`Route::parked_at`].
    parked: String,
}

impl Scan {
    /// A fresh store holding the two objects, read through `plan(released)`.
    /// Every build writes the same bytes under the same keys.
    async fn build(route: Route, plan: impl FnOnce(&str) -> FaultPlan) -> Scan {
        let tenant = tenant_id("logs-scan-live-accounting");
        let memory = MemoryStore::new();
        let mut keys = Vec::new();
        for object in 0..PARTITIONS {
            let origin = 1_000 * (object as i64 + 1);
            let ts: Vec<i64> = (0..RECORDS).map(|i| origin + i).collect();
            let (_token, key) = publish_logs(&memory, &tenant, object, &ts).await;
            keys.push(key);
        }
        let (released, parked) = (keys[0].clone(), keys[1].clone());
        let fault = Arc::new(FaultStore::new(memory, plan(&released)));
        let store = Arc::new(SeenStore {
            inner: Arc::clone(&fault),
            gets: Mutex::new(Vec::new()),
        });
        let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&store) as _;
        let mut config = SqlConfig::default();
        config.engine.fetch_concurrency = PARTITIONS;
        config.engine.sql_partition_count = Some(PARTITIONS);
        let catalog = Arc::new(
            Catalog::new(Arc::clone(&backend), CatalogConfig::default()).expect("catalog"),
        );
        let executor = SqlExecutor::new(
            catalog,
            SegmentFetcher::new(Arc::clone(&backend)),
            route.fetcher(Arc::clone(&backend)),
            SpanSegmentFetcher::new(Arc::clone(&backend)),
            config,
            1 << 30,
        );
        Scan {
            route,
            tenant,
            store,
            fault,
            executor,
            released,
            parked,
        }
    }

    /// A store whose first GET of the released object fails.
    async fn failing(route: Route) -> Scan {
        Scan::build(route, |released| {
            FaultPlan::empty().with_rule(
                Rule::new(Op::Get, ScriptedFault::Permanent("injected".into()))
                    .with_key_contains(released)
                    .with_occurrence(Occurrence::Nth(1)),
            )
        })
        .await
    }

    async fn sound(route: Route) -> Scan {
        Scan::build(route, |_| FaultPlan::empty()).await
    }

    fn of<'a>(seen: &'a [SeenGet], key: &'a str) -> impl Iterator<Item = &'a SeenGet> {
        seen.iter().filter(move |get| get.key == key)
    }
}

/// When a run releases the parked GET.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Unpark {
    /// With the other object's first GET, so the statement runs to its end.
    AtOnce,
    /// [`UNPARK_AFTER`] later.
    Late,
}

/// What a run read at the instant both GETs were held.
struct Parked {
    seen: Vec<SeenGet>,
    live: QueryAccountingSnapshot,
}

/// What a run read in the poll its statement returned in.
struct Ended {
    result: Result<SqlOutcome, SqlError>,
    /// `LiveAccounting::snapshot`, taken straight after the statement
    /// returned: where `finish_failed`, the usage guard and the Flight
    /// stream's end read it.
    live: QueryAccountingSnapshot,
    seen: Vec<SeenGet>,
    /// The keys of the GETs still held then.
    held: Vec<String>,
    parked: Parked,
}

/// Runs the route's statement with `released`'s first GET held until
/// `parked`'s open is held at [`Route::parked_at`], then releases
/// `released`'s. The statement and the releases run on one task, so nothing
/// the statement spawned runs between its return and the reads of [`Ended`].
async fn run_parked(scan: &Scan, budgets: Option<RequestBudgets>, unpark: Unpark) -> Ended {
    let gate: GateHandle =
        scan.fault
            .hold(Op::Get, Some(scan.released.clone()), Occurrence::Nth(1));
    scan.fault.hold(
        Op::Get,
        Some(scan.parked.clone()),
        Occurrence::Nth(scan.route.parked_at()),
    );
    let live = LiveAccounting::new();
    let mut statement = request(scan.route.sql());
    statement.budgets = budgets;
    let at_park: Mutex<Option<Parked>> = Mutex::new(None);

    let run = async {
        let result = scan
            .executor
            .execute_accounted(scan.tenant.hash(), &statement, &live)
            .await;
        let snapshot = live.snapshot();
        let seen = scan.store.seen();
        let held = gate
            .held_details()
            .into_iter()
            .map(|(_, _, key)| key)
            .collect();
        (result, snapshot, seen, held)
    };
    let drive = async {
        gate.wait_until_held(2).await;
        *at_park.lock().unwrap() = Some(Parked {
            seen: scan.store.seen(),
            live: live.snapshot(),
        });
        let held = gate.held_details();
        let id_of = |key: &str| {
            held.iter()
                .find(|(_, _, k)| k == key)
                .map(|(id, _, _)| *id)
                .unwrap_or_else(|| panic!("a held GET of {key}: {held:?}"))
        };
        assert!(gate.release(id_of(&scan.released)));
        if unpark == Unpark::Late {
            tokio::time::sleep(UNPARK_AFTER).await;
        }
        gate.release(id_of(&scan.parked));
    };
    tokio::pin!(run);
    tokio::pin!(drive);
    let (result, snapshot, seen, held) = tokio::select! {
        biased;
        ended = &mut run => ended,
        () = &mut drive => run.await,
    };
    let parked = at_park
        .lock()
        .unwrap()
        .take()
        .expect("both GETs were held before the statement ended");
    Ended {
        result,
        live: snapshot,
        seen,
        held,
        parked,
    }
}

/// The state every run is in when both GETs are held: `parked`'s open has
/// issued [`Route::parked_at`] GETs, every one but the last answered, and
/// `released`'s has issued one, unanswered.
fn assert_parked_mid_open(scan: &Scan, parked: &Parked) {
    let of_parked: Vec<&SeenGet> = Scan::of(&parked.seen, &scan.parked).collect();
    let (answered, held) = of_parked.split_at(of_parked.len().saturating_sub(1));
    assert_eq!(
        of_parked.len() as u64,
        scan.route.parked_at(),
        "the parked open's GETs: {of_parked:?}"
    );
    assert!(
        answered
            .iter()
            .all(|get| get.arrived.is_some_and(|b| b > 0)),
        "the parked open's earlier responses arrived: {of_parked:?}"
    );
    assert_eq!(held[0].arrived, None, "its last GET is held");
    assert_eq!(
        totals(Scan::of(&parked.seen, &scan.released)),
        (1, 0),
        "the other open's first GET is held"
    );
}

/// An unfaulted run of `route`'s choreography over a store of its own: the
/// statement answers, and took the route the choreography is written for.
async fn sound_run(route: Route) -> (Scan, Ended) {
    let scan = Scan::sound(route).await;
    let ended = run_parked(&scan, None, Unpark::AtOnce).await;
    let outcome = ended
        .result
        .as_ref()
        .unwrap_or_else(|e| panic!("{route:?}: the unfaulted statement runs: {e}"));
    assert_eq!(
        outcome.output.num_rows() as i64,
        PARTITIONS as i64 * RECORDS
    );
    assert_parked_mid_open(&scan, &ended.parked);
    assert_eq!(
        get_totals(&outcome.accounting),
        totals(&ended.seen),
        "{route:?}: every GET of the statement is charged to it"
    );
    let objects = |get: &&SeenGet| get.key == scan.released || get.key == scan.parked;
    let (object_gets, object_bytes) = totals(ended.seen.iter().filter(objects));
    let opens = (
        outcome.accounting.logs_ranged_opens,
        outcome.stats.unplanned_segments_opened,
    );
    match route {
        Route::RangedFastPath => {
            assert_eq!(opens, (PARTITIONS as u64, 0), "two ranged fast-path opens");
            assert_eq!(outcome.phase_accounting.scan_wire, ScanWireSplit::default());
        }
        Route::UnplannedUnits => {
            assert_eq!(opens, (0, PARTITIONS as u64), "two unplanned opens");
            // The split is read off both partitions' tallies.
            assert_eq!(
                outcome.phase_accounting.scan_wire,
                ScanWireSplit {
                    unplanned_bytes: object_bytes,
                    unplanned_gets: object_gets,
                    ..ScanWireSplit::default()
                }
            );
            assert_eq!(object_gets, PARTITIONS as u64);
        }
    }
    (scan, ended)
}

/// One partition's GET fails while the other partition's open is held at a
/// GET of its own. The statement total read straight after the statement
/// returns is every GET the store saw and every response byte it returned,
/// the parked open's included.
async fn assert_a_failed_total_holds_the_open_in_flight(route: Route) {
    sound_run(route).await;

    let scan = Scan::failing(route).await;
    let ended = run_parked(&scan, None, Unpark::Late).await;
    let error = ended.result.as_ref().err().map(ToString::to_string);
    assert!(error.is_some(), "the statement fails on the injected GET");
    assert_eq!(
        scan.fault.fault_count(Op::Get, FaultKind::Permanent),
        1,
        "the injected fault fired once: {error:?}"
    );
    assert_parked_mid_open(&scan, &ended.parked);
    assert_eq!(
        ended.held,
        vec![scan.parked.clone()],
        "the parked open is still in flight when the total is read: {error:?}"
    );
    assert_eq!(
        ended.seen, ended.parked.seen,
        "the failed GET was the last one issued"
    );

    assert_eq!(
        get_totals(&ended.live),
        totals(&ended.seen),
        "(GET calls, GET bytes) of the statement total against the store's: {:?}",
        ended.seen
    );
}

/// The parked open is a ranged one between two of its GETs, with one
/// response in.
///
/// Fails against a scan whose opens charge a handle of their own that is
/// added to the scan entry when the open returns or is dropped: the parked
/// open has not returned, and its task is aborted but not yet dropped, so
/// its two GETs and its first response are missing from the total.
#[tokio::test(flavor = "current_thread")]
async fn a_failed_statement_total_holds_the_reads_of_a_ranged_open_in_flight() {
    assert_a_failed_total_holds_the_open_in_flight(Route::RangedFastPath).await;
}

/// The parked open is an unplanned unit's, at its one GET, which is issued
/// and unanswered: the open charges the scan entry through the unplanned
/// tally.
///
/// Fails against the same scan as the ranged test, by the parked open's one
/// GET call.
#[tokio::test(flavor = "current_thread")]
async fn a_failed_statement_total_holds_the_get_of_an_unplanned_open_in_flight() {
    assert_a_failed_total_holds_the_open_in_flight(Route::UnplannedUnits).await;
}

/// `max_bytes_scanned` set one byte under what has arrived when the first
/// open returns refuses the statement at that open's return, with the other
/// partition's open still parked between two GETs: the total the budget
/// check reads holds the parked open's first response.
///
/// The ceiling is measured, not written down: an unbudgeted run of the same
/// choreography over an identical store gives the bytes arrived when both
/// GETs are held and the bytes the released open then reads.
///
/// Fails against a scan whose opens charge a handle of their own until they
/// return: the check at the first open's return misses the parked open's
/// first response and passes, and the statement is refused only when the
/// parked open is released and returns, with more read.
#[tokio::test(flavor = "current_thread")]
async fn the_bytes_budget_counts_the_arrived_reads_of_an_open_in_flight() {
    let route = Route::RangedFastPath;
    let (measured, unbudgeted) = sound_run(route).await;
    let outcome = unbudgeted.result.as_ref().expect("checked by sound_run");
    // LIST and HEAD bytes are charged before the scan starts.
    let not_get =
        unbudgeted.parked.live.total_s3_bytes() - unbudgeted.parked.live.s3_bytes(AccountedOp::Get);
    assert_eq!(
        not_get,
        outcome.accounting.total_s3_bytes() - outcome.accounting.s3_bytes(AccountedOp::Get)
    );
    let (arrived_calls, arrived_at_park) = totals(&unbudgeted.parked.seen);
    let (open_calls, open_bytes) = totals(Scan::of(&unbudgeted.seen, &measured.released));
    assert!(open_calls >= 2 && open_bytes > 0);
    let at_first_return = not_get + arrived_at_park + open_bytes;
    let max = at_first_return - 1;

    let scan = Scan::sound(route).await;
    let budgets = RequestBudgets {
        max_bytes_scanned: Some(ByteLimit::Bounded(max)),
        ..RequestBudgets::default()
    };
    let ended = run_parked(&scan, Some(budgets), Unpark::Late).await;
    assert_eq!(
        ended.parked.seen, unbudgeted.parked.seen,
        "the budgeted run reads what the measured run read up to the park"
    );
    let refusal = match &ended.result {
        Err(SqlError::TooManyBytesScanned { scanned, max }) => (*scanned, *max),
        Err(other) => panic!("refused for its bytes, not: {other}"),
        Ok(_) => panic!("refused, not answered"),
    };
    assert_eq!(
        refusal,
        (at_first_return, max),
        "(scanned, max) of the refusal: the check at the first open's return read every \
         response that had arrived: {:?}",
        ended.seen
    );
    assert_eq!(
        ended.held,
        vec![scan.parked.clone()],
        "refused while the parked open was in flight"
    );
    // The point of refusal: the GETs issued up to the park, and the rest
    // of the released open's.
    assert_eq!(
        ended.seen.len() as u64,
        arrived_calls + open_calls - 1,
        "{:?}",
        ended.seen
    );
    assert_eq!(not_get + totals(&ended.seen).1, at_first_return);
    assert_eq!(ended.live.total_s3_bytes(), at_first_return);
}
