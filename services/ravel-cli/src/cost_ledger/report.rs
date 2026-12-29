//! The ledger itself: every figure of the report, computed from the differences
//! of two scrapes, an inventory and the prices.
//!
//! A printed cost is integer nanodollars. Costs are summed and divided as
//! [`Exact`] ones, and [`round_down`] is the one place that rounds. A sum or a
//! cost that does not fit is an [`Overflow`], and a unit cost that does not is
//! left out with that reason; no figure wraps or is clamped.

use std::collections::BTreeMap;

use anyhow::Context;
use ravel_object_store::instrument::{StoreErrorClass, StoreOp};
use ravel_object_store::{AttemptKind, StoreTask};
use ravel_types::cost_profile::{CostedStoreOp, StorageClass, StoreCostProfile, StorePrices};
use serde::{Deserialize, Serialize};

use super::bill::{BillInput, Export, Window};
use super::join::{self, JoinedBill};
use super::reading::{self, Family, Reading};

/// Version of the JSON form without a bill. A change that removes or renames a field, or
/// changes what one means, raises it; a new field does not.
pub const REPORT_VERSION: u32 = 1;
/// Version of a report with a bill: its `bill` object has other fields.
pub const BILL_REPORT_VERSION: u32 = 2;

pub const PRICING_RULE: &str = "The request cost of a row is its attempts times the profile's \
     price for the class they bill in. Attempts and not calls: a retry is a request too. The \
     request cost is an upper bound: an attempt is counted before it is sent, so one that got a \
     5xx or no answer is priced, and AWS does not bill a request that it answers with a 5xx, 503 \
     Slow Down included. It bills most 4xx. The bound is loosest under throttling. A multipart \
     abort is priced as a delete. The byte cost of a get is its payload bytes times the profile's \
     transfer and retrieval prices; other operations have none.";
pub const ROUNDING: &str = "Costs are summed and divided exactly. Each printed cost is rounded \
     down once, from its exact value, to a whole nanodollar, so a printed sum can be higher than \
     the sum of the printed rows.";

/// Why a figure with a row that has calls and no attempts is not known.
const NO_ATTEMPTS: &str =
    "calls in this figure have no counted attempt, so their cost is not known";

const ROWS_BASIS: &str = "The rows are those that the shard buffers took, not committed rows. A \
     row whose flush later failed is counted, so the figure can read low. A row still buffered at \
     the second scrape is counted while its PUTs are not yet issued, so the figure can read low. A \
     row buffered before the first scrape and flushed after it is not counted while its PUTs are, \
     so the figure can read high.";
const QUERIES_BASIS: &str = "The queries are those that completed and reported accounting. The \
     cost includes the requests of queries that failed, timed out or were cancelled, so the figure \
     can read high. A Flight SQL statement counts once when it is planned and once for each result \
     stream, also one that failed, so with Flight SQL the figure can read low. The queries of \
     alert rules are in the cost and not in the divisor.";
pub const INVENTORY_NOT_CHECKED: &str = "The command cannot check that the inventory and the \
     scrapes are of the same bucket and the same time.";

const BYTES_PER_GIB: u64 = 1 << 30;

const INGEST_TASKS: [StoreTask; 1] = [StoreTask::Ingest];
const QUERY_TASKS: [StoreTask; 4] = [
    StoreTask::Resolve,
    StoreTask::Plan,
    StoreTask::Probe,
    StoreTask::Scan,
];
const BACKGROUND_TASKS: [StoreTask; 4] = [
    StoreTask::Compaction,
    StoreTask::Maintenance,
    StoreTask::Fold,
    StoreTask::Control,
];
const APART_TASKS: [StoreTask; 2] = [StoreTask::Harness, StoreTask::Unattributed];

/// A figure that does not fit 64 bits.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0} does not fit 64 bits, so there is no ledger")]
pub struct Overflow(pub &'static str);

pub fn add(sum: &mut u64, more: u64, what: &'static str) -> Result<(), Overflow> {
    *sum = sum.checked_add(more).ok_or(Overflow(what))?;
    Ok(())
}

/// `cost / by`, cut to a whole nanodollar. `None` when `by` is zero or the
/// result does not fit 64 bits.
fn round_down(cost: Exact, by: u64) -> Option<u64> {
    let by = u128::from(by).checked_mul(u128::from(BYTES_PER_GIB))?;
    u64::try_from(cost.0.checked_div(by)?).ok()
}

/// A cost with nothing cut off, in units of a nanodollar divided by the bytes
/// of a GiB: what one byte costs at one nanodollar per GiB.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Exact(u128);

impl Exact {
    fn of_bytes(bytes: u64, nanodollars_per_gib: u128) -> Option<Exact> {
        Some(Exact(u128::from(bytes).checked_mul(nanodollars_per_gib)?))
    }

    fn of_nanodollars(nanodollars: u64) -> Exact {
        // 64 bits times 2^30 fit 128.
        Exact(u128::from(nanodollars) * u128::from(BYTES_PER_GIB))
    }

    fn plus(self, more: Exact) -> Option<Exact> {
        Some(Exact(self.0.checked_add(more.0)?))
    }

    fn times(self, n: u64) -> Option<Exact> {
        Some(Exact(self.0.checked_mul(u128::from(n))?))
    }
}

#[derive(Debug, Serialize)]
pub struct Report {
    pub report_version: u32,
    pub inputs: Inputs,
    pub profile: Profile,
    pub pricing: Pricing,
    pub requests: Requests,
    /// `null` in a mode that runs no ingest.
    pub ingest_data_puts: Option<DataPuts>,
    pub unit_costs: UnitCosts,
    pub background: TaskGroup,
    pub apart: TaskGroup,
    /// `null` without an inventory.
    pub storage: Option<Storage>,
    pub not_measured: Vec<NotMeasured>,
    pub bill: Bill,
}

#[derive(Debug, Clone, Serialize)]
pub struct Inputs {
    pub before: ScrapeInput,
    pub after: ScrapeInput,
    /// `null` unless both scrapes carry a time.
    pub interval_ms: Option<u64>,
    pub mode: String,
    pub inventory: Option<InventoryInput>,
    pub store_cost_profile: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct ScrapeInput {
    pub file: String,
    /// `null` when no sample carries a timestamp.
    pub scraped_at_unix_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct InventoryInput {
    pub file: String,
    pub store: String,
    pub prefix: String,
    pub taken_at_unix_ms: i64,
    pub not_checked: &'static str,
}

/// The profile in full, with the storage prices of the same file.
#[derive(Debug, Serialize)]
pub struct Profile {
    #[serde(flatten)]
    pub requests: StoreCostProfile,
    pub storage_nanodollars_per_gib_month: BTreeMap<StorageClass, u64>,
}

#[derive(Debug, Serialize)]
pub struct Pricing {
    pub rule: &'static str,
    pub rounding: &'static str,
}

#[derive(Debug, Serialize)]
pub struct Requests {
    /// The rows with a figure other than zero.
    pub rows: Vec<RequestRow>,
    /// How many task and operation pairs have none.
    pub zero_rows: usize,
    pub total: Figures,
    /// The families with no figure for at least one task and operation.
    pub not_counted: Vec<&'static str>,
    /// Calls that are in the `ingest` `get` row too, by signal. `null` in a
    /// mode that runs no ingest.
    pub idempotency_probe_gets: Option<BTreeMap<String, u64>>,
    /// In no row and in no total.
    pub control_plane: ControlPlane,
}

#[derive(Debug, Serialize)]
pub struct RequestRow {
    pub task: &'static str,
    pub op: &'static str,
    #[serde(flatten)]
    pub figures: Figures,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Figures {
    pub calls: u64,
    /// `null` when not counted, as for `retries` and the wire bytes.
    pub cancelled: Option<u64>,
    pub attempts: u64,
    /// The kinds with an attempt.
    pub attempts_by_kind: BTreeMap<&'static str, u64>,
    pub retries: Option<u64>,
    pub failed_calls: u64,
    /// The classes with a failed call.
    pub failed_calls_by_class: BTreeMap<&'static str, u64>,
    pub bytes: u64,
    pub wire_bytes_sent: Option<u64>,
    pub wire_bytes_received: Option<u64>,
    /// `null` with a `reason`, as all three costs are.
    pub request_nanodollars: Option<u64>,
    /// `null` when the profile has no price for the bytes, too.
    pub byte_nanodollars: Option<u64>,
    /// The two costs together.
    pub nanodollars: Option<u64>,
    /// Why there is no cost.
    pub reason: Option<&'static str>,
    #[serde(skip)]
    cost: Costs,
}

/// The costs behind the three printed ones.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Costs {
    request_nanodollars: u64,
    /// `None` when the profile has no price for the bytes.
    bytes: Option<Exact>,
}

impl Figures {
    /// `None` with a `reason`.
    fn exact(&self) -> Result<Option<Exact>, Overflow> {
        if self.reason.is_some() {
            return Ok(None);
        }
        Exact::of_nanodollars(self.cost.request_nanodollars)
            .plus(self.cost.bytes.unwrap_or_default())
            .map(Some)
            .ok_or(Overflow("the sum of the costs"))
    }

    /// Fill the printed costs from `cost`.
    fn print_costs(
        &mut self,
        bytes_what: &'static str,
        what: &'static str,
    ) -> Result<(), Overflow> {
        let round = |cost, what| round_down(cost, 1).ok_or(Overflow(what));
        let exact = self.exact()?;
        self.request_nanodollars = exact.map(|_| self.cost.request_nanodollars);
        self.byte_nanodollars = exact
            .and(self.cost.bytes)
            .map(|cost| round(cost, bytes_what))
            .transpose()?;
        self.nanodollars = exact.map(|cost| round(cost, what)).transpose()?;
        Ok(())
    }

    fn is_zero(&self) -> bool {
        let optional = [
            self.cancelled,
            self.retries,
            self.wire_bytes_sent,
            self.wire_bytes_received,
        ];
        self.calls == 0
            && self.attempts == 0
            && self.failed_calls == 0
            && self.bytes == 0
            && optional.into_iter().flatten().all(|n| n == 0)
    }

    /// Add a row, but for the printed costs. A count or a cost that one row does
    /// not have, the sum does not have.
    fn add(&mut self, row: &Figures) -> Result<(), Overflow> {
        fn both(
            sum: &mut Option<u64>,
            more: Option<u64>,
            what: &'static str,
        ) -> Result<(), Overflow> {
            *sum = match (*sum, more) {
                (Some(a), Some(b)) => Some(a.checked_add(b).ok_or(Overflow(what))?),
                _ => None,
            };
            Ok(())
        }
        add(&mut self.calls, row.calls, "the sum of the calls")?;
        add(&mut self.attempts, row.attempts, "the sum of the attempts")?;
        add(
            &mut self.failed_calls,
            row.failed_calls,
            "the sum of the failed calls",
        )?;
        add(&mut self.bytes, row.bytes, "the sum of the bytes")?;
        for (kind, n) in &row.attempts_by_kind {
            let sum = self.attempts_by_kind.entry(kind).or_default();
            add(sum, *n, "the sum of the attempts of a kind")?;
        }
        for (class, n) in &row.failed_calls_by_class {
            let sum = self.failed_calls_by_class.entry(class).or_default();
            add(sum, *n, "the sum of the failed calls of a class")?;
        }
        both(
            &mut self.cancelled,
            row.cancelled,
            "the sum of the cancelled calls",
        )?;
        both(&mut self.retries, row.retries, "the sum of the retries")?;
        both(
            &mut self.wire_bytes_sent,
            row.wire_bytes_sent,
            "the sum of the wire bytes sent",
        )?;
        both(
            &mut self.wire_bytes_received,
            row.wire_bytes_received,
            "the sum of the wire bytes received",
        )?;
        self.reason = self.reason.or(row.reason);
        add(
            &mut self.cost.request_nanodollars,
            row.cost.request_nanodollars,
            "the sum of the request costs",
        )?;
        if let Some(cost) = row.cost.bytes {
            let sum = self.cost.bytes.get_or_insert_default();
            *sum = sum
                .plus(cost)
                .ok_or(Overflow("the sum of the byte costs"))?;
        }
        Ok(())
    }
}

#[derive(Debug, Serialize)]
pub struct ControlPlane {
    pub requests: u64,
    pub nanodollars: u64,
}

#[derive(Debug, Serialize)]
pub struct DataPuts {
    /// The rows with a figure other than zero.
    pub rows: Vec<DataPutRow>,
    pub zero_rows: usize,
    pub data_puts: u64,
    pub body_bytes: u64,
}

#[derive(Debug, Serialize)]
pub struct DataPutRow {
    pub trigger: &'static str,
    pub signal: &'static str,
    pub data_puts: u64,
    pub body_bytes: u64,
}

#[derive(Debug, Serialize)]
pub struct UnitCosts {
    pub per_billion_rows: PerBillionRows,
    pub per_thousand_queries: PerThousandQueries,
    pub per_gib_month: PerGibMonth,
}

/// A unit cost, or why there is none. Exactly one of the two is `null`.
#[derive(Debug, Serialize)]
pub struct UnitCost {
    pub nanodollars: Option<u64>,
    pub reason: Option<String>,
}

impl UnitCost {
    fn none(reason: impl Into<String>) -> UnitCost {
        UnitCost {
            nanodollars: None,
            reason: Some(reason.into()),
        }
    }

    /// The cost of `group` over `count` things, per `unit` of them.
    fn of(group: &TaskGroup, unit: u64, count: u64, no_count: &str) -> UnitCost {
        if count == 0 {
            return UnitCost::none(no_count);
        }
        let Some(cost) = group.exact else {
            return UnitCost::none(NO_ATTEMPTS);
        };
        match cost.times(unit).and_then(|cost| round_down(cost, count)) {
            Some(cost) => UnitCost {
                nanodollars: Some(cost),
                reason: None,
            },
            None => UnitCost::none("the figure does not fit 64 bits"),
        }
    }
}

#[derive(Debug, Serialize)]
pub struct PerBillionRows {
    #[serde(flatten)]
    pub cost: UnitCost,
    pub of: TaskGroup,
    /// What the divisor counts, and which way that moves the figure.
    pub basis: &'static str,
    /// `null` in a mode that runs no ingest.
    pub rows_admitted: Option<u64>,
    pub rows_admitted_by_signal: Option<BTreeMap<String, u64>>,
}

#[derive(Debug, Serialize)]
pub struct PerThousandQueries {
    #[serde(flatten)]
    pub cost: UnitCost,
    pub of: TaskGroup,
    /// As in [`PerBillionRows`].
    pub basis: &'static str,
    pub queries: u64,
    pub queries_by_workload_class: BTreeMap<String, u64>,
    /// Whether the cost is split as the queries are. `/metrics` does not.
    pub split_by_workload_class: bool,
}

#[derive(Debug, Serialize)]
pub struct PerGibMonth {
    #[serde(flatten)]
    pub cost: UnitCost,
    /// Whether every retained byte is in the figure; `null` without one.
    pub complete: Option<bool>,
}

/// The summed cost of some tasks.
#[derive(Debug, Serialize)]
pub struct TaskGroup {
    pub tasks: Vec<TaskCost>,
    /// `null` with a `reason`, as for a task.
    pub nanodollars: Option<u64>,
    /// Why there is no cost.
    pub reason: Option<&'static str>,
    #[serde(skip)]
    exact: Option<Exact>,
}

#[derive(Debug, Serialize)]
pub struct TaskCost {
    pub task: &'static str,
    pub attempts: u64,
    pub nanodollars: Option<u64>,
    pub reason: Option<&'static str>,
}

#[derive(Debug, Serialize)]
pub struct Storage {
    /// Whether `incomplete` is empty.
    pub complete: bool,
    /// What the bytes or the cost leave out, a sentence each.
    pub incomplete: Vec<String>,
    /// `total.left_out` of the inventory.
    pub left_out: Vec<String>,
    pub rows: Vec<StorageRow>,
    pub objects: u64,
    pub bytes: u64,
    pub priced_bytes: u64,
    pub unpriced_bytes: u64,
    /// `null` when no byte is priced.
    pub nanodollars_per_month: Option<u64>,
}

#[derive(Debug, Serialize)]
pub struct StorageRow {
    /// `null` when the inventory gives none.
    pub storage_class: Option<String>,
    pub objects: u64,
    pub bytes: u64,
    /// `null` when the profile does not price the class.
    pub nanodollars_per_month: Option<u64>,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct NotMeasured {
    pub item: &'static str,
    pub reason: &'static str,
}

const NOT_MEASURED: [NotMeasured; 7] = [
    NotMeasured {
        item: "attempts the provider did not bill (5xx and unanswered)",
        reason: "they are priced, because attempts are counted before they are sent, not by their answer",
    },
    NotMeasured {
        item: "KMS requests",
        reason: "the object store sends them, not Ravel, and no family counts them",
    },
    NotMeasured {
        item: "CPU and memory",
        reason: "the profile has no price for them",
    },
    NotMeasured {
        item: "network path charges (transfer, NAT, cross-zone)",
        reason: "a scrape does not say which path a byte took; the transfer price of the profile, \
                 when it has one, is applied to the payload of every get",
    },
    NotMeasured {
        item: "bytes of error bodies nobody read",
        reason: "wire bytes are counted as they are read",
    },
    NotMeasured {
        item: "requests of processes not scraped",
        reason: "the two scrapes are of one process",
    },
    NotMeasured {
        item: "minimum billable sizes and durations of storage classes",
        reason: "the storage cost is the listed bytes times the price",
    },
];

#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum Bill {
    NotJoined { joined: bool, line: &'static str },
    Joined(Box<JoinedBill>),
}

/// The part of the `store inventory --json` report that the ledger reads.
#[derive(Debug, Clone, Deserialize)]
pub struct Inventory {
    report_version: u32,
    pub store: String,
    pub prefix: String,
    pub now_unix_ms: i64,
    total: InventoryTotal,
    storage_classes: Vec<InventoryClass>,
}

#[derive(Debug, Clone, Deserialize)]
struct InventoryTotal {
    objects: u64,
    bytes: u64,
    complete: bool,
    left_out: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct InventoryClass {
    storage_class: Option<String>,
    objects: u64,
    bytes: u64,
}

impl Inventory {
    pub fn parse(json: &[u8]) -> anyhow::Result<Inventory> {
        let inventory: Inventory = serde_json::from_slice(json)
            .context("not the JSON report of `ravel-cli store inventory`")?;
        // The fields read here mean the same in both versions.
        let read = [
            crate::store_inventory::REPORT_VERSION,
            crate::store_inventory::DELETION_STATE_REPORT_VERSION,
        ];
        anyhow::ensure!(
            read.contains(&inventory.report_version),
            "the inventory has report_version {}, and this build reads {} and {}",
            inventory.report_version,
            read[0],
            read[1]
        );
        let total = &inventory.total;
        anyhow::ensure!(
            total.complete == total.left_out.is_empty(),
            "the inventory says total.complete is {} and leaves out {:?}",
            total.complete,
            total.left_out
        );
        let mut classes = std::collections::BTreeSet::new();
        let (mut objects, mut bytes) = (0u64, 0u64);
        for row in &inventory.storage_classes {
            anyhow::ensure!(
                classes.insert(&row.storage_class),
                "the inventory has the storage class {:?} twice",
                row.storage_class
            );
            add(&mut objects, row.objects, "the sum of the stored objects")?;
            add(&mut bytes, row.bytes, "the sum of the stored bytes")?;
        }
        anyhow::ensure!(
            (objects, bytes) == (total.objects, total.bytes),
            "the storage classes of the inventory hold {objects} objects and {bytes} bytes, but \
             its total is {} objects and {} bytes",
            total.objects,
            total.bytes
        );
        Ok(inventory)
    }
}

/// What the attempts of `kind` bill as. An abort counts under `put` and is a
/// DELETE request.
pub fn billed_as(op: StoreOp, kind: AttemptKind) -> CostedStoreOp {
    if kind == AttemptKind::MultipartAbort {
        return CostedStoreOp::Delete;
    }
    match op {
        StoreOp::Put => CostedStoreOp::Put,
        StoreOp::Get => CostedStoreOp::Get,
        StoreOp::Head => CostedStoreOp::Head,
        StoreOp::List => CostedStoreOp::List,
        StoreOp::ListDelimited => CostedStoreOp::ListDelimited,
        StoreOp::Delete => CostedStoreOp::Delete,
    }
}

/// The kinds that the server renders for `op` from zero.
pub fn expected_kinds(op: StoreOp) -> &'static [AttemptKind] {
    match op {
        StoreOp::Get => &[AttemptKind::Whole, AttemptKind::Range],
        StoreOp::Put => &[
            AttemptKind::Whole,
            AttemptKind::MultipartCreate,
            AttemptKind::MultipartPart,
            AttemptKind::MultipartComplete,
            AttemptKind::MultipartAbort,
        ],
        StoreOp::Head | StoreOp::List | StoreOp::ListDelimited | StoreOp::Delete => {
            &[AttemptKind::Whole]
        }
    }
}

/// Every task and operation, by task.
fn pairs() -> impl Iterator<Item = (StoreTask, StoreOp)> {
    StoreTask::ALL
        .into_iter()
        .flat_map(|task| StoreOp::ALL.map(|op| (task, op)))
}

type Counts = BTreeMap<Vec<String>, u64>;

fn at(counts: &Counts, key: &[&str]) -> Option<u64> {
    let key: Vec<String> = key.iter().map(|value| value.to_string()).collect();
    counts.get(&key).copied()
}

fn request_figures(
    reading: &Reading,
    profile: &StoreCostProfile,
) -> anyhow::Result<Vec<(StoreTask, StoreOp, Figures)>> {
    let dense = || pairs().map(|(task, op)| vec![op.name(), task.name()]);
    let calls = reading.needed(&reading::CALLS, dense())?;
    let attempts = reading.needed(
        &reading::ATTEMPTS,
        pairs().flat_map(|(task, op)| {
            expected_kinds(op)
                .iter()
                .map(move |kind| vec![op.name(), task.name(), kind.name()])
        }),
    )?;
    let errors = reading.needed(
        &reading::ERRORS,
        pairs().flat_map(|(task, op)| {
            StoreErrorClass::ALL.map(|class| vec![op.name(), task.name(), class.name()])
        }),
    )?;
    let bytes = reading.needed(&reading::BYTES, dense())?;
    let cancelled = reading.counted(&reading::CANCELLED)?;
    let retries = reading.counted(&reading::RETRIES)?;
    let wire_sent = reading.counted(&reading::WIRE_SENT)?;
    let wire_received = reading.counted(&reading::WIRE_RECEIVED)?;

    let byte_price = u128::from(profile.transfer_nanodollars_per_gib)
        + u128::from(profile.retrieval_nanodollars_per_gib);
    let mut rows = Vec::new();
    for (task, op) in pairs() {
        let key = [op.name(), task.name()];
        let mut row = Figures {
            // `needed` has checked that these series are there.
            calls: at(&calls, &key).unwrap_or(0),
            bytes: at(&bytes, &key).unwrap_or(0),
            cancelled: at(&cancelled, &key),
            retries: at(&retries, &key),
            wire_bytes_sent: at(&wire_sent, &key),
            wire_bytes_received: at(&wire_received, &key),
            ..Figures::default()
        };
        for kind in AttemptKind::ALL {
            let n = at(&attempts, &[key[0], key[1], kind.name()]).unwrap_or(0);
            if n == 0 {
                continue;
            }
            row.attempts_by_kind.insert(kind.name(), n);
            add(&mut row.attempts, n, "the attempts of a task")?;
            let cost = profile
                .op_nanodollars(billed_as(op, kind))
                .checked_mul(n)
                .ok_or(Overflow("the request cost of a task"))?;
            add(
                &mut row.cost.request_nanodollars,
                cost,
                "the request cost of a task",
            )?;
        }
        for class in StoreErrorClass::ALL {
            let n = at(&errors, &[key[0], key[1], class.name()]).unwrap_or(0);
            if n > 0 {
                row.failed_calls_by_class.insert(class.name(), n);
                add(&mut row.failed_calls, n, "the failed calls of a task")?;
            }
        }
        if op == StoreOp::Get && byte_price > 0 {
            row.cost.bytes = Some(
                Exact::of_bytes(row.bytes, byte_price)
                    .ok_or(Overflow("the byte cost of a task"))?,
            );
        }
        if row.calls > 0 && row.attempts == 0 {
            row.reason = Some(NO_ATTEMPTS);
        }
        row.print_costs("the byte cost of a task", "the cost of a task")?;
        rows.push((task, op, row));
    }
    Ok(rows)
}

fn group(
    tasks: &[StoreTask],
    rows: &[(StoreTask, StoreOp, Figures)],
) -> Result<TaskGroup, Overflow> {
    // A cost that one part does not have, the sum does not have.
    let sum = |sum: Option<Exact>, more: Option<Exact>, what| match (sum, more) {
        (Some(a), Some(b)) => a.plus(b).map(Some).ok_or(Overflow(what)),
        _ => Ok(None),
    };
    let print = |cost: Option<Exact>, what| {
        cost.map(|cost| round_down(cost, 1).ok_or(Overflow(what)))
            .transpose()
    };
    let reason = |cost: Option<Exact>| cost.is_none().then_some(NO_ATTEMPTS);

    let mut parts = Vec::new();
    let mut total = Some(Exact::default());
    for task in tasks {
        let mut attempts = 0;
        let mut cost = Some(Exact::default());
        for (_, _, row) in rows.iter().filter(|(of, _, _)| of == task) {
            add(&mut attempts, row.attempts, "the attempts of a task")?;
            cost = sum(cost, row.exact()?, "the cost of a task")?;
        }
        total = sum(total, cost, "the cost of several tasks")?;
        parts.push(TaskCost {
            task: task.name(),
            attempts,
            nanodollars: print(cost, "the cost of a task")?,
            reason: reason(cost),
        });
    }
    Ok(TaskGroup {
        tasks: parts,
        nanodollars: print(total, "the cost of several tasks")?,
        reason: reason(total),
        exact: total,
    })
}

/// A family by `signal`, every one of `signals` present.
fn by_signal(
    reading: &Reading,
    family: &Family,
    signals: &[&'static str],
) -> anyhow::Result<BTreeMap<String, u64>> {
    let counts = reading.needed(family, signals.iter().map(|signal| vec![*signal]))?;
    Ok(counts
        .into_iter()
        .filter_map(|(key, n)| Some((key.into_iter().next()?, n)))
        .collect())
}

fn data_puts(reading: &Reading) -> anyhow::Result<DataPuts> {
    let mut puts = DataPuts {
        rows: Vec::new(),
        zero_rows: 0,
        data_puts: 0,
        body_bytes: 0,
    };
    for (trigger, objects, bytes) in &reading::DATA_PUTS {
        let objects = by_signal(reading, objects, &reading::SIGNALS)?;
        let bytes = by_signal(reading, bytes, &reading::SIGNALS)?;
        for signal in reading::SIGNALS {
            let row = DataPutRow {
                trigger,
                signal,
                data_puts: objects.get(signal).copied().unwrap_or(0),
                body_bytes: bytes.get(signal).copied().unwrap_or(0),
            };
            add(
                &mut puts.data_puts,
                row.data_puts,
                "the sum of the data PUTs",
            )?;
            add(
                &mut puts.body_bytes,
                row.body_bytes,
                "the sum of the data PUT bytes",
            )?;
            if row.data_puts == 0 && row.body_bytes == 0 {
                puts.zero_rows += 1;
            } else {
                puts.rows.push(row);
            }
        }
    }
    Ok(puts)
}

fn storage(inventory: &Inventory, prices: &StorePrices) -> anyhow::Result<(Storage, PerGibMonth)> {
    let total = &inventory.total;
    let mut storage = Storage {
        complete: false,
        incomplete: Vec::new(),
        left_out: total.left_out.clone(),
        rows: Vec::new(),
        objects: total.objects,
        bytes: total.bytes,
        priced_bytes: 0,
        unpriced_bytes: 0,
        nanodollars_per_month: None,
    };
    let overflow = || Overflow("the storage cost");
    let mut exact = Exact::default();
    for class in &inventory.storage_classes {
        let price = class
            .storage_class
            .as_deref()
            .and_then(StorageClass::from_name)
            .and_then(|class| prices.storage_nanodollars_per_gib_month.get(&class));
        let mut cost = None;
        match price {
            Some(&price) => {
                let part = Exact::of_bytes(class.bytes, u128::from(price)).ok_or_else(overflow)?;
                exact = exact.plus(part).ok_or_else(overflow)?;
                storage.nanodollars_per_month = Some(round_down(exact, 1).ok_or_else(overflow)?);
                add(&mut storage.priced_bytes, class.bytes, "the priced bytes")?;
                cost = Some(round_down(part, 1).ok_or_else(overflow)?);
            }
            None => add(
                &mut storage.unpriced_bytes,
                class.bytes,
                "the unpriced bytes",
            )?,
        }
        storage.rows.push(StorageRow {
            storage_class: class.storage_class.clone(),
            objects: class.objects,
            bytes: class.bytes,
            nanodollars_per_month: cost,
        });
    }
    if !storage.left_out.is_empty() {
        storage.incomplete.push(format!(
            "the inventory leaves out the rows {}",
            storage.left_out.join(", ")
        ));
    }
    if !inventory.prefix.is_empty() {
        storage.incomplete.push(format!(
            "the inventory covers only the keys under {:?}",
            inventory.prefix
        ));
    }
    if storage.unpriced_bytes > 0 {
        storage.incomplete.push(format!(
            "{} bytes have no storage price and are not in the cost",
            storage.unpriced_bytes
        ));
    }
    storage.complete = storage.incomplete.is_empty();

    let cost = if storage.priced_bytes == 0 {
        UnitCost::none("the inventory holds no byte that the profile prices")
    } else {
        UnitCost {
            // The mean of prices that fit 64 bits fits too.
            nanodollars: exact
                .times(BYTES_PER_GIB)
                .and_then(|cost| round_down(cost, storage.priced_bytes)),
            reason: None,
        }
    };
    let unit = PerGibMonth {
        complete: cost.nanodollars.map(|_| storage.complete),
        cost,
    };
    Ok((storage, unit))
}

/// The attempts of every task together, by operation and kind.
fn attempts_by_kind(
    rows: &[(StoreTask, StoreOp, Figures)],
) -> Result<Vec<(StoreOp, AttemptKind, u64)>, Overflow> {
    let mut attempts = Vec::new();
    for op in StoreOp::ALL {
        for kind in AttemptKind::ALL {
            let mut sum = 0;
            for (_, _, row) in rows.iter().filter(|(_, of, _)| *of == op) {
                let n = row.attempts_by_kind.get(kind.name()).copied();
                add(&mut sum, n.unwrap_or(0), "the attempts of a kind")?;
            }
            if sum > 0 {
                attempts.push((op, kind, sum));
            }
        }
    }
    Ok(attempts)
}

/// A bill to join: the arguments, what was read, and whether its window was
/// checked against the scrapes.
pub struct BillToJoin<'a> {
    pub input: &'a BillInput<'a>,
    pub export: Export,
    pub request_hours: Window,
    pub checked_against_scrapes: bool,
}

/// Compute the report. `inputs` is stamped into it as it is.
pub fn compute(
    reading: &Reading,
    inputs: Inputs,
    prices: &StorePrices,
    inventory: Option<&Inventory>,
    bill: Option<BillToJoin<'_>>,
) -> anyhow::Result<Report> {
    let profile = &prices.profile;
    let rows = request_figures(reading, profile)?;
    let mut total = Figures {
        cancelled: Some(0),
        retries: Some(0),
        wire_bytes_sent: Some(0),
        wire_bytes_received: Some(0),
        ..Figures::default()
    };
    for (_, _, row) in &rows {
        total.add(row)?;
    }
    total.print_costs("the sum of the byte costs", "the sum of the costs")?;
    let not_counted = [
        (total.cancelled, reading::CANCELLED),
        (total.retries, reading::RETRIES),
        (total.wire_bytes_sent, reading::WIRE_SENT),
        (total.wire_bytes_received, reading::WIRE_RECEIVED),
    ]
    .into_iter()
    .filter(|(sum, _)| sum.is_none())
    .map(|(_, family)| family.name)
    .collect();

    let control_plane = at(&reading.needed(&reading::CONTROL_PLANE, [vec![]])?, &[]).unwrap_or(0);
    let control_plane = ControlPlane {
        requests: control_plane,
        nanodollars: profile
            .op_nanodollars(CostedStoreOp::Get)
            .checked_mul(control_plane)
            .ok_or(Overflow("the control-plane cost"))?,
    };

    // The server renders no ingest family in a mode without ingest. Any other
    // process must have them all.
    let runs_ingest =
        !matches!(reading.mode.as_str(), "query" | "maintain") || reading.in_either(&reading::ROWS);
    let (probes, puts, rows_by_signal) = if runs_ingest {
        (
            Some(by_signal(
                reading,
                &reading::PROBES,
                &reading::PROBE_SIGNALS,
            )?),
            Some(data_puts(reading)?),
            Some(by_signal(reading, &reading::ROWS, &reading::SIGNALS)?),
        )
    } else {
        (None, None, None)
    };

    let ingest = group(&INGEST_TASKS, &rows)?;
    let mut ingested = None;
    let row_cost = match &rows_by_signal {
        None => UnitCost::none(format!(
            "a {} process runs no ingest and counts no row",
            reading.mode
        )),
        Some(by_signal) => {
            let sum = ingested.insert(0);
            for n in by_signal.values() {
                add(sum, *n, "the sum of the rows")?;
            }
            UnitCost::of(
                &ingest,
                1_000_000_000,
                *sum,
                "no row was admitted between the scrapes",
            )
        }
    };

    let query = group(&QUERY_TASKS, &rows)?;
    let mut queries = 0;
    let mut by_class: BTreeMap<String, u64> = BTreeMap::new();
    // No series before the first query, so none is asked for.
    for (key, n) in reading.needed(&reading::QUERIES, [])? {
        add(&mut queries, n, "the sum of the queries")?;
        if let Some(class) = key.into_iter().nth(1) {
            add(
                by_class.entry(class).or_default(),
                n,
                "the queries of a class",
            )?;
        }
    }

    let (storage, per_gib_month) = match inventory {
        Some(inventory) => {
            let (storage, unit) = storage(inventory, prices)?;
            (Some(storage), unit)
        }
        None => (
            None,
            PerGibMonth {
                cost: UnitCost::none("no inventory was given"),
                complete: None,
            },
        ),
    };

    let background = group(&BACKGROUND_TASKS, &rows)?;
    let apart = group(&APART_TASKS, &rows)?;
    let (report_version, bill) = match bill {
        Some(bill) => {
            let joined = join::join(
                bill.input,
                bill.export,
                bill.request_hours,
                bill.checked_against_scrapes,
                &attempts_by_kind(&rows)?,
                profile,
            )?;
            (BILL_REPORT_VERSION, Bill::Joined(Box::new(joined)))
        }
        None => (
            REPORT_VERSION,
            Bill::NotJoined {
                joined: false,
                line: "no bill joined",
            },
        ),
    };
    let all = rows.len();
    let rows: Vec<RequestRow> = rows
        .into_iter()
        .filter(|(_, _, figures)| !figures.is_zero())
        .map(|(task, op, figures)| RequestRow {
            task: task.name(),
            op: op.name(),
            figures,
        })
        .collect();
    Ok(Report {
        report_version,
        inputs,
        profile: Profile {
            requests: profile.clone(),
            storage_nanodollars_per_gib_month: prices.storage_nanodollars_per_gib_month.clone(),
        },
        pricing: Pricing {
            rule: PRICING_RULE,
            rounding: ROUNDING,
        },
        requests: Requests {
            zero_rows: all - rows.len(),
            rows,
            total,
            not_counted,
            idempotency_probe_gets: probes,
            control_plane,
        },
        ingest_data_puts: puts,
        unit_costs: UnitCosts {
            per_billion_rows: PerBillionRows {
                cost: row_cost,
                of: ingest,
                basis: ROWS_BASIS,
                rows_admitted: ingested,
                rows_admitted_by_signal: rows_by_signal,
            },
            per_thousand_queries: PerThousandQueries {
                cost: UnitCost::of(
                    &query,
                    1_000,
                    queries,
                    "no query completed between the scrapes",
                ),
                of: query,
                basis: QUERIES_BASIS,
                queries,
                queries_by_workload_class: by_class,
                split_by_workload_class: false,
            },
            per_gib_month,
        },
        background,
        apart,
        storage,
        not_measured: NOT_MEASURED.to_vec(),
        bill,
    })
}
