//! Investigation receipts: the attributes a query-audit record carries about
//! what a statement read, spent and returned (ADR-5060 decision 8).
//!
//! A query surface fills in a [`QueryReceipt`] and submits it with its record
//! through [`crate::query_audit_event_with_receipt`]. The receipt becomes
//! attributes in one place, [`QueryReceipt::attrs`], under one rule: a field
//! the surface could not supply is left off the record and named in
//! `query.receipt.unknown`, and a field that does not apply to the statement is
//! left off and not named. Neither is ever written as a zero, an empty digest
//! or a placeholder, so a reader tells "none" from "this writer could not
//! tell".
//!
//! `query.fingerprint` and `query.result.key_id` are the two fields no surface
//! fills in: [`ReceiptSink`] adds them on the way to the pipeline.
//!
//! # Attributes
//!
//! Every value is a string. `<table>` is one of `samples`, `logs`, `spans`,
//! `alerts`, `audit` and `exemplars`, and `<phase>` one of `resolve`, `plan`, `probe`,
//! `scan`, `keyIndex`, `fetch` and `rollup`, so the set of key names is
//! closed. A record written before a phase was added has no key for it, which
//! says that its writer did not know the phase.
//!
//! A receipt may add:
//!
//! - `query.receipt.version`
//! - `query.receipt.unknown`
//! - `query.window.basis`
//! - `query.fingerprint`
//! - `query.objects.digest`
//! - `query.objects.count`
//! - `query.objects.<table>.digest`
//! - `query.objects.<table>.count`
//! - `query.objects.<table>.head`
//! - `query.erasure.digest`
//! - `query.erasure.count`
//! - `query.coverage`
//! - `query.coverage.skipped`
//! - `query.strategy`
//! - `query.strategy.count_index`
//! - `query.budgets.requested`
//! - `query.budgets.enforced`
//! - `query.budgets.report`
//! - `query.budgets.exceeded`
//! - `query.cost.<phase>`
//! - `query.cost.total`
//! - `query.cost.basis`
//! - `query.outcome`
//! - `query.refusal`
//! - `query.result.digest`
//! - `query.result.digest.rows`
//! - `query.result.rows`
//! - `query.result.state`
//! - `query.result.unstable`
//! - `query.result.key_id`
//!
//! The values are specified in `docs/guides/audit.md`, "Receipt attributes".

use std::sync::Arc;

use ravel_catalog::{HeadIdentity, SnapshotParts};
use ravel_logseg::AttrValue;
use ravel_types::TenantHash;

use crate::audit_pipeline::{AuditEvent, QueryAuditSink};
use crate::error::Result;
use crate::query_audit::{QueryTextRedactor, event_language, event_text};
use crate::result_digest::RESULT_DIGEST_VERSION;

/// The value of `query.receipt.version`.
pub const RECEIPT_VERSION: &str = "1";
/// `attrs` key holding [`RECEIPT_VERSION`] on every record this build writes.
pub const ATTR_RECEIPT_VERSION: &str = "query.receipt.version";
/// `attrs` key holding the receipt fields the writer could not supply.
pub const ATTR_RECEIPT_UNKNOWN: &str = "query.receipt.unknown";
/// `attrs` key holding the keyed statement fingerprint [`ReceiptSink`] adds.
pub const ATTR_FINGERPRINT: &str = "query.fingerprint";
/// `attrs` key holding the id of the receipt keys [`ReceiptSink`] adds.
pub const ATTR_RESULT_KEY_ID: &str = "query.result.key_id";

/// What every receipt attribute key starts with. `query.receipt.unknown` names
/// a field by its key without it.
const ATTR_PREFIX: &str = "query.";

/// The version prefix of `query.fingerprint` and `query.erasure.digest`.
const KEYED_DIGEST_VERSION: &str = "v1";

const RESULT_KEY_CONTEXT: &str = "ravel audit receipt result digest v1";
const FINGERPRINT_KEY_CONTEXT: &str = "ravel audit receipt fingerprint v1";
const ERASURE_KEY_CONTEXT: &str = "ravel audit receipt erasure digest v1";
const KEY_ID_CONTEXT: &str = "ravel audit receipt key id v1";

/// The context `ravel_mcp::cursor::segment_set_digest` hashes under, so an
/// object-set digest equals the one an MCP cursor pins for the same set.
const OBJECT_SET_CONTEXT: &str = "ravel-sql resolved segment set v1";

/// The keys a deployment's receipts are made under, each derived from the
/// audit token key under its own BLAKE3 context.
pub struct ReceiptKeys {
    result: [u8; 32],
    fingerprint: [u8; 32],
    erasure: [u8; 32],
    key_id: String,
}

impl std::fmt::Debug for ReceiptKeys {
    /// Names the public key id only: the keys must not reach a log line.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReceiptKeys")
            .field("key_id", &self.key_id)
            .finish_non_exhaustive()
    }
}

impl ReceiptKeys {
    /// The receipt keys derived from `token_key`, the audit token key.
    pub fn derive(token_key: &[u8; 32]) -> Self {
        let id = blake3::derive_key(KEY_ID_CONTEXT, token_key);
        ReceiptKeys {
            result: blake3::derive_key(RESULT_KEY_CONTEXT, token_key),
            fingerprint: blake3::derive_key(FINGERPRINT_KEY_CONTEXT, token_key),
            erasure: blake3::derive_key(ERASURE_KEY_CONTEXT, token_key),
            key_id: hex::encode(&id[..4]),
        }
    }

    /// The value of `query.result.key_id`: 8 hex characters naming these keys.
    pub fn key_id(&self) -> &str {
        &self.key_id
    }

    /// `tenant`'s own keys, so two tenants with equal results, statements or
    /// erasures have different digests.
    pub fn for_tenant(&self, tenant: &TenantHash) -> TenantReceiptKeys {
        let scoped = |key: &[u8; 32]| *blake3::keyed_hash(key, &tenant.0).as_bytes();
        TenantReceiptKeys {
            result: scoped(&self.result),
            fingerprint: scoped(&self.fingerprint),
            erasure: scoped(&self.erasure),
        }
    }
}

/// One tenant's receipt keys ([`ReceiptKeys::for_tenant`]).
pub struct TenantReceiptKeys {
    /// The key of [`crate::result_digest::ResultDigester`].
    pub result: [u8; 32],
    fingerprint: [u8; 32],
    /// The key of [`erasure_digest`].
    pub erasure: [u8; 32],
}

impl std::fmt::Debug for TenantReceiptKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TenantReceiptKeys").finish_non_exhaustive()
    }
}

/// The catalog HEAD one signal table's resolve read,
/// `query.objects.<table>.head`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatalogHead {
    /// The resolve read no usable HEAD, so it listed every object it returned:
    /// what [`SnapshotParts::head`] reports as `None`.
    None,
    Read(HeadIdentity),
}

impl CatalogHead {
    /// The HEAD behind `parts`, which has to be the value a resolve returned:
    /// one rebuilt with [`SnapshotParts::new`] has dropped it.
    pub fn of(parts: &SnapshotParts) -> Self {
        parts
            .head()
            .map_or(CatalogHead::None, |head| CatalogHead::Read(*head))
    }

    fn render(self) -> String {
        match self {
            CatalogHead::None => "none".to_string(),
            CatalogHead::Read(head) => head.to_string(),
        }
    }
}

/// A set of data objects a statement read: the digest of their keys, how many
/// there are, and the catalog HEAD behind them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ObjectSet {
    pub digest: [u8; 32],
    pub count: u64,
    /// The HEAD the resolve that returned the set read. `None` when the
    /// surface cannot tell, and for a set that is not one table's.
    pub head: Option<CatalogHead>,
}

impl ObjectSet {
    /// The set of `keys`, whatever order they come in and however often each
    /// is repeated.
    pub fn of<'a>(keys: impl Iterator<Item = &'a str>) -> Self {
        let keys = distinct(keys);
        ObjectSet {
            digest: hash_object_keys(&keys),
            count: keys.len() as u64,
            head: None,
        }
    }

    /// This set as returned by a resolve that read `head`.
    #[must_use]
    pub fn read_from(mut self, head: Option<CatalogHead>) -> Self {
        self.head = head;
        self
    }
}

/// The digest of a set of data-object keys: BLAKE3-256 in derive-key mode over
/// each distinct key, sorted, behind its `u32` little-endian byte length. The
/// same construction as `ravel_mcp::cursor::segment_set_digest`.
pub fn object_set_digest<'a>(keys: impl Iterator<Item = &'a str>) -> [u8; 32] {
    hash_object_keys(&distinct(keys))
}

fn distinct<'a>(keys: impl Iterator<Item = &'a str>) -> Vec<&'a str> {
    let mut keys: Vec<&str> = keys.collect();
    keys.sort_unstable();
    keys.dedup();
    keys
}

fn hash_object_keys(keys: &[&str]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new_derive_key(OBJECT_SET_CONTEXT);
    for key in keys {
        // A data-object key is a short fixed layout, nowhere near `u32::MAX`
        // bytes.
        let len = u32::try_from(key.len()).unwrap_or(u32::MAX);
        hasher.update(&len.to_le_bytes());
        hasher.update(key.as_bytes());
    }
    *hasher.finalize().as_bytes()
}

/// The erasure predicates pending in the snapshots a statement read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ErasureSet {
    /// Distinct predicates. Zero says the resolve looked and found none.
    pub count: u64,
    /// [`erasure_digest`] of them, or `None` with no key to make it under.
    pub digest: Option<[u8; 16]>,
}

impl ErasureSet {
    /// The set of `predicates`, each in its canonical encoding, digested under
    /// `key` ([`TenantReceiptKeys::erasure`]) when there is one.
    pub fn of(key: Option<&[u8; 32]>, mut predicates: Vec<Vec<u8>>) -> Self {
        predicates.sort_unstable();
        predicates.dedup();
        ErasureSet {
            count: predicates.len() as u64,
            digest: key.map(|key| hash_erasure(key, &predicates)),
        }
    }
}

/// The keyed digest of a set of pending erasure predicates, each in its
/// canonical encoding: the first 16 bytes of the keyed hash over each distinct
/// encoding, sorted, behind its `u64` little-endian length. Keyed because a
/// predicate's matcher values are personal data a plain hash would let a reader
/// guess.
pub fn erasure_digest(key: &[u8; 32], mut predicates: Vec<Vec<u8>>) -> [u8; 16] {
    predicates.sort_unstable();
    predicates.dedup();
    hash_erasure(key, &predicates)
}

fn hash_erasure(key: &[u8; 32], distinct: &[Vec<u8>]) -> [u8; 16] {
    let mut hasher = blake3::Hasher::new_keyed(key);
    for predicate in distinct {
        hasher.update(&(predicate.len() as u64).to_le_bytes());
        hasher.update(predicate);
    }
    first_16(hasher.finalize())
}

fn first_16(hash: blake3::Hash) -> [u8; 16] {
    let mut out = [0u8; 16];
    out.copy_from_slice(&hash.as_bytes()[..16]);
    out
}

/// Where a record's window came from, `query.window.basis`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowBasis {
    /// The request's own start and end, its defaults filled in.
    Request,
    /// One evaluation instant.
    Instant,
    /// The window the engine reads for the request: from the earliest start to
    /// the latest end of its selectors' windows, each widened or moved from
    /// the request's times by its lookback, range, offset and `@`. For an SQL
    /// alert rule, the lookback window up to the tick, which no caller
    /// requested.
    Read,
    /// The statement's own text.
    Statement,
    /// A snapshot pinned earlier. The record carries no window.
    Pinned,
    /// The statement has no window, and neither does the record.
    None,
}

impl WindowBasis {
    pub fn as_str(self) -> &'static str {
        match self {
            WindowBasis::Request => "request",
            WindowBasis::Instant => "instant",
            WindowBasis::Read => "read",
            WindowBasis::Statement => "statement",
            WindowBasis::Pinned => "pinned",
            WindowBasis::None => "none",
        }
    }

    /// Whether a record of this basis carries the two window attributes.
    pub fn has_window(self) -> bool {
        !matches!(self, WindowBasis::Pinned | WindowBasis::None)
    }
}

/// A signal table a receipt names in an attribute key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceiptTable {
    Samples,
    Logs,
    Spans,
    Alerts,
    Audit,
    Exemplars,
}

impl ReceiptTable {
    pub const ALL: [ReceiptTable; 6] = [
        ReceiptTable::Samples,
        ReceiptTable::Logs,
        ReceiptTable::Spans,
        ReceiptTable::Alerts,
        ReceiptTable::Audit,
        ReceiptTable::Exemplars,
    ];

    pub fn name(self) -> &'static str {
        match self {
            ReceiptTable::Samples => "samples",
            ReceiptTable::Logs => "logs",
            ReceiptTable::Spans => "spans",
            ReceiptTable::Alerts => "alerts",
            ReceiptTable::Audit => "audit",
            ReceiptTable::Exemplars => "exemplars",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|table| table.name() == name)
    }
}

/// The data objects one signal table's resolve returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableObjects {
    pub table: ReceiptTable,
    pub objects: ObjectSet,
}

/// Whether every cluster a statement fanned out to answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceiptCoverage {
    Complete,
    Partial { skipped: u64 },
}

/// One budget's value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BudgetLimit {
    Bounded(u64),
    Unlimited,
}

/// The three per-query budgets; a `None` member is left out of the attribute.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BudgetFigures {
    pub bytes: Option<BudgetLimit>,
    pub requests: Option<BudgetLimit>,
    pub segments: Option<BudgetLimit>,
}

impl BudgetFigures {
    fn render(&self) -> String {
        [
            ("bytes", self.bytes),
            ("requests", self.requests),
            ("segments", self.segments),
        ]
        .into_iter()
        .filter_map(|(name, limit)| {
            Some(match limit? {
                BudgetLimit::Bounded(max) => format!("{name}={max}"),
                BudgetLimit::Unlimited => format!("{name}=unlimited"),
            })
        })
        .collect::<Vec<_>>()
        .join(",")
    }
}

/// A phase of a query a receipt names in an attribute key: the names of
/// `ravel_query::QueryPhase`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceiptPhase {
    Resolve,
    Plan,
    Probe,
    Scan,
    KeyIndex,
    Fetch,
    Rollup,
}

impl ReceiptPhase {
    pub const ALL: [ReceiptPhase; 7] = [
        ReceiptPhase::Resolve,
        ReceiptPhase::Plan,
        ReceiptPhase::Probe,
        ReceiptPhase::Scan,
        ReceiptPhase::KeyIndex,
        ReceiptPhase::Fetch,
        ReceiptPhase::Rollup,
    ];

    pub fn name(self) -> &'static str {
        match self {
            ReceiptPhase::Resolve => "resolve",
            ReceiptPhase::Plan => "plan",
            ReceiptPhase::Probe => "probe",
            ReceiptPhase::Scan => "scan",
            ReceiptPhase::KeyIndex => "keyIndex",
            ReceiptPhase::Fetch => "fetch",
            ReceiptPhase::Rollup => "rollup",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|phase| phase.name() == name)
    }
}

/// Object-store requests and GET response bytes as transferred, over every
/// attempt a statement ran.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RequestFigures {
    pub get: u64,
    pub list: u64,
    pub head: u64,
    pub wire_bytes: u64,
}

impl RequestFigures {
    fn render(&self) -> String {
        format!(
            "get={},list={},head={},wire_bytes={}",
            self.get, self.list, self.head, self.wire_bytes
        )
    }
}

/// One phase's cost. The two `retried` figures are the share of `figures` a
/// discarded attempt spent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PhaseCost {
    pub phase: ReceiptPhase,
    pub figures: RequestFigures,
    pub retried: u64,
    pub retried_wire_bytes: u64,
}

/// What a statement spent, `query.cost.*`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReceiptCost {
    /// Split by the phase that issued the requests.
    Phases(Vec<PhaseCost>),
    /// One total, for an exit that has no split: it says nothing about retries.
    Pooled(RequestFigures),
}

/// Why a statement was refused, `query.refusal`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    PartialCoverage,
    BudgetBytes,
    BudgetRequests,
    BudgetSegments,
    RowCap,
    /// The cursor of a later page no longer holds.
    CursorPin,
    Capability,
    Admission,
}

impl Refusal {
    pub fn as_str(self) -> &'static str {
        match self {
            Refusal::PartialCoverage => "partial_coverage",
            Refusal::BudgetBytes => "budget_bytes",
            Refusal::BudgetRequests => "budget_requests",
            Refusal::BudgetSegments => "budget_segments",
            Refusal::RowCap => "row_cap",
            Refusal::CursorPin => "cursor_pin",
            Refusal::Capability => "capability",
            Refusal::Admission => "admission",
        }
    }
}

/// How a statement ended, `query.outcome`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceiptOutcome {
    Ok,
    Error,
    /// Refused, with the code when one of [`Refusal`]'s fits.
    Refused(Option<Refusal>),
    Timeout,
    Canceled,
}

impl ReceiptOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            ReceiptOutcome::Ok => "ok",
            ReceiptOutcome::Error => "error",
            ReceiptOutcome::Refused(_) => "refused",
            ReceiptOutcome::Timeout => "timeout",
            ReceiptOutcome::Canceled => "canceled",
        }
    }
}

/// Whether the caller got the whole result and the digest covers it,
/// `query.result.state`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResultState {
    /// The caller got every row and the digest covers every row.
    Complete,
    /// The caller got fewer rows than the statement has: a row cap cut the
    /// result, or the response dropped rows to fit its size.
    Truncated,
    /// The digest stops at its own row cap, before the last row the caller
    /// got.
    TruncatedDigest,
    /// The rows emitted before a stream ended early.
    Incomplete,
    /// No digest: the process holds no key to make one under.
    NoKey,
    /// No digest: the statement failed, was refused before its rows were
    /// handed on, or was only explained.
    None,
}

impl ResultState {
    pub fn as_str(self) -> &'static str {
        match self {
            ResultState::Complete => "complete",
            ResultState::Truncated => "truncated",
            ResultState::TruncatedDigest => "truncated_digest",
            ResultState::Incomplete => "incomplete",
            ResultState::NoKey => "no_key",
            ResultState::None => "none",
        }
    }
}

/// Why a repeat run over the same objects may give another digest,
/// `query.result.unstable`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ResultInstability {
    /// An aggregate or window function anywhere in the plan returns a float,
    /// whose value depends on partition and merge order.
    FloatAggregate,
    /// An aggregate whose value depends on the order it reads its rows in,
    /// with no order that fixes it.
    OrderDependentAggregate,
    /// A window function over an order that leaves ties.
    OrderDependentWindow,
    /// A row cap or `LIMIT` with no total order chose the rows.
    UnorderedLimit,
}

impl ResultInstability {
    pub fn as_str(self) -> &'static str {
        match self {
            ResultInstability::FloatAggregate => "float_aggregate",
            ResultInstability::OrderDependentAggregate => "order_dependent_aggregate",
            ResultInstability::OrderDependentWindow => "order_dependent_window",
            ResultInstability::UnorderedLimit => "unordered_limit",
        }
    }
}

/// The digest of a result's rows and how many of them it covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResultDigest {
    /// [`crate::result_digest::ResultDigester::finish`].
    pub digest: [u8; 32],
    pub rows: u64,
}

/// The result a statement returned. In state [`ResultState::None`] the other
/// fields do not apply; in any other, a `None` field is one the surface could
/// not supply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReceiptResult {
    pub state: ResultState,
    pub digest: Option<ResultDigest>,
    /// The rows the caller got. The digest covers fewer in state
    /// [`ResultState::TruncatedDigest`], and more when the response dropped
    /// rows to fit its size.
    pub rows: Option<u64>,
    /// Empty when no reason was found.
    pub unstable: Option<Vec<ResultInstability>>,
}

/// What one surface knows about the statement it is auditing. `None` is always
/// "this surface could not tell" and is named in `query.receipt.unknown`; the
/// default receipt therefore names every field.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueryReceipt {
    pub window_basis: Option<WindowBasis>,
    /// Every data object the resolve returned, over all tables.
    pub objects: Option<ObjectSet>,
    /// One entry per signal table the statement read; empty when it read none.
    pub tables: Option<Vec<TableObjects>>,
    pub erasure: Option<ErasureSet>,
    pub coverage: Option<ReceiptCoverage>,
    /// `ravel_query::PlanClass::name`.
    pub strategy: Option<&'static str>,
    /// Outputs per count-index outcome; empty when no count shortcut ran.
    pub count_index: Option<Vec<(&'static str, u64)>>,
    /// The budgets the caller named; the default when it named none.
    pub budgets_requested: Option<BudgetFigures>,
    /// The budgets the statement ran under; the default when none of the three
    /// applies to it.
    pub budgets_enforced: Option<BudgetFigures>,
    /// The report-only limits that have a value.
    pub budgets_report: Option<Vec<(&'static str, u64)>>,
    /// The report-only budgets the statement went past.
    pub budgets_exceeded: Option<Vec<&'static str>>,
    pub cost: Option<ReceiptCost>,
    pub outcome: Option<ReceiptOutcome>,
    pub result: Option<ReceiptResult>,
}

/// Collects a receipt's attributes and the names of the ones it lacks.
#[derive(Default)]
struct AttrWriter {
    attrs: Vec<(String, AttrValue)>,
    unknown: Vec<String>,
}

impl AttrWriter {
    fn put(&mut self, field: &str, value: impl Into<String>) {
        self.attrs.push((
            format!("{ATTR_PREFIX}{field}"),
            AttrValue::Str(value.into()),
        ));
    }

    fn unknown(&mut self, field: impl Into<String>) {
        self.unknown.push(field.into());
    }

    /// Writes `field` as `render` gives it, or names it unknown.
    fn known<T>(&mut self, field: &str, value: Option<T>, render: impl FnOnce(T) -> String) {
        match value {
            Some(value) => self.put(field, render(value)),
            None => self.unknown(field),
        }
    }

    /// [`Self::known`] for a list whose empty value means "does not apply".
    fn known_unless_empty(&mut self, field: &str, value: Option<String>) {
        match value {
            Some(value) if value.is_empty() => {}
            Some(value) => self.put(field, value),
            None => self.unknown(field),
        }
    }
}

fn pairs(pairs: &[(&'static str, u64)]) -> String {
    pairs
        .iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect::<Vec<_>>()
        .join(",")
}

impl QueryReceipt {
    /// This receipt's attributes, `query.receipt.version` and, when a field is
    /// missing, `query.receipt.unknown` included.
    pub fn attrs(&self) -> Vec<(String, AttrValue)> {
        let mut out = AttrWriter::default();
        // The two fields `ReceiptSink` supplies.
        out.unknown("fingerprint");
        out.unknown("result.key_id");

        out.known("window.basis", self.window_basis, |basis| {
            basis.as_str().to_string()
        });
        out.known("objects.digest", self.objects, |set| {
            hex::encode(set.digest)
        });
        out.known("objects.count", self.objects, |set| set.count.to_string());
        match &self.tables {
            Some(tables) => {
                for entry in tables {
                    let table = entry.table.name();
                    out.put(
                        &format!("objects.{table}.digest"),
                        hex::encode(entry.objects.digest),
                    );
                    out.put(
                        &format!("objects.{table}.count"),
                        entry.objects.count.to_string(),
                    );
                    out.known(
                        &format!("objects.{table}.head"),
                        entry.objects.head,
                        CatalogHead::render,
                    );
                }
            }
            None => out.unknown("objects.tables"),
        }
        out.known(
            "erasure.digest",
            self.erasure.and_then(|set| set.digest),
            |digest| format!("{KEYED_DIGEST_VERSION}:{}", hex::encode(digest)),
        );
        out.known("erasure.count", self.erasure, |set| set.count.to_string());
        match self.coverage {
            Some(ReceiptCoverage::Complete) => out.put("coverage", "complete"),
            Some(ReceiptCoverage::Partial { skipped }) => {
                out.put("coverage", "partial");
                out.put("coverage.skipped", skipped.to_string());
            }
            None => out.unknown("coverage"),
        }
        out.known("strategy", self.strategy, str::to_string);
        out.known_unless_empty(
            "strategy.count_index",
            self.count_index.as_deref().map(pairs),
        );
        out.known_unless_empty(
            "budgets.requested",
            self.budgets_requested.map(|budgets| budgets.render()),
        );
        out.known_unless_empty(
            "budgets.enforced",
            self.budgets_enforced.map(|budgets| budgets.render()),
        );
        out.known("budgets.report", self.budgets_report.as_deref(), pairs);
        out.known(
            "budgets.exceeded",
            self.budgets_exceeded.as_deref(),
            |names| names.join(","),
        );
        self.cost_attrs(&mut out);
        self.outcome_attrs(&mut out);
        self.result_attrs(&mut out);

        let AttrWriter { attrs, unknown } = out;
        let mut all = vec![(
            ATTR_RECEIPT_VERSION.to_string(),
            AttrValue::Str(RECEIPT_VERSION.to_string()),
        )];
        all.extend(attrs);
        all.extend(unknown_attr(unknown));
        all
    }

    fn cost_attrs(&self, out: &mut AttrWriter) {
        match &self.cost {
            Some(ReceiptCost::Phases(phases)) => {
                out.put("cost.basis", "phases");
                for cost in phases {
                    out.put(
                        &format!("cost.{}", cost.phase.name()),
                        format!(
                            "{},retried={},retried_wire_bytes={}",
                            cost.figures.render(),
                            cost.retried,
                            cost.retried_wire_bytes
                        ),
                    );
                }
            }
            Some(ReceiptCost::Pooled(total)) => {
                out.put("cost.basis", "pooled");
                out.put("cost.total", total.render());
            }
            None => out.unknown("cost.basis"),
        }
    }

    fn outcome_attrs(&self, out: &mut AttrWriter) {
        out.known("outcome", self.outcome, |outcome| {
            outcome.as_str().to_string()
        });
        if let Some(ReceiptOutcome::Refused(code)) = self.outcome {
            out.known("refusal", code, |code| code.as_str().to_string());
        }
    }

    fn result_attrs(&self, out: &mut AttrWriter) {
        let Some(result) = &self.result else {
            for field in [
                "result.digest",
                "result.digest.rows",
                "result.rows",
                "result.state",
                "result.unstable",
            ] {
                out.unknown(field);
            }
            return;
        };
        out.put("result.state", result.state.as_str());
        if result.state == ResultState::None {
            return;
        }
        out.known("result.digest", result.digest, |of| {
            format!("{RESULT_DIGEST_VERSION}:{}", hex::encode(of.digest))
        });
        out.known("result.digest.rows", result.digest, |of| {
            of.rows.to_string()
        });
        out.known("result.rows", result.rows, |rows| rows.to_string());
        out.known_unless_empty(
            "result.unstable",
            result.unstable.as_ref().map(|reasons| {
                reasons
                    .iter()
                    .map(|reason| reason.as_str())
                    .collect::<Vec<_>>()
                    .join(",")
            }),
        );
    }
}

/// `query.receipt.unknown` over `fields`, or nothing when there are none.
fn unknown_attr(mut fields: Vec<String>) -> Option<(String, AttrValue)> {
    fields.sort_unstable();
    fields.dedup();
    (!fields.is_empty()).then(|| {
        (
            ATTR_RECEIPT_UNKNOWN.to_string(),
            AttrValue::Str(fields.join(",")),
        )
    })
}

/// Adds the attribute `key` to `event` and takes it off
/// `query.receipt.unknown`.
fn supply(event: &mut AuditEvent, key: &str, value: String) {
    let field = key.strip_prefix(ATTR_PREFIX).unwrap_or(key);
    let mut left = Vec::new();
    event.attrs.retain(|(name, value)| {
        if name != ATTR_RECEIPT_UNKNOWN {
            return true;
        }
        if let AttrValue::Str(names) = value {
            left.extend(
                names
                    .split(',')
                    .filter(|name| *name != field)
                    .map(str::to_string),
            );
        }
        false
    });
    event.attrs.push((key.to_string(), AttrValue::Str(value)));
    event.attrs.extend(unknown_attr(left));
}

/// The characters after `tok_` in a redactor's token
/// (`ravel_promql::audit_token`).
const TOKEN_HEX_LEN: usize = 16;
const TOKEN_PREFIX: &str = "tok_";

/// The shape of a statement: its redacted text with each literal token, and
/// the quotes around it, replaced by `?`. `None` when the whole text is one
/// token, which is what the redactor makes of a statement it cannot parse:
/// such a text has no shape.
fn statement_shape(redacted: &str) -> Option<String> {
    let mut shape = String::with_capacity(redacted.len());
    let mut rest = redacted;
    while let Some(at) = rest.find(TOKEN_PREFIX) {
        let (before, from) = rest.split_at(at);
        let end = TOKEN_PREFIX.len() + TOKEN_HEX_LEN;
        let is_word = |c: char| c.is_ascii_alphanumeric() || c == '_';
        let hex = from.get(TOKEN_PREFIX.len()..end);
        let whole = hex.is_some_and(|hex| hex.bytes().all(|b| b.is_ascii_hexdigit()))
            && !before.ends_with(is_word)
            && !from[end..].starts_with(is_word);
        if !whole {
            shape.push_str(before);
            shape.push_str(TOKEN_PREFIX);
            rest = &from[TOKEN_PREFIX.len()..];
            continue;
        }
        let after = &from[end..];
        let quote = ['\'', '"']
            .into_iter()
            .find(|quote| before.ends_with(*quote) && after.starts_with(*quote));
        match quote {
            Some(_) => {
                shape.push_str(&before[..before.len() - 1]);
                rest = &after[1..];
            }
            None => {
                shape.push_str(before);
                rest = after;
            }
        }
        shape.push('?');
    }
    shape.push_str(rest);
    (shape != "?").then_some(shape)
}

/// A deployment's receipt keys, and the redactor that takes a statement's
/// literals out before its fingerprint is made when `query.text` itself is
/// recorded verbatim.
#[derive(Clone)]
pub struct ReceiptPolicy {
    pub keys: Arc<ReceiptKeys>,
    pub redactor: Arc<dyn QueryTextRedactor>,
}

impl std::fmt::Debug for ReceiptPolicy {
    /// Leaves out the redactor, which holds the token key.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReceiptPolicy")
            .field("keys", &self.keys)
            .finish_non_exhaustive()
    }
}

/// A [`QueryAuditSink`] that adds `query.fingerprint` and
/// `query.result.key_id` to every query record, and hands the receipt keys to
/// the surfaces that submit through it.
///
/// One instance wraps the process's one pipeline, inside the redacting sink,
/// so every surface's record is fingerprinted without the surface taking part.
pub struct ReceiptSink {
    inner: Arc<dyn QueryAuditSink>,
    keys: Arc<ReceiptKeys>,
    /// `Some` when the events this sink receives carry verbatim text.
    redactor: Option<Arc<dyn QueryTextRedactor>>,
}

impl ReceiptSink {
    /// Wrap `inner`. `redactor` is `None` only when every event has already
    /// been through one.
    pub fn new(
        inner: Arc<dyn QueryAuditSink>,
        keys: Arc<ReceiptKeys>,
        redactor: Option<Arc<dyn QueryTextRedactor>>,
    ) -> Self {
        ReceiptSink {
            inner,
            keys,
            redactor,
        }
    }

    fn add_keyed_fields(&self, event: &mut AuditEvent) {
        if !event
            .attrs
            .iter()
            .any(|(name, _)| name == ATTR_RECEIPT_VERSION)
        {
            return;
        }
        if let Some(text) = event_text(event) {
            let redacted = match &self.redactor {
                Some(redactor) => redactor.redact(&event_language(event), &text),
                None => text,
            };
            if let Some(shape) = statement_shape(&redacted) {
                let key = self.keys.for_tenant(&event.tenant).fingerprint;
                let hash = first_16(blake3::keyed_hash(&key, shape.as_bytes()));
                supply(
                    event,
                    ATTR_FINGERPRINT,
                    format!("{KEYED_DIGEST_VERSION}:{}", hex::encode(hash)),
                );
            }
        }
        supply(event, ATTR_RESULT_KEY_ID, self.keys.key_id().to_string());
    }
}

#[async_trait::async_trait]
impl QueryAuditSink for ReceiptSink {
    async fn submit(&self, mut event: AuditEvent) -> Result<()> {
        self.add_keyed_fields(&mut event);
        self.inner.submit(event).await
    }

    fn receipt_keys(&self) -> Option<Arc<ReceiptKeys>> {
        Some(Arc::clone(&self.keys))
    }

    fn records(&self) -> bool {
        self.inner.records()
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use crate::query_audit::{
        AuditTextPolicy, QueryStatus, query_audit_event, query_audit_event_with_receipt,
    };

    const TENANT: TenantHash = TenantHash([3; 16]);

    fn value<'a>(attrs: &'a [(String, AttrValue)], key: &str) -> Option<&'a str> {
        let mut found = attrs.iter().filter(|(name, _)| name == key);
        let value = found.next().map(|(_, value)| match value {
            AttrValue::Str(text) => text.as_str(),
            other => panic!("{key} is not a string: {other:?}"),
        });
        assert!(found.next().is_none(), "{key} is written once");
        value
    }

    fn unknown(attrs: &[(String, AttrValue)]) -> Vec<&str> {
        value(attrs, ATTR_RECEIPT_UNKNOWN)
            .map(|names| names.split(',').collect())
            .unwrap_or_default()
    }

    fn set(byte: u8, count: u64) -> ObjectSet {
        ObjectSet {
            digest: [byte; 32],
            count,
            head: None,
        }
    }

    /// A receipt with every field supplied.
    fn full() -> QueryReceipt {
        QueryReceipt {
            window_basis: Some(WindowBasis::Request),
            objects: Some(set(1, 7)),
            tables: Some(
                ReceiptTable::ALL
                    .into_iter()
                    .map(|table| TableObjects {
                        table,
                        objects: set(2, 3).read_from(Some(CatalogHead::None)),
                    })
                    .collect(),
            ),
            erasure: Some(ErasureSet {
                count: 1,
                digest: Some([4; 16]),
            }),
            coverage: Some(ReceiptCoverage::Partial { skipped: 2 }),
            strategy: Some("exhaustive_scan"),
            count_index: Some(vec![("covered", 2), ("scanned", 0)]),
            budgets_requested: Some(BudgetFigures {
                bytes: Some(BudgetLimit::Bounded(10)),
                requests: None,
                segments: Some(BudgetLimit::Bounded(5)),
            }),
            budgets_enforced: Some(BudgetFigures {
                bytes: Some(BudgetLimit::Bounded(10)),
                requests: Some(BudgetLimit::Unlimited),
                segments: Some(BudgetLimit::Bounded(5)),
            }),
            budgets_report: Some(vec![("requestsCommitRate", 9)]),
            budgets_exceeded: Some(vec!["requestsCommitRate", "wireBytes"]),
            cost: Some(ReceiptCost::Phases(
                ReceiptPhase::ALL
                    .into_iter()
                    .map(|phase| PhaseCost {
                        phase,
                        figures: RequestFigures {
                            get: 1,
                            list: 2,
                            head: 3,
                            wire_bytes: 4,
                        },
                        retried: 5,
                        retried_wire_bytes: 6,
                    })
                    .collect(),
            )),
            outcome: Some(ReceiptOutcome::Refused(Some(Refusal::BudgetBytes))),
            result: Some(ReceiptResult {
                state: ResultState::Truncated,
                digest: Some(ResultDigest {
                    digest: [5; 32],
                    rows: 9,
                }),
                rows: Some(8),
                unstable: Some(vec![
                    ResultInstability::FloatAggregate,
                    ResultInstability::OrderDependentAggregate,
                    ResultInstability::OrderDependentWindow,
                    ResultInstability::UnorderedLimit,
                ]),
            }),
        }
    }

    #[test]
    fn a_full_receipt_writes_the_specified_values() {
        let attrs = full().attrs();
        let expected = [
            ("query.receipt.version", "1".to_string()),
            ("query.window.basis", "request".to_string()),
            ("query.objects.digest", "01".repeat(32)),
            ("query.objects.count", "7".to_string()),
            ("query.objects.logs.digest", "02".repeat(32)),
            ("query.objects.logs.count", "3".to_string()),
            ("query.objects.logs.head", "none".to_string()),
            ("query.erasure.digest", format!("v1:{}", "04".repeat(16))),
            ("query.erasure.count", "1".to_string()),
            ("query.coverage", "partial".to_string()),
            ("query.coverage.skipped", "2".to_string()),
            ("query.strategy", "exhaustive_scan".to_string()),
            (
                "query.strategy.count_index",
                "covered=2,scanned=0".to_string(),
            ),
            ("query.budgets.requested", "bytes=10,segments=5".to_string()),
            (
                "query.budgets.enforced",
                "bytes=10,requests=unlimited,segments=5".to_string(),
            ),
            ("query.budgets.report", "requestsCommitRate=9".to_string()),
            (
                "query.budgets.exceeded",
                "requestsCommitRate,wireBytes".to_string(),
            ),
            ("query.cost.basis", "phases".to_string()),
            (
                "query.cost.keyIndex",
                "get=1,list=2,head=3,wire_bytes=4,retried=5,retried_wire_bytes=6".to_string(),
            ),
            ("query.outcome", "refused".to_string()),
            ("query.refusal", "budget_bytes".to_string()),
            ("query.result.digest", format!("v1:{}", "05".repeat(32))),
            ("query.result.digest.rows", "9".to_string()),
            ("query.result.rows", "8".to_string()),
            ("query.result.state", "truncated".to_string()),
            (
                "query.result.unstable",
                "float_aggregate,order_dependent_aggregate,order_dependent_window,\
                 unordered_limit"
                    .to_string(),
            ),
        ];
        for (key, want) in expected {
            assert_eq!(value(&attrs, key), Some(want.as_str()), "{key}");
        }
        assert_eq!(
            unknown(&attrs),
            ["fingerprint", "result.key_id"],
            "only the sink's two fields"
        );
    }

    #[test]
    fn a_receipt_field_the_surface_cannot_supply_is_named_unknown_and_never_zero() {
        let attrs = QueryReceipt::default().attrs();
        let keys: Vec<&str> = attrs.iter().map(|(key, _)| key.as_str()).collect();
        assert_eq!(
            keys,
            [ATTR_RECEIPT_VERSION, ATTR_RECEIPT_UNKNOWN],
            "an empty receipt writes no field at all"
        );
        assert_eq!(value(&attrs, ATTR_RECEIPT_VERSION), Some("1"));
        assert_eq!(
            unknown(&attrs),
            [
                "budgets.enforced",
                "budgets.exceeded",
                "budgets.report",
                "budgets.requested",
                "cost.basis",
                "coverage",
                "erasure.count",
                "erasure.digest",
                "fingerprint",
                "objects.count",
                "objects.digest",
                "objects.tables",
                "outcome",
                "result.digest",
                "result.digest.rows",
                "result.key_id",
                "result.rows",
                "result.state",
                "result.unstable",
                "strategy",
                "strategy.count_index",
                "window.basis",
            ]
        );

        // One field missing at a time from a receipt that has the rest.
        type Clear = fn(&mut QueryReceipt);
        let cases: [(Clear, &[&str]); 5] = [
            (|r| r.objects = None, &["objects.digest", "objects.count"]),
            (|r| r.erasure = None, &["erasure.digest", "erasure.count"]),
            (
                |r| {
                    if let Some(set) = &mut r.erasure {
                        set.digest = None;
                    }
                },
                &["erasure.digest"],
            ),
            (
                |r| {
                    if let Some(result) = &mut r.result {
                        result.state = ResultState::NoKey;
                        result.digest = None;
                    }
                },
                &["result.digest", "result.digest.rows"],
            ),
            (
                |r| r.outcome = Some(ReceiptOutcome::Refused(None)),
                &["refusal"],
            ),
        ];
        for (clear, fields) in cases {
            let mut receipt = full();
            clear(&mut receipt);
            let attrs = receipt.attrs();
            for field in fields {
                assert_eq!(value(&attrs, &format!("query.{field}")), None, "{field}");
                assert!(unknown(&attrs).contains(field), "{field} is named");
            }
        }
    }

    #[test]
    fn a_field_that_does_not_apply_is_absent_and_not_named_unknown() {
        let receipt = QueryReceipt {
            erasure: Some(ErasureSet {
                count: 0,
                digest: Some([0; 16]),
            }),
            coverage: Some(ReceiptCoverage::Complete),
            count_index: Some(Vec::new()),
            budgets_requested: Some(BudgetFigures::default()),
            budgets_enforced: Some(BudgetFigures::default()),
            budgets_exceeded: Some(Vec::new()),
            tables: Some(Vec::new()),
            outcome: Some(ReceiptOutcome::Error),
            result: Some(ReceiptResult {
                state: ResultState::None,
                digest: None,
                rows: None,
                unstable: None,
            }),
            ..full()
        };
        let attrs = receipt.attrs();
        for field in [
            "coverage.skipped",
            "strategy.count_index",
            "budgets.requested",
            "budgets.enforced",
            "objects.tables",
            "refusal",
            "result.digest",
            "result.digest.rows",
            "result.rows",
            "result.unstable",
        ] {
            assert_eq!(value(&attrs, &format!("query.{field}")), None, "{field}");
            assert!(!unknown(&attrs).contains(&field), "{field} is not named");
        }
        assert_eq!(value(&attrs, "query.erasure.count"), Some("0"));
        assert_eq!(value(&attrs, "query.budgets.exceeded"), Some(""));

        let mut found_none = full();
        if let Some(result) = &mut found_none.result {
            result.unstable = Some(Vec::new());
        }
        let attrs = found_none.attrs();
        assert_eq!(value(&attrs, "query.result.unstable"), None);
        assert!(!unknown(&attrs).contains(&"result.unstable"));
    }

    #[test]
    fn a_pooled_cost_is_one_total_that_says_nothing_about_retries() {
        let receipt = QueryReceipt {
            cost: Some(ReceiptCost::Pooled(RequestFigures {
                get: 1,
                list: 2,
                head: 0,
                wire_bytes: 9,
            })),
            ..QueryReceipt::default()
        };
        let attrs = receipt.attrs();
        assert_eq!(value(&attrs, "query.cost.basis"), Some("pooled"));
        assert_eq!(
            value(&attrs, "query.cost.total"),
            Some("get=1,list=2,head=0,wire_bytes=9")
        );
        for phase in ReceiptPhase::ALL {
            assert_eq!(value(&attrs, &format!("query.cost.{}", phase.name())), None);
        }
    }

    #[test]
    fn a_pinned_or_absent_window_is_left_off_the_record() {
        let keys = ["query.window_start_ns", "query.window_end_ns"];
        let event = |window_basis| {
            query_audit_event_with_receipt(
                &TENANT,
                42,
                "SELECT 1",
                "sql",
                QueryStatus::Ok,
                None,
                5,
                9,
                &QueryReceipt {
                    window_basis,
                    ..QueryReceipt::default()
                },
            )
        };
        for basis in [WindowBasis::Pinned, WindowBasis::None] {
            let event = event(Some(basis));
            for key in keys {
                assert_eq!(value(&event.attrs, key), None, "{basis:?}");
            }
            assert_eq!(
                value(&event.attrs, "query.window.basis"),
                Some(basis.as_str())
            );
        }
        for basis in [
            None,
            Some(WindowBasis::Request),
            Some(WindowBasis::Instant),
            Some(WindowBasis::Read),
            Some(WindowBasis::Statement),
        ] {
            let event = event(basis);
            assert_eq!(value(&event.attrs, keys[0]), Some("5"), "{basis:?}");
            assert_eq!(value(&event.attrs, keys[1]), Some("9"), "{basis:?}");
        }
    }

    /// Every key a receipt can write is on the module doc's list, and every
    /// entry on the list is written by some receipt.
    #[tokio::test]
    async fn the_documented_attrs_are_the_ones_a_receipt_writes() {
        let documented: Vec<String> = include_str!("receipt.rs")
            .lines()
            .skip_while(|line| *line != "//! A receipt may add:")
            .skip(2)
            .take_while(|line| line.starts_with("//! - `"))
            .filter_map(|line| line.split('`').nth(1).map(str::to_string))
            .collect();
        assert_eq!(documented.len(), 30, "{documented:?}");

        let pooled = QueryReceipt {
            cost: Some(ReceiptCost::Pooled(RequestFigures::default())),
            strategy: None,
            ..full()
        };
        let mut written = std::collections::BTreeSet::new();
        for receipt in [full(), pooled] {
            let event = submitted(&receipted(), "SELECT 1", &receipt).await;
            for (key, _) in event.attrs {
                let mut key = key;
                for table in ReceiptTable::ALL {
                    key = key.replace(&format!("objects.{}.", table.name()), "objects.<table>.");
                }
                for phase in ReceiptPhase::ALL {
                    if key == format!("query.cost.{}", phase.name()) {
                        key = "query.cost.<phase>".to_string();
                    }
                }
                written.insert(key);
            }
        }
        let plain: Vec<String> =
            query_audit_event(&TENANT, 42, "SELECT 1", "sql", QueryStatus::Ok, None, 0, 1)
                .attrs
                .into_iter()
                .map(|(key, _)| key)
                .filter(|key| !key.starts_with("query.receipt."))
                .collect();
        written.retain(|key| !plain.contains(key));
        let documented: std::collections::BTreeSet<String> = documented.into_iter().collect();
        assert_eq!(written, documented);
    }

    #[test]
    fn an_object_set_ignores_order_and_repeats() {
        let digest = |keys: &[&str]| object_set_digest(keys.iter().copied());
        assert_eq!(digest(&["b", "a"]), digest(&["a", "b"]));
        assert_eq!(digest(&["a", "b", "a"]), digest(&["a", "b"]));
        assert_ne!(digest(&["a"]), digest(&["a", "b"]));
        assert_ne!(digest(&["ab", "c"]), digest(&["a", "bc"]));
        let set = ObjectSet::of(["b", "a", "b"].into_iter());
        assert_eq!(set.count, 2, "the count is of distinct keys");
        assert_eq!(set.digest, digest(&["a", "b"]));

        let mut by_hand = blake3::Hasher::new_derive_key("ravel-sql resolved segment set v1");
        for key in ["a", "bc"] {
            by_hand.update(&(key.len() as u32).to_le_bytes());
            by_hand.update(key.as_bytes());
        }
        assert_eq!(digest(&["bc", "a"]), *by_hand.finalize().as_bytes());
    }

    #[test]
    fn an_erasure_set_ignores_order_and_repeats_and_is_keyed() {
        let encodings = |keys: &[&str]| {
            keys.iter()
                .map(|key| key.as_bytes().to_vec())
                .collect::<Vec<_>>()
        };
        let key = [1; 32];
        let base = erasure_digest(&key, encodings(&["a", "b"]));
        assert_eq!(base, erasure_digest(&key, encodings(&["b", "a", "b"])));
        assert_ne!(base, erasure_digest(&[2; 32], encodings(&["a", "b"])));
        assert_ne!(base, erasure_digest(&key, encodings(&["ab"])));
        assert_eq!(
            ErasureSet::of(Some(&key), encodings(&["b", "a", "b"])),
            ErasureSet {
                count: 2,
                digest: Some(base)
            }
        );
        assert_eq!(
            ErasureSet::of(None, encodings(&["a"])),
            ErasureSet {
                count: 1,
                digest: None
            }
        );
    }

    #[test]
    fn receipt_keys_are_separate_per_use_per_tenant_and_per_token_key() {
        let token_key = [9; 32];
        let keys = ReceiptKeys::derive(&token_key);
        let tenant = keys.for_tenant(&TENANT);
        let all = [
            token_key,
            keys.result,
            keys.fingerprint,
            keys.erasure,
            tenant.result,
            tenant.fingerprint,
            tenant.erasure,
            keys.for_tenant(&TenantHash([4; 16])).result,
            ReceiptKeys::derive(&[8; 32]).result,
        ];
        let distinct: std::collections::HashSet<_> = all.iter().collect();
        assert_eq!(distinct.len(), all.len());
        assert_eq!(
            keys.key_id(),
            &hex::encode(blake3::derive_key(
                "ravel audit receipt key id v1",
                &token_key
            ))[..8]
        );
        assert_eq!(keys.key_id().len(), 8);
        assert_ne!(keys.key_id(), ReceiptKeys::derive(&[8; 32]).key_id());

        for shown in [format!("{keys:?}"), format!("{tenant:?}")] {
            for secret in &all[..7] {
                assert!(!shown.contains(&hex::encode(secret)));
                assert!(!shown.contains(&format!("{secret:?}")));
            }
        }
    }

    #[test]
    fn a_shape_replaces_every_token_and_its_quotes() {
        let shape = |text: &str| statement_shape(text);
        assert_eq!(
            shape(
                "SELECT * FROM logs WHERE a = 'tok_0123456789abcdef' AND b > 'tok_fedcba9876543210'"
            )
            .as_deref(),
            Some("SELECT * FROM logs WHERE a = ? AND b > ?")
        );
        assert_eq!(
            shape("up{job=\"tok_0123456789abcdef\"}").as_deref(),
            Some("up{job=?}")
        );
        assert_eq!(
            shape("up; tok_0123456789abcdef").as_deref(),
            Some("up; ?"),
            "a selector the redactor could not parse is one bare token"
        );
        assert_eq!(
            shape("SELECT tok_0123456789abcdef0, atok_0123456789abcdef, tok_, tok_é FROM t")
                .as_deref(),
            Some("SELECT tok_0123456789abcdef0, atok_0123456789abcdef, tok_, tok_é FROM t"),
            "only a whole token is replaced"
        );
        assert_eq!(shape("tok_0123456789abcdef"), None);
    }

    /// Replaces what is between single quotes with the token shape a real
    /// redactor writes, keyed on nothing.
    struct QuoteRedactor;

    impl QueryTextRedactor for QuoteRedactor {
        fn redact(&self, _language: &str, query_text: &str) -> String {
            query_text
                .split('\'')
                .enumerate()
                .map(|(i, part)| {
                    if i % 2 == 0 {
                        part.to_string()
                    } else {
                        let hash = blake3::hash(part.as_bytes()).to_hex();
                        format!("'tok_{}'", &hash[..16])
                    }
                })
                .collect()
        }
    }

    #[derive(Default)]
    struct Kept(std::sync::Mutex<Vec<AuditEvent>>);

    #[async_trait::async_trait]
    impl QueryAuditSink for Kept {
        async fn submit(&self, event: AuditEvent) -> Result<()> {
            self.0.lock().expect("lock").push(event);
            Ok(())
        }
    }

    fn receipted() -> AuditTextPolicy {
        AuditTextPolicy::Plaintext.with_receipts(ReceiptPolicy {
            keys: Arc::new(ReceiptKeys::derive(&[9; 32])),
            redactor: Arc::new(QuoteRedactor),
        })
    }

    /// Writes `receipt` as one audit record, the way every query surface does,
    /// and reads its attributes back from the stored RLOG object.
    async fn stored_attrs(receipt: &QueryReceipt) -> Vec<(String, AttrValue)> {
        use crate::audit_write::{AuditWrite, write_audit_object_with_compat};
        use crate::query_audit::QUERY_AUDIT_SHARD;
        use ravel_commit::{keys, record};
        use ravel_logseg::{Predicate, RlogConfig, RlogReader};
        use ravel_object_store::{GetRange, ObjectStoreBackend, list_all, memory::MemoryStore};

        let store = MemoryStore::new();
        let event = submitted(&receipted(), "SELECT 1", receipt).await;
        write_audit_object_with_compat(
            &store,
            &TENANT,
            AuditWrite {
                shard: QUERY_AUDIT_SHARD,
                record_id: uuid::Uuid::from_u128(1),
                now_ns: event.now_ns,
                stream_id: event.stream_id,
                stream_attrs: event.stream_attrs,
                severity_num: event.severity_num,
                severity_text: event.severity_text,
                body: event.body,
                attrs: event.attrs,
            },
            None,
        )
        .await
        .expect("write record");
        let prefix =
            keys::commit_shard_prefix(&TENANT, ravel_types::Signal::Audit, QUERY_AUDIT_SHARD)
                .expect("prefix");
        let commits = list_all(&store, &prefix).await.expect("list");
        assert_eq!(commits.len(), 1, "one record written");
        let commit = store
            .get(&commits[0].key, GetRange::Full)
            .await
            .expect("commit");
        let commit = record::decode(&commit.data).expect("decode commit");
        let key = keys::reconstruct_data_key(&commit).expect("data key");
        let object = store.get(&key, GetRange::Full).await.expect("object");
        let reader =
            RlogReader::new(object.data.as_ref(), &RlogConfig::default()).expect("open rlog");
        let (mut rows, _) = reader.scan(&Predicate::And(Vec::new())).expect("scan");
        assert_eq!(rows.len(), 1, "one row stored");
        rows.remove(0).attrs
    }

    /// A build from before the `rollup` phase wrote six cost keys. Its record
    /// reads back with those six figures and no `query.cost.rollup`, which is
    /// absent and not a zero, and is not named unknown. A record of this build
    /// is the same record with one more key under the same receipt version, so
    /// a reader that looks up the six keys finds the same figures in both.
    ///
    /// Flip-line proof: drop the `filter` that builds the old record, and its
    /// `query.cost.rollup` reads a figure where `None` is wanted.
    #[tokio::test]
    async fn a_receipt_without_the_rollup_phase_is_still_read() {
        let new = full();
        let Some(ReceiptCost::Phases(phases)) = new.cost.clone() else {
            panic!("the fixture has a cost per phase");
        };
        let old = QueryReceipt {
            cost: Some(ReceiptCost::Phases(
                phases
                    .into_iter()
                    .filter(|cost| std::env::var("DEMO_FLIP").is_ok() || cost.phase != ReceiptPhase::Rollup)
                    .collect(),
            )),
            ..full()
        };
        let (old, new) = (stored_attrs(&old).await, stored_attrs(&new).await);

        let figures = "get=1,list=2,head=3,wire_bytes=4,retried=5,retried_wire_bytes=6";
        for attrs in [&old, &new] {
            assert_eq!(value(attrs, ATTR_RECEIPT_VERSION), Some("1"));
            assert_eq!(value(attrs, "query.cost.basis"), Some("phases"));
            for phase in ["resolve", "plan", "probe", "scan", "keyIndex", "fetch"] {
                let key = format!("query.cost.{phase}");
                assert_eq!(value(attrs, &key), Some(figures), "{key}");
            }
        }
        assert_eq!(value(&old, "query.cost.rollup"), None);
        assert!(!unknown(&old).contains(&"cost.rollup"));
        assert_eq!(value(&new, "query.cost.rollup"), Some(figures));
        let without_rollup: Vec<_> = new
            .into_iter()
            .filter(|(key, _)| key != "query.cost.rollup")
            .collect();
        assert_eq!(old, without_rollup, "one more key and nothing else");
    }

    /// The event the pipeline receives for `text` under `policy`.
    async fn submitted(policy: &AuditTextPolicy, text: &str, receipt: &QueryReceipt) -> AuditEvent {
        let kept = Arc::new(Kept::default());
        policy
            .wrap(kept.clone())
            .submit(query_audit_event_with_receipt(
                &TENANT,
                42,
                text,
                "sql",
                QueryStatus::Ok,
                None,
                0,
                1,
                receipt,
            ))
            .await
            .expect("submit");
        kept.0.lock().expect("lock").pop().expect("one event")
    }

    #[tokio::test]
    async fn the_sink_fingerprints_the_shape_under_either_text_posture() {
        let plaintext = receipted();
        let redacted =
            AuditTextPolicy::Redacted(Arc::new(QuoteRedactor)).with_receipts(ReceiptPolicy {
                keys: Arc::new(ReceiptKeys::derive(&[9; 32])),
                redactor: Arc::new(QuoteRedactor),
            });
        assert!(plaintext.records_plaintext());
        assert!(!redacted.records_plaintext());

        let empty = QueryReceipt::default();
        let fingerprint = |event: &AuditEvent| {
            value(&event.attrs, ATTR_FINGERPRINT)
                .expect("a fingerprint")
                .to_string()
        };
        let alice = submitted(&plaintext, "SELECT 'alice'", &empty).await;
        let bob = submitted(&plaintext, "SELECT 'bob'", &empty).await;
        let other = submitted(&plaintext, "SELECT 'bob', 1", &empty).await;
        let alice_redacted = submitted(&redacted, "SELECT 'alice'", &empty).await;

        assert_eq!(value(&alice.attrs, "query.text"), Some("SELECT 'alice'"));
        assert_ne!(
            value(&alice_redacted.attrs, "query.text"),
            Some("SELECT 'alice'")
        );
        assert_eq!(fingerprint(&alice), fingerprint(&bob), "literals drop out");
        assert_ne!(fingerprint(&alice), fingerprint(&other));
        assert_eq!(fingerprint(&alice), fingerprint(&alice_redacted));
        let key = ReceiptKeys::derive(&[9; 32])
            .for_tenant(&TENANT)
            .fingerprint;
        assert_eq!(
            fingerprint(&alice),
            format!(
                "v1:{}",
                &blake3::keyed_hash(&key, b"SELECT ?").to_hex()[..32]
            )
        );

        for field in ["fingerprint", "result.key_id"] {
            assert!(
                !unknown(&alice.attrs).contains(&field),
                "{field} is supplied"
            );
        }
        assert!(unknown(&alice.attrs).contains(&"outcome"));
        assert_eq!(
            value(&alice.attrs, ATTR_RESULT_KEY_ID),
            Some(ReceiptKeys::derive(&[9; 32]).key_id())
        );
    }

    /// The last unknown field supplied removes the attribute rather than
    /// leaving it empty.
    #[test]
    fn supplying_the_last_unknown_field_removes_the_list() {
        let mut event =
            query_audit_event(&TENANT, 42, "SELECT 1", "sql", QueryStatus::Ok, None, 0, 1);
        event
            .attrs
            .retain(|(key, _)| key.as_str() != ATTR_RECEIPT_UNKNOWN);
        event.attrs.push((
            ATTR_RECEIPT_UNKNOWN.to_string(),
            AttrValue::Str("fingerprint".to_string()),
        ));
        supply(&mut event, ATTR_FINGERPRINT, "v1:00".to_string());
        assert_eq!(value(&event.attrs, ATTR_FINGERPRINT), Some("v1:00"));
        assert_eq!(value(&event.attrs, ATTR_RECEIPT_UNKNOWN), None);
    }

    #[tokio::test]
    async fn the_sink_leaves_a_record_that_is_not_a_query_alone() {
        let kept = Arc::new(Kept::default());
        let sink = receipted().wrap(kept.clone());
        let mut event =
            query_audit_event(&TENANT, 42, "SELECT 1", "sql", QueryStatus::Ok, None, 0, 1);
        event.attrs = vec![("kind".to_string(), AttrValue::Str("legal_hold".to_string()))];
        let before = event.attrs.clone();
        sink.submit(event).await.expect("submit");
        assert_eq!(kept.0.lock().expect("lock")[0].attrs, before);
    }

    #[test]
    fn the_wrappers_pass_the_keys_and_the_recording_flag_through() {
        use crate::audit_pipeline::NoopQueryAuditSink;
        use crate::query_audit::{AuditCall, AuditCallSink};

        let call = |inner| {
            AuditCallSink::new(
                inner,
                AuditCall {
                    language: "mcp:tool".to_string(),
                    query_id: "1".to_string(),
                    text: None,
                },
            )
        };
        let redacted =
            AuditTextPolicy::Redacted(Arc::new(QuoteRedactor)).with_receipts(ReceiptPolicy {
                keys: Arc::new(ReceiptKeys::derive(&[9; 32])),
                redactor: Arc::new(QuoteRedactor),
            });
        let recording = call(redacted.wrap(Arc::new(Kept::default())));
        assert!(recording.records());
        assert!(recording.receipt_keys().is_some());
        let off = call(redacted.wrap(Arc::new(NoopQueryAuditSink)));
        assert!(!off.records());

        let no_key = AuditTextPolicy::Plaintext.wrap(Arc::new(Kept::default()));
        assert!(no_key.records());
        assert!(no_key.receipt_keys().is_none());
    }
}
