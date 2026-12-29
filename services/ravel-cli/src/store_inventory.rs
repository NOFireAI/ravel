//! `ravel-cli store inventory`: bytes and object counts at rest, by state, key
//! class, age and storage class (ADR-5559 decision 6).
//!
//! Without a flag the report is made from listing calls alone, each counted
//! under [`StoreTask::Harness`]. Building the store is the caller's, and on Azure
//! that sends Get Account Information. On a backend that lists versions that
//! one listing gives the current and the noncurrent objects; on any other the
//! plain object listing gives the current ones.
//!
//! `--with-deletion-state` adds GETs under the same task, for the records that
//! hold an object or name it for deletion ([`deletion`]).
//!
//! Every listed entry falls in exactly one row of each breakdown, and
//! [`Report::reconcile`] refuses a report whose rows do not add up to its
//! total. A figure the listings cannot give is `null` in JSON and "not
//! available" in the text form.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Context;
use ravel_commit::keys;
use ravel_object_store::{
    ForTask, ListedDeleteMarker, ListedObject, ListedUpload, MAX_LIST_PAGES, ObjectStoreBackend,
    PageToken, StoreError, StoreTask,
};
use ravel_types::cost_profile::{StorageClass, StorePrices};
use ravel_types::{Signal, TenantHash};
use serde::Serialize;

use self::deletion::{DeletionState, Listed};
use crate::store::StoreSelection;

mod deletion;

/// Version of the JSON form. A change that removes or renames a field, or
/// changes what one means, raises it; a new field does not.
pub const REPORT_VERSION: u32 = 1;

/// Version of the JSON form with `--with-deletion-state`, in which the
/// `current` row leaves out the objects of the `held` and `delayed` rows.
pub const DELETION_STATE_REPORT_VERSION: u32 = 2;

/// Arguments of `store inventory`.
#[derive(Debug, Clone, Default, clap::Args)]
pub struct InventoryArgs {
    /// Inventory only the keys that start with this prefix, for example
    /// `t/<tenant_hash>/`. The default is the whole bucket.
    #[arg(
        long,
        value_name = "PREFIX",
        default_value = "",
        hide_default_value = true
    )]
    pub prefix: String,
    /// Print the report as one JSON object instead of tables.
    #[arg(long)]
    pub json: bool,
    /// TOML store cost profile, the file `ravel-server --store-cost-profile`
    /// reads. Its `storage_nanodollars_per_gib_month` table prices the bytes
    /// of each storage class. Without it the report has bytes and no dollars.
    #[arg(long, value_name = "PATH")]
    pub store_cost_profile: Option<PathBuf>,
    /// Also read, with GET, the records that hold an object or name it for
    /// deletion, and fill the held and delayed rows. The current row then
    /// leaves those objects out. The GETs are counted in the report. Needs a
    /// --prefix that covers whole tenants, or none. Exits non-zero when a
    /// record cannot be read, after printing which objects that leaves
    /// undecided.
    #[arg(long)]
    pub with_deletion_state: bool,
}

/// Where a listed entry is in its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    /// The object a plain read of the key returns. docs/deletion-and-gc.md has
    /// no definition of its own; its "`+D`" modifier names the thing as "the
    /// current-version pointer".
    Current,
    /// docs/deletion-and-gc.md, "Modifiers to the bound": "On a versioned
    /// bucket every physical delete becomes a soft delete, and the noncurrent
    /// version survives until the operator's required `NoncurrentDays = E_v`
    /// expiration rule reaps it."
    Noncurrent,
    /// A legal hold or a version hold. docs/deletion-and-gc.md: "A legal hold
    /// whose set record was durable before a delete batch re-read the hold set
    /// is honored by that batch". The version hold is defined in
    /// docs/guides/operations/maintenance.md, "The format-version hold": "If
    /// any object carries a version that this build does not read, the sweep
    /// holds the bucket".
    Held,
    /// docs/deletion-and-gc.md, "The sweep and its anchors": "Deletion of
    /// published data is always a durable transaction first (a retention
    /// tombstone, a compaction record, or a rewrite record), then logical
    /// exclusion from new snapshots, then physical removal via a sweeper."
    /// Delayed is the time between the first and the last of these, whether the
    /// protection horizon still runs or is over.
    Delayed,
    /// A multipart upload neither completed nor aborted.
    /// docs/deletion-and-gc.md does not cover it. docs/object-store-contract.md,
    /// "Required bucket configuration", requires the lifecycle rule that reaps
    /// it.
    IncompleteUpload,
}

impl State {
    const ALL: [State; 5] = [
        State::Current,
        State::Noncurrent,
        State::Held,
        State::Delayed,
        State::IncompleteUpload,
    ];

    fn name(self) -> &'static str {
        match self {
            State::Current => "current",
            State::Noncurrent => "noncurrent",
            State::Held => "held",
            State::Delayed => "delayed",
            State::IncompleteUpload => "incomplete_upload",
        }
    }
}

const HELD_UNAVAILABLE: &str = "a listing does not show holds: legal holds are in the bodies of \
     audit records, and the format-version hold depends on the version inside each data object. \
     Held objects are counted in the other states. Pass --with-deletion-state to read the records";
const DELAYED_UNAVAILABLE: &str = "a listing does not show what a compaction record, rewrite \
     record or tombstone names, nor the protection horizon in sys/gc. Objects waiting for \
     deletion are counted in the other states. Pass --with-deletion-state to read the records";

/// What a key is for, from the key layout in docs/catalog-and-mvcc.md.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyClass {
    DataL0,
    DataL1,
    /// Every shape of the `c/` prefix: commit, compaction and rewrite records
    /// and the retention tombstone.
    CommitRecords,
    /// The catalog HEAD and the snapshot parts.
    Catalog,
    /// Name postings, column statistics and key-index leaves.
    Index,
    CountIndex,
    Unclassified,
}

impl KeyClass {
    const ALL: [KeyClass; 7] = [
        KeyClass::DataL0,
        KeyClass::DataL1,
        KeyClass::CommitRecords,
        KeyClass::Catalog,
        KeyClass::Index,
        KeyClass::CountIndex,
        KeyClass::Unclassified,
    ];

    fn name(self) -> &'static str {
        match self {
            KeyClass::DataL0 => "data_l0",
            KeyClass::DataL1 => "data_l1",
            KeyClass::CommitRecords => "commit_records",
            KeyClass::Catalog => "catalog",
            KeyClass::Index => "index",
            KeyClass::CountIndex => "count_index",
            KeyClass::Unclassified => "unclassified",
        }
    }

    /// The class of any string. A key that has the directory of a class but
    /// not the full shape of its keys is unclassified.
    fn of(key: &str) -> KeyClass {
        let parts: Vec<&str> = key.split('/').collect();
        let class = match parts.as_slice() {
            ["t", _, _, "l0", ..] => keys::parse_data_key(key).ok().map(|_| KeyClass::DataL0),
            ["t", _, _, "l1", ..] => keys::parse_l1_part_key(key).ok().map(|_| KeyClass::DataL1),
            ["t", _, _, "c", ..] => keys::partition_bucket_entry(key)
                .ok()
                .map(|_| KeyClass::CommitRecords),
            ["t", tenant, "catalog", signal, rest @ ..]
                if is_tenant(tenant) && signal_of(signal).is_some() =>
            {
                catalog_class(rest)
            }
            // Count indexes exist for logs only (ADR-5255 decision 1).
            ["t", tenant, signal, "cidx", shard, hour, file]
                if is_tenant(tenant) && signal_of(signal) == Some(Signal::Logs) =>
            {
                let shape = shard.len() == 4
                    && shard.bytes().all(|b| b.is_ascii_digit())
                    && keys::parse_ingest_hour_string(hour).is_ok()
                    && matches!(
                        file.split('.').collect::<Vec<_>>().as_slice(),
                        [inputs, own, "cidx"] if is_hex16(inputs) && is_hex16(own)
                    );
                shape.then_some(KeyClass::CountIndex)
            }
            _ => None,
        };
        class.unwrap_or(KeyClass::Unclassified)
    }
}

fn is_tenant(text: &str) -> bool {
    TenantHash::from_hex(text).is_ok()
}

fn signal_of(prefix: &str) -> Option<Signal> {
    ravel_commit::signal::from_prefix(prefix).ok()
}

fn is_hex16(text: &str) -> bool {
    text.len() == 16 && text.bytes().all(|b| b.is_ascii_hexdigit())
}

/// The class of a key by what follows `t/<tenant_hash>/catalog/<signal>/`.
fn catalog_class(rest: &[&str]) -> Option<KeyClass> {
    let (dir, file) = match rest {
        ["HEAD"] => return Some(KeyClass::Catalog),
        [dir, file] => (*dir, *file),
        _ => return None,
    };
    let parts: Vec<&str> = file.split('.').collect();
    let [watermark, hash, suffix] = parts.as_slice() else {
        return None;
    };
    if keys::parse_ingest_hour_string(watermark).is_err() || !is_hex16(hash) {
        return None;
    }
    match (dir, *suffix) {
        ("snap", "csnap") => Some(KeyClass::Catalog),
        ("idx", "npost" | "cstat" | "kidx") => Some(KeyClass::Index),
        _ => None,
    }
}

const DAY_MS: i64 = 24 * 60 * 60 * 1000;

/// Name, inclusive lower bound and exclusive upper bound, in days.
const AGE_BANDS: [(&str, i64, Option<i64>); 5] = [
    ("under_1d", 0, Some(1)),
    ("1d_to_7d", 1, Some(7)),
    ("7d_to_30d", 7, Some(30)),
    ("30d_to_90d", 30, Some(90)),
    ("90d_and_over", 90, None),
];
/// The row after the bands: entries with no last-modified time.
const AGE_UNKNOWN: usize = AGE_BANDS.len();

fn age_row(now_ms: i64, modified_ms: Option<i64>) -> usize {
    // Backends report a time they do not have as zero.
    let Some(modified_ms) = modified_ms.filter(|ms| *ms > 0) else {
        return AGE_UNKNOWN;
    };
    // A time after `now` is clock skew: the youngest band.
    let age = now_ms.saturating_sub(modified_ms).max(0);
    AGE_BANDS
        .iter()
        .position(|(_, _, end)| end.is_none_or(|days| age < days * DAY_MS))
        .unwrap_or(AGE_UNKNOWN)
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
struct Counts {
    objects: u64,
    bytes: u64,
}

impl Counts {
    fn add(&mut self, bytes: u64) {
        self.objects += 1;
        self.bytes = self.bytes.saturating_add(bytes);
    }

    fn plus(self, other: Counts) -> Counts {
        Counts {
            objects: self.objects + other.objects,
            bytes: self.bytes.saturating_add(other.bytes),
        }
    }
}

/// The bytes and objects of every state row that has a figure.
#[derive(Debug, Serialize)]
struct Total {
    #[serde(flatten)]
    counts: Counts,
    /// Whether `left_out` is empty.
    complete: bool,
    /// The states whose entries are not in the counts because their row has no
    /// figure, whether the listing was refused or the backend has none. `held`
    /// and `delayed` are not among them: those entries are in the other rows.
    left_out: Vec<&'static str>,
}

impl Total {
    fn new(counts: Counts, states: &[StateRow]) -> Total {
        let left_out: Vec<&str> = [State::Noncurrent, State::IncompleteUpload]
            .into_iter()
            .map(|state| &states[state as usize])
            .filter(|row| !row.available)
            .map(|row| row.state)
            .collect();
        Total {
            counts,
            complete: left_out.is_empty(),
            left_out,
        }
    }

    /// The same statement for the text form.
    fn completeness(&self) -> String {
        if self.complete {
            "total complete: yes".to_string()
        } else {
            format!(
                "total complete: no, leaves out {}",
                self.left_out.join(", ")
            )
        }
    }
}

/// One listed object, version or upload.
struct Entry<'a> {
    key: &'a str,
    bytes: u64,
    modified_ms: Option<i64>,
    storage_class: Option<&'a str>,
}

#[derive(Debug, Default)]
struct Tally {
    now_ms: i64,
    total: Counts,
    states: [Counts; State::ALL.len()],
    classes: [Counts; KeyClass::ALL.len()],
    ages: [Counts; AGE_BANDS.len() + 1],
    storage: BTreeMap<Option<String>, Counts>,
}

impl Tally {
    fn add(&mut self, state: State, entry: &Entry<'_>) {
        self.total.add(entry.bytes);
        self.states[state as usize].add(entry.bytes);
        self.classes[KeyClass::of(entry.key) as usize].add(entry.bytes);
        self.ages[age_row(self.now_ms, entry.modified_ms)].add(entry.bytes);
        let class = entry.storage_class.map(str::to_string);
        self.storage.entry(class).or_default().add(entry.bytes);
    }
}

/// How many listing calls the command issued, and the pages they returned. A
/// call the store refused is a call and no page.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
struct Requests {
    list_calls: u64,
    object_pages: u64,
    version_pages: u64,
    upload_pages: u64,
    upload_part_pages: u64,
    /// GETs issued, failed ones included, and the body bytes they returned.
    /// Absent without `--with-deletion-state`, which issues none.
    #[serde(skip_serializing_if = "Option::is_none")]
    get_calls: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    get_bytes: Option<u64>,
}

/// Follows one listing's page tokens and refuses to spin on a backend that
/// repeats one or never ends.
struct Pager<'a> {
    prefix: &'a str,
    token: Option<PageToken>,
    pages: usize,
}

impl<'a> Pager<'a> {
    fn new(prefix: &'a str) -> Self {
        Pager {
            prefix,
            token: None,
            pages: 0,
        }
    }

    /// Whether `next` names another page to ask for.
    fn advance(&mut self, next: Option<PageToken>) -> Result<bool, StoreError> {
        self.pages += 1;
        if next.is_none() {
            return Ok(false);
        }
        if next == self.token {
            return Err(StoreError::ListRepeatedToken {
                prefix: self.prefix.to_string(),
            });
        }
        if self.pages >= MAX_LIST_PAGES {
            return Err(StoreError::ListPageCeiling {
                prefix: self.prefix.to_string(),
                ceiling: MAX_LIST_PAGES,
            });
        }
        self.token = next;
        Ok(true)
    }
}

/// Why a listing the store refused is not available, or the error when it is
/// one that a report must not hide.
fn unavailable(what: &str, err: StoreError) -> Result<String, StoreError> {
    match err {
        StoreError::Unsupported { .. } => Ok(format!("this backend does not list {what}")),
        StoreError::AccessDenied(detail) => {
            Ok(format!("the credential may not list {what}: {detail}"))
        }
        other => Err(other),
    }
}

/// `Err` holds the reason a figure is not available.
type Availability = Result<(), String>;

struct Walk<'a> {
    store: &'a dyn ObjectStoreBackend,
    prefix: &'a str,
    tally: Tally,
    requests: Requests,
    delete_markers: u64,
    /// The current objects, kept only when the records are read too.
    current: Option<Vec<Listed>>,
}

impl Walk<'_> {
    fn keep_current(&mut self, key: &str, bytes: u64) {
        if let Some(current) = &mut self.current {
            current.push(Listed {
                key: key.to_string(),
                bytes,
            });
        }
    }

    /// Count every version as current or noncurrent.
    async fn versions(&mut self) -> Result<Availability, StoreError> {
        let mut pager = Pager::new(self.prefix);
        let mut last: Option<(String, String)> = None;
        let mut last_marker: Option<ListedDeleteMarker> = None;
        loop {
            self.requests.list_calls += 1;
            let listed = self
                .store
                .list_versions(self.prefix, pager.token.clone())
                .await;
            let page = match listed {
                Ok(page) => page,
                // Nothing is counted yet, so the object listing can still take
                // over; after a page it could only count objects twice.
                Err(err) if pager.pages == 0 => {
                    return unavailable("object versions", err).map(Err);
                }
                Err(err) => return Err(err),
            };
            self.requests.version_pages += 1;
            for marker in page.delete_markers {
                if last_marker.as_ref() != Some(&marker) {
                    self.delete_markers += 1;
                    last_marker = Some(marker);
                }
            }
            for version in page.versions {
                let id = (version.key, version.version_id);
                if last.as_ref() == Some(&id) {
                    continue;
                }
                let state = if version.is_latest {
                    self.keep_current(&id.0, version.size);
                    State::Current
                } else {
                    State::Noncurrent
                };
                self.tally.add(
                    state,
                    &Entry {
                        key: &id.0,
                        bytes: version.size,
                        modified_ms: version.last_modified_unix_ms,
                        storage_class: version.storage_class.as_deref(),
                    },
                );
                last = Some(id);
            }
            if !pager.advance(page.next)? {
                return Ok(Ok(()));
            }
        }
    }

    /// Count every object of the plain listing as current, the ones no
    /// operation can address included.
    async fn objects(&mut self) -> Result<(), StoreError> {
        let mut pager = Pager::new(self.prefix);
        let mut last: Option<String> = None;
        loop {
            self.requests.list_calls += 1;
            let page = self
                .store
                .list_objects(self.prefix, pager.token.clone())
                .await?;
            self.requests.object_pages += 1;
            for object in page.objects {
                self.object(&mut last, object)?;
            }
            if !pager.advance(page.next)? {
                return Ok(());
            }
        }
    }

    /// Count one object, unless it repeats the key listed before it.
    fn object(
        &mut self,
        last: &mut Option<String>,
        object: ListedObject,
    ) -> Result<(), StoreError> {
        match last {
            Some(previous) if object.key == *previous => return Ok(()),
            Some(previous) if object.key < *previous => {
                return Err(StoreError::ListOrderViolation {
                    prefix: self.prefix.to_string(),
                    previous: previous.clone(),
                    offending: object.key,
                });
            }
            _ => {}
        }
        self.tally.add(
            State::Current,
            &Entry {
                key: &object.key,
                bytes: object.size,
                modified_ms: Some(object.last_modified_unix_ms),
                storage_class: object.storage_class.as_deref(),
            },
        );
        self.keep_current(&object.key, object.size);
        *last = Some(object.key);
        Ok(())
    }

    /// Count every incomplete upload with the bytes of its parts, or none of
    /// them when any size cannot be read.
    async fn uploads(&mut self) -> Result<Availability, StoreError> {
        let mut pager = Pager::new(self.prefix);
        let mut uploads: Vec<ListedUpload> = Vec::new();
        loop {
            self.requests.list_calls += 1;
            let listed = self
                .store
                .list_uploads(self.prefix, pager.token.clone())
                .await;
            let page = match listed {
                Ok(page) => page,
                Err(err) => return unavailable("multipart uploads", err).map(Err),
            };
            self.requests.upload_pages += 1;
            for upload in page.uploads {
                if uploads.last() != Some(&upload) {
                    uploads.push(upload);
                }
            }
            if !pager.advance(page.next)? {
                break;
            }
        }
        let mut sized = Vec::with_capacity(uploads.len());
        for upload in uploads {
            match self.upload_bytes(&upload).await {
                Ok(bytes) => sized.push((upload, bytes)),
                // Completed or aborted since the listing.
                Err(StoreError::NotFound) => {}
                Err(err) => return unavailable("the parts of multipart uploads", err).map(Err),
            }
        }
        for (upload, bytes) in &sized {
            self.tally.add(
                State::IncompleteUpload,
                &Entry {
                    key: &upload.key,
                    bytes: *bytes,
                    modified_ms: upload.initiated_unix_ms,
                    storage_class: upload.storage_class.as_deref(),
                },
            );
        }
        Ok(Ok(()))
    }

    async fn upload_bytes(&mut self, upload: &ListedUpload) -> Result<u64, StoreError> {
        let mut pager = Pager::new(&upload.key);
        let mut bytes = 0u64;
        loop {
            self.requests.list_calls += 1;
            let page = self
                .store
                .list_upload_parts(&upload.key, &upload.upload_id, pager.token.clone())
                .await?;
            self.requests.upload_part_pages += 1;
            bytes = bytes.saturating_add(page.bytes);
            if !pager.advance(page.next)? {
                return Ok(bytes);
            }
        }
    }
}

#[derive(Debug, Serialize)]
struct StateRow {
    state: &'static str,
    available: bool,
    objects: Option<u64>,
    bytes: Option<u64>,
    /// Why the row is not available.
    reason: Option<String>,
}

#[derive(Debug, Serialize)]
struct KeyClassRow {
    key_class: &'static str,
    #[serde(flatten)]
    counts: Counts,
}

#[derive(Debug, Serialize)]
struct AgeRow {
    age_band: &'static str,
    /// Inclusive; `null` on the `unknown` row.
    min_age_days: Option<i64>,
    /// Exclusive; `null` on the last band and the `unknown` row.
    max_age_days: Option<i64>,
    #[serde(flatten)]
    counts: Counts,
}

#[derive(Debug, Serialize)]
struct StorageRow {
    /// `null` for entries whose listing gives no storage class.
    storage_class: Option<String>,
    #[serde(flatten)]
    counts: Counts,
    /// `null` when the class is not priced.
    nanodollars_per_month: Option<u64>,
}

#[derive(Debug, Serialize)]
struct Pricing {
    /// Name of the cost profile, `null` when none was given.
    profile: Option<String>,
    /// Sum over the priced classes, `null` when no listed byte is priced.
    nanodollars_per_month: Option<u64>,
    priced_bytes: u64,
    unpriced_bytes: u64,
}

/// The report. Its serialized form is the `--json` output, whose field names
/// docs/guides/inspecting-data.md documents.
#[derive(Debug, Serialize)]
struct Report {
    report_version: u32,
    store: String,
    prefix: String,
    now_unix_ms: i64,
    total: Total,
    states: Vec<StateRow>,
    key_classes: Vec<KeyClassRow>,
    age_bands: Vec<AgeRow>,
    storage_classes: Vec<StorageRow>,
    pricing: Pricing,
    /// `null` when versions are not available.
    delete_markers: Option<u64>,
    /// Absent without `--with-deletion-state`.
    #[serde(skip_serializing_if = "Option::is_none")]
    deletion_state: Option<DeletionState>,
    requests: Requests,
}

async fn take(
    store: &Arc<dyn ObjectStoreBackend>,
    store_name: &str,
    prefix: &str,
    now_ns: i64,
    prices: Option<&StorePrices>,
    with_deletion_state: bool,
) -> anyhow::Result<Report> {
    let tagged = store.for_task(StoreTask::Harness);
    let now_ms = now_ns.div_euclid(1_000_000);
    let mut walk = Walk {
        store: tagged.as_ref(),
        prefix,
        tally: Tally {
            now_ms,
            ..Tally::default()
        },
        requests: Requests::default(),
        delete_markers: 0,
        current: with_deletion_state.then(Vec::new),
    };
    let versions = walk.versions().await.context("listing object versions")?;
    if versions.is_err() {
        walk.objects().await.context("listing objects")?;
    }
    let uploads = walk.uploads().await.context("listing multipart uploads")?;
    let Walk {
        mut tally,
        mut requests,
        delete_markers,
        current,
        ..
    } = walk;
    let deletion_state = match current {
        None => None,
        Some(current) => {
            let listed = tally.states[State::Current as usize];
            let state =
                deletion::decide(Arc::clone(&tagged), prefix, current, listed, now_ns).await?;
            tally.states[State::Current as usize] = state.current;
            tally.states[State::Held as usize] = state.held;
            tally.states[State::Delayed as usize] = state.delayed();
            requests.get_calls = Some(state.get_calls);
            requests.get_bytes = Some(state.get_bytes);
            Some(state)
        }
    };

    let read = |unavailable: &str| match deletion_state {
        Some(_) => Ok(()),
        None => Err(unavailable.to_string()),
    };
    let states: Vec<StateRow> = State::ALL
        .into_iter()
        .map(|state| {
            let available = match state {
                State::Current => Ok(()),
                State::Noncurrent => versions.clone(),
                State::Held => read(HELD_UNAVAILABLE),
                State::Delayed => read(DELAYED_UNAVAILABLE),
                State::IncompleteUpload => uploads.clone(),
            };
            let counts = available.is_ok().then_some(tally.states[state as usize]);
            StateRow {
                state: state.name(),
                available: available.is_ok(),
                objects: counts.map(|c| c.objects),
                bytes: counts.map(|c| c.bytes),
                reason: available.err(),
            }
        })
        .collect();
    let key_classes = KeyClass::ALL
        .into_iter()
        .map(|class| KeyClassRow {
            key_class: class.name(),
            counts: tally.classes[class as usize],
        })
        .collect();
    let mut age_bands: Vec<AgeRow> = AGE_BANDS
        .iter()
        .zip(tally.ages)
        .map(|((name, min, max), counts)| AgeRow {
            age_band: name,
            min_age_days: Some(*min),
            max_age_days: *max,
            counts,
        })
        .collect();
    age_bands.push(AgeRow {
        age_band: "unknown",
        min_age_days: None,
        max_age_days: None,
        counts: tally.ages[AGE_UNKNOWN],
    });

    let mut pricing = Pricing {
        profile: prices.map(|p| p.profile.name.clone()),
        nanodollars_per_month: None,
        priced_bytes: 0,
        unpriced_bytes: 0,
    };
    let mut storage_classes = Vec::new();
    for (class, counts) in tally.storage {
        let price = class
            .as_deref()
            .and_then(StorageClass::from_name)
            .zip(prices)
            .and_then(|(class, p)| p.storage_nanodollars_per_month(class, counts.bytes));
        match price {
            // A class that holds no byte prices none, so it must not turn a
            // cost that is not known into zero.
            Some(_) if counts.bytes == 0 => {}
            Some(price) => {
                let sum = pricing.nanodollars_per_month.unwrap_or(0);
                pricing.nanodollars_per_month = Some(sum.saturating_add(price));
                pricing.priced_bytes = pricing.priced_bytes.saturating_add(counts.bytes);
            }
            None => pricing.unpriced_bytes = pricing.unpriced_bytes.saturating_add(counts.bytes),
        }
        storage_classes.push(StorageRow {
            storage_class: class,
            counts,
            nanodollars_per_month: price,
        });
    }

    Ok(Report {
        report_version: if deletion_state.is_some() {
            DELETION_STATE_REPORT_VERSION
        } else {
            REPORT_VERSION
        },
        store: store_name.to_string(),
        prefix: prefix.to_string(),
        now_unix_ms: now_ms,
        total: Total::new(tally.total, &states),
        states,
        key_classes,
        age_bands,
        storage_classes,
        pricing,
        delete_markers: versions.is_ok().then_some(delete_markers),
        deletion_state,
        requests,
    })
}

impl Report {
    /// Refuse a report in which some breakdown's rows do not add up to the
    /// total, objects and bytes, or in which a record left objects undecided.
    fn reconcile(&self) -> anyhow::Result<()> {
        if let Some(state) = &self.deletion_state {
            state.check_partition()?;
        }
        let total = self.total.counts;
        let sum =
            |rows: &mut dyn Iterator<Item = Counts>| rows.fold(Counts::default(), Counts::plus);
        let not_known = self.deletion_state.as_ref().map(|s| s.not_known.counts);
        let states = sum(&mut self
            .states
            .iter()
            .map(|row| Counts {
                objects: row.objects.unwrap_or(0),
                bytes: row.bytes.unwrap_or(0),
            })
            .chain(not_known));
        let breakdowns = [
            ("state", states),
            (
                "key class",
                sum(&mut self.key_classes.iter().map(|r| r.counts)),
            ),
            (
                "age band",
                sum(&mut self.age_bands.iter().map(|r| r.counts)),
            ),
            (
                "storage class",
                sum(&mut self.storage_classes.iter().map(|r| r.counts)),
            ),
        ];
        for (name, rows) in breakdowns {
            anyhow::ensure!(
                rows == total,
                "the {name} rows hold {} objects and {} bytes, but {} objects and {} bytes were \
                 listed",
                rows.objects,
                rows.bytes,
                total.objects,
                total.bytes
            );
        }
        match &self.deletion_state {
            Some(state) => state.check_all_known(),
            None => Ok(()),
        }
    }

    /// Print the report, then fail if its figures do not stand.
    fn finish(&self, json: bool, out: &mut dyn Write) -> anyhow::Result<()> {
        if json {
            serde_json::to_writer_pretty(&mut *out, self)?;
            writeln!(out)?;
        } else {
            self.write_text(out)?;
        }
        out.flush()?;
        self.reconcile()
    }

    /// Why no listed byte has a price under `profile`. A row that holds only
    /// empty objects is no reason: there is nothing in it to price.
    fn not_priced_reason(&self, profile: &str) -> String {
        let (mut unreported, mut unpriced) = (0u64, 0u64);
        for row in &self.storage_classes {
            let bytes = match row.storage_class {
                None => &mut unreported,
                Some(_) => &mut unpriced,
            };
            *bytes = bytes.saturating_add(row.counts.bytes);
        }
        let no_class = format!("no storage class was reported for {unreported} bytes");
        let no_price = format!(
            "profile {profile:?} has no storage price for {unpriced} bytes of a reported storage \
             class"
        );
        match (unreported, unpriced) {
            (0, 0) => "no bytes were listed".to_string(),
            (_, 0) => no_class,
            (0, _) => no_price,
            (_, _) => format!("{no_class}, and {no_price}"),
        }
    }

    fn write_text(&self, out: &mut dyn Write) -> std::io::Result<()> {
        writeln!(out, "store: {}", self.store)?;
        writeln!(out, "prefix: {:?}", self.prefix)?;
        writeln!(
            out,
            "total: {} objects, {} bytes",
            self.total.counts.objects, self.total.counts.bytes
        )?;
        let completeness = self.total.completeness();
        writeln!(out, "{completeness}")?;
        let heading = |out: &mut dyn Write, name: &str| {
            writeln!(out, "\n{name:<20} {:>12} {:>20}", "objects", "bytes")
        };
        let row = |out: &mut dyn Write, name: &str, counts: Counts| {
            writeln!(
                out,
                "{name:<20} {:>12} {:>20}",
                counts.objects, counts.bytes
            )
        };
        heading(out, "state")?;
        for state in &self.states {
            match (state.objects, state.bytes) {
                (Some(objects), Some(bytes)) => row(out, state.state, Counts { objects, bytes })?,
                _ => writeln!(
                    out,
                    "{:<20} not available: {}",
                    state.state,
                    state.reason.as_deref().unwrap_or("no reason recorded")
                )?,
            }
        }
        if let Some(state) = &self.deletion_state {
            heading(out, "deletion state")?;
            row(out, "delayed, inside", state.delayed_inside_horizon)?;
            row(out, "delayed, past", state.delayed_past_horizon)?;
            row(out, "held and named", state.held_named_for_deletion)?;
            row(out, "not known", state.not_known.counts)?;
            match state.protection_horizon_ns {
                Some(ns) => writeln!(out, "protection horizon: {ns} ns")?,
                None => writeln!(out, "protection horizon: not known")?,
            }
            for record in &state.not_known.records {
                writeln!(
                    out,
                    "not known: {} objects, {} bytes: {}: {}",
                    record.counts.objects, record.counts.bytes, record.record, record.reason
                )?;
            }
        }
        heading(out, "key class")?;
        for class in &self.key_classes {
            row(out, class.key_class, class.counts)?;
        }
        heading(out, "age")?;
        for band in &self.age_bands {
            row(out, band.age_band, band.counts)?;
        }
        writeln!(
            out,
            "\n{:<20} {:>12} {:>20} {:>20}",
            "storage class", "objects", "bytes", "per month"
        )?;
        for class in &self.storage_classes {
            writeln!(
                out,
                "{:<20} {:>12} {:>20} {:>20}",
                class.storage_class.as_deref().unwrap_or("not reported"),
                class.counts.objects,
                class.counts.bytes,
                class
                    .nanodollars_per_month
                    .map_or("not priced".to_string(), dollars)
            )?;
        }
        writeln!(out)?;
        match (&self.pricing.profile, self.pricing.nanodollars_per_month) {
            (None, _) => writeln!(
                out,
                "storage cost: not priced: no --store-cost-profile was given; {completeness}"
            )?,
            (Some(profile), None) => writeln!(
                out,
                "storage cost: not priced: {}; {completeness}",
                self.not_priced_reason(profile)
            )?,
            (Some(profile), Some(cost)) => writeln!(
                out,
                "storage cost: {} per month for {} bytes under profile {profile:?}; {} bytes not \
                 priced; {completeness}",
                dollars(cost),
                self.pricing.priced_bytes,
                self.pricing.unpriced_bytes
            )?,
        }
        match self.delete_markers {
            Some(count) => writeln!(out, "delete markers: {count}")?,
            None => writeln!(out, "delete markers: not available")?,
        }
        let r = &self.requests;
        writeln!(
            out,
            "LIST calls: {} (pages: {} object, {} version, {} upload, {} upload part)",
            r.list_calls, r.object_pages, r.version_pages, r.upload_pages, r.upload_part_pages
        )?;
        if let (Some(calls), Some(bytes)) = (r.get_calls, r.get_bytes) {
            writeln!(out, "GET calls: {calls} ({bytes} bytes)")?;
        }
        Ok(())
    }
}

/// Nanodollars as dollars, exactly.
pub(crate) fn dollars(nanodollars: u64) -> String {
    format!(
        "${}.{:09}",
        nanodollars / 1_000_000_000,
        nanodollars % 1_000_000_000
    )
}

pub(crate) fn load_prices(path: &Path) -> anyhow::Result<StorePrices> {
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("failed to read --store-cost-profile {}", path.display()))?;
    StorePrices::from_toml_str(&text)
        .with_context(|| format!("invalid --store-cost-profile {}", path.display()))
}

/// `store inventory`: list, write the report to `out`, then fail if its rows do
/// not add up to its total.
pub async fn run(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    args: &InventoryArgs,
    now_ns: i64,
    out: &mut dyn Write,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        !selection.is_defaulted_memory(),
        "--store defaulted to memory, which holds no objects, so store inventory would report an \
         empty bucket. Pass --store s3, gcs or azure"
    );
    if args.with_deletion_state {
        deletion::check_prefix(&args.prefix)?;
    }
    let prices = args
        .store_cost_profile
        .as_deref()
        .map(load_prices)
        .transpose()?;
    let report = take(
        &store,
        selection.kind().flag_value(),
        &args.prefix,
        now_ns,
        prices.as_ref(),
        args.with_deletion_state,
    )
    .await?;
    report.finish(args.json, out)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod deletion_tests;
#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests;
