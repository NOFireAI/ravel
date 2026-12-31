//! ADR-3130 reachability: two real `Mode::Maintain` processes built by
//! [`ravel_server::start_with_admin_listener`], keyed from a `--maintain-key-file` parsed by the
//! production `Cli`, admit each other's signed registry records and refuse an
//! unsigned one.
//!
//! The forged records are well-formed `WorkerHeartbeat`s with no MAC: one at
//! format version 2, and one at version 1, the unsigned shape every pre-3130
//! writer produced. Each sits at a fresh process id chosen so that, were it
//! admitted, it would be the rendezvous owner of the one unit holding data.
//! The test refreshes them before each of three heartbeats, then lets them age
//! out of the liveness window, past which a registry read skips them.
//!
//! The servers, their store and tokio's timers share one [`SteppedClock`],
//! which stands still until the test moves it.

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/stepped_clock.rs"]
mod stepped_clock;
#[path = "support/maintain_mode_all.rs"]
mod support;

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use clap::Parser;
use prost::Message;
use ravel_fleet::record_auth::RecordReject;
use ravel_maintain::worker_set::{
    MaintainMembership, MaintainRecordKeys, heartbeat_key, owner, unit_key,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutMode, PutOptions};
use ravel_server::{Cli, Mode, ServerConfig};
use ravel_types::{Signal, TenantId};
use uuid::Uuid;

use stepped_clock::{
    HEARTBEAT, MAX_POLLS, PASS_INTERVAL, POLL_PAUSE, SteppedClock, WINDOW_BEATS, process_id,
    registry_current, start, step, stop,
};
use support::{WORKERS_PREFIX, publish_segment, registered, sample_value, scrape};

const SHARD_COUNT: u32 = 8;
const WORKERS_LIVE: &str = "ravel_maintain_workers_live{mode=\"maintain\"}";
const UNITS_OWNED: &str = "ravel_maintain_units_owned{mode=\"maintain\"}";
const MISSING_MAC: &str =
    "ravel_maintain_worker_record_rejects_total{mode=\"maintain\",reason=\"missing_mac\"}";

/// The maintain record keys exactly as `main` reads them: `--maintain-key-file`
/// through `Cli`, validated, then parsed.
fn keys_from_cli(path: &str) -> MaintainRecordKeys {
    let cli = Cli::try_parse_from([
        "ravel-server",
        "--mode",
        "maintain",
        "--maintain-key-file",
        path,
    ])
    .expect("flags parse");
    cli.validate().expect("maintain with a key file validates");
    cli.parse_maintain_record_keys()
        .expect("key file parses")
        .expect("the flag yields keys")
}

fn maintain_config(
    clock: &SteppedClock,
    tenant: &TenantId,
    keys: MaintainRecordKeys,
) -> ServerConfig {
    let mut config = clock.drive(support::config(Mode::Maintain, tenant, true, Some(keys)));
    config.shard_count = SHARD_COUNT;
    config.maintain.shard_count = SHARD_COUNT;
    config.fold = ravel_server::FoldTaskConfig::default();
    config
}

/// A well-formed record at `format_version` for `forged`, stamped `now`, with
/// no MAC.
async fn put_unsigned(store: &MemoryStore, forged: Uuid, format_version: u32, now: i64) {
    let unsigned = ravel_proto::sys::v1::WorkerHeartbeat {
        format_version,
        process_id: forged.as_bytes().to_vec(),
        started_unix_ns: now,
        heartbeat_unix_ns: now,
        mac: Vec::new(),
        info: None,
        info_mac: Vec::new(),
    };
    store
        .put(
            &heartbeat_key(&forged),
            unsigned.encode_to_vec().into(),
            PutOptions {
                mode: PutMode::Overwrite,
                checksum: None,
            },
        )
        .await
        .expect("put unsigned record");
}

/// A fresh process id that would be the rendezvous owner of `unit` if it
/// joined `members`.
fn fresh_owner_of(unit: &[u8], members: &BTreeSet<Uuid>) -> Uuid {
    loop {
        let candidate = Uuid::new_v4();
        let mut with: Vec<Uuid> = members.iter().copied().collect();
        with.push(candidate);
        if owner(unit, &with) == Some(candidate) {
            return candidate;
        }
    }
}

/// How many of `tenant`'s maintained units `id` owns among `live`.
fn units_of(tenant: &TenantId, live: &BTreeSet<Uuid>, id: Uuid) -> u64 {
    let members: Vec<Uuid> = live.iter().copied().collect();
    let mut owned = 0;
    for signal in [Signal::Metrics, Signal::Logs, Signal::Spans] {
        for shard in 0..SHARD_COUNT {
            if owner(&unit_key(&tenant.hash(), signal, shard), &members) == Some(id) {
                owned += 1;
            }
        }
    }
    owned
}

/// Fails with the heartbeat task reading the registry without verifying it, or
/// admitting a version-1 record unsigned as every reader before ADR-3130 did:
/// a forged member is admitted, `workers_live` reads more than 2 at the next
/// heartbeat tick, and the unit split moves. Scrub's own read feeds neither
/// gauge; the next test covers it. On the dispatch ref it does not build:
/// `Cli` has no `--maintain-key-file` and the reject family does not exist.
#[tokio::test]
async fn unsigned_registry_record_is_refused_by_both_maintain_processes() {
    let tenant = TenantId::new("registry-auth-e2e");
    let store = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&store);
    publish_segment(store.as_ref(), &tenant).await;

    let key_file = tempfile::NamedTempFile::new().expect("temp key file");
    std::fs::write(key_file.path(), format!("{}\n", "5a".repeat(32))).expect("write key");
    let key_path = key_file.path().to_str().expect("utf8");

    let a = start(
        maintain_config(&clock, &tenant, keys_from_cli(key_path)),
        &store,
    )
    .await;
    let b = start(
        maintain_config(&clock, &tenant, keys_from_cli(key_path)),
        &store,
    )
    .await;
    let servers = [&a, &b];
    // Both records are written once both have read the registry, so each
    // admits the other at the next heartbeat.
    registry_current(&clock, &servers).await;
    step(&clock, &store, &servers).await;
    for server in servers {
        let body = scrape(server).await;
        assert_eq!(
            sample_value(&body, WORKERS_LIVE),
            Some(2),
            "the two maintain processes admit each other at the second heartbeat"
        );
        assert_eq!(sample_value(&body, MISSING_MAC), Some(0));
    }

    // A reader keyed by the same file admits both real records.
    let real = registered(store.as_ref()).await;
    let ids = [process_id(&a).await, process_id(&b).await];
    assert_eq!(real, BTreeSet::from(ids), "two real registry records");
    let reader = clock.worker();
    let reader_membership = MaintainMembership::new(keys_from_cli(key_path));
    let read = reader
        .live_set(store.as_ref(), &reader_membership, clock.now_ns())
        .await
        .expect("live set reads");
    let mut expected: BTreeSet<Uuid> = real.clone();
    expected.insert(reader.process_id());
    assert_eq!(read.iter().copied().collect::<BTreeSet<_>>(), expected);

    // Fresh ids that would each own the data unit if admitted.
    let data_unit = unit_key(&tenant.hash(), Signal::Metrics, 0);
    let forged = fresh_owner_of(&data_unit, &real);
    let forged_v1 = fresh_owner_of(&data_unit, &real);

    // For three heartbeats the records are refreshed, and then they age. Both
    // processes count both as missing_mac in every read of the window and
    // never admit them, and the units stay split between the two real
    // processes exactly as rendezvous over their two ids alone assigns them.
    const REFRESHED: u32 = 3;
    let mut missing_mac = 0;
    for beat in 1..=REFRESHED + WINDOW_BEATS {
        if beat <= REFRESHED {
            put_unsigned(store.as_ref(), forged, 2, clock.now_ns()).await;
            put_unsigned(store.as_ref(), forged_v1, 1, clock.now_ns()).await;
        }
        step(&clock, &store, &servers).await;
        // The records were last refreshed one heartbeat before beat REFRESHED.
        let age = if beat <= REFRESHED {
            1
        } else {
            beat - REFRESHED + 1
        };
        if age <= WINDOW_BEATS {
            missing_mac += 2;
        }
        for (server, id) in servers.into_iter().zip(ids) {
            let body = scrape(server).await;
            assert_eq!(
                sample_value(&body, WORKERS_LIVE),
                Some(2),
                "worker {id} admitted an unsigned record at beat {beat}"
            );
            assert_eq!(
                sample_value(&body, MISSING_MAC),
                Some(missing_mac),
                "worker {id} at beat {beat}, the forged records {age} heartbeats old"
            );
            assert_eq!(
                sample_value(&body, UNITS_OWNED),
                Some(units_of(&tenant, &real, id)),
                "worker {id} owns its share of the two-member split at beat {beat}"
            );
        }
    }

    // The test-side reader refuses both the same way.
    put_unsigned(store.as_ref(), forged, 2, clock.now_ns()).await;
    put_unsigned(store.as_ref(), forged_v1, 1, clock.now_ns()).await;
    let read = reader
        .live_set(store.as_ref(), &reader_membership, clock.now_ns())
        .await
        .expect("live set reads");
    assert!(!read.contains(&forged), "the reader admitted {forged}");
    assert!(
        !read.contains(&forged_v1),
        "the reader admitted {forged_v1}"
    );
    assert_eq!(read.len(), 3, "the reader admitted {read:?}");
    assert_eq!(
        reader_membership
            .record_rejects()
            .get(RecordReject::MissingMac),
        2
    );

    stop(a).await;
    stop(b).await;
}

/// A pass-through store that records which tokio task issued each PUT under
/// the registry prefix and each GET of one watched key. The heartbeat task
/// writes the process's record and reads the registry from the same task, so
/// a watched read from any task that never wrote a record is another reader's.
struct RegistrySpyStore {
    inner: MemoryStore,
    writers: Mutex<Vec<Option<tokio::task::Id>>>,
    watched: Mutex<Option<String>>,
    watched_reads: Mutex<Vec<Option<tokio::task::Id>>>,
}

impl RegistrySpyStore {
    fn new() -> Self {
        RegistrySpyStore {
            inner: MemoryStore::new(),
            writers: Mutex::new(Vec::new()),
            watched: Mutex::new(None),
            watched_reads: Mutex::new(Vec::new()),
        }
    }

    fn watch(&self, key: String) {
        *self.watched.lock().expect("spy mutex") = Some(key);
    }

    fn writers(&self) -> Vec<Option<tokio::task::Id>> {
        self.writers.lock().expect("spy mutex").clone()
    }

    /// Reads of the watched key as (from a registry-writing task, from any
    /// other task).
    fn watched_reads(&self) -> (u64, u64) {
        let writers = self.writers();
        let reads = self.watched_reads.lock().expect("spy mutex");
        let from_writer = reads.iter().filter(|id| writers.contains(id)).count() as u64;
        (from_writer, reads.len() as u64 - from_writer)
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for RegistrySpyStore {
    async fn put(
        &self,
        key: &str,
        data: bytes::Bytes,
        opts: PutOptions,
    ) -> Result<ravel_object_store::PutOutcome, ravel_object_store::StoreError> {
        if key.starts_with(WORKERS_PREFIX) {
            self.writers
                .lock()
                .expect("spy mutex")
                .push(tokio::task::try_id());
        }
        self.inner.put(key, data, opts).await
    }

    async fn get(
        &self,
        key: &str,
        range: GetRange,
    ) -> Result<ravel_object_store::GetOutcome, ravel_object_store::StoreError> {
        if self.watched.lock().expect("spy mutex").as_deref() == Some(key) {
            self.watched_reads
                .lock()
                .expect("spy mutex")
                .push(tokio::task::try_id());
        }
        self.inner.get(key, range).await
    }

    async fn head(
        &self,
        key: &str,
    ) -> Result<ravel_object_store::ObjectMeta, ravel_object_store::StoreError> {
        self.inner.head(key).await
    }

    async fn list(
        &self,
        prefix: &str,
        page: Option<ravel_object_store::PageToken>,
    ) -> Result<ravel_object_store::ListPage, ravel_object_store::StoreError> {
        self.inner.list(prefix, page).await
    }

    async fn list_delimited(
        &self,
        prefix: &str,
    ) -> Result<ravel_object_store::DelimitedList, ravel_object_store::StoreError> {
        self.inner.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), ravel_object_store::StoreError> {
        self.inner.delete(key).await
    }

    fn capabilities(&self) -> ravel_object_store::Capabilities {
        // multipart: false to match the refusing default `put_multipart` this
        // double inherits.
        ravel_object_store::Capabilities {
            multipart: false,
            ..self.inner.capabilities()
        }
    }
}

/// Scrub gates its shards on its own live-set read, separate from the
/// heartbeat task's. A lone maintain process with a corrupted object in the
/// data unit, and an unsigned record at an id that would own that unit if
/// admitted: scrub reads that record itself and counts it as `missing_mac`,
/// still scrubs the unit, and reports the corruption.
///
/// The two readers share one reject counter, so the test tells them apart at
/// the store: the spy tags each GET of the forged key with its tokio task, and
/// the heartbeat task is the one that wrote the registry record. With an
/// hour's heartbeat its one pass is over before the forged record is written,
/// so every `missing_mac` is one of scrub's reads.
///
/// Fails with scrub admitting the record unverified while the heartbeat task
/// still verifies: `missing_mac` stops matching the reads, scrub cedes the
/// unit, and the mismatch never surfaces.
#[tokio::test]
async fn scrub_does_not_cede_a_unit_to_an_unsigned_registry_record() {
    let tenant = TenantId::new("registry-auth-scrub-e2e");
    let spy = Arc::new(RegistrySpyStore::new());
    let store = &spy.inner;
    let clock = SteppedClock::new(store);
    let data_key = publish_segment(store, &tenant).await;
    let existing = store
        .get(&data_key, GetRange::Full)
        .await
        .expect("get object");
    let mut corrupted = existing.data.to_vec();
    corrupted[0] ^= 0x01;
    store
        .put(&data_key, corrupted.into(), PutOptions::default())
        .await
        .expect("overwrite corrupted object");

    let key_file = tempfile::NamedTempFile::new().expect("temp key file");
    std::fs::write(key_file.path(), format!("{}\n", "5a".repeat(32))).expect("write key");
    let mut config = maintain_config(
        &clock,
        &tenant,
        keys_from_cli(key_file.path().to_str().expect("utf8")),
    );
    // One shard, scrubbed once in every step; the maintenance loop heartbeats
    // once and makes no pass before the hour the test does not reach.
    config.shard_count = 1;
    config.maintain.shard_count = 1;
    config.maintain.interval = Duration::from_secs(3600);
    config.maintain.heartbeat_interval = Duration::from_secs(3600);
    config.scrub_period = PASS_INTERVAL;
    let running = start(config, &spy).await;
    registry_current(&clock, &[&running]).await;

    let own = registered(store).await;
    assert_eq!(own.len(), 1, "the process registered");
    let data_unit = unit_key(&tenant.hash(), Signal::Metrics, 0);
    let forged = fresh_owner_of(&data_unit, &own);
    spy.watch(heartbeat_key(&forged));
    put_unsigned(store, forged, 2, clock.now_ns()).await;

    // Every scrub tick reads the forged record once, counts it once as
    // missing_mac, keeps the unit and reports its corruption.
    let mismatch =
        "ravel_scrub_checksum_mismatch_total{mode=\"maintain\",signal=\"metrics\",level=\"l0\"}";
    for tick in 1..=3 {
        clock.advance(store, HEARTBEAT).await;
        let mut last = None;
        for _ in 0..MAX_POLLS {
            let body = scrape(&running).await;
            last = Some((
                spy.watched_reads(),
                sample_value(&body, MISSING_MAC),
                sample_value(&body, mismatch),
            ));
            if last == Some(((0, tick), Some(tick), Some(tick))) {
                break;
            }
            tokio::time::sleep(POLL_PAUSE).await;
        }
        assert_eq!(
            last,
            Some(((0, tick), Some(tick), Some(tick))),
            "((heartbeat reads, scrub reads), missing_mac, mismatches) after scrub tick {tick}"
        );
    }

    let writers = spy.writers();
    assert_eq!(writers.len(), 1, "one heartbeat write in the window");
    assert!(writers[0].is_some(), "the heartbeat write ran in a task");

    stop(running).await;
}
