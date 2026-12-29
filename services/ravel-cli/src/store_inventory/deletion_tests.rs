//! `store inventory --with-deletion-state` over a store that holds one of every
//! case the flag decides.

use std::collections::BTreeMap;

use bytes::Bytes;
use ravel_commit::signal;
use ravel_commit::{erasure, record};
use ravel_maintain::{
    Bucket, CompactorConfig, FixedClock, GcConfigValues, LegalHoldCheck, RetentionOutcome,
    SnapshotBlock, SnapshotReachability, bootstrap_gc_config, retention_sweep_bucket_with_reach,
    sweep_superseded, write_hold_set,
};
use ravel_object_store::fault::{FaultKind, FaultPlan, FaultStore, Op, Rule, ScriptedFault};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, InstrumentedStore, PutOptions, StoreMetrics, StoreOp};
use ravel_proto::commit::v1::{
    CompactionInputIdentity, CompactionPart, CompactionRecord, RetentionTombstone, RewriteDrop,
    RewriteRecord,
};
use serde_json::{Value, json};
use uuid::Uuid;

use super::*;
use crate::store::StoreKind;

const NS_PER_HOUR: i64 = 3_600_000_000_000;
/// The horizon `GcConfigValues::maintain_defaults` records: 25 h 5 min.
const HORIZON_NS: i64 = 25 * NS_PER_HOUR + 5 * 60 * 1_000_000_000;
const NOW_NS: i64 = 1_800_000_000 * 1_000_000_000;
/// The anchor whose horizon ends exactly now: the sweep may delete.
const PAST: i64 = NOW_NS - HORIZON_NS;
/// One nanosecond younger: the sweep may not delete yet.
const INSIDE: i64 = PAST + 1;

const TENANT: TenantHash = TenantHash([0xab; 16]);
const SHARD: u32 = 7;
/// The first ingest hour of the fixture, 100 hours before now.
const HOUR: u32 = 499_900;

/// Where an object of the fixture must land when the flag is on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Lands {
    Current,
    /// Held, and named by no record.
    Held,
    HeldAndNamed,
    Inside,
    Past,
}

struct Fixture {
    store: Arc<MemoryStore>,
    lands: BTreeMap<String, Lands>,
}

fn writer(hour: u32) -> Uuid {
    Uuid::from_u128(u128::from(hour))
}

fn part(tag: u8) -> CompactionPart {
    CompactionPart {
        part_index: 0,
        content_hash: vec![tag; 32],
        object_size: 1,
        series_count: 1,
        sample_count: 1,
        run_count: 1,
        min_event_ts_ns: 1,
        max_event_ts_ns: 2,
        segment_format_version: 1,
        ..CompactionPart::default()
    }
}

fn identity(hour: u32, seq: u64) -> CompactionInputIdentity {
    CompactionInputIdentity {
        writer_id: writer(hour).to_string(),
        writer_epoch: 1,
        writer_seq: seq,
    }
}

/// A version 1 compaction of `inputs` with one part.
fn compaction_record(
    sig: Signal,
    hour: u32,
    inputs: Vec<CompactionInputIdentity>,
    created: i64,
) -> CompactionRecord {
    CompactionRecord {
        format_version: 1,
        tenant_hash: TENANT.0.to_vec(),
        signal: signal::to_proto(sig) as i32,
        shard: SHARD,
        ingest_hour_bucket: hour,
        level: 1,
        input_set_hash: erasure::compute_compaction_input_set_hash(&inputs).to_vec(),
        inputs,
        parts: vec![part(1)],
        created_unix_ns: created,
        superseded_record_key: String::new(),
        count_index: None,
    }
}

/// An erasure rewrite of input 1 of `hour`, or of the whole record at
/// `replaces`.
fn rewrite_record(hour: u32, created: i64, replaces: Option<&str>) -> RewriteRecord {
    let request = Uuid::from_u128(9).to_string();
    let inputs = match replaces {
        None => vec![identity(hour, 1)],
        Some(_) => Vec::new(),
    };
    let requests = std::slice::from_ref(&request);
    RewriteRecord {
        format_version: 1,
        tenant_hash: TENANT.0.to_vec(),
        signal: signal::to_proto(Signal::Metrics) as i32,
        shard: SHARD,
        ingest_hour_bucket: hour,
        input_set_hash: erasure::compute_rewrite_input_set_hash(&inputs, replaces, requests)
            .to_vec(),
        inputs,
        parts: vec![part(2)],
        drops: vec![RewriteDrop {
            request_id: request,
            dropped_count: 1,
        }],
        created_unix_ns: created,
        superseded_record_key: replaces.unwrap_or_default().to_string(),
        count_index: None,
    }
}

/// An object whose metric-segment trailer is whole and carries a version far
/// above any this build reads.
fn future_segment() -> Vec<u8> {
    let mut body = vec![0u8; 10];
    body.extend(1u32.to_le_bytes());
    body.extend(0u32.to_le_bytes());
    body.extend(999u16.to_le_bytes());
    body.extend([1, 0]);
    body.extend(b"RSG1");
    body
}

impl Fixture {
    /// A store of its own with the same objects.
    async fn copy(&self) -> MemoryStore {
        let copy = MemoryStore::new();
        for key in self.lands.keys() {
            let got = self.store.get(key, GetRange::Full).await.expect("get");
            copy.put(key, got.data, PutOptions::default())
                .await
                .expect("put");
        }
        copy
    }

    async fn put(&mut self, key: &str, body: impl Into<Bytes>, lands: Lands) {
        self.store
            .put(key, body.into(), PutOptions::default())
            .await
            .expect("seed");
        self.lands.insert(key.to_string(), lands);
    }

    /// One L0 object of `size` bytes and the commit record that names it.
    async fn commit(&mut self, sig: Signal, hour: u32, seq: u64, size: usize, lands: Lands) {
        let record = record::build(record::NewCommitRecord {
            tenant_hash: TENANT,
            signal: sig,
            shard: SHARD,
            writer_id: writer(hour),
            writer_epoch: 1,
            writer_seq: seq,
            object_size: size as u64,
            content_hash: [seq as u8; 32],
            sample_count: 1,
            series_count: 1,
            min_event_ts_ns: 1,
            max_event_ts_ns: 2,
            min_ingest_ts_ns: 1,
            max_ingest_ts_ns: 2,
            segment_format_version: 1,
            created_unix_ns: i64::from(hour) * NS_PER_HOUR + 1,
            ingest_hour_bucket: hour,
        })
        .expect("commit record");
        let commit_key = keys::commit_key_for_record(&record).expect("commit key");
        self.put(&commit_key, record::encode(&record), lands).await;
        self.put(&record.object_key, vec![0u8; size], lands).await;
    }

    /// A compaction of inputs `1..=inputs` of `hour`, with a part of `size`
    /// bytes. The record and its part are current. Returns the record's key.
    async fn compaction(&mut self, hour: u32, inputs: u64, created: i64, size: usize) -> String {
        self.compaction_in(Signal::Metrics, hour, inputs, created, size)
            .await
    }

    async fn compaction_in(
        &mut self,
        sig: Signal,
        hour: u32,
        inputs: u64,
        created: i64,
        size: usize,
    ) -> String {
        let inputs = (1..=inputs).map(|seq| identity(hour, seq)).collect();
        let record = compaction_record(sig, hour, inputs, created);
        self.put_compaction(&record, size).await
    }

    /// `record` and its part of `size` bytes. Returns the record's key.
    async fn put_compaction(&mut self, record: &CompactionRecord, size: usize) -> String {
        let key = keys::compaction_record_key_for(record).expect("compaction key");
        let part_key = keys::reconstruct_l1_part_key(record, &record.parts[0]).expect("part key");
        self.put(&key, record::encode_compaction(record), Lands::Current)
            .await;
        self.put(&part_key, vec![0u8; size], Lands::Current).await;
        key
    }

    /// A rewrite record and its part, like [`Self::compaction`].
    async fn rewrite(&mut self, record: &RewriteRecord, size: usize) {
        let key = keys::rewrite_record_key_for(record).expect("rewrite key");
        let part_key =
            keys::reconstruct_rewrite_part_key(record, &record.parts[0]).expect("part key");
        self.put(&key, erasure::encode_rewrite(record), Lands::Current)
            .await;
        self.put(&part_key, vec![0u8; size], Lands::Current).await;
    }

    /// A bucket with one commit, one part, the tombstone, and for logs one
    /// count index.
    async fn tombstoned(
        &mut self,
        sig: Signal,
        hour: u32,
        retired: i64,
        sizes: [usize; 3],
        lands: Lands,
    ) {
        self.commit(sig, hour, 1, sizes[0], lands).await;
        let hour_text = keys::ingest_hour_string(hour);
        let base = format!("t/{}/{}", TENANT.to_hex(), sig.key_prefix());
        let part_key = keys::l1_part_key(
            &TENANT,
            sig,
            SHARD,
            hour,
            "0303030303030303",
            0,
            "0404040404040404",
        )
        .expect("part key");
        self.put(&part_key, vec![0u8; sizes[1]], lands).await;
        if sig == Signal::Logs {
            let key = format!(
                "{base}/cidx/{SHARD:04}/{hour_text}/0123456789abcdef.fedcba9876543210.cidx"
            );
            self.put(&key, vec![0u8; sizes[2]], lands).await;
        }
        let tombstone = RetentionTombstone {
            format_version: 1,
            tenant_hash: TENANT.0.to_vec(),
            signal: signal::to_proto(sig) as i32,
            shard: SHARD,
            ingest_hour_bucket: hour,
            retired_at_ns: retired,
            retention_window_ns: 1,
            record_count_observed: 1,
        };
        let key = keys::retention_tombstone_key_for(&tombstone).expect("tombstone key");
        self.put(&key, record::encode_tombstone(&tombstone), lands)
            .await;
    }

    async fn hold(&mut self, id: u128, scope: &str) {
        write_hold_set(
            self.store.as_ref(),
            &TENANT,
            Uuid::from_u128(id),
            NOW_NS - NS_PER_HOUR,
            scope,
            "case 1",
        )
        .await
        .expect("hold");
    }

    /// The data object of input 1 of `hour`.
    fn data_key(&self, hour: u32) -> String {
        let prefix = format!(
            "t/{}/m/l0/{SHARD:04}/{}.1.{:020}.",
            TENANT.to_hex(),
            writer(hour),
            1
        );
        let mut keys = self.lands.keys().filter(|key| key.starts_with(&prefix));
        keys.next().expect("the data object").clone()
    }

    /// Record every object the seeding helpers wrote without a row: the hold
    /// records, their audit objects and `sys/gc`, all current.
    async fn finish(mut self) -> Self {
        let listed = ravel_object_store::list_all(self.store.as_ref(), "")
            .await
            .expect("list");
        for meta in listed {
            self.lands.entry(meta.key).or_insert(Lands::Current);
        }
        self
    }

    /// Every object of the bucket of `hour`, its L0 data objects included.
    async fn bucket_sum(&self, hour: u32) -> Counts {
        let dir = format!("/{}/", keys::ingest_hour_string(hour));
        let writer = writer(hour).to_string();
        let mut sum = Counts::default();
        for key in self.lands.keys() {
            if key.contains(&dir) || key.contains(&writer) {
                sum.add(self.store.head(key).await.expect("head").size);
            }
        }
        sum
    }

    async fn sum(&self, wanted: &[Lands]) -> Counts {
        let mut sum = Counts::default();
        for (key, lands) in &self.lands {
            if wanted.contains(lands) {
                let meta = self.store.head(key).await.expect("head");
                sum.add(meta.size);
            }
        }
        sum
    }
}

async fn fixture() -> Fixture {
    fixture_with(INSIDE).await
}

/// Data sizes are distinct powers of two, so that a data object in the wrong
/// row shows in the figure. `inside` anchors the records whose objects are
/// inside the horizon.
async fn fixture_with(inside: i64) -> Fixture {
    let store = MemoryStore::new();
    let age = NOW_NS / 1_000_000 - 200 * DAY_MS;
    store.set_clock_ms(age.try_into().expect("fixture time"));
    bootstrap_gc_config(&store, GcConfigValues::maintain_defaults(), NOW_NS)
        .await
        .expect("sys/gc");
    let mut f = Fixture {
        store: Arc::new(store),
        lands: BTreeMap::new(),
    };
    // Two ordinary commits, the second under a legal hold, and a config object.
    f.commit(Signal::Metrics, HOUR, 1, 1 << 10, Lands::Current)
        .await;
    f.put(
        &format!("t/{}/config", TENANT.to_hex()),
        vec![0u8; 1 << 11],
        Lands::Current,
    )
    .await;
    f.commit(Signal::Metrics, HOUR + 1, 1, 1 << 12, Lands::Current)
        .await;
    let held = f.data_key(HOUR + 1);
    f.lands.insert(held.clone(), Lands::Held);
    f.hold(1, &held).await;
    // One tombstoned bucket on each side of the horizon.
    f.tombstoned(
        Signal::Metrics,
        HOUR + 2,
        inside,
        [1 << 13, 1 << 14, 0],
        Lands::Inside,
    )
    .await;
    f.tombstoned(
        Signal::Logs,
        HOUR + 3,
        PAST,
        [1 << 15, 1 << 16, 1 << 17],
        Lands::Past,
    )
    .await;
    // One compaction input on each side. Input 2 of the second bucket is in no
    // record, so it is a current object beside a superseded one.
    f.commit(Signal::Metrics, HOUR + 4, 1, 1 << 18, Lands::Inside)
        .await;
    f.compaction(HOUR + 4, 1, inside, 1).await;
    f.commit(Signal::Metrics, HOUR + 5, 1, 1 << 19, Lands::Past)
        .await;
    f.commit(Signal::Metrics, HOUR + 5, 2, 1 << 20, Lands::Current)
        .await;
    f.compaction(HOUR + 5, 1, PAST, 2).await;
    // One erasure-rewrite input on each side.
    f.commit(Signal::Metrics, HOUR + 6, 1, 1 << 21, Lands::Inside)
        .await;
    f.rewrite(&rewrite_record(HOUR + 6, inside, None), 4).await;
    f.commit(Signal::Metrics, HOUR + 7, 1, 1 << 22, Lands::Past)
        .await;
    f.rewrite(&rewrite_record(HOUR + 7, PAST, None), 8).await;
    // A superseded input past the horizon whose data object is under a hold.
    f.commit(Signal::Metrics, HOUR + 8, 1, 1 << 23, Lands::HeldAndNamed)
        .await;
    f.compaction(HOUR + 8, 1, PAST, 16).await;
    let named = f.data_key(HOUR + 8);
    f.hold(2, &named).await;
    f.finish().await
}

type Counted = (Arc<dyn ObjectStoreBackend>, Arc<StoreMetrics>);

fn counted(store: impl ObjectStoreBackend + 'static) -> Counted {
    let metrics = Arc::new(StoreMetrics::default());
    let store = InstrumentedStore::with_metrics(store, Arc::clone(&metrics));
    (Arc::new(store), metrics)
}

/// The command's result and everything it printed.
async fn inventory(
    store: &Arc<dyn ObjectStoreBackend>,
    args: InventoryArgs,
) -> (anyhow::Result<()>, String) {
    let mut out = Vec::new();
    let result = run(
        Arc::clone(store),
        StoreSelection::explicit(StoreKind::Memory),
        &args,
        NOW_NS,
        &mut out,
    )
    .await;
    (result, String::from_utf8(out).expect("utf-8"))
}

fn with_flag(json: bool) -> InventoryArgs {
    InventoryArgs {
        json,
        with_deletion_state: true,
        ..InventoryArgs::default()
    }
}

fn parsed(text: &str) -> Value {
    serde_json::from_str(text).expect("one JSON object")
}

fn figure(value: &Value) -> Counts {
    let number = |name: &str| value[name].as_u64().expect(name);
    Counts {
        objects: number("objects"),
        bytes: number("bytes"),
    }
}

fn counts(objects: u64, bytes: u64) -> Counts {
    Counts { objects, bytes }
}

/// The figure of one row of `states`.
fn state(report: &Value, name: &str) -> Counts {
    let rows = report["states"].as_array().expect("states");
    let row = rows.iter().find(|row| row["state"] == name).expect(name);
    assert_eq!(row["available"], true, "{name}");
    assert_eq!(row["reason"], Value::Null, "{name}");
    figure(row)
}

async fn report_at(f: &Fixture, now_ns: i64) -> Report {
    let store: Arc<dyn ObjectStoreBackend> = f.store.clone();
    take(&store, "memory", "", now_ns, None, true)
        .await
        .expect("report")
}

fn deletion(report: &Report) -> &DeletionState {
    report.deletion_state.as_ref().expect("deletion state")
}

/// Every row and sub-figure of the fixture, the partition, and the GETs.
///
/// A mutant that puts every object of a tombstoned bucket past the horizon, or
/// a held object that a record names in the delayed row, or that reads the
/// records on the untagged handle, fails here.
#[tokio::test]
async fn each_object_lands_in_its_row_and_every_get_is_counted_under_harness() {
    let f = fixture().await;
    let current = f.sum(&[Lands::Current]).await;
    let inside = f.sum(&[Lands::Inside]).await;
    let past = f.sum(&[Lands::Past]).await;
    let held = f.sum(&[Lands::Held, Lands::HeldAndNamed]).await;
    let named = f.sum(&[Lands::HeldAndNamed]).await;
    // Data bytes of each row; the rest is the records beside them.
    assert_eq!((inside.objects, past.objects), (8, 9));
    assert_eq!((held.objects, named.objects), (3, 2));
    assert!(inside.bytes > (1 << 13) + (1 << 14) + (1 << 18) + (1 << 21));
    assert!(past.bytes > (1 << 15) + (1 << 16) + (1 << 17) + (1 << 19) + (1 << 22));
    assert!(held.bytes > (1 << 12) + (1 << 23));

    // What the command reads: sys/gc, the two hold records with their audit
    // objects, the two tombstones, the five compaction and rewrite records,
    // and the commit record of each object they name. The commit records of
    // the two ordinary commits and of the input no record names are not read.
    let mut read = counts(0, 0);
    let mut unread_commits = 0;
    for key in f.lands.keys() {
        let ordinary = [HOUR, HOUR + 1]
            .iter()
            .any(|hour| key.contains(&writer(*hour).to_string()))
            || key.contains(&format!("{}.1.{:020}", writer(HOUR + 5), 2));
        let record = key.ends_with(".cmt") || key.ends_with(".tmb");
        if record && ordinary {
            unread_commits += 1;
        } else if record || key == "sys/gc" || key.contains("/u/l0/") {
            read.add(f.store.head(key).await.expect("head").size);
        }
    }
    assert_eq!((read.objects, unread_commits), (19, 3));
    // The version probe of the logs bucket past the horizon reads the last
    // 64 KiB of its L0 object (32 KiB) and of its part (64 KiB).
    let read = read.plus(counts(2, (1 << 15) + (1 << 16)));

    let listed = f.lands.len() as u64;
    let (store, metrics) = counted(f.store);
    let (result, text) = inventory(&store, with_flag(true)).await;
    result.expect("the rows add up");
    let report = parsed(&text);
    assert_eq!(state(&report, "current"), current);
    assert_eq!(state(&report, "held"), held);
    assert_eq!(state(&report, "delayed"), inside.plus(past));
    let detail = &report["deletion_state"];
    assert_eq!(figure(&detail["delayed_inside_horizon"]), inside);
    assert_eq!(figure(&detail["delayed_past_horizon"]), past);
    assert_eq!(figure(&detail["held_named_for_deletion"]), named);
    assert_eq!(
        detail["not_known"],
        json!({"objects": 0, "bytes": 0, "records": []})
    );
    assert_eq!(detail["protection_horizon_ns"], HORIZON_NS);
    assert_eq!(report["report_version"], 2);

    let rows = current.plus(held).plus(inside).plus(past);
    assert_eq!(rows, figure(&report["total"]));
    assert_eq!(rows.objects, listed);

    assert_eq!(report["requests"]["get_calls"], read.objects);
    assert_eq!(report["requests"]["get_bytes"], read.bytes);
    assert_eq!(report["requests"]["list_calls"], 3);
    for task in StoreTask::ALL {
        for op in StoreOp::ALL {
            let expected = match (task, op) {
                (StoreTask::Harness, StoreOp::Get) => read.objects,
                (StoreTask::Harness, StoreOp::List) => 3,
                _ => 0,
            };
            let calls = metrics.task_snapshot(task).op(op).calls;
            assert_eq!(calls, expected, "{task:?} {op:?}");
        }
    }
    let snapshot = metrics.snapshot();
    assert_eq!((snapshot.put.calls, snapshot.delete.calls), (0, 0));
    assert_eq!(snapshot.get.bytes, read.bytes);
}

#[tokio::test]
async fn the_text_form_has_the_figures_of_the_json_form() {
    let (store, _) = counted(fixture().await.store);
    let report = parsed(&inventory(&store, with_flag(true)).await.1);
    let (result, text) = inventory(&store, with_flag(false)).await;
    result.expect("inventory");
    let lines: Vec<String> = text
        .lines()
        .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
        .collect();
    let detail = &report["deletion_state"];
    let row = |name: &str, c: Counts| format!("{name} {} {}", c.objects, c.bytes);
    for expected in [
        row("current", state(&report, "current")),
        row("held", state(&report, "held")),
        row("delayed", state(&report, "delayed")),
        row("delayed, inside", figure(&detail["delayed_inside_horizon"])),
        row("delayed, past", figure(&detail["delayed_past_horizon"])),
        row("held and named", figure(&detail["held_named_for_deletion"])),
        row("not known", counts(0, 0)),
        format!("protection horizon: {HORIZON_NS} ns"),
        format!(
            "GET calls: {} ({} bytes)",
            report["requests"]["get_calls"], report["requests"]["get_bytes"]
        ),
    ] {
        assert!(lines.contains(&expected), "{expected:?} is not in\n{text}");
    }
}

/// The two files hold what the command printed for this fixture before the
/// flag existed. The two reasons now name the flag; nothing else differs.
#[tokio::test]
async fn without_the_flag_only_the_two_reasons_changed_and_no_get_is_issued() {
    const NAMES_FLAG: &str = ". Pass --with-deletion-state to read the records";
    let (store, metrics) = counted(fixture().await.store);
    for (json, before) in [
        (true, include_str!("testdata/without_flag.json")),
        (false, include_str!("testdata/without_flag.txt")),
    ] {
        let args = InventoryArgs {
            json,
            ..InventoryArgs::default()
        };
        let (result, text) = inventory(&store, args).await;
        result.expect("inventory");
        assert_eq!(text.matches(NAMES_FLAG).count(), 2);
        assert_eq!(text.replace(NAMES_FLAG, ""), before);
    }
    assert_eq!(metrics.snapshot().get.calls, 0);
}

/// One nanosecond before the horizon of the older records ends nothing is past
/// it, and one nanosecond after now the younger ones are past it too.
#[tokio::test]
async fn an_object_is_past_the_horizon_from_the_instant_it_ends() {
    let f = fixture().await;
    let inside = f.sum(&[Lands::Inside]).await;
    let past = f.sum(&[Lands::Past]).await;
    let none = Counts::default();
    for (now_ns, expected) in [
        (NOW_NS - 1, (inside.plus(past), none)),
        (NOW_NS, (inside, past)),
        (NOW_NS + 1, (none, inside.plus(past))),
    ] {
        let report = report_at(&f, now_ns).await;
        report.reconcile().expect("reconciles");
        let state = deletion(&report);
        assert_eq!(
            (state.delayed_inside_horizon, state.delayed_past_horizon),
            expected,
            "{}",
            now_ns - NOW_NS
        );
    }
}

/// A young rewrite that replaced a whole compaction record keeps that record,
/// its part and the inputs below it inside the horizon, though the compaction
/// itself is past it.
#[tokio::test]
async fn a_chain_waits_for_the_horizon_of_its_newest_record() {
    let mut f = fixture().await;
    let before = report_at(&f, NOW_NS).await;
    let hour = HOUR + 9;
    f.commit(Signal::Metrics, hour, 1, 100, Lands::Inside).await;
    let old = f.compaction(hour, 1, PAST, 50).await;
    f.rewrite(&rewrite_record(hour, INSIDE, Some(&old)), 7)
        .await;
    let chain = f.lands.iter().filter(|(key, _)| {
        key.contains(&writer(hour).to_string())
            || **key == old
            || (key.contains("/l1/")
                && key.contains(&keys::ingest_hour_string(hour))
                && !key.contains("0202020202020202"))
    });
    let mut expected = deletion(&before).delayed_inside_horizon;
    for (key, _) in chain {
        expected.add(f.store.head(key).await.expect("head").size);
    }
    let report = report_at(&f, NOW_NS).await;
    let after = deletion(&report);
    // The commit record, its data object, the old record and its part.
    assert_eq!(
        after.delayed_inside_horizon.objects,
        deletion(&before).delayed_inside_horizon.objects + 4
    );
    assert_eq!(after.delayed_inside_horizon, expected);
    assert_eq!(
        after.delayed_past_horizon,
        deletion(&before).delayed_past_horizon
    );
}

/// A hold on one key of a tombstoned bucket holds the bucket, and a hold on an
/// orphan's key holds its quarantined copy.
#[tokio::test]
async fn a_hold_on_one_key_holds_its_whole_bucket() {
    let mut f = fixture().await;
    let hour = HOUR + 10;
    f.tombstoned(
        Signal::Metrics,
        hour,
        PAST,
        [10, 20, 0],
        Lands::HeldAndNamed,
    )
    .await;
    let key = f.data_key(hour);
    f.hold(3, &key).await;
    let orphan = format!("t/{}/m/l0/0001/orphan", TENANT.to_hex());
    f.put(
        &format!("quarantine/{orphan}/q1"),
        vec![0u8; 5],
        Lands::Held,
    )
    .await;
    f.hold(4, &orphan).await;
    let f = f.finish().await;
    let report = report_at(&f, NOW_NS).await;
    report.reconcile().expect("reconciles");
    let state = deletion(&report);
    assert_eq!(state.held, f.sum(&[Lands::Held, Lands::HeldAndNamed]).await);
    assert_eq!(
        state.held_named_for_deletion,
        f.sum(&[Lands::HeldAndNamed]).await
    );
    assert_eq!(state.delayed_past_horizon, f.sum(&[Lands::Past]).await);
}

/// One data object in a format version this build does not read holds its
/// tombstoned bucket once the horizon has passed.
#[tokio::test]
async fn an_unread_format_version_holds_the_bucket_past_its_horizon() {
    let mut f = fixture().await;
    let hour = HOUR + 11;
    f.tombstoned(
        Signal::Metrics,
        hour,
        PAST,
        [10, 20, 0],
        Lands::HeldAndNamed,
    )
    .await;
    let data = f.data_key(hour);
    f.put(&data, future_segment(), Lands::HeldAndNamed).await;
    let report = report_at(&f, NOW_NS).await;
    report.reconcile().expect("reconciles");
    assert_eq!(
        deletion(&report).held_named_for_deletion,
        f.sum(&[Lands::HeldAndNamed]).await
    );
    // Before its horizon ends the sweep would not look at the version.
    let report = report_at(&f, NOW_NS - 1).await;
    assert_eq!(
        deletion(&report).held_named_for_deletion.objects,
        2,
        "only the input under a legal hold"
    );
}

/// The key of the one record under `HOUR + offset` whose file name starts with
/// `name`.
fn record_key(f: &Fixture, offset: u32, name: &str) -> String {
    let dir = format!(
        "/c/{SHARD:04}/{}/{name}",
        keys::ingest_hour_string(HOUR + offset)
    );
    let mut keys = f.lands.keys().filter(|key| key.contains(&dir));
    keys.next().expect(name).clone()
}

/// Every GET of a key that contains `key` fails.
fn refusing(key: &str) -> FaultPlan {
    let fault = ScriptedFault::Permanent("scripted".to_string());
    FaultPlan::empty().with_rule(Rule::new(Op::Get, fault).with_key_contains(key))
}

/// The report and the error of a run in which one record cannot be used.
async fn undecided(store: Arc<dyn ObjectStoreBackend>) -> (Value, String) {
    let (result, text) = inventory(&store, with_flag(true)).await;
    let err = result.expect_err("objects are not known").to_string();
    (parsed(&text), err)
}

/// Each record kind, refused by the store and with a corrupt body: its objects
/// are not known, the report and the error name it, and the figures of the
/// other buckets stand.
#[tokio::test]
async fn a_record_that_cannot_be_read_leaves_its_objects_not_known() {
    let f = fixture().await;
    let all = f.sum(&[Lands::Current, Lands::Inside, Lands::Past]).await;
    let held = f.sum(&[Lands::Held, Lands::HeldAndNamed]).await;
    let commit = format!("{}.", writer(HOUR + 5));
    // The bucket's hour offset, the file name of its record, and the objects
    // the record leaves undecided: every object of the bucket.
    for (offset, name, objects) in [
        (3, "retire.tmb", 5),
        (5, "l1.", 6),
        (7, "rw.", 4),
        (5, commit.as_str(), 6),
    ] {
        let key = record_key(&f, offset, name);
        let expected = f.bucket_sum(HOUR + offset).await;
        assert_eq!(expected.objects, objects, "{name}");

        let plan = refusing(&key);
        let faulty = Arc::new(FaultStore::new(f.store.clone(), plan));
        let counters = Arc::clone(&faulty);
        let refused = undecided(faulty).await;
        assert_eq!(
            counters.fault_count(Op::Get, FaultKind::Permanent),
            1,
            "{name}"
        );

        let corrupt = f.copy().await;
        corrupt
            .put(&key, Bytes::from_static(b"\xff\xff"), PutOptions::default())
            .await
            .expect("corrupt");
        let size_change = f.store.head(&key).await.expect("head").size - 2;
        let garbled = undecided(Arc::new(corrupt)).await;

        for ((report, err), shrunk) in [(refused, 0), (garbled, size_change)] {
            let expected = counts(expected.objects, expected.bytes - shrunk);
            let not_known = &report["deletion_state"]["not_known"];
            assert_eq!(figure(not_known), expected, "{name}");
            assert_eq!(not_known["records"].as_array().expect("records").len(), 1);
            assert_eq!(not_known["records"][0]["record"], key, "{name}");
            assert_eq!(figure(&not_known["records"][0]), expected, "{name}");
            assert!(err.contains(&key), "{err}");
            assert_eq!(state(&report, "held"), held, "{name}");
            let rest = state(&report, "current").plus(state(&report, "delayed"));
            assert_eq!(rest.plus(expected), counts(all.objects, all.bytes - shrunk));
        }
    }
}

const UNRESOLVED: &str = "the bucket's compaction and rewrite records do not resolve to one \
                          supersession chain, and the sweep refuses them too";
const NO_RECORD: &str = "the key is no record this build knows";

/// The commit prefix of the metrics bucket of `hour`.
fn commit_prefix(hour: u32) -> String {
    let hour = keys::ingest_hour_string(hour);
    format!("t/{}/m/c/{SHARD:04}/{hour}/", TENANT.to_hex())
}

/// Both output forms print one not-known entry, `record` with `reason` and
/// `expected`, and then the command fails. Returns the JSON report.
async fn assert_one_not_known(f: &Fixture, record: &str, reason: &str, expected: Counts) -> Value {
    let Counts { objects, bytes } = expected;
    let (report, err) = undecided(f.store.clone()).await;
    let entry = json!({
        "record": record, "reason": reason, "objects": objects, "bytes": bytes,
    });
    assert_eq!(
        report["deletion_state"]["not_known"],
        json!({ "objects": objects, "bytes": bytes, "records": [entry] })
    );
    assert_eq!(
        err,
        format!(
            "the state of {objects} objects and {bytes} bytes is not known, because these \
             records could not be read: {record} ({reason})"
        )
    );
    let store: Arc<dyn ObjectStoreBackend> = f.store.clone();
    let (result, text) = inventory(&store, with_flag(false)).await;
    assert_eq!(result.expect_err("objects are not known").to_string(), err);
    let line = format!("not known: {objects} objects, {bytes} bytes: {record}: {reason}");
    assert!(
        text.lines().any(|printed| printed == line),
        "{line:?} is not in\n{text}"
    );
    report
}

/// The sweep follows a chain of 64 records and refuses one of 65. Every record
/// of it can be read, so the entry names the bucket and no record.
#[tokio::test]
async fn a_chain_deeper_than_the_sweeps_bound_names_the_bucket_prefix() {
    let mut f = fixture().await;
    let store: Arc<dyn ObjectStoreBackend> = f.store.clone();
    let before = parsed(&inventory(&store, with_flag(true)).await.1);
    let hour = HOUR + 12;
    f.commit(Signal::Metrics, hour, 1, 100, Lands::Past).await;
    let mut record = rewrite_record(hour, PAST, None);
    f.rewrite(&record, 1).await;
    for depth in 2..=65 {
        if depth == 65 {
            let (result, _) = inventory(&store, with_flag(true)).await;
            result.expect("a chain of 64 records is followed");
        }
        let below = keys::rewrite_record_key_for(&record).expect("rewrite key");
        record = rewrite_record(hour, PAST, Some(&below));
        f.rewrite(&record, 1).await;
    }
    // The commit record and its data object, 65 rewrite records, 65 parts.
    let expected = f.bucket_sum(hour).await;
    assert_eq!(expected.objects, 132);
    let report = assert_one_not_known(&f, &commit_prefix(hour), UNRESOLVED, expected).await;
    for row in ["current", "held", "delayed"] {
        assert_eq!(state(&report, row), state(&before, row), "{row}");
    }
}

/// A version 2 compaction record has to have the inputs of the record it
/// names. Here it has one more, so neither record can be taken for the live
/// one, with no chain walked.
#[tokio::test]
async fn records_that_do_not_resolve_to_one_chain_name_the_bucket_prefix() {
    let mut f = fixture().await;
    let hour = HOUR + 13;
    for seq in [1, 2] {
        f.commit(Signal::Metrics, hour, seq, 100, Lands::Past).await;
    }
    let old = f.compaction(hour, 1, PAST, 50).await;
    let inputs = vec![identity(hour, 1), identity(hour, 2)];
    let hash = erasure::compute_superseding_compaction_input_set_hash(&inputs, &old);
    let successor = CompactionRecord {
        format_version: 2,
        input_set_hash: hash.to_vec(),
        superseded_record_key: old,
        ..compaction_record(Signal::Metrics, hour, inputs, PAST)
    };
    f.put_compaction(&successor, 60).await;
    // Two commit records and data objects, two compaction records and parts.
    let expected = f.bucket_sum(hour).await;
    assert_eq!(expected.objects, 8);
    assert_one_not_known(&f, &commit_prefix(hour), UNRESOLVED, expected).await;
}

/// A record that decodes and names an impossible input is found out only after
/// other records were read, and the sweep's error does not say which it is.
#[tokio::test]
async fn an_input_that_gives_no_key_names_the_bucket_prefix() {
    let mut f = fixture().await;
    let hour = HOUR + 14;
    f.commit(Signal::Metrics, hour, 1, 100, Lands::Past).await;
    f.compaction(hour, 1, PAST, 50).await;
    let input = CompactionInputIdentity {
        writer_id: "no-uuid".to_string(),
        ..identity(hour, 1)
    };
    let record = compaction_record(Signal::Metrics, hour, vec![input], PAST);
    f.put_compaction(&record, 60).await;
    let expected = f.bucket_sum(hour).await;
    assert_eq!(expected.objects, 6);
    let reason = "invalid writer id \"no-uuid\"";
    assert_one_not_known(&f, &commit_prefix(hour), reason, expected).await;
}

/// A commit record that has the body of another one is itself at fault, though
/// the sweep's error for it is a key error too.
#[tokio::test]
async fn a_commit_record_under_another_ones_key_is_the_record_of_its_entry() {
    let mut f = fixture().await;
    let hour = HOUR + 5;
    let commit = |seq: u64| {
        let end = format!("{seq:020}.cmt");
        let mut keys = f
            .lands
            .keys()
            .filter(|key| key.starts_with(&commit_prefix(hour)) && key.ends_with(&end));
        keys.next().expect("the commit record").clone()
    };
    let (named, other) = (commit(1), commit(2));
    let body = f.store.get(&other, GetRange::Full).await.expect("get").data;
    f.put(&named, body, Lands::Current).await;
    let expected = f.bucket_sum(hour).await;
    assert_eq!(expected.objects, 6);
    let reason = format!(
        "malformed key {named:?}: commit key does not match record identity (expected {other:?})"
    );
    assert_one_not_known(&f, &named, &reason, expected).await;
}

/// A key in a bucket's commit prefix that is no record leaves the bucket not
/// known, and the entry names that key.
#[tokio::test]
async fn an_unknown_key_in_a_bucket_is_the_record_of_its_entry() {
    let mut f = fixture().await;
    let hour = HOUR + 5;
    let stray = format!("{}stray.bin", commit_prefix(hour));
    f.put(&stray, vec![0u8; 9], Lands::Current).await;
    let expected = f.bucket_sum(hour).await;
    assert_eq!(expected.objects, 7);
    assert_one_not_known(&f, &stray, NO_RECORD, expected).await;
}

/// The same among the legal-hold records leaves the tenant not known. The key
/// sorts after the hold records, which are healthy.
#[tokio::test]
async fn an_unknown_key_among_the_hold_records_is_the_record_of_its_entry() {
    let mut f = fixture().await;
    let tenant = format!("t/{}/", TENANT.to_hex());
    let hour = keys::ingest_hour_string(HOUR + 200);
    let stray = format!("{tenant}u/c/0000/{hour}/stray.bin");
    f.put(&stray, vec![0u8; 9], Lands::Current).await;
    let holds = format!("{tenant}u/c/0000/");
    let last = f.lands.keys().rfind(|key| key.starts_with(&holds));
    assert_eq!(last, Some(&stray));
    let mut expected = Counts::default();
    for key in f.lands.keys().filter(|key| key.starts_with(&tenant)) {
        expected.add(f.store.head(key).await.expect("head").size);
    }
    assert_one_not_known(&f, &stray, NO_RECORD, expected).await;
}

/// The format-version hold reads the data objects of a tombstoned bucket past
/// its horizon. One that cannot be read leaves the bucket not known.
#[tokio::test]
async fn a_data_object_that_cannot_be_read_leaves_its_bucket_not_known() {
    let f = fixture().await;
    let hour = HOUR + 3;
    let writer = writer(hour).to_string();
    let mut keys = f.lands.keys();
    let data = keys
        .find(|key| key.contains("/l0/") && key.contains(&writer))
        .expect("the data object");
    let faulty = Arc::new(FaultStore::new(f.store.clone(), refusing(data)));
    let counters = Arc::clone(&faulty);
    let (report, err) = undecided(faulty).await;
    assert_eq!(counters.fault_count(Op::Get, FaultKind::Permanent), 1);
    let not_known = &report["deletion_state"]["not_known"];
    assert_eq!(figure(not_known), f.bucket_sum(hour).await);
    assert_eq!(not_known["records"][0]["record"], *data);
    assert!(err.contains(data), "{err}");
}

/// The sweep takes an absent record for one it already deleted. Here the
/// listing had it, so its data object must not pass for a current one.
#[tokio::test]
async fn a_record_that_is_gone_since_the_listing_leaves_its_objects_not_known() {
    let f = fixture().await;
    let commit = format!("{}.", writer(HOUR + 4));
    for (offset, name) in [
        (3, "retire.tmb"),
        (4, commit.as_str()),
        (5, "l1."),
        (7, "rw."),
    ] {
        let key = record_key(&f, offset, name);
        let plan = FaultPlan::empty()
            .with_rule(Rule::new(Op::Get, ScriptedFault::NotFoundBlip).with_key_contains(&key));
        let faulty = Arc::new(FaultStore::new(f.store.clone(), plan));
        let counters = Arc::clone(&faulty);
        let (report, err) = undecided(faulty).await;
        assert_eq!(counters.fault_count(Op::Get, FaultKind::NotFoundBlip), 1);
        let not_known = &report["deletion_state"]["not_known"];
        assert_eq!(not_known["records"][0]["record"], key, "{name}");
        assert!(figure(not_known).objects > 1, "{name}");
        assert!(err.contains("gone since it was listed"), "{err}");
    }
}

/// Without the hold set nothing of the tenant can be told apart from held, and
/// without `sys/gc` nothing named for deletion has a side.
#[tokio::test]
async fn the_hold_records_and_the_horizon_leave_their_whole_scope_not_known() {
    let f = fixture().await;
    let tenant = format!("t/{}/", TENANT.to_hex());
    let mut under_tenant = Counts::default();
    for key in f.lands.keys().filter(|key| key.starts_with(&tenant)) {
        under_tenant.add(f.store.head(key).await.expect("head").size);
    }
    let delayed = f.sum(&[Lands::Inside, Lands::Past]).await;
    for (record, scope) in [("/u/l0/0000/", under_tenant), ("sys/gc", delayed)] {
        let plan = refusing(record);
        let faulty = Arc::new(FaultStore::new(f.store.clone(), plan));
        let counters = Arc::clone(&faulty);
        let (report, err) = undecided(faulty).await;
        assert_eq!(
            counters.fault_count(Op::Get, FaultKind::Permanent),
            1,
            "{record}"
        );
        let not_known = &report["deletion_state"]["not_known"];
        assert_eq!(figure(not_known), scope, "{record}");
        assert!(err.contains(record), "{err}");
    }
    let without = f.copy().await;
    without.delete("sys/gc").await.expect("delete");
    let (report, err) = undecided(Arc::new(without)).await;
    assert_eq!(figure(&report["deletion_state"]["not_known"]), delayed);
    assert_eq!(
        report["deletion_state"]["protection_horizon_ns"],
        Value::Null
    );
    assert!(
        err.contains("sys/gc (the bucket has no such object)"),
        "{err}"
    );
}

#[tokio::test]
async fn a_prefix_that_cuts_through_a_tenant_is_refused_before_any_call() {
    let f = fixture().await;
    let hash = TENANT.to_hex();
    let whole = f.lands.keys().filter(|key| key.starts_with("t/")).count();
    let (store, metrics) = counted(f.store);
    for prefix in [
        format!("t/{hash}/m/"),
        format!("t/{hash}/m"),
        "t/ab/".to_string(),
        "t/xy".to_string(),
        "sys/".to_string(),
        "quarantine/".to_string(),
    ] {
        let args = InventoryArgs {
            prefix: prefix.clone(),
            ..with_flag(true)
        };
        let (result, text) = inventory(&store, args).await;
        let err = result.expect_err(&prefix).to_string();
        assert!(err.contains("needs whole tenants"), "{err}");
        assert_eq!(text, "");
    }
    let calls = |metrics: &StoreMetrics| {
        let snapshot = metrics.snapshot();
        snapshot.list.calls + snapshot.get.calls
    };
    assert_eq!(calls(&metrics), 0);
    // sys/gc is outside these prefixes and is read all the same.
    for prefix in [
        "t",
        "t/",
        "t/ab",
        &format!("t/{hash}"),
        &format!("t/{hash}/"),
    ] {
        let args = InventoryArgs {
            prefix: prefix.to_string(),
            ..with_flag(true)
        };
        let (result, text) = inventory(&store, args).await;
        result.expect(prefix);
        let report = parsed(&text);
        assert_eq!(report["total"]["objects"], whole, "{prefix}");
        assert_eq!(
            report["deletion_state"]["protection_horizon_ns"],
            HORIZON_NS
        );
        assert_eq!(state(&report, "delayed").objects, 17, "{prefix}");
    }
}

/// Rows that do not account for the listing fail the command after the report
/// is printed, whether or not a record is unread, and the message is about the
/// rows. With the rows right, the same unread record is what it reports.
#[tokio::test]
async fn rows_that_do_not_add_up_to_the_listing_are_refused() {
    let f = fixture().await;
    let key = record_key(&f, 3, "retire.tmb");
    let faulty: Arc<dyn ObjectStoreBackend> =
        Arc::new(FaultStore::new(f.store.clone(), refusing(&key)));
    let whole: Arc<dyn ObjectStoreBackend> = f.store.clone();
    for (store, unread) in [(whole, 0), (faulty, 5)] {
        type Tamper = fn(&mut DeletionState);
        let tampers: [(&str, Tamper); 5] = [
            ("a byte of delayed", |s| s.delayed_past_horizon.bytes -= 1),
            ("an object of current", |s| s.current.objects -= 1),
            ("a held object twice", |s| s.held.add(0)),
            ("a not known object", |s| s.not_known.counts.add(0)),
            ("a byte of the listing", |s| s.listed.bytes += 1),
        ];
        let take_one = || take(&store, "memory", "", NOW_NS, None, true);
        for (what, tamper) in tampers {
            let mut report = take_one().await.expect("report");
            assert_eq!(deletion(&report).not_known.counts.objects, unread);
            tamper(report.deletion_state.as_mut().expect("deletion state"));
            let mut out = Vec::new();
            let err = report.finish(true, &mut out).expect_err(what).to_string();
            assert!(
                err.starts_with("the current, held, delayed and not known rows hold"),
                "{what}: {err}"
            );
            let printed = parsed(&String::from_utf8(out).expect("utf-8"));
            assert_eq!(printed["report_version"], 2, "{what}");
        }

        let report = take_one().await.expect("report");
        deletion(&report).check_partition().expect("untouched");
        let result = report.finish(true, &mut Vec::new());
        match unread {
            0 => result.expect("untouched"),
            _ => {
                let err = result.expect_err("a record is unread").to_string();
                assert!(err.starts_with("the state of 5 objects"), "{err}");
                assert!(err.contains(&key), "{err}");
            }
        }
    }
}

/// The horizon of the fixture, and a pinned-query window of which the longest
/// term is shorter than the two hours between the two sweep passes.
fn sweep_config() -> CompactorConfig {
    let config = CompactorConfig {
        protection_horizon_ns: HORIZON_NS,
        ..CompactorConfig::default()
    };
    assert!(config.max_query_duration_ns < 2 * NS_PER_HOUR);
    config
}

/// The retention sweep over every bucket of the fixture and the
/// superseded-input sweep over its shard, both as they delete in production.
async fn sweep(store: &MemoryStore, now_ns: i64) -> BTreeMap<u32, RetentionOutcome> {
    let clock = FixedClock::new(now_ns);
    let config = sweep_config();
    let holds = LegalHoldCheck::refresh(store, &TENANT)
        .await
        .expect("holds");
    let mut outcomes = BTreeMap::new();
    for sig in [Signal::Metrics, Signal::Logs] {
        for hour in HOUR..HOUR + 20 {
            let bucket = Bucket::new(TENANT, sig, SHARD, hour);
            let outcome = retention_sweep_bucket_with_reach(
                &mut SnapshotReachability::new(),
                store,
                &clock,
                &config,
                // No bucket expires in this pass: only the tombstones there are
                // decide what goes.
                Some(i64::MAX),
                &holds,
                &bucket,
            )
            .await
            .expect("retention sweep");
            if outcome != RetentionOutcome::NotExpired {
                assert_eq!(outcomes.insert(hour, outcome), None, "one signal an hour");
            }
        }
        sweep_superseded(store, &clock, &config, &holds, &TENANT, sig, SHARD)
            .await
            .expect("superseded sweep");
    }
    outcomes
}

async fn keys_of(store: &MemoryStore) -> BTreeMap<String, u64> {
    let listed = ravel_object_store::list_all(store, "").await.expect("list");
    listed.into_iter().map(|m| (m.key, m.size)).collect()
}

/// The keys the sweeps delete are the keys the inventory has past the horizon,
/// and the keys they leave are the ones it has in every other row. The bucket
/// of hour 12 has every class of key that a tombstoned bucket holds.
///
/// A mutant of the inventory that leaves out a key class, compares the horizon
/// another way or splits a held bucket fails here, and so does a change of the
/// sweep that the inventory does not follow, as far as the fixture has the
/// class.
#[tokio::test]
async fn the_sweeps_delete_exactly_what_the_inventory_has_past_the_horizon() {
    // Inside the horizon for the whole test: the sweeps need two passes.
    let mut f = fixture_with(NOW_NS).await;
    let past = Lands::Past;
    let held = Lands::HeldAndNamed;
    // Held whole: one by a legal hold on its data object, one by a data object
    // in a format this build does not read.
    f.tombstoned(Signal::Metrics, HOUR + 10, PAST, [10, 20, 0], held)
        .await;
    let key = f.data_key(HOUR + 10);
    f.hold(3, &key).await;
    f.tombstoned(Signal::Metrics, HOUR + 11, PAST, [10, 20, 0], held)
        .await;
    let key = f.data_key(HOUR + 11);
    f.put(&key, future_segment(), held).await;
    // Every record kind and a count index in one bucket.
    let hour = HOUR + 12;
    let before: Vec<String> = f.lands.keys().cloned().collect();
    f.tombstoned(Signal::Logs, hour, PAST, [10, 20, 30], past)
        .await;
    let compacted = f.compaction_in(Signal::Logs, hour, 1, PAST, 40).await;
    let mut rewrite = rewrite_record(hour, PAST, Some(&compacted));
    rewrite.signal = signal::to_proto(Signal::Logs) as i32;
    f.rewrite(&rewrite, 50).await;
    let every_class: Vec<String> = f
        .lands
        .keys()
        .filter(|key| !before.contains(key))
        .cloned()
        .collect();
    for key in &every_class {
        f.lands.insert(key.clone(), past);
    }
    for part in ["/l0/", "/l1/", "/cidx/", "/l1.", "/rw.", "/retire.tmb"] {
        assert!(every_class.iter().any(|key| key.contains(part)), "{part}");
    }
    // A young tombstone over an input whose compaction is past the horizon.
    let hour = HOUR + 13;
    f.tombstoned(Signal::Metrics, hour, NOW_NS, [10, 20, 0], Lands::Inside)
        .await;
    f.compaction(hour, 1, PAST, 40).await;
    for (key, lands) in &mut f.lands {
        if key.contains(&writer(hour).to_string()) {
            *lands = past;
        } else if key.contains(&keys::ingest_hour_string(hour)) {
            *lands = Lands::Inside;
        }
    }
    // Neither has a record that names it: an erasure request, and an audit
    // object that the query-audit age sweep would hold for its version.
    let request = keys::erasure_request_key(&TENANT, Signal::Metrics, Uuid::from_u128(9))
        .expect("request key");
    f.put(&request, vec![0u8; 3], Lands::Current).await;
    f.commit(Signal::Audit, HOUR + 14, 1, 10, Lands::Current)
        .await;
    let audit = f
        .lands
        .keys()
        .find(|key| key.contains("/u/l0/0007/"))
        .expect("the audit object")
        .clone();
    f.put(&audit, future_segment(), Lands::Current).await;
    let f = f.finish().await;

    // The first pass deletes nothing: it dates the markers of what it may not
    // delete for the pinned-query window. So the horizon ends where the
    // inventory says, for the objects whose horizon ends exactly now.
    let seeded = keys_of(&f.store).await;
    let outcomes = sweep(&f.store, NOW_NS).await;
    let blocked = RetentionOutcome::BlockedBySnapshot(SnapshotBlock::PinnedWindow);
    let waiting: Vec<u32> = outcomes
        .iter()
        .filter(|(_, outcome)| **outcome == blocked)
        .map(|(hour, _)| hour - HOUR)
        .collect();
    assert_eq!(waiting, [3, 10, 11, 12]);
    assert_eq!(outcomes[&(HOUR + 2)], RetentionOutcome::Tombstoned);
    assert_eq!(outcomes[&(HOUR + 13)], RetentionOutcome::Tombstoned);
    let marked = keys_of(&f.store).await;
    assert!(seeded.keys().all(|key| marked.contains_key(key)));
    let markers = marked.len() - seeded.len();
    assert!(markers >= waiting.len(), "{markers}");

    let now_ns = NOW_NS + 2 * NS_PER_HOUR;
    let current: Vec<Listed> = marked
        .iter()
        .map(|(key, bytes)| Listed {
            key: key.clone(),
            bytes: *bytes,
        })
        .collect();
    // The same rows at both passes: the horizon of the older records ends at
    // the instant of the first one.
    let mut rows = Vec::new();
    for at in [NOW_NS, now_ns] {
        rows = deletion::rows(f.store.clone(), current.clone(), at)
            .await
            .expect("rows");
        assert_eq!(rows.len(), marked.len());
        // The rows are the seeded ones, and a marker is current.
        for (key, row) in &rows {
            let lands = f.lands.get(key).copied().unwrap_or(Lands::Current);
            assert_eq!(*row, format!("{lands:?}"), "{key}");
        }
    }

    let outcomes = sweep(&f.store, now_ns).await;
    let left = keys_of(&f.store).await;
    for (hour, expected) in [
        (3, RetentionOutcome::Swept),
        (10, RetentionOutcome::SweptPartial),
        (11, RetentionOutcome::SweptPartial),
        (12, RetentionOutcome::Swept),
    ] {
        assert_eq!(outcomes[&(HOUR + hour)], expected, "{hour}");
    }
    let mut deleted = 0;
    for (key, row) in &rows {
        // The sweep retires a marker with the objects it was written for.
        if !seeded.contains_key(key) {
            continue;
        }
        assert_eq!(!left.contains_key(key), row == "Past", "{key} is {row}");
        deleted += usize::from(!left.contains_key(key));
    }
    // 9 of the plain fixture, every key of hour 12 and one input of hour 13.
    assert_eq!(deleted, 9 + every_class.len() + 2);
}
