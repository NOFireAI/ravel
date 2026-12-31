//! `maintain migrate --reencode-compaction-parts --count-index-build`
//! (ADR-5255 decision 8, issue #5396): on a store whose `sys/compat`
//! activates the count index, a re-encoded logs output publishes one; where
//! it does not, no builder runs and the report says why; and without the
//! switch the run writes what it wrote before the switch existed and reads no
//! `sys/compat`.

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[allow(clippy::expect_used, dead_code)]
#[path = "../src/fake_s3.rs"]
mod fake_s3;

use std::collections::{BTreeMap, BTreeSet};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use clap::Parser;
use prost::Message;
use ravel_catalog::compat::{
    COMPAT_FORMAT_VERSION, COMPAT_KEY, CompatClock, CompatKeys, DEFAULT_COMPAT_REFRESH_INTERVAL,
    FAMILY_COMPACTION_RECORD, FAMILY_DIDX, FAMILY_REWRITE_RECORD, FAMILY_RLOG, create_compat,
    update_compat,
};
use ravel_cli::maintain::{
    ClaimOptions, MigrateCompatRefused, MigrateSwitches, SignalArg, migrate_to,
};
use ravel_cli::reencode_index::{
    CompatReadRefused, CountIndexSwitch, CountIndexSwitchError, switch_keys,
};
use ravel_cli::store::{StoreArgs, StoreKind, StoreSelection, build_store};
use ravel_codec::didx::{CountIndexBinding, TailRead, parse_tail};
use ravel_commit::keys;
use ravel_commit::record::{self, NewCommitRecord};
use ravel_logseg::columns::ColumnSelection;
use ravel_logseg::tokenizer::for_each_token;
use ravel_logseg::{
    AttrValue, LogRecord, LogStreamId, ObjectIdentity, Predicate, RlogConfig, RlogReader,
    RlogWriter,
};
use ravel_maintain::{Bucket, CompactorConfig, FixedClock, MigrateBudget};
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault, Sequence,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError, list_all,
};
use ravel_proto::commit::v1::CompactionRecord;
use ravel_proto::sys::v1 as sysproto;
use ravel_types::{Signal, TenantHash, TenantHashScheme, TenantId};
use uuid::Uuid;

const NS_PER_HOUR: i64 = 3_600_000_000_000;
const MEMORY: StoreSelection = StoreSelection::explicit(StoreKind::Memory);
const TENANT: &str = "migrate-count-index";
const KEY: [u8; 32] = [0x5d; 32];
const SHARD: u32 = 0;
/// The bucket whose compaction record's parts are below the target.
const REENCODE_HOUR: u32 = 100;
/// The bucket whose L0 commit records are below the target. The walk reaches it
/// before [`REENCODE_HOUR`].
const L0_HOUR: u32 = 99;
const INPUTS: u32 = 2;
/// More rows than one RLOG block holds, so the index has per-block counts.
const ROWS_PER_INPUT: u32 = 9_000;
const RLOG_VERSION: u32 = ravel_logseg::footer::VERSION as u32;

/// The two activations an index needs, with the ones they depend on.
const ACTIVE: &[(&str, u32)] = &[
    (FAMILY_RLOG, RLOG_VERSION),
    (FAMILY_COMPACTION_RECORD, 3),
    (FAMILY_REWRITE_RECORD, 2),
    (FAMILY_DIDX, 1),
];
/// [`ACTIVE`] with `didx` never activated.
const DIDX_INACTIVE: &[(&str, u32)] = &[
    (FAMILY_RLOG, RLOG_VERSION),
    (FAMILY_COMPACTION_RECORD, 3),
    (FAMILY_REWRITE_RECORD, 2),
];

fn compat_keys() -> CompatKeys {
    CompatKeys::from_file_keys(&[KEY]).expect("one key")
}

fn compat_record(families: &[(&str, u32)]) -> sysproto::CompatRecord {
    sysproto::CompatRecord {
        format_version: COMPAT_FORMAT_VERSION,
        compat_epoch: 1,
        families: families
            .iter()
            .map(|(family, version)| sysproto::CompatFamily {
                family: (*family).to_string(),
                active_write_version: *version,
                activated_epoch: 1,
                ..Default::default()
            })
            .collect(),
        max_publish_lifetime_ns: NS_PER_HOUR,
        ..Default::default()
    }
}

/// Row `i` of input `input`: every body holds `get`, one in five `error`, and
/// one in 97 of input 1 alone `rare`.
fn row(input: u32, i: u32, hour: u32) -> LogRecord {
    let stream = u8::try_from(i % 4).expect("small");
    let mut id = [0u8; 16];
    id[0] = stream;
    let ts_ns = i64::from(hour) * NS_PER_HOUR + i64::from(i) * 1_000 + i64::from(input);
    let level = if i.is_multiple_of(5) { "error" } else { "ok" };
    let rare = if input == 1 && i.is_multiple_of(97) {
        " rare"
    } else {
        ""
    };
    LogRecord {
        stream_id: LogStreamId(id),
        stream_attrs: ravel_logseg::stream_attrs_bytes(
            &[(
                "service.name".into(),
                AttrValue::Str(format!("svc-{stream}")),
            )],
            "scope",
            "1",
            &[],
        ),
        ts_ns,
        observed_ts_ns: ts_ns,
        severity_num: 9,
        severity_text: "INFO".into(),
        body: format!("get /api {level}{rare}"),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: vec![("code".into(), AttrValue::I64(200))],
    }
}

/// [`INPUTS`] L0 logs objects and commit records in `hour`, the same bytes and
/// keys on every call, with the records stamped `version`.
async fn seed_l0(store: &dyn ObjectStoreBackend, tenant: TenantHash, hour: u32, version: u32) {
    for input in 0..INPUTS {
        let mut rows: Vec<LogRecord> = (0..ROWS_PER_INPUT).map(|i| row(input, i, hour)).collect();
        rows.sort_by_key(|r| (r.stream_id, r.ts_ns));
        let writer_id = Uuid::from_u128(u128::from(input) + 1);
        let writer_seq = u64::from(input) + 1;
        let mut writer = RlogWriter::new(
            RlogConfig::default(),
            ObjectIdentity {
                tenant_hash: tenant.0,
                shard: SHARD,
                writer_id: writer_id.into_bytes(),
                writer_epoch: 1,
                writer_seq,
            },
        );
        for r in &rows {
            writer.push(r.clone()).expect("push");
        }
        let bytes = Bytes::from(writer.finish().expect("finish"));
        let content_hash = *blake3::hash(&bytes).as_bytes();
        let data_key = keys::data_key(
            &tenant,
            Signal::Logs,
            SHARD,
            writer_id,
            1,
            writer_seq,
            &content_hash,
        )
        .expect("data key");
        store
            .put(&data_key, bytes.clone(), PutOptions::default())
            .await
            .expect("put object");
        let created = i64::from(hour) * NS_PER_HOUR + i64::from(input);
        let rec = record::build(NewCommitRecord {
            tenant_hash: tenant,
            signal: Signal::Logs,
            shard: SHARD,
            writer_id,
            writer_epoch: 1,
            writer_seq,
            object_size: bytes.len() as u64,
            content_hash,
            sample_count: rows.len() as u64,
            series_count: 4,
            min_event_ts_ns: rows.iter().map(|r| r.ts_ns).min().expect("rows"),
            max_event_ts_ns: rows.iter().map(|r| r.ts_ns).max().expect("rows"),
            min_ingest_ts_ns: created,
            max_ingest_ts_ns: created,
            segment_format_version: version,
            created_unix_ns: created,
            ingest_hour_bucket: hour,
        })
        .expect("commit record");
        store
            .put(
                &keys::commit_key_for_record(&rec).expect("commit key"),
                record::encode(&rec),
                PutOptions::default(),
            )
            .await
            .expect("put commit record");
    }
}

/// Provisions `tenant`, compacts one bucket of it and stamps the record's
/// parts one RLOG version below the current one, which is the bucket the
/// force 2 re-encode exists for. `families` is the store's `sys/compat`, none
/// when `None`. Returns the stamped record's key.
async fn seed_reencode(
    store: &dyn ObjectStoreBackend,
    tenant: TenantHash,
    families: Option<&[(&str, u32)]>,
) -> String {
    ravel_catalog::validate_or_adopt(
        store,
        &tenant,
        Signal::Logs,
        1,
        0,
        ravel_catalog::AbsentPolicy::CreateFromConfig,
    )
    .await
    .expect("provision");
    let key = seed_reencode_bucket(store, tenant, REENCODE_HOUR).await;
    if let Some(families) = families {
        create_compat(store, &compat_keys(), compat_record(families))
            .await
            .expect("create sys/compat");
    }
    key
}

/// The bucket of [`seed_reencode`], in `hour` of a provisioned tenant.
async fn seed_reencode_bucket(
    store: &dyn ObjectStoreBackend,
    tenant: TenantHash,
    hour: u32,
) -> String {
    seed_l0(store, tenant, hour, RLOG_VERSION).await;
    let outcome = ravel_maintain::compact_bucket(
        store,
        &FixedClock::new(i64::from(hour + 10) * NS_PER_HOUR),
        &CompactorConfig::default(),
        &Bucket::new(tenant, Signal::Logs, SHARD, hour),
    )
    .await
    .expect("compact");
    assert!(
        matches!(outcome, ravel_maintain::CompactionOutcome::Compacted { .. }),
        "{outcome:?}"
    );
    let [(key, mut rec)] = records(store, tenant, hour)
        .await
        .try_into()
        .expect("one record");
    for part in &mut rec.parts {
        part.segment_format_version -= 1;
    }
    store
        .put(&key, record::encode_compaction(&rec), PutOptions::default())
        .await
        .expect("stamp the record");
    key
}

/// [`seed_reencode`] on a memory store whose clock then reads the wall clock,
/// which is what the CLI's claims are judged against.
async fn seeded(families: Option<&[(&str, u32)]>) -> (MemoryStore, String) {
    let store = MemoryStore::new();
    set_wall_clock(&store);
    let stamped = seed_reencode(&store, tenant(), families).await;
    (store, stamped)
}

fn set_wall_clock(store: &MemoryStore) {
    let wall_ms = ravel_cli::now_ns().expect("wall clock") / 1_000_000;
    store.set_clock_ms(u64::try_from(wall_ms).expect("positive"));
}

/// A bucket at [`L0_HOUR`] whose commit records are below the target, stamped
/// by the store inside their hour so the late-commit fence plans them.
async fn seed_below_target_l0(store: &MemoryStore) {
    store.set_clock_ms(u64::from(L0_HOUR) * 3_600_000);
    seed_l0(store, tenant(), L0_HOUR, RLOG_VERSION - 1).await;
    set_wall_clock(store);
}

fn tenant() -> TenantHash {
    TenantId::new(TENANT).hash()
}

async fn records(
    store: &dyn ObjectStoreBackend,
    tenant: TenantHash,
    hour: u32,
) -> Vec<(String, CompactionRecord)> {
    let listing =
        ravel_maintain::read::list_bucket(store, &Bucket::new(tenant, Signal::Logs, SHARD, hour))
            .await
            .expect("list bucket");
    let mut out = Vec::new();
    for key in listing.compaction_record_keys {
        let got = store.get(&key, GetRange::Full).await.expect("record");
        out.push((key, record::decode_compaction(&got.data).expect("decode")));
    }
    out
}

/// The record that superseded `stamped`.
async fn successor(
    store: &dyn ObjectStoreBackend,
    tenant: TenantHash,
    stamped: &str,
) -> (String, CompactionRecord) {
    let [successor] = records(store, tenant, REENCODE_HOUR)
        .await
        .into_iter()
        .filter(|(key, _)| key != stamped)
        .collect::<Vec<_>>()
        .try_into()
        .expect("one superseding record");
    assert_eq!(successor.1.superseded_record_key, stamped);
    successor
}

async fn cidx_keys(store: &dyn ObjectStoreBackend) -> Vec<String> {
    list_all(store, "")
        .await
        .expect("list")
        .into_iter()
        .map(|m| m.key)
        .filter(|k| k.contains("/cidx/"))
        .collect()
}

async fn part_bytes(store: &dyn ObjectStoreBackend, rec: &CompactionRecord) -> Vec<Bytes> {
    let mut out = Vec::new();
    for part in &rec.parts {
        let key = keys::reconstruct_l1_part_key(rec, part).expect("part key");
        out.push(store.get(&key, GetRange::Full).await.expect("part").data);
    }
    out
}

fn switches(count_index_build: bool) -> MigrateSwitches {
    MigrateSwitches {
        reencode_compaction_parts: true,
        count_index_build: count_index_build.then(|| CountIndexSwitch::new(compat_keys())),
        ..MigrateSwitches::default()
    }
}

async fn run(
    store: Arc<dyn ObjectStoreBackend>,
    switches: MigrateSwitches,
) -> (anyhow::Result<()>, String) {
    let mut out = Vec::new();
    let result = migrate_to(
        &mut out,
        store,
        MEMORY,
        TENANT,
        SignalArg::Logs,
        1,
        None,
        None,
        0,
        switches,
        &ClaimOptions::fresh(),
    )
    .await;
    (result, String::from_utf8(out).expect("utf-8"))
}

fn lines<'a>(report: &'a str, prefix: &str) -> Vec<&'a str> {
    report.lines().filter(|l| l.starts_with(prefix)).collect()
}

/// Every token of every body in `parts` with the rows holding it, per block in
/// part order: a census with no cap on the terms it holds.
fn census(parts: &[Bytes]) -> BTreeMap<Vec<u8>, BTreeMap<u64, u64>> {
    let mut terms: BTreeMap<Vec<u8>, BTreeMap<u64, u64>> = BTreeMap::new();
    let mut ordinal = 0;
    for part in parts {
        let reader = RlogReader::new(part, &RlogConfig::default()).expect("open part");
        let mut blocks = reader
            .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
            .expect("scan");
        while let Some(rows) = blocks.next_block(&part[..]).expect("block") {
            for r in rows {
                let mut distinct = BTreeSet::new();
                for_each_token(&r.body, |t| {
                    distinct.insert(t.to_vec());
                });
                for t in distinct {
                    *terms.entry(t).or_default().entry(ordinal).or_default() += 1;
                }
            }
            ordinal += 1;
        }
    }
    assert!(ordinal > 1, "the parts hold {ordinal} block(s)");
    terms
}

/// The index `rec` names, read back whole: each term's rows per block.
async fn index_counts(
    store: &dyn ObjectStoreBackend,
    rec: &CompactionRecord,
) -> (String, BTreeMap<Vec<u8>, BTreeMap<u64, u64>>) {
    let named = rec.count_index.as_ref().expect("field 12");
    let key = ravel_maintain::record_count_index_key(
        &rec.tenant_hash,
        rec.signal,
        rec.shard,
        rec.ingest_hour_bucket,
        &rec.input_set_hash,
        named,
    )
    .expect("key");
    let bytes = store.get(&key, GetRange::Full).await.expect("index").data;
    assert_eq!(named.size, bytes.len() as u64);
    assert_eq!(named.blake3, blake3::hash(&bytes).as_bytes().to_vec());
    let binding = CountIndexBinding {
        tenant_hash: rec.tenant_hash.as_slice().try_into().expect("tenant"),
        signal: u32::try_from(rec.signal).expect("signal"),
        shard: rec.shard,
        ingest_hour: rec.ingest_hour_bucket,
        input_set_hash: rec.input_set_hash.as_slice().try_into().expect("hash"),
    };
    let TailRead::Parsed(tail) = parse_tail(&bytes, bytes.len() as u64, &binding).expect("tail")
    else {
        panic!("the whole object is given");
    };
    let mut terms = BTreeMap::new();
    for entry in tail.verify_whole(&bytes).expect("verifies") {
        let range = tail.payload_range(&entry);
        let counts = tail
            .decode_payload(&bytes[range.start as usize..range.end as usize], &entry)
            .expect("payload");
        let blocks: BTreeMap<u64, u64> = counts
            .iter()
            .map(|pair| pair.expect("pair"))
            .filter(|(_, rows)| *rows > 0)
            .collect();
        assert_eq!(entry.rows_total, blocks.values().sum::<u64>());
        terms.insert(entry.term, blocks);
    }
    (key, terms)
}

/// The messages of the events on this thread that start with `count index`:
/// the publish step logs one for every output a builder ran over.
#[derive(Clone, Default)]
struct IndexEvents(Arc<Mutex<Vec<String>>>);

impl IndexEvents {
    fn capture(&self) -> tracing::subscriber::DefaultGuard {
        use tracing_subscriber::layer::SubscriberExt as _;
        // With one live dispatcher, tracing caches a callsite's interest from
        // the first thread to reach it, so a sibling test with no subscriber
        // could disable these events. A second one makes it per dispatcher.
        static KEEP_TWO: OnceLock<tracing::Dispatch> = OnceLock::new();
        KEEP_TWO
            .get_or_init(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));
        tracing::subscriber::set_default(tracing_subscriber::registry().with(self.clone()))
    }

    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.0.lock().expect("events"))
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for IndexEvents {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        struct Message(String);
        impl tracing::field::Visit for Message {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                }
            }
        }
        let mut message = Message(String::new());
        event.record(&mut message);
        if message.0.starts_with("count index") {
            self.0.lock().expect("events").push(message.0);
        }
    }
}

/// The `compat_epoch` of the tenant's logs provisioning record, which only a
/// run under a compat policy raises.
async fn fence_epoch(store: &dyn ObjectStoreBackend) -> u64 {
    let got = store
        .get(
            &ravel_catalog::provisioning_key(&tenant(), Signal::Logs),
            GetRange::Full,
        )
        .await
        .expect("provisioning record");
    sysproto::ProvisioningRecord::decode(got.data.as_ref())
        .expect("decode")
        .compat_epoch
}

/// With `didx` at 1 and `compaction-record` at 3 the re-encoded output
/// publishes its index: the superseding record is version 3 and names a
/// `.cidx` whose terms and per-block rows are exactly a census of the
/// re-encoded parts, and the report names the same key. In the same run a
/// bucket migrated from L0 keeps its version 1 record with no index.
///
/// Shown failing when `ReencodeIndex::reencode_config` sets
/// `count_index_build` and installs no policy (the output line says
/// `reason=no_policy`), and when the walk's L0 migrations take the re-encode
/// config too (the L0 bucket's record is version 3).
#[tokio::test]
async fn an_active_store_publishes_the_reencoded_outputs_index() {
    let (mem, stamped) = seeded(Some(ACTIVE)).await;
    seed_below_target_l0(&mem).await;
    let mem = Arc::new(mem);
    let events = IndexEvents::default();
    let guard = events.capture();

    let (result, report) = run(mem.clone(), MigrateSwitches { ..switches(true) }).await;
    drop(guard);

    let (_, rec) = successor(mem.as_ref(), tenant(), &stamped).await;
    let output_lines = lines(&report, "reencoded_logs_output");
    assert_eq!(output_lines.len(), 2, "{report}");
    assert_eq!(output_lines[0], "reencoded_logs_outputs: 1");
    assert!(
        output_lines[1]
            .starts_with("reencoded_logs_output: shard=0 hour=100 count_index=published key=\"t/"),
        "{report}"
    );
    assert_eq!(lines(&report, "count_index_build: on").len(), 1, "{report}");
    assert_eq!(rec.format_version, 3);
    assert!(
        rec.parts
            .iter()
            .all(|p| p.segment_format_version == RLOG_VERSION)
    );
    let (key, indexed) = index_counts(mem.as_ref(), &rec).await;
    assert_eq!(cidx_keys(mem.as_ref()).await, std::slice::from_ref(&key));
    assert_eq!(
        output_lines[1],
        format!(
            "reencoded_logs_output: shard=0 hour=100 count_index=published key={key:?} bytes={}",
            rec.count_index.as_ref().expect("field 12").size
        )
    );
    let scanned = census(&part_bytes(mem.as_ref(), &rec).await);
    assert_eq!(indexed, scanned);
    let rows = |term: &str| scanned[term.as_bytes()].values().sum::<u64>();
    assert_eq!(rows("get"), u64::from(INPUTS * ROWS_PER_INPUT));
    assert_eq!(rows("rare"), u64::from(ROWS_PER_INPUT.div_ceil(97)));
    assert_eq!(
        events.take(),
        ["count index published; the compaction record names it"]
    );
    assert_eq!(fence_epoch(mem.as_ref()).await, 1, "ran under the policy");

    let [(_, l0)] = records(mem.as_ref(), tenant(), L0_HOUR)
        .await
        .try_into()
        .expect("the L0 bucket is migrated into one record");
    assert_eq!((l0.format_version, l0.count_index), (1, None));

    // The superseded record's part holds the floor down until a sweep.
    result.expect_err("stragglers until sweep");
}

/// With `didx` never activated no builder runs: the publish step logs nothing
/// about an index, no fence is raised, the superseding record is version 2,
/// one line names the reason and so does the output's.
///
/// Shown failing when `ReencodeIndex::resolve` skips the gate and installs the
/// policy with the build on: the publish step then logs that a built index
/// was not published.
#[tokio::test]
async fn an_inactive_didx_runs_no_builder_and_says_why() {
    let (mem, stamped) = seeded(Some(DIDX_INACTIVE)).await;
    let mem = Arc::new(mem);
    let events = IndexEvents::default();
    let guard = events.capture();
    let (_, report) = run(mem.clone(), switches(true)).await;
    drop(guard);

    assert_eq!(events.take(), Vec::<String>::new(), "a builder ran");
    assert_eq!(
        lines(&report, "count index build off"),
        ["count index build off: didx is not active in sys/compat"],
        "{report}"
    );
    assert_eq!(
        lines(&report, "reencoded_logs_output"),
        [
            "reencoded_logs_outputs: 1",
            "reencoded_logs_output: shard=0 hour=100 count_index=not_published \
             reason=didx_inactive",
        ],
        "{report}"
    );
    let (_, rec) = successor(mem.as_ref(), tenant(), &stamped).await;
    assert_eq!((rec.format_version, &rec.count_index), (2, &None));
    assert_eq!(cidx_keys(mem.as_ref()).await, Vec::<String>::new());
    assert_eq!(fence_epoch(mem.as_ref()).await, 0, "no policy installed");
}

/// `mem` behind a store that refuses every GET of `sys/compat`, counting them.
fn refusing_compat(mem: MemoryStore) -> Arc<FaultStore<MemoryStore>> {
    Arc::new(FaultStore::new(
        mem,
        FaultPlan::empty().with_rule(
            Rule::new(Op::Get, ScriptedFault::Permanent("no sys/compat".into()))
                .with_key_contains(COMPAT_KEY)
                .with_occurrence(Occurrence::Always),
        ),
    ))
}

fn compat_reads(store: &FaultStore<MemoryStore>) -> u64 {
    store.fault_count(Op::Get, FaultKind::Permanent)
}

/// What a re-encode left: its record with the wall-clock stamp cleared, that
/// record's key, and its parts' bytes.
type Written = (String, CompactionRecord, Vec<Bytes>);

async fn written(store: &dyn ObjectStoreBackend, stamped: &str) -> Written {
    let (key, mut rec) = successor(store, tenant(), stamped).await;
    let parts = part_bytes(store, &rec).await;
    rec.created_unix_ns = 0;
    (key, rec, parts)
}

/// Without the switch, on a store that activates the index: `sys/compat` is
/// not read, the report has no count-index line, and the superseding record
/// and its parts are byte for byte those of `migrate_family` under the config
/// `migrate` built before the switch existed. A run whose switch the gate
/// turned off writes the same.
///
/// Shown failing when `migrate_to` resolves the switch whether or not it was
/// given: the count of `sys/compat` reads is then 1.
#[tokio::test]
async fn without_the_switch_nothing_changes_and_sys_compat_is_not_read() {
    let (mem, stamped) = seeded(Some(ACTIVE)).await;
    let store = refusing_compat(mem);
    let (_, report) = run(store.clone(), switches(false)).await;
    assert_eq!(compat_reads(&store), 0, "sys/compat was read");
    assert!(!report.contains("count_index"), "{report}");
    assert!(!report.contains("count index"), "{report}");
    assert!(!report.contains("reencoded_logs"), "{report}");
    assert_eq!(fence_epoch(store.inner()).await, 0);
    let off = written(store.inner(), &stamped).await;

    let (before, before_stamped) = seeded(Some(ACTIVE)).await;
    ravel_maintain::migrate_family(
        &before,
        &FixedClock::new(ravel_cli::now_ns().expect("wall clock")),
        &CompactorConfig {
            reencode_writer_enabled: true,
            ..CompactorConfig::default()
        },
        tenant(),
        Signal::Logs,
        "rlog",
        RLOG_VERSION,
        1,
        MigrateBudget { max_records: 0 },
        "before the switch",
    )
    .await
    .expect("migrate");
    assert_eq!(off, written(&before, &before_stamped).await);
    assert_eq!(off.1.format_version, 2);

    let (gated, gated_stamped) = seeded(Some(DIDX_INACTIVE)).await;
    let gated = Arc::new(gated);
    let (_, report) = run(gated.clone(), switches(true)).await;
    assert_eq!(lines(&report, "count index build off").len(), 1, "{report}");
    assert_eq!(off, written(gated.as_ref(), &gated_stamped).await);
}

/// A store that refuses the index PUT for good gets the re-encode without its
/// index, and the output's line says so.
#[tokio::test]
async fn a_refused_index_put_is_reported_and_the_reencode_goes_on() {
    let (mem, stamped) = seeded(Some(ACTIVE)).await;
    let store = Arc::new(FaultStore::new(
        mem,
        FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::Permanent("AccessDenied".into()))
                .with_key_contains("/cidx/")
                .with_occurrence(Occurrence::Always),
        ),
    ));
    let (_, report) = run(store.clone(), switches(true)).await;
    assert!(store.fault_count(Op::Put, FaultKind::Permanent) > 0);
    assert_eq!(
        lines(&report, "reencoded_logs_output:"),
        [
            "reencoded_logs_output: shard=0 hour=100 count_index=not_published \
             reason=put_failed"
        ],
        "{report}"
    );
    let (_, rec) = successor(store.inner(), tenant(), &stamped).await;
    assert_eq!((rec.format_version, &rec.count_index), (2, &None));
}

/// A dry run says whether the re-encodes would build, and writes nothing. A
/// metrics run ignores the switch: it reads no `sys/compat` and reports no
/// index.
#[tokio::test]
async fn a_dry_run_names_the_build_and_a_metrics_run_ignores_the_switch() {
    let (mem, _) = seeded(Some(ACTIVE)).await;
    let mem = Arc::new(mem);
    let dry = MigrateSwitches {
        dry_run: true,
        ..switches(true)
    };
    let (result, report) = run(mem.clone(), dry.clone()).await;
    result.expect("a dry run exits zero");
    assert_eq!(lines(&report, "count_index_build: on").len(), 1, "{report}");
    assert_eq!(
        records(mem.as_ref(), tenant(), REENCODE_HOUR).await.len(),
        1
    );
    assert_eq!(cidx_keys(mem.as_ref()).await, Vec::<String>::new());
    assert_eq!(fence_epoch(mem.as_ref()).await, 0);

    let (mem, _) = seeded(Some(ACTIVE)).await;
    ravel_catalog::validate_or_adopt(
        &mem,
        &tenant(),
        Signal::Metrics,
        1,
        0,
        ravel_catalog::AbsentPolicy::CreateFromConfig,
    )
    .await
    .expect("provision metrics");
    let store = refusing_compat(mem);
    let mut out = Vec::new();
    migrate_to(
        &mut out,
        store.clone(),
        MEMORY,
        TENANT,
        SignalArg::Metrics,
        1,
        None,
        None,
        0,
        switches(true),
        &ClaimOptions::fresh(),
    )
    .await
    .expect("nothing to migrate");
    let report = String::from_utf8(out).expect("utf-8");
    assert_eq!(compat_reads(&store), 0, "sys/compat was read");
    assert!(!report.contains("count_index_build"), "{report}");
    assert!(!report.contains("reencoded_logs"), "{report}");
}

/// A `sys/compat` that cannot be read refuses the run before its walk: the
/// bucket keeps the one record it had, for a dry run too, and the error names
/// the store's. One that fails transiently and then answers does not.
///
/// Shown failing when `ReencodeIndex::resolve` turns the build off on a failed
/// read, as it did: the bucket is then re-encoded without an index.
#[tokio::test]
async fn an_unreadable_sys_compat_refuses_the_run_before_the_walk() {
    let (mem, _) = seeded(Some(ACTIVE)).await;
    let store = refusing_compat(mem);
    for (reads, dry_run) in [(1, false), (2, true)] {
        let switches = MigrateSwitches {
            dry_run,
            ..switches(true)
        };
        let (result, report) = run(store.clone(), switches).await;
        let refused = result
            .expect_err("refused")
            .downcast::<CompatReadRefused>()
            .expect("typed");
        assert_eq!(refused.attempts, 1, "a permanent error is not retried");
        assert!(refused.to_string().contains("no sys/compat"), "{refused}");
        assert_eq!(compat_reads(&store), reads);
        assert!(!report.contains("count index build off"), "{report}");
        assert_eq!(
            records(store.inner(), tenant(), REENCODE_HOUR).await.len(),
            1,
            "nothing was re-encoded"
        );
    }

    let (mem, stamped) = seeded(Some(ACTIVE)).await;
    let store = Arc::new(FaultStore::new(
        mem,
        FaultPlan::empty().with_rule(
            Rule::new(Op::Get, ScriptedFault::Transient("blip".into()))
                .with_key_contains(COMPAT_KEY)
                .with_occurrence(Occurrence::Nth(1)),
        ),
    ));
    let (_, report) = run(store.clone(), switches(true)).await;
    assert_eq!(store.fault_count(Op::Get, FaultKind::Transient), 1);
    assert_eq!(lines(&report, "count_index_build: on").len(), 1, "{report}");
    let (_, rec) = successor(store.inner(), tenant(), &stamped).await;
    assert!(rec.count_index.is_some());
}

/// An absent `sys/compat` turns the build off with a line that says so, and
/// the re-encode goes on.
#[tokio::test]
async fn an_absent_sys_compat_turns_the_build_off() {
    let (mem, stamped) = seeded(None).await;
    let mem = Arc::new(mem);
    let (_, report) = run(mem.clone(), switches(true)).await;
    assert_eq!(
        lines(&report, "count index build off"),
        ["count index build off: no compat policy: sys/compat is absent"]
    );
    assert!(
        report.contains("count_index=not_published reason=compat_absent"),
        "{report}"
    );
    successor(mem.as_ref(), tenant(), &stamped).await;
}

/// Under the policy a target that is not the family's active version is
/// refused before the walk, with nothing written, by a dry run as well.
#[tokio::test]
async fn a_target_other_than_the_active_version_is_refused_before_the_walk() {
    let (mem, stamped) = seeded(Some(ACTIVE)).await;
    seed_below_target_l0(&mem).await;
    let mem = Arc::new(mem);
    for dry_run in [false, true] {
        let mut out = Vec::new();
        let err = migrate_to(
            &mut out,
            mem.clone(),
            MEMORY,
            TENANT,
            SignalArg::Logs,
            1,
            Some(RLOG_VERSION + 1),
            None,
            0,
            MigrateSwitches {
                dry_run,
                ..switches(true)
            },
            &ClaimOptions::fresh(),
        )
        .await
        .expect_err("refused")
        .downcast::<MigrateCompatRefused>()
        .expect("typed");
        assert_eq!(
            (err.stopped_at, err.reason),
            (None, "target_not_active"),
            "dry_run {dry_run}"
        );
        assert!(
            err.to_string()
                .contains("is not the family's active write version"),
            "{err}"
        );
        let report = String::from_utf8(out).expect("utf-8");
        assert!(!report.contains("l1_compaction_parts"), "{report}");
    }
    assert_eq!(
        records(mem.as_ref(), tenant(), REENCODE_HOUR).await.len(),
        1,
        "{stamped} is alone"
    );
    assert!(records(mem.as_ref(), tenant(), L0_HOUR).await.is_empty());
}

/// The compat clock of a run, moved by [`Midway`].
struct SetClock(AtomicI64);

impl CompatClock for SetClock {
    fn now_unix_ns(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

/// What happens to a run once its first re-encoded output is published.
#[derive(Debug, Clone, Copy)]
enum Midway {
    /// `sys/compat` changes, and the run's next refresh reads it.
    Record(fn(&mut sysproto::CompatRecord)),
    /// Every refresh fails for ten intervals.
    RefreshesFail,
}

/// A store that runs `midway` once, right after the first compaction record is
/// PUT.
struct MidwayStore {
    inner: FaultStore<MemoryStore>,
    clock: Arc<SetClock>,
    midway: Midway,
    fired: AtomicBool,
    /// The GETs of `sys/compat` that ended.
    compat_reads: AtomicU64,
}

impl MidwayStore {
    fn compat_reads(&self) -> u64 {
        self.compat_reads.load(Ordering::SeqCst)
    }

    /// One refresh interval on the run's clock and on tokio's, through the
    /// refresh that ends it.
    async fn refresh_interval(&self) {
        let step = DEFAULT_COMPAT_REFRESH_INTERVAL + Duration::from_secs(1);
        let reads = self.compat_reads();
        // The refresh task arms its timer when it is first polled, and nothing
        // a memory store answers lets it run.
        tokio::task::yield_now().await;
        self.clock.0.fetch_add(
            i64::try_from(step.as_nanos()).expect("fits"),
            Ordering::SeqCst,
        );
        tokio::time::pause();
        tokio::time::advance(step).await;
        tokio::time::resume();
        for _ in 0..1_000 {
            if self.compat_reads() > reads {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(self.compat_reads() > reads, "no refresh ran");
        // The read is counted before the view merges it; let it.
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for MidwayStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        let put = self.inner.put(key, data, opts).await;
        let record = key.contains("/l1.") && key.ends_with(".cmt");
        if record && !self.fired.swap(true, Ordering::SeqCst) {
            match self.midway {
                Midway::Record(change) => {
                    update_compat(self.inner.inner(), &compat_keys(), |record| {
                        change(record);
                        Ok(())
                    })
                    .await
                    .expect("update sys/compat");
                    self.refresh_interval().await;
                }
                Midway::RefreshesFail => {
                    for _ in 0..10 {
                        self.refresh_interval().await;
                    }
                }
            }
        }
        put
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        let got = self.inner.get(key, range).await;
        if key == COMPAT_KEY {
            self.compat_reads.fetch_add(1, Ordering::SeqCst);
        }
        got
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
        Capabilities {
            multipart: false,
            ..self.inner.capabilities()
        }
    }
}

/// A run that `sys/compat` refuses at its second bucket, after the first was
/// re-encoded and its index published, prints the first bucket's lines and the
/// refusal, leaves the second bucket and the stored cursor alone, and fails
/// with the typed refusal.
///
/// Shown failing when the walk returns the bare error, which prints no report,
/// and when `failed_walk`'s caller returns `Ok` after printing it.
#[tokio::test]
async fn a_compat_refusal_midway_prints_what_was_published() {
    let raise_epoch: fn(&mut sysproto::CompatRecord) = |record| {
        record.compat_epoch += 1;
        for entry in &mut record.families {
            if entry.family == FAMILY_COMPACTION_RECORD {
                entry.activated_epoch = record.compat_epoch;
            }
        }
    };
    let activate_newer: fn(&mut sysproto::CompatRecord) = |record| {
        for entry in &mut record.families {
            if entry.family == FAMILY_RLOG {
                entry.active_write_version =
                    u32::from(ravel_logseg::footer::SUPPORTED_VERSIONS.newest()) + 1;
            }
        }
    };
    let failing_refreshes = || {
        let first_read = Sequence::new(Op::Get)
            .with_key_contains(COMPAT_KEY)
            .then_passthrough();
        FaultPlan::empty().with_sequence((0..10).fold(first_read, |reads, _| {
            reads.then_fault(ScriptedFault::Transient("down".into()))
        }))
    };
    // The run raises the fence once for its first bucket.
    let second_fence_conflicts = || {
        FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::FailedConditionalWrite)
                .with_key_contains(ravel_catalog::provisioning_key(&tenant(), Signal::Logs))
                .with_occurrence(Occurrence::Nth(2)),
        )
    };
    for (reason, midway, plan) in [
        ("view_stale", Midway::RefreshesFail, failing_refreshes()),
        (
            "fence_failed",
            Midway::Record(raise_epoch),
            second_fence_conflicts(),
        ),
        (
            "publish_lifetime_above_compat",
            Midway::Record(|record| record.max_publish_lifetime_ns = 1),
            FaultPlan::empty(),
        ),
        (
            "active_version_not_writable",
            Midway::Record(activate_newer),
            FaultPlan::empty(),
        ),
    ] {
        let (mem, stamped) = seeded(Some(ACTIVE)).await;
        seed_reencode_bucket(&mem, tenant(), REENCODE_HOUR + 1).await;
        let planned = !matches!(
            reason,
            "publish_lifetime_above_compat" | "active_version_not_writable"
        );
        let clock = Arc::new(SetClock(AtomicI64::new(1_800_000_000_000_000_000)));
        let store = Arc::new(MidwayStore {
            inner: FaultStore::new(mem, plan),
            clock: clock.clone(),
            midway,
            fired: AtomicBool::new(false),
            compat_reads: AtomicU64::new(0),
        });
        let switches = MigrateSwitches {
            reencode_compaction_parts: true,
            count_index_build: Some(CountIndexSwitch::with_clock(compat_keys(), clock)),
            ..MigrateSwitches::default()
        };
        let (result, report) = run(store.clone(), switches).await;

        assert!(store.fired.load(Ordering::SeqCst), "{reason}");
        let faults = store.inner.fault_count(Op::Get, FaultKind::Transient)
            + store
                .inner
                .fault_count(Op::Put, FaultKind::FailedConditionalWrite);
        assert_eq!(faults > 0, planned, "{reason}: {faults}");
        let err = result
            .expect_err("refused")
            .downcast::<MigrateCompatRefused>()
            .expect("typed");
        assert_eq!(
            (err.stopped_at, err.reason),
            (Some((SHARD, REENCODE_HOUR + 1)), reason),
            "{err}"
        );
        assert!(err.to_string().contains(reason), "{err}");
        assert_eq!(lines(&report, "buckets_examined: 2").len(), 1, "{report}");
        assert_eq!(
            lines(&report, "reencoded_logs_outputs: 1").len(),
            1,
            "{report}"
        );
        let (_, rec) = successor(store.inner.inner(), tenant(), &stamped).await;
        let (key, _) = index_counts(store.inner.inner(), &rec).await;
        assert!(
            report.contains(&format!(
                "reencoded_logs_output: shard=0 hour=100 count_index=published key={key:?}"
            )),
            "{report}"
        );
        assert!(
            report.ends_with(&format!(
                "compat_refused: shard=0 hour=101 reason={reason}\n"
            )),
            "{report}"
        );
        assert!(!report.contains("cursor_advanced_to"), "{report}");
        assert_eq!(
            records(store.inner.inner(), tenant(), REENCODE_HOUR + 1)
                .await
                .len(),
            1,
            "{reason}: the second bucket is untouched"
        );
    }
}

/// The switch is refused without `--reencode-compaction-parts`, naming both
/// flags, and on an unkeyed store, naming the key flag; `migrate_to` refuses
/// the first itself. Off, it needs neither and reads no key file.
#[tokio::test]
async fn the_switch_is_refused_without_its_flag_or_its_key() {
    let typed = |result: anyhow::Result<Option<CompatKeys>>| {
        result
            .expect_err("refused")
            .downcast::<CountIndexSwitchError>()
            .expect("typed")
    };
    let err = typed(switch_keys(true, false, None));
    assert_eq!(err, CountIndexSwitchError::WithoutReencode);
    let text = err.to_string();
    assert!(
        text.contains("--count-index-build") && text.contains("--reencode-compaction-parts"),
        "{text}"
    );
    let err = typed(switch_keys(true, true, None));
    assert_eq!(err, CountIndexSwitchError::Unkeyed);
    let text = err.to_string();
    assert!(
        text.contains("--tenant-hash-key-file") && text.contains("unkeyed store"),
        "{text}"
    );
    let missing = std::path::Path::new("/nonexistent/key");
    assert!(
        switch_keys(false, false, Some(missing))
            .expect("off")
            .is_none()
    );

    let mem = Arc::new(MemoryStore::new());
    let (result, out) = run(
        mem.clone(),
        MigrateSwitches {
            reencode_compaction_parts: false,
            ..switches(true)
        },
    )
    .await;
    assert_eq!(
        result
            .expect_err("refused")
            .downcast::<CountIndexSwitchError>()
            .expect("typed"),
        CountIndexSwitchError::WithoutReencode
    );
    assert_eq!(out, "");
}

/// The reason ravel-cli prints for a `sys/compat` that turns the build off is
/// the line ravel-server logs for it.
#[tokio::test]
async fn the_gate_and_its_wording_are_ravel_servers() {
    use ravel_server::config::Cli;
    use ravel_server::startup_retry::StartupRetry;

    for families in [
        None,
        Some(&[][..]),
        Some(&[(FAMILY_COMPACTION_RECORD, 3)][..]),
        Some(&[(FAMILY_DIDX, 1)][..]),
        Some(&[(FAMILY_DIDX, 1), (FAMILY_COMPACTION_RECORD, 2)][..]),
        Some(&[(FAMILY_DIDX, 2), (FAMILY_COMPACTION_RECORD, 3)][..]),
        Some(&[(FAMILY_DIDX, 1), (FAMILY_COMPACTION_RECORD, 4)][..]),
        Some(&[(FAMILY_DIDX, 1), (FAMILY_COMPACTION_RECORD, 3)][..]),
    ] {
        let store = MemoryStore::new();
        let record = match families {
            Some(families) => Some(
                create_compat(&store, &compat_keys(), compat_record(families))
                    .await
                    .expect("create")
                    .0,
            ),
            None => None,
        };
        let ours: Vec<String> = ravel_maintain::count_index_publishable(record.as_ref())
            .err()
            .map(|off| format!("count index build off: {off}"))
            .into_iter()
            .collect();

        let events = IndexEvents::default();
        let guard = events.capture();
        let mut cli = Cli::try_parse_from(["ravel-server"]).expect("parse");
        ravel_server::count_index_build::gate(
            &mut cli,
            &store,
            Some(&KEY),
            &StartupRetry::disabled(),
        )
        .await;
        drop(guard);
        assert_eq!(ours, events.take(), "{families:?}");
        assert_eq!(
            ours.is_empty(),
            cli.maintenance.count_index_build,
            "{families:?}"
        );
    }
}

fn store_flags(endpoint: &str) -> Vec<String> {
    [
        "--store",
        "s3",
        "--s3-bucket",
        "ravel-test",
        "--s3-endpoint",
        endpoint,
        "--s3-access-key",
        "test",
        "--s3-secret-key",
        "test",
    ]
    .map(str::to_string)
    .to_vec()
}

async fn binary(args: Vec<String>) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_ravel-cli"));
    cmd.args(args)
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env_remove("RUST_LOG");
    tokio::task::spawn_blocking(move || cmd.output())
        .await
        .expect("join")
        .expect("run ravel-cli")
}

/// A keyed bucket behind the fake S3 endpoint, seeded as [`seed_reencode`]
/// does under [`ACTIVE`].
struct Keyed {
    endpoint: String,
    fake: Arc<fake_s3::FakeS3>,
    store: Arc<dyn ObjectStoreBackend>,
    tenant: TenantHash,
    stamped: String,
    key_file: String,
    _dir: tempfile::TempDir,
}

async fn keyed_bucket() -> Keyed {
    let (endpoint, fake) = fake_s3::spawn(fake_s3::Echo::Stored, &[]).await;
    let mut argv = vec!["ravel-cli".to_string()];
    argv.extend(store_flags(&endpoint));
    let store = build_store(&StoreArgs::try_parse_from(argv).expect("store flags"))
        .expect("plain store")
        .harness();
    ravel_server::tenancy::resolve_and_pin(
        store.as_ref(),
        ravel_types::ConfiguredScheme::Keyed(Box::new(KEY)),
        1,
    )
    .await
    .expect("pin the keyed scheme");
    let tenant = TenantHashScheme::v2_from_deployment_key(&KEY).hash(&TenantId::new(TENANT));
    let stamped = seed_reencode(store.as_ref(), tenant, Some(ACTIVE)).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let key_file = dir.path().join("deployment.key");
    std::fs::write(&key_file, hex::encode(KEY)).expect("write key");
    Keyed {
        endpoint,
        fake,
        store,
        tenant,
        stamped,
        key_file: key_file.display().to_string(),
        _dir: dir,
    }
}

/// `ravel-cli maintain migrate` of the logs tenant, with `tail` appended.
fn migrate_command(endpoint: &str, tenancy: &[&str], tail: &[&str]) -> Vec<String> {
    let mut args = store_flags(endpoint);
    args.extend(tenancy.iter().map(|s| (*s).to_string()));
    args.extend(
        [
            "maintain", "migrate", "--tenant", TENANT, "--signal", "logs", "--shards", "1",
        ]
        .map(str::to_string),
    );
    args.extend(tail.iter().map(|s| (*s).to_string()));
    args
}

/// The binary exits 5 on a compat refusal, the code of a `ravel-cli compat`
/// refusal, with the reason on stderr: before the walk for a target that is
/// not active, dry run or not, and at the bucket the walk reached for a
/// publish lifetime above the recorded one, after its report on stdout.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_binary_exits_5_on_a_compat_refusal() {
    let bucket = keyed_bucket().await;
    update_compat(bucket.store.as_ref(), &compat_keys(), |record| {
        record.max_publish_lifetime_ns = 1;
        Ok(())
    })
    .await
    .expect("update sys/compat");
    let target = (RLOG_VERSION + 1).to_string();
    let stopped = "compat_refused: shard=0 hour=100 reason=publish_lifetime_above_compat";
    for (tail, reason, stdout_line) in [
        (vec![], "publish_lifetime_above_compat", Some(stopped)),
        (
            vec!["--target-version", target.as_str()],
            "target_not_active",
            None,
        ),
        (
            vec!["--target-version", target.as_str(), "--dry-run"],
            "target_not_active",
            None,
        ),
    ] {
        let tail = [
            &["--reencode-compaction-parts", "--count-index-build"][..],
            &tail,
        ]
        .concat();
        let out = binary(migrate_command(
            &bucket.endpoint,
            &["--tenant-hash-key-file", bucket.key_file.as_str()],
            &tail,
        ))
        .await;
        let stdout = String::from_utf8(out.stdout).expect("utf-8");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(5), "{tail:?}\n{stdout}\n{stderr}");
        assert!(stderr.contains(reason), "{tail:?}: {stderr}");
        assert_eq!(
            lines(&stdout, "compat_refused:"),
            stdout_line.into_iter().collect::<Vec<_>>(),
            "{stdout}"
        );
    }
    assert_eq!(
        records(bucket.store.as_ref(), bucket.tenant, REENCODE_HOUR)
            .await
            .len(),
        1
    );
}

/// The binary, on a keyed bucket behind the fake S3 endpoint: the command an
/// operator types publishes the index, and the two refusals, the second on an
/// unkeyed bucket, reach it before it writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_binary_publishes_the_index_on_a_keyed_store() {
    let Keyed {
        endpoint,
        fake,
        store,
        tenant,
        stamped,
        key_file,
        _dir,
    } = keyed_bucket().await;
    let keyed = ["--tenant-hash-key-file", key_file.as_str()];
    let (unkeyed_endpoint, unkeyed_fake) = fake_s3::spawn(fake_s3::Echo::Stored, &[]).await;
    let puts = fake.puts().len();
    for (endpoint, tenancy, tail, names) in [
        (
            &endpoint,
            &keyed[..],
            &["--count-index-build"][..],
            "--count-index-build needs --reencode-compaction-parts",
        ),
        (
            &unkeyed_endpoint,
            &["--tenant-hash-unkeyed"][..],
            &["--reencode-compaction-parts", "--count-index-build"][..],
            "--count-index-build needs --tenant-hash-key-file",
        ),
    ] {
        let out = binary(migrate_command(endpoint, tenancy, tail)).await;
        let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
        assert!(!out.status.success(), "{tail:?}: {stderr}");
        assert!(stderr.contains(names), "{tail:?}: {stderr}");
    }
    assert_eq!(fake.puts().len(), puts, "a refused run writes nothing");
    assert_eq!(unkeyed_fake.puts(), []);

    let out = binary(migrate_command(
        &endpoint,
        &keyed,
        &["--reencode-compaction-parts", "--count-index-build"],
    ))
    .await;
    let stdout = String::from_utf8(out.stdout).expect("utf-8");
    let stderr = String::from_utf8_lossy(&out.stderr);
    let (_, rec) = successor(store.as_ref(), tenant, &stamped).await;
    let (key, _) = index_counts(store.as_ref(), &rec).await;
    assert_eq!(rec.format_version, 3);
    assert!(
        stdout.contains(&format!("count_index=published key={key:?}")),
        "stdout:\n{stdout}\nstderr:\n{stderr}"
    );
}
