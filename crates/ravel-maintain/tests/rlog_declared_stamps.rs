//! ADR-0873 wave 5b: compaction recomputes declared-column min/max/null-count
//! stamps over exactly the records that land in each output part (issue #1022).
//!
//! The L1 half of the wave-5 fold. Wave 5a stamps every L0 flush; here the
//! compactor learns WHICH columns are declared from its inputs' own stamps and
//! recomputes the extrema over the rows it writes into each part, never copying
//! an input's stamp. These tests pin, over known I64/BOOL extrema:
//!
//! 1. each output part's stamps are the min/max/null-count of the records in
//!    THAT part, across a multi-input bucket;
//! 2. at a mid-stream split, the record that opens the next part is folded into
//!    that next part, never the closing one (its extremum is constructed so a
//!    misattribution flips a pinned value);
//! 3. the stored L1 part object bytes are byte-identical whether or not the
//!    parts are stamped -- the stamp lives in the compaction record's metadata,
//!    never in the object (the #872 differential rests on that);
//! 4. after compaction the wave-4 catalog reader answers MIN/MAX/COUNT of a
//!    declared column from the resolved parts' stamps with zero GETs against any
//!    L1 data object;
//! 6. an erasure rewrite's parts stay unstamped even when the surviving records
//!    carry eligible declared columns (the wave-3 staleness rule).
//!
//! ADR-4628 (issue #4671) adds the exact I64 sum and zero count to the same
//! recompute: tests 1, 1b and 2 pin both per part, computed by hand from the
//! rows each part holds, over inputs stamped without them. A BOOL stamp carries
//! neither (ADR-4628, BOOL zero count amendment, issue #4729), which the same
//! tests pin, and `bool_zero_count_from_0_37_inputs_is_not_carried` pins over
//! inputs stamped as 0.37.0 wrote them, a BOOL zero count included.
//!
//! (Test 5, the conservation gate under stamping, is a unit test beside the
//! gate it exercises, in `publish.rs`.)

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;

use prost::Message;
use ravel_commit::declared_stats::{
    StatCarrier, declared_stat_drops_observed, read_compaction_part, stamp_commit_record,
};
use ravel_commit::keys;
use ravel_commit::record::{self, NewCommitRecord};
use ravel_logseg::{LogRecord, RlogConfig, RlogWriter, writer::ObjectIdentity};
use ravel_maintain::{
    Bucket, CompactorConfig, ErasureRewriteOutcome, FixedClock, MaintainMemo, NoLeases,
    PendingErasureRequest, compact_bucket, erasure_rewrite_bucket,
};
use ravel_object_store::fault::{FaultKind, FaultPlan, Op, Rule, ScriptedFault};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, list_all};
use ravel_proto::commit::v1::{
    CompactionPart, CompactionRecord, ErasurePredicateMatcher, ErasureRequest, RewriteRecord,
};
use ravel_types::declared_stats::{DeclaredColumnStat, DeclaredStatType, DeclaredStatValue};
use ravel_types::logstream::{AttrValue, LogStreamId, log_stream_id};
use ravel_types::{Signal, TenantHash, TenantId, TimeRange};
use uuid::Uuid;

const TENANT: &str = "acme";
const SHARD: u32 = 7;
const HOUR: u32 = 495_000;
const NS_PER_HOUR: i64 = 3_600_000_000_000;
const EPOCH: u64 = 10;

/// The I64 declared column under test (ClickBench's `EventDate` shape).
const STATUS: &str = "http.status";
/// The BOOL declared column under test (ClickBench's `IsRefresh` shape).
const CACHE: &str = "cache.hit";

/// Each record's body is padded to this length. `estimate_record` (the memory
/// split target's trigger) is then dominated by the body, so a part splits as a
/// function of record COUNT, not of which declared values a record carries --
/// the two tests that force a split can place a known number of records per part
/// without depending on the exact per-record slot overhead.
const BODY_LEN: usize = 20_000;

/// One record fits under this decoded-heap target and two do not: at
/// `BODY_LEN` = 20_000 each record's estimate is ~20_400, so one is ~20_400
/// (< 30_000) and two are ~40_800 (>= 30_000). The second record crosses the
/// target and closes the part with both records in it, which is why the split
/// lands on a boundary every two records. `max_l1_part_bytes` stays at its
/// 256 MiB default so only the memory split target ever fires here.
const SPLIT_TARGET_BYTES: u64 = 30_000;

const OUTPUT_FORMAT_VERSION: u32 = ravel_maintain::rlog::OUTPUT_FORMAT_VERSION;

fn tenant_hash() -> TenantHash {
    TenantId::new(TENANT).hash()
}

fn bucket() -> Bucket {
    Bucket::new(tenant_hash(), Signal::Logs, SHARD, HOUR)
}

/// Past the seal margin for [`HOUR`] under default config.
fn sealed_now_ns() -> i64 {
    (i64::from(HOUR) + 1) * NS_PER_HOUR + 2 * NS_PER_HOUR
}

/// A `CompactorConfig` whose memory split target forces a part boundary every
/// two records (see [`SPLIT_TARGET_BYTES`]).
fn split_config() -> CompactorConfig {
    CompactorConfig {
        l1_part_memory_target_bytes: SPLIT_TARGET_BYTES,
        ..Default::default()
    }
}

/// A synthetic stream `n`'s id and canonical resource+scope blob, identical to
/// the crate's own RLOG test helper: the id is the true hash of the blob.
fn stream_ident(n: u32) -> (LogStreamId, Vec<u8>) {
    stream_ident_with(n, &[])
}

/// The same, with `extra` resource attributes beyond the service identity, so a
/// declared column's values can live on the stream rather than on the records.
fn stream_ident_with(n: u32, extra: &[(&str, AttrValue)]) -> (LogStreamId, Vec<u8>) {
    let mut res = vec![(
        "service.name".to_string(),
        AttrValue::Str(format!("svc{n}")),
    )];
    res.extend(extra.iter().map(|(k, v)| ((*k).to_string(), v.clone())));
    let id = log_stream_id(&res, "scope", "1", &[]);
    let blob = ravel_logseg::stream_attrs_bytes(&res, "scope", "1", &[]);
    (id, blob)
}

/// The same as [`stream_ident_with`], but also carrying `scope_extra`
/// attributes beyond an otherwise-empty scope set, so a declared column's
/// stream-level fallback can be exercised on either half of the merged view
/// in one stream (issue #1057 finding 1: a List/Map resource occurrence must
/// not shadow a matching-typed scope occurrence behind it).
fn stream_ident_with_scope(
    n: u32,
    res_extra: &[(&str, AttrValue)],
    scope_extra: &[(&str, AttrValue)],
) -> (LogStreamId, Vec<u8>) {
    let mut res = vec![(
        "service.name".to_string(),
        AttrValue::Str(format!("svc{n}")),
    )];
    res.extend(res_extra.iter().map(|(k, v)| ((*k).to_string(), v.clone())));
    let scope: Vec<(String, AttrValue)> = scope_extra
        .iter()
        .map(|(k, v)| ((*k).to_string(), v.clone()))
        .collect();
    let id = log_stream_id(&res, "scope", "1", &scope);
    let blob = ravel_logseg::stream_attrs_bytes(&res, "scope", "1", &scope);
    (id, blob)
}

/// One record at `ts` on an explicit stream, carrying `attrs` and nothing else.
fn rec_on(stream: &(LogStreamId, Vec<u8>), ts: i64, attrs: Vec<(&str, AttrValue)>) -> LogRecord {
    LogRecord {
        stream_id: stream.0,
        stream_attrs: stream.1.clone(),
        ts_ns: ts,
        observed_ts_ns: ts,
        severity_num: 9,
        severity_text: "INFO".into(),
        body: body_of(ts),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: attrs.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
    }
}

/// A body of exactly [`BODY_LEN`] bytes, tagged with `ts` so distinct records
/// stay distinct (logs never dedup, ADR-0032) while keeping a uniform length.
fn body_of(ts: i64) -> String {
    let mut b = format!("ts{ts}-");
    if b.len() < BODY_LEN {
        b.push_str(&"x".repeat(BODY_LEN - b.len()));
    }
    b
}

/// One record on stream `n` at `ts`, optionally carrying the I64 `STATUS` and
/// BOOL `CACHE` declared columns. A `None` means the attribute is absent, which
/// the fold reads as a NULL for that declaration.
fn rec(
    n: u32,
    ts: i64,
    status: Option<i64>,
    cache: Option<bool>,
    extra: &[(&str, &str)],
) -> LogRecord {
    let (stream_id, stream_attrs) = stream_ident(n);
    let mut attrs: Vec<(String, AttrValue)> = Vec::new();
    if let Some(v) = status {
        attrs.push((STATUS.to_string(), AttrValue::I64(v)));
    }
    if let Some(b) = cache {
        attrs.push((CACHE.to_string(), AttrValue::Bool(b)));
    }
    for (k, v) in extra {
        attrs.push(((*k).to_string(), AttrValue::Str((*v).to_string())));
    }
    LogRecord {
        stream_id,
        stream_attrs,
        ts_ns: ts,
        observed_ts_ns: ts,
        severity_num: 9,
        severity_text: "INFO".into(),
        body: body_of(ts),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs,
    }
}

fn attr_i64(r: &LogRecord, name: &str) -> Option<i64> {
    r.attrs.iter().find_map(|(k, v)| match v {
        AttrValue::I64(x) if k == name => Some(*x),
        _ => None,
    })
}

fn attr_bool(r: &LogRecord, name: &str) -> Option<bool> {
    r.attrs.iter().find_map(|(k, v)| match v {
        AttrValue::Bool(b) if k == name => Some(*b),
        _ => None,
    })
}

/// The exact declared-column stamps a wave-5a L0 writer would carry for
/// `records`: `STATUS` as I64 and `CACHE` as BOOL, extrema over the non-null
/// values (absent when there are none), and the exact NULL count. The compactor
/// reads only the (name, type) pair from these to learn which columns are
/// declared; it recomputes the extrema itself over the merged rows.
fn l0_stamps(records: &[LogRecord]) -> Vec<DeclaredColumnStat> {
    let iv: Vec<i64> = records.iter().filter_map(|r| attr_i64(r, STATUS)).collect();
    let bv: Vec<bool> = records.iter().filter_map(|r| attr_bool(r, CACHE)).collect();
    let i_null = records.len() as u64 - iv.len() as u64;
    let b_null = records.len() as u64 - bv.len() as u64;
    vec![
        DeclaredColumnStat::new(
            STATUS,
            DeclaredStatType::I64,
            iv.iter().min().map(|v| DeclaredStatValue::I64(*v)),
            iv.iter().max().map(|v| DeclaredStatValue::I64(*v)),
            i_null,
        )
        .expect("valid I64 L0 stamp"),
        DeclaredColumnStat::new(
            CACHE,
            DeclaredStatType::Bool,
            bv.iter().min().map(|v| DeclaredStatValue::Bool(*v)),
            bv.iter().max().map(|v| DeclaredStatValue::Bool(*v)),
            b_null,
        )
        .expect("valid BOOL L0 stamp"),
    ]
}

/// [`l0_stamps`] plus the ADR-4628 sum and zero count over `records`' own
/// rows, as a flush that emits them would write.
fn l0_stamps_with_aggregates(records: &[LogRecord]) -> Vec<DeclaredColumnStat> {
    let iv: Vec<i64> = records.iter().filter_map(|r| attr_i64(r, STATUS)).collect();
    let bv: Vec<bool> = records.iter().filter_map(|r| attr_bool(r, CACHE)).collect();
    let mut stamps = l0_stamps(records).into_iter();
    let status = stamps
        .next()
        .unwrap()
        .with_sum(iv.iter().map(|v| i128::from(*v)).sum())
        .unwrap()
        .with_zero_count(iv.iter().filter(|v| **v == 0).count() as u64)
        .unwrap();
    let cache = stamps
        .next()
        .unwrap()
        .with_zero_count(bv.iter().filter(|b| !**b).count() as u64)
        .unwrap();
    vec![status, cache]
}

/// Seed one L0 `.rlog` input (data object + commit record), as the ingest log
/// shard would. When `stamp` is set the commit record carries the wave-5a
/// declared-column stamps for `records`; otherwise it carries none (the
/// pre-declaration corpus), which leaves the compaction output unstamped.
async fn seed(
    store: &dyn ObjectStoreBackend,
    writer_id: Uuid,
    seq: u64,
    records: &[LogRecord],
    stamp: bool,
) {
    let stamps = if stamp {
        l0_stamps(records)
    } else {
        Vec::new()
    };
    seed_with_stamps(store, writer_id, seq, records, &stamps).await;
}

/// [`seed`] with the commit record carrying exactly `stamps`.
async fn seed_with_stamps(
    store: &dyn ObjectStoreBackend,
    writer_id: Uuid,
    seq: u64,
    records: &[LogRecord],
    stamps: &[DeclaredColumnStat],
) {
    let th = tenant_hash();
    let identity = ObjectIdentity {
        tenant_hash: th.0,
        shard: SHARD,
        writer_id: writer_id.into_bytes(),
        writer_epoch: EPOCH,
        writer_seq: seq,
    };
    let mut w = RlogWriter::new(RlogConfig::default(), identity);
    for r in records {
        w.push(r.clone()).expect("push");
    }
    let bytes = bytes::Bytes::from(w.finish().expect("finish L0"));
    let content_hash: [u8; 32] = *blake3::hash(&bytes).as_bytes();
    let data_key = keys::data_key(
        &th,
        Signal::Logs,
        SHARD,
        writer_id,
        EPOCH,
        seq,
        &content_hash,
    )
    .expect("data key");
    store
        .put(&data_key, bytes.clone(), PutOptions::default())
        .await
        .expect("put data");

    let mut ids = std::collections::BTreeSet::new();
    let mut min_ts = i64::MAX;
    let mut max_ts = i64::MIN;
    for r in records {
        ids.insert(r.stream_id);
        min_ts = min_ts.min(r.ts_ns);
        max_ts = max_ts.max(r.ts_ns);
    }
    let created = i64::from(HOUR) * NS_PER_HOUR + (seq as i64) * 1_000_000;
    let mut crec = record::build(NewCommitRecord {
        tenant_hash: th,
        signal: Signal::Logs,
        shard: SHARD,
        writer_id,
        writer_epoch: EPOCH,
        writer_seq: seq,
        object_size: bytes.len() as u64,
        content_hash,
        sample_count: records.len() as u64,
        series_count: ids.len() as u64,
        min_event_ts_ns: min_ts,
        max_event_ts_ns: max_ts,
        min_ingest_ts_ns: created,
        max_ingest_ts_ns: created,
        segment_format_version: OUTPUT_FORMAT_VERSION,
        created_unix_ns: created,
        ingest_hour_bucket: HOUR,
    })
    .expect("build commit record");
    if !stamps.is_empty() {
        stamp_commit_record(&mut crec, stamps);
    }
    let commit_key = keys::commit_key_for_record(&crec).expect("commit key");
    store
        .put(&commit_key, record::encode(&crec), PutOptions::default())
        .await
        .expect("put commit");
}

/// Compact the seeded bucket and return the single compaction record, decoded.
async fn compact_and_record(
    store: &dyn ObjectStoreBackend,
    config: &CompactorConfig,
) -> CompactionRecord {
    let clock = FixedClock::new(sealed_now_ns());
    compact_bucket(store, &clock, config, &bucket())
        .await
        .expect("compact");
    let prefix = keys::commit_shard_hour_prefix(&tenant_hash(), Signal::Logs, SHARD, HOUR).unwrap();
    let record_key = list_all(store, &prefix)
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.key)
        .find(|k| {
            matches!(
                keys::partition_bucket_entry(k),
                Ok(keys::BucketEntry::CompactionRecord(_))
            )
        })
        .expect("compaction record key");
    let bytes = store.get(&record_key, GetRange::Full).await.unwrap().data;
    CompactionRecord::decode(bytes.as_ref()).unwrap()
}

/// The validated I64 stamp `(min, max, null_count)` a part carries for `name`,
/// or a panic if the part is uncovered for it. Read through
/// [`read_compaction_part`], the same wave-2/3 predicate the query side uses, so
/// a stamp the reader would drop is never reported as coverage.
fn part_i64(p: &CompactionPart, name: &str) -> (Option<i64>, Option<i64>, u64) {
    let validated = read_compaction_part(p);
    let stat = validated
        .covered()
        .iter()
        .find(|s| s.name() == name)
        .unwrap_or_else(|| panic!("part {} uncovered for {name}", p.part_index));
    assert_eq!(stat.declared_type(), DeclaredStatType::I64);
    let mn = match stat.min() {
        Some(DeclaredStatValue::I64(x)) => Some(x),
        None => None,
        other => panic!("non-I64 min {other:?}"),
    };
    let mx = match stat.max() {
        Some(DeclaredStatValue::I64(x)) => Some(x),
        None => None,
        other => panic!("non-I64 max {other:?}"),
    };
    (mn, mx, stat.null_count())
}

/// The validated BOOL stamp `(min, max, null_count)` a part carries for `name`.
fn part_bool(p: &CompactionPart, name: &str) -> (Option<bool>, Option<bool>, u64) {
    let validated = read_compaction_part(p);
    let stat = validated
        .covered()
        .iter()
        .find(|s| s.name() == name)
        .unwrap_or_else(|| panic!("part {} uncovered for {name}", p.part_index));
    assert_eq!(stat.declared_type(), DeclaredStatType::Bool);
    let mn = match stat.min() {
        Some(DeclaredStatValue::Bool(b)) => Some(b),
        None => None,
        other => panic!("non-BOOL min {other:?}"),
    };
    let mx = match stat.max() {
        Some(DeclaredStatValue::Bool(b)) => Some(b),
        None => None,
        other => panic!("non-BOOL max {other:?}"),
    };
    (mn, mx, stat.null_count())
}

/// The validated stamp's `(sum, zero_count)` a part carries for `name`.
fn part_aggs(p: &CompactionPart, name: &str) -> (Option<i128>, Option<u64>) {
    let validated = read_compaction_part(p);
    let stat = validated
        .covered()
        .iter()
        .find(|s| s.name() == name)
        .unwrap_or_else(|| panic!("part {} uncovered for {name}", p.part_index));
    (stat.sum(), stat.zero_count())
}

/// The drop metric's `compaction-part` tally. A stamp the compactor writes is
/// valid by construction, so reading it back must never move this.
fn part_drops() -> u64 {
    declared_stat_drops_observed(StatCarrier::CompactionPart)
}

// ---------------------------------------------------------------------------
// Test 1: each output part's stamps are exactly its own records' extrema.
// ---------------------------------------------------------------------------

/// Two inputs merge into two output parts of two records each, and each part's
/// I64/BOOL stamps are the exact min/max/null-count of the records THAT part
/// holds -- never the whole bucket's, and never the other part's.
///
/// The four records span both extremes of each column and one NULL per column
/// per part, so a fold that leaked a value across the part boundary (or summed
/// the whole bucket) reports a different min, max, or null_count than the one
/// asserted here. `non_null + null_count == sample_count` is checked on every
/// part, the invariant `read_compaction_part` relies on.
///
/// Prove-the-test: delete the `self.declared_accum.observe_record(&r)`
/// call in `PartBuilder::push` (crates/ravel-maintain/src/rlog.rs) and every
/// part stamps all-NULL, so each `Some(..)` min/max assertion fails.
///
/// The sum and zero count (ADR-4628) are pinned per part over inputs stamped
/// without them and, separately, over inputs stamped with their own sums. Each
/// input splits across both parts, so a part that copied or added its inputs'
/// sums reports no sum in the first run and 159 in the second, never 60 and 99.
#[tokio::test]
async fn each_output_part_stamps_exactly_its_own_records() {
    for inputs_carry_aggregates in [false, true] {
        each_output_part_stamps_exactly_its_own_records_with(inputs_carry_aggregates).await;
    }
}

async fn each_output_part_stamps_exactly_its_own_records_with(inputs_carry_aggregates: bool) {
    let drops_before = part_drops();
    let store = MemoryStore::new();
    // Merged (ts-ascending) order across the two inputs is A, B, C, D. The
    // memory split target closes a part every two records, so part 0 = {A, B}
    // and part 1 = {C, D}.
    //   A ts1000 status=50  cache=false
    //   B ts2000 status=10  cache=true    -> part0: status 10..50 null0, cache false..true null0
    //   C ts3000 status=--  cache=true     (status NULL)
    //   D ts4000 status=99  cache=--       (cache NULL) -> part1: status 99..99 null1, cache true..true null1
    let input_1 = vec![
        rec(0, 1000, Some(50), Some(false), &[]),
        rec(0, 3000, None, Some(true), &[]),
    ];
    let input_2 = vec![
        rec(0, 2000, Some(10), Some(true), &[]),
        rec(0, 4000, Some(99), None, &[]),
    ];
    let stamps_of = |records: &[LogRecord]| {
        if inputs_carry_aggregates {
            l0_stamps_with_aggregates(records)
        } else {
            l0_stamps(records)
        }
    };
    seed_with_stamps(
        &store,
        Uuid::from_u128(1),
        1,
        &input_1,
        &stamps_of(&input_1),
    )
    .await;
    seed_with_stamps(
        &store,
        Uuid::from_u128(2),
        2,
        &input_2,
        &stamps_of(&input_2),
    )
    .await;

    let record = compact_and_record(&store, &split_config()).await;
    assert_eq!(record.parts.len(), 2, "two records per part -> two parts");

    for p in &record.parts {
        assert_eq!(p.sample_count, 2, "each part holds two records");
        for stat in read_compaction_part(p).covered() {
            assert!(
                stat.null_count() <= p.sample_count,
                "a stamp's null_count can never exceed its part's sample_count \
                 (null_count={} sample_count={})",
                stat.null_count(),
                p.sample_count
            );
        }
    }

    let p0 = &record.parts[0];
    assert_eq!(
        part_i64(p0, STATUS),
        (Some(10), Some(50), 0),
        "part0 status 10..50, no NULL"
    );
    assert_eq!(
        part_bool(p0, CACHE),
        (Some(false), Some(true), 0),
        "part0 cache false..true, no NULL"
    );

    let p1 = &record.parts[1];
    assert_eq!(
        part_i64(p1, STATUS),
        (Some(99), Some(99), 1),
        "part1 status 99, one NULL (C)"
    );
    assert_eq!(
        part_bool(p1, CACHE),
        (Some(true), Some(true), 1),
        "part1 cache true, one NULL (D)"
    );

    assert_eq!(
        part_aggs(p0, STATUS),
        (Some(60), Some(0)),
        "part0 status sum 50 + 10, no zero"
    );
    assert_eq!(
        part_aggs(p0, CACHE),
        (None, None),
        "part0 cache: no sum and no zero count on BOOL, although A is false"
    );
    assert_eq!(
        part_aggs(p1, STATUS),
        (Some(99), Some(0)),
        "part1 status sum 99; C's NULL is not a zero"
    );
    assert_eq!(
        part_aggs(p1, CACHE),
        (None, None),
        "part1 cache: no sum and no zero count on BOOL"
    );
    assert_eq!(
        part_drops(),
        drops_before,
        "no compaction stamp is dropped on read"
    );
}

// ---------------------------------------------------------------------------
// Test 1b: the fold is over the MERGED attribute view (issue #1057).
// ---------------------------------------------------------------------------

/// A declared column whose values live on the stream's resource attributes is
/// stamped at its stream-level value for every record that does not set the key
/// itself, exactly as a reader resolves it -- not as an affirmative all-NULL.
///
/// Both inputs carry the pre-fix L0 stamp for this shape (all-NULL over their
/// own rows, since no record sets `STATUS`), so this also pins the
/// recompute-never-copy rule: the output part's stamp is what the compactor
/// folded, not what the inputs claimed.
///
/// Prove-the-test: delete the `schema.fallbacks_for(r.stream_id)` loop at the
/// end of `DeclaredStatAccum::observe_record` (crates/ravel-maintain/src/rlog.rs)
/// and the part stamps `(None, None, 3)` instead of `(Some(7), Some(7), 0)`.
#[tokio::test]
async fn part_stamps_the_stream_level_value_of_a_declared_column() {
    let store = MemoryStore::new();
    let stream = stream_ident_with(5, &[(STATUS, AttrValue::I64(7))]);
    let input_1 = vec![rec_on(&stream, 1000, vec![]), rec_on(&stream, 3000, vec![])];
    let input_2 = vec![rec_on(&stream, 2000, vec![])];
    seed(&store, Uuid::from_u128(20), 1, &input_1, true).await;
    seed(&store, Uuid::from_u128(21), 2, &input_2, true).await;

    let record = compact_and_record(&store, &CompactorConfig::default()).await;
    assert_eq!(record.parts.len(), 1, "three small records -> one part");
    let p = &record.parts[0];
    assert_eq!(p.sample_count, 3);
    assert_eq!(
        part_i64(p, STATUS),
        (Some(7), Some(7), 0),
        "every row reads the stream's status 7"
    );
    assert_eq!(
        part_bool(p, CACHE),
        (None, None, 3),
        "a column neither the records nor the stream carry is all-NULL"
    );
    assert_eq!(
        part_aggs(p, STATUS),
        (Some(21), Some(0)),
        "the stream's 7 is summed once per row that falls back to it"
    );
    assert_eq!(
        part_aggs(p, CACHE),
        (None, None),
        "an all-NULL BOOL column carries no sum and no zero count"
    );
}

/// A record that sets the declared key overrides its stream's value for that
/// row only, at any value kind: the I64 row reads 2, the Str row reads NULL
/// (never the stream's 7), and the untouched row reads 7.
#[tokio::test]
async fn record_attribute_overrides_the_stream_level_value_for_its_row() {
    let store = MemoryStore::new();
    let stream = stream_ident_with(6, &[(STATUS, AttrValue::I64(7))]);
    let input_1 = vec![
        rec_on(&stream, 1000, vec![(STATUS, AttrValue::I64(2))]),
        rec_on(&stream, 3000, vec![]),
    ];
    let input_2 = vec![rec_on(
        &stream,
        2000,
        vec![(STATUS, AttrValue::Str("nope".to_string()))],
    )];
    seed(&store, Uuid::from_u128(30), 1, &input_1, true).await;
    seed(&store, Uuid::from_u128(31), 2, &input_2, true).await;

    let record = compact_and_record(&store, &CompactorConfig::default()).await;
    assert_eq!(record.parts.len(), 1);
    let p = &record.parts[0];
    assert_eq!(p.sample_count, 3);
    assert_eq!(
        part_i64(p, STATUS),
        (Some(2), Some(7), 1),
        "2 from the record, 7 from the stream, one NULL for the Str row"
    );
    assert_eq!(
        part_aggs(p, STATUS),
        (Some(9), Some(0)),
        "sum 2 + 7: the Str row overrides the stream's 7 and adds nothing"
    );
}

/// Issue #1057 finding 1: a stream whose RESOURCE attributes carry the
/// declared column as a List and whose SCOPE attributes carry it as a
/// matching-typed I64 must fall back to the scope value for a row that does
/// not set the key itself, exactly as the compaction record's own reader
/// resolves it -- the same shape as `list_resource_attribute_is_skipped_for_a_
/// matching_scope_fallback` in `ravel-ingest`, recomputed by the compactor.
///
/// Prove-the-test: drop the `AttrValue::List(_) | AttrValue::Map(_)` skip
/// from `DeclaredSchema::build` (crates/ravel-maintain/src/rlog.rs) and the
/// List's first occurrence claims `STATUS` with no fallback, so the part
/// stamps `(Some(2), Some(2), 2)` (the base's wrong answer) instead of
/// `(Some(2), Some(7), 0)`.
#[tokio::test]
async fn part_stamps_skip_list_resource_for_a_matching_scope_fallback() {
    let store = MemoryStore::new();
    let stream = stream_ident_with_scope(
        7,
        &[(STATUS, AttrValue::List(vec![AttrValue::I64(1)]))],
        &[(STATUS, AttrValue::I64(7))],
    );
    let input_1 = vec![
        rec_on(&stream, 1000, vec![(STATUS, AttrValue::I64(2))]),
        rec_on(&stream, 3000, vec![]),
    ];
    let input_2 = vec![rec_on(&stream, 2000, vec![])];
    seed(&store, Uuid::from_u128(40), 1, &input_1, true).await;
    seed(&store, Uuid::from_u128(41), 2, &input_2, true).await;

    let record = compact_and_record(&store, &CompactorConfig::default()).await;
    assert_eq!(record.parts.len(), 1, "three small records -> one part");
    let p = &record.parts[0];
    assert_eq!(p.sample_count, 3);
    assert_eq!(
        part_i64(p, STATUS),
        (Some(2), Some(7), 0),
        "the List resource occurrence is skipped; the scope's 7 is the \
         fallback for the two rows that do not set STATUS themselves"
    );
}

// ---------------------------------------------------------------------------
// Test 2: the record that opens the next part is folded into that part.
// ---------------------------------------------------------------------------

/// At a mid-stream split the boundary record belongs to the part it OPENS, not
/// the part that just closed. Three records on one stream split after two, so
/// R3 opens part 1. R1 and R2 both carry `status = 100` and R3 carries
/// `status = 5`, so:
///   - if R3 were (mis)folded into part 0, part 0's min would flip 100 -> 5;
///   - part 1's stamp would then be all-NULL or empty.
/// Asserting `part0.min == 100` excludes both a misattribution (`5`) and a
/// dropped fold (`None`).
///
/// Prove-the-test: two independent flips fail it. (a) Delete the
/// `observe_record` call in `PartBuilder::push` (rlog.rs) -> part 0's min is
/// `None`, not `Some(100)`. (b) Raise this test's `l1_part_memory_target_bytes`
/// so the split falls after three records instead of two: R3 then lands in part
/// 0 and part 0's min flips to 5 -- the same misattribution the per-part
/// accumulator prevents, demonstrated by moving the boundary.
#[tokio::test]
async fn boundary_record_folds_into_the_part_it_opens() {
    let drops_before = part_drops();
    let store = MemoryStore::new();
    // input_1 = {R1, R3}, input_2 = {R2}; merged ts-ascending: R1, R2, R3.
    let input_1 = vec![
        rec(0, 1000, Some(100), None, &[]),
        rec(0, 3000, Some(5), None, &[]),
    ];
    let input_2 = vec![rec(0, 2000, Some(100), None, &[])];
    seed(&store, Uuid::from_u128(10), 1, &input_1, true).await;
    seed(&store, Uuid::from_u128(11), 2, &input_2, true).await;

    let record = compact_and_record(&store, &split_config()).await;
    assert_eq!(
        record.parts.len(),
        2,
        "split after two records -> {{R1,R2}} and {{R3}}"
    );

    let p0 = &record.parts[0];
    assert_eq!(p0.sample_count, 2, "part0 holds R1 and R2");
    assert_eq!(
        part_i64(p0, STATUS),
        (Some(100), Some(100), 0),
        "part0 is R1,R2 only: min stays 100, NOT the boundary record's 5"
    );

    let p1 = &record.parts[1];
    assert_eq!(
        p1.sample_count, 1,
        "part1 holds only the boundary record R3"
    );
    assert_eq!(
        part_i64(p1, STATUS),
        (Some(5), Some(5), 0),
        "R3's 5 lands in the part it opens"
    );
    assert_eq!(
        part_aggs(p0, STATUS),
        (Some(200), Some(0)),
        "part0 sums R1 and R2 only, not input_1's R3"
    );
    assert_eq!(
        part_aggs(p1, STATUS),
        (Some(5), Some(0)),
        "part1 sums R3 only, not input_1's R1"
    );
    assert_eq!(
        part_drops(),
        drops_before,
        "no compaction stamp is dropped on read"
    );
}

/// ADR-4628 decision 2 over the merged view in one part: a stream-level zero
/// counts once per row that falls back to it, a record that names the key at
/// another kind reads NULL (no fallback, no zero), and a part sum past
/// `i64::MAX` is exact and written as the 16-byte `sum_wide`.
///
/// Rows (stream supplies STATUS = 0 and CACHE = false):
///   R1 no attrs                   status 0 (stream)   cache false (stream)
///   R2 STATUS = i64::MAX, true    status MAX          cache true
///   R3 STATUS = i64::MAX          status MAX          cache false (stream)
///   R4 STATUS = "x" (Str)         status NULL         cache false (stream)
/// so status sum 2 * MAX, zero count 1, null 1; cache null 0 and no zero count
/// (three rows are false, and a BOOL stamp carries no zero count).
#[tokio::test]
async fn part_sum_past_i64_and_zero_counts_follow_the_merged_view() {
    let drops_before = part_drops();
    let store = MemoryStore::new();
    let stream = stream_ident_with(
        8,
        &[(STATUS, AttrValue::I64(0)), (CACHE, AttrValue::Bool(false))],
    );
    let input_1 = vec![
        rec_on(&stream, 1000, vec![]),
        rec_on(&stream, 3000, vec![(STATUS, AttrValue::I64(i64::MAX))]),
    ];
    let input_2 = vec![
        rec_on(
            &stream,
            2000,
            vec![
                (STATUS, AttrValue::I64(i64::MAX)),
                (CACHE, AttrValue::Bool(true)),
            ],
        ),
        rec_on(
            &stream,
            4000,
            vec![(STATUS, AttrValue::Str("x".to_string()))],
        ),
    ];
    seed(&store, Uuid::from_u128(50), 1, &input_1, true).await;
    seed(&store, Uuid::from_u128(51), 2, &input_2, true).await;

    let record = compact_and_record(&store, &CompactorConfig::default()).await;
    assert_eq!(record.parts.len(), 1, "four small records -> one part");
    let p = &record.parts[0];
    assert_eq!(p.sample_count, 4);
    assert_eq!(part_i64(p, STATUS), (Some(0), Some(i64::MAX), 1));
    assert_eq!(
        part_aggs(p, STATUS),
        (Some(2 * i128::from(i64::MAX)), Some(1)),
        "exact sum past i64::MAX; R1's stream zero counts, R4's NULL does not"
    );
    assert_eq!(part_bool(p, CACHE), (Some(false), Some(true), 0));
    assert_eq!(
        part_aggs(p, CACHE),
        (None, None),
        "R1, R3 and R4 read the stream's false, but a BOOL stamp carries no zero count"
    );
    let raw = p
        .declared_column_stats
        .iter()
        .find(|e| e.name == STATUS)
        .expect("raw STATUS entry");
    assert_eq!(raw.sum, None, "a sum past i64 is not written to field 6");
    assert_eq!(raw.sum_wide.len(), 16, "it is written to field 7");
    assert_eq!(
        part_drops(),
        drops_before,
        "no compaction stamp is dropped on read"
    );
}

/// Inputs stamped as a 0.37.0 flush wrote them, a BOOL zero count included,
/// compact into parts whose BOOL stamps carry no zero count and whose I64 zero
/// counts are each part's own (ADR-4628, BOOL zero count amendment, issue
/// #4729). The rows are chosen so that no part's I64 zero count equals an
/// input's (2), the inputs' total (4) or the part's own non-null count (2), so
/// a compactor that carried, added or confused an input figure is caught:
///
/// | ts   | input | status | cache | part |
/// |------|-------|--------|-------|------|
/// | 1000 | 1     | 0      | false | 0    |
/// | 2000 | 2     | 5      | true  | 0    |
/// | 3000 | 1     | 7      | false | 1    |
/// | 4000 | 2     | 0      | false | 1    |
/// | 5000 | 1     | 0      | true  | 2    |
/// | 6000 | 2     | 3      | NULL  | 2    |
/// | 7000 | 1     | 9      | true  | 3    |
/// | 8000 | 2     | 0      | true  | 3    |
///
/// Input 1 stamps status zero count 2 and cache zero count 2; input 2 stamps
/// status zero count 2 and cache zero count 1. Each part holds one status zero
/// beside one nonzero status, so each part's status zero count is 1.
#[tokio::test]
async fn bool_zero_count_from_0_37_inputs_is_not_carried() {
    let drops_before = part_drops();
    let store = MemoryStore::new();
    let input_1 = vec![
        rec(0, 1000, Some(0), Some(false), &[]),
        rec(0, 3000, Some(7), Some(false), &[]),
        rec(0, 5000, Some(0), Some(true), &[]),
        rec(0, 7000, Some(9), Some(true), &[]),
    ];
    let input_2 = vec![
        rec(0, 2000, Some(5), Some(true), &[]),
        rec(0, 4000, Some(0), Some(false), &[]),
        rec(0, 6000, Some(3), None, &[]),
        rec(0, 8000, Some(0), Some(true), &[]),
    ];
    let stamps_1 = l0_stamps_with_aggregates(&input_1);
    let stamps_2 = l0_stamps_with_aggregates(&input_2);
    let input_zero_counts: Vec<(Option<u64>, Option<u64>)> = [&stamps_1, &stamps_2]
        .iter()
        .map(|st| (st[0].zero_count(), st[1].zero_count()))
        .collect();
    assert_eq!(
        input_zero_counts,
        vec![(Some(2), Some(2)), (Some(2), Some(1))],
        "the inputs carry the 0.37.0 shape: status and cache zero counts"
    );
    seed_with_stamps(&store, Uuid::from_u128(60), 1, &input_1, &stamps_1).await;
    seed_with_stamps(&store, Uuid::from_u128(61), 2, &input_2, &stamps_2).await;

    let record = compact_and_record(&store, &split_config()).await;
    assert_eq!(record.parts.len(), 4, "two records per part -> four parts");

    let expected = [
        // (status triple, status sum, cache triple)
        ((Some(0), Some(5), 0), 5, (Some(false), Some(true), 0)),
        ((Some(0), Some(7), 0), 7, (Some(false), Some(false), 0)),
        ((Some(0), Some(3), 0), 3, (Some(true), Some(true), 1)),
        ((Some(0), Some(9), 0), 9, (Some(true), Some(true), 0)),
    ];
    for (p, (status, sum, cache)) in record.parts.iter().zip(expected) {
        let i = p.part_index;
        assert_eq!(p.sample_count, 2, "part {i} holds two records");
        assert_eq!(part_i64(p, STATUS), status, "part {i} status triple");
        assert_eq!(
            part_aggs(p, STATUS),
            (Some(sum), Some(1)),
            "part {i} status: its own sum and its own one zero, never an \
             input's 2 or their total 4"
        );
        assert_eq!(part_bool(p, CACHE), cache, "part {i} cache triple");
        assert_eq!(
            part_aggs(p, CACHE),
            (None, None),
            "part {i} cache: no sum and no zero count, whatever the inputs held"
        );
        let raw = p
            .declared_column_stats
            .iter()
            .find(|e| e.name == CACHE)
            .expect("raw CACHE entry");
        assert_eq!(
            raw.zero_count, None,
            "part {i} raw cache entry has no field 8"
        );
    }
    assert_eq!(
        part_drops(),
        drops_before,
        "no compaction stamp is dropped on read"
    );
}

// ---------------------------------------------------------------------------
// Test 3: stamping does not move the stored object bytes.
// ---------------------------------------------------------------------------

/// The declared-column stamp lives in the compaction record's part metadata,
/// never in the L1 data object. Compacting the same records with the inputs
/// stamped and unstamped yields byte-identical L1 part objects (identical
/// content-addressed keys AND identical bytes), while only the stamped run's
/// record carries non-empty `declared_column_stats`. This is what keeps the
/// #872 differential hashes untouched by wave 5b.
///
/// Prove-the-test: delete the `observe_record` call in `PartBuilder::push`
/// (rlog.rs) -> the stamped run's parts stamp all-NULL (absent extrema), so the
/// "part0 carries the real extrema" assertion below fails while the
/// byte-identity half still holds -- which is exactly why byte identity alone is
/// not enough and this test also pins the stamped values.
#[tokio::test]
async fn stamping_leaves_the_stored_object_bytes_identical() {
    // Merged ts order: 1000(50), 2000(10), 3000(7), 4000(99); parts split after
    // two, so part0 = {50, 10} and part1 = {7, 99}.
    let records_1 = vec![
        rec(0, 1000, Some(50), Some(false), &[]),
        rec(0, 3000, Some(7), Some(true), &[]),
    ];
    let records_2 = vec![
        rec(0, 2000, Some(10), Some(true), &[]),
        rec(0, 4000, Some(99), Some(false), &[]),
    ];

    // Same records, one run stamped and one not.
    let stamped_store = MemoryStore::new();
    seed(&stamped_store, Uuid::from_u128(1), 1, &records_1, true).await;
    seed(&stamped_store, Uuid::from_u128(2), 2, &records_2, true).await;
    let stamped = compact_and_record(&stamped_store, &split_config()).await;

    let plain_store = MemoryStore::new();
    seed(&plain_store, Uuid::from_u128(1), 1, &records_1, false).await;
    seed(&plain_store, Uuid::from_u128(2), 2, &records_2, false).await;
    let plain = compact_and_record(&plain_store, &split_config()).await;

    assert_eq!(stamped.parts.len(), plain.parts.len());

    // The stamped run must carry the REAL extrema (not just present, all-NULL
    // stamps) -- otherwise byte-identity is vacuous.
    assert_eq!(stamped.parts.len(), 2, "two records per part -> two parts");
    assert_eq!(
        part_i64(&stamped.parts[0], STATUS),
        (Some(10), Some(50), 0),
        "part0 status 10..50 over the records it holds"
    );
    assert_eq!(
        part_i64(&stamped.parts[1], STATUS),
        (Some(7), Some(99), 0),
        "part1 status 7..99 over the records it holds"
    );
    for p in &plain.parts {
        assert!(
            read_compaction_part(p).covered().is_empty(),
            "an unstamped input set produces unstamped parts"
        );
    }

    // The L1 data objects are byte-identical: same content-addressed key (which
    // hashes the whole object) and same bytes.
    for (sp, pp) in stamped.parts.iter().zip(plain.parts.iter()) {
        assert_eq!(
            sp.content_hash, pp.content_hash,
            "stamping must not change a part's content hash"
        );
        let sk = keys::reconstruct_l1_part_key(&stamped, sp).unwrap();
        let pk = keys::reconstruct_l1_part_key(&plain, pp).unwrap();
        assert_eq!(sk, pk, "content-addressed L1 part keys must match");
        let sb = stamped_store.get(&sk, GetRange::Full).await.unwrap().data;
        let pb = plain_store.get(&pk, GetRange::Full).await.unwrap().data;
        assert_eq!(sb, pb, "stored L1 part bytes must be byte-identical");
    }
}

// ---------------------------------------------------------------------------
// Test 4: the wave-4 reader answers from the stamps with zero data-object GETs.
// ---------------------------------------------------------------------------

/// After compaction, resolving the bucket's snapshot carries each compacted
/// part's declared-column stamps onto its `SegmentRef`, and MIN/MAX/COUNT of a
/// declared column fold out of those stamps without opening a single L1 data
/// object. The store is wrapped in a `FaultStore` that fails every GET against
/// an `/l1/` (data part) key, so any attempt to read a part body aborts the
/// resolve; the resolve succeeds and the fault never fires, which is the
/// zero-data-GET reachability proof (the maintain-side twin of
/// `ravel-sql/tests/logs_declared_minmax_from_stamps.rs`).
///
/// Prove-the-test: delete the `observe_record` call in `PartBuilder::push`
/// (rlog.rs) -> the resolved segments are uncovered for `STATUS` and the
/// per-segment coverage assertion panics.
#[tokio::test]
async fn resolve_answers_min_max_count_from_stamps_without_data_gets() {
    let inner: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    // Event timestamps inside HOUR's own ns window, so the resolve's time-range
    // filter (which is over event time) selects these segments.
    let base = i64::from(HOUR) * NS_PER_HOUR;
    let input_1 = vec![
        rec(0, base + 1000, Some(50), Some(false), &[]),
        rec(0, base + 3000, None, Some(true), &[]),
    ];
    let input_2 = vec![
        rec(0, base + 2000, Some(10), Some(true), &[]),
        rec(0, base + 4000, Some(99), None, &[]),
    ];
    seed(&*inner, Uuid::from_u128(1), 1, &input_1, true).await;
    seed(&*inner, Uuid::from_u128(2), 2, &input_2, true).await;

    // The true answer over all four records: status non-null values are 50, 10,
    // 99 with one NULL (base + 3000), so MIN 10, MAX 99, COUNT(status) 3.
    let all: Vec<&LogRecord> = input_1.iter().chain(input_2.iter()).collect();
    let sv: Vec<i64> = all.iter().filter_map(|r| attr_i64(r, STATUS)).collect();
    let true_min = *sv.iter().min().unwrap();
    let true_max = *sv.iter().max().unwrap();
    let true_rows = all.len() as u64;
    let true_status_nulls = true_rows - sv.len() as u64;

    // Compact on the raw store (this legitimately reads and PUTs data objects).
    let record = compact_and_record(&*inner, &CompactorConfig::default()).await;
    assert!(!record.parts.is_empty());

    // Now arm a permanent GET fault on every L1 data-part key and resolve. A
    // resolve that opened a part body would error; commit/compaction records
    // live under `/c/`, not `/l1/`, so a stats-only resolve never trips it.
    let plan = FaultPlan::empty().with_rule(
        Rule::new(
            Op::Get,
            ScriptedFault::Permanent("resolve must not GET an L1 data object".into()),
        )
        .with_key_contains("/l1/"),
    );
    let faulted = Arc::new(ravel_object_store::fault::FaultStore::new(
        Arc::clone(&inner),
        plan,
    ));
    let catalog = ravel_catalog::Catalog::new(
        Arc::clone(&faulted) as Arc<dyn ObjectStoreBackend>,
        ravel_catalog::CatalogConfig {
            shard_count: SHARD + 1,
            ..Default::default()
        },
    )
    .expect("catalog");
    let range = TimeRange {
        start_ns: i64::from(HOUR) * NS_PER_HOUR,
        end_ns: (i64::from(HOUR) + 1) * NS_PER_HOUR,
    };
    let snapshot = catalog
        .resolve(&tenant_hash(), Signal::Logs, range, &[], sealed_now_ns())
        .await
        .expect("resolve must not read any L1 data object");

    assert_eq!(
        faulted.fault_count(Op::Get, FaultKind::Permanent),
        0,
        "resolve must answer from record metadata, never a GET on an /l1/ data object"
    );
    // Negative control arming the rule itself: a direct GET of a real L1 part
    // key must trip the fault, proving the "/l1/" substring matches the keys
    // this tenant actually writes (a typo in the rule would make the zero
    // assertion above silently vacuous).
    let l1_key = &snapshot.segments[0].data_object_key;
    assert!(
        l1_key.contains("/l1/"),
        "resolved segment key {l1_key:?} must be an L1 part"
    );
    faulted
        .get(l1_key, ravel_object_store::GetRange::Full)
        .await
        .expect_err("a direct GET of a real L1 key must trip the armed fault rule");
    assert_eq!(
        faulted.fault_count(Op::Get, FaultKind::Permanent),
        1,
        "the negative control must fire the rule exactly once"
    );
    assert!(
        !snapshot.segments.is_empty(),
        "the compacted bucket resolves segments"
    );

    // Fold MIN/MAX/COUNT(status) out of the resolved parts' stamps.
    let mut min_status = i64::MAX;
    let mut max_status = i64::MIN;
    let mut rows = 0u64;
    let mut status_nulls = 0u64;
    for seg in &snapshot.segments {
        rows += seg.sample_count;
        let stat = seg
            .declared_column_stats
            .column(STATUS)
            .unwrap_or_else(|| panic!("resolved segment uncovered for {STATUS}"));
        if let Some(DeclaredStatValue::I64(v)) = stat.min() {
            min_status = min_status.min(v);
        }
        if let Some(DeclaredStatValue::I64(v)) = stat.max() {
            max_status = max_status.max(v);
        }
        status_nulls += stat.null_count();
    }

    assert_eq!(rows, true_rows, "the parts account for every record");
    assert_eq!(min_status, true_min, "MIN(status) from stamps");
    assert_eq!(max_status, true_max, "MAX(status) from stamps");
    // COUNT(status) = total rows - NULL rows, taken from the exact null counts.
    assert_eq!(
        rows - status_nulls,
        true_rows - true_status_nulls,
        "COUNT(status) = rows - NULLs, from the stamped null counts"
    );
}

// ---------------------------------------------------------------------------
// Test 6: an erasure rewrite's parts stay unstamped.
// ---------------------------------------------------------------------------

/// The erasure rewrite drops rows, so a stamp computed over the pre-drop set
/// would be stale for the survivors (ADR-0873 decision 3 staleness rule). Its
/// output parts therefore carry NO declared-column stamps, even when the
/// surviving records carry eligible declared columns and the L0 inputs were
/// stamped -- the rewrite passes an empty declared set through the shared merge
/// driver, so `finalize_part` stamps nothing.
///
/// Prove-the-test: in `erasure_rewrite::build_rewrite_logs` (rlog part of
/// crates/ravel-maintain/src/erasure_rewrite.rs) replace the empty `declared`
/// argument to `merge_catalogs` with a non-empty set (e.g. `vec![(STATUS,
/// DeclaredStatType::I64)]`) and the survivors' parts gain stamps, failing the
/// `is_empty` assertion here.
///
/// Since ADR-4628 the empty stamp also means no sum and no zero count, while a
/// compaction of the same two survivors carries both on the I64 column (sum
/// 57, zero count 0) and neither on the BOOL column.
#[tokio::test]
async fn erasure_rewrite_parts_stay_unstamped() {
    let store = MemoryStore::new();
    // Two records carry the victim marker (dropped by the request); two do not
    // and carry the eligible declared columns (survivors).
    let victim = &[("subject", "victim")][..];
    let input_1 = vec![
        rec(0, 1000, Some(50), Some(false), &[]),
        rec(0, 2000, Some(10), Some(true), victim),
    ];
    let input_2 = vec![
        rec(0, 3000, Some(99), Some(true), victim),
        rec(0, 4000, Some(7), Some(false), &[]),
    ];
    seed(&store, Uuid::from_u128(1), 1, &input_1, true).await;
    seed(&store, Uuid::from_u128(2), 2, &input_2, true).await;

    let request_id = Uuid::from_u128(99);
    let request = ErasureRequest {
        format_version: 1,
        tenant_hash: tenant_hash().0.to_vec(),
        signal: ravel_commit::signal::to_proto(Signal::Logs) as i32,
        request_id: request_id.to_string(),
        created_unix_ns: 0,
        predicate: vec![ErasurePredicateMatcher {
            key: "subject".to_string(),
            value: "victim".to_string(),
        }],
        window_start_ns: 0,
        window_end_ns: 0,
        reason: String::new(),
    };
    let pending = PendingErasureRequest {
        request_key: keys::erasure_request_key(&tenant_hash(), Signal::Logs, request_id)
            .expect("dreq key"),
        request,
    };

    let clock = FixedClock::new(sealed_now_ns());
    let mut memo = MaintainMemo::with_default_interval();
    let outcome = erasure_rewrite_bucket(
        &store,
        &clock,
        &CompactorConfig::default(),
        &NoLeases,
        &bucket(),
        std::slice::from_ref(&pending),
        &mut memo,
    )
    .await
    .expect("rewrite");
    assert!(
        matches!(outcome, ErasureRewriteOutcome::Rewritten { .. }),
        "the victim records must trigger a rewrite, got {outcome:?}"
    );

    // Decode the rewrite record and assert every part is unstamped.
    let prefix = keys::commit_shard_hour_prefix(&tenant_hash(), Signal::Logs, SHARD, HOUR).unwrap();
    let rewrite_key = list_all(&store, &prefix)
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.key)
        .find(|k| {
            matches!(
                keys::partition_bucket_entry(k),
                Ok(keys::BucketEntry::RewriteRecord(_))
            )
        })
        .expect("rewrite record key");
    let bytes = store.get(&rewrite_key, GetRange::Full).await.unwrap().data;
    let rewrite = RewriteRecord::decode(bytes.as_ref()).unwrap();

    assert!(
        !rewrite.parts.is_empty(),
        "the survivors produce at least one part"
    );
    let survivor_rows: u64 = rewrite.parts.iter().map(|p| p.sample_count).sum();
    assert_eq!(survivor_rows, 2, "two survivors after the drop");
    for p in &rewrite.parts {
        assert!(
            p.declared_column_stats.is_empty(),
            "rewrite parts stay unstamped (wave-3 staleness rule), part {} had stamps",
            p.part_index
        );
        assert!(
            read_compaction_part(p).covered().is_empty(),
            "and the reader sees no coverage on a rewrite part"
        );
    }

    // The same survivors through compaction carry the fields.
    let survivors_store = MemoryStore::new();
    seed(&survivors_store, Uuid::from_u128(1), 1, &input_1[..1], true).await;
    seed(&survivors_store, Uuid::from_u128(2), 2, &input_2[1..], true).await;
    let compacted = compact_and_record(&survivors_store, &CompactorConfig::default()).await;
    assert_eq!(compacted.parts.len(), 1);
    let p = &compacted.parts[0];
    assert_eq!(p.sample_count, survivor_rows);
    assert_eq!(part_aggs(p, STATUS), (Some(57), Some(0)), "50 + 7");
    assert_eq!(
        part_aggs(p, CACHE),
        (None, None),
        "both survivors are false, but a BOOL stamp carries no zero count"
    );
}
