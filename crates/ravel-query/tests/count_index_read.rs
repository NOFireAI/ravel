//! The count-index reader (ADR-5255 decisions 4, 9 and 10) over real RLOG
//! objects in a `MemoryStore`: indexes encoded with `ravel_codec::didx` from
//! the objects' own blocks, records folded by the real catalog, and the
//! snapshot and parts the real logs resolve returns.
//!
//! Every test runs the plan the way a statement would: the covered count,
//! plus the scan list read with the statement's filter and the pending
//! erasure predicates, plus the verify list read the same way. The reference
//! is a full scan of every served segment under the same filter.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::Arc;

use bytes::Bytes;
use proptest::prelude::*;
use prost::Message;
use ravel_catalog::{Catalog, CatalogConfig, SegmentLevel, Snapshot, SnapshotParts};
use ravel_codec::count_index::{
    CI_DIVISOR, CountIndexOutput, CountIndexStats, CountStream, IndexedTerm,
};
use ravel_codec::didx::{
    self, CountIndexBinding, CountIndexMeta, CoveredObject, ParsedTail, TailRead,
};
use ravel_codec::tokenizer::{TOKENIZER_ID, TokenizerId, for_each_token};
use ravel_commit::publish::{self, RetryPolicy};
use ravel_commit::record::{self, NewCommitRecord};
use ravel_commit::{erasure, keys, signal};
use ravel_logseg::skip_index::SkipIndex;
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{
    ColumnSelection, LogRecord, Predicate, RlogConfig, RlogReader, RlogWriter, stream_attrs_bytes,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions};
use ravel_proto::commit::v1::{
    CommitRecord, CompactionInputIdentity, CompactionPart, CompactionRecord, CountIndexRef,
    ErasurePredicateMatcher, ErasureRequest, RewriteDrop, RewriteRecord,
};
use ravel_query::count_index_read::{
    CountIndexOutcome, CountIndexPlan, CountIndexReadError, CountIndexRequest, QueryToken,
    ReadCheck, ScanBlocks, TsWindow, plan_count_index_read,
    plan_count_index_read_with_tokenizer_check,
};
use ravel_query::erasure::{
    retain_log_records, retain_unerased_log_records, snapshot_pending_erasure_predicates,
};
use ravel_query::key_index_route::{BudgetRefused, LeafDecodeBudget, LeafDecodeGuard};
use ravel_query::{LogFetchError, LogSegmentFetcher, PhaseAccounting, QueryPhase};
use ravel_types::accounting::{AccountedOp, QueryAccounting};
use ravel_types::logstream::{AttrValue, log_stream_id};
use ravel_types::{Signal, TenantHash, TimeRange};
use uuid::Uuid;

const TENANT: TenantHash = TenantHash([0xcd; 16]);
const NS_PER_SEC: i64 = 1_000_000_000;
const NS_PER_HOUR: i64 = 3_600 * NS_PER_SEC;
const HOUR: u32 = 480_000;
/// `max_flush_lifetime + clock_skew_allowance + fold_safety_margin` at the
/// catalog defaults: 60 + 5 + 15 minutes.
const SEAL_MARGIN_NS: i64 = 80 * 60 * NS_PER_SEC;

fn now_at_seal(hour: u32) -> i64 {
    (i64::from(hour) + 1) * NS_PER_HOUR + SEAL_MARGIN_NS
}

/// Event time `secs` seconds into `HOUR`.
fn at(secs: i64) -> i64 {
    i64::from(HOUR) * NS_PER_HOUR + secs * NS_PER_SEC
}

/// When every fixture's records of `HOUR` were created.
fn created() -> i64 {
    now_at_seal(HOUR + 1) - 2 * NS_PER_HOUR
}

#[derive(Debug, Clone)]
struct Row {
    ts: i64,
    body: String,
    user: &'static str,
    /// A `part` attribute no query or erasure predicate reads, so two
    /// objects of otherwise equal rows differ in bytes.
    part: Option<usize>,
    /// A resource attribute beside `service.name=api`, which makes the row's
    /// stream its own.
    resource: Option<(&'static str, &'static str)>,
    /// A scope attribute, which makes the row's stream its own.
    scope: Option<(&'static str, &'static str)>,
}

fn row(ts: i64, body: &str, user: &'static str) -> Row {
    Row {
        ts,
        body: body.to_string(),
        user,
        part: None,
        resource: None,
        scope: None,
    }
}

/// Where a `.dreq`'s subject is named: the record attribute `user=u2`, the
/// resource attribute `host.name=h2`, or the scope attribute `scope.tag=s2`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Subject {
    Record,
    Resource,
    Scope,
}

impl Subject {
    const ALL: [Subject; 3] = [Subject::Record, Subject::Resource, Subject::Scope];

    /// The `.dreq` matcher.
    fn matcher(self) -> (&'static str, &'static str) {
        match self {
            Subject::Record => ("user", "u2"),
            Subject::Resource => ("host.name", "h2"),
            Subject::Scope => ("scope.tag", "s2"),
        }
    }

    /// A row the `.dreq` erases (in its window): `user=u2`, or `user=u1`
    /// with the subject in the resource or scope attributes.
    fn erased_row(self, ts: i64, body: &str) -> Row {
        let (key, value) = self.matcher();
        match self {
            Subject::Record => row(ts, body, "u2"),
            Subject::Resource => Row {
                resource: Some((key, value)),
                ..row(ts, body, "u1")
            },
            Subject::Scope => Row {
                scope: Some((key, value)),
                ..row(ts, body, "u1")
            },
        }
    }

    /// Whether `r` carries this subject in any of the three places.
    fn names(self, r: &Row) -> bool {
        let m = Some(self.matcher());
        match self {
            Subject::Record => r.user == "u2",
            Subject::Resource => r.resource == m,
            Subject::Scope => r.scope == m,
        }
    }
}

/// One RLOG object of `rows` (sorted by `ts`, one stream), cutting a block
/// every `block` records.
fn rlog(rows: &[Row], block: usize) -> Vec<u8> {
    let mut w = RlogWriter::new(
        RlogConfig {
            block_target_records: block,
            ..RlogConfig::default()
        },
        ObjectIdentity {
            tenant_hash: TENANT.0,
            shard: 0,
            writer_id: [2; 16],
            writer_epoch: 1,
            writer_seq: 1,
        },
    );
    for r in rows {
        let attr = |(k, v): (&str, &str)| (k.to_string(), AttrValue::Str(v.to_string()));
        let resource: Vec<(String, AttrValue)> = std::iter::once(("service.name", "api"))
            .chain(r.resource)
            .map(attr)
            .collect();
        let scope: Vec<(String, AttrValue)> = r.scope.into_iter().map(attr).collect();
        w.push(LogRecord {
            stream_id: log_stream_id(&resource, "scope", "1.0", &scope),
            stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &scope),
            ts_ns: r.ts,
            observed_ts_ns: r.ts,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: r.body.clone(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: std::iter::once(("user".to_string(), AttrValue::Str(r.user.to_string())))
                .chain(
                    r.part
                        .map(|n| ("part".to_string(), AttrValue::Str(n.to_string()))),
                )
                .collect(),
        })
        .expect("push");
    }
    w.finish().expect("finish")
}

/// Every block of `object`, in SKIP_IDX order, with its index.
fn blocks_of(object: &[u8]) -> Vec<(usize, Vec<LogRecord>)> {
    let reader = RlogReader::new(object, &RlogConfig::default()).expect("open");
    let mut scan = reader
        .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
        .expect("scan");
    let mut out = Vec::new();
    loop {
        let index = scan.next_block_index();
        let Some(rows) = scan.next_block(object).expect("block") else {
            break;
        };
        out.push((index.expect("index"), rows));
    }
    out
}

fn distinct_tokens(body: &str) -> BTreeSet<Vec<u8>> {
    let mut out = BTreeSet::new();
    for_each_token(body, |t| {
        out.insert(t.to_vec());
    });
    out
}

/// What an index is built from.
#[derive(Clone)]
struct IndexSpec {
    /// Terms left out of the vocabulary.
    exclude: Vec<Vec<u8>>,
    tokenizer: TokenizerId,
    /// Objects OBJECTS lists instead of the record's own parts.
    listed: Option<Vec<Vec<u8>>>,
    /// Per-object block counts OBJECTS states instead of the true ones
    /// (same total).
    block_counts: Option<Vec<u32>>,
    /// Objects of one empty block each that OBJECTS lists after the real
    /// ones, served by nothing.
    phantoms: usize,
    /// Content hashes OBJECTS states in place of the listed objects' own.
    hashes: Option<Vec<[u8; 32]>>,
    /// META grammar version stamped over the encoder's, every checksum
    /// recomputed.
    grammar_version: Option<u16>,
}

impl IndexSpec {
    fn valid() -> Self {
        IndexSpec {
            exclude: Vec::new(),
            tokenizer: TOKENIZER_ID,
            listed: None,
            block_counts: None,
            phantoms: 0,
            hashes: None,
            grammar_version: None,
        }
    }

    fn without(term: &str) -> Self {
        IndexSpec {
            exclude: vec![term.as_bytes().to_vec()],
            ..Self::valid()
        }
    }
}

/// An index over `objects`: every term passing CI(1/16) and not excluded.
fn build_index(
    binding: &CountIndexBinding,
    objects: &[Vec<u8>],
    spec: &IndexSpec,
) -> didx::EncodedCountIndex {
    let mut per_term: BTreeMap<Vec<u8>, Vec<(u64, u64)>> = BTreeMap::new();
    let mut covered = Vec::new();
    let mut ordinal = 0u64;
    for object in objects {
        let blocks = blocks_of(object);
        for (_, rows) in &blocks {
            let mut counts: BTreeMap<Vec<u8>, u64> = BTreeMap::new();
            for r in rows {
                for t in distinct_tokens(&r.body) {
                    *counts.entry(t).or_default() += 1;
                }
            }
            for (t, n) in counts {
                per_term.entry(t).or_default().push((ordinal, n));
            }
            ordinal += 1;
        }
        covered.push(CoveredObject {
            content_hash: *blake3::hash(object).as_bytes(),
            block_count: blocks.len() as u32,
        });
    }
    if let Some(counts) = &spec.block_counts {
        for (c, n) in covered.iter_mut().zip(counts) {
            c.block_count = *n;
        }
    }
    if let Some(hashes) = &spec.hashes {
        for (c, h) in covered.iter_mut().zip(hashes) {
            c.content_hash = *h;
        }
    }
    for i in 0..spec.phantoms {
        covered.push(CoveredObject {
            content_hash: *blake3::hash(format!("phantom-{i}").as_bytes()).as_bytes(),
            block_count: 1,
        });
        ordinal += 1;
    }
    let total_blocks = ordinal;
    let terms: Vec<IndexedTerm> = per_term
        .into_iter()
        .filter(|(t, pairs)| {
            !spec.exclude.contains(t) && (pairs.len() as u64) * CI_DIVISOR > total_blocks
        })
        .map(|(term, pairs)| IndexedTerm {
            df: pairs.len() as u64,
            rows_total: pairs.iter().map(|(_, n)| n).sum(),
            counts: CountStream::from_counts(pairs).expect("counts"),
            term,
        })
        .collect();
    let output = CountIndexOutput {
        total_blocks,
        terms,
        stats: CountIndexStats {
            tokenizer: spec.tokenizer,
            share_bytes: 0,
            evictions: 0,
            room_refusals: 0,
            filter_refusals: 0,
            peak_accounted_bytes: 0,
            merge_peak_bytes: 0,
            merge_dropped: 0,
            passing_terms: 0,
        },
        abandoned: None,
    };
    let encoded = didx::encode_count_index(
        binding,
        &covered,
        &output,
        &CountIndexMeta {
            builder_budget_bytes: 0,
            builder_id: "count-index-read-test".into(),
        },
    )
    .expect("encode");
    match spec.grammar_version {
        Some(version) => restamp_grammar_version(encoded.bytes, version),
        None => encoded,
    }
}

/// `bytes` with META's grammar version replaced by `version`, and the META
/// entry's crc32c, the prefix's `dir_crc32c` and the object's BLAKE3
/// recomputed. The header crc32c covers prefix bytes 0..16 and the header,
/// neither of which changes.
fn restamp_grammar_version(mut bytes: Vec<u8>, version: u16) -> didx::EncodedCountIndex {
    let le_u32 = |b: &[u8], at: usize| u32::from_le_bytes(b[at..at + 4].try_into().unwrap());
    let le_u64 = |b: &[u8], at: usize| u64::from_le_bytes(b[at..at + 8].try_into().unwrap());
    let trailer = bytes.len() - didx::TRAILER_LEN;
    let prefix = le_u64(&bytes, trailer) as usize;
    let header_len = le_u32(&bytes, prefix + 8) as usize;
    let dir_len = le_u32(&bytes, prefix + 12) as usize;
    let dir = prefix + didx::PREFIX_LEN + header_len;
    assert_eq!(dir + dir_len, trailer);
    let entry = (dir..trailer)
        .step_by(didx::DIR_ENTRY_LEN)
        .find(|&e| bytes[e] == didx::section_kind::META)
        .expect("META entry");
    let meta = le_u64(&bytes, entry + 1) as usize;
    let meta_len = le_u64(&bytes, entry + 9) as usize;
    bytes[meta..meta + 2].copy_from_slice(&version.to_le_bytes());
    let meta_crc = crc32c::crc32c(&bytes[meta..meta + meta_len]);
    bytes[entry + 17..entry + 21].copy_from_slice(&meta_crc.to_le_bytes());
    let dir_crc = crc32c::crc32c(&bytes[dir..trailer]);
    bytes[prefix + 20..prefix + 24].copy_from_slice(&dir_crc.to_le_bytes());
    didx::EncodedCountIndex {
        blake3: *blake3::hash(&bytes).as_bytes(),
        bytes,
    }
}

fn binding(hour: u32, input_set_hash: [u8; 32]) -> CountIndexBinding {
    CountIndexBinding {
        tenant_hash: TENANT.0,
        signal: signal::to_proto(Signal::Logs) as u32,
        shard: 0,
        ingest_hour: hour,
        input_set_hash,
    }
}

fn cidx_key(hour: u32, input_set_hash: &[u8; 32], blake3: &[u8; 32]) -> String {
    didx::cidx_key(
        &TENANT.0,
        Signal::Logs.key_prefix(),
        0,
        hour,
        input_set_hash,
        blake3,
    )
    .expect("cidx key")
}

/// An index written to the store and the reference a record carries.
struct Written {
    key: String,
    bytes: Vec<u8>,
    reference: CountIndexRef,
}

async fn write_index(
    store: &MemoryStore,
    hour: u32,
    input_set_hash: [u8; 32],
    objects: &[Vec<u8>],
    spec: &IndexSpec,
) -> Written {
    let listed = spec.listed.as_deref().unwrap_or(objects);
    let encoded = build_index(&binding(hour, input_set_hash), listed, spec);
    let key = cidx_key(hour, &input_set_hash, &encoded.blake3);
    store
        .put(
            &key,
            Bytes::from(encoded.bytes.clone()),
            PutOptions::default(),
        )
        .await
        .expect("put index");
    Written {
        key,
        reference: CountIndexRef {
            kind: u32::from(didx::COUNT_INDEX_KIND),
            container_version: u32::from(didx::CONTAINER_VERSION_1),
            blake3: encoded.blake3.to_vec(),
            size: encoded.bytes.len() as u64,
        },
        bytes: encoded.bytes,
    }
}

/// Publishes an L0 logs object of `rows` and its commit record.
async fn publish_l0(
    store: &MemoryStore,
    seq: u64,
    hour: u32,
    created_unix_ns: i64,
    rows: &[Row],
) -> CommitRecord {
    let bytes = rlog(rows, 3);
    let min = rows.iter().map(|r| r.ts).min().expect("rows");
    let max = rows.iter().map(|r| r.ts).max().expect("rows");
    let record = record::build(NewCommitRecord {
        tenant_hash: TENANT,
        signal: Signal::Logs,
        shard: 0,
        writer_id: Uuid::from_u128(u128::from(seq) + 1),
        writer_epoch: 1,
        writer_seq: seq,
        object_size: bytes.len() as u64,
        content_hash: *blake3::hash(&bytes).as_bytes(),
        sample_count: rows.len() as u64,
        series_count: 1,
        min_event_ts_ns: min,
        max_event_ts_ns: max,
        min_ingest_ts_ns: min,
        max_ingest_ts_ns: max,
        segment_format_version: u32::from(ravel_logseg::footer::VERSION),
        created_unix_ns,
        ingest_hour_bucket: hour,
    })
    .expect("commit record");
    let data_key = keys::reconstruct_data_key(&record).expect("data key");
    publish::put_data_object(store, &data_key, Bytes::from(bytes))
        .await
        .expect("put data object");
    publish::publish(store, &record, &RetryPolicy::default())
        .await
        .expect("publish");
    record
}

fn input_ids(inputs: &[&CommitRecord]) -> Vec<CompactionInputIdentity> {
    let mut ids: Vec<CompactionInputIdentity> = inputs
        .iter()
        .map(|r| CompactionInputIdentity {
            writer_id: r.writer_id.clone(),
            writer_epoch: r.writer_epoch,
            writer_seq: r.writer_seq,
        })
        .collect();
    ids.sort_by(|a, b| {
        (a.writer_id.as_str(), a.writer_epoch, a.writer_seq).cmp(&(
            b.writer_id.as_str(),
            b.writer_epoch,
            b.writer_seq,
        ))
    });
    ids
}

fn part(index: usize, bytes: &[u8], rows: &[Row]) -> CompactionPart {
    CompactionPart {
        part_index: index as u32,
        first_series_id: vec![index as u8; 16],
        last_series_id: vec![index as u8; 16],
        content_hash: blake3::hash(bytes).as_bytes().to_vec(),
        object_size: bytes.len() as u64,
        sample_count: rows.len() as u64,
        series_count: 1,
        run_count: 1,
        min_event_ts_ns: rows.iter().map(|r| r.ts).min().expect("rows"),
        max_event_ts_ns: rows.iter().map(|r| r.ts).max().expect("rows"),
        segment_format_version: u32::from(ravel_logseg::footer::VERSION),
        declared_column_stats: Vec::new(),
    }
}

/// A published output: its parts' bytes and its index, if any.
struct Output {
    parts: Vec<Vec<u8>>,
    index: Option<Written>,
}

/// Publishes a compaction record over `inputs` in (0, `hour`) with one part
/// per entry of `parts`, each cut every `block` records, and an index built
/// by `spec`.
async fn publish_compaction(
    store: &MemoryStore,
    hour: u32,
    inputs: &[&CommitRecord],
    parts: &[Vec<Row>],
    block: usize,
    spec: Option<&IndexSpec>,
) -> Output {
    let objects: Vec<Vec<u8>> = parts.iter().map(|rows| rlog(rows, block)).collect();
    publish_objects(store, hour, inputs, objects, parts, spec, created()).await
}

/// [`publish_compaction`] over parts already encoded as `objects` (one per
/// entry of `parts`, whose rows give each part's record fields), created at
/// `created_unix_ns`.
async fn publish_objects(
    store: &MemoryStore,
    hour: u32,
    inputs: &[&CommitRecord],
    objects: Vec<Vec<u8>>,
    parts: &[Vec<Row>],
    spec: Option<&IndexSpec>,
    created_unix_ns: i64,
) -> Output {
    let ids = input_ids(inputs);
    let input_set_hash = erasure::compute_compaction_input_set_hash(&ids);
    let index = match spec {
        Some(spec) => Some(write_index(store, hour, input_set_hash, &objects, spec).await),
        None => None,
    };
    let mut record = CompactionRecord {
        format_version: 1,
        tenant_hash: TENANT.0.to_vec(),
        signal: signal::to_proto(Signal::Logs).into(),
        shard: 0,
        ingest_hour_bucket: hour,
        level: 1,
        inputs: ids,
        input_set_hash: input_set_hash.to_vec(),
        parts: objects
            .iter()
            .zip(parts)
            .enumerate()
            .map(|(i, (bytes, rows))| part(i, bytes, rows))
            .collect(),
        created_unix_ns,
        superseded_record_key: String::new(),
        count_index: index.as_ref().map(|w| w.reference.clone()),
    };
    record::stamp_compaction_format_version(&mut record);
    for (bytes, p) in objects.iter().zip(&record.parts) {
        let key = keys::reconstruct_l1_part_key(&record, p).expect("part key");
        publish::put_data_object(store, &key, Bytes::from(bytes.clone()))
            .await
            .expect("put part");
    }
    let key = keys::compaction_record_key_for(&record).expect("record key");
    store
        .put(
            &key,
            Bytes::from(record.encode_to_vec()),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("put compaction record");
    Output {
        parts: objects,
        index,
    }
}

/// Publishes an erasure rewrite of `inputs` in (0, `HOUR`) under
/// `request_id`, with one part per entry of `parts` and an index by `spec`.
async fn publish_rewrite(
    store: &MemoryStore,
    inputs: &[&CommitRecord],
    request_id: &str,
    parts: &[Vec<Row>],
    block: usize,
    spec: Option<&IndexSpec>,
) -> Output {
    let ids = input_ids(inputs);
    let request_ids = vec![request_id.to_string()];
    let input_set_hash = erasure::compute_rewrite_input_set_hash(&ids, None, &request_ids);
    let objects: Vec<Vec<u8>> = parts.iter().map(|rows| rlog(rows, block)).collect();
    let index = match spec {
        Some(spec) => Some(write_index(store, HOUR, input_set_hash, &objects, spec).await),
        None => None,
    };
    let mut record = RewriteRecord {
        format_version: 1,
        tenant_hash: TENANT.0.to_vec(),
        signal: signal::to_proto(Signal::Logs) as i32,
        shard: 0,
        ingest_hour_bucket: HOUR,
        inputs: ids,
        input_set_hash: input_set_hash.to_vec(),
        parts: objects
            .iter()
            .zip(parts)
            .enumerate()
            .map(|(i, (bytes, rows))| part(i, bytes, rows))
            .collect(),
        drops: request_ids
            .iter()
            .map(|request_id| RewriteDrop {
                request_id: request_id.clone(),
                dropped_count: 1,
            })
            .collect(),
        created_unix_ns: created() + 2_000,
        superseded_record_key: String::new(),
        count_index: index.as_ref().map(|w| w.reference.clone()),
    };
    erasure::stamp_rewrite_format_version(&mut record);
    for (bytes, p) in objects.iter().zip(&record.parts) {
        let key = keys::reconstruct_rewrite_part_key(&record, p).expect("part key");
        publish::put_data_object(store, &key, Bytes::from(bytes.clone()))
            .await
            .expect("put part");
    }
    let key = keys::rewrite_record_key_for(&record).expect("rewrite key");
    store
        .put(
            &key,
            erasure::encode_rewrite(&record),
            PutOptions::default(),
        )
        .await
        .expect("put rewrite record");
    Output {
        parts: objects,
        index,
    }
}

/// Publishes a `.dreq` for rows whose `user` is `user`, over the event-time
/// window `[start, end)` (`(0, 0)` is windowless). Returns its key.
async fn publish_dreq(
    store: &MemoryStore,
    request_id: &str,
    user: &str,
    window: (i64, i64),
) -> String {
    publish_dreq_on(store, request_id, ("user", user), window).await
}

/// Publishes a `.dreq` for rows whose merged attributes hold `matcher`, over
/// `[start, end)` (`(0, 0)` is windowless). Returns its key.
async fn publish_dreq_on(
    store: &MemoryStore,
    request_id: &str,
    matcher: (&str, &str),
    window: (i64, i64),
) -> String {
    let request = ErasureRequest {
        format_version: 1,
        tenant_hash: TENANT.0.to_vec(),
        signal: signal::to_proto(Signal::Logs) as i32,
        request_id: request_id.to_string(),
        created_unix_ns: created(),
        predicate: vec![ErasurePredicateMatcher {
            key: matcher.0.into(),
            value: matcher.1.into(),
        }],
        window_start_ns: window.0,
        window_end_ns: window.1,
        reason: String::new(),
    };
    let key = keys::erasure_request_key_for(&request).expect("dreq key");
    store
        .put(
            &key,
            erasure::encode_request(&request),
            PutOptions::default(),
        )
        .await
        .expect("put dreq");
    key
}

/// Folds logs through `last_hour`, with one L0 tail object in it whose rows
/// hold no fixture word. Returns the fold's `now`.
async fn fold_through(store: &Arc<MemoryStore>, last_hour: u32, seq: u64) -> i64 {
    let now = now_at_seal(last_hour);
    let base = i64::from(last_hour) * NS_PER_HOUR;
    publish_l0(
        store,
        seq,
        last_hour,
        now - NS_PER_HOUR,
        &[row(base + NS_PER_SEC, "tail row", "t")],
    )
    .await;
    Catalog::new(store.clone(), catalog_config())
        .expect("catalog")
        .fold(&TENANT, Signal::Logs, Uuid::new_v4(), now, &[], None)
        .await
        .expect("fold");
    now
}

fn catalog_config() -> CatalogConfig {
    CatalogConfig {
        shard_count: 1,
        ..CatalogConfig::default()
    }
}

async fn resolve(
    store: &Arc<MemoryStore>,
    range: TimeRange,
    now: i64,
) -> (Snapshot, SnapshotParts) {
    let (snapshot, _origins, parts) = Catalog::new(store.clone(), catalog_config())
        .expect("catalog")
        .resolve_pruned_with_parts(
            &TENANT,
            Signal::Logs,
            range,
            &[],
            now,
            None,
            &QueryAccounting::new(),
        )
        .await
        .expect("resolve");
    (snapshot, parts)
}

fn whole_range(now: i64) -> TimeRange {
    TimeRange {
        start_ns: i64::from(HOUR) * NS_PER_HOUR,
        end_ns: now,
    }
}

/// How a test plans: the fetcher's block-range threshold and suffix probe,
/// and the process-start tokenizer check's result.
#[derive(Clone, Copy)]
struct PlanOpts {
    /// `None` keeps the fetcher's default.
    threshold: Option<u64>,
    tokenizer_ok: bool,
    /// The suffix probe's length; `None` keeps the per-object derivation.
    suffix_len: Option<u64>,
    /// The memory budget the reads reserve through; `None` reserves nothing.
    budget: Option<&'static dyn LeafDecodeBudget>,
    /// The read check run after every completed read; `None` checks nothing.
    read_check: Option<&'static dyn ReadCheck>,
}

/// Every fixture object is far below the default threshold, under which
/// SKIP_IDX is read from a whole-object GET; threshold 0 routes every object
/// ranged.
const RANGED: PlanOpts = PlanOpts {
    threshold: Some(0),
    tokenizer_ok: true,
    suffix_len: None,
    budget: None,
    read_check: None,
};

async fn plan_on(
    store: Arc<dyn ObjectStoreBackend>,
    snapshot: &Snapshot,
    parts: &SnapshotParts,
    word: &str,
    window: TsWindow,
    opts: PlanOpts,
) -> (Result<CountIndexPlan, CountIndexReadError>, PhaseAccounting) {
    let mut fetcher = LogSegmentFetcher::new(store.clone());
    if let Some(threshold) = opts.threshold {
        fetcher = fetcher.with_block_range_threshold(threshold);
    }
    if let Some(n) = opts.suffix_len {
        fetcher = fetcher.with_suffix_len(n);
    }
    let phases = PhaseAccounting::new();
    let token = QueryToken::from_word(word).expect("one token");
    let req = CountIndexRequest {
        store: store.as_ref(),
        fetcher: &fetcher,
        tenant: TENANT,
        snapshot,
        parts,
        token: &token,
        window,
        phases: &phases,
        budget: opts.budget,
        read_check: opts.read_check,
    };
    let plan = if opts.tokenizer_ok {
        plan_count_index_read(&req).await
    } else {
        plan_count_index_read_with_tokenizer_check(&req, false).await
    };
    (plan, phases)
}

async fn plan(
    store: &Arc<MemoryStore>,
    snapshot: &Snapshot,
    parts: &SnapshotParts,
    word: &str,
    window: TsWindow,
) -> (CountIndexPlan, PhaseAccounting) {
    let (plan, phases) = plan_on(store.clone(), snapshot, parts, word, window, RANGED).await;
    (plan.expect("plan"), phases)
}

/// Whether a row at `ts` passes `window`, written out here rather than taken
/// from `TsWindow::contains`, so the reference does not share the reader's
/// bounds code.
fn admits(window: TsWindow, ts: i64) -> bool {
    let lower = match window.lower {
        Bound::Included(l) => l <= ts,
        Bound::Excluded(l) => l < ts,
        Bound::Unbounded => true,
    };
    let upper = match window.upper {
        Bound::Included(u) => ts <= u,
        Bound::Excluded(u) => ts < u,
        Bound::Unbounded => true,
    };
    lower && upper
}

/// Rows of `segment` in `blocks` (all when `None`) inside `window` whose body
/// holds `token`, after the snapshot's pending erasure predicates: the
/// fetcher's per-record pre-filter, then the authoritative merged resource,
/// scope and record view (ADR-0064 decision 2), as every reader applies them.
async fn count_rows(
    store: &MemoryStore,
    snapshot: &Snapshot,
    segment: usize,
    blocks: Option<&[usize]>,
    token: &[u8],
    window: TsWindow,
) -> u64 {
    let predicates = snapshot_pending_erasure_predicates(snapshot);
    let key = &snapshot.segments[segment].data_object_key;
    let object = store
        .get(key, GetRange::Full)
        .await
        .expect("get object")
        .data;
    let mut n = 0u64;
    for (index, mut rows) in blocks_of(&object) {
        if blocks.is_some_and(|b| !b.contains(&index)) {
            continue;
        }
        retain_log_records(&mut rows, &predicates);
        retain_unerased_log_records(&mut rows, &predicates).expect("stream attributes");
        n += rows
            .iter()
            .filter(|r| admits(window, r.ts_ns) && distinct_tokens(&r.body).contains(token))
            .count() as u64;
    }
    n
}

/// The statement's answer through the plan: covered rows, the scan list
/// and the verify list.
async fn execute(
    store: &MemoryStore,
    snapshot: &Snapshot,
    plan: &CountIndexPlan,
    word: &str,
    window: TsWindow,
) -> u64 {
    assert_lists_disjoint(plan);
    let token = QueryToken::from_word(word).expect("one token");
    // The caller's half of the verify contract: an object whose real block
    // count is not the one OBJECTS states voids its output's verify items,
    // and the output is scanned whole instead.
    let mut void = BTreeSet::new();
    for item in &plan.verify {
        let key = &snapshot.segments[item.segment].data_object_key;
        let object = store.get(key, GetRange::Full).await.expect("get").data;
        if blocks_of(&object).len() as u64 != item.listed_blocks {
            void.insert(item.output);
        }
    }
    let scanned_whole: BTreeSet<usize> = plan
        .scan
        .iter()
        .filter(|s| s.blocks == ScanBlocks::All)
        .map(|s| s.segment)
        .collect();
    let mut total = plan.covered_rows;
    for &output in &void {
        assert_eq!(plan.outputs[output].covered_rows, 0);
        for &segment in &plan.outputs[output].segments {
            if !scanned_whole.contains(&segment) {
                total += count_rows(store, snapshot, segment, None, token.as_bytes(), window).await;
            }
        }
    }
    for item in &plan.scan {
        let blocks = match &item.blocks {
            ScanBlocks::All => None,
            ScanBlocks::Blocks(b) => Some(b.as_slice()),
        };
        total += count_rows(
            store,
            snapshot,
            item.segment,
            blocks,
            token.as_bytes(),
            window,
        )
        .await;
    }
    for item in plan.verify.iter().filter(|v| !void.contains(&v.output)) {
        total += count_rows(
            store,
            snapshot,
            item.segment,
            Some(&item.blocks),
            token.as_bytes(),
            window,
        )
        .await;
    }
    total
}

/// The reference: every served segment, every block.
async fn full_scan(store: &MemoryStore, snapshot: &Snapshot, word: &str, window: TsWindow) -> u64 {
    let token = QueryToken::from_word(word).expect("one token");
    let mut total = 0;
    for i in 0..snapshot.segments.len() {
        total += count_rows(store, snapshot, i, None, token.as_bytes(), window).await;
    }
    total
}

/// Each segment is on the scan list at most once, on the verify list at
/// most once, and never on both; listed blocks are ascending and distinct.
fn assert_lists_disjoint(plan: &CountIndexPlan) {
    let scanned: Vec<usize> = plan.scan.iter().map(|s| s.segment).collect();
    let verified: Vec<usize> = plan.verify.iter().map(|v| v.segment).collect();
    let scanned_set: BTreeSet<usize> = scanned.iter().copied().collect();
    let verified_set: BTreeSet<usize> = verified.iter().copied().collect();
    assert_eq!(
        scanned.len(),
        scanned_set.len(),
        "a segment scanned twice: {plan:?}"
    );
    assert_eq!(
        verified.len(),
        verified_set.len(),
        "a segment verified twice: {plan:?}"
    );
    assert!(
        scanned_set.is_disjoint(&verified_set),
        "a segment both scanned and verified: {plan:?}"
    );
    for blocks in plan
        .scan
        .iter()
        .filter_map(|s| match &s.blocks {
            ScanBlocks::Blocks(b) => Some(b),
            ScanBlocks::All => None,
        })
        .chain(plan.verify.iter().map(|v| &v.blocks))
    {
        assert!(blocks.windows(2).all(|w| w[0] < w[1]), "{plan:?}");
    }
}

fn segment_of(snapshot: &Snapshot, object: &[u8]) -> usize {
    let hash = *blake3::hash(object).as_bytes();
    snapshot
        .segments
        .iter()
        .position(|s| s.content_hash == hash)
        .expect("served")
}

fn l1_hashes(snapshot: &Snapshot) -> BTreeSet<[u8; 32]> {
    snapshot
        .segments
        .iter()
        .filter(|s| matches!(s.level, SegmentLevel::L1 { .. }))
        .map(|s| s.content_hash)
        .collect()
}

/// The tail, DICT block and payload byte counts a reader of `index` pays for
/// `word`: `(tail, dict, payload)`; `dict` is 0 when no block can hold the
/// token, and `payload` 0 when the vocabulary lacks it.
fn index_read_sizes(index: &Written, word: &str) -> (u64, u64, u64) {
    let token = QueryToken::from_word(word).expect("one token");
    let size = index.bytes.len() as u64;
    let tail_len = size.min(didx::TAIL_READ_BYTES);
    let tail = &index.bytes[(size - tail_len) as usize..];
    let header = &didx::parse_tail(tail, size, &binding_of(index)).expect("parse");
    let parsed: &ParsedTail = match header {
        TailRead::Parsed(p) => p,
        TailRead::NeedMore(_) => panic!("fixture indexes fit one tail read"),
    };
    let Some(block) = parsed.dict_block_for(token.as_bytes()) else {
        return (tail_len, 0, 0);
    };
    let bytes = &index.bytes[block.range.start as usize..block.range.end as usize];
    let dict = block.range.end - block.range.start;
    match parsed
        .lookup_term(&block, bytes, token.as_bytes())
        .expect("lookup")
    {
        Some(entry) => (tail_len, dict, entry.payload_len),
        None => (tail_len, dict, 0),
    }
}

/// The binding `index` was written under, read back from its key's hour and
/// header.
fn binding_of(index: &Written) -> CountIndexBinding {
    let size = index.bytes.len() as u64;
    let tail_len = size.min(didx::TAIL_READ_BYTES);
    let tail = &index.bytes[(size - tail_len) as usize..];
    // Parse once with the header's own binding: the prefix offset is in the
    // trailer, and the header right after the prefix.
    let prefix_offset =
        u64::from_le_bytes(tail[tail.len() - 16..tail.len() - 8].try_into().unwrap());
    let header_len = u32::from_le_bytes(
        index.bytes[prefix_offset as usize + 8..prefix_offset as usize + 12]
            .try_into()
            .unwrap(),
    ) as usize;
    let start = prefix_offset as usize + didx::PREFIX_LEN;
    let header = ravel_proto::catalog::v1::DerivedIndexHeader::decode(
        &index.bytes[start..start + header_len],
    )
    .expect("header");
    CountIndexBinding {
        tenant_hash: header.tenant_hash.as_slice().try_into().unwrap(),
        signal: header.signal,
        shard: header.shard,
        ingest_hour: header.ingest_hour,
        input_set_hash: header.input_set_hash.as_slice().try_into().unwrap(),
    }
}

fn get_requests(phases: &PhaseAccounting, phase: QueryPhase) -> (u64, u64) {
    let s = phases.snapshot();
    let p = s.phase(phase);
    (
        p.s3_requests(AccountedOp::Get),
        p.s3_bytes(AccountedOp::Get),
    )
}

// ---------------------------------------------------------------------------
// Decision 10's worked query

/// Request id of `E`.
const E: &str = "00000000-0000-4000-8000-000000005255";

struct Worked {
    store: Arc<MemoryStore>,
    input: CommitRecord,
    o: Output,
    dreq: Option<String>,
    now: i64,
}

/// `O` = `P1` (`b0` = r1 r2, `b1` = two rows without `error`) and `P2`
/// (`b2` = r3 and one row without it), index `K` over both; the late L0 `L`
/// holding r4; `E` over `[0 s, 30 s)` of `HOUR` matching r2 only.
fn p1_rows() -> Vec<Row> {
    vec![
        row(at(10), "r1 error", "u1"),
        row(at(11), "r2 error", "u2"),
        row(at(12), "x fine", "u1"),
        row(at(13), "y fine", "u1"),
    ]
}

fn p2_rows() -> Vec<Row> {
    vec![row(at(20), "r3 error", "u1"), row(at(21), "z fine", "u1")]
}

async fn worked(spec: &IndexSpec, dreq: bool) -> Worked {
    let store = Arc::new(MemoryStore::new());
    let input = publish_l0(&store, 1, HOUR, created(), &[row(at(1), "input", "u1")]).await;
    let o = publish_compaction(
        &store,
        HOUR,
        &[&input],
        &[p1_rows(), p2_rows()],
        2,
        Some(spec),
    )
    .await;
    publish_l0(
        &store,
        2,
        HOUR,
        created() + 1_000,
        &[row(at(40), "r4 error", "u4")],
    )
    .await;
    let dreq = if dreq {
        Some(publish_dreq(&store, E, "u2", (at(0), at(30))).await)
    } else {
        None
    };
    let now = fold_through(&store, HOUR + 1, 90).await;
    Worked {
        store,
        input,
        o,
        dreq,
        now,
    }
}

/// Every row of decision 10's table, with the reads each one makes for `O`.
#[tokio::test]
async fn worked_query_variants() {
    let all = TsWindow::UNBOUNDED;

    // As above: erasure_pending, verified via K with three ranged GETs.
    let w = worked(&IndexSpec::valid(), true).await;
    let k = w.o.index.as_ref().expect("K");
    let (snapshot, parts) = resolve(&w.store, whole_range(w.now), w.now).await;
    assert_eq!(snapshot.pending_erasure.len(), 1);
    let (p, phases) = plan(&w.store, &snapshot, &parts, "error", all).await;
    assert_eq!(p.outputs.len(), 1);
    let out = &p.outputs[0];
    assert_eq!(out.outcome, CountIndexOutcome::ErasurePending);
    let (tail, dict, payload) = index_read_sizes(k, "error");
    assert_eq!(tail, k.bytes.len() as u64, "a small index is one tail read");
    assert_eq!(out.index_reads.gets, 3);
    assert_eq!(out.index_reads.bytes, tail + dict + payload);
    assert_eq!(
        get_requests(&phases, QueryPhase::Probe),
        (3, tail + dict + payload)
    );
    assert_eq!(get_requests(&phases, QueryPhase::Plan), (0, 0));
    assert_eq!(p.covered_rows, 0);
    let p1 = segment_of(&snapshot, &w.o.parts[0]);
    let p2 = segment_of(&snapshot, &w.o.parts[1]);
    let verify: Vec<(usize, Vec<usize>)> = p
        .verify
        .iter()
        .map(|v| (v.segment, v.blocks.clone()))
        .collect();
    assert_eq!(
        verify,
        vec![(p1, vec![0]), (p2, vec![0])],
        "bodies of b0 and b2 only"
    );
    assert!(p.scan.iter().all(|s| s.segment != p1 && s.segment != p2));
    assert_eq!(execute(&w.store, &snapshot, &p, "error", all).await, 3);
    assert_eq!(full_scan(&w.store, &snapshot, "error", all).await, 3);
    let expected_l1: BTreeSet<[u8; 32]> =
        w.o.parts
            .iter()
            .map(|b| *blake3::hash(b).as_bytes())
            .collect();
    assert_eq!(l1_hashes(&snapshot), expected_l1);

    // K deleted: missing; the one GET finds nothing.
    w.store.delete(&k.key).await.expect("delete K");
    let (p, _) = plan(&w.store, &snapshot, &parts, "error", all).await;
    assert_eq!(p.outputs[0].outcome, CountIndexOutcome::Missing);
    assert_eq!(p.outputs[0].index_reads.gets, 1);
    assert_eq!(p.outputs[0].index_reads.bytes, 0);
    assert!(p.verify.is_empty());
    assert!(p.scan.iter().any(|s| s.segment == p1) && p.scan.iter().any(|s| s.segment == p2));
    assert_eq!(execute(&w.store, &snapshot, &p, "error", all).await, 3);

    // K's DICT block fails its crc: corrupt, after the tail and the block.
    let mut flipped = k.bytes.clone();
    let parsed =
        match didx::parse_tail(&k.bytes, k.bytes.len() as u64, &binding_of(k)).expect("parse") {
            TailRead::Parsed(p) => p,
            TailRead::NeedMore(_) => unreachable!(),
        };
    let block = parsed.dict_block_for(b"error").expect("block");
    flipped[block.range.start as usize + 1] ^= 0x40;
    w.store
        .put(&k.key, Bytes::from(flipped), PutOptions::default())
        .await
        .expect("put flipped K");
    let (p, _) = plan(&w.store, &snapshot, &parts, "error", all).await;
    assert_eq!(p.outputs[0].outcome, CountIndexOutcome::Corrupt);
    assert!(
        p.outputs[0]
            .detail
            .as_deref()
            .unwrap_or("")
            .contains("DICT"),
        "{:?}",
        p.outputs[0]
    );
    assert_eq!(p.outputs[0].index_reads.gets, 2);
    assert_eq!(p.outputs[0].index_reads.bytes, tail + dict);
    assert_eq!(execute(&w.store, &snapshot, &p, "error", all).await, 3);
    w.store
        .put(&k.key, Bytes::from(k.bytes.clone()), PutOptions::default())
        .await
        .expect("restore K");

    // E's rewrite W published, not yet folded: as the first row.
    let p1_prime: Vec<Row> = p1_rows().into_iter().filter(|r| r.user != "u2").collect();
    let w_out = publish_rewrite(
        &w.store,
        &[&w.input],
        E,
        &[p1_prime, p2_rows()],
        2,
        Some(&IndexSpec::valid()),
    )
    .await;
    let (snapshot_w, parts_w) = resolve(&w.store, whole_range(w.now), w.now).await;
    assert_eq!(l1_hashes(&snapshot_w), expected_l1, "W is not folded");
    let (p, _) = plan(&w.store, &snapshot_w, &parts_w, "error", all).await;
    assert_eq!(p.outputs[0].outcome, CountIndexOutcome::ErasurePending);
    assert_eq!(p.outputs[0].index_reads.gets, 3);
    assert_eq!(p.outputs[0].index_reads.bytes, tail + dict + payload);
    assert_eq!(execute(&w.store, &snapshot_w, &p, "error", all).await, 3);

    // Folded after W: K' valid, E still listed, verified via K'.
    let now2 = fold_through(&w.store, HOUR + 2, 91).await;
    let (snapshot_f, parts_f) = resolve(&w.store, whole_range(now2), now2).await;
    let rewritten: BTreeSet<[u8; 32]> = w_out
        .parts
        .iter()
        .map(|b| *blake3::hash(b).as_bytes())
        .collect();
    assert_eq!(l1_hashes(&snapshot_f), rewritten);
    let k_prime = w_out.index.as_ref().expect("K'");
    let (p, _) = plan(&w.store, &snapshot_f, &parts_f, "error", all).await;
    let out = p.outputs.iter().find(|o| o.ingest_hour == HOUR).expect("O");
    assert_eq!(out.outcome, CountIndexOutcome::ErasurePending);
    let (t2, d2, pl2) = index_read_sizes(k_prime, "error");
    assert_eq!(out.index_reads.gets, 3);
    assert_eq!(out.index_reads.bytes, t2 + d2 + pl2);
    let p1p = segment_of(&snapshot_f, &w_out.parts[0]);
    let p2p = segment_of(&snapshot_f, &w_out.parts[1]);
    let verify: Vec<(usize, Vec<usize>)> = p
        .verify
        .iter()
        .map(|v| (v.segment, v.blocks.clone()))
        .collect();
    // P1' is r1 and x in its first block, y in its second.
    assert_eq!(
        verify,
        vec![(p1p, vec![0]), (p2p, vec![0])],
        "the blocks holding r1 and r3"
    );
    assert_eq!(execute(&w.store, &snapshot_f, &p, "error", all).await, 3);
    assert_eq!(full_scan(&w.store, &snapshot_f, "error", all).await, 3);

    // A second index also lists P1: overlapping for both, nothing read.
    let store = Arc::new(MemoryStore::new());
    let input = publish_l0(&store, 1, HOUR, created(), &[row(at(1), "input", "u1")]).await;
    let other = publish_l0(&store, 3, HOUR, created(), &[row(at(2), "other", "u1")]).await;
    let o = publish_compaction(
        &store,
        HOUR,
        &[&input],
        &[p1_rows(), p2_rows()],
        2,
        Some(&IndexSpec::valid()),
    )
    .await;
    let p3 = vec![row(at(25), "p3 fine", "u1")];
    let listed = vec![o.parts[0].clone(), rlog(&p3, 2)];
    publish_compaction(
        &store,
        HOUR,
        &[&other],
        &[p3],
        2,
        Some(&IndexSpec {
            listed: Some(listed),
            ..IndexSpec::valid()
        }),
    )
    .await;
    publish_l0(
        &store,
        2,
        HOUR,
        created() + 1_000,
        &[row(at(40), "r4 error", "u4")],
    )
    .await;
    publish_dreq(&store, E, "u2", (at(0), at(30))).await;
    let now = fold_through(&store, HOUR + 1, 90).await;
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    let (p, phases) = plan(&store, &snapshot, &parts, "error", all).await;
    assert_eq!(p.outputs.len(), 1);
    assert_eq!(p.outputs[0].outcome, CountIndexOutcome::Overlapping);
    assert_eq!(p.outputs[0].index_reads.gets, 0);
    assert_eq!(get_requests(&phases, QueryPhase::Probe), (0, 0));
    assert_eq!(execute(&store, &snapshot, &p, "error", all).await, 3);

    // Fault: the part header names an index listing P1 and P2 while the
    // entries serve P1' and P2': stale.
    let w = worked(&IndexSpec::valid(), true).await;
    let stale = IndexSpec {
        listed: Some(w.o.parts.clone()),
        ..IndexSpec::valid()
    };
    let p1_prime: Vec<Row> = p1_rows().into_iter().filter(|r| r.user != "u2").collect();
    let w_out = publish_rewrite(
        &w.store,
        &[&w.input],
        E,
        &[p1_prime, p2_rows()],
        2,
        Some(&stale),
    )
    .await;
    let now2 = fold_through(&w.store, HOUR + 2, 91).await;
    let (snapshot, parts) = resolve(&w.store, whole_range(now2), now2).await;
    let (p, _) = plan(&w.store, &snapshot, &parts, "error", all).await;
    let out = p.outputs.iter().find(|o| o.ingest_hour == HOUR).expect("O");
    assert_eq!(out.outcome, CountIndexOutcome::Stale);
    assert_eq!(out.index_reads.gets, 1, "stale is decided from the tail");
    assert_eq!(
        out.index_reads.bytes,
        w_out.index.as_ref().expect("index").bytes.len() as u64
    );
    assert_eq!(execute(&w.store, &snapshot, &p, "error", all).await, 3);

    // K valid, `error` not in its vocabulary: unindexed.
    let w = worked(&IndexSpec::without("error"), true).await;
    let k = w.o.index.as_ref().expect("K");
    let (snapshot, parts) = resolve(&w.store, whole_range(w.now), w.now).await;
    let (p, _) = plan(&w.store, &snapshot, &parts, "error", all).await;
    assert_eq!(p.outputs[0].outcome, CountIndexOutcome::Unindexed);
    let (tail, dict, payload) = index_read_sizes(k, "error");
    assert_eq!(payload, 0);
    assert_eq!(p.outputs[0].index_reads.gets, 1 + u64::from(dict > 0));
    assert_eq!(p.outputs[0].index_reads.bytes, tail + dict);
    assert_eq!(execute(&w.store, &snapshot, &p, "error", all).await, 3);

    // Counter-example, no .dreq: covered from rows_total, K's tail and DICT
    // block only, no body page of O.
    let w = worked(&IndexSpec::valid(), false).await;
    let k = w.o.index.as_ref().expect("K");
    let (snapshot, parts) = resolve(&w.store, whole_range(w.now), w.now).await;
    let (p, phases) = plan(&w.store, &snapshot, &parts, "error", all).await;
    let out = &p.outputs[0];
    assert_eq!(out.outcome, CountIndexOutcome::Covered);
    assert!(out.used_rows_total);
    assert_eq!(out.covered_rows, 3);
    let (tail, dict, _) = index_read_sizes(k, "error");
    assert_eq!(out.index_reads.gets, 2);
    assert_eq!(out.index_reads.bytes, tail + dict);
    assert_eq!(get_requests(&phases, QueryPhase::Plan), (0, 0));
    let p1 = segment_of(&snapshot, &w.o.parts[0]);
    let p2 = segment_of(&snapshot, &w.o.parts[1]);
    assert!(p.scan.iter().all(|s| s.segment != p1 && s.segment != p2));
    assert!(p.verify.is_empty());
    assert_eq!(execute(&w.store, &snapshot, &p, "error", all).await, 4);
    assert_eq!(full_scan(&w.store, &snapshot, "error", all).await, 4);
}

/// An index over 2,000 objects does not fit the 64 KiB tail read: the
/// reader makes exactly one more read, of the range the codec names, before
/// it decides (here `stale`, since the phantom objects are not served).
#[tokio::test]
async fn need_more_costs_one_more_read() {
    let spec = IndexSpec {
        phantoms: 2_000,
        ..IndexSpec::valid()
    };
    let (store, o, now) = one_output(Some(&spec), false).await;
    let k = o.index.as_ref().expect("K");
    let size = k.bytes.len() as u64;
    assert!(size > didx::TAIL_READ_BYTES);
    let tail = &k.bytes[(size - didx::TAIL_READ_BYTES) as usize..];
    let more = match didx::parse_tail(tail, size, &binding_of(k)).expect("parse") {
        TailRead::NeedMore(range) => range,
        TailRead::Parsed(_) => panic!("the fixture must need a second read"),
    };
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    let p = assert_one_reason(&store, &snapshot, &parts, CountIndexOutcome::Stale).await;
    assert_eq!(p.outputs[0].index_reads.gets, 2);
    assert_eq!(
        p.outputs[0].index_reads.bytes,
        didx::TAIL_READ_BYTES + (more.end - more.start)
    );
}

// ---------------------------------------------------------------------------
// One fixture per reason

/// One output of two parts in `HOUR`, indexed by `spec`, folded, no
/// `.dreq` unless `dreq`.
async fn one_output(spec: Option<&IndexSpec>, dreq: bool) -> (Arc<MemoryStore>, Output, i64) {
    let store = Arc::new(MemoryStore::new());
    let input = publish_l0(&store, 1, HOUR, created(), &[row(at(1), "input", "u1")]).await;
    let o = publish_compaction(&store, HOUR, &[&input], &[p1_rows(), p2_rows()], 2, spec).await;
    if dreq {
        publish_dreq(&store, E, "u2", (0, 0)).await;
    }
    let now = fold_through(&store, HOUR + 1, 90).await;
    (store, o, now)
}

async fn assert_one_reason(
    store: &Arc<MemoryStore>,
    snapshot: &Snapshot,
    parts: &SnapshotParts,
    want: CountIndexOutcome,
) -> CountIndexPlan {
    let all = TsWindow::UNBOUNDED;
    let (p, _) = plan(store, snapshot, parts, "error", all).await;
    assert_eq!(p.outputs.len(), 1, "{p:?}");
    assert_eq!(p.outputs[0].outcome, want, "{p:?}");
    for outcome in CountIndexOutcome::ALL {
        assert_eq!(
            p.reasons.get(outcome),
            u64::from(outcome == want),
            "{outcome:?}"
        );
    }
    let reported: Vec<(&str, u64)> = p.reasons.iter().filter(|(_, n)| *n > 0).collect();
    assert_eq!(reported, vec![(want.name(), 1)]);
    assert_eq!(
        execute(store, snapshot, &p, "error", all).await,
        full_scan(store, snapshot, "error", all).await
    );
    p
}

#[tokio::test]
async fn each_outcome_reported() {
    // missing: no reference.
    let (store, _, now) = one_output(None, false).await;
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    assert_one_reason(&store, &snapshot, &parts, CountIndexOutcome::Missing).await;

    // missing: the referenced object is absent.
    let (store, o, now) = one_output(Some(&IndexSpec::valid()), false).await;
    store.delete(&o.index.as_ref().unwrap().key).await.unwrap();
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    assert_one_reason(&store, &snapshot, &parts, CountIndexOutcome::Missing).await;

    // corrupt: a payload byte flipped (covered needs no payload, so window
    // the statement to make it read one).
    let (store, o, now) = one_output(Some(&IndexSpec::valid()), false).await;
    let k = o.index.as_ref().unwrap();
    let mut bytes = k.bytes.clone();
    let parsed = match didx::parse_tail(&bytes, bytes.len() as u64, &binding_of(k)).unwrap() {
        TailRead::Parsed(p) => p,
        TailRead::NeedMore(_) => unreachable!(),
    };
    let block = parsed.dict_block_for(b"error").unwrap();
    let entry = parsed
        .lookup_term(
            &block,
            &bytes[block.range.start as usize..block.range.end as usize],
            b"error",
        )
        .unwrap()
        .unwrap();
    let range = parsed.payload_range(&entry);
    bytes[range.start as usize] ^= 0x01;
    store
        .put(&k.key, Bytes::from(bytes), PutOptions::default())
        .await
        .unwrap();
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    let window = TsWindow {
        lower: Bound::Included(at(10)),
        upper: Bound::Excluded(at(20)),
    };
    let (p, _) = plan(&store, &snapshot, &parts, "error", window).await;
    assert_eq!(p.outputs[0].outcome, CountIndexOutcome::Corrupt);
    assert_eq!(p.reasons.get(CountIndexOutcome::Corrupt), 1);
    assert!(p.outputs[0].detail.as_deref().unwrap().contains("PAYLOAD"));
    assert_eq!(
        execute(&store, &snapshot, &p, "error", window).await,
        full_scan(&store, &snapshot, "error", window).await
    );

    // corrupt: the header's binding disagrees (the index was built for
    // another hour).
    let (store, o, now) = one_output(Some(&IndexSpec::valid()), false).await;
    let k = o.index.as_ref().unwrap();
    let mut wrong = binding_of(k);
    wrong.ingest_hour += 1;
    let rebuilt = build_index(&wrong, &o.parts, &IndexSpec::valid());
    store
        .put(
            &k.key,
            Bytes::from(rebuilt.bytes.clone()),
            PutOptions::default(),
        )
        .await
        .unwrap();
    // The reference's size must still match for the binding to be what
    // fails, so this fixture only runs when the sizes agree.
    assert_eq!(rebuilt.bytes.len(), k.bytes.len());
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    let p = assert_one_reason(&store, &snapshot, &parts, CountIndexOutcome::Corrupt).await;
    assert!(
        p.outputs[0]
            .detail
            .as_deref()
            .unwrap()
            .contains("ingest_hour"),
        "{p:?}"
    );

    // stale: OBJECTS lists another object.
    let spec = IndexSpec {
        listed: Some(vec![rlog(&p1_rows(), 2)]),
        ..IndexSpec::valid()
    };
    let (store, _, now) = one_output(Some(&spec), false).await;
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    assert_one_reason(&store, &snapshot, &parts, CountIndexOutcome::Stale).await;

    // overlapping: two records, two references.
    let store = Arc::new(MemoryStore::new());
    let a = publish_l0(&store, 1, HOUR, created(), &[row(at(1), "a", "u1")]).await;
    let b = publish_l0(&store, 2, HOUR, created(), &[row(at(2), "b", "u1")]).await;
    publish_compaction(
        &store,
        HOUR,
        &[&a],
        &[p1_rows()],
        2,
        Some(&IndexSpec::valid()),
    )
    .await;
    publish_compaction(
        &store,
        HOUR,
        &[&b],
        &[p2_rows()],
        2,
        Some(&IndexSpec::valid()),
    )
    .await;
    let now = fold_through(&store, HOUR + 1, 90).await;
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    assert_one_reason(&store, &snapshot, &parts, CountIndexOutcome::Overlapping).await;

    // incompatible: stamped under another tokenizer identifier.
    let spec = IndexSpec {
        tokenizer: TokenizerId {
            rules: TOKENIZER_ID.rules + 1,
            ..TOKENIZER_ID
        },
        ..IndexSpec::valid()
    };
    let (store, _, now) = one_output(Some(&spec), false).await;
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    let p = assert_one_reason(&store, &snapshot, &parts, CountIndexOutcome::Incompatible).await;
    assert!(
        p.outputs[0]
            .detail
            .as_deref()
            .unwrap()
            .contains("tokenizer"),
        "{p:?}"
    );

    // unindexed.
    let (store, _, now) = one_output(Some(&IndexSpec::without("error")), false).await;
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    assert_one_reason(&store, &snapshot, &parts, CountIndexOutcome::Unindexed).await;

    // erasure_pending.
    let (store, _, now) = one_output(Some(&IndexSpec::valid()), true).await;
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    assert_one_reason(&store, &snapshot, &parts, CountIndexOutcome::ErasurePending).await;

    // covered.
    let (store, _, now) = one_output(Some(&IndexSpec::valid()), false).await;
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    let p = assert_one_reason(&store, &snapshot, &parts, CountIndexOutcome::Covered).await;
    assert_eq!(p.covered_rows, 3);

    // not_collected: the hour is above the watermark, served from a listing.
    let store = Arc::new(MemoryStore::new());
    let input = publish_l0(&store, 1, HOUR, created(), &[row(at(1), "input", "u1")]).await;
    publish_compaction(
        &store,
        HOUR,
        &[&input],
        &[p1_rows(), p2_rows()],
        2,
        Some(&IndexSpec::valid()),
    )
    .await;
    let now = now_at_seal(HOUR + 1);
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    let p = assert_one_reason(&store, &snapshot, &parts, CountIndexOutcome::NotCollected).await;
    assert_eq!(p.outputs[0].index_reads.gets, 0);
}

/// Decision 9: a `.cidx` whose META grammar version is one above the one this
/// build reads, every checksum valid, is `incompatible`, not `corrupt`; every
/// served part of its output is scanned whole and the total is the full
/// scan's. The index is larger than the tail read (2,000 phantom objects in
/// OBJECTS), and the refusal comes from that one read: the grammar version
/// sits in META, which the tail holds, and the codec checks it before it asks
/// for OBJECTS.
#[tokio::test]
async fn unknown_grammar_is_incompatible() {
    let unknown = didx::COUNT_INDEX_GRAMMAR_VERSION + 1;
    let spec = IndexSpec {
        phantoms: 2_000,
        grammar_version: Some(unknown),
        ..IndexSpec::valid()
    };
    let (store, o, now) = one_output(Some(&spec), false).await;
    let k = o.index.as_ref().expect("K");
    let size = k.bytes.len() as u64;
    assert!(size > didx::TAIL_READ_BYTES, "{size}");

    // The fixture is what it claims: the same object read whole, under its
    // own binding, is refused for its grammar version and nothing else, and
    // the encoder's own bytes with the grammar version put back parse.
    match didx::parse_tail(&k.bytes, size, &binding_of(k)) {
        Err(didx::DidxError::Incompatible {
            what: didx::Unsupported::GrammarVersion,
            found,
        }) => assert_eq!(found, unknown.to_string()),
        other => panic!("{other:?}"),
    }
    let restored = restamp_grammar_version(k.bytes.clone(), didx::COUNT_INDEX_GRAMMAR_VERSION);
    assert!(didx::parse_tail(&restored.bytes, size, &binding_of(k)).is_ok());

    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    let all = TsWindow::UNBOUNDED;
    let (p, phases) = plan(&store, &snapshot, &parts, "error", all).await;
    // The same plan through the one-reason helper: one output, reason
    // `incompatible` alone, and the plan's total equal to a full scan.
    let checked =
        assert_one_reason(&store, &snapshot, &parts, CountIndexOutcome::Incompatible).await;
    assert_eq!(checked, p);
    let out = &p.outputs[0];
    assert_eq!(
        out.detail.as_deref(),
        Some(format!("incompatible derived index: grammar version {unknown}").as_str())
    );

    // Every served part of the output is scanned whole, nothing is counted
    // from the index, and nothing is verified. The output is the snapshot's
    // only one, so the scan list is every served segment (the rest are
    // outside any output), each whole.
    let mut served: Vec<usize> = o.parts.iter().map(|b| segment_of(&snapshot, b)).collect();
    served.sort_unstable();
    assert_eq!(out.segments, served);
    let scanned: Vec<(usize, ScanBlocks)> = p
        .scan
        .iter()
        .map(|s| (s.segment, s.blocks.clone()))
        .collect();
    let want_scan: Vec<(usize, ScanBlocks)> = (0..snapshot.segments.len())
        .map(|s| (s, ScanBlocks::All))
        .collect();
    assert_eq!(scanned, want_scan);
    assert!(
        served
            .iter()
            .all(|s| p.scan.iter().any(|i| i.segment == *s))
    );
    assert_eq!(p.covered_rows, 0);
    assert_eq!(out.covered_rows, 0);
    assert!(!out.used_rows_total);
    assert!(p.verify.is_empty());
    assert_lists_disjoint(&p);
    let total = execute(&store, &snapshot, &p, "error", all).await;
    let reference = full_scan(&store, &snapshot, "error", all).await;
    assert_eq!(total, reference);
    assert_eq!(reference, 3);

    // One read, the 64 KiB tail, smaller than the object: no NeedMore for
    // OBJECTS, no DICT block, no payload, no SKIP_IDX.
    assert_eq!(out.index_reads.gets, 1);
    assert_eq!(out.index_reads.bytes, didx::TAIL_READ_BYTES);
    assert!(out.index_reads.bytes < size);
    assert_eq!(out.skip_idx_reads.gets, 0);
    assert_eq!(out.skip_idx_reads.bytes, 0);
    assert_eq!(
        get_requests(&phases, QueryPhase::Probe),
        (1, didx::TAIL_READ_BYTES)
    );
}

// ---------------------------------------------------------------------------
// Windows

/// `A` = 9 rows over three blocks at 10..=18 s, every row holding `error`;
/// `B` = 3 rows at 100..=102 s; `C` = 3 rows at 200..=202 s.
fn window_parts() -> Vec<Vec<Row>> {
    let a = (0..9).map(|i| row(at(10 + i), "error a", "u1")).collect();
    let b = (0..3).map(|i| row(at(100 + i), "error b", "u1")).collect();
    let c = (0..3).map(|i| row(at(200 + i), "error c", "u1")).collect();
    vec![a, b, c]
}

async fn window_output(spec: &IndexSpec) -> (Arc<MemoryStore>, Output, i64) {
    let store = Arc::new(MemoryStore::new());
    let input = publish_l0(&store, 1, HOUR, created(), &[row(at(1), "input", "u1")]).await;
    let o = publish_compaction(&store, HOUR, &[&input], &window_parts(), 3, Some(spec)).await;
    let now = fold_through(&store, HOUR + 1, 90).await;
    (store, o, now)
}

/// A window `(13 s, 150 s]` straddles A (block 0 at 10..=12 s is outside,
/// block 1 at 13..=15 s is an edge block, block 2 at 16..=18 s is inside),
/// holds B whole and misses C: B and A's block 2 are counted, A's block 1
/// is scanned, and nothing else is read.
#[tokio::test]
async fn straddling_object_uses_block_bounds() {
    let (store, o, now) = window_output(&IndexSpec::valid()).await;
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    let window = TsWindow {
        lower: Bound::Excluded(at(13)),
        upper: Bound::Included(at(150)),
    };
    let (p, phases) = plan(&store, &snapshot, &parts, "error", window).await;
    let out = &p.outputs[0];
    assert_eq!(out.outcome, CountIndexOutcome::Covered);
    assert!(!out.used_rows_total);
    assert_eq!(out.covered_rows, 3 + 3, "A's block 2 and B");
    let a = segment_of(&snapshot, &o.parts[0]);
    let b = segment_of(&snapshot, &o.parts[1]);
    let c = segment_of(&snapshot, &o.parts[2]);
    let edge: Vec<_> = p.scan.iter().filter(|s| s.segment == a).collect();
    assert_eq!(edge.len(), 1);
    assert_eq!(edge[0].blocks, ScanBlocks::Blocks(vec![1]));
    assert!(p.scan.iter().all(|s| s.segment != b && s.segment != c));
    assert_eq!(out.index_reads.gets, 3, "tail, DICT block, payload");
    assert!(
        out.skip_idx_reads.gets >= 1,
        "A's SKIP_IDX is read: {out:?}"
    );
    assert_eq!(
        get_requests(&phases, QueryPhase::Plan),
        (out.skip_idx_reads.gets, out.skip_idx_reads.bytes)
    );
    assert_eq!(
        execute(&store, &snapshot, &p, "error", window).await,
        2 + 3 + 3
    );
    assert_eq!(full_scan(&store, &snapshot, "error", window).await, 8);

    // A resolve whose range prunes C leaves the group unpruned for validity:
    // still covered, and C adds nothing either way.
    let narrow = TimeRange {
        start_ns: at(0),
        end_ns: at(150),
    };
    let (snapshot, parts) = resolve(&store, narrow, now).await;
    assert!(
        snapshot
            .segments
            .iter()
            .all(|s| s.content_hash != *blake3::hash(&o.parts[2]).as_bytes())
    );
    let (p, _) = plan(&store, &snapshot, &parts, "error", window).await;
    assert_eq!(p.outputs[0].outcome, CountIndexOutcome::Covered);
    assert_eq!(execute(&store, &snapshot, &p, "error", window).await, 8);
}

/// OBJECTS gives A two blocks and B two, where A has three and B one: the
/// straddling A's SKIP_IDX disagrees, and the output scans as corrupt. At
/// the default threshold A is read whole for its SKIP_IDX and at threshold
/// 0 ranged; both must refuse. Skipping the check for an object at or below
/// the threshold counts B from A's last ordinal and answers 11 here.
#[tokio::test]
async fn skip_idx_block_count_mismatch_is_corrupt() {
    let spec = IndexSpec {
        block_counts: Some(vec![2, 2, 1]),
        ..IndexSpec::valid()
    };
    let (store, o, now) = window_output(&spec).await;
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    let a = segment_of(&snapshot, &o.parts[0]);
    let default_threshold = LogSegmentFetcher::new(store.clone() as Arc<dyn ObjectStoreBackend>)
        .block_range_threshold();
    assert!(snapshot.segments[a].object_size <= default_threshold);
    for threshold in [None, Some(0)] {
        let opts = PlanOpts {
            threshold,
            ..RANGED
        };
        let (p, phases) =
            plan_on(store.clone(), &snapshot, &parts, "error", straddle(), opts).await;
        let p = p.expect("plan");
        let out = &p.outputs[0];
        assert_eq!(
            out.outcome,
            CountIndexOutcome::Corrupt,
            "{threshold:?} {p:?}"
        );
        assert!(
            out.detail.as_deref().unwrap_or("").contains("SKIP_IDX"),
            "{threshold:?} {out:?}"
        );
        assert_eq!(p.covered_rows, 0);
        assert!(p.scan.iter().all(|s| s.blocks == ScanBlocks::All));
        assert!(out.skip_idx_reads.gets >= 1, "{threshold:?} {out:?}");
        assert_eq!(
            get_requests(&phases, QueryPhase::Plan),
            (out.skip_idx_reads.gets, out.skip_idx_reads.bytes)
        );
        assert_eq!(execute(&store, &snapshot, &p, "error", straddle()).await, 8);
    }
    assert_eq!(full_scan(&store, &snapshot, "error", straddle()).await, 8);
}

/// Every edge block holds matches; the counted blocks and the scanned ones
/// partition the window, so the plan's answer equals the scan's and the
/// covered count is exactly the inside blocks' rows.
#[tokio::test]
async fn no_block_counted_twice() {
    let (store, o, now) = window_output(&IndexSpec::valid()).await;
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    // Edges in A's block 0 (10..=12 s) and B (100..=102 s).
    let window = TsWindow {
        lower: Bound::Included(at(11)),
        upper: Bound::Excluded(at(101)),
    };
    let (p, _) = plan(&store, &snapshot, &parts, "error", window).await;
    assert_eq!(p.outputs[0].outcome, CountIndexOutcome::Covered);
    let a = segment_of(&snapshot, &o.parts[0]);
    let b = segment_of(&snapshot, &o.parts[1]);
    let scanned: BTreeMap<usize, ScanBlocks> = p
        .scan
        .iter()
        .map(|s| (s.segment, s.blocks.clone()))
        .collect();
    assert_eq!(scanned.get(&a), Some(&ScanBlocks::Blocks(vec![0])));
    assert_eq!(scanned.get(&b), Some(&ScanBlocks::Blocks(vec![0])));
    assert_eq!(p.covered_rows, 6, "A's blocks 1 and 2 only");
    // 11 and 12 s of A's block 0, all of A's blocks 1 and 2, 100 s of B.
    assert_eq!(
        execute(&store, &snapshot, &p, "error", window).await,
        2 + 6 + 1
    );
    assert_eq!(full_scan(&store, &snapshot, "error", window).await, 9);
}

// ---------------------------------------------------------------------------
// Pending erasure

/// Two outputs, one per hour: `HOUR` at 10..=21 s and `HOUR + 1` at
/// 10..=21 s of its own hour, each indexed.
async fn two_outputs(dreq: Option<(i64, i64)>) -> (Arc<MemoryStore>, i64) {
    let store = Arc::new(MemoryStore::new());
    let a = publish_l0(&store, 1, HOUR, created(), &[row(at(1), "input", "u1")]).await;
    publish_compaction(
        &store,
        HOUR,
        &[&a],
        &[p1_rows(), p2_rows()],
        2,
        Some(&IndexSpec::valid()),
    )
    .await;
    let next = |rows: Vec<Row>| -> Vec<Row> {
        rows.into_iter()
            .map(|r| Row {
                ts: r.ts + NS_PER_HOUR,
                ..r
            })
            .collect()
    };
    let b = publish_l0(
        &store,
        2,
        HOUR + 1,
        created() + NS_PER_HOUR,
        &[row(at(1) + NS_PER_HOUR, "input", "u1")],
    )
    .await;
    publish_compaction(
        &store,
        HOUR + 1,
        &[&b],
        &[next(p1_rows()), next(p2_rows())],
        2,
        Some(&IndexSpec::valid()),
    )
    .await;
    if let Some(window) = dreq {
        publish_dreq(&store, E, "u2", window).await;
    }
    let now = fold_through(&store, HOUR + 2, 90).await;
    (store, now)
}

async fn outcomes(store: &Arc<MemoryStore>, now: i64) -> Vec<(u32, CountIndexOutcome)> {
    let all = TsWindow::UNBOUNDED;
    let (snapshot, parts) = resolve(store, whole_range(now), now).await;
    let (p, _) = plan(store, &snapshot, &parts, "error", all).await;
    assert_eq!(
        execute(store, &snapshot, &p, "error", all).await,
        full_scan(store, &snapshot, "error", all).await
    );
    p.outputs
        .iter()
        .map(|o| (o.ingest_hour, o.outcome))
        .collect()
}

/// The read check runs after every completed `.cidx` read: admitting, it
/// sees each of them; refusing after the `n`-th, the plan fails with
/// `Refused` and the store saw at most `n` plus `READ_CONCURRENCY` reads,
/// so no output starts reading after the refusal.
#[tokio::test]
async fn read_check_stops_the_plan() {
    use ravel_query::count_index_read::{READ_CONCURRENCY, ReadRefused};
    use std::sync::atomic::{AtomicU64, Ordering};

    let (store, now) = two_outputs(None).await;
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    let window = TsWindow {
        lower: Bound::Included(at(10)),
        upper: Bound::Included(at(20) + NS_PER_HOUR),
    };

    static SEEN: AtomicU64 = AtomicU64::new(0);
    fn admit() -> Result<(), ReadRefused> {
        SEEN.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
    let opts = PlanOpts {
        read_check: Some(&admit),
        ..RANGED
    };
    let (p, phases) = plan_on(store.clone(), &snapshot, &parts, "error", window, opts).await;
    let p = p.expect("plan");
    let (index_gets, _) = get_requests(&phases, QueryPhase::Probe);
    let (skip_gets, _) = get_requests(&phases, QueryPhase::Plan);
    assert!(index_gets >= 4, "both outputs read a tail and more: {p:?}");
    assert!(skip_gets >= 1, "a straddling object's SKIP_IDX: {p:?}");
    assert_eq!(SEEN.load(Ordering::Relaxed), index_gets + skip_gets);

    static CALLS: AtomicU64 = AtomicU64::new(0);
    fn refuse_first() -> Result<(), ReadRefused> {
        CALLS.fetch_add(1, Ordering::Relaxed);
        Err(ReadRefused)
    }
    let opts = PlanOpts {
        read_check: Some(&refuse_first),
        ..RANGED
    };
    let (p, phases) = plan_on(store.clone(), &snapshot, &parts, "error", window, opts).await;
    assert!(matches!(p, Err(CountIndexReadError::Refused)), "{p:?}");
    let gets =
        get_requests(&phases, QueryPhase::Probe).0 + get_requests(&phases, QueryPhase::Plan).0;
    assert!(gets >= 1);
    assert!(gets <= 1 + READ_CONCURRENCY as u64, "{gets}");
    assert!(gets < SEEN.load(Ordering::Relaxed), "{gets}");
    assert_eq!(CALLS.load(Ordering::Relaxed), gets);
}

#[tokio::test]
async fn windowless_dreq_refuses_every_output() {
    let (store, now) = two_outputs(Some((0, 0))).await;
    assert_eq!(
        outcomes(&store, now).await,
        vec![
            (HOUR, CountIndexOutcome::ErasurePending),
            (HOUR + 1, CountIndexOutcome::ErasurePending)
        ]
    );
}

/// A window over `HOUR`'s rows refuses that output only.
#[tokio::test]
async fn shortcut_refused_under_overlapping_dreq() {
    let (store, now) = two_outputs(Some((at(0), at(30)))).await;
    assert_eq!(
        outcomes(&store, now).await,
        vec![
            (HOUR, CountIndexOutcome::ErasurePending),
            (HOUR + 1, CountIndexOutcome::Covered)
        ]
    );
    // The bound is the output's last row: a window starting at it overlaps,
    // one starting just after does not.
    let (store, now) = two_outputs(Some((at(21), at(22)))).await;
    assert_eq!(
        outcomes(&store, now).await[0].1,
        CountIndexOutcome::ErasurePending
    );
}

/// A window inside `HOUR` (and its ingest hour) but after the output's last
/// row keeps the shortcut for both outputs.
#[tokio::test]
async fn dreq_outside_bounds_keeps_the_shortcut() {
    let (store, now) = two_outputs(Some((at(22), at(3_000)))).await;
    assert_eq!(
        outcomes(&store, now).await,
        vec![
            (HOUR, CountIndexOutcome::Covered),
            (HOUR + 1, CountIndexOutcome::Covered)
        ]
    );
}

/// Rewrite, fold, reap the `.dreq`: an index still listing the pre-rewrite
/// parts is stale, and the answer is the scan's, without the erased row.
#[tokio::test]
async fn stale_index_rejected_after_dreq_reaped() {
    let w = worked(&IndexSpec::valid(), true).await;
    let p1_prime: Vec<Row> = p1_rows().into_iter().filter(|r| r.user != "u2").collect();
    let old = IndexSpec {
        listed: Some(w.o.parts.clone()),
        ..IndexSpec::valid()
    };
    publish_rewrite(
        &w.store,
        &[&w.input],
        E,
        &[p1_prime, p2_rows()],
        2,
        Some(&old),
    )
    .await;
    let now = fold_through(&w.store, HOUR + 2, 91).await;
    let dreq = w.dreq.as_deref().expect("E");
    w.store.delete(dreq).await.expect("reap the .dreq");
    let (snapshot, parts) = resolve(&w.store, whole_range(now), now).await;
    assert!(snapshot.pending_erasure.is_empty());
    let all = TsWindow::UNBOUNDED;
    let (p, _) = plan(&w.store, &snapshot, &parts, "error", all).await;
    let out = p.outputs.iter().find(|o| o.ingest_hour == HOUR).expect("O");
    assert_eq!(out.outcome, CountIndexOutcome::Stale);
    assert_eq!(p.covered_rows, 0);
    // r1, r3 and the late r4: r2 left with the rewrite.
    assert_eq!(execute(&w.store, &snapshot, &p, "error", all).await, 3);
    assert_eq!(full_scan(&w.store, &snapshot, "error", all).await, 3);
}

// ---------------------------------------------------------------------------
// Block counts, ordinals and bounds

/// `(13 s, 150 s]`: straddles [`window_parts`]' A, holds B, misses C.
fn straddle() -> TsWindow {
    TsWindow {
        lower: Bound::Excluded(at(13)),
        upper: Bound::Included(at(150)),
    }
}

/// One output of `parts` (encoded by `rlog` every 3 records unless
/// `objects` gives the bytes) in `HOUR`, indexed by `spec`, folded, with a
/// windowless `.dreq` for `u2` (no row of `parts`) when `dreq`.
async fn output_of(
    parts: Vec<Vec<Row>>,
    objects: Option<Vec<Vec<u8>>>,
    spec: Option<&IndexSpec>,
    dreq: bool,
) -> (Arc<MemoryStore>, Output, i64) {
    let store = Arc::new(MemoryStore::new());
    let input = publish_l0(&store, 1, HOUR, created(), &[row(at(1), "input", "u1")]).await;
    let objects = objects.unwrap_or_else(|| parts.iter().map(|rows| rlog(rows, 3)).collect());
    let o = publish_objects(&store, HOUR, &[&input], objects, &parts, spec, created()).await;
    if dreq {
        publish_dreq(&store, E, "u2", (0, 0)).await;
    }
    let now = fold_through(&store, HOUR + 1, 90).await;
    (store, o, now)
}

/// Blocks 3, 1, 1 with OBJECTS stating 2, 2, 1, under a windowless `.dreq`:
/// A straddles the window, so the reader reads its SKIP_IDX before choosing
/// the verify list, finds 3 blocks where OBJECTS says 2, and the output
/// scans as corrupt, at the default threshold (A read whole) and at 0 (A
/// read ranged). Choosing the verify list from OBJECTS alone reads A's
/// blocks 0 and 1 and B's block 0 and answers 5.
#[tokio::test]
async fn erasure_straddling_block_count_mismatch_is_corrupt() {
    let spec = IndexSpec {
        block_counts: Some(vec![2, 2, 1]),
        ..IndexSpec::valid()
    };
    let (store, _, now) = output_of(window_parts(), None, Some(&spec), true).await;
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    assert_eq!(snapshot.pending_erasure.len(), 1);
    for threshold in [None, Some(0)] {
        let opts = PlanOpts {
            threshold,
            ..RANGED
        };
        let (p, _) = plan_on(store.clone(), &snapshot, &parts, "error", straddle(), opts).await;
        let p = p.expect("plan");
        let out = &p.outputs[0];
        assert_eq!(
            out.outcome,
            CountIndexOutcome::Corrupt,
            "{threshold:?} {p:?}"
        );
        assert!(
            out.detail.as_deref().unwrap_or("").contains("SKIP_IDX"),
            "{out:?}"
        );
        assert!(p.verify.is_empty());
        assert_eq!(p.covered_rows, 0);
        assert_eq!(execute(&store, &snapshot, &p, "error", straddle()).await, 8);
    }
    assert_eq!(full_scan(&store, &snapshot, "error", straddle()).await, 8);
}

/// The same index with A and B wholly inside `[10 s, 150 s]`: the reader
/// reads no SKIP_IDX, and hands each verify item OBJECTS' block count. A's
/// real 3 against its listed 2 voids the output for the caller, which scans
/// it: 12. Reading the verify items as they stand misses A's block 2 and
/// names a block of B that does not exist: 9.
#[tokio::test]
async fn erasure_inside_block_count_mismatch_is_handed_to_the_caller() {
    let spec = IndexSpec {
        block_counts: Some(vec![2, 2, 1]),
        ..IndexSpec::valid()
    };
    let (store, o, now) = output_of(window_parts(), None, Some(&spec), true).await;
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    let window = TsWindow {
        lower: Bound::Included(at(10)),
        upper: Bound::Included(at(150)),
    };
    let (p, phases) = plan(&store, &snapshot, &parts, "error", window).await;
    let out = &p.outputs[0];
    assert_eq!(out.outcome, CountIndexOutcome::ErasurePending);
    assert_eq!(out.skip_idx_reads.gets, 0);
    assert_eq!(get_requests(&phases, QueryPhase::Plan), (0, 0));
    let a = segment_of(&snapshot, &o.parts[0]);
    let b = segment_of(&snapshot, &o.parts[1]);
    let c = segment_of(&snapshot, &o.parts[2]);
    let mut segments = vec![a, b, c];
    segments.sort_unstable();
    assert_eq!(out.segments, segments);
    let mut want = vec![(a, vec![0, 1], 2, 0), (b, vec![0, 1], 2, 0)];
    want.sort();
    let got: Vec<(usize, Vec<usize>, u64, usize)> = p
        .verify
        .iter()
        .map(|v| (v.segment, v.blocks.clone(), v.listed_blocks, v.output))
        .collect();
    assert_eq!(got, want);
    let mut as_listed = 0;
    for v in &p.verify {
        as_listed += count_rows(
            &store,
            &snapshot,
            v.segment,
            Some(&v.blocks),
            b"error",
            window,
        )
        .await;
    }
    assert_eq!(as_listed, 9);
    assert_eq!(execute(&store, &snapshot, &p, "error", window).await, 12);
    assert_eq!(full_scan(&store, &snapshot, "error", window).await, 12);
}

/// OBJECTS lists C, B, A, the reverse of the record's part order, which is
/// the order the snapshot serves them in; B holds no `error`. `[100 s,
/// 250 s]` holds B and C whole and misses A: the index's ordinals give B 0
/// and C 3. Ordinals laid out in snapshot order would read A's real blocks
/// 1 and 2 for B and C, 6.
#[tokio::test]
async fn ordinals_follow_objects_order() {
    let mut rows = window_parts();
    rows[1] = (0..3).map(|i| row(at(100 + i), "warn b", "u1")).collect();
    let objects: Vec<Vec<u8>> = rows.iter().map(|r| rlog(r, 3)).collect();
    let spec = IndexSpec {
        listed: Some(objects.iter().rev().cloned().collect()),
        ..IndexSpec::valid()
    };
    let (store, o, now) = output_of(rows, Some(objects), Some(&spec), false).await;
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    let a = segment_of(&snapshot, &o.parts[0]);
    let b = segment_of(&snapshot, &o.parts[1]);
    let c = segment_of(&snapshot, &o.parts[2]);
    assert!(a < b && b < c, "the snapshot serves A, B, C in that order");
    let window = TsWindow {
        lower: Bound::Included(at(100)),
        upper: Bound::Included(at(250)),
    };
    let (p, _) = plan(&store, &snapshot, &parts, "error", window).await;
    let out = &p.outputs[0];
    assert_eq!(out.outcome, CountIndexOutcome::Covered);
    assert!(!out.used_rows_total);
    assert_eq!(out.covered_rows, 3);
    assert!(p.scan.iter().all(|s| ![a, b, c].contains(&s.segment)));
    assert_eq!(execute(&store, &snapshot, &p, "error", window).await, 3);
    assert_eq!(full_scan(&store, &snapshot, "error", window).await, 3);
}

/// The window contract, by example: the scan of the statement filters
/// `(13 s, 150 s]`, 8 rows. A reader given no window counts all 15 from
/// `rows_total`. Given `[16 s, 150 s]` where the scan filters `(16 s,
/// 150 s]`, it counts A's block 2 (16 to 18 s) whole, 3 rows, where the
/// scan admits 2.
#[tokio::test]
async fn window_must_be_the_scans_row_filter() {
    let (store, _, now) = window_output(&IndexSpec::valid()).await;
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    let scan_filter = straddle();
    assert_eq!(full_scan(&store, &snapshot, "error", scan_filter).await, 8);
    let (p, _) = plan(&store, &snapshot, &parts, "error", TsWindow::UNBOUNDED).await;
    assert!(p.outputs[0].used_rows_total);
    assert_eq!(
        execute(&store, &snapshot, &p, "error", scan_filter).await,
        15
    );

    let scan_filter = TsWindow {
        lower: Bound::Excluded(at(16)),
        upper: Bound::Included(at(150)),
    };
    let given = TsWindow {
        lower: Bound::Included(at(16)),
        ..scan_filter
    };
    assert_eq!(full_scan(&store, &snapshot, "error", scan_filter).await, 5);
    let (p, _) = plan(&store, &snapshot, &parts, "error", given).await;
    assert_eq!(p.covered_rows, 6);
    assert_eq!(
        execute(&store, &snapshot, &p, "error", scan_filter).await,
        6
    );
    let (p, _) = plan(&store, &snapshot, &parts, "error", scan_filter).await;
    assert_eq!(
        execute(&store, &snapshot, &p, "error", scan_filter).await,
        5
    );
}

/// `object` with SKIP_IDX level-0 entry `block`'s time bounds replaced: the
/// section is rewritten raw before the footer and the footer resealed, so
/// the object is well formed and only that entry is malformed.
fn with_skip_bounds(object: &[u8], block: usize, min_ts: i64, max_ts: i64) -> Vec<u8> {
    use ravel_logseg::footer::{self, COMP_NONE, TRAILER_LEN, kind};
    let mut f = footer::open(object).expect("footer");
    let version = footer::trailer_version(object).expect("version");
    let desc = *f.section(kind::SKIP_IDX).expect("SKIP_IDX");
    let stored = &object[desc.offset as usize..(desc.offset + desc.len) as usize];
    let raw = ravel_logseg::decode_section(stored, &desc, &RlogConfig::default()).expect("decode");
    let mut skip = SkipIndex::decode(&raw, u64::MAX).expect("skip");
    skip.l0[block].min_ts = min_ts;
    skip.l0[block].max_ts = max_ts;
    let raw = skip.encode();
    let trailer = &object[object.len() - TRAILER_LEN..];
    let footer_len = u32::from_le_bytes(trailer[..4].try_into().unwrap()) as usize;
    let mut out = object[..object.len() - TRAILER_LEN - footer_len].to_vec();
    let offset = out.len() as u64;
    out.extend_from_slice(&raw);
    for s in f.sections.iter_mut().filter(|s| s.kind == kind::SKIP_IDX) {
        s.offset = offset;
        s.len = raw.len() as u64;
        s.crc32c = crc32c::crc32c(&raw);
        s.comp = COMP_NONE;
        s.uncomp_len = raw.len() as u64;
    }
    footer::write_footer_and_trailer_versioned(&mut out, &f, version);
    out
}

/// A's block 1 (13 to 15 s) with stored bounds `min_ts > max_ts` has no
/// usable bounds: it is an edge block, scanned, never counted whole or
/// dropped. `(17 s, 14 s)` would pass a containment test that reads the
/// bounds as written (9), `(200 s, 0 s)` a disjointness test that calls an
/// inverted span empty (6); the scan gives 8.
#[tokio::test]
async fn block_without_usable_bounds_is_an_edge_block() {
    for (min, max) in [(at(17), at(14)), (at(200), at(0))] {
        let rows = window_parts();
        let mut objects: Vec<Vec<u8>> = rows.iter().map(|r| rlog(r, 3)).collect();
        objects[0] = with_skip_bounds(&objects[0], 1, min, max);
        let (store, o, now) =
            output_of(rows, Some(objects), Some(&IndexSpec::valid()), false).await;
        let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
        let (p, _) = plan(&store, &snapshot, &parts, "error", straddle()).await;
        assert_eq!(p.outputs[0].outcome, CountIndexOutcome::Covered, "{p:?}");
        let a = segment_of(&snapshot, &o.parts[0]);
        let edge: Vec<&ScanBlocks> = p
            .scan
            .iter()
            .filter(|s| s.segment == a)
            .map(|s| &s.blocks)
            .collect();
        assert_eq!(edge, vec![&ScanBlocks::Blocks(vec![1])], "{min} {max}");
        assert_eq!(p.covered_rows, 6, "A's block 2 and B");
        assert_eq!(execute(&store, &snapshot, &p, "error", straddle()).await, 8);
        assert_eq!(full_scan(&store, &snapshot, "error", straddle()).await, 8);
    }
}

/// Decision 4 (c): the snapshot's level-1 `input_set_hash` for a served
/// part differs from the index header's (which equals the reference's):
/// corrupt, decided from the tail with no DICT read, and scanned.
#[tokio::test]
async fn snapshot_input_set_hash_mismatch_is_corrupt() {
    let (store, o, now) = one_output(Some(&IndexSpec::valid()), false).await;
    let (mut snapshot, parts) = resolve(&store, whole_range(now), now).await;
    let all = TsWindow::UNBOUNDED;
    let (p, _) = plan(&store, &snapshot, &parts, "error", all).await;
    assert_eq!(p.outputs[0].outcome, CountIndexOutcome::Covered);
    let p1 = segment_of(&snapshot, &o.parts[0]);
    let SegmentLevel::L1 { part_index, .. } = snapshot.segments[p1].level else {
        panic!("P1 is a level-1 part");
    };
    snapshot.segments[p1].level = SegmentLevel::L1 {
        input_set_hash: [0x5a; 32],
        part_index,
    };
    let (p, _) = plan(&store, &snapshot, &parts, "error", all).await;
    let out = &p.outputs[0];
    assert_eq!(out.outcome, CountIndexOutcome::Corrupt);
    assert!(
        out.detail
            .as_deref()
            .unwrap_or("")
            .contains("input_set_hash"),
        "{out:?}"
    );
    assert_eq!(out.index_reads.gets, 1);
    assert_eq!(execute(&store, &snapshot, &p, "error", all).await, 3);
    assert_eq!(full_scan(&store, &snapshot, "error", all).await, 3);
}

/// The straddling A's SKIP_IDX is read whatever A's size; the threshold
/// decides only how. At or below it (the default, and a threshold of exactly
/// A's size) the read is one whole-object GET of A charged to the plan
/// phase, whatever the probe length. One byte below A's size routes it
/// ranged: the derived probe holds all of A, so one GET of A's size, and a
/// 64-byte probe makes it three GETs of 367 bytes. Either way A's block 2
/// and B are counted, only A's block 1 is scanned, B and C cost no
/// plan-phase GET, and the index reads are the same three.
#[tokio::test]
async fn straddling_object_skip_idx_read_at_every_size() {
    let (store, o, now) = window_output(&IndexSpec::valid()).await;
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    let a = segment_of(&snapshot, &o.parts[0]);
    let b = segment_of(&snapshot, &o.parts[1]);
    let c = segment_of(&snapshot, &o.parts[2]);
    let a_size = snapshot.segments[a].object_size;
    let fetcher = LogSegmentFetcher::new(store.clone() as Arc<dyn ObjectStoreBackend>);
    assert!(a_size <= fetcher.block_range_threshold());
    // (threshold, probe length, plan-phase GETs, plan-phase bytes).
    let cases = [
        (None, None, 1, a_size),
        (Some(a_size), None, 1, a_size),
        (Some(a_size), Some(64), 1, a_size),
        (Some(a_size - 1), None, 1, a_size),
        (Some(a_size - 1), Some(64), 3, 367),
    ];
    for (threshold, suffix_len, gets, bytes) in cases {
        let opts = PlanOpts {
            threshold,
            suffix_len,
            ..RANGED
        };
        let (p, phases) =
            plan_on(store.clone(), &snapshot, &parts, "error", straddle(), opts).await;
        let p = p.expect("plan");
        let out = &p.outputs[0];
        assert_eq!(out.outcome, CountIndexOutcome::Covered, "{threshold:?}");
        assert_eq!(out.index_reads.gets, 3, "tail, DICT block, payload");
        assert_eq!(
            (out.skip_idx_reads.gets, out.skip_idx_reads.bytes),
            (gets, bytes),
            "{threshold:?} {suffix_len:?} {out:?}"
        );
        assert_eq!(
            get_requests(&phases, QueryPhase::Plan),
            (gets, bytes),
            "{threshold:?}"
        );
        assert_eq!(out.covered_rows, 3 + 3, "A's block 2 and B");
        let edge: Vec<_> = p.scan.iter().filter(|s| s.segment == a).collect();
        assert_eq!(edge.len(), 1, "{threshold:?} {p:?}");
        assert_eq!(edge[0].blocks, ScanBlocks::Blocks(vec![1]));
        assert!(p.scan.iter().all(|s| s.segment != b && s.segment != c));
        assert_eq!(execute(&store, &snapshot, &p, "error", straddle()).await, 8);
    }
    assert_eq!(full_scan(&store, &snapshot, "error", straddle()).await, 8);
}

/// A straddling object whose trailer names a version this build does not
/// read, with bytes that match its content hash, fails the plan as
/// `UnsupportedVersion`, as its scan would, not as corruption: read ranged
/// above the threshold and read whole at or below it.
#[tokio::test]
async fn skip_idx_version_refusal_is_settled() {
    let version = ravel_logseg::footer::SUPPORTED_VERSIONS.newest() + 1;
    assert!(!ravel_logseg::footer::SUPPORTED_VERSIONS.contains(version));
    let rows = window_parts();
    let plain: Vec<Vec<u8>> = rows.iter().map(|r| rlog(r, 3)).collect();
    let mut stamped = plain.clone();
    ravel_logseg::footer::rewrite_trailer_version(&mut stamped[0], version).expect("stamp");
    let spec = IndexSpec {
        listed: Some(plain),
        hashes: Some(
            stamped
                .iter()
                .map(|o| *blake3::hash(o).as_bytes())
                .collect(),
        ),
        ..IndexSpec::valid()
    };
    let (store, _, now) = output_of(rows, Some(stamped.clone()), Some(&spec), false).await;
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    // A probe narrower than A: the refusal comes from bytes that do not hold
    // the whole object, so only the content-hash re-read can settle it.
    let probe = 64;
    assert!(stamped[0].len() as u64 > probe);
    let narrow = PlanOpts {
        suffix_len: Some(probe),
        ..RANGED
    };
    let (p, _) = plan_on(
        store.clone(),
        &snapshot,
        &parts,
        "error",
        straddle(),
        narrow,
    )
    .await;
    let err = p.expect_err("A's version is refused");
    assert!(
        matches!(err, CountIndexReadError::Fetch(LogFetchError::UnsupportedVersion { version: v, .. }) if v == u32::from(version)),
        "{err:?}"
    );

    // At the default threshold A's SKIP_IDX comes from a whole-object read,
    // and the refusal is settled against those bytes.
    let default = PlanOpts {
        threshold: None,
        ..RANGED
    };
    let (p, _) = plan_on(
        store.clone(),
        &snapshot,
        &parts,
        "error",
        straddle(),
        default,
    )
    .await;
    let err = p.expect_err("A's version is refused when read whole");
    assert!(
        matches!(err, CountIndexReadError::Fetch(LogFetchError::UnsupportedVersion { version: v, .. }) if v == u32::from(version)),
        "{err:?}"
    );
}

/// Each read step's GET failing with something other than `NotFound`: an
/// index read makes its output corrupt, with the store's words and the
/// reads made so far; a SKIP_IDX read fails the plan, as the scan of that
/// object would fail.
#[tokio::test]
async fn get_failure_at_each_read_step() {
    use ravel_object_store::fault::{
        FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
    };
    let faulted = |store: &Arc<MemoryStore>, key: &str, nth: Option<u64>| {
        let rule =
            Rule::new(Op::Get, ScriptedFault::Permanent("injected".into())).with_key_contains(key);
        let rule = match nth {
            Some(n) => rule.with_occurrence(Occurrence::Nth(n)),
            None => rule,
        };
        Arc::new(FaultStore::new(
            store.clone(),
            FaultPlan::default().with_rule(rule),
        ))
    };
    let all = TsWindow::UNBOUNDED;
    let p1_only = TsWindow {
        lower: Bound::Included(at(10)),
        upper: Bound::Excluded(at(20)),
    };
    // (step, window, nth GET of the index, reads made)
    for (step, window, nth) in [("tail", all, 1), ("DICT", all, 2), ("payload", p1_only, 3)] {
        let (store, _, now) = one_output(Some(&IndexSpec::valid()), false).await;
        let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
        let fault = faulted(&store, ".cidx", Some(nth));
        let (p, _) = plan_on(fault.clone(), &snapshot, &parts, "error", window, RANGED).await;
        let p = p.expect("an index read decides its output");
        assert_eq!(
            fault.fault_count(Op::Get, FaultKind::Permanent),
            1,
            "{step}"
        );
        let out = &p.outputs[0];
        assert_eq!(out.outcome, CountIndexOutcome::Corrupt, "{step}");
        assert!(
            out.detail.as_deref().unwrap_or("").contains("GET failed"),
            "{step}: {out:?}"
        );
        assert_eq!(out.index_reads.gets, nth, "{step}");
        assert_eq!(
            execute(&store, &snapshot, &p, "error", window).await,
            full_scan(&store, &snapshot, "error", window).await,
            "{step}"
        );
    }

    // The NeedMore read.
    let spec = IndexSpec {
        phantoms: 2_000,
        ..IndexSpec::valid()
    };
    let (store, _, now) = one_output(Some(&spec), false).await;
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    let fault = faulted(&store, ".cidx", Some(2));
    let (p, _) = plan_on(fault.clone(), &snapshot, &parts, "error", all, RANGED).await;
    let p = p.expect("plan");
    assert_eq!(fault.fault_count(Op::Get, FaultKind::Permanent), 1);
    assert_eq!(p.outputs[0].outcome, CountIndexOutcome::Corrupt);
    assert!(
        p.outputs[0]
            .detail
            .as_deref()
            .unwrap_or("")
            .contains("GET failed")
    );
    assert_eq!(p.outputs[0].index_reads.gets, 2);

    // SKIP_IDX of the straddling A.
    let (store, o, now) = window_output(&IndexSpec::valid()).await;
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    let a = &snapshot.segments[segment_of(&snapshot, &o.parts[0])].data_object_key;
    let fault = faulted(&store, a, None);
    let (p, _) = plan_on(
        fault.clone(),
        &snapshot,
        &parts,
        "error",
        straddle(),
        RANGED,
    )
    .await;
    let err = p.expect_err("a failed SKIP_IDX read fails the plan");
    assert!(fault.fault_count(Op::Get, FaultKind::Permanent) >= 1);
    assert!(
        matches!(err, CountIndexReadError::Fetch(LogFetchError::Store { .. })),
        "{err:?}"
    );
}

/// The process-start check finds this build's tokenizer tables differ from
/// `TOKENIZER_ID`: every claimed index is incompatible with no read, and
/// the output is scanned.
#[tokio::test]
async fn tokenizer_mismatch_at_process_start() {
    let (store, o, now) = one_output(Some(&IndexSpec::valid()), false).await;
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    let all = TsWindow::UNBOUNDED;
    let mismatch = PlanOpts {
        tokenizer_ok: false,
        ..RANGED
    };
    let (p, phases) = plan_on(store.clone(), &snapshot, &parts, "error", all, mismatch).await;
    let p = p.expect("plan");
    assert_eq!(p.outputs[0].outcome, CountIndexOutcome::Incompatible);
    assert_eq!(p.outputs[0].index_reads.gets, 0);
    assert_eq!(get_requests(&phases, QueryPhase::Probe), (0, 0));
    for part in &o.parts {
        let s = segment_of(&snapshot, part);
        assert!(
            p.scan
                .iter()
                .any(|i| i.segment == s && i.blocks == ScanBlocks::All)
        );
    }
    assert_eq!(execute(&store, &snapshot, &p, "error", all).await, 3);
}

/// `Place::Forced`: OBJECTS lists P1, P2 and P3, the snapshot serves all
/// three, but P3 does not come from the folded parts (a token-resolved part,
/// added here by hand). P3 is scanned whole and not counted, so `rows_total`
/// is not used and the index counts P1 and P2 only.
#[tokio::test]
async fn forced_object_is_scanned_not_counted() {
    let p3_rows = vec![row(at(25), "p3 error", "u1")];
    let p3 = rlog(&p3_rows, 2);
    let objects = vec![rlog(&p1_rows(), 2), rlog(&p2_rows(), 2), p3.clone()];
    let spec = IndexSpec {
        listed: Some(objects),
        ..IndexSpec::valid()
    };
    let (store, o, now) = one_output(Some(&spec), false).await;
    let (mut snapshot, parts) = resolve(&store, whole_range(now), now).await;
    let p1 = segment_of(&snapshot, &o.parts[0]);
    let key = "t/forced/p3.rlog".to_string();
    store
        .put(&key, Bytes::from(p3.clone()), PutOptions::default())
        .await
        .expect("put P3");
    let mut forced = snapshot.segments[p1].clone();
    forced.data_object_key = key;
    forced.content_hash = *blake3::hash(&p3).as_bytes();
    forced.object_size = p3.len() as u64;
    forced.min_event_ts_ns = at(25);
    forced.max_event_ts_ns = at(25);
    snapshot.segments.push(forced);
    let p3_segment = snapshot.segments.len() - 1;
    let groups = parts.count_index_groups(&snapshot);
    assert_eq!(groups[0].other_hashes, vec![*blake3::hash(&p3).as_bytes()]);

    let all = TsWindow::UNBOUNDED;
    let (p, _) = plan(&store, &snapshot, &parts, "error", all).await;
    let out = &p.outputs[0];
    assert_eq!(out.outcome, CountIndexOutcome::Covered, "{p:?}");
    assert!(!out.used_rows_total);
    assert_eq!(out.covered_rows, 3, "P1 and P2");
    assert!(
        p.scan
            .iter()
            .any(|s| s.segment == p3_segment && s.blocks == ScanBlocks::All)
    );
    assert_eq!(execute(&store, &snapshot, &p, "error", all).await, 4);
    assert_eq!(full_scan(&store, &snapshot, "error", all).await, 4);

    // A window `[10 s, 20 s]` that misses P3 at 25 s: the forced object is
    // wholly outside it and goes on no list. Scanning it anyway would read
    // its object for no row.
    let before_p3 = TsWindow {
        lower: Bound::Included(at(10)),
        upper: Bound::Included(at(20)),
    };
    let (p, _) = plan(&store, &snapshot, &parts, "error", before_p3).await;
    assert_eq!(p.outputs[0].outcome, CountIndexOutcome::Covered, "{p:?}");
    assert!(
        p.scan.iter().all(|s| s.segment != p3_segment),
        "a forced object outside the window is not scanned: {p:?}"
    );
    assert_eq!(execute(&store, &snapshot, &p, "error", before_p3).await, 3);
    assert_eq!(full_scan(&store, &snapshot, "error", before_p3).await, 3);
}

/// Hours of [`many_outputs`]: one indexed output per hour.
const MANY: u32 = 6;

/// One indexed output per hour `HOUR..HOUR + MANY`, each `P1` and `P2`
/// shifted by its hour, and a late L0 in ingest hour `HOUR + 3` whose one
/// row (`late error` at 15 s of `HOUR`) sits inside [`first_hour`]. The
/// snapshot is resolved over every hour, so it serves every output.
async fn many_outputs() -> (Arc<MemoryStore>, Snapshot, SnapshotParts) {
    let store = Arc::new(MemoryStore::new());
    let shift = |rows: Vec<Row>, k: u32| -> Vec<Row> {
        rows.into_iter()
            .map(|r| Row {
                ts: r.ts + i64::from(k) * NS_PER_HOUR,
                ..r
            })
            .collect()
    };
    for k in 0..MANY {
        let hour_created = created() + i64::from(k) * NS_PER_HOUR;
        let input = publish_l0(
            &store,
            u64::from(k) + 1,
            HOUR + k,
            hour_created,
            &[row(at(1) + i64::from(k) * NS_PER_HOUR, "input", "u1")],
        )
        .await;
        publish_compaction(
            &store,
            HOUR + k,
            &[&input],
            &[shift(p1_rows(), k), shift(p2_rows(), k)],
            2,
            Some(&IndexSpec::valid()),
        )
        .await;
    }
    publish_l0(
        &store,
        50,
        HOUR + 3,
        created() + 3 * NS_PER_HOUR + 1_000,
        &[row(at(15), "late error", "u4")],
    )
    .await;
    let now = fold_through(&store, HOUR + MANY, 90).await;
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    (store, snapshot, parts)
}

/// `[10 s, 21 s]` of `HOUR`: every object of the `HOUR` output, and no
/// object of a later hour.
fn first_hour() -> TsWindow {
    TsWindow {
        lower: Bound::Included(at(10)),
        upper: Bound::Included(at(21)),
    }
}

/// An output whose served segments all lie outside the window by their
/// bounds is not part of the statement: no `.cidx` GET, no SKIP_IDX GET, no
/// report. Of six indexed outputs, only `HOUR`'s is read, and the plan's GETs
/// are exactly that output's: the tail and the DICT block, with
/// `rows_total` answering it. The late L0 of `HOUR + 3`, one of the
/// skipped output's hour but none of its objects, still reaches the scan
/// list: r1, r2, r3 counted, `late error` scanned.
#[tokio::test]
async fn outputs_outside_the_window_are_not_read() {
    let (store, snapshot, parts) = many_outputs().await;
    assert_eq!(parts.count_index_groups(&snapshot).len(), MANY as usize);
    let window = first_hour();
    let (p, phases) = plan(&store, &snapshot, &parts, "error", window).await;
    assert_eq!(full_scan(&store, &snapshot, "error", window).await, 4);
    assert_eq!(execute(&store, &snapshot, &p, "error", window).await, 4);
    assert_eq!(p.outputs.len(), 1, "{p:?}");
    let out = &p.outputs[0];
    assert_eq!(out.ingest_hour, HOUR);
    assert_eq!(out.outcome, CountIndexOutcome::Covered);
    assert!(out.used_rows_total, "{p:?}");
    assert_eq!(out.covered_rows, 3);
    assert_eq!(out.index_reads.gets, 2, "tail and DICT: {p:?}");
    assert_eq!(get_requests(&phases, QueryPhase::Probe).0, 2, "{p:?}");
    assert_eq!(get_requests(&phases, QueryPhase::Plan).0, 0, "{p:?}");
    let reported: Vec<(&str, u64)> = p.reasons.iter().filter(|(_, n)| *n > 0).collect();
    assert_eq!(reported, vec![("covered", 1)]);

    let late = snapshot
        .segments
        .iter()
        .position(|s| s.ingest_hour_bucket == HOUR + 3 && s.level == SegmentLevel::L0)
        .expect("the late L0 is served");
    assert_eq!(
        p.scan.iter().map(|s| s.segment).collect::<Vec<_>>(),
        vec![late],
        "{p:?}"
    );
    assert!(p.verify.is_empty());
}

/// A forced level-1 segment of `HOUR + 4` inside the window makes that
/// output part of the statement: it is read, found stale (OBJECTS does not
/// list the forced object), and its forced segment is scanned, while its own
/// out-of-window objects are on no list.
#[tokio::test]
async fn forced_segment_in_the_window_keeps_its_output() {
    let (store, mut snapshot, parts) = many_outputs().await;
    let rows = vec![row(at(16), "forced error", "u1")];
    let object = rlog(&rows, 2);
    let key = "t/forced/many.rlog".to_string();
    store
        .put(&key, Bytes::from(object.clone()), PutOptions::default())
        .await
        .expect("put forced");
    let donor = snapshot
        .segments
        .iter()
        .position(|s| s.ingest_hour_bucket == HOUR + 4 && s.level != SegmentLevel::L0)
        .expect("an L1 segment of HOUR + 4");
    let mut forced = snapshot.segments[donor].clone();
    forced.data_object_key = key;
    forced.content_hash = *blake3::hash(&object).as_bytes();
    forced.object_size = object.len() as u64;
    forced.min_event_ts_ns = at(16);
    forced.max_event_ts_ns = at(16);
    snapshot.segments.push(forced);
    let forced = snapshot.segments.len() - 1;

    let window = first_hour();
    let (p, _) = plan(&store, &snapshot, &parts, "error", window).await;
    let hours: Vec<(u32, CountIndexOutcome)> = p
        .outputs
        .iter()
        .map(|o| (o.ingest_hour, o.outcome))
        .collect();
    assert_eq!(
        hours,
        vec![
            (HOUR, CountIndexOutcome::Covered),
            (HOUR + 4, CountIndexOutcome::Stale)
        ],
        "{p:?}"
    );
    let scanned: Vec<usize> = p.scan.iter().map(|s| s.segment).collect();
    assert!(scanned.contains(&forced), "{p:?}");
    assert_eq!(scanned.len(), 2, "the forced and the late L0: {p:?}");
    assert_eq!(execute(&store, &snapshot, &p, "error", window).await, 5);
    assert_eq!(full_scan(&store, &snapshot, "error", window).await, 5);
}

/// Inverted bounds are no bounds: an output whose served segments carry
/// `min > max` in the snapshot is never left out of the statement. Its
/// objects straddle, their SKIP_IDX decides per block, and r1, r2, r3 are
/// counted. Treating the inverted span as disjoint would drop all three.
#[tokio::test]
async fn inverted_bounds_keep_the_output() {
    let (store, mut snapshot, parts) = many_outputs().await;
    for s in snapshot
        .segments
        .iter_mut()
        .filter(|s| s.ingest_hour_bucket == HOUR && s.level != SegmentLevel::L0)
    {
        s.min_event_ts_ns = at(3_000);
        s.max_event_ts_ns = at(0);
    }
    let window = first_hour();
    let (p, phases) = plan(&store, &snapshot, &parts, "error", window).await;
    assert_eq!(full_scan(&store, &snapshot, "error", window).await, 4);
    assert_eq!(execute(&store, &snapshot, &p, "error", window).await, 4);
    assert_eq!(p.outputs.len(), 1, "{p:?}");
    assert_eq!(p.outputs[0].ingest_hour, HOUR);
    assert_eq!(p.outputs[0].outcome, CountIndexOutcome::Covered);
    assert_eq!(p.outputs[0].covered_rows, 3, "{p:?}");
    assert_eq!(get_requests(&phases, QueryPhase::Plan).0, 2, "{p:?}");
}

/// Under a windowless `.dreq`, `(13 s, 150 s]` straddles A: its SKIP_IDX is
/// read, block 0 (10..=12 s) is wholly outside, so A's verify item names
/// blocks 1 and 2 only, B's names its one block, and C is on no list.
/// Verifying every block with a non-zero count would decode A's block 0 for
/// no row.
#[tokio::test]
async fn erasure_straddling_verify_blocks_follow_block_bounds() {
    let (store, o, now) = output_of(window_parts(), None, Some(&IndexSpec::valid()), true).await;
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    let (p, _) = plan(&store, &snapshot, &parts, "error", straddle()).await;
    assert_eq!(p.outputs[0].outcome, CountIndexOutcome::ErasurePending);
    let a = segment_of(&snapshot, &o.parts[0]);
    let b = segment_of(&snapshot, &o.parts[1]);
    let mut want = vec![(a, vec![1, 2]), (b, vec![0])];
    want.sort();
    let got: Vec<(usize, Vec<usize>)> = p
        .verify
        .iter()
        .map(|v| (v.segment, v.blocks.clone()))
        .collect();
    assert_eq!(got, want);
    assert_eq!(execute(&store, &snapshot, &p, "error", straddle()).await, 8);
    assert_eq!(full_scan(&store, &snapshot, "error", straddle()).await, 8);
}

/// A budget that records every reservation and refuses those over `limit`.
struct RecordingBudget {
    limit: u64,
    asked: std::sync::Mutex<Vec<u64>>,
}

impl LeafDecodeBudget for RecordingBudget {
    fn try_reserve(&self, bytes: u64) -> Result<LeafDecodeGuard, BudgetRefused> {
        self.asked.lock().unwrap().push(bytes);
        if bytes > self.limit {
            return Err(BudgetRefused { bytes });
        }
        Ok(LeafDecodeGuard::new(()))
    }
}

fn recording_budget(limit: u64) -> &'static RecordingBudget {
    Box::leak(Box::new(RecordingBudget {
        limit,
        asked: std::sync::Mutex::new(Vec::new()),
    }))
}

/// Every `.cidx` read reserves its bytes before its GET: the tail, the DICT
/// block, then the payload and its decoded counts (two `(u64, u64)` pairs
/// for `b0` and `b2`). A budget that refuses the tail makes the output
/// `reservation_refused` with no index GET, and the answer is the scan's.
#[tokio::test]
async fn index_reads_reserve_through_the_budget() {
    let (store, o, now) = one_output(Some(&IndexSpec::valid()), false).await;
    let index = o.index.as_ref().expect("index");
    let (snapshot, parts) = resolve(&store, whole_range(now), now).await;
    let (tail, dict, payload) = index_read_sizes(index, "error");
    // `[10 s, 20 s]` holds P1 whole and P2 partly: the payload is read.
    let window = TsWindow {
        lower: Bound::Included(at(10)),
        upper: Bound::Included(at(20)),
    };

    let admits = recording_budget(u64::MAX);
    let opts = PlanOpts {
        budget: Some(admits),
        ..RANGED
    };
    let (p, _) = plan_on(store.clone(), &snapshot, &parts, "error", window, opts).await;
    let p = p.expect("plan");
    assert_eq!(p.outputs[0].outcome, CountIndexOutcome::Covered, "{p:?}");
    assert_eq!(p.outputs[0].index_reads.gets, 3);
    assert_eq!(
        *admits.asked.lock().unwrap(),
        vec![tail, dict, payload + 2 * 16]
    );

    let refuses = recording_budget(0);
    let opts = PlanOpts {
        budget: Some(refuses),
        ..RANGED
    };
    let (p, _) = plan_on(store.clone(), &snapshot, &parts, "error", window, opts).await;
    let p = p.expect("plan");
    let out = &p.outputs[0];
    assert_eq!(out.outcome, CountIndexOutcome::ReservationRefused, "{p:?}");
    assert_eq!(out.index_reads.gets, 0);
    assert_eq!(p.reasons.get(CountIndexOutcome::ReservationRefused), 1);
    assert_eq!(*refuses.asked.lock().unwrap(), vec![tail]);
    assert_eq!(execute(&store, &snapshot, &p, "error", window).await, 3);
    assert_eq!(full_scan(&store, &snapshot, "error", window).await, 3);
}

#[test]
fn payload_cap_covers_both_forms() {
    use ravel_query::count_index_read::payload_cap;
    for total in [1u64, 7, 8, 127, 128, 129, 1_000, 4_096] {
        let counts: Vec<(u64, u64)> = (0..total).map(|b| (b, u64::MAX / total)).collect();
        let (_, bitset, dense) = didx::payload_form_for(&counts, total).expect("forms");
        assert!(
            bitset as u64 <= payload_cap(total),
            "{total} bitset {bitset}"
        );
        assert!(dense as u64 <= payload_cap(total), "{total} dense {dense}");
    }
}

// ---------------------------------------------------------------------------
// The property

const WORDS: [&str; 4] = ["error", "warn", "disk", "ERROR!"];

/// How one group's index is published.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// No reference.
    Missing,
    /// Built from the group's own parts.
    Valid,
    /// Valid, with the query token left out of the vocabulary.
    Unindexed,
    /// OBJECTS lists an object the group does not serve.
    Stale,
    /// Stamped under another tokenizer identifier.
    Incompatible,
    /// One byte longer than the reference says.
    Corrupt,
    /// A second record in the bucket, with its own index.
    Overlapping,
    /// Valid, except that OBJECTS moves one block between two adjacent
    /// objects (same total). A group with no such pair publishes `Valid`.
    Miscount,
}

const KINDS: [Kind; 8] = [
    Kind::Missing,
    Kind::Valid,
    Kind::Unindexed,
    Kind::Stale,
    Kind::Incompatible,
    Kind::Corrupt,
    Kind::Overlapping,
    Kind::Miscount,
];

/// One row: seconds after the previous row (0 is a tie), word indexes, and
/// whether its user is the one a `.dreq` erases.
type RowCase = (i64, Vec<usize>, bool);

#[derive(Debug, Clone)]
struct GroupCase {
    parts: Vec<Vec<RowCase>>,
    block: usize,
    kind: Kind,
    /// Which feasible adjacent pair `Miscount` miscounts.
    miscount: usize,
}

#[derive(Debug, Clone)]
struct Case {
    /// Folded groups, in ingest hours `HOUR`, `HOUR + 1`, and so on.
    folded: Vec<GroupCase>,
    /// A group in the hour above the watermark, served from a listing: its
    /// index is valid and never collected.
    listed: Option<GroupCase>,
    late: Option<Vec<usize>>,
    /// 0 and 1 none, 2 windowless, 3 windowed.
    dreq: u8,
    /// Where the `.dreq`'s subject is named, and so where an erased row
    /// carries it.
    subject: Subject,
    /// (row pick for the start, length in seconds).
    dreq_window: (usize, i64),
    /// (0 unbounded, 1 closed, 2 open; row pick; seconds added, -1 to 1):
    /// bounds land on row timestamps or next to them.
    lower: (u8, usize, i64),
    upper: (u8, usize, i64),
    /// A resolve range between two picked rows, pruning the parts outside
    /// it, in place of the whole range.
    prune: Option<(usize, usize)>,
    word: usize,
    /// Every object routed ranged (threshold 0), or the default threshold,
    /// under which every fixture object is read whole, its SKIP_IDX too.
    ranged: bool,
}

fn group_case() -> impl Strategy<Value = GroupCase> {
    let row = (
        0i64..4,
        prop::collection::vec(0usize..4, 1..4),
        any::<bool>(),
    );
    (
        prop::collection::vec(prop::collection::vec(row, 1..7), 1..4),
        1usize..4,
        prop::sample::select(KINDS.to_vec()),
        any::<usize>(),
    )
        .prop_map(|(parts, block, kind, miscount)| GroupCase {
            parts,
            block,
            kind,
            miscount,
        })
}

fn case() -> impl Strategy<Value = Case> {
    let bound = (0u8..3, any::<usize>(), -1i64..2);
    (
        prop::collection::vec(group_case(), 1..4),
        prop::option::weighted(0.3, group_case()),
        prop::option::of(prop::collection::vec(0usize..4, 1..3)),
        (0u8..4, prop::sample::select(Subject::ALL.to_vec())),
        (any::<usize>(), 1i64..60),
        bound.clone(),
        bound,
        prop::option::weighted(0.25, (any::<usize>(), any::<usize>())),
        0usize..2,
        any::<bool>(),
    )
        .prop_map(
            |(
                folded,
                listed,
                late,
                (dreq, subject),
                dreq_window,
                lower,
                upper,
                prune,
                word,
                ranged,
            )| Case {
                folded,
                listed,
                late,
                dreq,
                subject,
                dreq_window,
                lower,
                upper,
                prune,
                word,
                ranged,
            },
        )
}

/// Every object a case published: its content hash and its rows.
type Published = Vec<([u8; 32], Vec<Row>)>;

/// What [`publish_group`] published: the record's part objects, the kind
/// its index was built as, and for `Miscount` the first object `k` of the
/// pair `(k, k + 1)` whose OBJECTS block counts are wrong.
struct GroupPublished {
    objects: Vec<Vec<u8>>,
    kind: Kind,
    miscount: Option<usize>,
}

/// OBJECTS block counts for `objects` with one block moved between the
/// `pick`-th feasible adjacent pair, or `None` when no object of two or more
/// has a neighbour (a donor keeps at least one block).
fn miscount(objects: &[Vec<u8>], pick: usize) -> Option<(usize, Vec<u32>)> {
    let real: Vec<u32> = objects.iter().map(|o| blocks_of(o).len() as u32).collect();
    let mut feasible = Vec::new();
    for k in 0..real.len().saturating_sub(1) {
        if real[k] >= 2 {
            feasible.push((k, k, k + 1));
        }
        if real[k + 1] >= 2 {
            feasible.push((k, k + 1, k));
        }
    }
    if feasible.is_empty() {
        return None;
    }
    let (k, from, to) = feasible[pick % feasible.len()];
    let mut counts = real;
    counts[from] -= 1;
    counts[to] += 1;
    Some((k, counts))
}

/// Publishes `group` in `hour` with its rows from `*ts` on, and its index by
/// kind.
#[allow(clippy::too_many_arguments)]
async fn publish_group(
    store: &MemoryStore,
    hour: u32,
    group: &GroupCase,
    kind: Kind,
    created: i64,
    ts: &mut i64,
    seq: &mut u64,
    word: &str,
    subject: Subject,
    published: &mut Published,
) -> GroupPublished {
    // `published` only grows, and by more than this group's parts, so
    // `base + i` tags every part of the case distinctly: no two parts are
    // byte-identical, which `encode_count_index` refuses as a repeated
    // object hash.
    let base = published.len();
    let parts: Vec<Vec<Row>> = group
        .parts
        .iter()
        .enumerate()
        .map(|(i, rows)| {
            rows.iter()
                .map(|(step, words, erased)| {
                    *ts += step;
                    let r = if *erased {
                        subject.erased_row(at(*ts), &body(words))
                    } else {
                        row(at(*ts), &body(words), "u1")
                    };
                    Row {
                        part: Some(base + i),
                        ..r
                    }
                })
                .collect()
        })
        .collect();
    let input_rows = vec![row(at(1), "input", "u1")];
    let input = publish_l0(store, *seq, hour, created, &input_rows).await;
    *seq += 1;
    published.push((*blake3::hash(&rlog(&input_rows, 3)).as_bytes(), input_rows));
    let objects: Vec<Vec<u8>> = parts.iter().map(|r| rlog(r, group.block)).collect();
    let miscounted = match kind {
        Kind::Miscount => miscount(&objects, group.miscount),
        _ => None,
    };
    let kind = match (kind, &miscounted) {
        (Kind::Miscount, None) => Kind::Valid,
        _ => kind,
    };
    let spec = match kind {
        Kind::Missing => None,
        Kind::Miscount => Some(IndexSpec {
            block_counts: miscounted.as_ref().map(|(_, counts)| counts.clone()),
            ..IndexSpec::valid()
        }),
        Kind::Valid | Kind::Corrupt | Kind::Overlapping => Some(IndexSpec::valid()),
        Kind::Unindexed => Some(IndexSpec::without(word)),
        Kind::Stale => Some(IndexSpec {
            listed: Some(vec![rlog(&[row(at(3), "error phantom", "u1")], 2)]),
            ..IndexSpec::valid()
        }),
        Kind::Incompatible => Some(IndexSpec {
            tokenizer: TokenizerId {
                rules: TOKENIZER_ID.rules + 1,
                ..TOKENIZER_ID
            },
            ..IndexSpec::valid()
        }),
    };
    let out = publish_objects(
        store,
        hour,
        &[&input],
        objects.clone(),
        &parts,
        spec.as_ref(),
        created + 1_000,
    )
    .await;
    for (object, rows) in objects.iter().zip(parts) {
        published.push((*blake3::hash(object).as_bytes(), rows));
    }
    if kind == Kind::Corrupt {
        let index = out.index.as_ref().expect("index");
        let mut bytes = index.bytes.clone();
        bytes.push(0);
        store
            .put(&index.key, Bytes::from(bytes), PutOptions::default())
            .await
            .expect("put corrupt index");
    }
    if kind == Kind::Overlapping {
        *ts += 1;
        let extra = vec![row(at(*ts), "error warn extra", "u1")];
        let other_rows = vec![row(at(2), "other", "u1")];
        let other = publish_l0(store, *seq, hour, created, &other_rows).await;
        *seq += 1;
        published.push((*blake3::hash(&rlog(&other_rows, 3)).as_bytes(), other_rows));
        let object = rlog(&extra, 2);
        published.push((*blake3::hash(&object).as_bytes(), extra.clone()));
        publish_objects(
            store,
            hour,
            &[&other],
            vec![object],
            &[extra],
            Some(&IndexSpec::valid()),
            created + 1_000,
        )
        .await;
    }
    GroupPublished {
        objects,
        kind,
        miscount: miscounted.map(|(k, _)| k),
    }
}

/// Whether the builder's CI(1/16) rule keeps `token` over `objects`.
fn in_vocabulary(objects: &[Vec<u8>], token: &[u8]) -> bool {
    let (mut blocks, mut df) = (0u64, 0u64);
    for object in objects {
        for (_, rows) in blocks_of(object) {
            blocks += 1;
            df += u64::from(
                rows.iter()
                    .any(|r| distinct_tokens(&r.body).contains(token)),
            );
        }
    }
    df > 0 && df * CI_DIVISOR > blocks
}

fn body(words: &[usize]) -> String {
    words
        .iter()
        .map(|&w| WORDS[w])
        .collect::<Vec<_>>()
        .join(" ")
}

/// How a `Miscount` output went: `corrupt` when the reader refused it,
/// `exact` when it answered and the answer was checked against the oracle,
/// `unopened` when only one of the miscounted pair was counted wholly
/// inside and the other was not counted at all. Decision 9 compares only
/// the block counts of the objects the reader or the verify caller opens,
/// so that shape can shift a counted object's ordinals undetected; the
/// answer is not checked there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MiscountResult {
    Corrupt,
    Exact,
    Unopened,
}

impl MiscountResult {
    fn name(self) -> &'static str {
        match self {
            MiscountResult::Corrupt => "miscount_corrupt",
            MiscountResult::Exact => "miscount_exact",
            MiscountResult::Unopened => "miscount_unopened",
        }
    }
}

/// Runs one case and returns every output's outcome, and how each
/// `Miscount` output went.
async fn run_case(case: Case) -> (Vec<CountIndexOutcome>, Vec<MiscountResult>, u64) {
    let store = Arc::new(MemoryStore::new());
    let word = ["error", "warn"][case.word];
    let token = QueryToken::from_word(word).expect("one token");
    let mut published: Published = Vec::new();
    let mut ts = 5i64;
    let mut seq = 1u64;
    // The fold publishes its tail object in `last` and seals every hour
    // through it; `last + 1` is above the watermark.
    let last = HOUR + case.folded.len() as u32;
    let mut groups: BTreeMap<u32, GroupPublished> = BTreeMap::new();
    for (g, group) in case.folded.iter().enumerate() {
        let hour = HOUR + g as u32;
        let created = created() + i64::from(hour - HOUR) * NS_PER_HOUR;
        let published_group = publish_group(
            &store,
            hour,
            group,
            group.kind,
            created,
            &mut ts,
            &mut seq,
            word,
            case.subject,
            &mut published,
        )
        .await;
        groups.insert(hour, published_group);
    }
    if let Some(group) = &case.listed {
        let hour = last + 1;
        let created = i64::from(hour) * NS_PER_HOUR + 10 * 60 * NS_PER_SEC;
        publish_group(
            &store,
            hour,
            group,
            Kind::Valid,
            created,
            &mut ts,
            &mut seq,
            word,
            case.subject,
            &mut published,
        )
        .await;
    }
    if let Some(words) = &case.late {
        ts += 1;
        let late = vec![case.subject.erased_row(at(ts), &body(words))];
        publish_l0(&store, seq, HOUR, created() + 1_000, &late).await;
        published.push((*blake3::hash(&rlog(&late, 3)).as_bytes(), late));
    }
    let mut all_ts: Vec<i64> = published
        .iter()
        .flat_map(|(_, rows)| rows.iter().map(|r| r.ts))
        .filter(|&t| t >= at(5))
        .collect();
    all_ts.sort_unstable();
    let pick = |i: usize| all_ts[i % all_ts.len()];
    let dreq = match case.dreq {
        0 | 1 => None,
        2 => {
            publish_dreq_on(&store, E, case.subject.matcher(), (0, 0)).await;
            Some(None)
        }
        _ => {
            let start = pick(case.dreq_window.0);
            let end = start + case.dreq_window.1 * NS_PER_SEC;
            publish_dreq_on(&store, E, case.subject.matcher(), (start, end)).await;
            Some(Some((start, end)))
        }
    };
    let tail = vec![row(
        i64::from(last) * NS_PER_HOUR + NS_PER_SEC,
        "tail row",
        "t",
    )];
    published.push((*blake3::hash(&rlog(&tail, 3)).as_bytes(), tail));
    let now = fold_through(&store, last, 90).await;
    let range = match case.prune {
        None => whole_range(now),
        Some((a, b)) => TimeRange {
            start_ns: pick(a).min(pick(b)),
            end_ns: pick(a).max(pick(b)) + 1,
        },
    };
    let (snapshot, parts) = resolve(&store, range, now).await;
    let edge = |(kind, i, secs): (u8, usize, i64)| match kind {
        0 => Bound::Unbounded,
        1 => Bound::Included(pick(i) + secs * NS_PER_SEC),
        _ => Bound::Excluded(pick(i) + secs * NS_PER_SEC),
    };
    let window = TsWindow {
        lower: edge(case.lower),
        upper: edge(case.upper),
    };
    let opts = PlanOpts {
        threshold: if case.ranged { Some(0) } else { None },
        ..RANGED
    };
    let (p, _) = plan_on(store.clone(), &snapshot, &parts, word, window, opts).await;
    let p = p.expect("plan");

    // One output per hour with a served level-1 part the window does not
    // exclude by its bounds, each with the reason its index's construction
    // dictates. A folded hour whose parts the resolve pruned, or whose
    // served parts all fall outside the window, is not part of the
    // statement: no output, no read.
    let served_l1 = |hour: u32| {
        snapshot.segments.iter().filter(move |s| {
            s.ingest_hour_bucket == hour && matches!(s.level, SegmentLevel::L1 { .. })
        })
    };
    let hours: BTreeSet<u32> = snapshot
        .segments
        .iter()
        .filter(|s| matches!(s.level, SegmentLevel::L1 { .. }))
        .filter(|s| {
            s.min_event_ts_ns > s.max_event_ts_ns
                || place_against(window, s.min_event_ts_ns, s.max_event_ts_ns) != TestPlace::Outside
        })
        .map(|s| s.ingest_hour_bucket)
        .collect();
    let reported: BTreeSet<u32> = p.outputs.iter().map(|o| o.ingest_hour).collect();
    assert_eq!(reported, hours, "{case:?}\n{p:?}");
    // Folded hours left out of the statement, for the mix.
    let out_of_statement = groups.keys().filter(|h| !hours.contains(h)).count() as u64;
    for out in &p.outputs {
        assert!(!out.segments.is_empty(), "{case:?}\n{p:?}");
    }
    let valid_want = |hour: u32, objects: &[Vec<u8>]| {
        let (min, max) = served_l1(hour).fold((i64::MAX, i64::MIN), |(lo, hi), s| {
            (lo.min(s.min_event_ts_ns), hi.max(s.max_event_ts_ns))
        });
        if !in_vocabulary(objects, token.as_bytes()) {
            CountIndexOutcome::Unindexed
        } else if snapshot
            .pending_erasure
            .iter()
            .any(|r| ravel_maintain::erasure_rewrite::bucket_may_overlap(min, max, r))
        {
            CountIndexOutcome::ErasurePending
        } else {
            CountIndexOutcome::Covered
        }
    };
    let place = |object: &[u8]| {
        let hash = *blake3::hash(object).as_bytes();
        let Some(s) = snapshot.segments.iter().find(|s| s.content_hash == hash) else {
            return TestPlace::Unserved;
        };
        place_against(window, s.min_event_ts_ns, s.max_event_ts_ns)
    };
    let mut miscounts = Vec::new();
    for out in &p.outputs {
        let want = match groups.get(&out.ingest_hour) {
            None => CountIndexOutcome::NotCollected,
            Some(g) => match g.kind {
                Kind::Missing => CountIndexOutcome::Missing,
                Kind::Stale => CountIndexOutcome::Stale,
                Kind::Incompatible => CountIndexOutcome::Incompatible,
                Kind::Corrupt => CountIndexOutcome::Corrupt,
                Kind::Overlapping => CountIndexOutcome::Overlapping,
                Kind::Unindexed => CountIndexOutcome::Unindexed,
                Kind::Valid => valid_want(out.ingest_hour, &g.objects),
                Kind::Miscount => {
                    let k = g.miscount.expect("a Miscount group names its pair");
                    let pair = [place(&g.objects[k]), place(&g.objects[k + 1])];
                    let base = valid_want(out.ingest_hour, &g.objects);
                    let counted = matches!(
                        base,
                        CountIndexOutcome::Covered | CountIndexOutcome::ErasurePending
                    );
                    if counted && pair.contains(&TestPlace::Straddling) {
                        miscounts.push(MiscountResult::Corrupt);
                        CountIndexOutcome::Corrupt
                    } else {
                        let uncounted =
                            |p: TestPlace| matches!(p, TestPlace::Unserved | TestPlace::Outside);
                        let unopened = counted
                            && ((pair[0] == TestPlace::Inside && uncounted(pair[1]))
                                || (pair[1] == TestPlace::Inside && uncounted(pair[0])));
                        miscounts.push(if unopened {
                            MiscountResult::Unopened
                        } else {
                            MiscountResult::Exact
                        });
                        base
                    }
                }
            },
        };
        assert_eq!(
            out.outcome, want,
            "hour {}\n{case:?}\n{p:?}",
            out.ingest_hour
        );
    }

    // The oracle: every served segment's rows, from what this case wrote,
    // under the window and the `.dreq` checked here.
    let erased = |r: &Row| match dreq {
        None => false,
        Some(None) => case.subject.names(r),
        Some(Some((start, end))) => case.subject.names(r) && start <= r.ts && r.ts < end,
    };
    let mut oracle = 0u64;
    for s in &snapshot.segments {
        let (_, rows) = published
            .iter()
            .find(|(h, _)| *h == s.content_hash)
            .expect("every served segment was published here");
        oracle += rows
            .iter()
            .filter(|r| {
                admits(window, r.ts)
                    && !erased(r)
                    && distinct_tokens(&r.body).contains(token.as_bytes())
            })
            .count() as u64;
    }
    assert_eq!(
        full_scan(&store, &snapshot, word, window).await,
        oracle,
        "{case:?}"
    );
    if !miscounts.contains(&MiscountResult::Unopened) {
        assert_eq!(
            execute(&store, &snapshot, &p, word, window).await,
            oracle,
            "{case:?}\n{p:?}"
        );
    }
    (
        p.outputs.iter().map(|o| o.outcome).collect(),
        miscounts,
        out_of_statement,
    )
}

/// Where an object with event-time bounds `[min, max]` stands against a
/// window, from [`admits`] rather than the reader's `TsWindow` methods.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TestPlace {
    Unserved,
    Inside,
    Outside,
    Straddling,
}

fn place_against(window: TsWindow, min: i64, max: i64) -> TestPlace {
    let below_upper = TsWindow {
        lower: Bound::Unbounded,
        upper: window.upper,
    };
    let above_lower = TsWindow {
        lower: window.lower,
        upper: Bound::Unbounded,
    };
    if admits(window, min) && admits(window, max) {
        TestPlace::Inside
    } else if !admits(below_upper, min) || !admits(above_lower, max) {
        TestPlace::Outside
    } else {
        TestPlace::Straddling
    }
}

/// Random corpora over several groups, windows with ties at block and window
/// edges, every outcome, pruned resolves and pending erasure: covered +
/// scanned + verified equals the oracle, and each output's reason is the one
/// its fixture dictates. Every outcome must occur in the run.
///
/// A `Miscount` group's OBJECTS moves one block between adjacent objects.
/// When either of them straddles the window the output must be `corrupt`,
/// at both thresholds; otherwise the answer must equal the oracle, except in
/// the shape [`MiscountResult::Unopened`] names. The run must see a refused
/// miscount at the default threshold and an answered one.
///
/// `PROPTEST_CASES` overrides the 256 cases.
#[test]
fn count_index_exact_against_scan() {
    use proptest::test_runner::{Config, TestRunner};
    let cases = std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(256);
    let mut runner = TestRunner::new(Config {
        cases,
        source_file: Some(file!()),
        ..Config::default()
    });
    let mix: std::sync::Mutex<BTreeMap<&'static str, u64>> = Default::default();
    let result = runner.run(&case(), |case| {
        let ranged = case.ranged;
        let erasing = match case.dreq {
            2 => Some((case.subject, "windowless")),
            3 => Some((case.subject, "windowed")),
            _ => None,
        };
        let (outcomes, miscounts, out_of_statement) = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
            .block_on(run_case(case));
        let mut mix = mix.lock().expect("mix");
        if let Some((subject, form)) = erasing {
            let name = match (subject, form) {
                (Subject::Record, "windowless") => "erasure_record_windowless",
                (Subject::Record, _) => "erasure_record_windowed",
                (Subject::Resource, "windowless") => "erasure_resource_windowless",
                (Subject::Resource, _) => "erasure_resource_windowed",
                (Subject::Scope, "windowless") => "erasure_scope_windowless",
                (Subject::Scope, _) => "erasure_scope_windowed",
            };
            *mix.entry(name).or_default() += 1;
        }
        for m in miscounts {
            *mix.entry(m.name()).or_default() += 1;
            if m == MiscountResult::Corrupt && !ranged {
                *mix.entry("miscount_corrupt_default_threshold").or_default() += 1;
            }
        }
        for o in outcomes {
            *mix.entry(o.name()).or_default() += 1;
        }
        *mix.entry("out_of_statement").or_default() += out_of_statement;
        Ok(())
    });
    if let Err(e) = result {
        panic!("{e}");
    }
    let mix = mix.into_inner().expect("mix");
    eprintln!("outcome mix: {mix:?}");
    // The property plans with no budget; index_reads_reserve_through_the_budget
    // pins the refusal.
    for o in CountIndexOutcome::ALL
        .into_iter()
        .filter(|o| *o != CountIndexOutcome::ReservationRefused)
    {
        assert!(
            mix.get(o.name()).copied().unwrap_or(0) > 0,
            "{} never occurred: {mix:?}",
            o.name()
        );
    }
    assert!(
        mix.get("out_of_statement").copied().unwrap_or(0) > 0,
        "no folded hour fell outside a window: {mix:?}"
    );
    // A `.dreq` naming its subject in each place, windowed and windowless.
    for name in [
        "erasure_record_windowless",
        "erasure_record_windowed",
        "erasure_resource_windowless",
        "erasure_resource_windowed",
        "erasure_scope_windowless",
        "erasure_scope_windowed",
    ] {
        assert!(
            mix.get(name).copied().unwrap_or(0) > 0,
            "{name} never occurred: {mix:?}"
        );
    }
    // The default-threshold refusal is too rare per run to assert here; the
    // skip_idx_block_count_mismatch_is_corrupt fixture pins it.
    for name in [MiscountResult::Corrupt.name(), MiscountResult::Exact.name()] {
        assert!(
            mix.get(name).copied().unwrap_or(0) > 0,
            "{name} never occurred: {mix:?}"
        );
    }
}

/// Two one-row parts with the same timestamp, words and user, the shape the
/// property's generator can draw: the `part` tag keeps their objects
/// distinct, so the index encodes and the case runs. Without it the two
/// objects are byte-identical and `encode_count_index` refuses the repeated
/// object hash.
#[test]
fn identical_part_rows_publish_distinct_objects() {
    let same: Vec<RowCase> = vec![(0, vec![0], false)];
    let case = Case {
        folded: vec![GroupCase {
            parts: vec![same.clone(), same],
            block: 1,
            kind: Kind::Valid,
            miscount: 0,
        }],
        listed: None,
        late: None,
        dreq: 0,
        subject: Subject::Record,
        dreq_window: (0, 1),
        lower: (0, 0, 0),
        upper: (0, 0, 0),
        prune: None,
        word: 0,
        ranged: false,
    };
    let (outcomes, _, _) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(run_case(case));
    assert_eq!(outcomes, vec![CountIndexOutcome::Covered]);
}
