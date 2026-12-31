//! ADR-5699 decision 7: a rewrite of log objects lists every body path one of
//! its inputs lists and fills it for every row from the row's body text. Each
//! test runs a public entry point over a store and reads the committed objects
//! back. `rlog6_activation.rs` covers the version each producer writes.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use common::*;
use proptest::prelude::*;
use prost::Message;
use ravel_commit::keys::{self, BucketEntry};
use ravel_logseg::body_path::encode_body_path;
use ravel_logseg::field_dir::{FieldDir, FieldEntry, FieldOrigin};
use ravel_logseg::footer::{
    self, BodyPath, SortBucketWidth, SortDescriptor, SortKeyColumn, SortKeyType, kind,
};
use ravel_logseg::key_index::KeyType;
use ravel_logseg::postings::PostingsSection;
use ravel_logseg::record::{COL_BODY, COL_SEVERITY_TEXT, ColumnValue, FIRST_DYNAMIC_COL};
use ravel_logseg::rlog_bloom::RlogBloomSection;
use ravel_logseg::skip_index::SkipIndex;
use ravel_logseg::{
    AttrValue, BloomScope, BodyPathColumn, BodyPathType, ColumnSelection, FieldType, LogRecord,
    Predicate, RlogConfig, RlogReader, WriteVersion, read_section,
};
use ravel_maintain::request_ledger::{RequestLedger, RunRequestReport};
use ravel_maintain::{
    CompactionOutcome, CompactorConfig, ErasureRewriteOutcome, FixedClock, MaintainMemo,
    MergeMemoryTracker, NoLeases, PendingErasureRequest, compact_bucket, erasure_rewrite_bucket,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, list_all};
use ravel_proto::commit::v1::{
    CompactionRecord, ErasurePredicateMatcher, ErasureRequest, RewriteRecord,
};
use ravel_types::Signal;
use uuid::Uuid;

/// One input of a bucket and what its writer was given.
#[derive(Clone)]
struct Input {
    version: u16,
    paths: Vec<BodyPathColumn>,
    records: Vec<LogRecord>,
    indexed: Vec<String>,
    key_index: Vec<(String, KeyType)>,
    /// The sort descriptor and its clustering generation.
    sort: Option<(SortDescriptor, u64)>,
    scope: BloomScope,
}

impl Input {
    fn new(version: u16, paths: &[BodyPathColumn], records: Vec<LogRecord>) -> Self {
        Input {
            version,
            paths: paths.to_vec(),
            records,
            indexed: Vec::new(),
            key_index: Vec::new(),
            sort: None,
            scope: BloomScope::All,
        }
    }
}

/// Seeds `inputs` in canonical order: input `i` is writer and sequence `i + 1`.
async fn seed_inputs(store: &dyn ObjectStoreBackend, inputs: &[Input]) {
    for (n, input) in (1u64..).zip(inputs) {
        let i = input.clone();
        seed_rlog_input_from(
            store,
            Uuid::from_u128(u128::from(n)),
            10,
            n,
            HOUR,
            &input.records,
            u32::from(input.version),
            move |w| {
                let w = match i.sort {
                    Some((descriptor, generation)) => {
                        w.with_sort_descriptor(Some(descriptor), generation)
                    }
                    None => w,
                };
                w.with_bloom_scope(i.scope)
                    .with_write_version(WriteVersion::new(i.version).expect("in the window"))
                    .with_body_paths(i.paths)
                    .with_indexed_fields(i.indexed)
                    .with_key_index_fields(i.key_index)
            },
        )
        .await;
    }
}

fn clock() -> FixedClock {
    FixedClock::new(sealed_now_ns())
}

async fn compact(store: &dyn ObjectStoreBackend, config: &CompactorConfig) -> CompactionRecord {
    let outcome = compact_bucket(store, &clock(), config, &logs_bucket())
        .await
        .expect("compact");
    assert!(
        matches!(outcome, CompactionOutcome::Compacted { .. }),
        "{outcome:?}"
    );
    fetch_compaction_record(store, &logs_bucket()).await
}

/// The part objects of `rec`, in part order.
async fn part_objects(store: &dyn ObjectStoreBackend, rec: &CompactionRecord) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    for part in &rec.parts {
        let key = keys::reconstruct_l1_part_key(rec, part).expect("part key");
        out.push(get_full(store, &key).await.to_vec());
    }
    out
}

/// The data objects the bucket's commit records name.
async fn input_keys(store: &dyn ObjectStoreBackend) -> Vec<String> {
    let b = logs_bucket();
    let prefix =
        keys::commit_shard_hour_prefix(&b.tenant_hash, b.signal, b.shard, b.ingest_hour_bucket)
            .expect("prefix");
    let mut out = Vec::new();
    for meta in list_all(store, &prefix).await.expect("list") {
        if let Ok(BucketEntry::CommitRecord(_)) = keys::partition_bucket_entry(&meta.key) {
            let rec = ravel_commit::record::decode(&get_full(store, &meta.key).await).expect("rec");
            out.push(keys::verify_object_key(&rec).expect("data key"));
        }
    }
    out
}

/// Three inputs of 300 records over four streams, with JSON bodies, an indexed
/// attribute, a key-indexed one, and an indexed attribute stored under the
/// reserved name of the body path `["user", "id"]`. No input lists a path.
fn unlisted_inputs(version: u16) -> Vec<Input> {
    (0..3i64)
        .map(|input| {
            let records = (0..300i64)
                .map(|n| {
                    let id = n * 3 + input;
                    let mut r = log_record(
                        (n % 4) as u32,
                        1_000 + id,
                        &format!(r#"{{"user":{{"id":{id}}},"msg":"m{}"}}"#, id % 17),
                    );
                    r.attrs = vec![
                        ("region".into(), AttrValue::Str(format!("r{}", id % 5))),
                        ("status".into(), AttrValue::I64(200 + id % 7)),
                        (
                            "__ravel_body:4:user2:id".into(),
                            AttrValue::Str(format!("a{}", id % 3)),
                        ),
                    ];
                    r
                })
                .collect();
            Input {
                indexed: vec!["region".into(), "__ravel_body:4:user2:id".into()],
                key_index: vec![("region".into(), KeyType::Str)],
                ..Input::new(version, &[], records)
            }
        })
        .collect()
}

/// With no listed path a merge writes the bytes, cuts the parts and issues the
/// GETs it did before it could carry one. The literals were computed by this
/// function at the commit the backfill started from (64d595c).
async fn unlisted_merge(active: u16) -> (String, usize, Vec<u64>, u64) {
    let store = Arc::new(MemoryStore::new());
    seed_inputs(store.as_ref(), &unlisted_inputs(active)).await;
    activate_rlog(store.as_ref(), active).await;
    let ledger = RequestLedger::new();
    let config = CompactorConfig {
        // Small enough that the directory and index sections are GETs of
        // their own, and that the output is cut into parts.
        rlog_footer_probe_bytes: 1024,
        l1_part_memory_target_bytes: 128 << 10,
        request_ledger: Some(ledger.clone()),
        ..compat_config(store.clone()).await
    };
    let counting = CountingStore::new(store.clone());
    let rec = compact(&counting, &config).await;
    let gets = input_keys(store.as_ref())
        .await
        .iter()
        .map(|k| counting.gets(k))
        .collect();
    let mut hash = blake3::Hasher::new();
    let objects = part_objects(store.as_ref(), &rec).await;
    for object in &objects {
        assert_eq!(footer::trailer_version(object).expect("trailer"), active);
        hash.update(blake3::hash(object).as_bytes());
    }
    let requests = ledger.report().total_requests();
    (
        hash.finalize().to_hex().to_string(),
        objects.len(),
        gets,
        requests,
    )
}

#[tokio::test]
async fn compaction_without_any_listed_path_is_byte_identical_to_before() {
    // Where assertions evaluate, the publish reads its record back once.
    let requests = 24 + u64::from(ravel_invariant::EVALUATES);
    for (active, hash) in [
        (
            5,
            "ed9bd7ab4185abca555d5ef6b47ca52b82ae35caf6da48ba96362c7420e1cb77",
        ),
        (
            6,
            "10a7869aea1a982625a47cd9a621fa5697236248b78ea2a2363814d18b06a259",
        ),
    ] {
        assert_eq!(
            unlisted_merge(active).await,
            (hash.to_string(), 4, vec![5, 4, 4], requests),
            "active {active}"
        );
    }
}

/// A listed path with no index.
fn path(keys: &[&str], ty: BodyPathType) -> BodyPathColumn {
    BodyPathColumn {
        path: keys.iter().map(|k| k.to_string()).collect(),
        ty,
        postings: false,
        key_index: false,
    }
}

fn indexed(keys: &[&str]) -> BodyPathColumn {
    BodyPathColumn {
        postings: true,
        ..path(keys, BodyPathType::Str)
    }
}

fn listed(paths: &[BodyPathColumn]) -> Vec<BodyPath> {
    paths
        .iter()
        .map(|p| BodyPath {
            path: p.path.clone(),
            ty: p.ty,
        })
        .collect()
}

/// A clustering key on the attribute `region`.
fn by_region() -> SortDescriptor {
    SortDescriptor {
        bucket_width: SortBucketWidth::OneHour,
        key_columns: vec![SortKeyColumn {
            name: "region".into(),
            ty: SortKeyType::Str,
        }],
    }
}

fn text(v: impl Into<String>) -> Option<ColumnValue> {
    Some(ColumnValue::Str(v.into().into_bytes()))
}

fn int(v: i64) -> Option<ColumnValue> {
    Some(ColumnValue::I64(v))
}

/// One object read back.
struct Object {
    bytes: Vec<u8>,
    footer: footer::LogFooter,
    dir: FieldDir,
}

impl Object {
    fn open(bytes: Vec<u8>) -> Self {
        let footer = footer::open(&bytes).expect("open");
        let desc = footer.section(kind::FIELD_DIR).expect("FIELD_DIR");
        let raw = read_section(&bytes, desc, &RlogConfig::default()).expect("read");
        let dir = FieldDir::decode_for(&footer, &raw, 1 << 20).expect("decode");
        Object { bytes, footer, dir }
    }

    fn section(&self, k: u32) -> Option<Vec<u8>> {
        let desc = self.footer.section(k)?;
        Some(read_section(&self.bytes, desc, &RlogConfig::default()).expect("section"))
    }

    /// The column of `path`, by timestamp. Panics when the object has none.
    fn values(&self, path: &BodyPath) -> BTreeMap<i64, Option<ColumnValue>> {
        let config = RlogConfig::default();
        let reader = RlogReader::new(&self.bytes, &config).expect("reader");
        let columns = ColumnSelection::fixed_only().with_body_path(path.path.clone(), path.ty);
        let mut scan = reader
            .scan_blocks(&Predicate::And(vec![]), &[], &columns)
            .expect("scan");
        let mut out = BTreeMap::new();
        while let Some(view) = scan.next_block_columnar(&self.bytes).expect("block") {
            let id = view
                .resolve_body_path(&path.path, path.ty)
                .expect("a column for the path")
                .column_id;
            for i in 0..view.surviving_count() {
                let value = match path.ty {
                    BodyPathType::Str => view.bytes_at(id, i).map(|v| ColumnValue::Str(v.into())),
                    BodyPathType::I64 => view.i64_at(id, i).map(ColumnValue::I64),
                    BodyPathType::Bool => view.bool_at(id, i).map(ColumnValue::Bool),
                };
                out.insert(view.ts(i).expect("ts"), value);
            }
        }
        out
    }

    fn records(&self) -> Vec<LogRecord> {
        let config = RlogConfig::default();
        let reader = RlogReader::new(&self.bytes, &config).expect("reader");
        reader.scan(&Predicate::And(vec![])).expect("scan").0
    }

    fn body_path_entry(&self, path: &BodyPathColumn) -> &FieldEntry {
        self.dir
            .body_path_column(&path.path, path.ty)
            .expect("a FIELD_DIR entry for the path")
    }

    /// Whether POSTINGS indexes column `id`, asked for `term`.
    fn postings(&self, id: u32, term: &str) -> Option<Vec<u32>> {
        let raw = self.section(kind::POSTINGS)?;
        let section = PostingsSection::parse(&raw).expect("POSTINGS");
        section.probe(id, term.as_bytes()).expect("probe")
    }

    /// The names BLOOM covers, a body path's with its origin.
    fn covered(&self) -> Vec<(FieldOrigin, String)> {
        let raw = self.section(kind::BLOOM).expect("BLOOM");
        let bloom = RlogBloomSection::parse(&raw, &self.dir).expect("parse");
        assert_eq!(bloom.covered()[..2], [COL_SEVERITY_TEXT, COL_BODY]);
        bloom.covered()[2..]
            .iter()
            .map(|&id| {
                let e = self.dir.by_column_id(id).expect("covered column");
                (e.origin, e.name.clone())
            })
            .collect()
    }
}

/// A store holding `inputs` with `rlog` active at `active`, and its config.
async fn store_with(active: u16, inputs: &[Input]) -> (Arc<MemoryStore>, CompactorConfig) {
    let store = Arc::new(MemoryStore::new());
    seed_inputs(store.as_ref(), inputs).await;
    activate_rlog(store.as_ref(), active).await;
    let config = compat_config(store.clone()).await;
    (store, config)
}

/// Compacts `inputs` under `config(base)` and reads the parts back.
async fn merged(
    active: u16,
    inputs: &[Input],
    config: impl FnOnce(CompactorConfig) -> CompactorConfig,
) -> Vec<Object> {
    let (store, base) = store_with(active, inputs).await;
    let rec = compact(store.as_ref(), &config(base)).await;
    part_objects(store.as_ref(), &rec)
        .await
        .into_iter()
        .map(Object::open)
        .collect()
}

/// [`merged`] of a bucket whose output is one part.
async fn merged_one(active: u16, inputs: &[Input]) -> Object {
    let mut parts = merged(active, inputs, |c| c).await;
    assert_eq!(parts.len(), 1);
    parts.remove(0)
}

fn bodies(first_ts: i64, bodies: &[&str]) -> Vec<LogRecord> {
    (first_ts..)
        .zip(bodies)
        .map(|(ts, body)| log_record(0, ts, body))
        .collect()
}

/// The union reaches an input that extracted nothing, at either version, and
/// the output reads every one of its rows.
#[tokio::test]
async fn compaction_backfills_a_body_path_from_inputs_that_lack_it() {
    let user_id = path(&["user", "id"], BodyPathType::I64);
    let inputs = [
        Input::new(
            6,
            std::slice::from_ref(&user_id),
            bodies(10, &[r#"{"user":{"id":1}}"#, r#"{"user":{}}"#]),
        ),
        Input::new(
            6,
            &[],
            bodies(20, &[r#"{"user":{"id":2}}"#, r#"{"user":{"id":"2"}}"#]),
        ),
        Input::new(
            5,
            &[],
            bodies(
                30,
                &[r#"{"user":{"id":-3}}"#, "plain", r#"{"user":{"id":4}}"#],
            ),
        ),
    ];
    let part = merged_one(6, &inputs).await;
    assert_eq!(part.footer.version, 6);
    assert_eq!(
        part.footer.body_paths,
        listed(std::slice::from_ref(&user_id))
    );
    assert_eq!(part.dir.body_path_entries().len(), 1);
    assert_eq!(part.body_path_entry(&user_id).null_count, 3);
    assert_eq!(
        part.values(&part.footer.body_paths[0]),
        BTreeMap::from([
            (10, int(1)),
            (11, None),
            (20, int(2)),
            (21, None),
            (30, int(-3)),
            (31, None),
            (32, int(4)),
        ])
    );
}

/// A path is a `(path, type)` pair: one input's `Str` and another's `I64` are
/// two columns, each read for every row.
#[tokio::test]
async fn two_inputs_with_one_path_and_different_types_keep_two_entries() {
    let as_int = path(&["id"], BodyPathType::I64);
    let as_text = path(&["id"], BodyPathType::Str);
    let inputs = [
        Input::new(
            6,
            std::slice::from_ref(&as_int),
            bodies(10, &[r#"{"id":1}"#, r#"{"id":"a"}"#]),
        ),
        Input::new(
            6,
            std::slice::from_ref(&as_text),
            bodies(20, &[r#"{"id":2}"#, r#"{"id":"b"}"#]),
        ),
    ];
    let part = merged_one(6, &inputs).await;
    let want = listed(&[as_text, as_int]);
    assert_eq!(part.footer.body_paths, want);
    assert_eq!(part.dir.body_path_entries().len(), 2);
    assert_eq!(
        part.values(&want[0]),
        BTreeMap::from([(10, None), (11, text("a")), (20, None), (21, text("b"))])
    );
    assert_eq!(
        part.values(&want[1]),
        BTreeMap::from([(10, int(1)), (11, None), (20, int(2)), (21, None)])
    );
}

/// The list, and the columns it gets, are a function of the set of paths: the
/// inputs' order in the bucket, and a path's place in an input's own list, are
/// not in it.
#[tokio::test]
async fn the_order_of_the_inputs_does_not_reach_the_list() {
    let records = |first| {
        bodies(
            first,
            &[r#"{"z":1,"a":{"b":true},"m":"x"}"#, r#"{"a":2,"m":7}"#],
        )
    };
    let one = Input::new(
        6,
        &[path(&["z"], BodyPathType::I64), indexed(&["m"])],
        records(10),
    );
    let two = Input::new(
        6,
        &[
            path(&["a"], BodyPathType::I64),
            path(&["a", "b"], BodyPathType::Bool),
            path(&["m"], BodyPathType::Str),
            path(&["a"], BodyPathType::Str),
        ],
        records(20),
    );
    let forward = merged_one(6, &[one.clone(), two.clone()]).await;
    let backward = merged_one(6, &[two, one]).await;
    assert_eq!(
        forward.footer.body_paths,
        listed(&[
            path(&["a"], BodyPathType::Str),
            path(&["a"], BodyPathType::I64),
            path(&["a", "b"], BodyPathType::Bool),
            path(&["m"], BodyPathType::Str),
            path(&["z"], BodyPathType::I64),
        ])
    );
    assert_eq!(forward.footer.body_paths, backward.footer.body_paths);
    assert_eq!(
        forward.section(kind::FIELD_DIR),
        backward.section(kind::FIELD_DIR)
    );
    let ids: Vec<u32> = forward
        .footer
        .body_paths
        .iter()
        .map(|p| {
            let e = forward.dir.body_path_column(&p.path, p.ty).expect("entry");
            e.column_id
        })
        .collect();
    assert_eq!(ids, (FIRST_DYNAMIC_COL..).take(5).collect::<Vec<_>>());
}

/// A run writing version 5 lists nothing, whatever its inputs list. Its parts
/// are the ones a merge of the same records without a listed path writes, cut
/// at the same rows, up to the hash of the inputs in the footer.
#[tokio::test]
async fn under_version_5_the_output_lists_nothing() {
    let paths = [path(&["id"], BodyPathType::I64), indexed(&["name"])];
    let of = |paths: &[BodyPathColumn]| {
        [0, 100].map(|first| Input::new(6, paths, bodies(first, &[r#"{"id":1,"name":"n"}"#; 100])))
    };
    let small = |base| CompactorConfig {
        l1_part_memory_target_bytes: 8 << 10,
        ..base
    };
    let from_listing = merged(5, &of(&paths), small).await;
    let from_plain = merged(5, &of(&[]), small).await;
    assert!(from_plain.len() > 2);
    assert_eq!(from_listing.len(), from_plain.len());
    for (listing, plain) in from_listing.iter().zip(&from_plain) {
        assert_eq!(listing.footer.version, 5);
        assert_eq!(listing.footer.body_paths, []);
        assert_eq!(listing.dir.len(), 0);
        let end = listing.footer.sections.iter().map(|d| d.offset + d.len);
        let end = end.max().expect("sections") as usize;
        assert!(listing.bytes[..end] == plain.bytes[..end]);
    }
}

/// The attribute stored under the reserved name of `["user", "id"]`.
const RESERVED: &str = "__ravel_body:4:user2:id";

/// POSTINGS follow the column and not the name: a path's column is indexed when
/// an input indexed that path's own column, and an attribute stored under the
/// path's reserved name when an input indexed that attribute.
#[tokio::test]
async fn postings_are_recovered_for_the_column_an_input_indexed() {
    let user_id = path(&["user", "id"], BodyPathType::Str);
    let records = |first| {
        let mut records = bodies(first, &[r#"{"user":{"id":"p"}}"#, r#"{"user":{"id":"q"}}"#]);
        for r in &mut records {
            r.attrs = vec![(RESERVED.into(), AttrValue::Str("attr".into()))];
        }
        records
    };
    for path_indexed in [true, false] {
        let listing = Input {
            // The attribute's entry is the one the path does not have.
            indexed: match path_indexed {
                true => Vec::new(),
                false => vec![RESERVED.into()],
            },
            ..Input::new(
                6,
                &[BodyPathColumn {
                    postings: path_indexed,
                    ..user_id.clone()
                }],
                records(10),
            )
        };
        let inputs = [listing, Input::new(6, &[], records(20))];
        let part = merged_one(6, &inputs).await;
        let column = part.body_path_entry(&user_id).column_id;
        let attribute = part.dir.column(RESERVED, FieldType::Str).expect("kept");
        let want = |on: bool| on.then(|| vec![0]);
        for term in ["p", "q"] {
            assert_eq!(part.postings(column, term), want(path_indexed), "{term}");
        }
        assert_eq!(
            part.postings(attribute.column_id, "attr"),
            want(!path_indexed)
        );
        assert_eq!(
            part.values(&part.footer.body_paths[0])
                .into_values()
                .collect::<Vec<_>>(),
            [text("p"), text("q"), text("p"), text("q")]
        );
    }
}

/// Recovering a path's POSTINGS costs the one read an indexed attribute's
/// already costs, and a listed path that is not indexed costs none.
#[tokio::test]
async fn listed_paths_add_no_request_to_a_merge() {
    async fn catalog_gets(paths: &[BodyPathColumn], indexed: &[&str]) -> u64 {
        let inputs = [10, 20].map(|ts| {
            let mut records = bodies(ts, &[r#"{"name":"n"}"#]);
            records[0].attrs = vec![("region".into(), AttrValue::Str("eu".into()))];
            Input {
                indexed: indexed.iter().map(|f| f.to_string()).collect(),
                ..Input::new(6, paths, records)
            }
        });
        let ledger = RequestLedger::new();
        merged(6, &inputs, |base| CompactorConfig {
            // Covers the trailer alone, so each section read is a GET.
            rlog_footer_probe_bytes: 16,
            request_ledger: Some(ledger.clone()),
            ..base
        })
        .await;
        ledger.report().catalog_read.requests
    }
    let plain = catalog_gets(&[], &[]).await;
    let listed = [path(&["name"], BodyPathType::Str)];
    assert_eq!(catalog_gets(&listed, &[]).await, plain);
    // One POSTINGS read for each of the two inputs.
    assert_eq!(catalog_gets(&[], &["region"]).await, plain + 2);
    assert_eq!(catalog_gets(&[indexed(&["name"])], &[]).await, plain + 2);
    assert_eq!(
        catalog_gets(&[indexed(&["name"])], &["region"]).await,
        plain + 2
    );
}

/// The scope an output's BLOOM is written under, recovered from an input that
/// has string body-path columns.
#[tokio::test]
async fn the_bloom_scope_is_recovered_beside_string_body_paths() {
    let name = path(&["name"], BodyPathType::Str);
    let undeclared = |declared: &[&str]| BloomScope::Undeclared {
        declared: declared.iter().map(|d| d.to_string()).collect(),
    };
    let attr = |n: &str| (FieldOrigin::Attribute, n.to_string());
    let body = || (FieldOrigin::BodyPath, encode_body_path(&name.path));
    // (attributes of the input the scope is read from, its scope, covered)
    let cases = [
        (
            vec!["host", "region"],
            BloomScope::All,
            vec![body(), attr("host"), attr("region")],
        ),
        (
            vec![],
            BloomScope::All,
            vec![body(), attr("host"), attr("region")],
        ),
        (
            vec!["host", "region"],
            undeclared(&[]),
            vec![attr("host"), attr("region")],
        ),
        (
            vec!["host", "region"],
            undeclared(&["region"]),
            vec![attr("host")],
        ),
        (vec!["host", "region"], BloomScope::Text, vec![]),
        // Nothing tells the two reduced scopes apart here, and the output goes
        // on covering what the other input brings.
        (
            vec![],
            undeclared(&["region"]),
            vec![attr("host"), attr("region")],
        ),
        (vec![], BloomScope::Text, vec![attr("host"), attr("region")]),
    ];
    for (attrs, scope, covered) in cases {
        let with = |attrs: &[&str], ts| {
            let mut records = bodies(ts, &[r#"{"name":"n"}"#]);
            records[0].attrs = attrs
                .iter()
                .map(|a| (a.to_string(), AttrValue::Str("v".into())))
                .collect();
            records
        };
        let source = Input {
            sort: Some((by_region(), 2)),
            scope: scope.clone(),
            ..Input::new(6, std::slice::from_ref(&name), with(&attrs, 10))
        };
        let other = Input::new(6, &[], with(&["host", "region"], 20));
        for inputs in [[source.clone(), other.clone()], [other, source]] {
            let part = merged_one(6, &inputs).await;
            assert_eq!(part.covered(), covered, "{attrs:?} under {scope:?}");
        }
    }
}

/// 1,200 distinct paths over two inputs: the output lists the first 1,000 by
/// path and type, says how many it left out, and loses no attribute.
#[tokio::test]
async fn a_union_past_the_column_cap_leaves_the_overflow_unlisted() {
    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Captured {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("log").extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let keys: Vec<String> = (0..1_200).map(|n| format!("k{n:04}")).collect();
    let of = |keys: &[String]| -> Vec<BodyPathColumn> {
        keys.iter()
            .map(|k| path(&[k.as_str()], BodyPathType::I64))
            .collect()
    };
    let records = |first| {
        let mut records = bodies(first, &[r#"{"k0000":1,"k0999":2,"k1000":3}"#, "text"]);
        for r in &mut records {
            r.attrs = vec![
                ("code".into(), AttrValue::I64(first)),
                ("region".into(), AttrValue::Str("eu".into())),
            ];
        }
        records
    };
    let inputs = [
        Input::new(6, &of(&keys[600..]), records(10)),
        Input::new(6, &of(&keys[..600]), records(20)),
    ];
    let log = Captured::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .finish();
    let part = {
        let _guard = tracing::subscriber::set_default(subscriber);
        merged_one(6, &inputs).await
    };
    assert_eq!(part.footer.body_paths, listed(&of(&keys[..1_000])));
    assert_eq!(part.dir.entries(), []);
    assert_eq!(
        part.values(&part.footer.body_paths[999]),
        BTreeMap::from([(10, int(2)), (11, None), (20, int(2)), (21, None)])
    );
    let want: Vec<LogRecord> = inputs.into_iter().flat_map(|i| i.records).collect();
    let mut got = part.records();
    for r in &mut got {
        r.attrs.sort_by(|a, b| a.0.cmp(&b.0));
    }
    assert_eq!(got, want);
    let log = String::from_utf8(log.0.lock().expect("log").clone()).expect("utf-8");
    assert_eq!(log.matches("left_out=200").count(), 1, "{log}");
}

/// A body: JSON that has the declared paths often, or text that does not parse.
fn arb_body() -> impl Strategy<Value = String> {
    let leaf = prop_oneof![
        any::<i64>().prop_map(|v| v.to_string()),
        "[a-z\u{e9}]{0,4}".prop_map(|v| format!("\"{v}\"")),
        any::<bool>().prop_map(|v| v.to_string()),
        Just("null".to_string()),
        Just("1.5".to_string()),
        Just(r#""\u00e9\n""#.to_string()),
    ];
    let object = proptest::collection::vec(("[ab]", leaf), 0..4).prop_map(|members| {
        let members: Vec<String> = members
            .into_iter()
            .map(|(k, v)| format!("\"{k}\":{v}"))
            .collect();
        format!("{{{}}}", members.join(","))
    });
    prop_oneof![
        6 => (object.clone(), object.clone()).prop_map(|(a, b)| {
            format!("{{\"a\":{a},\"b\":{b},\"c\":true}}")
        }),
        2 => object,
        1 => (0..20usize, Just(r#"{"a":{"b":"cut off"}}"#))
            .prop_map(|(n, t)| t[..n].to_string()),
        1 => "[a-z ]{0,8}",
    ]
}

/// Every path [`arb_body`] can hold a value at, under every type.
fn all_paths() -> Vec<BodyPathColumn> {
    [
        &["a"] as &[&str],
        &["b"],
        &["c"],
        &["a", "a"],
        &["a", "b"],
        &["b", "a"],
    ]
    .iter()
    .flat_map(|keys| {
        [BodyPathType::Str, BodyPathType::I64, BodyPathType::Bool]
            .into_iter()
            .map(|ty| path(keys, ty))
    })
    .collect()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    /// A merge in which one input lists the paths gives every row the cell its
    /// own input's writer gives it when every input lists them, and is then the
    /// same sections, byte for byte.
    #[test]
    fn backfilled_values_equal_ingest_extracted_values(
        inputs in proptest::collection::vec(proptest::collection::vec(arb_body(), 1..12), 2..5),
        listing in any::<prop::sample::Index>(),
    ) {
        let paths = all_paths();
        let listing = listing.index(inputs.len());
        let inputs = |only: Option<usize>| -> Vec<Input> {
            inputs
                .iter()
                .enumerate()
                .map(|(i, texts)| {
                    let records = (0i64..)
                        .zip(texts)
                        .map(|(n, b)| log_record((n % 3) as u32, n * 10 + i as i64, b))
                        .collect();
                    match only {
                        Some(o) if o != i => Input::new(5 + (i % 2) as u16, &[], records),
                        _ => Input::new(6, &paths, records),
                    }
                })
                .collect()
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let (ingested, all, one) = runtime.block_on(async {
            let (store, _) = store_with(6, &inputs(None)).await;
            let mut ingested = Vec::new();
            for key in input_keys(store.as_ref()).await {
                ingested.push(Object::open(get_full(store.as_ref(), &key).await.to_vec()));
            }
            let all = merged_one(6, &inputs(None)).await;
            (ingested, all, merged_one(6, &inputs(Some(listing))).await)
        });
        for p in listed(&paths) {
            let want: BTreeMap<_, _> = ingested.iter().flat_map(|o| o.values(&p)).collect();
            prop_assert_eq!(&one.values(&p), &want, "{:?}", p);
            prop_assert_eq!(&all.values(&p), &want, "{:?}", p);
        }
        prop_assert_eq!(&one.footer.body_paths, &all.footer.body_paths);
        prop_assert_eq!(one.section(kind::FIELD_DIR), all.section(kind::FIELD_DIR));
        prop_assert_eq!(one.section(kind::SKIP_IDX), all.section(kind::SKIP_IDX));
    }
}

/// How a merge reads its rows.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Route {
    Resident,
    FetchPerPass,
    Cursor,
    TwoLevel,
    Scatter,
}

const INPUTS: i64 = 60;
const STREAMS: i64 = 40;

/// Record `n` of a stream in input `i`. The timestamps of the inputs
/// interleave within every stream, and one names its record.
fn route_record(i: i64, s: i64, n: i64) -> LogRecord {
    let ts = (n * STREAMS + s) * INPUTS + i;
    let body = match ts % 7 {
        0 => format!("plain {ts}"),
        1 => format!(r#"{{"user":{{"id":"{ts}","name":{ts}}}}}"#),
        _ => format!(
            r#"{{"user":{{"id":{ts},"name":"n{ts}"}},"ok":{}}}"#,
            ts % 2 == 0
        ),
    };
    let mut r = log_record(s as u32, ts, &body);
    r.attrs = vec![("region".into(), AttrValue::Str(format!("r{}", ts % 3)))];
    r
}

/// What [`route_record`]'s body holds at each of [`route_paths`].
fn route_values(ts: i64) -> [Option<ColumnValue>; 3] {
    match ts % 7 {
        0 | 1 => [None, None, None],
        _ => [
            Some(ColumnValue::Bool(ts % 2 == 0)),
            int(ts),
            text(format!("n{ts}")),
        ],
    }
}

fn route_paths() -> [BodyPathColumn; 3] {
    [
        path(&["ok"], BodyPathType::Bool),
        path(&["user", "id"], BodyPathType::I64),
        indexed(&["user", "name"]),
    ]
}

/// Sixty inputs of forty streams. One in three lists the paths, another is
/// RLOG 6 without them, the third RLOG 5. No listing input lists all three.
fn route_inputs(keyed: bool) -> Vec<Input> {
    let [ok, id, name] = route_paths();
    (0..INPUTS)
        .map(|i| {
            let records = (0..STREAMS)
                .flat_map(|s| (0..2).map(move |n| route_record(i, s, n)))
                .collect();
            let (version, paths) = match i % 6 {
                0 => (6, vec![id.clone(), ok.clone()]),
                3 => (6, vec![name.clone(), id.clone()]),
                1 | 4 => (6, Vec::new()),
                _ => (5, Vec::new()),
            };
            Input {
                sort: keyed.then(|| (by_region(), 1)),
                ..Input::new(version, &paths, records)
            }
        })
        .collect()
}

/// The footers of the scratch runs under `dir`. A run being read may have lost
/// earlier sections already, not its footer.
fn scratch_runs(dir: &Path, out: &mut Vec<footer::LogFooter>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        if entry.path().is_dir() {
            scratch_runs(&entry.path(), out);
        } else if let Ok(bytes) = std::fs::read(entry.path())
            && let Ok(footer) = footer::open(&bytes)
        {
            out.push(footer);
        }
    }
}

/// Compacts [`route_inputs`] on `route`, checks that the merge took it, and
/// that every row of every part has the values of its own body. Returns the
/// parts' bytes.
async fn check_route(route: Route, keyed: bool) -> Vec<Vec<u8>> {
    let inputs = route_inputs(keyed);
    let (store, base) = store_with(6, &inputs).await;
    let scratch = tempfile::tempdir().expect("scratch");
    let ledger = RequestLedger::new();
    let tracker = MergeMemoryTracker::new();
    let base = CompactorConfig {
        merge_memory_tracker: Some(tracker.clone()),
        rlog_l1_part_memory_target_bytes: Some(256 << 10),
        rlog_max_l1_part_bytes: Some(256 << 10),
        request_ledger: Some(ledger.clone()),
        rlog_scatter_route: false,
        ..base
    };
    let scratch_dir = Some(scratch.path().join("runs"));
    let config = match route {
        Route::Resident => base,
        Route::FetchPerPass => CompactorConfig {
            // Holds a pass over every block, and one input's raw bytes but
            // not all sixty's.
            merge_resident_ceiling_bytes: Some(2664 << 10),
            input_read_concurrency: 1,
            ..base
        },
        Route::Cursor => CompactorConfig {
            merge_resident_ceiling_bytes: Some(1),
            ..base
        },
        Route::TwoLevel => CompactorConfig {
            merge_resident_ceiling_bytes: Some(1536 << 10),
            geometry_floor_decoded_rows: 0,
            rlog_run_memory_target_bytes: 64 << 10,
            level1_workers: Some(2),
            scratch_dir,
            ..base
        },
        Route::Scatter => CompactorConfig {
            rlog_scatter_route: true,
            rlog_scatter_min_unit_rows: Some(0),
            scratch_dir,
            ..base
        },
    };
    let runs = Arc::new(AtomicUsize::new(0));
    let (seen, dir) = (Arc::clone(&runs), scratch.path().to_path_buf());
    let counting = CountingStore::new(store.clone()).with_after_put(move |key| {
        if !key.contains("/l1/") {
            return;
        }
        let mut open = Vec::new();
        scratch_runs(&dir, &mut open);
        for run in &open {
            assert_eq!(run.version, 6);
            assert_eq!(run.body_paths, [], "a scratch run lists no path");
        }
        seen.fetch_max(open.len(), Ordering::Relaxed);
    });
    let rec = compact(&counting, &config).await;
    let report = ledger.report();
    let took = |r: &RunRequestReport| {
        if r.scatter_rows > 0 {
            Route::Scatter
        } else if r.level1_groups > 0 {
            Route::TwoLevel
        } else if r.merge_resident_bytes > 0 {
            Route::Resident
        } else if r.merge_passes > 0 {
            Route::FetchPerPass
        } else {
            Route::Cursor
        }
    };
    assert_eq!(took(&report), route, "{report:?}");
    assert_eq!(runs.load(Ordering::Relaxed) > 0, route == Route::TwoLevel);
    // The stored-size cap equals the memory target, as the binaries set it.
    assert_eq!(tracker.probes_run(), 0, "a stored-size probe ran");

    let paths = listed(&route_paths());
    let bytes = part_objects(store.as_ref(), &rec).await;
    assert!(bytes.len() > 2, "{} parts", bytes.len());
    let mut rows = 0;
    for part in bytes.iter().cloned().map(Object::open) {
        assert_eq!(part.footer.body_paths, paths);
        let columns = paths.iter().map(|p| part.values(p));
        let columns: Vec<_> = columns.collect();
        for r in part.records() {
            let want = route_values(r.ts_ns);
            for (column, want) in columns.iter().zip(want) {
                assert_eq!(column[&r.ts_ns], want, "row {}", r.ts_ns);
            }
            rows += 1;
        }
    }
    assert_eq!(rows, INPUTS * STREAMS * 2);
    bytes
}

/// Every value sits in its own record's row, whatever read the rows, and the
/// parts are cut at the same rows as the resident merge's.
async fn check_against_resident(route: Route, keyed: bool) {
    let got = check_route(route, keyed).await;
    let want = check_route(Route::Resident, keyed).await;
    assert!(got == want, "{route:?} parts differ from the resident ones");
}

#[tokio::test]
async fn the_resident_route_backfills_each_row_from_its_own_body() {
    check_route(Route::Resident, false).await;
    check_route(Route::Resident, true).await;
}

#[tokio::test]
async fn the_fetch_per_pass_route_backfills_each_row_from_its_own_body() {
    check_against_resident(Route::FetchPerPass, false).await;
    check_route(Route::FetchPerPass, true).await;
}

#[tokio::test]
async fn the_cursor_route_backfills_each_row_from_its_own_body() {
    check_against_resident(Route::Cursor, false).await;
    check_route(Route::Cursor, true).await;
}

/// The scratch runs of the first level list no path; the published parts do.
#[tokio::test]
async fn the_two_level_route_backfills_each_row_from_its_own_body() {
    check_against_resident(Route::TwoLevel, false).await;
    check_route(Route::TwoLevel, true).await;
}

/// The route takes no keyed input.
#[tokio::test]
async fn the_scatter_route_backfills_each_row_from_its_own_body() {
    check_against_resident(Route::Scatter, false).await;
}

/// The scatter route's column cap leaves room for the body paths, which take
/// their columns first: the 999 attributes and one path of each input fit, the
/// two paths of the union do not, so the unit falls back, and the part it
/// publishes keeps every attribute.
#[tokio::test]
async fn the_scatter_route_counts_the_listed_paths_against_the_column_cap() {
    let [a, b] = ["a", "b"].map(|k| path(&[k], BodyPathType::I64));
    let records = |first: i64| -> Vec<LogRecord> {
        let mut r = log_record(0, first, r#"{"a":1,"b":2}"#);
        r.attrs = (0..999)
            .map(|n| (format!("attr{n:04}"), AttrValue::I64(first + n)))
            .collect();
        vec![r]
    };
    for (second, union, reason) in [
        (&a, vec![a.clone()], None),
        (&b, vec![a.clone(), b.clone()], Some("column_pairs")),
    ] {
        let inputs = [
            Input::new(6, std::slice::from_ref(&a), records(10)),
            Input::new(6, std::slice::from_ref(second), records(20)),
        ];
        let scratch = tempfile::tempdir().expect("scratch");
        let ledger = RequestLedger::new();
        let parts = merged(6, &inputs, |base| CompactorConfig {
            rlog_scatter_route: true,
            rlog_scatter_min_unit_rows: Some(0),
            scratch_dir: Some(scratch.path().join("runs")),
            request_ledger: Some(ledger.clone()),
            ..base
        })
        .await;
        assert_eq!(ledger.report().fallback_reason, reason);
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].footer.body_paths, listed(&union));
        let mut got = parts[0].records();
        for r in &mut got {
            r.attrs.sort_by(|a, b| a.0.cmp(&b.0));
        }
        assert_eq!(got, [records(10), records(20)].concat());
    }
}

/// The stored-size target counts the string columns: a part closes on its
/// encoded bytes within `CompactorConfig::max_l1_part_bytes`'s band though the
/// object holds nearly every body twice.
#[tokio::test]
async fn the_stored_size_target_holds_with_listed_string_paths() {
    const TARGET: u64 = 64 << 10;
    let name = path(&["name"], BodyPathType::Str);
    let mut seed = 0x9E37_79B9_7F4A_7C15u64;
    let mut line = |ts: i64| {
        let token: String = (0..600)
            .map(|_| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                char::from(b'0' + (seed >> 32) as u8 % 75)
            })
            .map(|c| if c == '\\' { 'z' } else { c })
            .collect();
        log_record(0, ts, &format!(r#"{{"name":"{token}"}}"#))
    };
    let inputs = [
        Input::new(
            6,
            std::slice::from_ref(&name),
            (0..300).map(&mut line).collect(),
        ),
        Input::new(6, &[], (300..600).map(&mut line).collect()),
    ];
    let record_charge = 2 * inputs[0].records[0].body.len() as u64 + 256;
    let parts = merged(6, &inputs, |base| CompactorConfig {
        max_l1_part_bytes: TARGET,
        ..base
    })
    .await;
    assert!(parts.len() > 5, "{} parts", parts.len());
    for part in &parts[..parts.len() - 1] {
        let size = part.bytes.len() as u64;
        let band = TARGET..=TARGET + (4 << 10) + record_charge;
        assert!(band.contains(&size), "{size} outside {band:?}");
    }
}

/// An erasure rewrite leaves no copy of an erased record's body values: not in
/// a body-path column, not in POSTINGS or SKIP_IDX, not in any other section.
/// BLOCKS is checked by its decoded values and bodies, not by its bytes. The
/// records it keeps have theirs.
#[tokio::test]
async fn an_erasure_rewrite_leaves_no_copy_of_an_erased_body_value() {
    const SECRET: &str = "erasedsubject";
    const SECRET_ID: i64 = 987_654_321_012;
    let id = path(&["id"], BodyPathType::I64);
    let name = indexed(&["name"]);
    let line = |ts: i64, who: &str, id: i64| {
        let mut r = log_record(0, ts, &format!(r#"{{"id":{id},"name":"{who}"}}"#));
        let subject = if who == SECRET { "bob" } else { "ann" };
        r.attrs = vec![("subject".into(), AttrValue::Str(subject.into()))];
        r
    };
    let inputs = [
        Input::new(
            6,
            &[id.clone(), name.clone()],
            vec![line(10, "k1", 1), line(11, SECRET, SECRET_ID)],
        ),
        Input::new(5, &[], vec![line(20, SECRET, SECRET_ID), line(21, "k2", 2)]),
    ];
    // Every section, decoded, that holds the text or the number.
    let copies = |o: &Object| -> Vec<u32> {
        let holds = |raw: &[u8]| {
            raw.windows(SECRET.len()).any(|w| w == SECRET.as_bytes())
                || raw.windows(8).any(|w| w == SECRET_ID.to_le_bytes())
        };
        let mut kinds: Vec<u32> = o.footer.sections.iter().map(|d| d.kind).collect();
        kinds.retain(|&k| k != kind::BLOCKS && holds(&o.section(k).expect("section")));
        kinds
    };
    // The I64 maxima of `id`'s column in SKIP_IDX.
    let id_max = |o: &Object| -> Vec<i64> {
        let column = o.body_path_entry(&id).column_id;
        let raw = o.section(kind::SKIP_IDX).expect("SKIP_IDX");
        let skip = SkipIndex::decode(&raw, 1 << 20).expect("decode");
        let stats = skip.l0.iter().flat_map(|e| &e.stats);
        stats
            .filter(|s| s.column_id == column)
            .map(|s| s.max_bits as i64)
            .collect()
    };

    let (store, config) = store_with(6, &inputs).await;
    let keys = input_keys(store.as_ref()).await;
    let mut listing = Vec::new();
    for key in keys {
        let object = Object::open(get_full(store.as_ref(), &key).await.to_vec());
        if !object.footer.body_paths.is_empty() {
            listing.push(object);
        }
    }
    let [listing] = &listing[..] else {
        panic!("one input lists the paths");
    };
    let column = listing.body_path_entry(&name).column_id;
    assert_eq!(listing.postings(column, SECRET), Some(vec![0]));
    assert_eq!(id_max(listing), [SECRET_ID]);
    assert!(copies(listing).contains(&kind::POSTINGS));

    let request_id = Uuid::from_u128(0x5762);
    let request = PendingErasureRequest {
        request_key: keys::erasure_request_key(&tenant_hash(), Signal::Logs, request_id)
            .expect("dreq key"),
        request: ErasureRequest {
            format_version: 1,
            tenant_hash: tenant_hash().0.to_vec(),
            signal: ravel_commit::signal::to_proto(Signal::Logs) as i32,
            request_id: request_id.to_string(),
            created_unix_ns: 0,
            predicate: vec![ErasurePredicateMatcher {
                key: "subject".to_string(),
                value: "bob".to_string(),
            }],
            window_start_ns: 0,
            window_end_ns: 0,
            reason: String::new(),
        },
    };
    let outcome = erasure_rewrite_bucket(
        store.as_ref(),
        &clock(),
        &config,
        &NoLeases,
        &logs_bucket(),
        std::slice::from_ref(&request),
        &mut MaintainMemo::with_default_interval(),
    )
    .await
    .expect("erase");
    assert!(
        matches!(outcome, ErasureRewriteOutcome::Rewritten { .. }),
        "{outcome:?}"
    );
    let b = logs_bucket();
    let prefix =
        keys::commit_shard_hour_prefix(&b.tenant_hash, b.signal, b.shard, b.ingest_hour_bucket)
            .expect("prefix");
    let mut parts = Vec::new();
    for meta in list_all(store.as_ref(), &prefix).await.expect("list") {
        if let Ok(BucketEntry::RewriteRecord(_)) = keys::partition_bucket_entry(&meta.key) {
            let raw = get_full(store.as_ref(), &meta.key).await;
            let rec = RewriteRecord::decode(raw.as_ref()).expect("rewrite record");
            for part in &rec.parts {
                let key = keys::reconstruct_rewrite_part_key(&rec, part).expect("part key");
                parts.push(Object::open(get_full(store.as_ref(), &key).await.to_vec()));
            }
        }
    }
    let [part] = &parts[..] else {
        panic!("one part, got {}", parts.len());
    };
    assert_eq!(part.footer.body_paths, listed(&[id.clone(), name.clone()]));
    assert_eq!(
        part.values(&listed(std::slice::from_ref(&id))[0]),
        BTreeMap::from([(10, int(1)), (21, int(2))])
    );
    assert_eq!(
        part.values(&listed(std::slice::from_ref(&name))[0]),
        BTreeMap::from([(10, text("k1")), (21, text("k2"))])
    );
    assert_eq!(part.section(kind::POSTINGS), None);
    assert_eq!(id_max(part), [2]);
    assert_eq!(copies(part), Vec::<u32>::new());
    let bodies: Vec<_> = part.records().into_iter().map(|r| r.body).collect();
    assert!(!bodies.iter().any(|b| b.contains(SECRET)), "{bodies:?}");
}
