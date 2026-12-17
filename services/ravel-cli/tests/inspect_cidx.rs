//! `ravel-cli inspect cidx` (ADR-5255): reads one count-index object through
//! the ranged reader path and prints its header, OBJECTS, META and term
//! count; `--term` prints a term's counts and `--verify` runs every
//! whole-object check. Corrupt and incompatible objects exit with distinct
//! codes.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use ravel_cli::cidx::{
    CidxInspectOptions, CidxSource, EXIT_BLAKE3_MISMATCH, EXIT_CORRUPT, EXIT_INCOMPATIBLE,
    inspect_cidx,
};
use ravel_codec::count_index::CountIndexBuilder;
use ravel_codec::didx::{
    self, CountIndexBinding, CountIndexMeta, CoveredObject, EncodedCountIndex, TAIL_READ_BYTES,
    TailRead, encode_count_index, section_kind,
};
use ravel_codec::tokenizer::TOKENIZER_ID;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, MultipartUpload, ObjectMeta,
    ObjectStoreBackend, PageToken, PutOptions, PutOutcome, StoreError,
};

const BINDING: CountIndexBinding = CountIndexBinding {
    tenant_hash: [0x11; 16],
    signal: 2,
    shard: 3,
    ingest_hour: 496_953,
    input_set_hash: [0x22; 32],
};

/// Builds and encodes a count index over `blocks`, each a list of rows of
/// tokens, covered by `objects` objects holding the given block counts.
fn encode(blocks: &[Vec<Vec<&str>>], object_blocks: &[u32]) -> EncodedCountIndex {
    let mut b = CountIndexBuilder::new(1 << 22, TOKENIZER_ID).expect("builder");
    for rows in blocks {
        b.begin_block().expect("begin");
        for row in rows {
            b.add_row(row.iter().map(|t| t.as_bytes())).expect("row");
        }
        b.end_block().expect("end");
    }
    let output = b.finish(blocks.len() as u64, 1 << 24).expect("finish");
    let objects: Vec<CoveredObject> = object_blocks
        .iter()
        .enumerate()
        .map(|(i, &block_count)| CoveredObject {
            content_hash: *blake3::hash(&(i as u64).to_le_bytes()).as_bytes(),
            block_count,
        })
        .collect();
    let meta = CountIndexMeta {
        builder_budget_bytes: 1 << 20,
        builder_id: "inspect-test".to_string(),
    };
    encode_count_index(&BINDING, &objects, &output, &meta).expect("encodes")
}

/// Four blocks over two objects: `error` in blocks 0 (2 rows) and 2 (3
/// rows), `disk` in 0 and 3, `warn` in 1, `net` in 2.
fn small() -> EncodedCountIndex {
    encode(
        &[
            vec![vec!["error", "disk"], vec!["error"]],
            vec![vec!["warn"]],
            vec![vec!["error", "net"], vec!["error"], vec!["error"]],
            vec![vec!["disk"]],
        ],
        &[2, 2],
    )
}

/// 2,000 one-block objects: OBJECTS alone is 72,004 bytes, past the tail
/// read, so the parse asks for more.
fn large() -> EncodedCountIndex {
    let blocks: Vec<Vec<Vec<&str>>> = (0..2000).map(|_| vec![vec!["common"]]).collect();
    encode(&blocks, &[1; 2000])
}

fn write(dir: &tempfile::TempDir, name: &str, bytes: &[u8]) -> PathBuf {
    let path = dir.path().join(name);
    std::fs::write(&path, bytes).expect("writes");
    path
}

fn run(path: &Path, extra: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_ravel-cli"))
        .args(["--store", "memory", "inspect", "cidx"])
        .arg(path)
        .args(extra)
        .output()
        .expect("ravel-cli runs")
}

fn stdout(o: &Output) -> String {
    String::from_utf8(o.stdout.clone()).expect("utf8")
}

fn stderr(o: &Output) -> String {
    String::from_utf8(o.stderr.clone()).expect("utf8")
}

fn parsed(bytes: &[u8]) -> Box<didx::ParsedTail> {
    match didx::parse_tail(bytes, bytes.len() as u64, &BINDING).expect("parses") {
        TailRead::Parsed(p) => p,
        TailRead::NeedMore(r) => panic!("whole object asked for {r:?}"),
    }
}

#[test]
fn inspect_cidx_prints_header_and_terms() {
    let enc = small();
    let dir = tempfile::tempdir().expect("tempdir");
    let path = write(&dir, "small.cidx", &enc.bytes);
    let out = run(&path, &[]);
    let text = stdout(&out);
    assert_eq!(out.status.code(), Some(0), "stderr: {}", stderr(&out));
    let tables = hex::encode(TOKENIZER_ID.tables);
    let size = enc.bytes.len();
    for line in [
        format!("object_size: {size}"),
        "container_version: 1".into(),
        "kind: 1".into(),
        "grammar_version: 1".into(),
        format!("tenant_hash: {}", "11".repeat(16)),
        "signal: 2".into(),
        "shard: 3".into(),
        "ingest_hour: 496953".into(),
        format!("input_set_hash: {}", "22".repeat(32)),
        "binding_kind: 1".into(),
        "column_id: body".into(),
        "token_class: 1".into(),
        format!("tokenizer_id: rules={} tables={tables}", TOKENIZER_ID.rules),
        "objects: 2".into(),
        format!(
            "  object content_hash={} block_count=2",
            blake3::hash(&0u64.to_le_bytes()).to_hex()
        ),
        format!(
            "  object content_hash={} block_count=2",
            blake3::hash(&1u64.to_le_bytes()).to_hex()
        ),
        "total_blocks: 4".into(),
        "rule: CI(1/16, 4096)".into(),
        "builder_budget_bytes: 1048576".into(),
        "builder_id: inspect-test".into(),
        "term_count: 4".into(),
        "dict_blocks: 1".into(),
        // A small object: the tail read is the whole object, and nothing else.
        format!("read: tail [0, {size})"),
    ] {
        assert_eq!(
            text.lines().filter(|l| *l == line).count(),
            1,
            "line {line:?} once in:\n{text}"
        );
    }
    assert_eq!(text.lines().filter(|l| l.starts_with("read: ")).count(), 1);
}

#[test]
fn inspect_cidx_term_counts_exact() {
    let enc = small();
    let dir = tempfile::tempdir().expect("tempdir");
    let path = write(&dir, "small.cidx", &enc.bytes);

    let out = run(&path, &["--term", "error"]);
    assert_eq!(out.status.code(), Some(0), "stderr: {}", stderr(&out));
    let text = stdout(&out);
    let at = text
        .lines()
        .position(|l| l.starts_with("term "))
        .expect("term line");
    let lines: Vec<&str> = text.lines().skip(at).take(3).collect();
    assert_eq!(
        lines,
        [
            "term \"error\": df=2 rows_total=5",
            "  block=0 rows=2",
            "  block=2 rows=3"
        ]
    );
    assert!(!text.contains("  block=1 "), "{text}");
    // The tail read held the whole object: the DICT block and payload come
    // from it, with no read of their own.
    let reads: Vec<&str> = text.lines().filter(|l| l.starts_with("read: ")).collect();
    assert_eq!(reads, [format!("read: tail [0, {})", enc.bytes.len())]);

    let out = run(&path, &["--term", "disk"]);
    let text = stdout(&out);
    assert!(
        text.contains("term \"disk\": df=2 rows_total=2\n  block=0 rows=1\n  block=3 rows=1\n")
    );

    for absent in ["absent", "zzz", "a"] {
        let out = run(&path, &["--term", absent]);
        assert_eq!(out.status.code(), Some(0), "stderr: {}", stderr(&out));
        assert!(
            stdout(&out).contains(&format!("term {absent:?}: not indexed\n")),
            "{}",
            stdout(&out)
        );
    }
}

/// Flips a byte inside PAYLOAD: the tail parse does not read PAYLOAD, so the
/// plain inspect succeeds and `--term` and `--verify` both report it.
fn corrupt_payload(enc: &EncodedCountIndex) -> Vec<u8> {
    let p = parsed(&enc.bytes);
    let payload = p
        .directory()
        .iter()
        .find(|e| e.kind == section_kind::PAYLOAD)
        .expect("PAYLOAD");
    let mut bytes = enc.bytes.clone();
    bytes[payload.offset as usize] ^= 0x01;
    bytes
}

/// Rewrites the prefix's container version and its header crc32c, so every
/// check but the version passes.
fn with_container_version(enc: &EncodedCountIndex, version: u8) -> Vec<u8> {
    let mut bytes = enc.bytes.clone();
    let n = bytes.len();
    let prefix_at = u64::from_le_bytes(bytes[n - 16..n - 8].try_into().unwrap()) as usize;
    bytes[prefix_at + 4] = version;
    let header_len =
        u32::from_le_bytes(bytes[prefix_at + 8..prefix_at + 12].try_into().unwrap()) as usize;
    let header_start = prefix_at + didx::PREFIX_LEN;
    let crc = crc32c::crc32c_append(
        crc32c::crc32c(&bytes[prefix_at..prefix_at + 16]),
        &bytes[header_start..header_start + header_len],
    );
    bytes[prefix_at + 16..prefix_at + 20].copy_from_slice(&crc.to_le_bytes());
    bytes
}

#[test]
fn inspect_cidx_corrupt_and_incompatible_exit_codes() {
    let enc = small();
    let dir = tempfile::tempdir().expect("tempdir");

    let corrupt = write(&dir, "corrupt.cidx", &corrupt_payload(&enc));
    assert_eq!(run(&corrupt, &[]).status.code(), Some(0));
    let out = run(&corrupt, &["--verify"]);
    assert_eq!(out.status.code(), Some(EXIT_CORRUPT), "{}", stderr(&out));
    assert!(
        stderr(&out).contains("corrupt derived index, PAYLOAD: crc32c"),
        "{}",
        stderr(&out)
    );
    let text = stdout(&out);
    assert!(text.contains("crc32c PAYLOAD: stored="), "{text}");
    assert!(
        text.lines()
            .any(|l| l.starts_with("crc32c PAYLOAD:") && l.ends_with(" MISMATCH")),
        "{text}"
    );
    assert_eq!(
        text.lines().filter(|l| l.ends_with(" ok")).count(),
        7,
        "{text}"
    );
    // The term's own payload holds the flipped byte: the first payload is
    // the first term's, `disk`.
    let out = run(&corrupt, &["--term", "disk"]);
    assert_eq!(out.status.code(), Some(EXIT_CORRUPT), "{}", stderr(&out));
    assert!(stderr(&out).contains("corrupt derived index, PAYLOAD"));

    let incompatible = write(&dir, "v2.cidx", &with_container_version(&enc, 2));
    let out = run(&incompatible, &[]);
    assert_eq!(
        out.status.code(),
        Some(EXIT_INCOMPATIBLE),
        "{}",
        stderr(&out)
    );
    assert!(
        stderr(&out).contains("incompatible derived index: container version 2"),
        "{}",
        stderr(&out)
    );
    assert!(stdout(&out).is_empty());
    // The codes `inspect cidx --help` documents.
    assert_eq!(
        (EXIT_CORRUPT, EXIT_INCOMPATIBLE, EXIT_BLAKE3_MISMATCH),
        (3, 4, 5)
    );

    // A clean object passes --verify, and a wrong --expect-blake3 has its own code.
    let clean = write(&dir, "clean.cidx", &enc.bytes);
    let out = run(
        &clean,
        &["--verify", "--expect-blake3", &hex::encode(enc.blake3)],
    );
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let text = stdout(&out);
    assert!(text.contains("blake3_expected: match\n"), "{text}");
    assert!(
        text.contains("verify: ok, 4 entries and payloads decoded\n"),
        "{text}"
    );
    assert_eq!(
        text.lines().filter(|l| l.ends_with(" ok")).count(),
        8,
        "{text}"
    );
    let out = run(&clean, &["--verify", "--expect-blake3", &"00".repeat(32)]);
    assert_eq!(out.status.code(), Some(EXIT_BLAKE3_MISMATCH));
    assert!(stdout(&out).contains("blake3_expected: MISMATCH\n"));
}

#[test]
fn inspect_cidx_json_matches_text() {
    let enc = small();
    let dir = tempfile::tempdir().expect("tempdir");
    let path = write(&dir, "small.cidx", &enc.bytes);
    let flags = ["--term", "error", "--verify"];
    let text = stdout(&run(&path, &flags));
    let out = run(&path, &[&flags[..], &["--json"]].concat());
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).expect("one JSON object");
    let field = |name: &str| -> String {
        text.lines()
            .find_map(|l| l.strip_prefix(&format!("{name}: ")))
            .unwrap_or_else(|| panic!("{name} in text"))
            .to_string()
    };
    for (name, json) in [
        ("object_size", v["object_size"].to_string()),
        ("container_version", v["container_version"].to_string()),
        ("kind", v["kind"].to_string()),
        ("grammar_version", v["grammar_version"].to_string()),
        (
            "tenant_hash",
            v["binding"]["tenant_hash"].as_str().unwrap().into(),
        ),
        ("signal", v["binding"]["signal"].to_string()),
        ("shard", v["binding"]["shard"].to_string()),
        ("ingest_hour", v["binding"]["ingest_hour"].to_string()),
        (
            "input_set_hash",
            v["binding"]["input_set_hash"].as_str().unwrap().into(),
        ),
        ("binding_kind", v["binding"]["binding_kind"].to_string()),
        (
            "column_id",
            v["binding"]["column_id"].as_str().unwrap().into(),
        ),
        ("token_class", v["binding"]["token_class"].to_string()),
        (
            "objects",
            v["objects"].as_array().unwrap().len().to_string(),
        ),
        ("total_blocks", v["total_blocks"].to_string()),
        (
            "builder_budget_bytes",
            v["meta"]["builder_budget_bytes"].to_string(),
        ),
        (
            "builder_id",
            v["meta"]["builder_id"].as_str().unwrap().into(),
        ),
        ("term_count", v["term_count"].to_string()),
        ("dict_blocks", v["dict_blocks"].to_string()),
        ("blake3", v["verify"]["blake3"].as_str().unwrap().into()),
    ] {
        assert_eq!(field(name), json, "{name}");
    }
    assert_eq!(
        field("rule"),
        format!(
            "CI(1/{}, {})",
            v["meta"]["rule_divisor"], v["meta"]["rule_cap"]
        )
    );
    assert_eq!(
        field("tokenizer_id"),
        format!(
            "rules={} tables={}",
            v["binding"]["tokenizer_rules"],
            v["binding"]["tokenizer_tables"].as_str().unwrap()
        )
    );
    assert_eq!(v["verify"]["blake3"], hex::encode(enc.blake3));
    assert_eq!(v["verify"]["crcs"].as_array().unwrap().len(), 8);
    assert_eq!(v["verify"]["entries_verified"], 4);
    assert_eq!(v["term"]["df"], 2);
    assert_eq!(v["term"]["rows_total"], 5);
    assert_eq!(
        v["term"]["blocks"],
        serde_json::json!([{"block": 0, "rows": 2}, {"block": 2, "rows": 3}])
    );
    let objects = v["objects"].as_array().unwrap();
    let text_objects: Vec<String> = text
        .lines()
        .filter_map(|l| l.strip_prefix("  object "))
        .map(str::to_string)
        .collect();
    let json_objects: Vec<String> = objects
        .iter()
        .map(|o| {
            format!(
                "content_hash={} block_count={}",
                o["content_hash"].as_str().unwrap(),
                o["block_count"]
            )
        })
        .collect();
    assert_eq!(text_objects, json_objects);
    let text_reads: Vec<&str> = text.lines().filter(|l| l.starts_with("read: ")).collect();
    let json_reads: Vec<String> = v["reads"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            format!(
                "read: {} [{}, {})",
                r["purpose"].as_str().unwrap(),
                r["start"],
                r["end"]
            )
        })
        .collect();
    assert_eq!(text_reads, json_reads);
}

/// Records every GET's range.
struct Counting {
    inner: MemoryStore,
    gets: Mutex<Vec<GetRange>>,
}

#[async_trait::async_trait]
impl ObjectStoreBackend for Counting {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }
    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.gets.lock().unwrap().push(range);
        self.inner.get(key, range).await
    }
    async fn put_multipart<'a>(
        &'a self,
        key: &str,
    ) -> Result<Box<dyn MultipartUpload + 'a>, StoreError> {
        self.inner.put_multipart(key).await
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

#[tokio::test]
async fn inspect_cidx_reads_by_range_with_need_more() {
    let enc = large();
    let size = enc.bytes.len() as u64;
    assert!(size > TAIL_READ_BYTES, "{size}");
    let store = Arc::new(Counting {
        inner: MemoryStore::new(),
        gets: Mutex::new(Vec::new()),
    });
    let key = "t/fixture/l/cidx/0003/x.cidx";
    store
        .put(key, Bytes::from(enc.bytes.clone()), PutOptions::default())
        .await
        .expect("put");
    let source = CidxSource::Store {
        store: store.clone(),
        key: key.to_string(),
    };

    let report = inspect_cidx(&source, &CidxInspectOptions::default())
        .await
        .expect("inspects");
    assert_eq!(report.objects.len(), 2000);
    assert_eq!(report.total_blocks, 2000);
    let p = parsed(&enc.bytes);
    let objects_at = p
        .directory()
        .iter()
        .find(|e| e.kind == section_kind::OBJECTS)
        .expect("OBJECTS")
        .offset;
    let tail_start = size - TAIL_READ_BYTES;
    assert!(objects_at < tail_start);
    // Exactly a suffix read, then the one range the parse names.
    assert_eq!(
        *store.gets.lock().unwrap(),
        [
            GetRange::Suffix(TAIL_READ_BYTES),
            GetRange::Range(objects_at, tail_start)
        ]
    );
    let reads: Vec<(&str, u64, u64)> = report
        .reads
        .iter()
        .map(|r| (r.purpose, r.start, r.end))
        .collect();
    assert_eq!(
        reads,
        [
            ("tail", tail_start, size),
            ("need_more", objects_at, tail_start)
        ]
    );

    // --verify fetches exactly the bytes before what it holds.
    store.gets.lock().unwrap().clear();
    let report = inspect_cidx(
        &source,
        &CidxInspectOptions {
            verify: true,
            ..Default::default()
        },
    )
    .await
    .expect("verifies");
    let v = report.verify.expect("verify");
    assert_eq!(v.error, None);
    assert_eq!(v.blake3, hex::encode(enc.blake3));
    assert_eq!(
        *store.gets.lock().unwrap(),
        [
            GetRange::Suffix(TAIL_READ_BYTES),
            GetRange::Range(objects_at, tail_start),
            GetRange::Range(0, objects_at)
        ]
    );
}
