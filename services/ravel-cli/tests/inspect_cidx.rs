//! `ravel-cli inspect cidx` (ADR-5255): reads one count-index object through
//! the ranged reader path and prints its header, OBJECTS, META and term
//! count; `--term` prints a folded term's counts, `--top` the terms with the
//! highest df, and `--verify` runs every whole-object check. A store key is
//! compared with the header's binding. Corrupt and incompatible objects exit
//! with distinct codes.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use prost::Message;
use ravel_cli::cidx::{
    CidxInspectOptions, CidxSource, EXIT_BLAKE3_MISMATCH, EXIT_CORRUPT, EXIT_INCOMPATIBLE,
    KEY_FIELDS, inspect_cidx,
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
use ravel_proto::catalog::v1::DerivedIndexHeader;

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
        "key_binding: not checked against a key (a local file has none): tenant, signal, shard, hour, input_set_hash, blake3".into(),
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
        let text = stdout(&out);
        assert!(
            text.contains(&format!("no entry for {absent:?}\n")),
            "{text}"
        );
        assert!(!text.contains("not indexed"), "{text}");
    }
}

/// `--term` folds its word as `has_word` does: `Error` finds `error`.
#[test]
fn inspect_cidx_term_is_folded() {
    let enc = small();
    let dir = tempfile::tempdir().expect("tempdir");
    let path = write(&dir, "small.cidx", &enc.bytes);
    for word in ["Error", "ERROR", "  error!"] {
        let out = run(&path, &["--term", word]);
        assert_eq!(out.status.code(), Some(0), "stderr: {}", stderr(&out));
        let text = stdout(&out);
        assert!(
            text.contains(&format!("term_input: {word:?} folds to \"error\"\n")),
            "{text}"
        );
        assert!(
            text.contains(
                "term \"error\": df=2 rows_total=5\n  block=0 rows=2\n  block=2 rows=3\n"
            ),
            "{text}"
        );
    }
    let out = run(&path, &["--term", "Absent", "--json"]);
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).expect("json");
    assert_eq!(v["term"]["input"], "Absent");
    assert_eq!(v["term"]["term"], "absent");
    assert_eq!(v["term"]["has_entry"], false);
    assert!(stdout(&run(&path, &["--term", "Absent"])).contains("no entry for \"absent\"\n"));

    // Zero tokens or more than one is a usage error, before any read.
    for (word, want) in [
        ("", "folds to no word"),
        ("!!!", "folds to no word"),
        (
            "disk error",
            "folds to 2 words (\"disk\", \"error\"); give one",
        ),
    ] {
        let out = run(&path, &["--term", word]);
        assert_eq!(out.status.code(), Some(2), "{word:?}: {}", stderr(&out));
        assert!(stderr(&out).contains(want), "{word:?}: {}", stderr(&out));
        assert!(stdout(&out).is_empty());
    }
}

/// A 65-byte word folds to its first 64 bytes, the tokenizer's cap, and
/// finds the 64-byte term the index holds.
#[test]
fn inspect_cidx_term_of_65_bytes_is_cut_to_64() {
    let long = "a".repeat(64);
    let enc = encode(&[vec![vec![long.as_str(), "x"]]], &[1]);
    let dir = tempfile::tempdir().expect("tempdir");
    let path = write(&dir, "long.cidx", &enc.bytes);
    let word = "A".repeat(65);
    let out = run(&path, &["--term", &word]);
    assert_eq!(out.status.code(), Some(0), "stderr: {}", stderr(&out));
    let text = stdout(&out);
    assert!(
        text.contains(&format!("term_input: {word:?} folds to {long:?}\n")),
        "{text}"
    );
    assert!(
        text.contains(&format!(
            "term {long:?}: df=1 rows_total=1\n  block=0 rows=1\n"
        )),
        "{text}"
    );
}

/// `--top N`: the N entries with the highest df, ties by term bytes.
#[test]
fn inspect_cidx_top_terms() {
    let dir = tempfile::tempdir().expect("tempdir");
    let small_path = write(&dir, "small.cidx", &small().bytes);
    let out = run(&small_path, &["--top", "3"]);
    assert_eq!(out.status.code(), Some(0), "stderr: {}", stderr(&out));
    let text = stdout(&out);
    let at = text
        .lines()
        .position(|l| l == "top_terms: 3")
        .expect("top_terms");
    let lines: Vec<&str> = text.lines().skip(at + 1).take(4).collect();
    assert_eq!(
        lines,
        [
            "  top \"disk\": df=2 rows_total=2",
            "  top \"error\": df=2 rows_total=5",
            "  top \"net\": df=1 rows_total=1",
        ]
    );
    // More than the dictionary holds prints all of it.
    let out = run(&small_path, &["--top", "10", "--json"]);
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).expect("json");
    assert_eq!(
        v["top"],
        serde_json::json!([
            {"term": "disk", "df": 2, "rows_total": 2},
            {"term": "error", "df": 2, "rows_total": 5},
            {"term": "net", "df": 1, "rows_total": 1},
            {"term": "warn", "df": 1, "rows_total": 1},
        ])
    );
    assert_eq!(run(&small_path, &["--top", "0"]).status.code(), Some(2));
    assert!(!stdout(&run(&small_path, &[])).contains("top_terms"));

    let large_path = write(&dir, "large.cidx", &large().bytes);
    let out = run(&large_path, &["--top", "5"]);
    assert_eq!(out.status.code(), Some(0), "stderr: {}", stderr(&out));
    let text = stdout(&out);
    assert!(
        text.contains("top_terms: 1\n  top \"common\": df=2000 rows_total=2000\n"),
        "{text}"
    );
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
    let json = |o: &Output| -> serde_json::Value {
        serde_json::from_slice(&o.stdout).expect("stdout is one JSON object")
    };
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
    let out = run(&corrupt, &["--verify", "--json"]);
    assert_eq!(out.status.code(), Some(EXIT_CORRUPT), "{}", stderr(&out));
    let v = json(&out);
    assert!(
        v["verify"]["error"]
            .as_str()
            .unwrap()
            .contains("corrupt derived index, PAYLOAD: crc32c"),
        "{v}"
    );
    // The term's own payload holds the flipped byte: the first payload is
    // the first term's, `disk`.
    let out = run(&corrupt, &["--term", "disk"]);
    assert_eq!(out.status.code(), Some(EXIT_CORRUPT), "{}", stderr(&out));
    assert!(stderr(&out).contains("corrupt derived index, PAYLOAD"));
    // With no report to print, --json prints the error and its code.
    let out = run(&corrupt, &["--term", "disk", "--json"]);
    assert_eq!(out.status.code(), Some(EXIT_CORRUPT), "{}", stderr(&out));
    let v = json(&out);
    assert_eq!(v["exit_code"], EXIT_CORRUPT);
    assert!(
        v["error"]
            .as_str()
            .unwrap()
            .starts_with("corrupt derived index, PAYLOAD"),
        "{v}"
    );
    let out = run(&corrupt, &["--term", "a b", "--json"]);
    assert_eq!(out.status.code(), Some(2), "{}", stderr(&out));
    assert_eq!(json(&out)["exit_code"], 2);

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
    let out = run(&incompatible, &["--json"]);
    assert_eq!(out.status.code(), Some(EXIT_INCOMPATIBLE));
    assert_eq!(
        json(&out),
        serde_json::json!({
            "error": "incompatible derived index: container version 2",
            "exit_code": EXIT_INCOMPATIBLE,
        })
    );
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
    let out = run(
        &clean,
        &["--verify", "--expect-blake3", &"00".repeat(32), "--json"],
    );
    assert_eq!(out.status.code(), Some(EXIT_BLAKE3_MISMATCH));
    let v = json(&out);
    assert_eq!(v["verify"]["blake3_matches"], false);
    assert_eq!(v["verify"]["blake3"], hex::encode(enc.blake3));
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
    assert_eq!(
        v["key_check"],
        serde_json::json!({"key": null, "checked": []})
    );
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

/// Records every GET's range. With `shrink_total`, reports each object one
/// byte smaller than the bytes it returns.
struct Counting {
    inner: MemoryStore,
    gets: Mutex<Vec<GetRange>>,
    shrink_total: bool,
}

impl Counting {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: MemoryStore::new(),
            gets: Mutex::new(Vec::new()),
            shrink_total: false,
        })
    }

    fn take(&self) -> Vec<GetRange> {
        std::mem::take(&mut *self.gets.lock().unwrap())
    }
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
        let mut got = self.inner.get(key, range).await?;
        if self.shrink_total {
            got.total_size -= 1;
        }
        Ok(got)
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

/// The key of decision 4 for `binding` and `blake3`, with the logs prefix.
fn key_for(binding: &CountIndexBinding, signal: &str, blake3: &[u8; 32]) -> String {
    didx::cidx_key(
        &binding.tenant_hash,
        signal,
        binding.shard,
        binding.ingest_hour,
        &binding.input_set_hash,
        blake3,
    )
    .expect("key")
}

/// Puts `bytes` at `key` in a fresh counting store.
async fn stored(key: &str, bytes: &[u8]) -> (Arc<Counting>, CidxSource) {
    let store = Counting::new();
    store
        .put(key, Bytes::from(bytes.to_vec()), PutOptions::default())
        .await
        .expect("put");
    let source = CidxSource::Store {
        store: store.clone(),
        key: key.to_string(),
    };
    (store, source)
}

fn section(p: &didx::ParsedTail, kind: u8) -> std::ops::Range<u64> {
    let e = p
        .directory()
        .iter()
        .find(|e| e.kind == kind)
        .expect("section");
    e.offset..e.offset + e.len
}

fn reads_of(report: &ravel_cli::cidx::CidxReport) -> Vec<(&'static str, u64, u64)> {
    report
        .reads
        .iter()
        .map(|r| (r.purpose, r.start, r.end))
        .collect()
}

/// No two GETs of a list ask for an overlapping byte.
fn assert_no_byte_read_twice(gets: &[GetRange], size: u64) {
    let mut seen = vec![false; size as usize];
    for g in gets {
        let r = match *g {
            GetRange::Suffix(n) => size.saturating_sub(n)..size,
            GetRange::Range(s, e) => s..e,
            other => panic!("unexpected read {other:?}"),
        };
        for b in r {
            assert!(!seen[b as usize], "byte {b} read twice in {gets:?}");
            seen[b as usize] = true;
        }
    }
}

#[tokio::test]
async fn inspect_cidx_reads_by_range_with_need_more() {
    let enc = large();
    let size = enc.bytes.len() as u64;
    assert!(size > TAIL_READ_BYTES, "{size}");
    let key = key_for(&BINDING, "l", &enc.blake3);
    let (store, source) = stored(&key, &enc.bytes).await;

    let report = inspect_cidx(&source, &CidxInspectOptions::default())
        .await
        .expect("inspects");
    assert_eq!(report.objects.len(), 2000);
    assert_eq!(report.total_blocks, 2000);
    assert_eq!(
        report.key_check.checked,
        ["tenant", "signal", "shard", "hour", "input_set_hash"]
    );
    let text = ravel_cli::cidx::render_text(&report);
    assert!(
        text.contains("key_binding: matches the key on tenant, signal, shard, hour, input_set_hash; blake3 not checked without --verify\n"),
        "{text}"
    );
    let p = parsed(&enc.bytes);
    let objects_at = section(&p, section_kind::OBJECTS).start;
    let tail_start = size - TAIL_READ_BYTES;
    assert!(objects_at < tail_start);
    // Exactly a suffix read, then the one range the parse names.
    assert_eq!(
        store.take(),
        [
            GetRange::Suffix(TAIL_READ_BYTES),
            GetRange::Range(objects_at, tail_start)
        ]
    );
    assert_eq!(
        reads_of(&report),
        [
            ("tail", tail_start, size),
            ("need_more", objects_at, tail_start)
        ]
    );

    // --verify fetches exactly the bytes before what it holds, and checks
    // the key's blake3 segment too.
    let report = inspect_cidx(
        &source,
        &CidxInspectOptions {
            verify: true,
            ..Default::default()
        },
    )
    .await
    .expect("verifies");
    assert_eq!(report.key_check.checked, KEY_FIELDS);
    let v = report.verify.expect("verify");
    assert_eq!(v.error, None);
    assert_eq!(v.blake3, hex::encode(enc.blake3));
    assert_eq!(
        store.take(),
        [
            GetRange::Suffix(TAIL_READ_BYTES),
            GetRange::Range(objects_at, tail_start),
            GetRange::Range(0, objects_at)
        ]
    );
}

/// `--term` on an object past the tail read fetches the term's DICT block
/// and payload, and `--verify` after it reads none of those bytes again.
#[tokio::test]
async fn inspect_cidx_term_and_verify_read_each_byte_once() {
    let enc = large();
    let size = enc.bytes.len() as u64;
    let key = key_for(&BINDING, "l", &enc.blake3);
    let (store, source) = stored(&key, &enc.bytes).await;
    let p = parsed(&enc.bytes);
    let tail_start = size - TAIL_READ_BYTES;
    let objects_at = section(&p, section_kind::OBJECTS).start;
    let block = p.dict_block_for(b"common").expect("block");
    let block_bytes = &enc.bytes[block.range.start as usize..block.range.end as usize];
    let entry = p
        .lookup_term(&block, block_bytes, b"common")
        .expect("lookup")
        .expect("entry");
    let payload = p.payload_range(&entry);
    let term_gets = [
        GetRange::Suffix(TAIL_READ_BYTES),
        GetRange::Range(objects_at, tail_start),
        GetRange::Range(block.range.start, block.range.end),
        GetRange::Range(payload.start, payload.end),
    ];

    let term = CidxInspectOptions {
        term: Some("common".into()),
        ..Default::default()
    };
    let report = inspect_cidx(&source, &term).await.expect("inspects");
    let t = report.term.expect("term");
    assert_eq!((t.df, t.rows_total), (Some(2000), Some(2000)));
    assert_eq!(t.blocks.len(), 2000);
    assert_eq!(store.take(), term_gets);

    let report = inspect_cidx(
        &source,
        &CidxInspectOptions {
            verify: true,
            ..term
        },
    )
    .await
    .expect("verifies");
    assert_eq!(report.verify.as_ref().expect("verify").error, None);
    let gets = store.take();
    // DICT and PAYLOAD hold one term each and tile [0, OBJECTS): the term's
    // reads leave nothing before OBJECTS for --verify to fetch.
    assert_eq!((block.range.start, payload.end), (0, objects_at));
    assert_eq!(gets, term_gets);
    assert_no_byte_read_twice(&gets, size);
    assert_eq!(
        reads_of(&report),
        [
            ("tail", tail_start, size),
            ("need_more", objects_at, tail_start),
            ("dict_block", block.range.start, block.range.end),
            ("payload", payload.start, payload.end),
        ]
    );

    // --top reads DICT once, and --verify then reads only what is left.
    let report = inspect_cidx(
        &source,
        &CidxInspectOptions {
            top: Some(2),
            verify: true,
            ..Default::default()
        },
    )
    .await
    .expect("verifies");
    let top = report.top.expect("top");
    assert_eq!(top.len(), 1);
    assert_eq!((top[0].term.as_str(), top[0].df), ("common", 2000));
    let dict = section(&p, section_kind::DICT);
    let gets = store.take();
    assert_eq!(
        gets,
        [
            GetRange::Suffix(TAIL_READ_BYTES),
            GetRange::Range(objects_at, tail_start),
            GetRange::Range(dict.start, dict.end),
            GetRange::Range(dict.end, objects_at),
        ]
    );
    assert_no_byte_read_twice(&gets, size);
}

/// Each segment of the key the header's binding rebuilds is compared:
/// a mismatch in any is exit 3, naming the segment.
#[tokio::test]
async fn inspect_cidx_key_mismatch_names_the_segment() {
    let enc = small();
    let other = |f: fn(&mut CountIndexBinding)| {
        let mut b = BINDING;
        f(&mut b);
        b
    };
    let cases: Vec<(&str, String, bool)> = vec![
        (
            "tenant",
            key_for(&other(|b| b.tenant_hash[0] = 0x12), "l", &enc.blake3),
            false,
        ),
        ("signal", key_for(&BINDING, "m", &enc.blake3), false),
        (
            "shard",
            key_for(&other(|b| b.shard = 4), "l", &enc.blake3),
            false,
        ),
        (
            "hour",
            key_for(&other(|b| b.ingest_hour += 1), "l", &enc.blake3),
            false,
        ),
        (
            "input_set_hash",
            key_for(&other(|b| b.input_set_hash[0] = 0x23), "l", &enc.blake3),
            false,
        ),
        ("blake3", key_for(&BINDING, "l", &[0x33; 32]), true),
        (
            "cidx directory",
            key_for(&BINDING, "l", &enc.blake3).replace("/cidx/", "/l1/"),
            false,
        ),
        (
            "cidx suffix",
            key_for(&BINDING, "l", &enc.blake3).replace(".cidx", ".didx"),
            false,
        ),
    ];
    for (segment, key, verify) in cases {
        let (_, source) = stored(&key, &enc.bytes).await;
        let opts = CidxInspectOptions {
            verify,
            ..Default::default()
        };
        let err = inspect_cidx(&source, &opts)
            .await
            .expect_err(&format!("{segment}: {key}"));
        assert_eq!(err.exit_code(), EXIT_CORRUPT, "{segment}: {err}");
        let msg = err.to_string();
        assert!(
            msg.starts_with(&format!(
                "key does not match the header binding: segment {segment}: key has "
            )),
            "{msg}"
        );
    }

    let key = key_for(&other(|b| b.tenant_hash[0] = 0x12), "l", &enc.blake3);
    let (_, source) = stored(&key, &enc.bytes).await;
    let err = inspect_cidx(&source, &CidxInspectOptions::default())
        .await
        .expect_err("tenant");
    assert_eq!(
        err.to_string(),
        format!(
            "key does not match the header binding: segment tenant: key has \"12{}\", the header gives \"{}\"",
            "11".repeat(15),
            "11".repeat(16)
        )
    );

    // Without --verify the blake3 segment is not compared.
    let key = key_for(&BINDING, "l", &[0x33; 32]);
    let (_, source) = stored(&key, &enc.bytes).await;
    let report = inspect_cidx(&source, &CidxInspectOptions::default())
        .await
        .expect("blake3 segment not compared");
    assert!(!report.key_check.checked.contains(&"blake3"));

    // A key of another shape says so.
    let (_, source) = stored("t/x/l/cidx/0003.cidx", &enc.bytes).await;
    let err = inspect_cidx(&source, &CidxInspectOptions::default())
        .await
        .expect_err("shape");
    assert_eq!(err.exit_code(), EXIT_CORRUPT);
    assert!(err.to_string().contains("does not have the shape"), "{err}");
}

/// Rewrites the header through `f`, appends `pad` bytes of an unknown
/// protobuf field to it, and fixes `header_len` and the header crc32c.
fn with_header(bytes: &[u8], f: impl FnOnce(&mut DerivedIndexHeader), pad: usize) -> Vec<u8> {
    let n = bytes.len();
    let prefix_at = u64::from_le_bytes(bytes[n - 16..n - 8].try_into().unwrap()) as usize;
    let header_len =
        u32::from_le_bytes(bytes[prefix_at + 8..prefix_at + 12].try_into().unwrap()) as usize;
    let header_start = prefix_at + didx::PREFIX_LEN;
    let mut header =
        DerivedIndexHeader::decode(&bytes[header_start..header_start + header_len]).unwrap();
    f(&mut header);
    let mut header = header.encode_to_vec();
    if pad > 0 {
        // Field 1000, length-delimited.
        prost::encoding::encode_key(
            1000,
            prost::encoding::WireType::LengthDelimited,
            &mut header,
        );
        prost::encoding::encode_varint(pad as u64, &mut header);
        header.extend(std::iter::repeat_n(0x5a, pad));
    }
    let mut prefix = bytes[prefix_at..header_start].to_vec();
    prefix[8..12].copy_from_slice(&(header.len() as u32).to_le_bytes());
    let crc = crc32c::crc32c_append(crc32c::crc32c(&prefix[..16]), &header);
    prefix[16..20].copy_from_slice(&crc.to_le_bytes());
    let mut out = bytes[..prefix_at].to_vec();
    out.extend_from_slice(&prefix);
    out.extend_from_slice(&header);
    out.extend_from_slice(&bytes[header_start + header_len..]);
    out
}

/// A header past the tail read: the parse asks for the prefix, then META,
/// then OBJECTS, one NeedMore round each.
#[tokio::test]
async fn inspect_cidx_need_more_for_prefix_and_meta() {
    let bytes = with_header(&small().bytes, |_| {}, 70_000);
    let size = bytes.len() as u64;
    let p = parsed(&bytes);
    let tail_start = size - TAIL_READ_BYTES;
    assert!(p.prefix_offset < tail_start);
    let meta = section(&p, section_kind::META);
    let objects = section(&p, section_kind::OBJECTS);
    let key = key_for(&BINDING, "l", blake3::hash(&bytes).as_bytes());
    let (store, source) = stored(&key, &bytes).await;
    let report = inspect_cidx(
        &source,
        &CidxInspectOptions {
            term: Some("error".into()),
            verify: true,
            ..Default::default()
        },
    )
    .await
    .expect("inspects");
    assert_eq!(report.key_check.checked, KEY_FIELDS);
    assert_eq!(report.term.as_ref().expect("term").df, Some(2));
    assert_eq!(report.verify.as_ref().expect("verify").error, None);
    let gets = store.take();
    assert_eq!(
        gets[..4],
        [
            GetRange::Suffix(TAIL_READ_BYTES),
            GetRange::Range(p.prefix_offset, tail_start),
            GetRange::Range(meta.start, p.prefix_offset),
            GetRange::Range(objects.start, meta.start),
        ]
    );
    assert_eq!(
        reads_of(&report)[..4],
        [
            ("tail", tail_start, size),
            ("need_more", p.prefix_offset, tail_start),
            ("need_more", meta.start, p.prefix_offset),
            ("need_more", objects.start, meta.start),
        ]
    );
    assert_no_byte_read_twice(&gets, size);
}

/// A header hash of the wrong length is reported as what it is, not as a
/// difference from a binding nobody gave.
#[test]
fn inspect_cidx_malformed_binding_says_what_is_wrong() {
    let dir = tempfile::tempdir().expect("tempdir");
    for (name, f, want) in [
        (
            "tenant",
            (|h: &mut DerivedIndexHeader| h.tenant_hash.truncate(15)) as fn(&mut _),
            "corrupt derived index, header: header tenant_hash is 15 bytes, expected 16",
        ),
        (
            "input_set_hash",
            |h: &mut DerivedIndexHeader| h.input_set_hash.push(0),
            "corrupt derived index, header: header input_set_hash is 33 bytes, expected 32",
        ),
    ] {
        let path = write(
            &dir,
            &format!("{name}.cidx"),
            &with_header(&small().bytes, f, 0),
        );
        let out = run(&path, &[]);
        assert_eq!(out.status.code(), Some(EXIT_CORRUPT), "{}", stderr(&out));
        let err = stderr(&out);
        assert!(err.contains(want), "{err}");
        assert!(!err.contains("expected binding"), "{err}");
    }
}

/// A store that returns more bytes than the object's size is an error of
/// the store, exit 1, not a corrupt object.
#[tokio::test]
async fn inspect_cidx_store_returning_more_than_its_size_is_exit_1() {
    let enc = small();
    let key = key_for(&BINDING, "l", &enc.blake3);
    let store = Arc::new(Counting {
        inner: MemoryStore::new(),
        gets: Mutex::new(Vec::new()),
        shrink_total: true,
    });
    store
        .put(&key, Bytes::from(enc.bytes.clone()), PutOptions::default())
        .await
        .expect("put");
    let source = CidxSource::Store { store, key };
    let err = inspect_cidx(&source, &CidxInspectOptions::default())
        .await
        .expect_err("lying store");
    assert_eq!(err.exit_code(), 1, "{err}");
    let size = enc.bytes.len();
    assert_eq!(
        err.to_string(),
        format!(
            "the store returned {size} bytes of an object it sized at {}",
            size - 1
        )
    );
}

/// Flips the first byte of the section of `kind`.
fn corrupt_section(enc: &EncodedCountIndex, kind: u8) -> Vec<u8> {
    let at = section(&parsed(&enc.bytes), kind).start as usize;
    let mut bytes = enc.bytes.clone();
    bytes[at] ^= 0x01;
    bytes
}

/// A corrupt object stored under the key of its uncorrupted bytes: the
/// blake3 segment cannot match, and `--verify` keeps its whole report, the
/// typed section reason first and the key's blake3 mismatch second, in text
/// and JSON, exit 3.
#[tokio::test]
async fn inspect_cidx_store_verify_keeps_corrupt_report() {
    let enc = small();
    let key = key_for(&BINDING, "l", &enc.blake3);
    let sections = [
        "trailer",
        "header",
        "directory",
        "DICT",
        "PAYLOAD",
        "OBJECTS",
        "SPARSE",
        "META",
    ];
    for (name, kind) in [
        ("PAYLOAD", section_kind::PAYLOAD),
        ("DICT", section_kind::DICT),
    ] {
        let bytes = corrupt_section(&enc, kind);
        let (_, source) = stored(&key, &bytes).await;
        let opts = CidxInspectOptions {
            verify: true,
            ..Default::default()
        };
        let report = inspect_cidx(&source, &opts)
            .await
            .unwrap_or_else(|e| panic!("{name}: the report is kept, got {e}"));
        assert_eq!(
            ravel_cli::cidx::exit_code_for(&report),
            EXIT_CORRUPT,
            "{name}"
        );
        let verify = report.verify.as_ref().expect("verify report");
        let reason = verify.error.as_deref().expect("typed reason");
        assert!(
            reason.starts_with(&format!("corrupt derived index, {name}: ")),
            "{name}: {reason}"
        );
        let blake3 = hex::encode(blake3::hash(&bytes).as_bytes());
        assert_eq!(verify.blake3, blake3);
        let mismatch = report.key_check.mismatch.as_deref().expect("key mismatch");
        assert!(
            mismatch.starts_with("segment blake3: key has "),
            "{name}: {mismatch}"
        );
        assert!(!report.key_check.checked.contains(&"blake3"), "{name}");
        assert_eq!(report.key_check.key.as_deref(), Some(key.as_str()));

        let text = ravel_cli::cidx::render_text(&report);
        for s in sections {
            let line = text
                .lines()
                .find(|l| l.starts_with(&format!("crc32c {s}: stored=")))
                .unwrap_or_else(|| panic!("{name}: no crc32c {s} line in {text}"));
            assert_eq!(line.ends_with(" MISMATCH"), s == name, "{name}: {line}");
        }
        let failed = text
            .lines()
            .position(|l| l == format!("verify: FAILED: {reason}"))
            .unwrap_or_else(|| panic!("{name}: no verify line in {text}"));
        let key_line = text
            .lines()
            .position(|l| l == format!("key_binding: MISMATCH: {mismatch}"))
            .unwrap_or_else(|| panic!("{name}: no key mismatch line in {text}"));
        assert!(failed < key_line, "{name}: {text}");
        assert!(
            text.contains("; blake3 differs, reported after verify\n"),
            "{text}"
        );

        let v = serde_json::to_value(&report).expect("json");
        assert_eq!(v["verify"]["error"], reason, "{v}");
        assert_eq!(v["verify"]["blake3"], blake3);
        let crcs = v["verify"]["crcs"].as_array().expect("crcs");
        let got: Vec<(&str, bool)> = crcs
            .iter()
            .map(|c| (c["section"].as_str().unwrap(), c["ok"].as_bool().unwrap()))
            .collect();
        let want: Vec<(&str, bool)> = sections.iter().map(|s| (*s, *s != name)).collect();
        assert_eq!(got, want, "{name}");
        for (c, r) in crcs.iter().zip(&verify.crcs) {
            assert_eq!(c["stored"], r.stored);
            assert_eq!(c["computed"], r.computed);
        }
        assert_eq!(v["key_check"]["key"], key.as_str());
        assert_eq!(v["key_check"]["mismatch"], mismatch);
        assert_eq!(
            v["key_check"]["checked"],
            serde_json::json!(["tenant", "signal", "shard", "hour", "input_set_hash"])
        );
    }

    // An intact object under a key with another blake3 still fails on the
    // key alone: nothing else explains the difference.
    let (_, source) = stored(&key_for(&BINDING, "l", &[0x33; 32]), &enc.bytes).await;
    let err = inspect_cidx(
        &source,
        &CidxInspectOptions {
            verify: true,
            ..Default::default()
        },
    )
    .await
    .expect_err("intact object, wrong blake3 segment");
    assert_eq!(err.exit_code(), EXIT_CORRUPT);
}
